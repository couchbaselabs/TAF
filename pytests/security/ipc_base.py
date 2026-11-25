import copy
import json
import re
import shlex
import time

import requests
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.x509.oid import ExtendedKeyUsageOID

from membase.api.rest_client import RestConnection
from platform_constants.os_constants import Linux
from shell_util.remote_connection import RemoteMachineShellConnection

from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from couchbase_utils.cb_tools.cb_cli import CbCli
from couchbase_utils.rbac_utils.Rbac_ready_functions import RbacUtils
from couchbase_utils.security_utils.crl_utils import CRLUtils, \
    get_audit_event
from couchbase_utils.security_utils.ipc_utils import IPCUtils
from basetestcase import ClusterSetup
from TestInput import TestInputSingleton


class IPCBase(ClusterSetup):
    """
    Base class for Internal-identity Password Check (IPC) tests -- MB-73874.

    The feature under test: a Couchbase node recognises its own internal client
    certificate purely by a SAN rfc822Name of the form
    <name>@internal.couchbase.com, and historically accepted that certificate as
    proof of identity on its own, granting full administrator rights with no
    password and no RBAC evaluation. Any certificate carrying that SAN, signed
    by ANY CA the cluster trusts, was therefore a cluster super-admin -- which
    is the bypass a customer demonstrated by adding the reserved SAN email to an
    unrelated certificate that merely shared their corporate root CA.

    The cluster setting 'internalIdentityPasswordCheckUnderMtls' (ns_config key
    internal_identity_password_check_under_mtls, served from /internalSettings)
    removes that: the certificate is still presented and chain-validated as part
    of the TLS connection, but it no longer establishes identity. The request
    must carry its own credentials, and the identity comes from those -- exactly
    as if no certificate had been presented.

    The default is NOT stored in config; it is derived at read time from
    cluster_compat_mode:is_cluster_85(), so it reports false on an 8.0 cluster
    and true once compat reaches 8.5. An explicitly set value always wins. This
    base class therefore always reads the current value in setUp and restores it
    in tearDown rather than assuming either state.
    """

    # The reserved domain ns_server matches on. Deliberately a constant here
    # rather than a literal at each call site -- a typo in it would make an
    # "exploit blocked" assertion pass for entirely the wrong reason (the cert
    # simply would not be an internal cert at all).
    INTERNAL_CERT_DOMAIN = "internal.couchbase.com"

    IPC_SETTING = "internalIdentityPasswordCheckUnderMtls"
    IPC_CONFIG_KEY = "internal_identity_password_check_under_mtls"

    MGMT_SSL_PORT = 18091
    AUDIT_LOG_PATH = "/opt/couchbase/var/lib/couchbase/logs/current-audit.log"
    INTERNAL_SETTINGS_AUDIT_ID = 8228
    AUTH_FAILURE_AUDIT_ID = 8264
    KV_SSL_PORT = 11207

    def setUp(self):
        self._self_heal_stuck_n2n_strict()
        self._self_heal_stuck_client_cert_auth()
        super().setUp()

        self.crl_utils = CRLUtils(log=self.log)
        self.rest = RestConnection(self.cluster.master)
        self.cluster_rest = ClusterRestAPI(self.cluster.master)

        self._require_ipc_supported()
        self._self_heal_stuck_trusted_cas()

        # RBAC users created during a test -- cleaned up in tearDown. Trusted
        # CAs and temp PEM files are tracked on self.crl_utils itself.
        self._rbac_users = []
        # Node-to-node encryption a test turned on (None when off), and the
        # auto-failover setting held back while 'strict' closes 8091.
        self._n2n_level = None
        self._n2n_prior_af = None
        # Rotation settings a test changed, as {name: value at setUp}.
        self._rotation_restore = {}

        # Remember what the cluster reported before we touched anything, so
        # tearDown can put it back whichever way the test drove it.
        self._original_ipc_state = self.get_ipc_setting()
        self._ipc_key_was_absent = not self._ipc_key_in_config()
        self.log.info(
            f"{self.IPC_SETTING} at setUp: {self._original_ipc_state} "
            f"({'derived' if self._ipc_key_was_absent else 'explicit'})"
        )

        # The cluster's own trusted CA for this run. Tests that need to prove
        # the cluster boundary generate a second, unrelated CA themselves.
        self.ca_cert, self.ca_key = self.crl_utils.generate_ca("IPCTestCA")
        self._trust_ca_on_cluster(self.ca_cert)

    def tearDown(self):
        # Node-to-node encryption before anything else: left at 'strict' it
        # closes the plain-HTTP 8091 every restore below goes through.
        if getattr(self, "_n2n_level", None):
            try:
                self.set_n2n_encryption(
                    self.cluster.servers[:self.nodes_init], "off")
            except Exception as exc:
                self.log.warning(f"Node-to-node encryption off error: {exc}")
        # clientCertAuth next: left 'mandatory', it blocks the HTTPS REST
        # call that restores the setting.
        try:
            self._disable_client_cert_auth()
        except Exception as exc:
            self.log.warning(f"clientCertAuth disable error: {exc}")
        try:
            self._restore_ipc_setting()
        except Exception as exc:
            self.log.warning(f"{self.IPC_SETTING} restore error: {exc}")
        try:
            self._restore_rotation_settings()
        except Exception as exc:
            self.log.warning(f"Rotation settings restore error: {exc}")
        try:
            self._cleanup_rbac_users()
        except Exception as exc:
            self.log.warning(f"RBAC user cleanup error: {exc}")
        try:
            self._cleanup_temp_pem_files()
        except Exception as exc:
            self.log.warning(f"Temp PEM file cleanup error: {exc}")
        try:
            self._cleanup_trusted_cas()
        except Exception as exc:
            self.log.warning(f"Trusted CA cleanup error: {exc}")
        finally:
            super().tearDown()

    # -- The setting under test ---------------------------------------------

    def get_ipc_setting(self, server=None, auth=None):
        """
        Current value of internalIdentityPasswordCheckUnderMtls.

        Returns the server's own answer rather than a cached expectation: the
        default is version-derived, not written to config, so GET is the only
        honest source of truth for what the cluster is actually enforcing.

        Asks `server` (default the master) over plain HTTP -- each node
        serves the value from its own copy of the config, and plain HTTP
        keeps working while clientCertAuth is 'mandatory', which refuses the
        framework's certificate-less HTTPS REST. `auth` as for
        IPCUtils.get_internal_settings.
        """
        resp = IPCUtils.get_internal_settings(
            server or self.cluster.master, auth=auth)
        if resp.status_code != 200:
            self.fail(f"GET /internalSettings failed: {resp.status_code} "
                      f"{resp.text[:300]}")
        content = resp.json()
        if self.IPC_SETTING not in content:
            self.fail(
                f"/internalSettings has no '{self.IPC_SETTING}' key -- this "
                f"build has no internal identity password check. Keys "
                f"present: {sorted(content)}"
            )
        return content[self.IPC_SETTING]

    def set_ipc_setting(self, enabled):
        """Enable/disable the check and confirm the cluster agrees it took.
        Plain HTTP, for the same reason as get_ipc_setting."""
        value = "true" if enabled else "false"
        resp = IPCUtils.post_internal_settings(
            self.cluster.master, {self.IPC_SETTING: value})
        if resp.status_code != 200:
            self.fail(
                f"POST /internalSettings {self.IPC_SETTING}={value} failed: "
                f"{resp.status_code} {resp.text[:300]}"
            )
        actual = self.get_ipc_setting()
        if actual != enabled:
            self.fail(
                f"Set {self.IPC_SETTING}={enabled} but the cluster reports "
                f"{actual} -- the setting did not take effect."
            )
        self.log.info(f"{self.IPC_SETTING} set to {enabled}")

    def _diag_eval(self, code, server=None):
        """diag/eval over plain HTTP, so it works under 'mandatory' too."""
        resp = IPCUtils.diag_eval(server or self.cluster.master, code)
        if resp.status_code != 200:
            self.fail(f"diag/eval {code!r} failed: {resp.status_code} "
                      f"{resp.text[:300]}")
        return resp.text.strip()

    def _ipc_key_in_config(self, server=None):
        """True if the key is explicitly stored in ns_config, False if the
        value GET reports is the compat-derived default."""
        return self._diag_eval(
            f"ns_config:search({self.IPC_CONFIG_KEY}).", server) != "false"

    def delete_ipc_key(self, server=None):
        """Remove the stored key so the compat-derived default applies."""
        self._diag_eval(f"ns_config:delete({self.IPC_CONFIG_KEY}).", server)

    def ipc_config_raw(self, server=None):
        """
        The key's raw config entry, vclock included. Equal before and after
        a request proves the request wrote nothing -- the value alone cannot
        show that, since a write of the same value leaves it unchanged.
        """
        return self._diag_eval(
            f"ns_config:search_raw(ns_config:get(), {self.IPC_CONFIG_KEY}).",
            server)

    def wait_for_ipc_value(self, servers, expected, timeout=120):
        """Poll every node until each reports `expected`."""
        deadline = time.time() + timeout
        while True:
            seen = {s.ip: self.get_ipc_setting(server=s) for s in servers}
            if all(v == expected for v in seen.values()):
                return
            if time.time() > deadline:
                self.fail(f"{self.IPC_SETTING} did not converge to "
                          f"{expected} within {timeout}s: {seen}")
            time.sleep(2)

    def assert_cert_enforcement(self, servers, cert_path, key_path, ipc,
                                what=""):
        """
        The setting is not just reported but enforced on every node: the
        internal certificate alone gets 401 with IPC on, 200 with it off.
        """
        expected = 401 if ipc else 200
        for server in servers:
            resp = self.mtls_request(cert_path, key_path, server=server)
            self.assert_status(
                resp, expected,
                f"{what} cert alone on {server.ip} with ipc={ipc}")

    def restart_nodes(self, servers):
        """Stop every node, then start every node, then wait for each to
        report healthy -- a full-cluster restart when given all nodes."""
        for server in servers:
            shell = RemoteMachineShellConnection(server)
            try:
                shell.stop_couchbase()
            finally:
                shell.disconnect()
        for server in servers:
            shell = RemoteMachineShellConnection(server)
            try:
                shell.start_couchbase()
            finally:
                shell.disconnect()
        for server in servers:
            if not RestConnection(server).is_ns_server_running(300):
                self.fail(f"{server.ip} not healthy after restart")

    def latest_audit_event(self, event_id):
        """The newest `event_id` record in the master's audit log."""
        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            return get_audit_event(shell, self.AUDIT_LOG_PATH, event_id)
        finally:
            shell.disconnect()

    def wait_for_audit_event(self, event_id, baseline, match, what,
                             timeout=60):
        """
        Wait for a new `event_id` audit record -- one that is not
        `baseline` -- for which `match(event)` holds. `what` describes the
        expected record in the failure message.
        """
        deadline = time.time() + timeout
        while True:
            event = self.latest_audit_event(event_id)
            if event and event != baseline and match(event):
                return event
            if time.time() > deadline:
                self.fail(f"No new audit event {event_id} ({what}) within "
                          f"{timeout}s. Last seen: {event}")
            time.sleep(2)

    LOG_DIR = "/opt/couchbase/var/lib/couchbase/logs"

    def log_baselines(self, node, files):
        """{file: line count} for `files` (globs under the logs directory)
        on `node`, so a later scan only sees lines written after this."""
        shell = RemoteMachineShellConnection(node)
        try:
            out, _ = shell.execute_command(
                f"cd {self.LOG_DIR} && for f in {' '.join(files)}; do "
                f"[ -f \"$f\" ] && echo \"$f $(wc -l < \"$f\")\"; done; "
                f"true")
        finally:
            shell.disconnect()
        baselines = {}
        for line in out or []:
            name, _, count = line.strip().rpartition(" ")
            if name and count.isdigit():
                baselines[name] = int(count)
        return baselines

    def internode_tls_level(self):
        """clusterEncryptionLevel if every node has node-to-node
        encryption on, else 'off'."""
        resp = requests.get(
            f"http://{self.cluster.master.ip}:8091/pools/default",
            auth=self._auth_of(self.cluster.master), timeout=30)
        resp.raise_for_status()
        body = resp.json()
        if all(node.get("nodeEncryption") for node in body["nodes"]):
            return body.get("clusterEncryptionLevel")
        return "off"

    def load_docs(self, bucket, items, prefix="ipcan", master=None,
                  doc_size=None):
        """Insert `items` JSON docs into `bucket` with cbworkloadgen on
        `master` (default this cluster's), over the plain KV port so it
        works while clientCertAuth is 'mandatory'. `doc_size` sets the
        minimum document size in bytes."""
        master = master or self.cluster.master
        cmd = (f"{Linux.COUCHBASE_BIN_PATH}cbworkloadgen -n 127.0.0.1:8091 "
               f"-u {master.rest_username} -p {master.rest_password} "
               f"-b {bucket} -i {items} -r 1 -j -t 4 --prefix={prefix}")
        if doc_size:
            cmd += f" -s {int(doc_size)}"
        shell = RemoteMachineShellConnection(master)
        try:
            out, err = shell.execute_command(cmd)
        finally:
            shell.disconnect()
        self.log.info(f"Loaded {items} docs into {bucket} ({prefix}): "
                      f"{(out or [''])[-1:]} {err[-1:] if err else ''}")

    def audit_line_count(self, node):
        shell = RemoteMachineShellConnection(node)
        try:
            out, _ = shell.execute_command(
                f"wc -l < {self.AUDIT_LOG_PATH} 2>/dev/null || echo 0")
        finally:
            shell.disconnect()
        text = (out[0] if out else "0").strip()
        return int(text) if text.isdigit() else 0

    def audit_events_since(self, node, baseline, event_id):
        """Audit events with `event_id` written on `node` after line
        `baseline` of the current audit log."""
        shell = RemoteMachineShellConnection(node)
        try:
            out, _ = shell.execute_command(
                f"tail -n +{baseline + 1} {self.AUDIT_LOG_PATH} | "
                f"grep -F '\"id\":{event_id},' || true")
        finally:
            shell.disconnect()
        events = []
        for line in out or []:
            try:
                events.append(json.loads(line))
            except ValueError:
                continue
        return events

    def wait_for_internal_settings_audit(self, baseline, expected,
                                         timeout=60):
        """Wait for a new 8228 'internal settings' record of `expected`."""
        return self.wait_for_audit_event(
            self.INTERNAL_SETTINGS_AUDIT_ID, baseline,
            lambda e: e.get("settings", {}).get(
                self.IPC_CONFIG_KEY) == expected,
            f"{self.IPC_CONFIG_KEY}={expected}", timeout)

    def metric(self, name, **labels):
        """A counter from the master's /metrics; 0 if not yet emitted."""
        value = self.crl_utils.get_metric_value(self.cluster.master, name,
                                                labels or None)
        return value or 0

    def latest_internal_settings_audit(self):
        return self.latest_audit_event(self.INTERNAL_SETTINGS_AUDIT_ID)

    def _restore_ipc_setting(self):
        """
        Put the setting back only if a test actually changed it.

        Writing it back unconditionally would be worse than a no-op: an explicit
        write pins the key in config, and from then on the version-derived
        default no longer applies -- so a cluster reused by a later test would
        silently stop tracking its own compat version. For the same reason,
        if the key was absent at setUp it is deleted rather than re-written,
        since any POST pins the key.
        """
        if self._ipc_key_was_absent:
            if self._ipc_key_in_config():
                self.log.info(
                    f"Deleting {self.IPC_CONFIG_KEY} -- it was derived, not "
                    f"stored, at setUp"
                )
                self.delete_ipc_key()
            return
        current = self.get_ipc_setting()
        if current != self._original_ipc_state:
            self.log.info(
                f"Restoring {self.IPC_SETTING} to {self._original_ipc_state}"
            )
            self.set_ipc_setting(self._original_ipc_state)

    # -- Certificate fixtures ------------------------------------------------

    def generate_internal_client_cert(self, ca_cert, ca_key, name="internal",
                                      cn=None):
        """
        A client certificate carrying the reserved internal SAN.

        Args:
            ca_cert, ca_key: the issuing CA. Pass the cluster's trusted CA for a
                genuine internal certificate, or an unrelated CA to forge one.
            name: local part of the SAN email, i.e. the '<name>' that ns_server
                maps to the identity '@<name>'.
            cn: subject CN. Defaults to `name`. The whole point of the forged
                case is that this can be anything at all -- ns_server keys off
                the SAN, never the subject.

        Returns:
            (cert_path, key_path) -- temp PEM files, tracked for teardown.
        """
        cert_path, key_path, _serial = self.generate_client_cert(
            cn or name, ca_cert=ca_cert, ca_key=ca_key,
            email_names=[f"{name}@{self.INTERNAL_CERT_DOMAIN}"],
        )
        return cert_path, key_path

    def generate_client_cert(self, cn, ca_cert=None, ca_key=None,
                             chain=(), **leaf_kwargs):
        """
        Any client certificate, written to temp PEM files tracked for
        teardown. Issued by the cluster's trusted CA unless another is
        given; `leaf_kwargs` go to CRLUtils.generate_leaf_cert (SANs, EKU,
        validity window, extra_extension).

        `chain`: intermediate CA certs written after the leaf, so the
        client presents leaf + intermediates the way a certificate issued
        below a corporate root is actually sent. Leave empty to present
        the leaf alone.

        Returns:
            (cert_path, key_path, serial)
        """
        cert, key, serial = self.crl_utils.generate_leaf_cert(
            ca_cert if ca_cert is not None else self.ca_cert,
            ca_key if ca_key is not None else self.ca_key,
            cn, **leaf_kwargs,
        )
        cert_path = self._write_temp_pem(
            self.crl_utils.chain_to_pem(cert, chain))
        key_path = self._write_temp_pem(self.crl_utils.key_to_pem(key))
        return cert_path, key_path, serial

    def generate_forged_internal_cert(self, ca_cert=None, ca_key=None,
                                      cn="ads-dashboard.example.com"):
        """
        The customer's bypass, reproduced.

        A leaf sharing nothing with this cluster except a trust anchor -- an
        unrelated subject, issued for an unrelated purpose -- with the reserved
        internal SAN injected into it. That injection is the entire attack: the
        SAN value is identical in every Couchbase installation and is published
        in the documentation, so obtaining a certificate carrying it requires
        nothing more than asking a trusted CA for one extra SAN entry.

        Defaults to this cluster's trusted CA so the certificate reaches the
        application layer; pass a different CA to test the cluster boundary.
        """
        return self.generate_internal_client_cert(
            ca_cert if ca_cert is not None else self.ca_cert,
            ca_key if ca_key is not None else self.ca_key,
            name="internal", cn=cn,
        )

    # -- mTLS probes ---------------------------------------------------------

    def mtls_request(self, cert_path, key_path, path="/pools/default",
                     server=None, port=None, auth=None, timeout=30,
                     method="GET", data=None, headers=None):
        """
        One HTTPS request presenting `cert_path`/`key_path`.

        Leave `auth` as None to present the certificate ALONE. That is the case
        the whole feature is about, and it only means anything if no
        Authorization header goes with it -- a request carrying Basic auth is
        authenticated by password, so it would report success regardless of what
        the certificate did or did not establish.

        Returns the raw requests.Response so the caller can assert on
        status_code. Raises requests.exceptions.SSLError only if the connection
        is refused at the TLS layer, which for these tests is a distinct (and
        usually unwanted) outcome from an application-layer 401.
        """
        server = server or self.cluster.master
        return self._retry_on_timeout(
            self.crl_utils.perform_mtls_handshake,
            server.ip, port or self.MGMT_SSL_PORT, cert_path, key_path,
            path=path, timeout=timeout, auth=auth, method=method, data=data,
            headers=headers,
        )

    def _retry_on_timeout(self, fn, *args, **kwargs):
        """
        Retry once on a timeout. A handshake occasionally stalls with the
        request never reaching the server; that is not an auth outcome, so
        it must not decide an assertion. TLS rejections are SSLError, not
        timeouts, and are never retried.
        """
        try:
            return fn(*args, **kwargs)
        except requests.exceptions.Timeout as exc:
            self.log.warning(f"Request timed out, retrying once: {exc}")
            return fn(*args, **kwargs)

    def https_request(self, path="/pools/default", server=None, auth=None,
                      method="GET", data=None, headers=None, timeout=30):
        """The same request as mtls_request but with NO client certificate,
        for the certificate-less control in each comparison."""
        server = server or self.cluster.master
        return self._retry_on_timeout(
            requests.request,
            method, f"https://{server.ip}:{self.MGMT_SSL_PORT}{path}",
            verify=False, auth=auth, data=data, timeout=timeout,
            headers={**(headers or {}), "Connection": "close"},
        )

    def get_internal_password(self, server=None):
        """
        Current internal ('special') password of `server`.

        With IPC enabled this password, not the certificate, is what proves an
        '@' identity. Passwords are per node and rotate, so read it from the
        node being probed, right before use.
        """
        resp = IPCUtils.diag_eval(server or self.cluster.master,
                                  "ns_config_auth:get_password(special).")
        if resp.status_code != 200:
            self.fail(f"diag/eval get_password(special) failed: "
                      f"{resp.status_code}")
        return resp.text.strip().strip('"')

    def whoami_via_mtls(self, cert_path, key_path, server=None, auth=None,
                        timeout=30):
        """
        Identity the server resolved for this certificate, via GET /whoami.

        Note /whoami does NOT reject an unidentified caller -- it answers 200
        with {"roles": [], "id": "", "domain": "anonymous"}. That is the signal
        to assert on when a certificate is expected to confer no identity;
        waiting for a non-2xx here would wait forever. Use
        assert_no_identity_from_cert rather than reading this directly.
        """
        server = server or self.cluster.master
        return self.crl_utils.get_identity_via_mtls(
            server.ip, self.MGMT_SSL_PORT, cert_path, key_path,
            timeout=timeout, auth=auth,
        )

    def assert_no_identity_from_cert(self, cert_path, key_path, server=None,
                                     path="/pools/default"):
        """
        Assert the certificate reaches the application layer and names nobody.

        Three things are checked, and all three matter:

        1. The TLS handshake SUCCEEDS. An SSLError would also make the request
           "fail", but for an entirely different reason -- the certificate is
           meant to stay perfectly valid for the connection and merely stop
           conferring an identity. A TLS-layer rejection would leave the actual
           behaviour under test unverified, so it is an explicit failure here.
        2. A permissioned endpoint returns 401 -- the caller got nothing.
        3. /whoami reports the anonymous identity. This is the positive form of
           the same fact and the more precise one: it shows the request was
           processed and resolved to no user, rather than merely being refused
           for some unrelated reason. Note /whoami answers 200 for an
           unidentified caller, so it is the body that carries the signal.
        """
        try:
            resp = self.mtls_request(cert_path, key_path, path=path,
                                     server=server)
        except requests.exceptions.SSLError as exc:
            self.fail(
                f"Certificate was rejected at the TLS layer ({exc}). Expected "
                f"the handshake to succeed and {path} to return 401 -- the "
                f"certificate is meant to stay valid for the connection and "
                f"merely stop conferring an identity."
            )
        self.assertEqual(
            resp.status_code, 401,
            f"Certificate alone should not authenticate against {path} when "
            f"{self.IPC_SETTING} is enabled, got HTTP {resp.status_code}: "
            f"{resp.text[:300]}"
        )

        identity = self.whoami_via_mtls(cert_path, key_path, server=server)
        self.assertEqual(
            identity.get("domain"), "anonymous",
            f"Certificate alone should resolve to the anonymous identity when "
            f"{self.IPC_SETTING} is enabled, got {identity!r}"
        )
        self.assertFalse(
            identity.get("roles"),
            f"Anonymous caller should hold no roles, got {identity!r}"
        )
        return resp

    # -- Auth probes and assertions -----------------------------------------

    CCA_STATES = ("disable", "enable", "hybrid", "mandatory")
    TLS_REJECT = "tls_reject"

    def probe_identity(self, cert_path, key_path, auth=None):
        """
        (whoami id, /pools/default status) for one credential combination.

        cert_path=None sends no client certificate. whoami id is None when
        /whoami itself is refused, and the whole tuple is TLS_REJECT when the
        connection never reaches the application.
        """
        try:
            if cert_path:
                who = self.mtls_request(cert_path, key_path, path="/whoami",
                                        auth=auth)
                pools = self.mtls_request(cert_path, key_path, auth=auth)
            else:
                who = self.https_request("/whoami", auth=auth)
                pools = self.https_request(auth=auth)
        except (requests.exceptions.SSLError,
                requests.exceptions.ConnectionError):
            return self.TLS_REJECT, self.TLS_REJECT
        who_id = who.json().get("id") if who.status_code == 200 else None
        return who_id, pools.status_code

    def expected_auth_matrix_cells(self, cca, ipc, admin):
        """
        What each probe_identity combination must resolve to for one
        (cca, IPC) pair, keyed by combination name.

        The certificate confers identity only when cca is not 'disable' AND
        IPC is off; when it does, it overrides any supplied credentials.
        """
        cert_wins = cca != "disable" and not ipc
        internal = "@internal"
        return {
            "cert alone":
                (internal, 200) if cert_wins else ("", 401),
            "cert + admin":
                (internal if cert_wins else admin, 200),
            "no cert + admin":
                ((self.TLS_REJECT, self.TLS_REJECT) if cca == "mandatory"
                 else (admin, 200)),
            "cert + @internal:password":
                (internal, 200),
            "cert + @internal:wrong":
                (internal, 200) if cert_wins else (None, 401),
        }

    def wait_for_probe(self, cert_path, key_path, expected, timeout=60):
        """
        Poll probe_identity until its whoami part is `expected`, for
        changes the server applies asynchronously (e.g. a CRL reload).
        Returns the last whoami part seen.
        """
        deadline = time.time() + timeout
        while True:
            who, _ = self.probe_identity(cert_path, key_path)
            if who == expected or time.time() > deadline:
                return who
            time.sleep(2)

    def wait_for_mandatory(self, timeout=30):
        """Wait until the listener refuses a certificate-less connection,
        so probes see 'mandatory' rather than the reload window."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                self.https_request("/whoami", timeout=5)
            except (requests.exceptions.SSLError,
                    requests.exceptions.ConnectionError):
                return
            time.sleep(1)
        self.fail(f"clientCertAuth=mandatory not enforced after {timeout}s")

    def assert_status(self, resp, expected, what):
        expected = expected if isinstance(expected, tuple) else (expected,)
        self.assertIn(
            resp.status_code, expected,
            f"{what}: expected HTTP {expected}, got {resp.status_code}: "
            f"{resp.text[:300]}")

    def assert_identity_is_per_request(self, cert, key, admin_auth):
        """
        Two requests on ONE kept-alive TLS connection: the first with admin
        credentials, the second with none. The second must be anonymous.
        Pool connection count proves the socket was actually reused.
        """
        url = (f"https://{self.cluster.master.ip}:{self.MGMT_SSL_PORT}"
               f"/whoami")
        with requests.Session() as session:
            session.cert = (cert, key)
            session.verify = False
            first = session.get(url, auth=admin_auth, timeout=30).json()
            second = session.get(url, timeout=30).json()
            pools = session.get_adapter(url).poolmanager.pools
            conns = sum(pools[k].num_connections for k in pools.keys())
        self.log.info(f"N-02 first={first} second={second} conns={conns}")
        self.assertEqual(conns, 1,
                         "N-02: both requests must share one connection")
        self.assertEqual(first.get("id"), admin_auth[0],
                         f"N-02 first request: {first}")
        self.assertEqual(second.get("domain"), "anonymous",
                         f"N-02: identity leaked across requests on one "
                         f"connection: {second}")

    def set_user_locked(self, username, locked):
        resp = IPCUtils.set_user_locked(self.cluster.master, username, locked)
        self.assert_status(resp, 200, f"lock={locked} {username}")

    def cbauth_extract_user(self, cert_path):
        """POST /_cbauth/extractUserFromCert; asserts the HTTP 200 the
        cbauth contract requires for both 'user' and 'no identity'."""
        resp = IPCUtils.extract_user_from_cert(
            self.cluster.master, self._cert_der_from_path(cert_path))
        self.assert_status(resp, 200, "C-21 extractUserFromCert")
        return resp.json()

    # -- Service TLS ports ----------------------------------------------------

    # nodeServices key -> (service, path on the service's own TLS port,
    # path through ns_server's /_p/ proxy on 18091). Each path needs an
    # authenticated caller. Analytics has its own suite (ipc_analytics_*)
    # and 18091 itself is covered throughout this one.
    SERVICE_PROBES = {
        "n1qlSSL": ("query", "/admin/vitals", "/_p/query/admin/vitals"),
        "indexHttps": ("index", "/api/v1/stats", "/_p/index/api/v1/stats"),
        "ftsSSL": ("search", "/api/index", "/_p/fts/api/index"),
        "eventingSSL": ("eventing", "/api/v1/status",
                        "/_p/event/api/v1/status"),
        "backupHttps": ("backup", "/api/v1/cluster/self",
                        "/_p/backup/api/v1/cluster/self"),
    }

    def node_tls_ports(self, server):
        """
        {nodeServices key: port} of `server`'s own services that have a
        SERVICE_PROBES entry, read from its /pools/default/nodeServices.
        """
        admin = self._auth_of(server)
        resp = requests.get(
            f"http://{server.ip}:8091/pools/default/nodeServices",
            auth=admin, timeout=30)
        self.assert_status(resp, 200, f"nodeServices on {server.ip}")
        entry = next((n for n in resp.json().get("nodesExt", [])
                      if n.get("thisNode")), None)
        if entry is None:
            self.fail(f"nodeServices on {server.ip} has no thisNode entry")
        return {key: port for key, port in entry.get("services", {}).items()
                if key in self.SERVICE_PROBES}

    def service_probe_targets(self, servers):
        """
        Every (label, port, path) to probe on `servers`: each service's own
        TLS port, plus ns_server's /_p/ proxy path on 18091 once per
        service.

        Calibrated with admin credentials first, so a result in the IPC
        checks reflects authentication and not a wrong path. A direct path
        the admin cannot read is a broken probe and fails the test. A
        proxy path the admin gets 404 on is a proxy this build does not
        have, logged and dropped.
        """
        targets, proxied = [], set()
        for server in servers:
            for key, port in sorted(self.node_tls_ports(server).items()):
                service, direct, proxy = self.SERVICE_PROBES[key]
                candidates = [(f"{service} :{port}{direct}", server, port,
                               direct)]
                if service not in proxied:
                    proxied.add(service)
                    candidates.append((f"{service} proxy :18091{proxy}",
                                       server, self.MGMT_SSL_PORT, proxy))
                for label, srv, prt, path in candidates:
                    resp = self._service_request(srv, prt, path,
                                                 auth=self._auth_of(srv))
                    if resp.status_code == 404 and prt == self.MGMT_SSL_PORT:
                        self.log.info(f"No /_p/ proxy for {service} on "
                                      f"this build: {label}")
                        continue
                    self.assert_status(resp, (200,),
                                       f"admin calibration {label} on "
                                       f"{srv.ip}")
                    targets.append((f"[{srv.ip}] {label}", srv, prt, path))
        return targets

    # Search answers an unauthenticated caller with 403, not 401; these
    # cbauth errors in its body are what separate that from a permission
    # refusal of an authenticated one.
    UNAUTHENTICATED_403_MARKERS = ("no web credentials found",
                                   "Authentication failure")

    def classify_service_response(self, resp):
        """
        'ok' (2xx), 'unauth' (refused because the caller is not
        authenticated), 'forbidden' (authenticated, lacking a permission),
        'not_found' (authenticated -- services authenticate before routing),
        or the raw status code for anything else.
        """
        code = resp.status_code
        if 200 <= code < 300:
            return "ok"
        if code == 401:
            return "unauth"
        if code == 403:
            if any(m in resp.text for m in self.UNAUTHENTICATED_403_MARKERS):
                return "unauth"
            return "forbidden"
        if code == 404:
            return "not_found"
        return code

    def _service_request(self, server, port, path, cert=None, auth=None):
        """One GET to https://server:port/path, with the certificate pair
        `cert` and/or Basic `auth` -- either may be None."""
        return self._retry_on_timeout(
            requests.get, f"https://{server.ip}:{port}{path}",
            cert=cert, auth=auth, verify=False, timeout=30,
            headers={"Connection": "close"})

    # -- Cluster security and restart fixtures -------------------------------

    def set_n2n_encryption(self, servers, level):
        """
        Node-to-node encryption to `level` ('control', 'all' or 'strict'),
        or 'off'. Same call order as CRLBase: auto-failover off while the
        inter-node listeners bounce, and 'control' before disabling.

        'strict' closes plain HTTP 8091 to remote callers, which is all the
        framework's REST and IPCUtils speak. couchbase-cli runs against
        localhost over SSH so it is unaffected, but the auto-failover REST
        around it is not: entering strict, the prior setting is kept in
        self._n2n_prior_af instead of being restored, and leaving strict it
        is restored from there once 8091 is open again.
        """
        # Recorded before the CLI runs, so a failure part-way through still
        # leaves tearDown knowing n2n may be on.
        if level != "off":
            self._n2n_level = level
        if self._n2n_prior_af is not None:
            prior = self._n2n_prior_af
        else:
            prior = self.rest.get_autofailover_settings()
            self.rest.update_autofailover_settings(False, prior.timeout)
        try:
            for server in servers:
                shell = RemoteMachineShellConnection(server)
                try:
                    cb_cli = CbCli(shell, username=server.rest_username,
                                   password=server.rest_password,
                                   no_ssl_verify=True)
                    if level == "off":
                        cb_cli.set_n2n_encryption_level(level="control")
                        cb_cli.disable_n2n_encryption()
                    else:
                        cb_cli.enable_n2n_encryption()
                        cb_cli.set_n2n_encryption_level(level=level)
                finally:
                    shell.disconnect()
            if level == "off":
                self._n2n_level = None
        finally:
            if self._n2n_level == "strict":
                self._n2n_prior_af = prior
            else:
                self._n2n_prior_af = None
                if prior.enabled:
                    self.rest.update_autofailover_settings(
                        True, prior.timeout, maxCount=prior.maxCount)

    def wait_for_https(self, servers, cert_path, key_path, timeout=120):
        """Wait until every node answers an authenticated mTLS request --
        TLS and n2n changes restart the listeners."""
        admin = (self.cluster.master.rest_username,
                 self.cluster.master.rest_password)
        deadline = time.time() + timeout
        for server in servers:
            while True:
                try:
                    if self.mtls_request(cert_path, key_path, server=server,
                                         auth=admin,
                                         timeout=10).status_code == 200:
                        break
                except requests.exceptions.RequestException:
                    pass
                if time.time() > deadline:
                    self.fail(f"{server.ip} not answering HTTPS after "
                              f"{timeout}s")
                time.sleep(2)

    def assert_enforced_everywhere(self, servers, cert_path, key_path,
                                   what):
        """IPC on, on every node: the internal cert alone is refused and the
        cert with admin credentials accepted."""
        self.wait_for_https(servers, cert_path, key_path)
        self.assert_cert_enforcement(servers, cert_path, key_path, True,
                                     what)
        admin = (self.cluster.master.rest_username,
                 self.cluster.master.rest_password)
        for server in servers:
            self.assert_status(
                self.mtls_request(cert_path, key_path, server=server,
                                  auth=admin),
                200, f"{what} cert + admin on {server.ip}")

    # -- Internal password rotation ------------------------------------------

    PROTECTION_SLEEP_KEY = "int_creds_protection_sleep"

    def internal_passwords(self, server=None):
        """The node's current internal ('special') password list, newest
        first. Two entries during a rotation, one otherwise."""
        raw = self._diag_eval(
            "ns_config_auth:get_special_passwords(node(), "
            "ns_config:latest()).", server)
        return re.findall(r'"([^"]*)"', raw)

    def peer_internal_password(self, viewer, peer):
        """The newest internal password of `peer` as `viewer` sees it."""
        raw = self._diag_eval(
            f"ns_config_auth:get_password('{self.otp_of(peer)}', special).",
            viewer)
        return raw.strip('"')

    def internal_auth_status(self, cert_path, key_path, password,
                             server=None):
        """Status of /pools/default for the internal certificate plus the
        '@internal' identity with `password`."""
        return self.mtls_request(cert_path, key_path, server=server,
                                 auth=("@internal", password)).status_code

    def set_protection_sleep(self, ms):
        """Set int_creds_protection_sleep cluster-wide; restored in
        tearDown."""
        if "protection_sleep" not in self._rotation_restore:
            self._rotation_restore["protection_sleep"] = self._diag_eval(
                f"ns_config:search({self.PROTECTION_SLEEP_KEY}).")
        self._diag_eval(f"ns_config:set({self.PROTECTION_SLEEP_KEY}, {ms}).")

    def set_rotation_interval(self, interval_ms):
        """Set intCredsRotationInterval; restored in tearDown."""
        if "interval" not in self._rotation_restore:
            status, content = self.rest.get_security_settings()
            self._rotation_restore["interval"] = json.loads(content)[
                "intCredsRotationInterval"]
        resp = IPCUtils.set_rotation_interval(self.cluster.master,
                                              interval_ms)
        self.assert_status(resp, 200, f"set rotation interval {interval_ms}")

    def _restore_rotation_settings(self):
        if "interval" in self._rotation_restore:
            IPCUtils.set_rotation_interval(
                self.cluster.master, self._rotation_restore["interval"])
        if "protection_sleep" in self._rotation_restore:
            found = self._rotation_restore["protection_sleep"]
            match = re.match(r"\{value,(\d+)\}", found)
            self._diag_eval(
                f"ns_config:set({self.PROTECTION_SLEEP_KEY}, "
                f"{match.group(1)})." if match else
                f"ns_config:delete({self.PROTECTION_SLEEP_KEY}).")
        self._rotation_restore = {}

    def beam_stats(self, server=None):
        """(Erlang process count, total memory in bytes) of ns_server."""
        return (int(self._diag_eval("erlang:system_info(process_count).",
                                    server)),
                int(self._diag_eval("erlang:memory(total).", server)))

    def creds_rotation_pid(self, server=None):
        return self._diag_eval("whereis(cb_creds_rotation).", server)

    def kill_creds_rotation(self, server=None):
        self._diag_eval("exit(whereis(cb_creds_rotation), kill).", server)

    # -- Node addition fixtures ----------------------------------------------

    SPARE_PASSWORD = "SparePass@1234"

    def deploy_test_node_certs(self, server, ca_cert, ca_key, crl_utils=None,
                               chain=()):
        """
        Give `server` a node certificate and an internal client certificate
        issued by `ca_cert`. The client certificate is what a node presents
        when it adds or joins another under client certificate auth.

        `chain`: intermediate CA certs between `ca_cert` and the trusted
        root, deployed after each leaf so peers can build the path.
        """
        utils = crl_utils or self.crl_utils
        node_cert, node_key, _ = utils.generate_leaf_cert(
            ca_cert, ca_key, cn=server.ip, dns_names=[server.ip],
            extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH,
                                ExtendedKeyUsageOID.CLIENT_AUTH])
        utils.deploy_node_cert(RestConnection(server), server, node_cert,
                               node_key, chain=chain)
        client_cert, client_key, _ = utils.generate_leaf_cert(
            ca_cert, ca_key, cn=server.ip,
            email_names=[f"{server.ip.replace('.', '-')}"
                         f"@{self.INTERNAL_CERT_DOMAIN}"])
        utils.deploy_client_cert(server, client_cert, client_key,
                                 chain=chain)

    def prepare_joinee(self, server, ipc, trusted_cas, issuer=None,
                       initialize=True, cca="mandatory"):
        """
        Make `server` a node that is about to be added to the cluster:
        optionally initialised as its own single-node cluster with its own
        admin password, trusting `trusted_cas`, with node and client certs
        from `issuer` (default: the first CA), clientCertAuth `cca` and IPC
        `ipc`. `issuer` may carry a third element, the intermediate chain
        to deploy after each leaf.

        An initialised joinee matters: an uninitialised node accepts any
        caller, so it would hide what IPC does to the joining handshake.

        Returns a copy of `server` carrying the joinee's own credentials.
        """
        joinee = copy.copy(server)
        if initialize:
            self.ensure_uninitialized(server)
            status, content = ClusterRestAPI(server).initialize_cluster(
                hostname=server.ip, username=server.rest_username,
                password=self.SPARE_PASSWORD, services="kv",
                memory_quota=256)
            if not status:
                self.fail(f"Initialising {server.ip} failed: {content}")
            joinee.rest_password = self.SPARE_PASSWORD
        # Separate tracker: these CA ids belong to the joinee, and must not
        # end up in the cluster's own trusted-CA cleanup list.
        spare_utils = CRLUtils(log=self.log)
        for ca_cert, _ in trusted_cas:
            spare_utils.trust_ca_on_cluster(RestConnection(joinee), joinee,
                                            ca_cert)
        issuer = issuer or trusted_cas[0]
        self.deploy_test_node_certs(joinee, issuer[0], issuer[1],
                                    crl_utils=spare_utils,
                                    chain=issuer[2] if len(issuer) > 2
                                    else ())
        if initialize:
            IPCUtils.set_client_cert_auth(
                joinee, cca, self.DEFAULT_CCA_PREFIXES,
                auth=self._auth_of(joinee)).raise_for_status()
            resp = IPCUtils.post_internal_settings(
                joinee, {self.IPC_SETTING: "true" if ipc else "false"},
                auth=self._auth_of(joinee))
            self.assert_status(resp, 200, f"IPC={ipc} on {server.ip}")
        return joinee

    @staticmethod
    def _auth_of(server):
        return server.rest_username, server.rest_password

    def otp_of(self, server):
        return f"ns_1@{server.ip}"

    def rebalance_cluster(self, ejected=()):
        """Rebalance every known node in, ejecting `ejected`, and wait."""
        known = [node.id for node in self.rest.node_statuses()]
        self.rest.rebalance(otpNodes=known,
                            ejectedNodes=[self.otp_of(s) for s in ejected])
        self.assertTrue(self.rest.monitorRebalance(), "Rebalance failed")

    def wait_until_uninitialized(self, server, timeout=180):
        """A node removed from a cluster resets asynchronously; wait until
        it reports no pool before preparing it again."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                resp = requests.get(
                    f"http://{server.ip}:8091/pools/default",
                    auth=self._auth_of(server), timeout=10)
                if "unknown pool" in resp.text:
                    return
            except requests.exceptions.RequestException:
                pass
            time.sleep(3)
        self.fail(f"{server.ip} did not return to uninitialised in "
                  f"{timeout}s")

    def ensure_uninitialized(self, server):
        """The installer provisions every node as its own single-node
        cluster. A spare no earlier test has added and rebalanced out is
        still in that state and refuses initialisation; hard-reset it."""
        try:
            resp = requests.get(f"http://{server.ip}:8091/pools/default",
                                auth=self._auth_of(server), timeout=10)
            if "unknown pool" in resp.text:
                return
        except requests.exceptions.RequestException:
            pass
        self.log.info(f"{server.ip} is provisioned, hard-resetting it")
        self.reset_spares([server])
        self.wait_until_uninitialized(server)

    def assert_node_active(self, server, services=None, timeout=120):
        """Wait until `server` is a healthy, active member of the cluster,
        optionally with exactly `services`."""
        deadline = time.time() + timeout
        entry = None
        while time.time() < deadline:
            nodes = self.rest.cluster_status().get("nodes", [])
            entry = next((n for n in nodes
                          if n.get("otpNode") == self.otp_of(server)), None)
            if entry and entry.get("status") == "healthy" and \
                    entry.get("clusterMembership") == "active":
                break
            time.sleep(3)
        else:
            self.fail(f"{server.ip} not healthy/active: {entry}")
        if services is not None:
            self.assertEqual(sorted(entry.get("services", [])),
                             sorted(services),
                             f"{server.ip} services: {entry}")

    def reset_spares(self, spares):
        """
        Best-effort return of spare nodes to the uninitialised state TAF
        expects: drop any still attached to the cluster, then hard-reset
        any that are initialised on their own.
        """
        attached = {node.id for node in self.rest.node_statuses()}
        active = [s for s in spares if self.otp_of(s) in attached]
        for server in active:
            IPCUtils.eject_node(self.cluster.master, self.otp_of(server))
        still = {node.id for node in self.rest.node_statuses()}
        members = [s for s in spares if self.otp_of(s) in still]
        if members:
            try:
                self.rebalance_cluster(ejected=members)
            except Exception as exc:
                self.log.warning(f"Rebalancing out spares failed: {exc}")
        # Plain HTTP: a spare left at clientCertAuth 'mandatory' refuses the
        # framework's certificate-less HTTPS.
        for server in spares:
            for password in (self.SPARE_PASSWORD, server.rest_password):
                try:
                    resp = IPCUtils.hard_reset_node(
                        server, auth=(server.rest_username, password))
                    if resp.status_code == 200:
                        break
                except requests.exceptions.RequestException:
                    continue

    # -- EE gating -----------------------------------------------------------

    def _require_ipc_supported(self):
        """Client certificate authentication is Enterprise-only, so the whole
        suite is."""
        if not self.cluster_util.is_enterprise_edition(self.cluster):
            self.fail(
                "The internal identity password check requires an Enterprise "
                "Edition cluster."
            )

    # -- Self-healing preconditions ------------------------------------------

    def _self_heal_stuck_n2n_strict(self):
        """
        Turn node-to-node encryption off on any node whose 8091 refuses
        connections -- what an aborted run left at 'strict' looks like.

        Under strict the framework's whole setUp, which talks plain HTTP to
        8091, fails before the suite can report anything. couchbase-cli
        over SSH against localhost is not affected, so it is used here.
        Same constraints as _self_heal_stuck_client_cert_auth: runs before
        super().setUp(), uses print(), best-effort, never raises.
        """
        for server in TestInputSingleton.input.servers:
            try:
                requests.get(f"http://{server.ip}:8091/pools", timeout=10)
                continue
            except requests.exceptions.ConnectionError:
                pass
            except requests.exceptions.RequestException:
                continue
            print(f"[IPCBase] {server.ip} refuses 8091 -- assuming a "
                  f"previous run left n2n encryption at 'strict'; turning "
                  f"it off over SSH before setUp().")
            try:
                shell = RemoteMachineShellConnection(server)
                try:
                    cb_cli = CbCli(shell, username=server.rest_username,
                                   password=server.rest_password,
                                   no_ssl_verify=True)
                    cb_cli.set_n2n_encryption_level(level="control")
                    cb_cli.disable_n2n_encryption()
                finally:
                    shell.disconnect()
            except Exception as exc:
                print(f"[IPCBase] n2n strict self-heal on {server.ip} "
                      f"failed: {exc}")

    def _self_heal_stuck_client_cert_auth(self):
        """
        Reset clientCertAuth to 'disable' if an aborted run left it 'mandatory'.

        Left mandatory, every later HTTPS call -- including the framework's own
        setUp -- fails the TLS handshake with "certificate required", so the
        suite cannot even reach the point of reporting a real failure. Uses the
        plain HTTP port to get underneath the TLS layer.

        Runs before super().setUp(), so self.cluster and self.log do not exist
        yet; uses TestInputSingleton and print(). Best-effort: a genuinely
        down node should surface during the real setUp, not here.
        """
        server = TestInputSingleton.input.servers[0]
        base_url = f"http://{server.ip}:8091"
        auth = (server.rest_username, server.rest_password)

        try:
            resp = requests.get(
                f"{base_url}/settings/clientCertAuth", auth=auth, timeout=30
            )
            resp.raise_for_status()

            if resp.json().get("state") == "mandatory":
                print(
                    f"[IPCBase] {server.ip} was stuck with "
                    f"clientCertAuth='mandatory'. Resetting to 'disable' via "
                    f"HTTP before setUp()."
                )
                reset = requests.post(
                    f"{base_url}/settings/clientCertAuth", auth=auth, timeout=30,
                    headers={"Content-Type": "application/json"},
                    json={"state": "disable", "prefixes": []},
                )
                reset.raise_for_status()
        except requests.exceptions.RequestException:
            pass

    def _self_heal_stuck_trusted_cas(self):
        """
        Untrust leftover CAs from a previous run before this test trusts its own.

        Tries to delete every CA rather than guessing which one is the node's
        own: CA ids are a plain counter, and a freshly provisioned node has
        already rotated past id 0 by the time node-init finishes. The server
        refuses to delete a CA that is actually in use by a node's current
        certificate, so attempting all of them removes exactly the orphans and
        leaves the real one alone. Best-effort: logs, never raises.
        """
        try:
            status, content = self.rest.get_trusted_CAs()
            if not status:
                raise RuntimeError(f"GET trustedCAs failed: {content}")
            removed = 0
            for entry in json.loads(content):
                ca_id = entry.get("id")
                try:
                    del_status, _, _ = self.rest.delete_trusted_CA(ca_id)
                    if del_status:
                        removed += 1
                except Exception as exc:
                    # One failed delete must not abandon the rest of the pass,
                    # or a single hiccup carries every other stale CA into the
                    # next test too.
                    self.log.warning(
                        f"Trusted CA self-heal: delete of id={ca_id} failed, "
                        f"continuing with the rest: {exc}"
                    )
            if removed > 0:
                self.log.warning(
                    f"{self.cluster.master.ip} had {removed} stale trusted "
                    f"CA(s) from a previous run -- untrusted them before this "
                    f"test starts."
                )
        except Exception as exc:
            self.log.warning(f"Trusted CA self-heal error: {exc}")

        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            ca_dir = self.crl_utils._ca_dir(shell)
            # Quote the directory but leave the glob outside it -- the Windows
            # install path contains a space, and unquoted it word-splits into
            # two rm arguments that silently match nothing.
            shell.execute_command(f"rm -f {shlex.quote(ca_dir)}/*")
        except Exception as exc:
            self.log.warning(f"Trusted CA inbox/CA cleanup error: {exc}")
        finally:
            shell.disconnect()

    # -- Fixture helpers (thin wrappers over CRLUtils) -----------------------

    def _trust_ca_on_cluster(self, ca_cert, server=None):
        self.crl_utils.trust_ca_on_cluster(
            self.rest, server or self.cluster.master, ca_cert
        )

    def _enable_client_cert_auth(self, state="enable", prefixes=None):
        self.crl_utils.enable_client_cert_auth(
            self.cluster.master, state=state, prefixes=prefixes
        )

    def _disable_client_cert_auth(self):
        self._set_client_cert_auth_http("disable")

    DEFAULT_CCA_PREFIXES = [
        {"path": "subject.cn", "prefix": "", "delimiter": ""}]

    def _set_client_cert_auth_http(self, state, prefixes=None):
        """
        Set clientCertAuth over plain HTTP 8091. The framework's own REST
        goes over HTTPS without a client certificate, so it cannot switch
        'mandatory' back off, or do anything else while it is on.

        Always sends at least one prefix rule: memcached rejects an empty
        'prefixes' array and would be left enforcing the previous state
        until restarted.
        """
        IPCUtils.set_client_cert_auth(
            self.cluster.master, state,
            prefixes or self.DEFAULT_CCA_PREFIXES).raise_for_status()

    @staticmethod
    def _cert_der_from_path(cert_path):
        with open(cert_path, "rb") as f:
            cert = x509.load_pem_x509_certificate(f.read())
        return cert.public_bytes(serialization.Encoding.DER)

    def _write_temp_pem(self, pem_bytes, suffix=".pem"):
        return self.crl_utils.write_temp_pem(pem_bytes, suffix=suffix)

    def _cleanup_temp_pem_files(self):
        self.crl_utils.cleanup_temp_pem_files()

    def _cleanup_trusted_cas(self):
        self.crl_utils.cleanup_trusted_cas(self.rest)

    # -- RBAC helpers --------------------------------------------------------

    def _create_rbac_test_user(self, username, role, password="Couchbase@1234"):
        RbacUtils(self.cluster.master)._create_user_and_grant_role(
            username, role, password=password
        )
        self._rbac_users.append(username)
        return username, password

    def _set_rbac_roles(self, username, roles):
        """Replace an existing local user's roles (comma-separated)."""
        RbacUtils(self.cluster.master)._update_user_roles(username, roles)

    def _cleanup_rbac_users(self):
        for username in self._rbac_users:
            try:
                self.rest.delete_builtin_user(username)
            except Exception as exc:
                self.log.warning(
                    f"Failed to delete RBAC user {username}: {exc}"
                )
        self._rbac_users = []
