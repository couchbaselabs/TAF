import json
import time
import uuid

import requests
from cryptography.x509.oid import ExtendedKeyUsageOID
from membase.api.rest_client import RestConnection
from shell_util.remote_connection import RemoteMachineShellConnection

from couchbase_utils.cb_tools.cb_cli import CbCli
from couchbase_utils.security_utils.crl_utils import CRLUtils
from couchbase_utils.security_utils.pkey_passphrase_utils import (
    PkeyPassphraseUtils,
)
from pytests.onPrem_basetestcase import ClusterSetup


class PkeyPassphraseBase(ClusterSetup):
    """
    Base for private key passphrase revalidation tests.

    ns_server retries the validation of a node cert or client cert private
    key every 5 s while it fails, reloading the passphrase each time. The
    tests break the passphrase source of the *client* cert key on one node
    (the target), make sure retries keep running, including across a node
    cert validation, then fix the source and check the key recovers.

    The node cert keys are never broken: a node whose node cert key can't be
    loaded at startup restarts in a loop with 8091 down.

    Params:
        passphrase_type: script | rest -- source of the target's client key
            passphrase
        failure: wrong | unavailable -- the source gives a wrong passphrase,
            or none at all (script exits non-zero / REST refused, then 404)
        n2n: True runs the node-to-node checks; needs nodes_init >= 2
        n2n_level: node-to-node encryption level while n2n is on
        mock_rest_port: port of the REST passphrase endpoint on the target
    """

    # Each first string is today's wording; each second one is the older
    # wording (8.0.0 GA included), where this test has to fail for the right
    # reason.
    CLIENT_FAILED = [
        "Certificate and private key (client_cert) validation failed",
        "Private key (client_cert) passphrase validation failed",
    ]
    CLIENT_OK = [
        "Certificate and private key (client_cert) validation succeeded",
        "Private key (client_cert) passphrase validation suceeded",
    ]
    NODE_OK = [
        "Certificate and private key (node_cert) validation succeeded",
        "Private key (node_cert) passphrase validation suceeded",
    ]
    CLIENT_RETRY = "Revalidation of client_cert private key is triggered"
    DIST_CLIENT_UPDATED = "Updated client ssl_dist_opts (cert and private key)"
    BAD_PASSPHRASE_ERROR = "Failed to decrypt provided private key"

    RETRY_INTERVAL = 5
    INTERNAL_CLIENT_SAN = "internal@internal.couchbase.com"
    CA_CN = "PkeyPassphraseTestCA"

    def setUp(self):
        super().setUp()
        self.passphrase_type = self.input.param("passphrase_type", "script")
        self.failure = self.input.param("failure", "wrong")
        self.n2n = self.input.param("n2n", False)
        self.n2n_level = self.input.param("n2n_level", "all")
        self.mock_rest_port = self.input.param("mock_rest_port", 18999)

        self.nodes = self.cluster.servers[:self.nodes_init]
        if self.n2n and len(self.nodes) < 2:
            self.fail("n2n=True needs nodes_init >= 2")
        self.target = self.nodes[-1]
        self.peer = self.nodes[0] if len(self.nodes) > 1 else None

        self.util = PkeyPassphraseUtils
        self.crl_utils = CRLUtils(log=self.log)
        self.rest = RestConnection(self.cluster.master)

        # Set as the test changes the cluster; cleanup also looks at the
        # cluster itself, so it undoes what a previous run left behind too.
        self._target_client_cert_loaded = False
        self._mock_started = False
        self._client_cert_auth_on = False
        self._n2n_on = False

        # One shell for every debug.log read on the target.
        self.target_shell = RemoteMachineShellConnection(self.target)

        # unittest skips tearDown when setUp raises, so undo anything done
        # here before re-raising.
        try:
            # A run that failed and couldn't clean up must not fail this one.
            failures = self._cleanup(what="setUp")
            if failures:
                self.fail(f"Couldn't clean up what an earlier run left on "
                          f"the cluster: {failures}")

            # n2n=False needs node-to-node encryption off: with it on, a node
            # cert upload is refused while the client key is broken (the
            # upload's test connection uses that key). TAF turns it on by
            # default; enforce_tls=False keeps it off.
            if not self.n2n and self.n2n_on_nodes():
                self.fail("Node-to-node encryption is on; n2n=False variants "
                          "need enforce_tls=False")

            self.passphrase = uuid.uuid4().hex
            self.ca_cert, self.ca_key = self.crl_utils.generate_ca(self.CA_CN)
            self.crl_utils.trust_ca_on_cluster(
                self.rest, self.cluster.master, self.ca_cert)
        except Exception:
            self._cleanup(what="setUp failure")
            self.target_shell.disconnect()
            raise

    def tearDown(self):
        failures = self._cleanup(what="tearDown")
        self.target_shell.disconnect()
        super().tearDown()
        if failures:
            # Fail here, so the cluster state is blamed on this test and not
            # on whichever test runs next.
            self.fail(f"tearDown left the cluster dirty: {failures}")

    def _cleanup(self, what):
        """Put the cluster back as the test found it. Every step runs even if
        an earlier one failed; returns the steps that failed.

        The target's passphrase source is healed first: with n2n on, a node
        whose client key can't be loaded can't open connections to its
        peers. Uploaded certs are dropped before the test CA is untrusted,
        which is refused while a cert issued by it is in use."""
        steps = [
            ("heal passphrase source", self._heal_passphrase_source),
            ("clientCertAuth disable", self._disable_client_cert_auth),
            ("n2n off", self._disable_n2n),
            ("drop uploaded certs", self._drop_uploaded_certs),
            ("untrust CA", self._untrust_ca),
            ("stop mock server", self._stop_mock_server),
            ("remove fixture files", self._remove_fixture_files),
        ]
        failures = []
        for name, step in steps:
            try:
                step()
            except Exception as exc:
                self.log.error(f"{what}: {name} failed: {exc}")
                failures.append(f"{name}: {exc}")
        return failures

    # ── certificates ────────────────────────────────────────────────────────

    def new_node_cert(self, server):
        """A node cert for `server` from the test CA."""
        cert, key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, cn=server.ip,
            extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH,
                                ExtendedKeyUsageOID.CLIENT_AUTH],
            dns_names=[server.ip])
        return cert, key

    def new_client_cert(self, cn="pkey_passphrase_client"):
        """A node client cert. ns_server only loads one carrying the
        internal identity SAN."""
        cert, key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, cn=cn,
            email_names=[self.INTERNAL_CLIENT_SAN])
        return cert, key

    def load_node_cert(self, server):
        """A new node cert (unencrypted key) on `server`."""
        cert, key = self.new_node_cert(server)
        self.crl_utils.deploy_node_cert(RestConnection(server), server,
                                        cert, key)

    def load_plain_client_cert(self, server):
        """A client cert with an unencrypted key -- for the nodes whose
        client key the test doesn't break."""
        cert, key = self.new_client_cert()
        self.crl_utils.deploy_client_cert(server, cert, key)

    def load_target_client_cert(self):
        """The target's client cert, its key encrypted with self.passphrase,
        which the source under test (script or REST) gives."""
        self.util.set_passphrase_file(self.target, self.passphrase)
        if self.passphrase_type == "script":
            settings = self.util.script_passphrase(
                self.util.install_passphrase_script(self.target))
        elif self.passphrase_type == "rest":
            settings = self.util.rest_passphrase(self.start_mock_server())
        else:
            self.fail(f"Unsupported passphrase_type {self.passphrase_type}")
        cert, key = self.new_client_cert()
        self._target_client_cert_loaded = True
        resp = self.util.load_client_cert(
            self.target, cert,
            self.util.encrypted_key_pem(key, self.passphrase), settings)
        if resp.status_code != 200:
            self.fail(f"Client cert upload with {self.passphrase_type} "
                      f"passphrase on {self.target.ip} failed: "
                      f"{resp.status_code} {resp.text}")

    # ── passphrase source ───────────────────────────────────────────────────

    def start_mock_server(self):
        self._mock_started = True
        return self.util.start_passphrase_endpoint(self.target,
                                                   self.mock_rest_port)

    def stop_mock_server(self):
        self.util.stop_passphrase_endpoint(self.target, self.mock_rest_port)

    def break_passphrase_source(self):
        """Make the source fail the way `failure` says. For rest +
        unavailable the server is stopped (connection refused)."""
        if self.failure == "wrong":
            self.util.set_passphrase_file(self.target,
                                          "wrong" + uuid.uuid4().hex)
        elif self.failure == "unavailable":
            self.util.set_passphrase_file(self.target, None)
            if self.passphrase_type == "rest":
                self.stop_mock_server()
        else:
            self.fail(f"Unsupported failure {self.failure}")

    def fix_passphrase_source(self):
        """Give the source the right passphrase again. For rest +
        unavailable the server comes back first without the file, so a 404
        is retried through as well, then the file is restored. Returns the
        node's time when the right passphrase became available."""
        if self.passphrase_type == "rest" and self.failure == "unavailable":
            self.start_mock_server()
            offset = self.log_offset()
            self.wait_for_log(offset, self.CLIENT_RETRY,
                              count=2, what="client_cert retry while 404")
        return self.util.set_passphrase_file(self.target, self.passphrase)

    # ── node control ────────────────────────────────────────────────────────

    def restart_target(self):
        shell = RemoteMachineShellConnection(self.target)
        try:
            shell.restart_couchbase()
        finally:
            shell.disconnect()
        if not RestConnection(self.target).is_ns_server_running(300):
            self.fail(f"{self.target.ip}: ns_server not up after restart")

    def trigger_node_cert_validation(self):
        """Ask ns_ssl_services_setup to validate the node cert key -- what a
        node cert upload sends it. Used with n2n on, where an upload on the
        target would be refused (its test connection uses the client key
        that is broken)."""
        self.diag_eval(self.target,
                       "ns_ssl_services_setup ! {validate_pkey, node_cert}.")

    # ── checks ──────────────────────────────────────────────────────────────

    def diag_eval(self, server, code):
        status, content = RestConnection(server).diag_eval(code)
        if not status:
            self.fail(f"diag/eval on {server.ip} failed: {code!r}: {content}")
        if isinstance(content, bytes):
            content = content.decode()
        return content.strip()

    def client_key_status(self, server=None):
        """'ok' if ns_secrets has the client cert and key loaded, else the
        error -- the key itself is never printed."""
        return self.diag_eval(
            server or self.target,
            "case (ns_secrets:get_cert_and_pkey(client_cert))() of "
            "{ok, _} -> ok; Error -> Error end.")

    def flush_target_log(self):
        """Make the target write out the log lines it holds back: ale
        batches debug.log writes for up to 1 s, so a line logged just before
        a read may not be in the file yet. Best effort -- ns_server may be
        down (restart); the reads around it are polled anyway."""
        status, content = RestConnection(self.target).diag_eval(
            "ale:sync_all_sinks().", print_log=False)
        if not status:
            self.log.warning(f"{self.target.ip}: ale:sync_all_sinks() "
                             f"failed: {content}")

    def log_offset(self):
        """Where the target's debug.log ends, with everything logged so far
        written out, so that no line from before it is read as later."""
        self.flush_target_log()
        return self.util.log_position(self.target_shell)

    def log_lines_since(self, offset, patterns):
        self.flush_target_log()
        return self.util.log_lines_since(self.target_shell, offset, patterns)

    def log_time(self, line):
        """The timestamp of a debug.log line; fails on a line without one."""
        at = self.util.log_time(line)
        if at is None:
            self.fail(f"No timestamp in debug.log line: {line!r}")
        return at

    def wait_for_log(self, offset, patterns, count=1, timeout=60,
                     what=None):
        """Wait until the target's debug.log has `count` lines matching
        `patterns` after line `offset`. Returns them."""
        deadline = time.time() + timeout
        lines = []
        while time.time() < deadline:
            lines = self.log_lines_since(offset, patterns)
            if len(lines) >= count:
                return lines
            time.sleep(2)
        self.fail(f"{self.target.ip}: expected {count} debug.log line(s) "
                  f"{what or patterns!r} within {timeout}s, got "
                  f"{len(lines)}: {lines}")

    def assert_retries_continue(self, offset, what):
        """At least 2 client_cert retries after `offset`, RETRY_INTERVAL
        apart, each failing."""
        retries = self.wait_for_log(offset, self.CLIENT_RETRY, count=2,
                                    timeout=4 * self.RETRY_INTERVAL + 10,
                                    what=f"client_cert retries {what}")
        self.wait_for_log(offset, self.CLIENT_FAILED, count=2,
                          timeout=4 * self.RETRY_INTERVAL + 10,
                          what=f"client_cert validation failures {what}")
        times = [self.log_time(line) for line in retries[:2]]
        gap = (times[1] - times[0]).total_seconds()
        # A retry is scheduled RETRY_INTERVAL after the previous validation
        # fails, so the gap is the interval plus the time that took.
        if not self.RETRY_INTERVAL - 0.5 <= gap <= self.RETRY_INTERVAL + 3:
            self.fail(f"client_cert retries {what} {gap:.1f}s apart, "
                      f"expected ~{self.RETRY_INTERVAL}s: {retries[:2]}")
        status = self.client_key_status()
        if status == "ok":
            self.fail(f"client_cert key loaded {what}, expected an error")

    def assert_recovers_on_first_retry(self, offset, fixed_at):
        """The client key loads on the first retry after `fixed_at` (node
        time the right passphrase became available): at most one retry
        starts after it before the success line. None is fine too -- a
        retry that started just before the fix reads the fixed source."""
        success = self.wait_for_log(offset, self.CLIENT_OK,
                                    timeout=2 * self.RETRY_INTERVAL + 10,
                                    what="client_cert validation success")
        success_at = self.log_time(success[0])
        retries = [line for line in self.log_lines_since(
                       offset, self.CLIENT_RETRY)
                   if fixed_at < self.log_time(line) <= success_at]
        if len(retries) > 1:
            self.fail(f"client_cert key loaded only on retry "
                      f"{len(retries)} after the fix: {retries}")
        status = self.client_key_status()
        if status != "ok":
            self.fail(f"client_cert key not loaded after the fix: {status}")

    def assert_stored_settings_load(self):
        """Make the target reload the client key with the passphrase
        settings it has stored (revalidate_pkey reads them from ns_config),
        and check it loads -- what a restart would do, faster. Catches a
        refused reload having overwritten the stored settings."""
        offset = self.log_offset()
        self.diag_eval(
            self.target,
            "ns_ssl_services_setup ! {revalidate_pkey, client_cert}.")
        self.wait_for_log(offset, self.CLIENT_OK,
                          what="revalidation with the stored settings")
        status = self.client_key_status()
        if status != "ok":
            self.fail(f"client_cert key not loaded with the stored "
                      f"settings: {status}")

    def assert_no_retries_for(self, seconds):
        offset = self.log_offset()
        time.sleep(seconds)
        lines = self.log_lines_since(offset, self.CLIENT_RETRY)
        if lines:
            self.fail(f"client_cert revalidation still running "
                      f"{seconds}s after it succeeded: {lines}")

    # ── node-to-node ────────────────────────────────────────────────────────

    def enable_n2n(self):
        """clientCertAuth hybrid, then node-to-node encryption at n2n_level
        on every node, checked on every node."""
        self._client_cert_auth_on = True
        CRLUtils.enable_client_cert_auth(self.cluster.master, state="hybrid")
        self._n2n_on = True
        self.set_n2n(enable=True)
        levels = self.n2n_levels()
        if any(level != self.n2n_level for level in levels.values()):
            self.fail(f"Node-to-node encryption not on at {self.n2n_level} "
                      f"on every node: {levels}")

    def n2n_levels(self):
        """{ip: cluster encryption level, as each node reports it}. The
        level is cluster-wide, and reported only while every node has
        node-to-node encryption on (None otherwise): a level here proves all
        nodes are on, but None doesn't say which node is off -- use
        node_encryption() for that."""
        return {server.ip: self.cluster_util.get_encryption_level_on_node(
                    server) for server in self.nodes}

    def node_encryption(self):
        """{ip: True/False}, each cluster node's own node-to-node encryption
        state, from /pools/default nodes[].nodeEncryption."""
        nodes = self.rest.get_pools_default().get("nodes", [])
        if not nodes:
            raise Exception("GET /pools/default returned no nodes")
        return {node["hostname"].rsplit(":", 1)[0].strip("[]"):
                node.get("nodeEncryption") is True for node in nodes}

    def n2n_on_nodes(self):
        return sorted(ip for ip, on in self.node_encryption().items() if on)

    def _run_cli(self, server, action, **kwargs):
        """Run CbCli.<action> on `server` and raise on a refusal:
        couchbase-cli prints it on stdout, which CbCli doesn't raise on."""
        shell = RemoteMachineShellConnection(server)
        try:
            output = getattr(CbCli(shell, no_ssl_verify=True), action)(
                **kwargs)
        finally:
            shell.disconnect()
        errors = [line for line in output or [] if "ERROR" in line]
        if errors:
            raise Exception(f"{server.ip}: {action}{kwargs or ''} refused: "
                            f"{errors}")
        return output

    def _autofailover_settings(self):
        """settings/autoFailover as JSON: AutoFailoverSettings has no
        failoverPreserveDurabilityMajority, which a restore needs too."""
        master = self.cluster.master
        resp = requests.get(
            f"http://{master.ip}:8091/settings/autoFailover",
            auth=(master.rest_username, master.rest_password), timeout=30)
        if resp.status_code != 200:
            raise Exception(f"GET settings/autoFailover: "
                            f"{resp.status_code} {resp.text}")
        return resp.json()

    def set_n2n(self, enable):
        """Turn node-to-node encryption on (at n2n_level) or off on every
        node of the cluster.

        ns_server refuses either while auto-failover is on, so it is turned
        off for it and restored after, whatever happens. The level is
        cluster-wide and can be set only once every node is on, and a node
        can't be turned off while the cluster is encrypted (level all or
        strict). So: on every node, then the level once; or the level back
        to control once, then off every node. Only nodes not already in the
        wanted state are changed, so a cluster an earlier run left half on
        is handled too."""
        prior = self._autofailover_settings()
        if prior["enabled"] and not self.rest.update_autofailover_settings(
                False, prior["timeout"]):
            raise Exception("Couldn't disable auto-failover")
        try:
            states = self.node_encryption()
            servers = {server.ip: server for server in self.cluster.servers}
            to_change = [ip for ip, on in states.items() if on != enable]
            unknown = [ip for ip in to_change if ip not in servers]
            if unknown:
                raise Exception(f"No server entry for cluster nodes "
                                f"{unknown} (/pools/default: {states})")
            if enable:
                for ip in to_change:
                    self._run_cli(servers[ip], "enable_n2n_encryption")
                self.wait_for_nodes_healthy()
                self._run_cli(self.cluster.master,
                              "set_n2n_encryption_level",
                              level=self.n2n_level)
            else:
                if all(states.values()):
                    self._run_cli(self.cluster.master,
                                  "set_n2n_encryption_level",
                                  level="control")
                for ip in to_change:
                    self._run_cli(servers[ip], "disable_n2n_encryption")
            self.wait_for_nodes_healthy()
        finally:
            if prior["enabled"] and not \
                    self.rest.update_autofailover_settings(
                        True, prior["timeout"],
                        enable_disk_failure=prior[
                            "failoverOnDataDiskIssues"]["enabled"],
                        disk_timeout=prior[
                            "failoverOnDataDiskIssues"]["timePeriod"],
                        maxCount=prior["maxCount"],
                        preserve_durability_during_auto_fo=prior.get(
                            "failoverPreserveDurabilityMajority", False)):
                self.log.error(f"Couldn't restore auto-failover settings "
                               f"{prior}")

    def wait_for_nodes_healthy(self, timeout=120):
        """Every node in the cluster healthy, as /pools/default reports it.
        Toggling node-to-node encryption, and regenerating certificates,
        leave nodes briefly unhealthy, and regenerateCertificate is refused
        while any node is."""
        deadline = time.time() + timeout
        unhealthy = None
        while time.time() < deadline:
            try:
                nodes = self.rest.get_pools_default().get("nodes", [])
                unhealthy = [node.get("hostname") for node in nodes
                             if node.get("status") != "healthy"]
                if nodes and not unhealthy:
                    return
            except Exception as exc:
                unhealthy = str(exc)
            time.sleep(3)
        raise Exception(f"Nodes not healthy within {timeout}s: {unhealthy}")

    def n2n_state(self):
        """What the target's outgoing TLS looks like, from the target:
        dist_connect -- reconnecting to the peer's Erlang node,
        tls_18091 -- a client TLS connection to the peer's 18091 with the
            options services use,
        pkey_updated -- cb_dist's client_pkey_updated."""
        peer_node = f"'ns_1@{self.peer.ip}'"
        dist_connect = self.diag_eval(
            self.target,
            f"erlang:disconnect_node({peer_node}), timer:sleep(500), "
            f"net_kernel:connect_node({peer_node}).")
        tls = self.diag_eval(
            self.target,
            "try ssl:connect(\"" + self.peer.ip + "\", 18091, "
            "ns_ssl_services_setup:tls_client_opts(ns_config:latest(), [], "
            "key), 10000) of {ok, S} -> ssl:close(S), ok; E -> E "
            "catch C:R -> {C, R} end.")
        pkey_updated = self.diag_eval(
            self.target,
            "proplists:get_value(client_pkey_updated, cb_dist:status()).")
        return {"dist_connect": dist_connect, "tls_18091": tls,
                "pkey_updated": pkey_updated}

    def wait_for_n2n_state(self, expected, timeout=60):
        """Wait until n2n_state() == expected ({key: value})."""
        deadline = time.time() + timeout
        state = None
        while time.time() < deadline:
            state = self.n2n_state()
            if all(state[k] == v for k, v in expected.items()):
                return state
            time.sleep(3)
        self.fail(f"{self.target.ip}: n2n state {state}, expected {expected}")

    # ── tearDown steps ──────────────────────────────────────────────────────

    def _heal_passphrase_source(self):
        """Give the target's client key its passphrase back, so it loads
        before n2n is turned off (only this run's key: a key left by an
        earlier run is replaced when the uploaded certs are dropped)."""
        if not self._target_client_cert_loaded:
            return
        self.util.set_passphrase_file(self.target, self.passphrase)
        if self._mock_started:
            # Stop first: the endpoint may still be running.
            self.stop_mock_server()
            self.util.start_passphrase_endpoint(self.target,
                                                self.mock_rest_port)
        if self.client_key_status() == "ok":
            return
        # Don't wait for the next 5 s retry.
        self.diag_eval(self.target,
                       "ns_ssl_services_setup ! {revalidate_pkey, client_cert}.")
        deadline = time.time() + 30
        while time.time() < deadline:
            status = self.client_key_status()
            if status == "ok":
                return
            time.sleep(2)
        raise Exception(f"client_cert key still not loaded: {status}")

    def _disable_client_cert_auth(self):
        """Always: disable is the default state, and it may have been left
        on by an earlier run."""
        CRLUtils.disable_client_cert_auth(self.cluster.master)
        self._client_cert_auth_on = False

    def _disable_n2n(self):
        """Off on every node where it is on, unless the run itself turned it
        on (enforce_tls=True), which the base class undoes."""
        if self._n2n_on or (not self.enforce_tls and self.n2n_on_nodes()):
            self.set_n2n(enable=False)
            still_on = self.n2n_on_nodes()
            if still_on:
                raise Exception(f"node-to-node encryption still on: "
                                f"{still_on}")
        self._n2n_on = False

    def _test_ca_ids(self):
        status, content = self.rest.get_trusted_CAs()
        if not status:
            raise Exception(f"GET trustedCAs failed: {content}")
        return [ca["id"] for ca in json.loads(content)
                if f"CN={self.CA_CN}" in ca.get("subject", "")]

    def _drop_uploaded_certs(self):
        """Back to generated certificates on every node, if the test CA is
        trusted (by this run or one that didn't clean up): only then can the
        certs this suite uploads be there. Waits for every node to be healthy
        before (regenerateCertificate is refused otherwise) and after."""
        if not self._test_ca_ids():
            return
        self.wait_for_nodes_healthy()
        resp = self.util.drop_uploaded_certs(self.cluster.master)
        if resp.status_code != 200:
            raise Exception(f"{resp.status_code} {resp.text}")
        for server in self.nodes:
            if not RestConnection(server).is_ns_server_running(120):
                raise Exception(f"{server.ip}: ns_server not up after the "
                                f"certificates were regenerated")
        self.wait_for_nodes_healthy()

    def _untrust_ca(self):
        """Untrust the test CA, found by CN: that also finds one an earlier
        run left trusted."""
        refused = []
        for ca_id in self._test_ca_ids():
            ok, body, _ = self.rest.delete_trusted_CA(ca_id)
            if not ok:
                refused.append((ca_id, body))
        if refused:
            raise Exception(f"trusted CA delete refused: {refused}")

    def _stop_mock_server(self):
        """Always: an endpoint an earlier run left would keep the port."""
        self.stop_mock_server()
        self._mock_started = False

    def _remove_fixture_files(self):
        self.target_shell.execute_command(
            f"rm -rf {self.util.PASS_DIR} {self.util.PASS_SCRIPT} "
            f"{self.util.HTTP_SERVER_LOG}")
        for server in self.nodes:
            self.util.remove_inbox_files(server)
