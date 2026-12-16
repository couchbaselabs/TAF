import base64
import concurrent.futures
import datetime
import hashlib
import json
import socket
import ssl
import statistics
import threading
import time
import uuid

import requests
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.x509.oid import ExtendedKeyUsageOID
from membase.api.rest_client import RestConnection
from shell_util.remote_connection import RemoteMachineShellConnection

from couchbase_utils.security_utils.crl_utils import (
    audit_keyword_count,
    cleanup_url_poll_crl_env,
    find_remote_pid,
    get_audit_event,
    grep_remote_log,
    remove_url_crl_file,
    set_url_crl_body,
    setup_url_poll_crl_env,
    tail_remote_log,
    wait_for_remote_pid,
)
from couchbase_utils.security_utils.jwt_utils import remote_write_file_b64
from pytests.security.crl_base import CRLBase


class CRLTest(CRLBase):
    """Consolidated CRL (Certificate Revocation List) test suite."""

    MGMT_PORT = 18091
    KV_SSL_PORT = 11207
    CAPI_SSL_PORT = 18092
    AUDIT_LOG_PATH = "/opt/couchbase/var/lib/couchbase/logs/current-audit.log"
    DEBUG_LOG_PATH = "/opt/couchbase/var/lib/couchbase/logs/debug.log"

    # ── Shared mTLS handshake helpers ────────────────────────────────────────

    def _handshake_ok(self, cert_path, key_path, host=None):
        """
        True if the TLS handshake completes (any HTTP response received).
        False if it's rejected at the TLS layer (revoked/untrusted client
        cert) — a revoked cert never gets far enough to receive an HTTP
        response, so this is a connection-level check, not a status-code one.

        `host` defaults to master; pass another node's IP to prove a CRL's
        effect is (or isn't) per-node, rather than only that the file is
        listed per-node.
        """
        try:
            self.crl_utils.perform_mtls_handshake(
                host or self.cluster.master.ip, self.MGMT_PORT, cert_path, key_path,
            )
            return True
        except requests.exceptions.SSLError:
            return False

    def _wait_until_handshake(self, cert_path, key_path, expect_ok, deadline,
                               interval=3):
        """
        Poll (not a flat sleep) until _handshake_ok matches expect_ok or the
        wall-clock `deadline` (a datetime) passes. Needed because CRL
        validity transitions are real wall-clock events on the server side,
        not something a test can mock.
        """
        self.log.info(
            f"Polling every {interval}s for handshake expect_ok={expect_ok} "
            f"(deadline {deadline})"
        )
        while datetime.datetime.now(datetime.timezone.utc) < deadline:
            if self._handshake_ok(cert_path, key_path) == expect_ok:
                self.log.info(f"Reached expect_ok={expect_ok} as expected")
                return
            time.sleep(interval)
        self.fail(
            f"Handshake did not reach expect_ok={expect_ok} before deadline {deadline}"
        )

    def _wait_for_url_crl_reload(self, url, expected_result, timeout=40,
                                  expected_error=None, interval=3):
        """
        Poll diagnostics/status until the URL-sourced CRL entry for `url`
        reports lastReload.result == expected_result (and, when given, an
        entry in lastReload.errors containing `expected_error`, matched
        case-insensitively). Returns that entry; self.fail()s on timeout,
        quoting the last entry seen so a failure is diagnosable.

        URL entries are keyed in crlFiles by the URL itself rather than by
        the sha256-based on-disk filename (cb_crl_manager's build_status_map
        sets `filename => iolist_to_binary(URL)`), so the URL is the lookup
        key here.
        """
        node_key = f"{self.cluster.master.ip}:8091"
        deadline = time.monotonic() + timeout
        last_entry = None
        while time.monotonic() < deadline:
            status, content = self.crl_utils.diagnostics_status(self.rest)
            if status:
                entry = self.crl_utils.find_diagnostics_file_entry(
                    content, node_key, url
                )
                if entry is not None:
                    last_entry = entry
                    errors = entry.get("lastReload", {}).get("errors") or []
                    error_ok = (
                        expected_error is None
                        or any(expected_error.lower() in str(e).lower() for e in errors)
                    )
                    if entry["lastReload"].get("result") == expected_result and error_ok:
                        return entry
            time.sleep(interval)
        self.fail(
            f"URL CRL entry for {url} never reached lastReload.result="
            f"{expected_result!r}"
            + (f" with an error containing {expected_error!r}" if expected_error else "")
            + f" within {timeout}s. Last entry seen: {last_entry}"
        )

    def _wait_for_dir_crl_status(self, filename, expected_cache_status,
                                  timeout=20, interval=2):
        """
        Poll diagnostics/status until the directory-poll-sourced CRL entry
        for `filename` reports cacheStatus == expected_cache_status.
        Returns that entry; self.fail()s on timeout.
        """
        node_key = f"{self.cluster.master.ip}:8091"
        deadline = time.monotonic() + timeout
        last_entry = None
        while time.monotonic() < deadline:
            status, content = self.crl_utils.diagnostics_status(self.rest)
            if status:
                entry = self.crl_utils.find_diagnostics_file_entry(
                    content, node_key, filename
                )
                if entry is not None:
                    last_entry = entry
                    if entry.get("cacheStatus") == expected_cache_status:
                        return entry
            time.sleep(interval)
        self.fail(
            f"Directory CRL entry for {filename} never reached "
            f"cacheStatus={expected_cache_status!r} within {timeout}s. "
            f"Last entry seen: {last_entry}"
        )

    def _wait_for_node_crl_reload(self, node_key, filename, expected_result,
                                   timeout=60, interval=3):
        """
        Poll diagnostics/status (scoped to node_key via the `nodes` param, so
        the RPC targets that node specifically) until the entry for
        `filename` reports lastReload.result == expected_result. Returns
        (entry, observed_results) -- observed_results is every distinct
        result value seen along the way, purely for diagnostic logging: a
        transitional state like notYetSynced can resolve between one poll
        and the next, so its absence from this list is not itself a failure.
        self.fail()s only if expected_result is never reached.
        """
        deadline = time.monotonic() + timeout
        observed_results = []
        last_entry = None
        while time.monotonic() < deadline:
            status, content = self.crl_utils.diagnostics_status(self.rest, nodes=[node_key])
            if status:
                entry = self.crl_utils.find_diagnostics_file_entry(
                    content, node_key, filename
                )
                if entry is not None:
                    last_entry = entry
                    result = entry.get("lastReload", {}).get("result")
                    if not observed_results or observed_results[-1] != result:
                        observed_results.append(result)
                    if result == expected_result:
                        return entry, observed_results
            time.sleep(interval)
        self.fail(
            f"{node_key}'s entry for {filename} never reached "
            f"lastReload.result={expected_result!r} within {timeout}s. "
            f"Results observed along the way: {observed_results}. "
            f"Last entry seen: {last_entry}"
        )

    def _n2n_node_healthy_active(self, master, ip):
        """True if `ip` currently shows status=healthy under an active
        clusterMembership per /pools/default (queried against `master`).
        Used for nodeToNode enforcement checks -- the internal cb_dist
        channel isn't reachable via an mTLS handshake probe the way
        clientAuth-scoped listeners are, so node reachability is asserted
        via cluster membership instead."""
        try:
            nodes = self.cluster_util.get_nodes(master, active=True)
        except Exception as exc:
            self.log.warning(f"get_nodes failed while polling {ip}: {exc}")
            return False
        return any(n.ip == ip and n.status == "healthy" for n in nodes)

    def _n2n_wait_for_healthy_active(self, master, ip, timeout):
        """Poll _n2n_node_healthy_active every 2s until it's True or
        `timeout` seconds pass. Returns bool (does not fail the test)."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._n2n_node_healthy_active(master, ip):
                return True
            time.sleep(2)
        return False

    def _internal_https_reachable(self, from_rest, host, port):
        """True if an internal ns_server HTTPS GET /pools from from_rest's
        node to host:port succeeds. Drives menelaus_rest:json_request_hilevel
        directly via diag_eval -- the same internal HTTP client every
        node-to-node REST call uses -- because this path has no directly
        callable REST endpoint of its own; it's only reachable as a side
        effect of internal cluster operations. A genuinely different code
        path from cb_dist's raw Erlang distribution protocol (a separate
        listener, separate TLS option set, separate verify_fun), so a cert
        revocation can fence one without fencing the other."""
        code = (
            "case menelaus_rest:json_request_hilevel("
            "get,"
            f" {{https, \"{host}\", {port}, \"/pools\"}},"
            f" fun () -> {{basic_auth, \"{self.cluster.master.rest_username}\", "
            f"\"{self.cluster.master.rest_password}\"}} end,"
            " []) of"
            " {ok, _} -> ok;"
            " _ -> error"
            " end."
        )
        status, content = from_rest.diag_eval(code)
        return status and content == "ok"

    def _wait_n2n_reconnected(self, from_server, to_server, expect_connected,
                              timeout=30, interval=1):
        """
        Forces a fresh cb_dist TLS handshake between from_server and
        to_server via diag_eval (net_kernel:disconnect + net_adm:ping) --
        exercises the identical verify_fun/CRL-check code path as a full
        node restart, in ~1-2s instead of 60-300s, and with none of the
        chronicle-rejoin machinery a restart drags in. Matches ns_server's
        own CRLNodeToNodeTests._wait_n2n_reconnected exactly.

        Polls until the two nodes are (or aren't) distribution-connected,
        matching expect_connected. self.fail()s on timeout.
        """
        from_rest = RestConnection(from_server)
        to_rest = RestConnection(to_server)
        status, otp_name = to_rest.diag_eval("node().")
        self.assertTrue(status, f"Failed to get OTP name for {to_server.ip}: {otp_name}")
        otp_name = (otp_name.decode() if isinstance(otp_name, bytes) else otp_name).strip()

        status, content = from_rest.diag_eval(
            "[net_kernel:disconnect(N) || N <- nodes()]."
        )
        self.assertTrue(status, f"Failed to disconnect {from_server.ip}: {content}")

        deadline = time.monotonic() + timeout
        last_pong = None
        while time.monotonic() < deadline:
            status, pong = from_rest.diag_eval(f"net_adm:ping({otp_name}).")
            if status:
                last_pong = (pong.decode() if isinstance(pong, bytes) else pong).strip()
                if (last_pong == "pong") == expect_connected:
                    return
            time.sleep(interval)
        self.fail(
            f"{from_server.ip} <-> {to_server.ip} ({otp_name}) never reached "
            f"connected={expect_connected} within {timeout}s (last ping: {last_pong!r})"
        )

    def _assert_audit_event_shape(self, event, event_id):
        """
        Common actor/timestamp/network-envelope assertions shared by every
        CRL audit event (8307-8310) -- see crl_utils.get_audit_event(). The
        actor is hardcoded to the Administrator REST user since that's the
        only identity every admin-API call in this suite ever authenticates
        as; live-verified (not just source-derived) that a plain Basic-Auth
        REST call has no sessionid/authenticated_userid and that the
        'admin' domain is reported as "builtin" in the actual log line.
        """
        self.assertIsNotNone(
            event, f"No audit event with id={event_id} found in the audit log"
        )
        self.assertEqual(
            event.get("real_userid"), {"domain": "builtin", "user": "Administrator"},
            f"Unexpected actor for audit event {event_id}: {event}",
        )
        self.assertNotIn(
            "sessionid", event,
            f"Unexpected sessionid on a plain Basic-Auth REST call (event {event_id})",
        )
        for key in ("remote", "local"):
            self.assertIn(key, event, f"Missing '{key}' in audit event {event_id}")
            self.assertIn("ip", event[key])
            self.assertIn("port", event[key])
        timestamp = event.get("timestamp")
        self.assertIsNotNone(timestamp, f"Missing timestamp in audit event {event_id}")
        parsed = datetime.datetime.fromisoformat(timestamp)
        delta = abs((datetime.datetime.now(datetime.timezone.utc) - parsed).total_seconds())
        self.assertLess(
            delta, 120,
            f"Audit event {event_id} timestamp {timestamp!r} is not close "
            f"to wall-clock time (delta={delta:.1f}s)",
        )

    # ── Tests ────────────────────────────────────────────────────────────────

    def test_settings_and_file_lifecycle(self):
        # Step 1 — baseline: GET default settings.
        self.log.info("GET /settings/crl (baseline)")
        status, settings = self.crl_utils.get_settings(self.rest)
        self.assertTrue(status, f"GET /settings/crl failed: {settings}")
        self.crl_utils.assert_settings_equal(
            settings,
            {
                "policyPerScope": {"clientAuth": "Disabled", "nodeToNode": "Disabled"},
                "checkIntermediateCerts": False,
                "dirPollIntervalMs": 60000,
                "urlPollIntervalMs": 3600000,
                "urls": [],
            },
        )
        self.log.info(f"Baseline settings match documented defaults: {settings}")

        # Step 2 — POST a partial settings update, verify it applied.
        self.log.info("POST /settings/crl (partial update)")
        status, updated = self.crl_utils.set_settings(
            self.rest, checkIntermediateCerts=True, dirPollIntervalMs=30000
        )
        self.assertTrue(status, f"POST /settings/crl failed: {updated}")
        self.crl_utils.assert_settings_equal(
            updated, {"checkIntermediateCerts": True, "dirPollIntervalMs": 30000}
        )
        # SET semantics: a partial update leaves untouched fields alone.
        self.crl_utils.assert_settings_equal(
            updated,
            {k: v for k, v in settings.items()
             if k not in ("checkIntermediateCerts", "dirPollIntervalMs")},
        )
        self.log.info(f"Settings updated and verified: {updated}")

        # Step 3 — upload a CRL file.
        self.log.info("Uploading a CRL file")
        crl_pem = self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=1)
        filename = "crl_smoke_test.pem"
        status, content = self.crl_utils.upload_file(self.rest, filename, crl_pem)
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.log.info(f"CRL uploaded: {content}")

        # Step 4 — GET file list, confirm the upload is present.
        self.log.info("GET /settings/crl/files (confirm upload listed)")
        status, files = self.crl_utils.list_files(self.rest)
        self.assertTrue(status, f"GET /settings/crl/files failed: {files}")
        names = [entry.get("filename") for entry in files]
        self.assertIn(filename, names, f"Uploaded file not listed: {files}")
        self.log.info(f"File listed as expected: {names}")

        # Step 5 — delete it, confirm it's actually gone from the list
        # (not just that DELETE returned success).
        self.log.info("Deleting the uploaded CRL file, confirming it's gone")
        status, content = self.crl_utils.delete_file(self.rest, filename)
        self.assertTrue(status, f"CRL delete failed: {content}")
        self._created_files.remove(filename)

        status, files = self.crl_utils.list_files(self.rest)
        self.assertTrue(status, f"GET /settings/crl/files failed after delete: {files}")
        names = [entry.get("filename") for entry in files]
        self.assertNotIn(filename, names, f"Deleted file still listed: {files}")
        self.log.info(f"File confirmed removed: {names}")

        # Step 6 — directory validation: POST accepts any path regardless
        # of whether it actually exists -- there's no synchronous check.
        # The two failure modes are only distinguishable later, via
        # diagnostics/status: a nonexistent path settles to "notFound"
        # with an empty errors list (silent -- indistinguishable from a
        # poll directory intentionally left unconfigured), while an
        # existing-but-permission-denied one settles to "unreadable" with
        # a populated errors list. Known gap: a typo'd path produces no
        # observable error anywhere.
        self.log.info("POST /settings/crl with a nonexistent directory path")
        node_key = f"{self.cluster.master.ip}:8091"
        status, updated = self.crl_utils.set_settings(
            self.rest, directory="/nonexistent/totally/bogus/path/crls"
        )
        self.assertTrue(
            status, f"A nonexistent directory should still be accepted at "
            f"POST time (no synchronous path validation): {updated}"
        )
        deadline = time.monotonic() + 30
        poll_dir = {}
        while time.monotonic() < deadline:
            status, diag = self.crl_utils.diagnostics_status(self.rest)
            poll_dir = diag.get(node_key, {}).get("pollDirectory", {})
            if poll_dir.get("directory") == "/nonexistent/totally/bogus/path/crls":
                break
            time.sleep(2)
        self.assertEqual(
            poll_dir.get("status"), "notFound",
            f"Expected a nonexistent path to settle to 'notFound': {poll_dir}",
        )
        self.assertEqual(
            poll_dir.get("errors"), [],
            f"Known gap: a nonexistent/typo'd poll directory produces no "
            f"observable error anywhere -- 'notFound' with an empty errors "
            f"list is indistinguishable from an intentionally-unconfigured "
            f"poll directory. Got: {poll_dir}",
        )
        self.log.info(
            "Nonexistent directory: accepted at POST time, settles to a "
            "silent 'notFound' with no error surfaced"
        )

        # Contrast: a directory that exists but the couchbase user can't
        # read DOES surface a real error, via the same field.
        unreadable_dir = "/opt/couchbase/var/lib/couchbase/settings_test_unreadable"
        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            shell.execute_command(f"mkdir -p {unreadable_dir}")
            shell.execute_command(f"chmod 000 {unreadable_dir}")
            status, updated = self.crl_utils.set_settings(
                self.rest, directory=unreadable_dir
            )
            self.assertTrue(status, f"POST /settings/crl failed: {updated}")
            deadline = time.monotonic() + 30
            poll_dir = {}
            while time.monotonic() < deadline:
                status, diag = self.crl_utils.diagnostics_status(self.rest)
                poll_dir = diag.get(node_key, {}).get("pollDirectory", {})
                if poll_dir.get("status") == "unreadable":
                    break
                time.sleep(2)
            self.assertEqual(
                poll_dir.get("status"), "unreadable",
                f"Expected an existing-but-permission-denied directory to "
                f"report 'unreadable': {poll_dir}",
            )
            self.assertTrue(
                poll_dir.get("errors"),
                f"Unlike 'notFound', 'unreadable' should populate the "
                f"errors list: {poll_dir}",
            )
        finally:
            shell.execute_command(f"chmod 755 {unreadable_dir} && rm -rf {unreadable_dir}")
            shell.disconnect()
        self.log.info(
            "Existing-but-unreadable directory correctly surfaces a real "
            "error, unlike the silent 'notFound' case"
        )

        # Step 7 — restore default settings.
        self.log.info("Restoring default settings")
        status, restored = self.crl_utils.set_settings(
            self.rest, checkIntermediateCerts=False, dirPollIntervalMs=60000,
            directory="/opt/couchbase/var/lib/couchbase/inbox/crls",
        )
        self.assertTrue(status, "Failed to restore default CRL settings")
        status, verify = self.crl_utils.get_settings(self.rest)
        self.assertTrue(status, f"GET after restore failed: {verify}")
        self.crl_utils.assert_settings_equal(
            verify,
            {"checkIntermediateCerts": False, "dirPollIntervalMs": 60000,
             "directory": "/opt/couchbase/var/lib/couchbase/inbox/crls"},
        )
        self.log.info(f"Defaults restored and confirmed via GET-back: {verify}")

        # Step 8 -- urls validation: array shape, string entries, http(s)
        # scheme, dedup, and the 100-URL cap (menelaus_web_crl.erl:121-148).
        status, content = self.crl_utils.set_settings(self.rest, urls="not-a-list")
        self.assertFalse(status, f"urls must reject a non-array value: {content}")
        self.assertIn("urls must be a JSON array", str(content.get("errors", {}).get("urls")))

        status, content = self.crl_utils.set_settings(self.rest, urls=[123, 456])
        self.assertFalse(status, f"urls must reject non-string entries: {content}")
        self.assertIn("urls entries must be strings", str(content.get("errors", {}).get("urls")))

        status, content = self.crl_utils.set_settings(self.rest, urls=["ftp://example.com/crl.pem"])
        self.assertFalse(status, f"urls must reject a non-http(s) scheme: {content}")
        self.assertIn("invalid URL", str(content.get("errors", {}).get("urls")))

        too_many_urls = [f"http://example.com/crl{i}.pem" for i in range(101)]
        status, content = self.crl_utils.set_settings(self.rest, urls=too_many_urls)
        self.assertFalse(status, f"101 URLs should exceed the default 100 cap: {content}")
        self.assertIn(
            "maximum number of URLs is 100", str(content.get("errors", {}).get("urls")),
        )

        status, content = self.crl_utils.set_settings(self.rest, urls=too_many_urls[:100])
        self.assertTrue(status, f"Exactly 100 URLs should be accepted: {content}")

        dup_urls = ["http://example.com/crl0.pem", "http://example.com/crl0.pem"]
        status, content = self.crl_utils.set_settings(self.rest, urls=dup_urls)
        self.assertTrue(status, f"Duplicate URLs should be deduplicated, not rejected: {content}")
        self.assertEqual(
            len(content["urls"]), 1, f"Duplicate entries should collapse to one: {content['urls']}",
        )
        self.crl_utils.set_settings(self.rest, urls=[])
        self.log.info("urls validation: array-shape, scheme, count-cap, and de-dup all confirmed")

        # Step 9 -- policyPerScope shape validation (menelaus_web_crl.erl:102-119).
        status, content = self.crl_utils.set_settings(self.rest, policyPerScope="not-an-object")
        self.assertFalse(status, f"policyPerScope must reject a non-object value: {content}")
        self.assertIn(
            "policyPerScope must be a JSON object",
            str(content.get("errors", {}).get("policyPerScope")),
        )

        status, content = self.crl_utils.set_settings(self.rest, policyPerScope={"clientAuth": 123})
        self.assertFalse(status, f"policyPerScope must reject a non-string value: {content}")
        self.assertIn(
            "policyPerScope entries must be string:string",
            str(content.get("errors", {}).get("policyPerScope")),
        )

        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"notARealScope": "Require"},
        )
        self.assertFalse(status, f"policyPerScope must reject an unknown scope: {content}")
        self.assertIn(
            "unknown scope: notARealScope", str(content.get("errors", {}).get("policyPerScope")),
        )
        self.log.info("policyPerScope shape validation: object/string-pair/unknown-scope confirmed")

        # Step 10 -- interval range validation, 1000-86400000ms inclusive.
        for field in ("dirPollIntervalMs", "urlPollIntervalMs"):
            for bad_value in (999, 86400001):
                status, content = self.crl_utils.set_settings(self.rest, **{field: bad_value})
                self.assertFalse(status, f"{field}={bad_value} should be rejected: {content}")
                self.assertIn(
                    "The value must be in range from 1000 to 86400000 (inclusive)",
                    str(content.get("errors", {}).get(field)),
                )
        self.log.info("dirPollIntervalMs/urlPollIntervalMs range validation confirmed")

        # Step 11 -- request envelope: oversized body, undecodable JSON,
        # and ?just_validate=1 validating without applying.
        #
        # Oversized body: headers only, declaring a >20MB Content-Length.
        # ns_server 413s on the header alone; streaming a real 21MB body
        # races its early close and surfaces as an SSLError on CI.
        status_code, content = self.crl_utils.post_settings_declared_length(
            self.rest, 21 * 1024 * 1024, query="just_validate=1",
        )
        self.assertEqual(
            status_code, 413, f"A >20MB body should 413: got {status_code}: {content}",
        )

        status, content, response = self.crl_utils.post_settings_raw(self.rest, "{not valid json")
        self.assertEqual(response.status_code, 400, f"Undecodable JSON should 400: {content}")
        self.assertEqual(
            self.crl_utils.parse_content(content), {"errors": {"_": "Invalid Json"}},
            f"Undecodable JSON's error body should be the standard shape: {content}",
        )

        status, before_settings = self.crl_utils.get_settings(self.rest)
        self.assertTrue(status)
        status, content, response = self.crl_utils.post_settings_raw(
            self.rest, json.dumps({"checkIntermediateCerts": True}), query="just_validate=1",
        )
        self.assertEqual(
            response.status_code, 200,
            f"?just_validate=1 with no errors should 200: {response.status_code}",
        )
        status, after_settings = self.crl_utils.get_settings(self.rest)
        self.assertTrue(status)
        self.assertEqual(
            before_settings, after_settings, "?just_validate=1 must not apply the change",
        )
        self.log.info(
            "Request envelope: >20MB body -> 413, undecodable JSON -> 400 "
            "'Invalid Json', ?just_validate=1 validates without applying"
        )

        # -- The out-of-the-box (OOTB) generated CRL lifecycle. The
        # cluster's own self-signed CA always carries a matching
        # auto-generated CRL (source="generated", file "ootb.crl"), used to
        # CRL-check ns_server's own internal node-to-node/REST client certs
        # -- nothing else in this suite ever exercises that source value.
        status, diag = self.crl_utils.diagnostics_status(self.rest)
        self.assertTrue(status, f"diagnostics/status failed: {diag}")
        ootb_entry = self.crl_utils.find_diagnostics_file_entry(
            diag, node_key, "ootb.crl"
        )
        self.assertIsNotNone(
            ootb_entry, "Cluster should always have an OOTB generated CRL by default"
        )
        self.assertEqual(ootb_entry["source"], "generated")
        self.assertEqual(ootb_entry["cacheStatus"], "active")
        initial_time = ootb_entry["lastReload"]["time"]
        self.assertIsNotNone(initial_time, "OOTB CRL should report a real lastReload.time")

        # A manual reload always re-timestamps the OOTB CRL, even with
        # content unchanged -- unlike poll-directory/URL files, which skip
        # an unchanged checksum, reconcile_generated_crl's ForceReload=true
        # guard falls through to a real reload regardless.
        time.sleep(1.5)  # ISO-8601 timestamps here are second-granularity
        status, _ = self.crl_utils.reload_crl(self.rest)
        self.assertTrue(status, "Manual reloadCrl failed")
        status, diag = self.crl_utils.diagnostics_status(self.rest)
        self.assertTrue(status)
        ootb_entry = self.crl_utils.find_diagnostics_file_entry(
            diag, node_key, "ootb.crl"
        )
        self.assertGreater(
            ootb_entry["lastReload"]["time"], initial_time,
            "A manual reloadCrl should re-timestamp the OOTB CRL even "
            "though its content didn't change",
        )
        self.log.info(
            "OOTB generated CRL baseline confirmed: source=generated, "
            "cacheStatus=active, lastReload.time advances on manual reload"
        )

        try:
            # No REST path removes the OOTB CRL (by design: it's derived
            # from the cluster's own CA, not independently manageable) --
            # this is also how a cluster upgraded from a pre-7.6 CA
            # (missing the required key usage) naturally arrives with none.
            status, content = self.rest.diag_eval(
                "chronicle_kv:delete(kv, ootb_crl)."
            )
            self.assertTrue(status, f"diag_eval delete of ootb_crl failed: {content}")

            status, diag = self.crl_utils.diagnostics_status(self.rest)
            self.assertTrue(status)
            ootb_entry = self.crl_utils.find_diagnostics_file_entry(
                diag, node_key, "ootb.crl"
            )
            self.assertIsNotNone(
                ootb_entry, "The slot should still be reported, not silently omitted"
            )
            self.assertEqual(ootb_entry["cacheStatus"], "notLoaded")
            self.assertEqual(ootb_entry["lastReload"]["result"], "notAttempted")
            self.assertIsNone(ootb_entry["lastReload"]["time"])
            self.assertEqual(ootb_entry["entries"], [])
            self.assertIn(
                "regenerated",
                " ".join(ootb_entry["lastReload"]["errors"]).lower(),
                f"Expected the CA-needs-regenerating guidance text, got: {ootb_entry}",
            )
            self.log.info(f"Missing-OOTB-CRL state confirmed: {ootb_entry}")

            # A manual reload of a genuinely missing OOTB CRL is not itself
            # an error -- the whole request still succeeds; only that one
            # slot's own status reflects the gap.
            status, content = self.crl_utils.reload_crl(self.rest)
            self.assertTrue(
                status, f"reloadCrl should succeed even with no OOTB CRL: {content}"
            )

            # nodeToNode Require/Permissive are both blocked without an
            # OOTB CRL to check ns_server's own internal certs against.
            for policy in ("Require", "Permissive"):
                status, content = self.crl_utils.set_settings(
                    self.rest, policyPerScope={"nodeToNode": policy},
                )
                self.assertFalse(
                    status,
                    f"nodeToNode={policy} should be rejected with no OOTB "
                    f"CRL, got: {content}",
                )
                self.assertIn(
                    "regeneratecertificate",
                    str(content.get("error", "")).lower(),
                    f"Expected the error to point at regenerateCertificate, "
                    f"got: {content}",
                )
            self.log.info(
                "nodeToNode Require/Permissive both correctly blocked "
                "without an OOTB CRL"
            )

            # nodeToNode=Disabled always stays possible -- only the
            # *requested* change is inspected, so disabling never trips
            # this guard whatever the current state is.
            status, content = self.crl_utils.set_settings(
                self.rest, policyPerScope={"nodeToNode": "Disabled"},
            )
            self.assertTrue(
                status, f"nodeToNode=Disabled should always remain possible: {content}"
            )

            # clientAuth is a completely independent scope/guard and must
            # be unaffected by a missing OOTB CRL.
            status, content = self.crl_utils.set_settings(
                self.rest, policyPerScope={"clientAuth": "Require"},
            )
            self.assertTrue(status, f"clientAuth=Require should still succeed: {content}")
            status, content = self.crl_utils.set_settings(
                self.rest, policyPerScope={"clientAuth": "Disabled"},
            )
            self.assertTrue(status, f"clientAuth=Disabled should still succeed: {content}")
            self.log.info(
                "clientAuth policy changes remain unaffected by a missing OOTB CRL"
            )
        finally:
            # Best-effort, independent of where the block above failed:
            # regenerating the cluster CA/cert also always (re)writes a
            # fresh matching OOTB CRL in the same chronicle transaction
            # (ns_server_cert:generate_cluster_CA/2's own invariant) -- the
            # exact mechanism the product's own error message points
            # admins at, and what test_crl_n2n_dual_certificate_enforcement's
            # cleanup already relies on for the same reason. Left
            # unguarded (not wrapped in try/except) deliberately: if this
            # fails, the cluster's OWN CA/CRL state is left broken for
            # whatever test runs next, which must not be silently
            # swallowed the way a merely-cosmetic cleanup step would be.
            self.crl_utils.regenerate_cluster_certificate_when_healthy(
                self.rest, log=self.log
            )

        status, diag = self.crl_utils.diagnostics_status(self.rest)
        self.assertTrue(status)
        ootb_entry = self.crl_utils.find_diagnostics_file_entry(
            diag, node_key, "ootb.crl"
        )
        self.assertIsNotNone(ootb_entry)
        self.assertEqual(
            ootb_entry["cacheStatus"], "active",
            f"OOTB CRL should be restored after regenerating the cluster "
            f"certificate: {ootb_entry}",
        )
        self.assertIsNotNone(ootb_entry["lastReload"]["time"])

        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Require"},
        )
        self.assertTrue(
            status,
            f"nodeToNode=Require should be settable again after "
            f"regenerating the cluster certificate: {content}",
        )
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Failed to reset nodeToNode back to Disabled: {content}")
        self.log.info(
            "Regenerating the cluster certificate restored the OOTB CRL "
            "and unblocked nodeToNode=Require"
        )

    def test_crl_trust_and_signature_boundary(self):
        """Does a CRL's trust/signature actually apply to the cert being checked?"""
        self.log.info("Generating CA-1 (already trusted), CA-2, and an untrusted CA")
        ca1_cert, ca1_key = self.ca_cert, self.ca_key

        ca2_cert, ca2_key = self.crl_utils.generate_ca("TestCA2Trusted")
        self._trust_ca_on_cluster(ca2_cert)
        self.log.info("CA-2 trusted on cluster")

        ca_untrusted_cert, ca_untrusted_key = self.crl_utils.generate_ca(
            "TestCAUntrusted"
        )

        leaf1_cert, leaf1_key, serial1 = self.crl_utils.generate_leaf_cert(
            ca1_cert, ca1_key, "leaf1"
        )
        leaf1_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf1_cert))
        leaf1_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf1_key))

        # leaf2: a different (also trusted) CA, deliberately reusing leaf1's
        # serial number — the collision is the point of the check below.
        leaf2_cert, leaf2_key, _ = self.crl_utils.generate_leaf_cert(
            ca2_cert, ca2_key, "leaf2", serial=serial1
        )
        leaf2_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf2_cert))
        leaf2_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf2_key))
        self.log.info(
            f"leaf1 (CA-1) and leaf2 (CA-2) generated, sharing serial {serial1}"
        )

        # "enable" (optional), not "mandatory" -- our own admin REST calls
        # below (set_settings/upload_file/reload_crl) authenticate via
        # username/password, not a client cert. "mandatory" would force a
        # cert on every connection with no exceptions, which would lock out
        # those calls too (self-inflicted version of the same lockout fixed
        # in _self_heal_stuck_client_cert_auth). "enable" still fully
        # enforces CRL revocation on any connection that does present a
        # cert -- which is all perform_mtls_handshake calls below -- while
        # letting our own cert-less admin session keep working.
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.log.info("clientCertAuth=enable, clientAuth policy=Require")

        # CRL signed by trusted CA-1, revoking leaf1: accepted and enforced.
        filename1 = "crypto_boundary_crl1.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, ca1_cert, ca1_key, serial1, filename1, crl_number=1
        )
        self.assertTrue(status, f"Trusted-CA CRL upload failed: {content}")
        self._track_uploaded_file(filename1)
        self.crl_utils.reload_crl(self.rest)
        self.log.info(f"Uploaded {filename1} (CA-1, revokes leaf1) and reloaded")

        self.assertFalse(
            self._handshake_ok(leaf1_cert_path, leaf1_key_path),
            "leaf1 (revoked under CA-1's trusted CRL) should be rejected",
        )
        self.log.info("leaf1 correctly rejected under CA-1's CRL")

        # A CRL signed by a CA that was never trusted on the cluster must be
        # rejected outright at upload time (synchronous signature/trust
        # validation) — it must never reach a state where it could affect
        # any cert's revocation status.
        filename2 = "crypto_boundary_crl2_untrusted.pem"
        untrusted_pem = self.crl_utils.build_crl(
            ca_untrusted_cert, ca_untrusted_key, revoked_serials=[111], crl_number=1
        )
        status, content = self.crl_utils.upload_file(self.rest, filename2, untrusted_pem)
        self.assertFalse(
            status,
            f"CRL signed by an untrusted CA must be rejected at upload, got: {content}",
        )
        # Confirm rejection was actually the issuer-trust check, not a
        # generic failure.
        self.assertIn(
            "issuer", str(content.get("error", "")).lower(),
            f"Expected a CRL-issuer-not-trusted error, got: {content}",
        )
        self.log.info("Untrusted-CA CRL correctly rejected at upload")

        # A CRL whose issuer name is forged to match CA-1's subject, but is
        # actually signed with the untrusted CA's key, must also be rejected
        # outright — the issuer name matching superficially must not be
        # enough; the signature itself has to validate against the real
        # public key of the CA it claims to be from.
        filename3 = "crypto_boundary_crl3_forged.pem"
        forged_pem = self.crl_utils.build_crl(
            ca1_cert, ca_untrusted_key, revoked_serials=[222], crl_number=1
        )
        status, content = self.crl_utils.upload_file(self.rest, filename3, forged_pem)
        self.assertFalse(
            status,
            f"CRL with a forged issuer/signature mismatch must be rejected at upload, "
            f"got: {content}",
        )
        # Same expected error as the untrusted-CA case -- the server doesn't
        # distinguish "right name, wrong key" from "unknown issuer".
        self.assertIn(
            "issuer", str(content.get("error", "")).lower(),
            f"Expected a CRL-issuer-not-trusted error, got: {content}",
        )
        self.log.info("Forged issuer/signature CRL correctly rejected at upload")

        # Dedicated CRL-signing certificates are explicitly unsupported
        # (cb_crl.erl:817-823): make_issuer_fun only matches a CRL's issuer
        # name against the trusted *CA* list, so a CRL genuinely, validly
        # signed by a delegate leaf cert (itself properly issued by CA-1,
        # but not itself trusted as a CA) fails the same way as a forged
        # one -- CA-1's own public key cannot verify it.
        delegate_cert, delegate_key, _ = self.crl_utils.generate_leaf_cert(
            ca1_cert, ca1_key, "crlSigningDelegate"
        )
        filename_delegate = "crypto_boundary_crl_delegate.pem"
        delegate_pem = self.crl_utils.build_crl(
            ca1_cert, delegate_key, revoked_serials=[333], crl_number=1
        )
        status, content = self.crl_utils.upload_file(self.rest, filename_delegate, delegate_pem)
        self.assertFalse(
            status,
            f"A CRL signed by a delegate (non-CA) cert must be rejected "
            f"at upload, got: {content}",
        )
        self.assertIn(
            "issuer", str(content.get("error", "")).lower(),
            f"Expected a CRL-issuer-not-trusted error, got: {content}",
        )
        self.log.info(
            "Dedicated CRL-signing (delegate) certificate correctly "
            "unsupported -- rejected at upload like a forged CRL"
        )

        # Sanity close — leaf1 is still correctly rejected: the three
        # rejected uploads above had no effect on CA-1's real, valid revocation.
        self.assertFalse(
            self._handshake_ok(leaf1_cert_path, leaf1_key_path),
            "leaf1 should still be rejected",
        )
        self.log.info(
            "leaf1 still correctly rejected (the untrusted, forged, and "
            "delegate-signed CRLs above had no effect)"
        )

        # CA-2 needs its own applicable (even if empty) CRL before we can
        # test leaf2 under a Require policy — otherwise leaf2 would be
        # rejected for having *no* applicable CRL at all, which would look
        # identical to a real rejection and defeat the point of this check.
        filename4 = "crypto_boundary_crl4_ca2_empty.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename4,
            self.crl_utils.build_crl(ca2_cert, ca2_key, crl_number=1),
        )
        self.assertTrue(status, f"CA-2 baseline CRL upload failed: {content}")
        self._track_uploaded_file(filename4)
        self.crl_utils.reload_crl(self.rest)
        self.log.info(f"Uploaded {filename4} (CA-2 baseline, empty) and reloaded")

        # leaf2 (CA-2, same numeric serial as leaf1, not revoked under CA-2's
        # own CRL) must connect: CA-1's CRL revoking that serial number must
        # not cross into CA-2's independently-trusted domain.
        self.assertTrue(
            self._handshake_ok(leaf2_cert_path, leaf2_key_path),
            "leaf2 (different trusted CA, colliding serial, not itself revoked) "
            "should connect",
        )
        self.log.info(
            "leaf2 correctly connected — CA-1's revocation did not cross into CA-2"
        )

    def test_crl_temporal_validity_lifecycle(self):
        """
        Verifies that CRL validity windows (thisUpdate and nextUpdate) are
        strictly enforced at both upload time and runtime.
        """
        certx_cert, certx_key, serialx = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "certX"
        )
        certx_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(certx_cert))
        certx_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(certx_key))
        # certY is never revoked -- it's the control that proves CRL expiry
        # itself triggers fail-closed (certX alone can't, since it's already
        # rejected for being revoked regardless of expiry).
        certy_cert, certy_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "certY"
        )
        certy_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(certy_cert))
        certy_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(certy_key))
        self.log.info(f"certX generated (serial {serialx}); certY generated (never revoked)")

        # Use 'enable' (optional mTLS) so our own REST API admin calls
        # (using Basic Auth) are not locked out during the test.
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.log.info("clientCertAuth=enable, clientAuth policy=Require")

        # Step 1: CRLs with a future 'thisUpdate' must be rejected at upload.
        future_update = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=60)
        not_yet_valid_pem = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[serialx],
            crl_number=1, this_update=future_update,
        )
        status, content = self.crl_utils.upload_file(
            self.rest, "temporal_not_yet_valid.pem", not_yet_valid_pem
        )
        self.assertFalse(status, f"Future thisUpdate must be rejected at upload, got: {content}")
        # Confirm rejection was actually the date check, not a generic failure.
        self.assertIn(
            "not yet valid", str(content.get("error", "")).lower(),
            f"Expected a 'not yet valid' validation error, got: {content}",
        )
        self.log.info(f"Step 1: not-yet-valid CRL correctly rejected at upload: {content}")

        # Step 2: Upload a currently valid CRL that expires in 25 seconds.
        # Note: this_update is backdated by 30s to absorb any client/server clock skew.
        now = datetime.datetime.now(datetime.timezone.utc)
        this_update = now - datetime.timedelta(seconds=30)
        next_update = now + datetime.timedelta(seconds=25)

        filename = "temporal_lifecycle_crl.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, serialx, filename,
            crl_number=2, this_update=this_update, next_update=next_update,
        )
        self.assertTrue(status, f"Active CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.log.info(
            f"Step 2: uploaded {filename} (revokes certX), thisUpdate={this_update}, "
            f"nextUpdate={next_update}"
        )

        # Step 3: Verify the active CRL correctly revokes certX, and leaves
        # certY (never revoked, same applicable CRL) alone.
        self.assertFalse(
            self._handshake_ok(certx_cert_path, certx_key_path),
            "certX should be rejected while the CRL is actively valid",
        )
        self.assertTrue(
            self._handshake_ok(certy_cert_path, certy_key_path),
            "certY should connect while the CRL is actively valid and it "
            "isn't revoked",
        )
        self.log.info(
            "Step 3: certX correctly rejected, certY correctly connects, "
            "while the CRL is actively valid"
        )

        # Step 4: Verify 'Require' fails closed once the CRL expires. Must
        # genuinely wait for next_update to pass -- checking certX alone
        # would pass instantly (already revoked) without proving anything
        # about expiry.
        remaining_seconds = (
            next_update - datetime.datetime.now(datetime.timezone.utc)
        ).total_seconds()
        self.sleep(
            max(0, remaining_seconds) + 5,
            f"Waiting for the CRL to expire (nextUpdate={next_update})",
        )
        self.assertFalse(
            self._handshake_ok(certy_cert_path, certy_key_path),
            "Require: certY should now be rejected -- the CRL is stale, "
            "fails closed, even though certY itself was never revoked",
        )
        self.assertFalse(
            self._handshake_ok(certx_cert_path, certx_key_path),
            "certX should still be rejected once the CRL has expired",
        )
        self.log.info(
            "Step 4: certY flipped from connecting to rejected purely due to "
            "CRL expiry; certX remains rejected"
        )

        # Step 5: Verify upload behavior for a CRL that is ALREADY expired.
        stale_filename = "temporal_lifecycle_crl_stale.pem"
        stale_pem = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[serialx],
            crl_number=3, expired=True,
        )
        status, content = self.crl_utils.upload_file(self.rest, stale_filename, stale_pem)

        # Deterministic: an already-expired CRL is rejected outright at
        # upload, not accepted-and-flagged.
        self.assertFalse(
            status, f"An already-expired CRL must be rejected at upload, got: {content}"
        )
        self.assertIn(
            "expired", str(content.get("error", "")).lower(),
            f"Expected an 'expired' validation error, got: {content}",
        )
        self.log.info(f"Step 5: already-expired CRL correctly rejected outright: {content}")

    def test_crl_url_poll_ingestion(self):
        """Does urls/urlPollIntervalMs fetch and apply a CRL on its own timer?"""
        leaf_cert, leaf_key, serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "urlPollLeaf"
        )
        leaf_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf_cert))
        leaf_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf_key))
        self.log.info(f"urlPollLeaf generated (serial {serial})")

        # "enable" (optional), not "mandatory" -- same reasoning as the other
        # tests in this class: our own admin REST calls need to keep working.
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.log.info("clientCertAuth=enable, clientAuth policy=Require")

        # Baseline empty CRL, uploaded directly (not via URL): without this,
        # urlPollLeaf has no applicable CRL yet and Require would fail
        # closed regardless of whether the poller works.
        baseline_filename = "url_poll_baseline.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, baseline_filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=1),
        )
        self.assertTrue(status, f"Baseline CRL upload failed: {content}")
        self._track_uploaded_file(baseline_filename)
        self.assertTrue(
            self._handshake_ok(leaf_cert_path, leaf_key_path),
            "urlPollLeaf should connect before the URL-polled revoking CRL "
            "is ever fetched -- if this fails, the later rejection wouldn't "
            "prove the URL poller did anything",
        )
        self.log.info("Baseline confirmed: urlPollLeaf connects before URL polling begins")

        env = setup_url_poll_crl_env(
            crl_utils_obj=self.crl_utils,
            cluster_master=self.cluster.master,
            rest=self.rest,
            ca_cert=self.ca_cert,
            ca_key=self.ca_key,
            revoked_serials=[serial],
            url_poll_interval_ms=5000,
            log_callback=self.log.info,
        )
        try:
            self.assertTrue(
                env["settings_status"],
                f"Failed to configure urls/urlPollIntervalMs: {env['settings_content']}",
            )
            self.log.info(
                f"Serving CRL at {env['crl_url']}, waiting for the poller to fetch it"
            )

            # No explicit upload/reload call above -- the leaf must be
            # rejected purely because the URL poller fetched and applied
            # the CRL on its own interval.
            self._wait_until_handshake(
                leaf_cert_path, leaf_key_path,
                expect_ok=False,
                deadline=datetime.datetime.now(datetime.timezone.utc)
                + datetime.timedelta(seconds=20),
            )
            self.log.info(
                "urlPollLeaf correctly rejected — CRL was fetched via URL poll and applied"
            )

            entry = self._wait_for_url_crl_reload(env["crl_url"], "loaded")
            self.assertEqual(
                entry["source"], "url",
                f"A URL-fetched CRL must report source 'url', got: {entry}",
            )
            self.assertEqual(
                entry["cacheStatus"], "active",
                f"Freshly fetched valid CRL should be active, got: {entry}",
            )

            # -- Fetch-failure modes. Each asserts the same load-bearing
            # contract: the fetch failure is reported through
            # lastReload.result/errors, but the last-known-good CRL is
            # RETAINED (cacheStatus stays "active") and keeps enforcing.
            # That retention is the reason a transient URL outage can't
            # silently un-revoke a certificate, so every case re-checks the
            # leaf is still rejected rather than trusting the status alone.
            for label, error_substring, serve in (
                ("garbage body", "failed to decode",
                 lambda: set_url_crl_body(env, "not a crl at all")),
                ("HTTP 404", "404",
                 lambda: remove_url_crl_file(env)),
                ("expired CRL", "expired",
                 lambda: set_url_crl_body(env, self.crl_utils.build_crl(
                     self.ca_cert, self.ca_key, revoked_serials=[serial],
                     crl_number=90, expired=True))),
                ("untrusted issuer", "issuer not trusted",
                 lambda: set_url_crl_body(env, self.crl_utils.build_crl(
                     *self.crl_utils.generate_ca("UrlPollUntrustedCA"),
                     crl_number=91))),
            ):
                serve()
                entry = self._wait_for_url_crl_reload(
                    env["crl_url"], "failed", expected_error=error_substring
                )
                self.assertEqual(
                    entry["cacheStatus"], "active",
                    f"{label}: the previously fetched good CRL must be retained "
                    f"(cacheStatus 'active') when a later fetch fails, got: {entry}",
                )
                self.assertFalse(
                    self._handshake_ok(leaf_cert_path, leaf_key_path),
                    f"{label}: urlPollLeaf must stay rejected -- a failed URL "
                    f"fetch must not un-revoke a certificate",
                )
                self.log.info(
                    f"URL fetch failure ({label}): reported as failed with "
                    f"'{error_substring}', last-good CRL retained and still enforcing"
                )

            # -- Recovery: serving a valid NON-revoking CRL must both flip the
            # status back to loaded and actually restore access, with no
            # settings re-POST and no manual reload -- purely the poller.
            set_url_crl_body(
                env,
                self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=92),
            )
            self._wait_for_url_crl_reload(env["crl_url"], "loaded")
            self._wait_until_handshake(
                leaf_cert_path, leaf_key_path,
                expect_ok=True,
                deadline=datetime.datetime.now(datetime.timezone.utc)
                + datetime.timedelta(seconds=30),
            )
            self.log.info(
                "URL poll recovery confirmed: a valid replacement CRL reloads "
                "on the poller's own timer and restores access"
            )
        finally:
            cleanup_url_poll_crl_env(env)

        # -- Delta CRLs served over http://, not the poll directory: the
        # base and delta must be combined the same way regardless of
        # ingestion path. setup_url_poll_crl_env builds its CRL before a
        # port is chosen, so the delta's URL isn't known yet to embed in
        # the base's FreshestCRL -- serve the delta FIRST to learn its
        # real URL, then drop the base alongside it on the same running
        # server via set_url_crl_body (same directory, different filename).
        url_delta_base_leaf, url_delta_base_key, url_delta_base_serial = (
            self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, "urlDeltaBaseLeaf")
        )
        url_delta_base_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(url_delta_base_leaf)
        )
        url_delta_base_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(url_delta_base_key)
        )
        url_delta_only_leaf, url_delta_only_key, url_delta_only_serial = (
            self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, "urlDeltaOnlyLeaf")
        )
        url_delta_only_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(url_delta_only_leaf)
        )
        url_delta_only_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(url_delta_only_key)
        )

        delta_env = setup_url_poll_crl_env(
            crl_utils_obj=self.crl_utils,
            cluster_master=self.cluster.master,
            rest=self.rest,
            ca_cert=self.ca_cert,
            ca_key=self.ca_key,
            revoked_serials=[url_delta_only_serial],
            crl_kwargs={"crl_number": 21, "delta_crl_indicator": 20},
            filename="url_delta_delta.pem",
            http_port=18991,
            url_poll_interval_ms=5000,
            log_callback=self.log.info,
        )
        try:
            self.assertTrue(
                delta_env["settings_status"],
                f"Failed to configure the delta URL: {delta_env['settings_content']}",
            )
            base_url = delta_env["crl_url"].rsplit("/", 1)[0] + "/url_delta_base.pem"
            base_pem = self.crl_utils.build_crl(
                self.ca_cert, self.ca_key, revoked_serials=[url_delta_base_serial],
                crl_number=20, freshest_crl_url=delta_env["crl_url"],
            )
            set_url_crl_body(delta_env, base_pem, filename="url_delta_base.pem")

            status, content = self.crl_utils.set_settings(
                self.rest, urls=[delta_env["crl_url"], base_url],
                urlPollIntervalMs=5000,
            )
            self.assertTrue(status, f"Failed to register both URLs: {content}")
            self.log.info(
                f"Serving base ({base_url}, naming the delta via FreshestCRL) "
                f"and delta ({delta_env['crl_url']}) over http://"
            )

            self._wait_until_handshake(
                url_delta_base_cert_path, url_delta_base_key_path,
                expect_ok=False,
                deadline=datetime.datetime.now(datetime.timezone.utc)
                + datetime.timedelta(seconds=20),
            )
            self.log.info("urlDeltaBaseLeaf correctly rejected via the base CRL")

            self._wait_until_handshake(
                url_delta_only_cert_path, url_delta_only_key_path,
                expect_ok=False,
                deadline=datetime.datetime.now(datetime.timezone.utc)
                + datetime.timedelta(seconds=20),
            )
            self.log.info(
                "urlDeltaOnlyLeaf correctly rejected -- revoked only in the "
                "URL-served delta, proving the base and delta were combined "
                "over this ingestion path too"
            )
        finally:
            cleanup_url_poll_crl_env(delta_env)

    def test_crl_settings_scope_independence_and_ingestion(self):
        """Per-scope policy independence, directory-poll ingestion, and the
        checkIntermediateCerts toggle, sharing one fixture."""
        self._enable_client_cert_auth(state="enable")

        # 1. Per-scope independence: set both scopes, then change only one
        # and confirm the other didn't move.
        status, updated = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Initial policyPerScope update failed: {updated}")

        status, updated = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Permissive"}
        )
        self.assertTrue(status, f"Single-scope policyPerScope update failed: {updated}")
        self.crl_utils.assert_settings_equal(
            updated,
            {"policyPerScope": {"clientAuth": "Require", "nodeToNode": "Permissive"}},
        )
        self.log.info(
            "clientAuth unaffected by a nodeToNode-only update: "
            f"{updated.get('policyPerScope')}"
        )

        # 2. Directory poll ingestion: write a CRL straight to the poll
        # directory over SSH, bypassing the upload endpoint entirely.
        # Unique per run (not a fixed path) and explicitly removed from the
        # node's disk in a finally block -- this is an ad-hoc SSH-written
        # directory, not a CRL uploaded via the REST API, so
        # _track_uploaded_file/_cleanup_created_files doesn't cover it. A
        # fixed, never-cleaned-up path would linger on this shared node
        # indefinitely, and a future test accidentally pointed at the same
        # path would silently pick up a stale revoked CRL and fail mysteriously.
        poll_dir = f"/tmp/taf_crl_dir_poll_{uuid.uuid4().hex[:8]}"
        status, updated = self.crl_utils.set_settings(
            self.rest, directory=poll_dir, dirPollIntervalMs=5000
        )
        self.assertTrue(status, f"Directory/poll-interval update failed: {updated}")

        dir_leaf_cert, dir_leaf_key, dir_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "dirPollLeaf"
        )
        dir_leaf_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(dir_leaf_cert)
        )
        dir_leaf_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(dir_leaf_key)
        )
        dir_crl_pem = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[dir_serial], crl_number=1
        )

        poll_shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            poll_shell.execute_command(f"mkdir -p {poll_dir}")
            remote_write_file_b64(
                poll_shell, f"{poll_dir}/dir_poll_crl.pem", dir_crl_pem.decode("utf-8")
            )
            self.log.info(f"Wrote a revoking CRL directly to {poll_dir} over SSH")

            self._wait_until_handshake(
                dir_leaf_cert_path, dir_leaf_key_path,
                expect_ok=False,
                deadline=datetime.datetime.now(datetime.timezone.utc)
                + datetime.timedelta(seconds=20),
            )
            self.log.info(
                "dirPollLeaf correctly rejected — CRL picked up by the directory "
                "poller with no upload call ever made"
            )

            # -- A bad file sourced from the poll directory: garbage bytes
            # never decode, distinct from the untrusted-issuer and expired
            # cases below (each its own file, same directory, same poller).
            poll_shell.execute_command(
                f"echo 'not a real crl, just garbage bytes' > {poll_dir}/dir_poll_garbage.pem"
            )
            garbage_entry = self._wait_for_dir_crl_status(
                "dir_poll_garbage.pem", "notLoaded",
            )
            self.assertEqual(garbage_entry["lastReload"]["result"], "failed")
            self.assertEqual(
                len(garbage_entry["lastReload"]["errors"]), 1,
                f"Expected exactly one error for an undecodable file, got: "
                f"{garbage_entry['lastReload']['errors']}",
            )
            self.assertIn("Failed to decode file", garbage_entry["lastReload"]["errors"][0])
            self.log.info(
                "Garbage file in the poll directory: cacheStatus=notLoaded, "
                "lastReload.result=failed, exactly one 'Failed to decode file' error"
            )

            # -- Untrusted issuer: a CRL that decodes fine but is signed by
            # a CA never trusted on this cluster.
            untrusted_ca_cert, untrusted_ca_key = self.crl_utils.generate_ca(
                "DirPollUntrustedCA"
            )
            untrusted_pem = self.crl_utils.build_crl(
                untrusted_ca_cert, untrusted_ca_key, crl_number=1,
            )
            remote_write_file_b64(
                poll_shell, f"{poll_dir}/dir_poll_untrusted.pem",
                untrusted_pem.decode("utf-8"),
            )
            untrusted_entry = self._wait_for_dir_crl_status(
                "dir_poll_untrusted.pem", "notLoaded",
            )
            self.assertEqual(untrusted_entry["lastReload"]["result"], "failed")
            self.assertIn(
                "CRL issuer not trusted",
                " ".join(untrusted_entry["lastReload"]["errors"]),
            )
            self.log.info(
                "Untrusted-issuer file in the poll directory: "
                "cacheStatus=notLoaded, error names the reason"
            )
            poll_shell.execute_command(f"rm -f {poll_dir}/dir_poll_untrusted.pem")

            # -- Expired CRL in the poll directory, then auto-poll recovery
            # to active once overwritten with an in-date CRL -- no settings
            # re-POST, no manual reload, just the next poll cycle.
            expired_pem = self.crl_utils.build_crl(
                self.ca_cert, self.ca_key, crl_number=1, expired=True,
            )
            remote_write_file_b64(
                poll_shell, f"{poll_dir}/dir_poll_expiring.pem", expired_pem.decode("utf-8"),
            )
            expired_entry = self._wait_for_dir_crl_status(
                "dir_poll_expiring.pem", "notLoaded",
            )
            self.assertEqual(expired_entry["lastReload"]["result"], "failed")
            self.assertIn("CRL expired", " ".join(expired_entry["lastReload"]["errors"]))
            self.log.info(
                "Expired file in the poll directory: cacheStatus=notLoaded, "
                "error names the reason"
            )
            fresh_pem = self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=2)
            remote_write_file_b64(
                poll_shell, f"{poll_dir}/dir_poll_expiring.pem", fresh_pem.decode("utf-8"),
            )
            self._wait_for_dir_crl_status("dir_poll_expiring.pem", "active")
            self.log.info(
                "Overwriting with an in-date CRL recovers to active on the "
                "next poll alone -- no settings re-POST, no manual reload"
            )

            # -- A bad file never clobbers a previously-good one: the
            # original revoking dirPollLeaf file has been active the whole
            # time the garbage/untrusted/expired files above came and went.
            good_entry = self._wait_for_dir_crl_status("dir_poll_crl.pem", "active")
            self.assertEqual(good_entry["lastReload"]["result"], "loaded")
            self.log.info(
                "The original good file's own status was never disturbed "
                "by unrelated bad files in the same poll directory"
            )
        finally:
            try:
                poll_shell.execute_command(f"rm -rf {poll_dir}")
            except Exception as exc:
                self.log.warning(f"Failed to clean up {poll_dir}: {exc}")
            poll_shell.disconnect()

        # 2b. Delta CRLs: a base CRL naming where its delta lives (a
        # FreshestCRL extension) plus a separate delta CRL that only
        # revokes a serial the base never mentions. Both dropped into the
        # poll directory, matching the base's FreshestCRL location. If the
        # delta-only cert is rejected, that proves the two files were
        # actually combined during validation -- the base alone could
        # never explain that rejection.
        delta_poll_dir = f"/tmp/taf_crl_delta_poll_{uuid.uuid4().hex[:8]}"
        status, updated = self.crl_utils.set_settings(
            self.rest, directory=delta_poll_dir, dirPollIntervalMs=5000
        )
        self.assertTrue(status, f"Directory update for delta test failed: {updated}")

        delta_base_leaf_cert, delta_base_leaf_key, delta_base_serial = (
            self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, "deltaBaseLeaf")
        )
        delta_base_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(delta_base_leaf_cert)
        )
        delta_base_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(delta_base_leaf_key)
        )
        delta_only_leaf_cert, delta_only_leaf_key, delta_only_serial = (
            self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, "deltaOnlyLeaf")
        )
        delta_only_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(delta_only_leaf_cert)
        )
        delta_only_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(delta_only_leaf_key)
        )
        delta_unrevoked_leaf_cert, delta_unrevoked_leaf_key, _ = (
            self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, "deltaUnrevokedLeaf")
        )
        delta_unrevoked_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(delta_unrevoked_leaf_cert)
        )
        delta_unrevoked_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(delta_unrevoked_leaf_key)
        )

        delta_filename = "delta_only.pem"
        base_pem = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[delta_base_serial],
            crl_number=10, freshest_crl_url=f"file://{delta_poll_dir}/{delta_filename}",
        )
        delta_pem = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[delta_only_serial],
            crl_number=11, delta_crl_indicator=10,
        )

        delta_shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            delta_shell.execute_command(f"mkdir -p {delta_poll_dir}")
            remote_write_file_b64(
                delta_shell, f"{delta_poll_dir}/delta_base.pem", base_pem.decode("utf-8")
            )
            remote_write_file_b64(
                delta_shell, f"{delta_poll_dir}/{delta_filename}", delta_pem.decode("utf-8")
            )
            self.log.info(
                f"Wrote a base CRL (naming {delta_filename} as its delta via "
                f"FreshestCRL) and that delta CRL directly to {delta_poll_dir}"
            )

            # Confirm both files are ACTUALLY loaded before checking any
            # handshake outcome, rather than inferring it from a
            # connect/reject side effect -- a brand-new cert with no CRL
            # loaded for it yet is ALSO rejected under Require (undetermined
            # -> fail-closed), the same outward result as "genuinely
            # revoked". Checking handshakes before confirming the load
            # would let the two "should reject" cases pass for the wrong
            # reason, coincidentally, before the poll has even run.
            self._wait_for_url_crl_reload("delta_base.pem", "loaded")
            self._wait_for_url_crl_reload(delta_filename, "loaded")
            self.log.info(
                "Both delta_base.pem and the delta confirmed loaded from "
                "the poll directory before checking any handshake outcome"
            )

            self.assertFalse(
                self._handshake_ok(delta_base_cert_path, delta_base_key_path),
                "deltaBaseLeaf should be rejected via the base CRL",
            )
            self.log.info("deltaBaseLeaf correctly rejected via the base CRL")

            self.assertFalse(
                self._handshake_ok(delta_only_cert_path, delta_only_key_path),
                "deltaOnlyLeaf should be rejected -- revoked only in the delta",
            )
            self.log.info(
                "deltaOnlyLeaf correctly rejected -- revoked only in the "
                "delta, proving the base and delta were combined"
            )

            self.assertTrue(
                self._handshake_ok(delta_unrevoked_cert_path, delta_unrevoked_key_path),
                "A cert revoked in neither the base nor the delta should "
                "still connect",
            )
            self.log.info("deltaUnrevokedLeaf unaffected, as expected")
        finally:
            try:
                delta_shell.execute_command(f"rm -rf {delta_poll_dir}")
            except Exception as exc:
                self.log.warning(f"Failed to clean up {delta_poll_dir}: {exc}")
            delta_shell.disconnect()

        # 3. checkIntermediateCerts toggle: revoke the intermediate CA's own
        # serial (not the leaf's), then flip the toggle and confirm the
        # outcome changes accordingly for the same cert/CRL pair.
        intermediate_cert, intermediate_key, intermediate_serial = (
            self.crl_utils.generate_intermediate_ca(
                self.ca_cert, self.ca_key, "TestIntermediateCA"
            )
        )
        # CRL-signing trust does not chain through the certificate hierarchy
        # -- a CA must be separately, explicitly trusted before a CRL it
        # signs will be accepted, even though its own certificate chains up
        # to the already-trusted root.
        self._trust_ca_on_cluster(intermediate_cert)
        chain_leaf_cert, chain_leaf_key, _ = self.crl_utils.generate_leaf_cert(
            intermediate_cert, intermediate_key, "chainLeaf"
        )
        # Client presents the full chain (leaf then its issuing
        # intermediate) as one bundle, not just the leaf alone.
        chain_bundle = self.crl_utils.cert_to_pem(
            chain_leaf_cert
        ) + self.crl_utils.cert_to_pem(intermediate_cert)
        chain_cert_path = self._write_temp_pem(chain_bundle)
        chain_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(chain_leaf_key))

        # The leaf needs its own applicable (even if empty) CRL from its
        # actual issuer (the intermediate) before testing the toggle below --
        # otherwise the leaf would be rejected for having *no* applicable
        # CRL at all under Require, which would look identical to a real
        # rejection and defeat the point of this check.
        baseline_filename = "settings_scope_intermediate_baseline.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, baseline_filename,
            self.crl_utils.build_crl(intermediate_cert, intermediate_key, crl_number=1),
        )
        self.assertTrue(status, f"Intermediate baseline CRL upload failed: {content}")
        self._track_uploaded_file(baseline_filename)

        filename = "settings_scope_intermediate_revoked.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, intermediate_serial, filename,
            crl_number=2,
        )
        self.assertTrue(status, f"Intermediate-revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.log.info(
            f"Uploaded {filename}, revoking the intermediate CA's own serial "
            f"{intermediate_serial} (not the leaf's)"
        )

        self.crl_utils.set_settings(self.rest, checkIntermediateCerts=False)
        self.assertTrue(
            self._handshake_ok(chain_cert_path, chain_key_path),
            "With checkIntermediateCerts off, the intermediate's own "
            "revocation should be ignored and the leaf should connect",
        )
        self.log.info("checkIntermediateCerts=False: chain connects as expected")

        self.crl_utils.set_settings(self.rest, checkIntermediateCerts=True)
        self.assertFalse(
            self._handshake_ok(chain_cert_path, chain_key_path),
            "With checkIntermediateCerts on, the revoked intermediate should "
            "invalidate the whole chain",
        )
        self.log.info("checkIntermediateCerts=True: chain correctly rejected")

    def test_crl_policy_mode_matrix(self):
        """Walks Disabled -> Permissive -> Require, re-checking a revoked,
        a missing-CRL, and an expired-CRL cert at each mode."""
        self.log.info("Building fixture: leafRevoked (CA-1, already trusted)")
        ca1_cert, ca1_key = self.ca_cert, self.ca_key
        leaf_revoked_cert, leaf_revoked_key, revoked_serial = (
            self.crl_utils.generate_leaf_cert(ca1_cert, ca1_key, "leafRevoked")
        )
        leaf_revoked_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(leaf_revoked_cert)
        )
        leaf_revoked_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(leaf_revoked_key)
        )

        ca2_cert, ca2_key = self.crl_utils.generate_ca("TestCA2Missing")
        self._trust_ca_on_cluster(ca2_cert)
        self.log.info("CA-2 trusted on cluster")
        leaf_missing_cert, leaf_missing_key, _ = self.crl_utils.generate_leaf_cert(
            ca2_cert, ca2_key, "leafMissing"
        )
        leaf_missing_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(leaf_missing_cert)
        )
        leaf_missing_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(leaf_missing_key)
        )
        # Deliberately never upload any CRL for CA-2 -- this IS the
        # missing-applicable-CRL case.

        ca3_cert, ca3_key = self.crl_utils.generate_ca("TestCA3Expiring")
        self._trust_ca_on_cluster(ca3_cert)
        self.log.info("CA-3 trusted on cluster")
        leaf_expired_cert, leaf_expired_key, _ = self.crl_utils.generate_leaf_cert(
            ca3_cert, ca3_key, "leafExpired"
        )
        leaf_expired_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(leaf_expired_cert)
        )
        leaf_expired_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(leaf_expired_key)
        )
        self.log.info(
            "Generated leafRevoked (CA-1), leafMissing (CA-2, no CRL ever "
            "uploaded), leafExpired (CA-3, CRL will go stale)"
        )

        self._enable_client_cert_auth(state="enable")
        shell = RemoteMachineShellConnection(self.cluster.master)

        # CA-1's CRL: long-lived, revokes leafRevoked's own serial.
        filename1 = "policy_matrix_crl1_revoked.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, ca1_cert, ca1_key, revoked_serial, filename1, crl_number=1
        )
        self.assertTrue(status, f"CA-1 revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename1)

        # CA-3's CRL: short-lived, revokes an unrelated dummy serial (not
        # leafExpired's own) -- the only thing wrong with it is that it
        # goes stale partway through the test.
        now = datetime.datetime.now(datetime.timezone.utc)
        this_update = now - datetime.timedelta(seconds=5)
        next_update = now + datetime.timedelta(seconds=20)
        filename3 = "policy_matrix_crl3_expiring.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename3,
            self.crl_utils.build_crl(
                ca3_cert, ca3_key, revoked_serials=[999999999], crl_number=1,
                this_update=this_update, next_update=next_update,
            ),
        )
        self.assertTrue(status, f"CA-3 expiring-CRL upload failed: {content}")
        self._track_uploaded_file(filename3)
        self.crl_utils.reload_crl(self.rest)
        self.log.info(
            f"Fixture ready: CA-1 CRL revokes leafRevoked, CA-2 has no CRL, "
            f"CA-3's CRL expires at {next_update}"
        )

        # Disabled ignores every cert state.
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Disabled", "nodeToNode": "Disabled"},
        )
        self.assertTrue(
            self._handshake_ok(leaf_revoked_cert_path, leaf_revoked_key_path),
            "Disabled: revoked cert should still connect",
        )
        self.assertTrue(
            self._handshake_ok(leaf_missing_cert_path, leaf_missing_key_path),
            "Disabled: missing-CRL cert should connect",
        )
        self.assertTrue(
            self._handshake_ok(leaf_expired_cert_path, leaf_expired_key_path),
            "Disabled: expired-CRL cert should connect",
        )
        self.log.info("Disabled: all 3 cert states connect, as expected")

        # Disabled -> Permissive: assert rejection immediately after the
        # POST, no sleep in between, to prove the change takes effect on
        # the very next connection with no restart required.
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Permissive", "nodeToNode": "Disabled"},
        )
        self.assertFalse(
            self._handshake_ok(leaf_revoked_cert_path, leaf_revoked_key_path),
            "Permissive: revoked cert should be rejected on the very next "
            "connection after the policy change",
        )
        self.log.info("Permissive took effect on the very next connection")

        # Permissive fails open on a missing applicable CRL.
        self.assertTrue(
            self._handshake_ok(leaf_missing_cert_path, leaf_missing_key_path),
            "Permissive: missing-CRL cert should connect (fail-open)",
        )
        self.log.info("Permissive: missing-CRL cert connects (fail-open)")
        # Assert the classification via diagnostics/validate, not a
        # debug-log grep -- a fixed "last N lines" tail races against
        # every other check in this test. policy="Require" here (not
        # "Permissive", independent of the cluster's actual configured
        # policy above) -- confirmed live that Permissive collapses this
        # straight to status="good" instead of surfacing "undetermined".
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(leaf_missing_cert).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(
            content["results"][0]["status"], "undetermined",
            f"Expected the missing-CRL cert to classify as 'undetermined': {content}",
        )
        self.log.info("Missing-CRL cert confirmed 'undetermined' via diagnostics/validate")
        # The permissive clause's own warning (cb_crl.erl apply_policy).
        # assert_log_line flushes ale's buffered sinks first, then greps
        # once for this exact cert's line -- no timing window to race.
        self.crl_utils.assert_log_line(
            shell, self.rest, self.DEBUG_LOG_PATH,
            'CN=leafMissing</ud>" (policy=permissive, treat as valid)',
        )

        # Permissive fails open on an expired applicable CRL too, a
        # distinct case from "missing" above (this CRL exists, it's just
        # stale). Wait for real wall-clock time to actually pass CA-3's
        # CRL's nextUpdate before checking. Computed from the remaining gap
        # to next_update (plus a small buffer), not a flat sleep -- the
        # steps above (cert generation, Disabled checks, the Permissive
        # transition) already burn some of that 20s window, and a fixed
        # sleep on top would either waste time re-waiting a window that's
        # already elapsed, or need to be padded generously to stay safe
        # either way. This sleeps only what's actually left.
        remaining_seconds = (
            next_update - datetime.datetime.now(datetime.timezone.utc)
        ).total_seconds()
        self.sleep(
            max(0, remaining_seconds) + 5,
            f"Waiting for CA-3's CRL to expire (nextUpdate={next_update})",
        )
        self.assertTrue(
            self._handshake_ok(leaf_expired_cert_path, leaf_expired_key_path),
            "Permissive: expired-CRL cert should connect (fail-open)",
        )
        self.log.info("Permissive: expired-CRL cert connects (fail-open)")
        # Same as the missing-CRL case above. `details` is loosely checked
        # for "expired" to keep it distinguishable from that case.
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(leaf_expired_cert).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        result = content["results"][0]
        self.assertEqual(
            result["status"], "undetermined",
            f"Expected the expired-CRL cert to classify as 'undetermined': {content}",
        )
        self.assertIn(
            "expired", result.get("details", "").lower(),
            f"Expected the expired-CRL cert's details to mention the "
            f"expired CRL, distinct from the missing-CRL case: {content}",
        )
        self.log.info("Expired-CRL cert confirmed 'undetermined' via diagnostics/validate")
        # The permissive clause's own warning (cb_crl.erl apply_policy).
        # assert_log_line flushes ale's buffered sinks first, then greps
        # once for this exact cert's line -- no timing window to race.
        self.crl_utils.assert_log_line(
            shell, self.rest, self.DEBUG_LOG_PATH,
            'CN=leafExpired</ud>" (policy=permissive, treat as valid)',
        )

        # Permissive -> Require: same immediate-effect check as above.
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertFalse(
            self._handshake_ok(leaf_revoked_cert_path, leaf_revoked_key_path),
            "Require: revoked cert should be rejected on the very next "
            "connection after the policy change",
        )
        self.log.info("Require took effect on the very next connection")

        # Require fails closed on the now-expired CRL.
        self.assertFalse(
            self._handshake_ok(leaf_expired_cert_path, leaf_expired_key_path),
            "Require: expired-CRL cert should be rejected (fail-closed)",
        )
        self.log.info("Require: expired-CRL cert rejected (fail-closed)")

        # Require fails closed on the missing CRL.
        self.assertFalse(
            self._handshake_ok(leaf_missing_cert_path, leaf_missing_key_path),
            "Require: missing-CRL cert should be rejected (fail-closed)",
        )
        self.log.info("Require: missing-CRL cert rejected (fail-closed)")
        shell.disconnect()

    def test_crl_tampered_duplicate_and_empty_crl_handling(self):
        """Does the server correctly handle a signature-tampered CRL, a
        duplicate-serial entry, and a validly-signed empty CRL?"""
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )

        leaf_revoke_cert, leaf_revoke_key, revoke_serial = (
            self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, "leafToRevoke")
        )
        leaf_revoke_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(leaf_revoke_cert)
        )
        leaf_revoke_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(leaf_revoke_key)
        )
        leaf_untouched_cert, leaf_untouched_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "leafUntouched"
        )
        leaf_untouched_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(leaf_untouched_cert)
        )
        leaf_untouched_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(leaf_untouched_key)
        )
        self.log.info("Fixture ready: leafToRevoke and leafUntouched, both under the base CA")

        # A validly-signed CRL, tampered after signing: flip the very last
        # DER byte, which lands inside the signature value rather than a
        # length field, so the structure still parses but the signature no
        # longer matches. Distinct from an already-covered gross-malformed
        # (non-CRL) byte string -- this one only fails signature validation.
        valid_pem = self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=1)
        tampered_der = bytearray(self.crl_utils.pem_crl_to_der(valid_pem))
        tampered_der[-1] ^= 0xFF
        status, content = self.crl_utils.upload_file(
            self.rest, "security_negative_tampered.der", bytes(tampered_der)
        )
        self.assertFalse(
            status, f"Signature-tampered CRL must be rejected, got: {content}"
        )
        # Confirm rejection was actually CRL validation, not a generic failure.
        self.assertIn(
            "CRL validation failed", str(content.get("error", "")),
            f"Expected a CRL validation error, got: {content}",
        )
        self.log.info("Signature-tampered CRL correctly rejected at upload")

        # A validly-signed, empty CRL: accepted, and revokes nothing.
        filename_empty = "security_negative_empty.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename_empty,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=2),
        )
        self.assertTrue(status, f"Empty CRL upload failed: {content}")
        self._track_uploaded_file(filename_empty)
        self.crl_utils.reload_crl(self.rest)
        self.assertTrue(
            self._handshake_ok(leaf_untouched_cert_path, leaf_untouched_key_path),
            "leafUntouched should connect under an empty CRL",
        )
        # Baseline: leafToRevoke also connects before it's actually revoked.
        self.assertTrue(
            self._handshake_ok(leaf_revoke_cert_path, leaf_revoke_key_path),
            "leafToRevoke should also connect under an empty CRL, before it's revoked",
        )
        self.log.info(
            "Empty CRL accepted; both leafUntouched and leafToRevoke connect "
            "(nothing revoked yet)"
        )

        # Same serial listed twice in one CRL: accepted, and revokes exactly
        # as a single entry would -- no crash, no double-counting effect.
        filename_dup = "security_negative_duplicate_serial.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key,
            [revoke_serial, revoke_serial], filename_dup, crl_number=3,
        )
        self.assertTrue(status, f"Duplicate-serial CRL upload failed: {content}")
        self._track_uploaded_file(filename_dup)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(leaf_revoke_cert_path, leaf_revoke_key_path),
            "leafToRevoke should be rejected under a CRL listing its serial twice",
        )
        self.assertTrue(
            self._handshake_ok(leaf_untouched_cert_path, leaf_untouched_key_path),
            "leafUntouched should remain unaffected by leafToRevoke's revocation",
        )
        self.log.info(
            "Duplicate-serial CRL correctly revokes leafToRevoke only; "
            "leafUntouched still connects"
        )

    def test_mtls_client_cert_auth_mode_matrix(self):
        """Optional vs Mandatory clientCertAuth x {no cert, valid cert,
        revoked cert}."""
        valid_user, valid_password = self._create_rbac_test_user(
            "mtls_matrix_valid_user", "admin"
        )
        valid_cert, valid_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, valid_user
        )
        valid_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(valid_cert))
        valid_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(valid_key))

        revoked_cert, revoked_key, revoked_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "mtls_matrix_revoked_user"
        )
        revoked_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(revoked_cert))
        revoked_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(revoked_key))

        filename = "mtls_matrix_crl.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, revoked_serial, filename, crl_number=1
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.log.info(
            f"Fixture ready: {valid_user} (not revoked), mtls_matrix_revoked_user "
            f"(revoked, serial {revoked_serial})"
        )

        base_url = f"https://{self.cluster.master.ip}:{self.MGMT_PORT}"
        auth = (valid_user, valid_password)

        # ── Optional mode ────────────────────────────────────────────────────
        self._enable_client_cert_auth(state="enable")

        # No cert, password only -> succeeds via non-cert auth.
        r = requests.get(f"{base_url}/whoami", auth=auth, verify=False, timeout=30)
        self.assertEqual(
            r.status_code, 200,
            f"Optional mode: password-only auth (no cert) should succeed, got "
            f"{r.status_code}: {r.text}",
        )
        self.log.info("Optional + no cert + password -> succeeded")

        # Valid cert, no password header -> succeeds via cert, genuinely
        # authenticated as valid_user (not just a TLS-layer pass).
        whoami = self.crl_utils.get_identity_via_mtls(
            self.cluster.master.ip, self.MGMT_PORT, valid_cert_path, valid_key_path,
        )
        self.assertEqual(
            whoami.get("id"), valid_user,
            f"Optional mode: valid cert should authenticate as {valid_user}, "
            f"got whoami={whoami}",
        )
        self.log.info(f"Optional + valid cert -> authenticated as {valid_user}")

        # Revoked cert presented together with a valid password -- must be
        # hard-rejected at the TLS layer, not silently fall back to password.
        with self.assertRaises(
            requests.exceptions.SSLError,
            msg="Optional mode: revoked cert must be rejected even with a valid "
                "password available, not silently fall back to password auth",
        ):
            requests.get(
                f"{base_url}/whoami",
                cert=(revoked_cert_path, revoked_key_path),
                auth=auth, verify=False, timeout=30,
            )
        self.log.info("Optional + revoked cert + password -> rejected, no fallback")

        # ── Mandatory mode ───────────────────────────────────────────────────
        # try/finally: 'mandatory' blocks password-only admin calls, so we
        # must revert before tearDown's own cleanup needs one, even on failure.
        self._enable_client_cert_auth(state="mandatory")
        try:
            # No cert at all (password-only) -> rejected, cert is
            # non-negotiable in mandatory mode.
            with self.assertRaises(
                requests.exceptions.SSLError,
                msg="Mandatory mode: a request with no client cert must be rejected",
            ):
                requests.get(f"{base_url}/whoami", auth=auth, verify=False, timeout=30)
            self.log.info("Mandatory + no cert -> rejected")

            # Valid, non-revoked cert -> succeeds.
            whoami = self.crl_utils.get_identity_via_mtls(
                self.cluster.master.ip, self.MGMT_PORT, valid_cert_path, valid_key_path,
            )
            self.assertEqual(
                whoami.get("id"), valid_user,
                f"Mandatory mode: valid cert should still authenticate as {valid_user}, "
                f"got whoami={whoami}",
            )
            self.log.info("Mandatory + valid cert -> authenticated correctly")

            # Revoked cert -> rejected.
            self.assertFalse(
                self._handshake_ok(revoked_cert_path, revoked_key_path),
                "Mandatory mode: revoked cert should be rejected",
            )
            self.log.info("Mandatory + revoked cert -> rejected")
        finally:
            self._disable_client_cert_auth()

    def test_mtls_revocation_ordering_and_cross_ca_isolation(self):
        """Revocation checked before identity/RBAC; valid cert unaffected by
        an unrelated CA's CRL; cross-CA isolation under a serial collision."""
        self._enable_client_cert_auth(state="enable")

        # A revoked cert mapped to a full-admin user: if revocation ran after
        # RBAC, this would reach the HTTP layer instead of failing at TLS.
        admin_user, _ = self._create_rbac_test_user(
            "mtls_ordering_admin_user", "admin"
        )
        admin_cert, admin_key, admin_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, admin_user
        )
        admin_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(admin_cert))
        admin_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(admin_key))

        filename1 = "mtls_ordering_crl.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, admin_serial, filename1, crl_number=1
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename1)
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )

        with self.assertRaises(
            requests.exceptions.SSLError,
            msg="A revoked cert mapped to a full-admin RBAC user must still be "
                "rejected at the TLS layer -- revocation must be checked before "
                "identity extraction/RBAC, never after",
        ):
            self.crl_utils.perform_mtls_handshake(
                self.cluster.master.ip, self.MGMT_PORT, admin_cert_path, admin_key_path,
            )
        self.log.info(
            "Revoked cert mapped to a full-admin user rejected at the TLS "
            "layer -- revocation is checked before RBAC, as required"
        )

        # A second, independently-trusted CA. leaf2 deliberately reuses
        # admin_serial -- a serial actually revoked under CA-1 -- not an
        # arbitrary unrevoked one, so the collision actually proves isolation.
        ca2_cert, ca2_key = self.crl_utils.generate_ca("TestCA2MtlsIsolation")
        self._trust_ca_on_cluster(ca2_cert)

        valid_user, _ = self._create_rbac_test_user(
            "mtls_isolation_valid_user", "admin"
        )
        leaf1_cert, leaf1_key, serial1 = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, valid_user
        )
        leaf1_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf1_cert))
        leaf1_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf1_key))

        leaf2_cn = "mtls_isolation_ca2_leaf"
        leaf2_cert, leaf2_key, _ = self.crl_utils.generate_leaf_cert(
            ca2_cert, ca2_key, leaf2_cn, serial=admin_serial
        )
        leaf2_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf2_cert))
        leaf2_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf2_key))

        filename2 = "mtls_isolation_crl2_ca2.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename2,
            self.crl_utils.build_crl(
                ca2_cert, ca2_key, revoked_serials=[999999], crl_number=1,
            ),
        )
        self.assertTrue(status, f"CA-2 unrelated CRL upload failed: {content}")
        self._track_uploaded_file(filename2)
        self.log.info(
            f"Fixture ready: leaf1 (base CA, serial {serial1}, not revoked), "
            f"CA-2 trusted with its own CRL revoking an unrelated serial, "
            f"leaf2 (CA-2, serial {admin_serial} -- the serial CA-1 has "
            f"actually revoked above, not merely an arbitrary unrevoked one -- "
            f"not itself revoked under CA-2's own CRL)"
        )

        # leaf1 unaffected by CA-2's unrelated, already-loaded CRL.
        whoami1 = self.crl_utils.get_identity_via_mtls(
            self.cluster.master.ip, self.MGMT_PORT, leaf1_cert_path, leaf1_key_path,
        )
        self.assertEqual(
            whoami1.get("id"), valid_user,
            f"leaf1 should authenticate normally despite CA-2's unrelated CRL "
            f"being loaded, got whoami={whoami1}",
        )
        self.log.info("leaf1 connects normally; CA-2's unrelated CRL has no effect")

        # leaf2 must connect -- CA-1's revocation must not leak into CA-2's
        # domain just because the serial numbers match.
        self.assertTrue(
            self._handshake_ok(leaf2_cert_path, leaf2_key_path),
            "leaf2 (different trusted CA, colliding with a serial actually "
            "revoked under CA-1, not itself revoked) should connect -- CRL "
            "scoping must be issuer-based, not raw serial number",
        )
        self.log.info(
            "leaf2 connects despite colliding with a serial genuinely revoked "
            "under a different CA -- cross-CA isolation holds"
        )

    def test_crl_diagnostics_endpoints(self):
        """diagnostics/status shape, concurrent reloadCrl idempotency,
        per-node behaviour when one node is down, and diagnostics/validate
        (real 4-value enum, untrusted-issuer, policy override, cert-count
        boundary, no-certs cluster-cert mode, CA untrusted after its CRL
        was already loaded, an expired-vs-missing CRL distinction, and a
        parity check against a real live mTLS handshake for the same
        certs)."""
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Disabled", "nodeToNode": "Disabled"},
        )
        revoked_cert, revoked_key, revoked_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "diagRevoked"
        )
        valid_cert, valid_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "diagValid"
        )
        valid_pem = self.crl_utils.cert_to_pem(valid_cert).decode()
        revoked_pem = self.crl_utils.cert_to_pem(revoked_cert).decode()

        filename = "diag_endpoint.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [revoked_serial], filename,
            crl_number=1,
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        node_key = f"{self.cluster.master.ip}:8091"

        # -- diagnostics/status: full response-shape assertion --
        status, content = self.crl_utils.diagnostics_status(self.rest)
        self.assertTrue(status, f"diagnostics/status failed: {content}")
        entry = self.crl_utils.find_diagnostics_file_entry(content, node_key, filename)
        self.assertIsNotNone(entry, f"Uploaded file missing from status: {content}")
        for key in ("filename", "source", "cacheStatus", "entries", "lastReload"):
            self.assertIn(key, entry, f"Missing key {key!r} in file status: {entry}")
        for reload_key in ("result", "time", "errors"):
            self.assertIn(reload_key, entry["lastReload"])
        self.assertEqual(entry["cacheStatus"], "active")
        self.log.info("diagnostics/status response shape correct")

        # -- Concurrent reloadCrl: idempotent, byte-identical results --
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
            results = list(
                pool.map(lambda _: self.crl_utils.reload_crl(self.rest), range(10))
            )
        for ok, resp in results:
            self.assertTrue(ok, f"Concurrent reloadCrl failed: {resp}")
        first = results[0][1]
        for ok, resp in results[1:]:
            self.assertEqual(resp, first, "Concurrent reloadCrl responses diverged")
        self.log.info("10 concurrent reloadCrl calls returned identical results")

        # -- diagnostics/validate: baseline good/revoked, real 4-value enum --
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[valid_pem]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(content["results"][0]["status"], "good")
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[revoked_pem]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(content["results"][0]["status"], "revoked")

        # A cert from a CA that was never trusted at all collapses to the
        # same "undetermined" status as a genuinely missing CRL -- there is
        # no distinct "untrusted issuer" value in the real (4-value) enum.
        untrusted_ca_cert, untrusted_ca_key = self.crl_utils.generate_ca(
            "DiagCAUntrusted"
        )
        untrusted_cert, _, _ = self.crl_utils.generate_leaf_cert(
            untrusted_ca_cert, untrusted_ca_key, "diagUntrustedIssuer"
        )
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(untrusted_cert).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(content["results"][0]["status"], "undetermined")
        self.log.info(
            "Baseline good/revoked correct; untrusted-issuer cert reports "
            "'undetermined' -- confirms the real 4-value enum"
        )

        # -- policy override actually overrides the cluster's real policy;
        #    Disabled is rejected outright (nothing to test with it) --
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[revoked_pem]
        )
        self.assertTrue(status)
        self.assertEqual(
            content["results"][0]["status"], "revoked",
            "policy override must reflect the supplied policy, not the "
            "cluster's actually-configured Disabled policy",
        )
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Disabled", certs=[revoked_pem]
        )
        self.assertFalse(status, f"policy=Disabled should be rejected, got: {content}")
        self.log.info("Policy override works; policy=Disabled correctly rejected")

        # -- omitting certs evaluates the cluster's own installed certs --
        status, content = self.crl_utils.diagnostics_validate(self.rest, policy="Require")
        self.assertTrue(status, f"diagnostics/validate (no certs) failed: {content}")
        self.assertTrue(
            content.get("usingClusterCertificates"),
            f"Expected usingClusterCertificates=true: {content}",
        )
        cert_types = {r["certificateType"] for r in content["results"]}
        self.assertIn("client_cert", cert_types)
        self.assertIn("node_cert", cert_types)
        self.log.info("No-certs mode evaluates the cluster's own client_cert+node_cert")

        # -- cert-count boundary: 100 accepted, 101 rejected --
        hundred_certs = [valid_pem] * 100
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=hundred_certs
        )
        self.assertTrue(status, f"100 certs should be accepted: {content}")
        self.assertEqual(len(content["results"]), 100)
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=hundred_certs + [valid_pem]
        )
        self.assertFalse(status, f"101 certs should be rejected, got: {content}")
        self.log.info("100/101-cert boundary enforced correctly")

        # -- CA untrusted after its CRL was already loaded/applied: status
        #    flips to "untrusted", and diagnostics/validate's free-text
        #    details distinguish a rejected CRL from one that never existed --
        status, content = self.crl_utils.untrust_ca_by_cn(self.rest, "TestCA1")
        self.assertTrue(status, f"Untrust-by-CN diag/eval failed: {content}")
        try:
            status, content = self.crl_utils.diagnostics_status(self.rest)
            self.assertTrue(status)
            entry = self.crl_utils.find_diagnostics_file_entry(content, node_key, filename)
            self.assertIsNotNone(entry)
            self.assertEqual(
                entry["cacheStatus"], "untrusted",
                "CRL's issuing CA is no longer trusted -- status should flip",
            )
            status, content = self.crl_utils.diagnostics_validate(
                self.rest, policy="Require", certs=[revoked_pem]
            )
            self.assertTrue(status)
            result = content["results"][0]
            self.assertEqual(result["status"], "undetermined")
            self.assertIn(
                "rejected", result.get("details", "").lower(),
                f"Expected details to distinguish a rejected (untrusted) CRL "
                f"from a genuinely missing one, got: {result}",
            )
        finally:
            self._trust_ca_on_cluster(self.ca_cert)
        self.log.info(
            "CA untrusted after CRL load: cacheStatus flips to 'untrusted', "
            "diagnostics/validate details distinguish rejected-CRL from missing-CRL"
        )

        # -- diagnostics/validate distinguishes an expired CRL from a
        # genuinely missing one, via the same "expired CRLs: ..." detail
        # text already confirmed for the runtime enforcement path.
        # Clears every other file for this CA first: "freshest CRL wins
        # per issuer" doesn't mean "only the single freshest one counts
        # for everything" -- with the earlier diag_endpoint.pem (still
        # active, non-expired) also loaded for the same issuer, the
        # system falls back to it once the newer one expires, and
        # expired_cert (revoked by neither file) came back "good"
        # instead of "undetermined" -- caught live, not assumed. --
        self._cleanup_created_files()
        expired_cert, _, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "diagExpiredLeaf"
        )
        now = datetime.datetime.now(datetime.timezone.utc)
        expired_filename = "diag_expired.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, expired_filename,
            self.crl_utils.build_crl(
                self.ca_cert, self.ca_key,
                this_update=now - datetime.timedelta(seconds=3),
                next_update=now + datetime.timedelta(seconds=6),
                crl_number=2,
            ),
        )
        self.assertTrue(status, f"Short-lived CRL upload failed: {content}")
        self._track_uploaded_file(expired_filename)
        self.crl_utils.reload_crl(self.rest)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status, diag = self.crl_utils.diagnostics_status(self.rest)
            entry = next(
                (f for f in diag.get(node_key, {}).get("crlFiles", [])
                 if f["filename"] == expired_filename),
                None,
            )
            if entry and entry.get("cacheStatus") == "expired":
                break
            time.sleep(2)
        else:
            self.fail(f"{expired_filename} never reported cacheStatus=expired")
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(expired_cert).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        result = content["results"][0]
        self.assertEqual(result["status"], "undetermined")
        self.assertIn(
            "expired crls", result.get("details", "").lower(),
            f"Expected details to distinguish an expired CRL from a "
            f"genuinely missing one, got: {result}",
        )
        self.log.info(
            "diagnostics/validate distinguishes an expired CRL from a "
            "genuinely missing one via the 'expired CRLs: ...' detail text"
        )

        # -- diagnostics/validate's verdict for a cert matches what a real
        # live mTLS handshake with that same cert actually does, once the
        # cluster's real policy is set to match what's passed to
        # diagnostics/validate -- every other diagnostics/validate check
        # in this test uses the policy *parameter* only, independent of
        # the cluster's actually-configured (Disabled) policy. --
        self._enable_client_cert_auth(state="enable")
        status, content = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Policy change failed: {content}")
        # The earlier _cleanup_created_files() (for the expired-CRL
        # sub-case above) also removed diag_endpoint.pem, so revoked_pem
        # is no longer actually revoked by any loaded CRL -- re-establish
        # the revocation under a fresh filename/crl_number before using
        # revoked_pem/revoked_cert as "known revoked" below.
        parity_filename = "diag_parity.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [revoked_serial],
            parity_filename, crl_number=3,
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(parity_filename)
        self.crl_utils.reload_crl(self.rest)
        revoked_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(revoked_cert))
        revoked_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(revoked_key))
        valid_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(valid_cert))
        valid_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(valid_key))

        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[revoked_pem]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(content["results"][0]["status"], "revoked")
        self.assertFalse(
            self._handshake_ok(revoked_cert_path, revoked_key_path),
            "A live handshake with the same cert diagnostics/validate "
            "calls 'revoked' must also actually be rejected",
        )

        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[valid_pem]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(content["results"][0]["status"], "good")
        self.assertTrue(
            self._handshake_ok(valid_cert_path, valid_key_path),
            "A live handshake with the same cert diagnostics/validate "
            "calls 'good' must also actually connect",
        )
        self.log.info(
            "diagnostics/validate's verdict matches a real live mTLS "
            "handshake outcome for the same certs"
        )

        # -- Self-signed root: 'good' with no CRL lookup at all -- a
        # self-signed cert cannot be revoked by a CRL, matching production's
        # own self-signed-CA skip (menelaus_web_crl.erl:check_otp_cert). --
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(self.ca_cert).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        result = content["results"][0]
        self.assertEqual(result["status"], "good")
        self.assertEqual(result.get("details"), "self-signed root; not CRL-checked")
        self.log.info("Self-signed root cert: 'good' with no CRL lookup, exact details text")

        # -- Exact (not substring) details text for a genuinely no-CRL cert:
        # no suffix at all when nothing is expired/considered. Dedicated CA
        # -- self.ca_cert already has an active CRL for this scope. --
        no_crl_ca_cert, no_crl_ca_key = self.crl_utils.generate_ca("DiagNoCRLCA")
        self._trust_ca_on_cluster(no_crl_ca_cert)
        no_crl_leaf, _, _ = self.crl_utils.generate_leaf_cert(
            no_crl_ca_cert, no_crl_ca_key, "diagNoCrlLeaf"
        )
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(no_crl_leaf).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        result = content["results"][0]
        self.assertEqual(result["status"], "undetermined")
        self.assertEqual(result.get("details"), "no usable CRL for this certificate")
        self.log.info("Exact 'no usable CRL for this certificate' details text confirmed")

        # -- policy defaults to Require when omitted -- must not fall back
        # to the cluster's real (here Disabled) policy: a wrong fallback
        # would silently report 'good' instead of 'revoked'. --
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"clientAuth": "Disabled", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Failed to set clientAuth=Disabled: {content}")
        status, content = self.crl_utils.diagnostics_validate(self.rest, certs=[revoked_pem])
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(
            content["results"][0]["status"], "revoked",
            "Omitting policy should default to Require, not the cluster's "
            "actually-configured (Disabled) policy",
        )
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Failed to restore clientAuth=Require: {content}")
        self.log.info("Omitted policy defaults to Require, independent of the cluster's real policy")

        # Per-node behaviour when one node is down: explicit `nodes` list
        # should surface it as an error entry; the default (no explicit
        # nodes) call silently omits it instead -- known gap, asserting
        # current actual behaviour.
        second = next(
            s for s in self.cluster.servers[:self.nodes_init]
            if s.ip != self.cluster.master.ip
        )
        second_key = f"{second.ip}:8091"
        # Fetched once while still healthy -- only its .id is needed for the
        # later status polls, and that stays stable regardless of health.
        second_otp_node = next(
            n for n in self.cluster_util.get_otp_nodes(self.cluster.master)
            if n.ip == second.ip
        )
        shell = RemoteMachineShellConnection(second)
        try:
            shell.stop_couchbase()
            self.assertTrue(
                self.cluster_util.wait_for_node_status(
                    self.cluster, second_otp_node, "unhealthy",
                    timeout_in_seconds=180,
                ),
                f"{second.ip} never reached status=unhealthy",
            )

            status, content = self.crl_utils.diagnostics_status(
                self.rest, nodes=[node_key, second_key]
            )
            self.assertTrue(status, f"Explicit-nodes diagnostics/status failed: {content}")
            self.assertIn(node_key, content)
            self.assertIn(second_key, content)
            self.assertIn(
                "error", content[second_key],
                f"Down node should surface as an error entry, got: {content[second_key]}",
            )

            status, content = self.crl_utils.diagnostics_status(self.rest)
            self.assertTrue(status, f"Default diagnostics/status failed: {content}")
            self.assertIn(node_key, content)
            self.assertIn(second_key, content)
            self.assertIn(
                "error", content[second_key],
                f"Down node should surface as an error entry, got: {content[second_key]}",
            )
        finally:
            shell.start_couchbase()
            shell.disconnect()
            self.assertTrue(
                self.cluster_util.wait_for_node_status(
                    self.cluster, second_otp_node, "healthy",
                    timeout_in_seconds=180,
                ),
                f"{second.ip} never recovered to status=healthy",
            )
        self.log.info(
            "Down node surfaces as an error entry both via an explicit "
            "nodes list and the default (no-nodes) call"
        )

    def test_crl_auditing_logs_and_metrics(self):
        """Audit events for CRL admin actions, RBAC-denied attempts, and a
        revoked-cert connection rejection (the last two via a generic
        event, not a CRL-specific one); no serial/PEM leakage into logs;
        revoked vs missing vs expired vs already-loaded-then-untrusted-CA
        CRL all producing distinguishable runtime log text; and the
        cm_crl_loads_total load-outcome metric (MB-73929) and
        cm_crl_status_checks_total revocation-check metric.

        Note: untrusted-issuer/forged-signature CRL rejection producing a
        distinct upload-time error message is already covered by
        test_crl_trust_and_signature_boundary -- not re-tested here.
        """
        server = self.cluster.master

        def set_audit_enabled(enabled):
            # /settings/audit takes classic form-encoded params, not a
            # JSON body (unlike /settings/crl) -- confirmed via a 400 the
            # hard way.
            return requests.post(
                f"http://{server.ip}:8091/settings/audit",
                auth=(server.rest_username, server.rest_password),
                data={"auditdEnabled": "true" if enabled else "false"},
                timeout=30,
            )

        resp = set_audit_enabled(True)
        self.assertEqual(
            resp.status_code, 200, f"Failed to enable auditing: {resp.text}"
        )
        try:
            self._test_crl_auditing_logs_and_metrics_body(server)
        finally:
            # No other CRLBase teardown step touches /settings/audit --
            # this test is the only one that enables it, so it's on this
            # test to turn it back off regardless of outcome.
            set_audit_enabled(False)

    def _test_crl_auditing_logs_and_metrics_body(self, server):
        self._enable_client_cert_auth(state="enable")
        # Starts Disabled so the audited settings-change block below makes a
        # real Disabled->Require transition, not a same-value re-POST.
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Disabled", "nodeToNode": "Disabled"},
        )
        revoked_cert, revoked_key, revoked_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "auditRevoked"
        )
        revoked_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(revoked_cert))
        revoked_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(revoked_key))

        baseline_filename = "audit_baseline.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, baseline_filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=1),
        )
        self.assertTrue(status, f"Baseline CRL upload failed: {content}")
        self._track_uploaded_file(baseline_filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertTrue(
            self._handshake_ok(revoked_cert_path, revoked_key_path),
            "Baseline: cert should connect before being revoked",
        )

        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            # Each admin-API action (upload, delete, settings change,
            # reload) should add its own audit entry.
            before = audit_keyword_count(shell, self.AUDIT_LOG_PATH, "upload crl file")
            filename = "audit_admin_actions.pem"
            status, content = self.crl_utils.upload_file(
                self.rest, filename,
                self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=2),
            )
            self.assertTrue(status, f"Upload failed: {content}")
            self._track_uploaded_file(filename)
            self.assertGreater(
                audit_keyword_count(shell, self.AUDIT_LOG_PATH, "upload crl file"), before,
                "Expected a new upload crl file audit entry",
            )
            upload_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8308)
            self._assert_audit_event_shape(upload_event, 8308)
            self.assertEqual(
                upload_event["filename"], filename,
                "Audited filename does not match the uploaded file",
            )

            before = audit_keyword_count(shell, self.AUDIT_LOG_PATH, "delete crl file")
            status, content = self.crl_utils.delete_file(self.rest, filename)
            self.assertTrue(status, f"Delete failed: {content}")
            self._created_files.remove(filename)
            self.assertGreater(
                audit_keyword_count(shell, self.AUDIT_LOG_PATH, "delete crl file"), before,
                "Expected a new delete crl file audit entry",
            )
            delete_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8309)
            self._assert_audit_event_shape(delete_event, 8309)
            self.assertEqual(
                delete_event["filename"], filename,
                "Audited filename does not match the deleted file",
            )

            before = audit_keyword_count(shell, self.AUDIT_LOG_PATH, "crl settings")
            status, content = self.crl_utils.set_settings(
                self.rest,
                policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
            )
            self.assertTrue(status, f"Settings change failed: {content}")
            self.assertGreater(
                audit_keyword_count(shell, self.AUDIT_LOG_PATH, "crl settings"), before,
                "Expected a new crl settings audit entry",
            )
            settings_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8307)
            self._assert_audit_event_shape(settings_event, 8307)
            self.assertEqual(
                settings_event["settings"], content,
                "Audited settings payload does not match the merged config "
                "the API itself returned",
            )
            # Known product gap (menelaus_web_crl.erl:handle_post_settings):
            # the pre-change config is never read before the new one is
            # written, so this event has no architectural way to capture
            # what the policy *was* before this change -- confirmed live,
            # not just from source. This pins today's behavior so a future
            # fix that adds an old-value field is caught here as a
            # passing-test signal to flip into a positive assertion.
            for legacy_key in ("previousSettings", "old_policy", "oldSettings"):
                self.assertNotIn(
                    legacy_key, settings_event,
                    f"Unexpected '{legacy_key}' key in the crl settings audit "
                    f"event -- if the old-policy-value gap has been fixed, "
                    f"update this test to assert on its actual value instead "
                    f"of its absence",
                )

            before = audit_keyword_count(shell, self.AUDIT_LOG_PATH, "reload crl")
            status, content = self.crl_utils.reload_crl(self.rest)
            self.assertTrue(status, f"Reload failed: {content}")
            self.assertGreater(
                audit_keyword_count(shell, self.AUDIT_LOG_PATH, "reload crl"), before,
                "Expected a new reload crl audit entry",
            )
            # Event 8310 carries no CRL-specific payload field at all (per
            # audit_descriptor.json) -- only the shared actor/timestamp
            # envelope is asserted here, intentionally.
            reload_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8310)
            self._assert_audit_event_shape(reload_event, 8310)
            self.log.info(
                "Admin-API audit events present for upload/delete/settings/"
                "reload, each with the correct actor/timestamp/payload"
            )

            # A rejected (invalid value) settings change must not add a
            # new audit entry.
            before = audit_keyword_count(shell, self.AUDIT_LOG_PATH, "crl settings")
            before_settings_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8307)
            status, content = self.crl_utils.set_settings(
                self.rest, policyPerScope={"clientAuth": "NotARealPolicy"},
            )
            self.assertFalse(status, f"Invalid policy value should be rejected, got: {content}")
            self.assertEqual(
                audit_keyword_count(shell, self.AUDIT_LOG_PATH, "crl settings"), before,
                "A rejected settings POST should not itself add a crl settings entry",
            )
            # Stronger, corroborating proof of the same thing: not just "the
            # keyword count didn't change" but "the specific event's own
            # timestamp is identical before and after" -- no new 8307 line
            # was appended at all.
            after_settings_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8307)
            self.assertEqual(
                before_settings_event["timestamp"], after_settings_event["timestamp"],
                "A rejected settings POST must not append a new crl settings audit entry",
            )
            self.log.info("Rejected (400) settings change does not add a new audit entry")

            # A revoked-cert connection rejection is audited via the
            # generic "authentication failure" event (its free-text
            # `reason` names the TLS alert, e.g. "...Certificate Revoked"),
            # not a CRL-specific event -- same pattern as the RBAC-denial
            # check below, which also uses a generic event.
            status, content = self.crl_utils.revoke_and_upload(
                self.rest, self.ca_cert, self.ca_key, [revoked_serial],
                baseline_filename, crl_number=3,
            )
            self.assertTrue(status, f"Revoke upload failed: {content}")
            self.crl_utils.reload_crl(self.rest)
            before = audit_keyword_count(shell, self.AUDIT_LOG_PATH, "revok")
            self.assertFalse(
                self._handshake_ok(revoked_cert_path, revoked_key_path),
                "Cert should now be rejected as revoked",
            )
            self.assertGreater(
                audit_keyword_count(shell, self.AUDIT_LOG_PATH, "revok"), before,
                "Expected a new audit entry mentioning the revocation "
                "(a generic authentication-failure event, not CRL-specific)",
            )
            self.log.info(
                "Revoked-cert connection rejection is audited via the "
                "generic authentication-failure event"
            )
            # Capture the actual auth_failure (event 8264) audit event's
            # free-text `reason` -- this, not just "some new audit entry
            # appeared", is what the PRD's "distinguishable audit/log
            # reason" actually needs proving. Compared against
            # missing/expired/untrusted's own reason text further below.
            revoked_auth_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8264)
            self.assertIsNotNone(
                revoked_auth_event, "No auth_failure (8264) audit event found "
                "for the revoked-cert rejection"
            )
            revoked_reason = revoked_auth_event.get("reason")
            self.assertTrue(
                revoked_reason, f"auth_failure event missing a reason: {revoked_auth_event}"
            )

            # Envelope: raw_url is always "-", no real_userid (nothing
            # authenticated), local side is the mgmt/ssl_rest listener.
            self.assertEqual(revoked_auth_event.get("raw_url"), "-")
            self.assertNotIn("real_userid", revoked_auth_event)
            self.assertEqual(
                revoked_auth_event.get("local", {}).get("port"), self.MGMT_PORT,
            )

            # No raw serial number or PEM/DER bytes should leak into the
            # rejection log line. Greps for cb_crl's own log lines
            # specifically, rather than a plain tail -- unrelated
            # ns_server activity (memcached config pushes, RBAC/roles-
            # cache rebuilds) can easily push the actual CRL-check line
            # out of a small fixed-size tail before it's ever read.
            recent = grep_remote_log(shell, self.DEBUG_LOG_PATH, "(CRL)", lines=3)
            self.assertIn(
                "<ud>", recent,
                "Expected redaction tags around the cert subject in the "
                "rejection log line",
            )
            serial_hex = format(revoked_serial, "X")
            self.assertNotIn(
                serial_hex, recent,
                "Raw serial number must not appear in the rejection log line",
            )
            self.assertNotIn(
                "BEGIN CERTIFICATE", recent,
                "Raw PEM content must not leak into logs",
            )
            self.log.info("No raw serial number or PEM content found in the rejection log line")

            # The same leakage check, but against the audit log
            # specifically -- current-audit.log carries admin-action
            # payloads (filenames, full settings JSON) that debug.log
            # doesn't, so it needs its own check rather than assuming
            # debug.log's check covers it. The <ud> redaction-tag check
            # above doesn't have an audit-log equivalent: these fields are
            # structured JSON values (filenames, actor identity), not
            # free-text log lines needing redaction tags in the same sense.
            audit_tail = tail_remote_log(shell, self.AUDIT_LOG_PATH, lines=1000)
            self.assertNotIn(
                serial_hex, audit_tail,
                "Raw serial number must not appear in the audit log",
            )
            self.assertNotIn(
                "BEGIN CERTIFICATE", audit_tail,
                "Raw PEM content must not leak into the audit log",
            )
            self.log.info("No raw serial number or PEM content found in the audit log")

            # Revoked, missing, and expired CRL should each produce
            # distinguishable log text. Revoked's line is already in
            # `recent` above ("Certificate revoked ...").
            self.assertIn("Certificate revoked", recent)

            # An unauthorized (RBAC-denied) admin action IS audited, via
            # the generic access-forbidden event, not a CRL-specific one.
            low_priv_user, low_priv_pass = self._create_rbac_test_user(
                "audit_low_priv_user", "views_admin[*]"
            )
            before = audit_keyword_count(shell, self.AUDIT_LOG_PATH, "access forbidden")
            resp = requests.post(
                f"http://{server.ip}:8091/settings/crl",
                auth=(low_priv_user, low_priv_pass),
                headers={"Content-Type": "application/json"},
                json={"policyPerScope": {"clientAuth": "Disabled"}},
                timeout=30,
            )
            self.assertEqual(
                resp.status_code, 403,
                f"Low-privilege user should get 403, got {resp.status_code}: {resp.text}",
            )
            self.assertGreater(
                audit_keyword_count(shell, self.AUDIT_LOG_PATH, "access forbidden"), before,
                "Expected a new generic access-forbidden audit entry",
            )
            # The event must name the denied actor, not just exist.
            forbidden_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8275)
            self.assertEqual(
                (forbidden_event or {}).get("real_userid"),
                {"domain": "local", "user": low_priv_user},
                f"access-forbidden event must name the denied actor: {forbidden_event}",
            )
            self.log.info(
                "RBAC-denied CRL settings change audited via the generic "
                "access-forbidden event, naming the low-privilege actor"
            )

            # Missing: delete every CRL file so nothing applies to this CA.
            self._cleanup_created_files()
            self.crl_utils.reload_crl(self.rest)
            missing_cert, missing_key, _ = self.crl_utils.generate_leaf_cert(
                self.ca_cert, self.ca_key, "auditMissing"
            )
            missing_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(missing_cert))
            missing_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(missing_key))
            self.crl_utils.wait_for_crl_log_text(
                shell, self.DEBUG_LOG_PATH, self.cluster.master.ip, self.MGMT_PORT,
                missing_cert_path, missing_key_path,
                ["undetermined", "no usable crl"],
            )
            missing_auth_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8264)
            self.assertIsNotNone(
                missing_auth_event, "No auth_failure (8264) audit event found "
                "for the missing-CRL rejection"
            )
            missing_reason = missing_auth_event.get("reason")
            self.assertTrue(
                missing_reason, f"auth_failure event missing a reason: {missing_auth_event}"
            )

            # Expired: a short-lived CRL, uploaded valid, waited past its
            # own next_update via real wall-clock time.
            now = datetime.datetime.now(datetime.timezone.utc)
            expired_filename = "audit_short_lived.pem"
            short_lived_pem = self.crl_utils.build_crl(
                self.ca_cert, self.ca_key, revoked_serials=[],
                this_update=now - datetime.timedelta(seconds=2),
                next_update=now + datetime.timedelta(seconds=8),
                crl_number=4,
            )
            status, content = self.crl_utils.upload_file(
                self.rest, expired_filename, short_lived_pem
            )
            self.assertTrue(status, f"Short-lived CRL upload failed: {content}")
            self._track_uploaded_file(expired_filename)
            self.crl_utils.reload_crl(self.rest)
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                status, content = self.crl_utils.diagnostics_status(self.rest)
                entry = next(
                    (f for f in content.get(f"{server.ip}:8091", {}).get("crlFiles", [])
                     if f["filename"] == expired_filename),
                    None,
                )
                if entry and entry.get("cacheStatus") == "expired":
                    break
                time.sleep(2)
            else:
                self.fail(f"{expired_filename} never reported cacheStatus=expired")
            # Expired-CRL rejection should be distinguishable from a
            # genuinely missing CRL -- if "expired" stops appearing, the
            # two wordings have collapsed back together.
            self.crl_utils.wait_for_crl_log_text(
                shell, self.DEBUG_LOG_PATH, self.cluster.master.ip, self.MGMT_PORT,
                missing_cert_path, missing_key_path,
                ["undetermined", "expired"],
            )
            expired_auth_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8264)
            self.assertIsNotNone(
                expired_auth_event, "No auth_failure (8264) audit event found "
                "for the expired-CRL rejection"
            )
            expired_reason = expired_auth_event.get("reason")
            self.assertTrue(
                expired_reason, f"auth_failure event missing a reason: {expired_auth_event}"
            )
            self.log.info(
                "Revoked/missing/expired CRL rejections all produce "
                "distinguishable log text"
            )

            # An already-loaded CRL whose issuing CA becomes untrusted
            # afterward also gets a distinguishable runtime log line --
            # but confirmed live that a real handshake won't show it: once
            # untrusted, the connection is rejected at the generic TLS
            # chain-validation layer, before cb_crl:apply_policy ever
            # runs, so no "(CRL)" line appears for it. diagnostics/validate
            # exercises that exact same runtime code path directly (its
            # own response text already matches this log line format), so
            # it's used here instead of wait_for_crl_log_text's
            # live-handshake polling.
            untrusted_ca_cert, untrusted_ca_key = self.crl_utils.generate_ca(
                "AuditUntrustedCA"
            )
            self._trust_ca_on_cluster(untrusted_ca_cert)
            untrusted_leaf_cert, untrusted_leaf_key, _ = self.crl_utils.generate_leaf_cert(
                untrusted_ca_cert, untrusted_ca_key, "auditUntrustedLeaf"
            )
            untrusted_leaf_cert_path = self._write_temp_pem(
                self.crl_utils.cert_to_pem(untrusted_leaf_cert)
            )
            untrusted_leaf_key_path = self._write_temp_pem(
                self.crl_utils.key_to_pem(untrusted_leaf_key)
            )
            untrusted_ca_filename = "audit_untrusted_ca.pem"
            status, content = self.crl_utils.upload_file(
                self.rest, untrusted_ca_filename,
                self.crl_utils.build_crl(untrusted_ca_cert, untrusted_ca_key, crl_number=1),
            )
            self.assertTrue(status, f"CRL upload failed: {content}")
            self._track_uploaded_file(untrusted_ca_filename)
            self.crl_utils.reload_crl(self.rest)
            status, content = self.crl_utils.untrust_ca_by_cn(self.rest, "AuditUntrustedCA")
            self.assertTrue(status, f"Untrust-by-CN diag/eval failed: {content}")
            # Wait for the untrust to actually reach cb_crl_manager's cache
            # before validating -- diagnostics/status flipping to
            # "untrusted" is the confirmed signal that it has (same pattern
            # already proven in test_crl_diagnostics_endpoints).
            node_key = f"{self.cluster.master.ip}:8091"
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                status, diag = self.crl_utils.diagnostics_status(self.rest)
                entry = self.crl_utils.find_diagnostics_file_entry(
                    diag, node_key, untrusted_ca_filename
                )
                if entry and entry.get("cacheStatus") == "untrusted":
                    break
                time.sleep(2)
            else:
                self.fail(f"{untrusted_ca_filename} never reported cacheStatus=untrusted")
            status, content = self.crl_utils.diagnostics_validate(
                self.rest, policy="Require",
                certs=[self.crl_utils.cert_to_pem(untrusted_leaf_cert).decode()],
            )
            self.assertTrue(status, f"diagnostics/validate failed: {content}")          
            self.assertEqual(
                content["results"][0]["status"], "undetermined",
                f"Expected an already-loaded CRL whose issuing CA later "
                f"became untrusted to classify as 'undetermined': {content}",
            )
            self.log.info(
                "An already-loaded CRL whose issuing CA became untrusted "
                "also classifies as 'undetermined', distinguishable from "
                "missing/expired only by cacheStatus, confirmed above"
            )

            # A real handshake against this now-untrusted-CA cert is
            # rejected at the generic TLS chain-validation layer (see
            # comment above) -- still an auth_failure (8264) audit event,
            # just via a different reason (chain/CA validation, not a CRL
            # revocation-status verdict). Captured here purely to compare
            # its `reason` text against revoked/missing/expired below.
            self.assertFalse(
                self._handshake_ok(untrusted_leaf_cert_path, untrusted_leaf_key_path),
                "A cert whose issuing CA is untrusted should be rejected",
            )
            untrusted_auth_event = get_audit_event(shell, self.AUDIT_LOG_PATH, 8264)
            self.assertIsNotNone(
                untrusted_auth_event, "No auth_failure (8264) audit event found "
                "for the untrusted-CA rejection"
            )
            untrusted_reason = untrusted_auth_event.get("reason")
            self.assertTrue(
                untrusted_reason, f"auth_failure event missing a reason: {untrusted_auth_event}"
            )

            # The PRD asks that revoked/missing/expired/untrusted-chain each
            # produce "a distinguishable audit/log reason code" -- there is
            # no such coded enum (all four route through the same generic
            # auth_failure event, confirmed above), but its free-text
            # `reason` field is what actually stands in for one. Prove that
            # stand-in is genuine: all four reasons here, not just "some
            # event fired".
            reasons_by_case = {
                "revoked": revoked_reason,
                "missing": missing_reason,
                "expired": expired_reason,
                "untrusted": untrusted_reason,
            }
            self.assertEqual(
                len(set(reasons_by_case.values())), len(reasons_by_case),
                f"Expected all four failure types to have distinct "
                f"auth_failure reason text, got: {reasons_by_case}",
            )
            self.log.info(
                f"auth_failure audit event reason distinguishes all four "
                f"failure types: {reasons_by_case}"
            )

            # Re-establish a clean, non-expired CRL first -- the only one
            # active right now is the expired one from above, and under
            # Require that would reject any cert.
            before_loads = self.crl_utils.get_metric_value(
                server, "cm_crl_loads_total", {"status": "success"},
            ) or 0
            metrics_filename = "audit_metrics_clean.pem"
            # No reload_crl() here: the upload handler itself activates the
            # file and fires its own success tick. reload_crl() also forces
            # a reconcile of the cluster's OOTB CRL every call, which would
            # add an unrelated second increment and break the delta below.
            status, content = self.crl_utils.upload_file(
                self.rest, metrics_filename,
                self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=5),
            )
            self.assertTrue(status, f"Clean CRL upload failed: {content}")
            self._track_uploaded_file(metrics_filename)
            after_loads = self.crl_utils.get_metric_value(
                server, "cm_crl_loads_total", {"status": "success"},
            ) or 0
            self.assertEqual(
                after_loads, before_loads + 1,
                "Expected cm_crl_loads_total{status=\"success\"} to "
                "increment for the upload above",
            )
            self.log.info(
                "cm_crl_loads_total{status=\"success\"} incremented "
                "correctly for a genuine CRL load"
            )

            # Fresh certs below, not ones already checked earlier: the
            # decision cache is keyed by cert+CRL-version, so a re-checked
            # cert would hit cache instead of producing the fresh miss
            # this needs.

            valid_cert, valid_key, _ = self.crl_utils.generate_leaf_cert(
                self.ca_cert, self.ca_key, "auditMetricsValid"
            )
            valid_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(valid_cert))
            valid_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(valid_key))
            before_valid = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "good"},
            ) or 0
            self.assertTrue(
                self._handshake_ok(valid_cert_path, valid_key_path),
                "Fresh valid cert should connect",
            )
            after_valid = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "good"},
            ) or 0
            self.assertEqual(after_valid, before_valid + 1)

            # -- Hit path + no-op-reload version invariant: a reload with no
            # actual CRL content change must not bump the CRL version (the
            # property that keeps existing cache entries valid), and
            # re-checking the same cert afterward must hit cache rather than
            # recompute -- neither is asserted by the miss-only checks above.
            version_before = self.crl_utils.get_push_config_version(self.rest)
            self.crl_utils.reload_crl(self.rest)
            version_after = self.crl_utils.get_push_config_version(self.rest)
            self.assertEqual(
                version_before, version_after,
                "A no-op reload must not change the CRL version",
            )
            before_hit = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "hit", "verdict": "good"},
            ) or 0
            before_miss_again = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "good"},
            ) or 0
            self.assertTrue(
                self._handshake_ok(valid_cert_path, valid_key_path),
                "Re-checking the same still-valid cert should still connect",
            )
            after_hit = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "hit", "verdict": "good"},
            ) or 0
            after_miss_again = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "good"},
            ) or 0
            self.assertEqual(
                after_hit, before_hit + 1,
                "Re-checking the same cert after a no-op reload should hit cache",
            )
            self.assertEqual(
                after_miss_again, before_miss_again,
                "A cache hit must not also increment the miss counter",
            )
            self.log.info(
                "No-op reload leaves the CRL version unchanged; re-checking "
                "the same cert hits cache instead of recomputing"
            )

            metrics_revoked_cert, metrics_revoked_key, metrics_revoked_serial = (
                self.crl_utils.generate_leaf_cert(
                    self.ca_cert, self.ca_key, "auditMetricsRevoked"
                )
            )
            metrics_revoked_cert_path = self._write_temp_pem(
                self.crl_utils.cert_to_pem(metrics_revoked_cert)
            )
            metrics_revoked_key_path = self._write_temp_pem(
                self.crl_utils.key_to_pem(metrics_revoked_key)
            )
            status, content = self.crl_utils.revoke_and_upload(
                self.rest, self.ca_cert, self.ca_key, [metrics_revoked_serial],
                metrics_filename, crl_number=6,
            )
            self.assertTrue(status, f"Revoke upload failed: {content}")
            self.crl_utils.reload_crl(self.rest)
            before_revoked = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "revoked"},
            ) or 0
            self.assertFalse(
                self._handshake_ok(metrics_revoked_cert_path, metrics_revoked_key_path),
                "Fresh revoked cert should be rejected",
            )
            after_revoked = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "revoked"},
            ) or 0
            self.assertEqual(after_revoked, before_revoked + 1)
            self.log.info(
                "cm_crl_status_checks_total increments correctly for valid "
                "and revoked checks"
            )

            # -- verdict=undetermined: reachable via a CA with no CRL at
            # all. The metric label is policy-independent (notify_verdict
            # uses the pre-apply_policy RawVerdict) -- reported even under
            # Permissive, which lets the connection through. Dedicated CA
            # since self.ca_cert already has an active CRL for this scope. --
            undetermined_ca_cert, undetermined_ca_key = self.crl_utils.generate_ca(
                "AuditMetricsUndeterminedCA"
            )
            self._trust_ca_on_cluster(undetermined_ca_cert)
            undetermined_cert, undetermined_key, _ = self.crl_utils.generate_leaf_cert(
                undetermined_ca_cert, undetermined_ca_key, "auditMetricsUndetermined"
            )
            undetermined_cert_path = self._write_temp_pem(
                self.crl_utils.cert_to_pem(undetermined_cert)
            )
            undetermined_key_path = self._write_temp_pem(
                self.crl_utils.key_to_pem(undetermined_key)
            )
            before_undetermined = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "undetermined"},
            ) or 0
            self.assertFalse(
                self._handshake_ok(undetermined_cert_path, undetermined_key_path),
                "A cert with no covering CRL should be rejected under Require",
            )
            after_undetermined = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "undetermined"},
            ) or 0
            self.assertEqual(after_undetermined, before_undetermined + 1)

            # Same cert; Permissive lets it through but still labels it
            # undetermined -- a cache *miss* though, not a hit, since
            # policyPerScope is a hashed key and bumps the cache-busting
            # version (caught live: this first expected a hit).
            status, content = self.crl_utils.set_settings(
                self.rest,
                policyPerScope={"clientAuth": "Permissive", "nodeToNode": "Disabled"},
            )
            self.assertTrue(status, f"Failed to set clientAuth=Permissive: {content}")
            before_undetermined_permissive = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "undetermined"},
            ) or 0
            self.assertTrue(
                self._handshake_ok(undetermined_cert_path, undetermined_key_path),
                "Permissive should let an undetermined-status cert connect",
            )
            after_undetermined_permissive = self.crl_utils.get_metric_value(
                server, "cm_crl_status_checks_total",
                {"cache": "miss", "verdict": "undetermined"},
            ) or 0
            self.assertEqual(after_undetermined_permissive, before_undetermined_permissive + 1)
            status, content = self.crl_utils.set_settings(
                self.rest,
                policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
            )
            self.assertTrue(status, f"Failed to restore clientAuth=Require: {content}")
            self.log.info(
                "cm_crl_status_checks_total verdict=undetermined confirmed "
                "reachable and policy-independent -- same label under "
                "Require (rejected) and Permissive (connected)"
            )

            # -- Negative audit cases: no TLS-alert-shaped 8264 (raw_url="-")
            # for a successful handshake, plain TCP, or a client-generated
            # alert. get_audit_event() alone is too coarse: 8264 is also
            # used for unrelated REST auth failures (raw_url="/whoami"),
            # confirmed live via _handshake_ok's own identity lookup. --
            def last_tls_alert_auth_failure():
                tail = grep_remote_log(shell, self.AUDIT_LOG_PATH, '"id":8264,', lines=200)
                match = None
                for line in tail.splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        event = json.loads(line)
                    except ValueError:
                        continue
                    if event.get("id") == 8264 and event.get("raw_url") == "-":
                        match = event
                return match

            last_before = last_tls_alert_auth_failure()

            self.assertTrue(
                self._handshake_ok(valid_cert_path, valid_key_path),
                "Baseline: a successful handshake should still succeed",
            )
            self.assertEqual(
                (last_tls_alert_auth_failure() or {}).get("timestamp"),
                (last_before or {}).get("timestamp"),
                "A successful handshake must not add a new TLS-alert auth_failure entry",
            )

            raw_sock = socket.create_connection(
                (self.cluster.master.ip, self.MGMT_PORT), timeout=10
            )
            try:
                raw_sock.sendall(b"not a tls client hello\r\n\r\n")
                try:
                    raw_sock.recv(64)
                except OSError:
                    pass
            finally:
                raw_sock.close()
            self.assertEqual(
                (last_tls_alert_auth_failure() or {}).get("timestamp"),
                (last_before or {}).get("timestamp"),
                "A plain-TCP (non-TLS) connection must not add a new "
                "TLS-alert auth_failure entry -- it's a negotiation "
                "failure, not a certificate one",
            )

            # We (the client) reject the server's own certificate against
            # a CA we don't trust -- we generate the alert, so it arrives
            # at the server as a 'remote' alert (received, not generated).
            wrong_ca_cert, _ = self.crl_utils.generate_ca("AuditNegativeWrongCA")
            wrong_ca_path = self._write_temp_pem(self.crl_utils.cert_to_pem(wrong_ca_cert))
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.load_verify_locations(wrong_ca_path)
            ctx.check_hostname = False
            with self.assertRaises(ssl.SSLError):
                with socket.create_connection(
                    (self.cluster.master.ip, self.MGMT_PORT), timeout=10
                ) as plain_sock:
                    with ctx.wrap_socket(plain_sock):
                        pass
            self.assertEqual(
                (last_tls_alert_auth_failure() or {}).get("timestamp"),
                (last_before or {}).get("timestamp"),
                "A client-generated certificate rejection is a 'remote' "
                "alert from the server's side and must not be audited",
            )
            self.log.info(
                "Negative audit cases confirmed: no new auth_failure event "
                "for a successful handshake, a plain-TCP connection, or a "
                "client-generated (remote) alert"
            )

            # A metric reflecting CRL expiry status should exist
            # (structural check only -- the full expiry-alert lifecycle
            # is a separate test).
            all_metrics = self.crl_utils.get_all_metrics_text(server)
            self.assertIn("cm_alerts_triggered_total", all_metrics)
        finally:
            shell.disconnect()

    def test_crl_rbac_permission_boundaries(self):
        """RBAC across every CRL endpoint: a full-access security role
        reaches business logic everywhere; a read-only variant succeeds on
        read-shaped endpoints and is cleanly denied on write-shaped ones;
        a zero-permission user is denied everywhere; unauthenticated and
        invalid-credential requests get 401, distinct from an
        authenticated-but-unauthorized 403; and a live role downgrade
        takes effect on the very next request, no caching.

        Note: a denied action's own audit trail (via the generic
        access-forbidden event) is already covered by
        test_crl_auditing_logs_and_metrics -- not re-tested here.
        """
        base = f"http://{self.cluster.master.ip}:8091"

        def hit(method, path, auth, json_body=None, upload=False):
            url = base + path
            if upload:
                resp = requests.request(
                    method, url, auth=auth,
                    files={"file": ("rbac_probe.pem",
                                    self.crl_utils.build_crl(self.ca_cert, self.ca_key,
                                                             crl_number=1))},
                    timeout=30,
                )
            elif json_body is not None:
                resp = requests.request(
                    method, url, auth=auth,
                    headers={"Content-Type": "application/json"},
                    json=json_body, timeout=30,
                )
            else:
                resp = requests.request(method, url, auth=auth, timeout=30)
            return resp.status_code

        # Every CRL endpoint, split by whether the code gates it on the
        # read or write half of the {[admin,security], read|write}
        # permission -- upload is handled separately below (multipart).
        read_endpoints = [
            ("GET", "/settings/crl", None),
            ("GET", "/settings/crl/files", None),
            ("GET", "/settings/crl/diagnostics/status", None),
            ("POST", "/settings/crl/diagnostics/status", {}),
            ("POST", "/settings/crl/diagnostics/validate", {"policy": "Require"}),
        ]
        write_endpoints = [
            ("POST", "/settings/crl", {"policyPerScope": {"clientAuth": "Disabled"}}),
            ("DELETE", "/settings/crl/files/rbac_nonexistent.pem", None),
            ("POST", "/node/controller/reloadCrl", None),
        ]

        full_user, full_pass = self._create_rbac_test_user(
            "rbac_full_admin", "security_admin"
        )
        ro_user, ro_pass = self._create_rbac_test_user(
            "rbac_ro_admin", "ro_security_admin"
        )
        zero_user, zero_pass = self._create_rbac_test_user(
            "rbac_zero_perm", "views_admin[*]"
        )

        # A full-access role reaches business logic on every endpoint --
        # never blocked at the authorization gate, whatever the actual
        # outcome (200/400/404) turns out to be.
        for method, path, body in read_endpoints + write_endpoints:
            code = hit(method, path, (full_user, full_pass), body)
            self.assertNotIn(
                code, (401, 403),
                f"{method} {path} as a full-access role should not be "
                f"blocked, got {code}",
            )
        upload_code = hit("POST", "/settings/crl/files", (full_user, full_pass), upload=True)
        self.assertNotIn(
            upload_code, (401, 403),
            f"Upload as a full-access role should not be blocked, got {upload_code}",
        )
        self._track_uploaded_file("rbac_probe.pem")
        self.log.info("Full-access role reaches business logic on all 9 endpoints")

        # A read-only role succeeds on every read-shaped endpoint and is
        # cleanly denied on every write-shaped one -- no over- or
        # under-granting.
        for method, path, body in read_endpoints:
            code = hit(method, path, (ro_user, ro_pass), body)
            self.assertEqual(
                code, 200, f"{method} {path} as a read-only role should succeed, got {code}"
            )
        for method, path, body in write_endpoints:
            code = hit(method, path, (ro_user, ro_pass), body)
            self.assertEqual(
                code, 403, f"{method} {path} as a read-only role should be denied, got {code}"
            )
        upload_code = hit("POST", "/settings/crl/files", (ro_user, ro_pass), upload=True)
        self.assertEqual(
            upload_code, 403, f"Upload as a read-only role should be denied, got {upload_code}"
        )
        self.log.info("Read-only role: read endpoints succeed, write endpoints denied")

        # A user with no relevant permission at all is denied everywhere.
        for method, path, body in read_endpoints + write_endpoints:
            code = hit(method, path, (zero_user, zero_pass), body)
            self.assertEqual(
                code, 403, f"{method} {path} with no relevant permission should be denied, got {code}"
            )
        upload_code = hit("POST", "/settings/crl/files", (zero_user, zero_pass), upload=True)
        self.assertEqual(upload_code, 403)
        self.log.info("Zero-permission user denied on all 9 endpoints")

        # A fully unauthenticated request gets 401, distinct from the 403
        # an authenticated-but-unauthorized user gets above.
        code = hit("GET", "/settings/crl", None)
        self.assertEqual(code, 401, f"Unauthenticated request should get 401, got {code}")
        # Same for the diagnostics endpoints -- the fingerprinting concern
        # this row exists for applies to them too, not just /settings/crl.
        for method, path, body in [e for e in read_endpoints if "diagnostics" in e[1]]:
            code = hit(method, path, None, body)
            self.assertEqual(
                code, 401, f"Unauthenticated {method} {path} should get 401, got {code}"
            )

        # Invalid credentials (wrong password; nonexistent username) also
        # get 401, not a 403 and not a hang/500.
        code = hit("GET", "/settings/crl", (ro_user, "totally-wrong-password"))
        self.assertEqual(code, 401, f"Wrong password should get 401, got {code}")
        code = hit("GET", "/settings/crl", ("rbac_nonexistent_user_xyz", "whatever"))
        self.assertEqual(code, 401, f"Nonexistent user should get 401, got {code}")
        self.log.info(
            "Unauthenticated and invalid-credential requests correctly get "
            "401, not 403"
        )

        # A live role downgrade takes effect on the very next request --
        # no re-login, no caching window.
        code = hit("GET", "/settings/crl", (ro_user, ro_pass))
        self.assertEqual(code, 200, "Baseline: read-only role should succeed before downgrade")
        self._grant_rbac_role(ro_user, "views_admin[*]", password=ro_pass)
        code = hit("GET", "/settings/crl", (ro_user, ro_pass))
        self.assertEqual(
            code, 403,
            "Downgraded role should take effect on the very next request, "
            "not after some caching delay",
        )
        self.log.info("Live role downgrade took effect immediately, no staleness")

    def test_crl_cbauth_crls_validate(self):
        """POST /_cbauth/crlsValidate -- ns_server's actual contract with
        cbauth-registered GO services (Query/FTS/Analytics/Indexer/XDCR).
        Unlike diagnostics/validate, it has no policy override param: it
        always honors the cluster's real configured policy per scope, and
        (per menelaus_cbauth:handle_crls_validate_post/1) requires
        {[admin,internal], all} -- a strictly narrower RBAC grant than
        every other CRL endpoint, which only need {[admin,security], *}."""

        revoked_cert, revoked_key, revoked_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "cbauthRevoked"
        )
        revoked_b64 = self.crl_utils.cert_to_der_b64(revoked_cert)
        garbage_b64 = base64.b64encode(b"not a real der cert").decode()

        filename = "cbauth_crls_validate.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [revoked_serial], filename,
            crl_number=1,
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)

        # -- Real policy honored per scope, independently -- no override
        # param exists here, unlike diagnostics/validate. --
        status, content = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Policy change failed: {content}")

        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [revoked_b64], "clientAuth"
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        self.assertEqual(content["statuses"][0]["status"], "revoked")

        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [revoked_b64], "nodeToNode"
        )
        self.assertTrue(status)
        self.assertEqual(
            content["statuses"][0]["status"], "valid",
            "nodeToNode is Disabled -- same revoked cert must not be "
            "affected by clientAuth's Require policy",
        )
        self.log.info(
            "crlsValidate honors the real per-scope policy, independently "
            "(no override param, unlike diagnostics/validate)"
        )

        # -- Malformed-but-valid-base64 input: decode is only attempted
        # (and only then can fail) when the scope's policy actually
        # enforces -- under Disabled the verdict short-circuits to "valid"
        # before ever touching the bytes. Confirmed live, not assumed. --
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [garbage_b64], "clientAuth"
        )
        self.assertTrue(status)
        self.assertEqual(content["statuses"][0]["status"], "failed")
        self.assertIn("decode", content["statuses"][0].get("details", "").lower())
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [garbage_b64], "nodeToNode"
        )
        self.assertTrue(status)
        self.assertEqual(
            content["statuses"][0]["status"], "valid",
            "Disabled scope must short-circuit before attempting to "
            "decode the cert at all",
        )
        self.log.info(
            "Undecodable cert: 'failed' under an enforcing policy, "
            "'valid' (short-circuited) under Disabled"
        )

        # -- Chain ordering: response preserves input order, leaf first --
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [revoked_b64, self.crl_utils.cert_to_der_b64(self.ca_cert)], "clientAuth"
        )
        self.assertTrue(status)
        statuses = [r["status"] for r in content["statuses"]]
        self.assertEqual(
            statuses, ["revoked", "valid"],
            "Response order must match input order (leaf, then CA); the "
            "root CA itself is never CRL-checked",
        )
        self.log.info("Multi-cert chain response preserves input order")

        # -- Validation edge cases --
        base_url = f"http://{self.cluster.master.ip}:8091/_cbauth/crlsValidate"
        auth = (self.rest.username, self.rest.password)

        def post(body):
            resp = requests.post(
                base_url, auth=auth, headers={"Content-Type": "application/json"},
                json=body, timeout=30,
            )
            return resp.status_code

        self.assertEqual(post({"certs": [], "scope": "clientAuth"}), 400)
        self.assertEqual(post({"certs": [revoked_b64], "scope": "bogusScope"}), 400)
        self.assertEqual(post({"certs": ["not valid base64 !!!"], "scope": "clientAuth"}), 400)
        self.assertEqual(
            post({"certs": [revoked_b64], "scope": "clientAuth", "policy": "Require"}), 400,
            "Unlike diagnostics/validate, there is no policy override param "
            "-- supplying one must be rejected, not silently ignored",
        )
        self.assertEqual(post({"certs": [revoked_b64] * 100, "scope": "clientAuth"}), 200)
        self.assertEqual(post({"certs": [revoked_b64] * 101, "scope": "clientAuth"}), 400)
        self.log.info("Validation edge cases (empty/bad-scope/bad-base64/"
                       "unsupported-field/cert-count boundary) all correct")

        # -- RBAC: strictly narrower than every other CRL endpoint. A
        # security_admin role has full access to /settings/crl itself but
        # is cleanly denied here -- this endpoint alone requires
        # {[admin,internal], all}. --
        sec_user, sec_pass = self._create_rbac_test_user(
            "cbauth_crls_secadmin", "security_admin"
        )
        code = requests.post(
            base_url, auth=(sec_user, sec_pass),
            headers={"Content-Type": "application/json"},
            json={"certs": [revoked_b64], "scope": "clientAuth"}, timeout=30,
        ).status_code
        self.assertEqual(
            code, 403,
            "security_admin has full /settings/crl access but must still "
            "be denied on crlsValidate -- it needs [admin,internal], a "
            "strictly narrower grant than every other CRL endpoint",
        )
        code = requests.get(
            f"http://{self.cluster.master.ip}:8091/settings/crl",
            auth=(sec_user, sec_pass), timeout=30,
        ).status_code
        self.assertEqual(
            code, 200,
            "Contrast check: the same role has normal access to the "
            "regular admin CRL endpoints",
        )
        self.log.info(
            "crlsValidate correctly requires [admin,internal] -- strictly "
            "narrower than every other CRL endpoint's [admin,security]"
        )

        # -- expiration field: nextUpdate of the covering CRL, or null when
        # none was consulted. Dedicated CA (not self.ca_cert, whose already-
        # loaded CRL would coexist unreliably -- entry #21's gap) with an
        # explicit next_update so the expected value is precisely known. --
        expiry_ca_cert, expiry_ca_key = self.crl_utils.generate_ca("CbauthExpiryCA")
        self._trust_ca_on_cluster(expiry_ca_cert)
        expiry_valid_cert, _, _ = self.crl_utils.generate_leaf_cert(
            expiry_ca_cert, expiry_ca_key, "cbauthExpiryValid"
        )
        expiry_revoked_cert, _, expiry_revoked_serial = self.crl_utils.generate_leaf_cert(
            expiry_ca_cert, expiry_ca_key, "cbauthExpiryRevoked"
        )
        next_update = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=10)
        expiry_filename = "cbauth_crls_validate_expiry.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, expiry_ca_cert, expiry_ca_key, [expiry_revoked_serial], expiry_filename,
            crl_number=1, next_update=next_update,
        )
        self.assertTrue(status, f"Expiry-test CRL upload failed: {content}")
        self._track_uploaded_file(expiry_filename)
        self.crl_utils.reload_crl(self.rest)

        def parse_iso(ts):
            return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))

        # One cert per call -- certs is a single chain (leaf-first), not a
        # batch: two unrelated leafs in one call treats the first as an
        # unchecked "intermediate", silently skipping its real CRL check.
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(expiry_valid_cert)], "clientAuth",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        valid_result = content["statuses"][0]
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(expiry_revoked_cert)], "clientAuth",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        revoked_result = content["statuses"][0]
        self.assertEqual(valid_result["status"], "valid")
        self.assertEqual(revoked_result["status"], "revoked")
        for result in (valid_result, revoked_result):
            self.assertIsNotNone(result.get("expiration"), f"Expected a real expiration: {result}")
            self.assertLess(
                abs((parse_iso(result["expiration"]) - next_update).total_seconds()), 5,
                f"expiration should match the covering CRL's nextUpdate: {result}",
            )

        # A CA with no CRL published at all: undetermined, no CRL exists to
        # source an expiration from.
        no_crl_ca_cert, no_crl_ca_key = self.crl_utils.generate_ca("CbauthExpiryNoCRLCA")
        self._trust_ca_on_cluster(no_crl_ca_cert)
        no_crl_leaf, _, _ = self.crl_utils.generate_leaf_cert(
            no_crl_ca_cert, no_crl_ca_key, "cbauthExpiryNoCrlLeaf"
        )
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(no_crl_leaf)], "clientAuth",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        result = content["statuses"][0]
        self.assertEqual(result["status"], "undetermined")
        self.assertIsNone(
            result.get("expiration"), f"No CRL exists at all -- expiration should be null: {result}",
        )

        # Disabled policy short-circuits to valid with no CRL consulted at
        # all, so expiration is null regardless of any CRL that otherwise
        # applies (nodeToNode is still Disabled from earlier in this test).
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(expiry_revoked_cert)], "nodeToNode",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        result = content["statuses"][0]
        self.assertEqual(result["status"], "valid")
        self.assertIsNone(
            result.get("expiration"),
            f"nodeToNode=Disabled should short-circuit with expiration=null: {result}",
        )
        self.log.info(
            "expiration field: matches the covering CRL's nextUpdate for "
            "both valid and revoked, null when no CRL exists, and null "
            "when the scope's policy is Disabled"
        )

    def test_crl_cbauth_push_config(self):
        """The CRL 'push config' (cb_crl_manager:get_push_config/0) is what
        actually reaches cbauth-registered GO services and memcached --
        crlPolicyPerScope and a version number consumers use to know when
        to re-pull. Covers: the version bumps for every input that can
        change a revocation verdict (policy, checkIntermediateCerts, CRL
        files, trusted CAs), stays put on a genuine no-op re-post and on
        poll-interval-only changes (an 'operational' key, not 'hashed'),
        and the pushed policy always matches the real configured one.
        Also confirms the per-service cbauth CRL cache metrics exist with
        the right shape -- actually driving their hit/miss counters needs
        real downstream Go-service CRL-check activity, which is outside
        ns_server's control and out of scope here."""

        def version():
            return self.crl_utils.get_push_config_version(self.rest)

        v0 = version()

        # -- policyPerScope is a 'hashed' key: any change bumps the version --
        status, content = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Policy change failed: {content}")
        v1 = version()
        self.assertNotEqual(v0, v1, "policyPerScope is hashed -- version must change")

        # -- Re-posting the exact same value is a genuine no-op --
        status, content = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status)
        self.assertEqual(
            version(), v1, "Re-posting an unchanged value must not bump the version"
        )

        # -- checkIntermediateCerts is also a 'hashed' key --
        status, content = self.crl_utils.set_settings(
            self.rest, checkIntermediateCerts=True
        )
        self.assertTrue(status, f"Settings change failed: {content}")
        v2 = version()
        self.assertNotEqual(
            v1, v2, "checkIntermediateCerts is hashed -- version must change"
        )

        # -- dirPollIntervalMs is 'operational' -- version must NOT change --
        status, content = self.crl_utils.set_settings(
            self.rest, dirPollIntervalMs=45000
        )
        self.assertTrue(status, f"Settings change failed: {content}")
        self.assertEqual(
            version(), v2, "A poll-interval-only change must not affect the version"
        )
        self.crl_utils.set_settings(self.rest, dirPollIntervalMs=60000)
        self.log.info(
            "crlVersion bumps for hashed config keys, ignores a genuine "
            "no-op and an operational-only key change"
        )

        # -- Uploading/deleting a CRL file bumps it too, via file checksums --
        filename = "push_config_test.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=1),
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        v3 = version()
        self.assertNotEqual(v2, v3, "Uploading a CRL file must bump the version")

        status, content = self.crl_utils.delete_file(self.rest, filename)
        self.assertTrue(status, f"CRL delete failed: {content}")
        v4 = version()
        self.assertNotEqual(v3, v4, "Deleting a CRL file must bump the version again")
        self.log.info("crlVersion reflects the loaded-CRL-file set too")

        # -- Trusting/untrusting a CA bumps it too, via the trusted-CA set.
        # self.ca_cert is already trusted from setUp -- re-trusting it would
        # be a genuine no-op, so a second, genuinely new CA is used here. --
        extra_ca_cert, _ = self.crl_utils.generate_ca("PushConfigExtraCA")
        self._trust_ca_on_cluster(extra_ca_cert)
        v5 = version()
        self.assertNotEqual(v4, v5, "Trusting a new CA must bump the version")
        self._cleanup_trusted_cas()
        v6 = version()
        self.assertNotEqual(v5, v6, "Untrusting a CA must bump the version again")
        self.log.info("crlVersion reflects the trusted-CA set too")

        # -- The pushed policy always matches the real configured policy --
        status, content = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Permissive", "nodeToNode": "Require"},
        )
        self.assertTrue(status, f"Policy change failed: {content}")
        pushed_policy = self.crl_utils.get_push_config_policy_per_scope(self.rest)
        self.assertEqual(
            pushed_policy, {"clientAuth": "Permissive", "nodeToNode": "Require"},
            "Push payload's policy must match the real configured policy",
        )
        self.log.info("Push payload's policy always matches the real configured policy")

        # -- notify_crl_change is callable and doesn't error even with no
        # real connected consumers in this test environment --
        status, content = self.rest.diag_eval(
            "atom_to_list(menelaus_cbauth:notify_crl_change())."
        )
        self.assertTrue(status, f"notify_crl_change failed: {content}")
        text = content.decode() if isinstance(content, bytes) else content
        self.assertIn("ok", text)

        # -- Per-service cbauth CRL cache metrics exist with the right
        # shape. Actually driving their hit/miss counters needs real
        # downstream Go-service CRL-check activity (e.g. XDCR or projector
        # validating a cert), which ns_server-side test code cannot
        # trigger -- structural presence is as far as this can go. --
        all_metrics = self.crl_utils.get_all_metrics_text(self.cluster.master)
        for metric in (
            "cm_cbauth_crl_cache_current_items", "cm_cbauth_crl_cache_max_items",
            "cm_cbauth_crl_cache_hit_total", "cm_cbauth_crl_cache_miss_total",
        ):
            self.assertIn(metric, all_metrics, f"Expected {metric} to be exposed")
        self.log.info(
            "Per-service cbauth CRL cache metrics exist with the right "
            "shape (hit/miss counters need real downstream service "
            "activity to actually increment, outside ns_server's control)"
        )

    def test_crl_cert_chain_usage_encoding(self):
        """CRL checks across chain depth (root-direct, intermediate-issued),
        a fully untrusted chain rejected at chain validation before
        revocation is even considered, EKU-agnostic checking (server-auth
        and unsupported EKUs behave like any other cert), PEM vs
        base64-DER encoding, a multi-cert PEM chain evaluated as separate
        results, malformed cert input, and AKI/SKI disambiguation between
        two trusted CAs sharing the same subject name.

        Note: a multi-level chain where revoking the intermediate cert
        itself propagates to the leaf (checkIntermediateCerts) is already
        covered by test_crl_settings_scope_independence_and_ingestion;
        every leaf cert generated throughout this suite already carries
        the CLIENT_AUTH EKU used for real mTLS -- neither is re-tested
        here.
        """
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )

        # A cert issued directly by a (root) CA is revoked via that CA's
        # own CRL -- the baseline every other test in this suite already
        # relies on, asserted explicitly here for completeness.
        root_leaf_cert, root_leaf_key, root_leaf_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "chainRootDirect"
        )
        root_leaf_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(root_leaf_cert))
        root_leaf_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(root_leaf_key))
        filename = "cert_chain_root_direct.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [root_leaf_serial], filename, crl_number=1,
        )
        self.assertTrue(status, f"Root-direct revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(root_leaf_cert_path, root_leaf_key_path),
            "A cert issued directly by a root CA should be rejected via "
            "that CA's own CRL",
        )
        self.log.info("Root-direct cert correctly revoked via the root's own CRL")

        # A cert issued by an intermediate CA is revoked via a CRL issued
        # by that intermediate -- CRL-issuer trust doesn't chain through
        # the hierarchy, so the intermediate must be separately, explicitly
        # trusted even though its own cert chains to an already-trusted
        # root.
        intermediate_cert, intermediate_key, _ = self.crl_utils.generate_intermediate_ca(
            self.ca_cert, self.ca_key, "ChainIntermediateCA"
        )
        self._trust_ca_on_cluster(intermediate_cert)
        intermediate_leaf_cert, intermediate_leaf_key, intermediate_leaf_serial = (
            self.crl_utils.generate_leaf_cert(
                intermediate_cert, intermediate_key, "chainIntermediateLeaf"
            )
        )
        # Client presents the full chain (leaf then its issuing
        # intermediate), not just the leaf alone.
        chain_bundle = (
            self.crl_utils.cert_to_pem(intermediate_leaf_cert)
            + self.crl_utils.cert_to_pem(intermediate_cert)
        )
        chain_leaf_cert_path = self._write_temp_pem(chain_bundle)
        chain_leaf_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(intermediate_leaf_key)
        )
        filename = "cert_chain_intermediate_issued.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, intermediate_cert, intermediate_key, [intermediate_leaf_serial],
            filename, crl_number=1,
        )
        self.assertTrue(status, f"Intermediate-issued revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(chain_leaf_cert_path, chain_leaf_key_path),
            "A cert issued by an intermediate CA should be rejected via a "
            "CRL issued by that intermediate",
        )
        self.log.info(
            "Intermediate-issued cert correctly revoked via the "
            "intermediate's own CRL"
        )

        # A chain rooted in a completely untrusted CA is rejected at chain
        # validation -- before revocation is even considered, and
        # distinguishably so (a different TLS alert than a revocation).
        untrusted_ca_cert, untrusted_ca_key = self.crl_utils.generate_ca("ChainUntrustedCA")
        untrusted_leaf_cert, untrusted_leaf_key, _ = self.crl_utils.generate_leaf_cert(
            untrusted_ca_cert, untrusted_ca_key, "chainUntrustedLeaf"
        )
        untrusted_leaf_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(untrusted_leaf_cert)
        )
        untrusted_leaf_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(untrusted_leaf_key)
        )
        status, content = self.crl_utils.upload_file(
            self.rest, "cert_chain_untrusted.pem",
            self.crl_utils.build_crl(untrusted_ca_cert, untrusted_ca_key, crl_number=1),
        )
        self.assertFalse(status, f"CRL from an untrusted CA should be rejected, got: {content}")
        try:
            self.crl_utils.perform_mtls_handshake(
                self.cluster.master.ip, self.MGMT_PORT,
                untrusted_leaf_cert_path, untrusted_leaf_key_path,
            )
            self.fail("Handshake with an untrusted-CA cert should be rejected")
        except requests.exceptions.SSLError as exc:
            self.assertIn(
                "unknown ca", str(exc).lower(),
                f"Expected an unknown-CA chain-validation alert, distinct "
                f"from a revocation rejection, got: {exc}",
            )
        self.log.info(
            "Untrusted-CA chain rejected at chain validation, distinctly "
            "from a revocation rejection"
        )

        # CRL checks apply to server-auth-EKU certs too, via the admin
        # diagnostic endpoint (EKU-agnostic by design).
        server_eku_cert, _, server_eku_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "chainServerEku",
            extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH],
        )
        filename = "cert_chain_server_eku.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [server_eku_serial], filename, crl_number=1,
        )
        self.assertTrue(status, f"Server-EKU revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(server_eku_cert).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(content["results"][0]["status"], "revoked")
        self.log.info("Server-auth-EKU cert correctly checked via diagnostics/validate")

        # A cert with an EKU the CRL check doesn't specifically recognize
        # (neither client- nor server-auth) is still checked identically
        # -- there is no distinct "unsupported EKU" status; the check is
        # EKU-agnostic by design.
        odd_eku_cert, _, odd_eku_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "chainOddEku",
            extended_key_usage=[ExtendedKeyUsageOID.EMAIL_PROTECTION],
        )
        filename = "cert_chain_odd_eku.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [odd_eku_serial], filename, crl_number=1,
        )
        self.assertTrue(status, f"Odd-EKU revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require",
            certs=[self.crl_utils.cert_to_pem(odd_eku_cert).decode()],
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(
            content["results"][0]["status"], "revoked",
            "An unsupported EKU should not change or suppress the "
            "revocation status",
        )
        self.log.info("Cert with an unsupported EKU checked identically to any other cert")

        # PEM and base64-DER encodings of the same cert are accepted and
        # evaluated identically.
        pem_form = self.crl_utils.cert_to_pem(server_eku_cert).decode()
        der_b64_form = self.crl_utils.cert_to_der_b64(server_eku_cert)
        status, content_pem = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[pem_form]
        )
        self.assertTrue(status, f"diagnostics/validate (PEM) failed: {content_pem}")
        status, content_der = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[der_b64_form]
        )
        self.assertTrue(status, f"diagnostics/validate (base64-DER) failed: {content_der}")
        self.assertEqual(
            content_pem["results"], content_der["results"],
            "PEM and base64-DER of the same cert should evaluate identically",
        )
        self.log.info("PEM and base64-DER encodings evaluate identically")

        # A multi-block PEM chain (leaf + its issuing intermediate
        # concatenated) supplied as one certs[] entry is parsed and
        # evaluated as two separate results.
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[chain_bundle.decode()]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(
            len(content["results"]), 2,
            f"A concatenated leaf+intermediate PEM should evaluate as 2 "
            f"separate results, got: {content['results']}",
        )
        self.log.info("Multi-block PEM chain parsed and evaluated as separate results")

        # Malformed certificate input is rejected with a clear error --
        # two distinct shapes depending on whether the string is even
        # valid base64. Well-formed-but-not-a-real-certificate input (both
        # arbitrary garbage bytes and a genuinely truncated real
        # certificate's DER) falls through to the same per-cert "failed"
        # path; only a string that isn't valid base64 at all trips the
        # request-level check.
        garbage_b64 = base64.b64encode(b"not a real certificate, just bytes").decode()
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[garbage_b64]
        )
        self.assertTrue(
            status, f"Garbage-but-valid-base64 input should still get a 200: {content}"
        )
        self.assertEqual(content["results"][0]["status"], "failed")

        # A genuinely truncated real certificate -- distinct from the
        # arbitrary-garbage-bytes case above, since this one has a valid
        # ASN.1 DER prefix that then abruptly ends mid-structure, rather
        # than never looking like a certificate at all.
        truncated_der = self.crl_utils.cert_to_der(server_eku_cert)[:-20]
        truncated_b64 = base64.b64encode(truncated_der).decode()
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[truncated_b64]
        )
        self.assertTrue(
            status, f"Truncated-but-valid-base64 input should still get a 200: {content}"
        )
        self.assertEqual(
            content["results"][0]["status"], "failed",
            f"A truncated real certificate should fail the same way as any "
            f"other well-formed-but-undecodable input: {content}",
        )

        not_base64_at_all = "!!!not-base64-at-all###"
        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[not_base64_at_all]
        )
        self.assertFalse(
            status, f"A string that isn't valid base64 at all should be rejected, got: {content}"
        )
        self.log.info(
            "Malformed cert input (garbage bytes, truncated real cert, "
            "non-base64) rejected with the correct distinct error shapes"
        )

        # AKI/SKI disambiguates between two trusted CAs that share the
        # same subject name -- the right CA's CRL applies only to its own
        # certs, not the name-colliding one.
        colliding_cn = "ChainCollidingCA"
        ca_a_cert, ca_a_key = self.crl_utils.generate_ca(colliding_cn)
        ca_b_cert, ca_b_key = self.crl_utils.generate_ca(colliding_cn)
        self._trust_ca_on_cluster(ca_a_cert)
        self._trust_ca_on_cluster(ca_b_cert)
        leaf_a_cert, leaf_a_key, leaf_a_serial = self.crl_utils.generate_leaf_cert(
            ca_a_cert, ca_a_key, "chainCollidingLeafA"
        )
        leaf_a_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf_a_cert))
        leaf_a_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf_a_key))
        leaf_b_cert, leaf_b_key, _ = self.crl_utils.generate_leaf_cert(
            ca_b_cert, ca_b_key, "chainCollidingLeafB"
        )
        leaf_b_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf_b_cert))
        leaf_b_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf_b_key))

        filename = "cert_chain_colliding_ca.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename,
            self.crl_utils.build_crl(
                ca_a_cert, ca_a_key, revoked_serials=[leaf_a_serial], crl_number=1,
                add_authority_key_id=True,
            ),
        )
        self.assertTrue(status, f"Colliding-CA CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(leaf_a_cert_path, leaf_a_key_path),
            "leafA (revoked under CA-A) should be rejected",
        )
        self.assertTrue(
            self._handshake_ok(leaf_b_cert_path, leaf_b_key_path),
            "leafB (issued by a different CA that merely shares CA-A's "
            "subject name, not itself revoked) should connect -- AKI/SKI "
            "must disambiguate rather than misapplying CA-A's CRL",
        )
        self.log.info(
            "AKI/SKI correctly disambiguates two trusted CAs sharing a "
            "subject name"
        )

        # -- Only directoryName GeneralNames are honored in a cert's own
        # CRL Distribution Points (cb_crl.erl:771-798) -- a URI-only CDP
        # (which resolves to nothing, since Couchbase never fetches CRLs
        # from it) must not cause the cert to be skipped: the synthetic
        # issuer/issuerAltName DP is consulted independently and always
        # applies, regardless of what the cert's own CDP extension says. --
        uri_cdp_cert, uri_cdp_key, uri_cdp_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "chainUriCdpLeaf",
            crl_distribution_url="http://example.invalid/never-fetched.crl",
        )
        uri_cdp_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(uri_cdp_cert))
        uri_cdp_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(uri_cdp_key))
        filename = "cert_chain_uri_cdp.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [uri_cdp_serial], filename, crl_number=2,
        )
        self.assertTrue(status, f"URI-CDP revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(uri_cdp_cert_path, uri_cdp_key_path),
            "A cert with a URI-only (non-directoryName) CDP must still be "
            "correctly revoked, via the synthetic issuer DP, not skipped "
            "because its own CDP extension points nowhere useful",
        )
        self.log.info(
            "A cert with a URI-only CDP is still correctly checked via "
            "the synthetic issuer DP, not skipped"
        )

    def test_crl_bypass_hardening(self):
        """A revoked cert's cached TLS 1.2 session cannot be resumed to
        skip re-checking; revoked-serial matching is robust to DER
        leading-zero-padding; every CRL revocation-reason code rejects
        equally; a CRL with an unrecognized critical extension is rejected
        on upload, not silently applied; concurrent conflicting CRL
        updates never leave a transient weaker-enforcement window;
        clientAuth and nodeToNode enforce from their own policy setting
        only, never leaking into each other; and revoking a certificate
        does not touch a same-named password credential.

        Note: that the admin diagnostics endpoint itself requires
        authorization is already covered by
        test_crl_rbac_permission_boundaries; a fault-injected internal
        exception failing closed, and a rolled-back system clock, aren't
        exercised here -- neither has safe tooling available in this
        environment (matches the reasoning already applied to the
        equivalent manual checks).
        """
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )

        # A cached TLS 1.2 session for a certificate that is later revoked
        # cannot be resumed to skip re-checking -- resumption itself must
        # be rejected (a full re-check that then rejects the cert).
        resume_cert, resume_key, resume_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassResumption"
        )
        resume_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(resume_cert))
        resume_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(resume_key))
        baseline_filename = "bypass_resumption_baseline.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, baseline_filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=1),
        )
        self.assertTrue(status, f"Baseline CRL upload failed: {content}")
        self._track_uploaded_file(baseline_filename)
        self.crl_utils.reload_crl(self.rest)

        reused, session, resp = self.crl_utils.tls_handshake(
            self.cluster.master.ip, self.MGMT_PORT, resume_cert_path, resume_key_path,
            tls_version="1.2",
        )
        self.assertFalse(reused, "The first handshake should be full, not resumed")
        self.assertIsNotNone(resp, "Expected a real HTTP response over the full handshake")

        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [resume_serial], baseline_filename,
            crl_number=2,
        )
        self.assertTrue(status, f"Revoke upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)

        try:
            reused2, _, resp2 = self.crl_utils.tls_handshake(
                self.cluster.master.ip, self.MGMT_PORT, resume_cert_path, resume_key_path,
                tls_version="1.2", session=session,
            )
            self.fail(
                f"Resuming a session for a now-revoked cert should be "
                f"rejected, got reused={reused2}, response={resp2}"
            )
        except ssl.SSLError as exc:
            self.assertIn(
                "revoked", str(exc).lower(),
                f"Expected a certificate-revoked alert on the resumption "
                f"attempt, got: {exc}",
            )
        self.log.info("TLS 1.2 session resumption of a revoked cert is correctly rejected")

        # -- TLS 1.3 comparison: session tickets are disabled outright, so
        # there is no resumption mechanism to bypass in the first place --
        # unlike 1.2's reuse_session re-check hook, this is closed by
        # removing the bypass surface entirely.
        tls13_cn = "bypassResumptionTls13"
        tls13_cert, tls13_key, tls13_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, tls13_cn
        )
        tls13_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(tls13_cert))
        tls13_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(tls13_key))
        reused13, session13, resp13 = self.crl_utils.tls_handshake(
            self.cluster.master.ip, self.MGMT_PORT, tls13_cert_path, tls13_key_path,
            tls_version="1.3",
        )
        self.assertFalse(reused13, "The first TLS 1.3 handshake should be full, not resumed")
        self.assertIsNotNone(resp13, "Expected a real HTTP response over the full handshake")

        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [tls13_serial], baseline_filename,
            crl_number=3,
        )
        self.assertTrue(status, f"TLS 1.3 revoke upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)

        # Unlike TLS 1.2, a TLS 1.3 rejection doesn't raise from wrap_socket --
        # it surfaces as no HTTP response at all. Both count as rejected here.
        try:
            reused13b, _, resp13b = self.crl_utils.tls_handshake(
                self.cluster.master.ip, self.MGMT_PORT, tls13_cert_path, tls13_key_path,
                tls_version="1.3", session=session13,
            )
            self.assertFalse(
                reused13b,
                "TLS 1.3 resumption of a now-revoked cert must not be reused",
            )
            self.assertIsNone(
                resp13b,
                f"TLS 1.3 resumption of a now-revoked cert should never reach "
                f"an HTTP response, got: {resp13b}",
            )
        except ssl.SSLError as exc:
            self.assertIn(
                "revoked", str(exc).lower(),
                f"Expected a certificate-revoked alert on the TLS 1.3 "
                f"resumption attempt, got: {exc}",
            )
        self.log.info("TLS 1.3 session resumption of a revoked cert is correctly rejected too")

        # -- checkIntermediateCerts=true disables session resumption
        # entirely, even for a still-valid cert: only the leaf is available
        # in a cached session (OTP doesn't keep the chain), so resumption is
        # refused outright rather than approved on incomplete evidence. The
        # refused resumption falls back to a full handshake, which still
        # succeeds since the cert is genuinely valid. --
        self.crl_utils.set_settings(self.rest, checkIntermediateCerts=True)
        try:
            cic_cn = "bypassCheckIntermediateCerts"
            cic_cert, cic_key, _ = self.crl_utils.generate_leaf_cert(
                self.ca_cert, self.ca_key, cic_cn
            )
            cic_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(cic_cert))
            cic_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(cic_key))
            reused_cic, session_cic, resp_cic = self.crl_utils.tls_handshake(
                self.cluster.master.ip, self.MGMT_PORT, cic_cert_path, cic_key_path,
                tls_version="1.2",
            )
            self.assertFalse(reused_cic, "The first handshake should be full")
            self.assertIsNotNone(resp_cic, "Expected a real HTTP response")

            reused_cic2, _, resp_cic2 = self.crl_utils.tls_handshake(
                self.cluster.master.ip, self.MGMT_PORT, cic_cert_path, cic_key_path,
                tls_version="1.2", session=session_cic,
            )
            self.assertFalse(
                reused_cic2,
                "checkIntermediateCerts=true should refuse resumption even "
                "for a still-valid cert -- the cached session's leaf-only "
                "evidence is incomplete",
            )
            self.assertIsNotNone(
                resp_cic2,
                "The refused resumption should fall back to a full "
                "handshake, which succeeds since the cert is still valid",
            )
            self.log.info(
                "checkIntermediateCerts=true refuses resumption outright, "
                "even for a valid cert, but the fallback full handshake succeeds"
            )
        finally:
            self.crl_utils.set_settings(self.rest, checkIntermediateCerts=False)

        # Revoked-serial matching is robust to DER INTEGER leading-zero-
        # padding encoding variance -- a serial whose top byte has the
        # high bit set requires a leading 0x00 padding byte in its
        # canonical DER encoding.
        # Clears the resumption baseline first: "freshest CRL wins" is
        # scoped per issuer, ordered by thisUpdate at one-second
        # resolution, so an older same-CA CRL built in the same second
        # (that doesn't revoke this serial) can tie and be consulted
        # first, letting the revoked cert through.
        self._cleanup_created_files()
        padded_serial = 0x80112233445566778899
        padded_cert, padded_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassPaddedSerial", serial=padded_serial
        )
        padded_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(padded_cert))
        padded_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(padded_key))
        filename = "bypass_padded_serial.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [padded_serial], filename, crl_number=1,
        )
        self.assertTrue(status, f"Padded-serial revoking CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(padded_cert_path, padded_key_path),
            "A serial requiring DER leading-zero padding should still "
            "match and be rejected",
        )
        self.log.info("Revoked-serial matching is robust to DER leading-zero padding")

        # Every CRL revocation-reason code rejects equally -- none is
        # silently exempted. Clears the padded-serial CRL first, for the
        # same same-second thisUpdate tie as above.
        self._cleanup_created_files()
        reason_certs = []
        reason_serials = {}
        for reason, cn in [
            (x509.ReasonFlags.key_compromise, "bypassReasonKeyCompromise"),
            (x509.ReasonFlags.cessation_of_operation, "bypassReasonCessation"),
            (x509.ReasonFlags.certificate_hold, "bypassReasonHold"),
            (x509.ReasonFlags.affiliation_changed, "bypassReasonAffiliation"),
        ]:
            cert, key, serial = self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, cn)
            cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(cert))
            key_path = self._write_temp_pem(self.crl_utils.key_to_pem(key))
            reason_certs.append((reason, cn, cert_path, key_path))
            reason_serials[serial] = reason
        filename = "bypass_reason_codes.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename,
            self.crl_utils.build_crl(
                self.ca_cert, self.ca_key,
                revoked_serials=list(reason_serials.keys()),
                revocation_reasons=reason_serials, crl_number=1,
            ),
        )
        self.assertTrue(status, f"Reason-code CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        for reason, cn, cert_path, key_path in reason_certs:
            deadline = time.monotonic() + 10
            rejected = False
            while time.monotonic() < deadline:
                if not self._handshake_ok(cert_path, key_path):
                    rejected = True
                    break
                time.sleep(0.5)
            self.assertTrue(
                rejected,
                f"Cert revoked under reason code {reason} ({cn}) should be "
                f"rejected regardless of which reason",
            )
        self.log.info("Every revocation-reason code rejects the cert equally")

        # -- onlySomeReasons reason-partitioned CRLs (RFC 5280 6.3.3): two
        # CRLs from the same CA, each scoped to a complementary half of the
        # reason codes and revoking nothing, jointly cover the full reason
        # space -- the cert is "good" under Require even though neither
        # CRL alone would be complete. When one half then expires, coverage
        # becomes incomplete and the cert falls to "undetermined" -- a
        # distinct {bad_crls, []} path from the missing-CRL {bad_crls,
        # no_relevant_crls} one, with its own details text.
        #
        # A dedicated CA is required here, not self.ca_cert: by this point
        # in the test several other full-coverage CRLs are already loaded
        # under "CN=TestCA1", and a cert would match one of those by issuer
        # name instead of the two partitioned CRLs below, resolving without
        # ever exercising the reasons-coverage logic under test.
        partition_ca_cert, partition_ca_key = self.crl_utils.generate_ca("TestReasonsCA")
        self._trust_ca_on_cluster(partition_ca_cert)
        partition_cert, _, _ = self.crl_utils.generate_leaf_cert(
            partition_ca_cert, partition_ca_key, "bypassReasonPartitioned"
        )
        partition_pem = self.crl_utils.cert_to_pem(partition_cert).decode()
        half_a = [
            x509.ReasonFlags.key_compromise, x509.ReasonFlags.ca_compromise,
            x509.ReasonFlags.affiliation_changed, x509.ReasonFlags.superseded,
        ]
        half_b = [
            x509.ReasonFlags.cessation_of_operation, x509.ReasonFlags.certificate_hold,
            x509.ReasonFlags.privilege_withdrawn, x509.ReasonFlags.aa_compromise,
        ]
        filename_a = "bypass_reason_partition_a.pem"
        filename_b = "bypass_reason_partition_b.pem"
        this_update = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=2)
        status, content = self.crl_utils.upload_file(
            self.rest, filename_a,
            self.crl_utils.build_crl(
                partition_ca_cert, partition_ca_key, crl_number=1, only_some_reasons=half_a,
                this_update=this_update,
            ),
        )
        self.assertTrue(status, f"Reason-partition CRL A upload failed: {content}")
        self._track_uploaded_file(filename_a)
        status, content = self.crl_utils.upload_file(
            self.rest, filename_b,
            self.crl_utils.build_crl(
                partition_ca_cert, partition_ca_key, crl_number=1, only_some_reasons=half_b,
                this_update=this_update,
            ),
        )
        self.assertTrue(status, f"Reason-partition CRL B upload failed: {content}")
        self._track_uploaded_file(filename_b)
        self.crl_utils.reload_crl(self.rest)

        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[partition_pem]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(
            content["results"][0]["status"], "good",
            "Two CRLs with complementary onlySomeReasons masks should "
            "jointly cover the full reason space",
        )
        self.log.info(
            "Complementary onlySomeReasons CRLs jointly establish a "
            "'good' status even though neither alone is complete"
        )

        # Expire half A -- coverage is now incomplete (half B alone can't
        # speak for the reasons half A used to cover). An already-expired
        # CRL is rejected at upload time by default, so this briefly
        # enables allow_expired_crls to push one straight in (matching
        # ns_server's own reason_partitioned_crl_test), rather than waiting
        # out real wall-clock time. this_update must be strictly later than
        # the first upload's, or the replacement isn't treated as newer.
        status, _ = self.crl_utils.set_allow_expired_crls(self.rest, True)
        self.assertTrue(status, "Failed to enable allow_expired_crls")
        try:
            expired_this_update = this_update + datetime.timedelta(seconds=1)
            status, content = self.crl_utils.upload_file(
                self.rest, filename_a,
                self.crl_utils.build_crl(
                    partition_ca_cert, partition_ca_key, crl_number=2, only_some_reasons=half_a,
                    this_update=expired_this_update,
                    next_update=expired_this_update + datetime.timedelta(seconds=1),
                ),
            )
            self.assertTrue(status, f"Expired reason-partition CRL A upload failed: {content}")
        finally:
            self.crl_utils.set_allow_expired_crls(self.rest, False)
        self.crl_utils.reload_crl(self.rest)

        status, content = self.crl_utils.diagnostics_status(self.rest)
        self.assertTrue(status, f"diagnostics/status failed: {content}")
        node_key = f"{self.cluster.master.ip}:8091"
        entry_a = self.crl_utils.find_diagnostics_file_entry(content, node_key, filename_a)
        entry_b = self.crl_utils.find_diagnostics_file_entry(content, node_key, filename_b)
        self.assertEqual(entry_a.get("cacheStatus"), "expired")
        self.assertEqual(entry_b.get("cacheStatus"), "active")

        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Require", certs=[partition_pem]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        result = content["results"][0]
        self.assertEqual(
            result["status"], "undetermined",
            "Incomplete onlySomeReasons coverage (one half expired) should "
            "make the cert's status undetermined, not fall through to good",
        )
        details = result.get("details", "")
        for expected in (
            "no CRL established this certificate's status",
            "expired CRLs", "CRLs considered", "TestReasonsCA",
        ):
            self.assertIn(
                expected, details,
                f"Expected {expected!r} in the incomplete-coverage details, got: {details}",
            )
        self.log.info(
            f"Incomplete onlySomeReasons coverage correctly reports "
            f"'undetermined' with distinguishing details: {details}"
        )

        status, content = self.crl_utils.diagnostics_validate(
            self.rest, policy="Permissive", certs=[partition_pem]
        )
        self.assertTrue(status, f"diagnostics/validate failed: {content}")
        self.assertEqual(
            content["results"][0]["status"], "good",
            "Permissive should fail open on incomplete onlySomeReasons coverage",
        )
        self.log.info("Permissive fails open on incomplete onlySomeReasons coverage")

        # A CRL with an unrecognized critical extension is rejected on
        # upload -- RFC 5280 says an application that can't process a
        # critical extension must not use the CRL at all, not silently
        # ignore just that extension.
        now = datetime.datetime.now(datetime.timezone.utc)
        unrecognized_oid = x509.ObjectIdentifier("1.2.3.4.5.6.7.8.9.99")
        bad_crl = (
            x509.CertificateRevocationListBuilder()
            .issuer_name(self.ca_cert.subject)
            .last_update(now - datetime.timedelta(days=1))
            .next_update(now + datetime.timedelta(days=30))
            .add_extension(
                x509.UnrecognizedExtension(unrecognized_oid, b"\x04\x04\xDE\xAD\xBE\xEF"),
                critical=True,
            )
            .sign(self.ca_key, hashes.SHA256())
            .public_bytes(serialization.Encoding.PEM)
        )
        status, content = self.crl_utils.upload_file(
            self.rest, "bypass_critical_extension.pem", bad_crl
        )
        self.assertFalse(
            status, f"A CRL with an unrecognized critical extension should be rejected, got: {content}"
        )
        self.assertIn(
            "critical extension", str(content.get("error", "")).lower(),
            f"Rejection should specifically name the unrecognized critical "
            f"extension, not fail for some unrelated reason, got: {content}",
        )
        self.log.info("CRL with an unrecognized critical extension rejected on upload")

        # Certificate half of the same RFC 5280 rule. Enforced by OTP's own
        # path validation during the handshake (cb_crl.erl's verify_fun
        # returns `unknown` for extension events), so this is a handshake
        # rejection, not an upload rejection like the CRL half above.
        bad_ext_cert, bad_ext_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassCriticalExtCert",
            extra_extension=(
                x509.UnrecognizedExtension(unrecognized_oid, b"\x04\x04\xDE\xAD\xBE\xEF"),
                True,
            ),
        )
        self.assertFalse(
            self._handshake_ok(
                self._write_temp_pem(self.crl_utils.cert_to_pem(bad_ext_cert)),
                self._write_temp_pem(self.crl_utils.key_to_pem(bad_ext_key)),
            ),
            "A client cert with an unrecognized critical extension should be "
            "rejected at the TLS handshake",
        )
        self.log.info("Client cert with an unrecognized critical extension rejected")

        # Concurrent conflicting CRL updates never leave a transient
        # window of weaker enforcement -- a revoked cert stays rejected
        # throughout a delete/re-upload/reload race against its own file.
        # Clears every other file uploaded so far first: "freshest CRL
        # wins" is scoped per issuer, not per filename, so a leftover file
        # from an earlier check above (same CA, doesn't revoke this cert)
        # could otherwise become briefly authoritative during the DELETE
        # gap below and mask a real regression, or -- as caught live --
        # produce a false failure that has nothing to do with the race
        # itself.
        self._cleanup_created_files()
        race_cert, race_key, race_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassRace"
        )
        race_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(race_cert))
        race_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(race_key))
        race_filename = "bypass_race.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [race_serial], race_filename, crl_number=1,
        )
        self.assertTrue(status, f"Race-fixture CRL upload failed: {content}")
        self._track_uploaded_file(race_filename)
        self.crl_utils.reload_crl(self.rest)

        stop_probing = threading.Event()
        probe_results = []

        def prober():
            while not stop_probing.is_set():
                probe_results.append(self._handshake_ok(race_cert_path, race_key_path))
                time.sleep(0.3)

        prober_thread = threading.Thread(target=prober)
        prober_thread.start()
        try:
            for i in range(5):
                self.crl_utils.delete_file(self.rest, race_filename)
                self.crl_utils.revoke_and_upload(
                    self.rest, self.ca_cert, self.ca_key, [race_serial], race_filename,
                    crl_number=2 + i,
                )
                self.crl_utils.reload_crl(self.rest)
        finally:
            stop_probing.set()
            prober_thread.join()
        self.assertGreater(len(probe_results), 0, "The prober thread never got a sample")
        self.assertTrue(
            all(result is False for result in probe_results),
            f"The revoked cert must never connect during a concurrent "
            f"delete/re-upload/reload race, got: {probe_results}",
        )
        self.log.info(
            f"Revoked cert stayed rejected across all {len(probe_results)} "
            f"probes during a concurrent CRL update race"
        )

        # The two genuine write/write races, distinct from the serialized
        # churn above: both writers are released together, so a torn or
        # half-applied state would actually be observable.
        self._cleanup_created_files()
        race_a_cert, race_a_key, race_a_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassRaceA"
        )
        race_b_cert, race_b_key, race_b_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassRaceB"
        )
        a_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(race_a_cert))
        a_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(race_a_key))
        b_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(race_b_cert))
        b_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(race_b_key))

        # Race 1 -- two uploads of the SAME filename with different
        # content. Exactly one must win outright: a torn file wouldn't
        # parse, so neither serial would be revoked and (under Require)
        # both certs would be rejected for a missing applicable CRL.
        same_name = "bypass_race_same_name.pem"
        pem_a = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[race_a_serial], crl_number=10
        )
        pem_b = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[race_b_serial], crl_number=11
        )
        race_errors = []

        def _upload_at(barrier, pem, label):
            try:
                barrier.wait(timeout=30)
                self.crl_utils.upload_file(self.rest, same_name, pem)
            except Exception as exc:
                race_errors.append((label, exc))

        gate = threading.Barrier(2)
        writers = [
            threading.Thread(target=_upload_at, args=(gate, pem_a, "upload-A")),
            threading.Thread(target=_upload_at, args=(gate, pem_b, "upload-B")),
        ]
        for t in writers:
            t.start()
        for t in writers:
            t.join()
        self.assertFalse(race_errors, f"Concurrent same-filename uploads raised: {race_errors}")
        self._track_uploaded_file(same_name)
        self.crl_utils.reload_crl(self.rest)

        a_connects = self._handshake_ok(a_cert_path, a_key_path)
        b_connects = self._handshake_ok(b_cert_path, b_key_path)
        self.assertNotEqual(
            a_connects, b_connects,
            f"Exactly one of two racing same-filename uploads must win "
            f"outright -- got A connects={a_connects}, B connects={b_connects}, "
            f"meaning the stored CRL is neither payload intact",
        )
        self.log.info(
            f"Racing same-filename uploads resolved to one winner "
            f"(A revoked={not a_connects}, B revoked={not b_connects})"
        )

        # Race 2 -- an upload and a reload in flight together from separate
        # sessions. Neither may error, and the upload's revocation must end
        # up actually applied rather than half-committed.
        race_c_cert, race_c_key, race_c_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassRaceC"
        )
        c_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(race_c_cert))
        c_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(race_c_key))
        pem_c = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[race_c_serial], crl_number=12
        )
        race_errors = []

        def _reload_at(barrier):
            try:
                barrier.wait(timeout=30)
                self.crl_utils.reload_crl(self.rest)
            except Exception as exc:
                race_errors.append(("reload", exc))

        gate = threading.Barrier(2)
        mixed = [
            threading.Thread(target=_upload_at, args=(gate, pem_c, "upload-C")),
            threading.Thread(target=_reload_at, args=(gate,)),
        ]
        for t in mixed:
            t.start()
        for t in mixed:
            t.join()
        self.assertFalse(race_errors, f"Concurrent upload+reload raised: {race_errors}")
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(c_cert_path, c_key_path),
            "After a concurrent upload+reload, the uploaded CRL's revocation "
            "must be in effect, not left half-applied",
        )
        status, content = self.crl_utils.diagnostics_status(self.rest)
        self.assertTrue(status, f"diagnostics/status broken after the race: {content}")
        self.log.info("Concurrent upload+reload converged with no error or half-applied state")

        # Restore what these races consumed: they cleared the uploaded
        # files and left the shared CA's CRL revoking only their own
        # serials, but the scope-independence check below needs the
        # original race_cert to still be revoked.
        self.crl_utils.delete_file(self.rest, same_name)
        if same_name in self._created_files:
            self._created_files.remove(same_name)
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [race_serial], race_filename, crl_number=20,
        )
        self.assertTrue(status, f"Race-fixture restore failed: {content}")
        self._track_uploaded_file(race_filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(race_cert_path, race_key_path),
            "Race fixture restore should leave the original race cert revoked",
        )

        # clientAuth and nodeToNode each enforce from their own policy
        # setting only -- flipping the other scope to the opposite
        # extreme must not change this scope's own enforcement outcome.
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Disabled", "nodeToNode": "Require"},
        )
        self.assertTrue(
            self._handshake_ok(race_cert_path, race_key_path),
            "clientAuth=Disabled should let a revoked cert connect, "
            "regardless of nodeToNode=Require",
        )
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertFalse(
            self._handshake_ok(race_cert_path, race_key_path),
            "clientAuth=Require should reject the same revoked cert once "
            "flipped, regardless of nodeToNode's value",
        )
        self.log.info(
            "clientAuth and nodeToNode enforce independently -- neither "
            "scope's policy leaks into the other's outcome"
        )

        # -- Scope follows the leaf certificate, not the listener: a client
        # cert carrying the internal-client SAN (rfc822Name
        # <name>@internal.couchbase.com) is governed by nodeToNode even
        # when checked against a clientAuth-scoped listener. Proven the
        # same way as the cross-scope-leak check above, but with the
        # opposite outcome for the SAME two policy combos, since this
        # leaf's real scope is the other one. --
        internal_cert, internal_key, internal_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "bypassInternalIdentity",
            email_names=["bypassInternalIdentity@internal.couchbase.com"],
        )
        internal_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(internal_cert))
        internal_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(internal_key))
        internal_filename = "bypass_internal_identity.pem"
        # Clear the race-fixture CRL first: same CA, and likely the same
        # thisUpdate second, so it could be consulted instead of this one
        # and report the internal cert as not revoked.
        self._cleanup_created_files()
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [internal_serial], internal_filename,
            crl_number=1,
        )
        self.assertTrue(status, f"Internal-identity revoking CRL upload failed: {content}")
        self._track_uploaded_file(internal_filename)
        self.crl_utils.reload_crl(self.rest)

        # Policy is still clientAuth=Require, nodeToNode=Disabled from
        # above -- a normal external cert would be rejected here (proven
        # for race_cert_path just above), but this leaf's real scope is
        # nodeToNode, which is Disabled, so it must connect.
        self.assertTrue(
            self._handshake_ok(internal_cert_path, internal_key_path),
            "An @internal-identity cert is governed by nodeToNode, not "
            "clientAuth -- must connect under clientAuth=Require when "
            "nodeToNode=Disabled, opposite of an external cert",
        )
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Disabled", "nodeToNode": "Require"},
        )
        self.assertFalse(
            self._handshake_ok(internal_cert_path, internal_key_path),
            "The same @internal-identity cert must now be rejected under "
            "nodeToNode=Require, opposite of an external cert under "
            "clientAuth=Disabled",
        )
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.log.info(
            "An @internal-identity client cert is governed by nodeToNode's "
            "policy even when checked at a clientAuth-scoped listener -- "
            "scope follows the leaf, not which listener presented it"
        )

        # Revoking a certificate does not touch a same-named password
        # credential -- CRL revocation only ever governs cert-based
        # authentication, not a separate password credential for the
        # same logical identity. This is also the answer to "can a
        # non-TLS/plaintext listener be used to bypass cert revocation":
        # confirmed from source (menelaus_auth:extract_auth/1,
        # menelaus_auth.erl:262-287) that client-cert identity is derived
        # exclusively from the TLS socket's own peer certificate
        # (get_user_name_from_client_cert(Sock)) -- a plain-HTTP
        # connection has no TLS layer and thus no peer cert to extract,
        # so auth falls straight through to Basic/SCRAM/Bearer. There is
        # no code path by which a cert-derived credential could ever be
        # presented over a non-TLS listener, so there is no alternate
        # cert-path to probe: the plain-HTTP port was simply never
        # gated by CRL/cert-auth in the first place, by construction, not
        # merely by observed behavior.
        username, password = self._create_rbac_test_user("bypassRace", "views_admin[*]")
        resp = requests.get(
            f"http://{self.cluster.master.ip}:8091/whoami",
            auth=(username, password), timeout=30,
        )
        self.assertEqual(
            resp.status_code, 200,
            f"Password login for an identity whose same-named cert is "
            f"revoked should still succeed, got {resp.status_code}: {resp.text}",
        )
        self.log.info(
            "Revoking a cert does not revoke a same-named password "
            "credential -- documented, expected behaviour. No plaintext-"
            "listener bypass is possible: client-cert identity is only "
            "ever derived from a TLS peer cert, confirmed from source"
        )

    def test_crl_restart_persistence(self):
        """CRL config and uploaded files survive process restarts, and
        enforcement resumes immediately afterward with zero observed
        window where a revoked cert is let through -- across three
        restart mechanisms: a graceful full-node restart, a kill of just
        the ns_server child process (other components unaffected), and a
        kill -9 of the top-level babysitter simulating an unclean crash.
        """
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        revoked_cert, revoked_key, revoked_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "restartRevoked"
        )
        revoked_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(revoked_cert))
        revoked_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(revoked_key))
        valid_cert, valid_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "restartValid"
        )
        valid_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(valid_cert))
        valid_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(valid_key))

        filename = "restart_persistence.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [revoked_serial], filename, crl_number=1,
        )
        self.assertTrue(status, f"Baseline CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)

        def probe_state(cert_path, key_path):
            return self.crl_utils.probe_mtls_state(
                self.cluster.master.ip, self.MGMT_PORT, cert_path, key_path,
            )

        self.assertEqual(probe_state(revoked_cert_path, revoked_key_path), "rejected")
        self.assertEqual(probe_state(valid_cert_path, valid_key_path), "connected")
        self.log.info("Baseline: revoked cert rejected, valid cert connects")

        def probe_across_outage(trigger, max_wait=180):
            # Probes continuously through the whole outage and recovery,
            # not just before/after -- the point is to catch a transient
            # window, which a before/after check can't see at all.
            stop = threading.Event()
            recovered = threading.Event()
            revoked_states, valid_states = [], []

            def prober():
                while not stop.is_set():
                    revoked_states.append(probe_state(revoked_cert_path, revoked_key_path))
                    valid_states.append(probe_state(valid_cert_path, valid_key_path))
                    if valid_states[-1] == "connected":
                        recovered.set()
                    time.sleep(1)

            prober_thread = threading.Thread(target=prober)
            prober_thread.start()
            try:
                trigger()
                recovered.wait(timeout=max_wait)
                time.sleep(3)
            finally:
                stop.set()
                prober_thread.join()
            self.assertTrue(
                recovered.is_set(),
                f"Node never recovered within {max_wait}s -- can't tell "
                f"whether enforcement resumed at all",
            )
            return revoked_states, valid_states

        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            # Config + uploaded files survive a full restart.
            status, settings_before = self.crl_utils.get_settings(self.rest)
            self.assertTrue(status)
            status, files_before = self.crl_utils.list_files(self.rest)
            self.assertTrue(status)

            # Continuous probing across a graceful full restart --
            # enforcement must be correct immediately on recovery, with
            # zero window where the revoked cert is ever let through,
            # including throughout the outage itself.
            def graceful_restart():
                shell.stop_couchbase()
                shell.start_couchbase()

            revoked_states, _ = probe_across_outage(graceful_restart)
            self.assertNotIn(
                "connected", revoked_states,
                f"Revoked cert must never connect, including during/around "
                f"a full restart, got: {revoked_states}",
            )
            self.log.info(
                f"Full restart: revoked cert never connected across "
                f"{len(revoked_states)} probes; valid cert correctly recovered"
            )

            status, settings_after = self.crl_utils.get_settings(self.rest)
            self.assertTrue(status, "Node should be fully functional again post-restart")
            self.assertEqual(
                settings_before.get("policyPerScope"), settings_after.get("policyPerScope"),
                "policyPerScope should survive a full restart unchanged",
            )
            status, files_after = self.crl_utils.list_files(self.rest)
            self.assertTrue(status)
            checksum_before = next(
                f["checksum"] for f in files_before if f["filename"] == filename
            )
            checksum_after = next(
                f["checksum"] for f in files_after if f["filename"] == filename
            )
            self.assertEqual(
                checksum_before, checksum_after,
                "The uploaded CRL file's checksum should survive a full "
                "restart unchanged",
            )
            # Confirm the node is fully functional again, not just
            # superficially back up. This still has to revoke the same
            # serial -- an empty/non-revoking CRL for the same CA would
            # become the freshest CRL for that issuer and silently
            # un-revoke revoked_cert for every probe from here on
            # ("freshest CRL wins per issuer", not a union of all files).
            post_restart_filename = "restart_post_restart_upload.pem"
            status, content = self.crl_utils.revoke_and_upload(
                self.rest, self.ca_cert, self.ca_key, [revoked_serial],
                post_restart_filename, crl_number=2,
            )
            self.assertTrue(status, f"Post-restart upload should succeed: {content}")
            self._track_uploaded_file(post_restart_filename)
            self.crl_utils.reload_crl(self.rest)
            self.log.info("CRL config and uploaded files survive a full restart unchanged")

            # Killing only the ns_server child process (not memcached, not
            # the babysitter) restarts that component alone, with no
            # stale pre-restart CRL state and no effect on its siblings.
            #
            # Poll here (unlike the bare find_remote_pid() calls below):
            # right after the full restart's recovery check, memcached can
            # still be mid-restart even though ns_server's listener is
            # already back (seen live in CI: this exact call returned None).
            memcached_pid_before = wait_for_remote_pid(
                shell, "/opt/couchbase/bin/memcached "
            )
            ns_server_pid_before = find_remote_pid(shell, "child_start ns_bootstrap")
            self.assertIsNotNone(ns_server_pid_before, "Could not find the ns_server child PID")
            self.assertIsNotNone(memcached_pid_before, "Could not find the memcached PID")

            def kill_ns_server_child():
                shell.execute_command(f"kill -9 {ns_server_pid_before}")

            revoked_states, _ = probe_across_outage(kill_ns_server_child)
            self.assertNotIn(
                "connected", revoked_states,
                f"Revoked cert must never connect across an ns_server-child "
                f"restart, got: {revoked_states}",
            )
            memcached_pid_after = find_remote_pid(shell, "/opt/couchbase/bin/memcached ")
            ns_server_pid_after = find_remote_pid(shell, "child_start ns_bootstrap")
            self.assertEqual(
                memcached_pid_before, memcached_pid_after,
                "memcached should be completely unaffected by an "
                "ns_server-only restart",
            )
            self.assertNotEqual(
                ns_server_pid_before, ns_server_pid_after,
                "ns_server should have actually gotten a new PID -- a real "
                "restart, not a no-op",
            )
            self.log.info(
                "ns_server-only restart: memcached untouched, ns_server "
                "got a new PID, zero enforcement gap"
            )

            # An unclean crash of the whole node (kill -9 the top-level
            # babysitter, no graceful signal first) recovers automatically
            # via systemd, with the same zero-gap guarantee and correct
            # discrimination (not just failing everything closed by
            # accident of a broken state).
            babysitter_pid_before = find_remote_pid(shell, "run ns_babysitter_bootstrap")
            self.assertIsNotNone(babysitter_pid_before, "Could not find the babysitter PID")

            def kill_babysitter():
                shell.execute_command(f"kill -9 {babysitter_pid_before}")

            revoked_states, _ = probe_across_outage(kill_babysitter)
            self.assertNotIn(
                "connected", revoked_states,
                f"Revoked cert must never connect across an unclean crash, "
                f"got: {revoked_states}",
            )
            babysitter_pid_after = find_remote_pid(shell, "run ns_babysitter_bootstrap")
            self.assertNotEqual(
                babysitter_pid_before, babysitter_pid_after,
                "systemd should have restarted the whole service with a "
                "new babysitter PID",
            )
            status, settings_final = self.crl_utils.get_settings(self.rest)
            self.assertTrue(status)
            self.assertEqual(
                settings_before.get("policyPerScope"), settings_final.get("policyPerScope"),
                "policyPerScope should also survive an unclean crash unchanged",
            )
            self.assertEqual(
                probe_state(valid_cert_path, valid_key_path), "connected",
                "A valid cert should still connect post-recovery -- confirms "
                "correct discrimination, not an accidental fail-everything state",
            )
            self.log.info(
                "Unclean crash: systemd auto-recovered with a new "
                "babysitter PID, zero enforcement gap, config intact, "
                "correct discrimination"
            )
        finally:
            shell.disconnect()

    def test_crl_hot_reload_and_node_scoping(self):
        """An explicit reloadCrl applies a newly revoking CRL on the very
        next connection attempt with no restart; reloadCrl and a locally
        directory-polled CRL file are genuinely per-node (unlike uploaded
        CRL content, which replicates cluster-wide via chronicle regardless
        of reloadCrl); removing a revoking CRL then reloading restores
        access once the resulting missing-CRL state is itself tolerated;
        and re-issuing a newer CRL from the same issuer that simply omits
        a previously-revoked serial also restores access, under Require,
        without deleting the file or needing a missing-CRL-tolerant
        policy -- with identity mapping confirmed still working
        afterward, not just the TLS/CRL gate."""
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )

        # -- Upload a newly revoking CRL, explicitly reload, confirm
        # rejection on the very next attempt -- no restart. --
        leaf_cert, leaf_key, leaf_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "hotReloadLeaf"
        )
        leaf_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(leaf_cert))
        leaf_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(leaf_key))

        filename = "hot_reload_revoking.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=1),
        )
        self.assertTrue(status, f"Baseline (empty) CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertTrue(
            self._handshake_ok(leaf_cert_path, leaf_key_path),
            "Cert should connect before its serial is revoked",
        )

        # Captured so the dir-poll CRL below can be pinned to an
        # unambiguously later this_update -- see the comment there.
        revoking_crl_now = datetime.datetime.now(datetime.timezone.utc)
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [leaf_serial], filename, crl_number=2,
            this_update=revoking_crl_now - datetime.timedelta(days=1),
        )
        self.assertTrue(status, f"Revoking CRL re-upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(leaf_cert_path, leaf_key_path),
            "Cert must be rejected on the very next attempt after an "
            "explicit reloadCrl, with no restart",
        )
        self.log.info("Newly revoking CRL applied immediately via reloadCrl, no restart")

        # -- reloadCrl is a per-node REST call (whichever
        # node's mgmt port receives it), and a directory-polled file only
        # exists on the node it was actually written to -- unlike an
        # uploaded CRL's *content*, which chronicle replicates cluster-wide
        # near-instantly regardless of reloadCrl. self.rest is bound to
        # master, so writing the file to master's disk and calling
        # self.crl_utils.reload_crl(self.rest) only ever reloads master. --
        second = next(
            s for s in self.cluster.servers[:self.nodes_init]
            if s.ip != self.cluster.master.ip
        )
        master_key = f"{self.cluster.master.ip}:8091"
        second_key = f"{second.ip}:8091"
        poll_dir = f"/tmp/taf_crl_hot_reload_{uuid.uuid4().hex[:8]}"
        status, content = self.crl_utils.set_settings(
            self.rest, directory=poll_dir, dirPollIntervalMs=60000,
        )
        self.assertTrue(status, f"Directory setting update failed: {content}")
        dir_filename = "hot_reload_dir_poll.pem"
        # -- Give the directory-polled CRL its own leaf to revoke, so the
        # per-node claim can be proved by enforcement (who actually gets
        # rejected) and not merely by which node lists the filename. --
        dir_leaf_cert, dir_leaf_key, dir_leaf_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "hotReloadDirPollLeaf"
        )
        dir_leaf_cert_path = self._write_temp_pem(
            self.crl_utils.cert_to_pem(dir_leaf_cert)
        )
        dir_leaf_key_path = self._write_temp_pem(
            self.crl_utils.key_to_pem(dir_leaf_key)
        )
        self.assertTrue(
            self._handshake_ok(dir_leaf_cert_path, dir_leaf_key_path),
            "Baseline: this leaf must connect on master before the "
            "directory-polled CRL revoking it is dropped -- otherwise the "
            "rejection below wouldn't be attributable to that file",
        )
        # Shares an issuer with hot_reload_revoking.pem -- freshest-CRL-wins
        # per-issuer selection must unambiguously prefer this one.
        # build_crl()'s default this_update only has whole-second
        # resolution, and two uploads this close together can land in the
        # same second (confirmed live in CI job 264820). Pinned 10s past
        # revoking_crl_now, rather than a fresh now() call, so this always
        # sorts unambiguously newer.
        dir_crl_pem = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=[dir_leaf_serial],
            crl_number=3,
            this_update=revoking_crl_now - datetime.timedelta(days=1)
            + datetime.timedelta(seconds=10),
        )

        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            shell.execute_command(f"mkdir -p {poll_dir}")
            remote_write_file_b64(
                shell, f"{poll_dir}/{dir_filename}", dir_crl_pem.decode("utf-8")
            )
            self.crl_utils.reload_crl(self.rest)

            status, content = self.crl_utils.diagnostics_status(self.rest)
            self.assertTrue(status, f"diagnostics/status failed: {content}")
            master_files = {f["filename"] for f in content[master_key]["crlFiles"]}
            second_files = {f["filename"] for f in content[second_key]["crlFiles"]}
            self.assertIn(
                dir_filename, master_files,
                "Master should see the directory-dropped file after its "
                "own reloadCrl",
            )
            self.assertNotIn(
                dir_filename, second_files,
                "Second node never had this file written to its own disk "
                "and was never told to reload -- it must not see it",
            )
            # -- The listing above is metadata; this is the part that
            # matters operationally. Same leaf, same cluster-wide policy
            # (Require), two nodes: master enforces the directory-polled
            # revocation, the second node -- which never received the file
            # -- still lets the same cert in. --
            self.assertFalse(
                self._handshake_ok(dir_leaf_cert_path, dir_leaf_key_path),
                "Master must reject the leaf revoked by the CRL dropped "
                "into its own polled directory",
            )
            self.assertTrue(
                self._handshake_ok(
                    dir_leaf_cert_path, dir_leaf_key_path, host=second.ip
                ),
                f"Second node ({second.ip}) never saw that file, so it must "
                f"still accept the same cert -- a rejection here would mean "
                f"a directory-polled CRL leaks cluster-wide",
            )
        finally:
            try:
                shell.execute_command(f"rm -rf {poll_dir}")
            except Exception as exc:
                self.log.warning(f"Failed to clean up {poll_dir}: {exc}")
            shell.disconnect()
        self.log.info(
            "reloadCrl and directory-polled files are per-node -- "
            "second node saw neither the file, its listing, nor its "
            "enforcement effect"
        )

        # -- Removing the (only) revoking CRL and reloading
        # restores access, under a policy that tolerates the resulting
        # missing-CRL state (Permissive) -- otherwise a missing CRL is
        # itself a rejection and would mask whether removal took effect. --
        status, content = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Permissive", "nodeToNode": "Disabled"},
            directory="/opt/couchbase/var/lib/couchbase/inbox/crls",
        )
        self.assertTrue(status, f"Policy/directory reset failed: {content}")
        self.assertFalse(
            self._handshake_ok(leaf_cert_path, leaf_key_path),
            "Cert should still be rejected -- its revoking CRL hasn't been "
            "removed yet",
        )
        status, content = self.crl_utils.delete_file(self.rest, filename)
        self.assertTrue(status, f"Deleting the revoking CRL failed: {content}")
        self._created_files.remove(filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertTrue(
            self._handshake_ok(leaf_cert_path, leaf_key_path),
            "Cert should connect again once its only revoking CRL is "
            "removed and reloaded, under a policy that tolerates a "
            "missing CRL",
        )
        self.log.info(
            "Removing the revoking CRL and reloading restores access "
            "under Permissive"
        )

        # -- Restoring access via a newer CRL that simply omits the
        # previously-revoked serial, rather than deleting the file
        # entirely -- the more realistic real-world pattern, since a CA
        # typically re-issues an updated CRL rather than removing it
        # outright. Back to Require: unlike the delete case above,
        # there's still an applicable (just non-revoking) CRL here, so
        # Permissive tolerance isn't needed. --
        status, content = self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(status, f"Policy reset failed: {content}")
        reissue_user, _ = self._create_rbac_test_user(
            "hotReloadReissueUser", "ro_security_admin"
        )
        reissue_cert, reissue_key, reissue_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, reissue_user
        )
        reissue_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(reissue_cert))
        reissue_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(reissue_key))

        reissue_filename = "hot_reload_reissue.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [reissue_serial], reissue_filename,
            crl_number=4,
        )
        self.assertTrue(status, f"Revoking CRL upload failed: {content}")
        self._track_uploaded_file(reissue_filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(reissue_cert_path, reissue_key_path),
            "Cert should be rejected while its serial is revoked",
        )

        # The CA re-issues a newer CRL (higher crl_number) that simply no
        # longer lists this serial -- "freshest CRL wins per issuer"
        # means this newer, non-revoking version becomes authoritative.
        status, content = self.crl_utils.upload_file(
            self.rest, reissue_filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=5),
        )
        self.assertTrue(status, f"Reissued CRL upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        self.assertTrue(
            self._handshake_ok(reissue_cert_path, reissue_key_path),
            "Cert should connect again once a newer, non-revoking CRL "
            "from the same issuer supersedes the one that revoked it -- "
            "no file deletion or missing-CRL-tolerant policy needed",
        )
        whoami = self.crl_utils.get_identity_via_mtls(
            self.cluster.master.ip, self.MGMT_PORT, reissue_cert_path, reissue_key_path,
        )
        self.assertEqual(
            whoami.get("id"), reissue_user,
            f"Restored access should still go through identity mapping, "
            f"not just the TLS/CRL gate -- got whoami={whoami}",
        )
        self.log.info(
            "Re-issuing a newer CRL that omits a serial restores access "
            "under Require, without deleting the file -- identity "
            "mapping still works"
        )

        # -- Genuinely coexisting CRLs (different filenames, not an
        # overwrite) for the same issuer, sorted newest-thisUpdate-first
        # before pkix_crls_validate/3 (cb_crl.erl:758-769): a revoking CRL
        # coexists with a fresher reissue that no longer lists the serial
        # -- the newer (non-revoking) verdict must win. A dedicated,
        # never-reused CA is required: confirmed live, the hard way, that
        # only the single overall-freshest CRL for an issuer is actually
        # consulted, not a union of every coexisting one -- reusing
        # self.ca_cert would let one of its many already-loaded, default-
        # timestamped (upload time minus 1 day) files silently outrank
        # whichever of this sub-case's own two files was meant to win,
        # depending on incidental timing. A dedicated CA has only these
        # two files, so the newer one is unambiguously the freshest. --
        sort_ca_cert, sort_ca_key = self.crl_utils.generate_ca("HotReloadSortCA")
        self._trust_ca_on_cluster(sort_ca_cert)
        sort_cert, sort_key, sort_serial = self.crl_utils.generate_leaf_cert(
            sort_ca_cert, sort_ca_key, "hotReloadSortOrder"
        )
        sort_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(sort_cert))
        sort_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(sort_key))
        now = datetime.datetime.now(datetime.timezone.utc)
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, sort_ca_cert, sort_ca_key, [sort_serial],
            "hot_reload_sort_old.pem", crl_number=1,
            this_update=now - datetime.timedelta(days=2),
        )
        self.assertTrue(status, f"Older (revoking) CRL upload failed: {content}")
        self._track_uploaded_file("hot_reload_sort_old.pem")
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self._handshake_ok(sort_cert_path, sort_key_path),
            "Cert should be rejected while the only applicable CRL revokes it",
        )
        status, content = self.crl_utils.upload_file(
            self.rest, "hot_reload_sort_new.pem",
            self.crl_utils.build_crl(
                sort_ca_cert, sort_ca_key, crl_number=2,
                this_update=now - datetime.timedelta(seconds=100),
            ),
        )
        self.assertTrue(status, f"Newer (non-revoking) CRL upload failed: {content}")
        self._track_uploaded_file("hot_reload_sort_new.pem")
        self.crl_utils.reload_crl(self.rest)
        self.assertTrue(
            self._handshake_ok(sort_cert_path, sort_key_path),
            "The newer, coexisting CRL's non-revoking verdict must win "
            "over the older, coexisting one that revoked this serial -- "
            "not silently masked by the older, stale file",
        )
        self.log.info(
            "Newest-thisUpdate-first sort confirmed: a newer, genuinely "
            "coexisting non-revoking CRL wins over an older, coexisting "
            "revoking one for the same issuer"
        )

        # -- Multi-node uploaded-file sync + peer download. Chronicle only
        # replicates a CRL's METADATA (filename/checksum/issuer/etc), not its
        # PEM bytes -- those are pushed to peers by a separate RPC
        # (sync_with_active_nodes) at upload time. A node that is DOWN during
        # that RPC genuinely lacks the file on its own disk once it returns,
        # and must reconcile by downloading it from a live peer -- this is
        # the one path in the whole suite that can't be reached by any
        # single-node or all-nodes-up scenario. --
        sync_cert, sync_key, sync_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "hotReloadSyncLeaf"
        )
        sync_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(sync_cert))
        sync_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(sync_key))

        second_otp_node = next(
            n for n in self.cluster_util.get_otp_nodes(self.cluster.master)
            if n.ip == second.ip
        )
        shell = RemoteMachineShellConnection(second)
        try:
            shell.stop_couchbase()
            self.assertTrue(
                self.cluster_util.wait_for_node_status(
                    self.cluster, second_otp_node, "unhealthy", timeout_in_seconds=180,
                ),
                f"{second.ip} never reached status=unhealthy",
            )

            # Upload happens entirely against master while the second node
            # is unreachable -- it cannot receive the peer-push RPC.
            sync_filename = "hot_reload_multinode_sync.pem"
            status, content = self.crl_utils.revoke_and_upload(
                self.rest, self.ca_cert, self.ca_key, [sync_serial], sync_filename,
                crl_number=6,
            )
            self.assertTrue(status, f"Upload while {second.ip} was down failed: {content}")
            self._track_uploaded_file(sync_filename)
            self.crl_utils.reload_crl(self.rest)

            status, content = self.crl_utils.diagnostics_status(self.rest, nodes=[master_key])
            self.assertTrue(status, f"Master diagnostics/status failed: {content}")
            master_entry = self.crl_utils.find_diagnostics_file_entry(
                content, master_key, sync_filename
            )
            self.assertIsNotNone(master_entry, "Master should already have the file")
            # checksum lives per-entry (one per CRL an issuer contributed to
            # this file), not on the file object itself -- confirmed against
            # menelaus_web_crl.erl's status_entry_to_json/1. This file has
            # exactly one CRL, so entries[0] is unambiguous.
            expected_checksum = master_entry["entries"][0]["checksum"]
        finally:
            shell.start_couchbase()
            shell.disconnect()
            self.assertTrue(
                self.cluster_util.wait_for_node_status(
                    self.cluster, second_otp_node, "healthy", timeout_in_seconds=180,
                ),
                f"{second.ip} never recovered to status=healthy",
            )

        # Confirmed against upload_file_status_map/4 (cb_crl_manager.erl):
        # for source="uploaded" files, the terminal SUCCESS value is
        # literally "uploaded" once the local checksum matches chronicle's
        # -- "loaded" is a different source's vocabulary (local_dir/url/
        # generated, which go through an actual fetch-and-decode step).
        # "notYetSynced" is the transient value while that copy is still
        # missing, and is what get pulled in via peer download.
        second_entry, observed_results = self._wait_for_node_crl_reload(
            second_key, sync_filename, "uploaded", timeout=60,
        )
        self.log.info(
            f"{second.ip}'s sync for {sync_filename} passed through "
            f"lastReload.result values {observed_results} before reaching 'uploaded'"
        )
        self.assertTrue(
            second_entry.get("entries"),
            f"'loaded' should mean the file actually decoded, so entries "
            f"should be non-empty: {second_entry}",
        )
        self.assertEqual(
            second_entry["entries"][0]["checksum"], expected_checksum,
            f"{second.ip} must end up with the SAME checksum as master's "
            f"copy -- proves genuine peer-downloaded content, not a "
            f"placeholder or partial write",
        )
        self.assertEqual(
            second_entry["cacheStatus"], "active",
            f"Peer-downloaded CRL must actually decode successfully, got: {second_entry}",
        )

        # The real proof it isn't just correct metadata: connect DIRECTLY to
        # the second node's own mgmt port -- each node enforces CRL checks
        # against its own local cache, so this only rejects if node 2
        # genuinely decoded and loaded the peer-downloaded bytes.
        try:
            self.crl_utils.perform_mtls_handshake(
                second.ip, self.MGMT_PORT, sync_cert_path, sync_key_path,
            )
            self.fail(
                f"{second.ip} should reject the peer-synced revoked cert "
                f"directly, not just report correct status metadata"
            )
        except requests.exceptions.SSLError:
            pass
        self.log.info(
            f"Peer download confirmed end-to-end: {second.ip} downloaded "
            f"{sync_filename} from a live peer after returning from an "
            f"outage, with matching checksum, and enforces it locally"
        )

    def test_crl_health_warnings(self):
        """A 'crl_expires_soon' health warning fires proactively for a CRL
        that hasn't expired yet but has already dropped inside its own
        proportional warning window (min(the configured 3-day window, 1/4
        of the CRL's own total validity period) -- confirmed from
        cb_crl_manager/menelaus_web_alerts_srv source, not assumed), the
        same CRL later flips to a distinctly-worded 'crl_unusable' warning
        once it genuinely expires, and a CRL whose issuing CA becomes
        untrusted after being loaded fires that same 'crl_unusable' alert
        too, naming the reason -- fixed by MB-73655 (previously a known
        gap: diagnostics/status detected it but no health warning fired;
        the old 'crl_expired' alert key was renamed to 'crl_unusable' and
        generalized to cover any non-active status, not just expiry)."""
        server = self.cluster.master
        node_key = f"{self.cluster.master.ip}:8091"
        # Multi-node aggregation: CRL files sync cluster-wide (entry #7), so
        # one upload to either node ends up on both, sharing one checksum --
        # the alert's "present on node(s)" list should then name both,
        # sorted the same way Erlang's atom sort does (equivalent to a
        # plain string sort here, since both share the "ns_1@" prefix).
        node_ips_str = ", ".join(sorted(s.ip for s in self.cluster.servers[:self.nodes_init]))

        # -- One short-lived CRL, observed through both real state
        # transitions in sequence -- proactively inside its warning window
        # first, then genuinely expired -- with zero extra uploads. --
        now = datetime.datetime.now(datetime.timezone.utc)
        this_update = now - datetime.timedelta(seconds=1000)
        next_update = now + datetime.timedelta(seconds=90)
        # Total validity 1090s -> proportional warning window = 1090/4 =
        # 272s, comfortably wider than the 90s actually remaining -- so
        # this is already inside the warning window at upload time, no
        # need to wait out a separate real-time countdown just to reach it.
        soon_filename = "health_warning_lifecycle.pem"
        expires_soon_baseline = self.crl_utils.get_crl_alert_count(
            server, "crl_expires_soon"
        )
        expired_baseline = self.crl_utils.get_crl_alert_count(server, "crl_unusable")
        status, content = self.crl_utils.upload_file(
            self.rest, soon_filename,
            self.crl_utils.build_crl(
                self.ca_cert, self.ca_key,
                this_update=this_update, next_update=next_update, crl_number=1,
            ),
        )
        self.assertTrue(status, f"Short-validity CRL upload failed: {content}")
        self._track_uploaded_file(soon_filename)
        self.crl_utils.reload_crl(self.rest)

        self.assertTrue(
            self.crl_utils.wait_for_crl_alert_increment(
                server, "crl_expires_soon", expires_soon_baseline, max_wait=100,
            ),
            "Expected 'crl_expires_soon' to fire for a CRL already inside "
            "its own proportional warning window, before actual expiry",
        )
        # Exact message format (menelaus_web_alerts_srv.erl:errors/1), not
        # just a substring -- the date portion is the only part not pinned
        # exactly here (format_time's own exact output isn't reproduced).
        alert_msgs = self.crl_utils.get_alert_messages(self.rest)
        prefix = (
            f"Certificate Revocation List (CRL) issued by 'CN=TestCA1' "
            f"(CRL number: 1, file(s): {soon_filename}) will expire at "
        )
        suffix = f" (present on node(s): {node_ips_str})."
        self.assertTrue(
            any(m.startswith(prefix) and m.endswith(suffix) for m in alert_msgs),
            f"Expected an alert exactly matching {prefix!r} + <date> + "
            f"{suffix!r}, got: {alert_msgs}",
        )
        self.log.info(
            "'crl_expires_soon' fired proactively, before actual "
            "expiry, with the exact expected message format"
        )

        self.assertTrue(
            self.crl_utils.wait_for_crl_alert_increment(
                server, "crl_unusable", expired_baseline, max_wait=150,
            ),
            "Expected the same CRL to later trigger 'crl_unusable', "
            "distinct from 'crl_expires_soon', once it genuinely expired",
        )
        # No date field in the expired message -- exact full-string match.
        alert_msgs = self.crl_utils.get_alert_messages(self.rest)
        expected_expired_msg = (
            f"Certificate Revocation List (CRL) issued by 'CN=TestCA1' "
            f"(CRL number: 1, file(s): {soon_filename}) can no longer be "
            f"used: it has expired (present on node(s): {node_ips_str})."
        )
        self.assertIn(
            expected_expired_msg, alert_msgs,
            f"Expected the exact message {expected_expired_msg!r}, got: {alert_msgs}",
        )
        self.log.info(
            "The same CRL later triggered a distinctly-worded "
            "'crl_unusable' once it genuinely expired"
        )

        # The now-expired CRL above must be removed before the untrusted
        # sub-case below: the 'alerts_triggered' counter increments on
        # every ~60s check tick for as long as ANY CRL remains in a
        # non-active state (confirmed from source -- the metric
        # notification is unconditional, only the human-readable alert
        # message itself is deduped), not just once per new alert. Left
        # loaded, it would keep re-incrementing 'crl_unusable' independent
        # of the untrust action below and produce a false pass/count for it.
        status, content = self.crl_utils.delete_file(self.rest, soon_filename)
        self.assertTrue(status, f"Deleting the expired CRL failed: {content}")
        self._created_files.remove(soon_filename)
        self.crl_utils.reload_crl(self.rest)

        # -- A separate, currently-valid, non-expiring CRL -- reusing the
        # just-expired one here would confound "no alert because
        # untrusted" with "no alert because it's already expired anyway". --
        untrusted_filename = "health_warning_untrusted.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, untrusted_filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=2),
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(untrusted_filename)
        self.crl_utils.reload_crl(self.rest)

        status, content = self.crl_utils.diagnostics_status(self.rest)
        self.assertTrue(status, f"diagnostics/status failed: {content}")
        entry = self.crl_utils.find_diagnostics_file_entry(content, node_key, untrusted_filename)
        self.assertIsNotNone(entry)
        self.assertEqual(entry["cacheStatus"], "active")

        untrusted_soon_baseline = self.crl_utils.get_crl_alert_count(
            server, "crl_expires_soon"
        )
        untrusted_unusable_baseline = self.crl_utils.get_crl_alert_count(
            server, "crl_unusable"
        )
        status, content = self.crl_utils.untrust_ca_by_cn(self.rest, "TestCA1")
        self.assertTrue(status, f"Untrust-by-CN diag/eval failed: {content}")
        try:
            status, content = self.crl_utils.diagnostics_status(self.rest)
            self.assertTrue(status)
            entry = self.crl_utils.find_diagnostics_file_entry(
                content, node_key, untrusted_filename
            )
            self.assertIsNotNone(entry)
            self.assertEqual(
                entry["cacheStatus"], "untrusted",
                "CRL's issuing CA is no longer trusted -- diagnostics/status "
                "should flip to reflect it",
            )
            self.assertTrue(
                self.crl_utils.wait_for_crl_alert_increment(
                    server, "crl_unusable", untrusted_unusable_baseline, max_wait=90,
                ),
                "Expected 'crl_unusable' to fire once the CRL's issuing CA "
                "was untrusted, naming why it's no longer usable",
            )
            alert_msgs = self.crl_utils.get_alert_messages(self.rest)
            expected_untrusted_msg = (
                f"Certificate Revocation List (CRL) issued by 'CN=TestCA1' "
                f"(CRL number: 2, file(s): {untrusted_filename}) can no "
                f"longer be used: its issuing CA is no longer trusted "
                f"(present on node(s): {node_ips_str})."
            )
            self.assertIn(
                expected_untrusted_msg, alert_msgs,
                f"Expected the exact message {expected_untrusted_msg!r}, "
                f"got: {alert_msgs}",
            )
            self.assertEqual(
                self.crl_utils.get_crl_alert_count(server, "crl_expires_soon"),
                untrusted_soon_baseline,
                "An untrusted-CA CRL is reported as 'crl_unusable', not "
                "'crl_expires_soon' -- the two must stay distinct",
            )
        finally:
            self._trust_ca_on_cluster(self.ca_cert)
        self.log.info(
            "diagnostics/status flips to 'untrusted' and 'crl_unusable' "
            "fires for it, naming the reason -- MB-73655"
        )

        # -- crlExpirationDays / crlWarningValidityFraction
        # (/settings/alerts/limits) actually govern the warning window, not
        # just round-trip. A CRL with ~20min remaining, ~40min total
        # validity: default fraction=4 caps the window at validity/4=~10min,
        # so 20min-remaining is not yet inside it. Disabling the cap
        # (fraction=0) and raising crlExpirationDays to 1 day makes the flat
        # window govern instead, putting it inside immediately. --
        limits_url = f"https://{self.cluster.master.ip}:18091/settings/alerts/limits"
        auth = (self.rest.username, self.rest.password)
        resp = requests.get(limits_url, auth=auth, verify=False, timeout=30)
        self.assertEqual(resp.status_code, 200, f"GET alerts/limits failed: {resp.text}")
        original_limits = resp.json()

        knob_filename = "health_warning_knobs.pem"
        now = datetime.datetime.now(datetime.timezone.utc)
        knob_soon_baseline = self.crl_utils.get_crl_alert_count(server, "crl_expires_soon")
        status, content = self.crl_utils.upload_file(
            self.rest, knob_filename,
            self.crl_utils.build_crl(
                self.ca_cert, self.ca_key,
                this_update=now - datetime.timedelta(seconds=1200),
                next_update=now + datetime.timedelta(seconds=1200),
                crl_number=3,
            ),
        )
        self.assertTrue(status, f"Knob-test CRL upload failed: {content}")
        self._track_uploaded_file(knob_filename)
        self.crl_utils.reload_crl(self.rest)
        self.assertFalse(
            self.crl_utils.wait_for_crl_alert_increment(
                server, "crl_expires_soon", knob_soon_baseline, max_wait=75,
            ),
            "Under the default crlWarningValidityFraction=4, a CRL with "
            "20 minutes remaining (proportional window ~10 minutes) "
            "should not yet be inside its warning window",
        )

        resp = requests.post(
            limits_url, auth=auth, verify=False, timeout=30,
            data={"crlExpirationDays": 1, "crlWarningValidityFraction": 0},
        )
        self.assertEqual(resp.status_code, 200, f"POST alerts/limits failed: {resp.text}")
        try:
            self.assertTrue(
                self.crl_utils.wait_for_crl_alert_increment(
                    server, "crl_expires_soon", knob_soon_baseline, max_wait=100,
                ),
                "Disabling the proportional cap (fraction=0) and setting "
                "a 1-day flat window should now put a 20-minutes-"
                "remaining CRL inside its warning window",
            )
        finally:
            requests.post(
                limits_url, auth=auth, verify=False, timeout=30,
                data={
                    "crlExpirationDays": original_limits["crlExpirationDays"],
                    "crlWarningValidityFraction": original_limits["crlWarningValidityFraction"],
                },
            )
        self.log.info(
            "crlExpirationDays/crlWarningValidityFraction confirmed to "
            "actually govern the warning window, not just round-trip"
        )

    def test_crl_cross_service_kv_vs_ns_server_consistency(self):
        """The KV service (memcached's own SSL listener), ns_server's mgmt
        HTTPS listener, and the capi (views/ssl_capi_port) HTTPS listener
        -- independently-implemented or independently-hosted enforcement
        paths that only share the same CRL configuration, not the same
        code -- reach the same accept/reject outcome for both a revoked
        and a valid cert. KV accepts the handshake optimistically and
        closes it asynchronously (~1s later) with the same "certificate
        revoked" TLS alert once its own async revocation check completes,
        unlike ns_server's mgmt and capi listeners, which reject
        synchronously inside the handshake itself -- tls_handshake_ok()
        accounts for this, so all three sides are compared on final
        outcome, not timing.

        The capi listener is the "ns_couchdb node" surface entry #19 of
        CRL_missing_automation_and_manual.md calls out: cb_crl.erl's
        verify_chain_on_ns_server/2 hops to the ns_server node via RPC
        when invoked from a genuinely separate ns_couchdb OTP node, failing
        closed (crl_unavailable) on badrpc. In this product version there
        is no such separate node (`ns_node_disco:couchdb_node()` returns
        `node()` itself when `ns_couchdb_node` is unset, which it is here)
        -- confirmed via source (ns_node_disco.erl) rather than assumed --
        so the RPC is effectively a same-node call that cannot badrpc in
        practice, and capi's do_start_link_capi_service/1 uses the exact
        same ssl_server_opts()/server_verify_fun_opt(CertAuth) as mgmt
        (ns_ssl_services_setup.erl). What's genuinely observable and worth
        pinning here is that capi enforces the identical clientAuth policy
        as mgmt/KV -- not the unreachable-in-practice RPC failure path."""
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        revoked_cert, revoked_key, revoked_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "crossServiceRevoked"
        )
        valid_cert, valid_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "crossServiceValid"
        )
        revoked_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(revoked_cert))
        revoked_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(revoked_key))
        valid_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(valid_cert))
        valid_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(valid_key))

        filename = "cross_service_consistency.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [revoked_serial], filename, crl_number=1,
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)

        host = self.cluster.master.ip
        revoked_kv_ok = self.crl_utils.tls_handshake_ok(
            host, self.KV_SSL_PORT, revoked_cert_path, revoked_key_path,
        )
        revoked_mgmt_ok = self.crl_utils.tls_handshake_ok(
            host, self.MGMT_PORT, revoked_cert_path, revoked_key_path,
        )
        revoked_capi_ok = self.crl_utils.tls_handshake_ok(
            host, self.CAPI_SSL_PORT, revoked_cert_path, revoked_key_path,
        )
        self.assertFalse(revoked_kv_ok, "KV service should reject the revoked cert")
        self.assertFalse(revoked_mgmt_ok, "ns_server mgmt should reject the revoked cert")
        self.assertFalse(revoked_capi_ok, "capi (views) listener should reject the revoked cert")
        self.assertEqual(
            revoked_kv_ok, revoked_mgmt_ok,
            "KV and ns_server mgmt must reach the same outcome for the "
            "same revoked cert",
        )
        self.assertEqual(
            revoked_mgmt_ok, revoked_capi_ok,
            "ns_server mgmt and capi must reach the same outcome for the "
            "same revoked cert",
        )

        valid_kv_ok = self.crl_utils.tls_handshake_ok(
            host, self.KV_SSL_PORT, valid_cert_path, valid_key_path,
        )
        valid_mgmt_ok = self.crl_utils.tls_handshake_ok(
            host, self.MGMT_PORT, valid_cert_path, valid_key_path,
        )
        valid_capi_ok = self.crl_utils.tls_handshake_ok(
            host, self.CAPI_SSL_PORT, valid_cert_path, valid_key_path,
        )
        self.assertTrue(valid_kv_ok, "KV service should accept the valid cert")
        self.assertTrue(valid_mgmt_ok, "ns_server mgmt should accept the valid cert")
        self.assertTrue(valid_capi_ok, "capi (views) listener should accept the valid cert")
        self.assertEqual(
            valid_kv_ok, valid_mgmt_ok,
            "KV and ns_server mgmt must reach the same outcome for the "
            "same valid cert",
        )
        self.assertEqual(
            valid_mgmt_ok, valid_capi_ok,
            "ns_server mgmt and capi must reach the same outcome for the "
            "same valid cert",
        )
        self.log.info(
            "KV service (memcached SSL), ns_server mgmt HTTPS, and capi "
            "(views) HTTPS all reach identical accept/reject outcomes for "
            "both a revoked and a valid cert"
        )

    def test_crl_performance_upload_timeout_and_handshake_overhead(self):
        """A large CRL upload honors a client-configured timeout --
        failing cleanly with no corrupted/partial server state when
        given too little time, and succeeding normally on retry with an
        adequate one -- and a populated CRL set does not measurably
        worsen mTLS handshake latency under Require vs Disabled. (KV-side
        CRUD latency under CRL enforcement is explicitly out of scope
        here -- that's KV-owned, not ns_server's.)"""
        # -- Upload timeout/retry: CRLUtils.upload_file's `timeout` is both
        # the requests.post() socket timeout AND the retry deadline
        # (couchbase_utils/cb_server_rest_util/security/crl.py) -- if the
        # HTTP round-trip completes at all within that window, the call
        # returns normally, no exception, regardless of how long server-
        # side validation took. So this can't rely on an assumed CRL
        # validation duration (that varies with node speed/load and was
        # flaky here) -- instead pick a timeout far too short for any real
        # network round-trip of a multipart upload this size to complete
        # in, independent of server-side processing time entirely.
        large_serials = list(range(1, 10001))
        large_pem = self.crl_utils.build_crl(
            self.ca_cert, self.ca_key, revoked_serials=large_serials, crl_number=1,
        )
        filename = "perf_large_upload.pem"
        too_short_timeout = 0.01

        start = time.monotonic()
        with self.assertRaises(Exception):
            self.crl_utils.upload_file(
                self.rest, filename, large_pem, timeout=too_short_timeout,
            )
        elapsed = time.monotonic() - start
        self.assertLess(
            elapsed, 30,
            f"A too-short upload timeout should fail promptly, not hang "
            f"indefinitely -- took {elapsed:.1f}s",
        )
        self.log.info(
            f"Too-short ({too_short_timeout}s) timeout for a 10k-entry CRL "
            f"failed cleanly after {elapsed:.1f}s"
        )

        status, content = self.crl_utils.list_files(self.rest)
        self.assertTrue(status)
        entry = self.crl_utils.find_file_entry(content, filename)
        if entry is not None:
            self.assertEqual(
                entry.get("checksum"), hashlib.sha256(large_pem).hexdigest(),
                f"If the timed-out upload did complete server-side, it "
                f"must be the full, correctly-parsed CRL: {entry}",
            )
            self.log.info(
                "Timed-out upload actually completed server-side (client "
                "gave up waiting for the response) -- confirmed complete, "
                "not a partial write"
            )
        else:
            self.log.info("No file entry left behind after the timed-out upload attempt")

        status, content = self.crl_utils.upload_file(
            self.rest, filename, large_pem, timeout=60,
        )
        self.assertTrue(status, f"Retry with an adequate timeout should succeed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)

        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        sample_cert, sample_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "perfLargeSample", serial=large_serials[0],
        )
        sample_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(sample_cert))
        sample_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(sample_key))
        self.assertFalse(
            self._handshake_ok(sample_cert_path, sample_key_path),
            "The retried upload should be genuinely functional -- a cert "
            "matching one of the 10k revoked serials must be rejected, "
            "not just accepted at upload time",
        )
        self.log.info(
            "Retried upload is genuinely functional: a sample revoked "
            "serial from the 10k-entry CRL is correctly enforced"
        )

        # -- Handshake latency overhead: Disabled vs Require with a
        # populated (5k-entry) CRL set, using a valid (never-revoked)
        # cert throughout -- so any difference reflects CRL-check
        # overhead itself, not a rejection. --
        overhead_cert, overhead_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "perfOverheadValid"
        )
        overhead_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(overhead_cert))
        overhead_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(overhead_key))
        host = self.cluster.master.ip
        sample_count = 15

        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Disabled", "nodeToNode": "Disabled"},
        )
        disabled_timings = [
            self.crl_utils.time_tls_handshake(
                host, self.MGMT_PORT, overhead_cert_path, overhead_key_path,
            )
            for _ in range(sample_count)
        ]
        disabled_median = statistics.median(disabled_timings)

        populated_filename = "perf_handshake_overhead.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, populated_filename,
            self.crl_utils.build_crl(
                self.ca_cert, self.ca_key,
                revoked_serials=list(range(1, 5001)), crl_number=2,
            ),
            timeout=60,
        )
        self.assertTrue(status, f"5k-entry CRL upload failed: {content}")
        self._track_uploaded_file(populated_filename)
        self.crl_utils.reload_crl(self.rest)
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        self.assertTrue(
            self._handshake_ok(overhead_cert_path, overhead_key_path),
            "The valid cert must still connect under Require with the "
            "populated CRL loaded -- otherwise the timings below would "
            "be measuring a rejection path, not an accepted one",
        )
        require_timings = [
            self.crl_utils.time_tls_handshake(
                host, self.MGMT_PORT, overhead_cert_path, overhead_key_path,
            )
            for _ in range(sample_count)
        ]
        require_median = statistics.median(require_timings)

        self.log.info(
            f"Handshake latency medians -- Disabled: "
            f"{disabled_median * 1000:.1f}ms, Require+5k-entry-CRL: "
            f"{require_median * 1000:.1f}ms (Disabled samples: "
            f"{[round(t * 1000, 1) for t in disabled_timings]}, Require "
            f"samples: {[round(t * 1000, 1) for t in require_timings]})"
        )
        # Generous bounds -- this is a "no unexpected multi-fold
        # regression" sanity check on shared lab infrastructure, not a
        # tight perf benchmark. The existing manual QA pass found medians
        # statistically indistinguishable across a 7x CRL-size range.
        self.assertLess(
            require_median, max(disabled_median * 5, 0.5),
            f"Require+populated-CRL handshake latency ({require_median * 1000:.1f}ms) "
            f"is an unexpected multi-fold regression vs Disabled "
            f"({disabled_median * 1000:.1f}ms)",
        )

    def test_crl_rebalance_and_failover_enforcement_continuity(self):
        """A deleted CRL file propagates to every cluster node, not just
        the one it was deleted from; CRL enforcement survives a
        rebalance-out/rebalance-in cycle, a single unequal rebalance
        operation that both adds 2 nodes and removes 1, and an
        auto-failover event, with zero observed gap on existing/
        surviving cluster members throughout, using a ~1.5s probe cadence
        matching the validated manual QA methodology for these rows.
        Needs a 4th pool node (beyond the 3 nodes_init requires) purely
        as an always-idle spare for the unequal-rebalance case -- see the
        comment at that block for why 3 nodes can't produce it. (A
        separately-tracked, disputed finding describes a much narrower,
        sub-second-only-detectable CRL enforcement gap specific to a
        node's first ~0.5-7s immediately after joining a cluster -- that
        is out of scope here pending resolution; this test intentionally
        checks a newly-joined node's enforcement only once rebalance has
        completed, not via continuous sub-second probing of it during the
        join itself. A separate, confirmed finding that a rebalanced-
        *out* node resets its own CRL policy to Disabled -- rather than
        retaining it -- is also out of scope here pending a decision on
        filing/tracking it.)"""
        self._enable_client_cert_auth(state="enable")
        self.crl_utils.set_settings(
            self.rest,
            policyPerScope={"clientAuth": "Require", "nodeToNode": "Disabled"},
        )
        revoked_cert, revoked_key, revoked_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "topologyRevoked"
        )
        valid_cert, valid_key, _ = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "topologyValid"
        )
        revoked_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(revoked_cert))
        revoked_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(revoked_key))
        valid_cert_path = self._write_temp_pem(self.crl_utils.cert_to_pem(valid_cert))
        valid_key_path = self._write_temp_pem(self.crl_utils.key_to_pem(valid_key))

        filename = "topology_continuity.pem"
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [revoked_serial], filename, crl_number=1,
        )
        self.assertTrue(status, f"CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)

        # target_server is never the master -- self.rest (bound to master)
        # stays usable for every admin/bookkeeping call throughout, and
        # _handshake_ok/_wait_until_handshake (hardcoded to master) stay valid.
        target_server = self.cluster.servers[self.nodes_init - 1]
        stable_servers = [
            s for s in self.cluster.servers[:self.nodes_init]
            if s.ip != target_server.ip
        ]
        stable_ips = [s.ip for s in stable_servers]

        # -- Delete propagation: a CRL file deleted via one node
        # disappears from every other node's view too, not just the
        # issuing one -- a separate fixture from `filename` above, since
        # that one needs to stay loaded (and revoking) for the rest of
        # this test. --
        delete_propagation_filename = "topology_delete_propagation.pem"
        status, content = self.crl_utils.upload_file(
            self.rest, delete_propagation_filename,
            self.crl_utils.build_crl(self.ca_cert, self.ca_key, crl_number=2),
        )
        self.assertTrue(status, f"Delete-propagation fixture upload failed: {content}")
        for server in stable_servers:
            rest_n = RestConnection(server)
            status, files = self.crl_utils.list_files(rest_n)
            self.assertTrue(status, f"list_files failed on {server.ip}: {files}")
            self.assertIn(
                delete_propagation_filename, {f["filename"] for f in files},
                f"Fixture file missing on {server.ip} before delete",
            )
        status, content = self.crl_utils.delete_file(self.rest, delete_propagation_filename)
        self.assertTrue(status, f"Delete failed: {content}")
        for server in stable_servers:
            rest_n = RestConnection(server)
            status, files = self.crl_utils.list_files(rest_n)
            self.assertTrue(status, f"list_files failed on {server.ip}: {files}")
            self.assertNotIn(
                delete_propagation_filename, {f["filename"] for f in files},
                f"Deleted CRL file still present on {server.ip} -- delete did not propagate",
            )
            status, diag = self.crl_utils.diagnostics_status(rest_n)
            self.assertTrue(status, f"diagnostics_status failed on {server.ip}: {diag}")
            node_key = f"{server.ip}:8091"
            self.assertNotIn(
                delete_propagation_filename,
                {f["filename"] for f in diag.get(node_key, {}).get("crlFiles", [])},
                f"Deleted CRL file still present in {server.ip}'s diagnostics/status",
            )
        self.log.info("CRL delete propagates to every cluster node, not just the issuing one")

        # -- Rebalance-out: cluster-wide CRL config/files survive
        # unchanged on the remaining nodes. --
        self.assertTrue(
            self.task.rebalance(self.cluster, to_add=[], to_remove=[target_server]),
            "Rebalance-out failed",
        )
        for server in stable_servers:
            rest_n = RestConnection(server)
            status, settings = self.crl_utils.get_settings(rest_n)
            self.assertTrue(status, f"get_settings failed on {server.ip}: {settings}")
            self.crl_utils.assert_settings_equal(
                settings,
                {"policyPerScope": {"clientAuth": "Require", "nodeToNode": "Disabled"}},
            )
            status, files = self.crl_utils.list_files(rest_n)
            self.assertTrue(status, f"list_files failed on {server.ip}: {files}")
            self.assertIn(
                filename, {f["filename"] for f in files},
                f"Uploaded CRL file missing on {server.ip} after rebalance-out",
            )
        self.log.info(
            "Rebalance-out: CRL config/files unchanged on both remaining nodes"
        )

        # -- Rebalance back in, probing the existing members throughout. --
        states = self.crl_utils.probe_during(
            lambda: self.task.rebalance(self.cluster, to_add=[target_server], to_remove=[]),
            stable_ips, self.MGMT_PORT, revoked_cert_path, revoked_key_path,
        )
        for ip, samples in states.items():
            self.assertNotIn(
                "connected", samples,
                f"Revoked cert must never connect on {ip} throughout "
                f"rebalance-in, got: {samples}",
            )
        self.log.info(
            f"Rebalance-in: zero enforcement gap on existing members "
            f"throughout ({sum(len(s) for s in states.values())} total samples)"
        )
        self.assertEqual(
            self.crl_utils.probe_mtls_state(
                target_server.ip, self.MGMT_PORT, revoked_cert_path, revoked_key_path,
            ),
            "rejected",
            f"Rejoined node {target_server.ip} should enforce CRL "
            f"identically to existing members once rebalance completes",
        )
        self.log.info("Rejoined node enforces CRL correctly once rebalance completed")

        # -- Auto-failover: capture original settings to restore
        # afterward -- don't assume a disabled default. --
        orig_af = self.rest.get_autofailover_settings()
        self.assertIsNotNone(orig_af, "Failed to read original autoFailover settings")
        self.assertTrue(self.rest.reset_autofailover())
        self.assertTrue(
            self.rest.update_autofailover_settings(True, 10, maxCount=10),
            "Enabling autoFailover failed",
        )

        shell = RemoteMachineShellConnection(target_server)
        try:
            states = self.crl_utils.probe_during(
                shell.stop_couchbase, stable_ips, self.MGMT_PORT,
                revoked_cert_path, revoked_key_path,
            )
            self.assertTrue(
                self.crl_utils.wait_for_failover_count(
                    self.cluster_util, self.cluster.master, 1, timeout=240,
                ),
                "Expected 1 failed-over node within 240s",
            )
            for ip, samples in states.items():
                self.assertNotIn(
                    "connected", samples,
                    f"Revoked cert must never connect on {ip} throughout "
                    f"the failover trigger window, got: {samples}",
                )
            self.log.info(
                "Auto-failover triggered correctly; zero enforcement gap "
                "on survivors during the trigger window"
            )

            # No stale cached state post-failover.
            for ip in stable_ips:
                self.assertEqual(
                    self.crl_utils.probe_mtls_state(
                        ip, self.MGMT_PORT, revoked_cert_path, revoked_key_path,
                    ),
                    "rejected",
                    f"{ip} should still reject the revoked cert post-failover",
                )
                self.assertEqual(
                    self.crl_utils.probe_mtls_state(
                        ip, self.MGMT_PORT, valid_cert_path, valid_key_path,
                    ),
                    "connected",
                    f"{ip} should still accept the valid cert post-failover",
                )
            self.log.info(
                "Post-failover: survivors correctly reject the revoked "
                "cert and accept the valid cert -- no stale cached state"
            )
        finally:
            shell.start_couchbase()
            deadline = time.monotonic() + 90
            target_back_up = False
            while time.monotonic() < deadline:
                if self.crl_utils.probe_mtls_state(
                    target_server.ip, self.MGMT_PORT, valid_cert_path, valid_key_path,
                ) != "down":
                    target_back_up = True
                    break
                time.sleep(5)
            self.assertTrue(
                target_back_up,
                f"{target_server.ip} never became reachable again after start_couchbase()",
            )
            otp_id = f"ns_1@{target_server.ip}"
            self.rest.add_back_node(otp_id)
            self.rest.set_recovery_type(otpNode=otp_id, recoveryType="full")
            self.assertTrue(
                self.cluster_util.rebalance(
                    self.cluster, wait_for_completion=True, ejected_nodes=[],
                    validate_bucket_ranking=False,
                ),
                "Failback rebalance failed",
            )
            # The recovered node is the likeliest to hold stale pre-failure
            # cache -- probe it directly, not just the survivors.
            self.assertEqual(
                self.crl_utils.probe_mtls_state(
                    target_server.ip, self.MGMT_PORT, revoked_cert_path, revoked_key_path,
                ),
                "rejected",
                f"Recovered node {target_server.ip} must still reject the revoked "
                f"cert after rejoining via recoveryType=full",
            )
            self.log.info(f"Recovered node {target_server.ip} re-probed: enforcement intact")
            shell.disconnect()
            self.rest.update_autofailover_settings(
                orig_af.enabled, orig_af.timeout, maxCount=orig_af.maxCount,
            )
        self.log.info(
            "Cluster restored to 3 healthy members; autoFailover settings restored"
        )

        # -- Unequal in+out rebalance: a single rebalance operation that
        # both adds 2 nodes and removes 1, distinct from the sequential
        # out-then-in cycle above. Needs a 4th pool node
        # (self.cluster.servers[3]) -- master can never be evicted
        # (self.rest stays bound to it for every admin call throughout),
        # and with only 3 total nodes there's no way to have 2
        # simultaneously-idle nodes to add while keeping master in the
        # cluster and still having a non-master member left to remove.
        unequal_spare = self.cluster.servers[3]
        second_member = next(
            s for s in stable_servers if s.ip != self.cluster.master.ip
        )
        self.assertTrue(
            self.task.rebalance(self.cluster, to_add=[], to_remove=[second_member]),
            "Preparatory rebalance-out (freeing a 2nd addable node) failed",
        )
        master_ip = self.cluster.master.ip
        states = self.crl_utils.probe_during(
            lambda: self.task.rebalance(
                self.cluster,
                to_add=[second_member, unequal_spare],
                to_remove=[target_server],
            ),
            [master_ip], self.MGMT_PORT, revoked_cert_path, revoked_key_path,
        )
        self.assertNotIn(
            "connected", states[master_ip],
            f"Revoked cert must never connect on {master_ip} throughout "
            f"the unequal add-2/remove-1 rebalance, got: {states[master_ip]}",
        )
        self.log.info(
            f"Unequal add-2/remove-1 rebalance: zero enforcement gap on "
            f"the master throughout ({len(states[master_ip])} samples)"
        )
        for server in (second_member, unequal_spare):
            self.assertEqual(
                self.crl_utils.probe_mtls_state(
                    server.ip, self.MGMT_PORT, revoked_cert_path, revoked_key_path,
                ),
                "rejected",
                f"Newly-added node {server.ip} should enforce CRL "
                f"identically to the rest once the unequal rebalance "
                f"completes",
            )
            self.assertEqual(
                self.crl_utils.probe_mtls_state(
                    server.ip, self.MGMT_PORT, valid_cert_path, valid_key_path,
                ),
                "connected",
                f"Newly-added node {server.ip} should accept the valid "
                f"cert once the unequal rebalance completes",
            )
        self.log.info(
            "Both newly-added nodes correctly enforce CRL once the "
            "unequal add-2/remove-1 rebalance completes -- consistent "
            "enforcement through a single unequal rebalance operation"
        )

        # -- Swap rebalance: one node in, one node out in a single
        # operation (equal counts), distinct from both the sequential
        # out-then-in cycle and the unequal add-2/remove-1 above. The
        # incoming node must enforce CRL from the moment it serves
        # traffic, with no unenforced window during the swap itself.
        # Driven through add_node + cluster_util.rebalance (the same
        # REST path swaprebalancetests.py uses) rather than
        # task.rebalance: that reads live cluster state, whereas
        # task.rebalance's cached view no longer survives a sixth
        # topology change after everything above.
        swap_in, swap_out = target_server, unequal_spare
        swap_result = []

        def _swap():
            self.rest.add_node(
                user=swap_in.rest_username, password=swap_in.rest_password,
                remoteIp=swap_in.ip, services=["kv"],
            )
            swap_result.append(self.cluster_util.rebalance(
                self.cluster, wait_for_completion=True,
                ejected_nodes=[f"ns_1@{swap_out.ip}"],
                validate_bucket_ranking=False,
            ))

        states = self.crl_utils.probe_during(
            _swap, [master_ip], self.MGMT_PORT, revoked_cert_path, revoked_key_path,
        )
        self.assertTrue(
            swap_result and swap_result[0],
            f"Swap rebalance ({swap_in.ip} in, {swap_out.ip} out) failed -- "
            f"any CRL assertion below would be about a node outside the cluster",
        )
        self.assertNotIn(
            "connected", states[master_ip],
            f"Revoked cert must never connect on {master_ip} throughout the "
            f"swap rebalance, got: {states[master_ip]}",
        )
        self.assertEqual(
            self.crl_utils.probe_mtls_state(
                swap_in.ip, self.MGMT_PORT, revoked_cert_path, revoked_key_path,
            ),
            "rejected",
            f"Swapped-in node {swap_in.ip} must reject the revoked cert as "
            f"soon as the swap completes -- no unenforced window",
        )
        self.assertEqual(
            self.crl_utils.probe_mtls_state(
                swap_in.ip, self.MGMT_PORT, valid_cert_path, valid_key_path,
            ),
            "connected",
            f"Swapped-in node {swap_in.ip} should accept the valid cert",
        )
        self.log.info(
            f"Swap rebalance ({swap_in.ip} in, {swap_out.ip} out): incoming "
            f"node enforces CRL immediately, zero gap on the master "
            f"throughout ({len(states[master_ip])} samples)"
        )

    def test_crl_n2n_dual_certificate_enforcement(self):
        """
        nodeToNode CRL Require policy fences a node out of the cluster's
        cb_dist (Erlang distribution) mesh correctly -- but only once BOTH
        of that node's two independent certificates are revoked. cb_dist
        uses a node cert (chain.pem/pkey.key, presented by the TLS *server*
        role of a connection) and a separate client cert
        (client_chain.pem/client_pkey.key, presented by the TLS *client*
        role, reloaded via reloadClientCertificate) -- confirmed via
        MB-73726. Revoking only the node cert lets the node keep rejoining
        via its still-valid client cert (whichever side of net_kernel's
        simultaneous-connect race ends up validating that cert wins), which
        looks exactly like an unchecked accept-side bypass without being
        one -- dev-confirmed Not a Bug / Expected, independently
        re-verified live (a node with both certs revoked stayed
        unhealthy for a full 64s window and never reached nodeup, versus
        recovering within 1-35s with only the node cert revoked).

        This is the direct baseline enforcement test for the nodeToNode
        scope -- distinct from settings-independence
        (test_crl_settings_scope_independence_and_ingestion), cross-scope
        leak prevention (test_crl_bypass_hardening), and dry-run analysis
        (none of which exercise real nodeToNode-scoped mTLS traffic).
        Deliberately pins BOTH outcomes in one pass, not just the "obviously
        safer" one, so neither the underlying enforcement nor the
        two-certificate nuance regresses silently:
          (A) revoking only the node cert -> node still recovers healthy
          (B) revoking both certs -> node never recovers, stays excluded
        """
        servers = self.cluster.servers[:self.nodes_init]
        master, node_b, node_c = servers[0], servers[1], servers[2]

        self.log.info(
            "Enabling n2n encryption + mutual-TLS client cert verification "
            "on all 3 nodes"
        )
        self._enable_n2n_encryption(servers, level="all")
        # Required -- without this, the accept side of a cb_dist connection
        # uses verify_none and never even requests a peer certificate, so
        # nodeToNode CRL policy has no effect on that direction at all
        # (dev-confirmed root cause of an earlier false "accept-side bypass"
        # report). _enable_n2n_encryption only turns on n2n encryption
        # itself; this is a separate setting.
        for server in servers:
            self.crl_utils.set_client_cert_verification(server, True)
        filename = "n2n_dual_cert_enforcement.pem"
        try:
            self._test_crl_n2n_dual_certificate_enforcement_body(
                servers, master, node_b, node_c, filename,
            )
        finally:
            # Always attempt these, even if an assertion above failed
            # partway through -- confirmed live this session that a
            # mid-test failure here left a custom CA-signed cert deployed
            # on a node while CRLBase.tearDown()'s own cleanup untrusted
            # that same CA, corrupting the pool for the *next* test run
            # ("Unknown CA" on its own cluster rebuild). Each step is
            # independently best-effort so one failing doesn't block the
            # rest, matching CRLBase.tearDown()'s own established pattern.
            try:
                self.crl_utils.revoke_and_upload(
                    self.rest, self.ca_cert, self.ca_key, [], filename, crl_number=99,
                )
                self.crl_utils.reload_crl(self.rest)
            except Exception as exc:
                self.log.warning(f"Best-effort final CRL restore failed: {exc}")
            for server in servers:
                try:
                    self.crl_utils.set_client_cert_verification(server, False)
                except Exception as exc:
                    self.log.warning(
                        f"Best-effort clientCertVerification disable failed "
                        f"on {server.ip}: {exc}"
                    )
            try:
                # Resets certs so cleanup_trusted_cas() can't strand a node
                # on this CA. Waits for all nodes healthy first (MB-61591),
                # since this runs right after this test's own restarts.
                self.crl_utils.regenerate_cluster_certificate_when_healthy(
                    self.rest, log=self.log
                )
            except Exception as exc:
                self.log.warning(f"Best-effort certificate regeneration failed: {exc}")
            try:
                self._disable_n2n_encryption(servers)
            except Exception as exc:
                self.log.warning(f"Best-effort n2n encryption disable failed: {exc}")

    def _test_crl_n2n_dual_certificate_enforcement_body(
        self, servers, master, node_b, node_c, filename,
    ):
        """The actual test flow, factored out of
        test_crl_n2n_dual_certificate_enforcement so that method's
        try/finally can guarantee cleanup runs regardless of where an
        assertion here fails."""
        # -- OOTB cluster-CA exemption: not a special-cased path, just
        # genuinely valid against the cluster's own auto-generated CRL.
        # One diagnostics/validate call checks every node's certs -- no
        # restart or handshake needed. --
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Require", "clientAuth": "Disabled"},
        )
        self.assertTrue(status, f"Failed to set nodeToNode=Require for OOTB check: {content}")
        status, content = self.crl_utils.diagnostics_validate(self.rest)
        self.assertTrue(status, f"OOTB diagnostics/validate failed: {content}")
        self.assertTrue(
            content.get("usingClusterCertificates"),
            f"Expected usingClusterCertificates=true: {content}",
        )
        self.assertTrue(
            content.get("allAllowed"),
            f"OOTB certs should all be allowed under Require: {content}",
        )
        self.assertEqual(content.get("disallowed"), [])
        cert_types = {r["certificateType"] for r in content["results"]}
        self.assertIn("node_cert", cert_types)
        self.assertIn("client_cert", cert_types)
        self.log.info(
            "OOTB cluster-CA exemption confirmed: every node's own "
            "OOTB client_cert+node_cert allowed under nodeToNode=Require, "
            "via the cluster's own auto-generated CRL"
        )
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Disabled", "clientAuth": "Disabled"},
        )
        self.assertTrue(status, f"Failed to reset nodeToNode=Disabled: {content}")

        # CA trust is genuinely cluster-wide (chronicle-replicated) -- one
        # call against master reaches every existing member, no per-node
        # loop needed (all 3 are already cluster members via nodes_init=3).
        self._trust_ca_on_cluster(self.ca_cert)

        node_serials = {}
        client_serials = {}
        for server in servers:
            node_cert, node_key, node_serial = self.crl_utils.generate_leaf_cert(
                self.ca_cert, self.ca_key, cn=server.ip, dns_names=[server.ip],
                extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH],
            )
            self._deploy_node_cert(server, node_cert, node_key)
            node_serials[server.ip] = node_serial

            client_cert, client_key, client_serial = self.crl_utils.generate_leaf_cert(
                self.ca_cert, self.ca_key, cn=f"ns_1@{server.ip}",
                extended_key_usage=[ExtendedKeyUsageOID.CLIENT_AUTH],
                email_names=[f"{server.ip.replace('.', '-')}@internal.couchbase.com"],
            )
            self._deploy_client_cert(server, client_cert, client_key)
            client_serials[server.ip] = client_serial
        self.log.info(
            f"Deployed node+client certs on all 3 nodes: "
            f"node_serials={node_serials}, client_serials={client_serials}"
        )

        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [], filename, crl_number=1,
        )
        self.assertTrue(status, f"Baseline (non-revoking) CRL upload failed: {content}")
        self._track_uploaded_file(filename)
        self.crl_utils.reload_crl(self.rest)

        # nodeToNode=Require must only be set *after* a covering CRL exists
        # -- setting it first correctly fails closed on every inter-node
        # connection (no applicable CRL yet for the just-deployed certs)
        # and self-locks the cluster (chronicle loses quorum). Confirmed
        # the hard way manually this session.
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Require", "clientAuth": "Disabled"},
        )
        self.assertTrue(status, f"Failed to set nodeToNode=Require: {content}")

        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=30),
            "Baseline: node C should be healthy/active before any revocation",
        )
        self.log.info("Baseline confirmed: all 3 nodes healthy under nodeToNode=Require")

        # -- Sub-case A: revoke ONLY node C's node cert. --
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key,
            [node_serials[node_c.ip]], filename, crl_number=2,
        )
        self.assertTrue(status, f"Node-cert-only revocation upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)

        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()

        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=40),
            "Sub-case A: node C should still recover to healthy/active with "
            "only its node cert revoked (client cert still valid) -- if "
            "this now fails, MB-73726's resolution may need re-checking",
        )
        self.assertTrue(
            self._n2n_node_healthy_active(master, node_b.ip),
            "Node B (never revoked) should have stayed healthy throughout sub-case A",
        )
        self.log.info(
            "Sub-case A confirmed: node-cert-only revocation does not "
            "fence the node out (client cert still valid)"
        )

        # -- The internal HTTPS path (menelaus_rest:json_request_hilevel,
        # used for ordinary node-to-node REST calls) is a genuinely
        # different mechanism from cb_dist -- no dual-certificate/
        # simultaneous-connect nuance, just an ordinary client verifying a
        # server's cert. So unlike cb_dist above, a revoked NODE cert alone
        # is expected to fence THIS path immediately, even while the same
        # node stays reachable over cb_dist. If this ever starts passing
        # (i.e. becomes reachable), the two mechanisms would have quietly
        # converged and this assertion should be revisited.
        self.assertFalse(
            self._internal_https_reachable(self.rest, node_c.ip, self.MGMT_PORT),
            "Sub-case A: the internal HTTPS path should already reject "
            "node C on its revoked node cert alone, independent of "
            "cb_dist's own dual-certificate leniency",
        )
        self.log.info(
            "Sub-case A: internal HTTPS path correctly rejects node C on "
            "the node-cert-only revocation, even though cb_dist doesn't -- "
            "confirms these are independently-enforced mechanisms"
        )

        # -- Sub-case B: revoke node C's client cert too -- both now
        # revoked. This is the real "Require correctly fences a
        # fully-revoked node" contract. --
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key,
            [node_serials[node_c.ip], client_serials[node_c.ip]], filename, crl_number=3,
        )
        self.assertTrue(status, f"Both-certs revocation upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)

        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()

        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            if self._n2n_node_healthy_active(master, node_c.ip):
                self.fail(
                    "Sub-case B: node C reached healthy/active despite BOTH "
                    "certs being revoked -- nodeToNode=Require failed to "
                    "fence it out (this would be a real regression of "
                    "MB-73726's resolution)"
                )
            time.sleep(2)
        self.assertTrue(
            self._n2n_node_healthy_active(master, node_b.ip),
            "Node B (never revoked) should have stayed healthy throughout sub-case B too",
        )
        self.log.info(
            "Sub-case B confirmed: node C never recovered with both certs "
            "revoked -- Require correctly fenced it out"
        )

        # -- The internal HTTPS path must stay fenced too, for the same
        # revoked node cert that already fences it (the client cert
        # revocation added in this sub-case is irrelevant to this
        # particular path -- it isn't the one being verified here).
        self.assertFalse(
            self._internal_https_reachable(self.rest, node_c.ip, self.MGMT_PORT),
            "Sub-case B: the internal HTTPS path should still reject node "
            "C with its node cert revoked",
        )
        self.log.info(
            "Sub-case B: internal HTTPS path still correctly rejects node C"
        )

        # -- Server-cert direction in isolation (verify_server_cert/3): A/B
        # above only see the combined race outcome. crlsValidate calls the
        # same verify_chain/2 logic directly, no handshake or race. --
        server_cert, _, server_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, "n2nServerDirectionLeaf",
            extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH],
        )
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(server_cert)], "nodeToNode",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        self.assertEqual(content["statuses"][0]["status"], "valid")

        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [server_serial], filename, crl_number=4,
        )
        self.assertTrue(status, f"Server-direction revoking CRL upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(server_cert)], "nodeToNode",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        self.assertEqual(content["statuses"][0]["status"], "revoked")
        self.log.info(
            "Server-cert direction in isolation: valid before revocation, "
            "revoked after, checked directly via crlsValidate with no "
            "handshake or race involved"
        )

        # A cert whose issuer never had a CRL published at all is
        # "undetermined" -- a dedicated CA is required here, not
        # self.ca_cert, which already has an active CRL for this scope;
        # reusing it would match by issuer name and resolve valid
        # (ns_server's own reference suite calls this out explicitly).
        no_crl_ca_cert, no_crl_ca_key = self.crl_utils.generate_ca("N2NServerDirectionNoCRLCA")
        self._trust_ca_on_cluster(no_crl_ca_cert)
        missing_cert, _, _ = self.crl_utils.generate_leaf_cert(
            no_crl_ca_cert, no_crl_ca_key, "n2nServerDirectionMissingCrl",
            extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH],
        )
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(missing_cert)], "nodeToNode",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        self.assertEqual(content["statuses"][0]["status"], "undetermined")
        self.log.info("Server-cert direction: a CA with no published CRL is undetermined")

        # An expired CRL for the same CA -- distinct undetermined cause,
        # distinct details text. An already-expired CRL is rejected at
        # upload by default, so allow_expired_crls is briefly enabled.
        status, _ = self.crl_utils.set_allow_expired_crls(self.rest, True)
        self.assertTrue(status, "Failed to enable allow_expired_crls")
        try:
            status, content = self.crl_utils.upload_file(
                self.rest, "n2n_server_direction_expired.pem",
                self.crl_utils.build_crl(no_crl_ca_cert, no_crl_ca_key, crl_number=1, expired=True),
            )
            self.assertTrue(status, f"Expired CRL upload failed: {content}")
            self._track_uploaded_file("n2n_server_direction_expired.pem")
        finally:
            self.crl_utils.set_allow_expired_crls(self.rest, False)
        self.crl_utils.reload_crl(self.rest)
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(missing_cert)], "nodeToNode",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        result = content["statuses"][0]
        self.assertEqual(result["status"], "undetermined")
        self.log.info(
            f"Server-cert direction: an expired CRL is undetermined too, "
            f"with distinguishing details: {result.get('details')}"
        )

        # nodeToNode=Disabled short-circuits to valid regardless of
        # revocation status -- reusing the already-revoked server_cert
        # from above proves this isn't just "nothing was checked yet".
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Disabled", "clientAuth": "Disabled"},
        )
        self.assertTrue(status, f"Failed to set nodeToNode=Disabled: {content}")
        status, content = self.crl_utils.cbauth_crls_validate(
            self.rest, [self.crl_utils.cert_to_der_b64(server_cert)], "nodeToNode",
        )
        self.assertTrue(status, f"crlsValidate failed: {content}")
        self.assertEqual(
            content["statuses"][0]["status"], "valid",
            "nodeToNode=Disabled should short-circuit to valid even for an "
            "already-revoked cert",
        )
        self.log.info("Server-cert direction: nodeToNode=Disabled short-circuits to valid")
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Require", "clientAuth": "Disabled"},
        )
        self.assertTrue(status, f"Failed to restore nodeToNode=Require: {content}")

        # -- Teardown: restore node C so the pool is left clean for later
        # tests in the same run. --
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [], filename, crl_number=4,
        )
        self.assertTrue(status, f"Restoration (non-revoking) CRL upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()
        # This revoke/un-revoke/restart-with-no-delay sequence is MB-73852's
        # shape (fixed by 283ed90d3+39408be31); 90s replaces the old 300s
        # tolerance now that 6/6 live attempts recovered in 20.8-23.9s.
        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=90),
            "Teardown: node C failed to rejoin after restoring its certs "
            "-- pool may be left in a bad state for later tests",
        )
        self.assertTrue(
            self._internal_https_reachable(self.rest, node_c.ip, self.MGMT_PORT),
            "Teardown: the internal HTTPS path to node C should also "
            "recover once its certs are restored",
        )
        self.log.info("Teardown: internal HTTPS path to node C recovered")

        # -- Sub-case D: ccv=false only disables the accept-side ssl_dist_opts
        # (code-level, per cb_dist.erl -- confirmed by sub-case C the
        # connector-side check itself doesn't care about ccv). But
        # verify_none skips ALL peer-cert checking there, and Couchbase's
        # own mesh redials aggressively enough that node C's own outbound
        # reconnect always wins the race regardless of which cert was
        # revoked -- confirmed via two live methods. So both halves below
        # observe the same "still connects" outcome. --
        for server in servers:
            self.crl_utils.set_client_cert_verification(server, False)
        self.log.info("Sub-case D: clientCertVerification disabled on all 3 nodes")

        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key,
            [client_serials[node_c.ip]], filename, crl_number=5,
        )
        self.assertTrue(status, f"Client-cert-only revocation upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()
        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=40),
            "Sub-case D: with clientCertVerification=false, revoking only "
            "node C's CLIENT cert should NOT fence it -- the accept-side "
            "check that would have caught this is inert",
        )
        self.log.info(
            "Sub-case D (client-cert half): confirmed inert -- node C "
            "recovered despite its revoked client cert"
        )

        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key,
            [node_serials[node_c.ip]], filename, crl_number=6,
        )
        self.assertTrue(status, f"Node-cert-only revocation upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        # Forcing master into the connector role still doesn't fence C --
        # confirmed via two live methods (see comment above this sub-case).
        self._wait_n2n_reconnected(master, node_c, expect_connected=True, timeout=30)
        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=40),
            "Sub-case D: with clientCertVerification=false, revoking only "
            "node C's NODE cert should also fail to fence it -- C's own "
            "outbound reconnect (using its still-valid client cert) is "
            "accepted unconditionally by any ccv=false peer",
        )
        self.log.info(
            "Sub-case D (node-cert half): confirmed also inert in practice "
            "-- node C reconnects regardless of which single cert is "
            "revoked once clientCertVerification=false is set anywhere in "
            "the mesh, masking the connector-side check's code-level "
            "asymmetry (see sub-case C for that check verified in isolation)"
        )

        # Restore node C and clientCertVerification before sub-case E.
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [], filename, crl_number=7,
        )
        self.assertTrue(status, f"Sub-case D restoration CRL upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        for server in servers:
            self.crl_utils.set_client_cert_verification(server, True)
        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()
        # Same MB-73852 shape as the teardown above -- see that comment.
        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=90),
            "Sub-case D teardown: node C failed to rejoin after restoring "
            "its certs and clientCertVerification",
        )
        self.log.info("Sub-case D teardown: node C rejoined with clientCertVerification restored")

        # -- Sub-case E: Permissive stays connected for a missing/expired
        # CRL. Needs a dedicated, never-reused CA -- reusing self.ca_cert
        # would match its already-loaded CRL and resolve valid instead. --
        permissive_ca_cert, permissive_ca_key = self.crl_utils.generate_ca("N2NPermissiveCA")
        self._trust_ca_on_cluster(permissive_ca_cert)

        # Permissive must be set before deploying certs from a CRL-less CA
        # -- deploy_node_cert's own reload self-tests against whichever
        # policy is active, and Require (still active) fails it closed.
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Permissive", "clientAuth": "Disabled"},
        )
        self.assertTrue(status, f"Failed to set nodeToNode=Permissive: {content}")

        permissive_node_cert, permissive_node_key, permissive_node_serial = (
            self.crl_utils.generate_leaf_cert(
                permissive_ca_cert, permissive_ca_key, cn=node_c.ip, dns_names=[node_c.ip],
                extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH],
            )
        )
        self._deploy_node_cert(node_c, permissive_node_cert, permissive_node_key)
        permissive_client_cert, permissive_client_key, _ = self.crl_utils.generate_leaf_cert(
            permissive_ca_cert, permissive_ca_key, cn=f"ns_1@{node_c.ip}",
            extended_key_usage=[ExtendedKeyUsageOID.CLIENT_AUTH],
            email_names=[f"{node_c.ip.replace('.', '-')}@internal.couchbase.com"],
        )
        self._deploy_client_cert(node_c, permissive_client_cert, permissive_client_key)

        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()
        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=60),
            "Sub-case E: node C on a CA with NO published CRL should stay "
            "connected under nodeToNode=Permissive",
        )
        self.log.info(
            "Sub-case E (missing CRL): confirmed connected under Permissive"
        )

        # Now an expired CRL for the same CA -- rejected at upload by
        # default, briefly allowed for this sub-case only.
        status, _ = self.crl_utils.set_allow_expired_crls(self.rest, True)
        self.assertTrue(status, "Failed to enable allow_expired_crls")
        try:
            status, content = self.crl_utils.upload_file(
                self.rest, "n2n_permissive_expired.pem",
                self.crl_utils.build_crl(
                    permissive_ca_cert, permissive_ca_key, crl_number=1, expired=True,
                ),
            )
            self.assertTrue(status, f"Expired CRL upload failed: {content}")
            self._track_uploaded_file("n2n_permissive_expired.pem")
        finally:
            self.crl_utils.set_allow_expired_crls(self.rest, False)
        self.crl_utils.reload_crl(self.rest)
        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()
        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=60),
            "Sub-case E: node C on a CA with only an EXPIRED CRL should "
            "still stay connected under nodeToNode=Permissive",
        )
        self.log.info(
            "Sub-case E (expired CRL): confirmed still connected under "
            "Permissive -- both missing and expired CRLs are treated as "
            "'no relevant CRL' and fail open, as designed"
        )

        # -- Teardown: restore node C to self.ca_cert-signed certs so the
        # pool is left clean, matching the state after the D-teardown above.
        self._trust_ca_on_cluster(self.ca_cert)
        node_c_cert, node_c_key, node_c_serial = self.crl_utils.generate_leaf_cert(
            self.ca_cert, self.ca_key, cn=node_c.ip, dns_names=[node_c.ip],
            extended_key_usage=[ExtendedKeyUsageOID.SERVER_AUTH],
        )
        self._deploy_node_cert(node_c, node_c_cert, node_c_key)
        node_c_client_cert, node_c_client_key, node_c_client_serial = (
            self.crl_utils.generate_leaf_cert(
                self.ca_cert, self.ca_key, cn=f"ns_1@{node_c.ip}",
                extended_key_usage=[ExtendedKeyUsageOID.CLIENT_AUTH],
                email_names=[f"{node_c.ip.replace('.', '-')}@internal.couchbase.com"],
            )
        )
        self._deploy_client_cert(node_c, node_c_client_cert, node_c_client_key)
        status, content = self.crl_utils.set_settings(
            self.rest, policyPerScope={"nodeToNode": "Require", "clientAuth": "Disabled"},
        )
        self.assertTrue(status, f"Failed to restore nodeToNode=Require: {content}")
        status, content = self.crl_utils.revoke_and_upload(
            self.rest, self.ca_cert, self.ca_key, [], filename, crl_number=8,
        )
        self.assertTrue(status, f"Final restoration CRL upload failed: {content}")
        self.crl_utils.reload_crl(self.rest)
        shell = RemoteMachineShellConnection(node_c)
        try:
            shell.stop_couchbase()
            shell.start_couchbase()
        finally:
            shell.disconnect()
        # Same MB-73852 shape again -- see the first teardown's comment.
        self.assertTrue(
            self._n2n_wait_for_healthy_active(master, node_c.ip, timeout=90),
            "Sub-case E teardown: node C failed to rejoin on self.ca_cert-signed "
            "certs -- pool may be left in a bad state for later tests",
        )
        self.log.info("Sub-case E teardown: node C rejoined on self.ca_cert-signed certs")
