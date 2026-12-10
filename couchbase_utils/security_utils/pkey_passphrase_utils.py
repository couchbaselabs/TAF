"""
Helpers for private key passphrase tests that TAF had no equivalent for:
encrypted keys, passphrase sources (a script, or a REST endpoint served on
the node) that a test can break and fix, loading a client cert whose key
needs a passphrase, and reading debug.log from a line onwards.

Built on the existing helpers: files are written with
jwt_utils.remote_write_file_b64, the REST endpoint is
jwt_utils.start_remote_http_server serving the passphrase file (as the CRL
suite serves CRLs), stopped with crl_utils.stop_process_on_port.
Certificates with unencrypted keys go through CRLUtils.deploy_node_cert /
deploy_client_cert, and clientCertAuth through CRLUtils.

Linux only. Every file a passphrase source reads lives under
<data dir>/scripts: ns_server runs with a private /tmp, so a file the test
writes to the node's /tmp is not the file ns_server sees.
"""

import re
import shlex
from datetime import datetime

import requests
from cryptography.hazmat.primitives import serialization
from shell_util.remote_connection import RemoteMachineShellConnection

from couchbase_utils.security_utils.crl_utils import (
    CRLUtils,
    stop_process_on_port,
)
from couchbase_utils.security_utils.jwt_utils import (
    remote_curl,
    remote_write_file_b64,
    start_remote_http_server,
)
from couchbase_utils.security_utils.x509_multiple_CA_util import x509main


class PkeyPassphraseUtils:
    MGMT_PORT = 8091
    VAR_LIB_DIR = x509main.LININSTALLPATH
    SCRIPTS_DIR = VAR_LIB_DIR + x509main.SCRIPTSPATH
    INBOX_DIR = VAR_LIB_DIR + x509main.CHAINFILEPATH
    DEBUG_LOG = VAR_LIB_DIR + "logs/debug.log"

    CLIENT_CHAIN_FILE = "client_chain.pem"
    CLIENT_KEY_FILE = "client_pkey.key"

    # The passphrase file sits alone in its directory, which is what the
    # REST endpoint serves: GET /pass -> its content, 404 once removed.
    PASS_DIR = SCRIPTS_DIR + "pkey_pass"
    PASS_FILE = PASS_DIR + "/pass"
    PASS_SCRIPT = SCRIPTS_DIR + "pkey_pass.sh"
    HTTP_SERVER_LOG = "/tmp/taf_pkey_pass_httpserver.log"

    @staticmethod
    def encrypted_key_pem(key, passphrase):
        """PKCS#8 PEM of `key`, encrypted with `passphrase`."""
        return key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.BestAvailableEncryption(
                passphrase.encode()),
        )

    # ── files on the node ───────────────────────────────────────────────────

    @staticmethod
    def _write_remote(shell, path, content, mode):
        """remote_write_file_b64 (exact bytes, no newline added: a REST
        passphrase is used as served), then owned by couchbase."""
        remote_write_file_b64(shell, path, content)
        quoted = shlex.quote(path)
        shell.execute_command(
            f"chmod {mode} {quoted} && chown couchbase:couchbase {quoted}")

    @classmethod
    def set_passphrase_file(cls, server, value):
        """Write `value` to the file every passphrase source reads; None
        removes it, which makes the script exit non-zero and the REST
        endpoint answer 404. Returns the node's time right after the change,
        to compare with its log timestamps."""
        shell = RemoteMachineShellConnection(server)
        try:
            if value is None:
                shell.execute_command(f"rm -f {cls.PASS_FILE}")
            else:
                cls._write_remote(shell, cls.PASS_FILE, value, mode="600")
            output, _ = shell.execute_command(
                "date +%Y-%m-%dT%H:%M:%S.%3N%:z")
        finally:
            shell.disconnect()
        return datetime.fromisoformat(output[0].strip())

    @classmethod
    def install_passphrase_script(cls, server):
        """A passphrase script that prints the passphrase file. Returns its
        path, as the server is to be given it."""
        shell = RemoteMachineShellConnection(server)
        try:
            cls._write_remote(shell, cls.PASS_SCRIPT,
                              f"#!/bin/sh\nexec cat {cls.PASS_FILE}\n",
                              mode="755")
        finally:
            shell.disconnect()
        return cls.PASS_SCRIPT

    @classmethod
    def start_passphrase_endpoint(cls, server, port):
        """Serve the passphrase file on 127.0.0.1:`port` of the node.
        Returns its URL."""
        url = f"http://127.0.0.1:{port}/pass"
        shell = RemoteMachineShellConnection(server)
        try:
            _, listen_diag, _ = start_remote_http_server(
                shell, port=port, directory=cls.PASS_DIR, bind="127.0.0.1",
                log_path=cls.HTTP_SERVER_LOG)
            code, _, err = remote_curl(shell, url)
        finally:
            shell.disconnect()
        # Up when it answers at all: 200, or 404 without the file.
        if code not in ("200", "404"):
            raise Exception(
                f"{server.ip}: passphrase endpoint {url} not answering "
                f"(http {code!r}, {err}); python3 on the node and port "
                f"{port} free (mock_rest_port) are needed. {listen_diag}")
        return url

    @staticmethod
    def stop_passphrase_endpoint(server, port):
        shell = RemoteMachineShellConnection(server)
        try:
            stop_process_on_port(shell, port)
        finally:
            shell.disconnect()

    @classmethod
    def remove_inbox_files(cls, server):
        """The cert/key files deploy_* and load_client_cert leave in the
        inbox."""
        shell = RemoteMachineShellConnection(server)
        try:
            shell.execute_command(
                "rm -f " + " ".join(f"{cls.INBOX_DIR}/{name}" for name in (
                    "chain.pem", "pkey.key", cls.CLIENT_CHAIN_FILE,
                    cls.CLIENT_KEY_FILE)))
        finally:
            shell.disconnect()

    # ── passphrase settings (privateKeyPassphrase bodies) ───────────────────

    @staticmethod
    def script_passphrase(path, timeout=5000):
        return {"type": "script", "path": path, "trim": True,
                "timeout": timeout}

    @staticmethod
    def rest_passphrase(url, timeout=5000):
        return {"type": "rest", "url": url, "timeout": timeout}

    @staticmethod
    def plain_passphrase(password):
        return {"type": "plain", "password": password}

    # ── REST with no RestConnection / CRLUtils equivalent ───────────────────

    @classmethod
    def _url(cls, server, path):
        return f"http://{server.ip}:{cls.MGMT_PORT}{path}"

    @staticmethod
    def _auth(server):
        return server.rest_username, server.rest_password

    @classmethod
    def reload_client_cert(cls, server, passphrase, timeout=60):
        """POST /node/controller/reloadClientCertificate with a
        privateKeyPassphrase body (CRLUtils.deploy_client_cert sends none, so
        it can't load an encrypted key). Returns the response."""
        return requests.post(
            cls._url(server, "/node/controller/reloadClientCertificate"),
            auth=cls._auth(server),
            json={"privateKeyPassphrase": passphrase}, timeout=timeout)

    @classmethod
    def load_client_cert(cls, server, cert, key_pem, passphrase):
        """Put the client cert and its encrypted key in the inbox, then
        reload_client_cert. Returns the response."""
        shell = RemoteMachineShellConnection(server)
        try:
            for name, data in ((cls.CLIENT_CHAIN_FILE,
                                CRLUtils.chain_to_pem(cert)),
                               (cls.CLIENT_KEY_FILE, key_pem)):
                cls._write_remote(shell, f"{cls.INBOX_DIR}/{name}",
                                  data.decode(), mode="600")
        finally:
            shell.disconnect()
        return cls.reload_client_cert(server, passphrase)

    @classmethod
    def drop_uploaded_certs(cls, server, timeout=120):
        """POST /controller/regenerateCertificate?dropUploadedCertificates=
        true (RestConnection.regenerate_cluster_certificate takes no
        parameters): back to generated certificates on every node."""
        return requests.post(
            cls._url(server, "/controller/regenerateCertificate"
                             "?dropUploadedCertificates=true"),
            auth=cls._auth(server), timeout=timeout)

    # ── debug.log, read over one shell: polling with a new SSH session per
    #    read runs into sshd's session limits ───────────────────────────────

    @classmethod
    def log_position(cls, shell):
        """Where debug.log ends now, as (inode, line count), to read what is
        logged after it with log_lines_since."""
        output, _ = shell.execute_command(
            f"stat -c %i {cls.DEBUG_LOG}; wc -l < {cls.DEBUG_LOG}")
        try:
            return output[0].strip(), int(output[1].strip())
        except (IndexError, ValueError):
            return None, 0

    @classmethod
    def log_lines_since(cls, shell, position, patterns):
        """Lines of debug.log logged after `position` (from log_position)
        that contain any of `patterns` (fixed strings), oldest first. If the
        log was rotated since (other inode), the whole new file."""
        if isinstance(patterns, str):
            patterns = [patterns]
        grep_args = " ".join(f"-e {shlex.quote(p)}" for p in patterns)
        inode, lines = position
        now_inode, _ = cls.log_position(shell)
        start = lines + 1 if now_inode == inode else 1
        output, _ = shell.execute_command(
            f"tail -n +{start} {cls.DEBUG_LOG} | grep -F {grep_args} || true")
        return [line for line in output if line.strip()]

    @staticmethod
    def log_time(line):
        """The timestamp of an ns_server log line, e.g.
        "[ns_server:info,2026-12-09T03:32:05.860-08:00,..." -> datetime."""
        match = re.match(r"\[[^,]+,([^,]+),", line)
        return datetime.fromisoformat(match.group(1)) if match else None
