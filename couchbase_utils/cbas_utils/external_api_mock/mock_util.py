"""Lifecycle helper that tests use to run the external API mock server."""

import ipaddress
import os
import shutil
import socket
import tempfile
import time

from .certs import generate_cert_bundle
from .client import MockServerClient
from .server import MockServer


class ExternalApiMockUtil:
    """Starts the mock, hands out a client, and cleans up.

    By default the mock runs inside this process on the runner's address. When
    the cluster nodes cannot route back to the runner (for example the runner
    is on a VPN), pass ``remote_server`` to ``start`` and the mock runs on that
    lab host instead, started over SSH. The remote host must not be a node of
    the cluster under test: Analytics refuses calls to its own cluster.
    """

    REMOTE_DIR = "/tmp/external_api_mock"
    REMOTE_READY_TIMEOUT = 30

    def __init__(self, log, host_ip=None, http_port=8080, redirect_port=8081, https_port=8443, mismatch_port=8444):
        self.log = log
        self.host_ip = host_ip
        self.requested_ports = {
            "http": http_port,
            "redirect": redirect_port,
            "https": https_port,
            "https_mismatch": mismatch_port,
        }
        self.server = None
        self.client = None
        self.certs = None
        self.ports = {}
        self.remote_server = None
        self._cert_dir = None

    @staticmethod
    def detect_runner_ip(target_ip=None):
        """IP of the interface this runner uses to reach ``target_ip``.

        A UDP connect sends no packets; it only asks the kernel which local
        address would be used, which is the address the cluster nodes can
        reach the runner on.
        """
        probe = target_ip or "192.0.2.1"
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.connect((probe, 9))
                return sock.getsockname()[0]
        except OSError as err:
            raise RuntimeError(
                f"Cannot work out the runner address towards {probe} ({err}). Pass mock_host_ip explicitly."
            ) from err

    def start(self, target_ip=None, remote_server=None):
        """Generate certs and start all four listeners.

        :param target_ip: a cluster node IP, used to pick the runner address
            when ``host_ip`` was not given (local mode).
        :param remote_server: a TAF server object to run the mock on instead of
            in this process. Its IP becomes the mock address.
        """
        if self.server is not None or self.remote_server is not None:
            raise RuntimeError("mock server already started")
        if remote_server is not None:
            self.host_ip = remote_server.ip
        elif not self.host_ip:
            self.host_ip = self.detect_runner_ip(target_ip)
        if ipaddress.ip_address(self.host_ip).is_loopback:
            raise ValueError(
                f"mock host {self.host_ip} is loopback; cluster nodes cannot "
                "reach it. Pass a routable address as mock_host_ip."
            )
        self._cert_dir = tempfile.mkdtemp(prefix="external_api_mock_")
        self.certs = generate_cert_bundle(self._cert_dir, self.host_ip)
        try:
            if remote_server is not None:
                self._start_remote(remote_server)
            else:
                self._start_local()
        except Exception:
            self.stop()
            raise
        self.client = MockServerClient(
            self.host_ip,
            self.ports,
            valid_cert_path=self.certs.valid_cert_path,
            mismatch_cert_path=self.certs.mismatch_cert_path,
        )
        if remote_server is not None:
            self._wait_until_remote_ready()
        self.log.info(
            "External API mock listening on %s (%s): %s",
            self.host_ip,
            "remote" if remote_server else "runner",
            self.ports,
        )

    def _start_local(self):
        self.server = MockServer(
            self.host_ip,
            cert_bundle=self.certs,
            http_port=self.requested_ports["http"],
            redirect_port=self.requested_ports["redirect"],
            https_port=self.requested_ports["https"],
            mismatch_port=self.requested_ports["https_mismatch"],
        )
        self.server.start()
        self.ports = self.server.ports

    def _remote_run(self, shell, command):
        out, err = shell.execute_command(command)
        return "\n".join(out + err).strip()

    def _start_remote(self, server):
        """Copy server.py and the certs to ``server`` and start it there."""
        from shell_util.remote_connection import RemoteMachineShellConnection

        if 0 in self.requested_ports.values():
            raise ValueError("a remote mock needs fixed ports, not port 0")
        self.remote_server = server
        directory = self.REMOTE_DIR
        files = [
            os.path.join(os.path.dirname(__file__), "server.py"),
            self.certs.valid_cert_path,
            self.certs.valid_key_path,
            self.certs.mismatch_cert_path,
            self.certs.mismatch_key_path,
        ]
        ports = self.requested_ports
        shell = RemoteMachineShellConnection(server)
        try:
            version = self._remote_run(shell, "python3 -c 'import sys; print(sys.version_info >= (3, 7))'")
            if version.splitlines()[-1:] != ["True"]:
                raise RuntimeError(f"{server.ip} needs python3 >= 3.7 to run the mock (got: {version!r})")
            # [s] keeps pkill from matching its own command line.
            self._remote_run(shell, f"pkill -f '{directory}/[s]erver.py'; rm -rf {directory}; mkdir -p {directory}")
            for path in files:
                target = f"{directory}/{os.path.basename(path)}"
                if not shell.copy_file_local_to_remote(path, target):
                    raise RuntimeError(f"could not copy {path} to {server.ip}:{target}")
            self._remote_run(
                shell,
                f"setsid nohup python3 {directory}/server.py "
                f"--host {server.ip} --cert-dir {directory} "
                f"--http-port {ports['http']} --redirect-port {ports['redirect']} "
                f"--https-port {ports['https']} --mismatch-port {ports['https_mismatch']} "
                f"> {directory}/server.log 2>&1 < /dev/null &",
            )
        finally:
            shell.disconnect()
        self.ports = dict(ports)

    def _remote_log(self):
        from shell_util.remote_connection import RemoteMachineShellConnection

        shell = RemoteMachineShellConnection(self.remote_server)
        try:
            return self._remote_run(shell, f"tail -n 20 {self.REMOTE_DIR}/server.log")
        finally:
            shell.disconnect()

    def _wait_until_remote_ready(self):
        deadline = time.time() + self.REMOTE_READY_TIMEOUT
        error = None
        while time.time() < deadline:
            try:
                if self.client.get("/stats", timeout=5).status_code == 200:
                    return
            except Exception as err:
                error = err
            time.sleep(1)
        log = self._remote_log()
        self.stop()
        raise RuntimeError(
            f"the mock on {self.host_ip} did not answer from the runner within "
            f"{self.REMOTE_READY_TIMEOUT}s ({error}). Remote server.log:\n{log}"
        )

    def stop(self):
        """Stop the mock, delete the cert files and check the ports are free. Safe to call twice."""
        was_running = self.server is not None or self.remote_server is not None
        remote = self.remote_server
        if self.server is not None:
            self.server.stop()
        self.server = None
        if self.remote_server is not None:
            from shell_util.remote_connection import RemoteMachineShellConnection

            shell = RemoteMachineShellConnection(self.remote_server)
            try:
                self._remote_run(shell, f"pkill -f '{self.REMOTE_DIR}/[s]erver.py'; rm -rf {self.REMOTE_DIR}")
            finally:
                shell.disconnect()
            self.remote_server = None
        if self._cert_dir:
            shutil.rmtree(self._cert_dir, ignore_errors=True)
            self._cert_dir = None
        if was_running:
            self._verify_stopped(remote)

    def _wait_ports_free(self, seconds):
        deadline = time.time() + seconds
        bound = self.ports_still_bound()
        while bound and time.time() < deadline:
            time.sleep(0.5)
            bound = self.ports_still_bound()
        return bound

    def _verify_stopped(self, remote):
        """Check no mock port still listens; kill -9 a remote one once, then raise if it is still up."""
        bound = self._wait_ports_free(5)
        if bound and remote is not None:
            self.log.warning("External API mock on %s still listening %s, killing it with -9", self.host_ip, bound)
            from shell_util.remote_connection import RemoteMachineShellConnection

            shell = RemoteMachineShellConnection(remote)
            try:
                self._remote_run(shell, f"pkill -9 -f '{self.REMOTE_DIR}/[s]erver.py'")
            finally:
                shell.disconnect()
            bound = self._wait_ports_free(5)
        if bound:
            raise RuntimeError(f"External API mock on {self.host_ip} is NOT stopped, still listening: {bound}")
        self.log.info("External API mock on %s stopped, no port is listening", self.host_ip)

    @property
    def ca_pem(self):
        """PEM for an HTTP link's ``certificate`` field (the valid cert)."""
        return self.certs.valid_pem

    def ports_still_bound(self):
        """Requested ports that still accept connections on the mock host."""
        bound = []
        for name, port in self.requested_ports.items():
            if port == 0:
                continue
            try:
                socket.create_connection((self.host_ip, port), timeout=1).close()
                bound.append((name, port))
            except OSError:
                pass
        return bound

    def check_reachable_from_node(self, node, listeners=None):
        """curl listeners from ``node`` over SSH (all of them by default).

        :param listeners: iterable of listener names to check
        :return: {listener: http status string, or the curl error text}
        """
        from shell_util.remote_connection import RemoteMachineShellConnection

        results = {}
        shell = RemoteMachineShellConnection(node)
        try:
            for name, port in self.ports.items():
                if listeners is not None and name not in listeners:
                    continue
                scheme = "https" if name.startswith("https") else "http"
                cmd = f"curl -s -k -o /dev/null -m 10 -w '%{{http_code}}' {scheme}://{self.host_ip}:{port}/stats"
                out, err = shell.execute_command(cmd)
                results[name] = out[0].strip() if out else "no output: " + " ".join(err)
        finally:
            shell.disconnect()
        return results
