"""Thin client for the external API mock server's endpoints and control API."""

import requests


class MockServerClient:
    """Calls the mock over HTTP(S) and reads its log, stats and config.

    The session ignores proxy environment variables, since the mock sits on a
    private address that a corporate proxy could not reach.
    """

    def __init__(self, host, ports, valid_cert_path=None, mismatch_cert_path=None, timeout=60):
        self.host = host
        self.ports = ports
        self.valid_cert_path = valid_cert_path
        self.mismatch_cert_path = mismatch_cert_path
        self.timeout = timeout
        self.session = requests.Session()
        self.session.trust_env = False

    def url(self, path="/", listener="http"):
        scheme = "https" if listener.startswith("https") else "http"
        return f"{scheme}://{self.host}:{self.ports[listener]}{path}"

    def request(self, method, path, listener="http", **kwargs):
        kwargs.setdefault("timeout", self.timeout)
        if listener == "https":
            kwargs.setdefault("verify", self.valid_cert_path)
        elif listener == "https_mismatch":
            kwargs.setdefault("verify", self.mismatch_cert_path)
        return self.session.request(method, self.url(path, listener), **kwargs)

    def get(self, path, listener="http", **kwargs):
        return self.request("GET", path, listener, **kwargs)

    def post(self, path, listener="http", **kwargs):
        return self.request("POST", path, listener, **kwargs)

    # control API ---------------------------------------------------------
    def reset(self):
        response = self.post("/reset")
        response.raise_for_status()

    def set_config(self, **config):
        response = self.post("/config", json=config)
        response.raise_for_status()
        return response.json()

    def get_config(self):
        return self.get("/config").json()

    def get_stats(self, path=None):
        params = {"path": path} if path is not None else None
        return self.get("/stats", params=params).json()

    def get_log(self, path=None, host=None, listener=None, method=None, since_seq=None, limit=None):
        params = {
            key: value
            for key, value in (
                ("path", path),
                ("host", host),
                ("listener", listener),
                ("method", method),
                ("since_seq", since_seq),
                ("limit", limit),
            )
            if value is not None
        }
        return self.get("/log", params=params).json()["entries"]

    @staticmethod
    def header(entry, name):
        """Case-insensitive header lookup on a log entry or echo response."""
        for key, value in entry["headers"].items():
            if key.lower() == name.lower():
                return value
        return None
