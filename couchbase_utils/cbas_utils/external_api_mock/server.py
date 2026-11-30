"""Mock external HTTP API server for the Analytics External APIs test plan.

One process serves four listeners that share a single in-memory state
(request log, counters, runtime config, OAuth token state):

    http            plain HTTP, main listener            (default 8080)
    redirect        plain HTTP, redirect target          (default 8081)
    https           HTTPS, cert valid for the mock host  (default 8443)
    https_mismatch  HTTPS, cert for a different identity (default 8444)

Only the standard library is used, so the mock runs anywhere the framework
does. The control endpoints (/log, /stats, /reset, /config) are never
recorded in the log or the counters.

Can also be run standalone for debugging::

    python -m cbas_utils.external_api_mock.server --host 10.0.0.5

Or, on a host without this package or 'cryptography', as a plain script with
certs made elsewhere (this is how a remote mock is started)::

    python3 server.py --host 10.0.0.5 --cert-dir /tmp/external_api_mock
"""

import argparse
import base64
import binascii
import contextlib
import gzip
import json
import logging
import os
import re
import socket
import ssl
import struct
import tempfile
import threading
import time
import types
import uuid
import zlib
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import TCPServer
from urllib.parse import parse_qsl

logger = logging.getLogger("external_api_mock")

CONTROL_PATHS = frozenset(("/log", "/stats", "/reset", "/config"))
MAX_DELAY_MS = 120_000
MAX_PAYLOAD_BYTES = 2 * 1024**3
MAX_ARRAY_ITEMS = 5_000_000
STREAM_CHUNK = 64 * 1024
REDIRECT_CODES = (301, 302, 303, 307, 308)

STR_CONFIG_KEYS = (
    "bearer_token",
    "basic_user",
    "basic_password",
    "api_key",
    "api_key_header",
    "anthropic_version",
    "oauth_client_id",
    "oauth_client_secret",
    "bad_value",
)
INT_CONFIG_KEYS = ("oauth_expires_in", "oauth_401_count")


def _payload_chunks(size):
    """Yield bytes totalling ``size``, shaped as a JSON string literal."""
    if size < 2:
        yield b"x" * size
        return
    yield b'"'
    remaining = size - 2
    block = b"a" * STREAM_CHUNK
    while remaining > 0:
        take = min(remaining, STREAM_CHUNK)
        yield block[:take]
        remaining -= take
    yield b'"'


class MockState:
    """Everything the mock remembers. Cleared by POST /reset."""

    def __init__(self):
        self.lock = threading.RLock()
        self.reset()

    def reset(self):
        with self.lock:
            self.log = []
            self.seq = 0
            self.total = 0
            self.by_path = {}
            self.by_listener = {}
            self.config = {}
            self.flaky = {}
            self.oauth_latest = None
            self.oauth_issued = 0
            self.oauth_forced_401 = 0

    def record(self, entry):
        with self.lock:
            self.seq += 1
            entry["seq"] = self.seq
            self.log.append(entry)
            self.total += 1
            self.by_path[entry["path"]] = self.by_path.get(entry["path"], 0) + 1
            name = entry["listener"]
            self.by_listener[name] = self.by_listener.get(name, 0) + 1

    def set_config(self, updates):
        """Apply a config update. Returns an error string or None."""
        for key in updates:
            if key not in STR_CONFIG_KEYS + INT_CONFIG_KEYS:
                return f"unknown config key: {key}"
        with self.lock:
            for key, value in updates.items():
                if value is None:
                    self.config.pop(key, None)
                    if key == "oauth_401_count":
                        self.oauth_forced_401 = 0
                    continue
                if key in INT_CONFIG_KEYS:
                    if isinstance(value, bool) or not isinstance(value, int):
                        return f"config key {key} must be an integer"
                    self.config[key] = value
                    if key == "oauth_401_count":
                        self.oauth_forced_401 = value
                else:
                    self.config[key] = str(value)
        return None

    def issue_token(self):
        with self.lock:
            self.oauth_issued += 1
            self.oauth_latest = f"mock-token-{self.oauth_issued}-{uuid.uuid4().hex[:8]}"
            return self.oauth_latest

    def consume_forced_401(self):
        with self.lock:
            if self.oauth_forced_401 > 0:
                self.oauth_forced_401 -= 1
                return True
            return False


class _MockHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, address, state, listener_name, ssl_context=None):
        self.state = state
        self.listener_name = listener_name
        self._active = set()
        self._active_lock = threading.Lock()
        super().__init__(address, _Handler)
        if ssl_context is not None:
            # Handshake runs lazily in the handler thread so a slow or
            # failing client cannot stall the accept loop.
            self.socket = ssl_context.wrap_socket(self.socket, server_side=True, do_handshake_on_connect=False)

    @property
    def port(self):
        return self.server_address[1]

    def server_bind(self):
        # HTTPServer.server_bind does a reverse-DNS lookup of the bind host.
        TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = host
        self.server_port = port

    def process_request(self, request, client_address):
        with self._active_lock:
            self._active.add(request)
        super().process_request(request, client_address)

    def shutdown_request(self, request):
        with self._active_lock:
            self._active.discard(request)
        super().shutdown_request(request)

    def close_active_connections(self):
        with self._active_lock:
            sockets = list(self._active)
            self._active.clear()
        for sock in sockets:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()

    def handle_error(self, request, client_address):
        # TLS aborts and mid-response resets are expected by the tests.
        logger.debug("connection error from %s", client_address, exc_info=True)


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "ExternalApiMock/1.0"
    timeout = 120

    _EXACT = {
        "/weather/now": "_weather",
        "/v1/messages": "_messages",
        "/bearer": "_bearer_endpoint",
        "/basic": "_basic_endpoint",
        "/apikey": "_apikey_endpoint",
        "/oauth/token": "_oauth_token",
        "/oauth/protected": "_oauth_protected",
        "/respond": "_respond",
        "/gzip": "_gzip",
        "/reset-mid": "_reset_mid",
        "/fail-on": "_fail_on",
        "/log": "_log",
        "/stats": "_stats",
        "/reset": "_reset",
        "/config": "_config",
    }
    _PATTERNS = (
        (re.compile(r"^/echo(?:/.*)?$"), "_echo"),
        (re.compile(r"^/status/(\d+)$"), "_status"),
        (re.compile(r"^/delay/(\d+)$"), "_delay"),
        (re.compile(r"^/flaky/([^/]+)/(\d+)/(\d+)$"), "_flaky"),
        (re.compile(r"^/retry-after/(\d+)$"), "_retry_after"),
        (re.compile(r"^/redirect/(\d+)$"), "_redirect"),
        (re.compile(r"^/big/(\d+)$"), "_big"),
        (re.compile(r"^/big-array/(\d+)$"), "_big_array"),
        (re.compile(r"^/gzip-bomb/(\d+)$"), "_gzip_bomb"),
    )

    def log_message(self, format, *args):
        return

    # ------------------------------------------------------------------
    # request plumbing
    # ------------------------------------------------------------------
    def _handle(self):
        self.req_path, _, self.req_query = self.path.partition("?")
        self.params = dict(parse_qsl(self.req_query, keep_blank_values=True))
        self.body = self._read_body()
        method_name, groups = self._route(self.req_path)
        if self.req_path not in CONTROL_PATHS:
            self.server.state.record(self._log_entry())
        if method_name is None:
            self._json(404, {"error": "not found", "path": self.req_path})
            return
        getattr(self, method_name)(*groups)

    def _route(self, path):
        name = self._EXACT.get(path)
        if name:
            return name, ()
        for pattern, name in self._PATTERNS:
            match = pattern.match(path)
            if match:
                return name, match.groups()
        return None, ()

    def _read_body(self):
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            chunks = []
            while True:
                line = self.rfile.readline(65537).strip()
                size = int(line.split(b";")[0] or b"0", 16)
                if size == 0:
                    while self.rfile.readline(65537).strip():
                        pass
                    break
                chunks.append(self.rfile.read(size))
                self.rfile.readline()
            return b"".join(chunks)
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length > 0 else b""

    def _headers_dict(self):
        result = {}
        for key, value in self.headers.items():
            result[key] = f"{result[key]}, {value}" if key in result else value
        return result

    def _log_entry(self):
        now = time.time()
        return {
            "seq": None,
            "time": now,
            "iso_time": datetime.fromtimestamp(now, timezone.utc).isoformat(),
            "listener": self.server.listener_name,
            "port": self.server.port,
            "method": self.command,
            "path": self.req_path,
            "query": self.req_query,
            "headers": self._headers_dict(),
            "source": self.client_address[0],
            "source_port": self.client_address[1],
            "body_length": len(self.body),
        }

    def _body_text(self):
        return self.body.decode("utf-8", errors="replace")

    def _body_json(self):
        try:
            return json.loads(self.body.decode("utf-8")) if self.body else None
        except ValueError:
            return None

    def _form(self):
        ctype = self.headers.get("Content-Type", "").lower()
        if "application/x-www-form-urlencoded" in ctype:
            return dict(parse_qsl(self._body_text(), keep_blank_values=True))
        return {}

    def _arg(self, name):
        """Argument from query string, JSON body or urlencoded form body."""
        if name in self.params:
            return self.params[name]
        data = self._body_json()
        if isinstance(data, dict) and name in data:
            return data[name]
        return self._form().get(name)

    # ------------------------------------------------------------------
    # response helpers
    # ------------------------------------------------------------------
    def _send(self, status, body=b"", ctype="application/json", headers=None, close=False):
        self.send_response(status)
        if ctype:
            self.send_header("Content-Type", ctype)
        bodyless = status in (204, 304) or 100 <= status < 200
        if not bodyless:
            self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        if close:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.end_headers()
        if self.command != "HEAD" and body and not bodyless:
            self.wfile.write(body)

    def _json(self, status, obj, headers=None):
        self._send(status, json.dumps(obj, default=str).encode(), headers=headers)

    def _send_stream(self, size, chunks, ctype="application/json", headers=None):
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(size))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            for chunk in chunks:
                self.wfile.write(chunk)

    def _unauthorized(self, scheme, reason):
        self._json(401, {"error": "unauthorized", "reason": reason}, headers={"WWW-Authenticate": scheme})

    def _echo_dict(self):
        return {
            "method": self.command,
            "path": self.req_path,
            "query": self.req_query,
            "headers": self._headers_dict(),
            "body": self._body_text(),
            "body_length": len(self.body),
            "content_type": self.headers.get("Content-Type"),
            "source": self.client_address[0],
            "listener": self.server.listener_name,
        }

    # ------------------------------------------------------------------
    # auth helpers
    # ------------------------------------------------------------------
    def _bearer(self):
        header = self.headers.get("Authorization", "")
        if header.lower().startswith("bearer "):
            return header[7:].strip() or None
        return None

    def _basic(self):
        header = self.headers.get("Authorization", "")
        if not header.lower().startswith("basic "):
            return None
        try:
            decoded = base64.b64decode(header[6:].strip()).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError):
            return None
        user, sep, password = decoded.partition(":")
        return (user, password) if sep else None

    def _bearer_ok(self):
        token = self._bearer()
        if token is None:
            return False
        expected = self.server.state.config.get("bearer_token")
        return expected is None or token == expected

    # ------------------------------------------------------------------
    # endpoints
    # ------------------------------------------------------------------
    def _echo(self):
        self._json(200, self._echo_dict())

    def _weather(self):
        if not self._bearer_ok():
            self._unauthorized("Bearer", "missing or invalid bearer token")
            return
        city = self._arg("city")
        if not city:
            self._json(400, {"error": "city is required"})
            return
        city = str(city)
        self._json(200, {"city": city, "temp": sum(map(ord, city)) % 40})

    def _messages(self):
        if self.command != "POST":
            self._json(405, {"error": "POST only"}, headers={"Allow": "POST"})
            return
        config = self.server.state.config
        key = self.headers.get("x-api-key")
        if not key or ("api_key" in config and key != config["api_key"]):
            self._unauthorized("x-api-key", "missing or invalid x-api-key")
            return
        version = self.headers.get("anthropic-version")
        if not version or ("anthropic_version" in config and version != config["anthropic_version"]):
            self._json(400, {"error": "missing or invalid anthropic-version"})
            return
        data = self._body_json()
        if not isinstance(data, dict):
            self._json(400, {"error": "body must be a JSON object"})
            return
        messages = data.get("messages") or []
        last = messages[-1].get("content", "") if messages and isinstance(messages[-1], dict) else ""
        if isinstance(last, list):
            last = " ".join(b.get("text", "") for b in last if isinstance(b, dict))
        self._json(
            200,
            {
                "id": f"msg_{uuid.uuid4().hex[:12]}",
                "type": "message",
                "role": "assistant",
                "model": data.get("model", "mock"),
                "content": [{"type": "text", "text": f"echo: {last}"}],
            },
        )

    def _echo_or_401(self, ok, scheme, reason):
        if ok:
            self._json(200, self._echo_dict())
        else:
            self._unauthorized(scheme, reason)

    def _bearer_endpoint(self):
        self._echo_or_401(self._bearer_ok(), "Bearer", "missing or invalid bearer token")

    def _basic_endpoint(self):
        creds = self._basic()
        config = self.server.state.config
        ok = creds is not None
        if ok and "basic_user" in config:
            ok = creds == (config["basic_user"], config.get("basic_password", ""))
        self._echo_or_401(ok, 'Basic realm="mock"', "missing or invalid basic credentials")

    def _apikey_endpoint(self):
        config = self.server.state.config
        header = config.get("api_key_header", "x-api-key")
        key = self.headers.get(header)
        ok = bool(key) and ("api_key" not in config or key == config["api_key"])
        self._echo_or_401(ok, header, f"missing or invalid {header}")

    def _oauth_token(self):
        if self.command != "POST":
            self._json(405, {"error": "POST only"}, headers={"Allow": "POST"})
            return
        form = self._form()
        if form.get("grant_type") != "client_credentials":
            self._json(400, {"error": "unsupported_grant_type"})
            return
        state = self.server.state
        if "oauth_client_id" in state.config:
            basic = self._basic()
            client_id = form.get("client_id") or (basic[0] if basic else None)
            secret = form.get("client_secret") or (basic[1] if basic else None)
            if client_id != state.config["oauth_client_id"] or secret != state.config.get("oauth_client_secret"):
                self._json(401, {"error": "invalid_client"})
                return
        token = state.issue_token()
        self._json(
            200,
            {
                "access_token": token,
                "token_type": "Bearer",
                "expires_in": state.config.get("oauth_expires_in", 3600),
            },
            headers={"Cache-Control": "no-store"},
        )

    def _oauth_protected(self):
        state = self.server.state
        token = self._bearer()
        if token is None:
            self._unauthorized("Bearer", "missing bearer token")
        elif state.consume_forced_401():
            self._unauthorized("Bearer", "forced 401")
        elif token != state.oauth_latest:
            self._unauthorized("Bearer", "token is not the latest issued")
        else:
            self._json(200, self._echo_dict())

    def _status(self, code):
        code = int(code)
        if not 200 <= code <= 599:
            self._json(400, {"error": "status must be 200-599"})
            return
        self._json(code, {"status": code})

    def _delay(self, ms):
        ms = int(ms)
        if ms > MAX_DELAY_MS:
            self._json(400, {"error": f"delay is capped at {MAX_DELAY_MS} ms"})
            return
        time.sleep(ms / 1000.0)
        self._json(200, {"delayed_ms": ms})

    def _flaky(self, key, n, code):
        n, code = int(n), int(code)
        state = self.server.state
        with state.lock:
            calls = state.flaky.get(key, 0) + 1
            state.flaky[key] = calls
        if calls <= n:
            self._json(code, {"key": key, "call": calls, "status": code})
        else:
            self._json(200, {"key": key, "call": calls, "status": 200})

    def _retry_after(self, seconds):
        self._json(429, {"retry_after": int(seconds)}, headers={"Retry-After": str(int(seconds))})

    def _redirect(self, code):
        code = int(code)
        target = self.params.get("to")
        if code not in REDIRECT_CODES or not target:
            self._json(400, {"error": f"need code in {REDIRECT_CODES} and ?to=<url>"})
            return
        self._json(code, {"redirect": target}, headers={"Location": target})

    def _respond(self):
        status = int(self.params.get("status", 200))
        raw = self.params.get("body", "")
        try:
            # '+' in a query string decodes to ' '; undo that for base64.
            body = base64.b64decode(
                raw.replace(" ", "+") + "=" * (-len(raw) % 4), altchars=b"-_" if "-" in raw or "_" in raw else None
            )
        except (binascii.Error, ValueError):
            self._json(400, {"error": "body must be base64"})
            return
        self._send(status, body, ctype=self.params.get("ctype") or None)

    def _big(self, size):
        size = int(size)
        if size > MAX_PAYLOAD_BYTES:
            self._json(400, {"error": "size too large"})
            return
        self._send_stream(size, _payload_chunks(size), ctype=self.params.get("ctype", "application/json"))

    def _big_array(self, count):
        count = int(count)
        if count > MAX_ARRAY_ITEMS:
            self._json(400, {"error": "too many items"})
            return
        body = json.dumps([(i % 1000) / 1000 for i in range(count)]).encode()
        self._send(200, body)

    def _gzip(self):
        body = gzip.compress(json.dumps({"gzip": True, "message": "compressed"}).encode())
        self._send(200, body, headers={"Content-Encoding": "gzip"})

    def _gzip_bomb(self, size):
        size = int(size)
        if size > MAX_PAYLOAD_BYTES:
            self._json(400, {"error": "size too large"})
            return
        compressor = zlib.compressobj(9, zlib.DEFLATED, 31)
        parts = [compressor.compress(chunk) for chunk in _payload_chunks(size)]
        parts.append(compressor.flush())
        self._send(200, b"".join(parts), headers={"Content-Encoding": "gzip"})

    def _reset_mid(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "1000")
        self.end_headers()
        self.wfile.write(b'{"partial": "' + b"a" * 80)
        self.close_connection = True
        with contextlib.suppress(OSError):
            # Zero-linger close makes the kernel send RST instead of FIN.
            self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.connection.close()

    def _fail_on(self):
        bad = self.server.state.config.get("bad_value")
        value = self._arg("input")
        if value is None and self.body:
            value = self._body_text()
        if not isinstance(value, str) and value is not None:
            value = json.dumps(value)
        if bad is not None and value == bad:
            self._json(500, {"error": "bad input"})
        else:
            self._json(200, self._echo_dict())

    # control endpoints ---------------------------------------------------
    def _log(self):
        state = self.server.state
        path = self.params.get("path")
        host = self.params.get("host")
        listener = self.params.get("listener")
        method = self.params.get("method")
        since = int(self.params.get("since_seq", 0))
        limit = int(self.params.get("limit", 0))
        with state.lock:
            entries = list(state.log)
        result = []
        for entry in entries:
            if entry["seq"] <= since:
                continue
            if path is not None and entry["path"] != path:
                continue
            if method is not None and entry["method"] != method.upper():
                continue
            if listener is not None and listener not in (entry["listener"], str(entry["port"])):
                continue
            if host is not None:
                host_header = next((v for k, v in entry["headers"].items() if k.lower() == "host"), "")
                if host.lower() not in (host_header.lower(), host_header.rsplit(":", 1)[0].lower()):
                    continue
            result.append(entry)
        if limit > 0:
            result = result[-limit:]
        self._json(200, {"count": len(result), "entries": result})

    def _stats(self):
        state = self.server.state
        path = self.params.get("path")
        with state.lock:
            count = state.by_path.get(path, 0) if path is not None else state.total
            payload = {
                "count": count,
                "total": state.total,
                "by_path": dict(state.by_path),
                "by_listener": dict(state.by_listener),
            }
        if path is not None:
            payload["path"] = path
        self._json(200, payload)

    def _reset(self):
        if self.command != "POST":
            self._json(405, {"error": "POST only"}, headers={"Allow": "POST"})
            return
        self.server.state.reset()
        self._json(200, {"status": "reset"})

    def _config(self):
        state = self.server.state
        if self.command == "GET":
            self._json(200, dict(state.config))
            return
        if self.command != "POST":
            self._json(405, {"error": "GET or POST only"}, headers={"Allow": "GET, POST"})
            return
        data = self._body_json()
        if not isinstance(data, dict):
            self._json(400, {"error": "body must be a JSON object"})
            return
        error = state.set_config(data)
        if error:
            self._json(400, {"error": error})
        else:
            self._json(200, dict(state.config))


for _verb in ("GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"):
    setattr(_Handler, f"do_{_verb}", _Handler._handle)


class MockServer:
    """Starts and stops the four listeners around one shared MockState."""

    LISTENERS = ("http", "redirect", "https", "https_mismatch")

    def __init__(
        self,
        host,
        http_port=8080,
        redirect_port=8081,
        https_port=8443,
        mismatch_port=8444,
        cert_bundle=None,
        bind_host=None,
    ):
        self.host = host
        self.bind_host = bind_host or host
        self.state = MockState()
        self._requested = {
            "http": http_port,
            "redirect": redirect_port,
            "https": https_port,
            "https_mismatch": mismatch_port,
        }
        self._cert_bundle = cert_bundle
        self._servers = {}
        self._threads = []

    @property
    def ports(self):
        """Actual listening ports (resolves port 0 requests)."""
        return {name: srv.port for name, srv in self._servers.items()}

    def _tls_context(self, cert_path, key_path):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(cert_path, key_path)
        return context

    def start(self):
        if self._servers:
            raise RuntimeError("mock server already started")
        bundle = self._cert_bundle
        contexts = {"http": None, "redirect": None}
        if bundle is None:
            raise ValueError("a cert_bundle is required for the HTTPS listeners")
        contexts["https"] = self._tls_context(bundle.valid_cert_path, bundle.valid_key_path)
        contexts["https_mismatch"] = self._tls_context(bundle.mismatch_cert_path, bundle.mismatch_key_path)
        try:
            for name in self.LISTENERS:
                server = _MockHTTPServer((self.bind_host, self._requested[name]), self.state, name, contexts[name])
                self._servers[name] = server
        except OSError:
            self.stop()
            raise
        for name, server in self._servers.items():
            thread = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.2}, name=f"mock-{name}", daemon=True
            )
            thread.start()
            self._threads.append(thread)
        logger.info("mock server listening on %s: %s", self.bind_host, self.ports)

    def stop(self):
        for server in self._servers.values():
            if any(t.is_alive() for t in self._threads):
                server.shutdown()
            server.close_active_connections()
            server.server_close()
        for thread in self._threads:
            thread.join(timeout=10)
        self._servers = {}
        self._threads = []

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *exc):
        self.stop()


def _serve(args, bundle):
    server = MockServer(args.host, args.http_port, args.redirect_port, args.https_port, args.mismatch_port, bundle)
    server.start()
    print(f"CA file (valid cert): {bundle.valid_cert_path}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--host", required=True, help="IP to bind and put in the cert")
    parser.add_argument("--http-port", type=int, default=8080)
    parser.add_argument("--redirect-port", type=int, default=8081)
    parser.add_argument("--https-port", type=int, default=8443)
    parser.add_argument("--mismatch-port", type=int, default=8444)
    parser.add_argument(
        "--cert-dir",
        help="directory holding mock-valid.pem/.key and mock-mismatch.pem/.key; "
        "when omitted, certs are generated into a temp dir (needs the "
        "'cryptography' package)",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    if args.cert_dir:
        bundle = types.SimpleNamespace(
            valid_cert_path=os.path.join(args.cert_dir, "mock-valid.pem"),
            valid_key_path=os.path.join(args.cert_dir, "mock-valid.key"),
            mismatch_cert_path=os.path.join(args.cert_dir, "mock-mismatch.pem"),
            mismatch_key_path=os.path.join(args.cert_dir, "mock-mismatch.key"),
        )
        _serve(args, bundle)
        return
    from .certs import generate_cert_bundle

    with tempfile.TemporaryDirectory() as cert_dir:
        _serve(args, generate_cert_bundle(cert_dir, args.host))


if __name__ == "__main__":
    main()
