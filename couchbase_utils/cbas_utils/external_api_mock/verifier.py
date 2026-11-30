"""Self-checks that prove the mock server behaves as the test plan describes.

Each check exercises one group of endpoints through MockServerClient and
raises AssertionError on a mismatch. ``MockServerVerifier.run`` runs every
check, never stops at the first failure, and returns the list of failures so
the caller can report all of them at once.
"""

import base64
import json
import socket
import time
import uuid
import warnings

import requests


def _expect(condition, message):
    if not condition:
        raise AssertionError(message)


def _b64(data):
    return base64.b64encode(data).decode()


class MockServerVerifier:
    def __init__(self, client, log=None):
        self.client = client
        self.log = log
        self.failures = []
        self.passed = []

    def run(self):
        checks = [
            self.check_listeners_up,
            self.check_echo,
            self.check_simple_auth,
            self.check_weather_and_messages,
            self.check_oauth,
            self.check_status_delay_and_retries,
            self.check_redirect_and_listener_log,
            self.check_respond,
            self.check_big_and_gzip,
            self.check_reset_mid,
            self.check_fail_on,
            self.check_tls,
            self.check_log_stats_config_reset,
        ]
        for check in checks:
            name = check.__name__.replace("check_", "")
            self.client.reset()
            try:
                check()
                self.passed.append(name)
                self._info(f"mock check passed: {name}")
            except AssertionError as err:
                self.failures.append(f"{name}: {err}")
            except Exception as err:
                self.failures.append(f"{name}: unexpected {type(err).__name__}: {err}")
        self.client.reset()
        return self.failures

    def _info(self, message):
        if self.log:
            self.log.info(message)

    # ------------------------------------------------------------------
    def check_listeners_up(self):
        for listener in self.client.ports:
            # Reachability only; TLS verification is covered by check_tls.
            kwargs = {"verify": False} if listener.startswith("https") else {}
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                response = self.client.get("/stats", listener=listener, **kwargs)
            _expect(response.status_code == 200, f"{listener} /stats returned {response.status_code}")

    def check_echo(self):
        response = self.client.post("/echo/abc?x=1&y=2", json={"k": "v"}, headers={"X-Test": "t1"})
        data = response.json()
        _expect(response.status_code == 200, f"status {response.status_code}")
        _expect(data["method"] == "POST", f"method {data['method']}")
        _expect(data["path"] == "/echo/abc", f"path {data['path']}")
        _expect(data["query"] == "x=1&y=2", f"query {data['query']}")
        _expect(self.client.header(data, "x-test") == "t1", "X-Test header missing")
        _expect(json.loads(data["body"]) == {"k": "v"}, f"body {data['body']}")
        _expect(data["content_type"] == "application/json", f"content_type {data['content_type']}")
        # The path is reported exactly as received. requests normalises
        # dot segments and %2e itself, so this goes over a raw socket.
        for raw_path in ("/echo/a/%2e%2e/b", "/echo/a//b", "/echo/a/../b"):
            seen = self._raw_get(raw_path)["path"]
            _expect(seen == raw_path, f"sent {raw_path}, mock saw {seen}")

    def _raw_get(self, raw_path):
        request = (f"GET {raw_path} HTTP/1.1\r\nHost: {self.client.host}\r\nConnection: close\r\n\r\n").encode()
        with socket.create_connection((self.client.host, self.client.ports["http"]), timeout=30) as sock:
            sock.sendall(request)
            chunks = []
            while True:
                data = sock.recv(65536)
                if not data:
                    break
                chunks.append(data)
        return json.loads(b"".join(chunks).split(b"\r\n\r\n", 1)[1])

    def check_simple_auth(self):
        token, user, password, key = (uuid.uuid4().hex for _ in range(4))
        self.client.set_config(bearer_token=token, basic_user=user, basic_password=password, api_key=key)
        get = self.client.get
        _expect(
            get("/bearer", headers={"Authorization": f"Bearer {token}"}).status_code == 200,
            "/bearer rejected the right token",
        )
        _expect(
            get("/bearer", headers={"Authorization": "Bearer wrong"}).status_code == 401,
            "/bearer accepted a wrong token",
        )
        _expect(get("/bearer").status_code == 401, "/bearer accepted no credentials")
        _expect(get("/basic", auth=(user, password)).status_code == 200, "/basic rejected the right credentials")
        _expect(get("/basic", auth=(user, "wrong")).status_code == 401, "/basic accepted a wrong password")
        _expect(get("/apikey", headers={"x-api-key": key}).status_code == 200, "/apikey rejected the right key")
        _expect(get("/apikey", headers={"x-api-key": "wrong"}).status_code == 401, "/apikey accepted a wrong key")
        self.client.set_config(api_key_header="X-Custom-Key")
        _expect(get("/apikey", headers={"X-Custom-Key": key}).status_code == 200, "/apikey ignored api_key_header")

    def check_weather_and_messages(self):
        token = uuid.uuid4().hex
        self.client.set_config(bearer_token=token)
        auth = {"Authorization": f"Bearer {token}"}
        response = self.client.get("/weather/now", params={"city": "London"}, headers=auth)
        data = response.json()
        _expect(response.status_code == 200, f"weather GET {response.status_code}")
        _expect(data["city"] == "London" and isinstance(data["temp"], int), f"weather body {data}")
        post = self.client.post("/weather/now", json={"city": "Paris"}, headers=auth)
        _expect(post.json().get("city") == "Paris", f"weather POST body {post.text}")
        _expect(
            self.client.get("/weather/now", params={"city": "x"}).status_code == 401,
            "weather without a token was not 401",
        )

        headers = {"x-api-key": "k", "anthropic-version": "2023-06-01"}
        body = {"model": "m", "messages": [{"role": "user", "content": "hi"}]}
        ok = self.client.post("/v1/messages", json=body, headers=headers)
        content = ok.json().get("content", [{}])[0]
        _expect(ok.status_code == 200 and content.get("type") == "text", f"/v1/messages {ok.status_code} {ok.text}")
        _expect(
            self.client.post("/v1/messages", json=body, headers={"anthropic-version": "x"}).status_code == 401,
            "/v1/messages without x-api-key was not 401",
        )
        _expect(
            self.client.post("/v1/messages", json=body, headers={"x-api-key": "k"}).status_code == 400,
            "/v1/messages without anthropic-version was not 400",
        )

    def check_oauth(self):
        client_id, secret = uuid.uuid4().hex, uuid.uuid4().hex
        self.client.set_config(oauth_client_id=client_id, oauth_client_secret=secret, oauth_expires_in=120)
        form = {"grant_type": "client_credentials", "client_id": client_id, "client_secret": secret}
        first = self.client.post("/oauth/token", data=form).json()
        _expect(first.get("expires_in") == 120, f"expires_in {first.get('expires_in')}")
        second = self.client.post("/oauth/token", data=form).json()
        _expect(first["access_token"] != second["access_token"], "token was reused")
        bad = self.client.post("/oauth/token", data={**form, "client_secret": "x"})
        _expect(bad.status_code == 401, f"bad secret gave {bad.status_code}")
        old = {"Authorization": f"Bearer {first['access_token']}"}
        new = {"Authorization": f"Bearer {second['access_token']}"}
        _expect(self.client.get("/oauth/protected", headers=old).status_code == 401, "an older token was accepted")
        _expect(self.client.get("/oauth/protected", headers=new).status_code == 200, "the latest token was rejected")
        self.client.set_config(oauth_401_count=1)
        _expect(self.client.get("/oauth/protected", headers=new).status_code == 401, "forced 401 did not fire")
        _expect(self.client.get("/oauth/protected", headers=new).status_code == 200, "forced 401 fired more than once")

    def check_status_delay_and_retries(self):
        _expect(self.client.get("/status/418").status_code == 418, "/status/418")
        _expect(self.client.post("/status/503").status_code == 503, "/status/503")
        _expect(self.client.get("/status/99").status_code == 400, "/status/99 not rejected")
        start = time.time()
        self.client.get("/delay/400")
        elapsed = time.time() - start
        _expect(0.4 <= elapsed < 5, f"/delay/400 took {elapsed:.2f}s")
        codes = [self.client.get("/flaky/k1/2/503").status_code for _ in range(4)]
        _expect(codes == [503, 503, 200, 200], f"/flaky sequence {codes}")
        _expect(self.client.get("/flaky/k2/1/429").status_code == 429, "/flaky keys are not independent")
        retry = self.client.get("/retry-after/3")
        _expect(
            retry.status_code == 429 and retry.headers.get("Retry-After") == "3",
            f"/retry-after gave {retry.status_code} {retry.headers.get('Retry-After')}",
        )

    def check_redirect_and_listener_log(self):
        target = self.client.url("/echo", "redirect")
        for code in (301, 302, 307, 308):
            response = self.client.get(f"/redirect/{code}", params={"to": target}, allow_redirects=False)
            _expect(
                response.status_code == code and response.headers.get("Location") == target,
                f"/redirect/{code} gave {response.status_code} {response.headers.get('Location')}",
            )
        _expect(
            self.client.get_log(listener="redirect") == [],
            "the redirect listener saw requests that were never followed",
        )
        self.client.get("/echo", listener="redirect")
        entries = self.client.get_log(listener="redirect")
        _expect(
            len(entries) == 1 and entries[0]["port"] == self.client.ports["redirect"],
            f"redirect listener log {entries}",
        )

    def check_respond(self):
        def respond(ctype, status, body):
            params = {"status": status, "body": _b64(body)}
            if ctype is not None:
                params["ctype"] = ctype
            return self.client.get("/respond", params=params)

        response = respond("application/json", 201, b'{"a": 1}')
        _expect(response.status_code == 201, f"status {response.status_code}")
        _expect(
            response.headers.get("Content-Type") == "application/json",
            f"content-type {response.headers.get('Content-Type')}",
        )
        _expect(response.content == b'{"a": 1}', f"body {response.content!r}")
        _expect(
            respond("application/vnd.x+json", 200, b"{}").headers.get("Content-Type") == "application/vnd.x+json",
            "+json content type",
        )
        _expect(respond("text/plain", 200, b"hi").text == "hi", "text/plain body")
        _expect(respond("application/json", 200, b"{not json").content == b"{not json", "malformed body was altered")
        _expect(respond("application/json", 200, b"").content == b"", "empty body")
        _expect(
            "Content-Type" not in respond(None, 200, b"raw").headers, "a Content-Type was added when none was requested"
        )
        binary = bytes(range(256))
        _expect(respond("application/octet-stream", 200, binary).content == binary, "binary body was altered")

    def check_big_and_gzip(self):
        size = 1024 * 1024
        big = self.client.get("/big/" + str(size))
        _expect(len(big.content) == size, f"/big length {len(big.content)}")
        _expect(isinstance(big.json(), str), "/big is not a JSON string")
        array = self.client.get("/big-array/1000").json()
        _expect(
            isinstance(array, list) and len(array) == 1000 and all(isinstance(x, (int, float)) for x in array),
            "/big-array shape",
        )
        gz = self.client.get("/gzip", stream=True)
        _expect(gz.headers.get("Content-Encoding") == "gzip", "/gzip Content-Encoding")
        _expect(gz.json().get("gzip") is True, "/gzip body did not decode")
        bomb_size = 10 * 1024 * 1024
        bomb = self.client.get(f"/gzip-bomb/{bomb_size}", stream=True)
        _expect(bomb.headers.get("Content-Encoding") == "gzip", "/gzip-bomb encoding")
        _expect(
            int(bomb.headers["Content-Length"]) < 100 * 1024,
            f"/gzip-bomb is {bomb.headers['Content-Length']} bytes on the wire",
        )
        _expect(len(bomb.content) == bomb_size, f"/gzip-bomb expanded to {len(bomb.content)}")

    def check_reset_mid(self):
        try:
            response = self.client.get("/reset-mid")
            body_length = len(response.content)
        except requests.exceptions.RequestException:
            return
        raise AssertionError(
            f"/reset-mid completed normally with {body_length} bytes; the connection should have been reset"
        )

    def check_fail_on(self):
        self.client.set_config(bad_value="bad-input")
        failed = self.client.post("/fail-on", json={"input": "bad-input"})
        _expect(failed.status_code == 500, f"bad value gave {failed.status_code}")
        ok = self.client.post("/fail-on", json={"input": "fine"})
        _expect(ok.status_code == 200, f"good value gave {ok.status_code}")
        _expect(ok.json()["method"] == "POST", "/fail-on success did not echo")
        self.client.reset()
        _expect(
            self.client.post("/fail-on", json={"input": "bad-input"}).status_code == 200,
            "/reset did not clear bad_value",
        )

    def check_tls(self):
        _expect(
            self.client.get("/stats", listener="https").status_code == 200,
            "https listener failed with its own cert as the CA",
        )
        for verify, label in ((None, "its own cert"), (self.client.valid_cert_path, "the valid cert")):
            kwargs = {} if verify is None else {"verify": verify}
            try:
                self.client.get("/stats", listener="https_mismatch", **kwargs)
            except requests.exceptions.SSLError:
                continue
            raise AssertionError(f"https_mismatch was accepted when verifying with {label}")
        try:
            self.client.get("/stats", listener="https", verify=self.client.mismatch_cert_path)
        except requests.exceptions.SSLError:
            return
        raise AssertionError("https listener accepted the wrong CA")

    def check_log_stats_config_reset(self):
        token = uuid.uuid4().hex
        self.client.set_config(bearer_token=token)
        self.client.get("/bearer", headers={"Authorization": f"Bearer {token}"})
        self.client.get("/status/200")
        self.client.get("/status/200")
        self.client.post("/echo")
        stats = self.client.get_stats()
        _expect(stats["total"] == 4, f"total {stats['total']}, expected 4 (control endpoints must not be counted)")
        _expect(self.client.get_stats("/status/200")["count"] == 2, "per-path count")
        _expect(stats["by_listener"].get("http") == 4, f"by_listener {stats['by_listener']}")
        entries = self.client.get_log(path="/bearer")
        _expect(len(entries) == 1, f"log filter by path gave {len(entries)}")
        entry = entries[0]
        _expect(self.client.header(entry, "Authorization") == f"Bearer {token}", "Authorization header not in the log")
        _expect(
            self.client.header(entry, "Host") == f"{self.client.host}:{self.client.ports['http']}",
            "Host header not in the log",
        )
        _expect(
            entry["source"] == self.client.host or entry["source"].startswith("127."),
            f"source address {entry['source']}",
        )
        _expect(entry["listener"] == "http" and entry["method"] == "GET", f"entry {entry}")
        _expect(len(self.client.get_log(host=self.client.host)) == 4, "host filter")
        _expect(self.client.get_log(host="no-such-host") == [], "host filter matched a wrong host")
        _expect(len(self.client.get_log(method="POST")) == 1, "method filter")
        _expect(self.client.get_config().get("bearer_token") == token, "config not stored")
        _expect(self.client.post("/config", json={"nope": 1}).status_code == 400, "unknown config key accepted")
        _expect(self.client.get("/reset").status_code == 405, "GET /reset was not rejected")
        self.client.reset()
        _expect(self.client.get_stats()["total"] == 0, "/reset did not clear counters")
        _expect(self.client.get_log() == [], "/reset did not clear the log")
        _expect(self.client.get_config() == {}, "/reset did not clear config")
