"""
Analytics External APIs - HTTP link tests (Enterprise Analytics, on-prem).

One positive test per authentication type (none, basic, bearer, OAuth client
credentials, API key header). Each creates an HTTP link to the mock server
(couchbase_utils/cbas_utils/external_api_mock, started on a spare lab server),
creates an external function on the link and queries the mock through it.

Test params (all optional):
    mock_host            IP of an ini server outside the cluster to run the mock
                         on (default: the first such server). The cluster nodes
                         must be able to reach it, so use an ini with a spare
                         server, e.g. my-3-nodes.ini with nodes_init=2.
    mock_host_ip         only when no spare server exists and the mock runs on
                         the runner: the address it binds to (default: the
                         runner address used to reach the first cluster node)
    configure_allowlist  default True: make sure the mock address is in the host
                         allowlist and private addresses are allowed. setUp does
                         this, and restarts Analytics only when the settings
                         differ, so later tests on the same cluster skip it.
                         False if already set up.
"""

import base64
import json
import logging
import secrets
import time
from urllib.parse import urlsplit

from cb_server_rest_util.analytics.analytics_api import AnalyticsRestAPI
from cbas_utils.cbas_utils_columnar import RBAC_Util
from cbas_utils.external_api_mock.client import MockServerClient
from cbas_utils.external_api_mock.mock_util import ExternalApiMockUtil
from Columnar.onprem.columnar_onprem_base import ColumnarOnPremBase


class ExternalApi(ColumnarOnPremBase):
    # Cluster settings named in the proposal (it calls the names illustrative).
    ALLOWED_HOSTS_SETTING = "externalFunctionAllowedHosts"
    ALLOW_PRIVATE_SETTING = "externalFunctionAllowPrivate"
    SETTING_DEFAULTS = {ALLOWED_HOSTS_SETTING: [],
                        ALLOW_PRIVATE_SETTING: False}
    # Size caps, and a port nothing listens on, for the cap and connection tests.
    MAX_REQUEST_SIZE_SETTING = "externalFunctionHttpMaxRequestSize"
    MAX_RESPONSE_SIZE_SETTING = "externalFunctionHttpMaxResponseSize"
    CLOSED_PORT = 9
    CBAS_RECOVER_TIMEOUT = 180
    # RFC 1918 address that is private but is not a node of the cluster.
    PRIVATE_ADDRESS = "10.255.255.1"
    # Internal ranges the private-address check misses (MB-75884): 192.0.0.0/24
    # (holds Oracle Cloud metadata), 198.18.0.0/15 and 240.0.0.0/4.
    EXTRA_PRIVATE_ADDRESSES = ("192.0.0.192", "198.18.0.1", "240.0.0.1")
    # The certificate tests need a server whose certificate the Analytics JVM
    # already trusts, which the self-signed mock cannot be.
    PUBLIC_HTTPS_URL = "https://httpbin.org/anything"
    # Longer than the 60s the Analytics HTTP client keeps a connection.
    CONNECTION_EXPIRY_WAIT = 90
    _shared_mock = None

    def setUp(self):
        super().setUp()
        # The REST layer logs to "rest_api", which the framework leaves at INFO.
        logging.getLogger("rest_api").setLevel(self.infra_log_level)
        self.analytics_api = AnalyticsRestAPI(self.columnar_cluster.master)
        self._link_name = None
        self._functions_to_drop = []
        self._settings_to_restore = None
        # One mock for the whole run: start it only when none is running.
        shared = ExternalApi._shared_mock
        if shared is None or (shared.server is None and shared.remote_server is None):
            shared = ExternalApiMockUtil(
                self.log, host_ip=self.input.param("mock_host_ip", None))
            shared.start(target_ip=self.columnar_cluster.master.ip,
                         remote_server=self._spare_server())
            ExternalApi._shared_mock = shared
        self.mock_util = shared
        self._allow_mock_host()

    def _spare_server(self):
        """A server from the ini that is not in the cluster, to run the mock on.

        The Analytics nodes must be able to reach the mock, and often cannot
        route back to the runner (for example when it is on a VPN). A spare
        lab server is reachable from both. Analytics refuses calls to its own
        cluster, so a cluster node cannot host it. Returns None when the ini
        has no spare server, and the mock then runs on the runner.
        """
        cluster_ips = {
            node.ip for node in self.columnar_cluster.nodes_in_cluster}
        wanted = self.input.param("mock_host", None)
        for server in self.servers:
            if wanted and server.ip != wanted:
                continue
            if server.ip in cluster_ips:
                if wanted:
                    self.fail(
                        f"mock_host {wanted} is a node of the cluster under test")
                continue
            return server
        if wanted:
            self.fail(f"mock_host {wanted} is not in the ini")
        self.log.warning(
            "No spare server in the ini: running the mock on the runner, which the nodes may not reach")
        return None

    def tearDown(self):
        self.log_setup_status(self.__class__.__name__,
                              "Started", stage=self.tearDown.__name__)
        for fn in reversed(self._functions_to_drop):
            self._try(
                lambda f=fn: self.cbas_util.drop_udf(
                    self.columnar_cluster, f, None, None, ["a"], if_exists=True),
                f"drop function {fn}",
            )
        if self._link_name:
            self._try(lambda: self.cbas_util.drop_link(
                self.columnar_cluster, self._link_name, if_exists=True), "drop link")
        if self._settings_to_restore:
            self._try(
                lambda: self._apply_settings(self._settings_to_restore),
                f"restore {self._settings_to_restore} (PUT /api/v1/config/service)",
            )
        # One mock serves the whole run: only the last test of a group (the conf line
        # without skip_teardown_cleanup) stops it. setUp stops a stale one on start.
        try:
            if not self.skip_teardown_cleanup:
                self.mock_util.stop()
        finally:
            super().tearDown()
        self.log_setup_status(self.__class__.__name__,
                              "Finished", stage="Teardown")

    def _try(self, action, what):
        try:
            action()
        except Exception as err:
            self.log.error(f"tearDown: {what} failed: {err}")

    def _apply_settings(self, settings):
        """PUT cluster settings, restart Analytics and wait for it to recover."""
        status, content, _ = self.analytics_api.update_service_config(settings)
        if not status:
            self.fail(
                f"PUT /api/v1/config/service {settings} failed: {content}")
        status, content, _ = self.analytics_api.restart_analytics_service()
        if not status:
            self.fail(f"Restarting Analytics failed: {content}")
        if not self.cbas_util.wait_for_cbas_to_recover(self.columnar_cluster, self.CBAS_RECOVER_TIMEOUT):
            self.fail("Analytics did not recover after changing the settings")

    def _expected_error(self, name="expected_error", **placeholders):
        """The expected error message from the conf param `name`.

        The conf value is in double quotes, which are removed. {link}, {function},
        {host} and {url} (the mock's http base URL) in it are filled in from the
        keyword arguments. The message is matched as a substring, without the
        "(in line N, at column M)" suffix.
        """
        message = self.input.param(name, None)
        if not message:
            self.fail(
                f"Test param {name} (the expected error message) is missing from the conf")
        if len(message) > 1 and message.startswith('"') and message.endswith('"'):
            message = message[1:-1]
        return message.format(**placeholders)

    def _allow_mock_host(self):
        if not self.input.param("configure_allowlist", True):
            return
        status, content, _ = self.analytics_api.get_service_config()
        current = content if status and isinstance(content, dict) else {}
        if (
            current.get(self.ALLOWED_HOSTS_SETTING) == [self.mock_util.host_ip]
            and current.get(self.ALLOW_PRIVATE_SETTING) is True
        ):
            return
        self._settings_to_restore = {key: current.get(
            key, default) for key, default in self.SETTING_DEFAULTS.items()}
        self._apply_settings({self.ALLOWED_HOSTS_SETTING: [
                             self.mock_util.host_ip], self.ALLOW_PRIVATE_SETTING: True})

    def test_http_link_no_auth(self):
        """HTTP link with no credentials: the call carries no Authorization header."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_none_link_{suffix}", f"taf_none_fn_{suffix}"

        client.reset()

        # No credentials and no certificate, so plain http is allowed.
        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {"name": link_name, "type": "http",
                "endpoint": client.url("", "http")},
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], link_name, {
                "path": "/echo", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")
        self._functions_to_drop.append(function)

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("x");'
        )
        results = results or []
        if status != "success" or not results or results[0].get("path") != "/echo":
            self.fail(
                f"Querying the mock through the function failed: {status} {errors}")
        if MockServerClient.header(results[0], "Authorization") is not None:
            self.fail(
                f"Expected no Authorization header: {results[0]['headers']}")

    def test_http_link_basic_auth(self):
        """HTTP link with username and password: the call carries Authorization: Basic."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_basic_link_{suffix}", f"taf_basic_fn_{suffix}"
        username, password = f"user_{suffix}", secrets.token_hex(12)

        client.reset()
        client.set_config(basic_user=username, basic_password=password)

        # A link with credentials must use https and trust the mock's cert.
        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "username": username,
                "password": password,
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], link_name, {
                "path": "/basic", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")
        self._functions_to_drop.append(function)

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("x");'
        )
        results = results or []
        if status != "success" or not results or results[0].get("path") != "/basic":
            self.fail(
                f"Querying the mock through the function failed: {status} {errors}")
        expected = "Basic " + \
            base64.b64encode(f"{username}:{password}".encode()).decode()
        if MockServerClient.header(results[0], "Authorization") != expected:
            self.fail(
                f"Expected Authorization {expected!r}: {results[0]['headers']}")

    def test_http_link_basic_auth_wrong_password(self):
        """HTTP link with a wrong password: the mock returns 401, the query fails (no retry) and the message has no query string."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_basic401_link_{suffix}", f"taf_basic401_fn_{suffix}"
        username, password = f"user_{suffix}", secrets.token_hex(12)

        client.reset()
        client.set_config(basic_user=username, basic_password=password)

        # The link holds a different password than the mock expects.
        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "username": username,
                "password": f"wrong_{password}",
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], link_name, {
                "path": "/basic", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")
        self._functions_to_drop.append(function)

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("SECRET_ARGUMENT");'
        )
        # 23097 is the HTTP error status error (207 in AsterixDB).
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "https")), 23097
        ):
            self.fail(
                "Expected the query to fail with error 23097 (HTTP error status), see the ERROR log above")
        # The message names only scheme://host:port/path, never the query string.
        if "SECRET_ARGUMENT" in str(errors):
            self.fail(
                f"The error message contains the query string value: {errors}")
        # A 401 is not retried, so the mock saw the request exactly once.
        count = client.get_stats("/basic").get("count", 0)
        if count != 1:
            self.fail(
                f"Expected 1 request to /basic (a 401 is not retried), the mock saw {count}")

    def test_http_link_alter_token(self):
        """Altering the link's bearerToken is used on the next call, with no function change."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_alter_link_{suffix}", f"taf_alter_fn_{suffix}"
        old_token, new_token = secrets.token_hex(12), secrets.token_hex(12)
        link_properties = {
            "name": link_name,
            "type": "http",
            "endpoint": client.url("", "https"),
            "certificate": self.mock_util.ca_pem,
            "bearerToken": old_token,
        }

        client.reset()
        client.set_config(bearer_token=old_token)

        if not self.cbas_util.create_link(self.columnar_cluster, link_properties):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], link_name, {
                "path": "/bearer", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")
        self._functions_to_drop.append(function)

        query = f'SELECT VALUE `{function}`("x");'
        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, query)
        results = results or []
        if status != "success" or not results:
            self.fail(
                f"Querying the mock through the function failed: {status} {errors}")
        if MockServerClient.header(results[0], "Authorization") != f"Bearer {old_token}":
            self.fail(
                f"Expected Authorization 'Bearer {old_token}' before the alter: {results[0]['headers']}")

        # Alter the link only: the function is not touched and Analytics is not restarted.
        link_properties["bearerToken"] = new_token
        if not self.cbas_util.alter_link_properties(self.columnar_cluster, link_properties):
            self.fail(
                f"Altering HTTP link {link_name} failed, see the ERROR log above")
        client.set_config(bearer_token=new_token)

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, query)
        results = results or []
        if status != "success" or not results:
            self.fail(
                f"Querying the mock after the alter failed: {status} {errors}")
        if MockServerClient.header(results[0], "Authorization") != f"Bearer {new_token}":
            self.fail(
                f"Expected Authorization 'Bearer {new_token}' after the alter: {results[0]['headers']}")

    def test_http_link_drop_in_use(self):
        """A link that a function uses cannot be dropped."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_drop_link_{suffix}", f"taf_drop_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], link_name, {
                "path": "/bearer", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        # The link is in use: the drop must fail and name the function.
        if not self.cbas_util.drop_link(
            self.columnar_cluster,
            link_name,
            validate_error_msg=True,
            expected_error=self._expected_error(
                link=link_name, function=function),
            expected_error_code=24348,
        ):
            self.fail(
                "Dropping a link in use did not fail with error 24348, see the ERROR log above")

    def test_http_link_allowlist_all_nodes(self):
        """The allowlist is enforced at CREATE FUNCTION, and a change applies at once on every node."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_allow_link_{suffix}", f"taf_allow_fn_{suffix}"
        hosts_key = self.ALLOWED_HOSTS_SETTING
        # Settings are changed with no restart: restore them in tearDown.
        self._settings_to_restore = dict(self.SETTING_DEFAULTS)

        try:
            # The mock host is not in the allowlist.
            status, content, _ = self.analytics_api.update_service_config(
                {hosts_key: ["invalid"], self.ALLOW_PRIVATE_SETTING: True}
            )
            if not status:
                self.fail(f"PUT /api/v1/config/service failed: {content}")

            if not self.cbas_util.create_link(
                self.columnar_cluster,
                {
                    "name": link_name,
                    "type": "http",
                    "endpoint": client.url("", "https"),
                    "certificate": self.mock_util.ca_pem,
                    "bearerToken": secrets.token_hex(12),
                },
            ):
                self.fail(
                    f"Creating HTTP link {link_name} failed, see the ERROR log above")
            self._link_name = link_name

            if not self.cbas_util.create_external_function(
                self.columnar_cluster,
                function,
                ["a"],
                link_name,
                {"path": "/bearer", "method": "GET"},
                validate_error_msg=True,
                expected_error=self._expected_error(
                    host=self.mock_util.host_ip),
                expected_error_code=23101,
            ):
                self.fail(
                    "Creating a function on a host that is not allowed did not fail with error 23101")

            # Allow the mock host: no restart, and every node reports the new list.
            status, content, _ = self.analytics_api.update_service_config(
                {hosts_key: [self.mock_util.host_ip]})
            if not status:
                self.fail(f"PUT /api/v1/config/service failed: {content}")
            for node in self.columnar_cluster.nodes_in_cluster:
                status, content, _ = AnalyticsRestAPI(
                    node).get_service_config()
                if not status or content.get(hosts_key) != [self.mock_util.host_ip]:
                    self.fail(
                        f"Node {node.ip} does not report the new allowlist: {content}")

            if not self.cbas_util.create_external_function(
                self.columnar_cluster, function, ["a"], link_name, {
                    "path": "/bearer", "method": "GET"}
            ):
                self.fail(
                    f"Creating external function {function} after allowing the host failed, see the ERROR log above"
                )
        finally:
            # Leave the mock host allowed for the tests that follow.
            self.analytics_api.update_service_config(
                {hosts_key: [self.mock_util.host_ip]})

    def test_http_link_named_with_scope(self):
        """Links are global on OI: naming the link with a scope is refused."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_scope_link_{suffix}", f"taf_scope_fn_{suffix}"
        scope = f"taf_scope_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_scope(self.columnar_cluster, scope, "Default"):
            self.fail(
                f"Creating scope {scope} failed, see the ERROR log above")

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            f"Default.{scope}.{function}",
            ["a"],
            f"Default.{scope}.{link_name}",
            {"path": "/bearer", "method": "GET"},
            validate_error_msg=True,
            expected_error=self._expected_error(link=link_name),
            expected_error_code=24080,
        ):
            self.fail(
                "Naming the link with a scope did not fail with error 24080, see the ERROR log above")

    def test_external_function_create_or_replace(self):
        """CREATE OR REPLACE moves a function to a link with a different auth: the next call uses it."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        bearer_link, basic_link = f"taf_replace_bearer_{suffix}", f"taf_replace_basic_{suffix}"
        function = f"taf_replace_fn_{suffix}"
        token, username, password = secrets.token_hex(
            12), f"user_{suffix}", secrets.token_hex(12)
        link_base = {"type": "http", "endpoint": client.url(
            "", "https"), "certificate": self.mock_util.ca_pem}

        client.reset()
        client.set_config(bearer_token=token,
                          basic_user=username, basic_password=password)

        if not self.cbas_util.create_link(
            self.columnar_cluster, {**link_base,
                                    "name": bearer_link, "bearerToken": token}
        ):
            self.fail(
                f"Creating HTTP link {bearer_link} failed, see the ERROR log above")
        self._link_name = bearer_link
        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                **link_base, "name": basic_link, "username": username, "password": password}
        ):
            self.fail(
                f"Creating HTTP link {basic_link} failed, see the ERROR log above")

        query = f'SELECT VALUE `{function}`("x");'

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], bearer_link, {
                "path": "/bearer", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")
        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, query)
        results = results or []
        if status != "success" or not results or results[0].get("path") != "/bearer":
            self.fail(
                f"Querying the mock through the function failed: {status} {errors}")
        if MockServerClient.header(results[0], "Authorization") != f"Bearer {token}":
            self.fail(
                f"Expected Authorization 'Bearer {token}': {results[0]['headers']}")

        # Same function name, now on the basic-auth link and path.
        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            basic_link,
            {"path": "/basic", "method": "GET"},
            or_replace=True,
        ):
            self.fail(
                f"Replacing external function {function} failed, see the ERROR log above")
        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, query)
        results = results or []
        if status != "success" or not results or results[0].get("path") != "/basic":
            self.fail(
                f"Querying the mock after the replace failed: {status} {errors}")
        expected = "Basic " + \
            base64.b64encode(f"{username}:{password}".encode()).decode()
        if MockServerClient.header(results[0], "Authorization") != expected:
            self.fail(
                f"Expected Authorization '{expected}' after the replace: {results[0]['headers']}")

    def test_external_function_inline_url(self):
        """An inline URL in place of a link is rejected on OI."""
        client = self.mock_util.client
        function = f"taf_inline_fn_{secrets.token_hex(3)}"

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster,
            f'CREATE EXTERNAL FUNCTION `{function}`(a) AT "{client.url("", "https")}/echo" WITH {{"method": "GET"}};',
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status,
            errors,
            self._expected_error(function=function),
            24347,
        ):
            self.fail(
                "An inline URL did not fail with error 24347, see the ERROR log above")

    def test_external_function_invalid_path(self):
        """A path with an encoded dot segment is rejected at CREATE."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_path_link_{suffix}", f"taf_path_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/a/%2e%2e/b", "method": "GET"},
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=24344,
        ):
            self.fail(
                "Creating a function with an invalid path did not fail with error 24344, see the ERROR log above")

    def test_external_function_invalid_method(self):
        """method PUT is rejected at CREATE."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_method_link_{suffix}", f"taf_method_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/echo", "method": "PUT"},
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=21021,
        ):
            self.fail(
                "Creating a function with method PUT did not fail with error 21021, see the ERROR log above")

    def test_external_function_body_with_get(self):
        """A body option with method GET is rejected at CREATE."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_bodyget_link_{suffix}", f"taf_bodyget_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/echo", "method": "GET", "body": "json"},
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=24344,
        ):
            self.fail(
                "Creating a GET function with a body did not fail with error 24344, see the ERROR log above")

    def test_external_function_invalid_body(self):
        """An unknown body encoding is rejected at CREATE."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_bodyxml_link_{suffix}", f"taf_bodyxml_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/echo", "method": "POST", "body": "xml"},
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=21021,
        ):
            self.fail(
                "Creating a function with body xml did not fail with error 21021, see the ERROR log above")

    def test_external_function_invalid_timeout(self):
        """A negative timeout is rejected at CREATE."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_timeout_link_{suffix}", f"taf_timeout_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/echo", "method": "GET", "timeout": -1},
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=24344,
        ):
            self.fail(
                "Creating a function with timeout -1 did not fail with error 24344, see the ERROR log above")

    def test_external_function_forbidden_header(self):
        """An Authorization header on the function is rejected at CREATE."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_header_link_{suffix}", f"taf_header_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/echo", "method": "GET", "headers": {"Authorization": "x"}},
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=24344,
        ):
            self.fail(
                "Creating a function with an Authorization header did not fail with error 24344, see the ERROR log above"
            )

    def test_external_function_overload_arity(self):
        """f(a) and f(a, b) are separate overloads: each call sends only its own arguments."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_overload_link_{suffix}", f"taf_overload_fn_{suffix}"

        client.reset()
        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        for parameters in (["a"], ["a", "b"]):
            if not self.cbas_util.create_external_function(
                self.columnar_cluster, function, parameters, link_name, {
                    "path": "/echo", "method": "GET"}
            ):
                self.fail(
                    f"Creating external function {function}({len(parameters)}) failed, see the ERROR log above")

        for arguments, expected in (("1", "a=1"), ("1, 2", "a=1&b=2")):
            status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, f"SELECT VALUE `{function}`({arguments});"
            )
            results = results or []
            if status != "success" or not results or results[0].get("query") != expected:
                self.fail(
                    f"Expected query string '{expected}' for {function}({arguments}): {status} {errors} {results}"
                )

    def test_external_function_create_needs_link_privilege(self):
        """CREATE EXTERNAL FUNCTION needs CREATE FUNCTION ON LINK as well as the scope privilege."""
        client = self.mock_util.client
        rbac_util = RBAC_Util(self.task, False)
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_rbac_link_{suffix}", f"taf_rbac_fn_{suffix}"
        user, role, password = f"taf_user_{suffix}", f"taf_role_{suffix}", "Passw0rd1x"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        # A user whose role can create functions in the scope, with no link privilege.
        if not rbac_util.create_user(self.columnar_cluster, user, user, password, roles="analytics_access"):
            self.fail(f"Creating user {user} failed, see the ERROR log above")
        if not rbac_util.create_columnar_role(self.columnar_cluster, role):
            self.fail(f"Creating role {role} failed, see the ERROR log above")
        if not rbac_util.grant_privileges_to_subjects(
            self.columnar_cluster, ["CREATE"], [role], ["Default.Default"], privilege_resource_type="udf_ddl"
        ):
            self.fail(
                "Granting CREATE FUNCTION in the scope failed, see the ERROR log above")
        if not rbac_util.assign_role_to_user(self.columnar_cluster, [role], [user]):
            self.fail(
                f"Granting role {role} to user {user} failed, see the ERROR log above")

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/bearer", "method": "GET"},
            username=user,
            password=password,
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=20001,
        ):
            self.fail(
                "Creating a function without CREATE FUNCTION ON LINK did not fail with error 20001")

        # With the link privilege added the same statement succeeds.
        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f"GRANT CREATE FUNCTION ON LINK `{link_name}` TO `{role}`;"
        )
        if status != "success":
            self.fail(
                f"Granting CREATE FUNCTION ON LINK failed: {status} {errors}")
        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/bearer", "method": "GET"},
            username=user,
            password=password,
        ):
            self.fail(
                f"Creating {function} after granting CREATE FUNCTION ON LINK failed, see the ERROR log above")

    def test_external_function_urlencode_query(self):
        """With the default urlencode, query-string values are URL-encoded."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_urlenc_link_{suffix}", f"taf_urlenc_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a", "b"], link_name, {
                "path": "/echo", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        for value, expected in (("a&b", "a=a%26b&b=x"), ("a b", "a=a+b&b=x"), ("é", "a=%C3%A9&b=x")):
            status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, f'SELECT VALUE `{function}`("{value}", "x");'
            )
            results = results or []
            if status != "success" or not results or results[0].get("query") != expected:
                self.fail(
                    f"Expected query string '{expected}' for '{value}': {status} {errors} {results}")

    def test_external_function_post_body_encodings(self):
        """POST sends json, urlencoded and formdata bodies with the matching Content-Type."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_post_link_{suffix}", f"taf_post_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        parameters = ["s", "n", "b", "o", "arr"]
        arguments = '"text", 42, true, {"k": {"n": 1}}, [1, 2]'
        options = {
            "json": {"path": "/echo", "method": "POST"},
            "urlencoded": {"path": "/echo", "method": "POST", "body": "urlencoded"},
            "formdata": {"path": "/echo", "method": "POST", "body": "formdata"},
        }
        for encoding, function_options in options.items():
            name = f"{function}_{encoding}"
            if not self.cbas_util.create_external_function(
                self.columnar_cluster, name, parameters, link_name, function_options
            ):
                self.fail(
                    f"Creating external function {name} failed, see the ERROR log above")
            status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, f"SELECT VALUE `{name}`({arguments});"
            )
            results = results or []
            if status != "success" or not results:
                self.fail(f"Calling {name} failed: {status} {errors}")
            content_type, body = results[0].get(
                "content_type") or "", results[0].get("body") or ""
            if encoding == "json":
                expected_body = {"s": "text", "n": 42,
                                 "b": True, "o": {"k": {"n": 1}}, "arr": [1, 2]}
                if not content_type.startswith("application/json") or json.loads(body) != expected_body:
                    self.fail(
                        f"Unexpected json request: {content_type} {body}")
            elif encoding == "urlencoded":
                expected_body = "s=text&n=42&b=true&o=%7B%22k%22%3A%7B%22n%22%3A1%7D%7D&arr=%5B1%2C2%5D"
                if not content_type.startswith("application/x-www-form-urlencoded") or body != expected_body:
                    self.fail(
                        f"Unexpected urlencoded request: {content_type} {body}")
            elif not content_type.startswith("multipart/form-data") or not all(
                part in body for part in ('name="s"', 'name="o"', '{"k":{"n":1}}', "[1,2]")
            ):
                self.fail(
                    f"Unexpected formdata request: {content_type} {body}")

    def test_external_function_response_types(self):
        """JSON, +json, text and an empty body come back as a value, a string and NULL."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_resptype_link_{suffix}", f"taf_resptype_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["status", "body", "ctype"],
            link_name,
            {"path": "/respond", "method": "GET"},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        # The mock's /respond returns the base64 body with the given Content-Type.
        cases = (
            ("eyJhIjoxfQ", "application/json", {"a": 1}),
            ("eyJhIjoxfQ", "application/vnd.x+json", {"a": 1}),
            ("aGVsbG8", "text/plain", "hello"),
            ("", "application/json", None),
        )
        for body, content_type, expected in cases:
            status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, f'SELECT VALUE `{function}`(200, "{body}", "{content_type}");'
            )
            if status != "success" or results != [expected]:
                self.fail(
                    f"Expected {expected!r} for {content_type!r}: {status} {errors} {results}")

    def test_external_function_navigate_response(self):
        """Navigating into a response: a nested element, a missing field and a wrong-typed field."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_navigate_link_{suffix}", f"taf_navigate_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["status", "body", "ctype"],
            link_name,
            {"path": "/respond", "method": "GET"},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        # The body is {"a": {"b": [1, 2]}, "n": "x"}.
        call = f'`{function}`(200, "eyJhIjp7ImIiOlsxLDJdfSwibiI6IngifQ", "application/json")'
        checks = (
            (f"SELECT VALUE ({call}).`a`.`b`[1];", [2]),
            (f"SELECT VALUE is_missing(({call}).`missing`);", [True]),
            (f"SELECT VALUE is_missing(({call}).`n`.`x`);", [True]),
        )
        for statement, expected in checks:
            status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, statement
            )
            if status != "success" or results != expected:
                self.fail(
                    f"Expected {expected} for {statement}: {status} {errors} {results}")

    def test_external_function_path_argument_slash(self):
        """A / in a path-template argument is refused."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_pathslash_link_{suffix}", f"taf_pathslash_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["name"], link_name, {
                "path": "/echo/{name}", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("a/b");'
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status,
            errors,
            self._expected_error(),
            23094,
        ):
            self.fail(
                "A '/' in a path argument did not fail with error 23094, see the ERROR log above")

    def test_external_function_urlencode_false_space(self):
        """With urlencode false, a space in a value fails at call time."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_rawspace_link_{suffix}", f"taf_rawspace_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a", "b"],
            link_name,
            {"path": "/echo", "method": "GET", "urlencode": False},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("a b", "x");'
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "http")), 24343
        ):
            self.fail(
                "A space with urlencode false did not fail with error 24343, see the ERROR log above")

    def test_external_function_urlencode_false_percent(self):
        """With urlencode false, a lone % in a value fails at call time."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_rawpct_link_{suffix}", f"taf_rawpct_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a", "b"],
            link_name,
            {"path": "/echo", "method": "GET", "urlencode": False},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("a%b", "x");'
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "http")), 24343
        ):
            self.fail(
                "A lone % with urlencode false did not fail with error 24343, see the ERROR log above")

    def test_external_function_response_binary(self):
        """A binary response fails the query."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_respbin_link_{suffix}", f"taf_respbin_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["status", "body", "ctype"],
            link_name,
            {"path": "/respond", "method": "GET"},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`(200, "YWJj", "application/octet-stream");'
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "http")), 23095
        ):
            self.fail(
                "A binary response did not fail with error 23095, see the ERROR log above")

    def test_external_function_response_no_content_type(self):
        """A response with no Content-Type fails the query."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_respnoct_link_{suffix}", f"taf_respnoct_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["status", "body", "ctype"],
            link_name,
            {"path": "/respond", "method": "GET"},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`(200, "aGVsbG8", "");'
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "http")), 23095
        ):
            self.fail(
                "A response with no Content-Type did not fail with error 23095, see the ERROR log above")

    def test_external_function_response_malformed_json(self):
        """A malformed JSON response fails the query."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_respbad_link_{suffix}", f"taf_respbad_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["status", "body", "ctype"],
            link_name,
            {"path": "/respond", "method": "GET"},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`(200, "ew", "application/json");'
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "http")), 23095
        ):
            self.fail(
                "A malformed JSON response did not fail with error 23095, see the ERROR log above")

    def test_external_function_on_error_null(self):
        """With on-error null a failed response gives NULL and a warning."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_onerr_link_{suffix}", f"taf_onerr_fn_{suffix}"
        client.reset()

        if not self.cbas_util.create_link(
            self.columnar_cluster, {
                "name": link_name, "type": "http", "endpoint": client.url("", "http")}
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["status", "body", "ctype"],
            link_name,
            {"path": "/respond", "method": "GET", "on-error": "null"},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, results, _, warnings = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`(200, "aGVsbG8", "");', warnings=10
        )
        if status != "success" or results != [None]:
            self.fail(
                f"Expected NULL with on-error null: {status} {errors} {results}")
        expected = self._expected_error(
            function=function, url=client.url("", "http"))
        if not any(warning.get("code") == 23100 and expected in warning.get("msg", "") for warning in warnings or []):
            self.fail(f"Expected warning 23100 '{expected}': {warnings}")

    def test_http_link_bearer_with_api_key_header(self):
        """A link with a bearerToken and an x-api-key header sends both on one request."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_bearerkey_link_{suffix}", f"taf_bearerkey_fn_{suffix}"
        token, api_key = secrets.token_hex(12), secrets.token_hex(12)
        client.reset()

        client.set_config(bearer_token=token)
        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": token,
                "headers": {"x-api-key": api_key},
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], link_name, {
                "path": "/bearer", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("x");'
        )
        results = results or []
        if status != "success" or not results:
            self.fail(
                f"Querying the mock through the function failed: {status} {errors}")
        if MockServerClient.header(results[0], "Authorization") != f"Bearer {token}":
            self.fail(
                f"Expected Authorization 'Bearer {token}': {results[0]['headers']}")
        if MockServerClient.header(results[0], "x-api-key") != api_key:
            self.fail(
                f"Expected x-api-key '{api_key}': {results[0]['headers']}")

    def test_oauth_token_endpoint_failure(self):
        """A failing token endpoint fails the query even with on-error null."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_oauthdown_link_{suffix}", f"taf_oauthdown_fn_{suffix}"
        client_id, client_secret = f"cid_{suffix}", secrets.token_hex(12)
        client.reset()

        client.set_config(oauth_client_id=client_id,
                          oauth_client_secret=client_secret)
        # The token URI answers 503, so no token can be fetched.
        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "oauthTokenUri": client.url("/status/503", "https"),
                "oauthClientId": client_id,
                "oauthClientSecret": client_secret,
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/oauth/protected", "method": "GET", "on-error": "null"},
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")

        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("x");'
        )
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "https")), 23097
        ):
            self.fail(
                "A failing token endpoint did not fail the query with error 23097, see the ERROR log above")

    def test_http_link_authorization_header_refused(self):
        """An Authorization header on a link is refused with 24080."""
        client = self.mock_util.client
        link_name = f"taf_authhdr_link_{secrets.token_hex(3)}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "bearerToken": secrets.token_hex(12),
                "headers": {"Authorization": "Bearer z"},
            },
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=24080,
        ):
            self.fail(
                "Creating a link with an Authorization header did not fail with error 24080")

    def test_http_link_oauth_auth(self):
        """HTTP link with OAuth client credentials: a token is fetched and sent as Bearer."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_oauth_link_{suffix}", f"taf_oauth_fn_{suffix}"
        client_id, client_secret = f"cid_{suffix}", secrets.token_hex(12)

        client.reset()
        client.set_config(oauth_client_id=client_id,
                          oauth_client_secret=client_secret)

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": self.mock_util.ca_pem,
                "oauthTokenUri": client.url("/oauth/token", "https"),
                "oauthClientId": client_id,
                "oauthClientSecret": client_secret,
                "oauthAllowedScopes": "read",
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster, function, ["a"], link_name, {
                "path": "/oauth/protected", "method": "GET"}
        ):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")
        self._functions_to_drop.append(function)

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("x");'
        )
        results = results or []
        if status != "success" or not results or results[0].get("path") != "/oauth/protected":
            self.fail(
                f"Querying the mock through the function failed: {status} {errors}")
        # The mock only accepts the latest token it issued, so a successful call
        # already proves the token came from the token request.
        if not (MockServerClient.header(results[0], "Authorization") or "").startswith("Bearer mock-token-"):
            self.fail(
                f"Expected a mock OAuth bearer token: {results[0]['headers']}")
        if client.get_stats("/oauth/token").get("count", 0) < 1:
            self.fail("The token endpoint was never called")

    def test_http_link_invalid_certificate(self):
        """Creating an HTTP link with a certificate that is not a PEM is rejected with 24080."""
        client = self.mock_util.client
        link_name = f"taf_badcert_link_{secrets.token_hex(3)}"

        # Only the link is created, so the allowlist is not needed.
        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "https"),
                "certificate": "this is not a certificate",
            },
            validate_error_msg=True,
            expected_error=self._expected_error(),
            expected_error_code=24080,
        ):
            self.fail(
                "Creating a link with an invalid certificate did not fail with error 24080, see the ERROR log above"
            )

    def _change_settings(self, changes):
        """Apply service settings, which need no restart.

        :return: the earlier values of the changed keys, to restore them with
        """
        status, content, _ = self.analytics_api.get_service_config()
        if not status:
            self.fail(f"GET /api/v1/config/service failed: {content}")
        previous = {key: content.get(
            key, self.SETTING_DEFAULTS.get(key)) for key in changes}
        status, content, _ = self.analytics_api.update_service_config(changes)
        if not status:
            self.fail(
                f"PUT /api/v1/config/service {changes} failed: {content}")
        return previous

    def _restore_settings(self, previous):
        # Not self.fail: this runs in a finally block and must not hide the test's own failure.
        status, content, _ = self.analytics_api.update_service_config(previous)
        if not status:
            self.log.error(f"Restoring {previous} failed: {content}")

    def _create_link_and_function(self, link_properties, function, options):
        link_name = link_properties["name"]
        if not self.cbas_util.create_link(self.columnar_cluster, link_properties):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name
        if not self.cbas_util.create_external_function(self.columnar_cluster, function, ["a"], link_name, options):
            self.fail(
                f"Creating external function {function} failed, see the ERROR log above")
        self._functions_to_drop.append(function)

    def _call_function(self, function, argument):
        """:return: (status, errors) of a query calling the function once"""
        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f"SELECT VALUE `{function}`({argument});"
        )
        return status, errors

    def _call_must_succeed(self, function, argument):
        status, errors = self._call_function(function, argument)
        if status != "success":
            self.fail(
                f"Calling {function}({argument}) failed: {status} {errors}")

    def _is_expected_failure(self, function, argument, message, code):
        status, errors = self._call_function(function, argument)
        return self.cbas_util.validate_error_and_warning_in_response(status, errors, message, code)

    def test_http_link_credentials_require_https(self):
        """A function cannot be created on a link that would send its bearerToken over plain http."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_http_cred_link_{suffix}", f"taf_http_cred_fn_{suffix}"

        # The link itself is accepted; the refusal comes at CREATE FUNCTION.
        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "http"),
                "bearerToken": secrets.token_hex(12),
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/echo", "method": "GET"},
            validate_error_msg=True,
            expected_error=self._expected_error(link=link_name),
            expected_error_code=24080,
        ):
            self.fail(
                "Creating a function on an http link with a bearerToken did not fail with error 24080")

    def test_http_link_pinned_cert_not_reused(self):
        """MB-75873: a pinned link must not reuse a connection that an unpinned link opened.

        The pinned certificate did not sign the server's certificate, so every
        call through that link has to fail.
        """
        suffix = secrets.token_hex(3)
        url = self.input.param("public_https_url", self.PUBLIC_HTTPS_URL)
        open_link, open_fn = f"taf_open_link_{suffix}", f"taf_open_fn_{suffix}"
        pinned_link, pinned_fn = f"taf_pinned_link_{suffix}", f"taf_pinned_fn_{suffix}"
        error = self._expected_error(url=url)
        rounds = 5  # each node has its own connections, so one round may not hit the same node twice

        previous = self._change_settings(
            {self.ALLOWED_HOSTS_SETTING: [self.mock_util.host_ip, urlsplit(url).hostname]})
        try:
            self._create_link_and_function(
                {"name": open_link, "type": "http",
                    "endpoint": url}, open_fn, {"method": "GET"}
            )
            self._create_link_and_function(
                {
                    "name": pinned_link,
                    "type": "http",
                    "endpoint": url,
                    "certificate": self.mock_util.certs.mismatch_pem,
                },
                pinned_fn,
                {"method": "GET"},
            )

            # Control: on a new connection the wrong certificate is enforced.
            self.sleep(self.CONNECTION_EXPIRY_WAIT,
                       "Waiting for open connections to expire")
            if not self._is_expected_failure(pinned_fn, 0, error, 23095):
                self.fail(
                    "Control failed: the pinned link alone did not fail certificate validation")

            bypassed = []
            for i in range(1, rounds + 1):
                self._call_must_succeed(open_fn, i)
                if not self._is_expected_failure(pinned_fn, i, error, 23095):
                    bypassed.append(i)
            if bypassed:
                self.fail(
                    f"MB-75873: the pinned link did not fail certificate validation in rounds {bypassed} "
                    f"of {rounds}, see the log above"
                )
        finally:
            self._restore_settings(previous)

    def test_http_link_altered_cert_not_reused(self):
        """MB-75873: a certificate added by altering a link applies to the very next call."""
        suffix = secrets.token_hex(3)
        url = self.input.param("public_https_url", self.PUBLIC_HTTPS_URL)
        link_name, function = f"taf_pinalter_link_{suffix}", f"taf_pinalter_fn_{suffix}"
        link_properties = {"name": link_name, "type": "http", "endpoint": url}
        error = self._expected_error(url=url)
        calls = 5

        previous = self._change_settings(
            {self.ALLOWED_HOSTS_SETTING: [self.mock_util.host_ip, urlsplit(url).hostname]})
        try:
            self._create_link_and_function(
                link_properties, function, {"method": "GET"})
            for i in range(1, calls + 1):
                self._call_must_succeed(function, i)

            # The endpoint is sent again: a PUT replaces the whole link.
            link_properties["certificate"] = self.mock_util.certs.mismatch_pem
            if not self.cbas_util.alter_link_properties(self.columnar_cluster, link_properties):
                self.fail(
                    f"Altering HTTP link {link_name} failed, see the ERROR log above")
            bypassed = [i for i in range(
                1, calls + 1) if not self._is_expected_failure(function, i, error, 23095)]

            # Control: on a new connection the added certificate is enforced, so the alter was saved.
            self.sleep(self.CONNECTION_EXPIRY_WAIT,
                       "Waiting for open connections to expire")
            if not self._is_expected_failure(function, 0, error, 23095):
                self.fail(
                    "Control failed: the altered link did not fail certificate validation after the wait")
            if bypassed:
                self.fail(
                    f"MB-75873: calls {bypassed} of {calls} made right after the alter did not fail "
                    "certificate validation, see the log above"
                )
        finally:
            self._restore_settings(previous)

    def test_http_link_headers_require_https(self):
        """MB-75874: a function cannot be created on a link that would send its secret headers over plain http."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_http_hdr_link_{suffix}", f"taf_http_hdr_fn_{suffix}"

        if not self.cbas_util.create_link(
            self.columnar_cluster,
            {
                "name": link_name,
                "type": "http",
                "endpoint": client.url("", "http"),
                "headers": {"x-api-key": secrets.token_hex(12)},
            },
        ):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        if not self.cbas_util.create_external_function(
            self.columnar_cluster,
            function,
            ["a"],
            link_name,
            {"path": "/echo", "method": "GET"},
            validate_error_msg=True,
            expected_error=self._expected_error(link=link_name),
            expected_error_code=24080,
        ):
            self.fail(
                "MB-75874: creating a function on an http link with secret headers did not fail with error 24080")

    def test_external_function_private_addresses_refused(self):
        """Allowlisted private addresses are still refused while externalFunctionAllowPrivate is false.

        The RFC 1918 address and, MB-75884, the other internal ranges.
        """
        hosts = [self.PRIVATE_ADDRESS, *self.EXTRA_PRIVATE_ADDRESSES]

        previous = self._change_settings(
            {self.ALLOWED_HOSTS_SETTING: hosts, self.ALLOW_PRIVATE_SETTING: False})
        try:
            not_refused = []
            for host in hosts:
                suffix = secrets.token_hex(3)
                link_name, function = f"taf_range_link_{suffix}", f"taf_range_fn_{suffix}"
                self._create_link_and_function(
                    {"name": link_name, "type": "http",
                        "endpoint": f"http://{host}"},
                    function,
                    {"method": "GET", "timeout": 2},
                )
                if not self._is_expected_failure(function, 1, self._expected_error(host=host), 23101):
                    not_refused.append(host)
            if not_refused:
                self.fail(
                    f"Not refused as private addresses: {not_refused}, see the ERROR log above")
        finally:
            self._restore_settings(previous)

    def _get_service_setting(self, name):
        status, content, _ = self.analytics_api.get_service_config()
        if not status or name not in content:
            self.fail(
                f"GET /api/v1/config/service has no setting {name}: {content}")
        return content[name]

    def test_external_function_retry_after_beyond_timeout(self):
        """A Retry-After beyond the function timeout fails at once with error 23099, without a retry."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_retryafter_link_{suffix}", f"taf_retryafter_fn_{suffix}"
        self._create_link_and_function(
            {"name": link_name, "type": "http",
                "endpoint": client.url("", "http")},
            function,
            {"path": "/retry-after/{a}", "method": "GET", "timeout": 5},
        )
        client.reset()

        started = time.time()
        status, errors = self._call_function(function, 10)
        elapsed = time.time() - started
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "http"), a="{a}"), 23099
        ):
            self.fail(
                "Expected the call to fail with error 23099, see the ERROR log above")
        if elapsed >= 5:
            self.fail(
                f"The call waited {elapsed:.1f}s; it should fail at once, before the 5s timeout")
        count = client.get_stats("/retry-after/10").get("count", 0)
        if count != 1:
            self.fail(
                f"Expected 1 request to /retry-after/10, the mock saw {count}")

    def test_external_function_request_size_cap(self):
        """A request just under externalFunctionHttpMaxRequestSize is sent; one over it fails with 23096."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_reqcap_link_{suffix}", f"taf_reqcap_fn_{suffix}"
        limit = self._get_service_setting(self.MAX_REQUEST_SIZE_SETTING)
        # The cap counts the URL, the headers and the body; the json body adds 8 bytes around the value.
        under = limit - 576
        over = under + 1000
        self._create_link_and_function(
            {"name": link_name, "type": "http",
                "endpoint": client.url("", "http")},
            function,
            {"path": "/echo", "method": "POST"},
        )

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`(repeat("a", {under}));'
        )
        results = results or []
        if status != "success" or not results:
            self.fail(f"A request of {under} bytes failed: {status} {errors}")
        if results[0].get("body_length") != under + 8:
            self.fail(
                f"Expected body_length {under + 8}, got {results[0].get('body_length')}")

        status, errors = self._call_function(function, f'repeat("a", {over})')
        if not self.cbas_util.validate_error_and_warning_in_response(
            status, errors, self._expected_error(
                url=client.url("", "http"), limit=limit), 23096
        ):
            self.fail(
                "Expected the oversized request to fail with error 23096, see the ERROR log above")

    def test_external_function_response_size_cap(self):
        """A response under externalFunctionHttpMaxResponseSize is returned; one over it fails with 23096."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_respcap_link_{suffix}", f"taf_respcap_fn_{suffix}"
        cap = 1024 * 1024
        # A low cap keeps the test quick; the setting takes effect at once.
        previous = self._change_settings({self.MAX_RESPONSE_SIZE_SETTING: cap})
        try:
            self._create_link_and_function(
                {"name": link_name, "type": "http",
                    "endpoint": client.url("", "http")},
                function,
                {"path": "/big/{a}", "method": "GET"},
            )
            self._call_must_succeed(function, cap - 1000)
            status, errors = self._call_function(function, cap + 1)
            if not self.cbas_util.validate_error_and_warning_in_response(
                status, errors, self._expected_error(
                    url=client.url("", "http"), a="{a}", limit=cap), 23096
            ):
                self.fail(
                    "Expected the oversized response to fail with error 23096, see the ERROR log above")
        finally:
            self._restore_settings(previous)

    def test_external_function_gzip_bomb(self):
        """The response cap applies after decompression: a small gzip body that expands past it fails with 23096."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_bomb_link_{suffix}", f"taf_bomb_fn_{suffix}"
        cap = 1024 * 1024
        previous = self._change_settings({self.MAX_RESPONSE_SIZE_SETTING: cap})
        try:
            self._create_link_and_function(
                {"name": link_name, "type": "http",
                    "endpoint": client.url("", "http")},
                function,
                {"path": "/gzip-bomb/{a}", "method": "GET"},
            )
            self._call_must_succeed(function, 100000)
            status, errors = self._call_function(function, cap * 2)
            if not self.cbas_util.validate_error_and_warning_in_response(
                status, errors, self._expected_error(
                    url=client.url("", "http"), a="{a}", limit=cap), 23096
            ):
                self.fail(
                    "Expected the gzip bomb to fail with error 23096, see the ERROR log above")
        finally:
            self._restore_settings(previous)

    def test_external_function_connection_refused(self):
        """A connection refused fails with error 23095, for GET and POST."""
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_refused_link_{suffix}", f"taf_refused_fn_{suffix}"
        host = self.mock_util.host_ip
        url = f"http://{host}:{self.CLOSED_PORT}"
        if not self.cbas_util.create_link(self.columnar_cluster, {"name": link_name, "type": "http", "endpoint": url}):
            self.fail(
                f"Creating HTTP link {link_name} failed, see the ERROR log above")
        self._link_name = link_name

        for method in ("GET", "POST"):
            name = f"{function}_{method.lower()}"
            if not self.cbas_util.create_external_function(
                self.columnar_cluster, name, ["a"], link_name, {
                    "path": "/echo", "method": method}
            ):
                self.fail(
                    f"Creating external function {name} failed, see the ERROR log above")
            self._functions_to_drop.append(name)
            status, errors = self._call_function(name, '"x"')
            expected = self._expected_error(
                url=url, host=host, port=self.CLOSED_PORT)
            if not self.cbas_util.validate_error_and_warning_in_response(status, errors, expected, 23095):
                self.fail(
                    f"Expected the {method} call to fail with error 23095, see the ERROR log above")

    def test_external_function_gzip_response(self):
        """A gzip-encoded response is decompressed and parsed."""
        client = self.mock_util.client
        suffix = secrets.token_hex(3)
        link_name, function = f"taf_gzip_link_{suffix}", f"taf_gzip_fn_{suffix}"
        self._create_link_and_function(
            {"name": link_name, "type": "http",
                "endpoint": client.url("", "http")},
            function,
            {"path": "/gzip", "method": "GET"},
        )

        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, f'SELECT VALUE `{function}`("x");'
        )
        if status != "success" or results != [{"gzip": True, "message": "compressed"}]:
            self.fail(
                f"Expected the decompressed reply: {status} {errors} {results}")

    def test_service_settings_update(self):
        """A valid settings update is reported as changed, takes effect at once and needs no restart."""
        timeout_setting = "externalFunctionHttpTimeout"
        retries_setting = "externalFunctionHttpMaxRetries"
        before = {name: self._get_service_setting(name)
                  for name in (timeout_setting, retries_setting)}
        changes = {timeout_setting: before[timeout_setting] + 1,
                   retries_setting: before[retries_setting] + 1}
        try:
            status, content, _ = self.analytics_api.update_service_config(
                changes)
            if not status:
                self.fail(
                    f"PUT /api/v1/config/service {changes} failed: {content}")
            for name in changes:
                option = content.get("options", {}).get(name, {})
                if (option.get("changed") is not True
                        or option.get("takesEffect") != "immediately"
                        or option.get("restartRequired") is not False):
                    self.fail(
                        f"Expected {name} changed, taking effect immediately with no restart: {option}")
            for name, value in changes.items():
                if self._get_service_setting(name) != value:
                    self.fail(f"GET does not show {name}={value}")
        finally:
            self._restore_settings(before)

    def test_service_settings_invalid_value(self):
        """An invalid setting value is rejected with error 21008 and nothing is changed."""
        name, value = self.ALLOWED_HOSTS_SETTING, "http://x.com"
        before = self._get_service_setting(name)
        status, content, _ = self.analytics_api.update_service_config(
            {name: [value]})
        expected = self._expected_error()
        if status or "21008" not in str(content) or expected not in str(content):
            self.fail(
                f"Expected error 21008 with '{expected}' for {value}: {status} {content}")
        if self._get_service_setting(name) != before:
            self.fail(
                f"{name} changed after the rejected update: {before} -> {self._get_service_setting(name)}")
