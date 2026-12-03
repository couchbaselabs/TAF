"""
https://docs.couchbase.com/server/current/rest-api/rest-rebalance-overview.html
"""
from cb_server_rest_util.connection import CBRestConnection


class SettingsAndConnectionsAPI(CBRestConnection):
    def __init__(self):
        super(SettingsAndConnectionsAPI, self).__init__()

    def set_internal_settings(self, setting_name=None, setting_value=None):
        """
        GET / POST :: /internalSettings
        docs.couchbase.com/server/current/rest-api/rest-get-internal-setting.html
        """
        api = self.base_url + "/internalSettings"
        if setting_name is None:
            # GET method
            status, content, _ = self.request(api, CBRestConnection.GET)
        else:
            # POST method
            params = {setting_name: setting_value}
            status, content, _ = self.request(api, CBRestConnection.POST,
                                              params=params)
        return status, content

    def create_secret(self, params):
        """
        POST :: /settings/secrets
        """
        api = self.base_url + '/settings/secrets'
        status, json_parsed, _ = self.request(api, method='POST',
                                              params=params)
        return status, json_parsed

    def get_all_secrets(self):
        """
        GET :: /secrets
        """
        api = f"{self.base_url}/secrets"
        status, json_parsed, _ = self.request(api, method=self.GET)
        return status, json_parsed

    def get_specific_secret(self, secret_id):
        """
        GET :: /secrets/<secret_id>
        """
        api = f"{self.base_url}/secrets/{secret_id}"
        status, json_parsed, _ = self.request(api, method=self.GET)
        return status, json_parsed

    def download_keks(self, secret_id):
        """
        GET :: /secrets/<secret_id>/backup
        """
        api = f"{self.base_url}/secrets/{secret_id}/backup"
        status, json_parsed, _ = self.request(api, method=self.GET)
        return status, json_parsed

    def modify_secret(self, secret_id, params):
        """
        PUT :: /secrets/<secret_id>
        """
        api = f"{self.base_url}/secrets/{secret_id}"
        status, json_parsed, _ = self.request(api, method=self.PUT,
                                              params=params)
        return status, json_parsed

    def delete_secret(self, secret_id):
        """
        DELETE :: /secrets/<secret_id>
        """
        api = f"{self.base_url}/secrets/{secret_id}"
        status, json_parsed, _ = self.request(api, method=self.DELETE)
        return status, json_parsed

    def get_encryption_at_rest_config(self):
        """
        GET :: /settings/security/encryptionAtRest
        """
        api = f"{self.base_url}/settings/security/encryptionAtRest"
        status, json_parsed, _ = self.request(api, method=self.GET)
        return status, json_parsed

    def configure_encryption_at_rest(self, params):
        """
        POST :: /settings/security/encryptionAtRest
        """
        api = f"{self.base_url}/settings/security/encryptionAtRest"
        status, json_parsed, _ = self.request(api, method=self.POST,
                                              params=params)
        return status, json_parsed

    def trigger_data_reencryption(self, bucket):
        """
        POST :: /controller/dropEncryptionAtRestKeys/bucket/<bucket>
        """
        api = f"{self.base_url}/controller/dropEncryptionAtRestKeys/bucket/{bucket}"
        status, json_parsed, _ = self.request(api, method=self.POST)
        return status, json_parsed

    def trigger_kek_rotation(self, secret_id):
        """
        POST :: /controller/rotateSecret/<secret_id>
        """
        api = f"{self.base_url}/controller/rotateSecret/{secret_id}"
        status, json_parsed, _ = self.request(api, method=self.POST)
        return status, json_parsed

    def enable_config_encryption(self, secret_id):
        """
        POST :: /settings/security/encryptionAtRest
        """
        api = f"{self.base_url}/settings/security/encryptionAtRest"
        params = {
            'config.encryptionMethod': 'secret',
            'config.encryptionSecretId': secret_id
        }
        status, json_parsed, _ = self.request(api, method='POST',
                                              params=params)
        return status, json_parsed

    def set_auto_compaction_settings(self, parallel_db_and_vc="false",
                                     db_fragment_threshold=None,
                                     view_fragment_threshold=None,
                                     db_fragment_threshold_percentage=None,
                                     view_fragment_threshold_percentage=None,
                                     allowed_time_period_from_hour=None,
                                     allowed_time_period_from_min=None,
                                     allowed_time_period_to_hour=None,
                                     allowed_time_period_to_min=None,
                                     allowed_time_period_abort=None):
        """
        POST /controller/setAutoCompaction
        docs.couchbase.com/server/current/manage/manage-settings/configure-compact-settings.html#configure-auto-compaction-with-the-rest-api
        """
        params = dict()
        api = f"{self.base_url}/controller/setAutoCompaction"

        params["parallelDBAndViewCompaction"] = parallel_db_and_vc
        # Need to verify None because the value could be = 0
        if db_fragment_threshold is not None:
            params["databaseFragmentationThreshold[size]"] = \
                db_fragment_threshold
        if view_fragment_threshold is not None:
            params[
                "viewFragmentationThreshold[size]"] = view_fragment_threshold
        if db_fragment_threshold_percentage is not None:
            params["databaseFragmentationThreshold[percentage]"] = \
                db_fragment_threshold_percentage
        if view_fragment_threshold_percentage is not None:
            params["viewFragmentationThreshold[percentage]"] = \
                view_fragment_threshold_percentage
        if allowed_time_period_from_hour is not None:
            params[
                "allowedTimePeriod[fromHour]"] = allowed_time_period_from_hour
        if allowed_time_period_from_min is not None:
            params[
                "allowedTimePeriod[fromMinute]"] = allowed_time_period_from_min
        if allowed_time_period_to_hour is not None:
            params["allowedTimePeriod[toHour]"] = allowed_time_period_to_hour
        if allowed_time_period_to_min is not None:
            params["allowedTimePeriod[toMinute]"] = allowed_time_period_to_min
        if allowed_time_period_abort is not None:
            params[
                "allowedTimePeriod[abortOutside]"] = allowed_time_period_abort

        status, content, _ = self.request(api, self.POST, params)
        return status, content

    def manage_internal_settings_max_parallel_indexers(self, value=None):
        """
        GET / POST /internalSettings/maxParallelIndexers
        https://docs.couchbase.com/server/current/rest-api/rest-get-internal-setting.html
        :param value:
        :return:
        """
        api = self.base_url + "/internalSettings/maxParallelIndexers"
        if value is None:
            # GET method
            status, response = self.request(api, CBRestConnection.GET)
        else:
            # POST method
            params = {"globalValue": value}
            status, response = self.request(api, CBRestConnection.POST,
                                            params=params)
        content = response.json if status else response.text
        return status, content

    def manage_global_memcached_setting(self, max_connections=None,
                                        system_connections=None, num_writer_threads=None,
                                        num_reader_threads=None, num_storage_threads=None,
                                        fusion_sync_rate_limit=None, fusion_migration_rate_limit=None,
                                        fusion_max_pending_upload_bytes=None,
                                        fusion_max_pending_upload_bytes_lwm_percentage=None,
                                        fusion_num_uploader_threads=None,
                                        fusion_num_migrator_threads=None,
                                        subdoc_multi_max_paths=None,
                                        subdoc_offload_size_threshold=None,
                                        subdoc_offload_paths_threshold=None,
                                        throttle_enabled=None,
                                        read_unit_size=None,
                                        write_unit_size=None,
                                        node_capacity=None):
        """
        POST / GET /pools/default/settings/memcached/global
        https://docs.couchbase.com/server/current/rest-api/rest-manage-cluster-connections.html
        :param max_connections:
        :param system_connections:
        :param num_writer_threads:
        :param num_reader_threads:
        :param num_storage_threads:
        :param fusion_sync_rate_limit:
        :param fusion_migration_rate_limit:
        :return:
        """
        api = self.base_url + "/pools/default/settings/memcached/global"
        params = dict()
        if max_connections is not None:
            params["max_connections"] = max_connections
        if system_connections is not None:
            params["system_connections"] = system_connections
        if num_reader_threads is not None:
            params["num_reader_threads"] = num_reader_threads
        if num_writer_threads is not None:
            params["num_writer_threads"] = num_writer_threads
        if num_storage_threads is not None:
            params["num_storage_threads"] = num_storage_threads
        if fusion_sync_rate_limit is not None:
            params["fusion_sync_rate_limit"] = fusion_sync_rate_limit
        if fusion_migration_rate_limit is not None:
            params["fusion_migration_rate_limit"] = fusion_migration_rate_limit
        if fusion_max_pending_upload_bytes is not None:
            params["fusion_max_pending_upload_bytes"] = fusion_max_pending_upload_bytes
        if fusion_max_pending_upload_bytes_lwm_percentage is not None:
            params["fusion_max_pending_upload_bytes_lwm_percentage"] = fusion_max_pending_upload_bytes_lwm_percentage
        if fusion_num_uploader_threads is not None:
            params["fusion_num_uploader_threads"] = fusion_num_uploader_threads
        if fusion_num_migrator_threads is not None:
            params["fusion_num_migrator_threads"] = fusion_num_migrator_threads
        if subdoc_multi_max_paths is not None:
            params["subdoc_multi_max_paths"] = subdoc_multi_max_paths
        if subdoc_offload_size_threshold is not None:
            params["subdoc_offload_size_threshold"] = subdoc_offload_size_threshold
        if subdoc_offload_paths_threshold is not None:
            params["subdoc_offload_paths_threshold"] = subdoc_offload_paths_threshold
        # Data-server rate-limiting feature params
        if throttle_enabled is not None:
            params["throttle_enabled"] = throttle_enabled
        if read_unit_size is not None:
            params["read_unit_size"] = read_unit_size
        if write_unit_size is not None:
            params["write_unit_size"] = write_unit_size
        if node_capacity is not None:
            params["node_capacity"] = node_capacity
        if params:
            # POST method
            status, _, response = self.request(api, CBRestConnection.POST,
                                               params=params)
        else:
            # GET method
            status, _, response = self.request(api, CBRestConnection.GET)
        content = response.json() if status else response.text
        return status, content

    def manage_node_memcached_setting(self, node_name="self", settings=None):
        """
        POST / GET /pools/default/settings/memcached/node/<node_name>
        Per-node override of the global memcached settings
        :param node_name: otpNode name (ns_1@<ip>) or "self"
        :param settings: dict of setting_name: value. GET when empty
        """
        api = self.base_url \
            + f"/pools/default/settings/memcached/node/{node_name}"
        if settings:
            # POST method
            status, _, response = self.request(api, CBRestConnection.POST,
                                               params=settings)
        else:
            # GET method
            status, _, response = self.request(api, CBRestConnection.GET)
        content = response.json() if status else response.text
        return status, content

    def get_effective_memcached_setting(self, node_name="self"):
        """
        GET /pools/default/settings/memcached/effective/<node_name>
        Settings memcached runs with on the node: defaults < global < node
        :param node_name: otpNode name (ns_1@<ip>) or "self"
        """
        api = self.base_url \
            + f"/pools/default/settings/memcached/effective/{node_name}"
        status, content, _ = self.request(api, CBRestConnection.GET)
        return status, content

    def manage_alternate_address(self, alternate_addr, alternate_ports=None,
                                 delete_address=False):
        """
        GET / POST /node/controller/setupAlternateAddresses/external
        https://docs.couchbase.com/server/current/rest-api/rest-set-up-alternate-address.html
        :param alternate_addr:
        :param alternate_ports:
        :param delete_address:
        :return:
        """
        params = ''
        api = self.base_url \
            + '/node/controller/setupAlternateAddresses/external'

        method = CBRestConnection.PUT
        if delete_address:
            method = CBRestConnection.DELETE
        else:
            params = {"hostname": alternate_addr}
            if alternate_ports:
                for service, port in alternate_ports.items():
                    params_dict[service] = port

        status, response = self.request(api, method, params)
        content = response.json if status else response.text
        return status, content

    def manage_alerts(self, email_password=None, sender=None, recipients=None,
                      email_host=None, encrypt_email=None, alerts=None,
                      pop_up_alerts=None, enabled='true'):
        """
        GET / POST /settings/alerts
        https://docs.couchbase.com/server/current/rest-api/rest-cluster-email-notifications.html
        :return:
        """
        params = dict()
        """
        -d emailPass=<email-password>
        -d sender=<sender-email-address>
        -d recipients=<list-of-recipient-email-addresses>
        -d emailHost=<ip-address-or-domain-name>
        -d emailPort=<email-server-port-number>
        -d emailEncrypt=[ true | false ]
        -d alerts=<[alert-name]*>
        -d pop_up_alerts=<[alert-name]*>
        enabled=[ true | false ]"""

    def get_stats_settings(self):
        """
        GET /settings/stats
        Returns usage stats configuration (includes sendStats flag).
        """
        api = self.base_url + "/settings/stats"
        headers = self.create_headers(self.username, self.password)
        status, content, _ = self.request(api, CBRestConnection.GET,
                                          headers=headers)
        return status, content

    def set_stats_settings(self, send_stats):
        """
        POST /settings/stats
        Configure usage statistics sharing.
        CE enforces sendStats=true; attempting false must be rejected.
        """
        api = self.base_url + "/settings/stats"
        params = {"sendStats": "true" if send_stats else "false"}
        headers = self.create_headers(self.username, self.password)
        status, content, _ = self.request(api, CBRestConnection.POST,
                                          params, headers)
        return status, content

    def set_cgroup_overrides(self, service, soft_limit, hard_limit):
        """
        POST :: /settings/cgroups
        """
        api = self.base_url + "/settings/cgroups"
        data = f"service={service};hard={hard_limit};soft={soft_limit}"
        status, content, _ = self.request(api, CBRestConnection.POST, params=data)
        return status, content

    def get_cgroup_overrides(self):
        """
        GET :: /settings/cgroups
        """
        api = self.base_url + "/settings/cgroups"
        status, content, _ = self.request(api, CBRestConnection.GET)
        return status, content

    def delete_cgroup_override(self, service):
        """
        DELETE :: /settings/cgroups/{service}
        """
        api = f"{self.base_url}/settings/cgroups/{service}"
        status, content, _ = self.request(api, CBRestConnection.DELETE)
        return status, content