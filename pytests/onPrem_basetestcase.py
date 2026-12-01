import base64
import json
import os
import re
import socket
import time
import traceback
import random
import yaml
from datetime import datetime
from importlib import reload

import global_vars
import cb_constants
from BucketLib.bucket import Bucket
from SystemEventLogLib.Events import Event
from SystemEventLogLib.data_service_events import DataServiceEvents
from TestInput import TestInputSingleton
from bucket_utils.bucket_ready_functions import BucketUtils
from cb_constants.ClusterRun import ClusterRun
from cb_constants.CBServer import CbServer
from cb_server_rest_util.analytics.analytics_api import AnalyticsRestAPI
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.security.security_api import SecurityRestAPI
from constants.platform_constants import os_constants
from cb_basetest import CouchbaseBaseTest
from cluster_utils.cluster_ready_functions import ClusterUtils, CBCluster,\
    Nebula
from cluster_utils.encryption_util import EncryptionUtil
from couchbase_helper.log_utils import check_logs_for_timestamp, \
    check_error_patterns
from couchbase_utils.security_utils.x509_multiple_CA_util import x509main
from membase.api.rest_client import RestConnection
from shell_util.remote_connection import RemoteMachineShellConnection
from sdk_client3 import SDKClientPool
from docker_utils.DockerSDK import DockerClient
from awsLib.S3 import S3
from azureLib.Azure import Azure
from gcs import GCS


class OnPremBaseTest(CouchbaseBaseTest):
    def setUp(self):
        super(OnPremBaseTest, self).setUp()

        # Framework specific parameters (Extension from cb_basetest)
        self.skip_cluster_reset = self.input.param("skip_cluster_reset", True)
        self.skip_setup_cleanup = self.input.param("skip_setup_cleanup", False)
        # End of framework parameters

        # Cluster level info settings
        self.log_info = self.input.param("log_info", None)
        self.minimum_bucket_replica = self.input.param("minimum_bucket_replica", None)
        self.disable_max_fo_count = self.input.param("disable_max_fo_count",
                                                     'false')
        self.log_location = self.input.param("log_location", None)
        self.stat_info = self.input.param("stat_info", None)
        self.port = self.input.param("port", None)
        self.port_info = self.input.param("port_info", None)
        self.servers = self.input.servers
        self.spare_nodes = list()
        self.num_servers = self.input.param("servers", len(self.servers))
        self.server_groups = self.input.param("server_groups",
                                              CbServer.default_server_group)
        self.vbuckets = self.input.param("vbuckets", None)
        self.gsi_type = self.input.param("gsi_type", 'plasma')
        # Memory quota settings
        # Max memory quota to utilize per node
        self.quota_percent = self.input.param("quota_percent", 100)
        # Services' RAM quota to set on cluster
        self.kv_mem_quota_percent = self.input.param("kv_quota_percent", None)
        self.index_mem_quota_percent = \
            self.input.param("index_quota_percent", None)
        self.fts_mem_quota_percent = \
            self.input.param("fts_quota_percent", None)
        self.cbas_mem_quota_percent = \
            self.input.param("cbas_quota_percent", None)
        self.eventing_mem_quota_percent = \
            self.input.param("eventing_quota_percent", None)

        # Collection - Scope scale settings
        self.collection_factor =  self.input.param("collection_factor", 0.1)
        self.collection_scale = self.input.param("collection_scale", None)

        # CBAS setting
        self.jre_path = self.input.param("jre_path", None)
        self.enable_dp = self.input.param("enable_dp", False)

        self.network_delay_between_nodes = \
            self.input.param("network_delay_between_nodes", None)
        self.network_delay_for_sdk = \
            self.input.param("network_delay_for_sdk", None)
        self.disable_file_based_rebalance = \
            self.input.param("disable_file_based_rebalance", False)
        # End of cluster info parameters

        self.bucket_replica_index = self.input.param("bucket_replica_index", 1)
        self.bucket_num_vb = self.input.param("bucket_num_vb", None)
        # End of bucket parameters

        self.services_in = self.input.param("services_in", None)
        self.forceEject = self.input.param("forceEject", False)
        self.wait_timeout = self.input.param("wait_timeout", 120)
        self.verify_unacked_bytes = \
            self.input.param("verify_unacked_bytes", False)
        self.disabled_consistent_view = \
            self.input.param("disabled_consistent_view", None)
        self.rebalanceIndexWaitingDisabled = \
            self.input.param("rebalanceIndexWaitingDisabled", None)
        self.rebalanceIndexPausingDisabled = \
            self.input.param("rebalanceIndexPausingDisabled", None)
        self.maxParallelIndexers = \
            self.input.param("maxParallelIndexers", None)
        self.maxParallelReplicaIndexers = \
            self.input.param("maxParallelReplicaIndexers", None)
        self.use_https = self.input.param("use_https", True)
        self.enforce_tls = self.input.param("enforce_tls", True)
        self.encryption_level = self.input.param("encryption_level", "all")
        self.private_key_passphrase = self.input.param("private_key_passphrase", None)
        self.hashicorp_key_passphrase = self.input.param("hashicorp_key_passphrase", "password")
        self.kmip_key_uuid = self.input.param("kmip_key_uuid", None)
        config_path = os.path.join(os.path.dirname(__file__), "kmip_config.json")
        with open(config_path, "r") as f:
            kmip_config = json.load(f)
        self.kmip_ip = kmip_config["kmip_ip"]
        self.kmip_host_name = kmip_config["host_name"]
        self.kmip_password = self.input.param("kmip_password", None)
        self.kmip_cert_path = kmip_config["certs"]["path"]
        self.KMIP_pkcs8_file_name = self.input.param(
            "KMIP_pkcs8_file_name", "client-key-pkcs8.pem")
        self.KMIP_cert_file_name = self.input.param(
            "KMIP_cert_file_name", "client_cert_with_appid2.pem")
        self.client_certs_path = "/etc/couchbase/certs/"
        self.gcp_resource_path = kmip_config["certs"]["gcp_resource_path"]
        self.create_KMIP_secret= self.input.param(
            "create_KMIP_secret", False)
        self.KMIP_for_log_encryption = self.input.param(
            "KMIP_for_log_encryption", False)
        self.KMIP_for_config_encryption = self.input.param(
            "KMIP_for_config_encryption", False)
        self.KMIP_for_data_encryption = self.input.param(
            "KMIP_for_data_encryption", False)
        self.KMIP_for_audit_encryption = self.input.param(
            "KMIP_for_audit_encryption", False)
        self.enable_encryption_at_rest = self.input.param(
            "enable_encryption_at_rest", False)
        self.encryption_at_rest_id = self.input.param(
            "encryption_at_rest_id", None)
        self.gcp_kms_json_file = self.input.param("gcp_kms_json_file","gcp-kms-creds.json")
        self.hashicorp_key_name = self.input.param("hashicorp_key_file","couchbase-key")
        self.hashicorp_cert_name = self.input.param("hashicorp_cert_name", "couchbase-client.crt")
        self.hashcb_key_name =  self.input.param("hashcb_key_name",
                                                 "couchbase-client-encrypted.key")
        self.azure_key_path = kmip_config["certs"]["azure_key_path"]
        self.KMIP_id = self.input.param("KMIP_id", None)
        self.enable_config_encryption_at_rest = self.input.param(
            "enable_config_encryption_at_rest", False)
        self.config_encryption_at_rest_id = self.input.param(
            "config_encryption_at_rest_id", None)
        self.enable_log_encryption_at_rest = self.input.param(
            "enable_log_encryption_at_rest", False)
        self.enable_audit_encryption_at_rest = self.input.param(
            "enable_audit_encryption_at_rest", False)
        self.audit_encryption_at_rest_id = self.input.param(
            "audit_encryption_at_rest_id", False)
        self.log_encryption_at_rest_id = self.input.param(
            "log_encryption_at_rest_id", False)
        self.enable_other_encryption_at_rest = self.input.param(
            "enable_other_encryption_at_rest", False)
        self.other_encryption_at_rest_id = self.input.param(
            "other_encryption_at_rest_id", False)
        self.secret_rotation_interval = self.input.param(
            "secret_rotation_interval", 60)
        self.config_dekLifetime = self.input.param(
            "config_dekLifetime", CbServer.secret_rotation_interval_in_seconds)
        self.log_dekLifetime = self.input.param(
            "log_dekLifetime", CbServer.encryption_at_rest_dek_lifetime_interval)
        self.config_dekRotationInterval = self.input.param(
            "config_dekRotationInterval", CbServer.encryption_at_rest_dek_rotation_interval)
        self.audit_dekRotationInterval = self.input.param(
            "audit_dekRotationInterval",
            CbServer.encryption_at_rest_dek_rotation_interval)
        self.audit_dekLifetime = self.input.param(
            "audit_dekLifetime",
            CbServer.encryption_at_rest_dek_rotation_interval)
        self.log_dekRotationInterval = self.input.param(
            "log_dekRotationInterval", CbServer.encryption_at_rest_dek_rotation_interval)
        self.other_dekLifetime = self.input.param("other_dekLifetime", CbServer.encryption_at_rest_dek_lifetime_interval)
        self.other_dekRotationInterval = self.input.param(
            "other_dekRotationInterval", CbServer.encryption_at_rest_dek_rotation_interval)
        self.secret_id = self.input.param("secret_id", None)
        self.encryptionAtRestDekRotationInterval = self.input.param(
            "encryptionAtRestDekRotationInterval", 2592000)
        self.rotationIntervalInSeconds = self.input.param(
            "rotationIntervalInSeconds", 2592000)
        self.encryption_at_rest_dek_lifetime = self.input.param(
            "encryption_at_rest_dek_lifetime", CbServer.encryption_at_rest_dek_lifetime_interval)

        # Backup params
        self.cbbackup_test = self.input.param("cbbackup_test", None) # ["None", "NFS", "AWS", "Azure", "GCP", "localstack"]
        expected_cbbackup_test_values = [None, "NFS", "AWS", "Azure", "GCP", "localstack"]
        if str(self.cbbackup_test).lower() == 'none':
            self.cbbackup_test = None
        if self.cbbackup_test not in expected_cbbackup_test_values:
            self.fail(f"Invalid value for cbbackup_test. Expected: {expected_cbbackup_test_values}. Got: {self.cbbackup_test}")
        if self.cbbackup_test in ["AWS", "Azure", "GCP", "localstack"]:
            # Keep the staging dir outside the node's Couchbase data path:
            # cbbackupmgr runs as root, and a root-owned dir under data_path is
            # mistaken for a stale bucket dir, failing every later rebalance
            # with {buckets_cleanup_failed,...} / {error,eacces}.
            self.obj_staging_dir_cbbackup = self.input.param("obj_staging_dir_cbbackup", "/tmp/staging_backup")
        else:
            self.obj_staging_dir_cbbackup = None

        # Continuous backup params
        self.cont_bkp_test = self.input.param("cont_bkp_test", None) # ["None","single_node","NFS","AWS", "Azure", "GCP", "localstack"]
        expected_cont_bkp_test_values = [None, "single_node", "NFS", "AWS", "Azure", "GCP", "localstack"]
        if str(self.cont_bkp_test).lower() == 'none':
            self.cont_bkp_test = None
        if self.cont_bkp_test not in expected_cont_bkp_test_values:
            self.fail(f"Invalid value for cont_bkp_test. Expected: {expected_cont_bkp_test_values}. Got: {self.cont_bkp_test}")
        if self.cont_bkp_test in ["AWS", "Azure", "GCP", "localstack"]:
            self.obj_staging_dir_cont_bkp = self.input.param("obj_staging_dir_cont_bkp", "/data/staging_cont_bkp")
        else:
            self.obj_staging_dir_cont_bkp = self.obj_staging_dir_cbbackup
        self.continuous_backup_enabled = self.input.param("continuous_backup_enabled", False)
        self.continuous_backup_interval = self.input.param("continuous_backup_interval", 5)
        self.continuous_backup_retention_period = self.input.param("continuous_backup_retention_period", 1440)
        continuous_backup_temp_dir = "/data/tmp"
        # Location where continuous backup files will be stored. This can be local path or NFS mount depending on the test configuration
        # Will be overriden in collection base if NFS is being used as the continuous backup location for the test
        self.continuous_backup_location = self.input.param(
            "continuous_backup_location", "/tmp/continuous_backup")
        self.backup_archive_dir = self.input.param("archive_dir", "/tmp/backups")
        self.backup_repo_name = self.input.param("repo_name", "test_repo")
        # Deleting any residual backups from previous test runs in the backup location before starting the test
        for server in self.servers:
            shell = RemoteMachineShellConnection(server)
            shell.execute_command(f"rm -rf {self.continuous_backup_location}/*")
            shell.execute_command(f"rm -rf {self.backup_archive_dir}/*")
            shell.execute_command(f"rm -rf {continuous_backup_temp_dir}/*")
            # No trailing glob here: with the dir empty or absent the shell
            # leaves '*' unexpanded and root creates a directory literally
            # named '*'. Anything root-owned under the data path is taken for
            # a stale bucket dir, and ns_server (running as couchbase) cannot
            # unlink it, so every later rebalance dies with
            # {buckets_cleanup_failed,...} / {error,eacces}.
            shell.execute_command(f"mkdir -p {continuous_backup_temp_dir}")
            if self.obj_staging_dir_cbbackup:
                shell.execute_command(f"rm -rf {self.obj_staging_dir_cbbackup}")
                shell.execute_command(f"mkdir -p {self.obj_staging_dir_cbbackup}")
            if self.obj_staging_dir_cont_bkp:
                shell.execute_command(f"rm -rf {self.obj_staging_dir_cont_bkp}")
                shell.execute_command(f"mkdir -p {self.obj_staging_dir_cont_bkp}")
            shell.disconnect()

        self.ipv4_only = self.input.param("ipv4_only", False)
        self.ipv6_only = self.input.param("ipv6_only", False)
        self.multiple_ca = self.input.param("multiple_ca", False)

        # To enable analytics compute storage separation
        self.analytics_compute_storage_separation = False

        self.node_utils.cleanup_pcaps(self.servers)
        self.collect_pcaps = self.input.param("collect_pcaps", False)
        if self.collect_pcaps:
            self.node_utils.start_collect_pcaps(self.servers)

        # Fusion param
        self.fusion_test = self.input.param("fusion_test", False) # Decides whether or not to setup NFS for Fusion
        self.fusion_enable = self.input.param("fusion_enable", True) # Decides whether or not to enable Fusion at the start
        self.fusion_log_store_uri = self.input.param("fusion_log_store_uri", None)
        self.fusion_region = self.input.param("fusion_region", None)
        self.fusion_upload_interval = self.input.param("fusion_upload_interval", 60)
        self.fusion_sync_rate_limit = self.input.param("fusion_sync_rate_limit", 78643200) # 75MB/s
        self.fusion_migration_rate_limit = self.input.param("fusion_migration_rate_limit", 78643200) # 75MB/s
        self.enable_sync_threshold = self.input.param("enable_sync_threshold", 100) # 100MB
        self.logstore_frag_threshold = self.input.param("logstore_frag_threshold", 0.5) # 50%
        self.fusion_max_log_size = self.input.param("fusion_max_log_size", 1073741824) # 1GB
        self.fusion_max_num_log_files = self.input.param("fusion_max_num_log_files", 100)
        self.fusion_max_upload_interval = self.input.param("fusion_max_upload_interval", 64800) # 18 hours
        self.fusion_max_pending_upload_bytes = self.input.param("fusion_max_pending_upload_bytes", 0)
        self.fusion_max_pending_upload_bytes_lwm_percentage = \
            self.input.param("fusion_max_pending_upload_bytes_lwm_percentage", 100)

        '''
        Be careful while using this flag.
        This is only and only for stand-alone tests.
        During bugs reproductions, when a crash is seen
        stop_server_on_crash will stop the server
        so that we can collect data/logs/dumps at the right time
        '''
        self.stop_server_on_crash = self.input.param("stop_server_on_crash",
                                                     False)
        self.collect_data = self.input.param("collect_data", False)
        self.validate_system_event_logs = \
            self.input.param("validate_sys_event_logs", False)

        self.nonroot = False
        self.crash_warning = self.input.param("crash_warning", False)

        self.cluster_util = ClusterUtils(self.task_manager)
        self.bucket_util = BucketUtils(self.cluster_util, self.task)
        self.encryption_util = EncryptionUtil(self.task_manager)
        global_vars.cluster_util = self.cluster_util
        global_vars.bucket_util = self.bucket_util

        # Sets internal password rotation time interval
        self.int_pwd_rotn = self.input.param("int_pwd_rotn", 1800000)

        # Populate memcached_port in case of cluster_run
        if int(self.input.servers[0].port) == ClusterRun.port:
            # This flag will be used globally to decide port_mapping stuff
            ClusterRun.is_enabled = True

        self.log_setup_status(self.__class__.__name__, "started")

        # Find the default interface on each server node
        # and flush all network rules to avoid test failures
        for server in self.servers:
            self.node_utils.populate_default_nw_interface_name(server)
            shell_conn = RemoteMachineShellConnection(server)
            ClusterUtils.flush_network_rules(shell_conn,
                                             server.default_interface)

        # Force disable TLS to avoid initial connection issues
        tasks = [self.node_utils.async_disable_tls(server)
                 for server in self.servers]
        for task in tasks:
            self.task_manager.get_task_result(task)
        # TLS is now off on every node, so drop any SSL ports a previous
        # test left on the server objects (e.g. its tearDown failed early)
        if not ClusterRun.is_enabled:
            self.set_non_ssl_ports_on_all_servers()

        cluster_name_format = "C%s"
        default_cluster_index = counter_index = 1
        num_vb = self.vbuckets or CbServer.total_vbuckets
        if len(self.input.clusters) > 1:
            # Multi cluster setup
            for _, nodes in self.input.clusters.items():
                cluster_name = cluster_name_format % counter_index
                tem_cluster = CBCluster(name=cluster_name, servers=nodes,
                                        vbuckets=num_vb)
                self.cb_clusters[cluster_name] = tem_cluster
                for index, server in enumerate(
                        self.cb_clusters[cluster_name].servers):
                    status, result = ClusterRestAPI(server).cluster_details()
                    if status:
                        is_healthy = ClusterUtils.is_node_healthy(server)
                        is_cluster_member = ClusterUtils.is_node_cluster_member(server)
                        if not is_healthy or not is_cluster_member:
                            continue
                        self.cb_clusters[cluster_name].master = server
                        # Swap servers to avoid failures within the test
                        self.cb_clusters[cluster_name].servers[0], \
                            self.cb_clusters[cluster_name].servers[index] = \
                            self.cb_clusters[cluster_name].servers[index], \
                                self.cb_clusters[cluster_name].servers[0]
                        break
                counter_index += 1
        else:
            # Single cluster
            cluster_name = cluster_name_format % counter_index
            self.cb_clusters[cluster_name] = CBCluster(name=cluster_name,
                                                       servers=[server for server in self.servers if server.type == self.servers[0].type],
                                                       vbuckets=num_vb)
            for index, server in enumerate(
                    self.cb_clusters[cluster_name].servers):
                status, result = ClusterRestAPI(server).cluster_details()
                if status:
                    is_healthy = ClusterUtils.is_node_healthy(server)
                    is_cluster_member = ClusterUtils.is_node_cluster_member(server)
                    if not is_healthy or not is_cluster_member:
                        continue
                    self.cb_clusters[cluster_name].master = server
                    # Swap servers to avoid failures within the test
                    self.cb_clusters[cluster_name].servers[0], \
                        self.cb_clusters[cluster_name].servers[index] = \
                        self.cb_clusters[cluster_name].servers[index], \
                            self.cb_clusters[cluster_name].servers[0]
                    break

        # Fetch the profile_type from the master node
        # Value will be default / serverless / columnar
        CbServer.cluster_profile = \
            self.cluster_util.get_server_profile_type(self.servers)

        # Enable use_https and enforce_tls for 'serverless' cluster testing
        # And set default bucket/cluster setting values to tests
        if CbServer.cluster_profile == "serverless":
            self.use_https = True
            self.enforce_tls = True
            self.encryption_level = "strict"

            self.bucket_storage = Bucket.StorageBackend.magma
            self.num_replicas = Bucket.ReplicaNum.TWO
            self.server_groups = "test_zone_1:test_zone_2:test_zone_3"

        if self.use_https:
            CbServer.use_https = True

        # Delay param are not 'None', then create dict for each server
        if self.network_delay_between_nodes is not None:
            t_val = self.network_delay_between_nodes
            self.network_delay_between_nodes = dict()
            for server in self.servers:
                self.network_delay_between_nodes[server] = t_val
        if self.network_delay_for_sdk is not None:
            t_val = self.network_delay_for_sdk
            self.network_delay_for_sdk = dict()
            for server in self.servers:
                self.network_delay_for_sdk[server] = t_val

        # Initialize self.cluster with first available cluster as default
        self.cluster = self.cb_clusters[cluster_name_format
                                        % default_cluster_index]
        try:
            CbServer.enterprise_edition = \
                self.cluster_util.is_enterprise_edition(self.cluster)
        except Exception as e:
            # If unable to determine if the cluster is enterprise edition
            # or not, check if its columnar cluster
            self.log.error(e)
            self.log.error("Unable to determine if the cluster is "
                           "enterprise edition or not. Check if its columnar cluster")
            if self.cluster.master.type == "analytics" or \
                    CbServer.cluster_profile == "analytics":
                CbServer.enterprise_edition = True
        if CbServer.enterprise_edition:
            self.cluster.edition = "enterprise"
        else:
            self.cluster.edition = "community"

            # Set CE specific defaults / restrictions
            self.enforce_tls = False
            self.multiple_ca = False
            CbServer.n2n_encryption = False
            CbServer.use_https = False
            self.bucket_storage = Bucket.StorageBackend.couchstore
            self.gsi_type = CbServer.IndexStorageMode.FOREST_DB
            # This is redundant since we need this to be passed
            # from config param for the test to start correctly.
            # Still doing it for consistency purpose.
            self.use_https = False

        if self.standard_buckets > 10:
            self.bucket_util.change_max_buckets(self.cluster.master,
                                                self.standard_buckets)

        for cluster_name, cluster in self.cb_clusters.items():
            # Append initial master node to the nodes_in_cluster list
            cluster.nodes_in_cluster.append(cluster.master)

            shell = RemoteMachineShellConnection(cluster.master)
            self.os_info = shell.info.type.lower()
            if self.os_info != 'windows':
                if cluster.master.ssh_username != "root":
                    self.nonroot = True
                    shell.disconnect()
                    break
            shell.disconnect()

            # SDKClientPool object for creating generic clients across tasks
            if self.sdk_client_pool is True:
                if self.load_docs_using == "default_loader":
                    cluster.sdk_client_pool = SDKClientPool()
                elif self.load_docs_using == "sirius_java_sdk":
                    # cluster.sdk_client_pool is still None in this case
                    pass

        self.log_setup_status("OnPremBaseTest", "started")
        self.aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", None)
        self.aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", None)
        self.aws_session_token = os.getenv("AWS_SESSION_TOKEN", None)
        self.aws_region = self.input.param("aws_region", "us-west-1")

        # Start: Analytics (EA) parameters
        self.runtype = self.input.param("runtype", "default")
        self.storage_provider = self.input.param("storage_provider", "aws")
        self.aws_endpoint = self.input.param("aws_endpoint", None)
        self.blob_storage_checksum_behavior = None

        if self.runtype == "onprem-columnar":
            if self.storage_provider == "aws":
                for server in self.servers:
                    if server.type == "analytics":
                        if not self._configure_aws_credentials_on_host(
                                server, self.aws_access_key, self.aws_secret_key, self.aws_session_token,
                                aws_region=self.aws_region):
                            self.log.error("Failed to configure AWS credentials on EA Analytics node")

            elif self.storage_provider == "oci":
                self.aws_access_key = os.getenv("OCI_ACCESS_KEY_ID", None)
                self.aws_secret_key = os.getenv("OCI_SECRET_ACCESS_KEY", None)
                self.aws_session_token = None
                self.aws_endpoint = self.aws_endpoint = "https://iduq5swp7nui.compat.objectstorage.us-ashburn-1.oraclecloud.com"
                self.aws_region = self.input.param("aws_region", "us-ashburn-1")
                self.blob_storage_checksum_behavior = "when_required"

            elif self.storage_provider == "netapp":
                self.aws_access_key = os.getenv("NETAPP_ACCESS_KEY_ID", None)
                self.aws_secret_key = os.getenv("NETAPP_SECRET_ACCESS_KEY", None)
                self.aws_session_token = None
                self.aws_endpoint = self.input.param("aws_endpoint", "http://172.23.105.108:10444")
                self.aws_region = self.input.param("aws_region", "us-east-1")
                self.blob_storage_checksum_behavior = "when_required"

            elif self.storage_provider == "azure":
                self.aws_access_key = os.getenv("AZURE_BLOB_ACCESS_KEY_ID", None)
                self.aws_secret_key = os.getenv("AZURE_BLOB_SECRET_ACCESS_KEY", None)
                self.aws_session_token = None
                self.aws_region = None
                self.aws_endpoint = self.input.param("aws_endpoint", "https://testeaazureblob.blob.core.windows.net")

            elif self.storage_provider == "gs":
                self.log.info("Fetching certificate file path from the env: gcp_access_file")
                self.gcs_certificate = os.getenv('gcp_access_file')
                with open(self.gcs_certificate, 'r') as file:
                    # Load JSON data from file
                    self.gcs_credentials_data = json.load(file)
                self.aws_region = None

                for server in self.servers:
                    if server.type == "analytics":
                        if not self._configure_gs_credentials_on_host(
                                server, self.gcs_credentials_data):
                            self.log.error("Failed to configure AWS credentials on EA Analytics node")

        # End: Analytics (EA) parameters

        self.nebula = self.input.param("nebula", False)
        self.nebula_details = dict()
        self.docker_containers = list()
        self.docker = None
        self.image_id = None
        try:
            # Construct dict of mem. quota percent / mb per service
            mem_quota_percent = dict()
            # Construct dict of mem. quota percent per service
            if self.kv_mem_quota_percent:
                mem_quota_percent[CbServer.Services.KV] = \
                    self.kv_mem_quota_percent
            if self.index_mem_quota_percent:
                mem_quota_percent[CbServer.Services.INDEX] = \
                    self.index_mem_quota_percent
            if self.cbas_mem_quota_percent:
                mem_quota_percent[CbServer.Services.CBAS] = \
                    self.cbas_mem_quota_percent
            if self.fts_mem_quota_percent:
                mem_quota_percent[CbServer.Services.FTS] = \
                    self.fts_mem_quota_percent
            if self.eventing_mem_quota_percent:
                mem_quota_percent[CbServer.Services.EVENTING] = \
                    self.eventing_mem_quota_percent

            if not mem_quota_percent:
                mem_quota_percent = None

            # Rotate the internal user's password at the specified interval
            self.security_util = SecurityRestAPI(self.cluster.master)
            self.security_util.set_internal_password_rotation_interval(
                self.int_pwd_rotn)

            if self.skip_setup_cleanup:
                for server in self.servers:
                    self.set_ports_for_server(server, "ssl")
                # Update current server/service map and buckets for the cluster
                for _, cluster in self.cb_clusters.items():
                    self.cluster_util.update_cluster_nodes_service_list(
                        cluster)
                    cluster.buckets = self.bucket_util.get_all_buckets(cluster)
                    cluster.nodes_in_cluster = list(set(
                        cluster.kv_nodes + cluster.fts_nodes +
                        cluster.cbas_nodes + cluster.index_nodes +
                        cluster.query_nodes + cluster.eventing_nodes +
                        cluster.backup_nodes))
                return
            else:
                for cluster_name, cluster in self.cb_clusters.items():
                    self.log.info("Delete all buckets and rebalance out "
                                  "other nodes from '%s'" % cluster_name)
                    self.cluster_util.cluster_cleanup(cluster,
                                                      self.bucket_util)

            # avoid clean up if the previous test has been tear down
            if self.case_number == 1 or self.case_number > 1000:
                if self.case_number > 1000:
                    self.log.warn("TearDown for prev test failed. Will retry")
                    self.case_number -= 1000
                self.tearDownEverything(reset_cluster_env_vars=False)

            for cluster_name, cluster in self.cb_clusters.items():
                # Check if the master node is initialized. If not, force reset
                # the cluster to avoid initial rebalance failure
                result = ClusterRestAPI(cluster.master).cluster_details()[1]
                if result == "unknown pool":
                    self.skip_cluster_reset = False
                if not self.skip_cluster_reset:
                    services = None
                    if self.services_init:
                        services = str(self.services_init.split("-")[0]) \
                            .replace(":", ",")
                    self.initialize_cluster(
                        cluster_name, cluster, services=services,
                        services_mem_quota_percent=mem_quota_percent)

                # Enable KV-rate limiting
                if self.data_service_rate_limiting:
                    status, content= ClusterRestAPI(cluster.master) \
                        .manage_global_memcached_setting(throttle_enabled="true")
                    self.assertTrue(status,
                                    msg=f"Failed to set throttling: {content}")

                if self.nebula and CbServer.cluster_profile == "serverless":
                    try:
                        # Check out nebula git repo
                        # Config nebula
                        self.log.info("launch docker container running nebula")
                        nebula_ip = self.get_executor_ip()
                        nebula_path = self.input.param("nebula_path",
                                                       "/root/direct-nebula")
                        self.create_nebula_config(nebula_path=nebula_path,
                                                  nebula_ip=nebula_ip,
                                                  cluster=cluster)
                        self.log.info("Create docker SDK client")
                        self.docker = DockerClient()
                        self.log.info("Build docker image")
                        _rand = random.randint(1, 1000)
                        self.image_id = \
                            self.docker.buildImage(nebula_path,
                                                   "directnebula-%s" % _rand)
                        self.log.info("Construct docker port mapping")
                        port_map = dict()
                        for i in range(9000, 9011):
                            i = str(i)
                            port_map.update({i: i})
                        for i in range(11000, 11011):
                            i = str(i)
                            port_map.update({i: i})
                        host_config = self.docker.portMapping(port_map)
                        self.log.info("Start Docker Container")
                        dn_container_id = self.docker.startDockerContainer(
                            host_config, self.image_id,
                            exposedPorts=port_map.keys(),
                            tag="DirectNebula-{}".format(_rand))
                        self.docker_containers.append(dn_container_id)
                        self.use_https = False
                        self.enforce_tls = False
                        CbServer.use_https = False
                        nebula = Nebula(nebula_ip, cluster.master)
                        nebula.endpoint.srv = nebula_ip
                        self.log.info("Populate Nebula object done!!")
                        self.nebula_details[cluster] = nebula
                    except Exception:
                        traceback.print_exc()
                        self.nebula = False

            # Enable dp_version
            if self.enable_dp:
                tasks = [self.node_utils.async_enable_dp(server)
                         for server in self.cluster.servers]
                for task in tasks:
                    self.task_manager.get_task_result(task)

            # Enforce tls on nodes of all clusters
            self.enable_tls_on_nodes()

            # Enable diag/eval on non-local hosts for all servers
            self.log.info("Enabling diag/eval on non-local hosts for all servers")
            for server in self.cluster.servers:
                shell = RemoteMachineShellConnection(server)
                output, error = shell.enable_diag_eval_on_non_local_hosts()
                shell.disconnect()

            # Creating encryption keys
            encryption_result = self.encryption_util.setup_encryption_at_rest(
                cluster_master=self.cluster.master,
                bypass_encryption_func=self.bypass_encryption_setting,
                create_KMIP_secret=self.create_KMIP_secret,
                enable_encryption_at_rest=self.enable_encryption_at_rest,
                enable_config_encryption_at_rest=self.enable_config_encryption_at_rest,
                enable_log_encryption_at_rest=self.enable_log_encryption_at_rest,
                enable_audit_encryption_at_rest=self.enable_audit_encryption_at_rest,
                secret_rotation_interval=self.secret_rotation_interval,
                kmip_key_uuid=self.kmip_key_uuid,
                client_certs_path=self.client_certs_path,
                KMIP_pkcs8_file_name=self.KMIP_pkcs8_file_name,
                KMIP_cert_file_name=self.KMIP_cert_file_name,
                private_key_passphrase=self.private_key_passphrase,
                kmip_host_name=self.kmip_host_name,
                KMIP_for_config_encryption=self.KMIP_for_config_encryption,
                config_dekLifetime=self.config_dekLifetime,
                config_dekRotationInterval=self.config_dekRotationInterval,
                KMIP_for_log_encryption=self.KMIP_for_log_encryption,
                log_dekLifetime=self.log_dekLifetime,
                log_dekRotationInterval=self.log_dekRotationInterval,
                KMIP_for_audit_encryption=self.KMIP_for_audit_encryption,
                audit_dekLifetime=self.audit_dekLifetime,
                audit_dekRotationInterval=self.audit_dekRotationInterval,
                enable_other_encryption_at_rest=(
                    self.enable_other_encryption_at_rest),
                other_dekLifetime=self.other_dekLifetime,
                other_dekRotationInterval=self.other_dekRotationInterval
            )

            # Set the returned IDs back to self
            self.encryption_util.set_encryption_ids(self, encryption_result)


            if self.use_https:
                if ClusterRun.is_enabled:
                    for index, server in enumerate(self.input.servers):
                        server.port = ClusterRun.port + (1 * index)
                        # If undefined in node.ini under 'memcached_port'
                        if server.memcached_port is CbServer.memcached_port:
                            server.memcached_port = \
                                ClusterRun.memcached_port + (2 * index)
                        if self.use_https:
                            server.port = int(server.port) + 10000
                            server.memcached_port = \
                                ClusterRun.ssl_memcached_port - (4 * index)
                else:
                    self.set_ssl_ports_on_all_servers()
            reload(cb_constants)

            # Update initial service map for the master node
            self.cluster_util.update_cluster_nodes_service_list(self.cluster)

            # Enforce IPv4 or IPv6 or both
            if self.ipv4_only or self.ipv6_only:
                for _, cluster in self.cb_clusters.items():
                    status, msg = self.cluster_util.\
                        enable_disable_ip_address_family_type(
                            cluster, True, self.ipv4_only, self.ipv6_only)
                    if not status:
                        self.fail(msg)

            self.standard = self.input.param("standard", "pkcs8")
            self.passphrase_type = \
                self.input.param("passphrase_type", "script")
            self.encryption_type = \
                self.input.param("encryption_type", "aes256")

            for cluster_name, cluster in self.cb_clusters.items():
                self.modify_cluster_settings(cluster)

            # Track test start time only if we need system log validation
            if self.validate_system_event_logs:
                self.system_events.set_test_start_time()
            self.log_setup_status("OnPremBaseTest", "finished")
            self.__log("started")
        except Exception as e:
            traceback.print_exc()
            self.set_non_ssl_ports_on_all_servers()
            self.task.shutdown(force=True)
            self.fail(e)
        finally:
            # Track test start time only if we need system log validation
            if self.validate_system_event_logs:
                self.system_events.set_test_start_time()

            self.log_setup_status("OnPremBaseTest", "finished")

    def initialize_cluster(self, cluster_name, cluster, services=None,
                           services_mem_quota_percent=None):
        self.node_utils.reset_cluster_nodes(self.cluster_util, cluster)
        self.cluster_util.wait_for_ns_servers_or_assert(cluster.servers)
        self.sleep(5, "Wait for nodes to become ready after reset")

        self.log.info("Initializing cluster : {0}".format(cluster_name))
        # This check is to set up compute storage separation for
        # analytics in serverless mode
        self.aws_bucket_created = False

        self.columnar_aws_access_key = self.input.param("columnar_aws_access_key",
                                                        self.aws_access_key)
        self.columnar_aws_secret_key = self.input.param("columnar_aws_secret_key",
                                                        self.aws_secret_key)

        if self.storage_provider == "azure" and not self.columnar_aws_secret_key.endswith("=="):
            self.columnar_aws_secret_key = self.columnar_aws_secret_key + "=="
            self.aws_secret_key = self.aws_secret_key + "=="
        self.columnar_aws_region = self.input.param("columnar_aws_region",
                                                           self.aws_region)
        self.columnar_aws_session_token = self.input.param("columnar_aws_session_token",
                                                           self.aws_session_token)
        self.columnar_aws_bucket_created = False
        self.columnar_aws_endpoint = self.input.param("columnar_aws_endpoint",
                                                      self.aws_endpoint)
        if (self.analytics_compute_storage_separation or
                CbServer.cluster_profile == "analytics" or cluster.master.type == "analytics"):
            services_mem_quota_percent = dict()
            services_mem_quota_percent[CbServer.Services.CBAS] = 80
            services_mem_quota_percent[CbServer.Services.KV] = 10
            self.columnar_s3_obj = S3(self.columnar_aws_access_key, self.columnar_aws_secret_key,
                             session_token=self.columnar_aws_session_token,
                             region=self.columnar_aws_region,
                             endpoint_url=self.columnar_aws_endpoint,
                             checksum_behavior=self.blob_storage_checksum_behavior)
            self.columnar_azure_bucket_created = False
            self.columnar_gs_bucket_created = False

            if self.storage_provider == "azure":
                self.azure_client = Azure(
                    account_name=self.columnar_aws_access_key,
                    account_key=self.columnar_aws_secret_key)
                self.log.info("Account Name {0}".format(self.columnar_aws_access_key))
                self.log.info("Account key {0}".format(self.columnar_aws_secret_key))
                self.columnar_azure_bucket_name = "columnar-build-sanity-" + str(int(
                    time.time()))

                if self.azure_client.create_container(self.columnar_azure_bucket_name):
                    self.columnar_azure_bucket_created = True
                    self.columnar_aws_bucket_name = self.columnar_azure_bucket_name
                else:
                    self.fail("Creating Azure container - {0}. Failed.".format(
                        self.columnar_azure_bucket_name))
            elif self.storage_provider == "gs":
                self.columnar_gs_bucket_name = "columnar-build-sanity-" + str(int(
                    time.time()))
                self.gcs_client = GCS(self.gcs_credentials_data)
                self.log.info("Creating GCS bucket {}".format(self.columnar_gs_bucket_name))
                if self.gcs_client.create_bucket(self.columnar_gs_bucket_name):
                    self.columnar_gs_bucket_created = True
                    self.columnar_aws_bucket_name = self.columnar_gs_bucket_name
                else:
                    self.fail("Creating GCS bucket - {0}. Failed.".format(
                        self.columnar_gs_bucket_name))
            else:
                for i in range(5):
                    try:
                        self.columnar_aws_bucket_name = "columnar-build-sanity-" + str(int(
                            time.time()))
                        self.log.info("Creating S3 bucket {}".format(self.columnar_aws_bucket_name))
                        self.columnar_aws_bucket_created = self.columnar_s3_obj.create_bucket(
                            self.columnar_aws_bucket_name, self.columnar_aws_region)
                        break
                    except Exception as e:
                        self.log.error(
                            "Creating S3 bucket - {0} in region {1}. "
                            "Failed.".format(
                                self.columnar_aws_bucket_name, self.columnar_aws_region))
                        self.log.error(str(e))
                if not self.columnar_aws_bucket_created:
                    self.fail("Unable to create S3 bucket.")

            self.log.info("Setup compute storage separation for analytics")
            status = self.configure_compute_storage_separation_for_analytics(
                server=cluster.master, aws_access_key=self.columnar_aws_access_key,
                aws_secret_key=self.columnar_aws_secret_key,
                aws_bucket_name=self.columnar_aws_bucket_name,
                aws_bucket_region=self.columnar_aws_region)
            if not status:
                self.fail("Failed to put aws credentials to analytics, "
                          "request error")

        if not services:
            master_services = self.cluster_util.get_services(
                cluster.servers[:1], self.services_init, start_node=0)
        else:
            master_services = self.cluster_util.get_services(
                cluster.servers[:1], services, start_node=0)
        if master_services is not None:
            master_services = master_services[0].split(",")

        self._initialize_nodes(
            self.task,
            cluster,
            self.disabled_consistent_view,
            self.rebalanceIndexWaitingDisabled,
            self.rebalanceIndexPausingDisabled,
            self.maxParallelIndexers,
            self.maxParallelReplicaIndexers,
            self.port,
            self.quota_percent,
            services=master_services,
            services_mem_quota_percent=services_mem_quota_percent)

        self.cluster_util.change_env_variables(cluster)
        self.cluster_util.change_checkpoint_params(cluster)
        self.log.info("Cluster %s initialized" % cluster_name)

    def modify_cluster_settings(self, cluster):
        if self.log_info:
            self.cluster_util.change_log_info(cluster, self.log_info)
        if self.log_location:
            self.cluster_util.change_log_location(cluster, self.log_location)
        if self.stat_info:
            self.cluster_util.change_stat_info(cluster, self.stat_info)
        if self.port_info:
            self.cluster_util.change_port_info(cluster, self.port_info)
        if self.port:
            self.port = self.port
        if self.minimum_bucket_replica is not None:
            rest = RestConnection(cluster.master)
            status, content = rest.set_minimum_bucket_replica_for_cluster(
                self.minimum_bucket_replica)
            self.assertTrue(status, "minimum replica setting failed to update")
            self.num_replicas = self.minimum_bucket_replica

    def start_fetch_pcaps(self, is_test_failed):
        log_path = TestInputSingleton.input.param("logs_folder", "/tmp")
        self.node_utils.start_fetch_pcaps(self.servers, log_path,
                                          is_test_failed)

    def set_ports_for_server(self, server, port_type="non_ssl"):
        self.log.debug("Setting %s ports for server %s" % (port_type, server))
        if port_type == "non_ssl":
            server.port = CbServer.port
            server.memcached_port = CbServer.memcached_port
            server.fts_port = CbServer.fts_port
            server.index_port = CbServer.index_port
            server.n1ql_port = CbServer.n1ql_port
            server.cbas_port = CbServer.cbas_port
            server.eventing_port = CbServer.eventing_port
        elif port_type == "ssl":
            server.port = CbServer.ssl_port
            server.memcached_port = CbServer.ssl_memcached_port
            server.fts_port = CbServer.ssl_fts_port
            server.index_port = CbServer.ssl_index_port
            server.n1ql_port = CbServer.ssl_n1ql_port
            server.cbas_port = CbServer.ssl_cbas_port
            server.eventing_port = CbServer.ssl_eventing_port

    def set_non_ssl_ports_on_all_servers(self):
        """
        Reset every server object to non-SSL ports.
        For multi-cluster ini files, input.clusters and input.servers hold
        separate objects for the same node, and enable_tls_on_nodes moves
        the cluster objects to SSL ports. Resetting only input.servers
        leaves cluster.master on 18091 once TLS is disabled, so plain
        http requests to it fail with a TLS alert.
        """
        self._set_ports_on_all_servers("non_ssl")

    def set_ssl_ports_on_all_servers(self):
        """
        Move every server object to SSL ports.
        With CbServer.use_https set, get_nodes() reports each node on its
        SSL port. For multi-cluster ini files the cluster objects are
        separate from input.servers, so moving only input.servers leaves
        cluster.servers on 8091. update_cluster_nodes_service_list()
        then matches no node, and validate_orchestrator_selection() finds
        no candidate orchestrator, failing every rebalance for any
        encryption_level other than 'strict'.
        """
        self._set_ports_on_all_servers("ssl")

    def _set_ports_on_all_servers(self, port_type):
        servers = list(self.input.servers)
        for nodes in self.input.clusters.values():
            servers.extend(nodes)
        for cluster in getattr(self, "cb_clusters", {}).values():
            servers.extend(cluster.servers)
            if getattr(cluster, "master", None):
                servers.append(cluster.master)
        done = set()
        for server in servers:
            if id(server) not in done:
                done.add(id(server))
                self.set_ports_for_server(server, port_type)

    def enforce_tls_and_set_ports(self, cluster_nodes):
        """
        Enforce TLS on the cluster (via master node) and update all
        server objects to use SSL ports.
        Intended for additional clusters not covered by enable_tls_on_nodes.
        """
        if self.enforce_tls:
            task = self.node_utils.async_enable_tls(
                cluster_nodes[0], self.encryption_level)
            self.task_manager.get_task_result(task)
        if CbServer.use_https:
            for node in cluster_nodes:
                self.set_ports_for_server(node, "ssl")

    def enable_tls_on_nodes(self):
        if self.enforce_tls:
            retry_count = self.input.param("tls_retry_count", 3)
            CbServer.n2n_encryption = True
            if self.use_https:
                CbServer.use_https = True
            retry = 0
            status = False
            while retry < retry_count:
                for _, cluster in self.cb_clusters.items():
                    status = True
                    task = self.node_utils.async_enable_tls(
                        cluster.master, self.encryption_level)
                    self.task_manager.get_task_result(task)
                    self.log.info("Validating if services obey tls only "
                                  "on servers {0}".format(cluster.servers))
                    if CbServer.cluster_profile != "serverless":
                        if ClusterUtils.get_encryption_level_on_node(
                                self.cluster.master) != self.encryption_level:
                            status = False
                    if self.encryption_level == "strict":
                        self.sleep(120, "waiting after enabling TLS")
                        status = self.cluster_util.check_if_services_obey_tls(
                            cluster.servers)
                        # 'strict' disables the plaintext port; sync server
                        # objects to SSL ports so later SDK/loader connects
                        # (e.g. Sirius Java SDK) don't bootstrap against it.
                        for server in cluster.servers:
                            self.set_ports_for_server(server, "ssl")
                if status:
                    break
                else:
                    retry += 1
                    self.sleep(10, "Retrying enforcing TLS on servers")
            else:
                self.fail("Services did not honor enforce tls")

    def tearDown(self):
        if hasattr(self, "docker_containers"):
            for container in self.docker_containers:
                self.docker.killContainer(container)
                self.log.info("Container {} killed/removed".format(container))

        if hasattr(self, "docker"):
            if self.docker is not None:
                if self.image_id is not None:
                    self.docker.deleteImage(self.image_id)
                self.docker.close()
        # Perform system event log validation and get failures (if any)
        sys_event_validation_failure = None
        if self.validate_system_event_logs:
            sys_event_validation_failure = \
                self.system_events.validate(self.cluster.master)

        if self.enable_encryption_at_rest:
            rest = RestConnection(self.cluster.master)
            for bucket in self.cluster.buckets:
                issues = rest.validate_for_encryption_at_rest_issues(bucket)
                if issues is None:
                    self.log.info("unable to reterive info from the "
                                  "bucket ".format(bucket))
                elif len(issues) > 0:
                    self.fail("Issues found in bucket related to encryption at rest {0} : {1}".format(bucket, issues))

        if self.ipv4_only or self.ipv6_only:
            for _, cluster in self.cb_clusters.items():
                self.cluster_util.enable_disable_ip_address_family_type(
                    cluster, False, self.ipv4_only, self.ipv6_only)

        # Disable n2n encryption on nodes of all clusters
        if self.use_https:
            if self.enforce_tls:
                for _, cluster in self.cb_clusters.items():
                    task = self.node_utils.async_disable_tls(cluster.master)
                    self.task_manager.get_task_result(task)
            # Set CbServer.use_https to False when
            # n2n encryption level is not strict
            CbServer.use_https = False
            CbServer.n2n_encryption = False
            if ClusterRun.is_enabled:
                for index, server in enumerate(self.input.servers):
                    server.port = server.port - 10000
                    server.memcached_port = \
                        ClusterRun.memcached_port + (2 * index)
            else:
                self.set_non_ssl_ports_on_all_servers()

        for _, cluster in self.cb_clusters.items():
            if self.multiple_ca:
                CbServer.use_https = False
                rest = RestConnection(cluster.master)
                rest.delete_builtin_user("cbadminbucket")
                x509 = x509main(host=cluster.master)
                x509.teardown_certs(servers=cluster.servers)

            if cluster.sdk_client_pool:
                cluster.sdk_client_pool.shutdown()

        result = self.check_coredump_exist(self.servers, force_collect=True)
        if not self.skip_teardown_cleanup:
            self.tearDownEverything()
        if not self.crash_warning:
            self.assertFalse(result, msg="Cb_log file validation failed")
        if self.crash_warning and result:
            self.log.warn("CRASH | CRITICAL | WARN messages found in cb_logs")

        if self.collect_pcaps:
            self.log.info("Starting Pcaps collection!!")
            self.start_fetch_pcaps(is_test_failed=self.is_test_failed())

        # Fail test in case of sys_event_logging failure
        if (not self.is_test_failed()) and sys_event_validation_failure:
            self.fail(sys_event_validation_failure)
        elif sys_event_validation_failure:
            self.log.critical("System event log validation failed: %s"
                              % sys_event_validation_failure)

        # Always restore FBR to default (True) for all clusters.
        # Skip analytics-type cluster masters: file-based rebalance is a
        # KV/data-service-only setting and enterprise-analytics does not
        # expose it.  Attempting to call it on a columnar node raises
        # ServerUnavailableException when the service is mid-restart.
        for _, cluster in self.cb_clusters.items():
            if cluster.master.type == CbServer.Services.COLUMNAR:
                continue
            self.cluster_util.set_file_based_rebalance(
                cluster.master, enabled=True)

        if self.runtype == "onprem-columnar" and self.storage_provider == "aws":
            for server in self.servers:
                if server.type == "analytics":
                    if not self._remove_aws_credentials_from_host(server):
                        self.log.error("Failed to remove AWS credentials on EA Analytics node")

        # Clean NFS shared dir contents after each fusion test.
        # This gives the next test in the conf file a clean empty directory.
        if getattr(self, 'fusion_test', False) and getattr(self, 'skip_fusion_setup', False):
            try:
                nfs_server = getattr(self, 'nfs_server', None)
                nfs_server_path = getattr(self, 'nfs_server_path', None)
                if nfs_server and nfs_server_path:
                    nfs_base_path = "/".join(nfs_server_path.split("/")[:-1])
                    nfs_cleanup_cmd = f"rm -rf {nfs_base_path}/*"
                    self.log.info(f"Cleaning NFS shared dir after test: {nfs_cleanup_cmd}")
                    ssh = RemoteMachineShellConnection(nfs_server)
                    ssh.execute_command(nfs_cleanup_cmd)
                    ssh.disconnect()
                    self.log.info(f"NFS shared dir cleaned: {nfs_base_path}")
            except Exception as e:
                self.log.warning(f"Failed to clean NFS shared dir in tearDown: {e}")

        self.shutdown_task_manager()

    def tearDownEverything(self, reset_cluster_env_vars=True):
        for cluster_name, cluster in self.cb_clusters.items():
            try:
                test_failed = self.is_test_failed()
                if test_failed:
                    # Collect logs because we have not shut things down
                    if self.get_cbcollect_info:
                        self.fetch_cb_collect_logs()
                    get_trace = \
                        TestInputSingleton.input.param("get_trace", None)
                    if get_trace:
                        tasks = [
                            self.node_utils.async_get_trace(server, get_trace)
                            for server in cluster.servers]
                        for task in tasks:
                            self.task_manager.get_task_result(task)
                    else:
                        self.log.critical("Skipping get_trace !!")

                rest = ClusterRestAPI(cluster.master)
                status, content = rest.cluster_details()
                if status and "alerts" in content and content["alerts"]:
                    self.log.warn(f"Alerts found: {content['alerts']}")
            except BaseException as e:
                # kill memcached
                traceback.print_exc()
                self.log.warning("Killing memcached due to {0}".format(e))
                self.cluster_util.kill_memcached(cluster)
                # Increase case_number to retry tearDown in setup for next test
                self.case_number += 1000
            finally:
                if reset_cluster_env_vars and cluster.vbuckets != 1024:
                    self.log.critical("Resetting server env variables")
                    # Remove buckets to avoid failures while updating vb config
                    self.bucket_util.delete_all_buckets(cluster)
                    self.cluster_util.reset_env_variables(cluster)

                if self.runtype == "onprem-columnar":
                    # Doing this only for Enterprise Analytics edition
                    # to avoid unwanted cleanup for default server runs
                    self.log.info("Delete all buckets and rebalance out "
                                  "other nodes from '%s'" % cluster_name)
                    self.cluster_util.cluster_cleanup(cluster,
                                                        self.bucket_util)
                    if not self.skip_cluster_reset:
                        self.log.info("Resetting cluster nodes")
                        self.node_utils.reset_cluster_nodes(
                            self.cluster_util, cluster)

        # Stop the analytics service on columnar nodes before deleting the
        # cloud storage bucket.
        #
        # Why this matters:
        #   reset_cluster_nodes() sends a REST reset that triggers a process
        #   restart but returns before the service has fully stopped.
        #   CloudGuardian (running inside enterprise-analytics) keeps polling
        #   S3 on a background thread.  If we delete the bucket while it is
        #   still alive it sees "topology not found", wipes the local metadata
        #   cache, and the node enters an illegal bootstrap state for the next
        #   test.
        if self.analytics_compute_storage_separation:
            self.log.info("Stopping enterprise-analytics service on columnar "
                          "nodes before deleting cloud storage bucket")
            for _cluster_name, cluster in self.cb_clusters.items():
                for server in cluster.servers:
                    if server.type == CbServer.Services.COLUMNAR:
                        try:
                            shell = RemoteMachineShellConnection(server)
                            shell.stop_enterprise_analytics()
                            shell.disconnect()
                            self.log.info(
                                "Stopped enterprise-analytics on {}".format(
                                    server.ip))
                        except Exception as e:
                            self.log.warning(
                                "Failed to stop enterprise-analytics on "
                                "{}: {}".format(server.ip, e))

        # delete aws bucket that was created for compute storage separation
        if (self.analytics_compute_storage_separation and
                getattr(self, "columnar_aws_bucket_created", False)):
            self.log.info("Deleting AWS S3 bucket - {}".format(
                self.columnar_aws_bucket_name))
            if not self.columnar_s3_obj.delete_bucket(self.columnar_aws_bucket_name):
                self.log.error("AWS bucket failed to delete - {}".format(
                    self.columnar_aws_bucket_name))
        elif self.analytics_compute_storage_separation and getattr(self, "columnar_azure_bucket_created", False):
            self.log.info("Deleting Azure container - {}".format(
                self.columnar_azure_bucket_name))
            if not self.azure_client.delete_container(self.columnar_azure_bucket_name):
                self.log.error("Azure container {} failed to delete.".format(self.columnar_azure_bucket_name))
        elif self.analytics_compute_storage_separation and getattr(self, "columnar_gs_bucket_created", False):
            self.log.info("Deleting GCS bucket - {}".format(
                self.columnar_gs_bucket_name))
            if not self.gcs_client.delete_bucket(self.columnar_gs_bucket_name):
                self.log.error("GCS bucket {} failed to delete.".format(
                    self.columnar_gs_bucket_name))

        # Restart enterprise-analytics after bucket deletion so that the
        # analytics node is reachable for the rest of tearDown
        if self.analytics_compute_storage_separation:
            for _cluster_name, cluster in self.cb_clusters.items():
                for server in cluster.servers:
                    if server.type == CbServer.Services.COLUMNAR:
                        try:
                            shell = RemoteMachineShellConnection(server)
                            shell.start_enterprise_analytics()
                            shell.disconnect()
                            self.log.info(
                                "Restarted enterprise-analytics on {}".format(
                                    server.ip))
                        except Exception as e:
                            self.log.warning(
                                "Failed to restart enterprise-analytics on "
                                "{}: {}".format(server.ip, e))

        # Deleting all backups from test runs in the backup location
        for server in self.servers:
            shell = RemoteMachineShellConnection(server)
            shell.execute_command(f"rm -rf {self.continuous_backup_location}/*")
            shell.execute_command(f"rm -rf {self.backup_archive_dir}/*")
            shell.disconnect()

        self.infra_log.info("========== tasks in thread pool ==========")
        self.task_manager.print_tasks_in_pool()
        self.infra_log.info("==========================================")

    def __log(self, status):
        try:
            msg = "{0}: {1} {2}" \
                .format(datetime.now(), self._testMethodName, status)
            ClusterRestAPI(self.servers[0]).log_client_error(msg)
        except Exception as e:
            self.log.warning("Exception during REST log_client_error: %s" % e)

    def _prepare_node_paths(self, server):
        """Create and set ownership for data/index/cbas/eventing paths
        so that initialize_node() can set them successfully.
        Removes immutable attr (chattr -i) on all path components which
        blocks mkdir under /data."""
        path_list = [server.data_path, server.cbas_path,
                     server.eventing_path, server.index_path]
        paths = " ".join(filter(None, path_list))
        if not paths:
            return
        shell = RemoteMachineShellConnection(server)
        try:
            chattr_paths = set()
            for p in paths.split():
                parts = p.strip("/").split("/")
                for i in range(1, len(parts) + 1):
                    chattr_paths.add("/" + "/".join(parts[:i]))
            chattr_str = " ".join(sorted(chattr_paths))
            rm_cmds = "rm -rf %s ; " % format(
                ' '.join(f'{p}/*' for p in paths.split()))
            shell.execute_command(
                f"chattr -i {chattr_str} ;"
                f"{rm_cmds}"
                f"mkdir -p {paths} ;"
                f"chown -R couchbase:couchbase {paths}")
        finally:
            shell.disconnect()

    def _initialize_nodes(self, task, cluster, disabled_consistent_view=None,
                          rebalance_index_waiting_disabled=None,
                          rebalance_index_pausing_disabled=None,
                          max_parallel_indexers=None,
                          max_parallel_replica_indexers=None,
                          port=None, quota_percent=None, services=None,
                          services_mem_quota_percent=None):
        quota = 0
        init_tasks = list()
        ssh_sessions = dict()

        # Open ssh_connections for command execution
        for server in cluster.servers:
            ssh_sessions[server.ip] = RemoteMachineShellConnection(server)
        for server in cluster.servers:
            # Make sure that data_and index_path are writable by couchbase user
            if self.create_KMIP_secret:
                self.get_KMIP_certificate(server)

            # Check if this is a Windows server and set appropriate paths
            is_windows = ssh_sessions[server.ip].info.distribution_type.lower() == 'windows'

            # Set paths and execute platform-specific commands
            if is_windows:
                # Define Windows path components
                couchbase_data_path = "Couchbase/Server/var/lib/couchbase/data"
                windows_couchbase_path = f"C:/Program Files/{couchbase_data_path}"
                cygwin_couchbase_path = f"/cygdrive/c/Program\\ Files/{couchbase_data_path}"

                # Always use Windows paths for Windows servers (for Couchbase API calls)
                server.data_path = windows_couchbase_path
                server.index_path = windows_couchbase_path
                server.cbas_path = windows_couchbase_path
                server.eventing_path = windows_couchbase_path

                # Use Cygwin paths for shell commands and create directories
                paths = cygwin_couchbase_path
                ssh_sessions[server.ip].execute_command(f"mkdir -p {paths}")
            else:
                # For Linux servers, prepare paths (chattr, clean, mkdir, chown)
                self._prepare_node_paths(server)

            status, content = ClusterRestAPI(server).initialize_node(
                server.rest_username,
                server.rest_password,
                data_path=server.data_path,
                index_path=server.index_path,
                cbas_path=server.cbas_path,
                eventing_path=server.eventing_path)
            if not status:
                self.log.error(f"Init node failed: {content}")
                self.log.error(f"Data path: {server.data_path}")
                self.log.error(f"Index path: {server.index_path}")
                self.log.error(f"Cbas path: {server.cbas_path}")
                self.log.error(f"Eventing path: {server.eventing_path}")
                self.assertTrue(status, f"Init node failed: {content}")

            # We need to initialize only the master node
            if cluster.master != server:
                continue

            init_port = port or server.port or '8091'
            assigned_services = services
            init_tasks.append(
                task.async_init_node(
                    server, disabled_consistent_view,
                    rebalance_index_waiting_disabled,
                    rebalance_index_pausing_disabled,
                    max_parallel_indexers,
                    max_parallel_replica_indexers, init_port,
                    quota_percent, services=assigned_services,
                    gsi_type=self.gsi_type,
                    services_mem_quota_percent=services_mem_quota_percent,
                    cluster_edition=self.cluster.edition))
        for _task in init_tasks:
            node_quota = self.task_manager.get_task_result(_task)
            if node_quota < quota or quota == 0:
                quota = node_quota
        if quota < 100 and not len(set([server.ip
                                        for server in self.servers])) == 1:
            self.log.warn("RAM quota was defined less than 100 MB:")
            for server in cluster.servers:
                ram = ssh_sessions[server.ip].extract_remote_info().ram
                self.log.debug("Node: {0}: RAM: {1}".format(server.ip, ram))

        # Close all ssh_connections
        for server in cluster.servers:
            ssh_sessions[server.ip].disconnect()

        if self.jre_path:
            for server in cluster.servers:
                rest = RestConnection(server)
                rest.set_jre_path(self.jre_path)
        return quota

    def get_KMIP_certificate(self, node):
        shell = RemoteMachineShellConnection(node)
        try:
            mkdir_command = "mkdir -p " + self.client_certs_path
            shell.execute_command(mkdir_command)
            install_sshpass = "yum install -y sshpass || apt install -y sshpass"
            shell.execute_command(install_sshpass)
            scp_command = (
                "sshpass -p '{pw}' scp -r "
                "-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "
                "root@{ip}:{path}* "
                "{dest}"
            ).format(
                pw=self.kmip_password,
                ip=self.kmip_ip,
                dest=self.client_certs_path,
                path=self.kmip_cert_path
            )
            output = shell.execute_command(scp_command)
            chown_command = "chown -R couchbase:couchbase " + self.client_certs_path
            shell.execute_command(chown_command)
        finally:
            shell.disconnect()

    def fetch_cb_collect_logs(self):
        log_path = TestInputSingleton.input.param("logs_folder", "/tmp")
        is_single_node_server = len(self.servers) == 1
        for _, cluster in self.cb_clusters.items():
            rest = ClusterRestAPI(cluster.master)
            nodes = self.cluster_util.get_nodes(cluster.master, inactive_added=True,
                                                inactive_failed=True)
            # Creating cluster_util object to handle multi_cluster scenario
            status = self.cluster_util.trigger_cb_collect_on_cluster(
                rest, nodes,
                is_single_node_server)

            if status is True:
                self.cluster_util.wait_for_cb_collect_to_complete(cluster)
                self.cluster_util.copy_cb_collect_logs(
                    nodes, cluster, log_path)
            else:
                self.log.error("API perform_cb_collect returned False")

    def check_coredump_exist(self, servers, force_collect=False,
                            skip_core_dump_check=False):
        if self.input.param("skip_core_dump_check", False) or skip_core_dump_check:
            return False
        bin_cb = os_constants.Linux.COUCHBASE_BIN_PATH
        lib_cb = os_constants.Linux.COUCHBASE_LIB_PATH
        crash_dir_win = os_constants.Windows.COUCHBASE_CRASH_PATH_RAW
        result = False
        self.data_sets = dict()

        def find_index_of(str_list, sub_string):
            for i in range(len(str_list)):
                if sub_string in str_list[i]:
                    return i
            return -1

        def get_gdb(gdb_shell, dmp_path, dmp_name):
            dmp_file = dmp_path + dmp_name
            core_file = dmp_path + dmp_name.strip(".dmp") + ".core"
            gdb_shell.execute_command("rm -rf " + core_file)
            core_cmd = "/" + bin_cb + "minidump-2-core " + dmp_file + " > " + core_file
            print("running: %s" % core_cmd)
            gdb_shell.execute_command(core_cmd)
            gdb = "gdb --batch {} -c {} -ex \"bt full\" -ex quit"\
                .format(os.path.join(bin_cb, "memcached"), core_file)
            print("running: %s" % gdb)
            result = gdb_shell.execute_command(gdb)[0]
            t_index = find_index_of(result, "Core was generated by")
            result = result[t_index:]
            result = " ".join(result)
            return result

        def get_full_thread_dump(shell):
            cmd = 'gdb -p `(pidof memcached)` -ex "thread apply all bt" -ex detach -ex quit'
            print("running: %s" % cmd)
            thread_dump = shell.execute_command(cmd)[0]
            index = find_index_of(
                thread_dump, "Thread debugging using libthread_db enabled")
            result = " ".join(thread_dump[index:])
            return result

        def run_cbanalyze_core(shell, core_file):
            cbanalyze_core = os.path.join(bin_cb, "tools/cbanalyze-core")
            cmd = '%s %s' % (cbanalyze_core, core_file)
            print("running: %s" % cmd)
            shell.execute_command(cmd)[0]
            cbanalyze_log = core_file + ".log"
            if shell.file_exists(os.path.dirname(cbanalyze_log), os.path.basename(cbanalyze_log)):
                log_path = TestInputSingleton.input.param("logs_folder", "/tmp")
                shell.get_file(os.path.dirname(cbanalyze_log), os.path.basename(cbanalyze_log), log_path)

        def check_logs(grep_output_list):
            """
            Check grep output for timestamps and compare with test start time.
            Returns True only if a timestamp is found AND it's after test start time.
            Returns False if no timestamp is found or all timestamps are before test start.
            Note: This method works only if slave's time(timezone) matches
                  that of VM's. Else it won't be possible to compare timestamps
            """
            result = check_logs_for_timestamp(grep_output_list, self.start_timestamp)
            if result:
                self.log.info("Found logs with timestamp after test start")
            else:
                self.log.info("No logs found after test start (or no timestamps found)")
            return result

        # check_error_patterns is imported from couchbase_helper.log_utils
        # for better testability

        for idx, server in enumerate(servers):
            self.log.info(f"{server.ip} - Parsing logs for error/critical "
                          f"string patterns")
            if server.type == "analytics":
                lib_cb = os_constants.LinuxEnterpriseAnalytics.COUCHBASE_LIB_PATH
                bin_cb = os_constants.LinuxEnterpriseAnalytics.COUCHBASE_BIN_PATH
            else:
                lib_cb = os_constants.Linux.COUCHBASE_LIB_PATH
                bin_cb = os_constants.Linux.COUCHBASE_BIN_PATH
            shell = RemoteMachineShellConnection(server)
            crash_dir = lib_cb + "crash/"
            if shell.info.type.lower() == "windows":
                crash_dir = crash_dir_win
            if int(server.port) in range(ClusterRun.port,
                                         ClusterRun.port + 10):
                crash_dir = os.path.join(
                    TestInputSingleton.input.servers[0].cli_path,
                    "ns_server", "data",
                    "n_%s" % str(idx), "crash")
            dmp_files = shell.execute_command("ls -lt " + crash_dir)[0]
            dmp_files = [f for f in dmp_files if ".core" not in f]
            dmp_files = [f for f in dmp_files if "total" not in f]
            dmp_files = [f.split()[-1] for f in dmp_files if ".core" not in f]
            dmp_files = [f.strip("\n") for f in dmp_files]
            if dmp_files:
                print("#"*30)
                print("%s: %d core dump seen" % (server.ip, len(dmp_files)))
                print("%s: Stack Trace of first crash - %s\n%s"
                      % (server.ip, dmp_files[-1],
                         get_gdb(shell, crash_dir, dmp_files[-1])))
                print("#"*30)
                result = get_full_thread_dump(shell)
                print(result)
                if self.stop_server_on_crash:
                    shell.stop_couchbase()
                result = True
            else:
                self.log.debug(server.ip + ": No crash files found")

            logs_dir = lib_cb + "logs/"
            if int(server.port) in range(ClusterRun.port,
                                         ClusterRun.port + 10):
                logs_dir = os.path.join(
                    TestInputSingleton.input.servers[0].cli_path,
                    "ns_server", "logs", "n_%s" % str(idx))

            # Perform log file searching based on the input yaml config
            with open("lib/couchbase_helper/error_log_config.yaml", "r") as fp:
                y_data = yaml.safe_load(fp)

            for file_data in y_data["file_name_patterns"]:
                log_files = shell.execute_command(
                    "ls " + os.path.join(logs_dir, file_data['file']))[0]

                if len(log_files) == 0:
                    self.log.debug("%s: No '%s' files found"
                                   % (server.ip, file_data['file']))
                    continue

                if 'target_file_index' in file_data:
                    log_files = [
                        log_files[int(file_data['target_file_index'])]
                    ]

                for log_file in log_files:
                    log_file = log_file.strip("\n")
                    pattern_to_grep = []
                    err_pattern = []
                    exclude_pattern = []
                    if 'exclude_patterns' in file_data:
                        for pattern in file_data['exclude_patterns']:
                            exclude_pattern.append(pattern['string'])
                    if 'grep_for' in file_data:
                        for grep_pattern_of_log_file in file_data['grep_for']:
                            pattern_to_grep.append(grep_pattern_of_log_file)
                    for common_grep_pattern in y_data["common_patterns"]['grep_for']:
                        pattern_to_grep.append(common_grep_pattern)
                    for grep_pattern in pattern_to_grep:
                        grep_for_str = grep_pattern['string']
                        if 'error_patterns' in grep_pattern:
                            err_pattern = grep_pattern['error_patterns']
                        if 'exclude_patterns' in grep_pattern:
                            exclude_pattern = grep_pattern['exclude_patterns']

                        cmd_to_run = f'grep -r "{grep_for_str}" {log_file}'
                        if exclude_pattern:
                            for pattern in exclude_pattern:
                                cmd_to_run += " | grep -v '%s'" % pattern

                        grep_output = shell.execute_command(cmd_to_run)[0]
                        if grep_output and check_logs(grep_output):
                            regex = r"(\bkvstore-\d+)"
                            grep_str = "".join(grep_output)
                            kvstores = list(set(re.findall(regex, grep_str)))
                            self.data_sets[server] = kvstores
                        if err_pattern and err_pattern is not None:
                            for pattern in err_pattern:
                                found, index = check_error_patterns(grep_output, pattern)
                                if found:
                                    self.log.info("unwanted messages in %s" %
                                                  log_file)
                                    if check_logs(grep_output):
                                        # Truncate output at the first error pattern
                                        grep_output = grep_output[:index]
                                        self.log.critical(
                                            "%s: Found '%s' logs - %s"
                                            % (server.ip, grep_for_str,
                                               "".join(grep_output)))
                                        result = True
                                        break
                        else:
                            if grep_output \
                                    and check_logs(grep_output):
                                self.log.info("unwanted messages in %s" %
                                              log_file)
                                self.log.critical("%s: Found '%s' logs - %s"
                                                  % (server.ip, grep_for_str,
                                                     "\n".join(grep_output)))
                                result = True
                                break
                    if result is True:
                        if self.stop_server_on_crash:
                            shell.stop_couchbase()
                        break

            shell.disconnect()
        if not ClusterRun.is_enabled:
            if result and force_collect and not self.stop_server_on_crash:
                self.fetch_cb_collect_logs()
                self.get_cbcollect_info = False
            if self.is_test_failed() or result:
                if self.collect_data:
                    self.copy_data_on_slave()
                if self.collect_pcaps:
                    self.log.info("Starting Pcaps collection!!")
                    self.start_fetch_pcaps(is_test_failed=True)

        return result

    def copy_data_on_slave(self, servers=None):
        log_path = TestInputSingleton.input.param("logs_folder", "/tmp")
        if servers is None:
            servers = self.cluster.nodes_in_cluster
            for node in servers:
                if "kv" not in node.services.lower():
                    servers.remove(node)
        if type(servers) is not list:
            servers = [servers]
        remote_path = RestConnection(servers[0]).get_data_path()
        file_path = os.path.join(remote_path, self.cluster.buckets[0].name)
        file_name = self.cluster.buckets[0].name + ".tar.gz"

        def get_tar(remotepath, filepath, filename, servers, todir="."):
            if type(servers) is not list:
                servers = [servers]
            for server in servers:
                shell = RemoteMachineShellConnection(server)
                _ = shell.execute_command("tar -zcvf %s.tar.gz %s" %
                                          (filepath, filepath))
                file_check = shell.file_exists(remotepath, filename)
                if not file_check:
                    self.log.error("Tar File {} doesn't exist".
                                   format(filename))
                tar_file_copied = shell.get_file(remotepath, filename, todir)
                if not tar_file_copied:
                    self.log.error("Failed to copy Tar file")

                _ = shell.execute_command("rm -rf %s.tar.gz" % filepath)

        copy_path_msg_format = "Copying data, Server :: %s, Path :: %s"
        '''
          Temporarily enabling data copy
          of all nodes irrespective of nodes in
          data_sets
        '''
        if False and self.data_sets and self.bucket_storage == "magma":
            self.log.critical("data_sets ==> {}".format(self.data_sets))
            wal_tar = "wal.tar.gz"
            config_json_tar = "config.json.tar.gz"
            for server, kvstores in self.data_sets.items():
                shell = RemoteMachineShellConnection(server)
                if not kvstores:
                    copy_to_path = os.path.join(log_path,
                                                server.ip.replace(".", "_"))
                    if not os.path.isdir(copy_to_path):
                        os.makedirs(copy_to_path, 0o777)
                    self.log.info(copy_path_msg_format % (server.ip,
                                                          copy_to_path))
                    get_tar(remote_path, file_path, file_name,
                            server, todir=copy_to_path)
                else:
                    num_vb = self.vbuckets or CbServer.total_vbuckets
                    for kvstore in kvstores:
                        if int(kvstore.split("-")[1]) >= num_vb:
                            continue
                        kvstore_path = shell.execute_command(
                            "find %s -type d -name '%s'" % (remote_path,
                                                            kvstore))[0][0]
                        magma_dir = kvstore_path.split(kvstore)[0]
                        wal_path = kvstore_path.split(kvstore)[0] + "wal"
                        config_json_path = kvstore_path.split(kvstore)[0]
                        + "config.json"
                        kvstore_path = kvstore_path.split(kvstore)[0] + kvstore
                        kvstore_tar = kvstore + ".tar.gz"
                        copy_to_path = os.path.join(log_path, kvstore)
                        if not os.path.isdir(copy_to_path):
                            os.makedirs(copy_to_path, 0o777)
                        self.log.info(copy_path_msg_format % (server.ip,
                                                              copy_to_path))
                        get_tar(magma_dir, kvstore_path, kvstore_tar,
                                server, todir=copy_to_path)
                        get_tar(magma_dir, wal_path, wal_tar,
                                server, todir=copy_to_path)
                        get_tar(magma_dir, config_json_path, config_json_tar,
                                server, todir=copy_to_path)
        else:
            for server in servers:
                copy_to_path = os.path.join(log_path,
                                            server.ip.replace(".", "_"))
                if not os.path.isdir(copy_to_path):
                    os.makedirs(copy_to_path, 0o777)
                self.log.info(copy_path_msg_format % (server.ip, copy_to_path))
                get_tar(remote_path, file_path, file_name,
                        server, todir=copy_to_path)

    def generate_and_upload_cert(
            self, servers, x509, generate_certs=True, delete_inbox_folder=True,
            upload_root_certs=True, upload_node_certs=True,
            delete_out_of_the_box_CAs=True, upload_client_certs=True):

        if generate_certs:
            x509.generate_multiple_x509_certs(servers=servers)

        if delete_inbox_folder:
            for server in servers:
                x509.delete_inbox_folder_on_server(server=server)

        if upload_root_certs:
            for server in servers:
                _ = x509.upload_root_certs(server)

        if upload_node_certs:
            x509.upload_node_certs(servers=servers)

        if delete_out_of_the_box_CAs:
            for node in servers:
                x509.delete_unused_out_of_the_box_CAs(server=node)

        if upload_client_certs:
            x509.upload_client_cert_settings(server=servers[0])

    def get_executor_ip(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]

    def create_nebula_config(self, nebula_path="",
                             nebula_ip=None, cluster=None):
        import json
        with open(os.path.join(nebula_path, "config.json.example"), "r") as jsonFile:
            data = json.load(jsonFile)
            jsonFile.close()
            data["localHostname"] = nebula_ip
            data["certificates"]["certificate"] = ""
            data["certificates"]["privateKey"] = ""
            data["couchbase"]["certificate"] = ""
            data["couchbase"]["hosts"] = [node.ip for node in cluster.nodes_in_cluster]

        with open(os.path.join(nebula_path, "config.json"), "w") as jsonFile:
            json.dump(data, jsonFile, indent=4)
            jsonFile.close()

        import shutil
        shutil.copy("couchbase_utils/nebula_utils/Dockerfile", nebula_path)

    def handle_setup_exception(self, exception_obj):
        self.set_non_ssl_ports_on_all_servers()
        super(OnPremBaseTest, self).handle_setup_exception(exception_obj)

    def _configure_gs_credentials_on_host(self, server, gcs_credentials):
        """
        Create /home/couchbase/.config/gcloud/application_default_credentials.json
        with the given GCP credentials.
        """
        gcp_dir = "/home/couchbase/.config/gcloud"
        creds_path = gcp_dir + "/application_default_credentials.json"

        creds_content = json.dumps(gcs_credentials) + "\n"
        creds_b64 = base64.b64encode(creds_content.encode("utf-8")).decode("ascii")

        shell = RemoteMachineShellConnection(server)
        try:
            shell.execute_command("mkdir -p {}".format(gcp_dir))
            shell.execute_command("echo '{}' | base64 -d > {}".format(creds_b64, creds_path))
            shell.execute_command("chown -R couchbase:couchbase /home/couchbase/.config")
            shell.execute_command("chmod 600 {}".format(creds_path))
            self.log.info("Configured GCP credentials at {} on {}".format(creds_path, server.ip))
            return True
        except Exception as e:
            self.log.error("Failed to configure GCP credentials on host: {}".format(e))
            return False
        finally:
            shell.disconnect()

    def _remove_aws_credentials_from_host(self, server):
        """
        Remove /home/couchbase/.aws directory to clean up any AWS credentials
        from the host.
        """
        shell = RemoteMachineShellConnection(server)
        try:
            shell.execute_command("rm -rf /home/couchbase/.aws")
            self.log.info(f"Removed AWS credentials from {server.ip}")
        except Exception as e:
            self.log.error(f"Failed to remove AWS credentials from host: {e}")
            return False
        finally:
            shell.disconnect()
        return True

    def _configure_aws_credentials_on_host(
            self, server, aws_access_key, aws_secret_key, aws_session_token=None,
            aws_region=None):
        """
        Create /home/couchbase/.aws with config and credentials files for the
        default profile (per Couchbase Enterprise Analytics docs).
        - config: [default] and optional region.
        - credentials: aws_access_key_id, aws_secret_access_key, optional session_token.
        """
        aws_dir = "/home/couchbase/.aws"
        config_path = aws_dir + "/config"
        creds_path = aws_dir + "/credentials"

        config_lines = ["[default]"]
        if aws_region:
            config_lines.append("region = {}".format(aws_region))
        config_content = "\n".join(config_lines) + "\n"
        config_b64 = base64.b64encode(config_content.encode("utf-8")).decode("ascii")

        creds_lines = [
            "[default]",
            "aws_access_key_id = {}".format(aws_access_key),
            "aws_secret_access_key = {}".format(aws_secret_key),
        ]
        if aws_session_token:
            creds_lines.append("aws_session_token = {}".format(aws_session_token))
        creds_content = "\n".join(creds_lines) + "\n"
        creds_b64 = base64.b64encode(creds_content.encode("utf-8")).decode("ascii")

        shell = RemoteMachineShellConnection(server)
        try:
            shell.execute_command("mkdir -p {}".format(aws_dir))
            shell.execute_command(
                "echo '{}' | base64 -d > {}".format(config_b64, config_path))
            shell.execute_command(
                "echo '{}' | base64 -d > {}".format(creds_b64, creds_path))
            shell.execute_command(
                "chown -R couchbase:couchbase {}".format(aws_dir))
            shell.execute_command("chmod 600 {}".format(config_path))
            shell.execute_command("chmod 600 {}".format(creds_path))
            self.log.info(
                "Configured AWS default profile at {} and {} on {}".format(
                    config_path, creds_path, server.ip))
        except Exception as e:
            self.log.error("Failed to configure AWS credentials on host: {}".format(e))
            return False
        finally:
            shell.disconnect()
        return True

    def configure_compute_storage_separation_for_analytics(
            self, server, aws_access_key, aws_secret_key, aws_bucket_name,
            aws_bucket_region):
        """
        Method to add aws bucket to analytics for compute storage separation.
        Configures /home/couchbase/.aws/credentials on the host (per Couchbase
        Enterprise Analytics docs) then updates analytics blob storage settings.
        :param server:
        :param aws_access_key:
        :param aws_secret_key:
        :param aws_bucket_name:
        :param aws_bucket_region:
        :param aws_session_token: optional; for temporary credentials (e.g. STS).
        :return:
        """
        rest = AnalyticsRestAPI(server)

        # Netapp, OCI, Azure
        if self.storage_provider in ["netapp", "oci", "azure"]:
            self.log.info(f"Setting aws access key id: {aws_access_key}")
            status, content = rest.set_blob_storage_access_key_id(
                access_key_id=aws_access_key)
            if not status:
                self.log.error(f"Failed to set aws access key id: {status} {str(content)}")
                return False

            self.log.info(f"Setting aws secret access key: {aws_secret_key}")
            status, content = rest.set_blob_storage_secret_access_key(
                secret_access_key=aws_secret_key)
            if not status:
                self.log.error(f"Failed to set aws secret access key: {status} {str(content)}")
                return False

        if self.storage_provider == "azure":
            blob_storage_scheme = "azblob"
        elif self.storage_provider == "gs":
            blob_storage_scheme = "gs"
        else:
            blob_storage_scheme = "s3"
        status, content = rest.update_analytics_settings(
            blob_storage_bucket=aws_bucket_name,
            blob_storage_region=aws_bucket_region, blob_storage_prefix="",
            blob_storage_scheme=blob_storage_scheme,
            profile=server.type,
            endpoint_url=self.columnar_aws_endpoint,
            blob_storage_list_eventually_consistent=\
                self.input.param("eventually_consistentcy", False),
            blob_storage_force_path_style=\
                self.input.param("force_path_style", False),
            blob_storage_checksum_behavior=self.blob_storage_checksum_behavior)
        if not status:
            self.log.error(f"Failed to set aws bucket config to analytics: {status} {str(content)}")
            return False
        return True

    def bypass_encryption_setting(self):
        self.log.info("Bypassing encryption restrictions")
        self.encryption_util.bypass_encryption_restrictions(server=self.cluster.master)


class ClusterSetup(OnPremBaseTest):
    def setUp(self):
        super(ClusterSetup, self).setUp()

        if self.skip_setup_cleanup:
            self.cluster_util.print_cluster_stats(self.cluster)
            return

        self.set_kv_quota = self.input.param("set_kv_quota", False)
        if self.set_kv_quota:
            self.kv_quota_mem = self.input.param("kv_quota_mem", None)
            self.log.info("Setting KV Memory quota to {0} MB".format(self.kv_quota_mem))
            ClusterRestAPI(self.cluster.master).configure_memory(
                {CbServer.Settings.KV_MEM_QUOTA: self.kv_quota_mem})

        self.log_setup_status("ClusterSetup", "started", "setup")
        self.__initial_rebalance()
        # Add basic RBAC users
        self.bucket_util.add_rbac_user(self.cluster.master)

        # Print cluster stats
        self.cluster_util.print_cluster_stats(self.cluster)
        self.log_setup_status("ClusterSetup", "complete", "setup")

    def tearDown(self):
        super(ClusterSetup, self).tearDown()

    def __initial_rebalance(self):
        services = None
        if self.services_init:
            services = list()
            for service in self.services_init.split("-"):
                # To handle rebalance-in of serviceless node
                if str(service) == "None":
                    services.append("")
                else:
                    services.append(service.replace(":", ","))
        services = services[1:] \
            if services is not None and len(services) > 1 else None

        # Rebalance-in nodes_init servers for 1st cluster
        cluster_name_format = "C%s"
        counter_index = 1
        cluster_name = cluster_name_format % counter_index
        master_ip = self.cb_clusters[cluster_name].master.ip

        # Filter out the master node from the initial set of nodes
        nodes_init = [node for node in self.cluster.servers[:self.nodes_init]
                      if node.ip != master_ip] \
            if self.nodes_init != 1 else []
        if nodes_init:
            result = self.task.rebalance(self.cluster, nodes_init, [],
                                         services=services,
                                         add_nodes_server_groups=None)
            if result is False:
                # Need this block since cb-collect won't be collected
                # in BaseTest if failure happens during setup() stage
                if self.get_cbcollect_info:
                    self.fetch_cb_collect_logs()
                CbServer.use_https = False
                CbServer.n2n_encryption = False
                self.set_non_ssl_ports_on_all_servers()
                self.fail("Initial rebalance failed")

        if CbServer.cluster_profile == "serverless":
            # User defined throttling limit used in serverless config
            self.kv_throttling_limit = \
                self.input.param("kv_throttling_limit", 999999)
            self.kv_storage_limit = \
                self.input.param("kv_storage_limit", 100000)

            # Workaround to hitting throttling on serverless config
            rest = ClusterRestAPI(self.cluster.master)
            rest.set_internal_settings("dataThrottleLimit",
                                       self.kv_throttling_limit)
            rest.set_internal_settings("dataStorageLimit",
                                       self.kv_storage_limit)

        # Used to track spare nodes.
        # Test case can use this for further rebalance
        self.spare_nodes = self.servers[self.nodes_init:]

    def create_bucket(self, cluster, bucket_name="default"):
        create_bucket_params = {
            "cluster": cluster,
            "bucket_type": self.bucket_type,
            "ram_quota": self.bucket_size,
            "replica": self.num_replicas,
            "maxTTL": self.bucket_ttl,
            "bucket_rank": self.bucket_rank,
            "compression_mode": self.compression_mode,
            "wait_for_warmup": True,
            "conflict_resolution": Bucket.ConflictResolution.SEQ_NO,
            "replica_index": self.bucket_replica_index,
            "storage": self.bucket_storage,
            "eviction_policy": self.bucket_eviction_policy,
            "flush_enabled": self.flush_enabled,
            "bucket_durability": self.bucket_durability_level,
            "purge_interval": self.bucket_purge_interval,
            "autoCompactionDefined": "false",
            "fragmentation_percentage": 50,
            "bucket_name": bucket_name,
            "width": self.bucket_width,
            "weight": self.bucket_weight,
            "history_retention_collection_default": self.bucket_collection_history_retention_default,
            "history_retention_seconds": self.bucket_dedup_retention_seconds,
            "history_retention_bytes": self.bucket_dedup_retention_bytes,
            "magma_key_tree_data_block_size": self.magma_key_tree_data_block_size,
            "magma_seq_tree_data_block_size": self.magma_seq_tree_data_block_size,
            "durability_impossible_fallback": self.durability_impossible_fallback,
        }

        if self.bucket_num_vb is not None:
            create_bucket_params["vbuckets"] = self.bucket_num_vb

        # Rate limiting feature values (EE-only; CE rejects these at creation)
        if CbServer.enterprise_edition:
            if self.bucket_throttle_reserved is not None:
                create_bucket_params["throttle_reserved"] = self.bucket_throttle_reserved
            if self.bucket_throttle_hard_limit is not None:
                create_bucket_params["throttle_hard_limit"] = self.bucket_throttle_hard_limit

        # This is needed because server will throw the error saying,
        # "Support for variable number of vbuckets is not enabled"
        if CbServer.cluster_profile == "serverless":
            create_bucket_params["vbuckets"] = self.vbuckets

        self.bucket_util.create_default_bucket(**create_bucket_params)

        # Add bucket create event in system event log
        if self.system_events.test_start_time is not None:
            bucket = self.bucket_util.get_all_buckets(self.cluster)[0]
            eviction_policy_val = "full_eviction"
            if self.bucket_eviction_policy \
                    == Bucket.EvictionPolicy.VALUE_ONLY:
                eviction_policy_val = "value_only"
            elif self.bucket_eviction_policy \
                    == Bucket.EvictionPolicy.NO_EVICTION:
                eviction_policy_val = "no_eviction"
            bucket_create_event = DataServiceEvents.bucket_create(
                self.cluster.master.ip, self.bucket_type,
                bucket.name, bucket.uuid,
                {'compression_mode': self.compression_mode,
                 'max_ttl': self.bucket_ttl,
                 'storage_mode': self.bucket_storage,
                 'conflict_resolution_type': Bucket.ConflictResolution.SEQ_NO,
                 'eviction_policy': eviction_policy_val,
                 'purge_interval': 'undefined',
                 'durability_min_level': self.bucket_durability_level,
                 'num_replicas': self.num_replicas})
            if self.bucket_type == Bucket.Type.EPHEMERAL:
                bucket_create_event[Event.Fields.EXTRA_ATTRS][
                    'bucket_props']['storage_mode'] = Bucket.Type.EPHEMERAL
                bucket_create_event[Event.Fields.EXTRA_ATTRS][
                    'bucket_props'].pop('purge_interval', None)
                bucket_create_event[Event.Fields.EXTRA_ATTRS][
                    'bucket_props']['eviction_policy'] = "no_eviction"
            self.system_events.add_event(bucket_create_event)
