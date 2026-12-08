"""
Created on Feb 16, 2022

@author: ritesh.agarwal
"""
import copy
import json
import os

from BucketLib.bucket import Bucket
from py_constants import CbServer
from TestInput import TestInputSingleton, TestInputServer
from bucket_utils.bucket_ready_functions import BucketUtils
from capella_utils.dedicated import CapellaUtils
from capella_utils.common_utils import Pod, Tenant
from capella_utils.dedicated_rest.bucket_utils import CapellaBucketUtils
from capella_utils.dedicated_rest.cluster_baseline import ClusterBaseline
from capella_utils.dedicated_rest.context import CapellaContext
from cb_basetest import CouchbaseBaseTest
from cluster_utils.cluster_ready_functions import ClusterUtils, CBCluster
from constants.cloud_constants.capella_constants import AWS, Cluster, AZURE, GCP
from Jython_tasks.task import DeployCloud
import uuid
from table_view import TableView
import random
import string
import threading
from types import SimpleNamespace
import global_vars
from sdk_client3 import SDKClientPool


class CapellaBaseTest(CouchbaseBaseTest):
    def setUp(self):
        super(CapellaBaseTest, self).setUp()

        # Cluster level info settings
        self.capella = self.input.capella
        self.num_tenants = self.input.param("num_tenants", 1)
        self.num_projects = self.input.param("num_projects", 1)
        self.invite_people = self.input.param("invite_people", 1)
        self.num_clusters = self.input.param("num_clusters", 1)
        self.api_keys = self.input.param("api_keys", 1)

        self.pod_table = TableView(self.log.info)
        self.pod_table.set_headers(["Tenant", "Creds", "Cluster", "SRV"])

        self.deploy_timeout = self.input.param("deploy_timeout", 600)
        # Reused cluster (capella clusters=): scale to nodes_init at setUp,
        # delete the test buckets at tearDown
        self.capella_cleanup = self.input.param("capella_cleanup", False)
        # Read by rebalance tests (only OnPremBaseTest sets them)
        self.wait_timeout = self.input.param("wait_timeout", 120)
        self.network_delay_between_nodes = \
            self.input.param("network_delay_between_nodes", None)
        self.enable_encryption_at_rest = self.input.param(
            "enable_encryption_at_rest", False)
        self.encryption_at_rest_id = self.input.param(
            "encryption_at_rest_id", None)
        self.encryptionAtRestDekRotationInterval = self.input.param(
            "encryptionAtRestDekRotationInterval", 2592000)
        self.encryption_at_rest_dek_lifetime = self.input.param(
            "encryption_at_rest_dek_lifetime",
            CbServer.encryption_at_rest_dek_lifetime_interval)
        # Read by CollectionBase / FusionBase (only OnPremBaseTest sets them)
        self.continuous_backup_enabled = self.input.param(
            "continuous_backup_enabled", False)
        self.fusion_test = self.input.param("fusion_test", False)
        self.fusion_enable = self.input.param("fusion_enable", True)
        self.fusion_log_store_uri = self.input.param(
            "fusion_log_store_uri", None)
        self.use_https = self.input.param("use_https", True)
        self.enforce_tls = self.input.param("enforce_tls", True)
        self.ipv4_only = self.input.param("ipv4_only", False)
        self.ipv6_only = self.input.param("ipv6_only", False)
        self.multiple_ca = self.input.param("multiple_ca", False)
        self.xdcr_remote_clusters = self.input.param("xdcr_remote_clusters", 0)
        self.diskAutoScaling = self.input.param("diskAutoScaling", True)
        self.services_map = {"data": "kv",
                             "kv": "kv",
                             "index": "index",
                             "2i": "index",
                             "query": "n1ql",
                             "n1ql": "n1ql",
                             "analytics": "cbas",
                             "cbas": "cbas",
                             "search": "fts",
                             "fts": "fts",
                             "eventing": "eventing"}
        provider = self.input.param("provider", AWS.__str__).lower()
        self.compute = {
            "data": self.input.param("kv_compute", AWS.ComputeNode.VCPU4_RAM16 if provider == "aws" else "n2-standard-4" if provider == "gcp" else "Standard_D4s_v5"),
            "query": self.input.param("n1ql_compute", AWS.ComputeNode.VCPU4_RAM16 if provider == "aws" else "n2-standard-4" if provider == "gcp" else "Standard_D4s_v5"),
            "index": self.input.param("gsi_compute", AWS.ComputeNode.VCPU4_RAM16 if provider == "aws" else "n2-standard-4" if provider == "gcp" else "Standard_D4s_v5"),
            "search": self.input.param("fts_compute", AWS.ComputeNode.VCPU4_RAM16 if provider == "aws" else "n2-standard-4" if provider == "gcp" else "Standard_D4s_v5"),
            "analytics": self.input.param("cbas_compute", AWS.ComputeNode.VCPU4_RAM16 if provider == "aws" else "n2-standard-4" if provider == "gcp" else "Standard_D4s_v5"),
            "eventing": self.input.param("eventing_compute", AWS.ComputeNode.VCPU4_RAM16 if provider == "aws" else "n2-standard-4" if provider == "gcp" else "Standard_D4s_v5"),
            }
        aws_storage_range = [100, 200, 300, 400, 500, 600, 700, 800, 900, 1000]
        aws_min_iops = [3000, 4370, 5740, 7110, 8480, 9850, 11220, 12590, 13960, 15330, 16000]
        self.iops = {
            "data": self.input.param("kv_iops", 3000),
            "query": self.input.param("n1ql_iops", 3000),
            "index": self.input.param("gsi_iops", 3000),
            "search": self.input.param("fts_iops", 3000),
            "analytics": self.input.param("cbas_iops", 3000),
            "eventing": self.input.param("eventing_iops", 3000)
            }
        # What the test asked for, before raising to the size minimum:
        # rebalance_config() starts from this again when disks change size
        self.requested_iops = dict(self.iops)
        self.disk = {
            "data": self.input.param("kv_disk", 200),
            "query": self.input.param("n1ql_disk", 200),
            "index": self.input.param("gsi_disk", 200),
            "search": self.input.param("fts_disk", 200),
            "analytics": self.input.param("cbas_disk", 200),
            "eventing": self.input.param("eventing_disk", 200)
            }
        self.region = self.input.param("region", AWS.Region.US_WEST_2).lower()
        self.gcp_region = self.input.param("gcp_region", GCP.Region.US_EAST_1).lower()
        self.azure_region = self.input.param("azure_region", "eastus2").lower()
        storage_type = AWS.StorageType.GP3 if provider == "aws" else "pd-ssd" if provider == "gcp" else "P6"
        self.storage_type = self.input.param("type", storage_type).lower()
        if provider == "aws":
            for i, storage in enumerate(aws_storage_range):
                for service in ["data", "query", "index", "search", "analytics", "eventing"]:
                    if self.disk[service] >= storage:
                        self.iops[service] = max(aws_min_iops[i+1], self.iops[service])
        elif provider == "azure":
            self.storage_type = self.storage_type.upper()
            for service in ["data", "query", "index", "search", "analytics", "eventing"]:
                self.disk[service] = AZURE.StorageType.type[self.storage_type]["min"]
                self.iops[service] = AZURE.StorageType.type[self.storage_type]["iops"]["min"]

        self.num_nodes = {
            "data": self.input.param("kv_nodes", 3),
            "query": self.input.param("n1ql_nodes", 2),
            "index": self.input.param("gsi_nodes", 2),
            "search": self.input.param("fts_nodes", 2),
            "analytics": self.input.param("cbas_nodes", 2),
            "eventing": self.input.param("eventing_nodes", 2)
            }

        # When set, keeps total KV disk capacity constant as the data
        # service scales in/out, instead of growing linearly with node count.
        self.total_cluster_disk_size = self.input.param(
            "total_cluster_disk_size", None)
        if self.total_cluster_disk_size:
            self.disk["data"] = round(
                self.total_cluster_disk_size / self.num_nodes["data"])
            if provider == "aws":
                for i, storage in enumerate(aws_storage_range):
                    if self.disk["data"] >= storage:
                        self.iops["data"] = max(aws_min_iops[i+1], self.iops["data"])

        CbServer.use_https = True

        # initialise pod object
        url = self.input.capella.get("pod")
        if url.find("qe-") != -1 or url.find("sbx-") != -1:
            override_token = os.environ.get("sbx_token_for_internal_support")
        elif url.find("dev") != -1:
            override_token = os.environ.get("dev_token_for_internal_support")
        elif url.find("stage") != -1:
            override_token = os.environ.get("stage_token_for_internal_support")
        else:
            override_token = None

        self.pod = Pod("https://%s" % url,
                       override_token or self.input.capella.get("override_token", None),
                       self.input.capella.get("signup_token", None),
                       self.input.capella.get("override_key", None)
                       )
        self.tenants = list()
        if self.input.capella.get("tenant_id"):
            tenant_ids = self.__parse_csv(self.input.capella.get("tenant_id"))
            capella_users = self.__broadcast(
                self.__parse_csv(self.input.capella.get("capella_user")),
                len(tenant_ids), "capella_user")
            capella_pwds = self.__broadcast(
                self.__parse_csv(self.input.capella.get("capella_pwd")),
                len(tenant_ids), "capella_pwd")
            access_keys = self.__broadcast(
                self.__parse_csv(self.input.capella.get("access_key")),
                len(tenant_ids), "access_key")
            secret_keys = self.__broadcast(
                self.__parse_csv(self.input.capella.get("secret_key")),
                len(tenant_ids), "secret_key")
            account_ids = self.__broadcast(
                self.__parse_csv(self.input.capella.get("account_id")),
                len(tenant_ids), "account_id")
            # Projects in the ini map 1-1 onto tenant_id entries, in order.
            # Any tenant left without a mapped project gets new project(s)
            # created for it below.
            projects = self.__parse_csv(self.input.capella.get("project"))
            if len(projects) > len(tenant_ids):
                raise Exception(
                    "capella.project has {} entries but only {} tenant_id "
                    "entries were given - projects must map 1-1 to "
                    "tenants".format(len(projects), len(tenant_ids)))

            for i, tenant_id in enumerate(tenant_ids):
                tenant = Tenant(tenant_id, capella_users[i], capella_pwds[i],
                                secret_keys[i], access_keys[i],
                                account_id=account_ids[i])
                tenant.name = capella_users[i].split("@")[0]
                if not (access_keys[i] and secret_keys[i]):
                    self.log.info("Creating API keys for tenant...")
                    resp = CapellaUtils.create_access_secret_key(
                        self.pod, tenant, tenant.name)
                    tenant.api_secret_key = resp["secret"]
                    tenant.api_access_key = resp["access"]
                    tenant.api_key_id = resp["id"]
                self.tenants.append(tenant)

                if i < len(projects):
                    tenant.projects.append(projects[i])
                    tenant.projects_preassigned = True
                else:
                    for j in range(self.num_projects):
                        CapellaUtils.create_project(
                            self.pod, tenant, tenant.name + "_{}".format(j))
                        self.sleep(1)
        else:
            email = self.input.param("tenant_user",
                                     ''.join([random.choice(string.ascii_uppercase + string.ascii_lowercase) for _ in range(10)])+"@couchbase.com")
            self.tenants = self.pod.create_tenants(self.num_tenants, email=email)

            accountID = self.input.capella.get("account_id")
            snaplogic_token=self.input.capella.get("snaplogic_token")
            ths = list()
            if snaplogic_token:
                for tenant in self.tenants:
                    th = threading.Thread(target=self.pod.wait_for_tenant_activation,
                                          args=(tenant, snaplogic_token))
                    ths.append(th)
                    th.start()
            for th in ths:
                th.join()
            ths = list()
            if accountID:
                for tenant in self.tenants:
                    th = threading.Thread(target=self.pod.activate_resources,
                                          args=(tenant, accountID))
                    ths.append(th)
                    th.start()
            for th in ths:
                th.join()
            for tenant in self.tenants:
                self.log.info("Creating API keys for tenant...")
                for i in range(self.api_keys):
                    resp = CapellaUtils.create_access_secret_key(self.pod, tenant, tenant.name + str(i))
                    tenant.api_secret_key = resp["secret"]
                    tenant.api_access_key = resp["access"]

            th = list()
            for tenant in self.tenants:
                project_th = threading.Thread(target=CapellaUtils.create_project,
                                              name=tenant.id,
                                              args=(self.pod, tenant, tenant.name, self.num_projects))
                project_th.start()
                th.append(project_th)
            for project_th in th:
                project_th.join()

            th = list()
            for tenant in self.tenants:
                invite_th = threading.Thread(target=CapellaUtils.invite_users,
                                             name=tenant.id,
                                             args=(self.pod, tenant, self.invite_people))
                invite_th.start()
                th.append(invite_th)
            for invite_th in th:
                invite_th.join()
        for tenant in self.tenants:
            tenant.project_id = tenant.projects[0]

        # Create tenant-scoped feature flags from test params.
        # Usage: feature_flags=flagName:value,anotherFlag:value
        # Example: feature_flags=fusion-rebalances:true,enable-eight-five-zero:true
        feature_flags_param = self.input.test_params.get("feature_flags", None)
        if feature_flags_param:
            for tenant in self.tenants:
                feature_flags_param = feature_flags_param.split(",") if isinstance(feature_flags_param, str) else feature_flags_param
                for flag_entry in feature_flags_param:
                    ff, raw = flag_entry.split(":", 1)
                    raw = raw.strip()
                    if raw.lower() == "true":
                        value = True
                    elif raw.lower() == "false":
                        value = False
                    else:
                        try:
                            value = int(raw)
                        except ValueError:
                            value = raw
                    CapellaUtils.create_tenant_feature_flag(self.pod, tenant, ff.strip(), value)

    @staticmethod
    def __parse_csv(value):
        if not value:
            return []
        return [item.strip() for item in value.split(",") if item.strip()]

    @staticmethod
    def __broadcast(values, count, field_name):
        if not values:
            return [None] * count
        if len(values) == count:
            return values
        if len(values) == 1:
            return values * count
        raise Exception(
            "capella.{} must have either 1 value (shared across all "
            "tenants) or exactly {} values (one per tenant_id), got {}"
            .format(field_name, count, len(values)))


class ProvisionedBaseTestCase(CapellaBaseTest):
    def setUp(self):
        CapellaBaseTest.setUp(self)

        self.rest_username = \
            TestInputSingleton.input.membase_settings.rest_username
        self.rest_password = \
            TestInputSingleton.input.membase_settings.rest_password

        self.log_setup_status(self.__class__.__name__, "started")
        self.cluster_name_format = "C%s"
        self.xdcr_cluster_name_format = "XDCR%s"
        cluster_index = 1

        self.provisioned_image = self.input.capella.get("image")
        if self.input.capella.get("image"):
            self.generate_cluster_config_internal()
        else:
            self.generate_cluster_config()

        # Comma separated cluster_ids [Eg: 123-456-789,111-222-333,..]
        cluster_ids = TestInputSingleton.input.capella \
            .get("clusters", "")
        self.prefix = self.input.param("cluster_name_prefix", "")
        if self.prefix:
            self.prefix = self.prefix + "_"
        # Every DeployCloud task started below. tearDown destroys any cluster
        # these created that never got registered in tenant.clusters (failed
        # deploy, or setUp aborted before registering it).
        self.deploy_tasks = list()
        try:
            if cluster_ids:
                cluster_ids = cluster_ids.split(",")
                self.__get_existing_cluster_details(self.tenants, cluster_ids)
            else:
                tasks = list()
                self.deploy_tasks = tasks
                conf_file = self.input.param("conf_file", "")
                conf_label = conf_file.split("/")[-1].rsplit(".", 1)[0] if conf_file else ""
                for tenant in self.tenants:
                    for _ in range(self.num_clusters):
                        if conf_label:
                            cluster_name = "%s_%s" % (conf_label, cluster_index)
                        elif self._testMethodName:
                            cluster_name = "%s_%s" % (self._testMethodName, cluster_index)
                        else:
                            cluster_name = self.cluster_name_format % cluster_index
                        name = "clusterName" if self.capella_cluster_config.get("clusterName") else "name"
                        self.capella_cluster_config[name] = \
                            "%s%s_%s_%s" % (
                                self.prefix, tenant.user.split("@")[0].replace(".", "").replace("+", ""),
                                self.input.param("provider", "aws"),
                                cluster_name)
                        deploy_task = DeployCloud(self.pod, tenant, self.capella_cluster_config[name],
                                                  self.capella_cluster_config,
                                                  timeout=self.deploy_timeout)
                        self.task_manager.add_new_task(deploy_task)
                        tasks.append(deploy_task)
                        cluster_index += 1
                        self.sleep(5)
                    for xdcr_cluster_index in range(self.xdcr_remote_clusters):
                        self.log.info("Will create the clusters required for XDCR replication.")
                        cluster_name = self.xdcr_cluster_name_format % xdcr_cluster_index
                        capella_config = copy.deepcopy(self.capella_cluster_config)
                        capella_config['name'] = \
                            "%s_%s_%s" % (
                                tenant.user.split("@")[0].replace(".", "").replace("+", ""),
                                self.input.param("provider", "aws"),
                                cluster_name)
                        self.log.info(capella_config)
                        deploy_task = DeployCloud(self.pod, tenant, capella_config['name'],
                                                  capella_config,
                                                  timeout=self.deploy_timeout)
                        self.task_manager.add_new_task(deploy_task)
                        tasks.append(deploy_task)
                        self.sleep(5)
                self.generate_cluster_config()
                # Wait for every deploy before failing on any of them, so each
                # created cluster has its ID recorded and tearDown can delete
                # it. Failing on the first bad task used to leave the later
                # ones running and leak their clusters.
                for task in tasks:
                    self.task_manager.get_task_result(task)
                failed = [task for task in tasks if not task.result]
                self.assertFalse(
                    failed, "Cluster deployment failed! Failed deploys: {}"
                    .format(["{} ({})".format(task.name, task.cluster_id)
                             for task in failed]))
                for task in tasks:
                    CapellaUtils.create_db_user(
                        self.pod, task.tenant, task.cluster_id,
                        self.rest_username, self.rest_password)
                    self.__populate_cluster_info(task.tenant, task.cluster_id, task.servers,
                                                 task.srv, task.name,
                                                 self.capella_cluster_config)
            for tenant in self.tenants:
                for i in range(self.xdcr_remote_clusters):
                    name = "%s_%s_%s" % (
                                tenant.user.split("@")[0].replace(".", "").replace("+", ""),
                                self.input.param("provider", "aws"),
                                self.xdcr_cluster_name_format % i)
                    xdcr = self.cb_clusters[name]
                    tenant.xdcr_clusters.append(xdcr)
                    tenant.clusters.remove(xdcr)

            # POC-NOTE (remove later)
            # WHY: tests (and ClusterSetup.setUp) use self.cluster, but the
            #      Capella base never set it, so ClusterSetup.setUp crashed
            #      with AttributeError on print_cluster_stats(self.cluster)
            # CAME FROM: found on first sbx-28 run of basic_ops
            # DOES: same as on-prem: self.cluster = first (non-XDCR) cluster
            # Columnar-only runs use num_clusters=0, so there may be no
            # provisioned cluster to point self.cluster at.
            if self.tenants[0].clusters:
                self.cluster = self.tenants[0].clusters[0]
            else:
                self.cluster = None

            self.cluster_util = ClusterUtils(self.task_manager)
            self.bucket_util = CapellaBucketUtils(self.cluster_util,
                                                  self.task)
            # Setting global_vars for future reference
            global_vars.cluster_util = self.cluster_util
            global_vars.bucket_util = self.bucket_util

            for _, cluster in self.cb_clusters.items():
                self.cluster_util.print_cluster_stats(cluster)
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    # SDKClientPool object for creating generic clients across tasks
                    if self.load_docs_using == "default_loader" \
                            and self.sdk_client_pool is True:
                        cluster.sdk_client_pool = SDKClientPool()
                    self.pod_table.add_row([tenant.id,
                                            tenant.user + " / " + tenant.pwd,
                                            cluster.id,
                                            cluster.srv])
            self.pod_table.display("POD: %s" % self.pod.url_public)
            self.record_cluster_baselines()
            self.sleep(10)
        except Exception as e:
            self.log.critical(e)
            self.tearDown()
            raise Exception("SetUp Failed - {}".format(e))

    def tearDown(self):
        if self.is_test_failed() and self.get_cbcollect_info:
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    CapellaUtils.trigger_log_collection(self.pod, tenant, cluster.id)
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    table = TableView(self.log.info)
                    table.add_row(["URL"])
                    task = CapellaUtils.check_logs_collect_status(self.pod, tenant, cluster.id)
                    for _, logInfo in sorted(task["perNode"].items()):
                        table.add_row([logInfo["url"]])
                    table.display("Cluster: {}".format(cluster.id))

        if not self.skip_teardown_cleanup:
            self.restore_cluster_baselines()
        self.shutdown_task_manager()
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                if cluster.sdk_client_pool:
                    cluster.sdk_client_pool.shutdown()

        if self.skip_teardown_cleanup:
            return

        if not TestInputSingleton.input.capella.get("clusters", None):
            th = list()
            registered = set()
            for tenant in self.tenants:
                for cluster in tenant.clusters + tenant.xdcr_clusters:
                    registered.add(cluster.id)
                for cluster in tenant.clusters:
                    self.log.info("Destroying cluster: {}".format(cluster.id))
                    delete_th = threading.Thread(
                        target=CapellaUtils.destroy_cluster, name=cluster.id,
                        args=(self.pod, tenant, cluster))
                    delete_th.start()
                    th.append(delete_th)
            # Clusters created by setUp but never registered above
            for task in getattr(self, "deploy_tasks", list()):
                if not task.cluster_id or task.cluster_id in registered:
                    continue
                registered.add(task.cluster_id)
                self.log.info("Destroying unregistered cluster {} ({})"
                              .format(task.cluster_id, task.name))
                delete_th = threading.Thread(
                    target=CapellaUtils.destroy_cluster, name=task.cluster_id,
                    args=(self.pod, task.tenant,
                          SimpleNamespace(id=task.cluster_id)))
                delete_th.start()
                th.append(delete_th)
            for delete_th in th:
                delete_th.join()

        if hasattr(self, "skip_redeploy") and not self.skip_redeploy:
            th = list()
            for tenant in self.tenants:
                if tenant.projects_preassigned:
                    continue
                delete_th = threading.Thread(
                    target=CapellaUtils.delete_project, name=tenant.id,
                    args=(self.pod, tenant, tenant.projects))
                delete_th.start()
                th.append(delete_th)
            for delete_th in th:
                delete_th.join()

    def record_cluster_baselines(self):
        """
        Reused clusters (capella_cleanup): scale to the test's nodes_init
        (if given), then note the buckets so tearDown deletes only new ones
        """
        self.cluster_baselines = list()
        if not (self.capella_cleanup
                and TestInputSingleton.input.capella.get("clusters")):
            return
        nodes_init = self.input.param("nodes_init", None)
        for cluster in self.cb_clusters.values():
            baseline = ClusterBaseline(cluster)
            if nodes_init is not None \
                    and not baseline.scale_to(self.task, nodes_init):
                raise Exception("Capella scale of %s to nodes_init=%s failed"
                                % (cluster.id, nodes_init))
            baseline.record_buckets()
            self.cluster_baselines.append(baseline)

    def restore_cluster_baselines(self):
        """Delete the test's buckets; the next test scales if it needs to"""
        for baseline in getattr(self, "cluster_baselines", []):
            try:
                baseline.restore()
            except Exception as e:
                self.log.error("Capella cleanup failed for %s: %s"
                               % (baseline.cluster.id, e))

    def __get_existing_cluster_details(self, tenants, cluster_ids):
        cluster_index = 1
        if len(tenants) != len(cluster_ids):
            # cluster_ids are grouped by tenant in tenant order, with the
            # same number of clusters per tenant: [a1,a2,a3,b1,b2,b3,...]
            per_tenant, extra = divmod(len(cluster_ids), len(tenants))
            if extra:
                self.fail("%s cluster_ids can't be split evenly across %s tenants"
                          % (len(cluster_ids), len(tenants)))
            tenants = [t for t in tenants for _ in range(per_tenant)]
        conf_file = self.input.param("conf_file", "")
        conf_label = conf_file.split("/")[-1].rsplit(".", 1)[0] if conf_file else ""
        for i, cluster_id in enumerate(cluster_ids):
            if conf_label:
                cluster_name = "%s_%s" % (conf_label, cluster_index)
            elif self._testMethodName:
                cluster_name = "%s_%s" % (self._testMethodName, cluster_index)
            else:
                cluster_name = self.cluster_name_format % cluster_index
            self.log.info("Fetching cluster details for: %s" % cluster_id)
            # CapellaUtils.wait_until_done(self.pod, self.tenant, cluster_id,
            #                              "Cluster not healthy")
            cluster_info = CapellaUtils.get_cluster_info(self.pod, tenants[i],
                                                         cluster_id)
            cluster_srv = cluster_info.get("data").get("connect").get("srv")
            CapellaUtils.allow_my_ip(self.pod, tenants[i], cluster_id, True)
            CapellaUtils.create_db_user(
                    self.pod, tenants[i], cluster_id,
                    self.rest_username, self.rest_password)
            servers = CapellaUtils.get_nodes(self.pod, tenants[i], cluster_id)
            self.__populate_cluster_info(tenants[i], cluster_id, servers, cluster_srv,
                                         cluster_name, cluster_info)
            self.__populate_cluster_buckets(tenants[i], self.cb_clusters[cluster_name])
            cluster_index += 1

    def __populate_cluster_info(self, tenant, cluster_id, servers, cluster_srv,
                                cluster_name, service_config):
        nodes = list()
        for server in servers:
            temp_server = TestInputServer()
            temp_server.ip = server.get("hostname")
            temp_server.hostname = server.get("hostname")
            temp_server.services = server.get("services")
            temp_server.port = "18091"
            temp_server.rest_username = self.rest_username
            temp_server.rest_password = self.rest_password
            temp_server.type = "dedicated"
            temp_server.memcached_port = "11207"
            nodes.append(temp_server)
        cluster = CBCluster(username=self.rest_username,
                            password=self.rest_password,
                            servers=[None] * 40)
        cluster.id = cluster_id
        cluster.srv = cluster_srv
        cluster.cluster_config = service_config
        cluster.pod = self.pod
        cluster.type = "dedicated"
        # POC-NOTE (remove later)
        # WHY: give every Capella node its "ID card" (pod/tenant/cluster) so
        #      BucketHelper(cluster.master) etc can call the Capella API
        # CAME FROM: setUp -> deploy new cluster or reuse "clusters=" id
        #      -> __populate_cluster_info (here, where nodes are built)
        # DOES: sets node.capella on every node
        CapellaContext.attach(nodes, self.pod, tenant, cluster)

        for temp_server in nodes:
            cluster.nodes_in_cluster.append(temp_server)
            if "Data" in temp_server.services:
                cluster.kv_nodes.append(temp_server)
            if "Query" in temp_server.services:
                cluster.query_nodes.append(temp_server)
            if "Index" in temp_server.services:
                cluster.index_nodes.append(temp_server)
            if "Eventing" in temp_server.services:
                cluster.eventing_nodes.append(temp_server)
            if "Analytics" in temp_server.services:
                cluster.cbas_nodes.append(temp_server)
            if "Search" in temp_server.services:
                cluster.fts_nodes.append(temp_server)

        cluster.master = cluster.kv_nodes[0]
        tenant.clusters.append(cluster)
        self.cb_clusters[cluster_name] = cluster

    def __populate_cluster_buckets(self, tenant, cluster):
        self.log.debug("Fetching bucket details from cluster %s" % cluster.id)
        buckets = json.loads(CapellaUtils.get_all_buckets(self.pod, tenant, cluster)
                             .content)["buckets"]["data"]
        for bucket in buckets:
            bucket = bucket["data"]
            bucket_obj = Bucket({
                Bucket.name: bucket["name"],
                Bucket.ramQuotaMB: bucket["memoryAllocationInMb"],
                Bucket.replicaNumber: bucket["replicas"],
                Bucket.conflictResolutionType:
                    bucket["bucketConflictResolution"],
                Bucket.flushEnabled: bucket["flush"],
                Bucket.durabilityMinLevel: bucket["durabilityLevel"],
                Bucket.maxTTL: bucket["timeToLive"],
            })
            bucket_obj.uuid = bucket["id"]
            bucket_obj.stats.itemCount = bucket["stats"]["itemCount"]
            bucket_obj.stats.memUsed = bucket["stats"]["memoryUsedInMib"]
            cluster.buckets.append(bucket_obj)

    def get_cluster_zones(self):
        """AWS availability zone IDs from the zones param, ':'-separated
        (e.g. zones=use1-az4, or zones=use1-az1:use1-az2:use1-az4 for multi-AZ).
        Zone IDs, not names: us-east-1c maps to a different ID per account.
        The CP allows 1 zone with singleAZ=True and exactly 3 without it."""
        return [z for z in str(self.input.param("zones", "")).split(":") if z]

    def generate_cluster_config(self):
        # setUp also calls this after a custom-image deploy, so only warn.
        if self.get_cluster_zones() and not self.input.capella.get("image"):
            # The /clusters endpoint this config is sent to has no zones
            # field; only /clusters/deploy (custom image) honours it.
            self.log.warning("zones param is ignored without a custom image "
                             "(capella image=...); only /clusters/deploy "
                             "supports it")
        provider = self.input.param("provider", AWS.__str__).lower()
        if provider == "aws":
            self.provider = "aws"
            self.package = "Enterprise"
        elif provider == "gcp":
            self.provider = "hostedGCP"
            self.package = "Enterprise"
        elif provider == "azure":
            self.provider = "hostedAzure"
            self.package = "Enterprise"
        self.capella_cluster_config = CapellaUtils.get_cluster_config(
            description="Amazing Cloud",
            single_az=False,
            provider=self.provider,
            region=self.region if self.provider == "aws" else (
                self.azure_region if self.provider == "hostedAzure"
                else self.gcp_region),
            timezone=Cluster.Timezone.PT,
            plan=self.package,
            version=self.input.capella.get("server_version", None),
            cluster_name="taf_cluster")

        services = self.input.param("services", "data")
        for service_group in services.split("-"):
            service_group = sorted(service_group.split(":"))
            service = service_group[0]
            count = self.num_nodes[service]
            if "data" in service_group:
                count = max(3, self.num_nodes["data"])
            service_config = CapellaUtils.get_cluster_config_spec(
                provider=self.provider,
                services=[self.services_map[_service.lower()] for _service in service_group],
                count=count,
                compute=self.compute[service],
                storage_type=self.storage_type,
                storage_size_gb=self.disk[service],
                storage_iops=self.iops[service],
                diskAutoScaling=self.diskAutoScaling)
            if self.capella_cluster_config["provider"] \
                    != AWS.__str__:
                service_config["disk"].pop("iops")
            self.capella_cluster_config["specs"].append(service_config)

    def create_specs(self):
        provider = self.input.param("provider", "aws").lower()

        specs = []
        services = self.input.param("services", "data")
        for service_group in services.split("-"):
            services = sorted(service_group.split(":"))
            service = services[0]
            spec = {
                "count": self.num_nodes[service],
                "compute": {
                    "type": self.compute[service],
                },
                "services": [{"type": self.services_map[_service.lower()]} for _service in services],
                "disk": {
                    "type": self.storage_type,
                    "sizeInGb": self.disk[service]
                },
                "diskAutoScaling": {"enabled": self.diskAutoScaling}
            }
            if provider in ["aws", "azure"]:
                spec["disk"]["iops"] = self.iops[service]
            specs.append(spec)
        return specs

    def generate_cluster_config_internal(self):
        specs = self.create_specs()
        provider = self.input.param("provider", AWS.__str__).lower()
        if provider == "aws":
            region = self.region
        elif provider == "azure":
            region = self.azure_region
        else:
            region = self.gcp_region
        self.log.info("Specs are {} . Provider is {}. Region is {}".format(specs, provider, region))
        if provider == "aws":
            provider = "hostedAWS"
            package = "enterprise"
        elif provider == "gcp":
            provider = "hostedGCP"
            package = "enterprise"
        elif provider == "azure":
            provider = "hostedAzure"
            package = "enterprise"
        else:
            raise Exception("Provider has to be one of aws, gcp, or azure")
        self.capella_cluster_config = {
            "region": region,
            "provider": provider,
            "name": str(uuid.uuid4()),
            "cidr": None,
            "singleAZ": self.input.param("singleAZ", False),
            "specs": specs,
            "package": package,
            "enableFusion": self.input.param("enableFusion", False),
            "projectId": None,
            "description": "",
        }
        zones = self.get_cluster_zones()
        if zones:
            self.capella_cluster_config["zones"] = zones

        if self.input.capella.get("image"):
            server_version = self.input.capella.get("server_version", None) or os.environ.get("cbs_version")
            release_id = self.input.capella.get("release_id", None)
            self.capella_cluster_config["overRide"] = {"token": self.pod.TOKEN,
                                                       "image": self.provisioned_image,
                                                       "server": server_version}
            if self.input.capella.get("image_hash"):
                self.capella_cluster_config["overRide"]["agent"] = {"hash": self.input.capella.get("image_hash", None)}
            if release_id:
                self.capella_cluster_config["overRide"]["releaseId"] = release_id


class ClusterSetup(ProvisionedBaseTestCase):
    def setUp(self):
        super(ClusterSetup, self).setUp()

        self.log_setup_status("ClusterSetup", "started", "setup")

        # Print cluster stats
        self.cluster_util.print_cluster_stats(self.cluster)
        self.log_setup_status("ClusterSetup", "complete", "setup")

    def tearDown(self):
        super(ClusterSetup, self).tearDown()


class CapellaCollectionSetup(object):
    """
    Capella twin overrides for CollectionBase, mixed in by
    CollectionBase.__new__ when runtype=dedicated.
    Backup tooling (cbbackupmgr / cbcontbk) needs SSH to the nodes,
    which Capella does not give, so its setup and teardown are skipped.
    """
    def _skip_backup_step(self, step):
        self.log.warning("CAPELLA-GAP %s skipped: no SSH to Capella nodes"
                         % step)

    def setup_backup_locations(self):
        self._skip_backup_step("setup_backup_locations")

    def teardown_backup_locations(self):
        self._skip_backup_step("teardown_backup_locations")

    def setup_backup_encryption(self):
        self._skip_backup_step("setup_backup_encryption")

    def teardown_backup_encryption(self):
        self._skip_backup_step("teardown_backup_encryption")
