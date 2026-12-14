'''
Created on 15-Apr-2021

@author: riteshagarwal
'''
import random
import threading
from copy import deepcopy

from BucketLib.BucketOperations import BucketHelper
from BucketLib.bucket import Bucket
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader
from bucket_collections.collections_base import CollectionBase
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from collections_helper.collections_spec_constants import MetaCrudParams
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from pytests.basetestcase import BaseTestCase
from py_constants.cb_constants.CBServer import CbServer
from sdk_client3 import SDKClientPool
from .cbas import CBASQueryLoad
from .cbas import DoctorCBAS
from cluster_utils.cluster_ready_functions import CBCluster
from bucket_utils.bucket_ready_functions import CollectionUtils, JavaDocLoaderUtils, ScopeUtils
from shell_util.remote_connection import RemoteMachineShellConnection
from .workloads import Hotel, default, nimbus, hotel_vector, siftBigANN, \
    MSMARCOEmbeddingProduct, MSMARCOSiftEmbeddingProduct
from gsiLib.gsiHelper import GsiHelper
from .hostedEventing import DoctorEventing
try:
    from .fts import DoctorFTS, FTSQueryLoad
except:
    pass
from membase.api.rest_client import RestConnection
from .n1ql import DoctorN1QL
from .n1ql import QueryLoad
from .opd import OPD
from .workload_template import WorkloadTemplateMixin
from .xdcr import DoctorXDCR


class Murphy(BaseTestCase, OPD, WorkloadTemplateMixin):
    """
    On-prem volume tests.

    Backup coverage is driven by two independent params, so a run can exercise
    cbbackupmgr backup/restore, continuous backup (PITR), or both:

      cbbackup_test  = None | NFS | AWS | Azure | GCP
      cont_bkp_test  = None | single_node | NFS | AWS | Azure | GCP

    Either param needs a backup node (`backup_nodes=1`, or 'backup' in
    `services_init`) to run the CLI tools on. See setup_backup_locations().

    The buckets' workloads come from `val_type`, which gives every bucket the
    same workloads.py workload, or from `workload_template`, which names the
    buckets and gives each its own. See workload_template.py.
    """

    def setUp(self):
        BaseTestCase.setUp(self)

        self.num_scopes = self.input.param("num_scopes", 1)
        self.num_collections = self.input.param("num_collections", 1)
        self.xdcr_scopes = self.input.param("xdcr_scopes", self.num_scopes)
        self.xdcr_collections = self.input.param("xdcr_collections", self.num_collections)
        self.num_collections_bkrs = self.input.param("num_collections_bkrs", self.num_collections)
        self.num_buckets = self.input.param("num_buckets", 1)
        self.kv_nodes = self.nodes_init
        self.cbas_nodes = self.input.param("cbas_nodes", 0)
        self.fts_nodes = self.input.param("fts_nodes", 0)
        self.eventing_nodes = self.input.param("eventing_nodes", 0)
        self.index_nodes = self.input.param("index_nodes", 0)
        self.backup_nodes = self.input.param("backup_nodes", 0)
        self.xdcr_remote_nodes = self.input.param("xdcr_remote_nodes", 0)
        self.num_indexes = self.input.param("num_indexes", 0)
        self.mutation_perc = 100
        self.doc_ops = self.input.param("doc_ops", "create")
        if self.doc_ops:
            self.doc_ops = self.doc_ops.split(':')

        self.threads_calculation()
        self.loader_tasks = list()
        # Background mutation thread; only started by initial_setup() when
        # normal_mutation (or siftBigANN) asks for one
        self.mutation_th = None
        # Handshake used to park/unpark the data and query workloads around
        # steps that need a quiet dataset (see restore_with_workloads_paused)
        self.init_workload_controls()
        self.rest = RestConnection(self.servers[0])
        self.op_type = self.input.param("op_type", "create")
        self.dgm = self.input.param("dgm", None)
        self.available_servers = self.cluster.servers[self.nodes_init:]
        self.num_buckets = self.input.param("num_buckets", 1)
        self.mutate = 0
        self.iterations = self.input.param("iterations", 10)
        self.step_iterations = self.input.param("step_iterations", 1)
        self.rollback = self.input.param("rollback", False)
        self.vbucket_check = self.input.param("vbucket_check", True)
        self.end_step = self.input.param("end_step", None)
        self.key_prefix = "test_docs-"
        self.crashes = self.input.param("crashes", 20)
        self.check_dump_thread = True
        self.skip_read_on_error = False
        self.suppress_error_table = self.input.param("suppress_error_table", False)
        self.track_failures = self.input.param("track_failures", True)
        self.loader_dict = None
        self.parallel_reads = self.input.param("parallel_reads", False)
        self._data_validation = self.input.param("data_validation", True)
        self.fragmentation = int(self.input.param("fragmentation", 50))
        self.key_type = self.input.param("key_type", "SimpleKey")
        self.val_type = self.input.param("val_type", "SimpleValue")
        self.ops_rate = self.input.param("ops_rate", 10000)
        self.cursor_dropping_checkpoint = self.input.param(
            "cursor_dropping_checkpoint", None)
        self.index_timeout = self.input.param("index_timeout", 86400)
        self.assert_crashes_on_load = self.input.param("assert_crashes_on_load",
                                                       True)
        self.gtm = self.input.param("gtm", False)
        # CDC Params
        self.bucket_history_retention_bytes = int(self.input.param("bucket_history_retention_bytes", 0))
        self.bucket_history_retention_seconds = int(self.input.param("bucket_history_retention_seconds", 0))

        # Flag to avoid running initial_setup more than once
        self.initial_setup_done = False
        self.first_backup_done = False

        self.ql = list()
        self.ftsQL = list()
        self.cbasQL = list()
        self.stop_run = False
        self.skip_init = self.input.param("skip_init", False)
        self.query_result = True

        self.esClient = None
        self.esHost = self.input.param("esHost", None)
        self.esAPIKey = self.input.param("esAPIKey", None)
        if self.esHost:
            self.esHost = "http://" + self.esHost + ":9200"
        if self.esAPIKey:
            self.esAPIKey = "".join(self.esAPIKey.split(","))

        self.load_defn = list()
        # A workload template names the buckets and gives each its own
        # workload. Without one, every bucket shares the val_type workload.
        self.workload_template = self.input.param("workload_template", None)
        if self.workload_template:
            self.load_defn = self.load_workload_template(
                self.workload_template)
            self.num_buckets = len(self.load_defn)
        elif self.val_type == "Hotel":
            if self.vector:
                self.load_defn.append(hotel_vector)
            else:
                self.load_defn.append(Hotel)
        elif self.val_type == "siftBigANN":
            self.load_defn.append(siftBigANN)
        elif self.val_type == "MSMARCOEmbeddingProduct":
            self.load_defn.append(MSMARCOEmbeddingProduct)
        elif self.val_type == "MSMARCOSiftEmbeddingProduct":
            self.load_defn.append(MSMARCOSiftEmbeddingProduct)
        elif self.val_type == "Nimbus":
            self.load_defn.append(nimbus)
        else:
            self.load_defn.append(default)

        # Backup / continuous-backup destinations. Resolved and provisioned up
        # front so the location is writable before any bucket starts streaming
        # into it; the CLI wrappers come later, in setup_backup_tools(), once
        # the backup node has joined the cluster.
        self.drBackup = None
        self.drContBackup = None
        self.continuous_backup_timestamps = list()
        # Runs and retries backups/restores (built in setup_backup_tools()),
        # keeping the failed attempts that fail_on_backup_restore_failures()
        # reports at the end of the test
        self.backup_retrier = None

        self.continuous_backup_strategy = self.input.param("continuous_backup_strategy", None)
        if self.continuous_backup_strategy not in [None, "incremental_backup"]:
            self.fail(f"Invalid value for continuous_backup_strategy. Expected either of None, incremental_backup."
                      f"Got: {self.continuous_backup_strategy}")

        # Whether ClusterOpsVolume() restores at the end of each of its
        # iterations. Tests that call it as a sub-step and own the restore
        # themselves turn this off -- see
        # test_30TB_10K_collections_cont_backup.
        self.restore_in_cluster_ops = True
        # Services ClusterOpsVolume() rebalances and fails over. None means
        # take them from the `rebl_services` param; tests that must keep the
        # other service nodes untouched pin it -- see
        # test_30TB_10K_collections_cont_backup.
        self.cluster_ops_services = None
        # Whether ClusterOpsVolume() runs only the steps that keep the node
        # and replica counts unchanged. None leaves the choice to the test:
        # ClusterOpsVolume() treats it as False, while
        # test_30TB_10K_collections_cont_backup picks it from the number of
        # spare servers.
        self.cluster_ops_fixed_topology = self.input.param(
            "cluster_ops_fixed_topology", None)
        if self.skip_init and self.cont_bkp_test:
            # Resuming on an already loaded bucket: its continuous backup is
            # still writing into the location setup_backup_locations() is
            # about to wipe. Stop it first; enable_continuous_backup_on_buckets()
            # starts a fresh chain once the location is back.
            for bucket in self.cluster.buckets:
                self.toggle_continuous_backup(bucket, enable=False)
        self.setup_backup_locations()

        #######################################################################
        self.PrintStep("Step 1: Create a %s node cluster" % self.nodes_init)
        if self.nodes_init > 1 and len(self.cluster.nodes_in_cluster) < self.nodes_init:
            services = list()
            nodes_init = self.cluster.servers[1:self.nodes_init]
            if self.services_init:
                for service in self.services_init.split("-"):
                    services.append(service.replace(":", ","))
            self.task.rebalance(self.cluster, nodes_init, [], services=services*len(nodes_init),
                                validate_bucket_ranking=False)
        self.available_servers = self.cluster.servers[len(self.cluster.nodes_in_cluster):]
        self.cluster_util.set_metadata_purge_interval(self.cluster.master,
                                                      interval=self.bucket_purge_interval)
        # Config / log / audit encryption are cluster-wide settings, so they
        # go on as soon as the cluster has its nodes -- before any bucket or
        # workload exists -- and cover every node that joins later. The
        # bucket key is separate and comes with the buckets, in Step 2.
        self.setup_cluster_encryption_at_rest(self.cluster)
        if self.xdcr_remote_nodes > 0:
            self.assertTrue(self.xdcr_remote_nodes <= len(self.available_servers),
                            "Only {0} nodes available, cannot create XDCR remote with {1} nodes".format(
                                len(self.available_servers), self.xdcr_remote_nodes))
            remote_nodes = self.available_servers[0:self.xdcr_remote_nodes]
            self.available_servers = self.available_servers[self.xdcr_remote_nodes:]
            self.PrintStep("Step 1*: Create a %s node XDCR remote cluster" % self.xdcr_remote_nodes)
            self.xdcr_remote_cluster = CBCluster(
                name="remote", servers=remote_nodes,
                vbuckets=self.vbuckets or CbServer.total_vbuckets)
            self.xdcr_remote_cluster.nodes_in_cluster.append(
                self.xdcr_remote_cluster.master)
            self._initialize_nodes(self.task,
                                   self.xdcr_remote_cluster,
                                   self.disabled_consistent_view,
                                   self.rebalanceIndexWaitingDisabled,
                                   self.rebalanceIndexPausingDisabled,
                                   self.maxParallelIndexers,
                                   self.maxParallelReplicaIndexers,
                                   self.port,
                                   self.quota_percent)

            self.task.rebalance(self.xdcr_remote_cluster, remote_nodes[1:], [],
                                validate_bucket_ranking=False)
        #######################################################################
        self.PrintStep("Step 2: Create required buckets and collections.")
        if self.num_buckets > 10:
            self.bucket_util.change_max_buckets(self.cluster.master,
                                                self.num_buckets)
        # Provision the KMS key for backup EaR before any bucket work: it
        # validates the ear_* / enable_encryption_at_rest combination, and the
        # backup tools need the key whether or not the buckets are new.
        self.setup_backup_encryption()
        if not self.skip_init:
            # The bucket key has to exist before the buckets that reference it
            # are created.
            self.create_encryption_at_rest_key(self.cluster)
            self.create_required_buckets(self.cluster)
        elif self.workload_template:
            self.bind_template_to_existing_buckets()
        else:
            for i, bucket in enumerate(self.cluster.buckets):
                bucket.loadDefn = self.load_defn[i % len(self.load_defn)]
                num_clients = self.input.param("clients_per_db",
                                               min(5, bucket.loadDefn.get("collections")))
                SiriusCouchbaseLoader.create_clients_in_pool(
                    self.cluster.master, self.cluster.master.rest_username,
                    self.cluster.master.rest_password,
                    bucket.name, req_clients=num_clients)
                self.create_sdk_client_pool(self.cluster, self.cluster.buckets, 1)
                for scope in bucket.scopes.keys():
                    if scope == CbServer.system_scope:
                        continue
                    if bucket.loadDefn.get("collections") > 0:
                        self.collection_prefix = self.input.param("collection_prefix",
                                                                  "VolumeCollection")

                        for i in range(bucket.loadDefn.get("collections")):
                            collection_name = self.collection_prefix + str(i)
                            collection_spec = {"name": collection_name}
                            CollectionUtils.create_collection_object(bucket, scope, collection_spec)
                # After the loadDefn collections above, whose objects come
                # out with num_items=0
                self._sync_bucket_from_server(bucket)

        coll_id = self.input.param("collection_id", False)
        if coll_id and self.val_type in ("siftBigANN",
                                         "MSMARCOEmbeddingProduct",
                                         "MSMARCOSiftEmbeddingProduct"):
            coll_id = coll_id.split(",")
            for bucket in self.cluster.buckets:
                bucket.loadDefn["collections_defn"] = [defn for defn in bucket.loadDefn["collections_defn"] if defn.get("collection_id") in coll_id]
        # if self.esHost and self.esAPIKey:
        #     self.esClient = EsClient(self.esHost, self.esAPIKey)
        #     self.esClient.initializeSDK()
        #     if not self.skip_init:
        #         for bucket in self.cluster.buckets:
        #             for scope in bucket.scopes.keys():
        #                 if scope == CbServer.system_scope:
        #                     continue
        #                 for collection in bucket.scopes[scope].collections.keys():
        #                     if scope == CbServer.system_scope:
        #                         continue
        #                     if collection == "_default" and scope == "_default":
        #                         continue
        #                     self.esClient.deleteESIndex(collection.lower())
        #                     self.esClient.createESIndex(collection.lower())
        if self.xdcr_remote_nodes > 0:
            self.PrintStep("Step 2*: Create required buckets and collections on XDCR remote.")
            self.create_encryption_at_rest_key(self.xdcr_remote_cluster)
            self.create_required_buckets(cluster=self.xdcr_remote_cluster)
            # Increase number of collections to increase number of replicated docs
            self.drXDCR = DoctorXDCR(self.cluster, self.xdcr_remote_cluster)

        self.rest = RestConnection(self.cluster.master)
        self.af_timeout = self.input.param("af_timeout", 600)
        self.af_enable = self.input.param("af_enable", True)
        storageModeGSI = self.input.param("storageModeGSI", "plasma")
        self.rest.set_indexer_storage_mode(storageModeGSI)
        self.assertTrue(
            self.rest.update_autofailover_settings(self.af_enable,
                                                   self.af_timeout),
            "AutoFailover disabling failed")
        self.max_commit_points = self.input.param("max_commit_points", None)
        props = "magma"

        if self.max_commit_points is not None:
            props += ";magma_max_checkpoints={}".format(self.max_commit_points)
            self.log.debug("props== {}".format(props))
            self.bucket_util.update_bucket_props(
                    "backend", props,
                    self.cluster, self.cluster.buckets)

        server = self.rest.get_nodes_self()
        if self.cbas_nodes>0 and self.cbas_nodes > len(self.cluster.cbas_nodes):
            self.rest.set_service_mem_quota({CbServer.Settings.CBAS_MEM_QUOTA:
                                             int(server.mcdMemoryReserved - 100
                                                 )})
            nodes = len(self.cluster.nodes_in_cluster)
            self.task.rebalance(self.cluster,
                                self.servers[nodes:nodes+self.cbas_nodes], [],
                                services=["cbas"]*self.cbas_nodes,
                                validate_bucket_ranking=False)

            self.available_servers = [servs for servs in self.available_servers
                                      if servs not in self.cluster.cbas_nodes]

        if self.backup_nodes:
            nodes = len(self.cluster.nodes_in_cluster)
            self.task.rebalance(self.cluster,
                                self.servers[nodes:nodes+self.backup_nodes], [],
                                services=["backup"]*self.backup_nodes,
                                validate_bucket_ranking=False)
            self.available_servers = [servs for servs in self.available_servers
                                      if servs not in self.cluster.backup_nodes]

        if self.index_nodes>0 and self.index_nodes > len(self.cluster.index_nodes):
            self.indexer_mem_quota = self.input.param("indexer_mem_quota", None)
            if self.indexer_mem_quota:
                self.rest.set_service_mem_quota({CbServer.Settings.INDEX_MEM_QUOTA:
                                             int(self.indexer_mem_quota
                                                 )})
            else:
                self.rest.set_service_mem_quota({CbServer.Settings.INDEX_MEM_QUOTA:
                                             int(server.mcdMemoryReserved - 100
                                                 )})

            nodes = len(self.cluster.nodes_in_cluster)
            reb_result = self.task.rebalance(
                self.cluster,
                self.servers[nodes:nodes+self.index_nodes], [],
                services=["index,n1ql"]*self.index_nodes,
                validate_bucket_ranking=False)
            self.assertTrue(reb_result, "Rebalance failed")
            self.available_servers = [servs for servs in self.available_servers
                                      if servs not in self.cluster.index_nodes]

        if self.cluster.index_nodes:
            redistribute_indexes = self.input.param("redistribute_indexes", True)
            index_replica = self.input.param("index_replica", 0)
            enable_page_bloom_filter = self.input.param("enable_page_bloom_filter", False)
            indexer_threads = self.input.param("indexer_threads", 72)
            memory_snapshot_interval = self.input.param("memory_snapshot_interval", 200)
            stable_snapshot_interval = self.input.param("stable_snapshot_interval", 5000)
            max_rollback_points = self.input.param("max_rollback_points", 2)
            index_log_level = self.input.param("index_log_level", "info")
            enable_shard_affinity = self.input.param("enableShardAffinity", True)
            redistribute_indexes = str(redistribute_indexes).lower()
            enable_page_bloom_filter = str(enable_page_bloom_filter).lower()
            enable_shard_affinity = str(enable_shard_affinity).lower()

            self.log.info("Setting indexer params")
            self.rest.set_indexer_params(redistributeIndexes=redistribute_indexes,
                                         numReplica=index_replica,
                                         enablePageBloomFilter=enable_page_bloom_filter,
                                         indexerThreads=indexer_threads,
                                         memorySnapshotInterval=memory_snapshot_interval,
                                         stableSnapshotInterval=stable_snapshot_interval,
                                         maxRollbackPoints=max_rollback_points,
                                         logLevel=index_log_level,
                                         storageMode=storageModeGSI,
                                         enableShardAffinity=enable_shard_affinity)

            self.gsi_rest = GsiHelper(self.cluster.index_nodes[0], self.log)
            enableInMemoryCompression = self.input.param("enableInMemoryCompression", False)
            if enableInMemoryCompression is False:
                self.sleep(30, "sleep before setting indexer params")
                self.gsi_rest.set_index_settings({"indexer.plasma.mainIndex.enableInMemoryCompression": False})
            reranking = self.input.param("reranking", False)
            if reranking is False:
                self.sleep(30, "sleep before setting indexer params")
                self.gsi_rest.set_index_settings({"indexer.scan.vector.rerank_factor": 0})
            self.gsi_rest.set_index_settings({"indexer.settings.enable_corrupt_index_backup": True})
            self.gsi_rest.set_index_settings({"indexer.settings.corrupt_index_num_backups": 10})
            self.gsi_rest.set_index_settings({"indexer.settings.generateScanReport": True})
            self.gsi_rest.set_index_settings_internal({"indexer.plasma.numReaders": 72})
            self.gsi_rest.set_index_settings_internal({"indexer.bhive.numReaders": 72})
            self.gsi_rest.set_index_settings_internal({"indexer.bhive.numBuilder": 9})
            self.gsi_rest.set_index_settings_internal({"indexer.bhive.topNScan": 300})
            self.gsi_rest.set_index_settings_internal({"indexer.bhive.enableBreakPad": True})
        # self.sleep(10, "sleep  after setting indexer params")
        if self.fts_nodes>0 and self.fts_nodes > len(self.cluster.fts_nodes):
            self.rest.set_service_mem_quota({CbServer.Settings.FTS_MEM_QUOTA:
                                             int(server.mcdMemoryReserved*0.7
                                                 )})
            nodes = len(self.cluster.nodes_in_cluster)
            self.task.rebalance(self.cluster,
                                self.servers[nodes:nodes+self.fts_nodes], [],
                                services=["fts"]*self.fts_nodes,
                                validate_bucket_ranking=False)
            self.available_servers = [servs for servs in self.available_servers
                                      if servs not in self.cluster.fts_nodes]
        if self.eventing_nodes>0 and self.eventing_nodes > len(self.cluster.eventing_nodes):
            self.rest.set_service_mem_quota({CbServer.Settings.EVENTING_MEM_QUOTA:
                                             int(server.mcdMemoryReserved*0.7
                                                 )})
            nodes = len(self.cluster.nodes_in_cluster)
            self.task.rebalance(self.cluster,
                                self.servers[nodes:nodes+self.eventing_nodes], [],
                                services=["eventing"]*self.eventing_nodes,
                                validate_bucket_ranking=False)
            self.available_servers = [servs for servs in self.available_servers
                                      if servs not in self.cluster.eventing_nodes]

        cluster_rest = ClusterRestAPI(self.cluster.master)
        self.setup_backup_tools(cluster_rest.base_url)
        self.enable_continuous_backup_on_buckets()

        # initial_setup() builds FTS indexes / analytics datasets whenever such
        # nodes exist, from workload keys that only the val_type workloads
        # have. Fail before any data is loaded rather than after.
        if self.workload_template and (self.cluster.fts_nodes
                                       or self.cluster.cbas_nodes):
            self.fail("workload_template drives GSI query loads only, but "
                      "the cluster has FTS or analytics nodes")

        if self.cluster.index_nodes:
            self.drIndex = DoctorN1QL(self.bucket_util)
        if self.cluster.cbas_nodes:
            self.drCBAS = DoctorCBAS(self.bucket_util)
        if self.cluster.fts_nodes:
            self.drFTS = DoctorFTS(self.bucket_util)

        self.writer_threads = self.input.param("writer_threads", "disk_io_optimized")
        self.reader_threads = self.input.param("reader_threads", "disk_io_optimized")
        self.storage_threads = self.input.param("storage_threads", 40)
        cluster_rest.manage_global_memcached_setting(
            num_writer_threads=self.writer_threads,
            num_reader_threads=self.reader_threads,
            num_storage_threads=self.storage_threads)
        self.stop_rebalance = self.input.param("pause_rebalance", False)
        # Unchanged ~10s progress polls before a rebalance counts as hung
        # (3000 ~ 8h, 8640 ~ 24h)
        self.retry_get_process_num = self.input.param(
            "retry_get_process_num", 3000)
        self.log_query_failures = True
        JavaDocLoaderUtils(self.bucket_util, self.cluster_util)

        self.log_setup_status("Hospital.Murphy", "complete", "setup")

    def tearDown(self):
        for task in self.loader_tasks:
            self.doc_loading_tm.stop_task(task)
        self.check_dump_thread = False
        self.mutations = False
        self.stop_run = True
        self.stop_crash = True
        if self.cluster.index_nodes:
            self.drIndex.discharge_N1QL()
        for task in self.ql:
            task.stop_query_load()
        for task in self.ftsQL:
            task.stop_query_load()
        for task in self.cbasQL:
            task.stop_query_load()

        self.teardown_backup_locations()
        # Before BaseTestCase.tearDown() drops the buckets: ns_server refuses
        # to delete a secret while a bucket still references it.
        self.teardown_backup_encryption()

        BaseTestCase.tearDown(self)

    def create_required_collections(self, cluster, buckets=None):
        # A template names the collections after their collection_id
        if self.workload_template:
            return self.create_template_collections(cluster, buckets)
        return OPD.create_required_collections(self, cluster, buckets)

    def _sync_bucket_from_server(self, bucket):
        """
        For a run resumed on an already loaded bucket (skip_init=True), where
        get_all_buckets() leaves the bucket object's history retention and
        scope/collection tree at their defaults: read both back from the
        server, with each collection's current doc count as its num_items.

        Continuous backup is then re-enabled without resetting the bucket's
        history retention, the collection-creation and fill phases see their
        work as already done, and the spec-driven loads address the existing
        key ranges.
        """
        status, info = BucketRestApi(self.cluster.master).get_bucket_info(
            bucket_name=bucket.name)
        if status:
            bucket.historyRetentionSeconds = info.get(
                Bucket.historyRetentionSeconds, 0)
            bucket.historyRetentionBytes = info.get(
                Bucket.historyRetentionBytes, 0)

        doc_counts = self.bucket_util.get_doc_count_per_collection(
            self.cluster, bucket)
        num_collections = 0
        for scope_name, collections in doc_counts.items():
            # Skip the "count"/"manifest_uid" entries and the system scope,
            # whose objects every Bucket already carries
            if not isinstance(collections, dict) \
                    or scope_name == CbServer.system_scope:
                continue
            ScopeUtils.create_scope_object(bucket, {"name": scope_name})
            for c_name, c_stats in collections.items():
                CollectionUtils.create_collection_object(
                    bucket, scope_name,
                    {"name": c_name, "num_items": c_stats.get("items", 0)})
                num_collections += 1
        self.log.info(f"Synced {bucket.name} from the server: "
                      f"{num_collections} collections, history retention "
                      f"{bucket.historyRetentionSeconds}s / "
                      f"{bucket.historyRetentionBytes} bytes")

    def __init_doc_params(self):
        self.create_perc = self.input.param("create_perc", 100)
        self.update_perc = self.input.param("update_perc", 20)
        self.delete_perc = self.input.param("delete_perc", 20)
        self.expiry_perc = self.input.param("expiry_perc", 20)
        self.read_perc = self.input.param("read_perc", 20)
        self.start = 0
        self.end = 0
        self.initial_items = self.start
        self.final_items = self.end
        self.create_end = 0
        self.create_start = 0
        self.update_end = 0
        self.update_start = 0
        self.delete_end = 0
        self.delete_start = 0
        self.expire_end = 0
        self.expire_start = 0

    def testKvRangeScan(self):
        self.create_perc = 100
        self.PrintStep(f"Step 1: Create {self.num_items} items: {self.key_type}")
        if not self.skip_init:
            JavaDocLoaderUtils.load_data(self.cluster, self.cluster.buckets)

        self.drN1QL = DoctorN1QL(self.cluster, self.bucket_util,
                                 self.num_indexes, num_query=5,
                                 query_without_index=True)

        th = threading.Thread(target=self.drN1QL.run_concurrent_queries,
                              kwargs=dict(num_queries=5))
        th.start()

        self.doc_ops = self.input.param("doc_ops", "create").split(":")
        perc = 100/len(self.doc_ops)
        self.expiry_perc = perc
        self.create_perc = perc
        self.update_perc = perc
        self.delete_perc = perc
        self.read_perc = perc
        JavaDocLoaderUtils.generate_docs(
            doc_ops=self.doc_ops,
            read_start=0,
            read_end=self.num_items,
            create_start=self.num_items,
            create_end=self.num_items*10,
            update_start=0,
            update_end=self.num_items*10,
            delete_start=self.num_items//2,
            delete_end=self.num_items,
            expire_start=self.num_items,
            expire_end=self.num_items*10)
        loader_tasks = JavaDocLoaderUtils.perform_load(
            wait_for_load=False, validate_data=False)
        crash_th = threading.Thread(target=self.crash_memcached,
                                    kwargs={"graceful": False})
        crash_th.start()
        self.doc_loading_tm.getAllTaskResult()

        self.stop_crash = True
        crash_th.join()
        self.drN1QL.discharge_N1QL()
        th.join()
        self.PrintStep("testKvRangeScan ends")

    def SteadyStateVolume(self):
        self.initial_setup()
        self.loop = 1
        self.doc_ops = self.input.param("doc_ops", "expiry").split(":")
        perc = 100/len(self.doc_ops)
        self.expiry_perc = perc
        self.create_perc = perc
        self.update_perc = perc
        self.delete_perc = perc
        self.read_perc = perc
        self.mutation_perc = self.input.param("mutation_perc", 100)

        while self.loop <= self.iterations:
            #######################################################################
            '''
            creates: 0 - 10M
            deletes: 0 - 10M
            Final Docs = 0
            '''
            if self.workload_template:
                self.template_steady_state_wave()
            else:
                for bucket in self.cluster.buckets:
                    JavaDocLoaderUtils.generate_docs(bucket=bucket)
                JavaDocLoaderUtils.perform_load(self.cluster, self.cluster.buckets,
                                                validate_data=True)

            # Taking incremental backups and recording timestamps for PITR
            self.traditional_backup_and_record_timestamp_for_continuous_backup()

            self.loop += 1
        # self.stop_stats = True
        # stat_th.join()

        # Record "end" (latest data) as a timestamp for PITR
        self.traditional_backup_and_record_timestamp_for_continuous_backup(order=["record_everything"])

        # Restore using backup/PITR.
        # The mutation thread started by initial_setup() is still running here
        # -- this test never clears self.mutations -- so the workloads have to
        # be parked before the flush, or the item count captured to verify the
        # restore is taken while docs are still being written.
        self.restore_with_workloads_paused()
        self.fail_on_backup_restore_failures()

    def initial_setup(self):
        if self.cluster.sdk_client_pool is None:
            # Make sure we have atleast one python Client
            # for doing any validation / cluster operations from test
            self.cluster.sdk_client_pool = SDKClientPool()
            for bucket in self.cluster.buckets:
                self.cluster.sdk_client_pool.create_clients(
                    self.cluster, bucket=bucket,
                    servers=[self.cluster.master],
                    req_clients=1)

        if self.initial_setup_done or self.skip_init:
            return

        # Set this flag, so this cannot be run if called again within the test
        self.initial_setup_done = True

        cpu_monitor = threading.Thread(target=self.print_stats_loop,
                                       kwargs={"cluster": self.cluster})
        cpu_monitor.start()

        self.monitor_query_status()
        self.skip_read_on_error = True
        self.suppress_error_table = self.input.param("suppress_error_table", False)
        shell = RemoteMachineShellConnection(self.cluster.master)
        shell.enable_diag_eval_on_non_local_hosts()
        shell.disconnect()

        # Rotate query plan stability (prepared_only -> ad_hoc ->
        # ad_hoc_read_only -> off -> ...) every 2h for the rest of the run.
        if self.cluster.query_nodes and \
                self.input.param("rotate_plan_stability", True):
            self.start_plan_stability_rotation()

        '''
        Create sequential: 0 - 10M
        Final Docs = 10M (0-10M, 10M seq items)
        '''
        if self.vector and self.cluster.eventing_nodes:
            self.drEventing = DoctorEventing(self.bucket_util)
            self.drEventing.create_eventing_function(self.cluster, file="pytests/aGoodDoctor/vector_xattr.json")
            self.drEventing.lifecycle_operation_for_all_functions(self.cluster, "deploy", "deployed")

        if self.workload_template:
            # Each bucket with its own valType's loader and rates
            self.template_initial_load()
        elif self.val_type == "siftBigANN":
            if not self.skip_init:
                JavaDocLoaderUtils.load_sift_data(self.cluster, self.cluster.buckets,
                                                  overRidePattern={"create": 100, "update": 0, "delete": 0, "read": 0, "expiry": 0},
                                                  wait_for_stats=False,
                                                  validate_data=False)
        elif self.val_type in ("MSMARCOEmbeddingProduct",
                               "MSMARCOSiftEmbeddingProduct"):
            if not self.skip_init:
                JavaDocLoaderUtils.load_msmarco_data(self.cluster, self.cluster.buckets,
                                                     overRidePattern={"create": 100, "update": 0, "delete": 0, "read": 0, "expiry": 0},
                                                     wait_for_stats=False,
                                                     validate_data=False)
        else:
            if not self.skip_init:
                JavaDocLoaderUtils.load_data(self.cluster, self.cluster.buckets,
                                            overRidePattern={"create": 100, "update": 0, "delete": 0, "read": 0, "expiry": 0})
            else:
                for bucket in self.cluster.buckets:
                    JavaDocLoaderUtils.generate_docs(
                        doc_ops=["create"],
                        create_start=0,
                        create_end=bucket.loadDefn.get("num_items"),
                        bucket=bucket)
        for bucket in self.cluster.buckets:
            if self.workload_template:
                self.record_template_collection_items(bucket)
                continue
            per_coll_items = bucket.loadDefn.get("num_items", 0)
            for scope_name, scope_obj in bucket.scopes.items():
                if scope_name == CbServer.system_scope:
                    continue
                for coll_name, coll_obj in scope_obj.collections.items():
                    if coll_name == "_default" and scope_name == "_default":
                        # Skipping _default since this was never loaded
                        continue
                    coll_obj.num_items = per_coll_items
                    coll_obj.doc_index = (0, per_coll_items)
        self.print_stats(self.cluster)

        if self.cluster.cbas_nodes:
            self.drCBAS.create_datasets(self.cluster.buckets)
            self.drCBAS.create_indexes(self.cluster.buckets)
            result = self.drCBAS.wait_for_ingestion(
                self.cluster.buckets, self.index_timeout)
            self.assertTrue(result, "CBAS ingestion couldn't complete in time: %s" % self.index_timeout)
            for bucket in self.cluster.buckets:
                if bucket.loadDefn.get("cbasQPS", 0) > 0:
                    ql = CBASQueryLoad(bucket)
                    ql.start_query_load()
                    self.cbasQL.append(ql)

        if self.cluster.index_nodes:
            self.combinational = self.input.param("combinational", False)
            self.drIndex.create_indexes(self.cluster.buckets, base64=self.base64, xattr=self.xattr,
                                        combinational=self.combinational)
            results = self.drIndex.build_indexes(self.cluster, self.cluster.buckets, wait=True)
            for index_name, result in results.items():
                if result is False:
                    self.fail("Index {} build failed or timed out or warming up".format(index_name))
            self.check_index_pending_mutations(self.cluster)
            self.end_step_checks(" after initial index build is completed")
            for bucket in self.cluster.buckets:
                if bucket.loadDefn.get("2iQPS", 0) > 0:
                    ql = QueryLoad(self.mockVector, bucket,
                                   validate_item_count=self.input.param("validate_query_results", True),
                                   esClient=self.esClient, log_fail=self.log_query_failures)
                    ql.start_query_load()
                    self.ql.append(ql)
            self.drIndex.start_update_stats(self.cluster)
            self.drIndex.start_index_stats(self.cluster)
            if self.input.param("configure_awr_aus", True):
                self.set_awr_aus()

        if self.cluster.fts_nodes:
            self.drFTS.create_fts_indexes(self.cluster, dims=self.dim,
                                          _type=self.fts_index_type)
            status = self.drFTS.wait_for_fts_index_online(self.cluster,
                                                          self.index_timeout)
            self.assertTrue(status, "FTS index build failed.")
            self.sleep(300, "Wait for memory to be released after FTS index build.")
            for bucket in self.cluster.buckets:
                if bucket.loadDefn.get("ftsQPS", 0) > 0:
                    ql = FTSQueryLoad(self.cluster, bucket, self.esClient,
                                  self.mockVector, self.dim, self.base64)
                    ql.start_query_load()
                    self.ftsQL.append(ql)

        if self.xdcr_remote_nodes > 0:
            self.drXDCR.create_remote_ref("magma_xdcr")
            for bucket in self.cluster.buckets:
                self.drXDCR.create_replication("magma_xdcr", bucket.name, bucket.name)

        self.PrintStep("Running Query workload for {} with NO mutations".format(
            self.input.param("steady_state_workload_sleep", 300)))
        self.sleep(self.input.param("steady_state_workload_sleep", 300))
        self.end_step_checks(" queries withOUT mutations")

        if self.rollback:
            self.trigger_rollback()

        normal_mutation = self.input.param("normal_mutation", True)
        # Every template bucket holds a file-driven vector dataset
        if self.workload_template or self.val_type in (
                "siftBigANN", "MSMARCOEmbeddingProduct",
                "MSMARCOSiftEmbeddingProduct"):
            self.mutations = True
            self.mutation_th = threading.Thread(target=self.vector_file_mutations)
            self.mutation_th.start()

            self.PrintStep("Running Query workload for {} during mutations".format(
                self.input.param("mutations_only_workload_sleep", 300)))
            self.restart_query_load(self.cluster, 0)
            self.sleep(self.input.param("mutations_only_workload_sleep", 300))
            self.end_step_checks(" queries with mutations")
        elif normal_mutation:
            self.mutations = True
            self.mutation_th = threading.Thread(target=self.normal_mutations)
            self.mutation_th.start()

        # Take first backup
        if self.cont_bkp_test and self.drBackup is not None:
            self.sleep(60 * self.continuous_backup_interval * 2,
                       "Sleep for a while before taking first backup")
        if not self.first_backup_done:
            self.traditional_backup_and_record_timestamp_for_continuous_backup(order=["traditional_backup"])
            self.first_backup_done = True

    def test_rebalance(self):
        self.initial_setup()

        self.loop = 1
        self.rebl_nodes = self.input.param("rebl_nodes", 0)
        self.max_rebl_nodes = self.input.param("max_rebl_nodes", 1)

        self.rebl_services = self.input.param("rebl_services", "fts").split("-")
        self.sleep(30)
        self.mutation_perc = self.input.param("mutation_perc", 100)
        while self.loop <= self.iterations:
            self.rebl_nodes += 1
            if self.rebl_nodes > self.max_rebl_nodes:
                self.rebl_nodes = 1
            for service in self.rebl_services:
                ###################################################################
                self.PrintStep("Step 6.{}: Rebalance SWAP with Loading of docs".
                               format(self.loop))
                rebalance_task = self.rebalance(nodes_in=self.rebl_nodes,
                                                nodes_out=self.rebl_nodes,
                                                services=[service]*self.rebl_nodes,
                                                retry_get_process_num=self.retry_get_process_num)
                self.sleep(60, "Sleep for 60s for rebalance to start")
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.print_stats(self.cluster)
                self.sleep(10, "Sleep for 60s after rebalance")

                self.PrintStep("Step 4.{}: Rebalance IN with Loading of docs".
                               format(self.loop))
                rebalance_task = self.rebalance(nodes_in=self.rebl_nodes,
                                                nodes_out=0,
                                                services=[service]*self.rebl_nodes,
                                                retry_get_process_num=self.retry_get_process_num)
                self.sleep(60, "Sleep for 60s for rebalance to start")
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.print_stats(self.cluster)
                self.sleep(10, "Sleep for 60s after rebalance")

                self.PrintStep("Step 5.{}: Rebalance OUT with Loading of docs".
                               format(self.loop))
                rebalance_task = self.rebalance(nodes_in=0,
                                                nodes_out=self.rebl_nodes,
                                                services=[service],
                                                retry_get_process_num=self.retry_get_process_num)
                self.sleep(60, "Sleep for 60s for rebalance to start")
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.print_stats(self.cluster)
                self.sleep(10, "Sleep for 60s after rebalance")

                self.PrintStep("Step 7.{}: Rebalance IN/OUT with Loading of docs".
                               format(self.loop))
                rebalance_task = self.rebalance(nodes_in=self.rebl_nodes+1,
                                                nodes_out=self.rebl_nodes,
                                                services=[service]*(self.rebl_nodes+1),
                                                retry_get_process_num=self.retry_get_process_num)
                self.sleep(60, "Sleep for 60s for rebalance to start")
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.print_stats(self.cluster)
                self.sleep(10, "Sleep for 60s after rebalance")

                self.PrintStep("Step 8.{}: Rebalance OUT/IN with Loading of docs".
                               format(self.loop))
                rebalance_task = self.rebalance(nodes_in=self.rebl_nodes,
                                                nodes_out=self.rebl_nodes+1,
                                                services=[service]*self.rebl_nodes,
                                                retry_get_process_num=self.retry_get_process_num)
                self.sleep(60, "Sleep for 60s for rebalance to start")
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.print_stats(self.cluster)
                self.sleep(10, "Sleep for 60s after rebalance")

                self.loop += 1
            if self.track_failures:
                self.data_validation(self.cluster)

    def SystemTestMagma(self):
        self.initial_setup()

        self.loop = 1
        self.key_type = "RandomKey"
        self.crash_count = 0
        self.rebl_nodes = self.input.param("rebl_nodes", 0)
        self.max_rebl_nodes = self.input.param("max_rebl_nodes", 1)

        while self.loop <= self.iterations:
            ###################################################################
            self.PrintStep("Step 4: Rebalance in with Loading of docs")
            rebalance_task = self.rebalance(nodes_in=1, nodes_out=0)
            self.sleep(60, "Sleep for 60s for rebalance to start")

            if self.stop_rebalance:
                rebalance_task = self.pause_rebalance()
            else:
                rebalance_task = self.abort_rebalance(rebalance_task, "kill_memcached")

            if rebalance_task is not None:
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            self.PrintStep("Step 5: Crash Magma/memc with Loading of docs")
            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 6: Rebalance Out with Loading of docs")
            rebalance_task = self.rebalance(nodes_in=0, nodes_out=1)
            self.sleep(60, "Sleep for 60s for rebalance to start")

            if self.stop_rebalance:
                rebalance_task = self.pause_rebalance()
            else:
                rebalance_task = self.abort_rebalance(rebalance_task, "kill_memcached")

            if rebalance_task is not None:
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            self.PrintStep("Step 7: Crash Magma/memc with Loading of docs")
            th = threading.Thread(target=self.crash_memcached,
                                    kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 8: Rebalance In_Out with Loading of docs")
            rebalance_task = self.rebalance(nodes_in=2, nodes_out=1,
                                            services=["kv"]*2)
            self.sleep(60, "Sleep for 60s for rebalance to start")

            if self.stop_rebalance:
                rebalance_task = self.pause_rebalance()
            else:
                rebalance_task = self.abort_rebalance(rebalance_task, "kill_memcached")

            if rebalance_task is not None:
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            self.PrintStep("Step 9: Crash Magma/memc with Loading of docs")
            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 10: Swap with Loading of docs")

            rebalance_task = self.rebalance(nodes_in=1, nodes_out=1)
            self.sleep(60, "Sleep for 60s for rebalance to start")

            if self.stop_rebalance:
                rebalance_task = self.pause_rebalance()
            else:
                rebalance_task = self.abort_rebalance(rebalance_task, "kill_memcached")

            if rebalance_task is not None:
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            self.PrintStep("Step 10: Crash Magma/memc with Loading of docs")
            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 11: Failover a node and RebalanceOut that node \
            with loading in parallel")

            # Chose node to failover
            self.rest = RestConnection(self.cluster.master)
            nodes = [node for node in self.cluster.kv_nodes if node.ip != self.cluster.master.ip]
            self.chosen = random.sample(nodes, self.num_replicas)

            # Mark Node for failover
            self.success_failed_over = True
            for node in self.chosen:
                failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                node.id = failover_node.id
                success_failed_over = self.rest.fail_over(failover_node.id,
                                                          graceful=True)
                self.success_failed_over = self.success_failed_over and success_failed_over
                self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
            self.sleep(600, "Waiting for data to go in after failover.")

            # Rebalance out failed over node
            self.nodes = self.rest.node_statuses()
            self.rest.rebalance(otpNodes=[node.id for node in self.nodes],
                                ejectedNodes=[node.id for node in self.chosen])
            self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Rebalance failed")
            servs_out = []
            for failed_over in self.chosen:
                servs_out += [node for node in self.cluster.servers
                              if node.ip == failed_over.ip]
                self.cluster.kv_nodes.remove(failed_over)
            self.available_servers += servs_out
            self.print_stats(self.cluster)

            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 12: Failover a node and FullRecovery\
             that node")

            self.rest = RestConnection(self.cluster.master)
            self.nodes = self.cluster_util.get_nodes(self.cluster.master)
            self.chosen = random.sample(self.cluster.kv_nodes, self.num_replicas)

            # Mark Node for failover
            self.success_failed_over = True
            for node in self.chosen:
                failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                node.id = failover_node.id
                success_failed_over = self.rest.fail_over(failover_node.id,
                                                          graceful=True)
                self.success_failed_over = self.success_failed_over and success_failed_over
                self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
            self.sleep(600, "Waiting for data to go in after failover.")
            self.rest.monitorRebalance(progress_count=50000)

            # Mark Node for full recovery
            if self.success_failed_over:
                for node in self.chosen:
                    self.rest.set_recovery_type(otpNode=node.id,
                                                recoveryType="full")

            rebalance_task = self.task.async_rebalance(
                self.cluster, [], [],
                retry_get_process_num=self.retry_get_process_num,
                validate_bucket_ranking=False)
            self.task_manager.get_task_result(rebalance_task)
            self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 13: Failover a node and DeltaRecovery that \
            node with loading in parallel")

            self.rest = RestConnection(self.cluster.master)
            self.nodes = self.cluster_util.get_nodes(self.cluster.master)
            self.chosen = random.sample(self.cluster.kv_nodes, self.num_replicas)

            # Mark Node for failover
            self.success_failed_over = True
            for node in self.chosen:
                failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                node.id = failover_node.id
                success_failed_over = self.rest.fail_over(failover_node.id,
                                                          graceful=True)
                self.success_failed_over = self.success_failed_over and success_failed_over
                self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
            self.sleep(600, "Waiting for data to go in after failover.")
            self.rest.monitorRebalance(progress_count=50000)

            # Mark Node for delta recovery
            if self.success_failed_over:
                for node in self.chosen:
                    self.rest.set_recovery_type(otpNode=node.id,
                                                recoveryType="delta")

            self.sleep(60, "Waiting for delta recovery to finish and settle down cluster.")
            rebalance_task = self.task.async_rebalance(
                self.cluster, [], [],
                retry_get_process_num=self.retry_get_process_num,
                validate_bucket_ranking=False)
            self.task.jython_task_manager.get_task_result(rebalance_task)
            self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 14: Updating the bucket replica to 2")

            bucket_helper = BucketHelper(self.cluster.master)
            for i in range(len(self.cluster.buckets)):
                bucket_helper.change_bucket_props(
                    self.cluster.buckets[i], replicaNumber=2)

            rebalance_task = self.rebalance(nodes_in=1, nodes_out=0)
            self.sleep(60, "Sleep for 60s for rebalance to start")

            if self.stop_rebalance:
                rebalance_task = self.pause_rebalance()

            self.task_manager.get_task_result(rebalance_task)
            self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 15: Updating the bucket replica to 1")
            bucket_helper = BucketHelper(self.cluster.master)
            for i in range(len(self.cluster.buckets)):
                bucket_helper.change_bucket_props(
                    self.cluster.buckets[i], replicaNumber=1)

            rebalance_task = self.task.async_rebalance(
                self.cluster, [], [],
                retry_get_process_num=self.retry_get_process_num,
                validate_bucket_ranking=False)
            if self.stop_rebalance:
                rebalance_task = self.pause_rebalance()

            self.task_manager.get_task_result(rebalance_task)
            self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

            th = threading.Thread(target=self.crash_memcached,
                                  kwargs={"graceful": False})
            th.start()
            while self.crash_count < self.crashes:
                continue
            self.stop_crash = True
            th.join()

            ###################################################################
            self.PrintStep("Step 16: Start the entire process again")
            self.loop += 1
            if self.loop < self.iterations:
                self.sleep(10)
                if len(self.cluster.kv_nodes) > self.nodes_init:
                    rebalance_task = self.rebalance(nodes_in=[], nodes_out=int(len(self.cluster.kv_nodes) + 1 - self.nodes_init),
                                                    services=["kv"])
                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
            self.print_stats(self.cluster)

        self.log.info("Volume Test Run Complete")
        self.mutations = False
        self.doc_loading_tm.abort_all_tasks()

    def ClusterOpsVolume(self):
        self.loop = 1

        self.initial_setup()

        self.loop = 0

        if self.cluster_ops_fixed_topology:
            self.PrintStep("Fixed topology: running only the failover -> "
                           "full / delta recovery steps; skipping rebalance "
                           "in/out/swap, failover -> rebalance out and the "
                           "replica change")

        while self.loop < self.iterations:
            ###################################################################
            '''
            Existing:
            Sequential: 0 - 10M
            Random: 0 - 20M

            This Step:
            Create Random: 20 - 30M
            Delete Random: 10 - 20M
            Update Random: 0 - 10M
            Nodes In Cluster = 3 -> 4

            Final Docs = 30M (Random: 0-10M, 20-30M, Sequential: 0-10M)
            Nodes In Cluster = 4
            '''
            self.rebl_services = self.cluster_ops_services \
                or self.input.param("rebl_services", "kv").split("-")
            self.rebl_nodes = self.input.param("rebl_nodes", 1)
            for service in self.rebl_services:
                # Set here, not in Step 11: a fixed topology skips Step 11,
                # but the full and delta recovery steps below read it.
                # ns_server allows graceful failover only for kv nodes.
                graceful = service == "kv"

                # Steps 5 - 12 add or remove nodes. A fixed topology
                # (cluster_ops_fixed_topology=True) skips them, for clusters with no
                # spare nodes to rebalance in, or no disk headroom to shrink onto --
                # see test_30TB_10K_collections_cont_backup.
                if not self.cluster_ops_fixed_topology:
                    self.PrintStep("Step 5: Rebalance in of {} node with Loading of docs".format(service))

                    rebalance_task = self.rebalance(nodes_in=self.rebl_nodes, nodes_out=0,
                                                    services=[service]*self.rebl_nodes)

                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
                    self.end_step_checks()

                    # Take incremental backup and record timestamp for PITR
                    self.traditional_backup_and_record_timestamp_for_continuous_backup()

                    ###################################################################
                    '''
                    Existing:
                    Sequential: 0 - 10M
                    Random: 0 - 10M, 20 - 30M

                    This Step:
                    Create Random: 30 - 40M
                    Delete Random: 20 - 30M
                    Update Random: 0 - 10M
                    Nodes In Cluster = 4 -> 3

                    Final Docs = 30M (Random: 0-10M, 30-40M, Sequential: 0-10M)
                    Nodes In Cluster = 3
                    '''

                    self.PrintStep("Step 6: Rebalance Out of {} node with Loading of docs".format(service))
                    rebalance_task = self.rebalance(nodes_in=0, nodes_out=self.rebl_nodes,
                                                    services=[service]*self.rebl_nodes)

                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
                    self.end_step_checks()

                    # Take incremental backup and record timestamp for PITR
                    self.traditional_backup_and_record_timestamp_for_continuous_backup()

                    ###################################################################
                    '''
                    Existing:
                    Sequential: 0 - 10M
                    Random: 0 - 10M, 30 - 40M

                    This Step:
                    Create Random: 40 - 50M
                    Delete Random: 30 - 40M
                    Update Random: 0 - 10M
                    Nodes In Cluster = 3 -> 4

                    Final Docs = 30M (Random: 0-10M, 40-50M, Sequential: 0-10M)
                    Nodes In Cluster = 4
                    '''

                    self.PrintStep("Step 9: Rebalance In_Out of {} nodes with Loading of docs".format(service))
                    rebalance_task = self.rebalance(nodes_in=self.rebl_nodes+1, nodes_out=self.rebl_nodes,
                                                    services=[service]*(self.rebl_nodes+1))

                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
                    self.end_step_checks()

                    # Take incremental backup and record timestamp for PITR
                    self.traditional_backup_and_record_timestamp_for_continuous_backup()

                    ###################################################################
                    '''
                    Existing:
                    Sequential: 0 - 10M
                    Random: 0 - 10M, 40 - 50M

                    This Step:
                    Create Random: 50 - 60M
                    Delete Random: 40 - 50M
                    Update Random: 0 - 10M
                    Nodes In Cluster = 4 -> 4 (SWAP)

                    Final Docs = 30M (Random: 0-10M, 50-60M, Sequential: 0-10M)
                    Nodes In Cluster = 4
                    '''

                    self.PrintStep("Step 10: Swap Rebalance of {} Nodes with Loading of docs".format(service))

                    rebalance_task = self.rebalance(nodes_in=self.rebl_nodes, nodes_out=self.rebl_nodes,
                                                    services=[service]*(self.rebl_nodes))

                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
                    self.end_step_checks()

                    # Take incremental backup and record timestamp for PITR
                    self.traditional_backup_and_record_timestamp_for_continuous_backup()

                    ###################################################################
                    '''
                    Existing:
                    Sequential: 0 - 10M
                    Random: 0 - 10M, 50 - 60M

                    This Step:
                    Create Random: 60 - 70M
                    Delete Random: 50 - 60M
                    Update Random: 0 - 10M
                    Nodes In Cluster = 4 -> 3

                    Final Docs = 30M (Random: 0-10M, 60-70M, Sequential: 0-10M)
                    Nodes In Cluster = 3
                    '''
                    self.PrintStep("Step 11: Failover %s node and RebalanceOut that node \
                    with loading in parallel" % self.num_replicas)
                    failover_nodes = self.cluster.kv_nodes
                    if service == "fts":
                        failover_nodes = self.cluster.fts_nodes
                    elif service == "cbas":
                        failover_nodes = self.cluster.cbas_nodes
                    elif service == "index":
                        failover_nodes = self.cluster.index_nodes
                    elif service == "query":
                        failover_nodes = self.cluster.query_nodes
                    elif service == "eventing":
                        failover_nodes = self.cluster.eventing_nodes
                    nodes = [node for node in failover_nodes if node.ip != self.cluster.master.ip]
                    self.std_vbucket_dist = self.input.param("std_vbucket_dist", None)
                    std = self.std_vbucket_dist or 1.0

                    if service == "kv":
                        prev_failover_stats = self.bucket_util.get_failovers_logs(
                            nodes, self.cluster.buckets)

                        disk_replica_dataset, disk_active_dataset = self.bucket_util.\
                            get_and_compare_active_replica_data_set_all(
                                self.cluster.kv_nodes, self.cluster.buckets,
                                path=None)

                    self.rest = RestConnection(self.cluster.master)
                    self.chosen = random.sample(nodes, self.num_replicas)

                    # Mark Node for failover
                    self.success_failed_over = True
                    for node in self.chosen:
                        failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                        node.id = failover_node.id
                        failover_type = "graceful" if graceful else "hard"
                        self.log.info(f"Failing over {failover_node.id} "
                                      f"(services: {failover_node.services}) "
                                      f"with {failover_type} failover")
                        success_failed_over = self.rest.fail_over(failover_node.id,
                                                                  graceful=graceful)
                        self.success_failed_over = self.success_failed_over and success_failed_over
                        self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                        self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
                    self.sleep(600, "Waiting for data to go in after failover.")

                    self.nodes = self.rest.node_statuses()
                    self.rest.rebalance(otpNodes=[node.id for node in self.nodes],
                                        ejectedNodes=[node.id for node in self.chosen])
                    self.assertTrue(self.rest.monitorRebalance(progress_count=500000), msg="Rebalance failed")
                    servs_out = []
                    for failed_over in self.chosen:
                        servs_out += [node for node in self.cluster.servers
                                      if node.ip == failed_over.ip]
                        if service == "fts":
                            self.cluster.fts_nodes.remove(failed_over)
                        elif service == "cbas":
                            self.cluster.cbas_nodes.remove(failed_over)
                        elif service == "index":
                            self.cluster.index_nodes.remove(failed_over)
                        elif service == "query":
                            self.cluster.query_nodes.remove(failed_over)
                        elif service == "eventing":
                            self.cluster.eventing_nodes.remove(failed_over)
                        elif service == "kv":
                            self.cluster.kv_nodes.remove(failed_over)
                    self.available_servers += servs_out
                    print("KV nodes in cluster: %s" % [server.ip for server in self.cluster.kv_nodes])
                    print("CBAS nodes in cluster: %s" % [server.ip for server in self.cluster.cbas_nodes])
                    print("INDEX nodes in cluster: %s" % [server.ip for server in self.cluster.index_nodes])
                    print("FTS nodes in cluster: %s" % [server.ip for server in self.cluster.fts_nodes])
                    print("QUERY nodes in cluster: %s" % [server.ip for server in self.cluster.query_nodes])
                    print("EVENTING nodes in cluster: %s" % [server.ip for server in self.cluster.eventing_nodes])
                    print("AVAILABLE nodes for cluster: %s" % [server.ip for server in self.available_servers])
                    self.end_step_checks()
                    if service == "kv":
                        self.bucket_util.compare_failovers_logs(
                            self.cluster,
                            prev_failover_stats,
                            nodes,
                            self.cluster.buckets)

                        self.bucket_util.data_analysis_active_replica_all(
                            disk_active_dataset, disk_replica_dataset,
                            self.cluster.servers[:self.nodes_in + self.nodes_init],
                            self.cluster.buckets, path=None)
                        nodes = self.cluster_util.get_nodes_in_cluster(self.cluster)
                        self.bucket_util.vb_distribution_analysis(
                            self.cluster,
                            servers=self.cluster.kv_nodes,
                            buckets=self.cluster.buckets,
                            num_replicas=self.num_replicas,
                            std=std)

                    # Take incremental backup and record timestamp for PITR
                    self.traditional_backup_and_record_timestamp_for_continuous_backup()

                    ###################################################################
                    extra_node_gone = self.num_replicas - 1
                    if extra_node_gone > 0:

                        self.PrintStep("Step 12: Rebalance in of KV Node with Loading of docs")

                        rebalance_task = self.rebalance(nodes_in=extra_node_gone,
                                                        nodes_out=0,
                                                        services=self.rebl_services*extra_node_gone)

                        self.task.jython_task_manager.get_task_result(rebalance_task)
                        self.assertTrue(rebalance_task.result, "Rebalance Failed")
                        self.end_step_checks()

                        # Take an incremental backup and record timestamp for PITR
                        self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 60 - 70M

                This Step:
                Create Random: 70 - 80M
                Delete Random: 60 - 70M
                Update Random: 0 - 10M
                Nodes In Cluster = 3 -> 3

                Final Docs = 30M (Random: 0-10M, 70-80M, Sequential: 0-10M)
                Nodes In Cluster = 3
                '''
                self.PrintStep("Step 13: Failover a node and FullRecovery\
                 that node")
                failover_nodes = self.cluster.kv_nodes
                if service == "fts":
                    failover_nodes = self.cluster.fts_nodes
                elif service == "cbas":
                    failover_nodes = self.cluster.cbas_nodes
                elif service == "index":
                    failover_nodes = self.cluster.index_nodes
                elif service == "query":
                    failover_nodes = self.cluster.query_nodes
                elif service == "eventing":
                    failover_nodes = self.cluster.eventing_nodes
                nodes = [node for node in failover_nodes if node.ip != self.cluster.master.ip]
                self.std_vbucket_dist = self.input.param("std_vbucket_dist", None)
                std = self.std_vbucket_dist or 1.0
                if service == "kv":
                    prev_failover_stats = self.bucket_util.get_failovers_logs(
                        nodes, self.cluster.buckets)

                    disk_replica_dataset, disk_active_dataset = self.bucket_util.\
                        get_and_compare_active_replica_data_set_all(
                            self.cluster.kv_nodes,
                            self.cluster.buckets,
                            path=None)

                self.rest = RestConnection(self.cluster.master)
                self.chosen = random.sample(nodes, self.num_replicas)

                # Mark Node for failover
                self.success_failed_over = True
                for node in self.chosen:
                    failover_node = self.cluster_util.find_node_info(
                        self.cluster.master, node)
                    node.id = failover_node.id
                    failover_type = "graceful" if graceful else "hard"
                    self.log.info(f"Failing over {failover_node.id} "
                                  f"(services: {failover_node.services}) "
                                  f"with {failover_type} failover")
                    success_failed_over = self.rest.fail_over(
                        failover_node.id, graceful=graceful)
                    self.success_failed_over = self.success_failed_over and success_failed_over
                    self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                    self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
                self.sleep(600, "Waiting for data to go in after failover.")
                self.rest.monitorRebalance(progress_count=50000)

                # Mark Node for full recovery
                if self.success_failed_over:
                    for node in self.chosen:
                        self.rest.set_recovery_type(otpNode=node.id,
                                                    recoveryType="full")
                self.sleep(60, "Waiting for full recovery to finish and settle down cluster.")
                rebalance_task = self.task.async_rebalance(
                    self.cluster, [], [],
                    retry_get_process_num=self.retry_get_process_num,
                    validate_bucket_ranking=False)

                self.task.jython_task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.end_step_checks()
                if service == "kv":
                    self.bucket_util.compare_failovers_logs(
                        self.cluster,
                        prev_failover_stats,
                        nodes,
                        self.cluster.buckets)

                    self.bucket_util.data_analysis_active_replica_all(
                        disk_active_dataset, disk_replica_dataset,
                        self.cluster.kv_nodes,
                        self.cluster.buckets, path=None)
                    self.bucket_util.vb_distribution_analysis(
                        self.cluster,
                        servers=self.cluster.kv_nodes,
                        buckets=self.cluster.buckets,
                        num_replicas=self.num_replicas,
                        std=std)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 70 - 80M

                This Step:
                Create Random: 80 - 90M
                Delete Random: 70 - 80M
                Update Random: 0 - 10M
                Nodes In Cluster = 3 -> 3

                Final Docs = 30M (Random: 0-10M, 80-90M, Sequential: 0-10M)
                Nodes In Cluster = 3
                '''
                self.PrintStep("Step 12: Failover a node and DeltaRecovery that \
                node with loading in parallel")
                failover_nodes = self.cluster.kv_nodes
                if service == "fts":
                    failover_nodes = self.cluster.fts_nodes
                elif service == "cbas":
                    failover_nodes = self.cluster.cbas_nodes
                elif service == "index":
                    failover_nodes = self.cluster.index_nodes
                elif service == "query":
                    failover_nodes = self.cluster.query_nodes
                elif service == "eventing":
                    failover_nodes = self.cluster.eventing_nodes
                nodes = [node for node in failover_nodes if node.ip != self.cluster.master.ip]
                self.std_vbucket_dist = self.input.param("std_vbucket_dist", None)
                std = self.std_vbucket_dist or 1.0

                if service == "kv":
                    prev_failover_stats = self.bucket_util.get_failovers_logs(
                        nodes, self.cluster.buckets)

                    disk_replica_dataset, disk_active_dataset = self.bucket_util.\
                        get_and_compare_active_replica_data_set_all(
                            self.cluster.kv_nodes,
                            self.cluster.buckets,
                            path=None)

                self.rest = RestConnection(self.cluster.master)
                self.nodes = self.cluster_util.get_nodes(self.cluster.master)
                self.chosen = random.sample(nodes, self.num_replicas)

                # Mark Node for failover
                self.success_failed_over = True
                for node in self.chosen:
                    failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                    node.id = failover_node.id
                    failover_type = "graceful" if graceful else "hard"
                    self.log.info(f"Failing over {failover_node.id} "
                                  f"(services: {failover_node.services}) "
                                  f"with {failover_type} failover")
                    success_failed_over = self.rest.fail_over(failover_node.id,
                                                                   graceful=graceful)
                    self.success_failed_over = self.success_failed_over and success_failed_over
                    self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                    self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
                self.sleep(600, "Waiting for data to go in after failover.")
                self.rest.monitorRebalance(progress_count=50000)

                # Mark Node for delta recovery
                if self.success_failed_over:
                    for node in self.chosen:
                        self.rest.set_recovery_type(otpNode=node.id,
                                                    recoveryType="delta")

                self.sleep(60, "Waiting for delta recovery to finish and settle down cluster.")
                rebalance_task = self.task.async_rebalance(
                    self.cluster, [], [],
                    retry_get_process_num=self.retry_get_process_num,
                    validate_bucket_ranking=False)
                self.task.jython_task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.end_step_checks()

                if service == "kv":
                    self.bucket_util.compare_failovers_logs(
                        self.cluster,
                        prev_failover_stats,
                        nodes,
                        self.cluster.buckets)

                    self.bucket_util.data_analysis_active_replica_all(
                        disk_active_dataset, disk_replica_dataset,
                        self.cluster.kv_nodes,
                        self.cluster.buckets, path=None)
                    self.bucket_util.vb_distribution_analysis(
                        self.cluster,
                        servers=self.cluster.kv_nodes,
                        buckets=self.cluster.buckets,
                        num_replicas=self.num_replicas,
                        std=std)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                # Changing the replica count rebalances a node in, so a fixed
                # topology skips this pair of steps as well.
                if not self.cluster_ops_fixed_topology:
                    ###################################################################
                    '''
                    Existing:
                    Sequential: 0 - 10M
                    Random: 0 - 10M, 80 - 90M

                    This Step:
                    Create Random: 90 - 100M
                    Delete Random: 80 - 90M
                    Update Random: 0 - 10M
                    Replica 1 - > 2

                    Final Docs = 30M (Random: 0-10M, 90-100M, Sequential: 0-10M)
                    Nodes In Cluster = 3
                    '''

                    new_replicas = self.num_replicas + 1
                    self.PrintStep(f"Step 13: Updating the bucket replica to {new_replicas}")

                    bucket_helper = BucketHelper(self.cluster.master)
                    for i in range(len(self.cluster.buckets)):
                        bucket_helper.change_bucket_props(
                            self.cluster.buckets[i], replicaNumber=new_replicas)

                    # Active + new_replicas copies need new_replicas + 1 kv
                    # nodes; add kv nodes only for the shortfall.
                    kv_needed = new_replicas + 1
                    kv_nodes_in = max(0, kv_needed - len(self.cluster.kv_nodes))
                    self.log.info(f"KV nodes: {len(self.cluster.kv_nodes)}, "
                                  f"needed for {new_replicas} replicas: "
                                  f"{kv_needed}, adding: {kv_nodes_in}")
                    rebalance_task = self.rebalance(nodes_in=kv_nodes_in, nodes_out=0,
                                                    services=["kv"] * kv_nodes_in)

                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
                    self.end_step_checks()

                    # Take incremental backup and record timestamp for PITR
                    self.traditional_backup_and_record_timestamp_for_continuous_backup()

                    ####################################################################
                    '''
                    Existing:
                    Sequential: 0 - 10M
                    Random: 0 - 10M, 90 - 100M

                    This Step:
                    Create Random: 100 - 110M
                    Delete Random: 90 - 100M
                    Update Random: 0 - 10M
                    Replica 2 - > 1

                    Final Docs = 30M (Random: 0-10M, 100-110M, Sequential: 0-10M)
                    Nodes In Cluster = 3
                    '''

                    self.PrintStep("Step 14: Updating the bucket replica to %s" %
                                   self.num_replicas)
                    bucket_helper = BucketHelper(self.cluster.master)
                    for i in range(len(self.cluster.buckets)):
                        bucket_helper.change_bucket_props(
                            self.cluster.buckets[i], replicaNumber=self.num_replicas)
                    rebalance_task = self.rebalance([], [])

                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
                    self.end_step_checks()

                    # Record "end" (latest data) as a timestamp for PITR
                    self.traditional_backup_and_record_timestamp_for_continuous_backup(order=["record_everything"])

                ###################################################################
                # Skipped when the caller owns the restore step --
                # test_30TB_10K_collections_cont_backup runs its own restore
                # once ClusterOpsVolume() returns, and restoring in both
                # places would flush the dataset twice per iteration.
                if self.restore_in_cluster_ops:
                    self.PrintStep("Step 15.{}: Restore from backup".format(
                        self.loop))
                    # Both workloads are parked for the duration: the item
                    # count captured before the flush has to be stable, and
                    # queries against a flushed bucket are noise. They resume
                    # from the same point once the restore is verified.
                    self.restore_with_workloads_paused()
                    # No next iteration to take a new base backup for
                    # after the last one
                    if self.loop + 1 < self.iterations:
                        self._restart_backup_chain_after_restore()

            #######################################################################
                self.loop += 1
                if self.loop < self.iterations:
                    self.sleep(600)
                    if len(self.cluster.kv_nodes) > self.nodes_init:
                        rebalance_task = self.rebalance(nodes_in=[], nodes_out=int(len(self.cluster.kv_nodes) - self.nodes_init),
                                                        services=["kv"])
                        self.task.jython_task_manager.get_task_result(rebalance_task)
                        self.assertTrue(rebalance_task.result, "Rebalance Failed")
                else:
                    self.log.info("Volume Test Run Complete")
                self.__init_doc_params()

        self.mutations = False
        if self.mutation_th is not None:
            self.mutation_th.join()
        if not self.workload_template \
                and self.val_type not in ("siftBigANN", "MSMARCOEmbeddingProduct",
                                          "MSMARCOSiftEmbeddingProduct") \
                and self.track_failures:
            tasks = list()
            self.doc_loading_tm.getAllTaskResult()
            for task in tasks:
                self.assertTrue(task.result, "Validation Failed for: %s" % task.taskName)
        # test_30TB_10K_collections_cont_backup runs this as a step and checks
        # at its own end
        if self._testMethodName == "ClusterOpsVolume":
            self.fail_on_backup_restore_failures()

    def SystemTestIndexer(self):
        self.loop = 1
        self.log_query_failures = False
        self.suppress_error_table = True
        self.track_failures = False
        self.initial_setup()

        self.PrintStep("Crash indexer with Loading of docs")
        self.crash_indexer(num_kills=2, graceful=False)

        # Taking incremental backups and recording timestamps for PITR
        self.traditional_backup_and_record_timestamp_for_continuous_backup()

        self.loop = 0
        while self.loop < self.iterations:
            ###################################################################
            '''
            Existing:
            Sequential: 0 - 10M
            Random: 0 - 20M

            This Step:
            Create Random: 20 - 30M
            Delete Random: 10 - 20M
            Update Random: 0 - 10M
            Nodes In Cluster = 3 -> 4

            Final Docs = 30M (Random: 0-10M, 20-30M, Sequential: 0-10M)
            Nodes In Cluster = 4
            '''
            self.rebl_services = self.input.param("rebl_services", "index").split("-")
            self.rebl_nodes = self.input.param("rebl_nodes", 1)
            # self.sleep(300)
            for service in self.rebl_services:
                # ns_server allows graceful failover only for kv nodes.
                graceful = service == "kv"

                self.PrintStep("Step 5: Rebalance in of {} node with Loading of docs".format(service))

                rebalance_task = self.rebalance(nodes_in=self.rebl_nodes, nodes_out=0,
                                                services=[service]*self.rebl_nodes)

                if self.stop_rebalance:
                    rebalance_task = self.pause_rebalance()
                else:
                    rebalance_task = self.abort_rebalance(rebalance_task, "kill_indexer", self.cluster.index_nodes)

                if rebalance_task is not None:
                    self.task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")
                self.print_stats(self.cluster)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 20 - 30M

                This Step:
                Create Random: 30 - 40M
                Delete Random: 20 - 30M
                Update Random: 0 - 10M
                Nodes In Cluster = 4 -> 3

                Final Docs = 30M (Random: 0-10M, 30-40M, Sequential: 0-10M)
                Nodes In Cluster = 3
                '''
                self.PrintStep("Crash indexer with Loading of docs")
                self.crash_indexer(num_kills=2, graceful=False)

                self.PrintStep("Step 6: Rebalance Out of {} node with Loading of docs".format(service))
                rebalance_task = self.rebalance(nodes_in=0, nodes_out=self.rebl_nodes,
                                                services=[service]*self.rebl_nodes)
                if self.stop_rebalance:
                    rebalance_task = self.pause_rebalance()
                else:
                    rebalance_task = self.abort_rebalance(rebalance_task, "kill_indexer", self.cluster.index_nodes)
                if rebalance_task is not None:
                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")

                self.PrintStep("Crash indexer with Loading of docs")
                self.crash_indexer(num_kills=2, graceful=False)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 30 - 40M

                This Step:
                Create Random: 40 - 50M
                Delete Random: 30 - 40M
                Update Random: 0 - 10M
                Nodes In Cluster = 3 -> 4

                Final Docs = 30M (Random: 0-10M, 40-50M, Sequential: 0-10M)
                Nodes In Cluster = 4
                '''

                self.PrintStep("Step 9: Rebalance In_Out of {} nodes with Loading of docs".format(service))
                rebalance_task = self.rebalance(nodes_in=self.rebl_nodes+1, nodes_out=self.rebl_nodes,
                                                services=[service]*(self.rebl_nodes+1))
                if self.stop_rebalance:
                    rebalance_task = self.pause_rebalance()
                else:
                    rebalance_task = self.abort_rebalance(rebalance_task, "kill_indexer", self.cluster.index_nodes)
                if rebalance_task is not None:
                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")

                self.PrintStep("Crash indexer with Loading of docs")
                self.crash_indexer(num_kills=2, graceful=False)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 40 - 50M

                This Step:
                Create Random: 50 - 60M
                Delete Random: 40 - 50M
                Update Random: 0 - 10M
                Nodes In Cluster = 4 -> 4 (SWAP)

                Final Docs = 30M (Random: 0-10M, 50-60M, Sequential: 0-10M)
                Nodes In Cluster = 4
                '''

                self.PrintStep("Step 10: Swap Rebalance of {} Nodes with Loading of docs".format(service))

                rebalance_task = self.rebalance(nodes_in=self.rebl_nodes, nodes_out=self.rebl_nodes,
                                                services=[service]*(self.rebl_nodes))
                if self.stop_rebalance:
                    rebalance_task = self.pause_rebalance()
                else:
                    rebalance_task = self.abort_rebalance(rebalance_task, "kill_indexer", self.cluster.index_nodes)
                if rebalance_task is not None:
                    self.task.jython_task_manager.get_task_result(rebalance_task)
                    self.assertTrue(rebalance_task.result, "Rebalance Failed")

                self.PrintStep("Crash indexer with Loading of docs")
                self.crash_indexer(num_kills=2, graceful=False)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 50 - 60M

                This Step:
                Create Random: 60 - 70M
                Delete Random: 50 - 60M
                Update Random: 0 - 10M
                Nodes In Cluster = 4 -> 3

                Final Docs = 30M (Random: 0-10M, 60-70M, Sequential: 0-10M)
                Nodes In Cluster = 3
                '''
                self.PrintStep("Step 11: Failover %s node and RebalanceOut that node \
                with loading in parallel" % self.num_replicas)
                failover_nodes = self.cluster.kv_nodes
                if service == "fts":
                    failover_nodes = self.cluster.fts_nodes
                elif service == "cbas":
                    failover_nodes = self.cluster.cbas_nodes
                elif service == "index":
                    failover_nodes = self.cluster.index_nodes
                elif service == "query":
                    failover_nodes = self.cluster.query_nodes
                elif service == "eventing":
                    failover_nodes = self.cluster.eventing_nodes
                nodes = [node for node in failover_nodes if node.ip != self.cluster.master.ip]
                self.rest = RestConnection(self.cluster.master)
                self.chosen = random.sample(nodes, self.num_replicas)

                # Mark Node for failover
                self.success_failed_over = True
                for node in self.chosen:
                    failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                    node.id = failover_node.id
                    failover_type = "graceful" if graceful else "hard"
                    self.log.info(f"Failing over {failover_node.id} "
                                  f"(services: {failover_node.services}) "
                                  f"with {failover_type} failover")
                    success_failed_over = self.rest.fail_over(failover_node.id,
                                                                   graceful=graceful)
                    self.success_failed_over = self.success_failed_over and success_failed_over
                    self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                    self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
                self.sleep(600, "Waiting for data to go in after failover.")

                self.nodes = self.rest.node_statuses()
                self.rest.rebalance(otpNodes=[node.id for node in self.nodes],
                                    ejectedNodes=[node.id for node in self.chosen])
                self.assertTrue(self.rest.monitorRebalance(progress_count=500000), msg="Rebalance failed")
                servs_out = []
                for failed_over in self.chosen:
                    servs_out += [node for node in self.cluster.servers
                                  if node.ip == failed_over.ip]
                    # failover_nodes is the service's cluster node list
                    failover_nodes.remove(failed_over)
                self.available_servers += servs_out
                print("KV nodes in cluster: %s" % [server.ip for server in self.cluster.kv_nodes])
                print("CBAS nodes in cluster: %s" % [server.ip for server in self.cluster.cbas_nodes])
                print("INDEX nodes in cluster: %s" % [server.ip for server in self.cluster.index_nodes])
                print("FTS nodes in cluster: %s" % [server.ip for server in self.cluster.fts_nodes])
                print("QUERY nodes in cluster: %s" % [server.ip for server in self.cluster.query_nodes])
                print("EVENTING nodes in cluster: %s" % [server.ip for server in self.cluster.eventing_nodes])
                print("AVAILABLE nodes for cluster: %s" % [server.ip for server in self.available_servers])
                self.PrintStep("Crash indexer with Loading of docs")

                self.crash_indexer(num_kills=2, graceful=False)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 60 - 70M

                This Step:
                Create Random: 70 - 80M
                Delete Random: 60 - 70M
                Update Random: 0 - 10M
                Nodes In Cluster = 3 -> 3

                Final Docs = 30M (Random: 0-10M, 70-80M, Sequential: 0-10M)
                Nodes In Cluster = 3
                '''
                self.PrintStep("Step 13: Failover a node and FullRecovery\
                 that node")
                failover_nodes = self.cluster.kv_nodes
                if service == "fts":
                    failover_nodes = self.cluster.fts_nodes
                elif service == "cbas":
                    failover_nodes = self.cluster.cbas_nodes
                elif service == "index":
                    failover_nodes = self.cluster.index_nodes
                elif service == "query":
                    failover_nodes = self.cluster.query_nodes
                elif service == "eventing":
                    failover_nodes = self.cluster.eventing_nodes
                nodes = [node for node in failover_nodes if node.ip != self.cluster.master.ip]
                self.rest = RestConnection(self.cluster.master)
                self.chosen = random.sample(nodes, self.num_replicas)

                # Mark Node for failover
                self.success_failed_over = True
                for node in self.chosen:
                    failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                    node.id = failover_node.id
                    failover_type = "graceful" if graceful else "hard"
                    self.log.info(f"Failing over {failover_node.id} "
                                  f"(services: {failover_node.services}) "
                                  f"with {failover_type} failover")
                    success_failed_over = self.rest.fail_over(failover_node.id,
                                                                   graceful=graceful)
                    self.success_failed_over = self.success_failed_over and success_failed_over
                    self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                    self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
                self.sleep(600, "Waiting for data to go in after failover.")
                self.rest.monitorRebalance(progress_count=50000)

                # Mark Node for full recovery
                if self.success_failed_over:
                    for node in self.chosen:
                        self.rest.set_recovery_type(otpNode=node.id,
                                                    recoveryType="full")
                self.sleep(60, "Waiting for full recovery to finish and settle down cluster.")
                rebalance_task = self.task.async_rebalance(
                    self.cluster, [], [],
                    retry_get_process_num=self.retry_get_process_num,
                    validate_bucket_ranking=False)

                self.task.jython_task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")

                self.PrintStep("Crash indexer with Loading of docs")
                self.crash_indexer(num_kills=2, graceful=False)

                # Take incremental backup and record timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup()

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 70 - 80M

                This Step:
                Create Random: 80 - 90M
                Delete Random: 70 - 80M
                Update Random: 0 - 10M
                Nodes In Cluster = 3 -> 3

                Final Docs = 30M (Random: 0-10M, 80-90M, Sequential: 0-10M)
                Nodes In Cluster = 3
                '''
                self.PrintStep("Step 12: Failover a node and DeltaRecovery that \
                node with loading in parallel")
                failover_nodes = self.cluster.kv_nodes
                if service == "fts":
                    failover_nodes = self.cluster.fts_nodes
                elif service == "cbas":
                    failover_nodes = self.cluster.cbas_nodes
                elif service == "index":
                    failover_nodes = self.cluster.index_nodes
                elif service == "query":
                    failover_nodes = self.cluster.query_nodes
                elif service == "eventing":
                    failover_nodes = self.cluster.eventing_nodes
                nodes = [node for node in failover_nodes if node.ip != self.cluster.master.ip]
                self.rest = RestConnection(self.cluster.master)
                self.chosen = random.sample(nodes, self.num_replicas)

                # Mark Node for failover
                self.success_failed_over = True
                for node in self.chosen:
                    failover_node = self.cluster_util.find_node_info(self.cluster.master, node)
                    node.id = failover_node.id
                    failover_type = "graceful" if graceful else "hard"
                    self.log.info(f"Failing over {failover_node.id} "
                                  f"(services: {failover_node.services}) "
                                  f"with {failover_type} failover")
                    success_failed_over = self.rest.fail_over(failover_node.id,
                                                                   graceful=graceful)
                    self.success_failed_over = self.success_failed_over and success_failed_over
                    self.sleep(60, "Waiting for failover to finish and settle down cluster.")
                    self.assertTrue(self.rest.monitorRebalance(progress_count=50000), msg="Failover -> Rebalance failed")
                self.sleep(600, "Waiting for data to go in after failover.")
                self.rest.monitorRebalance(progress_count=50000)

                # Mark Node for delta recovery
                if self.success_failed_over:
                    for node in self.chosen:
                        self.rest.set_recovery_type(otpNode=node.id,
                                                    recoveryType="delta")

                self.sleep(60, "Waiting for delta recovery to finish and settle down cluster.")
                rebalance_task = self.task.async_rebalance(
                    self.cluster, [], [],
                    retry_get_process_num=self.retry_get_process_num,
                    validate_bucket_ranking=False)
                self.task.jython_task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance Failed")

                self.PrintStep("Crash indexer with Loading of docs")
                self.crash_indexer(num_kills=2, graceful=False)

                # Record "end" (latest data) as a timestamp for PITR
                self.traditional_backup_and_record_timestamp_for_continuous_backup(order=["record_everything"])

                ###################################################################
                '''
                Existing:
                Sequential: 0 - 10M
                Random: 0 - 10M, 80 - 90M

                This Step:
                Create Random: 90 - 100M
                Delete Random: 80 - 90M
                Update Random: 0 - 10M
                Replica 1 - > 2

                Final Docs = 30M (Random: 0-10M, 90-100M, Sequential: 0-10M)
                Nodes In Cluster = 3
                '''

                ###################################################################
                self.PrintStep("Step 14.{}: Restore from backup".format(
                    self.loop))
                # Both workloads are parked for the duration: the item count
                # captured before the flush has to be stable, and queries
                # against a flushed bucket are noise. They resume from the
                # same point once the restore is verified.
                self.restore_with_workloads_paused()
                # No next iteration to take a new base backup for after the
                # last one
                if self.loop + 1 < self.iterations:
                    self._restart_backup_chain_after_restore()

                self.loop += 1
        self.mutations = False
        if self.mutation_th is not None:
            self.mutation_th.join()

        self.log.info("Volume Test Run Complete")
        self.fail_on_backup_restore_failures()

    def normal_mutations(self):
        self.create_perc = 25
        self.update_perc = 25
        self.delete_perc = 25
        self.expiry_perc = 25
        self.read_perc = 25
        self.mutation_perc = self.input.param("mutation_perc", 100)
        self.doc_ops = self.input.param("doc_ops", "")
        pattern = None
        self.loader_tasks = list()
        if self.doc_ops:
            self.doc_ops = self.doc_ops.split(":")
            perc = 100/len(self.doc_ops)
            self.expiry_perc = perc if "expiry" in self.doc_ops else 0
            self.create_perc = perc if "create" in self.doc_ops else 0
            self.update_perc = perc if "update" in self.doc_ops else 0
            self.delete_perc = perc if "delete" in self.doc_ops else 0
            self.read_perc = perc if "read" in self.doc_ops else 0
            pattern = {
                "create": self.create_perc,
                "read": self.read_perc,
                "update":self.update_perc,
                "delete": self.delete_perc,
                "expiry": self.expiry_perc
                }
        while self.mutations:
            # Park before touching any range bookkeeping, so a pause leaves
            # the doc indexes consistent and the next wave resumes from
            # exactly where this loop left off.
            self.wait_if_workload_paused()
            if not self.mutations:
                break
            self.mutate += 1
            for bucket in self.cluster.buckets:
                bucket.loadDefn["pattern"] = pattern or bucket.loadDefn.get("pattern")
                bucket.loadDefn["load_type"] = self.doc_ops if self.doc_ops else bucket.loadDefn.get("doc_op_percentages").keys()
                JavaDocLoaderUtils.generate_docs(bucket=bucket)
                bucket.original_ops = bucket.loadDefn["ops"]
                bucket.loadDefn["ops"] = self.input.param("rebl_ops_rate", 5000)
            self.loader_tasks = JavaDocLoaderUtils.perform_load(cluster=self.cluster,
                                                                buckets=self.cluster.buckets,
                                                                wait_for_load=False,
                                                                suppress_error_table=self.suppress_error_table,
                                                                track_failures=self.track_failures)
            for task in self.loader_tasks:
                self.task_manager.get_task_result(task)
                self.loader_tasks.remove(task)
            self.check_index_pending_mutations(self.cluster)

    def vector_file_mutations(self):
        """
        Mutation loop for the file-driven vector datasets (siftBigANN and the
        MSMARCO variants). These don't go through generate_docs - the docs are
        sourced from the vector files on the loader side - so the only thing
        that varies per dataset is the load helper (and hence the DocLoader
        endpoint) used to replay them.
        """
        if self.workload_template:
            # Picks the loader per bucket, at the template's rates
            return self.template_vector_mutations()
        if self.val_type == "siftBigANN":
            load_vector_data = JavaDocLoaderUtils.load_sift_data
        else:
            load_vector_data = JavaDocLoaderUtils.load_msmarco_data

        self.loader_tasks = list()
        for bucket in self.cluster.buckets:
            bucket.loadDefn["ops"] = self.input.param("rebl_ops_rate", 10000)
            self.gtm = False

        while self.mutations:
            self.wait_if_workload_paused()
            if not self.mutations:
                break
            self.mutate += 1
            self.loader_tasks = load_vector_data(
                cluster=self.cluster,
                buckets=self.cluster.buckets,
                validate_data=False,
                wait_for_stats=False,
                wait_for_load=False,
                mutate=self.mutate,
                suppress_error_table=self.suppress_error_table,
                track_failures=self.track_failures)
            for task in self.loader_tasks:
                self.task_manager.get_task_result(task)
                self.loader_tasks.remove(task)
            self.check_index_pending_mutations(self.cluster)

    def end_step_checks(self, msg=None):
        if msg:
            self.log.info("Checking for crashes/panics after {}".format(msg))
        self.print_stats(self.cluster)
        result = self.check_coredump_exist(self.cluster.nodes_in_cluster)
        self.assertFalse(
            result,
            "CRASH | CRITICAL | WARN messages found in cb_logs")

    @staticmethod
    def _get_bucket_disk_size(bucket_api, bucket):
        """
        Average couch_docs_disk_size -- summed over all nodes, so replicas
        included -- across the last 20 stat samples, or 0 when the stats call
        fails.
        """
        status, stats = bucket_api.get_bucket_stats(bucket.name)
        if not status:
            return 0
        samples = stats["op"]["samples"]["couch_docs_disk_size"][-20:]
        return sum(samples) // len(samples)

    def _items_per_new_collection(self, bucket_api, bucket, target_bytes,
                                  start_disk, start_items, collections_left):
        """
        Docs to load into each of the next `collections_left` new collections
        so the bucket reaches `target_bytes` once they are all loaded, using
        the on-disk bytes per doc measured since `start_disk`/`start_items`.
        Never below num_items, so every collection still gets docs.
        """
        disk = self._get_bucket_disk_size(bucket_api, bucket)
        items = self.bucket_util.get_buckets_item_count(self.cluster,
                                                        bucket.name)
        if not isinstance(items, int) or items <= start_items \
                or disk <= start_disk:
            return self.num_items
        bytes_per_doc = (disk - start_disk) / (items - start_items)
        per_collection = int((target_bytes - disk)
                             / bytes_per_doc / collections_left)
        self.log.info(f"Disk {disk / 1024 ** 4:.2f} TiB of "
                      f"{target_bytes / 1024 ** 4:.2f} TiB, "
                      f"{bytes_per_doc:.0f} bytes/doc on disk -> "
                      f"{per_collection} docs per collection for the next "
                      f"{collections_left} collections")
        return max(per_collection, self.num_items)

    def test_30TB_10K_collections_cont_backup(self):
        # ClusterOpsVolume() needs rebl_nodes+1 spare servers, for Step 9's
        # rebalance in. A cluster without them -- e.g. 3 KV + 1 backup node
        # sized for one big dataset -- runs only its fixed-topology steps.
        # Settled up front, since ClusterOpsVolume() only starts once the
        # multi-day load below is done.
        spares_needed = self.input.param("rebl_nodes", 1) + 1
        spares = len(self.available_servers)
        if self.cluster_ops_fixed_topology is None:
            self.cluster_ops_fixed_topology = spares < spares_needed
            self.log.info(f"cluster_ops_fixed_topology="
                          f"{self.cluster_ops_fixed_topology}: {spares} spare "
                          f"servers, {spares_needed} needed for the rebalance "
                          f"steps")
        elif not self.cluster_ops_fixed_topology and spares < spares_needed:
            self.fail(f"cluster_ops_fixed_topology=False needs "
                      f"{spares_needed} spare servers for ClusterOpsVolume's "
                      f"rebalance steps, found {spares}. Add servers to the "
                      f"ini or drop the param.")

        self.initial_setup()

        self.target_disk_util = self.input.param("target_disk_usage", "50G")
        max_collections = self.input.param("max_collections",
                                           CbServer.max_collections)

        _val = int(self.target_disk_util[:-1])
        _suffix = self.target_disk_util[-1].upper()
        target_disk_util_bytes = _val * (1024 ** 4 if _suffix == "T" else 1024 ** 3)
        bucket = self.cluster.buckets[0]

        SiriusCouchbaseLoader.create_clients_in_pool(
            self.cluster.master, self.cluster.master.rest_username,
            self.cluster.master.rest_password,
            bucket.name, req_clients=10)

        self.log.info(f"Creating {max_collections} collections + required data load")
        actual_col_count = sum(
            len(self.bucket_util.get_active_collections(
                bucket, s, only_names=True))
            for s in self.bucket_util.get_active_scopes(
                bucket, only_names=True))

        loader_spec_template = \
            self.bucket_util.get_crud_template_from_package("initial_load")
        loader_spec_template["doc_crud"][
            MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] \
            = self.num_items
        loader_spec_template["doc_crud"][
            MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 0
        max_collections += 2
        cols_to_create = min((max_collections - actual_col_count), 500)

        # collections_phase_disk_perc=<P> sizes the docs loaded into each
        # batch of new collections so this phase alone takes the bucket to P%
        # of target_disk_usage. Bulk loading here is several times faster
        # than the fill loop below, which is then left only the remainder.
        # The first batch loads num_items per collection to measure the
        # on-disk bytes per doc; each later batch re-derives it from all that
        # has been loaded so far.
        phase_disk_perc = self.input.param("collections_phase_disk_perc",
                                           None)
        bucket_api = BucketRestApi(self.cluster.master)
        phase_start_disk = self._get_bucket_disk_size(bucket_api, bucket)
        phase_start_items = self.bucket_util.get_buckets_item_count(
            self.cluster, bucket.name)
        items_per_collection = self.num_items

        self.PrintStep("10K collections creation + data_load")
        while cols_to_create > 0:
            self.log.info(f"Current collections in "
                          f"bucket::{bucket.name} = {actual_col_count}")
            # Collection creation + Doc loading
            loader_spec = deepcopy(loader_spec_template)
            loader_spec[MetaCrudParams.COLLECTIONS_TO_ADD_PER_BUCKET] \
                = cols_to_create
            loader_spec["doc_crud"][
                MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] \
                = items_per_collection

            CollectionBase.over_ride_doc_loading_template_params(
                self, loader_spec)
            doc_loading_task = \
                self.bucket_util.run_scenario_from_spec(
                    self.task,
                    self.cluster,
                    self.cluster.buckets,
                    loader_spec,
                    mutation_num=0,
                    batch_size=500,
                    process_concurrency=2,
                    load_using="sirius_java_sdk",
                    use_bulk_APIs=True)
            if doc_loading_task.result is False:
                self.fail("Initial doc_loading failed")

            # Collections + num_item validation. A sized batch can be ~10x the
            # docs of a num_items one, so allow for a longer persistence drain
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets, timeout=3600)
            self.bucket_util.print_bucket_stats(self.cluster)
            self.bucket_util.validate_docs_per_collections_all_buckets(
                self.cluster, timeout=120)

            # Used for next iteration
            actual_col_count = sum(
                len(self.bucket_util.get_active_collections(
                    bucket, s, only_names=True))
                for s in self.bucket_util.get_active_scopes(
                    bucket, only_names=True))
            cols_to_create = min((max_collections - actual_col_count), 500)
            if phase_disk_perc and cols_to_create > 0:
                items_per_collection = self._items_per_new_collection(
                    bucket_api, bucket,
                    target_disk_util_bytes * phase_disk_perc / 100,
                    phase_start_disk, phase_start_items,
                    max_collections - actual_col_count)

        self.PrintStep(f"Load data until the disk_utilization is {self.target_disk_util}")
        current_disk = self._get_bucket_disk_size(bucket_api, bucket)

        mutation_num = 0
        while current_disk < target_disk_util_bytes:
            mutation_num += 1
            self.log.info(f"Loading docs with mutation_num: {mutation_num}")
            loader_spec = deepcopy(loader_spec_template)
            loader_spec[MetaCrudParams.COLLECTIONS_CONSIDERED_FOR_CRUD] = 200
            loader_spec["doc_crud"][
                MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] \
                = 20
            loader_spec["doc_crud"][
                MetaCrudParams.DocCrud.UPDATE_PERCENTAGE_PER_COLLECTION] \
                = 5

            CollectionBase.over_ride_doc_loading_template_params(
                self, loader_spec)
            doc_loading_task = \
                self.bucket_util.run_scenario_from_spec(
                    self.task,
                    self.cluster,
                    self.cluster.buckets,
                    loader_spec,
                    mutation_num=mutation_num,
                    batch_size=500,
                    ops_rate=20000,
                    process_concurrency=2,
                    load_using="sirius_java_sdk")
            if doc_loading_task.result is False:
                self.fail("Doc_loading failed")

            # Fetch values for next itr comparision
            current_disk = self._get_bucket_disk_size(bucket_api, bucket)

        # Driver for loop in this function
        iterations = self.iterations
        loop_index = 0

        # Perform cluster rebalances / Failovers
        # Always set this to 1 so the ClusterOpsVolume won't run more than once
        self.iterations = 1
        # This test drives its own restore below, once ClusterOpsVolume() has
        # returned and the spec-driven load has been awaited, so ClusterOpsVolume
        # must not restore on its own.
        self.restore_in_cluster_ops = False
        # Rebalance and fail over KV nodes only, whatever rebl_services the
        # conf passes: the backup node -- and any other service node -- keeps
        # its place in the cluster for the whole run.
        self.cluster_ops_services = ["kv"]
        # Each iteration creates 20% and deletes this % of the docs in the
        # collections it touches. Matching the delete to the create keeps the
        # data size flat across iterations, which a long run on a cluster
        # filled close to its disk capacity needs.
        cluster_ops_delete_perc = self.input.param("cluster_ops_delete_perc",
                                                   10)

        while loop_index < iterations:
            self.PrintStep(f"ClusterOpsVolume :: {loop_index+1}")
            loader_spec = deepcopy(loader_spec_template)
            loader_spec[MetaCrudParams.COLLECTIONS_CONSIDERED_FOR_CRUD] = 200
            loader_spec["doc_crud"][
                MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] \
                = 20
            loader_spec["doc_crud"][
                MetaCrudParams.DocCrud.CONT_UPDATE_PERCENT_PER_COLLECTION] \
                = 10
            loader_spec["doc_crud"][
                MetaCrudParams.DocCrud.DELETE_PERCENTAGE_PER_COLLECTION] \
                = cluster_ops_delete_perc

            CollectionBase.over_ride_doc_loading_template_params(
                self, loader_spec)
            doc_loading_task = \
                self.bucket_util.run_scenario_from_spec(
                    self.task,
                    self.cluster,
                    self.cluster.buckets,
                    loader_spec,
                    mutation_num=mutation_num,
                    batch_size=500,
                    process_concurrency=2,
                    load_using="sirius_java_sdk",
                    async_load=True)

            self.ClusterOpsVolume()

            # Wait for doc_loading tasks to complete
            doc_loading_task.stop_indefinite_doc_loading_tasks()
            self.task.jython_task_manager.get_task_result(doc_loading_task)

            # Take an incremental backup, merge and restore from backup.
            # ClusterOpsVolume() has already joined the mutation thread and
            # the spec-driven load above is awaited, so the data side is
            # quiescent -- but the query loads started by initial_setup() are
            # still running, and would otherwise be querying a flushed bucket
            # for the length of the restore.
            self.restore_with_workloads_paused()
            # No next iteration to take a new base backup for after the last
            # one
            if loop_index + 1 < iterations:
                self._restart_backup_chain_after_restore()

            loop_index += 1
            mutation_num += 1
        self.fail_on_backup_restore_failures()
