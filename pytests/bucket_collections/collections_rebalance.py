import threading
import time

from BucketLib.BucketOperations import BucketHelper
from cb_constants import CbServer
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from collections_helper.collections_spec_constants import MetaCrudParams
from cb_server_rest_util.server_groups.server_groups_api import ServerGroupsAPI
from couchbase_helper.documentgenerator import doc_generator
from bucket_collections.collections_base import CollectionBase
from throttling_helper import ThrottlingHelper

from couchbase_helper.tuq_helper import N1QLHelper
from pytests.N1qlTransaction.N1qlBase import N1qlBase

from StatsLib.StatsOperations import StatsHelper
from couchbase_utils.backup_utils.backup_utils import ContinuousBackupUtil

from sdk_exceptions import SDKException
from FtsLib.FtsOperations import FtsHelper
from shell_util.remote_connection import RemoteMachineShellConnection


class CollectionsRebalance(CollectionBase):
    def setUp(self):
        super(CollectionsRebalance, self).setUp()
        self.bucket_util._expiry_pager(self.cluster)
        self.bucket = self.cluster.buckets[0]
        self.rest = ClusterRestAPI(self.cluster.master)

        # Initialize Throttling Helper
        self.throttling_helper = ThrottlingHelper(self.cluster.master, self.log)
        self.throttle_stats_before = {}

        # Verify FBR (File-Based Rebalance) setting and configure if needed
        self.verify_and_configure_fbr()

        self.data_load_spec = self.input.param("data_load_spec", "volume_test_load")
        self.data_load_stage = self.input.param("data_load_stage", "before")
        self.data_load_type = self.input.param("data_load_type", "async")
        self.nodes_swap = self.input.param("nodes_swap", 1)
        self.nodes_failover = self.input.param("nodes_failover", 1)
        self.failover_ops = ["graceful_failover_rebalance_out", "hard_failover_rebalance_out",
                             "graceful_failover_recovery", "hard_failover_recovery"]
        self.step_count = self.input.param("step_count", -1)
        self.recovery_type = self.input.param("recovery_type", "full")
        self.compaction = self.input.param("compaction", False)
        if self.compaction:
            self.disable_auto_compaction()
        self.warmup = self.input.param("warmup", False)
        self.update_replica = self.input.param("update_replica", False)  # for replica + rebalance tests
        self.updated_num_replicas = self.input.param("updated_num_replicas",
                                                     1)  # for replica + rebalance tests, forced hard failover
        self.forced_hard_failover = self.input.param("forced_hard_failover", False)  # for forced hard failover tests
        self.change_ram_quota_cluster = self.input.param("change_ram_quota_cluster",
                                                         False)  # To change during rebalance
        self.change_ephemeral_purge_age_and_interval = self.input.param("change_ephemeral_purge_age_and_interval",
                                                                        True)
        if self.change_ephemeral_purge_age_and_interval:
            self.set_ephemeral_purge_age_and_interval()
        self.skip_validations = self.input.param("skip_validations", False)
        self.compaction_tasks = list()
        self.dgm_ttl_test = self.input.param("dgm_ttl_test", False)  # if dgm with ttl
        self.dgm = self.input.param("dgm", 100)  # Initial dgm threshold, for dgm test; 100 means no dgm
        self.scrape_interval = self.input.param("scrape_interval", None)
        self.sleep_before_validation_of_ttl = self.input.param("sleep_before_validation_of_ttl", 400)
        self.num_zone = self.input.param("num_zone", 1)
        self.failover_nodes_different_zone = self.input.param("failover_nodes_different_zone", False)
        self.failover_entire_zone = self.input.param("failover_entire_zone", False)
        self.failover_same_zone = self.input.param("failover_same_zone", False)
        self.add_zone = self.input.param("add_zone", 0)
        self.remove_zone = self.input.param("remove_zone", 0)
        self.add_new_nodes_to_zone = self.input.param("add_new_nodes_to_zone", False)
        self.continous_update_replica = self.input.param("continous_update_replica", False)
        if self.scrape_interval:
            self.log.info("Changing scrape interval to {0}".format(self.scrape_interval))
            # scrape_timeout cannot be greater than scrape_interval,
            # so for now we are setting scrape_timeout same as scrape_interval
            StatsHelper(self.cluster.master).change_scrape_timeout(self.scrape_interval)
            StatsHelper(self.cluster.master).change_scrape_interval(self.scrape_interval)
        self.rebalance_moves_per_node = self.input.param("rebalance_moves_per_node", None)
        if self.rebalance_moves_per_node:
            self.cluster_util.set_rebalance_moves_per_nodes(
                self.cluster.master,
                rebalanceMovesPerNode=self.rebalance_moves_per_node)
        self.N1ql_txn = self.input.param("N1ql_txn", False)
        if self.N1ql_txn:
            self.skip_validations = True
            self.num_stmt_txn = self.input.param("num_stmt_txn", 5)
            self.num_collection = self.input.param("num_collection", 1)
            self.num_savepoints = self.input.param("num_savepoints", 0)
            self.override_savepoint = self.input.param("override_savepoint", 0)
            self.num_buckets = self.input.param("num_buckets", 1)
            # execute_N1qltxn() runs once during the rebalance/failover
            # operation and again after it returns, each run in its own
            # transaction. Accumulate every run's tracking here instead of
            # letting the latest run overwrite it, so validate_N1qltxn_data()
            # verifies against the mutations of all committed transactions
            # rather than only the last one.
            self.n1ql_txn_results = []
            self.n1ql_txn_queries = {}
        self.create_metakv_entries = self.input.param("create_metakv_entries", False)
        if self.create_metakv_entries:
            self.log.info("Creating metakv entries start")
            self.load_metakv_entries_using_fts()
            self.log.info("Creating metakv entries end")
        self.allowed_hosts = self.input.param("allowed_hosts", False)
        self.update_max_ttl = self.input.param("update_max_ttl", False)
        self.remaining_docs = self.input.param("remaining_docs", 0)
        self.cluster.nodes_in_cluster = self.cluster.servers[:self.nodes_init]

        # Initialize ContinuousBackupUtil if continuous backup is enabled
        if self.continuous_backup_enabled:
            self.shell = RemoteMachineShellConnection(self.cluster.master)
            self.cont_backup_util = ContinuousBackupUtil(
                self.shell,
                username=self.cluster.master.rest_username,
                password=self.cluster.master.rest_password,
                log=self.log,
                backupmgr_cloud_provider=self.backup_cloud_provider,
                contbk_cloud_provider=self.contbk_cloud_provider)

    def tearDown(self):
        self.bucket_util.print_bucket_stats(self.cluster)
        if self.scrape_interval and CbServer.cluster_profile != "serverless":
            self.log.info("Reverting prometheus settings back to default")
            StatsHelper(self.cluster.master).reset_stats_settings_from_diag_eval()
        if self.rebalance_moves_per_node:
            self.cluster_util.set_rebalance_moves_per_nodes(
                self.cluster.master,
                rebalanceMovesPerNode=4)
        # Cleanup shell connection if continuous backup was enabled
        if self.continuous_backup_enabled:
            try:
                self.shell.disconnect()
            except Exception as e:
                self.log.warning(f"Error disconnecting shell: {e}")
        super(CollectionsRebalance, self).tearDown()

    def setup_N1ql_txn(self):
        self.n1ql_server = self.cluster_util.get_nodes_from_services_map(
            cluster=self.cluster,
            service_type=CbServer.Services.N1QL,
            get_all_nodes=True)
        self.n1ql_helper = N1QLHelper(server=self.n1ql_server,
                                      use_rest=True,
                                      buckets=self.cluster.buckets,
                                      log=self.log,
                                      scan_consistency='REQUEST_PLUS',
                                      num_collection=self.num_collection,
                                      num_buckets=self.num_buckets,
                                      num_savepoints=self.num_savepoints,
                                      override_savepoint=self.override_savepoint,
                                      num_stmt=self.num_stmt_txn,
                                      load_spec=self.data_spec_name)
        self.bucket_col = self.n1ql_helper.get_collections()
        self.stmts = self.n1ql_helper.get_stmt(self.bucket_col)

    def execute_N1qltxn(self, server=None):
        if self.N1ql_txn:
            if self.services_init:
                self.server = server
            else:
                self.server = None
            self.retry_n1qltxn = False
            self.sleep(5, "wait for rebalance to start")
            self.n1ql_fun = N1qlBase()
            # N1qlBase() is instantiated directly (not via the test runner),
            # so its setUp() never runs and attributes it would normally
            # initialize (e.g. self.log) are missing. Calling setUp() here
            # is not an option since it re-provisions the cluster. Wire up
            # only what full_execute_query() and its helpers actually touch.
            self.n1ql_fun.log = self.log
            self.n1ql_fun.failure = False
            self.n1ql_fun.cluster = self.cluster
            try:
                query_params = self.n1ql_helper.create_txn(server=self.server, txtimeout=2)
                self.collection_savepoint, self.savepoints, self.queries, rerun = \
                    self.n1ql_fun.full_execute_query(self.stmts, True, query_params,
                                                     N1qlhelper=self.n1ql_helper, server=self.server)
                if not isinstance(self.collection_savepoint, dict):
                    self.log.info("N1ql txn failed will be retried")
                    self.retry_n1qltxn = True
                else:
                    self.n1ql_txn_results.append([self.collection_savepoint,
                                                  self.savepoints])
                    if self.queries:
                        self.n1ql_txn_queries.update(self.queries)
            except Exception as error:
                self.log.info("error is %s" % error)
                self.retry_n1qltxn = True
                # Ensure validate_N1qltxn_data reports a real failure instead
                # of AttributeError when create_txn/full_execute_query raise
                # before collection_savepoint is assigned.
                self.collection_savepoint = "execute_N1qltxn failed: %s" % error
                self.savepoints = None
                self.queries = None

    def execute_allowedhosts(self):
        if self.allowed_hosts:
            self.sleep(12, "wait for rebalance to start")
            self.set_allowed_hosts()

    def load_metakv_entries_using_fts(self):
        self.fts_index_partitions = self.input.param("fts_index_partition", 6)
        self.fts_indexes_to_create_drop = self.input.param("fts_indexes_to_create_drop", 500)

        def create_fts_index(bucket_obj, t_index, s_name, c_name):
            fts_index_name = "%s_fts_%d" % (bucket_obj.name.replace(".", ""), t_index)
            status, content = fts_helper.create_fts_index_from_json(
                fts_index_name,
                fts_param_template % (fts_index_name,
                                      bucket_obj.name,
                                      self.fts_index_partitions,
                                      s_name, c_name))
            if status is False:
                self.fail("Failed to create fts index %s: %s"
                          % (fts_index_name, content))

        def drop_fts_index(b_name, t_index):
            fts_index_name = "%s_fts_%d" % (b_name.replace(".", ""), t_index)
            status, content = fts_helper.delete_fts_index(fts_index_name)
            if status is False:
                self.fail("Failed to drop fts index %s: %s"
                          % (fts_index_name, content))

        fts_helper = FtsHelper(self.cluster_util.get_nodes_from_services_map(
            cluster=self.cluster,
            service_type=CbServer.Services.FTS,
            get_all_nodes=False))
        fts_param_template = '{ \
          "type": "fulltext-index", \
          "name": "%s", \
          "sourceType": "gocbcore", \
          "sourceName": "%s", \
          "planParams": { \
            "maxPartitionsPerPIndex": 1024, \
            "indexPartitions": %d \
          }, \
          "params": { \
            "doc_config": { \
              "docid_prefix_delim": "", \
              "docid_regexp": "", \
              "mode": "scope.collection.type_field", \
              "type_field": "type" \
            }, \
            "mapping": { \
              "analysis": {}, \
              "default_analyzer": "standard", \
              "default_datetime_parser": "dateTimeOptional", \
              "default_field": "_all", \
              "default_mapping": { \
                "dynamic": true, \
                "enabled": false \
              }, \
              "default_type": "_default", \
              "docvalues_dynamic": false, \
              "index_dynamic": true, \
              "store_dynamic": false, \
              "type_field": "_type", \
              "types": { \
                "%s.%s": { \
                  "dynamic": true, \
                  "enabled": true \
                } \
              } \
            }, \
            "store": { \
              "indexType": "scorch", \
              "segmentVersion": 15 \
            } \
          }, \
          "sourceParams": {} \
        }'

        bucket = self.cluster.buckets[0]
        for index in range(0, self.fts_indexes_to_create_drop):
            random_scope_collection = \
                self.bucket_util.get_random_collections([bucket], 1, 1, 1)[bucket.name]["scopes"]
            scope_name = random_scope_collection.keys()[0]
            col_name = \
                random_scope_collection[scope_name]["collections"].keys()[0]
            create_fts_index(bucket, index, scope_name, col_name)
            drop_fts_index(bucket.name, index)

    def validate_N1qltxn_data(self):
        if self.retry_n1qltxn:
            self.n1ql_server = self.cluster_util.get_nodes_from_services_map(
                cluster=self.cluster,
                service_type=CbServer.Services.N1QL,
                get_all_nodes=True)
            self.execute_N1qltxn(self.n1ql_server[0])
        doc_gen_list = self.n1ql_helper.get_doc_gen_list(self.bucket_col)
        if isinstance(self.collection_savepoint, dict):
            self.log.info("queries ran are %s" % self.n1ql_txn_queries)
            self.n1ql_fun.process_value_for_verification(
                self.bucket_col, doc_gen_list, self.n1ql_txn_results,
                buckets=self.cluster.buckets)
        else:
            self.fail(self.collection_savepoint)

    def disable_auto_compaction(self):
        buckets = self.bucket_util.get_all_buckets(self.cluster)
        for bucket in buckets:
            if bucket.bucketType == "couchbase":
                self.bucket_util.disable_compaction(self.cluster,
                                                    bucket=bucket.name)

    def compact_all_buckets(self):
        self.sleep(10, "wait for rebalance to start")
        self.log.info("Starting compaction for each bucket")
        for bucket in self.cluster.buckets:
            self.compaction_tasks.append(self.task.async_compact_bucket(
                self.cluster.master, bucket))

    def set_ephemeral_purge_age_and_interval(self, ephemeral_metadata_purge_age=0,
                                             ephemeral_metadata_purge_interval=1):
        """
        Enables diag eval on master node and updates the above two parameters
        for all ephemeral buckets on the cluster
        """
        shell = RemoteMachineShellConnection(self.cluster.master)
        shell.enable_diag_eval_on_non_local_hosts()
        shell.disconnect()
        ephemeral_buckets = [bucket for bucket in self.cluster.buckets
                             if bucket.bucketType == "ephemeral"]
        config_str = \
            f"ephemeral_metadata_purge_age={ephemeral_metadata_purge_age};" \
            f"ephemeral_metadata_purge_interval={ephemeral_metadata_purge_interval};"
        for ephemeral_bucket in ephemeral_buckets:
            status, content = self.rest.ns_bucket_update_bucket_props(
                ephemeral_bucket.name, config_str)
            if not status:
                raise Exception(content)

    def warmup_node(self, node):
        self.log.info("Warmuping up node...")
        shell = RemoteMachineShellConnection(node)
        shell.stop_couchbase()
        self.sleep(30)
        shell.start_couchbase()
        shell.disconnect()
        self.log.info("Done warming up...")

    def set_ram_quota_cluster(self):
        self.sleep(45, "Wait for rebalance have some progress")
        self.log.info("Changing cluster RAM size")
        status, _ = self.rest.configure_memory(
            {CbServer.Settings.KV_MEM_QUOTA: 2500})
        self.assertTrue(status, "RAM quota wasn't changed")

    def set_retry_exceptions(self, doc_loading_spec):
        retry_exceptions = list()
        if self.data_load_stage == "during" or \
                (self.data_load_stage == "before"
                 and self.data_load_type == "async"):
            retry_exceptions.extend(SDKException.AmbiguousTimeoutException)
            retry_exceptions.extend(SDKException.TimeoutException)
            retry_exceptions.extend(SDKException.RequestCanceledException)
            retry_exceptions.extend(SDKException.DocumentNotFoundException)
            # This is needed as most of the magma testing would be done < 10% DGM
            retry_exceptions.extend(SDKException.ServerOutOfMemoryException)
            if self.durability_level:
                retry_exceptions.extend(SDKException.DurabilityAmbiguousException)
                retry_exceptions.extend(SDKException.DurabilityImpossibleException)
        doc_loading_spec[MetaCrudParams.RETRY_EXCEPTIONS] = retry_exceptions

    def load_to_dgm(self):
        if self.dgm_ttl_test:
            maxttl = 300
        else:
            maxttl = 0
        self.log.info("Loading docs with maxttl:{0} in default collection "
                      "in order to load bucket in dgm".format(maxttl))
        start = self.bucket.scopes[CbServer.default_scope] \
            .collections[CbServer.default_collection] \
            .num_items
        load_gen = doc_generator(self.key, start, start + 1)
        tasks = list()
        tasks.append(self.task.async_load_gen_docs(
            self.cluster, self.bucket, load_gen, "create", maxttl,
            batch_size=1000, process_concurrency=8,
            timeout_secs=60,
            replicate_to=self.replicate_to, persist_to=self.persist_to,
            durability=self.durability_level,
            active_resident_threshold=self.dgm,
            compression=self.sdk_compression,
            scope=CbServer.default_scope,
            collection=CbServer.default_collection,
            load_using=self.load_docs_using))
        for task in tasks:
            self.task.jython_task_manager.get_task_result(task)
            if task.fail:
                self.fail("preload dgm failed")

        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets,
                                                     timeout=1200)
        self.bucket_util.print_bucket_stats(self.cluster)

    def data_load_after_failover(self):
        self.log.info("Starting a sync data load after failover")
        self.subsequent_data_load()  # sync data load
        # Until we recover/rebalance-out, we can't call,
        # self.bucket_util.validate_docs_per_collections_all_buckets()
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets,
                                                     timeout=1200)

    def forced_failover_operation(self, known_nodes=None, failover_nodes=None,
                                  wait_for_pending=300):
        self.log.info("Updating all bucket's replica = %s"
                      % self.updated_num_replicas)
        self.bucket_util.update_all_bucket_replicas(self.cluster,
                                                    self.updated_num_replicas)
        self.log.info("failing over nodes {0}".format(failover_nodes))
        for failover_node in failover_nodes:
            result = self.task.failover(self.cluster,
                                        failover_nodes=[failover_node],
                                        graceful=False,
                                        wait_for_pending=wait_for_pending)
            self.assertTrue(result, "Failover of node {0} failed".
                            format(failover_node.ip))
        operation = self.task.async_rebalance(
            self.cluster, [], failover_nodes,
            retry_get_process_num=self.retry_get_process_num)
        self.execute_N1qltxn()
        self.data_load_after_failover()
        return operation

    def rebalance_operation(self, rebalance_operation, known_nodes=None, add_nodes=None, remove_nodes=None,
                            failover_nodes=None, wait_for_pending=300, tasks=(None, None)):
        def wait_for_doc_load_complete():
            self.wait_for_async_data_load_to_complete(tasks[0])
            CollectionBase.wait_for_cont_doc_load_to_complete(self, tasks[1])
        self.log.info("Starting rebalance operation of type : {0}".format(rebalance_operation))
        step_count = self.step_count
        if rebalance_operation == "rebalance_out":
            if step_count == -1:
                if self.warmup:
                    node = known_nodes[-1]
                    self.warmup_node(node)
                    operation = self.task.async_rebalance(self.cluster, [], remove_nodes,
                                                          retry_get_process_num=self.retry_get_process_num)
                    self.execute_N1qltxn(remove_nodes[0])
                    self.execute_allowedhosts()
                    self.task.jython_task_manager.get_task_result(operation)
                    if not operation.result:
                        self.log.info("rebalance was failed as expected")
                        for bucket in self.cluster.buckets:
                            self.assertTrue(self.bucket_util._wait_warmup_completed(
                                bucket, servers=[node], wait_time=1200))
                        self.log.info("second attempt to rebalance")
                        self.sleep(60, "wait before starting rebalance after warmup")
                        operation = self.task.async_rebalance(self.cluster, [], remove_nodes,
                                                              retry_get_process_num=self.retry_get_process_num)
                        self.wait_for_rebalance_to_complete(operation)
                    self.sleep(60)
                else:
                    if self.update_replica:
                        self.log.info("Updating all the bucket replicas to {0}".format(self.updated_num_replicas))
                        self.bucket_util.update_all_bucket_replicas(
                            self.cluster, self.updated_num_replicas)
                        self.bucket_util.print_bucket_stats(self.cluster)
                    # all at once
                    if not self.fusion_test:
                        operation = self.task.async_rebalance(self.cluster, [], remove_nodes,
                                                              retry_get_process_num=self.retry_get_process_num)
                    else:
                        nodes_to_monitor = self.run_rebalance(
                                    output_dir=self.fusion_output_dir,
                                    rebalance_count=1,
                                    rebalance_sleep_time=120,
                                    remove_nodes=remove_nodes)
                    self.execute_N1qltxn(remove_nodes[0])
                    self.execute_allowedhosts()
                    if self.compaction:
                        self.compact_all_buckets()
                    if self.change_ram_quota_cluster:
                        self.set_ram_quota_cluster()
            else:
                # list of lists each of length step_count
                remove_list = []
                for i in range(0, len(remove_nodes), step_count):
                    if i + step_count >= len(remove_nodes):
                        remove_list.append(remove_nodes[i:])
                    else:
                        remove_list.append(remove_nodes[i:i + step_count])
                iter_count = 0
                # start each intermediate rebalance and wait for it to finish before
                # starting new one
                for new_remove_nodes in remove_list:
                    operation = self.task.async_rebalance(self.cluster, [], new_remove_nodes,
                                                          retry_get_process_num=self.retry_get_process_num)
                    known_nodes = [node for node in known_nodes if node not in new_remove_nodes]
                    iter_count = iter_count + 1
                    # if this is last intermediate rebalance, don't wait
                    if iter_count == len(remove_list):
                        continue
                    self.wait_for_rebalance_to_complete(operation)
        elif rebalance_operation == "rebalance_in":
            if step_count == -1:
                if self.warmup:
                    node = known_nodes[-1]
                    self.warmup_node(node)
                    operation = self.task.async_rebalance(self.cluster, add_nodes, [],
                                                          retry_get_process_num=self.retry_get_process_num)
                    self.execute_N1qltxn()
                    self.execute_allowedhosts()
                    self.task.jython_task_manager.get_task_result(operation)
                    if not operation.result:
                        self.log.info("rebalance was failed as expected")
                        for bucket in self.cluster.buckets:
                            self.assertTrue(self.bucket_util._wait_warmup_completed(
                                bucket, servers=[node], wait_time=1200))
                        self.log.info("second attempt to rebalance")
                        self.sleep(60, "wait before starting rebalance after warmup")
                        operation = self.task.async_rebalance(self.cluster, [], [],
                                                              retry_get_process_num=self.retry_get_process_num)
                        self.wait_for_rebalance_to_complete(operation)
                    self.sleep(60)
                else:
                    if self.update_replica:
                        self.log.info("Updating all the bucket replicas to {0}".format(self.updated_num_replicas))
                        self.bucket_util.update_all_bucket_replicas(
                            self.cluster, self.updated_num_replicas)
                        self.bucket_util.print_bucket_stats(self.cluster)
                    # all at once
                    if not self.fusion_test:
                        operation = self.task.async_rebalance(self.cluster, add_nodes, [],
                                                            retry_get_process_num=self.retry_get_process_num)
                    else:
                        nodes_to_monitor = self.run_rebalance(
                                    output_dir=self.fusion_output_dir,
                                    rebalance_count=1,
                                    rebalance_sleep_time=120,
                                    add_nodes=add_nodes)

                    self.execute_N1qltxn()
                    self.execute_allowedhosts()
                    if self.compaction:
                        self.compact_all_buckets()
                    if self.change_ram_quota_cluster:
                        self.set_ram_quota_cluster()
            else:
                # list of lists each of length step_count
                add_list = []
                for i in range(0, len(add_nodes), step_count):
                    if i + step_count >= len(add_nodes):
                        add_list.append(add_nodes[i:])
                    else:
                        add_list.append(add_nodes[i:i + step_count])
                iter_count = 0
                # start each intermediate rebalance and wait for it to finish before
                # starting new one
                for new_add_nodes in add_list:
                    operation = self.task.async_rebalance(self.cluster, new_add_nodes, [],
                                                          retry_get_process_num=self.retry_get_process_num)
                    known_nodes.append(new_add_nodes)
                    iter_count = iter_count + 1
                    # if this is last intermediate rebalance, don't wait
                    if iter_count == len(add_list):
                        continue
                    self.wait_for_rebalance_to_complete(operation)
        elif rebalance_operation == "swap_rebalance":
            if step_count == -1:
                if self.warmup:
                    node = known_nodes[-1]
                    self.warmup_node(node)
                    operation = self.task.async_rebalance(self.cluster, add_nodes, remove_nodes,
                                                          check_vbucket_shuffling=False,
                                                          retry_get_process_num=self.retry_get_process_num)
                    self.execute_N1qltxn(remove_nodes[0])
                    self.execute_allowedhosts()
                    self.task.jython_task_manager.get_task_result(operation)
                    if not operation.result:
                        self.log.info("rebalance was failed as expected")
                        for bucket in self.cluster.buckets:
                            self.assertTrue(self.bucket_util._wait_warmup_completed(
                                bucket, servers=[node], wait_time=1200))
                        self.log.info("second attempt to rebalance")
                        self.sleep(60, "wait before starting rebalance after warmup")
                        operation = self.task.async_rebalance(self.cluster, add_nodes, remove_nodes,
                                                              retry_get_process_num=self.retry_get_process_num)
                        self.wait_for_rebalance_to_complete(operation)
                    self.sleep(60)
                else:
                    if self.update_replica:
                        self.log.info("Updating all the bucket replicas to {0}".format(self.updated_num_replicas))
                        self.bucket_util.update_all_bucket_replicas(
                            self.cluster, self.updated_num_replicas)
                        self.bucket_util.print_bucket_stats(self.cluster)
                    if not self.fusion_test:
                        operation = self.task.async_rebalance(self.cluster, add_nodes, remove_nodes,
                                                              check_vbucket_shuffling=not self.update_replica,
                                                              retry_get_process_num=self.retry_get_process_num)
                    else:
                        nodes_to_monitor = self.run_rebalance(
                                    output_dir=self.fusion_output_dir,
                                    rebalance_count=1,
                                    rebalance_sleep_time=120,
                                    add_nodes=add_nodes,
                                    remove_nodes=remove_nodes)
                    self.execute_N1qltxn(remove_nodes[0])
                    self.execute_allowedhosts()
                    if self.compaction:
                        self.compact_all_buckets()
                    if self.change_ram_quota_cluster:
                        self.set_ram_quota_cluster()
            else:
                # list of lists each of length step_count
                add_list = []
                remove_list = []
                for i in range(0, len(add_nodes), step_count):
                    if i + step_count >= len(add_nodes):
                        add_list.append(add_nodes[i:])
                        remove_list.append(remove_nodes[i:])
                    else:
                        add_list.append(add_nodes[i:i + step_count])
                        remove_list.append(remove_nodes[i:i + step_count])
                iter_count = 0
                # start each intermediate rebalance and wait for it to finish before
                # starting new one
                for new_add_nodes, new_remove_nodes in zip(add_list, remove_list):
                    operation = self.task.async_rebalance(self.cluster, new_add_nodes, new_remove_nodes,
                                                          check_vbucket_shuffling=False,
                                                          retry_get_process_num=self.retry_get_process_num)
                    known_nodes = [node for node in known_nodes if node not in new_remove_nodes]
                    known_nodes.extend(new_add_nodes)
                    iter_count = iter_count + 1
                    # if this is last intermediate rebalance, don't wait
                    if iter_count == len(add_list):
                        continue
                    self.wait_for_rebalance_to_complete(operation)
        elif rebalance_operation == "rebalance_in_out":
            if self.warmup:
                node = known_nodes[-1]
                self.warmup_node(node)
                operation = self.task.async_rebalance(self.cluster, add_nodes, remove_nodes,
                                                      retry_get_process_num=self.retry_get_process_num)
                self.execute_N1qltxn(remove_nodes[0])
                self.task.jython_task_manager.get_task_result(operation)
                if not operation.result:
                    self.log.info("rebalance was failed as expected")
                    for bucket in self.cluster.buckets:
                        self.assertTrue(self.bucket_util._wait_warmup_completed(
                            bucket, servers=[node], wait_time=1200))
                    self.log.info("second attempt to rebalance")
                    self.sleep(60, "wait before starting rebalance after warmup")
                    operation = self.task.async_rebalance(self.cluster, [], remove_nodes,
                                                          retry_get_process_num=self.retry_get_process_num)
                    self.wait_for_rebalance_to_complete(operation)
                self.sleep(60)
            else:
                if self.update_replica:
                    self.log.info("Updating all the bucket replicas to {0}".format(self.updated_num_replicas))
                    self.bucket_util.update_all_bucket_replicas(
                        self.cluster, self.updated_num_replicas)
                    self.bucket_util.print_bucket_stats(self.cluster)
                if not self.fusion_test:
                    operation = self.task.async_rebalance(self.cluster, add_nodes, remove_nodes,
                                                            check_vbucket_shuffling=not self.update_replica,
                                                            retry_get_process_num=self.retry_get_process_num)
                else:
                    nodes_to_monitor = self.run_rebalance(
                                output_dir=self.fusion_output_dir,
                                rebalance_count=1,
                                rebalance_sleep_time=120,
                                add_nodes=add_nodes,
                                remove_nodes=remove_nodes)
                self.execute_N1qltxn(remove_nodes[0])
                if self.compaction:
                    self.compact_all_buckets()
                if self.change_ram_quota_cluster:
                    self.set_ram_quota_cluster()
        elif rebalance_operation == "graceful_failover_rebalance_out":
            if step_count == -1:
                self.log.info("failing over nodes {0}".format(failover_nodes))
                for failover_node in failover_nodes:
                    result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                graceful=True, wait_for_pending=wait_for_pending)
                    self.assertTrue(result, "Failover of node {0} failed".
                                    format(failover_node.ip))
                wait_for_doc_load_complete()
                tasks = (None, None)
                if self.compaction:
                    self.compact_all_buckets()
                self.data_load_after_failover()
                operation = self.task.async_rebalance(self.cluster, [], failover_nodes,
                                                      retry_get_process_num=self.retry_get_process_num)
                self.execute_N1qltxn(failover_nodes[0])
                self.execute_allowedhosts()
                if self.change_ram_quota_cluster:
                    self.set_ram_quota_cluster()
            else:
                # list of lists each of length step_count
                failover_list = []
                for i in range(0, len(failover_nodes), step_count):
                    if i + step_count >= len(failover_nodes):
                        failover_list.append(failover_nodes[i:])
                    else:
                        failover_list.append(failover_nodes[i:i + step_count])
                # For each set of step_count number of failover nodes we failover and rebalance them out
                iter_count = 0
                for new_failover_nodes in failover_list:
                    self.log.info("failing over nodes {0}".format(new_failover_nodes))
                    self.execute_N1qltxn(new_failover_nodes[0])
                    self.execute_allowedhosts()
                    for failover_node in new_failover_nodes:
                        result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                    graceful=True, wait_for_pending=wait_for_pending)
                        self.assertTrue(result, "Failover of node {0} failed".
                                        format(failover_node.ip))
                    wait_for_doc_load_complete()
                    tasks = (None, None)
                    self.data_load_after_failover()
                    if not self.fusion_test:
                        operation = self.task.async_rebalance(self.cluster, [], new_failover_nodes,
                                                              retry_get_process_num=self.retry_get_process_num)
                    else:
                        nodes_to_monitor = self.run_rebalance(
                                    output_dir=self.fusion_output_dir,
                                    rebalance_count=1,
                                    rebalance_sleep_time=120,
                                    remove_nodes=new_failover_nodes)
                    iter_count = iter_count + 1
                    known_nodes = [node for node in known_nodes if node not in new_failover_nodes]
                    if iter_count == len(failover_list):
                        continue
                    self.wait_for_rebalance_to_complete(operation)
        elif rebalance_operation == "hard_failover_rebalance_out":
            # During hard failover + non-durability case, there is a chance that
            # active data in mem. can be lost before replication completes
            # resulting in less num_items than expected so skipping data
            # validation for these cases from .conf
            if step_count == -1:
                self.log.info("failing over nodes {0}".format(failover_nodes))
                for failover_node in failover_nodes:
                    result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                graceful=False, wait_for_pending=wait_for_pending)
                    self.assertTrue(result, "Failover of node {0} failed".
                                    format(failover_node.ip))
                wait_for_doc_load_complete()
                tasks = (None, None)
                if self.compaction:
                    self.compact_all_buckets()
                self.data_load_after_failover()
                operation = self.task.async_rebalance(self.cluster, [], failover_nodes,
                                                      retry_get_process_num=self.retry_get_process_num)
                self.execute_N1qltxn(failover_nodes[0])
                self.execute_allowedhosts()
                if self.change_ram_quota_cluster:
                    self.set_ram_quota_cluster()
            else:
                # list of lists each of length step_count
                failover_list = []
                for i in range(0, len(failover_nodes), step_count):
                    if i + step_count >= len(failover_nodes):
                        failover_list.append(failover_nodes[i:])
                    else:
                        failover_list.append(failover_nodes[i:i + step_count])
                # For each set of step_count number of failover nodes we failover and rebalance them out
                iter_count = 0
                for new_failover_nodes in failover_list:
                    self.log.info("failing over nodes {0}".format(new_failover_nodes))
                    for failover_node in new_failover_nodes:
                        result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                    graceful=False, wait_for_pending=wait_for_pending)
                        self.assertTrue(result, "Failover of node {0} failed".
                                        format(failover_node.ip))
                    wait_for_doc_load_complete()
                    tasks = (None, None)
                    self.data_load_after_failover()
                    self.cluster_util.print_cluster_stats(self.cluster)
                    if not self.fusion_test:
                        operation = self.task.async_rebalance(self.cluster, [], new_failover_nodes,
                                                              retry_get_process_num=self.retry_get_process_num)
                    else:
                        nodes_to_monitor = self.run_rebalance(
                                    output_dir=self.fusion_output_dir,
                                    rebalance_count=1,
                                    rebalance_sleep_time=120,
                                    remove_nodes=new_failover_nodes)
                    self.execute_N1qltxn(new_failover_nodes[0])
                    iter_count = iter_count + 1
                    known_nodes = [node for node in known_nodes if node not in new_failover_nodes]
                    if iter_count == len(failover_list):
                        continue
                    self.wait_for_rebalance_to_complete(operation)
        elif rebalance_operation == "graceful_failover_recovery":
            if step_count == -1:
                self.log.info("failing over nodes {0}".format(failover_nodes))
                for failover_node in failover_nodes:
                    result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                graceful=True, wait_for_pending=wait_for_pending)
                    self.assertTrue(result, "Failover of node {0} failed".
                                    format(failover_node.ip))
                    self.execute_N1qltxn(failover_node)
                wait_for_doc_load_complete()
                tasks = (None, None)
                self.data_load_after_failover()
                # Mark the failover nodes for recovery
                for failover_node in failover_nodes:
                    self.rest.set_failover_recovery_type(otp_node='ns_1@' + failover_node.ip,
                                                         recovery_type=self.recovery_type)
                if self.compaction:
                    self.compact_all_buckets()
                # Rebalance all the nodes
                operation = self.task.async_rebalance(self.cluster, [], [],
                                                      retry_get_process_num=self.retry_get_process_num)
                if self.change_ram_quota_cluster:
                    self.set_ram_quota_cluster()
            else:
                # list of lists each of length step_count
                failover_list = []
                for i in range(0, len(failover_nodes), step_count):
                    if i + step_count >= len(failover_nodes):
                        failover_list.append(failover_nodes[i:])
                    else:
                        failover_list.append(failover_nodes[i:i + step_count])
                # For each set of step_count number of failover nodes we failover and recover
                iter_count = 0
                for new_failover_nodes in failover_list:
                    self.log.info("failing over nodes {0}".format(new_failover_nodes))
                    for failover_node in new_failover_nodes:
                        result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                    graceful=True, wait_for_pending=wait_for_pending)
                        self.assertTrue(result, "Failover of node {0} failed".
                                        format(failover_node.ip))
                        self.execute_N1qltxn(failover_node)
                    wait_for_doc_load_complete()
                    tasks = (None, None)
                    self.data_load_after_failover()
                    # Mark the failover nodes for recovery
                    for failover_node in new_failover_nodes:
                        self.rest.set_failover_recovery_type(otp_node='ns_1@' + failover_node.ip,
                                                             recovery_type=self.recovery_type)
                    if not self.fusion_test:
                        operation = self.task.async_rebalance(self.cluster, [], [],
                                                              retry_get_process_num=self.retry_get_process_num)
                    else:
                        nodes_to_monitor = self.run_rebalance(
                                    output_dir=self.fusion_output_dir,
                                    rebalance_count=1,
                                    rebalance_sleep_time=120)
                    iter_count = iter_count + 1
                    if iter_count == len(failover_list):
                        continue
                    self.wait_for_rebalance_to_complete(operation)
        elif rebalance_operation == "hard_failover_recovery":
            if step_count == -1:
                self.log.info("failing over nodes {0}".format(failover_nodes))
                for failover_node in failover_nodes:
                    result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                graceful=False, wait_for_pending=wait_for_pending)
                    self.assertTrue(result, "Failover of node {0} failed".
                                    format(failover_node.ip))
                    self.execute_N1qltxn(failover_node)
                wait_for_doc_load_complete()
                tasks = (None, None)
                self.data_load_after_failover()
                # Mark the failover nodes for recovery
                for failover_node in failover_nodes:
                    self.rest.set_failover_recovery_type(otp_node='ns_1@' + failover_node.ip,
                                                         recovery_type=self.recovery_type)
                if self.compaction:
                    self.compact_all_buckets()
                # Rebalance all the nodes
                operation = self.task.async_rebalance(self.cluster, [], [],
                                                      retry_get_process_num=self.retry_get_process_num)
                if self.change_ram_quota_cluster:
                    self.set_ram_quota_cluster()
            else:
                # list of lists each of length step_count
                failover_list = []
                for i in range(0, len(failover_nodes), step_count):
                    if i + step_count >= len(failover_nodes):
                        failover_list.append(failover_nodes[i:])
                    else:
                        failover_list.append(failover_nodes[i:i + step_count])
                # For each set of step_count number of failover nodes we failover and recover
                iter_count = 0
                for new_failover_nodes in failover_list:
                    self.log.info("failing over nodes {0}".format(new_failover_nodes))
                    for failover_node in new_failover_nodes:
                        result = self.task.failover(self.cluster, failover_nodes=[failover_node],
                                                    graceful=False, wait_for_pending=wait_for_pending)
                        self.assertTrue(result, "Failover of node {0} failed".
                                        format(failover_node.ip))
                        self.execute_N1qltxn(failover_node)
                    wait_for_doc_load_complete()
                    tasks = (None, None)
                    self.data_load_after_failover()
                    # Mark the failover nodes for recovery
                    for failover_node in new_failover_nodes:
                        self.rest.set_failover_recovery_type(otp_node='ns_1@' + failover_node.ip,
                                                             recovery_type=self.recovery_type)
                    if not self.fusion_test:
                        operation = self.task.async_rebalance(self.cluster, [], [],
                                                              retry_get_process_num=self.retry_get_process_num)
                    else:
                        nodes_to_monitor = self.run_rebalance(
                                    output_dir=self.fusion_output_dir,
                                    rebalance_count=1,
                                    rebalance_sleep_time=120)
                    iter_count = iter_count + 1
                    if iter_count == len(failover_list):
                        continue
                    self.wait_for_rebalance_to_complete(operation)
        else:
            self.fail("rebalance_operation is not defined")
        if not self.fusion_test:
            return operation
        else:
            return nodes_to_monitor

    def subsequent_data_load(self, async_load=False, data_load_spec=None):
        # History retention doc_loading. Returns 'None' in non-dedupe runs
        cont_doc_load = CollectionBase.start_history_retention_data_load(
            self, async_load)
        if data_load_spec is None:
            data_load_spec = self.data_load_spec
        doc_loading_spec = self.bucket_util.get_crud_template_from_package(data_load_spec)
        CollectionBase.over_ride_doc_loading_template_params(self, doc_loading_spec)
        self.set_retry_exceptions(doc_loading_spec)
        if int(self.dgm) < 100:
            # No new items are created during dgm + rebalance/failover tests
            doc_loading_spec["doc_crud"][MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 0
            doc_loading_spec["doc_crud"][MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] = 0
        if self.forced_hard_failover and self.spec_name == "multi_bucket.buckets_for_rebalance_tests_more_collections":
            # create collections, else if other bucket_spec - then just "create" ops
            doc_loading_spec[MetaCrudParams.COLLECTIONS_TO_ADD_PER_BUCKET] = 20
        if cont_doc_load is not None:
            doc_loading_spec['skip_dict'] = \
                CollectionBase.add_dedupe_load_to_skip_dict(
                    cont_doc_load, self.skip_collections_during_data_load)
        elif self.skip_collections_during_data_load is not None:
            doc_loading_spec['skip_dict'] = self.skip_collections_during_data_load
        tasks = self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, self.cluster.buckets, doc_loading_spec,
            mutation_num=0, async_load=async_load, batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            validate_task=(not self.skip_validations),
            load_using=self.load_docs_using,
            print_ops_rate=False)
        if cont_doc_load and not async_load:
            CollectionBase.remove_docs_created_for_dedupe_load(
                self, cont_doc_load)
        return [tasks, cont_doc_load]

    def async_data_load(self):
        tasks = self.subsequent_data_load(async_load=True)
        return tasks

    def sync_data_load(self):
        self.subsequent_data_load()

    def bulk_api_load(self, bucket_name, num_scopes=1, num_collections_per_scope=15,
                      wait_for_rebalance_to_start=True):
        """
        Pre-requisites - bucket must have only _default scope and _default collection
        creates one cycle of creates and drops of scopes and collections
        new scopes/collections are named 0,1,2 etc
        This is just for load, won't update any collection/scope objects of our libs
        """

        def create_collections_using_manifest_import():
            json_content = dict()
            json_content["scopes"] = list()
            json_content["scopes"].append({"name": "_default", "collections": [{"name": "_default"}]})
            for i in range(num_scopes):
                scope = dict()
                scope["name"] = str(i)
                scope["collections"] = list()
                for j in range(num_collections_per_scope):
                    col = dict()
                    col["name"] = str(j)
                    scope["collections"].append(col)
                json_content["scopes"].append(scope)
            BucketHelper(self.cluster.master) \
                .import_collection_using_manifest(bucket_name,
                                                  str(json_content).replace("'", '"'))

        def delete_collections_using_manifest_import():
            json_content = dict()
            json_content["scopes"] = list()
            json_content["scopes"].append({"name": "_default", "collections": [{"name": "_default"}]})
            BucketHelper(self.cluster.master) \
                .import_collection_using_manifest(bucket_name,
                                                  str(json_content).replace("'", '"'))

        if wait_for_rebalance_to_start:
            end_time = time.time() + 60
            while time.time() < end_time:
                _, progress = self.rest.rebalance_progress()
                if isinstance(progress, dict) and progress.get("status") == "running":
                    break
                self.sleep(2, "wait for rebalance to start")
        create_collections_using_manifest_import()
        self.sleep(10, "wait before dropping collections using bulk api")
        delete_collections_using_manifest_import()

    def wait_for_async_data_load_to_complete(self, task):
        if task is None:
            return
        self.task.jython_task_manager.get_task_result(task)
        if not self.skip_validations:
            self.bucket_util.validate_doc_loading_results(self.cluster, task)
            if task.result is False:
                self.fail("Doc_loading failed")

    def wait_for_compaction_to_complete(self):
        for task in self.compaction_tasks:
            self.task_manager.get_task_result(task)
            self.assertTrue(task.result, "Compaction failed for bucket: %s" %
                            task.bucket.name)
        # Reset compaction_task list to avoid rewaiting for the same task
        self.compaction_tasks = list()

    def wait_for_rebalance_to_complete(self, task):
        self.task.jython_task_manager.get_task_result(task)
        if not task.result:
            self.task.jython_task_manager.abort_all_tasks()
        self.assertTrue(task.result, "Rebalance Failed")
        if self.compaction:
            self.wait_for_compaction_to_complete()

    def data_validation_collection(self):
        num_zone = 1
        if self.cluster_util.is_enterprise_edition(self.cluster):
            nodes_in_zones = self.get_zone_info()
            num_zone = len(nodes_in_zones.keys())

            if num_zone > 1:
                for bucket in self.cluster.buckets:
                    if bucket.replicaNumber > 0:
                        self.cluster_util.verify_replica_distribution_in_zones(
                            self.cluster, nodes_in_zones, bucket=bucket.name)
                self.bucket_util.verify_vbucket_distribution_in_zones(
                    self.cluster, nodes_in_zones, self.servers)
        if not self.skip_validations:
            if self.data_load_spec == "ttl_load" or self.data_load_spec == "ttl_load1":
                self.bucket_util._expiry_pager(self.cluster)
                # See MB-49042
                self.bucket_util._compaction_exp_mem_threshold(self.cluster)
                self.sleep(self.sleep_before_validation_of_ttl, "wait for maxttl to finish")
                # Compact buckets to delete non-resident expired items
                self.compact_all_buckets()
                self.wait_for_compaction_to_complete()
                self.sleep(60, "wait after compaction")
                items = 0
                self.bucket_util._wait_for_stats_all_buckets(
                    self.cluster, self.cluster.buckets, timeout=1200)
                for bucket in self.cluster.buckets:
                    items = items + self.bucket_helper_obj.get_active_key_count(bucket.name)
                if items != self.remaining_docs:
                    self.fail("Items did not go to {0}." \
                              "Number of items left in the bucket : {1}".format(self.remaining_docs,
                                                                                items))
            elif self.forced_hard_failover:
                pass
            else:
                # Compaction required, since for CDC we are loading ttl_doc
                # for testing history retention
                if self.bucket_dedup_retention_seconds is not None \
                        or self.bucket_dedup_retention_bytes is not None:
                    self.bucket_util._expiry_pager(self.cluster)
                    self.sleep(10, "Wait for exp_pager to run")
                    self.compact_all_buckets()
                    self.wait_for_compaction_to_complete()
                    self.sleep(60, "wait after compaction")
                self.bucket_util._wait_for_stats_all_buckets(
                    self.cluster, self.cluster.buckets, timeout=1200)
                self.bucket_util.validate_docs_per_collections_all_buckets(
                    self.cluster, num_zone=num_zone, timeout=2400)

    def shuffle_nodes_between_zones_and_rebalance(self, load_data=False):
        """
        Shuffle the nodes present in the cluster if zone > 1.
        Rebalance the nodes in the end.
        Nodes are divided into groups iteratively. i.e: 1st node in Group 1,
        2nd in Group 2, 3rd in Group 1 & so on, when zone=2
        """
        nodes = self.cluster_util.get_nodes(server=self.servers[0],
                                            inactive_added=True)
        zones = ["Group 1"]
        nodes_in_zone = {"Group 1": [node for node in nodes
                                     if node.ip == self.servers[0].ip]}
        # Create zones, if not existing, based on params zone in test.
        # Shuffle the nodes between zones.
        server_group_rest = ServerGroupsAPI(self.servers[0])
        if int(self.num_zone) > 1:
            for i in range(1, int(self.num_zone)):
                a = "Group "
                zones.append(a + str(i + 1))
                if not self.cluster_util.is_zone_exists(self.servers[0], zones[i]):
                    server_group_rest.create_server_group(zones[i])
                nodes_in_zone[zones[i]] = list()
            # Divide the nodes between zones.
            nodes_in_cluster = \
                [node.ip for node in self.cluster_util.get_nodes_in_cluster(
                    self.cluster)]
            for i in range(1, len(self.servers)):
                if self.servers[i].ip in nodes_in_cluster:
                    server_group = i % int(self.num_zone)
                    nodes_in_zone[zones[server_group]].append(
                        [node for node in nodes
                         if node.ip == self.servers[i].ip][0])
            # Shuffle the nodesS
            for i in range(1, self.num_zone):
                node_in_zone = list(set(nodes_in_zone[zones[i]]) -
                                    set([node for node in
                                         self.cluster_util.get_nodes_in_zone(self.servers[0], zones[i])]))
                self.cluster_util.shuffle_nodes_in_zones(self.servers[0], node_in_zone, zones[0], zones[i])
        # Start rebalance and monitor it.
        self.task.rebalance(self.cluster, [], [],
                            retry_get_process_num=self.retry_get_process_num)
        # Verify replicas of one node should not be in the same zone
        # as active vbuckets of the node.
        self.data_validation_collection()
        if load_data:
            self.sync_data_load()
            self.data_validation_collection()

    def add_nodes_to_new_zone(self):
        zone_name = "Group " + str(self.num_zone)
        if self.cluster_util.is_zone_exists(self.cluster.master, zone_name):
            self.log.info("Server group '%s' already exists" % zone_name)
        else:
            server_group_rest = ServerGroupsAPI(self.cluster.master)
            status, content = server_group_rest.create_server_group(zone_name)
            if not status:
                self.fail("Failed to create server group %s: %s"
                          % (zone_name, content))
        nodes_in_cluster = self.cluster_util.get_nodes_in_cluster(self.cluster)
        nodes_in = self.cluster.servers[len(nodes_in_cluster):len(nodes_in_cluster) + self.nodes_in]
        for node in nodes_in:
            if node not in nodes_in_cluster:
                self.rest.add_node(node.ip, self.cluster.master.rest_username,
                                   self.cluster.master.rest_password,
                                   services=["kv"])
        self.task.rebalance(self.cluster, [], [],
                            retry_get_process_num=self.retry_get_process_num)
        self.data_validation_collection()

    def update_replica_and_validate_vbuckets(self):
        """ update replica, rebalance and validate vbucket distribution"""
        for replica in range(4):
            self.log.info("updating replica to {0}".format(replica))
            self.bucket_util.update_all_bucket_replicas(
                self.cluster, replica)
            self.bucket_util.print_bucket_stats(self.cluster)
            self.task.rebalance(self.cluster, [], [],
                                retry_get_process_num=self.retry_get_process_num)
            self.data_validation_collection()

    def check_balanced_attribute(self, balanced=True):
        status, content = self.rest.cluster_details()
        try:
            if content['balanced'] != balanced:
                raise Exception("actual balanced attribute {0} but expected {1}".
                              format(content['balanced'], balanced))
        except KeyError:
            self.log.info("balanced attribute is not present")

    def get_zone_info(self):
        nodes_in_zone = dict()
        for i in range(0, int(self.num_zone)):
            zone_name = "Group " + str(i + 1)
            nodes_in_zone_dict = self.cluster_util.get_nodes_in_zone(
                self.servers[0], zone_name)
            if nodes_in_zone_dict.keys():
                nodes_in_zone[zone_name] = [x.encode('UTF8') for x in
                                            nodes_in_zone_dict.keys()]
            self.log.info(f"Nodes in zone {zone_name}: {nodes_in_zone}")
        return nodes_in_zone

    def get_failover_nodes(self):
        failover_nodes = list()
        if self.num_zone > 1:
            nodes_in_zone = self.get_zone_info()
            nodes = list()
            import random
            if self.failover_nodes_different_zone:
                for zone in nodes_in_zone:
                    node = random.sample(nodes_in_zone[zone], 1)[0]
                    if node != self.cluster.master.ip and (len(nodes) < self.nodes_failover):
                        nodes.append(node)
            elif self.failover_entire_zone:
                nodes = nodes_in_zone["Group 2"]
            elif self.failover_same_zone:
                # randomly choose nodes in the zone
                try:
                    nodes = random.sample(nodes_in_zone["Group 2"], self.nodes_failover)
                except:
                    nodes = nodes_in_zone["Group 2"]
            for server in nodes:
                for service in self.cluster.servers:
                    if server == service.ip:
                        failover_nodes.append(service)
                        break
        if not failover_nodes:
            failover_nodes = self.cluster.servers[:self.nodes_init][-self.nodes_failover:]
        return failover_nodes

    def validate_rate_limiting_after_rebalance(self):
        """
        Validate rate limiting stats after rebalance operation.
        """
        if self.throttling_helper.is_rate_limiting_enabled(self.input):
            throttle_stats_after = self.throttling_helper.get_throttle_stats(self.bucket.name)
            self.throttling_helper.log_throttle_stats_comparison(
                self.bucket.name, "Post-rebalance", throttle_stats_after)

            # Rebalance operations should not be throttled
            self.assertTrue(
                self.throttling_helper.verify_no_client_throttling_during_operation(
                    self.bucket.name, self.throttle_stats_before, throttle_stats_after),
                "Internal rebalance operations were unexpectedly throttled")

    def load_collections_with_rebalance(self, rebalance_operation):
        tasks = (None, None)
        rebalance = None

        # Capture throttle stats before rebalance
        if self.throttling_helper.is_rate_limiting_enabled(self.input):
            self.throttle_stats_before = self.throttling_helper.get_throttle_stats(self.bucket.name)
            self.throttling_helper.log_throttle_stats_comparison(
                self.bucket.name, "Pre-rebalance", self.throttle_stats_before)

        self.log.info("Doing collection data load {0} {1}".format(self.data_load_stage, rebalance_operation))
        if self.data_load_stage == "before":
            if self.data_load_type == "async":
                tasks = self.async_data_load()
            else:
                self.sync_data_load()
        if int(self.dgm) < 100:
            self.load_to_dgm()
        if self.N1ql_txn:
            self.setup_N1ql_txn()
        if self.num_zone > 1:
            self.shuffle_nodes_between_zones_and_rebalance()
            self.cluster_util.print_cluster_stats(self.cluster)
        if rebalance_operation == "rebalance_in":
            rebalance = self.rebalance_operation(rebalance_operation="rebalance_in",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 add_nodes=self.cluster.servers[
                                                           self.nodes_init:self.nodes_init + self.nodes_in],
                                                 tasks=tasks)

        elif rebalance_operation == "rebalance_out":
            rebalance = self.rebalance_operation(rebalance_operation="rebalance_out",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 remove_nodes=self.cluster.servers[:self.nodes_init][-self.nodes_out:],
                                                 tasks=tasks)
        elif rebalance_operation == "swap_rebalance":
            rebalance = self.rebalance_operation(rebalance_operation="swap_rebalance",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 add_nodes=self.cluster.servers[
                                                           self.nodes_init:self.nodes_init + self.nodes_swap],
                                                 remove_nodes=self.cluster.servers[:self.nodes_init][-self.nodes_swap:],
                                                 tasks=tasks)
        elif rebalance_operation == "rebalance_in_out":
            rebalance = self.rebalance_operation(rebalance_operation="rebalance_in_out",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 add_nodes=self.cluster.servers[
                                                           self.nodes_init:self.nodes_init + self.nodes_in],
                                                 remove_nodes=self.cluster.servers[:self.nodes_init][-self.nodes_out:],
                                                 tasks=tasks)
        elif rebalance_operation == "graceful_failover_rebalance_out":
            failover_nodes = self.get_failover_nodes()
            rebalance = self.rebalance_operation(rebalance_operation="graceful_failover_rebalance_out",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 failover_nodes=failover_nodes,
                                                 tasks=tasks)
        elif rebalance_operation == "hard_failover_rebalance_out":
            failover_nodes = self.get_failover_nodes()
            rebalance = self.rebalance_operation(rebalance_operation="hard_failover_rebalance_out",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 failover_nodes=failover_nodes,
                                                 tasks=tasks)
        elif rebalance_operation == "graceful_failover_recovery":
            failover_nodes = self.get_failover_nodes()
            rebalance = self.rebalance_operation(rebalance_operation="graceful_failover_recovery",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 failover_nodes=failover_nodes,
                                                 tasks=tasks)
        elif rebalance_operation == "hard_failover_recovery":
            failover_nodes = self.get_failover_nodes()
            rebalance = self.rebalance_operation(rebalance_operation="hard_failover_recovery",
                                                 known_nodes=self.cluster.servers[:self.nodes_init],
                                                 failover_nodes=failover_nodes,
                                                 tasks=tasks)
        elif rebalance_operation == "forced_hard_failover_rebalance_out":
            failover_nodes = self.get_failover_nodes()
            rebalance = self.forced_failover_operation(known_nodes=self.cluster.servers[:self.nodes_init],
                                                       failover_nodes=failover_nodes)
        if self.N1ql_txn:
            self.execute_N1qltxn()
        # Updating collection maxTTL value during rebalance
        if self.update_max_ttl:
            if self.spec_name == "multi_bucket.buckets_for_rebalance_tests_with_ttl_large" or \
                self.spec_name == "multi_bucket.buckets_all_membase_for_rebalance_tests_with_ttl_large":
                new_ttl = 300
            else:
                new_ttl = 100000
            self.sleep(25, "Wait before updating ttl")
            for bucket in self.cluster.buckets:
                self.bucket_util.update_ttl_for_collections(self.cluster, bucket, ttl_value=new_ttl)
                self.sleep(10, "Wait for a few seconds before starting data load")

        if self.data_load_stage == "during":
            if self.data_load_type == "async":
                tasks = self.async_data_load()
            else:
                self.sync_data_load()
        if not self.warmup:
            if not self.fusion_test:
                self.wait_for_rebalance_to_complete(rebalance)
            else:
                nodes_to_monitor = rebalance
                self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
                self.monitor_active_guest_volumes()

        if self.data_load_stage == "during" or self.data_load_stage == "before":
            if self.data_load_type == "async":
                # for failover + before + async, wait_for_async_data_load_to_complete is already done
                if self.data_load_stage == "before" and rebalance_operation in self.failover_ops:
                    pass
                else:
                    self.wait_for_async_data_load_to_complete(tasks[0])
                    CollectionBase.wait_for_cont_doc_load_to_complete(
                        self, tasks[1])
            self.data_validation_collection()
        # "after" verifies once its load is done (below): setUp loads before
        # enabling continuous backup, so till then nothing is logged
        if self.continuous_backup_enabled and self.data_load_stage != "after":
            self._verify_continuous_backup_restore()
        if self.num_zone > 1:
            self.check_balanced_attribute()
            if self.add_zone > 0:
                for i in range(self.add_zone):
                    self.num_zone += 1
                    if self.add_new_nodes_to_zone:
                        self.add_nodes_to_new_zone()
                    else:
                        self.shuffle_nodes_between_zones_and_rebalance(load_data=True)
                        self.cluster_util.print_cluster_stats(self.cluster)
            if self.remove_zone > 0:
                for i in range(self.remove_zone):
                    self.num_zone -= 1
                    if self.num_zone > 0:
                        self.shuffle_nodes_between_zones_and_rebalance(load_data=True)
                        self.cluster_util.print_cluster_stats(self.cluster)
            self.shuffle_nodes_between_zones_and_rebalance()
            self.cluster_util.print_cluster_stats(self.cluster)
        if self.data_load_stage == "after":
            self.sync_data_load()
            self.data_validation_collection()
            if self.continuous_backup_enabled:
                self._verify_continuous_backup_restore()
        if self.N1ql_txn:
            self.validate_N1qltxn_data()
        if self.continous_update_replica:
            self.update_replica_and_validate_vbuckets()
        if self.input.param("test_oso_backfill", False):
            CollectionBase.recreate_indexes_on_each_collection(self, 1)

        # Validate rate limiting after rebalance
        self.validate_rate_limiting_after_rebalance()

    def _verify_continuous_backup_restore(self):
        """PITR-restore every bucket after the rebalance and check counts.

        Needs a write since continuous backup was enabled: with none, cbcontbk
        has no log (info: missing_vbuckets = all vBuckets) and nothing to
        restore past the base backup."""
        self.log.info("Verifying backup and restore after rebalance")
        self.cont_backup_util.verify_backup_and_restore(
            self.bucket_util, self.cluster, self.cluster.buckets,
            backup_archive_dir=self.backup_archive_dir,
            backup_repo_name=self.backup_repo_name,
            continuous_backup_location=self.continuous_backup_location,
            continuous_backup_interval=self.continuous_backup_interval,
            obj_staging_dir=self.obj_staging_dir_cont_bkp)

    def test_data_load_collections_with_rebalance_in(self):
        self.load_collections_with_rebalance(rebalance_operation="rebalance_in")

    def test_data_load_collections_with_rebalance_out(self):
        self.load_collections_with_rebalance(rebalance_operation="rebalance_out")

    def test_data_load_collections_with_swap_rebalance(self):
        self.load_collections_with_rebalance(rebalance_operation="swap_rebalance")

    def test_data_load_collections_with_rebalance_in_out(self):
        self.load_collections_with_rebalance(rebalance_operation="rebalance_in_out")

    def test_data_load_collections_with_graceful_failover_rebalance_out(self):
        self.load_collections_with_rebalance(rebalance_operation="graceful_failover_rebalance_out")

    def test_data_load_collections_with_hard_failover_rebalance_out(self):
        self.load_collections_with_rebalance(rebalance_operation="hard_failover_rebalance_out")

    def test_data_load_collections_with_graceful_failover_recovery(self):
        self.load_collections_with_rebalance(rebalance_operation="graceful_failover_recovery")

    def test_data_load_collections_with_hard_failover_recovery(self):
        self.load_collections_with_rebalance(rebalance_operation="hard_failover_recovery")

    def test_data_load_collections_with_forced_hard_failover_rebalance_out(self):
        self.load_collections_with_rebalance(rebalance_operation="forced_hard_failover_rebalance_out")

    def test_rebalance_cycles(self):
        """
        Do rebalance in and out in loop for a couple of cycles
        """
        self.cycles = self.input.param("cycles", 4)
        self.bulk_api_crud = self.input.param("bulk_api_crud", False)
        for cycle in range(self.cycles):
            self.log.info("Cycle {0}".format(cycle))

            add_nodes = self.cluster.servers[
                        self.nodes_init:self.nodes_init + self.nodes_in]
            operation = self.task.async_rebalance(
                self.cluster, add_nodes, [],
                retry_get_process_num=self.retry_get_process_num)
            tasks = self.async_data_load()
            if self.bulk_api_crud:
                self.bulk_api_load(self.bucket.name)
            self.wait_for_rebalance_to_complete(operation)
            self.wait_for_async_data_load_to_complete(tasks[0])
            CollectionBase.wait_for_cont_doc_load_to_complete(self, tasks[1])
            self.data_validation_collection()

            known_nodes = self.cluster.servers[:self.nodes_init + self.nodes_in]
            # known_nodes[-self.nodes_in:] silently returns the WHOLE list
            # when nodes_in=0 (Python's -0 == 0, so this is [0:], not "last
            # zero elements"), attempting to rebalance out every node in the
            # cluster -- ns_server rejects that with a 400.
            remove_nodes = known_nodes[-self.nodes_in:] if self.nodes_in else []
            operation = self.task.async_rebalance(
                self.cluster, [], remove_nodes,
                retry_get_process_num=self.retry_get_process_num)
            tasks = self.async_data_load()
            if self.bulk_api_crud:
                self.bulk_api_load(self.bucket.name)
            self.wait_for_rebalance_to_complete(operation)
            self.wait_for_async_data_load_to_complete(tasks[0])
            CollectionBase.wait_for_cont_doc_load_to_complete(self, tasks[1])
            self.data_validation_collection()

    def test_swap_rebalance_cycles(self):
        """
        Do swap rebalance in loop for a couple of cycles
        """
        self.cycles = self.input.param("cycles", 4)
        self.bulk_api_crud = self.input.param("bulk_api_crud", False)
        known_nodes = self.cluster.servers[:self.nodes_init]
        unknown_nodes = self.cluster.servers[self.nodes_init:]
        for cycle in range(self.cycles):
            self.log.info("Cycle {0}".format(cycle))

            add_nodes = unknown_nodes[:self.nodes_swap]
            remove_nodes = known_nodes[-self.nodes_swap:]
            operation = self.task.async_rebalance(
                self.cluster, add_nodes, remove_nodes,
                check_vbucket_shuffling=False,
                retry_get_process_num=self.retry_get_process_num)
            tasks = self.async_data_load()
            for node in add_nodes:
                known_nodes.append(node)
                unknown_nodes.remove(node)
            for node in remove_nodes:
                unknown_nodes.append(node)
                known_nodes.remove(node)
            if self.bulk_api_crud:
                self.bulk_api_load(self.bucket.name)
            self.wait_for_rebalance_to_complete(operation)
            self.wait_for_async_data_load_to_complete(tasks[0])
            CollectionBase.wait_for_cont_doc_load_to_complete(self, tasks[1])
            self.data_validation_collection()

    def test_Orchestrator_Node_failover(self):
        """
        Failover orchestrator node and remove it and rebalance-in it back
        Repeats the above for a couple of cycles
        """
        self.graceful = self.input.param("graceful", False)
        self.cycles = self.input.param("cycles", 4)
        self.nodes_in_cluster = self.cluster.servers[:self.nodes_init]
        for cycle in range(self.cycles):
            self.log.info("Cycle {0}".format(cycle))
            _, content = self.cluster_util.find_orchestrator(self.cluster)
            orchestrator_node_ip = content.split("@")[1]
            failover_nodes = list()
            for server in self.nodes_in_cluster:
                if server.ip == orchestrator_node_ip:
                    failover_nodes.append(server)
                    self.nodes_in_cluster.remove(server)
                    break
            self.cluster.master = self.nodes_in_cluster[0]
            self.log.info("Failing over node(s): {0}".format(failover_nodes))
            result = self.task.failover(self.cluster,
                                        failover_nodes=failover_nodes,
                                        graceful=self.graceful)
            self.assertTrue(result, "Failover failed")

            rebalance_task = self.task.async_rebalance(
                self.cluster, [], [],
                retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)

            # Set self.cluster.master to new orchestrator
            _, content = self.cluster_util.find_orchestrator(self.cluster)
            orchestrator_node_ip = content.split("@")[1]
            for server in self.nodes_in_cluster:
                if server.ip == orchestrator_node_ip:
                    self.cluster.master = server
                    break

            # Rebalance-in back the node
            rebalance_task = self.task.async_rebalance(
                self.cluster, failover_nodes, [],
                retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
            for node in failover_nodes:
                self.nodes_in_cluster.append(node)

    def test_MB_50868(self):
        """
        1. setup cluster of 1 node containing 2 buckets
        2. Issue command to add test condition to fail rebalance on a particular bucket
        3. Add a node and rebalance => should fail
        4. Issue command to remove the test condition
        5. Rebalance the cluster => should pass
        """

        test_condition = "fail_bucket_rebalance_at_bucket"
        bucket_name = self.cluster.buckets[0].name

        shell = RemoteMachineShellConnection(self.cluster.master)
        shell.enable_diag_eval_on_non_local_hosts()
        shell.disconnect()

        status, content = self.rest.testconditions_set(
            '{{{0},"{1}"}}, fail'.format(test_condition, bucket_name))
        self.assertTrue(status,
                        "Error occurred while adding the test condition: %s"
                        % content)

        try:
            add_nodes = self.cluster.servers[
                self.nodes_init:self.nodes_init + 1]
            operation = self.task.rebalance(
                self.cluster, add_nodes, [],
                retry_get_process_num=self.retry_get_process_num)
            if operation:
                self.fail("Rebalance should have failed "
                          "because of the test condition")
            self.log.info("Rebalance failed as expected")
        finally:
            status, content = self.rest.testconditions_delete(test_condition)
            self.assertTrue(
                status,
                "Error occurred while removing the test condition: %s"
                % content)

        operation = self.task.rebalance(self.cluster, [], [],
                                        retry_get_process_num=self.retry_get_process_num)
        if operation:
            self.log.info("Rebalance completed as expected")
        else:
            self.fail("Rebalance failed")
