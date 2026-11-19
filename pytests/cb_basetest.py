import traceback
import unittest
from collections import OrderedDict
from datetime import datetime

import global_vars
from BucketLib.bucket import Bucket
from cb_constants import CbServer
from Jython_tasks.task_manager import TaskManager
from SystemEventLogLib.Events import Event, EventHelper
from SystemEventLogLib.data_service_events import DataServiceEvents
from TestInput import TestInputSingleton
from constants.sdk_constants.java_client import SDKConstants
from common_lib import sleep, IDENTIFIER_TOKEN
from couchbase_helper.cluster import ServerTasks
from global_vars import logger
from node_utils.node_ready_functions import NodeUtils
from sirius_client_framework.sirius_client import SiriusClient
from sirius_client_framework.sirius_setup import SiriusSetup
from test_summary import TestSummary


class CouchbaseBaseTest(unittest.TestCase):
    def setUp(self):
        self.input = TestInputSingleton.input

        # Framework level params
        self.log_level = self.input.param("log_level", "info").upper()
        self.infra_log_level = self.input.param("infra_log_level",
                                                "error").upper()
        self.test_timeout = self.input.param("test_timeout", 3600)
        self.thread_to_use = self.input.param("threads_to_use", 60)
        self.case_number = self.input.param("case_number", 0)

        self.skip_teardown_cleanup = self.input.param("skip_teardown_cleanup",
                                                      False)
        # End of Framework params

        # Cluster level params
        self.cb_clusters = OrderedDict()
        self.data_service_rate_limiting = \
            self.input.param("data_service_rate_limiting", False)
        # End of cluster params

        # Bucket specific params
        self.bucket_type = self.input.param("bucket_type",
                                            Bucket.Type.MEMBASE)
        self.bucket_ttl = self.input.param("bucket_ttl", 0)
        self.bucket_size = self.input.param("bucket_size", None)
        self.bucket_width = self.input.param("bucket_width", None)
        self.bucket_weight = self.input.param("bucket_weight", None)
        self.bucket_conflict_resolution_type = \
            self.input.param("bucket_conflict_resolution",
                             Bucket.ConflictResolution.SEQ_NO)
        self.flush_enabled = self.input.param("flushEnabled",
                                              Bucket.FlushBucket.DISABLED)
        self.bucket_time_sync = self.input.param("bucket_time_sync", False)
        self.standard_buckets = self.input.param("standard_buckets", 1)
        self.num_replicas = self.input.param("replicas",
                                             Bucket.ReplicaNum.ONE)
        self.bucket_durability_level = self.input.param(
            "bucket_durability", SDKConstants.DurabilityLevel.NONE).upper()
        self.active_resident_threshold = \
            int(self.input.param("active_resident_threshold", 100))
        self.compression_mode = \
            self.input.param("compression_mode",
                             Bucket.CompressionMode.PASSIVE)
        self.bucket_storage = \
            self.input.param("bucket_storage",
                             Bucket.StorageBackend.magma)
        self.bucket_rank = self.input.param("bucket_rank", None)
        self.bucket_eviction_policy = \
            self.input.param("bucket_eviction_policy", None)

        self.scope_name = self.input.param("scope", CbServer.default_scope)
        self.collection_name = self.input.param("collection",
                                                CbServer.default_collection)
        self.bucket_purge_interval = self.input.param("bucket_purge_interval",
                                                      1)
        self.bucket_durability_level = getattr(Bucket.DurabilityMinLevel,
                                               self.bucket_durability_level)
        self.oso_dcp_backfill = self.input.param("oso_dcp_backfill", None)
        self.bucket_collection_history_retention_default = \
            self.input.param("default_history_retention_for_collections", None)
        self.bucket_dedup_retention_seconds = \
            self.input.param("bucket_history_retention_seconds", None)
        self.bucket_dedup_retention_bytes = \
            self.input.param("bucket_history_retention_bytes", None)
        self.magma_key_tree_data_block_size = \
            self.input.param("magma_key_tree_data_block_size", None)
        self.magma_seq_tree_data_block_size = \
            self.input.param("magma_seq_tree_data_block_size", None)
        self.durability_impossible_fallback = \
            self.input.param("durability_impossible_fallback", None)

        if self.bucket_type == Bucket.Type.EPHEMERAL:
            # Ephemeral + Eviction Policy not set explicitly
            if self.bucket_eviction_policy is None:
                self.bucket_eviction_policy = Bucket.EvictionPolicy.NO_EVICTION
        elif self.bucket_storage == Bucket.StorageBackend.magma:
            # Magma bucket + Eviction Policy not set explicitly
            if self.bucket_eviction_policy is None:
                self.bucket_eviction_policy = \
                    Bucket.EvictionPolicy.FULL_EVICTION
        elif self.bucket_storage == Bucket.StorageBackend.couchstore:
            # Couchstore bucket + Eviction Policy not set explicitly
            if self.bucket_eviction_policy is None:
                self.bucket_eviction_policy = Bucket.EvictionPolicy.VALUE_ONLY
        self.bucket_throttle_hard_limit = \
            self.input.param("bucket_throttle_hard_limit", None)
        self.bucket_throttle_reserved = \
            self.input.param("bucket_throttle_reserved", None)
        # POC-NOTE (remove later)
        # WHY: these were read only in onPrem_basetestcase, but tests (eg
        #      basic_ops.setUp) and create_bucket() below need them on
        #      Capella too
        # CAME FROM: moved from OnPremBaseTest.setUp (same names/defaults)
        self.skip_setup_cleanup = self.input.param("skip_setup_cleanup", False)
        self.vbuckets = self.input.param("vbuckets", None)
        self.bucket_replica_index = self.input.param("bucket_replica_index", 1)
        self.bucket_num_vb = self.input.param("bucket_num_vb", None)
        # End of bucket params

        # Doc specific params
        self.doc_ops = self.input.param("doc_ops", None)
        self.key = self.input.param("key", "docs")
        self.key_size = self.input.param("key_size", 20)
        self.doc_size = self.input.param("doc_size", 256)
        self.sub_doc_size = self.input.param("sub_doc_size", 10)
        self.doc_type = self.input.param("doc_type", "json")
        self.num_items = self.input.param("num_items", 100000)
        self.target_vbucket = self.input.param("target_vbucket", None)
        self.maxttl = self.input.param("maxttl", 0)
        self.random_exp = self.input.param("random_exp", False)
        self.randomize_doc_size = self.input.param("randomize_doc_size", False)
        self.randomize_value = self.input.param("randomize_value", False)
        self.rev_write = self.input.param("rev_write", False)
        self.rev_read = self.input.param("rev_read", False)
        self.rev_update = self.input.param("rev_update", False)
        self.rev_del = self.input.param("rev_del", False)
        self.random_key = self.input.param("random_key", False)
        self.mix_key_size = self.input.param("mix_key_size", False)
        self.load_collections_exponentially = \
            self.input.param("load_collections_exponentially", False)
        # Vector Dataload Params
        self.vector = self.input.param("vector", False)
        self.model = \
            self.input.param("model", "sentence-transformers/all-MiniLM-L6-v2")
        self.mockVector = self.input.param("mockVector", False)
        self.dim = self.input.param("dim", 384)
        self.fts_index_type = self.input.param("fts_index_type", "vector")
        self.base64 = self.input.param("base64", False)
        self.xattr = self.input.param("xattr", False)
        self.esClient = None
        self.mutate = self.input.param("mutate", 0)
        # End of doc specific parameters

        # Transactions parameters
        self.binary_transactions = \
            self.input.param("binary_transactions", False)
        self.transaction_timeout = self.input.param("transaction_timeout", 100)
        self.transaction_commit = self.input.param("transaction_commit", True)
        self.transaction_durability_level = \
            self.input.param("transaction_durability", "")
        self.update_count = self.input.param("update_count", 1)
        self.sync = self.input.param("sync", True)
        self.default_bucket = self.input.param("default_bucket", True)
        self.num_buckets = self.input.param("num_buckets", 0)
        self.atomicity = self.input.param("atomicity", False)
        # end of transaction parameters

        # Client specific params
        self.sdk_client_type = self.input.param("sdk_client_type", "java")
        self.replicate_to = self.input.param("replicate_to", 0)
        self.persist_to = self.input.param("persist_to", 0)
        self.sdk_retries = self.input.param("sdk_retries", 5)
        self.sdk_timeout = self.input.param("sdk_timeout", 5)
        self.time_unit = self.input.param("time_unit", "seconds")
        self.durability_level = self.input.param("durability", "NONE").upper()
        self.validate_bucket_ranking = \
            self.input.param("validate_bucket_ranking", True)
        self.sdk_client_pool = self.input.param("sdk_client_pool", False)
        self.sdk_pool_capacity = self.input.param("sdk_pool_capacity", 1)
        # Client compression settings
        self.sdk_compression = self.input.param("sdk_compression", None)
        compression_min_ratio = self.input.param("min_ratio", None)
        compression_min_size = self.input.param("min_size", None)
        if type(self.sdk_compression) is bool:
            self.sdk_compression = {"enabled": self.sdk_compression}
            if compression_min_size:
                self.sdk_compression["minSize"] = compression_min_size
            if compression_min_ratio:
                self.sdk_compression["minRatio"] = compression_min_ratio

        # Doc Loader Params
        self.process_concurrency = self.input.param("process_concurrency", 20)
        self.batch_size = self.input.param("batch_size", 2000)
        self.dgm_batch = self.input.param("dgm_batch", 5000)
        self.ryow = self.input.param("ryow", False)
        self.check_persistence = self.input.param("check_persistence", False)
        self.ops_rate = self.input.param("ops_rate", 10000)
        self.sirius_url = self.input.param("sirius_url", None)
        self.load_docs_using = self.input.param("load_docs_using",
                                                "default_loader")
        # End of client specific parameters

        # initial number of items in the cluster
        self.services_init = self.input.param("services_init", None)
        self.nodes_init = self.input.param("nodes_init", 1)
        self.nodes_in = self.input.param("nodes_in", 0)
        self.nodes_out = self.input.param("nodes_out", 0)

        # variable for log collection using cbCollect
        self.get_cbcollect_info = self.input.param("get-cbcollect-info", False)

        # Initiate logging variables
        self.log = logger.get("test")
        self.infra_log = logger.get("infra")
        global_vars.system_event_logs = EventHelper()
        self.system_events = global_vars.system_event_logs

        # Configure loggers
        self.log.setLevel(self.log_level)
        self.infra_log.setLevel(self.infra_log_level)

        # Alias to the common sleep function
        self.sleep = sleep

        # Set Sirius URL if given in params
        # else the SiriusSetup still holds the default 'localhost:4000'
        if self.sirius_url:
            SiriusSetup.sirius_url = self.sirius_url

        # Support lib objects for testcase execution
        self.task_manager = TaskManager(max_workers=self.thread_to_use)
        self.task = ServerTasks(self.task_manager)
        self.node_utils = NodeUtils(self.task_manager)
        # End of library object creation
        if self.load_docs_using == "sirius_java_sdk":
            if not SiriusSetup.is_sirius_online(SiriusSetup.sirius_url):
                raise Exception("Sirius offline!")
            SiriusSetup.reset_java_loader_tasks(self.thread_to_use)

        # Variable for initializing the current (start of test) timestamp
        self.start_timestamp = datetime.now()

        self.test_failure = None
        self.summary = TestSummary(self.log)

    def tearDown(self):
        if self.load_docs_using == "sirius_go_sdk":
            self.log.info("Clearing Sirius meta_data")
            SiriusClient(self.sirius_url,
                         identifier_token=IDENTIFIER_TOKEN)\
                .clear_test_information()

    def log_setup_status(self, class_name, status, stage="setup"):
        self.log.info(
            "========= %s %s %s for test #%d %s ========="
            % (class_name, stage, status, self.case_number,
               self._testMethodName))

    def is_test_failed(self):
        """
        True if setUp or the test body has already failed or errored.

        Reads unittest's private _Outcome, whose shape changed in
        Python 3.11: up to 3.10 failures are kept in _outcome.errors as
        (test, exc_info) pairs; from 3.11 they are reported straight to
        _outcome.result. If that internal ever looks different again,
        log it and report "not failed" so tearDown still runs to the end.
        """
        outcome = getattr(self, "_outcome", None)
        if outcome is None:
            return False
        try:
            errors = getattr(outcome, "errors", None)
            if errors is not None:
                # Python <= 3.10
                return any(exc_info is not None for _, exc_info in errors)
            # Python >= 3.11 (a failed subTest is reported as a _SubTest
            # whose test_case is this test)
            result = outcome.result
            return any(
                test is self or getattr(test, "test_case", None) is self
                for test, _ in list(result.errors) + list(result.failures))
        except Exception as e:
            self.log.warning("Unable to determine whether %s failed: %s"
                             % (self._testMethodName, e))
            return False

    def handle_setup_exception(self, exception_obj):
        # Shutdown client pool in case of any error before failing
        for _, cluster in self.cb_clusters.items():
            if cluster.sdk_client_pool:
                cluster.sdk_client_pool.shutdown()
        # print the tracback of the failure
        traceback.print_exc()
        # Throw the exception so that the test will fail at setUp
        raise exception_obj

    def log_failure(self, message):
        self.log.error(message)
        self.summary.set_status("FAILED")
        if self.test_failure is None:
            self.test_failure = message

    def validate_test_failure(self):
        if self.test_failure is not None:
            self.fail(self.test_failure)

    def get_clusters(self):
        return [self.cb_clusters[name] for name in self.cb_clusters.keys()]

    # POC-NOTE (remove later)
    # WHY: tests call self.create_bucket(cluster) (23 files, eg basic_ops
    #      setUp). It existed only in on-prem ClusterSetup, so on Capella
    #      the test crashed in setUp. Moved here unchanged so both on-prem
    #      and Capella have the same one method
    # CAME FROM: test setUp -> self.create_bucket(self.cluster)
    # DOES: reads test params -> bucket_util.create_default_bucket(...)
    #      -> ... -> BucketHelper(master): on-prem node -> node REST,
    #      Capella node -> CapellaBucketHelper -> Capella API
    #      System event part only runs on-prem (test_start_time is set
    #      only by OnPremBaseTest.setUp)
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

    def get_task(self):
        return self.task

    def get_task_mgr(self):
        return self.task_manager

    def shutdown_task_manager(self):
        self.task_manager.abort_all_tasks()
        self.task_manager.shutdown()
        self.task.shutdown(force=True)
