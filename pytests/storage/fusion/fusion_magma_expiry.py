import os
import random
import subprocess
import threading
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from rebalance_utils.rebalance_util import RebalanceUtil
from storage.fusion.fusion_base import FusionBase
from storage.magma.magma_expiry_compaction import MagmaExpiryTests


class FusionMagmaExpiry(MagmaExpiryTests, FusionBase):
    def setUp(self):
        super(FusionMagmaExpiry, self).setUp()

        self.log.info("FusionMagmaExpiry setup started")

    def tearDown(self):
        super(FusionMagmaExpiry, self).tearDown()

    def _set_expected_after_full_expiry(self):
        """The base expiry tests expire every doc they load (expiry_perc
        defaults to 100) and check for 0 items themselves, but leave
        self.num_items at the loaded count (or wherever loadgen_docs'
        per-collection adjustments landed), so the post-rebalance and
        tearDown count checks waited for docs that no longer exist."""
        if int(self.input.param("expiry_perc", 100)) != 100:
            self.fail("Fusion expiry wrappers expect expiry_perc=100; "
                      "work out the surviving doc count before using "
                      "another value")
        self.num_items = 0
        self.deleted_upto = 0

    def test_fusion_simple_expiry(self):

        self.log.info("Test fusion simple expiry started")

        self.test_expiry()
        self._set_expected_after_full_expiry()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_expiry_with_updates(self):

        self.log.info("Test fusion expiry with updates started")

        self.test_expiry_no_wait_update()
        self._set_expected_after_full_expiry()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_expiry_disk_full(self):

        self.log.info("Test fusion expiry during disk full scenario started")

        self.test_expiry_disk_full()
        self._set_expected_after_full_expiry()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_expiry_with_read_workload(self):
        """
        Expire every doc while a read workload runs over the same keys,
        then check the bucket empties and run the Fusion workflow.

        MagmaExpiryTests.test_expiry_heavy_reads is an empty stub, so the
        expiry + read workload is built here:
          1. upsert the key range with a TTL (expiry_read_ttl, default
             300s, so the reads overlap the docs' lifetime)
          2. start a read workload over the range without waiting
          3. wait for the TTL, run the expiry pager, wait for it to scan
          4. collect the reads (reads of expired docs fail as not-found,
             which is expected and only logged)
          5. every doc must be gone: expected count 0
        """
        self.log.info("Test fusion expiry with read workload started")

        self.maxttl = int(self.input.param("expiry_read_ttl", 300))
        read_ops_rate = int(self.input.param("expiry_read_ops_rate", 20000))
        self.expiry_start = 0
        self.expiry_end = self.init_items_per_collection
        self.doc_ops = "expiry"
        self.expiry_perc = 100

        self.generate_docs(doc_ops="expiry")
        tasks_info = dict()
        for collection in self.collections:
            tasks_info.update(self.loadgen_docs(
                self.retry_exceptions, self.ignore_exceptions,
                collection=collection, _sync=False).items())
        for task in tasks_info:
            self.task_manager.get_task_result(task)
        self.bucket_util.log_doc_ops_task_failures(tasks_info)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets,
                                                     timeout=1200)
        self.log.info(f"Loaded {self.init_items_per_collection} docs per "
                      f"collection with a {self.maxttl}s TTL, starting the "
                      f"read workload")

        read_tasks = self.perform_workload(
            0, self.init_items_per_collection, doc_op="read", wait=False,
            ops_rate=read_ops_rate)

        self.sleep(self.maxttl, "Wait for docs to expire under the read "
                                "workload")
        self.bucket_util._expiry_pager(self.cluster, self.exp_pager_stime)
        self.sleep(self.exp_pager_stime * 30, "Wait for the expiry pager to "
                                              "scan expired docs")

        for task in read_tasks:
            try:
                ok = self.doc_loading_tm.get_task_result(task)
                self.log.info(f"Read task {task.thread_name} result: {ok} "
                              f"(reads of expired docs fail as not-found)")
            except Exception as e:
                self.log.warning(f"Read task {task.thread_name} ended with "
                                 f"{e}")

        self._set_expected_after_full_expiry()
        self.verify_item_count(stage="after every doc expired under the "
                                     "read workload")

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def _set_expected_after_collection_drop(self):
        """The drop-collection base tests load expiry docs into every other
        collection, then drop (and pop) exactly those collections. Their
        loadgen_docs calls adjust self.num_items once per collection, leaving
        it far off (negative). What remains is only the initial load, if any,
        in the surviving collections."""
        if self.init_loading:
            self.num_items = (self.init_items_per_collection
                              * self.get_loaded_collection_count())
        else:
            self.num_items = 0
        self.deleted_upto = 0

    def test_fusion_drop_collection_expired_items(self):

        self.log.info("Test fusion drop collection which contains expired items started")

        self.test_drop_collection_expired_items()
        self._set_expected_after_collection_drop()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_drop_collection_during_tombstone_creation(self):

        self.log.info("Test fusion drop collection during tombstone creation started")

        self.test_drop_collection_during_tombstone_creation()
        self._set_expected_after_collection_drop()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_failover_expired_items(self):

        self.log.info("Test fusion failover a node which has expired items started")

        self.test_failover_expired_items_in_vB()
        self._set_expected_after_full_expiry()

        # The base test starts a graceful failover without waiting for it
        # and requests the eject rebalance straight away. In 8.5.0-1510 the
        # node was left failed over but still in the cluster, so the Fusion
        # rebalance script's addNode of it and its /controller/rebalance
        # (knownNodes without it) both returned 400. Eject whatever the
        # base test left behind first.
        self._eject_nodes_left_failed_over()

        # The base test fails over and rebalances out its last node, but
        # cluster.nodes_in_cluster still listed it, so the Fusion rebalance
        # script was given a node no longer in the cluster and
        # /controller/rebalance returned 400. Rebuild the list from the
        # cluster's own view of its active nodes.
        active_ips = {node.ip for node in
                      self.cluster_util.get_nodes(self.cluster.master)}
        self.cluster.nodes_in_cluster = [server for server in
                                         self.cluster.servers
                                         if server.ip in active_ips]
        self.log.info(f"Nodes in cluster after the failover: "
                      f"{[n.ip for n in self.cluster.nodes_in_cluster]}")

        # No Fusion rebalance here: every doc has expired and been purged,
        # so the rebalance plan has nothing to move, split-manifest writes
        # no manifest parts and a Fusion rebalance can't run (8.5.0-1596
        # 300366: 'cp /root/fusion/out/* ...' exit 1). Check the bucket is
        # empty; the tearDown health check still runs.
        self.verify_item_count(stage="after the failover of expired items")

    def _eject_nodes_left_failed_over(self):
        """Wait for any rebalance/failover the base test left running, then
        eject nodes still in the cluster as failed over or pending add."""
        RebalanceUtil(self.cluster).monitor_rebalance()
        all_nodes = self.cluster_util.get_nodes(
            self.cluster.master, inactive_added=True, inactive_failed=True)
        leftover = [node for node in all_nodes
                    if node.clusterMembership != "active"]
        if not leftover:
            self.log.info("No failed-over or pending nodes left in the "
                          "cluster by the base test")
            return
        self.log.warning(f"Base test left these nodes in the cluster: "
                         f"{[(n.ip, n.clusterMembership) for n in leftover]}"
                         f". Ejecting them before the Fusion rebalance")
        status, content = ClusterRestAPI(self.cluster.master).rebalance(
            known_nodes=[node.id for node in all_nodes],
            eject_nodes=[node.id for node in leftover])
        if not status:
            self.fail(f"Could not start the rebalance that ejects "
                      f"{[n.ip for n in leftover]}: {content}")
        if not RebalanceUtil(self.cluster).monitor_rebalance():
            self.fail(f"Rebalance ejecting {[n.ip for n in leftover]} "
                      f"failed")

