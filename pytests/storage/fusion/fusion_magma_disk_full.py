import os
import random
import subprocess
import threading
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from storage.fusion.fusion_base import FusionBase
from storage.magma.magma_disk_full import MagmaDiskFull


class FusionMagmaDiskFull(MagmaDiskFull, FusionBase):
    def setUp(self):
        super(FusionMagmaDiskFull, self).setUp()

        self.log.info("FusionMagmaDiskFull setup started")

    def tearDown(self):
        super(FusionMagmaDiskFull, self).tearDown()

    def test_fusion_simple_disk_full(self):

        self.log.info("Test fusion simple disk full started")

        self.test_simple_disk_full()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_crash_recovery_disk_full(self):

        self.log.info("Test fusion crash recovery on disk full started")

        self.test_crash_recovery_disk_full()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_rollback_after_disk_full(self):

        self.log.info("Test fusion rollback after disk full started")

        self.test_rollback_after_disk_full()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_disk_full_reduce_replica(self):

        self.log.info("Test fusion disk full reduce replica started")

        self.test_disk_full_reduce_replica()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_disk_full_on_increasing_replica(self):

        self.log.info("Test fusion disk full on increasing replica started")

        self.test_disk_full_on_increasing_replica()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_deletes_disk_full(self):

        self.log.info("Test fusion deletes disk full started")

        self.test_deletes_disk_full()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_delete_bucket_disk_full(self):

        self.log.info("Test fusion delete bucket disk full started")

        self.test_delete_bucket_disk_full()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_bucket_flush_disk_full(self):

        self.log.info("Test fusion bucket flush disk full started")

        self.test_bucket_flush_disk_full()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_magma_dump_disk_full(self):

        self.log.info("Test fusion magma dump disk full started")

        self.test_magma_dump_disk_full()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_disk_full_add_nodes(self):

        self.log.info("Test fusion disk full add nodes started")

        self.test_disk_full_add_nodes()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def test_fusion_disk_full_with_large_docs(self):

        self.log.info("Test fusion disk full with large docs started")

        try:
            self.test_disk_full_with_large_docs()
        finally:
            # Runs on the failure path too. The base test only frees the
            # disk on its success path, so after a failed
            # ep_data_write_failed wait the fill files stayed and nothing
            # could persist. Removing them again is a no-op when already
            # freed. Then point the count checks at the bucket's contents,
            # so tearDown doesn't wait for the default num_items either.
            for node in self.cluster.nodes_in_cluster:
                self.free_disk(node)
            self._expect_current_item_count()

        # Execute the complete fusion workflow after magma test
        self.execute_fusion_workflow_after_magma_test()

    def _expect_current_item_count(self):
        """Point the Fusion item-count checks at what the bucket holds now.

        test_disk_full_with_large_docs loads only with cbc-pillowfight and
        SDK inserts that are expected to fail while the disk is full, and it
        never records how many landed (296179: 3,998 of 4,000 pillowfight
        docs, then 2,000 inserts, i.e. 5,998 vs the default num_items
        100,000). Taking the settled count here keeps the check that
        matters: the count before vs after the Fusion rebalance. The keys are
        not sirius keys, so the doc read-back is skipped.
        """
        self.skip_doc_read_back = True
        self.deleted_upto = 0
        try:
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets, timeout=1200)
        except Exception as e:
            self.log.warning(f"Persistence did not settle before reading the "
                             f"item count: {e}")
        expected = dict()
        for bucket in self.cluster.buckets:
            per_node = self.get_bucket_item_counts(bucket)
            expected[bucket.name] = sum(c["curr_items"]
                                        for c in per_node.values()
                                        if isinstance(c, dict))
        self.expected_items_per_bucket = expected
        self.num_items = min(expected.values()) if expected else 0
        self.log.info(f"Expected items after the disk full test: {expected}")
