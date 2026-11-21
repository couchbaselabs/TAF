"""
Continuous Backup Cluster Operations Tests
==========================================

Validates PITR (Point-in-Time Recovery) correctness across disruptive cluster
operations: rebalance, failover, quorum loss, and KV process restart.

Key principle for all tests:
  1. Capture timestamp T1 + item count C1 BEFORE the disruptive operation.
  2. Perform the cluster operation.
  3. Capture timestamp T2 + item count C2 AFTER the operation.
  4. PITR restore to T1 -> verify count == C1.
  5. PITR restore to T2 -> verify count == C2.

This is the critical gap not covered by the existing bucket_collections-based
conf files (collections_rebalance.conf, collections_quorum_loss.conf etc.),
which only confirm that backup *runs* alongside cluster operations — not that
PITR *correctness* is preserved across them.

Note: PITR is supported only on Magma buckets. All tests use
      bucket_spec=single_bucket.continuous_backup_tests which enforces Magma.
"""

import time

from BucketLib.bucket import Bucket
from backup_restore.continuous_backup.continuous_backup_base import ContinuousBackupBase
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.security.security_api import SecurityRestAPI
from collections_helper.collections_spec_constants import MetaCrudParams
from pytests.bucket_collections.collections_base import CollectionBase
from shell_util.remote_connection import RemoteMachineShellConnection


class ContinuousBackupClusterOpsTest(ContinuousBackupBase):
    """
    PITR correctness tests for cluster topology changes on Magma buckets.

    All tests inherit NFS setup, shell connection, backup manager, and
    continuous backup configuration from ContinuousBackupBase -> CollectionBase.
    """
    CONT_BACKUP_LOG = "/opt/couchbase/var/lib/couchbase/logs/cont_backup.log"

    def setUp(self):
        super(ContinuousBackupClusterOpsTest, self).setUp()
        # Nodes that must be added back in tearDown after a failover
        self._failed_over_nodes = []
        # Nodes cut off by an unsafe failover: hard-reset, not re-added
        self._unsafe_failed_over_nodes = []

    def tearDown(self):
        # Re-add any failed-over nodes so the cluster is clean for the next test
        if self._failed_over_nodes:
            self.log.info(
                f"tearDown: re-adding failed-over nodes: "
                f"{[n.ip for n in self._failed_over_nodes]}")
            try:
                rebalance = self.task.async_rebalance(
                    self.cluster, self._failed_over_nodes, [])
                self.task.jython_task_manager.get_task_result(rebalance)
            except Exception as e:
                self.log.error(f"tearDown: failed to re-add nodes: {e}")
        # Reset cut-off nodes the test didn't reach, or the next setUp fails
        # on them; its cleanup rebalances out any still failed over.
        if self._unsafe_failed_over_nodes:
            self.log.info(
                f"tearDown: hard-resetting nodes cut off by unsafe failover: "
                f"{[n.ip for n in self._unsafe_failed_over_nodes]}")
            for ip, error in self._hard_reset_nodes(
                    self._unsafe_failed_over_nodes):
                self.log.error(f"tearDown: could not reset {ip}: {error}")
        super(ContinuousBackupClusterOpsTest, self).tearDown()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _hard_reset_nodes(self, nodes):
        """
        Hard-reset nodes cut off by an unsafe failover, like
        CollectionsQuorumLoss.wipe_config_on_removed_nodes().

        They keep the old cluster's config (buckets, credentials) even after
        the rebalance-out, and the next setUp, which queries every node,
        fails on them (8.5.0-1443: GET /pools/default/buckets returns 500).

        :return: [(ip, error)] for nodes that could not be reset
        """
        failures = []
        for node in nodes:
            # What the cut-off node serves before the reset
            status, content = BucketRestApi(node).get_bucket_info()
            buckets = [bucket.get("name") for bucket in content] \
                if status and isinstance(content, list) else content
            self.log.info(f"{node.ip} before hard reset: GET "
                          f"/pools/default/buckets status={status}, "
                          f"buckets={buckets}")
            status, content = ClusterRestAPI(node).reset_node()
            if not status:
                failures.append((node.ip, f"hardResetNode: {content}"))
        for node in nodes:
            if not self.cluster_util.wait_for_ns_servers(node, 300):
                failures.append((node.ip, "ns_server not healthy after reset"))
                continue
            status, content = ClusterRestAPI(node).cluster_details()
            self.log.info(f"{node.ip} after hard reset: GET /pools/default "
                          f"status={status}, response={content}")
        return failures

    def _wait_for_rebalance(self, rebalance_task, timeout=900):
        """Block until a rebalance task completes; fail if it does not succeed."""
        self.task.jython_task_manager.get_task_result(rebalance_task)
        if not rebalance_task.result:
            self.fail("Rebalance operation failed")
        self.log.info("Rebalance completed successfully")

    def _get_spare_node(self):
        """Return a server not currently part of the cluster (for rebalance-in)."""
        in_cluster_ips = {n.ip for n in self.cluster.nodes_in_cluster}
        for server in self.cluster.servers:
            if server.ip not in in_cluster_ips:
                return server
        self.fail(
            "No spare nodes available for rebalance-in. "
            "Ensure the server pool has more nodes than nodes_init.")

    def _get_removable_kv_node(self):
        """Return a non-master KV node suitable for rebalance-out or failover."""
        for node in self.cluster.kv_nodes:
            if node.ip != self.cluster.master.ip:
                return node
        self.fail(
            "No removable KV node found "
            "(need at least 2 KV nodes; master cannot be removed).")

    def _create_restore_bucket(self, restore_bucket_name):
        """Create a fresh Magma bucket to use as a PITR restore target."""
        ram_quota = self.input.param("bucket_size", 100)
        self.bucket_util.create_default_bucket(
            self.cluster,
            bucket_name=restore_bucket_name,
            bucket_type=self.bucket_type,
            ram_quota=ram_quota,
            replica=self.num_replicas,
            storage=Bucket.StorageBackend.magma)

    def _delete_restore_bucket(self, restore_bucket_name):
        """Delete a restore bucket if it still exists."""
        bucket_obj = self.bucket_util.get_bucket_obj(
            self.cluster.buckets, restore_bucket_name)
        if bucket_obj:
            self.bucket_util.delete_bucket(self.cluster, bucket_obj)

    def _pitr_restore_to_new_bucket(self, restore_bucket_name, timestamp=None):
        """Restore the primary bucket to a new bucket at the given timestamp.
        timestamp=None restores everything cbcontbk has (the latest state).

        cbcontbk.restore() only logs failures and returns (output, error), so
        an unchecked call lets a failed/partial restore surface much later as
        a doc-count mismatch. Assert here with the cbcontbk output instead."""
        output, error = self.cont_bk_mgr.restore(
            self.backup_archive_dir, self.backup_repo_name,
            location=self.continuous_backup_location,
            temp_dir=self.restore_temp_dir,
            timestamp=timestamp,
            map_data=f"{self.bucket.name}={restore_bucket_name}",
            obj_staging_dir=self.obj_staging_dir_cont_bkp)
        self._assert_restore_succeeded(output, error, timestamp)

    def _load_data_and_get_count(self, mutation_num=0):
        """Load data from spec and return the resulting item count.

        Skips per-collection doc-count validation: these tests only care
        about the actual item count after loading (used as the PITR
        restore-target count), not whether it matches the spec's planned
        distribution -- a disruptive op (failover/quorum-loss) between loads
        can legitimately leave collections uneven.

        Returns a raw get_buckets_item_count() snapshot rather than blocking
        on _verify_doc_count(get_expected_total_num_items(...)) -- the latter
        was tried and reverted: it hard-fails if the live count never reaches
        the SDK-tracked "expected" total within its timeout, but an *unsafe*
        failover (quorum loss) legitimately sacrifices some unreplicated
        writes to restore availability, so actual can permanently fall short
        of expected there -- not a timing issue no amount of polling fixes.
        Observed in CI: expected=400000, actual=365600 after the full 300s
        timeout, on a load that runs right after an unsafe failover. Every
        caller in this file also either discards this return value or
        captures its own T1/T2/T3 count separately, so nothing depends on
        the stricter behavior anyway.
        """
        CollectionBase.load_data_from_spec_file(
            self, self.data_spec_name, validate_docs=False)
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        return self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)

    def _verify_doc_count(self, expected_count, bucket_name=None, timeout=300):
        """Poll until actual item count matches expected; fail on timeout."""
        if bucket_name is None:
            bucket_name = self.bucket.name
        self.log.info(
            f"Verifying doc count for '{bucket_name}'. Expected: {expected_count}")
        deadline = time.time() + timeout
        actual = None
        while time.time() < deadline:
            actual = self.bucket_util.get_buckets_item_count(
                self.cluster, bucket_name)
            if actual == expected_count:
                self.log.info(
                    f"Doc count verified for '{bucket_name}': {actual}")
                return
            self.log.info(
                f"Count mismatch — actual={actual}, expected={expected_count}. Retrying in 10s...")
            self.sleep(10)
        self.fail(
            f"Doc count mismatch for '{bucket_name}' after {timeout}s: "
            f"expected={expected_count}, actual={actual}")

    # ==================================================================
    # P0 Tests — PITR timestamp integrity across cluster operations
    # ==================================================================

    def test_pitr_timestamps_across_rebalance_in(self):
        """
        P0: Validates PITR correctness when a new node is rebalanced in.

        This test addresses the gap where existing conf/backup_restore/
        collections_rebalance.conf tests only confirm backup runs alongside
        rebalance — they do NOT verify that a timestamp captured BEFORE
        rebalance restores correctly to the pre-rebalance state.

        Note: PITR is supported only on Magma buckets.

        Flow:
          1. Load data; capture T1 and count C1.
          2. Rebalance a new KV node into the cluster.
          3. Load more data; capture T2 and count C2.
          4. PITR restore to T1 -> verify count == C1.
          5. PITR restore to T2 -> verify count == C2.
        """
        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before rebalance-in")
        # Capture count right alongside the timestamp, not before the sleep --
        # otherwise stragglers from the load that land during the sleep
        # inflate the actual restore beyond the pre-sleep count.
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c1 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T1 (pre-rebalance-in): {ts_t1}, count: {count_c1}")

        spare = self._get_spare_node()
        self.log.info(f"Rebalancing in node: {spare.ip}")
        rebalance = self.task.async_rebalance(self.cluster, [spare], [])
        self._wait_for_rebalance(rebalance)

        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after rebalance-in")
        ts_t2 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c2 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T2 (post-rebalance-in): {ts_t2}, count: {count_c2}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # cbcontbk's "-T everything" (latest) restore requires the continuous
        # log to have data newer than this traditional backup snapshot, or it
        # fails with "traditional backup has the same or newer data than the
        # log backup" (confirmed expected/documented behavior, not a bug, by
        # the backup team). Mutate, then poll the log store until it has
        # caught up (rather than a fixed interval sleep -- operations that
        # force a DCP reconnect, like failover, can make the flush take far
        # longer than one interval) before restoring "everything".
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_c3 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_name = f"restore_rbl_in_{int(time.time())}"
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to T1 (pre-rebalance-in)")
        self._pitr_restore_to_new_bucket(restore_name, ts_t1)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c1, bucket_name=restore_name)
        self.log.info(f"T1 restore verified: {count_c1} items")

        self._delete_restore_bucket(restore_name)
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to everything (latest, post-traditional-backup mutation)")
        self._pitr_restore_to_new_bucket(restore_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c3, bucket_name=restore_name)
        self.log.info(f"Everything restore verified: {count_c3} items")

        self.log.info("Test completed successfully")

    def test_pitr_timestamps_across_rebalance_out(self):
        """
        P0: Validates PITR correctness when a KV node is rebalanced out.

        Removing a node triggers vbucket migration to the remaining nodes.
        The continuous backup DCP stream must reconnect and resume without
        gaps so that PITR timestamps captured before and after the rebalance
        are still valid.

        Note: PITR is supported only on Magma buckets.
        """
        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before rebalance-out")
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c1 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T1 (pre-rebalance-out): {ts_t1}, count: {count_c1}")

        remove_node = self._get_removable_kv_node()
        self.log.info(f"Rebalancing out node: {remove_node.ip}")
        rebalance = self.task.async_rebalance(self.cluster, [], [remove_node])
        self._wait_for_rebalance(rebalance)

        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after rebalance-out")
        ts_t2 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c2 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T2 (post-rebalance-out): {ts_t2}, count: {count_c2}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # cbcontbk's "-T everything" (latest) restore requires the continuous
        # log to have data newer than this traditional backup snapshot, or it
        # fails with "traditional backup has the same or newer data than the
        # log backup" (confirmed expected/documented behavior, not a bug, by
        # the backup team). Mutate, then poll the log store until it has
        # caught up (rather than a fixed interval sleep -- operations that
        # force a DCP reconnect, like failover, can make the flush take far
        # longer than one interval) before restoring "everything".
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_c3 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_name = f"restore_rbl_out_{int(time.time())}"
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to T1 (pre-rebalance-out)")
        self._pitr_restore_to_new_bucket(restore_name, ts_t1)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c1, bucket_name=restore_name)

        self._delete_restore_bucket(restore_name)
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to everything (latest, post-traditional-backup mutation)")
        self._pitr_restore_to_new_bucket(restore_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c3, bucket_name=restore_name)

        self.log.info("Test completed successfully")

    def test_pitr_timestamps_across_swap_rebalance(self):
        """
        P0: Validates PITR correctness across a swap rebalance (add + remove
        simultaneously).

        A swap rebalance is particularly important for continuous backup because
        it moves ALL vbuckets simultaneously rather than sequentially, creating
        a brief window of increased DCP churn.

        Note: PITR is supported only on Magma buckets.
        """
        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before swap rebalance")
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c1 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T1 (pre-swap): {ts_t1}, count: {count_c1}")

        spare = self._get_spare_node()
        remove_node = self._get_removable_kv_node()
        self.log.info(
            f"Swap rebalance: adding {spare.ip}, removing {remove_node.ip}")
        rebalance = self.task.async_rebalance(
            self.cluster, [spare], [remove_node])
        self._wait_for_rebalance(rebalance)

        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after swap rebalance")
        ts_t2 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c2 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T2 (post-swap): {ts_t2}, count: {count_c2}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # cbcontbk's "-T everything" (latest) restore requires the continuous
        # log to have data newer than this traditional backup snapshot, or it
        # fails with "traditional backup has the same or newer data than the
        # log backup" (confirmed expected/documented behavior, not a bug, by
        # the backup team). Mutate, then poll the log store until it has
        # caught up (rather than a fixed interval sleep -- operations that
        # force a DCP reconnect, like failover, can make the flush take far
        # longer than one interval) before restoring "everything".
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_c3 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_name = f"restore_swap_{int(time.time())}"
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to T1 (pre-swap-rebalance)")
        self._pitr_restore_to_new_bucket(restore_name, ts_t1)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c1, bucket_name=restore_name)

        self._delete_restore_bucket(restore_name)
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to everything (latest, post-traditional-backup mutation)")
        self._pitr_restore_to_new_bucket(restore_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c3, bucket_name=restore_name)

        self.log.info("Test completed successfully")

    def test_pitr_timestamps_across_graceful_failover(self):
        """
        P0: Validates PITR correctness across a graceful failover + recovery.

        Graceful failover moves active vbuckets to replica nodes before taking
        the node offline. The continuous backup DCP stream must survive the
        topology change so that pre-failover timestamps remain valid.

        Note: PITR is supported only on Magma buckets.
        """
        # A fixed one-interval sleep isn't reliably long enough here: the
        # failover right after this disrupts the DCP stream continuous
        # backup relies on, so a mutation that's merely "old enough" by
        # wall-clock time can still not be durably captured yet when the
        # failover hits. Poll the log's own range.end instead (see
        # test_pitr_timestamps_across_quorum_loss for the same fix and the
        # observed short-restore failure this prevents).
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c1 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T1 (pre-failover): {ts_t1}, count: {count_c1}")

        failover_node = self._get_removable_kv_node()
        self.log.info(f"Graceful failover of node: {failover_node.ip}")
        result = self.task.failover(
            self.cluster,
            failover_nodes=[failover_node],
            graceful=True)
        if not result:
            self.fail("Graceful failover did not succeed")
        self._failed_over_nodes.append(failover_node)

        # Rebalance out the failed-over node to complete the failover
        self.log.info("Rebalancing out failed-over node")
        rebalance = self.task.async_rebalance(self.cluster, [], [failover_node])
        self._wait_for_rebalance(rebalance)
        self._failed_over_nodes.remove(failover_node)

        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after graceful failover")
        ts_t2 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c2 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T2 (post-failover): {ts_t2}, count: {count_c2}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # cbcontbk's "-T everything" (latest) restore requires the continuous
        # log to have data newer than this traditional backup snapshot, or it
        # fails with "traditional backup has the same or newer data than the
        # log backup" (confirmed expected/documented behavior, not a bug, by
        # the backup team). Mutate, then poll the log store until it has
        # caught up (rather than a fixed interval sleep -- operations that
        # force a DCP reconnect, like failover, can make the flush take far
        # longer than one interval) before restoring "everything".
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_c3 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_name = f"restore_graceful_fo_{int(time.time())}"
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to T1 (pre-graceful-failover)")
        self._pitr_restore_to_new_bucket(restore_name, ts_t1)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c1, bucket_name=restore_name)

        self._delete_restore_bucket(restore_name)
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to everything (latest, post-traditional-backup mutation)")
        self._pitr_restore_to_new_bucket(restore_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c3, bucket_name=restore_name)

        self.log.info("Test completed successfully")

    def test_pitr_timestamps_across_hard_failover(self):
        """
        P0: Validates PITR correctness across a hard (non-graceful) failover.

        Hard failover immediately removes a node without migrating vbuckets.
        Active vbuckets become unavailable until replicas are promoted.
        The continuous backup stream must reconnect and capture the state
        transition so pre- and post-failover PITR timestamps remain valid.

        Note: PITR is supported only on Magma buckets.
        """
        # A fixed one-interval sleep isn't reliably long enough here: the
        # hard failover right after this disrupts the DCP stream continuous
        # backup relies on, so a mutation that's merely "old enough" by
        # wall-clock time can still not be durably captured yet when the
        # failover hits. Poll the log's own range.end instead (see
        # test_pitr_timestamps_across_quorum_loss for the same fix and the
        # observed short-restore failure this prevents).
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c1 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T1 (pre-hard-failover): {ts_t1}, count: {count_c1}")

        failover_node = self._get_removable_kv_node()
        self.log.info(f"Hard failover of node: {failover_node.ip}")
        result = self.task.failover(
            self.cluster,
            failover_nodes=[failover_node],
            graceful=False)
        if not result:
            self.fail("Hard failover did not succeed")
        self._failed_over_nodes.append(failover_node)

        # Rebalance out the failed-over node
        self.log.info("Rebalancing out hard-failed-over node")
        rebalance = self.task.async_rebalance(self.cluster, [], [failover_node])
        self._wait_for_rebalance(rebalance)
        self._failed_over_nodes.remove(failover_node)

        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after hard failover")
        ts_t2 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c2 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T2 (post-hard-failover): {ts_t2}, count: {count_c2}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # cbcontbk's "-T everything" (latest) restore requires the continuous
        # log to have data newer than this traditional backup snapshot, or it
        # fails with "traditional backup has the same or newer data than the
        # log backup" (confirmed expected/documented behavior, not a bug, by
        # the backup team). Mutate, then poll the log store until it has
        # caught up (rather than a fixed interval sleep -- operations that
        # force a DCP reconnect, like failover, can make the flush take far
        # longer than one interval) before restoring "everything".
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_c3 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_name = f"restore_hard_fo_{int(time.time())}"
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to T1 (pre-hard-failover)")
        self._pitr_restore_to_new_bucket(restore_name, ts_t1)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c1, bucket_name=restore_name)

        self._delete_restore_bucket(restore_name)
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to everything (latest, post-traditional-backup mutation)")
        self._pitr_restore_to_new_bucket(restore_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c3, bucket_name=restore_name)

        self.log.info("Test completed successfully")

    def test_pitr_timestamps_across_quorum_loss(self):
        """
        P0: Validates PITR correctness after a quorum loss + unsafe failover.

        Quorum loss (majority of nodes unreachable) causes the cluster to stop
        accepting writes. After an unsafe failover the cluster resumes with
        reduced replica count. The continuous backup DCP stream must survive
        the disruption so that the pre-quorum-loss timestamp is still valid.

        This test requires at least 4 KV nodes so 2 can be lost while the
        remaining 2 still hold enough data for a meaningful backup.

        Note: PITR is supported only on Magma buckets.
        """
        if len(self.cluster.kv_nodes) < 4:
            self.fail(
                "Quorum loss test requires at least 4 KV nodes; "
                f"cluster has {len(self.cluster.kv_nodes)}")

        # A fixed one-interval sleep isn't reliably long enough here: the
        # unsafe failover right after this is far more disruptive to the DCP
        # stream continuous backup relies on than the gentler operations in
        # the sibling tests (rebalance, graceful failover), so a mutation
        # that's merely "old enough" by wall-clock time can still not be
        # durably captured yet when the failover severs the connection.
        # Poll the log's own range.end instead of assuming one interval was
        # enough, so ts_t1/count_c1 only get captured once the log has
        # actually caught up -- otherwise the later restore-to-T1 comes back
        # short (observed: expected=200000, actual as low as ~191000).
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c1 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T1 (pre-quorum-loss): {ts_t1}, count: {count_c1}")

        # Select two non-master KV nodes to fail over (simulates quorum loss)
        quorum_loss_nodes = []
        for node in self.cluster.kv_nodes:
            if node.ip != self.cluster.master.ip and len(quorum_loss_nodes) < 2:
                quorum_loss_nodes.append(node)
        self.log.info(
            f"Unsafe failover of nodes: {[n.ip for n in quorum_loss_nodes]}")

        for node in quorum_loss_nodes:
            result = self.task.failover(
                self.cluster,
                failover_nodes=[node],
                graceful=False,
                allow_unsafe=True)
            if not result:
                self.log.warning(
                    f"Unsafe failover of {node.ip} returned False — "
                    f"may be expected depending on cluster state")
            self._unsafe_failed_over_nodes.append(node)

        # Rebalance out the failed-over nodes to stabilise the cluster
        self.log.info("Rebalancing out quorum-lost nodes")
        rebalance = self.task.async_rebalance(
            self.cluster, [], quorum_loss_nodes)
        self._wait_for_rebalance(rebalance)

        # Rebalancing out leaves the old config on them; reset for later tests
        failures = self._hard_reset_nodes(quorum_loss_nodes)
        if failures:
            self.fail(f"Could not reset nodes cut off by the unsafe "
                      f"failover: {failures}")
        self._unsafe_failed_over_nodes = []

        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after quorum loss recovery")
        ts_t2 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c2 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T2 (post-quorum-loss): {ts_t2}, count: {count_c2}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # cbcontbk's "-T everything" (latest) restore requires the continuous
        # log to have data newer than this traditional backup snapshot, or it
        # fails with "traditional backup has the same or newer data than the
        # log backup" (confirmed expected/documented behavior, not a bug, by
        # the backup team). Mutate, then poll the log store until it has
        # caught up (rather than a fixed interval sleep -- operations that
        # force a DCP reconnect, like failover, can make the flush take far
        # longer than one interval) before restoring "everything".
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_c3 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_name = f"restore_quorum_loss_{int(time.time())}"
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to T1 (pre-quorum-loss)")
        self._pitr_restore_to_new_bucket(restore_name, ts_t1)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c1, bucket_name=restore_name)
        self.log.info(f"T1 restore verified: {count_c1} items")

        self._delete_restore_bucket(restore_name)
        self._create_restore_bucket(restore_name)

        self.log.info("PITR to everything (latest, post-traditional-backup mutation)")
        self._pitr_restore_to_new_bucket(restore_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c3, bucket_name=restore_name)
        self.log.info(f"Everything restore verified: {count_c3} items")

        self.log.info("Test completed successfully")

    # ==================================================================
    # P1 Tests — KV process restart during continuous backup
    # ==================================================================

    def test_pitr_after_kv_process_restart(self):
        """
        P1: Validates continuous backup resumes without data gaps after the
        memcached (KV) process is killed and restarted on one node.

        Continuous backup relies on a persistent DCP stream from memcached.
        If memcached crashes and restarts, the DCP client inside the backup
        service must reconnect and resume streaming from the last acknowledged
        sequence number.  Any gap in the stream would corrupt the PITR log.

        This test kills memcached on one non-master node, waits for warmup,
        then verifies a PITR restore to a post-restart timestamp is correct.

        Note: PITR is supported only on Magma buckets.
        """
        # Phase 1: load data and capture pre-restart state
        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before KV restart")
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c1 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T1 (pre-KV-restart): {ts_t1}, count: {count_c1}")

        # Kill memcached on one non-master KV node
        kill_node = self._get_removable_kv_node()
        self.log.info(f"Killing memcached on node: {kill_node.ip}")
        shell = RemoteMachineShellConnection(kill_node)
        try:
            shell.kill_memcached()
        finally:
            shell.disconnect()

        # Wait for memcached to restart and the bucket to warm up
        warmup_wait = 60
        self.sleep(warmup_wait,
                   f"Waiting {warmup_wait}s for memcached restart and warmup")
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self.log.info("Memcached restarted and bucket warmed up")

        # Phase 2: load data after restart; continuous backup must resume seamlessly
        self._load_data_and_get_count()
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after KV restart "
                   "(DCP stream must have reconnected)")
        ts_t2 = self.cont_bk_mgr.get_cluster_timestamp()
        count_c2 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"T2 (post-KV-restart): {ts_t2}, count: {count_c2}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # cbcontbk's "-T everything" (latest) restore requires the continuous
        # log to have data newer than this traditional backup snapshot, or it
        # fails with "traditional backup has the same or newer data than the
        # log backup" (confirmed expected/documented behavior, not a bug, by
        # the backup team). Mutate, then poll the log store until it has
        # caught up (rather than a fixed interval sleep -- operations that
        # force a DCP reconnect, like failover, can make the flush take far
        # longer than one interval) before restoring "everything".
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_c3 = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_name = f"restore_kv_restart_{int(time.time())}"
        self._create_restore_bucket(restore_name)

        # PITR to T1 (before restart) must succeed
        self.log.info("PITR to T1 (pre-KV-restart)")
        self._pitr_restore_to_new_bucket(restore_name, ts_t1)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c1, bucket_name=restore_name)
        self.log.info(f"T1 restore verified: {count_c1} items")

        self._delete_restore_bucket(restore_name)
        self._create_restore_bucket(restore_name)

        # PITR to everything (latest, after the post-backup mutation) must also
        # succeed — this is the key assertion: it confirms the DCP stream
        # reconnected without leaving a gap in the continuous backup log
        self.log.info(
            "PITR to everything (latest) — validates no gap in continuous backup log")
        self._pitr_restore_to_new_bucket(restore_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_c3, bucket_name=restore_name)
        self.log.info(
            f"Everything restore verified: {count_c3} items — DCP stream resumed without gaps")

        self.log.info("Test completed successfully")

    def _bucket_encryption_info(self):
        return self.bucket_helper_obj.get_buckets_json(
            self.bucket.name).get("encryptionAtRestInfo") or {}

    def _wait_for_bucket_encryption_info(self, condition, description,
                                         timeout=1800, poll_interval=60,
                                         keep_writing=False):
        """Poll the bucket's encryptionAtRestInfo until condition(info).

        Transient `issues` (e.g. node_info pending right after a change)
        don't fail the wait; the condition decides.
        keep_writing: one small count-preserving update per poll. Magma
        unpins a DEK (incl. "unencrypted") only on its next continuous backup
        run, which needs new writes; ns_server's cont_backup_encryption_tests
        keep writing for the same reason."""
        end_time = time.time() + timeout
        info = {}
        while time.time() < end_time:
            info = self._bucket_encryption_info()
            self.log.info(f"{self.bucket.name} encryptionAtRestInfo: {info}")
            if condition(info):
                return info
            if keep_writing:
                CollectionBase.mutate_history_retention_data(
                    self, update_percent=5, update_itrs=1)
            self.sleep(poll_interval, f"Waiting for {description}")
        self.fail(f"Timed out after {timeout}s waiting for {description}. "
                  f"Last encryptionAtRestInfo: {info}")

    def _backup_dek_files(self):
        """Return cbcontbk's DEK files for self.bucket:
        <location>/<bucket uuid>/keys/meta/deks/<dek id>.dat, as NFS paths or
        object keys. The kek and active_dek.json are one level up, in
        keys/meta."""
        bucket_uuid = self.bucket_helper_obj.get_buckets_json(
            self.bucket.name)["uuid"]
        provider = self.contbk_cloud_provider
        if provider:
            objects = provider.list_objects(
                self.continuous_backup_location, bucket_uuid, "keys")
            if objects is None:
                self.fail(f"{type(provider).__name__} does not implement "
                          f"list_objects")
            self.log.info(f"{self.continuous_backup_location}/{bucket_uuid}"
                          f"/keys objects: {objects}")
            return sorted(key for key in objects
                          if "/keys/meta/deks/" in f"/{key}")
        keys_dir = f"{self.continuous_backup_location}/{bucket_uuid}/keys"
        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            listing, _ = shell.execute_command(f"ls -lR {keys_dir}")
            self.log.info(f"{keys_dir} contents: {listing}")
            files, _ = shell.execute_command(
                f"find {keys_dir}/meta/deks -maxdepth 1 -type f")
        finally:
            shell.disconnect()
        return sorted(f.strip() for f in files if f.strip())

    def _pending_backup_files(self, node):
        """Return files magma wrote on `node` for continuous backup that
        cbcontbk hasn't uploaded yet (<data path>/@continuous_backup)."""
        staging = f"{self.cluster_util.fetch_data_path(node)}" \
                  f"/@continuous_backup"
        shell = RemoteMachineShellConnection(node)
        try:
            output, _ = shell.execute_command(
                f"find {staging} -type f 2>/dev/null | wc -l")
        finally:
            shell.disconnect()
        try:
            return int(output[0].strip())
        except (IndexError, ValueError):
            self.fail(f"Could not count the files in {staging} on "
                      f"{node.ip}: {output}")

    def _cont_backup_log_since(self, node, since, msgs, contains=None):
        """Return `node`'s cont_backup.log lines at or after `since` (aware
        datetime) whose msg starts with one of `msgs` and, if given,
        contains `contains`; oldest first."""
        patterns = " ".join(f"-e 'msg=\"{msg}'" for msg in msgs)
        command = f"grep -h -F {patterns} {self.CONT_BACKUP_LOG}*"
        if contains:
            command += f" | grep -F '{contains}'"
        shell = RemoteMachineShellConnection(node)
        try:
            output, _ = shell.execute_command(command)
        finally:
            shell.disconnect()
        lines = []
        for line in output:
            # Every log line starts with "time=<RFC 3339 timestamp> "
            if not line.startswith("time="):
                continue
            logged = self._parse_cbcontbk_timestamp(
                line.split(" ", 1)[0][len("time="):])
            if logged >= since:
                lines.append((logged, line))
        return [line for _, line in sorted(lines)]

    def _create_docs_load(self, create_percent, async_load=False):
        """Create create_percent% more docs in every collection.

        Uses the data_spec_name template with only its create percentage
        changed (initial_load creates 100%, doubling the bucket each run).
        Sync loads are validated here, async ones by the caller."""
        spec = self.bucket_util.get_crud_template_from_package(
            self.data_spec_name)
        spec["doc_crud"][
            MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = \
            create_percent
        CollectionBase.over_ride_doc_loading_template_params(self, spec)
        CollectionBase.set_retry_exceptions(spec, self.durability_level)
        task = self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, self.cluster.buckets, spec,
            mutation_num=0, async_load=async_load,
            batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            print_ops_rate=False, load_using=self.load_docs_using)
        if not async_load and task.result is False:
            self.fail(f"Creating {create_percent}% more docs failed")
        return task

    def _rebalance_with_load(self, description, create_percent,
                             to_add=(), to_remove=()):
        """Rebalance with a _create_docs_load() alongside. Neither to_add nor
        to_remove: a recovery or replica-change rebalance."""
        self.log.info(f"Starting {description} (in: "
                      f"{[node.ip for node in to_add]}, out: "
                      f"{[node.ip for node in to_remove]}) with a doc load")
        rebalance = self.task.async_rebalance(
            self.cluster, list(to_add), list(to_remove))
        load = self._create_docs_load(create_percent, async_load=True)
        self.task.jython_task_manager.get_task_result(rebalance)
        self.task.jython_task_manager.get_task_result(load)
        if not rebalance.result:
            self.fail(f"{description} failed")
        self.bucket_util.validate_doc_loading_results(self.cluster, load)
        if load.result is False:
            self.fail(f"Doc load during {description} failed")

    def test_pitr_with_bucket_encryption_and_reencryption(self):
        """
        PITR across turning bucket EaR on, then 9 re-encryptions (DEK drops),
        each followed by a topology change.

        Covers:
          - enabling bucket EaR on a live bucket with continuous backup on,
            and force-encrypting data written before it
          - re-encryption with rebalance in / out / swap, graceful failover +
            delta recovery, hard failover + full recovery, hard failover +
            rebalance out, replicas up / down; loads before, during, after
          - PITR restores before EaR, after EaR, after each re-encryption +
            topology change
          - MB-74976: re-encrypting while backup files using the old bucket
            DEKs wait to upload. ns_server must keep those DEKs until
            cbcontbk uploads the files, with no gap.
          - the backup's own DEK (keys/meta/deks) stays one unchanged file:
            cbcontbk creates it once per bucket; re-encryption rotates only
            bucket DEKs

        Setup: unencrypted bucket, continuous backup on, data loaded,
        traditional backup taken. Then:
          1. load, wait 2 intervals -> timestamp1
          2. turn bucket EaR on, force-encrypt existing data, wait for
             dataStatus=encrypted
          3. load, wait 2 intervals -> timestamp2
          4. 9 iterations: re-encrypt, load, topology op, load, wait 2
             intervals -> timestamp3_<n>. Every rebalance runs with a load.
               1 none                      6 hard failover + full recovery
               2 rebalance a node in       7 replicas +1
               3 rebalance it out          8 replicas -1
               4 rebalance in, swap it     9 hard failover + rebalance out
               5 graceful failover + delta recovery
             2-9 use one extra KV node; the cluster ends as it started.
          5. flush, restore to timestamp1 / 2 / 3_1..3_9 / "everything" in
             turn, verifying the doc count each time

        Re-encryption (MB-74976): block uploads (chmod 000 on
        <location>/<bucket uuid>/data), write, wait until every KV node has
        files waiting, drop DEKs. Check every node's cbcontbk logged "keys in
        use, will drop later" and old DEKs are kept (dekNumber >= 2 x KV
        nodes). Unblock; check old DEKs are dropped (dekNumber = KV nodes),
        every node logged "key drop complete", none recorded a gap or fatal
        error. The block stays well under cbcontbk's retry deadline (~3
        intervals seen), past which it discards the files and records a gap
        by design. NFS only: object stores (cont_bkp_test=AWS/Azure/GCP/
        localstack) can't be blocked, so there re-encryption just drops DEKs
        and waits for them to change.

        Also checked: live doc count = loader-tracked count at each
        timestamp; after each topology op, dataStatus=encrypted with a DEK on
        every KV node. keys/meta/deks mismatches (listed over SSH on NFS, via
        the cloud provider otherwise) fail the test at the end, so the
        restores still run.

        In-iteration loads create reencrypt_load_percent (default 5)% docs
        per collection: ~27 loads, too many for initial_load's doubling.
        Needs 8.5.0-1466+ (MB-74976 fixed in cbcontbk 1442 and ns_server
        MB-75046 1466), cont_bkp_test=NFS or an object store, 2 servers
        outside the cluster in the ini, and no ear_bk/ear_contbk so the
        bucket starts unencrypted.
        """
        if self.ear_bk or self.ear_contbk:
            self.fail("This test turns encryption at rest on itself; run it "
                      "without ear_bk/ear_contbk so the bucket starts "
                      "unencrypted")
        # Object stores can't be made unwritable, so no MB-74976 upload block
        # there
        block_uploads = self.contbk_cloud_provider is None
        if block_uploads \
                and not self.continuous_backup_location.startswith("/"):
            self.fail(f"Needs an NFS (cont_bkp_test=NFS) or object-store "
                      f"continuous backup location, got "
                      f"{self.continuous_backup_location}")
        in_cluster = {node.ip for node in self.cluster.nodes_in_cluster}
        spare_nodes = [server for server in self.cluster.servers
                       if server.ip not in in_cluster]
        if len(spare_nodes) < 2:
            self.fail(f"The rebalance-in and swap iterations need 2 servers "
                      f"outside the cluster, got "
                      f"{[node.ip for node in spare_nodes]}")
        create_percent = self.input.param("reencrypt_load_percent", 5)
        sec_rest = SecurityRestAPI(self.cluster.master)
        cluster_rest = ClusterRestAPI(self.cluster.master)
        bucket_uuid = self.bucket_helper_obj.get_buckets_json(
            self.bucket.name)["uuid"]
        base_kv_nodes = list(self.cluster.kv_nodes)
        base_kv_count = len(base_kv_nodes)
        # The KV node iterations 2-9 add, swap, fail over and remove
        extra_node = None
        # (label, timestamp, expected doc count); None means "everything"
        restore_points = []

        def capture(label):
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            # Loader-tracked total; REST counts lag at this volume, so wait for
            # the live count to match it
            count = self.bucket_util.get_expected_total_num_items(self.bucket)
            self._verify_doc_count(count)
            self.sleep(2 * self.continuous_backup_interval * 60,
                       f"Waiting 2 continuous backup intervals before {label}")
            timestamp = self.cont_bk_mgr.get_cluster_timestamp()
            if not timestamp:
                self.fail(f"Could not read the cluster time for {label}")
            self.log.info(f"{label}={timestamp}, expected doc count={count}")
            restore_points.append((label, timestamp, count))

        def load_and_capture(label):
            self._load_data_and_get_count()
            capture(label)

        def load():
            self._create_docs_load(create_percent)

        def rebalance_with_load(description, to_add=(), to_remove=()):
            self._rebalance_with_load(description, create_percent,
                                      to_add=to_add, to_remove=to_remove)

        def rebalance_in():
            nonlocal extra_node
            extra_node = spare_nodes[0]
            rebalance_with_load(f"rebalance-in of {extra_node.ip}",
                                to_add=[extra_node])

        def rebalance_out():
            nonlocal extra_node
            rebalance_with_load(f"rebalance-out of {extra_node.ip}",
                                to_remove=[extra_node])
            extra_node = None

        def rebalance_in_and_swap():
            nonlocal extra_node
            rebalance_in()
            load()
            swapped_out, extra_node = extra_node, spare_nodes[1]
            rebalance_with_load(
                f"swap rebalance of {swapped_out.ip} with {extra_node.ip}",
                to_add=[extra_node], to_remove=[swapped_out])

        def failover(graceful):
            kind = "graceful" if graceful else "hard"
            if not graceful:
                # A hard failover loses writes not yet replicated
                self.bucket_util._wait_for_stats_all_buckets(
                    self.cluster, self.cluster.buckets,
                    check_ep_items_remaining=True)
            self.log.info(f"{kind} failover of {extra_node.ip}")
            if not self.task.failover(self.cluster,
                                      failover_nodes=[extra_node],
                                      graceful=graceful):
                self.fail(f"{kind} failover of {extra_node.ip} failed")

        def failover_and_recover(recovery_type, graceful):
            failover(graceful)
            status, content = cluster_rest.set_failover_recovery_type(
                otp_node=f"ns_1@{extra_node.ip}",
                recovery_type=recovery_type)
            if not status:
                self.fail(f"Setting {recovery_type} recovery for "
                          f"{extra_node.ip} failed: {content}")
            rebalance_with_load(f"{recovery_type} recovery of "
                                f"{extra_node.ip}")

        def failover_and_rebalance_out():
            nonlocal extra_node
            failover(graceful=False)
            rebalance_with_load(f"rebalance-out of failed-over "
                                f"{extra_node.ip}", to_remove=[extra_node])
            extra_node = None

        def change_replicas(delta):
            replicas = self.bucket.replicaNumber + delta
            self.log.info(f"Setting {self.bucket.name} replicas to "
                          f"{replicas}")
            self.bucket_util.update_bucket_property(
                self.cluster.master, self.bucket, replica_number=replicas)
            self.bucket.replicaNumber = replicas
            rebalance_with_load(f"rebalance for replicas={replicas}")
            actual = self.bucket_helper_obj.get_buckets_json(
                self.bucket.name).get("replicaNumber")
            if actual != replicas:
                self.fail(f"{self.bucket.name} has replicaNumber={actual} "
                          f"after the rebalance, expected {replicas}")

        def kv_nodes_now():
            return base_kv_nodes + ([extra_node] if extra_node else [])

        def wait_for_each_node(nodes, description, done, timeout,
                               poll_interval):
            """Poll until done(node) for every node; fail on timeout."""
            pending = list(nodes)
            end_time = time.time() + timeout
            while pending:
                pending = [node for node in pending if not done(node)]
                if not pending:
                    return
                if time.time() > end_time:
                    self.fail(f"Timed out after {timeout}s waiting for "
                              f"{description} on "
                              f"{[node.ip for node in pending]}")
                self.sleep(poll_interval, f"Waiting for {description}")

        def key_log(node, since, msg):
            return self._cont_backup_log_since(
                node, since, [msg], contains=f"BucketUUID:{bucket_uuid}")

        def drop_deks(label):
            # Drop DEKs = re-encrypt: every node gets a new DEK and rewrites
            # its data with it
            status, content = sec_rest.drop_encryption_deks_for_bucket(
                self.bucket.name)
            if not status:
                self.fail(f"Re-encryption (drop DEKs) of {self.bucket.name} "
                          f"failed before {label}: {content}")
            self.log.info(f"Re-encryption triggered before {label}: {content}")

        def reencrypt(label):
            if block_uploads:
                reencrypt_with_pending_backup(label)
                return
            before = self._bucket_encryption_info()
            drop_deks(label)
            # New DEKs raise dekNumber; dropping the old ones moves
            # oldestDekCreationDatetime. Either proves it took effect.
            self._wait_for_bucket_encryption_info(
                lambda info:
                info.get("dataStatus") == "encrypted"
                and (info.get("dekNumber"),
                     info.get("oldestDekCreationDatetime"))
                != (before.get("dekNumber"),
                    before.get("oldestDekCreationDatetime")),
                f"the bucket DEKs to change (re-encryption before {label})",
                timeout=900, poll_interval=15)

        def reencrypt_with_pending_backup(label):
            """Re-encrypt while every KV node has backup files under the
            current bucket DEKs that cbcontbk can't upload yet (MB-74976)."""
            nodes = kv_nodes_now()
            before = self._bucket_encryption_info()
            since = self._parse_cbcontbk_timestamp(
                self.cont_bk_mgr.get_cluster_timestamp())
            data_dir = f"{self.continuous_backup_location}/{bucket_uuid}/data"
            shell = RemoteMachineShellConnection(self.cluster.master)
            try:
                output, _ = shell.execute_command(f"stat -c %a {data_dir}")
                mode = output[0].strip() if output else ""
                if not mode.isdigit():
                    self.fail(f"Could not read the mode of {data_dir}: "
                              f"{output}")
                self.log.info(f"Blocking uploads to {data_dir} (mode {mode}) "
                              f"before {label}")
                shell.execute_command(f"chmod 000 {data_dir}")
                try:
                    CollectionBase.mutate_history_retention_data(
                        self, update_percent=5, update_itrs=1)
                    # Magma hands its files over at the next interval
                    wait_for_each_node(
                        nodes, "backup files waiting to be uploaded",
                        lambda node: self._pending_backup_files(node) > 0,
                        timeout=self.continuous_backup_interval * 60 + 60,
                        poll_interval=10)
                    drop_deks(label)
                    wait_for_each_node(
                        nodes, "cbcontbk to report the old DEK in use",
                        lambda node: key_log(
                            node, since, "keys in use, will drop later"),
                        timeout=90, poll_interval=10)
                    held = self._bucket_encryption_info()
                    self.log.info(f"encryptionAtRestInfo with uploads "
                                  f"blocked: {held}")
                    if held.get("dekNumber", 0) < 2 * len(nodes):
                        self.fail(f"Old bucket DEKs were dropped while backup "
                                  f"files still used them (MB-74976): "
                                  f"dekNumber={held.get('dekNumber')}, "
                                  f"expected >= {2 * len(nodes)} (old + new "
                                  f"on each of {len(nodes)} KV nodes). "
                                  f"Info: {held}")
                finally:
                    shell.execute_command(f"chmod {mode} {data_dir}")
                    self.log.info(f"Unblocked uploads to {data_dir}")
            finally:
                shell.disconnect()

            # cbcontbk rescans for the dropped keys periodically (~5 min)
            self._wait_for_bucket_encryption_info(
                lambda info:
                info.get("dataStatus") == "encrypted"
                and info.get("dekNumber") == len(nodes)
                and info.get("oldestDekCreationDatetime")
                != before.get("oldestDekCreationDatetime"),
                f"the old bucket DEKs to be dropped once {label}'s backup "
                f"files are uploaded", timeout=900, poll_interval=15)
            wait_for_each_node(
                nodes, "cbcontbk to complete the key drop",
                lambda node: key_log(node, since, "key drop complete"),
                timeout=120, poll_interval=15)
            # "recorded an unbounded gap" has no bucket field; this is the
            # only continuous backup bucket
            gaps = {node.ip: self._cont_backup_log_since(
                        node, since, ["recorded an unbounded gap",
                                      "had a fatal error"])
                    for node in nodes}
            gaps = {ip: lines for ip, lines in gaps.items() if lines}
            if gaps:
                self.fail(f"cbcontbk gave up on backup files around the "
                          f"re-encryption before {label}: {gaps}")

        load_and_capture("timestamp1")

        # Turn bucket EaR on with the KMS key in the same update: ns_server
        # rejects an encrypted bucket with continuous backup on and no
        # continuousBackupKmKeyUrl.
        self.ear_contbk = True
        self.provision_backup_encryption()
        self.log.info(f"Enabling encryption at rest on {self.bucket.name} "
                      f"with secret id={self.encryption_at_rest_id}, "
                      f"continuous backup KMS key "
                      f"{self.kms_provider.km_key_url}")
        self.bucket_helper_obj.change_bucket_props(
            self.bucket,
            encryptionAtRestKeyId=self.encryption_at_rest_id,
            continuous_backup_km_key_url=self.kms_provider.km_key_url,
            continuous_backup_km_cred_id=self.km_cred_store_id)
        # Bucket DEKs are per node, and dekNumber sums them
        self._wait_for_bucket_encryption_info(
            lambda info: info.get("dekNumber", 0) >= base_kv_count,
            f"a bucket DEK on each of the {base_kv_count} KV nodes",
            timeout=600, poll_interval=15)

        # Pre-EaR data stays plaintext (dataStatus=partiallyEncrypted) until a
        # DEK drop or force-encryption rewrites it; force it rather than wait
        # for compaction.
        status, content = sec_rest.force_encryption_at_rest_for_bucket(
            self.bucket.name)
        if not status:
            self.fail(f"Force encryption of {self.bucket.name} failed: "
                      f"{content}")
        self._wait_for_bucket_encryption_info(
            lambda info: info.get("dataStatus") == "encrypted"
            and not info.get("issues"),
            "bucket data to be fully encrypted", keep_writing=True)

        load_and_capture("timestamp2")
        # cbcontbk's own DEK for the bucket's backup, made once when EaR
        # was turned on; re-encryption rotates only the bucket DEKs
        backup_dek_files = self._backup_dek_files()
        self.log.info(f"Backup DEK files before re-encrypting "
                      f"({len(backup_dek_files)}): {backup_dek_files}")
        dek_file_failures = []
        if len(backup_dek_files) != 1:
            dek_file_failures.append(
                f"after turning encryption on: {len(backup_dek_files)} "
                f"file(s), expected 1: {backup_dek_files}")

        # (name, topology op between the "before" and "after" loads)
        iterations = [
            ("no topology change", None),
            ("rebalance-in", rebalance_in),
            ("rebalance-out", rebalance_out),
            ("rebalance-in + swap rebalance", rebalance_in_and_swap),
            ("graceful failover + delta recovery",
             lambda: failover_and_recover("delta", graceful=True)),
            ("hard failover + full recovery",
             lambda: failover_and_recover("full", graceful=False)),
            ("replicas +1", lambda: change_replicas(1)),
            ("replicas -1", lambda: change_replicas(-1)),
            ("hard failover + rebalance-out", failover_and_rebalance_out),
        ]
        for iteration, (name, topology_op) in enumerate(iterations, 1):
            label = f"timestamp3_{iteration} ({name})"
            self.log.info(f"Re-encryption iteration {iteration}: {name}")
            reencrypt(label)
            load()
            if topology_op:
                topology_op()
                load()
                kv_count = len(kv_nodes_now())
                # Nodes that joined or recovered must hold the bucket's DEK
                # and write encrypted data like the rest
                self._wait_for_bucket_encryption_info(
                    lambda info, kv_count=kv_count:
                    info.get("dataStatus") == "encrypted"
                    and not info.get("issues")
                    and info.get("dekNumber", 0) >= kv_count,
                    f"encrypted data and a DEK on all {kv_count} KV nodes "
                    f"after the {name}",
                    timeout=900, poll_interval=30, keep_writing=True)

            capture(label)
            dek_files = self._backup_dek_files()
            self.log.info(f"Backup DEK files after {label}: {dek_files}")
            if dek_files != backup_dek_files:
                dek_file_failures.append(
                    f"after {label}: {dek_files}, expected unchanged "
                    f"{backup_dek_files}")

        # cbcontbk rejects a target past its newest backed-up mutation, and
        # nothing was written after the last timestamp. A count-preserving
        # update extends the log; the catch-up wait covers "everything".
        mutation_time = time.time()
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        restore_points.append(
            ("everything", None,
             self.bucket_util.get_expected_total_num_items(self.bucket)))
        self._wait_for_continuous_backup_catchup(mutation_time)

        # Continuous backup off from here: flushing with it on breaks the log
        # lineage; restoring with it on writes the restored data back into
        # the log ("overlapping histories for target time", MB-71777 /
        # MB-73520).
        self.log.info(f"Disabling continuous backup on {self.bucket.name} "
                      f"before the flush/restore cycle")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            continuous_backup_enabled=False)
        self.sleep(30, "Letting the continuous backup daemon stop before flush")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            flush_enabled=Bucket.FlushBucket.ENABLED)

        for label, timestamp, count in restore_points:
            self.log.info(f"Flushing {self.bucket.name} and restoring to "
                          f"{label} ({timestamp or 'everything'}), expecting "
                          f"{count} docs")
            if not self.bucket_util.flush_bucket(self.cluster, self.bucket):
                self.fail(f"Flush of bucket {self.bucket.name} failed before "
                          f"restoring to {label}")
            self._verify_doc_count(0)
            self._restore_entire_bucket(timestamp, self.bucket.name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self._verify_doc_count(count)

        if dek_file_failures:
            self.fail("All restores passed, but keys/meta/deks in the "
                      "continuous backup location is not the one backup DEK "
                      "made when encryption was turned on: "
                      + "; ".join(dek_file_failures))
        self.log.info("Test completed successfully")
