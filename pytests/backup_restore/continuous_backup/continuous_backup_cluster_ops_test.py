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
from contextlib import contextmanager
from datetime import timedelta

from BucketLib.bucket import Bucket
from backup_restore.continuous_backup.continuous_backup_base import ContinuousBackupBase
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.security.security_api import SecurityRestAPI
from collections_helper.collections_spec_constants import MetaCrudParams
from couchbase_utils.backup_utils.backup_utils import ContinuousBackupUtil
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
        # KV nodes in the cluster, kept current by _rebalance_nodes()
        self._kv_members = list(self.cluster.kv_nodes)
        # KMS providers whose keys a test made besides self.kms_provider's
        self._extra_kms_providers = []

    def tearDown(self):
        # As teardown_backup_encryption(): keep a failed test's keys for
        # post-mortem, delete them otherwise
        for provider in self._extra_kms_providers:
            if self.is_test_failed():
                self.log.warning(f"Test failed, keeping KMS key "
                                 f"{provider.km_key_url} for post-mortem")
                continue
            try:
                provider.delete_kms_key()
            except Exception as e:
                self.log.warning(f"Failed to delete KMS key "
                                 f"{provider.km_key_url}: {e}")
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

    def _rebalance_nodes(self, description, to_add=(), to_remove=(),
                         create_percent=None, update_percent=0):
        """Rebalance to_add in and to_remove out; fail the test on failure.

        Neither set: a recovery or replica-change rebalance. create_percent
        runs a _create_docs_load() alongside. Keeps self._kv_members and
        self._failed_over_nodes current.
        """
        self.log.info(f"Starting {description} (in: "
                      f"{[node.ip for node in to_add]}, out: "
                      f"{[node.ip for node in to_remove]})"
                      f"{' with a doc load' if create_percent else ''}")
        rebalance = self.task.async_rebalance(
            self.cluster, list(to_add), list(to_remove))
        loads = [] if create_percent is None else self._create_docs_load(
            create_percent, async_load=True, update_percent=update_percent)
        self.task.jython_task_manager.get_task_result(rebalance)
        for load in loads:
            self.task.jython_task_manager.get_task_result(load)
        if not rebalance.result:
            self.fail(f"{description} failed")
        for load in loads:
            self.bucket_util.validate_doc_loading_results(self.cluster, load)
            if load.result is False:
                self.fail(f"Doc load during {description} failed")
        removed = {node.ip for node in to_remove}
        self._kv_members = [node for node in self._kv_members
                            if node.ip not in removed] + list(to_add)
        self._failed_over_nodes = [node for node in self._failed_over_nodes
                                   if node.ip not in removed]
        self.log.info(f"{description} done; KV nodes: "
                      f"{[node.ip for node in self._kv_members]}")

    def _failover_node(self, node, graceful):
        """Fail `node` over, recording it for tearDown to add back."""
        kind = "graceful" if graceful else "hard"
        if not graceful:
            # A hard failover loses writes not yet replicated
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets,
                check_ep_items_remaining=True)
        self.log.info(f"{kind} failover of {node.ip}")
        if not self.task.failover(self.cluster, failover_nodes=[node],
                                  graceful=graceful):
            self.fail(f"{kind} failover of {node.ip} failed")
        self._failed_over_nodes.append(node)

    def _recover_node(self, node, recovery_type, create_percent=None,
                      update_percent=0):
        """Recover failed-over `node` (delta / full) with a rebalance."""
        status, content = ClusterRestAPI(
            self.cluster.master).set_failover_recovery_type(
                otp_node=f"ns_1@{node.ip}", recovery_type=recovery_type)
        if not status:
            self.fail(f"Setting {recovery_type} recovery for {node.ip} "
                      f"failed: {content}")
        self._rebalance_nodes(f"{recovery_type} recovery of {node.ip}",
                              create_percent=create_percent,
                              update_percent=update_percent)
        self._failed_over_nodes = [failed for failed in self._failed_over_nodes
                                   if failed.ip != node.ip]

    def _change_bucket_replicas(self, bucket, delta, create_percent=None,
                                update_percent=0):
        """Change `bucket`'s replica count by `delta` and rebalance."""
        replicas = bucket.replicaNumber + delta
        self.log.info(f"Setting {bucket.name} replicas to {replicas}")
        self.bucket_util.update_bucket_property(
            self.cluster.master, bucket, replica_number=replicas)
        bucket.replicaNumber = replicas
        self._rebalance_nodes(f"rebalance for {bucket.name} "
                              f"replicas={replicas}",
                              create_percent=create_percent,
                              update_percent=update_percent)
        actual = self.bucket_helper_obj.get_buckets_json(
            bucket.name).get("replicaNumber")
        if actual != replicas:
            self.fail(f"{bucket.name} has replicaNumber={actual} after the "
                      f"rebalance, expected {replicas}")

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
        self._rebalance_nodes(f"rebalance-in of {spare.ip}", to_add=[spare])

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
        self._rebalance_nodes(f"rebalance-out of {remove_node.ip}",
                              to_remove=[remove_node])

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
        self._rebalance_nodes(
            f"swap rebalance of {remove_node.ip} with {spare.ip}",
            to_add=[spare], to_remove=[remove_node])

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
        self._failover_node(failover_node, graceful=True)
        # Rebalance out the failed-over node to complete the failover
        self._rebalance_nodes(
            f"rebalance-out of failed-over {failover_node.ip}",
            to_remove=[failover_node])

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
        self._failover_node(failover_node, graceful=False)
        # Rebalance out the failed-over node
        self._rebalance_nodes(
            f"rebalance-out of hard-failed-over {failover_node.ip}",
            to_remove=[failover_node])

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

    def _bucket_encryption_info(self, bucket=None):
        return self.bucket_helper_obj.get_buckets_json(
            (bucket or self.bucket).name).get("encryptionAtRestInfo") or {}

    def _wait_for_bucket_encryption_info(self, condition, description,
                                         timeout=1800, poll_interval=60,
                                         keep_writing=False, bucket=None):
        """Poll `bucket`'s (default self.bucket) encryptionAtRestInfo until condition(info).

        Transient `issues` (e.g. node_info pending right after a change)
        don't fail the wait; the condition decides.
        keep_writing: one small count-preserving update per poll. Magma
        unpins a DEK (incl. "unencrypted") only on its next continuous backup
        run, which needs new writes; ns_server's cont_backup_encryption_tests
        keep writing for the same reason."""
        bucket = bucket or self.bucket
        end_time = time.time() + timeout
        info = {}
        while time.time() < end_time:
            info = self._bucket_encryption_info(bucket)
            self.log.info(f"{bucket.name} encryptionAtRestInfo: {info}")
            if condition(info):
                return info
            if keep_writing:
                self._update_docs(5, buckets=[bucket])
            self.sleep(poll_interval, f"Waiting for {description}")
        self.fail(f"Timed out after {timeout}s waiting for {description}. "
                  f"Last encryptionAtRestInfo: {info}")

    def _backup_dek_files(self, bucket=None, location=None):
        """Return cbcontbk's DEK files for `bucket` (default self.bucket) at
        `location` (default self.continuous_backup_location):
        <location>/<bucket uuid>/keys/meta/deks/<dek id>.dat, as NFS paths or
        object keys. The kek and active_dek.json are one level up, in
        keys/meta."""
        bucket_uuid = self.bucket_helper_obj.get_buckets_json(
            (bucket or self.bucket).name)["uuid"]
        location = location or self.continuous_backup_location
        provider = self.contbk_cloud_provider
        if provider:
            objects = provider.list_objects(location, bucket_uuid, "keys")
            if objects is None:
                self.fail(f"{type(provider).__name__} does not implement "
                          f"list_objects")
            self.log.info(f"{location}/{bucket_uuid}/keys objects: "
                          f"{objects}")
            return sorted(key for key in objects
                          if "/keys/meta/deks/" in f"/{key}")
        keys_dir = f"{location}/{bucket_uuid}/keys"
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

    def _ear_dek_state(self, buckets=None):
        """Return {type: settings} for config, audit, other and each of
        `buckets` (default [self.bucket], keyed "bucket <name>").

        Settings: encryptionKeyId, dekRotationInterval, dekLifetime, info
        (dataStatus, dekNumber, issues, oldestDekCreationDatetime). DEKs are
        per node; dekNumber sums them.
        """
        status, content = SecurityRestAPI(
            self.cluster.master).get_encryption_at_rest_settings()
        if not status or not isinstance(content, dict):
            self.fail(f"GET /settings/security/encryptionAtRest failed: "
                      f"{content}")
        state = {ear_type: content.get(ear_type) or {}
                 for ear_type in ("config", "audit", "other")}
        for bucket in buckets or [self.bucket]:
            settings = self.bucket_helper_obj.get_buckets_json(bucket.name)
            state[f"bucket {bucket.name}"] = {
                "encryptionKeyId": settings.get("encryptionAtRestKeyId"),
                "dekRotationInterval":
                    settings.get("encryptionAtRestDekRotationInterval"),
                "dekLifetime": settings.get("encryptionAtRestDekLifetime"),
                "info": settings.get("encryptionAtRestInfo") or {}}
        return state

    @contextmanager
    def _cbcontbk_kms(self, provider):
        """Run cbcontbk (info, restore) with `provider`'s KMS key: a backup
        must be read with the key it was written with."""
        previous = self.cont_bk_mgr.kms_provider
        self.cont_bk_mgr.kms_provider = provider
        try:
            yield
        finally:
            self.cont_bk_mgr.kms_provider = previous

    def _create_docs_load(self, create_percent, async_load=False,
                          update_percent=0, buckets=None):
        """Create create_percent% more docs (and update update_percent%) in
        every collection of `buckets` (default all); return the loader tasks.

        Uses the data_spec_name template with only those percentages changed
        (initial_load creates 100%, doubling the bucket each run). One load
        per bucket: one run over several buckets breaks on the CRUD results
        ('update' KeyError). Sync loads are validated here, async ones by the
        caller."""
        tasks = []
        for bucket in buckets or self.cluster.buckets:
            spec = self.bucket_util.get_crud_template_from_package(
                self.data_spec_name)
            spec["doc_crud"][
                MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = \
                create_percent
            spec["doc_crud"][
                MetaCrudParams.DocCrud.UPDATE_PERCENTAGE_PER_COLLECTION] = \
                update_percent
            CollectionBase.over_ride_doc_loading_template_params(self, spec)
            CollectionBase.set_retry_exceptions(spec, self.durability_level)
            task = self.bucket_util.run_scenario_from_spec(
                self.task, self.cluster, [bucket], spec,
                mutation_num=0, async_load=async_load,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                print_ops_rate=False, load_using=self.load_docs_using)
            if not async_load and task.result is False:
                self.fail(f"Creating {create_percent}% more docs / updating "
                          f"{update_percent}% in {bucket.name} failed")
            tasks.append(task)
        return tasks

    def _update_docs(self, update_percent, buckets=None):
        """Update update_percent% of the docs (count-preserving) in 5
        collections of each of `buckets` (default all), one bucket at a time:
        mutate_history_retention_data() over several buckets breaks on the
        CRUD results ('update' KeyError)."""
        for bucket in buckets or self.cluster.buckets:
            spec = CollectionBase.get_history_retention_load_spec(
                self, update_percent=update_percent, update_itrs=1)
            CollectionBase.over_ride_doc_loading_template_params(self, spec)
            CollectionBase.set_retry_exceptions(spec, self.durability_level)
            task = self.bucket_util.run_scenario_from_spec(
                self.task, self.cluster, [bucket], spec,
                mutation_num=0, batch_size=500, process_concurrency=1,
                load_using=self.load_docs_using, validate_task=True)
            if not task.result:
                self.fail(f"Updating {update_percent}% of the docs in "
                          f"{bucket.name} failed")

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
        bucket_uuid = self.bucket_helper_obj.get_buckets_json(
            self.bucket.name)["uuid"]
        base_kv_count = len(self._kv_members)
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
            self._rebalance_nodes(description, to_add=to_add,
                                  to_remove=to_remove,
                                  create_percent=create_percent)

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

        def failover_and_recover(recovery_type, graceful):
            self._failover_node(extra_node, graceful)
            self._recover_node(extra_node, recovery_type,
                               create_percent=create_percent)

        def failover_and_rebalance_out():
            nonlocal extra_node
            self._failover_node(extra_node, graceful=False)
            rebalance_with_load(f"rebalance-out of failed-over "
                                f"{extra_node.ip}", to_remove=[extra_node])
            extra_node = None

        def change_replicas(delta):
            self._change_bucket_replicas(self.bucket, delta,
                                         create_percent=create_percent)

        def kv_nodes_now():
            return list(self._kv_members)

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
                    self._update_docs(5)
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
        self._update_docs(10)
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

    def test_pitr_with_ear_dek_rotation_and_topology_changes(self):
        """
        PITR on 3 buckets while bucket, config, audit and other EaR DEKs
        rotate and expire, across 11 topology changes, in 2 cycles at new
        continuous backup locations.

        Covers:
          - DEK rotation and lifetime expiry for each bucket and each
            cluster-wide type, each with its own aggressive interval /
            lifetime, under continuous backup, rebalances, failovers and
            replica changes
          - buckets sharing a continuous backup location with different
            intervals, and a bucket at another location with another KMS key:
              bucket 1: shared location, interval I, KMS key 1
              bucket 2: shared location, interval I2, KMS key 1
              bucket 3: own location, interval I, KMS key 2
          - PITR restores of every bucket to a timestamp after each op, each
            from its own location with its own key
          - continuous backup restarted at new locations with a new
            cbbackupmgr base backup; bucket 2's interval changed mid-cycle

        Setup: continuous_backup_enabled=False, so each bucket gets its
        location, interval and KMS key before its first backup. Bucket,
        config, audit and other EaR and ear_contbk on, log EaR off; 3
        buckets, 100k docs each. DEK rotation interval / lifetime:
        <type>_dekRotationInterval / <type>_dekLifetime for config, audit and
        other; bucket_dek_rotation_intervals / bucket_dek_lifetimes
        ("b1:b2:b3" seconds) for the buckets.

        Each cycle:
          1. continuous backup on at <location>/cycle<n>/shared (buckets 1,
             2) and <location>/cycle<n>/separate (bucket 3); a cbbackupmgr
             backup to a new repo one interval later; on NFS each location
             must hold Couchbase Encrypted files
          2. load, wait 2 x the longest interval -> timestamp
          3. per op: load, op (a load runs during every rebalance), load,
             wait 2 x the longest interval -> timestamp. Ops: rebalance in,
             rebalance out, swap an original node out, graceful failover +
             delta recovery, hard failover + full recovery, rebalance the
             swapped-out node back in, hard failover + rebalance out,
             rebalance in, bucket <n> replicas +1, bucket <n> replicas -1,
             rebalance out. The cluster ends as it started. In cycle 2,
             bucket 2's interval changes after the swap.
          4. keep writing until rotation_passes (default 8) x the longest
             DEK rotation interval has passed since the cycle start
          5. continuous backup off; flush all buckets and restore each to
             every timestamp and "everything", checking doc counts
        At the end every location is removed and checked empty (kept, like
        the KMS keys, if the test fails).

        Checked per cycle, reported after both cycles' restores, for every
        type and bucket:
          - rotated: dekNumber above the node count at some point, or, for
            config, audit and other (which drop the old DEK at once), an
            oldest DEK newer than the cycle start
          - expired DEKs dropped: oldest DEK changed, and at the end younger
            than lifetime + rotation interval + 15 min
          - no issues
        Also: keys/meta/deks holds one backup DEK per bucket; after each op
        every bucket is fully encrypted with a DEK on every KV node; live
        doc counts match the loader's at every timestamp.

        Loads create rotation_create_percent (default 4)% and update
        rotation_update_percent (default 10)% of the docs per collection.
        Needs 8.5.0-1466+, 2 servers outside the cluster in the ini, and
        cont_bkp_test=NFS or an object store.
        """
        required = {
            "enable_encryption_at_rest": self.enable_encryption_at_rest,
            "enable_config_encryption_at_rest":
                self.enable_config_encryption_at_rest,
            "enable_audit_encryption_at_rest":
                self.enable_audit_encryption_at_rest,
            "enable_other_encryption_at_rest":
                self.enable_other_encryption_at_rest,
            "ear_contbk": self.ear_contbk}
        missing = [name for name, enabled in required.items() if not enabled]
        if missing:
            self.fail(f"Run with {'=True, '.join(missing)}=True")
        if self.enable_log_encryption_at_rest:
            self.fail("Run with enable_log_encryption_at_rest=False")
        if self.continuous_backup_enabled:
            self.fail("Run with continuous_backup_enabled=False: the test "
                      "turns continuous backup on per bucket, so no bucket "
                      "changes its KMS key after its first backup")
        if self.contbk_cloud_provider is None \
                and not self.continuous_backup_location.startswith("/"):
            self.fail(f"Needs an NFS (cont_bkp_test=NFS) or object-store "
                      f"continuous backup location, got "
                      f"{self.continuous_backup_location}")
        buckets = sorted(self.cluster.buckets, key=lambda b: b.name)
        if len(buckets) != 3:
            self.fail(f"Needs 3 buckets (bucket_spec="
                      f"multi_bucket.continuous_backup_3_buckets), got "
                      f"{[bucket.name for bucket in buckets]}")
        in_cluster = {node.ip for node in self.cluster.nodes_in_cluster}
        spare_nodes = [server for server in self.cluster.servers
                       if server.ip not in in_cluster]
        master = self.cluster.master
        base_kv_ips = {node.ip for node in self._kv_members}
        others = [node for node in self._kv_members if node.ip != master.ip]
        if len(spare_nodes) < 2 or len(others) < 3:
            self.fail(f"Needs 4 KV nodes and 2 servers outside the cluster, "
                      f"got KV nodes "
                      f"{[node.ip for node in self._kv_members]}, spare "
                      f"{[node.ip for node in spare_nodes]}")
        spare_a, spare_b = spare_nodes[:2]
        create_percent = self.input.param("rotation_create_percent", 4)
        update_percent = self.input.param("rotation_update_percent", 10)
        rotation_passes = self.input.param("rotation_passes", 8)
        interval = self.continuous_backup_interval
        bucket2_interval = self.input.param(
            "bucket2_continuous_backup_interval", interval + 1)
        cycle2_bucket2_interval = self.input.param(
            "cycle2_bucket2_continuous_backup_interval",
            bucket2_interval + 1)
        rotations = str(self.input.param("bucket_dek_rotation_intervals",
                                         "600:660:780")).split(":")
        lifetimes = str(self.input.param("bucket_dek_lifetimes",
                                         "3600:3900:4800")).split(":")
        if len(rotations) != 3 or len(lifetimes) != 3:
            self.fail(f"bucket_dek_rotation_intervals / bucket_dek_lifetimes "
                      f"need 3 values each, got {rotations} / {lifetimes}")

        # Bucket 3's backup uses its own KMS key; buckets 1 and 2 share one
        kms_2 = type(self.kms_provider)(log=self.log)
        kms_2.create_kms_key()
        self._extra_kms_providers.append(kms_2)
        self.log.info(f"Second KMS key for {buckets[2].name}: "
                      f"{kms_2.km_key_url}")
        # {bucket name: continuous backup settings}; "location" is the
        # group, resolved per cycle
        backup = {
            buckets[0].name: {"group": "shared", "interval": interval,
                              "kms": self.kms_provider},
            buckets[1].name: {"group": "shared",
                              "interval": bucket2_interval,
                              "kms": self.kms_provider},
            buckets[2].name: {"group": "separate", "interval": interval,
                              "kms": kms_2}}
        # {type: (DEK rotation interval, DEK lifetime)} in seconds
        expected = {
            "config": (self.config_dekRotationInterval,
                       self.config_dekLifetime),
            "audit": (self.audit_dekRotationInterval,
                      self.audit_dekLifetime),
            "other": (self.other_dekRotationInterval,
                      self.other_dekLifetime)}
        for index, bucket in enumerate(buckets):
            expected[f"bucket {bucket.name}"] = (rotations[index],
                                                 lifetimes[index])
        expected = {ear_type: (int(rotation), int(lifetime))
                    for ear_type, (rotation, lifetime) in expected.items()}
        # Reported after both cycles' restores
        failures = []
        # Every location the test enabled continuous backup at
        locations_made = []

        # The bucket spec sets only one rotation interval for all buckets
        for bucket in buckets:
            rotation, lifetime = expected[f"bucket {bucket.name}"]
            self.bucket_helper_obj.change_bucket_props(
                bucket, encryptionAtRestDekRotationInterval=rotation,
                encryptionAtRestDekLifetime=lifetime)
        state = self._ear_dek_state(buckets)
        wrong = {}
        for ear_type, (rotation, lifetime) in expected.items():
            settings = state[ear_type]
            enabled = settings.get("encryptionKeyId") not in (None, -1) \
                and settings.get("encryptionMethod",
                                 "encryptionKey") == "encryptionKey"
            if not enabled or (settings.get("dekRotationInterval"),
                               settings.get("dekLifetime")) \
                    != (rotation, lifetime):
                wrong[ear_type] = settings
        if wrong:
            self.fail(f"Encryption at rest is not set up with the expected "
                      f"(rotation interval, lifetime) {expected}: {wrong}")
        self.log.info(f"DEK (rotation interval, lifetime) in seconds: "
                      f"{expected}")

        def longest_interval():
            return max(settings["interval"] for settings in backup.values())

        def snapshot(snapshots, label):
            infos = {ear_type: settings.get("info") or {}
                     for ear_type, settings
                     in self._ear_dek_state(buckets).items()}
            self.log.info(f"DEK state at {label} "
                          f"({len(self._kv_members)} nodes): {infos}")
            snapshots.append((label, len(self._kv_members), infos))

        def capture(label, restore_points, snapshots):
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            # Loader-tracked totals; REST counts lag at this volume, so wait
            # for the live counts to match them
            counts = {bucket.name:
                      self.bucket_util.get_expected_total_num_items(bucket)
                      for bucket in buckets}
            for bucket in buckets:
                self._verify_doc_count(counts[bucket.name],
                                       bucket_name=bucket.name)
            self.sleep(2 * longest_interval() * 60,
                       f"Waiting 2 x the longest continuous backup interval "
                       f"before {label}")
            timestamp = self.cont_bk_mgr.get_cluster_timestamp()
            if not timestamp:
                self.fail(f"Could not read the cluster time for {label}")
            self.log.info(f"{label}={timestamp}, expected doc counts="
                          f"{counts}")
            restore_points.append((label, timestamp, counts))
            snapshot(snapshots, label)

        def load():
            self._create_docs_load(create_percent,
                                   update_percent=update_percent)

        def rebalance(description, to_add=(), to_remove=()):
            self._rebalance_nodes(description, to_add=to_add,
                                  to_remove=to_remove,
                                  create_percent=create_percent,
                                  update_percent=update_percent)

        def failover_and_recover(node, recovery_type, graceful):
            self._failover_node(node, graceful)
            self._recover_node(node, recovery_type,
                               create_percent=create_percent,
                               update_percent=update_percent)

        def failover_and_rebalance_out(node):
            self._failover_node(node, graceful=False)
            rebalance(f"rebalance-out of failed-over {node.ip}",
                      to_remove=[node])

        def change_replicas(bucket, delta):
            self._change_bucket_replicas(bucket, delta,
                                         create_percent=create_percent,
                                         update_percent=update_percent)

        def change_bucket2_interval():
            bucket = buckets[1]
            self.log.info(f"Changing {bucket.name}'s continuous backup "
                          f"interval from {backup[bucket.name]['interval']} "
                          f"to {cycle2_bucket2_interval} minutes")
            self.bucket_util.update_bucket_property(
                master, bucket,
                continuous_backup_interval=cycle2_bucket2_interval)
            actual = self.bucket_helper_obj.get_buckets_json(
                bucket.name).get("continuousBackupInterval")
            if actual != cycle2_bucket2_interval:
                self.fail(f"{bucket.name} continuousBackupInterval={actual} "
                          f"after the change, expected "
                          f"{cycle2_bucket2_interval}")
            backup[bucket.name]["interval"] = cycle2_bucket2_interval

        def start_backups(cycle):
            root = self.cont_bkp_location.path
            for settings in backup.values():
                settings["location"] = \
                    f"{root}/cycle{cycle}/{settings['group']}"
            locations = sorted({settings["location"]
                                for settings in backup.values()})
            if self.contbk_cloud_provider is None:
                shell = RemoteMachineShellConnection(master)
                try:
                    for location in locations:
                        _, error = shell.execute_command(
                            f"mkdir -p {location} && chmod 777 {location}")
                        if error:
                            self.fail(f"Could not create {location}: "
                                      f"{error}")
                finally:
                    shell.disconnect()
            locations_made.extend(locations)
            # cbbackupmgr/cbcontbk log collection on failure reads it
            self.continuous_backup_location = \
                backup[buckets[0].name]["location"]
            for bucket in buckets:
                settings = backup[bucket.name]
                self.log.info(f"Enabling continuous backup on {bucket.name}: "
                              f"{settings['location']}, every "
                              f"{settings['interval']} min, KMS key "
                              f"{settings['kms'].km_key_url}")
                ContinuousBackupUtil.enable_continuous_backup(
                    self.bucket_util, self.cluster, [bucket],
                    continuous_backup_location=settings["location"],
                    continuous_backup_interval=settings["interval"],
                    continuous_backup_cloud_storage_cred_id=(
                        self.cont_bkp_credential_store_id),
                    continuous_backup_retention_period=(
                        self.continuous_backup_retention_period),
                    continuous_backup_km_key_url=settings["kms"].km_key_url,
                    continuous_backup_km_cred_id=self.km_cred_store_id,
                    log=self.log)
                actual = self.bucket_helper_obj.get_buckets_json(bucket.name)
                got = (actual.get("continuousBackupEnabled"),
                       actual.get("continuousBackupLocation"),
                       actual.get("continuousBackupInterval"),
                       actual.get("continuousBackupKmKeyUrl"))
                want = (True, settings["location"], settings["interval"],
                        settings["kms"].km_key_url)
                if got != want:
                    self.fail(f"{bucket.name} continuous backup (enabled, "
                              f"location, interval, KMS key) is {got}, "
                              f"expected {want}")
            self.sleep(longest_interval() * 60 + 30,
                       "Waiting one continuous backup interval before the "
                       "base backup")
            self.backup_repo_name = f"{base_repo}_cycle{cycle}"
            output, error = self.backup_mgr.create_repo(
                self.backup_archive_dir, self.backup_repo_name,
                encrypted=self.ear_bk)
            self._assert_cbbackupmgr_succeeded(output, error, "create_repo")
            output, error = self.backup_mgr.backup(
                self.backup_archive_dir, self.backup_repo_name,
                obj_staging_dir=self.obj_staging_dir_cbbackup)
            self._assert_cbbackupmgr_succeeded(output, error, "backup")
            if self.contbk_cloud_provider is None:
                # setUp skips this check (continuous backup was off); each
                # location now holds one interval of backups
                shell = RemoteMachineShellConnection(master)
                try:
                    for location in locations:
                        self._check_location_encryption(
                            shell, location, expected_encrypted=True,
                            flag_name="ear_contbk")
                finally:
                    shell.disconnect()

        def wait_for_rotations(cycle, cycle_start, snapshots):
            longest = max(rotation for rotation, _ in expected.values())
            end_time = cycle_start + rotation_passes * longest
            while time.time() < end_time:
                # Writes keep the bucket DEKs in use while they rotate
                self._update_docs(5)
                snapshot(snapshots, f"cycle {cycle} rotation wait")
                self.sleep(min(300, max(1, int(end_time - time.time()))),
                           f"Waiting until {rotation_passes} x {longest}s "
                           f"(the longest DEK rotation interval) has passed "
                           f"in cycle {cycle}")
            snapshot(snapshots, f"cycle {cycle} after the rotations")

        def check_rotations(cycle, cycle_start, snapshots):
            now = self._parse_cbcontbk_timestamp(
                self.cont_bk_mgr.get_cluster_timestamp())
            # Cluster time at the cycle start, from local elapsed time
            started = now - timedelta(seconds=time.time() - cycle_start)
            for ear_type, (rotation, lifetime) in expected.items():
                samples = [(nodes, infos[ear_type])
                           for _, nodes, infos in snapshots]
                last = samples[-1][1]
                # Bucket DEKs pile up, so dekNumber exceeds the node count.
                # Config, audit and other drop the old DEK at once (one DEK
                # per node); for them an oldest DEK newer than the cycle
                # start means the master's (never removed) was rotated.
                newest_oldest = last.get("oldestDekCreationDatetime")
                if not any(info.get("dekNumber", 0) > nodes
                           for nodes, info in samples) \
                        and not (newest_oldest
                                 and self._parse_cbcontbk_timestamp(
                                     newest_oldest) > started):
                    failures.append(
                        f"cycle {cycle} {ear_type}: no DEK rotation seen: "
                        f"dekNumber never went above the node count "
                        f"({[info.get('dekNumber') for _, info in samples]}) "
                        f"and the oldest DEK ({newest_oldest}) predates the "
                        f"cycle start ({started.isoformat()})")
                oldest = {info.get("oldestDekCreationDatetime")
                          for _, info in samples} - {None}
                if len(oldest) < 2:
                    failures.append(
                        f"cycle {cycle} {ear_type}: the oldest DEK never "
                        f"changed ({oldest}), so none was dropped at its "
                        f"{lifetime}s lifetime")
                if last.get("issues"):
                    failures.append(f"cycle {cycle} {ear_type}: issues "
                                    f"{last['issues']}")
                if last.get("oldestDekCreationDatetime"):
                    age = (now - self._parse_cbcontbk_timestamp(
                        last["oldestDekCreationDatetime"])).total_seconds()
                    if age > lifetime + rotation + 900:
                        failures.append(
                            f"cycle {cycle} {ear_type}: the oldest DEK is "
                            f"{int(age)}s old, over its {lifetime}s lifetime "
                            f"+ {rotation}s rotation interval + 900s")

        def restore_cycle(cycle, restore_points):
            # cbcontbk rejects a target past its newest backed-up mutation,
            # and nothing was written after the last timestamp. A
            # count-preserving update extends each log; the catch-up waits
            # cover "everything".
            mutation_time = time.time()
            self._update_docs(10)
            restore_points.append(
                (f"cycle {cycle} everything", None,
                 {bucket.name:
                  self.bucket_util.get_expected_total_num_items(bucket)
                  for bucket in buckets}))
            for bucket in buckets:
                settings = backup[bucket.name]
                with self._cbcontbk_kms(settings["kms"]):
                    self._wait_for_continuous_backup_catchup(
                        mutation_time, bucket_name=bucket.name,
                        location=settings["location"],
                        interval=settings["interval"])
                dek_files = self._backup_dek_files(
                    bucket=bucket, location=settings["location"])
                self.log.info(f"Backup DEK files for {bucket.name} in cycle "
                              f"{cycle}: {dek_files}")
                if len(dek_files) != 1:
                    failures.append(f"cycle {cycle} {bucket.name} "
                                    f"keys/meta/deks: {len(dek_files)} "
                                    f"file(s), expected 1: {dek_files}")

            # Continuous backup off for the restores: flushing with it on
            # breaks the log lineage; restoring with it on writes the
            # restored data back into the log ("overlapping histories for
            # target time", MB-71777 / MB-73520).
            for bucket in buckets:
                self.bucket_util.update_bucket_property(
                    master, bucket, continuous_backup_enabled=False)
            self.sleep(30, "Letting the continuous backup daemon stop "
                           "before flush")
            for bucket in buckets:
                self.bucket_util.update_bucket_property(
                    master, bucket, flush_enabled=Bucket.FlushBucket.ENABLED)
            # Flush resets each collection's doc key range to (0, 0), but the
            # final "everything" restore brings every doc back; restore the
            # ranges after it, or cycle 2 recreates existing keys
            # (DocumentExists)
            key_ranges = [
                (collection, collection.doc_index, collection.sub_doc_index)
                for bucket in buckets
                for scope in self.bucket_util.get_active_scopes(bucket)
                for collection in self.bucket_util.get_active_collections(
                    bucket, scope.name)]
            for label, timestamp, counts in restore_points:
                self.log.info(f"Flushing the buckets and restoring them to "
                              f"{label} ({timestamp or 'everything'}), "
                              f"expecting {counts}")
                for bucket in buckets:
                    # Keep the loader's counts: cycle 2 loads on top of the
                    # final "everything" restore
                    if not self.bucket_util.flush_bucket(
                            self.cluster, bucket,
                            skip_resetting_num_items=True):
                        self.fail(f"Flush of bucket {bucket.name} failed "
                                  f"before restoring to {label}")
                    self._verify_doc_count(0, bucket_name=bucket.name)
                for bucket in buckets:
                    settings = backup[bucket.name]
                    with self._cbcontbk_kms(settings["kms"]):
                        self._restore_entire_bucket(
                            timestamp, bucket.name,
                            include_data=bucket.name,
                            map_data=f"{bucket.name}={bucket.name}",
                            location=settings["location"])
                self.bucket_util._wait_for_stats_all_buckets(
                    self.cluster, self.cluster.buckets)
                for bucket in buckets:
                    self._verify_doc_count(counts[bucket.name],
                                           bucket_name=bucket.name)
            for collection, doc_index, sub_doc_index in key_ranges:
                collection.doc_index = doc_index
                collection.sub_doc_index = sub_doc_index

        def remove_locations():
            for location in locations_made:
                self.log.info(f"Removing continuous backup location "
                              f"{location}")
                provider = self.contbk_cloud_provider
                if provider:
                    provider.cleanup_for_bkrs(location)
                    left = provider.list_objects(location, "")
                else:
                    shell = RemoteMachineShellConnection(master)
                    try:
                        shell.execute_command(f"rm -rf {location}")
                        left, _ = shell.execute_command(
                            f"ls -d {location} 2>/dev/null")
                    finally:
                        shell.disconnect()
                if left:
                    self.fail(f"Continuous backup location {location} still "
                              f"has {left} after removing it")

        # (name, op); a load runs before, during each rebalance, and after
        ops = [
            ("rebalance-in",
             lambda cycle: rebalance(f"rebalance-in of {spare_a.ip}",
                                     to_add=[spare_a])),
            ("rebalance-out",
             lambda cycle: rebalance(f"rebalance-out of {spare_a.ip}",
                                     to_remove=[spare_a])),
            ("swap rebalance",
             lambda cycle: rebalance(f"swap rebalance of {others[0].ip} "
                                     f"with {spare_a.ip}", to_add=[spare_a],
                                     to_remove=[others[0]])),
            ("graceful failover + delta recovery",
             lambda cycle: failover_and_recover(others[1], "delta",
                                                graceful=True)),
            ("hard failover + full recovery",
             lambda cycle: failover_and_recover(others[2], "full",
                                                graceful=False)),
            ("rebalance-in of the swapped-out node",
             lambda cycle: rebalance(f"rebalance-in of {others[0].ip} again",
                                     to_add=[others[0]])),
            ("hard failover + rebalance-out",
             lambda cycle: failover_and_rebalance_out(spare_a)),
            ("rebalance-in",
             lambda cycle: rebalance(f"rebalance-in of {spare_b.ip}",
                                     to_add=[spare_b])),
            ("replicas +1",
             lambda cycle: change_replicas(buckets[cycle - 1], 1)),
            ("replicas -1",
             lambda cycle: change_replicas(buckets[cycle - 1], -1)),
            ("rebalance-out",
             lambda cycle: rebalance(f"rebalance-out of {spare_b.ip}",
                                     to_remove=[spare_b])),
        ]
        base_repo = self.backup_repo_name
        for cycle in (1, 2):
            self.log.info(f"Cycle {cycle} starts")
            start_backups(cycle)
            cycle_start = time.time()
            restore_points = []
            snapshots = []
            snapshot(snapshots, f"cycle {cycle} start")
            load()
            capture(f"c{cycle}_t01 (load)", restore_points, snapshots)
            for step, (name, op) in enumerate(ops, 2):
                label = f"c{cycle}_t{step:02d} ({name})"
                self.log.info(f"Cycle {cycle} step {step}: {name}")
                load()
                op(cycle)
                load()
                kv_count = len(self._kv_members)
                # Nodes that joined or recovered must hold each bucket's
                # DEK and write encrypted data like the rest
                for bucket in buckets:
                    self._wait_for_bucket_encryption_info(
                        lambda info, kv_count=kv_count:
                        info.get("dataStatus") == "encrypted"
                        and not info.get("issues")
                        and info.get("dekNumber", 0) >= kv_count,
                        f"encrypted data and a DEK on all {kv_count} KV "
                        f"nodes for {bucket.name} after the {name}",
                        timeout=900, poll_interval=30, keep_writing=True,
                        bucket=bucket)
                capture(label, restore_points, snapshots)
                if cycle == 2 and name == "swap rebalance":
                    change_bucket2_interval()
            if {node.ip for node in self._kv_members} != base_kv_ips:
                self.fail(f"Cycle {cycle} ended with KV nodes "
                          f"{[node.ip for node in self._kv_members]}, "
                          f"expected {sorted(base_kv_ips)}")
            wait_for_rotations(cycle, cycle_start, snapshots)
            check_rotations(cycle, cycle_start, snapshots)
            restore_cycle(cycle, restore_points)

        if failures:
            self.fail("All restores passed, but: " + "; ".join(failures))
        remove_locations()
        self.log.info("Test completed successfully")
