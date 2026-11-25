"""
Continuous backup / PITR under KV rate limiting (8.5+).

See backup_restore/backup_throttling_base.py for what the server is expected
to do and for the throttle_* conf params. In short: the continuous backup's
DCP streams and a PITR restore's writes are throttled like any other client
of the bucket (MB-70229). So these tests check that PITR stays correct while
the source and restore buckets are throttled: the continuous log keeps up, a
restore to a timestamp brings back exactly the data present at that time,
and nothing is rejected.

The limits are applied after setUp's initial load and traditional backup.
The loads the tests run themselves are under the limit on purpose: the
continuous log has to keep up with a throttled bucket.

PITR is supported only on Magma buckets; use
bucket_spec=single_bucket.continuous_backup_tests.
"""

import time

from backup_restore.backup_throttling_base import BackupThrottlingMixin
from backup_restore.continuous_backup.continuous_backup_cluster_ops_test \
    import ContinuousBackupClusterOpsTest
from pytests.bucket_collections.collections_base import CollectionBase
from throttling_helper import ThrottlingHelper


class ContinuousBackupThrottlingTest(BackupThrottlingMixin,
                                     ContinuousBackupClusterOpsTest):
    """Built on ContinuousBackupClusterOpsTest for its failover bookkeeping
    and restore-to-new-bucket helpers."""

    def setUp(self):
        super(ContinuousBackupThrottlingTest, self).setUp()
        self.throttle_setup()

    def tearDown(self):
        try:
            self.throttle_teardown()
        finally:
            super(ContinuousBackupThrottlingTest, self).tearDown()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _create_throttled_restore_bucket(self, name):
        self._create_restore_bucket(name)
        restore_bucket = self.bucket_util.get_bucket_obj(
            self.cluster.buckets, name)
        if restore_bucket is None:
            self.fail(f"Restore bucket {name} was not created")
        self._limit_bucket(restore_bucket)
        return restore_bucket

    def _settle(self, label):
        """Load under throttling, then wait for the continuous log to cover
        it. Returns (timestamp, item count) right after it is covered."""
        self._load_data_and_get_count()
        # No time: wait from now, after the load (see the helper)
        self._wait_for_continuous_backup_catchup()
        timestamp = self.cont_bk_mgr.get_cluster_timestamp()
        count = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        self.log.info(f"{label}: timestamp {timestamp}, count {count}")
        return timestamp, count

    def _extend_log_past(self, label):
        """cbcontbk rejects a PITR target past its newest backed-up
        mutation, so a timestamp with no mutation after it cannot be
        restored to. One light update pass, which keeps the item count, and
        a catch-up make it valid."""
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        self._wait_for_continuous_backup_catchup()
        self.log.info(f"Continuous log now extends past {label}")

    def _pitr_into_throttled_bucket(self, label, timestamp, expected):
        """PITR restore to the timestamp (None for everything) into a new
        bucket that has the limits set. The restore must bring back exactly
        the expected count, under the limit, with nothing rejected and the
        target's limits unchanged. The bucket is deleted afterwards."""
        name = f"restore_throttled_{int(time.time())}"
        self._create_throttled_restore_bucket(name)
        self.log.info(f"PITR to {label} into throttled bucket {name}")
        before = self._counters(name)
        self._pitr_restore_to_new_bucket(name, timestamp)
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self._verify_doc_count(expected, bucket_name=name)
        delta = ThrottlingHelper.counters_delta(before, self._counters(name))
        self.log.info(f"THROTTLE PITR restore to {label}: {delta}")
        self._assert_throttled(f"PITR restore to {label}", delta)
        self._assert_none_rejected(f"PITR restore to {label}", delta)
        self._assert_bucket_limits(
            name, self.throttle_reserved, self.throttle_hard_limit,
            f" after the PITR restore to {label}")
        self._delete_restore_bucket(name)

    def _assert_source_throttled(self, label, before, check_rejected=True):
        """check_rejected=False when nodes joined or left in between:
        reject_count_total is the bucket's, and it moves while the cluster
        changes whatever the backup does."""
        delta = ThrottlingHelper.counters_delta(
            before, self._counters(self.bucket.name))
        self.log.info(f"THROTTLE {label}: {delta}")
        self._assert_throttled(label, delta)
        if check_rejected:
            self._assert_none_rejected(label, delta)

    # ------------------------------------------------------------------
    # Tests
    # ------------------------------------------------------------------

    def test_pitr_under_kv_throttling(self):
        """
        1. Throttle the source bucket, load under the limit, wait for the
           continuous log to cover the load -> T1/C1. A log that falls
           behind for good fails here, on the catch-up timeout.
        2. Load more -> T2/C2, so T1 is a point in the middle of the log.
        3. PITR to T1 into a throttled bucket -> exactly C1.
        4. PITR to everything into a throttled bucket -> exactly C2.
        Throttling must have engaged on the source and on each restore
        target, with nothing rejected.
        """
        self._throttle_bucket(self.bucket)

        source_before = self._counters(self.bucket.name)
        ts_t1, count_c1 = self._settle("T1")
        _, count_c2 = self._settle("T2")
        self._assert_source_throttled(
            "load and continuous backup of the source bucket", source_before)

        self._pitr_into_throttled_bucket("T1", ts_t1, count_c1)
        self._pitr_into_throttled_bucket("everything", None, count_c2)

    def test_pitr_restore_preserves_bucket_throttle_limits(self):
        """
        PRD P1: the bucket's rate limiting settings are backed up, and
        restored when --enable-bucket-config is passed (MB-75048).

        cbcontbk restore with --auto-create-buckets --enable-bucket-config
        creates the target bucket from the bucket settings saved by the
        traditional backup, so the source's throttle limits must come back
        on the bucket it creates.
        """
        self._throttle_bucket(self.bucket)

        # The traditional backup taken in setUp predates the limits; a new
        # one records them
        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # "everything" needs log data newer than that traditional backup
        _, count = self._settle("after the backup with limits")

        restore_name = f"restore_autocreate_{int(time.time())}"
        self.log.info(f"PITR to everything, with cbcontbk creating "
                      f"{restore_name} from the backed-up bucket settings")
        self._pitr_restore_to_new_bucket(
            restore_name, enable_bucket_config=True, auto_create_buckets=True)

        self._verify_doc_count(count, bucket_name=restore_name)
        self._assert_bucket_limits(
            restore_name, self.throttle_reserved, self.throttle_hard_limit,
            " created by cbcontbk restore --enable-bucket-config")

    def test_pitr_hard_failover_under_kv_throttling(self):
        """
        A failover makes the continuous backup reconnect its DCP streams,
        which then have to catch up through the same throttled bucket.

        1. Throttle, load -> T1/C1 (covered by the log).
        2. Hard failover a data node, rebalance it out. The bucket's limits
           must be unchanged. Load -> T2/C2.
        3. Updates that keep the item count, so T2 is not past the newest
           backed-up mutation.
        4. PITR to T1 -> exactly C1; PITR to T2 -> exactly C2, both into
           throttled buckets.
        """
        self._throttle_bucket(self.bucket)
        source_before = self._counters(self.bucket.name)

        ts_t1, count_c1 = self._settle("T1 (before the hard failover)")

        failover_node = self._get_removable_kv_node()
        self.log.info(f"Hard failover of node {failover_node.ip}")
        if not self.task.failover(self.cluster,
                                  failover_nodes=[failover_node],
                                  graceful=False):
            self.fail("Hard failover did not succeed")
        self._failed_over_nodes.append(failover_node)
        rebalance = self.task.async_rebalance(self.cluster, [],
                                              [failover_node])
        self._wait_for_rebalance(rebalance)
        self._failed_over_nodes.remove(failover_node)

        self._assert_bucket_limits(
            self.bucket.name, self.throttle_reserved,
            self.throttle_hard_limit, " after the hard failover")

        ts_t2, count_c2 = self._settle("T2 (after the hard failover)")
        self._extend_log_past("T2")
        # Compared on the nodes read both times, so the node that left does
        # not count
        self._assert_source_throttled(
            "load and continuous backup across the failover", source_before,
            check_rejected=False)

        self._pitr_into_throttled_bucket("T1", ts_t1, count_c1)
        self._pitr_into_throttled_bucket("T2", ts_t2, count_c2)
