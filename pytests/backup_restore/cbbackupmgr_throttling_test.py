"""
cbbackupmgr backup, merge and restore under KV rate limiting (8.5+).

See backup_throttling_base.py for what the server is expected to do and for
the throttle_* conf params. In short: backup and restore are throttled like
any other client of the bucket (MB-70229), so these tests check that they
stay correct under a limit, that the limit applies to them, and that the two
documented ways around it (turn throttling off, leave node capacity
unassigned) work.

Each test keeps its backups in an archive directory of its own on the first
node. Restores go into a new empty bucket, so the source stays in place to
compare against. Document loads run with throttling off unless the test is
about the load: only the backup, merge and restore steps are under a limit.

Conf params (besides throttle_*)
--------------------------------
restore_bucket_size   RAM quota in MB of a restore target     (default 256)
throttle_free_pool    unassigned units/s added on top of the
                      reservations by the free pool test    (default 100000)
num_backups           backups taken by the merge test          (default 3)
"""

import json
import threading
import uuid

from backup_restore.backup_throttling_base import BackupThrottlingMixin
from bucket_collections.collections_base import CollectionBase
from couchbase_utils.backup_utils.backup_utils import BackupLocation, \
    BackupMgrUtil


class CbBackupMgrThrottlingTest(BackupThrottlingMixin, CollectionBase):
    ARCHIVE_ROOT = "/data/kv_throttling_backups"

    def setUp(self):
        super(CbBackupMgrThrottlingTest, self).setUp()
        self.bucket = self.cluster.buckets[0]
        self.restore_bucket_size = self.input.param("restore_bucket_size",
                                                    256)
        self.throttle_free_pool = self.input.param("throttle_free_pool",
                                                   100000)
        self.num_backups = self.input.param("num_backups", 3)
        self.throttle_setup()

        self.archive_locations = list()
        self.archive_dir = self._new_archive()
        self.repo_name = "throttled"
        self._create_repo(self.repo_name)

    def tearDown(self):
        try:
            self.throttle_teardown()
            # BackupLocation.cleanup() never raises
            for location in getattr(self, "archive_locations", list()):
                location.cleanup(self.backup_mgr.shellConn)
        finally:
            super(CbBackupMgrThrottlingTest, self).tearDown()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _new_archive(self):
        """A new empty archive directory on the first node, removed in
        tearDown. cbbackupmgr locks the whole archive while it works on any
        repository in it, so two commands that run at the same time need an
        archive each."""
        location = BackupLocation.build(
            "single_node", "backup archive",
            local_path=f"{self.ARCHIVE_ROOT}/{uuid.uuid4().hex[:12]}",
            log=self.log)
        location.provision(self.backup_mgr.shellConn)
        self.archive_locations.append(location)
        return location.path

    def _create_repo(self, repo_name, archive_dir=None):
        output, error = self.backup_mgr.create_repo(
            archive_dir or self.archive_dir, repo_name)
        self._assert_cbbackupmgr_succeeded(output, error,
                                           f"config of repo {repo_name}")

    def _backup(self, repo_name=None, full=False, backup_mgr=None,
                archive_dir=None):
        repo_name = repo_name or self.repo_name
        output, error = (backup_mgr or self.backup_mgr).backup(
            archive_dir or self.archive_dir, repo_name, full_backup=full)
        self._assert_cbbackupmgr_succeeded(output, error,
                                           f"backup into {repo_name}")

    def _restore(self, target_bucket=None, repo_name=None, **options):
        """Restore the repository; with target_bucket the source bucket's
        data goes into that bucket instead of the one it was taken from."""
        repo_name = repo_name or self.repo_name
        if target_bucket:
            options["map_data"] = f"{self.bucket.name}={target_bucket}"
        output, error = self.backup_mgr.restore(
            self.archive_dir, repo_name, **options)
        self._assert_cbbackupmgr_succeeded(output, error,
                                           f"restore from {repo_name}")

    def _backup_count(self, repo_name=None):
        """Number of backups in the repository, as cbbackupmgr info lists
        them."""
        repo_name = repo_name or self.repo_name
        output, error = self.backup_mgr.info(self.archive_dir, repo_name,
                                             json_output=True)
        try:
            return len(json.loads("".join(output or []))["backups"])
        except (ValueError, KeyError, TypeError):
            self.fail(f"cbbackupmgr info --json of repo {repo_name} could "
                      f"not be read. stdout: {output}, stderr: {error}")

    def _new_restore_bucket(self, limited=False):
        """A new empty bucket of the source bucket's type to restore into.
        With `limited` it gets the conf's throttle limits, so the restore
        writes into a throttled bucket."""
        name = f"restore_{uuid.uuid4().hex[:8]}"
        self.bucket_util.create_default_bucket(
            self.cluster,
            bucket_name=name,
            bucket_type=self.bucket.bucketType,
            ram_quota=self.restore_bucket_size,
            replica=self.num_replicas,
            storage=self.bucket.storageBackend,
            eviction_policy=self.bucket.evictionPolicy)
        bucket = self.bucket_util.get_bucket_obj(self.cluster.buckets, name)
        if bucket is None:
            self.fail(f"Restore bucket {name} was not created")
        if limited:
            self._limit_bucket(bucket)
        return bucket

    def _source_item_count(self):
        """Number of documents the loads put in the source bucket, once the
        bucket reports that many. The item count ns_server serves lags a
        load by several seconds, so a count read straight after one can be
        short; the loader's own tally is what the bucket has to reach."""
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        expected = self.bucket_util.get_expected_total_num_items(self.bucket)
        self._verify_doc_count(expected, bucket_name=self.bucket.name)
        return expected

    def _restore_unthrottled_and_verify(self, expected, repo_name=None):
        """Restore with throttling off into a new bucket and compare the
        item count: checks what the backup holds, not the restore."""
        self._set_node_throttling(enabled=False)
        target = self._new_restore_bucket()
        self._restore(target.name, repo_name=repo_name)
        self._verify_doc_count(expected, bucket_name=target.name)
        return target

    # ------------------------------------------------------------------
    # Tests
    # ------------------------------------------------------------------

    def test_backup_under_kv_throttling(self):
        """
        1. Full backup without a limit, as the reference.
        2. Limit the bucket and take a full backup into another repository.
        3. The throttled backup completes and the limit shows on it; the
           bucket's limits are unchanged by the backup.
        4. Restored with throttling off, the throttled backup holds every
           document.
        """
        expected = self._source_item_count()
        self._create_repo("reference")
        reference, _ = self._measure(
            "reference backup", self.bucket.name, self._backup, "reference")

        self._throttle_bucket(self.bucket)
        elapsed, delta = self._measure(
            "throttled backup", self.bucket.name, self._backup)
        self._assert_limit_applied("Throttled backup", elapsed, delta,
                                   reference)
        self._assert_none_rejected("Throttled backup", delta)
        self._assert_bucket_limits(
            self.bucket.name, self.throttle_reserved,
            self.throttle_hard_limit, " after the backup")

        self._restore_unthrottled_and_verify(expected)

    def test_restore_into_throttled_bucket(self):
        """
        1. Full backup without a limit.
        2. Restore into an empty bucket without a limit, as the reference.
        3. Restore into an empty bucket that has the limits set.
        4. The throttled restore completes with every document, the limit
           shows on it, and the target's limits are unchanged.
        """
        expected = self._source_item_count()
        self._backup()

        reference_bucket = self._new_restore_bucket()
        reference, _ = self._measure(
            "reference restore", reference_bucket.name, self._restore,
            reference_bucket.name)
        self._verify_doc_count(expected, bucket_name=reference_bucket.name)
        self.bucket_util.delete_bucket(self.cluster, reference_bucket)

        self._set_node_throttling(
            enabled=True, node_capacity=self.throttle_node_capacity)
        target = self._new_restore_bucket(limited=True)
        elapsed, delta = self._measure(
            "throttled restore", target.name, self._restore, target.name)
        self._verify_doc_count(expected, bucket_name=target.name)
        self._assert_limit_applied("Throttled restore", elapsed, delta,
                                   reference)
        self._assert_none_rejected("Throttled restore", delta)
        self._assert_bucket_limits(
            target.name, self.throttle_reserved, self.throttle_hard_limit,
            " after the restore")

    def test_incremental_backups_and_merge_under_kv_throttling(self):
        """
        1. Limit the bucket. Take num_backups backups, the first full and
           the rest incremental, each under the limit, with documents added
           (throttling off) between them.
        2. Merge all of them into one backup.
        3. Restore the merged backup into a throttled bucket: it holds every
           document of the last backup.
        """
        self._throttle_bucket(self.bucket)
        expected = None
        for number in range(1, self.num_backups + 1):
            if number > 1:
                self._set_node_throttling(enabled=False)
                self._load_data_and_get_count()
                self._set_node_throttling(enabled=True)
            expected = self._source_item_count()
            _, delta = self._measure(
                f"backup {number} of {self.num_backups}", self.bucket.name,
                self._backup)
            self._assert_none_rejected(f"Backup {number}", delta)
        self.assertEqual(self._backup_count(), self.num_backups,
                         "Number of backups in the repository")

        output, error = self.backup_mgr.merge(
            self.archive_dir, self.repo_name, 1, self.num_backups)
        self._assert_cbbackupmgr_succeeded(output, error, "merge")
        self.assertEqual(self._backup_count(), 1,
                         "Number of backups in the repository after the "
                         "merge")

        target = self._new_restore_bucket(limited=True)
        _, delta = self._measure(
            "restore of the merged backup", target.name, self._restore,
            target.name)
        self._verify_doc_count(expected, bucket_name=target.name)
        self._assert_none_rejected("Restore of the merged backup", delta)

    def test_restore_preserves_bucket_throttle_limits(self):
        """
        PRD P1: the bucket's rate limiting settings are backed up, and
        restored when --enable-bucket-config is passed (MB-75048).

        1. Limit the bucket and take a full backup.
        2. Delete the bucket and restore with --auto-create-buckets
           --enable-bucket-config.
        3. The bucket cbbackupmgr created has the original limits and every
           document.
        """
        self._throttle_bucket(self.bucket)
        expected = self._source_item_count()
        self._backup()

        bucket_name = self.bucket.name
        self.bucket_util.delete_bucket(self.cluster, self.bucket)
        self._restore(auto_create_buckets=True, enable_bucket_config=True)
        self._verify_doc_count(expected, bucket_name=bucket_name)
        self._assert_bucket_limits(
            bucket_name, self.throttle_reserved, self.throttle_hard_limit,
            " created by restore --enable-bucket-config")

    def test_backup_with_unassigned_node_capacity(self):
        """
        The free pool way around the limit: the bucket has a reservation
        and no hard limit, so what it may use beyond the reservation is
        whatever part of the node capacity is not reserved.

        1. Node capacity equal to the reservation, so no free pool: the
           backup is held to the reservation.
        2. Node capacity raised by throttle_free_pool: the same backup is
           not throttled and is faster.
        """
        self._create_repo("free_pool")
        self._throttle_bucket(self.bucket,
                              node_capacity=self.throttle_reserved,
                              hard_limit=self.UNLIMITED)
        no_pool_elapsed, no_pool = self._measure(
            "backup with the node capacity fully reserved",
            self.bucket.name, self._backup)

        self._set_node_throttling(
            node_capacity=self.throttle_reserved + self.throttle_free_pool)
        pool_elapsed, pool = self._measure(
            "backup with a free pool", self.bucket.name, self._backup,
            "free_pool")

        self._assert_limit_applied(
            "Backup with the node capacity fully reserved", no_pool_elapsed,
            no_pool, pool_elapsed)
        self._assert_not_throttled(
            f"Backup with {self.throttle_free_pool} units/s of node "
            f"capacity unassigned", pool)
        self.assertLess(
            pool_elapsed, no_pool_elapsed,
            f"Backup with a free pool ({pool_elapsed}s) was not faster "
            f"than with the node capacity fully reserved "
            f"({no_pool_elapsed}s)")

    def test_backup_with_throttling_disabled(self):
        """
        The other way around the limit: turn throttling off for the backup.

        1. Limit the bucket and take a full backup (throttled).
        2. Turn throttling off and take the same backup into another
           repository: nothing is throttled and it is not slower.
        3. Turn throttling back on: the bucket's limits are still set.
        4. Restored, the backup taken with throttling off holds every
           document.
        """
        expected = self._source_item_count()
        self._create_repo("throttling_off")
        self._throttle_bucket(self.bucket)
        on_elapsed, _ = self._measure(
            "backup with throttling on", self.bucket.name, self._backup)

        self._set_node_throttling(enabled=False)
        off_elapsed, off = self._measure(
            "backup with throttling off", self.bucket.name, self._backup,
            "throttling_off")
        self._assert_not_throttled("Backup with throttling off", off)
        self.assertLessEqual(
            off_elapsed, on_elapsed,
            f"Backup with throttling off ({off_elapsed}s) was slower than "
            f"with it on ({on_elapsed}s)")

        self._set_node_throttling(enabled=True)
        self._assert_bucket_limits(
            self.bucket.name, self.throttle_reserved,
            self.throttle_hard_limit, " after turning throttling off and on")

        self._restore_unthrottled_and_verify(expected,
                                             repo_name="throttling_off")

    def test_backup_during_rebalance_under_kv_throttling(self):
        """
        1. Limit the bucket, then rebalance a data node in while a full
           backup runs.
        2. Both complete. The limits are still set, and memcached on every
           data node, the new one included, runs with them.
        3. Restored with throttling off, the backup holds every document.
        """
        spare_nodes = self.cluster_util.get_spare_nodes(self.cluster)
        if not spare_nodes:
            self.fail("No spare node to rebalance in: the server pool needs "
                      "more nodes than nodes_init")
        expected = self._source_item_count()
        self._throttle_bucket(self.bucket)

        self.log.info(f"Rebalancing in {spare_nodes[0].ip} during a backup")
        rebalance = self.task.async_rebalance(self.cluster,
                                              [spare_nodes[0]], [])
        _, delta = self._measure(
            "backup during a rebalance", self.bucket.name, self._backup)
        self.task.jython_task_manager.get_task_result(rebalance)
        self.assertTrue(rebalance.result,
                        f"Rebalance-in of {spare_nodes[0].ip} failed")
        self._assert_throttled("Backup during a rebalance", delta)
        self.cluster_util.update_cluster_nodes_service_list(self.cluster)
        # No check on reject_count_total here. It counts every request to
        # the bucket that memcached refused to run, from any client (see
        # _assert_none_rejected), and it moves while a node joins (seen on
        # 8.5.0-1529: 1 on a node already in the cluster, 5 on the node
        # coming in) with the backup itself completing. What the backup
        # holds is checked below.
        self.log.info(f"Throttle counters after the rebalance: "
                      f"{self._counters(self.bucket.name)}")

        self._assert_bucket_limits(
            self.bucket.name, self.throttle_reserved,
            self.throttle_hard_limit, " after the rebalance")
        if not self.throttle_helper.validate_memcached_throttle_settings(
                self.cluster.kv_nodes, self.bucket.name,
                self.throttle_reserved, self.throttle_hard_limit,
                timeout=60):
            self.fail("After the rebalance, memcached does not run with the "
                      "bucket's throttle limits on every data node")

        self._restore_unthrottled_and_verify(expected)

    def test_throttled_backup_does_not_throttle_another_bucket(self):
        """
        One bucket being held to its limit must not cost another bucket
        anything: the limit is per bucket, and the node capacity leaves a
        free pool for the other one.

        1. Full backup of the source bucket without a limit.
        2. Give the source bucket a hard limit. A second bucket gets a
           reservation and no hard limit.
        3. While the source bucket is backed up under its limit, restore
           the first backup into the second bucket.
        4. The limit shows on the source bucket's backup; nothing is
           throttled on the second bucket and it ends with every document.
        """
        expected = self._source_item_count()
        self._create_repo("reference")
        reference, _ = self._measure(
            "reference backup", self.bucket.name, self._backup, "reference")

        self._throttle_bucket(
            self.bucket,
            node_capacity=self.throttle_reserved * 2
            + self.throttle_free_pool)
        other = self._new_restore_bucket()
        self._limit_bucket(other, hard_limit=self.UNLIMITED)

        # The restore holds the lock on the archive it reads from, so the
        # backup that runs alongside it writes to an archive of its own.
        # cbbackupmgr also runs over one shell at a time, so that backup
        # gets a wrapper with a shell of its own too
        throttled_archive = self._new_archive()
        self._create_repo(self.repo_name, archive_dir=throttled_archive)
        second_backup_mgr = BackupMgrUtil(self.cluster.master)
        outcome = dict()

        def throttled_backup():
            try:
                outcome["measured"] = self._measure(
                    "throttled backup of the source bucket",
                    self.bucket.name, self._backup,
                    backup_mgr=second_backup_mgr,
                    archive_dir=throttled_archive)
            except BaseException as e:
                outcome["error"] = e

        backup_thread = threading.Thread(target=throttled_backup)
        try:
            backup_thread.start()
            _, other_delta = self._measure(
                "restore into the other bucket", other.name, self._restore,
                other.name, repo_name="reference")
            backup_thread.join()
        finally:
            second_backup_mgr.shellConn.disconnect()
        if "error" in outcome:
            self.fail(f"The throttled backup failed: {outcome['error']}")

        elapsed, delta = outcome["measured"]
        self._assert_limit_applied(
            "Throttled backup of the source bucket", elapsed, delta,
            reference)
        self._assert_not_throttled(
            "Restore into a bucket with no hard limit and a free pool, "
            "while another bucket was throttled", other_delta)
        self._verify_doc_count(expected, bucket_name=other.name)
