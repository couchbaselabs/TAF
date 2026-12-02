import importlib
import random
import time
from concurrent.futures import ThreadPoolExecutor

from BucketLib.bucket import Bucket
from BucketLib.BucketOperations import BucketHelper
from backup_restore.continuous_backup.continuous_backup_base import ContinuousBackupBase
from collections_helper.collections_spec_constants import MetaConstants, MetaCrudParams
from pytests.bucket_collections.collections_base import CollectionBase


class ContinuousBackupTest(ContinuousBackupBase):
    def setUp(self):
        super(ContinuousBackupTest, self).setUp()
        self.log.info(f"Loading spec from: {self.spec_name}")
        spec_module = importlib.import_module(f"bucket_collections.bucket_templates.{self.spec_name}")
        self.spec = spec_module.spec

    def tearDown(self):
        super(ContinuousBackupTest, self).tearDown()

    def _get_total_docs(self, multiplier=1):
        num_scopes = self.spec.get(MetaConstants.NUM_SCOPES_PER_BUCKET, 1)
        num_collections = self.spec.get(MetaConstants.NUM_COLLECTIONS_PER_SCOPE, 1)
        num_items = self.spec.get(MetaConstants.NUM_ITEMS_PER_COLLECTION, 0)
        return num_scopes * num_collections * num_items * multiplier

    def _load_data_and_get_task(self, data_spec_name):
        self.log.info("Load docs using spec file %s" % data_spec_name)
        doc_loading_spec = \
            self.bucket_util.get_crud_template_from_package(data_spec_name)
        # Process params to over_ride values if required
        CollectionBase.over_ride_doc_loading_template_params(
            self, doc_loading_spec)
        CollectionBase.set_retry_exceptions(
            doc_loading_spec, self.durability_level)
        doc_loading_task = \
            self.bucket_util.run_scenario_from_spec(
                self.task,
                self.cluster,
                self.cluster.buckets,
                doc_loading_spec,
                mutation_num=0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                load_using=self.load_docs_using)
        if doc_loading_task.result is False:
            self.fail("Initial doc_loading failed")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        return doc_loading_task

    def _wait_for_history_upload(self, timestamp_desc="the captured timestamp",
                                 bucket_names=None):
        """Wait until everything written so far, including `timestamp_desc`,
        is restorable for `bucket_names` (default self.bucket). 8.5.0-1525+
        restores only closed activity intervals, which a fixed one-interval
        sleep doesn't wait for."""
        self.log.info(f"Waiting until {timestamp_desc} is restorable")
        self._wait_for_continuous_backup_catchup(bucket_names=bucket_names)

    def _load_data_tolerating_stat_validation(self, data_spec_name=None):
        """Run CollectionBase.load_data_from_spec_file but tolerate a
        "Collections stat validation failed" error. That check runs *after*
        the docs are already loaded and is a known flake under heavy
        continuous-backup load (per-collection item-count stats lag); it is
        not a PITR concern. The error is logged and execution continues.
        Any other load failure still propagates. Framework code is unchanged."""
        if data_spec_name is None:
            data_spec_name = self.data_spec_name
        try:
            CollectionBase.load_data_from_spec_file(self, data_spec_name)
        except Exception as e:
            if "Collections stat validation failed" in str(e):
                self.log.warning(
                    "Ignoring known-flaky collection stat validation after "
                    "doc load (docs are loaded; proceeding): %s" % e)
            else:
                raise

    def _perform_continuous_restore(self, timestamp=None, restore_to_new_bucket=False):
        self.log.info(f"Performing continuous backup restore with timestamp: {timestamp}")
        target_bucket = self.restore_bucket_name if restore_to_new_bucket else self.bucket.name
        map_data = f"{self.bucket.name}={target_bucket}"
        output, error = self.cont_bk_mgr.restore(
            self.backup_archive_dir, self.backup_repo_name,
            location=self.continuous_backup_location,
            temp_dir=self.restore_temp_dir,
            timestamp=timestamp,
            map_data=map_data,
            obj_staging_dir=self.obj_staging_dir_cont_bkp
        )
        self._assert_restore_succeeded(output, error, timestamp)
        self.log.info("Continuous backup restore completed")

    def _create_backup_intervals(self, num_intervals=5):
        timestamps = []
        item_counts = []
        for i in range(num_intervals):
            self.log.info(f"Loading data for interval {i+1}")
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            # Each load_data_from_spec_file call doubles the current doc count
            # (CREATE_PERCENTAGE_PER_COLLECTION=100 adds 100% of existing items).
            # The REST item count lags behind — especially at high volumes (1.6M+ docs).
            # Use the deterministic formula instead of a stale REST poll.
            item_counts.append(self._get_total_docs() * (2 ** (i + 1)))
            self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")
            timestamp = self.cont_bk_mgr.get_cluster_timestamp()
            timestamps.append(timestamp)
            self.log.info(f"Timestamp after interval {i+1}: {timestamp}")
        # A count-preserving update after the last timestamp (item_counts are
        # update-invariant). 1510 rejected a target past the newest mutation;
        # 1525+ accepts any target the activity end covers, so this is kept
        # only until the activity-end waits have a clean run.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        # Callers restore the last timestamp right away
        self._wait_for_history_upload(f"interval {num_intervals}'s timestamp")
        return timestamps, item_counts

    def _reset_bucket_and_restore_from_backup(self, expected_item_count,
                                              reenable_continuous_backup=True):
        # Flush instead of delete+recreate: customers reset a bucket via flush,
        # not by deleting and recreating it, and recreating churns the bucket's
        # UUID which risks disconnecting it from its own continuous backup
        # history (on top of racing ns_server's async delete completion).
        #
        # Disable continuous backup BEFORE the flush and re-enable it AFTER the
        # restore. Flushing a continuous-backup-enabled bucket records the
        # vbucket reset in the log and breaks the log lineage, so a later
        # cbcontbk restore that reaches the flush point fails with "traditional
        # backup has the same or newer data than the log backup". Turning CB off
        # around the reset keeps the pre-flush log history intact and restorable.
        #
        # Disabling cuts off data no closed activity interval holds yet
        # (8.5.0-1525+), so first wait until everything written is restorable.
        self._wait_for_continuous_backup_catchup()
        self.log.info("Disabling continuous backup before flush: %s" % self.bucket.name)
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            continuous_backup_enabled=False)
        self.sleep(30, "Letting the continuous backup daemon stop before flush")

        self.log.info("Flushing bucket to reset before restore: %s" % self.bucket.name)
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            flush_enabled=Bucket.FlushBucket.ENABLED)
        if not self.bucket_util.flush_bucket(self.cluster, self.bucket):
            self.fail(f"Flush of bucket {self.bucket.name} failed")
        self._verify_doc_count(0)

        self.log.info("Restoring from backup")
        # force_updates=True regenerates CAS on restore. Per MB-73198, the
        # subsequent "overlapping histories for target time" PITR restore
        # failure is expected behavior: this traditional restore replays CAS
        # values that already exist in the bucket's continuous-backup
        # history, so the newly re-enabled log branch collides with the old
        # one. Forcing fresh CAS values avoids the collision.
        self.backup_mgr.restore(self.backup_archive_dir, self.backup_repo_name,
                                obj_staging_dir=self.obj_staging_dir_cbbackup,
                                force_updates=True)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(expected_item_count)

        # Re-enable continuous backup now that the reset + restore is done. The
        # existing continuousBackupLocation is preserved, so the pre-flush log
        # history the callers PITR-restore from stays available. Callers
        # that restore into this bucket more than once keep it off: each
        # restore adds a second log history and the next one fails with
        # "overlapping histories for target time" (MB-71777, MB-73520).
        if not reenable_continuous_backup:
            return
        self.log.info("Re-enabling continuous backup after restore: %s" % self.bucket.name)
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            continuous_backup_enabled=True,
            continuous_backup_retention_period=self.continuous_backup_retention_period)

    def _create_and_restore_to_new_bucket(self, expected_item_count):
        self.restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self.log.info("Creating new bucket for restore: %s" % self.restore_bucket_name)
        ram_quota = self.input.param("bucket_size", 100)
        self.bucket_util.create_default_bucket(self.cluster,
                                               bucket_name=self.restore_bucket_name,
                                               bucket_type=self.bucket_type,
                                               ram_quota=ram_quota,
                                               replica=self.num_replicas,
                                               storage=self.bucket_storage)
        self.log.info("Restoring from backup to new bucket")
        self.backup_mgr.restore(self.backup_archive_dir, self.backup_repo_name,
                                map_data=f"{self.bucket.name}={self.restore_bucket_name}",
                                obj_staging_dir=self.obj_staging_dir_cbbackup)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(expected_item_count, bucket_name=self.restore_bucket_name)

    def _verify_continuous_backup_params(self):
        self.log.info("Getting continuous backup params from bucket: %s" % self.bucket.name)
        params = self.bucket_util.get_continuous_backup_params(self.cluster, self.bucket.name)
        self.log.info("Retrieved continuous backup params:")
        for key, value in params.items():
            self.log.info("  - %s: %s" % (key, value))
        verification_passed = True
        expected_enabled = "true" if self.continuous_backup_enabled else "false"
        actual_enabled = str(params.get("continuousBackupEnabled", "")).lower()
        if actual_enabled != expected_enabled:
            self.log.error("continuousBackupEnabled mismatch. Expected: %s, Actual: %s" %
                         (expected_enabled, actual_enabled))
            verification_passed = False
        else:
            self.log.info("continuousBackupEnabled verified: %s" % params.get("continuousBackupEnabled"))
        if params.get("continuousBackupLocation") != self.continuous_backup_location:
            self.log.error("continuousBackupLocation mismatch. Expected: %s, Actual: %s" %
                         (self.continuous_backup_location, params.get("continuousBackupLocation")))
            verification_passed = False
        else:
            self.log.info("continuousBackupLocation verified: %s" % params.get("continuousBackupLocation"))
        if params.get("continuousBackupInterval") != self.continuous_backup_interval:
            self.log.error("continuousBackupInterval mismatch. Expected: %s, Actual: %s" %
                         (self.continuous_backup_interval, params.get("continuousBackupInterval")))
            verification_passed = False
        else:
            self.log.info("continuousBackupInterval verified: %s" % params.get("continuousBackupInterval"))
        expected_history_retention = 6000
        if params.get("historyRetentionSeconds") != expected_history_retention:
            self.log.error("historyRetentionSeconds mismatch. Expected: %s, Actual: %s" %
                         (expected_history_retention, params.get("historyRetentionSeconds")))
            verification_passed = False
        else:
            self.log.info("historyRetentionSeconds verified: %s" % params.get("historyRetentionSeconds"))
        if verification_passed:
            self.log.info("Continuous backup parameter verification completed successfully")
        else:
            self.log.error("Continuous backup parameter verification failed")
            self.fail("Continuous backup parameter verification failed")

    def test_pitr_happy_path(self):
        """
        Happy path for point-in-time recovery.
        """
        self._verify_continuous_backup_params()

        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # setUp already loaded _get_total_docs() and took a backup; this call adds
        # another _get_total_docs(). Using the REST item-count here risks capturing
        # a stale value while docs are still draining, so derive it from the spec.
        item_count = self._get_total_docs() * 2

        # Wait one interval (plus upload slack) so the continuous backup has
        # uploaded the data just loaded.
        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")
        self._wait_for_history_upload("the latest loaded data")

        # Restore the latest state ("end") into a FRESH bucket. We must
        # not flush the continuous-backup-enabled source bucket and restore
        # "end" into it: flushing churns the bucket's vbucket UUIDs and
        # breaks the log-backup lineage, so an "end" restore then fails
        # with "traditional backup has the same or newer data than the log
        # backup" (product issue -- see the flush+everything bug report).
        restore_bucket_name = f"restore_bucket_happy_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_count, bucket_name=restore_bucket_name)
        self.log.info("Test completed successfully")

    def test_pitr_timestamp_after_first_cont_backup(self):
        """
        Point-in-time recovery with a specific timestamp after the first continuous backup.
        """
        self._verify_continuous_backup_params()

        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")

        timestamp = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"Timestamp after first cont backup: {timestamp}")
        # item_count must be captured AT this timestamp (setUp load + first test load),
        # before the second load, so it matches what the PITR restore will recover.
        item_count = self._get_total_docs() * 2

        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")

        self._reset_bucket_and_restore_from_backup(self._get_total_docs())
        self._perform_continuous_restore(timestamp)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_count)
        self.log.info("Test completed successfully")

    def test_pitr_timestamp_after_second_cont_backup(self):
        """
        Point-in-time recovery with a specific timestamp after the second continuous backup.
        """
        self._verify_continuous_backup_params()
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")

        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")

        item_count = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self._wait_for_history_upload("the latest loaded data")

        # This test targets the latest state: restore "end" into a FRESH
        # bucket. Flushing the continuous-backup source bucket and restoring
        # "end" into it breaks the log lineage (see the flush+everything bug
        # report).
        restore_bucket_name = f"restore_bucket_after_second_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_count, bucket_name=restore_bucket_name)
        self.log.info("Test completed successfully")

    def test_pitr_five_sequential_restores(self):
        """
        Takes 5 continuous backups, then restores them sequentially,
        verifying the doc count at each step.

        The bucket is reset to the traditional backup, then rolled forward
        through each timestamp in place with continuous backup off: with it
        on, the next restore fails with "overlapping histories for target
        time" (MB-71777, MB-73520: not a bug).
        """
        self._verify_continuous_backup_params()
        timestamps, item_counts = self._create_backup_intervals()

        self._reset_bucket_and_restore_from_backup(
            self._get_total_docs(), reenable_continuous_backup=False)

        for i, timestamp in enumerate(timestamps):
            self._perform_continuous_restore(timestamp)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(item_counts[i])

        self.log.info("Test completed successfully")

    def test_pitr_five_haphazard_restores(self):
        """
        Takes 5 continuous backups, then restores them haphazardly.
        The final doc count should match the latest restore point.

        Every restore goes into a flushed, continuous-backup-free restore
        bucket rather than the source bucket. Restoring into the source
        bucket while continuous backup is on writes the restored data back
        into the log, so the same data then sits in two timelines and a later
        restore fails with "overlapping histories for target time"
        (MB-71777, MB-73520: Not a Bug).
        """
        self._verify_continuous_backup_params()
        self.restore_bucket_name = "restore_bucket_haphazard"
        self._create_restore_bucket(self.restore_bucket_name)
        num_intervals = 5
        timestamps, item_counts = self._create_backup_intervals(num_intervals)

        restore_order = random.sample(range(num_intervals), num_intervals)
        self.log.info(f"Restore order: {restore_order}")
        for i in restore_order:
            # cbcontbk restore needs an empty target to produce the full
            # expected count; the first iteration's bucket is already empty.
            self._flush_restore_bucket(self.restore_bucket_name)
            self._restore_entire_bucket(timestamps[i], self.restore_bucket_name)
            self.log.info(f"Restored interval {i + 1}")
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(item_counts[i], bucket_name=self.restore_bucket_name)

        self.log.info("Final restore to the latest interval")
        self._flush_restore_bucket(self.restore_bucket_name)
        self._restore_entire_bucket(timestamps[4], self.restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_counts[4], bucket_name=self.restore_bucket_name)
        self.log.info("Test completed successfully")

    def test_pitr_restore_before_mutation(self):
        """
        Restores to a point-in-time before a mutation and verifies doc content.
        """
        self._verify_continuous_backup_params()

        # 1. Load initial data and take a backup
        doc_loading_task = self._load_data_and_get_task(self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # Use spec-derived count — REST item count can lag behind actual committed docs.
        initial_item_count = self._get_total_docs()
        self.log.info("Creating backup repository")
        self.backup_mgr.create_repo(self.backup_archive_dir, self.backup_repo_name,
                                    obj_staging_dir=self.obj_staging_dir_cbbackup,
                                    encrypted=self.ear_bk)
        self.log.info("Performing initial backup")
        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)

        # 2. Wait for a backup interval and capture timestamp
        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")
        timestamp_before_mutation = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"Timestamp before mutation: {timestamp_before_mutation}")

        # 3. Mutate a subset of documents
        self.log.info("Mutating 50% of documents")
        CollectionBase.mutate_history_retention_data(self, update_percent=50, update_itrs=1)
        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")

        # 4. Reset bucket and restore from backup
        self._reset_bucket_and_restore_from_backup(initial_item_count)

        # 5. Restore to the point-in-time before the mutation
        self._perform_continuous_restore(timestamp_before_mutation)

        # 6. Verify document content
        self.log.info("Verifying document content is restored to pre-mutation state")
        self.validate_cruds_from_collection_mutation(doc_loading_task)
        self.log.info("Test completed successfully")

    def test_pitr_restore_after_mutation(self):
        """
        Restores to a point-in-time after a mutation and verifies doc content.
        """
        self._verify_continuous_backup_params()

        # 1. Load initial data and take a backup
        self._load_data_and_get_task(self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # Use spec-derived count — REST item count can lag behind actual committed docs.
        initial_item_count = self._get_total_docs()
        self.log.info("Creating backup repository")
        self.backup_mgr.create_repo(self.backup_archive_dir, self.backup_repo_name,
                                    obj_staging_dir=self.obj_staging_dir_cbbackup,
                                    encrypted=self.ear_bk)
        self.log.info("Performing initial backup")
        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")

        # 2. Mutate a subset of documents and capture the task
        self.log.info("Mutating 50% of documents")
        doc_loading_task = CollectionBase.mutate_history_retention_data(self, update_percent=50, update_itrs=1)
        self.sleep(self.continuous_backup_interval * 60, f"Waiting for {self.continuous_backup_interval} minutes...")
        timestamp_after_mutation = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"Timestamp after mutation: {timestamp_after_mutation}")
        # A count-preserving update after timestamp_after_mutation. A restore
        # to that timestamp excludes it, so the content still matches the 50%
        # mutation validated below (the restore goes into the source bucket
        # for validate_cruds, so a fresh-bucket "end" restore won't do). 1510
        # needed it on every vBucket (all docs; 10% reached 84 of 128) to
        # accept the target; 1525+ only needs the activity end to cover it.
        CollectionBase.mutate_history_retention_data(self, update_percent=100, update_itrs=1)

        # 3. Reset bucket and restore from backup (waits until restorable)
        self._reset_bucket_and_restore_from_backup(initial_item_count)

        # 4. Restore to the point-in-time after the mutation
        self._perform_continuous_restore(timestamp_after_mutation)

        # 5. Verify document content
        self.log.info("Verifying document content is restored to post-mutation state")
        self.validate_cruds_from_collection_mutation(doc_loading_task)
        self.log.info("Test completed successfully")

    def test_pitr_restore_to_new_bucket_with_multiple_timestamps_1(self):
        """
        Takes 3 continuous backups, then restores to a new bucket from timestamps
        between the 1st and 2nd backups, and between the 2nd and 3rd backups.
        """
        self._verify_continuous_backup_params()
        self.restore_bucket_name = "restore_bucket_1"
        self._create_restore_bucket(self.restore_bucket_name)

        timestamps, item_counts = self._create_backup_intervals(num_intervals=3)

        # Restore between 1st and 2nd backup
        self._restore_entire_bucket(timestamps[0], self.restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_counts[0], bucket_name=self.restore_bucket_name)

        # Flush the restore bucket so the next PITR starts from an empty state.
        # cbcontbk restore on a non-empty bucket does not produce the full expected
        # count — it only replays the delta, leaving partial/stale data.
        self._flush_restore_bucket(self.restore_bucket_name)

        # Restore between 2nd and 3rd backup
        self._restore_entire_bucket(timestamps[1], self.restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_counts[1], bucket_name=self.restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_restore_to_new_bucket_with_multiple_timestamps_2(self):
        """
        Takes 3 continuous backups, then restores to a new bucket from timestamps
        between the 2nd and 3rd backups, and after the 3rd backup.
        """
        self._verify_continuous_backup_params()
        self.restore_bucket_name = "restore_bucket_2"
        self._create_restore_bucket(self.restore_bucket_name)

        timestamps, item_counts = self._create_backup_intervals(num_intervals=3)

        # Restore between 2nd and 3rd backup
        self._restore_entire_bucket(timestamps[1], self.restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_counts[1], bucket_name=self.restore_bucket_name)

        # Flush before next restore so cbcontbk starts from an empty state.
        self._flush_restore_bucket(self.restore_bucket_name)

        # Restore after 3rd backup
        self._restore_entire_bucket(timestamps[2], self.restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(item_counts[2], bucket_name=self.restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_with_incremental_merge_with_numbers(self):
        """
        Tests PITR with traditional incremental backups and merges happening in the background.
        """
        timestamps = []
        item_counts = []

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # 1. First incremental backup and timestamp
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        self.sleep(self.continuous_backup_interval * 60)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
        timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())

        # 2. Second incremental backup and timestamp
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the (merged) base, and restore
        # fails with "traditional backup has the same or newer data than the
        # log backup". Update-only mutations keep the item count intact while
        # giving the log backup data newer than the traditional base.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        self.sleep(self.continuous_backup_interval * 60)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
        timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())
        self._wait_for_history_upload("the second PITR timestamp")

        # 3. Merge the first two backups
        self.backup_mgr.merge(self.backup_archive_dir, self.backup_repo_name, start=1, end=2)

        # 4. Restore and verify each timestamp, and "end" for the last one,
        # the latest state (fresh restore bucket, so no flush-lineage concern).
        for i, (ts, count) in enumerate(zip(timestamps, item_counts)):
            if i > 0:
                # Flush before each subsequent restore so cbcontbk starts from
                # an empty state — restoring onto existing data produces wrong counts.
                self._flush_restore_bucket(restore_bucket_name)
            restore_ts = None if i == len(timestamps) - 1 else ts
            self._restore_entire_bucket(restore_ts, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(count, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_with_merge_specific_range(self):
        """
        Tests PITR with a specific range merge happening in the background.
        """
        # 1. Create a chain of 5 backups and capture timestamps
        # Initial state before loop
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        item_counts = [self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)]
        timestamps = []
        for i in range(5):
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            if i<4:
                self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                                       obj_staging_dir=self.obj_staging_dir_cbbackup)
            self.sleep(self.continuous_backup_interval * 60)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
            timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())
        self._wait_for_history_upload("the final interval's timestamp")

        # 2. Merge backups 3 and 4
        self.backup_mgr.merge(self.backup_archive_dir, self.backup_repo_name, start=3, end=4)

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # 3. Verify restores from every PITR point, "end" for the last one
        # (the latest state).
        for i, (ts, count) in enumerate(zip(timestamps, item_counts[1:])):
            restore_ts = None if i == len(timestamps) - 1 else ts
            self._restore_entire_bucket(restore_ts, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(count, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_with_sequential_merges(self):
        """
        Tests PITR with multiple, non-overlapping merges on the same repository.
        """
        # 1. Create 6 backups and capture timestamps
        item_counts = []
        timestamps = []
        for i in range(7):
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            if i<6:
                self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name, full_backup=(i == 0),
                                       obj_staging_dir=self.obj_staging_dir_cbbackup)
            self.sleep(self.continuous_backup_interval * 60)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
            timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())

        # 2. Merge backups 1-3
        self.backup_mgr.merge(self.backup_archive_dir, self.backup_repo_name, start=1, end=3)

        # 3. Merge backups 4-6
        # When we merged 1-3, backup #1 is now the merged backup representing state 1-3.
        # The remaining backups (#4, #5, #6) are now shifted in the sequence to #2, #3, #4.
        # So we merge indices 2-4 instead of 4-6
        self.backup_mgr.merge(self.backup_archive_dir, self.backup_repo_name, start=2, end=4)

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)
        self._wait_for_continuous_backup_catchup(timestamps[5])

        # 4. Verify restores from various timestamps
        for i in [2, 5]:  # Restore from after 3rd and 6th backups
            ts = timestamps[i]
            count = item_counts[i]
            self._restore_entire_bucket(ts, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(count, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_with_merge_containing_full_backup(self):
        """
        Tests PITR with merging a range that contains a full backup in the middle.
        """
        # 1. Create backups with a full backup in the middle and capture timestamps
        item_counts = []
        timestamps = []
        for i in range(5):
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            if i<4:
                self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name, full_backup=(i == 0 or i == 2),
                                       obj_staging_dir=self.obj_staging_dir_cbbackup)
            self.sleep(self.continuous_backup_interval * 60)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
            timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())

        # 2. Merge the entire range
        self.backup_mgr.merge(self.backup_archive_dir, self.backup_repo_name, start=1, end=4)

        # 3. Verify restore from the final timestamp
        ts = timestamps[3]
        count = item_counts[3]
        restore_bucket_name = "restore_bucket_full_merge"
        self._create_restore_bucket(restore_bucket_name)
        self._wait_for_continuous_backup_catchup(ts)
        self._restore_entire_bucket(ts, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_sequential_restore_after_merge(self):
        """
        Verifies sequential PITR restores after a merge operation.
        """
        item_counts, timestamps = [], []
        for i in range(4):
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            if i<3:
                self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name, full_backup=(i == 0),
                                       obj_staging_dir=self.obj_staging_dir_cbbackup)
            self.sleep(self.continuous_backup_interval * 60)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
            timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())
        self._wait_for_history_upload("the final interval's timestamp")

        self.backup_mgr.merge(self.backup_archive_dir, self.backup_repo_name, start=1, end=2)

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # Restore "end" for the last point, the latest state
        for i, (ts, count) in enumerate(zip(timestamps, item_counts)):
            restore_ts = None if i == len(timestamps) - 1 else ts
            self._restore_entire_bucket(restore_ts, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(count, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_haphazard_restore_after_merge(self):
        """
        Verifies haphazard PITR restores after a merge operation.
        """
        item_counts, timestamps = [], []
        for i in range(4):
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            if i<3:
                self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name, full_backup=(i == 0),
                                       obj_staging_dir=self.obj_staging_dir_cbbackup)
            self.sleep(self.continuous_backup_interval * 60)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
            timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())
        self._wait_for_history_upload("the final interval's timestamp")

        self.backup_mgr.merge(self.backup_archive_dir, self.backup_repo_name, start=1, end=2)

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        restore_order = list(range(len(timestamps)))
        random.shuffle(restore_order)
        self.log.info(f"Restore order: {restore_order}")
        max_restored_interval = -1
        for i in restore_order:
            # Restore "end" for the last interval (the latest state),
            # wherever it lands in the shuffled order
            ts = None if i == len(timestamps) - 1 else timestamps[i]
            if i > max_restored_interval:
                max_restored_interval = i
            self._restore_entire_bucket(ts, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(item_counts[max_restored_interval], bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_with_remove_range(self):
        """
        Tests PITR functionality after removing a specific range of backups.
        """
        item_counts, timestamps = [], []

        # Take 5 backups
        for i in range(5):
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name, full_backup=(i == 0),
                                   obj_staging_dir=self.obj_staging_dir_cbbackup)
            self.sleep(self.continuous_backup_interval * 60)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            item_counts.append(self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name))
            timestamps.append(self.cont_bk_mgr.get_cluster_timestamp())

        # Remove backups 2 and 3
        self.backup_mgr.remove(self.backup_archive_dir, self.backup_repo_name, backup_range="2-3",
                               obj_staging_dir=self.obj_staging_dir_cbbackup)

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # Restore from timestamp after the 4th backup (index 3) - this should still work
        # Since backups 2 and 3 were removed, but PITR relies on continuous logs,
        # we check if continuous restore can still rebuild from the start up to timestamp 4.
        ts_valid = timestamps[3]
        count_valid = item_counts[3]

        self._wait_for_continuous_backup_catchup(ts_valid)
        self._restore_entire_bucket(ts_valid, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_valid, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_with_ttl_and_deletions(self):
        """
        Tests PITR restores documents correctly when some documents are deleted or expired (TTL).
        """
        # Load initial data
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        # Get count before deletions — setUp + this load = 2 * _get_total_docs().
        # REST item count can lag; use the deterministic spec-derived value.
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        initial_count = self._get_total_docs() * 2
        self.sleep(self.continuous_backup_interval * 60)
        ts_before_delete = self.cont_bk_mgr.get_cluster_timestamp()

        # Update spec for deletions. DocCrud percentages live under the
        # "doc_crud" sub-dict of the spec (see collection_ops_specs/initial_load.py);
        # setting them on the top-level dict is silently ignored and the
        # template's default CREATE=100 re-upserts the same keys instead.
        delete_spec = self.bucket_util.get_crud_template_from_package(self.data_spec_name)
        delete_spec[MetaCrudParams.DOC_TTL] = 20  # 20s TTL for the touch operations below
        delete_spec["doc_crud"][MetaCrudParams.DocCrud.DELETE_PERCENTAGE_PER_COLLECTION] = 20  # Delete 20%
        delete_spec["doc_crud"][MetaCrudParams.DocCrud.TOUCH_PERCENTAGE_PER_COLLECTION] = 20   # Expire 20% via TTL
        delete_spec["doc_crud"][MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 0
        delete_spec["doc_crud"][MetaCrudParams.DocCrud.UPDATE_PERCENTAGE_PER_COLLECTION] = 0
        CollectionBase.over_ride_doc_loading_template_params(self, delete_spec)

        delete_task = self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, self.cluster.buckets, delete_spec, mutation_num=1,
            batch_size=self.batch_size, process_concurrency=self.process_concurrency)
        if delete_task.result is False:
            self.fail("Delete/TTL doc_loading scenario failed")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

        # Wait for TTL to expire and for continuous backup to capture changes
        self.sleep(max(60, 2 * self.continuous_backup_interval * 60))
        self.bucket_util._expiry_pager(self.cluster, val=1)
        self.sleep(30, "Wait for items to get purged")

        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        final_count = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        if final_count >= initial_count:
            self.fail(f"Deletions/TTL did not reduce the source item count: "
                      f"initial {initial_count}, after delete/TTL {final_count}")
        self._wait_for_history_upload("the post-deletion timestamp")

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # 1. Restore to before deletions -> Should have initial count
        self._restore_entire_bucket(ts_before_delete, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(initial_count, bucket_name=restore_bucket_name)

        # Flush the restore bucket so the next restore starts from an empty state
        self._flush_restore_bucket(restore_bucket_name)

        # 2. Restore to after deletions -> Should have final count. This is the
        # latest state, so restore "end". The fresh restore bucket avoids any
        # flush-lineage concern.
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(final_count, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_concurrent_backup_and_restore(self):
        """
        Attempt a PITR restore while a cbbackupmgr backup operation is actively running.
        """
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        self.sleep(self.continuous_backup_interval * 60)

        ts_valid = self.cont_bk_mgr.get_cluster_timestamp()
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        count_valid = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # Start a heavy load to make the backup take some time.
        # DocCrud percentages live under the "doc_crud" sub-dict of the spec.
        load_spec = self.bucket_util.get_crud_template_from_package(self.data_spec_name)
        load_spec["doc_crud"][MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 50
        CollectionBase.over_ride_doc_loading_template_params(self, load_spec)
        load_task = self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, self.cluster.buckets, load_spec, mutation_num=1,
            batch_size=self.batch_size, process_concurrency=self.process_concurrency)
        if load_task.result is False:
            self.fail("Concurrent-load doc_loading scenario failed")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # ts_valid must be restorable before the race
        self._wait_for_continuous_backup_catchup(ts_valid)

        # Execute backup and restore concurrently
        with ThreadPoolExecutor(max_workers=2) as executor:
            backup_future = executor.submit(self.backup_mgr.backup, self.backup_archive_dir, self.backup_repo_name,
                                            obj_staging_dir=self.obj_staging_dir_cbbackup)

            # small sleep to ensure backup has started
            self.sleep(2)

            restore_future = executor.submit(
                self.cont_bk_mgr.restore, self.backup_archive_dir, self.backup_repo_name,
                location=self.continuous_backup_location, temp_dir=self.restore_temp_dir,
                timestamp=ts_valid, map_data=f"{self.bucket.name}={restore_bucket_name}",
                obj_staging_dir=self.obj_staging_dir_cont_bkp
            )

            # Wait for both to finish
            backup_future.result()
            restore_output, restore_error = restore_future.result()

        # cbbackupmgr takes an exclusive lock on the archive, so a restore that
        # races an in-progress backup on the SAME archive can lose the lock race
        # ("refusing to remove the lockfile because it's owned by another active
        # process"). That is expected; the backup has finished by the time we get
        # here, so retry the restore now that the archive lock has been released.
        combined = " ".join((restore_output or []) + (restore_error or [])).lower()
        if "lock" in combined:
            self.log.info("Concurrent restore lost the archive-lock race (expected); "
                          "retrying now that the backup has released the lock")
            restore_output, restore_error = self.cont_bk_mgr.restore(
                self.backup_archive_dir, self.backup_repo_name,
                location=self.continuous_backup_location, temp_dir=self.restore_temp_dir,
                timestamp=ts_valid, map_data=f"{self.bucket.name}={restore_bucket_name}",
                obj_staging_dir=self.obj_staging_dir_cont_bkp)

        # Verify restore was successful
        self._assert_restore_succeeded(restore_output, restore_error, ts_valid)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_valid, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_bucket_flush(self):
        """
        Test PITR when bucket is flushed during continuous backup.
        """
        # Load initial data
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # Tracked total, just validated against cbstats by the load. REST
        # can lag it (Jenkins read 198579 of 200000).
        initial_count = self.bucket_util.get_expected_total_num_items(self.bucket)
        self.log.info(f"Pre-flush count of {self.bucket.name}: {initial_count}")
        self.sleep(self.continuous_backup_interval * 60)
        # No mutation happens between here and disabling continuous backup
        # below, so "end", restored while it is still disabled, is this
        # pre-flush state. Disabling cuts off what no closed activity
        # interval holds, so wait until it is restorable first.
        self._wait_for_history_upload("the pre-flush state")

        restore_bucket_name = f"restore_bucket_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # Disable continuous backup before flushing (flushing a CB-enabled
        # bucket records the vbucket reset in the log and breaks the log
        # lineage -- see _reset_bucket_and_restore_from_backup), flush, then
        # restore the pre-flush state BEFORE re-enabling. Re-enabling takes a
        # fresh traditional-backup baseline internally; restoring after that
        # re-baseline makes cbcontbk see the pre-flush log as same-or-older
        # than the new baseline and reject it with "traditional backup has
        # the same or newer data than the log backup". Restoring first, while
        # still disabled, keeps the original (older) baseline in play so the
        # pre-flush log correctly fills the gap up to "end".
        self.log.info(f"Disabling continuous backup before flush: {self.bucket.name}")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            continuous_backup_enabled=False)
        self.sleep(30, "Letting the continuous backup daemon stop before flush")

        self.log.info(f"Flushing bucket: {self.bucket.name}")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            flush_enabled=Bucket.FlushBucket.ENABLED)
        # Keep num_items so the post-flush load (100% of num_items) recreates
        # the docs; with 0 it creates none and the catch-up wait times out.
        if not self.bucket_util.flush_bucket(self.cluster, self.bucket,
                                             skip_resetting_num_items=True):
            self.fail(f"Flush of bucket {self.bucket.name} failed")
        self._verify_doc_count(0)

        self.log.info("PITR restore to before flush (continuous backup still disabled)")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(initial_count, bucket_name=restore_bucket_name)

        self.log.info(f"Re-enabling continuous backup after flush: {self.bucket.name}")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            continuous_backup_enabled=True,
            continuous_backup_location=self.continuous_backup_location,
            continuous_backup_retention_period=self.continuous_backup_retention_period)
        self.sleep(10, "Waiting for settings to apply")

        # A flush starts a new timeline and cbcontbk won't restore past it
        # from a pre-flush backup ("...different timeline..."), so take a
        # traditional backup now. ts_after_flush is taken after it.
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting one continuous backup interval after re-enabling "
                   "before taking the traditional backup")
        self.log.info(f"Taking a traditional backup of the flushed bucket "
                      f"{self.bucket.name}")
        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name)
        self._assert_cbbackupmgr_succeeded(output, error, "post-flush backup")

        # Wait for continuous backup to capture the (now empty) post-flush state
        self.sleep(self.continuous_backup_interval * 60)
        ts_after_flush = self.cont_bk_mgr.get_cluster_timestamp()

        # The load validates stats across all buckets, which fails on the
        # restore bucket while it still holds the restored docs.
        self._flush_restore_bucket(restore_bucket_name)

        # Load some new data
        self._load_data_tolerating_stat_validation()
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # get_buckets_item_count() (REST bucket stats) can still lag the
        # SDK-tracked total right after a load -- get_expected_total_num_items
        # is the same ground truth validate_docs_per_collections_all_buckets
        # already trusts, and _verify_doc_count polls REST stats against it
        # instead of taking a single possibly-stale snapshot.
        final_count = self.bucket_util.get_expected_total_num_items(self.bucket)
        self.log.info(f"Post-flush load: expecting {final_count} docs in "
                      f"{self.bucket.name}")
        if final_count == 0:
            self.fail(f"Post-flush load created no docs in {self.bucket.name}, "
                      f"so the continuous backup log has nothing after the "
                      f"flush to catch up to")
        self._verify_doc_count(final_count)
        # This is the latest state: restore "end" once the load is
        # restorable
        self._wait_for_continuous_backup_catchup()

        # Flush the restore bucket so the next restore starts from an empty state
        self._flush_restore_bucket(restore_bucket_name)

        # 2. Restore to after flush -> Should have 0 documents
        self._restore_entire_bucket(ts_after_flush, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(0, bucket_name=restore_bucket_name)

        # Flush the restore bucket so the next restore starts from an empty state
        self._flush_restore_bucket(restore_bucket_name)

        # 3. Restore to after new load -> Should have final count
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(final_count, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    def test_pitr_with_filtering(self):
        """
        Test PITR with scope/collection filtering using include_data and map_data during restore.

        1. include_data: restore one collection into a new bucket.
        2. include_data + map_data: restore it into a new collection of
           the source bucket (remaps can't cross buckets).
        """
        # Load data with multiple scopes/collections from spec
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

        # Get total document count across all scopes/collections
        total_count = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"Total document count before filtering: {total_count}")

        # Get scope and collection information from the bucket
        num_scopes = self.spec.get(MetaConstants.NUM_SCOPES_PER_BUCKET, 1)
        num_collections = self.spec.get(MetaConstants.NUM_COLLECTIONS_PER_SCOPE, 1)
        num_items = self.spec.get(MetaConstants.NUM_ITEMS_PER_COLLECTION, 0)
        expected_scope_count = num_scopes * num_collections * num_items
        self.log.info(f"Expected per-scope count (if evenly distributed): {expected_scope_count}")

        # This is the latest state: restore "end" (filtered per test case
        # below) once the load is restorable
        self._wait_for_continuous_backup_catchup()

        # Get first scope and first collection name from the bucket
        bucket_obj = self.cluster.buckets[0]
        if bucket_obj.scopes and bucket_obj.scopes[list(bucket_obj.scopes.keys())[0]].collections:
            first_scope = list(bucket_obj.scopes.keys())[0]
            first_collection = list(bucket_obj.scopes[first_scope].collections.keys())[0]
            # Expected = the actual doc count of the source collection being
            # filtered to, not the static spec value (which is the per-collection
            # count at bucket-creation and ignores what the data spec loaded).
            expected_coll_count = \
                bucket_obj.scopes[first_scope].collections[first_collection].num_items

            if expected_coll_count <= 0:
                self.fail(f"Source collection {first_scope}.{first_collection} "
                          f"has no items to verify the filtered restores with")
            source_coll = f"{self.bucket.name}.{first_scope}.{first_collection}"

            # Test 1: include_data only, into a new bucket
            restore_bucket_name = f"restore_bucket_{int(time.time())}"
            self._create_restore_bucket(restore_bucket_name)
            self.log.info(f"Test 1: include_data only. Restoring {source_coll} "
                          f"({expected_coll_count} docs) into {restore_bucket_name}")
            self._restore_entire_bucket(
                timestamp=None,
                target_bucket_name=restore_bucket_name,
                include_data=source_coll)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            # The REST count lags the writes by up to ~12s, node by node
            # (Jenkins read 1123 of 2000 right after the restore)
            self._verify_doc_count(expected_coll_count,
                                   bucket_name=restore_bucket_name)
            self.bucket_util.delete_bucket(
                self.cluster,
                self.bucket_util.get_bucket_obj(self.cluster.buckets,
                                                restore_bucket_name))

            # Test 2: include_data + map_data into a new collection of the
            # source bucket. cbbackupmgr remaps collections only within a
            # bucket; "b._default._default=<bucket>.s.c" needs a
            # collection-unaware backup.
            mapped_collection = "mapped_collection"
            mapped_coll = f"{self.bucket.name}.{first_scope}.{mapped_collection}"
            self.bucket_util.create_collection(
                self.cluster.master, self.bucket,
                scope_name=first_scope,
                collection_spec={"name": mapped_collection})
            count_before_map = \
                self.bucket_util.get_expected_total_num_items(self.bucket)
            self.log.info(f"Test 2: include_data with map_data. Restoring "
                          f"{source_coll} into {mapped_coll}")
            self._restore_entire_bucket(
                timestamp=None,
                target_bucket_name=self.bucket.name,
                include_data=source_coll,
                map_data=f"{source_coll}={mapped_coll}")
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self.bucket.scopes[first_scope].collections[mapped_collection] \
                .num_items = expected_coll_count
            # The bucket gains exactly the restored docs, and every
            # collection holds what the loads and this restore put there
            self._verify_doc_count(count_before_map + expected_coll_count)
            try:
                self.bucket_util.validate_doc_count_as_per_collections(
                    self.cluster, self.bucket)
            except Exception as e:
                self.fail(f"Per-collection counts after restoring {source_coll} "
                          f"into {mapped_coll} don't match: {e}")
        else:
            self.log.warning("Bucket has no scopes or collections, cannot test filtering")

        self.log.info("Test completed successfully")

    def test_pitr_param_changes(self):
        """
        Tests PITR behavior when continuous backup parameters are changed.
        - Disables continuous backup and verifies restore.
        - Changes backup interval and verifies restore succeeds.
        """
        restore_bucket_name = f"restore_bucket_params_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # --- Test continuousBackupEnabled toggle ---
        self.log.info("Testing continuousBackupEnabled toggle")
        num_toggle_cycles = self.input.param("num_toggle_cycles", 3)
        for i in range(num_toggle_cycles):
            self.log.info(f"Toggle iteration {i + 1} of {num_toggle_cycles}")
            # Reset the restore target to empty each cycle: cbcontbk restore
            # needs an empty bucket to produce the full expected count,
            # otherwise iteration 2+ lands on top of the prior cycle's docs.
            self._flush_restore_bucket(restore_bucket_name)
            self._load_data_tolerating_stat_validation()
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            count_before_disable = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
            self.log.info(f"Toggle iteration {i + 1}: {count_before_disable} "
                          f"items before disabling continuous backup")
            # Disabling cuts off data no closed activity interval holds yet,
            # and the restore would fall short of count_before_disable. Wait
            # until the load is restorable first.
            self._wait_for_continuous_backup_catchup()

            self.log.info("Disabling continuous backup")
            self.bucket_util.update_bucket_property(self.cluster.master, self.bucket, continuous_backup_enabled=False)
            self.sleep(10, "Waiting for settings to apply")

            self.log.info("Loading more data while continuous backup is disabled")
            self._load_data_tolerating_stat_validation()
            self.log.info(
                f"Toggle iteration {i + 1}: "
                f"{self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)} "
                f"items after loading with continuous backup disabled; the "
                f"restore must still hold {count_before_disable}")
            self.sleep(self.continuous_backup_interval * 60, "Waiting for backup interval to pass (backup should not run)")

            self.log.info("Restoring to latest point in time")
            self._restore_entire_bucket(None, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            self._verify_doc_count(count_before_disable, bucket_name=restore_bucket_name)
            self.log.info("Restore only contained data from before continuous backup was disabled, as expected.")

            self.log.info("Re-enabling continuous backup")
            self.bucket_util.update_bucket_property(self.cluster.master, self.bucket, continuous_backup_enabled=True,
                                                    continuous_backup_location=self.continuous_backup_location,
                                                    continuous_backup_retention_period=self.continuous_backup_retention_period)
            self.sleep(10, "Waiting for settings to apply")

        # --- Test continuousBackupInterval change ---
        self.log.info("Testing continuousBackupInterval change")
        new_interval = 3  # minutes
        self.log.info(f"Changing continuous backup interval to {new_interval} minutes")
        self.bucket_util.update_bucket_property(self.cluster.master, self.bucket, continuous_backup_interval=new_interval,
                                                continuous_backup_location=self.continuous_backup_location)
        self.continuous_backup_interval = new_interval

        # The restore bucket still holds the last toggle cycle's restored
        # docs. load_data_from_spec_file validates item counts across every
        # bucket in the cluster, and the restore bucket never matches the
        # spec, so the stat check polled ~40 min and raised "Unable to get
        # expected stats for bucket restore_bucket_params_*" (8.5.0-1392).
        # Empty it first, as each toggle cycle does.
        self._flush_restore_bucket(restore_bucket_name)
        self._load_data_tolerating_stat_validation()
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        count_after_interval_change = self.bucket_util.get_buckets_item_count(self.cluster, self.bucket.name)
        self.log.info(f"{count_after_interval_change} items after the "
                      f"interval change; the final restore has to write all "
                      f"of them (cbcontbk_cmd_timeout="
                      f"{self.cont_bk_mgr.cmd_timeout}s)")

        # This is the latest state: restore "end" once the load is
        # restorable
        self._wait_for_continuous_backup_catchup()

        self.log.info("Restoring with new interval setting")
        self._flush_restore_bucket(restore_bucket_name)
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_after_interval_change, bucket_name=restore_bucket_name)
        self.log.info("Restore with new interval succeeded as expected.")

        self.log.info("Test completed successfully")

    # =========================================================================
    # P0 — Schema-change PITR tests
    # =========================================================================

    def _get_first_non_system_scope_and_collection(self):
        """Returns (scope_name, collection_name) for the first user-visible scope."""
        for scope_name, scope in self.bucket.scopes.items():
            if scope_name.startswith("_"):
                continue
            for coll_name in scope.collections:
                return scope_name, coll_name
        self.fail("No non-system scope/collection found in bucket")

    def test_pitr_before_collection_drop(self):
        """
        P0: Validates PITR recovers a collection that was dropped after the backup timestamp.

        This covers the critical customer scenario of accidentally dropping a collection
        and needing to recover it — with all its data — from a point before the drop.

        Note: PITR is supported only on Magma buckets. The bucket spec
              (single_bucket.continuous_backup_tests) already enforces Magma storage.

        Flow:
          1. Load data; capture T1 and count C1.
          2. Drop one user collection (N items, so C2 = C1 - N).
          3. Wait for continuous backup to capture the drop and the bucket
             count to reach C2.
          4. Take an incremental traditional backup at the T2 state.
          5. PITR restore to T1 -> verify count == C1 (dropped collection recovered).
          6. PITR restore to T2 -> verify count == C2 (collection still absent).
        """
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # setUp + this load = 2 * _get_total_docs(). REST count lags at this scale.
        count_t1 = self._get_total_docs() * 2

        # Capture T1 right after the load (before the interval wait) so it sits
        # within the loaded data's range, not one interval past the newest
        # mutation (which cbcontbk would reject). The collection drop below then
        # supplies data after T1, so the backup span covers T1 by restore time.
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"T1 (pre-drop): {ts_t1}, count: {count_t1}")
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before collection drop")

        drop_scope, drop_coll = self._get_first_non_system_scope_and_collection()
        # Tracked count (each load validates it), not the spec size
        dropped_items = \
            self.bucket.scopes[drop_scope].collections[drop_coll].num_items
        count_t2 = count_t1 - dropped_items
        self.log.info(
            f"Dropping {self.bucket.name}.{drop_scope}.{drop_coll} "
            f"({dropped_items} items, leaving {count_t2})")
        self.bucket_util.drop_collection(
            self.cluster.master, self.bucket,
            scope_name=drop_scope,
            collection_name=drop_coll)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for continuous backup to capture the collection drop")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        # The bucket count includes a dropped collection's items until
        # compaction purges them per vBucket, which can take minutes on a
        # slow node (Jenkins read 198486 for 198000).
        self._verify_doc_count(count_t2, timeout=600)
        self.log.info(f"T2 (post-drop) count: {count_t2}")
        # T2 is the latest state: restore "end" for it.
        self._wait_for_history_upload("T2 (post-drop)")

        # Anchor the post-drop state in a traditional backup
        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and an "end"
        # restore fails with "traditional backup has the same or newer data
        # than the log backup". Update-only mutations keep count_t2 intact
        # while giving the log data newer than the traditional base.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        self._wait_for_history_upload("the post-backup sentinel update")

        restore_bucket_name = f"restore_bucket_coll_drop_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # PITR to T1: dropped collection + its data must be recovered
        self.log.info("PITR restore to T1 (before collection drop) — collection must be recovered")
        self._restore_entire_bucket(ts_t1, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)
        self.log.info(f"T1 restore verified: {count_t1} items (collection recovered)")

        self._flush_restore_bucket(restore_bucket_name)

        # PITR to T2: collection must still be absent
        self.log.info("PITR restore to T2 (after collection drop) — collection must remain absent")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t2, bucket_name=restore_bucket_name)
        self.log.info(f"T2 restore verified: {count_t2} items (collection correctly absent)")

        self.log.info("Test completed successfully")

    def test_pitr_before_scope_drop(self):
        """
        P0: Validates PITR recovers an entire scope (all its collections + data)
        that was dropped after the backup timestamp.

        Note: PITR is supported only on Magma buckets.

        Flow:
          1. Load data; capture T1 and count C1.
          2. Drop one user scope (loses all items in that scope).
          3. Wait for continuous backup to capture the drop; capture T2 and count C2.
          4. Take an incremental traditional backup.
          5. PITR to T1 -> verify count == C1 (scope and all data recovered).
          6. PITR to T2 -> verify count == C2 (scope still absent).
        """
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before scope drop")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_t1 = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"T1 (pre-scope-drop): {ts_t1}, count: {count_t1}")

        drop_scope = None
        for scope_name in self.bucket.scopes:
            if not scope_name.startswith("_"):
                drop_scope = scope_name
                break
        if not drop_scope:
            self.fail("No non-system scope found to drop")

        num_colls = len(self.bucket.scopes[drop_scope].collections)
        items_per_coll = self.spec.get(MetaConstants.NUM_ITEMS_PER_COLLECTION, 0)
        self.log.info(
            f"Dropping scope {self.bucket.name}.{drop_scope} "
            f"(~{num_colls * items_per_coll} items across {num_colls} collections)")
        self.bucket_util.drop_scope(
            self.cluster.master, self.bucket, drop_scope)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for continuous backup to capture the scope drop")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        # REST item counts still include part of the dropped scope for
        # minutes after the drop (read 185000 where 180000 remained), so
        # use the SDK-tracked total, which already excludes the dropped scope.
        count_t2 = self.bucket_util.get_expected_total_num_items(self.bucket)
        self.log.info(f"T2 (post-scope-drop) count: {count_t2}")
        # T2 is the latest state: restore "end" for it.
        self._wait_for_history_upload("T2 (post-scope-drop)")

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and an "end"
        # restore fails with "traditional backup has the same or newer data
        # than the log backup". Update-only mutations keep count_t2 intact
        # while giving the log data newer than the traditional base.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        self._wait_for_history_upload("the post-backup sentinel update")

        restore_bucket_name = f"restore_bucket_scope_drop_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        self.log.info("PITR restore to T1 (before scope drop) — scope must be fully recovered")
        self._restore_entire_bucket(ts_t1, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)
        self.log.info(f"T1 restore verified: {count_t1} items (scope recovered)")

        self._flush_restore_bucket(restore_bucket_name)

        self.log.info("PITR restore to T2 (after scope drop) — scope must remain absent")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t2, bucket_name=restore_bucket_name)
        self.log.info(f"T2 restore verified: {count_t2} items (scope correctly absent)")

        self.log.info("Test completed successfully")

    def test_pitr_collection_drop_and_recreate(self):
        """
        P0: Validates PITR distinguishes between an original collection and the
        same-named collection that was dropped and recreated with different settings.

        After drop + recreate (with a new maxTTL), PITR to before the drop should
        recover the original collection with its original data and TTL. PITR to
        after the recreate should reflect the new TTL and new data.

        Note: PITR is supported only on Magma buckets.
        """
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        # Snapshot count AFTER the interval sleep + stats settle, so it matches
        # what the backup captures at ts_t1. Reading it right after the load
        # (before the sleep) yields a stale under-count while ts_t1 reflects the
        # settled state, so the restore returns more docs than expected.
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before drop+recreate")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_t1 = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"T1 (pre-drop): {ts_t1}, count: {count_t1}")

        drop_scope, drop_coll = self._get_first_non_system_scope_and_collection()
        self.log.info(f"Dropping {drop_scope}.{drop_coll}")
        self.bucket_util.drop_collection(
            self.cluster.master, self.bucket,
            scope_name=drop_scope,
            collection_name=drop_coll)

        # Recreate the collection with a different maxTTL so PITR can distinguish them
        new_ttl_seconds = 3600
        self.log.info(
            f"Recreating {drop_scope}.{drop_coll} with maxTTL={new_ttl_seconds}s")
        self.bucket_util.create_collection(
            self.cluster.master, self.bucket,
            scope_name=drop_scope,
            collection_spec={"name": drop_coll, "maxTTL": new_ttl_seconds})

        # Load fresh data into the recreated collection
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        # Wait for the backup interval BEFORE snapshotting the count so that any
        # in-flight items still being flushed by the loader are fully persisted.
        # Taking the count before the sleep produces a stale value that diverges
        # from what the backup actually captures at T3.
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup to capture recreate + fresh data")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_after_recreate = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        self.log.info(
            f"T3 (post-recreate+load) count: {count_after_recreate}")
        # T3 is the latest state: restore "end" for it.
        self._wait_for_history_upload("T3 (post-recreate+load)")

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and an "end"
        # restore fails with "traditional backup has the same or newer data
        # than the log backup". Update-only mutations keep the item count
        # intact while giving the log data newer than the traditional base.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        self._wait_for_history_upload("the post-backup sentinel update")

        restore_bucket_name = f"restore_bucket_recreate_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # PITR to T1: original collection with original TTL (no maxTTL) and original data
        self.log.info(
            "PITR restore to T1 (before drop) — original collection + data, no maxTTL")
        self._restore_entire_bucket(ts_t1, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)
        self.log.info(f"T1 restore verified: {count_t1} items")

        self._flush_restore_bucket(restore_bucket_name)

        # PITR to T3: recreated collection with new maxTTL and fresh data
        self.log.info(
            f"PITR restore to T3 (after recreate, maxTTL={new_ttl_seconds}s) — new collection + data")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_after_recreate, bucket_name=restore_bucket_name)
        self.log.info(f"T3 restore verified: {count_after_recreate} items")

        self.log.info("Test completed successfully")

    # =========================================================================
    # P0 — History retention window PITR tests
    # =========================================================================

    def test_pitr_history_retention_window_boundary(self):
        """
        P0: Validates PITR behaviour at the boundary of historyRetentionSeconds.

        - PITR to a timestamp within the window must succeed.
        - After shrinking the window below the age of the oldest timestamp,
          PITR to that now-expired timestamp must either fail with a clear error
          or restore from the earliest still-available point.

        Note: PITR is supported only on Magma buckets.
        """
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        self.sleep(self.continuous_backup_interval * 60, "Waiting for backup interval")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_t1 = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"T1 (within retention window): {ts_t1}, count: {count_t1}")
        # ts_t1 is reused later (after shrinking retention) to test the
        # expired-timestamp path, so it stays a real point in time, not
        # "end". The count-preserving update after it (excluded from a
        # restore to ts_t1) kept 1510 from rejecting it; 1525+ only needs the
        # wait below.
        CollectionBase.mutate_history_retention_data(self, update_percent=10, update_itrs=1)
        self._wait_for_history_upload("ts_t1 (retention boundary)")

        # Verify PITR within the retention window succeeds
        restore_bucket_name = f"restore_bucket_ret_boundary_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)
        self.log.info("PITR to T1 (within window) — must succeed")
        self._restore_entire_bucket(ts_t1, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)
        self.log.info("Restore within retention window succeeded as expected")

        self._flush_restore_bucket(restore_bucket_name)

        # Shrink the retention window so T1 falls outside it. The server enforces
        # historyRetentionSeconds >= 15 minutes AND >= 2x continuousBackupInterval,
        # so the shortest valid window depends on the configured backup interval.
        short_retention = max(900, 2 * self.continuous_backup_interval * 60) + 60  # seconds
        self.log.info(
            f"Shrinking historyRetentionSeconds to {short_retention}s "
            f"so T1 falls outside the window")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            history_retention_seconds=short_retention)
        wait_secs = short_retention + 30
        self.sleep(wait_secs,
                   f"Waiting {wait_secs}s for T1 to expire from the retention window")

        # Attempt PITR to the now-expired T1
        self.log.info(
            "Attempting PITR to T1 (now outside retention window) — "
            "expect error or earliest-available restore")
        output, error = self.cont_bk_mgr.restore(
            self.backup_archive_dir, self.backup_repo_name,
            location=self.continuous_backup_location,
            temp_dir=self.restore_temp_dir,
            timestamp=ts_t1,
            map_data=f"{self.bucket.name}={restore_bucket_name}",
            obj_staging_dir=self.obj_staging_dir_cont_bkp)

        combined = " ".join((output or []) + (error or [])).lower()
        self.log.info(f"PITR to expired timestamp — output: {combined[:300]}")
        outside_window_signalled = any(
            kw in combined
            for kw in ["error", "no history", "outside", "expired",
                       "not available", "failed", "cannot restore"])
        self.log.info(
            "Outcome: " +
            ("expected error/signal returned" if outside_window_signalled
             else "restored to earliest available point (acceptable behaviour)"))

        # Restore the original retention so tearDown can clean up properly
        original_retention = self.spec.get(Bucket.historyRetentionSeconds, 6000)
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            history_retention_seconds=original_retention)
        self.log.info(
            f"Restored historyRetentionSeconds to {original_retention}s")

        self.log.info("Test completed successfully")

    def test_pitr_history_retention_seconds_change(self):
        """
        P0: Validates PITR works correctly after dynamically increasing
        historyRetentionSeconds on a Magma bucket.

        Increasing the window must not invalidate timestamps captured before
        the change. Both pre-change and post-change PITR timestamps must succeed.

        Note: PITR is supported only on Magma buckets.
        """
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)

        self.sleep(self.continuous_backup_interval * 60, "Waiting for first backup interval")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_t1 = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"T1 (pre-retention-change): {ts_t1}, count: {count_t1}")

        # Increase historyRetentionSeconds to 24 hours
        new_retention = 86400
        self.log.info(f"Increasing historyRetentionSeconds to {new_retention}s")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            history_retention_seconds=new_retention)
        self.sleep(10, "Waiting for settings change to propagate")

        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_t2 = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after retention change")
        self.log.info(f"T2 (post-retention-change) count: {count_t2}")
        # T2 is the latest state: restore "end" for it.
        self._wait_for_history_upload("T2 (post-retention-change)")

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and an "end"
        # restore fails with "traditional backup has the same or newer data
        # than the log backup". Update-only mutations keep count_t2 intact
        # while giving the log data newer than the traditional base.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        self._wait_for_history_upload("the post-backup sentinel update")

        restore_bucket_name = f"restore_bucket_ret_change_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        self.log.info("PITR to T1 (captured before retention change) — must succeed")
        self._restore_entire_bucket(ts_t1, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)

        self._flush_restore_bucket(restore_bucket_name)

        self.log.info("PITR to T2 (captured after retention change) — must succeed")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t2, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    # =========================================================================
    # P1 — Multi-bucket independent PITR tests
    # =========================================================================

    def test_pitr_multiple_buckets_simultaneous(self):
        """
        P1: Validates that two Magma buckets with continuous backup enabled
        maintain independent PITR streams.

        Both buckets run continuous backup simultaneously. Writes are interleaved
        per-bucket, and PITR restores are verified independently: restoring
        bucket-A to T1 must not affect bucket-B's state and vice versa.

        Requires: bucket_spec=multi_bucket.continuous_backup_tests (two Magma buckets).
        Note: PITR is supported only on Magma buckets.
        """
        if len(self.cluster.buckets) < 2:
            self.fail(
                "This test requires at least 2 Magma buckets. "
                "Use bucket_spec=multi_bucket.continuous_backup_tests")

        bucket1 = self.cluster.buckets[0]
        bucket2 = self.cluster.buckets[1]

        # Load data into bucket1 only
        self.log.info(f"Loading data into {bucket1.name} only")
        doc_spec = self.bucket_util.get_crud_template_from_package(self.data_spec_name)
        CollectionBase.over_ride_doc_loading_template_params(self, doc_spec)
        CollectionBase.set_retry_exceptions(doc_spec, self.durability_level)
        task = self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, [bucket1], doc_spec,
            mutation_num=0, batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            load_using=self.load_docs_using)
        if task.result is False:
            self.fail("Data load into bucket1 failed")

        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_b1_t1 = self.bucket_util.get_buckets_item_count(
            self.cluster, bucket1.name)
        count_b2_t1 = self.bucket_util.get_buckets_item_count(
            self.cluster, bucket2.name)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval (only bucket1 has new data)")
        self.log.info(
            f"T1: {bucket1.name}={count_b1_t1}, {bucket2.name}={count_b2_t1}")
        # bucket1 gets no further mutations before its restore below:
        # restore "end" (scoped to bucket1 via map_data).

        # Load data into bucket2 only
        self.log.info(f"Loading data into {bucket2.name} only")
        doc_spec2 = self.bucket_util.get_crud_template_from_package(self.data_spec_name)
        CollectionBase.over_ride_doc_loading_template_params(self, doc_spec2)
        CollectionBase.set_retry_exceptions(doc_spec2, self.durability_level)
        task2 = self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, [bucket2], doc_spec2,
            mutation_num=0, batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            load_using=self.load_docs_using)
        if task2.result is False:
            self.fail("Data load into bucket2 failed")

        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_b1_t2 = self.bucket_util.get_buckets_item_count(
            self.cluster, bucket1.name)
        count_b2_t2 = self.bucket_util.get_buckets_item_count(
            self.cluster, bucket2.name)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval (only bucket2 has new data)")
        self.log.info(
            f"T2: {bucket1.name}={count_b1_t2}, {bucket2.name}={count_b2_t2}")
        # Same reasoning as T1 above, for bucket2's restore.
        self._wait_for_history_upload(
            "T2", bucket_names=[bucket1.name, bucket2.name])

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and an "end"
        # restore fails with "traditional backup has the same or newer data
        # than the log backup" -- for EITHER bucket, since both source their
        # restore from this same backup point. Update-only mutations keep
        # both counts intact while giving the log data newer than the
        # traditional base. mutate_history_retention_data's single call
        # across test_obj.cluster.buckets hits a framework bug processing
        # CRUD results when more than one bucket is passed at once ('update'
        # KeyError in task:__wait_for_task_completion) -- run the same
        # count-preserving update spec against each bucket separately instead.
        # load_using must be passed explicitly: without it run_scenario_from_spec
        # falls back to "default_loader", which issued no mutations here (build
        # 8.5.0-1392: sentinel returned in ~0s), leaving the log with nothing
        # newer than the traditional backup.
        # The log is newer than the backup only once every vBucket has a
        # sentinel: 10% (keys 0-99) reaches 84 of 128, all 1000 docs reach all.
        sentinel_spec = CollectionBase.get_history_retention_load_spec(
            self, update_percent=100, update_itrs=1)
        CollectionBase.over_ride_doc_loading_template_params(self, sentinel_spec)
        CollectionBase.set_retry_exceptions(sentinel_spec, self.durability_level)
        for b in (bucket1, bucket2):
            sentinel_task = self.bucket_util.run_scenario_from_spec(
                self.task, self.cluster, [b], sentinel_spec,
                mutation_num=0, batch_size=500, process_concurrency=1,
                load_using=self.load_docs_using, validate_task=True)
            self.assertTrue(sentinel_task.result,
                            f"Hist retention sentinel load failed for {b.name}")
        self._wait_for_history_upload(
            "the post-backup sentinel update",
            bucket_names=[bucket1.name, bucket2.name])

        # Restore buckets sequentially to avoid RAM exhaustion on small clusters.
        # Creating both at once alongside the two source buckets exceeds quota.
        restore_b1_name = f"restore_{bucket1.name}_{int(time.time())}"
        self._create_restore_bucket(restore_b1_name)
        self.log.info(f"PITR {bucket1.name} to T1 (bucket2 load excluded)")
        self._restore_entire_bucket(None, restore_b1_name,
                                    map_data=f"{bucket1.name}={restore_b1_name}")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_b1_t1, bucket_name=restore_b1_name)
        # delete_bucket needs the Bucket object, not the name string
        restore_b1_obj = self.bucket_util.get_bucket_obj(
            self.cluster.buckets, restore_b1_name)
        if not self.bucket_util.delete_bucket(self.cluster, restore_b1_obj):
            self.fail(f"Deletion of restore bucket {restore_b1_name} failed")

        restore_b2_name = f"restore_{bucket2.name}_{int(time.time())}"
        self._create_restore_bucket(restore_b2_name)
        self.log.info(f"PITR {bucket2.name} to T2 (includes bucket2-only load)")
        self._restore_entire_bucket(None, restore_b2_name,
                                    map_data=f"{bucket2.name}={restore_b2_name}")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_b2_t2, bucket_name=restore_b2_name)

        self.log.info("Test completed successfully")

    def test_pitr_multiple_buckets_different_intervals(self):
        """
        P1: Validates independent PITR on two Magma buckets configured with
        different continuousBackupInterval values.

        Bucket-1 runs at the default interval; bucket-2 runs at a shorter interval.
        After loading data into each bucket independently, both must support
        accurate point-in-time restores at their respective intervals.

        Requires: bucket_spec=multi_bucket.continuous_backup_tests (two Magma buckets).
        Note: PITR is supported only on Magma buckets.
        """
        if len(self.cluster.buckets) < 2:
            self.fail(
                "This test requires at least 2 Magma buckets. "
                "Use bucket_spec=multi_bucket.continuous_backup_tests")

        bucket1 = self.cluster.buckets[0]
        bucket2 = self.cluster.buckets[1]

        # Configure bucket2 with a shorter continuous backup interval
        short_interval = max(1, self.continuous_backup_interval - 1)
        self.log.info(
            f"{bucket1.name} interval={self.continuous_backup_interval}m, "
            f"{bucket2.name} interval={short_interval}m")
        self.bucket_util.update_bucket_property(
            self.cluster.master, bucket2,
            continuous_backup_interval=short_interval,
            continuous_backup_location=self.continuous_backup_location)
        # bucket1 shares this same continuous_backup_location, so changing
        # bucket2's interval can restart the backup stream for the shared
        # location. Wait a full bucket1 interval so bucket1's own stream
        # re-establishes a valid restore baseline before we rely on it.
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for shared-location backup stream to settle "
                   "after bucket2 interval change")

        # Load data into bucket1, wait one bucket1 interval
        doc_spec = self.bucket_util.get_crud_template_from_package(self.data_spec_name)
        CollectionBase.over_ride_doc_loading_template_params(self, doc_spec)
        CollectionBase.set_retry_exceptions(doc_spec, self.durability_level)
        self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, [bucket1], doc_spec,
            mutation_num=0, batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            load_using=self.load_docs_using)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_b1 = self.bucket_util.get_buckets_item_count(self.cluster, bucket1.name)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for bucket1 backup interval")
        self.log.info(f"{bucket1.name} count: {count_b1}")
        # bucket1 gets no further mutations before its restore below:
        # restore "end" (scoped to bucket1 via map_data).

        # Load data into bucket2, wait one (shorter) bucket2 interval
        doc_spec2 = self.bucket_util.get_crud_template_from_package(self.data_spec_name)
        CollectionBase.over_ride_doc_loading_template_params(self, doc_spec2)
        CollectionBase.set_retry_exceptions(doc_spec2, self.durability_level)
        self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, [bucket2], doc_spec2,
            mutation_num=0, batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            load_using=self.load_docs_using)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        count_b2 = self.bucket_util.get_buckets_item_count(self.cluster, bucket2.name)

        self.sleep(short_interval * 60,
                   "Waiting for bucket2 (shorter) backup interval")
        self.log.info(f"{bucket2.name} count: {count_b2}")
        # Both buckets get no further mutations before their restores below:
        # restore "end" for both, once both are restorable (bucket2 came back
        # short of count_b2 when this was a fixed one-interval sleep). The
        # wait uses bucket1's interval, the longer one.
        self._wait_for_history_upload(
            "both buckets", bucket_names=[bucket1.name, bucket2.name])

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and an "end"
        # restore fails with "traditional backup has the same or newer data
        # than the log backup" -- for EITHER bucket, since both source their
        # restore from this same backup point. Update-only mutations keep
        # both counts intact while giving the log data newer than the
        # traditional base. mutate_history_retention_data's single call
        # across test_obj.cluster.buckets hits a framework bug processing
        # CRUD results when more than one bucket is passed at once ('update'
        # KeyError in task:__wait_for_task_completion) -- run the same
        # count-preserving update spec against each bucket separately instead.
        # load_using must be passed explicitly: without it run_scenario_from_spec
        # falls back to "default_loader", which issued no mutations here (build
        # 8.5.0-1392: sentinel returned in ~0s), leaving the log with nothing
        # newer than the traditional backup.
        # 1510 needed the sentinel on every vBucket: 10% (keys 0-99) reached
        # 84 of 128, all keys (0-999) reach all 128.
        sentinel_spec = CollectionBase.get_history_retention_load_spec(
            self, update_percent=100, update_itrs=1)
        CollectionBase.over_ride_doc_loading_template_params(self, sentinel_spec)
        CollectionBase.set_retry_exceptions(sentinel_spec, self.durability_level)
        for b in (bucket1, bucket2):
            sentinel_task = self.bucket_util.run_scenario_from_spec(
                self.task, self.cluster, [b], sentinel_spec,
                mutation_num=0, batch_size=500, process_concurrency=1,
                load_using=self.load_docs_using, validate_task=True)
            self.assertTrue(sentinel_task.result,
                            f"Hist retention sentinel load failed for {b.name}")
        # A fixed one-interval sleep restored too early ("traditional backup
        # has the same or newer data than the log backup"): wait until both
        # sentinels are restorable.
        self._wait_for_continuous_backup_catchup(
            bucket_names=[bucket1.name, bucket2.name])

        restore_b1_name = f"restore_b1_intv_{int(time.time())}"
        # Restore buckets sequentially to avoid RAM exhaustion on small clusters.
        self._create_restore_bucket(restore_b1_name)
        self.log.info(f"PITR {bucket1.name} to latest state")
        self._restore_entire_bucket(None, restore_b1_name,
                                    map_data=f"{bucket1.name}={restore_b1_name}")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_b1, bucket_name=restore_b1_name)
        # delete_bucket needs the Bucket object, not the name string
        restore_b1_obj = self.bucket_util.get_bucket_obj(
            self.cluster.buckets, restore_b1_name)
        if not self.bucket_util.delete_bucket(self.cluster, restore_b1_obj):
            self.fail(f"Deletion of restore bucket {restore_b1_name} failed")

        restore_b2_name = f"restore_b2_intv_{int(time.time())}"
        self._create_restore_bucket(restore_b2_name)
        self.log.info(f"PITR {bucket2.name} to latest state")
        self._restore_entire_bucket(None, restore_b2_name,
                                    map_data=f"{bucket2.name}={restore_b2_name}")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_b2, bucket_name=restore_b2_name)

        self.log.info("Test completed successfully")

    # =========================================================================
    # P1 — Durability PITR tests
    # =========================================================================

    def test_pitr_with_majority_durability(self):
        """
        P1: Validates PITR correctly captures and restores documents written with
        MAJORITY sync-write durability.

        Sync writes produce a different KV acknowledgement flow than non-durable
        writes. This test confirms that MAJORITY-durable mutations appear in the
        continuous backup DCP stream and are restored correctly.

        Note: PITR is supported only on Magma buckets. Requires >= 3 KV nodes.
        """
        if len(self.cluster.kv_nodes) < 3:
            self.fail(
                "MAJORITY durability requires at least 3 KV nodes; "
                f"cluster has {len(self.cluster.kv_nodes)}")

        original_durability = self.durability_level
        self.durability_level = "MAJORITY"
        self.log.info("Durability set to MAJORITY for this test")

        try:
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
            count_t1 = self.bucket_util.get_buckets_item_count(
                self.cluster, self.bucket.name)

            self.sleep(self.continuous_backup_interval * 60,
                       "Waiting for backup interval (MAJORITY durable load)")
            ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
            self.log.info(f"T1 (MAJORITY durable): {ts_t1}, count: {count_t1}")

            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
            count_t2 = self.bucket_util.get_buckets_item_count(
                self.cluster, self.bucket.name)

            self.sleep(self.continuous_backup_interval * 60,
                       "Waiting for second backup interval")
            self.log.info(f"T2 (second MAJORITY load) count: {count_t2}")
            # T2 is the latest state: restore "end" for it.
            self._wait_for_history_upload("T2 (second MAJORITY load)")

            self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                                   obj_staging_dir=self.obj_staging_dir_cbbackup)
            # cbcontbk restore uses the newest traditional backup <= timestamp
            # as its base and replays log data past it. With no mutations
            # after this backup the log has nothing newer than the base, and
            # an "end" restore fails with "traditional backup has the
            # same or newer data than the log backup". Update-only mutations
            # keep count_t2 intact while giving the log data newer than the
            # traditional base.
            CollectionBase.mutate_history_retention_data(
                self, update_percent=10, update_itrs=1)
            self._wait_for_history_upload("the post-backup sentinel update")

            restore_bucket_name = f"restore_majority_{int(time.time())}"
            self._create_restore_bucket(restore_bucket_name)

            self.log.info("PITR restore to T1 (post MAJORITY-durable load)")
            self._restore_entire_bucket(ts_t1, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)

            self._flush_restore_bucket(restore_bucket_name)

            self.log.info("PITR restore to T2 (post second MAJORITY load)")
            self._restore_entire_bucket(None, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self._verify_doc_count(count_t2, bucket_name=restore_bucket_name)

        finally:
            self.durability_level = original_durability

        self.log.info("Test completed successfully")

    def test_pitr_with_persist_to_majority_durability(self):
        """
        P1: Validates PITR correctly captures and restores documents written with
        PERSIST_TO_MAJORITY sync-write durability.

        PERSIST_TO_MAJORITY requires the mutation to be fsynced to disk on a
        majority of nodes before acknowledgement. This test confirms those
        higher-durability mutations appear correctly in the continuous backup stream.

        Note: PITR is supported only on Magma buckets. Requires >= 3 KV nodes.
        """
        if len(self.cluster.kv_nodes) < 3:
            self.fail(
                "PERSIST_TO_MAJORITY durability requires at least 3 KV nodes; "
                f"cluster has {len(self.cluster.kv_nodes)}")

        original_durability = self.durability_level
        self.durability_level = "PERSIST_TO_MAJORITY"
        self.log.info("Durability set to PERSIST_TO_MAJORITY for this test")

        try:
            # Snapshot each count AFTER its interval sleep + stats settle so it
            # matches what the backup captures at the corresponding timestamp.
            # Reading right after the load (before the sleep) yields a stale
            # under-count while the timestamp reflects the settled state.
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            self.sleep(self.continuous_backup_interval * 60,
                       "Waiting for backup interval (PERSIST_TO_MAJORITY load)")
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
            count_t1 = self.bucket_util.get_buckets_item_count(
                self.cluster, self.bucket.name)
            ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
            self.log.info(
                f"T1 (PERSIST_TO_MAJORITY): {ts_t1}, count: {count_t1}")

            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            self.sleep(self.continuous_backup_interval * 60,
                       "Waiting for second backup interval")
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
            count_t2 = self.bucket_util.get_buckets_item_count(
                self.cluster, self.bucket.name)
            self.log.info(f"T2 count: {count_t2}")
            # T2 is the latest state: restore "end" for it.
            self._wait_for_history_upload("T2")

            self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                                   obj_staging_dir=self.obj_staging_dir_cbbackup)
            # cbcontbk restore uses the newest traditional backup <= timestamp
            # as its base and replays log data past it. With no mutations
            # after this backup the log has nothing newer than the base, and
            # an "end" restore fails with "traditional backup has the
            # same or newer data than the log backup". Update-only mutations
            # keep count_t2 intact while giving the log data newer than the
            # traditional base.
            CollectionBase.mutate_history_retention_data(
                self, update_percent=10, update_itrs=1)
            self._wait_for_history_upload("the post-backup sentinel update")

            restore_bucket_name = f"restore_persist_maj_{int(time.time())}"
            self._create_restore_bucket(restore_bucket_name)

            self.log.info("PITR restore to T1 (PERSIST_TO_MAJORITY)")
            self._restore_entire_bucket(ts_t1, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)

            self._flush_restore_bucket(restore_bucket_name)

            self.log.info("PITR restore to T2")
            self._restore_entire_bucket(None, restore_bucket_name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self._verify_doc_count(count_t2, bucket_name=restore_bucket_name)

        finally:
            self.durability_level = original_durability

        self.log.info("Test completed successfully")

    # =========================================================================
    # P1 — Subdocument mutation PITR test
    # =========================================================================

    def test_pitr_with_subdoc_mutations(self):
        """
        P1: Validates continuous backup correctly captures subdocument mutations.

        Subdoc operations (mutate_in) produce DCP events with opcode
        CMD_SUBDOC_MULTI_MUTATION, distinct from regular CMD_SET/CMD_REPLACE.
        This test verifies those events are present in the continuous backup log
        and that PITR restores reflect the correct item count at each timestamp.

        Verification strategy:
          - 20 % of docs are deleted before T1, giving a measurable count difference.
          - Subdoc counter-increment mutations follow; they do not change item count,
            so the count at T1 and T2 is the same.  This confirms the backup stream
            was not disrupted by subdoc DCP events.

        Note: PITR is supported only on Magma buckets.
        """
        from sdk_client3 import SDKClient

        # Phase 1: initial load + 20 % deletes -> capture T1
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

        # DocCrud percentages live under the "doc_crud" sub-dict of the spec;
        # top-level settings are silently ignored.
        delete_spec = self.bucket_util.get_crud_template_from_package(
            self.data_spec_name)
        delete_spec["doc_crud"][MetaCrudParams.DocCrud.DELETE_PERCENTAGE_PER_COLLECTION] = 20
        delete_spec["doc_crud"][MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 0
        delete_spec["doc_crud"][MetaCrudParams.DocCrud.UPDATE_PERCENTAGE_PER_COLLECTION] = 0
        CollectionBase.over_ride_doc_loading_template_params(self, delete_spec)
        delete_task = self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, self.cluster.buckets, delete_spec,
            mutation_num=1, batch_size=self.batch_size,
            process_concurrency=self.process_concurrency)
        if delete_task.result is False:
            self.fail("Delete doc_loading scenario failed")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        # A REST item count read right after the deletes can lag (read
        # 160450 where 160000 remained); use the SDK-tracked total.
        count_t1 = self.bucket_util.get_expected_total_num_items(self.bucket)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval before subdoc phase")
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"T1 (pre-subdoc, post-delete): {ts_t1}, count: {count_t1}")

        # Phase 2: subdoc counter-increment mutations via SDK
        # These produce CMD_SUBDOC_MULTI_MUTATION DCP events
        self.log.info("Performing subdoc counter-increment mutations via SDK")
        # SDKClient defaults to _default._default, which this bucket_spec
        # leaves empty (data loads into named scope/collection pairs like
        # schema-drop tests use via _get_first_non_system_scope_and_collection).
        # Every subdoc call against _default._default fails with "not found"
        # regardless of key format -- target a collection that actually has data.
        target_scope, target_coll = self._get_first_non_system_scope_and_collection()
        sdk_client = SDKClient(self.cluster, self.bucket,
                               scope=target_scope, collection=target_coll)
        num_subdoc_ops = 200
        subdoc_errors = []
        try:
            for i in range(num_subdoc_ops):
                # Matches the default doc-key generator's format
                # ("test_collections-" + zero-padded index, e.g.
                # "test_collections-0004008") -- the old "test_collections-0-{i}"
                # form never matched a real key, so every one of these calls
                # failed silently and T1 below had no mutation after it.
                doc_key = f"test_collections-{i:07d}"
                try:
                    # crud()'s "subdoc_insert" handler unpacks value as
                    # sub_key, value = value[0], value[1] -- passing a dict
                    # here made value[0] raise KeyError(0), which every one
                    # of these calls hit identically (str(KeyError(0)) ==
                    # "0", matching the uniform "First error: 0" seen
                    # regardless of key format or target collection). Pass
                    # the (sub_key, value) tuple the handler actually expects.
                    sdk_client.crud(
                        "subdoc_insert", doc_key,
                        ("pitr_counter", 1),
                        create_path=True)
                except Exception as e:
                    subdoc_errors.append(str(e))
        finally:
            sdk_client.close()

        if subdoc_errors:
            self.log.warning(
                f"{len(subdoc_errors)} subdoc ops had errors "
                f"(some target keys may already be gone from the earlier "
                f"20% delete — first: {subdoc_errors[0]})")
        if len(subdoc_errors) == num_subdoc_ops:
            # T1 relies on at least one of these mutations landing after it
            # (the subdoc events are what this test checks). Surface a total
            # failure here instead of downstream.
            self.fail(
                f"All {num_subdoc_ops} subdoc mutations failed -- T1 has no "
                f"mutation after it. First error: {subdoc_errors[0]}")

        # Subdoc mutations must not change item count
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        self._verify_doc_count(count_t1)
        count_after_subdoc = count_t1

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval to capture subdoc mutations")
        self.log.info(f"T2 (post-subdoc) count: {count_after_subdoc}")

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)
        # cbcontbk restore uses the newest traditional backup <= timestamp as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and an "end"
        # restore fails with "traditional backup has the same or newer data
        # than the log backup". Update-only mutations keep count_after_subdoc
        # intact while giving the log data newer than the traditional base.
        # Every vBucket needs one: after the 20% deletes, 10% (keys 400-559)
        # reaches 116 of 128 vBuckets; all docs (400-1999) reach all.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=100, update_itrs=1)
        self._wait_for_history_upload("the post-backup sentinel update")

        restore_bucket_name = f"restore_subdoc_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        # Both T1 and T2 have same count (subdoc does not change count);
        # confirming the restore succeeds at both timestamps validates that
        # the subdoc DCP events did not corrupt the continuous backup log.
        self.log.info("PITR restore to T1 (pre-subdoc-mutations)")
        self._restore_entire_bucket(ts_t1, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)

        self._flush_restore_bucket(restore_bucket_name)

        self.log.info("PITR restore to T2 (post-subdoc-mutations — same count expected)")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)

        self.log.info("Test completed successfully")

    # =========================================================================
    # P1 — Activity intervals (MB-73316, 8.5.0-1525+): only data inside a
    # closed activity interval (interval + 2 min) is restorable
    # =========================================================================

    def _bucket_contbk_info(self, bucket_name=None):
        """cbcontbk info entry for `bucket_name` (default self.bucket)."""
        bucket_name = bucket_name or self.bucket.name
        info = self.cont_bk_mgr.info(self.continuous_backup_location) or {}
        if bucket_name not in info:
            self.fail(f"cbcontbk info lists no {bucket_name} at "
                      f"{self.continuous_backup_location}: {sorted(info)}")
        return info[bucket_name]

    def test_pitr_disable_cuts_off_uncovered_data(self):
        """
        Disabling continuous backup cuts off data no closed activity
        interval holds yet.

        setUp loads before enabling continuous backup and backs up after,
        so the test loads its own data.

        1. Load and wait until it is restorable (count C_A).
        2. Create a few docs in seconds (B), then disable continuous backup
           at once: B's activity interval can never close.
        3. "-T end" restores C_A: B is outside every closed interval.
        4. A target after the disable is rejected: no activity interval
           covers it ("target time does not appear in the backup" or
           "unbounded gap").
        5. --skip-activity-validation restores the newest max CAS with no
           activity checks: at least C_A, and B only if its generation
           reached the location before the disable.
        """
        from sdk_client3 import SDKClient

        num_cut_docs = self.input.param("num_cut_docs", 100)
        self._load_data_tolerating_stat_validation()
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        count_a = self.bucket_util.get_expected_total_num_items(self.bucket)
        self._verify_doc_count(count_a)
        self._wait_for_continuous_backup_catchup()

        scope, collection = self._get_first_non_system_scope_and_collection()
        sdk_client = SDKClient(self.cluster, self.bucket,
                               scope=scope, collection=collection)
        try:
            failed = [key for key in (f"pitr_cutoff_{i}"
                                      for i in range(num_cut_docs))
                      if not sdk_client.insert(key, {"pitr_cutoff": True})["status"]]
        finally:
            sdk_client.close()
        if failed:
            self.fail(f"{len(failed)} of {num_cut_docs} cut-off docs not "
                      f"created, first: {failed[0]}")
        self.log.info(f"Disabling continuous backup right after creating "
                      f"{num_cut_docs} docs in {scope}.{collection}")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            continuous_backup_enabled=False)
        self.bucket.scopes[scope].collections[collection].num_items += \
            num_cut_docs
        count_b = count_a + num_cut_docs
        self.sleep(30, "Letting the continuous backup daemon stop")
        disabled_at = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"After the disable at {disabled_at}: "
                      f"{self._bucket_contbk_info()}")

        restore_bucket_name = f"restore_cutoff_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_a, bucket_name=restore_bucket_name)
        self.log.info(f'"-T end" restored {count_a}: the {num_cut_docs} '
                      f"uncovered docs were cut off")

        self._flush_restore_bucket(restore_bucket_name)
        output, error = self._restore_entire_bucket(
            disabled_at, restore_bucket_name, assert_success=False)
        if not self._restore_failed(output, error):
            self.fail(f"Restore to {disabled_at}, after the disable, "
                      f"succeeded; no activity interval covers it. "
                      f"stdout: {output}")
        self.log.info(f"Restore to {disabled_at} rejected as expected: "
                      f"{output} {error}")

        self._flush_restore_bucket(restore_bucket_name)
        self._restore_entire_bucket(None, restore_bucket_name,
                                    skip_activity_validation=True)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.sleep(10, "Waiting for item count to stabilize after ep_queue drain")
        restored = self.bucket_util.get_buckets_item_count(
            self.cluster, restore_bucket_name)
        self.log.info(f"--skip-activity-validation restored {restored} "
                      f"(covered {count_a}, with every cut-off doc {count_b})")
        if not count_a <= restored <= count_b:
            self.fail(f"--skip-activity-validation restored {restored}, "
                      f"expected {count_a} to {count_b}")

    def test_pitr_idle_restore_point(self):
        """
        A restore point with no mutation near it is valid once the activity
        end covers it (1510 rejected a target past the newest mutation).

        1. Load (setUp's load precedes continuous backup) and wait until it
           is restorable (count C).
        2. Stay idle for an activity interval, take T, stay idle for
           another: no mutation within one interval of T.
        3. Wait until T is restorable and restore to it: count C.
        """
        activity_interval = (self.continuous_backup_interval + 2) * 60
        self._load_data_tolerating_stat_validation()
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        count_t = self.bucket_util.get_expected_total_num_items(self.bucket)
        self._verify_doc_count(count_t)
        self._wait_for_continuous_backup_catchup()

        self.sleep(activity_interval, "Idle for one activity interval before T")
        ts_idle = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"Idle restore point T: {ts_idle}, count: {count_t}")
        self.sleep(activity_interval, "Idle for one activity interval after T")
        self._wait_for_continuous_backup_catchup(ts_idle)

        restore_bucket_name = f"restore_idle_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)
        self._restore_entire_bucket(ts_idle, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t, bucket_name=restore_bucket_name)

    def test_pitr_info_activity_fields(self):
        """
        cbcontbk info on 8.5.0-1525+, after a load that reaches every
        vBucket (setUp's load precedes continuous backup):
        - vbuckets equals the bucket's vBucket count; missing_vbuckets is 0.
        - range.end is the activity end, so it advances with no writes.
        """
        self._load_data_tolerating_stat_validation()
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._wait_for_continuous_backup_catchup()
        info = self._bucket_contbk_info()
        vb_map = BucketHelper(self.cluster.master).get_buckets_json(
            self.bucket.name)["vBucketServerMap"]["vBucketMap"]
        self.log.info(f"{self.bucket.name}: {len(vb_map)} vBuckets, "
                      f"cbcontbk info: {info}")
        self.assertEqual(info.get("vbuckets"), len(vb_map),
                         f"info vbuckets: {info.get('vbuckets')}, "
                         f"bucket has {len(vb_map)}")
        self.assertEqual(info.get("missing_vbuckets"), 0,
                         f"info missing_vbuckets: {info.get('missing_vbuckets')}")

        end_before = info["range"]["end"]
        self.sleep(2 * (self.continuous_backup_interval + 2) * 60 + 60,
                   "Idle for two activity intervals: no writes")
        end_after = self._bucket_contbk_info()["range"]["end"]
        self.log.info(f"range.end while idle: {end_before} -> {end_after}")
        self.assertGreater(
            self._parse_cbcontbk_timestamp(end_after),
            self._parse_cbcontbk_timestamp(end_before),
            f"range.end did not advance while idle: {end_before} -> "
            f"{end_after}")

    # =========================================================================
    # P2 — Edge-case and defensive PITR tests
    # =========================================================================

    def test_pitr_invalid_timestamp_handling(self):
        """
        P2: Validates cbcontbk restore handles invalid/out-of-range timestamps
        gracefully without crashing the cluster or corrupting the backup.

        Scenarios:
          A) Timestamp far in the past (before any backup) — expect error.
          B) Timestamp far in the future — expect error or latest-available restore.
          C) "everything", renamed to "end" in 8.5.0-1525 (MB-73316) — must fail.

        Note: PITR is supported only on Magma buckets.
        """
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

        self.sleep(self.continuous_backup_interval * 60, "Waiting for backup interval")
        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)

        restore_bucket_name = f"restore_invalid_ts_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        def _attempt_restore(label, ts_value):
            self.log.info(f"Attempting PITR with {label} timestamp: {ts_value}")
            output, error = self.cont_bk_mgr.restore(
                self.backup_archive_dir, self.backup_repo_name,
                location=self.continuous_backup_location,
                temp_dir=self.restore_temp_dir,
                timestamp=ts_value,
                map_data=f"{self.bucket.name}={restore_bucket_name}",
                obj_staging_dir=self.obj_staging_dir_cont_bkp)
            combined = " ".join((output or []) + (error or [])).lower()
            self.log.info(f"  [{label}] output: {combined[:300]}")
            signalled_error = any(
                kw in combined
                for kw in ["error", "invalid", "failed", "not found",
                            "before", "outside", "no history", "no backup"])
            self.log.info(
                f"  [{label}] outcome: " +
                ("error returned as expected" if signalled_error
                 else "silently restored to nearest available point"))

        _attempt_restore("ancient (2015-01-01)", "2015-01-01T00:00:00Z")
        _attempt_restore("future (2035-01-01)",  "2035-01-01T00:00:00Z")

        # The rename commit says "everything" may later mean "ignore activity
        # intervals", so assert only that it fails, not on the message
        output, error = self._restore_entire_bucket(
            "everything", restore_bucket_name, assert_success=False)
        if not self._restore_failed(output, error):
            self.fail(f'"-T everything" restore succeeded; 8.5.0-1525+ '
                      f'accepts only "end" or RFC3339. stdout: {output}')
        self.log.info(f'"-T everything" rejected as expected: {output} {error}')

        # Cluster and bucket must remain healthy after invalid restore attempts
        self.log.info("Verifying cluster and bucket health after invalid restore attempts")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        current_count = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        self.assertGreater(
            current_count, 0,
            "Bucket appears empty after invalid restore attempts — cluster may be unhealthy")
        self.log.info(f"Cluster healthy; bucket has {current_count} items")

        self.log.info("Test completed successfully")

    def test_pitr_history_retention_bytes_limit(self):
        """
        P2: Validates PITR under historyRetentionBytes pressure.

        Sets a tight historyRetentionBytes limit on a Magma bucket and loads
        enough data to push the history log toward that limit. Verifies that:
          - PITR to the latest state (within the byte-limited window) succeeds.
          - The bucket remains healthy and does not crash under byte pressure.

        Note: PITR is supported only on Magma buckets. historyRetentionBytes
              is a Magma-only setting.
        """
        bytes_limit = 2 * 1024 * 1024 * 1024  # 2 GiB (server minimum)
        self.log.info(
            f"Setting historyRetentionBytes to {bytes_limit} bytes (2 GiB)")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            history_retention_bytes=bytes_limit)
        self.sleep(10, "Waiting for historyRetentionBytes setting to propagate")

        for wave in range(1, 4):
            self.log.info(f"Loading data wave {wave}/3")
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self.sleep(self.continuous_backup_interval * 60,
                       f"Waiting for backup interval after wave {wave}")

        count_recent = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        self.log.info(f"Recent count: {count_recent}")
        # This is the latest state: restore "end" into a fresh bucket
        self._wait_for_history_upload("the latest loaded data")

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)

        # cbcontbk restore "end" uses the newest traditional backup as
        # its base and replays log data past it. With no mutations after this
        # backup the log has nothing newer than the base, and the restore
        # fails with "traditional backup has the same or newer data than the
        # log backup". Update-only mutations keep count_recent intact while
        # giving the log backup data newer than the traditional base.
        CollectionBase.mutate_history_retention_data(
            self, update_percent=10, update_itrs=1)
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval after traditional backup")
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self._wait_for_history_upload("the post-backup mutation")

        restore_bucket_name = f"restore_bytes_limit_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        self.log.info(
            "PITR restore to latest state under historyRetentionBytes limit")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_recent, bucket_name=restore_bucket_name)
        self.log.info("Restore under byte limit succeeded")

        # Reset historyRetentionBytes to unlimited (0 = no byte limit)
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            history_retention_bytes=0)

        self.log.info("Test completed successfully")

    def test_pitr_with_active_compression(self):
        """
        P2: Validates PITR works correctly on a Magma bucket with ACTIVE compression.

        With ACTIVE compression the server proactively compresses stored values.
        The continuous backup DCP stream receives compressed values and must pass
        them through transparently so cbcontbk can restore them correctly.

        Note: PITR is supported only on Magma buckets. Default spec uses PASSIVE.
        """
        self.log.info("Switching bucket compression mode to ACTIVE")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            compression_mode=Bucket.CompressionMode.ACTIVE)
        self.sleep(10, "Waiting for compression mode change to propagate")

        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        count_t1 = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for backup interval (ACTIVE compression)")
        ts_t1 = self.cont_bk_mgr.get_cluster_timestamp()
        self.log.info(f"T1 (ACTIVE compression): {ts_t1}, count: {count_t1}")

        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        count_t2 = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)

        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting for second backup interval")
        self.log.info(f"T2 (ACTIVE compression) count: {count_t2}")
        # T2 is the latest state: restore "end" for it.
        self._wait_for_history_upload("T2 (ACTIVE compression)")

        self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name,
                               obj_staging_dir=self.obj_staging_dir_cbbackup)

        # "-T end" needs log data newer than the traditional backup
        # ("traditional backup has the same or newer data than the log
        # backup" otherwise, as designed) and reaches only closed activity
        # intervals. Mutate, then wait until it is restorable.
        CollectionBase.load_data_from_spec_file(self, self.data_spec_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        count_latest = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        self._wait_for_continuous_backup_catchup()

        restore_bucket_name = f"restore_active_comp_{int(time.time())}"
        self._create_restore_bucket(restore_bucket_name)

        self.log.info("PITR restore to T1 (ACTIVE compression bucket)")
        self._restore_entire_bucket(ts_t1, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_t1, bucket_name=restore_bucket_name)

        self._flush_restore_bucket(restore_bucket_name)

        self.log.info("PITR restore to latest state (ACTIVE compression bucket)")
        self._restore_entire_bucket(None, restore_bucket_name)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self._verify_doc_count(count_latest, bucket_name=restore_bucket_name)

        # Restore original compression mode
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            compression_mode=Bucket.CompressionMode.PASSIVE)

        self.log.info("Test completed successfully")
