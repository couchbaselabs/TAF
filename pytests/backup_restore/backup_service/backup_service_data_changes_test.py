"""
Backup Service functional tests where what there is to back up changes
between two backups of the same repository: a collection is dropped and
created again, the bucket is flushed, a bucket is added.

Every test follows the same outline:
  1. Full backup.
  2. The change.
  3. A backup asked for as incremental, which must end done. The type the
     service reports for it is logged.
  4. A new full backup.
  5. A restore of the first full backup alone gives the item count from
     before the change; a restore of the new full backup alone gives the
     item count after it.

What a restore of the whole chain gives across such a change is not
asserted here.
"""

import uuid

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase
from cb_constants import CbServer


class BackupServiceDataChangesTest(BackupServiceBase):
    REPO_ID = "repo_data_changes"

    def _full_backup_name(self):
        """Take a full backup and return its name."""
        self._take_backup(self.REPO_ID, full=True)
        return self._get_backups(self.REPO_ID)[-1]["date"]

    def _run_change_outline(self, change):
        """`change` alters the data and returns nothing. Returns the names
        of the two full backups."""
        self._create_repository(self.REPO_ID)
        count_before = self._source_item_count()
        first_full = self._full_backup_name()

        change()
        count_after = self._source_item_count()
        self.log.info(f"Item count before the change: {count_before}, "
                      f"after: {count_after}")
        self.assertNotEqual(count_before, count_after,
                            "The change left the item count as it was, so "
                            "the restores could not tell the backups apart")

        self._take_backup(self.REPO_ID)
        second_full = self._full_backup_name()
        backups = self._assert_backups_match_cbbackupmgr(self.REPO_ID)
        types = [backup.get("type") for backup in backups]
        # The backup asked for as incremental right after the change may be
        # reported as a full one (it is after a flush)
        self.log.info(f"Backup types across the change: {types}")
        self.assertEqual(len(types), 3, f"Expected 3 backups: {backups}")
        self.assertEqual((types[0], types[2]), ("FULL", "FULL"))

        self._restore_and_verify(self.REPO_ID, count_before,
                                 start=first_full, end=first_full)
        self._restore_and_verify(self.REPO_ID, count_after,
                                 start=second_full, end=second_full)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()
        return first_full, second_full

    def test_backups_across_collection_drop_and_recreate(self):
        """
        Between two backups a collection with documents is dropped and
        created again under the same name with fewer, new documents.

        params:
            recreated_collection_docs: documents written to the collection
                                       after it is created again
                                       (default 200)
        """
        new_docs = self.input.param("recreated_collection_docs", 200)
        self._source_item_count()
        counts = self._collection_item_counts()
        target = None
        for scope_name, collections in sorted(counts.items()):
            for collection_name, items in sorted(collections.items()):
                if items > new_docs and not (
                        scope_name == CbServer.default_scope
                        and collection_name == CbServer.default_collection):
                    target = (scope_name, collection_name, items)
        if target is None:
            self.fail(f"No collection besides _default holds more than "
                      f"{new_docs} documents: {counts}")
        scope_name, collection_name, items = target

        def change():
            self.log.info(f"Dropping {scope_name}.{collection_name} "
                          f"({items} items) and creating it again")
            self.bucket_util.drop_collection(
                self.cluster.master, self.bucket, scope_name,
                collection_name)
            self.bucket_util.create_collection(
                self.cluster.master, self.bucket, scope_name,
                {"name": collection_name})
            self._write_docs("recreated_", new_docs, scope=scope_name,
                             collection=collection_name)

        self._run_change_outline(change)

    def test_backups_across_bucket_flush(self):
        """
        Between two backups the bucket is flushed and a few new documents
        are written. Needs flushEnabled=1 on the bucket.

        params:
            docs_after_flush: documents written after the flush
                              (default 200)
        """
        new_docs = self.input.param("docs_after_flush", 200)

        def change():
            self.log.info(f"Flushing bucket '{self.bucket.name}'")
            self.bucket_util.flush_bucket(self.cluster, self.bucket)
            self._write_docs("after_flush_", new_docs)

        self._run_change_outline(change)
        self.assertEqual(self._source_item_count(), new_docs,
                         "The bucket does not hold exactly the documents "
                         "written after the flush")

    def test_backups_after_bucket_added(self):
        """
        1. A repository over all buckets takes a full backup.
        2. A second bucket is created and given documents.
        3. An incremental backup ends done and lists the new bucket.
        4. A restore of the new bucket alone gives its item count, and a
           restore of the first bucket alone still gives its item count.

        params:
            added_bucket_docs: documents in the new bucket (default 200)
        """
        new_docs = self.input.param("added_bucket_docs", 200)
        self._create_repository(self.REPO_ID)
        count = self._source_item_count()
        self._take_backup(self.REPO_ID, full=True)

        added = f"added_{uuid.uuid4().hex[:8]}"
        self._create_restore_bucket(added,
                                    ram_quota=self.restore_bucket_size)
        try:
            self._write_docs("added_", new_docs,
                             bucket=self.bucket_util.get_bucket_obj(
                                 self.cluster.buckets, added))
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets)
            self._take_backup(self.REPO_ID)
            backups = self._assert_backups_match_cbbackupmgr(self.REPO_ID)
            self.assertEqual(len(backups), 2)
            self.assertNotIn(added, str(backups[0]),
                             "The backup taken before the bucket existed "
                             "lists it")
            self.assertIn(added, str(backups[1]),
                          f"The backup taken after bucket '{added}' was "
                          f"created does not list it: {backups[1]}")

            self._restore_and_verify(self.REPO_ID, new_docs,
                                     source_bucket=added,
                                     include_data=added)
            self._restore_and_verify(self.REPO_ID, count,
                                     include_data=self.bucket.name)
        finally:
            self._delete_restore_bucket(added)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()
