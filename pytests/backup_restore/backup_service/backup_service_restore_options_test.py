"""
Backup Service functional tests for the options of a restore task: which
data is restored (include_data, exclude_data, filter_keys) and where it
goes (map_data, auto_create_buckets).

Every restore goes into a bucket other than the source, so the expected
item count is exactly what the option should let through.
"""

import uuid

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase
from cb_constants import CbServer


class BackupServiceRestoreOptionsTest(BackupServiceBase):
    REPO_ID = "repo_restore_options"

    def _pick_scope_and_collection(self, counts):
        """A scope other than _default that holds documents, and one of
        its collections that holds documents."""
        for scope_name, collections in sorted(counts.items()):
            if scope_name == CbServer.default_scope:
                continue
            for collection_name, items in sorted(collections.items()):
                if items > 0:
                    return scope_name, collection_name
        self.fail(f"The bucket spec has no scope besides _default with "
                  f"documents in it: {counts}")

    def test_restore_include_and_exclude_data(self):
        """
        1. Full backup of a bucket with several scopes and collections.
        2. Restores narrowed with include_data and exclude_data, by
           bucket, by scope and by collection. Each must restore exactly
           the documents of what was included, or of everything but what
           was excluded.
        """
        self._create_repository(self.REPO_ID)
        self._source_item_count()
        counts = self._collection_item_counts()
        scope, collection = self._pick_scope_and_collection(counts)
        total = sum(sum(collections.values())
                    for collections in counts.values())
        in_scope = sum(counts[scope].values())
        in_collection = counts[scope][collection]
        self.log.info(f"Items per collection: {counts}; using scope "
                      f"'{scope}' ({in_scope}) and collection "
                      f"'{collection}' ({in_collection})")
        self._take_backup(self.REPO_ID, full=True)

        bucket = self.bucket.name
        cases = [
            ("include the bucket",
             dict(include_data=bucket), total),
            ("include one scope",
             dict(include_data=f"{bucket}.{scope}"), in_scope),
            ("include one collection",
             dict(include_data=f"{bucket}.{scope}.{collection}"),
             in_collection),
            ("exclude one scope",
             dict(exclude_data=f"{bucket}.{scope}"), total - in_scope),
            ("exclude one collection",
             dict(exclude_data=f"{bucket}.{scope}.{collection}"),
             total - in_collection),
        ]
        for reason, options, expected in cases:
            self.log.info(f"Restore with {options} ({reason}), expecting "
                          f"{expected} items")
            self._restore_and_verify(self.REPO_ID, expected, **options)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()

    def test_restore_with_key_filter(self):
        """
        1. Documents with a key prefix of their own are written next to
           the spec load, then a full backup is taken.
        2. A restore with filter_keys set to that prefix restores only
           those documents.

        params:
            filter_doc_count: documents written with the prefix
                              (default 200)
        """
        doc_count = self.input.param("filter_doc_count", 200)
        prefix = f"bsvc_filter_{uuid.uuid4().hex[:6]}_"
        self._create_repository(self.REPO_ID)
        self._write_docs(prefix, doc_count)
        total = self._source_item_count()
        self.assertTrue(total > doc_count,
                        f"The bucket holds {total} items, so a filter on "
                        f"{doc_count} of them would prove nothing")
        self._take_backup(self.REPO_ID, full=True)

        self._restore_and_verify(self.REPO_ID, doc_count,
                                 filter_keys=f"^{prefix}")
        self._restore_and_verify(self.REPO_ID, total)
        self._assert_no_backup_service_panic()

    def test_restore_with_auto_create_buckets(self):
        """
        1. A restore mapped to a bucket that does not exist, without
           auto_create_buckets, must not end done.
        2. The same restore with auto_create_buckets creates the bucket
           and restores every document into it.
        """
        self._create_repository(self.REPO_ID)
        count = self._source_item_count()
        self._take_backup(self.REPO_ID, full=True)
        target_bucket = f"auto_{uuid.uuid4().hex[:8]}"
        mapping = f"{self.bucket.name}={target_bucket}"

        task_name, response = self._trigger_restore(
            self.REPO_ID, map_data=mapping)
        if task_name is None:
            self.log.info(f"Restore into a missing bucket was refused: "
                          f"{response}")
        else:
            run = self._wait_for_task(self.REPO_ID, task_name)
            if run.get("status") == self.TASK_DONE:
                self._delete_bucket_by_name(target_bucket)
                self.fail(f"A restore mapped to bucket '{target_bucket}', "
                          f"which does not exist, ended done without "
                          f"auto_create_buckets: {run}")
            self.log.info(f"Restore into a missing bucket ended "
                          f"'{run.get('status')}': {run.get('error')}")

        try:
            task_name, response = self._trigger_restore(
                self.REPO_ID, map_data=mapping, auto_create_buckets=True)
            if task_name is None:
                self.fail(f"The service did not accept a restore with "
                          f"auto_create_buckets: {response}")
            run = self._wait_for_task(self.REPO_ID, task_name)
            self._assert_task_done(run, self.REPO_ID)
            self._verify_doc_count(count, target_bucket)
        finally:
            self._delete_bucket_by_name(target_bucket)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()
