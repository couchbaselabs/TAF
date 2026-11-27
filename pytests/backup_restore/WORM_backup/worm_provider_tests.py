import posixpath
import uuid

from backup_restore.WORM_backup.worm_backup_base import WormBackupBase


class WormProviderTest(WormBackupBase):
    def _create_backup_and_select_object(self):
        helper = self._require_cloud_helper("provider WORM validation")
        self._create_worm_repo()
        self._load_data_and_return_count()
        self._run_backup()
        target_path = helper.find_first_data_object(
            self.backup_archive_dir, self.backup_repo_name)
        if target_path is None:
            target_path = self._find_required_metadata_path([".worm", ".status_flag"])
        return helper, target_path

    def _assert_object_has_retention(self, provider):
        helper = self._require_storage_provider(provider, "%s WORM retention validation" % provider)
        self._create_worm_repo()
        self._load_data_and_return_count()
        self._run_backup()
        target_path = helper.find_first_data_object(
            self.backup_archive_dir, self.backup_repo_name)
        if target_path is None:
            target_path = self._find_required_metadata_path([".worm", ".status_flag"])
        retain_until = helper.get_retention_until(
            self.backup_archive_dir, self.backup_repo_name, target_path)
        self.assertTrue(retain_until, "No retention timestamp reported for %s" % target_path)

    def test_azure_version_immutability_is_applied(self):
        self._assert_object_has_retention("Azure")

    def test_gcp_retention_lock_is_applied(self):
        self._assert_object_has_retention("GCP")

    def _gcp_composite_parts(self, helper):
        # GCS data files are assembled from parts named
        # "<key>-mpu-<upload id>-<part id>"
        return helper.find_relative_paths(
            self.backup_archive_dir, self.backup_repo_name, contains="-mpu-")

    def test_gcp_orphaned_composite_parts_are_cleaned_or_ignored(self):
        helper = self._require_storage_provider(
            "GCP", "GCP orphaned composite parts validation")
        self._create_worm_repo()
        expected_count = self._load_data_and_return_count()
        self._interrupt_background_backup_after_objects()
        parts_before = self._gcp_composite_parts(helper)
        self.log.info(f"GCP composite part objects before resume: "
                      f"{len(parts_before)}, e.g. {parts_before[:5]}")

        # 8.5.0-1442 refused this resume ("can't be resumed and must be
        # purged"); log the parts before asserting
        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name, resume=True,
            no_progress_bar=True, obj_staging_dir=self.obj_staging_dir_cbbackup)
        parts_after = self._gcp_composite_parts(helper)
        self.log.info(f"GCP composite part objects after resume: "
                      f"{len(parts_after)}, e.g. {parts_after[:5]}")
        self._assert_command_success(output, error)
        self._assert_repo_reports_worm()

        restore_bucket_name = self._create_restore_bucket("gcp_parts")
        self._run_restore(map_data="%s=%s" % (self.bucket.name, restore_bucket_name))
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self._verify_doc_count(expected_count, bucket_name=restore_bucket_name)

    def test_single_version_storage_and_versioning_disable_contract(self):
        self._require_storage_provider(
            ["AWS", "Azure", "GCP"], "single-version storage validation")
        helper, target_path = self._create_backup_and_select_object()
        versions = helper.list_object_versions(
            self.backup_archive_dir, self.backup_repo_name, target_path)
        live_versions = [version for version in versions
                         if not version.get("delete_marker")]
        self.assertEqual(
            1, len(live_versions),
            "Expected exactly one live object version for %s, found %s"
            % (target_path, live_versions))

        if self.input.param("disable_versioning_command", None) in [None, ""]:
            return
        output, error = self._run_required_remote_command(
            "disable_versioning_command",
            "disabling versioning after WORM validation")
        command_text = self._command_text(output, error)
        if error:
            self.assertTrue(any(token in command_text.lower() for token in
                                ["worm", "lock", "retention", "versioning", "denied"]),
                            "Unexpected versioning disable failure: %s" % command_text)
            return
        backup_name = self._latest_backup_name()
        output, error = self.backup_mgr.remove(
            self.backup_archive_dir, self.backup_repo_name, backup_range=backup_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_command_failure(
            output, error,
            expected_texts=["worm", "lock", "retention", "compliance"])

    def test_retention_delete_locked_versions_fails_safely(self):
        helper, target_path = self._create_backup_and_select_object()
        backup_name = self._latest_backup_name()
        output, error = self.backup_mgr.remove(
            self.backup_archive_dir, self.backup_repo_name, backup_range=backup_name,
            obj_versions=True, obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_command_failure(
            output, error,
            expected_texts=["worm", "lock", "retention", "compliance",
                            "version", "object"])
        versions = helper.list_object_versions(
            self.backup_archive_dir, self.backup_repo_name, target_path)
        live_versions = [version for version in versions
                         if not version.get("delete_marker")]
        self.assertTrue(
            live_versions,
            "Locked object versions were removed despite active WORM retention")

    # 8.5.0-1510 errors for a WORM repo on a bucket/container without object
    # locking or versioning; the quoted bucket/container name follows
    NO_OBJECT_LOCK_ERROR = \
        "object locking is not enabled for csp bucket/container"
    NO_VERSIONING_ERROR = \
        "object versioning is not enabled for object store bucket/container"

    def test_s3_object_lock_disabled_backup_fails(self):
        """WORM repo creation fails on S3 buckets without Object Lock and
        writes nothing.

        1. The test's own archive in test-backup-taf (versioning never
           enabled): versioning error.
        2. s3_object_lock_disabled_archive_dir (versioning on, Object Lock
           off; may be in another region): object locking error.
        """
        helper = self._require_storage_provider(
            "AWS", "S3 object lock disabled validation")
        self._assert_s3_worm_config_rejected(
            helper,
            posixpath.join(self.backup_location.path, "worm_unversioned"),
            versioning=False, expected_error=self.NO_VERSIONING_ERROR)
        archive_dir = self._require_param(
            "s3_object_lock_disabled_archive_dir",
            "S3 object lock disabled validation")
        self._assert_s3_worm_config_rejected(
            helper, posixpath.join(archive_dir, f"test-{uuid.uuid4()}"),
            versioning=True, expected_error=self.NO_OBJECT_LOCK_ERROR)

    def _assert_s3_worm_config_rejected(self, helper, archive_dir, versioning,
                                        expected_error):
        bucket = helper._parse_location(archive_dir)["bucket"]
        state = helper.bucket_worm_state(bucket)
        self.log.info(f"S3 bucket {bucket}: {state}; archive {archive_dir}")
        if state["object_lock"] or \
                (state["versioning"] == "Enabled") != versioning:
            self.fail(f"Precondition: bucket {bucket} needs Object Lock off and "
                      f"versioning {'on' if versioning else 'off'}, got {state}")
        # A bucket outside cbbackupmgr's --obj-region answers 301
        # PermanentRedirect
        with helper.cbbackupmgr_region(state["region"]):
            self._assert_worm_config_rejected(
                lambda prefix: helper.list_bucket_keys(bucket, prefix),
                bucket, archive_dir, expected_error)

    def test_azure_missing_immutability_policy_fails_validation(self):
        """WORM repo creation fails on an Azure container without
        version-level immutability and writes nothing.

        Container: azure_missing_immutability_archive_dir if set, else a
        temporary one (immutability off by default), deleted afterwards.
        """
        helper = self._require_storage_provider(
            "Azure", "Azure missing immutability validation")
        archive_dir = self.input.param(
            "azure_missing_immutability_archive_dir", None)
        created_container = None
        if archive_dir:
            container = helper._parse_location(archive_dir)["bucket"]
        else:
            container = created_container = \
                f"cbqe-worm-noimm-{uuid.uuid4().hex[:10]}"
            helper.create_container(container)
            archive_dir = f"az://{container}/backups/noimm"
        try:
            self._assert_azure_worm_config_rejected(
                helper, container, archive_dir)
        finally:
            if created_container:
                helper.delete_container(created_container)

    def _assert_azure_worm_config_rejected(self, helper, container,
                                           archive_dir):
        has_immutability = helper.container_has_version_immutability(container)
        self.log.info(f"Azure container {container}: version-level "
                      f"immutability {'on' if has_immutability else 'off'}; "
                      f"archive {archive_dir}")
        if has_immutability:
            self.fail(f"Precondition: container {container} has version-level "
                      f"immutability on, so a WORM repo is allowed there")
        self._assert_worm_config_rejected(
            lambda prefix: helper.list_container_blobs(container, prefix),
            container, archive_dir, self.NO_OBJECT_LOCK_ERROR)

    def _assert_worm_config_rejected(self, list_keys, bucket, archive_dir,
                                     expected_error):
        """Run `config --worm` on `archive_dir`; it must fail with
        `expected_error` naming `bucket` and add no object under the archive.

        list_keys(prefix) returns the bucket's object keys under prefix.
        """
        prefix = self.backup_cloud_provider._parse_location(
            archive_dir)["prefix"]
        prefix = f"{prefix}/" if prefix else ""
        keys_before = list_keys(prefix)

        # Own staging dir: the shared one may belong to another archive
        staging_dir = posixpath.join(self.obj_staging_dir_cbbackup,
                                     f"noworm_{uuid.uuid4().hex[:8]}")
        self._register_staging_dir_for_cleanup(staging_dir)
        output, error = self.backup_mgr.create_repo(
            archive_dir, self.backup_repo_name, worm_period=self.worm_period_days,
            obj_staging_dir=staging_dir, encrypted=self.ear_bk)
        command_text = self._assert_command_failure(
            output, error, expected_texts=[expected_error])
        self.assertIn(f'"{bucket}"', command_text,
                      f"cbbackupmgr's error does not name {bucket}: "
                      f"{command_text}")

        keys_after = list_keys(prefix)
        self.log.info(f"Objects under {archive_dir} after the rejected "
                      f"config: {keys_after}")
        new_keys = sorted(set(keys_after) - set(keys_before))
        self.assertFalse(new_keys, f"Rejected WORM config still wrote to "
                                   f"{archive_dir}: {new_keys}")

    def test_non_worm_restore_and_obj_versions_cleanup_behaviour(self):
        helper = self._require_storage_provider(
            ["AWS", "Azure", "GCP"], "obj-versions cleanup validation")
        self._create_repo()
        expected_count = self._load_data_and_return_count()
        self._run_backup()

        restore_bucket_name = self._create_restore_bucket("non_worm_restore")
        self._run_restore(map_data="%s=%s" % (self.bucket.name, restore_bucket_name))
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self._verify_doc_count(expected_count, bucket_name=restore_bucket_name)

        target_path = helper.find_first_data_object(
            self.backup_archive_dir, self.backup_repo_name)
        self.assertTrue(target_path, "No backup object found for version cleanup")
        succeeded, detail = helper.upload_text(
            self.backup_archive_dir, self.backup_repo_name, target_path,
            "older-version")
        self.assertTrue(succeeded, "Failed to create older object version: %s" % detail)
        versions_before = helper.list_object_versions(
            self.backup_archive_dir, self.backup_repo_name, target_path)
        self.assertGreaterEqual(len(versions_before), 2,
                                "Expected multiple object versions before cleanup")
        output, error = self.backup_mgr.remove(
            self.backup_archive_dir, self.backup_repo_name, backup_range="1",
            obj_versions=True, obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_command_success(output, error)
        versions_after = helper.list_object_versions(
            self.backup_archive_dir, self.backup_repo_name, target_path)
        self.assertFalse(versions_after,
                         "Expected --obj-versions remove to clean all object versions")

    def _log_live_version_counts(self, helper, label):
        """Log live (non-delete-marker) version counts of each repo log
        object and of backup-meta.json, whose old versions cbbackupmgr
        prunes."""
        counts = {}
        for path in helper.find_relative_paths(self.backup_archive_dir,
                                               self.backup_repo_name):
            if not path.startswith("logs/") and \
                    not path.endswith("backup-meta.json"):
                continue
            versions = helper.list_object_versions(
                self.backup_archive_dir, self.backup_repo_name, path)
            counts[path] = len([version for version in versions
                                if not version.get("delete_marker")])
        self.log.info(f"Live object versions {label}: {counts}")

    def test_worm_log_versioning_cleanup_limits_non_locked_log_versions(self):
        """Repo logs are not WORM-locked, so a lifecycle rule can expire their
        old versions, and the repo still works after that cleanup.

        cbbackupmgr writes a new version of logs/backup-N.log on every backup
        and restore and never prunes the old ones. MB-75487: as designed;
        customers add a lifecycle rule to expire noncurrent versions. The
        test deletes them itself, as a NoncurrentVersionExpiration rule
        would, then checks info, another backup and a restore.
        """
        helper = self._require_storage_provider(
            ["AWS", "Azure", "GCP"], "WORM log versioning cleanup validation")
        self._create_worm_repo()
        self._load_data_and_return_count()
        self._run_backup()
        self._log_live_version_counts(helper, "after backup 1")
        expected_count = self._generate_additional_docs_and_return_count()
        self._run_backup()
        self._log_live_version_counts(helper, "after backup 2")
        self._run_backup()
        self._log_live_version_counts(helper, "after backup 3")

        log_paths = [path for path in helper.find_relative_paths(
                        self.backup_archive_dir, self.backup_repo_name)
                     if path.startswith("logs/")]
        if not log_paths:
            self.fail("No repo log objects found for version cleanup validation")
        for log_path in log_paths:
            deleted, errors = helper.delete_noncurrent_versions(
                self.backup_archive_dir, self.backup_repo_name, log_path)
            self.assertFalse(
                errors, f"Old versions of {log_path} could not be deleted, so "
                        f"a lifecycle rule could not expire them either: "
                        f"{errors}")
            live_versions = [
                version for version in helper.list_object_versions(
                    self.backup_archive_dir, self.backup_repo_name, log_path)
                if not version.get("delete_marker")]
            self.assertEqual(
                1, len(live_versions),
                f"Expected one live version of {log_path} after deleting "
                f"{deleted} old ones, found {live_versions}")
        self._log_live_version_counts(helper, "after deleting old log versions")

        self._assert_repo_reports_worm()
        self._run_backup()
        restore_bucket_name = self._create_restore_bucket("log_cleanup")
        self._run_restore(map_data="%s=%s" % (self.bucket.name, restore_bucket_name))
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self._verify_doc_count(expected_count, bucket_name=restore_bucket_name)
