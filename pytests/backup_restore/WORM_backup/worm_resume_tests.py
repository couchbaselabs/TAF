import datetime
import re

from backup_restore.WORM_backup.worm_backup_base import WormBackupBase


class WormResumeTest(WormBackupBase):
    def _prepare_interrupted_worm_backup(self):
        self._require_cloud_helper("interrupted WORM resume validation")
        self._create_worm_repo()
        self._load_data_and_return_count()
        return self._interrupt_background_backup_after_objects(
            mid_transfer=True)

    def _log_worm_lock_dates(self, backup_name):
        """Log each backup object's lock-until date next to the final lock
        (backup start + WORM period).

        A resume extends the locks to resume time + 3 days; completing then
        fails if the final lock is earlier, since S3 never shortens a
        COMPLIANCE lock ("authenticated user does not have the permission").
        """
        helper = self.backup_cloud_provider
        match = re.match(r"(\d{4}-\d{2}-\d{2})T(\d{2})_(\d{2})_(\d{2})"
                         r"(?:\.(\d+))?([+-]\d{2})_(\d{2})$", backup_name)
        final_lock = None
        if match:
            day, hour, minute, second, fraction, tz_hour, tz_minute = \
                match.groups()
            started = datetime.datetime.fromisoformat(
                f"{day}T{hour}:{minute}:{second}.{(fraction or '0')[:6]}"
                f"{tz_hour}:{tz_minute}")
            final_lock = started + datetime.timedelta(
                days=self.worm_period_days)
        paths = [f"{backup_name}/{name}"
                 for name in (".info", ".version", ".worm")]
        try:
            paths += [path for path in helper.find_relative_paths(
                self.backup_archive_dir, self.backup_repo_name,
                contains="/data/") if path.startswith(backup_name)][:1]
        except Exception as error:
            self.log.warning(f"Could not list data objects: {error}")
        locks = {}
        for path in paths:
            try:
                until = helper.get_retention_until(
                    self.backup_archive_dir, self.backup_repo_name, path)
                locks[path] = datetime.datetime.fromtimestamp(
                    until, datetime.timezone.utc).isoformat() \
                    if until else None
            except Exception as error:
                locks[path] = f"error: {error}"
        self.log.info(
            f"WORM locks of '{backup_name}': final lock (start + "
            f"{self.worm_period_days} days) = "
            f"{final_lock.astimezone(datetime.timezone.utc).isoformat() if final_lock else 'unknown'}; "
            f"current lock-until: {locks}")

    def test_interrupted_backup_resume_window_statusflag_and_metadata(self):
        backup_name = self._prepare_interrupted_worm_backup()
        info_output = self._repo_info().lower()
        self.assertTrue(any(token in info_output for token in
                            ["resume", "resumable", "expiry", "expire", "worm"]),
                        "Incomplete backup metadata does not expose WORM/resume expiry")
        self._assert_no_statusflag_for_latest_backup()
        self._assert_incomplete_backup_is_not_restorable()

        try:
            self._run_backup(resume=True)
        except AssertionError:
            self._log_worm_lock_dates(backup_name)
            raise
        info_output = self._assert_repo_reports_worm()
        self.assertTrue(any(token in info_output for token in
                            ["valid", "until", "expiry", "expire", "worm"]),
                        "Completed backup metadata does not expose WORM period end")

    def test_resume_outside_window_requires_purge(self):
        self._prepare_interrupted_worm_backup()
        self._run_required_success_command(
            "expire_resume_window_command",
            "resume outside WORM window validation")
        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name, resume=True,
            no_progress_bar=True, obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_command_failure(
            output, error,
            expected_texts=["resume", "expired", "expire", "window", "purge",
                            "obj_versions", "incomplete", "worm"])

    def test_s3_multipart_upload_strategy_resumes(self):
        """Large docs force multipart uploads. A backup killed while they
        are in flight must resume and complete. It is killed mid-transfer:
        S3 objects only appear once the uploads are being completed, and a
        backup killed then can't be resumed ("must be purged")."""
        self._require_storage_provider("AWS", "S3 multipart WORM resume validation")
        large_doc_size = int(self.input.param("large_doc_size", 6 * 1024 * 1024))
        self._create_worm_repo()
        self._generate_additional_docs_and_return_count(
            num_docs=int(self.input.param("large_doc_count", 2)),
            doc_size=large_doc_size)

        backup_name = self._interrupt_background_backup_after_objects(
            mid_transfer=True)
        try:
            self._run_backup(resume=True)
        except AssertionError:
            self._log_worm_lock_dates(backup_name)
            raise
        self._assert_repo_reports_worm()
