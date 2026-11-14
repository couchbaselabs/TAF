import uuid

from backup_restore.continuous_backup.encrypted_file_validator import (
    aggregate_status, scan_remote_directory)
from couchbase_utils.backup_utils.backup_utils import ContinuousBackupUtil
from pytests.bucket_collections.collections_base import CollectionBase
from shell_util.remote_connection import RemoteMachineShellConnection
from StatsLib.StatsOperations import StatsHelper

"""
NFS setup requirements:
- Server: /data directory exported with appropriate permissions
- Client: Mount NFS export at /mnt/nfs_data
- Validation: Ensure server export and client mount are working
- Cleanup: Unique subdirectory created under mount point and removed after test
Scipts to setup NFS Server : https://github.com/couchbaselabs/test_infra_runner/tree/master/scripts/pitr_scripts
"""


class ContinuousBackupBase(CollectionBase):
    # cont_backup runs retention hourly and consolidates metadata 30 min
    # after each run (continuousBackupRetentionPeriod only sets the age at
    # which data is deleted); the longest a wait for either may take
    RETENTION_RUN_PERIOD_SECS = 60 * 60
    CONT_BACKUP_LOG = "/opt/couchbase/var/lib/couchbase/logs/cont_backup.log"
    # cbcontbk can print WARN lines on stderr next to a complete answer. A
    # test class that sets this to True has `cbcontbk info` and
    # `cbcontbk restore` judged by their result, not by those lines.
    ignore_cbcontbk_warnings = False

    def setUp(self):
        super(ContinuousBackupBase, self).setUp()

        # The interpreter-shutdown guard that used to be armed here now lives
        # in HelperLib.arm_shutdown_guard() (armed by testrunner for every
        # suite), so the same protection covers columnar and other runs too.
        self.bucket = self.cluster.buckets[0]
        self.bucket_name = self.bucket.name
        self.shell = RemoteMachineShellConnection(self.cluster.master)

        # cbcontbk restore's -d staging dir, created once here rather than
        # per restore() call: a fixed literal path shared across every test
        # let stale state from an earlier restore poison a later one (CI:
        # "a required backup has been removed, please retry with '--purge'"
        # against backups that were actually still healthy on disk), but a
        # fresh uuid per restore call made a failed restore's staging state
        # undiscoverable afterwards -- nothing logs where it went, so
        # investigating it means rerunning the job. One directory per test,
        # logged here, gives every restore in this test a stable, known
        # path that a human can point `cbcontbk collect-logs -d` at after
        # a failure without rerunning anything.
        self.restore_temp_dir = f"/data/tmp/restore_{uuid.uuid4().hex}"
        self.log.info(f"cbcontbk restore staging dir for this test: "
                      f"{self.restore_temp_dir}")

        # Verify the on-disk encryption state of both backup locations matches
        # what ear_bk / ear_contbk declared. CollectionBase.collection_setup()
        # has normally taken the initial cbbackupmgr backup and waited one
        # continuous-backup interval by this point, so both locations have
        # content to scan. With initial_load=False it takes neither -- the
        # test owns its own load and backup -- so the archive surface has no
        # repo yet and self-skips; see _check_location_encryption(). With
        # continuous_backup_enabled=False the empty continuous-backup
        # location is skipped too.
        self._verify_backup_file_encryption_state()

    def tearDown(self):

        # Delete the shell connection if exists
        try:
            self.shell.disconnect()
        except Exception as e:
            self.log.error("Exception during removing shell: %s" % str(e))

        super(ContinuousBackupBase, self).tearDown()

    def _wait_for_continuous_backup_catchup(self, since_timestamp=None,
                                            timeout=None, poll_interval=15,
                                            bucket_names=None, location=None,
                                            interval=None):
        """
        Wait until data written at `since_timestamp` (epoch seconds or a
        cbcontbk/cluster timestamp) is restorable for `bucket_names` (default
        self.bucket). None means the cluster's current time: use it after a
        load, not a time taken before it. `location` and `interval`
        (minutes, the largest if buckets differ) default to this test's
        settings.

        8.5.0-1525+ restores only closed activity intervals, so call this
        before disabling continuous backup, flushing, or restoring. See
        ContinuousBackupUtil.wait_for_activity_end.
        """
        ContinuousBackupUtil.wait_for_activity_end(
            self.cont_bk_mgr, location or self.continuous_backup_location,
            bucket_names or [self.bucket.name],
            interval or self.continuous_backup_interval,
            since=since_timestamp, timeout=timeout,
            poll_interval=poll_interval, log=self.log,
            ignore_warnings=self.ignore_cbcontbk_warnings)

    @staticmethod
    def _restore_failed(output, error):
        """True if a cbcontbk restore's (output, error) shows a failure:
        stderr, no stdout, or a stdout line starting with "error"."""
        error_lines = [line for line in (output or [])
                       if line.strip().lower().startswith("error")]
        return bool(error or not output or error_lines)

    def _assert_restore_succeeded(self, output, error, timestamp):
        """CbContBk.restore only logs failures and returns (output, error),
        so unchecked calls let a failed/partial restore surface much later
        as a doc-count mismatch. Fail here with the cbcontbk output instead."""
        if self.ignore_cbcontbk_warnings:
            warnings, error = self.cont_bk_mgr.split_warnings(error)
            if warnings:
                self.log.warning(
                    f"cbcontbk restore to timestamp {timestamp} printed "
                    f"{len(warnings)} warning line(s), first: {warnings[0]}")
        if self._restore_failed(output, error):
            self.fail(f"cbcontbk restore to timestamp {timestamp} failed. "
                      f"stdout: {output}, stderr: {error}")

    def _get_contbk_metrics(self):
        """Fetch contbk_* metric lines from each KV node via StatsHelper.get_all_metrics()."""
        contbk_lines = []
        for server in self.cluster.kv_nodes:
            lines = StatsHelper(server).get_all_metrics()
            for line in lines:
                if line.startswith("contbk_"):
                    contbk_lines.append(line.strip())
        return contbk_lines

    @staticmethod
    def _sum_metric_value(lines, metric_name, labels=None):
        """Sum a Prometheus counter across every KV node's metric lines.

        Each KV node reports its own copy of the counter, so a per-node
        total is needed. Returns (total, matched_lines).
        """
        total = 0.0
        matched = []
        for line in lines:
            if not line.startswith(metric_name):
                continue
            # Guard against prefix collisions (contbk_retention_runs vs
            # contbk_retention_run_time_count): whatever follows the name
            # must open the label block or be the value separator.
            suffix = line[len(metric_name):]
            if suffix and suffix[0] not in "{ ":
                continue
            if labels and not all(f'{k}="{v}"' in line
                                  for k, v in labels.items()):
                continue
            parts = line.rsplit(" ", 1)
            if len(parts) != 2:
                continue
            try:
                total += float(parts[1])
            except ValueError:
                continue
            matched.append(line)
        return total, matched

    def _restore_entire_bucket(self, timestamp, target_bucket_name,
                               include_data=None, map_data=None,
                               assert_success=True, location=None,
                               skip_activity_validation=False):
        """Restore the whole bucket at `timestamp` into `target_bucket_name`.

        Always returns the raw (output, error) from cbcontbk. By default
        asserts the restore succeeded; pass assert_success=False to inspect an
        expected failure at the call site instead (e.g. retention deleted data).
        `location` defaults to self.continuous_backup_location.
        skip_activity_validation passes --skip-activity-validation."""
        self.log.info(f"Restoring entire bucket to {target_bucket_name} at timestamp {timestamp}")
        if map_data is None:
            map_data = f"{self.bucket.name}={target_bucket_name}"
        output, error = self.cont_bk_mgr.restore(
            self.backup_archive_dir, self.backup_repo_name,
            location=location or self.continuous_backup_location,
            temp_dir=self.restore_temp_dir,
            timestamp=timestamp,
            include_data=include_data,
            map_data=map_data,
            obj_staging_dir=self.obj_staging_dir_cont_bkp,
            skip_activity_validation=skip_activity_validation
        )
        if assert_success:
            self._assert_restore_succeeded(output, error, timestamp)
            self.log.info("Entire bucket restore completed")
        return output, error

    def _flush_restore_bucket(self, restore_bucket_name):
        """Flush the restore bucket back to an empty state and verify it.

        Flush matches how users reset a restore target (they don't delete
        and recreate buckets between restores), and cbcontbk restore needs
        an empty bucket to produce the full expected count."""
        restore_bucket_obj = self.bucket_util.get_bucket_obj(
            self.cluster.buckets, restore_bucket_name)
        if restore_bucket_obj is None:
            self.fail(f"Restore bucket '{restore_bucket_name}' not found for flush")
        if not self.bucket_util.flush_bucket(self.cluster, restore_bucket_obj):
            self.fail(f"Flush of restore bucket '{restore_bucket_name}' failed")
        self._verify_doc_count(0, bucket_name=restore_bucket_name)

    def _verify_backup_file_encryption_state(self):
        """
        Check that the files on disk under `backup_archive_dir` and `continuous_backup_location` match
        what `ear_bk` and `ear_contbk` declared. Fails the test on mismatch.
        Catches wiring regressions where an ear_* flag silently fails to take effect (doc-count/content
        assertions in tests would otherwise pass regardless).

        Each surface is scanned independently and only when it's a local / NFS path.
        The file-format validator's remote scan uses shell commands (`find`, `head -c`) that don't reach into
        object-store URLs (s3://, gs://, az://).
        A surface backed by cloud storage is skipped with a per-surface warning while the other surface is still checked.
        So is a surface whose backup content doesn't exist yet -- see `content_subpath` below and in
        _check_location_encryption() -- and the continuous-backup surface when
        continuous_backup_enabled=False.
        """
        if not (self.ear_bk or self.ear_contbk):
            return

        # Absolute POSIX paths (NFS / single-node local) start with `/`.
        # Anything else (`s3://`, `gs://`, `az://`) can't be shell-scanned.
        def _is_scannable(location):
            return bool(location) and location.startswith("/")

        # (location, expected_encrypted, flag_name, content_subpath), where
        # content_subpath narrows the scan to the sub-path that actually holds
        # backup data. The cbbackupmgr archive root also carries the tool's own
        # plaintext bookkeeping, which survives the between-test cleanup in
        # OnPremBaseTest.setUp (`rm -rf <archive>/*` leaves hidden entries
        # behind), so scanning the root cannot tell "nothing backed up here
        # yet" from "encryption did not take effect" -- both read as
        # `unencrypted`. The repo directory can tell them apart: cbbackupmgr
        # config creates it, so its absence means no backup has been taken.
        # The continuous-backup location has no such wrapper; its root is its
        # content, so it stays at None.
        surfaces = [
            (self.backup_archive_dir, self.ear_bk, "ear_bk",
             self.backup_repo_name),
        ]
        # continuous_backup_enabled=False: nothing is written here until the
        # test enables it, and an empty root reads as `unencrypted`. Such
        # tests check their locations once they hold backups.
        if self.continuous_backup_enabled:
            surfaces.append((self.continuous_backup_location,
                             self.ear_contbk, "ear_contbk", None))
        else:
            self.log.warning(
                f"_verify_backup_file_encryption_state: continuous backup is "
                f"off, so {self.continuous_backup_location} holds no backups "
                f"yet; skipping the ear_contbk={self.ear_contbk} check")
        scannable = [surface for surface in surfaces
                     if _is_scannable(surface[0])]
        for loc, expected, name, _ in surfaces:
            if not _is_scannable(loc):
                self.log.warning(
                    f"_verify_backup_file_encryption_state: {name} surface "
                    f"backed by non-local location {loc!r}; skipping "
                    f"on-disk encryption check for it. (expected_encrypted="
                    f"{expected})")

        if not scannable:
            return

        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            for location, expected_encrypted, flag_name, content_subpath \
                    in scannable:
                self._check_location_encryption(
                    shell, location,
                    expected_encrypted=expected_encrypted,
                    flag_name=flag_name,
                    content_subpath=content_subpath)
        finally:
            shell.disconnect()

    def _check_location_encryption(self, shell, location, expected_encrypted,
                                   flag_name, content_subpath=None):
        """
        Scan `location` -- or `location/content_subpath`, when given -- on the
        given shell and assert its aggregate encryption state matches
        `expected_encrypted`. When expected_encrypted is True, we require at
        least one file to carry the Couchbase Encrypted magic (partial or full
        — metadata files in a valid encrypted archive stay plaintext, so
        "full" is not always achievable). When False, we require zero
        encrypted files.

        A `content_subpath` that doesn't exist means no backup has been taken
        on this surface yet, so there is nothing to assert about and the check
        is skipped with a warning. That is a real state rather than a failure:
        the tests configured with initial_load=False create their repo in the
        test body instead of in CollectionBase.collection_setup(), so they
        reach setUp with an archive holding nothing but cbbackupmgr's own
        plaintext bookkeeping. Scanning the archive root there reported
        `unencrypted` and failed the test with "the encryption flag did not
        take effect", which was never true -- the flag simply hadn't been
        applied yet. An absent repo is unambiguous in a way an empty scan is
        not, and it stays strict about the case that matters: a broken
        --encrypted produces a plaintext repo, not a missing one.
        """
        scan_root = f"{location}/{content_subpath}" if content_subpath \
            else location
        # Probed via stdout rather than an exit code: execute_command only
        # plumbs one through on the non-pty branch, and stderr is merged into
        # stdout on the pty (use_sudo) branch, so an echo is what reads the
        # same either way.
        probe, _ = shell.execute_command(
            f"test -d {scan_root} && echo PRESENT || echo ABSENT")
        if not any("PRESENT" in line for line in probe):
            self.log.warning(
                f"_check_location_encryption: {scan_root} does not exist, so "
                f"no backup has been taken on this surface yet; skipping the "
                f"{flag_name}={expected_encrypted} check")
            return
        scan = scan_remote_directory(shell, scan_root)
        status = aggregate_status(scan)
        self.log.info(
            f"_check_location_encryption: {flag_name}={expected_encrypted}, "
            f"location={scan_root}, aggregate_status={status}, "
            f"files_scanned={len(scan)}")
        if expected_encrypted and status == "unencrypted":
            self.fail(
                f"{flag_name}=True but no files under {scan_root} carry the "
                f"Couchbase Encrypted magic. The encryption flag did not "
                f"take effect on this surface.")
        if not expected_encrypted and status != "unencrypted":
            self.fail(
                f"{flag_name}=False but files under {scan_root} carry the "
                f"Couchbase Encrypted magic (state: {status}). The "
                f"unencrypted-side surface was accidentally encrypted.")

    def load_data_cbc_pillowfight(self, bucket=None, server=None,
                                  total_data_mb=1, doc_size=1024,
                                  key_prefix="contbk_docs", threads=1,
                                  ops_rate=None, persist_wait=30):
        """
        Seed a bucket with real documents using cbc-pillowfight so
        backup/restore tests have data to validate against.

        Defaults load ~1 MB of data as 1 KB documents (i.e. 1024 docs).
        Modelled on storage.storage_base.StorageBase.load_data_cbc_pillowfight
        so any ContinuousBackupBase subclass (WORM, PITR, etc.) can reuse it.

        :param bucket: bucket object to load into (default: self.bucket)
        :param server: node to run cbc-pillowfight from (default: cluster master)
        :param total_data_mb: total data volume to load, in MB (default 1)
        :param doc_size: size of each document in bytes (default 1024 = 1 KB)
        :param key_prefix: key prefix for the generated documents
        :param threads: number of pillowfight worker threads
        :param ops_rate: optional --rate-limit value
        :param persist_wait: seconds to wait for docs to persist before counting
        :returns: number of items in the bucket after loading
        """
        server = server or self.cluster.master
        bucket = bucket or self.bucket
        items = max(1, (total_data_mb * 1024 * 1024) // doc_size)
        self.log.info("Loading %d docs of %d bytes (~%d MB) into bucket '%s' "
                      "with cbc-pillowfight (key_prefix=%s)"
                      % (items, doc_size, total_data_mb, bucket.name,
                         key_prefix))
        shell = RemoteMachineShellConnection(server)
        try:
            cmd = ("/opt/couchbase/bin/cbc-pillowfight "
                   "-U couchbase://{ip}/{bkt} -u {user} -P {pwd} "
                   "-I {items} -t {threads} -m {size} -M {size} "
                   "--populate-only --random-body --key-prefix={prefix} "
                   "-Dtimeout=10").format(
                       ip=server.ip, bkt=bucket.name,
                       user=self.cluster.master.rest_username,
                       pwd=self.cluster.master.rest_password,
                       items=items, threads=threads, size=doc_size,
                       prefix=key_prefix)
            if ops_rate is not None:
                cmd += " --rate-limit {}".format(ops_rate)
            self.log.info("Executing pillowfight command: %s" % cmd)
            output, error = shell.execute_command(cmd, timeout=600)
            self.log.debug("pillowfight output=%s error=%s" % (output, error))
        finally:
            shell.disconnect()

        self.sleep(persist_wait, "Wait for pillowfight docs to persist")
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        loaded = self.bucket_util.get_buckets_item_count(
            self.cluster, bucket.name)
        self.log.info("Bucket '%s' now reports %d items after pillowfight load"
                      % (bucket.name, loaded))

        return loaded
