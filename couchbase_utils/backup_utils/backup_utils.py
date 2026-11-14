import os
import re
import time
import traceback
from datetime import datetime, timedelta, timezone
from typing import NamedTuple

from BucketLib.bucket import Bucket
from TestInput import TestInputSingleton
from common_lib import sleep
from cb_server_rest_util.backup.backup_api import BackupRestApi
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from global_vars import logger
from couchbase_utils.cb_tools.cbbackupmgr import CbBackupMgr
from couchbase_utils.cb_tools.cbcontbk import CbContBk
from couchbase_utils.cloud_provider_utils.aws_provider import AWSProvider
from couchbase_utils.cloud_provider_utils.azure_provider import AzureProvider
from couchbase_utils.cloud_provider_utils.gcp_provider import GCPProvider
from couchbase_utils.cloud_provider_utils.localstack_provider import \
    LocalstackProvider
from couchbase_utils.security_utils.credential_store_utils import \
    CredentialStoreUtils
from shell_util.remote_connection import RemoteMachineShellConnection

# cbbackup_test / cont_bkp_test values backed by an object store.
CLOUD_PROVIDER_CLASSES = {
    "AWS": AWSProvider,
    "Azure": AzureProvider,
    "GCP": GCPProvider,
    "localstack": LocalstackProvider,
}

# cbbackup_test / cont_bkp_test values backed by a filesystem the cluster
# nodes can see, and which is therefore created/removed over a shell.
LOCAL_BACKUP_MODES = ("single_node", "NFS")

MIB = 1024 * 1024
# KV's default mem_high_wat: above it the item pager evicts
MEM_HIGH_WATERMARK = 0.85


class BackupLocation(object):
    """
    One resolved backup destination -- either a cbbackupmgr archive or a
    continuous-backup location -- together with everything the CLI tools and
    teardown need in order to reach it.

    Built by build() from the raw test parameter (`cbbackup_test` /
    `cont_bkp_test`), which selects the backing store:

      None          - not exercised; `path` stays at the caller's default
      "single_node" - local directory on the cluster node
      "NFS"         - directory under the NFS mount shared by all nodes
      "AWS" / "Azure" / "GCP" / "localstack"
                    - object-store URI, with a CloudProviderInterface and,
                      once registered, a Credential Store id

    A `None` mode is a first-class state rather than an error: the test is
    simply not exercising this half of the backup story, so provision() and
    cleanup() are no-ops while `path` keeps reporting whatever default the
    test was configured with.
    """

    # Local deletes can span a lot of backup data and go through the NFS
    # client rather than the server, so they get considerably longer than a
    # plain shell command.
    CLEANUP_TIMEOUT = 300

    def __init__(self, mode, path, label, cloud_provider=None,
                 obj_staging_dir=None, log=None):
        self.mode = mode
        self.path = path
        self.label = label
        self.cloud_provider = cloud_provider
        self.obj_staging_dir = obj_staging_dir
        self.credential_store_id = None
        self.log = log if log else logger.get("test")

    @classmethod
    def build(cls, mode, label, local_path=None, url_templates=None,
              template_args=None, obj_staging_dir=None, log=None):
        """
        Resolve a `cbbackup_test`/`cont_bkp_test` value into a BackupLocation.

        :param mode: raw test parameter value; None means "not exercised"
        :param label: human-readable name used in log messages, e.g.
                      "backup archive" / "continuous backup location"
        :param local_path: path to use for the non-object-store modes
        :param url_templates: {mode: uri_template} for the object-store modes.
                              A mode missing from the mapping is rejected --
                              that is how a suite opts out of a provider it
                              cannot support (e.g. localstack for volume
                              tests, whose buckets are not local).
        :param template_args: values interpolated into the chosen template,
                              e.g. {"uid": "test-<uuid>"} for suites that
                              need a destination per test
        :param obj_staging_dir: --obj-staging-dir for the object-store modes
        """
        if mode is not None and mode not in LOCAL_BACKUP_MODES \
                and mode not in CLOUD_PROVIDER_CLASSES:
            raise ValueError(
                "%s: unknown backing store '%s'. Supported: %s"
                % (label, mode, [None] + list(LOCAL_BACKUP_MODES)
                   + list(CLOUD_PROVIDER_CLASSES)))

        if mode not in CLOUD_PROVIDER_CLASSES:
            return cls(mode, local_path, label, log=log)

        url_templates = url_templates or dict()
        if mode not in url_templates:
            raise ValueError(
                "%s: '%s' is not a supported backing store for this suite. "
                "Supported: %s" % (label, mode, sorted(url_templates)))

        # Constructing the provider validates its credentials, so a
        # misconfigured environment fails here instead of mid-test. It shares
        # the caller's logger so provider output lands in the test log.
        return cls(mode, url_templates[mode].format(**(template_args or {})),
                   label,
                   cloud_provider=CLOUD_PROVIDER_CLASSES[mode](log=log),
                   obj_staging_dir=obj_staging_dir, log=log)

    @property
    def enabled(self):
        """True when the test asked for a specific backing store."""
        return self.mode is not None

    @property
    def is_cloud(self):
        """True when the backing store is an object store."""
        return self.cloud_provider is not None

    @property
    def is_local(self):
        """True when the backing store is a filesystem path on the nodes."""
        return self.enabled and not self.is_cloud

    def provision(self, shell=None):
        """
        Make the location usable by a fresh run, discarding anything an
        earlier run left behind.

        Local paths are recreated world-writable, because the `couchbase`
        user -- not the SSH user -- is what writes into them. Object stores
        are prefix-cleaned instead, which on localstack also creates the
        bucket.

        :param shell: shell connection to the node the CLI tools run on;
                      required for the local modes, unused for object stores
        """
        if not self.enabled:
            return
        self._assert_safe_path()

        if self.is_cloud:
            self.log.info("Preparing %s in the object store: %s"
                          % (self.label, self.path))
            self.cloud_provider.cleanup_for_bkrs(self.path)
            return

        self._require_shell(shell)
        for cmd in (f"rm -rf {self.path}", f"mkdir -p {self.path}",
                    f"chmod 777 {self.path}"):
            _, error = shell.execute_command(cmd, timeout=self.CLEANUP_TIMEOUT)
            if error:
                raise Exception("Failed to prepare %s at %s ('%s'): %s"
                                % (self.label, self.path, cmd, error))
        self.log.info("Prepared %s: %s" % (self.label, self.path))

    def create_credential_store(self, rest, cred_id, description=None,
                                consumer_service="backup"):
        """
        Register the provider's credentials in the cluster's Credential Store
        as `cred_id` and let `consumer_service` read them, so the service can
        reach the object store on its own.

        :return: the credential id, or None for the non-object-store modes,
                 which need no credentials. Callers pass it on as
                 `continuous_backup_cloud_storage_cred_id`.
        """
        if not self.is_cloud:
            return None

        self.log.info("Creating Credential Store entry '%s' for %s"
                      % (cred_id, self.label))
        status, content = self.cloud_provider.create_credential_store(
            rest, cred_id=cred_id, description=description)
        if not CredentialStoreUtils._is_success_status(status):
            raise Exception(f"Failed to create Credential Store entry "
                            f"'{cred_id}' for {self.label}: status={status}, "
                            f"response={content}")
        return self.use_credential_store(rest, cred_id, consumer_service)

    def use_credential_store(self, rest, cred_id, consumer_service="backup"):
        """
        Grant `consumer_service` the existing entry `cred_id` (e.g. one an
        earlier test left) and record it as this location's entry.

        :return: the credential id, or None for non-object-store modes
        """
        if not self.is_cloud:
            return None

        status, content = CredentialStoreUtils().put_service_roles(
            rest, service_name=consumer_service,
            roles=[f"credential_consumer[{cred_id}]"])
        if not CredentialStoreUtils._is_success_status(status):
            raise Exception(f"Failed to grant credential_consumer[{cred_id}] "
                            f"to the {consumer_service} service: "
                            f"status={status}, response={content}")
        self.credential_store_id = cred_id
        return cred_id

    def cleanup(self, shell=None):
        """
        Remove everything the run wrote to this location. Never raises --
        tearDown has to keep going regardless.

        :param shell: shell connection to the node the CLI tools run on;
                      required for the local modes, unused for object stores
        """
        if not self.enabled:
            return
        try:
            self._assert_safe_path()
            if self.is_cloud:
                self.log.info("Cleaning up %s in the object store: %s"
                              % (self.label, self.path))
                self.cloud_provider.cleanup_for_bkrs(self.path)
                return

            self._require_shell(shell)
            self.log.info("Removing %s folder: %s" % (self.label, self.path))
            _, error = shell.execute_command(f"rm -rf {self.path}",
                                             timeout=self.CLEANUP_TIMEOUT)
            if error:
                self.log.warning("Error removing %s folder: %s"
                                 % (self.label, error))
        except Exception as e:
            self.log.warning("Exception during %s cleanup: %s"
                             % (self.label, e))

    def _assert_safe_path(self):
        """Guard against an unset/root path reaching a recursive delete."""
        if not self.path or not self.path.strip("/"):
            raise ValueError("%s: refusing to operate on path %r"
                             % (self.label, self.path))

    def _require_shell(self, shell):
        if shell is None:
            raise ValueError(
                "%s: backing store '%s' needs a shell connection to the node"
                % (self.label, self.mode))


class ContinuousBackupUtil(object):
    def __init__(self, shell_conn, username, password, log=None,
                 backupmgr_cloud_provider=None, contbk_cloud_provider=None,
                 backupmgr_obj_staging_dir=None, contbk_obj_staging_dir=None,
                 cbcontbk_cmd_timeout=None):
        self.shell_conn = shell_conn
        self.username = username
        self.password = password
        self.log = log if log else logger.get("test")
        self.contbk_cloud_provider = contbk_cloud_provider

        self.backup_mgr = CbBackupMgr(shell_conn,
                                      username=username,
                                      password=password,
                                      log=self.log,
                                      cloud_provider=backupmgr_cloud_provider,
                                      obj_staging_dir=backupmgr_obj_staging_dir)
        # cbcontbk reads both the archive and the continuous backup location,
        # so it needs both providers
        self.cont_bk_mgr = CbContBk(shell_conn,
                                    username=username,
                                    password=password,
                                    log=self.log,
                                    cbcontbk_cloud_provider=contbk_cloud_provider,
                                    backup_cloud_provider=backupmgr_cloud_provider,
                                    obj_staging_dir=contbk_obj_staging_dir,
                                    cmd_timeout=cbcontbk_cmd_timeout)

    @staticmethod
    def enable_continuous_backup(bucket_util, cluster, buckets,
                                 continuous_backup_location="/tmp/cont_bkp",
                                 continuous_backup_interval=5,
                                 continuous_backup_cloud_storage_cred_id=None,
                                 continuous_backup_km_key_url=None,
                                 continuous_backup_km_cred_id=None,
                                 continuous_backup_retention_period=1440,
                                 default_history_retention_seconds=86400,
                                 default_history_retention_bytes=0,
                                 log=None):
        """
        Enable continuous backup on every eligible bucket in `buckets`.

        Continuous backup rides on magma's change history, so a bucket with no
        history retention configured gets `default_history_retention_*`
        applied alongside. A bucket that already has retention set keeps it,
        so tests deliberately exercising history expiry inside their own
        window are not overridden; pass
        `default_history_retention_seconds=None` to never touch retention.

        Ephemeral and non-magma buckets have no change history to back up and
        are skipped.

        Args:
            bucket_util: BucketUtil instance for bucket operations
            cluster: Cluster object
            buckets: List of Bucket objects to enable CB on
            continuous_backup_location: Location for continuous backup files
            continuous_backup_interval: Continuous backup interval in minutes
            continuous_backup_cloud_storage_cred_id: Credential Store cred_id
                for continuous backup's cloud object-store access
            continuous_backup_km_key_url: external KMS key URL, for
                encryption-at-rest of the continuous backup
            continuous_backup_km_cred_id: Credential Store cred_id holding the
                KMS credentials for that key
            continuous_backup_retention_period: Retention period in hours.
                Defaults to the server-enforced max (1440h = 60 days): the
                server currently rejects 0 ("must be in the range 1 to 1440
                inclusive") despite the design doc describing 0 as "off", so
                there is no real way to disable retention -- the max is the
                practical equivalent for a test that runs in minutes, and
                avoids retention deleting continuous-backup data/logs
                mid-test (see MB-73171).
        Returns:
            list of bucket names continuous backup was enabled on
        """
        log = log if log else logger.get("test")
        enabled_buckets = list()

        for bucket in buckets:
            if not ContinuousBackupUtil.supports_continuous_backup(bucket):
                log.info("Skipping continuous backup for bucket %s: "
                         "bucketType=%s, storageBackend=%s"
                         % (bucket.name, bucket.bucketType,
                            bucket.storageBackend))
                continue

            retention_params = dict()
            has_change_history = (bucket.historyRetentionSeconds or 0) != 0 \
                or (bucket.historyRetentionBytes or 0) != 0
            if default_history_retention_seconds is not None \
                    and not has_change_history:
                log.info("Bucket %s has no change history configured, "
                         "applying seconds=%s bytes=%s"
                         % (bucket.name, default_history_retention_seconds,
                            default_history_retention_bytes))
                retention_params = {
                    "history_retention_seconds":
                        default_history_retention_seconds,
                    "history_retention_bytes":
                        default_history_retention_bytes}

            bucket_util.update_bucket_property(
                cluster.master, bucket,
                continuous_backup_enabled=True,
                continuous_backup_location=continuous_backup_location,
                continuous_backup_interval=continuous_backup_interval,
                continuous_backup_retention_period=continuous_backup_retention_period,
                continuous_backup_cloud_storage_cred_id=continuous_backup_cloud_storage_cred_id,
                continuous_backup_km_key_url=continuous_backup_km_key_url,
                continuous_backup_km_cred_id=continuous_backup_km_cred_id,
                **retention_params)

            log.info("Continuous backup enabled for bucket: %s" % bucket.name)
            enabled_buckets.append(bucket.name)

        log.info("Waiting 10 seconds for continuous backup to be enabled")
        time.sleep(10)
        return enabled_buckets

    @staticmethod
    def supports_continuous_backup(bucket):
        """True for magma, non-ephemeral buckets: continuous backup rides on
        magma's change history, which the others don't have."""
        return bucket.bucketType != Bucket.Type.EPHEMERAL \
            and bucket.storageBackend == Bucket.StorageBackend.magma

    @staticmethod
    def parse_cbcontbk_time(ts_str):
        """
        Parse a cbcontbk (Go) or `date -u` timestamp into an aware datetime.
        Python < 3.11 fromisoformat rejects nanoseconds and a bare "Z", so
        cut fractions to 6 digits and map "Z" to "+00:00". Go's zero time
        ("0001-01-01T00:00:00Z": nothing backed up yet) parses to year 1,
        older than any real target.
        """
        ts_str = re.sub(r"\.(\d+)",
                        lambda m: "." + (m.group(1) + "000000")[:6], ts_str)
        if ts_str.endswith("Z"):
            ts_str = ts_str[:-1] + "+00:00"
        return datetime.fromisoformat(ts_str)

    @staticmethod
    def wait_for_activity_end(cont_bk_mgr, location, bucket_names, interval,
                              since=None, timeout=None, poll_interval=15,
                              log=None, ignore_warnings=False):
        """
        Wait until data written at `since` is restorable from `location` for
        every bucket in `bucket_names`. Returns {bucket: range.end}.

        Since 8.5.0-1525 (MB-73316) cbcontbk restores only data in a closed
        activity interval (interval + 2 min, closed once its generations are
        processed), and `info` range.end is that activity end. Data written
        at `since` reaches cbcontbk in the next generation, up to one
        interval later, so wait for range.end >= since + interval with no
        missing vBuckets (a restore fails while any vBucket has no data).
        range.end advances every interval + 2 min even when idle, so never
        wait for it to settle. Needs 1525+: before it, range.end stopped at
        the last mutation and may never reach the target.

        Call this before disabling continuous backup, flushing or deleting a
        bucket that will be PITR-restored, and before restoring to a target:
        data its interval hasn't covered by then is cut off for good.

        :param cont_bk_mgr: CbContBk that runs `cbcontbk info`
        :param interval: continuous backup interval in minutes (the largest,
            if the buckets differ)
        :param since: epoch seconds, datetime or ISO-8601 string (UTC if it
            has no offset). None or "end" means the cluster's current time.
        :param timeout: seconds. Default: three activity intervals plus
            10 min of processing time.
        :param ignore_warnings: passed to CbContBk.info(): cbcontbk's WARN
            lines on stderr don't fail the read
        """
        log = log or logger.get("test")
        if since is None or since == "end":
            since = cont_bk_mgr.get_cluster_timestamp()
            if since is None:
                log.warning("Could not read the cluster time; "
                            "using this host's clock")
                since = time.time()
        if isinstance(since, str):
            since = ContinuousBackupUtil.parse_cbcontbk_time(since)
        if isinstance(since, datetime):
            # No offset: cluster timestamps are UTC
            since_dt = since if since.tzinfo \
                else since.replace(tzinfo=timezone.utc)
        else:
            since_dt = datetime.fromtimestamp(since, tz=timezone.utc)
        target = since_dt + timedelta(minutes=interval)
        if timeout is None:
            timeout = (3 * (interval + 2) + 10) * 60

        log.info(f"Waiting for cbcontbk range.end >= {target.isoformat()} "
                 f"(since {since_dt.isoformat()} + {interval} min) for "
                 f"{sorted(bucket_names)} at {location}")
        deadline = time.time() + timeout
        pending = set(bucket_names)
        ends = {}
        status = {}
        while True:
            info = cont_bk_mgr.info(
                location, ignore_warnings=ignore_warnings) or {}
            for name in sorted(pending):
                bucket_info = info.get(name, {})
                end = (bucket_info.get("range") or {}).get("end")
                missing = bucket_info.get("missing_vbuckets", 0)
                status[name] = f"range.end={end}, missing_vbuckets={missing}"
                if end and not missing \
                        and ContinuousBackupUtil.parse_cbcontbk_time(
                            end) >= target:
                    ends[name] = end
                    pending.discard(name)
            if not pending:
                log.info(f"cbcontbk activity end covers "
                         f"{target.isoformat()}: {ends}")
                return ends
            waiting = {name: status[name] for name in sorted(pending)}
            if time.time() >= deadline:
                break
            log.info(f"Waiting {poll_interval}s for cbcontbk activity end: "
                     f"{waiting}")
            time.sleep(poll_interval)
        raise AssertionError(
            f"cbcontbk range.end did not reach {target.isoformat()} at "
            f"{location} within {timeout}s: {waiting}")

    def verify_continuous_backup_params(self, bucket_util, cluster, buckets):
        """Verify continuous backup parameters are set correctly"""
        for bucket in buckets:
            params = bucket_util.get_continuous_backup_params(cluster, bucket.name)
            self.log.info(f"Bucket {bucket.name} continuous backup params:")
            for key, value in params.items():
                self.log.info(f"  - {key}: {value}")
            expected_enabled = "true"
            actual_enabled = str(params.get("continuousBackupEnabled", "")).lower()
            if actual_enabled != expected_enabled:
                raise AssertionError(
                    f"continuousBackupEnabled mismatch for bucket {bucket.name}")

    def verify_backup_and_restore(self, bucket_util, cluster, buckets, backup_archive_dir="/tmp/archive",
                                   backup_repo_name="repo1", continuous_backup_location="/tmp/cont_bkp",
                                   continuous_backup_interval=5, obj_staging_dir=None):
        """
        PITR-restore each magma bucket (not default or ephemeral) into
        restore_<bucket> and check it has as many items as the source's
        live collections (see _live_item_count).

        Assumes the repo exists with a base backup (the base class sets this
        up when cont_bkp_test is set) and that loads have finished. Waits for
        the activity end to cover now, then restores "end". Fails on a
        cbcontbk error or count mismatch.

        A passed restore bucket is dropped and any quota lent for it given
        back (see _borrow_quota). A failed one is kept for inspection.

        Args:
            bucket_util: BucketUtil instance for bucket operations
            cluster: Cluster object
            buckets: List of Bucket objects to verify
            backup_archive_dir: Directory for backup archives
            backup_repo_name: Name of backup repository
            continuous_backup_location: Location for continuous backup files
            continuous_backup_interval: Continuous backup interval in minutes
        """
        self.log.info("=" * 80)
        self.log.info("Starting backup and restore verification")
        self.log.info("=" * 80)

        for bucket in buckets:
            self.log.info(
                f"Item count for {bucket.name}: "
                f"{self._live_item_count(bucket_util, cluster, bucket.name)} "
                f"in live collections, "
                f"{bucket_util.get_buckets_item_count(cluster, bucket.name)} "
                f"in bucket stats")

        # A copy: creating restore buckets appends to cluster.buckets, which
        # callers pass in as `buckets`
        to_restore = [bucket for bucket in buckets
                      if self.supports_continuous_backup(bucket)
                      and bucket.name != "default"]
        for bucket in buckets:
            if bucket not in to_restore:
                self.log.info(f"Skipping continuous restore verification for {bucket.name}: "
                              f"{bucket.bucketType}/{bucket.storageBackend} or default")

        # "end" reaches only closed activity intervals (8.5.0-1525+)
        self.wait_for_activity_end(
            self.cont_bk_mgr, continuous_backup_location,
            [bucket.name for bucket in to_restore],
            continuous_backup_interval, log=self.log)

        for bucket in to_restore:
            restore_bucket_name = f"restore_{bucket.name}"
            self.log.info(f"Performing continuous restore (PITR) for bucket: {bucket.name}")
            loan = self._borrow_quota(bucket_util, cluster, bucket.ramQuotaMB)
            self._create_restore_bucket(bucket_util, cluster, restore_bucket_name, bucket)
            try:
                cluster_host = f"http://{cluster.master.ip}:8091"
                output, error = self.cont_bk_mgr.restore(
                    backup_archive_dir, backup_repo_name,
                    cluster_host=cluster_host,
                    location=continuous_backup_location,
                    temp_dir="/data/tmp",
                    timestamp=None,
                    map_data=f"{bucket.name}={restore_bucket_name}",
                    obj_staging_dir=obj_staging_dir)

                # cbcontbk restore only logs failures, so check its output
                error_lines = [line for line in (output or [])
                               if line.strip().lower().startswith("error")]
                if error or not output or error_lines:
                    raise AssertionError(
                        f"cbcontbk restore of {bucket.name} into {restore_bucket_name} "
                        f"failed. stdout: {output}, stderr: {error}")

                bucket_util._wait_for_stats_all_buckets(cluster, cluster.buckets)

                end_time = time.time() + 300  # 5 minutes
                while time.time() < end_time:
                    expected_count = self._live_item_count(
                        bucket_util, cluster, bucket.name)
                    cont_restored_count = self._live_item_count(
                        bucket_util, cluster, restore_bucket_name)
                    self.log.info(f"Continuous restore count: {cont_restored_count}, Expected: {expected_count}")
                    if cont_restored_count == expected_count:
                        break
                    time.sleep(10)
                assert cont_restored_count == expected_count, \
                    f"Continuous restore failed for {bucket.name}: got {cont_restored_count}, expected {expected_count}"
            except AssertionError as e:
                raise e
            except Exception as e:
                raise AssertionError(f"Continuous restore verification failed for {bucket.name}: {e}\n{traceback.format_exc()}")
            self._drop_restore_bucket(bucket_util, cluster, restore_bucket_name, loan)

        self.log.info("Backup and restore verification completed successfully")
        self.log.info("=" * 80)

    @staticmethod
    def _live_item_count(bucket_util, cluster, bucket_name):
        """
        Items in the bucket's current collections, outside _system, summed
        from cbstats on every KV node. The bucket's itemCount keeps counting
        a dropped collection's items until KV purges them, which can take
        longer than a test waits (PITR restore skips them, rightly).
        """
        stats = bucket_util.get_doc_count_per_collection(
            cluster, Bucket({"name": bucket_name}))
        return sum(collection["items"]
                   for scope, collections in stats.items()
                   if isinstance(collections, dict) and scope != "_system"
                   for collection in collections.values())

    def _borrow_quota(self, bucket_util, cluster, ram_quota_mb):
        """
        Free ram_quota_mb of KV quota per node for a restore bucket.

        Specs often fill the node quota, and TAF's default KV quota
        (mcdMemoryReserved, 80% of RAM) is ns_server's maximum on QE's small
        VMs, so the shortfall is lent by the bucket that can spare most.
        Returns (lender, its quota to give back), or None if the room was
        already free.
        """
        _, pools = ClusterRestAPI(cluster.master).cluster_details()
        ram = pools["storageTotals"]["ram"]
        free_mb = (ram["quotaTotalPerNode"] - ram["quotaUsedPerNode"]) // MIB
        short_mb = ram_quota_mb - free_mb
        if short_mb <= 0:
            return None

        lender, spare_mb = max(
            ((bucket, self._spare_quota_mb(cluster, bucket))
             for bucket in cluster.buckets),
            key=lambda lender_spare: lender_spare[1])
        if spare_mb < short_mb:
            raise AssertionError(
                f"No room for a {ram_quota_mb} MB restore bucket: {free_mb} MB "
                f"free per node, and {lender.name} can lend only {spare_mb} MB")
        self.log.info(f"Lending {short_mb} MB per node of {lender.name}'s "
                      f"quota to the restore bucket")
        lender_quota_mb = lender.ramQuotaMB
        bucket_util.update_bucket_property(
            cluster.master, lender, ram_quota_mb=lender_quota_mb - short_mb)
        return lender, lender_quota_mb

    @staticmethod
    def _spare_quota_mb(cluster, bucket):
        """Per-node quota the bucket can lend while staying under its high
        watermark, so lending evicts nothing."""
        _, info = BucketRestApi(cluster.master).get_bucket_info(bucket.name)
        mem_used_per_node = info["basicStats"]["memUsed"] / len(info["nodes"])
        return int((info["quota"]["rawRAM"]
                    - mem_used_per_node / MEM_HIGH_WATERMARK) // MIB)

    def _drop_restore_bucket(self, bucket_util, cluster, restore_bucket_name,
                             loan):
        """Drop a passed restore bucket and give back the quota lent for it."""
        restore_bucket = bucket_util.get_bucket_obj(cluster.buckets,
                                                    restore_bucket_name)
        if not bucket_util.delete_bucket(cluster, restore_bucket):
            raise AssertionError(f"Failed to drop {restore_bucket_name}")
        if loan:
            lender, lender_quota_mb = loan
            bucket_util.update_bucket_property(
                cluster.master, lender, ram_quota_mb=lender_quota_mb)

    def _create_restore_bucket(self, bucket_util, cluster, restore_bucket_name, source_bucket):
        """Create the restore bucket like source_bucket. The source is kept:
        its item count is what the restore must match."""
        self.log.info(f"Creating restore bucket: {restore_bucket_name}")
        bucket_type = source_bucket.bucketType
        replica = source_bucket.replicaNumber
        storage = source_bucket.storageBackend
        ram_quota = source_bucket.ramQuotaMB
        bucket_util.create_default_bucket(
            cluster,
            bucket_name=restore_bucket_name,
            bucket_type=bucket_type,
            ram_quota=ram_quota,
            replica=replica,
            storage=storage)

    def monitor_restore(self, bucket_util, cluster, bucket, items, timeout=43200, tolerance=0.10):
        end_time = time.time() + timeout
        lower_bound = items * (1 - tolerance)
        upper_bound = items * (1 + tolerance)
        while time.time() < end_time:
            curr_items = bucket_util.get_buckets_item_count(
                cluster, bucket.name)
            self.log.info("Current/Expected items during restore: %s == %s (tolerance: +/-%.0f%%)" % (curr_items, items, tolerance * 100))
            self.log.info("Wait for items restoration")
            time.sleep(5)
            if lower_bound <= curr_items <= upper_bound:
                return True
        self.log.info("cbcontbk restore did not finish in %s seconds: Actual:%s, Expected:%s (tolerance: +/-%.0f%%)" % (timeout, curr_items, items, tolerance * 100))
        return False

    def trigger_restore(self, cluster, archive='/data/backups', repo='magma',
                        cont_backup_location='/mnt/nfs_data/continuous_backup',
                        staging_dir='/data/tmp', timestamp=None,
                        threads=8, obj_staging_dir=None,
                        resume=False, purge=False):
        """cbcontbk restore; resume/purge retry a failed one (see CbContBk.restore)."""
        self.log.info('Restore backup using cbcontbk')
        return self.cont_bk_mgr.restore(archive_path=archive,
                                        repo_name=repo,
                                        location=cont_backup_location,
                                        temp_dir=staging_dir,
                                        timestamp=timestamp,
                                        threads=threads,
                                        cluster_host=f"http://{cluster.master.ip}:8091",
                                        obj_staging_dir=obj_staging_dir,
                                        resume=resume, purge=purge)

    def collect_continuous_backup_logs_on_failure(self, backup_location='/data/continuous_backups',
                                                   obj_staging_dir=None):
        """
        Collects cbcontbk logs on test failure.
        Only runs on Linux nodes. Logs are collected to /data/tmp on the remote
        node and then copied to the local log path.
        """
        log_path = TestInputSingleton.input.param("logs_folder", "/tmp")
        remote_tmp_dir = "/data/tmp"

        try:
            os_info = self.shell_conn.extract_remote_info()
            if os_info.type.lower() != "linux":
                self.log.info(f"Skipping cbcontbk log collection: OS is not Linux")
                return

            self.log.info(f"Collecting cbcontbk logs for investigation")
            self.shell_conn.execute_command(f"mkdir -p {remote_tmp_dir}")
            self.cont_bk_mgr.collect_logs(location=backup_location,
                                          temp_dir=remote_tmp_dir,
                                          obj_staging_dir=obj_staging_dir)

            output, _ = self.shell_conn.execute_command(f"ls {remote_tmp_dir}/*.zip 2>/dev/null")
            for log_file in output:
                log_file = log_file.strip()
                if log_file:
                    self.log.info(f"Copying {log_file} to {log_path}")
                    self.shell_conn.get_file(remote_tmp_dir, log_file.split("/")[-1], log_path)
        except Exception as e:
            self.log.error(f"Exception during cbcontbk log collection: {e}")

    def cleanup_continuous_backup(self, backup_location='/data/continuous_backups'):
        """
        Cleans up continuous backup files from the backup location.
        If a cloud provider is configured for continuous backup, delegates
        cleanup to the provider's cleanup_for_bkrs() instead. Otherwise,
        only runs on Linux nodes and uses rm -rf to clean up the backup
        location.
        """
        if self.contbk_cloud_provider is not None:
            self.log.info(f"Cleaning up continuous backup location via cloud provider: {backup_location}")
            try:
                self.contbk_cloud_provider.cleanup_for_bkrs(backup_location)
            except Exception as e:
                self.log.error(f"Exception during cloud provider continuous backup cleanup: {e}")
        else:
            try:
                os_info = self.shell_conn.extract_remote_info()
                if os_info.type.lower() != "linux":
                    self.log.info(f"Skipping continuous backup cleanup: OS is not Linux")
                    return

                self.log.info(f"Cleaning up continuous backup files at {backup_location}")
                cleanup_cmd = f"rm -rf {backup_location}/*"
                self.log.info(f"Executing cleanup command: {cleanup_cmd}")
                self.shell_conn.execute_command(cleanup_cmd)
            except Exception as e:
                self.log.error(f"Exception during continuous backup cleanup: {e}")

class BackupMgrUtil(CbBackupMgr):
    def __init__(self, cb_node, cloud_provider=None, obj_staging_dir=None,
                 no_ssl_verify=None, username=None, password=None,
                 cert_only=False):
        """
        :param no_ssl_verify: pass True to force --no-ssl-verify on every
            cbbackupmgr invocation, or False to force it off. The default of
            None keeps the previous behaviour, where CbBackupMgr derives it
            from CbServer.use_https -- so existing callers are unaffected.
            Needed by tests that must control the flag explicitly rather than
            inherit it from the cluster's TLS setting.
        :param username, password: credentials for backup/restore. Default
            to cb_node's REST credentials, as before.
        :param cert_only: True omits -u/-p entirely, so the client
            certificate passed to backup()/restore() is the only
            authentication offered. Raises ValueError if a username or
            password is given as well.
        """
        if cert_only:
            if username is not None or password is not None:
                raise ValueError(
                    "cert_only=True sends no credentials, so it cannot be "
                    "combined with an explicit username or password")
        else:
            username = username or cb_node.rest_username
            password = password or cb_node.rest_password
        self.cb_node = cb_node
        shell_conn = RemoteMachineShellConnection(cb_node)
        super().__init__(shell_conn, username=username,
                         password=password,
                         no_ssl_verify=no_ssl_verify, log=None,
                         cloud_provider=cloud_provider,
                         obj_staging_dir=obj_staging_dir)

    def configure_backup(self, archive, repo, exclude=None, include=None,
                         obj_staging_dir=None, encrypted=False):
        """Delete previous archive dir, then create backup repo."""
        if not archive or archive == "/":
            raise ValueError("archive must be a non-empty, non-root path")
        if self.cloud_provider is not None:
            self.log.info(
                "Cleaning up previous backup archive via cloud provider: %s"
                % archive)
            self.cloud_provider.cleanup_for_bkrs(archive)
        else:
            self.log.info("Deleting previous backup archive: %s" % archive)
            self.shellConn.execute_command(f"rm -rf -- {archive}")
        stdout, stderr = super().create_repo(archive, repo,
                                             exclude=exclude, include=include,
                                             obj_staging_dir=obj_staging_dir,
                                             encrypted=encrypted)
        if self.cloud_provider is None:
            self.shellConn.execute_command(
                f"chown -R couchbase:couchbase {archive}")
        return stdout, stderr

    def monitor_restore(self, bucket_util, cluster, bucket_name, items,
                        timeout=43200):
        """Poll item count until restore completes or timeout expires."""
        end_time = time.time() + timeout
        curr_items = 0
        while time.time() < end_time:
            curr_items = bucket_util.get_buckets_item_count(cluster,
                                                            bucket_name)
            self.log.info(
                "Current/Expected items during restore: %s >= %s"
                % (curr_items, items))
            if curr_items >= items:
                return True
            time.sleep(5)
        self.log.info(f"cbbackupmgr restore did not finish in {timeout} "
                      f"seconds: Actual:{curr_items}, Expected:{items}")
        return False

    def collect_backup_logs_on_failure(self, archive='/data/backups', log_path='/tmp',
                                       obj_staging_dir=None):
        """
        Collects cbbackupmgr logs on test failure.
        Only runs on Linux nodes. Logs are collected to /data/tmp on the remote
        node and then copied to the local log path.
        """
        remote_tmp_dir = "/data/tmp"

        try:
            os_info = self.shellConn.extract_remote_info()
            if os_info.type.lower() != "linux":
                self.log.info("Skipping cbbackupmgr log collection: OS is not Linux")
                return

            self.log.info("Collecting cbbackupmgr logs for investigation")
            self.shellConn.execute_command(f"mkdir -p {remote_tmp_dir}")
            self.collect_logs(archive_dir=archive, output_dir=remote_tmp_dir,
                              obj_staging_dir=obj_staging_dir)

            output, _ = self.shellConn.execute_command(f"ls {remote_tmp_dir}/*.zip 2>/dev/null")
            for log_file in output:
                log_file = log_file.strip()
                if log_file:
                    self.log.info(f"Copying {log_file} to {log_path}")
                    self.shellConn.get_file(remote_tmp_dir, log_file.split("/")[-1], log_path)
        except Exception as e:
            self.log.error(f"Exception during cbbackupmgr log collection: {e}")

    def merge_all_backups(self, archive='/data/backups', repo='magma'):
        """
        Finds all backups in the archive and merges them from first to last.
        Returns (output, error) from the merge command, or (None, None) if not enough backups.

        cbbackupmgr only supports merge against a local/NFS archive directory,
        never an object store, so a configured cloud_provider raises.
        """
        if self.cloud_provider is not None:
            raise Exception(
                "cbbackupmgr merge is only supported for local/NFS archive "
                "directories, not object stores (%s)"
                % type(self.cloud_provider).__name__)

        self.log.info('Finding all backups in archive to merge')
        find_cmd = "cd {0}/{1}; find . -maxdepth 1 -type d -name '[^.]*' | sed 's:^\\./::' | grep -v '^logs$' | sort".format(
            archive, repo)
        output, error = self.shellConn.execute_command(find_cmd)

        if not output or len(output) < 2:
            self.log.info("Not enough backups to merge. Found: {}".format(output))
            return None, None

        backup_list = [b.strip() for b in output if b.strip()]
        merge_start = backup_list[0]
        merge_end = backup_list[-1]
        self.log.info("Merging backups from {} to {}".format(merge_start, merge_end))

        return self.merge(archive_dir=archive, repo_name=repo,
                          start=merge_start, end=merge_end)

    def cleanup_archive(self, archive='/data/backups'):
        """
        Cleans up the backup archive.
        If a cloud provider is configured, delegates cleanup to the
        provider's cleanup_for_bkrs(). Otherwise finds all repos in the
        archive and cleans them using cbbackupmgr remove, followed by a
        manual rm -rf as fallback.
        """
        if self.cloud_provider is not None:
            self.log.info(
                "Cleaning up archive via cloud provider: {}".format(archive))
            self.cloud_provider.cleanup_for_bkrs(archive)
            return

        # List all directories in the archive (each directory is a repo)
        find_repos_cmd = "find {0} -maxdepth 1 -mindepth 1 -type d -exec basename {{}} \\;".format(archive)
        output, error = self.shellConn.execute_command(find_repos_cmd)
        repos = [r.strip() for r in output if r.strip()]
        self.log.info("Found repos in archive {}: {}".format(archive, repos))

        for repo_name in repos:
            self.log.info("Cleaning up repo: {}".format(repo_name))
            # Cleanup using cbbackupmgr
            output, error = self.remove(archive, repo_name)
            self.log.info("cbbackupmgr remove output: {}".format(output))
            if error:
                self.log.warning("cbbackupmgr remove error: {}".format(error))

        # Manual cleanup in case cbbackupmgr remove fails
        cleanup_cmd = "rm -rf {0}/".format(archive)
        self.log.info("Manual cleanup with command: {}".format(cleanup_cmd))
        self.shellConn.execute_command(cleanup_cmd)


class BackupRestoreFailure(NamedTuple):
    """One failed backup/restore attempt (see BackupToolRetrier)."""
    operation: str  # e.g. "cbcontbk restore to 2026-12-04T13:25:00Z"
    attempt: int  # 1-based
    flag: str  # "", "--resume" or "--purge"
    time: str  # UTC start of the attempt
    error: str
    logs: tuple  # local paths of the logs collected right after it


class BackupToolRetrier:
    """
    Runs cbbackupmgr/cbcontbk backups and restores, retrying a failure up
    to RETRIES times with --resume, then as many times with --purge.

    Every failed attempt is logged and kept in `failures`, with the tool's
    collect-logs zip copied to logs_folder right after it, so a test can
    fail at its end even when a retry made it good.
    """
    RETRIES = 5
    RETRY_WAIT = 30  # seconds between attempts
    # cbcontbk's restore staging dir (-d). Both tools' collect-logs zips go
    # here too.
    TMP_DIR = "/data/tmp"
    # What holds the archive's lock while it runs, per tool. "[c]" keeps
    # pgrep from matching the shell running it.
    TOOL_PROCESS = {"cbbackupmgr": "[c]bbackupmgr (backup|restore)",
                    "cbcontbk": "[c]bcontbk restore"}

    def __init__(self, cbbackupmgr, cbcontbk, archive, cont_backup_location,
                 logs_folder, collect_logs, exit_timeout, log=None):
        """
        cbbackupmgr, cbcontbk: CLI wrappers on the backup node
            (BackupMgrUtil, CbContBk); cbcontbk is None without continuous
            backup.
        archive, cont_backup_location: what collect-logs reads.
        collect_logs: collect logs after each failed attempt
            (get-cbcollect-info).
        exit_timeout: seconds to wait for a tool to exit after an attempt
            raised.
        """
        self.managers = {"cbbackupmgr": cbbackupmgr, "cbcontbk": cbcontbk}
        self.archive = archive
        self.cont_backup_location = cont_backup_location
        self.logs_folder = logs_folder
        self.collect_logs = collect_logs
        self.exit_timeout = exit_timeout
        self.log = log or logger.get("test")
        self.failures = []

    @staticmethod
    def tool_error(output, error):
        """
        Why a cbbackupmgr/cbcontbk command failed, or None if it succeeded.

        The wrappers only log a failure and return (output, error). It shows
        as stderr, no output, or an output line starting with "error". A
        healthy run's summary table cells start with "|".
        """
        error_lines = [line.strip() for line in output or []
                       if line.strip().lower().startswith("error")]
        if error_lines:
            return "; ".join(error_lines)
        if error:
            return "stderr: " + " ".join(error)
        if not output:
            return "no output"
        return None

    @staticmethod
    def tool_unfinished(tool, output):
        """
        Why a backup/restore that reported no error still didn't finish, or
        None if it did. A killed one (OOM, node restart) prints no error,
        only cut-off progress output.

        cbbackupmgr ends with "<Backup|Restore> completed successfully".
        cbcontbk prints no such line; a finished restore ends with its
        summary table.
        """
        lines = [line.strip() for line in output or [] if line.strip()]
        if tool == "cbbackupmgr":
            finished = any("completed successfully" in line for line in lines)
        else:
            finished = bool(lines) and lines[-1].startswith("|")
        if finished:
            return None
        return f"didn't finish, output stops at: {lines[-1] if lines else ''!r}"

    def run(self, tool, operation, command):
        """
        Run a backup or restore, retrying a failure.

        tool: "cbbackupmgr" or "cbcontbk", whose logs a failure collects.
        command(resume, purge): runs it once, returns (output, error).

        Raises AssertionError if every attempt fails, listing every failed
        attempt so far: what follows needs this backup or restore.
        """
        flags = ([""] + ["--resume"] * self.RETRIES
                 + ["--purge"] * self.RETRIES)
        for attempt, flag in enumerate(flags, start=1):
            if attempt > 1:
                sleep(self.RETRY_WAIT,
                      f"Wait before retrying {operation} with {flag}")
            started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            raised = False
            try:
                output, error = command(resume=flag == "--resume",
                                        purge=flag == "--purge")
                reason = (self.tool_error(output, error)
                          or self.tool_unfinished(tool, output))
            except Exception as e:
                raised = True
                reason = f"{type(e).__name__}: {e}"
            if reason is None:
                if attempt > 1:
                    self.log.warning(f"{operation} succeeded on attempt "
                                     f"{attempt} ({flag})")
                return
            failure = BackupRestoreFailure(
                operation, attempt, flag, started, reason,
                tuple(self._collect_logs(tool)))
            self.log.critical("Backup/restore attempt failed: "
                              + self.describe(failure))
            self.failures.append(failure)
            if raised:
                # E.g. an SSH read timeout: the command can still be running
                # and would hold the archive's lock against the retry
                self._wait_for_exit(tool)
        raise AssertionError(f"{operation} failed all {len(flags)} attempts. "
                             f"Every failed backup/restore attempt so far:\n"
                             + self.report())

    def describe(self, failure):
        if failure.logs:
            logs = ", ".join(failure.logs)
        elif self.collect_logs:
            logs = "none, collection failed (see test log)"
        else:
            logs = "not collected (get-cbcollect-info=False)"
        return (f"{failure.operation}, attempt {failure.attempt} "
                f"({failure.flag or 'no flag'}) at {failure.time}: "
                f"{failure.error}. Logs: {logs}")

    def report(self):
        """Every failed attempt so far, one numbered line each."""
        return "\n".join(
            f"  {number}. {self.describe(failure)}"
            for number, failure in enumerate(self.failures, start=1))

    def _collect_logs(self, tool):
        """
        Collect `tool`'s logs right after a failed attempt and copy them to
        logs_folder, as teardown_backup_locations() does for a failed test.
        Returns the copied paths; none unless collect_logs.

        Both tools write their zip to TMP_DIR. For cbcontbk that is the
        restore's staging dir, so the zip holds the failed restore's own
        log. A copied zip is removed from the node, so the next collection
        only finds its own.
        """
        if not self.collect_logs:
            return []
        mgr = self.managers[tool]
        shell = mgr.shellConn
        remote_dir = self.TMP_DIR

        def remote_zips():
            output, _ = shell.execute_command(
                f"ls {remote_dir}/*.zip 2>/dev/null")
            return {line.strip().split("/")[-1] for line in output
                    if line.strip()}

        paths = []
        try:
            shell.execute_command(f"mkdir -p {remote_dir}")
            before = remote_zips()
            if tool == "cbbackupmgr":
                mgr.collect_logs(archive_dir=self.archive,
                                 output_dir=remote_dir)
            else:
                mgr.collect_logs(location=self.cont_backup_location,
                                 temp_dir=remote_dir)
            for name in sorted(remote_zips() - before):
                if shell.get_file(remote_dir, name, self.logs_folder):
                    shell.execute_command(f"rm -f {remote_dir}/{name}")
                    paths.append(os.path.join(self.logs_folder, name))
                else:
                    paths.append(f"{shell.ip}:{remote_dir}/{name} "
                                 f"(copy failed)")
        except Exception as e:
            self.log.error(f"Collecting {tool} logs failed: {e}")
        return paths

    def _wait_for_exit(self, tool):
        """Wait, up to exit_timeout, for `tool` to stop running."""
        shell = self.managers[tool].shellConn
        pattern = self.TOOL_PROCESS[tool]
        deadline = time.time() + self.exit_timeout
        while time.time() < deadline:
            output, _ = shell.execute_command(f"pgrep -f '{pattern}'")
            if not output:
                return
            sleep(60, f"Waiting for {tool} to exit before retrying")
        self.log.warning(f"{tool} still running after {self.exit_timeout}s; "
                         f"retrying anyway")


class BackupServiceUtil(object):
    def __init__(self, cluster, backup_node=None):
        if cluster is None or not getattr(cluster, "backup_nodes", None):
            raise ValueError("cluster must define at least one backup node")
        self.log = logger.get("test")
        self.cluster = cluster
        self.server = None
        self.rest = None

        self.reset_cluster_node(backup_node)

    def reset_cluster_node(self, backup_node=None):
        if backup_node is None:
            if not self.cluster.backup_nodes:
                raise ValueError("No backup nodes available")
            backup_node = self.cluster.backup_nodes[0]
        self.server = backup_node
        self.rest = BackupRestApi(self.server)

    def archive_all_repos(self):
        status, repos = self.rest.get_repository_information("active")
        if status:
            for repo in repos:
                self.log.info("Archiving backup_repo '%s'" % repo["id"])
                status, content = self.rest.archive_repository(repo["id"])
                if not status:
                    self.log.critical("Failed to archive '%s': %s"
                                      % (repo["id"], content))
        return status

    def delete_all_archive_repos(self, remove_repository=False):
        status, repos = self.rest.get_repository_information("archived")
        if status:
            for repo in repos:
                self.log.info("Deleting archive repo '%s'" % repo["id"])
                status, content = self.rest.delete_repository(
                    repo["id"], remove_repository=remove_repository)
                if not status:
                    self.log.critical("Failed to delete repo '%s': %s"
                                      % (repo["id"], content))
        return status
