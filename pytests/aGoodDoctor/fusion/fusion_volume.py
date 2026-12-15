'''
Created on May 2, 2022

@author: ritesh.agarwal
'''

import os
import socket
import threading
import time
from datetime import datetime, timezone

import boto3
import requests

from membase.api.rest_client import RestConnection
from capella_utils.dedicated import CapellaUtils as CapellaAPI
from couchbase_utils.cb_server_rest_util.fusion.fusion_api import FusionRestAPI
from .fusion_aws_util import FusionAWSUtil, resolve_fusion_aws_credentials
from .fusion_monitor_util import FusionMonitorUtil
from .fusion_cp_resource_monitor import FusionCPResourceMonitor
from .fusion_log_collector import FusionFailureLogsMixin
from .docloader_fleet import FleetDataLoader
from .awslib.cloudtrail_delete_setup import CloudTrailSetup
from pytests.basetestcase import BaseTestCase
from py_constants.cb_constants.CBServer import CbServer
from aGoodDoctor.hostedXDCR import DoctorXDCR
from aGoodDoctor.hostedBackupRestore import DoctorHostedBackupRestore
from aGoodDoctor.hostedOnOff import DoctorHostedOnOff
from constants.cloud_constants.capella_constants import AWS, GCP, AZURE
from bucket_utils.bucket_ready_functions import CollectionUtils, JavaDocLoaderUtils
from aGoodDoctor.hostedOPD import hostedOPD
from aGoodDoctor.workloads import default, Hotel, siftBigANN, nimbus
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader

class VolumeTest(FusionFailureLogsMixin, BaseTestCase, hostedOPD):
    # FusionFailureLogsMixin: cbcollect, dp-agent and fusion accelerator logs
    # on test failure, collected before tearDown (see fusion_log_collector.py).

    DEFAULT_TIMEOUT = FusionMonitorUtil.DEFAULT_TIMEOUT

    def init_doc_params(self):
        self.create_perc = self.input.param("create_perc", 100)
        self.update_perc = self.input.param("update_perc", 50)
        self.delete_perc = self.input.param("delete_perc", 50)
        self.expiry_perc = self.input.param("expiry_perc", 50)
        self.read_perc = self.input.param("read_perc", 50)
        self.start = 0
        self.end = 0
        self.initial_items = self.start
        self.final_items = self.end
        self.create_end = 0
        self.create_start = 0
        self.update_end = 0
        self.update_start = 0
        self.delete_end = 0
        self.delete_start = 0
        self.expire_end = 0
        self.expire_start = 0

    def setUp(self):
        BaseTestCase.setUp(self)
        hostedOPD.__init__(self)
        self.init_doc_params()

        self.num_collections = self.input.param("num_collections", 1)
        self.xdcr_collections = self.input.param("xdcr_collections", self.num_collections)
        self.num_collections_bkrs = self.input.param("num_collections_bkrs", self.num_collections)
        self.num_scopes = self.input.param("num_scopes", 1)
        self.rebalance_type = self.input.param("rebalance_type", "all")
        self.backup_restore = self.input.param("bkrs", False)
        self.mutation_perc = 100
        self.threads_calculation()
        self.dgm = self.input.param("dgm", None)
        self.num_buckets = self.input.param("num_buckets", 1)
        self.iterations = self.input.param("iterations", 10)
        self.key_prefix = "Users"
        self.crashes = self.input.param("crashes", 20)
        self.skip_read_on_error = False
        self.suppress_error_table = False
        self.track_failures = self.input.param("track_failures", True)
        self.loader_dict = None
        self._data_validation = self.input.param("data_validation", True)
        self.turn_cluster_off = self.input.param("cluster_off", False)
        self.fragmentation = int(self.input.param("fragmentation", 50))
        self.key_type = self.input.param("key_type", "SimpleKey")
        self.val_type = self.input.param("val_type", "SimpleValue")
        self.ops_rate = self.input.param("ops_rate", 10000)
        self.gtm = self.input.param("gtm", False)
        self.rebalance_timeout = self.input.param("rebalance_timeout", 3600)
        self.gv_launch_timeout = self.input.param("gv_launch_timeout", 1200)
        self.hydration_timeout = self.input.param("hydration_timeout", 1800)
        self.fusion_infra_timeout = self.input.param("fusion_infra_timeout", 1800)
        # Oldest an accelerator may be when the post-rebalance "accelerators
        # killed" check runs. Defaults to fusion_infra_timeout (1800 unless
        # overridden) -- a multi-cluster peak run keeps accelerators alive
        # across several 10-minute CP deploy attempts, past a fixed 30 min.
        self.fusion_max_accelerator_lifetime = int(self.input.param(
            "fusion_max_accelerator_lifetime", self.fusion_infra_timeout))
        self.restore_timeout = self.input.param("restore_timeout", 3600)
        # Give up on a rebalance's CP deployment job once CP reports this many
        # attempts (FusionCPResourceMonitor.wait_for_deployment_job). 50 suits
        # one cluster, but a single unhealthy node can make every attempt fail
        # in ~40 s (10-cluster run #47 went from attempt 17 to 40 in ~14 min
        # while a KV node rebooted), so large runs raise it and rely on
        # rebalance_timeout instead. 0 disables the attempts check.
        self.deploy_job_max_attempts = int(self.input.param(
            "deploy_job_max_attempts", 50)) or None
        self.assert_crashes_on_load = self.input.param("assert_crashes_on_load",
                                                       True)
        self.num_of_datasets = self.input.param("num_datasets", 10)
        self.load_defn = list()

        self.drBackupRestore = DoctorHostedBackupRestore(pod=self.pod)
        if self.xdcr_remote_clusters > 0:
            self.drXDCR = DoctorXDCR(pod=self.pod)

        self.stop_run = False
        self.skip_init = self.input.param("skip_init", False)
        self.loader_tasks = list()

        JavaDocLoaderUtils(self.bucket_util, self.cluster_util)
        self.aws_region = self.input.param("region", "us-east-1")
        # Use the first tenant's own (already CSV-parsed) account_id, not the
        # raw [capella] ini value, for this "global" default credential set.
        # A multi-account ini defines account_id as a CSV (1-1 with
        # tenant_id) -- passing that raw string straight through would
        # produce a malformed role ARN like
        # "arn:aws:iam::111111111111,222222222222:role/jenkins-cp-cli"
        # instead of assuming each tenant's role separately. Tenants each
        # still get their own account assumed independently via
        # _aws_creds_for_tenant() below; this is only the single-account
        # fallback used when a tenant has no account_id of its own.
        default_account_id = self.tenants[0].account_id if self.tenants else None
        self.aws_access_key, self.aws_secret_key, self.aws_session_token, self.aws_iam = \
            resolve_fusion_aws_credentials(self.input, region=self.aws_region,
                                            account_id=default_account_id)
        # Assumed-role credentials expire mid-test — a single auto-refreshing
        # boto3.Session (built once here) keeps every AWS client below working
        # for the life of the run instead of failing with ExpiredToken.
        self.aws_boto3_session = self.aws_iam.get_boto3_session(region=self.aws_region) \
            if self.aws_iam else None
        self.fusion_aws_util = FusionAWSUtil(
            self.aws_access_key, self.aws_secret_key,
            session_token=self.aws_session_token, region=self.aws_region,
            boto3_session=self.aws_boto3_session)
        self.fusion_monitor = FusionMonitorUtil(self.log, self.fusion_aws_util,
                                                num_vbuckets=self.input.param("numVBuckets", 128))
        self.cp_monitor = FusionCPResourceMonitor(self.log, self.fusion_aws_util)

        # Per-tenant AWS credentials/util/monitor caches, keyed by
        # tenant.account_id. Capella's dedicated multi-tenant architecture can
        # put different tenants' clusters in different AWS sub-accounts, so a
        # single global fusion_aws_util (above) can't reach every tenant's
        # EC2/S3/FIS/guest-volume resources. Tenants with no account_id set
        # (the common single-account case, including every existing
        # single-tenant ini config) transparently fall back to the global
        # fusion_aws_util/fusion_monitor/cp_monitor above via the
        # _*_for_tenant() helpers below — zero extra STS calls, unchanged
        # behaviour. Tenants sharing the same non-empty account_id share one
        # assumed-role session and one FusionMonitorUtil/FusionCPResourceMonitor
        # (cached here), rather than assuming the role once per tenant.
        self._tenant_aws_creds_cache = {}      # account_id -> (access_key, secret_key, session_token, iam)
        self._tenant_aws_util_cache = {}       # account_id -> FusionAWSUtil
        self._tenant_fusion_monitor_cache = {} # account_id -> FusionMonitorUtil
        self._tenant_cp_monitor_cache = {}     # account_id -> FusionCPResourceMonitor
        self.steady_state_workload_sleep = self.input.param("steady_state_workload_sleep", 1800)
        self.cloudtrail = None
        self.cloudtrail_targets = []
        # dict of cluster.id -> list of fusion rebalance IDs seen for that
        # cluster (NOT a flat list shared by every cluster) -- see
        # monitor_fusion_guest_volumes's docstring for why: a single shared
        # list's [-1]/length-based lookups silently pick up another
        # cluster's rebalance ID whenever more than one cluster's rebalance
        # is being monitored (multi-tenant/multi-cluster runs).
        self.fusion_rebalances = dict()
        self.stop_run_event = threading.Event()

        # Fusion min_split_size / max_slots control-plane overrides (see
        # CapellaUtils.patch_fusion_config / internal support configs API).
        # Overriding min_split_size lets a rebalance split into far more
        # shards than the 50GB-per-shard default would allow for a modest
        # loaded dataset, so the number of guest-volume slots a couchbase
        # server (KV) node ends up with after volume transfer can be driven
        # up to the maxSlots cap (default 22 guest-volume slots per KV host)
        # without needing a huge dataset. Both default to None (no override,
        # stock 50GB/22-slot behaviour).
        self.fusion_min_split_size_mb = self.input.param("fusion_min_split_size_mb", None)
        self.fusion_max_slots_override = self.input.param("fusion_max_slots_override", None)
        # Off switch for the background dp-agent journal error scanner --
        # off by default, enable for runs where its periodic SSM polling
        # is needed.
        self.scan_dp_agent_logs = self.input.param("scan_dp_agent_logs", False)
        self.expected_max_guest_volume_slots = self.input.param(
            "expected_max_guest_volume_slots",
            self.fusion_max_slots_override if self.fusion_max_slots_override else 22)
        # Aggregate S3 download throttle (bytes/sec) for the accelerator-cli
        # downloader on accelerator nodes during S3 download/hydration
        # (Phase 5) -- distinct from the migration/hydration-to-KV-node
        # settings below. Same config endpoint as min_split_size/max_slots
        # (accelerator.download.rateLimit, see couchbase-cloud PR #54025,
        # AV-134867). 0/None (default) = unlimited, untouched.
        self.fusion_download_rate_limit = self.input.param("fusion_download_rate_limit", None)
        # Tenant accelerator vCPU limit (accelerator.vcpuLimit, CP default
        # 14000 -- AV-148509/AV-148511). Each fusion rebalance reserves
        # desired data nodes x maxSlots x 16 vCPUs for the whole deployment
        # and the CP defers a cluster's deployment in 5m steps while its
        # tenant has no headroom, so multiple clusters in one tenant
        # rebalance one at a time once their reservations add up past the
        # limit (e.g. 3 clusters at 27 nodes need 3 x 27 x 22 x 16 = 28512).
        # Set per cluster since the CP resolves it from each cluster's
        # config. None (default) = untouched.
        self.fusion_vcpu_limit = self.input.param("fusion_vcpu_limit", None)
        self.fusion_config_override_resources = list()
        # {cluster.id: {instance_id: max_guest_volume_count_seen}}
        self.peak_guest_volume_slot_counts = dict()

        # Global memcached settings (see couchbase-cloud
        # internal/clusters/settings/settings.go FusionNumUploaderThreads/
        # FusionSyncRateLimit) applied via FusionMonitorUtil's
        # set_memcached_global_setting/apply_settings_once_ready to speed up
        # the fusion S3 log-store upload/sync pipeline. Set to 0/None to
        # leave the cluster's default memcached settings untouched.
        self.fusion_num_uploader_threads = self.input.param("fusion_num_uploader_threads", 64)
        self.fusion_sync_rate_limit = self.input.param("fusion_sync_rate_limit", 300971520)

        # Fusion background-migration (post-rebalance CBS sync of guest-
        # volume/EBS data into the cluster's own storage -- see
        # couchbase-cloud internal/clusters/fusion/ACCELERATION.md phase 8)
        # throttle settings: FusionMigrationRateLimit (default ~75MB/s, see
        # internal/cb/cb.go ModifyFusionMigrationRateLimit) and its
        # thread-count sibling FusionNumMigratorThreads. Same
        # set_memcached_global_setting mechanism as the uploader/sync
        # settings above. Set to 0/None to leave defaults untouched.
        self.fusion_migration_rate_limit = self.input.param("fusion_migration_rate_limit", None)
        self.fusion_num_migrator_threads = self.input.param("fusion_num_migrator_threads", None)

        # Pending-upload backpressure threshold (bytes); None leaves default.
        self.fusion_max_pending_upload_bytes = self.input.param("fusion_max_pending_upload_bytes", None)

        # Remote DocLoader fleet (ASG) for the initial create load instead of
        # the single local DocLoader. One instance per cluster unless
        # loader_fleet_size overrides it (which also enables the fleet).
        self.use_loader_fleet = self.input.param("loader_fleet", False) or \
            bool(self.input.param("loader_fleet_size", 0))
        self.loader_fleet = None

    def tearDown(self):
        if hasattr(self, "stop_run_event"):
            self.stop_run_event.set()
        if hasattr(self, "fusion_config_override_resources"):
            self.cleanup_fusion_config_overrides()
        if hasattr(self, "_log_dcp_items_stop_event"):
            self._log_dcp_items_stop_event.set()
        if hasattr(self, "_log_store_stop_event"):
            self._log_store_stop_event.set()
        self.stop_run = True

        # Get CloudTrail instance if available
        cloudtrail = getattr(self, "cloudtrail", None)

        # Wait for CPU monitor threads
        cpu_monitor_threads = getattr(self, "cpu_monitor_threads", [])
        for thread in cpu_monitor_threads:
            try:
                thread.join()
            except Exception:
                pass  # Thread may already be stopped

        # Stop loader tasks
        loader_tasks = getattr(self, "loader_tasks", None) or []
        for task in loader_tasks:
            try:
                self.task_manager.stop_task(task)
            except Exception:
                pass  # Task may already be stopped

        if getattr(self, "loader_fleet", None):
            self.loader_fleet.teardown()

        # Stop all loader tasks and clean up cloudtrail
        if cloudtrail:
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    for bucket in cluster.buckets:                    
                        # Teardown cloudtrail if configured
                        try:
                            cloudtrail.teardown_cloudtrail_delete_logging(
                                trail_name=f"fusion_log_store_deletion_logs_{cluster.id}_{bucket.name}",
                                target_bucket="fusion-accesslogs-ritesh-agarwal",
                                log_prefix=f"s3-object-deletes/{cluster.id}/{bucket.name}"
                            )
                        except Exception as e:
                            self.log.warning(
                                f"Skipping CloudTrail teardown for cluster {cluster.id}, bucket {bucket.name}: {e}"
                            )

        BaseTestCase.tearDown(self)

    def _aws_creds_for_tenant(self, tenant):
        """
        Return (access_key, secret_key, session_token, iam) for `tenant`.

        Falls back to the global self.aws_* creds resolved in setUp when the
        tenant has no account_id set (single-account default). Otherwise
        assumes the per-tenant role once and caches the result by account_id,
        so tenants sharing an account_id share one assumed-role session.
        """
        account_id = getattr(tenant, "account_id", None)
        if not account_id:
            return (self.aws_access_key, self.aws_secret_key,
                    self.aws_session_token, self.aws_iam)
        if account_id not in self._tenant_aws_creds_cache:
            self._tenant_aws_creds_cache[account_id] = resolve_fusion_aws_credentials(
                self.input, region=self.aws_region, account_id=account_id)
        return self._tenant_aws_creds_cache[account_id]

    def _fusion_aws_util_for_tenant(self, tenant):
        """Return the FusionAWSUtil to use for `tenant` (global default or a
        cached per-account_id one — see setUp for the caching rationale)."""
        account_id = getattr(tenant, "account_id", None)
        if not account_id:
            return self.fusion_aws_util
        if account_id not in self._tenant_aws_util_cache:
            access_key, secret_key, session_token, iam = self._aws_creds_for_tenant(tenant)
            boto3_session = iam.get_boto3_session(region=self.aws_region) if iam else None
            self._tenant_aws_util_cache[account_id] = FusionAWSUtil(
                access_key, secret_key, session_token=session_token,
                region=self.aws_region, boto3_session=boto3_session)
        return self._tenant_aws_util_cache[account_id]

    def _fusion_monitor_for_tenant(self, tenant):
        """Return the FusionMonitorUtil to use for `tenant` (global default or
        a cached per-account_id one — see setUp for the caching rationale)."""
        account_id = getattr(tenant, "account_id", None)
        if not account_id:
            return self.fusion_monitor
        if account_id not in self._tenant_fusion_monitor_cache:
            self._tenant_fusion_monitor_cache[account_id] = FusionMonitorUtil(
                self.log, self._fusion_aws_util_for_tenant(tenant),
                num_vbuckets=self.input.param("numVBuckets", 128))
        return self._tenant_fusion_monitor_cache[account_id]

    def _cp_monitor_for_tenant(self, tenant):
        """Return the FusionCPResourceMonitor to use for `tenant` (global
        default or a cached per-account_id one — see setUp for the caching
        rationale)."""
        account_id = getattr(tenant, "account_id", None)
        if not account_id:
            return self.cp_monitor
        if account_id not in self._tenant_cp_monitor_cache:
            self._tenant_cp_monitor_cache[account_id] = FusionCPResourceMonitor(
                self.log, self._fusion_aws_util_for_tenant(tenant))
        return self._tenant_cp_monitor_cache[account_id]

    def get_hostname_public_ip_mapping(self, cluster, suppress_log=False, tenant=None):
        """Get hostname to public IP mapping for cluster nodes using fusion monitor.

        `tenant` is optional (defaults to the global fusion_monitor) so
        existing single-tenant callers (e.g. FusionBackupRestoreVolumeTest)
        keep working unchanged; pass it when called from within a
        `for tenant in self.tenants` loop to route through that tenant's
        AWS account.
        """
        self._fusion_monitor_for_tenant(tenant).get_hostname_public_ip_mapping(cluster, suppress_log)

    def check_asg_cleanup_after_rebalance(self):
        """Check if ASG cleanup is running for all clusters, grouped by
        tenant so each tenant's clusters are checked via that tenant's own
        AWS account/session."""
        for tenant in self.tenants:
            self._cp_monitor_for_tenant(tenant).check_asg_cleanup_after_rebalance(tenant.clusters)

    def apply_fusion_cp_settings(self, tenant, cluster):
        """
        Apply fusion_min_split_size_mb/fusion_max_slots_override/
        fusion_download_rate_limit/fusion_vcpu_limit via the CP config API.
        Per-cluster resource setting, not per-node -- applied once per cluster ever
        (guarded via self.fusion_config_override_resources), safe to call
        repeatedly across restores/clones.
        """
        if (self.fusion_min_split_size_mb is None
                and self.fusion_max_slots_override is None
                and self.fusion_download_rate_limit is None
                and self.fusion_vcpu_limit is None):
            return
        already_applied = any(
            cid == cluster.id for _, cid, _ in self.fusion_config_override_resources)
        if already_applied:
            return
        min_split_size_bytes = (
            int(self.fusion_min_split_size_mb) * 1024 * 1024
            if self.fusion_min_split_size_mb is not None else None)
        # max_slots is sent explicitly (defaulting to 22, the documented
        # server-side default -- see couchbase-cloud
        # internal/clusters/fusion/accelerator/accelerator.go maxSlots)
        # whenever any override is active, so the applied config always
        # matches expected_max_guest_volume_slots's own default instead of
        # silently relying on the server to fall back to the same value.
        max_slots = (
            self.fusion_max_slots_override
            if self.fusion_max_slots_override is not None else 22)
        original_config = CapellaAPI.get_fusion_config(self.pod, tenant, cluster.id)
        self.log.info(
            f"Overriding fusion config for cluster {cluster.id} "
            f"(pre-override config: {original_config}): "
            f"min_split_size={min_split_size_bytes} bytes, "
            f"max_slots={max_slots}, "
            f"download_rate_limit={self.fusion_download_rate_limit}, "
            f"vcpu_limit={self.fusion_vcpu_limit}")
        if original_config is None:
            # PATCH merges into an existing config and 500s if the
            # resource has none yet (confirmed against a live cluster) --
            # PUT unconditionally creates it, so it's the only safe choice
            # for this resource's first-ever fusion config.
            CapellaAPI.set_fusion_config(
                self.pod, tenant, cluster.id,
                min_split_size=min_split_size_bytes,
                max_slots=max_slots,
                download_rate_limit=self.fusion_download_rate_limit,
                vcpu_limit=self.fusion_vcpu_limit)
        else:
            CapellaAPI.patch_fusion_config(
                self.pod, tenant, cluster.id,
                min_split_size=min_split_size_bytes,
                max_slots=max_slots,
                download_rate_limit=self.fusion_download_rate_limit,
                vcpu_limit=self.fusion_vcpu_limit)
        self.fusion_config_override_resources.append((tenant, cluster.id, original_config))

        applied_config = CapellaAPI.get_fusion_config(self.pod, tenant, cluster.id)
        self.log.info(
            f"Confirmed fusion config for cluster {cluster.id} "
            f"after override: {applied_config}")
        manifest = applied_config.get("manifest", {})
        accelerator = applied_config.get("accelerator", {})
        if min_split_size_bytes is not None:
            self.assertEqual(
                manifest.get("minSplitSize"), min_split_size_bytes,
                f"Fusion config min_split_size not applied for cluster "
                f"{cluster.id}: expected {min_split_size_bytes}, "
                f"got {manifest.get('minSplitSize')} ({applied_config})")
        self.assertEqual(
            manifest.get("maxSlots"), max_slots,
            f"Fusion config max_slots not applied for cluster "
            f"{cluster.id}: expected {max_slots}, "
            f"got {manifest.get('maxSlots')} ({applied_config})")
        if self.fusion_download_rate_limit is not None:
            self.assertEqual(
                accelerator.get("download", {}).get("rateLimit"),
                self.fusion_download_rate_limit,
                f"Fusion config download_rate_limit not applied for cluster "
                f"{cluster.id}: expected {self.fusion_download_rate_limit}, "
                f"got {accelerator.get('download', {}).get('rateLimit')} "
                f"({applied_config})")
        if self.fusion_vcpu_limit is not None:
            self.assertEqual(
                accelerator.get("vcpuLimit"), self.fusion_vcpu_limit,
                f"Fusion config vcpu_limit not applied for cluster "
                f"{cluster.id}: expected {self.fusion_vcpu_limit}, "
                f"got {accelerator.get('vcpuLimit')} ({applied_config})")

    def apply_fusion_memcached_settings(self, tenant, cluster, wait_for_new_instances=False,
                                         old_instance_ids=None):
        """
        Apply fusion_num_uploader_threads/fusion_sync_rate_limit/
        fusion_migration_rate_limit/fusion_num_migrator_threads/
        fusion_max_pending_upload_bytes directly on memcached. Per-node,
        so unlike apply_fusion_cp_settings it must be re-run after every
        restore/clone (wait_for_new_instances=True waits for the new
        instances first, via apply_settings_once_ready).
        """
        settings = {
            "fusion_num_uploader_threads": self.fusion_num_uploader_threads,
            "fusion_sync_rate_limit": self.fusion_sync_rate_limit,
            "fusion_migration_rate_limit": self.fusion_migration_rate_limit,
            "fusion_num_migrator_threads": self.fusion_num_migrator_threads,
            "fusion_max_pending_upload_bytes": self.fusion_max_pending_upload_bytes,
        }
        settings = {k: v for k, v in settings.items() if v is not None}
        if not settings:
            return
        fusion_monitor = self._fusion_monitor_for_tenant(tenant)
        if wait_for_new_instances:
            fusion_monitor.apply_settings_once_ready(
                cluster, settings, old_instance_ids=old_instance_ids)
        else:
            for key, value in settings.items():
                fusion_monitor.set_memcached_global_setting(cluster, key, value)

    def cleanup_fusion_config_overrides(self):
        """
        Revert fusion config overrides applied by apply_fusion_cp_settings,
        restoring each resource's exact pre-override config (captured there)
        via a raw PUT -- rather than deleting the config outright, which
        would leave the resource with no config at all (and PATCH 500s, not
        404s, against a resource with no config -- confirmed against a live
        cluster, see build 843).

        If a resource had no config before our override (original_config is
        None), it's left as-is: nothing to restore, and deleting isn't an
        option here either.
        """
        for tenant, resource_id, original_config in self.fusion_config_override_resources:
            if original_config is None:
                self.log.info(
                    f"No pre-override fusion config existed for resource "
                    f"{resource_id}; leaving the applied override in place")
                continue
            try:
                CapellaAPI.set_fusion_config_raw(self.pod, tenant, resource_id, original_config)
                self.log.info(
                    f"Restored pre-override fusion config for resource "
                    f"{resource_id}: {original_config}")
            except Exception as e:
                self.log.warning(
                    f"Failed to restore fusion config for resource {resource_id}: {e}")
        self.fusion_config_override_resources = list()

    def assert_max_guest_volume_slots_reached(self, cluster):
        """
        Assert that at least one couchbase server (KV) node for `cluster`
        reached the expected guest-volume slot count
        (self.expected_max_guest_volume_slots, default 22 -- the maxSlots
        cap) during the rebalance(s) tracked so far by
        FusionCPResourceMonitor.track_peak_guest_volumes_per_instance.

        Guest volumes start attached to a transient fusion accelerator
        instance during S3 download/hydration, then get reattached to the
        target KV node during volume transfer -- the maxSlots cap is a
        per-KV-host limit, so it's the KV node's peak that matters here, not
        any accelerator instance's.

        No-op unless a fusion min_split_size/max_slots override is active for
        this run, since without the override a modest loaded dataset would
        not be expected to reach the cap.
        """
        if self.fusion_min_split_size_mb is None and self.fusion_max_slots_override is None:
            return
        peak_counts = self.peak_guest_volume_slot_counts.get(cluster.id, {})
        observed_max = max(peak_counts.values()) if peak_counts else 0
        self.log.info(
            f"Peak guest-volume slots per instance for cluster {cluster.id}: {peak_counts}")
        self.assertGreaterEqual(
            observed_max, self.expected_max_guest_volume_slots,
            f"Expected a couchbase server node on cluster {cluster.id} to reach "
            f"{self.expected_max_guest_volume_slots} guest-volume slots after "
            f"the fusion min_split_size/max_slots override, but observed max "
            f"was {observed_max}. Peaks by instance: {peak_counts}")

    def monitor_cluster_status(self, tenant, cluster, rebalance_task, cost_tracker=None):
        """Monitor fusion cluster status during rebalance.

        :param cost_tracker: optional fusion_cost_monitor.AcceleratorCostTracker,
            passed through to monitor_cluster_accelerator_instances() to
            capture accelerator instance lifetimes for later AWS cost
            estimation. None (default) preserves prior behavior exactly.
        """
        import threading
        self.log.info(f"Monitoring cluster status for cluster {cluster.id}")
        rebalance_start_time = datetime.now()
        # Prefer the timestamp RebalanceTaskCapella captured right before it
        # fired the CP request -- capturing our own datetime.now() here would
        # be after CP already created its deployment-job record, and
        # wait_for_deployment_job's createdAt >= since_time filter would then
        # permanently exclude that job (see AV triage on build 825).
        rebalance_start_time_utc = getattr(rebalance_task, "since_time", None) or datetime.now(timezone.utc)
        self.log.info(f"Rebalance start time (scaling): {rebalance_start_time.strftime('%Y-%m-%d %H:%M:%S')} for cluster {cluster.id}")
        threads = []
        result = {}

        # Wait for rebalance task completion
        thread = threading.Thread(
            target=lambda res, task: res.update({"monitor_rebalance_complete": self.wait_for_rebalances([task], timeout=self.rebalance_timeout)}),
            args=(result, rebalance_task), daemon=True)
        thread.start()
        threads.append(thread)

        # Poll the CP's own deployment-jobs status/errors for the job driving
        # this rebalance, so a stuck/failed CP job (e.g. "maximum volume
        # slots already used up", "request canceled" reading accelerator
        # nodes) surfaces immediately with its exact per-attempt error trail,
        # instead of only being discoverable after the fact via Datadog once
        # the generic rebalance timeout above has already elapsed.
        cp_monitor = self._cp_monitor_for_tenant(tenant)
        deployment_job_thread = threading.Thread(
            target=lambda res, clus: res.update({"deployment_job_success": cp_monitor.wait_for_deployment_job(
                self.pod, tenant, clus, rebalance_start_time_utc, timeout=self.rebalance_timeout,
                max_job_attempts=self.deploy_job_max_attempts)}),
            args=(result, cluster), daemon=True)
        deployment_job_thread.start()
        threads.append(deployment_job_thread)

        # Monitor accelerator instances
        accelerator_thread = threading.Thread(
            target=lambda res, clus: res.update({"monitor_cluster_accelerator_intances_complete": cp_monitor.monitor_cluster_accelerator_instances(clus, rebalance_task, self.fusion_rebalances, timeout=self.fusion_infra_timeout, cost_tracker=cost_tracker)}),
            args=(result, cluster), daemon=True)
        accelerator_thread.start()
        accelerator_thread.join()
        self.assertTrue(result.get("monitor_cluster_accelerator_intances_complete", False),
                       f"monitor_cluster_accelerator_intances failed for cluster {cluster.id}")

        self.wait_for_hydration_complete = self.input.param("wait_for_hydration_complete", True)
        self.hydration_time = self.input.param("hydration_time", 6400)

        # Monitor fusion guest volumes
        thread = threading.Thread(
            target=lambda res, clus: res.update(
                {"monitor_fusion_guest_volumes_complete": cp_monitor.monitor_fusion_guest_volumes(
                    tenant, clus, rebalance_task, self._fusion_monitor_for_tenant(tenant), self.fusion_rebalances,
                    self.wait_for_hydration_complete, timeout=self.gv_launch_timeout, find_master_func=self.find_master)}),
            args=(result, cluster), daemon=True)
        thread.start()
        threads.append(thread)

        for thread in threads:
            thread.join()
        self.assertTrue(result.get("monitor_fusion_guest_volumes_complete", False),
                       f"monitor_fusion_guest_volumes failed for cluster {cluster.id}")
        self.assertTrue(result.get("deployment_job_success", False),
                       f"CP deployment job failed for cluster {cluster.id} -- "
                       f"see per-attempt errors logged above")

        rebalance_end_time = datetime.now()
        elapsed_s = (rebalance_end_time - rebalance_start_time).total_seconds()
        elapsed_str = f"{int(elapsed_s // 60)}m {elapsed_s % 60:.1f}s" if elapsed_s >= 60 else f"{elapsed_s:.1f}s"
        self.log.info(
            f"Fusion rebalance completed for cluster {cluster.id}: "
            f"start={rebalance_start_time.strftime('%Y-%m-%d %H:%M:%S')}, "
            f"end={rebalance_end_time.strftime('%Y-%m-%d %H:%M:%S')}, "
            f"total={elapsed_str}"
        )

    def monitor_cluster_status_batch(self, rebalance_tasks, cost_tracker_map=None):
        """Run monitor_cluster_status() + get_fusion_uploader_map() for a batch
        of rebalance tasks concurrently, one thread per task, instead of
        sequentially.

        monitor_cluster_status() already blocks until a single cluster's
        rebalance is fully monitored (accelerator instances, guest volumes,
        deployment job, rebalance completion). Calling it in a plain `for
        rebalance_task in rebalance_tasks:` loop -- the previous pattern at
        every one of this method's call sites -- means that in a multi-tenant
        run, every cluster after the first sits completely unmonitored (no
        fusion accelerator/guest-volume polling at all, since that polling
        lives inside monitor_cluster_status) until every earlier cluster's
        rebalance has finished. Running one thread per task instead lets all
        of a batch's clusters be monitored in parallel, matching how their
        rebalances were already dispatched (async_rebalance_capella) in
        parallel.

        Safe to do now that self.fusion_rebalances is keyed per cluster.id
        (not one flat list shared across every cluster) -- see
        monitor_cluster_status's internals and monitor_fusion_guest_volumes's
        docstring in fusion_cp_resource_monitor.py.

        :param rebalance_tasks: list of rebalance task objects, one per cluster
        :param cost_tracker_map: optional dict of rebalance_task -> AcceleratorCostTracker,
            forwarded per-task to monitor_cluster_status()
        """
        errors = []
        errors_lock = threading.Lock()

        def _monitor_one(rebalance_task):
            try:
                cost_tracker = (cost_tracker_map or {}).get(rebalance_task)
                self.monitor_cluster_status(
                    rebalance_task.tenant, rebalance_task.cluster, rebalance_task,
                    cost_tracker=cost_tracker)
                self._fusion_monitor_for_tenant(rebalance_task.tenant).get_fusion_uploader_map(
                    rebalance_task.tenant, rebalance_task.cluster, self.find_master)
            except Exception as e:
                with errors_lock:
                    errors.append((rebalance_task.cluster.id, e))

        threads = [
            threading.Thread(target=_monitor_one, args=(rebalance_task,), daemon=True)
            for rebalance_task in rebalance_tasks
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        if errors:
            summary = "; ".join(f"cluster={cid}: {err}" for cid, err in errors)
            self.fail(
                f"monitor_cluster_status failed for {len(errors)}/{len(rebalance_tasks)} "
                f"cluster(s) in batch: {summary}")

    def check_ebs_cleanup_for_cluster(self, cluster, tenant=None):
        """Check EBS cleanup for a specific cluster.

        `tenant` is optional (defaults to the global cp_monitor) so existing
        single-tenant callers (e.g. FusionBackupRestoreVolumeTest,
        FusionBillingVolumeTest) keep working unchanged; pass it when called
        from within a `for tenant in self.tenants` loop to route through that
        tenant's AWS account.
        """
        return self._cp_monitor_for_tenant(tenant).monitor_ebs_cleanup(
            cluster, self.stop_run_event, timeout=self.hydration_timeout)

    def scan_memcahced_logs(self, cluster, tenant=None):
        """Scan memcached logs for errors on the given cluster.

        `tenant` is optional (defaults to the global cp_monitor) — see
        check_ebs_cleanup_for_cluster's docstring for why.
        """
        errors_found = self._cp_monitor_for_tenant(tenant).scan_memcached_logs_for_errors(cluster)
        self.assertFalse(errors_found, f"Errors found in memcached logs on cluster {cluster.id}")

    def parse_accelerator_logs_for_clusters(self, clusters, tenant=None):
        """Parse accelerator logs for all clusters.

        `tenant` is optional (defaults to the global cp_monitor/creds) — see
        check_ebs_cleanup_for_cluster's docstring for why. All of `clusters`
        must belong to the same tenant/AWS account when `tenant` is given.
        """
        # This shells out to a script rather than using a boto3 client, so it
        # can't benefit from the auto-refreshing boto3.Session — fetch fresh
        # (refreshed-if-expiring) creds right before use instead, in case the
        # ones cached at setUp time have since expired.
        access_key, secret_key, session_token, iam = self._aws_creds_for_tenant(tenant)
        if iam:
            creds = iam.get_credentials()
            access_key, secret_key, session_token = (
                creds["AccessKeyId"], creds["SecretAccessKey"], creds["SessionToken"])
        self._cp_monitor_for_tenant(tenant).parse_accelerator_logs(
            clusters, self.fusion_rebalances, access_key, secret_key,
            self.aws_region, session_token=session_token)

    def start_loader_fleet(self):
        """Launch the DocLoader ASG in the background (see docloader_fleet);
        instance boot overlaps with fusion enable and bucket creation."""
        session = self.aws_boto3_session or boto3.Session(
            aws_access_key_id=self.aws_access_key,
            aws_secret_access_key=self.aws_secret_key,
            aws_session_token=self.aws_session_token, region_name=self.aws_region)
        self.loader_fleet = FleetDataLoader.from_test_input(
            self.input, self.log, region=self.aws_region,
            boto3_session=session,
            size=sum(len(tenant.clusters) for tenant in self.tenants)).start()

    def initial_setup(self):
        if self.use_loader_fleet and not self.skip_init:
            self.start_loader_fleet()

        # Enable fusion using Capella API
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                fusion_monitor = self._fusion_monitor_for_tenant(tenant)
                fusion_monitor.set_admin_credentials(cluster)
                status, fusion_state = FusionRestAPI(cluster.master).get_fusion_status()
                self.log.info(f"Fusion state for cluster {cluster.id}: {fusion_state}")
                if status and fusion_state.get('state') == "enabled":
                    self.log.info(f"Fusion is already enabled for cluster {cluster.id}")
                    continue
                resp = CapellaAPI.enable_fusion(self.pod, tenant, cluster.id)
                self.log.info(f"Enable Fusion response for cluster {cluster.id}: {resp.status_code}")
                self.assertTrue(resp.status_code == 200, f"Failed to enable Fusion on cluster {cluster.id}: {resp.status_code}")
                fusion_monitor.wait_for_fusion_status(cluster, state="enabled")
                self.get_hostname_public_ip_mapping(cluster, tenant=tenant)

        # Apply configured fusion_* overrides before any rebalance runs.
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                self.apply_fusion_cp_settings(tenant, cluster)
                self.apply_fusion_memcached_settings(tenant, cluster)

        self.cpu_monitor_threads = list()
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                cpu_monitor = threading.Thread(target=self.print_cluster_cpu_ram,
                                               kwargs={"cluster": cluster}, daemon=True)
                cpu_monitor.start()

        if self.val_type == "Hotel":
            self.load_defn.append(Hotel)
        elif self.val_type == "siftBigANN":
            self.load_defn.append(siftBigANN)
        elif self.val_type == "Nimbus":
            self.load_defn.append(nimbus)
        else:
            self.load_defn.append(default)

        #######################################################################
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                if not self.skip_init:
                    self.create_buckets(self.pod, tenant, cluster)
                    self.sleep(60, "wait for s3 uri to be created")
                else:
                    for i, bucket in enumerate(cluster.buckets):
                        bucket.loadDefn = self.load_defn[i % len(self.load_defn)]
                        num_clients = self.input.param("clients_per_db",
                                                       min(5, bucket.loadDefn.get("collections")))
                        SiriusCouchbaseLoader.create_clients_in_pool(
                            cluster.master, cluster.master.rest_username,
                            cluster.master.rest_password,
                            bucket.name, req_clients=num_clients)
                        self.create_sdk_client_pool(cluster, [bucket],
                                                    num_clients)
                        for scope in bucket.scopes.keys():
                            if scope == CbServer.system_scope:
                                continue
                            if bucket.loadDefn.get("collections") > 0:
                                self.collection_prefix = self.input.param("collection_prefix",
                                                                          "VolumeCollection")

                                for i in range(bucket.loadDefn.get("collections")):
                                    collection_name = self.collection_prefix + str(i)
                                    collection_spec = {"name": collection_name}
                                    CollectionUtils.create_collection_object(bucket, scope, collection_spec)

        for tenant in self.tenants:
            for cluster in tenant.xdcr_clusters:
                if not self.skip_init:
                    self.create_buckets(self.pod, tenant, cluster, sdk_init=False)
        self.skip_read_on_error = True
        self.suppress_error_table = True

        try:
            self.cloudtrail = CloudTrailSetup(self.aws_access_key, self.aws_secret_key,
                                              session=self.aws_session_token,
                                              region=self.aws_region,
                                              boto3_session=self.aws_boto3_session)
        except Exception as e:
            self.cloudtrail = None
            self.log.warning(f"CloudTrail client initialization failed; continuing without CloudTrail checks: {e}")

        if self.cloudtrail:
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    for bucket in cluster.buckets:
                        try:
                            uri = self._fusion_monitor_for_tenant(tenant).get_fusion_s3_uri(cluster, bucket.name)
                            if uri:
                                uri = uri.split("?")[0] if uri else None
                            if not uri or len(uri.split("/")) < 3:
                                self.log.warning(
                                    f"Skipping CloudTrail setup for cluster {cluster.id}, bucket {bucket.name}: invalid fusion S3 URI"
                                )
                                continue

                            trail_name = f"fusion_log_store_deletion_logs_{cluster.id}_{bucket.name}"
                            log_prefix = f"s3-object-deletes/{cluster.id}/{bucket.name}"
                            self.cloudtrail.setup_cloudtrail_delete_obj_s3_logging(
                                source_bucket=uri.split("/")[2],
                                target_bucket="fusion-accesslogs-ritesh-agarwal",
                                trail_name=trail_name,
                                log_prefix=log_prefix
                            )
                            self.cloudtrail_targets.append((trail_name, log_prefix))
                        except Exception as e:
                            self.log.warning(
                                f"CloudTrail setup failed for cluster {cluster.id}, bucket {bucket.name}; continuing test: {e}"
                            )

        # Initialize fusion uploader maps on clusters
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                cluster.fusion_uploader_dict = dict()
                cluster.fusion_vb_uploader_map = dict()
                for bucket in cluster.buckets:
                    cluster.fusion_uploader_dict[bucket.name] = dict()
                    cluster.fusion_vb_uploader_map[bucket.name] = dict()

        # Get fusion uploader maps for all clusters
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                self._fusion_monitor_for_tenant(tenant).get_fusion_uploader_map(tenant, cluster, self.find_master)
        '''
        Create sequential: 0 - 10M
        Final Docs = 10M (0-10M, 10M seq items)
        '''
        tasks = list()
        self.PrintStep("Step 2: Create %s items: %s" % (self.num_items, self.key_type))
        i = 0
        if self.loader_fleet:
            try:
                self.loader_fleet.load_initial_data(
                    [cluster for tenant in self.tenants for cluster in tenant.clusters])
            finally:
                # Nothing after the initial load uses the fleet: release its
                # instances now instead of leaving them idle for the rest of
                # the (many-hour) run. tearDown() calls teardown() again as a
                # safety net; it is a no-op once this one has succeeded.
                self.loader_fleet.teardown()
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                if self.loader_fleet:
                    if self.xdcr_remote_clusters > 0:
                        self.drXDCR.set_up_replication(tenant, source_cluster=cluster, destination_cluster=tenant.xdcr_clusters[i],
                                        source_bucket=cluster.buckets[0].name,
                                        destination_bucket=tenant.xdcr_clusters[i].buckets[0].name,)
                elif not self.skip_init:
                    cluster_tasks = JavaDocLoaderUtils.load_data(cluster=cluster,
                                        buckets=cluster.buckets,
                                        overRidePattern={"create": 100, "read": 0, "update": 0, "delete": 0, "expiry": 0},
                                        validate_data=False,
                                        wait_for_stats=False,
                                        wait_for_load=False)
                    tasks.append((cluster, cluster_tasks))
                    if self.xdcr_remote_clusters > 0:
                        self.drXDCR.set_up_replication(tenant, source_cluster=cluster, destination_cluster=tenant.xdcr_clusters[i],
                                        source_bucket=cluster.buckets[0].name,
                                        destination_bucket=tenant.xdcr_clusters[i].buckets[0].name,)
        for cluster, cluster_tasks in tasks:
            JavaDocLoaderUtils.wait_for_doc_load_completion(cluster, cluster_tasks, wait_for_stats=False)

        i = 0
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                if cluster in tenant.xdcr_clusters:
                    self.drXDCR.set_up_replication(tenant, source_cluster=cluster, destination_cluster=tenant.xdcr_clusters[i],
                                                   source_bucket=cluster.buckets[0].name,
                                                   destination_bucket=tenant.xdcr_clusters[i].buckets[0].name,)
                    i += 1

        self.mutation_perc = self.input.param("mutation_perc", 100)
        self.tasks = list()
        # for tenant in self.tenants:
        #     for cluster in tenant.clusters:
        #         self.data_validation(cluster)
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                self.mutations = self.input.param("mutations", True)
                self.mutation_th = threading.Thread(target=self.normal_mutations,
                                                    kwargs={"cluster": cluster}, daemon=True)
                self.mutation_th.start()

        self.sleep(self.steady_state_workload_sleep, "Sleep for {self.steady_state_workload_sleep} seconds to allow the mutations to complete")
        upgrade = self.input.capella.get("upgrade_image")
        if upgrade:
            config = {
                "token": self.input.capella.get("override_key"),
                "image": self.input.capella.get("upgrade_image"),
                "server": self.input.capella.get("upgrade_server_version"),
                "releaseID": self.input.capella.get("upgrade_release_id")
                }
            rebalance_tasks = list()
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    rebalance_task = self.task.async_upgrade_capella_prov(
                        self.pod, tenant, cluster, config, timeout=24*60*60)
                    rebalance_tasks.append(rebalance_task)
            self.wait_for_rebalances(rebalance_tasks, rebl_poll_interval=10, timeout=3600)

    def test_cluster_on_off(self):
        if self.turn_cluster_off:
            for tenant in self.tenants:
                for cluster in tenant.clusters:  
                    drClusterOnOff = DoctorHostedOnOff(self.pod, tenant, cluster)
                    cluster_off_result = drClusterOnOff.turn_off_cluster(timeout=1200)
                    self.assertTrue(cluster_off_result, "Failed to turn off cluster")
                    self.sleep(200, "Wait before turning cluster on")
                    cluster_on_result = drClusterOnOff.turn_on_cluster(timeout=1800)
                    self.assertTrue(cluster_on_result, "Failed to turn on cluster")
                    self.sleep(60, "Wait after cluster is turned on")

    def restore_from_backup(self):
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                for bucket in cluster.buckets:
                    list_backups = self.drBackupRestore.list_all_backups(tenant, cluster, bucket).json()
                    backups_on_bucket = list_backups['backups']['data']
                    if not backups_on_bucket:
                        self.fail("No backups have been taken on bucket {}".format(bucket.name))
                    else:
                        for count, item in enumerate(backups_on_bucket):
                            self.log.debug("========= Backup number {} ==========".format(count))
                            self.log.debug("Backup debug info:{}".format(item['data']))
                    CapellaAPI.flush_bucket(self.pod, tenant, cluster, bucket.name)
                    time.sleep(120)
                    self.drBackupRestore.restore_from_backup(tenant, cluster, bucket, timeout=self.restore_timeout)
                    time.sleep(60)
                    rest = RestConnection(cluster.master)
                    bucket_info = rest.get_bucket_details(bucket_name=bucket.name)
                    first_bucket = cluster.buckets[0] if cluster.buckets else None
                    item_count = (first_bucket.loadDefn.get("num_items") if first_bucket else 0) * bucket.loadDefn.get("collections")
                    if bucket_info and bucket_info['basicStats']['itemCount'] == item_count:
                        self.log.info("Post restore item count on the bucket is {}".format(item_count))

    def log_rebalance_report(self):
        """Fetch and log NS Server rebalance report for all clusters."""
        for tenant in self.tenants:
            fusion_monitor = self._fusion_monitor_for_tenant(tenant)
            for cluster in tenant.clusters:
                fusion_monitor.log_rebalance_report(cluster)

    def parse_accelerator_logs(self):
        """Parse accelerator logs for all clusters using control plane
        monitor, grouped per tenant so each tenant's clusters are parsed
        against their own AWS account's accelerator log store."""
        for tenant in self.tenants:
            self.parse_accelerator_logs_for_clusters(tenant.clusters, tenant=tenant)

    def log_fusion_log_store_data_size(self):
        """Log fusion log store data size for all clusters and buckets using
        fusion monitor, grouped per tenant."""
        for tenant in self.tenants:
            self._fusion_monitor_for_tenant(tenant).log_fusion_log_store_data_size(tenant.clusters)

    def log_fusion_pending_bytes(self):
        """Log fusion pending bytes for all clusters using fusion monitor."""
        for tenant in self.tenants:
            self._fusion_monitor_for_tenant(tenant).log_fusion_pending_bytes(tenant, tenant.clusters, self.find_master)

    def log_fusion_dcp_items_remaining(self):
        """Log DCP items remaining for all clusters using fusion monitor,
        grouped per tenant."""
        self._log_dcp_items_stop_event = threading.Event()
        # Absolute cap only guards against a missed stop signal -- tearDown
        # sets _log_dcp_items_stop_event. The old fixed 2h cap was shorter
        # than a full test_volume_peak_accelerators run (~2.5h at 594
        # accelerators), so it stopped before the last replace cycle and
        # left no post-test DCP drain sample (fusion_cloud_volume_vibhav #16).
        max_runtime = int(self.input.param("dcp_check_max_runtime", 8 * 3600))
        deadline = time.time() + max_runtime
        while not self._log_dcp_items_stop_event.is_set():
            if time.time() > deadline:
                self.log.warning(
                    f"log_fusion_dcp_items_remaining: absolute timeout "
                    f"({max_runtime}s, dcp_check_max_runtime) reached, "
                    f"stopping loop")
                break
            for tenant in self.tenants:
                self._fusion_monitor_for_tenant(tenant).log_fusion_dcp_items_remaining(tenant.clusters)
            self._log_dcp_items_stop_event.wait(300)  # Wait for 5 minutes before next

    def _start_initial_load_monitors(self):
        """Background monitors that run only while initial_setup() loads data:
        log-store size / pending-bytes (5m), DCP items remaining (5m) and
        per-bucket ops/s (1m). Stopped by run_initial_setup_with_monitors()
        except the DCP thread, which runs until tearDown or its 2h cap."""
        self._log_store_stop_event = threading.Event()

        def _log_store_monitor():
            while not self._log_store_stop_event.is_set():
                self.log_fusion_log_store_data_size()
                self.log_fusion_pending_bytes()
                # Avoid tight loop
                self._log_store_stop_event.wait(300)  # Wait for 5 minutes before next cbstats run

        self._log_store_thread = threading.Thread(
            target=_log_store_monitor, name="log-store-monitor", daemon=True
        )
        self._log_store_thread.start()

        self.dcp_check_thread = threading.Thread(
            target=self.log_fusion_dcp_items_remaining,
            name="dcp-check-thread",
            daemon=True
        )
        self.dcp_check_thread.start()

        self._init_ops_stop_event = threading.Event()

        def _init_ops_rate_monitor():
            while not self._init_ops_stop_event.is_set():
                for tenant in self.tenants:
                    for cluster in tenant.clusters:
                        try:
                            rest = RestConnection(cluster.master)
                            for bucket in cluster.buckets:
                                info = rest.get_bucket_details(bucket_name=bucket.name)
                                ops = info.get("basicStats", {}).get("opsPerSec", 0) if info else 0
                                self.log.info(
                                    f"[init-load] cluster={cluster.id} "
                                    f"bucket={bucket.name} ops/s={ops:.1f}"
                                )
                        except Exception as e:
                            self.log.warning(f"[init-load] ops rate fetch failed: {e}")
                self._init_ops_stop_event.wait(60)

        self._init_ops_thread = threading.Thread(
            target=_init_ops_rate_monitor, name="init-ops-rate-monitor", daemon=True
        )
        self._init_ops_thread.start()

    def run_initial_setup_with_monitors(self):
        """initial_setup() (fusion enable, buckets, initial load, steady-state
        mutations) wrapped in the initial-load monitors."""
        self._start_initial_load_monitors()
        self.initial_setup()
        self._log_store_stop_event.set()
        self._init_ops_stop_event.set()

    def start_fusion_resource_monitors(self):
        """Per-cluster background monitors that run for the rest of the test
        (until stop_run_event): guest-volume EBS deletion, available volumes
        per fusion rebalance, peak guest-volume slots (only with a
        min_split_size/max_slots override) and, if scan_dp_agent_logs, one
        dp-agent journal scanner per tenant."""
        ebs_cleanup_threads = list()
        ebs_available_threads = list()
        for tenant in self.tenants:
            cp_monitor = self._cp_monitor_for_tenant(tenant)
            fusion_monitor = self._fusion_monitor_for_tenant(tenant)
            for cluster in tenant.clusters:
                ebs_cleanup_thread = threading.Thread(
                    target=cp_monitor.check_ebs_guest_vol_deletion,
                    kwargs={"tenant": tenant, "cluster": cluster, "fusion_monitor_util": fusion_monitor, "stop_run_event": self.stop_run_event, "find_master_func": self.find_master},
                    daemon=True)
                ebs_cleanup_thread.start()
                ebs_cleanup_threads.append(ebs_cleanup_thread)

                ebs_available_thread = threading.Thread(
                    target=cp_monitor.monitor_available_volumes_by_fusion_rebalance,
                    kwargs={"cluster": cluster, "fusion_rebalances": self.fusion_rebalances, "stop_run_event": self.stop_run_event},
                    daemon=True)
                ebs_available_thread.start()
                ebs_available_threads.append(ebs_available_thread)

                # Only needed when a min_split_size/max_slots override is
                # active -- otherwise there's nothing to peak-track against.
                if self.fusion_min_split_size_mb is not None or self.fusion_max_slots_override is not None:
                    self.peak_guest_volume_slot_counts.setdefault(cluster.id, {})
                    peak_tracker_thread = threading.Thread(
                        target=cp_monitor.track_peak_guest_volumes_per_instance,
                        kwargs={"cluster": cluster, "stop_run_event": self.stop_run_event,
                                "peak_counts": self.peak_guest_volume_slot_counts[cluster.id]},
                        daemon=True)
                    peak_tracker_thread.start()
                    ebs_available_threads.append(peak_tracker_thread)

        if self.scan_dp_agent_logs:
            # One dp-agent log scanner thread per tenant, so each tenant's
            # clusters are scanned via that tenant's own AWS account/session
            # instead of a single global one that can't reach every tenant's
            # instances.
            dp_agent_log_threads = list()
            for tenant in self.tenants:
                dp_agent_log_thread = threading.Thread(
                    target=self._cp_monitor_for_tenant(tenant).scan_dp_agent_logs_for_errors,
                    kwargs={"clusters": tenant.clusters, "stop_run_event": self.stop_run_event},
                    name=f"dp-agent-log-scanner-{tenant.id}",
                    daemon=True
                )
                dp_agent_log_thread.start()
                dp_agent_log_threads.append(dp_agent_log_thread)
        else:
            self.log.info("scan_dp_agent_logs=False -- skipping dp-agent log scanner thread")

    def rebalance_all_clusters(self, config, check_max_slots=False):
        """Issue one Capella rebalance with `config` on every cluster of every
        tenant at the same time, then run the standard fusion post-rebalance
        validation: CP/accelerator/guest-volume monitoring, accelerators
        killed, (optionally) guest-volume slots reached the expected cap,
        rebalance report, memcached log scan, accelerator log parse and ASG
        cleanup.

        :param check_max_slots: also run assert_max_guest_volume_slots_reached
            (no-op unless a min_split_size/max_slots override is set)
        :return: the list of rebalance tasks, one per cluster
        """
        rebalance_tasks = list()
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                rebalance_task = self.task.async_rebalance_capella(self.pod, tenant, cluster,
                                                                   config,
                                                                   timeout=self.rebalance_timeout)
                rebalance_tasks.append(rebalance_task)
        self.monitor_cluster_status_batch(rebalance_tasks)
        self.sleep(60, "Sleep for 60s after rebalance")
        # Check for fusion accelerator node to be 0
        for rebalance_task in rebalance_tasks:
            result = self._cp_monitor_for_tenant(rebalance_task.tenant).monitor_fusion_accelerator_nodes_killed_after_rebalance(
                rebalance_task.cluster, timeout=self.fusion_infra_timeout,
                max_node_lifetime_seconds=self.fusion_max_accelerator_lifetime)
            self.assertTrue(result, "Fusion Accelerator nodes not killed after rebalance")
        if check_max_slots:
            # Validate the min_split_size/max_slots override (if any) actually
            # drove a couchbase server node's guest-volume slots up to the
            # expected cap after volume transfer.
            for rebalance_task in rebalance_tasks:
                self.assert_max_guest_volume_slots_reached(rebalance_task.cluster)
        self.log_rebalance_report()
        for rt in rebalance_tasks:
            self.scan_memcahced_logs(rt.cluster, tenant=rt.tenant)
        self.parse_accelerator_logs()
        self.check_asg_cleanup_after_rebalance()
        return rebalance_tasks

    def trigger_backups(self):
        """Kick off a non-blocking backup of every bucket when bkrs=True."""
        if not self.backup_restore:
            return
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                for bucket in cluster.buckets:
                    self.drBackupRestore.backup_now(tenant, cluster, bucket, wait_for_backup=False)

    def validate_xdcr_and_restore(self):
        """Check XDCR replication caught up (when xdcr_remote_clusters > 0)
        and restore from backup (when bkrs=True)."""
        self.PrintStep("Step 4: XDCR replication being set up")
        if self.xdcr_remote_clusters > 0:
            for tenant in self.tenants:
                i = 0
                for cluster in tenant.clusters:
                    num_items = cluster.buckets[0].loadDefn.get("num_items") * cluster.buckets[0].loadDefn.get(
                        "collections")
                    replication_done = self.drXDCR.is_replication_complete(
                        cluster=tenant.xdcr_clusters[i],
                        bucket_name=tenant.xdcr_clusters[i].buckets[0].name,
                        item_count=num_items)
                    if not replication_done:
                        self.log.error("Replication did not complete. Check logs!")
        if self.backup_restore:
            self.restore_from_backup()

    def assert_ebs_cleanup_all_clusters(self):
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                result = self.check_ebs_cleanup_for_cluster(cluster, tenant=tenant)
                self.assertTrue(result, f"check_ebs_cleanup_for_cluster failed for cluster {cluster.id}")
                self.log.info(f"EBS cleanup completed successfully for cluster {cluster.id}")

    def test_volume_scaling(self):
        self.run_initial_setup_with_monitors()

        # Scale on the deploy compute unless fusion_compute says otherwise.
        # The old m5.4xlarge default moved every scaling step to an x86
        # 4xlarge, whatever the cluster was deployed on.
        self.compute["data"] = self.input.param("fusion_compute", self.compute["data"])
        self.fusion_rebalances = dict()  # cluster.id -> list of rebalance IDs; see setUp

        h_scaling = self.input.param("h_scaling", True)
        v_scaling = self.input.param("v_scaling", False)
        vh_scaling = self.input.param("vh_scaling", False)
        computeList = GCP.compute
        provider = self.input.param("provider", "aws").lower()
        if provider == "aws":
            computeList = AWS.compute
        elif provider == "azure":
            computeList = AZURE.compute

        self.start_fusion_resource_monitors()

        self.services = self.input.param("services", "data")
        self.rebl_services = self.input.param("rebl_services", self.services).split("-")
        if h_scaling or vh_scaling:
            self.loop = 0
            self.rebl_steps = [int(num) for num in str(self.input.param("rebl_steps", "3-5-7-8")).split("-")]
            self.num_rebl_steps = self.input.param("num_rebl_steps", 4)
            self.max_rebl_nodes = self.input.param("max_rebl_nodes", 27)
            self.cycles = self.input.param("cycles", 1)
            while self.loop < self.cycles:
                self.loop += 1
                for rebl_step in range(self.iterations):
                    ###################################################################
                    self.log_fusion_log_store_data_size()
                    self.log_fusion_pending_bytes()
                    self.PrintStep("Step 4.{}: Scale UP with Loading of docs".
                                format(rebl_step))
                    for service in self.rebl_services:
                        config = self.rebalance_config(service, self.rebl_steps[rebl_step])
                        self.rebalance_all_clusters(config, check_max_slots=True)
                    # turn cluster off and back on
                    self.test_cluster_on_off()

                for rebl_step in range(self.iterations):
                    self.log_fusion_log_store_data_size()
                    self.log_fusion_pending_bytes()
                    self.PrintStep("Step 5.{}: Scale DOWN with Loading of docs".
                                format(rebl_step))
                    for service in self.rebl_services:
                        config = self.rebalance_config(service, -self.rebl_steps[rebl_step])
                        self.rebalance_all_clusters(config)
                # turn cluster off and back on
                self.test_cluster_on_off()

        if v_scaling or vh_scaling:
            self.loop = 0
            disk_increment = self.input.param("increment", 10)
            compute_change = 1
            disk_change = 1
            while self.loop < self.iterations:
                self.log_fusion_log_store_data_size()
                self.log_fusion_pending_bytes()
                self.PrintStep("Step 6.{}: Scale Disk with Loading of docs".
                               format(self.loop))
                self.loop += 1
                if self.rebalance_type == "all" or self.rebalance_type == "disk":
                    # Rebalance 1 - Disk Upgrade
                    for service_group in self.rebl_services:
                        service_group = sorted(service_group.split(":"))
                        service = service_group[0]
                        if not(len(service_group) == 1 and service in ["query"]):
                            if provider == "azure":
                                index = AZURE.StorageType.order.index(self.storage_type)
                                self.storage_type = AZURE.StorageType.order[index+disk_change]
                                self.disk[service] = AZURE.StorageType.type[self.storage_type]["min"]
                                self.iops[service] = AZURE.StorageType.type[self.storage_type]["iops"]["min"]
                            else:
                                self.disk[service] = self.disk[service] + disk_increment
                        config = self.rebalance_config(service)
                        self.rebalance_all_clusters(config)
                    self.trigger_backups()
                    disk_increment = disk_increment * -1
                    disk_change = disk_change * -1
                    #turn cluster off and back on
                    self.test_cluster_on_off()

            self.loop = 0
            while self.loop < self.iterations:
                self.log_fusion_log_store_data_size()
                self.log_fusion_pending_bytes()
                self.PrintStep("Step 7.{}: Scale Compute with Loading of docs".
                               format(self.loop))
                self.loop += 1
                if self.rebalance_type == "all" or self.rebalance_type == "compute":
                    # Rebalance 2 - Compute Upgrade
                    for service_group in self.rebl_services:
                        service_group = sorted(service_group.split(":"))
                        service = service_group[0]
                        comp = computeList.index(self.compute[service])
                        comp = comp + compute_change if len(computeList) > comp + compute_change else comp
                        self.compute[service] = computeList[comp]
                        config = self.rebalance_config()
                        self.rebalance_all_clusters(config)
                    self.trigger_backups()
                    compute_change = compute_change * -1
                    #turn cluster off and back on
                    self.test_cluster_on_off()

            self.loop = 0
            while self.loop < self.iterations:
                self.log_fusion_log_store_data_size()
                self.log_fusion_pending_bytes()
                self.PrintStep("Step 8.{}: Scale Disk + Compute with Loading of docs".
                               format(self.loop))
                self.loop += 1
                if self.rebalance_type == "all" or self.rebalance_type == "disk_compute":
                    # Rebalance 3 - Both Disk/Compute Upgrade
                    for service_group in self.rebl_services:
                        service_group = sorted(service_group.split(":"))
                        service = service_group[0]
                        if not(len(service_group) == 1 and service in ["query"]):
                            if provider == "azure":
                                index = AZURE.StorageType.order.index(self.storage_type)
                                self.storage_type = AZURE.StorageType.order[index+disk_change]
                                self.disk[service] = AZURE.StorageType.type[self.storage_type]["min"]
                                self.iops[service] = AZURE.StorageType.type[self.storage_type]["iops"]["min"]
                            else:
                                self.disk[service] = self.disk[service] + disk_increment
                        comp = computeList.index(self.compute[service])
                        comp = comp + compute_change if len(computeList) > comp + compute_change else comp
                        self.compute[service] = computeList[comp]
                        config = self.rebalance_config()
                        config = self.rebalance_config(service)
                        self.rebalance_all_clusters(config)
                    self.trigger_backups()
                    self.sleep(60, "Sleep for 60s after rebalance")
                    disk_increment = disk_increment * -1
                    compute_change = compute_change * -1
                    disk_change = disk_change * -1
                    #turn cluster off and back on
                    self.test_cluster_on_off()

            self.validate_xdcr_and_restore()

        self.assert_ebs_cleanup_all_clusters()

    # ------------------------------------------------------------------
    # Peak-accelerator (6,000-accelerator plan) helpers
    # ------------------------------------------------------------------
    def _count_live_accelerators(self, tenant, cluster):
        """Number of running fusion accelerator EC2 instances for `cluster`
        right now.

        Deliberately not list_accelerator_instances(): that prints a
        per-instance table (hundreds of rows per cluster at this scale) and
        drops instances that have no 16000-IOPS guest volume attached yet.
        Peak concurrency counts every running accelerator, and describe_instances
        is paginated so a 600-instance cluster is counted in full.
        """
        ec2_client = self._fusion_aws_util_for_tenant(tenant).ec2.ec2_client
        filters = [
            {"Name": "tag:couchbase-cloud-cluster-id", "Values": [str(cluster.id)]},
            {"Name": "tag:couchbase-cloud-function", "Values": ["fusion-accelerator"]},
            {"Name": "instance-state-name", "Values": ["running"]},
        ]
        count = 0
        for page in ec2_client.get_paginator("describe_instances").paginate(Filters=filters):
            for reservation in page.get("Reservations", []):
                count += len(reservation.get("Instances", []))
        return count

    def _start_accelerator_peak_sampler(self, label):
        """Sample live accelerator counts on every cluster every
        peak_sample_interval seconds until stopped. Observation only: the
        samples feed the summary logged by _stop_accelerator_peak_sampler(),
        nothing is asserted.

        :param label: name of the pass, e.g. "replace-1-data"
        :return: sampler state dict, pass to _stop_accelerator_peak_sampler()
        """
        clusters = [(tenant, cluster) for tenant in self.tenants for cluster in tenant.clusters]
        state = {
            "label": label,
            "stop": threading.Event(),
            "num_clusters": len(clusters),
            "cluster_peak": {cluster.id: 0 for _, cluster in clusters},
            # (epoch seconds, all-cluster total, every cluster answered?)
            "samples": list(),
        }

        def _sample():
            while not state["stop"].is_set():
                counts = dict()
                for tenant, cluster in clusters:
                    try:
                        counts[cluster.id] = self._count_live_accelerators(tenant, cluster)
                    except Exception as e:
                        self.log.warning(f"[peak-accelerators:{label}] count failed for cluster {cluster.id}: {e}")
                total = sum(counts.values())
                state["samples"].append((time.time(), total, len(counts) == len(clusters)))
                for cluster_id, count in counts.items():
                    state["cluster_peak"][cluster_id] = max(state["cluster_peak"][cluster_id], count)
                if total:
                    self.log.info(f"[peak-accelerators:{label}] live total={total} per-cluster={counts}")
                state["stop"].wait(self.peak_sample_interval)

        state["thread"] = threading.Thread(target=_sample, name=f"peak-accelerators-{label}", daemon=True)
        state["thread"].start()
        return state

    def _stop_accelerator_peak_sampler(self, state, nodes_per_cluster):
        """Stop the sampler and log what it saw: all-cluster concurrent peak
        and when it happened, how long the all-cluster total stayed within
        10% of that peak, and each cluster's peak (also per node).
        Observation only -- never fails the test.

        :return: summary dict (label, total_peak, peak_at, near_peak_mins,
                 accelerator_hours)
        """
        state["stop"].set()
        state["thread"].join(timeout=max(120, self.peak_sample_interval * 2))
        label = state["label"]
        # Only samples where every cluster answered count towards the
        # all-cluster peak / hold time, so a failed describe can't skew them.
        complete = [(ts, total) for ts, total, ok in state["samples"] if ok]
        total_peak, peak_ts = max(((total, ts) for ts, total in complete), default=(0, None))
        near_peak = int(total_peak * 0.9)
        near_peak_secs = 0.0
        accelerator_hours = 0.0
        for (prev_ts, prev_total), (ts, total) in zip(complete, complete[1:]):
            if total_peak and prev_total >= near_peak and total >= near_peak:
                near_peak_secs += ts - prev_ts
            # Trapezoid between samples; a gap from incomplete samples is
            # bridged by the samples on either side
            accelerator_hours += (prev_total + total) / 2 * (ts - prev_ts) / 3600
        peak_at = datetime.fromtimestamp(peak_ts).strftime("%Y-%m-%d %H:%M:%S") if peak_ts else "N/A"

        self.log.info(f"[peak-accelerators:{label}] all-cluster concurrent peak={total_peak} "
                      f"across {state['num_clusters']} cluster(s) at {peak_at}; "
                      f"within 10% of peak (>= {near_peak}) for {near_peak_secs / 60:.1f} min; "
                      f"accelerator-hours={accelerator_hours:.0f}; "
                      f"{len(state['samples'])} samples")
        for cluster_id, peak in state["cluster_peak"].items():
            per_node = peak / nodes_per_cluster if nodes_per_cluster else 0
            self.log.info(f"[peak-accelerators:{label}] cluster {cluster_id} peak={peak} "
                          f"({per_node:.1f} per node over {nodes_per_cluster} nodes)")
        for cluster_id, slot_peaks in self.peak_guest_volume_slot_counts.items():
            if slot_peaks:
                self.log.info(f"[peak-accelerators:{label}] cluster {cluster_id} max guest-volume "
                              f"slots on a KV node so far={max(slot_peaks.values())}")
        return {"label": label, "total_peak": total_peak, "peak_at": peak_at,
                "near_peak_mins": near_peak_secs / 60,
                "accelerator_hours": accelerator_hours}

    def _replace_compute_for_cycle(self, service, cycle, original_compute):
        """Instance type for replace cycle `cycle` (1-based).

        replace_computes (dash-separated, cycled through) wins when set,
        e.g. replace_computes=c7g.4xlarge-c7g.2xlarge. Otherwise odd cycles
        move to the neighbouring entry of the provider's compute list and
        even cycles return to the original type.
        """
        replace_computes = self.input.param("replace_computes", None)
        if replace_computes:
            computes = str(replace_computes).split("-")
            target = computes[(cycle - 1) % len(computes)]
        elif cycle % 2 == 0:
            target = original_compute
        else:
            provider = self.input.param("provider", "aws").lower()
            compute_list = AWS.compute if provider == "aws" else AZURE.compute if provider == "azure" else GCP.compute
            if original_compute not in compute_list:
                self.fail(f"{service} compute {original_compute} is not in the {provider} compute list; "
                          f"pass replace_computes=<type1>-<type2> to choose the replace instance types")
            index = compute_list.index(original_compute)
            target = compute_list[index + 1] if index + 1 < len(compute_list) else compute_list[index - 1]
        if target == self.compute[service]:
            self.fail(f"Replace cycle {cycle}: {service} compute is already {target}, so the rebalance "
                      f"would not replace any node; choose different replace_computes")
        return target

    def test_fleet_load(self):
        """Create-only load into an EXISTING cluster through the DocLoader
        fleet, nothing else (no fusion enable, rebalance or validation).

        Keys [fleet_create_start, fleet_create_start + num_items) in every
        bucket's collections, e.g. add 10B on top of an existing 5B:
          skip_init=true,num_items=10000000000,fleet_create_start=5000000000,
          loader_fleet_size=2,loader_fleet_launch_template=taf-docloader-fleet,
          loader_fleet_availability_zones=us-east-2a
        val_type/doc_size/key_* must match the original load for the keys and
        docs to be consistent with it.
        """
        if not self.skip_init:
            self.fail("test_fleet_load loads into an existing cluster: pass "
                      "skip_init=true and the cluster id in the ini")
        create_start = int(self.input.param("fleet_create_start", 0))
        load_defn = {"Hotel": Hotel, "siftBigANN": siftBigANN,
                     "Nimbus": nimbus}.get(self.val_type, default)
        collection_prefix = self.input.param("collection_prefix", "VolumeCollection")
        clusters = [cluster for tenant in self.tenants for cluster in tenant.clusters]
        for cluster in clusters:
            if not cluster.buckets:
                self.fail(f"Cluster {cluster.id} has no buckets to load into")
            for bucket in cluster.buckets:
                bucket.loadDefn = load_defn
                for scope in bucket.scopes.keys():
                    if scope == CbServer.system_scope:
                        continue
                    for i in range(bucket.loadDefn.get("collections")):
                        CollectionUtils.create_collection_object(
                            bucket, scope, {"name": collection_prefix + str(i)})

        self.start_loader_fleet()
        self.PrintStep("Fleet load: create keys [%s, %s) in %s cluster(s)"
                       % (create_start, create_start + self.num_items, len(clusters)))
        try:
            self.loader_fleet.load_initial_data(clusters, create_start=create_start)
        finally:
            self.loader_fleet.teardown()
        for cluster in clusters:
            self.print_stats(cluster)

    def test_volume_peak_accelerators(self):
        """Peak-concurrency run from the 6,000-accelerator test plan
        ("3. Shape of each run"). Every cluster of every tenant runs the same
        sequence and each scaling operation is issued on all clusters at once,
        so the same test covers Step 0 (1 cluster) and Steps 1-3 (3/5/10
        clusters) -- only the ini changes.

          1. Start: clusters at kv_nodes (3).
          2. Load the data set (initial_setup), then scale straight to
             max_rebl_nodes (27) in one rebalance.
          3. Replace cycle 1: change the data compute so all nodes are
             replaced -> ~nodes x 22 accelerators per cluster, all live at once.
          4. Replace cycle 2 (replace_cycles, default 2): change compute again.
          5. Optionally scale back to kv_nodes (scale_down_after_replace);
             clusters are destroyed by tearDown unless the run reused
             existing clusters or skip_teardown_cleanup is set.

        Monitoring/validation per rebalance is identical to
        test_volume_scaling (rebalance_all_clusters), except the
        guest-volume max-slots assertion is not run. Accelerator counts are
        observation only: the scale-out and each replace cycle sample live
        accelerators on every cluster and log the all-cluster concurrent
        peak, how long it held within 10% of that peak, the accelerator-hours,
        each cluster's peak (and per node) and the max guest-volume slots
        seen on a KV node. Nothing about
        accelerator counts fails the test.

        Params (besides the test_volume_scaling ones):
          max_rebl_nodes=27            nodes to scale up to
          replace_cycles=2             number of compute-change replaces
          replace_computes=a-b         instance types per replace cycle
          fusion_compute=<type>        data compute for the scale-up (default: kv_compute)
          peak_sample_interval=30      seconds between accelerator samples
          scale_down_after_replace=False
        """
        self.max_rebl_nodes = self.input.param("max_rebl_nodes", 27)
        self.replace_cycles = self.input.param("replace_cycles", 2)
        self.peak_sample_interval = int(self.input.param("peak_sample_interval", 30))
        scale_down_after_replace = self.input.param("scale_down_after_replace", False)

        # Step 1 + 2a: clusters start at kv_nodes; load the data set
        self.run_initial_setup_with_monitors()

        self.compute["data"] = self.input.param("fusion_compute", self.compute["data"])
        self.fusion_rebalances = dict()  # cluster.id -> list of rebalance IDs; see setUp
        self.start_fusion_resource_monitors()

        self.services = self.input.param("services", "data")
        self.rebl_services = self.input.param("rebl_services", self.services).split("-")
        rebl_service_keys = [(group, sorted(group.split(":"))[0]) for group in self.rebl_services]
        initial_nodes = {service: self.num_nodes[service] for _, service in rebl_service_keys}

        # Step 2b: scale every cluster straight to max_rebl_nodes
        self.log_fusion_log_store_data_size()
        self.log_fusion_pending_bytes()
        self.PrintStep(f"Step 2: Scale all clusters from {initial_nodes} to {self.max_rebl_nodes} nodes")
        peak_summaries = list()
        for group, service in rebl_service_keys:
            delta = self.max_rebl_nodes - self.num_nodes[service]
            if delta == 0:
                self.log.info(f"{group} already at {self.max_rebl_nodes} nodes, no scale-up needed")
                continue
            config = self.rebalance_config(group, delta)
            sampler = self._start_accelerator_peak_sampler(f"scaleout-{service}")
            try:
                self.rebalance_all_clusters(config)
            finally:
                peak_summaries.append(
                    self._stop_accelerator_peak_sampler(sampler, delta))
        self.test_cluster_on_off()

        # Steps 3-4: replace cycles -- change compute so every node is replaced
        original_compute = {service: self.compute[service] for _, service in rebl_service_keys}
        for cycle in range(1, self.replace_cycles + 1):
            self.log_fusion_log_store_data_size()
            self.log_fusion_pending_bytes()
            for group, service in rebl_service_keys:
                new_compute = self._replace_compute_for_cycle(service, cycle, original_compute[service])
                self.PrintStep(f"Step {cycle + 2}: Replace cycle {cycle} -- {group} compute "
                               f"{self.compute[service]} -> {new_compute} on {self.max_rebl_nodes} nodes")
                self.compute[service] = new_compute
                config = self.rebalance_config(group, 0)
                sampler = self._start_accelerator_peak_sampler(f"replace-{cycle}-{service}")
                try:
                    self.rebalance_all_clusters(config)
                finally:
                    peak_summaries.append(
                        self._stop_accelerator_peak_sampler(sampler, self.num_nodes[service]))
            self.trigger_backups()
            self.test_cluster_on_off()

        # Step 5: optional scale back
        if scale_down_after_replace:
            for group, service in rebl_service_keys:
                delta = initial_nodes[service] - self.num_nodes[service]
                if delta == 0:
                    continue
                self.PrintStep(f"Step 5: Scale {group} back to {initial_nodes[service]} nodes")
                config = self.rebalance_config(group, delta)
                self.rebalance_all_clusters(config)

        self.validate_xdcr_and_restore()
        self.assert_ebs_cleanup_all_clusters()

        for summary in peak_summaries:
            self.log.info(f"[peak-accelerators] {summary['label']}: all-cluster peak "
                          f"{summary['total_peak']} at {summary['peak_at']}, within 10% of "
                          f"peak for {summary['near_peak_mins']:.1f} min, "
                          f"{summary['accelerator_hours']:.0f} accelerator-hours")

    def normal_mutations(self, cluster, wait_for_completion=True):
        while self.mutations:
            self.mutate += 1
            for bucket in cluster.buckets:
                read_start = self.input.param("read_start", None)
                read_end = self.input.param("read_end", None)
                JavaDocLoaderUtils.generate_docs(bucket=bucket, read_start=read_start, read_end=read_end)
                bucket.original_ops = bucket.loadDefn["ops"]
                bucket.loadDefn["ops"] = self.input.param("rebl_ops_rate", 5000)
            try:
                self.loader_tasks = JavaDocLoaderUtils.perform_load(
                    cluster=cluster,
                    buckets=cluster.buckets,
                    overRidePattern={"update": self.update_perc,
                                     "read": self.read_perc},
                    wait_for_load=False,
                    mutate=self.mutate,
                    suppress_error_table=self.suppress_error_table,
                    track_failures=self.track_failures)
            except requests.exceptions.RequestException as e:
                # The DocLoader REST call can time out when the loader is
                # busy (600 s read timeout, seen when several builds share
                # one agent). Without this the background thread died and
                # the rest of the run had no mutations. A task the loader
                # created before the timeout is not tracked here.
                self.loader_tasks = []
                # Retry with the same mutate value, which data_validation
                # checks against.
                self.mutate -= 1
                if not self.mutations:
                    break
                self.log.warning(
                    f"DocLoader request failed creating mutation tasks for "
                    f"cluster {cluster.id}: {e}; retrying in 60 s")
                time.sleep(60)
                continue
            if not self.loader_tasks:
                # perform_load returns False here; keep loader_tasks a list so
                # _stop_workload and tearDown can still iterate it.
                self.loader_tasks = []
                self.log.critical(f"Failed to create doc load task for cluster {cluster.id}")
                raise Exception(f"Failed to create doc load task for cluster {cluster.id}")
            if wait_for_completion:
                # Iterate a copy: removing while iterating skips tasks, and
                # _stop_workload may clear self.loader_tasks concurrently.
                for task in list(self.loader_tasks):
                    self.task_manager.get_task_result(task)
                    if task in self.loader_tasks:
                        self.loader_tasks.remove(task)

    def data_validation(self, cluster, skip_default=True):
        for bucket in cluster.buckets:
            JavaDocLoaderUtils.generate_docs(bucket=bucket, doc_ops=["read"])
            self.loader_tasks = JavaDocLoaderUtils.perform_load(cluster=cluster,
                                                                buckets=cluster.buckets,
                                                                wait_for_load=False,
                                                                mutate=self.mutate,
                                                                validate_data=True,
                                                                overRidePattern={"read": 100},
                                                                skip_default=skip_default,
                                                                suppress_error_table=False,
                                                                track_failures=True)
            if not self.loader_tasks:
                # perform_load returns False here; keep loader_tasks a list so
                # _stop_workload and tearDown can still iterate it.
                self.loader_tasks = []
                self.log.critical(f"Failed to create doc load task for cluster {cluster.id}")
                raise Exception(f"Failed to create doc load task for cluster {cluster.id}")
            for task in list(self.loader_tasks):
                self.task_manager.get_task_result(task)
                self.assertTrue(task.result, "Validation Failed for: %s" % task.taskName)
                self.loader_tasks.remove(task)