"""
Fusion data-plane alert tests (organic path).

Recreates the real failure condition behind a Fusion DP alert on a Capella
cluster and checks that the alert's own condition is met, mirroring the
dp-observer inspector rather than waiting on PagerDuty. Fault injection is
done over SSM, so these run wherever the jenkins-cp-cli role reaches the
data-plane account (qe sandbox, stage).

Alert conditions (Fusion-2 Alerts runbook / GameDay doc, Part 1):
  FusionMigrationFailures — kv_ep_fusion_migration_failures, summed across the
      buckets on a node, increases by more than 1000 within a 30-sample (~30 min)
      window. Critical, 10 min suppression, pages the Server PD service.
  FusionSyncFailures — kv_ep_fusion_sync_failures, same shape, > 1000 within a
      60-sample (~1 h) window. Critical, 10 min suppression.
  FusionCheckpointFailures — kv_ep_fusion_checkpoint_failures, > 1500 within a
      120-sample (~2 h) window. Critical, 30 min suppression.

Warning-level alerts (couchbase-cloud inspectors/nodes.go), evaluated per node:
  FusionUploaderProgressDifference — sum over buckets of magma active disk usage vs.
      log store data minus garbage; |diff| > 30% AND > 200 GiB in all of 60 samples.
  ExcessiveS3PutOperations — per bucket, kv_ep_fusion_log_store_remote_puts grows by
      >= 50,000 between the first and last of 720 samples (12 h).
  HighGarbageOnLogstore — per bucket, log store garbage / data > 0.7 in all of 240
      samples (4 h).
These change the bucket's magma Fusion settings through ns_server's generic
?internal=1 bucket API (8.1+, camelCase ep-engine keys), verify them in cbstats on
every node, and put the prior values back in tearDown.

Control-plane monitors (couchbase-cloud fusion/jobs/processor.go, clusters/jobs):
  Enabling stuck — fusion.enabling_state is incremented on every poll of the enable
      job that finds ns_server still enabling (backoff (n+1)*5 s, max 5 min); >= 12
      in 1 h, so ~8 min of enabling. ns_server only advances once the checkpoint
      bytes still pending, summed over the cluster, are <= the CP's fixed 100 GB.
  Disabling stuck — fusion.disabling_state is incremented on every 60th poll of the
      disable job (~2.5 h); >= 1 in 6 h. ns_server does not advance while guest
      volumes from a fusion rebalance are attached (migration frozen).
  Scaling deploy > 45 min — g2_deploy_time, minutes since the deploy job was created
      minus 2, tagged reason:scaling and fusion_enabled:true; >= 45.
These assert the state the monitor reads (CP fusion state, cluster state) for long
enough, then hold it `alert_hold_mins`.

The sync and checkpoint tests raise fusion_num_uploader_threads (default 64, from
ns_server's 4) and verify it over REST and in every node's memcached log: at 4
threads a node cut off from S3 logged only ~550 sync failures/h (build 41).
"""

import datetime
import json
import re
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from prettytable import PrettyTable
from requests.utils import quote

from bucket_utils.bucket_ready_functions import JavaDocLoaderUtils
from capella_utils.dedicated import CapellaUtils as CapellaAPI
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.fusion.fusion_api import FusionRestAPI

from .fusion_accelerator_lifecycle_test import FusionAcceleratorLifecycleTest


class FusionAlertTest(FusionAcceleratorLifecycleTest):

    MIGRATION_FAILURE_THRESHOLD = 1000
    MIGRATION_FAILURE_WINDOW_SAMPLES = 30
    FILLER_FILE_NAME = "fusion_alert_disk_filler.bin"
    FILL_MARGIN_MB = 64       # left unrequested so fallocate itself does not hit ENOSPC
    FILL_TOLERANCE_MB = 192   # extra free space still counted as "full" after a fill
    MIGRATION_STATS = ("ep_fusion_migration_failures",
                       "ep_fusion_migration_completed_bytes",
                       "ep_fusion_migration_total_bytes")

    SYNC_FAILURE_THRESHOLD = 1000
    SYNC_FAILURE_WINDOW_SAMPLES = 60
    CHECKPOINT_FAILURE_THRESHOLD = 1500
    CHECKPOINT_FAILURE_WINDOW_SAMPLES = 120
    SYNC_FAILURES = "ep_fusion_sync_failures"
    CHECKPOINT_FAILURES = "ep_fusion_checkpoint_failures"
    SYNCS = "ep_fusion_syncs"
    S3_BLOCK_CHAIN = "FUSION_ALERT_S3"
    CHRONICLE_BLOCK_CHAIN = "FUSION_ALERT_CHR"
    # The Fusion MetadataStore (Chronicle) is reached over HTTP through ns_server's
    # REST port: magma_fusion_metadatastore_uri defaults to chronicle://localhost:
    # <rest_port> (ns_server fusion_uploaders:get_metadata_store_uri), served by
    # /_metakv2. The test reads the URI from the node; this is only the fallback.
    # (21200/21300, which storage/fusion/fusion_uploader_management.py blocks
    # on-prem, are the babysitter and couchdb Erlang distribution ports — cb_epmd.)
    METADATA_STORE_URI_STAT = "ep_magma_fusion_metadatastore_uri"
    DEFAULT_METADATA_STORE_PORT = 8091
    # Uploader threads: ns_server defaults to 4, which caps how fast sync failures
    # accrue when every attempt is retried (build 41: ~9.5/min, ~550/h). 64 is what
    # the volume tests use; 0 leaves the cluster's value alone.
    DEFAULT_UPLOADER_THREADS = 64
    MEMCACHED_LOGS = "/opt/couchbase/var/lib/couchbase/logs/memcached.log*"
    AWS_IP_RANGES_URL = "https://ip-ranges.amazonaws.com/ip-ranges.json"

    # Warning-level alerts, constants as in couchbase-cloud inspectors/nodes.go.
    UPLOADER_PROGRESS_PCT = 30.0
    UPLOADER_PROGRESS_BYTES = 200 * 1024 ** 3
    UPLOADER_PROGRESS_WINDOW_SAMPLES = 60
    S3_PUTS_THRESHOLD = 50000
    S3_PUTS_WINDOW_SAMPLES = 720
    GARBAGE_RATIO_THRESHOLD = 0.70
    GARBAGE_WINDOW_SAMPLES = 240
    # Control-plane monitors.
    CP_ENABLE_SYNC_THRESHOLD = 100 * 1024 * 1024 ** 2  # EnableSyncThresholdMB (100 GiB)
    DEPLOY_TIME_ALERT_MINS = 45
    DEPLOY_TIME_START_BUFFER_MINS = 2
    # ns_server defaults for memcached globals whose GET omits them at the default.
    MEMCACHED_GLOBAL_DEFAULTS = {"fusion_sync_rate_limit": 75 * 1024 ** 2}
    MAGMA_ACTIVE_DISK = "ep_magma_active_disk_usage"
    LOG_STORE_DATA = "ep_fusion_log_store_data_size"
    LOG_STORE_GARBAGE = "ep_fusion_log_store_garbage_size"
    REMOTE_PUTS = "ep_fusion_log_store_remote_puts"
    # ?internal=1 bucket keys (camelCase of the ep-engine config) -> cbstats name.
    UPLOAD_INTERVAL = ("magmaFusionUploadInterval", "ep_magma_fusion_upload_interval")
    FRAG_THRESHOLD = ("magmaFusionLogstoreFragmentationThreshold",
                      "ep_magma_fusion_logstore_fragmentation_threshold")

    def setUp(self):
        super().setUp()
        self._disk_fillers = []
        self._iptables_blocks = []     # (instance_id, chain, binary) still installed
        self._alert_bg_tasks = []
        self._alert_bg_stop = None            # threading.Event of a continuous workload
        self._alert_bg_thread = None
        self._alert_bg_orig_ops = {}
        self._prior_uploader_threads = None   # set once the test changes it
        self._uploader_threads = None
        self._prior_bucket_settings = {}      # {(bucket, rest_key): prior value}
        self._prior_memcached_globals = {}    # {key: prior value}

    def tearDown(self):
        # A full main volume or a blocked node must never outlive the test: the
        # topology reset and migration restore in the parent tearDown need both.
        self._stop_fill_keeper()
        self._remove_disk_filler()
        self._remove_all_iptables_blocks()
        self._stop_continuous_update_load("alert workload")
        self._stop_background_load(self._alert_bg_tasks, "alert workload")
        self._alert_bg_tasks = []
        self._restore_uploader_threads()
        self._restore_bucket_settings()
        self._restore_memcached_globals()
        super().tearDown()

    # ------------------------------------------------------------------
    # Stat sampling and logging
    # ------------------------------------------------------------------

    def _sample_migration_stats(self):
        """One SSM call per node: migration cbstats for every bucket, plus main-volume df.

        Returns {instance_id: {"buckets": {bucket: {stat: int}}, "failures": int,
        "completed": int, "total": int, "disk_used": int, "disk_avail": int}}.
        Nodes whose read failed are left out (and logged).
        """
        self.fusion_monitor.set_admin_credentials(self.cluster)
        user = self.cluster.master.rest_username
        password = self.cluster.master.rest_password
        stat_re = "|".join(s.replace("ep_fusion_migration_", "")
                           for s in self.MIGRATION_STATS)
        parts = [
            f"/opt/couchbase/bin/cbstats localhost:11210 all -b {b.name} -u {user} "
            f"-p '{password}' | grep -E '^ *ep_fusion_migration_({stat_re}):' "
            f"| sed 's/^ */{b.name} /'"
            for b in self.cluster.buckets]
        parts.append(f"df -B1 --output=used,avail,size {self._data_path()} | tail -1 "
                     f"| sed 's/^/__df /'")
        cmd = "; ".join(parts)

        instances = self.fusion_aws_util.list_instances(
            self.fusion_monitor._server_node_filter(self.cluster), suppress_log=True)

        def read(instance_id):
            try:
                result = self.fusion_aws_util.ec2.run_shell_command(
                    instance_id, cmd, timeout=120)
            except Exception as e:
                return instance_id, None, f"{type(e).__name__}: {e}"
            if not result.get("success"):
                return instance_id, None, result.get("stderr", "")[:200]
            node = {"buckets": {}, "disk_used": None, "disk_avail": None,
                    "disk_size": None}
            for line in result.get("stdout", "").splitlines():
                fields = line.replace(":", " ").split()
                if fields and fields[0] == "__df":
                    if len(fields) == 4 and all(f.isdigit() for f in fields[1:]):
                        node["disk_used"], node["disk_avail"], node["disk_size"] = \
                            (int(f) for f in fields[1:])
                elif len(fields) == 3 and fields[2].isdigit():
                    node["buckets"].setdefault(fields[0], {})[fields[1]] = int(fields[2])
            for key, stat in (("failures", "ep_fusion_migration_failures"),
                              ("completed", "ep_fusion_migration_completed_bytes"),
                              ("total", "ep_fusion_migration_total_bytes")):
                node[key] = sum(s.get(stat, 0) for s in node["buckets"].values())
            return instance_id, node, None

        stats = dict()
        with ThreadPoolExecutor(max_workers=max(len(instances), 1)) as pool:
            for instance_id, node, err in pool.map(
                    read, [i.get("InstanceId") for i in instances]):
                if node is None:
                    self.log.warning(f"[stats] could not read {instance_id}: {err}")
                else:
                    stats[instance_id] = node
        return stats

    def _log_migration_stats(self, label, stats, target, history=None,
                             elapsed=None, interval=None):
        """Log one timestamped table of the stats this test depends on, per node.

        history: {instance_id: [failures, ...]} including this sample, for the
        per-sample delta and the alert's 30-sample window increase.
        """
        gib, mib = 1024 ** 3, 1024 ** 2
        now = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S UTC")
        guest = self._guest_volumes_by_instance()
        window = self.MIGRATION_FAILURE_WINDOW_SAMPLES

        table = PrettyTable()
        table.field_names = [
            "Node", "Guest vols", "Mig failures", "Δ last sample",
            f"Window Δ ({window} smp)", "Alert cond (>1000)", "Migrated / total GiB",
            "Migrated %", "Disk size GiB", "Disk used GiB", "Disk free MiB"]
        for inst in sorted(stats):
            s = stats[inst]
            series = (history or {}).get(inst, [s["failures"]])
            step = series[-1] - series[-2] if len(series) > 1 else 0
            inc = self._window_increase(series, window)
            pct = 100.0 * s["completed"] / s["total"] if s["total"] else 0.0
            table.add_row([
                f"{inst}{' *TARGET*' if inst == target else ''}",
                len(guest.get(inst, [])),
                s["failures"], step, inc,
                "MET" if inc > self.MIGRATION_FAILURE_THRESHOLD else "-",
                f"{s['completed'] / gib:.2f} / {s['total'] / gib:.2f}",
                f"{pct:.1f}",
                "?" if s["disk_size"] is None else f"{s['disk_size'] / gib:.2f}",
                "?" if s["disk_used"] is None else f"{s['disk_used'] / gib:.2f}",
                "?" if s["disk_avail"] is None else f"{s['disk_avail'] / mib:.0f}"])

        header = f"[migration-stats] {label} @ {now}"
        if elapsed is not None:
            header += f" (t+{elapsed}s since migration resumed"
            header += f", sample interval {interval}s)" if interval else ")"
        self.log.info(f"{header}\n{table}")

        if target in stats:
            per_bucket = ", ".join(
                f"{b}={v.get('ep_fusion_migration_failures', 0)}"
                for b, v in sorted(stats[target]["buckets"].items()))
            self.log.info(f"[migration-stats] {label}: target {target} failures per "
                          f"bucket: {per_bucket}")
        if "unattached" in guest:
            self.log.info(f"[migration-stats] {label}: {len(guest['unattached'])} "
                          f"guest volume(s) detached, awaiting CP deletion")

    @staticmethod
    def _window_increase(series, window_samples):
        """Increase over the last `window_samples` intervals, tolerating counter resets.

        A memcached restart zeroes the counter, so only positive steps are summed.
        """
        tail = series[-(window_samples + 1):]
        return sum(max(b - a, 0) for a, b in zip(tail, tail[1:]))

    # ------------------------------------------------------------------
    # Disk fill
    # ------------------------------------------------------------------

    def _main_volume_space(self, instance_id):
        """Return (mount, avail_bytes, size_bytes) of the data path's filesystem.

        Calls SSM directly rather than _run_on_cluster_node: the fill keeper polls this
        every few seconds and logging each call would bury the stats tables.
        """
        result = self.fusion_aws_util.ec2.run_shell_command(
            instance_id,
            f"df -B1 --output=target,avail,size {self._data_path()} | tail -1")
        parts = result.get("stdout", "").split()
        if not result.get("success") or len(parts) != 3 \
                or not (parts[1].isdigit() and parts[2].isdigit()):
            raise Exception(f"Could not read free space on {instance_id}: {result}")
        return parts[0], int(parts[1]), int(parts[2])

    def _fill_main_volume(self, instance_id, headroom_mb):
        """Fill the node's main data volume, leaving `headroom_mb` free to non-root users.

        Each call adds a new filler file, so it also serves to top the fill up after
        disk auto-expansion grows the volume. fallocate is instant on any size, unlike
        dd. Files go at the mount root, outside every directory ns_server or memcached
        manages. Returns the bytes allocated.
        """
        mount, avail, size = self._main_volume_space(instance_id)
        # Asking for exactly the free space fails with ENOSPC (the filesystem needs
        # a few blocks for the file's own extent metadata), so leave a small margin.
        fill_bytes = avail - (headroom_mb + self.FILL_MARGIN_MB) * 1024 * 1024
        if fill_bytes <= 0:
            self.log.info(f"{instance_id}:{mount} free {avail} bytes is already within "
                          f"the {headroom_mb} MB headroom — nothing to fill")
            return 0
        path = f"{mount.rstrip('/')}/{self.FILLER_FILE_NAME}.{len(self._disk_fillers)}"
        self.log.info(f"Filling {instance_id}:{mount} with {fill_bytes / 1024 ** 3:.2f} "
                      f"GiB at {path} (volume {size / 1024 ** 3:.2f} GiB, free before "
                      f"{avail / 1024 ** 3:.2f} GiB)")
        self._disk_fillers.append((instance_id, path))
        result = self._run_on_cluster_node(
            instance_id, f"fallocate -l {fill_bytes} {path}", timeout=120)
        _, avail_after, _ = self._main_volume_space(instance_id)
        self.log.info(f"{instance_id}:{mount} free after fill: "
                      f"{avail_after / 1024 ** 2:.0f} MiB")
        # fallocate can fail yet keep part of the allocation; judge by what is free.
        limit = (headroom_mb + self.FILL_MARGIN_MB + self.FILL_TOLERANCE_MB) * 1024 * 1024
        if avail_after > limit:
            raise Exception(f"fallocate on {instance_id} left {avail_after} bytes free "
                            f"(limit {limit}): {result}")
        if not result.get("success"):
            self.log.warning(f"fallocate on {instance_id} reported failure but the "
                             f"volume is full anyway: {result}")
        return avail - avail_after

    def _top_up_fill(self, instance_id, headroom_mb, slack_mb):
        """Refill the volume if disk auto-expansion grew it. Returns (old, new) size or None.

        Capella keeps storage auto-expansion on for every cluster, so it may grow the
        filled volume; EBS allows one modification per volume every 6 h, so this fires
        at most once per test. Space freed for any other reason is refilled too.
        """
        _, avail, size = self._main_volume_space(instance_id)
        if avail <= (headroom_mb + slack_mb) * 1024 * 1024:
            return None
        previous = getattr(self, "_filled_volume_size", None)
        grown = previous is not None and size > previous
        self.log.warning(
            f"[disk-fill] {instance_id} has {avail / 1024 ** 2:.0f} MiB free again "
            + (f"— disk auto-expansion grew the volume {previous / 1024 ** 3:.2f} -> "
               f"{size / 1024 ** 3:.2f} GiB" if grown else "— space was freed")
            + "; topping up the fill")
        self._fill_main_volume(instance_id, headroom_mb)
        self._filled_volume_size = size
        return (previous, size) if grown else None

    def _start_fill_keeper(self, instance_id, headroom_mb, slack_mb, interval, start):
        """Background thread that tops the fill up every `interval` s.

        Separate from the 60 s stats sampling so an auto-expansion leaves the disk
        writable for seconds rather than up to a whole sample. Expansions are recorded
        in self._disk_expansions as (seconds since `start`, old_size, new_size).
        """
        self._disk_expansions = []
        self._fill_keeper_stop = threading.Event()

        def keep():
            while not self._fill_keeper_stop.wait(interval):
                try:
                    grown = self._top_up_fill(instance_id, headroom_mb, slack_mb)
                    if grown:
                        self._disk_expansions.append(
                            (int(time.time() - start), grown[0], grown[1]))
                except Exception as e:
                    self.log.warning(f"[disk-fill] top-up check failed: {e}")

        self._fill_keeper = threading.Thread(target=keep, name="disk-fill-keeper",
                                             daemon=True)
        self._fill_keeper.start()
        self.log.info(f"[disk-fill] keeper started on {instance_id}, checking free "
                      f"space every {interval}s")

    def _wait_out_disk_expansion(self, instance_id, wait_secs, headroom_mb, slack_mb):
        """Wait, with migration still frozen, for disk auto-expansion to grow the volume.

        In build 37 the CP grew the filled volume 256 -> 384 GiB within a minute. If
        migration resumes first, it copies into the new space and nothing fails. Once
        the keeper has re-filled the grown volume, EBS's one-modification-per-6h limit
        should stop a second expansion. Returns once the volume has grown and is full
        again, or after `wait_secs` with no expansion.
        """
        deadline = time.time() + wait_secs
        full_limit = (headroom_mb + slack_mb) * 1024 * 1024
        while time.time() < deadline:
            if getattr(self, "_disk_expansions", None):
                _, avail, size = self._main_volume_space(instance_id)
                if avail <= full_limit:
                    self.log.info(
                        f"[disk-fill] {instance_id} grew to {size / 1024 ** 3:.2f} GiB "
                        f"and is full again ({avail / 1024 ** 2:.0f} MiB free)")
                    return
            time.sleep(5)
        if getattr(self, "_disk_expansions", None):
            self.fail(f"{instance_id} was auto-expanded but not re-filled within "
                      f"{wait_secs}s")
        self.log.info(f"[disk-fill] no disk auto-expansion within {wait_secs}s of the "
                      f"fill; resuming migration")

    def _stop_fill_keeper(self):
        """Stop the keeper before the fillers are removed, or it would refill the disk."""
        stop = getattr(self, "_fill_keeper_stop", None)
        if stop is None:
            return
        stop.set()
        self._fill_keeper.join(timeout=180)
        self._fill_keeper_stop = None
        self.log.info("[disk-fill] keeper stopped")

    def _remove_disk_filler(self):
        """Delete every filler file this test created. Never raises."""
        for instance_id, path in list(getattr(self, "_disk_fillers", [])):
            try:
                result = self._run_on_cluster_node(instance_id, f"rm -f {path} && sync")
                if result.get("success"):
                    self.log.info(f"Removed disk filler {instance_id}:{path}")
                    self._disk_fillers.remove((instance_id, path))
                else:
                    self.log.error(f"Failed to remove disk filler {instance_id}:{path}: "
                                   f"{result} — remove it by hand")
            except Exception as e:
                self.log.error(f"Failed to remove disk filler {instance_id}:{path}: {e} "
                               f"— remove it by hand")

    # ------------------------------------------------------------------
    # FusionMigrationFailures
    # ------------------------------------------------------------------

    def test_migration_failures_alert_disk_full(self):
        """Organic path for FusionMigrationFailures (GameDay F2, Path A).

        1. Load past the fusion threshold, freeze background migration
           (fusion_migration_rate_limit=0) and scale out, so the guest volumes stay
           attached with all their data still to migrate.
        2. Fill the main data volume of the node holding the most new guest volumes.
        3. Resume migration. Every copy onto the full volume fails, so
           ep_fusion_migration_failures climbs on that node.
        4. Sample the stats per node every `sample_interval` s and evaluate the alert's
           own condition: increase > 1000 over the last 30 samples, summed across
           buckets. Keep the fault for `alert_hold_mins` after the condition is met so
           dp-observer has time to raise the real alert.
        5. Remove the filler, then check failures stop and migration drains.

        Every sample logs, per node: guest volumes attached, migration failures (total,
        per-sample delta, 30-sample window increase, alert condition), migrated vs total
        bytes, and main-volume used/free; plus per-bucket failures on the target node.

        Capella rejects clusters with storage auto-expansion off
        (ErrClusterDiskAutoScalingNotEnabled), so the CP may grow the filled volume.
        Every sample re-checks free space and tops the fill up; any expansion is logged,
        which is itself a gameday finding. Filling the disk also trips the node's High
        Disk Usage alert.

        Parameters
        ----------
        migration_resume_rate_limit  (default 78643200, 75 MB/s)
        disk_fill_headroom_mb        (default 0)
        disk_refill_slack_mb         (default 256, free space that triggers a top-up)
        disk_refill_check_secs       (default 10, how often free space is re-checked)
        disk_expansion_wait_secs     (default 600, wait with migration frozen for the
                                      CP to auto-expand the filled volume, then re-fill)
        sample_interval              (default 60, matches dp-observer's sampling)
        alert_condition_timeout      (default 3600)
        alert_hold_mins              (default 15)
        recovery_check_mins          (default 5)
        """
        resume_rate = int(self.input.param("migration_resume_rate_limit", 78643200))
        headroom_mb = int(self.input.param("disk_fill_headroom_mb", 0))
        refill_slack_mb = int(self.input.param("disk_refill_slack_mb", 256))
        refill_check_secs = int(self.input.param("disk_refill_check_secs", 10))
        expansion_wait_secs = int(self.input.param("disk_expansion_wait_secs", 600))
        sample_interval = int(self.input.param("sample_interval", 60))
        condition_timeout = int(self.input.param("alert_condition_timeout", 3600))
        hold_secs = int(self.input.param("alert_hold_mins", 15)) * 60
        recovery_secs = int(self.input.param("recovery_check_mins", 5)) * 60
        window = self.MIGRATION_FAILURE_WINDOW_SAMPLES
        threshold = self.MIGRATION_FAILURE_THRESHOLD

        self._enable_fusion_feature_flags(self.tenant, self.cluster.id)
        self._ensure_fusion_state(self.tenant, self.cluster, "enabled")
        self._apply_fusion_config_from_params()
        self._apply_fusion_sync_threshold()
        self._load_above_threshold()

        baseline_volume_ids = {
            v for vols in self._guest_volumes_by_instance().values() for v in vols}
        if not self._pause_migration():
            self.fail("Could not freeze background migration before the rebalance; "
                      "without it migration can finish before the disk is filled")

        target = None
        with self._stage("MF1: scale out with migration frozen"):
            self.wait_for_rebalances([self._trigger_rebalance()])
            CapellaAPI.wait_until_done(
                self.pod, self.tenant, self.cluster.id, timeout=1800)
            state = CapellaAPI.get_cluster_state(self.pod, self.tenant, self.cluster.id)
            self.assertEqual(state.lower(), "healthy",
                             f"Cluster not healthy after the rebalance: {state}")
            placement = self._log_guest_volume_placement("after rebalance")
            new_attached = {
                inst: [v for v in vols if v not in baseline_volume_ids]
                for inst, vols in placement.items() if inst != "unattached"}
            new_attached = {i: v for i, v in new_attached.items() if v}
            self.assertTrue(new_attached,
                            "No guest volumes attached by this rebalance — it took the "
                            "DCP path or migration was not frozen; raise create_end or "
                            "lower fusion_threshold_gib")
            target = max(new_attached, key=lambda i: len(new_attached[i]))
            self.log.info(f"Target node {target} holds {len(new_attached[target])} "
                          f"guest volume(s) awaiting migration")
        if target is None:
            self._assert_no_stage_issues()

        self._log_migration_stats("baseline: migration frozen, disk not filled",
                                  self._sample_migration_stats(), target)
        history = {}
        condition_met_at = None
        fill_start = time.time()
        disk_full = False
        try:
            with self._stage("MF2: fill the target node's main volume"):
                filled = self._fill_main_volume(target, headroom_mb)
                self.assertGreater(filled, 0, f"Nothing was allocated on {target}")
                self._filled_volume_size = self._main_volume_space(target)[2]
                fill_start = time.time()
                self._start_fill_keeper(target, headroom_mb, refill_slack_mb,
                                        refill_check_secs, fill_start)
                self._wait_out_disk_expansion(target, expansion_wait_secs,
                                              headroom_mb, refill_slack_mb)
                self._log_migration_stats("after disk fill, migration still frozen",
                                          self._sample_migration_stats(), target)
                disk_full = True

            if not disk_full:
                # Resuming migration onto a disk that is not full proves nothing and
                # lets the guest volumes drain, wasting the scaled-out cluster.
                self._assert_no_stage_issues()

            with self._stage("MF3: resume migration onto the full volume"):
                self._set_migration_rate_limit(
                    resume_rate, "resume migration so every copy hits the full disk")
                self._migration_paused = False

            with self._stage(f"MF4: migration failures > {threshold} over "
                             f"{window} samples on {target}"):
                start = time.time()
                stop_at = start + condition_timeout
                while time.time() < stop_at:
                    sample_start = time.time()
                    stats = self._sample_migration_stats()
                    for inst, s in stats.items():
                        history.setdefault(inst, []).append(s["failures"])
                    elapsed = int(time.time() - start)
                    phase = "fault active" if condition_met_at is None else \
                        f"holding fault ({int(stop_at - time.time())}s left)"
                    self._log_migration_stats(
                        f"sample {len(history.get(target, []))}, {phase}", stats,
                        target, history=history, elapsed=elapsed,
                        interval=sample_interval)

                    target_inc = self._window_increase(history.get(target, []), window)
                    if condition_met_at is None and target_inc > threshold:
                        condition_met_at = time.time()
                        stop_at = condition_met_at + hold_secs
                        self.log.info(
                            f"[migration-stats] ALERT CONDITION MET on {target} at "
                            f"t+{elapsed}s: window increase {target_inc} > {threshold}. "
                            f"Holding the fault {hold_secs}s for dp-observer to raise "
                            f"FusionMigrationFailures")
                    if condition_met_at is None and not \
                            self._guest_volumes_by_instance().get(target):
                        self.fail(f"Migration on {target} finished before the alert "
                                  f"condition was met — the fill did not block it")
                    # Keep samples ~sample_interval apart however long the SSM reads took,
                    # so 30 samples stay ~30 min as in dp-observer.
                    time.sleep(max(0, sample_interval - (time.time() - sample_start)))

                series = history.get(target, [])
                self.assertIsNotNone(
                    condition_met_at,
                    f"ep_fusion_migration_failures on {target} never rose by more than "
                    f"{threshold} within {window} samples in {condition_timeout}s "
                    f"(window increase {self._window_increase(series, window)})")
                mins = (time.time() - start) / 60
                total = series[-1] - series[0]
                self.log.info(
                    f"[migration-stats] summary: {target} recorded {total} migration "
                    f"failures in {mins:.1f} min (~{total / mins:.0f}/min) across "
                    f"{len(self.cluster.buckets)} bucket(s); condition met "
                    f"{int(condition_met_at - start)}s after migration resumed")
        finally:
            self._stop_fill_keeper()
            expansions = getattr(self, "_disk_expansions", [])
            self.log.info(
                "[migration-stats] disk auto-expansion on the filled volume: "
                + ("; ".join(f"{t}s after the fill {a / 1024 ** 3:.2f} -> "
                             f"{b / 1024 ** 3:.2f} GiB" for t, a, b in expansions)
                   if expansions else "none"))
            self._remove_disk_filler()

        with self._stage("MF5: failures stop once the disk is freed"):
            self.sleep(60, "Let migration retry against the freed disk")
            before = self._sample_migration_stats()
            self._log_migration_stats("recovery: disk freed, start of check",
                                      before, target)
            self.sleep(recovery_secs, "Check the failure counter has stopped rising")
            after = self._sample_migration_stats()
            self._log_migration_stats(f"recovery: disk freed, after {recovery_secs}s",
                                      after, target)
            rise = after.get(target, {}).get("failures", 0) - \
                before.get(target, {}).get("failures", 0)
            self.assertEqual(rise, 0,
                             f"ep_fusion_migration_failures on {target} still rose by "
                             f"{rise} in {recovery_secs}s after the disk was freed")

        with self._stage("MF6: migration completes and guest volumes drain"):
            if any(self._guest_volumes_by_instance().values()):
                # The disk-usage growth check is meaningless here: the fill makes the
                # CP grow the volumes (in place, then a swap onto larger nodes), so the
                # used % drops below the pre-fill baseline. Only the drain is checked.
                self._validate_guest_volume_drain(baseline_du=0.0)
            else:
                self.log.info("Guest volumes already drained during the recovery check")
            self._log_migration_stats("after guest volume drain",
                                      self._sample_migration_stats(), target)

        self._assert_no_stage_issues()

    # ------------------------------------------------------------------
    # Counter alerts shared by sync / checkpoint failures
    # ------------------------------------------------------------------

    def _read_bucket_stats(self, stat_names):
        """One SSM call per KV node: the given cbstats `all` entries for every bucket,
        as strings. Returns {instance_id: {bucket: {stat: str}}}; nodes whose read
        failed are left out (and logged)."""
        self.fusion_monitor.set_admin_credentials(self.cluster)
        user = self.cluster.master.rest_username
        password = self.cluster.master.rest_password
        stat_re = "|".join(stat_names)
        cmd = "; ".join(
            f"/opt/couchbase/bin/cbstats localhost:11210 all -b {b.name} -u {user} "
            f"-p '{password}' | grep -E '^ *({stat_re}):' | sed 's/^ */{b.name} /'"
            for b in self.cluster.buckets)

        def read(instance_id):
            try:
                result = self.fusion_aws_util.ec2.run_shell_command(
                    instance_id, cmd, timeout=120)
            except Exception as e:
                return instance_id, None, f"{type(e).__name__}: {e}"
            if not result.get("success"):
                return instance_id, None, result.get("stderr", "")[:200]
            buckets = {}
            for line in result.get("stdout", "").splitlines():
                fields = line.replace(":", " ").split()
                if len(fields) == 3:
                    buckets.setdefault(fields[0], {})[fields[1]] = fields[2]
            return instance_id, buckets, None

        instances = sorted(self._kv_instance_ids())
        stats = dict()
        with ThreadPoolExecutor(max_workers=max(len(instances), 1)) as pool:
            for instance_id, buckets, err in pool.map(read, instances):
                if buckets is None:
                    self.log.warning(f"[stats] could not read {instance_id}: {err}")
                else:
                    stats[instance_id] = buckets
        return stats

    def _sample_counters(self, stat_names):
        """One SSM call per KV node: the given integer cbstats for every bucket.

        Returns {instance_id: {"buckets": {bucket: {stat: int}}, "totals": {stat: int}}},
        totals summed across buckets as dp-observer does. Nodes whose read failed are
        left out (and logged).
        """
        stats = dict()
        for instance_id, raw in self._read_bucket_stats(stat_names).items():
            buckets = {
                b: {s: int(v) for s, v in vals.items() if v.isdigit()}
                for b, vals in raw.items()}
            stats[instance_id] = {
                "buckets": buckets,
                "totals": {s: sum(b.get(s, 0) for b in buckets.values())
                           for s in stat_names}}
        return stats

    def _log_counter_stats(self, tag, label, stats, target, alert_stat, threshold,
                           window, history=None, extra_stats=(), elapsed=None):
        """Log one table per sample: the alert's counter, its window increase and the
        extra stats worth seeing next to it, per node; plus the target's per-bucket split.
        """
        now = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S UTC")
        short = alert_stat.replace("ep_fusion_", "")
        table = PrettyTable()
        table.field_names = (
            ["Node", short, "Δ last sample", f"Window Δ ({window} smp)",
             f"Alert cond (>{threshold})"]
            + [s.replace("ep_fusion_", "") for s in extra_stats])
        for inst in sorted(stats):
            totals = stats[inst]["totals"]
            series = (history or {}).get(inst, [totals[alert_stat]])
            step = series[-1] - series[-2] if len(series) > 1 else 0
            inc = self._window_increase(series, window)
            table.add_row(
                [f"{inst}{' *TARGET*' if inst == target else ''}",
                 totals[alert_stat], step, inc, "MET" if inc > threshold else "-"]
                + [totals.get(s, "-") for s in extra_stats])
        header = f"[{tag}] {label} @ {now}"
        if elapsed is not None:
            header += f" (t+{elapsed}s since the fault)"
        self.log.info(f"{header}\n{table}")
        if target in stats:
            per_bucket = ", ".join(
                f"{b}={v.get(alert_stat, 0)}"
                for b, v in sorted(stats[target]["buckets"].items()))
            self.log.info(f"[{tag}] {label}: target {target} {short} per bucket: "
                          f"{per_bucket}")

    def _watch_counter_alert(self, tag, alert_name, alert_stat, threshold, window,
                             target, extra_stats=(), also_report=None):
        """Sample every `sample_interval` s until `alert_stat` on `target` rises by more
        than `threshold` over the last `window` samples, then hold the fault
        `alert_hold_mins` so dp-observer can raise `alert_name`. Fails if the condition
        is not met within `alert_condition_timeout`.

        also_report: optional (stat, threshold, window, alert name) of a second alert
        the same fault is expected to trip; only logged, never asserted.
        """
        sample_interval = int(self.input.param("sample_interval", 60))
        condition_timeout = int(self.input.param(
            "alert_condition_timeout", (window + 30) * sample_interval))
        hold_secs = int(self.input.param("alert_hold_mins", 15)) * 60
        stats_to_read = [alert_stat] + [s for s in extra_stats if s != alert_stat]
        history, extra_history = {}, {}
        condition_met_at, also_met_at = None, None
        start = time.time()
        stop_at = start + condition_timeout
        while time.time() < stop_at:
            sample_start = time.time()
            stats = self._sample_counters(stats_to_read)
            for inst, s in stats.items():
                history.setdefault(inst, []).append(s["totals"][alert_stat])
                if also_report:
                    extra_history.setdefault(inst, []).append(
                        s["totals"].get(also_report[0], 0))
            if target not in stats:
                self.log.warning(f"[{tag}] no stats from the target {target} this sample")
            elapsed = int(time.time() - start)
            phase = "fault active" if condition_met_at is None else \
                f"holding fault ({int(stop_at - time.time())}s left)"
            self._log_counter_stats(
                tag, f"sample {len(history.get(target, []))}, {phase}", stats, target,
                alert_stat, threshold, window, history=history,
                extra_stats=extra_stats, elapsed=elapsed)

            inc = self._window_increase(history.get(target, []), window)
            if condition_met_at is None and inc > threshold:
                condition_met_at = time.time()
                stop_at = condition_met_at + hold_secs
                self.log.info(
                    f"[{tag}] ALERT CONDITION MET on {target} at t+{elapsed}s: window "
                    f"increase {inc} > {threshold}. Holding the fault {hold_secs}s for "
                    f"dp-observer to raise {alert_name}")
            if also_report and also_met_at is None:
                other = self._window_increase(extra_history.get(target, []),
                                              also_report[2])
                if other > also_report[1]:
                    also_met_at = time.time()
                    self.log.info(
                        f"[{tag}] {also_report[3]} condition also met on {target} at "
                        f"t+{elapsed}s: window increase {other} > {also_report[1]}")
            time.sleep(max(0, sample_interval - (time.time() - sample_start)))

        series = history.get(target, [])
        if condition_met_at is None and len(series) > 1:
            mins = max((time.time() - start) / 60, 1e-6)
            self.log.info(
                f"[{tag}] summary: {target} recorded {series[-1] - series[0]} "
                f"{alert_stat} in {mins:.1f} min "
                f"(~{(series[-1] - series[0]) / mins:.1f}/min) with "
                f"fusion_num_uploader_threads={self._uploader_threads}")
        if also_report and also_met_at is None:
            self.log.info(f"[{tag}] {also_report[3]} condition was NOT met on {target}")
        self.assertIsNotNone(
            condition_met_at,
            f"{alert_stat} on {target} never rose by more than {threshold} within "
            f"{window} samples in {condition_timeout}s (window increase "
            f"{self._window_increase(series, window)}, series tail {series[-5:]})")
        mins = max((time.time() - start) / 60, 1e-6)
        total = series[-1] - series[0] if series else 0
        self.log.info(
            f"[{tag}] summary: {target} recorded {total} {alert_stat} in {mins:.1f} min "
            f"(~{total / mins:.0f}/min) across {len(self.cluster.buckets)} bucket(s) "
            f"with fusion_num_uploader_threads={self._uploader_threads}; "
            f"condition met {int(condition_met_at - start)}s after the fault")

    def _assert_counter_stops(self, tag, alert_stat, target, extra_stats=()):
        """After the fault is removed the counter on `target` must stop rising."""
        recovery_secs = int(self.input.param("recovery_check_mins", 5)) * 60
        stats_to_read = [alert_stat] + [s for s in extra_stats if s != alert_stat]
        self.sleep(60, "Let in-flight operations retry against the restored path")
        before = self._sample_counters(stats_to_read)
        self._log_counter_stats(tag, "recovery: fault removed, start of check", before,
                                target, alert_stat, 0, 1, extra_stats=extra_stats)
        self.sleep(recovery_secs, f"Check {alert_stat} has stopped rising")
        after = self._sample_counters(stats_to_read)
        self._log_counter_stats(tag, f"recovery: after {recovery_secs}s", after, target,
                                alert_stat, 0, 1, extra_stats=extra_stats)
        self.assertIn(target, before, f"Could not read {alert_stat} on {target}")
        self.assertIn(target, after, f"Could not read {alert_stat} on {target}")
        rise = after[target]["totals"][alert_stat] - before[target]["totals"][alert_stat]
        self.assertEqual(rise, 0, f"{alert_stat} on {target} still rose by {rise} in "
                                  f"{recovery_secs}s after the fault was removed")

    # ------------------------------------------------------------------
    # Node-level network faults (iptables over SSM)
    # ------------------------------------------------------------------

    def _install_iptables_block(self, instance_id, chain, rules, binary="iptables"):
        """Put `rules` (each the arguments of one `<binary> -A <chain>`) in a dedicated
        chain jumped to from OUTPUT, so removal is one flush. `binary` is iptables or
        ip6tables. Installs iptables first if the image lacks it (before the block,
        while the repos are still reachable). Returns the number of rules in the chain.
        """
        self._iptables_blocks.append((instance_id, chain, binary))
        script = "\n".join(
            ["set -e",
             f"command -v {binary} >/dev/null || "
             "(dnf -y -q install iptables-nft || yum -y -q install iptables) >/dev/null",
             f"{binary} -N {chain} 2>/dev/null || {binary} -F {chain}"]
            + [f"{binary} -A {chain} {r}" for r in rules]
            + [f"{binary} -C OUTPUT -j {chain} 2>/dev/null || "
               f"{binary} -I OUTPUT 1 -j {chain}",
               f"echo RULES=$({binary} -S {chain} | grep -c -- '-A {chain}')"])
        result = self._run_on_cluster_node(instance_id, script, timeout=180)
        count = None
        for line in result.get("stdout", "").splitlines():
            if line.startswith("RULES="):
                count = int(line.split("=", 1)[1])
        if not result.get("success") or count != len(rules):
            raise Exception(f"{binary} chain {chain} on {instance_id}: expected "
                            f"{len(rules)} rules, got {count}: {result}")
        self.log.info(f"[fault] {binary} {chain} installed on {instance_id} with "
                      f"{count} rule(s)")
        return count

    def _remove_iptables_block(self, instance_id, chain, binary="iptables"):
        """Unhook and delete `chain`. Returns True when the node confirms it is gone."""
        script = (f"while {binary} -D OUTPUT -j {chain} 2>/dev/null; do :; done; "
                  f"{binary} -F {chain} 2>/dev/null; {binary} -X {chain} 2>/dev/null; "
                  f"{binary} -S {chain} >/dev/null 2>&1 && echo STILL_THERE || echo GONE")
        result = self._run_on_cluster_node(instance_id, script, timeout=60)
        gone = "GONE" in result.get("stdout", "")
        if gone:
            self.log.info(f"[fault] {binary} {chain} removed from {instance_id}")
        return gone

    def _remove_all_iptables_blocks(self):
        """Remove every block this test installed. Never raises."""
        for block in list(getattr(self, "_iptables_blocks", [])):
            instance_id, chain, binary = block
            try:
                if self._remove_iptables_block(instance_id, chain, binary):
                    self._iptables_blocks.remove(block)
                else:
                    self.log.error(f"[fault] could not remove {chain} on {instance_id} "
                                   f"— remove it by hand: {binary} -D OUTPUT -j {chain}; "
                                   f"{binary} -F {chain}; {binary} -X {chain}")
            except Exception as e:
                self.log.error(f"[fault] could not remove {binary} {chain} on "
                               f"{instance_id}: {e} — remove it by hand")

    def _memcached_user(self, instance_id):
        result = self._run_on_cluster_node(
            instance_id, "ps -o user= -C memcached | head -1")
        user = result.get("stdout", "").strip()
        if not result.get("success") or not user:
            raise Exception(f"Could not find the memcached user on {instance_id}: {result}")
        return user

    def _s3_ipv4_ranges(self):
        """AWS's published S3 IPv4 prefixes for the cluster's region."""
        with urllib.request.urlopen(self.AWS_IP_RANGES_URL, timeout=30) as resp:
            ranges = json.load(resp)
        cidrs = sorted({p["ip_prefix"] for p in ranges.get("prefixes", [])
                        if p.get("service") == "S3"
                        and p.get("region") == self.aws_region})
        if not cidrs:
            raise Exception(f"No S3 IPv4 prefixes published for {self.aws_region}")
        return cidrs

    def _s3_probe(self, instance_id, user, host):
        """HTTP status of an HTTPS request to `host` made as `user` (000 = no connection)."""
        result = self._run_on_cluster_node(
            instance_id,
            f"runuser -u {user} -- curl -s -o /dev/null -m 10 -w '%{{http_code}}' "
            f"https://{host}/ || true", timeout=60)
        return result.get("stdout", "").strip()[-3:]

    def _block_s3_for_memcached(self, instance_id):
        """Reject the memcached user's TCP traffic to S3 on one node.

        Covers AWS's published S3 ranges for the region plus whatever the log store
        hostnames resolve to on the node, which catches a VPC interface endpoint's
        private IPs. Only that user is matched, so SSM, dp-agent and package installs
        keep working. REJECT with a reset makes each upload fail at once instead of
        timing out, so failures accrue as fast as the uploader retries.
        """
        user = self._memcached_user(instance_id)
        bucket = self._get_s3_bucket_name_from_uri(self.cluster)
        hosts = [f"s3.{self.aws_region}.amazonaws.com"]
        if bucket:
            hosts.insert(0, f"{bucket}.s3.{self.aws_region}.amazonaws.com")
        resolved = self._run_on_cluster_node(
            instance_id, f"getent ahostsv4 {' '.join(hosts)} | awk '{{print $1}}' "
                         f"| sort -u")
        resolved_ips = [ip for ip in resolved.get("stdout", "").split()
                        if ip.count(".") == 3]
        cidrs = self._s3_ipv4_ranges()
        targets = cidrs + [f"{ip}/32" for ip in resolved_ips]
        self.log.info(f"[fault] blocking S3 for user {user} on {instance_id}: "
                      f"{len(cidrs)} published {self.aws_region} S3 prefixes + "
                      f"resolved {resolved_ips} for {hosts}")
        before = self._s3_probe(instance_id, user, hosts[0])
        self._install_iptables_block(
            instance_id, self.S3_BLOCK_CHAIN,
            [f"-p tcp -d {c} -m owner --uid-owner {user} "
             f"-j REJECT --reject-with tcp-reset" for c in targets])
        after = self._s3_probe(instance_id, user, hosts[0])
        root = self._run_on_cluster_node(
            instance_id, f"curl -s -o /dev/null -m 10 -w '%{{http_code}}' "
                         f"https://{hosts[0]}/ || true", timeout=60)
        self.log.info(f"[fault] S3 probe to {hosts[0]}: as {user} before={before} "
                      f"after={after}; as root after={root.get('stdout', '').strip()}")
        if before == "000":
            self.log.warning(f"[fault] {user} could not reach S3 even before the block, "
                             f"so the probe proves nothing; relying on the sync counter")
        self.assertEqual(after, "000",
                         f"{user} on {instance_id} still reaches {hosts[0]} "
                         f"(HTTP {after}) with the block in place")

    def _metadata_store_endpoint(self, instance_id):
        """(host, port) of the Fusion MetadataStore as memcached on `instance_id` has it.

        Read from the bucket's magma_fusion_metadatastore_uri (cbstats), e.g.
        chronicle://localhost:8091. `metadata_store_port` overrides the port; if the
        stat cannot be read the default is localhost:<DEFAULT_METADATA_STORE_PORT>.
        """
        override = self.input.param("metadata_store_port", None)
        self.fusion_monitor.set_admin_credentials(self.cluster)
        bucket = self.cluster.buckets[0].name
        # Run directly (not _run_on_cluster_node) so the password is not logged.
        result = self.fusion_aws_util.ec2.run_shell_command(
            instance_id,
            f"/opt/couchbase/bin/cbstats localhost:11210 all -b {bucket} "
            f"-u {self.cluster.master.rest_username} "
            f"-p '{self.cluster.master.rest_password}' "
            f"| grep -E '^ *{self.METADATA_STORE_URI_STAT}:'", timeout=60)
        line = result.get("stdout", "").strip()
        uri = line.split(":", 1)[1].strip() if ":" in line else ""
        match = re.search(r"://\[?([^\]/:]+)\]?:(\d+)", uri)
        host, port = (match.group(1), int(match.group(2))) if match else \
            ("localhost", self.DEFAULT_METADATA_STORE_PORT)
        if override:
            port = int(override)
        self.log.info(f"[fault] {instance_id}: {self.METADATA_STORE_URI_STAT}={uri!r} "
                      f"-> blocking {host}:{port}"
                      f"{' (metadata_store_port override)' if override else ''}"
                      f"{'' if match else ' (stat not read; using the default)'}")
        return host, port

    def _http_probe(self, instance_id, url, user=None):
        """HTTP status of a GET to `url` from the node, optionally as `user`
        (000 = no connection)."""
        prefix = f"runuser -u {user} -- " if user else ""
        result = self._run_on_cluster_node(
            instance_id,
            f"{prefix}curl -s -g -o /dev/null -m 5 -w '%{{http_code}}' '{url}' || true",
            timeout=60)
        return result.get("stdout", "").strip()[-3:]

    def _block_chronicle_for_uploader(self, instance_id):
        """Cut memcached on one node off from the Fusion MetadataStore (Chronicle).

        Rohan: checkpoint failures need Chronicle blocked, not S3. The uploader
        reaches Chronicle over HTTP via ns_server's REST port on the same node
        (magma_fusion_metadatastore_uri, normally chronicle://localhost:8091), so the
        block rejects TCP from the memcached user to that port on loopback, IPv4 and
        IPv6, since localhost may resolve to ::1.

        iptables cannot tell memcached from other processes of the same user, so
        anything else running as that user that calls ns_server REST locally loses
        it too; the established connections to the port are logged first so the run
        shows what else was affected. Only loopback is matched: inter-node ns_server
        traffic, and requests from other users (root, SSM, dp-agent if separate),
        keep working.
        """
        user = self._memcached_user(instance_id)
        host, port = self._metadata_store_endpoint(instance_id)
        self._run_on_cluster_node(
            instance_id,
            f"echo '--- local connections to :{port} (process, user)'; "
            f"ss -tnpH state established '( dport = :{port} )' 2>/dev/null "
            f"| grep -oE 'users:\\(\\(\"[^\"]+\",pid=[0-9]+' "
            f"| sed -E 's/users:\\(\\(\"([^\"]+)\",pid=([0-9]+)/\\1 \\2/' "
            f"| while read c p; do echo \"$c $(ps -o user= -p $p)\"; done "
            f"| sort | uniq -c; "
            f"echo '--- processes running as {user}'; "
            f"ps -o comm= -u {user} | sort | uniq -c", timeout=60)
        loopback = host in ("localhost", "127.0.0.1", "::1")
        v4_dest = "127.0.0.1" if loopback else host
        before = self._http_probe(instance_id, f"http://{v4_dest}:{port}/_metakv2/",
                                  user=user)
        v4_rule = (f"{'-o lo ' if loopback else ''}-p tcp -d {v4_dest} --dport {port} "
                   f"-m owner --uid-owner {user} -j REJECT --reject-with tcp-reset")
        self._install_iptables_block(instance_id, self.CHRONICLE_BLOCK_CHAIN, [v4_rule])
        if loopback:
            self._install_iptables_block(
                instance_id, self.CHRONICLE_BLOCK_CHAIN,
                [f"-o lo -p tcp -d ::1 --dport {port} -m owner --uid-owner {user} "
                 f"-j REJECT --reject-with tcp-reset"], binary="ip6tables")
        after_v4 = self._http_probe(instance_id, f"http://{v4_dest}:{port}/_metakv2/",
                                    user=user)
        after_name = self._http_probe(instance_id, f"http://{host}:{port}/_metakv2/",
                                      user=user) if loopback else after_v4
        root = self._http_probe(instance_id, f"http://{v4_dest}:{port}/_metakv2/")
        self.log.info(f"[fault] MetadataStore probe {host}:{port} as {user}: "
                      f"before={before} after={after_v4} (via {host}: {after_name}); "
                      f"as root after={root}")
        if before == "000":
            self.log.warning(f"[fault] {user} could not reach {v4_dest}:{port} even "
                             f"before the block, so the probe proves nothing; relying "
                             f"on the checkpoint counter")
        self.assertEqual(after_v4, "000", f"{user} on {instance_id} still reaches "
                                          f"{v4_dest}:{port} (HTTP {after_v4})")
        self.assertEqual(after_name, "000", f"{user} on {instance_id} still reaches "
                                            f"{host}:{port} (HTTP {after_name})")
        self.assertNotEqual(root, "000", f"root can no longer reach {v4_dest}:{port} on "
                                         f"{instance_id}; the block is broader than "
                                         f"intended")

    # ------------------------------------------------------------------
    # fusion_num_uploader_threads
    # ------------------------------------------------------------------

    def _get_memcached_global(self):
        self.fusion_monitor.set_admin_credentials(self.cluster)
        status, content = ClusterRestAPI(
            self.cluster.master).manage_global_memcached_setting()
        if not status or not isinstance(content, dict):
            raise Exception(f"GET memcached global settings failed: {content}")
        return content

    def _uploader_threads_on_nodes(self):
        """{instance_id: (from, to) of the last "Change fusion num uploader threads"
        line in that node's memcached log} — memcached's own confirmation that it
        applied the setting. None if no such line (or the read failed).

        memcached.json cannot be read for this: on 8.x it is encrypted at rest.
        """
        cmd = (f"grep -ah 'Change fusion num uploader threads' {self.MEMCACHED_LOGS} "
               f"2>/dev/null | sort | tail -1")

        def read(instance_id):
            try:
                result = self.fusion_aws_util.ec2.run_shell_command(
                    instance_id, cmd, timeout=60)
            except Exception as e:
                self.log.warning(f"[threads] {instance_id}: {type(e).__name__}: {e}")
                return instance_id, None
            match = re.search(r'"from":\s*(\d+),\s*"to":\s*(\d+)',
                              result.get("stdout", ""))
            return instance_id, (int(match.group(1)), int(match.group(2))) \
                if match else None

        instances = sorted(self._kv_instance_ids())
        with ThreadPoolExecutor(max_workers=max(len(instances), 1)) as pool:
            return dict(pool.map(read, instances))

    def _apply_uploader_threads(self):
        """Set fusion_num_uploader_threads cluster-wide and verify it took.

        Param `fusion_num_uploader_threads` (default 64; 0 leaves the cluster alone).
        Verified twice: the REST read-back, then memcached's own log line
        ("Change fusion num uploader threads {from, to}") on every KV node, polled for
        up to `uploader_threads_verify_secs` (default 120) since ns_server pushes it
        to memcached asynchronously. Raises if either disagrees. The prior value is
        put back in tearDown; GET omits the key while it is at the default, so the
        prior is taken from the log's "from" when REST does not report it. On
        Capella the same setting is a Fleet Manager setting modification (Global
        Memcached -> Fusion Num Uploader Threads).
        """
        threads = int(self.input.param("fusion_num_uploader_threads",
                                       self.DEFAULT_UPLOADER_THREADS) or 0)
        if threads <= 0:
            current = self._get_memcached_global().get("fusion_num_uploader_threads")
            self.log.info(f"[threads] fusion_num_uploader_threads left as the cluster "
                          f"has it: {current}")
            return current
        prior = self._get_memcached_global().get("fusion_num_uploader_threads")
        self.log.info(f"[threads] fusion_num_uploader_threads before: "
                      f"{prior if prior is not None else 'not reported (default)'}; "
                      f"setting {threads}")
        if prior == threads:
            self.log.info("[threads] already set; nothing to change")
            return threads
        self.fusion_monitor.set_admin_credentials(self.cluster)
        status, content = ClusterRestAPI(
            self.cluster.master).manage_global_memcached_setting(
                fusion_num_uploader_threads=threads)
        if not status:
            raise Exception(f"POST fusion_num_uploader_threads={threads} failed: "
                            f"{content}")
        self._prior_uploader_threads = prior
        applied = self._get_memcached_global().get("fusion_num_uploader_threads")
        if applied != threads:
            raise Exception(f"fusion_num_uploader_threads read back as {applied} over "
                            f"REST, expected {threads}")
        self.log.info(f"[threads] REST read-back: fusion_num_uploader_threads={applied}")

        deadline = time.time() + int(self.input.param("uploader_threads_verify_secs",
                                                      120))
        while True:
            on_nodes = self._uploader_threads_on_nodes()
            if on_nodes and all(v and v[1] == threads for v in on_nodes.values()):
                break
            if time.time() >= deadline:
                raise Exception(
                    f"memcached did not log fusion_num_uploader_threads -> {threads} on "
                    f"every KV node within the verify window: {on_nodes} "
                    f"(instance: (from, to), None = no change logged)")
            time.sleep(10)
        if self._prior_uploader_threads is None:
            froms = {v[0] for v in on_nodes.values()}
            if len(froms) == 1:
                self._prior_uploader_threads = froms.pop()
        self.log.info(f"[threads] memcached applied it on every KV node (from, to): "
                      f"{on_nodes}; tearDown restores "
                      f"{self._prior_uploader_threads}")
        return threads

    def _restore_uploader_threads(self):
        """Put back the fusion_num_uploader_threads this test replaced. Never raises."""
        prior = getattr(self, "_prior_uploader_threads", None)
        if prior is None:
            return
        try:
            self.fusion_monitor.set_admin_credentials(self.cluster)
            status, content = ClusterRestAPI(
                self.cluster.master).manage_global_memcached_setting(
                    fusion_num_uploader_threads=prior)
            if status:
                self.log.info(f"[threads] restored fusion_num_uploader_threads={prior}")
                self._prior_uploader_threads = None
            else:
                self.log.error(f"[threads] could not restore fusion_num_uploader_threads"
                               f"={prior}: {content}")
        except Exception as e:
            self.log.error(f"[threads] could not restore fusion_num_uploader_threads="
                           f"{prior}: {e}")

    def _start_continuous_update_load(self, label):
        """Keep the update workload running until _stop_continuous_update_load.

        _start_background_load runs ONE pass of updates over [0, create_end) and then
        stops (~1M updates at 20k ops/s is under a minute). The window alerts need
        writes for hours, so a daemon thread starts a new pass each time the previous
        one finishes. Returns True if the first pass started.
        """
        # Each pass overwrites bucket.original_ops with the rate the previous pass
        # set, so keep the real originals here and put them back on stop.
        self._alert_bg_orig_ops = {b.name: b.loadDefn.get("ops")
                                   for b in self.cluster.buckets}
        first = self._start_background_load(label)
        if not first:
            return False
        self._alert_bg_tasks = first
        stop = threading.Event()
        self._alert_bg_stop = stop

        def loop():
            passes = 1
            tasks = first
            while not stop.is_set():
                for task in tasks:
                    try:
                        JavaDocLoaderUtils.doc_loading_tm.get_task_result(task)
                    except Exception as e:
                        self.log.warning(f"[bg-load] {label}: pass {passes} task "
                                         f"{getattr(task, 'thread_name', task)}: {e}")
                if stop.is_set():
                    break
                tasks = self._start_background_load(label)
                if not tasks:
                    self.log.error(f"[bg-load] {label}: pass {passes + 1} did not start; "
                                   f"retrying in 60s")
                    stop.wait(60)
                    tasks = []
                    continue
                passes += 1
                self._alert_bg_tasks = tasks
                if passes % 10 == 0:
                    self.log.info(f"[bg-load] {label}: pass {passes} started")
            self.log.info(f"[bg-load] {label}: continuous load ended after {passes} "
                          f"pass(es)")

        self._alert_bg_thread = threading.Thread(
            target=loop, name="alert-continuous-load", daemon=True)
        self._alert_bg_thread.start()
        return True

    def _stop_continuous_update_load(self, label):
        """Stop the continuous workload and its current pass. Never raises."""
        stop, thread = self._alert_bg_stop, self._alert_bg_thread
        if stop is None:
            return
        stop.set()
        self._stop_background_load(self._alert_bg_tasks, label)
        if thread is not None:
            thread.join(timeout=300)
            if thread.is_alive():
                self.log.warning(f"[bg-load] {label}: loop thread still alive after 300s")
        # A pass the loop started between stop.set() and the join is stopped here.
        self._stop_background_load(self._alert_bg_tasks, label)
        for bucket in self.cluster.buckets:
            if bucket.name in self._alert_bg_orig_ops:
                bucket.loadDefn["ops"] = self._alert_bg_orig_ops[bucket.name]
                bucket.original_ops = self._alert_bg_orig_ops[bucket.name]
        self._alert_bg_tasks = []
        self._alert_bg_stop = None
        self._alert_bg_thread = None

    def _prepare_counter_alert_cluster(self, tag):
        """Fusion on, uploader threads set, data loaded and synced, update workload
        running. Returns the target node: the KV instance the fault is applied to."""
        self._enable_fusion_feature_flags(self.tenant, self.cluster.id)
        self._ensure_fusion_state(self.tenant, self.cluster, "enabled")
        self._apply_fusion_config_from_params()
        self._uploader_threads = self._apply_uploader_threads()
        self._load_above_threshold()
        target = sorted(self._kv_instance_ids())[0]
        self.log.info(f"[{tag}] fault target: {target}")
        self._alert_bg_tasks = self._start_background_load(f"{tag} workload")
        if not self._alert_bg_tasks:
            self.fail("The update workload did not start; without new writes there is "
                      "little for the uploader to sync and the counter may never move")
        return target

    def _run_counter_alert(self, tag, alert_name, alert_stat, threshold, window,
                           install_fault, extra_stats=(), also_report=None):
        """Shared flow: prepare, baseline, inject fault, watch, remove, check recovery."""
        stats_to_read = [alert_stat] + [s for s in extra_stats if s != alert_stat]
        target = self._prepare_counter_alert_cluster(tag)
        try:
            self.sleep(int(self.input.param("baseline_secs", 120)),
                       "Let the workload settle before the baseline sample")
            self._log_counter_stats(tag, "baseline: no fault",
                                    self._sample_counters(stats_to_read), target,
                                    alert_stat, threshold, window,
                                    extra_stats=extra_stats)
            fault_on = False
            try:
                with self._stage(f"{tag}1: inject the fault on {target}"):
                    install_fault(target)
                    fault_on = True
                if not fault_on:
                    self._assert_no_stage_issues()
                with self._stage(f"{tag}2: {alert_stat} > {threshold} over {window} "
                                 f"samples on {target}"):
                    self._watch_counter_alert(tag, alert_name, alert_stat, threshold,
                                              window, target, extra_stats=extra_stats,
                                              also_report=also_report)
            finally:
                self._remove_all_iptables_blocks()
            with self._stage(f"{tag}3: {alert_stat} stops once the fault is removed"):
                self._assert_counter_stops(tag, alert_stat, target,
                                           extra_stats=extra_stats)
        finally:
            self._stop_background_load(self._alert_bg_tasks, f"{tag} workload")
            self._alert_bg_tasks = []
        self._assert_no_stage_issues()

    # ------------------------------------------------------------------
    # FusionSyncFailures
    # ------------------------------------------------------------------

    def test_sync_failures_alert_s3_blocked(self):
        """Organic path for FusionSyncFailures (GameDay F1, Path A).

        1. Enable Fusion, load data and let it sync, then keep an update workload
           running so the uploader always has new data to push.
        2. On one KV node, reject the memcached user's TCP traffic to S3 (iptables
           over SSM; the region's published S3 prefixes plus the log store hostnames
           as resolved on the node). Probe S3 as that user to prove the block.
        3. Sample every `sample_interval` s until ep_fusion_sync_failures, summed
           across buckets on that node, rises by more than 1000 over the last 60
           samples; hold the fault `alert_hold_mins` for dp-observer.
        4. Remove the block; the counter must stop rising.

        Parameters
        ----------
        sample_interval          (default 60, matches dp-observer's sampling)
        alert_condition_timeout  (default (60 + 30) samples)
        alert_hold_mins          (default 15)
        recovery_check_mins      (default 5)
        baseline_secs            (default 120)
        rebl_ops_rate            (default 5000, update workload ops/s)
        fusion_num_uploader_threads (default 64; 0 = leave the cluster's value)
        uploader_threads_verify_secs (default 120)
        """
        self._run_counter_alert(
            "SF", "FusionSyncFailures", self.SYNC_FAILURES,
            self.SYNC_FAILURE_THRESHOLD, self.SYNC_FAILURE_WINDOW_SAMPLES,
            self._block_s3_for_memcached,
            extra_stats=(self.SYNCS, self.CHECKPOINT_FAILURES))

    # ------------------------------------------------------------------
    # FusionCheckpointFailures
    # ------------------------------------------------------------------

    def test_checkpoint_failures_alert_chronicle_blocked(self):
        """Organic path for FusionCheckpointFailures (GameDay F3, Path A).

        Rohan: checkpoint failures need Chronicle access blocked, not S3; when they
        fire, sync failures fire too. The uploader reaches Chronicle (the Fusion
        MetadataStore) over HTTP through ns_server's REST port on the same node, as
        given by magma_fusion_metadatastore_uri (normally chronicle://localhost:8091).
        FusionSyncFailures' condition is reported alongside but not asserted.

        1. As the sync test: uploader threads set, Fusion on, data synced, update
           workload running.
        2. On one KV node, reject TCP from the memcached user to that port on
           loopback (IPv4 and IPv6); probe it as that user (must fail) and as root
           (must still work). Local connections to the port are logged first, since
           other processes of the same user lose local REST access too.
        3. Sample until ep_fusion_checkpoint_failures, summed across buckets on that
           node, rises by more than 1500 over the last 120 samples (~2 h); hold the
           fault `alert_hold_mins`.
        4. Remove the block; the counter must stop rising.

        Parameters
        ----------
        metadata_store_port      (default: read from the node, else 8091)
        fusion_num_uploader_threads (default 64; 0 = leave the cluster's value)
        sample_interval          (default 60)
        alert_condition_timeout  (default (120 + 30) samples)
        alert_hold_mins          (default 15)
        recovery_check_mins      (default 5)
        """
        self._run_counter_alert(
            "CF", "FusionCheckpointFailures", self.CHECKPOINT_FAILURES,
            self.CHECKPOINT_FAILURE_THRESHOLD, self.CHECKPOINT_FAILURE_WINDOW_SAMPLES,
            self._block_chronicle_for_uploader,
            extra_stats=(self.SYNC_FAILURES, self.SYNCS),
            also_report=(self.SYNC_FAILURES, self.SYNC_FAILURE_THRESHOLD,
                         self.SYNC_FAILURE_WINDOW_SAMPLES, "FusionSyncFailures"))

    # ------------------------------------------------------------------
    # Bucket-level magma Fusion settings (ns_server ?internal=1)
    # ------------------------------------------------------------------

    @staticmethod
    def _same_setting(actual, expected):
        """cbstats prints floats as stored (0.9 may read back as 0.9 or 0.8999...)."""
        try:
            return abs(float(actual) - float(expected)) < 1e-3
        except (TypeError, ValueError):
            return str(actual) == str(expected)

    def _bucket_setting_on_nodes(self, stat):
        """{instance_id: {bucket: value str or None}} for one config stat."""
        raw = self._read_bucket_stats([stat])
        return {inst: {b.name: buckets.get(b.name, {}).get(stat)
                       for b in self.cluster.buckets}
                for inst, buckets in raw.items()}

    def _post_bucket_setting(self, bucket_name, rest_key, value):
        """POST /pools/default/buckets/<b>?internal=1 with one key. ns_server answers
        200 with an empty body on success and a JSON "errors" map otherwise (e.g.
        "stof" for a value memcached cannot parse)."""
        self.fusion_monitor.set_admin_credentials(self.cluster)
        rest = BucketRestApi(self.cluster.master)
        api = f"{rest.base_url}/pools/default/buckets/{quote(bucket_name)}?internal=1"
        status, content, _ = rest.request(api, "POST", params={rest_key: str(value)})
        if not status or (isinstance(content, dict) and content.get("errors")):
            errors = content.get("errors") if isinstance(content, dict) else content
            raise Exception(f"POST {rest_key}={value} on bucket {bucket_name} was "
                            f"rejected: {errors}")

    def _set_bucket_setting(self, setting, value):
        """Set a magma Fusion bucket setting on every bucket and verify it in cbstats on
        every KV node (polled for `bucket_setting_verify_secs`, default 120). One key
        per POST: a two-key POST was seen to drop one of them silently. The prior
        value is recorded once per bucket and put back in tearDown.
        """
        rest_key, stat = setting
        before = self._bucket_setting_on_nodes(stat)
        for bucket in self.cluster.buckets:
            values = {v.get(bucket.name) for v in before.values()} - {None}
            if (bucket.name, rest_key) not in self._prior_bucket_settings \
                    and len(values) == 1:
                self._prior_bucket_settings[(bucket.name, rest_key)] = values.pop()
            self._post_bucket_setting(bucket.name, rest_key, value)
        self.log.info(f"[settings] {rest_key}={value} posted to "
                      f"{len(self.cluster.buckets)} bucket(s); before: {before}")

        deadline = time.time() + int(self.input.param("bucket_setting_verify_secs", 120))
        while True:
            on_nodes = self._bucket_setting_on_nodes(stat)
            if on_nodes and all(self._same_setting(v, value)
                                for buckets in on_nodes.values()
                                for v in buckets.values()):
                break
            if time.time() >= deadline:
                raise Exception(f"{stat} did not read back as {value} on every bucket "
                                f"and KV node: {on_nodes}")
            time.sleep(10)
        self.log.info(f"[settings] {stat}={value} confirmed in cbstats on "
                      f"{len(on_nodes)} KV node(s)")

    def _restore_bucket_settings(self):
        """Put back the bucket settings this test changed. Never raises."""
        for (bucket_name, rest_key), prior in list(self._prior_bucket_settings.items()):
            try:
                self._post_bucket_setting(bucket_name, rest_key, prior)
                self.log.info(f"[settings] restored {rest_key}={prior} on {bucket_name}")
                del self._prior_bucket_settings[(bucket_name, rest_key)]
            except Exception as e:
                self.log.error(f"[settings] could not restore {rest_key}={prior} on "
                               f"{bucket_name}: {e}")

    # ------------------------------------------------------------------
    # Window alerts evaluated per node or per (node, bucket)
    # ------------------------------------------------------------------

    @staticmethod
    def _trailing(series, predicate):
        """Number of consecutive samples at the end of `series` that satisfy it."""
        count = 0
        for value in reversed(series):
            if not predicate(value):
                break
            count += 1
        return count

    def _watch_window_alert(self, tag, alert_name, stat_names, values_fn, columns,
                            row_fn, is_met, window, condition_timeout,
                            early_check=None):
        """Sample every `sample_interval` s until `is_met(series)` holds for some key,
        then keep the condition `alert_hold_mins` so dp-observer can raise
        `alert_name`. Fails if it is never met within `condition_timeout`.

        values_fn(stats) -> {key: value} per sample, key an instance id or an
        (instance id, bucket) pair; row_fn(series) -> the `columns` for the table.
        early_check: (after_samples, fn(history) -> problem str or None) to fail fast
        when the condition clearly cannot be reached.
        Tables are logged for the first 10 samples, then every `table_log_every`.
        Returns (key, seconds until met, history).
        """
        sample_interval = int(self.input.param("sample_interval", 60))
        hold_secs = int(self.input.param("alert_hold_mins", 15)) * 60
        log_every = max(int(self.input.param("table_log_every", 10)), 1)
        history = {}
        met_key, met_at, samples = None, None, 0
        start = time.time()
        stop_at = start + condition_timeout
        while time.time() < stop_at:
            sample_start = time.time()
            stats = self._sample_counters(stat_names)
            for key, value in values_fn(stats).items():
                history.setdefault(key, []).append(value)
            samples += 1
            if samples == 1 and not history:
                self.fail(f"[{tag}] none of {stat_names} were reported by any KV node")
            elapsed = int(time.time() - start)

            newly_met = None
            if met_key is None:
                newly_met = next((k for k in sorted(history) if is_met(history[k])),
                                 None)
            if samples <= 10 or samples % log_every == 0 or newly_met is not None:
                table = PrettyTable()
                table.field_names = ["Key"] + list(columns) + ["Alert cond"]
                for key in sorted(history):
                    label = "/".join(key) if isinstance(key, tuple) else key
                    table.add_row([label] + list(row_fn(history[key]))
                                  + ["MET" if is_met(history[key]) else "-"])
                now = datetime.datetime.now(datetime.timezone.utc).strftime(
                    "%H:%M:%S UTC")
                phase = "waiting" if met_key is None and newly_met is None else \
                    "holding"
                self.log.info(f"[{tag}] sample {samples} ({phase}) @ {now} "
                              f"(t+{elapsed}s)\n{table}")

            if newly_met is not None:
                met_key, met_at = newly_met, time.time()
                stop_at = met_at + hold_secs
                self.log.info(f"[{tag}] ALERT CONDITION MET for {newly_met} at "
                              f"t+{elapsed}s after {samples} samples. Holding "
                              f"{hold_secs}s for dp-observer to raise {alert_name}")
            elif met_key is None and early_check and samples == early_check[0]:
                problem = early_check[1](history)
                if problem:
                    self.fail(f"[{tag}] {problem}")
            time.sleep(max(0, sample_interval - (time.time() - sample_start)))

        self.assertIsNotNone(
            met_key, f"{alert_name} condition was not met for any node within "
                     f"{condition_timeout}s ({samples} samples, window {window})")
        return met_key, int(met_at - start), history

    def _prepare_bucket_alert_cluster(self, tag):
        """Fusion on, config from params, data loaded and synced to the log store."""
        self._enable_fusion_feature_flags(self.tenant, self.cluster.id)
        self._ensure_fusion_state(self.tenant, self.cluster, "enabled")
        self._apply_fusion_config_from_params()
        self._load_above_threshold()
        self.log.info(f"[{tag}] cluster prepared: {len(self.cluster.buckets)} "
                      f"bucket(s) on {len(self._kv_instance_ids())} KV node(s)")

    # ------------------------------------------------------------------
    # FusionUploaderProgressDifference
    # ------------------------------------------------------------------

    def _uploader_progress_by_node(self, stats):
        """{instance: (magma active bytes, log store data - garbage bytes)}, summed
        over the buckets that report all three stats, as the inspector does."""
        out = {}
        for inst, s in stats.items():
            magma = net = 0
            for vals in s["buckets"].values():
                if all(k in vals for k in (self.MAGMA_ACTIVE_DISK, self.LOG_STORE_DATA,
                                           self.LOG_STORE_GARBAGE)):
                    magma += vals[self.MAGMA_ACTIVE_DISK]
                    net += vals[self.LOG_STORE_DATA] - vals[self.LOG_STORE_GARBAGE]
            if magma:
                out[inst] = (magma, net)
        return out

    @staticmethod
    def _progress_gap(value):
        magma, net = value
        diff = abs(magma - net)
        return diff, 100.0 * diff / magma

    def _log_uploader_progress(self, tag, label, stats):
        gib = 1024 ** 3
        table = PrettyTable()
        table.field_names = ["Node", "magma active GiB", "log store net GiB",
                             "diff GiB", "diff %"]
        for inst, value in sorted(self._uploader_progress_by_node(stats).items()):
            diff, pct = self._progress_gap(value)
            table.add_row([inst, f"{value[0] / gib:.1f}", f"{value[1] / gib:.1f}",
                           f"{diff / gib:.1f}", f"{pct:.1f}"])
        self.log.info(f"[{tag}] {label}\n{table}")

    def test_uploader_progress_difference_alert_upload_stalled(self):
        """Organic path for FusionUploaderProgressDifference.

        The alert compares, per node, magma's active disk usage with what the log
        store holds for it (data - garbage). Uploads are stalled by raising the
        bucket's Fusion upload interval, so new writes land on local disk only.

        1. Enable Fusion, load `create_end` docs and let them sync.
        2. Set magmaFusionUploadInterval to `stall_upload_interval_secs` (default
           86400) on every bucket over ?internal=1; verify in cbstats on every node.
           SyncManager is off by default, so nothing else triggers an upload.
        3. Load new docs in chunks of `stall_load_chunk_docs` until some node's gap is
           above `stall_target_pct` % and `stall_target_gib` GiB (margins over the
           alert's 30% / 200 GiB), up to `stall_load_max_docs`. Each chunk logs the
           per-node gap and warns if the log store grew (an upload despite the stall).
        4. Sample every `sample_interval` s until a node is over 30% and 200 GiB in
           60 consecutive samples; hold `alert_hold_mins`.
        5. Restore the interval and log the gap after `recovery_check_mins`.

        Needs roughly stall_target_gib of new data per node on local disk, so size
        kv_disk accordingly (Capella auto-expands, but each EBS volume grows once per
        6 h).

        Parameters
        ----------
        stall_upload_interval_secs (default 86400)
        stall_target_pct           (default 35)
        stall_target_gib           (default 230)
        stall_load_chunk_docs      (default 10000000, per collection)
        stall_load_max_docs        (default 400000000, per collection)
        sample_interval            (default 60)
        alert_condition_timeout    (default (60 + 30) samples)
        alert_hold_mins            (default 15)
        recovery_check_mins        (default 10)
        """
        tag = "UP"
        gib = 1024 ** 3
        window = self.UPLOADER_PROGRESS_WINDOW_SAMPLES
        stall_secs = int(self.input.param("stall_upload_interval_secs", 86400))
        target_pct = float(self.input.param("stall_target_pct", 35))
        target_bytes = float(self.input.param("stall_target_gib", 230)) * gib
        chunk = int(self.input.param("stall_load_chunk_docs", 10_000_000))
        max_docs = int(self.input.param("stall_load_max_docs", 400_000_000))
        sample_interval = int(self.input.param("sample_interval", 60))
        condition_timeout = int(self.input.param(
            "alert_condition_timeout", (window + 30) * sample_interval))
        recovery_secs = int(self.input.param("recovery_check_mins", 10)) * 60
        stats_needed = [self.MAGMA_ACTIVE_DISK, self.LOG_STORE_DATA,
                        self.LOG_STORE_GARBAGE]

        self._prepare_bucket_alert_cluster(tag)
        self._log_uploader_progress(tag, "baseline after the initial sync",
                                    self._sample_counters(stats_needed))
        try:
            with self._stage(f"{tag}1: stall uploads (upload interval {stall_secs}s)"):
                self._set_bucket_setting(self.UPLOAD_INTERVAL, stall_secs)
            self._assert_no_stage_issues()

            with self._stage(f"{tag}2: load until a node's gap > {target_pct}% and "
                             f"{target_bytes / gib:.0f} GiB"):
                loaded_to = int(self.input.param("create_end", 20_000_000))
                stop_at_doc = loaded_to + max_docs
                previous = self._uploader_progress_by_node(
                    self._sample_counters(stats_needed))
                reached = None
                while reached is None and loaded_to < stop_at_doc:
                    end = min(loaded_to + chunk, stop_at_doc)
                    self._load_data(self.cluster, create_start=loaded_to,
                                    create_end=end)
                    loaded_to = end
                    stats = self._sample_counters(stats_needed)
                    self._log_uploader_progress(tag, f"after loading up to doc {end}",
                                                stats)
                    current = self._uploader_progress_by_node(stats)
                    for inst, value in current.items():
                        grew = value[1] - previous.get(inst, value)[1]
                        if grew > gib:
                            self.log.warning(
                                f"[{tag}] {inst}: log store net grew "
                                f"{grew / gib:.1f} GiB during the stall — an upload "
                                f"happened despite the {stall_secs}s interval")
                        diff, pct = self._progress_gap(value)
                        if reached is None and diff > target_bytes and pct > target_pct:
                            reached = inst
                    previous = current
                self.assertIsNotNone(
                    reached, f"No node's gap reached {target_pct}% and "
                             f"{target_bytes / gib:.0f} GiB after loading up to doc "
                             f"{loaded_to}; raise stall_load_max_docs or doc_size")
                self.log.info(f"[{tag}] {reached} is past the margins; watching")
            self._assert_no_stage_issues()

            with self._stage(f"{tag}3: gap > 30% and > 200 GiB for {window} samples"):
                def is_met(series):
                    return len(series) >= window and all(
                        self._progress_gap(v)[0] > self.UPLOADER_PROGRESS_BYTES and
                        self._progress_gap(v)[1] > self.UPLOADER_PROGRESS_PCT
                        for v in series[-window:])

                def row(series):
                    diff, pct = self._progress_gap(series[-1])
                    met = self._trailing(series, lambda v: (
                        self._progress_gap(v)[0] > self.UPLOADER_PROGRESS_BYTES and
                        self._progress_gap(v)[1] > self.UPLOADER_PROGRESS_PCT))
                    return [f"{series[-1][0] / gib:.1f}", f"{series[-1][1] / gib:.1f}",
                            f"{diff / gib:.1f}", f"{pct:.1f}", f"{met}/{window}"]

                key, secs, _ = self._watch_window_alert(
                    tag, "FusionUploaderProgressDifference", stats_needed,
                    self._uploader_progress_by_node,
                    ["magma GiB", "log store net GiB", "diff GiB", "diff %",
                     "consecutive"],
                    row, is_met, window, condition_timeout)
                self.log.info(f"[{tag}] summary: condition met on {key} {secs}s into "
                              f"the watch with the upload interval at {stall_secs}s")
            self._assert_no_stage_issues()
        finally:
            self._restore_bucket_settings()
        self.sleep(recovery_secs, "Let the uploader start catching up")
        self._log_uploader_progress(tag, f"{recovery_secs}s after restoring the "
                                         f"upload interval",
                                    self._sample_counters(stats_needed))

    # ------------------------------------------------------------------
    # ExcessiveS3PutOperations
    # ------------------------------------------------------------------

    def test_excessive_s3_puts_alert_short_upload_interval(self):
        """Organic path for ExcessiveS3PutOperations.

        Every sync of a dirty vBucket is at least one S3 PUT, so a short upload
        interval plus an update workload that keeps every vBucket dirty drives
        kv_ep_fusion_log_store_remote_puts. The alert needs a full 12 h window
        (720 samples) per bucket, so this test runs for at least 12 h.

        1. Enable Fusion, load `create_end` docs and let them sync.
        2. Set magmaFusionUploadInterval to `s3_puts_upload_interval_secs` (default
           60) on every bucket; verify in cbstats on every node.
        3. Run the update workload (`rebl_ops_rate`) over all loaded docs.
        4. Sample remote_puts per (node, bucket) every `sample_interval` s until one
           grows by >= 50,000 between the first and last of 720 samples; hold
           `alert_hold_mins`. After `put_rate_check_mins` the 12 h projection of the
           fastest bucket is checked and the test fails early if it falls short.
        5. Stop the workload and restore the interval.

        Parameters
        ----------
        s3_puts_upload_interval_secs (default 60)
        put_rate_check_mins          (default 60)
        rebl_ops_rate                (default 5000)
        sample_interval              (default 60)
        alert_condition_timeout      (default (720 + 30) samples)
        alert_hold_mins              (default 15)
        table_log_every              (default 10 samples)
        """
        tag = "SP"
        window = self.S3_PUTS_WINDOW_SAMPLES
        interval = int(self.input.param("s3_puts_upload_interval_secs", 60))
        check_samples = int(self.input.param("put_rate_check_mins", 60))
        sample_interval = int(self.input.param("sample_interval", 60))
        condition_timeout = int(self.input.param(
            "alert_condition_timeout", (window + 30) * sample_interval))

        def values(stats):
            return {(inst, b): vals[self.REMOTE_PUTS]
                    for inst, s in stats.items()
                    for b, vals in s["buckets"].items() if self.REMOTE_PUTS in vals}

        def window_growth(series):
            # dp-observer: last - first of the 720 kept samples (719 intervals).
            return self._window_increase(series, window - 1)

        def is_met(series):
            return len(series) >= window and \
                window_growth(series) >= self.S3_PUTS_THRESHOLD

        def row(series):
            step = series[-1] - series[-2] if len(series) > 1 else 0
            return [series[-1], step, window_growth(series), len(series)]

        def projection(history):
            rates = {k: (s[-1] - s[0]) / (len(s) - 1)
                     for k, s in history.items() if len(s) > 1}
            if not rates:
                return "no remote_puts samples to project from"
            best = max(rates, key=rates.get)
            projected = rates[best] * (window - 1)
            self.log.info(f"[{tag}] fastest bucket {best}: "
                          f"{rates[best]:.1f} PUTs/sample, ~{projected:.0f} over the "
                          f"{window}-sample window (threshold {self.S3_PUTS_THRESHOLD})")
            if projected < self.S3_PUTS_THRESHOLD:
                return (f"projected 12 h remote_puts {projected:.0f} for {best} is under "
                        f"{self.S3_PUTS_THRESHOLD}; lower s3_puts_upload_interval_secs "
                        f"or raise numVBuckets / rebl_ops_rate")
            return None

        self._prepare_bucket_alert_cluster(tag)
        try:
            with self._stage(f"{tag}1: upload interval {interval}s"):
                self._set_bucket_setting(self.UPLOAD_INTERVAL, interval)
            self._assert_no_stage_issues()
            if not self._start_continuous_update_load(f"{tag} workload"):
                self.fail("The update workload did not start; without dirty vBuckets "
                          "the uploader makes no PUTs")
            with self._stage(f"{tag}2: remote_puts >= {self.S3_PUTS_THRESHOLD} over "
                             f"{window} samples"):
                key, secs, history = self._watch_window_alert(
                    tag, "ExcessiveS3PutOperations", [self.REMOTE_PUTS], values,
                    ["remote_puts", "Δ last sample", f"window Δ ({window} smp)",
                     "samples"],
                    row, is_met, window, condition_timeout,
                    early_check=(check_samples, projection))
                self.log.info(f"[{tag}] summary: {key} grew "
                              f"{window_growth(history[key])} PUTs over the window; "
                              f"condition met {secs}s into the watch")
            self._assert_no_stage_issues()
        finally:
            self._stop_continuous_update_load(f"{tag} workload")
            self._alert_bg_tasks = []
            self._restore_bucket_settings()

    # ------------------------------------------------------------------
    # HighGarbageOnLogstore
    # ------------------------------------------------------------------

    def test_high_garbage_on_logstore_alert_cleaning_held_off(self):
        """Organic path for HighGarbageOnLogstore.

        Log cleaning starts when a bucket's garbage / data ratio passes
        magma_fusion_logstore_fragmentation_threshold (default 0.5), which keeps the
        ratio under the alert's 0.7. Raising the threshold holds cleaning off, and
        overwriting the same keys turns earlier versions in the log store into
        garbage.

        1. Enable Fusion, load `create_end` docs and let them sync.
        2. Set magmaFusionLogstoreFragmentationThreshold to `garbage_frag_threshold`
           (default 1.0, i.e. never clean) and, unless 0, magmaFusionUploadInterval to
           `garbage_upload_interval_secs` (default 60) so overwrites reach the log
           store quickly; verify both in cbstats on every node.
        3. Run the update workload over the loaded docs for the rest of the test.
        4. Sample garbage and data per (node, bucket) every `sample_interval` s until
           one is above 0.7 in 240 consecutive samples (4 h); hold `alert_hold_mins`.
           Fails early if no bucket is above 0.7 after `garbage_ramp_mins`.
        5. Stop the workload, restore the settings (cleaning resumes) and log the
           ratios after `recovery_check_mins`.

        Parameters
        ----------
        garbage_frag_threshold       (default 1.0)
        garbage_upload_interval_secs (default 60; 0 leaves the interval alone)
        garbage_ramp_mins            (default 180)
        rebl_ops_rate                (default 5000)
        sample_interval              (default 60)
        alert_condition_timeout      (default ramp + 240 + 30 samples)
        alert_hold_mins              (default 15)
        recovery_check_mins          (default 10)
        table_log_every              (default 10 samples)
        """
        tag = "HG"
        gib = 1024 ** 3
        window = self.GARBAGE_WINDOW_SAMPLES
        threshold = self.GARBAGE_RATIO_THRESHOLD
        frag = float(self.input.param("garbage_frag_threshold", 1.0))
        interval = int(self.input.param("garbage_upload_interval_secs", 60))
        ramp_samples = int(self.input.param("garbage_ramp_mins", 180))
        sample_interval = int(self.input.param("sample_interval", 60))
        condition_timeout = int(self.input.param(
            "alert_condition_timeout",
            (ramp_samples + window + 30) * sample_interval))
        recovery_secs = int(self.input.param("recovery_check_mins", 10)) * 60
        stats_needed = [self.LOG_STORE_DATA, self.LOG_STORE_GARBAGE]

        def values(stats):
            return {(inst, b): (vals[self.LOG_STORE_DATA], vals[self.LOG_STORE_GARBAGE])
                    for inst, s in stats.items()
                    for b, vals in s["buckets"].items()
                    if self.LOG_STORE_DATA in vals and self.LOG_STORE_GARBAGE in vals}

        def ratio(value):
            data, garbage = value
            return garbage / data if data else 0.0

        def is_met(series):
            return len(series) >= window and all(
                ratio(v) > threshold for v in series[-window:])

        def row(series):
            data, garbage = series[-1]
            return [f"{data / gib:.2f}", f"{garbage / gib:.2f}",
                    f"{ratio(series[-1]):.3f}",
                    f"{self._trailing(series, lambda v: ratio(v) > threshold)}/{window}"]

        def ramp_check(history):
            above = [k for k, s in history.items() if ratio(s[-1]) > threshold]
            if above:
                return None
            best = max(history, key=lambda k: ratio(history[k][-1]))
            return (f"no bucket's garbage ratio is above {threshold} after "
                    f"{ramp_samples} samples (highest {best}: "
                    f"{ratio(history[best][-1]):.3f}); log cleaning may still be "
                    f"running or the workload is too slow")

        def log_ratios(label):
            stats = self._sample_counters(stats_needed)
            table = PrettyTable()
            table.field_names = ["Node/bucket", "data GiB", "garbage GiB", "ratio"]
            for key, value in sorted(values(stats).items()):
                table.add_row(["/".join(key), f"{value[0] / gib:.2f}",
                               f"{value[1] / gib:.2f}", f"{ratio(value):.3f}"])
            self.log.info(f"[{tag}] {label}\n{table}")

        self._prepare_bucket_alert_cluster(tag)
        log_ratios("baseline after the initial sync")
        try:
            with self._stage(f"{tag}1: fragmentation threshold {frag}"
                             + (f", upload interval {interval}s" if interval else "")):
                self._set_bucket_setting(self.FRAG_THRESHOLD, frag)
                if interval > 0:
                    self._set_bucket_setting(self.UPLOAD_INTERVAL, interval)
            self._assert_no_stage_issues()
            if not self._start_continuous_update_load(f"{tag} workload"):
                self.fail("The update workload did not start; without overwrites the "
                          "log store gains no garbage")
            with self._stage(f"{tag}2: garbage ratio > {threshold} for {window} "
                             f"samples"):
                key, secs, history = self._watch_window_alert(
                    tag, "HighGarbageOnLogstore", stats_needed, values,
                    ["data GiB", "garbage GiB", "ratio", "consecutive"],
                    row, is_met, window, condition_timeout,
                    early_check=(ramp_samples, ramp_check))
                self.log.info(f"[{tag}] summary: {key} ratio "
                              f"{ratio(history[key][-1]):.3f}; condition met {secs}s "
                              f"into the watch with the fragmentation threshold at "
                              f"{frag}")
            self._assert_no_stage_issues()
        finally:
            self._stop_continuous_update_load(f"{tag} workload")
            self._alert_bg_tasks = []
            self._restore_bucket_settings()
        self.sleep(recovery_secs, "Let log cleaning run at the restored threshold")
        log_ratios(f"{recovery_secs}s after restoring the settings")

    # ------------------------------------------------------------------
    # Control-plane monitors: enabling / disabling stuck, slow scaling deploy
    # ------------------------------------------------------------------

    def _set_memcached_global(self, key, value):
        """Set one memcached global setting and verify the REST read-back. The prior
        value (or ns_server's default, when GET omits the key) is put back in tearDown.
        """
        prior = self._get_memcached_global().get(
            key, self.MEMCACHED_GLOBAL_DEFAULTS.get(key))
        self.fusion_monitor.set_admin_credentials(self.cluster)
        status, content = ClusterRestAPI(
            self.cluster.master).manage_global_memcached_setting(**{key: value})
        if not status:
            raise Exception(f"POST {key}={value} failed: {content}")
        self._prior_memcached_globals.setdefault(key, prior)
        applied = self._get_memcached_global().get(key)
        if applied != value:
            raise Exception(f"{key} read back as {applied} over REST, expected {value}")
        self.log.info(f"[settings] {key}: {prior} -> {applied}")

    def _restore_memcached_globals(self):
        """Put back the memcached globals this test changed. Never raises."""
        for key, prior in list(self._prior_memcached_globals.items()):
            if prior is None:
                del self._prior_memcached_globals[key]
                continue
            try:
                self.fusion_monitor.set_admin_credentials(self.cluster)
                status, content = ClusterRestAPI(
                    self.cluster.master).manage_global_memcached_setting(**{key: prior})
                if not status:
                    raise Exception(content)
                self.log.info(f"[settings] restored {key}={prior}")
                del self._prior_memcached_globals[key]
            except Exception as e:
                self.log.error(f"[settings] could not restore {key}={prior}: {e}")

    def _cp_fusion_state(self):
        return CapellaAPI.get_fusion_status(
            self.pod, self.tenant, self.cluster.id).get("state", "unknown")

    def _log_pending_bytes(self, tag, label):
        """Log ns_server's per-node, per-bucket pending bytes; return the cluster total
        of checkpointPendingBytes (snapshotPendingBytes when that is not reported)."""
        gib = 1024 ** 3
        try:
            self.fusion_monitor.set_admin_credentials(self.cluster)
            status, content = FusionRestAPI(self.cluster.master).get_fusion_status()
        except Exception as e:
            self.log.warning(f"[{tag}] could not read ns_server fusion status: {e}")
            return None
        if not status or not isinstance(content, dict):
            self.log.warning(f"[{tag}] ns_server fusion status failed: {content}")
            return None
        table = PrettyTable()
        table.field_names = ["Node", "Bucket", "checkpoint pending GiB",
                             "snapshot pending GiB"]
        total = 0
        for node, node_stats in sorted((content.get("nodes") or {}).items()):
            for bucket, b in sorted((node_stats.get("buckets") or {}).items()):
                ckpt = b.get("checkpointPendingBytes")
                snap = b.get("snapshotPendingBytes")
                total += (ckpt if ckpt is not None else snap) or 0
                table.add_row([node, bucket,
                               "-" if ckpt is None else f"{ckpt / gib:.2f}",
                               "-" if snap is None else f"{snap / gib:.2f}"])
        self.log.info(f"[{tag}] {label}: ns_server state {content.get('state')}, "
                      f"pending {total / gib:.1f} GiB in total\n{table}")
        return total

    def _hold_cp_state(self, tag, alert_name, read_state, done_states, start,
                       target_secs, extra=None):
        """Poll `read_state()` every `cp_poll_secs` (default 60) from `start`. Fails if
        it reaches one of `done_states` before `target_secs` have passed; once they
        have, keeps polling for `alert_hold_mins` more so the CP monitor has time to
        alert. `extra(elapsed)` is called each poll for logging. Returns the states
        seen, in order.

        Right after the request the CP may still report the state it is leaving
        (disabled before enabling, healthy before scaling), so a done state only
        counts once a transitional one has been seen; `transition_timeout` (default
        1200 s) bounds that wait.

        `target_secs` counts from `start` (the request), not from the first
        transitional sample: the CP's enable job counts fusion.enabling_state from
        the request even while the CP API still reports disabled (build 6: counts
        from 19:34, API showed enabling only from 19:44).
        """
        poll = int(self.input.param("cp_poll_secs", 60))
        hold_secs = int(self.input.param("alert_hold_mins", 15)) * 60
        transition_timeout = int(self.input.param("transition_timeout", 1200))
        met_at, seen, transitioning = None, [], False
        while True:
            elapsed = int(time.time() - start)
            state = read_state()
            if not seen or seen[-1] != state:
                seen.append(state)
            if str(state).lower() not in done_states:
                transitioning = True
            elif not transitioning:
                self.assertLess(elapsed, transition_timeout,
                                f"The CP never left {state} within {transition_timeout}s "
                                f"of the request")
                self.log.info(f"[{tag}] t+{elapsed}s: still {state}, waiting for the "
                              f"transition to start")
                time.sleep(min(poll, 15))
                continue
            self.log.info(f"[{tag}] t+{elapsed}s ({elapsed / 60:.1f} min): {state}"
                          + ("" if met_at is None else
                             f" — holding, {int(met_at + hold_secs - time.time())}s "
                             f"left"))
            if extra:
                extra(elapsed)
            if str(state).lower() in done_states:
                self.assertIsNotNone(
                    met_at, f"{state} after {elapsed / 60:.1f} min, before the "
                            f"{target_secs / 60:.0f} min {alert_name} needs "
                            f"(states seen: {seen})")
                self.log.warning(f"[{tag}] reached {state} during the hold")
                break
            if met_at is None and elapsed >= target_secs:
                met_at = time.time()
                self.log.info(f"[{tag}] ALERT CONDITION MET at t+{elapsed}s: still "
                              f"{state}. Holding {hold_secs}s for the CP monitor to "
                              f"raise {alert_name}")
            if met_at is not None and time.time() >= met_at + hold_secs:
                break
            time.sleep(poll)
        return seen

    # ------------------------------------------------------------------
    # Fusion enabling stuck
    # ------------------------------------------------------------------

    def test_enabling_stuck_alert_sync_paused(self):
        """Organic path for the CP "fusion enabling stuck" monitor.

        ns_server leaves the enabling state only once the checkpoint bytes still to
        sync, summed over the cluster, are at or below the threshold the CP sends with
        every enable attempt (EnableSyncThresholdMB, fixed at 100 GiB). The CP counts
        fusion.enabling_state on every poll that finds it still enabling; >= 12 in an
        hour alerts, about 8 min in.

        1. Disable Fusion if it is on, pause syncs (fusion_sync_rate_limit=0, the
           value ns_server itself uses to pause uploads during a rebalance).
        2. Load `create_end` docs with Fusion off, so all of it is still to sync.
           Size it well above 100 GiB on disk.
        3. Enable Fusion through the CP and poll the CP state: it must still be
           enabling `enabling_alert_mins` (default 12) after the request; hold
           `alert_hold_mins`. ns_server's pending bytes are logged each poll.
        4. Restore the sync rate and wait for Fusion to reach enabled
           (`enable_finish_timeout`, default 7200).

        Parameters
        ----------
        enable_sync_rate_limit  (default 0 = paused; else bytes/s, >= 8 MiB/s)
        enabling_alert_mins     (default 12)
        enable_finish_timeout   (default 7200)
        cp_poll_secs            (default 60)
        alert_hold_mins         (default 15)
        """
        tag = "EN"
        rate = int(self.input.param("enable_sync_rate_limit", 0))
        target_secs = int(self.input.param("enabling_alert_mins", 12)) * 60
        finish_timeout = int(self.input.param("enable_finish_timeout", 7200))
        threshold = self.CP_ENABLE_SYNC_THRESHOLD
        create_end = int(self.input.param("create_end", 20_000_000))

        self._enable_fusion_feature_flags(self.tenant, self.cluster.id)
        self._ensure_fusion_state(self.tenant, self.cluster, "disabled")
        with self._stage(f"{tag}1: pause syncs (fusion_sync_rate_limit={rate})"):
            self._set_memcached_global("fusion_sync_rate_limit", rate)
        self._assert_no_stage_issues()

        with self._stage(f"{tag}2: load {create_end} docs with Fusion off"):
            self._load_data(self.cluster, create_start=0, create_end=create_end)
            self._log_cluster_data_summary("before enabling Fusion")
        self._assert_no_stage_issues()

        try:
            with self._stage(f"{tag}3: still enabling after {target_secs // 60} min"):
                resp = CapellaAPI.enable_fusion(self.pod, self.tenant, self.cluster.id)
                start = time.time()
                self.assertEqual(resp.status_code, 200,
                                 f"enable_fusion returned {resp.status_code}: "
                                 f"{resp.content}")
                pending = {}

                def log_pending(elapsed):
                    total = self._log_pending_bytes(tag, f"t+{elapsed}s")
                    if total is not None:
                        pending["last"] = total
                        if total <= threshold:
                            self.log.warning(
                                f"[{tag}] pending {total / 1024 ** 3:.1f} GiB is at or "
                                f"below the CP's 100 GiB threshold: ns_server can "
                                f"finish enabling; load more data")

                seen = self._hold_cp_state(
                    tag, "Fusion enabling stuck", self._cp_fusion_state,
                    ("enabled", "disabled", "stopped"), start, target_secs,
                    extra=log_pending)
                self.log.info(f"[{tag}] summary: CP states {seen}; last pending "
                              f"{pending.get('last', 0) / 1024 ** 3:.1f} GiB")
            self._assert_no_stage_issues()
        finally:
            self._restore_memcached_globals()
        with self._stage(f"{tag}4: enabling completes once syncs resume"):
            self._wait_for_fusion_state(self.tenant, self.cluster, "enabled",
                                        timeout=finish_timeout)
        self._assert_no_stage_issues()

    # ------------------------------------------------------------------
    # Fusion disabling stuck
    # ------------------------------------------------------------------

    def test_disabling_stuck_alert_guest_volumes_attached(self):
        """Organic path for the CP "fusion disabling stuck" monitor.

        ns_server does not leave the disabling state while guest volumes from a fusion
        rebalance are still attached, and they stay attached until background migration
        has copied their data off. With migration frozen they never clear. The CP
        counts fusion.disabling_state on every 60th poll that finds it still
        disabling, about 2.5 h in at its backoff; >= 1 in 6 h alerts.

        1. Enable Fusion, load past the fusion threshold and let it sync.
        2. Freeze background migration (fusion_migration_rate_limit=0) and scale out,
           so the rebalance completes with guest volumes still attached.
        3. Disable Fusion through the CP and poll the CP state: it must still be
           disabling `disabling_alert_mins` (default 165) after the request; hold
           `alert_hold_mins`. Guest volumes are logged each poll.
        4. Resume migration and wait for Fusion to reach disabled
           (`disable_finish_timeout`, default 3600).

        Parameters
        ----------
        disabling_alert_mins    (default 165)
        disable_finish_timeout  (default 3600)
        cp_poll_secs            (default 60)
        alert_hold_mins         (default 15)
        """
        tag = "DS"
        target_secs = int(self.input.param("disabling_alert_mins", 165)) * 60
        finish_timeout = int(self.input.param("disable_finish_timeout", 3600))

        self._enable_fusion_feature_flags(self.tenant, self.cluster.id)
        self._ensure_fusion_state(self.tenant, self.cluster, "enabled")
        self._apply_fusion_config_from_params()
        self._apply_fusion_sync_threshold()
        self._load_above_threshold()
        if not self._pause_migration():
            self.fail("Could not freeze background migration; without it the guest "
                      "volumes drain and disabling completes")
        try:
            with self._stage(f"{tag}1: fusion scale-out with migration frozen"):
                baseline = {v for vols in self._guest_volumes_by_instance().values()
                            for v in vols}
                self.wait_for_rebalances([self._trigger_rebalance()])
                CapellaAPI.wait_until_done(self.pod, self.tenant, self.cluster.id,
                                           timeout=1800)
                placement = self._log_guest_volume_placement(f"{tag} after rebalance")
                attached = [v for inst, vols in placement.items()
                            if inst != "unattached" for v in vols if v not in baseline]
                self.assertTrue(attached, "No guest volumes attached by the rebalance: "
                                          "it took the DCP path; raise create_end or "
                                          "lower fusion_threshold_gib")
            self._assert_no_stage_issues()

            def guest_volumes(elapsed):
                try:
                    placement = self._guest_volumes_by_instance()
                    count = sum(len(v) for i, v in placement.items()
                                if i != "unattached")
                    self.log.info(f"[{tag}] t+{elapsed}s: {count} guest volume(s) "
                                  f"attached")
                except Exception as e:
                    self.log.warning(f"[{tag}] could not list guest volumes: {e}")

            with self._stage(f"{tag}2: still disabling after {target_secs // 60} min"):
                resp = CapellaAPI.disable_fusion(self.pod, self.tenant,
                                                 self.cluster.id)
                start = time.time()
                self.assertEqual(resp.status_code, 200,
                                 f"disable_fusion returned {resp.status_code}: "
                                 f"{resp.content}")
                seen = self._hold_cp_state(
                    tag, "Fusion disabling stuck", self._cp_fusion_state,
                    ("enabled", "disabled", "stopped"), start, target_secs,
                    extra=guest_volumes)
                self.log.info(f"[{tag}] summary: CP states {seen}")
            self._assert_no_stage_issues()
        finally:
            self._resume_migration()
        with self._stage(f"{tag}3: disabling completes once migration drains"):
            self._wait_for_fusion_state(self.tenant, self.cluster, "disabled",
                                        timeout=finish_timeout)
        self._assert_no_stage_issues()

    # ------------------------------------------------------------------
    # Scaling deploy time > 45 min
    # ------------------------------------------------------------------

    def test_scaling_deploy_time_alert_slow_download(self):
        """Organic path for the CP "scaling deploy > 45 min" monitor (g2_deploy_time).

        The deploy job reports minutes since it was created, minus 2, tagged with the
        deploy reason and fusion_enabled; >= 45 for a scaling deploy alerts. Throttling
        the accelerators' S3 download (accelerator.download.rateLimit) stretches a
        fusion scale-out without breaking it; the snapshot lease is 8 h on the CP.

        1. Enable Fusion with the fusion config from params, including
           `fusion_download_rate_limit` (bytes/s, required) and `fusion_max_slots`,
           load `create_end` docs and let them sync.
        2. Scale out (`rebalance_type`, default in). Accelerators must launch, or the
           rebalance took the DCP path.
        3. Poll the CP cluster state: it must not be healthy for 45 + 2 min plus
           `deploy_margin_mins` (default 3) after the request; hold `alert_hold_mins`.
        4. Wait for the rebalance to finish and the cluster to be healthy.

        The download takes about (largest shard / rate limit); the plan's shard sizes
        are logged by the accelerator helpers. Size the data and the rate so it runs
        well past 50 min.

        Parameters
        ----------
        fusion_download_rate_limit (required, bytes/s)
        deploy_margin_mins         (default 3)
        cp_poll_secs               (default 60)
        alert_hold_mins            (default 15)
        """
        tag = "SD"
        margin = int(self.input.param("deploy_margin_mins", 3))
        target_secs = (self.DEPLOY_TIME_ALERT_MINS + self.DEPLOY_TIME_START_BUFFER_MINS
                       + margin) * 60

        self._enable_fusion_feature_flags(self.tenant, self.cluster.id)
        self._ensure_fusion_state(self.tenant, self.cluster, "enabled")
        self._apply_fusion_config_from_params()
        rate = self._fusion_download_rate_limit
        if not rate:
            self.fail("fusion_download_rate_limit (bytes/s) is required: without a "
                      "throttle the scale-out finishes well inside 45 min")
        self._apply_fusion_sync_threshold()
        self._load_above_threshold()
        self.log.info(f"[{tag}] download throttled to {rate / 1024 ** 2:.1f} MiB/s per "
                      f"accelerator; the scale-out must stay in progress "
                      f"{target_secs // 60} min")

        rebalance_task = self._trigger_rebalance()
        start = time.time()
        with self._stage(f"{tag}1: accelerators launched"):
            instances = self._poll_until_accelerators_appear(rebalance_task)
            self.assertTrue(instances, "No accelerators launched: the rebalance took "
                                       "the DCP path, so the throttle does not apply")
        self._assert_no_stage_issues()

        def accelerators(elapsed):
            try:
                count = len(self._list_accelerator_instances_by_tag())
                self.log.info(f"[{tag}] t+{elapsed}s: {count} accelerator(s) running")
            except Exception as e:
                self.log.warning(f"[{tag}] could not list accelerators: {e}")

        with self._stage(f"{tag}2: scale-out still running after "
                         f"{target_secs // 60} min"):
            seen = self._hold_cp_state(
                tag, "scaling deploy > 45 min",
                lambda: CapellaAPI.get_cluster_state(self.pod, self.tenant,
                                                     self.cluster.id),
                ("healthy", "deploymentfailed", "scalefailed"), start, target_secs,
                extra=accelerators)
            self.log.info(f"[{tag}] summary: cluster states {seen}")
        self._assert_no_stage_issues()

        with self._stage(f"{tag}3: scale-out completes"):
            self.wait_for_rebalances([rebalance_task])
            CapellaAPI.wait_until_done(self.pod, self.tenant, self.cluster.id,
                                       timeout=1800)
            state = CapellaAPI.get_cluster_state(self.pod, self.tenant, self.cluster.id)
            self.assertEqual(state.lower(), "healthy",
                             f"Cluster not healthy after the scale-out: {state}")
            self.log.info(f"[{tag}] scale-out took "
                          f"{(time.time() - start) / 60:.1f} min in total")
        self._assert_no_stage_issues()
