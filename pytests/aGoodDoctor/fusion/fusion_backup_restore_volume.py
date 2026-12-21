'''
Fusion Backup/Restore Volume Test (EBS Snapshot-based)

Tests EBS cloud snapshot backup and cross-cluster restore for fusion-enabled
Capella clusters under sustained load.  EBS snapshot backups are cluster-level
(not bucket-level) and replace the entire cluster state on restore.

Setup flow (initial_setup)
--------------------------
1. Enable fusion on primary cluster.
2. Create buckets and load data on primary.
3. Run a steady-state mutation workload on primary.
4. If restore_to=secondary: the secondary cluster is normally NOT
   pre-provisioned via the .ini file -- it is created on demand,
   immediately after primary's data load / steady-state sleep completes --
   i.e. before test_backup_restore_volume()'s H/V scaling loop starts (see
   _ensure_secondary_ready(), called from initial_setup()). This avoids
   paying for an idle secondary cluster only while primary is still loading
   data, while still guaranteeing the secondary exists before any scaling
   cycle runs. Bootstrap:
   a. Take a fresh EBS snapshot backup of primary and CLONE it
      (CapellaAPI.clone_cloud_snapshot_backup) into a brand-new cluster --
      a single Capella v4 API call that both provisions the destination
      cluster and restores primary's dataset onto it in one step, and
      returns the new cluster's id directly (v2's equivalent clone
      response omits it -- see _create_secondary_cluster_from_clone()).
   b. Based on secondary_fusion_enabled:
        True  → enable fusion on secondary; trigger one scaling rebalance so
                 secondary builds its own EBS guest volumes.
        False → ensure fusion is disabled on secondary.

   Exception: if the .ini supplies a SECOND cluster id
   (clusters=<primary>,<secondary>), that cluster is used as the secondary
   directly -- step (a) above is skipped entirely (no seed backup of
   primary taken, no data copied over on first use), only step (b) runs
   against it. It picks up primary's data organically once the normal
   per-cycle backup+restore loop reaches it, same as any other cycle.

Test loop (test_backup_restore_volume)
--------------------------------------
For each scaling cycle on primary:
  - scale-up primary (h_scaling iterations)
      → after every step: take snapshot backup + restore to target
  - scale-down primary (h_scaling iterations)
      → after every step: take snapshot backup + restore to target
  - v_scaling (disk + compute iterations)
      → after every step: take snapshot backup + restore to target

The mutation workload is stopped for the duration of every snapshot backup
(quiesced dataset) and resumed after the backup completes — or, for
same-cluster restores, after the restore completes (the restore replaces
all cluster data, so resuming earlier would be pointless).

Cross-cluster restore verification
------------------------------------
When restoring to secondary:
  1. Snapshot secondary's current guest-volume IDs (pre-restore).
  2. Restore primary EBS snapshot backup onto secondary.
  3. Verify old guest volumes deleted by the restore reset.
  4. Verify EBS snapshot count matches guest volume count on target.
  5. Trigger post-restore rebalances on secondary to verify cluster health.
  6. Verify fusion state remains "enabled" on secondary.

Key parameters
--------------
restore_to                : "same" (default) | "secondary"
secondary_fusion_enabled  : True (default)  | False
verify_snapshots          : True  (default)
secondary_rebalance_delta : +1 (default)  — node delta used when triggering
                            rebalances on secondary to verify health after restore.
                            The post-restore pair scales down first when scaling
                            up would exceed max_rebl_nodes.
max_rebl_nodes            : 27 (default)  — CP limit on data nodes per cluster
min_secondary_nodes       : 3 (default)   — floor for secondary scale-downs
skip_secondary_teardown   : False (default) — leave the dynamically clone-created
                            secondary cluster up after the run (debugging)
kill_kv_during_backup     : False (default) — once per run, terminate one KV node
                            of the primary while a scaling-loop backup runs
kill_kv_during_restore    : False (default) — once per run, terminate one KV node
                            of the restore target while a scaling-loop restore runs
backup_during_rebalance   : False (default) — once per run, take a backup while
                            a primary scale-up rebalance is running
kill_kv_during_rebalance  : False (default) — once per run, terminate one KV node
                            of the primary while a scale-up rebalance is running.
                            Runs in a different pass than backup_during_rebalance.
                            Pass: the rebalance finishes, or fails cleanly (the CP
                            reports it failed) and the cluster returns to healthy
                            within kv_kill_recovery_timeout. Fail: the node kill
                            does not land, the rebalance hangs, or the cluster
                            never recovers. The scale-up is skipped after a clean
                            failure, so later steps run from the smaller size.
stress_instance_wait_secs : 1800 (default) — how long a kill waits for the target
                            to have a running KV node (a clone being restored has
                            none at first) before the step fails
stress_delay_secs         : 120 (default) — seconds after the backup/restore/
                            rebalance starts before the stress is applied
kv_kill_recovery_timeout  : 3600 (default) — seconds the cluster gets to return
                            to healthy after a KV node was terminated
h_scaling / v_scaling     : same as fusion_volume.py
iterations, rebl_steps    : same as fusion_volume.py
'''

import concurrent.futures
import datetime
import socket
import threading
import time
import uuid

from membase.api.rest_client import RestConnection
from capella_utils.dedicated import CapellaUtils as CapellaAPI
from cluster_utils.cluster_ready_functions import CBCluster
from TestInput import TestInputServer
from couchbase_utils.cb_server_rest_util.fusion.fusion_api import FusionRestAPI
from aGoodDoctor.workloads import default
from bucket_utils.bucket_ready_functions import CollectionUtils, JavaDocLoaderUtils
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader
from constants.cloud_constants.capella_constants import AWS, GCP, AZURE
from py_constants.cb_constants.CBServer import CbServer


from .fusion_volume import VolumeTest
from .fusion_log_collector import FusionLogCollector


class FusionBackupRestoreVolumeTest(VolumeTest):
    """
    Fusion EBS snapshot backup/restore volume test.

    Inherits the full scaling + monitoring infrastructure from VolumeTest and
    adds EBS snapshot backup/restore orchestration with cross-cluster support,
    pre/post-restore guest-volume lifecycle verification, and S3 bucket cleanup
    checks.
    """

    # ------------------------------------------------------------------ setUp

    def setUp(self):
        super().setUp()

        self.restore_to = self.input.param("restore_to", "same")
        # False: keep the mutation workload running while scaling-loop
        # backups are taken (secondary restores only), to see whether
        # restored replicas still fail rollbacks and get reset (MB-75394).
        # The clone backup is always taken quiesced. normal_mutations only
        # updates and reads, so item counts stay exact under load.
        self.quiesce_backups = self.input.param("quiesce_backups", True)
        # Opt-in stress, each applied once per run (see the module docstring).
        self.kill_kv_during_backup = self.input.param("kill_kv_during_backup", False)
        self.kill_kv_during_restore = self.input.param("kill_kv_during_restore", False)
        self.backup_during_rebalance = self.input.param("backup_during_rebalance", False)
        self.kill_kv_during_rebalance = self.input.param("kill_kv_during_rebalance", False)
        self.stress_delay_secs = int(self.input.param("stress_delay_secs", 120))
        self.stress_instance_wait_secs = int(
            self.input.param("stress_instance_wait_secs", 1800))
        self.kv_kill_recovery_timeout = int(
            self.input.param("kv_kill_recovery_timeout", 3600))
        self._stress_done = set()
        # One line per stress step: what was done and what the cluster did.
        self._stress_report = []
        # One entry per restore: replica rollback events counted in the
        # target's memcached logs, and post-restore rebalance time.
        self._rollback_report = []
        self.secondary_fusion_enabled = self.input.param("secondary_fusion_enabled", True)
        self.verify_snapshots = self.input.param("verify_snapshots", True)
        # Node delta for rebalances triggered on secondary to build/refresh guest volumes
        self.secondary_rebalance_delta = self.input.param("secondary_rebalance_delta", 1)
        # The CP rejects a scale past 27 data nodes (ErrTopologyMaxNodes).
        # A restore copies the primary's topology, so after the primary reaches
        # 27 the restored secondary is at 27 too (fusion_volume_subhra #19).
        self.max_rebl_nodes = int(self.input.param("max_rebl_nodes", 27))
        self.min_secondary_nodes = int(self.input.param("min_secondary_nodes", 3))
        # Skip destroying the dynamically clone-provisioned secondary cluster in
        # tearDown -- useful for debugging a failed run against the live secondary
        self.skip_secondary_teardown = self.input.param("skip_secondary_teardown", False)

        # Backup/restore at multi-TiB scale needs longer limits than
        # VolumeTest's 1h defaults: #1043 took 24 min to back up 1B docs and
        # 1h to load them, and a 10 TiB (7.2B doc) run is ~7x that. These are
        # bkrs-only defaults; an explicit test param still wins.
        self.rebalance_timeout = self.input.param("rebalance_timeout", 4 * 3600)
        self.restore_timeout = self.input.param("restore_timeout", 8 * 3600)
        self.backup_timeout = self.input.param("backup_timeout", 8 * 3600)

        # self.fusion_num_uploader_threads / self.fusion_sync_rate_limit are
        # set by VolumeTest.setUp(); applied to the restore target right
        # after nodes are up (via SSM, before the IP allowlist reopens --
        # see _restore_snapshot_backup()) to speed up the post-restore S3
        # fusion log-store upload/sync.

        all_clusters = [c for t in self.tenants for c in t.clusters]
        self.primary_cluster = all_clusters[0]
        self.primary_tenant = self.tenants[0]

        # The secondary cluster (restore_to=="secondary") is normally created
        # on demand by cloning a snapshot backup of primary -- see
        # _ensure_secondary_ready() / _target_cluster(). But if the .ini
        # supplies a SECOND cluster id (clusters=<primary>,<secondary>), use
        # that pre-provisioned cluster as secondary directly instead:
        # _ensure_secondary_ready() then skips the clone-from-primary
        # bootstrap entirely (no seed backup taken, no data copied over) and
        # only applies the secondary_fusion_enabled config to it. Left
        # untagged (no `_taf_owned`), so tearDown() never destroys a
        # user-supplied cluster.
        self.secondary_cluster = all_clusters[1] if len(all_clusters) > 1 else None
        self._secondary_ready = False

        # v4 API key bearer token needed for the clone call -- see
        # _ensure_v4_bearer_token(). Minted lazily, only if restore_to==
        # "secondary", so a same-cluster run never pays for it.
        self.v4_bearer_token = None
        self._v4_key_ids = (None, None)

        # rebalance_config() (hostedOPD.py) mutates self.num_nodes[service]
        # in place as a side effect, with no per-cluster scoping -- it
        # assumes a single cluster's node counts are being tracked. This
        # test manages TWO clusters (primary + secondary) that both get
        # scaled via rebalance_config(), so a separate counter dict is kept
        # for secondary and swapped into self.num_nodes only for the
        # duration of secondary's own rebalance calls (see
        # _trigger_rebalance_on_secondary()) -- otherwise secondary's
        # scale-up/down rebalances corrupt primary's node-count tracking.
        # Cloned here, before any rebalances have run, since secondary
        # starts with the same node topology primary has at this point --
        # true for a clone-created secondary. NOTE: if secondary is instead
        # a pre-provisioned cluster from a second .ini cluster id (see
        # above), its actual topology may not match primary's initial
        # config; this counter isn't reconciled against it, so rebalance
        # deltas computed from it could drift for that path.
        self.secondary_num_nodes = dict(self.num_nodes)

        # Per-backup guest-volume tracking, keyed by backup_id -- populated in
        # _take_backup_and_verify() with the real (in-use) guest volumes on
        # primary at trigger time plus the resulting snapshot count, consumed
        # (and popped) in _restore_snapshot_backup() once that backup is
        # restored. See both methods' docstrings for why this two-sided check
        # exists instead of a single exact-match assertion.
        self._backup_guest_volume_tracking = {}
        # Per-bucket item counts on primary at backup-trigger time, keyed by
        # backup_id -- see _take_backup_and_verify() / _restore_and_verify().
        self._backup_item_counts = {}
        self._backup_under_load = {}

    # ------------------------------------------------------------- tearDown

    def tearDown(self):
        """
        Destroy the dynamically clone-provisioned secondary cluster (if any)
        before the base-class teardown runs.

        This cannot be left to ProvisionedBaseTestCase.tearDown(): that
        method only destroys clusters in tenant.clusters when
        `TestInputSingleton.input.capella.get("clusters", None)` is falsy --
        i.e. it assumes any cluster it didn't itself dynamically deploy via
        `num_clusters` is externally/pod-owned and skips it. Primary is
        typically supplied via `.ini clusters=<id>` for this test, which
        makes that global gate skip destruction entirely -- so a
        dynamically clone-created secondary would otherwise leak. Tag-gated
        on `_taf_owned` so this is a no-op for `restore_to=="same"` runs or
        if secondary was never actually created (e.g. test failed before its
        first use). Can be skipped entirely via `skip_secondary_teardown`,
        e.g. to leave a failed run's secondary cluster up for debugging.
        """
        # Stop the mutation loop first; otherwise it keeps starting new loads
        # against primary after the test ends.
        try:
            self._stop_workload()
        except Exception as e:
            self.log.error(f"Failed to stop the mutation workload: {e}")

        # Backups whose restore failed are never deleted by the test flow.
        # A clone kept up for debugging may still have a restore job that
        # needs its backup, so leave backups too when skipping teardown.
        leftover_backups = list(getattr(self, "_live_backups", ()))
        if getattr(self, "skip_secondary_teardown", False) and leftover_backups:
            self.log.info(
                f"skip_secondary_teardown=True -- leaving backups "
                f"{leftover_backups} for the kept clone"
            )
            leftover_backups = []
        for backup_id in leftover_backups:
            try:
                self._delete_backup(backup_id)
            except Exception as e:
                self.log.error(f"Failed to delete leftover backup {backup_id}: {e}")

        secondary = getattr(self, "secondary_cluster", None)
        if secondary is not None and getattr(secondary, "_taf_owned", False):
            if self.skip_secondary_teardown:
                self.log.info(
                    f"[secondary] skip_secondary_teardown=True -- leaving "
                    f"cluster {secondary.id} up"
                )
            else:
                self.log.info(
                    f"[secondary] Destroying dynamically clone-provisioned "
                    f"cluster {secondary.id}"
                )
                try:
                    CapellaAPI.destroy_cluster(self.pod, self.primary_tenant, secondary)
                except Exception as e:
                    self.log.error(
                        f"[secondary] Failed to destroy dynamically-created "
                        f"cluster {secondary.id}: {e}"
                    )

        v2_key_id, v4_key_id = getattr(self, "_v4_key_ids", (None, None))
        if v2_key_id or v4_key_id:
            try:
                CapellaAPI.delete_v4_api_key(
                    self.pod, self.primary_tenant, v2_key_id, v4_key_id,
                    self.v4_bearer_token,
                )
            except Exception as e:
                self.log.error(f"Failed to clean up v4 API key(s): {e}")
        super().tearDown()

    # ---------------------------------------------------------------- helpers

    def _target_cluster(self, backup_id=None):
        if self.restore_to == "secondary":
            self._ensure_secondary_ready(backup_id)
            return self.secondary_cluster
        return self.primary_cluster

    def _target_is_fusion(self):
        return True if self.restore_to == "same" else self.secondary_fusion_enabled

    def _cluster_label(self, cluster):
        """Return '[primary]' or '[secondary]' for use as a log prefix."""
        if self.secondary_cluster and cluster.id == self.secondary_cluster.id:
            return "[secondary]"
        return "[primary]"

    # ------------------------------------------- workload stop/resume helpers

    def _stop_workload(self):
        """
        Stop the background mutation workload on primary and drain in-flight
        loader tasks.  Idempotent — safe to call when already stopped.
        """
        self.mutations = False
        if hasattr(self, "mutation_th") and self.mutation_th.is_alive():
            self.log.info("[primary] Stopping mutation workload")
            self.mutation_th.join(timeout=120)
            if self.mutation_th.is_alive():
                self.log.warning(
                    "[primary] Mutation thread still running 120s after stop; "
                    "in-flight writes may still be landing")
        for task in list(getattr(self, "loader_tasks", None) or []):
            try:
                self.task_manager.stop_task(task)
            except Exception:
                pass
        self.loader_tasks = []

    def _resume_workload(self):
        """Restart the background mutation workload on primary."""
        if not self.input.param("mutations", True):
            return
        self.mutations = True
        self.mutation_th = threading.Thread(
            target=self.normal_mutations, kwargs={"cluster": self.primary_cluster},
            daemon=True,
        )
        self.mutation_th.start()
        self.log.info("[primary] Mutation workload resumed")

    # -------------------------------------------- snapshot backup / restore

    def _delete_backup(self, backup_id):
        """
        Delete EBS snapshot backup *backup_id* from primary (backups are
        always taken on primary -- see _create_snapshot_backup() callers).

        Every backup this test takes is consumed exactly once -- either
        restored straight back onto a target (_restore_and_verify()) or
        cloned into a brand-new secondary (_create_secondary_cluster_from_clone()) --
        never reused across cycles. Left alone, backups would just pile up
        for the rest of the run once whatever needed them is done. Called
        once that consumer has fully verified success; best-effort, so a
        failed delete is logged and not fatal to the test.
        """
        tenant = self.primary_tenant
        project_id = tenant.projects[0]
        primary = self.primary_cluster
        ok = CapellaAPI.delete_cloud_snapshot_backup(
            self.pod, tenant, project_id, primary.id, backup_id
        )
        if ok:
            getattr(self, "_live_backups", set()).discard(backup_id)
            self.log.info(f"Deleted EBS snapshot backup {backup_id} on primary {primary.id}")
        else:
            self.log.warning(
                f"Failed to delete EBS snapshot backup {backup_id} on primary {primary.id}"
            )

    # ---------------------------------------------------- stress (opt-in)

    def _stress_due(self, name, enabled):
        """True once per run for the stress step *name* when it is enabled."""
        if not enabled or name in self._stress_done:
            return False
        self._stress_done.add(name)
        return True

    def _start_kv_kill(self, cluster, label):
        """Terminate one KV node of *cluster* stress_delay_secs from now, on a
        background thread so the backup or restore it is aimed at keeps
        running. Returns (thread, outcome); outcome is filled in by the thread
        and read by _finish_kv_kill()."""
        outcome = {"killed": None, "error": None}
        delay = self.stress_delay_secs

        def _kill():
            try:
                time.sleep(delay)
                # A restore target is a clone still being provisioned, with no
                # running node for the first minutes (#73). Wait for its nodes
                # to appear instead of giving up on the first empty lookup.
                deadline = time.time() + self.stress_instance_wait_secs
                instance_ids = self.fusion_monitor.get_current_instance_ids(cluster)
                while not instance_ids and time.time() < deadline:
                    time.sleep(30)
                    instance_ids = self.fusion_monitor.get_current_instance_ids(cluster)
                if not instance_ids:
                    outcome["error"] = (
                        f"no running KV instance found on {cluster.id} after "
                        f"{self.stress_instance_wait_secs}s")
                    return
                target = instance_ids[-1]
                self.log.info(
                    f"[stress] {label}: terminating KV node {target} of "
                    f"{cluster.id} ({len(instance_ids)} running)")
                if not self.fusion_aws_util.ec2.terminate_instance(target):
                    outcome["error"] = f"AWS rejected the termination of {target}"
                    return
                outcome["killed"] = target
            except Exception as e:
                outcome["error"] = repr(e)

        thread = threading.Thread(target=_kill, name=f"stress-kv-kill-{label}",
                                  daemon=True)
        thread.start()
        return thread, outcome

    def _finish_kv_kill(self, thread, outcome, cluster, label):
        """Check that the kill landed, then give the cluster
        kv_kill_recovery_timeout to return to healthy. Call it after the
        backup or restore the kill was aimed at has finished: a hang or a
        failure of that operation is what this stress step looks for."""
        thread.join(timeout=self.stress_delay_secs + 300)
        self.assertIsNone(
            outcome["error"], f"[stress] {label}: KV node kill failed: {outcome['error']}")
        self.assertIsNotNone(
            outcome["killed"], f"[stress] {label}: the KV node kill never ran")
        self._wait_until_healthy(
            self.primary_tenant, cluster.id,
            f"[stress] {label}: wait for {cluster.id} to recover after the KV "
            f"node kill", self.kv_kill_recovery_timeout)
        self._stress_report.append(
            f"{label}: terminated {outcome['killed']} on {cluster.id}; the "
            f"operation completed and the cluster returned to healthy")
        self.log.info(f"[stress] {self._stress_report[-1]}")

    def _backup_during_rebalance(self, cluster):
        """Take a backup on *cluster* while its scale-up rebalance runs. The CP
        either takes the backup (it must then complete) or refuses it with an
        error; a hang or a failed backup fails the test. The backup is deleted
        afterwards, it is not restored."""
        tenant = self.primary_tenant
        project_id = tenant.projects[0]
        self.sleep(self.stress_delay_secs,
                   "[stress] let the rebalance start before taking a backup")
        self.log.info(f"[stress] backup during rebalance on {cluster.id}")
        result = CapellaAPI.create_cloud_snapshot_backup(
            self.pod, tenant, project_id, cluster.id)
        backup_id = (result or {}).get("id")
        if not backup_id:
            self._stress_report.append(
                f"backup during rebalance on {cluster.id}: refused by the CP "
                f"(response: {result})")
            self.log.warning(f"[stress] {self._stress_report[-1]}")
            return
        self._live_backups = getattr(self, "_live_backups", set())
        self._live_backups.add(backup_id)
        ok = CapellaAPI.wait_for_cloud_snapshot_backup_to_complete(
            self.pod, tenant, project_id, cluster.id, backup_id,
            timeout=self.backup_timeout)
        self.assertTrue(
            ok, f"[stress] backup {backup_id} taken during a rebalance on "
            f"{cluster.id} failed or did not complete")
        self._stress_report.append(
            f"backup during rebalance on {cluster.id}: backup {backup_id} completed")
        self.log.info(f"[stress] {self._stress_report[-1]}")
        self._delete_backup(backup_id)

    def _create_snapshot_backup(self, cluster):
        """
        Trigger an EBS cloud snapshot backup on *cluster* and wait for
        completion.  Returns the backup ID string, or fails the test.
        """
        tenant = self.primary_tenant
        project_id = tenant.projects[0]

        self.log.info(f"{self._cluster_label(cluster)} Creating EBS snapshot backup on cluster {cluster.id}")
        result = CapellaAPI.create_cloud_snapshot_backup(
            self.pod, tenant, project_id, cluster.id
        )
        self.assertIsNotNone(
            result,
            f"create_cloud_snapshot_backup returned None for cluster {cluster.id}",
        )
        backup_id = result.get("id")
        self.assertIsNotNone(
            backup_id,
            f"No 'id' in create_cloud_snapshot_backup response: {result}",
        )
        self.log.info(f"{self._cluster_label(cluster)} Snapshot backup triggered: {backup_id}")
        if not hasattr(self, "_live_backups"):
            self._live_backups = set()
        self._live_backups.add(backup_id)

        kill = None
        if cluster.id == self.primary_cluster.id and self._stress_due(
                "kill_kv_during_backup", self.kill_kv_during_backup):
            kill = self._start_kv_kill(cluster, "kill KV during backup")

        ok = CapellaAPI.wait_for_cloud_snapshot_backup_to_complete(
            self.pod, tenant, project_id, cluster.id, backup_id, timeout=self.backup_timeout
        )
        self.assertTrue(
            ok,
            f"Snapshot backup {backup_id} failed or did not complete on cluster "
            f"{cluster.id} (see the preceding backup state log line)",
        )
        if kill:
            self._finish_kv_kill(*kill, cluster, "kill KV during backup")
        self.log.info(f"{self._cluster_label(cluster)} Snapshot backup {backup_id} complete on {cluster.id}")
        return backup_id

    def _restore_snapshot_backup(self, backup_id, source_cluster, target_cluster,
                                  target_is_fusion=True, pre_restore_gv_ids=None):
        """
        Restore EBS snapshot *backup_id* (taken from *source_cluster*) onto
        *target_cluster* and wait for completion.  Waits for the target cluster
        to return to healthy state afterwards.

        :param pre_restore_gv_ids: guest-volume IDs on target from before the
            restore -- see _restore_and_verify(), which captures this ahead
            of triggering the restore (same-cluster or cross-cluster: the
            restore reset replaces guest volumes on the target either way).
            Used once the restore job itself is confirmed complete, to
            verify the old volumes were deleted and the new guest-volume
            count matches the backup's snapshot count.
        """
        tenant = self.primary_tenant
        project_id = tenant.projects[0]
        primary = source_cluster

        src_label = self._cluster_label(source_cluster)
        tgt_label = self._cluster_label(target_cluster)
        self.log.info(
            f"{tgt_label} Restoring snapshot backup {backup_id} "
            f"from {src_label} {source_cluster.id} → {tgt_label} {target_cluster.id}"
        )

        # Captured BEFORE triggering the restore -- the restore tears down
        # target_cluster's existing instances and creates new ones matching
        # the restored topology, so apply_settings_once_ready() (below)
        # needs this baseline to recognize when genuinely NEW instances
        # (not the about-to-be-nuked old ones) have shown up.
        old_instance_ids = (
            self.fusion_monitor.get_current_instance_ids(target_cluster)
            if target_is_fusion else []
        )

        restore_trigger_time = datetime.datetime.now(datetime.timezone.utc)

        # Count the restored guest volumes while the restore runs. The CP
        # creates them from the backup's snapshots when the restored nodes
        # register, then the restore job's own post-step deletes them once
        # their background migration is complete -- usually before the job
        # reports complete -- so a count taken afterwards misses them. Keep
        # every distinct guest volume the restore created, ignoring the guest
        # volumes that were on the target before this restore.
        gv_track_stop = threading.Event()
        gv_track_result = {}
        gv_track_thread = None
        if target_is_fusion and self.verify_snapshots:
            gv_track_thread = threading.Thread(
                target=lambda: gv_track_result.update(
                    self.cp_monitor.track_restored_guest_volumes(
                        target_cluster, pre_restore_gv_ids or [], gv_track_stop,
                        created_after=restore_trigger_time,
                    )
                ),
                name="restored-gv-tracker",
                daemon=True,
            )
            gv_track_thread.start()

        restore_failed = True
        try:
            self._run_restore_and_waits(
                backup_id, source_cluster, target_cluster, target_is_fusion,
                pre_restore_gv_ids, tenant, project_id, primary,
                src_label, tgt_label, old_instance_ids, restore_trigger_time,
                gv_track_stop, gv_track_thread, gv_track_result,
            )
            restore_failed = False
        finally:
            gv_track_stop.set()
            self._capture_slow_op_evidence(
                target_cluster, f"{tgt_label} restore of backup {backup_id}",
                restore_trigger_time, restore_failed,
                slow_after_mins=self.input.param("slow_restore_mins", 60))

    def _run_restore_and_waits(self, backup_id, source_cluster, target_cluster,
                               target_is_fusion, pre_restore_gv_ids, tenant,
                               project_id, primary, src_label, tgt_label,
                               old_instance_ids, restore_trigger_time,
                               gv_track_stop, gv_track_thread, gv_track_result):
        """Trigger the restore and run the post-restore waits and checks
        for _restore_snapshot_backup(). Split out so the restored
        guest-volume tracker can be stopped on every exit path."""
        result = CapellaAPI.restore_cloud_snapshot_backup(
            self.pod, tenant, project_id, target_cluster.id, backup_id
        )
        self.assertIsNotNone(
            result,
            f"restore_cloud_snapshot_backup returned None for backup {backup_id} "
            f"→ target {target_cluster.id}",
        )
        restore_id = result.get("restoreId")
        self.assertIsNotNone(
            restore_id,
            f"No 'restoreId' in restore_cloud_snapshot_backup response: {result}",
        )
        self.log.info(f"{tgt_label} Restore job triggered: {restore_id}")
        restore_kill = None
        if self._stress_due("kill_kv_during_restore", self.kill_kv_during_restore):
            restore_kill = self._start_kv_kill(target_cluster, "kill KV during restore")

        # Run all four post-restore waits concurrently, each with the same
        # flat default timeout (8h) -- there's no reliable way to estimate
        # how long any of these actually take up front, and serializing the
        # restore-job wait in front of the other two (as before) meant
        # wait_until_fusion_enabled never even started until the CP-level
        # restore job reported "complete", hiding it from view for the
        # entire (often 30-60+ minute) restore-job duration.
        # Not a "with" block: its exit joins every waiter, so a failed restore
        # would sit behind the 8h healthy/fusion waits (build 1043 polled for
        # 7h). shutdown(wait=False) in the finally lets the failure surface.
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=4)
        try:
            restore_future = executor.submit(
                CapellaAPI.wait_for_cloud_snapshot_restore_to_complete,
                self.pod, tenant, project_id, target_cluster.id, restore_id,
                timeout=self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS,
            )
            healthy_future = executor.submit(
                self._wait_until_healthy, tenant, target_cluster.id,
                f"{tgt_label} Wait for healthy state after snapshot restore on {target_cluster.id}",
                self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS,
            )
            fusion_future = None
            if target_is_fusion:
                fusion_future = executor.submit(
                    self.fusion_monitor.wait_until_fusion_enabled, target_cluster,
                )

            # Poll the CP's own deployment-jobs status/errors for the job
            # driving this restore (same DeployG2Cluster job type as
            # scaling, distinguished by payload.reason == "restoring") so a
            # stuck/failed CP job surfaces immediately with its exact
            # per-attempt error trail, instead of only being discoverable
            # after the fact via Datadog once the restore's own timeout has
            # already elapsed.
            deployment_job_future = executor.submit(
                self.cp_monitor.wait_for_deployment_job,
                self.pod, tenant, target_cluster, restore_trigger_time,
                timeout=self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS,
                # No attempts cap: the job retries ~1/min for ~1 h until the
                # agents reload their cert (AV-153480); run #26 would have
                # hit 50 attempts just before it passed.
                max_job_attempts=None,
            )

            # Whichever of the restore and its deployment job fails first
            # fails the test; don't wait for the other one.
            pending = {restore_future, deployment_job_future}
            while pending:
                done, pending = concurrent.futures.wait(
                    pending, return_when=concurrent.futures.FIRST_COMPLETED)
                if restore_future in done:
                    self.assertTrue(
                        restore_future.result(),
                        f"Snapshot restore {restore_id} did not complete on target {target_cluster.id}",
                    )
                    self.log.info(f"{tgt_label} Snapshot restore {restore_id} complete on {target_cluster.id}")
                if deployment_job_future in done:
                    self.assertTrue(
                        deployment_job_future.result(),
                        f"{tgt_label} CP deployment job for restore {restore_id} on "
                        f"{target_cluster.id} failed -- see per-attempt errors logged above",
                    )

            if restore_kill:
                self._finish_kv_kill(*restore_kill, target_cluster,
                                     "kill KV during restore")

            # Guest-volume checks only after the restore itself is confirmed
            # successful -- this happens regardless of whether
            # wait_until_done/wait_until_fusion_enabled have finished yet,
            # since they're independent signals running concurrently above.
            if target_is_fusion and pre_restore_gv_ids:
                gv_ok = self.cp_monitor.verify_old_guest_volumes_deleted(
                    target_cluster, pre_restore_gv_ids, timeout=600
                )
                self.assertTrue(
                    gv_ok,
                    f"{tgt_label} Pre-restore guest volumes still present on {target_cluster.id} "
                    f"after restore reset — expected them deleted by the restore operation",
                )
                self.log.info(
                    f"{tgt_label} Pre-restore guest volumes confirmed deleted on {target_cluster.id}"
                )

            if target_is_fusion and self.verify_snapshots:
                # The restore job is complete, so every guest volume it
                # created has been created (and possibly already torn down
                # again). Stop the tracker and use every restored volume it
                # saw: if they drained at different times, the count at any
                # one moment can be lower than the number restored.
                gv_track_stop.set()
                if gv_track_thread is not None:
                    gv_track_thread.join(timeout=300)
                    self.assertFalse(
                        gv_track_thread.is_alive(),
                        f"{tgt_label} Restored guest-volume tracker on "
                        f"{target_cluster.id} did not stop within 300s",
                    )
                new_volume_ids = gv_track_result.get("seen_ids", [])
                self.log.info(
                    f"{tgt_label} {target_cluster.id}: {len(new_volume_ids)} guest "
                    f"volume(s) restored during the restore "
                    f"({gv_track_result.get('samples', 0)} samples, peak at one time "
                    f"{gv_track_result.get('peak', 0)}): {new_volume_ids}. In use now: "
                    f"{self.cp_monitor.get_in_use_guest_volume_ids(target_cluster)}"
                )
                tracked = self._backup_guest_volume_tracking.pop(backup_id, None)
                if tracked is None:
                    self.log.warning(
                        f"No tracked in-use guest-volume data for backup {backup_id} "
                        f"(likely verify_snapshots was off when it was taken) -- skipping "
                        f"post-restore guest-volume count check"
                    )
                else:
                    expected_ids = tracked["in_use_ids"]
                    num_snapshots = tracked["num_snapshots"]
                    # Guest volumes restored during the restore vs the in-use
                    # guest volumes recorded on primary just before the backup
                    # was triggered.
                    self.assertEqual(
                        len(new_volume_ids), len(expected_ids),
                        f"{tgt_label} Restored guest-volume count on {target_cluster.id} "
                        f"({len(new_volume_ids)}) does not match the {len(expected_ids)} "
                        f"in-use guest volume(s) recorded on {src_label} {primary.id} just "
                        f"before backup {backup_id} was triggered. Expected: "
                        f"{sorted(expected_ids)}. Restored: {sorted(new_volume_ids)}.",
                    )
                    self.assertLessEqual(
                        len(new_volume_ids), num_snapshots,
                        f"{tgt_label} Restored guest-volume count on {target_cluster.id} "
                        f"({len(new_volume_ids)}) exceeds the {num_snapshots} guest-volume "
                        f"snapshot(s) available for backup {backup_id}",
                    )
                    # Same check by identity: each restored volume was created
                    # from a backup snapshot, which names the primary volume it
                    # was taken from. Together they must be exactly the volumes
                    # recorded on primary.
                    snapshot_sources = self.cp_monitor.get_guest_volume_snapshot_sources(
                        primary, backup_id
                    )
                    snapshot_by_volume = gv_track_result.get("snapshot_by_volume", {})
                    restored_from = {
                        vol_id: snapshot_sources.get(snapshot_by_volume.get(vol_id))
                        for vol_id in new_volume_ids
                    }
                    unmapped = sorted(v for v, src in restored_from.items() if not src)
                    self.assertFalse(
                        unmapped,
                        f"{tgt_label} Restored guest volume(s) on {target_cluster.id} not "
                        f"created from a guest-volume snapshot of backup {backup_id}: "
                        f"{unmapped} (snapshot of each: "
                        f"{ {v: snapshot_by_volume.get(v) for v in unmapped} })",
                    )
                    self.assertEqual(
                        sorted(restored_from.values()), sorted(expected_ids),
                        f"{tgt_label} Guest volumes restored on {target_cluster.id} do not "
                        f"map back to the in-use guest volumes recorded on {src_label} "
                        f"{primary.id} just before backup {backup_id}. Expected: "
                        f"{sorted(expected_ids)}. Restored from: {sorted(restored_from.values())} "
                        f"(restored volume -> source: {restored_from}).",
                    )
                    self.log.info(
                        f"{tgt_label} Restored guest-volume count "
                        f"({len(new_volume_ids)}) matches the {len(expected_ids)} in-use "
                        f"guest volume(s) recorded on primary before backup {backup_id}, "
                        f"each restored from its own snapshot, within the {num_snapshots} "
                        f"available snapshot(s)"
                    )

            healthy_future.result()
            # healthy_future starts with the restore and can see "healthy"
            # before the CP has picked the restore up; check again now that
            # the restore and its deployment job are done.
            self._wait_until_healthy(
                tenant, target_cluster.id,
                f"{tgt_label} Healthy check after restore job on {target_cluster.id}",
                self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS,
            )
            self.log.info(f"{tgt_label} Target cluster {target_cluster.id} healthy after restore")

            # Re-apply memcached settings only once healthy -- earlier can
            # hit a not-yet-SSM-ready instance and fail outright. CP
            # settings are NOT re-applied here -- those are a one-time,
            # per-cluster resource setting already applied when the target
            # was first created (primary: initial_setup; secondary:
            # _create_secondary_cluster_from_clone/_ensure_secondary_ready).
            if target_is_fusion:
                self.apply_fusion_memcached_settings(
                    self.primary_tenant, target_cluster,
                    wait_for_new_instances=True, old_instance_ids=old_instance_ids,
                )

            if fusion_future is not None:
                fusion_future.result()
        finally:
            executor.shutdown(wait=False, cancel_futures=True)

        # Refresh target_cluster's node list from the CP — an EBS snapshot
        # restore replaces the target's entire node topology to match
        # primary's topology at backup time, so nodes captured before this
        # restore (e.g. at clone-creation time) may no longer exist.
        # Without this, the reachability poll below can wait forever on a
        # hostname that was torn down by the restore itself.
        self._populate_cluster_nodes(target_cluster)

        # The restore also resized the target, so re-sync secondary's node
        # counter (used by _trigger_rebalance_on_secondary) to its real data
        # node count. Without this, fusion_volume #1069's post-restore "+1"
        # rebalance sent count=8 to a secondary restored to 27 nodes, i.e. a
        # 19-node scale-in instead of a 1-node scale-out.
        if target_cluster is self.secondary_cluster:
            restored_data_nodes = len(target_cluster.kv_nodes)
            if self.secondary_num_nodes.get("data") != restored_data_nodes:
                self.log.info(
                    f"Secondary {target_cluster.id} has {restored_data_nodes} "
                    f"data node(s) after restore; node counter was "
                    f"{self.secondary_num_nodes.get('data')}, updating it"
                )
            self.secondary_num_nodes["data"] = restored_data_nodes

        # Re-add 0.0.0.0/0 allow-all IP — restore flushes the allowlist
        retry = 0
        while retry < 5:
            try:
                CapellaAPI.allow_my_ip(self.pod, tenant, target_cluster.id, True)
                self.log.info(
                    f"{tgt_label} Re-added 0.0.0.0/0 to allowlist on {target_cluster.id} after restore"
                )
                self.sleep(60, f"{tgt_label} Wait for allow-all IP rule to propagate after restore")
                break
            except Exception as err:
                retry += 1
                self.log.warning(
                    f"{tgt_label} allow_my_ip attempt {retry}/5 failed on {target_cluster.id}: {err}"
                )
                if retry < 5:
                    self.sleep(30 * retry, f"{tgt_label} Retrying allow_my_ip after restore")
                else:
                    raise

        # Re-add the DB user — restore wipes it just like it wipes the IP
        # allowlist above. create_db_user() already treats "user already
        # exists" as a no-op, so this is safe to call unconditionally.
        CapellaAPI.create_db_user(
            self.pod, tenant, target_cluster.id, self.rest_username, self.rest_password
        )
        self.log.info(f"{tgt_label} Re-added DB user on {target_cluster.id} after restore")

        # Poll until every node responds to REST — the allowlist rule can take
        # several minutes to propagate even after allow_my_ip returns successfully.
        reachability_timeout = 900  # 15 minutes
        poll_interval = 15
        deadline = time.time() + reachability_timeout
        nodes = target_cluster.nodes_in_cluster or [target_cluster.master]
        self.log.info(
            f"{tgt_label} Polling {len(nodes)} node(s) on {target_cluster.id} for REST reachability "
            f"(up to {reachability_timeout}s)"
        )
        for node in nodes:
            while True:
                try:
                    with socket.create_connection((node.ip, 18091), timeout=10):
                        pass
                    self.log.info(f"{tgt_label} Node {node.ip}:18091 is reachable")
                    break
                except OSError as e:
                    remaining = int(deadline - time.time())
                    if remaining <= 0:
                        self.fail(
                            f"{tgt_label} Node {node.ip} on {target_cluster.id} did not become "
                            f"reachable within {reachability_timeout}s after IP allowlist "
                            f"restore: {e}"
                        )
                    self.log.warning(
                        f"{tgt_label} Node {node.ip}:18091 not yet reachable ({e}); "
                        f"retrying in {poll_interval}s ({remaining}s remaining)"
                    )
                    time.sleep(poll_interval)

    # ------------------------------------------------ secondary cluster setup

    def _wrap_new_cluster(self, cluster_id, cluster_name):
        """
        Build a CBCluster object for a dynamically clone-provisioned cluster
        (`.id`, `.master`, `.nodes_in_cluster`, per-service node lists),
        matching the shape ProvisionedBaseTestCase.__populate_cluster_info
        builds for .ini-provisioned clusters. That method (and its sibling
        __populate_cluster_buckets) is name-mangled and private to
        ProvisionedBaseTestCase, so the needed logic is replicated here
        rather than reused.

        Bucket population is intentionally NOT replicated -- nothing in this
        file reads secondary.buckets, only primary.buckets (see
        _restore_and_verify), so it would be dead weight.

        Tags the cluster `_taf_owned = True`: this test created it and this
        test is responsible for destroying it in tearDown(), unlike
        .ini-provisioned clusters whose lifecycle is owned externally.
        """
        tenant = self.primary_tenant
        cluster_srv = CapellaAPI.get_cluster_srv(self.pod, tenant, cluster_id)

        cluster = CBCluster(username=self.rest_username, password=self.rest_password,
                            servers=[None] * 40)
        cluster.id = cluster_id
        cluster.name = cluster_name
        cluster.srv = cluster_srv
        cluster.pod = self.pod
        cluster.type = "dedicated"
        cluster._taf_owned = True
        # RebalanceTaskCapella.call() writes cluster_config["specs"] first
        # thing. CBCluster defaults it to None, so every secondary scaling
        # task died with a TypeError and its monitor thread asserted "Cluster
        # Upgrade Failed" (and set stop_run) while the CP scale went ahead.
        cluster.cluster_config = {"specs": []}

        self._populate_cluster_nodes(cluster)

        tenant.clusters.append(cluster)
        return cluster

    def _populate_cluster_nodes(self, cluster):
        """
        (Re)fetch *cluster*'s current node list from the CP and rebuild
        `.nodes_in_cluster`/per-service node lists/`.master` from it,
        in place, discarding whatever was there before.

        Used both for the initial node population of a freshly
        clone-provisioned cluster (_wrap_new_cluster()) and to refresh an
        EXISTING cluster object after a restore (_restore_snapshot_backup())
        -- an EBS snapshot restore replaces the target's entire node
        topology to match whatever primary's topology was when the backup
        was taken, so a node list captured before the restore can reference
        hostnames that no longer exist afterward. Always refetches from the
        CP directly (CapellaAPI.get_nodes) rather than bootstrapping via an
        existing node in the old list (cf. hostedOPD.py's refresh_cluster()),
        since every previously-known node may be gone post-restore.
        """
        servers = CapellaAPI.get_nodes(self.pod, self.primary_tenant, cluster.id)

        cluster.nodes_in_cluster = []
        cluster.kv_nodes = []
        cluster.query_nodes = []
        cluster.index_nodes = []
        cluster.eventing_nodes = []
        cluster.cbas_nodes = []
        cluster.fts_nodes = []

        for server in servers:
            temp_server = TestInputServer()
            temp_server.ip = server.get("hostname")
            temp_server.hostname = server.get("hostname")
            temp_server.services = server.get("services")
            temp_server.port = "18091"
            temp_server.rest_username = self.rest_username
            temp_server.rest_password = self.rest_password
            temp_server.type = "dedicated"
            temp_server.memcached_port = "11207"
            cluster.nodes_in_cluster.append(temp_server)
            if "Data" in temp_server.services:
                cluster.kv_nodes.append(temp_server)
            if "Query" in temp_server.services:
                cluster.query_nodes.append(temp_server)
            if "Index" in temp_server.services:
                cluster.index_nodes.append(temp_server)
            if "Eventing" in temp_server.services:
                cluster.eventing_nodes.append(temp_server)
            if "Analytics" in temp_server.services:
                cluster.cbas_nodes.append(temp_server)
            if "Search" in temp_server.services:
                cluster.fts_nodes.append(temp_server)

        self.assertTrue(
            cluster.kv_nodes, f"No KV/data nodes found for cluster {cluster.id}"
        )
        cluster.master = cluster.kv_nodes[0]

    def _ensure_v4_bearer_token(self):
        """
        Lazily mint the v4 API key bearer token needed by
        clone_cloud_snapshot_backup() -- see CapellaUtils.create_v4_api_key()
        for why v4 calls can't use tenant.api_secret_key/api_access_key like
        every other call in this file. Idempotent; only ever mints once.
        """
        if self.v4_bearer_token is not None:
            return
        v2_key_id, v4_key_id, token = CapellaAPI.create_v4_api_key(
            self.pod, self.primary_tenant, name_prefix="fusion-secondary-clone"
        )
        self.assertIsNotNone(
            token, "Failed to bootstrap a v4 API key for the clone call"
        )
        self._v4_key_ids = (v2_key_id, v4_key_id)
        self.v4_bearer_token = token

    def _create_secondary_cluster_from_clone(self, backup_id=None):
        """
        Provision the secondary cluster by cloning an EBS snapshot backup of
        primary. A single Capella v4 API call
        (CapellaAPI.clone_cloud_snapshot_backup) both creates the new
        cluster and restores primary's dataset onto it -- replacing the
        older two-step "create an empty cluster, then separately restore
        onto it" design. Region is pinned to primary's (self.region) since
        EBS snapshots are region-scoped; node/service topology is not
        caller-specified for this endpoint -- Capella derives it from the
        source backup.

        v4, not v2: v2's clone response has no clusterId, and (confirmed
        against couchbase-cloud source) a clone-created restore record's
        ClusterID is the NEW cluster's id, not primary's -- so there is no
        way to look up the new cluster's id via v2's list-restores endpoint
        scoped by primary. v4's response returns clusterId directly.

        Normally called with backup_id=None (from initial_setup(), before
        the scaling loop starts) -- a fresh primary backup is taken here
        specifically for this bootstrap, and deleted once the clone is
        verified since nothing else needs it. If a scaling-loop *backup_id*
        is passed instead (only possible via the _target_cluster()
        safety-net path, and only if _ensure_secondary_ready() hasn't
        already run to completion by then), it is reused instead of taking
        a second one -- and NOT deleted here, since _restore_and_verify()
        (the caller that passed it in) still needs it for its own restore
        immediately afterward, and will delete it itself once that's done.
        """
        tenant = self.primary_tenant
        project_id = tenant.projects[0]
        primary = self.primary_cluster
        owns_backup = backup_id is None

        self.PrintStep(
            f"Creating secondary cluster by cloning a snapshot backup of primary {primary.id}"
        )

        if backup_id is None:
            self._stop_workload()
            # Let in-flight writes land before the snapshot. In #19 the clone
            # backup was taken right after the 120s stop timeout with writes
            # still landing, and 43+ replica vbuckets on the clone then had to
            # roll back, failed, and were rebuilt from scratch over DCP, which
            # made the first secondary rebalance take ~60 min.
            self._get_stable_item_counts(primary)
            backup_id = self._create_snapshot_backup(primary)
            self._resume_workload()

        self._ensure_v4_bearer_token()

        cluster_name = f"fusion_secondary_{primary.id[:8]}_{uuid.uuid4().hex[:6]}"
        clone_trigger_time = datetime.datetime.now(datetime.timezone.utc)
        resp = CapellaAPI.clone_cloud_snapshot_backup(
            self.pod, tenant, project_id, backup_id,
            name=cluster_name, region=self.region,
            bearer_token=self.v4_bearer_token,
        )
        self.assertIsNotNone(
            resp, f"clone_cloud_snapshot_backup returned None for backup {backup_id}"
        )
        restore_id = resp.get("restoreId")
        self.assertIsNotNone(
            restore_id, f"No 'restoreId' in clone_cloud_snapshot_backup response: {resp}"
        )
        new_cluster_id = resp.get("clusterId")
        self.assertIsNotNone(
            new_cluster_id, f"No 'clusterId' in clone_cloud_snapshot_backup response: {resp}"
        )
        self.log.info(
            f"[secondary] Clone triggered, restoreId={restore_id}, "
            f"cluster provisioning as {new_cluster_id}"
        )

        # Lightweight stand-in for the not-yet-wrapped new cluster -- only
        # .id (AWS tag lookup) and .master (credential storage) are needed by
        # the SSM-based helpers below; the full CBCluster wrapping (node
        # list, srv record, etc.) only happens later in _wrap_new_cluster(),
        # once the cluster is confirmed healthy.
        clone_target = CBCluster(
            username=self.rest_username, password=self.rest_password,
            servers=[None] * 40,
        )
        clone_target.id = new_cluster_id
        clone_target.master = TestInputServer()
        self.fusion_monitor.set_admin_credentials(clone_target)

        # Poll fusion state + snapshot-pending-bytes table via SSM (curl on
        # localhost:8091 on one of the cluster's own EC2 instances -- the IP
        # allowlist stays closed until allow_my_ip() below runs, well after
        # this returns) so the clone-restore's hydration progress is visible
        # the same way the per-cycle restore's is. Runs alongside the
        # settings-application wait above and the restore/healthy wait below,
        # stopping once the restore itself is confirmed complete.
        fusion_status_stop_event = threading.Event()

        def _fusion_status_monitor():
            while not fusion_status_stop_event.is_set():
                try:
                    self.fusion_monitor._get_fusion_status_via_ssm(clone_target)
                except Exception as err:
                    self.log.debug(f"[secondary] fusion status poll failed: {err}")
                fusion_status_stop_event.wait(15)

        fusion_status_thread = threading.Thread(
            target=_fusion_status_monitor, name="secondary-clone-fusion-status",
            daemon=True,
        )
        fusion_status_thread.start()

        try:
            # Scoped by the NEW cluster's id, not primary's -- a clone-created
            # restore record's ClusterID is the new cluster, so list-restores
            # scoped by primary would never find it (see docstring above).
            # Same flat 8h ceiling used for the per-cycle restore wait -- no
            # reliable way to estimate this up front.
            #
            # Run concurrently, same as _restore_snapshot_backup() -- these are
            # two independent signals (CP restore-job state vs. CP deployment
            # health) and serializing them hides the healthy-wait behind the
            # (often 30-60+ minute) restore-job duration for no reason. No third
            # fusion_future here (unlike _restore_snapshot_backup): fusion isn't
            # enabled on this cluster yet at clone time -- that only happens
            # afterward, in _configure_secondary_fusion().
            # Not a "with" block, for the same reason as in
            # _restore_snapshot_backup(): a failed restore must not wait out
            # the healthy wait.
            executor = concurrent.futures.ThreadPoolExecutor(max_workers=3)
            try:
                restore_future = executor.submit(
                    CapellaAPI.wait_for_cloud_snapshot_restore_to_complete,
                    self.pod, tenant, project_id, new_cluster_id, restore_id,
                    timeout=self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS,
                )
                # The CP restore job on a clone can run ~1 h past the restore
                # record turning "complete"; the backup must not be deleted
                # before it ends, so wait for healthy and fail on timeout.
                healthy_future = executor.submit(
                    self._wait_until_healthy, tenant, new_cluster_id,
                    f"[secondary] Wait for cluster {new_cluster_id} healthy after clone",
                    int(self.input.param("clone_healthy_timeout", 7200)),
                )
                # Healthy alone is not enough: in #23 the clone reported
                # healthy while the CP job was still retrying, and went
                # restoringFailed 90 s later once the backup was deleted.
                # Wait for the job itself, uncapped as for a restore
                # (AV-153480).
                deployment_job_future = executor.submit(
                    self.cp_monitor.wait_for_deployment_job,
                    self.pod, tenant, clone_target, clone_trigger_time,
                    timeout=self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS,
                    max_job_attempts=None,
                )
                ok = restore_future.result()
                fusion_status_stop_event.set()
                self.assertTrue(
                    ok,
                    f"[secondary] Clone restore {restore_id} did not complete "
                    f"(new cluster {new_cluster_id})",
                )
                healthy_future.result()
                self.assertTrue(
                    deployment_job_future.result(),
                    f"[secondary] CP deployment job for clone {new_cluster_id} "
                    f"did not complete",
                )
            finally:
                executor.shutdown(wait=False, cancel_futures=True)
        finally:
            fusion_status_stop_event.set()
            fusion_status_thread.join(timeout=5)

        retry = 0
        while retry < 5:
            try:
                CapellaAPI.allow_my_ip(self.pod, tenant, new_cluster_id, True)
                break
            except Exception as err:
                retry += 1
                self.log.warning(f"[secondary] allow_my_ip attempt {retry}/5 failed: {err}")
                if retry < 5:
                    self.sleep(30 * retry, "[secondary] Retrying allow_my_ip after clone")
                else:
                    raise

        CapellaAPI.create_db_user(
            self.pod, tenant, new_cluster_id, self.rest_username, self.rest_password
        )

        self.secondary_cluster = self._wrap_new_cluster(new_cluster_id, cluster_name)
        self.log.info(f"[secondary] Cluster ready: {self.secondary_cluster.id}")
        self.fusion_monitor.set_admin_credentials(self.secondary_cluster)

        # Apply once the clone-restore is complete and the cluster is
        # healthy, not before -- pending bytes on a clone-created secondary
        # can stay essentially flat for 30+ minutes otherwise (observed
        # live: build 965, cluster 11427976-5a92-474e-ade5-a1e0f75dad84).
        # CP settings only need this once, ever, per cluster (guarded via
        # self.fusion_config_override_resources); memcached settings are
        # per-node and get re-applied again after every subsequent restore
        # (see _restore_snapshot_backup).
        self.apply_fusion_cp_settings(self.primary_tenant, self.secondary_cluster)
        self.apply_fusion_memcached_settings(self.primary_tenant, self.secondary_cluster)

        # Force the latest on-disk snapshot to sync to the S3 log store now,
        # rather than waiting for it to happen on its own schedule -- the
        # IP allowlist is already reopened at this point (allow_my_ip above),
        # so a normal external REST call works here (unlike the per-cycle
        # restore path, where this window is still SSM-only).
        sync_status, sync_content = FusionRestAPI(self.secondary_cluster.master).sync_log_store()
        if not sync_status:
            self.log.warning(
                f"[secondary] Failed to force fusion log-store sync on "
                f"{self.secondary_cluster.id}: {sync_content}"
            )
        else:
            self.log.info(
                f"[secondary] Forced fusion log-store sync on {self.secondary_cluster.id}"
            )

        # Verify secondary has data in each of primary's buckets -- the clone
        # both provisioned the cluster and restored primary's dataset onto it.
        rest = RestConnection(self.secondary_cluster.master)
        for bucket in primary.buckets:
            expected = (
                bucket.loadDefn.get("num_items", 0)
                * bucket.loadDefn.get("collections", 1)
            )
            deadline = time.time() + self.restore_timeout
            while time.time() < deadline:
                info = rest.get_bucket_details(bucket_name=bucket.name)
                actual = info.get("basicStats", {}).get("itemCount", 0) if info else 0
                if actual > 0:
                    self.log.info(
                        f"[secondary] {self.secondary_cluster.id} bucket {bucket.name}: "
                        f"{actual} items after clone (expected ~{expected})"
                    )
                    break
                self.sleep(30, "Waiting for items on secondary after clone")
            else:
                self.fail(
                    f"No items on secondary {self.secondary_cluster.id}/{bucket.name} "
                    f"after clone"
                )

        # Clone verified -- delete the backup only if this method took it
        # itself for the bootstrap; a reused scaling-loop backup_id is still
        # needed by the _restore_and_verify() caller right after this
        # returns, which deletes it once IT is done instead.
        if owns_backup:
            self._delete_backup(backup_id)

    def _ensure_secondary_ready(self, backup_id=None):
        """
        Bootstrap the secondary cluster (fusion config + initial rebalance),
        gated by self._secondary_ready so it only ever runs once. Called
        explicitly from initial_setup() right after primary's data load, so
        the secondary cluster exists before test_backup_restore_volume()'s
        scaling loop starts -- this avoids billing for an idle
        clone-created secondary only while primary is still loading data,
        not for the whole scaling loop.

        If setUp() already populated self.secondary_cluster from a second
        .ini cluster id, that pre-provisioned cluster is used as-is --
        _create_secondary_cluster_from_clone() (which seeds it with a fresh
        backup of primary) is skipped entirely, so a user-supplied secondary
        is never overwritten with primary's dataset on first use. It only
        gets primary's data once the normal per-cycle backup+restore loop
        (_restore_and_verify()) restores onto it like any other cycle.
        Otherwise, a brand-new cluster is clone-created from a fresh primary
        backup as before.

        Also called (as a no-op safety net, since the flag is already set
        by then) from _target_cluster() during the scaling loop -- if
        *backup_id* is passed there, it would be reused to clone from
        instead of taking a second one, but in the normal flow this method
        has already run to completion by the time that happens.
        """
        if self.restore_to != "secondary" or self._secondary_ready:
            return
        if self.secondary_cluster is None:
            self._create_secondary_cluster_from_clone(backup_id)
        else:
            self.log.info(
                f"[secondary] Using pre-provisioned cluster "
                f"{self.secondary_cluster.id} from .ini -- skipping "
                f"clone-from-primary bootstrap"
            )
            # A pre-provisioned secondary needs these applied here --
            # unlike a clone-created one, it never went through
            # _create_secondary_cluster_from_clone. Already an established,
            # healthy cluster from .ini -- no new-instance wait needed.
            self.apply_fusion_cp_settings(self.primary_tenant, self.secondary_cluster)
            self.apply_fusion_memcached_settings(self.primary_tenant, self.secondary_cluster)
        self._configure_secondary_fusion()

        secondary = self.secondary_cluster
        secondary.fusion_uploader_dict = {}
        secondary.fusion_vb_uploader_map = {}
        self._secondary_ready = True

    def _capture_slow_op_evidence(self, cluster, label, start, failed, slow_after_mins):
        """
        When a restore or rebalance failed or took longer than
        *slow_after_mins*, record why while the evidence still exists:
        per-node EBS activity over the operation and a cbcollect of the
        cluster. A later restore replaces every node, which destroys their
        server logs, so this cannot wait for teardown. Never raises.
        """
        end = datetime.datetime.now(datetime.timezone.utc)
        mins = (end - start).total_seconds() / 60
        self.log.info(f"[slow-op] {label} on {cluster.id} took {mins:.1f} min"
                      f"{' and FAILED' if failed else ''}")
        if not failed and mins <= float(slow_after_mins):
            return
        self.log.warning(
            f"[slow-op] {label} on {cluster.id}: "
            f"{'failed' if failed else f'over {slow_after_mins} min'}; capturing evidence")
        self.fusion_monitor.log_node_disk_activity(
            cluster, start, end, label=label,
            region=self.input.param("region", "us-east-1"))
        if not self.input.param("slow_op_cbcollect", True):
            return
        try:
            api = self._fusion_failure_log_capella_api(self.primary_tenant)
            if api is None:
                self.log.warning("[slow-op] no Capella API client; skipping cbcollect")
                return
            collector = FusionLogCollector(self.log)
            ticket = str(self.input.param("cbcollect_ticket", ""))
            res = collector.collect_cbcollect(
                api, cluster.id,
                timeout=int(self.input.param("cbcollect_timeout", 1800)),
                ticket_id=ticket)
            self.log.info(f"[slow-op] cbcollect on {cluster.id} after {label}: "
                          f"{res.get('status')} {res.get('error') or ''}")
            for node, info in (res.get("per_node") or {}).items():
                self.log.info(f"[slow-op]   {node}: {info.get('status')} {info.get('url')}")
            if res.get("supportal"):
                self.log.info(f"[slow-op] server logs after {label} on Supportal: "
                              f"{res['supportal']}")
            if self.input.param("failure_logs_supportal_dp_agent", True):
                dp = collector.upload_dp_agent_logs_to_supportal(
                    api, cluster.id, days=int(self.input.param("dp_agent_log_days", 1)),
                    ticket_id=ticket)
                self.log.info(f"[slow-op] dp-agent logs after {label}: {dp['status']} "
                              f"{dp['location'] or dp['error']}")
        except Exception as e:
            self.log.warning(f"[slow-op] cbcollect after {label} failed: {e}")

    def _trigger_rebalance_on_secondary(self, delta, label="secondary rebalance"):
        """
        Scale secondary cluster by *delta* data nodes and monitor the rebalance
        (including fusion guest-volume lifecycle if secondary is fusion-enabled).

        Refreshes secondary's node list from the CP once the rebalance
        completes -- a scale-up or scale-down changes which nodes exist, so
        `secondary.master`/`nodes_in_cluster` captured before this call (e.g.
        by the post-restore node refresh in _restore_snapshot_backup) can
        otherwise reference a node the rebalance just removed, causing
        ServerUnavailableException on the next REST call to `.master`.
        """
        secondary = self.secondary_cluster
        tenant = self.primary_tenant
        # A restore resets the log store and re-uploads everything, and the
        # cluster stays in fusion state "enabling" until that is done
        # (AV-137945, MB-72881). The CP does not accelerate a rebalance in
        # "enabling": it runs a plain DCP rebalance with no accelerators
        # (AV-144383), which at 10 TiB takes hours. So gate the scale on
        # "enabled" and fail if it never gets there. At ~70 MB/s per node
        # (EBS lazy-load of the restored volumes) 800 GB/node needs ~3.2h,
        # hence the 8h default.
        target_nodes = self.secondary_num_nodes["data"] + delta
        if not self.min_secondary_nodes <= target_nodes <= self.max_rebl_nodes:
            self.fail(
                f"{label}: secondary {secondary.id} would go from "
                f"{self.secondary_num_nodes['data']} to {target_nodes} data nodes, "
                f"outside [{self.min_secondary_nodes}, {self.max_rebl_nodes}]")
        sync_timeout = self.input.param(
            "sync_wait_timeout", self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS)
        self.log.info(f"Waiting for fusion state 'enabled' on secondary {secondary.id} before {label}")
        self.fusion_monitor.wait_for_fusion_status(secondary, state="enabled", timeout=sync_timeout)
        # "enabled" is what lets the CP accelerate the rebalance. Exact 0
        # pending bytes may never come on a just-restored cluster (run #23:
        # 0.3-0.55 GB stayed pending with no client writes), so only wait
        # for the upload to be caught up to within secondary_max_pending_mb.
        max_pending = int(self.input.param("secondary_max_pending_mb", 2048)) * 1024 * 1024
        self.log.info(f"Waiting for pending bytes to drain to <= {max_pending} on secondary")
        self.fusion_monitor.wait_for_fusion_pending_byte_zero(
            secondary, timeout=sync_timeout, max_pending_bytes=max_pending)

        # The CP can fail a restore after the cluster first reported healthy
        # (run #23: clone went "unhealthy"/restoringFailed 90 s after it was
        # ready, restore record still "complete"). Check right before
        # scaling so that shows up as a clear failure, not a scale retry loop.
        cp_state = CapellaAPI.get_cluster_state(self.pod, tenant, secondary.id)
        self.assertEqual(
            cp_state, "healthy",
            f"{label}: secondary {secondary.id} is '{cp_state}' in the control "
            f"plane, not healthy; cannot scale it")
        self.PrintStep(f"{label}: delta={delta:+d} on secondary {secondary.id}")
        # rebalance_config() mutates self.num_nodes["data"] in place as a
        # side effect -- swap in secondary's own counter dict for this call
        # so it doesn't corrupt primary's node-count tracking (see setUp()).
        primary_num_nodes = self.num_nodes
        self.num_nodes = self.secondary_num_nodes
        try:
            config = self.rebalance_config("data", delta)
        finally:
            self.num_nodes = primary_num_nodes
        # Background disk work left over from the restore (seen in #18: two
        # nodes writing ~435 MB/s at queue depth ~14 after pending bytes had
        # already reached 0) slows the rebalance; log it before scaling.
        now = datetime.datetime.now(datetime.timezone.utc)
        self.fusion_monitor.log_node_disk_activity(
            secondary, now - datetime.timedelta(minutes=15), now,
            label=f"before {label}", region=self.input.param("region", "us-east-1"))
        rebalance_start = now
        try:
            rebalance_task = self.task.async_rebalance_capella(
                self.pod, tenant, secondary, config, timeout=self.rebalance_timeout
            )
        except Exception:
            # rebalance_config() already moved the counter; the CP rejected
            # the scale, so put it back.
            self.secondary_num_nodes["data"] -= delta
            raise
        rebalance_failed = True
        try:
            self.monitor_cluster_status(tenant, secondary, rebalance_task)
            rebalance_failed = False
        finally:
            self.fusion_monitor.log_rebalance_report(secondary)
            self._capture_slow_op_evidence(
                secondary, label, rebalance_start, rebalance_failed,
                slow_after_mins=self.input.param("slow_rebalance_mins", 30))
        self.fusion_monitor.get_fusion_uploader_map(tenant, secondary, self.find_master)
        self.sleep(60, "post-secondary-rebalance settle")

        result = self.cp_monitor.monitor_fusion_accelerator_nodes_killed_after_rebalance(secondary)
        self.assertTrue(
            result,
            f"Accelerator nodes not killed after {label} on secondary {secondary.id}",
        )
        self.scan_memcahced_logs(secondary)
        self._populate_cluster_nodes(secondary)

    def _wait_until_healthy(self, tenant, cluster_id, msg, timeout):
        """
        CapellaAPI.wait_until_done(), but fail instead of returning quietly
        when *timeout* runs out or the cluster is not healthy afterwards.

        wait_until_done returns silently on timeout. On a snapshot clone the
        CP restore job keeps running (and retrying) well after the restore
        record says "complete" -- in runs #22/#23 for ~60 min while
        dp-observer still served the source cluster's certificate -- so the
        test went on, deleted the backup the job still needed, and the job
        failed fatally ("could not find the backed up record") leaving the
        clone restoringFailed.

        wait_until_done can also return "Ready" right after a restore is
        triggered, before the CP has moved the cluster out of "healthy"
        (run #25: returned 2 s after the trigger, the next state read was
        "rebalancing"). So a non-healthy state only fails once it is terminal
        or *timeout* is used up; otherwise keep waiting.
        """
        deadline = time.time() + timeout
        while True:
            remaining = max(int(deadline - time.time()), 1)
            CapellaAPI.wait_until_done(self.pod, tenant, cluster_id, msg=msg,
                                       timeout=remaining)
            state = CapellaAPI.get_cluster_state(self.pod, tenant, cluster_id)
            if state == "healthy":
                return
            if "failed" in str(state).lower():
                raise AssertionError(
                    f"{msg}: cluster {cluster_id} is in terminal state '{state}'")
            if time.time() >= deadline:
                raise AssertionError(
                    f"{msg}: cluster {cluster_id} is '{state}' after {timeout}s, "
                    f"not healthy")
            self.log.info(f"{msg}: cluster {cluster_id} is '{state}', still waiting")
            self.sleep(30, f"{msg}: wait for cluster {cluster_id} to become healthy")

    def _secondary_fusion_state(self, secondary, attempts=5):
        """
        Fusion state of *secondary* from its REST API, retried because the
        call times out while a freshly restored cluster is busy. Returns
        None if every attempt fails.
        """
        for attempt in range(attempts):
            status, fusion_state = FusionRestAPI(secondary.master).get_fusion_status()
            if status and fusion_state.get("state"):
                self.log.info(
                    f"Fusion state on secondary {secondary.id}: {fusion_state.get('state')}")
                return fusion_state.get("state")
            self.log.warning(
                f"Fusion status read on secondary {secondary.id} failed "
                f"(attempt {attempt + 1}/{attempts}): {fusion_state}")
            self.sleep(30, "retry fusion status read")
        return None

    def _configure_secondary_fusion(self):
        """
        Enable or disable fusion on secondary and, when enabling, trigger an
        initial scaling rebalance so secondary builds its own EBS guest volumes.
        """
        secondary = self.secondary_cluster
        tenant = self.primary_tenant

        if self.secondary_fusion_enabled:
            self.fusion_monitor.set_admin_credentials(secondary)
            # A clone of a fusion cluster re-enables fusion on its own after
            # the restore (disabling -> enabling -> enabled), and "enabling"
            # can last hours while the restored data syncs to the log store.
            # Calling enable then is rejected with 422, so only enable a
            # secondary that is actually disabled.
            state = self._secondary_fusion_state(secondary)
            if state not in ("enabled", "enabling"):
                resp = CapellaAPI.enable_fusion(self.pod, tenant, secondary.id)
                if resp.status_code != 200:
                    # The REST read can time out on a busy cluster, so a 422
                    # may just mean fusion was already enabling. Re-check
                    # before failing.
                    state = self._secondary_fusion_state(secondary)
                    self.assertIn(
                        state, ("enabled", "enabling"),
                        f"Failed to enable Fusion on secondary {secondary.id}: "
                        f"{resp.status_code} {resp.content[:300]}, "
                        f"fusion state {state}",
                    )
                    self.log.info(
                        f"Enable Fusion on secondary {secondary.id} returned "
                        f"{resp.status_code}; fusion is already {state}")
            # Secondary was just cloned from primary, so it already carries
            # primary's data -- ns_server releases the cluster from
            # "restoring" to "healthy" well before fusion finishes syncing
            # that pre-existing data to the S3 log store, so "enabling" can
            # persist far past the generic DEFAULT_TIMEOUT. Use the same
            # generous ceiling as the post-restore SSM wait instead of
            # failing fast.
            self.fusion_monitor.wait_for_fusion_status(
                secondary, state="enabled",
                timeout=self.fusion_monitor.DEFAULT_RESTORE_TIMEOUT_SECONDS,
            )
            self.log.info(f"Fusion enabled on secondary {secondary.id}")

            # Trigger a scale-up rebalance so secondary creates its own guest volumes
            self._trigger_rebalance_on_secondary(
                self.secondary_rebalance_delta,
                label="initial secondary scale-up",
            )
            pre_gv_ids = self.cp_monitor.get_current_guest_volume_ids(secondary)
            self.log.info(
                f"Secondary {secondary.id} guest volumes after initial rebalance: {pre_gv_ids}"
            )
        else:
            self.fusion_monitor.set_admin_credentials(secondary)
            status, fusion_state = FusionRestAPI(secondary.master).get_fusion_status()
            if status and fusion_state.get("state") == "enabled":
                resp = CapellaAPI.disable_fusion(self.pod, tenant, secondary.id)
                self.assertTrue(
                    resp.status_code == 200,
                    f"Failed to disable Fusion on secondary {secondary.id}: {resp.status_code}",
                )
                self.fusion_monitor.wait_for_fusion_status(secondary, state="disabled")
            self.log.info(f"Fusion disabled on secondary {secondary.id}")

    # ----------------------------------------------- initial_setup override

    def initial_setup(self):
        """
        Set up primary cluster with data + steady-state mutations, then --
        if restore_to=="secondary" -- bootstrap the secondary cluster
        (clone-create + fusion config + initial rebalance) immediately
        afterward, before test_backup_restore_volume()'s scaling loop starts.
        See _ensure_secondary_ready().
        """
        tenant = self.primary_tenant
        primary = self.primary_cluster

        # Same as VolumeTest.initial_setup: start the DocLoader fleet early
        # so instance boot overlaps fusion enable and bucket creation.
        if self.use_loader_fleet and not self.skip_init:
            self.start_loader_fleet()

        # fusion-fallback-replace is no longer set: removed from the product in
        # AV-140819 (fallback replacement is unconditional now), so it doesn't
        # exist globally and setting it just errors.
        CapellaAPI.update_feature_flag_globally(self.pod, tenant, "fusion-rebalances", True)

        # Enable fusion on primary
        self.fusion_monitor.set_admin_credentials(primary)
        status, fusion_state = FusionRestAPI(primary.master).get_fusion_status()
        if not status or fusion_state.get("state") != "enabled":
            resp = CapellaAPI.enable_fusion(self.pod, tenant, primary.id)
            self.assertTrue(
                resp.status_code == 200,
                f"Failed to enable Fusion on primary {primary.id}: {resp.status_code}",
            )

        # Apply before waiting for "enabled" -- not after. These settings
        # are what let fusion actually converge to "enabled" (e.g.
        # fusion_max_pending_upload_bytes unsticking a pending-bytes
        # deadlock, see MB-74064); gating them behind that same wait would
        # be circular. Primary never goes through _restore_snapshot_backup/
        # _create_secondary_cluster_from_clone as a target when
        # restore_to=="secondary", so this is its only application point.
        self.apply_fusion_cp_settings(tenant, primary)
        self.apply_fusion_memcached_settings(tenant, primary)

        self.fusion_monitor.wait_for_fusion_status(primary, state="enabled")
        self.get_hostname_public_ip_mapping(primary)
        self.log.info(f"Fusion enabled on primary cluster {primary.id}")

        self.cpu_monitor_threads = []
        cpu_monitor = threading.Thread(
            target=self.print_cluster_cpu_ram, kwargs={"cluster": primary}
        )
        cpu_monitor.start()
        self.cpu_monitor_threads.append(cpu_monitor)

        if not self.load_defn:
            self.load_defn.append(default)

        # Create buckets on primary
        if not self.skip_init:
            self.create_buckets(self.pod, tenant, primary)
            self.sleep(60, "wait for fusion S3 URI to be created")
        else:
            for i, bucket in enumerate(primary.buckets):
                bucket.loadDefn = self.load_defn[i % len(self.load_defn)]
                num_clients = self.input.param(
                    "clients_per_db", min(5, bucket.loadDefn.get("collections"))
                )
                SiriusCouchbaseLoader.create_clients_in_pool(
                    primary.master, primary.master.rest_username,
                    primary.master.rest_password, bucket.name, req_clients=num_clients,
                )
                self.create_sdk_client_pool(primary, [bucket], num_clients)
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


        # Initial data load on primary
        self.PrintStep("Initial data load on primary cluster")
        self.skip_read_on_error = True
        self.suppress_error_table = True
        if self.loader_fleet:
            try:
                self.loader_fleet.load_initial_data([primary])
            finally:
                # Nothing after the initial load uses the fleet, so release
                # its instances now instead of leaving them idle until
                # tearDown, which can be a day later on a volume run.
                self.loader_fleet.teardown()
                self.loader_fleet = None
        elif not self.skip_init:
            JavaDocLoaderUtils.load_data(
                cluster=primary,
                buckets=primary.buckets,
                overRidePattern={"create": 100, "read": 0, "update": 0, "delete": 0, "expiry": 0},
                validate_data=False,
                wait_for_stats=False,
            )

        # Background mutation thread on primary
        self.mutations = self.input.param("mutations", True)
        self.mutation_th = threading.Thread(
            target=self.normal_mutations, kwargs={"cluster": primary},
            daemon=True,
        )
        self.mutation_th.start()

        self.sleep(
            self.steady_state_workload_sleep,
            f"Steady-state workload sleep {self.steady_state_workload_sleep}s",
        )

        # Secondary cluster (restore_to=="secondary") is created here, right
        # after primary's data load -- not upfront in setUp() -- so it isn't
        # billed for while primary is still loading data. It must exist
        # before the scaling loop below starts, so this is NOT deferred any
        # further (see _ensure_secondary_ready()).
        self._ensure_secondary_ready()

    # ----------------------------------------------- backup helpers

    def _get_item_counts(self, cluster, buckets):
        """
        Return {bucket_name: itemCount} for *buckets* on *cluster*. A bucket
        whose stats can't be read is left out, so callers never treat a
        failed read as a real count of 0.
        """
        rest = RestConnection(cluster.master)
        counts = {}
        for bucket in buckets:
            info = rest.get_bucket_details(bucket_name=bucket.name)
            if info and "itemCount" in info.get("basicStats", {}):
                counts[bucket.name] = info["basicStats"]["itemCount"]
            else:
                self.log.warning(f"Could not read item count for {cluster.id}/{bucket.name}")
        return counts

    def _get_stable_item_counts(self, cluster, interval=10, max_wait=300):
        """
        Item counts for primary's buckets on *cluster*, read until two reads
        *interval* seconds apart agree (in-flight writes from the stopped
        workload settled). Returns the last read if they never agree within
        *max_wait*.
        """
        buckets = self.primary_cluster.buckets
        previous = self._get_item_counts(cluster, buckets)
        deadline = time.time() + max_wait
        while time.time() < deadline:
            time.sleep(interval)
            current = self._get_item_counts(cluster, buckets)
            if current == previous:
                self.log.info(f"Stable item counts on {cluster.id}: {current}")
                return current
            previous = current
        self.log.warning(
            f"Item counts on {cluster.id} still changing after {max_wait}s; "
            f"using last read: {previous}"
        )
        return previous

    def _take_backup_and_verify(self):
        """
        Trigger an EBS snapshot backup on primary, optionally verify EBS
        guest-volume snapshot coverage, and return the backup ID.

        Guest-volume verification here only checks that the backup's
        snapshot count is >= the real (in-use) guest volumes on primary at
        trigger time -- not an exact match. The backup snapshots every
        guest-volume-tagged EBS volume regardless of state, which can
        include stray/orphaned "available" (detached) volumes left over
        from an earlier scale-down rebalance that haven't been cleaned up
        yet (see AV-138426) -- those inflate the snapshot count but aren't
        a coverage gap, so only a snapshot count *below* the in-use count
        would indicate an actual problem. The in-use ids and snapshot count
        captured here are stashed on self._backup_guest_volume_tracking,
        keyed by backup_id, for _restore_snapshot_backup() to check the
        restored side against once this backup is restored.
        """
        primary = self.primary_cluster
        self.PrintStep(f"Taking EBS snapshot backup on primary {primary.id}")

        # Stop the mutation workload for the duration of the backup so the
        # snapshot captures a quiesced dataset. A same-cluster restore
        # replaces the data, so the workload always stops for that.
        under_load = not self.quiesce_backups and self.restore_to == "secondary"
        if under_load:
            self.log.info(
                f"quiesce_backups=False -- taking backup on {primary.id} with "
                f"the mutation workload running")
        else:
            self._stop_workload()

        # Real (in-use) guest volumes on primary right as the backup is
        # about to be triggered. Stopping the workload does not stop fusion
        # background migration, so some of these can finish migrating and be
        # deleted while the backup runs (fusion_volume #1068: 183 in use at
        # trigger, 112 snapshotted; #1069: 13 vs 12).
        in_use_ids = self.cp_monitor.get_in_use_guest_volume_ids(primary)

        # Per-bucket item counts at the same quiesced point. This is the
        # data-level check for this backup (compared on the restore target in
        # _restore_and_verify), and what still catches a backup that lost
        # data when a guest volume drained mid-backup without a snapshot.
        item_counts = self._get_stable_item_counts(primary)

        backup_id = self._create_snapshot_backup(primary)
        self._backup_item_counts[backup_id] = item_counts
        self._backup_under_load[backup_id] = under_load

        if self.verify_snapshots:
            # Check coverage per volume, not by count: each snapshot names the
            # guest volume it was taken from.
            snapshot_sources = self.cp_monitor.get_guest_volume_snapshot_sources(
                primary, backup_id
            )
            snapshotted = set(v for v in snapshot_sources.values() if v)
            in_use_after = set(self.cp_monitor.get_in_use_guest_volume_ids(primary))
            not_snapshotted = set(in_use_ids) - snapshotted
            # Still attached after the backup finished, yet not snapshotted:
            # a real coverage gap.
            missed = sorted(not_snapshotted & in_use_after)
            # Gone (or detached) by the time the backup finished: drained by
            # background migration while the backup ran.
            drained = sorted(not_snapshotted - in_use_after)
            self.assertFalse(
                missed,
                f"Backup {backup_id} has no snapshot for {len(missed)} guest "
                f"volume(s) that were in use on primary {primary.id} both before "
                f"and after the backup: {missed}. Snapshot sources: {snapshot_sources}",
            )
            if drained:
                self.log.warning(
                    f"Backup {backup_id}: {len(drained)} guest volume(s) in use at "
                    f"trigger time drained during the backup and have no snapshot: "
                    f"{drained}. Data coverage is checked by item count after restore."
                )
            covered_ids = sorted(set(in_use_ids) & snapshotted)
            self.log.info(
                f"Backup {backup_id}: {len(snapshot_sources)} guest-volume snapshot(s); "
                f"{len(covered_ids)} of {len(in_use_ids)} guest volume(s) in use at "
                f"trigger time snapshotted, {len(drained)} drained mid-backup"
            )
            # The restore is expected to recreate exactly the snapshotted
            # in-use volumes.
            self._backup_guest_volume_tracking[backup_id] = {
                "in_use_ids": covered_ids,
                "num_snapshots": len(snapshot_sources),
            }

        # For same-cluster restore the workload must stay stopped — the restore
        # that follows replaces all cluster data and resumes it afterwards.
        # For secondary restore, primary is untouched, so resume immediately.
        if self.restore_to == "secondary" and not under_load:
            self._resume_workload()

        return backup_id

    def _restore_and_verify(self, backup_id):
        """
        Restore primary EBS snapshot backup to the target cluster and verify,
        in order:
          - if target is fusion-enabled: pre-restore guest volumes deleted
            + EBS snapshot count matches guest volume count on target --
            done inside _restore_snapshot_backup() itself, once the restore
            job is confirmed complete (see its docstring)
          - item count on target > 0 per bucket
          - if target is fusion-enabled:
              * fusion S3 bucket is empty (cleanFusionBucket ran)
              * post-restore rebalances complete successfully (cluster healthy)
              * fusion state remains "enabled"
        """
        primary = self.primary_cluster
        target = self._target_cluster(backup_id)
        tgt_label = self._cluster_label(target)
        tenant = self.primary_tenant
        is_same = primary.id == target.id
        target_fusion = self._target_is_fusion()

        # Snapshot pre-restore guest volumes on target (if fusion-enabled) --
        # the restore reset replaces guest volumes on the target cluster
        # whether that's a same-cluster restore or a cross-cluster one, so
        # this applies equally to both, not just cross-cluster.
        pre_restore_gv_ids = []
        if target_fusion:
            pre_restore_gv_ids = self.cp_monitor.get_current_guest_volume_ids(target)
            self.log.info(
                f"{tgt_label} Pre-restore guest volumes on {target.id}: {pre_restore_gv_ids}"
            )

        self.PrintStep(
            f"{tgt_label} Restoring EBS snapshot {backup_id}: {primary.id} → {target.id}"
        )

        if is_same:
            # Workload is already stopped by _take_backup_and_verify; this is
            # an idempotent safety net in case of a direct call
            self._stop_workload()

        restore_start = datetime.datetime.now(datetime.timezone.utc)
        self._restore_snapshot_backup(
            backup_id, primary, target, target_is_fusion=target_fusion,
            pre_restore_gv_ids=pre_restore_gv_ids,
        )

        # Restore operation succeeded (asserted inside _restore_snapshot_backup) --
        # report attached guest volumes vs what ns_server reports on target, and
        # scan the restored target's memcached logs for errors.
        if target_fusion:
            self.cp_monitor.guest_volume_attached_vs_ns_server_reported(
                tenant, target, self.fusion_monitor, find_master_func=self.find_master
            )
        self.scan_memcahced_logs(target)

        self.sleep(30, f"{tgt_label} Wait after snapshot restore before verifying items")

        # Verify each of primary's buckets on the target has exactly the item
        # count primary had when the backup was taken (workload stopped).
        backup_counts = self._backup_item_counts.pop(backup_id, None) or {}
        rest = RestConnection(target.master)
        for bucket in primary.buckets:
            expected = backup_counts.get(bucket.name)
            actual = 0
            deadline = time.time() + self.restore_timeout
            # A count that stops moving short of expected is a real mismatch;
            # fail after item_count_stable_secs instead of the full restore
            # timeout (8 h per bucket).
            stable_secs = self.input.param("item_count_stable_secs", 1800)
            last_actual, last_change = None, time.time()
            while time.time() < deadline:
                info = rest.get_bucket_details(bucket_name=bucket.name)
                actual = info.get("basicStats", {}).get("itemCount", 0) if info else 0
                if (expected is None and actual > 0) or (expected is not None and actual == expected):
                    self.log.info(
                        f"{tgt_label} Post-restore item count on {target.id}/{bucket.name}: "
                        f"{actual} (at backup time on primary: {expected})"
                    )
                    break
                if actual != last_actual:
                    last_actual, last_change = actual, time.time()
                elif actual > 0 and time.time() - last_change > stable_secs:
                    self.fail(
                        f"{tgt_label} Item count on {target.id}/{bucket.name} after restoring "
                        f"backup {backup_id} stayed at {actual} for {stable_secs}s, expected "
                        f"{expected} (primary's count when the backup was taken)")
                self.sleep(30, f"{tgt_label} Polling item count on {target.id}/{bucket.name} "
                               f"after restore: {actual}, want {expected}")
            else:
                self.fail(
                    f"{tgt_label} Item count on {target.id}/{bucket.name} after restoring "
                    f"backup {backup_id} is {actual}, expected {expected} (primary's "
                    f"count when the backup was taken)"
                    if expected is not None else
                    f"{tgt_label} No items on target {target.id}/{bucket.name} after restore timeout"
                )

        # Post-restore rebalance on secondary to verify the cluster is healthy
        # and rebalances complete successfully after the restore reset
        if not is_same and target_fusion:
            self.PrintStep(
                f"Post-restore rebalance on secondary {target.id} "
                f"to verify rebalance completes after restore"
            )
            # Scale down first when scaling up would pass the CP's node limit
            # (the secondary is at 27 after restoring a 27-node primary).
            delta = self.secondary_rebalance_delta
            if self.secondary_num_nodes["data"] + delta > self.max_rebl_nodes:
                delta = -delta
            rebalance_minutes = []
            for step in (delta, -delta):
                direction = "up" if step > 0 else "down"
                step_start = time.time()
                self._trigger_rebalance_on_secondary(
                    step,
                    label=f"post-restore scale-{direction} on secondary",
                )
                rebalance_minutes.append(round((time.time() - step_start) / 60, 1))
            self._report_rollback_events(
                target, backup_id, restore_start, rebalance_minutes)

        # Verify fusion state on target
        if target_fusion:
            self.fusion_monitor.set_admin_credentials(target)
            status, fusion_state = FusionRestAPI(target.master).get_fusion_status()
            self.assertTrue(status, f"Failed to get fusion status directly from {target.id}")
            self.assertEqual(
                fusion_state.get("state"),
                "enabled",
                f"Fusion must remain enabled on target {target.id} after restore, "
                f"got: {fusion_state.get('state')}",
            )
            self.log.info(
                f"{tgt_label} Fusion state on {target.id} post-restore: {fusion_state.get('state')}"
            )

        # Restart mutation thread if same-cluster restore kept it stopped
        if is_same:
            self._resume_workload()

        # Every check above passed -- this backup has now been fully
        # consumed (restored + verified) and is never reused, so clean it up
        # rather than letting it accumulate for the rest of the run.
        self._delete_backup(backup_id)

    def _report_rollback_events(self, target, backup_id, restore_start,
                                rebalance_minutes):
        """
        Log how many replica rollbacks on *target* since *restore_start*
        failed and reset the vBucket (MB-75394), with the post-restore
        rebalance times, then the table for every restore so far. Reports
        only: never fails the test.
        """
        under_load = self._backup_under_load.pop(backup_id, False)
        try:
            per_node = self.cp_monitor.fusion_aws_util.count_rollback_events_on_cluster_instances(
                target.id, restore_start)
        except Exception as e:
            self.log.warning(f"Could not count rollback events on {target.id}: {e}")
            per_node = {}
        totals = dict.fromkeys(
            self.cp_monitor.fusion_aws_util.ROLLBACK_LOG_EVENTS, 0)
        unread = 0
        for instance_id, counts in per_node.items():
            if counts is None:
                unread += 1
                continue
            for event, n in counts.items():
                totals[event] += n
            if any(counts.values()):
                self.log.info(f"Rollback events on {instance_id}: {counts}")
        entry = {
            "backup": backup_id,
            "under_load": under_load,
            "rebalance_min": rebalance_minutes,
            "unread_nodes": unread,
            **totals,
        }
        self._rollback_report.append(entry)
        log = self.log.warning if totals["reset"] or totals["not_found"] else self.log.info
        log(f"[secondary] Rollbacks after restoring {backup_id} "
            f"(backup taken {'under load' if under_load else 'quiesced'}): {entry}")
        self.log.info("Rollback events per restore so far (MB-75394):")
        for row in self._rollback_report:
            self.log.info(f"  {row}")

    # ------------------------------------------- primary scaling pass helper

    def _primary_scaling_pass(self, direction, rebl_step_idx):
        """
        One horizontal scaling step on the primary cluster.

        :param direction: +1 = scale-up, -1 = scale-down
        :param rebl_step_idx: index into self.rebl_steps
        """
        primary = self.primary_cluster
        tenant = self.primary_tenant
        step = self.rebl_steps[rebl_step_idx % len(self.rebl_steps)]

        for service in self.rebl_services:
            config = self.rebalance_config(service, direction * step)
            rebalance_task = self.task.async_rebalance_capella(
                self.pod, tenant, primary, config, timeout=self.rebalance_timeout
            )
            kill = None
            if direction > 0 and self._stress_due(
                    "backup_during_rebalance", self.backup_during_rebalance):
                self._backup_during_rebalance(primary)
            elif direction > 0 and self._stress_due(
                    "kill_kv_during_rebalance", self.kill_kv_during_rebalance):
                kill = self._start_kv_kill(primary, "kill KV during rebalance")
            try:
                self.monitor_cluster_status(tenant, primary, rebalance_task)
            except AssertionError as e:
                if not kill:
                    raise
                # A node lost mid-rebalance may make the CP fail the rebalance.
                # That is acceptable as long as the failure is clean: the
                # cluster must return to healthy within the recovery timeout.
                # A hang, or a cluster that never recovers, still fails.
                self._finish_kv_kill(*kill, primary, "kill KV during rebalance")
                self._stress_report[-1] = (
                    f"kill KV during rebalance: the rebalance failed cleanly "
                    f"after the node loss ({str(e)[:200]}) and {primary.id} "
                    f"returned to healthy")
                self.log.info(f"[stress] {self._stress_report[-1]}")
                return
            if kill:
                self._finish_kv_kill(*kill, primary, "kill KV during rebalance")
            self.fusion_monitor.get_fusion_uploader_map(tenant, primary, self.find_master)
            self.sleep(60, "post-primary-rebalance settle")
            result = self.cp_monitor.monitor_fusion_accelerator_nodes_killed_after_rebalance(
                primary
            )
            self.assertTrue(
                result,
                f"Accelerator nodes not killed after primary rebalance",
            )
            self.log_rebalance_report()
            self.scan_memcahced_logs(primary)
            self.parse_accelerator_logs()
            self.check_asg_cleanup_after_rebalance()

    # ------------------------------------------------------- main test

    def test_backup_restore_volume(self):
        """
        Fusion EBS snapshot backup/restore volume test.

        Primary cluster runs h/v scaling loops under continuous mutation load.
        EBS snapshot backups are taken on primary (cluster-level) and restored
        to the configured target (same primary or secondary cluster).
        Each cross-cluster restore validates:
          - data continuity on target per bucket
          - old guest-volume cleanup on secondary
          - new guest-volume creation on secondary (post-restore rebalance)
          - fusion state preservation
          - fusion S3 log-store bucket purged by cleanFusionBucket
        """
        self._init_ops_stop_event = threading.Event()

        def _init_ops_rate_monitor():
            while not self._init_ops_stop_event.is_set():
                for cluster in [self.primary_cluster]:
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

        self.initial_setup()
        self._init_ops_stop_event.set()

        primary = self.primary_cluster
        tenant = self.primary_tenant

        # Scale on the deploy compute unless fusion_compute says otherwise.
        # The old m5.4xlarge default moved every scaling step to an x86
        # 4xlarge, whatever the cluster was deployed on.
        self.compute["data"] = self.input.param("fusion_compute", self.compute["data"])
        self.fusion_rebalances = {}  # cluster.id -> list of rebalance IDs; see VolumeTest.setUp

        h_scaling = self.input.param("h_scaling", True)
        v_scaling = self.input.param("v_scaling", False)

        self.services = self.input.param("services", "data")
        self.rebl_services = self.input.param("rebl_services", self.services).split("-")
        self.rebl_steps = [
            int(n) for n in str(self.input.param("rebl_steps", "3-5-7-8")).split("-")
        ]
        self.cycles = self.input.param("cycles", 1)

        # Background EBS volume monitoring for primary
        ebs_cleanup_thread = threading.Thread(
            target=self.cp_monitor.check_ebs_guest_vol_deletion,
            kwargs={
                "tenant": tenant,
                "cluster": primary,
                "fusion_monitor_util": self.fusion_monitor,
                "stop_run_event": self.stop_run_event,
                "find_master_func": self.find_master,
            },
        )
        ebs_cleanup_thread.start()

        ebs_available_thread = threading.Thread(
            target=self.cp_monitor.monitor_available_volumes_by_fusion_rebalance,
            kwargs={
                "cluster": primary,
                "fusion_rebalances": self.fusion_rebalances,
                "stop_run_event": self.stop_run_event,
            },
        )
        ebs_available_thread.start()

        # ------------------------------------------------------------------ H-scaling
        if h_scaling:
            self.loop = 0
            while self.loop < self.cycles:
                self.loop += 1

                # Scale-up iterations on primary
                for rebl_step in range(self.iterations):
                    self.PrintStep(f"Cycle {self.loop}: Scale UP step {rebl_step}")
                    self._primary_scaling_pass(direction=+1, rebl_step_idx=rebl_step)

                    backup_id = self._take_backup_and_verify()
                    self._restore_and_verify(backup_id)

                # Scale-down iterations on primary
                for rebl_step in range(self.iterations):
                    self.PrintStep(f"Cycle {self.loop}: Scale DOWN step {rebl_step}")
                    self._primary_scaling_pass(direction=-1, rebl_step_idx=rebl_step)

                    backup_id = self._take_backup_and_verify()
                    self._restore_and_verify(backup_id)

        # ------------------------------------------------------------------ V-scaling
        if v_scaling:
            provider = self.input.param("provider", "aws").lower()
            compute_list = AWS.compute if provider == "aws" else (
                AZURE.compute if provider == "azure" else GCP.compute
            )
            disk_increment = self.input.param("increment", 10)
            disk_change = 1
            compute_change = 1

            # Disk rebalances
            self.loop = 0
            while self.loop < self.iterations:
                self.PrintStep(f"V-scale disk step {self.loop}")
                self.loop += 1

                for service in self.rebl_services:
                    if service not in ["query"]:
                        if provider == "azure":
                            idx = AZURE.StorageType.order.index(self.storage_type)
                            self.storage_type = AZURE.StorageType.order[idx + disk_change]
                            self.disk[service] = AZURE.StorageType.type[self.storage_type]["min"]
                            self.iops[service] = AZURE.StorageType.type[self.storage_type]["iops"]["min"]
                        else:
                            self.disk[service] = self.disk[service] + disk_increment
                    config = self.rebalance_config(service)
                    rebalance_task = self.task.async_rebalance_capella(
                        self.pod, tenant, primary, config, timeout=self.rebalance_timeout
                    )
                    self.monitor_cluster_status(tenant, primary, rebalance_task)
                    self.fusion_monitor.get_fusion_uploader_map(
                        tenant, primary, self.find_master
                    )
                    self.sleep(60, "post disk-rebalance settle")
                    result = self.cp_monitor.monitor_fusion_accelerator_nodes_killed_after_rebalance(
                        primary
                    )
                    self.assertTrue(result, "Accelerator nodes not killed after disk rebalance")
                    self.log_rebalance_report()
                    self.scan_memcahced_logs(primary)
                    self.parse_accelerator_logs()
                    self.check_asg_cleanup_after_rebalance()

                disk_increment *= -1
                disk_change *= -1

                backup_id = self._take_backup_and_verify()
                self._restore_and_verify(backup_id)

            # Compute rebalances
            self.loop = 0
            while self.loop < self.iterations:
                self.PrintStep(f"V-scale compute step {self.loop}")
                self.loop += 1

                for service in self.rebl_services:
                    comp = compute_list.index(self.compute[service])
                    new_comp = comp + compute_change
                    if 0 <= new_comp < len(compute_list):
                        self.compute[service] = compute_list[new_comp]
                    config = self.rebalance_config()
                    rebalance_task = self.task.async_rebalance_capella(
                        self.pod, tenant, primary, config, timeout=self.rebalance_timeout
                    )
                    self.monitor_cluster_status(tenant, primary, rebalance_task)
                    self.fusion_monitor.get_fusion_uploader_map(
                        tenant, primary, self.find_master
                    )
                    self.sleep(60, "post compute-rebalance settle")
                    result = self.cp_monitor.monitor_fusion_accelerator_nodes_killed_after_rebalance(
                        primary
                    )
                    self.assertTrue(
                        result, "Accelerator nodes not killed after compute rebalance"
                    )
                    self.log_rebalance_report()
                    self.scan_memcahced_logs(primary)
                    self.parse_accelerator_logs()
                    self.check_asg_cleanup_after_rebalance()

                compute_change *= -1

                backup_id = self._take_backup_and_verify()
                self._restore_and_verify(backup_id)

        # ------------------------------------------------------------------ EBS cleanup
        # Check before setting stop_run_event: monitor_ebs_cleanup loops
        # only while that event is clear, so setting it first made this
        # check return False on every complete run.
        result = self.check_ebs_cleanup_for_cluster(primary)
        self.stop_run_event.set()
        self.assertTrue(
            result,
            f"EBS guest-volume cleanup failed on primary cluster {primary.id}",
        )
        self.log.info(f"EBS cleanup verified for primary cluster {primary.id}")
        for line in self._stress_report:
            self.log.info(f"[stress] result: {line}")
        # A stress step that was switched on but never ran would otherwise pass
        # silently (#85: kill_kv_during_rebalance needs a second scale-up pass
        # and iterations=1 has only one).
        enabled = {
            "kill_kv_during_backup": self.kill_kv_during_backup,
            "kill_kv_during_restore": self.kill_kv_during_restore,
            "backup_during_rebalance": self.backup_during_rebalance,
            "kill_kv_during_rebalance": self.kill_kv_during_rebalance,
        }
        missed = [n for n, on in enabled.items() if on and n not in self._stress_done]
        self.assertFalse(
            missed,
            f"[stress] enabled but never applied: {missed}. "
            f"backup_during_rebalance and kill_kv_during_rebalance each need "
            f"their own scale-up pass, so use iterations >= 2 when both are on.")
