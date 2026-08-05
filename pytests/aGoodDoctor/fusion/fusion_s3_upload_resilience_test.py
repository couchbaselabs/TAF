"""
Fusion S3 Connectivity Resilience Test

Validates that fusion's S3 log-store paths -- both the *upload* path on
Couchbase server (KV) nodes and the *download* path on fusion accelerator
nodes -- correctly buffer/retry when connectivity to Amazon S3 is
intermittently unreachable, and that no data is lost and no process crashes
while either path is disrupted.

Fault injection mechanism
--------------------------
AWS FIS action ``aws:network:disrupt-connectivity`` (scope="s3") is used
against the subnet(s) hosting the relevant node role. FIS implements this by
cloning the subnet's network ACL, adding deny rules (tagged managedByFIS=true)
for traffic to/from the Regional Amazon S3 endpoint, associating the clone
with the subnet for the experiment's `duration`, then restoring the original
ACL once the experiment ends. This is a full traffic block (not added
latency) scoped only to S3 traffic -- KV/cluster traffic on the same subnet
is unaffected.

Two independently-tracked "disruption injectors" run this same mechanism
against two different node roles, on two different timelines, because of how
those roles' S3 usage differs:

  * ``upload`` -- targets Couchbase server (KV) node subnets. Server nodes
    exist for the entire test and continuously upload log-store data to S3,
    so this injector starts before the initial data load and keeps running
    continuously through the load *and* the subsequent scale-out rebalance
    below -- there's no gap where server-node S3 upload traffic isn't live.

  * ``download`` -- targets fusion *accelerator* node subnets. Accelerator
    nodes are ephemeral: they only exist for the duration of a rebalance,
    spinning up to download the relevant log-store data from S3 onto a new
    EBS guest volume, which is then attached to the (new or existing)
    Couchbase server node before the accelerator instance is killed. So this
    injector only has something to disrupt while a rebalance is actually in
    flight, and is started right before -- and stopped right after --
    ``monitor_cluster_status()`` for a scale-out rebalance added specifically
    for this purpose, since that call blocks for exactly as long as
    accelerator nodes are expected to be alive and downloading/attaching.

Each injector runs a background thread that repeatedly:
  1. Picks a random disruption window between its configured
     `min_disruption_minutes` and `max_disruption_minutes`.
  2. Resolves the target subnets for that round (for ``upload`` this is
     resolved once upfront since server nodes already exist; for
     ``download`` it's re-resolved every round, with a short bounded retry,
     since accelerator nodes may not have appeared yet).
  3. Creates and starts an S3-connectivity-disruption FIS experiment against
     those subnets for that duration.
  4. Waits for the experiment to reach a terminal state (or is force-stopped
     if the injector is signaled to stop first).
  5. Sleeps a random gap between `min_gap_minutes` and `max_gap_minutes`
     before the next disruption window, so disruptions are scattered rather
     than back-to-back.

After the load and rebalance complete, the test waits for fusion's
pending-bytes backlog to drain on each cluster (proving the upload path
recovered), checks EBS guest-volume cleanup (proving the download path's
hydrated volumes were cleaned up despite the disruptions during their
hydration), validates the loaded item count, and scans server + dp-agent
logs for errors.

Test classes
------------
  FusionS3ConnectivityResilienceTest -- end-to-end S3 upload + download
      resilience validation
"""

import datetime
import random
import threading
import time

from .awslib.fis_lib import iso8601_duration_to_seconds
from .fusion_volume import VolumeTest


class _DisruptionInjectorState:
    """
    Per-injector runtime state: the background thread plus the bookkeeping
    needed to force-stop an in-flight FIS experiment and clean up its
    template even if the injector is signaled to stop while blocked inside
    an experiment.

    One instance is kept per injector name (e.g. "upload" / "download") in
    FusionS3ConnectivityResilienceTest._disruption_injectors, so the two
    fault paths can run concurrently and independently.
    """

    def __init__(self, name):
        self.name = name
        self.stop_event = threading.Event()
        self.thread = None
        self.lock = threading.Lock()
        self.active_template_id = None
        self.active_experiment_id = None


class FusionS3ConnectivityResilienceTest(VolumeTest):
    """
    Injects intermittent AWS FIS S3-connectivity disruptions against both
    Couchbase server-node subnets (S3 upload path) and fusion accelerator-
    node subnets (S3 download path) to validate fusion's log-store transfer
    buffering/retry behavior on both paths.
    """

    def setUp(self):
        VolumeTest.setUp(self)
        self.min_disruption_minutes = self.input.param("min_disruption_minutes", 10)
        self.max_disruption_minutes = self.input.param("max_disruption_minutes", 15)
        self.min_gap_minutes = self.input.param("min_gap_minutes", 2)
        self.max_gap_minutes = self.input.param("max_gap_minutes", 5)

        # Download-side (accelerator) disruption windows default to the same
        # ranges as upload, but can be overridden independently since the
        # download injector's active window (a single rebalance) is much
        # shorter-lived than upload's (the whole load).
        self.download_min_disruption_minutes = self.input.param(
            "download_min_disruption_minutes", self.min_disruption_minutes)
        self.download_max_disruption_minutes = self.input.param(
            "download_max_disruption_minutes", self.max_disruption_minutes)
        self.download_min_gap_minutes = self.input.param(
            "download_min_gap_minutes", self.min_gap_minutes)
        self.download_max_gap_minutes = self.input.param(
            "download_max_gap_minutes", self.max_gap_minutes)

        # Accelerator nodes only appear once a rebalance actually starts
        # spinning up ASGs, so the first per-round subnet resolution can
        # legitimately come back empty -- retry for a short bounded window
        # rather than failing outright.
        self.download_subnet_resolve_timeout = self.input.param(
            "download_subnet_resolve_timeout", 120)
        self.download_subnet_resolve_poll_interval = self.input.param(
            "download_subnet_resolve_poll_interval", 20)

        self.s3_resilience_scale_out_nodes = self.input.param(
            "s3_resilience_scale_out_nodes", 3)

        # Named injector states -- pre-created (but not started) so tearDown
        # can always safely iterate over them even if the test fails before
        # starting one or both.
        self._disruption_injectors = {
            "upload": _DisruptionInjectorState("upload"),
            "download": _DisruptionInjectorState("download"),
        }

    def tearDown(self):
        self._stop_all_disruption_injectors()
        VolumeTest.tearDown(self)

    def test_s3_connectivity_resilience_during_volume_scale(self):
        """
        Validate fusion S3 log-store resilience -- both upload (server-node)
        and download (accelerator-node) paths -- under intermittent
        connectivity loss.

        Flow:
          1. Resolve Couchbase server-node subnets for every cluster and
             start the ``upload`` disruption injector against them.
          2. Run the same volume-scale data load as
             VolumeTest.test_volume_scaling's initial_setup() while the
             upload injector disrupts/restores S3 connectivity in the
             background.
          3. Trigger a scale-out rebalance per cluster. Right before
             monitoring that rebalance (the window during which accelerator
             nodes exist and are downloading log-store data from S3), start
             the ``download`` disruption injector against that cluster's
             accelerator-node subnets; stop it as soon as monitoring
             completes.
          4. Stop the upload injector once the rebalance phase is done.
          5. Verify fusion drains its pending-bytes backlog and EBS guest
             volumes are cleaned up on every cluster, validate the expected
             item count, and scan server/dp-agent logs for errors.

        Parameters (via test config):
          min_disruption_minutes / max_disruption_minutes -- random range for
              each upload-injector disruption window's duration (default
              10 / 15)
          min_gap_minutes / max_gap_minutes -- random range for the gap
              between upload-injector disruption windows (default 2 / 5)
          download_min_disruption_minutes / download_max_disruption_minutes --
              same, for the download injector (default: same as upload)
          download_min_gap_minutes / download_max_gap_minutes -- same, for
              the download injector (default: same as upload)
          download_subnet_resolve_timeout -- bounded retry window (seconds)
              for resolving accelerator-node subnets each round before
              skipping that round (default 120)
          download_subnet_resolve_poll_interval -- poll interval (seconds)
              while retrying accelerator-node subnet resolution (default 20)
          s3_resilience_scale_out_nodes -- number of data nodes to add in the
              scale-out rebalance used to exercise the download path
              (default 3)
        """
        cluster_ids = []
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                subnet_ids = self.fusion_aws_util.get_subnet_ids_for_cluster_nodes(
                    cluster.id, node_role="couchbase")
                if not subnet_ids:
                    self.fail(
                        f"No Couchbase server-node subnets resolved for "
                        f"cluster {cluster.id} -- cannot inject S3 "
                        f"connectivity disruptions")
                cluster_ids.append(cluster.id)
                self.log.info(
                    f"Resolved server-node subnets for cluster {cluster.id}: "
                    f"{subnet_ids}")

        self._start_disruption_injector(
            name="upload",
            cluster_ids=cluster_ids,
            subnet_resolver=self._server_subnet_resolver,
            min_disruption_minutes=self.min_disruption_minutes,
            max_disruption_minutes=self.max_disruption_minutes,
            min_gap_minutes=self.min_gap_minutes,
            max_gap_minutes=self.max_gap_minutes,
            purpose_tag="fusion-s3-upload-resilience-testing",
        )

        try:
            self.PrintStep(
                "Step 1: Load volume-scale dataset while injecting "
                "intermittent S3 connectivity disruptions against "
                "Couchbase server-node subnets (upload path)")
            self.initial_setup()

            self.PrintStep(
                "Step 2: Scale-out rebalance while injecting intermittent "
                "S3 connectivity disruptions against fusion accelerator-node "
                "subnets (download path)")
            config = self.rebalance_config("data", self.s3_resilience_scale_out_nodes)
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    rebalance_task = self.task.async_rebalance_capella(
                        self.pod, tenant, cluster, config,
                        timeout=self.rebalance_timeout)

                    self._start_disruption_injector(
                        name="download",
                        cluster_ids=[cluster.id],
                        subnet_resolver=self._accelerator_subnet_resolver,
                        min_disruption_minutes=self.download_min_disruption_minutes,
                        max_disruption_minutes=self.download_max_disruption_minutes,
                        min_gap_minutes=self.download_min_gap_minutes,
                        max_gap_minutes=self.download_max_gap_minutes,
                        purpose_tag="fusion-s3-download-resilience-testing",
                    )
                    try:
                        self.monitor_cluster_status(tenant, cluster, rebalance_task)
                    finally:
                        # Stop right after monitor_cluster_status returns (or
                        # raises) -- that call is the precise window during
                        # which accelerator nodes exist, so no reason to keep
                        # disrupting their subnets once it's done.
                        self._stop_disruption_injector("download")

                    result = self.cp_monitor.monitor_fusion_accelerator_nodes_killed_after_rebalance(
                        cluster, timeout=self.fusion_infra_timeout)
                    self.assertTrue(
                        result,
                        f"Fusion Accelerator nodes not killed after "
                        f"rebalance for cluster {cluster.id}")
            self.check_asg_cleanup_after_rebalance()
        finally:
            # Server nodes keep uploading to S3 throughout, so only stop the
            # upload injector once the whole load + rebalance phase is done
            # (or if either raised) -- no more faults should be injected once
            # we start asserting on post-load state below. Also force-stop
            # the download injector here as a safety net in case the test
            # raised between starting it and reaching the finally above.
            self._stop_disruption_injector("upload")
            self._stop_disruption_injector("download")

        for tenant in self.tenants:
            for cluster in tenant.clusters:
                self.log.info(
                    f"Waiting for fusion to drain its pending-bytes backlog "
                    f"on cluster {cluster.id} after S3 disruptions stopped")
                self.fusion_monitor.wait_for_fusion_pending_byte_zero(
                    cluster, timeout=self.hydration_timeout)
                ebs_cleanup_result = self.check_ebs_cleanup_for_cluster(cluster)
                self.assertTrue(
                    ebs_cleanup_result,
                    f"check_ebs_cleanup_for_cluster failed for cluster "
                    f"{cluster.id} -- accelerator-created EBS guest volumes "
                    f"were not cleaned up despite S3 disruptions during "
                    f"their hydration")

        self.log_fusion_pending_bytes()
        self.log_fusion_log_store_data_size()

        for tenant in self.tenants:
            for cluster in tenant.clusters:
                self.data_validation(cluster)

        errors_found = False
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                if self.fusion_aws_util.scan_logs_for_errors_on_cluster_instances(cluster.id):
                    errors_found = True
                if self.fusion_aws_util.scan_dp_agent_logs_for_errors_on_cluster_instances(cluster.id):
                    errors_found = True
        self.assertFalse(
            errors_found,
            "Errors found in server or dp-agent logs after the S3 "
            "connectivity resilience test -- see log for details")

    # ------------------------------------------------------------------
    # S3 connectivity disruption injector (generalized for concurrent,
    # independently-named upload/download injectors)
    # ------------------------------------------------------------------

    def _server_subnet_resolver(self, cluster_id, stop_event):
        """
        Resolve Couchbase server-node subnets for `cluster_id`, freshly each
        round rather than off a snapshot taken before the test's scale-out
        rebalance -- new server nodes added by that rebalance need their
        subnets covered too, not just the ones present at load start.
        """
        subnet_ids = self.fusion_aws_util.get_subnet_ids_for_cluster_nodes(
            cluster_id, node_role="couchbase")
        if not subnet_ids:
            self.log.warning(
                f"No Couchbase server-node subnets resolved for cluster "
                f"{cluster_id} this round -- skipping disruption round")
        return subnet_ids

    def _accelerator_subnet_resolver(self, cluster_id, stop_event):
        """
        Resolve fusion-accelerator-node subnets for `cluster_id`, retrying
        on an empty result for up to `download_subnet_resolve_timeout`
        seconds (polling every `download_subnet_resolve_poll_interval`
        seconds) since accelerator nodes may not have appeared yet right
        after a rebalance is triggered.

        Returns [] (never raises) if still empty after the retry window --
        the caller skips that disruption round rather than failing the test;
        the hard assertion that accelerator ASGs/instances actually appear
        is already covered by monitor_cluster_status()'s internal
        monitor_cluster_accelerator_instances() check.
        """
        deadline = time.time() + self.download_subnet_resolve_timeout
        subnet_ids = self.fusion_aws_util.get_subnet_ids_for_cluster_nodes(
            cluster_id, node_role="fusion-accelerator")
        while not subnet_ids and not stop_event.is_set() and time.time() < deadline:
            self.log.info(
                f"No fusion-accelerator subnets yet for cluster {cluster_id}; "
                f"retrying (up to {self.download_subnet_resolve_timeout}s)")
            stop_event.wait(self.download_subnet_resolve_poll_interval)
            if stop_event.is_set():
                break
            subnet_ids = self.fusion_aws_util.get_subnet_ids_for_cluster_nodes(
                cluster_id, node_role="fusion-accelerator")
        if not subnet_ids:
            self.log.warning(
                f"No fusion-accelerator subnets resolved for cluster "
                f"{cluster_id} within {self.download_subnet_resolve_timeout}s "
                f"-- skipping this disruption round (accelerator nodes may "
                f"not be up yet, or the rebalance already progressed past "
                f"their download/hydration phase)")
        return subnet_ids

    def _start_disruption_injector(self, name, cluster_ids, subnet_resolver,
                                   min_disruption_minutes, max_disruption_minutes,
                                   min_gap_minutes, max_gap_minutes, purpose_tag):
        """
        (Re)start the named disruption injector's background thread.

        :param name: Injector name ("upload" / "download") -- keys into
            self._disruption_injectors
        :param cluster_ids: Cluster IDs to cycle disruptions across
        :param subnet_resolver: Callable(cluster_id, stop_event) -> list of
            subnet IDs (or [] to skip that round) for the given cluster
        :param min_disruption_minutes/max_disruption_minutes: Random range
            for each disruption window's duration
        :param min_gap_minutes/max_gap_minutes: Random range for the gap
            between disruption windows
        :param purpose_tag: Value for the FIS experiment template's
            "Purpose" tag
        """
        state = self._disruption_injectors[name]
        state.stop_event.clear()
        state.thread = threading.Thread(
            target=self._disruption_loop,
            args=(state, list(cluster_ids), subnet_resolver,
                 min_disruption_minutes, max_disruption_minutes,
                 min_gap_minutes, max_gap_minutes, purpose_tag),
            name=f"{name}-s3-connectivity-disruption-injector",
            daemon=True,
        )
        state.thread.start()

    def _disruption_loop(self, state, cluster_ids, subnet_resolver,
                         min_disruption_minutes, max_disruption_minutes,
                         min_gap_minutes, max_gap_minutes, purpose_tag):
        """
        Background loop: repeatedly disrupt then restore connectivity
        between each cluster's target subnets (as resolved by
        `subnet_resolver`) and S3, with random disruption durations and
        gaps, until `state.stop_event` is signaled.

        Started via _start_disruption_injector() and stopped via
        _stop_disruption_injector(state.name) / _stop_all_disruption_injectors().
        """
        round_num = 0
        while not state.stop_event.is_set():
            round_num += 1
            for cluster_id in cluster_ids:
                if state.stop_event.is_set():
                    break
                subnet_ids = subnet_resolver(cluster_id, state.stop_event)
                if not subnet_ids:
                    continue
                duration_minutes = random.randint(
                    min_disruption_minutes, max_disruption_minutes)
                duration = f"PT{duration_minutes}M"
                try:
                    self._run_one_disruption(
                        state, cluster_id, subnet_ids, duration, round_num, purpose_tag)
                except Exception as e:
                    self.log.error(
                        f"[{state.name}] S3 connectivity disruption round "
                        f"{round_num} for cluster {cluster_id} failed: {e}")

            if state.stop_event.is_set():
                break
            gap_minutes = random.randint(min_gap_minutes, max_gap_minutes)
            self.log.info(
                f"[{state.name}] disruption injector: sleeping {gap_minutes}m "
                f"before next round")
            state.stop_event.wait(gap_minutes * 60)

    def _run_one_disruption(self, state, cluster_id, subnet_ids, duration,
                            round_num, purpose_tag):
        """
        Create, start, and wait out a single S3-connectivity-disruption FIS
        experiment against `subnet_ids`. The experiment template is deleted
        whether the experiment reaches a terminal state normally or is
        force-stopped by _stop_disruption_injector().
        """
        experiment_name = (
            f"fusion-{state.name}-s3-disrupt-{cluster_id[:8]}-r{round_num}-"
            f"{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}"
        )
        template_id = self.fusion_aws_util.fis.create_s3_connectivity_disruption_experiment_for_subnets(
            experiment_name=experiment_name,
            subnet_ids=subnet_ids,
            duration=duration,
            tags={
                "couchbase-cloud-cluster-id": cluster_id,
                "Purpose": purpose_tag,
            },
        )
        with state.lock:
            state.active_template_id = template_id
            state.active_experiment_id = None

        if state.stop_event.is_set():
            # Stop was signaled between template creation and here -- skip
            # starting the experiment at all rather than leaving a running
            # FIS experiment nothing will force-stop once this thread exits.
            self.log.info(
                f"[{state.name}] Stop signaled before starting experiment "
                f"for template {template_id}; deleting template unused")
            with state.lock:
                state.active_template_id = None
            try:
                self.fusion_aws_util.fis.delete_experiment_template(template_id)
            except Exception as e:
                self.log.warning(f"Could not delete FIS template {template_id}: {e}")
            return

        try:
            experiment_id = self.fusion_aws_util.fis.start_experiment(template_id)
            with state.lock:
                state.active_experiment_id = experiment_id
            self.log.info(
                f"[{state.name}] Started S3 connectivity disruption "
                f"experiment {experiment_id} (cluster={cluster_id}, "
                f"subnets={subnet_ids}, duration={duration})")

            timeout = iso8601_duration_to_seconds(duration) + 300
            self.fusion_aws_util.fis.wait_for_experiment_completion(
                experiment_id, timeout=timeout)
            self.log.info(
                f"[{state.name}] S3 connectivity disruption experiment "
                f"{experiment_id} completed for cluster {cluster_id}")
        finally:
            with state.lock:
                state.active_experiment_id = None
                state.active_template_id = None
            try:
                self.fusion_aws_util.fis.delete_experiment_template(template_id)
            except Exception as e:
                self.log.warning(f"Could not delete FIS template {template_id}: {e}")

    def _stop_disruption_injector(self, name):
        """
        Signal the named injector thread to stop, force-stop any currently
        active FIS experiment (so a blocked wait_for_experiment_completion
        call unblocks promptly rather than running out its full duration),
        join the thread, then best-effort delete any FIS template left
        behind.

        Safe to call multiple times, and safe to call even if the injector
        was never started (e.g. from tearDown after an early test failure).
        """
        state = self._disruption_injectors.get(name)
        if state is None:
            return

        state.stop_event.set()

        with state.lock:
            experiment_id = state.active_experiment_id

        if experiment_id:
            try:
                self.fusion_aws_util.fis.stop_experiment(experiment_id)
            except Exception as e:
                self.log.warning(
                    f"[{name}] Could not stop active FIS experiment "
                    f"{experiment_id}: {e}")

        thread = state.thread
        if thread is not None:
            thread.join(timeout=120)
            if thread.is_alive():
                self.log.warning(
                    f"[{name}] disruption injector thread did not stop "
                    f"within 120s -- it may still be blocked inside an "
                    f"in-flight FIS experiment and will keep running as a "
                    f"daemon thread in the background")
            state.thread = None

        with state.lock:
            template_id = state.active_template_id
            state.active_experiment_id = None
            state.active_template_id = None

        if template_id:
            try:
                self.fusion_aws_util.fis.delete_experiment_template(template_id)
            except Exception as e:
                self.log.warning(
                    f"[{name}] Could not delete FIS template {template_id}: {e}")

    def _stop_all_disruption_injectors(self):
        """
        Stop every known disruption injector (upload + download). Called
        from tearDown so a running FIS experiment can never be left behind,
        regardless of where in the test method a failure occurred.

        Defensive against setUp() having failed before
        self._disruption_injectors was created.
        """
        injectors = getattr(self, "_disruption_injectors", None) or {}
        for name in list(injectors.keys()):
            try:
                self._stop_disruption_injector(name)
            except Exception as e:
                self.log.warning(f"Error stopping disruption injector '{name}': {e}")
