"""
Fusion Billing Volume Test -- CP database billing verification layered onto
the VolumeTest flows.

Layer 3 test class. Extends VolumeTest and runs its flows UNCHANGED, with
billing checks hooked around every VolumeTest.rebalance_all_clusters():

  test_billing_volume            VolumeTest.test_volume_scaling() + billing,
                                 INLINE on the main thread. Billing is the
                                 point of this test: every billing problem is
                                 recorded as it is found and the test fails
                                 once, at the end, with the full list (one
                                 bad rebalance does not hide the rest).
  test_volume_peak_accelerators  VolumeTest.test_volume_peak_accelerators()
                                 + billing on a SEPARATE BACKGROUND THREAD.
                                 Billing must never break, slow down or fail
                                 this (very expensive) run: every billing
                                 query/trigger/check runs on one daemon
                                 thread (_BillingWorker), every problem or
                                 error is only logged as a WARNING
                                 ("[billing] ANOMALY"), and at the end the
                                 main thread waits at most
                                 billing_end_wait_secs for billing work.
                                 Run it through this class to get billing;
                                 through VolumeTest it has none.

What is verified (both tests):
  per rebalance  billing.pagerTask: waits for one per accelerator the test
                 observed and fails on a different count; shardSizeInBytes,
                 downloadCompletedAt, usageCategory, TTL; no duplicate
                 nodeIDs; billing.variable for every UTC day the rebalance
                 touched (BillPagerTasks triggered on demand); AWS-burn-vs-
                 bill estimate (informational); a fresh re-read of every
                 earlier rebalance's variable record (overwrite check)
  per UTC hour   HourlyBillingWindowTracker: CP-billed node count vs the
                 nodes TAF observed (fusion_cp_billing_monitor.py)
  end of run     fixed SSD + bucket charge VALUES on every hourly record since
                 the first full hour after setup (verify_fixed_billing_values),
                 and at least one rebalance billed (require_fusion_rebalance)

models.HourlyBillingRecord is deliberately not checked per rebalance: an
on-demand ClusterBilling right after a rebalance gives a misleading picture
of the hour (see the CAUTION note in fusion_cp_billing_monitor.py). The
hourly tracker triggers it once per hour after phone-home data settles.

Params (on top of the VolumeTest flow's own params):
  billing_verification           default True; False = no billing at all
  verify_variable_and_hourly_billing  default True; False skips the
                                 on-demand billing.variable check and the
                                 hourly tracker (both trigger real CP jobs)
  require_fusion_rebalance       default True
  verify_fixed_billing_values    default True
  fail_on_hourly_billing_mismatch  default True (a mismatch is a billing
                                 problem; False only logs it)
  inter_rebalance_wait_secs      gap after every rebalance (main thread);
                                 default 600 (billing) / 0 (peak)
  billing_end_wait_secs          peak only: max wait at the end for billing
                                 work (default 1800)
  hourly_billing_flush_at_end    wait for the last hour(s) to become
                                 reportable; default True (billing) /
                                 False (peak)
  hourly_billing_poll_interval_secs, hourly_billing_report_delay_minutes,
  hourly_billing_flush_timeout_secs (grace after the last pending hour is
  due, default 2400), cp_db_refresh_secs (reconnect age, default 2400)
  cp_eks_cluster_name, cp_role_arn, cp_external_id (or
  jenkins_cpcli_role_external_id), cp_namespace -- CP DB access; names are
  auto-derived from the pod URL / account_id when not given

CP Couchbase credentials are never passed as test params -- KubectlCPDBUtil
reads them from the cluster-wide cp-couchbase-auth Secret once connected.

test_verify_variable_billing_records() remains as a standalone utility for
checking billing.variable against planUUIDs from a past run (grep its log for
"Scheduled billing check:").
"""

import queue
import re
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone

from capellaAPI.capella.dedicated.CapellaAPI import CapellaAPI
from capella_utils.dedicated import CapellaUtils

from .fusion_volume import VolumeTest
from .fusion_cp_billing_monitor import FusionCPBillingMonitor, HourlyBillingWindowTracker
from .fusion_aws_util import FUSION_ASSUME_ROLE_NAME
from .fusion_cost_monitor import FusionCostMonitor, AcceleratorCostTracker
from .kubectl_cp_db_util import KubectlCPDBUtil

# The CP Couchbase database always lives in this region regardless of which
# region a test's own CBS cluster targets (self.aws_region) -- never derive
# this from a test's region param, or CP DB access breaks for any run
# targeting a non-us-east-1 cluster.
CP_EKS_REGION = "us-east-1"

# CP EKS cluster naming convention mirrors the sandbox slug embedded in the
# pod URL, e.g. pod "cloudapi.qe-7.sandbox...avengers.com" -> cluster
# "qe-7-cp-eks", "sbx-10..." -> "sbx-10-cp-eks" -- same slug
# dedicatedbasetestcase.py itself already sniffs via url.find("qe-")/"sbx-"/"dev".
_SANDBOX_SLUG_RE = re.compile(r"(qe|sbx|dev)-\d+")

# Test methods whose billing runs on the background thread and never fails
# the test (see module docstring).
_BACKGROUND_BILLING_TESTS = {"test_volume_peak_accelerators"}

# ClusterBilling runs at :15 for the hour that just ended; give a fixed-cost
# check this long past its first billingPeriod before expecting records.
_FIRST_HOURLY_RECORD_GRACE = timedelta(minutes=20)


class _SafeAcceleratorCostTracker(AcceleratorCostTracker):
    """observe() is called from inside VolumeTest's own accelerator-monitor
    loop (main flow) -- it must never raise there."""

    def observe(self, instances):
        try:
            super().observe(instances)
        except Exception:
            pass


class _BillingWorker:
    """Single daemon thread running billing jobs one at a time, in submit
    order. A job can never propagate an exception out of the thread."""

    def __init__(self, log, on_error):
        self.log = log
        self._on_error = on_error
        self._q = queue.Queue()
        self._thread = threading.Thread(
            target=self._run, name="billing-sidecar", daemon=True)
        self._thread.start()

    def submit(self, label, fn, *args, **kwargs):
        self._q.put((label, fn, args, kwargs))

    def _run(self):
        while True:
            item = self._q.get()
            try:
                if item is None:
                    return
                label, fn, args, kwargs = item
                start = time.time()
                try:
                    fn(*args, **kwargs)
                    self.log.info(f"[billing] {label}: done in {time.time() - start:.0f}s")
                except BaseException as e:  # noqa: BLE001 -- isolation is the point
                    try:
                        self._on_error(label, e, traceback.format_exc())
                    except BaseException:
                        pass
            finally:
                self._q.task_done()

    def wait_idle(self, timeout_secs):
        """Wait until every submitted job finished; False on timeout."""
        deadline = time.time() + max(0, timeout_secs)
        while self._q.unfinished_tasks:
            if time.time() >= deadline:
                return False
            time.sleep(5)
        return True

    def stop(self):
        self._q.put(None)


class FusionBillingVolumeTest(VolumeTest):
    """VolumeTest flows with CP billing verification -- inline for
    test_billing_volume, on a background thread for
    test_volume_peak_accelerators (see module docstring)."""

    # -------------------------------------------------------------------------
    # setUp / tearDown
    # -------------------------------------------------------------------------

    def setUp(self):
        super().setUp()

        # Background (never-fail) mode is decided by which test is running,
        # so setUp itself already knows whether a billing problem may raise.
        self._billing_background = self._testMethodName in _BACKGROUND_BILLING_TESTS

        # Defaults first, so hooks and tearDown can rely on these existing
        # even if the background-mode setup below fails.
        self.billing_monitor = None
        self.kubectl_cp_db_util = None
        self.cost_monitor = None
        self._cp_db_connected_at = 0.0
        self._billing_lock = threading.Lock()
        self._billing_failures = []
        self._billing_reported = False
        self._billing_worker = None
        self._billing_hooks_enabled = False
        self._billing_setup_error = None
        self._hourly_trackers = {}
        # Every (tenant, cluster, plan_uuid) seen over the run, never cleared
        # -- re-read after every rebalance to catch a later rebalance's
        # BillPagerTasks overwriting an earlier rebalance's variable record.
        self._all_billing_checks = []
        self._rebalance_counter = 0
        self._last_step_label = None
        self._batch_cost_trackers = {}
        self._batch_monitor_end = None
        self._fixed_billing_since = None
        self.cp_eks_cluster_name = None
        self.cp_role_arn = None
        self.cp_external_id = None
        self.cp_namespace = None

        # billing_verification=False disables CP DB checks entirely -- the
        # connect is skipped too, so a broken CP connection can't abort setUp.
        self.billing_verification = self.input.param("billing_verification", True)
        # Gates the on-demand billing.variable check and the hourly tracker:
        # those trigger real CP jobs rather than only reading.
        self.verify_variable_and_hourly_billing = self.input.param(
            "verify_variable_and_hourly_billing", True)
        self.require_fusion_rebalance = self.input.param("require_fusion_rebalance", True)
        self.verify_fixed_billing_values = self.input.param("verify_fixed_billing_values", True)

        bg = self._billing_background
        self.inter_rebalance_wait_secs = int(self.input.param(
            "inter_rebalance_wait_secs", 0 if bg else 600))
        self.billing_end_wait_secs = int(self.input.param("billing_end_wait_secs", 1800))
        self.hourly_billing_flush_at_end = self.input.param(
            "hourly_billing_flush_at_end", not bg)

        self.hourly_billing_poll_interval_secs = self.input.param(
            "hourly_billing_poll_interval_secs",
            HourlyBillingWindowTracker.DEFAULT_POLL_INTERVAL_SECS)
        self.hourly_billing_report_delay_minutes = self.input.param(
            "hourly_billing_report_delay_minutes",
            HourlyBillingWindowTracker.DEFAULT_REPORT_DELAY_MINUTES)
        # Grace AFTER the last pending hour becomes due (stop_and_flush
        # measures from there): room for the tracker's retries.
        self.hourly_billing_flush_timeout_secs = self.input.param(
            "hourly_billing_flush_timeout_secs", 2400)
        # On by default. AV-140399/AV-140402 were closed "As Designed" and
        # neither is about the billed node count, so a billed-vs-observed
        # node count mismatch for an hour is a finding, not known noise.
        self.fail_on_hourly_billing_mismatch = self.input.param(
            "fail_on_hourly_billing_mismatch", True)
        # The jenkins-cp-cli session KubectlCPDBUtil assumes expires after
        # about an hour; _fresh_billing_monitor() reconnects once older.
        self.cp_db_refresh_secs = self.input.param("cp_db_refresh_secs", 2400)

        if not self.billing_verification:
            return
        if not bg:
            self._init_cp_access()
            return
        try:
            self._init_cp_access(connect=False)
        except Exception as e:
            self._billing_setup_error = f"billing setup failed, billing disabled: {e}"
            self.billing_verification = False
            self.log.warning(f"[billing] {self._billing_setup_error}")

    def _init_cp_access(self, connect=True):
        """Resolve CP access params (and connect, inline mode). Raises."""
        # Auto-derived so a billing run needs no extra Jenkins-side params;
        # still overridable for a differently-named CP cluster/role.
        self.cp_eks_cluster_name = self.input.param(
            "cp_eks_cluster_name", None) or self._derive_cp_eks_cluster_name()
        self.cp_role_arn = self.input.param(
            "cp_role_arn", None) or self._derive_cp_role_arn()
        # cp_role_arn is the same jenkins-cp-cli role, so its trust policy
        # expects the same external ID unless overridden.
        self.cp_external_id = self.input.param(
            "cp_external_id",
            self.input.param("jenkins_cpcli_role_external_id", None))
        self.cp_namespace = self.input.param("cp_namespace", None)
        if not self.cp_eks_cluster_name or not self.cp_role_arn:
            raise ValueError(
                "Could not derive cp_eks_cluster_name/cp_role_arn (pod URL "
                f"'{self.pod.url_public}' has no recognizable sandbox slug, "
                "and/or no account_id is available via tenant.account_id or "
                "the ini-wide [capella] account_id) -- pass them explicitly "
                "via -p cp_eks_cluster_name=<name>,cp_role_arn=<arn>")
        # AWS burn-vs-CP-bill estimate, logged (never asserted).
        self.cost_monitor = FusionCostMonitor(self.fusion_aws_util, self.log)
        if connect:
            self._connect_cp_db()

    def _derive_cp_eks_cluster_name(self):
        """CP EKS cluster name from the pod URL's sandbox slug, or None (e.g.
        a "stage"/prod-style URL with no such convention)."""
        match = _SANDBOX_SLUG_RE.search(self.pod.url_public)
        if not match:
            return None
        return f"{match.group(0)}-cp-eks"

    def _derive_cp_role_arn(self):
        """arn:aws:iam::{account_id}:role/jenkins-cp-cli, account_id from the
        primary tenant (multi-account runs) or the ini-wide [capella]
        account_id; None if neither. VolumeTest only exposes self.tenants."""
        primary_tenant = self.tenants[0] if self.tenants else None
        account_id = getattr(primary_tenant, "account_id", None) \
            or self.input.capella.get("account_id")
        if not account_id:
            return None
        return f"arn:aws:iam::{account_id}:role/{FUSION_ASSUME_ROLE_NAME}"

    def tearDown(self):
        # Best-effort billing cleanup; must never stop VolumeTest's own
        # tearDown (cluster cleanup, log collection) from running. Trackers
        # are only stopped here (no flush): the normal path flushes them at
        # the end of the test itself.
        try:
            self._billing_hooks_enabled = False
            if getattr(self, "_billing_worker", None):
                self._billing_worker.stop()
        except Exception as e:
            self.log.warning(f"Error stopping billing worker: {e}")
        for tracker in list(getattr(self, "_hourly_trackers", {}).values()):
            try:
                tracker.stop()
            except Exception as e:
                self.log.warning(f"Error stopping hourly billing tracker: {e}")
        self._hourly_trackers = {}

        # If the test died before its own end-of-run report, still print
        # whatever billing problems were found so far.
        failures = list(getattr(self, "_billing_failures", []))
        if failures and not getattr(self, "_billing_reported", False):
            self.log.error(
                f"Billing problems found before the test stopped "
                f"({len(failures)}):\n" + "\n".join(f"  - {f}" for f in failures))

        try:
            if getattr(self, "kubectl_cp_db_util", None):
                self.kubectl_cp_db_util.disconnect()
        except Exception as e:
            self.log.warning(f"Error while disconnecting CP DB kubectl util: {e}")
        super().tearDown()

    # -------------------------------------------------------------------------
    # CP DB connection management
    # -------------------------------------------------------------------------

    def _connect_cp_db(self):
        """
        (Re)establish the CP EKS connection, replacing any previous one.
        Raises on failure.

        KubectlCPDBUtil must be given genuine BASE credentials so its own
        IAMLib can assume cp_role_arn -- never self.aws_iam.get_credentials()
        (an already-assumed jenkins-cp-cli session; AWS rejects re-assuming
        the same role from it: "...assumed-role/jenkins-cp-cli/<session>
        isn't the right user to assume the role"). Only explicit
        aws_access_key/aws_secret_key params are passed; otherwise
        KubectlCPDBUtil falls back to the AWS_ACCESS_KEY_ID_004/
        AWS_SECRET_ACCESS_KEY_004 env vars (Gerrit 249816).

        Called again at every rebalance batch, since cp_role_arn's assumed
        session has a TTL a multi-hour run outlives. Holds
        FusionCPBillingMonitor.N1QL_LOCK, the lock every query takes, so a
        reconnect waits for an in-flight query (e.g. from an hourly tracker)
        instead of killing its port-forward.
        """
        with FusionCPBillingMonitor.N1QL_LOCK:
            self._connect_cp_db_locked()

    def _fresh_billing_monitor(self):
        """
        self.billing_monitor, reconnecting first if the connection is older
        than cp_db_refresh_secs. Used by the hourly trackers, which run while
        a long rebalance is in progress and would otherwise keep using an
        expired session until the next rebalance batch reconnects.
        """
        with FusionCPBillingMonitor.N1QL_LOCK:
            age = time.time() - self._cp_db_connected_at
            if age > self.cp_db_refresh_secs:
                self.log.info(f"CP DB connection is {int(age)}s old, reconnecting")
                self._connect_cp_db_locked()
            return self.billing_monitor

    def _connect_cp_db_locked(self):
        """Body of _connect_cp_db(); caller holds FusionCPBillingMonitor.N1QL_LOCK."""
        if not self.cp_eks_cluster_name or not self.cp_role_arn:
            raise RuntimeError("cp_eks_cluster_name/cp_role_arn not set")
        old = self.kubectl_cp_db_util
        if old:
            try:
                old.disconnect()
            except Exception as e:
                self.log.warning(f"Error disconnecting previous CP DB kubectl util: {e}")

        # Raw test-param overrides only (never self.aws_access_key/... --
        # those may be the already-assumed session described above).
        access_key = self.input.param("aws_access_key", None)
        secret_key = self.input.param("aws_secret_key", None)
        session_token = self.input.param("aws_session_token", None)

        # CP_EKS_REGION, not self.aws_region (the CBS cluster's region): it is
        # used for both the AssumeRole STS call and locating the CP EKS cluster.
        self.kubectl_cp_db_util = KubectlCPDBUtil(
            access_key, secret_key, session_token, region=CP_EKS_REGION)
        if not self.kubectl_cp_db_util.connect(
                self.cp_eks_cluster_name, self.cp_role_arn, self.cp_external_id):
            raise RuntimeError(
                f"Failed to connect to CP EKS cluster '{self.cp_eks_cluster_name}'")
        self.billing_monitor = FusionCPBillingMonitor(
            self.log, self.kubectl_cp_db_util, namespace=self.cp_namespace)
        self._cp_db_connected_at = time.time()

    # -------------------------------------------------------------------------
    # Billing problems and dispatch (inline vs background)
    # -------------------------------------------------------------------------

    def _billing_failure(self, message):
        """Record a billing problem. Inline mode: the test fails on all of
        them at the end. Background mode: logged as a WARNING only."""
        try:
            with self._billing_lock:
                self._billing_failures.append(message)
            if self._billing_background:
                self.log.warning(f"[billing] ANOMALY: {message}")
            else:
                self.log.error(f"BILLING CHECK FAILED: {message}")
        except Exception:
            pass

    def _fail_on_billing_failures(self):
        """Inline mode: fail the test once, listing every billing problem."""
        self._billing_reported = True
        if not self._billing_failures:
            self.log.info("All billing checks passed for every rebalance and hour")
            return
        summary = "\n".join(f"  {i}. {f}" for i, f in enumerate(self._billing_failures, 1))
        self.fail(
            f"{len(self._billing_failures)} billing problem(s) found during the "
            f"run:\n{summary}")

    def _on_billing_job_error(self, label, exc, tb):
        self._billing_failure(f"{label}: {type(exc).__name__}: {exc}")
        try:
            self.log.warning(f"[billing] {label} traceback:\n{tb}")
        except Exception:
            pass

    def _run_billing(self, label, fn, *args, **kwargs):
        """Inline mode: run fn now (it may raise, like any other check).
        Background mode: queue it on the billing thread; never raises."""
        if not self._billing_hooks_enabled:
            return
        if not self._billing_background:
            fn(*args, **kwargs)
            return
        try:
            self._billing_worker.submit(label, fn, *args, **kwargs)
        except Exception as e:
            self.log.warning(f"[billing] could not queue '{label}': {e}")

    def _guarded(self, label, fn, *args, **kwargs):
        """Main-thread billing bookkeeping. Background mode swallows (logs)
        any error so the VolumeTest flow is never affected."""
        if not self._billing_background:
            return fn(*args, **kwargs)
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            self.log.warning(f"[billing] {label} failed: {e}")
            return None

    def _enable_billing(self):
        """First thing in a test method."""
        if self._billing_setup_error:
            self._billing_failure(self._billing_setup_error)
            return
        if not self.billing_verification:
            self.log.warning("billing_verification=False -- no billing checks this run")
            return
        if self._billing_background:
            try:
                self._billing_worker = _BillingWorker(self.log, self._on_billing_job_error)
            except Exception as e:
                self._billing_failure(f"could not start billing thread: {e}")
                return
        self._billing_hooks_enabled = True
        mode = ("background thread, never fails the test"
                if self._billing_background else "inline")
        self.log.info(
            f"[billing] enabled ({mode}, inter_rebalance_wait_secs="
            f"{self.inter_rebalance_wait_secs}, hourly_billing_flush_at_end="
            f"{self.hourly_billing_flush_at_end}"
            + (f", billing_end_wait_secs={self.billing_end_wait_secs}"
               if self._billing_background else "")
            + ")")

    def _finish_billing(self, flow_completed):
        """End of a test method. Runs the end-of-run checks (only if the
        VolumeTest flow completed), then: inline mode fails on every billing
        problem; background mode waits at most billing_end_wait_secs, logs a
        summary and never raises."""
        if not self._billing_background:
            if self._billing_hooks_enabled and flow_completed:
                self._billing_hooks_enabled = False
                self._billing_final_job()
            self._billing_hooks_enabled = False
            self._fail_on_billing_failures()
            return
        try:
            if self._billing_hooks_enabled and flow_completed:
                self._billing_worker.submit("end-of-run billing checks", self._billing_final_job)
                self.log.info(f"[billing] waiting up to {self.billing_end_wait_secs}s "
                              f"for billing work to finish")
                if not self._billing_worker.wait_idle(self.billing_end_wait_secs):
                    self._billing_failure(
                        f"billing work still running after {self.billing_end_wait_secs}s "
                        f"-- abandoned, results above are partial")
            elif self._billing_hooks_enabled:
                self.log.warning("[billing] test flow did not complete -- "
                                 "skipping end-of-run billing checks")
            self._billing_hooks_enabled = False
            self._billing_reported = True
            with self._billing_lock:
                failures = list(self._billing_failures)
            if failures:
                self.log.warning(
                    f"[billing] SUMMARY: {len(failures)} billing anomaly(ies) over "
                    f"{len(self._all_billing_checks)} fusion rebalance(s) "
                    f"(never fails this test):\n  " + "\n  ".join(failures))
            else:
                self.log.info(
                    f"[billing] SUMMARY: no billing anomalies over "
                    f"{len(self._all_billing_checks)} fusion rebalance(s) / "
                    f"{self._rebalance_counter} rebalance step(s)")
        except Exception as e:
            try:
                self.log.warning(f"[billing] error finishing billing: {e}")
            except Exception:
                pass

    # -------------------------------------------------------------------------
    # Billing helpers
    # -------------------------------------------------------------------------

    @staticmethod
    def _usage_days_from_pager_tasks(pager_tasks):
        """
        The distinct UTC days the pagerTasks were completed on.

        BillPagerTasks bills one UTC day at a time. Triggering it only for
        "now" misses a rebalance that finished just before midnight UTC
        (billing check runs after midnight) or one whose accelerators
        finished on both sides of midnight -- the check would then report a
        missing or short variable record that is really a test artefact.
        """
        days = set()
        for task in pager_tasks or []:
            ts = task.get("downloadCompletedAt") or task.get("registeredAt")
            if not ts or ts.startswith("0001-01-01"):
                continue
            # CP writes UTC timestamps from Go, often with nanoseconds, which
            # datetime.fromisoformat() rejects on Python 3.10 -- the date
            # prefix is all that is needed.
            try:
                day = datetime.strptime(ts[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            days.add(day)
        return sorted(days) or [datetime.now(timezone.utc)]

    def _new_plan_uuid(self, cluster, uuid_before):
        """planUUID appended to self.fusion_rebalances[cluster.id] by the
        rebalance just finished, or None (DCP rebalance / below threshold).
        self.fusion_rebalances is keyed per cluster.id, so other clusters'
        entries are never mistaken for this one's."""
        cluster_rebalances = self.fusion_rebalances.get(cluster.id, [])
        if len(cluster_rebalances) > uuid_before:
            return cluster_rebalances[-1]
        return None

    def _build_capella_api(self, tenant) -> CapellaAPI:
        """CapellaAPI carrying TOKEN_FOR_INTERNAL_SUPPORT (self.pod.TOKEN) for
        FusionCPBillingMonitor's on-demand job triggers (same construction as
        CapellaUtils.create_tenant_feature_flag())."""
        return CapellaAPI(
            self.pod.url_public,
            tenant.api_secret_key,
            tenant.api_access_key,
            tenant.user,
            tenant.pwd,
            self.pod.TOKEN,
        )

    def _get_live_node_count(self, tenant, cluster) -> int:
        """Current live KV node count for a cluster, via the Capella nodes API."""
        return len(CapellaUtils.get_nodes(self.pod, tenant, cluster.id))

    def _get_live_node_ids(self, tenant, cluster) -> set:
        """Current live node hostnames, via the Capella nodes API (every
        distinct node seen in an hour feeds HourlyBillingWindowTracker)."""
        return {n.get("hostname") for n in CapellaUtils.get_nodes(self.pod, tenant, cluster.id)}

    def _live_node_count_or_none(self, tenant, cluster):
        try:
            return self._get_live_node_count(tenant, cluster)
        except Exception as e:
            self.log.warning(
                f"Could not fetch live node count for hourly billing tracker, "
                f"cluster={cluster.id}: {e}")
            return None

    # -------------------------------------------------------------------------
    # HourlyBillingWindowTracker lifecycle
    # -------------------------------------------------------------------------

    def _start_hourly_billing_trackers(self):
        """One HourlyBillingWindowTracker per cluster (clusters must exist)."""
        if not self.verify_variable_and_hourly_billing:
            return
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                tracker = HourlyBillingWindowTracker(
                    self.log, cluster.id,
                    # Callables, not frozen objects: the CP DB connection and
                    # CapellaAPI creds are rebuilt during the run.
                    get_billing_monitor_fn=self._fresh_billing_monitor,
                    get_capella_api_fn=lambda t=tenant: self._build_capella_api(t),
                    get_live_node_ids_fn=lambda t=tenant, c=cluster: self._get_live_node_ids(t, c),
                    poll_interval_secs=self.hourly_billing_poll_interval_secs,
                    report_delay_minutes=self.hourly_billing_report_delay_minutes,
                )
                tracker.start()
                self._hourly_trackers[cluster.id] = tracker

    def _stop_hourly_billing_trackers(self, flush=True):
        """
        Stop every tracker. With flush, wait for each still-pending hour to
        become due and get reported (stop_and_flush), and report any hour
        that was never checked; without flush (peak default) the last
        hour(s) of the run are simply not compared.
        """
        all_mismatches = []
        unreported = []
        for cluster_id, tracker in list(self._hourly_trackers.items()):
            if flush:
                tracker.stop_and_flush(timeout=self.hourly_billing_flush_timeout_secs)
                gave_up = tracker.given_up_hours()
                unreported.extend(
                    (cluster_id, h, h in gave_up) for h in tracker.unreported_hours())
            else:
                tracker.stop()
            all_mismatches.extend(tracker.mismatches)
        self._hourly_trackers.clear()
        if not flush:
            self.log.info("hourly_billing_flush_at_end=False -- the last hour(s) "
                          "of the run were not compared")

        for m in all_mismatches:
            message = (
                f"hourly billing node count mismatch: cluster={m['cluster_id']} "
                f"hour={m['hour']} observed unique nodes={m['observed_unique_nodes']} "
                f"(max concurrent={m['observed_max_nodes']}), "
                f"billed nodes={m['billed_nodes']} (billingPeriod={m['billing_period']})")
            if self.fail_on_hourly_billing_mismatch:
                self._billing_failure(message)
            else:
                self.log.error(message)

        # An hour the tracker never managed to check is a coverage hole,
        # not a pass: report it rather than letting it vanish.
        for cluster_id, hour, gave_up in unreported:
            why = ("ClusterBilling trigger or record query kept failing -- see "
                   "the HourlyBillingWindowTracker warnings" if gave_up else
                   "the flush ended before this hour was due; no attempt failed")
            self._billing_failure(
                f"hourly billing for cluster={cluster_id} hour={hour.isoformat()} "
                f"was never checked ({why})")

    # -------------------------------------------------------------------------
    # Billing jobs (inline, or on the billing thread in background mode)
    # -------------------------------------------------------------------------

    def _billing_setup_job(self):
        self._start_hourly_billing_trackers()
        self._connect_cp_db()
        if not self.billing_monitor.verify_billing_factors_exist():
            self._billing_failure(
                "required fusion billing factors missing from billing.credit_factors")

    def _billing_batch_job(self, step_label, step_start, step_end,
                           batch, nodes_before, all_checks):
        """
        :param batch: [(tenant, cluster, plan_uuid_or_None, cost_tracker)]
            for every cluster rebalanced in this step
        :param nodes_before: {cluster_id: node count before the step}
        :param all_checks: snapshot of every (tenant, cluster, plan_uuid) so far
        """
        for tenant, cluster, _plan_uuid, _tracker in batch:
            tracker = self._hourly_trackers.get(cluster.id)
            if not tracker:
                continue
            try:
                before = nodes_before.get(cluster.id)
                after = self._live_node_count_or_none(tenant, cluster)
                node_change = (f"{before}->{after}"
                               if before is not None and after is not None else "unknown")
                tracker.record_scaling_operation(step_label, node_change, step_start, step_end)
            except Exception as e:
                self.log.warning(f"Could not record scaling op for cluster={cluster.id}: {e}")

        checks = [(t, c, p, ct) for t, c, p, ct in batch if p]
        if not checks:
            self.log.info(f"{step_label}: no fusion planUUID on any cluster "
                          f"(DCP rebalance / below threshold) -- nothing to verify")
            return
        # Fresh CP EKS session at this batch boundary (see _connect_cp_db).
        self._connect_cp_db()
        for tenant, cluster, plan_uuid, cost_tracker in checks:
            if self._billing_background:
                # One rebalance's error must not skip the others' checks.
                try:
                    self._verify_one_rebalance(tenant, cluster, plan_uuid, cost_tracker)
                except Exception as e:
                    self._billing_failure(
                        f"billing checks for cluster={cluster.id} planUUID={plan_uuid} "
                        f"raised {type(e).__name__}: {e}")
                    self.log.warning(traceback.format_exc())
            else:
                self._verify_one_rebalance(tenant, cluster, plan_uuid, cost_tracker)

        # Re-fetch (fresh, uncached) billing.variable for every rebalance seen
        # so far -- guards against this rebalance's on-demand BillPagerTasks
        # clobbering an earlier rebalance's record.
        if self.verify_variable_and_hourly_billing:
            self.billing_monitor.log_all_variable_records_summary(
                [(c.id, p) for _, c, p in all_checks])

    def _verify_one_rebalance(self, tenant, cluster, plan_uuid, cost_tracker):
        self.log.info(f"=== Billing verification: cluster={cluster.id}, planUUID={plan_uuid} ===")
        bm = self.billing_monitor

        # Accelerator instances this test itself saw for the rebalance
        # (polled every 5s by monitor_cluster_accelerator_instances: every
        # instance seen during the rebalance, including ones from a CP
        # deployment retry). Each accelerator writes one pagerTask when it
        # completes, so this is the count the pagerTasks are compared against.
        observed_accelerators = len(cost_tracker.snapshot()) if cost_tracker else None

        # The pagerTask write is fire-and-forget from each accelerator's
        # /complete call, so with hundreds of accelerators they arrive over
        # time: wait until the count reaches the observed accelerator count
        # or stops growing, and use THAT set for every later check.
        pager_tasks = bm.wait_for_pager_tasks(
            cluster.id, plan_uuid, expected_count=observed_accelerators)
        if not bm.verify_pager_tasks_after_rebalance(
                cluster.id, plan_uuid, tasks=pager_tasks,
                expected_count=observed_accelerators):
            self._billing_failure(
                f"pagerTask check failed for cluster={cluster.id}, "
                f"planUUID={plan_uuid} ({len(pager_tasks or [])} pagerTask(s), "
                f"{observed_accelerators} accelerator instance(s) observed) -- "
                f"see the PagerTask validation errors above")

        # Idempotency -- no duplicate nodeIDs
        if not bm.verify_no_duplicate_pager_tasks(cluster.id, plan_uuid):
            self._billing_failure(
                f"duplicate pagerTask (or dedup query failed) for cluster={cluster.id}, "
                f"planUUID={plan_uuid} -- double-billing risk")

        bm.log_billing_summary(cluster.id, plan_uuid)

        if not self.verify_variable_and_hourly_billing:
            return
        expected_gib = sum(
            max(0, t.get("shardSizeInBytes", 0)) for t in (pager_tasks or [])
        ) / bm.BYTES_PER_GIB
        if not bm.trigger_and_verify_variable_record(
                self._build_capella_api(tenant), cluster.id, plan_uuid,
                usage_dates=self._usage_days_from_pager_tasks(pager_tasks),
                expected_gib=expected_gib):
            self._billing_failure(
                f"billing.variable check failed for cluster={cluster.id}, "
                f"planUUID={plan_uuid} (expected {expected_gib:.4f} GiB from "
                f"pagerTasks) -- see the variable record errors above")

        # AWS burn vs CP bill -- informational only, never asserted.
        credit_quantity = None
        try:
            records = bm.query_variable_records(cluster.id, plan_uuid)
            if records:
                # One record per UTC day the rebalance touched
                credit_quantity = sum(r.get("creditQuantity") or 0 for r in records)
        except Exception as e:
            self.log.warning(
                f"Could not re-query billing.variable creditQuantity for cost "
                f"comparison, cluster={cluster.id} planUUID={plan_uuid}: {e}")
        if self.cost_monitor:
            try:
                self.cost_monitor.estimate_and_log_rebalance_cost(
                    cluster.id, plan_uuid,
                    cost_tracker.snapshot() if cost_tracker else {},
                    expected_gib, credit_quantity)
            except Exception as e:
                self.log.warning(f"AWS cost comparison failed for planUUID={plan_uuid}: {e}")

    def _billing_final_job(self):
        self._connect_cp_db()
        self._stop_hourly_billing_trackers(flush=self.hourly_billing_flush_at_end)

        if self.require_fusion_rebalance and not self._all_billing_checks:
            self._billing_failure(
                "no rebalance in this run produced a fusion planUUID (every step "
                "fell back to DCP?) -- no variable billing was verified. Load "
                "more data or set require_fusion_rebalance=False")
        self.log.info(
            f"Variable billing checked for {len(self._all_billing_checks)} "
            f"fusion rebalance(s) over {self._rebalance_counter} rebalance step(s)")

        if not (self.verify_fixed_billing_values and self._fixed_billing_since):
            return
        since = self._fixed_billing_since
        if datetime.now(timezone.utc) < since + _FIRST_HOURLY_RECORD_GRACE:
            self.log.info(
                f"Fixed SSD/bucket billing check skipped: the run ended before "
                f"the first full billing hour after setup ({since.isoformat()}) "
                f"was billed")
            return
        since_str = since.strftime("%Y-%m-%dT%H:%M:%SZ")
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                if not self.billing_monitor.verify_fixed_fusion_costs(
                        cluster.id, since_str, len(cluster.buckets)):
                    self._billing_failure(
                        f"fixed fusion billing (SSD/bucket) check failed for "
                        f"cluster={cluster.id} since {since_str} -- see the "
                        f"fixed fusion billing errors above")

    # -------------------------------------------------------------------------
    # VolumeTest hooks -- no-ops unless billing is enabled for this test
    # -------------------------------------------------------------------------

    def PrintStep(self, msg=None):
        # Rebalance steps print a "Rebalance Config:" banner after the real
        # step heading; keep the heading as the label for billing logs.
        if msg and not str(msg).startswith("Rebalance Config"):
            self._last_step_label = msg
        super().PrintStep(msg)

    def run_initial_setup_with_monitors(self):
        super().run_initial_setup_with_monitors()
        if not self._billing_hooks_enabled:
            return
        # First full hour after setup: buckets exist and fusion is enabled for
        # the whole of every billingPeriod from here on.
        self._fixed_billing_since = (
            datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
            + timedelta(hours=1))
        if not self._billing_background:
            self.PrintStep("Verify fusion billing factors in CP database")
        self._run_billing("billing setup (trackers, CP DB, factors)", self._billing_setup_job)

    def monitor_cluster_status_batch(self, rebalance_tasks, cost_tracker_map=None):
        if not self._billing_hooks_enabled or cost_tracker_map is not None:
            return super().monitor_cluster_status_batch(rebalance_tasks, cost_tracker_map)
        self._batch_cost_trackers = self._guarded(
            "cost tracker setup",
            lambda: {t: _SafeAcceleratorCostTracker() for t in rebalance_tasks}) or {}
        try:
            return super().monitor_cluster_status_batch(
                rebalance_tasks, self._batch_cost_trackers or None)
        finally:
            self._batch_monitor_end = datetime.now(timezone.utc)

    def rebalance_all_clusters(self, config, check_max_slots=False):
        """VolumeTest.rebalance_all_clusters, unchanged, then that step's
        billing checks (inline, or queued to the billing thread), then the
        inter-rebalance gap."""
        if not self._billing_hooks_enabled:
            return super().rebalance_all_clusters(config, check_max_slots=check_max_slots)

        pre = self._guarded("pre-rebalance bookkeeping", self._billing_pre_rebalance)
        rebalance_tasks = super().rebalance_all_clusters(config, check_max_slots=check_max_slots)
        if pre is not None:
            self._guarded("post-rebalance bookkeeping",
                          self._billing_post_rebalance, pre, rebalance_tasks)

        if self.inter_rebalance_wait_secs:
            self.sleep(self.inter_rebalance_wait_secs,
                       f"Wait {self.inter_rebalance_wait_secs}s before next rebalance")
        return rebalance_tasks

    def _billing_pre_rebalance(self):
        self._rebalance_counter += 1
        uuids_before = {}
        tracked = []
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                uuids_before[cluster.id] = len(self.fusion_rebalances.get(cluster.id, []))
                if cluster.id in self._hourly_trackers:
                    tracked.append((tenant, cluster))
        self._batch_cost_trackers = {}
        self._batch_monitor_end = None

        # "Before" node counts (hourly tracker labels only) are a Capella REST
        # call -- fetched on a throwaway daemon thread so the main flow never
        # waits on it.
        nodes_before = {}

        def _fetch():
            for tenant, cluster in tracked:
                nodes_before[cluster.id] = self._live_node_count_or_none(tenant, cluster)
        if tracked:
            threading.Thread(target=_fetch, name="billing-nodes-before", daemon=True).start()

        return {
            "step_label": f"#{self._rebalance_counter} {self._last_step_label or 'rebalance'}",
            "uuids_before": uuids_before,
            "nodes_before": nodes_before,
            "step_start": datetime.now(timezone.utc),
        }

    def _billing_post_rebalance(self, pre, rebalance_tasks):
        step_end = self._batch_monitor_end or datetime.now(timezone.utc)
        batch = []
        for rebalance_task in rebalance_tasks:
            cluster = rebalance_task.cluster
            plan_uuid = self._new_plan_uuid(cluster, pre["uuids_before"].get(cluster.id, 0))
            if plan_uuid:
                self._all_billing_checks.append((rebalance_task.tenant, cluster, plan_uuid))
                self.log.info(f"Scheduled billing check: cluster={cluster.id}, "
                              f"planUUID={plan_uuid}")
            else:
                self.log.info(f"No fusion planUUID recorded for cluster={cluster.id} "
                              f"-- DCP rebalance or below threshold, skipping billing check")
            batch.append((rebalance_task.tenant, cluster, plan_uuid,
                          self._batch_cost_trackers.get(rebalance_task)))
        self._run_billing(
            f"billing checks for rebalance {pre['step_label']}",
            self._billing_batch_job, pre["step_label"], pre["step_start"], step_end,
            batch, pre["nodes_before"], list(self._all_billing_checks))

    # -------------------------------------------------------------------------
    # Test methods
    # -------------------------------------------------------------------------

    def test_billing_volume(self):
        """
        VolumeTest.test_volume_scaling() exactly as the volume suite runs it
        (h/v/vh scaling, parallel per-tenant monitoring, log scans,
        backups/XDCR), with billing checked inline after every rebalance (see
        module docstring). Every billing problem is collected and the test
        fails once at the end, after the whole volume flow, with the list.
        """
        self._enable_billing()
        self.test_volume_scaling()
        self._finish_billing(flow_completed=True)

    def test_volume_peak_accelerators(self):
        """
        VolumeTest.test_volume_peak_accelerators() unchanged, with billing on
        a background thread. Billing NEVER fails or blocks this test: every
        billing result/error is logged as a WARNING, no inter-rebalance gap
        is added (unless inter_rebalance_wait_secs is set), and at the end
        the main thread waits at most billing_end_wait_secs (default 1800).
        """
        self._enable_billing()
        flow_completed = False
        try:
            super().test_volume_peak_accelerators()
            flow_completed = True
        finally:
            self._finish_billing(flow_completed)

    def test_verify_variable_billing_records(self):
        """
        Standalone follow-up check for the daily billing.variable aggregate
        of planUUIDs from an earlier run. Must run at least one full
        BillPagerTasks cron cycle (18:30 UTC daily, for the previous UTC day)
        after the rebalances being checked. Reuses setUp() purely for the CP
        DB connection -- provisioning a cluster for it is wasted setup cost;
        revisit with a lighter setUp if this becomes a frequently-run job.

        Parameters:
          verify_cluster_id   Cluster ID whose rebalances to check (required)
          verify_plan_uuids   Hyphen-separated planUUIDs, e.g. the ones logged
                              as "Scheduled billing check: cluster=...,
                              planUUID=..." by an earlier run (required)
        """
        cluster_id = self.input.param("verify_cluster_id", None)
        plan_uuids_param = self.input.param("verify_plan_uuids", None)
        if not cluster_id or not plan_uuids_param:
            self.fail(
                "verify_cluster_id and verify_plan_uuids are required, e.g. "
                "-p verify_cluster_id=<id>,verify_plan_uuids=<uuid1>-<uuid2>"
            )
        plan_uuids = plan_uuids_param.split("-")

        failures = []
        for plan_uuid in plan_uuids:
            self.log.info(
                f"=== Variable billing verification: cluster={cluster_id}, "
                f"planUUID={plan_uuid} ==="
            )
            pager_tasks = self.billing_monitor.query_pager_tasks_for_rebalance(
                cluster_id, plan_uuid
            )
            if not pager_tasks:
                failures.append(
                    f"planUUID={plan_uuid}: no PagerTask documents found — "
                    f"cannot compute an expected GiB total to cross-check against"
                )
                continue
            expected_gib = sum(
                max(0, t.get("shardSizeInBytes", 0)) for t in pager_tasks
            ) / self.billing_monitor.BYTES_PER_GIB

            result = self.billing_monitor.verify_variable_record_after_rebalance(
                cluster_id, plan_uuid, expected_gib=expected_gib
            )
            if not result:
                failures.append(f"planUUID={plan_uuid}: variable record verification FAILED")

        self.assertFalse(
            failures,
            f"Variable billing verification failed for {len(failures)}/{len(plan_uuids)} "
            f"rebalance(s):\n" + "\n".join(failures)
        )
