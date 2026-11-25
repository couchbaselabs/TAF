"""
KV rate limiting (8.5+, MB-64385) helpers shared by the backup tests.

What the backup tests can expect from the server
------------------------------------------------
The PRD first asked for backup and restore to be exempt from bucket
throttling. MB-70229, which would have given them that exemption, was closed
Won't Do: a backup's DCP streams and a restore's writes are throttled like
any other client of the bucket. The documented ways to run them at full
speed are to turn throttling off for the duration, or to leave part of the
node capacity unassigned so they draw on the free pool.

So no test built on this assumes backup is exempt. They check that backup
and restore stay correct under a limit, that the limit applies to them, and
that the two ways around it behave as described.

Conf params
-----------
throttle_node_capacity    node_capacity, units/s per node    (default 5000)
throttle_reserved         throttleReserved of a bucket       (default 100)
throttle_hard_limit       throttleHardLimit of a bucket      (default 200)
throttle_slowdown_factor  how many times slower than the unthrottled run
                          counts as the limit having applied (default 1.5)

throttle_control          control arm, for a run and not for a conf entry:
                          the test runs the same steps with throttling
                          left off and no limits set, and the checks that
                          need a limit are skipped. Tells an effect of
                          throttling from one of the environment
                                                             (default False)

The limits are applied by the tests after setUp, so the initial load is not
throttled.
"""

import time

from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from throttling_helper import ThrottlingHelper


class BackupThrottlingMixin(object):
    # What an unlimited bucket reports for throttleHardLimit, and the
    # default node_capacity (2^64 - 1)
    UNLIMITED = 2 ** 64 - 1

    def throttle_setup(self):
        """Call at the end of setUp."""
        self.throttle_node_capacity = self.input.param(
            "throttle_node_capacity", 5000)
        self.throttle_reserved = self.input.param("throttle_reserved", 100)
        self.throttle_hard_limit = self.input.param(
            "throttle_hard_limit", 200)
        self.throttle_slowdown_factor = self.input.param(
            "throttle_slowdown_factor", 1.5)
        self.throttle_control = self.input.param("throttle_control", False)
        if self.throttle_control:
            self.log.warning("throttle_control=True: CONTROL RUN, throttling "
                             "stays off and no limits are set")
        self.throttle_cluster_rest = ClusterRestAPI(self.cluster.master)
        self.throttle_helper = ThrottlingHelper(self.cluster.master, self.log)
        # Node settings as found, read before the first change
        self._node_throttle_settings_before = None

    def throttle_teardown(self):
        """Call before the base tearDown: put the node settings back the way
        they were found. A cluster left throttled, or left with a small node
        capacity, slows down or breaks whatever runs on these nodes next.
        Never raises, so it cannot hide the failure that ended the test."""
        before = getattr(self, "_node_throttle_settings_before", None)
        if before is None:
            return
        enabled = str(before.get("throttle_enabled", False)).lower()
        capacity = before.get("node_capacity", self.UNLIMITED)
        try:
            status, content = \
                self.throttle_cluster_rest.manage_global_memcached_setting(
                    throttle_enabled=enabled, node_capacity=capacity)
            if not status:
                self.log.error(f"Could not restore the node throttle "
                               f"settings to throttle_enabled={enabled}, "
                               f"node_capacity={capacity}: {content}")
        except Exception as e:
            self.log.error(f"Could not restore the node throttle settings, "
                           f"the cluster may be left throttled: {e}")

    # ------------------------------------------------------------------
    # Node settings
    # ------------------------------------------------------------------

    def _node_throttle_settings(self):
        status, content = \
            self.throttle_cluster_rest.manage_global_memcached_setting()
        if not status or not isinstance(content, dict):
            self.fail(f"Could not read the node throttle settings: {content}")
        return content

    def _set_node_throttling(self, enabled=None, node_capacity=None,
                             timeout=60):
        """Change throttle_enabled and/or node_capacity for the cluster and
        wait until memcached on every data node runs with it."""
        if self.throttle_control:
            self.log.info(f"Control run: not setting throttle_enabled="
                          f"{enabled}, node_capacity={node_capacity}")
            return
        if self._node_throttle_settings_before is None:
            self._node_throttle_settings_before = \
                self._node_throttle_settings()
            self.log.info(f"Node throttle settings before the test: "
                          f"{self._node_throttle_settings_before}")
        status, content = \
            self.throttle_cluster_rest.manage_global_memcached_setting(
                throttle_enabled=None if enabled is None
                else str(bool(enabled)).lower(),
                node_capacity=node_capacity)
        if not status:
            self.fail(f"Setting throttle_enabled={enabled}, "
                      f"node_capacity={node_capacity} failed: {content}")
        self.log.info(f"Node throttle settings now: "
                      f"{self._node_throttle_settings()}")
        if enabled is None:
            return
        end_time = time.time() + timeout
        actual = dict()
        while time.time() < end_time:
            actual = dict()
            for node in self.cluster.kv_nodes:
                status, effective = \
                    ClusterRestAPI(node).get_effective_memcached_setting()
                actual[node.ip] = effective.get("throttle_enabled") \
                    if status and isinstance(effective, dict) else None
            if all(value == bool(enabled) for value in actual.values()):
                return
            time.sleep(2)
        self.fail(f"memcached did not pick up throttle_enabled={enabled} "
                  f"within {timeout}s: {actual}")

    # ------------------------------------------------------------------
    # Bucket limits
    # ------------------------------------------------------------------

    def _limit_bucket(self, bucket, reserved=None, hard_limit=None):
        """Set the bucket's limits (the conf's by default) and check they
        read back. Throttling must already be enabled with a node capacity
        the reservation fits in."""
        if self.throttle_control:
            self.log.info(f"Control run: not limiting bucket {bucket.name}")
            return
        reserved = self.throttle_reserved if reserved is None else reserved
        hard_limit = self.throttle_hard_limit if hard_limit is None \
            else hard_limit
        self.bucket_util.update_bucket_property(
            self.cluster.master, bucket,
            throttle_reserved=reserved, throttle_hard_limit=hard_limit)
        self._assert_bucket_limits(bucket.name, reserved, hard_limit)
        if not self.throttle_helper.validate_memcached_throttle_settings(
                self.cluster.kv_nodes, bucket.name, reserved, hard_limit,
                timeout=60):
            self.fail(f"memcached is not running bucket {bucket.name} with "
                      f"throttle_reserved={reserved}, "
                      f"throttle_hard_limit={hard_limit}")

    def _throttle_bucket(self, bucket, node_capacity=None, reserved=None,
                         hard_limit=None):
        """Turn throttling on and limit the bucket. Node capacity goes
        first: a bucket's reservation is taken out of it."""
        self._set_node_throttling(
            enabled=True,
            node_capacity=self.throttle_node_capacity
            if node_capacity is None else node_capacity)
        self._limit_bucket(bucket, reserved=reserved, hard_limit=hard_limit)

    def _assert_bucket_limits(self, bucket_name, reserved, hard_limit,
                              context=""):
        limits = self.throttle_helper.get_bucket_throttle_limits(bucket_name)
        self.log.info(f"Bucket {bucket_name} throttle limits{context}: "
                      f"{limits}")
        if self.throttle_control:
            return
        self.assertEqual(
            (limits["throttleReserved"], limits["throttleHardLimit"]),
            (reserved, hard_limit),
            f"Throttle limits of bucket {bucket_name}{context}: {limits}, "
            f"expected throttleReserved={reserved}, "
            f"throttleHardLimit={hard_limit}")

    # ------------------------------------------------------------------
    # Counters
    # ------------------------------------------------------------------

    def _counters(self, bucket_name):
        return self.throttle_helper.get_throttle_counters(
            self.cluster.kv_nodes, bucket_name)

    def _measure(self, label, bucket_name, func, *args, **kwargs):
        """Run func and return (seconds it took, change in the bucket's
        throttle counters while it ran)."""
        before = self._counters(bucket_name)
        start = time.time()
        func(*args, **kwargs)
        elapsed = round(time.time() - start, 1)
        delta = ThrottlingHelper.counters_delta(
            before, self._counters(bucket_name))
        self.log.info(f"THROTTLE {label}: bucket={bucket_name} "
                      f"elapsed={elapsed}s {delta}")
        return elapsed, delta

    def _assert_limit_applied(self, label, elapsed, delta, reference):
        """The limit must have shown on the operation: requests were held
        back (throttle_count_total moved), or it took materially longer
        than the same operation without a limit. Either is accepted because
        the tests do not rely on which of the two a DCP stream shows."""
        if self.throttle_control:
            return
        counted = delta["throttle_count_total"] > 0
        slowed = elapsed >= reference * self.throttle_slowdown_factor
        if not (counted or slowed):
            self.fail(f"{label} took {elapsed}s against {reference}s "
                      f"without a limit, and throttle_count_total did not "
                      f"move ({delta}). Backup and restore are throttled "
                      f"like any client (MB-70229), so either the limit was "
                      f"not in force, this traffic bypassed it, or the "
                      f"limit is too loose for the data set: lower "
                      f"throttle_hard_limit")

    def _assert_throttled(self, label, delta):
        """For client writes pushed well past the limit: requests must have
        been held back, or the test did not run under throttling at all."""
        if self.throttle_control:
            self.log.info(f"Control run: {label}: {delta}")
            return
        self.assertGreater(
            delta["throttle_count_total"], 0,
            f"{label}: throttle_count_total did not move, so the limit "
            f"never engaged and the test did not run under throttling. "
            f"Lower throttle_hard_limit. {delta}")

    def _assert_not_throttled(self, label, delta):
        self.assertEqual(
            delta["throttle_count_total"], 0,
            f"{label}: requests were throttled: {delta}")

    def _assert_none_rejected(self, label, delta):
        """reject_count_total counts requests to the bucket that memcached
        refused to run: a request that failed validation, and a request
        over the limit from a client in non-blocking throttling mode, which
        is refused where other clients are delayed. cbbackupmgr and cbcontbk
        are delayed, so on a cluster that is not changing none may be
        refused during a backup or restore. The counter is the bucket's,
        not the backup's, so do not use this while nodes are joining or
        leaving."""
        self.assertEqual(
            delta["reject_count_total"], 0,
            f"{label}: requests were rejected: {delta}")
