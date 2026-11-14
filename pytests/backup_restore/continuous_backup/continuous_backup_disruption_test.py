"""
Continuous Backup Disruption Tests
==================================
PITR correctness when a disruption lands while continuous backup is busy.

ContinuousBackupClusterOpsTest runs one cluster operation per test on an idle
cluster: it loads, waits for the continuous backup to settle, runs the
operation, then loads again. These tests keep the doc load running while the
operation is in flight, chain several operations in one test, bring a
failed-over node back with recovery instead of rebalancing it out, and kill
the continuous backup process itself. Every checkpoint taken after a
disruption is restored to, not only the first one.

Each scenario follows a failure first seen in the continuous backup system
test (sequoia tests/continuous_backup):

  test_pitr_across_graceful_failover_and_recovery_under_load
      MB-71776, MB-72723 - a vBucket leaves a node on graceful failover and
      comes back on recovery while new data is still being written.
  test_pitr_across_chained_rebalances_under_load
      MB-71976 - vBuckets move between nodes several times in a row.
  test_pitr_after_repeated_cbcontbk_kills_under_load
      MB-72019, MB-72529 - memcached and cbcontbk are killed repeatedly,
      including while files are being uploaded.
  test_pitr_across_continuous_backup_disable_and_enable
      MB-72614 - continuous backup is disabled on a bucket whose vBuckets
      have moved between nodes, then enabled again.
  test_pitr_across_graceful_failover_before_first_upload
      MB-74830 (open) - a node is gracefully failed over before its first
      continuous backup upload.
  ContinuousBackupRetentionDisruptionTest
  .test_pitr_after_retention_across_node_changes
      MB-72488, MB-72613 - retention deletes old data while nodes leave,
      rejoin and recover.
  ContinuousBackupCliTest.test_bucket_create_with_continuous_backup_via_cli
      MB-72105 - couchbase-cli bucket-create with continuous backup enabled.

Param for every test that restores:
  restore_everything  False leaves out the final restore to "everything"
                      (default True). For builds whose cbcontbk does not
                      accept "-T everything".

Note: PITR is supported only on Magma buckets. All tests use
      bucket_spec=single_bucket.continuous_backup_tests which enforces Magma.
"""
import re
import time

from backup_restore.continuous_backup.continuous_backup_base import \
    ContinuousBackupBase
from backup_restore.continuous_backup.continuous_backup_cluster_ops_test \
    import ContinuousBackupClusterOpsTest
from BucketLib.bucket import Bucket
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_tools.cb_cli import CbCli
from collections_helper.collections_spec_constants import MetaCrudParams
from couchbase_utils.security_utils.crl_utils import grep_remote_log
from pytests.bucket_collections.collections_base import CollectionBase
from shell_util.remote_connection import RemoteMachineShellConnection


class ContinuousBackupDisruptionTest(ContinuousBackupClusterOpsTest):
    """
    PITR correctness tests where the disruption overlaps the doc load and the
    continuous backup uploads. Reuses the restore / verify helpers of
    ContinuousBackupClusterOpsTest.
    """

    def setUp(self):
        super(ContinuousBackupDisruptionTest, self).setUp()
        # (label, timestamp, item_count) for every point this test will
        # restore to, in the order they were taken
        self._checkpoints = []

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _settle_baseline(self):
        """Wait once, before the first disruption, for the continuous backup
        to have uploaded the data loaded in setUp.

        A disruption that lands before the first upload of a vBucket is a
        different, already tracked, case (MB-74830, MB-72918). Settling once
        here keeps these tests on what they are meant to check: disruptions
        that land while a backup that is already running keeps uploading.
        Nothing is settled before any later disruption."""
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)

    def _start_async_load(self, create_percent=None):
        """Start the spec doc load without waiting for it, so the caller can
        run a cluster operation while documents are still being written.

        The initial_load spec creates 100% of the existing documents again,
        so every load doubles the bucket. `create_percent` overrides that
        for tests that load many times."""
        doc_loading_spec = self.bucket_util.get_crud_template_from_package(
            self.data_spec_name)
        CollectionBase.over_ride_doc_loading_template_params(
            self, doc_loading_spec)
        CollectionBase.set_retry_exceptions(
            doc_loading_spec, self.durability_level)
        if create_percent is not None:
            doc_loading_spec["doc_crud"][
                MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = \
                create_percent
        return self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, self.cluster.buckets, doc_loading_spec,
            mutation_num=0, async_load=True, validate_task=False,
            batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            load_using=self.load_docs_using)

    def _wait_for_async_load(self, load_task):
        """Wait for a load started by _start_async_load to finish.

        validate_doc_loading_results() retries the operations that failed
        while the disruption was in flight and brings the per-collection doc
        bookkeeping up to date for the next load, the same way
        CollectionsRebalance.wait_for_async_data_load_to_complete() does.

        Operations that still fail after the retry are logged, not treated as
        a test failure: the restore checks compare against the item count
        read from the bucket itself, never against what the loader planned to
        write."""
        self.task.jython_task_manager.get_task_result(load_task)
        self.bucket_util.validate_doc_loading_results(self.cluster, load_task)
        if load_task.result is False:
            self.log.warning(
                "Doc load that ran during the disruption still has failed "
                "operations after retry; continuing with the item count the "
                "bucket actually holds")
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)

    def _checkpoint(self, label):
        """Record a (timestamp, item count) pair to restore to later.

        Must be called with no load running. Timestamp and count are read
        together, after one backup interval, the same way
        ContinuousBackupClusterOpsTest captures T1 / T2."""
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self.sleep(self.continuous_backup_interval * 60,
                   f"Waiting for backup interval before checkpoint "
                   f"'{label}'")
        timestamp = self.cont_bk_mgr.get_cluster_timestamp()
        if not timestamp:
            self.fail(f"Could not read the cluster timestamp for checkpoint "
                      f"'{label}'")
        count = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)
        self.log.info(f"Checkpoint '{label}': {timestamp}, count: {count}")
        self._checkpoints.append((label, timestamp, count))

    def _restore_and_verify_checkpoints(self, restore_prefix):
        """PITR restore to every recorded checkpoint, then to "everything",
        each into an empty bucket, and compare item counts."""
        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

        # "-T everything" needs the continuous log to hold data newer than
        # the traditional backup just taken (see the same step in
        # ContinuousBackupClusterOpsTest). This catch-up wait is also what
        # fails the test if continuous backup never recovers from the
        # disruption and stops uploading.
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)
        count_latest = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)

        self._restore_recorded_checkpoints(restore_prefix, count_latest)

    def _restore_recorded_checkpoints(self, restore_prefix, count_latest):
        """PITR restore to every recorded checkpoint, then to "everything",
        each into an empty bucket, and compare item counts. The caller has
        already made sure the continuous log extends past the last
        checkpoint.

        restore_everything=False leaves out the restore to "everything".
        8.1.0-2426 rejects it ("could not parse target time: parsing time
        "everything""), so a run on a build that old would otherwise fail
        every test at this step whatever the checkpoint restores showed."""
        restore_name = f"{restore_prefix}_{int(time.time())}"
        for label, timestamp, count in self._checkpoints:
            self.log.info(f"PITR to checkpoint '{label}' ({timestamp}), "
                          f"expecting {count} items")
            self._restore_and_verify_count(restore_name, timestamp, count)
            self.log.info(f"Checkpoint '{label}' restore verified: "
                          f"{count} items")
            self._delete_restore_bucket(restore_name)

        if not self.input.param("restore_everything", True):
            self.log.info('Not restoring to "everything": '
                          "restore_everything=False")
            return
        self.log.info("PITR to everything (latest)")
        self._restore_and_verify_count(restore_name, None, count_latest)
        self.log.info(f"Everything restore verified: {count_latest} items")

    def _restore_and_verify_count(self, restore_name, timestamp, count):
        """PITR restore to `timestamp` (None: everything) into a new bucket
        and compare its item count with `count`."""
        self._create_restore_bucket(restore_name)
        self._pitr_restore_to_new_bucket(restore_name, timestamp)
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        self._verify_doc_count(count, bucket_name=restore_name)

    def _kill_cbcontbk(self, node):
        """SIGKILL the continuous backup process on `node`; ns_server
        restarts it on its own.

        Returns 1 if a process was killed and 0 if none was running (e.g.
        still restarting after the previous kill)."""
        shell = RemoteMachineShellConnection(node)
        try:
            # kill writes to stderr when pgrep found no process to give it
            _, error = shell.kill_process("cbcontbk", "cbcontbk")
        finally:
            shell.disconnect()
        if error:
            self.log.info(f"No cbcontbk process running on {node.ip}")
            return 0
        self.log.info(f"Killed cbcontbk on {node.ip}")
        return 1

    def _node_change_under_load(self, step, recovery_type="delta",
                                node=None, create_percent=None):
        """Run one topology change with the doc load running, and wait for
        both the rebalance and the load.

        step: out      - rebalance one non-master KV node out
              in       - rebalance a spare server in
              swap     - rebalance a spare in and a KV node out together
              failover - graceful failover of a KV node, then bring the same
                         node back with `recovery_type` recovery
        node: the node to remove or fail over (default: any non-master KV
              node)"""
        add_nodes, remove_nodes = [], []
        if step == "out":
            remove_nodes = [node or self._get_removable_kv_node()]
        elif step == "in":
            add_nodes = [self._get_spare_node()]
        elif step == "swap":
            add_nodes = [self._get_spare_node()]
            remove_nodes = [node or self._get_removable_kv_node()]
        elif step == "failover":
            node = node or self._get_removable_kv_node()
        else:
            self.fail(f"Unknown node change '{step}' (expected out, in, "
                      f"swap or failover)")

        load_task = self._start_async_load(create_percent)
        if step == "failover":
            self.log.info(f"Graceful failover of node {node.ip} with doc "
                          f"load running")
            if not self.task.failover(self.cluster, failover_nodes=[node],
                                      graceful=True):
                self.fail(f"Graceful failover of {node.ip} did not succeed")
            self.log.info(f"{recovery_type} recovery of node {node.ip}")
            status, content = ClusterRestAPI(
                self.cluster.master).set_failover_recovery_type(
                otp_node="ns_1@" + node.ip, recovery_type=recovery_type)
            if not status:
                self.fail(f"Could not set recovery type '{recovery_type}' "
                          f"on {node.ip}: {content}")
        else:
            self.log.info(
                f"Rebalance ({step}): adding "
                f"{[n.ip for n in add_nodes]}, removing "
                f"{[n.ip for n in remove_nodes]} with doc load running")
        rebalance = self.task.async_rebalance(
            self.cluster, add_nodes, remove_nodes)
        self._wait_for_rebalance(rebalance)
        # So the next _get_spare_node() / _get_removable_kv_node() call sees
        # the result of this rebalance
        self.cluster_util.update_cluster_nodes_service_list(self.cluster)
        self._wait_for_async_load(load_task)

    INFO_LOG = "/opt/couchbase/var/lib/couchbase/logs/info.log"
    # What a continuous backup event that could not be handled leaves in
    # each log (MB-72614)
    CONTBK_EVENT_ERRORS = (
        (ContinuousBackupBase.CONT_BACKUP_LOG, "could not handle backup event"),
        (INFO_LOG, "failed to process an event"),
    )

    def _contbk_event_error_lines(self):
        """The unhandled continuous backup event lines on every KV node, as
        {(node ip, log path): [lines, oldest first]}."""
        found = dict()
        for node in self.cluster.kv_nodes:
            shell = RemoteMachineShellConnection(node)
            try:
                probe, _ = shell.execute_command(
                    f"test -f {self.CONT_BACKUP_LOG} && echo PRESENT "
                    f"|| echo ABSENT")
                if not any("PRESENT" in line for line in probe):
                    self.fail(f"{self.CONT_BACKUP_LOG} not found on "
                              f"{node.ip}; cannot check for continuous "
                              f"backup event errors")
                for path, pattern in self.CONTBK_EVENT_ERRORS:
                    found[(node.ip, path)] = grep_remote_log(
                        shell, path, pattern, lines=1000).splitlines()
            finally:
                shell.disconnect()
        return found

    def _set_continuous_backup_enabled(self, enabled):
        """Switch continuous backup on or off on the test bucket and confirm
        the setting over REST."""
        self.log.info(f"Setting continuousBackupEnabled={enabled} on bucket "
                      f"{self.bucket.name}")
        self.bucket_util.update_bucket_property(
            self.cluster.master, self.bucket,
            continuous_backup_enabled=enabled)
        self.sleep(30, "Waiting for the continuous backup setting to apply")
        params = self.bucket_util.get_continuous_backup_params(
            self.cluster, self.bucket.name)
        actual = str(params.get(Bucket.continuousBackupEnabled)).lower()
        if actual != str(enabled).lower():
            self.fail(f"continuousBackupEnabled is {actual} on bucket "
                      f"{self.bucket.name}, expected {enabled}")

    # ==================================================================
    # Failover + recovery with the doc load running
    # ==================================================================

    def test_pitr_across_graceful_failover_and_recovery_under_load(self):
        """
        Validates PITR correctness when a KV node is gracefully failed over
        and then recovered (not rebalanced out), with documents being written
        throughout.

        The failed-over node's vBuckets move to the other nodes and return to
        the same node on recovery. With recovery_type=delta the node keeps
        its data files. Seen in the system test as MB-71776 and MB-72723
        (restore failed with "Corruption: Invalid checksum" / "no SSTable
        file covering seqno").

        Params:
          recovery_type    delta (default) or full
          failover_cycles  how many failover + recovery rounds (default 2)

        Flow:
          1. Settle once; checkpoint.
          2. For each cycle: start the doc load, graceful failover of one
             non-master KV node, set the recovery type, rebalance, wait for
             the load, checkpoint.
          3. PITR restore to every checkpoint and to everything; verify the
             item count of each.
        """
        recovery_type = self.input.param("recovery_type", "delta")
        cycles = self.input.param("failover_cycles", 2)

        self._settle_baseline()
        self._checkpoint("before failover")

        failover_node = self._get_removable_kv_node()
        for cycle in range(1, cycles + 1):
            self.log.info(f"Cycle {cycle} of {cycles}")
            self._node_change_under_load(
                "failover", recovery_type=recovery_type, node=failover_node)
            self._checkpoint(f"after {recovery_type} recovery, cycle {cycle}")

        self._restore_and_verify_checkpoints("restore_gfo_recovery")
        self.log.info("Test completed successfully")

    # ==================================================================
    # Graceful failover before the first continuous backup upload
    # ==================================================================

    def test_pitr_across_graceful_failover_before_first_upload(self):
        """
        Validates PITR to a point after a graceful failover that happens
        soon after continuous backup is enabled, before the failed-over
        node has uploaded anything.

        setUp enables continuous backup, waits one backup interval and takes
        the traditional backup. This test does not wait any further: it
        starts the doc load and fails a node over straight away, inside the
        second backup interval.

        Seen in the volume test as MB-74830, open at the time of writing:
        the restore fails with "the traditional backup and the continuous
        backup do not overlap". The other tests in this class wait for the
        first upload (_settle_baseline) and so never reach this case. No
        traditional backup is taken after the failover, because a newer
        traditional backup is what hides the missing data.

        Params:
          recovery_type  full (default) or delta

        Flow:
          1. Start the doc load and gracefully fail over one non-master KV
             node; recover it; rebalance; wait for the load.
          2. Checkpoint: a timestamp after the failover, and the item count.
          3. Load again and wait for the continuous backup to cover it, so
             the checkpoint lies inside the backed-up range.
          4. PITR restore to the checkpoint from the setUp traditional
             backup; verify the item count.
        """
        recovery_type = self.input.param("recovery_type", "full")

        self._node_change_under_load("failover", recovery_type=recovery_type)
        self._checkpoint(f"after failover and {recovery_type} recovery")

        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)

        label, timestamp, count = self._checkpoints[0]
        restore_name = f"restore_early_gfo_{int(time.time())}"
        self.log.info(f"PITR to checkpoint '{label}' ({timestamp}), "
                      f"expecting {count} items")
        self._restore_and_verify_count(restore_name, timestamp, count)
        self.log.info("Test completed successfully")

    # ==================================================================
    # Several rebalances in a row with the doc load running
    # ==================================================================

    def test_pitr_across_chained_rebalances_under_load(self):
        """
        Validates PITR correctness across several rebalances run one after
        another, each with documents being written while vBuckets move.

        Seen in the system test as MB-71976 (restore failed with "found a
        gap" / "no SSTable file covering seqno" after vBuckets had moved
        between nodes more than once).

        Params:
          rebalance_sequence  ':' separated list of out, in, swap
                              (default "out:in:swap")

        Needs two servers in the pool beyond nodes_init for the default
        sequence (the node removed by "out" counts as one of them).

        Flow:
          1. Settle once; checkpoint.
          2. For each step: start the doc load, run the rebalance, wait for
             the load, checkpoint.
          3. PITR restore to every checkpoint and to everything; verify the
             item count of each.
        """
        sequence = [step for step in str(self.input.param(
            "rebalance_sequence", "out:in:swap")).split(":") if step]

        self._settle_baseline()
        self._checkpoint("before rebalances")

        for index, step in enumerate(sequence, start=1):
            if step not in ("out", "in", "swap"):
                self.fail(f"Unknown rebalance step '{step}' in "
                          f"rebalance_sequence (expected out, in or swap)")
            self.log.info(f"Step {index} of {len(sequence)}: {step}")
            self._node_change_under_load(step)
            self._checkpoint(f"after rebalance {index} ({step})")

        self._restore_and_verify_checkpoints("restore_chained_rbl")
        self.log.info("Test completed successfully")

    # ==================================================================
    # Continuous backup disabled and enabled again after vBuckets moved
    # ==================================================================

    def test_pitr_across_continuous_backup_disable_and_enable(self):
        """
        Validates that continuous backup can be disabled on a bucket whose
        vBuckets have moved between nodes without logging an unhandled
        event, and that it backs up correctly once enabled again.

        Seen in the system test as MB-72614 (disabling continuous backup
        logged "Continuous backup on bucket 'default' failed to process an
        event 'contbk_settings_stop'"; the continuous backup log showed
        "could not handle backup event").

        Params:
          vbucket_moves  ':' separated list of out, in, swap, failover run
                         before continuous backup is disabled
                         (default "out:in")

        Flow:
          1. Settle once; checkpoint.
          2. Move vBuckets: run each step of vbucket_moves with the doc
             load running.
          3. Count the unhandled-event lines in cont_backup.log and
             info.log on every KV node; disable continuous backup; wait one
             backup interval; count again. Any new line fails the test.
          4. Enable continuous backup; load; wait for the continuous backup
             to cover the load. This wait fails the test if uploads did not
             resume.
          5. PITR restore to the checkpoint and to everything; verify the
             item count of each.
        """
        moves = [step for step in str(self.input.param(
            "vbucket_moves", "out:in")).split(":") if step]

        self._settle_baseline()
        self._checkpoint("before disable")

        for step in moves:
            self._node_change_under_load(step)
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)

        errors_before = self._contbk_event_error_lines()
        self._set_continuous_backup_enabled(False)
        self.sleep(self.continuous_backup_interval * 60,
                   "Waiting one backup interval with continuous backup "
                   "disabled")
        errors_after = self._contbk_event_error_lines()

        new_errors = []
        for (node_ip, path), lines in sorted(errors_after.items()):
            seen = errors_before.get((node_ip, path), [])
            added = [line.strip() for line in lines if line not in seen]
            if added:
                new_errors.append(
                    f"{node_ip} {path}: {len(added)} new line(s), last: "
                    f"{added[-3:]}")
        if new_errors:
            self.fail("Disabling continuous backup logged unhandled "
                      "continuous backup events: " + " ;; ".join(new_errors))
        self.log.info("No unhandled continuous backup event was logged when "
                      "continuous backup was disabled")

        self._set_continuous_backup_enabled(True)
        mutation_time = time.time()
        self._load_data_and_get_count()
        self._wait_for_continuous_backup_catchup(mutation_time)

        self._restore_and_verify_checkpoints("restore_disable_enable")
        self.log.info("Test completed successfully")

    # ==================================================================
    # memcached + cbcontbk kills with the doc load running
    # ==================================================================

    def test_pitr_after_repeated_cbcontbk_kills_under_load(self):
        """
        Validates that continuous backup recovers, and PITR stays correct,
        after memcached is killed once and the continuous backup process is
        then killed repeatedly on every KV node while documents are being
        written.

        The kills are spaced half a backup interval apart so they land at
        different points of the upload cycle, including mid-upload. Seen in
        the system test as MB-72019 (cont_backup exited with status 2 after
        memcached and cbcontbk kills) and MB-72529 (restore failed with
        "BlockHeader points to footer block past EOF" after an upload was
        interrupted).

        Params:
          cbcontbk_kill_rounds  rounds of kills across all KV nodes
                                (default 4)

        Flow:
          1. Settle once; checkpoint.
          2. Kill memcached on one non-master KV node; wait for warmup.
          3. Start the doc load; kill cbcontbk on every KV node, once per
             round; wait for the load; checkpoint.
          4. PITR restore to every checkpoint and to everything; verify the
             item count of each. The catch-up wait inside that step fails
             the test if continuous backup stopped uploading.
        """
        kill_rounds = self.input.param("cbcontbk_kill_rounds", 4)
        gap_between_rounds = max(30, self.continuous_backup_interval * 60 // 2)

        self._settle_baseline()
        self._checkpoint("before kills")

        kill_node = self._get_removable_kv_node()
        self.log.info(f"Killing memcached on node: {kill_node.ip}")
        shell = RemoteMachineShellConnection(kill_node)
        try:
            shell.kill_memcached()
        finally:
            shell.disconnect()
        self.sleep(60, "Waiting for memcached restart and warmup")
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)

        kv_nodes = list(self.cluster.kv_nodes)
        kills_per_node = dict((node.ip, 0) for node in kv_nodes)
        load_task = self._start_async_load()
        for kill_round in range(1, kill_rounds + 1):
            for node in kv_nodes:
                kills_per_node[node.ip] += self._kill_cbcontbk(node)
            self.sleep(gap_between_rounds,
                       f"Round {kill_round}/{kill_rounds} of cbcontbk kills "
                       f"done; waiting before the next round")
        self._wait_for_async_load(load_task)

        # A node on which nothing was ever killed means the process was not
        # found there, and the test would pass without having tested anything
        never_killed = [ip for ip, kills in kills_per_node.items()
                        if kills == 0]
        if never_killed:
            self.fail(f"No cbcontbk process was found to kill on KV nodes "
                      f"{never_killed} in {kill_rounds} rounds")
        self.log.info(f"cbcontbk kills per node: {kills_per_node}")

        self._checkpoint("after kills")

        self._restore_and_verify_checkpoints("restore_contbk_kills")
        self.log.info("Test completed successfully")


class ContinuousBackupRetentionDisruptionTest(ContinuousBackupDisruptionTest):
    """
    PITR correctness while retention deletes old continuous backup data and
    the cluster topology keeps changing.

    Needs continuousBackupRetentionPeriod set on the bucket
    (continuous_backup_retention_period=1 in the conf). cont_backup runs
    retention once an hour, so the test takes up to about three hours.
    """

    # After retention has run across node changes, cbcontbk can print "no
    # metadata file in node directory or failed to read it" warnings next
    # to a complete answer
    ignore_cbcontbk_warnings = True

    def _retention_removal_lines(self):
        """The cont_backup.log lines in which retention reports deleting
        files, from every server in the pool (a server that was rebalanced
        out still has its log), as a set of "<ip>: <line>".

        The second way of telling that retention deleted something, for
        builds that do not report contbk_retention_files_deleted. Two
        wordings are looked for: "removing files" (seen on 8.1.0-2387) and a
        finished retention pass with filesDeleted above zero (seen on
        8.1.0-2330)."""
        found = set()
        for server in self.cluster.servers:
            shell = RemoteMachineShellConnection(server)
            try:
                for pattern in ("removing files", "filesDeleted="):
                    matches = grep_remote_log(
                        shell, self.CONT_BACKUP_LOG, pattern, lines=1000)
                    for line in matches.splitlines():
                        if "retention" not in line:
                            continue
                        if pattern == "filesDeleted=" and \
                                not re.search(r"filesDeleted=[1-9]", line):
                            continue
                        found.add(f"{server.ip}: {line.strip()}")
            finally:
                shell.disconnect()
        return found

    def _persistent_cbcontbk_info_error(self, attempts=4, gap_secs=30):
        """Run `cbcontbk info` up to `attempts` times. Returns None as soon
        as one call answers with the bucket list. If every call fails,
        returns what the last one printed."""
        last = None
        for attempt in range(1, attempts + 1):
            buckets, output, error = self.cont_bk_mgr.info(
                self.continuous_backup_location,
                ignore_warnings=True, return_output=True)
            if buckets is not None:
                return None
            text = " ".join(str(line).strip() for line in (output or []))
            stderr = [str(line).strip() for line in (error or [])]
            last = (f"{text or 'no output'} (with {len(stderr)} stderr "
                    f"line(s), first: {stderr[:1]})")
            self.log.error(f"cbcontbk info attempt {attempt}/{attempts} "
                           f"failed: {last}")
            if attempt < attempts:
                self.sleep(gap_secs, "Waiting before running cbcontbk info "
                                     "again")
        return last

    def test_pitr_after_retention_across_node_changes(self):
        """
        Validates that PITR to a recent point still works after retention
        has deleted old continuous backup data, on a cluster where nodes
        were rebalanced out, rebalanced back in and failed over while the
        data now being deleted was written.

        A server that is rebalanced out and back in returns with a new node
        id, so retention has to clean up what the old id left behind. Seen
        in the system test as MB-72488 (restore failed with "could not get
        node metadatas: file does not exist") and MB-72613 (restore failed
        with "stat ... sstable.0.data: no such file or directory" for a file
        retention had removed although it was backed up the same day).

        ContinuousBackupRetentionTest covers retention on a cluster whose
        topology does not change.

        Params:
          node_change_sequence     ':' separated list of out, in, swap,
                                   failover (default "out:in:failover")
          node_change_gap_mins     wait between node changes (default 5)
          load_create_percent      documents added per load, as a percentage
                                   of the existing ones (default 10)
          retention_wait_mins      how long to wait, after the node changes,
                                   for retention to delete something
                                   (default: one hourly retention run plus
                                   20 minutes)

        Flow:
          1. Settle once.
          2. For the bucket's retention period plus ten minutes: run the
             next node change with the doc load running, then wait.
          3. Wait until retention has deleted files: either the
             contbk_retention_files_deleted metric is above zero, or
             cont_backup.log has new lines in which retention reports
             deleting files.
             If neither happens, the test fails: nothing below would have
             been tested.
          4. Take a traditional backup, so the restore has a base newer
             than what retention removed; load; checkpoint.
          5. Load again and wait for the continuous backup to cover it.
             If cbcontbk info keeps failing at this point, the test fails
             with that error and with what a restore to the checkpoint
             returns, instead of waiting for a catch-up that cannot come.
          6. PITR restore to the checkpoint and to everything, all within
             one retention period of step 4; verify the item counts.
        """
        params = self.bucket_util.get_continuous_backup_params(
            self.cluster, self.bucket.name)
        retention_hours = int(
            params.get(Bucket.continuousBackupRetentionPeriod) or 0)
        if retention_hours <= 0:
            self.fail(f"This test needs continuousBackupRetentionPeriod set "
                      f"on bucket {self.bucket.name} "
                      f"(continuous_backup_retention_period=1); it is "
                      f"{params.get(Bucket.continuousBackupRetentionPeriod)}")
        retention_secs = retention_hours * 60 * 60
        sequence = [step for step in str(self.input.param(
            "node_change_sequence", "out:in:failover")).split(":") if step]
        gap_secs = self.input.param("node_change_gap_mins", 5) * 60
        create_percent = self.input.param("load_create_percent", 10)
        wait_secs = self.input.param(
            "retention_wait_mins",
            self.RETENTION_RUN_PERIOD_SECS // 60 + 20) * 60
        self.log.info(f"Retention period {retention_secs}s, retention runs "
                      f"every {self.RETENTION_RUN_PERIOD_SECS}s, node "
                      f"changes {sequence}")

        self._settle_baseline()
        removals_before = self._retention_removal_lines()

        churn_end = time.time() + retention_secs + 10 * 60
        step_number = 0
        while time.time() < churn_end:
            step = sequence[step_number % len(sequence)]
            step_number += 1
            self.log.info(f"Node change {step_number}: {step} "
                          f"({int(churn_end - time.time())}s left before "
                          f"the data written so far is past the retention "
                          f"period)")
            self._node_change_under_load(
                step, create_percent=create_percent)
            self.sleep(gap_secs, "Waiting before the next node change")

        deadline = time.time() + wait_secs
        while True:
            files_deleted, _ = self._sum_metric_value(
                self._get_contbk_metrics(), "contbk_retention_files_deleted",
                labels={"bucket": self.bucket.name})
            removals_logged = len(
                self._retention_removal_lines() - removals_before)
            if files_deleted > 0 or removals_logged > 0 \
                    or time.time() >= deadline:
                break
            self.sleep(60, "Waiting for retention to delete old continuous "
                           "backup files")
        if files_deleted <= 0 and removals_logged <= 0:
            self.fail(f"After {step_number} node changes and more than one "
                      f"retention period ({retention_secs}s), "
                      f"contbk_retention_files_deleted is {files_deleted} "
                      f"and cont_backup.log has {removals_logged} new "
                      f"line(s) in which retention reports deleting files: "
                      f"retention has not deleted anything, so PITR after "
                      f"retention cannot be checked")
        self.log.info(f"Retention has deleted files after {step_number} node "
                      f"changes: contbk_retention_files_deleted="
                      f"{int(files_deleted)}, new deletion lines in "
                      f"cont_backup.log={removals_logged}")

        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=self.obj_staging_dir_cbbackup)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")
        backup_time = time.time()

        self._wait_for_async_load(self._start_async_load(create_percent))
        self._checkpoint("after retention")

        mutation_time = time.time()
        self._wait_for_async_load(self._start_async_load(create_percent))

        # The catch-up wait below polls `cbcontbk info` and treats a failed
        # call as "not caught up yet". If retention has left the backup
        # location in a state cbcontbk can no longer read, that wait would
        # only time out. Report the real error instead, together with what
        # the restore says about the same state.
        info_error = self._persistent_cbcontbk_info_error()
        if info_error:
            label, timestamp, count = self._checkpoints[-1]
            restore_name = f"restore_after_retention_{int(time.time())}"
            self._create_restore_bucket(restore_name)
            output, error = self._restore_entire_bucket(
                timestamp, restore_name, assert_success=False)
            restore_errors = [str(line) for line in (output or [])
                              if "error" in str(line).lower()]
            self.fail(
                f"After retention ran across {step_number} node changes, "
                f"cbcontbk info on the continuous backup location keeps "
                f"failing: {info_error} ;; cbcontbk restore to checkpoint "
                f"'{label}' ({timestamp}, {count} items) returned: "
                f"{restore_errors or 'no error line'}, stderr: {error}")

        self._wait_for_continuous_backup_catchup(mutation_time)
        count_latest = self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)

        # Once the traditional backup above is older than the retention
        # period, retention may remove data the restore needs and the
        # product is right to refuse. Stop here rather than report that as
        # a product failure.
        restore_allowance_secs = 300
        elapsed = time.time() - backup_time
        if elapsed + restore_allowance_secs > retention_secs:
            self.fail(f"{int(elapsed)}s have passed since the traditional "
                      f"backup, which leaves less than "
                      f"{restore_allowance_secs}s of the {retention_secs}s "
                      f"retention period for the restores")

        self._restore_recorded_checkpoints(
            "restore_after_retention", count_latest)
        self.log.info("Test completed successfully")


class ContinuousBackupCliTest(ContinuousBackupBase):
    """Continuous backup configuration through couchbase-cli."""

    def test_bucket_create_with_continuous_backup_via_cli(self):
        """
        Validates that couchbase-cli bucket-create accepts the continuous
        backup options.

        Seen in the system test as MB-72105 (bucket-create failed with
        "continuousBackupWorkers (0) must be between 1 and 64 inclusive").
        The other continuous backup tests create and edit buckets over REST.

        The retention period is passed as well. On 8.5.0-1473 the same
        command without it is rejected with "continuousBackupRetentionPeriod
        (0) must be in the range 1 to 1440 inclusive"; run with
        cli_retention_period=0 to leave the option out.

        Params:
          cli_retention_period  value for --continuous-backup-retention-period
                                (default 1440; 0 leaves the option out)

        Flow:
          1. couchbase-cli bucket-create with continuous backup enabled, an
             interval, a location and a retention period.
          2. Verify the command reported success.
          3. Verify the bucket's continuous backup settings over REST.
        """
        retention_period = self.input.param("cli_retention_period", 1440)
        if not str(self.continuous_backup_location).startswith("/"):
            self.fail(
                "This test passes only the continuous backup location to "
                "couchbase-cli; an object store location also needs a "
                "credential id. Run it with cont_bkp_test=NFS")

        bucket_name = "cli_contbk_bucket"
        bucket_dict = {
            Bucket.name: bucket_name,
            Bucket.bucketType: "couchbase",
            Bucket.ramQuotaMB: self.input.param("bucket_size", 100),
            Bucket.replicaNumber: 1,
            Bucket.storageBackend: "magma",
            Bucket.evictionPolicy: "fullEviction",
            Bucket.historyRetentionSeconds: 86400,
            Bucket.historyRetentionCollectionDefault: 1,
            Bucket.continuousBackupEnabled: 1,
            Bucket.continuousBackupInterval: self.continuous_backup_interval,
            Bucket.continuousBackupLocation: self.continuous_backup_location,
        }
        if retention_period:
            bucket_dict[Bucket.continuousBackupRetentionPeriod] = \
                retention_period

        cb_cli = CbCli(self.shell,
                       username=self.cluster.master.rest_username,
                       password=self.cluster.master.rest_password)
        created = False
        try:
            output = cb_cli.create_bucket(bucket_dict, wait=True)
            self.log.info(f"couchbase-cli bucket-create output: {output}")
            created = any("SUCCESS" in str(line) for line in (output or []))
            if not created:
                self.fail(f"couchbase-cli bucket-create with continuous "
                          f"backup enabled did not succeed: {output}")

            params = self.bucket_util.get_continuous_backup_params(
                self.cluster, bucket_name)
            self.log.info(f"Continuous backup params of '{bucket_name}': "
                          f"{params}")
            enabled = params.get(Bucket.continuousBackupEnabled)
            if str(enabled).lower() != "true":
                self.fail(f"Bucket '{bucket_name}' was created but "
                          f"continuousBackupEnabled is {enabled}")
            interval = params.get(Bucket.continuousBackupInterval)
            if int(interval) != int(self.continuous_backup_interval):
                self.fail(f"Bucket '{bucket_name}' has "
                          f"continuousBackupInterval={interval}, expected "
                          f"{self.continuous_backup_interval}")
            location = params.get(Bucket.continuousBackupLocation)
            if location != self.continuous_backup_location:
                self.fail(f"Bucket '{bucket_name}' has "
                          f"continuousBackupLocation={location}, expected "
                          f"{self.continuous_backup_location}")
            if retention_period:
                stored = params.get(Bucket.continuousBackupRetentionPeriod)
                if int(stored) != int(retention_period):
                    self.fail(f"Bucket '{bucket_name}' has "
                              f"continuousBackupRetentionPeriod={stored}, "
                              f"expected {retention_period}")
        finally:
            if created:
                try:
                    cb_cli.delete_bucket(bucket_name)
                except Exception as e:
                    self.log.error(f"Could not delete bucket "
                                   f"'{bucket_name}': {e}")
        self.log.info("Test completed successfully")
