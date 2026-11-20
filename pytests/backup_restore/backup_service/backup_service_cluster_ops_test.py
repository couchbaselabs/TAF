"""
Backup Service functional tests where the cluster changes while the
service is running tasks: data nodes and backup nodes rebalanced in and
out, failover and recovery, the leader backup node going away, and
processes being killed.

Every test follows the same outline:
  1. Create a repository and take a full backup.
  2. Start a doc load and keep triggering one-off backups while the
     disruption runs.
  3. After the disruption, every task that was triggered must have ended
     (no task left listed as running), the service must accept and
     finish a new backup, and a restore of the repository into an empty
     bucket must give the source bucket's item count.

What a task that was interrupted ends with (done or failed) is logged,
not asserted: the tests check that the service and the repository are
left in a usable, consistent state.
"""

import threading
import time
import uuid

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase
from cb_server_rest_util.backup.backup_api import BackupRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from shell_util.remote_connection import RemoteMachineShellConnection


class BackupServiceClusterOpsTest(BackupServiceBase):
    REPO_ID = "repo_cluster_ops"

    def setUp(self):
        super(BackupServiceClusterOpsTest, self).setUp()
        self.create_percent = self.input.param("load_create_percent", 50)
        self.settle_timeout = self.input.param("task_settle_timeout", 300)
        # How long one backup taken during a disruption is waited for
        # before the next one is tried
        self.disruption_task_timeout = self.input.param(
            "disruption_task_timeout", 300)

    # ------------------------------------------------------------------
    # Node selection
    # ------------------------------------------------------------------

    def _get_spare_node(self):
        spare_nodes = self.cluster_util.get_spare_nodes(self.cluster)
        if not spare_nodes:
            self.fail("No spare server for a rebalance-in. The server pool "
                      "needs more nodes than nodes_init")
        return spare_nodes[0]

    def _get_removable_kv_node(self):
        backup_ips = {node.ip for node in self.cluster.backup_nodes}
        for node in self.cluster.kv_nodes:
            if node.ip != self.cluster.master.ip \
                    and node.ip not in backup_ips:
                return node
        self.fail("No data node besides the master that could be removed")

    def _rebalance(self, add_nodes=(), remove_nodes=(), services=None):
        self.log.info(f"Rebalance: adding {[n.ip for n in add_nodes]} "
                      f"{services or ''}, removing "
                      f"{[n.ip for n in remove_nodes]}")
        # The framework's vBucket shuffling check for a swap rebalance looks
        # up every remaining node in the vBucket map, and the backup node
        # holds no vBuckets
        if not self.task.rebalance(self.cluster, list(add_nodes),
                                   list(remove_nodes), services=services,
                                   check_vbucket_shuffling=False):
            self.fail("Rebalance did not succeed")
        self.cluster_util.update_cluster_nodes_service_list(self.cluster)

    # ------------------------------------------------------------------
    # Backups while a disruption runs
    # ------------------------------------------------------------------

    def _wait_for_running_task(self, timeout=180):
        """Block until the service lists a task as running on the
        repository, so a disruption lands on a task and not between two.
        Returns False if none showed up in time."""
        end_time = time.time() + timeout
        while time.time() < end_time:
            try:
                if self._running_tasks(self.REPO_ID):
                    return True
            except BaseException as e:
                self.log.debug(f"Reading the running tasks failed: {e}")
            time.sleep(1)
        return False

    def _backups_during(self, disruption, max_backups=100):
        """Run `disruption` in a thread and trigger one-off backups one
        after another until it returns. Returns one entry per backup that
        was triggered: (task name, task history entry or None).

        A trigger the service refuses is logged and tried again: while a
        backup node is restarting or leaving there may be nothing to
        accept it."""
        errors = []

        def run_disruption():
            try:
                disruption()
            except BaseException as e:
                errors.append(e)

        thread = threading.Thread(target=run_disruption,
                                  name="backup_service_disruption")
        triggered = []
        thread.start()
        try:
            while thread.is_alive() and len(triggered) < max_backups:
                try:
                    task_name, response = self._trigger_backup(self.REPO_ID)
                except Exception as e:
                    task_name, response = None, e
                if task_name is None:
                    self.log.info(f"One-off backup not accepted during the "
                                  f"disruption: {response}")
                    time.sleep(10)
                    continue
                run = self._wait_for_task(
                    self.REPO_ID, task_name,
                    timeout=self.disruption_task_timeout,
                    fail_on_timeout=False)
                triggered.append((task_name, run))
        finally:
            thread.join()
        if errors:
            raise errors[0]
        self.log.info(
            "Backups triggered during the disruption: "
            + str([(name, run.get("status") if run else "no history entry")
                   for name, run in triggered]))
        if not triggered:
            self.fail("The service accepted no one-off backup while the "
                      "disruption ran, so nothing was exercised")
        return triggered

    def _settle_tasks(self, triggered):
        """After a disruption: the service answers again, nothing is left
        listed as running, and every triggered task has a task history
        entry.

        A task whose node went away stays "running" until the leader's
        orphan detection moves it to the task history. That is given
        task_settle_timeout seconds to happen on its own; after that it is
        triggered once through the leader, and the task must then be
        gone."""
        self._refresh_backup_node()
        self._wait_for_backup_service()

        def wait_until_nothing_runs(timeout):
            end_time = time.time() + timeout
            running = None
            while time.time() < end_time:
                try:
                    running = self._running_tasks(self.REPO_ID)
                    if not running:
                        return None
                except BaseException as e:
                    running = {"error": str(e)}
                self.sleep(10, f"Tasks still listed as running: "
                               f"{list(running)}")
            return running

        running = wait_until_nothing_runs(self.settle_timeout)
        if running:
            leader = self._get_leader()
            self.log.info(f"Tasks {list(running)} still listed as running "
                          f"after {self.settle_timeout}s; running orphan "
                          f"detection on leader {leader.ip}")
            status, content = BackupRestApi(leader).run_orphan_detection()
            if not status:
                self.fail(f"Orphan detection on leader {leader.ip} failed: "
                          f"{content}")
            running = wait_until_nothing_runs(120)
            if running:
                self.fail(f"Repository '{self.REPO_ID}' still lists tasks "
                          f"as running after the disruption and after "
                          f"orphan detection: {running}")

        for task_name, run in triggered:
            if run is None and self._task_run(self.REPO_ID, task_name) \
                    is None:
                self.fail(f"Task '{task_name}' was accepted during the "
                          f"disruption but has no task history entry and "
                          f"is not listed as running")

    def _log_archive_holders(self):
        """Evidence for a backup that failed after the disruption: the lock
        files in the repository's archive, and every cbbackupmgr process on
        every server of the test, in or out of the cluster."""
        try:
            archive = self._get_repository(self.REPO_ID).get("archive")
            output, _ = self._run_on_backup_node(
                f"find {archive} -maxdepth 3 -name '*lock*' "
                f"-exec ls -la {{}} \\; -exec cat {{}} \\; 2>&1 | head -40")
            self.log.info(f"Lock files under {archive}: {output}")
            for server in self.cluster.servers:
                output, _ = self._run_on_backup_node(
                    "hostname; pgrep -a cbbackupmgr || echo no cbbackupmgr",
                    node=server)
                self.log.info(f"{server.ip}: {output}")
        except Exception as e:
            self.log.warning(f"Could not collect the archive holders: {e}")

    def _run_disruption_test(self, disruption):
        """The outline every test in this class follows."""
        self._create_repository(self.REPO_ID)
        self._take_backup(self.REPO_ID, full=True)

        load_task = self._start_async_load(self.create_percent)
        triggered = self._backups_during(disruption)
        self._wait_for_async_load(load_task)
        self._settle_tasks(triggered)

        count = self._source_item_count()
        try:
            self._take_backup(self.REPO_ID)
        except AssertionError:
            self._log_archive_holders()
            raise
        backups = self._assert_backups_match_cbbackupmgr(
            self.REPO_ID, all_complete=False)
        if not backups or not backups[-1].get("complete"):
            self.fail(f"The backup taken after the disruption is not "
                      f"reported as complete: {backups[-1:]}")
        self._restore_and_verify(self.REPO_ID, count)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Data node changes
    # ------------------------------------------------------------------

    def _data_node_change(self, step):
        if step == "in":
            self._rebalance(add_nodes=[self._get_spare_node()],
                            services=["kv"])
        elif step == "out":
            self._rebalance(remove_nodes=[self._get_removable_kv_node()])
        elif step == "swap":
            self._rebalance(add_nodes=[self._get_spare_node()],
                            remove_nodes=[self._get_removable_kv_node()],
                            services=["kv"])
        else:
            self.fail(f"Unknown node change '{step}' (expected in, out or "
                      f"swap)")

    def test_backups_during_data_node_rebalance(self):
        """
        Data nodes are rebalanced in, out and swapped while a doc load runs
        and one-off backups keep being taken.

        params:
            node_changes: colon separated list of in, out, swap
        """
        steps = str(self.input.param("node_changes", "in:out:swap")) \
            .split(":")

        def disruption():
            for step in steps:
                self._wait_for_running_task()
                self._data_node_change(step)

        self._run_disruption_test(disruption)

    def test_restore_during_data_node_rebalance(self):
        """
        A data node is rebalanced in while the service restores into an
        empty bucket.

        The restore must end. If it ends done, the item count must match.
        If it ends failed, a second restore after the rebalance must
        succeed and match.

        params:
            node_changes: one of in, out, swap
        """
        step = self.input.param("node_changes", "in")
        self._create_repository(self.REPO_ID)
        count = self._source_item_count()
        self._take_backup(self.REPO_ID, full=True)

        restore_bucket = f"restore_{uuid.uuid4().hex[:8]}"
        self._create_restore_bucket(
            restore_bucket, ram_quota=self.restore_bucket_size)
        task_name, response = self._trigger_restore(
            self.REPO_ID, map_data=f"{self.bucket.name}={restore_bucket}")
        if task_name is None:
            self.fail(f"The service did not accept the restore: {response}")
        self._data_node_change(step)
        run = self._wait_for_task(self.REPO_ID, task_name)
        self.log.info(f"Restore that overlapped the rebalance ended with "
                      f"'{run.get('status')}', error: {run.get('error')}")
        if run.get("status") == self.TASK_DONE:
            self._verify_doc_count(count, restore_bucket)
        self._delete_restore_bucket(restore_bucket)
        if run.get("status") != self.TASK_DONE:
            self._restore_and_verify(self.REPO_ID, count)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Failover and recovery of a data node
    # ------------------------------------------------------------------

    def test_backups_during_data_node_failover_and_recovery(self):
        """
        A data node is failed over and brought back while a doc load runs
        and one-off backups keep being taken.

        params:
            failover_type: graceful or hard
            recovery_type: delta or full
        """
        failover_type = self.input.param("failover_type", "graceful")
        recovery_type = self.input.param("recovery_type", "delta")
        if failover_type not in ("graceful", "hard"):
            self.fail(f"Unknown failover_type '{failover_type}'")
        node = self._get_removable_kv_node()

        def disruption():
            self._wait_for_running_task()
            self.log.info(f"{failover_type} failover of data node {node.ip}")
            if not self.task.failover(
                    self.cluster, failover_nodes=[node],
                    graceful=failover_type == "graceful"):
                self.fail(f"{failover_type} failover of {node.ip} did not "
                          f"succeed")
            self._wait_for_running_task()
            self.log.info(f"{recovery_type} recovery of data node {node.ip}")
            status, content = ClusterRestAPI(
                self.cluster.master).set_failover_recovery_type(
                otp_node="ns_1@" + node.ip, recovery_type=recovery_type)
            if not status:
                self.fail(f"Could not set recovery type '{recovery_type}' "
                          f"on {node.ip}: {content}")
            self._rebalance()

        self._run_disruption_test(disruption)

    # ------------------------------------------------------------------
    # Backup node changes
    # ------------------------------------------------------------------

    def test_backups_during_non_leader_backup_node_changes(self):
        """
        With two backup nodes: the one that is not the leader is rebalanced
        out while backups run, then a new backup node is rebalanced in
        while backups run.

        Needs two backup nodes, a spare server and cbbackup_test=NFS.
        """
        leader = self._get_leader()
        non_leader = self._get_non_leader_backup_node()
        spare = self._get_spare_node()
        # The API is read from the node that stays
        self.backup_util.reset_cluster_node(leader)

        def disruption():
            self._wait_for_running_task()
            self._rebalance(remove_nodes=[non_leader])
            self._wait_for_running_task()
            self._rebalance(add_nodes=[spare], services=["backup"])

        self._run_disruption_test(disruption)
        self.assertEqual(
            sorted(node.ip for node in self.cluster.backup_nodes),
            sorted([leader.ip, spare.ip]),
            "Unexpected set of backup nodes after the rebalances")
        self.log.info(f"Leader before: {leader.ip}, after: "
                      f"{self._get_leader().ip}")

    def test_backups_when_leader_backup_node_leaves(self):
        """
        With two backup nodes: the leader is taken out of the cluster while
        a backup is running. The remaining backup node must become the
        leader and the repository must stay usable.

        Needs two backup nodes and cbbackup_test=NFS.

        params:
            leader_removal: rebalance_out or hard_failover
        """
        removal = self.input.param("leader_removal", "rebalance_out")
        if removal not in ("rebalance_out", "hard_failover"):
            self.fail(f"Unknown leader_removal '{removal}'")
        leader = self._get_leader()
        survivor = self._get_non_leader_backup_node()
        self.backup_util.reset_cluster_node(survivor)

        def disruption():
            self._wait_for_running_task()
            if removal == "hard_failover":
                self.log.info(f"Hard failover of leader backup node "
                              f"{leader.ip}")
                if leader.ip == self.cluster.master.ip:
                    # The framework talks to the orchestrator, which a
                    # node without the data service often is. The failover
                    # has to be asked of a node that stays
                    self.cluster.master = self._get_removable_kv_node()
                if not self.task.failover(self.cluster,
                                          failover_nodes=[leader],
                                          graceful=False):
                    self.fail(f"Hard failover of {leader.ip} did not "
                              f"succeed")
                self._rebalance()
            else:
                self._rebalance(remove_nodes=[leader])

        self._run_disruption_test(disruption)
        new_leader = self._get_leader()
        self.assertEqual(new_leader.ip, survivor.ip,
                         f"Expected {survivor.ip} to lead the service after "
                         f"{leader.ip} left, the leader is {new_leader.ip}")

    # ------------------------------------------------------------------
    # Process kills
    # ------------------------------------------------------------------

    def _kill(self, target):
        """Interrupt `target` once. Returns False if there was nothing to
        interrupt (only possible for cbbackupmgr)."""
        backup_node = self.backup_util.server
        if target == "memcached":
            node = self._get_removable_kv_node()
            self.log.info(f"Killing memcached on data node {node.ip}")
            shell = RemoteMachineShellConnection(node)
            try:
                shell.kill_memcached()
            finally:
                shell.disconnect()
            return True
        if target == "cbbackupmgr":
            # The service runs each backup as a cbbackupmgr process
            end_time = time.time() + 120
            while time.time() < end_time:
                output, _ = self._run_on_backup_node(
                    "pgrep -x cbbackupmgr | head -1", node=backup_node)
                pid = " ".join(str(line) for line in (output or [])).strip()
                if pid.isdigit():
                    self.log.info(f"Killing cbbackupmgr (pid {pid}) on "
                                  f"{backup_node.ip}")
                    self._on_backup_node(lambda shell: shell.kill_process(
                        "cbbackupmgr", "cbbackupmgr"))
                    return True
                time.sleep(0.5)
            return False
        if target == "backup_service":
            self.log.info(f"Killing the backup service process on "
                          f"{backup_node.ip}")
            # Not shell.kill_process(): it matches by substring, and
            # "backup" would take cbbackupmgr with it
            self._run_on_backup_node("pkill -KILL -x backup",
                                     node=backup_node)
            return True
        if target == "server_restart":
            self.log.info(f"Restarting couchbase-server on backup node "
                          f"{backup_node.ip}")
            self._on_backup_node(lambda shell: shell.restart_couchbase())
            return True
        self.fail(f"Unknown kill_target '{target}' (expected "
                  f"backup_service, cbbackupmgr, memcached or "
                  f"server_restart)")

    def test_backups_during_process_kills(self):
        """
        A process is killed repeatedly while a doc load runs and one-off
        backups keep being taken.

        params:
            kill_target: backup_service  the service process on the backup
                                         node (restarted by the server)
                         cbbackupmgr     the cbbackupmgr process the
                                         service started for a backup
                         memcached       memcached on a data node
                         server_restart  couchbase-server restarted on the
                                         backup node
            kill_count:  how many times (default 2)
            kill_gap_secs: pause after each kill (default 30)
        """
        target = self.input.param("kill_target", "backup_service")
        kill_count = self.input.param("kill_count", 2)
        gap_secs = self.input.param("kill_gap_secs", 30)
        landed = []

        def disruption():
            for _ in range(kill_count):
                self._wait_for_running_task()
                landed.append(self._kill(target))
                time.sleep(gap_secs)

        self._run_disruption_test(disruption)
        if not any(landed):
            self.fail(f"No {target} process was seen on "
                      f"{self.backup_util.server.ip} while backups were "
                      f"running, so nothing was interrupted")
