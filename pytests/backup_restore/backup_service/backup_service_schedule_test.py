"""
Backup Service functional tests where the service's own schedule starts
the tasks: plans with a task every few minutes, the task history they
leave behind, and schedules that keep running through doc load, rebalances
and a long soak.

The tests in the other files only use one-off tasks and give their plans
a task that is never due. Here the plan task is the thing under test:
  - it must start one period after the previous start (no missed run, no
    duplicate run),
  - the repository's next_run must point at the coming start,
  - every run must leave a task history entry.
"""

import time
import uuid
from datetime import timedelta

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase
from backup_restore.backup_service.backup_service_cluster_ops_test import \
    BackupServiceClusterOpsTest


class BackupServiceScheduleTest(BackupServiceBase):
    TASK_NAME = "scheduled_backup"

    def setUp(self):
        super(BackupServiceScheduleTest, self).setUp()
        self.schedule_minutes = self.input.param("schedule_minutes", 2)
        self.period_secs = self.schedule_minutes * 60
        # How far a start may be from where the schedule puts it
        self.tolerance_secs = self.input.param("schedule_tolerance_secs", 45)

    def _create_scheduled_repositories(self, count):
        """`count` repositories on one plan with a backup every
        schedule_minutes minutes. Returns their ids."""
        plan_name = f"plan_every_{self.schedule_minutes}_min"
        self._create_plan(plan_name, tasks=[
            self._minutes_task(self.TASK_NAME, self.schedule_minutes)])
        repo_ids = [f"repo_scheduled_{index}" for index in range(count)]
        for repo_id in repo_ids:
            self._create_repository(repo_id, plan_name=plan_name)
        return repo_ids

    def _assert_runs_done(self, repo_id, runs):
        not_done = [(run.get("start"), run.get("status"), run.get("error"))
                    for run in runs if run.get("status") != self.TASK_DONE]
        if not_done:
            self.fail(f"Scheduled backups on '{repo_id}' did not all end "
                      f"done: {not_done}")

    # ------------------------------------------------------------------
    # Scheduling
    # ------------------------------------------------------------------

    def test_scheduled_backups_run_on_time(self):
        """
        1. Several repositories share a plan with a backup every
           schedule_minutes minutes.
        2. Each repository lists the task with a next_run no further than
           one period away.
        3. Each repository gets scheduled_runs runs. The first starts at
           the next_run that was listed, the following ones one period
           apart, and all end done.
        4. next_run has moved past the last run, the service lists one
           backup per run, and a restore gives the bucket's item count.

        params:
            schedule_minutes: period of the plan task (default 2)
            scheduled_runs: runs to wait for per repository (default 3)
            scheduled_repositories: repositories on the plan (default 3)
            schedule_tolerance_secs: allowed distance between a start and
                                     its slot (default 45)
        """
        wanted_runs = self.input.param("scheduled_runs", 3)
        repo_count = self.input.param("scheduled_repositories", 3)
        count = self._source_item_count()
        repo_ids = self._create_scheduled_repositories(repo_count)

        now = self._backup_node_now()
        first_slots = dict()
        for repo_id in repo_ids:
            next_run = self._next_run(repo_id, self.TASK_NAME)
            self.assertIsNotNone(
                next_run, f"Repository '{repo_id}' lists no next run for "
                          f"plan task '{self.TASK_NAME}'")
            wait_secs = (next_run - now).total_seconds()
            self.assertTrue(
                -self.tolerance_secs <= wait_secs
                <= self.period_secs + self.tolerance_secs,
                f"'{repo_id}': next_run {next_run} is {wait_secs:.0f}s "
                f"from the backup node's clock ({now}), expected within "
                f"one period of {self.period_secs}s")
            first_slots[repo_id] = next_run

        timeout = wanted_runs * self.period_secs + 300
        for repo_id in repo_ids:
            runs = self._wait_for_scheduled_runs(
                repo_id, self.TASK_NAME, wanted_runs, timeout)
            self.log.info(f"'{repo_id}' runs: "
                          f"{[(r['start'], r['status']) for r in runs]}")
            self._assert_runs_done(repo_id, runs)
            first_start = self._parse_cbcontbk_timestamp(runs[0]["start"])
            offset = abs((first_start
                          - first_slots[repo_id]).total_seconds())
            self.assertTrue(
                offset <= self.tolerance_secs,
                f"'{repo_id}': the first run started at {first_start}, "
                f"{offset:.0f}s from the listed next_run "
                f"{first_slots[repo_id]}")
            self._assert_regular_schedule(repo_id, runs, self.period_secs,
                                          self.tolerance_secs)

            last_start = self._parse_cbcontbk_timestamp(runs[-1]["start"])
            next_run = self._next_run(repo_id, self.TASK_NAME)
            self.assertTrue(
                next_run is not None and next_run > last_start,
                f"'{repo_id}': next_run {next_run} is not after the last "
                f"run's start {last_start}")
            backups = self._assert_backups_match_cbbackupmgr(
                repo_id, all_complete=False)
            self.assertTrue(
                len(backups) >= len(runs),
                f"'{repo_id}': {len(runs)} scheduled backups ended done, "
                f"the service lists {len(backups)} backups")

        self._restore_and_verify(repo_ids[0], count)
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Task history
    # ------------------------------------------------------------------

    def test_task_history_filters_and_rotation_settings(self):
        """
        1. A row of one-off backups gives the repository a task history.
        2. The history is listed newest first; limit and offset cut the
           same list; first returns the entries from a start time on;
           taskName returns one entry.
        3. The history rotation settings can be read and changed, and
           values outside their range are refused and change nothing.

        params:
            history_backups: one-off backups to take (default 6)
        """
        backup_count = self.input.param("history_backups", 6)
        repo_id = "repo_history"
        self._create_repository(repo_id)
        taken = [self._take_backup(repo_id, full=index == 0)["task_name"]
                 for index in range(backup_count)]

        history = self._task_history(repo_id)
        self.assertEqual(
            [run["task_name"] for run in history], taken[::-1],
            "The task history does not list the backups newest first")
        starts = [self._parse_cbcontbk_timestamp(run["start"]) for run in history]
        self.assertEqual(starts, sorted(starts, reverse=True))

        names = [run["task_name"] for run in history]
        for offset, limit in ((0, 2), (2, 3), (backup_count - 1, 5)):
            page = self._task_history(repo_id, offset=offset, limit=limit)
            self.assertEqual(
                [run["task_name"] for run in page],
                names[offset:offset + limit],
                f"offset={offset}&limit={limit} did not return that slice "
                f"of the task history")
        self.assertEqual(
            self._task_history(repo_id, offset=backup_count + 5, limit=5),
            [], "An offset past the end returned entries")

        pivot = history[backup_count // 2]
        since = self._task_history(repo_id, first=pivot["start"])
        self.assertEqual(
            [run["task_name"] for run in since],
            names[:backup_count // 2 + 1],
            f"first={pivot['start']} did not return the entries from that "
            f"start time on")
        only = self._task_history(repo_id, taskName=taken[0])
        self.assertEqual([run["task_name"] for run in only], [taken[0]])

        status, config = self.rest.get_current_config()
        self.assertTrue(status, f"Could not read the config: {config}")
        self.assertIsInstance(config, dict, f"Unexpected config: {config}")
        self.log.info(f"Backup service config before the test: {config}")
        # A setting that was never set may be left out of the answer
        original = (config.get("history_rotation_period"),
                    config.get("history_rotation_size"))
        wanted = ((original[0] or 0) % 30 + 1, (original[1] or 0) % 50 + 5)
        try:
            status, content = self.rest.update_backup_config(*wanted)
            self.assertTrue(status, f"Changing the rotation settings to "
                                    f"{wanted} failed: {content}")
            status, config = self.rest.get_current_config()
            self.assertEqual(
                (config.get("history_rotation_period"),
                 config.get("history_rotation_size")), wanted,
                f"The config does not show the rotation settings that were "
                f"just accepted: {config}")

            accepted = []
            for period, size in ((0, None), (366, None),
                                 (None, 4), (None, 201)):
                status, content = self.rest.update_backup_config(period,
                                                                 size)
                self.log.info(f"Rotation period={period} size={size}: "
                              f"{'accepted' if status else content}")
                if status:
                    accepted.append((period, size))
            status, config = self.rest.get_current_config()
            self.assertEqual(
                (config.get("history_rotation_period"),
                 config.get("history_rotation_size")), wanted,
                "A refused value changed the rotation settings")
            self.assertFalse(
                accepted, f"Rotation settings outside 1-365 days and "
                          f"5-200 MiB were accepted (period, size): "
                          f"{accepted}")
        finally:
            self.rest.update_backup_config(*original)

        self.assertEqual(len(self._task_history(repo_id)), backup_count,
                         "Changing the rotation settings changed the task "
                         "history")
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Many repositories under load
    # ------------------------------------------------------------------

    def test_many_repositories_on_schedules_under_load(self):
        """
        1. Several repositories, each with its own archive, back up on a
           schedule while a create/update/delete load runs in cycles.
        2. Every repository keeps its schedule (no missed or duplicate
           run) and every run ends done.
        3. Once the load has stopped, each repository takes one more
           scheduled backup. The first and the last repository are then
           restored and must give the bucket's item count.

        params:
            scheduled_repositories: repositories (default 5)
            load_cycles: doc load cycles (default 3)
            load_create_percent, load_update_percent, load_delete_percent:
                what one cycle does to every collection (default 30/20/10)
        """
        repo_count = self.input.param("scheduled_repositories", 5)
        cycles = self.input.param("load_cycles", 3)
        create_percent = self.input.param("load_create_percent", 30)
        update_percent = self.input.param("load_update_percent", 20)
        delete_percent = self.input.param("load_delete_percent", 10)

        repo_ids = self._create_scheduled_repositories(repo_count)
        started = time.time()
        for cycle in range(1, cycles + 1):
            self.log.info(f"Load cycle {cycle} of {cycles}")
            self._wait_for_async_load(self._start_async_load(
                create_percent, update_percent, delete_percent))
        # At least two runs, so there is a gap to check
        wait_secs = 2 * self.period_secs + self.tolerance_secs \
            - (time.time() - started)
        if wait_secs > 0:
            self.sleep(wait_secs, "Letting the schedules run twice")

        count = self._source_item_count()
        load_end = self._backup_node_now()
        for repo_id in repo_ids:
            self._wait_for_scheduled_runs(
                repo_id, self.TASK_NAME, 1,
                timeout=2 * self.period_secs + 300, started_after=load_end)
        # Those runs started after the load had ended, so they hold the
        # final data
        for repo_id in repo_ids:
            runs = self._scheduled_runs(repo_id, self.TASK_NAME)
            self.log.info(f"'{repo_id}': {len(runs)} scheduled runs")
            self._assert_runs_done(repo_id, runs)
            self._assert_regular_schedule(repo_id, runs, self.period_secs,
                                          self.tolerance_secs)
            self._assert_backups_match_cbbackupmgr(repo_id,
                                                   all_complete=False)
            self._assert_repository_healthy(repo_id)

        for repo_id in {repo_ids[0], repo_ids[-1]}:
            self._restore_and_verify(repo_id, count)
        self._assert_no_backup_service_panic()


class BackupServiceScheduleClusterOpsTest(BackupServiceClusterOpsTest):
    """Scheduled backups while the cluster changes. Reuses the node
    selection and rebalance helpers of the cluster ops tests."""

    TASK_NAME = "scheduled_backup"
    REPO_ID = "repo_scheduled_cluster_ops"

    def setUp(self):
        super(BackupServiceScheduleClusterOpsTest, self).setUp()
        self.schedule_minutes = self.input.param("schedule_minutes", 2)
        self.period_secs = self.schedule_minutes * 60
        self.tolerance_secs = self.input.param("schedule_tolerance_secs", 45)

    def _create_scheduled_repository(self):
        plan_name = f"plan_{uuid.uuid4().hex[:8]}"
        self._create_plan(plan_name, tasks=[
            self._minutes_task(self.TASK_NAME, self.schedule_minutes)])
        self._create_repository(self.REPO_ID, plan_name=plan_name)
        # The first scheduled backup, before anything is disturbed
        runs = self._wait_for_scheduled_runs(
            self.REPO_ID, self.TASK_NAME, 1,
            timeout=self.period_secs + 300)
        self._assert_task_done(runs[0], self.REPO_ID)

    def _log_runs(self, title, runs):
        self.log.info(f"{title}: " + str(
            [(run["start"], run["status"], run.get("error") or "")
             for run in runs]))

    def _verify_after_changes(self):
        """After the cluster changes are over: the schedule goes on, and a
        scheduled backup started from then on ends done and restores to
        the bucket's item count."""
        self._refresh_backup_node()
        self._wait_for_backup_service()
        count = self._source_item_count()
        quiet_from = self._backup_node_now()
        # Runs started from here on hold the final data. Two of them, so
        # there is a gap between starts to check
        runs = self._wait_for_scheduled_runs(
            self.REPO_ID, self.TASK_NAME, 2,
            timeout=3 * self.period_secs + 300, started_after=quiet_from)
        self._log_runs("Runs after the cluster changes", runs)
        for run in runs:
            self._assert_task_done(run, self.REPO_ID)
        self._assert_regular_schedule(self.REPO_ID, runs, self.period_secs,
                                      self.tolerance_secs)
        next_run = self._next_run(self.REPO_ID, self.TASK_NAME)
        self.assertTrue(
            next_run is not None
            and next_run > self._parse_cbcontbk_timestamp(runs[-1]["start"]),
            f"next_run {next_run} is not after the last run")
        self._restore_and_verify(self.REPO_ID, count)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()

    def test_scheduled_backups_across_rebalance(self):
        """
        1. A repository backs up every schedule_minutes minutes.
        2. While a doc load runs, data nodes are rebalanced in and out
           (node_changes), each change lasting across at least one slot
           of the schedule.
        3. What the runs that fell inside the rebalances ended with is
           logged. No slot may get two runs, and no run may be left
           listed as running.
        4. After the rebalances the schedule continues one period apart,
           the runs end done, and a restore gives the bucket's item
           count.

        params:
            schedule_minutes: period of the plan task (default 2)
            node_changes: colon separated list of in, out, swap
                          (default in:out)
        """
        steps = str(self.input.param("node_changes", "in:out")).split(":")
        self._create_scheduled_repository()

        changes_from = self._backup_node_now()
        load_task = self._start_async_load(self.create_percent)
        for step in steps:
            self._wait_for_running_task(timeout=self.period_secs + 60)
            self._data_node_change(step)
        self._wait_for_async_load(load_task)
        changes_until = self._backup_node_now()

        self._settle_tasks([])
        during = [run for run in self._scheduled_runs(
            self.REPO_ID, self.TASK_NAME, started_after=changes_from)
            if self._parse_cbcontbk_timestamp(run["start"]) <= changes_until]
        self._log_runs(f"Runs that started during {steps}", during)
        starts = [self._parse_cbcontbk_timestamp(run["start"]) for run in during]
        for earlier, later in zip(starts, starts[1:]):
            gap = (later - earlier).total_seconds()
            self.assertTrue(
                gap >= self.period_secs - self.tolerance_secs,
                f"Two scheduled runs started {gap:.0f}s apart during the "
                f"rebalances: {earlier} and {later}")
        self._verify_after_changes()

    def test_scheduled_backups_soak_with_rolling_node_changes(self):
        """
        A repository backs up every schedule_minutes minutes for
        soak_minutes minutes while the cluster keeps changing: a data node
        is rebalanced in, then out, then swapped, round and round, with a
        doc load during each change and a pause between changes.

        Over the whole soak the schedule must hold: no slot without a run
        and no slot with two runs, and every run must end done. After the
        soak a scheduled backup must restore to the bucket's item count.

        params:
            soak_minutes: how long to keep going (default 60)
            schedule_minutes: period of the plan task (default 5)
            node_changes: the changes to cycle through (default
                          in:out:swap)
            soak_pause_secs: pause after each change (default 120)
        """
        soak_minutes = self.input.param("soak_minutes", 60)
        steps = str(self.input.param("node_changes", "in:out:swap")) \
            .split(":")
        pause_secs = self.input.param("soak_pause_secs", 120)
        self._create_scheduled_repository()

        soak_from = self._backup_node_now()
        soak_until = soak_from + timedelta(minutes=soak_minutes)
        changes = 0
        while self._backup_node_now() < soak_until:
            step = steps[changes % len(steps)]
            self.log.info(f"Soak: change {changes + 1} ({step})")
            load_task = self._start_async_load(self.create_percent)
            self._data_node_change(step)
            self._wait_for_async_load(load_task)
            changes += 1
            self.sleep(pause_secs, "Soak: pause between node changes")

        self._settle_tasks([])
        runs = self._scheduled_runs(self.REPO_ID, self.TASK_NAME,
                                    started_after=soak_from)
        self._log_runs(f"Runs during the soak ({changes} node changes)",
                       runs)
        expected = soak_minutes // self.schedule_minutes
        self.assertTrue(
            len(runs) >= expected - 1,
            f"{len(runs)} scheduled runs in {soak_minutes} minutes, "
            f"expected about {expected}")
        self._assert_regular_schedule(self.REPO_ID, runs, self.period_secs,
                                      self.tolerance_secs)
        not_done = [(run["start"], run["status"], run.get("error"))
                    for run in runs if run.get("status") != self.TASK_DONE]
        self.assertFalse(not_done, f"Scheduled backups during the soak did "
                                   f"not all end done: {not_done}")
        self._verify_after_changes()
