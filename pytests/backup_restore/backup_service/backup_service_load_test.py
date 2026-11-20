"""
Backup Service functional tests under doc load: a chain of one-off
backups taken while documents are created, updated and deleted, with no
other disruption. Here every task must end done.
"""

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase


class BackupServiceLoadTest(BackupServiceBase):
    REPO_ID = "repo_under_load"

    def test_incremental_backups_under_continuous_load(self):
        """
        1. Full backup while a create/update/delete load runs.
        2. For each load cycle: incremental backups back to back for as
           long as the load runs, then one more once it has stopped. The
           item count is recorded with that last backup.
        3. A restore of everything gives the final item count.
        4. A restore limited to the backups up to the end of the first
           cycle gives the item count recorded then.
        5. Every backup is complete and listed by cbbackupmgr, the service
           reports as many backups as were taken, and each has a done entry
           in the task history.

        params:
            load_cycles: number of load cycles (default 3)
            load_create_percent, load_update_percent, load_delete_percent:
                what one cycle does to every collection (default 30/20/10)
        """
        cycles = self.input.param("load_cycles", 3)
        create_percent = self.input.param("load_create_percent", 30)
        update_percent = self.input.param("load_update_percent", 20)
        delete_percent = self.input.param("load_delete_percent", 10)

        self._create_repository(self.REPO_ID)
        task_names = []
        # (name of the backup taken with no load running, item count)
        quiet_points = []

        for cycle in range(1, cycles + 1):
            load_task = self._start_async_load(
                create_percent, update_percent, delete_percent)
            load_watch = self._watch_async_load(load_task)
            try:
                while True:
                    run = self._take_backup(self.REPO_ID,
                                            full=not task_names)
                    task_names.append(run["task_name"])
                    if not load_watch.is_alive():
                        break
            finally:
                load_watch.join()
            self._finish_async_load(load_task)

            count = self._source_item_count()
            run = self._take_backup(self.REPO_ID)
            task_names.append(run["task_name"])
            backups = self._get_backups(self.REPO_ID)
            quiet_points.append((backups[-1]["date"], count))
            self.log.info(f"Load cycle {cycle}: {count} items, "
                          f"{len(backups)} backups so far")

        backups = self._assert_backups_match_cbbackupmgr(self.REPO_ID)
        self.assertEqual(len(backups), len(task_names),
                         f"{len(task_names)} backups were taken, the "
                         f"service reports {len(backups)}")
        self.assertEqual(backups[0].get("type"), "FULL")

        for task_name in task_names:
            run = self._task_run(self.REPO_ID, task_name)
            if run is None or run.get("status") != self.TASK_DONE:
                self.fail(f"Task '{task_name}' is not done in the task "
                          f"history: {run}")

        self._restore_and_verify(self.REPO_ID, quiet_points[-1][1])
        if len(quiet_points) > 1:
            first_backup, (cycle_one_backup, cycle_one_count) = \
                backups[0]["date"], quiet_points[0]
            self._restore_and_verify(self.REPO_ID, cycle_one_count,
                                     start=first_backup,
                                     end=cycle_one_backup)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()
