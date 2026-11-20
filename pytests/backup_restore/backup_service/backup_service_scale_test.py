"""
Backup Service functional tests on more data and on a busier cluster than
the other files use:
  - a data set larger than the bucket's memory quota, with the progress
    the service reports for the running backup watched
  - restores into a cluster that is serving a doc load
"""

import time

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase
from cb_tools.cbstats import Cbstats


class BackupServiceScaleTest(BackupServiceBase):
    REPO_ID = "repo_scale"

    def _active_resident_percent(self):
        """Lowest share of active documents held in memory on any data
        node, in percent."""
        lowest = 100.0
        for node in self.cluster.kv_nodes:
            cbstat = Cbstats(node)
            try:
                stats = cbstat.all_stats(self.bucket.name)
            finally:
                cbstat.disconnect()
            lowest = min(lowest,
                         float(stats.get("vb_active_perc_mem_resident")))
        return lowest

    def _backup_watching_progress(self, full=False):
        """One-off backup that must end done. While it runs, the progress
        the service reports for it is sampled and must never go down.
        Returns (task history entry, progress samples)."""
        task_name, response = self._trigger_backup(self.REPO_ID, full)
        if task_name is None:
            self.fail(f"The service did not accept the backup: {response}")
        samples = []
        end_time = time.time() + self.task_timeout
        while time.time() < end_time:
            running = self._running_tasks(self.REPO_ID).get(task_name)
            if running is None:
                break
            progress = [node_run.get("progress")
                        for node_run in running.get("node_runs") or []
                        if node_run.get("progress") is not None]
            if progress:
                samples.append(max(progress))
            time.sleep(2)
        run = self._wait_for_task(self.REPO_ID, task_name)
        self._assert_task_done(run, self.REPO_ID)
        self.log.info(f"Progress reported while task '{task_name}' ran: "
                      f"{samples}")
        for earlier, later in zip(samples, samples[1:]):
            if later < earlier:
                self.fail(f"The progress of task '{task_name}' went down "
                          f"from {earlier} to {later}: {samples}")
        return run, samples

    def test_backups_of_data_larger_than_memory(self):
        """
        1. The initial load must leave the bucket with less than
           max_resident_percent of its active documents in memory;
           otherwise the conf entry does not give a data set larger than
           memory and the test fails.
        2. Full backup, two incremental backups after further loads, and
           a merge of the first two. The progress reported for each
           running backup never goes down, and the full backup must have
           reported progress at least once.
        3. A restore gives the final item count.

        params:
            max_resident_percent: see step 1 (default 90)
            load_create_percent: documents added per load (default 20)
        """
        max_resident = self.input.param("max_resident_percent", 90)
        create_percent = self.input.param("load_create_percent", 20)
        self._source_item_count()
        resident = self._active_resident_percent()
        self.log.info(f"Active resident ratio: {resident}%")
        if resident >= max_resident:
            self.fail(f"{resident}% of the active documents are in memory. "
                      f"This test needs less than {max_resident}%: lower "
                      f"bucket_size or raise num_items / doc_size")

        self._create_repository(self.REPO_ID)
        _, samples = self._backup_watching_progress(full=True)
        self.assertTrue(samples, "The service reported no progress while "
                                 "the full backup was running")
        for _ in range(2):
            self._load_and_wait(create_percent)
            self._backup_watching_progress()
        count = self._source_item_count()

        backups = self._assert_backups_match_cbbackupmgr(self.REPO_ID)
        self.assertEqual([backup.get("type") for backup in backups],
                         ["FULL", "INCR", "INCR"])
        self._take_merge(self.REPO_ID, backups[0]["date"],
                         backups[1]["date"])
        self.assertEqual(
            len(self._assert_backups_match_cbbackupmgr(self.REPO_ID)), 2)
        self._restore_and_verify(self.REPO_ID, count)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()

    def test_restore_while_cluster_serves_load(self):
        """
        1. Full backup; the item count at that point is recorded.
        2. restores_under_load times: a create/update/delete load starts
           on the source bucket and the full backup is restored into
           another bucket of the same cluster. Each restore must end done
           and give the recorded count, and at least one must end while
           its load is still running.
        3. After the load: an incremental backup, and a restore of
           everything gives the final item count.

        params:
            restores_under_load: restores to run, each under a load of
                                 its own (default 3)
            load_create_percent, load_update_percent, load_delete_percent:
                what the load does to every collection (default 100/20/10)
        """
        max_restores = self.input.param("restores_under_load", 3)
        create_percent = self.input.param("load_create_percent", 100)
        update_percent = self.input.param("load_update_percent", 20)
        delete_percent = self.input.param("load_delete_percent", 10)

        self._create_repository(self.REPO_ID)
        count_at_backup = self._source_item_count()
        self._take_backup(self.REPO_ID, full=True)
        full_backup = self._get_backups(self.REPO_ID)[0]["date"]

        # A load is started for each restore, so that every restore begins
        # with the load at full speed. A restore counts only if the load
        # was still running when it ended.
        under_load = 0
        for attempt in range(1, max_restores + 1):
            load_task = self._start_async_load(
                create_percent, update_percent, delete_percent)
            load_watch = self._watch_async_load(load_task)
            try:
                self._restore_and_verify(
                    self.REPO_ID, count_at_backup,
                    start=full_backup, end=full_backup)
                if load_watch.is_alive():
                    under_load += 1
            finally:
                load_watch.join()
            self._finish_async_load(load_task)
            self.log.info(f"Restore {attempt}: {under_load} so far ended "
                          f"while the load was still running")
        if under_load == 0:
            self.fail(f"The doc load ended before the restore did in all "
                      f"{max_restores} attempts, so no restore ran under "
                      f"load from start to end. Raise load_create_percent "
                      f"or num_items")

        final_count = self._source_item_count()
        self._take_backup(self.REPO_ID)
        self._restore_and_verify(self.REPO_ID, final_count)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()
