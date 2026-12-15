"""
Backup Service functional tests on a cluster that does not change:
plans, repository lifecycle, one-off tasks, and what the service reports
about the backups it holds.

Everything goes through the service's REST API. cbbackupmgr is only run
directly to cross-check what the service says is in an archive.
"""

import json

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase
from sdk_client3 import SDKClient


class BackupServiceStaticTest(BackupServiceBase):

    # ------------------------------------------------------------------
    # Plans
    # ------------------------------------------------------------------

    def test_plan_lifecycle(self):
        """
        1. The default plans exist.
        2. A plan can be created, read back and edited.
        3. Plans that break a limit (task count, name, description,
           services) are rejected; one at the task limit is accepted.
        4. A plan no repository uses can be deleted; one in use cannot.
        """
        plan_names = self._get_plan_names()
        for default_plan in self.DEFAULT_PLANS:
            self.assertIn(default_plan, plan_names,
                          f"Default plan missing from {plan_names}")

        plan_name = "taf_plan_lifecycle"
        self._create_plan(plan_name, description="created by TAF")
        status, plan = self.rest.get_plan_info(plan_name)
        self.assertTrue(status, f"Could not read plan back: {plan}")
        self.assertEqual(plan.get("name"), plan_name)
        self.assertEqual(plan.get("description"), "created by TAF")
        self.assertEqual(len(plan.get("tasks") or []), 1)

        edited = {"description": "edited by TAF",
                  "tasks": [self._far_future_task("first"),
                            self._far_future_task("second")]}
        status, content = self.rest.edit_plan(plan_name, json.dumps(edited))
        self.assertTrue(status, f"Editing the plan failed: {content}")
        status, plan = self.rest.get_plan_info(plan_name)
        self.assertTrue(status, f"Could not read plan back: {plan}")
        self.assertEqual(plan.get("description"), "edited by TAF")
        self.assertEqual(
            sorted(task["name"] for task in plan.get("tasks") or []),
            ["first", "second"])

        def tasks(count):
            return [self._far_future_task(f"task{i}") for i in range(count)]

        # Every case gets its own plan name, so a plan that is accepted
        # cannot make a later case fail on a duplicate name. The outcome is
        # asserted at the end, after the remaining steps have run.
        too_many = self.MAX_PLAN_TASKS + 1
        invalid_plans = {
            "no tasks": dict(tasks=[]),
            f"{too_many} tasks": dict(tasks=tasks(too_many)),
            "name with a special character": dict(name="taf_plan!"),
            "name longer than 50 characters": dict(name="a" * 51),
            "description longer than 140 characters": dict(
                description="a" * 141),
            "unknown service": dict(services=["BadService"]),
        }
        accepted_invalid_plans = []
        for index, (reason, fields) in enumerate(invalid_plans.items()):
            name = fields.pop("name", f"taf_plan_invalid_{index}")
            self.log.info(f"Creating a plan with {reason}")
            status, content = self._create_plan(
                name, expect_success=None, **fields)
            if status:
                self.log.error(f"A plan with {reason} was accepted")
                accepted_invalid_plans.append(reason)
                self._delete_plan(name)
            else:
                self.log.info(f"Rejected: {content}")

        unused_plan = "taf_plan_unused"
        self._create_plan(unused_plan, tasks=tasks(self.MAX_PLAN_TASKS))
        self._delete_plan(unused_plan)
        self.assertNotIn(unused_plan, self._get_plan_names())

        self._create_repository("repo_plan_in_use", plan_name=plan_name)
        self._delete_plan(plan_name, expect_success=False)
        self.assertIn(plan_name, self._get_plan_names(),
                      "A plan in use by a repository was deleted")
        self._assert_no_backup_service_panic()
        self.assertFalse(
            accepted_invalid_plans,
            f"Plans that should be rejected were accepted: "
            f"{accepted_invalid_plans}")

    # ------------------------------------------------------------------
    # Repository lifecycle
    # ------------------------------------------------------------------

    def test_repository_pause_resume_and_archive(self):
        """
        1. A new repository is active, healthy and tied to its plan.
        2. Pause and resume change its state.
        3. An active repository cannot be deleted.
        4. Archiving moves it to the archived list with its backups.
        5. An archived repository takes no new backup but can be restored
           from.
        """
        repo_id = "repo_lifecycle"
        archive = self._create_repository(repo_id)
        repo = self._get_repository(repo_id)
        self.assertEqual(repo.get("state"), "active")
        self.assertEqual(repo.get("plan_name"), f"plan_{repo_id}")
        self.assertEqual(repo.get("archive"), archive)
        self._assert_repository_healthy(repo_id)

        count = self._source_item_count()
        self._take_backup(repo_id, full=True)

        status, content = self.rest.pause_task(repo_id)
        self.assertTrue(status, f"Pausing the repository failed: {content}")
        self.assertEqual(self._get_repository(repo_id).get("state"),
                         "paused")
        status, content = self.rest.resume_task(repo_id)
        self.assertTrue(status, f"Resuming the repository failed: {content}")
        self.assertEqual(self._get_repository(repo_id).get("state"),
                         "active")

        status, content = self.rest.delete_repository(
            repo_id, repo_type="active")
        self.assertFalse(status, f"An active repository was deleted: "
                                 f"{content}")
        self.assertIn(repo_id, self._get_repository_ids("active"))

        status, content = self.rest.archive_repository(repo_id)
        self.assertTrue(status, f"Archiving the repository failed: {content}")
        self.assertNotIn(repo_id, self._get_repository_ids("active"))
        self.assertIn(repo_id, self._get_repository_ids("archived"))
        self.assertEqual(
            self._get_repository(repo_id, "archived").get("state"),
            "archived")
        self.assertEqual(len(self._get_backups(repo_id, "archived")), 1)

        task_name, response = self._trigger_backup(repo_id)
        self.assertIsNone(task_name, "An archived repository accepted a "
                                     "one-off backup")
        self.log.info(f"Backup on the archived repository was refused: "
                      f"{response}")

        self._restore_and_verify(repo_id, count, state="archived")
        self._assert_no_backup_service_panic()

    def test_repository_delete_and_import(self):
        """
        1. Deleting an archived repository without removing its data leaves
           the archive on disk.
        2. That archive can be imported; the imported repository lists the
           same backup and can be restored from.
        3. Deleting an archived repository with remove_repository removes
           the data from disk.
        """
        repo_id = "repo_keep_data"
        archive = self._create_repository(repo_id)
        count = self._source_item_count()
        self._take_backup(repo_id, full=True)
        backup_name = self._get_backups(repo_id)[0]["date"]
        hidden_repo = self._get_repository(repo_id)["repo"]

        status, content = self.rest.archive_repository(repo_id)
        self.assertTrue(status, f"Archiving the repository failed: {content}")
        status, content = self.rest.delete_repository(repo_id)
        self.assertTrue(status, f"Deleting the archived repository failed: "
                                f"{content}")
        self.assertNotIn(repo_id, self._get_repository_ids("archived"))
        self.assertTrue(
            self._path_exists(f"{archive}/{hidden_repo}"),
            f"{archive}/{hidden_repo} is gone although the repository was "
            f"deleted without remove_repository")

        imported_id = "repo_imported"
        status, content = self.rest.import_repository(json.dumps(
            {"id": imported_id, "archive": archive, "repo": hidden_repo}))
        self.assertTrue(status, f"Importing {archive} failed: {content}")
        self.assertIn(imported_id, self._get_repository_ids("imported"))
        imported_backups = [backup["date"] for backup in
                            self._get_backups(imported_id, "imported")]
        self.assertEqual(imported_backups, [backup_name])
        self._restore_and_verify(imported_id, count, state="imported")

        status, content = self.rest.delete_repository(
            imported_id, repo_type="imported")
        self.assertTrue(status, f"Deleting the imported repository failed: "
                                f"{content}")

        repo_id = "repo_remove_data"
        archive = self._create_repository(repo_id)
        self._take_backup(repo_id, full=True)
        hidden_repo = self._get_repository(repo_id)["repo"]
        status, content = self.rest.archive_repository(repo_id)
        self.assertTrue(status, f"Archiving the repository failed: {content}")
        status, content = self.rest.delete_repository(
            repo_id, remove_repository=True)
        self.assertTrue(status, f"Deleting the archived repository with "
                                f"its data failed: {content}")
        self.assertFalse(
            self._path_exists(f"{archive}/{hidden_repo}"),
            f"{archive}/{hidden_repo} still exists after a delete with "
            f"remove_repository")
        self._assert_no_backup_service_panic()

    def _path_exists(self, path):
        output, _ = self._run_on_backup_node(
            f"test -e {path} && echo present || echo absent")
        return "present" in " ".join(str(line) for line in (output or []))

    # ------------------------------------------------------------------
    # One-off tasks
    # ------------------------------------------------------------------

    def test_one_off_backup_merge_and_restore(self):
        """
        1. A full backup and two incremental backups, with documents added
           between them.
        2. A restore of everything gives the latest item count; a restore
           limited to the first two backups gives the count at the second.
        3. Merging the first two backups leaves two backups, and a restore
           still gives the latest item count.
        """
        repo_id = "repo_one_off"
        self._create_repository(repo_id)
        create_percent = self.input.param("load_create_percent", 50)

        counts = [self._source_item_count()]
        runs = [self._take_backup(repo_id, full=True)]
        for _ in range(2):
            counts.append(self._load_and_wait(create_percent))
            runs.append(self._take_backup(repo_id, full=False))
        self.assertTrue(counts[0] < counts[1] < counts[2],
                        f"The loads did not add documents: {counts}")

        backups = self._assert_backups_match_cbbackupmgr(repo_id)
        self.assertEqual(len(backups), 3,
                         f"Expected 3 backups, service reports {backups}")
        self.assertEqual([backup.get("type") for backup in backups],
                         ["FULL", "INCR", "INCR"])
        for run in runs:
            self.assertEqual(run.get("type"), "BACKUP")
        names = [backup["date"] for backup in backups]

        self._restore_and_verify(repo_id, counts[2])
        self._restore_and_verify(repo_id, counts[1],
                                 start=names[0], end=names[1])

        merge_run = self._take_merge(repo_id, names[0], names[1])
        self.assertEqual(merge_run.get("type"), "MERGE")
        backups = self._assert_backups_match_cbbackupmgr(repo_id)
        self.assertEqual(len(backups), 2,
                         f"Expected 2 backups after the merge, service "
                         f"reports {backups}")
        self._restore_and_verify(repo_id, counts[2])
        self._assert_repository_healthy(repo_id)
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Listing, examine, delete
    # ------------------------------------------------------------------

    EXAMINE_KEY = "backup_service_examine_doc"

    def _write_examine_doc(self, op_type, version):
        client = SDKClient(self.cluster, self.bucket)
        try:
            result = client.crud(op_type, self.EXAMINE_KEY,
                                 {"version": version})
        finally:
            client.close()
        if not result.get("status"):
            self.fail(f"Could not {op_type} document '{self.EXAMINE_KEY}': "
                      f"{result}")

    @staticmethod
    def _parse_examine_response(content):
        """The service answers with one JSON document per line."""
        if isinstance(content, (list, dict)):
            return content
        text = content.decode() if isinstance(content, bytes) \
            else str(content)
        return json.loads(text.strip().split("\n")[0])

    def test_backup_listing_examine_and_delete(self):
        """
        1. Two backups, with one document changed between them.
        2. The service's backup list matches cbbackupmgr info on the same
           archive, and the task history has one done entry per backup.
        3. Examine shows the document's value in each backup.
        4. A backup that does not exist cannot be deleted; deleting the
           newest backup leaves the first, which still restores.
        """
        repo_id = "repo_listing"
        self._create_repository(repo_id)

        self._write_examine_doc("create", 1)
        first_count = self._source_item_count()
        runs = [self._take_backup(repo_id, full=True)]
        self._write_examine_doc("update", 2)
        self._load_and_wait(self.input.param("load_create_percent", 50))
        runs.append(self._take_backup(repo_id, full=False))

        backups = self._assert_backups_match_cbbackupmgr(repo_id)
        self.assertEqual(len(backups), 2,
                         f"Expected 2 backups, service reports {backups}")
        names = [backup["date"] for backup in backups]

        status, history = self.rest.get_task_information(
            "active", repo_id, task_history=True)
        self.assertTrue(status, f"Could not read the task history: "
                                f"{history}")
        backup_runs = [run for run in history if run.get("type") == "BACKUP"]
        self.assertEqual(
            sorted(run["task_name"] for run in backup_runs),
            sorted(run["task_name"] for run in runs))
        for run in backup_runs:
            self.assertEqual(run.get("status"), self.TASK_DONE)

        status, content = self.rest.examine_backup_data(
            "active", repo_id, json.dumps(
                {"key": self.EXAMINE_KEY,
                 "data_path": f"{self.bucket.name}._default._default"}))
        self.assertTrue(status, f"Examine failed: {content}")
        try:
            versions = [entry["document"]["value"]["version"]
                        for entry in self._parse_examine_response(content)]
        except (KeyError, TypeError, ValueError) as e:
            self.fail(f"Unexpected examine response ({e}): {content}")
        self.assertEqual(versions, [1, 2],
                         f"Examine did not show the document's value in "
                         f"each backup: {content}")

        status, content = self.rest.delete_backup(
            repo_id, "2000-01-01T00_00_00.000000000Z")
        self.assertFalse(status, f"Deleting a backup that does not exist "
                                 f"was accepted: {content}")

        status, content = self.rest.delete_backup(repo_id, names[1])
        self.assertTrue(status, f"Deleting backup {names[1]} failed: "
                                f"{content}")
        remaining = [backup["date"] for backup in
                     self._assert_backups_match_cbbackupmgr(repo_id)]
        self.assertEqual(remaining, [names[0]])
        self._restore_and_verify(repo_id, first_count)
        self._assert_no_backup_service_panic()
