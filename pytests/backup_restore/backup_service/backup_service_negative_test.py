"""
Backup Service functional tests for requests the service must turn down:
users without the role for it, tasks that cannot work, archive locations
it cannot use, and a repository whose bucket has been deleted.

After each of these the service must be left usable: nothing listed as
running, and a normal backup still ends done.
"""

import json
import copy
import uuid

from backup_restore.backup_service.backup_service_base import \
    BackupServiceBase
from cb_server_rest_util.backup.backup_api import BackupRestApi
from cb_server_rest_util.security.security_api import SecurityRestAPI


class BackupServiceNegativeTest(BackupServiceBase):
    REPO_ID = "repo_negative"

    # role -> what a user with only that role may do on the service
    FULL, READ_ONLY, NOTHING = "full", "read only", "nothing"
    ROLE_ACCESS = (
        ("admin", FULL),
        ("backup_admin", FULL),
        ("ro_admin", READ_ONLY),
        ("cluster_admin", NOTHING),
        ("data_reader[*]", NOTHING),
    )

    def setUp(self):
        super(BackupServiceNegativeTest, self).setUp()
        self.created_users = list()

    def tearDown(self):
        security = SecurityRestAPI(self.cluster.master)
        for user_name in self.created_users:
            security.delete_local_user(user_name)
        super(BackupServiceNegativeTest, self).tearDown()

    # ------------------------------------------------------------------
    # Access by role
    # ------------------------------------------------------------------

    def _rest_as_new_user(self, role):
        """Create a local user holding only `role` and return a backup
        REST client that signs in as that user."""
        user_name = f"bsvc_{uuid.uuid4().hex[:8]}"
        password = uuid.uuid4().hex
        status, content = SecurityRestAPI(
            self.cluster.master).create_local_user(
            user_name, {"name": user_name, "roles": role,
                        "password": password})
        if not status:
            self.fail(f"Could not create a user with role '{role}': "
                      f"{content}")
        self.created_users.append(user_name)
        server = copy.copy(self.backup_util.server)
        server.rest_username = user_name
        server.rest_password = password
        return BackupRestApi(server)

    def test_access_by_role(self):
        """
        A user with each role tries read requests (plans, repositories,
        task history, backups) and write requests (create a plan, pause
        the repository, start a backup):
          admin, backup_admin  everything is allowed
          ro_admin             reads are allowed, writes are refused
          cluster_admin,
          data_reader          everything is refused
        """
        self._create_repository(self.REPO_ID)
        self._take_backup(self.REPO_ID, full=True)

        unexpected = []
        for role, access in self.ROLE_ACCESS:
            rest = self._rest_as_new_user(role)
            # Role changes take a moment to reach the backup service
            self.sleep(5, f"Waiting for the user with role '{role}'")
            plan_name = f"plan_by_{uuid.uuid4().hex[:8]}"
            reads = (
                ("list plans", lambda: rest.get_plan_info()),
                ("list repositories",
                 lambda: rest.get_repository_information("active")),
                ("read the task history",
                 lambda: rest.get_task_information(
                     "active", self.REPO_ID, task_history=True)),
                ("list backups",
                 lambda: rest.get_repository_information(
                     "active", self.REPO_ID, info=True)),
            )
            writes = (
                ("create a plan",
                 lambda: rest.create_plan(plan_name, json.dumps(
                     {"tasks": [self._far_future_task()]}))),
                ("pause the repository",
                 lambda: rest.pause_task(self.REPO_ID)),
                ("resume the repository",
                 lambda: rest.resume_task(self.REPO_ID)),
                ("start a backup",
                 lambda: rest.perform_immediate_backup(self.REPO_ID)),
            )
            for kind, requests in (("read", reads), ("write", writes)):
                allowed = access == self.FULL \
                    or (access == self.READ_ONLY and kind == "read")
                for action, request in requests:
                    status, content = request()
                    self.log.info(f"role {role}: {action} -> "
                                  f"{'accepted' if status else 'refused'}")
                    if bool(status) != allowed:
                        unexpected.append(
                            f"role '{role}' ({access}): '{action}' was "
                            f"{'accepted' if status else 'refused'}: "
                            f"{content}")
                    if status and action == "create a plan":
                        self.created_plans.append(plan_name)
                    if status and action == "start a backup":
                        self._wait_for_task(self.REPO_ID,
                                            content["task_name"])

        # Whatever a role got through, the repository must still work
        self.rest.resume_task(self.REPO_ID)
        self._take_backup(self.REPO_ID)
        self.assertFalse(unexpected,
                         f"Access did not follow the roles: {unexpected}")
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Tasks that cannot work
    # ------------------------------------------------------------------

    def _assert_not_done(self, what, status, content, repo_id=None):
        """A request that cannot work is either refused, or accepted as a
        task that then ends with a status other than done. Returns a line
        describing which of the two happened."""
        repo_id = repo_id or self.REPO_ID
        if status and isinstance(content, dict) and content.get("task_name"):
            run = self._wait_for_task(repo_id, content["task_name"])
            if run.get("status") == self.TASK_DONE:
                self.fail(f"{what}: the task ended done: {run}")
            explained = [text for text in
                         [run.get("error"), run.get("reason")]
                         + [node_run.get(field)
                            for node_run in run.get("node_runs") or []
                            for field in ("error", "reason")] if text]
            if not explained:
                self.fail(f"{what}: the task ended "
                          f"'{run.get('status')}' without an error or a "
                          f"reason: {run}")
            outcome = (f"accepted, then ended '{run.get('status')}': "
                       f"{explained[0]}")
        elif status:
            self.fail(f"{what}: the request was accepted: {content}")
        else:
            outcome = f"refused: {content}"
        self.log.info(f"{what}: {outcome}")
        return outcome

    def test_invalid_one_off_tasks(self):
        """
        One-off tasks and repository requests that cannot work:
          - a backup, merge and restore on a repository that does not
            exist
          - a merge and a restore between backups that do not exist
          - a restore to a target that does not answer, and one with the
            wrong password
          - a second repository with an id already in use
          - pause, archive and examine on a repository that does not exist
        Each must be refused, or end failed or skipped with an error or a
        reason. Afterwards
        nothing is listed as running and a backup still ends done.
        """
        self._create_repository(self.REPO_ID)
        count = self._source_item_count()
        self._take_backup(self.REPO_ID, full=True)
        self._take_backup(self.REPO_ID)
        missing_repo = "repo_that_does_not_exist"
        bad_range = {"start": "2000-01-01T00_00_00.000000000Z",
                     "end": "2000-01-02T00_00_00.000000000Z"}
        master = self.cluster.master
        good_target = {"target": self._restore_target(),
                       "user": master.rest_username,
                       "password": master.rest_password}

        cases = (
            ("Backup on a repository that does not exist",
             lambda: self.rest.perform_immediate_backup(missing_repo)),
            ("Merge on a repository that does not exist",
             lambda: self.rest.perform_immediate_merge(
                 missing_repo, json.dumps(bad_range))),
            ("Restore from a repository that does not exist",
             lambda: self.rest.restore_data(
                 missing_repo, json.dumps(good_target))),
            ("Merge between backups that do not exist",
             lambda: self.rest.perform_immediate_merge(
                 self.REPO_ID, json.dumps(bad_range))),
            ("Restore between backups that do not exist",
             lambda: self.rest.restore_data(
                 self.REPO_ID, json.dumps(dict(good_target, **bad_range)))),
            ("Restore to a target that does not answer",
             lambda: self.rest.restore_data(
                 self.REPO_ID, json.dumps(
                     dict(good_target, target="127.0.0.1:1")))),
            ("Restore with the wrong password",
             lambda: self.rest.restore_data(
                 self.REPO_ID, json.dumps(
                     dict(good_target, password=uuid.uuid4().hex)))),
        )
        for what, request in cases:
            status, content = request()
            self._assert_not_done(what, status, content)

        self._create_repository(self.REPO_ID, plan_name=f"plan_{self.REPO_ID}",
                                expect_success=False)
        for what, request in (
                ("Pause", lambda: self.rest.pause_task(missing_repo)),
                ("Archive",
                 lambda: self.rest.archive_repository(missing_repo)),
                ("Examine", lambda: self.rest.examine_backup_data(
                    "active", missing_repo, json.dumps(
                        {"key": "any",
                         "data_path": f"{self.bucket.name}._default"
                                      f"._default"})))):
            status, content = request()
            self.assertFalse(status, f"{what} on a repository that does "
                                     f"not exist was accepted: {content}")

        self.assertFalse(self._running_tasks(self.REPO_ID),
                         "A task is still listed as running")
        self.assertEqual(len(self._get_backups(self.REPO_ID)), 2,
                         "The rejected tasks changed the list of backups")
        self._take_backup(self.REPO_ID)
        self._restore_and_verify(self.REPO_ID, count)
        self._assert_repository_healthy(self.REPO_ID)
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Archive locations
    # ------------------------------------------------------------------

    def test_bad_archive_locations(self):
        """
        A repository cannot be created on an archive location the service
        cannot use: a file, a directory that already holds other files, a
        directory the couchbase user cannot enter, a path under a file,
        and a relative path. No repository is left behind, and a
        repository on a good location still works.
        """
        root = self.archive_root
        self._run_on_backup_node(
            f"mkdir -p {root}/not_empty {root}/no_access; "
            f"touch {root}/not_empty/a_file {root}/just_a_file; "
            f"chown -R couchbase:couchbase {root}/not_empty "
            f"{root}/no_access {root}/just_a_file 2>/dev/null; "
            f"chmod 777 {root}/not_empty; chmod 000 {root}/no_access")
        plan_name = "plan_bad_archive"
        self._create_plan(plan_name)
        bad_locations = {
            "a file": f"{root}/just_a_file",
            "a directory that holds other files": f"{root}/not_empty",
            "a path under a file": f"{root}/just_a_file/below",
            "a directory the couchbase user cannot enter":
                f"{root}/no_access/below",
            "a relative path": "relative/archive",
        }
        accepted = []
        try:
            for index, (reason, archive) in enumerate(
                    bad_locations.items()):
                repo_id = f"repo_bad_archive_{index}"
                status, content = self.rest.create_repository(
                    repo_id, {"plan": plan_name, "archive": archive})
                self.log.info(f"Repository on {reason} ({archive}): "
                              f"{'accepted' if status else content}")
                if status:
                    accepted.append(f"{reason} ({archive})")
        finally:
            # So the archive root can be removed again
            self._run_on_backup_node(f"chmod 755 {root}/no_access")

        self.assertFalse(accepted, f"Repositories were created on archive "
                                   f"locations that cannot work: {accepted}")
        self.assertEqual(self._get_repository_ids("active"), [])
        self._create_repository(self.REPO_ID, plan_name=plan_name)
        self._take_backup(self.REPO_ID, full=True)
        self._assert_no_backup_service_panic()

    # ------------------------------------------------------------------
    # Bucket deleted under a repository
    # ------------------------------------------------------------------

    def test_bucket_deleted_after_repository_created(self):
        """
        1. A repository tied to one bucket takes a backup.
        2. The bucket is deleted. A backup on that repository must be
           refused or end failed with an error text.
        3. The repository can still be read and lists its backup, nothing
           is listed as running, and a repository on the bucket that is
           still there keeps working.

        params:
            doomed_bucket_docs: documents in the bucket that is deleted
                                (default 200)
        """
        doc_count = self.input.param("doomed_bucket_docs", 200)
        doomed = f"doomed_{uuid.uuid4().hex[:8]}"
        self._create_restore_bucket(doomed,
                                    ram_quota=self.restore_bucket_size)
        doomed_bucket = self.bucket_util.get_bucket_obj(
            self.cluster.buckets, doomed)
        self._write_docs("doomed_", doc_count, bucket=doomed_bucket)

        doomed_repo = "repo_doomed_bucket"
        self._create_repository(doomed_repo, bucket_name=doomed)
        self._take_backup(doomed_repo, full=True)
        self._create_repository(self.REPO_ID, bucket_name=self.bucket.name)
        count = self._source_item_count()
        self._take_backup(self.REPO_ID, full=True)

        self._delete_restore_bucket(doomed)
        status, content = self.rest.perform_immediate_backup(doomed_repo)
        self._assert_not_done(f"Backup of deleted bucket '{doomed}'",
                              status, content, repo_id=doomed_repo)

        self.assertFalse(self._running_tasks(doomed_repo),
                         "A task is still listed as running on the "
                         "repository of the deleted bucket")
        self.assertEqual(len(self._get_backups(doomed_repo)), 1,
                         "The backup taken before the bucket was deleted "
                         "is no longer listed")
        self._take_backup(self.REPO_ID)
        self._restore_and_verify(self.REPO_ID, count)
        self._assert_no_backup_service_panic()
