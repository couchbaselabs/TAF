"""
Base class for the Backup Service functional tests.

The Backup Service runs on nodes with the "backup" service and drives
cbbackupmgr through plans, repositories and tasks. These tests talk to it
only through its REST API (cb_server_rest_util.backup), so they cover the
service's own behaviour: task scheduling and history, repository state,
leader changes, and what a repository looks like after a task was
interrupted.

Cluster layout comes from the conf entry, for example
    nodes_init=4,services_init=kv-kv-kv-backup

Archive storage follows the cbbackup_test param the other backup tests use:
    unset  a directory on the backup node. Only valid with one backup node.
    NFS    the directory CollectionBase creates for the test under the shared
           NFS mount, needed as soon as two backup nodes must see the same
           archive.
"""

import json
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from backup_utils.backup_utils import BackupLocation, BackupServiceUtil
from cb_constants import CbServer
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_tools.cbbackupmgr import CbBackupMgr
from collections_helper.collections_spec_constants import MetaCrudParams
from pytests.bucket_collections.collections_base import CollectionBase
from sdk_client3 import SDKClient
from shell_util.remote_connection import RemoteMachineShellConnection


class BackupServiceBase(CollectionBase):
    TASK_DONE = "done"
    TASK_FAILED = "failed"

    DEFAULT_PLANS = ("_hourly_backups", "_daily_backups")
    # REST and UI: "there can be at most 24 tasks in a plan"
    MAX_PLAN_TASKS = 24
    LOCAL_ARCHIVE_ROOT = "/data/backup_service_archives"
    BACKUP_SERVICE_LOG = \
        "/opt/couchbase/var/lib/couchbase/logs/backup_service.log"

    def setUp(self):
        super(BackupServiceBase, self).setUp()
        self.bucket = self.cluster.buckets[0]
        self.task_timeout = self.input.param("backup_task_timeout", 900)
        self.restore_bucket_size = self.input.param("restore_bucket_size",
                                                    256)
        self.created_plans = list()
        self.archive = None
        self.archive_root = None
        self.repo_archives = set()

        self.cluster_util.update_cluster_nodes_service_list(self.cluster)
        if not self.cluster.backup_nodes:
            self.fail("No node runs the backup service. Give one in "
                      "services_init, for example kv-kv-kv-backup")
        self.backup_util = BackupServiceUtil(self.cluster)
        self._wait_for_backup_service()
        self._panics_at_start = self._count_backup_service_panics()

        # A repository left by an earlier test would keep running its plan
        self._remove_all_repositories()
        self.archive = self._archive_location()
        self.archive_root = self.archive.path
        self.log.info(f"Backup service nodes: "
                      f"{[n.ip for n in self.cluster.backup_nodes]}, "
                      f"archive root: {self.archive_root}")

    def tearDown(self):
        try:
            self._refresh_backup_node()
            self._remove_all_repositories()
            for plan_name in self.created_plans:
                self.rest.delete_plan(plan_name)
            # The NFS location is the one CollectionBase made and removes
            if self.archive is not None \
                    and self.archive is not self.backup_location:
                self._on_backup_node(self.archive.cleanup)
        except Exception as e:
            self.log.error(f"Backup service cleanup failed: {e}")
        super(BackupServiceBase, self).tearDown()

    # ------------------------------------------------------------------
    # Service access
    # ------------------------------------------------------------------

    @property
    def rest(self):
        return self.backup_util.rest

    def _refresh_backup_node(self):
        """Re-read cluster membership and point the REST client at a backup
        node that is still in the cluster."""
        self.cluster_util.update_cluster_nodes_service_list(self.cluster)
        if not self.cluster.backup_nodes:
            self.fail("No backup service node is left in the cluster")
        self.backup_util.reset_cluster_node()

    def _wait_for_backup_service(self, timeout=300):
        """Wait until the service answers a plan listing."""
        end_time = time.time() + timeout
        content = None
        while time.time() < end_time:
            try:
                status, content = self.rest.get_plan_info()
                if status and isinstance(content, list):
                    return
            except Exception as e:
                content = str(e)
            self.sleep(5, "Waiting for the backup service to answer")
        self.fail(f"Backup service on {self.backup_util.server.ip} did not "
                  f"answer within {timeout}s. Last response: {content}")

    def _get_leader(self):
        """The backup node that leads the service, as a server object."""
        status, content = self.rest.get_leader_info()
        if not status or not isinstance(content, dict):
            self.fail(f"Could not read the backup service leader: {content}")
        host = str(content.get("host", ""))
        for node in self.cluster.backup_nodes:
            if node.ip == host or host.startswith(node.ip + ":"):
                return node
        self.fail(f"Leader '{host}' is not one of the backup nodes "
                  f"{[n.ip for n in self.cluster.backup_nodes]}")

    def _get_non_leader_backup_node(self):
        leader = self._get_leader()
        for node in self.cluster.backup_nodes:
            if node.ip != leader.ip:
                return node
        self.fail("The cluster has no backup node besides the leader")

    # ------------------------------------------------------------------
    # Archive storage
    # ------------------------------------------------------------------

    def _run_on_backup_node(self, command, node=None):
        shell = RemoteMachineShellConnection(node or self.backup_util.server)
        try:
            return shell.execute_command(command)
        finally:
            shell.disconnect()

    def _on_backup_node(self, action):
        """Call `action` with a shell on the backup node."""
        shell = RemoteMachineShellConnection(self.backup_util.server)
        try:
            return action(shell)
        finally:
            shell.disconnect()

    def _archive_location(self):
        """Where the repositories of this test keep their archives, as a
        BackupLocation."""
        if self.cbbackup_test == "NFS":
            # Created, shared with every server and removed by CollectionBase
            return self.backup_location
        if self.cbbackup_test is not None:
            self.fail(f"These tests keep their archives on a file system; "
                      f"cbbackup_test={self.cbbackup_test} is not supported")
        if len(self.cluster.backup_nodes) > 1:
            self.fail(f"A directory on one backup node cannot be shared by "
                      f"{len(self.cluster.backup_nodes)} backup nodes; use "
                      f"cbbackup_test=NFS")
        root = self.input.param("archive_dir", self.LOCAL_ARCHIVE_ROOT)
        location = BackupLocation(
            "single_node", f"{root}/backup_service_{uuid.uuid4().hex}",
            "Backup Service archive", log=self.log)
        self._on_backup_node(location.provision)
        return location

    def _archive_path(self, repo_id):
        """The archive directory of one repository. It is created on first
        use only: a second request for the same repository id must not wipe
        what the first one holds."""
        path = f"{self.archive_root}/{repo_id}"
        if path not in self.repo_archives:
            self._on_backup_node(BackupLocation(
                self.archive.mode, path, f"archive of '{repo_id}'",
                log=self.log).provision)
            self.repo_archives.add(path)
        return path

    # ------------------------------------------------------------------
    # Plans
    # ------------------------------------------------------------------

    @staticmethod
    def _far_future_task(name="not_due_during_test"):
        """A plan needs 1 to MAX_PLAN_TASKS tasks. This one is not due while a
        test runs, so only the one-off tasks a test triggers itself run
        against the repository. The time of day is set half a day away so a
        schedule anchored on it cannot fall inside the test either."""
        at_time = (datetime.now() + timedelta(hours=12)).strftime("%H:%M")
        return {"name": name,
                "task_type": "BACKUP",
                "schedule": {"job_type": "BACKUP",
                             "frequency": 4,
                             "period": "WEEKS",
                             "time": at_time,
                             "start_now": False}}

    @staticmethod
    def _minutes_task(name, minutes, task_type="BACKUP", full_backup=False):
        """A plan task that is due every `minutes` minutes, for the tests
        that let the service's own schedule run."""
        task = {"name": name,
                "task_type": task_type,
                "schedule": {"job_type": task_type,
                             "frequency": int(minutes),
                             "period": "MINUTES",
                             "start_now": False}}
        if task_type == "BACKUP" and full_backup:
            task["full_backup"] = True
        return task

    def _create_plan(self, plan_name, tasks=None, description=None,
                     services=None, expect_success=True):
        """expect_success=None leaves the outcome to the caller."""
        plan = {"tasks": tasks if tasks is not None
                else [self._far_future_task()]}
        if description is not None:
            plan["description"] = description
        if services is not None:
            plan["services"] = services
        status, content = self.rest.create_plan(plan_name, json.dumps(plan))
        if status:
            self.created_plans.append(plan_name)
        if expect_success is not None and status != expect_success:
            self.fail(f"Creating plan '{plan_name}' with {plan} "
                      f"{'failed' if expect_success else 'was accepted'}: "
                      f"{content}")
        return status, content

    def _get_plan_names(self):
        status, content = self.rest.get_plan_info()
        if not status or not isinstance(content, list):
            self.fail(f"Could not list plans: {content}")
        return [plan["name"] for plan in content]

    def _delete_plan(self, plan_name, expect_success=True):
        status, content = self.rest.delete_plan(plan_name)
        if status and plan_name in self.created_plans:
            self.created_plans.remove(plan_name)
        if status != expect_success:
            self.fail(f"Deleting plan '{plan_name}' "
                      f"{'failed' if expect_success else 'was accepted'}: "
                      f"{content}")
        return status, content

    # ------------------------------------------------------------------
    # Repositories
    # ------------------------------------------------------------------

    def _create_repository(self, repo_id, plan_name=None, archive=None,
                           bucket_name=None, expect_success=True):
        """Create an active repository. Without a plan name, a plan with no
        task due during the test is created for it."""
        if plan_name is None:
            plan_name = f"plan_{repo_id}"
            self._create_plan(plan_name)
        definition = {"plan": plan_name,
                      "archive": archive or self._archive_path(repo_id)}
        if bucket_name:
            definition["bucket_name"] = bucket_name
        status, content = self.rest.create_repository(repo_id, definition)
        if status != expect_success:
            self.fail(f"Creating repository '{repo_id}' with {definition} "
                      f"{'failed' if expect_success else 'was accepted'}: "
                      f"{content}")
        return definition["archive"]

    def _get_repository(self, repo_id, state="active"):
        status, content = self.rest.get_repository_information(state, repo_id)
        if not status or not isinstance(content, dict):
            self.fail(f"Could not read {state} repository '{repo_id}': "
                      f"{content}")
        return content

    def _get_repository_ids(self, state):
        status, content = self.rest.get_repository_information(state)
        if not status or not isinstance(content, list):
            self.fail(f"Could not list {state} repositories: {content}")
        return [repo["id"] for repo in content]

    def _get_backups(self, repo_id, state="active"):
        """The backups the service reports for a repository, oldest first."""
        status, content = self.rest.get_repository_information(
            state, repo_id, info=True)
        if not status or not isinstance(content, dict):
            self.fail(f"Could not read the backups of {state} repository "
                      f"'{repo_id}': {content}")
        return content.get("backups") or []

    def _remove_all_repositories(self):
        """Archive every active repository, then delete every archived and
        imported one together with its data."""
        self.backup_util.archive_all_repos()
        self.backup_util.delete_all_archive_repos(remove_repository=True)
        status, content = self.rest.get_repository_information("imported")
        if status and isinstance(content, list):
            for repo in content:
                # Deleting an imported repository never removes its data
                self.rest.delete_repository(repo["id"], repo_type="imported")

    # ------------------------------------------------------------------
    # Tasks
    # ------------------------------------------------------------------

    def _trigger_backup(self, repo_id, full=False):
        """Start a one-off backup. Returns (task name, None), or
        (None, response) when the service did not accept it."""
        status, content = self.rest.perform_immediate_backup(
            repo_id, full_backup="true" if full else "false")
        if status and isinstance(content, dict) and content.get("task_name"):
            return content["task_name"], None
        return None, content

    def _running_tasks(self, repo_id):
        """Names of the tasks the service lists as running right now."""
        repo = self._get_repository(repo_id)
        running = dict(repo.get("running_one_off") or {})
        running.update(repo.get("running_tasks") or {})
        return running

    def _task_run(self, repo_id, task_name, state="active"):
        """The task history entry of a task, or None while it has none."""
        status, content = self.rest.get_task_information(
            state, repo_id, task_history=True,
            task_subset_spec=f"taskName={task_name}")
        if status and isinstance(content, list):
            for run in content:
                if run.get("task_name") == task_name:
                    return run
        return None

    def _task_history(self, repo_id, state="active", **filters):
        """The task history of a repository, newest first as the service
        returns it. `filters` are the query parameters of the endpoint:
        offset, limit, first (a start time) and taskName."""
        query = "&".join(f"{key}={value}" for key, value in filters.items())
        status, content = self.rest.get_task_information(
            state, repo_id, task_history=True,
            task_subset_spec=query or None)
        if not status or not isinstance(content, list):
            self.fail(f"Could not read the task history of '{repo_id}' "
                      f"({query or 'no filter'}): {content}")
        return content

    def _backup_node_now(self):
        """The clock of the backup node. Schedules are compared against it
        and not against the clock of the machine running the test."""
        output, _ = self._run_on_backup_node("date -u +%s")
        text = " ".join(str(line) for line in (output or [])).strip()
        if not text.isdigit():
            self.fail(f"Could not read the clock of "
                      f"{self.backup_util.server.ip}: {output}")
        return datetime.fromtimestamp(int(text), tz=timezone.utc)

    def _next_run(self, repo_id, task_name):
        """When the service says a plan task runs next on a repository,
        or None if it lists none."""
        scheduled = self._get_repository(repo_id).get("scheduled") or {}
        entry = scheduled.get(task_name) or {}
        if not entry.get("next_run"):
            return None
        return self._parse_cbcontbk_timestamp(entry["next_run"])

    def _scheduled_runs(self, repo_id, task_name, started_after=None):
        """Task history entries of a plan task, oldest first. Every run of
        a plan task carries the task's name."""
        runs = [run for run in self._task_history(repo_id,
                                                  taskName=task_name)
                if run.get("task_name") == task_name]
        runs.sort(key=lambda run: self._parse_cbcontbk_timestamp(run["start"]))
        if started_after is not None:
            runs = [run for run in runs
                    if self._parse_cbcontbk_timestamp(run["start"]) > started_after]
        return runs

    def _wait_for_scheduled_runs(self, repo_id, task_name, count, timeout,
                                 started_after=None):
        """Wait until the plan task has `count` task history entries
        (only those started after `started_after`, when given)."""
        end_time = time.time() + timeout
        runs = []
        while time.time() < end_time:
            try:
                runs = self._scheduled_runs(repo_id, task_name,
                                            started_after)
            except Exception as e:
                self.log.warning(f"Reading the task history failed: {e}")
            if len(runs) >= count:
                return runs
            self.sleep(15, f"'{repo_id}': {len(runs)} of {count} runs of "
                           f"plan task '{task_name}' so far")
        self.fail(f"Plan task '{task_name}' on repository '{repo_id}' has "
                  f"{len(runs)} task history entries after {timeout}s, "
                  f"expected {count}")

    def _assert_regular_schedule(self, repo_id, runs, period_secs,
                                 tolerance_secs):
        """Consecutive runs of a plan task must start one period apart:
        a shorter gap is a duplicate run, a longer one a missed run."""
        starts = [self._parse_cbcontbk_timestamp(run["start"]) for run in runs]
        problems = []
        for earlier, later in zip(starts, starts[1:]):
            gap = (later - earlier).total_seconds()
            if gap < period_secs - tolerance_secs:
                problems.append(f"runs at {earlier} and {later} are only "
                                f"{gap:.0f}s apart (duplicate)")
            elif gap > period_secs + tolerance_secs:
                problems.append(f"no run between {earlier} and {later}, "
                                f"{gap:.0f}s apart (missed)")
        if problems:
            self.fail(f"Plan task schedule on '{repo_id}' is not one run "
                      f"every {period_secs}s (tolerance {tolerance_secs}s): "
                      f"{problems}")

    def _wait_for_task(self, repo_id, task_name, timeout=None,
                       state="active", fail_on_timeout=True):
        """Wait until a task shows up in the task history, which is where
        the service puts it once it is no longer running. Returns its
        history entry, or None on timeout when fail_on_timeout is False.

        REST errors are tolerated on the way: the tests that use this kill
        and move the very nodes that serve the API."""
        timeout = timeout or self.task_timeout
        end_time = time.time() + timeout
        last_error = None
        while time.time() < end_time:
            try:
                run = self._task_run(repo_id, task_name, state)
                if run is not None:
                    self.log.info(
                        f"Task '{task_name}' on '{repo_id}' ended with "
                        f"status '{run.get('status')}'"
                        + (f", error: {run.get('error')}"
                           if run.get("error") else ""))
                    return run
                last_error = None
            except Exception as e:
                last_error = e
                self.log.warning(f"Reading the task history failed: {e}")
            self.sleep(5, f"Waiting for task '{task_name}' on '{repo_id}'")
        if fail_on_timeout:
            self.fail(f"Task '{task_name}' on repository '{repo_id}' has no "
                      f"task history entry after {timeout}s"
                      + (f". Last error: {last_error}" if last_error else ""))
        return None

    def _take_backup(self, repo_id, full=False, timeout=None):
        """One-off backup that must end with status done. Returns its task
        history entry."""
        task_name, response = self._trigger_backup(repo_id, full)
        if task_name is None:
            self.fail(f"The service did not accept a one-off "
                      f"{'full' if full else 'incremental'} backup on "
                      f"'{repo_id}': {response}")
        run = self._wait_for_task(repo_id, task_name, timeout)
        self._assert_task_done(run, repo_id)
        return run

    def _assert_task_done(self, run, repo_id):
        if run.get("status") != self.TASK_DONE:
            self.fail(f"Task '{run.get('task_name')}' "
                      f"({run.get('type')}) on repository '{repo_id}' ended "
                      f"with status '{run.get('status')}', expected "
                      f"'{self.TASK_DONE}'. Error: {run.get('error')}. "
                      f"Node runs: {run.get('node_runs')}")

    def _take_merge(self, repo_id, start, end, timeout=None):
        """One-off merge of the backups from `start` to `end` (backup
        names), which must end with status done."""
        status, content = self.rest.perform_immediate_merge(
            repo_id, json.dumps({"start": start, "end": end}))
        if not status or not isinstance(content, dict) \
                or not content.get("task_name"):
            self.fail(f"The service did not accept a merge of {start} to "
                      f"{end} on '{repo_id}': {content}")
        run = self._wait_for_task(repo_id, content["task_name"], timeout)
        self._assert_task_done(run, repo_id)
        return run

    # ------------------------------------------------------------------
    # Restore
    # ------------------------------------------------------------------

    def _restore_target(self):
        """Where the service's cbbackupmgr restores to. The plain port is
        used unless the cluster refuses it: over TLS the restore verifies
        the node certificate, which the test clusters sign themselves."""
        master = self.cluster.master
        if self.enforce_tls:
            return f"https://{master.ip}:{CbServer.ssl_port}"
        return f"{master.ip}:{CbServer.port}"

    def _trigger_restore(self, repo_id, state="active", **options):
        """Start a one-off restore into this cluster. `options` are fields
        of the restore request (map_data, start, end, include_data, ...).
        Returns (task name, None) or (None, response)."""
        master = self.cluster.master
        spec = {"target": self._restore_target(),
                "user": master.rest_username,
                "password": master.rest_password}
        spec.update(options)
        status, content = self.rest.restore_data(
            repo_id, json.dumps(spec), repo_type=state)
        if status and isinstance(content, dict) and content.get("task_name"):
            return content["task_name"], None
        return None, content

    def _delete_restore_bucket(self, bucket_name):
        bucket_obj = self.bucket_util.get_bucket_obj(
            self.cluster.buckets, bucket_name)
        if bucket_obj:
            self.bucket_util.delete_bucket(self.cluster, bucket_obj)

    def _source_item_count(self):
        """Item count of the test's main bucket, read from the data nodes
        once everything is persisted. The count the cluster manager
        reports lags behind by a few seconds, which is enough to miss the
        documents a test has just written."""
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        previous = None
        for _ in range(12):
            current = sum(sum(collections.values()) for collections
                          in self._collection_item_counts().values())
            if current == previous:
                return current
            previous = current
            self.sleep(5, f"Bucket '{self.bucket.name}' holds {current} "
                          f"items; reading again to confirm")
        self.fail(f"The item count of bucket '{self.bucket.name}' keeps "
                  f"changing although nothing is being written; last "
                  f"read {previous}")

    def _restore_and_verify(self, repo_id, expected_count, state="active",
                            source_bucket=None, **options):
        """Restore the repository into a new empty bucket through the
        service and compare the item count. `options` can narrow the
        restore (start, end, include_data, ...). `source_bucket` names the
        backed up bucket to restore, the test's main bucket by default."""
        restore_bucket = f"restore_{uuid.uuid4().hex[:8]}"
        self._create_restore_bucket(
            restore_bucket, ram_quota=self.restore_bucket_size)
        try:
            task_name, response = self._trigger_restore(
                repo_id, state=state,
                map_data=f"{source_bucket or self.bucket.name}"
                         f"={restore_bucket}", **options)
            if task_name is None:
                self.fail(f"The service did not accept a restore from "
                          f"{state} repository '{repo_id}': {response}")
            run = self._wait_for_task(repo_id, task_name, state=state)
            self._assert_task_done(run, repo_id)
            self._verify_doc_count(expected_count, restore_bucket)
            self.log.info(f"Restore from '{repo_id}' verified: "
                          f"{expected_count} items")
        finally:
            self._delete_restore_bucket(restore_bucket)

    def _delete_bucket_by_name(self, bucket_name):
        """Delete a bucket the framework does not track, for example one
        the service created during a restore."""
        status, content = BucketRestApi(self.cluster.master).delete_bucket(
            bucket_name)
        if not status:
            self.log.warning(f"Deleting bucket '{bucket_name}' failed: "
                             f"{content}")
        return status

    def _collection_item_counts(self, bucket=None):
        """Item count per collection, as {scope: {collection: items}},
        without the _system scope."""
        data = self.bucket_util.get_doc_count_per_collection(
            self.cluster, bucket or self.bucket)
        counts = dict()
        for scope_name, collections in data.items():
            if not isinstance(collections, dict) \
                    or scope_name == CbServer.system_scope:
                continue
            counts[scope_name] = {
                name: int(stats["items"])
                for name, stats in collections.items()
                if isinstance(stats, dict) and "items" in stats}
        return counts

    def _write_docs(self, key_prefix, count, bucket=None,
                    scope=CbServer.default_scope,
                    collection=CbServer.default_collection):
        """Create `count` small documents with keys <key_prefix><n> in one
        collection, for the tests that need documents they can tell apart
        from the spec load."""
        client = SDKClient(self.cluster, bucket or self.bucket)
        try:
            client.select_collection(scope, collection)
            for index in range(count):
                key = f"{key_prefix}{index}"
                result = client.crud("create", key, {"index": index})
                if not result.get("status"):
                    self.fail(f"Could not create document '{key}': "
                              f"{result}")
        finally:
            client.close()

    # ------------------------------------------------------------------
    # Cross checks
    # ------------------------------------------------------------------

    def _cbbackupmgr_info(self, repo_id, state="active"):
        """What `cbbackupmgr info` itself prints for the archive behind a
        service repository."""
        repo = self._get_repository(repo_id, state)
        shell = RemoteMachineShellConnection(self.backup_util.server)
        try:
            output, error = CbBackupMgr(shell).info(
                repo["archive"], repo["repo"])
        finally:
            shell.disconnect()
        if error or not output:
            self.fail(f"cbbackupmgr info failed for archive "
                      f"{repo['archive']} repo {repo['repo']}: "
                      f"{error or 'no output'}")
        return "\n".join(str(line) for line in output)

    def _assert_backups_match_cbbackupmgr(self, repo_id, state="active",
                                          all_complete=True):
        """Every backup the service reports must be one cbbackupmgr lists
        for the same archive, and must be complete. all_complete=False
        drops the second check, for repositories where a backup was
        interrupted on purpose."""
        backups = self._get_backups(repo_id, state)
        listing = self._cbbackupmgr_info(repo_id, state)
        for backup in backups:
            if all_complete and not backup.get("complete"):
                self.fail(f"Repository '{repo_id}' reports backup "
                          f"{backup.get('date')} as not complete")
            if str(backup.get("date")) not in listing:
                self.fail(f"Backup {backup.get('date')} is reported by the "
                          f"service for '{repo_id}' but not listed by "
                          f"cbbackupmgr: {listing}")
        return backups

    def _assert_repository_healthy(self, repo_id):
        repo = self._get_repository(repo_id)
        health = repo.get("health") or {}
        if health.get("healthy") is False:
            self.fail(f"Repository '{repo_id}' is reported unhealthy: "
                      f"{health}")

    def _count_backup_service_panics(self):
        total = 0
        for node in self.cluster.backup_nodes:
            output, _ = self._run_on_backup_node(
                f"grep -c 'panic:' {self.BACKUP_SERVICE_LOG} 2>/dev/null "
                f"|| true", node=node)
            try:
                total += int((output or ["0"])[0].strip() or 0)
            except ValueError:
                pass
        return total

    def _assert_no_backup_service_panic(self):
        self.cluster_util.update_cluster_nodes_service_list(self.cluster)
        panics = self._count_backup_service_panics()
        if panics > self._panics_at_start:
            self.fail(f"{panics - self._panics_at_start} new 'panic:' "
                      f"line(s) in {self.BACKUP_SERVICE_LOG} on the backup "
                      f"nodes during this test")

    # ------------------------------------------------------------------
    # Doc load
    # ------------------------------------------------------------------

    def _start_async_load(self, create_percent=None, update_percent=None,
                          delete_percent=None):
        """Start the spec doc load without waiting for it, so a cluster
        operation or a backup can run while documents are being written.

        The initial_load spec creates 100% of the existing documents again,
        so every load doubles the bucket. The percentages override what the
        spec does per collection, for tests that load many times or want
        updates and deletes in the mix."""
        doc_loading_spec = self.bucket_util.get_crud_template_from_package(
            self.data_spec_name)
        CollectionBase.over_ride_doc_loading_template_params(
            self, doc_loading_spec)
        CollectionBase.set_retry_exceptions(
            doc_loading_spec, self.durability_level)
        doc_crud = MetaCrudParams.DocCrud
        for key, percent in (
                (doc_crud.CREATE_PERCENTAGE_PER_COLLECTION, create_percent),
                (doc_crud.UPDATE_PERCENTAGE_PER_COLLECTION, update_percent),
                (doc_crud.DELETE_PERCENTAGE_PER_COLLECTION, delete_percent)):
            if percent is not None:
                doc_loading_spec["doc_crud"][key] = percent
        return self.bucket_util.run_scenario_from_spec(
            self.task, self.cluster, self.cluster.buckets, doc_loading_spec,
            mutation_num=0, async_load=True, validate_task=False,
            batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            load_using=self.load_docs_using)

    def _wait_for_async_load(self, load_task):
        """Wait for a load started by _start_async_load."""
        self.task.jython_task_manager.get_task_result(load_task)
        self._finish_async_load(load_task)

    def _watch_async_load(self, load_task):
        """Wait for the load in a thread and return the thread, for callers
        that keep working until the load is over. A load task does not
        report completion on its own, and its result can be fetched only
        once, so the caller must follow up with thread.join() and
        _finish_async_load(), not _wait_for_async_load()."""
        thread = threading.Thread(
            target=self.task.jython_task_manager.get_task_result,
            args=(load_task,), name="backup_service_load_watch")
        thread.start()
        return thread

    def _finish_async_load(self, load_task):
        """Bring the doc bookkeeping up to date after a load has ended.

        Operations that still fail after the retry are logged, not treated
        as a test failure: the restore checks compare against the item
        count read from the bucket itself, never against what the loader
        planned to write."""
        self.bucket_util.validate_doc_loading_results(self.cluster, load_task)
        if load_task.result is False:
            self.log.warning(
                "The doc load still has failed operations after retry; "
                "continuing with the item count the bucket actually holds")
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)

    def _load_and_wait(self, create_percent=None):
        self._wait_for_async_load(self._start_async_load(create_percent))
        return self._source_item_count()
