import json
import os
import time
import uuid

import requests
from cb_constants import CbServer
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from shell_util.remote_connection import RemoteMachineShellConnection

from couchbase_utils.backup_utils.backup_utils import BackupMgrUtil, \
    BackupServiceUtil
from couchbase_utils.security_utils.ipc_analytics_utils import \
    IPCAnalyticsUtils
from pytests.bucket_collections.collections_base import CollectionBase
from pytests.security.ipc_base import IPCBase


class IPCBackupRestoreBase(IPCBase, CollectionBase):
    """
    Internal identity password check under mTLS for backup and restore: the
    Backup Service REST API, its one-off tasks, and cbbackupmgr.

    IPCBase owns the setting, the certificates, clientCertAuth,
    node-to-node encryption and the teardown of all of it. CollectionBase
    is the backup_restore convention and creates the source bucket. Both
    derive from basetestcase.ClusterSetup (CollectionBase through its other
    bases as well), and every setUp/tearDown in the MRO is reached once
    through super().

    What the setting means for backup, as observed on 8.5.0:

      * Backup Service REST (18097): a certificate carrying the internal
        SAN, presented alone, answers 401 "Authentication Failure." with
        the setting on and full access as @internal with it off.
      * cbbackupmgr: the same certificate alone fails at client bootstrap
        with the setting on. With it off, it gets past the REST bootstrap
        as @internal and only fails later at KV, so the cert-alone case
        does not give a clean "before" picture. The cert-plus-credentials
        case does: with the setting off the certificate overrides the
        credentials, so a data_backup user can reach /api/v1/backup; with
        it on the credentials decide and the same user is refused.
      * Backup Service tasks: the cbbackupmgr the service spawns presents
        the node's internal certificate only when node-to-node encryption
        is on and clientCertAuth is 'hybrid' or 'mandatory'. Its REST
        calls then run as @internal with the setting off and as @backup
        with it on. With node-to-node encryption off, or clientCertAuth
        'enable', it uses the plain ports and the setting changes nothing,
        so task tests must run with encryption on.
    """

    # The cluster manager's proxy to the Backup Service on a backup node.
    BACKUP_PROXY_PATH = "/_p/backup/api/v1/cluster/self"
    MGMT_HTTP_PORT = 8091

    BACKUP_SERVICE_PORT = CbServer.ssl_backup_port  # 18097
    # ns_server's access logs; requests from internal users land in the
    # second one.
    ACCESS_LOGS = ("http_access.log", "http_access_internal.log")
    # How the cbbackupmgr a Backup Service task spawns names itself.
    CBM_USER_AGENT = "cbbackupmgr-"
    BACKUP_SERVICE_USER = "@backup"
    # The Backup Service's own audit event for a request it refuses. A
    # refusal on its port is audited with this, not with the cluster
    # manager's authentication-failure event.
    BACKUP_ACCESS_DENIED_AUDIT_ID = 45074
    INTERNAL_USER = "@internal"

    # cbbackupmgr's error when the cluster refuses the REST bootstrap. Seen
    # for a certificate alone and for a wrong password when the setting is
    # on. A failed TLS handshake produces the same text, so a test that
    # asserts it must also show the same certificate completing a handshake
    # (the cert-plus-credentials steps do).
    CBM_BOOTSTRAP_AUTH_ERROR = "failed to bootstrap client"
    # cbbackupmgr's error when an account authenticates but lacks a
    # permission a REST endpoint asks for, such as the cluster-level
    # /api/v1/backup or /pools/default/externalCatalogs. The wording
    # differs between builds.
    CBM_PERMISSION_ERROR = ("authentication error executing 'GET' request",
                            "permission error executing 'GET' request")
    # cbbackupmgr's error when the account gets through the REST checks but
    # the data service refuses it. Which of the two an under-privileged
    # account hits depends on the role and the build.
    CBM_KV_AUTH_ERROR = "authentication failure"

    TEST_PASSWORD = "Couchbase@1234"

    def setUp(self):
        super().setUp()

        if not self.cluster.backup_nodes:
            self.fail(
                "IPC backup/restore tests need a Backup Service node: add "
                "'backup' to services_init."
            )
        self.backup_node = self.cluster.backup_nodes[0]
        self.source_bucket = self.cluster.buckets[0].name
        self.admin_auth = (self.cluster.master.rest_username,
                           self.cluster.master.rest_password)
        self.cluster_host_tls = (f"https://{self.cluster.master.ip}:"
                                 f"{self.MGMT_SSL_PORT}")
        self.backup_task_timeout = self.input.param("backup_task_timeout",
                                                    600)
        self.load_items = self.input.param("load_items", 5000)
        # Size of the load behind a backup that has to outlast a rotation or
        # a toggle. Doubled on each retry until the two really overlap.
        self.overlap_items = self.input.param("overlap_items", 100000)
        self.overlap_doc_size = self.input.param("overlap_doc_size", 2048)

        # Everything below is torn down in tearDown, before IPCBase's own
        # cleanup and CollectionBase's bucket deletion.
        self._backup_mgrs = []
        self._archive_dirs = []
        self._remote_files = []
        self._service_repos = []
        self._service_plans = []
        self._extra_buckets = []
        self._original_kv_quota = None

        # The framework's own REST clients, pointed at the plain ports.
        # Fixture work must not depend on the authentication path under
        # test, and their default (HTTPS without a client certificate) is
        # refused while clientCertAuth is 'mandatory'.
        self.backup_util = BackupServiceUtil(self.cluster, self.backup_node)
        self.backup_rest = self._over_plain_http(self.backup_util.rest)
        self.bucket_rest = self._over_plain_http(
            BucketRestApi(self.cluster.master))
        self.cluster_http = self._over_plain_http(
            ClusterRestAPI(self.cluster.master))

        self._load_docs(self.source_bucket, self.load_items, prefix="base")

    def tearDown(self):
        # clientCertAuth off first, over plain HTTP: left 'mandatory' it
        # refuses the framework REST that IPCBase uses to turn node-to-node
        # encryption back off. The rest uses plain HTTP or SSH, so it works
        # whatever state a failed test left behind.
        for step in (self._disable_client_cert_auth,
                     self._cleanup_service_repos,
                     self._cleanup_service_plans,
                     self._cleanup_extra_buckets,
                     self._restore_kv_quota,
                     self._cleanup_remote_paths,
                     self._disconnect_backup_mgrs):
            try:
                step()
            except Exception as exc:
                self.log.warning(f"{step.__name__} failed: {exc}")
        super().tearDown()

    # -- Cluster fixtures ----------------------------------------------------

    def _over_plain_http(self, rest):
        """Point one of the framework's REST clients at the plain
        management and Backup Service ports of its node."""
        rest.base_url = f"http://{rest.ip}:{self.MGMT_HTTP_PORT}"
        rest.backup_url = f"http://{rest.ip}:{CbServer.backup_port}"
        return rest

    def ensure_n2n_level(self, level):
        """
        Node-to-node encryption at `level` ('off', 'control', 'all').

        Call it before clientCertAuth goes to 'mandatory': the change goes
        through the framework's REST. The Backup Service restarts its
        listeners on a change, so wait for it to answer again.
        """
        if self.internode_tls_level() != level:
            self.set_n2n_encryption(
                self.cluster.servers[:self.nodes_init], level)
        current = self.internode_tls_level()
        self.assertEqual(current, level,
                         f"Node-to-node encryption is {current}, need "
                         f"{level}")
        self.wait_for_backup_service()
        self.log.info(f"Node-to-node encryption: {level}")

    def wait_for_backup_service(self, timeout=180):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                status, last = self.backup_rest.get_plan_info()
                if status:
                    return
            except Exception as exc:
                last = exc
            time.sleep(3)
        self.fail(f"Backup Service on {self.backup_node.ip} not answering "
                  f"after {timeout}s: {last}")

    def set_client_cert_auth(self, state):
        """clientCertAuth to `state`, waiting out the listener reload when
        it is 'mandatory'."""
        self._set_client_cert_auth_http(state)
        if state == "mandatory":
            self.wait_for_mandatory()
        self.log.info(f"clientCertAuth={state}")

    def audit_summary_since(self, baselines):
        """{(id, name): count} of every audit event written on any node
        after `baselines` ({ip: audit log line count})."""
        summary = {}
        for node in self.cluster.servers[:self.nodes_init]:
            shell = RemoteMachineShellConnection(node)
            try:
                out, _ = shell.execute_command(
                    f"tail -n +{baselines[node.ip] + 1} "
                    f"{self.AUDIT_LOG_PATH} 2>/dev/null || true")
            finally:
                shell.disconnect()
            for line in out or []:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                key = (event.get("id"), event.get("name"))
                summary[key] = summary.get(key, 0) + 1
        return summary

    def wait_for_refusal_audit(self, baselines, what, event_ids=None,
                               timeout=60):
        """
        Wait for an audit event with one of `event_ids` (default the
        cluster manager's authentication failure) written on any node after
        `baselines` ({ip: audit log line count}). Returns the events. On a
        timeout the failure lists what was audited instead.
        """
        event_ids = event_ids or (self.AUTH_FAILURE_AUDIT_ID,)
        nodes = self.cluster.servers[:self.nodes_init]
        deadline = time.time() + timeout
        while True:
            events = []
            for node in nodes:
                for event_id in event_ids:
                    events += self.audit_events_since(
                        node, baselines[node.ip], event_id)
            if events:
                return events
            if time.time() > deadline:
                self.fail(f"No audit event {event_ids} for {what} within "
                          f"{timeout}s. Audited since the request: "
                          f"{self.audit_summary_since(baselines)}")
            time.sleep(3)

    # -- Who the Backup Service's cbbackupmgr ran as --------------------------

    def access_log_baselines(self):
        """{ip: {file: line count}} of the access logs on every node, so a
        later scan only sees requests made after this point."""
        return {node.ip: self.log_baselines(node, self.ACCESS_LOGS)
                for node in self.cluster.servers[:self.nodes_init]}

    def cbbackupmgr_rest_users(self, baselines):
        """
        The identities ns_server logged for REST requests whose user agent
        is cbbackupmgr, on every node, since `baselines`. This is the proof
        of which path a Backup Service task authenticated on. A log rotated
        or created since the baseline is read from its start.
        """
        users = set()
        for node in self.cluster.servers[:self.nodes_init]:
            scan = " ".join(
                f"[ -f '{name}' ] && {{ "
                f"n={baselines[node.ip].get(name, 0)}; "
                f"[ $(wc -l < '{name}') -lt $n ] && n=0; "
                f"tail -n +$((n+1)) '{name}' | "
                f"grep -F -- '{self.CBM_USER_AGENT}' | "
                f"awk '{{print $3}}'; }};"
                for name in self.ACCESS_LOGS)
            shell = RemoteMachineShellConnection(node)
            try:
                out, _ = shell.execute_command(
                    f"cd {self.LOG_DIR} && {{ {scan} true; }} | sort -u")
            finally:
                shell.disconnect()
            users.update(line.strip() for line in out or []
                         if line.strip())
        return users

    # -- Buckets, quota and documents ----------------------------------------

    RESTORE_BUCKET_QUOTA_MB = 256

    def bucket_item_count(self, bucket):
        return IPCAnalyticsUtils.bucket_item_count(self.cluster.master,
                                                   bucket)

    def wait_for_item_count(self, bucket, expected, timeout=180):
        deadline = time.time() + timeout
        count = None
        while time.time() < deadline:
            count = self.bucket_item_count(bucket)
            if count == expected:
                return count
            time.sleep(3)
        return count

    def create_restore_bucket(self, label):
        """An empty bucket to restore into, removed in tearDown."""
        name = f"ipc_{label}_{uuid.uuid4().hex[:6]}"
        self._ensure_kv_quota_headroom(self.RESTORE_BUCKET_QUOTA_MB)
        status, response = self.bucket_rest.create_bucket({
            "name": name, "bucketType": "couchbase",
            "ramQuota": self.RESTORE_BUCKET_QUOTA_MB,
            "replicaNumber": 0, "storageBackend": "magma",
            "flushEnabled": 0})
        if not status:
            self.fail(f"Could not create bucket {name}: "
                      f"{response.status_code} {response.text}")
        self._extra_buckets.append(name)
        deadline = time.time() + 120
        while time.time() < deadline:
            status, info = self.bucket_rest.get_bucket_info(name)
            if status and all(n.get("status") == "healthy"
                              for n in info.get("nodes", [])):
                return name
            time.sleep(2)
        self.fail(f"Bucket {name} did not become healthy in 120s")

    def _ensure_kv_quota_headroom(self, needed_mb):
        """
        Raise the KV memory quota if it cannot fit another `needed_mb`
        bucket. The framework sizes the quota to the buckets it creates, so
        a restore target has nowhere to go otherwise. The original quota is
        put back in tearDown, once the restore buckets are gone.
        """
        status, pool = self.cluster_http.cluster_details()
        if not status:
            self.fail(f"GET /pools/default failed: {pool}")
        quota_mb = pool["memoryQuota"]
        used_mb = pool["storageTotals"]["ram"]["quotaUsedPerNode"] // 2**20
        if quota_mb - used_mb >= needed_mb:
            return
        new_quota = used_mb + needed_mb
        status, content = self.cluster_http.configure_memory(
            {"memoryQuota": new_quota})
        if not status:
            self.fail(f"Could not raise the KV quota from {quota_mb} to "
                      f"{new_quota} MB for a restore bucket: {content}")
        if self._original_kv_quota is None:
            self._original_kv_quota = quota_mb
        self.log.info(f"KV quota raised {quota_mb} -> {new_quota} MB")

    def _restore_kv_quota(self):
        if self._original_kv_quota is None:
            return
        status, content = self.cluster_http.configure_memory(
            {"memoryQuota": self._original_kv_quota})
        if not status:
            self.log.warning(f"Could not restore the KV quota to "
                             f"{self._original_kv_quota} MB: {content}")
        self._original_kv_quota = None

    def _cleanup_extra_buckets(self):
        for name in self._extra_buckets:
            self.bucket_rest.delete_bucket(name)
        self._extra_buckets = []

    def _load_docs(self, bucket, count, prefix, doc_size=None):
        """
        IPCBase.load_docs, then wait until the bucket holds `count` more
        items. Returns the bucket's item count afterwards.

        Not the framework's SDK loaders: with HTTPS on they connect over TLS
        without a client certificate, which clientCertAuth=mandatory
        refuses.
        """
        if count <= 0:
            return self.bucket_item_count(bucket)
        before = self.bucket_item_count(bucket)
        self.load_docs(bucket, int(count), prefix=f"{prefix}_",
                       doc_size=doc_size)
        after = self.wait_for_item_count(bucket, before + count,
                                         timeout=180 + count // 500)
        if after != before + count:
            self.fail(f"cbworkloadgen loaded {after - before} of {count} "
                      f"docs into {bucket}")
        return after

    # -- Backup Service over TLS (the surface under test) --------------------

    def backup_service_tls(self, method, path, cert, auth=None, server=None,
                           body=None):
        """
        IPCBase.mtls_request against /api/v1<path> on the Backup Service's
        TLS port, the surface under test. cert is a (cert_path, key_path)
        tuple; leave auth None to present the certificate alone. `body` is
        sent as JSON.
        """
        data = headers = None
        if body is not None:
            data = json.dumps(body)
            headers = {"Content-Type": "application/json"}
        return self.mtls_request(
            cert[0], cert[1], path=f"/api/v1{path}",
            server=server or self.backup_node,
            port=self.BACKUP_SERVICE_PORT, auth=auth, method=method,
            data=data, headers=headers)

    def wait_for_backup_service_status(self, method, path, expected,
                                       cert=None, auth=None, server=None,
                                       timeout=60, **kwargs):
        """
        Poll until the Backup Service answers `expected`.

        cbbs is a separate process from ns_server and learns about a
        setting or clientCertAuth change through cbauth, so its view lags
        the REST call that made the change. Returns the last response, or
        None if every attempt failed below HTTP; callers assert on it.
        """
        deadline = time.time() + timeout
        resp = None
        while True:
            try:
                resp = self.backup_service_tls(method, path, cert=cert,
                                               auth=auth, server=server,
                                               **kwargs)
                if resp.status_code == expected:
                    return resp
            except requests.exceptions.RequestException as exc:
                self.log.info(f"Backup Service TLS error while waiting: "
                              f"{exc}")
            if time.time() > deadline:
                return resp
            time.sleep(2)

    def assert_backup_service_status(self, expected, what, method="GET",
                                     path="/cluster/self", **kwargs):
        """wait_for_backup_service_status, failing unless the Backup
        Service really ended up answering `expected`."""
        resp = self.wait_for_backup_service_status(method, path, expected,
                                                   **kwargs)
        if resp is None:
            self.fail(f"{what}: {method} {path} never got an HTTP response; "
                      f"expected {expected}")
        self.assertEqual(
            resp.status_code, expected,
            f"{what}: {method} {path} expected {expected}, got "
            f"{resp.status_code}: {resp.text[:300]}")
        return resp

    def assert_backup_service_refuses_cert_alone(self, cert, server=None,
                                                 what="certificate alone"):
        """
        The Backup Service must answer 401 to a certificate presented with
        no credentials, on reads and on a write, and the write must change
        nothing.

        A TLS-layer refusal is a failure here: the certificate is meant to
        stay valid for the connection and stop conferring identity, so a
        handshake error would mean the behaviour under test never ran.
        """
        server = server or self.backup_node
        for path in ("/cluster/self", "/plan",
                     "/cluster/self/repository/active"):
            resp = self.assert_backup_service_status(
                401, f"{what} on {server.ip} with {self.IPC_SETTING} on",
                path=path, cert=cert, server=server)
            self.assert_no_internal_identity_leak(resp, what)

        plan = f"ipc_forbidden_{uuid.uuid4().hex[:6]}"
        resp = self.backup_service_tls(
            "POST", f"/plan/{plan}", cert=cert, server=server,
            body=self.plan_body(plan))
        self.assertEqual(
            resp.status_code, 401,
            f"{what}: POST /plan on {server.ip} must be 401, got "
            f"{resp.status_code}: {resp.text[:300]}")
        if self.plan_exists(plan):
            self._service_plans.append(plan)
            self.fail(f"{what}: refused POST /plan still created plan "
                      f"{plan}")

    def assert_no_internal_identity_leak(self, resp, what):
        body = resp.text.lower()
        for token in ("@internal", self.INTERNAL_CERT_DOMAIN):
            self.assertNotIn(
                token, body,
                f"{what}: refusal body leaks '{token}': {resp.text[:300]}")

    # -- Backup Service plans, repositories and tasks ------------------------

    @staticmethod
    def plan_body(name, services=("data",)):
        return {
            "name": name,
            "description": "IPC backup test plan",
            "services": list(services),
            "tasks": [{
                "name": "ipc_hourly",
                "task_type": "BACKUP",
                # Hourly so the schedule never fires during a test; every
                # backup the tests check is a one-off they trigger.
                "schedule": {"job_type": "BACKUP", "frequency": 1,
                             "period": "HOURS"},
            }],
        }

    def plan_exists(self, name):
        status, _ = self.backup_rest.get_plan_info(name)
        return status

    def create_service_plan(self, label):
        name = f"ipc_{label}_{uuid.uuid4().hex[:6]}"
        status, content = self.backup_rest.create_plan(
            name, json.dumps(self.plan_body(name)))
        if not status:
            self.fail(f"Could not create plan {name}: {content}")
        self._service_plans.append(name)
        return name

    def create_service_repo(self, label, plan=None):
        """
        A Backup Service repository with a local archive on the backup node.

        A local archive only works with a single Backup Service node -- with
        two, repository creation asks the other node to verify the path and
        fails. The confs therefore run exactly one 'backup' node.
        """
        if len(self.cluster.backup_nodes) != 1:
            self.fail(
                f"Backup Service tasks here need exactly one 'backup' node "
                f"for a local archive; the cluster has "
                f"{[n.ip for n in self.cluster.backup_nodes]}. A master that "
                f"was already provisioned keeps its old services unless the "
                f"run passes skip_cluster_reset=False.")
        plan = plan or self.create_service_plan(label)
        name = f"ipc_{label}_{uuid.uuid4().hex[:6]}"
        archive = self.new_archive_dir(f"svc_{label}", owner="couchbase")
        status, content = self.backup_rest.create_repository(name, {
            "plan": plan, "archive": archive,
            "bucket_name": self.source_bucket})
        if not status:
            self.fail(f"Could not create repository {name}: {content}")
        self._service_repos.append(name)
        return name

    def start_service_backup(self, repo, full_backup):
        status, content = self.backup_rest.perform_immediate_backup(
            repo, full_backup)
        if not status:
            self.fail(f"Backup trigger on {repo} failed: {content}")
        return content["task_name"]

    def start_service_restore(self, repo, target_bucket, over_tls=False):
        """
        Restore `repo` into `target_bucket` with admin credentials. The
        Backup Service requires explicit credentials for a restore target;
        a restore with none is refused before it starts, whatever the
        setting.

        The default target is the plain management port on the backup node
        itself. No certificate is involved there, so that restore is a
        functional check that says nothing about the setting. over_tls
        targets the master's TLS port instead. The service presents no
        client certificate to an explicit target: on 8.5.0 that restore
        fails at client bootstrap under clientCertAuth=mandatory, so use
        it under 'hybrid' only.
        """
        if over_tls:
            target = f"https://{self.cluster.master.ip}:{self.MGMT_SSL_PORT}"
        else:
            target = f"127.0.0.1:{self.MGMT_HTTP_PORT}"
        status, content = self.backup_rest.restore_data(repo, json.dumps({
            "target": target,
            "user": self.admin_auth[0],
            "password": self.admin_auth[1],
            "map_data": f"{self.source_bucket}={target_bucket}",
        }))
        if not status:
            self.fail(f"Restore trigger on {repo} to {target} failed: "
                      f"{content}")
        return content["task_name"]

    def service_task_history(self, repo, task_name):
        """The task's taskHistory entry once it has ended, else None."""
        status, history = self.backup_rest.get_task_information(
            "active", repo, task_history=True,
            task_subset_spec=f"taskName={task_name}")
        if status and isinstance(history, list) and history \
                and history[0].get("status") in ("done", "failed"):
            return history[0]
        return None

    def is_service_task_running(self, repo, task_name):
        """True while the repository lists the task as running."""
        status, body = self.backup_rest.get_repository_information(
            "active", repo)
        if not status:
            self.fail(f"Could not read repository {repo}: {body}")
        running = dict(body.get("running_one_off") or {})
        running.update(body.get("running_tasks") or {})
        return task_name in running

    def wait_for_service_task_running(self, repo, task_name, timeout=60):
        """True once the task is listed as running; False if it ended (or
        `timeout` passed) without ever being seen running."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.is_service_task_running(repo, task_name):
                return True
            if self.service_task_history(repo, task_name):
                return False
            time.sleep(0.5)
        return False

    def wait_for_service_task(self, repo, task_name, timeout=None):
        """
        Wait for a one-off task to finish and return its taskHistory entry.
        Fails the test if it does not finish in time.
        """
        timeout = timeout or self.backup_task_timeout
        deadline = time.time() + timeout
        while time.time() < deadline:
            entry = self.service_task_history(repo, task_name)
            if entry:
                return entry
            time.sleep(3)
        self.fail(f"Backup Service task {task_name} on {repo} did not "
                  f"finish in {timeout}s")

    def assert_service_task_done(self, repo, task_name, what):
        task = self.wait_for_service_task(repo, task_name)
        self.assertEqual(
            task.get("status"), "done",
            f"{what}: task {task_name} ended '{task.get('status')}' with "
            f"error: {task.get('error')}")
        self.log.info(f"{what}: task {task_name} done")
        return task

    def backup_overlapping(self, repo, full_backup, action, what,
                           attempts=3, prepare=None):
        """
        Run a backup that is provably in progress while `action` runs.

        Loads documents, starts the backup, waits until the service lists
        it as running, calls `action`, and checks the task is still listed
        as running once `action` has returned. A backup that finished too
        early proves nothing about `action`, so the load is doubled and the
        whole thing repeated, up to `attempts` times. Every backup must end
        'done' either way. `prepare`, if given, runs before each attempt to
        put back the state `action` changes. Returns the source bucket's
        item count.
        """
        items = self.overlap_items
        for attempt in range(1, attempts + 1):
            if prepare:
                prepare()
            source_items = self._load_docs(
                self.source_bucket, items,
                prefix=f"ovl_{uuid.uuid4().hex[:6]}",
                doc_size=self.overlap_doc_size)
            task = self.start_service_backup(
                repo, full_backup and attempt == 1)
            overlapped = False
            if self.wait_for_service_task_running(repo, task):
                action()
                overlapped = self.is_service_task_running(repo, task)
            self.assert_service_task_done(
                repo, task, f"{what} (attempt {attempt}, {items} docs)")
            if overlapped:
                self.log.info(f"{what}: the backup was still running after "
                              f"the action (attempt {attempt})")
                return source_items
            self.log.info(f"{what}: the backup of {items} docs ended before "
                          f"the action did; doubling the load")
            items *= 2
        self.fail(f"{what}: no backup was still running after the action "
                  f"in {attempts} attempts (last load {items // 2} docs of "
                  f"{self.overlap_doc_size} bytes). Raise overlap_items.")

    def service_backup_count(self, repo):
        status, info = self.backup_rest.get_repository_information(
            "active", repo, info=True)
        if not status:
            self.fail(f"Could not read repository {repo} info: {info}")
        return len(info.get("backups") or [])

    def _cleanup_service_repos(self):
        if self._service_repos:
            self.backup_util.archive_all_repos()
            self.backup_util.delete_all_archive_repos(remove_repository=True)
        self._service_repos = []

    def _cleanup_service_plans(self):
        for plan in self._service_plans:
            self.backup_rest.delete_plan(plan)
        self._service_plans = []

    # -- cbbackupmgr ---------------------------------------------------------

    def new_backup_mgr(self, cert_only=False, username=None, password=None):
        """
        A BackupMgrUtil on the backup node. --no-ssl-verify is forced on
        because the nodes serve their built-in self-signed certificate.
        """
        mgr = BackupMgrUtil(self.backup_node, no_ssl_verify=True,
                            username=username, password=password,
                            cert_only=cert_only)
        self._backup_mgrs.append(mgr)
        return mgr

    def _disconnect_backup_mgrs(self):
        for mgr in self._backup_mgrs:
            try:
                mgr.disconnect()
            except Exception as exc:
                self.log.warning(f"BackupMgrUtil disconnect: {exc}")
        self._backup_mgrs = []

    def new_archive_dir(self, label, owner=None):
        path = f"/tmp/ipc_bkp_{label}_{uuid.uuid4().hex[:8]}"
        shell = RemoteMachineShellConnection(self.backup_node)
        try:
            shell.execute_command(f"rm -rf -- {path} && mkdir -p {path}")
            if owner:
                shell.execute_command(f"chown -R {owner}:{owner} {path}")
        finally:
            shell.disconnect()
        self._remote_files.append(path)
        return path

    def configure_cbm_repo(self, label, data_backup_compatible=False):
        """
        A cbbackupmgr archive/repo on the backup node. Returns
        (archive, repo).

        data_backup_compatible creates the repo so that a bucket-scoped
        data_backup account can back it up; without it cbbackupmgr asks
        for the cluster-level /api/v1/backup, which that role cannot read.
        """
        archive = self.new_archive_dir(f"cbm_{label}")
        repo = f"ipc_{label}"
        output, error = self.new_backup_mgr().create_repo(
            archive, repo,
            disable_external_catalogs=data_backup_compatible,
            disable_cluster_query=data_backup_compatible)
        if not any("created successfully" in line.lower()
                   for line in (output or [])):
            self.fail(f"cbbackupmgr config failed: {output} {error}")
        return archive, repo

    def cbm_backup_count(self, archive, repo):
        """Completed backups in a cbbackupmgr repo, via `info --json`."""
        output, _ = self.new_backup_mgr().info(archive, repo,
                                               json_output=True)
        try:
            info = json.loads("".join(output or []))
        except ValueError:
            self.fail(f"cbbackupmgr info --json not parseable: {output}")
        # Every backup entry carries 'complete'; a missing key is a format
        # change worth failing on rather than counting as complete.
        return len([b for b in info.get("backups") or [] if b["complete"]])

    @staticmethod
    def cbm_output(output, error):
        return "\n".join(list(output or []) + list(error or []))

    def assert_cbm_succeeded(self, output, error, phrase, what):
        text = self.cbm_output(output, error)
        self.assertIn(phrase, text, f"{what}: expected '{phrase}', got:\n"
                                    f"{text[-1500:]}")

    def assert_cbm_failed_with(self, output, error, marker, what):
        """`marker` is the expected error text, or a tuple of acceptable
        ones."""
        markers = marker if isinstance(marker, tuple) else (marker,)
        text = self.cbm_output(output, error)
        self.assertNotIn("successfully", text.lower(),
                         f"{what}: must fail, but cbbackupmgr reported "
                         f"success:\n{text[-1500:]}")
        self.assertTrue(
            any(m in text for m in markers),
            f"{what}: expected a failure containing one of {markers}, "
            f"got:\n{text[-1500:]}")

    def copy_cert_to_backup_node(self, cert_path, key_path):
        """
        Copy a locally generated cert/key onto the backup node, where
        cbbackupmgr runs. Returns (remote_cert, remote_key).
        """
        remote = []
        shell = RemoteMachineShellConnection(self.backup_node)
        try:
            for local in (cert_path, key_path):
                path = (f"/tmp/ipc_{uuid.uuid4().hex[:10]}_"
                        f"{os.path.basename(local)}")
                shell.copy_file_local_to_remote(local, path)
                remote.append(path)
                self._remote_files.append(path)
        finally:
            shell.disconnect()
        return tuple(remote)

    def _cleanup_remote_paths(self):
        if not self._remote_files:
            return
        shell = RemoteMachineShellConnection(self.backup_node)
        try:
            for path in self._remote_files:
                if path.startswith("/tmp/ipc_"):
                    shell.execute_command(f"rm -rf -- {path}")
        finally:
            shell.disconnect()
        self._remote_files = []
