"""Shared base for cbbackupmgr tests.

Each test gets a private dataset (one bucket, one collection per repository,
distinct doc counts) and its own archive root on the store `cbbackup_test`
selects (object store, or a local path on the node if unset). Helpers check
every command three ways:

* reported: `info --json`, exit code, message
* stored: every object/file under the root, grouped by archive and repository
* restored: docs per collection

`check()` collects problems; `finish()` reports them all at once, so one run
shows every broken operation.
"""

import base64
import json
import posixpath
import re
import shlex
import time
import uuid
from collections import defaultdict
from urllib.parse import urlparse

from BucketLib.bucket import Bucket
from cb_constants import CbServer
from shell_util.remote_connection import RemoteMachineShellConnection

from pytests.bucket_collections.collections_base import CollectionBase

ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


class CbBackupMgrBase(CollectionBase):
    SCOPE = "cbm"

    def setUp(self):
        super().setUp()
        self.shell = RemoteMachineShellConnection(self.cluster.master)
        self.cloud = self.backup_cloud_provider
        self.uid = uuid.uuid4().hex[:8]
        self.num_docs = int(self.input.param("num_docs", 300))
        self.bucket_ram_quota = int(self.input.param("bucket_ram_quota", 512))
        self.cmd_timeout = int(self.input.param("cbbackupmgr_timeout", 1800))
        self.bin_dir = posixpath.dirname(self.backup_mgr.cbstatCmd)
        self.problems = []
        self.checks = 0
        self.seen_problems = set()

        # One root for all the test's archives: a unique object-store prefix
        # (cleaned by teardown_backup_locations) or a node dir under archive_dir.
        if self.cloud:
            self.root = self.backup_archive_dir.rstrip("/")
            staging_base = self.obj_staging_dir_cbbackup or "/tmp/staging_backup"
            self.staging_root = posixpath.join(staging_base, f"cbm_{self.uid}")
        else:
            self.root = posixpath.join(self.backup_archive_dir.rstrip("/"), f"cbm_{self.uid}")
            self.staging_root = None
        self.work_dir = f"/tmp/cbm_work_{self.uid}"
        node_dirs = [self.work_dir] + ([self.staging_root] if self.cloud else [self.root])
        for path in node_dirs:
            self.sh(f"rm -rf {path} && mkdir -p {path} && chmod 777 {path}")
        self.log.info(
            f"cbbackupmgr test root: {self.root} "
            f"({'object store ' + type(self.cloud).__name__ if self.cloud else 'local filesystem'}), "
            f"staging root: {self.staging_root}"
        )

        self.collections = {}  # collection -> current doc count
        self.source = self.create_bucket(f"cbmsrc{self.uid}")
        self.restore_target = self.create_bucket(f"cbmrst{self.uid}")
        self.bucket_util.create_scope(self.cluster.master, self.source, {"name": self.SCOPE})
        self.bucket_util.create_scope(self.cluster.master, self.restore_target, {"name": self.SCOPE})

    def tearDown(self):
        failed = self.is_test_failed()
        try:
            if failed:
                self.log.warning(
                    f"Test failed: keeping the archives under {self.root}, the staging dirs under "
                    f"{self.staging_root} and {self.work_dir} on {self.cluster.master.ip}"
                )
            else:
                paths = [self.work_dir] + ([self.staging_root] if self.cloud else [self.root])
                self.sh("rm -rf " + " ".join(paths))
        finally:
            self.shell.disconnect()
        super().tearDown()

    # ------------------------------------------------------------------
    # Results
    # ------------------------------------------------------------------
    def check(self, ok, area, message):
        """Record a problem unless `ok`; return `ok`."""
        self.checks += 1
        if not ok and message not in self.seen_problems:
            self.seen_problems.add(message)
            self.problems.append(f"[{area}] {message}")
            self.log.error(f"PROBLEM [{area}] {message}")
        return ok

    def finish(self):
        summary = f"cbbackupmgr checks run: {self.checks}, problems: {len(self.problems)}"
        if self.problems:
            self.fail(summary + "\n" + "\n".join(f"{n}. {p}" for n, p in enumerate(self.problems, 1)))
        self.log.info(summary)

    # ------------------------------------------------------------------
    # Node and cbbackupmgr
    # ------------------------------------------------------------------
    def sh(self, cmd, timeout=600):
        output, _ = self.shell.execute_command(cmd, timeout=timeout, debug=False)
        return output

    def put(self, path, text):
        """Write `text` to `path` on the node, mode 0700."""
        encoded = base64.b64encode(text.encode()).decode()
        self.sh(f"echo {encoded} | base64 -d > {path} && chmod 700 {path}")
        return path

    def archive(self, name):
        return f"{self.root}/{name}"

    def staging(self, archive_name, view="main"):
        """Each remote archive needs its own staging dir; another `view` of
        the same archive stands for another host with its own copy.
        """
        return posixpath.join(self.staging_root, f"{archive_name}-{view}") if self.cloud else None

    def cluster_args(self):
        master = self.cluster.master
        scheme = "https" if CbServer.use_https else "http"
        return (
            f"-c {scheme}://{master.ip}:{self.backup_mgr.port} -u {master.rest_username} "
            f"-p {shlex.quote(master.rest_password)}{self.backup_mgr.cli_flags}"
        )

    def cbm_command(self, args, archive_name=None, view="main"):
        """Return (command to run, command to log); the logged one shows a
        placeholder for the object-store flags, which hold credentials.
        """
        cmd = f"{self.backup_mgr.cbstatCmd} {args}"
        shown = cmd
        if self.cloud:
            if archive_name:
                staging = f" --obj-staging-dir {self.staging(archive_name, view)}"
                cmd += staging
                shown += staging
            cmd += " " + self.cloud.get_cbbackupmgr_flags(self.shell)
            shown += " <object store flags>"
        return cmd, shown

    def cbm(self, args, archive_name=None, view="main", timeout=None, cloud_flags=True):
        """Run `cbbackupmgr <args>` on the node.

        `cloud_flags=False` runs it exactly as given, for commands that reject
        object-store flags. Return (exit code, combined output minus colour
        codes).
        """
        if cloud_flags:
            cmd, shown = self.cbm_command(args, archive_name, view)
        else:
            cmd = shown = f"{self.backup_mgr.cbstatCmd} {args}"
        out = f"{self.work_dir}/cbm_{uuid.uuid4().hex[:8]}.out"
        result = self.sh(f"{cmd} > {out} 2>&1; echo RC=$?", timeout=timeout or self.cmd_timeout)
        rc = None
        for line in reversed(result):
            if line.startswith("RC="):
                rc = int(line[3:].strip())
                break
        text = ANSI.sub("", "\n".join(self.sh(f"cat {out}; rm -f {out}")))
        tail = "\n".join(text.splitlines()[-6:])
        self.log.info(f"cbbackupmgr exited {rc}: {shown}\n{tail}")
        return rc, text

    @staticmethod
    def tail(text, lines=3):
        return " | ".join(line.strip() for line in text.strip().splitlines()[-lines:])

    def interrupt(self, args, archive_name, ready_glob, max_wait=900, view="main"):
        """Start `cbbackupmgr <args>`; kill -9 it once a path matching
        `ready_glob` exists on the node (i.e. part way through).

        Return "KILLED", "FINISHED <rc>" or "TIMEOUT".
        """
        cmd, shown = self.cbm_command(args, archive_name, view)
        name = uuid.uuid4().hex[:8]
        script = self.put(
            f"{self.work_dir}/interrupt_{name}.sh",
            "\n".join(
                [
                    "#!/bin/bash",
                    f"{cmd} > {self.work_dir}/interrupt_{name}.out 2>&1 &",
                    "P=$!",
                    f"end=$((SECONDS + {max_wait}))",
                    "while kill -0 $P 2>/dev/null; do",
                    f'  if compgen -G "{ready_glob}" > /dev/null; then',
                    "    kill -9 $P; wait $P 2>/dev/null; echo KILLED; exit 0",
                    "  fi",
                    "  if [ $SECONDS -ge $end ]; then",
                    "    kill -9 $P; wait $P 2>/dev/null; echo TIMEOUT; exit 0",
                    "  fi",
                    "  sleep 0.02",
                    "done",
                    'wait $P; echo "FINISHED $?"',
                    "",
                ]
            ),
        )
        result = self.sh(f"bash {script}; rm -f {script}", timeout=max_wait + 300)
        status = result[-1].strip() if result else "FINISHED ?"
        tool = self.sh(f"tail -3 {self.work_dir}/interrupt_{name}.out; rm -f {self.work_dir}/interrupt_{name}.out")
        self.log.info(f"Interrupt of '{shown}' (when {ready_glob} exists): {status}; output: {tool}")
        return status

    def data_glob(self, archive_name, repo, view="main"):
        """Glob that matches once a backup into `repo` is moving data: upload
        manifests in the staging dir (object store) or data files (local).
        """
        if self.cloud:
            key_path = urlparse(self.archive(archive_name)).path.strip("/")
            return f"{self.staging(archive_name, view)}/{key_path}/{repo}/20*/*/data/upload_manifest_*"
        return f"{self.archive(archive_name)}/{repo}/20*/*/data/*"

    # ------------------------------------------------------------------
    # Reported
    # ------------------------------------------------------------------
    def info(self, archive_name, repo=None, view="main"):
        """Return (exit code, parsed `info --json` or None, output)."""
        args = f"info -a {self.archive(archive_name)} --json"
        if repo:
            args += f" -r {shlex.quote(repo)}"
        rc, text = self.cbm(args, archive_name, view)
        data = None
        if rc == 0 and "{" in text:
            try:
                data = json.loads(text[text.index("{") : text.rindex("}") + 1])
            except ValueError:
                data = None
        return rc, data, text

    @staticmethod
    def backups_of(repo_json):
        """[(name, type, complete, items)] of one repository in `info --json`."""
        result = []
        for backup in (repo_json or {}).get("backups") or []:
            items = sum(bucket.get("items", 0) for bucket in backup.get("buckets") or [])
            result.append((backup.get("date"), backup.get("type"), backup.get("complete", True), items))
        return result

    def repo_view(self, archive_name, view="main"):
        """Return {repo: [(backup, type, complete, items)]} from `info --json`,
        or None if info fails.
        """
        rc, data, text = self.info(archive_name, view=view)
        if data is None:
            self.check(False, "INFO", f"info -a {archive_name} ({view}) failed: {self.tail(text)}")
            return None
        return {repo["name"]: self.backups_of(repo) for repo in data.get("repos") or []}

    def backup_names(self, archive_name, repo, view="main"):
        rc, data, text = self.info(archive_name, repo, view)
        if data is None:
            self.check(False, "INFO", f"info -a {archive_name} -r {repo} failed: {self.tail(text)}")
            return []
        return [name for name, _, _, _ in self.backups_of(data)]

    # ------------------------------------------------------------------
    # Stored
    # ------------------------------------------------------------------
    def inventory(self):
        """Return {relative path: size} of every object/file under the test
        root (size None on an object store).
        """
        if self.cloud:
            prefix = urlparse(self.root).path.strip("/") + "/"
            keys = self.cloud.list_objects(self.root, "", "")
            return {key[len(prefix) :]: None for key in keys if key.startswith(prefix)}
        result = {}
        for line in self.sh(f"cd {self.root} && find . -type f -printf '%P\\t%s\\n'"):
            if "\t" in line:
                path, size = line.rsplit("\t", 1)
                result[path] = int(size)
        return result

    def owner(self, path, repo_names):
        """Return (archive, repo) owning a stored path, or (archive, None) for
        the archive's own files (version file, logs, locks).
        """
        parts = path.split("/")
        if len(parts) >= 3 and parts[1] in repo_names:
            return parts[0], parts[1]
        return parts[0], None

    def snapshot(self, repo_names):
        """{(archive, repository): {path: size}} of everything stored."""
        result = defaultdict(dict)
        for path, size in self.inventory().items():
            result[self.owner(path, repo_names)][path] = size
        return dict(result)

    @staticmethod
    def name_of(owner):
        archive, repo = owner
        return f"{archive}/{repo}" if repo else f"{archive} (archive level)"

    @staticmethod
    def _data_only(paths, owner):
        """Drop the repository's logs: read-only commands may rewrite or upload
        them without changing its backups.
        """
        archive, repo = owner
        logs = f"{archive}/{repo}/logs/"
        return {path: size for path, size in paths.items() if not path.startswith(logs)}

    def check_untouched(self, label, before, after, changed_owners=()):
        """Check every repository not in `changed_owners` holds exactly what it
        held before, and every archive still has its version file.
        """
        for owner in sorted(set(before) | set(after), key=lambda o: (o[0], o[1] or "")):
            if owner[1] is None or owner in changed_owners:
                continue
            was = self._data_only(before.get(owner, {}), owner)
            now = self._data_only(after.get(owner, {}), owner)
            removed = sorted(set(was) - set(now))
            added = sorted(set(now) - set(was))
            resized = sorted(
                path
                for path in set(was) & set(now)
                if was[path] is not None and now[path] is not None and was[path] != now[path]
            )
            self.check(
                not (removed or added or resized),
                "ISOLATION",
                f"{label}: {self.name_of(owner)} changed although the command did not target it: "
                f"{len(removed)} removed {removed[:3]}, {len(added)} added {added[:3]}, "
                f"{len(resized)} resized {resized[:3]}",
            )
        for owner, paths in before.items():
            if owner[1] is None:
                for path in paths:
                    if path.endswith("/.backup"):
                        self.check(
                            path in after.get(owner, {}),
                            "ISOLATION",
                            f"{label}: the version file {path} of archive {owner[0]} disappeared",
                        )

    # ------------------------------------------------------------------
    # Data
    # ------------------------------------------------------------------
    def create_bucket(self, name):
        self.bucket_util.create_default_bucket(
            self.cluster,
            bucket_name=name,
            ram_quota=self.bucket_ram_quota,
            replica=min(self.num_replicas, max(len(self.cluster.kv_nodes) - 1, 0)),
            storage=Bucket.StorageBackend.magma,
            flush_enabled=Bucket.FlushBucket.ENABLED,
        )
        bucket = self.bucket_util.get_bucket_obj(self.cluster.buckets, name)
        if bucket is None:
            self.fail(f"Bucket {name} was not created")
        return bucket

    def add_collection(self, name):
        for bucket in (self.source, self.restore_target):
            self.bucket_util.create_collection(self.cluster.master, bucket, self.SCOPE, {"name": name})
        self.collections[name] = 0

    def collection_string(self, collection):
        return f"{self.source.name}.{self.SCOPE}.{collection}"

    @staticmethod
    def doc_key(collection, n, batch=""):
        return f"{collection}_{batch}{n:020d}"

    def load(self, collection, count, batch="", size=128, update=False):
        """Write `count` JSON docs keyed '<collection>_<batch><20-digit n>';
        `update` rewrites existing keys.
        """
        master = self.cluster.master
        scheme = "couchbases" if CbServer.use_https else "couchbase"
        conn = f"{scheme}://{master.ip}/{self.source.name}" + ("?ssl=no_verify" if CbServer.use_https else "")
        # pillowfight splits -I evenly across threads and drops the remainder;
        # use several threads only when nothing is dropped.
        threads = 4 if count % 4 == 0 else 1
        result = self.sh(
            f"{self.bin_dir}/cbc-pillowfight -U '{conn}' -u {master.rest_username} "
            f"-P {shlex.quote(master.rest_password)} -I {count} -t {threads} -m {size} -M {size} -B 100 "
            f"--populate-only -J --key-prefix={collection}_{batch} --collection {self.SCOPE}.{collection} "
            "-Dtimeout=30 > /dev/null 2>&1 && echo LOADED || echo LOAD_FAILED",
            timeout=3600,
        )
        if not any("LOADED" in line for line in result):
            self.fail(f"Loading {count} documents into {collection} failed")
        if not update:
            self.collections[collection] += count

    def counts(self, bucket):
        data = self.bucket_util.get_doc_count_per_collection(self.cluster, bucket) or {}
        scope = data.get(self.SCOPE, {})
        return {name: scope.get(name, {}).get("items", 0) for name in self.collections}

    def wait_counts(self, bucket, expected, timeout=300):
        """Wait until every collection holds `expected[c]` (0 if absent)."""
        want = {name: expected.get(name, 0) for name in self.collections}
        end = time.time() + timeout
        while True:
            actual = self.counts(bucket)
            if actual == want or time.time() > end:
                return actual == want, actual
            time.sleep(3)

    def wait_source(self):
        ok, actual = self.wait_counts(self.source, dict(self.collections))
        if not ok:
            self.fail(f"The source bucket holds {actual}, expected {self.collections}")

    def empty_restore_target(self):
        """Drop and re-create the restore bucket's collections.

        No flush: on 8.5, docs written right after a flush can be lost to its
        late local deletion, which would look like a short restore.
        """
        for name in self.collections:
            self.bucket_util.drop_collection(
                self.cluster.master, self.restore_target, scope_name=self.SCOPE, collection_name=name, if_exists=True
            )
            self.bucket_util.create_collection(self.cluster.master, self.restore_target, self.SCOPE, {"name": name})

    def verify_restore(self, label, archive_name, repo, expected, extra="", view="main"):
        """Restore `repo` into the emptied restore bucket; every collection must
        hold exactly `expected[c]` docs (0 if absent), so data from any other
        repository is an error.
        """
        self.empty_restore_target()
        emptied, actual = self.wait_counts(self.restore_target, {})
        if not self.check(emptied, "PRECONDITION", f"{label}: the restore bucket did not empty: {actual}"):
            return False
        rc, text = self.cbm(
            f"restore -a {self.archive(archive_name)} -r {shlex.quote(repo)} {self.cluster_args()} "
            f"--map-data {self.source.name}={self.restore_target.name} --no-progress-bar {extra}",
            archive_name,
            view,
        )
        if not self.check(rc == 0, "RESTORE", f"{label}: restore from {archive_name}/{repo} failed: {self.tail(text)}"):
            return False
        ok, actual = self.wait_counts(self.restore_target, expected)
        want = {name: expected.get(name, 0) for name in self.collections}
        return self.check(
            ok, "RESTORE", f"{label}: restore from {archive_name}/{repo} brought back {actual}, expected {want}"
        )
