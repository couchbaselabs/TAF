import json
import re
import threading
import time

from cb_tools.cb_tools_base import CbCmdBase
import logging
from cb_constants import CbServer


class CbContBk(CbCmdBase):
    # Default hard wall-clock ceiling for any cbcontbk command. The largest
    # restores in the functional suites complete well under a minute; the
    # ceiling only exists so a dead SSH connection or hung cbcontbk process
    # fails the test instead of blocking the run indefinitely.
    # Datasets big enough to need longer than this -- volume tests being the
    # case in point -- pass `cmd_timeout` instead of editing this.
    CMD_TIMEOUT = 900

    # Headroom given to the watchdog thread on top of the SSH read timeout,
    # so the read's own error (which names the node and the command) is the
    # one that surfaces.
    TIMEOUT_GRACE = 60

    # cbcontbk writes its own log lines to stderr, e.g.
    # "2026/11/19 01:21:40 WARN no metadata file in node directory ..."
    WARNING_LINE = re.compile(r"^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} WARN ")

    @classmethod
    def split_warnings(cls, error):
        """Split cbcontbk's stderr lines into (warning lines, the rest).
        Blank lines are dropped."""
        lines = [str(line).strip() for line in (error or [])]
        warnings = [line for line in lines if cls.WARNING_LINE.match(line)]
        rest = [line for line in lines
                if line and not cls.WARNING_LINE.match(line)]
        return warnings, rest

    def __init__(self, shell_conn, username="Administrator",
                 password="password", log=None,
                 cbcontbk_cloud_provider=None, backup_cloud_provider=None,
                 kms_provider=None, obj_staging_dir=None, cmd_timeout=None,
                 no_ssl_verify=None):
        """
        :param cbcontbk_cloud_provider: provider backing the continuous-backup
                                        location (cbcontbk's -l)
        :param backup_cloud_provider: provider backing the traditional backup
                                      archive (cbcontbk's -a)
        :param cmd_timeout: wall-clock ceiling in seconds for every cbcontbk
                            command this instance runs. Defaults to
                            CMD_TIMEOUT; raise it for datasets whose restores
                            legitimately run longer than that
        :param obj_staging_dir: default --obj-staging-dir for every command;
                                the staging dir is a property of the
                                node/object-store pairing rather than of an
                                individual command, so it is normally set
                                once here and overridden per call only when
                                a command needs a different one
        :param no_ssl_verify: skip verifying the cluster's certificate
                              (--no-ssl-verify); defaults to
                              CbServer.use_https. Only `restore` connects to
                              the cluster (-c), so only `restore` passes it --
                              `info` and `collect-logs` reject it as an
                              unknown flag

        Every cbcontbk command touches both the archive and the continuous
        backup location, but the CLI takes only one set of object-store
        credentials -- so the two halves must live in the same object store.
        Accordingly the accepted combinations are:

          - neither set                     -- both halves on local/NFS storage
          - only one set                    -- that half is on an object store
          - both set to the same provider type

        Two different provider types raise here rather than producing a
        command that can only ever reach one of the two locations.
        """
        CbCmdBase.__init__(self, shell_conn, "cbcontbk",
                           username=username, password=password)
        if no_ssl_verify is None:
            no_ssl_verify = CbServer.use_https
        self.cli_flags = ""
        if no_ssl_verify:
            self.cli_flags += " --no-ssl-verify"
        self.cbcontbk_cloud_provider = cbcontbk_cloud_provider
        self.backup_cloud_provider = backup_cloud_provider
        self.kms_provider = kms_provider
        self.obj_staging_dir = obj_staging_dir
        self.cmd_timeout = cmd_timeout or self.CMD_TIMEOUT
        if log:
            self.log = log
        else:
            self.log = logging.getLogger("test")

        if cbcontbk_cloud_provider is not None \
                and backup_cloud_provider is not None \
                and type(cbcontbk_cloud_provider) is not type(backup_cloud_provider):
            raise ValueError(
                "cbcontbk cannot span two object stores: continuous backup is "
                "on %s but the backup archive is on %s"
                % (type(cbcontbk_cloud_provider).__name__,
                   type(backup_cloud_provider).__name__))

    def _append_km_flags(self, cmd):
        if self.kms_provider is not None:
            cmd += " %s" % self.kms_provider.get_km_flags(self.shellConn)
        return cmd

    def _append_obj_store_flags(self, cmd, obj_staging_dir=None,
                                includes_archive_path=True):
        """
        Append the object-store flags for whichever half of the command needs
        them, plus `--obj-staging-dir`.

        `cbcontbk_cloud_provider` wins when both are set: __init__ has already
        guaranteed they are the same provider type, so its flags cover the
        archive too.

        The `backup_cloud_provider` fallback only makes sense when `cmd` also
        carries an `-a <archive_path>` for those flags to apply to (i.e.
        `restore`). `info`/`collect_logs` pass only `-l <location>`, so
        falling back to the archive's provider there attaches cloud
        credentials to a command with no cloud-schemed path at all --
        cbcontbk then rejects it with "cloud arguments provided without the
        cloud scheme prefix". `includes_archive_path=False` skips that
        fallback for those callers.

        The staging dir comes from `obj_staging_dir` if given, else the
        instance default from __init__.
        """
        staging_dir = obj_staging_dir or self.obj_staging_dir
        if staging_dir:
            cmd += f" --obj-staging-dir {staging_dir}"

        if self.cbcontbk_cloud_provider is not None:
            cmd += f" {self.cbcontbk_cloud_provider.get_cbconbk_flags(self.shellConn)}"
        elif includes_archive_path and self.backup_cloud_provider is not None:
            cmd += f" {self.backup_cloud_provider.get_cbbackupmgr_flags(self.shellConn)}"

        return cmd

    def _execute_cmd(self, cmd):
        """Run the command under two timeouts, both derived from
        `cmd_timeout`.

        The inner one is the SSH read timeout, handed to execute_command --
        without it the shell library applies its own 600s default and aborts
        the read long before `cmd_timeout` is up, no matter how high
        `cmd_timeout` is set. It is the one that normally fires, and its
        error names the node, the elapsed seconds and the command.

        The outer one is a daemon-thread watchdog for the cases the inner
        timeout cannot cover: some paramiko internals have no timeout of
        their own. It is given TIMEOUT_GRACE seconds of headroom so the
        inner, better-worded error wins whenever both are armed. The thread
        is a daemon (unlike a ThreadPoolExecutor worker) so an abandoned one
        can never block interpreter exit."""
        result = dict()

        def _run():
            try:
                result["value"] = CbCmdBase._execute_cmd(
                    self, cmd, timeout=self.cmd_timeout)
            except Exception as e:
                result["exception"] = e

        runner = threading.Thread(target=_run, daemon=True)
        runner.start()
        runner.join(timeout=self.cmd_timeout + self.TIMEOUT_GRACE)
        if runner.is_alive():
            raise Exception(f"cbcontbk command timed out after "
                            f"{self.cmd_timeout + self.TIMEOUT_GRACE}s: {cmd}")
        if "exception" in result:
            raise result["exception"]
        return result["value"]

    def get_cluster_timestamp(self):
        """
        Gets the current UTC timestamp from the cluster host.
        """
        cmd = "date -u +'%Y-%m-%dT%H:%M:%SZ'"

        self.log.info(f"Executing command: {cmd}")

        output, error = self._execute_cmd(cmd)

        if error:
            self.log.error(f"Failed to get cluster timestamp: {error}")
            return None

        self.log.info(f"Command output: {output}")

        return output[0].strip()

    def _ensure_temp_dir(self, temp_dir):
        """
        Create `temp_dir` (cbcontbk's `-d` restore staging dir) if it
        doesn't already exist. Never wiped, before or after: the original
        bug this guarded against was a *literal* temp_dir shared across
        different tests (even different Jenkins builds reusing the same
        node), where stale staging state from an unrelated earlier restore
        poisoned a later one. Callers now pass a directory created once per
        test in setUp() (and logged there), so within a single test,
        multiple sequential restores sharing it is expected and safe --
        wiping between them would just destroy an earlier restore's
        evidence for no benefit.
        """
        if not temp_dir or not temp_dir.strip("/"):
            raise ValueError(f"Refusing to use unsafe temp_dir {temp_dir!r}")
        cmd = f"mkdir -p {temp_dir}"
        self.log.debug(f"Ensuring restore temp dir exists: {cmd}")
        _, error = self._execute_cmd(cmd)
        if error:
            self.log.warning(f"Failed to create temp dir {temp_dir}: {error}")

    def restore(self, archive_path, repo_name,
                location, temp_dir, cluster_host=None, threads=8, timestamp=None,
                include_data=None, map_data=None, obj_staging_dir=None,
                skip_activity_validation=False, resume=False, purge=False,
                enable_bucket_config=False, auto_create_buckets=False):
        """
        Restores a continuous backup to a specified point in time.
        :param archive_path: Path to the traditional backup location
        :param repo_name: Name of the backup repository (e.g., "repo1")
        :param location: Location of the continuous backup
        :param temp_dir: Restore staging dir (cbcontbk's `-d`). Callers
                         should pass a directory created once at test setup
                         (and logged there) rather than a fresh path per
                         call -- see _ensure_temp_dir. Never wiped, so every
                         restore in the test (pass or fail) leaves its
                         state behind for investigation.
        :param cluster_host: Cluster address (e.g., "localhost:8091")
        :param threads: Number of threads to use for the restore (default: 8)
        :param timestamp: Timestamp in UTC for the point-in-time recovery.
                          Defaults to "end": the backup end, which since
                          8.5.0-1525 is the end of the last closed activity
                          interval (`info` range.end). cbcontbk rejects a
                          target past that end, so wait for range.end to
                          cover a target before restoring to it
                          (ContinuousBackupUtil.wait_for_activity_end).
        :param include_data: Specific collection to include
        :param map_data: Mapping for the data restore
        :param obj_staging_dir: Object staging dir, appended as
                                --obj-staging-dir
        :param skip_activity_validation: Append --skip-activity-validation
                          (8.5.0-1525+): restore to the newest max CAS with no
                          activity-interval or missing-vBucket checks, the
                          pre-1525 behaviour. Only for tests of that flag:
                          using it elsewhere hides the validation.
        :param resume: Continue the last restore in temp_dir from where it
                       failed (--resume)
        :param purge: Drop the last failed restore's progress in temp_dir
                      and restart it from zero (--purge)
        :param enable_bucket_config: Pass --enable-bucket-config, applying
                                     the bucket settings saved in the
                                     traditional backup
        :param auto_create_buckets: Pass --auto-create-buckets, creating the
                                    target bucket if it does not exist
        """
        if cluster_host is None:
            if CbServer.use_https:
                cluster_host = f"https://{self.shellConn.server.ip}:{self.port}"
            else:
                cluster_host = f"http://{self.shellConn.server.ip}:{self.port}"

        if timestamp is None:
            timestamp = "end"

        self._ensure_temp_dir(temp_dir)

        cmd = (f"{self.cbstatCmd} restore -a {archive_path} -r {repo_name} "
               f"-c {cluster_host} -u {self.username} -p {self.password} "
               f"-t {threads} -l {location} -d {temp_dir} -T {timestamp}")

        if include_data:
            cmd += f" --include-data {include_data}"
        if map_data:
            cmd += f" --map-data {map_data}"
        if skip_activity_validation:
            cmd += " --skip-activity-validation"
        if resume:
            cmd += " --resume"
        if purge:
            cmd += " --purge"
        if enable_bucket_config:
            cmd += " --enable-bucket-config"
        if auto_create_buckets:
            cmd += " --auto-create-buckets"

        cmd += self.cli_flags

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")

        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Continuous backup restore failed with: {error}")

        return output, error

    def info(self, location, ignore_warnings=False, return_output=False):
        """
        cbcontbk's view of `location` as {bucket_name: bucket_info_dict}.

        bucket_info_dict["range"]["end"] (ISO-8601) is the backup end: what a
        "-T end" restore reaches. Since 8.5.0-1525 it is the end of the last
        closed activity interval, so it steps forward every interval + 2 min
        even without writes. 1525+ also reports "vbuckets" and
        "missing_vbuckets"; a restore fails while missing_vbuckets > 0.

        Returns None if the command fails or the output isn't valid JSON.

        :param ignore_warnings: cbcontbk can print WARN lines on stderr next
                                to a complete answer. True keeps those lines
                                from counting as a failure
        :param return_output: True returns (buckets, output, error) instead,
                              for a caller that reports why the command
                              failed
        """
        # No cli_flags: `info` never connects to the cluster, and cbcontbk
        # rejects --no-ssl-verify on it as an unknown flag.
        cmd = f"{self.cbstatCmd} info -l {location} --json"
        cmd = self._append_obj_store_flags(cmd, includes_archive_path=False)
        # Without KMS flags, info on an encrypted location lists no buckets
        # ({"buckets":[]}) instead of failing
        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")

        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        buckets = None
        failure = error
        if ignore_warnings:
            warnings, failure = self.split_warnings(error)
            if warnings:
                self.log.warning(
                    f"cbcontbk info printed {len(warnings)} warning "
                    f"line(s), first: {warnings[0]}")
        if failure or not output:
            self.log.error(f"cbcontbk info failed: {error}")
        else:
            try:
                parsed = json.loads("".join(output))
            except ValueError as e:
                self.log.error(
                    f"cbcontbk info returned unparseable JSON: {e}. "
                    f"Output: {output}")
            else:
                buckets = {bucket["name"]: bucket
                           for bucket in parsed.get("buckets", [])}
        return (buckets, output, error) if return_output else buckets

    def collect_logs(self, location, temp_dir, obj_staging_dir=None):
        """
        Collects logs for a continuous backup.
        :param location: Location of the continuous backup
        :param temp_dir: Temporary directory for log collection
        :param obj_staging_dir: Object staging dir, appended as
                                --obj-staging-dir
        """
        # No cli_flags: `collect-logs` never connects to the cluster, and
        # cbcontbk rejects --no-ssl-verify on it as an unknown flag.
        cmd = (f"{self.cbstatCmd} collect-logs -l {location} "
               f"-d {temp_dir}")

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir,
                                           includes_archive_path=False)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")

        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error
