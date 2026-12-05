"""cbcontbk security tests.

Secrets and repository contents must not leak into anything cbcontbk
(continuous backup / PITR) writes in the clear. cbbackupmgr counterpart:
backup_restore/security/cbbackupmgr_security.py; both build on
backup_restore/security/backup_security_utils.py.

cbcontbk shares cbbackupmgr's argument logging (tools-common, MB-74352) and
restore machinery, but logs restore, restore-continuous and collect-logs to
<tmp dir>/logs/<command>-0.log. Since 8.5.0-1566 (MB-75627) a restore given
a KMS key encrypts its log, and collect-logs given the key decrypts it into
its bundle. Every other log is plaintext. So:

- Every secret flag of those commands must show ***** in those logs, in
  every form (--flag value, --flag=value, -flag value, values starting with
  '-'): -p/--password, --auth-token, --client-cert-password,
  --client-key-password, --obj-*, --km-*, --salt.
- Real credentials (backup user, KMS and object store keys) must be nowhere:
  logs, collect-logs bundles, location, staging dir, archive, server logs,
  cbcontbk output. An access key ID is the exception in server logs: the
  Credential Store treats it as an identifier, returning it from
  GET /settings/credentials and logging it.
- With an encrypted location / archive, repository contents (bucket, scope,
  collection names, keys, values, filter expressions) must not be readable
  in the log of a restore given its key, the location, the node's staging
  dir (<data path>/@continuous_backup), the archive or the restore temp dir
  (incl. an interrupted restore's state and downloads); `cbcontbk info` must
  list no bucket name without the key.
- An interrupted restore must leave no path named after a bucket; --resume
  / --purge must still restore every doc.

Each test collects findings and fails once at the end with all of them.
Coverage and findings known on 8.5.0-1510: backup_restore/security/AGENTS.md.
"""

import posixpath
import shlex
import time
import uuid
import zipfile

from backup_restore.continuous_backup.continuous_backup_base import ContinuousBackupBase
from backup_restore.security.backup_security_utils import MASKED_FLAGS, BackupSecurityHelpers, SecurityTokens
from BucketLib.bucket import Bucket
from BucketLib.BucketOperations import BucketHelper
from cb_constants import CbServer
from cb_server_rest_util.security.security_api import SecurityRestAPI
from platform_constants.os_constants import Linux
from shell_util.remote_connection import RemoteMachineShellConnection

from couchbase_utils.backup_utils.backup_utils import ContinuousBackupUtil


class ContinuousBackupSecurityTest(ContinuousBackupBase, BackupSecurityHelpers):
    """Needs cont_bkp_test (single_node, NFS or object store),
    continuous_backup_enabled=False, initial_load=False: the test creates,
    loads and backs up its own bucket; every name in it is a planted token.
    ear_contbk / ear_bk (KMS from km_provider) encrypt the location / archive;
    repository-content checks apply to whatever is encrypted.

    Params (default):
      num_bulk_docs     -- docs loaded before the base backup (200000)
      num_mutation_docs -- docs loaded after it, so the continuous log has
                           data to restore (50000)
      num_value_docs    -- docs per collection whose value holds a token (20)
      bucket_ram_quota  -- MB per bucket (512)
    """

    def setUp(self):
        super().setUp()
        if not self.cont_bkp_test:
            self.fail("ContinuousBackupSecurityTest needs cont_bkp_test")
        self.sec_init(self.shell)
        self.cbcontbk = self.cont_bk_mgr.cbstatCmd
        self.bin_dir = posixpath.dirname(self.cbcontbk)
        self.num_bulk_docs = self.input.param("num_bulk_docs", 200000)
        self.num_mutation_docs = self.input.param("num_mutation_docs", 50000)
        self.num_value_docs = self.input.param("num_value_docs", 20)
        self.bucket_ram_quota = self.input.param("bucket_ram_quota", 512)

        self.host = self.cluster.master.ip
        self.tls = CbServer.use_https
        scheme = "https" if self.tls else "http"
        self.cluster_url = f"{scheme}://{self.host}:{self.cont_bk_mgr.port}"
        self.location_encrypted = bool(self.ear_contbk)
        self.archive_encrypted = bool(self.ear_bk)
        # Repository contents in cbcontbk's logs only matter if what they
        # describe is encrypted
        self.backup_encrypted = self.location_encrypted or self.archive_encrypted
        # _contbk gives every command the KMS key, so a restore's log is
        # encrypted (MB-75627)
        self.restore_log_encrypted = self.cont_bk_mgr.kms_provider is not None
        self.user = None
        self.target_bucket = None
        self.log.info(
            f"Continuous backup location {self.continuous_backup_location} "
            f"(encrypted={self.location_encrypted}), archive {self.backup_archive_dir} "
            f"(encrypted={self.archive_encrypted})"
        )

        self._register_framework_secrets()
        self._create_backup_user()
        self._create_dataset()
        self._enable_continuous_backup()
        self._take_base_backup()
        self._mutate_and_catch_up()

    def tearDown(self):
        if self.user:
            try:
                SecurityRestAPI(self.cluster.master).delete_local_user(self.user)
            except Exception as e:
                self.log.warning(f"Could not delete user {self.user}: {e}")
        self.sec_cleanup()
        super().tearDown()

    # ------------------------------------------------------------------
    # Setup helpers
    # ------------------------------------------------------------------
    def _register_framework_secrets(self):
        """Register the framework's real KMS and object store credentials as secrets.

        Their access key IDs also go in self.access_key_ids: the server-log
        scan skips them (see the module docstring).
        """
        self.access_key_ids = set()
        flag_sets = []
        if self.kms_provider is not None and self.kms_provider.km_key_url:
            flag_sets.append(self.kms_provider.get_km_flags(self.shell))
        for provider in (self.cont_bkp_location.cloud_provider, self.backup_location.cloud_provider):
            if provider is not None:
                flag_sets.append(provider.get_cbconbk_flags(self.shell))
        for flags in flag_sets:
            argv = shlex.split(flags)
            for index, arg in enumerate(argv[:-1]):
                if arg.lstrip("-") in MASKED_FLAGS:
                    self.sec_tokens.add(SecurityTokens.SECRET, argv[index + 1], f"real credential given with {arg}")
                if arg.lstrip("-") in ("km-access-key-id", "obj-access-key-id"):
                    self.access_key_ids.add(argv[index + 1])

    def _create_backup_user(self):
        tokens = self.sec_tokens
        self.user = tokens.new(tokens.TAGGED, "secuser", "username of the restore user (-u)")
        self.password = tokens.new(tokens.SECRET, "Pw", "password of the restore user (-p)")
        status, content = SecurityRestAPI(self.cluster.master).create_local_user(
            self.user, f"name={self.user}&roles=admin&password={self.password}"
        )
        if not status:
            self.fail(f"Could not create user {self.user}: {content}")

    def _create_bucket(self, name):
        kwargs = {}
        if self.enable_encryption_at_rest:
            kwargs = {"enable_encryption_at_rest": True, "encryption_at_rest_key_id": self.encryption_at_rest_id}
        self.bucket_util.create_default_bucket(
            self.cluster,
            bucket_name=name,
            ram_quota=self.bucket_ram_quota,
            replica=min(self.num_replicas, max(len(self.cluster.kv_nodes) - 1, 0)),
            storage=Bucket.StorageBackend.magma,
            flush_enabled=Bucket.FlushBucket.ENABLED,
            history_retention_seconds=self.input.param("history_retention_seconds", 86400),
            **kwargs,
        )
        bucket = self.bucket_util.get_bucket_obj(self.cluster.buckets, name)
        if bucket is None:
            self.fail(f"Bucket {name} was not created")
        return bucket

    def _create_collections(self, bucket):
        for scope, collection in ((self.scope, self.coll), (self.excl_scope, self.excl_coll)):
            self.bucket_util.create_scope(self.cluster.master, bucket, {"name": scope})
            self.bucket_util.create_collection(self.cluster.master, bucket, scope, {"name": collection})

    def _create_dataset(self):
        tokens = self.sec_tokens
        content = tokens.CONTENT
        self.bkt = tokens.new(content, "sbkt", "bucket name")
        self.scope = tokens.new(content, "sscp", "scope name")
        self.coll = tokens.new(content, "scol", "collection name")
        self.excl_scope = tokens.new(content, "sxsc", "second scope name")
        self.excl_coll = tokens.new(content, "sxco", "second collection name")
        self.key_prefix = tokens.new(content, "skey", "document key")
        self.value_token = tokens.new(content, "sval", "document value")
        self.target = tokens.new(content, "stgt", "restore target bucket name")

        self.source = self._create_bucket(self.bkt)
        self._create_collections(self.source)
        self._load(0, self.num_bulk_docs, self.key_prefix)
        self.expected_items = self.num_bulk_docs + 3 * self.num_value_docs
        self._wait_items(self.bkt, self.expected_items)
        self.bucket_uuid = BucketHelper(self.cluster.master).get_buckets_json(self.bkt)["uuid"]

    def _load(self, start, bulk_docs, bulk_prefix):
        master = self.cluster.master
        loads = [
            (self.scope, self.coll, bulk_prefix, bulk_docs),
            (CbServer.default_scope, CbServer.default_collection, self.key_prefix + "d", 0),
            (self.excl_scope, self.excl_coll, self.key_prefix + "x", 0),
        ]
        for scope, collection, prefix, bulk in loads:
            self.sec_load_docs(
                self.bin_dir,
                self.host,
                self.bkt,
                master.rest_username,
                master.rest_password,
                scope,
                collection,
                prefix,
                bulk,
                self.value_token,
                self.num_value_docs,
                self.tls,
                start=start,
            )

    def _wait_items(self, bucket_name, expected, timeout=900):
        end = time.time() + timeout
        count = None
        while time.time() < end:
            count = self.bucket_util.get_buckets_item_count(self.cluster, bucket_name)
            if count == expected:
                return True
            self.sleep(10, f"Waiting for {bucket_name} to hold {expected} items (now {count})")
        self.fail(f"{bucket_name} holds {count} items, expected {expected}")

    def _enable_continuous_backup(self):
        ContinuousBackupUtil.enable_continuous_backup(
            self.bucket_util,
            self.cluster,
            [self.source],
            continuous_backup_location=self.continuous_backup_location,
            continuous_backup_interval=self.continuous_backup_interval,
            continuous_backup_cloud_storage_cred_id=self.cont_bkp_credential_store_id,
            continuous_backup_retention_period=self.continuous_backup_retention_period,
            continuous_backup_km_key_url=self.kms_provider.km_key_url if self.ear_contbk else None,
            continuous_backup_km_cred_id=self.km_cred_store_id if self.ear_contbk else None,
            log=self.log,
        )

    def _take_base_backup(self):
        self.sleep(self.continuous_backup_interval * 60 + 30, "Waiting for the first continuous backup interval")
        output, error = self.backup_mgr.create_repo(
            self.backup_archive_dir, self.backup_repo_name, encrypted=self.ear_bk
        )
        self._assert_cbbackupmgr_succeeded(output, error, "create_repo")
        output, error = self.backup_mgr.backup(self.backup_archive_dir, self.backup_repo_name)
        self._assert_cbbackupmgr_succeeded(output, error, "backup")

    def _mutate_and_catch_up(self):
        """Load after the base backup, then wait until the load is restorable."""
        self._load(self.num_value_docs, self.num_mutation_docs, self.key_prefix + "m")
        self.expected_items += self.num_mutation_docs + 3 * self.num_value_docs
        self._wait_items(self.bkt, self.expected_items)
        self._wait_for_continuous_backup_catchup(
            bucket_names=[self.bkt],
            location=self.continuous_backup_location,
            interval=self.continuous_backup_interval,
        )

    # ------------------------------------------------------------------
    # Command helpers
    # ------------------------------------------------------------------
    def _contbk(self, args, with_archive=True):
        """Return a cbcontbk command with the framework's object store and KMS flags."""
        cmd = f"{self.cbcontbk} {args}"
        cmd = self.cont_bk_mgr._append_obj_store_flags(cmd, includes_archive_path=with_archive)
        return self.cont_bk_mgr._append_km_flags(cmd)

    def _restore_args(self, tmp_dir, extra=""):
        return (
            f"restore -a {self.backup_archive_dir} -r {self.backup_repo_name} -c {self.cluster_url} "
            f"-u {self.user} -p {self.password} -l {self.continuous_backup_location} -d {tmp_dir} "
            f"-T end --map-data {self.bkt}={self.target} --no-progress-bar{self.cont_bk_mgr.cli_flags} "
            f"{extra}"
        )

    def _probe(self, label, log_path, cmd, check_content):
        subcommand = shlex.split(cmd)[1]
        before = self.sec_line_count(log_path)
        output, error = self.sec_run(cmd, label)
        new_lines = self.sec_lines_after(log_path, before)
        self.sec_check_log_line(label, log_path, new_lines, subcommand, cmd, check_content)
        return output + error

    def _probe_with_key(self, label, log_dir, cmd):
        """Run a restore given the KMS key; its fresh `log_dir` must hold an encrypted log.

        cbcontbk keeps the KMS-wrapped log key beside that log. Nothing in
        `log_dir` may be readable. A plaintext *.log there (cbcontbk warns
        and falls back to one if KMS can't wrap the log key) is checked like
        any other log, repository contents included.
        """
        output, error = self.sec_run(cmd, label)
        files = self.sec_list(f"{log_dir}/*")
        if not self.sec_findings.check(
            bool(files),
            "PRECONDITION",
            f"{label}: nothing was written to {log_dir}, so this probe checked nothing. Command: {cmd}",
        ):
            return output + error
        encrypted = {path for path in files if self.sec_is_encrypted_file(path)}
        plaintext = [path for path in files if path.endswith(".log") and path not in encrypted]
        self.sec_findings.check(
            bool(encrypted) and not plaintext,
            "ENCRYPTION",
            f"{label}: the restore was given the KMS key, but {log_dir} holds "
            + (f"plaintext {plaintext}" if plaintext else f"no encrypted log: {files}"),
        )
        for path in plaintext:
            lines = self.sec_lines_after(path, 0)
            self.sec_check_log_line(label, path, lines, shlex.split(cmd)[1], cmd, check_content=True)
        self.sec_scan(
            label,
            [log_dir],
            [SecurityTokens.CONTENT],
            "CONTENT-IN-PLAINTEXT",
            "The log of a restore given the KMS key must be encrypted.",
            with_base64=True,
        )
        return output + error

    def _check_decrypted_restore_log(self, bundle, cmd):
        """Check a restore's command line in collect-logs' decrypted copy of its log.

        The restore log is encrypted; collect-logs given the KMS key decrypts
        it into `bundle`, the only place its masking can be checked.
        """
        with zipfile.ZipFile(self.sec_fetch(bundle)) as zipped:
            lines = [
                line
                for name in zipped.namelist()
                if posixpath.basename(name).startswith("restore-") and name.endswith(".log")
                for line in zipped.read(name).decode(errors="replace").splitlines()
            ]
        self.sec_check_log_line(
            "real restore, log decrypted by collect-logs", bundle, lines, "restore", cmd, check_content=False
        )

    def _create_target(self):
        if self.target_bucket is None:
            self.target_bucket = self._create_bucket(self.target)
            self._create_collections(self.target_bucket)
        return self.target_bucket

    def _flush_target(self):
        if not self.bucket_util.flush_bucket(self.cluster, self._create_target()):
            self.fail(f"Could not flush {self.target}")
        self._wait_items(self.target, 0)

    def _restore_succeeded(self, label, output):
        """Success = output with no error line, then every doc in the target.

        cbcontbk prints only the transfer table on success (no "completed" line,
        unlike cbbackupmgr).
        """
        errors = [line for line in output if line.strip().lower().startswith("error")]
        ok = bool(output) and not errors
        if self.sec_findings.check(ok, "RECOVERY", f"{label} failed: {(errors or output)[-4:]}"):
            self._wait_items(self.target, self.expected_items)
        return ok

    def _on_kv_nodes(self, action):
        """Run action(node) with sec_shell pointed at each KV node."""
        saved = self.sec_shell
        for node in self.cluster.kv_nodes:
            shell = RemoteMachineShellConnection(node)
            self.sec_shell = shell
            try:
                action(node)
            finally:
                if node.ip != self.cluster.master.ip:
                    shell.execute_command(f"rm -rf {self.sec_node_dir}")
                self.sec_shell = saved
                shell.disconnect()

    # ------------------------------------------------------------------
    # Test 1
    # ------------------------------------------------------------------
    def test_cbcontbk_logs_and_bundles_leak_no_secrets_or_repository_contents(self):
        """Check everything cbcontbk logs or bundles in the clear.

        1. restore, restore-continuous and collect-logs log their command line
           to <tmp dir>/logs: every masked flag shows ***** in every form; no
           secret. Encrypted location or archive: a restore given the KMS key
           encrypts its log, so no repository content is readable
           (--map-data, --filter-keys, --filter-values, names).
        2. A real restore (real credentials, KMS and object store flags)
           restores every doc; its log holds no secret and, if encrypted, no
           repository contents. An encrypted log's command line is checked in
           collect-logs' decrypted copy.
        3. collect-logs bundles hold no secret, the redacted one no <ud> user
           data; collect-logs writes nothing into the location.
        4. Server logs on every KV node hold no secret (access key IDs
           excepted, see the module docstring).
        5. cbcontbk's logs are not world-readable.
        6. No cbcontbk command echoes a secret.
        """
        tokens = self.sec_tokens
        probe = f"/data/tmp/security_probe_{uuid.uuid4().hex[:8]}"
        probe_restore_log = f"{probe}/logs/restore-0.log"
        probe_collect_log = f"{probe}/logs/collect-logs-0.log"
        nowhere = f"-a {probe}/noarchive -r norepo -l {probe}/nolocation -d {probe} -T end"
        excluded = f"{self.bkt}.{self.excl_scope}"
        collection = f"{self.bkt}.{self.scope}.{self.coll}"

        self.log.info("Step 1: restore probes with every secret flag form")
        wrong = [
            tokens.new(tokens.SECRET, "Wa", "wrong password (--password=value)"),
            tokens.new(tokens.SECRET, "Wb", "wrong password (-password value)"),
            tokens.new(tokens.SECRET, "Wc", "wrong password starting with '-' (-p -x)"),
            tokens.new(tokens.SECRET, "Wd", "wrong password given to restore-continuous"),
        ]
        auth = [
            tokens.new(tokens.SECRET, "Ta", "--auth-token value"),
            tokens.new(tokens.SECRET, "Tb", "--auth-token=value starting with '-'"),
        ]
        cert = [
            tokens.new(tokens.SECRET, "Cp", "--client-cert-password value starting with '-'"),
            tokens.new(tokens.SECRET, "Kq", "--client-key-password=value"),
        ]
        obj = [
            tokens.new(tokens.SECRET, "Oa", "--obj-access-key-id value"),
            tokens.new(tokens.SECRET, "Ob", "--obj-secret-access-key=value"),
            tokens.new(tokens.SECRET, "Oc", "--obj-refresh-token value starting with '-'"),
        ]
        km = [
            tokens.new(tokens.SECRET, "Ka", "--km-access-key-id value"),
            tokens.new(tokens.SECRET, "Ks", "--km-secret-access-key=value"),
            tokens.new(tokens.SECRET, "Kr", "--km-refresh-token value starting with '-'"),
        ]
        km_url = tokens.new(tokens.TAGGED, "Ku", "--km-key-url alias")
        filter_keys = tokens.new(tokens.CONTENT, "Fk", "--filter-keys expression", redact=True)
        filter_values = tokens.new(tokens.CONTENT, "Fv", "--filter-values expression", redact=True)
        contents = (
            f"-u {self.user} -p {self.password} --include-data {collection} --exclude-data={excluded} "
            f"--map-data {self.bkt}={self.target} --filter-keys {filter_keys} --filter-values={filter_values}"
        )
        restore = f"{self.cbcontbk} restore {nowhere} -c {self.cluster_url} --no-progress-bar"
        probes = [
            ("restore with --password=", f"{restore} -u {self.user} --password={wrong[0]}"),
            ("restore with -password", f"{restore} -u {self.user} -password {wrong[1]}"),
            ("restore with -p -<value>", f"{restore} -u {self.user} -p -{wrong[2]}"),
            ("restore with --auth-token", f"{restore} --auth-token {auth[0]}"),
            ("restore with --auth-token=-<value>", f"{restore} --auth-token=-{auth[1]}"),
            (
                "restore with --client-cert-password -<value>",
                f"{restore} -u {self.user} --client-cert {probe}/cert.p12 --client-cert-password -{cert[0]}",
            ),
            (
                "restore with --client-key-password=",
                f"{restore} -u {self.user} --client-cert {probe}/cert.pem --client-key {probe}/key.p8 "
                f"--client-key-password={cert[1]}",
            ),
            (
                "restore with object store credentials",
                f"{restore} -u {self.user} -p {self.password} --obj-access-key-id {obj[0]} "
                f"--obj-secret-access-key={obj[1]} --obj-refresh-token -{obj[2]}",
            ),
            (
                "restore with KMS credentials",
                f"{restore} -u {self.user} -p {self.password} --km-key-url awskms://alias/{km_url} "
                f"--km-region us-east-1 --km-access-key-id {km[0]} --km-secret-access-key={km[1]} "
                f"--km-refresh-token -{km[2]}",
            ),
            ("restore with repository contents", f"{restore} {contents}"),
            (
                "restore-continuous with -password",
                f"{self.cbcontbk} restore-continuous {nowhere} -c {self.cluster_url} -u {self.user} "
                f"-password {wrong[3]} --no-progress-bar",
            ),
        ]
        # Given no KMS key, cbcontbk logs in plaintext (MB-75627), so these
        # probes check masking and secrets only
        for label, cmd in probes:
            self._probe(label, probe_restore_log, cmd, check_content=False)
        if self.restore_log_encrypted:
            # A restore of the encrypted backup is given its key
            key_dir = f"{probe}/with_key"
            self._probe_with_key(
                "restore with repository contents and the KMS key",
                f"{key_dir}/logs",
                self.cont_bk_mgr._append_km_flags(
                    f"{self.cbcontbk} restore -a {probe}/noarchive -r norepo -l {probe}/nolocation -d {key_dir} "
                    f"-T end -c {self.cluster_url} --no-progress-bar {contents}"
                ),
            )

        self.log.info("Step 2: collect-logs probes")
        salts = [
            tokens.new(tokens.SECRET, "Sa", "redaction salt (--salt)"),
            tokens.new(tokens.SECRET, "Sb", "redaction salt (--salt=value)"),
        ]
        proxy_password = tokens.new(tokens.SECRET, "Px", "proxy password inside the --upload-proxy URL")
        more = [
            tokens.new(tokens.SECRET, "Kb", "--km-secret-access-key value given to collect-logs"),
            tokens.new(tokens.SECRET, "Od", "--obj-secret-access-key=value given to collect-logs"),
        ]
        collect = f"{self.cbcontbk} collect-logs -l {probe}/nolocation -d {probe}"
        for label, cmd in (
            (
                "collect-logs with --salt and --upload-proxy",
                f"{collect} --redact --salt {salts[0]} --upload-proxy http://proxyuser:{proxy_password}@127.0.0.1:9",
            ),
            (
                "collect-logs with --salt= and credentials",
                f"{collect} --redact --salt={salts[1]} --km-key-url awskms://alias/{km_url} "
                f"--km-secret-access-key {more[0]} --obj-secret-access-key={more[1]}",
            ),
        ):
            self._probe(label, probe_collect_log, cmd, check_content=self.backup_encrypted)

        self.log.info("Step 3: a real restore")
        tmp_dir = f"{self.restore_temp_dir}_real"
        self._create_target()
        restore_log = f"{tmp_dir}/logs/restore-0.log"
        restore_cmd = self._contbk(self._restore_args(tmp_dir, "-t 4"))
        if self.restore_log_encrypted:
            # Its command line is checked in step 4's decrypted bundle
            output = self._probe_with_key("real restore", f"{tmp_dir}/logs", restore_cmd)
        else:
            output = self._probe("real restore", restore_log, restore_cmd, check_content=self.backup_encrypted)
            if self.backup_encrypted:
                self.sec_scan(
                    "real restore",
                    [f"{tmp_dir}/logs"],
                    [SecurityTokens.CONTENT],
                    "CONTENT-IN-PLAINTEXT",
                    "The location / archive this log describes are encrypted.",
                    with_base64=True,
                )
        self._restore_succeeded("real restore", output)

        self.log.info("Step 4: a real collect-logs")
        location_files = None
        if self.cont_bkp_location.is_local:
            location_files, _ = self.shell.execute_command(
                f"find {self.continuous_backup_location} -type f | sort", debug=False
            )
        salt = tokens.new(tokens.SECRET, "Sc", "redaction salt of the real collect-logs")
        collect_log = f"{tmp_dir}/logs/collect-logs-0.log"
        self._probe(
            "real collect-logs",
            collect_log,
            self._contbk(
                f"collect-logs -l {self.continuous_backup_location} -d {tmp_dir} --redact --salt {salt}",
                with_archive=False,
            ),
            check_content=False,
        )
        bundles = self.sec_list(f"{tmp_dir}/*.zip")
        self.sec_findings.check(
            any("redacted-" in path for path in bundles) and any("redacted-" not in path for path in bundles),
            "PRECONDITION",
            f"cbcontbk collect-logs --redact did not leave both bundles in {tmp_dir}: {bundles}",
        )
        for bundle in bundles:
            if "redacted-" in posixpath.basename(bundle):
                self.sec_check_bundle(
                    "redacted cbcontbk collect-logs bundle",
                    bundle,
                    {t: t for t in tokens.redactable()},
                    "REDACTION",
                    "the redacted bundle",
                )
            else:
                self.sec_check_bundle(
                    "cbcontbk collect-logs bundle",
                    bundle,
                    {t: t for t in tokens.values(tokens.SECRET)},
                    "SECRET-IN-BUNDLE",
                    "the bundle",
                )
                if self.restore_log_encrypted:
                    self._check_decrypted_restore_log(bundle, restore_cmd)
        if location_files is not None:
            after, _ = self.shell.execute_command(f"find {self.continuous_backup_location} -type f | sort", debug=False)
            added = sorted(set(after) - set(location_files))
            self.sec_findings.check(
                not added, "CONTENT-IN-PLAINTEXT", f"cbcontbk collect-logs wrote into the location: {added[:5]}"
            )

        self.log.info("Step 5: server logs, permissions and output")

        def scan_server_logs(node):
            self.sec_scan(
                f"server logs on {node.ip}",
                [Linux.COUCHBASE_LOGS_PATH],
                [SecurityTokens.SECRET],
                "SECRET-WRITTEN",
                "Credentials given to cbcontbk or the Credential Store must not reach the server logs.",
                skip_tokens=self.access_key_ids,
            )

        self._on_kv_nodes(scan_server_logs)
        for root in (probe, tmp_dir):
            self.sec_scan(
                "cbcontbk temporary directory",
                [root],
                [SecurityTokens.SECRET],
                "SECRET-WRITTEN",
                "No file may hold a secret.",
            )
            self.sec_check_no_world_access("cbcontbk logs", root, log_files_only=True)
        self.sec_check_outputs()
        self.sec_finish()

    # ------------------------------------------------------------------
    # Test 2
    # ------------------------------------------------------------------
    def _interrupt_restore(self, tmp_dir):
        ready = f"{tmp_dir}/.restore/ranges/*/range_*.json"
        cmd = self._contbk(self._restore_args(tmp_dir, "-t 1"))
        for attempt in range(1, 4):
            self._flush_target()
            status = self.sec_interrupt(cmd, ready)
            if status == "KILLED":
                return True
            self.log.warning(f"Attempt {attempt} to interrupt the cbcontbk restore: {status}")
        self.sec_findings.add(
            "PRECONDITION", f"Could not interrupt the cbcontbk restore: it ended before {ready} appeared, three times"
        )
        return False

    def _check_interrupted_restore(self, tmp_dir):
        roots = [tmp_dir]
        if self.cont_bkp_location.is_local:
            roots.append(self.continuous_backup_location)
        if self.backup_location.is_local:
            roots.append(self.backup_archive_dir)
        for path in self.sec_paths_naming(roots, self.sec_tokens.values(SecurityTokens.CONTENT)):
            self.sec_findings.add(
                "NAME-IN-PATH",
                f"interrupted cbcontbk restore left {path}, which names repository contents (MB-74352)",
                key=("NAME-IN-PATH", path),
            )
        ranges = [posixpath.basename(path) for path in self.sec_list(f"{tmp_dir}/.restore/ranges/*")]
        self.sec_findings.check(
            bool(ranges), "PRECONDITION", f"interrupted cbcontbk restore left no {tmp_dir}/.restore/ranges/<bucket>"
        )
        for name in ranges:
            self.sec_findings.check(
                name == self.bucket_uuid,
                "NAME-IN-PATH",
                f"interrupted cbcontbk restore left {tmp_dir}/.restore/ranges/{name}; expected only the bucket "
                f"UUID {self.bucket_uuid}",
            )
        if self.backup_encrypted:
            self.sec_scan(
                "interrupted cbcontbk restore",
                [tmp_dir],
                [SecurityTokens.CONTENT],
                "CONTENT-IN-PLAINTEXT",
                "The restore state and downloads of an encrypted backup must not hold repository contents in "
                "the clear.",
                exclude_prefixes=[f"{tmp_dir}/logs/"],
                with_base64=True,
            )

    def test_cbcontbk_data_at_rest_and_interrupted_restore_leak_no_repository_contents(self):
        """Check what cbcontbk keeps on disk.

        1. Continuous backup location and archive hold no secret. Encrypted:
           no repository contents (plain or base64), and no location path
           names any. Unencrypted: the location's bucket metadata names the
           bucket (proves the scan finds a name).
        2. Staging dir (<data path>/@continuous_backup) on every KV node holds
           no secret and, for an encrypted location, no repository contents.
        3. Encrypted location: `cbcontbk info` without or with wrong KMS
           credentials lists no bucket name and echoes no secret; with the
           right ones it lists the bucket.
        4. An interrupted restore leaves only
           <tmp dir>/.restore/ranges/<bucket uuid>, no path named after a
           bucket and (encrypted) no repository contents in its state or
           downloads. A plain re-run refuses; --resume and --purge each
           complete and restore every doc.
        """
        tokens = self.sec_tokens
        location = self.continuous_backup_location

        self.log.info("Step 1: the location and the archive at rest")
        if self.cont_bkp_location.is_local:
            self.sec_scan(
                "continuous backup location",
                [location],
                [SecurityTokens.SECRET],
                "SECRET-WRITTEN",
                "No file may hold a secret.",
            )
            if self.location_encrypted:
                self.sec_scan(
                    "encrypted continuous backup location",
                    [location],
                    [SecurityTokens.CONTENT],
                    "CONTENT-IN-PLAINTEXT",
                    "The location is encrypted.",
                    with_base64=True,
                )
                for path in self.sec_paths_naming([location], tokens.values(SecurityTokens.CONTENT)):
                    self.sec_findings.add("NAME-IN-PATH", f"{path} names repository contents")
            else:
                hits = self.sec_grep([location], {self.bkt: self.bkt})
                self.sec_findings.check(
                    bool(hits),
                    "PRECONDITION",
                    f"the unencrypted location {location} does not name the bucket anywhere, so the scan that "
                    f"would catch a leak in an encrypted location proves nothing",
                )
        else:
            self.log.info(f"{location} is an object store: the at-rest scan of the location is skipped")
        if self.backup_location.is_local:
            self.sec_scan(
                "archive",
                [self.backup_archive_dir],
                [SecurityTokens.SECRET],
                "SECRET-WRITTEN",
                "No file may hold a secret.",
            )
            if self.archive_encrypted:
                self.sec_scan(
                    "encrypted archive",
                    [f"{self.backup_archive_dir}/{self.backup_repo_name}"],
                    [SecurityTokens.CONTENT],
                    "CONTENT-IN-PLAINTEXT",
                    "The repository is encrypted.",
                    with_base64=True,
                )

        self.log.info("Step 2: the staging directory on every KV node")

        def scan_staging(node):
            staging = f"{self.cluster_util.fetch_data_path(node)}/@continuous_backup"
            self.sec_scan(
                f"staging directory on {node.ip}",
                [staging],
                [SecurityTokens.SECRET],
                "SECRET-WRITTEN",
                "No file may hold a secret.",
            )
            if self.location_encrypted:
                self.sec_scan(
                    f"staging directory on {node.ip}",
                    [staging],
                    [SecurityTokens.CONTENT],
                    "CONTENT-IN-PLAINTEXT",
                    "The bucket and its continuous backup are encrypted.",
                    with_base64=True,
                )

        self._on_kv_nodes(scan_staging)

        if self.location_encrypted:
            self.log.info("Step 3: cbcontbk info without the key")
            without_km = self.cont_bk_mgr._append_obj_store_flags(
                f"{self.cbcontbk} info -l {location} --json", includes_archive_path=False
            )
            wrong_secret = tokens.new(tokens.SECRET, "Kw", "wrong --km-secret-access-key")
            with_wrong_km = (
                f"{without_km} --km-key-url {self.kms_provider.km_key_url} --km-region "
                f"{getattr(self.kms_provider, 'aws_kms_region', 'us-east-1')} --km-access-key-id {wrong_secret}x "
                f"--km-secret-access-key {wrong_secret}"
            )
            for label, cmd in (
                ("info without KMS credentials", without_km),
                ("info with wrong KMS credentials", with_wrong_km),
            ):
                output, error = self.sec_run(cmd, label)
                printed = "\n".join(output + error)
                for name in (self.bkt, self.scope, self.coll):
                    self.sec_findings.check(
                        name not in printed,
                        "CONTENT-WITHOUT-KEY",
                        f"cbcontbk {label} on the encrypted location shows {tokens.describe(name)}: {printed[-300:]}",
                    )
            output, error = self.sec_run(
                self._contbk(f"info -l {location} --json", with_archive=False), "info with KMS credentials"
            )
            self.sec_findings.check(
                self.bkt in "\n".join(output),
                "PRECONDITION",
                f"cbcontbk info with the KMS credentials does not list {self.bkt}: {(output + error)[-3:]}",
            )

        self.log.info("Step 4: an interrupted restore")
        tmp_dir = f"{self.restore_temp_dir}_interrupted"
        if self._interrupt_restore(tmp_dir):
            self._check_interrupted_restore(tmp_dir)
            output, error = self.sec_run(
                self._contbk(self._restore_args(tmp_dir)), "cbcontbk restore after an interrupted restore"
            )
            self.sec_findings.check(
                "--resume" in "\n".join(output + error),
                "RECOVERY",
                f"a plain cbcontbk restore after an interrupted one did not ask for --resume / --purge: "
                f"{(output + error)[-3:]}",
            )
            output, error = self.sec_run(
                self._contbk(self._restore_args(tmp_dir, "--resume -t 4")), "cbcontbk restore --resume"
            )
            self._restore_succeeded("cbcontbk restore --resume", output + error)
            if self._interrupt_restore(tmp_dir):
                self._check_interrupted_restore(tmp_dir)
                output, error = self.sec_run(
                    self._contbk(self._restore_args(tmp_dir, "--purge -t 4")), "cbcontbk restore --purge"
                )
                self._restore_succeeded("cbcontbk restore --purge", output + error)
        if self.backup_encrypted:
            self.sec_scan(
                "cbcontbk temporary directory after the restores",
                [tmp_dir],
                [SecurityTokens.CONTENT],
                "CONTENT-IN-PLAINTEXT",
                "Downloads and state left by restores of an encrypted backup must not hold repository contents in "
                "the clear.",
                exclude_prefixes=[f"{tmp_dir}/logs/"],
                with_base64=True,
            )
        self.sec_scan(
            "cbcontbk temporary directory",
            [tmp_dir],
            [SecurityTokens.SECRET],
            "SECRET-WRITTEN",
            "No file may hold a secret.",
        )
        self.sec_check_outputs()
        self.sec_finish()
