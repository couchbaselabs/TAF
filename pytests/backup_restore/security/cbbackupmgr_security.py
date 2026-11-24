"""cbbackupmgr security tests: secrets and repository contents must not leak
into anything cbbackupmgr writes in the clear (MB-74352 and beyond).

MB-74352 found leaks into the archive-level logs (<archive>/logs; never
encrypted; written by config, info, examine, collect-logs, remove):
- secrets in the logged command line: --flag=value, values starting with
  '-', one-dash long flags (-passphrase x), --client-cert-password,
  --client-key-password, collect-logs --salt
- repository contents in the logged command line: --collection-string,
  --include-data, --exclude-data, --key/-k
- bucket names in info errors (unreadable part of a backup; bucket, scope
  or collection missing from the backup)
It also found that an interrupted restore leaves a dir named after the
bucket on disk.

These tests also cover the rest of what cbbackupmgr writes: every secret
flag in every form (passphrase, KMS and cluster credentials, auth token,
client cert/key passwords, salt, env var credentials); plaintext and
encrypted repo logs; the whole encrypted repository at rest (file contents
in plain and base64, every path name); collect-logs bundles (unredacted,
redacted, default output into the archive); interrupted backups, merges and
restores (and that --resume / --purge still work); wrong-passphrase errors;
file permissions.

Both tests collect findings and fail once at the end with all of them (see
backup_security_utils.LeakFindings). backup_restore/security/AGENTS.md lists
coverage and findings known on 8.5.0-1510.
"""

import posixpath
import re
import shlex
import time
import uuid

from backup_restore.security.backup_security_utils import MASKED_FLAGS, BackupSecurityHelpers, SecurityTokens
from basetestcase import ClusterSetup
from BucketLib.bucket import Bucket
from BucketLib.BucketOperations import BucketHelper
from cb_constants import CbServer
from cb_server_rest_util.security.security_api import SecurityRestAPI
from cb_tools.cbbackupmgr import CbBackupMgr
from shell_util.remote_connection import RemoteMachineShellConnection

from couchbase_utils.backup_utils.backup_utils import CLOUD_PROVIDER_CLASSES


class CbBackupMgrSecurityTest(ClusterSetup, BackupSecurityHelpers):
    """
    Params:
      repo_encryption  -- "passphrase" (default) or "kms": how the encrypted
                          repo is encrypted. "kms" needs km_provider (default
                          AWS) and its credentials in the env, as for the
                          ear_bk tests.
      km_key_alias     -- reuse an existing KMS key instead of creating one
      num_bulk_docs    -- docs loaded with cbc-pillowfight (default 500000);
                          enough to interrupt a restore part way
      num_value_docs   -- docs per collection whose value holds a planted
                          token (default 20)
      bucket_ram_quota -- MB per bucket (default 512)
      archive_dir      -- parent of the test's archive (default /tmp/backups)
    """

    def setUp(self):
        super().setUp()
        self.shell = RemoteMachineShellConnection(self.cluster.master)
        self.sec_init(self.shell)
        backup_mgr = CbBackupMgr(self.shell)
        self.cbbackupmgr = backup_mgr.cbstatCmd
        self.bin_dir = posixpath.dirname(self.cbbackupmgr)
        self.num_bulk_docs = self.input.param("num_bulk_docs", 500000)
        self.num_value_docs = self.input.param("num_value_docs", 20)
        self.bucket_ram_quota = self.input.param("bucket_ram_quota", 512)
        self.repo_encryption = self.input.param("repo_encryption", "passphrase")
        if self.repo_encryption not in ("passphrase", "kms"):
            self.fail(f"repo_encryption must be 'passphrase' or 'kms', got {self.repo_encryption!r}")

        self.host = self.cluster.master.ip
        self.tls = CbServer.use_https
        scheme = "https" if self.tls else "http"
        self.cluster_url = f"{scheme}://{self.host}:{backup_mgr.port}"
        self.ssl_flags = " --no-ssl-verify" if self.tls else ""
        # --auth-token and client cert probes need TLS whatever the cluster's
        # own setting
        self.https_url = f"https://{self.host}:{CbServer.ssl_port}"
        self.archive = posixpath.join(self.backup_archive_dir.rstrip("/"), f"security_{uuid.uuid4().hex[:8]}")
        self.bundle_dir = f"{self.sec_node_dir}/bundles"
        self.kms_provider = None
        self.user = None

        self._create_backup_user()
        self._create_dataset()
        self._setup_repo_encryption()
        self.shell.execute_command(f"rm -rf {self.archive}; mkdir -p {self.archive} {self.bundle_dir}")
        self.log.info(f"Security test archive: {self.archive}, repo encryption: {self.repo_encryption}")

    def tearDown(self):
        failed = self.is_test_failed()
        if failed:
            self.log.warning(f"Test failed, keeping the archive {self.archive} for investigation")
        elif not self.skip_teardown_cleanup:
            self.shell.execute_command(f"rm -rf {self.archive} {self.archive}_probe")
        if self.user:
            try:
                SecurityRestAPI(self.cluster.master).delete_local_user(self.user)
            except Exception as e:
                self.log.warning(f"Could not delete user {self.user}: {e}")
        if self.kms_provider is not None:
            if failed:
                self.log.warning(
                    f"Test failed, keeping KMS key {self.kms_provider.km_key_url} so the archive stays readable"
                )
            else:
                self.kms_provider.delete_kms_key()
        self.sec_cleanup()
        self.shell.disconnect()
        super().tearDown()

    # ------------------------------------------------------------------
    # Setup helpers
    # ------------------------------------------------------------------
    def _create_backup_user(self):
        """Create a user whose password is a planted secret, so a cluster
        password leak can be found (the default 'password' cannot be grepped).
        """
        tokens = self.sec_tokens
        self.user = tokens.new(tokens.TAGGED, "secuser", "username of the backup user (-u)")
        self.password = tokens.new(tokens.SECRET, "Pw", "password of the backup user (-p)")
        status, content = SecurityRestAPI(self.cluster.master).create_local_user(
            self.user, f"name={self.user}&roles=admin&password={self.password}"
        )
        if not status:
            self.fail(f"Could not create user {self.user}: {content}")

    def _create_bucket(self, name):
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

    def _create_collections(self, bucket):
        for scope, collection in ((self.scope, self.coll), (self.excl_scope, self.excl_coll)):
            self.bucket_util.create_scope(self.cluster.master, bucket, {"name": scope})
            self.bucket_util.create_collection(self.cluster.master, bucket, scope, {"name": collection})

    def _create_dataset(self):
        """Create one bucket whose every name, key and value is a planted token:
        <bucket>.<scope>.<collection> (bulk + value docs),
        <bucket>._default._default and <bucket>.<excl scope>.<excl coll>
        (value docs).
        """
        tokens = self.sec_tokens
        content = tokens.CONTENT
        self.bkt = tokens.new(content, "sbkt", "bucket name")
        self.scope = tokens.new(content, "sscp", "scope name")
        self.coll = tokens.new(content, "scol", "collection name")
        self.excl_scope = tokens.new(content, "sxsc", "excluded scope name")
        self.excl_coll = tokens.new(content, "sxco", "excluded collection name")
        self.key_prefix = tokens.new(content, "skey", "document key")
        self.value_token = tokens.new(content, "sval", "document value")
        self.target = tokens.new(content, "stgt", "restore target bucket name")

        self.source = self._create_bucket(self.bkt)
        self._create_collections(self.source)
        self._load(0)
        self.expected_items = self.num_bulk_docs + 3 * self.num_value_docs
        self._wait_items(self.bkt, self.expected_items)
        self.bucket_uuid = BucketHelper(self.cluster.master).get_buckets_json(self.bkt)["uuid"]
        self.log.info(f"Source bucket {self.bkt} (uuid {self.bucket_uuid}) holds {self.expected_items} items")

    def _load(self, start, bulk=True):
        master = self.cluster.master
        user, password = master.rest_username, master.rest_password
        loads = [
            (self.scope, self.coll, self.key_prefix, self.num_bulk_docs if bulk else 0),
            (CbServer.default_scope, CbServer.default_collection, self.key_prefix + "d", 0),
            (self.excl_scope, self.excl_coll, self.key_prefix + "x", 0),
        ]
        for scope, collection, prefix, bulk_docs in loads:
            self.sec_load_docs(
                self.bin_dir,
                self.host,
                self.bkt,
                user,
                password,
                scope,
                collection,
                prefix,
                bulk_docs,
                self.value_token,
                self.num_value_docs,
                self.tls,
                start=start,
            )

    def _wait_items(self, bucket_name, expected, timeout=600):
        end = time.time() + timeout
        count = None
        while time.time() < end:
            count = self.bucket_util.get_buckets_item_count(self.cluster, bucket_name)
            if count == expected:
                return
            self.sleep(5, f"Waiting for {bucket_name} to hold {expected} items (now {count})")
        self.fail(f"{bucket_name} holds {count} items, expected {expected}")

    def _setup_repo_encryption(self):
        """Set self.enc_flags (what every command on the encrypted repo
        passes) in three spellings: separate value, inline '=value', one-dash
        long flag.
        """
        tokens = self.sec_tokens
        if self.repo_encryption == "passphrase":
            self.passphrase = tokens.new(tokens.SECRET, "Pp", "repository passphrase")
            self.enc_flags = f"--passphrase {self.passphrase}"
        else:
            name = self.input.param("km_provider", "AWS")
            if name not in CLOUD_PROVIDER_CLASSES:
                self.fail(f"Unknown km_provider {name!r}")
            self.kms_provider = CLOUD_PROVIDER_CLASSES[name](log=self.log)
            self.kms_provider.create_kms_key(alias=self.input.param("km_key_alias", None))
            self.enc_flags = self.kms_provider.get_km_flags(self.shell)
            argv = shlex.split(self.enc_flags)
            for index, arg in enumerate(argv[:-1]):
                if arg.lstrip("-") in MASKED_FLAGS:
                    tokens.add(tokens.SECRET, argv[index + 1], f"KMS credential given with {arg}")
        self.enc_flags_inline = re.sub(r"--(passphrase|km-secret-access-key) (\S+)", r"--\1=\2", self.enc_flags)
        self.enc_flags_single = re.sub(r"--(passphrase|km-secret-access-key) ", r"-\1 ", self.enc_flags)

    def _make_client_certs(self, key_passwords, p12_passwords):
        """Make client cert files for the cert-password probes: a PKCS#8 key
        encrypted with each of `key_passwords`, a PKCS#12 bundle protected by
        each of `p12_passwords` (legacy algorithms, so Go can parse it).
        Return the dir, or None if openssl fails.
        """
        cert_dir = f"{self.sec_node_dir}/certs"
        lines = [
            "set -e",
            f"mkdir -p {cert_dir}",
            f"cd {cert_dir}",
            "openssl req -x509 -newkey rsa:2048 -keyout key.pem "
            f"-out cert.pem -days 2 -nodes -subj /CN={self.user} "
            ">/dev/null 2>&1",
        ]
        for index, password in enumerate(key_passwords):
            lines.append(
                f"openssl pkcs8 -topk8 -in key.pem -out key{index}.p8 "
                f"-v2 aes-256-cbc -passout pass:{password} >/dev/null 2>&1"
            )
        for index, password in enumerate(p12_passwords):
            lines.append(
                f"openssl pkcs12 -export -in cert.pem -inkey key.pem "
                f"-out cert{index}.p12 -passout pass:{password} -certpbe "
                "PBE-SHA1-3DES -keypbe PBE-SHA1-3DES -macalg sha1 "
                ">/dev/null 2>&1"
            )
        lines.append("echo CERTS_OK")
        script = self.sec_put(f"{self.sec_node_dir}/certs.sh", "\n".join(lines) + "\n")
        output, _ = self.shell.execute_command(f"bash {script}")
        if not any("CERTS_OK" in line for line in output):
            self.sec_findings.add(
                "PRECONDITION",
                "Could not create client certificates with "
                f"openssl on {self.host}, so the --client-cert-password and "
                f"--client-key-password probes were not run: {output}",
            )
            return None
        return cert_dir

    # ------------------------------------------------------------------
    # Command helpers
    # ------------------------------------------------------------------
    def _bm(self, args):
        return f"{self.cbbackupmgr} {args}"

    def _probe(self, label, log_path, cmd, check_content, env=None):
        """Run one cbbackupmgr command and check what it added to its
        plaintext log (see sec_check_log_line).
        """
        subcommand = shlex.split(cmd)[1]
        before = self.sec_line_count(log_path)
        output, error = self.sec_run(cmd, label, env=env)
        new_lines = self.sec_lines_after(log_path, before)
        self.sec_check_log_line(label, log_path, new_lines, subcommand, cmd, check_content)
        return output + error

    def _must_succeed(self, label, cmd, success_text, env=None):
        output, error = self.sec_run(cmd, label, env=env)
        text = "\n".join(output + error)
        if success_text not in text:
            self.fail(f"{label} failed: {(output + error)[-6:]}")
        return text

    def _backup(self, repo, encrypted, extra=""):
        flags = " " + self.enc_flags if encrypted else ""
        return self._must_succeed(
            f"backup of {repo}",
            self._bm(
                f"backup -a {self.archive} -r {repo} -c {self.cluster_url} -u {self.user} -p {self.password} --no-progress-bar"
                f"{self.ssl_flags}{flags} {extra}"
            ),
            "Backup completed successfully",
        )

    def _backups_of(self, repo):
        return sorted(posixpath.basename(path) for path in self.sec_list(f"{self.archive}/{repo}/20*"))

    def _content_roots(self, skip_repos, skip_archive_logs=False):
        """Return the archive to scan for repository contents and the paths
        under it to skip: `skip_repos` (unencrypted) and, optionally, the
        archive-level logs (when a test checks those per command because
        some commands legitimately log names, e.g. errors about an
        unencrypted repo).
        """
        excluded = [f"{self.archive}/{repo}/" for repo in skip_repos]
        if skip_archive_logs:
            excluded.append(f"{self.archive}/logs/")
        return [self.archive], excluded

    # ------------------------------------------------------------------
    # Test 1
    # ------------------------------------------------------------------
    def test_cbbackupmgr_logs_and_bundles_leak_no_secrets_or_repository_contents(self):
        """Check everything cbbackupmgr logs or bundles in the clear, with
        every secret and repository-content flag in every form:

        1. Archive-level log (config, info, examine, collect-logs, remove):
           each masked flag shows ***** (separate, inline and single-dash
           forms, values starting with '-'); no secret or repository
           content (plain or base64) in it.
        2. Plaintext repo log of the unencrypted repo: wrong passwords,
           --auth-token, --client-cert-password, --client-key-password,
           CB_USERNAME/CB_PASSWORD credentials and restore's -p /
           --include-data are masked.
        3. The encrypted repo's own logs are encrypted.
        4. No secret anywhere in the archive; no repository contents or
           names outside the unencrypted repo.
        5. collect-logs bundles hold no secret; the redacted one no <ud>
           user data.
        6. Nothing in the archive is world-writable, no dir in it
           world-accessible, no log world-readable.
        7. No command echoes a secret, even after a wrong passphrase.
        8. collect-logs without --output-dir writes its bundle into
           <archive>/logs; it must not hold the encrypted repo's contents
           decrypted.
        """
        archive = self.archive
        tokens = self.sec_tokens
        archive_log = f"{archive}/logs/backup-0.log"
        plain_log = f"{archive}/plain/logs/backup-0.log"
        collection = f"{self.bkt}.{self.scope}.{self.coll}"
        excluded = f"{self.bkt}.{self.excl_scope}"
        default_coll = f"{self.bkt}.{CbServer.default_scope}.{CbServer.default_collection}"
        author = f"author{uuid.uuid4().hex[:8]}"

        self.log.info("Step 1: create an encrypted and an unencrypted repo")
        self._probe(
            "config of the encrypted repo",
            archive_log,
            self._bm(
                f"config -a {archive} -r enc --encrypted {self.enc_flags_inline} "
                f"--exclude-data {excluded} --readme-author {author}"
            ),
            check_content=True,
        )
        self._probe(
            "config of the unencrypted repo",
            archive_log,
            self._bm(f"config -a {archive} -r plain --exclude-data={excluded}"),
            check_content=True,
        )
        for repo in ("enc", "plain"):
            if not self.sec_exists(f"{archive}/{repo}"):
                self.fail(f"cbbackupmgr config did not create repo {repo}")

        self.log.info("Step 2: full and incremental backups of both repos")
        self._backup("enc", True)
        self._probe(
            "backup of the unencrypted repo (-p)",
            plain_log,
            self._bm(
                f"backup -a {archive} -r plain -c {self.cluster_url} -u {self.user} -p {self.password} "
                f"--no-progress-bar{self.ssl_flags}"
            ),
            check_content=False,
        )
        self._load(self.num_value_docs, bulk=False)
        self._backup("enc", True)
        self._backup("plain", False)

        # Passphrase-form and bogus-KMS probes get their own archive:
        # collect-logs mounts every repo in an archive, so repos with other
        # passphrases (or bogus KMS flags) would make it fail on the main one
        probe_archive = f"{archive}_probe"
        probe_log = f"{probe_archive}/logs/backup-0.log"
        self.shell.execute_command(f"rm -rf {probe_archive}; mkdir -p {probe_archive}")
        self._must_succeed(
            "config of the probe archive", self._bm(f"config -a {probe_archive} -r plain"), "created successfully"
        )

        self.log.info("Step 3: passphrase forms on passphrase repos")
        dash = tokens.new(tokens.SECRET, "Pd", "passphrase starting with '-'")
        single = tokens.new(tokens.SECRET, "Ps", "passphrase given as -passphrase (one dash)")
        self._probe(
            "config with --passphrase -<value>",
            probe_log,
            self._bm(f"config -a {probe_archive} -r ppdash --encrypted --passphrase -{dash}"),
            check_content=True,
        )
        self._probe(
            "config with -passphrase <value>",
            probe_log,
            self._bm(f"config -a {probe_archive} -r ppsingle --encrypted -passphrase {single}"),
            check_content=True,
        )
        self._probe(
            "info with --passphrase=-<value>",
            probe_log,
            self._bm(f"info -a {probe_archive} -r ppdash --passphrase=-{dash}"),
            check_content=True,
        )
        self._probe(
            "remove with -passphrase <value>",
            probe_log,
            self._bm(f"remove -a {probe_archive} -r ppsingle -passphrase {single}"),
            check_content=True,
        )
        self._probe(
            "remove with --passphrase -<value>",
            probe_log,
            self._bm(f"remove -a {probe_archive} -r ppdash --passphrase -{dash}"),
            check_content=True,
        )

        self.log.info("Step 4: info and examine (archive-level log)")
        self._probe(
            "info of the encrypted repo",
            archive_log,
            self._bm(f"info -a {archive} -r enc {self.enc_flags} --collection-string {collection}"),
            check_content=True,
        )
        self._probe(
            "info --json of the encrypted repo, inline forms",
            archive_log,
            self._bm(f"info -a {archive} -r enc {self.enc_flags_inline} --json --collection-string={self.bkt}"),
            check_content=True,
        )
        self._probe(
            "info of the encrypted repo, single-dash forms",
            archive_log,
            self._bm(f"info -a {archive} -r enc {self.enc_flags_single} -collection-string {self.bkt}.{self.scope}"),
            check_content=True,
        )
        self._probe(
            "info of the unencrypted repo",
            archive_log,
            self._bm(f"info -a {archive} -r plain --collection-string {collection}"),
            check_content=True,
        )
        self._probe(
            "examine of the encrypted repo",
            archive_log,
            self._bm(
                f"examine -a {archive} -r enc {self.enc_flags} --collection-string {collection} "
                f"-k {self.key_prefix}v1 --no-value"
            ),
            check_content=True,
        )
        self._probe(
            "examine of the encrypted repo, inline forms",
            archive_log,
            self._bm(
                f"examine -a {archive} -r enc {self.enc_flags_inline} --collection-string={default_coll} "
                f"--key={self.key_prefix}dv2 --no-value"
            ),
            check_content=True,
        )
        self._probe(
            "examine of the unencrypted repo, single-dash forms",
            archive_log,
            self._bm(
                f"examine -a {archive} -r plain -collection-string {collection} -key {self.key_prefix}v3 --no-value"
            ),
            check_content=True,
        )

        self.log.info("Step 5: collect-logs (salt, proxy, KMS flags)")
        salt = tokens.new(tokens.SECRET, "Sa", "redaction salt (--salt)")
        proxy_password = tokens.new(tokens.SECRET, "Px", "proxy password inside the --upload-proxy URL")
        bundle_main = f"{self.bundle_dir}/main"
        self.shell.execute_command(f"mkdir -p {bundle_main}")
        self._probe(
            "collect-logs with --salt and --upload-proxy",
            archive_log,
            self._bm(
                f"collect-logs -a {archive} -o {bundle_main} {self.enc_flags} --redact --salt {salt} "
                f"--upload-proxy http://proxyuser:{proxy_password}@127.0.0.1:9"
            ),
            check_content=True,
        )

        # Only an archive with no encrypted repos accepts bogus KMS flags; by
        # now the probe archive holds only an unencrypted one
        bundle_km = f"{self.bundle_dir}/km"
        self.shell.execute_command(f"mkdir -p {bundle_km}")
        km_key_id = tokens.new(tokens.SECRET, "Ka", "--km-access-key-id value")
        km_secret = tokens.new(tokens.SECRET, "Ks", "--km-secret-access-key value (inline)")
        km_refresh = tokens.new(tokens.SECRET, "Kr", "--km-refresh-token value starting with '-'")
        km_url = tokens.new(tokens.TAGGED, "Ku", "--km-key-url alias")
        salt_inline = tokens.new(tokens.SECRET, "Sb", "redaction salt (--salt=value)")
        self._probe(
            "collect-logs with KMS flags in every form",
            probe_log,
            self._bm(
                f"collect-logs -a {probe_archive} -o {bundle_km} --km-key-url "
                f"awskms://alias/{km_url} --km-access-key-id {km_key_id} "
                f"--km-secret-access-key={km_secret} --km-refresh-token "
                f"-{km_refresh} --redact --salt={salt_inline}"
            ),
            check_content=True,
        )

        self.log.info("Step 6: credential forms (unencrypted repo log)")
        wrong_inline = tokens.new(tokens.SECRET, "Wa", "wrong password (--password=value)")
        wrong_single = tokens.new(tokens.SECRET, "Wb", "wrong password (-password value)")
        wrong_dash = tokens.new(tokens.SECRET, "Wc", "wrong password starting with '-' (-p -x)")
        for label, credentials in (
            ("--password=", f"--password={wrong_inline}"),
            ("-password", f"-password {wrong_single}"),
            ("-p -<value>", f"-p -{wrong_dash}"),
        ):
            self._probe(
                f"backup with a wrong password ({label})",
                plain_log,
                self._bm(
                    f"backup -a {archive} -r plain -c {self.cluster_url} -u {self.user} {credentials} "
                    f"--no-progress-bar{self.ssl_flags}"
                ),
                check_content=False,
            )
        token = tokens.new(tokens.SECRET, "Ta", "--auth-token value")
        token_inline = tokens.new(tokens.SECRET, "Tb", "--auth-token=value starting with '-'")
        for label, credentials in (
            ("--auth-token", f"--auth-token {token}"),
            ("--auth-token=-<value>", f"--auth-token=-{token_inline}"),
        ):
            self._probe(
                f"backup with {label}",
                plain_log,
                self._bm(
                    f"backup -a {archive} -r plain -c {self.https_url} --no-ssl-verify {credentials} --no-progress-bar"
                ),
                check_content=False,
            )
        key_passwords = [
            tokens.new(tokens.SECRET, "Kp", "--client-key-password value"),
            tokens.new(tokens.SECRET, "Kq", "--client-key-password=value (inline)"),
        ]
        p12_passwords = [
            tokens.new(tokens.SECRET, "Cp", "--client-cert-password value"),
            tokens.new(tokens.SECRET, "Cq", "--client-cert-password=value (inline)"),
        ]
        cert_dir = self._make_client_certs(key_passwords, p12_passwords)
        if cert_dir:
            for label, credentials in (
                (
                    "--client-key-password",
                    f"--client-cert {cert_dir}/cert.pem "
                    f"--client-key {cert_dir}/key0.p8 --client-key-password {key_passwords[0]}",
                ),
                (
                    "--client-key-password=",
                    f"--client-cert {cert_dir}/cert.pem "
                    f"--client-key {cert_dir}/key1.p8 --client-key-password={key_passwords[1]}",
                ),
                (
                    "--client-cert-password",
                    f"--client-cert {cert_dir}/cert0.p12 --client-cert-password {p12_passwords[0]}",
                ),
                (
                    "--client-cert-password=",
                    f"--client-cert {cert_dir}/cert1.p12 --client-cert-password={p12_passwords[1]}",
                ),
            ):
                self._probe(
                    f"backup with {label}",
                    plain_log,
                    self._bm(
                        f"backup -a {archive} -r plain -c {self.https_url} "
                        f"--no-ssl-verify {credentials} --no-progress-bar"
                    ),
                    check_content=False,
                )
        # Env credentials: the backup must succeed (so they were used) and
        # the password must not be logged
        output = self._probe(
            "backup with CB_USERNAME / CB_PASSWORD",
            plain_log,
            self._bm(f"backup -a {archive} -r plain -c {self.cluster_url} --no-progress-bar{self.ssl_flags}"),
            check_content=False,
            env={"CB_USERNAME": self.user, "CB_PASSWORD": self.password},
        )
        self.sec_findings.check(
            any("Backup completed successfully" in line for line in output),
            "PRECONDITION",
            "backup with CB_USERNAME/CB_PASSWORD did not complete, so the "
            f"environment credentials may not have been used: {output[-4:]}",
        )

        self.log.info("Step 7: restore and merge")
        filter_keys = tokens.new(tokens.CONTENT, "Fk", "--filter-keys expression", redact=True)
        filter_values = tokens.new(tokens.CONTENT, "Fv", "--filter-values expression", redact=True)
        restore_args = (
            f"-c {self.cluster_url} -u {self.user} -p {self.password} --map-data {self.bkt}={self.target} --filter-keys {filter_keys} "
            f"--filter-values {filter_values} --include-data {collection} "
            f"--no-progress-bar{self.ssl_flags}"
        )
        # Target bucket does not exist, so nothing is restored; the command
        # line is logged first
        self._probe(
            "restore from the unencrypted repo",
            plain_log,
            self._bm(f"restore -a {archive} -r plain {restore_args}"),
            check_content=False,
        )
        self.sec_run(
            self._bm(f"restore -a {archive} -r enc {restore_args} {self.enc_flags}"), "restore from the encrypted repo"
        )
        self._must_succeed(
            "merge of the encrypted repo",
            self._bm(f"merge -a {archive} -r enc {self.enc_flags} --start oldest --end latest --no-progress-bar"),
            "Merge completed successfully",
        )

        if self.repo_encryption == "passphrase":
            self.log.info("Step 8: wrong passphrase")
            wrong = tokens.new(tokens.SECRET, "Wp", "wrong passphrase")
            before = self.sec_line_count(archive_log)
            cluster_args = f"-c {self.cluster_url} -u {self.user} -p {self.password}{self.ssl_flags}"
            for args in (
                f"info -a {archive} -r enc --passphrase {wrong}",
                f"examine -a {archive} -r enc --passphrase {wrong} --collection-string {collection} -k x",
                f"backup -a {archive} -r enc --passphrase {wrong} {cluster_args}",
                f"restore -a {archive} -r enc --passphrase {wrong} {cluster_args}",
            ):
                output, error = self.sec_run(self._bm(args), f"{args.split(' ')[0]} with a wrong passphrase")
                self.sec_findings.check(
                    "passphrase does not match" in "\n".join(output + error),
                    "PRECONDITION",
                    f"'{args.split(' ')[0]}' with a wrong passphrase did not fail with 'passphrase does not "
                    f"match': {(output + error)[-3:]}",
                )
            new_lines = self.sec_lines_after(archive_log, before)
            leaked = [line for line in new_lines if wrong in line][:2]
            self.sec_findings.check(
                not leaked, "SECRET-WRITTEN", f"the wrong passphrase is in the archive-level log: {leaked}"
            )

        self.log.info("Step 9: scan the archive")
        archive_logs = f"{archive}/logs"
        self.sec_scan(
            "archive-level logs",
            [archive_logs, f"{probe_archive}/logs"],
            [SecurityTokens.CONTENT],
            "CONTENT-IN-PLAINTEXT",
            "Archive-level logs are never encrypted (MB-74352).",
            with_base64=True,
        )
        self.sec_scan(
            "archive", [archive, probe_archive], [SecurityTokens.SECRET], "SECRET-WRITTEN", "No file may hold a secret."
        )
        roots, skip = self._content_roots(["plain"])
        self.sec_scan(
            "encrypted repository at rest",
            roots,
            [SecurityTokens.CONTENT],
            "CONTENT-IN-PLAINTEXT",
            "Outside the unencrypted repo, nothing in the archive may hold repository contents in the clear.",
            exclude_prefixes=skip,
            with_base64=True,
        )
        for path in self.sec_paths_naming([archive], self.sec_tokens.values(SecurityTokens.CONTENT)):
            self.sec_findings.add("NAME-IN-PATH", f"{path} names repository contents")
        enc_logs = self.sec_list(f"{archive}/enc/logs/*.log")
        self.sec_findings.check(
            bool(enc_logs), "PRECONDITION", f"the encrypted repo has no logs under {archive}/enc/logs"
        )
        for path in enc_logs:
            self.sec_findings.check(
                self.sec_is_encrypted_file(path), "ENCRYPTION", f"{path} is not in the Couchbase encrypted file format"
            )
        self.sec_check_no_world_access("archive", archive)

        self.log.info("Step 10: collect-logs bundles")
        for bundle_root in (bundle_main, bundle_km):
            bundles = self.sec_list(f"{bundle_root}/*.zip")
            self.sec_findings.check(
                any("redacted-" in path for path in bundles) and any("redacted-" not in path for path in bundles),
                "PRECONDITION",
                f"collect-logs --redact did not leave both bundles in {bundle_root}: {bundles}",
            )
            for bundle in bundles:
                if "redacted-" in posixpath.basename(bundle):
                    self.sec_check_bundle(
                        "redacted collect-logs bundle",
                        bundle,
                        {t: t for t in tokens.redactable()},
                        "REDACTION",
                        "the redacted bundle",
                    )
                else:
                    self.sec_check_bundle(
                        "collect-logs bundle",
                        bundle,
                        {t: t for t in tokens.values(tokens.SECRET)},
                        "SECRET-IN-BUNDLE",
                        "the bundle",
                    )
        self.sec_check_outputs()

        self.log.info("Step 11: collect-logs with its default output dir")
        before = set(self.sec_list(f"{archive_logs}/*.zip"))
        self._must_succeed(
            "collect-logs into the archive",
            self._bm(f"collect-logs -a {archive} {self.enc_flags} --redact"),
            "succeeded",
        )
        written = sorted(set(self.sec_list(f"{archive_logs}/*.zip")) - before)
        self.sec_findings.check(
            bool(written), "PRECONDITION", f"collect-logs without --output-dir wrote no bundle into {archive_logs}"
        )
        content = tokens.with_base64(tokens.CONTENT)
        for bundle in written:
            self.sec_check_bundle(
                "collect-logs without --output-dir",
                bundle,
                content,
                "CONTENT-IN-PLAINTEXT",
                "an unencrypted bundle written into the archive's archive-level logs directory",
            )
        self.sec_finish()

    # ------------------------------------------------------------------
    # Test 2
    # ------------------------------------------------------------------
    def _restore_cmd(self, repo, encrypted, extra=""):
        enc_flags = f" {self.enc_flags}" if encrypted else ""
        return self._bm(
            f"restore -a {self.archive} -r {repo} -c {self.cluster_url} -u {self.user} -p {self.password} "
            f"--map-data {self.bkt}={self.target} --no-progress-bar{self.ssl_flags}{enc_flags} {extra}"
        )

    def _flush_target(self):
        if not self.bucket_util.flush_bucket(self.cluster, self.target_bucket):
            self.fail(f"Could not flush {self.target}")
        self._wait_items(self.target, 0)

    def _interrupt_restore(self, repo, encrypted):
        ready = f"{self.archive}/{repo}/.restore/ranges/*/range_*.json"
        for attempt in range(1, 4):
            self._flush_target()
            status = self.sec_interrupt(self._restore_cmd(repo, encrypted, "-t 1"), ready)
            if status == "KILLED":
                return True
            self.log.warning(f"Attempt {attempt} to interrupt the restore of {repo}: {status}")
        self.sec_findings.add(
            "PRECONDITION", f"Could not interrupt the restore of {repo}: it ended before {ready} appeared, three times"
        )
        return False

    def _check_interrupted_restore(self, repo, encrypted):
        names = self.sec_tokens.values(SecurityTokens.CONTENT)
        restore_dir = f"{self.archive}/{repo}/.restore"
        for path in self.sec_paths_naming([self.archive], names):
            self.sec_findings.add(
                "NAME-IN-PATH",
                f"interrupted restore of {repo} left {path}, which names repository contents (MB-74352)",
                key=("NAME-IN-PATH", path),
            )
        ranges = [posixpath.basename(path) for path in self.sec_list(f"{restore_dir}/ranges/*")]
        self.sec_findings.check(
            bool(ranges),
            "PRECONDITION",
            f"interrupted restore of {repo} left no {restore_dir}/ranges/<bucket> directory",
        )
        for name in ranges:
            self.sec_findings.check(
                name == self.bucket_uuid,
                "NAME-IN-PATH",
                f"interrupted restore of {repo} left {restore_dir}/ranges/{name}; expected only "
                f"the bucket UUID {self.bucket_uuid}",
            )
        if encrypted:
            self.sec_scan(
                f"interrupted restore of {repo}",
                [restore_dir],
                [SecurityTokens.CONTENT],
                "CONTENT-IN-PLAINTEXT",
                "Restore state of an encrypted repo must not hold repository contents in the clear.",
                with_base64=True,
            )

    def _resume_or_purge(self, repo, encrypted, flag):
        output, error = self.sec_run(self._restore_cmd(repo, encrypted, flag), f"restore {flag} of {repo}")
        text = "\n".join(output + error)
        if self.sec_findings.check(
            "Restore completed successfully" in text,
            "RECOVERY",
            f"restore {flag} of {repo} after an interrupted restore failed: {(output + error)[-4:]}",
        ):
            self._wait_items(self.target, self.expected_items)

    def test_cbbackupmgr_error_paths_and_interrupted_operations_leak_no_repository_names(self):
        """Check what cbbackupmgr leaves behind when something goes wrong:

        1. info --backup with a bucket, scope or collection missing from
           the backup (encrypted and unencrypted repos): neither the error
           nor the archive-level log names it or the bucket/scope it was
           looked up in.
        2. info and collect-logs on an encrypted repo with an unreadable
           bucket log the bucket's UUID, never its name (an unencrypted repo
           still logs the name, proving the error was hit).
        3. An interrupted restore leaves only <repo>/.restore/ranges/<bucket
           uuid>: nothing named after a bucket, scope or collection and
           (encrypted repo) no repository contents in the clear. A plain
           re-run refuses; --resume and --purge each complete and restore
           every doc.
        4. An interrupted backup or merge of an encrypted repo leaves
           nothing in the clear; backup --purge and a re-run merge then
           complete.
        5. Afterwards: no secret anywhere in the archive; no repository
           contents outside the unencrypted repos and archive-level logs; no
           path names repository contents.
        """
        archive = self.archive
        tokens = self.sec_tokens
        archive_log = f"{archive}/logs/backup-0.log"
        names = [self.bkt, self.scope, self.coll]

        self.log.info("Step 1: repos, backups and the restore target")
        for repo, encrypted in (("enc", True), ("plain", False), ("encbroken", True), ("plainbroken", False)):
            self._must_succeed(
                f"config of {repo}",
                self._bm(f"config -a {archive} -r {repo}" + (f" --encrypted {self.enc_flags}" if encrypted else "")),
                "created successfully",
            )
            self._backup(repo, encrypted)
        self.target_bucket = self._create_bucket(self.target)
        self._create_collections(self.target_bucket)

        self.log.info("Step 2: info with names missing from the backup")
        missing = [
            tokens.new(tokens.CONTENT, prefix, description)
            for prefix, description in (
                ("mbkt", "bucket name missing from the backup"),
                ("mscp", "scope name missing from the backup"),
                ("mcol", "collection name missing from the backup"),
            )
        ]
        cases = (
            ("bucket", ".".join(missing)),
            ("scope", f"{self.bkt}.{missing[1]}"),
            ("collection", f"{self.bkt}.{self.scope}.{missing[2]}"),
        )
        for repo, encrypted in (("enc", True), ("plain", False)):
            backup = self._backups_of(repo)[0]
            for level, collection_string in cases:
                label = f"info --backup of {repo} with a missing {level}"
                before = self.sec_line_count(archive_log)
                output, error = self.sec_run(
                    self._bm(
                        f"info -a {archive} -r {repo}{' ' + self.enc_flags if encrypted else ''} --backup {backup} "
                        f"--collection-string {collection_string}"
                    ),
                    label,
                )
                printed = "\n".join(output + error)
                logged = "\n".join(self.sec_lines_after(archive_log, before))
                self.sec_findings.check(
                    f"{level} not found" in printed,
                    "PRECONDITION",
                    f"{label} did not fail with '{level} not found': {(output + error)[-3:]}",
                )
                for name in names + missing:
                    self.sec_findings.check(
                        name not in printed,
                        "NAME-IN-ERROR",
                        f"{label}: the error names {tokens.describe(name)}: {printed[-300:]}",
                    )
                    self.sec_findings.check(
                        name not in logged,
                        "CONTENT-IN-PLAINTEXT",
                        f"{label}: the archive-level log names {tokens.describe(name)}: {logged[-400:]}",
                    )

        self.log.info("Step 3: unreadable bucket")
        bundle_dir = f"{self.bundle_dir}/broken"
        self.shell.execute_command(f"mkdir -p {bundle_dir}")
        for repo, encrypted in (("encbroken", True), ("plainbroken", False)):
            manifest = f"{archive}/{repo}/{self._backups_of(repo)[0]}/{self.bucket_uuid}/data/.collection_manifest"
            if not self.sec_exists(manifest):
                self.sec_findings.add(
                    "PRECONDITION", f"{manifest} does not exist, so the unreadable bucket case was not run for {repo}"
                )
                continue
            self.shell.execute_command(f"echo corrupted > {manifest}")
            flags = " " + self.enc_flags if encrypted else ""
            before = self.sec_line_count(archive_log)
            for subcommand, extra in (("info", ""), ("info", " --json"), ("collect-logs", f" -o {bundle_dir}")):
                self.sec_run(
                    self._bm(f"{subcommand} -a {archive} -r {repo}{flags}{extra}"),
                    f"{subcommand} of {repo} with an unreadable bucket",
                )
            new_lines = self.sec_lines_after(archive_log, before)
            errors = [line for line in new_lines if "ERRO" in line or "rror" in line]
            if encrypted:
                self.sec_findings.check(
                    any(self.bucket_uuid in line for line in errors),
                    "PRECONDITION",
                    f"no error naming the bucket UUID {self.bucket_uuid} was logged for the "
                    f"unreadable bucket of {repo}: {errors[-3:]}",
                )
                for name in names:
                    leaked = [line for line in new_lines if name in line][:2]
                    self.sec_findings.check(
                        not leaked,
                        "CONTENT-IN-PLAINTEXT",
                        f"info/collect-logs on {repo} with an unreadable bucket log {tokens.describe(name)} "
                        f"(MB-74352: encrypted repos log the UUID): {leaked}",
                    )
            else:
                self.sec_findings.check(
                    any(self.bkt in line for line in errors),
                    "PRECONDITION",
                    f"the unreadable bucket of {repo} logged no error naming the "
                    f"bucket, so the encrypted case proves nothing: {errors[-3:]}",
                )

        self.log.info("Step 4: interrupted restores")
        for repo, encrypted in (("enc", True), ("plain", False)):
            if not self._interrupt_restore(repo, encrypted):
                continue
            self._check_interrupted_restore(repo, encrypted)
            output, error = self.sec_run(
                self._restore_cmd(repo, encrypted), f"restore of {repo} after an interrupted restore"
            )
            self.sec_findings.check(
                "--resume" in "\n".join(output + error),
                "RECOVERY",
                f"a plain restore of {repo} after an interrupted one did not ask "
                f"for --resume / --purge: {(output + error)[-3:]}",
            )
            self._resume_or_purge(repo, encrypted, "--resume")
            if self._interrupt_restore(repo, encrypted):
                self._check_interrupted_restore(repo, encrypted)
                self._resume_or_purge(repo, encrypted, "--purge")

        self.log.info("Step 5: interrupted backup and merge")
        self._must_succeed(
            "config of encint",
            self._bm(f"config -a {archive} -r encint --encrypted {self.enc_flags}"),
            "created successfully",
        )
        status = self.sec_interrupt(
            self._bm(
                f"backup -a {archive} -r encint -c {self.cluster_url} -u {self.user} -p {self.password} -t 1 "
                f"--no-progress-bar{self.ssl_flags} {self.enc_flags}"
            ),
            f"{archive}/encint/20*/*/data/data_*",
        )
        self.sec_findings.check(
            status == "KILLED", "PRECONDITION", f"the backup of encint was not interrupted: {status}"
        )
        roots, skip = self._content_roots(["plain", "plainbroken"], skip_archive_logs=True)
        self.sec_scan(
            "interrupted backup",
            roots,
            [SecurityTokens.CONTENT],
            "CONTENT-IN-PLAINTEXT",
            "An interrupted backup of an encrypted repo must not leave repository contents in the clear.",
            exclude_prefixes=skip,
            with_base64=True,
        )
        self._backup("encint", True, "--purge")
        self._load(2 * self.num_value_docs, bulk=False)
        self._backup("encint", True)
        status = self.sec_interrupt(
            self._bm(
                f"merge -a {archive} -r encint {self.enc_flags} --start oldest --end latest -t 1 --no-progress-bar"
            ),
            f"{archive}/encint/.merge/*",
        )
        self.sec_findings.check(
            status == "KILLED", "PRECONDITION", f"the merge of encint was not interrupted: {status}"
        )
        self.sec_scan(
            "interrupted merge",
            roots,
            [SecurityTokens.CONTENT],
            "CONTENT-IN-PLAINTEXT",
            "An interrupted merge of an encrypted repo must not leave repository contents in the clear.",
            exclude_prefixes=skip,
            with_base64=True,
        )
        output, error = self.sec_run(
            self._bm(f"merge -a {archive} -r encint {self.enc_flags} --start oldest --end latest --no-progress-bar"),
            "merge of encint after an interrupted merge",
        )
        self.sec_findings.check(
            "Merge completed successfully" in "\n".join(output + error),
            "RECOVERY",
            f"merge after an interrupted merge failed: {(output + error)[-4:]}",
        )

        self.log.info("Step 6: scan the archive")
        for path in self.sec_paths_naming([archive], tokens.values(SecurityTokens.CONTENT)):
            self.sec_findings.add("NAME-IN-PATH", f"{path} names repository contents", key=("NAME-IN-PATH", path))
        self.sec_scan(
            "archive",
            roots,
            [SecurityTokens.CONTENT],
            "CONTENT-IN-PLAINTEXT",
            "Outside the unencrypted repos, nothing in the archive may hold repository contents in the clear.",
            exclude_prefixes=skip,
            with_base64=True,
        )
        self.sec_scan("archive", [archive], [SecurityTokens.SECRET], "SECRET-WRITTEN", "No file may hold a secret.")
        self.sec_check_outputs()
        self.sec_finish()
