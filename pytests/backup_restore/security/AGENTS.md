---
name: backup-restore-security-agent
description: >
  Security tests for cbbackupmgr and cbcontbk: secrets (passwords,
  passphrases, KMS/object store keys, tokens, salts, proxy credentials) and
  repository contents (bucket/scope/collection names, keys, values) must not
  leak into anything either tool writes in the clear. Grew out of MB-74352;
  covers it and more.
model: inherit
---

# pytests/backup_restore/security

## Purpose

Find secret and repository-content leaks in everything the backup tools
write: logs, support bundles, archive, continuous backup location, staging
and temp dirs, interrupted-operation leftovers, error messages, tool output.

↑ [backup_restore](../) → root [AGENTS.md](../../../AGENTS.md)

---

## Files

| File | Class / symbols | Purpose |
|---|---|---|
| `backup_security_utils.py` | `SecurityTokens`, `LeakFindings`, `BackupSecurityHelpers` (mixin), `masked_markers()`, `base64_variants()`, `MASKED_FLAGS` | Shared by both tools' tests: plant tokens, run commands, grep the node, open zip bundles, interrupt processes, collect findings |
| `cbbackupmgr_security.py` | `CbBackupMgrSecurityTest(ClusterSetup, BackupSecurityHelpers)` | 2 cbbackupmgr tests |
| `../continuous_backup/continuous_backup_security.py` | `ContinuousBackupSecurityTest(ContinuousBackupBase, BackupSecurityHelpers)` | 2 cbcontbk tests (kept with the other continuous backup tests) |

Confs: `conf/backup_restore/backup_security.conf` (cbbackupmgr),
`conf/backup_restore/continuous_backup_security.conf` (cbcontbk).

---

## How the tests work

1. **Plant tokens.** Every secret and piece of repository content is a
   unique random string (`SecurityTokens`): backup user's password (a
   dedicated user, since `password` cannot be grepped), passphrase, KMS /
   object store credentials, salts, proxy password, fake values for every
   secret flag form, bucket/scope/collection names, key prefixes, doc
   values, filter expressions, restore target. Kinds:
   - SECRET: never written anywhere
   - CONTENT: never readable where the backup is encrypted, nor in
     archive-level logs
   - TAGGED: may stay inside `<ud>` in a log; must not survive redaction
2. **Drive the tools** in every flag form: `--flag value`, `--flag=value`,
   `-flag value` (one dash), values starting with `-`, env vars
   (`CB_USERNAME` / `CB_PASSWORD`).
3. **Search** wherever the tools write: `grep -raoF` on the node (plain and
   base64), `find` for path names, zip bundles opened locally, `head -c 21`
   for the encrypted-file magic, `find -printf %m` for modes. Each probe also
   checks that its command line was logged with every masked flag shown as
   `*****` (`masked_markers()`); a probe that checked nothing fails as
   PRECONDITION instead of passing.
4. **Collect findings** (`LeakFindings`); fail once at the end with all of
   them. Areas: SECRET-WRITTEN, SECRET-IN-OUTPUT, SECRET-IN-BUNDLE, MASKING,
   CONTENT-IN-PLAINTEXT, CONTENT-WITHOUT-KEY, NAME-IN-PATH, NAME-IN-ERROR,
   REDACTION, ENCRYPTION, PERMISSIONS, RECOVERY, PRECONDITION.

## Where the tools write (8.5.0-1510, later changes noted)

| Writer | Where | Encrypted? |
|---|---|---|
| cbbackupmgr config, info, examine, collect-logs, remove | `<archive>/logs/backup-N.log` (archive-level) | Never |
| cbbackupmgr backup, restore, merge, compact, worm | `<archive>/<repo>/logs/backup-N.log` | Encrypted repo only |
| cbbackupmgr with a wrong / missing passphrase | nothing (fails before logging) | - |
| cbbackupmgr collect-logs | `-o` dir, default `<archive>/logs`: `cbbackupmgr-collectinfo-*.zip` (+ `redacted-*` with `--redact`) | Never; holds repo logs and metadata **decrypted** |
| cbbackupmgr restore state | `<archive>/<repo>/.restore/{.restore_status,<backup>/plan.json,ranges/<bucket uuid>/range_N.json}`; removed on success | plan.json encrypted for an encrypted repo |
| cbcontbk restore, restore-continuous, collect-logs | `<-d tmp dir>/logs/<command>-0.log`, created 0755 / 0644 (0770 / 0640 since 8.5.0-1544, MB-75620) | Restore log since 8.5.0-1566 (MB-75627), when given a KMS key; collect-logs given the key decrypts it into its bundle. If KMS can't wrap the log key: plaintext, with a warning |
| cbcontbk restore state | `<tmp dir>/.restore/...` (same layout), `<tmp dir>/downloads/<vb>/...` | - |
| cbcontbk info | nothing | - |
| cbcontbk backup daemon (ns_server) | `<logs>/cont_backup.log`, staging `<data path>/@continuous_backup` | Server log encryption |

tools-common log masking (`core/log/args.go`, v2.1.4 = MB-74352, in 8.5.0-1319):
- masked: `-p/--password`, `--obj-access-key-id`, `--obj-secret-access-key`,
  `--obj-refresh-token`, `--km-access-key-id`, `--km-secret-access-key`,
  `--km-refresh-token`, `--passphrase`, `--auth-token`, `--salt`,
  `--client-cert-password`, `--client-key-password`, `-k/--key`,
  `--collection-string`, `--bucket`, `--include-data`, `--exclude-data`,
  `--include-buckets`, `--exclude-buckets`
- only `<ud>`-tagged: `-u/--username`, `--filter-keys`, `--filter-values`,
  `--km-key-url`
- neither: `--map-data`, `--upload-proxy`, `--customer`, `--obj-endpoint`

The other MB-74352 changes are in 8.5.0-1288 (backup changes 255059, 254931).

cbbackupmgr validates TLS / certificate / object store flags before logging,
so `--auth-token`, `--client-*-password` and `--obj-*` reach its logs only
with an https cluster, real certificate files and an object store archive.
cbcontbk logs first, so fake values against a nonexistent location suffice.

---

## Tests

### cbbackupmgr (`CbBackupMgrSecurityTest`)

Own bucket `<bkt>` with `<scope>.<coll>` (bulk + value docs),
`_default._default` and `<excl scope>.<excl coll>`; local archive
`<archive_dir>/security_<id>`; `repo_encryption=passphrase|kms`.

**`test_cbbackupmgr_logs_and_bundles_leak_no_secrets_or_repository_contents`**
1. config: encrypted (`--passphrase=`/KMS + `--exclude-data`), unencrypted (`--exclude-data=`).
2. Full + incremental backups of both.
3. Probe archive: `--passphrase -<v>`, `-passphrase <v>`, `--passphrase=-<v>` with config / info / remove.
4. info / examine with `--collection-string`, `-k`, `--key=`, single-dash forms.
5. collect-logs with `--salt`, `--upload-proxy http://u:<pw>@...`; again with bogus `--km-*` in every form and `--salt=`.
6. Unencrypted repo log: wrong `--password=`, `-password`, `-p -<v>`; `--auth-token`, `--auth-token=-<v>` (https); `--client-key-password` / `=` (PKCS#8 key); `--client-cert-password` / `=` (PKCS#12, legacy algorithms); `CB_USERNAME`/`CB_PASSWORD`.
7. restore (`-p`, `--include-data`, `--map-data`, `--filter-*`) from both repos; merge.
8. Wrong passphrase on info / examine / backup / restore (passphrase mode).
9. Scans: archive-level logs (secrets, contents, base64); whole archive (secrets); archive minus unencrypted repo (contents, base64); path names; encrypted repo logs carry the magic; permissions.
10. Bundles: unredacted holds no secret; redacted holds no secret / `<ud>` data; no command echoes a secret.
11. collect-logs without `-o`: its bundle in `<archive>/logs` must not hold repository contents.

**`test_cbbackupmgr_error_paths_and_interrupted_operations_leak_no_repository_names`**
1. Repos enc / plain / encbroken / plainbroken; restore target bucket.
2. `info --backup` with a missing bucket, scope, collection: no name in the error or archive-level log (both repo kinds).
3. Corrupted `.collection_manifest`: info / info --json / collect-logs log the bucket UUID, not the name, for the encrypted repo; the unencrypted one must log the name (proves the error was hit).
4. Interrupted restore (kill -9 once `.restore/ranges/*/range_*.json` exists), both repo kinds: no path names contents; `ranges/` holds only the UUID; encrypted repo's restore state has no plaintext contents; plain re-run asks for `--resume`; `--resume` and (after a second interruption) `--purge` restore every doc.
5. Interrupted backup and merge of an encrypted repo: no plaintext contents left; `backup --purge` and a merge re-run complete.
6. Final archive scans (secrets, contents, path names).

### cbcontbk (`ContinuousBackupSecurityTest`)

Own bucket (EaR when ear_* is on) with continuous backup enabled; cbbackupmgr
base backup; more docs after it; waits until `cbcontbk info` covers them.

**`test_cbcontbk_logs_and_bundles_leak_no_secrets_or_repository_contents`**
1. restore / restore-continuous probes against a nonexistent location: `--password=`, `-password`, `-p -<v>`, `--auth-token`, `--auth-token=-<v>`, `--client-cert-password -<v>`, `--client-key-password=`, `--obj-*`, `--km-*` (every form), `--include-data`, `--exclude-data=`, `--map-data`, `--filter-keys`, `--filter-values=`. Given no KMS key, they log in plaintext by design, so only masking and secrets are checked. With KMS (`ear_contbk`): the repository-contents probe is also run with the key in `<probe>/with_key`; its log must be encrypted, with no plaintext contents.
2. collect-logs probes: `--salt`, `--salt=`, `--upload-proxy`, `--km-*`, `--obj-*`.
3. Real restore with real credentials (+ KMS / object store flags): completes, every doc restored, log masked. With KMS: log encrypted, no plaintext contents; its command line is checked in step 4's decrypted bundle (`_check_decrypted_restore_log`).
4. Real collect-logs: bundles (unredacted / redacted); nothing written into the location.
5. Server logs on every KV node hold no secret, except access key IDs: the Credential Store treats one as an identifier (`GET /settings/credentials` returns it, `debug.log` logs it; the secret key is masked in both). cbcontbk logs not world-readable; no secret echoed.

**`test_cbcontbk_data_at_rest_and_interrupted_restore_leak_no_repository_contents`**
1. Location and archive: no secret; encrypted: no contents (plain/base64) or names in paths; unencrypted location: bucket name must be found (proves the scan works).
2. Staging dir on every KV node: no secret; no contents when the location is encrypted.
3. Encrypted location: `cbcontbk info` without / with wrong KMS credentials shows no name; with the right ones lists the bucket.
4. Interrupted restore: only `.restore/ranges/<uuid>`, no names in paths, no plaintext contents in state or downloads (encrypted); plain re-run asks for `--resume`; `--resume` and `--purge` restore every doc.

---

## Known findings (found on 8.5.0-1510, status on 8.5.0-1586)

Product issues: the tests report them and fail. Do not weaken the checks to
make the tests pass.

| # | Tool | Finding | Reported as | Status |
|---|---|---|---|---|
| 1 | cbbackupmgr, cbcontbk | `collect-logs --upload-proxy http://user:<password>@host` is logged unmasked (archive-level log / `<tmp>/logs/collect-logs-0.log`); the password survives into the redacted bundle meant for Support | SECRET-WRITTEN, SECRET-IN-BUNDLE, REDACTION | MB-75621, fixed in 8.5.0-1550 |
| 2 | cbbackupmgr | `collect-logs -a <archive> --passphrase/--km-*` without `-o` writes unencrypted bundles into `<archive>/logs` holding the encrypted repo's `plan.json`, `.collection_manifest`, `backup-meta.json` and repo logs **decrypted**: bucket/scope/collection names, `--filter-*` and `--map-data` values in plaintext inside the archive (same class as MB-74352) | CONTENT-IN-PLAINTEXT (test 1 step 11) | Open. Of the four filed MBs it is the one with no fix commit up to 8.5.0-1589 (MB-75625) |
| 3 | cbcontbk | `<tmp dir>/logs` is created 0755 and its logs 0644 (world-readable); cbbackupmgr's are 0770 / 0640 | PERMISSIONS | MB-75620, fixed in 8.5.0-1544 |
| 4 | cbcontbk | `<tmp dir>/logs/restore-0.log` is plaintext even with an encrypted location / archive and holds `--map-data` names, `--filter-keys` / `--filter-values` values (only `<ud>`-tagged) and bucket names in messages | CONTENT-IN-PLAINTEXT | MB-75627, fixed in 8.5.0-1566: a restore given a KMS key encrypts its log. Without a key it stays plaintext by design |

Not a finding: ns_server's `debug.log` logs each Credential Store entry with its
`access_key_id` in clear and `secret_access_key` as `********`
(`chronicle_kv_log`). `GET /settings/credentials` returns the same, so the
server treats an access key ID as an identifier; test 1 step 5 skips them.

Verified fixed on 1510 (tests pass these checks):
- every masked flag in every form (`--x=v`, `-x v`, values starting with
  `-`, env vars) in archive-level, repo and cbcontbk logs
- `info --backup` errors name nothing
- an unreadable bucket of an encrypted repo is logged by UUID
- interrupted restores (cbbackupmgr, cbcontbk) leave only
  `.restore/ranges/<uuid>`, refuse a plain re-run, complete with `--resume`
  / `--purge`
- interrupted backups and merges leave nothing in the clear
- an encrypted repo holds no plaintext names, keys or values (also base64);
  its logs are encrypted
- wrong passphrases fail before anything is logged and are not echoed
- `CB_USERNAME` / `CB_PASSWORD` are never logged
- cbbackupmgr's archive is not world-accessible

---

## Gotchas

- Tokens must not appear in any scanned path (archive, location and tmp dirs
  are random), or a path would match itself.
- The archive-level log is shared by every repo and collect-logs mounts every
  repo of an archive, so repos with another passphrase or bogus KMS flags get
  a separate probe archive.
- Encrypted-repo `restore` and `merge` log only to the encrypted repo log;
  their command lines can be checked only via a decrypted collect-logs bundle.
  The same goes for a cbcontbk restore given a KMS key (8.5.0-1566+).
- Test 2 step 3's unencrypted-repo control logs the bucket name by design, so
  test 2's archive-wide scans skip `<archive>/logs` (checked per command
  instead).
- Interrupting a restore: range files appear at plan time, before data moves,
  so the kill lands reliably; a restore that ends first gets 3 attempts in
  all, then is reported (PRECONDITION).
