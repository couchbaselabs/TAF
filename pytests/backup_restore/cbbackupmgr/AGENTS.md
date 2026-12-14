---
name: cbbackupmgr-tests-agent
description: >
  General cbbackupmgr tests (traditional backup archives on object stores
  and local filesystems). First area: repository isolation (MB-74864),
  every command stays inside the repository and archive it was given.
model: inherit
---

# pytests/backup_restore/cbbackupmgr

## Purpose

Home for general cbbackupmgr tests. Each test owns a dataset and an archive
root on the store `cbbackup_test` selects, and checks every command three
ways:
- reported: `info --json`, exit code, message
- stored: every object/file under the test root, grouped by archive and
  repository
- restored: docs per collection

↑ [backup_restore](../) → root [AGENTS.md](../../../AGENTS.md)

---

## Files

| File | Class | Purpose |
|---|---|---|
| `cbbackupmgr_base.py` | `CbBackupMgrBase(CollectionBase)` | Shared base: dataset (one bucket, one collection per repository, distinct counts), archive root, per-archive staging dirs, masked cbbackupmgr runner, `info --json` parsing, stored-object inventory + per-repository comparison, interrupt, restore verification, problem collection |
| `repository_isolation_test.py` | `CbBackupMgrRepositoryIsolationTest(CbBackupMgrBase)` | 2 tests: repository/archive removal and existence checks (MB-74864); every backup-level operation |

Conf: `conf/backup_restore/cbbackupmgr_repository_isolation.conf` (3 nodes;
AWS P0, GCP / Azure / local P1).

---

## CbBackupMgrBase

| Area | Methods |
|---|---|
| Layout | `self.root` (object store: `backup_archive_dir`, unique per test, cleaned by `teardown_backup_locations`; local: `<archive_dir>/cbm_<uid>`), `archive(name)`, `staging(archive_name, view)` (one staging dir per archive; another `view` = another host) |
| Commands | `cbm(args, archive_name, view)` → `(rc, output)`; `cbm_command()` → command + masked log form; `cluster_args()`; `interrupt(args, archive_name, ready_glob)` kill -9 once the glob matches; `data_glob(archive_name, repo)` (staging `upload_manifest_*` on object stores, `data/*` locally) |
| Reported | `info()`, `backups_of()`, `repo_view()` → `{repo: [(backup, type, complete, items)]}`, `backup_names()` |
| Stored | `inventory()` (object keys / files with sizes), `owner()`, `snapshot(repo_names)`, `check_untouched(label, before, after, changed_owners)` (ignores repository logs, which read-only commands may rewrite or upload; archive version files must stay) |
| Data | `create_bucket()`, `add_collection()`, `load(collection, count, batch, size, update)` (cbc-pillowfight, keys `<collection>_<batch><20 digits>`), `counts()`, `wait_counts()`, `wait_source()`, `empty_restore_target()` (drops/re-creates collections; no flush), `verify_restore(label, archive_name, repo, expected)` (every other collection must stay 0, so a restore that pulls another repository's data fails) |
| Results | `check(ok, area, message)`, `finish()` (fails once with every problem) |

## Tests

### `test_remove_and_existence_checks_stay_inside_their_repository_and_archive`

Layout: `arch/{repo, repo2, repo_2, repo-2, repo.2, repository, rep, other}`,
`arch2/repo`, `arch-old/repo`, one full backup each.

1. info lists every repository with its backup and item count.
2. Names that only prefix existing repositories (`re`, `repo_`, `repo-`, `repo.`, `repos`): info / backup / restore / examine / remove fail, nothing changes (DirectoryExists).
3. Object stores: populate a second staging dir (`host2`).
4. `remove -r repo` (MB-74864): only `arch/repo` disappears; siblings, sibling archives, archive files intact; info lists them; each restores its own docs.
5. Every command on the removed `repo` fails and changes nothing.
6. Object stores: `host2` no longer lists `repo`; info / backup / restore / remove of `repo` from it fail without recreating or deleting anything.
7. Re-create `repo`: config + backup work, siblings untouched, restore correct.
8. `remove -r rep` (a prefix of other names): only `rep` goes.
9. Missing archive `arc` (prefix of `arch*`): every command fails, nothing created.
10. Every remaining repository restores its own docs.

### `test_backup_level_operations_stay_inside_their_repository`

`arch/repo` backs up its own collection + a bulk one (`bulk_docs`, default
200000 x 1 KiB); `arch/repo2`, `arch/repo_2`, `arch2/repo` hold a full and
an incremental backup each. Siblings must stay untouched after every step.

1. Full backup killed part way → info shows it incomplete.
2. backup without flags refuses ("did not finish properly"), changes nothing.
3. `backup --purge` → partial backup gone, one complete backup.
4. Incremental killed part way (bulk rewritten so it is large) → `backup --resume` completes.
5. examine finds repo's documents only in repo.
6. Ranged restores (`--start <first> --end <first>`, `--start <first> --end <second>`; restore needs both flags together).
7. `remove --backups <full>` refused while an incremental depends on it; `<incremental>` removes only it; then `<full>` leaves an empty repo.
8. merge of repo2 (local archives; object stores reject merge's flags and must stay untouched).
9. Every sibling restores its own documents.

---

## Product facts (8.5.0-1510)

- Cloud `DeleteDirectory` callers (from the binary's call graph): `remove -r <repo>` (`RemoteArchive.DeleteRepo`), `remove --backups` and `backup --purge` (`RemoteRepo.PurgeBackup`, the latter via `Archive.handlePreviousBackup`). Cloud `DirectoryExists` is called only by `RemoteArchive.loadRepo`, used whenever a command opens a remote archive.
- On 8.5.0-1424 (pre-fix) `remove -r repo` deleted `repo2`, `repo_2`, `repo-2` on S3, GCS and Azure; every other path above behaved the same on 1424 and 1510 (no visible DirectoryExists difference in cbbackupmgr).
- `merge` and `compact` reject object-store flags (`Unknown flag: --obj-region`): local archives only.
- `remove --backups` refuses to remove a backup another depends on ("Unsafe to remove backup(s) due to nondeleted dependent backup(s)").
- A remote archive needs its own staging dir ("existing staging directory is for another remote archive"); a running command holds the archive lock, so commands on one archive run one at a time.
- After `kill -9`, the next command removes the stale lock itself; the next backup asks for `--resume` or `--purge`.

## Gotchas

- `CloudProviderInterface.list_objects(archive, repo)` lists prefix `<archive>/<repo>` with no trailing '/', i.e. the MB-74864 shape itself; `inventory()` instead lists the whole unique test root and assigns keys to repositories by path.
- `CbBackupMgr` logs every command with the object-store secrets in it; `CbBackupMgrBase.cbm()` logs a masked form instead.
