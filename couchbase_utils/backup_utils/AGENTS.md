---
name: backup-utils-agent
description: >
  Utilities for backup and restore operations using cbbackupmgr and
  the Backup REST API. Manages backup repositories, archive operations,
  continuous backup, and restore monitoring.
model: inherit
---

# backup_utils

Backup/restore utilities for Couchbase Server clusters. Four classes:

1. **`BackupMgrUtil`** — cbbackupmgr CLI operations
2. **`ContinuousBackupUtil`** — continuous backup (PITR)
3. **`BackupToolRetrier`** — runs cbbackupmgr/cbcontbk backups and restores with `--resume`/`--purge` retries
4. **`BackupUtil`** — REST-based repo management

## Files

| File | Purpose |
|---|---|
| `backup_utils.py` | `BackupMgrUtil`, `ContinuousBackupUtil`, `BackupToolRetrier`, `BackupUtil` |

## BackupMgrUtil

- Inherits `CbBackupMgr`.
- Built from `cb_node` (**not** raw `shell_conn`) — opens its own `RemoteMachineShellConnection` internally.
- `__init__(cb_node, cloud_provider=None)`:
  - `cloud_provider` — any `couchbase_utils.cloud_provider_utils` provider (e.g. `AWSProvider`), passed straight through to `CbBackupMgr.__init__`.
  - Also drives the provider-vs-shell branching in the methods below.

| Method | What it does |
|---|---|
| `configure_backup(archive, repo, exclude, include, obj_staging_dir=None)` | **Provider set** → `cloud_provider.cleanup_for_bkrs(archive)`, skips `chown`. **No provider** → `rm -rf -- {archive}` + `chown -R couchbase:couchbase {archive}`. Either way, calls `super().create_repo(..., obj_staging_dir=obj_staging_dir)` |
| `monitor_restore(bucket_util, cluster, bucket_name, items, timeout)` | Polls item count until restore completes/timeout (default `43200s`) — unchanged |
| `collect_backup_logs_on_failure(archive, log_path, obj_staging_dir=None)` | `self.collect_logs()` on Linux nodes; forwards `obj_staging_dir` |
| `merge_all_backups(archive, repo)` | Finds + merges all backups in archive — unchanged |
| `cleanup_archive(archive)` | **Provider set** → delegates entirely to `cloud_provider.cleanup_for_bkrs(archive)`. **No provider** → `find`s repos, `cbbackupmgr remove`s each, `rm -rf {archive}/` fallback |
| `backup(...)` / `restore(...)` | Inherited from `CbBackupMgr` |

```python
from couchbase_utils.backup_utils.backup_utils import BackupMgrUtil
from couchbase_utils.cloud_provider_utils.aws_provider import AWSProvider

mgr = BackupMgrUtil(cb_node, cloud_provider=AWSProvider())
mgr.configure_backup("s3://my-bucket/backups", "repo1",
                     exclude=["bucket1.scope1"], obj_staging_dir="/tmp/staging")
mgr.backup("s3://my-bucket/backups", "repo1")
mgr.cleanup_archive("s3://my-bucket/backups")
```

See [cloud_provider_utils/AGENTS.md](../cloud_provider_utils/AGENTS.md), [cb_tools/AGENTS.md](../cb_tools/AGENTS.md).

## ContinuousBackupUtil

- Wraps `CbBackupMgr` (`self.backup_mgr`) + `CbContBk` (`self.cont_bk_mgr`).
- `__init__(..., backupmgr_cloud_provider=None, contbk_cloud_provider=None)`:
  - Each is passed as `cloud_provider` to `CbBackupMgr`/`CbContBk` respectively.
  - `contbk_cloud_provider` is also kept as `self.contbk_cloud_provider` for `cleanup_continuous_backup()`.

| Method | What it does |
|---|---|
| `enable_continuous_backup(bucket_util, cluster, buckets, location, interval)` | Enables CB per bucket via `update_bucket_property` (only `supports_continuous_backup` buckets) |
| `supports_continuous_backup(bucket)` (static) | True for magma, non-ephemeral buckets |
| `parse_cbcontbk_time(ts)` (static) | cbcontbk / `date -u` timestamp → aware datetime (handles nanoseconds and `Z`) |
| `wait_for_activity_end(cont_bk_mgr, location, bucket_names, interval, since=None, timeout=None)` (static) | Polls `cbcontbk info` until every bucket has `range.end >= since + interval` and `missing_vbuckets == 0`; `since=None`/`"end"` = cluster now. Call it before disabling CB, flushing or restoring (8.5.0-1525+: only closed activity intervals are restorable; `range.end` advances even when idle, so never wait for it to settle) |
| `verify_continuous_backup_params(bucket_util, cluster, buckets)` | Asserts `continuousBackupEnabled=true` per bucket |
| `verify_backup_and_restore(..., obj_staging_dir=None)` | Waits with `wait_for_activity_end`, then PITR-restores ("end") each magma bucket (not default/ephemeral) into `restore_<bucket>`. Fails if cbcontbk reports an error or the item count differs from the source. A passed restore bucket is dropped and its borrowed quota given back; a failed one is kept for inspection. `obj_staging_dir` forwarded to the restore |
| `_create_restore_bucket(...)` | Creates `restore_<bucket>` with the source's type, replica, storage and RAM quota; keeps the source |
| `_borrow_quota(bucket_util, cluster, ram_quota_mb)` | Frees `ram_quota_mb` per node for the restore bucket. Specs often fill the node quota, and TAF's default KV quota (`mcdMemoryReserved`, 80% of RAM) is ns_server's max on QE's small VMs, so the shortfall is lent by the bucket with the most spare quota (kept under its 85% high watermark, so nothing is evicted). Returns `(lender, quota to give back)` or `None` |
| `_drop_restore_bucket(...)` | After a passed restore: drops `restore_<bucket>` and gives the lent quota back |
| `monitor_restore(bucket_util, cluster, bucket, items, timeout, tolerance)` | Polls item count within `+/-tolerance` until restore completes/timeout |
| `trigger_restore(cluster, archive, repo, cont_backup_location, staging_dir, timestamp, threads, obj_staging_dir=None)` | Wraps `cont_bk_mgr.restore()`; `obj_staging_dir` forwarded (distinct from `staging_dir` → CLI's local `temp_dir`) |
| `collect_continuous_backup_logs_on_failure(backup_location, obj_staging_dir=None)` | `cont_bk_mgr.collect_logs()` on Linux nodes; forwards `obj_staging_dir` |
| `cleanup_continuous_backup(backup_location)` | `contbk_cloud_provider` set → `cleanup_for_bkrs(backup_location)`. Not set → `rm -rf {backup_location}/*` (Linux only). **`if`/`else`, not sequential** — an exception in the provider path is logged and does **not** fall through to `rm -rf` |

```python
from couchbase_utils.backup_utils.backup_utils import ContinuousBackupUtil
from couchbase_utils.cloud_provider_utils.aws_provider import AWSProvider

cb_util = ContinuousBackupUtil(shell_conn, username, password,
                               backupmgr_cloud_provider=AWSProvider(),
                               contbk_cloud_provider=AWSProvider())
cb_util.enable_continuous_backup(bucket_util, cluster, buckets, interval=5)
cb_util.verify_backup_and_restore(bucket_util, cluster, buckets, obj_staging_dir="/tmp/staging")
cb_util.cleanup_continuous_backup("s3://my-bucket/cont-backup-dir")
```

See [cloud_provider_utils/AGENTS.md](../cloud_provider_utils/AGENTS.md), [cb_tools/AGENTS.md](../cb_tools/AGENTS.md).

## BackupToolRetrier

Runs a cbbackupmgr/cbcontbk backup or restore. A failure is retried up to `RETRIES` (5) times with `--resume`, then as many times with `--purge`, `RETRY_WAIT` (30s) apart. Used by the volume tests (`pytests/aGoodDoctor/opd.py`, `self.backup_retrier`).

- `__init__(cbbackupmgr, cbcontbk, archive, cont_backup_location, logs_folder, collect_logs, exit_timeout, log=None)`:
  - `cbbackupmgr` is a `BackupMgrUtil`, and `cbcontbk` is a `CbContBk` (`None` without continuous backup).
  - `archive` and `cont_backup_location` are what collect-logs reads.

| Method | What it does |
|---|---|
| `tool_error(output, error)` (static) | Why a command failed: an output line starting with "error", stderr, or no output. `None` if it succeeded |
| `tool_unfinished(tool, output)` (static) | Why a command with no error still didn't finish. cbbackupmgr has no "completed successfully" line; cbcontbk's output doesn't end with its summary table. A killed command prints no error |
| `run(tool, operation, command)` | `command(resume, purge)` runs it once and returns `(output, error)`. Each failed attempt is logged and appended to `failures` (`BackupRestoreFailure`). With `collect_logs`, the tool's collect-logs zip, written to `TMP_DIR` (`/data/tmp`), is copied to `logs_folder`. After an exception it waits up to `exit_timeout` for the tool's process to exit, since it holds the archive's lock. Raises `AssertionError` listing every failed attempt if all 11 fail |
| `report()` | Every failed attempt so far, one numbered line each |

## BackupUtil

Wrapper around `BackupRestApi` for REST-based backup repository lifecycle.

| Method | What it does |
|---|---|
| `archive_all_repos()` | Archives all active repos |
| `delete_all_archive_repos(remove_repository)` | Deletes all archived repos |
| `reset_cluster_node(backup_node)` | Switches the REST target node |

```python
from couchbase_utils.backup_utils.backup_utils import BackupUtil

backup_util = BackupServiceUtil(cluster, backup_node=cluster.backup_nodes[0])
backup_util.archive_all_repos()
backup_util.delete_all_archive_repos(remove_repository=True)
```

## Dependencies

- `couchbase_utils.cb_tools.cbbackupmgr.CbBackupMgr` — CLI wrapper (`BackupMgrUtil` parent)
- `couchbase_utils.cb_tools.cbcontbk.CbContBk` — continuous backup CLI wrapper
- `cb_server_rest_util.backup.backup_api.BackupRestApi` — REST wrapper for backup endpoints
- `couchbase_utils.cloud_provider_utils.*` — optional providers (AWS/Azure/GCP/Localstack) injectable into `BackupMgrUtil` and `ContinuousBackupUtil`
