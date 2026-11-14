---
name: cb-tools-agent
description: >
  CLI tool wrappers for Couchbase Server command-line utilities including
  cbbackupmgr, cbimport, cbstats, cbepctl, and cbcollect.
model: inherit
---

# cb_tools

- Couchbase CLI tool wrappers for server-side operations, executed via SSH.

## Files

| File | Purpose |
|---|---|
| `cbbackupmgr.py` | CbBackupMgr for backup/restore operations |
| `cbimport.py` | CbImport for bulk data import |
| `cbstats.py` | Cbstats for bucket statistics |
| `cbstats_cmdline.py` | Extended cbstats command-line interface |
| `cbstats_memcached.py` | Memcached stats retrieval |
| `cbepctl.py` | Cbepctl for vbucket and persistence settings |
| `cb_cli.py` | CbCli for general CLI operations |
| `cbcontbk.py` | CbContBk — continuous backup (PITR) restore/collect-logs via cbcontbk CLI |
| `cb_collectinfo.py` | CbCollectInfo for diagnostic collection |
| `mc_stat.py` | Memcached stat utilities |
| `cb_tools_base.py` | Base class for CLI tools |

## CbBackupMgr

- Covers `backup`, `create_repo`, `worm`, `info`, `restore`, `remove`, `generate_docs`, `merge`, `examine`, `collect_logs`.
- `info(..., json_output=True)` adds `--json`.
- `restore(..., enable_bucket_config=True)` passes `--enable-bucket-config`, applying the bucket settings saved in the backup (throttle limits included) to the target bucket.
- `__init__` takes optional `cloud_provider` (any `couchbase_utils.cloud_provider_utils` provider, e.g. `AWSProvider`).
- If set, every method above except `generate_docs` appends `cloud_provider.get_cbbackupmgr_flags(self.shellConn)` — the provider gets the shell connection so providers needing a remote-staged file (e.g. `GCPProvider`) can stage it on the node the command actually runs on.
- `--obj-staging-dir <dir>` comes from `obj_staging_dir` passed to `__init__`; each of those methods also takes `obj_staging_dir=None` to override it for one call. Both flag sets go through `_append_obj_store_flags()`.
- `generate_docs()` adds no object-store or KMS flags: `cbbackupmgr generate` rejects them (`Unknown flag: --obj-staging-dir`).
- No more `aws_region` param / `prepare_command()` / `_normalise_aws_region()` — the old `AWS_DEFAULT_REGION`/`AWS_REGION` env-var-prefix injection was removed in favor of the `cloud_provider` abstraction.

```python
from couchbase_utils.cb_tools.cbbackupmgr import CbBackupMgr
from couchbase_utils.cloud_provider_utils.aws_provider import AWSProvider

backup_mgr = CbBackupMgr(shell_conn, username, password, cloud_provider=AWSProvider())
backup_mgr.backup(archive_dir, repo_name, cluster_host, obj_staging_dir="/tmp/staging")
backup_mgr.restore(archive_dir, repo_name, cluster_host)
```

## CbContBk

- Continuous backup (PITR) restore + log collection via cbcontbk CLI. Covers `restore`, `info`, `collect_logs`, `get_cluster_timestamp`.
- `restore(timestamp=None)` means `-T end` (`everything` is rejected on 8.5.0-1525+). `skip_activity_validation=True` appends `--skip-activity-validation`; use it only to test that flag.
- `restore(..., enable_bucket_config=True, auto_create_buckets=True)` passes `--enable-bucket-config` / `--auto-create-buckets` (both off by default).
- `info()` `range.end` is the end of the last closed activity interval (1525+): it advances every interval + 2 min even when idle. Wait on it with `ContinuousBackupUtil.wait_for_activity_end`, not on it settling.
- Same `cloud_provider` injection pattern as `CbBackupMgr`: `restore()`/`collect_logs()` append `cloud_provider.get_cbconbk_flags(self.shellConn)` plus optional per-call `obj_staging_dir` (added only when both provider + `obj_staging_dir` given).
- `info(location, ignore_warnings=True)` keeps cbcontbk's own `WARN` stderr lines from counting as a failure; `return_output=True` returns `(buckets, output, error)`. `split_warnings(error)` separates those lines from the rest of stderr.

```python
from couchbase_utils.cb_tools.cbcontbk import CbContBk
from couchbase_utils.cloud_provider_utils.azure_provider import AzureProvider

cont_bk = CbContBk(shell_conn, username, password, cloud_provider=AzureProvider())
cont_bk.restore(archive_path, repo_name, location, temp_dir, obj_staging_dir="/tmp/staging")
```

See [cloud_provider_utils/AGENTS.md](../cloud_provider_utils/AGENTS.md) for the provider interface and per-provider env vars.

## CbCli

- One method per `couchbase-cli` subcommand. To support a new flag, add an optional kwarg (default `None`) to the existing method — do not add a second method that builds the same subcommand.

## CbImport / Cbstats / Cbepctl

- `CbImport` — bulk data import via cbimport CLI.
- `Cbstats` — bucket/vbucket statistics retrieval.
- `Cbepctl` — vbucket and persistence parameter management.

## Execution Model

All tools execute via `RemoteMachineShellConnection`:
```python
shell = RemoteMachineShellConnection(server)
tool = CbBackupMgr(shell, "Administrator", "password")
```

## Dependencies

- `shell_util.remote_connection.RemoteMachineShellConnection`
- `cb_tools.cb_tools_base.CbCmdBase` — base class with common CLI handling
