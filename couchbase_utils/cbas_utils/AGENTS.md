---
name: cbas-utils-agent
description: >
  Utilities for Couchbase Analytics (CBAS) and Columnar service operations
  including queries, datasets, links, and rebalance.
model: inherit
---

# cbas_utils

**Analytics and Columnar service utilities for Couchbase.**
Supports both on-premises Analytics and Capella Columnar deployments.

## Files

| File | Purpose |
|---|---|
| `cbas_utils.py` | Router based on runtype (columnar vs on-prem) |
| `cbas_utils_on_prem.py` | On-premises Analytics operations |
| `cbas_utils_columnar.py` | Capella Columnar operations |

## Key Classes

### CbasUtil
Main utility class for Analytics operations.

**Capabilities:**
- Execute CBAS queries (SQL++)
- Create/drop datasets and indexes
- Manage connect/disconnect links
- Rebalance operations specific to Analytics nodes
- Backup/restore for Analytics data

**Usage:**
```python
from couchbase_utils.cbas_utils.cbas_utils import CbasUtil

cbas_util = CbasUtil()
status, content = cbas_util.execute_statement_on_cbas(
    query="SELECT * FROM `default`.`default`.`dataset`",
    cbas_servers=analytics_nodes
)
```

### Enterprise Analytics helpers (`cbas_utils_columnar.py`)

| Method | Class | Purpose |
|---|---|---|
| `wait_for_sample_to_be_queryable` | `CbasUtil` | Poll until a sample installed via `load_analytics_sample` answers a query. The samples API returns before the data is loaded, and a standalone EA cluster cannot use ns_server's `/sampleBuckets/install` at all (`max_vbuckets=0`). |
| `create_external_function` | `UDFUtil` (inherited by `CbasUtil`) | `CREATE [OR REPLACE] EXTERNAL FUNCTION name(params) [RETURNS type] AT link [WITH {options}]` for calling an HTTP API through a link. Returns True/False (errors are logged), or validates the error with `validate_error_msg`. Drop it with `drop_udf(..., if_exists=True)`. |
| `set_user_roles` | `RBAC_Util` | REPLACE an existing user's role set — a real privilege revocation, not an append. Allow ~5s for the analytics auth cache to pick the change up. |
| `delete_user` | `RBAC_Util` | Remove a user created by a test. Users are cluster RBAC objects, so they outlive statement-level cleanup and must be dropped in `tearDown`. |
| `get_estimated_column_count` | `CbasUtil` | Per-partition column counts of a column-format collection from `estimated-collection-column-count` (primary key included; one row per partition, no fixed order). A ROW collection fails with 24283. |
| `get_collection_storage_size` | `CbasUtil` | On-disk size in bytes of a collection from `storage-size`, or None on error. |
| `compact_dataset` | `CbasUtil` | `COMPACT DATASET` (full merge of every partition). The statement can return before the merges finish. Default timeout 3600 s. |
| `get_cbas_data_dirs` | `CbasUtil` | A node's analytics storage directories from `GET /nodes/self` (`storage.hdd[0].cbas_dirs`), or [] on error. |
| `force_flush_cbas_data_to_disk` | `CbasUtil` | Flush a collection through the connector API; answers after every partition has flushed. `timeout` (default 600 s) bounds the request. |

Note `execute_statement_on_cbas_util` returns a fixed 6-tuple
`(status, metrics, errors, results, handle, warnings)` — it unpacks the response and
DROPS every other top-level field. Tests that need the full envelope (e.g. `cachedPlan`)
must use `AnalyticsServiceAPI.submit_service_request` with `mode=None`, or the
`ColumnarOnPremBase._analytics_request` helper that wraps it.

## Runtype Selection

The module automatically selects implementation based on `runtype` parameter:
- `default` → `cbas_utils_on_prem.CbasUtil`
- `columnar` or `onprem-columnar` → `cbas_utils_columnar.CbasUtil`

## Task Classes

| Task | Purpose |
|---|---|
| `FlushToDiskTask` | Flush Analytics data to disk |
| `DisconnectConnectLinksTask` | Manage link connections |
| `CBASRebalanceUtil` | Analytics-specific rebalance |
| `BackupUtils` | Analytics backup operations |

## Dependencies

- `cb_server_rest_util.analytics.analytics_api.AnalyticsRestAPI`
- `Jython_tasks` for async operations

## external_api_mock/ — mock HTTP API server

Mock server for the Analytics External APIs test plan. Standard library only
(plus `cryptography` for certs and `requests` for the client). Used by
`pytests/Columnar/onprem/external_api.py`. Two ways to run it:
- **Local** (default): inside the test runner process, on the runner's address.
- **Remote**: `ExternalApiMockUtil.start(remote_server=<TAF server>)` copies
  `server.py` and the certs to `/tmp/external_api_mock` on that lab host over SSH
  and starts it there (needs `python3` >= 3.7, `pkill`, `setsid`; ports free and
  open to the runner and the nodes). Use it when the cluster nodes cannot route
  back to the runner (VPN). The host must NOT be a node of the cluster under
  test: Analytics refuses calls to its own cluster. A mock left over from an
  earlier run on that host is killed and replaced at start.

| File | Class / function | Purpose |
|---|---|---|
| `server.py` | `MockServer`, `MockState` | 22 endpoints on 4 listeners (`http` 8080, `redirect` 8081, `https` 8443, `https_mismatch` 8444) sharing one request log, counter set and runtime config. `/log`, `/stats`, `/reset` and `/config` are never logged or counted. Runnable standalone: `python -m cbas_utils.external_api_mock.server --host <ip>`. |
| `certs.py` | `generate_cert_bundle` | Self-signed `valid` cert (SAN = mock IP; its PEM is the value for a link's `certificate`) and `mismatch` cert (SAN = a different identity). |
| `client.py` | `MockServerClient` | `requests` wrapper: `get`/`post`, `get_log`, `get_stats`, `set_config`, `get_config`, `reset`, `header`. Ignores proxy env vars. |
| `mock_util.py` | `ExternalApiMockUtil` | `start(target_ip, remote_server)` / `stop()`, runner-IP detection, `check_reachable_from_node(node)` (curl over SSH), `ports_still_bound()`, `ca_pem`. |
| `verifier.py` | `MockServerVerifier` | `run()` executes 13 self-checks and returns a list of failures (does not stop at the first). |

Notes:
- `/reset` clears the log, counters, config, OAuth state and `/flaky` counters.
- `/log` entries record `listener`, `port`, `method`, `path` (raw, as received),
  `query`, `headers`, `source` and `body_length`. Filter with `path`, `host`,
  `listener` (name or port), `method`, `since_seq` and `limit`.
- Credentials are never hard-coded: expected tokens, keys and OAuth client
  details are set per test with `MockServerClient.set_config(...)`.
- `requests` normalises `..` and `%2e` in URLs; to assert on the exact path the
  mock received, send the request over a raw socket (see `MockServerVerifier._raw_get`).
