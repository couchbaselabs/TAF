---
name: upgrade-test-flow-map
description: Code map and flow reference for pytests/upgrade/ — covers class hierarchy, upgrade strategies, test inventory, key parameters, and helper dependencies for debugging upgrade tests.
---

# Upgrade Test Package — Code Map

## Package Location
`pytests/upgrade/`

---

## Class Hierarchy

```
unittest.TestCase
  └── BaseTestCase  (pytests/basetestcase.py)
        └── OnPremBaseTest  (pytests/onprem_basetestcase.py)
              └── CollectionBase  (bucket_collections/collections_base.py)
                    └── UpgradeBase  (pytests/upgrade/upgrade_base.py)
                          ├── UpgradeTests         (durability_upgrade.py) ← primary/richest test class
                          ├── UpgradeTests         (cbas_upgrade.py)
                          ├── KVUpgradeTests       (kv_upgrade_tests.py)
                          │     └── (also inherits KVUpgradeChecks mixin, kv_upgrade_checks.py)
                          ├── LuksUpgrade          (luks_upgrade.py)
                          ├── MemCompressionUpgradeTests (mem_compression_upgrade.py)
                          ├── SystemEventLogs      (system_event_logs.py)
                          ├── CRLUpgradeTests      (crl_upgrade.py)
                          └── E2EUpgrade           (e2e_upgrade.py)
                                └── (also inherits BaseSecondaryIndexingTests)
```

---

## File Reference

### `upgrade_base.py` — `UpgradeBase`

**Key setUp actions (in order):**
1. Read all input params (upgrade_type, update_nodes, enable_tls, storage, guardrails, etc.)
2. Call `_populate_upgrade_chain()` → builds `self.upgrade_chain` list from `upgrade_chains` dict + `upgrade_version` param
3. Install initial version on `nodes_init` nodes via `CbServerUpgrade.new_install_version_on_all_nodes()`
4. Initialize cluster (add nodes, rebalance)
5. Set `magmaMinMemoryQuota=256` for versions < 8.0
6. Disable auto-failover
7. Deploy buckets from spec file (`CollectionBase.deploy_buckets_from_spec_file`)
8. Load initial data (`CollectionBase.load_data_from_spec_file` with `initial_data_spec`)
9. Store `self.spare_node = cluster.servers[nodes_init]`

**Upgrade strategy dispatch table** (`self.upgrade_function[upgrade_type]`):

| `upgrade_type` param | Method | Mechanism |
|---|---|---|
| `online_swap` | `online_swap(node)` | Install on spare_node, swap-rebalance old↔spare |
| `online_incremental` | `online_incremental(node)` | Rebalance-out, install, rebalance-in same node |
| `online_rebalance_in_out` | `online_rebalance_in_out(node)` | Rebalance-in spare (new ver), rebalance-out old node |
| `online_rebalance_out_in` | `online_rebalance_out_in(node)` | Rebalance-out old node, install spare, rebalance-in spare |
| `failover_delta_recovery` | `failover_recovery(node, "delta")` | Graceful failover, install, delta recovery rebalance |
| `failover_full_recovery` | `failover_recovery(node, "full")` | Graceful failover, install, full recovery rebalance |
| `offline` | `offline(node)` | Stop couchbase, install, rebalance if unbalanced |
| `full_offline` | `full_offline(nodes_list)` | Stop all, install all, rebalance once |

**Node selection**: `fetch_node_to_upgrade(selection_criteria=None)`
- Iterates `cluster_util.get_nodes()`, picks first node whose version != `upgrade_version` and whose services match `update_nodes`
- `prefer_master=True` → tries master node first
- Returns `None` when all nodes are upgraded (signals loop termination)

**Key helper methods:**

| Method | Purpose |
|---|---|
| `load_during_rebalance(data_spec, async_load)` | Runs CRUD spec async or sync during rebalance |
| `perform_collection_ops_load(collections_spec)` | Runs collection CRUD spec (drop/recreate scopes/collections) |
| `run_queries_during_rebalance(upgrade_node)` | Runs N1QL queries in threads during rebalance (requires `include_indexing_query=True`) |
| `validate_encryption_operations(expected_to_fail)` | Creates an AES-256 key, attempts bucket assignment; asserts fail/success by upgrade state |
| `attempt_10k_collection_creation()` | Tests 10K collection limit (should fail pre-8.5, succeed post-8.5) |
| `attempt_rate_limiting_enable(memcached_timeout=180)` | Enables KV throttling + random bucket limits (5000-8000). Returns `(ok, reason)`: `ok` only if the switch is accepted, the limits are stored and memcached on every KV node matches within `memcached_timeout` (`ThrottlingHelper.validate_memcached_throttle_settings()` in `pytests/throttling_helper.py`, polls every 5s, logs per node every 30s). `reason` starts with one of `RATE_LIMIT_SWITCH_REJECTED` / `RATE_LIMIT_NOT_STORED` / `RATE_LIMIT_NOT_IN_MEMCACHED`. Stops at the rejected switch (no bucket edit). Restores defaults |
| `insert_new_docs_sdk(num_docs, bucket)` | Direct SDK insert of new docs |
| `load_data_cbc_pillowfight(server, bucket, items, doc_size)` | SSH cbc-pillowfight load |
| `check_resident_ratio(cluster)` | Prometheus query for per-bucket RR across kv_nodes |
| `create_bucket_for_large_doc_upgrades()` | Creates bucket for large-doc tests (skips spec file) |
| `verify_and_configure_fbr()` | Checks `dataServiceFileBasedRebalanceEnabled` for 8.5+ |
| `enable_verify_tls(master_node, level)` | Enables TLS + verifies enforcement level |
| `add_system_scope_to_all_buckets()` | Adds `_system` scope/collections to bucket objects (needed post-7.6 upgrade) |
| `PrintStep(msg)` | Prints visual separator in logs |

---

### `durability_upgrade.py` — `UpgradeTests`
Primary upgrade test class. Covers KV durability, SyncWrites, Magma, collection ops, storage migration, guardrails, CDC, indexing, large docs.

**setUp extras:**
- Creates `DurabilityHelper`
- Initializes `verification_dict` with initial `ops_create` count
- Calls `cluster_util.update_cluster_nodes_service_list()`

**tearDown extras:**
- If `range_scan_collections > 0`: stops range scan task and validates results

**Test methods:**

| Test | Purpose |
|---|---|
| `test_upgrade` | **Primary upgrade test.** Iterates all nodes through `upgrade_chain`, runs SyncWrites + data load + collection ops between each node upgrade. Handles: encryption validation, 10K collection check, large docs, range scans, FBR, guardrail migration, storage migration, CDC, indexes, post-upgrade rebalance/failover. |
| `test_upgrade_to_morpheus` | Tests Morpheus (8.0) specific features: memcached bucket removal, durability-impossible fallback |
| `test_upgrade_from_ce_to_ee` | Community→Enterprise upgrade path |
| `test_downgrade` | Downgrade scenario |
| `test_upgrade_with_large_docs` | Docs > 1MB across upgrade |
| `test_upgrade_magma_default` | Magma storage engine upgrade (sets `magma_upgrade=True`) |
| `test_bucket_durability_upgrade` | Bucket-level durability settings across upgrade |
| `test_transaction_doc_isolation` | Transaction isolation during mixed-mode cluster |
| `test_cbcollect_info` | Triggers cbcollect across upgrade steps |

**Core `test_upgrade` flow:**
```
setUp() → load initial docs
  ↓
[optional] create_indexes_pre_upgrade()
  ↓
validate_encryption_operations(expected_to_fail=True)
  ↓
for each version in upgrade_chain:
    node = fetch_node_to_upgrade()
    while node is not None:
        validate_encryption_operations(expected_to_fail=True)
        assertFalse(attempt_10k_collection_creation())
        assertFalse(attempt_rate_limiting_enable(memcached_timeout=30)[0])
        [optional] start async data load (sub_data_spec)
        upgrade_function[upgrade_type](node)        ← actual upgrade
        [if not online_swap] stop async data load
        run sync_write_spec CRUD (durability=MAJORITY)
        [optional] create indexes for new collections
        [optional] start range scans
        node = fetch_node_to_upgrade()
  ↓
cluster fully upgraded
  ↓
validate_encryption_operations(expected_to_fail=False)
assertTrue(attempt_10k_collection_creation())
attempt_rate_limiting_enable() → on failure recorded, log_failure() just
    before validate_test_failure() (so it doesn't skip the steps below)
[if guardrail test] check_and_set_guardrail_limits()
[if version cross 7.6] add_system_scope_to_all_buckets()
[if migrate_storage_backend] storage migration with chosen migration_procedure
[if magma_upgrade] enable_cdc_and_get_vb_details()
__wait_for_persistence_and_validate()
[if not test_failure] __play_with_collection()
[if magma_upgrade] verify_history_start_sequence_numbers(bucket)
[if guardrail test] post_upgrade_migration_guardrail_validation()
[if include_indexing_query] test_index_file_based_rebalance()
tasks_post_upgrade()   ← rebalance/failover post-upgrade
validate_test_failure()
```

**Key helper methods in `UpgradeTests`:**

| Method | Purpose |
|---|---|
| `tasks_post_upgrade(data_load)` | Runs rebalance/failover operations after full upgrade; controlled by `rebalance_op` param |
| `swap_rebalance_all_nodes()` | Swap-rebalances all nodes in cluster (for storage migration). Passes one `services` entry per spare node — `RebalanceTask` indexes `services[i]` per `to_add` node, so a single entry raises `IndexError` |
| `validate_magma_bucket_create_in_mixed_mode()` | `test_upgrade_magma_default` per-node check: tries magma 100MB/1024, 100MB/128, 1024MB/128 via raw REST (`_try_create_magma_bucket`, no `warmupBehavior`, no `magmaMinMemoryQuota` side effect). A 7.6.x request node rejects any `numVBuckets`. Otherwise the minimum follows cluster compat and `magmaMinMemoryQuota`: compat <8.0 -> the setting (TAF sets 256) else 1024, for both vb counts; compat >=8.0 -> 128 vbs use the setting (default 100), 1024 vbs need 1024 unless the setting was changed from its default 100 (seen on 8.5.0-1510). Created buckets are deleted |
| `swap_rebalance_all_nodes_iteratively()` | Same but one node at a time |
| `failover_recovery_all_nodes()` | Failover+recovery all nodes (for storage migration) |
| `migrate_node_random(node, method)` | Picks swap_rebalance or failover_recovery per node |
| `swap_rebalance_batch_migrate(nodes)` | Batch swap-rebalance for storage migration |
| `verify_storage_key_for_migration(bucket, storage)` | Validates storageBackend key in bucket props |
| `post_upgrade_migration_guardrail_validation()` | Validates guardrail enforcement after migration |
| `check_and_set_guardrail_limits()` | Sets RR and bucket-size guardrail thresholds |
| `enable_cdc_and_get_vb_details()` | Enables CDC on buckets, captures vbucket seqno details |
| `verify_history_start_sequence_numbers(bucket)` | Verifies CDC history seqnos are non-zero |
| `upsert_docs_to_increase_frag_val()` | Upserts all docs to trigger Magma compaction |
| `loading_large_documents(start_num)` | Loads 1000 docs > 1MB using cbc-pillowfight |
| `create_indexes_pre_upgrade()` | Creates GSI + primary indexes before upgrade begins |
| `create_secondary_indexes(partitioned, replica, suffix, field)` | Creates secondary/partitioned GSI indexes |
| `test_index_file_based_rebalance()` | Tests FBR (File-Based Rebalance) for index service |
| `validate_index_count_and_status()` | Checks all indexes are built and item count matches |
| `post_upgrade_validation()` | Validates cluster state after full upgrade |
| `__wait_for_persistence_and_validate()` | Waits for persistence queue to drain + validates doc counts |
| `__play_with_collection()` | SDK-based scope/collection CRUD + spec-driven collection operations |
| `create_new_bucket_post_upgrade_and_load_data()` | Creates a new bucket post upgrade and loads data into it |
| `edit_history_for_collections_existing_bucket()` | Toggles history setting on collections (CDC test) |

---

### `cbas_upgrade.py` — `UpgradeTests`

**setUp extras:**
- Creates `CbasUtil` + `CBASRebalanceUtil`
- Optionally enables N2N encryption
- Discovers CBAS CC (cluster coordinator) node
- Calls `pre_upgrade_setup()` → creates CBAS infra (dataverses, datasets, indexes) via spec

**Test methods:**

| Test | Purpose |
|---|---|
| `test_upgrade` (inherited pattern) | Upgrades nodes one by one; validates CBAS infra pre/post via `post_upgrade_validation()` |

**Key CBAS-specific methods:**

| Method | Purpose |
|---|---|
| `pre_upgrade_setup()` | Creates CBAS dataverses/datasets/indexes from spec (version-aware: ≤6.5 max 8 datasets) |
| `cbas_setup(update_spec, connect_local_link)` | Creates CBAS infra from spec + connects Local links + waits for ingestion |
| `post_upgrade_validation()` | After full upgrade: rebalance to activate CBAS, validate pre-upgrade infra survives, load new docs, create post-upgrade CBAS infra, test CBO samples (7.2+), replica validation (7.1+) |
| `cluster_cleanup()` | Stops rebalance, deletes all buckets, cleans up cluster |

---

### `kv_upgrade_tests.py` — `KVUpgradeTests`

**setUp extras:**
- `nodes_upgrade`, `graceful`, `recovery_type` params
- No throttle params of its own — `bucket_throttle_reserved` /
  `bucket_throttle_hard_limit` are parsed once in `cb_basetest` and read
  straight from `self` by the rate-limit test, which its conf entries always
  supply
- `delete_buckets_on_all_nodes` flag (default False)

> **`online_swap` invalidates cached node handles.** It rebalances the node it
> upgrades *out* and does not update `cluster.nodes_in_cluster`, so that list
> and any `BucketRestApi`/`cluster.master` captured before an upgrade step go
> stale. Re-derive the target each step via `fetch_node_to_upgrade()`, which
> re-runs `find_orchestrator` and reads live membership — never iterate
> `nodes_in_cluster` across swap upgrades.

**tearDown extras:**
- When `delete_buckets_on_all_nodes` is set by a test, retries `delete_bucket`
  against every node in `nodes_in_cluster` (6 attempts, 10s apart) before
  calling `UpgradeBase.tearDown`. A test that leaves the cluster part-upgraded
  must set the flag, since the master may no longer answer for the bucket.

**Test methods:**

| Test | Purpose |
|---|---|
| `test_multiple_sample_bucket_failover_upgrade` | Loads Travel/Beer/Gamesim sample buckets, then failover-upgrades nodes (MB-53493) |
| `test_db_dump_with_empty_body_and_empty_xattr` | Creates tombstone with sys-xattr, evicts it, then upgrades; tests XDCR replication (MB-51373) |
| `test_rate_limit_across_upgrade` | One timeline, two phases: upgrades a single node and records (via `log_failure`) that a throttle-limit edit is rejected in mixed mode, finishes the upgrade, then asserts the same edit succeeds and both values read back over REST. Ends with `validate_test_failure()` so a mixed-mode regression does not hide the post-upgrade result |
| `test_mixed_mode_kv_availability` | Runs `KVAvailabilityProbe` (plain + durable writes, reads) from the source version through the upgrade. Upgrades `mixed_mode_upgraded_nodes` (default half the KV nodes), holds mixed mode for `mixed_mode_hold_secs`, then finishes. Steady phases (pre, mixed, post) must be error free; each upgrade step may lose `max_error_pct_in_rebalance` %. Ends with no-data-loss check of every acked write, locked-key signature comparison and per-collection doc counts |
| `test_upgrade_rebalance_under_dcp_stress` | Per upgraded node: logs the incoming node's kernel / `tcp_rmem` (asserts `expected_kernel_prefix` for the new-OS-image variant), runs `RebalanceStallMonitor` during the upgrade rebalance, enforces `rebalance_step_timeout`, then requires warmup complete and `ep_dcp_items_remaining == 0` on every KV node. Probe throughout; no data loss and doc counts at the end. Load pressure comes from conf (`ops_rate`, `replicas=2`) |
| `test_post_upgrade_kv_engine_sanity` | `kv_sanity_pre_upgrade` (engine snapshot, locked-key signature, TTL tombstones on the source version), upgrade (locked-key signature again after the first node), `kv_sanity_post_upgrade` (engine diff, locked-key diff + invariants, tombstones purged once `purgeInterval` elapsed) |

`KVUpgradeTests.setUp` fails fast when the ini has no spare server (`len(servers) <= nodes_init`) instead of hitting `IndexError` on `cluster.servers[nodes_init]` after the initial install — with the 4-node template ini use `nodes_init=3`.

All three new tests first run `__upgrade_intermediate_hops()` for multi-hop chains, so their checks cover the final hop only, and set `delete_buckets_on_all_nodes`.

---

### `kv_upgrade_checks.py` — `KVUpgradeChecks` mixin + helpers

Built on framework helpers: `SDKClient` result dicts and `cluster.sdk_client_pool`, the doc
loader, the `Cbstats` factory, `ClusterUtils.get_rebalance_status_and_progress` /
`RebalanceUtil.stop_rebalance`, `CollectionUtils.create_collection`, `BucketRestApi`, and
`DocLoaderUtils.get_exception_name` / `SDKException` for error names. Only the versioned probe,
the warmup STAT timing and raw getAndLock / unlock (no `SDKClient` wrapper) are hand-written.
Call `init_kv_upgrade_check_params()` in setUp.

| Item | Purpose |
|---|---|
| `KVAvailabilityProbe` (thread) | Round-robin `SDKClient.upsert` over `probe_durability_levels` + `read` on a fixed key pool. Counts outcomes per phase (`set_phase`), keeps a ledger of the highest acked version per key. `verify_no_data_loss()` re-reads every acked key. A read below the acked version is `StaleRead`. First/last timestamp of every failure kind per phase (`failure_times`, test-host local time) is logged and included in hard failures. Not `ContinuousDocOpsTask` (single durability level, no version ledger, `.fail` collected before its sub-tasks run); holds its own client, not a pool client |
| `RebalanceStallMonitor(cluster, cluster_util, bucket_name, watch_nodes, log)` (thread) | Polls `cluster_util.get_rebalance_status_and_progress()`; stall = progress unchanged for `stall_secs`, or a raw memcached `warmup` STAT on a watched node taking ~`stat_timeout` (only probed while a rebalance runs). On stall calls `RebalanceUtil.stop_rebalance()` and exposes `stall_reason` |
| `kv_check_collection(bucket)` | `_default.kv_upgrade_checks`, created once per bucket via `bucket_util.create_collection` (so it is in the bucket object). Holds probe, locked-key, TTL and seqno-bump docs |
| `apply_kv_check_doc_counts()` | Adds the live check docs to the check collection's `num_items`. Call right before doc-count validation, not earlier: spec loads size deletes from `num_items` (`KVUpgradeTests.__validate_spec_doc_counts` does this) |
| `assert_probe_phase(probe, phase, allowed_error_pct=0)` | Fails on any `SDKException.DurabilityImpossibleException` / `StaleRead`, or error % above the allowance |
| `finish_availability_probe(probe)` | Post-upgrade baseline, stop, assert, no-data-loss |
| `wait_for_dcp_drain(bucket, timeout)` | `Cbstats(node).dcp_stats()` poll; returns `{node: ep_dcp_items_remaining}` still pending (use instead of `_wait_for_stats_all_buckets`, which never fails on timeout) |
| `snapshot_engine_settings` / `compare_engine_settings` | `Cbstats.all_stats` + `Cbstats.workload_stats` per KV node for `engine_watch_stats`, plus `*thread*` keys of `/pools/default/settings/memcached/global`. Values compare as strings or numerically within 1e-6 (`same_engine_values`) |
| `locked_key_signature` / `compare_locked_key_signatures` | Per-check outcome sets for getAndLock / CAS on `locked_key_docs` keys (pool client); before == after (unless allowed), mixed ⊆ before ∪ after, post-upgrade invariants |
| `set_bucket_purge_interval(bucket, days)` | `BucketRestApi.set_auto_compaction(bucket, purge_interval=)`; ephemeral via `edit_bucket` |
| `create_ttl_tombstones` / `verify_tombstones_purged` | TTL docs loaded with `doc_generator` + `async_load_gen_docs(exp=)`, `get_multi` after expiry turns them into tombstones (`$document.deleted` via `sub_doc_read_multi(access_deleted=True)`); after `purgeInterval` + compaction (result asserted) they must be `DocumentNotFound`. Not `_expiry_pager()`: it changes `ep_exp_pager_stime`, which the engine check watches |
| `bump_vbucket_high_seqnos(bucket)` | `upsert_multi` of one doc into every vBucket after the last tombstone is created, so no tombstone holds a vBucket's highest seqno (KV never purges that item). vBucket count from `BucketHelper.get_vbucket_map_and_server_list` (bucket object's `numVBuckets` can differ for buckets created on 7.6.x) |
| `log_tombstone_placement(bucket, states)` | On a purge failure: tombstone states per active node (from the REST vBucket map), vBuckets still holding tombstones, each node's `ep_persistent_metadata_purge_age` |
| `kv_sanity_pre_upgrade` / `kv_sanity_post_upgrade` | The pre/post bundle used by `test_post_upgrade_kv_engine_sanity` |

---

### `luks_upgrade.py` — `LuksUpgrade`
LUKS disk encryption upgrade scenario.

**setUp extras:**
- Pre-installs target version on LUKS spare nodes

**Test methods:**

| Test | Purpose |
|---|---|
| `test_upgrade_to_luks_cluster` | Iterates nodes, calls upgrade_function, validates SyncWrite behavior in mixed-mode (expects SyncWrite failure until all nodes upgraded) |

---

### `mem_compression_upgrade.py` — `MemCompressionUpgradeTests`
Memory compression + GSI index upgrade. Also initializes CBAS util.

**Test methods:**

| Test | Purpose |
|---|---|
| `test_upgrade` | Creates indexes, verifies Plasma stats, upgrades cluster, validates index stats and memory compression metrics post-upgrade |

---

### `system_event_logs.py` — `SystemEventLogs`
System event log API upgrade compatibility test.

**Test methods:**

| Test | Purpose |
|---|---|
| `test_upgrade` | Upgrades cluster node by node; in mixed mode verifies `eventLogsLimit` setting is rejected; after full upgrade validates collection create/drop events appear in system event log |

---

### `crl_upgrade.py` — `CRLUpgradeTests`

CRL (Certificate Revocation List) mixed-version-cluster upgrade tests. Closes PRD gap-analysis
rows in `ns_server/doc/CRL KV + Nserv Test plan` that a uniform-version cluster
(`pytests/security/crl_test.py`, `CRLBase(ClusterSetup)`) structurally cannot exercise.
`CRLBase` and `UpgradeBase` diverge at different intermediate ancestors and can't be combined
via multiple inheritance without MRO conflicts + double cluster-init, so this file duplicates
`CRLBase`'s fixture helpers verbatim rather than inheriting them.

**setUp extras** (after `super().setUp()`, which fully provisions the pre-CRL cluster):
- `self.crl_utils = CRLUtils(log=self.log)`, `self.rest = RestConnection(self.cluster.master)`
- Generates + trusts a CA via `generate_ca()` + `_trust_ca_on_cluster()` (safe pre-upgrade — CA
  trust predates CRL support)
- Fixture helpers copied verbatim from `crl_base.py`: `_ca_dir`, `_trust_ca_on_cluster`,
  `_ca_remote_filename`, `_track_uploaded_file`, `_cleanup_created_files`,
  `_reset_crl_settings`, `_disable_client_cert_auth`, `_enable_client_cert_auth`,
  `_write_temp_pem`, `_cleanup_temp_pem_files`, `_cleanup_trusted_cas`

**Test methods:**

| Test | Purpose |
|---|---|
| `test_upgrade_crl_config_survives_online_upgrade` | Runs the standard upgrade loop to full completion. Confirms: pre-CRL cluster has zero CRL REST support; existing CA trust survives the upgrade; CRL defaults to Disabled post-upgrade; freshly configuring `Require` + uploading a CRL enforces correctly immediately (revoked cert rejected, valid cert connects) — first real exercise of CRL activation right after an upgrade (fresh cbauth push-config registration, freshly-started poller). |
| `test_mixed_version_health_warning_and_require_policy_block` | Consolidates two PRD rows in one pass (avoids reprovisioning the expensive mixed-version window twice). Pauses after each single-node `offline()` upgrade and calls `_assert_mixed_version_crl_behavior()`, which confirms a **cluster-wide CRL capability gate**: an already-upgraded node's `GET /settings/crl` and `set_settings(Require)` both fail with `"CRL feature not yet enabled in this cluster"` while any node in the cluster remains pre-CRL — a whole-feature gate, not a per-policy-value rejection. Also pins a known gap: no health warning fires for the mixed-version state (only `crl_expired`/`crl_expires_soon` alert types exist in `menelaus_web_alerts_srv.erl`). |

**Config:** `conf/upgrade/crl_upgrade.conf` — `upgrade_chain=8.0.2`, `upgrade_type=offline`,
`nodes_init=3` (requires a 4th pool server: `UpgradeBase.setUp()` sets
`self.spare_node = cluster.servers[nodes_init]` unconditionally even though `offline` never
uses it). `upgrade_version` supplied externally as a real 8.5.x build.

---

### `e2e_upgrade.py` — `E2EUpgrade`
End-to-end upgrade with multi-service cluster (KV + Views + 2i + Eventing + N1QL + CBAS).

**Inherits from:** `UpgradeBase` + `BaseSecondaryIndexingTests`

**Test methods:**

| Test | Purpose |
|---|---|
| `test_index_with_aborts` | Creates GSI indexes, loads docs with SyncWrite aborts, verifies aborted docs not indexed; then loads successful SyncWrites and validates indexing |
| `test_upgrade` | E2E multi-service upgrade (defined but body shown as docstring only — full service validation) |

---

## Configuration Parameters Reference

### Core Upgrade Params

| Param | Default | Description |
|---|---|---|
| `upgrade_chain` | `"7.2.3"` | Key into `upgrade_chains` dict in `lib/upgrade_lib/couchbase.py` |
| `upgrade_version` | `"8.0.0-1000"` | Final target version (appended to chain) |
| `upgrade_type` | `"online_swap"` | One of: `online_swap`, `online_incremental`, `online_rebalance_in_out`, `online_rebalance_out_in`, `failover_delta_recovery`, `failover_full_recovery`, `offline`, `full_offline` |
| `update_nodes` | `"kv"` | Semicolon-separated service names to upgrade (e.g. `"kv;index"`) |
| `prefer_master` | `False` | Upgrade master node first |
| `is_downgrade` | `False` | Downgrade mode |
| `community_upgrade` | `False` | CE→EE upgrade |

### Data Load Params

| Param | Default | Description |
|---|---|---|
| `upgrade_with_data_load` | `True` | Run CRUD ops during upgrade |
| `doc_count_stall_timeout` | `900` | `test_upgrade` final doc-count wait (`__wait_for_persistence_and_validate`) fails early once `curr_items_tot`/`vb_replica_curr_items` hasn't changed for this many seconds. `0` = wait the full timeout |
| `doc_count_timeout` | `4800` | Overall limit of that wait (was a hard-coded 21600) |
| `drop_collections_in_mixed_mode` | `False` | Drop 2 collections and re-create 1 with the sync-write load on each upgrade hop (`test_upgrade`, `test_upgrade_from_ce_to_ee`, `test_downgrade`, storage-migration mixed-mode check). Off on totoro: on 8.5.0-1510 the dropped collections' items stayed in the magma bucket count even after compaction, failing the post-upgrade count check |
| `bucket_spec` | `"single_bucket.default"` | Bucket spec package name |
| `initial_data_spec` | `"initial_load"` | Spec for pre-upgrade data load |
| `sub_data_spec` | `"subsequent_load_magma"` | Spec for async load during upgrade |
| `upsert_data_spec` | `"upsert_load"` | Spec for upsert operations |
| `sync_write_spec` | `"sync_write_magma"` | Spec for SyncWrite validation between upgrades |
| `collection_spec` | `"collections_magma"` | Spec for collection CRUD ops |
| `ops_rate` | `30000` | Target ops/sec |
| `load_large_docs` | `False` | Load docs > 1MB |
| `large_doc_upgrade` | `False` | Use custom bucket for large-doc test |
| `alternate_load` | `False` | Add 10% reads + 10% updates to sub data spec |

### Storage / Migration Params

| Param | Default | Description |
|---|---|---|
| `migrate_storage_backend` | `False` | Trigger storage backend migration after upgrade |
| `preferred_storage_mode` | `"magma"` | Target storage after migration |
| `migration_procedure` | `"swap_rebalance"` | One of: `swap_rebalance`, `swap_rebalance_all`, `failover_recovery`, `randomize_method`, `swap_rebalance_batch` |
| `magma_upgrade` | `False` | Treat as Magma-to-Magma upgrade (enables CDC tests) |
| `test_storage_upgrade` | `False` | Storage engine upgrade test |

### Guardrail Params

| Param | Default | Description |
|---|---|---|
| `test_guardrail_migration` | `False` | Test guardrail enforcement during storage migration |
| `test_guardrail_upgrade` | `False` | Test guardrail enforcement during upgrade |
| `guardrail_type` | `"resident_ratio"` | One of: `resident_ratio`, `bucket_guardrail`, `collection_guardrail` |
| `breach_guardrail` | `False` | Whether test expects guardrail to be breached |

### TLS Params

| Param | Default | Description |
|---|---|---|
| `enable_tls` | `False` | Enable TLS during upgrade |
| `tls_level` | `"all"` | TLS enforcement level: `"all"` or `"strict"` |

### GSI / Indexing Params

| Param | Default | Description |
|---|---|---|
| `include_indexing_query` | `False` | Create GSI indexes and run N1QL queries during upgrade |
| `redistribute_indexes` | `True` | Enable index redistribution post-upgrade |
| `enable_shard_affinity` | `True` | Enable shard affinity for indexes |
| `create_partitioned_indexes` | `True` | Create partitioned indexes |
| `index_quota_mem` | `512` | Index service memory quota (MB) |
| `kv_quota_mem` | `6000` | KV service memory quota (MB) |

### Range Scan Params

| Param | Default | Description |
|---|---|---|
| `range_scan_collections` | `0` | Number of collections for range scan |
| `range_scan_timeout` | `None` | Range scan operation timeout |
| `range_scan_runs_per_collection` | `1` | Range scan iterations per collection |

### KV Upgrade Check Params (`KVUpgradeChecks`, `KVUpgradeTests`)

| Param | Default | Description |
|---|---|---|
| `probe_num_keys` | `1000` | Key pool of the availability probe |
| `probe_durability_levels` | `NONE;MAJORITY;PERSIST_TO_MAJORITY` | Round-robin durability per probe write (drop PERSIST_TO_MAJORITY for ephemeral) |
| `probe_op_timeout` | `10` | SDK timeout (s) per probe op |
| `probe_baseline_secs` | `60` | Pre / post-upgrade steady probe window |
| `max_error_pct_in_rebalance` | `1` | % of probe ops allowed to fail during an upgrade step |
| `mixed_mode_upgraded_nodes` | half of KV nodes | Nodes upgraded before the mixed-mode hold |
| `mixed_mode_hold_secs` | `300` | Steady mixed-mode window |
| `rebalance_stall_secs` | `600` | Progress-unchanged window that counts as a stall |
| `rebalance_step_timeout` | `3600` | Max seconds per upgrade step |
| `dcp_drain_timeout` | `600` | Wait for `ep_dcp_items_remaining == 0` after each step |
| `expected_kernel_prefix` | `None` | New-OS-image variant: incoming nodes must run this kernel |
| `engine_watch_stats` | executor pools, pager, getl, watermark % | `;`-separated stats compared before vs after |
| `allowed_engine_changes` | `""` | Stats allowed to change across the upgrade |
| `expected_engine_values` | `""` | `stat=value;...` pinned on every KV node post-upgrade |
| `locked_key_docs` | `16` | Keys used for the locked-key signature |
| `allowed_locked_key_changes` | `""` | Locked-key checks allowed to change across the upgrade |
| `validate_tombstone_purge` | `True` | Run the tombstone purge check |
| `tombstone_purge_interval` | `0.04` | Bucket `purgeInterval` (days) set before creating tombstones |
| `tombstone_phases` | `pre;post` | Create tombstones on the source version and/or after the upgrade |
| `tombstone_docs` / `tombstone_ttl` / `tombstone_purge_timeout` | `200` / `10` / `1800` | Tombstone count, TTL (s), purge wait after the interval |

### Rebalance / Retry Params

| Param | Default | Description |
|---|---|---|
| `auto_retry_rebalance` | `False` | Enable rebalance auto-retry |
| `rebalance_failure_condition` | `None` | Inject rebalance failure condition (e.g. `"backfill_done"`) |
| `delay_time` | `60000` | Delay for rebalance failure injection (ms) |
| `rebalance_op` | `"all"` | Post-upgrade rebalance ops (controls `tasks_post_upgrade`) |
| `retry_get_process_num` | `25` | Retry count for process-num check during swap rebalance |

---

## Upgrade Chain Configuration

**Source:** `lib/upgrade_lib/couchbase.py`

```python
upgrade_chains = {
    "7.2.3": ["7.2.3"],           # single-hop
    "6.6.5_7.2.3": ["6.6.5", "7.2.3"],  # multi-hop
    ...
}
```

**Usage in `_populate_upgrade_chain()`:**
```python
chain_to_test = str(self.input.param("upgrade_chain", "7.2.9"))
upgrade_version = self.input.param("upgrade_version", "8.0.0-1000")
if chain_to_test not in upgrade_chains:
    self.fail("Unknown upgrade_chain ...")   # instead of a bare KeyError
self.upgrade_chain = upgrade_chains[chain_to_test] + [upgrade_version]
# e.g. "7.2.9" + "8.0.0-1000" → ["7.2.9", "8.0.0-1000"]
```
Every conf line should set `upgrade_chain` explicitly — including
`community_upgrade=True` lines, where `upgrade_chain[0]` is later overwritten
with `upgrade_version` (or `initial_ce_version`) but the key lookup still runs.
```
```

**Feature gating** (`get_supported_features(version)`):
```
6.5 → durability
7.0 → collections
7.1 → magma, system_event_logs
7.2 → cdc
8.0 → durability_impossible_fallback
8.5 → file_based_rebalance, 10K_collections, fusion, rate_limiting, jwt_auth, pitr
```

**`self.cluster_features` lifecycle:**
- Set in `setUp()` from the **initial** chain version: `get_supported_features(self.cluster.version)`
- Updated at the end of each version loop iteration: `self.cluster_features = self.upgrade_helper.get_supported_features(self.cluster.version)`
- During the upgrade loop, it reflects the **currently installed** cluster version, not the final target

**WARNING — do not remove `if "<feature>" in self.cluster_features` guards based on target version alone.**

These guards exist because `upgrade_chain` may start from a version that does not support the feature, even when the final target does. Example:

```
upgrade_chain = ["6.5.0", "7.2.3", "8.0.0"]   ← base version is 6.5
upgrade_version = "8.5.0"
full chain = ["6.5.0", "7.2.3", "8.0.0", "8.5.0"]
```

While upgrading from 6.5→7.2, `cluster_features` does **not** include `"collections"`. Removing `if "collections" in self.cluster_features` would cause collection-scoped operations to run against a pre-7.0 cluster and fail. The minimum supported base for a given target version does **not** determine what features are safe to assume — only the actual `cluster_features` at each step does.

| Guard | Safe to remove only when |
|---|---|
| `if "collections" in self.cluster_features` | Every chain entry in all conf files is ≥ 7.0 |
| `if "magma" in self.cluster_features` | Every chain entry is ≥ 7.1 |
| `if "cdc" in self.cluster_features` | Every chain entry is ≥ 7.2 |
| `if "system_event_logs" in self.cluster_features` | Every chain entry is ≥ 7.1 |
| `if "10K_collections" in self.cluster_features` | Every chain entry is ≥ 8.5 |
| `if "file_based_rebalance" in self.cluster_features` | Every chain entry is ≥ 8.5 |

---

## Key External Dependencies

| Import | Source | Role |
|---|---|---|
| `CbServerUpgrade` | `couchbase_utils/upgrade_utils/upgrade_util.py` | Install builds, fetch build URLs, offline upgrade |
| `upgrade_chains` | `lib/upgrade_lib/couchbase.py` | Version chain lookup dict |
| `ClusterRestAPI` | `cb_server_rest_util/cluster_nodes/cluster_nodes_api.py` | Rebalance, add_node, failover, cluster_details |
| `RebalanceUtil` | `rebalance_utils/rebalance_util.py` | `monitor_rebalance()` blocking wait |
| `RetryRebalanceUtil` | `rebalance_utils/retry_rebalance.py` | Inject/clear/verify retry-rebalance conditions |
| `CollectionBase` | `bucket_collections/collections_base.py` | deploy_buckets_from_spec_file, load_data_from_spec_file, create_clients_for_sdk_pool |
| `Cbstats` | `cb_tools/cbstats.py` | `vbucket_list()` pre/post vbucket verification |
| `RemoteMachineShellConnection` | `shell_util/remote_connection.py` | SSH: stop_couchbase, execute_command |
| `SDKClient` | `sdk_client3.py` | Direct SDK ops for insert/XDCR tests |
| `CbasUtil` | `cbas_utils/cbas_utils.py` | Analytics dataset/index/query management |
| `GsiHelper` | `gsiLib/gsiHelper.py` | GSI index creation helpers |
| `QueryRestAPI` | `cb_server_rest_util/query/query_api.py` | N1QL query execution |
| `IndexRestAPI` | `cb_server_rest_util/index/index_api.py` | Index settings (FBR, shard affinity) |

---

## Common Debugging Patterns

| Symptom / Question | Diagnosis |
|---|---|
| Upgrade loop never terminates | `fetch_node_to_upgrade()` returns `None` only when all nodes match `upgrade_version`. Check: `self.upgrade_version` set from `upgrade_chain[-1]`? Community builds append `"community"` to `node_info["version"]` — mismatch causes infinite loop. |
| SyncWrite fails during upgrade | Expected in mixed-mode; `MAJORITY` requires all KV nodes at target version. Verify `sync_load_spec[MetaCrudParams.DURABILITY_LEVEL] = SDKConstants.DurabilityLevel.MAJORITY` and spec param `sync_write_spec` is correct. |
| `spare_node` wrong or stale | Set in `setUp()` as `cluster.servers[nodes_init]`. After each `online_swap`, `spare_node` flips to the just-rebalanced-out node. For `online_swap`, spare must be pre-installed before swap starts. |
| Storage migration fails or skips | Triggered only when `migrate_storage_backend=True`. Flow: `update_bucket_property(storageBackend=preferred_storage_mode)` → cycle each node via `migration_procedure`. Default is `swap_rebalance` → `swap_rebalance_all_nodes_iteratively()`. |
| `validate_encryption_operations` assertion fails | Called with `expected_to_fail=True` during upgrade (mixed-mode blocks AES-256 key creation) and `expected_to_fail=False` after full upgrade. Uses `rest.create_secret()` + `bucket_helper.change_bucket_props(encryptionAtRestKeyId=...)`. If timing is off, cluster may not be fully upgraded yet. |
| `add_system_scope_to_all_buckets()` called unexpectedly | Triggered by `float(upgrade_version[:3]) >= 7.6 and float(upgrade_chain[0][:3]) < 7.6` (the installed version: `initial_version` is reset per hop, so on a multi-hop chain crossing 7.6 it never matched and the hierarchy check failed with "Mismatch in scope count ... Expected: 10, Actual: 11"). 7.6 added `_system` scope (`_query`, `_mobile` collections) — must be mirrored in local bucket objects for downstream validation to match. |
| `attempt_10k_collection_creation()` wrong result | Returns `True` only on 8.5+ clusters. Asserted `False` during upgrade, `True` after. Failure = cluster not fully at 8.5+ when checked. |
| Magma bucket-create expectation wrong | `bucket_util.create_default_bucket()` always sends `warmupBehavior` (rejected before 7.9) and, for 1024-vbucket magma, sets the cluster-wide `magmaMinMemoryQuota=256` internal setting (`BucketOperations_Rest.create_bucket`). Don't use it for negative bucket-create cases — failures pass for the wrong reason and later cases inherit the 256 MiB minimum. |
| PITR restore fails with "you must provide the '--obj-staging-dir' argument" | Cloud archive with a local/NFS continuous-backup location (e.g. `cbbackup_test=Azure,cont_bkp_test=NFS`): the NFS `BackupLocation` has no staging dir, so the restore falls back to `backup_location.obj_staging_dir`. `create_repo` output is asserted so a failed `cbbackupmgr config` surfaces there, not later as "remote archive does not exist". |
| `attempt_rate_limiting_enable()` wrong result | In mixed mode an old node returns 200 for bucket throttle params but drops them; the verdict is whether the limits are stored, not the HTTP status. After full upgrade, a `RATE_LIMIT_NOT_IN_MEMCACHED` reason lists each node's `throttle_enabled`/`throttle_reserved`/`throttle_hard_limit` — defaults (`0` / `18446744073709551615`) on some nodes after 180s means the bucket limits didn't reach that node's memcached (MB candidate; seen on 8.5.0-1510). |
| Final doc-count wait fails with "stalled: unchanged for Ns" | `StatsWaitTask(stall_timeout=...)` stopped because the summed stat stopped moving. The error has the last value and per-node values, and `validate_docs_per_collections_all_buckets` then logs per-collection mismatches. Count stuck below expected = items missing (cbcollect + MB) or wrong expected count in the test. |
| Final doc-count wait times out with the count *above* expected, slowly falling | Items of collections dropped in mixed mode (`drop_collections_in_mixed_mode=True`) stay in the magma bucket-level `curr_items` / `vb_replica_curr_items` while every per-collection count matches. On 8.5.0-1510 a 2h compaction purged almost none of them (297287: 125,851 → 112,246 over), so the drops are off by default; with them on, compare the per-collection counts before suspecting data loss |
| One node per hop, then an unrelated failure ("Not supported until cluster is fully 7.9", spare node refused by a cluster with older nodes) | A `log_failure` in `online_swap` (e.g. "vbuckets shuffled post swap_rebalance") sets `test_failure`, which breaks the node loop. `test_upgrade` now fails right after that hop with the recorded error instead of moving on to the next hop |
| FBR check fails | `verify_and_configure_fbr()` only called when `float(upgrade_version[:3]) >= 8.5`. Checks `internalSettings.dataServiceFileBasedRebalanceEnabled == True`. On older versions the key is absent — guarded by `if 'dataServiceFileBasedRebalanceEnabled' in content`. |
| `if "feature" in self.cluster_features` check seems redundant but must not be removed | `cluster_features` reflects the **current** cluster version at each step of the loop, not the final target. If `upgrade_chain` starts from a base version that predates the feature (e.g. chain `["6.5", "7.2", "8.0"] + "8.5"`), the guard is necessary during the 6.5→7.2 phase even though the target supports the feature. See "WARNING" block in Upgrade Chain Configuration for the full guard table. |
| Upgrade rebalance hangs but the test never fails | `RebalanceTask.check()` doubles `retry_get_process_num` on every poll while `is_cluster_mixed()` (`lib/Jython_tasks/task.py`), so its hang detection effectively never trips during an upgrade. Use `RebalanceStallMonitor` (`kv_upgrade_checks.py`) around the upgrade step. |
| DCP / persistence wait "passes" although queues never drained | `bucket_util._wait_for_stats_all_buckets()` collects `StatsWaitTask` results through `get_task_result()`, which logs and returns instead of raising. Assert on `KVUpgradeChecks.wait_for_dcp_drain()` (returns what is still pending). |
| Tombstone purge leaves exactly one tombstone per vBucket (eg: 72 purged / 128 kept for 200 keys on 128 vBuckets) | KV does not purge the item holding a vBucket's highest seqno. A tombstone written last in its vBucket stays until a newer write lands there. `kv_sanity_post_upgrade` calls `bump_vbucket_high_seqnos()` for this; any other check creating tombstones must do the same before asserting purge. |
| Engine setting "changed" `0.8499999977648258 -> 0.85` | Float config printed at float precision by older releases (7.6.x). Same value; `same_engine_values` compares numerically. |
| `test_post_upgrade_kv_engine_sanity` flags an engine / locked-key change | Expected signal, not necessarily a bug: compare against the target release notes, file an MB if unintended, otherwise add the stat / check to `allowed_engine_changes` / `allowed_locked_key_changes` on that conf line. Executor pool sizes follow the core count, so mismatched spare-node shapes also show up here. |
| CRL REST calls (`GET/POST /settings/crl*`) fail on an already-upgraded node during a mixed-version window | Not a bug — confirmed live (`crl_upgrade.py`). ns_server gates the entire CRL REST API **cluster-wide** until every node is upgraded; an upgraded node still 404s with `"CRL feature not yet enabled in this cluster"` while any node remains pre-CRL. `CRLUtils.node_supports_crl()` will report `False` for **every** node throughout the whole mixed-version window for this reason — it cannot be used to detect which specific node is upgraded. Use `ClusterRestAPI(server).node_details()["version"]` instead to check a node's own build. |
