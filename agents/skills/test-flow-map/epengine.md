# epengine Test Flow Map

↑ [test_debugging.md](../test_debugging.md)

**Directory:** `pytests/epengine/`
**Purpose:** EP Engine (KV data service) functional tests — durability, collections, CAS, OOO returns, expiry, rate limiting, warmup, document keys.

---

## Base Class Capabilities

| Base Class | File | Extends | setUp provides | Key methods (appear in stack traces) |
|---|---|---|---|---|
| `BaseTestCase` | `pytests/basetestcase.py` | `unittest.TestCase` | Cluster ref, `self.log`, `self.input`, `self.task`, `self.task_manager` | `validate_test_failure()`, `log_failure()`, `sleep()` |
| `ClusterSetup` | `pytests/basetestcase.py` | `BaseTestCase` | + `self.cluster` with nodes provisioned, `sdk_client_pool`, `bucket_util`, `cluster_util` | `create_bucket()`, `verify_stats_all_buckets()` |
| `CollectionBase` | `pytests/bucket_collections/collections_base.py` | `ClusterSetup` | + Scope/collection lifecycle loaded from spec, `supported_d_levels`, `durability_helper`, `bucket_durability_level` | `load_data_for_sub_doc_ops()`, `update_verification_dict_from_collection_task()`, `validate_cruds_from_collection_mutation()`, `run_scenario_from_spec()` |
| `DurabilityTestsBase` | `pytests/epengine/durability_base.py` | `ClusterSetup` | + default bucket created, `simulate_error`, `doc_ops`, `crud_batch_size=100`, `num_nodes_affected`, `durability_helper`, initial doc load | `get_random_node()`, `getTargetNodes()` |
| `BucketDurabilityBase` | `pytests/epengine/durability_base.py` | `ClusterSetup` | + `bucket_template`, `vbs_in_node` (shell per KV node), `possible_d_levels`, `d_level_order`, `durability_helper`, `kv_nodes` | `validate_durability_with_crud()`, `get_vbucket_type_mapping()`, `get_bucket_dict()`, `get_supported_durability_for_bucket()`, `cb_stat_verify()`, `init_java_clients()`, `get_cb_stat_verification_dict()`, `getTargetNodes()` |
| `CasBaseTest` | `pytests/epengine/opschangecas.py` (inline) | `ClusterSetup` | + CAS tracking dict, cbstats connections per node, initial doc load | `_check_cas()`, `_load_ops()`, `_check_expiry()` |

**tearDown ownership:**
- Failures accumulated via `log_failure()` raise only when the test ends with `self.validate_test_failure()` (no base class tearDown calls it)
- `BucketDurabilityBase.tearDown` disconnects all `vbs_in_node` shell connections
- `DurabilityTestsBase.tearDown` delegates to `ClusterSetup.tearDown`

---

## Durability

### `durability_base.py`
**Defines base classes only — no test methods.**
See Base Class Capabilities table above for `DurabilityTestsBase` and `BucketDurabilityBase`.

---

### `durability_success.py`
**Chain:** `DurabilitySuccessTests` → `DurabilityTestsBase` → `ClusterSetup`

**What this layer adds:** positive durability path. Errors are induced but CRUDs must still succeed. Test fails if any op returns a failure.

| Test Method | Key Params | Step-by-step Flow |
|---|---|---|
| `test_with_persistence_issues` | `simulate_error`, `durability_level` (MAJORITY only — skipped for PERSIST variants), `num_nodes_affected` | 1. `getTargetNodes()` → per node: open shell, `Cbstats`, capture `vbucket_seqno["init"]` + `failover_stats["init"]` <br>2. `DiskError.create()` or `CouchbaseError.create(simulate_error)` <br>3. Parallel `async_load_gen_docs` CREATE + UPDATE → wait → assert `task.fail == {}` <br>4. Parallel READ + DELETE tasks → wait → assert `task.fail == {}` <br>5. `error_sim.revert()` + `sleep(10)` <br>6. `verify_stats_all_buckets(num_items)` <br>7. `SDKClient` retry any `task.fail` via `retry_with_no_error()` → assert no retry failures <br>8. Capture `vbucket_seqno["afterCrud"]` + `failover_stats["afterCrud"]` → assert seqno **changed**, failover **unchanged** |
| `test_with_process_crash` | `simulate_error`, `num_replicas >= 2` | 1. `getTargetNodes()` (num_nodes_affected forced to 1) → capture vbucket stats + active vb list <br>2. Build doc_gens excluding active vbuckets of target node <br>3. Queue CRUD tasks (`start_task=False`) → add all → sleep 10s → `CouchbaseError.create()` <br>4. Wait all tasks → assert `task.fail == {}` <br>5. `error_sim.revert()` → ephemeral bucket: retry rebalance up to 2x <br>6. `retry_with_no_error()` on any fails <br>7. Validate failover stats: `KILL_MEMCACHED` → failover **changed**; others + ephemeral + `STOP_MEMCACHED` → failover **unchanged** |
| `test_non_overlapping_similar_crud` | `doc_ops` (create/update/delete) | 1. Build two non-overlapping doc_gens (doc_gen[0], doc_gen[1]) based on `doc_ops` <br>2. Task[0]: sync_write with `durability_level` <br>3. Task[1]: non-sync_write with `replicate_to`/`persist_to` <br>4. Task[2]: generic reader across all docs <br>5. Wait all → `verify_stats_all_buckets(num_items)` |
| `test_non_overlapping_parallel_cruds` | `doc_ops` (semicolon-separated 4 ops) | 1. Build doc_gens for create/update/delete/read (non-overlapping ranges) <br>2. First 2 ops from `doc_ops`: sync_write tasks <br>3. Last 2 ops: non-sync tasks <br>4. Wait all → verify count |
| `test_buffer_ack_during_dcp_commit` | `durability_level` (must be non-empty) | 1. Load `num_items*2` via UPDATE with `durability_level` <br>2. `_wait_for_stats_all_buckets()` → sleep 5s for DCP settle <br>3. For each KV node: `Cbstats.dcp_stats()` → assert all keys ending in `unacked_bytes == 0` |
| `test_ops_on_same_key` | `crud_pattern` (e.g. "async:sync:async"), `durability_level` | 1. CREATE all keys (sync/async per `crud_pattern[0]`) <br>2. DELETE all keys (sync/async per `crud_pattern[1]`) <br>3. CREATE all keys again (sync/async per `crud_pattern[2]`) <br>4. Subdoc `lookup_in(LookupInMacro.rev_id)` → assert `rev_id == 3` for every key |

---

### `durability_failures.py`
**Chains:**
- `DurabilityFailureTests` → `DurabilityTestsBase` → `ClusterSetup`
- `TimeoutTests` → `DurabilityTestsBase` → `ClusterSetup`

**What this layer adds:** negative durability path. Validates expected exceptions and that vbucket seqnos don't advance during error windows.

#### `DurabilityFailureTests`

| Test Method | Key Params | Step-by-step Flow |
|---|---|---|
| `test_crud_failures` | `durability_level`, cluster sized so quorum impossible | 1. Capture `vbucket_seqno["init"]` for all KV nodes <br>2. Attempt durable CREATE x2 (MB-34064 regression) → assert all `num_items` keys in `task.fail` <br>3. Assert `DurabilityImpossibleException` for all failures via `validate_durability_exception()` <br>4. Assert `vbucket_seqno` unchanged vs ["init"] <br>5. Async CREATE (no durability) → assert 0 failures → capture seqno["create_stat"] <br>6. Durable UPDATE + durable DELETE in parallel → wait → assert all fail with `DurabilityImpossibleException` <br>7. Assert seqno unchanged vs ["create_stat"] |
| `test_sync_write_in_progress` | `doc_ops` (semicolon pair e.g. "create;update"), `simulate_error`, `with_non_sync_writes` | 1. `getTargetNodes()` → open shells → get **replica** vbuckets → intersect across nodes (target_vbuckets) <br>2. Build doc_gens targeting `target_vbuckets` <br>3. `SDKClient` for individual per-key ops <br>4. `CouchbaseError.create()` → sleep 10s <br>5. Start bulk task_1 (`doc_ops[0]`, `start_task=True`) → sleep 10s <br>6. Per key: `client.crud(doc_ops[1])` → assert `AmbiguousTimeoutException` + retry_reason `KV_SYNC_WRITE_IN_PROGRESS` (or `DocumentNotFoundException` for create+delete combo) <br>7. Per key: `client.crud("read")` → assert: CREATE in progress → key not found; other ops → previous value visible <br>8. `error_sim.revert()` → wait task_1 → retry UPDATE ops without error |
| `test_sync_write_in_progress_for_persist_active` | `simulate_error`, `doc_ops[0]` | 1. Single `get_random_node()` → get active + replica vb lists <br>2. Force `durability_level = MAJORITY_AND_PERSIST_TO_ACTIVE` <br>3. `CouchbaseError.create()` → start task_1 → sleep 20s <br>4. Per key: individual crud → if vb in active or replica → assert `DurableWriteInProgressException`; else → assert success <br>5. `error_sim.revert()` → wait task_1 → verify count |
| `test_durability_with_persistence` | `simulate_error`, `durability_level` | 1. Single `get_random_node()` → get active + replica vb lists → capture seqno["init"] <br>2. `CouchbaseError.create()` <br>3. Parallel CREATE/UPDATE/READ/DELETE tasks → wait all <br>4. Capture seqno["withDiskIssue"] → for active vbs: assert every stat **unchanged** <br>5. Validate error type by vb: active vb → `durability_not_possible`; replica vb (1 node affected) → same; unaffected vbs → no error <br>6. `error_sim.revert()` → `SDKClient` retry all failed ops → assert all retry succeed |
| `test_bulk_sync_write_in_progress` | `doc_ops`, `simulate_error`, `with_non_sync_writes` | 1-4. Same as `test_sync_write_in_progress` <br>5. Start task_1 → sleep 10s → start task_2 (targets same vbuckets) → wait task_2 <br>6. Assert exactly `crud_batch_size` docs in `task_2.fail` with `AmbiguousTimeoutException` + `KV_SYNC_WRITE_IN_PROGRESS` <br>7. Revert → wait task_1 → if UPDATE: read-back and assert `mutated == 1` |
| `test_durability_abort` | `durability_level` | 1. For each KV node: open shell + `Cbstats` → get replica vbuckets <br>2. Build doc_gen targeting those vbuckets <br>3. `bucket_util.load_durable_aborts()` → assert no failures <br>4. Verify `sync_write_aborted_count` in vbucket-details stats <br>5. Retry aborted keys on healthy cluster: create → update → delete → create <br>6. After each op: verify `sync_write_committed_count` increments by `crud_batch_size` |

#### `TimeoutTests`

| Test Method | Key Params | Step-by-step Flow |
|---|---|---|
| `test_timeout_with_successful_crud` | `simulate_error`, `sdk_timeout` | 1. `getTargetNodes()` → capture seqno["init"] <br>2. For each op_type [create, update, read, delete]: <br>&nbsp;&nbsp;a. Create doc_gen → build task (`start_task=False`) <br>&nbsp;&nbsp;b. `error_sim.create()` → `task_manager.add_new_task()` → sleep 5s → `error_sim.revert()` → wait task <br>&nbsp;&nbsp;c. Assert `task.fail == {}` (reads: warning only) <br>&nbsp;&nbsp;d. Assert seqno changed after each op <br>&nbsp;&nbsp;e. `retry_with_no_error()` on any fails |
| `test_timeout_with_successful_crud_for_persist_active` | `simulate_error`, `sdk_timeout` | 1. Single `get_random_node()` → force `MAJORITY_AND_PERSIST_TO_ACTIVE` <br>2. Capture seqno["init"] → `error_sim.create()` <br>3. Parallel CREATE/UPDATE/READ/DELETE tasks → sleep `sdk_timeout - 20s` <br>4. Capture seqno["withinTimeout"] → assert **unchanged** vs ["init"] <br>5. `error_sim.revert()` → wait all tasks → `retry_with_no_error()` on fails <br>6. Capture seqno["afterCrud"] → assert unchanged (persist_active: seqno consistency validated separately) |
| `test_timeout_with_crud_failures` | `simulate_error`, `sdk_timeout` | 1. `getTargetNodes()` → capture seqno["init"], active + replica vb lists <br>2. Build doc_gens for all op types → `error_sim.create()` → sleep 10s → start all tasks <br>3. Wait all → assert `DurabilityAmbiguousException` on all non-read failures <br>4. Assert `int(time.time()) >= expected_timeout` (timeout fired on schedule) <br>5. `error_sim.revert()` <br>6. For each affected node: `validate_vb_seqno_stats()` with retry — assert affected vbuckets seqno **not updated** <br>7. Per failed key: `retry_for_ambiguous_exception()` → assert eventual success |

---

## Collection CRUD

### `collection_crud_success.py`
**Chain:** `CollectionsSuccessTests` → `CollectionBase` → `ClusterSetup`

**What this layer adds:** positive collection-scoped CRUD (doc + subdoc) with optional error injection. Validation via vbucket-details stats and `validate_docs_per_collections_all_buckets`.

| Test Method | Key Params | Step-by-step Flow |
|---|---|---|
| `test_basic_ops` | `durability_level` | 1. Build `verification_dict` from `collection.num_items` across all scopes <br>2. `verify_vbucket_details_stats()` baseline check <br>3. Async CRUD spec (create 100%, update 25%, delete 25%) → parallel `__perform_collection_crud()` (2 scopes + 10 collections + docs) → wait → validate results <br>4. `validate_docs_per_collections_all_buckets()` <br>5. Update `verification_dict` from task → re-verify vbucket-details → `validate_cruds_from_collection_mutation()` |
| `test_with_persistence_issues` | `simulate_error`, `durability_level` (skipped for PERSIST variants) | 1. `DurabilityHelper.getTargetNodes()` → per node: `Cbstats`, capture `vbucket_seqno["init"]` + `failover_stats["init"]` <br>2. `CouchbaseError/DiskError.create()` <br>3. Async CRUD spec → parallel `__perform_collection_crud(mutation_num=2)` → wait → validate <br>4. `error_sim.revert()` + sleep(10) <br>5. `validate_docs_per_collections_all_buckets()` <br>6. Capture seqno + failover ["afterCrud"] → assert seqno **changed**, failover **unchanged** |
| `test_with_process_crash` | `simulate_error`, `num_replicas >= 2` | 1. Capture seqno + failover ["init"] → get active vbs of target node <br>2. Async CRUD spec (excluding active vbs of target) → sleep 5s → `CouchbaseError.create()` → parallel collection CRUD <br>3. Wait → validate <br>4. `error_sim.revert()` → ephemeral: rebalance retry up to 2x <br>5. Validate failover: `KILL_MEMCACHED` → changed; `STOP_MEMCACHED` → unchanged; ephemeral + other → changed |
| `test_non_overlapping_similar_crud` | `doc_ops`, `durability_level` | 1. Verify baseline vbucket-details stats <br>2. Build async_write spec + sync_write spec for `doc_ops` type <br>3. Run both tasks in parallel → wait both → validate |
| `test_crud_with_transaction` | `transaction_start_time` ("before_collection_crud" or "after_collection_crud"), `num_items` | 1. Build atomicity task (CREATE, `start_task=False`) <br>2. If `before`: add atomicity task first → start CRUD task; if `after`: start CRUD first → then add atomicity <br>3. Wait both → `validate_cruds_from_collection_mutation()` |
| `test_sub_doc_basic_ops` | `durability_level` | 1. Verify baseline vbucket stats <br>2. SubDoc INSERT 100% → wait → verify doc count + vbucket stats <br>3. SubDoc UPSERT 30% + REMOVE 30% → parallel `__perform_collection_crud(mutation_num=3)` → wait <br>4. `validate_docs_per_collections_all_buckets()` |
| `test_sub_doc_non_overlapping_similar_crud` | `op_type` (insert/upsert/remove) | 1. `load_data_for_sub_doc_ops()` <br>2. Build async spec + sync spec for `op_type` subdoc op <br>3. Run both in parallel → wait → validate |
| `test_sub_doc_with_persistence_issues` | `simulate_error`, `durability_level` (MAJORITY only) | Same structure as `test_with_persistence_issues` but load spec uses subdoc INSERT/UPSERT/REMOVE |
| `test_sub_doc_with_process_crash` | `simulate_error`, `num_replicas >= 2` | Same structure as `test_with_process_crash` but load spec uses subdoc ops |

---

### `collection_crud_negative.py`
**Chain:** `CollectionDurabilityTests` → `CollectionBase` → `ClusterSetup`

**What this layer adds:** negative collection-scoped durability — validates exceptions and that vbucket seqno does not advance during failures.

**setUp note:** Pre-populates `self.verification_dict` from existing `collection.num_items`.

| Test Method | Key Params | Step-by-step Flow |
|---|---|---|
| `test_crud_failures` | `sub_doc_test` (bool) | 1. `__get_random_durability_level()` (excludes NONE) → verify baseline vbucket stats <br>2. Durable CRUD spec x2 (MB-34064) → assert doc count **unchanged** → assert vbucket seqno unchanged <br>3. Async CRUDs → assert success <br>4. Update `verification_dict` → verify vbucket-details |
| `test_durability_abort` | — | 1. `__get_d_level_and_error_to_simulate()` → picks d_level + matching error type <br>2. Per KV node: get target vb type (replica or active for PERSIST_ACTIVE) → `CouchbaseError.create()` → run spec → `revert()` <br>3. Verify `sync_write_aborted_count` in vbucket-details <br>4. `validate_doc_loading_results()` (retry aborted docs) → verify `sync_write_committed_count` |
| `test_sync_write_in_progress` | `doc_ops` (semicolon pair) | 1. `__get_d_level_and_error_to_simulate()` <br>2. `getTargetNodes()` → capture active + replica vb lists <br>3. `CouchbaseError.create()` → start bulk task_1 → sleep 5s <br>4. Per collection per doc: `client.crud(doc_ops[1])` → assert `AmbiguousTimeoutException` + `KV_SYNC_WRITE_IN_PROGRESS` <br>5. Per doc: `client.crud("read")` → assert visibility <br>6. `error_sim.revert()` → wait task_1 → `validate_docs_per_collections_all_buckets()` |
| `test_bulk_sync_write_in_progress` | `doc_ops` | Bulk variant: task_2 targets same docs as task_1 via `async_load_gen_docs`; assert all in task_2.fail with `AmbiguousTimeoutException` |
| `test_sub_doc_sync_write_in_progress` | `doc_ops` (insert/upsert/remove) | 1. `load_data_for_sub_doc_ops()` <br>2. `__get_d_level_and_error_to_simulate()` <br>3. `CouchbaseError.create()` → start doc loading task → sleep 10s <br>4. Per collection per key: attempt all 3 subdoc ops (INSERT/UPSERT/REMOVE) → assert `AmbiguousTimeoutException` + `KV_SYNC_WRITE_IN_PROGRESS` |

---

### `collection_sdk_exceptions.py`
**Chain:** `SDKExceptionTests` → `CollectionBase` → `ClusterSetup`

| Test Method | Key Params | Step-by-step Flow |
|---|---|---|
| `test_collection_not_exists` | — | Create scope/collection → CRUD → drop collection → CRUD → assert `CollectionNotExists` → recreate → CRUD → assert success |
| `test_collections_not_available` | — | Make collection unavailable → CRUD → assert exception → restore → CRUD → assert success |
| `test_timeout_with_successful_crud` | `simulate_error`, `sdk_timeout` | 1. Capture vbucket seqno baseline <br>2. `CouchbaseError.create()` → start CRUD → `error_sim.revert()` before timeout → wait → assert success <br>3. `validate_vb_seqno_stats()` — assert seqno advanced |
| `test_timeout_with_crud_failures` | `simulate_error`, `sdk_timeout` | 1. `CouchbaseError.create()` → start CRUD → do NOT revert → wait timeout → assert `DurabilityAmbiguousException` <br>2. `compare_vb_stat()` → assert seqno **not** advanced for affected vbs |

---

## Protocol / Stats

### `opschangecas.py`
**Chain:** `OpsChangeCasTests` → `CasBaseTest` → `ClusterSetup`

**What this layer adds:** CAS consistency across individual ops and cluster events (rebalance/failover/restart).

| Test Method | Key Params | Flow Summary |
|---|---|---|
| `test_cas_set` | — | Set docs → `_check_cas()` validates CAS ≥ `max_cas` in cbstats |
| `test_cas_updates` | — | Update/replace → assert CAS increments per op |
| `test_cas_deletes` | — | Delete → assert CAS updates correctly |
| `test_cas_expiry` | `ttl` | Load with TTL → wait expiry → `_check_expiry()` validates CAS behavior post-expiry |
| `test_cas_touch` | — | Touch → assert CAS value unchanged |
| `test_cas_getMeta` | — | `getMeta` RPC → validate returned CAS matches vbucket max_cas |
| `test_cas_setMeta_lower` | — | `setMeta` with CAS lower than current → validate conflict resolution outcome |
| `test_cas_setMeta_higher` | — | `setMeta` with CAS higher than current → validate CAS accepted |
| `test_cas_deleteMeta` | — | `deleteMeta` → validate CAS tracking |
| `test_cas_skip_conflict_resolution` | — | Write with `skip_conflict` flag → validate CAS bypasses CR |
| `test_revid_conflict_resolution` | — | Insert → delete → re-insert → assert rev_id-based CR wins |
| `test_cas_conflict_resolution` | — | Multi-node write conflict → assert CAS-based CR determines winner |
| `test_meta_rebalance_out` | `nodes_init` | Load → `rebalance(out)` → `_check_cas()` per vbucket |
| `test_meta_failover` | — | Load → hard failover → `_check_cas()` |
| `test_meta_soft_restart` | — | Load → graceful restart → `_check_cas()` |
| `test_meta_hard_restart` | — | Load → hard reboot → `_check_cas()` |
| `test_restart_revid_conflict_resolution` | — | revid CR validated after node restart |
| `test_rebalance_revid_conflict_resolution` | — | revid CR during active rebalance |
| `test_failover_revid_conflict_resolution` | — | revid CR during failover |
| `test_cas_getMeta_empty_vBucket` | — | `getMeta` on empty vbucket → validate response |
| `test_meta_backup` | — | Load → backup → restore → `_check_cas()` |
| `test_replica_max_cas_no_regression` | `nodes_init=2,replicas=1` | MB-73217. Pick vb with active+replica on different nodes → `set()` to seed HLC → `setWithMeta` a CAS 1h in the future (`SKIP_CONFLICT_RESOLUTION_FLAG`) → wait replica high_seqno catch-up → `setWithMeta` a CAS of 1000 at a higher seqno → assert replica `max_cas` never drops below the planted future CAS and still matches the active |
| `test_max_cas_no_regression_after_failover` | `nodes_init=3,replicas=1` | MB-73217 black-box variant. Same planting sequence → hard failover the active node (driven from another node) → `monitor_rebalance()` → rebuild `VBucketAwareMemcached` → new `set()` on the promoted vbucket must return a CAS greater than the planted future CAS |


**MB-73217 helpers** (private, name-mangled as `_OpsChangeCasTests__*` in stack traces):

| Helper | Purpose |
|---|---|
| `__vb_stat(node_ip, vb, stat)` | Single `vbucket-details` stat off `self.node_data[node_ip]["cb_stat"]` |
| `__wait_for_replication(vb, active_ip, replica_ip)` | Polls replica `high_seqno` until it reaches the active's — without it the `max_cas` assertions can pass vacuously |
| `__pick_vb_with_remote_replica(client)` | First vbucket whose active and first replica sit on different KV nodes |
| `__keys_for_vb(client, vb, n)` | Deterministic keys hashing to one vbucket, using the client's own `_get_vBucket_id` |
| `__plant_future_then_low_cas(...)` | Seed HLC → plant future CAS → replicate a low CAS at a higher seqno; returns the future CAS |

---

### `ooo_returns.py`
**Chain:** `OutOfOrderReturns` → `ClusterSetup`

**Key internal helpers (appear in stack traces):**

| Method | Purpose |
|---|---|
| `crud()` | CRUD with `test_lock` synchronization; appends op order to `ooo_order` list |
| `__validate_crud_result()` | Validates OOO ordering list after all ops complete |
| `__transaction_runner()` | Runs a transaction with lock-ordered tracking |
| `trans_doc_gen()` | Generates transaction document set |

| Test Method | Key Params | Flow Summary |
|---|---|---|
| `test_dgm_reads` | `dgm_percent` | Load to DGM → parallel reads via `crud()` → `__validate_crud_result()` |
| `test_with_sync_write` | `simulate_error` | `CouchbaseError.create()` → parallel sync_writes via `crud()` → validate OOO |
| `test_transaction_with_crud` | — | Interleaved `__transaction_runner()` + `crud()` → validate OOO ordering |
| `test_parallel_transactions` | — | Multiple `__transaction_runner()` in parallel → validate OOO |

---

### `rate_limiting_tests.py`
**Chain:** `KVRateLimitingTests` → `ClusterSetup`

| Test Method | Key Params | Flow Summary |
|---|---|---|
| `test_bucket_limit_crud_and_cli` | `bucket_limit` | Set limit via REST + CLI → `load_docs_to_bucket()` → `get_throttle_stats()` → assert CLI and REST stats match |
| `test_limit_enforcement` | `throttle_limit`, `reject_limit` | Load → `get_throttle_stats()` → assert `throttle_count > 0` and `reject_count > 0` as configured |
| `test_rate_limiting_unavailable_in_ce` | — | CE edition → assert REST returns error when setting rate limit |
| `test_enable_disable_rate_limiting_rest` | — | Enable → load → `get_throttle_stats()` (expect throttle) → disable → load → assert no throttle |
| `test_soft_limit_throttling` | `throttle_limit` | Sustained load above soft limit → assert `throttle_count > 0` |
| `test_hard_limit_rejection` | `reject_limit` | Load beyond hard limit → assert `reject_count > 0` |
| `test_transaction_rate_limiting` | — | Transaction load → validate throttle/reject stats appear correctly |
| `test_throttle_above_reserved_with_free_pool` | `node_capacity`, `bucket_throttle_reserved`, `bucket_throttle_hard_limit` (unset or ≥ `large_node_capacity`; conf uses 100000, as pre-fix only a bucket under a set hard limit skipped the free pool), `large_node_capacity` (100000), `pool_hard_limit` (300), `load_clients`, `load_duration`, `rate_tolerance` | MB-73910, 3 phases on one bucket; limits read via cbstats (UINT64_MAX = unlimited; `node_capacity` from ns_server on builds before MB-74030) and each REST change waited on via `_wait_for_throttle_limits()`. (1) conf node_capacity, hard limit above the load → `_measure_throttled_load()` saturates → assert throttle+reject delta > 0 and Δ(`ru_total`+`wu_total`)/sec ≤ node_capacity × `rate_tolerance`; (2) node_capacity → `large_node_capacity` → assert no throttle and rate > 1.5x reserved (ran on free pool units); (3) `throttleHardLimit` → `pool_hard_limit` → assert throttled at the hard limit (free pool units charged to the bucket gauge) |
| `test_free_pool_shared_between_buckets` | `bucket_size` (required, else the first bucket takes the whole RAM quota), `node_capacity`, `bucket_throttle_reserved`, `bucket_throttle_hard_limit` (100000, above the load) | MB-73910: second bucket `free_pool_bucket` with the same limits → saturate both → each throttled, ≤ reserved + free pool, ≥ 0.8x reserved; total ≤ `node_capacity` × `rate_tolerance` |
| `test_below_reserved_not_throttled_with_free_pool_used_up` | `bucket_size` (required), `node_capacity`, `bucket_throttle_reserved`, `bucket_throttle_hard_limit` (100000, above the load), `paced_ops_per_sec` (default reserved/2) | MB-73910: saturate `free_pool_bucket` (must get throttled = free pool used up) while one client paces `self.bucket` under its reservation → assert `self.bucket` throttle+reject delta == 0 |
| `test_range_scan_throttled_within_continue` | `node_capacity` (high, so the load is not throttled), `bucket_throttle_reserved` (< `scan_hard_limit`), `scan_hard_limit` (20), `num_scan_docs` (256), `scan_timeout` (300), `scan_concurrency` (16, vbuckets scanned in parallel), `bucket_storage` | MB-74302: `_keys_in_one_vbucket()` picks CRC32 keys of one vbucket → SDK-load ~4KB incompressible docs (1 RU each to scan) → wait for persistence → `throttleHardLimit` = `scan_hard_limit` via REST + `_wait_for_throttle_limits()` → `SDKClient.prefix_range_scan(return_ids=True)` in a thread with batch byte/item limits above the data size (one continue could read the whole vbucket) while polling, over one memcached `direct_client`, `stats()` (`ru_total`+`wu_total`, throttle+reject counts; one round trip per sample keeps windows short) and `_range_scan_throttled_stat()` → assert every key once; units charged between two samples ≤ (limit + 2) × (ceil(span) + 1), span = end of later STAT call − start of earlier; per-scan `throttled` stat seen; throttle+reject delta > 0. Pre-fix (8.5.0-1278) one continue charges the whole vbucket: 252 units within ~1s vs 44-66 allowed |

**Key internal methods:**
- `get_throttle_stats()` — fetches throttle-related stats (+ `ru_total`, `wu_total`, `node_capacity`) via `cbstats`
- `load_docs_to_bucket()` — loads docs with configurable concurrency
- `_measure_throttled_load({bucket: ops_per_sec | None})` — time-boxed SDK upsert load (None = `load_clients` saturating clients, number = one paced client), returns server-side units/sec and throttle+reject delta per bucket from `get_throttle_stats()` (cbstats, timestamped at the call midpoint)
- `_throttle_limits(bucket)` — `(node_capacity, reserved, hard_limit)` from `get_throttle_stats()`, None = unlimited
- `_wait_for_throttle_limits(bucket, expected)` — polls `_throttle_limits()` till memcached reflects a REST limit change (60s)
- `_keys_in_one_vbucket(prefix, n)` — n doc ids hashing (CRC32) to the vbucket of `<prefix>0`
- `_range_scan_throttled_stat(mc_client)` — max `vb_<vb>:<uuid>:throttled` from memcached `stats("range-scans")` (scan start/end values are raw key bytes, so `mc_bin_client.stats()` decodes with `errors="replace"`)

---

### `secondary_warmup.py`
**Chain:** `SecondaryWarmup` → `BaseTestCase`

**Note:** Does NOT go through `ClusterSetup`. Bucket configured manually from spec in setUp. Reader thread count set explicitly.

| Test Method | Key Params | Flow Summary |
|---|---|---|
| `test_secondary_warmup` | `warmup_type` ("background" or "blocking"), `num_reader_threads` | 1. `insert_docs()` with TTL → `monitor_secondary_warmup_stats()` baseline <br>2. `kill_memcached_on_nodes()` → trigger warmup <br>3. `trigger_warmup_perform_cruds()` — parallel INSERT/READ/UPSERT during warmup <br>4. `validate_warmup_behavior()` — blocking: reads unavailable until complete; background: reads available during warmup |

**Key internal methods:**

| Method | Purpose |
|---|---|
| `kill_memcached_on_nodes()` | Kills memcached on target nodes to trigger warmup |
| `insert_docs()` | Inserts docs with TTL and verifies |
| `read_docs()` | Reads docs and logs results |
| `upsert_docs()` | Upserts with timeout handling |
| `perform_cruds()` | Executes parallel INSERT/READ/UPSERT with result tracking |
| `monitor_secondary_warmup_stats()` | Monitors warmup state transitions |
| `validate_warmup_behavior()` | Validates read/write availability during warmup |

---

## Basic CRUD & Document Ops

### `basic_ops.py`
**Chain:** Multiple classes → `ClusterSetup`

Common flow: create/load → read → update → delete → `verify_stats_all_buckets()`. Parallel mutations with reader threads. See source for full method list: `grep -n "def test_" pytests/epengine/basic_ops.py`.

| Test Method | Key Params | Flow Summary |
|---|---|---|
| `test_couch_dbdump_json_with_non_utf8_keys` | couchstore bucket (Linux nodes) | MB-73006: map active vBuckets via `Cbstats.vbucket_list` → write 7 docs with raw-bytes keys (2 valid UTF-8, 4 invalid: incomplete `\xc9`, `\xff\xfe`, lone `\x80`, overlong `\xc0\xaf`; plus 1 non-UTF-8 raw body) via `MemcachedClientHelper.direct_client` with explicit CRC32 vbucket (keys re-picked to avoid vb 0, which `mc_bin_client` re-hashes) → `_wait_for_stats_all_buckets` → per vBucket run `couch_dbdump --json --no-body` and `--json` on latest `<data_path>/<bucket_uuid>/<vb>.couch.*` (bucket dir is the uuid, MB-66178; fails upfront if not couchstore) → assert exit code 0, every line JSON, invalid keys have `\ufffd` in `id` + `"id_not_utf8": true`, valid keys unchanged and unflagged, bodies `\ufffd`-replaced |
| `test_mb_65486` | `watch_duration`(120), `num_watch_vbs`(8), `min_flips`(5), `kill_attempts`(3), `miss_ops_rate`(5000) (needs couchstore + `bucket_eviction_policy=fullEviction`, Linux node with `cbc-pillowfight`) | MB-65486 / CBSE-23654: create `num_items` docs targeting the first `num_watch_vbs` active vBuckets → `cbepctl set flush_param bfilter_enabled false` (explicit node REST creds) so get-misses bg-fetch → continuous UPDATE on those vBuckets + node-side `cbc-pillowfight --no-population --set-pct 0` get-misses → run `scripts/couchstore_header_watch.py` on the node (copied to `/tmp`, server's bundled python3) over `<data_path>/<bucket_uuid or name>/<vb>.couch.*` tail blocks → assert `flip_confirmed >= min_flips` (header first written with Data block type, then 1-byte flip to Header), `torn_header == bad_header == 0`, `ep_data_read_failed`/`ep_data_write_failed` unchanged, `ep_bg_fetched` moved, no new `checksum fail` in memcached.log → rerun watcher with `--kill-pid <memcached>` (SIGKILL on first pending header) → `_wait_warmup_completed` → `od` the killed block, expect the header bytes unchanged with type 0x00 (orphaned; retries if the flip won the race) → `verify_stats_all_buckets(num_items)` + READ all docs + no read failures / checksum fails. Pre-fix builds (7.6.x < 7.6.13-9337) fail on `flip_confirmed=0` and show `torn_header > 0` |
| `test_defragmenter_sleep_time` | `iterations`, `validate_frag_backpressure` (needs `nodes_init=1`, couchstore, `bucket_size=100`, `compression_mode=off`) | MB-55943: load `num_items` → assert `ep_defragmenter_num_visited` > 0 → update `iterations` times → assert `num_moved`/`num_visited` > 0. With `validate_frag_backpressure=True` (MB-55537, runs first on the empty bucket via `_validate_frag_backpressure`): direct memcached client; disable defragmenter + `fragmentation_backpressure_enabled`; load 1KB docs till `ep_arena_memory_allocated` ≥ 0.7x quota → delete all but one per jemalloc slab (stride = `regs` parsed from `stats allocator`) → pulse `checkpoint_memory_ratio` to 0.01, wake recovery with a tiny SET (`ETMPFAIL` expected), wait for `ep_checkpoint_memory` to settle, restore the ratio (left at 0.01 every later SET gets checkpoint-full `ETMPFAIL`) → load 4KB docs till resident > 1.1x quota → same delete + pulse → assert allocated < quota < resident; enable gate → probe SET gets `ETMPFAIL`, `ep_fragmentation_tmp_ooms` and `ep_tmp_oom_errors` +1 per rejection; set `defragmenter_age_threshold=255` + enable defragmenter → `ep_defragmenter_num_moved` rises (sleep time not checked, recovery sleep shows only for ms, MB-74261) → resident ≤ quota → SETs accepted, counters stable. Restores changed params in `finally` |
| `test_frag_backpressure_min_quota` | needs `nodes_init=1`, couchstore, `bucket_size=100`, valueOnly, `compression_mode=off` | MB-74342: gate engages only when `ep_max_size` ≥ `fragmentation_backpressure_min_quota` (default 7GiB). Uses `FragBackpressureUtils` (`couchbase_utils/bucket_utils/frag_backpressure_utils.py`) (same builder as `_validate_frag_backpressure`) → assert defaults `fragmentation_backpressure_enabled=true`, min_quota=7516192768 → disable only the defragmenter (gate left at defaults) and build allocated < quota < resident with frag ≥ `defragmenter_auto_upper_threshold`; build must not get `ETMPFAIL`, `ep_fragmentation_tmp_ooms` unchanged → 50 probe SETs + 20 `evict_key`+GET bgfetches accepted (`ep_bg_fetched` +20), counters unchanged → `defragmenter_age_threshold=255` + defragmenter on for 30s: `ep_defragmenter_num_moved` unchanged (no recovery mode) → min_quota=quota+1: SETs accepted → min_quota=quota: SET and bgfetch `ETMPFAIL`, each +1 on `ep_fragmentation_tmp_ooms` and `ep_tmp_oom_errors` → min_quota=0: SET rejected → min_quota=default: SET accepted while resident still > quota, counters stable. Restores changed params in `finally` |
| `test_rebalance_frag_backpressure_min_quota` | `stall_window` (120), `release_timeout` (300); needs `nodes_init=1` + a spare node, couchstore, `bucket_size=100`, valueOnly, `compression_mode=off` | MB-74342 rebalance hang: disable file-based rebalance (`set_file_based_rebalance`, tearDown restores) → defragmenter off on the single KV node → `_build_frag_under_min_quota` (allocated < quota < resident, gate at defaults must not reject) → `min_quota=0`: probe SET `ETMPFAIL` (control) → `async_rebalance` in the spare node (`retry_get_process_num` covers the hold) → progress unchanged for `stall_window`, probe still rejected, logs 'BackfillManager::backfill snoozing' count → restore min_quota (RSS still > quota) → progress moves within 60s, rebalance completes within `release_timeout` → `verify_stats_all_buckets` item count unchanged. Restores params in `finally`, stops a running rebalance |
| `test_kv_curr_connections_bucket_metrics` | `nodes_init=1` | For each KV node: (1) `query_prometheus(kv_curr_connections)` → assert bucket label present for every bucket, values ≥ 0, bucket sum ≤ node-level, node-level still exists; (2) `query_prometheus(kv_curr_connections_closing)` → assert bucket label present, each bucket value ≤ 1 |
| `test_compaction_outcome_and_running_stats` | `num_items`, `doc_size`, `bucket_storage`, `replicas` | MB-73521: `_disable_auto_compaction()` (fragmentation thresholds 100%, `bucket_util.disable_compaction()` leaves ns_server's 30% default) → `_load_and_update_docs()` (create + update, wait persistence) → `compaction_max_concurrent_ratio=0` via `Cbepctl` on every KV node (caps to 1 running compaction) → memcached `direct_client` per node → `_sample_compaction_stats()` thread polls `client.stats()` back to back → `async_compact_bucket` → `_wait_for_compactions_to_drain()` (pending + running back to 0) → per node assert `ep_running_external_compactions` peaked at exactly 1 and never > `ep_pending_compactions`, internal stays 0, pending seen > running > 0 (queued ones told apart), `ep_compaction_succeeded` +(`vb_active_num` + `vb_replica_num`), failed/aborted unchanged, KV Prometheus `kv_ep_compaction_succeeded` == cbstats and `kv_ep_running_compactions{trigger=internal/external}` == 0 |
| `test_running_internal_compactions_on_collection_drop` | `num_items`, `doc_size`, `bucket_storage` | MB-73521: `_disable_auto_compaction()` → create `dropped_collection` → `_load_and_update_docs()` into it → ratio 0 → sample as above while `drop_collection` → wait for KV-scheduled purge compactions to drain → per node assert pending > 0 with none running seen (snoozed for `collections_drop_compaction_delay`), `ep_running_internal_compactions` peaked at 1, ≤ pending, external stays 0, `ep_compaction_succeeded` +(`vb_active_num` + `vb_replica_num`) (docs in every vbucket), failed/aborted unchanged, Prometheus running gauges 0 |
| `test_ops_get_bgfetch` | `nodes_init=1` (collection counters are per node), `num_keys` (default 50), `bucket_storage=magma`, `bucket_eviction_policy` unset (magma → fullEviction) | MB-73502: fails if `nodes_in_cluster != 1` → creates a second bucket `bgfetch_<policy>` (same storage, `bucket_size`, the other eviction policy) and runs every step below on both buckets via `_bgfetch_validate_bucket()`, failures tagged `[<evictionPolicy>]` → per bucket, `MemcachedClientHelper.direct_client` on the default collection (closed via `addCleanup`, XATTR negotiated) → snapshot `ops_get` / `ops_get_bgfetch` (`stats collections`) plus `ep_bg_fetched`, `ep_bg_meta_fetched`, `cmd_lookup` (`stats ""`) on the same connection (stat calls do not move them). `basic_ops.setUp` loads no docs; every step uses `num_keys` fresh keys `<prefix>_<5-digit index>`, persisted (`_wait_for_stats_all_buckets`) then evicted, and `_bgfetch_run()` asserts **exact** deltas via `log_failure()` (N = `num_keys`): <br>1. Get resident → `ops_get +N`, `bgfetch +0`, `ep_bg_fetched +0`, `cmd_lookup +N` <br>2. Get evicted → `+N/+N` (not `ops_get +2N`), `ep_bg_fetched +N`, `cmd_lookup +N` <br>3. Touch, GetLocked evicted → `+N/+N`, `ep_bg_fetched +N`; Touch `cmd_lookup +0` <br>4. Incr, Append evicted → `+N/+N`, `ep_bg_fetched +N`, `cmd_lookup +0` (read goes through `getInternal`) <br>5. Touch, GetLocked never-written → ENOENT, `ops_get +N`; value eviction `bgfetch +0`; full eviction `bgfetch == ep_bg_fetched` (bloom-filter false positives) <br>6. GetLocked deleted+persisted → ENOENT, `ops_get +N`, `bgfetch`/`ep_bg_fetched` `+N` full eviction, `+0` value eviction <br>7. DelWithMeta evicted system-xattr docs (created by raw SetWithMeta with `DATATYPE_XATTR`) → `+0/+0`, `ep_bg_fetched + ep_bg_meta_fetched >= N` <br>8. Overall `ops_get_bgfetch <= ops_get` per bucket → `validate_test_failure()` once both buckets are done. Expected counting from kv_engine 55104c04a, verified on 8.5.0-1276: `ops_get` on the pass that terminates the op (any status), `ops_get_bgfetch` on the pass that queues the bgfetch |

---

### `expiry_maxttl.py`
**Chain:** `ExpiryMaxTTL` → `ClusterSetup`

| Test Method | Key Params | Flow Summary |
|---|---|---|
| `test_maxttl_lesser_doc_expiry` | `maxttl`, `doc_ttl < maxttl` | Load with `doc_ttl` → wait `doc_ttl` → run expiry pager → assert count drops at `doc_ttl` |
| `test_maxttl_greater_doc_expiry` | `maxttl`, `doc_ttl > maxttl` | Load → wait `maxttl` → pager → assert count drops at `maxttl` not `doc_ttl` |
| `test_set_maxttl_on_existing_bucket` | — | Load → update bucket `maxTTL` → load more → validate expiry with new maxTTL |
| `test_maxttl_possible_values` | `maxttl` | Attempt bucket create with various maxTTL values → assert valid/invalid responses |
| `test_update_maxttl` | — | Change maxTTL mid-test → validate both old and new TTL docs expire correctly |
| `test_maxttl_with_doc_updates` | — | Load → update docs → assert TTL reset to maxTTL on update |
| `test_maxttl_with_sync_writes` | `durability_level` | Sync_write load with TTL → wait → validate expiry honored |
| `test_maxttl_with_timeout` | `simulate_error` | Induce timeout → load with TTL → revert → validate eventual expiry |
| `test_ttl_less_than_durability_timeout` | `sdk_timeout > ttl` | Race: TTL expires before durability timeout → validate behavior |
| `test_persistent_metadata_purge_age_purge_validation` | `purge_age` | Load → expire → assert metadata purged after `purge_age` |

---

### `documentkeys.py`
**Chain:** `DocumentKeysTests` → `ClusterSetup`

| Test Method | Key Params | Flow Summary |
|---|---|---|
| `test_dockey_whitespace_data_ops` | — | Load with whitespace keys → CREATE/UPDATE/DELETE → `_persist_and_verify()` |
| `test_dockey_binary_data_ops` | — | Binary key chars → CRUD → verify persistence stats |
| `test_dockey_unicode_data_ops` | — | Unicode keys → CRUD → verify |
| `test_dockey_whitespace_views` | — | Whitespace keys → create view → query → `_verify_with_views()` |
| `test_dockey_binary_views` | — | Binary keys → view query |
| `test_dockey_unicode_views` | — | Unicode keys → view query |
| `test_dockey_whitespace_dcp` | — | Whitespace keys → hard failover → DCP validation |
| `test_dockey_binary_dcp` | — | Binary keys → DCP |
| `test_dockey_unicode_dcp` | — | Unicode keys → DCP |

**Key internal methods:**

| Method | Purpose |
|---|---|
| `_persist_and_verify()` | Waits for persistence and validates cbstats |
| `_verify_with_views()` | Creates view, queries it, validates results |
| `_dockey_data_ops()` | Drives CREATE/UPDATE/DELETE with a given key set |
| `_dockey_dcp()` | Triggers failover and validates DCP stream |

---

## Bucket-Level Durability

### `bucket_level_durability.py`
**Chains:**
- `CreateBucketTests` → `BucketDurabilityBase` → `ClusterSetup`
- `BucketDurabilityTests` → `BucketDurabilityBase` → `ClusterSetup`

**What this layer adds:** validates bucket-level durability configuration across bucket types (couchbase/ephemeral) and all durability levels.

**setUp note:** `BucketDurabilityBase.setUp` opens `RemoteMachineShellConnection` per KV node into `vbs_in_node`. `tearDown` **disconnects all of them** — stack frame in `tearDown` at `disconnect()` is normal cleanup, not a failure.

| Test Method | Class | Key Params | Flow Summary |
|---|---|---|---|
| `test_create_bucket_using_cli` | `CreateBucketTests` | `load_docs_using` | For each d_level in [NONE, MAJORITY, MAJORITY_AND_PERSIST_TO_ACTIVE, PERSIST_TO_MAJORITY]: <br>1. `create_default_bucket(bucket_dict)` with that d_level <br>2. `init_java_clients(bucket)` — `reset_java_loader_tasks()` then `create_clients_in_pool()` <br>3. `sleep(10)` — wait for SDK client warmup <br>4. `validate_durability_with_crud(bucket, d_level, verification_dict)` — see `BucketDurabilityBase` row in Base Class Capabilities <br>5. `cb_stat_verify(bucket, verification_dict)` — asserts `ops_create`, `sync_write_aborted_count`, `sync_write_committed_count` match expected from step 4 <br>6. `reset_java_loader_tasks()` <br>7. `delete_bucket(bucket)` <br>**With `sirius_java_sdk`:** see [sirius-java-sdk.md](sirius-java-sdk.md) for the full DocLoader integration flow and known failure signatures |
| `test_create_bucket_using_rest` | `CreateBucketTests` | — | Same as CLI but via REST API |
| `test_durability_with_bucket_level_none` | `BucketDurabilityTests` | `doc_durability` | Bucket d_level=NONE; for each doc d_level: `validate_durability_with_crud()` → `cb_stat_verify()` |
| `test_ops_only_with_bucket_level_durability` | `BucketDurabilityTests` | `bucket_durability` | Doc ops with `doc_durability=""` (inherits bucket level) → `cb_stat_verify()` |
| `test_sub_doc_op_with_bucket_level_durability` | `BucketDurabilityTests` | `bucket_durability` | SubDoc ops inheriting bucket durability → `cb_stat_verify()` |
| `test_higher_durability_level_from_client` | `BucketDurabilityTests` | — | Client d_level > bucket d_level → effective = client → `validate_durability_with_crud()` |
| `test_lower_durability_level_from_client` | `BucketDurabilityTests` | — | Client d_level < bucket d_level → effective = bucket → validate |
| `test_update_durability_level` | `BucketDurabilityTests` | — | CRUD → update bucket d_level → CRUD again → `cb_stat_verify()` |
| `test_update_durability_between_doc_op` | `BucketDurabilityTests` | — | Update bucket d_level mid-CRUD → assert new level applies to subsequent ops |
| `test_sync_write_in_progress` | `BucketDurabilityTests` | `simulate_error` | Same sync-write-in-progress pattern as `DurabilityFailureTests` but at bucket-level durability |
| `test_observe_scenario` | `BucketDurabilityTests` | — | Observe-based persistence check → validate with bucket durability active |
| `test_durability_impossible` | `BucketDurabilityTests` | — | Create bucket with d_level requiring more nodes than available → assert creation fails |
