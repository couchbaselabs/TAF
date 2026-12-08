# Fusion Test Coverage

**Authoritative test plan (GDrive):** [Fusion2 - E2E Capella Integration Test Plan](https://docs.google.com/document/d/1rVaNJ9ybrF0vDB-oLYL8GY5U-9ZFDLLJg_liixRmVCw)

This file maps each section of the GDrive plan to its TAF implementation. It is the only fusion test document maintained in this repo.

Status legend: ✅ Automated · 🔲 Planned (stub/file exists) · ⬜ Not Started

---

## §1 Enable / Disable / Stop Fusion

> The `aGoodDoctor/fusion/fusion_enable_disable_test.py` lifecycle suite
> (`FusionEnableDisableTests`) was removed. Its shared `_FusionTestBase` now
> lives in `fusion_fallback_test.py`. The on-prem storage lifecycle suite at
> `pytests/storage/fusion/fusion_enable_disable.py` is unaffected.

---

## §1a Fusion Backup / Restore (Capella Dedicated)

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_backup_restore.py` | `FusionBackupRestore` | `test_backup_restore_fusion_enabled_to_enabled` | ✅ |
| | | `test_backup_restore_fusion_enabled_to_disabled` | ✅ |
| | | `test_backup_restore_fusion_disabled_to_enabled` | ✅ |
| | | `test_backup_restore_fusion_disabled_to_disabled` | ✅ |

> **Restore behaviour note (observed):** a Fusion restore brings back KV
> **primary data only** — it does **not** re-apply the `IsFusionGuestVolume`
> snapshots to recreate guest volumes on the target. Data integrity is intact
> (verified by doc-count checks); guest volumes are regenerated on the **next
> Fusion rebalance**. Snapshot-verification tests that check post-restore guest
> volumes therefore trigger a rebalance first
> (`regenerate_guest_volumes_via_rebalance`) and assert guest volumes come back,
> rather than expecting the backup's exact count/per-node mapping. This differs
> from the design doc ("guest volumes recreated during restoration") — flagged
> for the backup/fusion team to confirm intended behaviour.

---

## §1a Fusion Backup / Restore (Capella Dedicated)

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
**Main e2e matrix — `fusion_backup_restore.py` / `FusionBackupRestore`** (the 15-case
source×target × guest-volume × transition matrix, plus a self-cluster restore):

| TAF Method | Sheet TC | Status |
|---|---|---|
| `test_disabled_source_to_disabled_target` | TC1 | ✅ |
| `test_disabled_source_to_enabled_target_without_guest_volumes` | TC2 | ✅ |
| `test_disabled_source_to_enabled_target_with_guest_volumes` | TC3 | ✅ |
| `test_enabled_source_without_guest_volumes_to_disabled_target` | TC4 | ✅ |
| `test_enabled_source_without_guest_volumes_to_enabled_target_without_guest_volumes` | TC5 | ✅ |
| `test_enabled_source_without_guest_volumes_to_enabled_target_with_guest_volumes` | TC6 | ✅ |
| `test_enabled_source_with_guest_volumes_to_disabled_target` | TC7 | ✅ |
| `test_enabled_source_with_guest_volumes_to_enabled_target_without_guest_volumes` | TC8 | ✅ |
| `test_enabled_source_with_guest_volumes_to_enabled_target_with_guest_volumes` | TC9 | ✅ |
| `test_disabled_source_to_target_while_enabling` | TC10 | ✅ |
| `test_enabled_source_to_target_while_enabling` | TC11 | ✅ |
| `test_disabled_source_to_target_while_disabling_without_guest_volumes` | TC12 | ✅ |
| `test_enabled_source_to_target_while_disabling_without_guest_volumes` | TC13 | ✅ |
| `test_disabled_source_to_target_while_disabling_with_guest_volumes` | TC14 | ✅ |
| `test_enabled_source_to_target_while_disabling_with_guest_volumes` | TC15 | ✅ |
| `test_enabled_source_with_guest_volumes_self_cluster_restore` | — (extra) | ✅ |

**Small functional snapshot checks — `fusion_snapshot_verification.py` /
`FusionSnapshotVerification`** (backup-side snapshot inventory / tags / lifecycle
scenarios NOT covered by the restore-flow matrix above):

| TAF Method | What it uniquely verifies | Status |
|---|---|---|
| `test_guest_volume_snapshots_created_during_backup` | backup creates guest-volume EBS snapshots | ✅ |
| `test_guest_volume_snapshots_match_attached_state` | only currently-attached GVs snapshotted across cycles | ✅ |
| `test_no_guest_vol_snapshots_no_rebalance` | Fusion ON + 0 rebalances → 0 GV snapshots | ✅ |
| `test_guest_volume_snapshot_tags_all_clouds` | EBS snapshot tag structure | ✅ |
| `test_backup_during_fusion_state_transition` | backup while disabling Fusion on the **source** | ✅ |
| `test_guest_volume_snapshot_cleanup_after_backup_deletion` | deleting a backup purges primary + GV snapshots | ✅ |
| `test_backup_large_guest_volume_inventory` | large guest-volume inventory (scale) | ✅ |

> **Dedup note:** restore-flow cases that used to live in
> `fusion_snapshot_verification.py` (recreate-GV-from-snapshots, cross-cluster,
> same-cluster, bucket-cleaned-on-restore, node-mapping, nodes-with-no-GV,
> empty-bucket, count-mismatch) are now covered by the matrix in
> `fusion_backup_restore.py` and were removed to avoid duplication. Node-mapping
> and source/target GV counts are logged by the matrix runner.

> **Restore behaviour note (observed):** a Fusion restore brings back KV
> **primary data only** — it does **not** re-apply the `IsFusionGuestVolume`
> snapshots to recreate guest volumes on the target. Data integrity is intact
> (verified by doc-count checks); guest volumes are regenerated on the **next
> Fusion rebalance**. The snapshot-verification tests therefore trigger a
> rebalance before asserting guest volumes return. This differs from the design
> doc ("guest volumes recreated during restoration") — flagged for the
> backup/fusion team to confirm intended behaviour.

### Not automated (and why)

These plan cases are **not** automatable from TAF without infrastructure that
doesn't exist here (control-plane fault injection, precise mid-operation timing
hooks, or TB-scale / multi-region setups). Listed so the gap is explicit:

| Plan test | Why not automated |
|---|---|
| `test_restore_bucket_cleanup_races_with_active_fusion_sync` | timing race (clean bucket while accelerators read) — not deterministic from TAF |
| `test_backup_during_fusion_rebalance_in_progress` | must fire backup at a precise mid-rebalance sub-phase |
| `test_backup_during_accelerator_active_write` | must fire backup during the S3→guest-volume download window |
| `test_backup_during_guest_volume_attach_detach_race` | timing race during post-rebalance detach |
| `test_restore_aborts_pending_guest_volume_deletion_jobs` | needs CP job-queue inspection + precise timing (no TAF hook) |
| `test_backup_mid_write_restore_consistency` | mid-download timing window |
| `test_backup_guest_volume_snapshot_failure` | needs to inject a CSP snapshot failure on one volume |
| `test_restore_fails_if_guest_volume_snapshot_missing` | premise contradicts observed behaviour (restore ignores guest-vol snapshots, so deleting one does not fail restore) |
| `test_restore_fusion_bucket_cleanup_failure` | needs S3 permission-denied injected on the CP's bucket (CP uses its own creds) |
| `test_restore_fusion_storage_lookup_failure` | needs to corrupt the CP FusionStorage tracker record (CP-internal DB) |
| `test_restore_fusion_object_client_failure` | needs a CSP credential failure injected into the CP |
| `test_guest_volume_snapshots_max_slots` | needs ~TB-scale data to fill 22 guest volumes/host |
| `test_backup_restore_cross_region_fusion` | `provision_fusion_cluster` deploys one region; no cross-region snapshot-copy support — needs plumbing |

---

## §2 Fusion Rebalance at Scale

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_accelerator_lifecycle_test.py` | `FusionAcceleratorLifecycleTest` | `test_accelerator_deployment` (was `test_accelerator_creation_during_rebalance` + `test_accelerator_instance_type_validation`) | ✅ |
| | | `test_accelerator_termination_after_rebalance` | ✅ |
| | | `test_ebs_guest_volume_full_lifecycle` | ✅ |
| | | `test_back_to_back_rebalances_no_orphaned_volumes` | ✅ |
| | | fusion state stays 'enabled' — background watcher in `test_fusion_scaling_lifecycle` | ✅ |
| | | `test_accelerator_instance_count_matches_data_size` | ✅ |
| *(no file yet)* | — | EBS slot limits (>24 vol/node), compute quota limits | ⬜ |
| *(no file yet)* | — | Remove node with attached guest volumes | ⬜ |
| *(no file yet)* | — | Rebalance in low-availability regions | ⬜ |
| *(no file yet)* | — | Rebalance during each fusion transitional state | ⬜ |
| *(no file yet)* | — | Full fusion logs used/downloaded post-rebalance | ⬜ |
| *(no file yet)* | — | Hydration failure (unmount EBS, remount) | ⬜ |
| *(no file yet)* | — | 100% RR / 1% RR cache miss ratio validation | ⬜ |
| *(no file yet)* | — | Full compaction during hydration | ⬜ |

---

## §3 Fusion Health Checks

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_health_test.py` | `FusionHealthTest` | `test_stop_start_fusion_resumes_s3_upload` | ✅ |
| *(no file yet)* | — | Pending sync stays <100 GB/node under constant load | ⬜ |
| *(no file yet)* | — | Log file count ≤100/vB (slow-creates, 20 GB/vB) | ⬜ |
| *(no file yet)* | — | Migration progress visible post-rebalance | ⬜ |

---

## §4 NS Server Uploader Management at Scale

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| *(no file yet)* | — | vB uploader change rules (existing vs new node) | ⬜ |
| *(no file yet)* | — | Pure-creates workload: no log deletion on compute change | ⬜ |
| *(no file yet)* | — | Uploader balancing: 3→27→3 node scaling at 10TB | ⬜ |
| *(no file yet)* | — | Add 1 / 2 / N-1 nodes, verify uploader rebalance | ⬜ |

---

## §5 Bucket Operations

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_bucket_ops_test.py` | `FusionBucketOpsTest` | `test_bucket_flush_cleans_s3_objects` | ✅ |
| | | `test_bucket_delete_after_rebalance_cleans_guest_volumes` | ✅ |
| | | `test_bucket_flush_after_rebalance_no_guest_volumes` | ✅ |
| | | `test_bucket_drop_during_guest_volume_deletion` | ✅ |
| | | `test_bucket_drop_and_recreate_loop` | ✅ |
| | | `test_full_compaction_with_fusion_enabled` | ✅ |
| | | `test_replica_change_uploader_map_unchanged` | ✅ |
| | | `test_flush_during_active_s3_upload` | ✅ |
| | | `test_multi_bucket_flush_cleans_all_s3_prefixes` | ✅ |
| | | `test_bucket_delete_no_prior_rebalance_s3_prefix_cleaned` | ✅ |

---

## §6 Cluster On/Off

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_cluster_on_off_test.py` | `FusionClusterOnOffTest` | `test_cluster_off_on_with_pending_sync_resumes_upload` | ✅ |
| | | `test_cluster_off_on_while_guest_volumes_present` | ✅ |
| | | `test_cluster_off_on_after_guest_volume_detach` | ✅ |
| | | `test_cluster_on_off_functional` | ✅ |
| | | `test_cluster_off_on_snapshot_backup_restore_same_cluster` | ✅ |
| | | `test_enable_fusion_then_immediately_turn_off_cluster` | ✅ |

---

## §7 Fusion Accelerator

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_accelerator_lifecycle_test.py` | `FusionAcceleratorLifecycleTest` | `test_no_public_ip_on_accelerator_nodes` | ✅ |
| | | `test_guest_volume_properties` | ✅ |
| | | `test_guest_volume_size_scales_with_data` | ✅ |
| | | `test_asg_deleted_after_rebalance_within_5_mins` | ✅ |
| `fusion_accelerator_chaos_test.py` | `FusionAcceleratorChaosTest` | `test_remove_node_with_attached_guest_volumes` | ✅ |
| | | `test_slot_exhaustion_triggers_fallback_replacement` | ✅ |
| | | `test_abort_rebalance_invalidates_manifest` | ✅ |
| | | `test_kill_memcached_during_extent_migration` | ✅ |
| | | `test_accelerator_node_termination_resilience` (moved from lifecycle) | ✅ |
| | | `test_accelerator_stopped_mid_download` | ✅ |
| | | `test_accelerator_volume_detached_during_download` | ✅ |
| | | `test_download_rate_limit_outlasts_lease_fails_rebalance` | ✅ |
| | | `test_s3_disrupt_during_download` | ✅ |
| | | `test_s3_disrupt_flapping_during_download` | ✅ |
| | | `test_s3_disrupt_outlasts_lease_during_download` | ✅ |
| | | `test_s3_disrupt_kv_uploads_across_rebalance_start` | ✅ |
| | | `test_s3_logstore_blocked_kv_uploads_across_rebalance_start` | ✅ |
| `fusion_fallback_test.py` | `FusionFallbackInstanceTypeTests` | `test_fallback_when_top_n_instance_types_unavailable` | ✅ |
| | | `test_fallback_exhausts_all_arm_types_falls_back_to_x86` | ✅ |
| | | `test_no_public_ip_on_accelerator_nodes` | ✅ |
| *(no file yet)* | — | Log file variants: large count (slow mutations) | ⬜ |
| *(no file yet)* | — | Log file variants: large size (post log cleaning) | ⬜ |
| | | `test_accelerator_instance_count_matches_data_size` | ✅ |

---

## Fusion Accelerator Chaos

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_accelerator_chaos_test.py` | `FusionAcceleratorChaosTest` | `test_remove_node_with_attached_guest_volumes` | ✅ |
| | | `test_slot_exhaustion_triggers_fallback_replacement` | ✅ |
| | | `test_abort_rebalance_invalidates_manifest` | ✅ |
| | | `test_kill_memcached_during_extent_migration` | ✅ |
| | | `test_accelerator_node_termination_resilience` | ✅ |
| | | `test_accelerator_stopped_mid_download` | ✅ |
| | | `test_accelerator_volume_detached_during_download` | ✅ |
| | | `test_download_rate_limit_outlasts_lease_fails_rebalance` | ✅ |
| | | `test_s3_disrupt_during_download` | ✅ |
| | | `test_s3_disrupt_flapping_during_download` | ✅ |
| | | `test_s3_disrupt_outlasts_lease_during_download` | ✅ |
| | | `test_s3_disrupt_kv_uploads_across_rebalance_start` | ✅ |
| | | `test_s3_logstore_blocked_kv_uploads_across_rebalance_start` | ✅ |

---

## §8 AWS Fault Injection (FIS)

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_fallback_test.py` | `FusionFallbackInstanceTypeTests` | `test_fallback_when_top_n_instance_types_unavailable` | ✅ |
| | | `test_fallback_exhausts_all_arm_types_falls_back_to_x86` | ✅ |
| `fusion_accelerator_chaos_test.py` | `FusionAcceleratorChaosTest` | S3 unavailability, deterministic single-rebalance faults (`aws:network:disrupt-connectivity`, scope=s3) — download path: `test_s3_disrupt_during_download` (one bounded outage on accelerator subnets), `test_s3_disrupt_flapping_during_download` (repeated short outages), `test_s3_disrupt_outlasts_lease_during_download` (outage longer than the CP's snapshot lease; long-outage test while the lease is 8h); upload path: `test_s3_disrupt_kv_uploads_across_rebalance_start` (KV-node subnets, writes + rebalance inside the outage, `snapshotPendingBytes` must drain), `test_s3_logstore_blocked_kv_uploads_across_rebalance_start` (same, but only the log-store bucket denied via the cluster VPC's S3 Gateway endpoint policy) | ✅ |
| `fusion_s3_upload_resilience_test.py` | `FusionS3ConnectivityResilienceTest` | S3 unavailability, upload + download paths — `test_s3_connectivity_resilience_during_volume_scale` (same FIS action against Couchbase server-node subnets for the whole load, and against accelerator-node subnets during a scale-out; randomized intermittent windows over a long end-to-end soak — complementary to, not a duplicate of, the single-fault chaos test above) | ✅ |
| *(no file yet)* | — | EBS Pause I/O (`aws:ebs:pause-volume-io`) | ⬜ |

---

## §9 CP Resiliency

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_cp_resiliency_test.py` | `FusionCPResiliencyTest` | `test_dp_accelerator_crash_during_download` | ✅ |
| | | `test_kill_cp_job_during_scaling` | ✅ |
| | | `test_restart_kv_node_during_guest_volume_mounting` | ✅ |
| | | `test_terminate_kv_node_during_guest_volume_mounting` | ✅ |
| | | `test_terminate_kv_node_after_guest_volumes_attached` | ✅ |
| | | `test_restart_accelerator_node_mid_download` | ✅ |
| | | `test_delete_s3_log_file_fails_rebalance` | ✅ |
| | | `test_delete_s3_checkpoint_log_fails_rebalance_early` | 🆕 not yet run |
| | | `test_kill_memcached_during_rebalance` (ns_server loses PlanUUID / ErrFusionPlanNotFound) | ✅ |
| | | `test_corrupt_log_files_on_guest_volumes` | ✅ |
| | | `test_delete_log_files_from_guest_volumes_after_attachment` | ✅ |
| | | `test_delete_log_files_from_guest_volumes_during_download` | ✅ |

---

## §10 Crash Recovery — Server

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_accelerator_chaos_test.py` | `FusionAcceleratorChaosTest` | `test_kill_memcached_during_extent_migration` | ✅ |
| | | `test_abort_rebalance_invalidates_manifest` | ✅ |
| `fusion_cp_resiliency_test.py` | `FusionCPResiliencyTest` | `test_crash_memcached_during_s3_upload` | ✅ |

---

## §11 Destroy Cluster

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_cluster_destroy_test.py` | `FusionClusterDestroyTest` | `test_destroy_after_prepare_rebalance` | ✅ |
| | | `test_destroy_during_s3_download` | ✅ |
| | | `test_destroy_during_file_extent_migration` | ✅ |
| | | `test_destroy_in_scale_failed_state` | ✅ |
| | | `test_destroy_during_accelerator_provisioning` | ✅ |
| | | `test_destroy_during_cbs_rebalance` | ✅ |
| | | `test_destroy_with_active_backup` | ✅ |
| | | `test_destroy_rejected_while_restore_source` | ✅ |
| | | `test_destroy_while_turning_off` | ✅ |

---

## §12 Upload / Download / Migration Bandwidth

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| *(no file yet)* | — | Change upload bandwidth via CP internal API | ⬜ |
| *(no file yet)* | — | Change download bandwidth via CP internal API | ⬜ |
| *(no file yet)* | — | Change migration rate during active migration | ⬜ |

---

## §13 Cluster Upgrades

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| *(no file yet)* | — | 8.0 → 8.1 upgrade + enable fusion | ⬜ |
| *(no file yet)* | — | All-nodes-parallel upgrade, <30 min SLA | ⬜ |
| *(no file yet)* | — | 27-node cluster upgrade at scale (10TB+) | ⬜ |

---

## §14 XDCR

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| *(no file yet)* | — | XDCR replication during file extent migration | ⬜ |
| *(no file yet)* | — | XDCR with migration rate = 0 | ⬜ |

---

## §15 Node Health / Auto-Failover

> Two different mechanisms can make a node "unhealthy": classic ns_server auto-failover
> (`autoFailoverSettings`) vs. Capella's own CP-driven node-replacement flow (the AWS-
> instance-level faults already covered under §9/§10). See `fusion_node_health_test.py`'s
> module docstring for the full breakdown and on-prem prior art (`pytests/failover/`,
> `pytests/storage/fusion/fusion_failover_rebalance.py`).

| TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|
| `fusion_node_health_test.py` | `FusionNodeHealthTest` | `test_autofailover_kv_node_during_migration` | ✅ |
| | | `test_pause_memcached_during_migration` (SIGSTOP, not SIGKILL) | ✅ |
| | | `test_disk_failure_autofailover_kv_node_with_guest_volumes` | 🔲 |
| | | `test_graceful_failover_kv_node_with_guest_volumes` | 🔲 |
| | | `test_autofailover_blocked_by_max_count_during_scale_out` | 🔲 |
| | | `test_node_addback_after_autofailover_during_migration` | 🔲 |
| | | `test_repeated_memcached_crash_loop_kv_node_with_guest_volumes` | 🔲 |

---

## Volume / Scale Tests

| Target | TAF File | TAF Class | TAF Method | Status |
|---|---|---|---|---|
| Volume 1 (100TB) | *(no file yet)* | — | Full Volume 1 steps (3→12→27 nodes, backup, on/off) | ⬜ |
| Volume 1 full (30TB/node) | *(no file yet)* | — | Full Volume 1 steps (3→12→27 nodes, backup, on/off) | ⬜ |
| Volume 2 (30×2TB) | *(no file yet)* | — | 30 buckets × 2TB, <30 min SLA | ⬜ |

---

## Capella Feature Integration

Owned by other teams — see their linked plans.

| Feature | Owner | External Plan |
|---|---|---|
| Backup/Restore (AV-96371) | Aman Srivastava | [Fusion Backup/Restore Test Plan](https://docs.google.com/document/d/1u6TVBeznbEHbpEAN9f6KbnR4wu6kgvNzUuvIZBxDd9g) |
| Cluster Clone | Aman Srivastava | TBD |
| Management APIs (AV-94241) | Thuan Nguyen | TBD |
| Fleet Manager (AV-98228) | SRE | TBD |
| Pricing & Billing (AV-94188) | Ankit Pandey | [Fusion Billing Functional Test Plan](https://docs.google.com/document/d/1w83kj9clk-U_dosD9LlHzU__hcTj_eUMM2PTwEd9iWo) |
| UI/UX (AV-94185) | Nimiya Joseph | [Capella UI - Fusion 2 Test Plan](https://docs.google.com/document/d/1qb6fy7N6RcIRqJgCSdF1K0-0FaL-StfZYf_311DUpyQ) |
| Observability/Metrics | Nishant Tripathy | TBD |
| Guardrails (AV-94235) | Nishant Tripathy | TBD |
