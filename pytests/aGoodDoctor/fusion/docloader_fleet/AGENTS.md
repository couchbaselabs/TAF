# docloader_fleet

Load data through an EC2 Auto Scaling Group of Java DocLoader REST servers
instead of the single DocLoader on the TAF host. Product-agnostic: works for
any cluster the instances can reach (Capella, on-prem with public endpoints).
Lives under `fusion/` for now; it has no fusion imports, so it can move.

↑ [agents/fusion.md](../../../../agents/fusion.md)

## Files

| File | Contents |
|---|---|
| `loader.py` | `FleetDataLoader` - test-facing facade: builds a fleet + dispatcher from `loader_fleet_*` params, `start()` (background launch), `load_initial_data(clusters, create_start=0)` (keys `[create_start, create_start + num_items)`), `load_chunks(chunks, clusters)`, `teardown()` (never raises) |
| `fleet.py` | `DocLoaderFleet` - ASG lifecycle (`launch()` -> DocLoader URLs, `teardown()`); `is_loader_online(url, server_name)` |
| `dispatcher.py` | `FleetLoadDispatcher` - chunk queue + per-JVM pull workers; `LoadChunk` (+ `LoadChunk.split`) |
| `bake.sh` | AMI recipe: JDK 17, DocLoader at a pinned commit, `docloader@<port>` systemd units |

## Using it from a test

```python
from aGoodDoctor.fusion.docloader_fleet import FleetDataLoader

# setUp / early setup: boot overlaps with cluster/bucket creation
self.fleet_loader = FleetDataLoader.from_test_input(
    self.input, self.log, region="us-east-1", boto3_session=session).start()
# after buckets/collections exist (bucket.loadDefn set, as hostedOPD does)
self.fleet_loader.load_initial_data(clusters)
# tearDown
self.fleet_loader.teardown()
```

Custom ranges: build a `SiriusCouchbaseLoader` template (bucket, scope,
collection, key/value settings) and run
`fleet_loader.load_chunks(LoadChunk.split(cluster, template, start, end, size), [cluster])`.
`cluster` needs `.master` (`ip`, `memcached_port`, `rest_username`,
`rest_password`) and `.buckets`.

## Parameters (`loader_fleet_*`)

| Param | Default | Meaning |
|---|---|---|
| `size` | caller's `size` (VolumeTest: one per cluster across tenants) | ASG instances |
| `launch_template` | none | Pre-baked template (`taf-docloader-fleet` in the `fusion` account, us-east-1). If a named template is missing (an account cleanup job deleted it on 2026-10-30), the run recreates it from the newest AMI tagged `taf-docloader-fleet=ami` and the default-VPC SG of the same name, using `instance_type`. Without it the checkout's `DocLoader/target` is shipped via S3 and a template + SG are created per run |
| `jvms_per_instance` / `base_port` | 2 / 8080 | JVMs on ports base..base+N-1; heap 75%/N each (2 -> ~23 GB each on c8g.8xlarge; 4 ran out of heap in #1063) |
| `instance_type` | c8g.8xlarge | Ignored with an existing `launch_template` (template's type wins); used when the template is recreated |
| `stack_env` | from the pod URL (`qe-7`) | `stack-env` tag |
| `tags` | | Extra/override tags, `key:value;key:value`. Defaults on every fleet resource: `stack-env`, `stack-service=taf-docloader-fleet`, `couchbase-cloud-function=docloader`, `user-createdby=ritesh.agarwal`, `user-createdat` (qe-7 server-instance format) |
| `subnet_ids` | default subnets offering the type | CSV; put loaders in the cluster's AZ(s) |
| `availability_zones` | all | CSV of AZ names (`us-east-2a`) or IDs (`use2-az1`); limits the default subnets to them, e.g. the cluster's AZ. Ignored with `subnet_ids` |
| `aws_profile`, `region` | caller's session / region | Account the fleet launches in |
| `ingress_cidrs` | TAF host public IP /32 | Who may reach DocLoader (it has no auth) |
| `ami`, `key_name`, `s3_bucket` | | Non-template mode only |
| `chunk_size` | auto | Items per chunk. Auto: equal chunks filling all slots in whole waves, each <= 100M (`auto_chunk_size`) |
| `chunks_per_jvm` | 1 | Concurrent chunks (slots) per JVM |
| `workers_per_jvm` | 40 | DocLoader threads per JVM (like the CLI `-workers 40`) |
| `process_concurrency` | `workers_per_jvm` / `chunks_per_jvm` | DocLoader threads per chunk; overrides the bucket's `pc` |
| `ops_per_chunk` | ops_rate split across concurrent chunks | Per-chunk rate cap |
| `chunk_retries` | 3 | Re-runs per chunk, including re-runs caused by its JVM dying |
| `track_failures` | False | DocLoader `track_failures`. Off: failed keys are not kept in heap, so re-running a partly loaded chunk (DocumentExists on every loaded key) just fills the gaps |
| `max_jvm_failures` | 2 | Consecutive failed chunks after which a JVM that still answers `/check-online` is dropped |
| `stall_timeout` | 600 | Seconds without progress before a chunk is failed |
| `teardown` | True | False keeps the fleet for debugging |

## Behaviour to know

- `load_initial_data` reuses `JavaDocLoaderUtils.generate_docs` + `_loader_dict`, so `val_type`, `doc_size`, `key_*`, `num_items`, `collections`, `ops_rate` mean what they do for the local loader (threads per chunk come from the fleet settings, not `pc`). `ops_rate` stays the bucket's total; it is divided across a collection's concurrently running chunks.
- Completion means every write was acked. On full-eviction (magma) buckets the item count trails acks until the disk queue drains - wait for stats before validating counts.
- The tail: once the queue empties, slots go idle while the last chunks finish. Auto sizing makes the chunk count a whole multiple of the slots so the last wave is full; a fixed `chunk_size` can leave a partial last wave.
- The ASG is only a launcher: AZRebalance, ReplaceUnhealthy, HealthCheck, AlarmNotification and ScheduledActions are suspended right after creation, so AWS never terminates a loader mid-load (#1063 lost one to AZRebalance after a c8g capacity shortage in one AZ). A lost loader is not replaced; its chunks move to the remaining JVMs.
- Creates are `insert`. With `track_failures` off, DocLoader does not report per-key failures, so a chunk's success means the task finished, not that every key was written; validate item counts afterwards.
- Teardown deletes the ASG, the per-run SG ingress rule or SG, the per-run launch template version or template, and the S3 artifact. Leftovers are tagged `taf-docloader-fleet=<run_id>`.
- Aborted runs: `FleetDataLoader.start()` registers `DocLoaderFleet.abort_teardown()` with `HelperLib.register_abort_callback` (`lib/framework_lib/framework.py`); `teardown()` unregisters it. On SIGTERM/SIGINT (a Jenkins abort, which SIGKILLs ~5s later, before `tearDown()` runs) testrunner's handler runs it first: force-delete the ASG (terminates the instances), revoke the ingress rule, delete the run's template version, with 2-3s fail-fast AWS calls and no polling. If the abort lands mid-launch, the launch thread will not create the ASG, or deletes it right after creating it. A per-run SG and the S3 artifact (no-template mode only) are left tagged. Before this, three aborted `fusion_cloud_volume_vibhav` builds left 5 x c8g.8xlarge running in qe-7 for up to 9 days (Nov 2026). A SIGKILL alone (no SIGTERM first) still leaks; find leftovers by the `taf-docloader-fleet` tag.
- With `launch_template`, fleets launched from the same host share one ingress rule on the template's SG (a second fleet gets `InvalidPermission.Duplicate` and adopts the existing rule). Each ASG is tagged `taf-docloader-fleet-ingress=<cidrs>`; teardown revokes the rule only if no other live fleet ASG has the same tag (or has no tag, i.e. older code). If that check fails the rule is left in place. `abort_teardown()` does the same check (with its fail-fast clients) after force-deleting its ASG. fusion_volume_subhra #40 lost its loader when an aborted #38 revoked the rule it shared.

## VolumeTest

`loader_fleet=True` (or any `loader_fleet_size`) uses the fleet for the Step 2 initial load; size defaults to the number of clusters across all tenants. The fleet is torn down as soon as that load finishes (or fails), not at `tearDown()`; `FleetDataLoader.teardown()` is idempotent, so `tearDown()` calling it again is only a safety net (it retries if the early teardown failed, and the abort callback stays registered until a teardown succeeds). Typical: `loader_fleet=True,loader_fleet_launch_template=taf-docloader-fleet,loader_fleet_aws_profile=fusion`.

## Known measurements (fusion account, us-east-1, 10-node 8.5 magma cluster)

- 1 x c8g.8xlarge, 3 JVMs x 4 slots x 10 threads: 1B Hotel docs in 24.7 min (~675K/s), 0 failures. Cluster ~72% CPU, at memory high watermark.
- 1 x c8g.8xlarge, 4 JVMs x 1 slot x 40 threads: same load in 22.9 min (~727K/s); cluster disk queue reached ~37M, i.e. the cluster was the limit.
- c8g.8xlarge is not offered in us-east-1e and may lack capacity in us-east-1f.

## Loading more data into an existing cluster

`VolumeTest.test_fleet_load` only loads: `skip_init=true` (cluster id in the ini), creates keys `[fleet_create_start, fleet_create_start + num_items)` in every bucket's collections through the fleet, then prints stats. Keep `val_type`, `doc_size`, `key_size`, `key_type` and `collections` the same as the original load. Jenkins `fusion_volume`: `test=fleet_load`.
