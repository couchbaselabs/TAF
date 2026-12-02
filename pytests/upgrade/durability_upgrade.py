import random
import threading
import time
import uuid
import zlib
from random import choice
from threading import Thread

from BucketLib.BucketOperations import BucketHelper
from BucketLib.bucket import Bucket
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader
from SystemEventLogLib.SystemEventOperations import SystemEventRestHelper
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.query.query_api import QueryRestAPI
from cb_server_rest_util.index.index_api import IndexRestAPI
from rebalance_utils.rebalance_util import RebalanceUtil
import testconstants
from StatsLib.StatsOperations import StatsHelper
from bucket_collections.collections_base import CollectionBase
from bucket_utils.bucket_ready_functions import CollectionUtils
from cb_constants import DocLoading, CbServer
from table_view import TableView
from cb_tools.cbstats import Cbstats
from constants.sdk_constants.java_client import SDKConstants
from collections_helper.collections_spec_constants import MetaCrudParams, MetaConstants
from couchbase_helper.documentgenerator import doc_generator
from couchbase_helper.durability_helper import DurabilityHelper
from couchbase_utils.backup_utils.backup_utils import \
    CLOUD_PROVIDER_CLASSES, ContinuousBackupUtil
from couchbase_utils.security_utils.credential_store_utils import \
    CredentialStoreUtils
from gsiLib.gsiHelper import GsiHelper
from membase.api.rest_client import RestConnection
from scenario_plugins.ns_server_scenarios import NsServerFeaturePlugins
from sdk_client3 import SDKClient, SDKClientPool
from shell_util.remote_connection import RemoteMachineShellConnection
from upgrade.upgrade_base import UpgradeBase


class UpgradeTests(UpgradeBase):
    def setUp(self):
        super(UpgradeTests, self).setUp()
        self.durability_helper = DurabilityHelper(
            self.log,
            len(self.cluster.nodes_in_cluster))
        self.verification_dict = dict()
        self.verification_dict["ops_create"] = self.num_items
        self.verification_dict["ops_delete"] = 0
        self.cluster_util.update_cluster_nodes_service_list(self.cluster)
        # Initialize PITR timestamp dict for continuous backup tests
        # Structure: {timestamp: {bucket_name: item_count, ...}, ...}
        self.pitr_timestamps = dict()
        # Fail the final doc-count wait once curr_items_tot hasn't moved for
        # this many seconds. 0 disables it (wait the full timeout).
        self.doc_count_stall_timeout = \
            int(self.input.param("doc_count_stall_timeout", 900)) or None
        # Overall limit for the final doc-count wait (it used to be 21600s)
        self.doc_count_timeout = int(self.input.param("doc_count_timeout",
                                                      4800))
        # Drop (and re-create) collections with the sync-write load on each
        # upgrade hop. Off by default on totoro: on 8.5.0-1510 the items of
        # collections dropped in mixed mode stayed in the magma bucket's
        # curr_items / vb_replica_curr_items (+0.3-1%) and a 2h compaction
        # purged almost none of them (297287: 125,851 -> 112,246 over), so
        # the post-upgrade count check failed in ~50 jobs while every live
        # collection's count was right.
        self.drop_collections_in_mixed_mode = self.input.param(
            "drop_collections_in_mixed_mode", False)
        # How long to wait for a bucket flush to finish (vbuckets deleted
        # and recreated, bucket empty) before restoring into it. On
        # 8.5.0-1510 a magma flush of a ~20M doc bucket took ~19 min on one
        # node (297366), while the flush REST call returned in seconds.
        self.flush_completion_timeout = int(self.input.param(
            "flush_completion_timeout", 3600))

    def tearDown(self):
        # First, ahead of the range-scan assert below: a failing assert would
        # skip the rest of tearDown and strand the cloud KMS key. Also has to
        # precede super().tearDown(), which drops the buckets -- ns_server
        # refuses to delete a secret while a bucket still references it.
        self.teardown_backup_encryption()
        if self.range_scan_collections > 0:
            self.range_scan_task.stop_task = True
            self.task_manager.get_task_result(self.range_scan_task)
            result = CollectionUtils.get_range_scan_results(
                self.range_scan_task.fail_map, self.range_scan_task.expect_range_scan_failure, self.log)
            self.assertTrue(result, "unexpected failures in range scans")
        super(UpgradeTests, self).tearDown()

    def __wait_for_persistence_and_validate(self):
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets,
            cbstat_cmd="checkpoint",
            stat_name="persistence:num_items_for_cursor",
            timeout=300)
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets,
            cbstat_cmd="all", stat_name="ep_queue_size",
            timeout=60)
        # stall_timeout fails early when the count stops moving, so a stuck
        # count doesn't burn the whole timeout.
        try:
            self.bucket_util.validate_docs_per_collections_all_buckets(
                self.cluster, timeout=self.doc_count_timeout,
                stall_timeout=self.doc_count_stall_timeout)
        except Exception:
            self._log_missing_keys()
            raise

    def _log_missing_keys(self, max_report=20, batch_size=2000):
        """
        For every collection holding fewer docs than the test expects, read
        its expected keys back and log the ones that are missing, with their
        vBucket. The upgrade loads only create and update docs before the
        final count check, so a collection's keys are the contiguous range
        [0, num_items).

        8.5.0-1510 runs (297287, 297353, 297376, 297410, 297469, 297534)
        ended exactly one doc short in one collection after MAJORITY creates
        during the upgrade; the key tells a lost acknowledged write (MB)
        apart from a bookkeeping error.
        """
        for bucket in self.cluster.buckets:
            try:
                collection_data = self.bucket_util.get_doc_count_per_collection(
                    self.cluster, bucket)
            except Exception as e:
                self.log.warning(f"Missing-key check: could not read "
                                 f"collection counts of {bucket.name}: {e}")
                continue
            for scope in self.bucket_util.get_active_scopes(bucket):
                if scope.name == CbServer.system_scope:
                    continue
                for collection in CollectionUtils.get_active_collections(
                        bucket, scope.name):
                    stored = collection_data.get(scope.name, {}).get(
                        collection.name, {}).get("items")
                    if stored is None or stored >= collection.num_items:
                        continue
                    self._find_missing_keys_in_collection(
                        bucket, scope.name, collection.name,
                        collection.num_items, stored, max_report, batch_size)

    def _find_missing_keys_in_collection(self, bucket, scope_name,
                                         collection_name, expected, stored,
                                         max_report, batch_size):
        label = f"{bucket.name}:{scope_name}:{collection_name}"
        self.log.error(f"Missing-key check: {label} holds {stored} docs, "
                       f"expected {expected}. Reading keys "
                       f"[0, {expected}) back")
        client = self.cluster.sdk_client_pool.get_client_for_bucket(
            bucket, scope_name, collection_name)
        if client is None:
            self.log.warning(f"Missing-key check: no SDK client for {label}")
            return
        # The spec loads' COMMON_DOC_KEY, not self.key ("update_docs")
        key_prefix = self.input.param("spec_doc_key", "test_collections")
        missing = list()
        try:
            for start in range(0, expected, batch_size):
                keys = ["%s-%07d" % (key_prefix, i)
                        for i in range(start, min(start + batch_size,
                                                  expected))]
                _, fail = client.get_multi(keys, timeout=30)
                missing.extend(sorted(fail.keys()))
                if start == 0 and len(fail) == len(keys):
                    self.log.warning(f"Missing-key check: none of the first "
                                     f"{len(keys)} keys of {label} exist "
                                     f"(e.g. {keys[0]}); the key format "
                                     f"guess is wrong, stopping")
                    return
        finally:
            self.cluster.sdk_client_pool.release_client(client)
        vbs = bucket.numVBuckets or 1024
        report =[(key, (zlib.crc32(key.encode()) >> 16 & 0x7fff) % vbs)
                  for key in missing[:max_report]]
        self.log.error(f"Missing-key check: {label} is missing "
                       f"{len(missing)} key(s), (key, vbucket): {report}")

    def __trigger_cbcollect(self, log_path):
        self.log.info("Triggering cb_collect_info")
        rest = ClusterRestAPI(self.cluster.master)
        nodes = self.cluster_util.get_nodes(self.cluster.master)
        status = self.cluster_util.trigger_cb_collect_on_cluster(rest, nodes)

        if status is True:
            self.cluster_util.wait_for_cb_collect_to_complete(self.cluster)
            status = self.cluster_util.copy_cb_collect_logs(
                nodes, self.cluster, log_path)
            if status is False:
                self.log_failure("API copy_cb_collect_logs detected failure")
        else:
            self.log_failure("API perform_cb_collect returned False")
        return status

    def _assert_restore_succeeded(self, output, error, timestamp):
        """CbContBk.restore only logs failures and returns (output, error),
        so unchecked calls let a failed/partial restore surface much later
        as a doc-count mismatch. Fail here with the cbcontbk output instead."""
        error_lines = [line for line in (output or [])
                       if line.strip().lower().startswith("error")]
        if error or not output or error_lines:
            self.log_failure(f"cbcontbk restore to timestamp {timestamp} failed. "
                             f"stdout: {output}, stderr: {error}")
            return False
        return True

    def _bucket_vb_state(self, bucket):
        """Per node {curr_items_tot, vb_active_num, vb_replica_num} of a
        bucket, plus the totals over its KV nodes (None when a node can't
        be read)."""
        state = dict()
        for node in self.cluster_util.get_bucket_kv_nodes(self.cluster,
                                                          bucket):
            cbstats = Cbstats(node)
            try:
                stats = cbstats.all_stats(bucket.name)
                state[node.ip] = {
                    stat: int(stats.get(stat, -1))
                    for stat in ("curr_items_tot", "vb_active_num",
                                 "vb_replica_num")}
            except Exception as e:
                state[node.ip] = f"error: {e}"
            finally:
                cbstats.disconnect()
        readings = [v for v in state.values() if isinstance(v, dict)]
        totals = None
        if readings and len(readings) == len(state):
            totals = {stat: sum(v[stat] for v in readings)
                      for stat in readings[0]}
        return {"nodes": state, "totals": totals}

    def _wait_for_flush_to_complete(self, bucket, before_flush):
        """
        Wait until a flushed bucket is empty and has as many active and
        replica vbuckets as it had before the flush. During the flush the
        nodes delete and recreate every vbucket; writes in between get
        NOT_MY_VBUCKET.
        """
        before = before_flush["totals"]
        if before is None:
            self.fail(f"Could not read the vbucket counts of {bucket.name} "
                      f"before the flush: {before_flush['nodes']}")
        expected_active = before["vb_active_num"]
        expected_replica = before["vb_replica_num"]
        start = time.time()
        end_time = start + self.flush_completion_timeout
        next_log = start
        while True:
            current = self._bucket_vb_state(bucket)
            state, totals = current["nodes"], current["totals"]
            if totals is not None and totals["curr_items_tot"] == 0 \
                    and totals["vb_active_num"] == expected_active \
                    and totals["vb_replica_num"] == expected_replica:
                self.log.info(f"Flush of {bucket.name} complete after "
                              f"{int(time.time() - start)}s: {state}")
                return
            if time.time() > end_time:
                self.fail(f"Flush of {bucket.name} did not complete within "
                          f"{self.flush_completion_timeout}s (expected 0 "
                          f"items, {expected_active} active and "
                          f"{expected_replica} replica vbuckets). Per node: "
                          f"{state}")
            if time.time() >= next_log:
                self.log.info(f"Waiting for the flush of {bucket.name} "
                              f"({int(time.time() - start)}s): {state}")
                next_log = time.time() + 300
            time.sleep(30)

    def _assert_backup_succeeded(self, output, error, operation):
        """CbBackupMgr.create_repo/backup only log failures and return
        (output, error), so unchecked calls let a missing archive or a
        failed initial backup surface much later as a restore that finds
        nothing to restore. Fail here with the cbbackupmgr output instead.

        Safe against a healthy run's output: cbbackupmgr prints its
        per-bucket summary with '| Received | Errored | Skipped |' header
        cells, which start with '|' rather than 'error'. cbbackupmgr config
        reports "Backup repository creation failed: ..." instead, which
        does not start with 'error'."""
        error_lines = [line for line in (output or [])
                       if line.strip().lower().startswith("error")
                       or "creation failed" in line.lower()]
        if error or not output or error_lines:
            self.log_failure(f"cbbackupmgr {operation} failed. "
                             f"stdout: {output}, stderr: {error}")

    def _capture_item_counts_per_collection(self, label):
        """
        Snapshot the item count of every collection of every bucket.

        :returns: {bucket_name: {scope_name: {collection_name: items}}}

        A bucket-level total cannot tell a restore that brought the right
        number of documents back from one that put them in the wrong
        collections, or that lost a collection and made the difference up
        elsewhere. The per-collection breakdown pins both down.

        Counts come from `cbstats collections` summed over the KV nodes by
        get_doc_count_per_collection(), which is the same source the
        framework uses to set collection.num_items, so the numbers are
        directly comparable to the framework's own bookkeeping.

        The _system scope is skipped -- it is server-managed and is not part
        of what continuous backup restores.
        """
        item_counts = dict()
        for bucket in self.cluster.buckets:
            collection_data = self.bucket_util.get_doc_count_per_collection(
                self.cluster, bucket)
            bucket_counts = dict()
            for scope_name, collections in collection_data.items():
                # get_doc_count_per_collection() returns scalar entries
                # ('count', 'manifest_uid') alongside the per-scope dicts
                if not isinstance(collections, dict) \
                        or scope_name == CbServer.system_scope:
                    continue
                bucket_counts[scope_name] = {
                    c_name: c_data["items"]
                    for c_name, c_data in collections.items()}
            item_counts[bucket.name] = bucket_counts

        self._log_item_counts_per_collection(item_counts, label)
        return item_counts

    @staticmethod
    def _bucket_total_from_collections(bucket_counts):
        """Sum of every collection of one bucket in a captured snapshot."""
        return sum(items
                   for collections in bucket_counts.values()
                   for items in collections.values())

    def _cross_check_bucket_total(self, item_counts, b_name, label):
        """
        Compare the bucket total reported by REST against the sum of the
        per-collection counts, and return the REST figure.

        The two come from different places and are worth holding against
        each other: the per-collection numbers are `cbstats collections`
        read live from each KV node, while get_buckets_item_count() reads
        basicStats.itemCount, an ns_server aggregate of sampled per-node
        stats, less the _system scope -- which is also what the capture
        leaves out, so the two are directly comparable.

        A divergence is logged as a warning rather than recorded as a
        failure: the two are sampled at slightly different instants, and
        basicStats.itemCount has been observed drifting on a quiesced
        cluster, so it is a signal about the measurement rather than proof
        that the data is wrong. The per-collection comparison is what
        decides pass or fail.
        """
        collection_total = self._bucket_total_from_collections(
            item_counts[b_name])
        rest_total = self.bucket_util.get_buckets_item_count(
            self.cluster, b_name)
        if rest_total != collection_total:
            self.log.warning(
                "Bucket %s item count %s disagrees between sources: REST "
                "reports %s, sum of collections is %s (difference %s)"
                % (b_name, label, rest_total, collection_total,
                   rest_total - collection_total))
        return rest_total

    def _log_item_counts_per_collection(self, item_counts, label):
        """
        Print a per-collection snapshot: a total per bucket at info level,
        and the full breakdown as a table at debug level (100+ collections
        per bucket is too much for the default log).
        """
        table = TableView(self.log.debug)
        table.set_headers(["Bucket", "Scope", "Collection", "Items"])
        for b_name in sorted(item_counts):
            bucket_total = 0
            for s_name in sorted(item_counts[b_name]):
                for c_name in sorted(item_counts[b_name][s_name]):
                    items = item_counts[b_name][s_name][c_name]
                    bucket_total += items
                    table.add_row([b_name, s_name, c_name, str(items)])
            rest_total = self._cross_check_bucket_total(
                item_counts, b_name, label)
            self.log.info("Item count %s :: bucket %s, %s collection(s), "
                          "total %s items (REST reports %s)"
                          % (label, b_name,
                             sum(len(c) for c in item_counts[b_name].values()),
                             bucket_total, rest_total))
        table.display("Per-collection item count %s" % label)
        self.log.debug("Per-collection item count %s: %s"
                       % (label, item_counts))

    def _verify_item_counts_per_collection(self, expected, actual, timestamp):
        """
        Compare two per-collection snapshots and record every divergence.

        Differences are recorded with log_failure() rather than raised so a
        single bad collection does not hide the state of the rest; the test
        still fails later at validate_test_failure().
        """
        mismatches = 0
        for b_name, exp_scopes in expected.items():
            act_scopes = actual.get(b_name)
            if act_scopes is None:
                mismatches += 1
                self.log_failure("Bucket %s missing after restore to %s"
                                 % (b_name, timestamp))
                continue
            for s_name, exp_collections in exp_scopes.items():
                act_collections = act_scopes.get(s_name)
                if act_collections is None:
                    mismatches += 1
                    self.log_failure("Scope %s.%s missing after restore "
                                     "to %s" % (b_name, s_name, timestamp))
                    continue
                for c_name, exp_items in exp_collections.items():
                    act_items = act_collections.get(c_name)
                    if act_items is None:
                        mismatches += 1
                        self.log_failure(
                            "Collection %s.%s.%s missing after restore to "
                            "%s (expected %s items)"
                            % (b_name, s_name, c_name, timestamp, exp_items))
                    elif act_items != exp_items:
                        mismatches += 1
                        self.log_failure(
                            "Item count mismatch for %s.%s.%s at timestamp "
                            "%s. Expected: %s, Actual: %s"
                            % (b_name, s_name, c_name, timestamp,
                               exp_items, act_items))

        # Anything restored that was never captured is just as wrong as a
        # missing collection, so report it too
        for b_name, act_scopes in actual.items():
            exp_scopes = expected.get(b_name, {})
            for s_name, act_collections in act_scopes.items():
                exp_collections = exp_scopes.get(s_name, {})
                for c_name, act_items in act_collections.items():
                    if c_name not in exp_collections:
                        mismatches += 1
                        self.log_failure(
                            "Unexpected collection %s.%s.%s after restore "
                            "to %s holding %s items"
                            % (b_name, s_name, c_name, timestamp, act_items))

        # Second layer: the bucket total straight from REST, held against
        # the total captured for this timestamp. Independent of the
        # per-collection walk above -- a restore that lands the right grand
        # total in the wrong collections fails the first layer, one that
        # leaves whole collections unaccounted for fails this one.
        for b_name, exp_scopes in expected.items():
            expected_total = self._bucket_total_from_collections(exp_scopes)
            rest_total = self._cross_check_bucket_total(
                actual, b_name, "after restore to %s" % timestamp)
            self.log.info("Bucket %s at timestamp %s: expected %s items, "
                          "REST reports %s"
                          % (b_name, timestamp, expected_total, rest_total))
            if rest_total != expected_total:
                mismatches += 1
                self.log_failure(
                    "Bucket item count mismatch for %s at timestamp %s. "
                    "Expected: %s, Actual (REST): %s"
                    % (b_name, timestamp, expected_total, rest_total))

        if mismatches == 0:
            self.log.info("All collections and bucket totals match the "
                          "counts captured at timestamp %s" % timestamp)
        else:
            self.log.error("%s divergence(s) from the counts captured at "
                           "timestamp %s" % (mismatches, timestamp))
        return mismatches == 0

    def __play_with_collection(self):
        # MB-44092 - Collection load not working with pre-existing connections
        self.cluster.sdk_client_pool = SDKClientPool()
        self.log.info("Creating required SDK clients for client_pool")
        clients_per_bucket = \
            int(self.thread_to_use / len(self.cluster.buckets))
        for bucket in self.cluster.buckets:
            self.cluster.sdk_client_pool.create_clients(
                self.cluster, bucket,
                req_clients=clients_per_bucket,
                compression_settings=self.sdk_compression)

        # Client based scope/collection crud tests
        client = self.cluster.sdk_client_pool.get_client_for_bucket(
            self.bucket)
        scope_name = self.bucket_util.get_random_name(
            max_length=CbServer.max_scope_name_len)
        collection_name = self.bucket_util.get_random_name(
            max_length=CbServer.max_collection_name_len)

        # Create scope using SDK client
        client.create_scope(scope_name)
        # Create collection under default scope and custom scope
        client.create_collection(collection_name, CbServer.default_scope)
        client.create_collection(collection_name, scope_name)
        # Drop created collections
        client.drop_collection(CbServer.default_scope, collection_name)
        client.drop_collection(scope_name, collection_name)
        # Drop created scope using SDK client
        client.drop_scope(scope_name)
        # Release the acquired client
        self.cluster.sdk_client_pool.release_client(client)

        # Create scopes/collections phase
        collection_load_spec = \
            self.bucket_util.get_crud_template_from_package("initial_load")
        collection_load_spec["doc_crud"][
            MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 0
        collection_load_spec["doc_crud"][
            MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] = 5000
        collection_load_spec[
            MetaCrudParams.SCOPES_TO_ADD_PER_BUCKET] = 5
        collection_load_spec[
            MetaCrudParams.COLLECTIONS_TO_ADD_FOR_NEW_SCOPES] = 10
        collection_load_spec[
            MetaCrudParams.COLLECTIONS_TO_ADD_PER_BUCKET] = 50
        CollectionBase.set_retry_exceptions(
            collection_load_spec, self.durability_level)
        collection_task = self.bucket_util.run_scenario_from_spec(
            self.task,
            self.cluster,
            self.cluster.buckets,
            collection_load_spec,
            mutation_num=1,
            batch_size=500,
            load_using=self.load_docs_using)
        if collection_task.result is False:
            self.log_failure("Collection task failed")
            return

        if collection_task.result is True:
            self.log.info("Collection task 1 completed")
            if not self.upgrade_with_data_load \
                    and self.upgrade_type == "offline":
                self.__wait_for_persistence_and_validate()

        # Drop and recreate scope/collections
        collection_load_spec = \
            self.bucket_util.get_crud_template_from_package("initial_load")
        collection_load_spec["doc_crud"][
            MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 0
        collection_load_spec[MetaCrudParams.COLLECTIONS_TO_DROP] = 10
        collection_load_spec[MetaCrudParams.SCOPES_TO_DROP] = 2
        collection_task = self.bucket_util.run_scenario_from_spec(
            self.task,
            self.cluster,
            self.cluster.buckets,
            collection_load_spec,
            mutation_num=1,
            batch_size=500,
            load_using=self.load_docs_using)
        if collection_task.result is False:
            self.log_failure("Drop scope/collection failed")
            return

        if collection_task.result is True:
            self.log.info("Task 2 completed")
            if not self.upgrade_with_data_load \
                    and self.upgrade_type == "offline":
                self.__wait_for_persistence_and_validate()

        self.cluster.sdk_client_pool.shutdown()

    def verify_custom_path_post_upgrade(self):
        rebalance_out_node = None
        for node in self.cluster.servers:
            if node.ip != self.cluster.master.ip:
                rebalance_out_node = node
                break
        rebalanace_out = self.task.rebalance(
            self.cluster_util.get_nodes(self.cluster.master), to_add=[],
            to_remove=[rebalance_out_node])
        self.assertTrue(rebalanace_out, "re-balance out failed")
        new_node_to_add = self.cluster.servers[self.nodes_init]
        self.upgrade_helper.install_version_on_nodes(
            [self.cluster.servers[self.nodes_init]], self.upgrade_version)
        rebalance_in = self.task.rebalance(
            self.cluster_util.get_nodes(self.cluster.master), to_add=[
                rebalance_out_node, new_node_to_add], to_remove=[])
        self.assertTrue(rebalance_in, "rebalance in failed")
        for node in self.cluster.servers:
            shell = RemoteMachineShellConnection(node)
            output = str(
                shell.read_remote_file(testconstants.
                                       COUCHBASE_SINGLE_LOCAL_INI_PATH,
                                       'local.ini'))
            database_dir = ''.join(output.split("database_dir = ")[1].
                                   split("'")[0])
            index_dir = ''.join(output.split("view_index_dir = ")[1].
                                split("'")[0])
            database_dir = database_dir[:-2]
            index_dir = index_dir[:-2]
            self.assertTrue(database_dir == self.disk_location_data)
            self.assertTrue(index_dir == self.disk_location_index)
            shell.restart_couchbase()
            shell.disconnect()
            self.sleep(30, "waiting after cb restart")
        for node in self.cluster.nodes_in_cluster:
            rest = RestConnection(node)
            self.assertTrue(rest.get_data_path() == self.disk_location_data,
                            "custom path not retained")
            self.assertTrue(rest.get_index_path() == self.disk_location_index,
                            "custom path not retained")

    def test_upgrade(self):
        large_docs_start_num = 0
        range_scan_started = False
        range_scan_spare_node = self.spare_node

        # Upsert all docs to increase fragmentation value
        # Compaction operation is called once frag val hits 50%
        if self.magma_upgrade:
            self.PrintStep("Upserting docs to increase fragmentation value")
            self.upsert_docs_to_increase_frag_val()

        if self.include_indexing_query:
            self.create_indexes_pre_upgrade()

        if float(self.initial_version[:3]) < 8.0:
            self.validate_encryption_operations(expected_to_fail=True)

        self.PrintStep("Upgrade begins...")
        for upgrade_version in self.upgrade_chain:
            itr = 0
            self.initial_version = self.upgrade_version
            self.upgrade_version = upgrade_version
            # Fetching the first node to upgrade
            node_to_upgrade = self.fetch_node_to_upgrade()

            # Each node in the cluster is upgraded iteratively
            while node_to_upgrade is not None:
                if float(self.initial_version[:3]) < 8.0:
                    self.validate_encryption_operations(expected_to_fail=True)
                self.assertFalse(self.attempt_10k_collection_creation())
                # Mixed mode: rate limiting must not be usable yet. Short
                # memcached wait -- normally the switch is rejected up front.
                rate_limit_ok, rate_limit_reason = \
                    self.attempt_rate_limiting_enable(memcached_timeout=30)
                self.log.info(f"Rate limiting in mixed mode: "
                              f"{rate_limit_reason}")
                self.assertFalse(rate_limit_ok,
                                 "Rate limiting was fully enabled while the "
                                 "cluster is in mixed mode")
                if self.include_indexing_query:
                    self.indexes = set()
                    sdk_client = SDKClient(
                        self.cluster, None,
                        servers=[self.cluster.index_nodes[0]])
                    query = 'SELECT name FROM system:indexes;'
                    result = sdk_client.cluster.query(query)
                    for idx in result:
                        self.indexes.add(idx.get("name"))
                    sdk_client.close()

                if self.upgrade_with_data_load:
                    # Loading docs with size > 1MB
                    if self.load_large_docs:
                        self.loading_large_documents(large_docs_start_num)

                    # Starting async subsequent data load just before the upgrade starts
                    ''' Skipping this step for online swap because data load for swap rebalance
                        is started after the rebalance function is called '''
                    if self.upgrade_type != "online_swap":
                        sub_load_spec = self.bucket_util.get_crud_template_from_package(self.sub_data_spec)
                        CollectionBase.over_ride_doc_loading_template_params(self, sub_load_spec)
                        CollectionBase.set_retry_exceptions(
                            sub_load_spec, self.durability_level)

                        if self.alternate_load is True:
                            sub_load_spec["doc_crud"][MetaCrudParams.DocCrud.READ_PERCENTAGE_PER_COLLECTION] = 10
                            sub_load_spec["doc_crud"][MetaCrudParams.DocCrud.UPDATE_PERCENTAGE_PER_COLLECTION] = 10

                        update_task = self.bucket_util.run_scenario_from_spec(
                            self.task,
                            self.cluster,
                            self.cluster.buckets,
                            sub_load_spec,
                            mutation_num=0,
                            async_load=True,
                            batch_size=500,
                            process_concurrency=4,
                            load_using=self.load_docs_using,
                            ops_rate=self.ops_rate)

                # The upgrade procedure starts
                self.log.info("Selected node for upgrade: %s" % node_to_upgrade.ip)

                # Based on the type of upgrade, the upgrade function is called
                if self.upgrade_type in ["failover_delta_recovery",
                                         "failover_full_recovery"]:
                    self.upgrade_function[self.upgrade_type](node_to_upgrade)
                elif self.upgrade_type == "full_offline":
                    self.upgrade_function[self.upgrade_type](
                        self.cluster.nodes_in_cluster)
                else:
                    self.upgrade_function[self.upgrade_type](node_to_upgrade)

                # Upgrade of node
                self.cluster_util.print_cluster_stats(self.cluster)

                # Stopping the data load
                if self.upgrade_with_data_load and self.upgrade_type != "online_swap":
                    update_task.stop_indefinite_doc_loading_tasks()
                    self.task_manager.get_task_result(update_task)

                if self.load_large_docs:
                    large_docs_start_num += 1000

                self.sleep(10, "Wait for items to get reflected")

                # Performing sync write while the cluster is in mixed mode
                # Sync write is performed after the upgrade of each node
                sync_load_spec = self.bucket_util.get_crud_template_from_package(
                    self.sync_write_spec)
                CollectionBase.over_ride_doc_loading_template_params(self, sync_load_spec)
                CollectionBase.set_retry_exceptions(sync_load_spec, self.durability_level)

                sync_load_spec[MetaCrudParams.DURABILITY_LEVEL] = SDKConstants.DurabilityLevel.MAJORITY

                # Collections are dropped and re-created while the cluster is mixed mode
                self.log.info("Performing collection ops in mixed mode cluster setting...")
                if self.guardrail_type != "collection_guardrail" \
                        and not self.include_indexing_query \
                        and self.drop_collections_in_mixed_mode:
                    sync_load_spec[MetaCrudParams.COLLECTIONS_TO_DROP] = 2
                    sync_load_spec[MetaCrudParams.COLLECTIONS_TO_RECREATE] = 1
                    sync_load_spec["doc_crud"][
                        MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] = self.items_per_col

                if self.include_indexing_query and itr < self.nodes_init-1:
                    sync_load_spec[MetaCrudParams.SCOPES_TO_ADD_PER_BUCKET] =  1
                    sync_load_spec[MetaCrudParams.COLLECTIONS_TO_ADD_FOR_NEW_SCOPES] = 1
                    sync_load_spec["doc_crud"][
                        MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] = 100000

                # Validate sync_write results after upgrade
                if self.key_size is not None:
                    sync_load_spec["doc_crud"][MetaCrudParams.DocCrud.DOC_KEY_SIZE] = \
                        self.key_size
                self.PrintStep("Sync Write task starting...")
                sync_write_task = self.bucket_util.run_scenario_from_spec(
                    self.task,
                    self.cluster,
                    self.cluster.buckets,
                    sync_load_spec,
                    mutation_num=0,
                    batch_size=self.batch_size,
                    process_concurrency=self.process_concurrency,
                    validate_task=True,
                    load_using=self.load_docs_using,
                    ops_rate=self.ops_rate)

                if sync_write_task.result is False:
                    self.log.error("SyncWrite failed during upgrade")

                self.PrintStep("Upgrade of node {0} done".format(itr+1))

                if self.include_indexing_query:
                    self.log.info("Creating indexes for new collections")
                    bucket = self.cluster.buckets[0]
                    for scope in self.bucket_util.get_active_scopes(bucket):
                        if scope.name in ["_system", "myscope"]:
                            continue
                        for col in self.bucket_util.get_active_collections(bucket, scope.name):
                            index_name = "{0}_{1}_{2}_index".format(bucket.name, scope.name, col.name)
                            if index_name not in self.indexes:
                                self.log.info("Creating secondary index {}".format(index_name))
                                query = 'CREATE INDEX `{0}` ON `{1}`.`{2}`.`{3}`(`{4}` include missing)'.format(
                                            index_name, bucket.name, scope.name, col.name, "name")
                                query += ' WITH { "num_replica":1 };'
                                client_query = QueryRestAPI(self.cluster.query_nodes[0])
                                status, result = client_query.run_query(params={"statement": query})
                                self.log.info(f"Result for creation of index "
                                              f"{index_name}={result['status']}")
                                if result['status'] == 'success':
                                    self.index_count += 1
                                    self.indexes.add(index_name)

                # Starting Range Scans if enabled
                if self.range_scan_collections > 0 and not range_scan_started:
                    self.cluster.master = range_scan_spare_node
                    range_scan_started = True
                    CollectionBase.range_scan_load_setup(self)

                # Halt further upgrade if test has failed during current upgrade
                if self.test_failure is not None:
                    break
                # Fetching the next node to upgrade
                node_to_upgrade = self.fetch_node_to_upgrade()
                itr += 1

            # The break above only leaves this hop's node loop. Carrying on
            # to the next hop upgraded one node per hop and left the rest on
            # the old version, so the run failed much later for an unrelated
            # reason (e.g. "Not supported until cluster is fully 7.9", or a
            # 7.2.9 spare refused by a cluster still holding 7.1.6 nodes).
            # Fail now with the recorded error instead.
            if self.test_failure is not None:
                self.cluster_util.print_cluster_stats(self.cluster)
                self.log.error(f"Stopping the upgrade at {upgrade_version}: "
                               f"{self.test_failure}")
                self.validate_test_failure()

            self.cluster.version = upgrade_version
            self.cluster_features = \
                self.upgrade_helper.get_supported_features(self.cluster.version)

            # Verify and configure FBR when version reaches 8.5+
            upgrade_version_float = float(upgrade_version[:3])
            if upgrade_version_float >= 8.5:
                self.verify_and_configure_fbr()

        # Printing cluster stats after the upgrade of the whole cluster
        self.cluster_util.print_cluster_stats(self.cluster)
        self.PrintStep(f"Upgrade of the whole cluster to "
                       f"{self.upgrade_version} complete")

        self.cluster.nodes_in_cluster = self.cluster_util.get_kv_nodes(self.cluster)
        self.servers = self.cluster_util.get_kv_nodes(self.cluster)
        self.validate_encryption_operations(expected_to_fail=False)
        created = self.attempt_10k_collection_creation()
        if not created and self.cluster_profile == "provisioned":
            # The provisioned profile caps collections per bucket (1024), so
            # 5x1000 is refused even after the upgrade. The per-bucket
            # message only exists on the new version, so it still proves
            # the post-upgrade behaviour.
            response = getattr(self, "last_10k_collection_response", None)
            self.assertIn("for this bucket has been reached", str(response),
                          "Unexpected 10k collection response on a "
                          "provisioned cluster: %s" % response)
        else:
            self.assertTrue(created, "10k collection creation refused after "
                                     "the upgrade: %s" % getattr(
                                         self, "last_10k_collection_response",
                                         None))
        # Recorded now but reported just before validate_test_failure():
        # log_failure() would set test_failure, which skips later steps
        # (e.g. __play_with_collection), so one throttling miss would hide
        # the rest of the post-upgrade coverage.
        rate_limit_ok, rate_limit_reason = self.attempt_rate_limiting_enable()
        rate_limit_failure = None
        if not rate_limit_ok:
            rate_limit_failure = (f"Rate limiting not usable after full "
                                  f"upgrade: {rate_limit_reason}")
            self.log.error(rate_limit_failure)

        if self.test_guardrail_migration or self.test_guardrail_upgrade:
            self.rr_guardrail_limits = {"couchstore": 10, "magma": 1}
            self.bucket_size_guardrail_limits = {"couchstore": 1.6, "magma": 16}
            self.check_and_set_guardrail_limits()

        # Adding _system scope and collections under it to the local bucket object since
        # these are added once the cluster is upgraded to 7.6.
        # Compare against the version the cluster was installed with:
        # initial_version is reset on every hop, so on a chain such as
        # 7.2.3 -> 7.2.9 -> 7.6.12 -> 8.0.1 -> 8.5 it is 8.0.1 here, the
        # scope was never added, and the hierarchy check failed with
        # "Mismatch in scope count in cbstats. Expected: 10, Actual: 11".
        # load_data_from_spec_file removes _system using the same
        # upgrade_chain[0] check.
        if float(self.upgrade_version[:3]) >= 7.6 \
                and float(self.upgrade_chain[0][:3]) < 7.6:
            self.add_system_scope_to_all_buckets()

        # Migration of the storageBackend
        if self.migrate_storage_backend:
            self.PrintStep("Migration of the storageBackend to {0}".format(
                                                    self.preferred_storage_mode))
            if self.preferred_storage_mode == Bucket.StorageBackend.couchstore:
                self.disable_history_on_buckets()
            for bucket in self.cluster.buckets:
                migration_allowed = False
                try:
                    self.bucket_util.update_bucket_property(
                        self.cluster.master, bucket,
                        storageBackend=self.preferred_storage_mode)
                    migration_allowed = True
                except Exception as e:
                    self.log.info("Exception = {}. Updating of storageBackend failed".format(e))
                    err_msg = "Storage mode migration is not allowed"
                    exp = err_msg in str(e)
                    if self.test_guardrail_migration and self.breach_guardrail:
                        self.assertTrue(exp, "Wrong error message")
                    if self.test_guardrail_migration and not self.breach_guardrail:
                        self.fail("Migration was restricted even when it wouldn't breach guardrail limits")

                # Checked outside the try block so this failure is reported
                # as-is, instead of being re-caught by the except above
                # (self.fail() raises AssertionError, which is an Exception).
                if migration_allowed and self.test_guardrail_migration and self.breach_guardrail:
                    self.fail("Migration was allowed even when it would breach guardrail limits")
            self.bucket_util.get_all_buckets(self.cluster)

            if self.test_guardrail_migration and self.breach_guardrail:
                self.log.info("Migration is restricted because of guardrail limits")
            else:
                for bucket in self.cluster.buckets:
                    self.verify_storage_key_for_migration(bucket, self.bucket_storage)

                # Swap Rebalance/Failover recovery of all nodes post upgrade for migration
                if self.migration_procedure == "failover_recovery":
                    self.failover_recovery_all_nodes()
                elif self.migration_procedure == "swap_rebalance_all":
                    self.swap_rebalance_all_nodes()
                elif self.migration_procedure == "swap_rebalance":
                    self.swap_rebalance_all_nodes_iteratively()
                elif self.migration_procedure == "randomize_method":
                    self.log.info(f"Installing the version "
                                  f"{self.upgrade_version} on the spare node")
                    self.upgrade_helper.new_install_version_on_all_nodes(
                        [self.spare_node], self.upgrade_version)
                    # Prepare data directories before initializing node
                    self._prepare_node_paths(self.spare_node)
                    # Initialize paths on the spare node
                    status, content = ClusterRestAPI(self.spare_node).initialize_node(
                        self.spare_node.rest_username,
                        self.spare_node.rest_password,
                        data_path=self.spare_node.data_path,
                        index_path=self.spare_node.index_path,
                        cbas_path=self.spare_node.cbas_path,
                        eventing_path=self.spare_node.eventing_path)
                    self.assertTrue(status, f"Init node failed: {content}")
                    migration_methods = ["swap_rebalance", "failover_recovery"]
                    nodes_to_migrate = self.cluster.nodes_in_cluster
                    random_index = random.randint(0,1)
                    for node in nodes_to_migrate:
                        self.migrate_node_random(node, migration_methods[random_index % 2])
                        random_index += 1
                elif self.migration_procedure == "swap_rebalance_batch":
                    self.log.info(f"Installing the version "
                                  f"{self.upgrade_version} on the spare node")
                    self.upgrade_helper.new_install_version_on_all_nodes(
                        [self.spare_node], self.upgrade_version)
                    # Prepare data directories before initializing node
                    self._prepare_node_paths(self.spare_node)
                    # Initialize paths on the spare node
                    status, content = ClusterRestAPI(self.spare_node).initialize_node(
                        self.spare_node.rest_username,
                        self.spare_node.rest_password,
                        data_path=self.spare_node.data_path,
                        index_path=self.spare_node.index_path,
                        cbas_path=self.spare_node.cbas_path,
                        eventing_path=self.spare_node.eventing_path)
                    self.assertTrue(status, f"Init node failed: {content}")
                    nodes_to_migrate = self.cluster.nodes_in_cluster
                    self.spare_nodes = self.cluster.servers[self.nodes_init+1:]
                    self.spare_nodes.append(self.spare_node)
                    batch_size = 2
                    start_index = 0
                    while start_index < len(nodes_to_migrate):
                        nodes = nodes_to_migrate[start_index:start_index+batch_size]
                        self.swap_rebalance_batch_migrate(nodes)
                        start_index += batch_size
                    self.spare_node = self.spare_nodes[0]

                self.cluster.nodes_in_cluster = self.cluster_util.get_kv_nodes(
                    self.cluster)
                self.servers = self.cluster_util.get_kv_nodes(self.cluster)
                self.bucket_util.get_all_buckets(self.cluster)
                self.bucket_util.print_bucket_stats(self.cluster)

                if self.preferred_storage_mode == Bucket.StorageBackend.magma:
                    self.magma_upgrade = True
                else:
                    self.magma_upgrade = False

        if self.test_guardrail_migration or self.test_guardrail_upgrade:
            self.post_upgrade_migration_guardrail_validation()

        # Enabling CDC
        if self.magma_upgrade:
            self.vb_dict_list1 = {}
            self.enable_cdc_and_get_vb_details()

        if self.load_large_docs and self.upgrade_with_data_load:
            self.sleep(30, "Wait for items to get reflected")
            self.cluster.buckets[0].scopes[CbServer.default_scope].collections[
                CbServer.default_collection].num_items += 1000 * self.nodes_init

        if self.include_indexing_query:
            self.cluster.buckets[0].scopes["myscope"].collections[
                    "mycoll"].num_items += self.items_inserted

        self.log.info("starting doc verification")
        self.__wait_for_persistence_and_validate()
        self.log.info("Final doc count verified")

        # Play with collection if upgrade was successful
        if not self.test_failure and not self.test_guardrail_upgrade and \
            not self.test_guardrail_migration and not self.include_indexing_query \
                and self.perform_collection_ops:
            self.__play_with_collection()

        ### Verifying start sequence numbers ###
        if self.magma_upgrade:
            for bucket in self.cluster.buckets:
                if bucket.storageBackend == Bucket.StorageBackend.magma:
                    self.verify_history_start_sequence_numbers(bucket)

        self.cluster_util.print_cluster_stats(self.cluster)

        ### Editing history for a few collections after enabling CDC ###
        if self.magma_upgrade and self.guardrail_type != "collection_guardrail":
            self.edit_history_for_collections_existing_bucket()

        ### Creation of a new bucket post upgrade ###
        if self.guardrail_type != "bucket_guardrail":
            self.create_new_bucket_post_upgrade_and_load_data()

        if self.include_indexing_query and self.enable_shard_affinity:
            rest = IndexRestAPI(self.cluster.index_nodes[0])
            self.log.info("Enabling file based index rebalance")
            rest.rest.set_gsi_settings(redistributeIndexes='true',
                                       enableShardAffinity='true')
            self.log.info("Building a few more indexes...")
            self.create_secondary_indexes(partitioned=True, replica=False,
                                          index_suffix='new_part_index',
                                          field='mutation_type')
            self.test_index_file_based_rebalance()
            self.validate_index_count_and_status()

        self.sleep(120)
        ### Rebalance/failover tasks after the whole cluster is upgraded ###
        ### Also capture timestamps and item counts if continuous backup is enabled ###
        if self.rebalance_op != "None":
            self.PrintStep("Starting rebalance/failover tasks post upgrade...")
            if self.cont_bkp_test:
                self._enable_continuous_backup_and_capture_initial_state()

            # Run tasks_post_upgrade (will capture timestamps/item counts if
            # continuous backup is enabled)
            self.tasks_post_upgrade()

        ### Continuous backup verification: disable, flush, and restore ###
        if self.cont_bkp_test and len(self.pitr_timestamps) > 0:
            self._verify_continuous_backup_restore()

        if rate_limit_failure:
            self.log_failure(rate_limit_failure)

        # Perform final collection/doc_count validation
        self.validate_test_failure()
        self.PrintStep("Test Complete")

    def test_upgrade_to_morpheus(self):
        """
        This currently includes testing of,
         - Removal of memcached bucket :: CBQE-8271
         - Durability_Impossible fallback :: CBQE-8290
        """
        mc_bucket_params = {"name": "memcached", "bucketType": "memcached",
                            "ramQuota": 100}
        memcached_bucket = Bucket(mc_bucket_params)
        self.cluster.buckets.append(memcached_bucket)
        bucket_rest = BucketRestApi(self.cluster.master)
        status, content = bucket_rest.create_bucket(mc_bucket_params)
        self.assertTrue(status, "Memcached bucket creation failed")
        for upgrade_version in self.upgrade_chain:
            itr = 0
            self.initial_version = self.upgrade_version
            self.upgrade_version = upgrade_version
            # Fetching the first node to upgrade
            node_to_upgrade = self.fetch_node_to_upgrade()

            # Each node in the cluster is upgraded iteratively
            while node_to_upgrade is not None:
                # Validate durabilityImpossibleFallback param
                # does not exist in bucket property (via REST)
                bucket_rest = BucketRestApi(self.cluster.master)
                status, content = bucket_rest.get_bucket_info()
                self.assertTrue(status, "Get Buckets failed")
                for bucket in content:
                    if Bucket.durabilityImpossibleFallback in bucket:
                        self.fail("durabilityImpossibleFallback property "
                                  "present before full upgrade")

                # Try setting durabilityImpossibleFallback param in
                # non-upgraded cluster to validate
                for t_bucket in self.cluster.buckets:
                    if t_bucket.bucketType == "memcached":
                        continue
                    try:
                        self.bucket_util.update_bucket_property(
                            self.cluster.master, t_bucket,
                            durability_impossible_fallback="disabled")
                    except Exception as e:
                        self.log.info(e)
                        if "Failure while setting bucket" not in str(e):
                            raise e

                # The upgrade procedure starts
                self.log.info(f"Node to upgrade: {node_to_upgrade.ip}")

                # Based on the type of upgrade, the upgrade function is called
                try:
                    if self.upgrade_type == "full_offline":
                        self.upgrade_function[self.upgrade_type](
                            self.cluster.nodes_in_cluster)
                    else:
                        self.upgrade_function[self.upgrade_type](node_to_upgrade)
                except Exception as e:
                    # Has to happen only for the 1st node else it is a failure
                    if itr != 0:
                        raise e
                    # Validate rebalance failures reason (Due of mc bucket)
                    last_node = self.cluster_util.get_nodes(
                        self.cluster.master, inactive_added=True,
                        active=False)[0]
                    for server in self.cluster.servers:
                        if server.ip == last_node.ip:
                            last_node = server
                            break
                    last_event = \
                        SystemEventRestHelper(self.cluster.servers).get_events(
                            server=last_node, events_count=1)["events"][-1]
                    self.assertEqual(last_event["description"],
                                     "Rebalance failed",
                                     "Last event is not reb_failure")
                    msg = last_event["extra_attributes"]["completion_message"]
                    self.assertTrue(
                        "error,memcached_buckets_present" in msg,
                        "Mismatch in system_event_log for failed rebalance")
                    # Reset test_failure to make sure we don't fail by mistake
                    self.test_failure = None
                    # Handle the failure for the 1st time having a mc bucket
                    for bucket in self.cluster.buckets:
                        if bucket.bucketType == "memcached":
                            self.bucket_util.delete_bucket(self.cluster,
                                                           bucket)
                    self.sleep(5, "Wait for memcached buckets to get deleted")
                    eject_nodes = None
                    for c_node in self.cluster_util.get_nodes(node_to_upgrade):
                        if c_node.ip == node_to_upgrade.ip:
                            eject_nodes = [c_node.id]
                            break
                    self.assertTrue(self.cluster_util.rebalance(
                        self.cluster, ejected_nodes=eject_nodes),
                        "Rebalance failed after memcached bucket deletion")
                    # Update spare_node to rebalanced-out node
                    self.spare_node = node_to_upgrade

                self.cluster_util.print_cluster_stats(self.cluster)
                # Halt further upgrades if failure is observed
                if self.test_failure is not None:
                    break

                # Fetching the next node to upgrade
                node_to_upgrade = self.fetch_node_to_upgrade()
                itr += 1

            self.cluster.version = upgrade_version
            self.cluster_features = self.upgrade_helper.get_supported_features(
                self.cluster.version)

        otp_node = None
        server_for_rest_conn = self.cluster.master
        node_to_fo = choice(self.cluster.kv_nodes)
        for node in self.cluster_util.get_nodes(self.cluster.master):
            if node.ip == node_to_fo.ip:
                otp_node = node.id
                break
        if node_to_fo == server_for_rest_conn:
            for node in self.cluster.kv_nodes:
                if node.ip != node_to_fo.ip:
                    server_for_rest_conn = node
                    break
        cluster_rest = ClusterRestAPI(self.cluster.master)
        self.log.info(f"Performing graceful failover on '{otp_node}'")
        status, _ = cluster_rest.perform_graceful_failover(otp_node)
        self.assertTrue(status, "Graceful FO trigger failed")
        self.assertTrue(RebalanceUtil(self.cluster).monitor_rebalance(),
                        "Graceful FO rebalance failed")
        NsServerFeaturePlugins.test_durability_impossible_fallback(
            self, server_for_rest_conn)
        # Printing cluster stats after the upgrade of the whole cluster
        self.cluster_util.print_cluster_stats(self.cluster)
        self.PrintStep(f"Upgrade of the whole cluster to "
                       f"{self.upgrade_version} complete")

    def test_upgrade_from_ce_to_ee(self):
        itr = 0
        large_docs_start_num = 0
        self.PrintStep("Upgrade begins...")
        node_to_upgrade = self.fetch_node_to_upgrade()

        while node_to_upgrade is not None:
            self.log.info("Selected node for upgrade: %s" % node_to_upgrade.ip)

            if self.load_large_docs:
                self.buckets_to_load = self.cluster.buckets
                self.loading_large_documents(large_docs_start_num)

            self.upgrade_function[self.upgrade_type](node_to_upgrade)
            itr += 1
            self.PrintStep("Upgrade of node {0} done".format(itr))
            self.cluster_util.print_cluster_stats(self.cluster)

            ### Performing sync write while the cluster is in mixed mode ###
            sync_load_spec = self.bucket_util.get_crud_template_from_package(self.sync_write_spec)
            CollectionBase.over_ride_doc_loading_template_params(self, sync_load_spec)
            CollectionBase.set_retry_exceptions(sync_load_spec, self.durability_level)
            sync_load_spec[MetaCrudParams.DURABILITY_LEVEL] = SDKConstants.DurabilityLevel.MAJORITY

            ### Collections are dropped and re-created while the cluster is mixed mode ###
            if "collections" in self.cluster_features \
                    and self.perform_collection_ops \
                    and self.drop_collections_in_mixed_mode:
                self.log.info("Performing collection ops in mixed mode cluster setting...")
                sync_load_spec[MetaCrudParams.COLLECTIONS_TO_DROP] = 2
                sync_load_spec[MetaCrudParams.COLLECTIONS_TO_RECREATE] = 1
                sync_load_spec["doc_crud"][
                    MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] = self.items_per_col

            # Validate sync_write results after upgrade
            self.PrintStep("Sync Write task starting...")
            sync_write_task = self.bucket_util.run_scenario_from_spec(
                self.task,
                self.cluster,
                self.cluster.buckets,
                sync_load_spec,
                mutation_num=0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                load_using=self.load_docs_using,
                validate_task=True,
                ops_rate=self.ops_rate)

            if sync_write_task.result is True:
                self.log.info("SyncWrite and CollectionOps task succeeded")
            else:
                self.log.error("SyncWrite failed during upgrade")

            ### Fetching the next node to upgrade ###
            node_to_upgrade = self.fetch_node_to_upgrade()
            if self.load_large_docs:
                large_docs_start_num += 1000

            CbServer.enterprise_edition = True
            if itr < self.nodes_init:
                self.PrintStep("Starting the upgrade of the next node")

            # Halt further upgrade if test has failed during current upgrade
            if self.test_failure is not None:
                break

        self.cluster_util.print_cluster_stats(self.cluster)
        self.PrintStep("Upgrade of the whole cluster complete")

        if self.load_large_docs:
            self.update_item_count_after_loading_large_docs()

        self.log.info("starting doc verification")
        self.__wait_for_persistence_and_validate()
        self.log.info("Final doc count verified")

        self.cluster_util.print_cluster_stats(self.cluster)

        self.sleep(120)
        ### Rebalance/failover tasks after the whole cluster is upgraded ###
        if self.rebalance_op != "None":
            self.PrintStep("Starting rebalance/failover tasks post upgrade...")
            self.tasks_post_upgrade(data_load=True)

        self.validate_test_failure()

    def test_downgrade(self):
        upgraded_nodes = []
        count = 0
        self.upgrade_version = self.upgrade_chain[-1]

        ### Sync write collection spec ###
        sync_load_spec = self.bucket_util.get_crud_template_from_package(self.sync_write_spec)
        CollectionBase.over_ride_doc_loading_template_params(self, sync_load_spec)
        CollectionBase.set_retry_exceptions(sync_load_spec, self.durability_level)
        sync_load_spec[MetaCrudParams.DURABILITY_LEVEL] = SDKConstants.DurabilityLevel.MAJORITY
        if "collections" in self.cluster_features \
                and self.perform_collection_ops \
                and self.drop_collections_in_mixed_mode:
            sync_load_spec[MetaCrudParams.COLLECTIONS_TO_DROP] = 2
            sync_load_spec[MetaCrudParams.COLLECTIONS_TO_RECREATE] = 1
            sync_load_spec["doc_crud"][
                MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] = self.items_per_col

        self.PrintStep("Starting the upgrade of nodes to {0}".format(self.upgrade_version))

        while count < self.nodes_init-1:
            node_to_upgrade = self.fetch_node_to_upgrade()
            self.log.info("Selected node for upgrade : {0}".format(node_to_upgrade.ip))
            upgraded_nodes.append(self.spare_node)

            self.upgrade_function[self.upgrade_type](node_to_upgrade)
            self.cluster_util.print_cluster_stats(self.cluster)
            self.bucket_util.print_bucket_stats(self.cluster)

            # Validate sync_write results after upgrade of each node
            self.PrintStep("Sync Write task starting...")
            sync_write_task = self.bucket_util.run_scenario_from_spec(
                self.task,
                self.cluster,
                self.cluster.buckets,
                sync_load_spec,
                mutation_num=0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                validate_task=True,
                load_using=self.load_docs_using,
                ops_rate=self.ops_rate)

            if sync_write_task.result is True:
                self.log.info("SyncWrite task succeeded")
                self.bucket_util.print_bucket_stats(self.cluster)
            else:
                self.log.error("SyncWrite failed in mixed mode cluster state")

            count += 1

        self.upgrade_version = self.upgrade_chain[0]

        self.PrintStep("Starting the downgrade of nodes to {0}"
                       .format(self.upgrade_version))

        self.log.info("Nodes in {0} : {1}".format(self.upgrade_version,
                                                  upgraded_nodes))
        for node_to_downgrade in upgraded_nodes:
            self.log.info(f"Selected node for downgrade : {node_to_downgrade}")

            self.upgrade_function[self.upgrade_type](node_to_downgrade)

            self.cluster_util.print_cluster_stats(self.cluster)
            self.bucket_util.print_bucket_stats(self.cluster)

            # Validate sync_write results after upgrade of each node
            self.PrintStep("Sync Write task starting...")
            sync_write_task = self.bucket_util.run_scenario_from_spec(
                self.task,
                self.cluster,
                self.cluster.buckets,
                sync_load_spec,
                mutation_num=0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                validate_task=True,
                load_using=self.load_docs_using,
                ops_rate=self.ops_rate)

            if sync_write_task.result is True:
                self.log.info("SyncWrite task succeeded")
                self.bucket_util.print_bucket_stats(self.cluster)
            else:
                self.log.error("SyncWrite failed in mixed mode cluster state")

        self.PrintStep("Downgrade of the cluster complete")

        self.log.info("starting doc verification")
        self.__wait_for_persistence_and_validate()
        self.log.info("Final doc count verified")

        self.upgrade_version = self.upgrade_chain[0]
        self.PrintStep("Starting rebalance/failover tasks post downgrade")
        self.tasks_post_upgrade()

    def test_upgrade_with_large_docs(self):
        # Number of docs of different sizes
        num_2mb_docs = self.input.param("num_2mb_docs", 1000)
        num_4mb_docs = self.input.param("num_4mb_docs", 1000)
        num_8mb_docs = self.input.param("num_8mb_docs", 1000)
        num_16mb_docs = self.input.param("num_16mb_docs", 500)
        num_20mb_docs = self.input.param("num_20mb_docs", 500)
        upgrade_data_load = self.input.param("upgrade_data_load", False)

        bucket = self.cluster.buckets[0]

        # Initial data load
        self.load_data_cbc_pillowfight(self.cluster.master, bucket,
                                       num_2mb_docs, 2548000, "2mbbig_docs")
        self.load_data_cbc_pillowfight(self.cluster.master, bucket,
                                       num_4mb_docs, 4548000, "4mbbig_docs")
        self.load_data_cbc_pillowfight(self.cluster.master, bucket,
                                       num_8mb_docs, 8548000, "8mbbig_docs")
        self.load_data_cbc_pillowfight(self.cluster.master, bucket,
                                       num_16mb_docs, 16548000, "16mbbig_docs")
        self.load_data_cbc_pillowfight(self.cluster.master, bucket,
                                       num_20mb_docs, 20548000, "20mbbig_docs")

        self.sleep(20, "Wait for num_items to get reflected")
        self.bucket_util.print_bucket_stats(self.cluster)

        self.upgrade_version = self.upgrade_chain[-1]
        self.PrintStep(f"Upgrading of nodes to {self.upgrade_version}")

        node_to_upgrade = self.fetch_node_to_upgrade()
        itr = 0
        pillowfight_thread = None

        while node_to_upgrade is not None:
            self.log.info(f"Selected node for upgrade: {node_to_upgrade.ip}")
            if upgrade_data_load:
                self.log.info("Starting data load during rebalance")
                pillowfight_thread = threading.Thread(
                    target=self.load_data_cbc_pillowfight,
                    args=[self.cluster.master, bucket, 5000, 1548000,
                          "1mbbig_docs", 1, 10])
                pillowfight_thread.start()

            if self.upgrade_type in ["failover_delta_recovery",
                                     "failover_full_recovery"]:
                self.upgrade_function[self.upgrade_type](node_to_upgrade)
            else:
                self.upgrade_function[self.upgrade_type](node_to_upgrade)
            if upgrade_data_load:
                pillowfight_thread.join()

            itr += 1
            self.PrintStep("Upgrade of node {0} done".format(itr))
            self.cluster_util.print_cluster_stats(self.cluster)
            node_to_upgrade = self.fetch_node_to_upgrade()

        self.PrintStep("Upgrade of the whole cluster complete")

    def test_upgrade_magma_default(self):
        self.PrintStep("Upgrade begins...")
        for upgrade_version in self.upgrade_chain:
            itr = 0
            self.initial_version = self.upgrade_version
            self.upgrade_version = upgrade_version
            ### Fetching the first node to upgrade ###
            node_to_upgrade = self.fetch_node_to_upgrade()

            while node_to_upgrade is not None:
                self.log.info("Selected node for upgrade: %s" % node_to_upgrade.ip)

                self.upgrade_function[self.upgrade_type](node_to_upgrade)
                itr += 1
                self.PrintStep("Upgrade of node {0} done".format(itr))
                self.cluster_util.print_cluster_stats(self.cluster)

                ### Validating mixed mode ###
                self.log.info("Validating magma bucket creation in mixed mode")
                self.validate_magma_bucket_create_in_mixed_mode()

                ### Fetching the next node to upgrade ###
                node_to_upgrade = self.fetch_node_to_upgrade()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.PrintStep("Upgrade of the whole cluster complete")

        self.post_upgrade_validation()


    def test_bucket_durability_upgrade(self):
        self.key = self.input.param("key", "test_collections")
        update_task = None
        self.sdk_timeout = 60
        create_batch_size = 10000
        if self.atomicity:
            create_batch_size = 10

        # To make sure sync_write can we supported by initial cluster version
        sync_write_support = True
        if float(self.cluster.version[0:3]) < 6.5:
            sync_write_support = False

        if sync_write_support:
            self.verification_dict["rollback_item_count"] = 0
            self.verification_dict["sync_write_aborted_count"] = 0

        self.gen_load = doc_generator(self.key, 0, self.num_items,
                                      randomize_doc_size=True,
                                      randomize_value=True,
                                      randomize=True)

        if self.upgrade_with_data_load:
            self.log.info("Starting async doc updates")
            update_task = self.task.async_continuous_doc_ops(
                self.cluster, self.bucket, self.gen_load,
                op_type=DocLoading.Bucket.DocOps.UPDATE,
                process_concurrency=1,
                persist_to=1, replicate_to=1,
                timeout_secs=30)

        self.log.info("Upgrading cluster nodes to target version")
        node_to_upgrade = self.fetch_node_to_upgrade()
        while node_to_upgrade is not None:
            self.log.info("Selected node for upgrade: %s"
                          % node_to_upgrade.ip)
            self.upgrade_function[self.upgrade_type](node_to_upgrade)
            self.cluster.update_master_using_diag_eval(
                self.cluster.nodes_in_cluster[0])

            create_gen = doc_generator(self.key, self.num_items,
                                       self.num_items+create_batch_size)
            # Validate sync_write results after upgrade
            if self.atomicity:
                sync_write_task = self.task.async_load_gen_docs_atomicity(
                    self.cluster, self.cluster.buckets,
                    create_gen, DocLoading.Bucket.DocOps.CREATE,
                    process_concurrency=1,
                    transaction_timeout=self.transaction_timeout,
                    record_fail=True)
            else:
                sync_write_task = self.task.async_load_gen_docs(
                    self.cluster, self.bucket, create_gen,
                    DocLoading.Bucket.DocOps.CREATE,
                    timeout_secs=self.sdk_timeout,
                    process_concurrency=4,
                    skip_read_on_error=True,
                    suppress_error_table=True,
                    load_using=self.load_docs_using)
            self.task_manager.get_task_result(sync_write_task)
            self.num_items += create_batch_size

            retry_index = 0
            while retry_index < 5:
                self.sleep(3, "Wait for num_items to match")
                current_items = self.bucket_util.get_buckets_item_count(
                    self.cluster, self.bucket.name)
                if current_items == self.num_items:
                    break
                self.log.debug("Num_items mismatch. Expected: %s, Actual: %s"
                               % (self.num_items, current_items))
            # Doc count validation
            self.cluster_util.print_cluster_stats(self.cluster)

            self.verification_dict["ops_create"] += create_batch_size
            self.summary.add_step("Upgrade %s" % node_to_upgrade.ip)

            # Halt further upgrade if test has failed during current upgrade
            if self.test_failure:
                break

            node_to_upgrade = self.fetch_node_to_upgrade()

        if self.upgrade_with_data_load:
            # Wait for update_task to complete
            update_task.end_task()
            self.task_manager.get_task_result(update_task)
        else:
            self.verification_dict["ops_update"] = 0

        # Cb_stats vb-details validation
        failed = self.durability_helper.verify_vbucket_details_stats(
            self.cluster.buckets[0],
            self.cluster_util.get_kv_nodes(self.cluster),
            expected_val=self.verification_dict)
        if failed:
            self.log_failure("Cbstat vbucket-details validation failed")
        self.summary.add_step("Cbstats vb-details verification")

        self.validate_test_failure()

        possible_d_levels = dict()
        possible_d_levels[Bucket.Type.MEMBASE] = [
            Bucket.DurabilityMinLevel.NONE,
            Bucket.DurabilityMinLevel.MAJORITY,
            Bucket.DurabilityMinLevel.MAJORITY_AND_PERSIST_ACTIVE,
            Bucket.DurabilityMinLevel.PERSIST_TO_MAJORITY]
        possible_d_levels[Bucket.Type.EPHEMERAL] = [
            Bucket.DurabilityMinLevel.NONE,
            Bucket.DurabilityMinLevel.MAJORITY]
        len_possible_d_levels = len(possible_d_levels[self.bucket_type]) - 1

        if not sync_write_support:
            self.verification_dict["rollback_item_count"] = 0
            self.verification_dict["sync_write_aborted_count"] = 0

        # Perform bucket_durability update
        key, value = doc_generator("b_durability_doc", 0, 1).next()
        client = SDKClient(self.cluster, self.cluster.buckets[0])
        for index, b_level in enumerate(possible_d_levels[self.bucket_type]):
            self.log.info("Updating bucket_durability=%s" % b_level)
            self.bucket_util.update_bucket_property(
                self.cluster.master,
                self.cluster.buckets[0],
                bucket_durability=b_level)
            self.bucket_util.print_bucket_stats(self.cluster)

            buckets = self.bucket_util.get_all_buckets(self.cluster)
            if buckets[0].durabilityMinLevel != b_level:
                self.log_failure("New bucket_durability not taken")

            self.summary.add_step("Update bucket_durability=%s" % b_level)
            self.sleep(10, "MB-39678: Bucket_d_level change to take effect")

            if index == 0:
                op_type = DocLoading.Bucket.DocOps.CREATE
                self.verification_dict["ops_create"] += 1
            elif index == len_possible_d_levels:
                op_type = DocLoading.Bucket.DocOps.DELETE
                self.verification_dict["ops_delete"] += 1
            else:
                op_type = DocLoading.Bucket.DocOps.UPDATE
                if "ops_update" in self.verification_dict:
                    self.verification_dict["ops_update"] += 1

            result = client.crud(op_type, key, value,
                                 timeout=self.sdk_timeout)
            if result["status"] is False:
                self.log_failure("Doc_op %s failed on key %s: %s"
                                 % (op_type, key, result["error"]))
            self.summary.add_step("Doc_op %s" % op_type)
        client.close()

        # Cb_stats vb-details validation
        failed = self.durability_helper.verify_vbucket_details_stats(
            self.cluster.buckets[0],
            self.cluster_util.get_kv_nodes(self.cluster),
            expected_val=self.verification_dict)
        if failed:
            self.log_failure("Cbstat vbucket-details validation failed")
        self.summary.add_step("Cbstats vb-details verification")
        self.validate_test_failure()

    def test_transaction_doc_isolation(self):
        def run_transaction_updates():
            self.log.info("Starting transaction updates in parallel")
            while not stop_thread:
                commit_trans = choice([True, False])
                trans_update_task = self.task.async_load_gen_docs_atomicity(
                    self.cluster, self.cluster.buckets, self.gen_load,
                    DocLoading.Bucket.DocOps.UPDATE,
                    exp=self.maxttl,
                    batch_size=50,
                    process_concurrency=3,
                    timeout_secs=self.sdk_timeout,
                    update_count=self.update_count,
                    transaction_timeout=self.transaction_timeout,
                    commit=commit_trans,
                    durability=self.durability_level,
                    sync=self.sync,
                    retries=0)
                self.task_manager.get_task_result(trans_update_task)

        stop_thread = False
        update_task = None
        self.sdk_timeout = 60

        self.log.info("Upgrading cluster nodes to target version")
        node_to_upgrade = self.fetch_node_to_upgrade()
        while node_to_upgrade is not None:
            self.log.info("Selected node for upgrade: %s"
                          % node_to_upgrade.ip)
            if self.upgrade_with_data_load:
                update_task = Thread(target=run_transaction_updates)
                update_task.start()

            self.upgrade_function[self.upgrade_type](node_to_upgrade)
            self.cluster.update_master_using_diag_eval(
                self.cluster.nodes_in_cluster[0])

            if self.upgrade_with_data_load:
                stop_thread = True
                update_task.join()

            self.cluster_util.print_cluster_stats(self.cluster)
            self.bucket_util.print_bucket_stats(self.cluster)

            self.summary.add_step("Upgrade %s" % node_to_upgrade.ip)

            # Halt further upgrade if test has failed during current upgrade
            if self.test_failure:
                break

            node_to_upgrade = self.fetch_node_to_upgrade()
            for bucket in self.bucket_util.get_all_buckets(self.cluster):
                tombstone_doc_supported = \
                    "tombstonedUserXAttrs" in bucket.bucketCapabilities
                # This check is req. since the min. initial version is 6.6.X
                if not tombstone_doc_supported:
                    self.log_failure("Tombstone doc support missing for %s"
                                     % bucket.name)

        self.validate_test_failure()

        create_gen = doc_generator(self.key, self.num_items,
                                   self.num_items*2)
        # Start transaction load after node upgrade
        trans_task = self.task.async_load_gen_docs_atomicity(
            self.cluster, self.cluster.buckets,
            create_gen, DocLoading.Bucket.DocOps.CREATE, exp=self.maxttl,
            batch_size=50,
            process_concurrency=8,
            timeout_secs=self.sdk_timeout,
            update_count=self.update_count,
            transaction_timeout=self.transaction_timeout,
            commit=True,
            durability=self.durability_level,
            sync=self.sync,
            retries=0)
        self.task_manager.get_task_result(trans_task)

    def get_low_cardinality_metrics(self, parse):
        content = None
        for server in self.cluster_util.get_kv_nodes(self.cluster):
            content = StatsHelper(server).get_prometheus_metrics(parse=parse)
            if not parse:
                StatsHelper(server)._validate_metrics(content)
        for line in content:
            self.log.info(line.strip("\n"))

    def get_high_cardinality_metrics(self,parse):
        content = None
        try:
            for server in self.cluster_util.get_kv_nodes(self.cluster):
                content = StatsHelper(server).get_prometheus_metrics_high(
                    parse=parse)
                if not parse:
                    StatsHelper(server)._validate_metrics(content)
            for line in content:
                self.log.info(line.strip("\n"))
        except:
            pass

    def get_range_api_metrics(self, metric_name):
        label_values = {"bucket": self.cluster.buckets[0].name,
                        "nodes": self.cluster.master.ip}
        content = StatsHelper(self.cluster.master).get_range_api_metrics(
            metric_name, label_values=label_values)
        self.log.info(content)

    def get_instant_api(self, metric_name):
        pass

    def get_all_metrics(self, parse, metrics):
        self.get_low_cardinality_metrics(parse)
        self.get_high_cardinality_metrics(parse)
        self.get_range_api_metrics(metrics)
        self.get_instant_api(metrics)

    def upsert_docs_to_increase_frag_val(self):
        ### Fetching fragmentation value after initial load ###
        frag_dict = dict()
        server_frag = dict()
        field_to_grep = "rw_0:magma"

        for server in self.cluster.kv_nodes:
            cb_obj = Cbstats(server)
            frag_res = cb_obj.magma_stats(self.cluster.buckets[0].name, field_to_grep,
                                            "kvstore")
            frag_dict[server.ip] = frag_res
            cb_obj.disconnect()
            #server_frag[server.ip] = float(frag_dict[server.ip][field_to_grep]["Fragmentation"])

        self.log.info(
            "Fragmentation after initial load {0}".format(server_frag))

        ### Upserting all data to increase fragmentation value ###
        upsert_spec = self.bucket_util.get_crud_template_from_package(
            self.upsert_data_spec)
        CollectionBase.over_ride_doc_loading_template_params(self, upsert_spec)
        CollectionBase.set_retry_exceptions(upsert_spec, self.durability_level)

        if self.alternate_load is True:
            upsert_spec["doc_crud"][
                MetaCrudParams.DocCrud.UPDATE_PERCENTAGE_PER_COLLECTION] = 20

        upsert_task = self.bucket_util.run_scenario_from_spec(
            self.task,
            self.cluster,
            self.cluster.buckets,
            upsert_spec,
            mutation_num=0,
            batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            load_using=self.load_docs_using,
            ops_rate=self.ops_rate)

        ### Fetching fragmentation value after upserting data ###
        if upsert_task.result is True:
            self.log.info("Upsert task finished.")

            frag_dict = dict()
            server_frag = dict()

            for server in self.cluster.kv_nodes:
                cb_obj = Cbstats(server)
                frag_res = cb_obj.magma_stats(self.cluster.buckets[0].name,
                                              field_to_grep, "kvstore")
                frag_dict[server.ip] = frag_res
                cb_obj.disconnect()

            self.log.info("Fragmentation after upsert {0}".format(server_frag))

            if int(self.cluster.version[0]) >= 7:
                self.__wait_for_persistence_and_validate()
        else:
            self.log_failure("Upsert task failed.")

    def loading_large_documents(self, large_docs_start_num):
        self.log.info("Loading large docs...")
        gen_create = doc_generator("large_docs", large_docs_start_num,
                                   large_docs_start_num + 1000,
                                   doc_size=1024000,
                                   randomize_value=True)

        task = self.task.async_load_gen_docs(
            self.cluster, self.cluster.buckets[0],
            gen_create, DocLoading.Bucket.DocOps.CREATE, exp=0,
            durability=self.durability_level,
            timeout_secs=self.sdk_timeout,
            process_concurrency=4,
            skip_read_on_error=True,
            suppress_error_table=True,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(task)

    def update_item_count_after_loading_large_docs(self):
        self.sleep(30, "Wait for items to get reflected")
        prev_count = \
        self.cluster.buckets[0].scopes[CbServer.default_scope].collections[
            CbServer.default_collection].num_items
        total_count = 0
        for server in self.cluster.nodes_in_cluster:
            cbstat_obj = Cbstats(server)
            default_count_dict = cbstat_obj.magma_stats(self.cluster.buckets[0].name,
                                                        field_to_grep="items",
                                                        stat_name="collections _default._default")
            cbstat_obj.disconnect()
            for key in default_count_dict:
                total_count += default_count_dict[key]
        large_doc_count = total_count - prev_count
        self.log.info("Large doc count = {0}".format(large_doc_count))
        self.cluster.buckets[0].scopes[CbServer.default_scope].collections[
            CbServer.default_collection].num_items += large_doc_count

    def enable_cdc_and_get_vb_details(self):
        for bucket in self.cluster.buckets:
            if bucket.storageBackend == Bucket.StorageBackend.magma:
                self.PrintStep("Enabling CDC")
                self.bucket_util.update_bucket_property(self.cluster.master,
                                                        bucket,
                                                        history_retention_seconds=86400,
                                                        history_retention_bytes=96000000000)
                self.log.info("CDC Enabled for bucket: {}".format(bucket.name))
        self.sleep(60, "Wait for History params to get reflected")

        for bucket in self.cluster.buckets:
            if bucket.storageBackend == Bucket.StorageBackend.magma:
                self.vb_dict = self.bucket_util.get_vb_details_for_bucket(bucket,
                                                            self.cluster.nodes_in_cluster)
                self.vb_dict_list1[bucket.name] = self.vb_dict

    def verify_history_start_sequence_numbers(self, bucket):
        self.log.info("Verifying history start sequence numbers")
        vb_dict1 = self.bucket_util.get_vb_details_for_bucket(bucket,
                                                            self.cluster.nodes_in_cluster)
        vb_dict = self.vb_dict_list1[bucket.name]

        mismatch_count = 0
        for vb_no in range(bucket.numVBuckets):
            mismatch = 0
            # Verifying active vbuckets
            vb_active_seq = vb_dict[vb_no]['active']['high_seqno']
            vb_active_hist = vb_dict1[vb_no]['active'][
                'history_start_seqno']
            if vb_active_hist < vb_active_seq:
                mismatch = 1

            # Verifying replica vbuckets
            replica_list1 = vb_dict[vb_no]['replica']
            replica_list2 = vb_dict1[vb_no]['replica']
            for j in range(len(replica_list1)):
                vb_replica_seq = replica_list1[j]['high_seqno']
                vb_replica_hist = replica_list2[j]['history_start_seqno']
                if vb_replica_hist < vb_replica_seq:
                    mismatch = 1

            if mismatch == 1:
                mismatch_count += 1

        if mismatch_count != 0:
            self.log.info("Start sequence mismatch in {0} vbuckets".format(
                mismatch_count))
        else:
            self.log.info(
                "History start sequence numbers verified for all {0} vbuckets".format(
                    bucket.numVBuckets))

    def setup_backup_encryption(self):
        """
        Opt in to encryption-at-rest for the backup tools, per `ear_contbk`
        (cbcontbk) and `ear_bk` (cbbackupmgr archive).

        Three steps, in order:
          1. Provision an external KMS key.
          2. Upload its credentials to the Credential Store and grant the
             backup service the role to read them, so the service can reach
             the key.
          3. Attach the KMS provider to whichever CLI wrapper asked for it.

        Runs after setup_backup_locations() -- which owns the CLI wrappers and
        the continuous-backup credential granted alongside the KMS one -- and
        before continuous backup is switched on, since the bucket-level
        continuousBackupKm* settings reference the key created here. Unlike
        the volume tests, `ear_contbk` is mandatory rather than opt-in: this
        path exists only to exercise encrypted continuous backup.
        """
        self.ear_bk = self.input.param("ear_bk", False)
        self.ear_contbk = self.input.param("ear_contbk", False)
        self.kms_provider = None
        self.km_cred_store_id = None

        if not self.ear_contbk:
            self.fail("Continuous backup encryption at rest requires "
                      "ear_contbk=True; got ear_contbk=%s" % self.ear_contbk)

        km_provider_name = self.input.param("km_provider", "AWS")
        if km_provider_name not in CLOUD_PROVIDER_CLASSES:
            self.fail(f"Invalid km_provider {km_provider_name!r}. Expected "
                      f"one of {list(CLOUD_PROVIDER_CLASSES)}.")
        self.kms_provider = CLOUD_PROVIDER_CLASSES[km_provider_name](
            log=self.log)
        self.kms_provider.create_kms_key(
            alias=self.input.param("km_key_alias", None))
        self.log.info(f"KMS key provisioned for EaR: "
                      f"{self.kms_provider.km_key_url}")

        rest = RestConnection(self.cluster.master)
        self.km_cred_store_id = f"km_cred_{uuid.uuid4()}"
        status, content = self.kms_provider.create_kms_credential_store(
            rest, cred_id=self.km_cred_store_id,
            description="KMS credential for cbcontbk EaR upgrade tests")
        # Fail here: otherwise a missing credential only shows up at the
        # bucket update as "insufficient permissions to retrieve credential"
        if not CredentialStoreUtils._is_success_status(status):
            self.fail(f"Failed to create credential store entry "
                      f"{self.km_cred_store_id} for KMS: status={status}, "
                      f"response={content}")
        self.log.info(f"Created credential store for KMS with ID: "
                      f"{self.km_cred_store_id}")

        # Grant the object-store credential alongside the KMS one when the
        # continuous backup location is on a cloud provider; a local/NFS
        # location has no credential to grant, so the id stays None.
        roles = [f"credential_consumer[{self.km_cred_store_id}]"]
        if self.cont_bkp_credential_store_id:
            roles.append(
                f"credential_consumer[{self.cont_bkp_credential_store_id}]")
        status, content = CredentialStoreUtils().put_service_roles(
            rest, service_name="backup", roles=roles)
        if not CredentialStoreUtils._is_success_status(status):
            self.fail(f"Failed to grant {roles} to the backup service: "
                      f"status={status}, response={content}")
        self.log.info(f"Granted {roles} to the backup service")

        # Attach the provider only to the required CLI wrapper
        if self.ear_bk:
            self.backup_mgr.kms_provider = self.kms_provider
        if self.ear_contbk:
            self.cont_bk_mgr.kms_provider = self.kms_provider

    def teardown_backup_encryption(self):
        """
        Reverse setup_backup_encryption(): drop the KMS key, its Credential
        Store entry, and the bucket-encryption secret.

        Runs on both the success and failure paths — cloud KMS keys carry
        ongoing cost and must never be left orphaned. On failure everything a
        human needs to find the key in the provider's console is logged first:
        the scheduled-delete window (AWS: 7 days pending; Azure: 90-day soft
        delete; GCP: destroys versions only) gives investigators time to
        cancel deletion if the key is still needed for post-mortem.

        Every step swallows its own exceptions so one failure cannot strand
        the resources after it.

        Read through getattr because setup_backup_encryption() only runs on
        the continuous-backup path, and tearDown() runs even when setUp died
        before it (or never reached it at all).
        """
        if not (getattr(self, "ear_bk", False)
                or getattr(self, "ear_contbk", False)):
            return

        if self.is_test_failed() and self.kms_provider is not None:
            key_details = {
                "provider": type(self.kms_provider).__name__,
                "km_key_url": self.kms_provider.km_key_url,
                # AWS uses (_km_key_id, _km_alias_name); GCP/Azure use
                # _km_key_name. Read via getattr so the log line is
                # provider-agnostic.
                "km_key_id": getattr(self.kms_provider, "_km_key_id", None),
                "km_alias_name": getattr(
                    self.kms_provider, "_km_alias_name", None),
                "km_key_name": getattr(
                    self.kms_provider, "_km_key_name", None),
                "km_created_by_this_run": getattr(
                    self.kms_provider, "_km_created_by_us", None),
                "km_cred_store_id": self.km_cred_store_id,
            }
            self.log.warning(f"EaR test failed. Leaving the KMS keys in the same state"
                             " — Details for post-mortem "
                             f"lookup: {key_details}")

        if self.is_test_failed():
            return

        if self.kms_provider is not None:
            try:
                self.kms_provider.delete_kms_key()
            except Exception as e:
                self.log.warning(
                    f"Failed to delete KMS key during teardown: {e}")

        if self.km_cred_store_id is not None:
            try:
                CredentialStoreUtils().delete_credential(
                    RestConnection(self.cluster.master),
                    self.km_cred_store_id)
            except Exception as e:
                self.log.error(f"Exception while deleting KMS credential "
                               f"store entry: {e}")

        self._delete_bucket_encryption_secret()

    def _delete_bucket_encryption_secret(self):
        """
        Delete the server-managed ns_server secret behind bucket-level EaR.

        ns_server rejects delete_secret while any bucket still references the
        secret via encryptionAtRestKeyId, and super().tearDown() -- which
        drops the buckets -- runs after this. So unbind every bucket first by
        setting encryptionAtRestKeyId=-1.
        """
        if not getattr(self, "encryption_at_rest_id", None):
            return

        bucket_helper = BucketHelper(self.cluster.master)
        for bucket in self.cluster.buckets:
            try:
                bucket_helper.change_bucket_props(
                    bucket, encryptionAtRestKeyId=-1)
            except Exception as e:
                self.log.warning(
                    f"Failed to unbind bucket '{bucket.name}' from EaR "
                    f"secret id={self.encryption_at_rest_id} before "
                    f"delete: {e}")

        try:
            status, response = RestConnection(
                self.cluster.master).delete_secret(self.encryption_at_rest_id)
            if not status:
                self.log.warning(f"Failed to delete EaR bucket secret "
                                 f"id={self.encryption_at_rest_id}: "
                                 f"{response}")
        except Exception as e:
            self.log.warning(f"Exception deleting EaR bucket secret "
                             f"id={self.encryption_at_rest_id}: {e}")

    def _enable_continuous_backup_and_capture_initial_state(self):
        """
        Enable continuous backup on all Magma buckets, create backup repository,
        perform initial backup, and capture initial timestamp/item counts.

        Provisions the archive/continuous-backup destinations first, so the
        buckets stream into a location that already exists and whose
        object-store credentials the cluster already knows. Everything
        provisioned here is undone by teardown_backup_locations().
        """
        # Resolve and provision cbbackup_test/cont_bkp_test (None/NFS/AWS/
        # Azure/GCP/localstack) and build the CLI wrappers.
        self.setup_backup_locations()
        # The buckets reference the KMS key below, so it has to exist first.
        self.setup_backup_encryption()

        self.PrintStep("Enabling continuous backup on all buckets post upgrade")
        ContinuousBackupUtil.enable_continuous_backup(
            self.bucket_util, self.cluster, self.cluster.buckets,
            continuous_backup_location=self.continuous_backup_location,
            continuous_backup_interval=self.continuous_backup_interval,
            continuous_backup_cloud_storage_cred_id=self.cont_bkp_credential_store_id,
            continuous_backup_retention_period=self.continuous_backup_retention_period,
            continuous_backup_km_key_url=(
                self.kms_provider.km_key_url if self.ear_contbk else None),
            continuous_backup_km_cred_id=(
                self.km_cred_store_id if self.ear_contbk else None),
            default_history_retention_seconds=self.input.param(
                "history_retention_seconds", 86400),
            default_history_retention_bytes=self.input.param(
                "history_retention_bytes", 0),
            log=self.log)

        self.sleep(self.continuous_backup_interval * 60 * 2,
                   f"Waiting for {self.continuous_backup_interval * 2} minutes after enabling continuous backup")

        # Create backup repository and perform initial backup. The staging dir
        # is what makes these work against an object-store archive; it is None
        # for a local/NFS archive, where the flag is simply not appended.
        obj_staging_dir = self.backup_location.obj_staging_dir
        self.log.info("Creating backup repository in %s" % self.backup_archive_dir)
        # With ear_bk the KMS flags are appended to the config command, and
        # cbbackupmgr rejects them unless the repo is created --encrypted
        # ("cannot provide km-key-url without --encrypted"), leaving no
        # archive for the backup or the PITR restore.
        output, error = self.backup_mgr.create_repo(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=obj_staging_dir,
            encrypted=self.backup_mgr.kms_provider is not None)
        self._assert_backup_succeeded(output, error, "config (create_repo)")

        self.log.info("Performing initial backup using CbBackupMgr")
        output, error = self.backup_mgr.backup(
            self.backup_archive_dir, self.backup_repo_name,
            obj_staging_dir=obj_staging_dir)
        self._assert_backup_succeeded(output, error, "backup")

        self.sleep(self.continuous_backup_interval * 60 * 2,
                   f"Waiting for {self.continuous_backup_interval * 2} minutes after initial backup")

        self.load_during_rebalance(self.sub_data_spec)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

        self.sleep(self.continuous_backup_interval * 60 * 2,
                   f"Waiting for {self.continuous_backup_interval * 2} minutes after initial backup")

        # Capture initial timestamp and item count
        item_counts = self._capture_item_counts_per_collection(
            "at initial capture")
        timestamp = self.cont_bk_mgr.get_cluster_timestamp()
        self.pitr_timestamps[timestamp] = item_counts
        self.log.info("Initial timestamp captured: %s" % timestamp)

    def _verify_continuous_backup_restore(self):
        """
        Wait until every captured timestamp is restorable, disable continuous
        backup, then restore each timestamp in turn and verify the item
        counts recorded alongside it.

        Every restore starts from empty buckets. Restoring on top of the
        previous restore leaves a bucket holding the union of both points,
        so the resulting count cannot be attributed to a single timestamp --
        the buckets are flushed again ahead of each restore instead.
        """
        self.PrintStep("Continuous backup verification: disable, flush, and restore")

        # Disabling cuts off data no closed activity interval holds yet
        # (8.5.0-1525+), so first wait until the newest restore point is
        # restorable. "end" sorts after every ISO timestamp and means
        # everything written so far.
        ContinuousBackupUtil.wait_for_activity_end(
            self.cont_bk_mgr, self.continuous_backup_location,
            [bucket.name for bucket in self.cluster.buckets
             if ContinuousBackupUtil.supports_continuous_backup(bucket)],
            self.continuous_backup_interval, since=max(self.pitr_timestamps),
            log=self.log)

        # Disable continuous backup on all buckets
        self.log.info("Disabling continuous backup on all buckets")
        for bucket in self.cluster.buckets:
            if bucket.storageBackend == Bucket.StorageBackend.magma:
                self.bucket_util.update_bucket_property(
                    self.cluster.master, bucket,
                    continuous_backup_enabled="false")
                self.log.info("Continuous backup disabled for bucket: %s" % bucket.name)

        # Restore from all timestamps in sequential fashion and verify item counts
        self.log.info("Restoring from %d timestamps sequentially" % len(self.pitr_timestamps))
        for i, (timestamp, expected_item_counts) in enumerate(
                sorted(self.pitr_timestamps.items())):
            # The expected counts themselves are too large to log inline now
            # that they are per collection -- they were dumped when captured
            self.log.info("Restoring from timestamp %d/%d: %s"
                          % (i + 1, len(self.pitr_timestamps), timestamp))

            # Flush all buckets
            self.log.info("Flushing all buckets before restore verification")
            # The vbucket counts the flushed buckets must come back to
            vbs_before_flush = {bucket.name: self._bucket_vb_state(bucket)
                                for bucket in self.cluster.buckets}
            for bucket in self.cluster.buckets:
                # A flush right after a heavy restore can be refused while
                # the bucket is still busy, so retry before failing.
                flush_status = False
                for attempt in range(1, 4):
                    flush_status = self.bucket_util.flush_bucket(
                        self.cluster, bucket)
                    if flush_status:
                        break
                    self.log.warning(f"Flush of {bucket.name} failed "
                                     f"(attempt {attempt}/3)")
                    self.sleep(30, "Wait before retrying bucket flush")
                self.assertTrue(flush_status, f"Failed to flush bucket {bucket.name}")
            # The flush REST call returns long before the flush is done: on
            # 297366 one node was still deleting vbuckets 19 min later, the
            # restore started 30s after the call and every write got
            # NOT_MY_VBUCKET until cbcontbk timed out. Wait for the flush.
            for bucket in self.cluster.buckets:
                self._wait_for_flush_to_complete(
                    bucket, vbs_before_flush[bucket.name])

            # One cbcontbk call restores every bucket held in the backup:
            # with no --map-data each is restored under its own name, so
            # there is nothing to map per bucket. cbcontbk reads both the
            # continuous backup location and the traditional archive, so an
            # object-store backing of either needs the staging dir here.
            # With a cloud archive and a local/NFS continuous backup
            # location (e.g. cbbackup_test=Azure, cont_bkp_test=NFS) the
            # continuous backup location has no staging dir, so fall back
            # to the archive's; without it cbcontbk rejects the restore.
            output, error = self.cont_bk_mgr.restore(
                self.backup_archive_dir, self.backup_repo_name,
                location=self.continuous_backup_location,
                temp_dir="/data/tmp",
                timestamp=timestamp,
                obj_staging_dir=self.cont_bkp_location.obj_staging_dir
                or self.backup_location.obj_staging_dir)

            if not self._assert_restore_succeeded(output, error, timestamp):
                # Later timestamps would only add flush/count noise on top
                # of the failure already recorded
                self.log.error("Restore to %s failed, skipping the remaining "
                               "%d timestamp(s)"
                               % (timestamp, len(self.pitr_timestamps) - i - 1))
                break

            # Wait for stats and verify the item count of every collection
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
            actual_item_counts = self._capture_item_counts_per_collection(
                "after restore to %s" % timestamp)
            self._verify_item_counts_per_collection(
                expected_item_counts, actual_item_counts, timestamp)

        self.log.info("Continuous backup restore verification completed")

    def tasks_post_upgrade(self, data_load=True):
        rebalance_tasks = []

        if(self.rebalance_op == "all"):
            rebalance_tasks = ["rebalance_in", "rebalance_out", "swap_rebalance",
                               "failover_delta", "failover_full", "replica_update"]
        else:
            rebalance_tasks = self.rebalance_op.split(":")

        for i, reb_task in enumerate(rebalance_tasks):
            self.sleep(120, "Sleeping before starting the next rebalance task")
            rebalance_data_load = None
            if data_load:
                rebalance_data_load = self.load_during_rebalance(self.sub_data_spec,
                                                                 async_load=True)

            if reb_task == "rebalance_in":
                self.upgrade_helper.new_install_version_on_all_nodes(
                    [self.spare_node], self.upgrade_version)
                # Prepare data directories before initializing node
                self._prepare_node_paths(self.spare_node)
                # Initialize paths on the spare node
                status, content = ClusterRestAPI(self.spare_node).initialize_node(
                    self.spare_node.rest_username,
                    self.spare_node.rest_password,
                    data_path=self.spare_node.data_path,
                    index_path=self.spare_node.index_path,
                    cbas_path=self.spare_node.cbas_path,
                    eventing_path=self.spare_node.eventing_path)
                self.assertTrue(status, f"Init node failed: {content}")

                rest = ClusterRestAPI(self.cluster.master)
                services = self.cluster_util.get_nodes_services(self.cluster.master)
                self.log.info("Services on orchestrator node : {}".format(services))
                services_on_master = services[(self.cluster.master.ip + ":"
                                               + str(self.cluster.master.port))]

                status, content = rest.add_node(self.spare_node.ip,
                                                self.cluster.master.rest_username,
                                                self.cluster.master.rest_password,
                                                services=services_on_master)
                self.log.info(f"Status: {status}, Content: {content}")
                otp_nodes = [node.id for node in \
                             self.cluster_util.get_nodes(self.cluster.master,
                                                         inactive_added=True)]

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

                self.log.info("Rebalance starting...")
                self.log.info("Rebalancing-in the node {0}".format(self.spare_node.ip))
                rest.rebalance(known_nodes=otp_nodes, eject_nodes=[])
                self.sleep(10, "Wait before fetching rebalance stats")
                rebalance_result = RebalanceUtil(self.cluster).monitor_rebalance()

                if(rebalance_result):
                    self.log.info("Rebalance-in passed successfully")

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

                self.cluster_util.print_cluster_stats(self.cluster)

            elif(reb_task == "rebalance_out"):

                rest = ClusterRestAPI(self.cluster.master)

                nodes = self.cluster_util.get_nodes(self.cluster.master)
                for node in nodes:
                    if node.ip == self.spare_node.ip:
                        eject_node = node
                        break
                otp_nodes = [node.id for node in \
                             self.cluster_util.get_nodes(self.cluster.master)]
                self.log.info("Rebalance-out starting...")
                self.log.info("Rebalancing out the node {0}".format(eject_node.ip))
                rest.rebalance(known_nodes=otp_nodes, eject_nodes=[eject_node.id])
                self.sleep(10, "Wait before fetching rebalance stats")
                rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()

                if rebalance_passed:
                    self.log.info("Rebalance-out of the node successful")
                    self.cluster_util.print_cluster_stats(self.cluster)

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

            elif reb_task == "swap_rebalance":

                rest = ClusterRestAPI(self.cluster.master)
                cluster_nodes = self.cluster_util.get_nodes(self.cluster.master)
                services = self.cluster_util.get_nodes_services(self.cluster.master)
                services_on_target_node = services[
                    (self.cluster.master.ip + ":"
                     + str(self.cluster.master.port))]

                self.node_to_remove = self.cluster.master

                rebalance_passed = self.task.rebalance(
                        self.cluster,
                        to_add=[self.spare_node],
                        to_remove=[self.cluster.master],
                        check_vbucket_shuffling=False,
                        services=[",".join(services_on_target_node)])

                if(rebalance_passed):
                    self.log.info("Swap Rebalance successful")
                    # self.cluster.master = self.spare_node
                    self.spare_node = self.node_to_remove
                    self.cluster_util.print_cluster_stats(self.cluster)
                else:
                    self.log.info("Swap Rebalance failed")

            elif(reb_task == "failover_delta"):
                rest = ClusterRestAPI(self.cluster.master)
                nodes = self.cluster_util.get_nodes(self.cluster.master)
                for node in nodes:
                    if node.ip != self.cluster.master.ip:
                        otp_node = node
                        break

                self.log.info("Failing over the node {0}".format(otp_node.ip))
                failover_task, _ = rest.perform_graceful_failover(otp_node.id)

                if(failover_task):
                    self.log.info("Graceful Failover of the node successful")
                else:
                    self.log.info("Failover failed")

                self.sleep(10, "Wait before fetching rebalance stats")
                rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()

                if(rebalance_passed):
                    self.log.info("Failover rebalance passed")
                    self.cluster_util.print_cluster_stats(self.cluster)

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

                rest.set_failover_recovery_type(otp_node.id, "delta")

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

                delta_recovery_buckets = [bucket.name for bucket in self.cluster.buckets]
                self.log.info("Rebalance starting...")
                rest.rebalance(known_nodes=[node.id for node in \
                                    self.cluster_util.get_nodes(self.cluster.master,
                                                                inactive_added=True)],
                               delta_recovery_buckets=delta_recovery_buckets)
                self.sleep(10, "Wait before fetching rebalance stats")
                rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()

                if(rebalance_passed):
                    self.log.info("Rebalance after recovery completed")
                    self.cluster_util.print_cluster_stats(self.cluster)

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

            elif(reb_task == "failover_full"):
                rest = ClusterRestAPI(self.cluster.master)
                nodes = self.cluster_util.get_nodes(self.cluster.master)
                for node in nodes:
                    if node.ip != self.cluster.master.ip:
                        otp_node = node
                        break

                self.log.info("Failing over the node {0}".format(otp_node.ip))
                failover_task, _ = rest.perform_hard_failover(otp_node.id)

                if(failover_task):
                    self.log.info("Hard Failover of the node successful")
                else:
                    self.log.info("Failover failed")

                self.sleep(10, "Wait before fetching rebalance stats")
                rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()

                if(rebalance_passed):
                    self.log.info("Failover rebalance passed")
                    self.cluster_util.print_cluster_stats(self.cluster)

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

                rest.set_failover_recovery_type(otp_node.id, "full")

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

                self.log.info("Rebalance starting...")
                rest.rebalance(known_nodes=[node.id for node in \
                                self.cluster_util.get_nodes(self.cluster.master,
                                                            inactive_added=True)])
                self.sleep(10, "Wait before fetching rebalance stats")
                rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()

                if(rebalance_passed):
                    self.log.info("Rebalance after recovery completed")
                    self.cluster_util.print_cluster_stats(self.cluster)

                # Validate orchestrator selection
                self.cluster_util.validate_orchestrator_selection(self.cluster)

            elif(reb_task == "replica_update"):
                self.log.info("Rebalancing-in the node {0}".format(self.spare_node.ip))
                rebalance_task = self.task.async_rebalance(self.cluster, to_add=[self.spare_node],
                                            to_remove=[], services=[CbServer.Services.KV])
                self.task_manager.get_task_result(rebalance_task)
                self.assertTrue(rebalance_task.result, "Rebalance-in failed")
                self.cluster_util.print_cluster_stats(self.cluster)

                for bucket in self.cluster.buckets:
                    if(bucket.name == "bucket-0"):
                        bucket_update = bucket
                        curr_replicas = bucket_update.replicaNumber
                        self.log.info("Updating replica count to {0} for {1}".format(curr_replicas + 1,
                                                                                     bucket_update.name))
                        self.bucket_util.update_bucket_property(self.cluster.master,
                                                                bucket_update,
                                                                replica_number=curr_replicas+1)
                self.bucket_util.print_bucket_stats(self.cluster)

                reb_task = self.task.async_rebalance(self.cluster, [], [])
                self.task_manager.get_task_result(reb_task)
                self.assertTrue(reb_task.result, "Rebalance after replica update failed")

            if rebalance_data_load is not None:
                self.task_manager.get_task_result(rebalance_data_load)

            # Capture timestamp and item count after each rebalance task if
            # continuous backup enabled. cont_bk_mgr is None unless
            # _enable_continuous_backup_and_capture_initial_state() ran, and
            # other tests reach tasks_post_upgrade() without it -- a timestamp
            # is meaningless when nothing is being backed up.
            if self.cont_bkp_test and self.cont_bk_mgr is not None:
                self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
                self.sleep(self.continuous_backup_interval * 2 * 60,
                           f"Waiting for {self.continuous_backup_interval * 2} minutes for continuous backup")

                item_counts = self._capture_item_counts_per_collection(
                    "after rebalance task")

                timestamp = self.cont_bk_mgr.get_cluster_timestamp()
                if i == len(rebalance_tasks) -1 :
                    timestamp = "end"
                self.pitr_timestamps[timestamp] = item_counts
                self.log.info("Timestamp captured after rebalance: %s"
                              % timestamp)

    def create_new_bucket_post_upgrade_and_load_data(self):

        self.PrintStep("Creating new bucket post upgrade")
        new_bucket_spec = self.bucket_util.get_bucket_template_from_package(self.spec_name)
        new_bucket_spec["buckets"] = {}

        new_bucket_spec[MetaConstants.USE_SIMPLE_NAMES] = True
        new_bucket_spec[MetaConstants.NUM_BUCKETS] = 1
        new_bucket_spec["buckets"]["new-bucket"] = {
            MetaConstants.NUM_SCOPES_PER_BUCKET: 2,
            MetaConstants.NUM_COLLECTIONS_PER_SCOPE: 5,
            MetaConstants.NUM_ITEMS_PER_COLLECTION: 1000,
            Bucket.ramQuotaMB: 512,
            Bucket.storageBackend: Bucket.StorageBackend.magma,
            Bucket.evictionPolicy: self.spec_bucket[Bucket.evictionPolicy]
        }

        CollectionBase.over_ride_bucket_template_params(self, self.bucket_storage,
                                                        new_bucket_spec)
        buckets_created = self.bucket_util.create_buckets_using_json_data(
            self.cluster, new_bucket_spec)
        if buckets_created is False:
            self.fail("Bucket creation from spec failed")
        self.bucket_util.wait_for_collection_creation_to_complete(self.cluster)

        self.bucket_util.print_bucket_stats(self.cluster)

        new_bucket = self.cluster.buckets[0]
        for bucket in self.cluster.buckets:
            if bucket.name == "new-bucket":
                new_bucket = bucket

        self.log.info("Creating required SDK clients for the new bucket")
        clients_per_bucket = int(self.thread_to_use / len(self.cluster.buckets))
        if self.load_docs_using == "default_loader":
            self.cluster.sdk_client_pool.shutdown()
            self.cluster.sdk_client_pool = SDKClientPool()
            for bucket in self.cluster.buckets:
                self.cluster.sdk_client_pool.create_clients(
                    self.cluster, bucket,
                    req_clients=clients_per_bucket,
                    compression_settings=self.sdk_compression)
        elif self.load_docs_using == "sirius_java_sdk":
            for bucket in self.cluster.buckets:
                SiriusCouchbaseLoader.create_clients_in_pool(
                        self.cluster.master, self.cluster.master.rest_username,
                        self.cluster.master.rest_password,
                        bucket.name, req_clients=clients_per_bucket)

        self.log.info("Loading data into the new bucket...")
        new_bucket_load = self.bucket_util.get_crud_template_from_package(
            self.initial_data_spec)
        CollectionBase.over_ride_doc_loading_template_params(self, new_bucket_load)
        CollectionBase.set_retry_exceptions(new_bucket_load, self.durability_level)

        data_load_task = self.bucket_util.run_scenario_from_spec(
                                self.task,
                                self.cluster,
                                [new_bucket],
                                new_bucket_load,
                                mutation_num=0,
                                async_load=False,
                                batch_size=self.batch_size,
                                process_concurrency=self.process_concurrency,
                                load_using=self.load_docs_using,
                                ops_rate=self.ops_rate)

        if data_load_task.result is True:
            self.log.info("Data load for the new bucket complete")
            time.sleep(10)
            self.bucket_util.print_bucket_stats(self.cluster)

        ### Creating a few collections with history = false in the new bucket ###
        if self.magma_upgrade:
            self.log.info("Creating a few collections in the new bucket with history = false")
            for i in range(5):
                coll_obj = {"name":"new_col", "history":"false"}
                coll_obj["name"] += str(i)
                self.bucket_util.create_collection(self.cluster.master,
                                                    new_bucket,
                                                    scope_name=CbServer.default_scope,
                                                    collection_spec=coll_obj)

    def edit_history_for_collections_existing_bucket(self):

        ### Setting history = true for 50% of the collections ###
        self.PrintStep("Updating history value to true for 50 percent of the collections")
        scope_count = 0
        for scope in self.cluster.buckets[0].scopes:
            scope_name = scope
            for col in self.cluster.buckets[0].scopes[scope].collections:
                coll_name = col
                self.bucket_util.set_history_retention_for_collection(self.cluster.master,
                                                                    self.cluster.buckets[0],
                                                                    scope_name,
                                                                    coll_name,
                                                                    history="true")
            scope_count += 1
            if scope_count == 5:
                break

        ### Creating new collections in the existing bucket ###
        self.PrintStep("Creating a few collections in the existing bucket")
        for i in range(10):
            coll_obj = {"name":"new_col", "history":"true"}
            coll_obj["name"] += str(i)
            if i >= 5:
                coll_obj["history"] = "false"
            self.bucket_util.create_collection(self.cluster.master,
                                            self.cluster.buckets[0],
                                            scope_name=CbServer.default_scope,
                                            collection_spec=coll_obj)

    def swap_rebalance_all_nodes(self, data_load=True):
        self.PrintStep("Starting Swap Rebalance of all nodes post upgrade")
        self.spare_nodes = [server for server in self.cluster.servers
                           if server not in self.cluster.nodes_in_cluster]

        self.log.info("Installing the version {0} on the spare nodes".format(
                                                        self.upgrade_version))
        self.upgrade_helper.new_install_version_on_all_nodes(
            self.spare_nodes, self.upgrade_version)
        for spare_node in self.spare_nodes:
            # Prepare data directories before initializing node
            self._prepare_node_paths(spare_node)
            # Initialize paths on the spare node
            status, content = ClusterRestAPI(spare_node).initialize_node(
                spare_node.rest_username,
                spare_node.rest_password,
                data_path=spare_node.data_path,
                index_path=spare_node.index_path,
                cbas_path=spare_node.cbas_path,
                eventing_path=spare_node.eventing_path)
            self.assertTrue(status, f"Init node failed: {content}")

        nodes_to_replace = self.cluster.nodes_in_cluster

        services = self.cluster_util.get_nodes_services(self.cluster.master)
        services_on_target_node = services[
                (self.cluster.master.ip + ":" + str(self.cluster.master.port))]
        # RebalanceTask reads services[i] for the i-th node in to_add, so
        # there must be one entry per spare node, not one for all of them.
        services_to_add = \
            [",".join(services_on_target_node)] * len(self.spare_nodes)
        self.log.info(f"Swap rebalance all nodes: in={[n.ip for n in self.spare_nodes]}, "
                      f"out={[n.ip for n in self.cluster.nodes_in_cluster]}, "
                      f"services={services_to_add}")

        rebalance_passed = self.task.async_rebalance(
                    self.cluster,
                    to_add=self.spare_nodes,
                    to_remove=self.cluster.nodes_in_cluster,
                    check_vbucket_shuffling=False,
                    services=services_to_add)

        if data_load:
            self.log.info("Starting data load during rebalance...")
            self.load_during_rebalance(self.sub_data_spec)

        self.perform_collection_ops_load(self.collection_spec)
        self.task_manager.get_task_result(rebalance_passed)
        self.assertTrue(rebalance_passed.result, "Swap Rebalance failed")
        self.log.info("Swap Rebalance successful")

        self.cluster.nodes_in_cluster = self.spare_nodes
        self.cluster.master = self.cluster.nodes_in_cluster[0]
        self.spare_nodes = nodes_to_replace
        self.spare_node = self.spare_nodes[0]

    def swap_rebalance_all_nodes_iteratively(self):
        self.PrintStep("Swap rebalance of all nodes iteratively")
        self.log.info("Installing the version {0} on the spare node".format(
                                                    self.upgrade_version))
        self.upgrade_helper.new_install_version_on_all_nodes(
            [self.spare_node], self.upgrade_version)
        # Prepare data directories before initializing node
        self._prepare_node_paths(self.spare_node)
        # Initialize paths on the spare node
        status, content = ClusterRestAPI(self.spare_node).initialize_node(
            self.spare_node.rest_username,
            self.spare_node.rest_password,
            data_path=self.spare_node.data_path,
            index_path=self.spare_node.index_path,
            cbas_path=self.spare_node.cbas_path,
            eventing_path=self.spare_node.eventing_path)
        self.assertTrue(status, f"Init node failed: {content}")

        cluster_nodes = self.cluster.nodes_in_cluster

        for node in cluster_nodes:
            services = self.cluster_util.get_nodes_services(self.cluster.master)
            services_on_node = services[(node.ip + ":" + str(node.port))]

            self.log.info("Swap rebalance starting...")
            swap_reb_task = self.task.async_rebalance(
                self.cluster,
                to_add=[self.spare_node],
                to_remove=[node],
                check_vbucket_shuffling=False,
                services=[",".join(services_on_node)])

            self.log.info("Starting data load during rebalance...")
            self.load_during_rebalance(self.sub_data_spec)

            self.task_manager.get_task_result(swap_reb_task)
            self.assertTrue(swap_reb_task.result,
                            "Swap rebalance of node {0} failed".format(node.ip))

            self.log.info("Swap rebalance of node {0} passed".format(node.ip))
            migrated_node_in = self.spare_node
            self.spare_node = node
            self.validate_mixed_storage_during_migration(migrated_node_in)

        self.log.info("Iterative swap rebalance of all nodes done.")

    def failover_recovery_all_nodes(self):
        self.PrintStep("Starting Failover/Recovery of all nodes post upgrade")
        rest = ClusterRestAPI(self.cluster.master)
        nodes = self.cluster_util.get_nodes(self.cluster.master)

        for otp_node in nodes:

            self.log.info("Failing over the node {0}".format(otp_node.ip))
            failover_task, _ = rest.perform_graceful_failover(otp_node.id)
            self.assertTrue(failover_task,
                            "Graceful Failover of node {0} failed".format(otp_node.ip))

            self.sleep(10, "Wait before fetching rebalance stats")
            rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()
            self.assertTrue(rebalance_passed,
                            "Graceful Failover of node {0} failed".format(otp_node.ip))

            self.cluster_util.print_cluster_stats(self.cluster)

            rest.set_failover_recovery_type(otp_node.id, "full")

            self.log.info("Rebalance starting...")
            rest.rebalance(known_nodes=[node.id for node in \
                            self.cluster_util.get_nodes(self.cluster.master,
                                                        inactive_added=True)])
            self.sleep(10, "Wait before fetching rebalance stats")
            rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()
            self.log.info("Performing data load during failover rebalance")
            self.load_during_rebalance(self.sub_data_spec)
            self.assertTrue(rebalance_passed,
                            "Failover/recovery failed for node {0}".format(otp_node.ip))

            self.log.info("Failover/recovery completed for node {0}".format(otp_node.ip))
            self.cluster_util.print_cluster_stats(self.cluster)
            self.validate_mixed_storage_during_migration(otp_node)

    def verify_storage_key_for_migration(self, bucket, storage_backend):
        bucket_helper = BucketHelper(self.cluster.master)
        bucket_stats = bucket_helper.get_buckets_json(bucket.name)
        for node in bucket_stats['nodes']:
            if 'storageBackend' not in node or \
                    ('storageBackend' in node and node['storageBackend'] != storage_backend):
                self.log.info("storageBackend key mismatch/not present in node {0}".format(
                                                                        node['hostname']))
            else:
                self.log.info("storageBackend key introduced correctly for node {0}".format(
                                                                        node['hostname']))

    def validate_mixed_storage_during_migration(self, migrated_node):
        bucket_helper = BucketHelper(self.cluster.master)
        for bucket in self.cluster.buckets:
            bucket_stats = bucket_helper.get_buckets_json(bucket.name)
            for node in bucket_stats['nodes']:
                if migrated_node.ip == node['hostname'][:-5]:
                    self.assertNotIn(
                        'storageBackend', node,
                        "Storage mode wasn't updated correctly for node {0}".format(
                                                                    migrated_node.ip))
                    self.log.info("Storage mode of node {0} is updated correctly"
                        " and now set to the global storage mode".format(migrated_node.ip))

        sync_load_spec = self.bucket_util.get_crud_template_from_package(self.sync_write_spec)
        CollectionBase.over_ride_doc_loading_template_params(self, sync_load_spec)
        CollectionBase.set_retry_exceptions(sync_load_spec, self.durability_level)

        sync_load_spec[MetaCrudParams.DURABILITY_LEVEL] = SDKConstants.DurabilityLevel.MAJORITY

        ### Collections are dropped and re-created while the cluster is mixed mode ###
        if self.drop_collections_in_mixed_mode:
            self.log.info("Performing collection ops in mixed mode cluster setting...")
            sync_load_spec[MetaCrudParams.COLLECTIONS_TO_DROP] = 2
            sync_load_spec[MetaCrudParams.COLLECTIONS_TO_RECREATE] = 1
            sync_load_spec["doc_crud"][
                MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS] = self.items_per_col

        # Validate sync_write results after upgrade
        self.PrintStep("Sync Write and Collection Ops task starting...")
        sync_write_task = self.bucket_util.run_scenario_from_spec(
            self.task,
            self.cluster,
            self.cluster.buckets,
            sync_load_spec,
            mutation_num=0,
            batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            validate_task=True,
            load_using=self.load_docs_using)

        if sync_write_task.result is True:
            self.log.info("SyncWrite and collectionOps task succeeded during migration")
        else:
            self.log.error("SyncWrite/collectionOps failed during migration")

    def migrate_node_random(self, node, method):
        self.log.info("Procedure selected for migration of {0} : {1}".format(node.ip, method))
        if method == "swap_rebalance":
            rest = ClusterRestAPI(node)
            services = self.cluster_util.get_nodes_services(self.cluster.master)
            services_on_node = services[(node.ip + ":" + str(node.port))]

            self.log.info("Swap rebalance starting...")
            swap_reb_task = self.task.async_rebalance(
                self.cluster,
                to_add=[self.spare_node],
                to_remove=[node],
                check_vbucket_shuffling=False,
                services=[",".join(services_on_node)])

            self.log.info("Starting data load during rebalance...")
            self.load_during_rebalance(self.sub_data_spec)

            self.task_manager.get_task_result(swap_reb_task)
            self.assertTrue(swap_reb_task.result,
                            "Swap rebalance of node {0} failed".format(node.ip))

            self.log.info("Swap rebalance of node {0} passed".format(node.ip))
            migrated_node_in = self.spare_node
            self.spare_node = node
            self.validate_mixed_storage_during_migration(migrated_node_in)

        else:
            rest = ClusterRestAPI(node)
            otp_node = None
            nodes = self.cluster_util.get_nodes(self.cluster.master)
            for n in nodes:
                if n.ip == node.ip:
                    otp_node = n
            self.log.info("Failing over the node {0}".format(otp_node.ip))
            failover_task, _ = rest.perform_graceful_failover(otp_node.id)
            self.assertTrue(failover_task,
                            "Graceful Failover of node {0} failed".format(otp_node.ip))

            self.sleep(10, "Wait before fetching rebalance stats")
            rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()
            self.assertTrue(rebalance_passed,
                            "Graceful Failover of node {0} failed".format(otp_node.ip))

            self.cluster_util.print_cluster_stats(self.cluster)

            rest.set_failover_recovery_type(otp_node.id, "full")

            self.log.info("Rebalance starting...")
            rest.rebalance(known_nodes=[node.id for node in \
                           self.cluster_util.get_nodes(self.cluster.master,
                                                       inactive_added=True)])
            self.sleep(10, "Wait before fetching rebalance stats")
            rebalance_passed = RebalanceUtil(self.cluster).monitor_rebalance()

            self.log.info("Performing data load during failover rebalance")
            self.load_during_rebalance(self.sub_data_spec)
            self.assertTrue(rebalance_passed,
                            "Failover/recovery failed for node {0}".format(otp_node.ip))

            self.log.info("Failover/recovery completed for node {0}".format(otp_node.ip))
            self.cluster_util.print_cluster_stats(self.cluster)
            self.validate_mixed_storage_during_migration(otp_node)

    def swap_rebalance_batch_migrate(self, nodes):
        spare_node_list = self.spare_nodes[:2]
        print("Spare node list", spare_node_list)

        self.log.info("Swap rebalance starting...")
        swap_reb_task = self.task.async_rebalance(
            self.cluster,
            to_add=spare_node_list,
            to_remove=nodes,
            check_vbucket_shuffling=False)

        self.load_during_rebalance(self.sub_data_spec)

        self.task_manager.get_task_result(swap_reb_task)
        self.assertTrue(swap_reb_task.result, "Batch Swap rebalance failed")

        self.log.info("Batch Swap rebalance passed")
        self.spare_nodes = nodes
        for node in spare_node_list:
            self.validate_mixed_storage_during_migration(node)

    def post_upgrade_migration_guardrail_validation(self):
        self.log.info("Performing post upgrade/migration guardrail validation")
        self.bucket = self.cluster.buckets[0]

        if self.test_guardrail_migration:
            if self.guardrail_type == "resident_ratio":
                self.log.info("RR guardrail limits = {}".format(self.rr_guardrail_limits))
                val = self.rr_guardrail_limits[self.bucket.storageBackend]
                rr_val = self.check_resident_ratio(self.cluster)
                rr_val_bucket = rr_val[self.bucket.name]
                if min(rr_val_bucket) < val:
                    self.breach_guardrail = True
                else:
                    self.breach_guardrail = False

            elif self.guardrail_type == "bucket_size":
                self.log.info("Bucket size guardrail limits = {}".format(self.bucket_size_guardrail_limits))
                val = self.bucket_size_guardrail_limits[self.bucket.storageBackend]
                bucket_sizes = self.check_bucket_data_size_per_node(self.cluster)
                bucket_val = bucket_sizes[self.bucket.name]
                if max(bucket_val) > val:
                    self.breach_guardrail = True
                else:
                    self.breach_guardrail = False

        if self.guardrail_type == "resident_ratio":
            error_code = 'BUCKET_RESIDENT_RATIO_TOO_LOW'
        elif self.guardrail_type == "bucket_size":
            error_code = 'BUCKET_DATA_SIZE_TOO_BIG'

        elif self.guardrail_type == "collection_guardrail":
            self.log.info("Trying to create a new collection which exceeds max collection limit")
            try:
                coll_obj = {"name":"new_col"}
                self.bucket_util.create_collection(self.cluster.master,
                                                   self.bucket,
                                                   scope_name=CbServer.default_scope,
                                                   collection_spec=coll_obj)
            except Exception as e:
                self.log.info("Exception = {}. Creation of collection failed as expected".format(e))
            else:
                self.fail("Collection creation did not fail even though it has breached guardrail limits")

        elif self.guardrail_type == "bucket_guardrail":
            self.log.info("Current bucket count = {}".format(len(self.cluster.buckets)))
            self.log.info("Trying to create a new bucket which would exceed the bucket count")
            try:
                self.bucket_util.create_default_bucket(
                    self.cluster, bucket_type=self.bucket_type,
                    ram_quota=256, replica=1, storage=Bucket.StorageBackend.magma,
                    eviction_policy=self.bucket_eviction_policy,
                    bucket_name="bucket_new")
            except Exception as e:
                self.log.info("Exception = {}. Creation of bucket failed as expected".format(e))
            else:
                self.fail("Bucket guardrail didn't prevent the creation of a new bucket")

        for bucket in self.cluster.buckets:
            result = self.insert_new_docs_sdk(num_docs=10, bucket=bucket)
            for res in result:
                if self.breach_guardrail:
                    exp = res["status"] == False and error_code in res["error"]
                    self.assertTrue(exp, "Mutations were not blocked")
                else:
                    exp = res["status"] == True
                    self.assertTrue(exp, "Mutations were blocked")
                    bucket.scopes[CbServer.default_scope].collections[
                        CbServer.default_collection].num_items += 1

    def check_and_set_guardrail_limits(self):
        if self.guardrail_type == "resident_ratio":
            self.bucket = self.cluster.buckets[0]
            current_rr = self.check_resident_ratio(self.cluster)
            bucket_rr = current_rr[self.bucket.name]
            self.log.info("Current resident ratio of bucket: {0} = {1}".format(self.bucket.name,
                                                                               bucket_rr))
            if self.breach_guardrail:
                guardrail_val = max(bucket_rr) + 5
            else:
                guardrail_val = max(min(bucket_rr) - 10, 1)

            if self.test_guardrail_migration:
                if self.preferred_storage_mode == Bucket.StorageBackend.couchstore:
                    status, content = BucketHelper(self.cluster.master).\
                                        set_bucket_rr_guardrails(couch_min_rr=guardrail_val)
                else:
                    status, content = BucketHelper(self.cluster.master).\
                                        set_bucket_rr_guardrails(magma_min_rr=guardrail_val)
                self.rr_guardrail_limits[self.preferred_storage_mode] = guardrail_val
            elif self.test_guardrail_upgrade:
                if self.bucket_storage == Bucket.StorageBackend.couchstore:
                    status, content = BucketHelper(self.cluster.master).\
                                        set_bucket_rr_guardrails(couch_min_rr=guardrail_val)
                else:
                    status, content = BucketHelper(self.cluster.master).\
                                        set_bucket_rr_guardrails(magma_min_rr=guardrail_val)
                self.rr_guardrail_limits[self.bucket_storage] = guardrail_val
            if status:
                self.log.info("Bucket RR Guardrails set {}".format(content))
                self.sleep(30, "Wait for 30 seconds after setting guardrail")
            else:
                self.fail("Failed to set bucket RR guardrails, value={}, "
                         "response={}".format(guardrail_val, content))

        elif self.guardrail_type == "bucket_size":
            current_bucket_sizes = self.check_bucket_data_size_per_node(self.cluster)
            bucket_size = current_bucket_sizes[self.bucket.name]
            self.log.info("Current size of bucket: {0} = {1}".format(self.bucket.name,
                                                                     bucket_size))
            if self.breach_guardrail:
                guardrail_val = min(bucket_size) / float(2)
            else:
                guardrail_val = max(bucket_size) + 0.01
            if self.test_guardrail_migration:
                if self.preferred_storage_mode == Bucket.StorageBackend.couchstore:
                    status, content = BucketHelper(self.cluster.master).\
                                    set_max_data_per_bucket_guardrails(couch_max_data=guardrail_val)
                else:
                    status, content = BucketHelper(self.cluster.master).\
                                    set_max_data_per_bucket_guardrails(magma_max_data=guardrail_val)
                self.bucket_size_guardrail_limits[self.preferred_storage_mode] = guardrail_val
            elif self.test_guardrail_upgrade:
                if self.bucket_storage == Bucket.StorageBackend.couchstore:
                    status, content = BucketHelper(self.cluster.master).\
                                    set_max_data_per_bucket_guardrails(couch_max_data=guardrail_val)
                else:
                    status, content = BucketHelper(self.cluster.master).\
                                    set_max_data_per_bucket_guardrails(magma_max_data=guardrail_val)
                self.bucket_size_guardrail_limits[self.bucket_storage] = guardrail_val
            if status:
                self.log.info("Bucket max data Guardrails set {}".format(content))
                self.sleep(30, "Wait for 30 seconds after setting guardrail")
            else:
                self.fail("Failed to set bucket max-data-size guardrails, "
                         "value={}, response={}".format(guardrail_val, content))

    def disable_history_on_buckets(self):
        self.log.info("Disabling history before migrating to CouchStore")
        for bucket in self.cluster.buckets:
            if bucket.storageBackend == Bucket.StorageBackend.magma:
                self.bucket_util.update_bucket_property(self.cluster.master, bucket,
                                            history_retention_collection_default="false")
                for scope in bucket.scopes:
                    for coll in bucket.scopes[scope].collections:
                        self.bucket_util.set_history_retention_for_collection(self.cluster.master,
                                                                    bucket, scope, coll, "false")

    def create_primary_indexes(self):
        bucket = self.cluster.buckets[0]
        self.query_client = QueryRestAPI(self.cluster.query_nodes[0])
        self.log.info("Creating primary indexes..")
        for scope in self.bucket_util.get_active_scopes(bucket):
            for col in self.bucket_util.get_active_collections(bucket, scope.name):
                primary_index_query = "CREATE PRIMARY INDEX ON `{0}`.`{1}`.`{2}`".format(
                    bucket.name, scope.name, col.name)
                status, result = self.query_client.run_query(params={"statement": primary_index_query})
                self.log.info("Result for creation of index = {0}".format(result['status']))
                if result['status'] == 'success':
                    self.index_count += 1

    def create_primary_partitioned_indexes(self):
        bucket = self.cluster.buckets[0]
        self.query_client = QueryRestAPI(self.cluster.query_nodes[0])
        self.log.info("Creating primary partitioned indexes..")
        for col in self.bucket_util.get_active_collections(bucket, "_default"):
            part_idx_name = '{0}_{1}_{2}_part_index'.format(bucket.name, "_default",
                                                                col.name)
            self.log.info("Creating partitioned index {}".format(part_idx_name))
            primary_index_query = 'CREATE PRIMARY INDEX `{0}` ON `{1}`.`{2}`.`{3}`'.format(
                part_idx_name, bucket.name, "_default", col.name)
            primary_index_query += ' PARTITION BY HASH(META().id) WITH {"num_partition": 8};'
            status, result = self.query_client.run_query(params={"statement": primary_index_query})
            self.log.info("Result for creation of index {0} = {1}".format(part_idx_name,
                                                                    result['status']))
            if result['status'] == 'success':
                self.index_count += 1

    def create_secondary_indexes(self, partitioned=False, replica=True,
                                index_suffix='sec_index', field='name'):
        bucket = self.cluster.buckets[0]
        self.query_client = QueryRestAPI(self.cluster.query_nodes[0])
        self.log.info("Creating secondary indexes..")
        for scope in self.bucket_util.get_active_scopes(bucket):
            if scope.name == "_system":
                continue
            for col in self.bucket_util.get_active_collections(bucket, scope.name):
                idx_name = '{0}_{1}_{2}_'.format(bucket.name, scope.name, col.name)
                idx_name += index_suffix
                self.log.info("Creating secondary index {}".format(idx_name))
                query = 'CREATE INDEX `{0}` ON `{1}`.`{2}`.`{3}`(`{4}` include missing)'.format(
                            idx_name, bucket.name, scope.name, col.name, field)
                if partitioned:
                    query += ' PARTITION BY HASH(META().id) WITH {"num_partition": 8};'
                if replica:
                    query += ' WITH { "num_replica":1 };'
                status, result = self.query_client.run_query(params={"statement": query})
                self.log.info(f"Result for creation of index {idx_name} = {result['status']}")
                if result['status'] == 'success':
                    self.index_count += 1
                break

    def test_index_file_based_rebalance(self):

        self.PrintStep("Testing index file based rebalance")

        extra_node = self.cluster.servers[-1]
        nodes_to_add = [self.spare_node] + [extra_node]

        self.log.info("Installing latest version on the spare node")
        self.upgrade_helper.install_version_on_nodes([self.spare_node],
                                            self.upgrade_version,
                                            cluster_profile=self.cluster_profile)
        index_nodes = self.cluster.index_nodes

        self.log.info("Swap rebalance of index nodes")
        swap_rebalance_result = self.task.rebalance(
                self.cluster,
                to_add=nodes_to_add,
                to_remove=index_nodes,
                check_vbucket_shuffling=False,
                services=["index,n1ql"]*len(index_nodes))
        self.assertTrue(swap_rebalance_result, "Swap rebalance failed")
        self.log.info("Swap rebalance of index nodes was successful")
        self.spare_node = index_nodes[0]

        self.log.info("Rebalancing-in index node {}".format(self.spare_node.ip))
        rebalance_in_result = self.task.rebalance(
                self.cluster,
                to_add=[self.spare_node],
                to_remove=[],
                check_vbucket_shuffling=False,
                services=["index,n1ql"])
        self.assertTrue(rebalance_in_result, "Rebalance-in failed")
        self.log.info("Rebalance-in of index node successful")

    def validate_index_count_and_status(self):

        self.indexer_rest = GsiHelper(self.cluster.index_nodes[0], self.log)

        self.log.info("Validating index count")
        sdk_client = SDKClient(self.cluster, None,
                               servers=[self.cluster.index_nodes[0]])
        query = 'SELECT name FROM system:indexes;'
        result = sdk_client.cluster.query(query)
        idx_count = 0
        for idx in result:
            idx_count += 1
        sdk_client.close()

        self.log.info("Actual index count = {}".format(idx_count))
        self.log.info("Expected index count = {}".format(self.index_count))

        self.assertTrue(self.index_count == idx_count,
                        "Index count does not match")
        self.log.info("Indexes count verified")

        index_host_dict = dict()
        self.log.info("Validating that indexes are present on all nodes")
        result = self.indexer_rest.get_index_status()

        for res in result["status"]:
            nodes = res["hosts"]
            for node in nodes:
                if node not in index_host_dict:
                    index_host_dict[node] = 1
                else:
                    index_host_dict[node] += 1

        self.log.info("Indexes hosted on each indexer node = {}".format(index_host_dict))

        err_msg = 'Indexes are not present on all nodes'
        self.assertTrue(len(index_host_dict) == len(self.cluster.index_nodes), err_msg)
        self.log.info("Indexes are hosted on all nodes")

        self.log.info("Verifying that alternate shard IDs have been created for all indexes")
        for res in result["status"]:
            idx_name = res["name"]
            exp = len(res["alternateShardIds"]) >= 1
            error_msg = "Alternate shard ID not present for {}".format(idx_name)
            self.assertTrue(exp, error_msg)
        self.log.info("Alternate shard IDs present for all indexes")

    def insert_json_docs_sdk(self, num_items):

        bucket = self.cluster.buckets[0]
        global success_insert_count
        success_insert_count = 0
        data_load_threads = []
        self.log.info("Creating a new scope and a new collection")
        self.bucket_util.create_scope(self.cluster.master, bucket,
                                      {"name": "myscope"})
        self.bucket_util.create_collection(self.cluster.master, bucket,
                                        "myscope", {"name": "mycoll"})

        def insert_docs(server, bucket, num_docs, key_prefix):
            sdk_client_for_load = SDKClient(
                self.cluster, bucket, servers=[server],
                scope="myscope", collection="mycoll")
            hair = ['Burgundy', 'English vermillion', 'Battleship grey', 'Blizzard blue']
            local_item_count = 0
            for j in range(num_docs):
                age_random = random.randint(1,100)
                height_random = random.randint(1,100)
                weight_random = random.randint(1,100)
                hair_random = random.choice(hair)
                doc = {
                    "name": "XJohn",
                    "age": age_random,
                    "animals": ["Electric lime", "Electric purple"],
                    "attributes": {
                        "hair": hair_random,
                        "dimensions": {
                        "height": height_random,
                        "weight": weight_random
                        },
                        "hobbies": [{
                        "type": random.choice(["Sports", "Music"]),
                        "name": "Jewelry",
                        "details": {
                            "location": {
                            "lat": 37.51093566196537,
                            "lon": 46.31837025664398
                            }
                        }
                        }]
                    },
                    "gender": random.choice(["M", "F"]),
                    "marital": random.choice(["W", "D", "M"]),
                    "mutated": 0,
                    "body": "efibuhebfljqkwndhbilhdeijhdlihdeilhiuwedfiewbfilbeifleifiwb" \
                            "iewufbhuiebfikbehiuwsibgiuqbvdhjwvbdjhwvdbjhwvqbhsjbqjsbsjhb"
                    }
                key = key_prefix + "_" + str(j)
                res = sdk_client_for_load.insert(key, doc)
                if res["status"] == True:
                    local_item_count += 1
            global success_insert_count
            success_insert_count += local_item_count
            sdk_client_for_load.close()

        thread_count = 10
        items_per_thread = int(num_items // thread_count)
        self.log.info("Inserting {} items into the new collection".format(num_items))
        for i in range(thread_count):
            key = "json_doc" + str(i+1)
            t = Thread(target=insert_docs, args=[self.cluster.master, bucket,
                                                 items_per_thread, key])
            t.start()
            data_load_threads.append(t)

        for th in data_load_threads:
            th.join()
        return success_insert_count

    def create_new_indexes_for_new_docs(self):

        indexes = ['create index `new_index1` on `bucket-0`.`myscope`.`mycoll`(age) where age between 30 and 50;',
           'create index `new_index2` on`bucket-0`.`myscope`.`mycoll`(marital,age);',
           'create index `new_index3` on `bucket-0`.`myscope`.`mycoll`(ALL `animals`,`attributes`.`hair`,`name`) where attributes.hair = "Burgundy";',
           'CREATE INDEX `new_index4` ON `bucket-0`.`myscope`.`mycoll`(`gender`,`attributes`.`hair`, DISTINCT ARRAY `hobby`.`type` FOR hobby in `attributes`.`hobbies` END) where gender="F" and attributes.hair = "Burgundy";',
           'create index `new_index5` on `bucket-0`.`myscope`.`mycoll`(`gender`,`attributes`.`dimensions`.`weight`, `attributes`.`dimensions`.`height`,`name`);']

        idx_prefix = "new_index"
        count = 0
        self.log.info("Creating indexes for the new collection")
        for idx_query in indexes:
            idx_name = idx_prefix + str(count)
            self.log.info("Index query = {}".format(idx_query))
            status, result = self.query_client.run_query(params={"statement": idx_query})
            self.log.info("Result for creation of {0} = {1}".format(idx_name, result))
            if result['status'] == 'success':
                self.index_count += 1
            count += 1

    def create_indexes_pre_upgrade(self):
        self.PrintStep("Performing indexing specific steps before upgrade")
        self.index_count = 0
        total_coll_in_bucket = \
            self.spec_bucket[MetaConstants.NUM_SCOPES_PER_BUCKET] * \
                self.spec_bucket[MetaConstants.NUM_COLLECTIONS_PER_SCOPE]
        index_query_node = self.cluster.index_nodes[0]
        rest = IndexRestAPI(index_query_node)
        self.log.info("Setting indexer params")
        if self.redistribute_indexes:
            rest.set_gsi_settings(redistributeIndexes='true')
        sdk_client = SDKClient(self.cluster, None,
                               servers=[index_query_node])
        self.create_primary_indexes()
        if self.create_partitioned_indexes:
            self.create_primary_partitioned_indexes()
            self.log.info("Creating partitioned indexes...")
            self.create_secondary_indexes(partitioned=True, replica=False,
                                            index_suffix='sec_part_index',
                                            field='name')
            self.log.info("Creating secondary indexes on the field 'body' ")
            self.create_secondary_indexes(index_suffix='sec_body_index',
                                            field='body')
            self.log.info("Creating secondary indexes on the field 'mutation_type' ")
            self.create_secondary_indexes(index_suffix='sec_mutation_index',
                                            field='mutation_type')
        CollectionBase.create_indexes_for_all_collections(self, sdk_client)
        self.index_count += total_coll_in_bucket
        new_collection_docs = 1000000
        self.items_inserted = self.insert_json_docs_sdk(new_collection_docs)
        self.log.info("{} items were successfully inserted".format(self.items_inserted))
        self.create_new_indexes_for_new_docs()
        self.log.info("Initial index count = {}".format(self.index_count))
        sdk_client.close()

    def _try_create_magma_bucket(self, bucket_name, ram_quota, vbuckets):
        """
        POST a magma bucket with only the params under test and return
        (created, error_text).

        Deliberately bypasses bucket_util.create_default_bucket(): that
        path always sends warmupBehavior (rejected before 7.9, so every case
        "failed" for the wrong reason) and, for 1024-vbucket magma, sets the
        cluster-wide magmaMinMemoryQuota internal setting, which changes the
        outcome of every later case.
        """
        params = {Bucket.name: bucket_name,
                  Bucket.bucketType: Bucket.Type.MEMBASE,
                  Bucket.storageBackend: Bucket.StorageBackend.magma,
                  Bucket.ramQuotaMB: ram_quota,
                  Bucket.replicaNumber: 1,
                  Bucket.numVBuckets: vbuckets}
        status, response = \
            BucketRestApi(self.cluster.master).create_bucket(params)
        return status, getattr(response, "text", str(response))

    def validate_magma_bucket_create_in_mixed_mode(self):
        """
        Bucket-create params are validated by ns_server on the node that
        receives the request (cluster.master), while the minimum RAM quota
        follows the cluster compat version and the magmaMinMemoryQuota
        internal setting. Observed on 8.5.0-1510 runs (magma_default_*):
          * 7.6.x request node: any numVBuckets is rejected ("Support for
            variable number of vbuckets is not enabled")
          * older request node: numVBuckets is not rejected
          * compat < 8.0: min = magmaMinMemoryQuota (TAF sets 256 when it
            creates a small 1024-vbucket magma bucket), else 1024, for
            either vbucket count
          * compat >= 8.0: 128 vbs -> magmaMinMemoryQuota (default 100).
            1024 vbs -> 1024, unless magmaMinMemoryQuota was set to a
            non-default value (256 applied; the default 100 did not: build
            296234, "must be at least 1024 MiB" with the setting at 100)
        """
        _, node_info = ClusterRestAPI(self.cluster.master).node_details()
        master_version = node_info["version"]
        master_ver_float = float(master_version[:3])
        compat = int(node_info.get("clusterCompatibility", 0))
        compat_ver = (compat // 0x10000, compat % 0x10000)
        _, internal_settings = \
            ClusterRestAPI(self.cluster.master).set_internal_settings()
        min_quota_override = internal_settings.get("magmaMinMemoryQuota") \
            if isinstance(internal_settings, dict) else None
        if min_quota_override is not None:
            min_quota_override = int(min_quota_override)
        self.log.info(f"Request node {self.cluster.master.ip} runs "
                      f"{master_version}, cluster compat {compat_ver}, "
                      f"magmaMinMemoryQuota override={min_quota_override}")

        cases = [("test_bucket1", 100, 1024),
                 ("test_bucket2", 100, 128),
                 ("test_bucket3", 1024, 128)]
        for bucket_name, ram_quota, vbuckets in cases:
            if 7.6 <= master_ver_float < 8.0:
                expected_to_pass = False
                expected_err = "variable number of vbuckets"
            else:
                if compat_ver < (8, 0):
                    min_quota = min_quota_override \
                        if min_quota_override is not None else 1024
                elif vbuckets == 128:
                    min_quota = min_quota_override \
                        if min_quota_override is not None else 100
                else:
                    min_quota = min_quota_override \
                        if min_quota_override not in (None, 100) else 1024
                expected_to_pass = ram_quota >= min_quota
                expected_err = None if expected_to_pass \
                    else f"Ram quota for magma must be at least {min_quota}"

            created, error_text = self._try_create_magma_bucket(
                bucket_name, ram_quota, vbuckets)
            self.log.info(f"magma {ram_quota}MB/{vbuckets} vbs: "
                          f"created={created}, expected={expected_to_pass}, "
                          f"response={error_text}")
            if created:
                status, content = BucketRestApi(
                    self.cluster.master).delete_bucket(bucket_name)
                self.assertTrue(status, f"Failed to delete {bucket_name}: "
                                        f"{content}")
            if created != expected_to_pass:
                self.fail(f"magma bucket {ram_quota}MB/{vbuckets} vbs via "
                          f"{master_version} node: created={created}, "
                          f"expected {expected_to_pass}. "
                          f"Response: {error_text}")
            if expected_err and expected_err not in error_text:
                self.fail(f"magma bucket {ram_quota}MB/{vbuckets} vbs failed "
                          f"for an unexpected reason. Expected "
                          f"'{expected_err}', got: {error_text}")

    def post_upgrade_validation(self):

        # The 128-vbucket magma minimum is the magmaMinMemoryQuota internal
        # setting (default 100 on 8.0+). On chains that started below 8.0,
        # creating the initial 1024-vbucket bucket set it to 256
        # (BucketOperations_Rest.create_bucket), and ns_server keeps that,
        # so a 100 MiB bucket is rejected with "must be at least 256 MiB".
        _, internal_settings = \
            ClusterRestAPI(self.cluster.master).set_internal_settings()
        min_quota_128 = int(internal_settings.get("magmaMinMemoryQuota", 100)) \
            if isinstance(internal_settings, dict) else 100
        self.log.info(f"magmaMinMemoryQuota after upgrade: {min_quota_128}")

        # Creation of a Magma bucket at the minimum quota with 128 vbuckets
        self.bucket_util.create_default_bucket(
                self.cluster,
                bucket_name="new_bucket1",
                ram_quota=min_quota_128,
                storage=Bucket.StorageBackend.magma,
                vbuckets=128
            )

        # Creation of a Magma bucket with any RAM in the range(min, 1024)
        # and 128 vbuckets
        self.bucket_util.create_default_bucket(
                self.cluster,
                bucket_name="new_bucket2",
                ram_quota=random.randint(min_quota_128, 1023),
                storage=Bucket.StorageBackend.magma,
                vbuckets=128
            )

        # Creation of a Magma bucket with RAM > 1GB and 1024 vbuckets
        self.bucket_util.create_default_bucket(
                self.cluster,
                bucket_name="new_bucket3",
                ram_quota=1536,
                storage=Bucket.StorageBackend.magma,
                vbuckets=1024
            )

        # Validate that editing RAM from 1GB to 100MB should be blocked
        sel_bucket = [bucket for bucket in self.cluster.buckets
                      if bucket.name == "new_bucket3"][0]
        try:
            self.bucket_util.update_bucket_property(self.cluster.master,
                                                    sel_bucket,
                                                    ram_quota_mb=100)
        except Exception as e:
            self.log.info(e)
            self.log.info("Editing RAM Quota was restricted as expected")
