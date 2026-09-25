'''
Created on 30-Aug-2021

@author: riteshagarwal
'''
import subprocess
import json
from BucketLib.bucket import Bucket
import os
import random
from BucketLib.BucketOperations import BucketHelper
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader
from Jython_tasks.task_manager import TaskManager
from bucket_utils.bucket_ready_functions import JavaDocLoaderUtils
from sdk_client3 import SDKClient
from shell_util.remote_connection import RemoteMachineShellConnection
from table_view import TableView
from membase.api.rest_client import RestConnection
from cb_tools.cbstats import Cbstats
from cb_tools.cbepctl import Cbepctl
import time
from custom_exceptions.exception import RebalanceFailedException
from py_constants.cb_constants.CBServer import CbServer
from threading import Thread
import threading
from capella_utils.dedicated import CapellaUtils as DedicatedUtils
from couchbase_utils.backup_utils.backup_utils import BackupLocation, \
    BackupMgrUtil, ContinuousBackupUtil
from couchbase_utils.nfs_utils.nfs_utils import NfsUtil
from TestInput import TestInputServer, TestInputSingleton
from gsiLib.gsiHelper import GsiHelper
from collections import defaultdict


class OPD:
    # Object-store destinations for cbbackup_test / cont_bkp_test.
    #
    # Unlike the functional suites, a volume run owns its cluster for the whole
    # campaign, so the destinations are fixed rather than uuid-suffixed: a
    # rerun reuses (and re-cleans) the same location instead of leaving a trail
    # of prefixes behind in the shared bucket.
    #
    # localstack is deliberately absent: its cleanup_for_bkrs() creates and
    # drops whole buckets against a local endpoint, which cannot hold the
    # multi-TB datasets these tests generate. Asking for it fails in
    # BackupLocation.build() rather than silently degrading.
    BACKUP_URL_TEMPLATES = {
        "AWS": "s3://test-backup-volume/backups",
        "Azure": "az://test-backup-volume/backups",
        "GCP": "gs://test-backup-volume/backups",
    }
    CONT_BKP_URL_TEMPLATES = {
        "AWS": "s3://test-backup-volume/cont_bkp",
        "Azure": "az://test-backup-volume/cont_bkp",
        "GCP": "gs://test-backup-volume/cont_bkp",
    }
    NFS_BACKUP_ARCHIVE = f"{NfsUtil.MOUNT_POINT}/test_volume_backups"
    NFS_CONT_BKP_LOCATION = f"{NfsUtil.MOUNT_POINT}/test_volume"

    def __init__(self):
        pass

    def threads_calculation(self):
        self.process_concurrency = self.input.param("pc", self.process_concurrency)
        self.doc_loading_tm = TaskManager(self.process_concurrency)

    def get_memory_footprint(self):
        out = subprocess.Popen(['ps', 'v', '-p', str(os.getpid())],stdout=subprocess.PIPE).communicate()[0].split(b'\n')
        vsz_index = out[0].split().index(b'RSS')
        mem = float(out[1].split()[vsz_index]) / 1024
        self.PrintStep("RAM FootPrint: %s" % str(mem))
        return mem

    def create_required_buckets(self, cluster, sdk_init=True):
        self.log.info("Get the available memory quota")
        rest = RestConnection(cluster.master)
        self.info = rest.get_nodes_self()

        # threshold_memory_vagrant = 100
        kv_memory = self.info.memoryQuota - 100

        # Creating buckets for data loading purpose
        self.log.info("Create CB buckets")
        self.bucket_expiry = self.input.param("bucket_expiry", 0)
        ramQuota = self.input.param("ramQuota", kv_memory)
        buckets = ["GleamBookUsers"]*self.num_buckets
        bucket_type = self.bucket_type.split(';')*self.num_buckets
        compression_mode = self.compression_mode.split(';')*self.num_buckets
        self.bucket_eviction_policy = self.bucket_eviction_policy

        for i in range(self.num_buckets):
            num_vb = CbServer.total_vbuckets
            if bucket_type[i] in ("membase", "couchbase") \
                    and self.bucket_storage == "magma":
                num_vb = CbServer.magma_default_vbuckets
            bucket = Bucket(
                {Bucket.name: buckets[i] + str(i),
                 Bucket.ramQuotaMB: ramQuota//self.num_buckets,
                 Bucket.numVBuckets: num_vb,
                 Bucket.maxTTL: self.bucket_expiry,
                 Bucket.replicaNumber: self.num_replicas,
                 Bucket.storageBackend: self.bucket_storage,
                 Bucket.evictionPolicy: self.bucket_eviction_policy,
                 Bucket.bucketType: bucket_type[i],
                 Bucket.flushEnabled: Bucket.FlushBucket.ENABLED,
                 Bucket.compressionMode: compression_mode[i],
                 Bucket.fragmentationPercentage: self.fragmentation,
                 Bucket.width: self.bucket_width,
                 Bucket.weight: self.bucket_weight,
                 Bucket.historyRetentionBytes: self.bucket_history_retention_bytes,
                 Bucket.historyRetentionSeconds: self.bucket_history_retention_seconds})
            bucket.loadDefn = self.load_defn[i % len(self.load_defn)]
            if bucket.loadDefn.get("name"):
                bucket.name = bucket.loadDefn.get("name")
            self.bucket_util.create_bucket(cluster, bucket)

        # if sdk_init:
        #     # cluster.sdk_client_pool = SDKClientPool()
            num_clients = self.input.param("clients_per_db",
                                           min(5, bucket.loadDefn.get("collections")))
            SiriusCouchbaseLoader.create_clients_in_pool(
                        cluster.master, cluster.master.rest_username,
                        cluster.master.rest_password,
                        bucket.name, req_clients=num_clients)
        self.create_required_collections(cluster)
        self.create_sdk_client_pool(cluster, cluster.buckets, 1)

    def create_required_collections(self, cluster, buckets=None):
        buckets = buckets or cluster.buckets
        self.scope_name = self.input.param("scope_name", "_default")

        def create_collections(bucket):
            node = cluster.master
            for scope in bucket.scopes.keys():
                if scope == CbServer.system_scope:
                    continue
                if bucket.loadDefn.get("collections") > 0:
                    self.collection_prefix = self.input.param("collection_prefix",
                                                              "VolumeCollection")

                    for i in range(bucket.loadDefn.get("collections")):
                        collection_name = self.collection_prefix + str(i)
                        self.bucket_util.create_collection(node,
                                                           bucket,
                                                           scope,
                                                           {"name": collection_name})
                        self.sleep(0.1)

                collections = bucket.scopes[scope].collections.keys()
                self.log.debug("Collections list == {}".format(collections))

        for bucket in buckets:
            if bucket.loadDefn.get("scopes") > 1:
                self.scope_prefix = self.input.param("scope_prefix",
                                                     "VolumeScope")
                node = cluster.master
                for i in range(bucket.loadDefn.get("scopes")):
                    scope_name = self.scope_prefix + str(i)
                    self.log.info("Creating scope: %s"
                                  % (scope_name))
                    self.bucket_util.create_scope(node,
                                                  bucket,
                                                  {"name": scope_name})
                    self.sleep(0.1)
        threads = []
        for bucket in buckets:
            th = Thread(
                    target=create_collections,
                    name="{}_create_collection".format(bucket.name),
                    args=(bucket,))
            threads.append(th)
            th.start()
        for thread in threads:
            thread.join()

    def create_extra_collections(self, cluster, buckets=None):
        """
        total_collections=N: top every bucket up to N user collections (e.g. 10000).

        The extra collections are created on the server only; they are NOT
        added to the bucket objects, so the doc loader, GSI/FTS/CBAS indexes,
        query load and doc-count validation keep running on the workload's
        collections exactly as without this flag. What the cluster gets is the
        metadata of N collections under rebalance / failover / recovery.

        Params:
          total_collections       target user collections per bucket (0 = off)
          extra_scopes            scopes the extra collections are spread over (10)
          extra_collections_batch collections added per manifest update (500)
          extra_collection_docs   docs loaded into each extra collection (0),
                                  see load_extra_collections()
        """
        self.total_collections = int(self.input.param("total_collections", 0))
        if self.total_collections <= 0:
            return
        extra_scopes = int(self.input.param("extra_scopes", 10))
        batch_size = int(self.input.param("extra_collections_batch", 500))
        rest = BucketHelper(cluster.master)
        for bucket in buckets or cluster.buckets:
            wanted = self._extra_collection_names(rest, bucket, extra_scopes)
            self.log.info("%s: creating %d extra collections across %d scopes"
                          % (bucket.name, len(wanted), extra_scopes))
            start = time.time()
            while wanted:
                batch, wanted = wanted[:batch_size], wanted[batch_size:]
                if not self._add_collections_via_manifest(rest, bucket, batch):
                    self.log.warning("Bulk manifest update rejected, falling back "
                                     "to one REST call per collection")
                    self._add_collections_one_by_one(rest, bucket, batch + wanted)
                    wanted = []
                self.log.info("%s: %d collections, %d to go"
                              % (bucket.name, self._user_collection_count(rest, bucket),
                                 len(wanted)))
            self.log.info("%s: extra collections created in %.0fs"
                          % (bucket.name, time.time() - start))
            self.validate_extra_collections(cluster, [bucket])

    def validate_extra_collections(self, cluster, buckets=None):
        if getattr(self, "total_collections", 0) <= 0:
            return
        rest = BucketHelper(cluster.master)
        for bucket in buckets or cluster.buckets:
            count = self._user_collection_count(rest, bucket)
            self.assertTrue(count >= self.total_collections,
                            "%s has %d user collections, expected %d"
                            % (bucket.name, count, self.total_collections))
            self.log.info("%s has %d user collections" % (bucket.name, count))

    @staticmethod
    def _get_manifest(rest, bucket):
        status, manifest = rest.list_scope_collections(bucket.name)
        if not status:
            raise Exception("Unable to read manifest of %s: %s" % (bucket.name, manifest))
        return manifest

    def _user_collection_count(self, rest, bucket):
        return sum(len(s["collections"])
                   for s in self._get_manifest(rest, bucket)["scopes"]
                   if s["name"] != CbServer.system_scope)

    def _extra_collection_names(self, rest, bucket, extra_scopes):
        """Missing (scope, collection) pairs; deterministic, so re-runs with
        skip_init=True only create what is not there yet."""
        manifest = self._get_manifest(rest, bucket)
        present = {(s["name"], c["name"]) for s in manifest["scopes"]
                   for c in s["collections"]}
        workload = sum(1 for s, _ in present
                       if s != CbServer.system_scope and not s.startswith("ExtraScope"))
        n_extra = max(0, self.total_collections - workload)
        names = [("ExtraScope%d" % (i % extra_scopes), "ExtraColl%d" % i)
                 for i in range(n_extra)]
        return [n for n in names if n not in present]

    def _add_collections_via_manifest(self, rest, bucket, pairs):
        """PUT .../scopes replaces the whole manifest, so start from the
        current one and only ever add to it."""
        manifest = self._get_manifest(rest, bucket)
        before = sum(len(s["collections"]) for s in manifest["scopes"])
        scopes = dict()
        for s in manifest["scopes"]:
            scopes[s["name"]] = [
                {k: v for k, v in c.items() if k in ("name", "maxTTL", "history")}
                for c in s["collections"]]
        for scope, coll in pairs:
            scopes.setdefault(scope, []).append({"name": coll})
        body = {"scopes": [{"name": s, "collections": c} for s, c in scopes.items()]}
        status, content = rest.import_collection_using_manifest(bucket.name,
                                                                json.dumps(body))
        if not status:
            self.log.warning("Manifest PUT failed for %s: %s" % (bucket.name, content))
            return False
        if isinstance(content, dict) and content.get("uid"):
            rest.wait_for_collections_warmup(bucket.name, content["uid"])
        after = sum(len(s["collections"])
                    for s in self._get_manifest(rest, bucket)["scopes"])
        self.assertEqual(after, before + len(pairs),
                         "Manifest update on %s: %d -> %d collections, expected +%d"
                         % (bucket.name, before, after, len(pairs)))
        return True

    def _add_collections_one_by_one(self, rest, bucket, pairs):
        present_scopes = {s["name"] for s in self._get_manifest(rest, bucket)["scopes"]}
        for scope in sorted({s for s, _ in pairs} - present_scopes):
            status, content = rest.create_scope(bucket.name, scope)
            self.assertTrue(status, "Create scope %s failed: %s" % (scope, content))
        for scope, coll in pairs:
            status, content = rest.create_collection(bucket.name, scope,
                                                     {"name": coll})
            self.assertTrue(status, "Create collection %s.%s failed: %s"
                            % (scope, coll, content))

    def load_extra_collections(self, cluster, buckets=None):
        """
        extra_collection_docs=N: load N docs into every extra collection.

        Uses the sirius DocLoader directly, extra_load_wave collections at a
        time (each DocLoader worker holds one SDK client for its whole run, so
        the wave also gets that many clients of its own). The generic
        JavaDocLoaderUtils path is not used: it splits ops and counts expected
        items per scope, which only works for the workload's own layout.

        Params:
          extra_collection_docs   docs per extra collection (0 = leave empty)
          extra_load_wave         collections loaded concurrently (100)
          extra_load_ops_rate     total ops/s for this load (default: ops_rate)
          extra_value_type        doc type for the extra collections (SimpleValue).
                                  They have no indexes or queries, and the DocLoader
                                  builds a generator per task: Hotel's pre-builds
                                  4096 docs' worth of fields (1-3s, tens of MB each),
                                  SimpleValue is one 4K string.
        """
        docs = int(self.input.param("extra_collection_docs", 0))
        if getattr(self, "total_collections", 0) <= 0 or docs <= 0:
            return
        wave = int(self.input.param("extra_load_wave", 100))
        ops = int(self.input.param("extra_load_ops_rate",
                                   self.input.param("ops_rate", 50000)))
        for bucket in buckets or cluster.buckets:
            colls = self._extra_collection_list(cluster, bucket)
            if not getattr(self, "skip_init", False):
                self.log.info("%s: loading %d docs into each of %d extra collections "
                              "(%d at a time, %d ops/s)"
                              % (bucket.name, docs, len(colls), wave, ops))
                SiriusCouchbaseLoader.create_clients_in_pool(
                    cluster.master, cluster.master.rest_username,
                    cluster.master.rest_password, bucket.name, req_clients=wave)
                start = time.time()
                for i in range(0, len(colls), wave):
                    batch = colls[i:i + wave]
                    per_coll_ops = max(1, ops // len(batch))
                    failed = self._run_extra_tasks([
                        self._extra_loader(cluster, bucket, scope, coll, per_coll_ops,
                                           create_percent=100,
                                           create_start_index=0,
                                           create_end_index=docs)
                        for scope, coll in batch])
                    self.assertFalse(failed, "Loading extra collections failed for %s"
                                     % failed[:5])
                    self.log.info("%s: extra collections loaded %d/%d (%.0fs)"
                                  % (bucket.name, i + len(batch), len(colls),
                                     time.time() - start))
            # Bucket-level item validation compares against final_items
            bucket.final_items = getattr(bucket, "final_items", 0) + docs * len(colls)

    def start_extra_collection_mutations(self, cluster):
        """
        Background updates across all extra collections for as long as the
        test's mutation phase runs (self.mutations), wave by wave.

        Params:
          extra_mutation_ops_rate total ops/s (5000; 0 = off)
          extra_mutation_docs     docs updated per collection per pass
                                  (default min(extra_collection_docs, 1000))
        """
        docs = int(self.input.param("extra_collection_docs", 0))
        rate = int(self.input.param("extra_mutation_ops_rate", 5000))
        if getattr(self, "total_collections", 0) <= 0 or docs <= 0 or rate <= 0:
            return
        self.extra_mutation_th = Thread(target=self._extra_mutation_loop,
                                        args=(cluster, rate, docs),
                                        name="extra_collection_mutations",
                                        daemon=True)
        self.extra_mutation_th.start()

    def _extra_mutation_loop(self, cluster, rate, docs):
        wave = int(self.input.param("extra_load_wave", 100))
        upd_docs = int(self.input.param("extra_mutation_docs", min(docs, 1000)))
        colls = {b.name: self._extra_collection_list(cluster, b) for b in cluster.buckets}

        def running():
            return getattr(self, "mutations", False) and not getattr(self, "stop_run", False)

        sweep = 0
        while running():
            sweep += 1
            start = time.time()
            for bucket in cluster.buckets:
                for i in range(0, len(colls[bucket.name]), wave):
                    if not running():
                        return
                    batch = colls[bucket.name][i:i + wave]
                    failed = self._run_extra_tasks([
                        self._extra_loader(cluster, bucket, scope, coll,
                                           max(1, rate // len(batch)), mutate=sweep,
                                           update_percent=100,
                                           update_start_index=0,
                                           update_end_index=upd_docs)
                        for scope, coll in batch])
                    if failed:
                        self.log.warning("Extra collection updates failed on %d "
                                         "collections, e.g. %s" % (len(failed), failed[:3]))
            self.log.info("Extra collection update pass %d done in %.0fs"
                          % (sweep, time.time() - start))

    def _extra_collection_list(self, cluster, bucket):
        manifest = self._get_manifest(BucketHelper(cluster.master), bucket)
        return [(s["name"], c["name"]) for s in manifest["scopes"]
                if s["name"].startswith("ExtraScope") for c in s["collections"]]

    def _extra_loader(self, cluster, bucket, scope, collection, ops, mutate=0, **op_ranges):
        workload = bucket.loadDefn.get("collections_defn", [bucket.loadDefn])[0]
        return SiriusCouchbaseLoader(
            server_ip=cluster.master.ip, server_port=cluster.master.port,
            username=cluster.master.rest_username,
            password=cluster.master.rest_password,
            bucket=bucket, scope_name=scope, collection_name=collection,
            key_prefix=bucket.loadDefn.get("key_prefix", "test_docs-"),
            key_size=bucket.loadDefn.get("key_size", 20),
            key_type=bucket.loadDefn.get("key_type", "SimpleKey"),
            doc_size=workload.get("doc_size", 256),
            value_type=self.input.param("extra_value_type", "SimpleValue"),
            model=bucket.loadDefn.get("model", "Hotel"),
            mockVector=bucket.loadDefn.get("mockVector", False),
            dim=workload.get("dim", 128),
            base64=bucket.loadDefn.get("base64", False),
            process_concurrency=1, ops=ops, mutate=mutate,
            suppress_error_table=True, track_failures=False,
            stall_timeout=-1, **op_ranges)

    @staticmethod
    def _run_extra_tasks(tasks):
        """Start every task, then wait for all. Returns failed collections."""
        tm = JavaDocLoaderUtils.doc_loading_tm
        failed, started = list(), list()
        for task in tasks:
            result, _ = task.create_doc_load_task()
            if not result:
                failed.append(task.collection)
                continue
            tm.add_new_task(task)
            started.append(task)
        for task in started:
            if not tm.get_task_result(task):
                failed.append(task.collection)
        return failed

    def create_sdk_client_pool(self, cluster, buckets, req_clients_per_bucket=1):
        for bucket in buckets:
            # self.log.info("Using SDK endpoint %s" % cluster.master.ip)
            # SDKClientPool.create_clients_in_pool(
            #     self.cluster.master, self.cluster.master.rest_username,
            #     self.cluster.master.rest_password, buckets, req_clients_per_bucket)
            # cluster.sdk_client_pool.create_clients(
            #     bucket.name, server, req_clients_per_bucket)
            # bucket.clients = cluster.sdk_client_pool.clients.get(bucket.name).get("idle_clients")
            bucket.clients = [SDKClient(cluster, bucket) for _ in range(req_clients_per_bucket)]
        self.sleep(1, "Wait for SDK client pool to warmup")

    def stop_purger(self, tombstone_purge_age=60):
        """
        1. Disable ts purger
        2. Create fts indexes (to create metakv, ns_config entries)
        3. Delete fts indexes
        4. Grep ns_config for '_deleted' to get total deleted keys count
        5. enable ts purger and age = 1 mins
        6. Sleep for 2 minutes
        7. Grep for debug.log and check for latest tombstones purged count
        8. Validate step4 count matches step 7 count for all nodes
        """
        self.rest.update_tombstone_purge_age_for_removal(tombstone_purge_age)
        self.rest.disable_tombstone_purger()

    def get_bucket_dgm(self, cluster, bucket):
        self.rest_client = BucketHelper(cluster.master)
        dgm = self.rest_client.fetch_bucket_stats(
            bucket.name)["op"]["samples"]["vb_active_resident_items_ratio"][-1]
        self.log.info("Active Resident Threshold of {0} is {1}".format(
            bucket.name, dgm))
        return dgm

    def _induce_error(self, error_condition, nodes=[]):
        nodes = nodes or [self.cluster.master]
        for node in nodes:
            if error_condition == "stop_server":
                self.cluster_util.stop_server(node)
            elif error_condition == "enable_firewall":
                self.cluster_util.start_firewall_on_node(node)
            elif error_condition == "kill_memcached":
                shell = RemoteMachineShellConnection(node)
                shell.kill_memcached()
                shell.disconnect()
            elif error_condition == "kill_indexer":
                shell = RemoteMachineShellConnection(node)
                shell.kill_process("indexer", "indexer")
                shell.disconnect()
            elif error_condition == "reboot_server":
                shell = RemoteMachineShellConnection(node)
                shell.reboot_node()
            elif error_condition == "kill_erlang":
                shell = RemoteMachineShellConnection(node)
                shell.kill_erlang()
                shell.disconnect()
            else:
                self.fail("Invalid error induce option")

    def _recover_from_error(self, error_condition):
        for node in self.cluster.nodes_in_cluster:
            if error_condition == "stop_server" or error_condition == "kill_erlang":
                self.cluster_util.start_server(node)
            elif error_condition == "enable_firewall":
                self.cluster_util.stop_firewall_on_node(node)
        if error_condition == "kill_memcached":
            for node in self.cluster.kv_nodes + [self.cluster.master]:
                self.check_warmup_complete(node)
                result = self.cluster_util.wait_for_ns_servers_or_assert([node],
                                                                         wait_time=1200)
                self.assertTrue(result, "Server warmup failed")
        elif error_condition == "kill_indexer":
            self.recover_indexer()

    def rebalance(self, nodes_in=0, nodes_out=0, services=[],
                  retry_get_process_num=3000):
        self.servs_in = list()
        self.nodes_cluster = self.cluster.nodes_in_cluster[:]
        self.nodes_cluster.remove(self.cluster.master)
        self.servs_out = list()
        services = services or ["kv"]
        print("KV nodes in cluster: %s" % [server.ip for server in self.cluster.kv_nodes])
        print("CBAS nodes in cluster: %s" % [server.ip for server in self.cluster.cbas_nodes])
        print("INDEX nodes in cluster: %s" % [server.ip for server in self.cluster.index_nodes])
        print("FTS nodes in cluster: %s" % [server.ip for server in self.cluster.fts_nodes])
        print("QUERY nodes in cluster: %s" % [server.ip for server in self.cluster.query_nodes])
        print("EVENTING nodes in cluster: %s" % [server.ip for server in self.cluster.eventing_nodes])
        print("AVAILABLE nodes for cluster: %s" % [server.ip for server in self.available_servers])
        if nodes_out:
            if "cbas" in services:
                servers = random.sample(self.cluster.cbas_nodes, nodes_out)
                self.servs_out.extend(servers)
            if "index" in services:
                servers = random.sample(self.cluster.index_nodes, nodes_out)
                self.servs_out.extend(servers)
            if "fts" in services:
                servers = random.sample(self.cluster.fts_nodes, nodes_out)
                self.servs_out.extend(servers)
            if "query" in services:
                servers = random.sample(self.cluster.query_nodes, nodes_out)
                self.servs_out.extend(servers)
            if "eventing" in services:
                servers = random.sample(self.cluster.eventing_nodes, nodes_out)
                self.servs_out.extend(servers)
            if "kv" in services:
                nodes = [node for node in self.cluster.kv_nodes if node.ip != self.cluster.master.ip]
                servers = random.sample(nodes, nodes_out)
                self.servs_out.extend(servers)

        if nodes_in:
            candidates = [s for s in self.available_servers
                          if s.ip != self.cluster.master.ip]
            if "cbas" in services:
                servers = random.sample(candidates, nodes_in)
                self.servs_in.extend(servers)
                self.available_servers = [servs for servs in self.available_servers
                                          if servs not in servers]
                candidates = [s for s in self.available_servers
                              if s.ip != self.cluster.master.ip]
            if "index" in services:
                servers = random.sample(candidates, nodes_in)
                self.servs_in.extend(servers)
                self.available_servers = [servs for servs in self.available_servers
                                          if servs not in servers]
                candidates = [s for s in self.available_servers
                              if s.ip != self.cluster.master.ip]
            if "fts" in services:
                servers = random.sample(candidates, nodes_in)
                self.servs_in.extend(servers)
                self.available_servers = [servs for servs in self.available_servers
                                          if servs not in servers]
                candidates = [s for s in self.available_servers
                              if s.ip != self.cluster.master.ip]
            if "query" in services:
                servers = random.sample(candidates, nodes_in)
                self.servs_in.extend(servers)
                self.available_servers = [servs for servs in self.available_servers
                                          if servs not in servers]
                candidates = [s for s in self.available_servers
                              if s.ip != self.cluster.master.ip]
            if "eventing" in services:
                servers = random.sample(candidates, nodes_in)
                self.servs_in.extend(servers)
                self.available_servers = [servs for servs in self.available_servers
                                          if servs not in servers]
                candidates = [s for s in self.available_servers
                              if s.ip != self.cluster.master.ip]
            if "kv" in services:
                servers = random.sample(candidates, nodes_in)
                self.servs_in.extend(servers)
                self.available_servers = [servs for servs in self.available_servers
                                          if servs not in servers]
        if "index" in services:
            services=["index,n1ql"] * len(services)

        print("Servers coming in : %s with services: %s" % ([server.ip for server in self.servs_in], services))
        print("Servers going out : %s" % ([server.ip for server in self.servs_out]))
        self.available_servers.extend(self.servs_out)
        print("NEW AVAILABLE nodes for cluster: %s" % ([server.ip for server in self.available_servers]))
        if nodes_in == nodes_out:
            self.vbucket_check = False

        rebalance_task = self.task.async_rebalance(
            self.cluster, self.servs_in, self.servs_out,
            services=services,
            check_vbucket_shuffling=self.vbucket_check,
            retry_get_process_num=retry_get_process_num,
            validate_bucket_ranking=False)

        return rebalance_task

    def get_gdb(self):
        for node in self.cluster.kv_nodes:
            gdb_shell = RemoteMachineShellConnection(node)
            gdb_out = gdb_shell.execute_command('gdb -p `(pidof memcached)` -ex "thread apply all bt" -ex detach -ex quit')[0]
            print (node.ip)
            print (gdb_out)
            gdb_shell.disconnect()

    def data_validation(self, cluster, skip_default=True):
        pc = min(self.process_concurrency, 20)
        if self._data_validation:
            self.log.info("Validating Active/Replica Docs")
            cmd = dict()
            self.ops_rate = self.input.param("ops_rate", 2000)
            self.loader_map = dict()
            for bucket in cluster.buckets:
                for scope in bucket.scopes.keys():
                    if scope == CbServer.system_scope:
                            continue
                    for i, collection in enumerate(bucket.scopes[scope].collections.keys()):
                        workloads = bucket.loadDefn.get("collections_defn", [bucket.loadDefn])
                        valType = workloads[i % len(workloads)]["valType"]
                        if collection == "_default" and scope == "_default" and skip_default:
                            continue
                        for op_type in bucket.loadDefn.get("load_type"):
                            cmd.update({"deleted": False})
                            hm = dict()
                            if op_type == "create":
                                hm.putAll({"read_s": bucket.create_start,
                                           "read_e": bucket.create_end})
                            elif op_type == "update":
                                hm.putAll({"read_s": bucket.update_start,
                                           "read_e": bucket.update_end})
                            elif op_type == "delete":
                                hm.putAll({"read_s": bucket.delete_start,
                                           "read_e": bucket.delete_end})
                                cmd.update({"deleted": True})
                            elif op_type == "expiry":
                                hm.putAll({"read_s": bucket.expire_start,
                                           "read_e": bucket.expire_end})
                                cmd.update({"deleted": True})
                            else:
                                continue
                            ws = dict({"keyPrefix": self.key,
                                                  "keySize": self.key_size,
                                                  "docSize": bucket.loadDefn.get("doc_size"),
                                                  "cr": 0,
                                                  "rd": 100,
                                                  "up": 0,
                                                  "dl": 0,
                                                  "ex": 0,
                                                  "workers": pc,
                                                  "ops": bucket.original_ops,
                                                  "loadType": None,
                                                  "keyType": self.key_type,
                                                  "valueType": valType,
                                                  "validate": True,
                                                  "gtm": False,
                                                  "deleted": False,
                                                  "mutated": 0})
                            ws.update(hm)
                            self.loader_map.update({bucket.name+scope+collection+op_type: ws})

            tasks = list()
            i = pc
            while i > 0:
                for bucket in cluster.buckets:
                    for scope in bucket.scopes.keys():
                        if scope == CbServer.system_scope:
                            continue
                        for collection in bucket.scopes[scope].collections.keys():
                            if collection == "_default" and scope == "_default" and skip_default:
                                continue
                            for op_type in bucket.loadDefn.get("load_type"):
                                if op_type not in ["create", "update", "delete", "expiry"]:
                                    continue
                                # # client = NewSDKClient(master, bucket.name, scope, collection)
                                # # client.initialiseSDK()
                                # # self.sleep(1)
                                # taskName = "Validate_%s_%s_%s_%s_%s_%s" % (bucket.name, scope, collection, op_type, str(i), time.time())
                                # task = WorkLoadGenerate(taskName, self.loader_map[bucket.name+scope+collection+op_type],
                                #                         cluster.sdk_client_pool, "NONE",
                                #                         self.maxttl, self.time_unit,
                                #                         self.track_failures, 0)
                                # task.set_collection_for_load(bucket.name, scope, collection)
                                # tasks.append(task)
                                # self.doc_loading_tm.submit(task)
                                i -= 1
            return tasks

    def print_crud_stats(self, buckets):
        self.table = TableView(self.log.info)
        self.table.set_headers(["Initial Items",
                                "Current Items",
                                "Items Updated",
                                "Items Created",
                                "Items Deleted",
                                "Items Expired"])
        for bucket in buckets:
            self.table.add_row([
                str(bucket.initial_items),
                str(bucket.final_items),
                str(abs(bucket.update_start)) + "-" + str(abs(bucket.update_end)),
                str(abs(bucket.create_start)) + "-" + str(abs(bucket.create_end)),
                str(abs(bucket.delete_start)) + "-" + str(abs(bucket.delete_end)),
                str(abs(bucket.expire_start)) + "-" + str(abs(bucket.expire_end))
                ])
        self.table.display("Docs statistics")

    def get_magma_disk_usage(self, bucket=None):
        if bucket is None:
            bucket = self.bucket
        servers = self.cluster.nodes_in_cluster
        kvstore = 0
        wal = 0
        keyTree = 0
        seqTree = 0
        data_files = 0

        for server in servers:
            shell = RemoteMachineShellConnection(server)
            bucket_path = os.path.join(RestConnection(server).get_data_path(),bucket.uuid)
            kvstore += int(shell.execute_command("du -cm %s | tail -1 | awk '{print $1}'\
            " % os.path.join(bucket_path, "magma.*/kv*"))[0][0].split('\n')[0])
            wal += int(shell.execute_command("du -cm %s | tail -1 | awk '{print $1}'\
            " % os.path.join(bucket_path, "magma.*/wal"))[0][0].split('\n')[0])
            keyTree += int(shell.execute_command("du -cm %s | tail -1 | awk '{print $1}'\
            " % os.path.join(bucket_path, "magma.*/kv*/rev*/key*"))[0][0].split('\n')[0])
            seqTree += int(shell.execute_command("du -cm %s | tail -1 | awk '{print $1}'\
            " % os.path.join(bucket_path, "magma.*/kv*/rev*/seq*"))[0][0].split('\n')[0])

            cmd = 'find ' + bucket_path + '/magma*/ -maxdepth 1 -type d \
            -print0 | while read -d "" -r dir; do files=("$dir"/*/*/*); \
            printf "%d,%s\n" "${#files[@]}" "$dir"; done'
            data_files = shell.execute_command(cmd)[0]
            for files in data_files:
                if "kvstore" in files and int(files.split(",")[0]) >= 300:
                    self.log.warn("Number of files in {}--{} is {}".format(
                        server.ip, files.split(",")[1].rstrip(), files.split(",")[0]))
            shell.disconnect()
        self.log.debug("Total Disk usage for kvstore is {}MB".format(kvstore))
        self.log.debug("Total Disk usage for wal is {}MB".format(wal))
        self.log.debug("Total Disk usage for keyTree is {}MB".format(keyTree))
        self.log.debug("Total Disk usage for seqTree is {}MB".format(seqTree))
        return kvstore, wal, keyTree, seqTree

    def print_stats_loop(self, cluster, step=300):
        while not self.stop_run:
            try:
                self.print_stats(cluster)
            except:
                pass
            time.sleep(step)

    def print_stats(self, cluster):
        self.bucket_util.print_bucket_stats(cluster)
        self.cluster_util.print_cluster_stats(cluster)
        if self.val_type != "siftBigANN":
            self.print_crud_stats(cluster.buckets)
        for bucket in cluster.buckets:
            self.get_bucket_dgm(cluster, bucket)
            if bucket.storageBackend == Bucket.StorageBackend.magma and \
                cluster.type == "default":
                    self.get_magma_disk_usage(bucket)
                    # self.check_fragmentation_using_magma_stats(bucket)
                    self.check_fragmentation_using_kv_stats(bucket)

    def PrintStep(self, msg=None):
        print("\n")
        print("\t" + "#" * 60)
        print("\t" + "#")
        print("\t" + "#  %s" % msg)
        print("\t" + "#")
        print("\t" + "#" * 60)
        print("\n")

    def check_fragmentation_using_kv_stats(self, bucket, servers=None):
        result = dict()
        if servers is None:
            servers = self.cluster.kv_nodes + [self.cluster.master]
        if type(servers) is not list:
            servers = [servers]
        for server in servers:
            frag_val = self.bucket_util.get_fragmentation_kv(
                self.cluster, bucket, server)
            self.log.debug("Current Fragmentation for node {} is {} \
            ".format(server.ip, frag_val))
            result.update({server.ip: frag_val})
        self.log.info("KV stats fragmentation values {}".format(result))

    def dump_magma_stats(self, server, bucket, shard, kvstore):
        if bucket.storageBackend != Bucket.StorageBackend.magma \
            or self.cluster.type != "default":
            return
        shell = RemoteMachineShellConnection(server)
        data_path = RestConnection(server).get_data_path()
        while not self.stop_stats:
            for bucket in self.cluster.buckets:
                self.log.info(self.get_magma_stats(bucket, server)[server.ip]["rw_0:magma"])
                self.dump_seq_index(shell, data_path, bucket.uuid, shard, kvstore)
            self.sleep(600)
        shell.disconnect()

    def dump_seq_index(self, shell, data_path, bucket, shard, kvstore):
        magma_path = os.path.join(data_path, bucket, "magma.{}")
        magma = magma_path.format(shard)
        cmd = '/opt/couchbase/bin/magma_dump {}'.format(magma)
        cmd += ' --kvstore {} --tree seq'.format(kvstore)
        result = shell.execute_command(cmd)[0]
        self.log.info("Seq Tree for {}:{}:{}:{}: \n{}".format(shell.ip, bucket, shard, kvstore, result))

    def check_fragmentation_using_magma_stats(self, bucket, servers=None):
        result = dict()
        stats = list()
        if servers is None:
            servers = self.cluster.kv_nodes + [self.cluster.master]
        if type(servers) is not list:
            servers = [servers]
        for server in servers:
            fragmentation_values = list()
            shell = RemoteMachineShellConnection(server)
            output = shell.execute_command(
                    "lscpu | grep 'CPU(s)' | head -1 | awk '{print $2}'"
                    )[0][0].split('\n')[0]
            shell.disconnect()
            self.log.debug("machine: {} - core(s): {}".format(server.ip,
                                                              output))
            for i in range(min(int(output), 64)):
                grep_field = "rw_{}:magma".format(i)
                _res = self.get_magma_stats(bucket, server)
                fragmentation_values.append(json.loads(_res[server.ip][grep_field])["Fragmentation"])
                stats.append(_res)
            result.update({server.ip: fragmentation_values})
        res = list()
        for value in result.values():
            res.append(max(value))
        if max(res) < float(self.fragmentation)/100:
            self.log.info("magma stats fragmentation result {} \
            ".format(result))
            return True
        self.log.info("magma stats fragmentation result {} \
        ".format(result))
        return False

    def get_magma_stats(self, bucket, server=None):
        magma_stats_for_all_servers = dict()
        cbstat_obj = Cbstats(server)
        result = cbstat_obj.magma_stats(bucket.name)
        cbstat_obj.disconnect()
        magma_stats_for_all_servers[server.ip] = result
        return magma_stats_for_all_servers

    def pause_rebalance(self):
        rest = RestConnection(self.cluster.master)
        i = 1
        self.sleep(10, "Let the rebalance begin!")
        expected_progress = 20
        while expected_progress < 100:
            expected_progress = 20 * i
            reached = self.cluster_util.rebalance_reached(
                self.cluster, expected_progress)
            self.assertTrue(reached, "Rebalance failed or did not reach {0}%"
                            .format(expected_progress))
            if not self.cluster_util.is_cluster_rebalanced(rest):
                self.log.info("Stop the rebalance")
                stopped = rest.stop_rebalance(wait_timeout=self.wait_timeout / 3)
                self.assertTrue(stopped, msg="Unable to stop rebalance")
                rebalance_task = self.task.async_rebalance(self.cluster,[], [],
                                                           retry_get_process_num=3000)
                self.sleep(10, "Rebalance % ={}. Let the rebalance begin!".
                           format(expected_progress))
            i += 1
        return rebalance_task

    def abort_rebalance(self, rebalance, error_type="kill_memcached", nodes=None):
        self.sleep(30, "Let the rebalance begin!")
        nodes = nodes or self.cluster.nodes_in_cluster
        rest = RestConnection(self.cluster.master)
        i = 1
        expected_progress = 20
        rebalance_task = rebalance
        while expected_progress < 80:
            expected_progress = 20 * i
            reached = self.cluster_util.rebalance_reached(
                self.cluster, expected_progress, wait_step=10, num_retry=3600)
            self.assertTrue(reached, "Rebalance failed or did not reach {0}%"
                            .format(expected_progress))

            if not self.cluster_util.is_cluster_rebalanced(rest):
                self.log.info("Abort rebalance")
                self._induce_error(error_type, nodes)
                result = self.check_coredump_exist(nodes)
                if result:
                    self.task_manager.abort_all_tasks()
                    self.doc_loading_tm.abortAllTasks()
                    self.assertFalse(
                        result,
                        "CRASH | CRITICAL | WARN messages found in cb_logs")
                self.sleep(60, "Sleep after error introduction")
                self._recover_from_error(error_type)
                result = self.check_coredump_exist(nodes)
                if result:
                    self.task_manager.abort_all_tasks()
                    self.doc_loading_tm.abortAllTasks()
                    self.assertFalse(
                        result,
                        "CRASH | CRITICAL | WARN messages found in cb_logs")
                try:
                    self.task_manager.get_task_result(rebalance_task)
                except RebalanceFailedException:
                    pass
                if rebalance_task.result:
                    self.log.error("Rebalance passed/finished which is not expected")
                    self.log.info("Rebalance % expected but rebalance finished = {}".
                                  format(expected_progress))
                    return None
                else:
                    self.log.info("Restarting Rebalance after killing at {}".
                                  format(expected_progress))
                    rebalance_task = self.task.async_rebalance(
                        self.cluster, [], self.servs_out,
                        retry_get_process_num=3000)
                    self.sleep(120, "Let the rebalance begin after abort")
                    self.log.info("Rebalance % = {}".
                                  format(rest._rebalance_progress()))
            i += 1
        return rebalance_task

    def crash_indexer(self, nodes=None, num_kills=1, graceful=False):
        self.crash_count = 0
        if not nodes:
            nodes = self.cluster.index_nodes

        while self.crash_count < self.crashes:
            sleep = random.randint(60, 120)
            self.sleep(sleep,
                       "Iteration:{} waiting to kill memc on all nodes".
                       format(self.crash_count))
            self.kill_services(num_kills=num_kills,
                               graceful=graceful, wait=True,
                               services=["kv"])
            self.check_index_pending_mutations(self.cluster)
            self.kill_services(nodes, num_kills=num_kills,
                               graceful=graceful, wait=True,
                               services=["indexer"])
            self.recover_indexer()
            self.check_index_pending_mutations(self.cluster)
            self.crash_count += 1
        self.sleep(300)

    def recover_indexer(self):
        for bucket in self.cluster.buckets:
            d = defaultdict(list)
            for key, val in bucket.indexes.items():
                _, _, _, _, c = val
                d[c].append(key)
            rest = GsiHelper(self.cluster.master, self.log)
            status = False
            for collection in sorted(d.keys()):
                for index_name in sorted(d.get(collection)):
                    status = rest.polling_create_index_status(
                        bucket, index_name, 1200, fail_on_warmup=False)
                    print("index: {}, status: {}".format(index_name, status))
                    if status is True:
                        self.log.info("2i index is ready: {}".format(index_name))

    def crash_memcached(self, nodes=None, num_kills=1, graceful=False):
        self.stop_crash = False
        self.crash_count = 0
        if not nodes:
            nodes = self.cluster.kv_nodes

        while not self.stop_crash:
            sleep = random.randint(60, 120)
            self.sleep(sleep,
                       "Iteration:{} waiting to kill memc on all nodes".
                       format(self.crash_count))
            self.kill_services(nodes, num_kills=num_kills,
                               graceful=graceful, wait=True)
            self.crash_count += 1
            if self.crash_count > self.crashes:
                self.stop_crash = True
        self.sleep(300)

    def kill_services(self, servers=None, num_kills=1,
                      graceful=False, wait=True, services=["kv"]):
        """
        Kill the given `services` on each of `servers`.

        Despite the historical name, this is not memcached-only: "kv" kills
        memcached and "indexer" kills the indexer process, and `graceful`
        restarts couchbase-server outright.
        """
        if not servers:
            servers = self.cluster.kv_nodes

        for server in servers:
            for _ in range(num_kills):
                if num_kills > 1:
                    self.sleep(2, "Sleep for 2 seconds b/w cont memc kill on same node.")
                shell = RemoteMachineShellConnection(server)
                if graceful:
                    shell.restart_couchbase()
                if "kv" in services:
                    self.log.info("Killing memcached on %s" % server.ip)
                    shell.kill_memcached()
                if "indexer" in services:
                    self.log.info("Killing indexer on %s" % server.ip)
                    shell.kill_process("indexer", "indexer")
                shell.disconnect()
            self.sleep(5, "Sleep for 5 seconds before killing memc on next node.")

        result = self.check_coredump_exist(servers)
        if result:
            self.stop_crash = True
            self.task_manager.abort_all_tasks()
            self.doc_loading_tm.abortAllTasks()
            self.assertFalse(
                result,
                "CRASH | CRITICAL | WARN messages found in cb_logs")

        if wait and "kv" in services:
            for server in servers:
                self.check_warmup_complete(server)

    def check_warmup_complete(self, server):
        for bucket in self.cluster.buckets:
            start_time = time.time()
            result = self.bucket_util._wait_warmup_completed(
                self.cluster.buckets[0],
                servers=[server],
                wait_time=self.wait_timeout * 20)
            if not result:
                self.stop_crash = True
                self.task_manager.abort_all_tasks()
                self.doc_loading_tm.abortAllTasks()
                self.assertTrue(result, "Warm-up failed in %s seconds"
                                % (self.wait_timeout * 20))
            else:
                self.log.info("Bucket:%s warm-up completed in %s." %
                              (bucket.name, str(time.time() - start_time)))

    def restart_query_load(self, cluster, num=10):
        self.log.info("Changing query load by: {}".format(num))
        for ql in self.ql:
            ql.stop_query_load()
        for ql in self.ftsQL:
            ql.stop_query_load()
        for ql in self.cbasQL:
            ql.stop_query_load()
        self.sleep(10)
        for bucket in cluster.buckets:
            services = self.input.param("services", "data")
            if (cluster.index_nodes or "index" in services) and bucket.loadDefn.get("2iQPS", 0) > 0:
                bucket.loadDefn["2iQPS"] = bucket.loadDefn["2iQPS"] + num
                ql = [ql for ql in self.ql if ql.bucket == bucket][0]
                ql.start_query_load()
            if (cluster.fts_nodes or "search" in services) and bucket.loadDefn.get("ftsQPS", 0) > 0:
                bucket.loadDefn["ftsQPS"] = bucket.loadDefn["ftsQPS"] + num
                ql = [ql for ql in self.ftsQL if ql.bucket == bucket][0]
                ql.start_query_load()
            if (cluster.cbas_nodes or "analytics" in services) and bucket.loadDefn.get("cbasQPS", 0) > 0:
                bucket.loadDefn["cbasQPS"] = bucket.loadDefn["cbasQPS"] + num
                ql = [ql for ql in self.cbasQL if ql.bucket == bucket][0]
                ql.start_query_load()

    # ------------------------------------------------------------------
    # Workload pause / resume
    #
    # A few steps -- flush + restore above all -- need the dataset to hold
    # still: an item count taken while the mutation thread is writing is a
    # moving target, and every query issued against a bucket that has just
    # been emptied is a spurious failure that buries the real ones.
    #
    # These helpers *park* both workloads rather than tearing them down, so
    # the run resumes with the same loader ranges, the same query-load
    # objects and the same accumulated stats. The data side is a two-event
    # handshake with one owner each: the controller owns
    # `_workload_may_run` (cleared to pause, set to resume) and clears
    # `_data_workload_parked` before each pause; the mutation thread only
    # ever sets the ack. That split means neither side can observe a stale
    # ack from a previous pause.
    #
    # `_workload_may_run` is deliberately phrased as "may run" rather than
    # "is paused" so the parked thread can block on Event.wait() and be
    # released the instant resume is called, instead of sleeping out a poll
    # interval first.
    # ------------------------------------------------------------------

    # Upper bound on how long the parked thread waits before re-checking
    # `self.mutations`; resume itself is immediate via the event. Keeps
    # tearDown from waiting on a thread parked at the barrier.
    WORKLOAD_BARRIER_POLL = 1
    # How often the controller re-signals in-flight loader tasks while it
    # waits for the ack. Larger, because each sweep is a REST round-trip
    # per task_id.
    WORKLOAD_PAUSE_POLL = 10
    # Query worker threads are named by the loaders in n1ql/cbas/fts.py.
    QUERY_THREAD_PREFIX = "query_thread_"

    def init_workload_controls(self):
        """
        Create the pause/resume handshake state. Call once from setUp, before
        any workload thread can exist.
        """
        self._workload_may_run = threading.Event()
        self._workload_may_run.set()
        self._data_workload_parked = threading.Event()
        # Query loads that were serving traffic when we paused, so resume
        # restarts exactly those and not, say, one that a previous step had
        # deliberately left stopped.
        self._resumable_query_loads = list()

    def wait_if_workload_paused(self):
        """
        Barrier for the data-workload thread. Call at the top of every
        mutation iteration, before any range bookkeeping is advanced.

        Parking here rather than between generate_docs() and perform_load()
        is deliberate: the doc ranges are whole-iteration state, so pausing
        at the loop boundary leaves them consistent and the next wave picks
        up exactly where the previous one stopped.

        Re-sets the ack on every wake so that a pause issued immediately
        after a resume -- before this thread has left the barrier -- is still
        acknowledged.
        """
        if self._workload_may_run.is_set():
            return
        self.log.info("Data workload: parking at pause barrier")
        while not self._workload_may_run.is_set() and self.mutations:
            self._data_workload_parked.set()
            # Returns as soon as resume sets the event; the timeout only
            # bounds how often `self.mutations` is re-read.
            self._workload_may_run.wait(timeout=self.WORKLOAD_BARRIER_POLL)
        self.log.info("Data workload: leaving pause barrier")

    def _stop_loader_tasks(self, tasks):
        """
        Ask Sirius to stop the given doc-loading tasks; returns the number
        signalled.

        Calls SiriusCouchbaseLoader.end_task() directly rather than going
        through TaskManager.stop_task(): a loader whose create_doc_load_task()
        failed carries an empty task_ids list, for which end_task() returns a
        None response that TaskManager.stop_task() then subscripts.

        /stop_task is idempotent on the Java side (an already-completed task
        reports status=true), so this is safe to call repeatedly on the same
        task while waiting for the mutation thread to notice the pause.
        """
        stopped = 0
        for task in tasks:
            task_ids = getattr(task, "task_ids", None)
            if not task_ids:
                continue
            try:
                okay, response = task.end_task()
                if okay:
                    stopped += 1
                else:
                    self.log.warning("stop_task failed for %s: %s"
                                     % (task_ids, response))
            except Exception as e:
                self.log.warning("Exception while stopping loader task %s: %s"
                                 % (task_ids, e))
        return stopped

    def pause_data_workload(self, timeout=1800):
        """
        Park the mutation thread and stop whatever it currently has in flight.

        Returns True once the thread has acknowledged (or if no mutation
        thread is running), False if it was still busy when `timeout` expired
        -- the caller decides whether that is fatal.

        The in-flight tasks are signalled repeatedly rather than once: the
        thread may have been a statement past the barrier when the request
        landed, in which case it submits one more full wave that also has to
        be cut short. Stopped tasks make the thread's get_task_result() return
        promptly, at the cost of a benign "Failure during get_task_result"
        line in the log.
        """
        self._data_workload_parked.clear()
        self._workload_may_run.clear()

        mutation_th = getattr(self, "mutation_th", None)
        if mutation_th is None or not mutation_th.is_alive() \
                or not self.mutations:
            self.log.info("Data workload: no mutation thread running, "
                          "nothing to pause")
            return True

        self.log.info("Data workload: pause requested, waiting for the "
                      "current wave to wind down")
        deadline = time.time() + timeout
        parked = False
        while not parked and time.time() < deadline:
            # `or []` because perform_load() returns False, not a list, when
            # a loader task could not be created.
            self._stop_loader_tasks(list(self.loader_tasks or []))
            parked = self._data_workload_parked.wait(
                timeout=self.WORKLOAD_PAUSE_POLL)

        if not parked:
            self.log.critical(
                "Data workload did not park within %ss; continuing with it "
                "still running" % timeout)
            return False

        # Sweep once more for anything submitted between the last sweep and
        # the thread reaching the barrier.
        self._stop_loader_tasks(list(self.loader_tasks or []))
        self.log.info("Data workload: paused")
        return True

    def resume_data_workload(self):
        """
        Release the barrier. The mutation thread resumes at the top of its
        loop, so the next wave continues from the ranges the paused iteration
        left behind -- no range is replayed or skipped.
        """
        self._workload_may_run.set()
        self.log.info("Data workload: resume signalled")

    def _live_query_threads(self):
        return [th for th in threading.enumerate()
                if th.is_alive() and th.name.startswith(
                    self.QUERY_THREAD_PREFIX)]

    def _wait_for_query_threads_to_exit(self, timeout=600):
        """
        Wait for the query worker threads to actually die after stop_run was
        set.

        This matters for correctness, not tidiness: start_query_load() spawns
        a fresh set of workers, so resuming while stragglers are still looping
        on `while not self.stop_run` would permanently inflate the query
        concurrency once stop_run flips back to False.

        The loaders keep no handle on their threads, so identify them by the
        name every loader gives its workers.
        """
        deadline = time.time() + timeout
        live = self._live_query_threads()
        while live and time.time() < deadline:
            self.log.debug("Waiting for %s query thread(s) to exit"
                           % len(live))
            time.sleep(5)
            live = self._live_query_threads()
        if live:
            self.log.critical(
                "%s query thread(s) still alive after %ss: %s. Resuming "
                "anyway; query concurrency may exceed the configured QPS."
                % (len(live), timeout, [th.name for th in live]))
            return False
        return True

    def pause_query_workload(self, timeout=600):
        """
        Stop every query load that is currently serving traffic and wait for
        its worker threads to exit. Records which ones were running so
        resume_query_workload() restarts exactly that set.
        """
        self._resumable_query_loads = [
            ql for ql in (self.ql + self.ftsQL + self.cbasQL)
            if not ql.stop_run]
        if not self._resumable_query_loads:
            self.log.info("Query workload: nothing running, nothing to pause")
            return True

        self.log.info("Query workload: stopping %s query load(s)"
                      % len(self._resumable_query_loads))
        for ql in self._resumable_query_loads:
            ql.stop_query_load()
        drained = self._wait_for_query_threads_to_exit(timeout=timeout)
        self.log.info("Query workload: paused")
        return drained

    def resume_query_workload(self):
        """
        Restart the query loads recorded by pause_query_workload().

        QueryLoad.start_query_load() re-initialises query_stats, which would
        reset the per-query latency/count tables printed by
        monitor_query_status() every time a restore runs. Carry the previous
        dict over so those tables stay cumulative for the whole run. The
        other two loaders do not touch their stats on start, so re-assigning
        the same object back is a no-op for them.
        """
        for ql in self._resumable_query_loads:
            query_stats = getattr(ql, "query_stats", None)
            ql.start_query_load()
            if query_stats is not None:
                ql.query_stats = query_stats
        self.log.info("Query workload: resumed %s query load(s)"
                      % len(self._resumable_query_loads))
        self._resumable_query_loads = list()

    def pause_workloads(self, data_timeout=1800, query_timeout=600):
        """
        Quiesce the cluster: no doc loading, no queries.

        Queries stop first so the KV/GSI capacity they were consuming is
        available to the doc-load drain and the index catch-up that
        pause_data_workload() then waits on.
        """
        self.PrintStep("Pausing data and query workloads")
        query_ok = self.pause_query_workload(timeout=query_timeout)
        data_ok = self.pause_data_workload(timeout=data_timeout)
        return data_ok and query_ok

    def resume_workloads(self):
        """
        Bring both workloads back, in the reverse order of pause_workloads():
        doc loading first, so the queries restarted after it find an index
        that is already being fed again.
        """
        self.PrintStep("Resuming data and query workloads")
        self.resume_data_workload()
        self.resume_query_workload()

    # ------------------------------------------------------------------
    # Backup / restore driven from inside a running volume test
    # ------------------------------------------------------------------

    def run_backup_restore(self):
        """
        Flush the buckets and restore them, using whichever backup mechanism
        the run was configured with. A no-op when neither backup param is set.

        Named `run_backup_restore` rather than `restore_from_backup` because
        hostedHospital.Murphy defines a same-named method with different
        semantics; keeping them distinct avoids an inherited/overridden trap
        for anything that ends up mixing the two hierarchies.

        Expects the workloads to already be quiesced -- see
        restore_with_workloads_paused(), which is what callers should use.

        cbbackupmgr (cont_bkp_test is None):
            backup -> merge -> capture item count -> flush -> restore ->
            monitor
        continuous backup / PITR:
            disable cont-backup -> flush -> restore every recorded timestamp
            in order -> monitor -> re-enable cont-backup
        """
        if self.drBackup is None:
            self.log.info("No backup configured for this run; skipping restore")
            return

        if self.cont_bkp_test is None:
            self._restore_using_cbbackupmgr()
        else:
            self._restore_using_continuous_backup()

    def _restore_using_cbbackupmgr(self):
        bucket = self.cluster.buckets[0]

        output, error = self.drBackup.backup(
            self.backup_archive, self.backup_repo,
            cluster_host=self.backup_cluster_host)
        self.log.info(f"Backup Output: {output}\n\n Backup Error: {error}")

        # merge_all_backups() raises for an object-store archive, which
        # cbbackupmgr cannot merge. Skipping the merge still leaves a
        # restorable repo, so degrade rather than fail the run here.
        if self.drBackup.cloud_provider is None:
            output, error = self.drBackup.merge_all_backups(
                archive=self.backup_archive, repo=self.backup_repo)
            self.log.info(f"Merge Output: {output}\n\n Merge Error: {error}")
        else:
            self.log.info("Skipping merge: cbbackupmgr cannot merge an "
                          "object-store archive (%s)"
                          % type(self.drBackup.cloud_provider).__name__)

        # Safe to trust this count only because the workloads are paused.
        items = self.bucket_util.get_buckets_item_count(self.cluster,
                                                        bucket.name)
        self.log.info("Item count in %s before flush: %s"
                      % (bucket.name, items))
        self.bucket_util.flush_all_buckets(self.cluster)

        output, error = self.drBackup.restore(
            self.backup_archive, self.backup_repo,
            cluster_host=self.backup_cluster_host, threads=60)
        self.log.info(f"Restore Output: {output}\n\n Restore Error: {error}")

        result = self.drBackup.monitor_restore(
            self.bucket_util, self.cluster, bucket.name, items,
            timeout=self.restore_timeout)
        self.assertTrue(result,
                        "Restore failed: %s did not reach %s items in %ss"
                        % (bucket.name, items, self.restore_timeout))

    def _restore_using_continuous_backup(self):
        if self.drContBackup is None:
            self.log.critical("cont_bkp_test is set but drContBackup was "
                              "never built; skipping PITR restore")
            return

        bucket = self.cluster.buckets[0]
        # Every recorded timestamp, every time: the flush below empties the
        # bucket, so each restore replays from a clean slate and there is
        # nothing to be gained by skipping the earlier ones.
        timestamps = sorted(self.continuous_backup_timestamps,
                            key=lambda x: x[0])
        if not timestamps:
            self.log.warning("No continuous-backup timestamps recorded; "
                             "skipping PITR restore")
            return

        # Disable continuous backup before the flush, so neither the deletes
        # the flush generates nor the writes the restores replay end up in
        # the backup location.
        self.toggle_continuous_backup(bucket, enable=False)
        self.bucket_util.flush_all_buckets(self.cluster)
        self.sleep(30, "Sleep after flushing buckets, before triggering restore")

        try:
            for timestamp, items in timestamps:
                self.log.info("Restoring backup with timestamp: %s "
                              "(expected items: %s)" % (timestamp, items))
                output, error = self.drContBackup.trigger_restore(
                    cluster=self.cluster,
                    archive=self.backup_archive,
                    repo=self.backup_repo,
                    cont_backup_location=self.continuous_backup_location,
                    staging_dir="/data/tmp",
                    timestamp=timestamp,
                    threads=60)
                self.log.info(f"PITR Output: {output}\n\n PITR Error: {error}")

                result = self.drContBackup.monitor_restore(
                    self.bucket_util, cluster=self.cluster, bucket=bucket,
                    items=items, timeout=self.restore_timeout)
                self.assertTrue(
                    result,
                    "Restore failed for backup with timestamp: %s" % timestamp)
        finally:
            # Leave continuous backup on even if a restore failed, so the
            # bucket is not silently left unprotected for the rest of the run.
            self.toggle_continuous_backup(bucket, enable=True)

    def restore_with_workloads_paused(self):
        """
        Quiesce the workloads, run a full backup/restore verification against
        the live cluster, then bring the workloads back exactly as they were.

        The resume is in a finally block on purpose: a failed restore raises
        out of assertTrue, and leaving the mutation thread parked would strand
        it for whatever the enclosing test does next.
        """
        if self.drBackup is None:
            self.log.info("No backup configured for this run; "
                          "skipping restore step")
            return

        if not self.pause_workloads():
            self.log.critical(
                "Workloads did not fully quiesce; the restore below may see "
                "concurrent traffic and its item counts may be unstable")
        try:
            self.run_backup_restore()
        finally:
            self.resume_workloads()

    def monitor_query_status(self, print_duration=120):
        self.query_result = True

        def check_query_stats():
            st_time = time.time()
            while not self.stop_run:
                if st_time + print_duration < time.time():
                    self.query_table = TableView(self.log.info)
                    self.table = TableView(self.log.info)
                    self.table.set_headers(["Bucket",
                                            "Total Queries",
                                            "Failed Queries",
                                            "Success Queries",
                                            "Rejected Queries",
                                            "Cancelled Queries",
                                            "Timeout Queries",
                                            "Errored Queries"])
                    for ql in self.ql:
                        self.query_table.set_headers(["Bucket",
                                                      "Query",
                                                      "Count",
                                                      "nProbe",
                                                      "Filtering(M)",
                                                      "Avg Execution Time(ms)",
                                                      "Latest 1K - Avg Execution Time(ms)",
                                                      "Avg Accuracy",
                                                      "Avg Recall"
                                                      ])
                        if ql.esClient is not None:
                            self.query_table.headers.extend(["ES Avg Execution Time(ms)",
                                                             "ES Avg Recall"])
                        try:
                            for query, _ in sorted(ql.bucket.query_map.items(), key=lambda x: x[1]["identifier"]):
                                with ql.query_stats[query][5]:
                                    if ql.query_stats[query][1] > 0:
                                        self.query_table.add_row(
                                            [str(ql.bucket.name),
                                             ql.bucket.query_map[query]["identifier"],
                                             ql.query_stats[query][1],
                                             ql.bucket.query_map[query]["vector_defn"].get("nProbe"),
                                             ql.query_stats[query][4],
                                             round(ql.query_stats[query][0]/ql.query_stats[query][1], 2),
                                             round(sum(ql.query_stats[query][8][-1000:])/min(1000,len(ql.query_stats[query][8][-1000:])), 2),
                                             round(ql.query_stats[query][2]/ql.query_stats[query][1], 2),
                                             round(ql.query_stats[query][3]/ql.query_stats[query][1], 2)
                                             ]
                                            )
                                        if ql.esClient is not None:
                                            self.query_table.rows[-1].extend(
                                                [str(round(ql.query_stats[query][6]/ql.query_stats[query][1], 2)),
                                                 str(round(ql.query_stats[query][7]/ql.query_stats[query][1], 2))
                                                 ]
                                                )
                        except Exception as e:
                            print(e)
                        self.table.add_row([
                            str(ql.bucket.name),
                            str(ql.total_query_count),
                            str(ql.failed_count),
                            str(ql.success_count),
                            str(ql.rejected_count),
                            str(ql.cancel_count),
                            str(ql.timeout_count),
                            str(ql.error_count),
                            ])
                        if ql.failures > 0:
                            self.query_result = False
                    self.table.display("N1QL Results Stats")
                    self.query_table.display("N1QL Performance Stats")

                    self.FTStable = TableView(self.log.info)
                    self.FTStable.set_headers(["Bucket",
                                               "Total Queries",
                                               "Failed Queries",
                                               "Success Queries",
                                               "Rejected Queries",
                                               "Cancelled Queries",
                                               "Timeout Queries",
                                               "Errored Queries"])
                    for ql in self.ftsQL:
                        self.FTStable.add_row([
                            str(ql.bucket.name),
                            str(ql.total_query_count),
                            str(ql.failed_count),
                            str(ql.success_count),
                            str(ql.rejected_count),
                            str(ql.cancel_count),
                            str(ql.timeout_count),
                            str(ql.error_count),
                            ])
                        if ql.failures > 0:
                            self.query_result = False
                    self.FTStable.display("FTS Query Result Stats")

                    self.CBAStable = TableView(self.log.info)
                    self.CBAStable.set_headers(["Bucket",
                                                "Total Queries",
                                                "Failed Queries",
                                                "Success Queries",
                                                "Rejected Queries",
                                                "Cancelled Queries",
                                                "Timeout Queries",
                                                "Errored Queries"])
                    self.cbas_query_perf = TableView(self.log.info)
                    self.cbas_query_perf.set_headers(["Bucket",
                                                      "Query",
                                                      "Count",
                                                      "Avg Execution Time(ms)"])
                    for ql in self.cbasQL:
                        self.CBAStable.add_row([
                            str(ql.bucket.name),
                            str(ql.total_query_count),
                            str(ql.failed_count),
                            str(ql.success_count),
                            str(ql.rejected_count),
                            str(ql.cancel_count),
                            str(ql.timeout_count),
                            str(ql.error_count),
                            ])
                        try:
                            for query in sorted(ql.query_stats.keys()):
                                if ql.query_stats[query][1] > 0:
                                    self.cbas_query_perf.add_row([str(ql.bucket.name),
                                                                  ql.bucket.query_map[query][0],
                                                                  ql.query_stats[query][1],
                                                                  ql.query_stats[query][0]/ql.query_stats[query][1]])
                        except Exception as e:
                            print(e)
                        if ql.failures > 0:
                            self.query_result = False
                    self.CBAStable.display("CBAS Query Result Stats")
                    self.cbas_query_perf.display("CBAS Query Performance")

                    st_time = time.time()
                    time.sleep(10)

        query_monitor = threading.Thread(target=check_query_stats)
        query_monitor.start()

    def refresh_cluster(self, tenant, cluster, type="dedicated"):
        # Bounded to 5 minutes -- this used to be `while True:` with no
        # timeout/sleep in the retry branch, and never raised out to
        # callers on failure. That silently defeated find_master()'s own
        # timeout too: find_master can't check its deadline while blocked
        # inside a refresh_cluster() call that never returns.
        #
        # A cached node can stop answering for good: a compute swap or
        # scale-in ejects it ("unknown pool") and then deletes it (DNS
        # gone). Retrying only the cached list then spins until the
        # deadline once every cached node has been swapped out (full
        # 27-node replace in fusion_volume test_volume_peak_accelerators).
        # So after a failed attempt, rebuild the list from the control
        # plane, which knows the current nodes.
        #
        # One get_nodes() call on a dead host can itself block for ~300s
        # (CBRestConnection.request retries connection errors for its whole
        # default timeout), so the deadline can expire during the very
        # first failed attempt -- before the fresh CP list is ever tried
        # (fusion_cloud_volume_vibhav #12). So if the deadline passes right
        # after a successful CP refetch, grant one extra window for the
        # fresh list; the worst case stays bounded at ~2 windows.
        window = 300
        deadline = time.time() + window
        extended = False
        last_error = None
        while True:
            if time.time() > deadline:
                self.fail(
                    f"refresh_cluster timed out after "
                    f"{window * (2 if extended else 1)}s for cluster "
                    f"{cluster.id}: no reachable node in "
                    f"cluster.nodes_in_cluster (last error: {last_error})")
            if cluster.nodes_in_cluster:
                try:
                    cluster.refresh_object(self.cluster_util.get_nodes(
                        random.choice(cluster.nodes_in_cluster)))
                    break
                except Exception as e:
                    # ServerUnavailableException: node unreachable/deleted.
                    # Plain Exception: get_nodes' "could not get node info"
                    # after a non-member node answers "unknown pool".
                    # IndexError: another thread emptied the list mid-pick.
                    last_error = e
                self.log.warning(
                    f"refresh_cluster: cached node of cluster {cluster.id} "
                    f"unusable ({last_error}); re-fetching nodes from CP")
                try:
                    cluster.refresh_object(
                        self._get_cluster_nodes_from_cp(tenant, cluster, type))
                except Exception as e:
                    last_error = e
                    self.log.warning(
                        f"refresh_cluster: CP node lookup failed for cluster "
                        f"{cluster.id}: {e}")
                else:
                    if time.time() > deadline and not extended:
                        extended = True
                        deadline = time.time() + window
                        self.log.warning(
                            f"refresh_cluster: deadline passed while probing "
                            f"stale nodes of cluster {cluster.id}; giving the "
                            f"fresh CP node list one more {window}s window")
                time.sleep(5)
            else:
                self.log.critical("Cluster object: Nodes in cluster are reset by rebalance task.")
                self.sleep(30)
                cluster.refresh_object(
                    self._get_cluster_nodes_from_cp(tenant, cluster, type))

    def _get_cluster_nodes_from_cp(self, tenant, cluster, type="dedicated"):
        """The cluster's current nodes per the control plane, as
        TestInputServer objects ready for cluster.refresh_object()."""
        # Local, not self.servers -- this can run concurrently, one
        # thread per cluster, via monitor_rebalance/find_master
        # (see monitor_rebalance's self.rest fix for the same
        # class of bug). self.servers is also a framework-wide
        # attribute (the full node.ini server list, read by e.g.
        # setup_backup_locations's NFS client setup) that this
        # would otherwise clobber with just this one cluster's nodes.
        servers = DedicatedUtils.get_nodes(
            self.pod, tenant, cluster.id)
        nodes = list()
        for server in servers:
            temp_server = TestInputServer()
            temp_server.ip = server.get("hostname")
            temp_server.hostname = server.get("hostname")
            temp_server.services = server.get("services")
            temp_server.port = "18091"
            # cluster.username/password are CouchbaseCluster's
            # generic on-prem defaults ("Administrator"/"password",
            # class_definitions.py) -- never the real per-cluster
            # Capella admin credentials, which set_admin_credentials
            # (fusion_monitor_util.py) stores on cluster.rest_username/
            # rest_password instead. Using cluster.username/password
            # here silently downgraded every node rebuilt after a
            # rebalance-triggered nodes_in_cluster reset to a
            # generic bootstrap login that authenticates fine but
            # lacks Capella-specific scopes (e.g. fusion status
            # checks failed with "Forbidden: cluster.admin.fusion!
            # read" for the rest of the run) -- fall back to the
            # class defaults only if the real ones were never set.
            temp_server.rest_username = getattr(cluster, 'rest_username', None) or cluster.username
            temp_server.rest_password = getattr(cluster, 'rest_password', None) or cluster.password
            temp_server.hosted_on_cloud = True
            temp_server.memcached_port = "11207"
            temp_server.type = type
            if type == "columnar":
                temp_server.cbas_port = 18095
            nodes.append(temp_server)
        return nodes

    def trigger_rollback(self):
        mem_only_items = 1000
        rollbacks = 0
        while rollbacks < 20:
            self.PrintStep("Running Rollback: %s" % rollbacks)
            for i, node in enumerate(self.cluster.kv_nodes):
                # Stopping persistence on NodeA
                for bucket in self.cluster.buckets:
                    shell = RemoteMachineShellConnection(node)
                    Cbepctl(shell).persistence(bucket.name, "stop")
            for bucket in self.cluster.buckets:
                bucket.loadDefn["key_prefix"] = "rollback_docs_%s-" % (rollbacks)
            if self.val_type == "siftBigANN":
                JavaDocLoaderUtils.load_sift_data(cluster=self.cluster,
                                buckets=self.cluster.buckets,
                                overRidePattern={"create": 100, "read": 0, "update": 0, "delete": 0, "expiry": 0},
                                validate_data=False,
                                wait_for_stats=False,
                                override_num_items=mem_only_items)
            else:
                JavaDocLoaderUtils.load_data(self.cluster, self.cluster.buckets,
                                             overRidePattern={"create": 100, "read": 0, "update": 0, "delete": 0, "expiry": 0},
                                             suppress_error_table=True,
                                             track_failures=False,
                                             wait_for_stats=False,
                                             override_num_items=mem_only_items)

            self.check_index_pending_mutations(self.cluster)

            # Kill memcached on Nodes to trigger rollback on other Nodes
            for i, node in enumerate(self.cluster.kv_nodes):
                shell = RemoteMachineShellConnection(node)
                shell.kill_memcached()

            self.assertTrue(self.bucket_util._wait_warmup_completed(
                self.cluster.buckets[0],
                servers=[node],
                wait_time=self.wait_timeout * 10))
            self.sleep(10, "Not Required, but waiting for 10s after warm up")
            self.check_index_pending_mutations(self.cluster)
            result = self.check_coredump_exist(self.cluster.nodes_in_cluster)
            if result:
                self.stop_crash = True
                self.task_manager.abort_all_tasks()
                self.doc_loading_tm.abortAllTasks()
                self.assertFalse(
                    result,
                    "CRASH | CRITICAL | WARN messages found in cb_logs")
            rollbacks += 1
        for i, node in enumerate(self.cluster.kv_nodes):
            # Stopping persistence on NodeA
            for bucket in self.cluster.buckets:
                Cbepctl(shell).persistence(bucket.name, "start")

        for bucket in self.cluster.buckets:
            bucket.loadDefn["key_prefix"] = self.input.param("key", "test_docs-")

    def check_index_pending_mutations(self, cluster):
        while not self.stop_run:
            check = False
            for node in cluster.index_nodes:
                try:
                    stats = GsiHelper(node, self.log).get_bucket_index_stats()
                    for bucket in cluster.buckets:
                        bucket = bucket.name
                        if bucket == "MAINT_STREAM":
                            continue
                        for scope in stats[bucket]:
                            for collection in stats[bucket][scope]:
                                for idx in stats[bucket][scope][collection]:
                                    self.log.info(":".join([
                                        bucket, scope, collection,
                                        idx, "num_docs_pending",
                                        str(stats[bucket][scope][collection][idx]["num_docs_pending"])]))
                                    if stats[bucket][scope][collection][idx]["num_docs_pending"] > 0:
                                        check = True
                except Exception as e:
                    self.log.critical(e)
            if check:
                self.sleep(30, "Wait for index mutations pending")
            else:
                break

    def setup_backup_locations(self):
        """
        Resolve `cbbackup_test` / `cont_bkp_test` into the cbbackupmgr archive
        and the continuous-backup location, and make the latter usable.

        Runs before the buckets exist, so the continuous-backup location is
        already writable -- and its object-store credentials already known to
        the cluster -- by the time continuous backup is switched on. The
        archive needs no separate provisioning step: cbbackupmgr's own
        configure_backup() wipes and recreates it in setup_backup_tools().
        """
        if "NFS" in (self.cbbackup_test, self.cont_bkp_test):
            self.nfs_util = NfsUtil.for_pitr_tests(self.input)
            self.nfs_server = self.nfs_util.nfs_server_node
            self.nfs_util.ensure_nfs_clients(self.servers)

        self.backup_repo = self.input.param("repo_name", "magma")
        self.restore_timeout = self.input.param("restore_timeout", 12 * 60 * 60)

        # An archive on NFS has a fixed path; anywhere else local it lives on
        # the backup node's data path, which setup_backup_tools() resolves.
        self.backup_archive = None
        self.backup_location = BackupLocation.build(
            self.cbbackup_test, "backup archive",
            local_path=self.NFS_BACKUP_ARCHIVE
            if self.cbbackup_test == "NFS" else None,
            url_templates=self.BACKUP_URL_TEMPLATES,
            obj_staging_dir=self.obj_staging_dir_cbbackup, log=self.log)

        self.cont_bkp_location = BackupLocation.build(
            self.cont_bkp_test, "continuous backup location",
            local_path=self.NFS_CONT_BKP_LOCATION,
            url_templates=self.CONT_BKP_URL_TEMPLATES,
            obj_staging_dir=self.obj_staging_dir_cont_bkp, log=self.log)
        self.continuous_backup_location = self.cont_bkp_location.path

        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            self.cont_bkp_location.provision(shell)
        finally:
            shell.disconnect()

        # The backup service reads the object store itself, so it needs the
        # credentials in the cluster's Credential Store rather than on the CLI.
        self.cont_bkp_credential_store_id = \
            self.cont_bkp_location.create_credential_store(
                RestConnection(self.cluster.master), cred_id="cont_bkp_cred",
                description="Credential store for continuous backup "
                            "volume tests")

    def setup_backup_tools(self, backup_cluster_host):
        """
        Build the cbbackupmgr/cbcontbk wrappers -- which run on the backup
        node -- and create the repository the volume test backs up into.
        """
        if not (self.cbbackup_test or self.cont_bkp_test
                or self.cluster.backup_nodes):
            return
        if not self.cluster.backup_nodes:
            self.fail("cbbackup_test=%s / cont_bkp_test=%s need a backup "
                      "node; pass backup_nodes or add 'backup' to "
                      "services_init" % (self.cbbackup_test,
                                         self.cont_bkp_test))

        backup_node = self.cluster.backup_nodes[0]
        self.backup_cluster_host = backup_cluster_host
        if self.backup_location.path is None:
            self.backup_location.path = os.path.join(backup_node.data_path,
                                                     "bkrs")
        self.backup_archive = self.backup_location.path

        self.drBackup = BackupMgrUtil(
            backup_node, cloud_provider=self.backup_location.cloud_provider,
            obj_staging_dir=self.backup_location.obj_staging_dir)
        if self.cont_bkp_test:
            self.drContBackup = ContinuousBackupUtil(
                shell=RemoteMachineShellConnection(backup_node),
                username=self.cluster.master.rest_username,
                password=self.cluster.master.rest_password,
                log=self.log,
                backupmgr_cloud_provider=self.backup_location.cloud_provider,
                contbk_cloud_provider=self.cont_bkp_location.cloud_provider,
                backupmgr_obj_staging_dir=self.backup_location.obj_staging_dir,
                contbk_obj_staging_dir=self.cont_bkp_location.obj_staging_dir)

        # configure_backup() wipes the archive before creating the repo, so it
        # subsumes provisioning for every backing store.
        self.drBackup.cleanup_archive(self.backup_archive)
        self.drBackup.configure_backup(self.backup_archive, self.backup_repo,
                                       [], [])

    def enable_continuous_backup_on_buckets(self):
        """
        Point every bucket at the continuous-backup location resolved in
        setup_backup_locations(). Called once the buckets exist, since the
        create-bucket REST API does not accept the continuousBackup* settings.
        """
        if not self.cont_bkp_test:
            return
        ContinuousBackupUtil.enable_continuous_backup(
            self.bucket_util, self.cluster, self.cluster.buckets,
            continuous_backup_location=self.continuous_backup_location,
            continuous_backup_interval=self.continuous_backup_interval,
            continuous_backup_cloud_storage_cred_id=self.cont_bkp_credential_store_id,
            default_history_retention_seconds=self.input.param(
                "history_retention_seconds", 86400),
            default_history_retention_bytes=self.input.param(
                "history_retention_bytes", 0),
            log=self.log)

    def teardown_backup_locations(self):
        """
        Collect cbbackupmgr/cbcontbk logs when the test failed -- leaving the
        backup data in place for investigation -- and otherwise remove
        everything the run wrote.
        """
        if self.drBackup is None and self.drContBackup is None:
            return

        if self.is_test_failed():
            self.log.warning(
                "Test failed, skipping cleanup of backup data to preserve it "
                "for investigation: archive=%s, continuous backup=%s"
                % (self.backup_archive, self.continuous_backup_location))
            if self.get_cbcollect_info:
                log_path = TestInputSingleton.input.param("logs_folder", "/tmp")
                if self.drBackup is not None:
                    self.drBackup.collect_backup_logs_on_failure(
                        self.backup_archive, log_path=log_path)
                if self.drContBackup is not None:
                    self.drContBackup.collect_continuous_backup_logs_on_failure(
                        self.continuous_backup_location)
            return

        if self.drBackup is not None:
            self.drBackup.cleanup_archive(self.backup_archive)
        if self.drContBackup is not None:
            self.drContBackup.cleanup_continuous_backup(
                self.continuous_backup_location)

    def toggle_continuous_backup(self, bucket, enable):
        """
        Toggle continuous backup on or off for a bucket.

        Args:
            bucket: Bucket object to toggle continuous backup for
            enable: Boolean - True to enable, False to disable

        Returns:
            Boolean indicating success/failure
        """
        rest = BucketHelper(self.cluster.master)
        self.log.info("%s continuous backup for bucket: %s"
                      % ("Enabling" if enable else "Disabling", bucket.name))
        if enable:
            status = rest.change_bucket_props(
                bucket, continuous_backup_enabled=enable,
                continuous_backup_retention_period=self.input.param(
                    "continuous_backup_retention_period", 1440))
        else:
            status = rest.change_bucket_props(bucket, continuous_backup_enabled=enable)

        if status:
            bucket.continuousBackupEnabled = enable
            self.log.info("Continuous backup %s for bucket: %s"
                          % ("enabled" if enable else "disabled", bucket.name))
        else:
            self.log.error("Failed to %s continuous backup for bucket: %s"
                           % ("enable" if enable else "disable", bucket.name))
        return status

    def record_timestamp_for_continuous_backup(self, cluster, bucket_util, continuous_backup_timestamps):
        # Get timestamp of backup for continuous backup test
        shell = RemoteMachineShellConnection(cluster.backup_nodes[0])
        output, _ = shell.execute_command("date -u +'%Y-%m-%dT%H:%M:%SZ'")
        cont_bkp_timestamp = output[0].strip() if output else None
        self.log.info("Continuous backup timestamp: {}".format(cont_bkp_timestamp))
        shell.disconnect()

        items = bucket_util.get_buckets_item_count(
            cluster,
            cluster.buckets[0].name)

        continuous_backup_timestamps.append([cont_bkp_timestamp, items])

    def traditional_backup_and_record_timestamp_for_continuous_backup(self, order=["record_timestamp", "traditional_backup"]):
        if self.drBackup is None:
            return
        for step in order:
            if step == "traditional_backup":
                output, error = self.drBackup.backup(self.backup_archive, self.backup_repo,
                                                    cluster_host=self.backup_cluster_host)
                self.log.info(f"Backup Output: {output}\n\n Backup Error: {error}")
            elif step == "record_timestamp" and self.cont_bkp_test:
                self.sleep(60 * self.continuous_backup_interval * 2, "Sleep for a while before recording timestamp for continuous backup")
                self.record_timestamp_for_continuous_backup(self.cluster,
                                                            self.bucket_util,
                                                            self.continuous_backup_timestamps)
                self.sleep(60, "Sleep for a while after recording timestamp")
