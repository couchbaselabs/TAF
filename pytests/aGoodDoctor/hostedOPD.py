'''
Created on 30-Aug-2021

@author: riteshagarwal
'''
import time

from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader
from py_constants.cb_constants.CBServer import CbServer

from .opd import OPD
from membase.api.rest_client import RestConnection
import random
import string
from BucketLib.bucket import Bucket
from capella_utils.dedicated import CapellaUtils
import threading
from .workloads import default, nimbus, hotel_vector, siftBigANN, Hotel
from bucket_utils.bucket_ready_functions import CollectionUtils, JavaDocLoaderUtils
from Jython_tasks.task_manager import TaskManager
from custom_exceptions.exception import ServerUnavailableException
import pprint


class hostedOPD(OPD):
    def __init__(self):
        self.siftFileName = None
        pass

    def threads_calculation(self):
        self.process_concurrency = self.input.param("pc", self.process_concurrency)
        num_clusters = self.num_clusters or 1 
        print("process_concurrency: ", self.process_concurrency)
        print("num_tenants: ", self.num_tenants)
        print("num_clusters: ", num_clusters)
        print("num_buckets: ", self.num_buckets)
        print("total_threads: ", self.process_concurrency*self.num_tenants*num_clusters*self.num_buckets)
        self.doc_loading_tm = TaskManager(self.process_concurrency*self.num_tenants*num_clusters*self.num_buckets)

    def print_cluster_cpu_ram(self, cluster, step=300):
        while not self.stop_run:
            try:
                self.cluster_util.print_cluster_stats(cluster)
            except:
                pass
            time.sleep(step)

    def create_buckets(self, pod, tenant, cluster, sdk_init=True):
        self.PrintStep("Create required buckets and collections.")
        self.log.info("Create CB buckets")
        # Create Buckets
        self.log.info("Get the available memory quota")
        rest = RestConnection(cluster.master)
        self.info = rest.get_nodes_self()
        # threshold_memory_vagrant = 100
        kv_memory = int(self.info.memoryQuota*0.8)
        ramQuota = self.input.param("ramQuota", kv_memory)
        buckets = ["default"] * self.num_buckets
        bucket_type = self.bucket_type.split(';') * self.num_buckets
        for i in range(self.num_buckets):
            suffix = ''.join([random.choice(string.ascii_uppercase + string.digits) for _ in range(5)])
            bucket = Bucket(
                {Bucket.name: buckets[i] + str(i) + "_%s" % suffix,
                 Bucket.ramQuotaMB: ramQuota // self.num_buckets,
                 Bucket.maxTTL: self.bucket_ttl,
                 Bucket.replicaNumber: self.num_replicas,
                 Bucket.storageBackend: self.bucket_storage,
                 Bucket.evictionPolicy: self.bucket_eviction_policy,
                 Bucket.bucketType: bucket_type[i],
                 Bucket.durabilityMinLevel: self.bucket_durability_level,
                 Bucket.flushEnabled: True,
                 Bucket.numVBuckets: self.input.param("numVBuckets", 128),
                 Bucket.fragmentationPercentage: self.fragmentation})
            self.bucket_params = {
                "name": bucket.name,
                "bucketConflictResolution": "seqno",
                "memoryAllocationInMb": bucket.ramQuotaMB,
                "flush": bucket.flushEnabled,
                "replicas": bucket.replicaNumber,
                "storageBackend": bucket.storageBackend,
                "durabilityLevel": bucket.durabilityMinLevel,
                "numVBuckets": bucket.numVBuckets,
                "timeToLive": {"unit": "seconds", "value": bucket.maxTTL}
            }
            CapellaUtils.create_bucket(pod, tenant, cluster, self.bucket_params)
            self.bucket_util.get_updated_bucket_server_list(cluster, bucket)
            bucket.loadDefn = self.load_defn[i % len(self.load_defn)]
            cluster.buckets.append(bucket)
        if sdk_init:
            num_clients = self.input.param("clients_per_db",
                                            min(5, bucket.loadDefn.get("collections")))
            for bucket in cluster.buckets:
                SiriusCouchbaseLoader.create_clients_in_pool(
                    cluster.master, cluster.master.rest_username,
                    cluster.master.rest_password,
                    bucket.name, req_clients=num_clients)
                self.create_sdk_client_pool(cluster, [bucket], 1)
        self.create_required_collections(cluster)

    def setup_buckets(self):
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                cpu_monitor = threading.Thread(target=self.print_cluster_cpu_ram,
                                               kwargs={"cluster": cluster})
                cpu_monitor.start()

        _nimbus = self.input.param("nimbus", False)
        if self.val_type == "Hotel":
            if self.vector:
                self.load_defn.append(hotel_vector)
            else:
                self.load_defn.append(Hotel)
        elif self.val_type == "siftBigANN":
            self.load_defn.append(siftBigANN)
        elif self.val_type == "Nimbus":
            self.load_defn.append(nimbus)
        else:
            self.load_defn.append(default)

        #######################################################################
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                if not self.skip_init:
                    self.create_buckets(self.pod, tenant, cluster)
                else:
                    for i, bucket in enumerate(cluster.buckets):
                        bucket.loadDefn = self.load_defn[i % len(self.load_defn)]
                        # cluster.sdk_client_pool = SDKClientPool()
                        num_clients = self.input.param("clients_per_db",
                                                       min(5, bucket.loadDefn.get("collections")))
                        SiriusCouchbaseLoader.create_clients_in_pool(
                            cluster.master, cluster.master.rest_username,
                            cluster.master.rest_password,
                            bucket.name, req_clients=num_clients)
                        self.create_sdk_client_pool(cluster, [bucket],
                                                    num_clients)
                        for scope in bucket.scopes.keys():
                            if scope == CbServer.system_scope:
                                continue
                            if bucket.loadDefn.get("collections") > 0:
                                self.collection_prefix = self.input.param("collection_prefix",
                                                                          "VolumeCollection")

                                for i in range(bucket.loadDefn.get("collections")):
                                    collection_name = self.collection_prefix + str(i)
                                    collection_spec = {"name": collection_name}
                                    CollectionUtils.create_collection_object(bucket, scope, collection_spec)

        for tenant in self.tenants:
            for cluster in tenant.xdcr_clusters:
                if not self.skip_init:
                    self.create_buckets(self.pod, tenant, cluster, sdk_init=False)

    def initial_load(self):
        self.skip_read_on_error = True
        self.suppress_error_table = True

        '''
        Create sequential: 0 - 10M
        Final Docs = 10M (0-10M, 10M seq items)
        '''
        tasks = list()
        self.PrintStep("Step 2: Create %s items: %s" % (self.num_items, self.key_type))
        for tenant in self.tenants:
            i = 0
            for cluster in tenant.clusters:
                for bucket in cluster.buckets:
                    JavaDocLoaderUtils.generate_docs(doc_ops=["create"],
                                       create_start=0,
                                       create_end=bucket.loadDefn.get("num_items")//2,
                                       bucket=bucket)
                if not self.skip_init:
                    tasks.append(JavaDocLoaderUtils.perform_load(wait_for_load=False, cluster=cluster, buckets=cluster.buckets,
                                                   overRidePattern={"create": 100, "read": 0, "update": 0, "delete": 0, "expiry": 0}))
                    if self.xdcr_remote_clusters > 0:
                        self.drXDCR.set_up_replication(tenant, source_cluster=cluster, destination_cluster=tenant.xdcr_clusters[i],
                                     source_bucket=cluster.buckets[0].name,
                                     destination_bucket=tenant.xdcr_clusters[i].buckets[0].name,)
                i += 1
        for tenant in self.tenants:
            i = 0
            for cluster in tenant.clusters:
                if tasks:
                    JavaDocLoaderUtils.wait_for_doc_load_completion(cluster, tasks[i])
            i += 1

        tasks = list()
        self.PrintStep("Step 3: Create %s items: %s" % (self.num_items, self.key_type))
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                for bucket in cluster.buckets:
                    JavaDocLoaderUtils.generate_docs(doc_ops=["create"],
                                       create_start=bucket.loadDefn.get("num_items")//2,
                                       create_end=bucket.loadDefn.get("num_items"),
                                       bucket=bucket)
                if not self.skip_init:
                    tasks.append(JavaDocLoaderUtils.perform_load(wait_for_load=False, cluster=cluster, buckets=cluster.buckets,
                                                   overRidePattern={"create": 100, "read": 0, "update": 0, "delete": 0, "expiry": 0}))
        for tenant in self.tenants:
            i = 0
            for cluster in tenant.clusters:
                if tasks:
                    JavaDocLoaderUtils.wait_for_doc_load_completion(cluster, tasks[i])
            i += 1

    def live_kv_workload(self):
        self.mutation_perc = self.input.param("mutation_perc", 100)
        self.tasks = list()
        for tenant in self.tenants:
            for cluster in tenant.clusters:
                for bucket in cluster.buckets:
                    bucket.original_ops = bucket.loadDefn["ops"]
                    bucket.loadDefn["ops"] = self.input.param("rebl_ops_rate", 5000)
                    JavaDocLoaderUtils.generate_docs(doc_ops=["update"],
                                                     bucket=bucket)
                self.tasks.append(JavaDocLoaderUtils.perform_load(wait_for_load=False, cluster=cluster, buckets=cluster.buckets))
        self.sleep(10)

        upgrade = self.input.capella.get("upgrade_image")
        if upgrade:
            config = {
                "token": self.input.capella.get("override_key"),
                "image": self.input.capella.get("upgrade_image"),
                "server": self.input.capella.get("upgrade_server_version"),
                "releaseID": self.input.capella.get("upgrade_release_id")
                }
            rebalance_tasks = list()
            for tenant in self.tenants:
                for cluster in tenant.clusters:
                    rebalance_task = self.task.async_upgrade_capella_prov(
                        self.pod, tenant, cluster, config, timeout=24*60*60)
                    rebalance_tasks.append(rebalance_task)
            self.wait_for_rebalances(rebalance_tasks)
        self.sleep(self.input.param("steady_state_workload_sleep", 120))

    def find_master(self, tenant, cluster):
        i = 30
        task_details = None
        # Bounded to 5 minutes -- this used to be `while True:` with no
        # timeout, sleep, or attempt cap, so a stale/replaced node hostname
        # still sitting in cluster.nodes_in_cluster (e.g. left over from an
        # earlier scale-down that random.choice() keeps re-picking) made it
        # spin forever: MainThread would block here indefinitely with no
        # failure ever surfacing, while background monitor threads kept
        # logging normally and made the run look alive.
        deadline = time.time() + 300
        while True:
            try:
                self.refresh_cluster(tenant, cluster)
                rest = RestConnection(random.choice(cluster.nodes_in_cluster))
                break
            except ServerUnavailableException as e:
                if time.time() > deadline:
                    self.fail(
                        f"find_master timed out after 300s for cluster "
                        f"{cluster.id}: no reachable node in "
                        f"cluster.nodes_in_cluster ({e})")
                time.sleep(5)
                self.refresh_cluster(tenant, cluster)
        while i > 0 and task_details is None:
            task_details = rest.ns_server_tasks("rebalance", "rebalance")
            self.sleep(10)
            i -= 1
        if task_details and task_details["status"] == "running":
            cluster.master.ip = task_details["masterNode"].split("@")[1]
            cluster.master.hostname = cluster.master.ip
            self.log.info("NEW MASTER: {}".format(cluster.master.ip))

    def rebalance_config(self, rebl_service_group=None, num=0):
        self.services = self.input.param("services", "data").split("-")
        self.rebl_services = self.input.param("rebl_services",
                                              self.input.param("services", "data")
                                              ).split("-")
        provider = self.input.param("provider", "aws").lower()

        specs = []
        for service_group in self.services:
            _services = sorted(service_group.split(":"))
            service = _services[0]
            if service_group in self.rebl_services and service_group == rebl_service_group:
                self.num_nodes[service] = self.num_nodes[service] + num
            if service == "data" and getattr(self, "total_cluster_disk_size", None):
                self.disk[service] = round(
                    self.total_cluster_disk_size / self.num_nodes[service])
            spec = {
                "count": self.num_nodes[service],
                "compute": {
                    "type": self.compute[service],
                },
                "services": [{"type": self.services_map[_service.lower()]} for _service in _services],
                "disk": {
                    "type": self.storage_type,
                    "sizeInGb": self.disk[service]
                },
                "diskAutoScaling": {"enabled": self.diskAutoScaling}
            }
            if provider == "aws":
                aws_storage_range = [100, 200, 300, 400, 500, 600, 700, 800, 900, 1000]
                aws_min_iops = [3000, 4370, 5740, 7110, 8480, 9850, 11220, 12590, 13960, 15330, 16000]
                min_iops = aws_min_iops[0]
                for i, storage in enumerate(aws_storage_range):
                    if self.disk[service] >= storage:
                        min_iops = aws_min_iops[i+1]
                # Keep the requested IOPS (kv_iops etc.) when it is above the
                # size minimum, as setUp does for the deploy. Without this a
                # 512 GB kv_iops=16000 cluster dropped to 9,850 IOPS on its
                # first rebalance.
                requested = getattr(self, "requested_iops", {}).get(service, 3000)
                self.iops[service] = max(min_iops, requested)
                spec["disk"]["iops"] = self.iops[service]
            specs.append(spec)

        self.PrintStep("Rebalance Config:")
        pprint.pprint(specs)
        return specs

    def monitor_rebalance(self, tenant, cluster, rebalance_task,
                          rebl_poll_interval=60, timeout=28800):
        self.find_master(tenant, cluster)
        # Local, not self.rest -- this runs concurrently, one thread per
        # cluster, from VolumeTest.monitor_cluster_status_batch. self.rest
        # is an instance attribute shared across the whole test case, so
        # every cluster's thread was clobbering the same attribute: two
        # threads monitoring different clusters could both end up reading
        # whichever cluster's RestConnection last won the race, producing
        # identical rebalance percentages (or worse, misattributed
        # completion/failure) across unrelated clusters.
        rest = RestConnection(cluster.master)
        state = CapellaUtils.get_cluster_state(
                    self.pod, tenant, cluster.id)
        start_time = time.time()
        while rebalance_task.state not in ["healthy",
                                                "upgradeFailed",
                                                "deploymentFailed",
                                                "redeploymentFailed",
                                                "rebalanceFailed",
                                                "scaleFailed"] and \
                state != "healthy":
            if time.time() - start_time > timeout:
                self.log.error(
                    "monitor_rebalance timed out after {}s for cluster {}"
                    .format(timeout, cluster.id))
                self.assertTrue(False,
                                msg="Rebalance timed out after {}s".format(timeout))
                return
            try:
                result = rest.newMonitorRebalance(sleep_step=rebl_poll_interval,
                                                   progress_count=1000)
                if result is False:
                    progress = rest.new_rebalance_status_and_progress()[1]
                    if progress == -100:
                        raise ServerUnavailableException
                self.assertTrue(result,
                                msg="Cluster rebalance failed")
                self.sleep(60, "To give CP a chance to update the cluster status to healthy.")
                state = CapellaUtils.get_cluster_state(
                    self.pod, tenant, cluster.id)
                if state != "healthy":
                    self.refresh_cluster(tenant, cluster)
                    self.log.info("Rebalance task status: {}".format(rebalance_task.state))
                    self.sleep(60, "Wait for CP to trigger sub-rebalance")
            except ServerUnavailableException:
                self.log.critical("Node to get rebalance progress is not part of cluster")
                self.find_master(tenant, cluster)
                rest = RestConnection(cluster.master)
        state = CapellaUtils.get_cluster_state(
                    self.pod, tenant, cluster.id)
        self.assertTrue(state == "healthy",
                        msg="Cluster rebalance failed")
        self.cluster_util.print_cluster_stats(cluster)

    def wait_for_rebalances(self, rebalance_tasks, rebl_poll_interval=60, timeout=28800):
        rebl_ths = list()
        for task in rebalance_tasks:
            th = threading.Thread(target=self.monitor_rebalance,
                                  kwargs=dict({"tenant":task.tenant,
                                               "cluster":task.cluster,
                                               "rebalance_task":task,
                                               "rebl_poll_interval":rebl_poll_interval,
                                               "timeout":timeout}))
            th.start()
            rebl_ths.append(th)
        for th in rebl_ths:
            th.join(timeout=timeout)
        for th, task in zip(rebl_ths, rebalance_tasks):
            if th.is_alive():
                self.log.error(
                    "Rebalance monitor thread timed out after {}s for cluster {}"
                    .format(timeout, task.cluster.id))
                self.stop_run = True
                self.fail("Rebalance timed out after {}s".format(timeout))
        for task in rebalance_tasks:
            self.task_manager.get_task_result(task)
            if not task.result:
                self.stop_run = True
            self.assertTrue(task.result, "Cluster Upgrade Failed...")
