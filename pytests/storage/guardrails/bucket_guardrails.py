import random
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from storage.guardrails.guardrails_base import GuardrailsBase


class BucketGuardrails(GuardrailsBase):
    def setUp(self):
        super(BucketGuardrails, self).setUp()
        self.num_buckets = self.input.param("num_buckets", 1)
        self.bucket_name = self.input.param("bucket_name", None)
        self.bucket_ram_quota = self.input.param("bucket_ram_quota", None)
        self.fragmentation = int(self.input.param("fragmentation", 50))
        self.cpu_cores = self.input.param("cpu_cores", 8)
        self.cores_per_bucket = self.input.param("cores_per_bucket", 0.4)

        self.bucket_util.change_max_buckets(self.cluster.master, 50)
        self.cluster_util.print_cluster_stats(self.cluster)

    def tearDown(self):
        super(BucketGuardrails, self).tearDown()

    def fit_bucket_ram_quota(self, buckets_to_create, min_quota=100):
        """
        Lower self.bucket_ram_quota so buckets_to_create new buckets, plus
        one more, fit in the cluster's KV memory quota next to the existing
        buckets.

        With the conf's fixed quota (e.g. 20 x 512 MiB on a 9552 MiB node)
        the buckets don't fit. ns_server still accepted the parallel creates
        (ramSummary otherBuckets > total), but every later create, including
        the one the guardrail test expects to be refused by the bucket-count
        guardrail, failed with "RAM quota specified is too large" instead.
        The extra bucket is for that create / the delete+recreate cycle.
        """
        if not self.bucket_ram_quota:
            return
        status, content = ClusterRestAPI(self.cluster.master).cluster_details()
        if not status or "memoryQuota" not in content:
            self.log.warning("Could not read the KV memory quota, keeping "
                             "bucket_ram_quota={}: {}".format(
                                 self.bucket_ram_quota, content))
            return
        kv_quota = int(content["memoryQuota"])
        used = sum(int(bucket.ramQuotaMB) for bucket in self.cluster.buckets)
        fitted = (kv_quota - used) // (buckets_to_create + 1)
        self.log.info("KV quota {} MiB, existing buckets {} MiB, {} new "
                      "buckets (+1 spare) -> at most {} MiB each, "
                      "bucket_ram_quota={}".format(kv_quota, used,
                                                   buckets_to_create, fitted,
                                                   self.bucket_ram_quota))
        if fitted >= int(self.bucket_ram_quota):
            return
        if fitted < min_quota:
            self.log.warning("Only {} MiB per bucket is available, below the "
                             "{} MiB minimum; keeping bucket_ram_quota={}. "
                             "Bucket creates may fail on RAM quota rather "
                             "than on the guardrail".format(
                                 fitted, min_quota, self.bucket_ram_quota))
            return
        self.log.info("Lowering bucket_ram_quota from {} to {} MiB so the "
                      "buckets fit in the KV quota".format(
                          self.bucket_ram_quota, fitted))
        self.bucket_ram_quota = fitted


    def test_max_bucket_guardrail(self):
        buckets_to_create = int(self.cpu_cores / self.cores_per_bucket)
        self.log.info("Max number of buckets allowed in the cluster according "
                      "to the guardrail = {}".format(buckets_to_create))
        buckets_to_create -= len(self.cluster.buckets)
        self.fit_bucket_ram_quota(buckets_to_create)

        self.log.info("Creating buckets...")
        buckets_created = self.bucket_util.create_multiple_buckets(
                self.cluster, self.num_replicas,
                bucket_count=buckets_to_create,
                bucket_type=self.bucket_type,
                storage=self.bucket_storage,
                eviction_policy=self.bucket_eviction_policy,
                bucket_name=self.bucket_name,
                ram_quota=self.bucket_ram_quota,
                history_retention_collection_default=self.bucket_collection_history_retention_default,
                history_retention_seconds=self.bucket_dedup_retention_seconds,
                history_retention_bytes=self.bucket_dedup_retention_bytes)
        self.assertTrue(buckets_created, "Unable to create desired buckets")

        self.bucket_util.print_bucket_stats(self.cluster)
        self.log.info("{0} buckets created successfully".format(buckets_to_create))

        try:
            self.bucket_util.create_default_bucket(
                    self.cluster,
                    bucket_type=self.bucket_type,
                    ram_quota=self.bucket_ram_quota,
                    replica=self.num_replicas,
                    storage=self.bucket_storage,
                    eviction_policy=self.bucket_eviction_policy,
                    magma_key_tree_data_block_size=self.magma_key_tree_data_block_size,
                    magma_seq_tree_data_block_size=self.magma_seq_tree_data_block_size,
                    history_retention_collection_default=self.bucket_collection_history_retention_default,
                    history_retention_seconds=self.bucket_dedup_retention_seconds,
                    history_retention_bytes=self.bucket_dedup_retention_bytes)
        except:
            self.log.info("Bucket creation failed as expected")

    def test_create_delete_bucket_guardrail(self):
        buckets_to_create = int(self.cpu_cores / self.cores_per_bucket)
        self.log.info("Max number of buckets allowed in the cluster according "
                      "to the guardrail = {}".format(buckets_to_create))
        buckets_to_create -= len(self.cluster.buckets)
        self.fit_bucket_ram_quota(buckets_to_create)

        self.log.info("Creating buckets...")
        buckets_created = self.bucket_util.create_multiple_buckets(
                self.cluster, self.num_replicas,
                bucket_count=buckets_to_create,
                bucket_type=self.bucket_type,
                storage=self.bucket_storage,
                eviction_policy=self.bucket_eviction_policy,
                bucket_name=self.bucket_name,
                ram_quota=self.bucket_ram_quota,
                history_retention_collection_default=self.bucket_collection_history_retention_default,
                history_retention_seconds=self.bucket_dedup_retention_seconds,
                history_retention_bytes=self.bucket_dedup_retention_bytes)
        self.assertTrue(buckets_created, "Unable to create desired buckets")
        self.sleep(10, "Wait for a few seconds after bucket creation")

        self.bucket_util.print_bucket_stats(self.cluster)
        self.log.info("{0} buckets created successfully".format(buckets_to_create))

        self.iterations = self.input.param("iterations", 5)
        count = 0

        while count < self.iterations:
            random_idx = random.randint(0,len(self.cluster.buckets)-1)
            bucket_to_delete = self.cluster.buckets[random_idx]

            res = self.bucket_util.delete_bucket(self.cluster, bucket_to_delete)
            self.assertTrue(res, "Bucket deletion failed")
            self.log.info("Bucket {0} deleted".format(bucket_to_delete.name))

            try:
                bucketName = "default-" + str(count+1)
                self.bucket_util.create_default_bucket(
                        self.cluster, bucket_type=self.bucket_type,
                        ram_quota=self.bucket_ram_quota, replica=self.num_replicas,
                        storage=self.bucket_storage,
                        bucket_name=bucketName,
                        eviction_policy=self.bucket_eviction_policy,
                        magma_key_tree_data_block_size=self.magma_key_tree_data_block_size,
                        magma_seq_tree_data_block_size=self.magma_seq_tree_data_block_size,
                        history_retention_collection_default=self.bucket_collection_history_retention_default,
                        history_retention_seconds=self.bucket_dedup_retention_seconds,
                        history_retention_bytes=self.bucket_dedup_retention_bytes)
                self.log.info("Bucket {0} created successfully".format(bucketName))
            except:
                self.fail("Creation of new bucket failed")
            self.log.info("Iteration {0} done".format(count+1))
            count += 1

    def test_create_bucket_with_max_collections(self):

        max_collections = self.bucket_ram_quota
        if self.bucket_ram_quota > 1000:
            max_collections = 1000

        self.bucket = self.cluster.buckets[0]
        curr_collections = 0

        scope_prefix = "scope"
        for i in range(10):
            scope_name = scope_prefix + "-" + str(i+1)
            scope_dict = {"name": scope_name}
            self.log.info("Creating scope {}".format(scope_name))
            self.bucket_util.create_scope(self.cluster.master,
                                          self.bucket,
                                          scope_dict)
            self.sleep(5)

        scope_names = list(self.bucket.scopes.keys())
        scope_names.remove("_system")
        scope_coll_list = []

        coll_prefix = "collection"
        while curr_collections < max_collections:
            random_scope = random.choice(scope_names)
            coll_name = coll_prefix + str(curr_collections)
            scope_coll_list.append([random_scope, coll_name])
            self.log.info("Creating collection {0} in scope {1}".format(coll_name,
                                                                        random_scope))
            self.bucket_util.create_collection(self.cluster.master, self.bucket,
                                                random_scope, {"name": coll_name})
            curr_collections += 1

        try:
            self.log.info("Creating another collection...")
            coll_name = "new_collection"
            self.bucket_util.create_collection(self.cluster.master, self.bucket,
                                               random_scope, {"name": coll_name})
            self.fail("Creation of a collection was successful even after"
                          " the max collection count has exceeded")
        except:
            self.log.info("Creation of collection failed as expected")

        iterations = 5
        new_coll_prefix = "new_collection"
        self.log.info("Dropping and creating collections...")
        for i in range(iterations):
            random_scope_col = random.choice(scope_coll_list)
            self.log.info("Dropping collection {0} in scope {1}".format(random_scope_col[1],
                                                                        random_scope_col[0]))
            self.bucket_util.drop_collection(self.cluster.master, self.bucket,
                                             random_scope_col[0], random_scope_col[1])
            scope_coll_list.remove(random_scope_col)
            self.sleep(2)
            new_coll_name = new_coll_prefix + str(i+1)
            self.bucket_util.create_collection(self.cluster.master, self.bucket,
                                               random_scope_col[0], {"name": new_coll_name})
            self.log.info("Creating new collection {0} in scope {1}".format(new_coll_name,
                                                                        random_scope_col[0]))
            self.sleep(2)
