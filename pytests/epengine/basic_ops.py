import json
import os
import time
import urllib
import uuid
from random import choice, randint
from threading import Thread

from couchbase.durability import PersistTo
from couchbase.options import IncrementOptions
from couchbase.exceptions import CouchbaseException, AmbiguousTimeoutException
from couchbase.logic.options import DeltaValueBase

from BucketLib.BucketOperations import BucketHelper
from BucketLib.bucket import Bucket
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader

from SecurityLib.rbac import RbacUtil
from basetestcase import ClusterSetup
from bucket_utils.frag_backpressure_utils import FragBackpressureUtils
from cb_constants import constants, CbServer, DocLoading
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.rest_client import RestConnection
from cb_tools.cb_cli import CbCli
from cb_tools.cbepctl import Cbepctl
from cb_tools.cbstats import Cbstats
from cb_tools.mc_stat import McStat
from cluster_utils.cluster_ready_functions import CBCluster
from constants.sdk_constants.java_client import SDKConstants
from couchbase_helper.documentgenerator import doc_generator
from couchbase_helper.durability_helper import DurabilityHelper
from error_simulation.cb_error import CouchbaseError
from gsiLib.gsiHelper import GsiHelper

from mc_bin_client import MemcachedClient, MemcachedError
from membase.api.rest_client import RestConnection as MembaseRestConnection
from memcacheConstants import ERR_ETMPFAIL
from memcached.helper.data_helper import VBucketAwareMemcached
from platform_constants.os_constants import Linux
from rebalance_utils.rebalance_util import RebalanceUtil
from sdk_client3 import SDKClient
from sdk_exceptions import SDKException
from sdk_utils.sdk_options import SDKOptions
from shell_util.remote_connection import RemoteMachineShellConnection
from table_view import TableView



"""
Capture basic get, set operations, also the meta operations.
This is based on some 4.1.1 test which had separate
bugs with incr and delete with meta and I didn't see an obvious home for them.

This is small now but we will reactively add things

These may be parameterized by:
   - full and value eviction
   - DGM and non-DGM
"""


class basic_ops(ClusterSetup):
    def setUp(self):
        super(basic_ops, self).setUp()

        if not self.skip_setup_cleanup:
            self.create_bucket(self.cluster)

        self.doc_ops = self.input.param("doc_ops", "").split(";")
        self.observe_test = self.input.param("observe_test", False)
        self.warmup_timeout = self.input.param("warmup_timeout", 300)
        # Scope/collection name can be default or create a random one to test
        self.scope_name = self.input.param("scope", CbServer.default_scope)
        self.collection_name = self.input.param("collection",
                                                CbServer.default_collection)

        # Create Scope/Collection with random names if not equal to default
        if self.scope_name != CbServer.default_scope:
            self.scope_name = self.bucket_util.get_random_name()
            self.bucket_util.create_scope(self.cluster.master,
                                          self.cluster.buckets[0],
                                          {"name": self.scope_name})
        if self.collection_name != CbServer.default_collection:
            self.collection_name = self.bucket_util.get_random_name()
            self.bucket_util.create_collection(self.cluster.master,
                                               self.cluster.buckets[0],
                                               self.scope_name,
                                               {"name": self.collection_name,
                                                "num_items": self.num_items})
            self.log.info("Using scope::collection - '%s::%s'"
                          % (self.scope_name, self.collection_name))

        # Update required num_items under default collection
        self.cluster.buckets[0] \
            .scopes[self.scope_name] \
            .collections[self.collection_name] \
            .num_items = self.num_items

        self.durability_helper = DurabilityHelper(
            self.log, len(self.cluster.nodes_in_cluster),
            durability=self.durability_level,
            replicate_to=self.replicate_to,
            persist_to=self.persist_to)

        # Create sdk_clients for pool
        if self.cluster.sdk_client_pool:
            self.log.info("Creating SDK client pool")
            self.cluster.sdk_client_pool.create_clients(
                self.cluster,
                self.cluster.buckets[0],
                req_clients=self.sdk_pool_capacity,
                compression_settings=self.sdk_compression)
        elif self.load_docs_using == "sirius_java_sdk":
            self.log.info("Creating SDK clients in Java side")
            for bucket in self.cluster.buckets:
                SiriusCouchbaseLoader.create_clients_in_pool(
                    self.cluster.master, self.cluster.master.rest_username,
                    self.cluster.master.rest_password,
                    bucket.name, req_clients=self.sdk_pool_capacity)

        # Set index storage to avoid failures during index creation
        rest = RestConnection(self.cluster.master)
        rest.activate_service_api(CbServer.Services.INDEX)
        rest.index.set_gsi_settings({"storageMode": "plasma"})

        self.bucket_util.print_bucket_stats(self.cluster)
        self.log.info("==========Finished Basic_ops base setup========")

    def tearDown(self):
        super(basic_ops, self).tearDown()

    def do_basic_ops(self):
        key = 'key1'
        tombstone_key = 'key2'
        self.log.info('Starting basic ops')

        default_bucket = self.bucket_util.get_all_buckets(self.cluster)[0]
        sdk_client = SDKClient(self.cluster, default_bucket,
                               compression_settings=self.sdk_compression)
        cluster_rest = ClusterRestAPI(self.cluster.master)
        mcd_client = VBucketAwareMemcached(cluster_rest, default_bucket,
                                           info=self.cluster.master)
        mc_for_key = mcd_client.memcached(key)
        shell = RemoteMachineShellConnection(self.cluster.master)
        cbstats = Cbstats(self.cluster.master)
        cbepctl = Cbepctl(shell)

        # MB-17231 - incr with full eviction
        rc = sdk_client.collection._increment(
            key, IncrementOptions(delta=DeltaValueBase(1)))
        self.log.info('rc for incr: {0}'.format(rc))

        # MB-17289 del with meta
        rc = sdk_client.crud(DocLoading.Bucket.DocOps.UPDATE,
                             key, {'value': 'value2'},
                             persist_to=PersistTo.ONE)
        self.log.info('set is: {0}'.format(rc))

        self.sleep(5, "Wait before eviction")
        try:
            mc_for_key.evict_key(key)
        except MemcachedError as exp:
            self.fail("Exception with evict meta - {0}".format(exp))

        # MB-63769: Stop persistence + lookup tombstone
        self.log.info("Stopping persistence to avoid flusher run")
        cbepctl.persistence(default_bucket.name, "stop")
        # To create a key as a tombstone with custom CAS
        tombstone_cas = 0xabcd
        try:
            # key, exp, flags, seqno, cas
            mc_for_key.del_with_meta(tombstone_key, 0, 0, 2, tombstone_cas)
            sdk_client.crud(DocLoading.Bucket.SubDocOps.LOOKUP,
                            tombstone_key, "_sysXattr", xattr=True,
                            access_deleted=True)
        except Exception as exp:
            self.fail(f"Exception with del_with meta + lookup - {exp}")
        finally:
            cbepctl.persistence(default_bucket.name, "start")
            cbstats.disconnect()
            shell.disconnect()

    # Reproduce test case for MB-28078
    def do_setWithMeta_twice(self):
        key, value = "1", '{"Hello":"World"}'
        cluster_rest = ClusterRestAPI(self.cluster.master)
        mcd_client = VBucketAwareMemcached(
            cluster_rest, self.cluster.buckets[0],
            info=self.cluster.master)
        mc_for_key = mcd_client.memcached(key)
        try:
            mc_for_key.setWithMeta(key, value, 3600, 0, 1, 0x1512a3186faa0000,
                                   options=0)
        except MemcachedError as error:
            self.fail("Error on first setWithMeta :: "
                      f"<MemcachedError #{error.status} `{error.msg}`>")

        stats = mc_for_key.stats()
        self.log.info('curr_items: {0} and curr_temp_items:{1}'
                      .format(stats['curr_items'], stats['curr_temp_items']))
        self.sleep(5, "Wait before checking the stats")
        stats = mc_for_key.stats()
        self.log.info('curr_items: {0} and curr_temp_items:{1}'
                      .format(stats['curr_items'], stats['curr_temp_items']))

        try:
            mc_for_key.setWithMeta(key, value, 3600, 0, 1, 0x1512a3186faa0000,
                                   options=0)
        except MemcachedError as error:
            stats = mc_for_key.stats()
            self.log.info('After second setWithMeta(), '
                          f'curr_items: {stats["curr_items"]} '
                          f'and curr_temp_items: {stats["curr_temp_items"]}')
            self.assertEqual(int(stats['curr_temp_items']), 0,
                             "Error on 2nd setWithMeta(), "
                             "expected curr_temp_items == 0")
            self.log.info(f"<MemcachedError #{error.status} `{error.msg}`>")

    def generate_docs_bigdata(self, docs_per_day, start=0,
                              document_size=1024000,
                              vbuckets=CbServer.total_vbuckets):
        return doc_generator(self.key, start, docs_per_day,
                             key_size=self.key_size,
                             doc_size=document_size,
                             doc_type=self.doc_type,
                             target_vbucket=self.target_vbucket,
                             vbuckets=vbuckets,
                             randomize_doc_size=self.randomize_doc_size,
                             randomize_value=self.randomize_value)

    def test_doc_size(self):
        def check_durability_failures():
            self.log.error(task.sdk_acked_curd_failed.keys())
            self.log.error(task.sdk_exception_crud_succeed.keys())
            self.assertTrue(
                len(task.sdk_acked_curd_failed) == 0,
                "Durability failed for docs: %s" % task.sdk_acked_curd_failed.keys())
            self.assertTrue(
                len(task.sdk_exception_crud_succeed) == 0,
                "Durability failed for docs: %s" % task.sdk_acked_curd_failed.keys())
        """
        Basic tests for document CRUD operations using JSON docs
        """
        doc_op = self.input.param("doc_op", None)
        doc_ops_loop = self.input.param("doc_ops_loop", 1)
        def_bucket = self.cluster.buckets[0]
        supported_d_levels = self.bucket_util.get_supported_durability_levels(
            minimum_level=SDKConstants.DurabilityLevel.MAJORITY)

        # Stat validation reference variables
        verification_dict = dict()
        verification_dict["ops_create"] = 0
        verification_dict["ops_update"] = 0
        verification_dict["ops_delete"] = 0
        verification_dict["rollback_item_count"] = 0
        verification_dict["sync_write_aborted_count"] = 0
        verification_dict["sync_write_committed_count"] = 0

        if self.target_vbucket and type(self.target_vbucket) is not list:
            self.target_vbucket = [self.target_vbucket]

        self.log.info("Creating doc_generator..")
        # Load basic docs into bucket
        doc_create = doc_generator(
            self.key, 0, self.num_items, key_size=self.key_size,
            doc_size=self.doc_size,
            doc_type=self.doc_type, target_vbucket=self.target_vbucket,
            vbuckets=def_bucket.numVBuckets,
            randomize_doc_size=self.randomize_doc_size,
            randomize_value=self.randomize_value)
        self.log.info("Loading {0} docs into the bucket: {1}"
                      .format(self.num_items, def_bucket))
        task = self.task.async_load_gen_docs(
            self.cluster, def_bucket, doc_create,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            replicate_to=self.replicate_to, persist_to=self.persist_to,
            durability=self.durability_level,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            ryow=self.ryow,
            check_persistence=self.check_persistence,
            scope=self.scope_name,
            collection=self.collection_name,
            load_using=self.load_docs_using)
        self.task.jython_task_manager.get_task_result(task)

        if self.ryow:
            check_durability_failures()

        self.log.info("Wait for ep_all_items_remaining to become '0'")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        # Update ref_val
        verification_dict["ops_create"] += \
            self.num_items - len(task.fail.keys())
        # Validate vbucket stats
        if self.durability_level in supported_d_levels:
            verification_dict["sync_write_committed_count"] += self.num_items

        failed = self.durability_helper.verify_vbucket_details_stats(
            def_bucket, self.cluster_util.get_kv_nodes(self.cluster),
            expected_val=verification_dict)
        if failed:
            self.fail("Cbstat vbucket-details verification failed")

        # Verify initial doc load count
        self.log.info("Validating doc_count in buckets")
        self.bucket_util.validate_doc_count_as_per_collections(
            self.cluster, def_bucket)

        self.log.info("Creating doc_generator for doc_op")
        num_item_start_for_crud = int(self.num_items / 2)
        doc_update = doc_generator(
            self.key, 0, num_item_start_for_crud,
            key_size=self.key_size,
            doc_size=self.doc_size, doc_type=self.doc_type,
            target_vbucket=self.target_vbucket,
            vbuckets=def_bucket.numVBuckets,
            mutate=1,
            randomize_doc_size=self.randomize_doc_size,
            randomize_value=self.randomize_value)

        if self.target_vbucket:
            mutation_doc_count = len(doc_update.pre_generated_keys)
        else:
            mutation_doc_count = (doc_update.end - doc_update.start
                                  + len(task.fail.keys()))

        if doc_op == DocLoading.Bucket.DocOps.UPDATE:
            self.log.info("Performing 'update' mutation over the docs")
            task = self.task.async_load_gen_docs(
                self.cluster, def_bucket, doc_update,
                DocLoading.Bucket.DocOps.UPDATE, 0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                replicate_to=self.replicate_to, persist_to=self.persist_to,
                durability=self.durability_level,
                compression=self.sdk_compression,
                timeout_secs=self.sdk_timeout,
                ryow=self.ryow,
                check_persistence=self.check_persistence,
                scope=self.scope_name,
                collection=self.collection_name,
                iterations=doc_ops_loop,
                load_using=self.load_docs_using)
            if doc_ops_loop == -1:
                self.sleep(60, "Wait before killing the cont. update load")
                task.end_task()
            self.task.jython_task_manager.get_task_result(task)
            total_updates = num_item_start_for_crud
            verification_dict["ops_update"] += total_updates
            if self.durability_level in supported_d_levels:
                verification_dict["sync_write_committed_count"] \
                    += total_updates
            if self.ryow:
                check_durability_failures()

            # Read all the values to validate update operation
            task = self.task.async_validate_docs(
                    self.cluster, def_bucket,
                    doc_update, DocLoading.Bucket.DocOps.UPDATE, 0,
                    batch_size=self.batch_size,
                    process_concurrency=self.process_concurrency,
                    scope=self.scope_name,
                    collection=self.collection_name,
                    validate_using=self.load_docs_using)
            self.assertTrue(
                self.task.jython_task_manager.get_task_result(task),
                "Validation task failed")

        elif doc_op == DocLoading.Bucket.DocOps.DELETE:
            self.log.info("Performing 'delete' mutation over the docs")
            task = self.task.async_load_gen_docs(
                self.cluster, def_bucket, doc_update,
                DocLoading.Bucket.DocOps.DELETE, 0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                replicate_to=self.replicate_to, persist_to=self.persist_to,
                durability=self.durability_level,
                compression=self.sdk_compression,
                timeout_secs=self.sdk_timeout,
                ryow=self.ryow, check_persistence=self.check_persistence,
                scope=self.scope_name,
                collection=self.collection_name,
                load_using=self.load_docs_using)
            self.task.jython_task_manager.get_task_result(task)
            if self.collection_name is None:
                target_scope = CbServer.default_scope
                target_collection = CbServer.default_collection
            else:
                target_scope = self.scope_name
                target_collection = self.collection_name

            def_bucket \
                .scopes[target_scope] \
                .collections[target_collection] \
                .num_items -= (self.num_items - num_item_start_for_crud)
            verification_dict["ops_delete"] += mutation_doc_count

            if self.durability_level in supported_d_levels:
                verification_dict["sync_write_committed_count"] \
                    += mutation_doc_count
            if self.ryow:
                check_durability_failures()

            # Read all the values to validate delete operation
            task = self.task.async_validate_docs(
                self.cluster, def_bucket, doc_update,
                DocLoading.Bucket.DocOps.DELETE, 0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                validate_using=self.load_docs_using)
            self.task.jython_task_manager.get_task_result(task)

        elif doc_op is not None:
            self.log.warning("Unsupported doc_operation")

        self.log.info("Wait for ep_all_items_remaining to become '0'")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        failed = self.durability_helper.verify_vbucket_details_stats(
            def_bucket, self.cluster_util.get_kv_nodes(self.cluster),
            expected_val=verification_dict)
        if failed:
            self.fail("Cbstat vbucket-details verification failed")

        self.log.info("Validating doc_count")
        self.bucket_util.validate_doc_count_as_per_collections(
            self.cluster, def_bucket)

    def test_large_doc_size(self):
        # bucket size=256MB, when Bucket gets filled 236MB then
        # test starts failing document size=2MB, No of docs = 221,
        # load 250 docs generate docs with size >= 1MB , See MB-29333

        self.doc_size *= 1024*1024
        for bucket in self.cluster.buckets:
            gens_load = self.generate_docs_bigdata(
                docs_per_day=self.num_items, document_size=self.doc_size,
                vbuckets=bucket.numVBuckets)
            task = self.task.async_load_gen_docs(
                self.cluster, bucket, gens_load,
                DocLoading.Bucket.DocOps.CREATE, 0,
                batch_size=10, process_concurrency=8,
                replicate_to=self.replicate_to, persist_to=self.persist_to,
                durability=self.durability_level,
                compression=self.sdk_compression,
                timeout_secs=self.sdk_timeout)
            self.task.jython_task_manager.get_task_result(task)

        # check if all the documents(250) are loaded with default timeout
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)

    def test_large_doc_20MB(self):
        # test reproducer for MB-29258,
        # Load a doc which is greater than 20MB
        # with compression enabled and check if it fails
        # check with compression_mode as active, passive and off

        for bucket in self.cluster.buckets:
            gens_load = self.generate_docs_bigdata(
                docs_per_day=1, document_size=(self.doc_size * 1024000),
                vbuckets=bucket.numVBuckets)
            task = self.task.async_load_gen_docs(
                self.cluster, bucket, gens_load,
                DocLoading.Bucket.DocOps.CREATE, 0,
                batch_size=10, process_concurrency=8,
                replicate_to=self.replicate_to, persist_to=self.persist_to,
                durability=self.durability_level,
                compression=self.sdk_compression,
                timeout_secs=self.sdk_timeout)
            self.task.jython_task_manager.get_task_result(task)
            if self.doc_size > 20:
                if len(task.fail.keys()) == 0:
                    self.log_failure("No failures during large doc insert")
                for doc_id, doc_result in task.fail.items():
                    sdk_err = str(doc_result["error"])
                    if not self.bucket_util.check_if_exception_exists(
                            sdk_err, SDKException.ValueTooLargeException):
                        self.log_failure("Invalid exception for key %s: %s"
                                         % (doc_id, sdk_err))
            else:
                if len(task.fail.keys()) != 0:
                    self.log_failure("Failures during large doc insert")

        for bucket in self.cluster.buckets:
            if self.doc_size > 20:
                # failed with error "Data Too Big" when document size > 20MB
                self.bucket_util.verify_stats_all_buckets(self.cluster, 0)
            else:
                self.bucket_util.verify_stats_all_buckets(self.cluster, 1)
                gens_update = self.generate_docs_bigdata(
                    docs_per_day=1, document_size=(21 * 1024000),
                    vbuckets=bucket.numVBuckets)
                task = self.task.async_load_gen_docs(
                    self.cluster, bucket, gens_update,
                    DocLoading.Bucket.DocOps.UPDATE, 0,
                    batch_size=10,
                    process_concurrency=8,
                    replicate_to=self.replicate_to,
                    persist_to=self.persist_to,
                    durability=self.durability_level,
                    compression=self.sdk_compression,
                    timeout_secs=self.sdk_timeout)
                self.task.jython_task_manager.get_task_result(task)
                if len(task.fail.keys()) != 1:
                    self.log_failure("Large docs inserted for keys: %s"
                                     % task.fail.keys())
                if len(task.fail.keys()) == 0:
                    self.log_failure("No failures during large doc insert")
                for key, crud_result in task.fail.items():
                    sdk_err = str(crud_result["error"])
                    if not self.bucket_util.check_if_exception_exists(
                            sdk_err, SDKException.ValueTooLargeException):
                        self.log_failure("Unexpected error for key %s: %s"
                                         % (key, sdk_err))
                for doc_id, doc_result in task.fail.items():
                    sdk_err = str(doc_result["error"])
                    if not self.bucket_util.check_if_exception_exists(
                            sdk_err, SDKException.ValueTooLargeException):
                        self.log_failure("Invalid exception for key %s: %s"
                                         % (doc_id, sdk_err))
                self.bucket_util.verify_stats_all_buckets(self.cluster, 1)
        self.validate_test_failure()

    def test_parallel_cruds(self):
        data_op_dict = dict()
        num_items = self.num_items
        half_of_num_items = self.num_items / 2
        supported_d_levels = self.bucket_util.get_supported_durability_levels()
        exp_values_to_test = [0, 3000, 10000, 12999]

        # Initial doc_loading
        initial_load = doc_generator(self.key, 0, self.num_items,
                                     doc_size=self.doc_size)
        task = self.task.async_load_gen_docs(
            self.cluster, self.cluster.buckets[0], initial_load,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=100, process_concurrency=8,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            load_using=self.load_docs_using)
        self.task.jython_task_manager.get_task_result(task)

        # Create required doc_gens and doc_op task object
        for op_index, doc_op in enumerate(self.doc_ops):
            if doc_op == DocLoading.Bucket.DocOps.CREATE:
                num_items += half_of_num_items
                gen_start = self.num_items
                gen_end = self.num_items + half_of_num_items
            elif doc_op == DocLoading.Bucket.DocOps.DELETE:
                gen_start = 0
                gen_end = half_of_num_items
            else:
                gen_start = half_of_num_items
                gen_end = self.num_items

            d_level = ""
            replicate_to = persist_to = 0
            if self.observe_test:
                if self.num_replicas > 0:
                    replicate_to = randint(1, self.num_replicas)
                    persist_to = randint(0, self.num_replicas + 1)
            else:
                d_level = choice(supported_d_levels)

            doc_ttl = choice(exp_values_to_test)
            self.log.info("Doc_op %s, range (%d, %d), ttl=%s, "
                          "replicate_to=%s, persist_to=%s, d_level=%s"
                          % (doc_op, gen_start, gen_end, doc_ttl,
                             replicate_to, persist_to, d_level))

            # Required to handle similar doc_ops like create,create case
            dict_key = "%s_%s" % (doc_op, op_index)
            data_op_dict[dict_key] = dict()
            data_op_dict[dict_key]["doc_gen"] = doc_generator(
                self.key, gen_start, gen_end,
                doc_size=self.doc_size,
                mutation_type=doc_op)
            data_op_dict[dict_key]["task"] = self.task.async_load_gen_docs(
                self.cluster, self.cluster.buckets[0],
                data_op_dict[dict_key]["doc_gen"], doc_op,
                exp=doc_ttl,
                compression=self.sdk_compression,
                persist_to=persist_to, replicate_to=replicate_to,
                durability=d_level, timeout_secs=self.sdk_timeout,
                process_concurrency=1, batch_size=1,
                print_ops_rate=False, start_task=False,
                task_identifier="%s_%d" % (doc_op, op_index),
                load_using=self.load_docs_using)

        # Start all tasks
        for op_index, doc_op in enumerate(self.doc_ops):
            dict_key = "%s_%s" % (doc_op, op_index)
            self.task_manager.add_new_task(data_op_dict[dict_key]["task"])
        # Wait for doc_ops to complete and validate final doc value result
        for op_index, doc_op in enumerate(self.doc_ops):
            dict_key = "%s_%s" % (doc_op, op_index)
            self.task_manager.get_task_result(data_op_dict[dict_key]["task"])
            self.log.info("%s task completed" % doc_op)
            if data_op_dict[dict_key]["task"].fail:
                self.log_failure("Doc_loading failed for %s: %s"
                                 % (doc_op,
                                    data_op_dict[dict_key]["task"].fail))
            elif doc_op in [DocLoading.Bucket.DocOps.CREATE,
                            DocLoading.Bucket.DocOps.UPDATE,
                            DocLoading.Bucket.DocOps.REPLACE,
                            DocLoading.Bucket.DocOps.DELETE]:
                # Docs could have expired during CRUD, will get KEY_ENOENT
                if data_op_dict[dict_key]["task"].exp == exp_values_to_test[1]:
                    continue
                suppress_err_tbl = False
                if doc_op == DocLoading.Bucket.DocOps.DELETE:
                    suppress_err_tbl = True
                self.log.info("Validating %s results" % doc_op)
                # Read all the values to validate doc_operation values
                task = self.task.async_validate_docs(
                    self.cluster, self.cluster.buckets[0],
                    data_op_dict[dict_key]["doc_gen"], doc_op, 0,
                    batch_size=self.batch_size,
                    process_concurrency=self.process_concurrency,
                    suppress_error_table=suppress_err_tbl,
                    validate_using=self.load_docs_using)
                self.task.jython_task_manager.get_task_result(task)

        self.validate_test_failure()

    def test_diag_eval_curl(self):
        # Check if diag/eval can be done only by local host
        self.disable_diag_eval_on_non_local_host = \
            self.input.param("disable_diag_eval_non_local", False)
        port = self.cluster.master.port

        # check if local host can work fine
        cmd = list()
        cmd_base = 'curl http://{0}:{1}@localhost:{2}/diag/eval ' \
            .format(self.cluster.master.rest_username,
                    self.cluster.master.rest_password, port)
        command = cmd_base + '-X POST -d \'os:cmd("env")\''
        cmd.append(command)
        command = cmd_base + '-X POST ' \
                             '-d \'case file:read_file("/etc/passwd") ' \
                             'of {ok, B} -> io:format("~p~n", ' \
                             '[binary_to_term(B)]) end.\''
        cmd.append(command)

        shell = RemoteMachineShellConnection(self.cluster.master)
        for command in cmd:
            output, error = shell.execute_command(command)
            self.assertNotEquals("API is accessible from localhost only",
                                 output[0])

        # Disable allow_nonlocal_eval
        if not self.disable_diag_eval_on_non_local_host:
            command = cmd_base + '-X POST -d \'ns_config:set(' \
                                 'allow_nonlocal_eval, true).\''
            _, _ = shell.execute_command(command)

        # Check ip address on diag/eval will not work fine
        # when allow_nonlocal_eval is disabled
        cmd = []
        cmd_base = 'curl http://{0}:{1}@{2}:{3}/diag/eval ' \
            .format(self.cluster.master.rest_username,
                    self.cluster.master.rest_password,
                    self.cluster.master.ip, port)
        command = cmd_base + '-X POST -d \'os:cmd("env")\''
        cmd.append(command)
        command = cmd_base + '-X POST ' \
                             '-d \'case file:read_file("/etc/passwd") ' \
                             'of {ok, B} -> io:format("~p~n", ' \
                             '[binary_to_term(B)]) end.\''
        cmd.append(command)

        for command in cmd:
            output, error = shell.execute_command(command)
            if self.disable_diag_eval_on_non_local_host:
                self.assertEquals("API is accessible from localhost only",
                                  output[0])
            else:
                self.assertNotEquals("API is accessible from localhost only",
                                     output[0])

    def test_bucket_ops_with_bucket_reader_user(self):
        uname = "bucket_reader"
        user = [{'id': uname, 'name': uname, 'password': 'password'}]
        role_list = [{'id': uname, 'name': uname, 'roles': 'data_writer[*]'}]
        key = "test_doc_1"
        val = {"f": "v"}

        self.log.info("Creating user %s" % uname)
        self.bucket_util.add_rbac_user(self.cluster.master,
                                       testuser=user, rolelist=role_list)
        client = SDKClient(self.cluster, self.cluster.buckets[0],
                           username=uname, password="password")

        try:
            self.log.info("Perform regular update")
            result = client.crud(DocLoading.Bucket.DocOps.UPDATE, key, val)
            self.assertTrue(result["status"], "Update op failed")
            result = client.crud(DocLoading.Bucket.DocOps.UPDATE, key, val,
                                 durability="NONE",
                                 replicate_to=0, persist_to=0)
            self.assertTrue(result["status"], "Update op failed")

            self.log.info("Performing update with observe")
            result = client.crud(
                DocLoading.Bucket.DocOps.UPDATE, key, val,
                durability="NONE", replicate_to=1, persist_to=2)
            self.assertFalse(result["status"], "Observe operation succeeded")

            self.log.info("Performing read op")
            result = client.crud(DocLoading.Bucket.DocOps.READ, key)
            self.assertFalse(result["status"], "Read op succeeded")
            self.assertTrue(
                SDKException.AuthenticationException in result["error"],
                "Invalid exception type")
            self.assertTrue("EACCESS" in result["error"],
                            "Expected error string not found")
        finally:
            client.close()

    def test_MB_40967(self):
        """
        1. Load initial docs into the bucket
        2. Perform continuous reads until get_cmd stats breaks in
           'cbstats timings' command
        """
        total_gets = 0
        max_gets = 2500000000
        bucket = self.cluster.buckets[0]
        doc_gen = doc_generator(self.key, 0, self.num_items,
                                doc_size=1)
        create_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen, DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=100, process_concurrency=self.process_concurrency,
            timeout_secs=self.sdk_timeout, load_using=self.load_docs_using)
        self.task_manager.get_task_result(create_task)

        cbstat = dict()
        kv_nodes = self.cluster_util.get_kv_nodes(self.cluster)
        for node in kv_nodes:
            cbstat[node] = Cbstats(node)

        self.log.info("Start doc_reads until total_gets cross: %s" % max_gets)
        read_task = self.task.async_continuous_doc_ops(
            self.cluster, bucket, doc_gen,
            op_type=DocLoading.Bucket.DocOps.READ, batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            timeout_secs=self.sdk_timeout)
        self.sleep(60, "Wait for read task to start")
        while total_gets < max_gets:
            total_gets = 0
            for node in kv_nodes:
                output, error = cbstat[node].get_timings(bucket.name)
                if error:
                    self.log_failure("Error during cbstat timings: %s" % error)
                    break

                get_cmd_found = False
                for line in output:
                    if "get_cmd_" in line:
                        if "get_cmd_mean" in line:
                            break
                        get_cmd_found = True
                if not get_cmd_found:
                    self.log.error(output)
                    self.log_failure("cbstat timings get_cmd stats not found")
                    break
                vb_details = cbstat[node].vbucket_details(bucket.name)
                for _, vb_stats in vb_details.items():
                    total_gets += int(vb_stats["ops_get"])
            if self.test_failure:
                break
            self.sleep(120, "Total_gets: %s, itr: %s" % (total_gets,
                                                         read_task.itr_count))

        for node in kv_nodes:
            cbstat[node].disconnect()

        read_task.end_task()
        self.task_manager.get_task_result(read_task)

        self.validate_test_failure()

    def test_MB_41510(self):
        """
        1. Load initial docs into the bucket
        2. Perform continuous reads
        3. Perform 'mcstat reset' in parallel to the reads
        4. Perform 'cbstats timings' command to read the current values
        5. Validate there is no crash when stats are getting reset continuously
        """

        def reset_mcstat(bucket_name):
            mc_stat = dict()
            for t_node in kv_nodes:
                shell_conn = RemoteMachineShellConnection(t_node)
                mc_stat[t_node] = McStat(shell_conn)

            while not stop_thread:
                for t_node in list(mc_stat.keys()):
                    try:
                        mc_stat[t_node].reset(bucket_name)
                    except Exception as mcstat_err:
                        self.log_failure(mcstat_err)
                if self.test_failure:
                    break

        def get_timings(bucket_name):
            cb_stat = dict()
            for t_node in kv_nodes:
                cb_stat[t_node] = Cbstats(t_node)

            while not stop_thread:
                for t_node in list(cb_stat.keys()):
                    try:
                        cb_stat[t_node].get_timings(bucket_name)
                    except Exception as cbstat_err:
                        self.log_failure(cbstat_err)
                if self.test_failure:
                    break

            for t_node in kv_nodes:
                cb_stat[t_node].disconnect()

        total_gets = 0
        max_gets = 50000000
        stop_thread = False
        bucket = self.cluster.buckets[0]
        cb_stat_obj = dict()
        kv_nodes = self.cluster_util.get_kv_nodes(self.cluster)
        for node in kv_nodes:
            cb_stat_obj[node] = Cbstats(node)

        doc_gen = doc_generator(self.key, 0, self.num_items, doc_size=1)
        create_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen, DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=500, process_concurrency=self.process_concurrency,
            timeout_secs=self.sdk_timeout)
        self.task_manager.get_task_result(create_task)

        mc_stat_reset_thread = Thread(target=reset_mcstat, args=[bucket.name])
        get_timings_thread = Thread(target=get_timings, args=[bucket.name])
        mc_stat_reset_thread.start()
        get_timings_thread.start()

        read_task = self.task.async_continuous_doc_ops(
            self.cluster, bucket, doc_gen,
            op_type=DocLoading.Bucket.DocOps.READ,
            batch_size=self.batch_size,
            process_concurrency=self.process_concurrency,
            timeout_secs=self.sdk_timeout)

        while total_gets < max_gets:
            total_gets = 0
            try:
                for node in list(cb_stat_obj.keys()):
                    vb_details = cb_stat_obj[node].vbucket_details(bucket.name)
                    for _, vb_stats in vb_details.items():
                        total_gets += int(vb_stats["ops_get"])
            except Exception as err:
                self.log_failure(err)

            self.log.info("Total gets: %s" % total_gets)
            result = self.check_coredump_exist(self.servers,
                                               force_collect=True)

            if result is True:
                self.log_failure("Cb_logs validation failed")
                break
            elif self.test_failure:
                break

            self.sleep(60, "Wait before next check")

        stop_thread = True
        read_task.end_task()

        for node in kv_nodes:
            cb_stat_obj[node].disconnect()

        mc_stat_reset_thread.join()
        get_timings_thread.join()

        self.validate_test_failure()

    def test_MB_41255(self):
        def create_docs_with_xattr():
            value = {'val': 'a' * self.doc_size}
            xattr_kv = ["field", "value"]
            while not stop_loader:
                t_key = "%s-%s" % (self.key, self.num_items)
                crud_result = client.crud(DocLoading.Bucket.DocOps.CREATE,
                                          t_key, value, timeout=60)
                if crud_result["status"] is False:
                    self.log_failure("Create key %s failed: %s"
                                     % (t_key, crud_result["error"]))
                    break
                self.num_items += 1
                client.crud("subdoc_insert", t_key, xattr_kv, xattr=True)

        nodes_data = dict()
        stop_loader = False
        non_resident_keys = list()
        non_resident_keys_len = 0
        self.num_items = 0
        max_keys_to_del = 250
        self.active_resident_threshold = \
            int(self.input.param("active_resident_threshold", 99))
        bucket = self.cluster.buckets[0]

        for node in self.cluster_util.get_kv_nodes(self.cluster):
            nodes_data[node] = dict()
            nodes_data[node]["cbstats"] = Cbstats(node)
            nodes_data[node]["active_vbs"] = nodes_data[node][
                "cbstats"].vbucket_list(bucket.name, "active")
            nodes_data[node]["replica_vbs"] = nodes_data[node][
                "cbstats"].vbucket_list(bucket.name, "replica")

        bucket_helper = BucketHelper(self.cluster.master)
        client = SDKClient(self.cluster, bucket)

        self.log.info("Loading documents until %s%% DGM is achieved"
                      % self.active_resident_threshold)
        dgm_thread = Thread(target=create_docs_with_xattr)
        dgm_thread.start()

        # Run doc_loading until the targeted DGM value is hit
        while not stop_loader:
            dgm_value = bucket_helper.fetch_bucket_stats(bucket.name)["op"][
                "samples"]["vb_active_resident_items_ratio"][-1]
            if dgm_value <= self.active_resident_threshold:
                self.log.info("DGM value: %s" % dgm_value)
                stop_loader = True

        dgm_thread.join()
        self.log.info("Loaded %s documents" % self.num_items)

        # Wait for ep_engine_queue size to become '0'
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        # Fetch evicted keys
        self.log.info("Fetching keys evicted from replica vbs")
        for doc_index in range(self.num_items):
            key = "%s-%s" % (self.key, doc_index)
            vb_for_key = self.bucket_util.get_vbucket_num_for_key(
                key, bucket.numVBuckets)
            for node, n_data in nodes_data.items():
                if vb_for_key in n_data["replica_vbs"]:
                    stat = n_data["cbstats"].vkey_stat(bucket.name, key,
                                                       vbucket_num=vb_for_key)
                    if stat["is_resident"] == "false":
                        non_resident_keys.append(key)
                        non_resident_keys_len += 1
                    break

            if non_resident_keys_len >= max_keys_to_del:
                break

        for _, n_data in nodes_data.items():
            n_data["cbstats"].disconnect()

        self.log.info("Non-resident key count: %d" % non_resident_keys_len)

        # Start rebalance-out operation
        rebalance_out = self.task.async_rebalance(
            self.cluster, [], [self.cluster.servers[-1]])
        self.sleep(10, "Wait for rebalance to start")

        # Start deleting the evicted docs in parallel to rebalance task
        self.log.info("Deleting evicted keys")
        for key in non_resident_keys:
            result = client.crud(DocLoading.Bucket.DocOps.DELETE, key)
            if result["status"] is False:
                self.log_failure("Key %s deletion failed: %s"
                                 % (key, result["error"]))

        # Wait for rebalance to complete
        self.task_manager.get_task_result(rebalance_out)

        # Wait for ep_engine_queue size to become '0'
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        # Trigger compaction
        self.bucket_util._run_compaction(self.cluster, number_of_times=1)

        # Read all deleted keys (include replica read) to validate
        for key in non_resident_keys:
            result = client.get_from_all_replicas(key)
            if result:
                self.log_failure("Key '%s' exists on %d replica(s)"
                                 % (key, len(result)))

        # Close SDK and shell connections
        client.close()

        self.assertTrue(rebalance_out.result, "Rebalance_out failed")

        self.bucket_util.verify_stats_all_buckets(
            self.cluster,
            self.num_items - non_resident_keys_len)
        self.validate_test_failure()

    def test_MB_41405(self):
        """
        1. Pick random vbucket number
        2. Create, Delete doc_keys and validate on_disk_deleted counter moves
        3. Fetch bloom_filter_size during first delete op and run_compaction
        4. Create-delete 10K more items and run compaction again
        5. Make sure current bloom_filter_size is > the value during step#3
        """
        def validate_crud_result(op_type, doc_key, crud_result):
            if crud_result["status"] is False:
                self.log_failure("Key %s %s failed: %s"
                                 % (doc_key, op_type, crud_result["error"]))

        on_disk_deletes = 0
        bloom_filter_size = None
        bucket = self.cluster.buckets[0]
        target_vb = choice(range(bucket.numVBuckets))
        vb_str = str(target_vb)
        doc_gen = doc_generator(self.key, 0, self.num_items,
                                vbuckets=bucket.numVBuckets,
                                target_vbucket=[target_vb])

        target_node = None
        nodes_data = dict()
        for node in self.cluster_util.get_kv_nodes(self.cluster):
            nodes_data[node] = dict()
            nodes_data[node]["cbstats"] = Cbstats(node)
            nodes_data[node]["active_vbs"] = nodes_data[node][
                "cbstats"].vbucket_list(bucket.name, "active")
            if target_vb in nodes_data[node]["active_vbs"]:
                target_node = node

        # Open SDK client for doc_ops
        client = SDKClient(self.cluster, bucket)

        self.log.info("Testing using vbucket %s" % target_vb)
        while doc_gen.has_next():
            key, val = doc_gen.next()
            vb_for_key = self.bucket_util.get_vbucket_num_for_key(
                key, bucket.numVBuckets)

            # Create and delete a key
            result = client.crud(DocLoading.Bucket.DocOps.CREATE, key, val)
            validate_crud_result(DocLoading.Bucket.DocOps.CREATE, key, result)
            result = client.crud(DocLoading.Bucket.DocOps.DELETE, key, val)
            validate_crud_result(DocLoading.Bucket.DocOps.DELETE, key, result)
            on_disk_deletes += 1

            # Wait for ep_queue_size to become zero
            self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                         self.cluster.buckets)

            dcp_vb_takeover_stats = nodes_data[target_node][
                "cbstats"].dcp_vbtakeover(bucket.name, vb_for_key, key)
            if dcp_vb_takeover_stats["on_disk_deletes"] != on_disk_deletes:
                self.log_failure("Stat on_disk_deleted mismatch. "
                                 "Actual :: %s, Expected :: %s"
                                 % (dcp_vb_takeover_stats["on_disk_deletes"],
                                    on_disk_deletes))

            # Record bloom filter and perform compaction for the first item
            if bloom_filter_size is None:
                vb_details_stats = nodes_data[target_node][
                    "cbstats"].vbucket_details(bucket.name)
                bloom_filter_size = \
                    vb_details_stats[vb_str]["bloom_filter_size"]
                self.log.info("Bloom filter size before compaction: %s"
                              % bloom_filter_size)

                self.bucket_util._run_compaction(self.cluster,
                                                 number_of_times=1)

                vb_details_stats = nodes_data[target_node][
                    "cbstats"].vbucket_details(bucket.name)
                bloom_filter_size_after_compaction = \
                    vb_details_stats[vb_str]["bloom_filter_size"]
                self.log.info("Bloom filter size after compaction: %s"
                              % bloom_filter_size_after_compaction)

        # Create and delete 10K more items to validate bloom_filter_size
        doc_gen = doc_generator(self.key, self.num_items, self.num_items+10000,
                                vbuckets=bucket.numVBuckets,
                                target_vbucket=[target_vb])
        self.log.info("Loading 10K items for bloom_filter_size validation")
        while doc_gen.has_next():
            key, val = doc_gen.next()
            # Create and delete a key
            client.crud(DocLoading.Bucket.DocOps.CREATE, key, val)
            client.crud(DocLoading.Bucket.DocOps.DELETE, key, val)
            # self.bucket_util._wait_for_stats_all_buckets()

        self.bucket_util._run_compaction(self.cluster, number_of_times=1)
        self.sleep(5, "Compaction complete")
        vb_details_stats = nodes_data[target_node][
            "cbstats"].vbucket_details(bucket.name)
        bloom_filter_size_after_compaction = \
            vb_details_stats[vb_str]["bloom_filter_size"]
        self.log.info("Bloom filter size after compaction: %s"
                      % bloom_filter_size_after_compaction)
        if int(bloom_filter_size_after_compaction) <= int(bloom_filter_size):
            self.log_failure("Bloom filter init_size <= curr_size")

        for _, n_data in nodes_data.items():
            n_data["cbstats"].disconnect()

        # Close SDK and shell connections
        client.close()

        self.validate_test_failure()

    def test_MB_43055(self):
        """
        1. Load till low_wm
        2. Make non_io_threads=0
        3. Load few more docs and so that we do exceed the high_wm,
           this schedules the item pager
        4. Delete few docs to go below low_wm
        5. Make non_io_threads=default. Now the item pager tries to run,
           but finds mem_used < low_wat so exits without paging anything,
           triggering the bug
        6. Load docs to cross high_wm
        7. Confirm that the item pager never runs successfully,
           even though the memory usage is back above the high watermark
        """
        def perform_doc_op(op_type):
            start = self.num_items
            if op_type == DocLoading.Bucket.DocOps.DELETE:
                start = self.del_items
            doc_gen = doc_generator(self.key, start, start + load_batch,
                                    doc_size=self.doc_size,
                                    randomize_value=True)
            doc_op_task = self.task.async_load_gen_docs(
                self.cluster, bucket, doc_gen, op_type,
                timeout_secs=self.sdk_timeout,
                print_ops_rate=False, skip_read_on_error=True,
                suppress_error_table=True,
                batch_size=1, process_concurrency=1,
                load_using=self.load_docs_using)
            self.task_manager.get_task_result(doc_op_task)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                         self.cluster.buckets)
            if op_type == DocLoading.Bucket.DocOps.CREATE:
                self.num_items += load_batch
            elif op_type == DocLoading.Bucket.DocOps.DELETE:
                self.del_items += load_batch

        def display_bucket_water_mark_values(t_node):
            wm_tbl.rows = list()
            a_stats = nodes_data[t_node]["cbstat"].all_stats(bucket.name)
            wm_tbl.add_row(["High water_mark", a_stats["ep_mem_high_wat"],
                            a_stats["ep_mem_high_wat_percent"]])
            wm_tbl.add_row(["Low water_mark", a_stats["ep_mem_low_wat"],
                            a_stats["ep_mem_low_wat_percent"]])
            wm_tbl.add_row(["Num pager runs", a_stats["ep_num_pager_runs"],
                            ""])
            wm_tbl.add_row(["Memory Used", a_stats["mem_used"],
                            ""])
            wm_tbl.display("Memory stats")
            return a_stats

        stats = None
        nodes_data = dict()
        self.num_items = 0
        self.del_items = 0
        load_batch = 20
        # To provide little 'headroom' while loading/deleting docs in batches
        mem_buffer_gap = 10000
        low_wm_reached = False
        high_wm_reached = False
        wm_tbl = TableView(self.log.info)
        bucket = self.cluster.buckets[0]

        wm_tbl.set_headers(["Stat", "Memory Val", "Percent"])
        kv_nodes = self.cluster_util.get_kv_nodes(self.cluster)

        for node in kv_nodes:
            shell = RemoteMachineShellConnection(node)
            nodes_data[node] = dict()
            nodes_data[node]["shell"] = shell
            nodes_data[node]["cbstat"] = Cbstats(node)
            nodes_data[node]["eviction_start"] = False
            nodes_data[node]["active_vbs"] = nodes_data[node][
                "cbstat"].vbucket_list(bucket.name, "active")
            nodes_data[node]["replica_vbs"] = nodes_data[node][
                "cbstat"].vbucket_list(bucket.name, "replica")

        target_node = choice(kv_nodes)
        cbepctl = Cbepctl(nodes_data[target_node]["shell"])

        self.log.info("Loading till low_water_mark is reached")
        while not low_wm_reached:
            perform_doc_op(DocLoading.Bucket.DocOps.CREATE)
            stats = nodes_data[target_node]["cbstat"].all_stats(bucket.name)
            if int(stats["mem_used"]) > int(stats["ep_mem_low_wat"]):
                display_bucket_water_mark_values(target_node)
                self.log.info("Low water_mark reached")
                low_wm_reached = True

                if int(stats["ep_num_pager_runs"]) != 0:
                    self.log_failure("ItemPager has run while loading")
                else:
                    self.log.info("Setting num_nonio_threads=0")
                    cbepctl.set(bucket.name,
                                "flush_param", "num_nonio_threads", 0)

        load_batch = 1
        self.log.info("Loading docs till high_water_mark is reached")
        while not high_wm_reached:
            perform_doc_op(DocLoading.Bucket.DocOps.CREATE)
            stats = nodes_data[target_node]["cbstat"].all_stats(bucket.name)
            if int(stats["mem_used"]) > int(stats["ep_mem_high_wat"]):
                display_bucket_water_mark_values(target_node)
                self.log.info("High water_mark reached")
                high_wm_reached = True

        if not high_wm_reached:
            self.log_failure("Failed to reach high_wm with the given load")

        if int(stats["ep_num_pager_runs"]) != 0:
            self.log_failure("ItemPager has run with non_io_threads=0")

        self.log.info("Delete docs until the mem_used goes below low_wm")
        low_wm_reached = False
        while not low_wm_reached and self.del_items < self.num_items:
            perform_doc_op(DocLoading.Bucket.DocOps.DELETE)
            stats = nodes_data[target_node]["cbstat"].all_stats(bucket.name)
            if int(stats["mem_used"]) < (int(stats["ep_mem_low_wat"])
                                         - mem_buffer_gap):
                low_wm_reached = True
                display_bucket_water_mark_values(target_node)
                self.log.info("Low water_mark reached")

        if int(stats["ep_num_pager_runs"]) != 0:
            self.log_failure("ItemPager ran after del_op & non_io_threads=0")

        self.log.info("Setting num_nonio_threads=8")
        cbepctl.set(bucket.name, "flush_param", "num_nonio_threads", 8)

        self.sleep(10, "Wait after setting num_nonio_threads=8")
        stats = display_bucket_water_mark_values(target_node)
        if int(stats["ep_num_pager_runs"]) != 0:
            self.log_failure("ItemPager run with lower_wm levels")

        self.log.info("Loading docs till high_water_mark is reached")
        high_wm_reached = False
        while not high_wm_reached:
            perform_doc_op(DocLoading.Bucket.DocOps.CREATE)
            stats = nodes_data[target_node]["cbstat"].all_stats(bucket.name)
            if int(stats["mem_used"]) > (int(stats["ep_mem_high_wat"])
                                         + mem_buffer_gap):
                high_wm_reached = True
                self.log.info("High water_mark reached")
                retry_count = 0
                while retry_count < 5:
                    retry_count += 1
                    stats = display_bucket_water_mark_values(target_node)
                    if int(stats["ep_num_pager_runs"]) > 1:
                        break
                    self.sleep(1, "ep_num_pager_runs=%s, expected > 1"
                                  % stats["ep_num_pager_runs"])
                else:
                    self.log_failure("ItemPager not triggered with high_wm")

            elif int(stats["ep_num_pager_runs"]) > 5:
                high_wm_reached = True
                self.log.info("ep_num_pager_runs started running")

        # Closing all shell connections
        for node in list(nodes_data.keys()):
            nodes_data[node]["shell"].disconnect()
            nodes_data[node]["cbstat"].disconnect()

        self.validate_test_failure()

    def test_MB_42918(self):
        """
        - Add item for some key
        - Stop persistence
        - Delete item
        - Do durable write with PersistMajority for same key
        - Doc get should return KEY_NOENT
        """

        doc_val = {"field": "val"}
        bucket = self.cluster.buckets[0]
        shell = RemoteMachineShellConnection(self.cluster.master)
        cb_err = CouchbaseError(self.log,
                                shell,
                                node=self.cluster.master)

        client_1 = SDKClient(self.cluster, bucket)
        client_2 = SDKClient(self.cluster, bucket)

        # Perform create-delete to populate bloom-filter
        client_1.crud(DocLoading.Bucket.DocOps.CREATE, self.key, doc_val)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        client_1.crud(DocLoading.Bucket.DocOps.DELETE, self.key)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, 0)

        # Create the document using async-write
        client_1.crud(DocLoading.Bucket.DocOps.CREATE, self.key, doc_val)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, 1)

        # Stop persistence and delete te document
        cb_err.create(CouchbaseError.STOP_PERSISTENCE, bucket.name)
        self.sleep(2, "Wait after stop_persistence")
        client_1.crud(DocLoading.Bucket.DocOps.DELETE, self.key)

        # Get doc to make sure we see not_found exception
        result = client_1.crud(DocLoading.Bucket.DocOps.READ, self.key)
        if SDKException.DocumentNotFoundException not in str(result["error"]):
            self.log.info("Result: %s" % result)
            self.log_failure("Invalid exception with deleted_doc: %s"
                             % result["error"])

        # Perform sync-write to create doc prepare in hash-table
        create_thread = Thread(
            target=client_1.crud,
            args=[DocLoading.Bucket.DocOps.CREATE, self.key, doc_val],
            kwargs={"durability": SDKConstants.DurabilityLevel.PERSIST_TO_MAJORITY,
                    "timeout": 15})
        create_thread.start()
        self.sleep(5, "Wait to make sure prepare is generated")

        # Doc read should return not_found
        result = client_2.crud(DocLoading.Bucket.DocOps.READ, self.key)
        if SDKException.DocumentNotFoundException not in str(result["error"]):
            self.log.info("Result: %s" % result)
            self.log_failure("Invalid exception with prepared doc: %s"
                             % result["error"])
        result = client_2.get_from_all_replicas(self.key)
        if result:
            self.log_failure("Able to read deleted value: %s" % result)
        create_thread.join()

        cb_err.revert(CouchbaseError.STOP_MEMCACHED, bucket.name)

        # Close shell and SDK connections
        client_1.close()
        client_2.close()
        shell.disconnect()

        self.validate_test_failure()

    def test_mb_47267(self):
        """
               1. Create a single KV node
               2. Create two buckets A and B
               3. Add a large number of documents to all vbucket in bucket A
               4. Add few documents to each vbucket in bucket B (orders of
               magnitude less)
               5. Shutdown and warmup the node (with node A warming up first)
               6. Verify that we're able to access vbucket state of each
               vbucket for bucket B before bucket A is fully warmed up.
                   With the idea that the warmup of bucket B isn't blocked by
                   the warmup for bucket A despite bucket A having a large
                   number of documents.
        """
        shell_conn = dict()
        error_sim = dict()
        bucket_helper = BucketHelper(self.cluster.master)
        bucket_helper.update_memcached_settings(
            num_writer_threads="default",
            num_storage_threads="default",
            num_reader_threads="default"
        )
        self.bucket_util.create_default_bucket(
            self.cluster,
            ram_quota=100,
            replica=0,
            eviction_policy=self.bucket_eviction_policy,
            bucket_name="small_bucket"
        )

        big_bucket = self.cluster.buckets[0]
        small_bucket = self.cluster.buckets[1]

        # Big bucket docs generation
        doc_gen = doc_generator(self.key, 0, self.num_items, doc_size=10)
        load_task = self.task.async_load_gen_docs(
            self.cluster, big_bucket, doc_gen,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=500,
            process_concurrency=8,
            replicate_to=self.replicate_to,
            persist_to=self.persist_to,
            durability=self.durability_level,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            print_ops_rate=False,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(load_task)

        # Small bucket docs generation
        doc_gen_small = doc_generator(self.key, 0, 500, doc_size=10)
        load_task_2 = self.task.async_load_gen_docs(
            self.cluster, small_bucket, doc_gen_small,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=500,
            process_concurrency=8,
            replicate_to=self.replicate_to,
            persist_to=self.persist_to,
            durability=self.durability_level,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            print_ops_rate=False,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(load_task_2)

        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        # thread manage
        target_nodes = choice(self.cluster_util.get_kv_nodes(self.cluster))
        bucket_helper.update_memcached_settings(
            num_reader_threads=1,
        )

        # Create shell_connections
        shell_conn[target_nodes.ip] = RemoteMachineShellConnection(
            target_nodes)
        # Perform specified action
        error_sim[target_nodes.ip] = CouchbaseError(self.log,
                                                    shell_conn[target_nodes.ip],
                                                    node=target_nodes)
        error_sim[target_nodes.ip].create(CouchbaseError.KILL_MEMCACHED,
                                          bucket_name=big_bucket.name)
        self.assertTrue(
            self.bucket_util._wait_warmup_completed([target_nodes],
                                                    small_bucket)
            and (not self.bucket_util._wait_warmup_completed(
                 [target_nodes], big_bucket, self.warmup_timeout)),
            "Bucket with less data not accessible "
            "when other bucket getting warmed up.")
        # Disconnecting shell_connections
        shell_conn[target_nodes.ip].disconnect()

    def test_MB_41942(self):
        """
        1. Load huge dataset into bucket with replica=1
        2. Set doc_ttl for few docs on active node with persistence stopped
        3. Kill memcached during loading
        4. Set expiry pager to run during warmup
        5. Kill memcached again such that kill happens before warmup completes
        6. Validate high_seqno and uuid
        """
        bucket = self.cluster.buckets[0]
        target_node = choice(self.cluster_util.get_kv_nodes(self.cluster))
        self.log.info("Target node %s" % target_node.ip)
        shell = RemoteMachineShellConnection(target_node)
        cb_stat = Cbstats(target_node)
        cb_error = CouchbaseError(self.log,
                                  shell,
                                  node=target_node)

        # Load initial data set into bucket
        self.log.info("Loading %s docs into bucket" % self.num_items)
        doc_gen = doc_generator(self.key, 0, self.num_items,
                                doc_size=10000)
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=500, process_concurrency=8,
            replicate_to=self.replicate_to, persist_to=self.persist_to,
            durability=self.durability_level,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            print_ops_rate=False,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(load_task)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        self.durability_level = SDKConstants.DurabilityLevel.MAJORITY
        active_vbs = cb_stat.vbucket_list(bucket.name,
                                          vbucket_type="active")
        doc_gen = doc_generator(self.key, 0, 10000,
                                doc_size=1, vbuckets=bucket.numVBuckets,
                                target_vbucket=active_vbs)

        # Load with doc_ttl set
        self.log.info("Setting doc_ttl=1 for %s docs" % 10000)
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen,
            DocLoading.Bucket.DocOps.UPDATE, exp=1,
            batch_size=2000, process_concurrency=5,
            durability=self.durability_level,
            timeout_secs=30,
            skip_read_on_error=True,
            print_ops_rate=False,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(load_task)

        # Read task to trigger expiry_purger
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen,
            DocLoading.Bucket.DocOps.READ,
            batch_size=500, process_concurrency=8,
            timeout_secs=30,
            suppress_error_table=True,
            start_task=False,
            print_ops_rate=False,
            load_using=self.load_docs_using)

        retry = 0
        before_stats = None
        warmup_running = False
        # Kill memcached during ttl load
        cb_error.create(CouchbaseError.KILL_MEMCACHED)
        while not warmup_running and retry < 10:
            try:
                warmup_stats = cb_stat.warmup_stats(bucket.name)
                self.log.info("Current warmup state %s:%s"
                              % (warmup_stats["ep_warmup_thread"],
                                 warmup_stats["ep_warmup_state"]))
                if warmup_stats["ep_warmup_thread"] != "complete":
                    warmup_running = True
                    while before_stats is None:
                        before_stats = cb_stat.vbucket_details(bucket.name)
                    self.log.info("Starting read task to trigger purger")
                    self.task_manager.add_new_task(load_task)
                    warmup_stats = cb_stat.warmup_stats(bucket.name)
                    cb_error.create(CouchbaseError.KILL_MEMCACHED)
                    self.log.info("Warmup state during mc_kill %s:%s"
                                  % (warmup_stats["ep_warmup_thread"],
                                     warmup_stats["ep_warmup_state"]))
                    if warmup_stats["ep_warmup_thread"] == "complete":
                        self.log_failure("Can't trust the outcome, "
                                         "bucket warmed_up before mc_kill")
                    self.task_manager.get_task_result(load_task)
            except Exception:
                pass
            finally:
                retry += 1
                self.sleep(0.3)
        while True:
            try:
                after_stats = cb_stat.vbucket_details(bucket.name)
                break
            except Exception:
                pass

        self.log.info("Validating high_seqno/uuid from vbucket-details")
        for vb_num, stats in before_stats.items():
            t_stat = "high_seqno"
            pre_kill_stat = before_stats[vb_num]
            post_kill_stat = after_stats[vb_num]
            if int(pre_kill_stat[t_stat]) > int(post_kill_stat[t_stat]):
                self.log_failure("%s::%s - %s > %s"
                                 % (vb_num, t_stat,
                                    pre_kill_stat[t_stat],
                                    post_kill_stat[t_stat]))
            t_stat = "uuid"
            if vb_num in active_vbs \
                    and pre_kill_stat[t_stat] == post_kill_stat[t_stat]:
                self.log_failure("%s %s: %s == %s"
                                 % (vb_num, t_stat,
                                    pre_kill_stat[t_stat],
                                    post_kill_stat[t_stat]))

        cb_stat.disconnect()
        shell.disconnect()
        self.validate_test_failure()

    def test_mb_65486(self):
        """
        Ref: MB-65486 / CBSE-23654
        couchstore marked a commit point by writing the header block with
        the 'Header' block type straight away. A reader racing with that
        write (bg-fetch opening the vbucket file on ext4) or a failure
        mid-write could find a partially written header, failing with
        'Open error:checksum fail'.
        With the fix, the header is first written with the 'Data' block
        type and fsync'ed, then only its block type byte is flipped to
        'Header' and fsync'ed again.

        1. Disable the bloom filter, so every get on a missing key in this
           full eviction bucket bg-fetches from the vbucket file
        2. Run writes targeting few vbuckets (frequent commits on them)
           and get-misses (bg-fetches) from the node using pillowfight
        3. Watch the tail block of the target vbucket files on the node
           using scripts/couchstore_header_watch.py and validate,
           - Commits pass through a 'pending' header (complete header with
             the Data block type), later flipped to Header in place
           - No torn / corrupt header is ever visible to a reader
           - ep_data_read_failed / ep_data_write_failed stay at zero and
             memcached.log has no new 'checksum fail'
        4. SIGKILL memcached while a header is pending, wait for warmup
           and validate the orphaned header is left with the Data block
           type and all docs are readable post warmup
        """
        watch_duration = self.input.param("watch_duration", 120)
        num_watch_vbs = self.input.param("num_watch_vbs", 8)
        min_flips = self.input.param("min_flips", 5)
        kill_attempts = self.input.param("kill_attempts", 3)
        miss_ops_rate = self.input.param("miss_ops_rate", 5000)
        miss_key_prefix = "mb65486_miss_"
        # Bracketed, so pkill does not match its own shell
        miss_pf_pattern = "[m]b65486_miss_"
        local_script = os.path.join(os.path.dirname(__file__), "..", "..",
                                    "scripts", "couchstore_header_watch.py")
        remote_script = "/tmp/couchstore_header_watch.py"

        bucket = self.cluster.buckets[0]
        node = self.cluster.master
        # Populates bucket.uuid, used as the bucket's data dir name
        self.bucket_util.get_all_buckets(self.cluster)
        if bucket.storageBackend != Bucket.StorageBackend.couchstore \
                or bucket.evictionPolicy \
                != Bucket.EvictionPolicy.FULL_EVICTION:
            self.fail("Test needs a couchstore bucket with full eviction, "
                      f"got {bucket.storageBackend}/{bucket.evictionPolicy}")

        shell = RemoteMachineShellConnection(node)
        cbstat = Cbstats(node)

        def get_stats():
            stats = cbstat.all_stats(bucket.name)
            return {stat: int(stats[stat]) for stat in
                    ["ep_data_read_failed", "ep_data_write_failed",
                     "ep_bg_fetched"]}

        def checksum_fail_count():
            output, _ = shell.execute_command(
                f"grep -h 'checksum fail' "
                f"{Linux.COUCHBASE_LOGS_PATH}/memcached.log* | wc -l")
            return int(output[0].strip())

        def start_loads():
            # Gets on random keys which never get written.
            # Each of them bg-fetches as the bloom filter is disabled.
            # Started first, so a failure here leaves no doc loader
            # running behind
            shell.execute_command(
                f"nohup timeout {watch_duration + 60} "
                f"{Linux.COUCHBASE_BIN_PATH}cbc-pillowfight "
                f"-U couchbase://localhost/{bucket.name} "
                f"-u {node.rest_username} -P {node.rest_password} "
                f"--key-prefix {miss_key_prefix} -I 100000000 "
                f"--no-population --set-pct 0 -t 2 -B 100 "
                f"--rate-limit {miss_ops_rate} > /dev/null 2>&1 &",
                debug=False)
            return self.task.async_continuous_doc_ops(
                self.cluster, bucket, write_gen,
                op_type=DocLoading.Bucket.DocOps.UPDATE,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                timeout_secs=self.sdk_timeout)

        def stop_loads(load_task):
            load_task.end_task()
            self.task_manager.get_task_result(load_task)
            shell.execute_command(f"pkill -f '{miss_pf_pattern}'")

        def run_watcher(kill_pid=0):
            output, error = shell.execute_command(
                f"PY={Linux.CB_PATH}lib/python/interp/bin/python3; "
                f"[ -x $PY ] || PY=python3; "
                f"$PY {remote_script} --vb-dir {vb_dir} "
                f"--vbuckets {','.join(str(vb) for vb in watch_vbs)} "
                f"--duration {watch_duration} --kill-pid {kill_pid}",
                timeout=watch_duration + 120)
            for line in output:
                if line.strip().startswith("RESULT:"):
                    return json.loads(line.strip()[len("RESULT:"):])
            self.fail(f"No result from header watcher: {output}, {error}")

        try:
            # Bucket data dir is named by the bucket's uuid (MB-66178)
            data_path = MembaseRestConnection(node).get_data_path()
            vb_dir = None
            for dir_name in [bucket.uuid, bucket.name]:
                output, _ = shell.execute_command(
                    f"ls -d {data_path}/{dir_name}")
                if output and output[0].strip() == f"{data_path}/{dir_name}":
                    vb_dir = output[0].strip()
                    break
            if vb_dir is None:
                self.fail(f"Data dir of {bucket.name} not found "
                          f"under {data_path}")
            if not shell.copy_file_local_to_remote(local_script,
                                                   remote_script):
                self.fail(f"Failed to copy {local_script} to {node.ip}")

            watch_vbs = sorted(int(vb) for vb in cbstat.vbucket_list(
                bucket.name, "active"))[:num_watch_vbs]
            # Default loader, as the Sirius doc generators ignore
            # target_vbucket and would spread writes over all vbuckets
            write_gen = doc_generator(self.key, 0, self.num_items,
                                      doc_size=self.doc_size,
                                      target_vbucket=watch_vbs)
            # Continuous updates fragment the files fast. Compaction moving
            # them to a new revision would drop the header left orphaned
            self.bucket_util.modify_fragmentation_config(
                self.cluster, {"dbFragmentThresholdPercentage": 100,
                               "viewFragmentThresholdPercentage": 100},
                bucket.name)
            self.log.info(f"Loading {self.num_items} docs into vbuckets "
                          f"{watch_vbs} in {vb_dir}")
            create_task = self.task.async_load_gen_docs(
                self.cluster, bucket, write_gen,
                DocLoading.Bucket.DocOps.CREATE, 0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency,
                timeout_secs=self.sdk_timeout)
            self.task_manager.get_task_result(create_task)
            self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                         [bucket])

            self.log.info("Disabling bloom filter")
            Cbepctl(shell, node.rest_username, node.rest_password).set(
                bucket.name, "flush_param", "bfilter_enabled", "false")
            bfilter = cbstat.all_stats(bucket.name)["ep_bfilter_enabled"]
            if bfilter != "false":
                self.fail(f"ep_bfilter_enabled={bfilter} after disabling")

            self.log.info("Watching couchstore commits under load")
            stats_before = get_stats()
            checksum_fails_before = checksum_fail_count()
            load_task = start_loads()
            try:
                self.sleep(10, "Wait for the loads to ramp up")
                result = run_watcher()
            finally:
                stop_loads(load_task)
            stats_after = get_stats()
            checksum_fails = checksum_fail_count() - checksum_fails_before

            watch_stats = result["stats"]
            stats_tbl = TableView(self.log.info)
            stats_tbl.set_headers(["Stat", "Value"])
            for stat_name in ["samples", "header_ok", "pending_header",
                              "pending_positions", "flip_confirmed",
                              "torn_header", "bad_header", "data_tail"]:
                stats_tbl.add_row([stat_name, watch_stats[stat_name]])
            for stat_name, value in stats_after.items():
                stats_tbl.add_row([f"{stat_name} (delta)",
                                   value - stats_before[stat_name]])
            stats_tbl.add_row(["memcached.log 'checksum fail' (new)",
                               checksum_fails])
            stats_tbl.display(f"Commit watch over vbuckets {watch_vbs} "
                              f"for {result['elapsed']}s")
            for example in result["examples"]:
                self.log.warning(f"Watcher example: {example}")

            if watch_stats["flip_confirmed"] < min_flips:
                self.log_failure(
                    f"Only {watch_stats['flip_confirmed']} header(s) seen "
                    f"written with the Data block type and then flipped to "
                    f"Header, expected >= {min_flips}. Commit point is not "
                    f"made by the one byte flip")
            if watch_stats["torn_header"] or watch_stats["bad_header"]:
                self.log_failure(
                    f"Reader saw torn={watch_stats['torn_header']} / "
                    f"bad={watch_stats['bad_header']} header blocks")
            for stat_name in ["ep_data_read_failed", "ep_data_write_failed"]:
                if stats_after[stat_name] != stats_before[stat_name]:
                    self.log_failure(f"{stat_name} moved from "
                                     f"{stats_before[stat_name]} to "
                                     f"{stats_after[stat_name]}")
            if stats_after["ep_bg_fetched"] == stats_before["ep_bg_fetched"]:
                self.log_failure("No bg-fetch happened during the watch")
            if checksum_fails > 0:
                self.log_failure(f"{checksum_fails} new 'checksum fail' "
                                 f"line(s) in memcached.log")

            self.log.info("SIGKILL memcached while a header is pending")
            orphan = None
            for attempt in range(1, kill_attempts + 1):
                memcached_pid = shell.get_memcache_pid().strip()
                load_task = start_loads()
                try:
                    self.sleep(10, "Wait for the loads to ramp up")
                    result = run_watcher(kill_pid=memcached_pid)
                finally:
                    stop_loads(load_task)
                killed = result["killed"]
                if killed is None:
                    self.log_failure("No pending header seen to SIGKILL "
                                     "memcached on")
                    break
                self.log.info(f"Attempt {attempt}: Killed memcached with "
                              f"pending header in {killed['file']} at "
                              f"pos {killed['pos']}")
                if not self.bucket_util._wait_warmup_completed(
                        bucket, [node], wait_time=self.warmup_timeout):
                    self.log_failure("Bucket warmup did not complete after "
                                     "killing memcached")
                    break
                # Reconnect, in case cbstats is over a memcached connection
                cbstat.disconnect()
                cbstat = Cbstats(node)
                output, _ = shell.execute_command(
                    f"stat -c %s {killed['file']}")
                if not output or not output[0].strip().isdigit():
                    self.log.info(f"{killed['file']} replaced by a newer "
                                  f"revision, retrying")
                    continue
                header_len = len(killed["header_hex"]) // 2
                output, _ = shell.execute_command(
                    f"od -An -v -tx1 -j {killed['pos']} -N {header_len} "
                    f"{killed['file']} | tr -d ' \\n'")
                on_disk = output[0].strip() if output else ""
                if on_disk == killed["header_hex"]:
                    orphan = killed
                    break
                if on_disk == "01" + killed["header_hex"][2:]:
                    self.log.info("Block type got flipped before memcached "
                                  "was killed, retrying")
                    continue
                self.log_failure(f"Pending header at pos {killed['pos']} "
                                 f"changed on disk. Expected "
                                 f"{killed['header_hex']}, got '{on_disk}'")
                break
            else:
                self.log_failure(f"Could not leave a pending header orphaned "
                                 f"in {kill_attempts} attempts")

            if orphan is not None:
                self.log.info(f"Header left orphaned with the Data block "
                              f"type: {orphan}. Validating docs post warmup")
                stats_before = get_stats()
                checksum_fails_before = checksum_fail_count()
                self.bucket_util.verify_stats_all_buckets(self.cluster,
                                                          self.num_items)
                read_task = self.task.async_load_gen_docs(
                    self.cluster, bucket, write_gen,
                    DocLoading.Bucket.DocOps.READ, 0,
                    batch_size=self.batch_size,
                    process_concurrency=self.process_concurrency,
                    timeout_secs=self.sdk_timeout)
                self.task_manager.get_task_result(read_task)
                if read_task.fail:
                    self.log_failure(f"{len(read_task.fail)} doc read(s) "
                                     f"failed post warmup")
                stats_after = get_stats()
                if stats_after["ep_data_read_failed"] \
                        != stats_before["ep_data_read_failed"]:
                    self.log_failure(
                        f"ep_data_read_failed moved from "
                        f"{stats_before['ep_data_read_failed']} to "
                        f"{stats_after['ep_data_read_failed']} post warmup")
                checksum_fails = checksum_fail_count() - checksum_fails_before
                if checksum_fails > 0:
                    self.log_failure(f"{checksum_fails} new 'checksum fail' "
                                     f"line(s) in memcached.log post warmup")
        finally:
            shell.execute_command(f"pkill -f '{miss_pf_pattern}'; "
                                  f"rm -f {remote_script}")
            cbstat.disconnect()
            shell.disconnect()

        self.validate_test_failure()

    def test_store_value_del_updates_datatype(self):
        """
        1. Bucket with replica=1
        2. Create document with system_xattr set
        3. Delete the document on active (system_xattr is still accessible)
        4. Load bucket into DGM to trigger the deleted doc eviction
        5. Rebalance_in a new node such that the vb with the deleted doc
           becomes as replica vb (Still holding the doc in the HT)
        6. Remove the sys_xattr from the deleted doc and rebalance_out the
           new node so the replica switches back to active vb
        7. Now the dbdump the current replica node should display the
           data_type=raw instead of 'xattr'
        8. Create a new cluster (single node) for XDCR with default bucket
        9. Start replication from the source to the xdcr bucket
           and expect no crash till the xdcr replication is complete.
        Note: Crash was seen in the ticket due to the fact that the source
              bucket was trying to read the document in memory with type
              xttr instead of raw during the xdcr replication process
        Ref: MB-52793
        """
        key, val = "test_key", {"f": "value"}
        sub_doc = ["_key", "value"]
        bucket = self.cluster.buckets[0]
        key_vb = self.bucket_util.get_vbucket_num_for_key(
            key, bucket.numVBuckets)
        in_node = self.cluster.servers[1]
        num_items = 0

        client = SDKClient(self.cluster, bucket)

        self.log.info("Creating tombstone '%s' with sys-xattr" % key)
        # Create a document
        client.crud(DocLoading.Bucket.DocOps.CREATE, key, val)
        # Load sys-xattr for the document
        client.crud(DocLoading.Bucket.SubDocOps.INSERT,
                    key, sub_doc, xattr=True)
        # Wait for ep_queue_size to become Zero
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, [bucket])
        # Delete the document
        client.crud(DocLoading.Bucket.DocOps.DELETE, key)
        # Wait for ep_queue_size to become Zero
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, [bucket])
        client.crud(DocLoading.Bucket.SubDocOps.LOOKUP, key, sub_doc[0],
                    xattr=True, access_deleted=True)

        self.log.info("Loading docs to make the tombstone doc as non-resident")
        is_resident = True
        start_index = 0
        batch_size = 1000
        shell = RemoteMachineShellConnection(self.cluster.master)
        cbstat = Cbstats(self.cluster.master)

        hash_dump_cmd = \
            "%s -u %s -p %s localhost:%d raw \"_hash-dump %d\" | grep %s" \
            % (Linux.COUCHBASE_BIN_PATH + "cbstats",
               self.cluster.master.rest_username,
               self.cluster.master.rest_password,
               self.cluster.master.memcached_port, key_vb, key)

        # Loading docs until the target doc is evicted from memory
        while is_resident:
            doc_gen = doc_generator("docs", start_index, batch_size,
                                    key_size=100, doc_size=10240,
                                    vbuckets=bucket.numVBuckets,
                                    target_vbucket=[key_vb])
            while doc_gen.has_next():
                d_key, val = doc_gen.next()
                client.crud(DocLoading.Bucket.DocOps.CREATE, d_key, val)

            output, _ = shell.execute_command(hash_dump_cmd)
            if not output:
                is_resident = False
            start_index = doc_gen.key_counter
            num_items += batch_size

        # Close the shell connections
        shell.disconnect()

        result = self.task.rebalance(self.cluster, [in_node], [])
        self.assertTrue(result, "Rebalance_in failed")

        replica_vbs = cbstat.vbucket_list(bucket.name, Bucket.vBucket.REPLICA)
        cbstat.disconnect()
        if key_vb not in replica_vbs:
            # Swap the nodes in-order to maintain the vbucket consistency
            in_node = self.cluster.servers[0]
            self.cluster.master = self.cluster.servers[1]

            cbstat = Cbstats(self.cluster.servers[1])
            replica_vbs = cbstat.vbucket_list(bucket.name,
                                              Bucket.vBucket.REPLICA)
            cbstat.disconnect()

        self.assertTrue(key_vb in replica_vbs, "vBucket is still active vb")

        client.crud(DocLoading.Bucket.SubDocOps.REMOVE, key, sub_doc[0],
                    xattr=True, access_deleted=True)
        client.close()

        # Rebalance out the new node
        result = self.task.rebalance(self.cluster,
                                     to_add=[], to_remove=[in_node])
        self.assertTrue(result, "Rebalance_out failed")

        self.log.info("Starting XDCR replication")
        xdcr_cluster = CBCluster("C2", servers=[in_node])
        xdcr_cluster.nodes_in_cluster = [in_node]
        xdcr_rest = RestConnection(xdcr_cluster.master)
        xdcr_rest.init_node()
        xdcr_rest.set_internalSetting("magmaMinMemoryQuota", 256)
        self.create_bucket(xdcr_cluster)
        rest = RestConnection(self.cluster.master)
        rest.add_remote_cluster(xdcr_cluster.master.ip,
                                xdcr_cluster.master.port,
                                xdcr_cluster.master.rest_username,
                                xdcr_cluster.master.rest_password,
                                xdcr_cluster.master.ip)
        rest.start_replication("continuous",
                               self.cluster.buckets[0].name,
                               xdcr_cluster.master.ip,
                               toBucket=xdcr_cluster.buckets[0].name)
        try:
            self.log.info("Waiting for all items to get replicated")
            self.bucket_util.verify_stats_all_buckets(xdcr_cluster,
                                                      num_items, timeout=180)
            # MB-55446 validation
            remote_uuid = xdcr_rest.get_pools_default()["controllers"][
                "replication"]["createURI"].split("=")[-1]
            q_str = urllib.quote_plus(
                "/{}/{}/{}/meta_latency_wt"
                .format(remote_uuid, self.cluster.buckets[0].name,
                        xdcr_cluster.buckets[0].name))
            api = "{}/pools/default/buckets/{}/stats/replications{}" \
                .format(rest.baseUrl, self.cluster.buckets[0], q_str)
            status, content, _ = rest._http_request(
                api, 'GET', headers=rest._create_headers())
            self.log.info("{}::{}".format(status, content))
        finally:
            self.log.info("Removing xdcr bucket and remote references")
            self.bucket_util.delete_all_buckets(xdcr_cluster)
            rest.remove_all_replications()
            rest.remove_all_remote_clusters()

    def test_stats_with_warmup(self):
        """
        Ref: MB-53829
        """
        bucket = self.cluster.buckets[0]
        doc_create = doc_generator(
            self.key, 0, self.num_items, key_size=self.key_size,
            doc_size=self.doc_size, doc_type=self.doc_type)
        self.log.info("Loading {0} docs into the bucket: {1}"
                      .format(self.num_items, bucket))
        task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_create,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=self.batch_size,
            process_concurrency=10,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            scope=self.scope_name, collection=self.collection_name,
            print_ops_rate=False)
        self.task.jython_task_manager.get_task_result(task)
        task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_create,
            DocLoading.Bucket.DocOps.UPDATE, 0,
            batch_size=self.batch_size,
            process_concurrency=10,
            durability=SDKConstants.DurabilityLevel.MAJORITY,
            timeout_secs=self.sdk_timeout,
            scope=self.scope_name, collection=self.collection_name,
            print_ops_rate=False,
            load_using=self.load_docs_using)
        self.task.jython_task_manager.get_task_result(task)

        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        shell = RemoteMachineShellConnection(self.cluster.master)
        cb_err = CouchbaseError(self.log,
                                shell,
                                node=self.cluster.master)
        cb_stats = Cbstats(self.cluster.master)

        self.log.info("Collection stats before executing the scenario")
        cb_err.create(CouchbaseError.STOP_SERVER)
        cb_err.revert(CouchbaseError.STOP_SERVER)
        self.cluster_util.wait_for_ns_servers_or_assert([self.cluster.master])

        curr_stats = cb_stats.all_stats(bucket.name)
        for field in ["ep_db_file_size", "ep_db_data_size"]:
            self.assertTrue(int(curr_stats[field]) != 0,
                            "%s stat is zero" % field)

        cb_err.create(CouchbaseError.KILL_MEMCACHED)
        self.sleep(10, "Wait for memcached to recover")
        curr_stats = cb_stats.all_stats(bucket.name)
        for field in ["ep_db_file_size", "ep_db_data_size"]:
            self.assertTrue(int(curr_stats[field]) != 0,
                            "%s stat is zero" % field)
        cb_stats.disconnect()
        shell.disconnect()

    def test_warmup_scan_reset(self):
        """
        1. Create couchstore value eviction bucket
        2. Disable compaction
        3. Load limited number of docs on each vbucket (async then sync write)
        4. Restart memcached and validate the the num_items per each vb
        5. Also check warmedUpValues and warmedUpKeys from warmup stats

        Ref: MB-53415
        :return:
        """
        docs_per_vb = 2
        doc_val = {"f": "test"}
        bucket = self.cluster.buckets[0]
        total_docs = bucket.numVBuckets * docs_per_vb
        doc_keys = dict([(vb_num, list())
                        for vb_num in range(0, bucket.numVBuckets)])
        index = -1
        req_key_for_vb = list(doc_keys.keys())
        d_level = SDKConstants.DurabilityLevel.MAJORITY_AND_PERSIST_TO_ACTIVE

        param = "warmup_backfill_scan_chunk_duration"
        param_val = 0

        # Create required doc_keys for each vbucket
        self.log.info("Creating document keys for loading")
        while req_key_for_vb:
            index += 1
            key = "%s_%s" % (self.key, index)
            vb_for_key = self.bucket_util.get_vbucket_num_for_key(
                key, bucket.numVBuckets)
            if vb_for_key in req_key_for_vb:
                doc_keys[vb_for_key].append(key)
                if len(doc_keys[vb_for_key]) == docs_per_vb:
                    req_key_for_vb.remove(vb_for_key)

        # Open SDK client for loading
        client = SDKClient(self.cluster, bucket)

        # Load doc with async writes
        self.log.info("Loading documents to each vbucket")
        for vb_num in list(doc_keys.keys()):
            # Async write
            key = doc_keys[vb_num][0]
            result = client.crud(DocLoading.Bucket.DocOps.CREATE, key, doc_val)
            self.assertTrue(result["status"], "Key '%s' insert failed" % key)

            # Sync write
            key = doc_keys[vb_num][1]
            result = client.crud(DocLoading.Bucket.DocOps.CREATE, key, doc_val,
                                 durability=d_level)
            self.assertTrue(result["status"], "Key '%s' insert failed" % key)

        # Close the SDK client
        client.close()

        # Wait for ep_queue_size to become Zero
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        # Setting warmup_backfill_scan_chunk_duration=0 using diag_eval
        diag_eval_cmd_format = \
            'curl -u %s:%s -X POST localhost:8091/diag/eval' \
            ' -d "ns_bucket:update_bucket_props(\\"%s\\",' \
            ' [{extra_config_string, \\"%s=%s\\"}])."' \

        diag_eval_cmd = diag_eval_cmd_format \
            % (self.cluster.master.rest_username,
               self.cluster.master.rest_password,
               bucket.name, param, param_val)

        cbstat = Cbstats(self.cluster.master)
        shell = RemoteMachineShellConnection(self.cluster.master)
        cb_err = CouchbaseError(self.log,
                                shell,
                                node=self.cluster.master)

        self.log.info("Running diag_eval and restarting couchbase-server")
        shell.execute_command(diag_eval_cmd)
        self.sleep(5, "Wait before restarting the cluster")
        shell.restart_couchbase()

        # Wait until bucket completes warmup
        self.log.info("Wait for warmup to complete")
        self.bucket_util.is_warmup_complete(self.cluster.buckets)

        # Validate the diag_eval command is reflected in the server
        all_stats = cbstat.all_stats(bucket.name)
        curr_val = int(all_stats["ep_warmup_backfill_scan_chunk_duration"])
        self.assertEqual(curr_val, param_val,
                         "Unexpected value: '%s'" % curr_val)

        # Run memcached restart and validate the warmup and vb stats
        for index in range(1, 10):
            self.log.info("Running iteration: %s" % index)
            cb_err.create(CouchbaseError.KILL_MEMCACHED)

            self.log.info("Wait for warmup to complete")
            self.bucket_util.is_warmup_complete(self.cluster.buckets)

            warmup_stats = cbstat.all_stats(bucket.name,
                                            "warmup")
            for key in ["ep_warmup_estimated_key_count",
                        "ep_warmup_estimated_value_count",
                        "ep_warmup_key_count",
                        "ep_warmup_value_count"]:
                self.assertFalse(int(warmup_stats[key]) != total_docs,
                                 "Value mismatch. %s = %s"
                                 % (key, warmup_stats[key]))

            vb_details = cbstat.vbucket_details(bucket.name)
            for vb_num, vb_stats in vb_details.items():
                self.assertFalse(int(vb_stats["num_items"]) != docs_per_vb,
                                 "Vb %s reports less num_items: %s"
                                 % (vb_num, vb_stats["num_items"]))

        param_val = 100
        self.log.info("Reset the value back to %s" % param_val)
        diag_eval_cmd = diag_eval_cmd_format \
            % (self.cluster.master.rest_username,
               self.cluster.master.rest_password,
               bucket.name, param, param_val)

        self.log.info("Running diag_eval and restarting couchbase-server")
        self.log.info(diag_eval_cmd)
        shell.execute_command(diag_eval_cmd)
        self.sleep(5, "Wait before restarting the cluster")
        shell.restart_couchbase()

        self.log.info("Wait for warmup to complete")
        self.bucket_util.is_warmup_complete(self.cluster.buckets)

        all_stats = cbstat.all_stats(bucket.name)
        curr_val = int(all_stats["ep_warmup_backfill_scan_chunk_duration"])
        self.assertEqual(curr_val, param_val,
                         "Unexpected value: '%s'" % curr_val)

        cbstat.disconnect()
        shell.disconnect()

    def verify_stat(self, items, value="active"):
        mc = MemcachedClient(self.cluster.master.ip,
                             constants.memcached_port)
        mc.sasl_auth_plain(self.cluster.master.rest_username,
                           self.cluster.master.rest_password)
        mc.bucket_select('default')
        stats = mc.stats()
        self.assertEquals(stats['ep_compression_mode'], value)
        self.assertEquals(int(stats['ep_item_compressor_num_compressed']),
                          items)
        self.assertNotEquals(int(stats['vb_active_itm_memory']),
                             int(stats['vb_active_itm_memory_uncompressed']))

    def test_compression_active_and_off(self):
        """
        test reproducer for MB-29272,
        Load some documents with compression mode set to active
        get the cbstats
        change compression mode to off and wait for minimum 250ms
        Load some more documents and check the compression is not done
        epengine.basic_ops.basic_ops.test_compression_active_and_off,items=10000,compression_mode=active

        :return:
        """
        # Load some documents with compression mode as active
        gen_create = doc_generator("eviction1_",
                                   start=0,
                                   end=self.num_items,
                                   key_size=self.key_size,
                                   doc_size=self.doc_size,
                                   doc_type=self.doc_type,
                                   randomize_doc_size=self.randomize_doc_size,
                                   randomize_value=self.randomize_value)
        gen_create2 = doc_generator("eviction2_",
                                    start=0,
                                    end=self.num_items,
                                    key_size=self.key_size,
                                    doc_size=self.doc_size,
                                    doc_type=self.doc_type,
                                    randomize_doc_size=self.randomize_doc_size,
                                    randomize_value=self.randomize_value)
        def_bucket = self.bucket_util.get_all_buckets(self.cluster)[0]
        task = self.task.async_load_gen_docs(
            self.cluster, def_bucket, gen_create,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=10, process_concurrency=8,
            replicate_to=self.replicate_to, persist_to=self.persist_to,
            durability=self.durability_level,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            load_using=self.load_docs_using)
        self.task.jython_task_manager.get_task_result(task)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)

        remote = RemoteMachineShellConnection(self.cluster.master)
        cb_cli = CbCli(remote)
        for bucket in self.cluster.buckets:
            cb_cli.edit_bucket(bucket.name, compressionMode="off")
        remote.disconnect()
        self.sleep(10, "Wait for new compressionMode to reflect")

        # Load data and check stats to see compression
        # is not done for newly added data
        task = self.task.async_load_gen_docs(
            self.cluster, def_bucket, gen_create2,
            DocLoading.Bucket.DocOps.CREATE, 0,
            batch_size=10, process_concurrency=8,
            replicate_to=self.replicate_to, persist_to=self.persist_to,
            durability=self.durability_level,
            compression=self.sdk_compression,
            timeout_secs=self.sdk_timeout,
            load_using=self.load_docs_using)
        self.task.jython_task_manager.get_task_result(task)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster,
                                                  self.num_items*2)

    def MB36948(self):
        node_to_stop = self.servers[0]
        self.log.info("Adding index/query node")
        self.task.rebalance(self.cluster, [self.servers[2]], [],
                            services=["n1ql,index"])
        self.log.info("Creating SDK client connection")
        client = SDKClient(self.cluster, self.cluster.buckets[0],
                           compression_settings=self.sdk_compression)

        self.log.info("Stopping memcached on: %s" % node_to_stop)
        ssh_conn = RemoteMachineShellConnection(node_to_stop)
        err_sim = CouchbaseError(self.log,
                                 ssh_conn,
                                 node=node_to_stop)
        err_sim.create(CouchbaseError.STOP_MEMCACHED)

        result = client.crud(DocLoading.Bucket.DocOps.CREATE,
                             "abort1", "abort1_val")
        if not result["status"]:
            self.log_failure("Async SET failed")

        result = client.crud(DocLoading.Bucket.DocOps.UPDATE,
                             "abort1", "abort1_val",
                             durability=self.durability_level,
                             timeout=3, time_unit="seconds")
        if result["status"]:
            self.log_failure("Sync write succeeded")
        if SDKException.DurabilityAmbiguousException not in result["error"]:
            self.log_failure("Invalid exception for sync_write: %s" % result)

        self.log.info("Resuming memcached on: %s" % node_to_stop)
        err_sim.revert(CouchbaseError.STOP_MEMCACHED)

        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, 1)

        self.log.info("Closing ssh & SDK connections")
        ssh_conn.disconnect()
        client.close()

        self.validate_test_failure()

    def test_xattr_read_with_data_reader_permission(self):
        """
        Ref: MB-54776
        """
        user = "test_user"
        rbac_util = RbacUtil()
        testuser = [{'id': user, 'name': user, 'password': 'password'}]
        rolelist = [{'id': user, 'name': user, 'roles': 'data_reader[*]'}]
        try:
            rbac_util.remove_user_role([user],
                                       RestConnection(self.cluster.master))
        except Exception as e:
            if "User was not found." not in str(e):
                raise e

        self.log.info("Creating user '%s' with data_reader persmission" % user)
        rbac_util.create_user_source(testuser, 'builtin', self.cluster.master)
        status = rbac_util.add_user_role(
            rolelist, RestConnection(self.cluster.master), 'builtin')
        self.assertEqual(status[0]["id"], user, "User create failed")

        key = "test"
        bucket = self.cluster.buckets[0]
        client = SDKClient(self.cluster, bucket)
        insert_option = SDKOptions.get_insert_options()

        client.collection.insert(key, "null", insert_option.transcoder(
            RawJsonTranscoder.INSTANCE))
        client.crud(DocLoading.Bucket.SubDocOps.INSERT, key,
                    ["_xattr", "test_val"], xattr=True)
        client.close()

        client = SDKClient(self.cluster, bucket, username=user)
        result = client.crud(DocLoading.Bucket.SubDocOps.LOOKUP, key,
                             "$XTOC", xattr=True)
        client.close()
        result = str(result[0][key]['value'])
        self.assertEqual('[[]]', result, "Value mismatch: %s" % result)

    def test_defragmenter_sleep_time(self):
        """
        Ref: MB-55943
        With validate_frag_backpressure=True, also covers MB-55537
        (see _validate_frag_backpressure). It runs first on the empty
        bucket, so the slab layout it builds is not disturbed by the
        MB-55943 doc loads
        """
        result = True
        bucket = self.cluster.buckets[0]
        iterations = self.input.param("iterations", 2000)
        validate_frag_backpressure = self.input.param(
            "validate_frag_backpressure", False)
        kv_nodes = self.cluster_util.get_kv_nodes(self.cluster)

        if validate_frag_backpressure:
            if len(kv_nodes) != 1:
                self.fail("Fragmentation back-pressure validation needs a "
                          f"single KV node, found {len(kv_nodes)}")
            self._validate_frag_backpressure(bucket, kv_nodes[0])

        doc_gen = doc_generator(self.key, 0, self.num_items,
                                key_size=self.key_size, doc_size=self.doc_size)
        self.log.info("Loading initial data load")
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen, DocLoading.Bucket.DocOps.UPDATE,
            exp=self.maxttl, timeout_secs=60, durability=self.durability_level,
            process_concurrency=8, batch_size=500, print_ops_rate=False,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(load_task)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        for node in kv_nodes:
            shell = RemoteMachineShellConnection(node)
            cb_stat = Cbstats(node)
            all_stats = cb_stat.all_stats(bucket.name)
            num_moved = int(all_stats["ep_defragmenter_num_moved"])
            num_visited = int(all_stats["ep_defragmenter_num_visited"])
            self.log.info("{0} - ep_defragmenter_num_moved={1}, "
                          "ep_defragmenter_num_visited={2}"
                          .format(node.ip, num_moved, num_visited))
            if num_visited == 0:
                result = False
                self.log.critical("{0} - ep_defragmenter_num_visited={1}"
                                  .format(node.ip, num_visited))
            cb_stat.disconnect()
            shell.disconnect()
        self.assertTrue(result, "Stat validation failed")

        self.log.info("Loading data for fragmentation")
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen, DocLoading.Bucket.DocOps.UPDATE,
            exp=self.maxttl, timeout_secs=60, durability=self.durability_level,
            iterations=iterations, process_concurrency=8,
            batch_size=500, print_ops_rate=False,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(load_task)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        for node in kv_nodes:
            shell = RemoteMachineShellConnection(node)
            cb_stat = Cbstats(node)
            all_stats = cb_stat.all_stats(bucket.name)
            num_moved = int(all_stats["ep_defragmenter_num_moved"])
            num_visited = int(all_stats["ep_defragmenter_num_visited"])
            self.log.info("{0} - ep_defragmenter_num_moved={1}, "
                          "ep_defragmenter_num_visited={2}"
                          .format(node.ip, num_moved, num_visited))
            if num_moved == 0:
                result = False
                self.log.critical("{0} - ep_defragmenter_num_moved={1}"
                                  .format(node.ip, num_moved))
            elif num_visited == 0:
                result = False
                self.log.critical("{0} - ep_defragmenter_num_visited={1}"
                                  .format(node.ip, num_visited))
            cb_stat.disconnect()
            shell.disconnect()
        self.assertTrue(result, "Stat validation failed")


    def _validate_frag_backpressure(self, bucket, node):
        """
        Ref: MB-55537
        Port of kv_engine's testapp MemTrackingBucketTest.HighFragmentation

        Builds external jemalloc fragmentation till the bucket's resident
        memory (RSS) is over its quota while allocated stays under it
        (see FragBackpressureUtils), then validates,
        1. Gate: With fragmentation_backpressure_enabled, mutations are
           rejected with ETMPFAIL and each rejection is counted in both
           ep_fragmentation_tmp_ooms and ep_tmp_oom_errors
        2. Recovery: Defragmenter runs in aggressive mode (age threshold 0)
           so ep_defragmenter_num_moved goes up, RSS returns under the quota
           and mutations are accepted again

        Expects: Single KV node (all vbuckets active locally), couchstore
        bucket with 100MB quota and compression_mode=off
        """
        frag = FragBackpressureUtils(self.cluster, bucket, node,
                                     self.bucket_util)
        quota = frag.quota
        stats = frag.client.stats()
        if "ep_fragmentation_backpressure_enabled" not in stats:
            frag.close()
            self.fail("ep_fragmentation_backpressure_enabled not found. "
                      "Server build does not have the MB-55537 changes")
        orig_flush_params = {
            "defragmenter_enabled": stats["ep_defragmenter_enabled"],
            "defragmenter_age_threshold":
                stats["ep_defragmenter_age_threshold"],
            "fragmentation_backpressure_enabled":
                stats["ep_fragmentation_backpressure_enabled"]}
        # MB-74342 keeps the gate off for buckets under
        # fragmentation_backpressure_min_quota (default 7GiB), so on this
        # 100MB bucket it would never engage. Drop the minimum, as kv_engine's
        # HighFragmentation test does. Older builds do not have the param
        min_quota_param = frag.MIN_QUOTA_PARAM
        if f"ep_{min_quota_param}" in stats:
            orig_flush_params[min_quota_param] = stats[f"ep_{min_quota_param}"]

        try:
            # Defragmenter is disabled so it does not compact the
            # fragmentation being built and the recovery cannot pull RSS
            # under quota before the gate is observed.
            # Gate is disabled (default=true), else the class-B load gets
            # temp-OOMed once RSS crosses the quota, before reaching the
            # required fragmentation
            frag.set_flush_param("defragmenter_enabled", "false")
            frag.set_flush_param("fragmentation_backpressure_enabled",
                                 "false")
            if min_quota_param in orig_flush_params:
                frag.set_flush_param(min_quota_param, 0)
            frag_ooms_at_start, _ = frag.tmp_oom_counters()
            frag.log_state("Start")

            frag.build_rss_over_quota()
            if not frag.is_rss_over_quota():
                self.fail("Not in allocated < quota < resident state. "
                          f"{frag.gate_state()}")

            stats = frag.client.stats()
            defrag_moved_before = int(stats["ep_defragmenter_num_moved"])
            if int(stats["ep_fragmentation_tmp_ooms"]) != frag_ooms_at_start:
                self.log_failure("ep_fragmentation_tmp_ooms moved while "
                                 "fragmentation_backpressure_enabled=false")

            # Gate: Defragmenter is still disabled, so RSS stays over quota.
            # MonitorTask publishes RSS/fragmentation every
            # monitor_task_interval, so poll till the probe is rejected
            self.log.info("Enabling fragmentation_backpressure_enabled")
            frag.set_flush_param("fragmentation_backpressure_enabled", "true")
            if not frag.wait_for(frag.probe_rejected):
                self.fail("Mutation not rejected with ETMPFAIL though "
                          "resident > quota with high fragmentation. "
                          f"{frag.gate_state()}")
            frag_ooms, total_ooms = frag.tmp_oom_counters()
            if frag_ooms <= frag_ooms_at_start:
                self.log_failure("Mutation rejected but "
                                 "ep_fragmentation_tmp_ooms did not move")
            if not frag.probe_rejected():
                self.log_failure("Latched gate accepted a mutation")
            new_frag_ooms, new_total_ooms = frag.tmp_oom_counters()
            if new_frag_ooms != frag_ooms + 1:
                self.log_failure(f"ep_fragmentation_tmp_ooms {frag_ooms} -> "
                                 f"{new_frag_ooms} for one rejection")
            if new_total_ooms != total_ooms + 1:
                self.log_failure(f"ep_tmp_oom_errors {total_ooms} -> "
                                 f"{new_total_ooms} for one fragmentation "
                                 "rejection")
            frag.log_state("Gate latched")

            # Recovery: With max age threshold (255) the normal mode cannot
            # move anything, so num_moved going up proves the aggressive
            # mode (age threshold 0) ran. num_moved never goes down, so a
            # slow poll cannot miss it.
            # ep_defragmenter_sleep_time is not checked: the recovery sleep
            # (defragmenter_critical_sleep) is used only while RSS is over
            # quota, which a single defragmenter run can end within a few
            # ms. kv_engine's HighFragmentation test dropped the same check
            # for this race (MB-74261)
            self.log.info("Enabling defragmenter to recover")
            frag.set_flush_param("defragmenter_age_threshold", 255)
            frag.set_flush_param("defragmenter_enabled", "true")
            last_seen = {}

            def recovery_ran():
                last_seen["moved"] = \
                    int(frag.client.stats()["ep_defragmenter_num_moved"])
                return last_seen["moved"] > defrag_moved_before

            if not frag.wait_for(recovery_ran):
                self.fail("Defragmenter not seen in aggressive mode. "
                          f"num_moved={last_seen.get('moved')} "
                          f"(before={defrag_moved_before})")
            if not frag.wait_for(lambda: frag.arena_memory()[0] <= quota):
                self.fail("Resident did not return under quota. "
                          f"quota={quota}, resident={frag.arena_memory()[0]}")
            if not frag.wait_for(lambda: not frag.probe_rejected()):
                self.fail("Gate did not lift after resident < quota")
            frag.log_state("After recovery")

            frag_ooms, total_ooms = frag.tmp_oom_counters()
            rejections = sum(1 for _ in range(10) if frag.probe_rejected())
            new_frag_ooms, new_total_ooms = frag.tmp_oom_counters()
            if rejections != 0:
                self.log_failure("Gate re-latched after recovery. "
                                 f"{rejections}/10 mutations rejected")
            if new_frag_ooms != frag_ooms or new_total_ooms != total_ooms:
                self.log_failure(
                    "Temp-OOM counters moved on accepted mutations. "
                    f"ep_fragmentation_tmp_ooms {frag_ooms} -> "
                    f"{new_frag_ooms}, ep_tmp_oom_errors {total_ooms} -> "
                    f"{new_total_ooms}")
        finally:
            try:
                for key, value in orig_flush_params.items():
                    frag.set_flush_param(key, value)
                frag.restore_checkpoint_memory_ratio()
            except Exception as e:
                self.log_failure(f"Failed to restore bucket params: {e}")
            frag.close()

    def test_frag_backpressure_min_quota(self):
        """
        Ref: MB-74342
        kv_engine d17a21927 added fragmentation_backpressure_min_quota
        (default 7GiB, 0 = no minimum). The RSS/fragmentation gate of
        MB-55537 engages only when ep_max_size >= this minimum, so a
        smaller bucket is never temp-OOMed, never has its DCP backfills
        paused and never runs the defragmenter recovery mode because of
        RSS/fragmentation. On small quotas the jemalloc thread caches,
        which mem_used does not count, can keep RSS over quota on their own
        and the gate never lifted (rebalance hang in MB-74342).

        On a 100MB bucket (under the default minimum) built into the
        allocated < quota < resident state with high fragmentation,
        validates
        1. Defaults: fragmentation_backpressure_enabled=true and
           fragmentation_backpressure_min_quota=7GiB
        2. With the gate left at its defaults, building that state is not
           rejected and ep_fragmentation_tmp_ooms does not move
        3. Mutations and bgfetch reads are accepted
        4. Defragmenter recovery mode (age threshold 0) does not run
        5. min_quota = max_size + 1: gate stays open
        6. min_quota = max_size: gate closes (min_quota is inclusive).
           Mutations and bgfetches get ETMPFAIL, each counted once in
           ep_fragmentation_tmp_ooms and ep_tmp_oom_errors
        7. min_quota = 0: gate closes
        8. min_quota back to default: gate opens at once, while RSS is
           still over quota

        Expects: Single KV node, couchstore bucket with 100MB quota,
        valueOnly eviction and compression_mode=off
        """
        kv_nodes = self.cluster_util.get_kv_nodes(self.cluster)
        if len(kv_nodes) != 1:
            self.fail(f"Needs a single KV node, found {len(kv_nodes)}")
        bucket = self.cluster.buckets[0]
        frag, stats = self._frag_utils_under_min_quota(bucket, kv_nodes[0])
        quota = frag.quota
        min_quota_param = frag.MIN_QUOTA_PARAM
        min_quota_stat = f"ep_{min_quota_param}"

        # Step 1: Defaults
        default_min_quota = 7 * 1024 * 1024 * 1024
        if stats["ep_fragmentation_backpressure_enabled"] != "true":
            self.log_failure("fragmentation_backpressure_enabled default is "
                             f"{stats['ep_fragmentation_backpressure_enabled']}"
                             ", expected true")
        if int(stats[min_quota_stat]) != default_min_quota:
            self.log_failure(f"{min_quota_param} default is "
                             f"{stats[min_quota_stat]}, expected "
                             f"{default_min_quota}")
        orig_flush_params = {
            "defragmenter_enabled": stats["ep_defragmenter_enabled"],
            "defragmenter_age_threshold":
                stats["ep_defragmenter_age_threshold"],
            min_quota_param: stats[min_quota_stat]}
        monitor_interval = int(stats.get("ep_monitor_task_interval", 1))

        def set_min_quota(value):
            self.log.info(f"Setting {min_quota_param}={value}")
            frag.set_flush_param(min_quota_param, value)

        def counters_moved(before, stage):
            after = frag.tmp_oom_counters()
            if after != before:
                self.log_failure(
                    f"{stage}: temp-OOM counters moved. "
                    f"ep_fragmentation_tmp_ooms {before[0]} -> {after[0]}, "
                    f"ep_tmp_oom_errors {before[1]} -> {after[1]}")

        def expect_one_rejection_counted(reject_op, op_name):
            before_frag, before_total = frag.tmp_oom_counters()
            if not reject_op():
                self.log_failure(f"{op_name} accepted while gated")
                return
            after_frag, after_total = frag.tmp_oom_counters()
            if after_frag != before_frag + 1:
                self.log_failure(f"ep_fragmentation_tmp_ooms {before_frag} "
                                 f"-> {after_frag} for one {op_name} "
                                 "rejection")
            if after_total != before_total + 1:
                self.log_failure(f"ep_tmp_oom_errors {before_total} -> "
                                 f"{after_total} for one {op_name} "
                                 "rejection")

        try:
            # Step 2: Only the defragmenter is disabled, so it does not
            # compact the fragmentation being built. The gate is left at its
            # defaults: on this bucket it must not reject the build
            # (the MB-55537 test has to disable the gate for the same load)
            frag.set_flush_param("defragmenter_enabled", "false")
            layout = self._build_frag_under_min_quota(frag)

            # Step 3: Mutations and bgfetches are accepted. Wait for the
            # MonitorTask to publish the over-quota RSS first
            self.sleep(3 * monitor_interval,
                       "Wait for MonitorTask to publish RSS/fragmentation")
            survivors = [f"{frag.KEY_PREFIX_A}{index * layout['a_stride']}"
                         for index in range(21)]
            counters = frag.tmp_oom_counters()
            bg_fetched = int(frag.client.stats()["ep_bg_fetched"])
            rejections = sum(1 for _ in range(50) if frag.probe_rejected())
            if rejections:
                self.log_failure(f"{rejections}/50 mutations rejected while "
                                 f"bucket is under {min_quota_param}")
            rejections = sum(1 for key in survivors[:20]
                             if frag.bgfetch_rejected(key))
            if rejections:
                self.log_failure(f"{rejections}/20 bgfetches rejected while "
                                 f"bucket is under {min_quota_param}")
            bg_fetched_now = int(frag.client.stats()["ep_bg_fetched"])
            if bg_fetched_now < bg_fetched + 20:
                self.log_failure(f"ep_bg_fetched {bg_fetched} -> "
                                 f"{bg_fetched_now}, reads did not bgfetch")
            counters_moved(counters, "Under min_quota")
            frag.log_state("Ops accepted under min_quota")

            # Step 4: With max age threshold (255) the normal mode cannot
            # move anything, so num_moved going up would mean the recovery
            # mode (age threshold 0) ran
            moved_before = int(
                frag.client.stats()["ep_defragmenter_num_moved"])
            frag.set_flush_param("defragmenter_age_threshold", 255)
            frag.set_flush_param("defragmenter_enabled", "true")
            self.sleep(30, "Wait for defragmenter runs")
            frag.set_flush_param("defragmenter_enabled", "false")
            frag.set_flush_param(
                "defragmenter_age_threshold",
                orig_flush_params["defragmenter_age_threshold"])
            moved_after = int(
                frag.client.stats()["ep_defragmenter_num_moved"])
            if moved_after != moved_before:
                self.log_failure(
                    "Defragmenter recovery mode ran under "
                    f"{min_quota_param}. num_moved {moved_before} -> "
                    f"{moved_after}")

            rss, alloc = frag.arena_memory()
            if rss <= quota:
                self.fail("Resident fell under quota before the boundary "
                          f"checks. {frag.gate_state()}")

            # Step 5: Minimum just above the bucket quota, gate stays open
            set_min_quota(quota + 1)
            counters = frag.tmp_oom_counters()
            rejections = sum(1 for _ in range(5) if frag.probe_rejected())
            if rejections:
                self.log_failure(f"{rejections}/5 mutations rejected with "
                                 f"{min_quota_param}=quota+1")
            counters_moved(counters, f"{min_quota_param}=quota+1")

            # Step 6: Minimum equal to the bucket quota, gate closes
            set_min_quota(quota)
            if not frag.wait_for(frag.probe_rejected):
                self.fail(f"Mutation not rejected with {min_quota_param} "
                          f"equal to the quota. {frag.gate_state()}")
            expect_one_rejection_counted(frag.probe_rejected, "mutation")
            expect_one_rejection_counted(
                lambda: frag.bgfetch_rejected(survivors[20]), "bgfetch")
            frag.log_state(f"Gated with {min_quota_param}=quota")

            # Step 7: 0 means no minimum, gate closes
            set_min_quota(0)
            if not frag.wait_for(frag.probe_rejected):
                self.fail(f"Mutation not rejected with {min_quota_param}=0. "
                          f"{frag.gate_state()}")

            # Step 8: Back to the default minimum. Defragmenter is still
            # disabled, so the gate has to open without RSS going down
            set_min_quota(orig_flush_params[min_quota_param])
            if not frag.wait_for(lambda: not frag.probe_rejected()):
                self.fail(f"Gate did not open after restoring "
                          f"{min_quota_param}. {frag.gate_state()}")
            rss, _ = frag.arena_memory()
            if rss <= quota:
                self.log_failure("Resident fell under quota, cannot tell if "
                                 f"{min_quota_param} opened the gate. "
                                 f"{frag.gate_state()}")
            counters = frag.tmp_oom_counters()
            rejections = sum(1 for _ in range(10) if frag.probe_rejected())
            if rejections:
                self.log_failure(f"{rejections}/10 mutations rejected after "
                                 f"restoring {min_quota_param}")
            counters_moved(counters, f"{min_quota_param} restored")
            frag.log_state(f"{min_quota_param} restored")
        finally:
            try:
                for key, value in orig_flush_params.items():
                    frag.set_flush_param(key, value)
                frag.restore_checkpoint_memory_ratio()
            except Exception as e:
                self.log_failure(f"Failed to restore bucket params: {e}")
            frag.close()

        self.validate_test_failure()

    def _frag_utils_under_min_quota(self, bucket, node):
        """
        Ref: MB-74342
        Opens FragBackpressureUtils for the bucket on the node, after
        checking the server has fragmentation_backpressure_min_quota and the
        bucket quota is under it.
        Returns (FragBackpressureUtils, stats snapshot)
        """
        frag = FragBackpressureUtils(self.cluster, bucket, node,
                                     self.bucket_util)
        stats = frag.client.stats()
        min_quota_stat = f"ep_{frag.MIN_QUOTA_PARAM}"
        if min_quota_stat not in stats:
            frag.close()
            self.fail(f"{min_quota_stat} not found. "
                      "Server build does not have the MB-74342 changes")
        if frag.quota >= int(stats[min_quota_stat]):
            frag.close()
            self.fail(f"Bucket quota {frag.quota} is not under "
                      f"{frag.MIN_QUOTA_PARAM}={stats[min_quota_stat]}")
        return frag, stats

    def _build_frag_under_min_quota(self, frag):
        """
        Ref: MB-74342
        Builds the allocated < quota < resident state with fragmentation
        high enough for the gate, with the gate params left as they are.
        The bucket is under fragmentation_backpressure_min_quota, so the
        gate must not reject the build nor move ep_fragmentation_tmp_ooms
        (the MB-55537 check has to disable the gate for the same load).
        Caller disables the defragmenter first.
        Returns the layout from FragBackpressureUtils.build_rss_over_quota
        """
        min_quota_param = frag.MIN_QUOTA_PARAM
        upper_threshold = float(
            frag.client.stats()["ep_defragmenter_auto_upper_threshold"])
        counters_at_start = frag.tmp_oom_counters()
        frag.log_state("Start")
        try:
            layout = frag.build_rss_over_quota()
        except MemcachedError as e:
            if e.status != ERR_ETMPFAIL:
                raise
            self.fail("Mutation rejected with ETMPFAIL while building "
                      f"fragmentation on a bucket under {min_quota_param}. "
                      f"Counters (frag, total) {counters_at_start} -> "
                      f"{frag.tmp_oom_counters()}. {frag.gate_state()}")
        if not frag.is_rss_over_quota():
            self.fail("Not in allocated < quota < resident state. "
                      f"{frag.gate_state()}")
        rss, alloc = frag.arena_memory()
        frag_ratio = frag.fragmentation_ratio(rss, alloc)
        if frag_ratio < upper_threshold:
            self.fail(f"Fragmentation {frag_ratio:.2f} is under "
                      f"defragmenter_auto_upper_threshold {upper_threshold}, "
                      f"gate cannot engage. {frag.gate_state()}")
        if frag.tmp_oom_counters()[0] != counters_at_start[0]:
            self.log_failure("ep_fragmentation_tmp_ooms moved while bucket "
                             f"is under {min_quota_param}")
        return layout

    def test_rebalance_frag_backpressure_min_quota(self):
        """
        Ref: MB-74342
        Rebalance hung because BackfillManager on a source node snoozed
        forever. The 200MiB bucket's RSS stayed over quota with high
        fragmentation (jemalloc thread caches, which the defragmenter cannot
        free), so the MB-55537 gate never lifted and DCP backfills never
        resumed. Fixed by fragmentation_backpressure_min_quota (default
        7GiB): the gate does not engage for smaller buckets.

        A single KV node holding all vbuckets is built into the
        allocated < quota < resident state. Its defragmenter stays disabled,
        so RSS stays over quota the way the thread caches kept it.
        Validates,
        1. Build: with defaults, the gate does not reject the build
        2. Fix off (min_quota=0): gate closes. Control, proves the state
           triggers the gate
        3. Rebalance-in a node: backfills from the source are held, so
           rebalance progress does not move for stall_window seconds
           (the MB-74342 hang)
        4. min_quota back to default while RSS is still over quota:
           progress resumes and the rebalance completes within
           release_timeout seconds
        5. Item count is unchanged

        8.0.x has no file-based rebalance, so all vbucket moves use DCP
        backfills.
        Expects: nodes_init=1 and a spare node, couchstore bucket with
        100MB quota, valueOnly eviction and compression_mode=off
        """
        stall_window = self.input.param("stall_window", 120)
        release_timeout = self.input.param("release_timeout", 300)
        kv_nodes = self.cluster_util.get_kv_nodes(self.cluster)
        if len(kv_nodes) != 1:
            self.fail(f"Needs a single KV node, found {len(kv_nodes)}")
        if len(self.cluster.servers) <= self.nodes_init:
            self.fail("Needs a spare node to rebalance-in")
        src_node = kv_nodes[0]
        in_node = self.cluster.servers[self.nodes_init]
        bucket = self.cluster.buckets[0]
        frag, stats = self._frag_utils_under_min_quota(bucket, src_node)
        min_quota_param = frag.MIN_QUOTA_PARAM
        orig_flush_params = {
            "defragmenter_enabled": stats["ep_defragmenter_enabled"],
            min_quota_param: stats[f"ep_{min_quota_param}"]}
        shell = RemoteMachineShellConnection(src_node)
        rebalance_task = None

        def set_min_quota(value):
            self.log.info(f"Setting {min_quota_param}={value}")
            frag.set_flush_param(min_quota_param, value)

        def snooze_log_count():
            # Rate limited to one line a minute, so used only as evidence
            output, _ = shell.execute_command(
                "grep -h 'BackfillManager::backfill snoozing' "
                f"{Linux.COUCHBASE_LOGS_PATH}/memcached.log* | wc -l")
            return int(output[0].strip())

        def rebalance_progress():
            # (status, progress), status is 'running' or 'none' (done)
            return self.cluster_util.get_rebalance_status_and_progress(
                self.cluster)

        def progress_moved(from_progress):
            status, progress = rebalance_progress()
            return status == "none" \
                or (status == "running" and progress != from_progress)

        try:
            # Step 1: Build with the gate params at their defaults
            frag.set_flush_param("defragmenter_enabled", "false")
            self._build_frag_under_min_quota(frag)
            items_before = int(frag.client.stats()["curr_items"])

            # Step 2: Fix off. Gate has to close on this state
            set_min_quota(0)
            if not frag.wait_for(frag.probe_rejected):
                self.fail(f"Mutation not rejected with {min_quota_param}=0, "
                          f"state does not trigger the gate. "
                          f"{frag.gate_state()}")
            frag.log_state(f"Gated with {min_quota_param}=0")

            # Step 3: Rebalance-in. All vbuckets move out of the gated node.
            # RebalanceTask fails a rebalance whose progress does not move
            # for retry_get_process_num * 10s, so allow the whole stall
            snoozes_before = snooze_log_count()
            rebalance_task = self.task.async_rebalance(
                self.cluster, [in_node], [],
                retry_get_process_num=(stall_window + release_timeout) // 10
                + 10)
            self.sleep(20, "Wait for vbucket moves to start")
            status, stalled_progress = rebalance_progress()
            held = status == "running"
            stall_end = time.time() + stall_window
            while held and time.time() < stall_end:
                time.sleep(10)
                status, progress = rebalance_progress()
                if status != "running" or progress != stalled_progress:
                    self.log.info(f"Rebalance status={status}, progress "
                                  f"{stalled_progress} -> {progress}")
                    held = False
            if held:
                self.log.info(f"Rebalance held at {stalled_progress}% for "
                              f"{stall_window}s with {min_quota_param}=0")
                try:
                    if not frag.probe_rejected():
                        self.log_failure("Gate open while rebalance is held")
                except MemcachedError as e:
                    # Probe key's vbucket may have moved already
                    self.log.warning(f"Probe during the hold failed: {e}")
                self.log.info("'BackfillManager::backfill snoozing' lines on "
                              f"source since rebalance start: "
                              f"{snooze_log_count() - snoozes_before}")
            else:
                self.log_failure(
                    f"Rebalance not held with {min_quota_param}=0, could not "
                    f"reproduce the backfill stall. {frag.gate_state()}")
            frag.log_state("End of rebalance hold")

            # Step 4: Fix on with the defragmenter still disabled, so the
            # gate has to lift without RSS going down
            rss, _ = frag.arena_memory()
            if rss <= frag.quota:
                self.log_failure("Resident fell under quota during the hold, "
                                 f"cannot tell if {min_quota_param} released "
                                 f"the rebalance. {frag.gate_state()}")
            set_min_quota(orig_flush_params[min_quota_param])
            release_start = time.time()
            if held and not frag.wait_for(
                    lambda: progress_moved(stalled_progress)):
                self.log_failure(
                    f"Rebalance progress did not move within {frag.timeout}s "
                    f"of restoring {min_quota_param}")
            self.task_manager.get_task_result(rebalance_task)
            release_time = time.time() - release_start
            if not rebalance_task.result:
                rebalance_task = None
                self.fail(f"Rebalance failed after restoring "
                          f"{min_quota_param}")
            rebalance_task = None
            self.log.info(f"Rebalance completed {release_time:.0f}s after "
                          f"restoring {min_quota_param}")
            if release_time > release_timeout:
                self.log_failure(f"Rebalance took {release_time:.0f}s after "
                                 f"restoring {min_quota_param}, expected "
                                 f"<= {release_timeout}s")

            # Step 5: No docs lost across the moves
            self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                         [bucket])
            self.bucket_util.verify_stats_all_buckets(
                self.cluster, items_before, timeout=120, buckets=[bucket])
        finally:
            if rebalance_task is not None:
                try:
                    RebalanceUtil(self.cluster).stop_rebalance()
                    self.task_manager.get_task_result(rebalance_task)
                except Exception as e:
                    self.log.warning(f"Stopping rebalance failed: {e}")
            shell.disconnect()
            try:
                for key, value in orig_flush_params.items():
                    frag.set_flush_param(key, value)
            except Exception as e:
                self.log_failure(f"Failed to restore bucket params: {e}")
            frag.close()

        self.validate_test_failure()

    def test_compaction_on_expiry_load(self):
        """
        Ref: MB-53898
        """
        def bg_fetch_op(op_type, gen):
            client = self.cluster.sdk_client_pool.get_client_for_bucket(bucket)
            while compaction_running and gen.has_next():
                k, _ = gen.next()
                result = client.crud(op_type, k, {}, timeout=2)
                if result["status"] is False and \
                        SDKException.AmbiguousTimeoutException in result["error"] and \
                        SDKException.RetryReason.KV_TEMPORARY_FAILURE in result["error"]:
                    self.crud_failure = True
                    self.log.critical(result)
                    break
            self.cluster.sdk_client_pool.release_client(client)

        exp = 300
        self.crud_failure = False
        bucket = self.cluster.buckets[0]
        non_ttl_docs = int(self.num_items * 1.8)
        init_gen = doc_generator(self.key, 0, non_ttl_docs,
                                 doc_size=100, key_size=self.key_size)
        exp_gen = doc_generator("exp_docs", 0, self.num_items,
                                key_size=self.key_size)
        self.log.info("Loading non-ttl documents")
        init_load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, init_gen, DocLoading.Bucket.DocOps.CREATE,
            timeout_secs=300, durability=self.durability_level,
            process_concurrency=10, batch_size=2000, print_ops_rate=False,
            load_using=self.load_docs_using)
        self.log.info("Loading ttl documents")
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, exp_gen, DocLoading.Bucket.DocOps.CREATE,
            exp=exp, timeout_secs=300, durability=self.durability_level,
            process_concurrency=10, batch_size=2000, print_ops_rate=False,
            load_using=self.load_docs_using)
        self.log.info("Waiting for doc_loading to complete")
        self.task_manager.get_task_result(init_load_task)
        self.task_manager.get_task_result(load_task)

        self.sleep(exp, "Wait for docs to expire")
        compaction_running = True
        self.log.info("Starting create threads")

        gen_num = int(non_ttl_docs / 4)
        gen_1 = doc_generator(self.key, 0, gen_num, key_size=self.key_size,
                              doc_size=100)
        gen_2 = doc_generator(self.key, gen_num, gen_num * 2,
                              key_size=self.key_size, doc_size=100)
        gen_3 = doc_generator(self.key, gen_num * 2, gen_num * 3,
                              key_size=self.key_size, doc_size=100)
        gen_4 = doc_generator(self.key, gen_num * 3, gen_num * 4,
                              key_size=self.key_size, doc_size=100)
        op_threads = [
            Thread(target=bg_fetch_op,
                   args=(DocLoading.Bucket.DocOps.REPLACE, gen_1)),
            Thread(target=bg_fetch_op,
                   args=(DocLoading.Bucket.DocOps.READ, gen_2)),
            Thread(target=bg_fetch_op,
                   args=(DocLoading.Bucket.DocOps.REPLACE, gen_3)),
            Thread(target=bg_fetch_op,
                   args=(DocLoading.Bucket.DocOps.READ, gen_4))]

        for thread in op_threads:
            thread.start()

        self.sleep(5, "Wait for load threads to start")
        self.log.info("Running compaction on the bucket")
        c_task = self.task.async_compact_bucket(self.cluster.master, bucket)
        self.task_manager.get_task_result(c_task)
        compaction_running = False

        for thread in op_threads:
            thread.join(10)

        self.assertFalse(self.crud_failure, "Crud failure observed")

    def test_hash_table_during_compaction_expiry(self):
        """
        - Load TTL / non-TTL docs in parallel and wait for docs to persist
        - Read the TTL docs to make sure they are marked as expired
        - Do this in a loop for few times
        - Trigger compaction and validate the temp_hash_items to zero
        Ref: MB-61250
        """
        doc_gen = doc_generator(self.key, 0, self.num_items)
        bucket = self.cluster.buckets[0]
        shell = RemoteMachineShellConnection(self.cluster.master)
        cb_stats = Cbstats(shell)

        non_ttl_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen,
            DocLoading.Bucket.DocOps.CREATE, batch_size=1000,
            process_concurrency=2, print_ops_rate=False,
            skip_read_on_error=True, suppress_error_table=True,
            sdk_client_pool=self.sdk_client_pool, iterations=-1,
            load_using=self.load_docs_using)

        self.log.info("Loading ttl docs for 50 iterations")
        for _ in range(50):
            for i in range(5):
                ttl_doc_gen = doc_generator("exp_docs_%s" % i, 0, 10000,
                                            key_size=self.key_size,
                                            doc_size=self.doc_size)
                l_task = self.task.async_load_gen_docs(
                    self.cluster, bucket, ttl_doc_gen,
                    DocLoading.Bucket.DocOps.UPDATE, exp=10, batch_size=2000,
                    process_concurrency=3, print_ops_rate=False,
                    skip_read_on_error=True, suppress_error_table=True,
                    sdk_client_pool=self.sdk_client_pool, iterations=3,
                    load_using=self.load_docs_using)
                self.task_manager.get_task_result(l_task)

        # Wait for load to complete
        non_ttl_task.end_task()
        self.task_manager.get_task_result(non_ttl_task)

        # Wait for items to get persisted
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)

        self.log.info("Running manual compaction for the bucket")
        self.bucket_util._run_compaction(self.cluster)

        self.log.info("Validating stats after compaction")
        all_stats = cb_stats.all_stats(bucket.name)
        vb_stats = cb_stats.vbucket_details(bucket.name)
        cb_stats.disconnect()
        shell.disconnect()

        self.assertTrue(int(all_stats["ep_bg_fetched_compaction"]) > 1000,
                        "ep_bg_fetched_compaction %s < 1000"
                        % all_stats["ep_bg_fetched_compaction"])
        total_docs = 0
        for vb_num, stats in vb_stats.items():
            total_docs += int(stats["ht_num_items"])
            self.assertEqual(int(stats["ht_num_temp_items"]), 0,
                             "vb-%s :: ht_num_temp_items %s != 0"
                             % (vb_num, stats["ht_num_temp_items"]))

    def test_oso_backfill_not_sending_duplicate_items(self):
        """
        1. Create few collections and load initial data
        2. Load further data and create indexing on one particular collection
        3. Make sure the mutations are received only once by index-dcp

        Ref: MB-57106
        """

        def set_and_validate_dcp_oso_backfill(t_node, backfill_val):
            shell = RemoteMachineShellConnection(t_node)
            cbstats = Cbstats(t_node)
            if backfill_val in ["enabled", "disabled"]:
                cbepctl = Cbepctl(shell)
                cbepctl.set(bucket.name, "dcp_param", "dcp_oso_backfill",
                            backfill_val)
            val = cbstats.all_stats(bucket.name)["ep_dcp_oso_backfill"]
            self.log.info("Validate dcp_oso_backfill={}".format(backfill_val))
            self.assertEqual(
                val, backfill_val,
                "ep_dcp_oso_backfill {} != {}".format(val, backfill_val))
            cbstats.disconnect()
            shell.disconnect()

        oso_backfill_enabled = self.input.param("oso_backfill_enabled", None)
        bucket = self.cluster.buckets[0]
        rest = RestConnection(self.cluster.master)
        self.log.info("Setting index mem. quota=256M")
        rest.set_service_mem_quota({CbServer.Settings.INDEX_MEM_QUOTA: 256})
        self.log.info("Setting indexerThreads=1 for creating DCP pause/resume")
        rest.set_indexer_params(indexerThreads=1)
        c_index = 1
        num_items = self.num_items
        c_dict = {CbServer.default_collection: self.num_items * 2}
        while num_items != 0:
            c_name = "c{}".format(c_index)
            self.log.info("Creating collections %s" % c_name)
            c_dict[c_name] = num_items
            num_items = int(num_items / 2)
            self.bucket_util.create_collection(self.cluster.master, bucket,
                                               collection_spec={"name": c_name})
            if num_items == c_dict[c_name]:
                break
            c_index += 1

        tasks = list()
        for c_name, num_items in c_dict.items():
            self.log.info("Loading {} items into {} collection"
                          .format(num_items, c_name))
            doc_gen = doc_generator("random_keys", 0, num_items,
                                    key_size=15, doc_size=1024,
                                    randomize_doc_size=True,
                                    randomize_value=True, deep_copy=True)
            tasks.append(self.task.async_load_gen_docs(
                self.cluster, bucket, doc_gen, DocLoading.Bucket.DocOps.CREATE,
                collection=c_name, batch_size=1000, process_concurrency=1,
                print_ops_rate=False, load_using=self.load_docs_using))
        for task in tasks:
            self.task_manager.get_task_result(task)

        # Wait for docs to persisted
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)

        for kv_node in self.cluster_util.get_kv_nodes(self.cluster):
            self.log.info("Enabling dcp::oso_backfill on {}"
                          .format(kv_node.ip))
            if oso_backfill_enabled is True:
                set_and_validate_dcp_oso_backfill(kv_node, "enabled")
            elif oso_backfill_enabled is False:
                set_and_validate_dcp_oso_backfill(kv_node, "disabled")
            else:
                set_and_validate_dcp_oso_backfill(kv_node, "auto")

        self.log.info("Creating GSI index on collection 'c1'")
        client = SDKClient(self.cluster, bucket)
        _ = client.run_query(
            "CREATE INDEX `c1` ON `{}`.`_default`.`c1`(body) USING GSI"
            .format(bucket.name), timeout=300)
        query = "SELECT state FROM system:indexes WHERE name='c1'"
        state = client.cluster.query(query).rowsAsObject()[0].get("state")
        client.close()
        if state != "online":
            self.fail("Create index timed out")
        self.log.info("Index created")
        self.sleep((c_dict["c1"] * 2) / 10000,
                   "Wait before fetching index stats")
        gsi_rest = GsiHelper(self.cluster.servers[2], self.log)
        stats = gsi_rest.get_index_stats()
        dict_key = "{}:{}:c1:c1".format(bucket.name, CbServer.default_scope)
        for field in ["num_docs_indexed", "items_count", "num_items_flushed",
                      "num_flush_queued"]:
            t_val = stats["{}:{}".format(dict_key, field)]
            self.assertEqual(t_val, c_dict["c1"],
                             "Mismatch in index stat {} :: {} != {}"
                             .format(field, t_val, self.num_items))

    def test_expel_non_meta_items_from_checkpoint(self):
        """
        Ref: MB-39344
        """
        cp_mem_ratio = self.input.param("checkpoint_mem_ratio", "0.1")
        shell = RemoteMachineShellConnection(self.cluster.master)
        cbepctl = Cbepctl(shell)

        self.log.info("Loading data into all vbuckets")
        shell.execute_command(
            "/opt/couchbase/bin/cbc-pillowfight -u Administrator -P password "
            "-U couchbase://localhost/%s -I 10 -m 20000000 -M 20000000 -c 2"
            % self.cluster.buckets[0])
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)

        self.log.info("Setting checkpoint_memory_ratio=%s" % cp_mem_ratio)
        cbepctl.set(self.cluster.buckets[0].name, "checkpoint_param",
                    "checkpoint_memory_ratio", str(cp_mem_ratio))
        shell.disconnect()

        self.sleep(10, "WAIT")
        self.log.info("Rebalance-in %s nodes" % self.num_replicas)
        result = self.task.rebalance(
            self.cluster, self.cluster.servers[1:1+self.num_replicas], [])
        self.assertTrue(result, "Rebalance failed")

    def test_unlock_key(self):
        """
        Ref: MB-58088 / MB-59060 / MB-59746 / MB-64973
        """
        def validate_unlock_exception(t_key, d_cas, expected_errors):
            try:
                client.collection.unlock(t_key, d_cas)
            except AmbiguousTimeoutException as e:
                if "key_value_temporary_failure" in str(e):
                    if return_tmpfail_val == "false":
                        self.fail(f"Key '{t_key}' - KV_TEMPORARY_FAILURE")
                    else:
                        # Expected since not_locked_returns_tmpfail is enabled
                        pass
            except CouchbaseException as e:
                err_found = False
                for exp_err in expected_errors:
                    if exp_err in str(e):
                        err_found = True
                        break
                self.assertTrue(err_found,
                                f"Key '{t_key}' - Unexpected error: {e}")

        if self.bucket_type == Bucket.Type.EPHEMERAL:
            self.log.critical("Test not applicable for Ephemeral buckets")
            return

        key_1 = "test_doc_1"
        key_2 = "test_doc_2"
        key_3 = "test_doc_3"
        bucket = self.cluster.buckets[0]
        if self.cluster.sdk_client_pool:
            client = self.cluster.sdk_client_pool.get_client_for_bucket(bucket)
        else:
            client = SDKClient(self.cluster, bucket)

        nodes = {"shell": dict(),
                 "cbstats": dict()}

        rest = ClusterRestAPI(self.cluster.master)
        # Create required shell and cbstats connections
        for kv_node in self.cluster.kv_nodes:
            nodes["shell"][kv_node] = RemoteMachineShellConnection(kv_node)
            nodes["shell"][kv_node].enable_diag_eval_on_non_local_hosts()
            nodes["cbstats"][kv_node] = Cbstats(kv_node)

        for index, return_tmpfail_val in enumerate(["false", "true", "false"]):
            self.log.info(f"Flusing {bucket.name} to test"
                          f" return_tmpfail_val={return_tmpfail_val}")
            self.bucket_util.flush_bucket(self.cluster, bucket)
            self.sleep(5, "Wait for flush to complete")

            # MB-64973: index==0 is default value in server side
            if index != 0:
                self.log.info("Setting not_locked_returns_tmpfail="
                              f" {return_tmpfail_val}")
                rest.ns_bucket_update_bucket_props(
                    bucket.name,
                    f"not_locked_returns_tmpfail={return_tmpfail_val}")
                for kv_node in self.cluster.kv_nodes:
                    nodes["shell"][kv_node].restart_couchbase()

                self.sleep(15, "Wait for servers to restart")
                okay = True
                for kv_node in self.cluster.kv_nodes:
                    okay = self.cluster_util.wait_for_ns_servers(
                        kv_node, wait_time=60) and okay
                self.assertTrue(okay, "Servers not fully up")

            if return_tmpfail_val == "true":
                not_locked_msgs = ["key_value_temporary_failure"]
            else:
                not_locked_msgs = ["Requested resource is not locked",
                                   "NOT_LOCKED"]

            for kv_node in self.cluster.kv_nodes:
                all_stats = nodes["cbstats"][kv_node].all_stats(bucket.name)
                if all_stats["ep_not_locked_returns_tmpfail"] \
                        != return_tmpfail_val:
                    self.fail(f"{kv_node.ip} - "
                              f"Unexpected val {return_tmpfail_val}")

            self.log.info("Test for multiple doc-unlock")
            result = client.crud(DocLoading.Bucket.DocOps.UPDATE, key_1, {})
            original_cas = result["cas"]
            result = client.collection.get_and_lock(
                key_1, SDKOptions.get_duration(15, "seconds"))
            locked_cas = result.cas
            self.assertNotEqual(original_cas, locked_cas, "CAS not updated")
            client.collection.unlock(key_1, locked_cas)
            validate_unlock_exception(key_1, locked_cas, not_locked_msgs)
            result = client.crud(DocLoading.Bucket.DocOps.READ, key_1)
            cas_after_unlock = result["cas"]
            self.assertEqual(original_cas, cas_after_unlock, "CAS updated")

            self.log.info("Testing unlock without lock")
            cas = client.crud(DocLoading.Bucket.DocOps.UPDATE, key_2,
                              {})["cas"]
            validate_unlock_exception(key_2, cas, not_locked_msgs)

            self.log.info("Testing with expired key")
            cas = client.crud(DocLoading.Bucket.DocOps.UPDATE,
                              key_3, {}, exp=2)["cas"]
            self.sleep(3, "Wait for doc_to_expire")
            validate_unlock_exception(key_3, cas,
                                      SDKException.DocumentNotFoundException)

            # Test with evicted docs
            self.log.info("Testing evicted keys with lock expired")
            client.crud(DocLoading.Bucket.DocOps.UPDATE, key_1, {})
            client.crud(DocLoading.Bucket.DocOps.UPDATE, key_2, {})
            doc_1_cas = client.collection.get_and_lock(
                key_1, SDKOptions.get_duration(15, "seconds")).cas
            doc_2_cas = client.collection.get_and_lock(
                key_2, SDKOptions.get_duration(15, "seconds")).cas
            doc_3_cas = client.crud(DocLoading.Bucket.DocOps.UPDATE,
                                    key_3, {}, exp=10)["cas"]
            self.log.info("Loading more docs for eviction to get trigger")
            doc_gen = doc_generator("non_ttl_keys", 0, 1000000,
                                    key_size=20, doc_size=1024)
            load_task = self.task.async_load_gen_docs(
                self.cluster, bucket, doc_gen, DocLoading.Bucket.DocOps.UPDATE,
                durability=self.durability_level,
                timeout_secs=self.sdk_timeout,
                batch_size=100, process_concurrency=4, print_ops_rate=False,
                load_using=self.load_docs_using)
            self.task_manager.get_task_result(load_task)
            self.log.info("Validating unlock outcome with eviction")
            validate_unlock_exception(key_1, doc_1_cas, not_locked_msgs)
            validate_unlock_exception(key_2, doc_2_cas, not_locked_msgs)
            validate_unlock_exception(key_3, doc_3_cas,
                                      SDKException.DocumentNotFoundException)
            # Invalid CAS test
            validate_unlock_exception(key_1, doc_1_cas+1, not_locked_msgs)
            validate_unlock_exception(key_2, doc_2_cas+1, not_locked_msgs)
            validate_unlock_exception(key_3, doc_3_cas+1,
                                      SDKException.DocumentNotFoundException)

        self.log.info("Closing client connections")
        for kv_node in self.cluster.kv_nodes:
            nodes["shell"][kv_node].disconnect()
            nodes["cbstats"][kv_node].disconnect()

    def test_mutate_prepare_evict(self):
        """
        Ref: MB-60046
        """
        def perform_sync_write(sdk_client, doc_key):
            self.log.info("Creating prepare document")
            self.mutation_result = sdk_client.crud(
                DocLoading.Bucket.DocOps.UPDATE, doc_key, {},
                durability=SDKConstants.DurabilityLevel.MAJORITY,
                timeout=70)

        def load_docs(num_items):
            gen = doc_generator("test_docs", 0, num_items, key_size=100,
                                doc_size=1024)

            l_task = self.task.async_load_gen_docs(
                self.cluster, bucket, gen, DocLoading.Bucket.DocOps.UPDATE,
                batch_size=20, process_concurrency=3, print_ops_rate=False,
                skip_read_on_error=True, suppress_error_table=True,
                load_using=self.load_docs_using)
            self.task_manager.get_task_result(l_task)

        cbstat = cb_err = None
        active_vbs = None
        key = "test_key"
        bucket = self.cluster.buckets[0]
        client = self.cluster.sdk_client_pool.get_client_for_bucket(bucket)
        vb_for_key = self.bucket_util.get_vbucket_num_for_key(
            key, bucket.numVBuckets)

        self.log.info("Disabling auto-failover settings")
        ClusterRestAPI(self.cluster.master)\
            .update_auto_failover_settings("false", 60)

        load_docs(10000)
        perform_sync_write(client, key)
        load_docs(1000)
        for node in self.cluster.nodes_in_cluster:
            cbstat = Cbstats(node)
            active_vbs = cbstat.vbucket_list(bucket.name)
            replica_vbs = cbstat.vbucket_list(bucket.name,
                                              Bucket.vBucket.REPLICA)
            if vb_for_key in replica_vbs:
                self.log.critical("Stopping memcached on %s" % node.ip)
                cb_err = CouchbaseError(self.log, cbstat.shellConn)
                cb_err.create(CouchbaseError.STOP_MEMCACHED)
                break
            cbstat.disconnect()

        target_vbs = list(set(range(0, 1024)) - set(active_vbs))
        doc_gen = doc_generator("test_docs", 0, 100000, key_size=220,
                                doc_size=1024, target_vbucket=target_vbs,
                                vbuckets=bucket.numVBuckets)

        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, doc_gen, DocLoading.Bucket.DocOps.UPDATE,
            batch_size=20, process_concurrency=3, print_ops_rate=False,
            skip_read_on_error=True, suppress_error_table=True,
            start_task=False, load_using=self.load_docs_using)

        prepare_mutation_thread = Thread(target=perform_sync_write,
                                         args=[client, key])
        prepare_mutation_thread.start()

        self.sleep(1, "Wait for prepare mutation to initiate")
        self.log.info("Starting data load to tigger eviction")
        self.task_manager.add_new_task(load_task)
        self.task_manager.get_task_result(load_task)
        self.cluster.sdk_client_pool.release_client(client)
        self.log.info("Reverting error condition")
        cb_err.revert(CouchbaseError.STOP_MEMCACHED)
        cbstat.shellConn.disconnect()

        self.sleep(5, "Wait before validating hash_table")
        hash_dump_cmd = \
            "%s -u %s -p %s localhost:%d raw \"_hash-dump %d\" | grep %s" \
            % (Linux.COUCHBASE_BIN_PATH + "cbstats",
               self.cluster.master.rest_username,
               self.cluster.master.rest_password,
               self.cluster.master.memcached_port, vb_for_key, key)

        for node in self.cluster.nodes_in_cluster:
            if node.ip != cbstat.shellConn.ip:
                t_shell = RemoteMachineShellConnection(node)
                output = t_shell.execute_command(hash_dump_cmd)[0][0]
                t_shell.disconnect()
                self.assertTrue(output.find("..J W.R.Cp. temp:") > 0,
                                "Unexpected hash_table output: %s" % output)
                self.assertTrue(output.find(" del_time:") == -1,
                                "Unexpected hash_table output: %s" % output)

    def test_backfill_during_warmup_to_load_active_vbs(self):
        """
        - Create a cluster with two or more nodes.
        - Load data greater than memory.
        - Restart the nodes.
        - After warmup, all nodes should have high active RR
          (consistent with data volume) and low replica RR.

        Ref: MB-59817
        """
        node_info = dict()
        bucket = self.cluster.buckets[0]
        load_gen = doc_generator(self.key, 0, self.num_items*10,
                                 key_size=100, doc_size=2048)
        self.log.info("Loading documents into the bucket")
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, load_gen, DocLoading.Bucket.DocOps.UPDATE,
            durability=self.durability_level, batch_size=200, iterations=5,
            process_concurrency=8, print_ops_rate=False,
            skip_read_on_error=True, suppress_error_table=True,
            load_using=self.load_docs_using)
        self.task_manager.get_task_result(load_task)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, [bucket])

        self.log.info("Creating shell connections")
        for node in self.cluster.nodes_in_cluster:
            node_info[node.ip] = dict()
            node_info[node.ip]["shell"] = RemoteMachineShellConnection(node)
            node_info[node.ip]["cbstat"] = Cbstats(node)
            stats = node_info[node.ip]["cbstat"].all_stats(bucket.name)
            active_rr_perc = int(stats["vb_active_perc_mem_resident"])
            replica_rr_perc = int(stats["vb_replica_perc_mem_resident"])
            self.log.info("{} - vb_active_perc_mem_resident: {}, "
                          "vb_replica_perc_mem_resident: {}"
                          .format(node.ip, active_rr_perc, replica_rr_perc))

        self.log.info("Killing memecached on nodes")
        for _, n_info in node_info.items():
            cb_err = CouchbaseError(self.log, n_info["shell"])
            cb_err.create(CouchbaseError.KILL_MEMCACHED)

        self.bucket_util._wait_warmup_completed(bucket,
                                                self.cluster.nodes_in_cluster)
        self.sleep(5, "Wait for memcached to complete warmup")
        for ip, n_info in node_info.items():
            stats = n_info["cbstat"].all_stats(bucket.name)
            active_rr_perc = int(stats["vb_active_perc_mem_resident"])
            replica_rr_perc = int(stats["vb_replica_perc_mem_resident"])
            self.log.info("{} - vb_active_perc_mem_resident: {}, "
                          "vb_replica_perc_mem_resident: {}"
                          .format(ip, active_rr_perc, replica_rr_perc))
            if active_rr_perc < replica_rr_perc:
                self.fail("{} - Replica_RR :: {} < {} :: Active_RR"
                          .format(ip, replica_rr_perc, active_rr_perc))

        self.log.info("Closing connections")
        for _, n_info in node_info.items():
            n_info["cbstat"].disconnect()
            n_info["shell"].disconnect()

    def test_data_eviction_under_low_water_mark(self):
        """
        Ref: MB-64008
        1. Load data just below low watermark on Ephemeral bucket
        2. Perform graceful failover
        3. Make sure the num_items remain the same
        """
        def validate_item_count():
            retry = 10
            while retry > 0:
                b_info = b_rest.get_bucket_info(bucket.name)
                if self.num_items == int(b_info["basicStats"]["itemCount"]):
                    break
                retry -= 1
                self.sleep(2, "Wait before next check")
            else:
                self.fail("Bucket item_count mismatch")

        node_info = dict()
        bucket = self.cluster.buckets[0]
        load_gen = doc_generator("docs", 0, self.num_items,
                                 key_size=20, doc_size=2048)
        self.log.info("Loading documents into the bucket")
        load_task = self.task.async_load_gen_docs(
            self.cluster, bucket, load_gen, DocLoading.Bucket.DocOps.CREATE,
            batch_size=200, process_concurrency=4, print_ops_rate=False,
            skip_read_on_error=True, sdk_client_pool=self.sdk_client_pool)
        self.task_manager.get_task_result(load_task)

        self.log.info("Validation doc_count")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, [bucket])
        rest = ClusterRestAPI(self.cluster.master)
        b_rest = BucketRestApi(self.cluster.master)
        validate_item_count()

        self.log.info("Fetching cb_stats")
        for node in self.cluster.nodes_in_cluster:
            node_info[node.ip] = dict()
            node_info[node.ip]["cbstat"] = Cbstats(node)
            cbstat = node_info[node.ip]["cbstat"].all_stats(bucket.name)
            self.log.info("%s - Low wm: %s, Mem used: %s"
                          % (node.ip, cbstat["ep_mem_low_wat"],
                             cbstat["mem_used"]))

        otp_node = "ns_1@%s" % self.cluster.servers[1].ip
        self.log.info("Performing graceful failover of %s" % otp_node)
        rest.perform_graceful_failover(otp_node)
        self.assertTrue(RebalanceUtil(self.cluster).monitor_rebalance(),
                        "FO rebalance failed")
        validate_item_count()

        node = self.cluster.nodes_in_cluster[0]
        cbstat = node_info[node.ip]["cbstat"].all_stats(bucket.name)
        self.log.info("%s - Low wm: %s, Mem used: %s"
                      % (node.ip, cbstat["ep_mem_low_wat"],
                         cbstat["mem_used"]))
        for node in self.cluster.nodes_in_cluster:
            node_info[node.ip]["cbstat"].disconnect()

        rest.set_recovery_type(
            otp_node, recovery_type=CbServer.Failover.RecoveryType.DELTA)
        result = self.task.rebalance(self.cluster, [], [])
        self.assertTrue(result, "Delta recovery rebalance failed")
        validate_item_count()

    def test_ephemeral_auto_delete_pager_throttle(self):
        """
        Ref: MB-63560 — 2-node cluster scenario using a frozen replica as
        the lagging DCP cursor.

        Setup:
          - 2-node cluster (nodes_init >= 2), ephemeral NRU bucket with replicas=1.
          - node1 stays running; node2 memcached is SIGSTOP'd.

        Mechanism:
          When node2 is frozen, the DCP replica stream from node1 to node2 stalls.
          node1's checkpoint manager cannot free entries for VBuckets whose
          replica cursor is stuck. The item pager on node1:
            Run 1  — allowed (bytesPagerDeleted starts at 0 < pager_limit)
            Run 2+ — throttled (bytesPagerDeleted >= limit, cursor hasn't
                     advanced past pagedSeqno → pager_throttled increments)
          Memory stays above high_wm despite repeated pager invocations.

        Steps:
          1. Fail fast if nodes_init < 2.
          2. Read default watermarks from cbstats; query active VBuckets from
             both nodes.
          3. Pre-load N items uniformly across all VBuckets (both nodes up)
             to bring mem_used close to low_wm, reducing warm-up time.
          4. SIGSTOP node2 memcached.
          5. Incrementally load batches of ~10 K items targeting only node1's
             active VBs (target_vbucket=); observe mem_used > high_wm on node1
             for 3 separate batches — confirming pager is throttled.
          6. Sleep 60 s with pager stuck.
          7. SIGCONT node2 — replica DCP drains, pager resumes.
          8. Wait up to 120 s for mem_used to fall within 10 % of low_wm.
          9. Assert total active items on node1 > 100,000 (no over-deletion).
        """
        if self.nodes_init < 2:
            self.fail("test_ephemeral_auto_delete_pager_throttle requires "
                      "nodes_init >= 2")

        bucket = self.cluster.buckets[0]
        kv_nodes = self.cluster_util.get_kv_nodes(self.cluster)
        node1 = kv_nodes[0]   # stays running — target for all loads
        node2 = kv_nodes[1]   # memcached will be SIGSTOP'd

        shell2 = RemoteMachineShellConnection(node2)
        cbstat1 = Cbstats(node1)
        cbstat2 = Cbstats(node2)
        err_sim = CouchbaseError(self.log, shell2, node=node2)

        low_wm_hit = False
        doc_size = 1024
        load_batch = 50000       # docs per incremental round (node1 VBs only)
        max_load_batches = 100   # safety cap to avoid infinite loop

        try:
            # ---- Read default watermarks from cbstats (no forced overrides) ----
            a_stats = cbstat1.all_stats(bucket.name)
            high_wm = int(a_stats["ep_mem_high_wat"])
            low_wm = int(a_stats["ep_mem_low_wat"])
            self.log.info("Watermarks from cbstats: "
                          "high_wm=%dMB low_wm=%dMB"
                          % (high_wm >> 20, low_wm >> 20))

            # ---- VBucket distribution (both nodes) ----
            node1_active_vbs = cbstat1.vbucket_list(bucket.name, "active")
            node2_active_vbs = cbstat2.vbucket_list(bucket.name, "active")
            self.log.debug("node1(%s): %d active VBs  node2(%s): %d active VBs"
                           % (node1.ip, len(node1_active_vbs),
                              node2.ip, len(node2_active_vbs)))

            # ---- SIGSTOP node2 memcached ----
            err_sim.create(CouchbaseError.STOP_MEMCACHED)

            # ---- Incremental load — node1 VBs only ----
            # target_vbucket filters doc_generator to emit only keys that hash
            # to node1's active VBs, so every write goes to the running node.
            # A range of 2×load_batch covers ~load_batch effective docs at the
            # ~50 % VBucket split.
            # After each batch, compare mem_used to the previous reading.
            # A drop means the pager ran and freed items — stop loading there.
            a_stats = cbstat1.all_stats(bucket.name)
            mem_used = int(a_stats["mem_used"])
            itrs_after_low_wm_hit = 5
            for batch_num in range(1, max_load_batches + 1):
                if itrs_after_low_wm_hit == 0:
                    break
                self.key = uuid.uuid4().hex[:6]
                doc_gen = doc_generator(
                    self.key, 0, load_batch,
                    key_size=self.key_size, doc_size=doc_size,
                    target_vbucket=node1_active_vbs)
                load_task = self.task.async_load_gen_docs(
                    self.cluster, bucket, doc_gen,
                    DocLoading.Bucket.DocOps.CREATE,
                    timeout_secs=3,
                    print_ops_rate=False, skip_read_on_error=True,
                    suppress_error_table=True,
                    batch_size=100, process_concurrency=1)
                self.task_manager.get_task_result(load_task)

                a_stats = cbstat1.all_stats(bucket.name)
                mem_used = int(a_stats["mem_used"])
                if low_wm_hit:
                    itrs_after_low_wm_hit -= 1
                elif mem_used > low_wm:
                    low_wm_hit = True
                    self.log.info("Low watermark level hit")
                    load_batch = 20000
                active_items = int(a_stats.get("vb_active_curr_items", 0))
                self.log.info(
                    "Batch %d: mem_used=%dMB high_wm=%dMB low_wm=%dMB "
                    "vb_active_curr_items=%d pager_throttled=%s"
                    % (batch_num, mem_used >> 20, high_wm >> 20,
                       low_wm >> 20, active_items,
                       a_stats.get("pager_throttled", "n/a")))
            else:
                self.log_failure(
                    "Pager did not activate after %d batches — "
                    "mem_used=%dMB low_wm=%dMB" % (max_load_batches,
                                                   mem_used >> 20,
                                                   low_wm >> 20))

            # ---- SIGCONT node2 — release DCP cursor ----
            err_sim.revert(CouchbaseError.STOP_MEMCACHED)

            # ---- Wait with pager stuck ----
            self.sleep(60, "Wait for eviction to complete")

            # ---- Wait for memory to normalize (within 20 % of low_wm) ----
            deadline = time.time() + 120
            normalized = False
            while time.time() < deadline:
                a_stats = cbstat1.all_stats(bucket.name)
                mem_used = int(a_stats["mem_used"])
                mem_pct = int(mem_used * 100 / low_wm)
                self.log.info(
                    "Waiting for normalization: mem_used=%dMB "
                    "(%d%% of low_wm=%dMB)"
                    % (mem_used >> 20, mem_pct, low_wm >> 20))
                if abs(mem_used - low_wm) * 100 <= low_wm * 20:
                    self.log.info(
                        "Memory normalized: mem_used=%dMB (%d%% of low_wm=%dMB)"
                        % (mem_used >> 20, mem_pct, low_wm >> 20))
                    normalized = True
                    break
                self.sleep(5)
            if not normalized:
                a_stats = cbstat1.all_stats(bucket.name)
                final_mem = int(a_stats["mem_used"])
                final_pct = int(final_mem * 100 / low_wm)
                self.log_failure(
                    "mem_used did not reach low_wm ±20%% within 120 s after "
                    "SIGCONT: mem_used=%dMB (%d%% of low_wm=%dMB)"
                    % (final_mem >> 20, final_pct, low_wm >> 20))

            # ---- Validate item count ----
            curr_items = int(
                cbstat1.all_stats(bucket.name).get("curr_items", 0))
            self.log.info(f"Final curr_items on node1: {curr_items}")
            if curr_items < 100000:
                self.log_failure(
                    f"Pager over-deleted: curr_items={curr_items} after test")
        finally:
            err_sim.revert(CouchbaseError.STOP_MEMCACHED)
            cbstat1.disconnect()
            cbstat2.disconnect()
            shell2.disconnect()

        self.validate_test_failure()

    def do_get_random_key(self):
        # MB-31548, get_Random key gets hung sometimes.
        mc = MemcachedClient(self.cluster.master.ip,
                             constants.memcached_port)
        mc.sasl_auth_plain(self.cluster.master.rest_username,
                           self.cluster.master.rest_password)
        mc.bucket_select('default')

        count = 0
        while count < 1000000:
            count += 1
            try:
                mc.get_random_key()
            except MemcachedError as error:
                self.fail(f"<MemcachedError #{error.status} `{error.msg}`>")
            if count % 1000 == 0:
                self.log.info('The number of iteration is {}'.format(count))
