# -*- coding: utf-8 -*-
import copy

from cb_constants import DocLoading
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_tools.cbstats import Cbstats
from couchbase_helper.documentgenerator import doc_generator
from failover.failoverbasetest import FailoverBaseTest
from rebalance_utils.rebalance_util import RebalanceUtil
from remote.remote_util import RemoteUtilHelper
from sdk_exceptions import SDKException
from shell_util.remote_connection import RemoteMachineShellConnection
from throttling_helper import ThrottlingHelper

GRACEFUL = "graceful"


class FailoverTests(FailoverBaseTest):
    def setUp(self):
        super(FailoverTests, self).setUp()
        self.run_time_create_load_gen = self.gen_create = doc_generator(
            self.key,
            self.num_items,
            self.num_items*2,
            key_size=self.key_size,
            doc_size=self.doc_size,
            doc_type=self.doc_type)
        self.server_map = self.get_server_map()

        # Initialize Throttling Helper
        self.throttling_helper = ThrottlingHelper(self.cluster.master, self.log)
        self.throttle_stats_before = {}

    def tearDown(self):
        super(FailoverTests, self).tearDown()

    def test_failover_firewall(self):
        self.common_test_body('firewall')

    def test_failover_normal(self):
        self.common_test_body('normal')

    def test_failover_stop_server(self):
        self.common_test_body('stop_server')

    def test_failover_then_add_back(self):
        self.add_back_flag = True
        self.common_test_body('normal')

    def test_failover_then_add_back_and_rebalance_in(self):
        self.add_back_flag = True
        self.common_test_body('normal', rebalance_type="in")

    def test_failover_then_add_back_and_rebalance_out(self):
        self.add_back_flag = True
        self.common_test_body('normal', rebalance_type="out")

    def test_failover_then_add_back_and_swap_rebalance(self):
        self.add_back_flag = True
        self.common_test_body('normal', rebalance_type="swap")

    def validate_throttling_after_failover(self):
        """
        Validate rate limiting stats after failover and rebalance.
        """
        if self.throttling_helper.is_rate_limiting_enabled(self.input):
            for bucket in self.buckets:
                throttle_stats_after = self.throttling_helper.get_throttle_stats(bucket.name)
                self.throttling_helper.log_throttle_stats_comparison(
                    bucket.name, "Post-failover", throttle_stats_after)

                # Failover/Rebalance operations should not be throttled
                self.assertTrue(
                    self.throttling_helper.verify_no_client_throttling_during_operation(
                        bucket.name, self.throttle_stats_before[bucket.name], throttle_stats_after),
                    f"Internal failover/rebalance operations on {bucket.name} were unexpectedly throttled")

    def common_test_body(self, failover_reason, rebalance_type=None):
        """
            Main Test body which contains the flow of the failover basic steps
            1. Starts Operations if programmed into the test case(before/after)
            2. Start View and Index Building operations
            3. Failover K out of N nodes (failover can be HARD/GRACEFUL)
            4.1 Rebalance the cluster is failover of K nodeStatuses
            4.2 Run Add-Back operation with recoveryType = (full/delta)
                with rebalance
            5. Verify all expected operations completed by checking
               stats, replicaiton, views, data correctness
        """
        # Pick the reference node for communication
        # We pick a node in the cluster which will NOT be failed over
        self.filter_list = []
        if self.failoverMaster:
            self.master = self.cluster.servers[1]
        else:
            self.master = self.cluster.master
        self.log.info(" Picking node {0} as reference node for test case"
                      .format(self.master.ip))
        self.print_test_params(failover_reason)
        self.rest = ClusterRestAPI(self.master)

        # Capture throttle stats before failover
        if self.throttling_helper.is_rate_limiting_enabled(self.input):
            for bucket in self.buckets:
                self.throttle_stats_before[bucket.name] = \
                    self.throttling_helper.get_throttle_stats(bucket.name)
                self.throttling_helper.log_throttle_stats_comparison(
                    bucket.name, "Pre-failover", self.throttle_stats_before[bucket.name])

        self.nodes = self.cluster_util.get_otp_nodes(self.master)
        # Set the data path for the cluster
        status, content = self.rest.node_details()
        self.data_path = content["storage"]["hdd"][0]["path"]

        # Variable to decide the durability outcome
        durability_will_fail = False
        # Variable to track the number of nodes failed
        num_nodes_failed = 1

        # Find nodes that will undergo failover
        if self.failoverMaster:
            self.chosen = self.cluster_util.pick_nodes(
                self.master, howmany=1, target_node=self.servers[0])
        else:
            self.chosen = self.cluster_util.pick_nodes(
                self.master, howmany=self.num_failed_nodes)

        # Perform operations - Create/Update/Delete
        # self.withMutationOps = True => Run Operations in parallel to failover
        # self.withMutationOps = False => Run Operations Before failover
        self.load_initial_data()
        if not self.withMutationOps:
            self.run_mutation_operations()

        if self.test_abort_snapshot:
            self.log.info("Creating abort scenarios for vbs")
            for server in self.cluster_util.get_kv_nodes(self.cluster):
                ssh_shell = RemoteMachineShellConnection(server)
                cbstats = Cbstats(server)
                replica_vbs = cbstats.vbucket_list(
                    self.cluster.buckets[0].name, "replica")
                cbstats.disconnect()
                load_gen = doc_generator(self.key, 0, 5000,
                                         target_vbucket=replica_vbs)
                success = self.bucket_util.load_durable_aborts(
                    ssh_shell, server, [load_gen], self.cluster,
                    self.cluster.buckets[0], self.durability_level,
                    DocLoading.Bucket.DocOps.UPDATE, "all_aborts")
                if not success:
                    self.log_failure("Simulating aborts failed")
                ssh_shell.disconnect()

            self.validate_test_failure()

        # Perform View Creation Tasks and
        # check for completion if required before failover
        if self.withViewsOps:
            self.run_view_creation_operations(self.servers)
            if not self.createIndexesDuringFailover:
                self.query_and_monitor_view_tasks(self.servers)

        # Take snap-shot of data set used for validation
        record_static_data_set = {}
        if not self.withMutationOps:
            record_static_data_set = self.bucket_util.get_data_set_all(
                self.cluster.servers, self.cluster.buckets, path=None)

        prev_vbucket_stats = self.bucket_util.get_vbucket_seqnos(
            self.servers[:self.nodes_init], self.cluster.buckets)
        prev_failover_stats = self.bucket_util.get_failovers_logs(
            self.servers[:self.nodes_init], self.cluster.buckets)

        # Perform Operations related to failover
        if self.withMutationOps or self.withViewsOps or self.compact:
            self.run_failover_operations_with_ops(self.chosen, failover_reason)
        else:
            self.run_failover_operations(self.chosen, failover_reason)

        # Decide whether the durability is going to fail or not
        if self.num_failed_nodes >= 1 and self.num_replicas > 1:
            durability_will_fail = True

        # Construct target vbucket list from the nodes
        # which are going to be failed over
        vbucket_list = list()
        for target_node in self.chosen:
            for server in self.servers:
                if server.ip == target_node.ip:
                    # Comment out the break once vbucket_list method is fixed
                    break
                    cb_stats = Cbstats(server)
                    vbuckets = cb_stats.vbucket_list(
                        self.cluster.buckets[0].name,
                        self.target_vbucket_type)
                    cb_stats.disconnect()
                    vbucket_list += vbuckets

        # Code to generate doc_loaders that will work on vbucket_type
        # based on targeted nodes. This will perform CRUD only on
        # vbuckets which will be affected by the failover
        self.gen_create = doc_generator(
            self.key, self.num_items, self.num_items * 1.5,
            target_vbucket=vbucket_list)
        self.gen_update = doc_generator(
            self.key, self.num_items / 2, self.num_items,
            target_vbucket=vbucket_list)
        self.gen_delete = doc_generator(
            self.key, self.num_items / 4, self.num_items / 2 - 1,
            target_vbucket=vbucket_list)
        self.afterfailover_gen_create = doc_generator(
            self.key, self.num_items * 1.6, self.num_items * 2,
            target_vbucket=vbucket_list)
        self.afterfailover_gen_update = doc_generator(
            self.key, 1, self.num_items / 4,
            target_vbucket=vbucket_list)
        self.afterfailover_gen_delete = doc_generator(
            self.key, self.num_items * 0.5, self.num_items * 0.75,
            target_vbucket=vbucket_list)

        # Perform Add Back Operation with Rebalance
        # or only Rebalance with verifications
        if not self.gracefulFailoverFail and self.runRebalanceAfterFailover:
            if self.failover_onebyone:
                # Reset it back to False
                durability_will_fail = False
                for node_chosen in self.chosen:
                    if num_nodes_failed > 1:
                        durability_will_fail = True

                    if self.add_back_flag:
                        # In add-back case, durability should never fail, since
                        # the num_nodes in the cluster will remain the same
                        self.run_add_back_operation_and_verify(
                            [node_chosen], prev_vbucket_stats,
                            record_static_data_set, prev_failover_stats,
                            rebalance_type=rebalance_type)
                    else:
                        self.run_rebalance_after_failover_and_verify(
                            [node_chosen], prev_vbucket_stats,
                            record_static_data_set, prev_failover_stats,
                            durability_will_fail=durability_will_fail)
                    num_nodes_failed += 1
            else:
                if self.add_back_flag:
                    self.run_add_back_operation_and_verify(
                        self.chosen, prev_vbucket_stats,
                        record_static_data_set, prev_failover_stats,
                        durability_will_fail=durability_will_fail,
                        rebalance_type=rebalance_type)
                else:
                    self.run_rebalance_after_failover_and_verify(
                        self.chosen, prev_vbucket_stats,
                        record_static_data_set, prev_failover_stats,
                        durability_will_fail=durability_will_fail)
        else:
            return

        # Will verify_unacked_bytes only if the durability is not going to fail
        if self.during_ops is None and not durability_will_fail:
            self.bucket_util.verify_unacked_bytes_all_buckets(
                self.cluster,
                filter_list=self.filter_list)

    def run_rebalance_after_failover_and_verify(self, chosen,
                                                prev_vbucket_stats,
                                                record_static_data_set,
                                                prev_failover_stats,
                                                durability_will_fail=False):
        """ Method to run rebalance after failover and verify """
        tasks_info = list()
        # Need a delay > min because MB-7168
        _servers_ = self.filter_servers(self.servers[:self.nodes_init], chosen)
        if not self.atomicity:
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets,
                check_ep_items_remaining=False)
        self.sleep(5, "after failover before invoking rebalance...")
        if not self.atomicity:
            tasks_info = self.subsequent_load_gen()
        # Rebalance after Failover operation
        self.rest.rebalance(known_nodes=[node.id for node in self.nodes],
                            eject_nodes=[node.id for node in chosen])
        # Perform Compaction
        if self.compact:
            for bucket in self.buckets:
                self.cluster.compact_bucket(self.master, bucket)
        # Perform View Validation if Supported
        nodes = self.filter_servers(self.servers[:self.nodes_init], chosen)
        if self.withViewsOps:
            self.query_and_monitor_view_tasks(nodes)

        # Run operations if required during rebalance after failover
        if self.withMutationOps:
            self.run_mutation_operations_after_failover()

        # Kill or restart operations
        if self.killNodes or self.stopNodes or self.firewallOnNodes:
            self.victim_node_operations(node=chosen[0])
            self.sleep(60)
            self.log.info(" Start Rebalance Again !")
            self.rest.rebalance(known_nodes=[node.id for node in self.nodes],
                                eject_nodes=[node.id for node in chosen])

        retry_exceptions = SDKException.TimeoutException \
            + SDKException.RequestCanceledException \
            + SDKException.DurabilityAmbiguousException \
            + SDKException.DurabilityImpossibleException \
            + SDKException.TemporaryFailureException

        # Rebalance Monitoring
        reb_util = RebalanceUtil(self.cluster)
        msg = "rebalance failed while removing failover nodes {0}" \
              .format([node.id for node in chosen])
        self.assertTrue(reb_util.monitor_rebalance(stop_if_loop=True), msg=msg)

        self.sleep(30)
        if not self.atomicity:
            # Retry of failed CRUDs during rebalance phase
            for task in tasks_info:
                self.task_manager.get_task_result(task)
            self.bucket_util.verify_doc_op_task_exceptions(
                tasks_info, self.cluster, load_using=self.load_docs_using)
            self.bucket_util.log_doc_ops_task_failures(tasks_info)

            # Loading new data post rebalance
            tasks_info = self.loadgen_docs(retry_exceptions=retry_exceptions,
                                           task_verification=True)
            for task in tasks_info:
                self.task_manager.get_task_result(task)
            self.bucket_util.verify_doc_op_task_exceptions(
                tasks_info, self.cluster, load_using=self.load_docs_using)
            self.bucket_util.log_doc_ops_task_failures(tasks_info)
            for task, task_info in tasks_info.items():
                self.assertFalse(
                    task_info['ops_failed'],
                    "Doc ops failed for task: {}".format(task.thread_name))

        #  Drain Queue and make sure intra-cluster replication is complete
        self.log.info("Begin VERIFICATION for Rebalance after Failover Only")
        if not self.atomicity:
            self.bucket_util.verify_cluster_stats(
                self.cluster, self.num_items * 2,
                check_bucket_stats=True,
                check_ep_items_remaining=False)
        # Verify all data set with meta data if failover happens after failover
        if not self.withMutationOps:
            self.sleep(60)
            self.bucket_util.data_analysis_all(record_static_data_set,
                                               _servers_, self.buckets,
                                               path=None, addedItems=None)

        # Check Cluster Stats and Data as well if max_verify > 0
        # Check Failover logs :: Not sure about this logic,
        # currently not checking, will update code once confirmed
        # Currently, only  for checking case where we  have graceful failover
        if self.graceful and not self.atomicity:
            new_failover_stats = self.bucket_util.compare_failovers_logs(
                self.cluster,
                prev_failover_stats,
                self.cluster_util.get_kv_nodes(self.cluster),
                self.cluster.buckets)
            new_vbucket_stats = self.bucket_util.compare_vbucket_seqnos(
                self.cluster,
                prev_vbucket_stats,
                self.cluster_util.get_kv_nodes(self.cluster),
                self.cluster.buckets)
            self.bucket_util.compare_vbucketseq_failoverlogs(
                    new_vbucket_stats, new_failover_stats)
        # Verify Active and Replica Bucket Count
        if self.num_replicas > 0:
            nodes = self.cluster_util.get_nodes_in_cluster(self.cluster)
            self.bucket_util.vb_distribution_analysis(
                self.cluster,
                servers=nodes,
                buckets=self.buckets,
                num_replicas=self.num_replicas,
                std=20.0)
        self.log.info("End VERIFICATION for Rebalance after Failover Only")
        # Validate throttling after failover
        self.validate_throttling_after_failover()

    def run_add_back_operation_and_verify(self, chosen, prev_vbucket_stats,
                                          record_static_data_set,
                                          prev_failover_stats,
                                          durability_will_fail=False,
                                          rebalance_type=None):
        """
        Method to run add-back operation with recovery type = (delta/full).
        It also verifies if the operations are correct with data
        verification steps
        """
        tasks_info = dict()
        _servers_ = self.filter_servers(self.servers[:self.nodes_init], chosen)
        if not self.atomicity:
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets,
                check_ep_items_remaining=False)
        recovery_type_map = self.define_maps_during_failover(self.recoveryType)
        file_maps_for_verification = self.create_file(chosen, self.buckets,
                                                      self.server_map)
        index = 0
        for node in chosen:
            self.sleep(5)
            if self.recoveryType:
                # define precondition for recovery type
                self.rest.set_recovery_type(
                    otp_node=node.id, recovery_type=self.recoveryType[index])
                index += 1
        self.sleep(5, "After failover before invoking rebalance...")
        if not self.atomicity:
            tasks_info = self.subsequent_load_gen()
        rebalance = self.task.async_rebalance(self.cluster, [], [])
        self.task.jython_task_manager.get_task_result(rebalance)
        self.sleep(30, "After rebalance completes")
        for task in tasks_info:
            self.task_manager.get_task_result(task)
        self.assertTrue(rebalance)

        if not self.atomicity:
            self.bucket_util.verify_doc_op_task_exceptions(
                tasks_info, self.cluster, load_using=self.load_docs_using)
            self.bucket_util.log_doc_ops_task_failures(tasks_info)

        # Perform Compaction
        if self.compact:
            for bucket in self.buckets:
                self.cluster.compact_bucket(self.master, bucket)

        # Perform View Validation if Supported
        nodes = self.filter_servers(self.servers[:self.nodes_init], chosen)
        if self.withViewsOps:
            self.query_and_monitor_view_tasks(nodes)

        # Run operations if required during rebalance after failover
        if self.withMutationOps:
            self.run_mutation_operations_after_failover()

        # Kill or restart operations
        if self.killNodes or self.stopNodes or self.firewallOnNodes:
            self.victim_node_operations(node=chosen[0])
            self.sleep(60)
            self.log.info(" Start Rebalance Again !")
            self.rest.rebalance(known_nodes=[node.id for node in self.nodes],
                                delta_recovery_buckets=self.deltaRecoveryBuckets)

        retry_exceptions = SDKException.TimeoutException \
            + SDKException.RequestCanceledException \
            + SDKException.DurabilityAmbiguousException \
            + SDKException.DurabilityImpossibleException \
            + SDKException.TemporaryFailureException

        if not self.atomicity:
            # CRUDs while rebalance is running in parallel
            tasks_info = self.loadgen_docs(retry_exceptions=retry_exceptions)

        if rebalance_type == "in":
            rebalance = self.task.rebalance(self.cluster,
                                            [self.servers[self.nodes_init]],
                                            [])
            self.assertTrue(rebalance)

        if rebalance_type == "out":
            # Use the first chosen node for out rebalance instead of hardcoded index
            rebalance = self.task.rebalance(self.cluster,
                                            [],
                                            [chosen[0]])
            self.assertTrue(rebalance)

        if rebalance_type == "swap":
            # Use the first chosen node for swap rebalance instead of hardcoded index
            rebalance = self.task.rebalance(self.cluster,
                                            [self.servers[self.nodes_init]],
                                            [chosen[0]])
            self.assertTrue(rebalance)

        if not self.atomicity:
            for task in tasks_info:
                self.task_manager.get_task_result(task)
            self.bucket_util.verify_doc_op_task_exceptions(
                tasks_info, self.cluster, load_using=self.load_docs_using)
            self.bucket_util.log_doc_ops_task_failures(tasks_info)

        # Check if node has to be killed or restarted during rebalance
        # Monitor Rebalance
        msg = "rebalance failed while removing failover nodes {0}" \
              .format(chosen)
        reb_util = RebalanceUtil(self.cluster)
        self.assertTrue(reb_util.monitor_rebalance(stop_if_loop=True), msg=msg)

        self.sleep(30)
        if not self.atomicity:
            # Retry of failed keys after rebalance
            tasks_info = self.loadgen_docs(retry_exceptions=retry_exceptions,
                                           task_verification=True)
            for task, tasks_info in tasks_info.items():
                self.task_manager.get_task_result(task)
            self.bucket_util.verify_doc_op_task_exceptions(
                tasks_info, self.cluster, load_using=self.load_docs_using)
            self.bucket_util.log_doc_ops_task_failures(tasks_info)
            for task, task_info in tasks_info.items():
                self.assertFalse(
                    task_info['ops_failed'],
                    "Doc ops failed for task: {}".format(task.thread_name))

        # Drain ep_queue & make sure that intra-cluster replication is complete
        if not self.atomicity:
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets,
                check_ep_items_remaining=False)

        self.log.info("Begin VERIFICATION for Add-back and rebalance")

        # Verify Stats of cluster and Data is max_verify > 0
        if not self.atomicity:
            self.bucket_util.verify_cluster_stats(
                self.cluster, self.num_items * 2,
                check_bucket_stats=True,
                check_ep_items_remaining=False)

        # Verify recovery Type succeeded if we added-back nodes
        self.verify_for_recovery_type(chosen, self.server_map,
                                      self.cluster.buckets,
                                      recovery_type_map,
                                      file_maps_for_verification,
                                      self.deltaRecoveryBuckets)

        # Comparison of all data if required
        if not self.withMutationOps:
            self.sleep(60)
            self.bucket_util.data_analysis_all(
                record_static_data_set,
                self.servers, self.cluster.buckets,
                path=None, addedItems=None)

        # Verify if vbucket sequence numbers and failover logs are as expected
        # We will check only for version > 2.5.* & if the failover is graceful
        if self.graceful and not self.atomicity and not self.durability_level:
            new_vbucket_stats = self.bucket_util.compare_vbucket_seqnos(
                self.cluster,
                prev_vbucket_stats,
                self.cluster_util.get_kv_nodes(self.cluster),
                self.cluster.buckets)
            new_failover_stats = self.bucket_util.compare_failovers_logs(
                self.cluster,
                prev_failover_stats,
                self.cluster_util.get_kv_nodes(self.cluster),
                self.cluster.buckets)
            self.bucket_util.compare_vbucketseq_failoverlogs(
                    new_vbucket_stats, new_failover_stats)

        # Verify Active and Replica Bucket Count
        if self.num_replicas > 0:
            nodes = self.cluster_util.get_nodes_in_cluster(self.cluster)
            self.bucket_util.vb_distribution_analysis(
                self.cluster,
                servers=nodes,
                buckets=self.cluster.buckets,
                num_replicas=self.num_replicas,
                std=20.0)

        self.log.info("End VERIFICATION for Add-back and rebalance")
        # Validate throttling after failover
        self.validate_throttling_after_failover()

    def print_test_params(self, failover_reason):
        """ Method to print test parameters """
        self.log.critical("\n"
                          f"num_replicas : {self.num_replicas}\n"
                          f"recoveryType : {self.recoveryType}\n"
                          f"failover_reason : {failover_reason}\n"
                          f"num_failed_nodes : {self.num_failed_nodes}\n"
                          f"picking server : {self.master.ip} as the master")

    def run_failover_operations(self, chosen, failover_reason):
        """
        Method to run fail over operations used in the test scenario based on
        failover reason
        """
        # Perform Operations related to failover
        graceful_count = 0
        graceful_failover = True
        for node in chosen:
            unreachable = False
            if failover_reason == 'stop_server':
                unreachable = True
                self.cluster_util.stop_server(self.cluster, node)
                self.log.info("10 secs delay for membase-server to shutdown")
                # wait for 5 minutes until node is down
                self.assertTrue(self.cluster_util.wait_for_node_status(
                    self.cluster, node, "unhealthy", self.wait_timeout * 10),
                    msg="node status is healthy even after waiting for 5 mins")
            elif failover_reason == "firewall":
                unreachable = True
                self.filter_list.append(node.ip)
                server = [srv for srv in self.servers if node.ip == srv.ip][0]
                RemoteUtilHelper.enable_firewall(
                    server, bidirectional=self.bidirectional)
                status = self.cluster_util.wait_for_node_status(
                    self.cluster, node, "unhealthy", self.wait_timeout * 10)
                if status:
                    self.log.info("node {0}:{1} is 'unhealthy' as expected"
                                  .format(node.ip, node.port))
                else:
                    # verify iptables on the node if something wrong
                    for server in self.servers:
                        if server.ip == node.ip:
                            shell = RemoteMachineShellConnection(server)
                            info = shell.extract_remote_info()
                            if info.type.lower() == "windows":
                                o, r = shell.execute_command("netsh advfirewall show allprofiles")
                                shell.log_command_output(o, r)
                            else:
                                o, r = shell.execute_command("/sbin/iptables --list")
                                shell.log_command_output(o, r)
                            shell.disconnect()
                    self.cluster_util.print_UI_logs(self.cluster.master)
                    _, json_parsed = self.rest.get_node_statuses()
                    self.log.info("nodeStatuses: {0}".format(json_parsed))
                    self.fail("node status is not unhealthy even after waiting for 5 minutes")
            # verify the failover type
            if self.check_verify_failover_type:
                graceful_count, graceful_failover = self.verify_failover_type(
                    node, graceful_count, self.num_replicas, unreachable)
            # define precondition check for failover
            reb_util = RebalanceUtil(self.cluster)
            if self.graceful and graceful_failover:
                status, _ = self.rest.perform_graceful_failover(node.id)
                if self.stopGracefulFailover or self.killNodes \
                        or self.stopNodes or self.firewallOnNodes:
                    self.victim_node_operations(node)
                    # Start Graceful Again
                    self.log.info(" Start Graceful Failover Again !")
                    self.sleep(60)
                    status, _ = self.rest.perform_graceful_failover(node.id)
                    msg = "graceful failover failed for nodes {0}" \
                        .format(node.id)
                    self.assertTrue(
                        reb_util.monitor_rebalance(stop_if_loop=True),
                        msg=msg)
            else:
                status, _ = self.rest.perform_hard_failover(node.id)
                msg = "rebalance failed while removing failover nodes {0}"\
                      .format(node.id)
                self.assertTrue(
                    reb_util.monitor_rebalance(stop_if_loop=True),
                    msg=msg)
            failed_over = status

            # Check for negative cases
            if self.graceful and (failover_reason in ['stop_server',
                                                      'firewall']):
                if failed_over:
                    # MB-10479
                    self.cluster_util.print_UI_logs(self.cluster.master)
                self.assertFalse(
                    failed_over,
                    "Graceful Failover was started for unhealthy node!!!")
                return
            elif self.gracefulFailoverFail and not failed_over:
                """ Check if the fail_over fails as expected """
                self.assertFalse(
                    failed_over,
                    "Graceful failover should fail due to not enough replicas")
                return

            # Check if failover happened as expected or re-try one more time
            if not failed_over:
                self.log.info("unable to failover the node the first time. try again in 60 seconds..")
                # try again in 75 seconds
                self.sleep(75)
                if self.graceful and graceful_failover:
                    self.rest.perform_graceful_failover(node.id)
                else:
                    self.rest.perform_hard_failover(node.id)
            if self.graceful and (failover_reason not in ['stop_server',
                                                          'firewall']):
                okay = self.cluster_util.rebalance_reached(self.cluster)
                self.assertTrue(okay, "rebalance failed for Graceful Failover, stuck or did not completed")

        # Verify Active and Replica Bucket Count
        if self.num_replicas > 0:
            nodes = self.filter_servers(self.servers, chosen)
            self.bucket_util.vb_distribution_analysis(
                self.cluster,
                servers=nodes,
                buckets=self.buckets,
                std=20.0,
                num_replicas=self.num_replicas,
                type="failover",
                graceful=(self.graceful and graceful_failover))

    def run_failover_operations_with_ops(self, chosen, failover_reason):
        """
        Method to run fail over operations used in the test scenario based on
        failover reason
        """
        # Perform Operations relalted to failover
        for node in chosen:
            if failover_reason == 'stop_server':
                self.cluster_util.stop_server(self.cluster, node)
                self.log.info("10 seconds delay to wait for membase-server to shutdown")
                # wait for 5 minutes until node is down
                self.assertTrue(self.cluster_util.wait_for_node_status(
                    self.cluster, node, "unhealthy", 300),
                    msg="node status is not unhealthy even "
                        "after waiting for 5 minutes")
            elif failover_reason == "firewall":
                self.filter_list.append(node.ip)
                server = [srv for srv in self.servers if node.ip == srv.ip][0]
                RemoteUtilHelper.enable_firewall(server, bidirectional=self.bidirectional)
                status = self.cluster_util.wait_for_node_status(
                    self.cluster, node, "unhealthy", 300)
                if status:
                    self.log.info("node {0}:{1} is 'unhealthy' as expected"
                                  .format(node.ip, node.port))
                else:
                    # verify iptables on the node if something wrong
                    for server in self.servers:
                        if server.ip == node.ip:
                            shell = RemoteMachineShellConnection(server)
                            info = shell.extract_remote_info()
                            if info.type.lower() == "windows":
                                o, r = shell.execute_command("netsh advfirewall show allprofiles")
                                shell.log_command_output(o, r)
                            else:
                                o, r = shell.execute_command("/sbin/iptables --list")
                                shell.log_command_output(o, r)
                            shell.disconnect()
                    self.cluster_util.print_UI_logs(self.cluster.master)
                    _, json_parsed = self.rest.get_node_statuses()
                    self.log.info("nodeStatuses: {0}".format(json_parsed))
                    self.fail("node status is not unhealthy even after waiting for 5 minutes")
            nodes = self.filter_servers(self.servers, chosen)
            if self.graceful:
                self.rest.perform_graceful_failover(node.id)
            else:
                self.rest.perform_hard_failover(node.id)
            # Perform Compaction
            compact_tasks = []
            if self.compact:
                for bucket in self.buckets:
                    compact_tasks.append(self.task.async_compact_bucket(
                        self.master, bucket))
            # Run View Operations
            if self.withViewsOps:
                self.query_and_monitor_view_tasks(nodes)
            # Run mutation operations
            if self.withMutationOps:
                self.run_mutation_operations()
            # failed_over.result()
            msg = "rebalance failed while removing failover nodes {0}" \
                  .format(node.id)
            reb_util = RebalanceUtil(self.cluster)
            reb_result = reb_util.monitor_rebalance(stop_if_loop=True)
            for task in compact_tasks:
                task.result()
            self.assertTrue(reb_result, msg=msg)

    def load_all_buckets(self, gen, op):
        if self.atomicity:
            task = self.task.async_load_gen_docs_atomicity(
                self.cluster, self.cluster.buckets, gen, op,
                exp=0,
                batch_size=10,
                process_concurrency=1,
                replicate_to=self.replicate_to,
                persist_to=self.persist_to,
                timeout_secs=self.sdk_timeout,
                transaction_timeout=self.transaction_timeout,
                commit=self.transaction_commit,
                durability=self.durability_level)
            self.task.jython_task_manager.get_task_result(task)
        else:
            tasks = []
            for bucket in self.cluster.buckets:
                tasks.append(self.task.async_load_gen_docs(
                    self.cluster, bucket, gen, op, 0,
                    active_resident_threshold=self.active_resident_threshold,
                    batch_size=20,
                    process_concurrency=1,
                    durability=self.durability_level,
                    timeout_secs=self.sdk_timeout,
                    load_using=self.load_docs_using))
            for task in tasks:
                self.task.jython_task_manager.get_task_result(task)

    def load_initial_data(self):
        """ Method to run operations Update/Delete/Create """
        # Load All Buckets if num_items > 0
        if self.atomicity:
            task = self.task.async_load_gen_docs_atomicity(
                self.cluster, self.cluster.buckets,
                self.gen_initial_create, "create",
                exp=0,
                batch_size=10,
                process_concurrency=8,
                replicate_to=self.replicate_to,
                persist_to=self.persist_to,
                timeout_secs=self.sdk_timeout,
                retries=self.sdk_retries,
                transaction_timeout=self.transaction_timeout,
                commit=self.transaction_commit,
                durability=self.durability_level)
            self.task.jython_task_manager.get_task_result(task)
        else:
            self.load_all_buckets(self.gen_initial_create, "create")
            self.bucket_util._wait_for_stats_all_buckets(
                self.cluster, self.cluster.buckets,
                check_ep_items_remaining=False)
        # self.bucket_util._verify_stats_all_buckets(self.servers, timeout=120)

    def run_mutation_operations(self):
        if DocLoading.Bucket.DocOps.CREATE in self.doc_ops:
            self.load_all_buckets(self.gen_create,
                                  DocLoading.Bucket.DocOps.CREATE)
        if DocLoading.Bucket.DocOps.UPDATE in self.doc_ops:
            self.load_all_buckets(self.gen_update,
                                  DocLoading.Bucket.DocOps.UPDATE)
        if DocLoading.Bucket.DocOps.DELETE in self.doc_ops:
            self.load_all_buckets(self.gen_delete,
                                  DocLoading.Bucket.DocOps.DELETE)

    def run_mutation_operations_after_failover(self):
        if DocLoading.Bucket.DocOps.CREATE in self.doc_ops:
            self.load_all_buckets(self.afterfailover_gen_create,
                                  DocLoading.Bucket.DocOps.CREATE)
        if DocLoading.Bucket.DocOps.UPDATE in self.doc_ops:
            self.load_all_buckets(self.afterfailover_gen_update,
                                  DocLoading.Bucket.DocOps.UPDATE)
        if DocLoading.Bucket.DocOps.DELETE in self.doc_ops:
            self.load_all_buckets(self.afterfailover_gen_delete,
                                  DocLoading.Bucket.DocOps.DELETE)

    def define_maps_during_failover(self, recoveryType=[]):
        """ Method to define nope ip, recovery type map """
        recovery_type_map = dict()
        index = 0
        for server in self.chosen:
            if recoveryType:
                recovery_type_map[server.ip] = recoveryType[index]
            index += 1
        return recovery_type_map

    def filter_servers(self, original_servers, filter_servers):
        """ Filter servers that have not failed over """
        _servers_ = copy.deepcopy(original_servers)
        for failed in filter_servers:
            for server in _servers_:
                if server.ip == failed.ip:
                    _servers_.remove(server)
                    self._cleanup_nodes.append(server)
        return _servers_

    def verify_for_recovery_type(self, chosen=[], serverMap={}, buckets=[],
                                 recoveryTypeMap={}, fileMap={},
                                 deltaRecoveryBuckets=[]):
        """ Verify recovery type is delta or full """
        summary = ""
        logic = True
        for server in self.chosen:
            shell = RemoteMachineShellConnection(serverMap[server.ip])
            os_type = shell.extract_remote_info()
            if os_type.type.lower() == 'windows':
                return
            for bucket in buckets:
                path = fileMap[server.ip][bucket.name]
                exists = shell.file_exists(path, "check.txt")
                if deltaRecoveryBuckets is not None:
                    if recoveryTypeMap[server.ip] == "delta" and (bucket.name in deltaRecoveryBuckets) and not exists:
                        logic = False
                        summary += "\n Failed Condition :: node {0}, bucket {1} :: Expected Delta, Actual Full".format(server.ip, bucket.name)
                    elif recoveryTypeMap[server.ip] == "delta" and (bucket.name not in deltaRecoveryBuckets) and exists:
                        summary += "\n Failed Condition :: node {0}, bucket {1} :: Expected Full, Actual Delta".format(server.ip, bucket.name)
                        logic = False
                else:
                    if recoveryTypeMap[server.ip] == "delta" and not exists:
                        logic = False
                        summary += "\n Failed Condition :: node {0}, bucket {1} :: Expected Delta, Actual Full".format(server.ip, bucket.name)
                    elif recoveryTypeMap[server.ip] == "full" and exists:
                        logic = False
                        summary += "\n Failed Condition :: node {0}, bucket {1} :: Expected Full, Actual Delta".format(server.ip, bucket.name)
            shell.disconnect()
        self.assertTrue(logic, summary)

    def run_view_creation_operations(self, servers):
        """" Run view Creation and indexing building tasks on servers """
        num_views = self.input.param("num_views", 5)
        is_dev_ddoc = self.input.param("is_dev_ddoc", True)
        ddoc_name = "ddoc1"

        query = dict()
        query["connectionTimeout"] = 60000
        query["full_set"] = "true"

        views = []
        tasks = []
        for bucket in self.buckets:
            temp = self.bucket_util.make_default_views(
                self.default_view, self.default_view_name, num_views,
                is_dev_ddoc, different_map=False)
            temp_tasks = self.bucket_util.async_create_views(
                self.master, ddoc_name, temp, bucket)
            views += temp
            tasks += temp_tasks

        timeout = max(self.wait_timeout * 4,
                      len(self.buckets) * self.wait_timeout * self.num_items/50000)

        for task in tasks:
            task.result(timeout=self.wait_timeout * 20)

    def query_and_monitor_view_tasks(self, servers):
        """ Monitor Query Tasks for their completion """
        num_views = self.input.param("num_views", 5)
        is_dev_ddoc = self.input.param("is_dev_ddoc", True)
        ddoc_name = "ddoc1"
        prefix = ("", "dev_")[is_dev_ddoc]
        self.verify_query_task()
        active_tasks = self.cluster_util.async_monitor_active_task(
            servers,
            "indexer", "_design/" + prefix + ddoc_name,
            wait_task=False)
        for active_task in active_tasks:
            result = self.task.jython_task_manager.get_task_result(active_task)
            self.assertTrue(result)

    def verify_query_task(self):
        """ Verify Query Results """
        num_views = self.input.param("num_views", 5)
        is_dev_ddoc = self.input.param("is_dev_ddoc", True)
        ddoc_name = "ddoc1"
        prefix = ("", "dev_")[is_dev_ddoc]
        query = dict()
        query["connectionTimeout"] = 60000
        query["full_set"] = "true"
        expected_rows = None
        timeout = None
        if self.active_resident_threshold == 0:
            timeout = 2400
        if self.max_verify:
            expected_rows = self.max_verify
            query["limit"] = expected_rows
        query["stale"] = "false"
        for bucket in self.buckets:
            self.bucket_util.perform_verify_queries(
                self.cluster.master, num_views, prefix, ddoc_name,
                self.default_view_name, query, expected_rows,
                bucket=bucket, wait_time=timeout)

    def create_file(self, chosen, buckets, serverMap):
        """
        Created files in data paths for checking if delta/full recovery occured
        """
        fileMap = {}
        for server in self.chosen:
            shell = RemoteMachineShellConnection(serverMap[server.ip])
            type = shell.extract_remote_info().distribution_type
            map = dict()
            for bucket in buckets:
                if type.lower() == 'windows':
                    self.data_path = r'c:/Program\ Files/Couchbase/Server/var/lib/couchbase/data'
                bucket_data_path = self.data_path + "/" + bucket.uuid + "/" + "check.txt"
                full_path = self.data_path + "/" + bucket.uuid + "/"
                map[bucket.name] = full_path
                shell.create_file(bucket_data_path, "check")
            fileMap[server.ip] = map
            shell.disconnect()
        return fileMap

    def verify_failover_type(self, chosen=None, graceful_count=0,
                             replica_count=0, unreachable=False):
        logic = True
        summary = ""
        nodes = self.cluster_util.get_nodes(self.cluster.master)
        node_count = len(nodes)
        change_graceful_count = graceful_count
        graceful_failover = True
        if unreachable:
            node_count -= 1
        else:
            change_graceful_count += 1
        if replica_count != 0:
            for node in nodes:
                if unreachable and node.ip == chosen.ip:
                    graceful_failover = node.gracefulFailoverPossible
                    if node.gracefulFailoverPossible:
                        logic = False
                        summary += "\n failover type for unreachable node {0} Expected :: Hard, Actual :: Graceful".format(node.ip)
                elif node.ip == chosen.ip:
                    graceful_failover = node.gracefulFailoverPossible
                    if replica_count > graceful_count and (node_count - 1) + graceful_count >= replica_count:
                        if not node.gracefulFailoverPossible:
                            logic = False
                            summary += "\n failover type for node {0} Expected :: Graceful, Actual :: Hard".format(node.ip)
                    else:
                        if node.gracefulFailoverPossible:
                            logic = False
                            summary += "\n failover type for  {0} Expected :: Hard, Actual :: Graceful".format(node.ip)
        else:
            for node in nodes:
                if node.ip == chosen.ip:
                    graceful_failover = node.gracefulFailoverPossible
                    if node.gracefulFailoverPossible:
                        logic = False
                        summary += "\n failover type for node {0} Expected :: Hard, Actual :: Graceful".format(node.ip)
        self.assertTrue(logic, summary)
        return change_graceful_count, graceful_failover

    def victim_node_operations(self, node=None):
        if self.stopGracefulFailover:
            self.log.info("Stopping Graceful Failover")
            stopped = self.cluster_util.stop_rebalance(
                self.cluster.master,
                wait_timeout=int(self.wait_timeout/3))
            self.assertTrue(stopped, msg="Failed to stop rebalance")
        if self.killNodes:
            self.log.info("Killing Memcached")
            kill_nodes = self.cluster_util.get_victim_nodes(
                self.cluster, self.servers, self.master, node,
                self.victim_type, self.victim_count)
            for kill_node in kill_nodes:
                self.cluster_util.kill_memcached(self.cluster, node=kill_node)
        if self.stopNodes:
            self.log.info("Stopping Node")
            stop_nodes = self.cluster_util.get_victim_nodes(
                self.cluster, self.servers, self.master, node,
                self.victim_type, self.victim_count)
            for stop_node in stop_nodes:
                self.cluster_util.stop_server(self.cluster, stop_node)
            self.sleep(10)
            for start_node in stop_nodes:
                self.cluster_util.start_server(self.cluster, start_node)
        if self.firewallOnNodes:
            self.log.info("Enabling Firewall for Node")
            stop_nodes = self.cluster_util.get_victim_nodes(
                self.cluster, self.servers, self.master, node,
                self.victim_type, self.victim_count)
            for stop_node in stop_nodes:
                self.cluster_util.start_firewall_on_node(self.cluster,
                                                         stop_node)
            self.sleep(30)
            self.log.info("Disable Firewall for Node")
            for start_node in stop_nodes:
                self.cluster_util.stop_firewall_on_node(self.cluster,
                                                        start_node)
        self.sleep(60)

    def get_server_map(self):
        """ Map of ips and server information """
        server_map = dict()
        for server in self.cluster.servers:
            server_map[server.ip] = server
        return server_map
