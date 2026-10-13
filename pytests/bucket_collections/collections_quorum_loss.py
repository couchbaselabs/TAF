import math

from BucketLib.BucketOperations_Rest import BucketHelper
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.server_groups.server_groups_api import ServerGroupsAPI
from collections_helper.collections_spec_constants import MetaCrudParams
from bucket_collections.collections_base import CollectionBase

from couchbase_utils.bucket_utils.bucket_ready_functions import BucketUtils
from sdk_exceptions import SDKException
from shell_util.remote_connection import RemoteMachineShellConnection


class CollectionsQuorumLoss(CollectionBase):
    def setUp(self):
        super(CollectionsQuorumLoss, self).setUp()
        self.failover_action = self.input.param("failover_action", None)
        # Nodes on which failure is induced but not yet removed
        self.nodes_with_failure = list()
        # Nodes hard reset by the test, which need no reset in tearDown
        self.reset_nodes = list()
        self.num_node_failures = self.input.param("num_node_failures", 3)
        self.failover_orchestrator = self.input.param("failover_orchestrator", False)
        self.nodes_in_cluster = self.cluster.servers[:self.nodes_init]
        self.create_zones = self.input.param("create_zones", False)
        self.skip_validations = self.input.param("skip_validations", True)
        self.data_path = self.cluster_util.fetch_data_path(self.cluster.master)

    def tearDown(self):
        # Recover every node this test broke, including the ones which are
        # not in self.server_to_fail when the test fails midway.
        # Otherwise the node stays down and fails the next tests' setUp
        if self.failover_action and self.nodes_with_failure:
            self.custom_remove_failure(nodes=list(self.nodes_with_failure))
        self.reset_orphaned_nodes()
        super(CollectionsQuorumLoss, self).tearDown()

    def wait_for_rebalance_to_complete(self, task):
        self.task.jython_task_manager.get_task_result(task)
        if not task.result:
            self.task.jython_task_manager.abort_all_tasks()
        self.assertTrue(task.result, "Rebalance Failed")

    @staticmethod
    def get_common_spec():
        spec = {
            # Scope/Collection ops params
            MetaCrudParams.COLLECTIONS_TO_FLUSH: 0,
            MetaCrudParams.COLLECTIONS_TO_DROP: 10,

            MetaCrudParams.SCOPES_TO_DROP: 0,
            MetaCrudParams.SCOPES_TO_ADD_PER_BUCKET: 0,
            MetaCrudParams.COLLECTIONS_TO_ADD_FOR_NEW_SCOPES: 0,

            MetaCrudParams.COLLECTIONS_TO_ADD_PER_BUCKET: 0,

            # Only dropped scope/collection will be created.
            # While scope recreated all prev collection will also be created
            # In both the collection creation case, previous maxTTL value of
            # individual collection is considered
            MetaCrudParams.SCOPES_TO_RECREATE: 0,
            MetaCrudParams.COLLECTIONS_TO_RECREATE: 10,

            # Applies only for the above listed scope/collection operations
            MetaCrudParams.BUCKET_CONSIDERED_FOR_OPS: "all",
            MetaCrudParams.SCOPES_CONSIDERED_FOR_OPS: "all",
            MetaCrudParams.COLLECTIONS_CONSIDERED_FOR_OPS: "all",

            # Doc loading params
            "doc_crud": {

                MetaCrudParams.DocCrud.NUM_ITEMS_FOR_NEW_COLLECTIONS: 50,

                MetaCrudParams.DocCrud.COMMON_DOC_KEY: "test_collections",
                MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION: 10,
                MetaCrudParams.DocCrud.READ_PERCENTAGE_PER_COLLECTION: 0,
                MetaCrudParams.DocCrud.UPDATE_PERCENTAGE_PER_COLLECTION: 5,
                MetaCrudParams.DocCrud.REPLACE_PERCENTAGE_PER_COLLECTION: 0,
                MetaCrudParams.DocCrud.DELETE_PERCENTAGE_PER_COLLECTION: 5,
            },
        }
        return spec

    def set_retry_exceptions(self, doc_loading_spec):
        retry_exceptions = SDKException.AmbiguousTimeoutException \
            + SDKException.TimeoutException \
            + SDKException.RequestCanceledException \
            + SDKException.ServerOutOfMemoryException
        if self.durability_level:
            retry_exceptions += SDKException.DurabilityAmbiguousException
            retry_exceptions += SDKException.DurabilityImpossibleException
        doc_loading_spec[MetaCrudParams.RETRY_EXCEPTIONS] = retry_exceptions
        # Unsafe failover causes permanent data loss; deleting a doc that no
        # longer exists is the expected outcome, not a failure.
        doc_loading_spec[MetaCrudParams.IGNORE_EXCEPTIONS] = \
            SDKException.DocumentNotFoundException

    def wait_for_async_data_load_to_complete(self, task):
        self.task.jython_task_manager.get_task_result(task)
        self.bucket_util.validate_doc_loading_results(self.cluster, task)
        if task.result is False:
            self.fail("Doc_loading failed")

    def data_validation_collection(self):
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets,
                                                     timeout=1200)
        self.bucket_util.validate_docs_per_collections_all_buckets(
            self.cluster)

    def data_load(self, async_load=True):
        cont_doc_load = CollectionBase.start_history_retention_data_load(
            self, async_load=async_load)
        doc_loading_spec = self.get_common_spec()
        self.set_retry_exceptions(doc_loading_spec)
        if cont_doc_load is not None:
            doc_loading_spec['skip_dict'] = \
                CollectionBase.add_dedupe_load_to_skip_dict(cont_doc_load)
        tasks = self.bucket_util.run_scenario_from_spec(self.task,
                                                        self.cluster,
                                                        self.cluster.buckets,
                                                        doc_loading_spec,
                                                        mutation_num=0,
                                                        batch_size=self.batch_size,
                                                        process_concurrency=self.process_concurrency,
                                                        async_load=async_load)
        return [tasks, cont_doc_load]

    def servers_to_fail(self):
        """
        Select the nodes to be failed in the tests, and
        update the master, rest object accordingly
        :return: nodes to fail
        """
        # cluster.master is the orchestrator, which need not be the first
        # node. From 7.6, ns_server prefers the node with lighter services
        # (eg: index node over kv node with services_init=kv-index)
        orchestrator = self.cluster.master
        other_nodes = [node for node in self.nodes_in_cluster
                       if node.ip != orchestrator.ip]
        if self.failover_orchestrator:
            servers_to_fail = [orchestrator] \
                + other_nodes[:self.num_node_failures - 1]
            self.cluster.master = self.master = self.orchestrator = \
                other_nodes[self.num_node_failures - 1]
            self.log.info("changing master to {0}".format(self.cluster.master))
            # Swap orchestrator and last node in the list of current_servers.
            # Because orchestrator is going to get failed - to avoid rest
            # connection to it in rebalance/failover task
            orchestrator_index = [node.ip for node in self.nodes_in_cluster] \
                .index(orchestrator.ip)
            self.nodes_in_cluster[orchestrator_index], self.nodes_in_cluster[-1] = \
                self.nodes_in_cluster[-1], self.nodes_in_cluster[orchestrator_index]
            self.log.info("also modifying self.nodes.in.cluster to {0} ".format(self.nodes_in_cluster))
        else:
            servers_to_fail = self.nodes_in_cluster[1:self.num_node_failures + 1]
            failed_ips = [node.ip for node in servers_to_fail]
            if orchestrator.ip in failed_ips:
                # Orchestrator is going down, so use a surviving node for
                # the failover / rebalance REST calls
                self.cluster.master = self.master = self.orchestrator = \
                    [node for node in self.nodes_in_cluster
                     if node.ip not in failed_ips][0]
                self.log.info("Orchestrator {0} is in the nodes to fail, "
                              "changing master to {1}"
                              .format(orchestrator.ip, self.cluster.master))
        return servers_to_fail

    def custom_induce_failure(self, nodes=None):
        """
        Induce failure on nodes
        """
        if nodes is None:
            nodes = self.server_to_fail
        for node in nodes:
            if node not in self.nodes_with_failure:
                self.nodes_with_failure.append(node)
            if self.failover_action == "stop_server":
                self.cluster_util.stop_server(self.cluster, node)
            elif self.failover_action == "firewall":
                self.cluster_util.start_firewall_on_node(self.cluster, node)
            elif self.failover_action == "stop_memcached":
                self.cluster_util.stop_memcached_on_node(self.cluster, node)
            elif self.failover_action == "kill_erlang":
                remote = RemoteMachineShellConnection(node)
                remote.info = remote.extract_remote_info()
                remote.kill_erlang()
                remote.disconnect()
                # couchbase-server.service restarts on failure, so systemd
                # brings the node back within seconds of the SIGKILL.
                # Stop it so that the node stays down and quorum is lost
                self.cluster_util.stop_server(self.cluster, node)

    def custom_remove_failure(self, nodes=None):
        """
        Remove failure
        """
        if nodes is None:
            nodes = self.server_to_fail
        for node in nodes:
            if self.failover_action == "stop_server":
                self.cluster_util.start_server(self.cluster, node)
            elif self.failover_action == "firewall":
                self.cluster_util.stop_firewall_on_node(self.cluster, node)
            elif self.failover_action == "stop_memcached":
                self.cluster_util.start_memcached_on_node(self.cluster, node)
            elif self.failover_action == "kill_erlang":
                self.cluster_util.stop_server(self.cluster, node)
                self.cluster_util.start_server(self.cluster, node)
            if node in self.nodes_with_failure:
                self.nodes_with_failure.remove(node)
        self.sleep(10, "Wait after removing failure")

    def shuffle_nodes_between_two_zones(self):
        """
        Creates 'Group 2' zone and shuffles nodes between
        Group 1 and Group 2 in an alternate manner ie;
        1st node in Group 1, 2nd node in Group 2, 3rd node in Group 1 and so on
        and finally rebalances the resulting cluster
        :return: nodes of 2nd zone
        """
        serverinfo = self.cluster.master
        server_groups = ServerGroupsAPI(serverinfo)
        zones = ["Group 1", "Group 2"]
        server_groups.create_server_group("Group 2")
        nodes_in_zone = {"Group 1": [serverinfo.ip], "Group 2": []}
        second_zone_servers = list()  # Keep track of second zone's nodes
        # Divide the nodes between zones.
        for i in range(1, len(self.nodes_in_cluster)):
            server_group = i % 2
            nodes_in_zone[zones[server_group]].append(self.nodes_in_cluster[i].ip)
            if zones[server_group] == "Group 2":
                second_zone_servers.append(self.nodes_in_cluster[i])
        # Shuffle the nodes
        existing_nodes_in_zone = self.cluster_util.get_nodes_in_zone(serverinfo, zones[1])
        node_in_zone = list(set(nodes_in_zone[zones[1]]) -
                            set([node for node in existing_nodes_in_zone]))
        moved_nodes = []
        all_nodes = self.cluster_util.get_nodes(serverinfo)
        for otp_node in all_nodes:
            if otp_node.ip in node_in_zone:
                moved_nodes.append(otp_node)
        self.cluster_util.shuffle_nodes_in_zones(serverinfo, moved_nodes, zones[0], zones[1])
        self.task.rebalance(self.cluster, [], [],
                            retry_get_process_num=self.retry_get_process_num)
        return second_zone_servers

    def reset_node_with_retry(self, node, max_retries=12):
        """
        Hard reset the node. A node restarted after quorum loss failover
        still believes it is part of the old cluster, and the reset request
        fails until its ns_server is up. Retry instead of ignoring it,
        else the add back fails with 'Node is already part of cluster'
        :return: True if the reset succeeded
        """
        for _ in range(max_retries):
            try:
                status, content = ClusterRestAPI(node).reset_node()
                if status:
                    self.reset_nodes.append(node)
                    return True
                self.log.warning("Reset of node {0} failed: {1}"
                                 .format(node.ip, content))
            except Exception as e:
                self.log.warning("Unable to reset node {0}: {1}"
                                 .format(node.ip, e))
            self.sleep(10, "Retry reset of node {0}".format(node.ip))
        return False

    def reset_orphaned_nodes(self):
        """
        Reset the quorum failed over nodes which are no longer part of
        the cluster but still hold the old cluster config, so that they
        do not break the next test's setUp
        """
        try:
            cluster_ips = [node.ip for node in self.cluster_util.get_nodes(
                self.cluster.master, inactive_added=True,
                inactive_failed=True)]
        except Exception as e:
            self.log.warning("Unable to fetch cluster nodes: {0}".format(e))
            return
        for node in getattr(self, "server_to_fail", list()):
            if node.ip not in cluster_ips and node not in self.reset_nodes:
                self.log.info("Resetting orphaned node {0}".format(node.ip))
                if not self.reset_node_with_retry(node):
                    self.log.error("Unable to reset node {0}".format(node.ip))

    def wipe_config_on_removed_nodes(self, removed_nodes=None):
        """
        Reset the nodes
        """
        if removed_nodes is None:
            removed_nodes = self.server_to_fail
        for node in removed_nodes:
            if not self.reset_node_with_retry(node):
                self.fail("Unable to reset node {0}".format(node.ip))
        self.sleep(5, "Wait for nodes to respond")
        for node in removed_nodes:
            if not self.cluster_util.is_ns_server_running(node):
                self.log.error("ns_server {0} is not running.".format(node.ip))

    def populate_uids(self, base_name="pre_qf"):
        """
        Creates a scope, collection in each bucket and
        returns a dict like:
        {bucket_name:{"uid":uid, "cid":cid, "sid":sid}, ..}
        """
        uids = dict()
        for bucket in self.cluster.buckets:
            scope_name = "custom_scope-" + base_name
            collection_name = "custom_collection" + base_name
            BucketUtils.create_scope(self.cluster.master, bucket,
                                     {"name": scope_name})
            BucketUtils.create_collection(self.cluster.master,
                                          bucket,
                                          scope_name,
                                          {"name": collection_name})
            uids[bucket.name] = dict()
            uids[bucket.name]["sid"] = BucketHelper(self.cluster.master). \
                get_scope_id(bucket.name, scope_name)
            uids[bucket.name]["cid"] = BucketHelper(self.cluster.master). \
                get_collection_id(bucket.name, scope_name, collection_name)
            uids[bucket.name]["uid"] = BucketHelper(self.cluster.master). \
                get_bucket_manifest_uid(bucket.name)
        return uids

    def validate_uids(self, pre_qf_ids, post_qf_ids):
        """
        Validates if manifest, scope, coll uids are bumped by a known epoch
        after QF. The epoch is a fixed constant in ns_server:
        - Pre-8.5.0: 4096 (?EPOCH_PRE_TOTORO = 16#1000)
        - 8.5.0+: 65536 (?EPOCH = 16#10000)
        """
        self.log.info("Validating UIDs after QF")
        valid_epochs = (4096, 65536)
        uid_keys = ["uid", "sid", "cid"]
        for bucket in self.cluster.buckets:
            for uid_key in uid_keys:
                int_uid_diff = int(post_qf_ids[bucket.name][uid_key], 16) - \
                               int(pre_qf_ids[bucket.name][uid_key], 16)
                if uid_key == "uid":
                    num_ops = 2  # scope + collection creation
                else:
                    num_ops = 1  # scope or collection creation
                base_epoch = int_uid_diff - num_ops
                if base_epoch not in valid_epochs:
                    self.fail("For bucket: {0}, uid_key: {1}, "
                              "unexpected epoch: {2} (diff: {3}). "
                              "Expected one of {4}".
                              format(bucket.name, uid_key, base_epoch,
                                     int_uid_diff, valid_epochs))

    def test_quorum_loss_failover(self):
        """
        With constant parallel data load(on docs and collections) do:
        0. Pick majority nodes for failover
        1. Induce failure on step0 nodes and fail over them at once
            OR
            manually failover without inducing failure
        2. Rebalance the cluster
        3. Remove failures if you had added them
        4. Wipe config dir of nodes that were failed over and removed out
        5. Rebalance-in the nodes that were failed over and removed out,
          with parallel data load
        """
        if self.create_zones:
            self.server_to_fail = self.shuffle_nodes_between_two_zones()
        else:
            self.server_to_fail = self.servers_to_fail()

        pre_qf_ids = self.populate_uids(base_name="pre_qf")
        if self.failover_action:
            self.log.info("Inducing failure {0} on nodes: {1}".
                          format(self.failover_action, self.server_to_fail))
            self.custom_induce_failure()
            self.sleep(20, "Wait before failing over")

        self.log.info("Failing over nodes explicitly {0}".format(self.server_to_fail))
        result = self.task.failover(self.cluster, failover_nodes=self.server_to_fail,
                                    graceful=False, wait_for_pending=120,
                                    allow_unsafe=True,
                                    all_at_once=True)
        self.assertTrue(result, "Failover Failed")
        post_qf_ids = self.populate_uids(base_name="post_qf")
        self.validate_uids(pre_qf_ids, post_qf_ids)

        tasks, cont_load_task = self.data_load(async_load=True)
        self.log.info("Rebalancing the cluster")
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, [], [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=1,
                        rebalance_sleep_time=120)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.wait_for_async_data_load_to_complete(tasks)
        CollectionBase.wait_for_cont_doc_load_to_complete(self, cont_load_task)
        if not self.skip_validations:
            self.data_validation_collection()
        if self.failover_action:
            self.custom_remove_failure()

        self.wipe_config_on_removed_nodes()
        tasks, cont_load_task = self.data_load(async_load=True)
        self.log.info("Adding back nodes which were failed and removed".
                      format(self.server_to_fail))
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, self.server_to_fail, [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=2,
                        rebalance_sleep_time=120,
                        add_nodes=self.server_to_fail)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.wait_for_async_data_load_to_complete(tasks)
        CollectionBase.wait_for_cont_doc_load_to_complete(self, cont_load_task)
        if not self.skip_validations:
            self.data_validation_collection()

    def test_quorum_loss_failover_with_already_failed_over_node(self):
        """
        With constant parallel data load(on docs and collections) do:
        0. Induce failure on one of the nodes and Hard safe failover that node
          but don't rebalance it out yet
        1. Pick majority nodes for failover
        2. Induce failure on step1 nodes
        3. Failover nodes from step 0 and step 1
        4. Rebalance the cluster with data load
        5. Wipe config dir of nodes that were failed over and removed out
        6. Rebalance-in the nodes that were failed over and removed out,
           with parallel data load
        See MB-45110 for more details
        """

        # Hard regular failover the last node with any failure
        failed_over_node = self.nodes_in_cluster[-1]
        self.log.info("Inducing failure {0} on nodes: {1}".
                      format(self.failover_action, failed_over_node))
        self.custom_induce_failure(nodes=[failed_over_node])
        self.sleep(10, "Wait before failing over")
        result = self.task.failover(self.cluster, failover_nodes=[failed_over_node],
                                    graceful=False, wait_for_pending=120)
        self.assertTrue(result, "Failover Failed")

        self.server_to_fail = self.servers_to_fail()

        pre_qf_ids = self.populate_uids(base_name="pre_qf")
        if self.failover_action:
            self.log.info("Inducing failure {0} on nodes: {1}".
                          format(self.failover_action, self.server_to_fail))
            self.custom_induce_failure()
            self.sleep(20, "Wait before failing over")

        self.server_to_fail.append(failed_over_node)
        self.log.info("Failing over nodes explicitly {0}".format(self.server_to_fail))
        result = self.task.failover(self.cluster, failover_nodes=self.server_to_fail,
                                    graceful=False, wait_for_pending=120,
                                    allow_unsafe=True,
                                    all_at_once=True)
        self.assertTrue(result, "Failover Failed")
        post_qf_ids = self.populate_uids(base_name="post_qf")
        self.validate_uids(pre_qf_ids, post_qf_ids)

        tasks, cont_load_task = self.data_load(async_load=True)
        self.log.info("Rebalancing the cluster")
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, [], [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=1,
                        rebalance_sleep_time=120)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.wait_for_async_data_load_to_complete(tasks)
        CollectionBase.wait_for_cont_doc_load_to_complete(self, cont_load_task)
        if not self.skip_validations:
            self.data_validation_collection()
        if self.failover_action:
            self.custom_remove_failure()

        self.wipe_config_on_removed_nodes()
        tasks, cont_load_task = self.data_load(async_load=True)
        self.log.info("Adding back nodes which were failed and rebalanced out".
                      format(self.server_to_fail))
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, self.server_to_fail, [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=2,
                        rebalance_sleep_time=120,
                        add_nodes=self.server_to_fail)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.wait_for_async_data_load_to_complete(tasks)
        CollectionBase.wait_for_cont_doc_load_to_complete(self, cont_load_task)
        if not self.skip_validations:
            self.data_validation_collection()

    def test_quorum_loss_failover_more_than_failed_nodes(self):
        """
        With constant parallel data load(on docs and collections) do:
        0. Pick majority nodes for failover
        1. Induce failure on step0 nodes
        2. Failover failed nodes + a healthy node (more nodes than failed nodes)
        2. Rebalance the cluster with data load
        4. Wipe config dir of nodes that were failed over and removed out
        5. Rebalance-in the nodes that were failed over and removed out,
           with parallel data load
        """
        if self.create_zones:
            self.server_to_fail = self.shuffle_nodes_between_two_zones()
        else:
            self.server_to_fail = self.servers_to_fail()

        pre_qf_ids = self.populate_uids(base_name="pre_qf")
        if self.failover_action:
            self.log.info("Inducing failure {0} on nodes: {1}".
                          format(self.failover_action, self.server_to_fail))
            self.custom_induce_failure()
            self.sleep(20, "Wait before failing over")

        failover_nodes = [node for node in self.server_to_fail]
        failover_nodes.append(self.nodes_in_cluster[-1])  # healthy node
        result = self.task.failover(self.cluster, failover_nodes=failover_nodes,
                                    graceful=False, wait_for_pending=120,
                                    allow_unsafe=True,
                                    all_at_once=True)
        self.assertTrue(result, "Failover Failed")
        post_qf_ids = self.populate_uids(base_name="post_qf")
        self.validate_uids(pre_qf_ids, post_qf_ids)

        tasks, cont_load_task = self.data_load(async_load=True)
        self.log.info("Rebalancing the cluster")
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, [], [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=1,
                        rebalance_sleep_time=120)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.wait_for_async_data_load_to_complete(tasks)
        CollectionBase.wait_for_cont_doc_load_to_complete(self, cont_load_task)
        if not self.skip_validations:
            self.data_validation_collection()
        if self.failover_action:
            self.custom_remove_failure()

        self.wipe_config_on_removed_nodes(failover_nodes)
        tasks, cont_load_task = self.data_load(async_load=True)
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, self.server_to_fail, [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=2,
                        rebalance_sleep_time=120,
                        add_nodes=self.server_to_fail)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.wait_for_async_data_load_to_complete(tasks)
        CollectionBase.wait_for_cont_doc_load_to_complete(
            self, cont_load_task)
        if not self.skip_validations:
            self.data_validation_collection()

    def test_multiple_quorum_failovers(self):
        """
        With constant parallel data load(on docs and collections) do:
        0. Pick majority nodes for failover
        1. Induce failure on step0 nodes
        2. Failover failed nodes
        3. Rebalance the cluster with data load
        4. Repeat the above steps on the remaining nodes of the cluster ie;
            qf on the remaining nodes
        5. Wipe config dir of nodes that were failed over and removed out
        6. Rebalance-in the nodes that were failed over and removed out,
           with parallel data load
        """
        self.server_to_fail = list()
        self.num_node_failures = int(math.ceil(len(self.nodes_in_cluster) / 2.0))
        for i in range(2):  # two quorum failovers
            this_step_failed_nodes = self.servers_to_fail()
            pre_qf_ids = self.populate_uids(base_name="pre_qf-" + str(i))
            self.log.info("Inducing failure {0} on nodes: {1}".
                          format(self.failover_action, this_step_failed_nodes))
            self.custom_induce_failure(this_step_failed_nodes)
            self.sleep(20, "Wait before failing over")

            self.log.info("Failing over nodes explicitly {0}".format(this_step_failed_nodes))
            result = self.task.failover(self.cluster, failover_nodes=this_step_failed_nodes,
                                        graceful=False, wait_for_pending=120,
                                        allow_unsafe=True,
                                        all_at_once=True)
            self.assertTrue(result, "Failover Failed")
            post_qf_ids = self.populate_uids(base_name="post_qf-" + str(i))
            self.validate_uids(pre_qf_ids, post_qf_ids)

            tasks, cont_load_task = self.data_load(async_load=True)
            self.log.info("Rebalancing the cluster")
            if not self.fusion_test:
                rebalance_task = self.task.async_rebalance(self.cluster, [], [],
                                                        retry_get_process_num=self.retry_get_process_num)
                self.wait_for_rebalance_to_complete(rebalance_task)
            else:
                nodes_to_monitor = self.run_rebalance(
                            output_dir=self.fusion_output_dir,
                            rebalance_count=1,
                            rebalance_sleep_time=120)
                self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
                self.monitor_active_guest_volumes()
            self.wait_for_async_data_load_to_complete(tasks)
            CollectionBase.wait_for_cont_doc_load_to_complete(
                self, cont_load_task)
            if not self.skip_validations:
                self.data_validation_collection()

            # update the nodes in cluster
            self.nodes_in_cluster = \
                [node for node in self.nodes_in_cluster if node not in this_step_failed_nodes]
            for node in this_step_failed_nodes:
                self.server_to_fail.append(node)
            self.num_node_failures = int(math.ceil(len(self.nodes_in_cluster) / 2.0))

        self.custom_remove_failure()
        self.wipe_config_on_removed_nodes()

        tasks, cont_load_task = self.data_load(async_load=True)
        self.log.info("Adding back nodes which were failed and removed".
                      format(self.server_to_fail))
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, self.server_to_fail, [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=2,
                        rebalance_sleep_time=120,
                        add_nodes=self.server_to_fail)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.wait_for_async_data_load_to_complete(tasks)
        CollectionBase.wait_for_cont_doc_load_to_complete(self, cont_load_task)
        if not self.skip_validations:
            self.data_validation_collection()

    def test_negative_unsafe_failover_orchestrator(self):
        """
        Negative case: unsafe hard failover of healthy orchestrator node
        """
        self.failover_orchestrator = True
        self.server_to_fail = self.servers_to_fail()
        cluster_rest = ClusterRestAPI(self.cluster.master)
        self.log.info("Failing over nodes {0}".format(self.server_to_fail))
        otp_nodes = list()
        for node in self.server_to_fail:
            ip = "ns_1@" + node.ip
            otp_nodes.append(ip)
        # perform_hard_failover returns the status, it does not raise
        status, content = cluster_rest.perform_hard_failover(
            otp_nodes, allow_unsafe="true")
        if status:
            self.wipe_config_on_removed_nodes()
            self.fail("Unsafe failover of healthy orchestrator node did not "
                      "fail: {0}".format(content))
        self.log.info("Failed as expected: {0}".format(content))

    def test_negative_add_back_node_without_wiping(self):
        """
        0. Pick majority nodes for failover
        1. Induce failure on step0 nodes
        2. Failover failed nodes
        3. Rebalance the cluster
        4. Verify add back of failed-over nodes fails
        5. Wipe off nodes
        """
        self.server_to_fail = self.servers_to_fail()
        self.custom_induce_failure()
        self.sleep(20, "Wait before failing over")

        self.log.info("Failing over nodes explicitly {0}".format(self.server_to_fail))
        result = self.task.failover(self.cluster, failover_nodes=self.server_to_fail,
                                    graceful=False, wait_for_pending=120,
                                    allow_unsafe=True,
                                    all_at_once=True)
        self.assertTrue(result, "Failover Failed")

        self.log.info("Rebalancing the cluster")
        if not self.fusion_test:
            rebalance_task = self.task.async_rebalance(self.cluster, [], [],
                                                    retry_get_process_num=self.retry_get_process_num)
            self.wait_for_rebalance_to_complete(rebalance_task)
        else:
            nodes_to_monitor = self.run_rebalance(
                        output_dir=self.fusion_output_dir,
                        rebalance_count=1,
                        rebalance_sleep_time=120)
            self.log.info(f"Monitoring extent migration on nodes: {nodes_to_monitor}")
            self.monitor_active_guest_volumes()
        self.custom_remove_failure()

        self.log.info("Adding back nodes which were failed and removed".
                      format(self.server_to_fail))
        cluster_rest = ClusterRestAPI(self.cluster.master)
        for node in self.server_to_fail:
            # add_node returns the status, it does not raise
            status, content = cluster_rest.add_node(
                host_name=node.ip,
                username=self.cluster.master.rest_username,
                password=self.cluster.master.rest_password)
            if status:
                self.fail("Adding back node {0} without wiping did not fail"
                          .format(node.ip))
            self.log.info("Failed as expected: {0}".format(content))
        self.wipe_config_on_removed_nodes()
