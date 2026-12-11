"""
Created on Sep 26, 2017

@author: riteshagarwal
"""

import copy
import json
import re
import time
import os
from copy import deepcopy
from datetime import datetime,timedelta
from threading import Lock

from cb_server_rest_util.index.index_api import IndexRestAPI
from py_constants import CbServer, constants, ClusterRun
from Jython_tasks.task import MonitorActiveTask, FunctionCallTask
from TestInput import TestInputSingleton, TestInputServer
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.server_groups.server_groups_api import ServerGroupsAPI
from cb_tools.cb_collectinfo import CbCollectInfo
from common_lib import sleep, humanbytes
from couchbase_cli import CouchbaseCLI
from couchbase_helper.class_definitions import CouchbaseCluster, OtpNode, Node, \
    NodeDiskStorage, NodeDataStorage
from couchbase_utils.cb_tools.cb_cli import CbCli
from custom_exceptions.exception import ServerUnavailableException, \
    RebalanceFailedException
from global_vars import logger
import global_vars
from membase.api.rest_client import RestConnection
from platform_constants.os_constants import Linux, Mac, Windows
from rebalance_utils.rebalance_util import RebalanceUtil
from remote.remote_util import RemoteUtilHelper
from shell_util.remote_connection import RemoteMachineShellConnection
from table_view import TableView
from testconstants import IS_CONTAINER
from xdcr_utils.xdcr_util import XDCRUtils


class Nebula:
    def __init__(self, srv, server):
        self.servers = dict()
        self.endpoint = server
        self.endpoint.type = "nebula"
        self.endpoint.srv = srv
        self.update_server_list()

    def assertTrue(self, expr, msg=None):
        if msg:
            msg = "{0} is not true : {1}".format(expr, msg)
        else:
            msg = "{0} is not true".format(expr)
        if not expr:
            raise (Exception(msg))

    def assertFalse(self, expr, msg=None):
        if msg:
            msg = "{0} is not false: {1}".format(expr, msg)
        else:
            msg = "{0} is false".format(expr)
        if expr:
            raise (Exception(msg))

    def update_server_list(self):
        self.servers = dict()
        self.rest = RestConnection(self.endpoint)
        _, content, _ = self.rest._http_request(self.rest.baseUrl + "pools/default/nodeServices")
        content = json.loads(content)
        for server in content["nodesExt"]:
            temp = deepcopy(self.endpoint)
            temp.ip = server["hostname"]
            portdata = server["services"]
            temp.port = portdata.get("mgmt") or portdata.get("mgmtSSL")
            temp.memcached_port = portdata.get("kvSSL") or portdata.get("kv")
            temp.memcached = temp.memcached_port
            self.servers[str(temp.ip) + ":" + str(temp.port)] = temp


class CBCluster(CouchbaseCluster):
    def __init__(self, name="default", username="Administrator",
                 password="password", paths=None, servers=None, vbuckets=1024):
        super(CBCluster, self).__init__(
            name=name, username=username, password=password, paths=paths,
            servers=servers, vbuckets=vbuckets)

    def __str__(self):
        return "Couchbase Cluster: %s, Nodes: %s" % (
            self.name, ', '.join([s.ip for s in self.servers]))

    def append_bucket(self, bucket_obj):
        """
        :param bucket_obj: Bucket object to append to CBCluster.buckets list
        :return: None

        Thread safe method to add bucket_obj to the cluster's list
        """
        with Lock():
            self.buckets.append(bucket_obj)

    def refresh_object(self, servers):
        # Capella dedicated nodes carry a CapellaContext (server.capella)
        # that CapellaClusterRestAPI / CapellaBucketHelper need. The servers
        # passed in here are freshly built (eg: from get_nodes()), so carry
        # the context over from the old node objects; otherwise every
        # ClusterRestAPI(cluster.master) after a refresh raises
        # CapellaContextMissing
        capella_context = None
        for node in [getattr(self, "master", None)] \
                + list(getattr(self, "nodes_in_cluster", None) or []):
            capella_context = getattr(node, "capella", None)
            if capella_context is not None:
                break

        self.kv_nodes = list()
        self.fts_nodes = list()
        self.cbas_nodes = list()
        self.index_nodes = list()
        self.query_nodes = list()
        self.eventing_nodes = list()
        self.backup_nodes = list()
        self.nodes_in_cluster = list()

        for server in servers:
            server.type = self.type
            if self.type != "default":
                server.memcached_port = "11207"
            if capella_context is not None \
                    and getattr(server, "capella", None) is None:
                server.capella = capella_context
            if "Data" in server.services or "kv" in server.services:
                self.kv_nodes.append(server)
            if "Query" in server.services or "n1ql" in server.services:
                self.query_nodes.append(server)
            if "Index" in server.services or "index" in server.services:
                self.index_nodes.append(server)
            if "Eventing" in server.services or "eventing" in server.services:
                self.eventing_nodes.append(server)
            if "Analytics" in server.services or "cbas" in server.services:
                self.cbas_nodes.append(server)
            if "Search" in server.services or "fts" in server.services:
                self.fts_nodes.append(server)
            self.nodes_in_cluster.append(server)
        self.master = self.kv_nodes[0]

    def update_master_using_diag_eval(self, node_in_cluster=None):
        if node_in_cluster is None:
            node_in_cluster = self.master

        shell = RemoteMachineShellConnection(node_in_cluster)
        shell.enable_diag_eval_on_non_local_hosts()
        shell.disconnect()

        rest = RestConnection(node_in_cluster)
        status, content = rest.diag_eval("mb_master:master_node().")

        master_ip = content.split("@")[1].replace("\\", '').replace("'", "")
        self.master = [server for server in self.servers
                       if server.ip == master_ip][0]
        return status, content


class Dataplane(CBCluster):
    def __init__(self, id, srv, user, pwd):
        self.id = id
        self.srv = srv
        self.user = user
        self.pwd = pwd


class ClusterUtils:
    def __init__(self, task_manager):
        self.input = TestInputSingleton.input
        self.task_manager = task_manager
        self.log = logger.get("test")

    @staticmethod
    def _parse_cluster_node_counts(input_obj):
        """
        Determine the number of clusters and node count per cluster
        from the pipe-separated nodes_init parameter.

        :param input_obj: TestInput object
        :returns: list[int] — node counts per cluster
                  e.g. [2, 3] for nodes_init=2|3
        """
        raw_nodes_init = input_obj.param("nodes_init", 1)
        if isinstance(raw_nodes_init, str) and "|" in raw_nodes_init:
            return [int(x) for x in raw_nodes_init.split("|")]
        return [int(raw_nodes_init)]

    @staticmethod
    def _parse_cluster_nodes(input_obj):
        """
        Slice input_obj.servers into per-cluster server object lists
        based on pipe-separated nodes_init.

        :param input_obj: TestInput object
        :returns: list[list[TestInputServer]] — servers grouped by cluster
                  e.g. [[server1, server2], [server3, server4]]
        """
        node_counts = ClusterUtils._parse_cluster_node_counts(input_obj)
        all_servers = input_obj.servers
        clusters_nodes = []
        offset = 0
        for count in node_counts:
            clusters_nodes.append(all_servers[offset:offset + count])
            offset += count
        return clusters_nodes

    @staticmethod
    def _parse_cluster_services(input_obj):
        """
        Parse the pipe-separated services_init into per-cluster,
        per-node service lists.

        Format: "kv:n1ql-cbas|kv:index-kv:fts"
          - '|' separates clusters
          - '-' separates nodes within a cluster
          - ':' separates services on a single node

        :param input_obj: TestInput object
        :returns: list[list[str]] — services per node, grouped by cluster
                  e.g. [["kv,n1ql", "cbas"], ["kv,index", "kv,fts"]]
        """
        raw_services_init = input_obj.param("services_init", None)
        if not raw_services_init:
            return []

        clusters_services = []
        for cluster_svc in str(raw_services_init).split("|"):
            clusters_services.append(
                [s.replace(":", ",") for s in cluster_svc.split("-")])
        return clusters_services

    @staticmethod
    def get_cluster_topology(input_obj):
        """
        Build a consolidated cluster topology from the test input.

        Combines node segregation and service segregation into a single
        reference object with per-cluster detail.

        :param input_obj: TestInput object (TestInputSingleton.input)
        :returns: dict with:
            - num_clusters (int): total number of clusters
            - clusters (list[dict]): per-cluster info, each containing:
                - nodes (list[TestInputServer]): server objects
                  for this cluster (same type as nodes_in_cluster)
                - services (list[str]): per-node services
                  e.g. ["kv,n1ql", "cbas"]
        """
        clusters_nodes = ClusterUtils._parse_cluster_nodes(input_obj)
        clusters_services = ClusterUtils._parse_cluster_services(input_obj)

        num_clusters = max(
            len(clusters_nodes),
            input_obj.param("num_of_clusters", 1),
            len(input_obj.clusters) if input_obj.clusters else 1)

        # Build per-cluster topology entries
        clusters = []
        for i in range(num_clusters):
            nodes = clusters_nodes[i] if i < len(clusters_nodes) else []
            services = clusters_services[i] \
                if i < len(clusters_services) else []
            clusters.append({"nodes": nodes, "services": services})

        return {
            "num_clusters": num_clusters,
            "clusters": clusters,
        }

    @staticmethod
    def rebalance_in_nodes(task, cluster, services=None):
        """
        Rebalance non-master nodes into an already-initialized cluster.

        :param task: Task object (self.task from test class)
        :param cluster: CBCluster object with servers and master set
        :param services: list[str] services for each non-master node
                         e.g. ["kv,n1ql", "cbas"]
                         Pass None to use default (kv)
        :returns: True if rebalance succeeded or no nodes to add,
                  False if rebalance failed
        """
        if len(cluster.servers) <= 1:
            return True

        master_ip = cluster.master.ip
        nodes_to_add = [n for n in cluster.servers
                        if n.ip != master_ip]
        result = task.rebalance(cluster, nodes_to_add, [],
                                services=services)
        return result

    @staticmethod
    def flush_network_rules(shell_conn, default_interface_name):
        for command in ["iptables -F",
                        "nft flush ruleset",
                        "nft add table ip filter",
                        "nft add chain ip filter INPUT '{ type filter hook "
                        "input priority 0; }'",
                        "tc qdisc del dev %s root" % default_interface_name]:
            shell_conn.execute_command(command)
        shell_conn.disconnect()

    @staticmethod
    def get_orchestrator_node(node):
        orchestrator_node = None
        status = None
        retry_index = 0
        max_retry = 10
        rest = ClusterRestAPI(node)
        while retry_index < max_retry:
            status, json_content = rest.get_terse_cluster_info()
            # MB-60705 - On adding the node, pools/default is returning unknown for a while
            # TODO - Remove the retry mechanism once MB-60705 gets resolved
            if json_content == "unknown pool" or status == 404:
                sleep(5, message="pools/default/terseClusterInfo returned \
                      status {} content {}".format(status, json_content))
                retry_index += 1
                continue
            orchestrator_node = json_content["orchestrator"]
            if orchestrator_node == "undefined":
                sleep(2, message="orchestrator='undefined'", log_type="test")
                retry_index += 1
            else:
                break
        orchestrator_node = \
            orchestrator_node.split("@")[1] \
                .replace("\\", '').replace("'", "")
        return status, orchestrator_node

    @staticmethod
    def find_orchestrator(cluster, node=None):
        """
        Update the orchestrator of the cluster
        :param cluster: Target cluster object
        :param node: Any node that is still part of the cluster
        :return:
        """
        node = cluster.master if node is None else node
        status, orchestrator_node = ClusterUtils.get_orchestrator_node(node)
        cluster.master = [server for server in cluster.servers
                          if server.ip == orchestrator_node][0]
        # Type cast to str - match the previous dial/eval return value
        content = "ns_1@%s" % cluster.master.ip
        return status, content

    @staticmethod
    def set_auto_compaction(cluster_node, parallelDBAndVC="false",
                            dbFragmentThreshold=None,
                            viewFragmentThreshold=None,
                            dbFragmentThresholdPercentage=None,
                            viewFragmentThresholdPercentage=None,
                            allowedTimePeriodFromHour=None,
                            allowedTimePeriodFromMin=None,
                            allowedTimePeriodToHour=None,
                            allowedTimePeriodToMin=None,
                            allowedTimePeriodAbort=None):
        status, content = \
            ClusterRestAPI(cluster_node).set_auto_compaction_settings(
                parallel_db_and_vc=parallelDBAndVC,
                db_fragment_threshold=dbFragmentThreshold,
                view_fragment_threshold=viewFragmentThreshold,
                db_fragment_threshold_percentage=dbFragmentThresholdPercentage,
                view_fragment_threshold_percentage=viewFragmentThresholdPercentage,
                allowed_time_period_from_hour=allowedTimePeriodFromHour,
                allowed_time_period_from_min=allowedTimePeriodFromMin,
                allowed_time_period_to_hour=allowedTimePeriodToHour,
                allowed_time_period_to_min=allowedTimePeriodToMin,
                allowed_time_period_abort=allowedTimePeriodAbort)
        return status, content

    @staticmethod
    def set_metadata_purge_interval(cluster_node, interval=0.04):
        # set it to 0.04 i.e. 1 hour if not given
        rest = RestConnection(cluster_node)
        return rest.set_metadata_purge_interval(interval)

    @staticmethod
    def create_metakv_key(cluster_node, key, value):
        rest = RestConnection(cluster_node)
        return rest.create_metakv_key(key, value)

    @staticmethod
    def delete_metakv_key(cluster_node, key):
        rest = RestConnection(cluster_node)
        return rest.delete_metakv_key(key)

    @staticmethod
    def get_metakv_dicts(cluster_node, key=None):
        rest = RestConnection(cluster_node)
        metakv_key_count, metakv_dict = rest.get_metakv_dicts(key=key)
        return metakv_key_count, metakv_dict

    @staticmethod
    def is_enterprise_edition(cluster, server=None):
        """
        :param cluster: Cluster object
        :param server: Any node running CB server
        :return: True if the cluster is enterprise edition
        """
        rest = ClusterRestAPI(server or cluster.master)
        if server:
            # If any particular node is given, we can just look for /pools
            status, result = rest.cluster_info()
            if not status:
                raise Exception("Unable to read /pools API")
            return result["isEnterprise"]
        else:
            # If Cluster, we check all nodes' status from /pools/default
            status, result = rest.cluster_details()
            if not status:
                raise Exception("Unable to read /pools/default API")

            for node in result["nodes"]:
                if node["version"].split("-")[-1] not in ("enterprise", CbServer.Services.COLUMNAR, "enterprise-analytics", "operational_insights"):
                    return False
            return True

    def get_server_profile_type(self, servers):
        """
        :param servers: List of TestInputServer objects
        :return str: Profile_type for the cluster node
        """
        profiles = list()
        for server in servers:
            rest = ClusterRestAPI(server)
            result = rest.cluster_info()[1]
            version = rest.node_details()[1]["version"][:5]
            # Builds older than 7.5.0 have no config-profile support, so
            # /pools reports nothing to check the ini's declared profile
            # against - take the ini at its word there. Analytics nodes carry
            # their own version series (1.x/2.x) that this compare would
            # wrongly catch, and they do report a profile on every build.
            if (server.type != "analytics" and not ClusterRun.is_enabled and
                    version < '7.5.0'):
                profiles.append(server.type)
            else:
                profiles.append(result["configProfile"])
            if profiles[-1] != server.type:
                raise Exception(f"Profile type mismatch for server "
                                f"{server.ip}")
        return profiles[0]

    # Returns the highest version, highest build and
    # list of nodes with the highest version and build in the cluster
    def get_higher_version_nodes(self, cluster):
        highest_version_nodes = list()
        highest_version = ""
        highest_build = ""

        # MB-60705 - On adding the node, pools/default is returning unknown for a while
        # Adding a retry mechanism in case pools/default returns unknown
        # TODO - Remove the retry mechanism once MB-60705 gets resolved
        retry, max_retry = 0, 5
        pools_default_res = None
        rest_conn = ClusterRestAPI(cluster.master)
        while retry < max_retry:
            _, pools_default_res = rest_conn.cluster_details()
            if pools_default_res == "unknown pool":
                retry += 1
                sleep(2)
                continue
            break
        else:
            self.log.critical(f"Getting 'unknown pool': {pools_default_res}")
            return highest_version, highest_build, highest_version_nodes
        retry, max_retry = 0, 3
        while retry < max_retry:
            # Reset state on each retry to avoid stale data
            highest_major = 0
            highest_minor = 0
            highest_major_minor_str = ""
            highest_version_nodes = list()
            got_unknown_version = False
            for node in pools_default_res["nodes"]:
                if node["version"] == "unknown":
                    got_unknown_version = True
                    break
                version, build, *rel_type = node["version"].split("-")
                node_ipaddr = node["hostname"].split(":")[0]
                # Extract major.minor (e.g., 7.6 from "7.6.2")
                version_parts = version.split(".")
                major = int(version_parts[0])
                if len(version_parts) >= 2:
                    minor = int(version_parts[1])
                    major_minor_str = f"{version_parts[0]}.{version_parts[1]}"
                else:
                    minor = 0
                    major_minor_str = version_parts[0]

                # Track highest version for return value
                if version > highest_version or (
                        version == highest_version and build > highest_build):
                    highest_version = version
                    highest_build = build

                # MB-63648: When only the build number (third component) differs between versions
                # (e.g., 7.6.2 vs 7.6.3 where major.minor are same), the cluster might retain the
                # old orchestrator even if a node with a higher build number exists.
                # To account for this ns_server behavior, include ALL nodes with the same
                # major.minor version as the highest, regardless of build number.
                # Compare major.minor as integers to properly handle versions like 7.10 vs 7.9
                if major > highest_major or (
                        major == highest_major and minor > highest_minor):
                    # Found a higher major.minor - reinitialize list with this node
                    highest_major = major
                    highest_minor = minor
                    highest_major_minor_str = major_minor_str
                    highest_version_nodes = [node_ipaddr]
                elif major == highest_major and minor == highest_minor:
                    # Same major.minor - append to list
                    if node_ipaddr not in highest_version_nodes:
                        highest_version_nodes.append(node_ipaddr)
            if got_unknown_version:
                retry += 1
                sleep(5)
                _, pools_default_res = rest_conn.cluster_details()
                continue
            # Exit the retry loop if things are okay
            break
        else:
            self.log.critical(f"Getting version=unknown: {pools_default_res}")
            return highest_version, highest_build, highest_version_nodes

        self.log.debug(f"Highest version: {highest_version}")
        self.log.debug(f"Highest major.minor : {highest_major_minor_str} \
            (MB-63648: including all nodes with this major.minor)")
        self.log.debug(f"Highest version nodes : {highest_version_nodes}")
        highest_version_nodes = [node for node in cluster.nodes_in_cluster if node.ip in highest_version_nodes]

        return highest_version, highest_build, highest_version_nodes

    def set_network_delay_between_nodes(self,
                                        network_delay_between_nodes_dict,
                                        state):
        """
        :param network_delay_between_nodes_dict: Format:
            {
                TestInputServer1: <delay_to_set>,
                TestInputServer2: <delay_to_set>,...
            }
            where TestInputServer is the regular server object
            and delay_to_set is the string like 100ms, 200ms, ..
        :param state: String with value 'enable' or 'disable'
        """
        # Generic command strings
        remove_delay_cmd = "tc qdisc del dev %s root"
        add_prio_queue_cmd = "tc qdisc add dev %s root handle 1: prio"
        set_netem_delay_cmd = \
            "tc qdisc add dev %s parent 1:1 handle 10: netem delay %s"
        add_dest_ip_cmd = "tc filter add dev %s parent 1:0 protocol " \
            + "ip pref 55 u32 match ip dst %s flowid 1:1"

        servers = network_delay_between_nodes_dict.keys()
        for server_to_set_delay in servers:
            shell_conn = RemoteMachineShellConnection(server_to_set_delay)
            if state == "disable":
                self.log.info("%s - Disabling delay" % server_to_set_delay.ip)
                shell_conn.execute_command(
                    remove_delay_cmd % server_to_set_delay.default_interface)
            else:
                delay_val_to_set = \
                    network_delay_between_nodes_dict[server_to_set_delay]
                self.log.info("%s - Enabling delay of %s" %
                              (server_to_set_delay.ip, delay_val_to_set))
                set_delay_cmd = set_netem_delay_cmd \
                    % (server_to_set_delay.default_interface, delay_val_to_set)
                # Adds interface to handle delays on the target server
                shell_conn.execute_command(
                    add_prio_queue_cmd % server_to_set_delay.default_interface)
                # Sets given delay using netem
                shell_conn.execute_command(set_delay_cmd)
                # This block enables the delay wrt each given server
                for server in servers:
                    shell_conn.execute_command(
                        add_dest_ip_cmd
                        % (server_to_set_delay.default_interface, server.ip))
            shell_conn.disconnect()

    def get_possible_orchestrator_nodes(self, cluster):
        nodes = list()

        # Nodes with a higher cb server version can be the orchestrator
        highest_version, highest_build, higher_version_nodes = self.get_higher_version_nodes(cluster)
        if float(highest_version[:3]) < 7.6:
            return [node.ip for node in higher_version_nodes]

        min_node_weight = 999999
        services = CbServer.Services
        for node in higher_version_nodes:
            node_weight = 0
            if node in cluster.serviceless_nodes:
                pass
            else:
                if node in cluster.kv_nodes:
                    node_weight += constants.service_weight[services.KV]
                if node in cluster.index_nodes:
                    node_weight += constants.service_weight[services.INDEX]
                if node in cluster.cbas_nodes:
                    node_weight += constants.service_weight[services.CBAS]
                if node in cluster.fts_nodes:
                    node_weight += constants.service_weight[services.FTS]
                if node in cluster.query_nodes:
                    node_weight += constants.service_weight[services.N1QL]
                if node in cluster.eventing_nodes:
                    node_weight += constants.service_weight[services.EVENTING]
                if node in cluster.backup_nodes:
                    node_weight += constants.service_weight[services.BACKUP]

            if node_weight < min_node_weight:
                nodes = [node.ip]
                min_node_weight = node_weight
            elif node_weight == min_node_weight:
                nodes.append(node.ip)
        return nodes

    def validate_bucket_ranking(self, cluster, cluster_node=None,
                                fetch_latest_buckets=False):

        def parse_timestamp(timestamp):
            time_format = "%Y-%m-%dT%H:%M:%S.%f"
            result = datetime.strptime(timestamp[:23], time_format)
            if timestamp[23]=='+':
                result -= timedelta(hours=int(timestamp[24:26]),
                                    minutes=int(timestamp[27:29]))
            elif timestamp[23]=='-':
                result += timedelta(hours=int(timestamp[24:26]),
                                    minutes=int(timestamp[27:29]))
            return result

        def validate_order_of_rebalance(rank_map, bucket_list):
            for bucket in rank_map:
                if not rank_map[bucket]:
                    rank_map[bucket] = 0

            if len(bucket_list):
                bucket_name_prev = bucket_list[0]["bucket_name"]
                i = 1
                while i < len(bucket_list):
                    bucket_name_curr = bucket_list[i]["bucket_name"]
                    if rank_map[bucket_name_curr] > rank_map[bucket_name_prev]:
                        return False
                    bucket_name_prev = bucket_name_curr
                    i += 1
            return True

        result = True

        cluster_node = cluster_node if cluster_node else cluster.master
        rest_orchestrator = ClusterRestAPI(cluster_node)

        # Fetch task from /pools/default/tasks
        _, cluster_tasks = rest_orchestrator.cluster_tasks()
        for cluster_task in cluster_tasks:
            # Check if task type is rebalance / task is complete
            if (cluster_task["type"] != "rebalance"
                    or cluster_task["status"] != "notRunning"):
                continue

            # Check if task is complete
            if cluster_task["status"] != "notRunning":
                continue

            self.log.debug("Task type : {} Task subtype : {}".format(cluster_task["type"],
                                                                     cluster_task.get("subtype", None)))

            # Get the endpoint for rebalance report and fetch
            if "lastReportURI" not in cluster_task:
                self.log.critical("The result of /pools/default/tasks from {} is \n{}".format(cluster_node.ip, cluster_tasks))

                # Re-trying and checking if the /pools/default/tasks is returning same results each time
                # This code block can be removed if no errors are seen
                retry = 1
                while retry <= 5:
                    sleep(5, "Sleeping before re-trying request to /pools/default/tasks")
                    cluster_tasks = rest_orchestrator.cluster_tasks()
                    self.log.critical("Retry {} : The result of /pools/default/tasks from {} is \n{}".format(retry, cluster_node.ip, cluster_tasks))
                    retry += 1

                raise Exception("Unable to fetch all details from /pools/default/tasks endpoint")

            report_url = cluster_task["lastReportURI"][1:] \
                if cluster_task["lastReportURI"][0] == "/" \
                else cluster_task["lastReportURI"]
            report_id = report_url.split("=")[1]
            _, rebalance_report = rest_orchestrator.rebalance_report(report_id)

            rebalance_start_time_report = rebalance_report["startTime"]
            self.log.debug("The rebalance report is fetched from {}"
                           .format(cluster_task["lastReportURI"]))
            self.log.debug("The rebalance startTime in the report is {}"
                           .format(rebalance_start_time_report))

            # Create a list based on rebalance startTime
            data_buckets = []
            if "data" in rebalance_report["stageInfo"]:
                if "details" in rebalance_report["stageInfo"]["data"]:
                    for bucket in rebalance_report["stageInfo"]["data"]["details"]:
                        startTime = rebalance_report["stageInfo"]["data"]["details"][bucket]["startTime"]
                        completedTime = rebalance_report["stageInfo"]["data"]["details"][bucket]["completedTime"]

                        # startTime and completedTime can be False
                        startTime = parse_timestamp(startTime) if startTime else startTime
                        completedTime = parse_timestamp(completedTime) if completedTime else completedTime

                        data_buckets.append({
                            "bucket_name": bucket,
                            "startTime": startTime,
                            "completedTime": completedTime
                        })
            failover_buckets = []
            if "failover" in rebalance_report["stageInfo"]:
                if "subStages" in rebalance_report["stageInfo"]["failover"]:
                    for bucket in rebalance_report["stageInfo"]["failover"]["subStages"]:
                        startTime = rebalance_report["stageInfo"]["failover"]["subStages"][bucket]["startTime"]
                        completedTime = rebalance_report["stageInfo"]["failover"]["subStages"][bucket]["completedTime"]

                        # startTime and completedTime can be False
                        startTime = parse_timestamp(startTime) if startTime else startTime
                        completedTime =  parse_timestamp(completedTime) if completedTime else completedTime
                        failover_buckets.append({
                            "bucket_name": bucket,
                            "startTime": startTime,
                            "completedTime": completedTime
                        })

            # Creating a sorted list based on startTime
            data_buckets = sorted(data_buckets, key=lambda x: x['startTime'])
            failover_buckets = sorted(failover_buckets, key=lambda x: x['startTime'])

            # Validate that with rank map
            rank_map = global_vars.bucket_util.fetch_rank_map(cluster,
                                                              cluster_node,
                                                              fetch_latest_buckets=fetch_latest_buckets)
            self.log.debug("Rank map : {}".format(rank_map))
            self.log.debug("Order of bucket movement : {}".format(data_buckets))
            self.log.debug("Order of failover bucket movement : {}".format(failover_buckets))
            data_validation = validate_order_of_rebalance(rank_map=rank_map,
                                                          bucket_list=data_buckets)
            failover_validation = validate_order_of_rebalance(rank_map=rank_map,
                                                              bucket_list=failover_buckets)
            result = result and data_validation and failover_validation
        return result

    def validate_orchestrator_selection(self, cluster, removed_nodes=[], max_retries=5, wait_time=3):
        for attempt in range(max_retries):
            target_node = cluster.master
            if cluster.master.ip in [node.ip for node in removed_nodes]:
                target_node = [node for node in cluster.nodes_in_cluster
                               if node not in removed_nodes][0]

            status, ns_node = self.find_orchestrator(cluster, node=target_node)
            if not status:
                time.sleep(wait_time)
                continue
            self.update_cluster_nodes_service_list(cluster,
                                                   inactive_added=True,
                                                   inactive_failed=True)
            nodes = self.get_possible_orchestrator_nodes(cluster)
            ns_node = ns_node.split("@")[1]
            self.log.critical("Orchestrator: {}".format(ns_node))
            if ns_node not in nodes:
                self.log.critical("Unexpected orchestrator. "
                                  "Expected orchestrators: {}".format(nodes))
                time.sleep(wait_time)
            else:
                self.log.debug("Orchestartor candidates: %s" % nodes)
                return True
        return False

    def set_rebalance_moves_per_nodes(self, cluster_node,
                                      rebalanceMovesPerNode=4):
        status, content = ClusterRestAPI(cluster_node).rebalance_settings(
            rebalance_moves_per_node=rebalanceMovesPerNode)
        self.log.info(f"Update rebalance settings: {status}::{content}")

    def set_file_based_rebalance(self, cluster_node, enabled=True):
        """
        Set file-based rebalance (FBR) setting on the cluster.

        :param cluster_node: The cluster node to configure (master/orchestrator)
        :param enabled: True to enable FBR (default), False to disable (DCP fallback)
        :return: tuple (status, content) from the API call
        """
        rest = ClusterRestAPI(cluster_node)
        setting_value = 'true' if enabled else 'false'

        # First check if the setting is available (only supported in 8.5+)
        get_status, get_content = rest.set_internal_settings()
        if not get_status or not isinstance(get_content, dict):
            self.log.warning(f"Could not retrieve internal settings to check dataServiceFileBasedRebalanceEnabled support: {get_content}")
            return False, get_content

        # Check if the setting exists in the response
        if 'dataServiceFileBasedRebalanceEnabled' not in get_content:
            self.log.warning(f"dataServiceFileBasedRebalanceEnabled setting is not available in this cluster version. "
                           f"Skipping setting update. (Setting is only available in Couchbase 8.5+)")
            return True, {"message": "Setting not available in this version"}

        self.log.info(f"Setting dataServiceFileBasedRebalanceEnabled to {setting_value}")
        status, content = rest.set_internal_settings('dataServiceFileBasedRebalanceEnabled', setting_value)

        if not status:
            self.log.error(f"Failed to set dataServiceFileBasedRebalanceEnabled to {setting_value}: {content}")

        return status, content

    def set_node_capacity(self, cluster_node,
                          data_node_capacity=25000,
                          index_node_capacity=1000000,
                          search_node_capacity=50000,
                          query_node_capacity=6000000):
        rest = RestConnection(cluster_node)
        node_capacity_dict = {
                'dataNodeCapacity' : data_node_capacity,
                'indexNodeCapacity' : index_node_capacity,
                'searchNodeCapacity' : search_node_capacity,
                'queryNodeCapacity' : query_node_capacity
            }
        status, content = rest.set_node_capacity(node_capacity_dict)
        if not status :
            self.log.critical("Could not update the node capacity of node {}".format(cluster_node.ip))
        return status

    def cluster_cleanup(self, cluster, bucket_util):
        self.stop_running_rebalance(cluster)
        bucket_util.delete_all_buckets(cluster)
        self.cleanup_cluster(cluster, master=cluster.master)
        self.wait_for_ns_servers_or_assert(cluster.servers)

    # wait_if_warmup=True is useful in tearDown method for (auto)failover tests
    def wait_for_ns_servers_or_assert(self, servers, wait_time=360):
        tasks = []
        for server in servers:
            task = FunctionCallTask(self.wait_for_ns_servers,
                                    (server, wait_time))
            self.task_manager.schedule(task)
            tasks.append(task)
        for task in tasks:
            result = self.task_manager.get_task_result(task)
            if not result:
                self.log.error("Some machines aren't running yet.")
                return result
        return True

    def wait_for_ns_servers(self, server, wait_time):
        self.log.debug("Waiting for ns_server @ {0}:{1}"
                       .format(server.ip, server.port))
        if self.is_ns_server_running(server, wait_time):
            self.log.debug("ns_server @ {0}:{1} is running"
                           .format(server.ip, server.port))
        else:
            self.log.error("ns_server {0} is not running in {1} sec"
                           .format(server.ip, wait_time))
            return False
        return True

    # this method will rebalance the cluster by passing the remote_node as
    # ejected node
    def remove_nodes(self, rest, knownNodes, ejectedNodes,
                     wait_for_rebalance=True):
        self.log.debug("Ejecting nodes '{0}' from cluster"
                       .format(ejectedNodes))
        if len(ejectedNodes) == 0:
            return False
        rest.rebalance(knownNodes, ejectedNodes)
        if wait_for_rebalance:
            return rest.monitorRebalance()
        else:
            return False

    def stop_rebalance(self, server_node, wait_timeout=10,
                       include_failover=False):
        rest = ClusterRestAPI(server_node)
        end_time = int(time.time()) + wait_timeout
        status, _ = rest.stop_rebalance()
        if status:
            while time.time() < end_time:
                reb_task = self.get_cluster_tasks(server_node,
                                                  task_type="rebalance")
                if "status" in reb_task:
                    if reb_task["status"] == "notRunning":
                        # Rebalance finished / notRunning scenario
                        break
                    # Required in AF during rebalance where we confuse rebalance with AF
                    if not include_failover and reb_task["subtype"] == "failover":
                        break
                sleep(seconds=2,
                      message="Wait before next check for rebalance status")
            else:
                # Timeout happened before rebalance was detected as stopped.
                # So return False
                status = False
        return status


    def stop_running_rebalance(self, cluster, master=None):
        if master is None:
            master = cluster.master
        reb_util = RebalanceUtil(cluster)
        if reb_util.get_rebalance_status() == 'running':
            self.kill_memcached(cluster)
            self.log.warning("Rebalance still running, test should be verified")
            stopped = reb_util.stop_rebalance()
            if not stopped:
                raise Exception("Unable to stop rebalance")

    def extract_nodes_self_from_pools_default(self, pools_default):
        return next(iter(filter(lambda node: "thisNode" in node and node["thisNode"],
                                pools_default["nodes"])), None)

    def is_ns_server_running(self, server, timeout_in_seconds=360):
        try:
            server_type = server.type
        except:
            server_type = "default"

        cluster_rest = ClusterRestAPI(server)
        end_time = time.time() + timeout_in_seconds
        while time.time() <= end_time:
            node_status = "NA"
            try:
                if server_type == "dedicated":
                    status, content = cluster_rest.cluster_details()
                    if status:
                        if "nodes" in content:
                            node = self.extract_nodes_self_from_pools_default(
                                content)
                            node_status = node["status"]
                else:
                    status, content = cluster_rest.node_details()
                    if status:
                        node_status = content["status"]
                if node_status == 'healthy':
                    return True
            except ServerUnavailableException:
                self.log.error(f"{server.ip}:{server.port} is unavailable")
            # Wait before next retry
            sleep(2)
        msg = 'Unable to connect to the node {0} even after waiting {1} secs'
        self.log.fatal(msg.format(server.ip, timeout_in_seconds))
        return False

    def get_otp_nodes(self, server):
        nodes = list()
        cluster_rest = ClusterRestAPI(server)
        status, json_parsed = cluster_rest.get_node_statuses()
        if status:
            for key in json_parsed:
                # each key contain node info
                value = json_parsed[key]
                # get otp,get status
                node = OtpNode(id=value['otpNode'],
                               status=value['status'])
                if node.ip == '127.0.0.1' or node.ip == 'cb.local':
                    node.ip = server.ip
                node.port = int(key[key.rfind(":") + 1:])
                if CbServer.use_https:
                    if ClusterRun.is_enabled:
                        node.port = node.port + 10000
                    else:
                        node.port = CbServer.ssl_port
                node.replication = value['replication']
                if 'gracefulFailoverPossible' in value.keys():
                    node.gracefulFailoverPossible = value['gracefulFailoverPossible']
                else:
                    node.gracefulFailoverPossible = False
                nodes.append(node)
        return nodes

    def cleanup_cluster(self, cluster, master=None):
        master = master or cluster.master
        self.log.debug("Cleaning up cluster {0}".format(master))
        if master.type != "analytics":
            xdcr_helper = XDCRUtils(master)
            xdcr_helper.remove_all_replications()
            xdcr_helper.remove_all_remote_clusters()
            xdcr_helper.remove_all_recoveries()
        self.is_ns_server_running(master, timeout_in_seconds=120)
        nodes = self.get_otp_nodes(master)
        cluster_rest = ClusterRestAPI(master)
        master_id = cluster_rest.node_details()[1]["otpNode"]
        for node in nodes:
            if int(node.port) in range(9091, 9991):
                cluster_rest.eject_node(node)
                nodes.remove(node)

        if len(nodes) > 1:
            self.log.debug("Rebalancing all nodes in order to remove nodes")
            cluster_rest.rebalance(known_nodes=[node.id for node in nodes],
                                   eject_nodes=[node.id for node in nodes
                                                if node.id != master_id])
            RebalanceUtil(cluster).monitor_rebalance()
            success_cleaned = []
            for removed in [node for node in nodes if (node.id != master_id)]:
                removed.rest_password = cluster.master.rest_password
                removed.rest_username = cluster.master.rest_username
                removed.type = "default"
                try:
                    rest = ClusterRestAPI(removed)
                except Exception as ex:
                    self.log.error("Can't create rest connection after "
                                   "rebalance out for ejected nodes, will "
                                   "retry after 10 seconds according to "
                                   "MB-8430: {0}".format(ex))
                    sleep(10, "MB-8430 [Won't fix]")
                    rest = ClusterRestAPI(removed)
                start = time.time()
                while time.time() - start < 30:
                    status, content = rest.cluster_info()
                    pools = content.get("pools", [None]) \
                        if isinstance(content, dict) else [None]
                    if status and len(pools) == 0:
                        success_cleaned.append(removed)
                        break
                    sleep(1)
                if time.time() - start > 10:
                    _, _content = rest.cluster_info()
                    _pools = _content.get("pools", "N/A") \
                        if isinstance(_content, dict) else "N/A"
                    self.log.error("'pools' on node {0}:{1} - {2}"
                                   .format(removed.ip, removed.port, _pools))
            for node in set([node for node in nodes
                             if (node.id != master_id)])-set(success_cleaned):
                self.log.error("Node {0}:{1} was not cleaned after "
                               "removing from cluster"
                               .format(removed.ip, removed.port))
                try:
                    rest = ClusterRestAPI(node)
                    rest.force_eject_node()
                except Exception as ex:
                    self.log.error("Force_eject_node {0}:{1} failed: {2}"
                                   .format(removed.ip, removed.port, ex))
            if len(set([node for node in nodes if (node.id != master_id)])
                    - set(success_cleaned)) != 0:
                raise Exception("Not all ejected nodes were cleaned")

            self.log.debug("Removed all the nodes from cluster associated with {0} ? {1}"
                           .format(cluster.master,
                                   [(node.id, node.port) for node in nodes
                                    if (node.id != master_id)]))

    @staticmethod
    def get_nodes_in_cluster(cluster):
        server_set = list()
        for node in RestConnection(cluster.master).node_statuses():
            for server in cluster.servers:
                if ":" not in server.ip and ":" not in node.ip:
                    """ server.ip maybe Ipv4 or hostname and node.ip is Ipv4 or hostname """
                    if server.ip == node.ip:
                        server_set.append(server)
                elif ":" not in server.ip and ":" in node.ip:
                    """ server.ip maybe Ipv4 or hostname and node.ip is raw Ipv6 """
                    shell = RemoteMachineShellConnection(server)
                    serverIP = shell.get_ip_address()
                    self.log.info("get raw IP from hostname. Hostname: {0} ; its IPs: {1}" \
                                      .format(server.ip, serverIP))
                    if node.ip in serverIP:
                        server_set.append(server)
                    shell.disconnect()
                elif ":" in server.ip and ":" in node.ip:
                    """ both server.ip and node.ip are raw Ipv6 """
                    if server.ip == node.ip:
                        server_set.append(server)
        return server_set

    @staticmethod
    def construct_servers_from_master_details(node_ip, username, password):
        """
        Used to construct TestInputServer objects from the
        single node auth details.
        :param node_ip:
        :param username:
        :param password:
        :return: List of TestInputServer objects
        """
        def get_obj(ip):
            serv = TestInputServer()
            serv.ip = ip
            serv.rest_username = username
            serv.rest_password = password
            serv.memcached_port = CbServer.ssl_memcached_port
            return serv

        server_obj = get_obj(node_ip)
        return [get_obj(node.hostname.split(":")[0])
                for node in ClusterUtils.get_nodes(server_obj)]

    def change_checkpoint_params(self, cluster):
        chk_max_items = self.input.param("chk_max_items", None)
        chk_period = self.input.param("chk_period", None)
        if chk_max_items or chk_period:
            for server in cluster.servers:
                rest = RestConnection(server)
                if chk_max_items:
                    rest.set_chk_max_items(chk_max_items)
                if chk_period:
                    rest.set_chk_period(chk_period)

    def change_password(self, cluster, new_password="new_password"):
        nodes = self.get_otp_nodes(cluster.master)
        cli = CouchbaseCLI(cluster.master,
                           cluster.master.rest_username,
                           cluster.master.rest_password)
        output, err, result = cli.setting_cluster(
            data_ramsize=False, index_ramsize=False, fts_ramsize=False,
            cluster_name=None, cluster_username=None,
            cluster_password=new_password, cluster_port=False)

        # MB-10136 & MB-9991
        if not result:
            raise Exception("Password didn't change!")
        self.log.debug("New password '%s' on nodes: %s"
                       % (new_password, [node.ip for node in nodes]))
        for node in nodes:
            for server in cluster.servers:
                if server.ip == node.ip and int(server.port) == int(node.port):
                    server.rest_password = new_password
                    break

    def change_port(self, cluster, new_port="9090", current_port='8091'):
        nodes = self.get_otp_nodes(cluster.master)
        remote_client = RemoteMachineShellConnection(cluster.master)
        options = "--cluster-port=%s" % new_port
        cli_command = "cluster-edit"
        output, error = remote_client.execute_couchbase_cli(
            cli_command=cli_command, options=options,
            cluster_host="localhost:%s" % current_port,
            user=cluster.master.rest_username,
            password=cluster.master.rest_password)
        self.log.debug(output)
        remote_client.disconnect()
        # MB-10136 & MB-9991
        if error:
            raise Exception("Port didn't change! %s" % error)
        self.port = new_port
        self.log.debug("New port '%s' on nodes: %s"
                       % (new_port, [node.ip for node in nodes]))
        for node in nodes:
            for server in cluster.servers:
                if server.ip == node.ip and int(server.port) == int(node.port):
                    server.port = new_port
                    break

    def change_env_variables(self, cluster):
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            env_dict = dict()
            vb_on_node, _ = remote_client.execute_command("grep ^COUCHBASE_NUM_VBUCKETS \
            /opt/couchbase/bin/couchbase-server | cut -d \"=\" -f 2",)
            if vb_on_node:
                vb_on_node = int(vb_on_node[0])
            else:
                vb_on_node = 1024
            if cluster.vbuckets != vb_on_node:
                self.log.critical(f"{server.ip} :: Updating COUCHBASE_NUM_VBUCKETS={cluster.vbuckets}")
                env_dict["COUCHBASE_NUM_VBUCKETS"] = cluster.vbuckets
            if cluster.env_variables:
                env_dict.update(cluster.env_variables)
            if len(env_dict) >= 1:
                remote_client.change_env_variables(env_dict)
            remote_client.disconnect()
            self.log.debug("========= CHANGED ENVIRONMENT SETTING ===========")

        self.log.debug("Wait for all the services to come up after "
                       "change_env_vars update")
        sleep(30, log_type="infra")

    def reset_env_variables(self, cluster):
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            remote_client.reset_env_variables()
            remote_client.disconnect()
        self.log.debug("==== RESET ENVIRONMENT SETTING TO ORIGINAL ====")

    def change_log_info(self, cluster, log_info):
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            remote_client.stop_couchbase()
            remote_client.change_log_level(log_info)
            remote_client.start_couchbase()
            remote_client.disconnect()
        self.log.debug("========= CHANGED LOG LEVELS ===========")

    def change_log_location(self, cluster, log_location):
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            remote_client.stop_couchbase()
            remote_client.configure_log_location(log_location)
            remote_client.start_couchbase()
            remote_client.disconnect()
        self.log.debug("========= CHANGED LOG LOCATION ===========")

    def change_stat_info(self, cluster, stat_info):
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            remote_client.stop_couchbase()
            remote_client.change_stat_periodicity(stat_info)
            remote_client.start_couchbase()
            remote_client.disconnect()
        self.log.debug("========= CHANGED STAT PERIODICITY ===========")

    def change_port_info(self, cluster, port_info):
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            remote_client.stop_couchbase()
            remote_client.change_port_static(port_info)
            server.port = port_info
            self.log.debug("New REST port %s" % server.port)
            remote_client.start_couchbase()
            remote_client.disconnect()
        self.log.debug("========= CHANGED ALL PORTS ===========")

    def force_eject_nodes(self, cluster):
        """
        TODO: Not used anywhere at the moment
        :param cluster: Cluster object to play with
        :return:
        """
        for server in cluster.servers:
            if server != cluster.servers[0]:
                try:
                    rest = RestConnection(server)
                    rest.force_eject_node()
                except BaseException as e:
                    self.log.error(e)

    def set_upr_flow_control(self, cluster, flow=True, servers=[]):
        servers = self.get_kv_nodes(cluster, servers=servers)
        for bucket in cluster.buckets:
            for server in servers:
                rest = RestConnection(server)
                rest.set_enable_flow_control(bucket=bucket.name, flow=flow)
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            remote_client.stop_couchbase()
            remote_client.start_couchbase()
            remote_client.disconnect()

    @staticmethod
    def kill_memcached(cluster, node=None):
        def kill_mc():
            remote_client = RemoteMachineShellConnection(server)
            remote_client.kill_memcached()
            remote_client.disconnect()

        if node is None:
            for server in cluster.servers:
                kill_mc()
        else:
            for server in cluster.servers:
                if server.ip != node.ip:
                    kill_mc()
                    break

    @staticmethod
    def kill_prometheus(cluster):
        for server in cluster.servers:
            remote_client = RemoteMachineShellConnection(server)
            remote_client.kill_prometheus()
            remote_client.disconnect()

    @staticmethod
    def get_nodes(server, active=True, inactive_added=False,
                  inactive_failed=False):
        cluster_rest = ClusterRestAPI(server)
        count = 0
        node_statuses = {}
        while count < 7:
            cluster_details, json_parsed = cluster_rest.cluster_details()
            if (hasattr(server, 'type') and
                    server.type not in ["analytics", "dedicated"]):
                node_details, node_statuses = cluster_rest.get_node_statuses()
            if cluster_details:
                break
            count += 1
            time.sleep(5)
        else:
            raise Exception("could not get node info after 30 seconds")

        nodes = list()
        nodes_to_consider = list()
        if active:
            nodes_to_consider.append("active")
        # Useful when we want to do cbcollect on failed over/recovered node
        if inactive_added:
            nodes_to_consider.append("inactiveAdded")
        if inactive_failed:
            nodes_to_consider.append("inactiveFailed")
        if "nodes" in json_parsed:
            for json_node in json_parsed["nodes"]:
                node = ClusterUtils.parse_get_nodes_response(json_node)
                node.rest_username = server.rest_username
                node.rest_password = server.rest_password
                if node.ip == "127.0.0.1":
                    node.ip = server.ip
                if node.clusterMembership in nodes_to_consider:
                    nodes.append(node)

                for _, node_status in node_statuses.items():
                    if node.id == node_status["otpNode"]:
                        if 'gracefulFailoverPossible' in node_status.keys():
                            node.gracefulFailoverPossible = \
                                node_status['gracefulFailoverPossible']
                        else:
                            node.gracefulFailoverPossible = False
                        break
        return nodes

    @staticmethod
    def get_ui_logs(cluster_node, lines=10, contains_text=None):
        result = list()
        rest = ClusterRestAPI(cluster_node)
        status, json_parsed = rest.ui_logs()
        if status:
            logs = json_parsed['list']
            logs.reverse()
            for i in range(min(lines, len(logs))):
                result.append(logs[i])
                if contains_text is not None \
                        and contains_text in logs[i]["text"]:
                    break
        return result

    def print_UI_logs(self, cluster_node, last_n=10, contains_text=None):
        logs = ClusterUtils.get_ui_logs(cluster_node, last_n, contains_text)
        self.log.critical(f"Latest logs from UI on {cluster_node.ip}:")
        for log in logs:
            self.log.critical(f"  {log}")

    def stop_server(self, cluster, node):
        """ Method to stop a server which is subject to failover """
        for server in cluster.servers:
            if server.ip == node.ip:
                shell = RemoteMachineShellConnection(server)
                if shell.is_couchbase_installed():
                    shell.stop_couchbase()
                    self.log.debug("Couchbase stopped on {0}".format(server))
                else:
                    shell.stop_membase()
                    self.log.debug("Membase stopped on {0}".format(server))
                shell.disconnect()
                break

    def start_server(self, cluster, node):
        """ Method to start a server which is subject to failover """
        for server in cluster.servers:
            if server.ip == node.ip:
                shell = RemoteMachineShellConnection(server)
                if shell.is_couchbase_installed():
                    shell.start_couchbase()
                    self.log.debug("Couchbase started on {0}".format(server))
                else:
                    shell.start_membase()
                    self.log.debug("Membase started on {0}".format(server))
                shell.disconnect()
                break

    @staticmethod
    def start_memcached_on_node(cluster, node):
        """ Method to start memcached on a server which is subject to failover """
        for server in cluster.servers:
            if server.ip == node.ip:
                remote_client = RemoteMachineShellConnection(server)
                remote_client.start_memcached()
                remote_client.disconnect()

    @staticmethod
    def stop_memcached_on_node(cluster, node):
        """ Method to stop memcached on a server which is subject to failover """
        for server in cluster.servers:
            if server.ip == node.ip:
                remote_client = RemoteMachineShellConnection(server)
                remote_client.stop_memcached()
                remote_client.disconnect()

    @staticmethod
    def start_firewall_on_node(cluster, node):
        """ Method to start a server which is subject to failover """
        for server in cluster.servers:
            if server.ip == node.ip:
                RemoteUtilHelper.enable_firewall(server)

    @staticmethod
    def stop_firewall_on_node(cluster, node):
        """ Method to start a server which is subject to failover """
        for server in cluster.servers:
            if server.ip == node.ip:
                remote_client = RemoteMachineShellConnection(server)
                remote_client.disable_firewall()
                remote_client.disconnect()

    def update_cluster_nodes_service_list(self, cluster, inactive_added=False,
                                          inactive_failed=False):
        def append_nodes_to_list(nodes, list_to_append):
            for t_node in nodes:
                t_node = t_node.split(":")
                for server in cluster.servers:
                    if server.ip == t_node[0] \
                            and int(server.port) == int(t_node[1]):
                        list_to_append.append(server)
                        if server not in cluster.nodes_in_cluster:
                            cluster.nodes_in_cluster.append(server)
                        break

        service_map = self.get_services_map(cluster,
                                            inactive_added=inactive_added,
                                            inactive_failed=inactive_failed)
        cluster.kv_nodes = list()
        cluster.fts_nodes = list()
        cluster.cbas_nodes = list()
        cluster.index_nodes = list()
        cluster.query_nodes = list()
        cluster.eventing_nodes = list()
        cluster.backup_nodes = list()
        cluster.serviceless_nodes = list()
        cluster.nodes_in_cluster = list()
        for service_type, node_list in service_map.items():
            if service_type == constants.Services.KV:
                append_nodes_to_list(node_list, cluster.kv_nodes)
            elif service_type == constants.Services.INDEX:
                append_nodes_to_list(node_list, cluster.index_nodes)
            elif service_type == constants.Services.N1QL:
                append_nodes_to_list(node_list, cluster.query_nodes)
            elif service_type == constants.Services.CBAS:
                append_nodes_to_list(node_list, cluster.cbas_nodes)
            elif service_type == constants.Services.EVENTING:
                append_nodes_to_list(node_list, cluster.eventing_nodes)
            elif service_type == constants.Services.FTS:
                append_nodes_to_list(node_list, cluster.fts_nodes)
            elif service_type == constants.Services.BACKUP:
                append_nodes_to_list(node_list, cluster.backup_nodes)
            elif service_type == constants.Services.SERVICELESS:
                append_nodes_to_list(node_list, cluster.serviceless_nodes)

    def get_nodes_from_services_map(self, cluster, service_type="n1ql",
                                    get_all_nodes=False, servers=None):
        if not servers:
            servers = cluster.servers
        services_map = self.get_services_map(cluster)
        if service_type not in services_map:
            self.log.warning("Cannot find service node {0} in cluster "
                             .format(service_type))
        else:
            node_list = list()
            for server_info in services_map[service_type]:
                tokens = server_info.rsplit(":", 1)
                ip = tokens[0]
                port = int(tokens[1])
                for server in servers:
                    """ In tests use hostname, if IP in ini file use IP, we
                        need to convert it to hostname to compare it with
                        hostname in cluster """
                    if "couchbase.com" in ip and "couchbase.com" not in server.ip:
                        shell = RemoteMachineShellConnection(server)
                        hostname = shell.get_full_hostname()
                        self.log.debug("convert IP: {0} to hostname: {1}"
                                       .format(server.ip, hostname))
                        server.ip = hostname
                        shell.disconnect()
                    elif "couchbase.com" in server.ip and "couchbase.com" not in ip:
                        node = TestInputServer()
                        node.ip = ip
                        """ match node.ip to server in ini file to get correct credential """
                        for server in servers:
                            shell = RemoteMachineShellConnection(server)
                            ips = shell.get_ip_address()
                            ips_new = []
                            for ele in ips:
                                ele = ele.replace('\n', '')
                                ips_new.append(ele)
                            if node.ip in ips_new:
                                node.ssh_username = server.ssh_username
                                node.ssh_password = server.ssh_password
                                shell.disconnect()
                                break
                            shell.disconnect()

                        shell = RemoteMachineShellConnection(node)
                        hostname = shell.get_full_hostname()
                        self.log.info("convert IP: {0} to hostname: {1}" \
                                      .format(ip, hostname))
                        ip = hostname
                        shell.disconnect()

                    if ClusterRun.is_enabled:
                        if port != constants.port and port == int(server.port):
                            node_list.append(server)
                    elif server.ip == ip:
                        node_list.append(server)
            self.log.debug("All nodes in cluster: {0}".format(node_list))
            if get_all_nodes:
                return node_list
            else:
                return node_list[0]

    @staticmethod
    def get_services_map(cluster, inactive_added=False, inactive_failed=False):
        services_map = dict()
        tem_map = ClusterUtils.get_nodes_services(
            cluster.master,
            inactive_added=inactive_added, inactive_failed=inactive_failed)
        for key, val in tem_map.items():
            if not val:
                # None means service-less node
                if None not in services_map:
                    services_map[None] = list()
                services_map[None].append(key)
            else:
                for service in val:
                    if service not in services_map.keys():
                        services_map[service] = list()
                    services_map[service].append(key)
        return services_map

    @staticmethod
    def get_services(tgt_nodes, tgt_services, start_node=1):
        services = []
        if tgt_services is None:
            for node in tgt_nodes[start_node:]:
                if node.services is not None and node.services != '':
                    services.append(node.services)
            if len(services) > 0:
                return services
            else:
                return None
        elif "-" in tgt_services:
            services = tgt_services.replace(":", ",").split("-")[start_node:]
        else:
            for node in range(start_node, len(tgt_nodes)):
                services.append(tgt_services.replace(":", ","))
        return services

    def generate_map_nodes_out_dist(self, cluster,
                                    nodes_out_dist=None,
                                    targetMaster=False,
                                    targetIndexManager=False):
        if nodes_out_dist is None:
            nodes_out_dist = list()
        index_nodes_out = list()
        nodes_out_list = list()
        services_map = self.get_services_map(cluster)
        if not nodes_out_dist:
            if len(cluster.servers) > 1:
                nodes_out_list.append(cluster.servers[1])
            return nodes_out_list, index_nodes_out
        for service_fail_map in nodes_out_dist.split("-"):
            tokens = service_fail_map.rsplit(":", 1)
            count = 0
            service_type = tokens[0]
            service_type_count = int(tokens[1])
            compare_string_master = "{0}:{1}".format(cluster.master.ip,
                                                     cluster.master.port)
            compare_string_index_manager = "{0}:{1}" \
                                           .format(cluster.master.ip,
                                                   cluster.master.port)
            if service_type in services_map.keys():
                for node_info in services_map[service_type]:
                    for server in cluster.servers:
                        compare_string_server = "{0}:{1}".format(server.ip,
                                                                 server.port)
                        addNode = False
                        if (targetMaster and (not targetIndexManager)) \
                                and (compare_string_server == node_info
                                     and compare_string_master == compare_string_server):
                            addNode = True
                        elif ((not targetMaster) and (not targetIndexManager)) \
                                and (compare_string_server == node_info
                                     and compare_string_master != compare_string_server
                                     and compare_string_index_manager != compare_string_server):
                            addNode = True
                        elif ((not targetMaster) and targetIndexManager) \
                                and (compare_string_server == node_info
                                     and compare_string_master != compare_string_server
                                     and compare_string_index_manager == compare_string_server):
                            addNode = True
                        if addNode and (server not in nodes_out_list) \
                                and count < service_type_count:
                            count += 1
                            if service_type == CbServer.Services.INDEX:
                                if server not in index_nodes_out:
                                    index_nodes_out.append(server)
                            nodes_out_list.append(server)
        return nodes_out_list, index_nodes_out

    def setDebugLevel(self, index_servers=None, service_type="kv"):
        index_debug_level = self.input.param("index_debug_level", None)
        if index_debug_level is None:
            return
        if index_servers is None:
            index_servers = self.get_nodes_from_services_map(
                service_type=service_type, get_all_nodes=True)
        json = {
            "indexer.settings.log_level": "debug",
            "projector.settings.log_level": "debug",
        }
        for server in index_servers:
            RestConnection(server).set_index_settings(json)

    def get_kv_nodes(self, cluster, servers=None):
        if cluster.type != "default":
            return cluster.kv_nodes

        if servers is None:
            servers = cluster.servers
        kv_servers = self.get_nodes_from_services_map(
            cluster,
            service_type=CbServer.Services.KV,
            get_all_nodes=True,
            servers=servers)
        new_servers = []
        for server in servers:
            for kv_server in kv_servers:
                if kv_server.ip == server.ip \
                        and kv_server.port == server.port \
                        and server not in new_servers:
                    new_servers.append(server)
        return new_servers

    def get_bucket_kv_nodes(self, cluster, bucket):
        return cluster.bucketNodes[bucket]

    def get_bucket_DN_nodes(self, cluster, bucket):
        return cluster.bucketDNNodes[bucket]

    @staticmethod
    def generate_services_map(nodes, services=None):
        service_map = dict()
        index = 0
        if services is None:
            return service_map
        for node in nodes:
            service_map[node.ip] = node.services
            index += 1
        return service_map

    @staticmethod
    def find_node_info(master, node):
        """ Get Nodes from list of server """
        target_node = None
        for server in ClusterUtils.get_nodes(master):
            if server.ip == node.ip:
                target_node = server
        return target_node

    @staticmethod
    def fetch_data_path(server):
        _, content = ClusterRestAPI(server).node_details()
        data_path = content["storage"]["hdd"][0]["path"]
        if "c:/Program Files" in data_path:
            data_path = data_path.replace("c:/Program Files",
                                           r"/cygdrive/c/Program\ Files")
        return data_path

    @staticmethod
    def is_node_healthy(server):
        _, content = ClusterRestAPI(server).node_details()
        node_status = content["status"]
        if node_status == "healthy":
            return True
        else:
            return False

    @staticmethod
    def is_node_cluster_member(server):
        _, content = ClusterRestAPI(server).node_details()
        node_status = content["clusterMembership"]
        if node_status == "active":
            return True
        else:
            return False

    @staticmethod
    def add_remove_servers(cluster, server_list=[],
                           remove_list=[], add_list=[]):
        """ Add or Remove servers from server_list """
        initial_list = copy.deepcopy(server_list)
        for add_server in add_list:
            for server in cluster.servers:
                if add_server is not None and server.ip == add_server.ip:
                    initial_list.append(add_server)
        for remove_server in remove_list:
            for server in initial_list:
                if remove_server is not None and server.ip == remove_server.ip:
                    initial_list.remove(server)
        return initial_list

    def is_cluster_healthy(self, cluster):
        # get the nodes and verify that all the nodes.status are healthy
        nodes = self.get_otp_nodes(cluster.master)
        self.log.debug("Nodes: %s" % nodes)
        return all(node.status == 'healthy' for node in nodes)

    def add_all_nodes_then_rebalance(self, cluster, nodes,
                                     wait_for_completion=True):
        rest = ClusterRestAPI(cluster.master)
        if len(nodes) >= 1:
            for server in nodes:
                '''
                This is the case, master node is running cbas service as well
                '''
                if cluster.master.ip != server.ip:
                    _, _ = rest.add_node(
                                server.ip,
                                server.rest_username,
                                server.rest_password,
                                server.services.split(","))

            self.rebalance(cluster, wait_for_completion)
        else:
            self.log.warning("No Nodes provided to add in cluster")

    @staticmethod
    def rebalance(cluster, wait_for_completion=True, ejected_nodes=[],
                  validate_bucket_ranking=True):
        rest = ClusterRestAPI(cluster.master)
        nodes = ClusterUtils.get_nodes(cluster.master, inactive_added=True, inactive_failed=True)
        result, _ = rest.rebalance(known_nodes=[node.id for node in nodes],
                                   eject_nodes=ejected_nodes)
        if result and wait_for_completion:
            result = RebalanceUtil(cluster).monitor_rebalance()
            if validate_bucket_ranking:
                # Validating bucket ranking post rebalance
                validate_ranking_res = global_vars.cluster_util.validate_bucket_ranking(cluster)
                result = result and validate_ranking_res
        return result

    def rebalance_reached(self, cluster, percentage=100, wait_step=2,
                          num_retry=40, validate_bucket_ranking=True, task_status_id=None):
        start = time.time()
        progress = 0
        previous_progress = 0
        retry = 0
        while progress != -1 and progress < percentage and retry < num_retry:
            # -1 is error , -100 means could not retrieve progress
            _, progress = self.get_rebalance_status_and_progress(
                cluster, task_status_id)
            if progress == -100:
                self.log.error("Unable to retrieve rebalance progress. "
                               "Retrying..")
                retry += 1
            else:
                if previous_progress == progress:
                    retry += 0.5
                else:
                    retry = 0
                    previous_progress = progress
            # Wait before fetching rebalance progress
            sleep(wait_step)
        if validate_bucket_ranking:
            # Validating bucket ranking post rebalance
            validate_ranking_res = global_vars.cluster_util.validate_bucket_ranking(
                cluster=None,
                cluster_node=cluster.master,
                fetch_latest_buckets=True)
            if not validate_ranking_res:
                self.log.error("Vbucket movement during rebalance did not occur as per bucket ranking")
                return False
        if progress <= 0:
            self.log.error("Rebalance progress: {0}".format(progress))

            return False
        elif retry >= num_retry:
            self.log.error("Rebalance stuck at {0}%".format(progress))
            return False
        else:
            duration = time.time() - start
            self.log.info('Rebalance reached >{0}% in {1} seconds '
                          .format(progress, duration))
            return True

    # return true if cluster balanced, false if it needs rebalance
    def is_cluster_rebalanced(self, rest):
        command = "ns_orchestrator:needs_rebalance()"
        status, content = rest.diag_eval(command)
        if status:
            return content is False
        self.log.critical("Can't define if cluster balanced")
        return None

    def add_node(self, cluster, node, services=None, rebalance=True,
                 wait_for_rebalance_completion=True):
        if not services:
            services = node.services.split(",")
        rest = ClusterRestAPI(cluster.master)
        otpnode = rest.add_node(host_name=node.ip,
                                username=node.rest_username,
                                password=node.rest_password,
                                services=services)
        if rebalance:
            self.rebalance(cluster,
                           wait_for_completion=wait_for_rebalance_completion)
        else:
            global_vars.cluster_util.update_cluster_nodes_service_list(
                cluster,
                inactive_added=True)
        return otpnode

    def wait_for_node_status(self, cluster, node, expected_status,
                             timeout_in_seconds):
        status_reached = False
        end_time = time.time() + timeout_in_seconds
        while time.time() <= end_time and not status_reached:
            nodes = self.get_otp_nodes(cluster.master)
            for n in nodes:
                if node.id == n.id:
                    self.log.debug('Node {0} status : {1}'
                                   .format(node.id, n.status))
                    if n.status.lower() == expected_status.lower():
                        status_reached = True
                    break
            if not status_reached:
                self.log.debug("Wait before reading the node.status")
                sleep(5)
        self.log.debug('Node {0} status_reached: {1}'
                       .format(node.id, status_reached))
        return status_reached

    @staticmethod
    def get_victim_nodes(cluster, nodes, master=None, chosen=None,
                         victim_type="master", victim_count=1):
        victim_nodes = [master]
        if victim_type == "graceful_failover_node":
            victim_nodes = [chosen]
        elif victim_type == "other":
            victim_nodes = ClusterUtils.add_remove_servers(
                cluster, nodes, [chosen, cluster.master], [])
            victim_nodes = victim_nodes[:victim_count]
        return victim_nodes

    def get_cluster_stats(self, server):
        """
        Reads cluster nodes statistics using `pools/default` rest GET method
        :return stat_dict: Dictionary of CPU & Memory status each cluster node
        """
        stat_dict = dict()
        status, json_output = ClusterRestAPI(server).cluster_details()
        if not status:
            return stat_dict

        if 'nodes' in json_output:
            for node_stat in json_output['nodes']:
                stat_dict[node_stat['hostname']] = dict()
                stat_dict[node_stat['hostname']]['version'] = node_stat['version']
                stat_dict[node_stat['hostname']]['services'] = node_stat['services']
                stat_dict[node_stat['hostname']]['cpu_utilization'] = node_stat['systemStats'].get(
                    'cpu_utilization_rate')
                stat_dict[node_stat['hostname']]['cpu_count'] = node_stat.get('cpuCount')
                stat_dict[node_stat['hostname']]['clusterMembership'] = node_stat['clusterMembership']
                stat_dict[node_stat['hostname']]['recoveryType'] = node_stat['recoveryType']
                stat_dict[node_stat['hostname']]['mem_free'] = node_stat['systemStats'].get('mem_free')
                stat_dict[node_stat['hostname']]['mem_total'] = node_stat['systemStats'].get('mem_total')
                stat_dict[node_stat['hostname']]['swap_mem_used'] = node_stat['systemStats'].get('swap_used')
                stat_dict[node_stat['hostname']]['swap_mem_total'] = node_stat['systemStats'].get('swap_total')
                stat_dict[node_stat['hostname']]['active_item_count'] = 0
                stat_dict[node_stat['hostname']]['replica_item_count'] = 0
                if node_stat['version'][:5] >= '7.5.0' and 'serverGroup' in node_stat:
                    stat_dict[node_stat['hostname']]['serverGroup'] = \
                        node_stat['serverGroup']
                if 'curr_items' in node_stat['interestingStats']:
                    stat_dict[node_stat['hostname']]['active_item_count'] = node_stat['interestingStats']['curr_items']
                if 'vb_replica_curr_items' in node_stat['interestingStats']:
                    stat_dict[node_stat['hostname']]['replica_item_count'] = node_stat['interestingStats'][
                        'vb_replica_curr_items']
                if 'couch_docs_actual_disk_size' in node_stat['interestingStats']:
                    stat_dict[node_stat['hostname']]['couch_docs_actual_disk_size'] = node_stat['interestingStats'][
                        'couch_docs_actual_disk_size']
        return stat_dict

    def print_cluster_stats(self, cluster):
        if cluster.type in ["serverless"]:
            return
        table = TableView(self.log.info)
        table.set_headers(["Nodes", "Zone", "Services", "CPU",
                           "Mem_total", "Mem_free",
                           "Swap_mem_used",
                           "Active / Replica ", "Version / Config"])
        stat_dict = self.get_cluster_stats(cluster.master)
        for cluster_node, node_stats in stat_dict.items():
            row = list()
            row.append(cluster_node.split(':')[0])
            if "serverGroup" in node_stats:
                row.append(node_stats["serverGroup"])
            else:
                row.append("None")
            row.append(", ".join(node_stats["services"]))
            row.append(str(node_stats["cpu_utilization"])[0:6])
            row.append(humanbytes(str(node_stats["mem_total"])))
            row.append(humanbytes(str(node_stats["mem_free"])))
            row.append(humanbytes(str(node_stats["swap_mem_used"])) + " / "
                       + humanbytes(str(node_stats["swap_mem_total"])))
            row.append(str(node_stats["active_item_count"]) + " / "
                       + str(node_stats["replica_item_count"]))
            row.append(node_stats["version"] + " / " + CbServer.cluster_profile)
            table.add_row(row)
        table.display("Cluster statistics")

    def verify_replica_distribution_in_zones(self, cluster, nodes, bucket="default"):
        """
        Verify the replica distribution in nodes in different zones.
        Validate that no replicas of a node are in the same zone.
        :param cluster: Target cluster object
        :param nodes: Map of the nodes in different zones.
        Each key contains the zone name and the ip of nodes in that zone.
        """
        shell = RemoteMachineShellConnection(cluster.master)
        rest = RestConnection(cluster.master)
        os_name = shell.info.type.lower()
        if os_name == Linux.NAME:
            cbstat_command = "{0:s}cbstats".format(Linux.COUCHBASE_BIN_PATH)
        elif os_name == Windows.NAME:
            cbstat_command = "{0:s}cbstats".format(Windows.COUCHBASE_BIN_PATH)
        elif os_name == Mac.NAME:
            cbstat_command = "{0:s}cbstats".format(Mac.COUCHBASE_BIN_PATH)
        else:
            raise Exception("OS not supported.")
        for group in nodes:
            for node in nodes[group]:
                command = "dcp"
                if os_name != Windows.NAME:
                    commands = "%s %s:%s -u %s -p \"%s\" %s -b %s  | grep :replication:ns_1@%s |  grep vb_uuid | \
                                awk '{print $1}' | sed 's/eq_dcpq:replication:ns_1@%s->ns_1@//g' | \
                                sed 's/:.*//g' | sort -u | xargs \
                               " % (cbstat_command, node,
                                    constants.memcached_port,
                                    rest.username, rest.password,
                                    command, bucket,
                                    node, node)
                    output, error = shell.execute_command(commands)
                else:
                    commands = "%s %s:%s -u %s -p \"%s\" %s -b %s  | grep.exe :replication:ns_1@%s |  grep vb_uuid | \
                                gawk.exe '{print $1}' | sed.exe 's/eq_dcpq:replication:ns_1@%s->ns_1@//g' | \
                                sed.exe 's/:.*//g' \
                               " % (cbstat_command, node,
                                    constants.memcached_port,
                                    rest.username, rest.password,
                                    command, bucket,
                                    node, node)
                    output, error = shell.execute_command(commands)
                    output = sorted(set(output))
                shell.log_command_output(output, error)
                output = [element.strip() for element in output]
                if set(nodes[group]).isdisjoint(set(output)):
                    self.log.debug("{0}".format(nodes))
                    self.log.debug("replicas of node {0} are in nodes {1}"
                                   .format(node, output))
                    self.log.debug(
                        "Replicas of node %s are not in its zone %s"
                        % (node, group))
                else:
                    exception_str = \
                        "Replica of node %s are on its own zone %s" \
                        % (node, group)
                    self.log.error(exception_str)
                    raise Exception(exception_str)
        shell.disconnect()

    def async_monitor_active_task(self, servers, type_task,
                                  target_value, wait_progress=100,
                                  num_iteration=100, wait_task=True):
        """Asynchronously monitor active task.

           When active task reached wait_progress this method  will return.

        Parameters:
            servers - list of servers or The server to handle fragmentation config task. (TestInputServer)
            type_task - task type('indexer' , 'bucket_compaction', 'view_compaction' ) (String)
            target_value - target value (for example "_design/ddoc" for indexing, bucket "default"
                for bucket_compaction or "_design/dev_view" for view_compaction) (String)
            wait_progress - expected progress (int)
            num_iteration - failed test if progress is not changed during num iterations(int)
            wait_task - expect to find task in the first attempt(bool)

        Returns:
            list of MonitorActiveTask - A task future that is a handle to the scheduled task."""
        _tasks = []
        if type(servers) is not list:
            servers = [servers, ]
        for server in servers:
            _task = MonitorActiveTask(server, type_task, target_value,
                                      wait_progress, num_iteration, wait_task)
            self.task_manager.add_new_task(_task)
            _tasks.append(_task)
        return _tasks

    @staticmethod
    def pick_nodes(master, howmany=1, target_node=None, exclude_nodes=None):
        nodes = ClusterUtils.get_nodes(master)
        if exclude_nodes:
            exclude_nodes_ips = [node.ip for node in exclude_nodes]
            nodes = [node for node in nodes if node.ip not in exclude_nodes_ips]
        picked = []
        for node_for_stat in nodes:
            if (not ClusterRun.is_enabled and node_for_stat.ip != master.ip) \
                    or (ClusterRun.is_enabled and
                        str(node_for_stat.port) != str(master.port)):
                if target_node is None:
                    picked.append(node_for_stat)
                elif target_node.ip == node_for_stat.ip:
                    picked.append(node_for_stat)
                    return picked
                if len(picked) == howmany:
                    break
        return picked

    @staticmethod
    def get_encryption_level_on_node(node):
        shell_conn = RemoteMachineShellConnection(node)
        cb_cli = CbCli(shell_conn, no_ssl_verify=True)
        level = cb_cli.get_n2n_encryption_level()
        shell_conn.disconnect()
        return level

    def check_if_services_obey_tls(self, servers, port_map=CbServer.ssl_port_map):
        """
        Parameters:
        servers - list of servers on which to check
        port_map (optional) - a dict with key as non-ssl port
            and its value as tls-port. If not given, it will take the port map from
            CbServer.ssl_port_map

        Returns False if
        a. the non-ssl port is open on any other address other than localhost
        b. the tls port is not open on all (*) addresses
        else True
        """
        for server in servers:
            shell = RemoteMachineShellConnection(server)
            # service should listen on non-ssl port only on localhost/no-address
            for port in list(port_map.keys()):
                addresses = shell.get_port_recvq(port)
                for address in addresses:
                    expected_address = "127.0.0.1:" + port
                    if address != expected_address:
                        self.log.error(" On Server {0} Expected {1} Actual {2}".
                                       format(server.ip, expected_address, address))
                        shell.disconnect()
                        return False
            # service should listen on tls_port(if there is one) for all outside addresses
            for port in list(port_map.keys()):
                ssl_port = CbServer.ssl_port_map.get(port)
                if ssl_port is None:
                    continue
                addresses = shell.get_port_recvq(ssl_port)
                for address in addresses:
                    expected_address = ["*:" + ssl_port,
                                        "0.0.0.0:" + ssl_port]
                    if address not in expected_address:
                        self.log.error("Server {0} Expected {1} Actual {2}".
                                       format(server, expected_address[1], address))
                        shell.disconnect()
                        return False
            shell.disconnect()
            return True

    def check_for_panic_and_mini_dumps(self, servers):
        panic_str = "panic"
        panic_count = 0
        for server in servers:
            shell = RemoteMachineShellConnection(server)
            output, error = shell.enable_diag_eval_on_non_local_hosts()
            if output is not None:
                if "ok" not in output:
                    self.log.error(
                        "Error in enabling diag/eval on non-local hosts on {}: Error: {}"
                        .format(server.ip, error))
                else:
                    self.log.debug("Enabled diag/eval for non-local hosts from {}"
                                   .format(server.ip))
            else:
                self.log.debug("Running in compatibility mode, not enabled diag/eval for non-local hosts")
            _, dir_name = RestConnection(server).diag_eval(
                'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
            log = str(dir_name) + '/*'
            count, err = shell.execute_command("zgrep \"{0}\" {1} | wc -l".
                                               format(panic_str, log))
            if isinstance(count, list):
                count = int(count[0])
            else:
                count = int(count)
            if count > panic_count:
                self.log.warn("=== PANIC OBSERVED IN THE LOGS ON SERVER %s ==="
                              % server.ip)
                panic_trace, _ = shell.execute_command("zgrep \"{0}\" {1}".
                                                       format(panic_str, log))
                self.log.error("\n {0}".format(panic_trace))
                panic_count = count
            if shell.info.type.lower() == Windows.NAME:
                # This is a fixed path in all windows systems inside couchbase
                dir_name_crash = 'c://CrashDumps'
            else:
                dir_name_crash = str(dir_name) + '/../crash/'
            core_dump_count, err = shell.execute_command(
                "ls {0}| wc -l".format(dir_name_crash))
            if isinstance(core_dump_count, list):
                core_dump_count = int(core_dump_count[0])
            else:
                core_dump_count = int(core_dump_count)
            if core_dump_count > 0:
                self.log.error("=== CORE DUMPS SEEN ON SERVER %s: %s crashes seen ==="
                               % (server.ip, core_dump_count))
            shell.disconnect()

    def create_stats_snapshot(self, master):
        self.log.debug("Triggering stats snapshot")
        rest = RestConnection(master)
        return rest.create_stats_snapshhot()

    def trigger_cb_collect_on_cluster(self, rest, nodes, single_node=False):
        nodes = ",".join([node.id for node in nodes])
        if single_node:
            # In case of single node we have to pass ip as below
            nodes = 'ns_1@' + '127.0.0.1'

        self.log.info(f'Running cb log-collect on nodes {nodes}')
        status, _ = rest.start_logs_collection(nodes=nodes)
        sleep(10, "Wait for CB collect to start", log_type="infra")
        self.log.info(f"Cb collect status: {status}")
        return status

    def wait_for_cb_collect_to_complete(self, cluster, retry_count=60):
        self.log.info("Polling active_tasks to check cbcollect status")
        retry = 0
        status = False
        while retry < retry_count:
            cb_collect_response = self.get_cluster_tasks(
                cluster.master, task_type="clusterLogsCollection")
            if cb_collect_response:
                cb_collect_progress = int(cb_collect_response['progress'])
                cb_collect_status = cb_collect_response['status']
                self.log.debug("CBCollectInfo Iteration {} - {}"
                               .format(retry, cb_collect_status))
                if cb_collect_progress == 100:
                    if cb_collect_status != 'completed':
                        self.log.warning("Cb collect completed with status "
                                         "'%s'" % cb_collect_status)
                    status = True
                    break
                else:
                    sleep(20, "CB collect still running", log_type="infra")
            else:
                if cb_collect_response is None:
                    self.log.warning("Empty response from cbcollect API")
            retry += 1
        return status

    def copy_cb_collect_logs(self, nodes, cluster, log_path):
        status = True
        cb_collect_response = self.get_cluster_tasks(
            cluster.master, task_type="clusterLogsCollection")
        self.log.debug(cb_collect_response)
        node_ids = [node.id for node in nodes]
        if 'perNode' in cb_collect_response and len(node_ids) > 0:
            for idx, node in enumerate(nodes):
                if 'path' not in cb_collect_response['perNode'][node_ids[idx]]:
                    self.log.info("cbcollect ZIP file not found for the "
                                  "node %s" % node_ids[idx])
                    continue
                self.log.info("%s: Copying cbcollect ZIP file to Client"
                              % node_ids[idx])
                server = [server for server in cluster.servers if
                          server.ip == node.ip][0]
                remote_client = RemoteMachineShellConnection(server)
                cb_collect_path = \
                    cb_collect_response['perNode'][node_ids[idx]]['path']
                if remote_client.info.type.lower() == "windows":
                    cb_collect_path = cb_collect_path \
                        .replace(":", "") \
                        .replace(" ", "\\ ")
                    cb_collect_path = os.path.join("/cygdrive",
                                                   cb_collect_path)

                remote_path = os.path.dirname(cb_collect_path)
                cb_collect_file_name = os.path.basename(cb_collect_path)
                zip_file_copied = remote_client.get_file(
                    remote_path, cb_collect_file_name, log_path)
                if zip_file_copied:
                    remote_client.execute_command(
                        "rm -f %s"
                        % os.path.join(remote_path, cb_collect_file_name))
                    cb_collect_size = int(os.path.getsize(
                        os.path.join(log_path, cb_collect_file_name)))
                    if cb_collect_size == 0:
                        status = False
                        self.log.critical("%s cb_collect zip file size: %s"
                                          % (node.ip, cb_collect_size))
                else:
                    status = False
                    self.log.error("%s - Failed to copy cb collect zip file"
                                   % node_ids[idx])
                remote_client.disconnect()
        return status

    def run_cb_collect(self, node, file_name,
                       options="", result=dict()):
        """
        Triggers cb_collect_info on target node from command line (uses shell)
        """
        self.log.info("%s - Running cb_collect_info" % node.ip)
        shell = RemoteMachineShellConnection(node)
        output, error = \
            CbCollectInfo(shell).start_collection(
                file_name,
                options=options,
                compress_output=True)
        result["output"] = output
        result["error"] = error
        self.log.info("%s - cb_collect_info completed" % node.ip)
        shell.disconnect()

        self.validate_cb_collect_file_size(node, file_name, result)

    def validate_cb_collect_file_size(self, node, file_name, result=dict()):
        result["file_name"] = "NA"
        result["file_size"] = 0
        shell = RemoteMachineShellConnection(node)
        output, error = shell.execute_command("du -sh %s" % file_name)
        if error:
            self.log.error("%s - Error during cb_collect_file validation: %s"
                           % (node.ip, error))
            return
        output = "".join(output)

        du_output_pattern = "([0-9.A-Za-z]+)[\t ]+([0-9A-Za-z/_.-]+)"
        du_output_pattern = re.compile(du_output_pattern)
        du_match = du_output_pattern.match(output)
        if du_match:
            result["file_name"] = du_match.group(2)
            result["file_size"] = du_match.group(1)
            self.log.info("%s - %s::%s" % (node.ip, result["file_name"],
                                           result["file_size"]))
            if result["file_size"] == "0":
                self.log.warning("%s - file size is zero" % node.ip)
        else:
            self.log.error("%s - du command failure: %s" % (node.ip, output))
        shell.disconnect()

    def get_latest_ns_config_tombstones_purged_count(self, cluster, nodes=None):
        """
        grep debug log for the latest tombstones purged count
        Return dict with key = node_ip and value = ts purged count
        as string
        """
        ts_purged_count_dict = dict()
        if nodes is None:
            nodes = self.get_nodes_in_cluster(cluster)
        for node in nodes:
            shell = RemoteMachineShellConnection(node)
            command = "grep 'tombstone_agent:purge:' /opt/couchbase/var/lib/couchbase/logs/debug.log | tail -1"
            output, _ = shell.execute_command(command)
            self.log.info("On {0} {1}".format(node.ip, output))
            shell.disconnect()
            purged_count = re.findall("Purged [0-9]+", output[0])[0].split(" ")[1]
            ts_purged_count_dict[node.ip] = purged_count
        return ts_purged_count_dict

    def get_ns_config_deleted_keys_count(self, cluster, nodes=None):
        """
        get a dump of ns_config and grep for "_deleted" to get
        deleted keys count
        Return dict with key = node_ip and value = deleted key count
        as string
        """
        deleted_keys_count_dict = dict()
        rest = RestConnection(cluster.master)
        if nodes is None:
            nodes = self.get_nodes_in_cluster(cluster)
        for node in nodes:
            shell = RemoteMachineShellConnection(node)
            shell.enable_diag_eval_on_non_local_hosts()
            cmd = "curl --silent -u %s:%s http://localhost:8091/diag/eval " \
                  "-d 'ns_config:get()' | grep '_deleted' | wc -l" \
                  % (rest.username, rest.password)
            output, _ = shell.execute_command(cmd)
            shell.disconnect()
            deleted_keys_count_dict[node.ip] = int(output[0].strip('\n'))
        return deleted_keys_count_dict

    def check_ip_family_enforcement(self, cluster, ip_family="ipv4_only"):
        for server in ClusterUtils.get_nodes_in_cluster(cluster):
            shell = RemoteMachineShellConnection(server)
            if ip_family == "ipv4_only":
                processes = shell.get_processes_binding_to_ip_family(ip_family="ipv6")
            else:
                processes = shell.get_processes_binding_to_ip_family(ip_family="ipv4")
            self.log.info("{0} : {1} \n {2} \n\n".format(server.ip, len(processes), processes))
            if len(processes) != 0:
                return False
        return True

    def enable_disable_ip_address_family_type(
            self, cluster, enable=True, ipv4_only=False, ipv6_only=False):

        cli = CouchbaseCLI(
            cluster.master, cluster.master.rest_username,
            cluster.master.rest_password)

        def check_enforcement(ipv4_only=ipv4_only, ipv6_only=ipv6_only):
            if ipv4_only:
                if not self.check_ip_family_enforcement(
                    cluster, ip_family="ipv4_only"):
                    return False, "Ports are still binding to the opposite ip-family"
            if ipv6_only:
                if not self.cluster_util.check_ip_family_enforcement(
                    cluster, ip_family="ipv6_only"):
                    return False, "Ports are still binding to the opposite ip-family"
            return True, ""

        if enable:
            cli.setting_autofailover(0, 60)
            if ipv4_only:
                self.log.info("Enforcing IPv4")
                _, _, success = cli.set_address_family("ipv4only")
                if not success:
                    return False, "Unable to change ip-family to ipv4only"
            if ipv6_only:
                self.log.info("Enforcing IPv6")
                _, _, success = cli.set_address_family("ipv6only")
                if not success:
                    return False, "Unable to change ip-family to ipv6only"

            cli.setting_autofailover(1, 60)
            sleep(2)

            status, msg = check_enforcement(ipv4_only, ipv6_only)
            if not status:
                return status, msg
            else:
                return True, ""
        else:
            status, msg = check_enforcement(ipv4_only, ipv6_only)
            if not status:
                return status, msg
            else:
                cli.setting_autofailover(0, 60)
                if ipv4_only:
                    cli.set_address_family("ipv4")
                if ipv6_only:
                    cli.set_address_family("ipv6")
                stdout, _, success = cli.get_address_family()
                cli.setting_autofailover(1, 60)
                if ipv4_only:
                    if stdout[0] == "Cluster using ipv4":
                        return True, ""
                    else:
                        return False, "Failed to change IP family"
                if ipv6_only:
                    if stdout[0] == "Cluster using ipv6":
                        return True, ""
                    else:
                        return False, "Failed to change IP family"
    """
          Method to perform operation against indexer id obj
          arguments:
                   a. timeout
                   b. operation to perform i.e. compactAll, evictAll, persistAll and compressAll
          return: void
      """

    def indexer_id_ops(self, node, ops='compactAll', mvcc_purge_ratio=0.0, timeout=120, sleep_time=5):
        generic_url = "http://%s:%s/"
        ip = node.ip
        port = constants.index_port
        if CbServer.use_https:
            generic_url = "https://%s:%s/"
            port = constants.ssl_index_port
        indexUrl = generic_url % (ip, port)
        api = "{0}plasmaDiag".format(indexUrl)
        self.log.debug("Api used {}".format(api))
        command = {'Cmd': 'listDBs'}
        rest = RestConnection(node)
        status, content, header = rest._http_request(api, 'POST', json.dumps(command), timeout=timeout)
        for l in list(iter(str(content).splitlines())):
            try:
                x, id = l.split(" : ")
                if id:
                    self.log.info("Triggering %s for instance id %s" % (ops, id))
                    if ops == 'purge':
                        compact_command = {'Cmd': ops, 'Args': [id,mvcc_purge_ratio]}
                    else:
                        compact_command = {'Cmd': ops, 'Args': [id]}
                    self.log.debug("compact command {}".format(compact_command))
                    status, content, header = rest._http_request(api, 'POST', json.dumps(compact_command))
                    self.log.debug("Triggering passed with status as {}".format(status))
                    sleep(sleep_time, "waiting in between before triggering another ops")
                    if not status:
                        self.log.error("Failed to trigger compaction :%s" % content)
            except ValueError:
                self.log.error("Issue with rest connection with plasma")
                pass

    @staticmethod
    def parse_get_nodes_response(parsed):
        node = Node()
        node.uptime = parsed['uptime']
        node.memoryFree = parsed['memoryFree']
        node.memoryTotal = parsed['memoryTotal']
        node.mcdMemoryAllocated = parsed['mcdMemoryAllocated']
        node.mcdMemoryReserved = parsed['mcdMemoryReserved']
        node.cpuCount = parsed["cpuCount"]

        if CbServer.Settings.INDEX_MEM_QUOTA in parsed:
            node.indexMemoryQuota = parsed[CbServer.Settings.INDEX_MEM_QUOTA]
        if CbServer.Settings.FTS_MEM_QUOTA in parsed:
            node.ftsMemoryQuota = parsed[CbServer.Settings.FTS_MEM_QUOTA]
        if CbServer.Settings.CBAS_MEM_QUOTA in parsed:
            node.cbasMemoryQuota = parsed[CbServer.Settings.CBAS_MEM_QUOTA]
        if CbServer.Settings.EVENTING_MEM_QUOTA in parsed:
            node.eventingMemoryQuota = parsed[CbServer.Settings.EVENTING_MEM_QUOTA]

        node.status = parsed['status']
        node.hostname = parsed['hostname']
        node.clusterCompatibility = parsed['clusterCompatibility']
        node.clusterMembership = parsed['clusterMembership']
        node.version = parsed['version']
        node.curr_items = 0
        if 'interestingStats' in parsed \
                and 'curr_items' in parsed['interestingStats']:
            node.curr_items = parsed['interestingStats']['curr_items']
        node.port = parsed["hostname"][parsed["hostname"].rfind(":") + 1:]
        node.os = parsed['os']

        if "serverGroup" in parsed:
            node.server_group = parsed["serverGroup"]
        if "services" in parsed:
            node.services = parsed["services"]
        if "otpNode" in parsed:
            node.id = parsed["otpNode"]
        if "hostname" in parsed:
            # should work for both: ipv4 and ipv6
            node.ip, node.port = parsed["hostname"].rsplit(":", 1)
            if CbServer.use_https:
                node.port = int(node.port) + 10000

        # memoryQuota
        if CbServer.Settings.KV_MEM_QUOTA in parsed:
            node.memoryQuota = parsed[CbServer.Settings.KV_MEM_QUOTA]
        if 'availableStorage' in parsed:
            available_storage = parsed['availableStorage']
            for key in available_storage:
                # let's assume there is only one disk in each node
                storage_list = available_storage[key]
                for dict_parsed in storage_list:
                    if 'path' in dict_parsed and 'sizeKBytes' in dict_parsed \
                            and 'usagePercent' in dict_parsed:
                        disk_storage = NodeDiskStorage()
                        disk_storage.path = dict_parsed['path']
                        disk_storage.sizeKBytes = dict_parsed['sizeKBytes']
                        disk_storage.type = key
                        disk_storage.usagePercent = dict_parsed['usagePercent']
                        node.availableStorage.append(disk_storage)

        if 'storage' in parsed:
            storage = parsed['storage']
            for key in storage:
                disk_storage_list = storage[key]
                for dict_parsed in disk_storage_list:
                    if 'path' in dict_parsed and 'state' in dict_parsed \
                            and 'quotaMb' in dict_parsed:
                        data_storage = NodeDataStorage()
                        data_storage.path = dict_parsed['path']
                        data_storage.index_path = dict_parsed.get('index_path',
                                                                  '')
                        data_storage.quotaMb = dict_parsed['quotaMb']
                        data_storage.state = dict_parsed['state']
                        data_storage.type = key
                        node.storage.append(data_storage)

        # Format: ports={"proxy":11211,"direct":11210}
        if "ports" in parsed:
            ports = parsed["ports"]
            if "direct" in ports:
                node.memcached = ports["direct"]

        if "storageTotals" in parsed:
            storage_totals = parsed["storageTotals"]
            if storage_totals.get("hdd"):
                if storage_totals["hdd"].get("total"):
                    hdd_bytes = storage_totals["hdd"]["total"]
                    node.storageTotalDisk = hdd_bytes / (1024 * 1024)
                if storage_totals["hdd"].get("used"):
                    hdd_bytes = storage_totals["hdd"]["used"]
                    node.storageUsedDisk = hdd_bytes / (1024 * 1024)

            if storage_totals.get("ram"):
                if storage_totals["ram"].get("total"):
                    ram_kb = storage_totals["ram"]["total"]
                    node.storageTotalRam = ram_kb / (1024 * 1024)

                    if IS_CONTAINER:
                        # the storage total values are more accurate than
                        # mcdMemoryReserved - which is container host memory
                        node.mcdMemoryReserved = node.storageTotalRam * 0.70

        # Serverless specific stat
        if "limits" in parsed:
            node.limits = dict()
            node.utilization = dict()
            for service in node.services:
                node.limits[service] = dict()
                node.utilization[service] = dict()

                if service == CbServer.Services.KV:
                    limits = parsed["limits"][service]
                    utilised = parsed["utilization"][service]
                    for field in ["buckets", "memory", "weight"]:
                        node.limits[service][field] = limits[field]
                        node.utilization[service][field] = utilised[field]

        return node

    @staticmethod
    def get_nodes_self(server):
        cluster_rest = ClusterRestAPI(server)
        if server.type == "dedicated":
            status, pools_default = cluster_rest.cluster_details()
            if status and "nodes" in pools_default:
                # extract_nodes_self_from_pools_default
                node = next(iter(filter(lambda t_node: "thisNode" in t_node
                                                       and t_node["thisNode"],
                                        pools_default["nodes"])), None)
                node["memoryQuota"] = pools_default["memoryQuota"]
                node["storageTotals"] = pools_default["storageTotals"]
                return ClusterUtils.parse_get_nodes_response(node)
            return None
        status, json_parsed = cluster_rest.node_details()
        return ClusterUtils.parse_get_nodes_response(json_parsed)

    @staticmethod
    def get_nodes_services(server, inactive_added=False,
                           inactive_failed=False):
        nodes = ClusterUtils.get_nodes(server,
                                       inactive_added=inactive_added,
                                       inactive_failed=inactive_failed)
        n_map = dict()
        for node in nodes:
            key = "{0}:{1}".format(node.ip, node.port)
            n_map[key] = node.services
        return n_map

    @staticmethod
    def get_cluster_tasks(server, task_type=None, task_sub_type=None):
        cluster_tasks = list()
        rest = ClusterRestAPI(server)
        status, content = rest.cluster_tasks()
        if not status:
            return cluster_tasks

        if task_type is not None:
            for t_content in content:
                if t_content["type"] == task_type:
                    if task_sub_type is None or "subtype" not in t_content:
                        return t_content
                    elif t_content["subtype"] == task_sub_type:
                        return t_content
        return content

    @staticmethod
    def get_zones(server):
        """
        return dict[zone_name]: unique zone uuid
        """
        zone_names = dict()
        server_group = ServerGroupsAPI(server)
        status, zone_info = server_group.get_server_groups_info()
        if status and zone_info and len(zone_info["groups"]) >= 1:
            for i in range(0, len(zone_info["groups"])):
                zone_names[zone_info["groups"][i]["name"]] = zone_info["groups"][i]["uri"][28:]
        return zone_names

    @staticmethod
    def is_zone_exists(cluster_node, zone_name):
        zones = ClusterUtils.get_zones(cluster_node)
        if zone_name in zones:
            return True
        return False

    @staticmethod
    def get_spare_nodes(cluster):
        cluster_nodes = set(ClusterUtils.get_nodes_in_cluster(cluster))
        return list(set(cluster.servers).difference(cluster_nodes))

    def get_nodes_in_zone(self, server, zone_name):
        server_group = ServerGroupsAPI(server)
        status, zone_info = server_group.get_server_groups_info()
        zone_names = [z_info["name"] for z_info in zone_info["groups"]]
        if zone_name not in zone_names:
            raise Exception(f"{server.ip}: Zone '{zone_name}' does not exists")

        nodes = dict()
        if len(zone_info["groups"]) >= 1:
            for i in range(0, len(zone_info["groups"])):
                if zone_info["groups"][i]["name"] == zone_name:
                    tmp = zone_info["groups"][i]["nodes"]
                    if not tmp:
                        self.log.info(
                            f"No nodes present in zone {zone_name}")
                    # remove port
                    for node in tmp:
                        node["hostname"] = node["hostname"].split(":")
                        node["hostname"] = node["hostname"][0]
                        nodes[node["hostname"]] = node
                    break
        return nodes

    def shuffle_nodes_in_zones(self, cluster_node,
                               moved_nodes, source_zone, target_zone):
        # moved_nodes should be a Node() list
        moved_nodes = [node.id for node in moved_nodes]

        server_group_rest = ServerGroupsAPI(cluster_node)
        status, all_zones = server_group_rest.get_server_groups_info()
        if not status:
            return False
        curr_revision = all_zones["uri"].split("=")[1]
        self.log.info(f"Current server_group revision: {curr_revision}")

        moved_node_json = []
        for i in range(0, len(all_zones["groups"])):
            for node in all_zones["groups"][i]["nodes"]:
                if all_zones["groups"][i]["name"] == source_zone:
                    for n in moved_nodes:
                        if n == node["otpNode"]:
                            moved_node_json.append({"otpNode": node["otpNode"]})

        zone_json = {}
        group_json = []
        for i in range(0, len(all_zones["groups"])):
            node_j = []
            zone_json["uri"] = all_zones["groups"][i]["uri"]
            zone_json["name"] = all_zones["groups"][i]["name"]
            zone_json["nodes"] = node_j

            if not all_zones["groups"][i]["nodes"]:
                if all_zones["groups"][i]["name"] == target_zone:
                    for i in range(0, len(moved_node_json)):
                        zone_json["nodes"].append(moved_node_json[i])
                else:
                    zone_json["nodes"] = []
            else:
                for node in all_zones["groups"][i]["nodes"]:
                    if all_zones["groups"][i]["name"] == source_zone and \
                            node["otpNode"] in moved_nodes:
                        pass
                    else:
                        node_j.append({"otpNode": node["otpNode"]})
                if all_zones["groups"][i]["name"] == target_zone:
                    for k in range(0, len(moved_node_json)):
                        node_j.append(moved_node_json[k])
                    zone_json["nodes"] = node_j
            group_json.append({"uri": zone_json["uri"],
                               "nodes": zone_json["nodes"]})
        group_json = {"groups": group_json}
        self.log.debug(f"Group membership to be updated: {group_json}")
        """
        Sample group_json dict
        {"groups":[
           {"uri":"/pools/default/serverGroups/0", "nodes": []},
           {"uri":"/pools/default/serverGroups/c8275b7", "nodes": []},
           {"uri":"/pools/default/serverGroups/1acd981",
            "nodes":[{"otpNode":"ns_1@192.168.171.144"},
                     {"otpNode":"ns_1@192.168.171.145"}]}]}'
        """
        status, _ = server_group_rest.update_group_membership(
            curr_revision, group_json)
        return status

    def get_rebalance_status_and_progress(self, cluster, task_status_id=None):
        """
        Returns a 2-tuple capturing the rebalance status and progress, as follows:
            ('running', progress) - if rebalance is running
            ('none', 100)         - if rebalance is not running (i.e. assumed done)
            (None, -100)          - if there's an error getting the rebalance progress
                                    from the server or ServerUnavailable
            (None, -1)            - if the server responds but there's no information on
                                    what the status of rebalance is

        The progress is computed as a average of the progress of each node
        rounded to 2 decimal places.

        Throws RebalanceFailedException if rebalance progress returns an error message
        """
        def get_reb_task():
            status, cluster_tasks = cluster_rest.cluster_tasks()
            # Find the right dict containing the rebalance task
            for i in range(0, len(cluster_tasks)):
                cluster_task = cluster_tasks[i]
                if "type" in cluster_task:
                    if cluster_task["type"] == "rebalance":
                        return status, cluster_task
            return None, None

        avg_percentage = -1
        rebalance_status = None
        cluster_rest = ClusterRestAPI(cluster.master)
        try:
            status, json_parsed = get_reb_task()
        except ServerUnavailableException as e:
            return None, -100

        if status:
            if "status" in json_parsed:
                rebalance_status = json_parsed["status"]
                if rebalance_status == "notRunning":
                    rebalance_status = "none"  # rebalance finished/notRunning scenario
                if "errorMessage" in json_parsed:
                    msg = '{0} - rebalance failed'.format(json_parsed)
                    self.log.error(msg)
                    self.print_UI_logs(cluster.master)
                    raise RebalanceFailedException(msg)
                elif rebalance_status == "running":
                    if task_status_id is not None \
                            and "statusId" in json_parsed \
                            and json_parsed["statusId"] != task_status_id:
                        # Case where current rebalance is done
                        # and new rebalance / failover task is running in cluster
                        rebalance_status = "none"
                        avg_percentage = 100
                        self.log.warning(
                            "Previous rebalance with status id '%s' changed to '%s'"
                            % (task_status_id, json_parsed["statusId"]))
                    else:
                        avg_percentage = round(json_parsed["progress"], 2)
                        self.log.debug("Rebalance percentage: {0:.02f} %"
                                       .format(avg_percentage))
                else:
                    # Sleep before printing rebalance failure log
                    sleep(5, log_type="infra")
                    _, json_parsed = get_reb_task()
                    if "errorMessage" in json_parsed:
                        msg = '{0} - rebalance failed'.format(json_parsed)
                        self.print_UI_logs(cluster.master)
                        raise RebalanceFailedException(msg)
                    avg_percentage = 100
        else:
            avg_percentage = -100
        return rebalance_status, avg_percentage

    def is_cluster_mixed(self, cluster):
        """
        :return bool: 'True' means the cluster is running in mixed mode
        """
        rest = ClusterRestAPI(cluster.master)
        status, content = rest.cluster_details()
        if content == 'unknown pool' or status is False:
            return False
        try:
            cb_version = None
            release_type = None
            for node in content["nodes"]:
                # To populate cb_releases of format X.Y
                node_ver = node["version"][:3]
                # Fetch release type community / enterprise
                node_rel_type = node["version"].split("-")[-1]
                if cb_version is None:
                    # Populate this only for the first node where
                    # initial values are unset
                    cb_version = node_ver
                    release_type = node_rel_type
                elif cb_version != node_ver:
                    return True
                elif release_type != node_rel_type:
                    return True
        except Exception:
            # not really clear what to return but False see to be
            # a good start until we figure what is happening
            self.log.error(f'Error while processing cluster info {content}')
        return False
