"""
Fusion CP Resource Monitor - AWS control plane resource monitoring utilities.

This class provides comprehensive monitoring for AWS resources managed by the fusion control plane,
including EBS guest volumes, accelerator instances, ASG cleanup, and error scanning.
"""

import datetime
import re
import time
from prettytable import PrettyTable
from botocore.exceptions import ClientError, ConnectionError
from capella_utils.dedicated import CapellaUtils
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from .fusion_monitor_util import FusionMonitorUtil


class FusionCPResourceMonitor:
    """
    Utility class for monitoring AWS control plane resources during fusion operations.

    Provides monitoring capabilities for:
    - EBS guest volume lifecycle (creation, attachment, hydration, cleanup)
    - Fusion accelerator instance management (creation, scaling, termination)
    - Autoscaling Group (ASG) cleanup verification
    - Cluster instance error scanning (core dumps, memcached errors)
    - Accelerator log processing from S3 storage
    """

    # Fusion accelerator instances use 16K IOPS volumes
    FUSION_ACCELERATOR_IOPS = 16000
    DEFAULT_TIMEOUT = FusionMonitorUtil.DEFAULT_TIMEOUT
    # Timeout for EBS volume cleanup operations (20 minutes)
    EBS_CLEANUP_TIMEOUT = 1200

    def __init__(self, logger, fusion_aws_util):
        """
        Initialize Fusion CP Resource Monitor.

        :param logger: Logger instance for monitoring operations
        :param fusion_aws_util: FusionAWSUtil instance for AWS client operations
        """
        self.log = logger
        self.fusion_aws_util = fusion_aws_util

    @staticmethod
    def get_fusion_rebalance_tag(volume):
        """
        Extract the couchbase-cloud-fusion-rebalance tag value from a volume.

        Fusion operations tag EBS volumes with rebalance IDs for tracking and coordination.
        This method extracts the rebalance ID tag if present.

        :param volume: Volume dictionary containing AWS tag information
        :return: Fusion rebalance tag value or None if not found
        """
        tags = volume.get('Tags', [])
        for tag in tags:
            if tag.get('Key') == 'couchbase-cloud-fusion-rebalance':
                return tag.get('Value')
        return None

    def log_fusion_guest_volumes_table(self, cluster, volumes):
        """
        Log fusion guest volumes in structured PrettyTable format.

        Provides detailed view of EBS guest volumes including size, IOPS, state,
        attachment information, and fusion rebalance association.

        :param cluster: Cluster object (used only for the log heading)
        :param volumes: List of volume dictionaries from AWS EC2 API
        """
        table = PrettyTable()
        table.field_names = ["Volume ID", "Size (GiB)", "IOPS", "State", "Instance", "Create Time", "Fusion Rebalance"]
        # Sort volumes by creation time for chronological analysis
        for volume in sorted(volumes, key=lambda x: x.get('CreateTime') or ''):
            fusion_rebalance_value = self.get_fusion_rebalance_tag(volume)
            table.add_row([
                volume.get('VolumeId'),
                volume.get('Size'),
                volume.get('Iops'),
                volume.get('State'),
                volume.get("Attachments")[0].get('InstanceId') if volume.get("Attachments") else 'N/A',
                volume.get('CreateTime').strftime('%Y-%m-%d %H:%M:%S') if volume.get('CreateTime') else 'N/A',
                fusion_rebalance_value if fusion_rebalance_value else 'N/A'
            ])
        self.log.info(f"Fusion Guest Volumes Table for cluster {cluster.id}:\n{table}")

    @staticmethod
    def compute_ebs_cleanup_timeout(volumes, throughput_mbps=35):
        """Compute EBS cleanup timeout from actual volume state.

        Formula: max(sum of volume sizes per node) * 1024 / throughput_MBps
        Takes the worst-case node (highest total GiB attached) as the driver.

        :param volumes: List of volume dicts from AWS EC2 API
        :param throughput_mbps: Effective cleanup throughput per guest volume in MBps
        :return: Timeout in seconds (floor: EBS_CLEANUP_TIMEOUT)
        """
        if not volumes:
            return FusionCPResourceMonitor.EBS_CLEANUP_TIMEOUT
        volumes_by_instance = {}
        for v in volumes:
            attachments = v.get('Attachments', [])
            iid = attachments[0]['InstanceId'] if attachments else 'unattached'
            volumes_by_instance.setdefault(iid, []).append(v)
        max_total_size_gib = max(
            sum(v.get('Size', 0) for v in vols)
            for vols in volumes_by_instance.values()
        )
        computed = int(max_total_size_gib * 1024 / throughput_mbps)
        return max(computed, FusionCPResourceMonitor.EBS_CLEANUP_TIMEOUT)

    def monitor_fusion_guest_volumes(self, tenant, cluster, rebalance_task, fusion_monitor_util, fusion_rebalances, wait_for_hydration_complete=True, timeout=None, find_master_func=None):
        """
        Monitor fusion guest volumes during rebalance operations with hydration tracking.

        Tracks the complete lifecycle of EBS guest volumes: creation, attachment, hydration,
        and cleanup. Monitors fusion rebalance task status and validates volume transitions.

        Key monitored phases:
        - Volume creation and attachment (0 -> N volumes)
        - Hydration process (volumes remain attached)
        - Volume cleanup (N -> 0 volumes after hydration)

        :param tenant: Tenant object containing cluster configuration
        :param cluster: Cluster object with fusion configuration
        :param rebalance_task: Rebalance task object for status tracking
        :param fusion_monitor_util: FusionMonitorUtil instance for cluster operations
        :param fusion_rebalances: dict of cluster.id -> list of fusion rebalance IDs seen
            for that cluster. Keyed per-cluster (rather than one flat list shared by every
            cluster in the run) so concurrent/multi-cluster monitoring can't have one
            cluster's rebalance ID picked up by another's [-1] lookup.
        :param wait_for_hydration_complete: Whether to wait for full hydration completion (default: True)
        :param timeout: Maximum monitoring duration in seconds (default: DEFAULT_TIMEOUT)
        :param find_master_func: Optional callback function to locate master node
        :return: True if monitoring completes successfully, False on errors or timeout
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT
        start_time = time.time()
        ebs_cleanup_timeout = 1200
        ebs_cleanup_start_time = time.time()
        volume_transition_started = False

        # Refresh cluster.master before resolving IPs -- during horizontal
        # scaling the node held as cluster.master can itself be replaced
        # mid-rebalance, leaving its hostname permanently unresolvable and
        # crashing this call (this method runs in a daemon thread with no
        # caller-side exception handling, so that crash was silently
        # swallowed and only showed up as monitor_fusion_guest_volumes_complete
        # never getting set). Mirrors guest_volume_attached_vs_ns_server_reported.
        if find_master_func:
            find_master_func(tenant, cluster)

        # Get network mapping for cluster node IP resolution
        fusion_monitor_util.get_hostname_public_ip_mapping(cluster)

        # Phase 1: Wait for volume creation and determine rebalance ID
        while time.time() - start_time < timeout:
            # Check for rebalance failure states
            if rebalance_task.state in ["deployment_failed",
                                  "deploymentFailed",
                                  "redeploymentFailed",
                                  "rebalance_failed",
                                  "rebalanceFailed",
                                  "scaleFailed"]:
                return False
            # Check for rebalance completion
            if rebalance_task.state == "healthy":
                return True

            try:
                # Identify guest volumes by tag, not IOPS: CP scales each volume
                # down to (node disk IOPS / guest volumes on that node) before
                # attaching it. The guest-volume tag excludes accelerator root
                # volumes, which carry all the other tags.
                ebs_guest_volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(
                    filters={
                        'couchbase-cloud-cluster-id': cluster.id,
                        'couchbase-cloud-function': 'fusion-accelerator',
                        'couchbase-cloud-fusion-guest-volume': 'true',
                        'couchbase-cloud-fusion-rebalance': (fusion_rebalances.get(cluster.id) or [''])[-1]
                        })
            except (ClientError, ConnectionError) as e:
                self.log.error(f"Failed to list volumes for cluster {cluster.id}: {e}")
                time.sleep(5)
                continue

            # No volumes created yet, continue waiting
            if len(ebs_guest_volumes) == 0:
                self.log.info(f"No guest volumes created for cluster {cluster.id}.")
                time.sleep(5)
                continue

            # Log initial volume discovery with detailed information
            self.log_fusion_guest_volumes_table(cluster, ebs_guest_volumes)
            break

        # Phase 2: Monitor hydration process and volume transitions
        while time.time() - start_time < timeout:
            # Same terminal-state checks as Phase 1. Once the scaling job is
            # healthy, hydration is over and the old nodes are being (or
            # have been) ejected -- polling them for attached volumes only
            # races the node swap-out (a full compute replace can leave no
            # cached node reachable).
            if rebalance_task.state in ["deployment_failed",
                                        "deploymentFailed",
                                        "redeploymentFailed",
                                        "rebalance_failed",
                                        "rebalanceFailed",
                                        "scaleFailed"]:
                return False
            if rebalance_task.state == "healthy":
                self.log.info(f"Cluster {cluster.id} is healthy; scaling "
                              f"(and hydration) completed. Stopping guest "
                              f"volume monitoring.")
                return True

            # Get count of volumes currently attached to cluster nodes
            attached_volumes = fusion_monitor_util.get_attached_ebs_volumes_count(tenant, cluster, find_master_func=find_master_func)

            try:
                # List all fusion guest volumes (including available/hydrating),
                # excluding accelerator root volumes
                volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(
                    filters={
                        'couchbase-cloud-cluster-id': cluster.id,
                        'couchbase-cloud-function': 'fusion-accelerator',
                        'couchbase-cloud-fusion-guest-volume': 'true'
                        })
            except (ClientError, ConnectionError) as e:
                self.log.error(f"Failed to list volumes for cluster {cluster.id}: {e}")
                time.sleep(5)
                continue

            # Critical: CP cleaned volumes while hydration was in progress
            if len(volumes) == 0 and attached_volumes > 0:
                self.log.critical(f"No volumes found for cluster {cluster.id}. CP has cleaned all the guest volumes while hydration was in progress.")
                return False

            # Detect initial volume attachment (hydration start)
            if not volume_transition_started:
                if attached_volumes > 0:
                    self.log.info(f"Attached volumes transitioned from 0 to {attached_volumes} for cluster {cluster.id}")
                    volume_transition_started = True
                else:
                    time.sleep(2)
                    continue

            # Monitor hydration completion if requested
            if wait_for_hydration_complete:
                if attached_volumes == 0:
                    self.log.info(f"Hydration process completed successfully. Attached volumes transitioned back to 0 for cluster {cluster.id}")
                    ebs_cleanup_start_time = time.time()
                    return True
                time.sleep(5)
            else:
                return True

        return False

    def guest_volume_attached_vs_ns_server_reported(self, tenant, cluster, fusion_monitor_util, find_master_func=None):
        self.log.info(f"Checking if CP is cleaning up the hydrated EBS guest volumes for cluster {cluster.id}")
        instances = self.fusion_aws_util.list_instances(
            self.fusion_aws_util._cluster_filter(cluster.id),
            log="EBS Guest Volumes Attached to Cluster", suppress_log=True
        )
        volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
                'couchbase-cloud-cluster-id': cluster.id,
                'couchbase-cloud-function': 'fusion-accelerator'
                })
        volumes_by_instance = {}
        for volume in volumes:
            attachments = volume.get('Attachments', [])
            instance_id = attachments[0]['InstanceId'] if attachments else None
            if instance_id not in volumes_by_instance:
                volumes_by_instance[instance_id] = []
            volumes_by_instance[instance_id].append(volume)
        try:
            if find_master_func:
                find_master_func(tenant, cluster)
            from couchbase_utils.cb_server_rest_util.fusion.fusion_api import FusionRestAPI
            status, content = FusionRestAPI(cluster.master).get_active_guest_volumes()
            table = PrettyTable()
            table.field_names = ["Node ID", "Public IP", "Instance ID", "Attached GVs", "Existing GVs", "GV IDs", "Fusion Rebalance"]
            fusion_monitor_util.get_hostname_public_ip_mapping(cluster, suppress_log=True)
            for node_id in list(content):
                public_ip = cluster.hostname_public_ip_mapping.get(node_id.split("@")[1])
                # public_ip is None whenever this node's hostname is missing from
                # the (possibly stale, e.g. mid-rebalance) mapping -- guard against
                # matching that to an unrelated instance that also happens to have
                # no PublicIpAddress yet (freshly launching, or genuinely still
                # unassigned), which `== public_ip` would otherwise do via a
                # spurious None == None match. That misattributed a real
                # instance's guest volumes onto this node's row (and again onto
                # any other node hitting the same fallback), inflating the
                # reported "Existing GVs" count for volumes that don't belong to
                # that node -- and duplicating the same volumes across rows.
                instance_id = next(
                    (instance.get('InstanceId') for instance in instances
                     if public_ip is not None and instance.get('PublicIpAddress') == public_ip),
                    None)
                volumes = volumes_by_instance.get(instance_id, [])
                if len(volumes) > 0:
                    for volume in volumes:
                        fusion_rebalance_value = self.get_fusion_rebalance_tag(volume) or 'N/A'
                        table.add_row([
                            node_id.split("@")[1].split(".")[0],
                            public_ip if public_ip else 'N/A',
                            instance_id if instance_id else 'N/A',
                            len(content[node_id]),
                            len(volumes),
                            volume.get('VolumeId') + " (" + volume.get('State') + ")",
                            fusion_rebalance_value])
                else:
                    table.add_row([
                            node_id.split("@")[1].split(".")[0],
                            public_ip if public_ip else 'N/A',
                            instance_id if instance_id else 'N/A',
                            len(content[node_id]),
                            len(volumes),
                            'N/A',
                            'N/A'])
            if None in volumes_by_instance:
                for volume in volumes_by_instance[None]:
                    fusion_rebalance_value = self.get_fusion_rebalance_tag(volume) or 'N/A'
                    table.add_row([
                        'N/A',
                        'N/A',
                        'N/A',
                        'N/A',
                        'N/A',
                        volume.get('VolumeId') + " (" + volume.get('State') + ")",
                        fusion_rebalance_value])
        except Exception as e:
            import traceback
            traceback.print_exc()
            self.log.error(f"Failed to get active guest volumes for cluster {cluster.id}: {e}")
            return
        self.log.info(f"EBS Guest Volumes attached to the cluster {cluster.id}:\n{table}")

    def check_ebs_guest_vol_deletion(self, tenant, cluster, fusion_monitor_util, stop_run_event, find_master_func=None):
        """
        Check if control plane is cleaning up hydrated EBS guest volumes.

        :param tenant: Tenant object
        :param cluster: Cluster object
        :param fusion_monitor_util: FusionMonitorUtil instance
        :param stop_run_event: Threading Event to stop monitoring
        :param find_master_func: Optional callback function to find master node (signature: find_master(tenant, cluster))
        """
        while not stop_run_event.is_set():
            self.guest_volume_attached_vs_ns_server_reported(tenant, cluster, fusion_monitor_util, find_master_func=find_master_func)
            time.sleep(300)
        return True

    def monitor_ebs_cleanup(self, cluster, stop_run_event, timeout=None):
        """
        Monitor EBS cleanup for a cluster.

        :param cluster: Cluster object
        :param stop_run_event: Threading Event to stop monitoring
        :param timeout: Timeout in seconds (default: DEFAULT_TIMEOUT); dynamically
            computed from current volume count and size if the computed value is larger
        :return: True if cleanup completed, False otherwise
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT
        try:
            initial_volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(
                filters={
                    'couchbase-cloud-cluster-id': cluster.id,
                    'couchbase-cloud-function': 'fusion-accelerator'
                })
            # Build per-node volume breakdown for logging
            volumes_by_instance = {}
            for v in initial_volumes:
                attachments = v.get('Attachments', [])
                iid = attachments[0]['InstanceId'] if attachments else 'unattached'
                volumes_by_instance.setdefault(iid, []).append(v)
            node_table = PrettyTable()
            node_table.field_names = ["Instance ID", "# Volumes", "Total Size (GiB)"]
            for iid, vols in sorted(volumes_by_instance.items()):
                total_gib = sum(v.get('Size', 0) for v in vols)
                node_table.add_row([iid, len(vols), total_gib])
            total_size_gib = sum(v.get('Size', 0) for v in initial_volumes)
            self.log.info(
                f"EBS guest volumes for cluster {cluster.id}: "
                f"{len(initial_volumes)} volumes across {len(volumes_by_instance)} node(s), "
                f"total size {total_size_gib} GiB\n{node_table}")
            dynamic_timeout = self.compute_ebs_cleanup_timeout(initial_volumes)
            timeout = max(timeout, dynamic_timeout)
            # volumes_by_instance is empty whenever the volumes are already gone — e.g.
            # when migration drained them before this check ran. max() over an empty
            # sequence would raise ValueError and abort the caller's cleanup validation,
            # so report the already-clean case instead.
            worst_case_gib = max(
                (sum(v.get('Size', 0) for v in vols)
                 for vols in volumes_by_instance.values()),
                default=0)
            self.log.info(
                f"EBS cleanup timeout for cluster {cluster.id}: "
                f"dynamic={dynamic_timeout}s, effective={timeout}s "
                f"(worst-case node drives {worst_case_gib} GiB @ 35 MBps)")
        except (ClientError, ConnectionError) as e:
            self.log.warning(
                f"Could not compute dynamic EBS cleanup timeout for cluster {cluster.id}: {e}")
        self.log.info(f"Checking if CP has cleaned all the guest volumes on cluster {cluster.id}")
        start_time = time.time()
        while time.time() - start_time < timeout and not stop_run_event.is_set():
            try:
                volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(
                    filters={
                        'couchbase-cloud-cluster-id': cluster.id,
                        'couchbase-cloud-function': 'fusion-accelerator'
                        })
                instances = self.fusion_aws_util.list_instances(
                    self.fusion_aws_util._cluster_filter(cluster.id),
                    log="EBS Guest Volumes Attached to Cluster",
                    suppress_log=True
                )
            except (ClientError, ConnectionError) as e:
                self.log.error(f"Failed to list volumes/instances for cluster {cluster.id}: {e}")
                time.sleep(10)
                continue
            if len(volumes) == 0:
                self.log.info(f"No ebs volumes found for cluster {cluster.id}. CP has cleaned all the ebs guest volumes.")
                return True
            # A volume in 'deleting' has already been detached and DeleteVolume issued —
            # the CP's part is done and the rest is up to EBS, which has been seen holding
            # a 50 GiB guest volume in 'deleting' for over 75 minutes (cloud-TAF #20023,
            # DeleteVolume issued 5 minutes after teardown started). Don't fail the CP
            # cleanup on that; only volumes still in-use / available count as not cleaned.
            if all(v.get('State') == 'deleting' for v in volumes):
                self.log.warning(
                    f"CP has cleaned all the ebs guest volumes on cluster {cluster.id}; "
                    f"{len(volumes)} volume(s) still in EBS 'deleting' state "
                    f"(DeleteVolume issued, waiting on AWS): "
                    f"{sorted(v.get('VolumeId') for v in volumes)}")
                return True
            table = PrettyTable()
            table.field_names = ["Volume ID", "Size (GiB)", "IOPS", "State", "Instance", "Public IP", "Create Time", "Fusion Rebalance"]
            for volume in sorted(volumes, key=lambda x: x.get('CreateTime') or ''):
                fusion_rebalance_value = self.get_fusion_rebalance_tag(volume)
                public_ip = None
                for instance in instances:
                    if volume.get("Attachments") and instance.get('InstanceId') == volume.get("Attachments")[0].get('InstanceId'):
                        public_ip = instance.get('PublicIpAddress')
                        break
                table.add_row([
                    volume.get('VolumeId'),
                    volume.get('Size'),
                    volume.get('Iops'),
                    volume.get('State'),
                    volume.get("Attachments")[0].get('InstanceId') if volume.get("Attachments") else 'N/A',
                    public_ip if public_ip else 'N/A',
                    volume.get('CreateTime').strftime('%Y-%m-%d %H:%M:%S') if volume.get('CreateTime') else 'N/A',
                    fusion_rebalance_value if fusion_rebalance_value else 'N/A'
                ])
            self.log.info(f"Fusion Guest Volumes still attached to the cluster {cluster.id}:\n{table}")
            time.sleep(10)
        self.log.info(f"EBS cleanup timeout reached. CP has not cleaned all the guest volumes on cluster {cluster.id}")
        return False

    def monitor_fusion_accelerator_nodes_killed_after_rebalance(
            self, cluster, timeout=None, max_node_lifetime_seconds=1800):
        """
        Monitor fusion accelerator nodes after rebalance to ensure they're killed.

        Fails immediately if any still-alive node has a LaunchTime older than
        *max_node_lifetime_seconds* (default 30 min).  Every polling iteration
        logs alive instances with their FusionRebalance tag so diagnostics show
        which rebalance the lingering node belongs to.

        :param cluster: Cluster object
        :param timeout: Timeout in seconds (default: DEFAULT_TIMEOUT)
        :param max_node_lifetime_seconds: Hard limit on how long an accelerator
            node may live before the check is considered a failure (default 1800)
        :return: True if all nodes are killed in time, False otherwise
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT
        self.log.info(
            f"Checking if Fusion Accelerator nodes are still present for cluster {cluster.id}"
        )
        start_time = time.time()
        while time.time() - start_time < timeout:
            instances = self.fusion_aws_util.list_instances(
                self.fusion_aws_util._cluster_filter(
                    cluster.id,
                    [{'Name': 'tag:couchbase-cloud-function',
                      'Values': ['fusion-accelerator']}]
                ),
                log="Fusion Accelerator"
            )
            if len(instances) == 0:
                self.log.info(
                    f"Fusion Accelerator nodes not found for cluster {cluster.id}"
                )
                return True

            now = datetime.datetime.now(datetime.timezone.utc)
            info_table = PrettyTable()
            info_table.field_names = [
                "Instance ID", "Launch Time", "Age (s)", "FusionRebalance"
            ]
            violations = []
            for inst in instances:
                inst_id = inst.get('InstanceId', 'N/A')
                launch_time = inst.get('LaunchTime')
                age_s = int((now - launch_time).total_seconds()) if launch_time else 0
                fusion_rebalance = next(
                    (t['Value'] for t in inst.get('Tags', [])
                     if t['Key'] == 'couchbase-cloud-fusion-rebalance'),
                    'N/A'
                )
                info_table.add_row([
                    inst_id,
                    launch_time.strftime('%Y-%m-%d %H:%M:%S') if launch_time else 'N/A',
                    age_s,
                    fusion_rebalance,
                ])
                if age_s > max_node_lifetime_seconds:
                    violations.append((inst_id, launch_time, age_s, fusion_rebalance))

            self.log.info(
                f"Fusion Accelerator nodes still present for cluster {cluster.id}:\n"
                f"{info_table}"
            )

            if violations:
                viol_table = PrettyTable()
                viol_table.field_names = [
                    "Instance ID", "Launch Time", "Age (s)", "FusionRebalance"
                ]
                for inst_id, launch_time, age_s, fusion_rebalance in violations:
                    viol_table.add_row([
                        inst_id,
                        launch_time.strftime('%Y-%m-%d %H:%M:%S') if launch_time else 'N/A',
                        age_s,
                        fusion_rebalance,
                    ])
                self.log.error(
                    f"Accelerator node lifetime VIOLATION on cluster {cluster.id} — "
                    f"node(s) alive >{max_node_lifetime_seconds}s:\n{viol_table}"
                )
                return False

            time.sleep(10)
        self.log.info(
            f"Fusion Accelerator nodes timeout reached. "
            f"Fusion Accelerator nodes still present for cluster {cluster.id}"
        )
        return False

    def monitor_cluster_accelerator_instances(self, cluster, rebalance_task, fusion_rebalances, timeout=None, cost_tracker=None):
        """
        Monitor cluster accelerator instances during rebalance.

        :param cluster: Cluster object
        :param rebalance_task: Rebalance task object
        :param fusion_rebalances: dict of cluster.id -> list of fusion rebalance IDs
            seen for that cluster (see monitor_fusion_guest_volumes docstring)
        :param timeout: Timeout in seconds (default: DEFAULT_TIMEOUT)
        :param cost_tracker: optional fusion_cost_monitor.AcceleratorCostTracker
            -- if given, every poll's instance list is fed to it via
            observe() as a free side effect of the polling this function
            already does, so callers can later estimate AWS burn cost from
            real observed instance lifetimes without any extra AWS calls.
        :return: True if monitoring successful, False otherwise
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT
        instances_count = 0
        start_time = time.time()
        transition_started = False
        while time.time() - start_time < timeout:
            if rebalance_task.state in ["deployment_failed",
                                  "deploymentFailed",
                                  "redeploymentFailed",
                                  "rebalance_failed",
                                  "rebalanceFailed",
                                  "scaleFailed"]:
                return False
            if rebalance_task.state == "healthy":
                return instances_count == 0
            try:
                instances = self.fusion_aws_util.list_accelerator_instances(
                    self.fusion_aws_util._cluster_filter(cluster.id),
                    log="Fusion Accelerator"
                )
                if cost_tracker is not None:
                    cost_tracker.observe(instances)
                instances_count = len(instances)
                if not transition_started:
                    if instances_count > 0:
                        self.log.info(f"Acceleration process started. Fusion Accelerator instances transitioned from 0 to {instances_count} for cluster {cluster.id}")
                        transition_started = True
                        cluster_rebalances = fusion_rebalances.setdefault(cluster.id, [])
                        for tag in instances[0].get('Tags', []):
                            if tag.get('Key') == 'couchbase-cloud-fusion-rebalance':
                                if tag.get('Value') not in cluster_rebalances:
                                    cluster_rebalances.append(tag.get('Value'))
                                    self.log.info(f"Fusion Rebalance for cluster {cluster.id}: {cluster_rebalances}")
                                    break
                                else:
                                    self.log.info(f"Fusion Rebalance already exists for cluster {cluster.id}: {tag.get('Value')}")
                                    raise Exception(f"Fusion Rebalance already exists: {tag.get('Value')}")
                    else:
                        self.log.info(f"Waiting for Fusion Accelerator instances creation for cluster {cluster.id}")
                        time.sleep(5)
                        continue
                else:
                    if instances_count == 0:
                        self.log.info(f"Acceleration/Downaload completed successfully. Fusion Accelerator instances transitioned back to 0 for cluster {cluster.id}")
                        return True
                    self.log.info(f"Waiting for Fusion Accelerator instances completion for cluster {cluster.id}")
                    time.sleep(5)
            except (ClientError, ConnectionError) as e:
                self.log.error(f"Failed to monitor Fusion Accelerator instances for cluster {cluster.id}: {e}")
                time.sleep(10)
                continue
        self.log.info(f"Acceleration/Download process timed out. Fusion Accelerator instances did not transition back to 0 for cluster {cluster.id}")
        return False

    def monitor_available_volumes_by_fusion_rebalance(self, cluster, fusion_rebalances, stop_run_event):
        """
        Monitor available volumes by fusion rebalance ID.

        :param cluster: Cluster object
        :param fusion_rebalances: dict of cluster.id -> list of fusion rebalance IDs
            (see monitor_fusion_guest_volumes docstring)
        :param stop_run_event: Threading Event to stop monitoring
        :return: True when monitoring stops
        """
        while not stop_run_event.is_set():
            table = PrettyTable()
            table.field_names = ["Serial No", "Fusion Rebalance", "Available Volumes", "Volume IDs"]
            serial_no = 1
            for rebalance in fusion_rebalances.get(cluster.id, []):
                try:
                    volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(
                        filters={
                            'couchbase-cloud-cluster-id': cluster.id,
                            'couchbase-cloud-fusion-rebalance': rebalance,
                            'State': 'available'
                        })
                except (ClientError, ConnectionError) as e:
                    self.log.error(f"Failed to list volumes for cluster {cluster.id}: {e}")
                    continue
                for volume in volumes:
                    table.add_row([serial_no, rebalance, len(volumes), volume.get('VolumeId')])
                    serial_no += 1
            if table.rowcount > 0:
                self.log.info(f"Available Volumes by Fusion Rebalance for cluster {cluster.id}:\n{table}")
            time.sleep(30)
        return True

    def check_asg_cleanup_after_rebalance(self, clusters):
        """
        Check if ASG cleanup is running for all clusters.

        :param clusters: List of cluster objects
        """
        for cluster in clusters:
            self.log.info(f"Checking if ASG cleanup thread is running for cluster {cluster.id}")
            asgs = self.fusion_aws_util.list_cluster_fusion_asg(cluster.id)
            self.log.critical(f"Fusion accelerator ASGs pending deletion for cluster {cluster.id}: {len(asgs)} ASGs")

    def scan_memcached_logs_for_errors(self, cluster, sleep_before_scan=60):
        """
        Scan memcached logs for errors on a cluster's instances.

        :param cluster: Cluster object
        :param sleep_before_scan: Sleep time before scanning (default: 60s)
        :return: True if errors were found on the cluster, False otherwise
        """
        if sleep_before_scan:
            self.log.info(f"Sleeping for {sleep_before_scan} seconds before scanning memcached logs for errors on cluster {cluster.id}")
            time.sleep(sleep_before_scan)
        self.log.info(f"Scanning memcached logs for errors on cluster {cluster.id}")
        return self.fusion_aws_util.scan_logs_for_errors_on_cluster_instances(cluster.id)

    DEFAULT_DATA_PATH = "/opt/couchbase/var/lib/couchbase"

    def resolve_data_path(self, cluster):
        """Return the server's configured data path, e.g. ``/var/cb/data`` on Capella.

        Read from ns_server (``GET /nodes/self`` -> storage.hdd[0].path) rather than
        assumed: on Capella dedicated the data path is ``/var/cb/data``, not the
        on-prem default ``/opt/couchbase/var/lib/couchbase``. Running ``df`` against
        the wrong path silently measures a different filesystem (usually /), which
        reports a plausible-looking percentage that never moves with the data.

        Falls back to DEFAULT_DATA_PATH with a warning if the node cannot be read.
        """
        try:
            status, content = ClusterRestAPI(cluster.master).node_details()
            if status and content:
                path = content["storage"]["hdd"][0]["path"]
                self.log.info(f"Resolved server data path: {path}")
                return path
            self.log.warning(f"node_details returned status={status}; "
                             f"falling back to {self.DEFAULT_DATA_PATH}")
        except Exception as e:
            self.log.warning(
                f"Could not resolve the server data path ({e}); falling back to "
                f"{self.DEFAULT_DATA_PATH}")
        return self.DEFAULT_DATA_PATH

    def get_main_volume_disk_usage_percent(self, cluster, data_path=None):
        """
        Poll each cluster instance's main persistent-data EBS/LVM volume disk
        usage percent via SSM ``df``.

        This is the mount holding the server's data path — the volume Capella's
        diskAutoScaling is expected to grow before it fills up (AV-137329: hydration
        filled this volume to 100% on every node with no resize ever attempted).

        :param cluster: Cluster object
        :param data_path: mount to measure. Resolved from ns_server when omitted;
                          pass the cached value when polling in a loop to avoid a REST
                          round trip per sample.
        :return: dict mapping instance ID -> usage percent (int), or None
                 for any instance whose check failed
        """
        from concurrent.futures import ThreadPoolExecutor, as_completed

        # _cluster_filter(cluster.id) alone matches every instance tagged with
        # this cluster ID, which includes transient fusion accelerator
        # instances (see verify_guest_volumes_attached_to_cluster) as well as
        # real couchbase server nodes. `data_path` is the KV node's
        # persistent-data mount, so this filters to couchbase-cloud-function=
        # couchbase instances only -- otherwise an accelerator's (unrelated/
        # missing) mount would pollute the returned per-instance usage map
        # and any average computed over it (same tag used by
        # FusionMonitorUtil.get_current_instance_ids for the same purpose).
        instances = self.fusion_aws_util.list_instances(
            self.fusion_aws_util._cluster_filter(
                cluster.id,
                [{'Name': 'tag:couchbase-cloud-function', 'Values': ['couchbase']}]),
            log="Couchbase Cluster Instances", suppress_log=True)

        data_path = data_path or self.resolve_data_path(cluster)
        cmd = (
            f"df -h {data_path} "
            "--output=pcent 2>/dev/null | tail -1 | tr -d '% '"
        )

        def check_instance(instance):
            instance_id = instance.get('InstanceId', 'N/A')
            try:
                result = self.fusion_aws_util.ec2.run_shell_command(instance_id, cmd)
                stdout = result.get('stdout', '').strip()
                if result.get('success') and stdout.isdigit():
                    return instance_id, int(stdout)
                self.log.warning(
                    f"Could not parse main volume disk usage on {instance_id}: "
                    f"stdout={stdout!r} stderr={result.get('stderr')}")
            except Exception as e:
                self.log.error(
                    f"Failed to check main volume disk usage on {instance_id}: {e}")
            return instance_id, None

        usage = {}
        if instances:
            with ThreadPoolExecutor(max_workers=min(len(instances), 50)) as executor:
                futures = {
                    executor.submit(check_instance, inst): inst for inst in instances
                }
                for future in as_completed(futures):
                    instance_id, pct = future.result()
                    usage[instance_id] = pct

        table = PrettyTable()
        table.field_names = ["Instance ID", "Main Volume Disk Usage %"]
        for instance_id, pct in usage.items():
            table.add_row([instance_id, pct if pct is not None else "N/A"])
        self.log.info(
            f"Main volume disk usage for cluster {cluster.id} at {data_path}:\n{table}")

        return usage

    def get_main_volume_disk_usage_bytes(self, cluster, data_path=None):
        """
        Byte-level variant of get_main_volume_disk_usage_percent.

        ``df --output=pcent`` is a whole percent (~10 GiB per step on a 1 TiB volume), too
        coarse to see a migration that copies a few GiB. This reads used/total bytes.

        :return: dict mapping instance ID -> (used_bytes, total_bytes), or None for any
                 instance whose check failed
        """
        from concurrent.futures import ThreadPoolExecutor, as_completed

        instances = self.fusion_aws_util.list_instances(
            self.fusion_aws_util._cluster_filter(
                cluster.id,
                [{'Name': 'tag:couchbase-cloud-function', 'Values': ['couchbase']}]),
            log="Couchbase Cluster Instances", suppress_log=True)

        data_path = data_path or self.resolve_data_path(cluster)
        cmd = f"df -B1 --output=used,size {data_path} 2>/dev/null | tail -1"

        def check_instance(instance):
            instance_id = instance.get('InstanceId', 'N/A')
            try:
                result = self.fusion_aws_util.ec2.run_shell_command(instance_id, cmd)
                parts = result.get('stdout', '').split()
                if (result.get('success') and len(parts) == 2
                        and all(p.isdigit() for p in parts)):
                    return instance_id, (int(parts[0]), int(parts[1]))
                self.log.warning(
                    f"Could not parse main volume disk bytes on {instance_id}: "
                    f"stdout={result.get('stdout')!r} stderr={result.get('stderr')}")
            except Exception as e:
                self.log.error(
                    f"Failed to check main volume disk bytes on {instance_id}: {e}")
            return instance_id, None

        usage = {}
        if instances:
            with ThreadPoolExecutor(max_workers=min(len(instances), 50)) as executor:
                futures = {
                    executor.submit(check_instance, inst): inst for inst in instances
                }
                for future in as_completed(futures):
                    instance_id, value = future.result()
                    usage[instance_id] = value

        gib = 1024 ** 3
        table = PrettyTable()
        table.field_names = ["Instance ID", "Main Volume Used (GiB)", "Total (GiB)"]
        for instance_id, value in usage.items():
            table.add_row([instance_id] + (
                [f"{value[0] / gib:.2f}", f"{value[1] / gib:.2f}"]
                if value else ["N/A", "N/A"]))
        self.log.info(
            f"Main volume disk bytes for cluster {cluster.id} at {data_path}:\n{table}")
        return usage

    def scan_dp_agent_logs_for_errors(self, clusters, stop_run_event, interval=300):
        """
        Background thread: periodically scan dp-agent logs for ERROR entries on all cluster instances.

        Runs until stop_run_event is set, polling every `interval` seconds.

        :param clusters: List of cluster objects
        :param stop_run_event: Threading Event to stop monitoring
        :param interval: Seconds between scans (default: 300)
        :return: True when monitoring stops
        """
        while not stop_run_event.is_set():
            for cluster in clusters:
                self.log.info(f"Scanning dp-agent logs for errors on cluster {cluster.id}")
                result = self.fusion_aws_util.scan_dp_agent_logs_for_errors_on_cluster_instances(cluster.id)
                if result:
                    self.log.critical(f"dp-agent ERROR(s) found on cluster {cluster.id}")
                else:
                    self.log.info(f"No dp-agent errors found on cluster {cluster.id}")
            stop_run_event.wait(interval)
        return True

    def verify_guest_volumes_attached_to_cluster(self, cluster):
        """
        Verify every attached EBS guest volume is attached to an instance that
        belongs to this cluster (either a KV/data node or an accelerator instance).

        Unattached ('available') volumes are ignored — they are in the teardown
        window between CBS releasing them and CP deleting them, which is valid.

        Logs a PrettyTable summary of all volumes and their attachment state.

        :param cluster: Cluster object
        :return: True if all attached volumes belong to cluster instances, False otherwise
        """
        try:
            cluster_instances = self.fusion_aws_util.list_instances(
                self.fusion_aws_util._cluster_filter(cluster.id),
                log="All Cluster Instances",
                suppress_log=True,
            )
        except Exception as e:
            self.log.error(
                f"Failed to list cluster instances for {cluster.id}: {e}"
            )
            return False

        cluster_instance_ids = {
            i.get('InstanceId') for i in cluster_instances if i.get('InstanceId')
        }

        # NOTE: 'couchbase-cloud-function: fusion-accelerator' is applied to
        # every EBS volume associated with an accelerator node -- including
        # the accelerator EC2 instance's own root/boot volume (tagged via the
        # launch template's per-resource TagSpecifications). Only the actual
        # guest volume additionally carries 'couchbase-cloud-fusion-guest-volume:
        # true' (see couchbase-cloud internal/clusters/tags/tags.go
        # FusionGuestVolumeTag()), so that tag must be included here to avoid
        # counting root/boot volumes as guest volumes.
        volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(
            filters={
                'couchbase-cloud-cluster-id': cluster.id,
                'couchbase-cloud-function': 'fusion-accelerator',
                'couchbase-cloud-fusion-guest-volume': 'true',
            }
        )

        table = PrettyTable()
        table.field_names = [
            "Volume ID", "State", "Attached Instance", "Is Cluster Instance"
        ]

        all_correct = True
        for volume in volumes:
            vol_id = volume.get('VolumeId', 'N/A')
            state = volume.get('State', 'N/A')
            attachments = volume.get('Attachments', [])

            if not attachments:
                table.add_row([vol_id, state, 'N/A (available)', 'N/A'])
                continue

            for attachment in attachments:
                instance_id = attachment.get('InstanceId', 'N/A')
                in_cluster = instance_id in cluster_instance_ids
                table.add_row([vol_id, state, instance_id, str(in_cluster)])
                if not in_cluster:
                    all_correct = False
                    self.log.error(
                        f"Volume {vol_id} is attached to instance {instance_id} "
                        f"which does NOT belong to cluster {cluster.id}"
                    )

        self.log.info(
            f"Guest volume attachment check for cluster {cluster.id}:\n{table}"
        )
        return all_correct

    def check_dp_agent_not_crashing(self, cluster, lookback_minutes=10):
        """
        Verify dp-agent is running and has not crashed on all cluster instances.

        Intended for point-in-time checks immediately after a cluster turn-on
        to confirm the dp-agent came back healthy on every node.

        Logs a PrettyTable with per-instance results (state, restart count,
        and any crash lines found in the journal since the current run started).

        :param cluster: Cluster object
        :param lookback_minutes: Journal window when service start time is
            unavailable (default 10 min)
        :return: True if dp-agent is healthy on all instances, False otherwise
        """
        self.log.info(
            f"Checking dp-agent health on all instances of cluster {cluster.id}")
        all_healthy, results = \
            self.fusion_aws_util.check_dp_agent_health_on_cluster_instances(
                cluster.id, lookback_minutes=lookback_minutes)

        table = PrettyTable()
        table.field_names = [
            "Instance ID", "Public IP", "State", "Restarts", "Healthy", "Crash Lines"
        ]
        for instance_id, public_ip, state, restarts, crash_lines, healthy in results:
            # Truncate long crash output so the table stays readable
            crash_summary = (crash_lines[:120] + '…') if len(crash_lines) > 120 else crash_lines
            table.add_row([
                instance_id, public_ip, state, restarts,
                "YES" if healthy else "NO",
                crash_summary or "—"
            ])

        level = self.log.info if all_healthy else self.log.critical
        level(
            f"dp-agent health check for cluster {cluster.id}:\n{table}"
        )
        return all_healthy

    def parse_accelerator_logs(self, clusters, fusion_rebalances, access_key, secret_key, region, session_token=None):
        """
        Parse accelerator logs for all clusters.

        :param clusters: List of cluster objects
        :param fusion_rebalances: dict of cluster.id -> list of fusion rebalance IDs
            (see monitor_fusion_guest_volumes docstring). Each cluster's OWN last
            entry is used -- previously this used a single global last-seen ID for
            every cluster in `clusters`, which downloaded the wrong cluster's logs
            whenever the batch covered more than one cluster.
        :param access_key: AWS access key
        :param secret_key: AWS secret key
        :param region: AWS region
        :param session_token: AWS session token (required when access_key/secret_key
                               are temporary assumed-role credentials)
        """
        import subprocess
        import os

        env = os.environ.copy()
        if session_token:
            env["AWS_SESSION_TOKEN"] = session_token
        else:
            env.pop("AWS_SESSION_TOKEN", None)

        for cluster in clusters:
            cluster_rebalances = fusion_rebalances.get(cluster.id)
            if not cluster_rebalances:
                self.log.info(
                    f"No fusion rebalance ID recorded for cluster {cluster.id} -- "
                    f"skipping accelerator log download"
                )
                continue
            bucket_name = f"cbc-storage-{cluster.id}"
            rebalance_id = cluster_rebalances[-1]
            log_script = os.path.join(os.path.dirname(__file__), "download_accelerator_logs.sh")
            cmd = [
                log_script,
                access_key,
                secret_key,
                region,
                bucket_name,
                rebalance_id
            ]
            try:
                result = subprocess.run(
                    cmd,
                    check=False,
                    capture_output=True,
                    text=True,
                    env=env,
                )
                self.log.info(
                    f"download_accelerator_logs.sh returned {result.returncode} for cluster {cluster.id}.\n"
                    f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
                )
            except Exception as e:
                self.log.error(f"Failed to run download_accelerator_logs.sh for cluster {cluster.id}: {e}")

    def get_current_guest_volume_ids(self, cluster) -> list:
        """
        Return the EBS Volume IDs of all current fusion guest volumes for a cluster.

        Guest volumes are tagged with couchbase-cloud-cluster-id=<cluster.id>,
        couchbase-cloud-function=fusion-accelerator, AND
        couchbase-cloud-fusion-guest-volume=true.

        Note: couchbase-cloud-function=fusion-accelerator alone is NOT sufficient
        to identify a guest volume -- it is also applied (via the accelerator's
        launch template TagSpecifications) to the accelerator EC2 instance's own
        root/boot EBS volume. Only the actual guest volume additionally carries
        couchbase-cloud-fusion-guest-volume=true (set by FusionGuestVolumeTag() in
        couchbase-cloud's internal/clusters/tags/tags.go, applied only at the
        guest-volume-creation call sites). Omitting this tag here inflates the
        count with root/boot volumes of any still-running accelerator instances,
        which then mismatches against the EBS snapshot count for a backup (only
        genuine guest volumes get snapshotted/tagged couchbase-cloud-guestvolume=true).
        Similarly, volumes already in AWS "deleting" state are excluded -- a
        volume mid-deletion at backup time won't get a fresh snapshot either,
        so counting it here would inflate the expected count against that
        same EBS snapshot count.

        :param cluster: Cluster object with .id attribute
        :return: List of volume ID strings (may be empty)
        """
        try:
            volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
                "couchbase-cloud-cluster-id": cluster.id,
                "couchbase-cloud-function": "fusion-accelerator",
                "couchbase-cloud-fusion-guest-volume": "true",
            })
            ids = [
                v.get("VolumeId")
                for v in volumes
                if v.get("VolumeId") and v.get("State") != "deleting"
            ]
            self.log.info(
                f"Current guest volumes for cluster {cluster.id}: {ids}"
            )
            return ids
        except Exception as e:
            self.log.error(f"Error listing guest volumes for cluster {cluster.id}: {e}")
            return []

    def get_in_use_guest_volume_ids(self, cluster) -> list:
        """
        Return the EBS Volume IDs of guest volumes for a cluster that are
        genuinely attached right now (AWS State == "in-use").

        Stricter than get_current_guest_volume_ids(), which only excludes
        "deleting" volumes -- this also excludes "available" (detached)
        guest volumes, e.g. stray/orphaned ones left over from an earlier
        scale-down rebalance that haven't been cleaned up yet (see
        AV-138426). Use this when you need the ground-truth set of volumes
        actually backing live data, such as the set a backup's snapshots
        should be compared against: a backup snapshots every guest-volume
        tagged EBS volume regardless of state, so an orphaned "available"
        volume still gets a snapshot even though it has nothing meaningful
        to restore -- comparing a restore's recreated volume count against
        the *in-use* count (not the raw tagged count) avoids that mismatch.

        :param cluster: Cluster object with .id attribute
        :return: List of volume ID strings (may be empty)
        """
        try:
            volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
                "couchbase-cloud-cluster-id": cluster.id,
                "couchbase-cloud-function": "fusion-accelerator",
                "couchbase-cloud-fusion-guest-volume": "true",
            })
            ids = [
                v.get("VolumeId")
                for v in volumes
                if v.get("VolumeId") and v.get("State") == "in-use"
            ]
            self.log.info(
                f"In-use guest volumes for cluster {cluster.id}: {ids}"
            )
            return ids
        except Exception as e:
            self.log.error(f"Error listing in-use guest volumes for cluster {cluster.id}: {e}")
            return []

    # EBS states in which a restored guest volume exists for this restore:
    # from creation, through attach, to detach just before it is deleted.
    RESTORED_GV_LIVE_STATES = ("creating", "available", "in-use")

    def track_restored_guest_volumes(self, cluster, exclude_ids, stop_event,
                                         created_after=None, interval: int = 5) -> dict:
        """
        Sample the cluster's guest volumes until *stop_event* is set and
        record every guest volume this restore created.

        A snapshot restore creates the guest volumes from the backup's
        snapshots when the restored nodes register, and the restore job's
        own post-step tears them down again as soon as Couchbase Server
        reports their background migration complete. By the time the
        restore job reports complete they are often already gone, and if
        they drain at different times they may never all exist together.
        So besides the peak seen at one time, this keeps the distinct set of
        restored volumes seen at any sample ("seen_ids"), which is what the
        caller should assert on. A volume counts from "creating" until it
        starts "deleting".

        Volumes that do not belong to this restore are never counted:
        anything in *exclude_ids* (the guest volumes on the cluster before
        the restore was triggered) and, when *created_after* is given, any
        volume created before that time.

        :param cluster: Cluster object with .id attribute
        :param exclude_ids: guest-volume IDs present before the restore
        :param stop_event: threading.Event; sampling stops once it is set
            (one final sample is taken after it is set)
        :param created_after: timezone-aware datetime; volumes created
            earlier are ignored
        :param interval: seconds between samples
        :return: dict with "peak" (int), "peak_ids" (volume IDs at the peak
            sample), "seen_ids" (every restored volume ID seen at any
            sample), "snapshot_by_volume" (restored volume ID -> the EBS
            snapshot it was created from), "first_seen" (volume ID -> ISO
            time first seen) and "samples" (int)
        """
        excluded = set(exclude_ids or [])
        result = {"peak": 0, "peak_ids": [], "seen_ids": [],
                  "snapshot_by_volume": {}, "first_seen": {}, "samples": 0}

        def sample():
            try:
                volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
                    "couchbase-cloud-cluster-id": cluster.id,
                    "couchbase-cloud-function": "fusion-accelerator",
                    "couchbase-cloud-fusion-guest-volume": "true",
                })
            except Exception as e:
                self.log.warning(
                    f"Restored guest-volume sample failed for cluster {cluster.id}: {e}"
                )
                return
            now = datetime.datetime.now(datetime.timezone.utc).isoformat()
            live = []
            for v in volumes:
                vol_id = v.get("VolumeId")
                if not vol_id or vol_id in excluded \
                        or v.get("State") not in self.RESTORED_GV_LIVE_STATES:
                    continue
                create_time = v.get("CreateTime")
                if created_after is not None and create_time is not None \
                        and create_time < created_after:
                    continue
                live.append(vol_id)
                if v.get("SnapshotId"):
                    result["snapshot_by_volume"][vol_id] = v["SnapshotId"]
                if vol_id not in result["first_seen"]:
                    result["first_seen"][vol_id] = now
                    self.log.info(
                        f"Restored guest volume {vol_id} seen on cluster {cluster.id} "
                        f"(state={v.get('State')}, snapshot={v.get('SnapshotId')}); "
                        f"{len(result['first_seen'])} distinct so far"
                    )
            result["samples"] += 1
            if len(live) > result["peak"]:
                result["peak"] = len(live)
                result["peak_ids"] = sorted(live)

        while not stop_event.is_set():
            sample()
            stop_event.wait(interval)
        sample()

        result["seen_ids"] = sorted(result["first_seen"])
        self.log.info(
            f"Restored guest-volume tracking on cluster {cluster.id} finished after "
            f"{result['samples']} sample(s): distinct seen={len(result['seen_ids'])}, "
            f"peak at one time={result['peak']}"
        )
        return result

    def get_guest_volume_snapshot_sources(self, cluster, backup_id: str) -> dict:
        """
        Map each guest-volume EBS snapshot of *backup_id* on *cluster* to the
        guest volume it was taken from.

        Used to tie a restored guest volume (created from one of these
        snapshots) back to the source cluster's guest volume.

        :param cluster: source cluster (Cluster object with .id attribute)
        :param backup_id: Backup ID from the completed backup
        :return: dict of snapshot ID -> source volume ID (empty on error)
        """
        filters = [
            {"Name": "tag:couchbase-cloud-guestvolume", "Values": ["true"]},
            {"Name": "tag:couchbase-cloud-backup-id", "Values": [backup_id]},
            {"Name": "tag:couchbase-cloud-cluster-id", "Values": [cluster.id]},
        ]
        snapshots = self.fusion_aws_util.ec2.list_snapshots_by_tags(filters)
        sources = {
            s["SnapshotId"]: s.get("VolumeId")
            for s in snapshots if s.get("SnapshotId")
        }
        self.log.info(
            f"Guest-volume snapshot sources for backup {backup_id} on cluster "
            f"{cluster.id}: {sources}"
        )
        return sources

    def count_guest_volume_snapshots_for_backup(self, cluster, backup_id: str) -> int:
        """
        Return the count of guest-volume EBS snapshots tagged for *backup_id*
        on *cluster*.

        Lightweight counterpart to verify_guest_volume_snapshots_for_backup()
        for callers that just need a count to compare against (e.g. an
        in-use guest-volume count captured at backup-trigger time), not a
        strict coverage assertion.

        :param cluster: Cluster object with .id attribute
        :param backup_id: Backup ID from the completed backup
        :return: Number of matching snapshots (0 if none / on error)
        """
        filters = [
            {"Name": "tag:couchbase-cloud-guestvolume", "Values": ["true"]},
            {"Name": "tag:couchbase-cloud-backup-id", "Values": [backup_id]},
            {"Name": "tag:couchbase-cloud-cluster-id", "Values": [cluster.id]},
        ]
        snapshots = self.fusion_aws_util.ec2.list_snapshots_by_tags(filters)
        self.log.info(
            f"{len(snapshots)} guest-volume snapshot(s) found for backup "
            f"{backup_id} on cluster {cluster.id}"
        )
        return len(snapshots)

    def get_guest_volume_counts_by_attached_instance(self, cluster) -> dict:
        """
        Snapshot the current EBS guest volumes for a cluster and group the
        count by the EC2 instance they are attached to right now.

        A guest volume's attached instance changes over its lifecycle: it
        starts attached to a fusion accelerator instance during the S3
        download/hydration phase, then gets detached and reattached to the
        target couchbase server (KV) node during the volume-transfer phase
        (see couchbase-cloud internal/clusters/fusion/ACCELERATION.md).
        The `maxSlots` cap (default 22, see internal/clusters/fusion/
        accelerator/accelerator.go) is a per-KV-host limit, so it's only
        meaningfully checked against the instance a volume ends up on after
        transfer, not against the transient accelerator it started on.

        Uses the same tag filter as get_current_guest_volume_ids (both
        couchbase-cloud-function=fusion-accelerator AND
        couchbase-cloud-fusion-guest-volume=true are required -- the latter
        excludes the accelerator instance's own root/boot volume).

        :param cluster: Cluster object with .id attribute
        :return: dict of {instance_id: guest_volume_count}; volumes not yet
            attached to any instance are bucketed under 'unattached'
        """
        counts = {}
        try:
            volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
                "couchbase-cloud-cluster-id": cluster.id,
                "couchbase-cloud-function": "fusion-accelerator",
                "couchbase-cloud-fusion-guest-volume": "true",
            })
        except Exception as e:
            self.log.error(f"Error listing guest volumes for cluster {cluster.id}: {e}")
            return counts

        for volume in volumes:
            attachments = volume.get("Attachments") or []
            instance_id = attachments[0].get("InstanceId") if attachments else "unattached"
            counts[instance_id] = counts.get(instance_id, 0) + 1
        return counts

    def track_peak_guest_volumes_per_instance(self, cluster, stop_run_event,
                                              peak_counts: dict, poll_interval=15):
        """
        Background poller: repeatedly samples guest-volume counts per
        attached instance for `cluster` and records the highest count seen
        per instance into `peak_counts` (mutated in place), until
        `stop_run_event` is set.

        Intended to run for the duration of a rebalance (or a whole scaling
        loop) alongside a min_split_size/max_slots fusion config override, so
        the test can assert afterwards that a couchbase server node actually
        reached the expected number of guest-volume slots once volumes were
        transferred to it (see get_guest_volume_counts_by_attached_instance
        for the accelerator -> KV-node attachment lifecycle).

        The maxSlots cap is a per-KV-host limit, so on every sample only
        instances currently tagged couchbase-cloud-function=couchbase (real
        KV nodes) are tracked in `peak_counts` -- counts for any instance
        still a fusion accelerator (transient infra used only during the
        S3 download/hydration phase) are dropped.

        :param cluster: Cluster object
        :param stop_run_event: threading.Event signalling when to stop polling
        :param peak_counts: dict to mutate in place -> {instance_id: max_count_seen}
        :param poll_interval: seconds between samples (default 15)
        """
        while not stop_run_event.is_set():
            try:
                counts = self.get_guest_volume_counts_by_attached_instance(cluster)
                # Positively identify real couchbase server (KV) instances --
                # same tag FusionMonitorUtil.get_current_instance_ids() uses --
                # rather than fetching accelerator instances and excluding
                # them, so a volume still (or currently) attached to a
                # transient accelerator never pollutes the KV-node peak-count.
                couchbase_instance_ids = {
                    instance.get('InstanceId')
                    for instance in self.fusion_aws_util.list_instances(
                        self.fusion_aws_util._cluster_filter(
                            cluster.id,
                            [{'Name': 'tag:couchbase-cloud-function', 'Values': ['couchbase']}]),
                        log="Couchbase Cluster Instances", suppress_log=True,
                    )
                }
                for instance_id, count in counts.items():
                    if instance_id not in couchbase_instance_ids:
                        continue
                    if count > peak_counts.get(instance_id, 0):
                        peak_counts[instance_id] = count
                        self.log.info(
                            f"New peak guest-volume slot count for cluster {cluster.id}, "
                            f"couchbase server instance {instance_id}: {count}")
            except (ClientError, ConnectionError) as e:
                self.log.warning(f"track_peak_guest_volumes_per_instance polling error for cluster {cluster.id}: {e}")
            stop_run_event.wait(poll_interval)

    # ------------------------------------------------------------------
    # Single-ASG worker pool observation
    # ------------------------------------------------------------------
    # couchbase-cloud feature/AV-142561_single_asg: one ASG per plan/AZ, one CP
    # DB "fusion accelerator node" document per guest volume (shard). Each
    # accelerator loops acquire -> attach/download/detach -> complete until the
    # CP answers 410 Gone, then shuts itself down (decrementing the ASG's
    # DesiredCapacity). Work is zone-scoped. The node documents are deleted at
    # teardown, so they have to be sampled while the rebalance is running.

    FUSION_NODE_DOC_TYPE = "dataplane.fusion_accelerator_nodes"
    CP_DB_BUCKET = "default"

    @staticmethod
    def new_worker_pool_record():
        """Return an empty record for track_worker_pool_fleet() to fill in."""
        return {
            # instance_id -> {"asg", "type", "first_seen", "last_state"}
            "instances": {},
            # asg_name -> highest InService count seen after "cap_applied_at"
            "max_in_service": {},
            # asg_name -> highest Pending+InService count seen after "cap_applied_at"
            "max_live": {},
            # asg_name -> list of distinct DesiredCapacity values, in order
            "desired_history": {},
            # guest volume id -> {"node_id", "zone", "attached_to": set(instance ids)}
            "guest_volumes": {},
            # CP DB node doc id -> latest doc seen (status, config.compute.id, ...)
            "nodes": {},
            # epoch seconds after which the per-ASG maxima are recorded; set by
            # the test once it has capped the ASGs
            "cap_applied_at": None,
            # rebalance plan UUIDs under test; set by the test once the ASGs
            # appear. Guest volumes and node docs of other plans (e.g. an
            # earlier rebalance still in background migration) are ignored.
            "plan_uuids": set(),
            "cp_db_errors": 0,
        }

    def get_fusion_accelerator_node_docs(self, cp_db_util, cluster_id, plan_uuid=None,
                                         namespace=None):
        """
        Read the CP DB fusion accelerator node documents (one per guest volume)
        for a cluster, optionally for a single plan.

        :param cp_db_util: Connected KubectlCPDBUtil
        :param cluster_id: Cluster id
        :param plan_uuid: Optional rebalance plan UUID
        :param namespace: Optional k8s namespace of the CP DB
        :return: List of {"docId", "status", "computeId", "computeType", "zone",
                 "host", "shardNo", "planUUID", "diskId", "registeredAt",
                 "downloadCompletedAt"}
        """
        statement = (
            f"SELECT META(n).id AS docId, n.status, n.config.compute.id AS computeId, "
            f"n.config.compute.type AS computeType, n.config.zone AS zone, n.host, "
            f"n.shardNo, n.planUUID, n.config.disk.id AS diskId, n.registeredAt, "
            f"n.downloadCompletedAt "
            f"FROM `{self.CP_DB_BUCKET}` n "
            f"WHERE n.`_type` = '{self.FUSION_NODE_DOC_TYPE}' "
            f"AND n.clusterId = '{cluster_id}'")
        if plan_uuid:
            statement += f" AND n.planUUID = '{plan_uuid}'"
        return cp_db_util.run_n1ql_query(statement, namespace=namespace)

    def _sample_worker_pool_fleet(self, cluster, record, cp_db_util=None,
                                  cp_namespace=None):
        """One sample of ASGs, accelerator instances, guest volumes and node docs."""
        now = time.time()
        capped = record["cap_applied_at"] is not None and now >= record["cap_applied_at"]
        for asg in self.fusion_aws_util.list_cluster_fusion_asg(cluster.id):
            name = asg["AutoScalingGroupName"]
            history = record["desired_history"].setdefault(name, [])
            desired = asg.get("DesiredCapacity")
            if not history or history[-1] != desired:
                history.append(desired)
            in_service = 0
            live = 0
            for inst in asg.get("Instances", []):
                iid = inst.get("InstanceId")
                state = inst.get("LifecycleState", "")
                entry = record["instances"].setdefault(iid, {
                    "asg": name, "type": inst.get("InstanceType"),
                    "first_seen": now, "last_state": state})
                entry["last_state"] = state
                if state == "InService":
                    in_service += 1
                if state.startswith("Pending") or state == "InService":
                    live += 1
            if capped:
                record["max_in_service"][name] = max(
                    record["max_in_service"].get(name, 0), in_service)
                record["max_live"][name] = max(record["max_live"].get(name, 0), live)

        volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
            "couchbase-cloud-cluster-id": cluster.id,
            "couchbase-cloud-function": "fusion-accelerator",
            "couchbase-cloud-fusion-guest-volume": "true",
        })
        for vol in volumes:
            vid = vol.get("VolumeId")
            tags = {t.get("Key"): t.get("Value") for t in vol.get("Tags", [])}
            entry = record["guest_volumes"].setdefault(vid, {
                "node_id": tags.get("couchbase-cloud-node-id"),
                "zone": vol.get("AvailabilityZone"),
                "attached_to": set()})
            for att in vol.get("Attachments") or []:
                if att.get("InstanceId"):
                    entry["attached_to"].add(att["InstanceId"])

        if cp_db_util is not None:
            try:
                for doc in self.get_fusion_accelerator_node_docs(
                        cp_db_util, cluster.id, namespace=cp_namespace):
                    record["nodes"][doc.get("docId")] = doc
            except Exception as e:
                record["cp_db_errors"] += 1
                self.log.warning(f"CP DB node-doc sample failed for cluster {cluster.id}: {e}")

    def track_worker_pool_fleet(self, cluster, stop_run_event, record, cp_db_util=None,
                                cp_namespace=None, poll_interval=5, cp_db_every=6):
        """
        Background poller for the single-ASG worker pool. Fills *record* (from
        new_worker_pool_record()) until *stop_run_event* is set:

        * every instance ever seen in a fusion ASG, with its ASG and type
        * per ASG, the highest InService / Pending+InService counts seen after
          record["cap_applied_at"], and the DesiredCapacity history
        * every guest volume seen and every instance it was ever attached to
          (EC2 keeps no attachment history, so this is the AWS-side proof of
          which accelerator downloaded which volume)
        * if *cp_db_util* is given, every CP DB accelerator node document every
          *cp_db_every* polls (the documents are deleted at teardown)

        :param cluster: Cluster object
        :param stop_run_event: threading.Event that ends the loop
        :param record: dict from new_worker_pool_record(), mutated in place
        :param cp_db_util: Optional connected KubectlCPDBUtil
        :param cp_namespace: Optional CP DB namespace
        :param poll_interval: Seconds between AWS samples
        :param cp_db_every: Sample the CP DB every N AWS samples
        """
        iteration = 0
        while not stop_run_event.is_set():
            try:
                self._sample_worker_pool_fleet(
                    cluster, record,
                    cp_db_util=cp_db_util if iteration % cp_db_every == 0 else None,
                    cp_namespace=cp_namespace)
            except (ClientError, ConnectionError) as e:
                self.log.warning(f"track_worker_pool_fleet polling error for cluster {cluster.id}: {e}")
            except Exception as e:
                self.log.warning(f"track_worker_pool_fleet unexpected error for cluster {cluster.id}: {e}")
            iteration += 1
            stop_run_event.wait(poll_interval)
        # Final sample so the last node-doc state is captured if still present
        try:
            self._sample_worker_pool_fleet(cluster, record, cp_db_util=cp_db_util,
                                           cp_namespace=cp_namespace)
        except Exception as e:
            self.log.warning(f"Final worker-pool sample failed for cluster {cluster.id}: {e}")

    def summarize_worker_pool_fleet(self, cluster, record, workers_by_asg):
        """
        Log the worker-pool record and derive the facts the test asserts on.

        A volume is attributed to an instance either because EC2 showed it
        attached to that accelerator (guest volume tag couchbase-cloud-node-id
        is the CP DB node doc id) or because the CP DB node doc carried that
        instance as config.compute.id. The two sources are joined on the node
        doc id, so a short attachment the poller missed is still covered by the
        CP DB and vice versa.

        :param cluster: Cluster object
        :param record: dict filled by track_worker_pool_fleet()
        :param workers_by_asg: {asg_name: set(instance ids)} -- the k workers
            per ASG that were InService when the cap took effect
        :return: {
            "nodes_by_instance": {iid: set(node ids)},
            "covered_nodes_by_asg": {asg: set(node ids handled by its workers)},
            "nodes_by_non_worker": {node_id: set(iids)} (non-worker accelerators
                that attached the volume or claimed the node),
            "unattributed_nodes": [node ids no accelerator was seen handling],
            "all_node_ids": set(node ids from guest volumes and CP DB),
            "nodes_not_complete": {doc_id: last status seen},
          }
        """
        worker_to_asg = {iid: asg for asg, ids in workers_by_asg.items() for iid in ids}
        accelerator_ids = set(record["instances"])
        plans = record.get("plan_uuids") or set()

        def in_plan(node_id):
            # node doc id: <cluster>:<operational node>:<plan uuid>:<shard>
            parts = (node_id or "").split(":")
            return not plans or (len(parts) == 4 and parts[2] in plans)

        nodes_by_instance = {}
        all_node_ids = set()

        vol_table = PrettyTable()
        vol_table.field_names = ["Guest Volume", "Zone", "Node ID", "Accelerator(s)"]
        for vid, info in sorted(record["guest_volumes"].items()):
            node_id = info["node_id"] or vid
            if not in_plan(info["node_id"]):
                continue
            all_node_ids.add(node_id)
            accels = sorted(i for i in info["attached_to"] if i in accelerator_ids)
            vol_table.add_row([vid, info["zone"], node_id, ", ".join(accels) or "-"])
            for iid in accels:
                nodes_by_instance.setdefault(iid, set()).add(node_id)

        not_complete = {}
        node_table = PrettyTable()
        node_table.field_names = ["Node Doc", "Zone", "Status", "Compute ID", "Compute Type"]
        for doc_id, doc in sorted(record["nodes"].items()):
            if not in_plan(doc_id):
                continue
            all_node_ids.add(doc_id)
            compute_id = doc.get("computeId") or ""
            node_table.add_row([doc_id, doc.get("zone"), doc.get("status"), compute_id,
                                doc.get("computeType")])
            if compute_id:
                nodes_by_instance.setdefault(compute_id, set()).add(doc_id)
            if doc.get("status") not in ("complete", "tearingDown"):
                not_complete[doc_id] = doc.get("status")

        covered_by_asg = {asg: set() for asg in workers_by_asg}
        by_non_worker = {}
        for iid, node_ids in nodes_by_instance.items():
            asg = worker_to_asg.get(iid)
            if asg:
                covered_by_asg[asg] |= node_ids
            else:
                for node_id in node_ids:
                    by_non_worker.setdefault(node_id, set()).add(iid)
        handled = set().union(*nodes_by_instance.values()) if nodes_by_instance else set()
        unattributed = sorted(all_node_ids - handled)

        inst_table = PrettyTable()
        inst_table.field_names = ["Instance", "ASG", "Type", "Worker", "Last State",
                                  "Nodes handled"]
        for iid, info in sorted(record["instances"].items()):
            inst_table.add_row([iid, info["asg"], info["type"], iid in worker_to_asg,
                                info["last_state"], len(nodes_by_instance.get(iid, ()))])

        asg_table = PrettyTable()
        asg_table.field_names = ["ASG", "Desired history", "Max InService (capped)",
                                 "Max Pending+InService (capped)", "Workers",
                                 "Nodes covered by workers"]
        for name, hist in record["desired_history"].items():
            asg_table.add_row([name, hist, record["max_in_service"].get(name, "-"),
                               record["max_live"].get(name, "-"),
                               len(workers_by_asg.get(name, ())),
                               len(covered_by_asg.get(name, ()))])

        self.log.info(
            f"Worker-pool summary for cluster {cluster.id}\n"
            f"ASGs:\n{asg_table}\nAccelerator instances:\n{inst_table}\n"
            f"Guest volumes:\n{vol_table}\nCP DB accelerator nodes "
            f"({len(record['nodes'])} seen, {record['cp_db_errors']} sample errors):\n"
            f"{node_table}")
        return {
            "nodes_by_instance": nodes_by_instance,
            "covered_nodes_by_asg": covered_by_asg,
            "nodes_by_non_worker": by_non_worker,
            "unattributed_nodes": unattributed,
            "all_node_ids": all_node_ids,
            "nodes_not_complete": not_complete,
        }

    def wait_for_fusion_infra_teardown(self, cluster, timeout=None, poll_interval=15,
                                       include_guest_volumes=True):
        """
        Wait until a cluster has no fusion accelerator instances (by tag, any
        IOPS), no fusion ASGs and, unless include_guest_volumes=False, no guest
        volumes.

        :param cluster: Cluster object
        :param timeout: Seconds (default EBS_CLEANUP_TIMEOUT)
        :param poll_interval: Seconds between polls
        :param include_guest_volumes: Also wait for the guest volumes to go.
            Their deletion follows background migration and can take hours;
            when False they are only counted (reported, not waited for)
        :return: (bool, {"accelerators": n, "asgs": n, "guest_volumes": n})
        """
        timeout = timeout or self.EBS_CLEANUP_TIMEOUT
        deadline = time.time() + timeout
        counts = {}
        while True:
            instances = self.fusion_aws_util.list_instances(
                self.fusion_aws_util._cluster_filter(
                    cluster.id,
                    [{'Name': 'tag:couchbase-cloud-function', 'Values': ['fusion-accelerator']}]),
                log="Fusion Accelerator", suppress_log=True)
            instances = [i for i in instances
                         if i.get('State', {}).get('Name') not in ('terminated', 'shutting-down')]
            counts = {
                "accelerators": len(instances),
                "asgs": len(self.fusion_aws_util.list_cluster_fusion_asg(cluster.id)),
                "guest_volumes": len(self.get_current_guest_volume_ids(cluster)),
            }
            self.log.info(f"Fusion infra left on cluster {cluster.id}: {counts}")
            waited_for = {k: v for k, v in counts.items()
                          if include_guest_volumes or k != "guest_volumes"}
            if not any(waited_for.values()):
                return True, counts
            if time.time() >= deadline:
                return False, counts
            time.sleep(poll_interval)

    def verify_old_guest_volumes_deleted(
        self, cluster, pre_restore_volume_ids: list, timeout: int = 600
    ) -> bool:
        """
        Verify that guest volumes that existed before a restore are gone.

        After restore + subsequent fusion rebalance the control plane should
        detach and delete the pre-restore guest volumes.  This polls until all
        of them disappear or the timeout expires.

        :param cluster: Cluster object
        :param pre_restore_volume_ids: Volume IDs captured before the restore
        :param timeout: Max seconds to wait
        :return: True once all pre-restore volumes are no longer tagged to this cluster
        """
        if not pre_restore_volume_ids:
            self.log.info(
                f"No pre-restore guest volumes to verify for cluster {cluster.id}"
            )
            return True

        target_ids = set(pre_restore_volume_ids)
        self.log.info(
            f"Waiting for {len(target_ids)} pre-restore guest volumes to be "
            f"deleted on cluster {cluster.id}: {target_ids}"
        )
        deadline = time.time() + timeout
        while time.time() < deadline:
            current_ids = set(self.get_current_guest_volume_ids(cluster))
            still_present = target_ids & current_ids
            if not still_present:
                self.log.info(
                    f"All pre-restore guest volumes deleted for cluster {cluster.id}"
                )
                return True
            self.log.info(
                f"Still waiting — pre-restore volumes still present on {cluster.id}: "
                f"{still_present}"
            )
            time.sleep(30)

        remaining = target_ids & set(self.get_current_guest_volume_ids(cluster))
        self.log.error(
            f"Timed out ({timeout}s): pre-restore volumes still present on "
            f"{cluster.id}: {remaining}"
        )
        return False

    def verify_guest_volume_snapshots_for_backup(self, cluster, backup_id: str,
                                                  guest_volume_ids=None, num_snapshots: int = None,
                                                  allow_extra: bool = False) -> bool:
        """
        Verify EBS guest volume snapshots exist for a completed backup.

        The backup process creates EBS snapshots tagged with:
          - couchbase-cloud-guestvolume: "true"  (identifies fusion guest volume snapshots)
          - couchbase-cloud-backup-id: <backup_id>
          - couchbase-cloud-cluster-id: <cluster_id>

        :param cluster: Cluster object with .id attribute
        :param backup_id: Backup ID from the completed backup
        :param guest_volume_ids: expected guest-volume EBS IDs this backup should have
            snapshotted. When given, a count mismatch also logs the exact set difference
            (which expected volumes have no snapshot, which snapshots don't map to an
            expected volume) via each snapshot's own VolumeId field -- not just the two
            raw counts.
        :param num_snapshots: expected snapshot count. Derived from len(guest_volume_ids)
            when not given; kept as a separate param for callers that only have a count,
            not the actual volume IDs, though passing guest_volume_ids is preferred since
            it enables the detailed mismatch dump above.
        :param allow_extra: when True, a snapshot count that's higher than expected is not
            a failure as long as every id in guest_volume_ids has a snapshot (no coverage
            gap) -- only a MISSING snapshot for an expected volume fails. Requires
            guest_volume_ids (can't determine "missing" from a bare count). Use this for
            callers where the expected set is captured slightly before the backup actually
            runs and more volumes may legitimately appear in the meantime -- extra coverage
            isn't a correctness problem, only a gap is.
        :return: True if at least one guest volume snapshot found with a completed state
        """
        if num_snapshots is None:
            if guest_volume_ids is None:
                raise ValueError(
                    "verify_guest_volume_snapshots_for_backup requires guest_volume_ids "
                    "or num_snapshots"
                )
            num_snapshots = len(guest_volume_ids)

        if allow_extra and guest_volume_ids is None:
            raise ValueError(
                "allow_extra requires guest_volume_ids -- otherwise there's no expected "
                "set to check for missing coverage against"
            )

        filters = [
            {"Name": "tag:couchbase-cloud-guestvolume", "Values": ["true"]},
            {"Name": "tag:couchbase-cloud-backup-id", "Values": [backup_id]},
            {"Name": "tag:couchbase-cloud-cluster-id", "Values": [cluster.id]},
        ]
        snapshots = self.fusion_aws_util.ec2.list_snapshots_by_tags(filters)

        table = PrettyTable()
        table.field_names = ["Snapshot ID", "Source Volume ID", "State", "Volume Size (GiB)", "Progress", "Start Time"]
        for snap in snapshots:
            start = snap.get("StartTime")
            table.add_row([
                snap.get("SnapshotId"),
                snap.get("VolumeId"),
                snap.get("State"),
                snap.get("VolumeSize"),
                snap.get("Progress"),
                start.strftime("%Y-%m-%d %H:%M:%S") if start else "N/A",
            ])
        self.log.info(f"Guest volume snapshots for backup {backup_id} on cluster {cluster.id}:\n{table}")

        if len(snapshots) != num_snapshots:
            delta = len(snapshots) - num_snapshots
            self.log.error(
                f"Mismatch in number of guest volume snapshots for backup {backup_id} "
                f"on cluster {cluster.id}: expected {num_snapshots}, found {len(snapshots)} "
                f"(delta {delta:+d})"
            )
            missing = None
            if guest_volume_ids is not None:
                expected_ids = set(guest_volume_ids)
                snapshot_volume_ids = {s.get("VolumeId") for s in snapshots if s.get("VolumeId")}
                missing = expected_ids - snapshot_volume_ids
                extra = snapshot_volume_ids - expected_ids
                self.log.error(
                    f"Expected guest volume(s) ({len(expected_ids)}): {sorted(expected_ids)}"
                )
                self.log.error(
                    f"Snapshotted volume(s) ({len(snapshot_volume_ids)}): {sorted(snapshot_volume_ids)}"
                )
                if missing:
                    self.log.error(
                        f"Expected volume(s) with NO snapshot found ({len(missing)}): {sorted(missing)}"
                    )
                if extra:
                    self.log.error(
                        f"Snapshot(s) found for volume(s) NOT in the expected set "
                        f"({len(extra)}): {sorted(extra)}"
                    )
            if allow_extra and not missing:
                self.log.info(
                    f"allow_extra=True and every expected guest volume has a snapshot -- "
                    f"treating the extra snapshot(s) as additional coverage, not a failure"
                )
            else:
                return False

        completed = [s for s in snapshots if s.get("State") == "completed"]
        self.log.info(
            f"Snapshot summary for backup {backup_id}: "
            f"{len(snapshots)} total, {len(completed)} completed"
        )
        return True

    def monitor_full_cluster_teardown(self, cluster_id, resources, timeout=600,
                                      destroy_thread=None, destroy_wait_timeout=1800):
        """
        Poll AWS until every resource the CP creates for a fusion cluster is
        gone, then return a list of human-readable failure strings (empty
        list == fully clean).

        Checked resources:
          - ALL EBS volumes tagged to the cluster (couchbase-cloud-cluster-id
            only, no function filter) -- covers CBS/KV node data/root
            volumes, accelerator root/boot volumes, and guest volumes alike.
          - Fusion guest volumes specifically (couchbase-cloud-function=
            fusion-accelerator AND couchbase-cloud-fusion-guest-volume=true)
            -- reported separately from the broad check above so a failure
            message can distinguish "some cluster volume didn't clean up"
            from "a fusion guest volume specifically didn't clean up". Not
            just a subset check of the broad list: the two use different tag
            filters, so an untagged/mistagged guest volume would surface
            here even if the broad check happened to look clean.
          - Fusion Auto Scaling Groups
          - Fusion accelerator EC2 instances
          - All cluster EC2 nodes (CBS/KV) in a non-terminated state
          - Fusion S3 log-store bucket (if resources['s3_bucket_name'] set)
          - Accelerator IAM instance profile (if resources['iam_profile_name'] set)

        Volumes already in AWS's own "deleting" state, and ASGs AWS is
        already mid-deleting (describe_auto_scaling_groups only populates
        Status while a DeleteAutoScalingGroup is in progress), are excluded
        from every count above -- AWS is already actively tearing them down,
        so counting them as a leftover/leaked resource would just be
        measuring AWS's own deletion latency rather than a real CP cleanup
        gap. EC2 instances don't need the same treatment: list_instances
        already filters to State.Name == 'running' only.

        This is monitoring/verification logic only -- it returns data, it
        never asserts. Callers (test layer) decide how to fail the test.

        If destroy_thread is given, resource cleanup is observed starting
        immediately (concurrently with the destroy call, same as before) --
        but the `timeout` countdown that determines pass/fail only starts
        once destroy_thread is confirmed no longer alive, bounded by
        destroy_wait_timeout while waiting for that. This keeps "start
        watching resources at the same time as destroy" while ensuring the
        cleanup-timeout budget measures actual post-destroy AWS lag, not
        however long the destroy call itself happened to take (on Jenkins
        build 16458, destroy took ~13.4 minutes -- longer than the then-600s
        cleanup timeout -- so the final failure snapshot was taken while the
        cluster was still legitimately being destroyed, not after).
        Without destroy_thread, the timeout starts immediately (old
        behaviour, e.g. for callers with no async destroy to wait on).

        :param cluster_id: Cluster identifier the resources belong to
        :param resources: dict with optional 's3_bucket_name' and
            'iam_profile_name' keys -- see
            FusionClusterDestroyTest._capture_pre_destroy_resources()
        :param timeout: Max seconds to poll for full cleanup, counted from
            the point destroy is confirmed done, before taking a final
            point-in-time snapshot for the failure report
        :param destroy_thread: optional threading.Thread running
            CapellaUtils.destroy_cluster -- if given, gates when the
            `timeout` countdown starts (see above)
        :param destroy_wait_timeout: max seconds to wait for destroy_thread
            to finish before starting the cleanup check anyway
        :return: list of failure description strings (empty == fully clean)
        """
        s3_bucket_name = resources.get("s3_bucket_name")
        iam_profile_name = resources.get("iam_profile_name")
        acc_filter = self.fusion_aws_util._cluster_filter(
            cluster_id,
            [{'Name': 'tag:couchbase-cloud-function', 'Values': ['fusion-accelerator']}])
        all_nodes_filter = self.fusion_aws_util._cluster_filter(cluster_id)

        _IN_DELETION_VOLUME_STATES = ("deleting", "deleted")

        def _all_cluster_volumes():
            volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
                "couchbase-cloud-cluster-id": cluster_id,
            })
            return [v for v in volumes
                    if v.get("State") not in _IN_DELETION_VOLUME_STATES]

        def _guest_volumes():
            volumes = self.fusion_aws_util.ec2.list_volumes_by_cluster_id(filters={
                "couchbase-cloud-cluster-id": cluster_id,
                "couchbase-cloud-function": "fusion-accelerator",
                "couchbase-cloud-fusion-guest-volume": "true",
            })
            return [v for v in volumes
                    if v.get("State") not in _IN_DELETION_VOLUME_STATES]

        def _cluster_asgs():
            asgs = self.fusion_aws_util.list_cluster_fusion_asg(cluster_id)
            # 'Status' is only populated by describe_auto_scaling_groups
            # while a DeleteAutoScalingGroup call is in progress -- its
            # presence means AWS is already tearing this ASG down.
            return [a for a in asgs if not a.get("Status")]

        def _running_nodes():
            all_nodes = self.fusion_aws_util.list_instances(
                all_nodes_filter, log="ClusterNodeCheck", suppress_log=True)
            return [
                n for n in all_nodes
                if n.get("State", {}).get("Name") not in ("terminated", "shutting-down")
            ]

        def _s3_bucket_exists():
            try:
                self.fusion_aws_util.s3.s3_client.head_bucket(Bucket=s3_bucket_name)
                return True
            except Exception:
                return False

        if destroy_thread is not None:
            wait_deadline = time.time() + destroy_wait_timeout
            while destroy_thread.is_alive() and time.time() < wait_deadline:
                self.log.info(
                    f"Destroy still in progress for cluster {cluster_id} — "
                    f"{len(_all_cluster_volumes())} cluster EBS vols "
                    f"({len(_guest_volumes())} guest vols), "
                    f"{len(_cluster_asgs())} ASGs, "
                    f"{len(self.fusion_aws_util.list_accelerator_instances(acc_filter, log='DestroyInProgress'))} "
                    f"acc instances, {len(_running_nodes())} cluster nodes "
                    f"(not yet counted against the {timeout}s cleanup timeout)")
                time.sleep(15)
            if destroy_thread.is_alive():
                self.log.warning(
                    f"destroy_thread for cluster {cluster_id} still alive "
                    f"after {destroy_wait_timeout}s — starting the "
                    f"post-destroy cleanup check anyway")

        deadline = time.time() + timeout
        while time.time() < deadline:
            all_volumes = _all_cluster_volumes()
            guest_volumes = _guest_volumes()
            asgs = _cluster_asgs()
            acc_instances = self.fusion_aws_util.list_accelerator_instances(
                acc_filter, log="DestroyCleanup")
            running_nodes = _running_nodes()
            if not all_volumes and not guest_volumes and not asgs \
                    and not acc_instances and not running_nodes:
                self.log.info(
                    f"All compute resources cleaned up for cluster {cluster_id}")
                break
            self.log.info(
                f"Cleanup in progress — {len(all_volumes)} cluster EBS vols "
                f"({len(guest_volumes)} guest vols), {len(asgs)} ASGs, "
                f"{len(acc_instances)} acc instances, {len(running_nodes)} cluster nodes — "
                f"{int(deadline - time.time())}s remaining")
            time.sleep(15)

        # Final point-in-time checks across all resource types
        failures = []

        final_all_volumes = _all_cluster_volumes()
        if final_all_volumes:
            failures.append(
                f"{len(final_all_volumes)} cluster EBS volume(s) remain (any type): "
                f"{[v['VolumeId'] for v in final_all_volumes]}")

        final_guest_volumes = _guest_volumes()
        if final_guest_volumes:
            failures.append(
                f"{len(final_guest_volumes)} fusion guest volume(s) remain: "
                f"{[v['VolumeId'] for v in final_guest_volumes]}")

        final_asgs = _cluster_asgs()
        if final_asgs:
            failures.append(f"{len(final_asgs)} ASG(s) remain: "
                            f"{[a['AutoScalingGroupName'] for a in final_asgs]}")

        final_acc = self.fusion_aws_util.list_accelerator_instances(
            acc_filter, log="FinalAccCheck")
        if final_acc:
            failures.append(f"{len(final_acc)} accelerator instance(s) remain: "
                            f"{[i['InstanceId'] for i in final_acc]}")

        running_final = _running_nodes()
        if running_final:
            failures.append(f"{len(running_final)} cluster node(s) still running: "
                            f"{[n['InstanceId'] for n in running_final]}")

        if s3_bucket_name:
            if _s3_bucket_exists():
                failures.append(f"S3 bucket {s3_bucket_name} still exists")
            else:
                self.log.info(f"S3 bucket {s3_bucket_name} confirmed deleted")

        if iam_profile_name:
            if self.fusion_aws_util.ec2.check_iam_instance_profile_exists(iam_profile_name):
                failures.append(f"IAM instance profile {iam_profile_name} still exists")
            else:
                self.log.info(f"IAM instance profile {iam_profile_name} confirmed deleted")

        if not failures:
            self.log.info(f"All AWS resources verified clean for cluster {cluster_id}")
        return failures

    @staticmethod
    def _parse_cp_timestamp(ts):
        """
        Parse a CP-emitted RFC3339 timestamp, e.g. '2026-07-29T10:41:20.528604186Z'.
        Go emits up to 9 fractional-second digits and a bare 'Z' -- Python's
        datetime.fromisoformat() (3.10, the pinned interpreter here) only
        accepts up to 6 fractional digits and requires an explicit offset,
        so both are normalized before parsing.
        """
        ts = ts.replace("Z", "+00:00")
        match = re.match(r"^(.*\.\d{6})\d*(\+00:00)$", ts)
        if match:
            ts = match.group(1) + match.group(2)
        return datetime.datetime.fromisoformat(ts)

    # CP job statuses (internal/jobs/status.go) that are final failures, unlike
    # "failed" which CP may requeue.
    TERMINAL_FAILED_JOB_STATUSES = ("skippedDueToFatal", "killed",
                                    "skippedDueToCircuitBreaker")

    def wait_for_deployment_job(self, pod, tenant, cluster, since_time,
                                 poll_interval=30, timeout=3600,
                                 max_job_attempts=50):
        """
        Poll the cluster's internal-support deployment-jobs list
        (CapellaUtils.get_deployment_jobs) and track the specific job
        actually driving the in-flight operation -- identified as the job
        with the most recent createdAt at or after `since_time`, since a
        cluster accumulates many historical deployment jobs over its
        lifetime and picking the wrong one would mean tracking a stale,
        already-finished operation instead of the current one.

        Logs each new per-attempt error the instant it appears in the API's
        rolling last-10-errors window (rather than only being visible via
        after-the-fact Datadog log archaeology), and returns True as soon as
        the matched job reaches "complete", and False as soon as it reaches a
        terminal failure status (skippedDueToFatal, killed,
        skippedDueToCircuitBreaker). A "failed" status is logged but
        not treated as terminal on its own -- CP can requeue the same job ID
        after a transient failure (e.g. a rebalance-acceleration lock
        collision) and carry it through to completion. The wait instead ends
        early with False on either of two decisive signals: the job's own
        CP-reported `attempts` count reaching `max_job_attempts` (CP itself
        has given up retrying, regardless of the status value at the moment
        we happen to poll), or `max_consecutive_poll_errors` consecutive
        exceptions while fetching/parsing (we can no longer observe the job
        at all). Anything short of those keeps polling until "complete" or
        the overall `timeout`.

        :param pod: Pod object
        :param tenant: Tenant object
        :param cluster: Cluster object
        :param since_time: timezone-aware UTC datetime marking when the
            operation being monitored was triggered
        :param poll_interval: seconds between polls
        :param timeout: safety-net ceiling in seconds, in case the job never
            reaches "complete" or either give-up threshold below
        :param max_job_attempts: give up once the CP reports this many
            attempts; None disables the check. The CP itself allows a
            non-new-cluster deploy 24 h of attempts (setMaxAttempts in
            internal/clusters/jobs/deploy.go), so 50 (~1 h at one attempt a
            minute) is far below its own budget. A restore's deploy job
            retries for ~1 h while dp-observer/dp-exec serve the source
            cluster's cert (AV-153480), so restore waits pass None.
        :return: True if the matched job completed successfully, False if
            its attempts count or consecutive poll errors hit their
            threshold, or polling timed out without ever observing "complete"
        """
        # An attempts count this high means CP has been retrying and failing
        # for a long time (see max_job_attempts above for when that is not
        # true).
        # Separately, if the poll itself keeps throwing (fetch failures,
        # malformed responses), we can't observe the job at all -- give up
        # after this many consecutive iterations rather than silently
        # spinning to the same effect for the full timeout.
        max_consecutive_poll_errors = 50
        consecutive_poll_errors = 0

        deadline = time.time() + timeout
        seen_attempts = set()
        matched_job_id = None

        while time.time() < deadline:
            try:
                jobs = CapellaUtils.get_deployment_jobs(pod, tenant, cluster.id)
                consecutive_poll_errors = 0

                candidates = []
                for entry in jobs:
                    job = entry.get("job") or {}
                    created_at = job.get("createdAt")
                    if not created_at:
                        continue
                    if self._parse_cp_timestamp(created_at) >= since_time:
                        candidates.append(job)

                if not candidates:
                    self.log.info(
                        f"[{cluster.id}] No deployment job created since "
                        f"{since_time} yet -- waiting"
                    )
                else:
                    job = max(candidates, key=lambda j: j["createdAt"])
                    if matched_job_id != job["id"]:
                        matched_job_id = job["id"]
                        self.log.info(
                            f"[{cluster.id}] Tracking deployment job {job['id']} "
                            f"(type={job.get('type')}, createdAt={job['createdAt']})"
                        )

                    for err in job.get("errors") or []:
                        attempt = err.get("attempt")
                        if attempt not in seen_attempts:
                            seen_attempts.add(attempt)
                            self.log.error(
                                f"[{cluster.id}] Deployment job {job['id']} attempt "
                                f"{attempt} failed at {err.get('occurredAt')}: "
                                f"{err.get('error')}"
                            )
                    # A failing pre/post step (e.g. RestoreProvisionedCluster)
                    # keeps its own errors; the job's top-level errors and
                    # attempts stay empty.
                    for step in (job.get("pre") or []) + (job.get("post") or []):
                        for err in step.get("errors") or []:
                            key = (step.get("type"), err.get("attempt"))
                            if key not in seen_attempts:
                                seen_attempts.add(key)
                                self.log.error(
                                    f"[{cluster.id}] Deployment job {job['id']} step "
                                    f"{step.get('type')} attempt {err.get('attempt')} "
                                    f"failed at {err.get('occurredAt')}: {err.get('error')}"
                                )

                    attempts = job.get("attempts") or 0
                    status = job.get("status")
                    self.log.info(
                        f"[{cluster.id}] Deployment job {job['id']} status="
                        f"{status} attempts={attempts}/{max_job_attempts}"
                    )

                    if max_job_attempts is not None and attempts >= max_job_attempts:
                        self.log.error(
                            f"[{cluster.id}] Deployment job {job['id']} has "
                            f"reached {attempts} attempts (>= {max_job_attempts}) "
                            f"-- giving up, see per-attempt errors logged above"
                        )
                        return False

                    if status == "complete":
                        self.log.info(
                            f"[{cluster.id}] Deployment job {job['id']} completed "
                            f"successfully after {attempts} attempt(s)"
                        )
                        return True
                    if status in self.TERMINAL_FAILED_JOB_STATUSES:
                        # Unlike "failed", CP never requeues these (build 1043:
                        # restore job 81653816 sat at skippedDueToFatal for 7h
                        # while this kept polling).
                        self.log.error(
                            f"[{cluster.id}] Deployment job {job['id']} ended with "
                            f"status={status} -- giving up, see errors logged above"
                        )
                        return False
                    if status == "failed":
                        # Not treated as terminal on its own: build 827's job
                        # 1c04045c-5eb1-4ec7-9f08-472470ead509 reported
                        # status=="failed" with completedAt set after a
                        # transient "one is already in progress" lock
                        # collision, then CP requeued the same job ID back to
                        # "processing" and it went on to complete -- bailing
                        # out on the first sighting would have been a false
                        # failure. The attempts check above is what catches a
                        # genuinely stuck job instead.
                        self.log.warning(
                            f"[{cluster.id}] Deployment job {job['id']} reported "
                            f"FAILED after {attempts} attempt(s) (completedAt="
                            f"{job.get('completedAt')}) -- CP may still requeue "
                            f"this job, continuing to poll "
                            f"({attempts}/{max_job_attempts} attempts)"
                        )
            except Exception as e:
                consecutive_poll_errors += 1
                self.log.warning(
                    f"[{cluster.id}] Error polling deployment jobs, continuing "
                    f"to poll irrespective of the error "
                    f"({consecutive_poll_errors}/{max_consecutive_poll_errors} "
                    f"consecutive errors): {e}"
                )
                if consecutive_poll_errors >= max_consecutive_poll_errors:
                    self.log.error(
                        f"[{cluster.id}] {consecutive_poll_errors} consecutive "
                        f"errors polling deployment jobs -- giving up"
                    )
                    return False

            time.sleep(poll_interval)

        self.log.warning(
            f"[{cluster.id}] Deployment job polling timed out after "
            f"{timeout}s without reaching a terminal status"
        )
        return False
