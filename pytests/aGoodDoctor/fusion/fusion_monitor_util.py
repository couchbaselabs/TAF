'''
Created on Mar 24, 2025

Fusion Monitor Util - Core fusion stats monitoring utilities
'''

import ast
import json
import re
import socket
import statistics
import time
from datetime import datetime

from membase.api.rest_client import RestConnection
from prettytable import PrettyTable
from BucketLib.BucketOperations import BucketHelper
from couchbase_utils.cb_server_rest_util.fusion.fusion_api import FusionRestAPI


class FusionMonitorUtil():
    """Utility class for monitoring core fusion stats and status."""

    DEFAULT_VBUCKET_COUNT = 128
    DEFAULT_TIMEOUT = 1800

    def __init__(self, logger, fusion_aws_util, num_vbuckets=128):
        """
        Initialize Fusion Monitor Util.

        :param logger: Logger instance for logging
        :param fusion_aws_util: FusionAWSUtil instance for AWS operations
        :param num_vbuckets: Number of vbuckets per bucket (default 128)
        """
        self.log = logger
        self.fusion_aws_util = fusion_aws_util
        self.VBUCKET_COUNT = int(num_vbuckets)
        # hostedOPD.__init__(self)

    def set_admin_credentials(self, cluster):
        """Set admin credentials for the cluster."""
        fusion_aws_util = self.fusion_aws_util
        if getattr(cluster, 'rest_username', None) == 'couchbase-cloud-admin':
            cluster.master.rest_username = cluster.rest_username
            cluster.master.rest_password = cluster.rest_password
            cluster.master.username = cluster.rest_username
            cluster.master.password = cluster.rest_password
        else:
            # Secret naming convention AND value format both differ by
            # environment:
            # - dev/stage: name is "<clusterId>_dp_admin" (underscore),
            #   value is "username:password".
            # - sandbox: name is "<clusterId>_dp-admin" (hyphen), value is
            #   just the password (username is always
            #   "couchbase-cloud-admin").
            secret = fusion_aws_util.secrets.get_secret_by_name(f"{cluster.id}_dp_admin")
            if secret.get('success'):
                secret_value = r"{}".format(secret.get('SecretValue'))
                username, _, password = secret_value.partition(":")
            else:
                secret = fusion_aws_util.secrets.get_secret_by_name(f"{cluster.id}_dp-admin")
                username = "couchbase-cloud-admin"
                password = r"{}".format(secret.get('SecretValue'))
            cluster.master.rest_username = username
            cluster.master.rest_password = password
            cluster.rest_username = username
            cluster.rest_password = password

        self.log.info(f"Rest Username = {cluster.master.rest_username}, Rest Password = {cluster.master.rest_password}")

    def log_fusion_pending_bytes(self, tenant, clusters, find_master_func):
        """
        Log fusion pending bytes for all clusters.

        :param clusters: List of cluster objects
        """
        for cluster in clusters:
            self.set_admin_credentials(cluster)
            find_master_func(tenant, cluster)
            status, content = FusionRestAPI(cluster.master).get_fusion_status()
            if status:
                table = PrettyTable()
                table.field_names = ["Node ID", "Bucket Name", "Pending Bytes"]
                nodes = content.get("nodes") or {}
                for node, stats in nodes.items():
                    buckets = stats.get("buckets") or {}
                    for bucket_name, bucket_stats in buckets.items():
                        pending_bytes = bucket_stats.get("snapshotPendingBytes")
                        table.add_row([node, bucket_name, pending_bytes])
                self.log.info(f"Fusion Pending Bytes for cluster {cluster.id}:\n{table}")
            else:
                self.log.error(f"Failed to get Fusion status for cluster {cluster.id}: {content}")

    def wait_for_fusion_pending_byte_zero(self, cluster, timeout=3600,
                                          max_pending_bytes=0):
        """
        Wait for fusion pending bytes to reach zero, or at most
        *max_pending_bytes* in total across nodes and buckets. A cluster
        with no client writes can still keep a few hundred MB pending for a
        long time (compaction after a restore keeps producing new data to
        upload), so callers that only need the upload caught up can pass a
        threshold.

        Raises AssertionError on timeout. Returning normally used to let
        callers go on to rebalance a cluster that was still uploading
        (fusion state "enabling"), which the CP serves with a plain DCP
        rebalance and no accelerators.
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT
        self.set_admin_credentials(cluster)
        deadline = time.time() + timeout
        total_pending_bytes = None
        while time.time() < deadline:
            try:
                status, content = FusionRestAPI(cluster.master).get_fusion_status()
            except Exception as e:
                status, content = False, e
            if status and isinstance(content, dict):
                table = PrettyTable()
                table.field_names = ["Node ID", "Bucket Name", "Pending Bytes", "Sync Session Completed Bytes", "Sync Session Total Bytes"]
                nodes = content.get("nodes") or {}
                total_pending_bytes = 0
                for node, stats in nodes.items():
                    buckets = stats.get("buckets") or {}
                    for bucket_name, bucket_stats in buckets.items():
                        pending_bytes = bucket_stats.get("snapshotPendingBytes") or 0
                        total_pending_bytes += pending_bytes
                        table.add_row([
                            node, bucket_name, pending_bytes,
                            bucket_stats.get("syncSessionCompletedBytes"),
                            bucket_stats.get("syncSessionTotalBytes"),
                        ])
                self.log.info(f"Fusion Pending Bytes for cluster {cluster.id} "
                              f"(state={content.get('state')}):\n{table}")
                if total_pending_bytes <= max_pending_bytes:
                    return
            else:
                self.log.error(f"Failed to get Fusion status for cluster {cluster.id}: {content}")
            time.sleep(30)
        raise AssertionError(
            f"Fusion pending bytes did not drain to {max_pending_bytes} on cluster {cluster.id} "
            f"within {timeout}s (last total pending bytes: {total_pending_bytes})")

    def wait_for_fusion_status(self, cluster, state="enabled", timeout=None):
        """
        Wait for fusion to reach a specific state.

        :param cluster: Cluster object
        :param state: Expected fusion state (default: "enabled")
        :param timeout: Timeout in seconds (default: DEFAULT_TIMEOUT)
        :return: True when state is reached, raises assertion if timeout
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT
        import time
        start_time = time.time()
        while time.time() - start_time < timeout:
            # Re-fetch/re-apply credentials on every poll, not just once
            # up front -- cluster.master can be mutated by a concurrent
            # scale/rebalance operation elsewhere in the test, which would
            # otherwise leave this loop hammering the endpoint with stale
            # credentials for the rest of its (up to 30 min) timeout.
            self.set_admin_credentials(cluster)
            # The master may be briefly unreachable (e.g. ns_server restart
            # injected by a test) — retry instead of crashing on the response.
            try:
                status, content = FusionRestAPI(cluster.master).get_fusion_status()
            except Exception as e:
                self.log.warning(f"Fusion status call failed on cluster "
                                 f"{cluster.id}: {e} — retrying")
                time.sleep(10)
                continue
            if status and isinstance(content, dict):
                table = PrettyTable()
                table.field_names = ["Node ID", "Bucket Name", "Pending Bytes", "Sync Session Completed Bytes", "Sync Session Total Bytes"]
                nodes = content.get("nodes") or {}
                for node, stats in nodes.items():
                    buckets = stats.get("buckets") or {}
                    for bucket_name, bucket_stats in buckets.items():
                        table.add_row([
                            node, bucket_name,
                            bucket_stats.get("snapshotPendingBytes"),
                            bucket_stats.get("syncSessionCompletedBytes"),
                            bucket_stats.get("syncSessionTotalBytes"),
                        ])
                if table.rows:
                    self.log.info(f"Fusion state on cluster {cluster.id}: {content.get('state')}\n{table}")
                else:
                    self.log.info(f"Fusion state on cluster {cluster.id}: {content.get('state')}")
                if content.get('state') == state:
                    time.sleep(5)
                    return
            else:
                self.log.info(f"Status = {status}, Content = {content}")
            time.sleep(10)
        raise AssertionError(f"Fusion is not {state} on cluster {cluster.id}")

    # Flat default timeout for post-restore fusion waits -- large datasets
    # can take a long time to sync to the S3 log store and there's no
    # reliable way to estimate that duration up front, so this is just a
    # generous fixed ceiling rather than something derived per-restore.
    DEFAULT_RESTORE_TIMEOUT_SECONDS = 8 * 3600  # 8 hours
    # Max concurrent SSM cbstats calls in run_cbstats_on_all_nodes().
    CBSTATS_MAX_WORKERS = 16

    def get_current_instance_ids(self, cluster):
        """
        Return the InstanceIds of all currently running, couchbase-function
        EC2 instances for *cluster* -- tag:couchbase-cloud-cluster-id ==
        cluster.id, tag:couchbase-cloud-function == "couchbase" (excludes
        transient fusion-accelerator instances).

        Two uses:
        - Callers needing "any one live node to run a local curl on" (e.g.
          set_memcached_global_setting(), the fusion-status poll) just take
          the first element.
        - Callers needing a pre-restore baseline to diff against later (see
          apply_settings_once_ready()) use the full list -- a restore tears
          down a cluster's existing instances and creates new ones matching
          the restored topology, so "any running instance" isn't enough to
          know the new ones have actually replaced the old ones yet.
        """
        instances = self.fusion_aws_util.list_instances(filters=self._server_node_filter(cluster), suppress_log=True)
        return [i.get('InstanceId') for i in instances]

    def _server_node_filter(self, cluster):
        """EC2 filter for the cluster's Couchbase Server nodes only. Fusion
        accelerators carry the same couchbase-cloud-cluster-id tag but have
        couchbase-cloud-function=fusion-accelerator."""
        return self.fusion_aws_util._cluster_filter(
            cluster.id, [{'Name': 'tag:couchbase-cloud-function', 'Values': ['couchbase']}])

    def set_memcached_global_setting(self, cluster, key, value):
        """
        POST a single key/value to /pools/default/settings/memcached/global,
        e.g. fusion_num_uploader_threads or fusion_sync_rate_limit.

        Applied via SSM (curl against localhost:8091 on one of the cluster's
        own EC2 instances), not external REST -- same reason as
        wait_until_fusion_enabled(): this is meant to be callable during the
        post-restore S3 fusion log-store upload, before the IP allowlist
        reopens, e.g. to bump uploader threads/rate limit and speed up the
        upload wait_until_fusion_enabled() is polling for.

        Verifies the value actually took by reading it back with a GET
        immediately after -- a successful POST only means ns_server accepted
        the request, not that the setting is what's now in effect.

        :param cluster: Cluster object
        :param key: memcached global setting name
        :param value: value to set (stringified into the POST body as-is)
        :return: True if the POST succeeded AND the GET read-back confirms
            *key* == *value*, False otherwise (logged, not raised -- callers
            treat this as best-effort speed-up, not a hard requirement)
        """
        self.set_admin_credentials(cluster)
        instance_ids = self.get_current_instance_ids(cluster)
        instance_id = instance_ids[0] if instance_ids else None
        if not instance_id:
            self.log.warning(
                f"No running instances found for cluster {cluster.id} to SSM "
                f"into for setting {key}={value}")
            return False

        auth = "-u '{}':'{}'".format(cluster.master.rest_username, cluster.master.rest_password)
        curl_cmd = (
            "curl -sk -X POST {} "
            "http://localhost:8091/pools/default/settings/memcached/global "
            "-d {}={}"
        ).format(auth, key, value)
        result = self.fusion_aws_util.ec2.run_shell_command(instance_id, curl_cmd)
        if not result.get('success'):
            self.log.warning(
                f"Failed to set {key}={value} on cluster {cluster.id} via "
                f"{instance_id}: {result.get('stderr')}")
            return False

        self.log.info(
            f"[restore] Set {key}={value} on cluster {cluster.id} via "
            f"{instance_id}: {result.get('stdout')}")

        get_cmd = "curl -sk -X GET {} http://localhost:8091/pools/default/settings/memcached/global".format(auth)
        get_result = self.fusion_aws_util.ec2.run_shell_command(instance_id, get_cmd)
        if not get_result.get('success'):
            self.log.warning(
                f"Could not verify {key} on cluster {cluster.id} via "
                f"{instance_id}: {get_result.get('stderr')}")
            return False

        try:
            current = json.loads(get_result.get('stdout', '').strip())
        except ValueError as e:
            self.log.warning(
                f"Could not parse memcached global settings from "
                f"{instance_id} on cluster {cluster.id}: {e} -- output: "
                f"{get_result.get('stdout')!r}")
            return False

        actual = current.get(key)
        if str(actual) != str(value):
            self.log.warning(
                f"{key} verification mismatch on cluster {cluster.id}: "
                f"expected {value}, got {actual} (full settings: {current})")
            return False

        self.log.info(f"[restore] Verified {key}={actual} on cluster {cluster.id}")
        return True

    def apply_settings_once_ready(self, cluster, settings, old_instance_ids=None,
                                   max_wait=600, poll_interval=15, settle_seconds=120):
        """
        Wait for NEW EC2 instances to replace *cluster*'s pre-restore ones,
        then apply each key/value in *settings* via
        set_memcached_global_setting().

        A restore tears down the target's existing instances and creates
        new ones matching the restored topology -- right after the restore
        is triggered, the OLD instances may still be running/SSM-reachable
        for a while before that teardown happens, so just checking "is
        there any instance" could hit a stale instance that's about to be
        nuked, silently losing the setting once it's replaced. Comparing
        against *old_instance_ids*
        (captured by the caller BEFORE triggering the restore, via
        get_current_instance_ids()) ensures we only apply once a genuinely
        new instance shows up.

        Also waits *settle_seconds* after a new instance first appears
        before applying anything, to give its SSM agent / couchbase service
        time to fully come up.

        Best-effort: logs and returns if no new instance appears within
        *max_wait*, or if a given setting fails to apply -- these are a
        speed-up, not a hard requirement, so a failure here shouldn't fail
        the restore.

        :param cluster: Cluster object (post-restore target)
        :param settings: dict of {memcached_setting_name: value}
        :param old_instance_ids: InstanceIds seen on *cluster* before the
            restore was triggered (get_current_instance_ids()). If not
            given, any running instance is treated as new (best-effort --
            there's nothing to diff against).
        :param max_wait: give up waiting for a new instance after this many
            seconds (default 600 = 10 min)
        :param poll_interval: seconds between instance-lookup retries (default 15)
        :param settle_seconds: extra wait after a new instance is first seen,
            before applying settings (default 120)
        """
        if not settings:
            return
        old_ids = set(old_instance_ids or [])
        deadline = time.time() + max_wait
        while True:
            current_ids = self.get_current_instance_ids(cluster)
            new_ids = [i for i in current_ids if i not in old_ids]
            if new_ids:
                break
            if time.time() > deadline:
                self.log.warning(
                    f"No new instances found for cluster {cluster.id} within "
                    f"{max_wait}s (still only seeing pre-restore instances) "
                    f"-- skipping settings {list(settings.keys())}")
                return
            time.sleep(poll_interval)

        self.log.info(
            f"New instance(s) {new_ids} detected for cluster {cluster.id} "
            f"post-restore -- waiting {settle_seconds}s before applying settings")
        time.sleep(settle_seconds)

        for key, value in settings.items():
            self.set_memcached_global_setting(cluster, key, value)

    def _get_fusion_status_via_ssm(self, cluster):
        """
        Single-shot GET /fusion/status via SSM (curl against localhost:8091
        on one of cluster's own EC2 instances, not external REST -- see
        wait_until_fusion_enabled() for why). Returns
        (instance_id, state, total_pending_bytes, table) on success, or None
        if no instance was found / the curl failed / the response didn't
        parse (logged either way; caller decides whether/how to retry).
        """
        instance_ids = self.get_current_instance_ids(cluster)
        instance_id = instance_ids[0] if instance_ids else None
        if not instance_id:
            self.log.warning(
                f"No running instances found for cluster {cluster.id} to "
                f"SSM into for fusion status")
            return None

        curl_cmd = "curl -sk -X GET -u '{}':'{}' http://localhost:8091/fusion/status".format(
            cluster.master.rest_username, cluster.master.rest_password)
        result = self.fusion_aws_util.ec2.run_shell_command(instance_id, curl_cmd)
        if not result.get('success'):
            self.log.warning(
                f"Fusion status SSM curl failed on {instance_id} for "
                f"cluster {cluster.id}: {result.get('stderr')}")
            return None

        try:
            content = json.loads(result.get('stdout', '').strip())
        except ValueError as e:
            self.log.warning(
                f"Could not parse fusion/status output from {instance_id} "
                f"on cluster {cluster.id}: {e} -- output: "
                f"{result.get('stdout')!r}")
            return None

        state = content.get("state")
        table = PrettyTable()
        table.field_names = ["Node ID", "Bucket Name", "Pending Bytes"]
        total_pending_bytes = 0
        nodes = content.get("nodes") or {}
        for node, stats in nodes.items():
            buckets = stats.get("buckets") or {}
            for bucket_name, bucket_stats in buckets.items():
                pending_bytes = bucket_stats.get("snapshotPendingBytes") or 0
                total_pending_bytes += pending_bytes
                table.add_row([node, bucket_name, pending_bytes])
        self.log.info(
            f"[restore] Fusion state on {cluster.id} (via {instance_id}): "
            f"{state}\n{table}")
        return instance_id, state, total_pending_bytes, table

    def wait_until_fusion_enabled(self, cluster, poll_interval=15, timeout=None):
        """
        Poll GET /fusion/status until state == "enabled", logging the state
        plus the per-bucket snapshotPendingBytes stat on every poll.

        Queried via SSM (curl against localhost:8091 on one of the cluster's
        own EC2 instances) rather than a REST call from outside the cluster:
        the IP allowlist stays closed until the restore itself completes, so
        external requests would be blocked for the whole S3 upload window
        this method is meant to observe -- SSM-ing into any one node works
        regardless of the allowlist/DB-user state.

        Flat timeout (default DEFAULT_RESTORE_TIMEOUT_SECONDS / 8h) -- large
        datasets can take a long time to sync to the S3 log store and there
        is no reliable bytes-based way to estimate that duration up front,
        so this uses a generous fixed ceiling rather than deriving one.

        :param cluster: Cluster object (post-restore target)
        :param poll_interval: Seconds between polls (default 15)
        :param timeout: Seconds to wait before giving up (default
            DEFAULT_RESTORE_TIMEOUT_SECONDS)
        :raises AssertionError: if state never reaches "enabled" within the
            timeout
        """
        if timeout is None:
            timeout = self.DEFAULT_RESTORE_TIMEOUT_SECONDS
        self.set_admin_credentials(cluster)
        deadline = time.time() + timeout

        while True:
            reading = self._get_fusion_status_via_ssm(cluster)
            if reading is None:
                # Check the deadline here too: a cluster whose status can
                # never be read (no instance, SSM failing) must not hang the
                # caller forever.
                if time.time() > deadline:
                    raise AssertionError(
                        f"Fusion status on cluster {cluster.id} could not be read "
                        f"within {timeout}s"
                    )
                time.sleep(poll_interval)
                continue
            _, state, _, _ = reading
            if state == "enabled":
                return
            if time.time() > deadline:
                raise AssertionError(
                    f"Fusion did not reach 'enabled' on cluster {cluster.id} "
                    f"within {timeout}s"
                )
            time.sleep(poll_interval)

    def get_fusion_s3_uri(self, cluster, bucket_name=None):
        """
        Return the ep_magma_fusion_logstore_uri (Fusion S3 URI) from any one node in the cluster.

        :param cluster: Cluster object
        :param bucket_name: Optional bucket name; defaults to first bucket or "default"
        :return: S3 URI string or None if not found
        """
        self.set_admin_credentials(cluster)
        bucket = bucket_name or (cluster.buckets[0].name if getattr(cluster, "buckets", None) else "default")

        try:
            instances = self.fusion_aws_util.list_instances(
                self._server_node_filter(cluster),
                suppress_log=True
            )
        except Exception as e:
            self.log.error(f"Instance discovery failed for cluster {cluster.id}: {e}")
            return None

        if not instances:
            self.log.warning(f"No instances found for cluster {cluster.id}")
            return None

        stat_key = "ep_magma_fusion_logstore_uri"
        cmd = (
            f"/opt/couchbase/bin/cbstats localhost:11210 all "
            f"-b {bucket} "
            f"-u {cluster.master.rest_username} "
            f"-p '{cluster.master.rest_password}' "
            f"| grep {stat_key}"
        )

        for inst in instances:
            instance_id = inst.get("InstanceId")
            try:
                result = self.fusion_aws_util.ec2.run_shell_command(instance_id, cmd)
                if not result.get("success"):
                    continue
                stdout = (result.get("stdout") or "").strip()
                if not stdout:
                    continue

                for line in stdout.splitlines():
                    if stat_key in line:
                        uri = None
                        if "s3://" in line:
                            start = line.find("s3://")
                            uri = line[start:].strip()
                        else:
                            parts = line.split(":", 1)
                            if len(parts) == 2:
                                uri = parts[1].strip()
                        if uri:
                            uri = uri.strip().strip('"').strip("'")
                            self.log.info(f"Fusion S3 URI for bucket {bucket} on cluster {cluster.id}: {uri}")
                            return uri
            except Exception as e:
                self.log.debug(f"cbstats on {instance_id} failed: {e}")

        self.log.warning(f"{stat_key} not found on any node in cluster {cluster.id}")
        return None

    def get_fusion_log_store_data_size_on_s3(self, cluster, bucket):
        """
        Get fusion log store data size on S3 for a bucket.

        :param cluster: Cluster object
        :param bucket: Bucket object
        :return: None (updates bucket.total_s3_size attribute)
        """
        uri = self.get_fusion_s3_uri(cluster, bucket.name)
        uri = uri.split("?")[0] if uri else None
        bucket_uuid = None
        total_size_gb = 0
        total_files_count = 0
        if uri:
            try:
                rest = RestConnection(cluster.master)
                bucket_uuid = None
                info = rest.get_bucket_details(bucket_name=bucket.name)
                bucket_uuid = info.get("uuid")

                if bucket_uuid:
                    self.log.info(f"Bucket UUID for {bucket.name}: {bucket_uuid}")
                else:
                    self.log.warning(f"Bucket UUID not found for {bucket.name}")
            except Exception as e:
                self.log.error(f"Failed to fetch bucket UUID for {bucket.name}: {e}")
            result = self.fusion_aws_util.s3.get_folder_sizes(uri.split("/")[-1], f"kv/{bucket_uuid}")
            bucket.total_s3_size = result.get("total_size_gb", 0)
            table = PrettyTable()
            table.field_names = ["Storage Class", "Size (GB)", "Files Count"]
            for storage_class, metadata in result.get("folders", {}).items():
                size = metadata.get("size_gb", 0)
                file_count = metadata.get("file_count", 0)
                total_size_gb += size
                total_files_count += file_count
                table.add_row([storage_class, f"{size:.2f} GB", file_count])
            self.log.info(f"Fusion Log Store Data Size on S3 for bucket {bucket.name} on cluster {cluster.id}: \n{table}")
            self.log.info(f"Total Fusion Log Store Data Size on S3 for bucket {bucket.name} on cluster {cluster.id}: {bucket.total_s3_size:.2f} GB")
        return total_size_gb, total_files_count

    def run_cbstats_on_all_nodes(self, cluster, bucket, stat_key="ep_fusion_log_store_data_size", subcommand="all"):
        """
        Run cbstats command on all Couchbase server nodes via SSM and grep for a specific stat.

        :param cluster: The cluster object containing node information
        :param bucket: The bucket object to query
        :param stat_key: The stat key to grep for (default: "ep_fusion_log_store_data_size")
        :return: Dictionary mapping node IPs to their stat values
        """
        self.set_admin_credentials(cluster)
        instances = self.fusion_aws_util.list_instances(
            self._server_node_filter(cluster),
            log="Couchbase Cloud Cluster", suppress_log=True
        )

        cmd = (
            f"/opt/couchbase/bin/cbstats localhost:11210 {subcommand} "
            f"-b {bucket.name} "
            f"-u {cluster.master.rest_username} "
            f"-p '{cluster.master.rest_password}' "
            f"| grep {stat_key}"
        )
        self.log.info(f"Running cbstats command: {cmd.replace(cluster.master.rest_password, '****')}")

        def run_on_instance(instance):
            instance_id = instance.get('InstanceId')
            public_ip = instance.get('PublicIpAddress', 'N/A')
            try:
                result = self.fusion_aws_util.ec2.run_shell_command(instance_id, cmd)
                self.log.info(f"cbstats command result for instance {instance_id}: {result}")
                if result.get('success'):
                    stdout = result.get('stdout', '').strip()
                    if stdout:
                        for line in stdout.splitlines():
                            if stat_key in line:
                                parts = line.split(':')
                                value = parts[1].strip() if len(parts) >= 2 else line
                                return instance_id, public_ip, value, "Success"
                    return instance_id, public_ip, "N/A", "No output"
                else:
                    error = result.get('stderr', 'Unknown error')
                    return instance_id, public_ip, f"Error: {error[:50]}", f"Error: {error[:50]}"
            except Exception as e:
                return instance_id, public_ip, f"Exception: {str(e)[:50]}", f"Exception: {str(e)[:50]}"

        from concurrent.futures import ThreadPoolExecutor, as_completed
        rows = []
        # Bounded so a large cluster doesn't trip the SSM API rate limit.
        with ThreadPoolExecutor(max_workers=min(len(instances), self.CBSTATS_MAX_WORKERS) or 1) as executor:
            futures = {executor.submit(run_on_instance, inst): inst for inst in instances}
            for future in as_completed(futures):
                rows.append(future.result())
        return rows

    def _populate_fusion_uploader_map(self, tenant, cluster, find_master_func=None):
        """
        Populate fusion uploader map from the cluster.

        :param tenant: Tenant object
        :param cluster: Cluster object
        :param find_master_func: Optional callback function to find master node (signature: find_master_func(tenant, cluster))
        """
        instances = self.fusion_aws_util.list_instances(
            self._server_node_filter(cluster),
            log="Couchbase Cloud Cluster"
        )
        try:
            if find_master_func:
                find_master_func(tenant, cluster)
            self.set_admin_credentials(cluster)
            if not hasattr(cluster, "fusion_uploader_dict"):
                cluster.fusion_uploader_dict = {}
            for bucket in cluster.buckets:
                server_vb_map, server_list, num_replica = BucketHelper(cluster.master).get_vbucket_map_and_server_list(bucket.name)
                cluster.fusion_uploader_dict[bucket.name] = dict()
                cmd = f"curl -sk -u '{cluster.master.rest_username}:{cluster.master.rest_password}' --data 'ns_bucket:get_fusion_uploaders(\"{bucket.name}\").' https://localhost:18091/diag/eval"
                self.log.info(f"Running command to get fusion uploader map for bucket {bucket.name} on cluster {cluster.id}: {cmd.replace(cluster.master.rest_password, '****')}")
                result = self.fusion_aws_util.ec2.run_shell_command_large_output(
                    instances[0].get('InstanceId'), cmd)
                stdout = result.get('stdout')
                if result.get('success') and stdout:
                    raw_str = stdout.strip()
                    # Use regex to robustly extract {node, term} pairs from Erlang output.
                    # ast.literal_eval fails on Erlang error tuples, bare atoms, auth error JSON,
                    # or SSM-truncated output — regex handles all of these gracefully.
                    entries = re.findall(r"\{(?:'([^']+)'|(undefined)),\s*(\d+)\}", raw_str)
                    if not entries:
                        self.log.error(
                            f"No uploader entries found in response for bucket {bucket.name} "
                            f"on cluster {cluster.id}. Raw response: {raw_str[:500]}"
                        )
                        continue
                    parsed_list = [
                        (quoted_node if quoted_node else None, int(term))
                        for quoted_node, _undef, term in entries
                    ]
                    vb_no = 0
                    for node in parsed_list:
                        if node[0] in cluster.fusion_uploader_dict[bucket.name]:
                            cluster.fusion_uploader_dict[bucket.name][node[0]] += 1
                        else:
                            cluster.fusion_uploader_dict[bucket.name][node[0]] = 1
                        if vb_no not in cluster.fusion_vb_uploader_map[bucket.name].keys():
                            cluster.fusion_vb_uploader_map[bucket.name][vb_no] = dict()
                        if node[0] != None:
                            node_name = node[0].split("@")[1].split(".")[0]
                            vb_nodes_indexes = server_vb_map[vb_no]
                            node_index = server_list.index(node[0].split("@")[1])
                            if vb_nodes_indexes[0] == node_index:
                                node_name = node_name + "-A"
                            else:
                                node_name = node_name + "-R"
                            if cluster.fusion_vb_uploader_map[bucket.name].get(vb_no, {}).get("node") is not None:
                                if node_name != cluster.fusion_vb_uploader_map[bucket.name][vb_no]["node"][-1]:
                                    cluster.fusion_vb_uploader_map[bucket.name][vb_no]["node"].append(node_name)
                            else:
                                cluster.fusion_vb_uploader_map[bucket.name][vb_no]["node"] = [node_name]
                        cluster.fusion_vb_uploader_map[bucket.name][vb_no]["term"] = int(node[1])
                        vb_no += 1
                else:
                    self.log.error(f"Fusion uploader command returned no output for bucket {bucket.name} on cluster {cluster.id}")
                    continue
        except Exception as e:
            self.log.error(e)

    def log_fusion_uploader_map(self, cluster):
        """
        Log fusion uploader map for the cluster.

        :param cluster: Cluster object
        """
        fusion_uploader_dict = getattr(cluster, 'fusion_uploader_dict', {})
        fusion_vb_uploader_map = getattr(cluster, 'fusion_vb_uploader_map', {})

        for bucket_name, nodes in fusion_uploader_dict.items():
            uploader_table = PrettyTable()
            uploader_table.field_names = ["Bucket Name", "Node", "Uploader Count"]
            final_count = 0
            for node, count in nodes.items():
                final_count += count
                uploader_table.add_row([bucket_name, node, count])
            self.log.info(f"Fusion Uploader Distribution for cluster {cluster.id}, bucket {bucket_name}:\n{uploader_table}")

        vb_table = PrettyTable()
        vb_table.field_names = ["Bucket Name", "VB No", "Node", "Term"]
        for bucket_name, vb_map in fusion_vb_uploader_map.items():
            vb_count = 0
            for vb_no, details in vb_map.items():
                vb_count += 1
                vb_table.add_row([bucket_name, vb_no, details.get("node"), details.get("term")])
            self.log.info(f"Fusion VB Uploader Map for cluster {cluster.id}, bucket {bucket_name}:\n{vb_table}")
            if vb_count != self.VBUCKET_COUNT:
                self.log.critical(f"VB Uploader Count: {vb_count} is not equal to number of vBuckets: {self.VBUCKET_COUNT}")

    def get_fusion_uploader_map(self, tenant, cluster, find_master_func=None):
        """
        Get fusion uploader map for the cluster.

        :param tenant: Tenant object
        :param cluster: Cluster object
        :param find_master_func: Optional callback function to find master node (signature: find_master_func(tenant, cluster))
        """
        import time

        max_retries = 5
        for retry in range(max_retries):
            self._populate_fusion_uploader_map(tenant, cluster, find_master_func)

            all_correct = True
            fusion_uploader_dict = getattr(cluster, 'fusion_uploader_dict', {})
            for bucket_name, nodes in fusion_uploader_dict.items():
                final_count = sum(nodes.values())
                if final_count != self.VBUCKET_COUNT:
                    all_correct = False
                    self.log.warning(f"Retry {retry + 1}/{max_retries}: Final Uploader Count: {final_count} is not equal to number of vBuckets: {self.VBUCKET_COUNT}")
                    break

            if all_correct:
                break

            if retry < max_retries - 1:
                time.sleep(5)

        self.log_fusion_uploader_map(cluster)

    def log_fusion_log_store_data_size(self, clusters):
        """
        Log fusion log store data size for all buckets in all clusters.

        :param clusters: List of cluster objects
        """
        for cluster in clusters:
            for bucket in cluster.buckets:
                try:
                    rows = self.run_cbstats_on_all_nodes(cluster, bucket=bucket, stat_key="ep_fusion_log_store_data_size")
                    table = PrettyTable()
                    table.field_names = ["Instance ID", "Public IP", "Bucket", "Size (GB)", "Status"]
                    total_size_gb = 0
                    for instance_id, public_ip, raw_value, status in rows:
                        try:
                            gb = int(str(raw_value).replace(",", "").strip()) / (1024 ** 3)
                            total_size_gb += gb
                            display = f"{gb:.4f}"
                        except (ValueError, AttributeError):
                            display = raw_value
                        table.add_row([instance_id, public_ip, bucket.name, display, status])
                    bucket.fusion_log_store_data_size_gb = total_size_gb
                    self.log.info(f"Fusion Log Store Data Size for bucket {bucket.name} on cluster {cluster.id}:\n{table}")
                    self.get_fusion_log_store_data_size_on_s3(cluster, bucket)
                    self.log.info(f"{bucket.name} Fusion Log Store Data Size (GB): {bucket.fusion_log_store_data_size_gb:.4f}")
                    self.log.info(f"{bucket.name} Fusion Log Store Data Size on S3 (GB): {bucket.total_s3_size}")
                except Exception as e:
                    self.log.debug(f"cbstats monitor exception: {e}")

    def log_fusion_dcp_items_remaining(self, clusters):
        """
        Log DCP items remaining for all buckets in all clusters.

        :param clusters: List of cluster objects
        """
        for cluster in clusters:
            for bucket in cluster.buckets:
                try:
                    rows = self.run_cbstats_on_all_nodes(cluster, bucket,
                                                         stat_key="ep_dcp_items_remaining",
                                                         subcommand="dcp")
                    table = PrettyTable()
                    table.field_names = ["Instance ID", "Public IP", "Bucket", "ep_dcp_items_remaining", "Status"]
                    for instance_id, public_ip, value, status in rows:
                        table.add_row([instance_id, public_ip, bucket.name, value, status])
                    self.log.info(f"DCP items remaining for bucket {bucket.name} on cluster {cluster.id}:\n{table}")
                except Exception as e:
                    self.log.debug(f"DCP items remaining monitor exception for cluster {cluster.id}, bucket {bucket.name}: {e}")

    def get_attached_ebs_volumes_count(self, tenant, cluster, timeout=None, find_master_func=None):
        """
        Get count of attached EBS guest volumes.

        :param tenant: Tenant object
        :param cluster: Cluster object
        :param timeout: Timeout in seconds (default: DEFAULT_TIMEOUT)
        :param find_master_func: Optional callback function to find master node (signature: find_master_func(tenant, cluster))
        :return: Number of attached EBS volumes
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT
        attached_volumes = 0
        import time
        start_time = time.time()
        while True:
            if time.time() - start_time > timeout:
                self.log.info(f"Timeout reached. No attached guest volumes found for cluster {cluster.id}")
                return 0
            self.log.info(f"Getting active guest volumes for cluster {cluster.id}..")
            if find_master_func:
                find_master_func(tenant, cluster)
            status, content = FusionRestAPI(cluster.master).get_active_guest_volumes()
            if status:
                break
            self.log.critical(f"Failed to get active guest volumes for cluster {cluster.id}: {status}")
            time.sleep(2)
        for node_id in list(content):
            attached_volumes += len(content[node_id])
        if attached_volumes > 0:
            self.log.info(f"Attached EBS Guest Volumes: {attached_volumes} for cluster {cluster.id}")
        else:
            self.log.info(f"No attached guest volumes found for cluster {cluster.id}")
        return attached_volumes

    def get_hostname_public_ip_mapping(self, cluster, suppress_log=False):
        """
        Get hostname to public IP mapping for cluster nodes.

        :param cluster: Cluster object
        :param suppress_log: Whether to suppress logging
        """
        from membase.api.rest_client import RestConnection
        cluster.hostname_public_ip_mapping = dict()
        table = PrettyTable()
        table.field_names = ["Hostname", "Public IP"]
        self.set_admin_credentials(cluster)
        nodes = RestConnection(cluster.master).node_statuses()
        for node in nodes:
            try:
                public_ip = socket.gethostbyname(node.ip)
                cluster.hostname_public_ip_mapping[node.ip] = public_ip
                table.add_row([node.ip, public_ip])
            except Exception as e:
                self.log.error(f"Unexpected error resolving hostname '{node.ip}': {e}")
        if not suppress_log:
            self.log.info(f"Hostname and public IP mapping for cluster {cluster.id}:\n{table}")
        for node in cluster.nodes_in_cluster:
            node.aws_public_ip = cluster.hostname_public_ip_mapping.get(node.ip)

    @staticmethod
    def _fmt_time(s):
        """Format seconds into a human-readable string."""
        if s is None:
            return "N/A"
        if s >= 60:
            return f"{int(s // 60)}m {s % 60:.1f}s"
        return f"{s:.1f}s"

    def _fetch_rebalance_report(self, cluster):
        """
        Fetch the latest NS Server rebalance report via SSM from a cluster node.

        Fetches /pools/default/tasks to get the lastReportURI, then fetches
        the full rebalance report JSON.

        :param cluster: Cluster object
        :return: Parsed rebalance report dict, or None on failure
        """
        self.set_admin_credentials(cluster)
        username = cluster.master.rest_username
        password = cluster.master.rest_password

        # Step 1: Get lastReportURI from /pools/default/tasks
        try:
            # api = f"https://{cluster.master.ip}:18091/pools/default/tasks"
            # result = RestConnection(cluster.master).urllib_request(api)
            # if result.status_code != 200:
            #     return None
            # tasks = json.loads(result.content.decode('utf-8'))
            # report_uri = None
            # for task in tasks:
            #     if task.get('type') == 'rebalance' and task.get('status') == 'notRunning':
            #         report_uri = task.get('lastReportURI')
            #         break

            # if not report_uri:
            #     self.log.debug(f"No lastReportURI found in tasks on cluster {cluster.id}")
            #     return None

            # Step 2: Fetch the full rebalance report
            report_uri = f"https://{cluster.master.ip}:18091/logs/rebalanceReport"
            result = RestConnection(cluster.master).urllib_request(report_uri)
            if result.status_code != 200:
                return None
            report_stdout = result.content.decode('utf-8')

            return json.loads(report_stdout)

        except json.JSONDecodeError as e:
            self.log.debug(f"JSON parse error from instance {cluster.id}: {e}")
        except Exception as e:
            self.log.debug(f"Error fetching rebalance report from instance {cluster.id}: {e}")

        self.log.warning(f"Could not fetch rebalance report from any node in cluster {cluster.id}")
        return None

    def _analyze_rebalance_report(self, data, cluster_id):
        """
        Analyze the NS Server rebalance report and log a detailed timing breakdown.

        Produces a per-bucket breakdown of fusion mount, cache transfer (snapshot_waiting),
        DCP backfill, takeover, and persistence times as both absolute duration and
        percentage of the end-to-end rebalance time.

        :param data: Parsed rebalance report JSON dict
        :param cluster_id: Cluster ID for logging context
        """
        fmt = "%Y-%m-%dT%H:%M:%S.%fZ"

        stage_info = data.get("stageInfo", {})
        di = stage_info.get("data")
        if not di:
            self.log.warning(f"Rebalance report for cluster {cluster_id} has no 'data' stageInfo")
            return

        start_time_str = di.get("startTime")
        completed_time_str = di.get("completedTime")
        if not start_time_str or not completed_time_str:
            self.log.warning(f"Rebalance report for cluster {cluster_id} missing start/completed time")
            return

        try:
            t0 = datetime.strptime(start_time_str, fmt)
            t1 = datetime.strptime(completed_time_str, fmt)
        except ValueError as e:
            self.log.warning(f"Could not parse rebalance timestamps for cluster {cluster_id}: {e}")
            return

        e2e = (t1 - t0).total_seconds()
        if e2e <= 0:
            self.log.warning(f"Invalid E2E duration ({e2e}s) for cluster {cluster_id}")
            return

        details = di.get("details", {})
        if not details:
            self.log.info(f"Rebalance report for cluster {cluster_id}: E2E={self._fmt_time(e2e)}, no bucket details")
            return

        for bucket_name, bucket_data in details.items():
            # Fusion mount wall-clock time
            mv = bucket_data.get("mountingVolumes", {})
            mount_s = None
            if mv.get("startTime") and mv.get("completedTime"):
                try:
                    mount_s = (
                        datetime.strptime(mv["completedTime"], fmt)
                        - datetime.strptime(mv["startTime"], fmt)
                    ).total_seconds()
                except (ValueError, TypeError):
                    mount_s = None

            vbuckets = bucket_data.get("vbucketLevelInfo", {}).get("vbucketInfo", [])
            if not vbuckets:
                self.log.info(
                    f"Rebalance Report [{cluster_id}] Bucket={bucket_name}: "
                    f"E2E={self._fmt_time(e2e)}, no vbucket info"
                )
                continue

            # Find start of first vBucket move
            move_starts = []
            for vb in vbuckets:
                move_st = vb.get("move", {}).get("startTime")
                if isinstance(move_st, str):
                    try:
                        move_starts.append(datetime.strptime(move_st, fmt))
                    except ValueError:
                        pass

            if not move_starts:
                self.log.info(
                    f"Rebalance Report [{cluster_id}] Bucket={bucket_name}: "
                    f"E2E={self._fmt_time(e2e)}, no vBucket move start times"
                )
                continue

            first_move = min(move_starts)
            move_wall = (t1 - first_move).total_seconds()

            # Accumulate sums for weighted ratio
            sums = dict(move=0, backfill=0, snap=0, dcp_backfill=0, takeover=0, persist=0)
            snap_bf_ratios = []

            for vb in vbuckets:
                move_t = vb.get("move", {}).get("timeTaken")
                backfill_t = vb.get("backfill", {}).get("timeTaken")
                snap_t = vb.get("snapshot_waiting", {}).get("timeTaken")
                takeover_t = vb.get("takeover", {}).get("timeTaken")
                persist_t = vb.get("persistence", {}).get("timeTaken")
                if not move_t:
                    continue
                sums["move"] += move_t
                sums["backfill"] += backfill_t or 0
                sums["snap"] += snap_t or 0
                sums["takeover"] += takeover_t or 0
                sums["persist"] += persist_t or 0
                if backfill_t and snap_t is not None:
                    sums["dcp_backfill"] += backfill_t - snap_t
                if backfill_t and backfill_t > 0 and snap_t is not None:
                    snap_bf_ratios.append(snap_t / backfill_t)

            def weighted_wall(stage_sum):
                if sums["move"] == 0:
                    return 0.0
                return (stage_sum / sums["move"]) * move_wall

            # Build PrettyTable report
            table = PrettyTable()
            table.field_names = ["Stage", "Ratio", "Time", "% E2E"]
            table.align["Stage"] = "l"
            table.align["Ratio"] = "r"
            table.align["Time"] = "r"
            table.align["% E2E"] = "r"

            def add_row(label, stage_sum=None, fixed_s=None):
                if fixed_s is not None:
                    approx = fixed_s
                    ratio_col = ""
                else:
                    approx = weighted_wall(stage_sum)
                    ratio = stage_sum / sums["move"] if sums["move"] else 0
                    ratio_col = f"{ratio * 100:.1f}%"
                pct = f"{approx / e2e * 100:.1f}%" if e2e > 0 else "N/A"
                table.add_row([label, ratio_col, self._fmt_time(approx), pct])

            add_row("fusion mount", fixed_s=mount_s)
            add_row("snapshot_waiting (cache transfer)", sums["snap"])
            add_row("dcp_backfill (backfill-snapshot_waiting)", sums["dcp_backfill"])
            add_row("takeover", sums["takeover"])
            add_row("persistence", sums["persist"])

            # Summary row
            table.add_row(["---", "---", "---", "---"])
            table.add_row(["total (E2E)", "", self._fmt_time(e2e), "100.0%"])

            summary_lines = [
                f"Rebalance Report [{cluster_id}] Bucket={bucket_name}",
                f"  Start: {start_time_str}\n  End: {completed_time_str}\n  E2E: {self._fmt_time(e2e)}",
            ]
            if snap_bf_ratios:
                mean_sb = statistics.mean(snap_bf_ratios)
                median_sb = statistics.median(snap_bf_ratios)
                summary_lines.append(
                    f"  cache transfer / backfill  mean {mean_sb * 100:.1f}%  median {median_sb * 100:.1f}%"
                )
                if move_wall > 0:
                    summary_lines.append(
                        f"  avg concurrent vb moves    {sums['move'] / 1000 / move_wall:.1f}"
                    )

            self.log.info("\n".join(summary_lines) + f"\n{table}")

    def get_rebalance_transfer_summary(self, cluster, report=None):
        """
        Summarise how the last rebalance moved data: through fusion guest
        volumes, or by streaming documents over DCP.

        A fusion rebalance can mount guest volumes successfully and still copy
        everything over DCP when the mounted volume is empty (AV-147753 on the
        single-ASG branch: the accelerator writes to /data/<nodeId>/, FusionFS
        reads /data/, a missing directory counts as zero logs, the mount returns
        OK, and the vBucket is then backfilled from seqno 0). The rebalance
        report shows this as per-vBucket replicationInfo.inDocsTotal close to the
        full vBucket item count and a backfill time far above snapshot_waiting.
        With no writes during the rebalance, a genuine fusion move streams
        (almost) no documents.

        :param cluster: Cluster object
        :param report: Already-fetched rebalance report (optional)
        :return: {bucket: {"rebalance_method", "mounted_volume_count",
                           "moved_vbuckets", "dcp_docs_in", "backfill_ms",
                           "snapshot_waiting_ms"}}, or None if no report
        """
        data = report or self._fetch_rebalance_report(cluster)
        if not data:
            self.log.warning(f"No rebalance report available for cluster {cluster.id}")
            return None
        details = (data.get("stageInfo", {}).get("data") or {}).get("details") or {}
        summary = {}
        for bucket_name, bucket_data in details.items():
            mounted = (bucket_data.get("mountingVolumes") or {}).get("volumes") or {}
            entry = {
                "rebalance_method": bucket_data.get("rebalance_method"),
                "mounted_volume_count": sum(len(v or []) for v in mounted.values()),
                "moved_vbuckets": 0,
                "dcp_docs_in": 0,
                "backfill_ms": 0,
                "snapshot_waiting_ms": 0,
            }
            vbuckets = (bucket_data.get("vbucketLevelInfo") or {}).get("vbucketInfo") or []
            for vb in vbuckets:
                if not (vb.get("move") or {}).get("timeTaken"):
                    continue
                entry["moved_vbuckets"] += 1
                entry["backfill_ms"] += (vb.get("backfill") or {}).get("timeTaken") or 0
                entry["snapshot_waiting_ms"] += \
                    (vb.get("snapshot_waiting") or {}).get("timeTaken") or 0
                for repl in (vb.get("replicationInfo") or {}).values():
                    entry["dcp_docs_in"] += (repl or {}).get("inDocsTotal") or 0
            summary[bucket_name] = entry

        table = PrettyTable()
        table.field_names = ["Bucket", "Method", "Mounted GVs", "Moved vBs",
                             "DCP docs in", "Backfill (s)", "Snapshot wait (s)"]
        for name, e in summary.items():
            table.add_row([name, e["rebalance_method"], e["mounted_volume_count"],
                           e["moved_vbuckets"], e["dcp_docs_in"],
                           round(e["backfill_ms"] / 1000.0, 1),
                           round(e["snapshot_waiting_ms"] / 1000.0, 1)])
        self.log.info(f"Rebalance data-transfer summary for cluster {cluster.id}:\n{table}")
        return summary

    def log_rebalance_report(self, cluster):
        """
        Fetch and log the NS Server rebalance report for a cluster.

        Retrieves the latest rebalance report from the cluster via SSM and
        logs a detailed per-bucket timing breakdown including fusion mount,
        cache transfer, DCP backfill, takeover, and persistence stages.

        :param cluster: Cluster object
        """
        self.log.info(f"Fetching NS Server rebalance report for cluster {cluster.id}...")
        try:
            data = self._fetch_rebalance_report(cluster)
            if data:
                self._analyze_rebalance_report(data, cluster.id)
            else:
                self.log.warning(f"No rebalance report available for cluster {cluster.id}")
        except Exception as e:
            self.log.error(f"Failed to fetch/analyze rebalance report for cluster {cluster.id}: {e}")

    def log_node_disk_activity(self, cluster, start, end, label="", region="us-east-1"):
        """
        Log per-volume EBS activity (CloudWatch) for the cluster's current
        Couchbase nodes over [start, end] (aware datetimes): average read and
        write MB/s, average read latency, and average/peak queue length.

        This is what explains a slow restore or rebalance on a restored
        cluster: lazily loaded snapshot volumes show ~50-70 ms reads at a
        queue depth of ~1, and heavy post-restore background work shows up
        as hundreds of MB/s of writes with a queue of 10+. CloudWatch keeps
        the metrics after the cluster is gone, but the volume ids do not
        survive a restore that replaces the nodes, so log them now.

        Never raises.
        """
        try:
            session = self.fusion_aws_util.ec2.aws_session
            ec2 = session.client("ec2", region_name=region)
            cw = session.client("cloudwatch", region_name=region)
            instances = self.fusion_aws_util.ec2.list_instances(
                filters=self._server_node_filter(cluster))
            names = {}
            for inst in instances:
                tags = {t["Key"]: t["Value"] for t in inst.get("Tags", [])}
                names[inst["InstanceId"]] = (tags.get("Name")
                                             or inst.get("PrivateDnsName")
                                             or inst["InstanceId"])
            if not names:
                self.log.warning(f"[disk-activity] no Couchbase nodes found for {cluster.id}")
                return
            vols = ec2.describe_volumes(Filters=[{
                "Name": "attachment.instance-id", "Values": list(names)}]).get("Volumes", [])
            # Data and guest volumes only; the small root disks add noise.
            vols = [v for v in vols if (v.get("Size") or 0) >= 100]
            window = max(int((end - start).total_seconds()), 60)
            period = max(60, (window // 1440 // 60 + 1) * 60)

            def _sum(vol_id, metric, stat="Sum"):
                pts = cw.get_metric_statistics(
                    Namespace="AWS/EBS", MetricName=metric,
                    Dimensions=[{"Name": "VolumeId", "Value": vol_id}],
                    StartTime=start, EndTime=end, Period=period,
                    Statistics=[stat]).get("Datapoints", [])
                return [p[stat] for p in pts]

            table = PrettyTable()
            table.field_names = ["Node", "Volume", "GiB", "IOPS", "Read MB/s",
                                 "Write MB/s", "Read lat ms", "Queue avg", "Queue max"]
            for v in sorted(vols, key=lambda x: names.get(
                    x["Attachments"][0]["InstanceId"] if x.get("Attachments") else "", "")):
                vid = v["VolumeId"]
                node = names.get(v["Attachments"][0]["InstanceId"], "?") if v.get("Attachments") else "?"
                rb, wb = sum(_sum(vid, "VolumeReadBytes")), sum(_sum(vid, "VolumeWriteBytes"))
                ro, rt = sum(_sum(vid, "VolumeReadOps")), sum(_sum(vid, "VolumeTotalReadTime"))
                q = _sum(vid, "VolumeQueueLength", "Average")
                table.add_row([
                    node, vid, v.get("Size"), v.get("Iops"),
                    round(rb / window / 1e6, 1), round(wb / window / 1e6, 1),
                    round(rt / ro * 1000, 1) if ro else 0,
                    round(sum(q) / len(q), 1) if q else 0,
                    round(max(q), 1) if q else 0,
                ])
            self.log.info(
                f"[disk-activity] {label} cluster {cluster.id} "
                f"{start:%H:%M:%S}-{end:%H:%M:%S} UTC (CloudWatch, {period}s period):\n{table}")
        except Exception as e:
            self.log.warning(f"[disk-activity] could not read EBS metrics for {cluster.id}: {e}")

    def snapshot_fusion_s3_objects(self, cluster, bucket_name: str):
        """Record the fusion log-store objects of a bucket as {(key, etag)} with their location.

        Taken before a restore so verify_pre_restore_fusion_objects_purged() can check that
        cleanFusionBucket removed them, independent of whatever fusion re-uploads afterwards.

        :return: dict(s3_bucket, prefix, objects) or None if the fusion URI cannot be read
        """
        uri = self.get_fusion_s3_uri(cluster, bucket_name)
        if not uri:
            self.log.warning(f"No fusion S3 URI for cluster {cluster.id}, bucket {bucket_name}")
            return None
        parts = uri.split("?")[0].replace("s3://", "").split("/", 1)
        s3_bucket, prefix = parts[0], (parts[1] if len(parts) > 1 else "")
        objects = {(f["Key"], f["ETag"])
                   for f in self.fusion_aws_util.s3.list_files_in_bucket(s3_bucket, prefix=prefix)}
        self.log.info(f"Fusion S3 snapshot {s3_bucket}/{prefix}: {len(objects)} object(s) "
                      f"(cluster {cluster.id}, bucket {bucket_name})")
        return {"s3_bucket": s3_bucket, "prefix": prefix, "objects": objects}

    def verify_pre_restore_fusion_objects_purged(self, snapshot, timeout: int = 300) -> bool:
        """True once none of the objects in a pre-restore snapshot remain (same key AND etag).

        Objects fusion uploads after the restore (fusion is re-enabled and re-syncs the
        restored data) are new objects and are ignored; a same-named re-upload has a
        different etag. Requiring the whole prefix to be empty instead races that re-sync.
        """
        s3_bucket, prefix = snapshot["s3_bucket"], snapshot["prefix"]
        deadline = time.time() + timeout
        leftover = set()
        while True:
            current = {(f["Key"], f["ETag"])
                       for f in self.fusion_aws_util.s3.list_files_in_bucket(s3_bucket, prefix=prefix)}
            leftover = snapshot["objects"] & current
            self.log.info(f"Fusion S3 {s3_bucket}/{prefix}: {len(current)} object(s) now, "
                          f"{len(leftover)} of {len(snapshot['objects'])} pre-restore object(s) "
                          f"still present")
            if not leftover:
                return True
            if time.time() >= deadline:
                break
            time.sleep(30)
        self.log.error(f"{len(leftover)} pre-restore fusion object(s) still in {s3_bucket}/{prefix} "
                       f"after {timeout}s, e.g. {sorted(k for k, _ in leftover)[:5]}")
        return False

    def verify_fusion_bucket_empty_after_restore(self, cluster, bucket_name: str, timeout: int = 300) -> bool:
        """
        Verify the fusion S3 log-store bucket is empty after a restore operation.

        On restore, cleanFusionBucket() purges all objects from the target cluster's
        fusion S3 bucket. This method polls until the bucket is empty or times out.

        :param cluster: Cluster object with .id attribute
        :param bucket_name: Couchbase bucket name to check
        :param timeout: Max seconds to wait for the bucket to become empty
        :return: True if the fusion S3 bucket is empty within the timeout
        """
        uri = self.get_fusion_s3_uri(cluster, bucket_name)
        if not uri:
            self.log.warning(
                f"No fusion S3 URI for cluster {cluster.id}, bucket {bucket_name} - skipping empty check"
            )
            return False

        uri_clean = uri.split("?")[0]
        parts = uri_clean.replace("s3://", "").split("/", 1)
        if len(parts) < 1 or not parts[0]:
            self.log.error(f"Cannot parse fusion S3 URI: {uri}")
            return False

        s3_bucket = parts[0]
        prefix = parts[1] if len(parts) > 1 else ""

        deadline = time.time() + timeout
        while time.time() < deadline:
            size_info = self.fusion_aws_util.s3.get_bucket_size(s3_bucket, prefix=prefix)
            file_count = size_info.get("file_count", 0)
            total_mb = size_info.get("total_size_mb", 0)
            self.log.info(
                f"Fusion S3 bucket {s3_bucket}/{prefix}: {file_count} files, {total_mb} MB "
                f"(cluster {cluster.id}, bucket {bucket_name})"
            )
            if file_count == 0:
                self.log.info(
                    f"Fusion S3 bucket is empty for cluster {cluster.id}, "
                    f"bucket {bucket_name} - cleanFusionBucket confirmed"
                )
                return True
            time.sleep(30)

        self.log.error(
            f"Fusion S3 bucket {s3_bucket}/{prefix} not empty after {timeout}s for "
            f"cluster {cluster.id}, bucket {bucket_name}"
        )
        return False
