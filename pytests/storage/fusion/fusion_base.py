import ast
from collections import deque
from copy import deepcopy
import datetime
import json
import os
import random
import subprocess
import threading
import time

from BucketLib.bucket import Bucket
from TestInput import TestInputServer
from basetestcase import BaseTestCase
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.fusion.fusion_api import FusionRestAPI
from cb_tools.cbstats import Cbstats
from rebalance_utils.rebalance_util import RebalanceUtil
from shell_util.remote_connection import RemoteMachineShellConnection
from custom_exceptions.exception import RebalanceFailedException
from cb_constants import CbServer
from typing import Dict, Set


nfs_server_remove = """
                    systemctl stop nfs-kernel-server;
                    apt remove --purge -y nfs-kernel-server nfs-common rpcbind;
                    apt autoremove -y;
                    rm -rf /etc/exports /var/lib/nfs /etc/idmapd.conf /data/nfs/share;
                    rm -rf /root/nfs_scripts;
                    rm -rf /data/nfs
                    """

nfs_client_remove = """
            umount -lf /mnt/nfs/share;
            sed -i '/nfs/d' /etc/fstab;
            systemctl stop nfs-client.target;
            systemctl disable nfs-client.target;
            apt remove --purge -y nfs-common rpcbind || yum remove -y nfs-utils rpcbind || dnf remove -y nfs-utils rpcbind || zypper remove -y nfs-client rpcbind;
            apt autoremove -y;
            rm -rf /etc/idmapd.conf /var/lib/nfs;
            ps aux | grep nfs | awk '{print $2}' | xargs kill -9 || true;
            rm -rf /root/nfs_scripts;
            rm -rf /mnt/nfs;
            """

class FusionBase(BaseTestCase):
    def setUp(self):
        super(FusionBase, self).setUp()

        if self.fusion_log_store_uri and self.fusion_log_store_uri.startswith("s3://"):
            self.log_store = "s3"
        else:
            self.log_store = "nfs"

        self.s3_run_prefix = None

        # Oldest still-live doc key. Workloads that retire a prefix of the
        # keyspace (see run_continuous_workload) advance this so read/validate
        # helpers skip the deleted docs instead of reporting them as misses.
        self.deleted_upto = 0

        # Item count checks (verify_item_count). The count can take a while
        # to settle after a rebalance, so the overall timeout stays long, but
        # a count that stops moving without matching fails after the stall
        # window instead of burning the whole timeout. 0 disables it.
        self.item_count_timeout = int(self.input.param("item_count_timeout",
                                                       1200))
        self.item_count_stall_timeout = int(self.input.param(
            "item_count_stall_timeout", 300)) or None
        # Set when an item count check fails, so the tearDown health check
        # doesn't wait on the same mismatch a second time.
        self.item_count_failed = False

        if self.fusion_test:
            self.nfs_server_ip = self.input.param("nfs_server_ip", "172.23.219.42")
            self.nfs_server_path = self.input.param("nfs_server_path", "/data/nfs/share/buckets")

            self.skip_fusion_setup = self.input.param("skip_fusion_setup", False)

            # Virtual env path for rebalance script execution on the remote node
            self.venv_path = "/root/myenv"

            # This is where all the fusion scripts (rebalance, accelerator, config file) will be stored
            self.fusion_scripts_dir = "/root/fusion"

            # This is where all the NFS scripts (client setup, server setup) will be stored
            self.nfs_scripts_dir = "/root/nfs_scripts"

            self.nfs_server = TestInputServer()
            self.nfs_server.ip = self.nfs_server_ip
            self.nfs_server.ssh_username = "root"
            self.nfs_server.ssh_password = "couchbase"

            self.script_path = os.path.abspath(__file__)
            self.local_test_path = os.path.dirname(self.script_path)

            self.log.info(f"Full script path: {self.script_path}")
            self.log.info(f"Test file directory: {self.local_test_path}")
            split_path = self.local_test_path.split("/")

            self.local_scripts_path = "/" + os.path.join("/".join(split_path[1:4]), "scripts", "fusion_scripts")
            self.log.info(f"Local scripts path: {self.local_scripts_path}")

            self.fusion_output_dir = "/" + os.path.join("/".join(split_path[1:4]), "fusion_output")
            self.log.info(f"Fusion output dir = {self.fusion_output_dir}")
            subprocess.run(f"mkdir -p {self.fusion_output_dir}", shell=True, executable="/bin/bash")

            ip_cmd = """ip -o -4 addr show scope global | awk '{split($4,a,"/"); print a[1]}'"""
            result = subprocess.run(ip_cmd, shell=True, executable="/bin/bash", capture_output=True, text=True)
            self.slave_ip = result.stdout.strip()
            self.log.info(f"Slave IP = {self.slave_ip}")

            self.client_share_dir = self.input.param("client_share_dir", "share")
            self.nfs_server_path = f"/data/nfs/{self.client_share_dir}/buckets"

            if not self.skip_fusion_setup:
                self.setup_nfs_server_new()

                th_arr1 = list()
                th_arr2 = list()

                for nfs_client in self.cluster.servers:
                    th1 = threading.Thread(target=self.setup_nfs_client_new, args=[nfs_client])
                    th2 = threading.Thread(target=self.copy_scripts_to_nodes, args=[nfs_client])
                    th1.start()
                    th2.start()
                    th_arr1.append(th1)
                    th_arr2.append(th2)

                for th in th_arr1:
                    th.join()

                for th in th_arr2:
                    th.join()

                self.nfs_server_path = f"/data/nfs/{self.client_share_dir}/buckets"

            else:
                self.log.info("Skipping NFS Set Up")
                # Still push the Fusion scripts: skip_fusion_setup is the
                # dispatcher default, and without this the nodes kept
                # running whatever run_fusion_rebalance.py an earlier setup
                # left there (8.5.0-1596 300370 ran an older copy than the
                # repo's), so script fixes never took effect.
                copy_threads = [
                    threading.Thread(target=self.copy_scripts_to_nodes,
                                     args=[client])
                    for client in self.cluster.servers]
                for th in copy_threads:
                    th.start()
                for th in copy_threads:
                    th.join()
                for client in self.cluster.servers:
                    df_cmd = "df -H"
                    ssh = RemoteMachineShellConnection(client)
                    o, e = ssh.execute_command(df_cmd)
                    self.log.info(f"NFS client mount on {client.ip} = {o}")
                    ssh.disconnect()
                self.log.info("Deleting contents on log store")
                ssh = RemoteMachineShellConnection(self.nfs_server)
                nfs_base_path = "/".join(self.nfs_server_path.split("/")[:-1])
                nfs_cleanup_cmd = f"rm -rf {nfs_base_path}/*"
                self.log.info(f"Executing CMD: {nfs_cleanup_cmd}")
                o, e = ssh.execute_command(nfs_cleanup_cmd)
                ssh.disconnect()

            self.log.info(f"NFS Server path: {self.nfs_server_path}")

            self.monitor = True
            self.crash_loop = False

            self.retry_get_process_num = self.input.param("retry_get_process_num", 3000)

            self.num_nodes_to_rebalance_in = self.input.param("num_nodes_to_rebalance_in", 0)
            self.num_nodes_to_rebalance_out = self.input.param("num_nodes_to_rebalance_out", 0)
            self.num_nodes_to_swap_rebalance = self.input.param("num_nodes_to_swap_rebalance", 0)

            self.upsert_iterations = self.input.param("upsert_iterations", 1)
            self.read_iterations = self.input.param("read_iterations", 1)
            self.validate_docs = self.input.param("validate_docs", True)
            self.read_ops_rate = self.input.param("read_ops_rate", 10000)
            self.num_docs_to_validate = self.input.param("num_docs_to_validate", 1000000)
            self.rebalance_num_docs = self.input.param("rebalance_num_docs", 1000000)
            self.read_process_concurrency = self.input.param("read_process_concurrency", 8)
            self.validate_batch_size = self.input.param("validate_batch_size", 500000)
            self.rebalance_ops_rate = self.input.param("rebalance_ops_rate", 10000)
            self.validate_uploaders_are_active = self.input.param("validate_uploaders_are_active", True)
            # Some tests intentionally induce migration failures (e.g. disk-full
            # during extent migration); they set this flag to skip the migration
            # failure check in validate_fusion_health() during tearDown.
            self.skip_migration_failure_check = self.input.param("skip_migration_failure_check", False)
            # Some tests (e.g. log corruption tests) intentionally leave the
            # cluster/data in a state where the full fusion health check
            # (item count, read-back validation, DU-size checks) does not
            # apply; they set this flag to skip validate_fusion_health()
            # entirely during tearDown.
            self.skip_fusion_health_check = self.input.param("skip_fusion_health_check", False)

            self.spare_nodes = list()

            # Enable diag/eval on non-local hosts for all servers
            self.log.info("Enabling diag/eval on non-local hosts for all servers")
            for server in self.cluster.servers:
                shell = RemoteMachineShellConnection(server)
                output, error = shell.enable_diag_eval_on_non_local_hosts()
                shell.disconnect()
            self.reb_plan_uuids = list()

        else:
            self.log.info("Skipping Fusion SetUp")

    def tearDown(self):
        health_check_error = None
        if self.fusion_test:
            # Capture (don't raise) any fusion health check failure so that the
            # remaining teardown steps (S3 cleanup, coredump check, NFS cleanup,
            # cluster shutdown in super().tearDown()) still run. The failure is
            # re-raised at the very end so the test is still reported as failed.
            if getattr(self, 'skip_fusion_health_check', False):
                self.log.info("Skipping fusion health check (skip_fusion_health_check enabled)")
            else:
                try:
                    self.validate_fusion_health()
                except Exception as e:
                    health_check_error = e
                    self.log.error(f"Fusion health check failed during tearDown, "
                                   f"continuing with remaining teardown: {e}")
            if getattr(self, 'fusion_s3_test', False) and self.s3_run_prefix:
                _, content = FusionRestAPI(self.cluster.master).get_fusion_status()
                if content["state"] != "disabled":
                    self.disable_fusion()
                cleanup_uri = self.fusion_log_store_uri.rstrip("/") + "/"
                cleanup_cmd = f"aws s3 rm {cleanup_uri} --recursive"
                self.log.info(f"Cleaning up S3 run directory: {cleanup_cmd}")
                ssh = RemoteMachineShellConnection(self.cluster.master)
                o, e = ssh.execute_command(cleanup_cmd)
                ssh.disconnect()
                self.log.info(f"S3 cleanup output: {o}, error: {e}")
        super(FusionBase, self).tearDown()
        if health_check_error is not None:
            raise health_check_error

    def setup_nfs_server(self):

        self.log.info(f"Setting up NFS on server: {self.nfs_server.ip}")

        shell = RemoteMachineShellConnection(self.nfs_server)

        # Remove existing packages and dependencies
        self.log.info(f"Removing NFS packages on the server: {self.nfs_server.ip}")
        output, error = shell.execute_command(nfs_server_remove)
        shell.log_command_output(output, error)

        self.sleep(20, "Wait after removing packages")

        # Create required directories
        create_dir_cmd = f"mkdir -p {self.nfs_scripts_dir}"
        o, e = shell.execute_command(create_dir_cmd)

        # Copy over nfs server script
        self.log.info(f"Copying over NFS server script to server: {self.nfs_server.ip}")
        copy_cmd = 'sshpass -p "{2}" scp -o StrictHostKeyChecking=no' \
                    ' {3}/setup_server.sh root@{0}:{1}/setup_server.sh'\
                        .format(self.nfs_server.ip, self.nfs_scripts_dir, "couchbase", self.local_scripts_path)
        subprocess.run(copy_cmd, shell=True, executable="/bin/bash")

        # Provide execute permissions to the script and run it
        self.log.info(f"Running NFS server setup on {self.nfs_server.ip}")
        permissions_cmd = f"chmod +x {self.nfs_scripts_dir}/setup_server.sh; bash {self.nfs_scripts_dir}/setup_server.sh"
        o, e = shell.execute_command(permissions_cmd)
        shell.log_command_output(o, e)

        self.sleep(20, "Wait after setting up NFS server")

        shell.disconnect()


    def setup_nfs_client(self, client):

        self.log.info(f"Setting up NFS client on server: {client.ip}")

        ssh = RemoteMachineShellConnection(client)

        # Remove existing packages and dependencies
        self.log.info("Removing NFS client packages")
        o, e = ssh.execute_command(nfs_client_remove)

        self.sleep(30, "Wait after removing packages on client")

        df_cmd = "df -H"
        o, e = ssh.execute_command(df_cmd)
        self.log.info(f"After removing NFS client mount on {client.ip} = {o}")

        self.log.info(f"Creating NFS script directory on server: {client.ip}")
        create_cmd = f"mkdir -p {self.nfs_scripts_dir}"
        o, e = ssh.execute_command(create_cmd)

        # Copy over nfs server script
        self.log.info(f"Copying over NFS client setup script to: {client.ip}")
        copy_cmd = 'sshpass -p "{2}" scp -o StrictHostKeyChecking=no' \
                    ' {3}/setup_client_mount.sh root@{0}:{1}/setup_client_mount.sh'\
                        .format(client.ip, self.nfs_scripts_dir, "couchbase", self.local_scripts_path)
        subprocess.run(copy_cmd, shell=True, executable="/bin/bash")

        # Provide execute permissions to the script and run it
        self.log.info(f"Running NFS client script on server: {client.ip}")
        permissions_cmd = f"chmod +x {self.nfs_scripts_dir}/setup_client_mount.sh; bash {self.nfs_scripts_dir}/setup_client_mount.sh {self.nfs_server.ip}"
        o, e = ssh.execute_command(permissions_cmd)

        self.sleep(30, "Wait after setting up NFS client")

        o, e = ssh.execute_command(df_cmd)
        self.log.info(f"After mouting NFS client on {client.ip} = {o}")

        ssh.disconnect()


    def setup_nfs_server_new(self):

        shell = RemoteMachineShellConnection(self.nfs_server)

        # Create required directories
        create_dir_cmd = f"mkdir -p {self.nfs_scripts_dir}"
        o, e = shell.execute_command(create_dir_cmd)

        # Copy over nfs server script
        self.log.info(f"Copying over NFS server script to server: {self.nfs_server.ip}")
        copy_cmd = 'sshpass -p "{2}" scp -o StrictHostKeyChecking=no' \
                    ' {3}/setup_server_new.sh root@{0}:{1}/setup_server_new.sh'\
                    .format(self.nfs_server.ip, self.nfs_scripts_dir, "couchbase", self.local_scripts_path)
        subprocess.run(copy_cmd, shell=True, executable="/bin/bash")

        # Provide execute permissions to the script and run it
        self.log.info(f"Running NFS server setup on {self.nfs_server.ip}")
        run_cmd = f"chmod +x {self.nfs_scripts_dir}/setup_server_new.sh; bash {self.nfs_scripts_dir}/setup_server_new.sh"
        self.log.info(f"Server Setup CMD: {run_cmd}")
        o, e = shell.execute_command(run_cmd)
        self.log.info(f"Output = {o}, Error = {e}")

        self.sleep(20, "Wait after setting up NFS server")

        new_share_dir = None
        for line in o:
            if line.startswith("NEW_SHARE_DIR="):
                new_share_dir = line.split("=", 1)[1].strip()
                break
        self.log.info(f"New Shared dir = {new_share_dir}")
        self.client_share_dir = new_share_dir.split("/")[-1]
        self.log.info(f"Client shared dir = {self.client_share_dir}")

        shell.disconnect()


    def setup_nfs_client_new(self, client):

        self.log.info(f"Setting up NFS client on server: {client.ip}")

        ssh = RemoteMachineShellConnection(client)

        # Remove existing packages and dependencies
        self.log.info("Removing NFS client packages")
        o, e = ssh.execute_command(nfs_client_remove)

        self.sleep(30, "Wait after removing packages on client")

        df_cmd = "df -H"
        o, e = ssh.execute_command(df_cmd)
        self.log.info(f"After removing NFS client mount on {client.ip} = {o}")

        self.log.info(f"Creating NFS script directory on server: {client.ip}")
        create_cmd = f"mkdir -p {self.nfs_scripts_dir}"
        o, e = ssh.execute_command(create_cmd)

        # Copy over nfs server script
        self.log.info(f"Copying over NFS client setup script to: {client.ip}")
        copy_cmd = 'sshpass -p "{2}" scp -o StrictHostKeyChecking=no' \
                    ' {3}/setup_client_mount_new.sh root@{0}:{1}/setup_client_mount_new.sh'\
                        .format(client.ip, self.nfs_scripts_dir, "couchbase", self.local_scripts_path)
        subprocess.run(copy_cmd, shell=True, executable="/bin/bash")

        # Provide execute permissions to the script and run it
        self.log.info(f"Running NFS client script on server: {client.ip}")
        run_cmd = f"chmod +x {self.nfs_scripts_dir}/setup_client_mount_new.sh; bash {self.nfs_scripts_dir}/setup_client_mount_new.sh {self.nfs_server.ip} {self.client_share_dir}"
        self.log.info(f"Client Setup CMD: {run_cmd}")
        o, e = ssh.execute_command(run_cmd)

        self.sleep(30, "Wait after setting up NFS client")

        o, e = ssh.execute_command(df_cmd)
        self.log.info(f"After mouting NFS client on {client.ip} = {o}")

        ssh.disconnect()

    def copy_scripts_to_nodes(self, client):

        self.log.info(f"Copying Fusion Scripts to server: {client.ip}")

        ssh = RemoteMachineShellConnection(client)

        remove_dir_cmd = f"rm -rf {self.fusion_scripts_dir}"
        o, e = ssh.execute_command(remove_dir_cmd)

        create_dir_cmd = f"mkdir -p {self.fusion_scripts_dir}"
        o, e = ssh.execute_command(create_dir_cmd)

        for script in ["run_fusion_rebalance.py", "run_local_accelerator.sh", "config.json"]:
            self.log.info(f"Copying script: {script} on server: {client.ip}")
            copy_cmd = 'sshpass -p "{2}" scp -o StrictHostKeyChecking=no' \
                ' {4}/{3} root@{0}:{1}/{3}'\
                .format(client.ip, self.fusion_scripts_dir, "couchbase", script, self.local_scripts_path)
            subprocess.run(copy_cmd, shell=True, executable="/bin/bash")

            self.log.info(f"Providing executable permission to {script}")
            permissions_cmd = f"chmod +x {self.fusion_scripts_dir}/{script}"
            o, e = ssh.execute_command(permissions_cmd)

        ssh.disconnect()

    def get_bucket_uuid(self, bucket):

        rest_client = BucketRestApi(self.cluster.master)
        status, json_parsed = rest_client.get_bucket_info(bucket)
        if status:
            bucket_uuid = json_parsed["uuid"]

        return bucket_uuid

    def get_kvstore_directories(self, bucket):

        kvstore_dirs = list()
        bucket_uuid = self.get_bucket_uuid(bucket.name)
        self.log.info(f"Bucket UUID: {bucket_uuid}")

        for kvstore in range(int(bucket.numVBuckets)):
            kvstore_path = f"{self.nfs_server_path}/kv/{bucket_uuid}/kvstore-{kvstore}"
            kvstore_dirs.append(kvstore_path)

        return kvstore_dirs

    def parse_du_output(self, du_output):
        """
        Parse du -sh output and return size in bytes.
        Example: "35G /data/nfs/share25/buckets/" -> 35 * 1024^3
        """
        if not du_output:
            return 0
        size_str = du_output[0].split()[0]
        multipliers = {'K': 1024, 'M': 1024**2, 'G': 1024**3, 'T': 1024**4}
        if size_str[-1] in multipliers:
            return float(size_str[:-1]) * multipliers[size_str[-1]]
        elif size_str.isdigit():
            return int(size_str)
        else:
            try:
                return float(size_str[:-1]) * multipliers.get(size_str[-1].upper(), 1)
            except (ValueError, KeyError):
                return 0

    def _get_local_bucket_du(self, bucket, bucket_uuid):
        """Sum of `du -sb <data_path>/<bucket_uuid>` over the cluster's
        nodes. Nodes where du prints nothing are logged and skipped."""
        local_data_du = 0
        du_cmd = f"du -sb {os.path.join(self.data_path, bucket_uuid)}"
        for server in self.cluster.nodes_in_cluster:
            shell = RemoteMachineShellConnection(server)
            o, e = shell.execute_command(du_cmd)
            shell.disconnect()
            node_du = self._parse_du_bytes(o)
            if node_du is None:
                self.log.warning(
                    f"[validate_fusion_health] Bucket '{bucket.name}' "
                    f"node={server.ip}: no local DU from '{du_cmd}'. "
                    f"Output: {o}, error: {e}")
                continue
            local_data_du += node_du
        return local_data_du

    @staticmethod
    def _parse_du_bytes(du_output):
        """Bytes from `du -sb` output (first field of the first line), or
        None when du printed nothing usable (path missing, permission
        error)."""
        try:
            return int(du_output[0].split()[0])
        except (IndexError, ValueError):
            return None

    def parse_s3_human_size(self, size_str):
        """
        Convert an AWS --human-readable size string to bytes.
        Handles '4.5 GiB', '1.2 MiB', '512 KiB', '1 Byte' / '3 Bytes'
        and decimal variants (KB/MB/GB).
        """
        units = {
            'B': 1, 'BYTE': 1, 'BYTES': 1,
            'KB': 1000, 'KIB': 1024,
            'MB': 1000 ** 2, 'MIB': 1024 ** 2,
            'GB': 1000 ** 3, 'GIB': 1024 ** 3,
            'TB': 1000 ** 4, 'TIB': 1024 ** 4,
        }
        parts = size_str.strip().split()
        if len(parts) == 2:
            try:
                value = float(parts[0])
                unit = parts[1].upper().rstrip('S')
                return int(value * units.get(unit, 1))
            except (ValueError, KeyError):
                return 0
        try:
            return int(float(size_str.strip()))
        except (ValueError, TypeError):
            return 0

    def get_log_store_du(self):
        """
        Return (output, error, size_bytes) for log store disk usage.
        Supports both NFS (du -sh on nfs_server) and S3 (aws s3 ls on
        cluster master) backends, selected via self.log_store.
        """
        if self.log_store == "s3":
            s3_path = self.fusion_log_store_uri
            if not s3_path.endswith("/"):
                s3_path += "/"
            cmd = (f"aws s3 ls {s3_path} --recursive --human-readable "
                   f"--summarize | tail -n 2")
            ssh = RemoteMachineShellConnection(self.cluster.master)
            o, e = ssh.execute_command(cmd)
            ssh.disconnect()
            self.log.info(f"S3 log store DU check, Output = {o}, Error = {e}")
            size_bytes = 0
            for line in o:
                if "Total Size" in line:
                    size_str = line.split("Total Size:")[-1].strip()
                    size_bytes = self.parse_s3_human_size(size_str)
                    break
            return o, e, size_bytes

        ssh = RemoteMachineShellConnection(self.nfs_server)
        o, e = ssh.execute_command(f"du -sh {self.nfs_server_path}")
        ssh.disconnect()
        self.log.info(f"NFS path DU check, Output = {o}, Error = {e}")
        size_bytes = self.parse_du_output(o)
        return o, e, size_bytes

    def get_timestamp_dirs(self, ssh, dir):

        cmd = f"date +%s; stat -c '%s %Y %n' {dir}/*"
        output, _ = ssh.execute_command(cmd)
        timestamp = int(output[0].strip())

        log_dict = dict()
        for line in output[1:]:
            line_split = line.strip().split(" ")
            log_file = line_split[-1].split("/")[-1]
            if "tmp" in log_file:
                continue
            log_file_size = int(line_split[0])
            timestamp = int(line_split[1])
            log_dict[log_file] = [log_file_size, timestamp]

        return timestamp, log_dict

    def monitor_kvstores(self, bucket, dir, interval=1, validate=False):

        ssh = RemoteMachineShellConnection(self.nfs_server)

        ssh2 = RemoteMachineShellConnection(self.cluster.master)

        kvstore_num = int(dir.split("-")[1])
        self.kvstore_stats[bucket][kvstore_num]["term"] = -1
        self.kvstore_stats[bucket][kvstore_num]["checkpointLogID"] = list()
        self.kvstore_stats[bucket][kvstore_num]["leases"] = list()
        self.kvstore_stats[bucket][kvstore_num]["file_creation"] = deque([], maxlen=5)
        self.kvstore_stats[bucket][kvstore_num]["file_deletion"] = deque([], maxlen=5)

        self.kvstore_violations[bucket][kvstore_num]["file_creation"] = list()
        self.kvstore_violations[bucket][kvstore_num]["file_deletion"] = list()
        self.kvstore_violations[bucket][kvstore_num]["file_size"] = list()
        self.kvstore_violations[bucket][kvstore_num]["file_name"] = list()


        i = 0
        tmp_arr = dir.split("/")
        for i in range(len(tmp_arr)):
            if tmp_arr[i] == "buckets":
                break

        volume_name = "/".join(tmp_arr[i+1:])
        chronicle_cmd = '/opt/couchbase/bin/fusion/metadata_dump --uri "chronicle://localhost:8091" --volume-id "' + volume_name + '"'
        self.log.debug(f"Chronicle cmd = {chronicle_cmd}")

        prev_log_files = list()

        while self.monitor:
            curr_timestamp, curr_log_dict = self.get_timestamp_dirs(ssh, dir)

            o, e = ssh2.execute_command(chronicle_cmd)
            json_str = "\n".join(o)
            try:
                stat = json.loads(json_str)
                if stat["term"] != self.kvstore_stats[bucket][kvstore_num]["term"]:
                    self.kvstore_stats[bucket][kvstore_num]["term"] = stat["term"]
                if len(self.kvstore_stats[bucket][kvstore_num]["checkpointLogID"]) == 0 or \
                    (len(self.kvstore_stats[bucket][kvstore_num]["checkpointLogID"]) > 0 and \
                    stat["checkpoint"]["logID"] != self.kvstore_stats[bucket][kvstore_num]["checkpointLogID"][-1][0]):
                    self.kvstore_stats[bucket][kvstore_num]["checkpointLogID"].append([stat["checkpoint"]["logID"], curr_timestamp])
                if stat["leases"] != self.kvstore_stats[bucket][kvstore_num]["leases"]:
                    self.kvstore_stats[bucket][kvstore_num]["leases"] = stat["leases"]
            except Exception as e:
                self.log.debug(e)

            curr_log_files = list(curr_log_dict.keys())
            # Do a set difference to see if any log files have been added/deleted
            curr_log_files_set = set(curr_log_files)
            prev_log_files_set = set(prev_log_files)

            # This tells us what files have been added
            diff1 = curr_log_files_set - prev_log_files_set
            # This tells us if any log files have been deleted
            diff2 = prev_log_files_set - curr_log_files_set

            if len(diff1) != 0:
                for file in list(diff1):
                    file_creation_timestamp = curr_log_dict[file][1]
                    log_file_size = curr_log_dict[file][0]
                    if validate:
                        # Timestamp validation
                        if len(self.kvstore_stats[bucket][kvstore_num]["file_creation"]) > 0:
                            prev_timestamp = self.kvstore_stats[bucket][kvstore_num]["file_creation"][-1][1]
                            time_diff = curr_timestamp-prev_timestamp
                            if time_diff > self.fusion_upload_interval:
                                self.kvstore_violations[bucket][kvstore_num]["file_creation"].append([file, prev_timestamp, curr_timestamp, time_diff])

                            # Log Size Validation. A segment may overshoot
                            # MaxLogSize only to absorb a trailing extent,
                            # never past 2x (config.h :: Config::MaxLogSize).
                            # min() with the standing 100MB ceiling keeps that
                            # ceiling unchanged at the 1GB default and only
                            # ever tightens it for a smaller MaxLogSize.
                            size_limit = min(2 * self.fusion_max_log_size,
                                             104857600)
                            if log_file_size > size_limit:
                                self.kvstore_violations[bucket][kvstore_num]["file_size"].append([file, log_file_size])

                            # Log file naming validation
                            prev_file_name = self.kvstore_stats[bucket][kvstore_num]["file_creation"][-1][0]
                            expected_log_name = "log-" + str(self.kvstore_stats[bucket][kvstore_num]["term"]) + "." + str(int(prev_file_name.split(".")[1]) + 1)
                            if file != expected_log_name:
                                self.kvstore_violations[bucket][kvstore_num]["file_name"].append([file, expected_log_name])

                    self.kvstore_stats[bucket][kvstore_num]["file_creation"].append([file, file_creation_timestamp, log_file_size])

            if len(diff2) != 0:
                for file in list(diff2):
                    log_file_checkpoint = self.kvstore_stats[bucket][kvstore_num]["checkpointLogID"][-1][0]
                    self.kvstore_stats[bucket][kvstore_num]["file_deletion"].append([file, log_file_checkpoint, curr_timestamp])
                    if validate:
                        checkpoint_log_id = int(log_file_checkpoint.split(".")[1])
                        log_file_delete_num = int(file.split(".")[1])
                        if log_file_delete_num >= checkpoint_log_id:
                            self.kvstore_violations[bucket][kvstore_num]["file_deletions"].append([file, log_file_checkpoint])

            prev_log_files = curr_log_files
            time.sleep(interval)

        ssh.disconnect()
        ssh2.disconnect()

    def start_monitor_dir(self, validate=False):

        monitor_threads = list()

        for bucket in self.cluster.buckets:
            kvstore_dirs = self.get_kvstore_directories(bucket)

            for dir in kvstore_dirs:
                self.log.debug(f"Bucket: {bucket}, Monitoring dir: {dir} for log file creation/deletion and chronicle metadata updates")
                monitor_th = threading.Thread(target=self.monitor_kvstores, args=[bucket.name, dir, 1, validate])
                monitor_threads.append(monitor_th)
                monitor_th.start()

        return monitor_threads

    def monitor_extent_migration(self, server, bucket, duration=18000, interval=2):

        ssh = RemoteMachineShellConnection(server)

        cbstats_cmd = f"/opt/couchbase/bin/cbstats localhost:11210 all -b {bucket.name} -u Administrator -p password | grep fusion | grep -E 'migrated|migration'"

        self.log.info(f"Monitoring extent migration on server: {server.ip} for bucket: {bucket.name}\n{cbstats_cmd}")

        start_time = time.time()
        end_time = start_time + duration

        stat_dict = dict()
        zero_retry_count = 0

        while time.time() < end_time:
            try:
                o, e = ssh.execute_command(cbstats_cmd)
                for stat in o:
                    k = stat.split(":")[0].strip()
                    v = int(stat.split(":")[1].strip())
                    stat_dict[k] = v
                self.log.debug(f"Extent Migration stats on {server.ip} :{stat_dict}")

                if int(stat_dict['ep_fusion_migration_total_bytes']) == 0:
                    zero_retry_count += 1
                    if zero_retry_count == 10:
                        self.log.info(f"No extent migration is taking place on {server.ip}:{bucket.name}")
                        break
                    continue

                extent_migration_percent = round((stat_dict['ep_fusion_migration_completed_bytes'] / stat_dict['ep_fusion_migration_total_bytes']) * 100, 2)
                self.log.info(f"Extent Migration Progress: {extent_migration_percent}% "
                    f"({stat_dict['ep_fusion_migration_completed_bytes']} / {stat_dict['ep_fusion_migration_total_bytes']})")
                if stat_dict['ep_fusion_migration_completed_bytes'] == stat_dict['ep_fusion_migration_total_bytes']:
                    self.log.info(f"Extent migration complete on node: {server.ip}")
                    break

            except Exception as e:
                self.log.info(f"Waiting for cbstats on {server.ip}")
            time.sleep(interval)

        ssh.disconnect()

    def calculate_guest_volume_monitor_timeout(self, buffer_seconds=1800, default_duration=1800):
        """
        Computes a dynamic timeout for monitor_active_guest_volumes() from the
        total log store size (summed across all nodes in cluster and buckets)
        and the currently configured fusion_migration_rate_limit (bytes/sec),
        plus a fixed buffer.
        """
        total_log_store_size = 0
        for server in self.cluster.nodes_in_cluster:
            cbstats_obj = Cbstats(server)
            for bucket in self.cluster.buckets:
                try:
                    result = cbstats_obj.all_stats(bucket.name)
                    total_log_store_size += int(result.get("ep_fusion_log_store_data_size", 0))
                except Exception as exc:
                    self.log.warning(f"[GUEST VOLUMES] Failed to fetch log store size on "
                                     f"{server.ip} for bucket {bucket.name}: {exc}")

        if not self.fusion_migration_rate_limit:
            self.log.warning("[GUEST VOLUMES] fusion_migration_rate_limit is 0/unset; "
                             f"falling back to default timeout of {default_duration}s")
            return default_duration

        migration_time = total_log_store_size / self.fusion_migration_rate_limit
        timeout = int(migration_time) + buffer_seconds
        self.log.info(f"[GUEST VOLUMES] total_log_store_size={total_log_store_size} bytes, "
                      f"fusion_migration_rate_limit={self.fusion_migration_rate_limit} bytes/s, "
                      f"estimated_migration_time={migration_time:.1f}s, "
                      f"buffer={buffer_seconds}s, timeout={timeout}s")
        return timeout

    def monitor_active_guest_volumes(self, duration=1800, interval=30, consecutive_empty_required=3):
        fusion_rest = FusionRestAPI(self.cluster.master)

        start_time = time.time()
        end_time = start_time + duration
        seen_volumes = False
        consecutive_empty = 0

        self.log.info(f"[GUEST VOLUMES] Starting monitor (max duration: {duration}s, poll interval: {interval}s)")

        while time.time() < end_time:
            status, content = fusion_rest.get_active_guest_volumes()
            elapsed = round(time.time() - start_time, 1)
            self.log.info(f"[GUEST VOLUMES] elapsed={elapsed}s | Active Guest Volumes: {content}")

            if status:
                all_guests = []
                for guests in content.values():
                    all_guests.extend(guests)

                if all_guests:
                    seen_volumes = True
                    consecutive_empty = 0
                    self.log.info(f"[GUEST VOLUMES] Guests still present: {content}")
                else:
                    if seen_volumes:
                        consecutive_empty += 1
                        self.log.info(f"[GUEST VOLUMES] No guests present "
                                      f"({consecutive_empty}/{consecutive_empty_required} "
                                      f"consecutive empty checks)")
                        if consecutive_empty >= consecutive_empty_required:
                            self.log.info(f"[GUEST VOLUMES] All guest volumes drained. Total time: {elapsed}s")
                            break
                    else:
                        self.log.info("[GUEST VOLUMES] No guest volumes yet, waiting for initial population.")

            time.sleep(interval)
        else:
            elapsed = round(time.time() - start_time, 1)
            self.log.warning(f"[GUEST VOLUMES] Monitor timed out after {elapsed}s without all volumes draining")


    def run_rebalance(self, output_dir, rebalance_count=1, rebalance_sleep_time=120,
                      rebalance_master=False, replica_update=False, skip_file_linking=False,
                      wait_for_rebalance_to_complete=True, force_sync_during_sleep=False, stop_before_rebalance=False,
                      min_storage_size=None, skip_add_nodes=False, manifest_parts = 20,
                      add_nodes=[], remove_nodes=[], log_store="nfs",
                      guest_storage_dest_path=None, log_store_uri=None,
                      rate_limit=None, snapshot_lifetime_sec=None,
                      expect_rebalance_failure=False):

        # Populate spare nodes list
        self.spare_nodes = [n for n in self.cluster.servers if n not in self.cluster.nodes_in_cluster]
        self.log.info(f"Spare nodes = {self.spare_nodes}")

        current_nodes_str = ""
        for node in self.cluster.nodes_in_cluster:
            current_nodes_str += node.ip + ","
        current_nodes_str = current_nodes_str[:-1]
        self.log.info(f"Current nodes str = {current_nodes_str}")

        new_master = self.cluster.master

        if add_nodes or remove_nodes:

            modified_old_str = ""

            for node in self.cluster.nodes_in_cluster:
                if node not in remove_nodes:
                    modified_old_str += node.ip + ","

            modified_old_str = modified_old_str[:-1]

            new_nodes_to_add = ",".join(server.ip for server in add_nodes)

            new_node_str = ",".join(s for s in (modified_old_str, new_nodes_to_add) if s)

        else:

            if self.num_nodes_to_rebalance_in > 0:
                new_node_str = current_nodes_str

                new_node_counter = 0
                for node in self.spare_nodes:
                    new_node_str += "," + node.ip
                    new_node_counter += 1
                    if new_node_counter == self.num_nodes_to_rebalance_in:
                        break

                self.spare_nodes = self.spare_nodes[self.num_nodes_to_rebalance_in:]

                self.log.info(f"Spare nodes: {self.spare_nodes}")

            elif self.num_nodes_to_rebalance_out > 0:

                if not rebalance_master:
                    nodes_to_rebalance_out = list()
                    for node in self.cluster.nodes_in_cluster:
                        if node.ip != self.cluster.master.ip:
                            nodes_to_rebalance_out.append(node.ip)
                            self.spare_nodes.append(node)
                            if len(nodes_to_rebalance_out) == self.num_nodes_to_rebalance_out:
                                break

                else:
                    self.log.info(f"Cluster master = {self.cluster.master}")
                    nodes_to_rebalance_out = [self.cluster.master.ip]
                    self.spare_nodes.append(self.cluster.master)
                    tmp_server_list = [server for server in self.cluster.nodes_in_cluster
                                    if server.ip != self.cluster.master.ip]
                    self.log.info(f"Temp Server list = {tmp_server_list}")
                    for node in tmp_server_list:
                        if len(nodes_to_rebalance_out) == self.num_nodes_to_rebalance_out:
                            break
                        nodes_to_rebalance_out.append(node.ip)
                        self.spare_nodes.append(node)

                    # Update cluster.master
                    for server in tmp_server_list:
                        if server.ip not in nodes_to_rebalance_out:
                            self.cluster.master = server
                            break
                    self.log.info(f"New master = {self.cluster.master}")

                self.log.info(f"Nodes to rebalance out = {nodes_to_rebalance_out}")

                new_node_str = ""
                for server in self.cluster.nodes_in_cluster:
                    if server.ip not in nodes_to_rebalance_out:
                        new_node_str += server.ip + ","
                new_node_str = new_node_str[:-1]

                self.log.info(f"Spare nodes = {self.spare_nodes}")

            elif self.num_nodes_to_swap_rebalance > 0:

                self.log.info(f"Spare nodes = {self.spare_nodes}")
                nodes_to_add = self.spare_nodes[:self.num_nodes_to_swap_rebalance]
                self.log.info(f"Nodes to add: {nodes_to_add}")
                self.spare_nodes = self.spare_nodes[self.num_nodes_to_swap_rebalance:]
                self.log.info(f"Spare nodes = {self.spare_nodes}")

                if self.num_nodes_to_swap_rebalance == len(self.cluster.nodes_in_cluster):

                    new_master = nodes_to_add[0]
                    new_node_str = ""
                    for new_node in nodes_to_add:
                        new_node_str += new_node.ip + ","
                    new_node_str = new_node_str[:-1]

                    self.spare_nodes = self.cluster.nodes_in_cluster
                    self.log.info(f"Spare nodes = {self.spare_nodes}")

                else:

                    if not rebalance_master:
                        nodes_to_swap = list()
                        for node in self.cluster.nodes_in_cluster:
                            if node.ip != self.cluster.master.ip:
                                nodes_to_swap.append(node.ip)
                                self.spare_nodes.append(node)
                                if len(nodes_to_swap) == self.num_nodes_to_swap_rebalance:
                                    break
                        self.log.info(f"Nodes to swap = {nodes_to_swap}")

                    else:
                        self.log.info(f"Cluster master = {self.cluster.master}")
                        nodes_to_swap = [self.cluster.master.ip]
                        self.spare_nodes.append(self.cluster.master)
                        tmp_server_list = [server for server in self.cluster.nodes_in_cluster
                                        if server.ip != self.cluster.master.ip]
                        for node in tmp_server_list:
                            if len(nodes_to_swap) == self.num_nodes_to_swap_rebalance:
                                break
                            nodes_to_swap.append(node.ip)
                            self.spare_nodes.append(node)
                        self.log.info(f"Nodes to swap = {nodes_to_swap}")

                        # Update cluster.master
                        for server in tmp_server_list:
                            if server.ip not in nodes_to_swap:
                                self.cluster.master = server
                                break
                        self.log.info(f"New master = {self.cluster.master}")

                    new_node_str = ""
                    for server in self.cluster.nodes_in_cluster:
                        if server.ip not in nodes_to_swap:
                            new_node_str += server.ip + ","
                    new_node_str = new_node_str[:-1]
                    for new_node in nodes_to_add:
                        new_node_str += "," + new_node.ip

                    self.log.info(f"Spare nodes = {self.spare_nodes}")

            else:
                new_node_str = current_nodes_str

        self.log.info(f"New nodes str = {new_node_str}")

        fusion_rebalance_setup = True
        setup_errors = ""
        fusion_rebalance_result = True

        # Create a virtual environment and install necessary packages
        commands = f"""
        rm -rf {self.venv_path}
        python3 -m venv {self.venv_path}
        source {self.venv_path}/bin/activate
        pip install --upgrade pip
        pip install paramiko requests
        python3 {self.fusion_scripts_dir}/run_fusion_rebalance.py --current-nodes {current_nodes_str} --new-nodes {new_node_str} --env local --config {self.fusion_scripts_dir}/config.json --sleep-time {rebalance_sleep_time} --reb-count {rebalance_count} --manifest-parts {manifest_parts} --log-store {log_store} --case-number {self.case_number}
        """

        if replica_update:
            commands = commands.rstrip() + " --replica-update"
        if skip_file_linking:
            commands = commands.rstrip() + " --skip-file-linking"
        if force_sync_during_sleep:
            commands = commands.rstrip() + " --force-sync-during-sleep"
        if stop_before_rebalance:
            commands = commands.rstrip() + " --stop-before-rebalance"
        if min_storage_size is not None:
            commands = commands.rstrip() + f" --min-storage-size {min_storage_size}"
        if skip_add_nodes:
            commands = commands.rstrip() + " --skip-add-nodes"
        if guest_storage_dest_path is not None:
            commands = commands.rstrip() + f" --guest-storage-dest-path {guest_storage_dest_path}"
        # An explicit override (e.g. a cloned cluster pointed at a new log
        # store) wins; otherwise fall back to the configured URI for s3.
        effective_log_store_uri = log_store_uri
        if effective_log_store_uri is None and log_store == "s3":
            effective_log_store_uri = self.fusion_log_store_uri
        if effective_log_store_uri is not None:
            commands = commands.rstrip() + f" --log-store-uri {effective_log_store_uri}"
        if rate_limit is not None:
            commands = commands.rstrip() + f" --rate-limit {rate_limit}"
        if snapshot_lifetime_sec is not None:
            commands = commands.rstrip() + f" --snapshot-lifetime-sec {snapshot_lifetime_sec}"

        ssh = RemoteMachineShellConnection(self.cluster.master)
        self.log.info(f"Running fusion rebalance: {commands}")
        o, e = ssh.execute_command(commands, timeout=18000)
        self.log.info(f"Output = {o[-50:]}, Error = {e}")

        plan_uuid = None
        involved_nodes_list = None

        if stop_before_rebalance:
            for line in o:
                if line.startswith("PLAN_UUID="):
                    plan_uuid = line.split("=", 1)[1].strip()
                if line.startswith("INVOLVED_NODES="):
                    involved_nodes_str = line.split("=", 1)[1].strip()
                    involved_nodes_list = involved_nodes_str.split(",")

            self.log.info(f"Extracted plan_uuid: {plan_uuid}")
            self.log.info(f"Extracted involved_nodes: {involved_nodes_list}")

        self.fusion_rebalance_output = os.path.join(output_dir, "fusion_stdout_test{}_{}.log".format(str(self.case_number), str(rebalance_count)))
        self.fusion_rebalance_error = os.path.join(output_dir, "fusion_stderr_test{}_{}.log".format(str(self.case_number), str(rebalance_count)))

        with open(self.fusion_rebalance_output, "w") as fp:
            for line in o:
                fp.write(line + "\n")
            fp.close()

        with open(self.fusion_rebalance_error, "w") as fp:
            for line in e:
                fp.write(line + "\n")
            fp.close()

        ssh.disconnect()

        # Monitor rebalance progress, and wait until it's done
        if wait_for_rebalance_to_complete and not stop_before_rebalance:
            self.start_time = time.time()
            self.sleep(10, "Wait before checking rebalance progress")
            try:
                rebalance_result = RebalanceUtil(self.cluster).monitor_rebalance(progress_count=10000)
                if not rebalance_result:
                    fusion_rebalance_result = False
            except Exception as ex:
                self.log.error(f"Fusion Rebalance failed: {ex}")
                fusion_rebalance_result = False

        # Parse Fusion error logs to look for any failures/issues.
        # Exclude known benign noise: transient DNS blips and pip/venv bootstrap
        # network retries (pip prints WARNING/ConnectTimeoutError lines while
        # retrying, then succeeds via cache). A terminal pip failure (e.g.
        # "ERROR: Could not install packages" / "No matching distribution")
        # does NOT match these and is still flagged.
        self.log.info("Parsing Fusion Error logs to look for issues/failures")
        ignore_patterns = [
            "Temporary failure in name resolution",
            "unable to resolve host",
            "warning",
            # pip / venv bootstrap network retries (later succeed via cache)
            r"Retrying \(Retry",
            "ConnectTimeoutError",
            "ReadTimeoutError",
            "Connection to pypi.org timed out",
            "connection broken by",
        ]
        ignore_regex = "|".join(ignore_patterns)
        grep_cmd = (
            f"grep -iE 'error|failed|exception|traceback|fatal|panic' {self.fusion_rebalance_error} "
            f"| grep -viE '{ignore_regex}'"
        )
        result = subprocess.run(grep_cmd, shell=True, executable="/bin/bash", capture_output=True, text=True)
        output = result.stdout.strip()
        error = result.stderr.strip()
        self.log.info(f"Output = {output}, Error = {error}")
        if output or error:
            self.log.error("Found ERROR logs during Fusion rebalance automation")
            fusion_rebalance_setup = False
            # Keep the lines for the failure message below
            setup_errors = (output or error)[-2000:]
            # 8.5.0-1510 swap_rebalance_loop: the only matching line was
            # "Error during rebalance automation:" with nothing after it,
            # so the failure said nothing. Add the tail of the script's own
            # output, where the per-node accelerator lines are.
            if len(setup_errors.split(":", 1)[-1].strip()) < 10:
                tail = [line for line in (o + e)[-40:]
                        if "unable to resolve host" not in line]
                setup_errors += (" | last lines of the rebalance automation "
                                 "output: " + " || ".join(tail))[-3000:]

        nodes_to_monitor = list()
        ssh = RemoteMachineShellConnection(self.cluster.master)
        reb_plan_path = os.path.join(self.fusion_scripts_dir, "reb_plan_test{}_{}.json".format(str(self.case_number), str(rebalance_count)))
        cat_cmd = f"cat {reb_plan_path}"
        plan_o, plan_e = ssh.execute_command(cat_cmd)
        json_str = "\n".join(plan_o)
        try:
            data = json.loads(json_str)
        except ValueError:
            ssh.disconnect()
            # No plan means the automation failed before prepareRebalance
            # (8.5.0-1510 failover_expired_items: addNode returned 400 and
            # the test then failed on 'Expecting value: line 1 column 1').
            # Report the automation's error instead of the JSON error.
            self.fail(f"Fusion rebalance automation produced no readable "
                      f"rebalance plan at {reb_plan_path} (output: "
                      f"{plan_o[:5]}, error: {plan_e}). Automation errors: "
                      f"{setup_errors or 'none found'}")
        self.reb_plan_uuids.append(data['planUUID'])
        involved_nodes = list(data['nodes'].keys())
        node_ips_to_monitor = set([node.split("@", 1)[1] for node in involved_nodes])
        self.log.info(f"Node IPs to monitor = {node_ips_to_monitor}")
        for server in self.cluster.servers:
            if server.ip in node_ips_to_monitor:
                nodes_to_monitor.append(server)
        ssh.disconnect()

        # Save rebalance plan on the slave to artifact it
        self.log.info("Copying over rebalance plan from nodes to slave")
        copy_cmd = 'sshpass -p "{0}" scp -o StrictHostKeyChecking=no root@{1}:{2} {3}/'\
                .format("couchbase", self.cluster.master.ip, reb_plan_path, output_dir)
        self.log.info(f"Copy CMD: {copy_cmd}")
        subprocess.run(copy_cmd, shell=True, executable="/bin/bash")

        rebalance_failed_or_errored = (not fusion_rebalance_setup) or \
            (not fusion_rebalance_result and not stop_before_rebalance)

        if expect_rebalance_failure:
            # The caller intentionally induced a failure (e.g. log corruption).
            # A failure / ERROR logs ARE the expected outcome, so they pass;
            # but a clean rebalance means the corruption was NOT caught, which
            # is itself a bug -> fail.
            if rebalance_failed_or_errored:
                self.log.info("Fusion rebalance failed / reported ERROR logs "
                              "as expected (expect_rebalance_failure=True) -- "
                              "not failing the test")
            else:
                self.fail("Expected the Fusion rebalance to fail/error (e.g. "
                          "due to intentional log corruption) but it completed "
                          "cleanly with no ERROR logs -- the failure was not "
                          "caught")
        else:
            if not fusion_rebalance_setup:
                self.fail(f"Error during Fusion Rebalance setup: "
                          f"{setup_errors}")
            if not fusion_rebalance_result and not stop_before_rebalance:
                self.fail("Error during Fusion Rebalance")

        # Updating nodes_in_cluster after rebalance
        self.cluster.nodes_in_cluster = list()
        new_node_set = set(new_node_str.split(","))
        for server in self.cluster.servers:
            if server.ip in new_node_set:
                self.cluster.nodes_in_cluster.append(server)
        self.cluster.kv_nodes = self.cluster.nodes_in_cluster
        self.cluster.master = new_master

        self.log.info(f"Nodes in cluster = {self.cluster.nodes_in_cluster}")
        self.log.info(f"KV Nodes = {self.cluster.kv_nodes}")

        if not stop_before_rebalance and wait_for_rebalance_to_complete:
            return nodes_to_monitor
        else:
            return nodes_to_monitor, current_nodes_str, new_node_str

    def log_store_rebalance_cleanup(self, nodes, rebalance_count=1):

        ssh = RemoteMachineShellConnection(self.nfs_server)

        cleanup_cmd = f"rm -rf /data/nfs/{self.client_share_dir}/fusion-manifests"
        o, e = ssh.execute_command(cleanup_cmd)
        self.log.info(f"Executing CMD: {cleanup_cmd}, O = {o}, E = {e}")

        for node in nodes:
            cleanup_cmd = f"rm -rf /data/nfs/{self.client_share_dir}/guest_storage/ns_1@{node.ip}/reb{rebalance_count}"
            o, e = ssh.execute_command(cleanup_cmd)
            self.log.info(f"Executing CMD: {cleanup_cmd}, O = {o}, E = {e}")

        ssh.disconnect()

    def pause_crashing(self):
        """Pause the memcached-kill loop for a no-crash phase (e.g. rebalance).

        No-op if the crash loop was never armed. The paused loop finishes any
        in-flight sleep and then blocks at the top of the next iteration until
        resume_crashing() is called.
        """
        crash_allowed = getattr(self, "crash_allowed", None)
        if crash_allowed is not None:
            self.log.info("Pausing memcached crash loop")
            crash_allowed.clear()

    def resume_crashing(self):
        """Resume the memcached-kill loop after a no-crash phase."""
        crash_allowed = getattr(self, "crash_allowed", None)
        if crash_allowed is not None:
            self.log.info("Resuming memcached crash loop")
            crash_allowed.set()

    def kill_memcached_on_nodes(self, interval):

        # Gate that lets callers pause crashing during phases where killing
        # memcached is undesirable (e.g. rebalance). Set => crashing allowed.
        if getattr(self, "crash_allowed", None) is None:
            self.crash_allowed = threading.Event()
            self.crash_allowed.set()

        shell_dict = dict()
        for node in self.cluster.servers:
            shell_dict[node] = RemoteMachineShellConnection(node)

        self.crash_loop = True
        while self.crash_loop:
            # Block here while crashing is paused. Re-check crash_loop after
            # waking so teardown can unblock and stop the loop.
            self.crash_allowed.wait()
            if not self.crash_loop:
                break

            for node, shell in shell_dict.items():
                # Stop mid-round if a pause was requested (e.g. rebalance
                # started) so no further kills land during the paused phase.
                if not self.crash_allowed.is_set():
                    break
                self.log.info(f"Killing memcached on {node.ip}")
                shell.kill_memcached()

            self.sleep(interval, "Sleep before killing memcached")


    def get_cbstats_all_stats(self, node, bucket_name, retries=3, retry_delay=5):
        """cbstats.all_stats() with retries, for use alongside crash_during_test

        A concurrent memcached kill on `node` can make the underlying cbstats
        call fail even though the node is healthy moments later, so retry a
        few times before giving up.
        """
        last_exception = None
        for attempt in range(1, retries + 1):
            try:
                return Cbstats(node).all_stats(bucket_name)
            except Exception as e:
                last_exception = e
                self.log.warning(f"cbstats all_stats failed for node {node.ip}, "
                                 f"bucket {bucket_name} (attempt {attempt}/{retries}): {e}")
                if attempt < retries:
                    self.sleep(retry_delay, "Wait before retrying cbstats")
        raise last_exception


    def get_fusion_uploader_info(self, buckets=None):
        """Fetch fusion uploader assignment for every VB in each bucket.

        Populates two dicts:

        fusion_uploader_dict  — how many VBs each node is the uploader for:
            {
                "bucket-1": {
                    "ns_1@172.23.221.10": 512,
                    "ns_1@172.23.221.11": 512
                }
            }

        fusion_vb_uploader_map  — per-VB uploader node and current term:
            {
                "bucket-1": {
                    0:    {"node": "172.23.221.10", "term": 3},
                    1:    {"node": "172.23.221.11", "term": 3},
                    ...
                    1023: {"node": "172.23.221.10", "term": 3}
                }
            }

        "node" is the bare IP (the "ns_1@" prefix is stripped).
        "term" is the Raft term at which the uploader was elected.
        A "node" value of None means no uploader is currently assigned for that VB.
        """

        self.fusion_uploader_dict = dict()
        self.fusion_vb_uploader_map = dict()

        buckets = buckets if buckets is not None else self.cluster.buckets

        for bucket in buckets:
            if bucket.storageBackend == Bucket.StorageBackend.couchstore:
                continue
            self.fusion_uploader_dict[bucket.name] = dict()
            self.fusion_vb_uploader_map[bucket.name] = dict()
            status, content = ClusterRestAPI(self.cluster.master).diag_eval('ns_bucket:get_fusion_uploaders("{}").'.format(bucket.name))

            if status:
                raw_str = content.decode("utf-8")

                tuple_str = raw_str.replace("{", "(").replace("}", ")").replace("undefined", "None")

                parsed_list = ast.literal_eval(tuple_str)

                vb_no = 0
                for node in parsed_list:
                    if node[0] in self.fusion_uploader_dict[bucket.name]:
                        self.fusion_uploader_dict[bucket.name][node[0]] += 1
                    else:
                        self.fusion_uploader_dict[bucket.name][node[0]] = 1

                    self.fusion_vb_uploader_map[bucket.name][vb_no] = dict()
                    if node[0] != None:
                        self.fusion_vb_uploader_map[bucket.name][vb_no]["node"] = node[0].split("@")[1]
                    else:
                        self.fusion_vb_uploader_map[bucket.name][vb_no]["node"] = node[0]
                    self.fusion_vb_uploader_map[bucket.name][vb_no]["term"] = int(node[1])
                    vb_no += 1

        self.log.info(f"Fusion Uploader Distribution = {self.fusion_uploader_dict}")
        self.log.info(f"Fusion VB Uploader Map = {self.fusion_vb_uploader_map}")


    def verify_uploaders_are_active(self):
        """Check that each uploader VB is an active VB on its uploader node.

        Logs a warning for any VB where the designated uploader node holds it
        as a replica instead of an active copy, which would indicate a
        post-rebalance inconsistency.
        """
        self.log.info(f"Fetching VB Uploader Map")
        self.get_fusion_uploader_info()
        self.log.info(f"Validating that the uploaders are active VBs")
        inactive_counts = {}
        for bucket in self.cluster.buckets:
            if bucket.name not in self.fusion_vb_uploader_map:
                continue

            # Group uploader VBs by node IP to minimise Cbstats connections
            node_to_vbs = {}
            for vb_no, info in self.fusion_vb_uploader_map[bucket.name].items():
                node_ip = info.get("node")
                if node_ip is None:
                    continue
                node_to_vbs.setdefault(node_ip, []).append(vb_no)

            for node_ip, uploader_vbs in node_to_vbs.items():
                server = next(
                    (s for s in self.cluster.nodes_in_cluster if s.ip == node_ip),
                    None
                )
                if server is None:
                    self.log.warning(
                        f"[UPLOADER VALIDATION] bucket={bucket.name}: "
                        f"uploader node {node_ip} not found in current cluster nodes"
                    )
                    continue

                cbstats = Cbstats(server)
                active_vbs = cbstats.vbucket_list(bucket.name, "active")
                cbstats.disconnect()

                active_count = 0
                for vb_no in uploader_vbs:
                    if vb_no not in active_vbs:
                        self.log.warning(
                            f"[UPLOADER VALIDATION] bucket={bucket.name}, vb={vb_no}: "
                            f"uploader node {node_ip} does NOT hold this VB as active "
                            f"(likely a replica). Uploader should always be on the active copy."
                        )
                    else:
                        active_count += 1
                non_active = len(uploader_vbs) - active_count
                inactive_counts[bucket.name] = inactive_counts.get(bucket.name, 0) + non_active
                self.log.info(
                    f"[UPLOADER VALIDATION] bucket={bucket.name}, node={node_ip}: "
                    f"{active_count}/{len(uploader_vbs)} uploader VBs are active"
                )

        return inactive_counts

    def verify_fusion_reupload_optimized(self, prev_uploader_map, new_uploader_map, rebalance_count):
        """Verify whether a VB re-uploaded from scratch after a rebalance.

        Unlike verify_fusion_reupload() which detects re-uploads by comparing
        Raft terms, this version uses the rebalance plan to determine intent:

        For every VB whose uploader node has changed:
          1. Look up the new uploader node in the reb_plan["nodes"] dict.
             - reb_plan node keys are in "ns_1@<ip>" format; the uploader map
               stores the bare IP, so we match by the IP suffix.
          2. If the new uploader node is NOT in reb_plan at all → re-upload
             from scratch (the node had no snapshot handed to it).
          3. If the node IS in reb_plan, search its snapshot list for a
             volumeID matching "kv/<bucket_uuid>/kvstore-<vb_no>".
             - volumeID NOT found → no snapshot was transferred → re-upload
               from scratch.
             - volumeID found → snapshot was transferred, NOT a re-upload
               from scratch.

        reb_plan sample (one node entry):
            {
                "planUUID": "4e46328c...",
                "nodes": {
                    "ns_1@172.23.216.33": [
                        {
                            "volumeID": "kv/<bucket_uuid>/kvstore-0",
                            ...
                        },
                        {
                            "volumeID": "kv/<bucket_uuid>/kvstore-1",
                            ...
                        }
                    ]
                }
            }

        Returns a dict mapping bucket name to the list of VB numbers that
        were confirmed as re-uploads from scratch.
        """
        reb_plan_path = os.path.join(
            self.fusion_output_dir, f"reb_plan_test{self.case_number}_{rebalance_count}.json"
        )
        self.log.info(f"[REUPLOAD] Reading rebalance plan from: {reb_plan_path}")
        with open(reb_plan_path, "r") as f:
            reb_plan = json.load(f)

        # Build a lookup: bare_ip -> list of volumeIDs present in the plan
        # reb_plan node keys are "ns_1@<ip>"; extract the IP portion.
        plan_node_volumes = {}
        for node_key, snapshots in reb_plan.get("nodes", {}).items():
            node_ip = node_key.split("@")[1] if "@" in node_key else node_key
            plan_node_volumes[node_ip] = {s["volumeID"] for s in snapshots}

        self.log.info(f"Plan Node Volumes: {plan_node_volumes}")

        reupload_count_dict = {}

        for bucket in self.cluster.buckets:
            reupload_count_dict[bucket.name] = []

            for vb_no in range(bucket.numVBuckets):
                prev_node = prev_uploader_map[bucket.name][vb_no]["node"]
                new_node = new_uploader_map[bucket.name][vb_no]["node"]
                prev_term = prev_uploader_map[bucket.name][vb_no]["term"]
                new_term = new_uploader_map[bucket.name][vb_no]["term"]

                if prev_term == new_term:
                    self.log.info(
                        f"[REUPLOAD] bucket={bucket.name}, vb={vb_no}: "
                        f"Uploader unchanged, no re-upload concern"
                    )
                    continue

                # Uploader has moved — check if the new node had a snapshot
                if new_node is None:
                    self.log.info(
                        f"[REUPLOAD] bucket={bucket.name}, vb={vb_no}: "
                        f"no uploader assigned after rebalance"
                    )
                    continue

                expected_volume_id = f"kv/{bucket.uuid}/kvstore-{vb_no}"

                if new_node not in plan_node_volumes:
                    self.log.info(
                        f"[REUPLOAD] bucket={bucket.name}, vb={vb_no}: "
                        f"new uploader {new_node} not in reb_plan — re-upload from scratch"
                    )
                    reupload_count_dict[bucket.name].append(vb_no)
                elif expected_volume_id not in plan_node_volumes[new_node]:
                    self.log.info(
                        f"[REUPLOAD] bucket={bucket.name}, vb={vb_no}: "
                        f"volumeID '{expected_volume_id}' missing from reb_plan entry "
                        f"for {new_node} — re-upload from scratch"
                    )
                    reupload_count_dict[bucket.name].append(vb_no)
                else:
                    self.log.debug(
                        f"[REUPLOAD] bucket={bucket.name}, vb={vb_no}: "
                        f"snapshot transferred to {new_node}, NOT a re-upload from scratch"
                    )

        for bucket_name, vbs in reupload_count_dict.items():
            self.log.info(
                f"[REUPLOAD] bucket={bucket_name}: "
                f"{len(vbs)} VB(s) re-uploaded from scratch: {vbs}"
            )

        return reupload_count_dict

    def check_vb_movement_to_existing_nodes(self, rebalance_count, nodes_before_rebalance):
        """After a rebalance-in, check how many VBs moved to nodes that
        already existed in the cluster (instead of only going to new nodes).

        Uses the rebalance plan to identify volume transfers.  For each node
        in reb_plan["nodes"], if the node was already in the cluster before
        the rebalance, every volume assigned to it represents a VB that moved
        *within* the existing cluster rather than to a newly added node.

        Args:
            rebalance_count: iteration number (to locate the reb_plan JSON).
            nodes_before_rebalance: list of server objects that were in the
                cluster BEFORE the rebalance-in.

        Returns:
            dict: {existing_node_ip: [list of volumeIDs]} for nodes that
                  received VBs despite already being in the cluster.
        """
        reb_plan_path = os.path.join(
            self.fusion_output_dir, f"reb_plan_test{self.case_number}_{rebalance_count}.json"
        )
        self.log.info(f"[VB_MOVEMENT] Reading rebalance plan: {reb_plan_path}")
        with open(reb_plan_path, "r") as f:
            reb_plan = json.load(f)

        existing_ips = {n.ip for n in nodes_before_rebalance}
        self.log.info(f"[VB_MOVEMENT] Existing node IPs before rebalance: {existing_ips}")

        existing_node_vbs = {}
        total_existing = 0
        total_new = 0

        for node_key, snapshots in reb_plan.get("nodes", {}).items():
            node_ip = node_key.split("@")[1] if "@" in node_key else node_key
            volume_ids = [s["volumeID"] for s in snapshots]

            if node_ip in existing_ips:
                existing_node_vbs[node_ip] = volume_ids
                total_existing += len(volume_ids)
                self.log.info(
                    f"[VB_MOVEMENT] Existing node {node_ip}: "
                    f"{len(volume_ids)} VB(s) moved in — {volume_ids}"
                )
            else:
                total_new += len(volume_ids)
                self.log.info(
                    f"[VB_MOVEMENT] New node {node_ip}: "
                    f"{len(volume_ids)} VB(s) assigned (expected)"
                )

        self.log.info(
            f"[VB_MOVEMENT] Summary — VBs to new nodes: {total_new}, "
            f"VBs moved within existing nodes: {total_existing}"
        )

        return existing_node_vbs, total_existing, total_new

    def get_memory_usage(self):
        """
        Local wrapper for get_memory_footprint() that returns the memory value.
        Uses the existing base class method but ensures we get the return value.
        """
        out = subprocess.Popen(['ps', 'v', '-p', str(os.getpid())], stdout=subprocess.PIPE).communicate()[0].split(b'\n')
        vsz_index = out[0].split().index(b'RSS')
        mem = float(out[1].split()[vsz_index]) / 1024
        self.log.debug(f"Memory footprint: {mem} MB")
        return mem

    def execute_fusion_workflow_after_magma_test(self):
        """
        Executes the complete fusion workflow after magma test completion.

        This method encapsulates the standard post-magma fusion operations:
        1. Captures pre-fusion rebalance resource usage (memory and disk)
        2. Executes fusion rebalance operation
        3. Monitors extent migration across nodes
        4. Validates post-fusion state and compares resource usage

        This function eliminates code duplication across all fusion test methods
        by centralizing the common fusion workflow steps.

        Returns:
            None

        Raises:
            Exception: If any step in the fusion workflow fails
        """
        # Step 1: Capture pre-fusion rebalance resource usage
        self.log.info("Capturing pre-fusion rebalance resource usage")
        pre_fusion_disk = {}
        pre_fusion_memory = self.get_memory_usage()

        for bucket in self.cluster.buckets:
            pre_fusion_disk[bucket.name] = self.get_disk_usage(bucket)
            self.log.info(f"Pre-fusion rebalance disk usage for {bucket.name}: {pre_fusion_disk[bucket.name]}")

        self.log.info(f"Pre-fusion rebalance memory usage: {pre_fusion_memory} MB")

        # Step 1.5: Baseline item count. A mismatch here is the magma test's
        # bookkeeping (or the base test itself), not the Fusion rebalance,
        # and checking it first tells the two apart.
        self.verify_item_count(stage="before the Fusion rebalance")

        # Step 2: Execute fusion rebalance
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1)

        self.log.info("Fusion rebalance completed successfully")

        # Step 3: Monitor extent migration after rebalance
        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        # Step 3.5: Log Fusion storage consistency stats
        self.log.info("Collecting Fusion storage consistency stats")
        self.log_fusion_storage_stats()

        # Step 4: Validate item counts after fusion operations
        self.log.info("Starting post-fusion validation")
        self.verify_item_count(
            stage="after the Fusion rebalance",
            failure_hint="The count matched before the rebalance, so the "
                         "Fusion rebalance / extent migration changed it: "
                         "possible data loss or resurrected docs (MB "
                         "candidate)")

        # Step 5: Validate resource usage after fusion operations
        self.log.info("Validating post-fusion resource usage")
        post_fusion_memory = self.get_memory_usage()

        for bucket in self.cluster.buckets:
            post_fusion_disk = self.get_disk_usage(bucket)
            self.log.info(f"Post-fusion disk usage for {bucket.name}: {post_fusion_disk}")

            # Compare with pre-fusion usage
            if bucket.name in pre_fusion_disk:
                disk_diff = [post - pre for post, pre in zip(post_fusion_disk, pre_fusion_disk[bucket.name])]
                self.log.info(f"Disk usage change for {bucket.name}: {disk_diff} MB [kvstore, wal, keyTree, seqTree]")

        memory_diff = post_fusion_memory - pre_fusion_memory
        self.log.info(f"Post-fusion memory usage: {post_fusion_memory} MB")
        self.log.info(f"Memory usage change: {memory_diff} MB")

        self.log.info("Post-fusion validation completed successfully")

    def log_fusion_storage_stats(self):
        """
        Logs Fusion storage consistency stats for analysis.
        Compares NFS actual storage vs Fusion's internal tracking.
        """

        self.log.info("=" * 60)
        self.log.info("FUSION STORAGE CONSISTENCY STATS")
        self.log.info("=" * 60)

        for bucket in self.cluster.buckets:
            self.log.info(f"Analyzing bucket: {bucket.name}")

            # Get NFS actual storage size
            try:
                bucket_uuid = self.get_bucket_uuid(bucket.name)
                nfs_bucket_path = f"{self.nfs_server_path}/kv/{bucket_uuid}"

                ssh = RemoteMachineShellConnection(self.nfs_server)
                du_cmd = f"du -sb {nfs_bucket_path}"
                output, error = ssh.execute_command(du_cmd)
                ssh.disconnect()

                if output and len(output) > 0:
                    nfs_actual_size = int(output[0].split()[0])
                    self.log.info(f"  NFS Actual Size: {nfs_actual_size:,} bytes ({nfs_actual_size / (1024**3):.2f} GB)")
                else:
                    self.log.warning(f"  NFS Actual Size: Could not determine (output: {output}, error: {error})")
                    continue

            except Exception as e:
                self.log.warning(f"  NFS Actual Size: Error getting size - {e}")
                continue

            # Get Fusion's internal tracking
            fusion_total_data_size = 0
            fusion_total_summary_size = 0

            self.log.info(f"  Fusion Internal Tracking:")

            for node in self.cluster.nodes_in_cluster:
                try:
                    cbstats = Cbstats(node)
                    result = cbstats.all_stats(bucket.name)

                    data_size = int(result.get("ep_fusion_log_store_data_size", 0))
                    summary_size = int(result.get("ep_fusion_log_store_summary_size", 0))

                    fusion_total_data_size += data_size
                    fusion_total_summary_size += summary_size

                    self.log.info(f"    Node {node.ip}: data_size={data_size:,}, summary_size={summary_size:,}")

                    cbstats.disconnect()

                except Exception as e:
                    self.log.warning(f"    Node {node.ip}: Error getting stats - {e}")

            fusion_total_size = fusion_total_data_size + fusion_total_summary_size

            self.log.info(f"  Fusion Total Data Size: {fusion_total_data_size:,} bytes ({fusion_total_data_size / (1024**3):.2f} GB)")
            self.log.info(f"  Fusion Total Summary Size: {fusion_total_summary_size:,} bytes ({fusion_total_summary_size / (1024**3):.2f} GB)")
            self.log.info(f"  Fusion Combined Size: {fusion_total_size:,} bytes ({fusion_total_size / (1024**3):.2f} GB)")

            # Log the difference for future analysis
            if fusion_total_size > 0:
                size_diff = nfs_actual_size - fusion_total_size
                self.log.info(f"  Size Difference: {size_diff:,} bytes ({size_diff / (1024**3):.2f} GB)")
                self.log.info(f"  NFS vs Fusion Ratio: {nfs_actual_size / fusion_total_size:.3f}")
            else:
                self.log.info(f"  Size Difference: Cannot calculate (Fusion size is 0)")

            self.log.info("-" * 40)

        self.log.info("=" * 60)

    def get_otp_node(self, rest_node, target_node):
        nodes = self.cluster_util.get_nodes(rest_node)
        for node in nodes:
            if node.ip == target_node.ip:
                return node


    def perform_workload(self, start, end, doc_op="create", wait=True, buckets=None, ops_rate=None, mutate=0, target_vbs=None, monitor_ops=False, process_concurrency=None):

        ops_rate = ops_rate if ops_rate is not None else 20000
        process_concurrency = process_concurrency if process_concurrency is not None else self.process_concurrency

        # Callers often scale ranges (e.g. num_items * 1.5). A float here would
        # leak into self.num_items, and StatsWaitTask._compare only casts the
        # stat to int when the expected value is an int, so a float expected
        # count ("7500000" == 7500000.0) never matches.
        start, end = int(start), int(end)

        self.reset_doc_params(doc_ops=doc_op)
        if doc_op == "create":
            self.create_start = start
            self.create_end = end
            self.num_items = self.create_end
        elif doc_op == "update":
            self.update_start = start
            self.update_end = end
        elif doc_op == "read":
            self.read_start = start
            self.read_end = end
        elif doc_op == "delete":
            self.delete_start = start
            self.delete_end = end
            self.num_items -= (self.delete_end - self.delete_start)

        doc_loading_tasks, _ = self.java_doc_loader(wait=False,
                                                    skip_default=self.skip_load_to_default_collection,
                                                    ops_rate=ops_rate, doc_ops=doc_op,
                                                    monitor_ops=False,
                                                    buckets=buckets,
                                                    mutate=mutate,
                                                    target_vbs=target_vbs,
                                                    process_concurrency=process_concurrency)
        if wait:
            for task in doc_loading_tasks:
                self.doc_loading_tm.get_task_result(task)
        else:
            return doc_loading_tasks

    def validate_term_number(self, prev_uploader_map, new_uploader_map):
        """
        Validate that term numbers change appropriately after rebalance.
        Term number should increment by 1 when uploader changes.
        Term number should remain same when uploader doesn't change.
        """
        for bucket in self.cluster.buckets:
            for vb_no in range(bucket.numVBuckets):
                prev_uploader = prev_uploader_map[bucket.name][vb_no]['node']
                prev_term = prev_uploader_map[bucket.name][vb_no]['term']

                new_uploader = new_uploader_map[bucket.name][vb_no]['node']
                new_term = new_uploader_map[bucket.name][vb_no]['term']

                if prev_uploader != new_uploader:
                    if new_term == prev_term + 1:
                        self.log.info(f"Term number changed for {bucket.name}:vb_{vb_no} as expected")
                    else:
                        self.log.info(f"Expected term number: {prev_term+1}, Actual term number: {new_term}")
                else:
                    if prev_term == new_term:
                        self.log.info(f"Term number not changed for {bucket.name}:vb_{vb_no} as expected")
                    else:
                        self.log.info(f"Expected term number: {prev_term}, Actual term number: {new_term}")

    def get_fusion_status_info(self, duration=3600):

        end_time = time.time() + duration
        self.monitor_fusion_info = True

        while self.monitor_fusion_info and time.time() < end_time:

            status, content = FusionRestAPI(self.cluster.master).get_fusion_status()
            self.log.info(f"Status = {status}, Content = {content}")

            bucket_du = dict()
            ssh = RemoteMachineShellConnection(self.nfs_server)

            for bucket in self.cluster.buckets:
                try:
                    bucket_uuid = self.get_bucket_uuid(bucket.name)
                    log_store_bucket_path = os.path.join(self.nfs_server_path, "kv", bucket_uuid)
                    du_cmd = f"du -sh {log_store_bucket_path}"
                    o, e = ssh.execute_command(du_cmd)
                    bucket_du[bucket.name] = o[0].split("\t")[0]
                except Exception as ex:
                    self.log.info(f"Exception = {ex}, O = {o}, E = {e}")

            ssh.disconnect()
            self.log.info(f"Log store Bucket DU = {bucket_du}")
            time.sleep(5)

    def get_total_migration_failures(self):
        """Return ep_fusion_migration_failures summed across all nodes and
        buckets. Used to assert that no new migration failures occur after a
        disk-full condition is cleared."""
        total = 0
        for node in self.cluster.servers:
            cbstats = Cbstats(node)
            for bucket in self.cluster.buckets:
                try:
                    stats = cbstats.all_stats(bucket.name)
                    total += int(stats.get('ep_fusion_migration_failures', 0))
                except Exception as e:
                    self.log.warning(f"Error getting migration stats from "
                                     f"{node.ip}:{bucket.name} - {e}")
            cbstats.disconnect()
        return total

    def get_loaded_collection_count(self, bucket=None):
        """Number of live collections that java_doc_loader / perform_batch_reads
        load into for a bucket (system scope and, when
        skip_load_to_default_collection is set, _default._default excluded).
        Always returns at least 1."""
        bucket = bucket or self.cluster.buckets[0]
        count = 0
        for scope_name, scope in bucket.scopes.items():
            if scope_name == CbServer.system_scope or scope.is_dropped:
                continue
            for coll_name, collection in scope.collections.items():
                if collection.is_dropped:
                    continue
                if self.skip_load_to_default_collection \
                        and scope_name == CbServer.default_scope \
                        and coll_name == CbServer.default_collection:
                    continue
                count += 1
        return max(count, 1)

    def get_bucket_item_counts(self, bucket):
        """Per-node item count stats for a bucket, read with cbstats
        `all`: {ip: {curr_items, curr_items_tot, vb_replica_curr_items}}.
        A node that can't be read maps to the error string."""
        counts = dict()
        for node in self.cluster_util.get_bucket_kv_nodes(self.cluster,
                                                          bucket):
            cbstats = Cbstats(node)
            try:
                stats = cbstats.all_stats(bucket.name)
                counts[node.ip] = {
                    stat: int(stats.get(stat, -1))
                    for stat in ("curr_items", "curr_items_tot",
                                 "vb_replica_curr_items")}
            except Exception as e:
                counts[node.ip] = f"error: {e}"
            finally:
                cbstats.disconnect()
        return counts

    def record_fusion_failure_baseline(self, reason=""):
        """
        Record the Fusion failure counters (sync / migration / checkpoint /
        read) of every node and bucket in self.fusion_failure_baseline, so
        validate_fusion_health only counts failures after this point. For
        tests that inject a log-store fault on purpose; call it once the
        fault has been removed.
        """
        baseline = dict()
        for node in self.cluster.nodes_in_cluster:
            cbstats = Cbstats(node)
            try:
                for bucket in self.cluster.buckets:
                    stats = cbstats.all_stats(bucket.name)
                    baseline[(node.ip, bucket.name)] = {
                        "sync": int(stats.get("ep_fusion_sync_failures", 0)),
                        "migration": int(stats.get(
                            "ep_fusion_migration_failures", 0)),
                        "checkpoint": int(stats.get(
                            "ep_fusion_checkpoint_failures", 0)),
                        "read": int(stats.get("ep_data_read_failed", 0))}
            except Exception as e:
                self.log.warning(f"Could not read Fusion failure counters "
                                 f"from {node.ip}: {e}")
            finally:
                cbstats.disconnect()
        self.fusion_failure_baseline = baseline
        self.log.info(f"Fusion failure counters recorded as the baseline "
                      f"({reason}): {baseline}")
        return baseline

    def verify_item_count(self, expected_items=None, stage="",
                          failure_hint=None):
        """
        Wait for persistence, then check every bucket holds the expected
        number of live docs: expected_items when given, else the bucket's
        entry in self.expected_items_per_bucket (for tests whose buckets get
        different loads), else self.num_items (the bucket-wide count).

        Fails after item_count_stall_timeout when the count stops moving,
        rather than after the full item_count_timeout. On failure it logs
        the actual per-node counts of every bucket, marks
        self.item_count_failed so the tearDown health check doesn't repeat
        the wait, and fails the test with the expected vs actual totals.
        """
        per_bucket = getattr(self, "expected_items_per_bucket", None) or {}
        expected = dict()
        for bucket in self.cluster.buckets:
            if expected_items is not None:
                expected[bucket.name] = int(expected_items)
            else:
                expected[bucket.name] = int(per_bucket.get(bucket.name,
                                                           self.num_items))
        self.log.info(f"Validating item count {stage}: expecting live docs "
                      f"per bucket {expected}")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        error = None
        for bucket in self.cluster.buckets:
            try:
                self.bucket_util.verify_stats_all_buckets(
                    self.cluster, expected[bucket.name], buckets=[bucket],
                    timeout=self.item_count_timeout,
                    stall_timeout=self.item_count_stall_timeout)
            except Exception as e:
                error = e
                break
        if error is None:
            return

        self.item_count_failed = True
        summary = list()
        for bucket in self.cluster.buckets:
            per_node = self.get_bucket_item_counts(bucket)
            active = sum(c["curr_items"] for c in per_node.values()
                         if isinstance(c, dict))
            replica = sum(c["vb_replica_curr_items"]
                          for c in per_node.values() if isinstance(c, dict))
            self.log.error(f"Item count {stage}, bucket {bucket.name}: "
                           f"expected {expected[bucket.name]} active, found "
                           f"{active} active / {replica} replica. "
                           f"Per node: {per_node}")
            summary.append(f"{bucket.name} expected "
                           f"{expected[bucket.name]}, found {active} "
                           f"active / {replica} replica")
        msg = (f"Item count check failed {stage}: {'; '.join(summary)}.")
        if failure_hint:
            msg += f" {failure_hint}."
        self.fail(f"{msg} ({error})")

    def validate_fusion_health(self):
        self.log.info("FUSION HEALTH CHECK - START")
        failure_messages = list()

        expected_items = int(self.num_items)
        count_ok = False
        if self.item_count_failed:
            # The test body already failed (and logged) this mismatch; a
            # second wait would only repeat it.
            self.log.warning("Skipping the item count check and doc "
                             "read-back: an earlier item count check in "
                             "this test already failed")
        else:
            try:
                self.verify_item_count(stage="tearDown health check")
                count_ok = True
            except Exception as e:
                failure_messages.append(str(e))

        # self.num_items is the bucket-wide count (what verify_stats compares
        # against), while perform_batch_reads reads the same key range in
        # every loaded collection, so the read count must be per collection.
        loaded_collections = self.get_loaded_collection_count()
        docs_to_validate = min(expected_items // loaded_collections, 1000000)
        if not count_ok:
            # Reading back a key range the count already disagrees with
            # only adds read misses on top of the count failure.
            self.log.info("Item count check did not pass, skipping doc "
                          "read-back")
        elif getattr(self, "skip_doc_read_back", False):
            # The read-back reads sirius keys; tests that load with other
            # tools (e.g. cbc-pillowfight) have none to read
            self.log.info("Docs were not loaded by sirius, skipping doc "
                          "read-back")
        elif docs_to_validate > 0:
            self.log.info(f"Validating data by reading back {docs_to_validate} "
                          f"docs per collection across {loaded_collections} "
                          f"collection(s)")
            self.perform_batch_reads(num_docs_to_validate=docs_to_validate,
                                     batch_size=500000, validate_docs=True,
                                     start=self.deleted_upto)
        else:
            # perform_batch_reads treats 0 as 'use the default' (1M reads),
            # which would read keys that do not exist in an empty bucket.
            self.log.info("No live docs expected, skipping doc read-back")

        self.log.info("Checking for migration/sync/read failures on all nodes")
        for node in self.cluster.servers:
            cbstats = Cbstats(node)
            for bucket in self.cluster.buckets:
                try:
                    stats = cbstats.all_stats(bucket.name)
                    sync_failures = int(stats.get('ep_fusion_sync_failures', 0))
                    migration_failures = int(stats.get('ep_fusion_migration_failures', 0))
                    checkpoint_failures = int(stats.get('ep_fusion_checkpoint_failures', 0))
                    read_failures = int(stats.get('ep_data_read_failed', 0))

                    # Some tests intentionally induce migration failures (e.g.
                    # disk-full during extent migration) and set
                    # skip_migration_failure_check to exclude them from the health
                    # check. The value is still logged for visibility.
                    skip_migration = getattr(self, 'skip_migration_failure_check', False)
                    if skip_migration and migration_failures:
                        self.log.info(f"Node {node.ip}, Bucket {bucket.name}: "
                                      f"ignoring migration_failures={migration_failures} "
                                      f"(skip_migration_failure_check enabled)")
                    counted_migration_failures = 0 if skip_migration else migration_failures

                    # Tests that deliberately break the log store for a
                    # while (e.g. reupload_from_scratch makes every log
                    # file immutable) record the counters once the fault is
                    # removed in self.fusion_failure_baseline; only failures
                    # after that point count here.
                    baseline = (getattr(self, "fusion_failure_baseline",
                                        None) or {}).get(
                        (node.ip, bucket.name), {})
                    if baseline:
                        self.log.info(f"Node {node.ip}, Bucket {bucket.name}: "
                                      f"subtracting failure counters "
                                      f"recorded while the fault was "
                                      f"injected: {baseline}")
                    sync_failures -= baseline.get("sync", 0)
                    counted_migration_failures -= \
                        0 if skip_migration else baseline.get("migration", 0)
                    checkpoint_failures -= baseline.get("checkpoint", 0)
                    read_failures -= baseline.get("read", 0)

                    if sync_failures > 0 or counted_migration_failures > 0 \
                            or checkpoint_failures > 0 or read_failures > 0:
                        self.log.error(f"Node {node.ip}, Bucket {bucket.name}: "
                                       f"sync={sync_failures}, migration={migration_failures}, "
                                       f"checkpoint={checkpoint_failures}, read={read_failures}")
                        failure_messages.append(f"{node.ip}:{bucket.name} - "
                                                f"sync={sync_failures}, migration={migration_failures}, "
                                                f"checkpoint={checkpoint_failures}, read={read_failures}")
                except Exception as e:
                    self.log.warning(f"Error getting stats from {node.ip}:{bucket.name} - {e}")
            cbstats.disconnect()

        _, content = FusionRestAPI(self.cluster.master).get_fusion_status()
        if not self.fusion_s3_test and content["state"] != "disabled":
            self.log.info("Checking log files exist on NFS")
            log_files_exist, log_count = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
            if not log_files_exist:
                failure_messages.append("No log files found on NFS")

        # ---- Log-store DU vs cbstats size check (≤20% deviation allowed) ----
        self.log.info("Checking log-store DU vs ep_fusion_log_store_data_size (max 20% deviation)")
        du_size_threshold = 0.20
        nfs_ssh = RemoteMachineShellConnection(self.nfs_server)
        for bucket in self.cluster.buckets:
            try:
                bucket_uuid = self.get_bucket_uuid(bucket.name)
                fusion_bucket_path = os.path.join(self.nfs_server_path, "kv", bucket_uuid)
                du_cmd = f"du -sb {fusion_bucket_path}"
                o, e = nfs_ssh.execute_command(du_cmd)
                log_store_du = self._parse_du_bytes(o)
                if log_store_du is None:
                    # e.g. nothing uploaded yet, so the path doesn't exist
                    self.log.warning(
                        f"[validate_fusion_health] Bucket '{bucket.name}': "
                        f"no log-store DU from '{du_cmd}' on "
                        f"{self.nfs_server.ip}. Output: {o}, error: {e}. "
                        f"Skipping the DU checks for this bucket")
                    continue

                def _cbstats_log_store_size():
                    total = 0
                    for stat_node in self.cluster.nodes_in_cluster:
                        cbstats = Cbstats(stat_node)
                        result = cbstats.all_stats(bucket.name)
                        cbstats.disconnect()
                        total += int(result.get(
                            "ep_fusion_log_store_data_size", 0))
                    return total

                cbstats_total = _cbstats_log_store_size()
                du_min_bytes = int(self.input.param(
                    "du_deviation_min_bytes", 64 * 1024 * 1024))

                def _flaggable(du, stat_total):
                    if stat_total == 0:
                        return False
                    return abs(du - stat_total) / stat_total \
                        > du_size_threshold \
                        and abs(du - stat_total) >= du_min_bytes

                # Right after heavy log cleaning (purge, deletes) the NFS
                # size and ep_fusion_log_store_data_size move at different
                # times (8.5.0-1596 sync_manager purge_interval_sync: DU
                # 1.49 GiB vs stat 2.07 GiB; the previous run was 108% the
                # other way). Re-measure for up to
                # log_store_du_settle_timeout before flagging, as the 4x
                # check below does.
                settle_timeout = int(self.input.param(
                    "log_store_du_settle_timeout", 900))
                settle_end = time.time() + settle_timeout
                while _flaggable(log_store_du, cbstats_total) \
                        and time.time() < settle_end:
                    self.log.info(
                        f"[validate_fusion_health] Bucket '{bucket.name}': "
                        f"NFS DU {log_store_du} vs cbstats {cbstats_total} "
                        f"bytes, re-measuring in 60s (up to "
                        f"{settle_timeout}s)")
                    time.sleep(60)
                    o, e = nfs_ssh.execute_command(du_cmd)
                    log_store_du = self._parse_du_bytes(o) or log_store_du
                    cbstats_total = _cbstats_log_store_size()

                if cbstats_total == 0:
                    self.log.warning(
                        f"[validate_fusion_health] Bucket '{bucket.name}': "
                        f"ep_fusion_log_store_data_size=0 — skipping cbstats DU check"
                    )
                else:
                    deviation = abs(log_store_du - cbstats_total) / cbstats_total
                    self.log.info(
                        f"[validate_fusion_health] Bucket '{bucket.name}': "
                        f"NFS DU={log_store_du / (1024**3):.3f} GiB, "
                        f"cbstats_total={cbstats_total / (1024**3):.3f} GiB, "
                        f"deviation={deviation * 100:.1f}%"
                    )
                    # du also counts directory blocks and per-file
                    # rounding, which dominate on near-empty buckets
                    # (8.5.0-1510 failover_expired_items: 8 MiB vs 6 MiB
                    # flagged as 29%). Only flag a deviation that is also
                    # large in absolute terms.
                    abs_diff = abs(log_store_du - cbstats_total)
                    if deviation > du_size_threshold \
                            and abs_diff < du_min_bytes:
                        self.log.info(
                            f"[validate_fusion_health] Bucket "
                            f"'{bucket.name}': deviation "
                            f"{deviation * 100:.1f}% is only {abs_diff} "
                            f"bytes (< du_deviation_min_bytes "
                            f"{du_min_bytes}), not flagging")
                    elif deviation > du_size_threshold:
                        msg = (
                            f"Bucket '{bucket.name}': log-store DU vs cbstats size deviation "
                            f"{deviation * 100:.1f}% exceeds 20% threshold "
                            f"(NFS DU={log_store_du / (1024**3):.3f} GiB, "
                            f"cbstats_total={cbstats_total / (1024**3):.3f} GiB)"
                        )
                        self.log.error(f"[validate_fusion_health] [VIOLATION] {msg}")
                        failure_messages.append(msg)

                # ---- Log-store DU vs local data DU check (≤4x multiplier) ----
                # Log cleaning on the log store lags behind local data: after
                # collection drops / deletes, local data shrinks at once
                # while the log store only shrinks once cleaning runs
                # (8.5.0-1510: 5.53x right after collection drop/recreate).
                # Re-measure both sides for up to log_store_du_settle_timeout
                # before calling it a violation; still over 4x after that
                # means log-store garbage is not being reclaimed.
                settle_timeout = int(self.input.param(
                    "log_store_du_settle_timeout", 900))
                settle_end = time.time() + settle_timeout
                while True:
                    local_data_du = self._get_local_bucket_du(bucket,
                                                              bucket_uuid)
                    if local_data_du == 0:
                        self.log.warning(
                            f"[validate_fusion_health] Bucket '{bucket.name}': "
                            f"local data DU=0 — skipping log-store multiplier check")
                        break
                    ratio = log_store_du / local_data_du
                    self.log.info(
                        f"[validate_fusion_health] Bucket '{bucket.name}': "
                        f"log_store={log_store_du / (1024**3):.3f} GiB, "
                        f"local_data={local_data_du / (1024**3):.3f} GiB, "
                        f"ratio={ratio:.2f}x")
                    if log_store_du <= 4 * local_data_du:
                        break
                    if time.time() > settle_end:
                        msg = (
                            f"Bucket '{bucket.name}': log-store DU is {ratio:.2f}x local data, "
                            f"exceeds 4x threshold after waiting {settle_timeout}s "
                            f"for log cleaning "
                            f"(log_store={log_store_du / (1024**3):.3f} GiB, "
                            f"local_data={local_data_du / (1024**3):.3f} GiB)"
                        )
                        self.log.error(f"[validate_fusion_health] [VIOLATION] {msg}")
                        failure_messages.append(msg)
                        break
                    self.sleep(60, f"Log store {ratio:.2f}x local data for "
                                   f"{bucket.name}, waiting for log cleaning")
                    o, _ = nfs_ssh.execute_command(
                        f"du -sb {fusion_bucket_path}")
                    log_store_du = self._parse_du_bytes(o) or log_store_du

            except Exception as e:
                self.log.warning(
                    f"[validate_fusion_health] DU check failed for bucket '{bucket.name}': {e}"
                )
        nfs_ssh.disconnect()

        if failure_messages:
            self.log.error("FUSION HEALTH CHECK - FAILED")
            self.fail(f"Fusion health check failed: {failure_messages}")

        self.log.info("FUSION HEALTH CHECK - PASSED")

    def configure_fusion(self):

        fusion_client = FusionRestAPI(self.cluster.master)

        fusion_log_store_uri = self.fusion_log_store_uri
        if self.fusion_region is not None:
            fusion_log_store_uri = self.fusion_log_store_uri + f"?region={self.fusion_region}"

        self.log.info(f"Configuring Fusion with logStoreURI: {fusion_log_store_uri} " \
                      f"and enableSyncThresholdMB: {self.enable_sync_threshold}")

        status, content = fusion_client.manage_fusion_settings(
                                log_store_uri=fusion_log_store_uri,
                                enable_sync_threshold=self.enable_sync_threshold)
        self.log.info(f"Status = {status}, Result = {content}")

    def monitor_fusion_state_transition(self, state="enabled", timeout=300):
        """
        Monitor if Fusion reaches enabled state within timeout.
        Returns: True if enabled, False if timeout
        """
        fusion_client = FusionRestAPI(self.cluster.master)
        end_time = time.time() + timeout
        fusion_state_transition_complete = False

        while time.time() < end_time:
            status, content = fusion_client.get_fusion_status()
            self.log.info(f"Fusion Status = {content}")
            if content['state'] == state:
                fusion_state_transition_complete = True
                break
            time.sleep(2)

        if fusion_state_transition_complete:
            self.log.info(f"Fusion {state} successfully")
        else:
            self.log.warning(f"Fusion not {state} after {timeout} seconds")

        return fusion_state_transition_complete

    def enable_fusion(self, buckets=None, timeout=3600):

        fusion_client = FusionRestAPI(self.cluster.master)
        status, content = fusion_client.enable_fusion(buckets=buckets)
        self.log.info(f"Enabling Fusion, Status: {status}, Content: {content}")
        if status:
            fusion_enabled = self.monitor_fusion_state_transition(state="enabled", timeout=timeout)
            if not fusion_enabled:
                self.fail("Enabling Fusion failed after timeout")
        else:
            self.fail(f"Enabling Fusion failed. Error = {content}")

    def disable_fusion(self, timeout=3600):

        fusion_client = FusionRestAPI(self.cluster.master)
        status, content = fusion_client.disable_fusion()
        self.log.info(f"Disabling Fusion, Status: {status}, Content: {content}")
        if status:
            fusion_disabled = self.monitor_fusion_state_transition(state="disabled", timeout=timeout)
            if not fusion_disabled:
                self.fail("Disabling Fusion failed after timeout")
        else:
            self.fail(f"Disabling Fusion failed. Error = {content}")

    def stop_fusion(self, timeout=3600):

        fusion_client = FusionRestAPI(self.cluster.master)
        status, content = fusion_client.stop_fusion()
        self.log.info(f"Stopping Fusion, Status: {status}, Content: {content}")
        if status:
            fusion_stopped = self.monitor_fusion_state_transition(state="stopped", timeout=timeout)
            if not fusion_stopped:
                self.fail("Stopping Fusion failed after timeout")
        else:
            self.fail(f"Stopping Fusion failed. Error = {content}")

    def override_fusion_settings(self):

        # Override Fusion default settings
        for bucket in self.cluster.buckets:
            self.change_fusion_settings(bucket, upload_interval=self.fusion_upload_interval,
                                        logstore_frag_threshold=self.logstore_frag_threshold,
                                        fusion_max_log_size=self.fusion_max_log_size,
                                        fusion_max_num_log_files=self.fusion_max_num_log_files,
                                        fusion_max_upload_interval=self.fusion_max_upload_interval)
        # Restart couchbase
        for server in self.cluster.nodes_in_cluster:
            ssh = RemoteMachineShellConnection(server)
            o, e = ssh.execute_command("systemctl restart couchbase-server")
            ssh.disconnect()

        self.sleep(30, "Wait after restarting Couchbase server")
        for bucket in self.cluster.buckets:
            warmed_up = self.bucket_util._wait_warmup_completed(bucket, wait_time=600)

        for bucket in self.cluster.buckets:
            for server in self.cluster.nodes_in_cluster:
                cbstats = Cbstats(server)
                result = cbstats.all_stats(bucket.name)
                self.log.info(f"Server: {server.ip}, Bucket: {bucket.name}, Upload Interval: {result['ep_magma_fusion_upload_interval']}, "
                            f"Log Store Frag threshold: {result['ep_magma_fusion_logstore_fragmentation_threshold']}, "
                            f"Fusion Max Log Size: {result['ep_magma_fusion_max_log_size']}, "
                            f"Fusion Max Log Files: {result['ep_magma_fusion_max_num_log_files']}, "
                            f"Fusion Max Upload Interval: {result['ep_magma_fusion_max_upload_interval']}")


    def change_fusion_settings(self, bucket, upload_interval=None,
                               logstore_frag_threshold=None, fusion_max_log_size=None,
                               fusion_max_num_log_files=None,
                               fusion_max_upload_interval=None):

        fusion_settings = ""
        if upload_interval is not None:
            fusion_settings += f"magma_fusion_upload_interval={upload_interval};"
        else:
            fusion_settings += f"magma_fusion_upload_interval={self.fusion_upload_interval};"

        if logstore_frag_threshold is not None:
            fusion_settings += f"magma_fusion_logstore_fragmentation_threshold={logstore_frag_threshold};"
        else:
            fusion_settings += f"magma_fusion_logstore_fragmentation_threshold={self.logstore_frag_threshold};"

        if fusion_max_log_size is not None:
            fusion_settings += f"magma_fusion_max_log_size={fusion_max_log_size};"
        else:
            fusion_settings += f"magma_fusion_max_log_size={self.fusion_max_log_size};"

        if fusion_max_num_log_files is not None:
            fusion_settings += f"magma_fusion_max_num_log_files={fusion_max_num_log_files};"
        else:
            fusion_settings += f"magma_fusion_max_num_log_files={self.fusion_max_num_log_files};"

        if fusion_max_upload_interval is not None:
            fusion_settings += f"magma_fusion_max_upload_interval={fusion_max_upload_interval};"
        else:
            fusion_settings += f"magma_fusion_max_upload_interval={self.fusion_max_upload_interval};"
        fusion_settings = fusion_settings[:-1] # Trimming the semicolon at the end

        diag_eval_cmd = f"""curl -i -u Administrator:password --data 'ns_bucket:update_bucket_props("{bucket.name}",[{{extra_config_string, "backend=magma;{fusion_settings}"}}]).' http://localhost:8091/diag/eval"""
        self.log.info(f"Updating Fusion settings for bucket: {bucket.name}, Diag/Eval CMD: {diag_eval_cmd}")

        for server in self.cluster.nodes_in_cluster:
            ssh = RemoteMachineShellConnection(server)
            o, e = ssh.execute_command(diag_eval_cmd)
            self.log.debug(f"Server: {server}, Output: {o}, Error: {e}")
            ssh.disconnect()


    def cleanup_nfs_guest_volumes_periodically(self, poll_interval=120, timeout=172800):

        self.check_guest_vols = True
        end_time = time.time() + timeout
        while self.check_guest_vols and time.time() < end_time:
            self.log.info("Checking if guest volumes can be cleaned up")
            try:
                active = self.fetch_active_guests()
                actual = self.scan_remote_guests()
                self.log.info(f"Actual: {actual}")
                self.log.info(f"Active: {active}")
                self.cleanup_remote(active, actual)

            except Exception as e:
                self.log.error(f"Cleanup iteration failed: {e}")

            self.sleep(poll_interval)


    def cleanup_remote(self, active, actual):

        base_guest_storage_path = f"/data/nfs/{self.client_share_dir}/guest_storage"
        ssh = RemoteMachineShellConnection(self.nfs_server)

        for node, actual_guests in actual.items():
            active_guests = active.get(node, set())

            inactive = actual_guests - active_guests

            if inactive:
                self.log.info(f"Node {node}: {len(inactive)} inactive guests found")

            for rel_path in sorted(inactive):
                full_path = f"{base_guest_storage_path}/{node}/{rel_path}"

                reb, guest = rel_path.split("/", 1)

                reb_num = self.parse_rebalance_number(reb)
                if reb_num is None:
                    self.log.info(f"Skipping unknown rebalance format: {reb}/{guest}")
                    continue

                if reb_num >= self.num_rebalance_count:
                    self.log.info(
                        f"Skipping {reb}/{guest} (rebalance {reb_num} >= current {self.num_rebalance_count})")
                    continue

                # Absolute safety check
                if not full_path.startswith(base_guest_storage_path):
                    self.log.info("Refusing to delete unsafe path: %s", full_path)
                    continue

                self.log.info("Deleting %s", full_path)
                o, e = ssh.execute_command(f"rm -rf '{full_path}'")
                self.log.info(f"O = {o}, E = {e}")


    def scan_remote_guests(self):
        """
        Scan NFS server and return:
        {
        node: {"rebX/guestY", ...}
        }
        """
        base_guest_storage_path = f"/data/nfs/{self.client_share_dir}/guest_storage"

        # Depth strictly enforced: node/reb/guest
        cmd = f"""
        find {base_guest_storage_path} -mindepth 3 -maxdepth 3 -type d \
        | awk -F/ '{{print $(NF-2) "/" $(NF-1) "/" $NF}}'
        """

        ssh = RemoteMachineShellConnection(self.nfs_server)
        output, error = ssh.execute_command(cmd)

        actual: Dict[str, Set[str]] = {}

        for line in output:
            if not line.strip():
                continue

            node, reb, guest = line.strip().split("/", 2)
            actual.setdefault(node, set()).add(f"{reb}/{guest}")

        return actual


    def fetch_active_guests(self):
        """
        Returns:
        {
        node: {"rebX/guestY", ...}
        }
        """
        status, content = FusionRestAPI(self.cluster.master).get_active_guest_volumes()
        self.log.info(f"Active Guest Volumes: {content}")

        if status:
            active = {}
            for node, paths in content.items():
                active[node] = {
                    "/".join(p.split("/")[-2:])  # rebX/guestY
                    for p in paths
                }

            return active


    def parse_rebalance_number(self, reb):
        """
        reb -> rebalance number
        reb4 -> 4
        """
        if not reb.startswith("reb"):
            return None
        try:
            return int(reb[3:])
        except ValueError:
            return None


    def get_fusion_kvstore_stats(self, bucket, servers=None):

        result = dict()
        if servers is None:
            servers = self.cluster.nodes_in_cluster
        if type(servers) is not list:
            servers = [servers]

        try:
            for server in servers:
                result[server.ip] = dict()
                shell = RemoteMachineShellConnection(server)
                output = shell.execute_command(
                    "lscpu | grep 'CPU(s)' | head -1 | awk '{print $2}'"
                    )[0][0].split('\n')[0]
                self.log.debug(f"{server.ip} - core(s): {output}")
                for i in range(min(int(output), 64)):
                    grep_field = "rw_{}:magma".format(i)
                    _res = self.get_magma_stats(
                        bucket, [server], field_to_grep=grep_field)
                    result[server.ip][grep_field] = dict()
                    result[server.ip][grep_field]["FusionFSStats"] = _res[server.ip][grep_field]["FusionFSStats"]

                return result

        except Exception as e:
            self.log.info(f"Exception during cbstats: {e}")


    def crash_during_sync(self, interval=None, timeout=None):

        self.stop_crash = False
        end_time = time.time() + timeout if timeout else None

        while not self.stop_crash and (end_time is None or time.time() < end_time):

            for server in self.cluster.nodes_in_cluster:

                self.log.info(f"Killing memcached on {server.ip}")
                shell = RemoteMachineShellConnection(server)
                shell.kill_memcached()

            if not interval:
                sleep_time = random.randint(int(self.fusion_upload_interval) - 30, int(self.fusion_upload_interval) + 30)
            else:
                sleep_time = interval
            self.sleep(sleep_time, f"Waiting for {sleep_time} sec to kill memcached on all nodes")


    def block_nfs_traffic(self):

        for server in self.cluster.servers:

            shell = RemoteMachineShellConnection(server)
            incoming_traffic_cmd = f"sudo iptables -A INPUT  -p tcp -s {self.nfs_server_ip} --sport 2049 -j DROP"
            outgoing_traffic_cmd = f"sudo iptables -A OUTPUT -p tcp -d {self.nfs_server_ip} --dport 2049 -j DROP"

            self.log.info(f"Blocking NFS network traffic on {server.ip}")
            o1, e1 = shell.execute_command(incoming_traffic_cmd)
            o2, e2 = shell.execute_command(outgoing_traffic_cmd)
            self.log.info(f"Errors: {e1}, {e2}")

            shell.disconnect()


    def restore_nfs_traffic(self):

        for server in self.cluster.servers:

            shell = RemoteMachineShellConnection(server)
            incoming_traffic_cmd = f"sudo iptables -D INPUT  -p tcp -s {self.nfs_server_ip} --sport 2049 -j DROP"
            outgoing_traffic_cmd = f"sudo iptables -D OUTPUT -p tcp -d {self.nfs_server_ip} --dport 2049 -j DROP"

            self.log.info(f"Restoring NFS network traffic on {server.ip}")
            o1, e1 = shell.execute_command(incoming_traffic_cmd)
            o2, e2 = shell.execute_command(outgoing_traffic_cmd)
            self.log.info(f"Errors: {e1}, {e2}")

            shell.disconnect()


    def throttle_nfs_traffic(self, rate_limit=None, latency_ms=None, loss_percent=None):

        for server in self.cluster.servers:

            self.log.info(f"Throttling NFS traffic on {server.ip}")

            shell = RemoteMachineShellConnection(server)

            interface_cmd = rf"ip route get {self.nfs_server_ip} | grep -oP 'dev \K\S+'"
            o, e = shell.execute_command(interface_cmd)
            interface = o[0].strip()
            self.log.info(f"Server: {server.ip}, Interface: {interface}")

            commands_to_run = list()

            if rate_limit:
                cmd1 = f"sudo tc qdisc add dev {interface} root handle 1: htb default 12"
                cmd2 = f"sudo tc class add dev {interface} parent 1: classid 1:1 htb rate {rate_limit} ceil {rate_limit}"
                commands_to_run.append(cmd1)
                commands_to_run.append(cmd2)
                parent_class = "1:1"
            else:
                cmd1 = f"sudo tc qdisc add dev {interface} root handle 1: prio"
                commands_to_run.append(cmd1)
                parent_class = "1:1"

            netem_args = []
            if latency_ms:
                netem_args.append(f"delay {latency_ms}ms")
            if loss_percent:
                netem_args.append(f"loss {loss_percent}%")

            if netem_args:
                netem_cmd = (
                    f"sudo tc qdisc add dev {interface} parent {parent_class} "
                    f"handle 10: netem {' '.join(netem_args)}"
                )
                commands_to_run.append(netem_cmd)

            filter_cmd = (
                f"sudo tc filter add dev {interface} protocol ip parent 1:0 prio 1 "
                f"u32 match ip dst {self.nfs_server_ip} flowid {parent_class}"
            )
            commands_to_run.append(filter_cmd)

            filter_cmd2 = (
                f"sudo tc filter add dev {interface} protocol ip parent 1:0 prio 1 "
                f"u32 match ip src {self.nfs_server_ip} flowid {parent_class}"
            )
            commands_to_run.append(filter_cmd2)

            for cmd in commands_to_run:
                self.log.info(f"Server: {server.ip}, Executing CMD: {cmd}")
                shell.execute_command(cmd)

            shell.disconnect()


    def remove_nfs_throttling(self):

        for server in self.cluster.servers:

            self.log.info(f"Removing NFS throttling on {server.ip}")

            shell = RemoteMachineShellConnection(server)

            interface_cmd = rf"ip route get {self.nfs_server_ip} | grep -oP 'dev \K\S+'"
            o, e = shell.execute_command(interface_cmd)
            interface = o[0].strip()

            cmd = f"sudo tc qdisc del dev {interface} root"

            self.log.info(f"Executing CMD: {cmd}")
            shell.execute_command(cmd)

            shell.disconnect()


    def monitor_fusion_du(self, bucket, validate=False, time_interval=15):
        """Monitor log-store DU vs local data DU for a bucket.

        Each interval fetches:
          - log_store_du: ``du -sb {nfs_server_path}/kv/{bucket_uuid}``
          - local_data_du: sum of ``du -sb {data_path}/{bucket_uuid}`` across all nodes

        When ``validate=True``, fails (sets ``self.frag_du_pass = False``) if
        log_store_du exceeds 4x local_data_du in any check.
        """
        LOG_STORE_MULTIPLIER = 4

        self.log.info(
            f"[monitor_fusion_du] Starting log-store DU monitor for "
            f"bucket '{bucket.name}' "
            f"(validate={validate}, interval={time_interval}s, "
            f"max_multiplier={LOG_STORE_MULTIPLIER}x)"
        )

        bucket_uuid = self.get_bucket_uuid(bucket.name)
        fusion_bucket_path = os.path.join(self.nfs_server_path, "kv", bucket_uuid)
        local_bucket_path = os.path.join(self.data_path, bucket_uuid)

        self.log.info(
            f"[monitor_fusion_du] Bucket '{bucket.name}' UUID: {bucket_uuid}, "
            f"NFS path: {fusion_bucket_path}, "
            f"local path: {local_bucket_path}"
        )

        nfs_ssh = RemoteMachineShellConnection(self.nfs_server)

        du_violations = 0
        total_checks = 0
        violation_samples = []
        self.frag_du_pass = True

        while self.monitor_stats:
            total_checks += 1

            # ---- Log-store DU (NFS) ----
            try:
                o, _ = nfs_ssh.execute_command(f"du -sb {fusion_bucket_path}")
                log_store_du = int(o[0].split("\t")[0])
            except (IndexError, ValueError) as exc:
                self.log.warning(
                    f"[monitor_fusion_du] Bucket '{bucket.name}' check #{total_checks}: "
                    f"could not parse NFS du output '{o}': {exc} — skipping check"
                )
                time.sleep(time_interval)
                continue

            # ---- Local data DU (sum across all nodes) ----
            local_data_du = 0
            for server in self.cluster.nodes_in_cluster:
                try:
                    shell = RemoteMachineShellConnection(server)
                    o, _ = shell.execute_command(f"du -sb {local_bucket_path}")
                    shell.disconnect()
                    local_data_du += int(o[0].split("\t")[0])
                except (IndexError, ValueError) as exc:
                    self.log.warning(
                        f"[monitor_fusion_du] Bucket '{bucket.name}' check #{total_checks} "
                        f"node={server.ip}: could not parse local du output '{o}': {exc}"
                    )

            ratio = log_store_du / local_data_du if local_data_du > 0 else float("inf")

            if validate and log_store_du > LOG_STORE_MULTIPLIER * local_data_du:
                du_violations += 1
                violation_samples.append({
                    "check": total_checks,
                    "log_store_du": log_store_du,
                    "local_data_du": local_data_du,
                    "ratio": round(ratio, 2),
                })
                self.log.error(
                    f"[monitor_fusion_du] [VIOLATION] "
                    f"Bucket '{bucket.name}' check #{total_checks}: "
                    f"log_store={log_store_du / (1024**3):.3f} GiB, "
                    f"local_data={local_data_du / (1024**3):.3f} GiB, "
                    f"ratio={ratio:.2f}x > {LOG_STORE_MULTIPLIER}x, "
                    f"violations so far={du_violations}"
                )
            else:
                self.log.info(
                    f"[monitor_fusion_du] [{'OK' if validate else 'INFO'}] "
                    f"Bucket '{bucket.name}' check #{total_checks}: "
                    f"log_store={log_store_du / (1024**3):.3f} GiB, "
                    f"local_data={local_data_du / (1024**3):.3f} GiB, "
                    f"ratio={ratio:.2f}x"
                )

            time.sleep(time_interval)

        nfs_ssh.disconnect()

        if validate:
            self.log.info(
                f"[monitor_fusion_du] Bucket '{bucket.name}' summary: "
                f"violations={du_violations} / {total_checks} checks"
            )
            if du_violations > 0:
                self.frag_du_pass = False
                self.log.error(
                    f"[monitor_fusion_du] Bucket '{bucket.name}': "
                    f"log-store DU exceeded {LOG_STORE_MULTIPLIER}x local data in "
                    f"{du_violations} / {total_checks} checks. "
                    f"Violation samples: {violation_samples}"
                )


    def monitor_log_store_stats(self, bucket, time_interval=15, validate=False):
        FRAG_MULTIPLIER = 1.2

        self.log.info(
            f"[monitor_log_store_stats] Starting log-store fragmentation monitor for "
            f"bucket '{bucket.name}' "
            f"(validate={validate}, interval={time_interval}s, "
            f"frag_multiplier={FRAG_MULTIPLIER}x)"
        )

        cbstats_obj_dict = {s: Cbstats(s) for s in self.cluster.nodes_in_cluster}

        frag_violations = 0
        total_checks = 0
        max_frag_observed = 0.0
        violation_samples = []
        self.frag_cbstats_pass = True

        while self.monitor_stats:
            for server in self.cluster.nodes_in_cluster:
                try:
                    cbstats_obj = cbstats_obj_dict[server]
                    result = cbstats_obj.all_stats(bucket.name)
                    log_store_size = int(result["ep_fusion_log_store_data_size"])
                    garbage_size = int(result["ep_fusion_log_store_garbage_size"])
                    pending_size = int(result["ep_fusion_log_store_pending_delete_size"])

                    if log_store_size == 0:
                        self.log.debug(
                            f"[monitor_log_store_stats] Bucket '{bucket.name}' "
                            f"node={server.ip}: log_store_size=0 — skipping frag check"
                        )
                        continue

                    frag_perc = garbage_size / log_store_size
                    max_frag_observed = max(max_frag_observed, frag_perc)
                    total_checks += 1

                    frag_threshold = self.logstore_frag_threshold * FRAG_MULTIPLIER
                    if validate and frag_perc > frag_threshold:
                        frag_violations += 1
                        violation_samples.append({
                            "node": server.ip,
                            "frag_perc": round(frag_perc, 4),
                            "log_store_bytes": log_store_size,
                            "garbage_bytes": garbage_size,
                        })
                        self.log.error(
                            f"[monitor_log_store_stats] [VIOLATION] "
                            f"Bucket '{bucket.name}' check #{total_checks} "
                            f"node={server.ip}: "
                            f"frag_perc={frag_perc:.4f} > "
                            f"threshold={frag_threshold:.4f} "
                            f"(logstore_frag_threshold={self.logstore_frag_threshold} x {FRAG_MULTIPLIER}), "
                            f"log_store={log_store_size / (1024**3):.3f} GiB, "
                            f"garbage={garbage_size / (1024**3):.3f} GiB, "
                            f"pending={pending_size / (1024**3):.3f} GiB, "
                            f"violations so far={frag_violations}"
                        )
                    else:
                        self.log.info(
                            f"[monitor_log_store_stats] [OK] "
                            f"Bucket '{bucket.name}' check #{total_checks} "
                            f"node={server.ip}: "
                            f"frag_perc={frag_perc:.4f} "
                            f"(threshold={frag_threshold:.4f}), "
                            f"log_store={log_store_size / (1024**3):.3f} GiB, "
                            f"garbage={garbage_size / (1024**3):.3f} GiB, "
                            f"pending={pending_size / (1024**3):.3f} GiB"
                        )

                except Exception as exc:
                    self.log.warning(
                        f"[monitor_log_store_stats] Bucket '{bucket.name}' "
                        f"node={server.ip}: cbstats failed: {exc} — reconnecting"
                    )
                    cbstats_obj_dict = {s: Cbstats(s) for s in self.cluster.nodes_in_cluster}
                    break

            time.sleep(time_interval)

        for cbstats_obj in cbstats_obj_dict.values():
            cbstats_obj.disconnect()

        if validate:
            self.log.info(
                f"[monitor_log_store_stats] Bucket '{bucket.name}' summary: "
                f"violations={frag_violations} / {total_checks} checks, "
                f"max_frag_observed={max_frag_observed:.4f}, "
                f"multiplier={FRAG_MULTIPLIER}x"
            )
            if violation_samples:
                self.log.error(
                    f"[monitor_log_store_stats] Bucket '{bucket.name}': "
                    f"violation samples: {violation_samples}"
                )
            if frag_violations > 0:
                self.frag_cbstats_pass = False
                self.log.error(f"Bucket '{bucket.name}': log-store frag_perc exceeded "
                                f"threshold={self.logstore_frag_threshold * FRAG_MULTIPLIER:.4f} "
                                f"(logstore_frag_threshold={self.logstore_frag_threshold} x {FRAG_MULTIPLIER}) "
                                f"in {frag_violations} / {total_checks} checks. "
                                f"max_frag_observed={max_frag_observed:.4f}. "
                                f"Violation samples: {violation_samples}")


    def get_fusion_sync_stats_continuously(self, timeout=172800, interval=None, flag_violations=False):

        self.monitor_sync_stats = True
        end_time = time.time() + timeout
        interval = interval if interval is not None else self.fusion_upload_interval

        self.log.info("Monitoring Fusion Sync Stats")

        self.total_checks = 0
        self.pending_bytes_violations = list()
        self.snapshot_pending_bytes_violations = list()

        while self.monitor_sync_stats and time.time() < end_time:

            try:
                self.get_fusion_sync_stats(flag_violations=flag_violations)
                self.get_fusion_status_stats(validate=flag_violations)

            except Exception as e:
                self.log.info(f"Exception while fetching sync stats: {e}")

            self.total_checks += 1

            self.log.info(f"Sleep {interval} seconds. Reason: Wait until next interval to fetch sync stats")
            wait_deadline = time.time() + interval
            while self.monitor_sync_stats and time.time() < wait_deadline:
                time.sleep(1)

        self.log.info("Done monitoring Fusion Sync Stats")

        if flag_violations:
            self.log.info(f"Pending bytes violations: {len(self.pending_bytes_violations)} / {self.total_checks}")
            self.log.info(f"Pending bytes over threshold values: {self.pending_bytes_violations}")
            self.log.info(f"/fusion/status snapshot_pending_bytes over threshold values: {self.snapshot_pending_bytes_violations}")


    def get_fusion_sync_stats(self, flag_violations=False):

        sync_bucket_stats = ["ep_fusion_bytes_synced", "ep_fusion_sync_attempts", "ep_fusion_syncs"]
        sync_stats_per_bucket = dict()
        node_sync_stats = dict()

        for bucket in self.cluster.buckets:
            sync_stats_per_bucket[bucket.name] = dict()
            for stat in sync_bucket_stats:
                sync_stats_per_bucket[bucket.name][stat] = 0

        total_syncs_across_cluster = 0

        for server in self.cluster.nodes_in_cluster:
            cbstats = Cbstats(server)
            node_sync_stats[server.ip] = dict()
            for bucket in self.cluster.buckets:
                result = cbstats.all_stats(bucket.name)

                ep_fusion_bytes_synced = int(result.get("ep_fusion_bytes_synced", 0))
                ep_fusion_sync_attempts = int(result.get("ep_fusion_sync_attempts", 0))
                ep_fusion_syncs = int(result.get("ep_fusion_syncs", 0))
                fusion_pending_upload_bytes = int(result.get("fusion_pending_upload_bytes", 0))

                sync_stats_per_bucket[bucket.name]["ep_fusion_bytes_synced"] += ep_fusion_bytes_synced
                sync_stats_per_bucket[bucket.name]["ep_fusion_sync_attempts"] += ep_fusion_sync_attempts
                sync_stats_per_bucket[bucket.name]["ep_fusion_syncs"] += ep_fusion_syncs

                node_sync_stats[server.ip]["fusion_pending_upload_bytes"] = fusion_pending_upload_bytes

                total_syncs_across_cluster += ep_fusion_syncs

            if flag_violations and node_sync_stats[server.ip]["fusion_pending_upload_bytes"] > self.fusion_max_pending_upload_bytes:
                self.log.warning(f"fusion_pending_upload_bytes OVER THRESHOLD: {node_sync_stats[server.ip]['fusion_pending_upload_bytes']} > {self.fusion_max_pending_upload_bytes}")
                self.pending_bytes_violations.append([server.ip, node_sync_stats[server.ip]["fusion_pending_upload_bytes"]])

        self.log.info(f"Total Syncs across cluster so far: {total_syncs_across_cluster}")
        self.log.info(f"Bucket Sync Stats: {sync_stats_per_bucket}")
        self.log.info(f"Node Sync Stats: {node_sync_stats}")

        return sync_stats_per_bucket, node_sync_stats, total_syncs_across_cluster


    def validate_buckets_synced_to_log_store(self, buckets):
        """Validate that the given buckets are actively syncing to the Fusion
        log store.

        For each bucket this asserts:
          1. cbstats show sync progress (ep_fusion_syncs > 0 and
             ep_fusion_bytes_synced > 0, aggregated across nodes).
          2. No sync failures (ep_fusion_sync_failures == 0 on every node).
          3. The bucket has a non-empty log-store directory (NFS du > 0).
             Skipped for the S3 backend, where per-bucket directory DU is not
             applicable; the cbstats checks above still validate syncing.
        """
        bucket_names = [bucket.name for bucket in buckets]
        self.log.info(f"Validating log-store sync for new buckets: {bucket_names}")
        failures = list()

        # 1) Aggregated sync stats per bucket must show progress
        sync_stats_per_bucket, _, _ = self.get_fusion_sync_stats()
        for bucket in buckets:
            stats = sync_stats_per_bucket.get(bucket.name, {})
            syncs = stats.get("ep_fusion_syncs", 0)
            bytes_synced = stats.get("ep_fusion_bytes_synced", 0)
            self.log.info(f"Bucket '{bucket.name}': ep_fusion_syncs={syncs}, "
                          f"ep_fusion_bytes_synced={bytes_synced}")
            if syncs <= 0 or bytes_synced <= 0:
                failures.append(f"Bucket '{bucket.name}' shows no sync progress "
                                f"(ep_fusion_syncs={syncs}, "
                                f"ep_fusion_bytes_synced={bytes_synced})")

        # 2) No sync failures on any node
        for server in self.cluster.nodes_in_cluster:
            cbstats = Cbstats(server)
            for bucket in buckets:
                try:
                    result = cbstats.all_stats(bucket.name)
                    sync_failures = int(result.get("ep_fusion_sync_failures", 0))
                    if sync_failures:
                        failures.append(f"Bucket '{bucket.name}' on {server.ip} "
                                        f"has ep_fusion_sync_failures={sync_failures}")
                except Exception as e:
                    self.log.warning(f"Error fetching sync stats from "
                                     f"{server.ip}:{bucket.name} - {e}")
            cbstats.disconnect()

        # 3) Log-store directory for each bucket must be non-empty (NFS only)
        if self.log_store == "s3":
            self.log.info("S3 log store: skipping per-bucket log-store directory "
                          "DU check (covered by cbstats sync stats above)")
        else:
            nfs_ssh = RemoteMachineShellConnection(self.nfs_server)
            for bucket in buckets:
                bucket_uuid = self.get_bucket_uuid(bucket.name)
                log_store_path = os.path.join(self.nfs_server_path, "kv", bucket_uuid)
                o, e = nfs_ssh.execute_command(f"du -sb {log_store_path}")
                try:
                    du_bytes = int(o[0].split("\t")[0])
                except (IndexError, ValueError):
                    du_bytes = 0
                self.log.info(f"Bucket '{bucket.name}': log-store DU={du_bytes} "
                              f"bytes at {log_store_path}")
                if du_bytes <= 0:
                    failures.append(f"Bucket '{bucket.name}' has an empty/missing "
                                    f"log-store directory (DU={du_bytes} bytes at "
                                    f"{log_store_path})")
            nfs_ssh.disconnect()

        self.assertFalse(failures,
                         f"New bucket log-store sync validation failed: {failures}")
        self.log.info("New bucket log-store sync validation PASSED")


    def get_fusion_status_stats(self, validate=False):

        status_stat_dict = dict()

        status, content = FusionRestAPI(self.cluster.master).get_fusion_status()
        if status:
            for node in content["nodes"]:
                total_pending_bytes = 0
                for bucket in content["nodes"][node]["buckets"]:
                    total_pending_bytes += content["nodes"][node]["buckets"][bucket]["snapshotPendingBytes"]
                status_stat_dict[node] = {"snapshot_pending_bytes": total_pending_bytes}

                if validate and total_pending_bytes > self.fusion_max_pending_upload_bytes:
                    self.log.warning(f"snapshot_pending_bytes OVER THRESHOLD: {total_pending_bytes} > {self.fusion_max_pending_upload_bytes} for node {node}")
                    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    self.snapshot_pending_bytes_violations.append([node, total_pending_bytes, timestamp])

        self.log.info(f"/fusion/status stats = {status_stat_dict}")

        return status_stat_dict


    def monitor_resource_loop(self, stop_event, samples, monitor_interval_sec=30):
        """Background thread target that periodically collects CPU and Magma
        memory stats and appends them to ``samples``.

        Args:
            stop_event:           threading.Event — loop exits when set.
            samples:              list to append sample dicts into.
            monitor_interval_sec: seconds to sleep between collections.

        Sample dict shape::

            {
                "tick": int,
                "timestamp": str,
                "cpu": {hostname: {"cpu_utilization_pct": float}},
                "magma_mem": {
                    bucket_name: {
                        node_ip: {"total_mem_used_bytes": int}
                    }
                }
            }
        """
        tick = 0
        while not stop_event.is_set():
            tick += 1
            ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            sample = {"tick": tick, "timestamp": ts, "cpu": {}, "magma_mem": {}}

            # ---- CPU (one REST call covers all nodes) ----
            try:
                cluster_stats = self.cluster_util.get_cluster_stats(
                    self.cluster.master
                )
                for hostname, node_stats in cluster_stats.items():
                    # cpu_utilization_rate is reported as a % of the machine's
                    # total capacity (all cores). Multiply by the core count to
                    # express it as a % of a single core (0-100*num_cores).
                    cpu = node_stats.get("cpu_utilization", 0) or 0
                    num_cores = node_stats.get("cpu_count") or 1
                    cpu = cpu * num_cores
                    sample["cpu"][hostname] = {
                        "cpu_utilization_pct": round(cpu, 2),
                    }
                    self.log.info(
                        f"[resource_monitor] tick={tick} ts={ts} "
                        f"node={hostname} cores={num_cores} cpu={cpu:.1f}%"
                    )
            except Exception as exc:
                self.log.warning(
                    f"[resource_monitor] tick={tick} cluster_stats error: {exc}"
                )

            # ---- Magma TotalMemUsed (cbstats, per bucket per node) ----
            for bucket in self.cluster.buckets:
                sample["magma_mem"][bucket.name] = {}
                cluster_total_mem = 0
                for server in self.cluster.nodes_in_cluster:
                    try:
                        cbstats_obj = Cbstats(server)
                        result = cbstats_obj.all_stats(bucket.name)
                        mem = int(result.get("ep_magma_total_mem_used", 0))
                        mem_secondary = int(result.get("mem_used_secondary", 0))
                        file_map_mem_used = int(result.get("ep_fusion_file_map_mem_used", 0))
                        mem += file_map_mem_used
                    except Exception as exc:
                        self.log.warning(
                            f"[resource_monitor] tick={tick} "
                            f"cbstats error node={server.ip} "
                            f"bucket={bucket.name}: {exc}"
                        )
                        mem = 0
                        mem_secondary = 0
                    cluster_total_mem += mem
                    sample["magma_mem"][bucket.name][server.ip] = {
                        "total_mem_used_bytes": mem,
                        "mem_used_secondary_bytes": mem_secondary,
                    }
                    self.log.info(
                        f"[resource_monitor] tick={tick} ts={ts} "
                        f"bucket={bucket.name} node={server.ip} "
                        f"magma_TotalMemUsed={mem / (1024**2):.2f} MiB "
                        f"mem_used_secondary={mem_secondary / (1024**2):.2f} MiB"
                    )
                self.log.info(
                    f"[resource_monitor] tick={tick} ts={ts} "
                    f"bucket={bucket.name} cluster_magma_TotalMemUsed="
                    f"{cluster_total_mem / (1024**2):.2f} MiB"
                )

            samples.append(sample)
            stop_event.wait(timeout=monitor_interval_sec)

    def perform_multiple_updates(self, upsert_iterations=None, wait_time_before_start=30, ops_rate=10000, update_start=None, update_end=None):

        self.sleep(wait_time_before_start, "Wait before starting update workload")

        num_upsert_iterations = upsert_iterations if upsert_iterations is not None else self.upsert_iterations

        mutate = 1
        while num_upsert_iterations > 0:
            self.doc_ops = "update"
            self.reset_doc_params()
            self.update_start = update_start if update_start is not None else 0
            self.update_end = update_end if update_end is not None else self.num_items
            self.log.info(f"Performing update workload iteration: {self.upsert_iterations - num_upsert_iterations + 1}")
            self.log.info(f"Update start = {self.update_start}, Update End = {self.update_end}")
            self.java_doc_loader(wait=True, skip_default=self.skip_load_to_default_collection, monitor_ops=False, mutate=mutate, ops_rate=ops_rate)
            num_upsert_iterations -= 1
            mutate += 1
            self.sleep(30, "Wait after update workload")
