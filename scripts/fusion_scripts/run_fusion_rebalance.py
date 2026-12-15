#!/usr/bin/env python3

import requests
import json
import subprocess
import time
import argparse
import sys
import os
from typing import List, Set
import paramiko
import socket
import concurrent.futures
import threading
import shutil
import traceback
from collections import deque

# Constants that don't vary
REBALANCE_PLAN_FILE = "/root/fusion/reb_plan.json"
MANIFEST_OUTPUT_DIR = "/root/fusion/out"
NODE_PORT = 18091
DATA_PATH = "/data"

def _raise_for_status(response):
    """response.raise_for_status(), but with ns_server's response body in
    the message. The body says why a request was rejected (e.g. why
    /controller/addNode or /controller/rebalance returned 400); the stock
    HTTPError only has the status line and URL."""
    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as e:
        body = (response.text or "").strip()[:2000]
        raise requests.exceptions.HTTPError(
            f"{e}. Response body: {body}", response=response) from None


def load_config(config_file: str, env: str) -> dict:
    if not config_file:
        raise ValueError("Config file path is required")
    if not os.path.exists(config_file):
        raise FileNotFoundError(f"Config file not found: {config_file}")

    with open(config_file, 'r') as f:
        config = json.load(f)
        if env not in config:
            raise ValueError(f"Environment '{env}' not found in config file")
        return config[env]

# API Endpoints
API_NODE_INIT = "/nodeInit"
API_ADD_NODE = "/controller/addNode"
API_REMOVE_NODE = "/controller/ejectNode"
API_PREPARE_REBALANCE = "/controller/fusion/prepareRebalance"
API_UPLOAD_VOLUMES = "/controller/fusion/uploadMountedVolumes"
API_START_REBALANCE = "/controller/rebalance"

class RebalanceAutomation:
    def __init__(self, base_url: str, username: str, password: str, current_nodes: List[str],
                 new_nodes: List[str], config: dict, rebalanceID: str, dry_run: bool = False, replica_update: bool = False,
                 skip_file_linking: bool = False, force_sync_during_sleep: bool = False, stop_before_rebalance: bool = False,
                 min_storage_size: int = None, manifest_parts: int = 20, log_store: str = "nfs",
                 guest_storage_dest_path: str = None, log_store_uri: str = None,
                 rate_limit: int = None, snapshot_lifetime_sec: int = None):

        self.base_url = base_url.rstrip('/')
        self.auth = (username, password)
        self.current_nodes = current_nodes
        self.new_nodes = new_nodes
        self.dry_run = dry_run
        self.config = config
        self.rebalanceID = rebalanceID
        self.replica_update = replica_update
        self.skip_file_linking = skip_file_linking
        self.force_sync_during_sleep = force_sync_during_sleep
        self.stop_before_rebalance = stop_before_rebalance
        self.min_storage_size = min_storage_size
        self.manifest_part = manifest_parts
        self.log_store = log_store
        self.guest_storage_dest_path = guest_storage_dest_path
        self.log_store_uri = log_store_uri
        self.rate_limit = rate_limit
        self.snapshot_lifetime_sec = snapshot_lifetime_sec

        if os.path.exists(REBALANCE_PLAN_FILE): os.remove(REBALANCE_PLAN_FILE)
        if os.path.exists(MANIFEST_OUTPUT_DIR): shutil.rmtree(MANIFEST_OUTPUT_DIR)

        # Create output directory if it doesn't exist
        if not self.dry_run and not os.path.exists(MANIFEST_OUTPUT_DIR):
            os.makedirs(MANIFEST_OUTPUT_DIR)

    def _execute_command(self, cmd: str, explanation: str) -> subprocess.CompletedProcess:
        """Execute a shell command with dry run support."""
        print(f"Executing: {explanation}")
        print(f"Command: {cmd}")

        try:
            result = subprocess.run(
                cmd,
                shell=True,
                check=True,
                capture_output=True,
                text=True
            )
            if result.stdout:
                print("Command output:", result.stdout)
            return result
        except subprocess.CalledProcessError as e:
            print(f"Command failed with exit code {e.returncode}")
            print("Error output:", e.stderr, e.stdout)
            raise

    def get_ejected_nodes(self) -> Set[str]:
        """Calculate nodes that are being removed."""
        current_set = set(self.current_nodes)
        new_set = set(self.new_nodes)
        return current_set - new_set

    def prepare_rebalance(self) -> tuple[str, List[str]]:
        """Prepare the rebalance plan and return the UUID and involved nodes."""
        keep_nodes = ','.join(f'ns_1@{node}' for node in self.new_nodes)
        url = f"{self.base_url}{API_PREPARE_REBALANCE}"

        data = {'keepNodes': keep_nodes}
        if self.snapshot_lifetime_sec is not None:
            data['snapshotLifetimeSec'] = self.snapshot_lifetime_sec

        retry_count = 5

        while retry_count > 0:

            try:
                retry_count -= 1
                start_time = time.time()
                response = requests.post(url, auth=self.auth, data=data)
                _raise_for_status(response)
                plan_data = response.json()
                end_time = time.time()

                print("prepareRebalance time taken = ", end_time - start_time, "seconds")

                # Save the rebalance plan
                with open(REBALANCE_PLAN_FILE, 'w') as f:
                    json.dump(plan_data, f, indent=2)

                # Extract involved nodes from the plan, keeping the "ns_1@" prefix
                involved_nodes = list(plan_data['nodes'].keys())
                return plan_data['planUUID'], involved_nodes
            except requests.exceptions.RequestException as e:
                print(f"Failed to prepare rebalance: {str(e)}")
                print(f"Sleeping for 60 seconds before retrying PrepareRebalance")
                time.sleep(60)
                if retry_count == 0:
                    raise

    def split_manifest(self):
        """Split the rebalance manifest."""
        if not os.path.exists(REBALANCE_PLAN_FILE) and not self.dry_run:
            raise FileNotFoundError(f"Rebalance plan file {REBALANCE_PLAN_FILE} not found")

        cmd = f"{self.config['accelerator_cli']} split-manifest -manifest {REBALANCE_PLAN_FILE} -output-dir {MANIFEST_OUTPUT_DIR} -parts {self.manifest_part} -min-storage-size {self.min_storage_size}"
        if self.log_store == "nfs":
            # An explicit override (e.g. a cloned cluster on a new log store)
            # wins; otherwise use the base_uri from config.json.
            base_uri = self.log_store_uri if self.log_store_uri else self.config['base_uri']
            cmd += f" -base-uri {base_uri}"
        elif self.log_store == "s3":
            cmd += f" -base-uri {self.log_store_uri}"
        self._execute_command(cmd, "Splitting rebalance manifest")

    def sync_manifests(self):
        """Sync manifest parts to destination path."""
        if not self.dry_run and not os.path.exists(MANIFEST_OUTPUT_DIR):
            raise FileNotFoundError(f"Manifest output directory {MANIFEST_OUTPUT_DIR} not found")

        # Determine if source or destination is S3 path
        is_s3_path = self.config['manifest_dest_path'].startswith('s3://')

        if is_s3_path:
            cmd = f"aws s3 sync {MANIFEST_OUTPUT_DIR}/ {self.config['manifest_dest_path']}"
        else:
            # Create destination directory if it doesn't exist
            if not self.dry_run and not os.path.exists(self.config['manifest_dest_path']):
                os.makedirs(self.config['manifest_dest_path'])
            cmd = f"rm -rf {self.config['manifest_dest_path']}/* ; cp -rp {MANIFEST_OUTPUT_DIR}/* {self.config['manifest_dest_path']}"

        self._execute_command(cmd, "Syncing manifest parts to destination")

    def upload_mounted_volumes(self, plan_uuid: str, involved_nodes: List[str]):
        """Upload the mounted volumes configuration."""
        if not plan_uuid:
            raise ValueError("Plan UUID is required")

        url = f"{self.base_url}{API_UPLOAD_VOLUMES}"

        # Prepare the guest volume paths
        guest_paths = [f"/guests/{self.rebalanceID}/guest{i}" for i in range(1, self.manifest_part  + 1)]

        # Prepare the nodes configuration
        nodes_config = {
            "nodes": [
                {
                    "name": node,
                    "guestVolumePaths": guest_paths
                }
                for node in involved_nodes
            ]
        }

        try:
            response = requests.post(
                f"{url}?planUUID={plan_uuid}",
                auth=self.auth,
                json=nodes_config
            )
            _raise_for_status(response)
            return response.status_code
        except requests.exceptions.RequestException as e:
            print(f"Failed to upload mounted volumes: {str(e)}")
            raise

    def _setup_single_node(self, node: str) -> None:
        """Setup accelerator on a single node."""
        print(f"Setting up node: {node}")
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

        try:
            ssh.connect(node, username=self.config["ssh_username"], password=self.config["ssh_password"], timeout=30)
            cmd = f"{self.config['accelerator_binary']} ns_1@{node} {self.rebalanceID} {self.log_store}"
            if self.skip_file_linking:
                cmd += " --skip-file-linking"
            if self.guest_storage_dest_path:
                cmd += f" --guest-storage-dest-path {self.guest_storage_dest_path}"
            if self.log_store_uri:
                cmd += f" --log-store-uri {self.log_store_uri}"
            if self.rate_limit:
                cmd += f" --rate-limit {self.rate_limit}"
            print(cmd)

            # Start command
            stdin, stdout, stderr = ssh.exec_command(cmd, timeout=30)
            stdin.close()  # We don't need stdin

            # Use thread-safe printing
            print_lock = threading.Lock()
            # Last lines this node printed, for the failure message: the
            # stream below consumes stderr, so stderr.read() after exit is
            # empty and the error used to carry no reason at all.
            recent_output = deque(maxlen=30)

            # Stream both stdout and stderr in real-time
            while not stdout.channel.exit_status_ready():
                if stdout.channel.recv_ready():
                    stdout_line = stdout.channel.recv(1024).decode('utf-8', errors='ignore')
                    if stdout_line:
                        recent_output.extend(stdout_line.splitlines())
                        with print_lock:
                            print(f"[{node}] {stdout_line}", end='')
                if stderr.channel.recv_stderr_ready():
                    stderr_line = stderr.channel.recv_stderr(1024).decode('utf-8', errors='ignore')
                    if stderr_line:
                        recent_output.extend(
                            line for line in stderr_line.splitlines()
                            if "unable to resolve host" not in line)
                        with print_lock:
                            print(f"[{node}] {stderr_line}", end='', file=sys.stderr)

            # Get exit status
            exit_status = stdout.channel.recv_exit_status()
            # Collect what arrived after the loop above stopped, without
            # blocking: the stream was already consumed, and a blocking
            # stderr.read() on this 30s-timeout channel raised TimeoutError,
            # which replaced the node's real failure (8.5.0-1596 300370).
            stdout_rest, stderr_output = "", ""
            try:
                while stdout.channel.recv_ready():
                    stdout_rest += stdout.channel.recv(4096).decode(
                        'utf-8', errors='ignore')
                while stderr.channel.recv_stderr_ready():
                    stderr_output += stderr.channel.recv_stderr(4096).decode(
                        'utf-8', errors='ignore')
            except Exception as drain_error:
                stderr_output += f" (could not read the rest: {drain_error!r})"
            recent_output.extend(
                line for line in (stdout_rest + stderr_output).splitlines()
                if "unable to resolve host" not in line)
            if exit_status != 0:
                raise Exception(
                    f"Command failed on node {node} with exit status "
                    f"{exit_status}. STDERR: {stderr_output.strip()} "
                    f"Last output lines: {' || '.join(recent_output)}"
                )

        except Exception as e:
            print(f"Error setting up node {node}: {str(e)}")
            raise
        finally:
            ssh.close()

    def setup_new_nodes(self, nodes_involved):
        """Setup accelerator on new nodes that aren't in current nodes in parallel."""

        nodes_to_setup = nodes_involved

        if not nodes_to_setup:
            print("No new nodes to setup")
            return

        # Run setups in parallel using a thread pool
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(nodes_to_setup)) as executor:
            future_to_node = {executor.submit(self._setup_single_node, node): node for node in nodes_to_setup}

            for future in concurrent.futures.as_completed(future_to_node):
                node = future_to_node[future]
                try:
                    future.result()
                    print(f"Successfully set up node: {node}")
                except Exception as e:
                    print(f"Failed to set up node {node}: {str(e)}")
                    raise

    def sync_log_store(self):
        """Force sync to log store."""
        url = f"{self.base_url}/controller/fusion/syncLogStore"

        try:
            print("Forcing sync to log store...")
            response = requests.post(url, auth=self.auth)
            _raise_for_status(response)
            print(f"Force sync completed - Status: {response.status_code}")
            return response.status_code
        except requests.exceptions.RequestException as e:
            print(f"Failed to force sync: {str(e)}")
            raise

    def start_rebalance(self, plan_uuid: str):
        """Start the rebalance process."""
        if not plan_uuid:
            raise ValueError("Plan UUID is required")

        url = f"{self.base_url}{API_START_REBALANCE}"
        # Include all nodes (both current and new) in knownNodes
        all_nodes = set(self.current_nodes) | set(self.new_nodes)
        known_nodes = ','.join(f'ns_1@{node}' for node in all_nodes)
        ejected_nodes = ','.join(f'ns_1@{node}' for node in self.get_ejected_nodes())

        data = {
            'knownNodes': known_nodes,
            'ejectedNodes': ejected_nodes,
            'planUUID': plan_uuid
        }

        try:
            response = requests.post(url, auth=self.auth, data=data)
            _raise_for_status(response)
            return response.status_code
        except requests.exceptions.RequestException as e:
            print(f"Failed to start rebalance: {str(e)}")
            raise

    def _configure_node_data_path(self, node: str) -> None:
        """Initialize node with the data path."""
        url = f"http://{node}:8091{API_NODE_INIT}"

        try:
            print(f"Initializing node {node}...")
            response = requests.post(
                url,
                auth=self.auth,
                data={'dataPath': DATA_PATH}
            )
            _raise_for_status(response)
            print(f"Successfully initialized node {node}")
        except requests.exceptions.RequestException as e:
            print(f"Failed to initialize node {node}: {str(e)}")
            raise

    def add_nodes(self):
        """Add new nodes to the cluster."""
        new_nodes_set = set(self.new_nodes)
        current_nodes_set = set(self.current_nodes)
        nodes_to_add = new_nodes_set - current_nodes_set

        if not nodes_to_add:
            print("No new nodes to add")
            return

        add_url = f"{self.base_url}{API_ADD_NODE}"

        for node in nodes_to_add:
            try:
                # Then add the node to the cluster
                print(f"Adding node {node} to cluster...")
                data = {
                    'hostname': f'https://{node}:{NODE_PORT}',
                    'user': self.auth[0],
                    'password': self.auth[1]
                }
                response = requests.post(add_url, auth=self.auth, data=data)
                _raise_for_status(response)
                print(f"Successfully added node: {node}")
            except Exception as e:
                print(f"Failed to add node {node}: {str(e)}")
                raise


def parse_node_list(nodes_str: str) -> List[str]:
    """Parse comma-separated node list."""
    if not nodes_str:
        raise ValueError("Node list cannot be empty")
    return [node.strip() for node in nodes_str.split(',') if node.strip()]

def validate_nodes(current_nodes: List[str], new_nodes: List[str]):
    """Validate node lists."""
    if not current_nodes:
        raise ValueError("Current nodes list cannot be empty")
    if not new_nodes:
        raise ValueError("New nodes list cannot be empty")

def main():
    parser = argparse.ArgumentParser(description='Automate cluster rebalancing process')
    parser.add_argument('--current-nodes', required=True, help='Comma-separated list of current node IPs')
    parser.add_argument('--new-nodes', required=True, help='Comma-separated list of new node IPs')
    parser.add_argument('--base-url', default='http://localhost:8091', help='Base URL for the cluster')
    parser.add_argument('--username', default='Administrator', help='Cluster admin username')
    parser.add_argument('--password', default='password', help='Cluster admin password')
    parser.add_argument('--dry-run', action='store_true', help='Perform a dry run without making actual changes')
    parser.add_argument('--config', default='config.json', help='Path to JSON configuration file')
    parser.add_argument('--env', choices=['aws', 'local'], required=True, help='Environment to run in (aws or local)')
    parser.add_argument('--sleep-time', type=int, default=0, help='Time to sleep in seconds (default: 0)')
    parser.add_argument('--reb-count', type=int, default=1, help='Rebalance count')
    parser.add_argument('--replica-update', action='store_true', help='Replica Update Rebalance')
    parser.add_argument('--skip-file-linking', action='store_true', help='Skip File Linking')
    parser.add_argument('--force-sync-during-sleep', action='store_true', help='Force sync to log store during sleep after prepare rebalance')
    parser.add_argument('--stop-before-rebalance', action='store_true', help='Stop execution after acceleration, before calling start rebalance API')
    parser.add_argument('--min-storage-size', type=int, default=536870912, help='Minimum storage size per split part in bytes (default: 50GB)')
    parser.add_argument('--skip-add-nodes', action='store_true', help='To skip adding nodes API')
    parser.add_argument('--manifest-parts', type=int, default=20, help='Manifest parts')
    parser.add_argument('--log-store', default='nfs', help='Fusion Log Store')
    parser.add_argument('--s3-end-to-end', action='store_true', help='End to End S3 test')
    parser.add_argument('--guest-storage-dest-path', default=None, help='Override GUEST_STORAGE_PATH in run_local_accelerator.sh')
    parser.add_argument('--log-store-uri', default=None, help='Override BASE_URI in run_local_accelerator.sh')
    parser.add_argument('--rate-limit', type=int, default=None, help='Throttle accelerator-cli download throughput in bytes/sec (0/unset = unlimited)')
    parser.add_argument('--snapshot-lifetime-sec', type=int, default=None, help='Fusion snapshot lease validity in seconds for prepareRebalance (server default: 3600)')
    parser.add_argument('--case-number', type=int, default=0, help='Test case number for reb_plan file naming')

    args = parser.parse_args()

    try:
        config = load_config(args.config, args.env)
        current_nodes = parse_node_list(args.current_nodes)
        new_nodes = parse_node_list(args.new_nodes)
        validate_nodes(current_nodes, new_nodes)
        sleep_time = args.sleep_time
        reb_count = args.reb_count
        rebalanceID = f"reb{reb_count}"
        replica_update = args.replica_update
        skip_file_linking = args.skip_file_linking
        force_sync_during_sleep = args.force_sync_during_sleep
        stop_before_rebalance = args.stop_before_rebalance
        min_storage_size = args.min_storage_size
        skip_add_nodes = args.skip_add_nodes
        manifest_parts = args.manifest_parts
        log_store = args.log_store
        guest_storage_dest_path = args.guest_storage_dest_path
        log_store_uri = args.log_store_uri
        rate_limit = args.rate_limit
        snapshot_lifetime_sec = args.snapshot_lifetime_sec


        global REBALANCE_PLAN_FILE
        REBALANCE_PLAN_FILE = "/root/fusion/reb_plan_test{}_{}.json".format(args.case_number, reb_count)

        rebalancer = RebalanceAutomation(
            base_url=args.base_url,
            username=args.username,
            password=args.password,
            current_nodes=current_nodes,
            new_nodes=new_nodes,
            config=config,
            rebalanceID=rebalanceID,
            dry_run=args.dry_run,
            replica_update=replica_update,
            skip_file_linking=skip_file_linking,
            force_sync_during_sleep = force_sync_during_sleep,
            stop_before_rebalance = stop_before_rebalance,
            min_storage_size = min_storage_size,
            manifest_parts=args.manifest_parts,
            log_store=log_store,
            guest_storage_dest_path=guest_storage_dest_path,
            log_store_uri=log_store_uri,
            rate_limit=rate_limit,
            snapshot_lifetime_sec=snapshot_lifetime_sec
        )

        # Step 1: Add/Remove nodes
        if not skip_add_nodes:
            print("Adding new nodes to cluster...")
            rebalancer.add_nodes()

        # Step 2: Prepare rebalance and get UUID
        print("Preparing rebalance plan...")
        start = time.time()
        plan_uuid, involved_nodes = rebalancer.prepare_rebalance()
        reb_plan_time = time.time() - start
        print(f"Rebalance plan UUID: {plan_uuid}")
        print(f"prepareRebalance time taken = {reb_plan_time} seconds")

        sleep_time = max(10, sleep_time + 60 - reb_plan_time)
        print(f"Sleeping for {sleep_time} seconds after PrepareRebalance")
        time.sleep(sleep_time)

        if force_sync_during_sleep:
            rebalancer.sync_log_store()
            rebalancer.sync_log_store()
            time.sleep(60)

        # Step 3: Split manifest
        start = time.time()
        print("Splitting manifest into {} parts".format(manifest_parts))
        rebalancer.split_manifest()
        split_time_taken = time.time() - start
        print(f"Split manifest time taken = {split_time_taken} seconds")

        # Step 4: Sync manifests
        print("Syncing manifests...")
        rebalancer.sync_manifests()

        # Step 5: Upload mounted volumes
        print("Uploading mounted volumes configuration...")
        rebalancer.upload_mounted_volumes(plan_uuid, involved_nodes)

        involved_nodes_list = [node.split("@", 1)[1] for node in involved_nodes]
        print("Involved nodes list =", involved_nodes_list)

        # Step 6: Setup new nodes
        print("Setting up new nodes...")
        start = time.time()
        rebalancer.setup_new_nodes(nodes_involved=involved_nodes_list)
        acceleration_time_taken = time.time() - start
        print(f"Accleration time taken = {acceleration_time_taken} seconds")

        # Step 7: Start rebalance (only if not stopping early)
        if not stop_before_rebalance:
            print("Starting rebalance process...")
            rebalancer.start_rebalance(plan_uuid)
            print("Rebalance automation completed successfully!")
        else:
            print("Stopping before rebalance as requested")
            print(f"PLAN_UUID={plan_uuid}")
            print(f"INVOLVED_NODES={','.join(involved_nodes_list)}")
            print("Acceleration completed successfully!")

    except Exception as e:
        # Type and repr as well: some exceptions (e.g. socket timeouts) have
        # an empty str(), which left 'Error during rebalance automation:'
        # with no reason.
        print(f"Error during rebalance automation: {type(e).__name__}: "
              f"{str(e) or repr(e)}", file=sys.stderr)
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    main()
