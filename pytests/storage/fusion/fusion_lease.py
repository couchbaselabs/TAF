import json
import os
import threading
import time
import subprocess
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from rebalance_utils.retry_rebalance import RetryRebalanceUtil
from shell_util.remote_connection import RemoteMachineShellConnection
from storage.fusion.fusion_base import FusionBase
from storage.magma.magma_base import MagmaBaseTest
from cb_server_rest_util.fusion.fusion_api import FusionRestAPI

class FusionLease(MagmaBaseTest, FusionBase):
    def setUp(self):
        super(FusionLease, self).setUp()

        split_path = self.local_test_path.split("/")
        self.fusion_output_dir = "/" + os.path.join("/".join(split_path[1:4]), "fusion_output")
        subprocess.run(f"mkdir -p {self.fusion_output_dir}", shell=True, executable="/bin/bash")
        self.volume_ids = []
        self.retry_rebalance_util = RetryRebalanceUtil()
        # Volumes metadata_dump returned a volumeState for at some point;
        # a later 'not found' for these means the state was removed, not
        # that it was never readable.
        self.volumes_seen_with_state = set()

    def tearDown(self):
        super().tearDown()

    def initial_load(self):
        super().initial_load()
        # StorageBase.initial_load sets num_items to the bucket-wide total
        # only for the default loader. The sirius loaders load num_items
        # into every collection but leave num_items at one collection's
        # worth, so with num_collections=10/20 the tearDown count check
        # waited for 1/10th (1/20th) of the docs actually in the bucket.
        if self.load_docs_using != "default_loader":
            self.num_items = (self.init_items_per_collection
                              * self.get_loaded_collection_count())

    def _fetch_leases(self, ssh, volume_id, retries=3, retry_delay=2):
        """
        Leases of a Fusion volume from metadata_dump, as (status, leases):
          ("ok", [...])        - volumeState read; [] means no leases
          ("not_found", None)  - chronicle has no volumeState for the volume
          ("unreadable", None) - any other output that isn't JSON

        Each attempt tries localhost and then the node IP, takes the JSON
        from the first '{' line, and logs raw output and exit code when
        nothing parses. 'NotFound: ... volumeState not found' is kept apart
        from unreadable output so the checks can tell "no volume state"
        from "tool output we can't parse". volume_id is the plan's form,
        which metadata_dump takes as is.
        """
        uris = ["chronicle://localhost:8091", f"chronicle://{ssh.ip}:8091"]
        self._check_plan_volume(volume_id)
        not_found = False
        for attempt in range(1, retries + 1):
            for uri in uris:
                cmd = (f'/opt/couchbase/bin/fusion/metadata_dump '
                       f'--uri "{uri}" --volume-id "{volume_id}"')
                output, error, exit_code = ssh.execute_command(
                    cmd, debug=False, get_exit_code=True)
                lines = [line.strip() for line in output]
                start = next((i for i, line in enumerate(lines)
                              if line.startswith("{")), None)
                if start is not None:
                    try:
                        metadata = json.loads("\n".join(lines[start:]))
                        self.volumes_seen_with_state.add(volume_id)
                        return "ok", metadata.get("leases") or []
                    except ValueError:
                        pass
                if any("NotFound" in line and "volumeState" in line
                       for line in lines + [str(err) for err in error]):
                    not_found = True
                    break
                self.log.warning(
                    f"metadata_dump for {volume_id} via {uri} "
                    f"(attempt {attempt}/{retries}) returned no JSON. "
                    f"exit code: {exit_code}, output: {output}, "
                    f"error: {error}")
            if not_found:
                break
            if attempt < retries:
                time.sleep(retry_delay)
        if not_found:
            self.log.warning(f"metadata_dump: chronicle has no volumeState "
                             f"for {volume_id}")
            return "not_found", None
        self.log.error(f"Could not read leases for {volume_id} with "
                       f"metadata_dump after {retries} attempts")
        return "unreadable", None

    def _check_plan_volume(self, plan_volume_id):
        """
        Fail when a plan volume belongs to none of the test's buckets.

        metadata_dump takes the plan's volumeID as is
        ('kv/<bucketUUID>/kvstore-<vb>'; the Fusion2 reference's
        '<bucketName>/<bucketUUID>/kv/kvstore-<vb>' is out of date on 8.5).
        A UUID matching no test bucket means a stale plan from an earlier
        run (see _remove_stale_plan), whose volumes all read as 'no
        volumeState'.
        """
        parts = plan_volume_id.split("/")
        if len(parts) != 3 or parts[0] != "kv":
            return plan_volume_id
        bucket_uuid = parts[1]
        for bucket in self.cluster.buckets:
            uuid = getattr(bucket, "uuid", None) \
                or self.get_bucket_uuid(bucket.name)
            if uuid == bucket_uuid:
                return plan_volume_id
        raise Exception(f"Plan volume {plan_volume_id} belongs to bucket "
                        f"UUID {bucket_uuid}, which matches none of the "
                        f"test's buckets (stale rebalance plan?)")

    def extract_volume_ids_from_plan(self, ssh, plan_file_path):
        output, error = ssh.execute_command(f'cat "{plan_file_path}"')
        if not output or error:
            raise Exception(f"Failed to read rebalance plan: {error}")
        plan_data = json.loads("\n".join(output))
        volume_ids = []
        for _, manifests in plan_data.get("nodes", {}).items():
            for manifest in manifests:
                vid = manifest.get("volumeID")
                if vid:
                    volume_ids.append(vid)
        return volume_ids

    def _plan_file_path(self, rebalance_count=1):
        return (f"/root/fusion/reb_plan_test{self.case_number}_"
                f"{rebalance_count}.json")

    def _remove_stale_plan(self, ssh, rebalance_count=1):
        """Delete the plan file a previous run left on the master.

        Every run uses the same case number, and with skip_fusion_setup=True
        /root/fusion is never cleaned, so wait_for_plan() found the last
        job's plan the moment the rebalance started (8.5.0-1510 build
        297349: the monitor checked bucket f2c678fd... while the rebalance
        moved b938dca6...) and every volume came back 'no volumeState'.
        Call it before starting the rebalance."""
        plan_file_path = self._plan_file_path(rebalance_count)
        ssh.execute_command(f'rm -f "{plan_file_path}"')
        self.log.info(f"Removed any stale rebalance plan {plan_file_path}")

    def wait_for_plan(self, ssh, rebalance_count=1, timeout=300, poll_interval=5):
        plan_file_path = self._plan_file_path(rebalance_count)
        end_time = time.time() + timeout
        while time.time() < end_time:
            out, _ = ssh.execute_command(f'test -f "{plan_file_path}" && echo 1 || echo 0')
            if out and out[0].strip() == "1":
                return plan_file_path
            time.sleep(poll_interval)
        raise TimeoutError(f"Rebalance plan {plan_file_path} not found in {timeout}s")

    def monitor_leases_during_rebalance(self, ssh, monitor_duration=900,
                                        poll_interval=1):
        """Poll each volume of the rebalance plan until it shows a lease.

        A volume whose state is readable but has no lease fails at once (the
        plan's volumes are leased by prepareRebalance). A volume without a
        volumeState in chronicle is polled again until monitor_duration;
        if no volume of the plan ever has one within monitor_duration, the
        check can't be made and that is the failure reported.
        """
        plan_file = self.wait_for_plan(ssh, rebalance_count=1)
        self.volume_ids = self.extract_volume_ids_from_plan(ssh, plan_file)
        lease_acquired = set()
        not_found = set()
        end_time = time.time() + monitor_duration
        while time.time() < end_time \
                and len(lease_acquired) < len(self.volume_ids):
            for vid in self.volume_ids:
                if vid in lease_acquired:
                    continue
                status, leases = self._fetch_leases(ssh, vid)
                if status == "unreadable":
                    raise Exception(f"Could not read the leases of volume "
                                    f"{vid} during rebalance (metadata_dump "
                                    f"returned no JSON, see the warnings "
                                    f"above), so lease acquisition can't be "
                                    f"checked")
                if status == "not_found":
                    not_found.add(vid)
                    continue
                not_found.discard(vid)
                if not leases:
                    raise Exception(f"Volume {vid} failed to acquire lease "
                                    f"during rebalance")
                lease_acquired.add(vid)
            time.sleep(poll_interval)
        if not lease_acquired and len(not_found) == len(self.volume_ids):
            raise Exception(
                f"Chronicle had no volumeState for any of the "
                f"{len(self.volume_ids)} volumes of the rebalance plan "
                f"within {monitor_duration}s (e.g. {sorted(not_found)[:3]}), "
                f"so lease acquisition can't be checked")
        if len(lease_acquired) < len(self.volume_ids):
            missing = sorted(set(self.volume_ids) - lease_acquired)
            raise Exception(f"{len(missing)} of {len(self.volume_ids)} "
                            f"volumes never showed a lease within "
                            f"{monitor_duration}s (no volumeState: "
                            f"{len(not_found)}): {missing[:10]}")
        self.log.info(f"All volumes acquired leases: {len(lease_acquired)}")

    def validate_leases_released(self, ssh):
        """Verify all leases are released after rebalance.

        A volume without a volumeState counts as released only if its
        state was read earlier in the test (the state, and with it the
        lease, was removed). Otherwise nothing was ever read for it and the
        release can't be verified.
        """
        lease_release_failures = []
        for vid in self.volume_ids:
            status, leases = self._fetch_leases(ssh, vid)
            if status == "unreadable":
                lease_release_failures.append(
                    f"Could not read the leases of volume {vid} after "
                    f"rebalance")
            elif status == "not_found":
                if vid in self.volumes_seen_with_state:
                    self.log.info(f"Volume {vid} has no volumeState any "
                                  f"more after the rebalance, so it holds "
                                  f"no lease")
                else:
                    lease_release_failures.append(
                        f"Chronicle has no volumeState for volume {vid}, "
                        f"and none was ever read in this test, so the "
                        f"lease release can't be verified")
            elif leases:
                lease_release_failures.append(
                    f"Volume {vid} still has {len(leases)} lease(s) after "
                    f"rebalance: {leases}")
        if lease_release_failures:
            for f in lease_release_failures[:20]:
                self.log.error(f)
            raise Exception(f"Lease release check failed for "
                            f"{len(lease_release_failures)} of "
                            f"{len(self.volume_ids)} volumes, e.g. "
                            f"{lease_release_failures[0]}")
        self.log.info("All leases released successfully")

    def throttle_nfs_traffic(self, rate_limit):
        for server in self.cluster.servers:
            self.log.info(f"Throttling NFS traffic on {server.ip}")
            shell = RemoteMachineShellConnection(server)
            interface_cmd = rf"ip route get {self.nfs_server_ip} | grep -oP 'dev \K\S+'"
            o, e = shell.execute_command(interface_cmd)
            interface = o[0].strip()
            cmd1 = f"sudo tc qdisc add dev {interface} root handle 1: htb default 12"
            cmd2 = f"sudo tc class add dev {interface} parent 1: classid 1:1 htb rate {rate_limit} ceil {rate_limit}"
            cmd3 = f"sudo tc filter add dev {interface} protocol ip parent 1:0 prio 1 u32 match ip dst {self.nfs_server_ip} flowid 1:1"
            for cmd in [cmd1, cmd2, cmd3]:
                self.log.info(f"Executing CMD: {cmd}")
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

    def test_lease_acquire_and_release(self):
        self.initial_load()
        self.sleep(30, "Wait after initial load")
        ssh = RemoteMachineShellConnection(self.cluster.master)
        try:
            # Start rebalance in a separate thread
            rebalance_thread = threading.Thread(
                target=self.run_rebalance,
                kwargs={"output_dir": self.fusion_output_dir, "rebalance_count": 1},
            )
            self._remove_stale_plan(ssh, rebalance_count=1)
            rebalance_thread.start()
            # Start lease monitoring in parallel. Thread.join() doesn't
            # re-raise the target's exception, so a monitor failure used to
            # be printed and then ignored.
            monitor_error = list()

            def _monitor():
                try:
                    self.monitor_leases_during_rebalance(ssh)
                except Exception as ex:
                    monitor_error.append(ex)

            lease_thread = threading.Thread(target=_monitor)
            lease_thread.start()
            # Wait for both threads to finish
            rebalance_thread.join()
            lease_thread.join()
            if monitor_error:
                self.fail(f"Lease check during rebalance failed: "
                          f"{monitor_error[0]}")
            # Validate leases released after rebalance
            self.validate_leases_released(ssh)
        finally:
            ssh.disconnect()

    def monitor_rebalance_status(self, cluster, timeout=120):
        start_time = time.time()
        # Wait until rebalance status becomes 'running', then abort immediately
        while time.time() - start_time < timeout:
            try:
                status, progress = self.cluster_util.get_rebalance_status_and_progress(self.cluster)
                self.log.info(f"Rebalance status: {status}, progress: {progress}")
                if status == 'running':
                    # Abort rebalance as soon as it is detected running
                    stopped = self.cluster_util.stop_rebalance(self.cluster.master, wait_timeout=60,
                                                               include_failover=False)
                    if not stopped:
                        raise Exception("Failed to stop rebalance")
                    self.log.info("Rebalance aborted successfully")
                    return
            except Exception as e:
                self.log.info(f"Waiting for rebalance to start. Error: {e}")
            time.sleep(1)
        raise TimeoutError("Timed out waiting for rebalance to enter running state")

    def test_abort_rebalance_lease_handling(self):
        self.initial_load()
        self.sleep(30, "Wait after initial load")

        test_failure_condition = "delay_rebalance_start"
        self.retry_rebalance_util.induce_rebalance_test_condition(
            self.servers, delay_time=5 * 60 * 1000, test_failure_condition=test_failure_condition)
        try:
            self.sleep(5, "Wait for rebalance_start delay to take effect")
            ssh = RemoteMachineShellConnection(self.cluster.master)
            nodes_in_cluster = self.cluster.nodes_in_cluster
            kv_nodes = self.cluster.kv_nodes
            self.log.info(f"Nodes in cluster = {nodes_in_cluster}, KV nodes = {kv_nodes}")
            try:
                rebalance_thread = threading.Thread(
                    target=self.run_rebalance,
                    kwargs={"output_dir": self.fusion_output_dir, "rebalance_count": 1},
                )
                self._remove_stale_plan(ssh, rebalance_count=1)
                rebalance_thread.start()
                # Ensure we know the volumes to check before aborting
                plan_file = self.wait_for_plan(ssh, rebalance_count=1, timeout=300, poll_interval=2)
                self.volume_ids = self.extract_volume_ids_from_plan(ssh, plan_file)
                monitor_rebalance_status_thread = threading.Thread(
                    target=self.monitor_rebalance_status,
                    args=(self.cluster, 600)
                )
                monitor_rebalance_status_thread.start()
                monitor_rebalance_status_thread.join()
                # Wait for leases to be released after abort (poll with timeout)
                end_time = time.time() + 180
                while True:
                    try:
                        self.validate_leases_released(ssh)
                        break
                    except Exception:
                        if time.time() > end_time:
                            # One last validate to raise detailed error
                            self.validate_leases_released(ssh)
                        time.sleep(2)
                rebalance_thread.join()
            finally:
                ssh.disconnect()
        finally:
            self.retry_rebalance_util.delete_rebalance_test_condition(
                self.servers, test_failure_condition)
            self.cluster.nodes_in_cluster = nodes_in_cluster
            self.cluster.kv_nodes = kv_nodes

    def test_lease_expiry_before_rebalance_completion(self):
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Wait for data to sync to log store")

        snapshot_lifetime_sec = self.input.param("snapshot_lifetime_sec", 30)

        ssh = RemoteMachineShellConnection(self.cluster.master)
        try:
            # run_rebalance() calls self.fail() on failure, raised inside this
            # thread -- threading.Thread.join() never re-raises a target's
            # exception, so it has to be captured here and checked after join().
            rebalance_error = list()

            def _run_rebalance():
                try:
                    self.run_rebalance(output_dir=self.fusion_output_dir, rebalance_count=1,
                                       rebalance_sleep_time=900, force_sync_during_sleep=True,
                                       snapshot_lifetime_sec=snapshot_lifetime_sec)
                except Exception as ex:
                    rebalance_error.append(ex)

            rebalance_thread = threading.Thread(target=_run_rebalance)
            self._remove_stale_plan(ssh, rebalance_count=1)
            rebalance_thread.start()

            plan_file = self.wait_for_plan(ssh, rebalance_count=1)

            # Drive multiple rounds of updates so the magma bucket and the
            # fusion log store actually accumulate enough fragmentation to
            # cross the low thresholds configured for this test; a single
            # update pass leaves too little garbage for compaction to delete
            # any snapshotted log files.
            num_update_rounds = self.input.param("num_update_rounds", 3)
            self.perform_multiple_updates(upsert_iterations=num_update_rounds, ops_rate=50000)

            # Compact all buckets in parallel (rather than one at a time) so
            # the snapshot-deleting compaction lands together while the
            # rebalance is still mid-flight and the lease has expired.
            compaction_tasks = list()
            for bucket in self.cluster.buckets:
                self.log.info(f"Compacting bucket: {bucket.name}")
                compaction_tasks.append(self.task.async_compact_bucket(self.cluster.master, bucket))
            for task in compaction_tasks:
                self.task_manager.get_task_result(task)

            rebalance_thread.join()
            rebalance_result = not rebalance_error
            if rebalance_error:
                self.log.info(f"Rebalance failed as expected: {rebalance_error[0]}")

            self.assertFalse(rebalance_result,
                           "Rebalance should have failed due to deleted snapshot")
        finally:
            ssh.disconnect()
