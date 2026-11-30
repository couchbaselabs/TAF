import json
import os
import random
import subprocess
import threading
import time
from BucketLib.bucket import Bucket
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_server_rest_util.fusion.fusion_api import FusionRestAPI
from cb_tools.cbstats import Cbstats
from couchbase_helper.documentgenerator import doc_generator
from storage.fusion.fusion_base import FusionBase
from storage.magma.magma_base import MagmaBaseTest
from shell_util.remote_connection import RemoteMachineShellConnection


class FusionSync(MagmaBaseTest, FusionBase):
    def setUp(self):
        super(FusionSync, self).setUp()

        self.log.info("FusionSync setUp Started")

        self.upsert_iterations = self.input.param("upsert_iterations", 2)
        self.monitor_log_store = self.input.param("monitor_log_store", False)

        self.nfs_rate_limit = self.input.param("nfs_rate_limit", None)
        self.nfs_latency = self.input.param("nfs_latency", None)
        self.nfs_packet_loss = self.input.param("nfs_packet_loss", None)

        # Tracks whether log-store files have been made immutable (chattr +i).
        # Used by tearDown to restore mutability if a test fails before doing so.
        self.log_files_immutable = False

        # Maintain two dicts. One to monitor and one to record violations
        if self.monitor_log_store:
            self.kvstore_stats = dict()
            self.kvstore_violations = dict()
            for bucket in self.cluster.buckets:
                self.kvstore_stats[bucket.name] = dict()
                self.kvstore_violations[bucket.name] = dict()
                for i in range(bucket.numVBuckets):
                    self.kvstore_stats[bucket.name][i] = dict()
                    self.kvstore_violations[bucket.name][i] = dict()

    def tearDown(self):
        # Safety net: if a test made log-store files immutable and failed
        # before restoring them, the NFS cleanup (rm -rf) in the parent
        # tearDown would fail. Restore mutability before it runs.
        if getattr(self, "log_files_immutable", False):
            self.log.warning("Log-store files still immutable at teardown; "
                             "restoring mutability so NFS cleanup can proceed")
            try:
                self.make_log_files_mutable()
            except Exception as e:
                self.log.error(f"Failed to restore log-file mutability during "
                               f"teardown: {e}")

        if self.monitor_log_store:
            self.monitor = False
            self.sleep(10, "Wait after stopping monitor threads")

            for bucket in self.cluster.buckets:
                for kvstore_num in range(bucket.numVBuckets):
                    self.kvstore_stats[bucket.name][kvstore_num]["file_creation"] = \
                        list(self.kvstore_stats[bucket.name][kvstore_num]["file_creation"])
                    self.kvstore_stats[bucket.name][kvstore_num]["file_deletion"] = \
                        list(self.kvstore_stats[bucket.name][kvstore_num]["file_deletion"])

            stat_file_path = os.path.join(self.fusion_output_dir, "kvstore_stats.json")
            with open(stat_file_path, "w") as f:
                json.dump(self.kvstore_stats, f, indent=4)

            violation_file_path = os.path.join(self.fusion_output_dir, "kvstore_violations.json")
            with open(violation_file_path, "w") as f:
                json.dump(self.kvstore_violations, f, indent=4)

        super(FusionSync, self).tearDown()

    def test_fusion_sync(self):

        self.log.info("Fusion Sync Test Started")

        if self.monitor_log_store:
            monitor_threads = self.start_monitor_dir(validate=True)

        self.log.info("Starting initial load")
        self.initial_load()
        self.sleep(30, "Sleep after data loading")

        num_upsert_iterations = self.upsert_iterations
        while num_upsert_iterations > 0:
            self.doc_ops = "update"
            self.reset_doc_params()
            self.update_start = 0
            self.update_end = self.num_items
            self.log.info(f"Performing update workload iteration: {self.upsert_iterations - num_upsert_iterations + 1}")
            self.log.info(f"Update start = {self.update_start}, Update End = {self.update_end}")
            self.java_doc_loader(wait=True, skip_default=self.skip_load_to_default_collection, monitor_ops=False)
            num_upsert_iterations -= 1
            self.sleep(30, "Wait after update workload")

        if self.monitor_log_store:
            self.monitor = False
            for th in monitor_threads:
                th.join()


    def test_fusion_sync_network_failure(self):

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Block NFS Traffic
        self.block_nfs_traffic()

        self.sleep(30, "Wait after blocking traffic")

        du_th = threading.Thread(target=self.monitor_fusion_disk_usage)
        for bucket in self.cluster.buckets:
            stats_th = threading.Thread(target=self.monitor_fusion_sync_stats, args=[bucket])

        du_th.start()
        stats_th.start()

        # Perform another data workload
        self.log.info("Starting another workload after blocking NFS traffic")
        self.perform_workload(self.num_items,
                              self.num_items * 2,
                              ops_rate=10000)

        self.sleep(600, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Restore NFS traffic
        self.restore_nfs_traffic()

        self.sleep(600, "Sleep after restoring NFS traffic for Fusion Sync to resume")

        # Stopping monitoring threads
        self.monitor_du = False
        self.monitor_stats = False
        du_th.join()
        stats_th.join()

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        self.log.info("Validating item count after rebalance")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster,
                                                  self.num_items)


    def test_fusion_sync_with_crash(self):

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Start a crash thread which kills memcached in random intervals
        crash_th = threading.Thread(target=self.crash_during_sync)
        crash_th.start()

        self.sleep(30, "Sleep after starting crash thread")

        # Start another data workload
        self.log.info("Starting another workload")
        load_start, load_end = self.num_items, self.num_items * 2
        self.perform_workload(load_start, load_end, ops_rate=10000)

        self.sleep(600, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Stopping crash thread
        self.stop_crash = True
        crash_th.join()

        # The sirius REST loader runs with retry=0 and no durability, so
        # writes that failed or were lost while memcached was being killed
        # are never re-applied (8.5.0-1510: 391 docs short of 10M, and
        # 39k-44k per bucket in the 3-bucket variant, before the rebalance
        # ran). 'update' is an upsert, so this recreates exactly the missing
        # keys and leaves num_items unchanged.
        self.log.info(f"Re-applying the crash-window writes "
                      f"{load_start}:{load_end} now that the crashes have "
                      f"stopped")
        self.perform_workload(load_start, load_end, doc_op="update",
                              ops_rate=10000)

        self.sleep(30, "Wait before performing a Fusion Rebalance")

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        self.verify_item_count(stage="after the Fusion rebalance")


    def test_fusion_sync_throttling(self):

        force_sync_during_upload = self.input.param("force_sync_during_upload", False)

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        self.sleep(60, "Wait before applying throttling limits")

        # Apply NFS throttling
        self.throttle_nfs_traffic(rate_limit=self.nfs_rate_limit,
                                  latency_ms=self.nfs_latency,
                                  loss_percent=self.nfs_packet_loss)

        self.sleep(30, "Wait after applying throttling limits")

        du_th = threading.Thread(target=self.monitor_fusion_disk_usage)
        for bucket in self.cluster.buckets:
            stats_th = threading.Thread(target=self.monitor_fusion_sync_stats, args=[bucket])

        du_th.start()
        stats_th.start()

        # Perform another data load
        self.log.info("Starting another workload")
        doc_loading_tasks = self.perform_workload(self.num_items,
                                                  self.num_items * 2,
                                                  ops_rate=10000,
                                                  wait=False)

        self.sleep(120, "Wait before starting force sync in a loop")

        if force_sync_during_upload:
            sync_th = threading.Thread(target=self.force_fusion_sync_loop)
            sync_th.start()

        for task in doc_loading_tasks:
            self.doc_loading_tm.get_task_result(task)

        self.sleep(300, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        if force_sync_during_upload:
            sync_th.join()

        # Remove NFS throttling
        self.remove_nfs_throttling()

        self.sleep(600, "Sleep after removing NFS throttling for Fusion Sync to resume")

        # Stopping monitoring threads
        self.monitor_du = False
        self.monitor_stats = False
        du_th.join()
        stats_th.join()

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        self.log.info("Validating item count after rebalance")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster,
                                                  self.num_items)


    def test_fusion_reupload_from_scratch(self):

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Make files on log store immutable to pause log cleaning
        self.make_log_files_immutable()

        try:
            self.sleep(30, "Wait after making files immutable")

            # Delete Fusion sync state files
            self.delete_sync_state_files()

            du_th = threading.Thread(target=self.monitor_fusion_disk_usage)
            du_th.start()

            self.sleep(60, "Wait after deleting sync state files")

            # Load more data so that a sync is made to the log store
            self.perform_workload(self.num_items, self.num_items + 500000,
                                  "create", ops_rate=5000)
            self.sleep(300, "Wait after performing data load")

            self.monitor_du = False
            du_th.join()

            # Perform a Fusion Rebalance
            self.log.info("Running a Fusion rebalance")
            nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                                  rebalance_count=1)

            self.log.info("Monitoring active guest volumes")
            guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
            guest_volume_th.start()
            guest_volume_th.join()

            self.cluster_util.print_cluster_stats(self.cluster)
            self.bucket_util.print_bucket_stats(self.cluster)

            self.log.info("Validating item count after rebalance")
            self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                         self.cluster.buckets)
            self.bucket_util.verify_stats_all_buckets(self.cluster,
                                                      self.num_items)
        finally:
            # Always restore mutability so log cleaning resumes and, critically,
            # so NFS cleanup can delete these files even if the block above fails.
            self.make_log_files_mutable()

        du_th = threading.Thread(target=self.monitor_fusion_disk_usage)
        du_th.start()

        self.sleep(180, "Wait, monitoring log store DU")

        self.monitor_du = False
        du_th.join()

        # While the log files were immutable, every checkpoint that had to
        # rewrite or remove one failed (8.5.0-1510: 106-187 checkpoint
        # failures per node and bucket, nothing else), and the tearDown
        # health check flagged those. They are caused by the test. Count
        # only failures from here on, now the files are writable again.
        self.record_fusion_failure_baseline(
            reason="log files were immutable on purpose until now")


    def test_crash_during_large_file_sync(self):

        crash_interval = self.input.param("crash_interval", 60)

        self.log.info("Verifying that Fusion is disabled initially")
        status, content = FusionRestAPI(self.cluster.master).get_fusion_status()
        self.log.info(f"Status = {status}, Content = {content}")

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Enable Fusion
        self.log.info("Configuring Fusion settings")
        self.configure_fusion()
        self.log.info("Enabling Fusion midway")
        enable_fusion_th = threading.Thread(target=self.enable_fusion, args=[])
        enable_fusion_th.start()

        crash_th = threading.Thread(target=self.crash_during_sync, args=[int(crash_interval), 600])
        crash_th.start()

        enable_fusion_th.join()
        self.stop_crash = True
        crash_th.join()

        self.sleep(60, "Wait after Fusion is enabled")

        # Perform a workload
        self.perform_workload(self.num_items, self.num_items * 1.5,
                              "create", ops_rate=10000)
        self.sleep(sleep_time, "Wait after performing data load")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        self.log.info("Validating item count after rebalance")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster,
                                                  self.num_items)


    def test_crash_during_upload_with_rebalance(self):

        num_iterations = self.input.param("num_iterations", 5)
        crash_wait_time = self.input.param("crash_wait_time", 30)

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Sleep after data loading")

        self.log.info("Setting migration rate limit to {0} MB/s".format(
            self.fusion_migration_rate_limit / (1024 * 1024)))
        ClusterRestAPI(self.cluster.master).\
            manage_global_memcached_setting(fusion_migration_rate_limit=self.fusion_migration_rate_limit)

        self.log.info("Starting continuous overwrite workload at 5000 ops/sec")
        doc_loading_tasks = self.perform_workload(0, self.num_items, doc_op="update",
                                                   wait=False, ops_rate=5000)

        rebalance_count = 1
        for iteration in range(1, num_iterations + 1):
            self.log.info("=== Iteration {0}/{1} ===".format(iteration, num_iterations))

            self.log.info("Killing memcached on all nodes")
            for server in self.cluster.nodes_in_cluster:
                shell = RemoteMachineShellConnection(server)
                try:
                    self.log.info("Killing memcached on {0}".format(server.ip))
                    shell.kill_memcached()
                finally:
                    shell.disconnect()

            self.sleep(crash_wait_time, "Wait for bucket recovery")
            self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)

            self.log.info("Validating reads from disk after crash")
            self.perform_batch_reads(num_docs_to_validate=min(self.num_items, 1000000),
                                     batch_size=500000, validate_docs=True)

            self.log.info("Running a Fusion rebalance (swap rebalance)")
            nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                                  rebalance_count=rebalance_count)
            rebalance_count += 1

            self.log.info("Monitoring active guest volumes")
            guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
            guest_volume_th.start()
            guest_volume_th.join()

            self.cluster_util.print_cluster_stats(self.cluster)
            self.bucket_util.print_bucket_stats(self.cluster)

            self.log.info("Validating reads from FusionFS after rebalance")
            self.perform_batch_reads(num_docs_to_validate=min(self.num_items, 1000000),
                                     batch_size=500000, validate_docs=True)

            self.log.info("Checking uploader info (validate no upload from scratch)")
            self.get_fusion_uploader_info()

        self.log.info("Stopping continuous update workload")
        for task in doc_loading_tasks:
            self.doc_loading_tm.get_task_result(task)

        self.log.info("Validating item count after all iterations")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)


    def test_fusion_sync_remove_write_permissions(self):

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Remove write permission on the log store
        self.remove_write_permissions_log_store()

        self.sleep(30, "Wait after removing permissions")

        # Perform another data load
        self.perform_workload(self.num_items, self.num_items * 2,
                              "create", ops_rate=10000)
        self.sleep(sleep_time, "Wait after performing data load")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        du_th = threading.Thread(target=self.monitor_fusion_disk_usage, args=[5])
        du_th.start()

        self.sleep(30, "Wait before restoring write permissions")
        self.restore_write_permissions_log_store()

        self.sleep(200, "Wait after restoring write permissions")

        self.monitor_du = False
        du_th.join()

        # Perform another Fusion Rebalance
        self.log.info("Running a Fusion rebalance after restoring write permissions")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=2,
                                              rebalance_sleep_time=60)
        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)


    def test_fusion_bucket_delete_during_slow_uploads(self):

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        self.sleep(60, "Wait before applying throttling limits")

        # Apply NFS throttling
        self.throttle_nfs_traffic(rate_limit="400kbit")

        self.sleep(30, "Wait after applying throttling limits")

        # Perform another data load
        self.log.info("Starting another workload")
        self.perform_workload(self.num_items, self.num_items * 2, ops_rate=10000)

        # 6. Delete both buckets while Fusion is being enabled.
        self.log.info("Deleting all buckets during sync to Fusion")
        self.bucket_util.delete_all_buckets(self.cluster)

        # 7. Deleting mid-enable must be handled gracefully.
        self.assertEqual(len(self.cluster.buckets), 0,
                         "Buckets were not deleted during sync to Fusion")

        self.sleep(300, "Sleep after data loading")

        # Remove NFS throttling
        self.remove_nfs_throttling()


    def test_fusion_rebalance_during_slow_uploads(self):

        rebalance_method = self.input.param("rebalance_method", "fusion") # fusion / dcp
        dcp_rebalance_type = self.input.param("dcp_rebalance_type", "rebalance_out") # rebalance_out / swap_rebalance

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        self.sleep(60, "Wait before applying throttling limits")

        # Apply NFS throttling
        self.throttle_nfs_traffic(rate_limit="400kbit")

        self.sleep(30, "Wait after applying throttling limits")

        # Perform another data load
        self.log.info("Starting another workload")
        doc_loading_tasks = self.perform_workload(self.num_items,
                                                  self.num_items * 2,
                                                  ops_rate=10000,
                                                  wait=False)

        self.sleep(2 * self.fusion_upload_interval, "Sleep after starting data load")

        # Perform a Rebalance
        if rebalance_method == "fusion":
            self.log.info("Running a Fusion rebalance")
            nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                                  rebalance_count=1,
                                                  rebalance_sleep_time=30)

            self.log.info("Monitoring active guest volumes")
            guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
            guest_volume_th.start()
            guest_volume_th.join()

        elif rebalance_method == "dcp":

            self.log.info(f"Running a DCP rebalance of type: {dcp_rebalance_type}")

            if dcp_rebalance_type == "rebalance_out":

                nodes_to_rebalance_out = self.cluster.nodes_in_cluster[-self.num_nodes_to_rebalance_out:]

                self.log.info(f"Rebalancing-out {nodes_to_rebalance_out} during slow uploads")
                result = self.task.rebalance(self.cluster, [],
                                             nodes_to_rebalance_out, services=["kv"])
                self.assertTrue(result, "Rebalance-out failed during slow uploads")

            elif dcp_rebalance_type == "swap_rebalance":

                nodes_to_rebalance_out = self.cluster.nodes_in_cluster[-self.num_nodes_to_swap_rebalance:]
                nodes_to_rebalance_in = self.cluster.servers[len(self.cluster.nodes_in_cluster):\
                                        len(self.cluster.nodes_in_cluster)+self.num_nodes_to_swap_rebalance]

                self.log.info(f"Swap Rebalancing {nodes_to_rebalance_out} during extent migration")
                result = self.task.rebalance(self.cluster, nodes_to_rebalance_in,
                                             nodes_to_rebalance_out,
                                             services=["kv"] * self.num_nodes_to_swap_rebalance)
                self.assertTrue(result, "Swap rebalance during slow uploads failed")

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        for task in doc_loading_tasks:
            self.doc_loading_tm.get_task_result(task)

        self.sleep(120, "Sleep after data loading")

        # Remove NFS throttling
        self.remove_nfs_throttling()


    def test_fusion_large_log_file_sync(self):

        du_th = threading.Thread(target=self.monitor_fusion_disk_usage)
        for bucket in self.cluster.buckets:
            stats_th = threading.Thread(target=self.monitor_fusion_sync_stats, args=[bucket])

        du_th.start()
        stats_th.start()

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 180
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Fetch vbucket data density
        for bucket in self.cluster.buckets:
            self.fetch_vbucket_size(bucket)

        # Stopping monitoring threads
        self.monitor_du = False
        self.monitor_stats = False
        du_th.join()
        stats_th.join()

        # Perform another Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1,
                                              rebalance_sleep_time=60)
        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        status, content = FusionRestAPI(self.cluster.master).get_active_guest_volumes()
        self.log.info(f"Active Guest Volumes: {content}")

        self.log_store_rebalance_cleanup(nodes=nodes_to_monitor)
        self.sleep(60, "Wait after deleting guest volumes")

        # Perform read workload
        self.log.info("Starting read workload")
        self.perform_workload(0, self.num_items, ops_rate=20000, doc_op="read")


    def test_fusion_sync_with_large_docs(self):

        # Number of docs of different sizes
        self.num_2mb_docs = self.input.param("num_2mb_docs", 2000)
        self.num_4mb_docs = self.input.param("num_4mb_docs", 2000)
        self.num_8mb_docs = self.input.param("num_8mb_docs", 2000)
        self.num_16mb_docs = self.input.param("num_16mb_docs", 2000)
        self.num_20mb_docs = self.input.param("num_20mb_docs", 2000)

        for bucket in self.cluster.buckets:
            # Loading docs of sizes 2MB - 20MB (large docs) using cbc-pillowfight
            th1 = threading.Thread(target=self.load_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_2mb_docs, 2548000, "2mbbig_docs", 1, 10])
            th2 = threading.Thread(target=self.load_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_4mb_docs, 4548000, "4mbbig_docs", 1, 10])
            th3 = threading.Thread(target=self.load_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_4mb_docs, 4548000, "4mbbig_docs", 1, 10])
            th4 = threading.Thread(target=self.load_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_8mb_docs, 8548000, "8mbbig_docs", 1, 10])
            th5 = threading.Thread(target=self.load_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_16mb_docs, 16548000, "16mbbig_docs", 1, 10])
            th6 = threading.Thread(target=self.load_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_20mb_docs, 20548000, "20mbbig_docs", 1, 10])
            doc_loading_threads = [th1, th2, th3, th4, th5, th6]
            th1.start()
            th2.start()
            th3.start()
            th4.start()
            th5.start()
            th6.start()

            for th in doc_loading_threads:
                th.join()

        sleep_time = 120 + self.fusion_upload_interval + 180
        self.sleep(sleep_time, "Sleep after data loading")

        # Perform another Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1,
                                              rebalance_sleep_time=60)
        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        self.log_store_rebalance_cleanup(nodes=nodes_to_monitor)
        self.sleep(60, "Wait after deleting guest volumes")

        self.validate_read_failures_pillowfight()


    def test_fusion_vbucket_skew(self):

        num_target_vbs = self.input.param("num_target_vbs", 5)

        bucket_doc_gen = dict()
        for bucket in self.cluster.buckets:
            target_vbs = random.sample(range(bucket.numVBuckets), int(num_target_vbs))
            self.log.info(f"Creating doc_generator for bucket: {bucket.name}, Target VBs: {target_vbs}")
            doc_gen = doc_generator(
                self.key, 0, self.num_items,
                doc_size=self.doc_size,
                doc_type=self.doc_type,
                target_vbucket=target_vbs,
                vbuckets=bucket.numVBuckets)
            self.log.info(f"Bucket: {bucket.name}, doc_generator created")
            bucket_doc_gen[bucket.name] = doc_gen

        doc_loading_tasks = list()
        for bucket in self.cluster.buckets:
            self.log.info(f"Loading docs into bucket: {bucket.name}")
            load_task = self.task.async_load_gen_docs(
                            self.cluster, bucket, bucket_doc_gen[bucket.name],
                            "create", 0, batch_size=10, process_concurrency=2,
                            timeout_secs=self.sdk_timeout,
                            load_using=self.load_docs_using)
            doc_loading_tasks.append(load_task)

        for load_task in doc_loading_tasks:
            self.task_manager.get_task_result(load_task)

        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Perform Update workload
        while self.upsert_iterations > 0:
            update_load_tasks = list()
            for bucket in self.cluster.buckets:
                self.log.info(f"Updating docs in bucket: {bucket.name}")
                update_task = self.task.async_load_gen_docs(
                    self.cluster, bucket, bucket_doc_gen[bucket.name],
                    "update", 0, batch_size=10, process_concurrency=2,
                    timeout_secs=self.sdk_timeout,
                    load_using=self.load_docs_using)
                update_load_tasks.append(update_task)

            for load_task in update_load_tasks:
                self.task_manager.get_task_result(load_task)

            self.upsert_iterations -= 1
            self.sleep(5, "Wait after update workload iteration")

        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1,
                                              rebalance_sleep_time=60)
        self.get_guest_volumes_sizes(nodes=nodes_to_monitor)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)


    def monitor_fusion_disk_usage(self, interval=10):

        du_cmd = f"du -sb {self.nfs_server_path}"
        ssh = RemoteMachineShellConnection(self.nfs_server)

        self.monitor_du = True

        while self.monitor_du:

            try:
                o, e = ssh.execute_command(du_cmd)
                current_du = int(o[0].split("\t")[0])

                self.log.info(f"Log Store DU = {current_du}")

            except Exception as e:
                self.log.info(e)

            time.sleep(interval)


    def monitor_fusion_sync_stats(self, bucket, interval=10):

        stats_to_monitor = ["ep_fusion_bytes_synced", "ep_fusion_log_store_data_size",
                            "ep_fusion_sync_failures", "ep_fusion_syncs"]

        self.monitor_stats = True

        while self.monitor_stats:

            try:
                stat_dict = dict()

                for server in self.cluster.nodes_in_cluster:
                    stat_dict[server.ip] = dict()
                    cbstats = Cbstats(server)
                    result = cbstats.all_stats(bucket.name)

                    for stat in stats_to_monitor:
                        stat_dict[server.ip][stat] = result[stat]

                self.log.info(f"Bucket: {bucket.name}, Sync Stats = {stat_dict}")

            except Exception as e:
                self.log.info(e)

            time.sleep(interval)


    def make_log_files_immutable(self):

        self.log.info("Making Fusion log file operations immutable")

        # Mark state before applying +i so teardown restores mutability even
        # if the chattr below only partially applies or a later step fails.
        self.log_files_immutable = True

        shell = RemoteMachineShellConnection(self.nfs_server)

        for bucket in self.cluster.buckets:

            cmd = f"find /data/nfs/{self.client_share_dir}/buckets/kv/{bucket.uuid}/ -type f -exec chattr +i {{}} \\;"

            self.log.info(f"Executing CMD: {cmd}")
            shell.execute_command(cmd)

        shell.disconnect()


    def make_log_files_mutable(self):

        self.log.info("Making Fusion log file operations mutable")

        shell = RemoteMachineShellConnection(self.nfs_server)

        for bucket in self.cluster.buckets:

            cmd = f"find /data/nfs/{self.client_share_dir}/buckets/kv/{bucket.uuid}/ -type f -exec chattr -i {{}} \\;"

            self.log.info(f"Executing CMD: {cmd}")
            shell.execute_command(cmd)

        shell.disconnect()

        self.log_files_immutable = False


    def delete_sync_state_files(self):

        self.log.info("Deleting Fusion Sync State files")

        for server in self.cluster.nodes_in_cluster:

            shell = RemoteMachineShellConnection(server)

            shell.stop_couchbase()
            self.sleep(20, "Wait after stopping server")

            for bucket in self.cluster.buckets:

                bucket_path = os.path.join(self.data_path, bucket.uuid)

                delete_cmd = f"find {bucket_path}/ -type f -name 'sync-*' -delete"

                self.log.info(f"Server: {server.ip}, Bucket: {bucket.name}, Executing CMD: {delete_cmd}")
                shell.execute_command(delete_cmd)

            shell.start_couchbase()
            self.sleep(10, "Wait after starting server")

            shell.disconnect()


    def remove_write_permissions_log_store(self):

        self.log.info("Removing write permissions on the log store")

        local_nfs_path = self.fusion_log_store_uri.split("//")[-1]

        cmd = f"chmod -R a-w {local_nfs_path}/"

        for server in self.cluster.servers:
            shell = RemoteMachineShellConnection(server)
            o, e = shell.execute_command(cmd)
            self.log.info(f"Removing permissions on server: {server.ip}")
            self.log.info(f"CMD: {cmd}, O = {o}, E = {e}")
            shell.disconnect()


    def restore_write_permissions_log_store(self):

        self.log.info("Restoring write permissions on the log store")

        local_nfs_path = self.fusion_log_store_uri.split("//")[-1]

        cmd = f"chmod -R u+w {local_nfs_path}/"

        for server in self.cluster.servers:
            shell = RemoteMachineShellConnection(server)
            o, e = shell.execute_command(cmd)
            self.log.info(f"Restoring permissions on server: {server.ip}")
            self.log.info(f"CMD: {cmd}, O = {o}, E = {e}")
            shell.disconnect()


    def test_block_size_change_during_sync(self):
        new_key_block_size = self.input.param("new_magma_key_tree_data_block_size", 2048)
        new_seq_block_size = self.input.param("new_magma_seq_tree_data_block_size", 8192)

        self.log.info("Starting initial load")
        self.initial_load()

        self.override_fusion_settings()
        status, content = ClusterRestAPI(self.cluster.master).manage_global_memcached_setting(
                            fusion_sync_rate_limit=self.fusion_sync_rate_limit,
                            fusion_migration_rate_limit=self.fusion_migration_rate_limit)
        self.log.info(f"Status = {status}, Content = {content}")


        self.log.info("Enabling Fusion")
        self.configure_fusion()
        self.enable_fusion()

        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Sleep after data loading")

        # Print sync stats before changing block sizes
        self.log.info("Printing Fusion sync stats before changing block sizes")
        for bucket in self.cluster.buckets:
            for node in self.cluster.nodes_in_cluster:
                cbstats = Cbstats(node)
                stats = cbstats.all_stats(bucket.name)
                self.log.info("Node {0}, Bucket {1}: "
                            "bytes_synced={2}, log_store_size={3}, "
                            "total_syncs={4}, sync_failures={5}".format(
                                node.ip, bucket.name,
                                stats['ep_fusion_bytes_synced'],
                                stats['ep_fusion_log_store_data_size'],
                                stats['ep_fusion_syncs'],
                                stats['ep_fusion_sync_failures']))
                cbstats.disconnect()

        self.log.info(f"Changing block sizes: key={new_key_block_size}, seq={new_seq_block_size}")
        for bucket in self.cluster.buckets:
            self.bucket_util.update_bucket_property(
                self.cluster.master, bucket,
                magma_key_tree_data_block_size=new_key_block_size,
                magma_seq_tree_data_block_size=new_seq_block_size
            )

        for bucket in self.cluster.buckets:
            self.assertEqual(bucket.magmaKeyTreeDataBlockSize, new_key_block_size)
            self.assertEqual(bucket.magmaSeqTreeDataBlockSize, new_seq_block_size)

        # Check log files before disabling Fusion
        self.log.info("Checking log files on NFS before disabling Fusion")
        log_files_exist_before, log_count_before = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
        self.log.info(f"Log files exist before disable: {log_files_exist_before}, Count: {log_count_before}")

        # Disable Fusion
        self.log.info("Disabling Fusion")
        self.disable_fusion()

        # Wait for upload interval to allow cleanup
        self.sleep(self.fusion_upload_interval, "Wait after disabling Fusion for log cleanup")

        # Verify log files are deleted after disabling Fusion
        self.log.info("Checking if log files are deleted from NFS after disabling Fusion")
        log_files_exist_after, log_count_after = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
        self.log.info(f"Log files exist after disable: {log_files_exist_after}, Count: {log_count_after}")
        self.assertEqual(log_count_after, 0, f"Expected 0 log files after disabling Fusion, found {log_count_after}")

        # Re-enable Fusion
        self.log.info("Re-enabling Fusion")
        self.enable_fusion()

        # Wait for Fusion to stabilize after re-enabling
        self.sleep(60, "Wait for Fusion to stabilize after re-enabling")

        self.log.info("Starting Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir, rebalance_count=1)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)

        # Final validation: Check for sync, migration, and read failures
        self.log.info("Checking final stats for sync, migration, and read failures")
        for node in self.cluster.nodes_in_cluster:
            for bucket in self.cluster.buckets:
                cbstats = Cbstats(node)
                stats = cbstats.all_stats(bucket.name)
                sync_failures = int(stats['ep_fusion_sync_failures'])
                migration_failures = int(stats['ep_fusion_migration_failures'])
                read_failures = int(stats['ep_data_read_failed'])

                self.log.info("Final - Node {0}, Bucket {1}: "
                            "Sync failures={2}, Migration failures={3}, Read failures={4}".format(
                                node.ip, bucket.name, sync_failures, migration_failures, read_failures))

                self.assertEqual(sync_failures, 0,
                    "Sync failures on {0}:{1}".format(node.ip, bucket.name))
                self.assertEqual(migration_failures, 0,
                    "Migration failures on {0}:{1}".format(node.ip, bucket.name))
                self.assertEqual(read_failures, 0,
                    "Read failures on {0}:{1}".format(node.ip, bucket.name))

                cbstats.disconnect()


    def test_flush_during_sync(self):
        self.log.info("Starting initial load")
        self.initial_load()
        self.sleep(120, "Wait after initial load")
        self.bucket_util.print_bucket_stats(self.cluster)

        self.configure_fusion()

        # Enable Fusion in the background so the sync-threshold wait below
        # starts immediately instead of blocking on the 'enabling' -> 'enabled'
        # transition; the wait loop naturally tolerates zero bytes synced
        # until Fusion actually reaches 'enabled' and sync begins.
        self.log.info("Enabling Fusion asynchronously")
        enable_thread = threading.Thread(target=self.enable_fusion)
        enable_thread.start()

        # Wait for approximately 10GB to be synced before flushing
        target_bytes_synced = 10 * 1024 * 1024 * 1024  # 10GB in bytes
        self.log.info(f"Waiting for approximately 10GB ({target_bytes_synced} bytes) to be synced before flush")

        max_wait_time = 3600  # 1 hour max wait
        start_time = time.time()
        sync_threshold_reached = False

        while time.time() - start_time < max_wait_time:
            total_bytes_synced = 0
            for bucket in self.cluster.buckets:
                for node in self.cluster.nodes_in_cluster:
                    cbstats = Cbstats(node)
                    stats = cbstats.all_stats(bucket.name)
                    bytes_synced = int(stats.get('ep_fusion_bytes_synced', 0))
                    total_bytes_synced += bytes_synced
                    cbstats.disconnect()

            self.log.info(f"Total bytes synced so far: {total_bytes_synced} bytes ({total_bytes_synced / (1024**3):.2f} GB)")

            if total_bytes_synced >= target_bytes_synced:
                self.log.info(f"Target sync threshold of 10GB reached. Proceeding with flush.")
                sync_threshold_reached = True
                break

            self.sleep(30, "Waiting for more data to sync")

        if not sync_threshold_reached:
            self.log.warning(f"Did not reach 10GB sync target in {max_wait_time}s. Proceeding with flush anyway.")

        # By now data has synced to the log store, so Fusion must already be
        # 'enabled' - join is just a safety net to surface a slow/failed
        # enable and avoid leaving the background thread dangling.
        enable_thread.join(timeout=300)
        if enable_thread.is_alive():
            self.fail("Fusion enable thread did not complete within timeout")

        # Verify log store has data before flush
        self.log.info("Checking log files on NFS before flush (expected > 0)")
        log_files_exist_before_flush, log_count_before_flush = self.check_log_files_on_nfs(
            self.nfs_server, self.nfs_server_path)
        self.assertGreater(log_count_before_flush, 0,
                           "Expected log files on NFS before flush, found 0")
        pre_flush_logs = self._list_nfs_log_files()

        # Enable flush and flush all buckets
        for bucket in self.cluster.buckets:
            self.bucket_util.update_bucket_property(self.cluster.master, bucket,
                                                    flush_enabled=Bucket.FlushBucket.ENABLED)
            self.bucket_util.flush_bucket(self.cluster, bucket)
        # The flush empties the buckets. Without this the tearDown health
        # check waited for the pre-flush count whenever the test failed
        # before reloading.
        self.num_items = 0
        self.deleted_upto = 0

        # Wait for upload interval after flush for log store cleanup to catch up
        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Wait after flushing buckets for upload interval")

        # The pre-flush logs must go. The log store isn't empty after a
        # flush, though: Fusion stays enabled and the flushed, empty
        # vBuckets write logs of their own (8.5.0-1510: 188 files before
        # the flush, a steady 384 after it). So check that the files from
        # before the flush are removed, and report the new ones apart.
        # Cleanup is asynchronous, so poll before calling it a failure.
        flush_cleanup_timeout = int(self.input.param(
            "flush_log_cleanup_timeout", 900))
        self.log.info(f"Checking that the {len(pre_flush_logs)} pre-flush "
                      f"log files leave NFS (waiting up to "
                      f"{flush_cleanup_timeout}s)")
        end_time = time.time() + flush_cleanup_timeout
        while True:
            current_logs = self._list_nfs_log_files()
            stale_logs = pre_flush_logs & current_logs
            if not stale_logs or time.time() > end_time:
                break
            self.log.info(f"{len(stale_logs)} of {len(pre_flush_logs)} "
                          f"pre-flush log files still on NFS, "
                          f"{len(current_logs - pre_flush_logs)} new ones")
            self.sleep(60, "Waiting for log store cleanup after flush")
        self.log.info(f"After the flush: {len(current_logs)} log files on "
                      f"NFS, {len(stale_logs)} of them from before the "
                      f"flush")
        self.assertEqual(
            len(stale_logs), 0,
            f"{len(stale_logs)} of the {len(pre_flush_logs)} log files "
            f"written before the flush are still on NFS "
            f"{flush_cleanup_timeout}s after the upload interval (log store "
            f"not cleaned up after flush; orphaned logs may only be "
            f"reclaimed by the orphan-log janitor after 24h of memcached "
            f"uptime, cf. MB-75664). Examples: {sorted(stale_logs)[:5]}")

        # Verify Fusion is (still) in 'enabled' state after flush
        fusion_enabled_after_flush = self.monitor_fusion_state_transition(state="enabled", timeout=300)
        self.assertTrue(fusion_enabled_after_flush,
                        "Fusion did not remain/return to 'enabled' state after flush")

        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, 0)

        # Refresh bucket metadata after flush
        self.log.info("Refreshing bucket metadata after flush")
        for bucket in self.cluster.buckets:
            self.bucket_util.get_updated_bucket_server_list(self.cluster, bucket)

        # Load data after flush using java_doc_loader
        self.log.info("Loading 5M documents after flush using java_doc_loader")
        self.perform_workload(0, 5000000, doc_op="create", wait=True, ops_rate=20000)

        self.sleep(sleep_time, "Wait for Fusion sync after post-flush load")

        # Check log files before disabling Fusion
        self.log.info("Checking log files on NFS before disabling Fusion")
        log_files_exist_before, log_count_before = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
        self.log.info(f"Log files exist before disable: {log_files_exist_before}, Count: {log_count_before}")

        # Disable Fusion
        self.log.info("Disabling Fusion")
        self.disable_fusion()

        # Wait for upload interval to allow cleanup
        self.sleep(self.fusion_upload_interval, "Wait after disabling Fusion for log cleanup")

        # Verify log files are deleted after disabling Fusion
        self.log.info("Checking if log files are deleted from NFS after disabling Fusion")
        log_files_exist_after, log_count_after = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
        self.log.info(f"Log files exist after disable: {log_files_exist_after}, Count: {log_count_after}")
        self.assertEqual(log_count_after, 0, f"Expected 0 log files after disabling Fusion, found {log_count_after}")

        # Re-enable Fusion
        self.log.info("Re-enabling Fusion")
        self.enable_fusion()

        # Wait for Fusion to stabilize after re-enabling
        self.sleep(60, "Wait for Fusion to stabilize after re-enabling")

        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir, rebalance_count=1)

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        # perform_workload set num_items to the 5M reloaded after the
        # flush; this used to wait for a hard-coded 100000.
        self.verify_item_count(stage="after the post-flush Fusion rebalance")

    def test_flush_during_fusion_enabling(self):
        """
        Chaos test: Flush bucket while Fusion is being enabled.
        Validates that Fusion enabling completes successfully despite flush.
        """
        self.log.info("Starting initial load")
        self.initial_load()

        self.configure_fusion()

        # Start Fusion enabling in background thread
        self.log.info("Starting Fusion enable in background")
        enable_thread = threading.Thread(target=self.enable_fusion)
        enable_thread.start()

        # Monitor for "enabled" state, then perform flush immediately
        self.log.info("Monitoring for Fusion 'enabled' state")
        fusion_client = FusionRestAPI(self.cluster.master)
        end_time = time.time() + 120  # 60 seconds to reach enabled state
        start_time = time.time()
        fusion_enabled = False

        while time.time() < end_time:
            status, content = fusion_client.get_fusion_status()
            self.log.info(f"Fusion Status = {content}")
            if content['state'] == "enabled":
                elapsed = time.time() - start_time
                self.log.info(f"Fusion reached 'enabled' state after {elapsed:.2f} seconds")
                fusion_enabled = True
                break
            time.sleep(2)

        if not fusion_enabled:
            self.fail("Fusion did not reach 'enabled' state within 60 seconds")

        # Wait for the upload, then assert logs exist before flushing
        sleep_time = self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Wait for Fusion to upload logs to NFS before flush")

        self.log.info("Checking log files on NFS before flush (expected > 0)")
        log_files_exist_before_flush, log_count_before_flush = self.check_log_files_on_nfs(
            self.nfs_server, self.nfs_server_path)
        self.log.info(f"Log files on NFS before flush: exist={log_files_exist_before_flush}, "
                      f"count={log_count_before_flush}")
        self.assertGreater(log_count_before_flush, 0,
                           "Expected log files on NFS before flush, found 0")

        self.log.info("Triggering flush operation after Fusion enabled")
        for bucket in self.cluster.buckets:
            self.log.info(f"Flushing bucket: {bucket.name}")
            self.bucket_util.update_bucket_property(self.cluster.master, bucket,
                                                    flush_enabled=Bucket.FlushBucket.ENABLED)
            status = self.bucket_util.flush_bucket(self.cluster, bucket)
            self.assertTrue(status, f"Flush failed for bucket {bucket.name}")
        self.log.info("Flush operation completed")

        # Wait for enable thread to complete
        enable_thread.join()

        # Validate buckets are empty after flush
        self.log.info("Validating buckets are empty after flush")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, 0)
        self.log.info("Validation passed: All buckets empty after flush")

        # Poll until flush cleans up the logs on NFS (cleanup is not instant)
        self.log.info("Checking log files on NFS after flush")
        log_count = None
        cleanup_timeout = time.time() + (self.fusion_upload_interval * 3 + 60)
        while time.time() < cleanup_timeout:
            log_files_exist, log_count = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
            self.log.info(f"Log files on NFS after flush: exist={log_files_exist}, count={log_count}")
            if log_count == 0:
                break
            self.sleep(10, "Wait for Fusion to clean up logs on NFS after flush")
        self.assertEqual(log_count, 0, f"Expected 0 log files after flush, found {log_count}")

        # Load data after flush using Java doc loader with new key range
        self.log.info("Loading data after flush using sirius java SDK")
        post_flush_items = 10000000  # 10M docs × 1KB = ~10GB
        self.reset_doc_params(doc_ops="create")
        self.create_start = self.num_items  # Start from where initial load ended
        self.create_end = self.num_items + post_flush_items
        self.log.info(f"Post-flush load: create_start={self.create_start}, create_end={self.create_end}")
        self.java_doc_loader(doc_ops="create",
                            process_concurrency=8,
                            skip_default=self.skip_load_to_default_collection)
        self.num_items = post_flush_items  # Update to reflect current bucket item count

        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Wait for Fusion sync after loading data")

        # Check log files before disabling - should exist for loaded data
        self.log.info("Checking log files on NFS before disabling Fusion")
        log_files_exist_before_disable, log_count_before_disable = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
        self.log.info(f"Log files before disable: exist={log_files_exist_before_disable}, count={log_count_before_disable}")

        # Disable Fusion again to test log cleanup
        self.log.info("Disabling Fusion to verify log cleanup")
        self.disable_fusion()

        # Wait a bit and check log files should be deleted
        self.sleep(10, "Wait after disabling Fusion")
        self.log.info("Checking log files on NFS after disabling Fusion")
        log_files_exist_after_disable, log_count_after_disable = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
        self.log.info(f"Log files after disable: exist={log_files_exist_after_disable}, count={log_count_after_disable}")
        self.assertEqual(log_count_after_disable, 0, f"Expected 0 log files after disabling Fusion, found {log_count_after_disable}")

        # Re-enable Fusion
        self.log.info("Re-enabling Fusion")
        self.enable_fusion()

        # Poll until the log store is re-populated after re-enable, so the
        # rebalance builds its plan on a dense (not sparse) manifest
        resync_timeout = time.time() + (120 + self.fusion_upload_interval + 60) * 3
        log_count_before_rebalance = 0
        while time.time() < resync_timeout:
            _, log_count_before_rebalance = self.check_log_files_on_nfs(self.nfs_server, self.nfs_server_path)
            self.log.info(f"Log files after re-enable (target ~{log_count_before_disable}): "
                          f"count={log_count_before_rebalance}")
            if log_count_before_rebalance >= log_count_before_disable:
                break
            self.sleep(15, "Wait for Fusion to re-upload data to log store after re-enable")
        self.assertGreater(log_count_before_rebalance, 0,
                           "Log store not repopulated after re-enabling Fusion; "
                           "rebalance would see a sparse manifest")

        # Run rebalance
        self.log.info("Starting Fusion rebalance with extent migration monitoring")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1)
        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.log.info("Rebalance and extent migration completed successfully")
        self.log.info(f"Final validation: verifying item count={self.num_items} after rebalance")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)
        self.log.info("Test completed successfully: flush during Fusion enabling")

    def test_kill_memcached_during_fusion_enabling(self):
        """
        Chaos test: Kill memcached process while Fusion is being enabled.
        Validates that Fusion enabling completes successfully after memcached restart.
        """
        self.log.info("Starting initial load")
        self.initial_load()

        self.override_fusion_settings()
        ClusterRestAPI(self.cluster.master).manage_global_memcached_setting(
            fusion_sync_rate_limit=self.fusion_sync_rate_limit,
            fusion_migration_rate_limit=self.fusion_migration_rate_limit)

        self.configure_fusion()

        # Start Fusion enabling in background thread
        self.log.info("Starting Fusion enable in background")
        enable_thread = threading.Thread(target=self.enable_fusion)
        enable_thread.start()

        # Monitor for "enabling" state, then kill memcached immediately
        self.log.info("Monitoring for Fusion 'enabling' state")
        fusion_client = FusionRestAPI(self.cluster.master)
        end_time = time.time() + 60  # 60 seconds to reach enabling state
        start_time = time.time()
        fusion_enabled = False

        while time.time() < end_time:
            status, content = fusion_client.get_fusion_status()
            self.log.info(f"Fusion Status = {content}")
            if content['state'] == "enabling":
                elapsed = time.time() - start_time
                self.log.info(f"Fusion reached 'enabling' state after {elapsed:.2f} seconds")
                fusion_enabled = True
                break
            time.sleep(2)

        if not fusion_enabled:
            self.fail("Fusion did not reach 'enabling' state within 60 seconds")

        # Kill memcached on all nodes in the cluster
        self.log.info(f"Triggering memcached kill on all {len(self.cluster.nodes_in_cluster)} nodes during Fusion enabling")
        for node in self.cluster.nodes_in_cluster:
            self.log.info(f"Killing memcached on node {node.ip}")
            shell = RemoteMachineShellConnection(node)
            shell.kill_memcached()
            self.log.info(f"Memcached process killed on {node.ip}")
            shell.disconnect()
        self.log.info("Memcached kill operation completed on all nodes during Fusion enabling")

        # Monitor if Fusion enabling completes after memcached restart (max 5 min)
        self.log.info("Monitoring if Fusion enabling completes after memcached restart (timeout=300s)")
        monitor_start = time.time()
        fusion_enabled = self.monitor_fusion_state_transition(state="enabled", timeout=600)

        if not fusion_enabled:
            self.fail("Fusion did not enable within 5 minutes after killing memcached during enabling")

        monitor_elapsed = time.time() - monitor_start
        self.log.info(f"Fusion enabled successfully after {monitor_elapsed:.2f} seconds post memcached restart")

        # Wait for enable thread to complete
        enable_thread.join()

        # Wait for cluster to stabilize
        self.sleep(60, "Wait for cluster to stabilize after memcached restart")

        # Validate stats
        self.log.info(f"Validating item count: expected={self.num_items}")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)
        self.log.info("Validation passed: Item count maintained after memcached restart")

        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Wait for Fusion sync")

        # Run rebalance
        self.log.info("Starting Fusion rebalance with extent migration monitoring")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir, rebalance_count=1)
        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.log.info("Rebalance and extent migration completed successfully")
        self.log.info(f"Final validation: verifying item count={self.num_items} after rebalance")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster, self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)
        self.log.info("Test completed successfully: kill memcached during Fusion enabling")

    def validate_read_failures_pillowfight(self):

        # Check ep_data_read_failed stat before read workload
        read_failure_dict = dict()
        for server in self.cluster.nodes_in_cluster:
            read_failure_dict[server.ip] = dict()
            for bucket in self.cluster.buckets:
                result = Cbstats(server).all_stats(bucket.name)
                read_failure_dict[server.ip][bucket.name] = result["ep_data_read_failed"]
        self.log.info(f"Read failure dict before workload = {read_failure_dict}")

        # Clear page cache
        self.clear_page_cache()
        self.sleep(30, "Wait after clearing page cache")

        # Perform read workload
        for bucket in self.cluster.buckets:
            # Reading docs of sizes 2MB - 20MB (large docs) using cbc-pillowfight
            th1 = threading.Thread(target=self.read_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_2mb_docs, "2mbbig_docs", 1, 10])
            th2 = threading.Thread(target=self.read_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_4mb_docs, "4mbbig_docs", 1, 10])
            th3 = threading.Thread(target=self.read_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_4mb_docs, "4mbbig_docs", 1, 10])
            th4 = threading.Thread(target=self.read_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_8mb_docs, "8mbbig_docs", 1, 10])
            th5 = threading.Thread(target=self.read_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_16mb_docs, "16mbbig_docs", 1, 10])
            th6 = threading.Thread(target=self.read_data_cbc_pillowfight, args=[self.cluster.master, bucket,
                                                                self.num_20mb_docs, "20mbbig_docs", 1, 10])
            doc_loading_threads = [th1, th2, th3, th4, th5, th6]
            th1.start()
            th2.start()
            th3.start()
            th4.start()
            th5.start()
            th6.start()

            for th in doc_loading_threads:
                th.join()

        # Check ep_data_read_failed stat before read workload
        read_failure_dict2 = dict()
        for server in self.cluster.nodes_in_cluster:
            read_failure_dict2[server.ip] = dict()
            for bucket in self.cluster.buckets:
                result = Cbstats(server).all_stats(bucket.name)
                read_failure_dict2[server.ip][bucket.name] = result["ep_data_read_failed"]
        self.log.info(f"Read failure dict after workload = {read_failure_dict2}")


    def force_fusion_sync_loop(self, interval=30, num_syncs=5):

       for i in range(num_syncs):

            status, content = FusionRestAPI(self.cluster.master).sync_log_store()
            self.log.info(f"Force Sync {i+1}, Status: {status}, Content: {content}")

            self.sleep(interval)


    def get_guest_volumes_sizes(self, nodes, rebalance_count=1):

        ssh = RemoteMachineShellConnection(self.nfs_server)

        for node in nodes:
            du_cmd = f"du -sh /data/nfs/{self.client_share_dir}/guest_storage/ns_1@{node.ip}/reb{rebalance_count}/guest*"
            o, e = ssh.execute_command(du_cmd)
            self.log.info(f"Server: {node.ip}, Guest Volume Distribution: {o}, {e}")


    def get_log_store_segments(self, bucket):
        """{kvstore_dir: {log_file_name: size_in_bytes}}"""
        # find, not get_timestamp_dirs(): this also runs against a kvstore
        # whose segments were just wiped, and stat on an empty directory
        # returns an error line rather than no rows.
        segments = dict()
        ssh = RemoteMachineShellConnection(self.nfs_server)
        try:
            for kvstore_dir in self.get_kvstore_directories(bucket):
                cmd = (f"find {kvstore_dir} -maxdepth 1 -type f "
                       f"-name 'log-*' -printf '%s %f\\n'")
                output, _ = ssh.execute_command(cmd)
                files = dict()
                for line in output:
                    line = line.strip()
                    if not line:
                        continue
                    size, name = line.split(" ", 1)
                    files[name] = int(size)
                segments[kvstore_dir] = files
        finally:
            ssh.disconnect()

        return segments


    def verify_log_segment_size_bound(self, bucket, phase):
        # include/fusion/config.h :: Config::MaxLogSize - a sync too large for
        # one segment is split across part logs, and only the last may
        # overshoot, up to 2x. Blind to which path wrote the bytes, so it
        # covers log cleaning and extent merging (CBSS-977) as well.
        bound = 2 * self.fusion_max_log_size
        segments = self.get_log_store_segments(bucket)

        offenders = list()
        num_segments = 0
        for kvstore_dir, files in segments.items():
            num_segments += len(files)
            for name, size in sorted(files.items()):
                if size > bound:
                    offenders.append(
                        f"{kvstore_dir}/{name} = {size} bytes "
                        f"({size / float(self.fusion_max_log_size):.1f}x "
                        f"MaxLogSize, {size / float(bound):.1f}x the bound)")

        self.log.info(f"[{phase}] Bucket {bucket.name}: checked {num_segments} "
                      f"segment(s) against MaxLogSize="
                      f"{self.fusion_max_log_size} (bound {bound} bytes), "
                      f"{len(offenders)} violation(s)")

        return offenders


    def delete_log_store_segments(self, kvstore_dirs):
        # Takes resolved paths, not a bucket: the caller has to look these up
        # while the REST API is still reachable, since this runs with
        # Couchbase stopped.
        ssh = RemoteMachineShellConnection(self.nfs_server)
        try:
            for kvstore_dir in kvstore_dirs:
                ssh.execute_command(f"rm -f {kvstore_dir}/log-*")
        finally:
            ssh.disconnect()

        self.log.info(f"Deleted log-store segments in {len(kvstore_dirs)} "
                      f"kvstore dir(s)")


    def _list_nfs_log_files(self):
        """Paths of every Fusion log file under the NFS log store."""
        ssh = RemoteMachineShellConnection(self.nfs_server)
        try:
            o, _ = ssh.execute_command(
                f"find {self.nfs_server_path} -name 'log-*' -type f "
                f"2>/dev/null", debug=False)
        finally:
            ssh.disconnect()
        return {line.strip() for line in o if line.strip()}

    def delete_chronicle_volume_state(self, bucket):
        # volumeState holds the Fusion term and the checkpoint LogID.
        bucket_uuid = self.get_bucket_uuid(bucket.name)
        # Trailing slash before the query string is load-bearing - ns_server
        # answers 404 for .../<uuid>?recursive=true and 200 with it.
        url = (f"http://localhost:8091/_metakv2/fusion/kv/{bucket_uuid}/"
               f"?recursive=true")
        cmd = (f"curl -s -u {self.cluster.master.rest_username}:"
               f"{self.cluster.master.rest_password} -X DELETE '{url}'")

        ssh = RemoteMachineShellConnection(self.cluster.master)
        try:
            o, e = ssh.execute_command(cmd)
        finally:
            ssh.disconnect()

        self.log.info(f"Deleted chronicle volumeState for {bucket.name}: "
                      f"O = {o}, E = {e}")


    def get_fusion_recovery_log_lines(self, tail=20):
        # Orphan lines are grepped separately from the checkpoint lines, and
        # sized per kvstore. Sharing one tail loses them: every kvstore logs a
        # createFusionCheckpoint line on each sync, so on a bucket with more
        # than a handful of vbuckets those evict the orphanExtentSize lines
        # that make a failure diagnosable.
        per_kvstore = max((int(bucket.numVBuckets)
                           for bucket in self.cluster.buckets), default=1)
        greps = [("orphanExtentSize|Orphan extent recovery needed",
                  tail * per_kvstore),
                 ("createFusionCheckpoint", tail)]

        lines = list()
        for server in self.cluster.nodes_in_cluster:
            ssh = RemoteMachineShellConnection(server)
            try:
                o = list()
                for pattern, count in greps:
                    out, _ = ssh.execute_command(
                        f"grep -hE '{pattern}' "
                        f"/opt/couchbase/var/lib/couchbase/logs/memcached.log* "
                        f"| tail -{count}")
                    o.extend(out)
            finally:
                ssh.disconnect()
            lines.extend(f"{server.ip}: {line.strip()}" for line in o)

        return lines


    def restart_couchbase_and_wait(self, reason):

        for server in self.cluster.nodes_in_cluster:
            ssh = RemoteMachineShellConnection(server)
            ssh.execute_command("systemctl restart couchbase-server")
            ssh.disconnect()

        self.sleep(30, f"Wait after restarting Couchbase ({reason})")

        for bucket in self.cluster.buckets:
            self.bucket_util._wait_warmup_completed(bucket, wait_time=600)


    def get_total_snapshot_pending_bytes(self):
        node_stats = self.get_fusion_status_stats()
        if not node_stats:
            self.fail("GET /fusion/status returned no node stats")
        return sum(stats["snapshot_pending_bytes"]
                   for stats in node_stats.values())


    def wait_for_snapshot_pending_bytes(self, max_bytes, timeout=600,
                                        force_sync=False):
        end_time = time.time() + timeout
        while True:
            if force_sync:
                FusionRestAPI(self.cluster.master).sync_log_store()
            pending = self.get_total_snapshot_pending_bytes()
            if pending <= max_bytes or time.time() > end_time:
                return pending
            self.sleep(15, f"Wait for snapshotPendingBytes <= {max_bytes}")


    def test_orphan_resync_respects_max_log_size(self):
        """
        MB-74045 - a Fusion log segment must never exceed 2 * MaxLogSize,
        whichever internal path produced its bytes.

        Phase 1 asserts the bound on the normal Sync path, and passes on
        fixed and unfixed builds alike - if it fails, the sizing params or
        the cluster are wrong, not the product. Phase 2 forces orphan-extent
        recovery. Phase 3 re-asserts the same bound, which
        resyncOrphanExtentsForRecovery breaks by appending every orphan into
        the current log builder with no MaxLogSize accounting, unlike the
        Sync split loop which meters only the new bytes.

        Both injection steps are required - do not drop either:
          * wiping the log store makes getLogs() return nothing, so
            recoverFSMapsForSync enters the logSegmentMap reconstruction
            block and takes the checkpoint branch rather than the latest-log
            branch. Alone it makes EnableSync fail outright, since the
            surviving checkpoint names a deleted log and getLogSummary then
            returns NotFound, tolerated only for Status::Code::Invalid.
          * clearing the chronicle volumeState empties GetCheckpointLogID(),
            leaving an empty logSegmentMap so every extent is orphaned.
            Alone it is a no-op, since latestLogStoreLogID ==
            lastSyncedLogID leaves the reconstruction block skipped.

        Asserts the size bound and not orphanExtentSize == 0 - orphan resync
        is legitimate and required, and asserting no orphans would also go
        green on a build where recovery silently stopped working. Passes
        unchanged once MB-74045 is fixed; only logStorePuts goes 1 -> n.
        """
        self.log.info("Starting initial load")
        self.initial_load()

        self.log.info(f"Applying fusion_max_log_size="
                      f"{self.fusion_max_log_size} bytes")
        self.override_fusion_settings()

        self.log.info("Enabling Fusion")
        self.configure_fusion()
        self.enable_fusion()

        sleep_time = 120 + self.fusion_upload_interval + 60
        self.sleep(sleep_time, "Wait for the initial upload to reach the log store")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Phase 1: control - the normal Sync path honours the bound
        bound = 2 * self.fusion_max_log_size
        for bucket in self.cluster.buckets:
            segments = self.get_log_store_segments(bucket)
            total_bytes = sum(sum(files.values()) for files in segments.values())

            if total_bytes <= bound:
                self.fail(
                    f"Control precondition not met for bucket {bucket.name}: "
                    f"only {total_bytes} bytes reached the log store, which "
                    f"fits inside the {bound} byte bound, so the split path "
                    f"was never exercised and Phase 3 would prove nothing. "
                    f"Raise num_items/doc_size, lower fusion_max_log_size, or "
                    f"lower the vbucket count so a single volume holds more "
                    f"than {bound} bytes.")

            offenders = self.verify_log_segment_size_bound(bucket, "control")
            if offenders:
                self.fail(
                    f"Control failed for bucket {bucket.name}: the normal Sync "
                    f"path already breached the 2 * MaxLogSize bound ({bound} "
                    f"bytes) before any fault injection. This is a harness or "
                    f"cluster problem, not MB-74045.\nViolations:\n  "
                    + "\n  ".join(offenders))

        # Phase 2: injection - force orphan-extent recovery
        # Resolve the log-store paths first: get_kvstore_directories() reads
        # the bucket uuid over REST, which is gone once Couchbase stops.
        kvstore_dirs = list()
        for bucket in self.cluster.buckets:
            kvstore_dirs.extend(self.get_kvstore_directories(bucket))

        self.log.info("Stopping Couchbase before wiping the log store")
        for server in self.cluster.nodes_in_cluster:
            ssh = RemoteMachineShellConnection(server)
            ssh.stop_couchbase()
            ssh.disconnect()

        try:
            self.sleep(20, "Wait after stopping Couchbase")
            self.delete_log_store_segments(kvstore_dirs)
        finally:
            # Always bring the cluster back - a failure inside this window
            # otherwise leaves every later step and tearDown reporting
            # ServerUnavailableException instead of the real cause.
            for server in self.cluster.nodes_in_cluster:
                ssh = RemoteMachineShellConnection(server)
                ssh.start_couchbase()
                ssh.disconnect()
            self.sleep(60, "Wait after starting Couchbase")

        # Chronicle is only reachable once ns_server is back up, so this
        # cannot fold into the stopped window above.
        for bucket in self.cluster.buckets:
            self.delete_chronicle_volume_state(bucket)

        self.restart_couchbase_and_wait(
            "trigger EnableSync against an empty checkpoint")

        self.sleep(sleep_time,
                   "Wait for the orphan resync to reach the log store")

        # Phase 3: the same bound, now across the orphan resync
        recovery_lines = self.get_fusion_recovery_log_lines()
        self.log.info("Fusion recovery log lines:\n  "
                      + "\n  ".join(recovery_lines))

        offenders = list()
        for bucket in self.cluster.buckets:
            offenders.extend(
                self.verify_log_segment_size_bound(bucket, "post-orphan-resync"))

        if offenders:
            # Logged before the item-count check, which may raise first.
            self.log.error("MB-74045 segment size violations:\n  "
                           + "\n  ".join(offenders))

        self.log.info("Validating item count survived the orphan resync")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)

        if offenders:
            self.fail(
                f"MB-74045: orphan-extent resync wrote log segment(s) past the "
                f"documented 2 * MaxLogSize bound ({bound} bytes). "
                f"resyncOrphanExtentsForRecovery appends every orphan into the "
                f"current log builder without MaxLogSize accounting, unlike "
                f"the Sync split loop which meters only the new bytes.\n"
                f"Violations:\n  " + "\n  ".join(offenders)
                + "\nFusion recovery log lines:\n  "
                + "\n  ".join(recovery_lines))


    def test_orphan_extents_counted_in_pending_sync_bytes(self):
        """
        MB-69349: after disable -> enable, orphan extents must be counted as
        pending, keeping Fusion in 'enabling' until they are reuploaded.
        """
        hold_time = self.input.param("hold_time", 120)
        threshold_bytes = self.enable_sync_threshold * 1024 * 1024
        cluster_rest = ClusterRestAPI(self.cluster.master)
        fusion_rest = FusionRestAPI(self.cluster.master)

        self.log.info("Starting initial load")
        self.initial_load()

        self.log.info("Enabling Fusion")
        self.configure_fusion()
        self.enable_fusion()

        pending = self.wait_for_snapshot_pending_bytes(0, force_sync=True)
        if pending:
            self.fail(f"snapshotPendingBytes still {pending} after forced "
                      f"syncs")

        log_store_bytes = 0
        for bucket in self.cluster.buckets:
            segments = self.get_log_store_segments(bucket)
            log_store_bytes += sum(sum(files.values())
                                   for files in segments.values())
        if log_store_bytes <= threshold_bytes:
            self.fail(f"Log store holds {log_store_bytes} bytes, not above "
                      f"enableSyncThresholdMB. Increase num_items/doc_size")

        self.log.info("Stopping Fusion syncs by setting "
                      "fusion_sync_rate_limit to 0")
        status, content = cluster_rest.manage_global_memcached_setting(
            fusion_sync_rate_limit=0)
        self.assertTrue(status, f"Failed to stop Fusion syncs: {content}")
        try:
            self.disable_fusion()
            _, _, syncs_before = self.get_fusion_sync_stats()

            status, content = fusion_rest.enable_fusion()
            self.assertTrue(status, f"Enabling Fusion failed: {content}")
            self.sleep(30, "Wait after enabling Fusion")
            self.log.info("Fusion recovery log lines:\n  " + "\n  ".join(
                self.get_fusion_recovery_log_lines()))

            end_time = time.time() + hold_time
            while time.time() < end_time:
                _, content = fusion_rest.get_fusion_status()
                pending = self.get_total_snapshot_pending_bytes()
                self.log.info(f"Fusion state: {content['state']}, "
                              f"snapshotPendingBytes: {pending}")
                if content["state"] != "enabling" or pending <= threshold_bytes:
                    _, _, syncs = self.get_fusion_sync_stats()
                    self.assertEqual(syncs, syncs_before,
                                     "Fusion synced with "
                                     "fusion_sync_rate_limit=0")
                    self.fail(f"MB-69349: Fusion is '{content['state']}' "
                              f"with {pending} bytes pending before the "
                              f"orphan extents are reuploaded")
                self.sleep(15, "Wait while Fusion syncs are stopped")
        finally:
            self.log.info("Restoring fusion_sync_rate_limit")
            cluster_rest.manage_global_memcached_setting(
                fusion_sync_rate_limit=self.fusion_sync_rate_limit)

        if not self.monitor_fusion_state_transition(state="enabled",
                                                    timeout=600):
            self.fail("Fusion not enabled after resuming syncs")

        pending = self.wait_for_snapshot_pending_bytes(0)
        if pending:
            self.fail(f"snapshotPendingBytes still {pending} after resuming "
                      f"syncs")

        for bucket in self.cluster.buckets:
            segments = self.get_log_store_segments(bucket)
            empty = [path for path, files in segments.items() if not files]
            if empty:
                self.fail(f"No log files after resync in: {empty}")

        self.log.info("Validating item count")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     self.cluster.buckets)
        self.bucket_util.verify_stats_all_buckets(self.cluster, self.num_items)
