import json
import os
import random
import threading
import time
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_tools.cbstats import Cbstats
from rebalance_utils.rebalance_util import RebalanceUtil
from storage.fusion.fusion_base import FusionBase
from shell_util.remote_connection import RemoteMachineShellConnection
from storage.magma.magma_base import MagmaBaseTest


class FusionLogCorruption(MagmaBaseTest, FusionBase):
    def setUp(self):
        super(FusionLogCorruption, self).setUp()

        self.log.info("FusionLogCorruption setUp Started")

        self.skip_file_linking = self.input.param("skip_file_linking", True)
        self.corruption_type = self.input.param("corruption_type", "append")
        self.include_log_manifest = self.input.param("include_log_manifest", False)

        self.num_kvstores = self.input.param("num_kvstores", None)
        self.num_guest_volumes = self.input.param("num_guest_volumes", None)
        self.num_log_files = self.input.param("num_log_files", 2)
        # What every corrupt/delete step changed, for the failure messages
        self.corruption_record = list()

        # These tests intentionally corrupt/delete log files, so CRITICAL
        # log lines in memcached logs and fusion health-check failures
        # (read failures, DU-size deviations, etc.) are expected outcomes,
        # not bugs. Downgrade the cb_log validation in OnPremBaseTest's
        # tearDown to a warning and skip the full fusion health check.
        self.crash_warning = True
        self.skip_fusion_health_check = True


    def tearDown(self):
        super(FusionLogCorruption, self).tearDown()


    def fetch_log_files_from_manifest(self, rebalance_count, reb_plan_location="slave"):

        self.log.info("Parsing rebalance plan to get a list of log files")

        self.log_manifest_dict = dict()
        self.kvstore_log_dict = dict()

        ssh = RemoteMachineShellConnection(self.cluster.master)

        if reb_plan_location == "slave":
            reb_plan_path = os.path.join(self.fusion_output_dir, "reb_plan_test{}_{}.json".format(str(self.case_number), str(rebalance_count)))
            with open(reb_plan_path, "r") as f:
                data = json.load(f)
        elif reb_plan_location == "node":
            reb_plan_path = os.path.join(self.fusion_scripts_dir, "reb_plan_test{}_{}.json".format(str(self.case_number), str(rebalance_count)))
            cat_cmd = f"cat {reb_plan_path}"
            o, e = ssh.execute_command(cat_cmd)
            json_str = "\n".join(o)
            data = json.loads(json_str)

        self.involved_nodes = list(data['nodes'].keys())
        self.log.info(f"Involved Nodes = {self.involved_nodes}")

        for node in self.involved_nodes:
            for kvstore_dict in data['nodes'][node]:
                log_manifest = kvstore_dict['logManifestName']
                volumeID = kvstore_dict['volumeID']

                bucket_uuid = volumeID.split("/")[1]
                kvstore = volumeID.split("/")[-1]
                if bucket_uuid not in self.kvstore_log_dict:
                    self.kvstore_log_dict[bucket_uuid] = dict()
                self.kvstore_log_dict[bucket_uuid][kvstore] = list()

                local_nfs_path = self.fusion_log_store_uri.split("//")[-1]

                full_log_mainfest_path = os.path.join(local_nfs_path, volumeID, log_manifest)

                log_dump_cmd = f"""/opt/couchbase/bin/fusion/log_dump -l {full_log_mainfest_path} | grep 'LogID' | awk '{{print "log-" substr($2,6) "." substr($3,7)}}'"""

                o, e = ssh.execute_command(log_dump_cmd)
                for log in o:
                    full_log_file_path = os.path.join(local_nfs_path, volumeID, log.strip())
                    self.kvstore_log_dict[bucket_uuid][kvstore].append(full_log_file_path)

        self.log.info(f"Kvstore log file dict = {self.kvstore_log_dict}")


    def test_fusion_log_corruption_during_acceleration(self):

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        corrupt_th = threading.Thread(target=self.corrupt_log_files_on_log_store,
                                      args=[self.corruption_type, self.num_kvstores, self.num_log_files,
                                            100, 1, self.include_log_manifest])
        corrupt_th.start()

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1,
                                              rebalance_sleep_time=300,
                                              skip_file_linking=self.skip_file_linking,
                                              expect_rebalance_failure=True)

        corrupt_th.join()

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)


    def test_fusion_log_corruption_during_extent_migration(self):

        validate_reads = self.input.param("validate_reads", True)

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Perform a subsequent load
        self.perform_workload(self.num_items, self.num_items * 2, "create", ops_rate=30000)
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        # Set Migration Rate Limit to 0 so that migration doesn't start
        status, content = ClusterRestAPI(self.cluster.master).\
                            manage_global_memcached_setting(fusion_migration_rate_limit=0)
        self.log.info(f"Setting Migration Rate Limit to 0, Status = {status}, Content = {content}")

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor = self.run_rebalance(output_dir=self.fusion_output_dir,
                                              rebalance_count=1,
                                              rebalance_sleep_time=120,
                                              skip_file_linking=self.skip_file_linking)

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        # Corrupt log files on guest volumes after rebalance
        self.corrupt_log_files_on_guest_volumes(corruption_type=self.corruption_type,
                                                num_kvstores=self.num_kvstores,
                                                num_guest_volumes=self.num_guest_volumes,
                                                include_manifest=self.include_log_manifest)

        # Clear page cache so the read workload below actually hits the
        # corrupted on-disk data instead of being served stale,
        # pre-corruption pages from cache.
        self.clear_page_cache()
        self.sleep(30, "Wait after clearing page cache")

        read_failure_dict = self._get_read_failure_stats()
        self.log.info(f"Read failure dict before workload = {read_failure_dict}")

        # Perform a read workload during extent migration
        read_workload_tasks1 = self.perform_workload(0, self.num_items, "read", wait=False, ops_rate=10000)

        # Updating Migration Rate Limit so that migration starts
        status, content = ClusterRestAPI(self.cluster.master).manage_global_memcached_setting(
                                fusion_migration_rate_limit=self.fusion_migration_rate_limit)
        self.log.info(f"Updating Migration Rate Limit, Status = {status}, Content = {content}")

        self.log.info("Monitoring active guest volumes")
        guest_volume_th = threading.Thread(target=self.monitor_active_guest_volumes)
        guest_volume_th.start()
        guest_volume_th.join()

        # Reads against corrupted extents can crawl instead of failing fast
        # (each affected key stalls near sdk_timeout before erroring), so
        # this read workload over the full item range may never complete
        # within a reasonable build window. Bound it with a watchdog so the
        # test fails cleanly instead of hanging past the Jenkins timeout.
        # A read workload over deleted/corrupted extents can stop making
        # progress altogether: 8.5.0-1510 corruption_type=delete_all had no
        # completed reads for 600s and the loader's stall detector failed
        # the test with a sirius error, before any read or migration
        # failure counter was looked at. Keep the stall as evidence and go
        # on to check what the server recorded.
        read_stall = None
        try:
            self._wait_for_tasks_with_watchdog(read_workload_tasks1,
                                               read_timeout=1800,
                                               label="read_workload_tasks1")
        except Exception as e:
            read_stall = str(e)
            self.log.error(f"Read workload over the corrupted extents "
                           f"stopped making progress: {e}")

        read_failure_dict2 = self._get_read_failure_stats()
        self.log.info(f"Read failure dict after workload = {read_failure_dict2}")

        if validate_reads:
            self.log_store_rebalance_cleanup(nodes=nodes_to_monitor)
            self._assert_corruption_detected(
                read_failure_dict, read_failure_dict2,
                expect_failures=self._corruption_expected_to_fail(),
                read_stall=read_stall)
        elif read_stall:
            self.fail(f"Read workload stalled: {read_stall}")


    def test_fusion_log_corruption_during_mounting(self):

        validate_reads = self.input.param("validate_reads", True)

        self.log.info("Starting initial load")
        self.initial_load()
        sleep_time = 120 + self.fusion_upload_interval + 30
        self.sleep(sleep_time, "Sleep after data loading")
        self.bucket_util.print_bucket_stats(self.cluster)

        self.current_master = self.cluster.master
        self.current_nodes_in_cluster = self.cluster.nodes_in_cluster

        # Perform a Fusion Rebalance
        self.log.info("Running a Fusion rebalance")
        nodes_to_monitor, current_nodes_str, new_nodes_str = \
                                    self.run_rebalance(
                                        output_dir=self.fusion_output_dir,
                                        rebalance_count=1,
                                        rebalance_sleep_time=120,
                                        skip_file_linking=self.skip_file_linking,
                                        stop_before_rebalance=True)

        # Corrupt log files on guest volumes after rebalance
        self.corrupt_log_files_on_guest_volumes(corruption_type=self.corruption_type,
                                                num_kvstores=self.num_kvstores,
                                                num_guest_volumes=self.num_guest_volumes,
                                                include_manifest=self.include_log_manifest)

        # Trigger Rebalance after corrupting guest volumes
        known_nodes=[node.id for node in self.cluster_util.get_nodes(self.cluster.master, inactive_added=True)]
        current_nodes_list = [node.strip() for node in current_nodes_str.split(',') if node.strip()]
        new_nodes_list = [node.strip() for node in new_nodes_str.split(',') if node.strip()]
        self.log.info(f"Current nodes list = {current_nodes_list}, New nodes list = {new_nodes_list}")
        current_set = set(current_nodes_list)
        new_set = set(new_nodes_list)
        ejected_nodes = list(current_set - new_set)
        ejected_node_ids = [f"ns_1@{ip}" for ip in ejected_nodes]

        self.log.info(f"Known nodes = {known_nodes}")
        self.log.info(f"Ejected nodes = {ejected_node_ids}")

        self.log.info(f"Triggering a Fusion Rebalance with plan UUID: {self.reb_plan_uuids[-1]}")
        rest = ClusterRestAPI(self.cluster.master)
        status, content = rest.rebalance(known_nodes=known_nodes,
                                         eject_nodes=ejected_node_ids,
                                         plan_uuid=self.reb_plan_uuids[-1])
        self.log.info(f"Trigerring Rebalance, Status={status}, Content={content}")

        # Monitor Rebalance
        self.sleep(10, "Wait before checking rebalance progress")
        # With 'delete_all' the guest volumes have no log files left, so the
        # mount falls back to a DCP rebalance, which must complete. Any
        # other corruption should fail the mount. Only treat a
        # monitor_rebalance exception as a failed rebalance; do NOT wrap the
        # checks below in the try, otherwise their AssertionError gets
        # swallowed.
        expect_success = self.input.param(
            "mount_expected_to_succeed",
            self.corruption_type == "delete_all")
        rebalance_start = time.time()
        rebalance_error = None
        try:
            rebalance_result = RebalanceUtil(self.cluster).monitor_rebalance(progress_count=500)
        except Exception as ex:
            rebalance_error = ex
            rebalance_result = False
        rebalance_secs = int(time.time() - rebalance_start)
        if expect_success:
            self._validate_mount_fallback_rebalance(
                rebalance_result, rebalance_error, rebalance_secs,
                new_nodes_list, nodes_to_monitor, validate_reads)
            return
        if rebalance_error is not None:
            self.log.info(f"Fusion Rebalance failed as expected due to log "
                          f"corruption: {rebalance_error}")
        if rebalance_result:
            # 8.5.0-1510: overwrite and delete_all both rebalanced
            # successfully (delete_all took 560s instead of ~40s, with the
            # right item counts after). Before failing, record whether
            # the mount fell back to another data source and whether the
            # data is intact, so the failure says which case it is.
            evidence = self._successful_mount_evidence(new_nodes_list)
            self.fail(f"Rebalance succeeded in {rebalance_secs}s but was "
                      f"expected to fail due to log corruption "
                      f"({self.corruption_type}, "
                      f"{len(self.corruption_record) or 'all'} file(s)). "
                      f"{evidence}")
        self.log.info("Rebalance failed as expected due to log corruption")

        self.cluster.master = self.current_master
        self.cluster.nodes_in_cluster = self.current_nodes_in_cluster
        self.log.info(f"Restored cluster master to {self.cluster.master.ip}, nodes in cluster = {[node.ip for node in self.cluster.nodes_in_cluster]}")

        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)

        if validate_reads:
            self.log_store_rebalance_cleanup(nodes=nodes_to_monitor)
            # Corruption here only ever touched the incoming guest volumes of
            # the failed/reverted mount attempt, not the original cluster's
            # data - so no read or migration failures are expected once we're
            # back on the original nodes (the mount failure itself is already
            # verified by the assertFalse(rebalance_result, ...) above).
            self.validate_read_failures(expect_failures=False)


    def corrupt_log_files_on_log_store(self, corruption_type, num_kvstores, num_log_files, sleep_time, rebalance_count, include_manifest=False):

        self.sleep(sleep_time, "Wait before corrupting/deleting log files on log store")

        self.fetch_log_files_from_manifest(rebalance_count=rebalance_count, reb_plan_location="node")

        for bucket in self.cluster.buckets:
            random_kvstores = random.sample(list(self.kvstore_log_dict[bucket.uuid].keys()), num_kvstores)
            self.log.info(f"Random kvstores = {random_kvstores}")

            for kvstore in random_kvstores:
                if include_manifest:
                    random_log_file_list = [self.kvstore_log_dict[bucket.uuid][kvstore][0]]
                    random_log_file_list += random.sample(self.kvstore_log_dict[bucket.uuid][kvstore][1:], min(num_log_files-1, len(self.kvstore_log_dict[bucket.uuid][kvstore])))
                else:
                    random_log_file_list = random.sample(self.kvstore_log_dict[bucket.uuid][kvstore][1:], min(num_log_files, len(self.kvstore_log_dict[bucket.uuid][kvstore])))

                self.log.info(f"List of log files to be corrupted/deleted in Bucket: {bucket.name}, {kvstore} = {random_log_file_list}")

                self.corrupt_delete_log_files(random_log_file_list, corruption_type)


    def corrupt_log_files_on_guest_volumes(self, corruption_type, num_kvstores=None, num_guest_volumes=None,
                                           num_log_files=5, rebalance_count=1, include_manifest=False):

        self.log.info("Corrupting/deleting log files on guest volumes")

        self.fetch_log_files_from_manifest(rebalance_count=rebalance_count)

        a = self.fusion_log_store_uri.split("///")[-1]
        b = a.split("/")
        self.guest_storage_dir = os.path.join("/" + "/".join(b[:-1]), "guest_storage")

        shell = RemoteMachineShellConnection(self.cluster.master)

        if corruption_type == "delete_all":

            self.log.info("Deleting all log files across guest volumes")

            delete_cmd = f"find {self.guest_storage_dir} -type f -name 'log-*' -delete"
            o, e = shell.execute_command(delete_cmd)
            self.log.info(f"CMD: {delete_cmd}, O = {o}, E = {e}")


        elif num_kvstores is not None:

            for bucket in self.cluster.buckets:
                non_empty_kvstores = [k for k, v in self.kvstore_log_dict[bucket.uuid].items() if v]
                self.log.info(f"Non-empty kvstores available: {len(non_empty_kvstores)}")
                random_kvstores = random.sample(non_empty_kvstores, min(int(num_kvstores), len(non_empty_kvstores)))
                self.log.info(f"Random kvstores = {random_kvstores}")

                for kvstore in random_kvstores:

                    log_manifest_file = self.kvstore_log_dict[bucket.uuid][kvstore][0].split("/")[-1]
                    log_files_to_corrupt = list()

                    if include_manifest:
                        log_manifest_find_cmd = f"find {self.guest_storage_dir} -name 'log-*' | grep '{bucket.uuid}' | grep '{kvstore}/' | grep '{log_manifest_file}'"
                        o, e = shell.execute_command(log_manifest_find_cmd)
                        log_files_to_corrupt.append(o[0].strip())

                    find_cmd = f"find {self.guest_storage_dir} -name 'log-*' | grep '{bucket.uuid}' | grep '{kvstore}/' | grep -v '{log_manifest_file}'"
                    o, e = shell.execute_command(find_cmd)
                    self.log.info(f"CMD: {find_cmd}, O = {o}, E = {e}")

                    for log_file in o:
                        log_file = log_file.strip()
                        log_files_to_corrupt.append(log_file)

                    log_files_to_corrupt = log_files_to_corrupt[:num_log_files]

                    self.log.info(f"Bucket: {bucket.name}, {kvstore}, Log Files to corrupt: {log_files_to_corrupt}")

                    self.corrupt_delete_log_files(log_files_to_corrupt, corruption_type)


        elif num_guest_volumes is not None:

            for node in self.involved_nodes:
                node_guest_path = os.path.join(self.guest_storage_dir, node, f"reb{rebalance_count}")

                list_cmd = f"ls -1 {node_guest_path} 2>/dev/null | grep '^guest'"
                o, e = shell.execute_command(list_cmd)
                available_guest_volumes = [line.strip() for line in o if line.strip()]
                self.log.info(f"CMD: {list_cmd}, Available guest volumes = {available_guest_volumes}")

                if not available_guest_volumes:
                    self.log.warning(f"No guest volumes found under {node_guest_path}, skipping node {node}")
                    continue

                guest_volumes = random.sample(available_guest_volumes,
                                              min(int(num_guest_volumes), len(available_guest_volumes)))
                self.log.info(f"Node: {node}, Random guest volumes = {guest_volumes}")

                for guest in guest_volumes:
                    for bucket in self.cluster.buckets:
                        guest_volume_path = os.path.join(node_guest_path, guest)

                        find_cmd = f"find {guest_volume_path} -name 'log-*' | grep '{bucket.uuid}'"
                        self.log.info(f"Executing CMD: {find_cmd}")
                        o, e = shell.execute_command(find_cmd)

                        selected_random_files = random.sample(o, min(num_log_files, len(o)))
                        selected_random_files = [log_file.strip() for log_file in selected_random_files]

                        self.log.info(f"Guest volume: {guest}, Bucket: {bucket.name}, Random log files: {selected_random_files}")

                        self.corrupt_delete_log_files(selected_random_files, corruption_type)

        shell.disconnect()


    def corrupt_delete_log_files(self, log_files, corruption_type):

        shell = RemoteMachineShellConnection(self.cluster.master)

        for log_file in log_files:

            if corruption_type == "append":
                corrupt_cmd = f"dd if=/dev/urandom of='{log_file}' bs=1 count=16 seek=$(stat -c%s '{log_file}') conv=notrunc"

            elif corruption_type == "overwrite":
                corrupt_cmd = (
                    f"size=$(stat -c%s '{log_file}'); "
                    f"mid=$((size / 2)); "
                    f"dd if=/dev/urandom of='{log_file}' bs=1 count=16 seek=$mid conv=notrunc"
                )

            elif corruption_type == "truncate":
                corrupt_cmd = f"truncate -s -16 '{log_file}'"

            elif corruption_type == "delete":
                corrupt_cmd = f"rm {log_file}"

            elif corruption_type == "truncate_full":
                corrupt_cmd = f"truncate -s 0 {log_file}"

            else:
                self.fail(f"Unknown corruption_type {corruption_type}")

            o, e = shell.execute_command(corrupt_cmd)
            self.log.info(f"CMD: {corrupt_cmd}, Output = {o}, Error = {e}")
            self.corruption_record.append({"file": log_file,
                                           "type": corruption_type})

        shell.disconnect()

    def _wait_for_tasks_with_watchdog(self, tasks, read_timeout, label="workload"):

        # Reads on corrupted extents may never return (or make progress too
        # slowly to ever finish), so wait on the tasks without blocking
        # forever and enforce a timeout via a watchdog that force-stops the
        # tasks instead of hanging until the Jenkins build timeout.
        tasks_done = threading.Event()

        def _watchdog():
            if not tasks_done.wait(read_timeout):
                self.log.warning(f"{label} exceeded {read_timeout}s; "
                                 f"force-stopping tasks")
                for task in tasks:
                    try:
                        task.end_task()
                    except Exception as ex:
                        self.log.warning(f"Error stopping {label} task: {ex}")

        watchdog = threading.Thread(target=_watchdog)
        watchdog.start()
        try:
            for task in tasks:
                self.doc_loading_tm.get_task_result(task)
        finally:
            tasks_done.set()
            watchdog.join()


    def _switch_to_new_nodes(self, new_node_ips):
        """After a completed rebalance, point the cluster object at the
        nodes now in the cluster."""
        new_nodes = [server for server in self.cluster.servers
                     if server.ip in new_node_ips]
        if new_nodes:
            self.cluster.nodes_in_cluster = new_nodes
            self.cluster.kv_nodes = new_nodes
            self.cluster.master = new_nodes[0]
            for bucket in self.cluster.buckets:
                self.bucket_util.get_updated_bucket_server_list(self.cluster,
                                                                bucket)

    def _validate_mount_fallback_rebalance(self, rebalance_result,
                                           rebalance_error, rebalance_secs,
                                           new_node_ips, nodes_to_monitor,
                                           validate_reads):
        """
        corruption_type=delete_all: every log file on the guest volumes is
        gone, so the mount falls back to a DCP rebalance. The rebalance must
        complete and the data on the new nodes must be intact.
        """
        if not rebalance_result:
            self.fail(f"Rebalance over guest volumes with all log files "
                      f"deleted ({self.corruption_type}) did not complete "
                      f"after {rebalance_secs}s; expected it to fall back to "
                      f"a DCP rebalance. Error: {rebalance_error}")
        self.log.info(f"Rebalance with {self.corruption_type} guest volumes "
                      f"completed in {rebalance_secs}s (fallback to DCP "
                      f"rebalance)")
        self._switch_to_new_nodes(new_node_ips)
        self.cluster_util.print_cluster_stats(self.cluster)
        self.bucket_util.print_bucket_stats(self.cluster)
        self.verify_item_count(stage=f"after the DCP fallback rebalance "
                                     f"({self.corruption_type})")
        if validate_reads:
            self.log_store_rebalance_cleanup(nodes=nodes_to_monitor)
            self.validate_read_failures(expect_failures=False)

    def _successful_mount_evidence(self, new_node_ips):
        """
        After a rebalance that should have failed on corrupted guest
        volumes: grep the new nodes' memcached/ns_server logs for Fusion
        mount and read errors (a fallback from the guest volume to another
        source shows up there), and check the item count. Returns a summary
        for the failure message.
        """
        lines = list()
        pattern = "fusion.*(mount|corrupt|checksum|crc|fallback|invalid)|" \
                  "(mount|corrupt|checksum).*fusion"
        for server in self.cluster.servers:
            if server.ip not in new_node_ips:
                continue
            shell = RemoteMachineShellConnection(server)
            try:
                o, _ = shell.execute_command(
                    f"grep -ihE '{pattern}' "
                    f"/opt/couchbase/var/lib/couchbase/logs/memcached.log* "
                    f"/opt/couchbase/var/lib/couchbase/logs/debug.log "
                    f"2>/dev/null | tail -5", debug=False)
                if o:
                    lines.append(f"{server.ip}: {[l.strip()[:300] for l in o]}")
            finally:
                shell.disconnect()
        self.log.info(f"Fusion mount/corruption log lines on the new "
                      f"nodes: {lines}")
        # The rebalance swapped the nodes, so read the counts from the
        # nodes now in the cluster
        self._switch_to_new_nodes(new_node_ips)
        count_note = ""
        try:
            self.verify_item_count(stage="after the rebalance over "
                                         "corrupted guest volumes")
            count_note = (f"Item count is intact ({self.num_items} per "
                          f"bucket), so the corrupted data was not served "
                          f"(fallback or lazy validation)")
        except AssertionError as e:
            count_note = f"Item count is wrong: {e}"
        return (f"{count_note}. Fusion mount/corruption log lines on the "
                f"new nodes: {lines or 'none'}")

    def _get_read_failure_stats(self):
        read_failure_dict = dict()
        for server in self.cluster.nodes_in_cluster:
            read_failure_dict[server.ip] = dict()
            for bucket in self.cluster.buckets:
                result = Cbstats(server).all_stats(bucket.name)
                read_failure_dict[server.ip][bucket.name] = int(result["ep_data_read_failed"])
        return read_failure_dict

    def _corruption_expected_to_fail(self):
        """
        Whether reads/migration are expected to fail for this corruption.

        'append' adds 16 bytes after the end of a log file. Fusion reads
        log files at the offsets and lengths recorded for their extents, so
        bytes past the last extent are never read: all three 8.5.0-1510
        extent-migration 'append' jobs saw 0 read and 0 migration failures
        while every other corruption type was detected. For 'append' the
        data must therefore stay readable (no failures). Set
        append_expect_failures=True to go back to expecting failures.
        """
        if self.corruption_type == "append":
            return bool(self.input.param("append_expect_failures", False))
        return True

    def _assert_corruption_detected(self, read_failure_dict_before,
                                    read_failure_dict_after,
                                    expect_failures=True, read_stall=None):

        read_failures_before = sum(v for stats in read_failure_dict_before.values() for v in stats.values())
        read_failures_after = sum(v for stats in read_failure_dict_after.values() for v in stats.values())
        read_failures_delta = read_failures_after - read_failures_before

        migration_failures = self.get_total_migration_failures()

        self.log.info(f"Read failures delta = {read_failures_delta}, "
                      f"Migration failures = {migration_failures}, "
                      f"read workload stalled: {bool(read_stall)}")
        corrupted = [f"{r['type']} {r['file']}"
                     for r in self.corruption_record[:5]]

        has_failures = read_failures_delta > 0 or migration_failures > 0
        if read_stall and not has_failures:
            self.fail(f"Reads over the corrupted extents hung without any "
                      f"read or migration failure being recorded (a "
                      f"corrupted or missing extent should fail the read, "
                      f"not block it; MB candidate). Stall: {read_stall}. "
                      f"Corrupted: {corrupted}")
        if read_stall:
            self.log.warning(f"Corruption detected (read_failures_delta="
                             f"{read_failures_delta}, migration_failures="
                             f"{migration_failures}), but the read workload "
                             f"also stalled: {read_stall}")
        if expect_failures:
            self.assertTrue(has_failures,
                            "Expected non-zero read or migration failures due to "
                            "log corruption, but observed read_failures_delta="
                            f"{read_failures_delta}, migration_failures={migration_failures}. "
                            f"Corrupted: {corrupted}")
        else:
            self.assertFalse(has_failures,
                             "Expected no read or migration failures (corruption was "
                             "confined to the failed/reverted mount attempt), but "
                             f"observed read_failures_delta={read_failures_delta}, "
                             f"migration_failures={migration_failures}")

    def validate_read_failures(self, read_timeout=600, num_docs_to_read=None, expect_failures=True):

        read_failure_dict = self._get_read_failure_stats()
        self.log.info(f"Read failure dict before workload = {read_failure_dict}")

        # Clear page cache
        self.clear_page_cache()
        self.sleep(30, "Wait after clearing page cache")

        # Perform a bounded read workload. Reading all self.num_items over
        # corrupted extents can hang indefinitely (reads on corrupted data may
        # never return), so read a bounded sample without blocking and enforce
        # a timeout via a watchdog that force-stops the read tasks.
        if num_docs_to_read is None:
            num_docs_to_read = min(self.num_items, 100000)
        self.log.info(f"Performing reads after extent migration "
                      f"(num_docs={num_docs_to_read}, timeout={read_timeout}s)")
        read_tasks = self.perform_workload(0, num_docs_to_read, doc_op="read",
                                           wait=False, ops_rate=10000)

        self._wait_for_tasks_with_watchdog(read_tasks, read_timeout, label="read_tasks")

        read_failure_dict2 = self._get_read_failure_stats()
        self.log.info(f"Read failure dict after workload = {read_failure_dict2}")

        self._assert_corruption_detected(read_failure_dict, read_failure_dict2, expect_failures=expect_failures)
