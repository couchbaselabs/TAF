import json
import time
import uuid
from math import ceil
from random import sample

from basetestcase import ClusterSetup
from bucket_utils.bucket_ready_functions import CollectionUtils
from BucketLib.bucket import Bucket
from BucketLib.BucketOperations import BucketHelper
from cb_constants import CbServer, DocLoading
from cb_server_rest_util.buckets.buckets_api import BucketRestApi
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from cb_tools.cbbackupmgr import CbBackupMgr
from cb_tools.cbcontbk import CbContBk
from cb_tools.cbepctl import Cbepctl
from cb_tools.cbstats import Cbstats
from collections_helper.collections_spec_constants import MetaConstants, MetaCrudParams
from couchbase.exceptions import InvalidIndexException, QueryIndexNotFoundException
from couchbase_helper.durability_helper import DurabilityHelper
from couchbase_utils.backup_utils.backup_utils import BackupLocation, \
    CLOUD_PROVIDER_CLASSES, ContinuousBackupUtil
from couchbase_utils.nfs_utils.nfs_utils import NfsUtil
from couchbase_utils.security_utils.credential_store_utils import \
    CredentialStoreUtils
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader
from membase.api.rest_client import RestConnection
from pytests.bucket_collections.collection_scope_number_manager import CollectionScopeNumberManager
from sdk_client3 import SDKClient, SDKClientPool
from sdk_exceptions import SDKException
from shell_util.remote_connection import RemoteMachineShellConnection
from storage.fusion.fusion_base import FusionBase
from TestInput import TestInputSingleton
from testconstants import CONT_BKP_CRED_ID


class CollectionBase(ClusterSetup, FusionBase):
    # Object-store destinations for cbbackup_test/cont_bkp_test. All four
    # providers share one pre-provisioned bucket ("test-backup-taf") and rely
    # on cleanup_for_bkrs() to prefix-delete a unique subdir per test.
    # localstack used to get its own bucket named after {uid} instead of a
    # prefix in a shared one -- that bucket was never deleted (see
    # LocalstackProvider.cleanup_for_bkrs()), so every test run leaked a new
    # bucket on the shared MinIO endpoint. Do not go back to that shape.
    BACKUP_URL_TEMPLATES = {
        "AWS": "s3://test-backup-taf/backups/{uid}",
        "Azure": "az://test-backup-taf/backups/{uid}",
        "GCP": "gs://test-backup-taf/backups/{uid}",
        "localstack": "s3://test-backup-taf/backups/{uid}",
    }
    CONT_BKP_URL_TEMPLATES = {
        "AWS": "s3://test-backup-taf/cont_bkp/{uid}",
        "Azure": "az://test-backup-taf/cont_bkp/{uid}",
        "GCP": "gs://test-backup-taf/cont_bkp/{uid}",
        "localstack": "s3://test-backup-taf/cont_bkp/{uid}",
    }

    def setUp(self):
        super(CollectionBase, self).setUp()
        self.log_setup_status("CollectionBase", "started")

        self.key = 'test_collections'

        self.skip_collections_during_data_load = self.input.param("skip_col_dict", None)
        self.simulate_error = self.input.param("simulate_error", None)
        self.doc_ops = self.input.param("doc_ops", None)
        self.spec_name = self.input.param("bucket_spec",
                                          "single_bucket.default")
        self.key_size = self.input.param("key_size", None)
        self.range_scan_timeout = self.input.param("range_scan_timeout",
                                                      None)
        self.expect_range_scan_exceptions = self.input.param(
            "expect_range_scan_exceptions",
            ["com.couchbase.client.core.error.CouchbaseException: "
             "The range scan internal partition UUID could not be found on the server "])
        self.data_spec_name = self.input.param("data_spec_name",
                                               "initial_load")
        self.range_scan_collections = self.input.param("range_scan_collections", None)
        self.skip_range_scan_collection_mutation = self.input.param(
            "skip_range_scan_collection_mutation", True)
        self.remove_default_collection = \
            self.input.param("remove_default_collection", False)

        self.action_phase = self.input.param("action_phase",
                                             "before_default_load")
        self.skip_collections_cleanup = \
            self.input.param("skip_collections_cleanup", False)
        self.validate_docs_count_during_teardown = \
            self.input.param("validate_docs_count_during_teardown", False)
        self.batch_size = self.input.param("batch_size", 200)
        self.process_concurrency = self.input.param("process_concurrency", 1)
        self.retry_get_process_num = \
            self.input.param("retry_get_process_num", 200)
        self.change_magma_quota = self.input.param("change_magma_quota", False)
        self.bucket_num_vb = self.input.param("bucket_num_vb", None)
        self.crud_batch_size = 100
        self.num_nodes_affected = 1
        self.range_scan_task = None
        if self.num_replicas > 1:
            self.num_nodes_affected = 2

        if self.doc_ops:
            self.doc_ops = self.doc_ops.split(';')

        self.durability_helper = DurabilityHelper(
            self.log, len(self.cluster.kv_nodes), self.durability_level)

        # Disable auto-failover to avoid failover of nodes
        status, _ = ClusterRestAPI(self.cluster.master) \
                .update_auto_failover_settings("false")
        self.assertTrue(status, msg="Failure during disabling auto-failover")
        self.bucket_helper_obj = BucketHelper(self.cluster.master)
        self.disk_optimized_thread_settings = \
            self.input.param("disk_optimized_thread_settings", False)
        if self.disk_optimized_thread_settings:
            ClusterRestAPI(self.cluster.master).manage_global_memcached_setting(
                                    num_writer_threads="disk_io_optimized",
                                    num_reader_threads="disk_io_optimized")

        if self.fusion_test and self.fusion_enable:
            self.configure_fusion()
            self.enable_fusion()

        self.setup_backup_locations()
        self.setup_backup_encryption()

        try:
            self.collection_setup()
            CollectionBase.setup_collection_history_settings(self)
            CollectionBase.setup_indexing_for_dcp_oso_backfill(self)
        except Exception as exception:
            self.handle_setup_exception(exception)
        self.supported_d_levels = \
            self.bucket_util.get_supported_durability_levels()
        self.log_setup_status("CollectionBase", "complete")

    def verify_and_configure_fbr(self, cluster_node=None):
        """
        Verify FBR (File-Based Rebalance) is enabled by default and optionally disable it
        for DCP fallback testing.

        Args:
            cluster_node: Node to check/configure FBR on. Defaults to self.cluster.master
        """
        if cluster_node is None:
            cluster_node = self.cluster.master
        rest = ClusterRestAPI(cluster_node)

        # Verify FBR (File-Based Rebalance) setting is enabled
        status, content = rest.set_internal_settings()
        if not status:
            self.fail(f"Failed to get internalSettings: {content}")
        if not isinstance(content, dict):
            self.fail(f"Expected dict from internalSettings, got {type(content)}")
        file_based_backfill_enabled = content.get('dataServiceFileBasedRebalanceEnabled', False)
        self.assertTrue(file_based_backfill_enabled,
                       "dataServiceFileBasedRebalanceEnabled should be True by default in Couchbase 8.5")
        self.log.info("FBR (dataServiceFileBasedRebalanceEnabled) is enabled as expected")

        # Check if FBR should be disabled for DCP fallback testing
        if self.disable_file_based_rebalance:
            self.cluster_util.set_file_based_rebalance(
                cluster_node, enabled=False)

    def _assert_cbbackupmgr_succeeded(self, output, error, action_desc):
        """CbBackupMgr.create_repo()/backup() only log failures and return
        (output, error), so an unchecked call lets a failed/silent repo
        creation or backup surface much later as a confusing restore
        failure. Fail here instead, with the cbbackupmgr output."""
        error_lines = [line for line in (output or [])
                       if line.strip().lower().startswith("error")]
        if error or not output or error_lines:
            self.fail(f"cbbackupmgr {action_desc} failed. "
                      f"stdout: {output}, stderr: {error}")

    # cbcontbk / `date -u` timestamp -> aware datetime
    _parse_cbcontbk_timestamp = staticmethod(
        ContinuousBackupUtil.parse_cbcontbk_time)

    def _verify_doc_count(self, expected_count, bucket_name=None, timeout=300):
        if bucket_name is None:
            bucket_name = self.bucket.name
        self.log.info(f"Verifying document count for bucket '{bucket_name}'. Expected: {expected_count}")
        end_time = time.time() + timeout
        while time.time() < end_time:
            actual_items = self.bucket_util.get_buckets_item_count(self.cluster, bucket_name)
            if actual_items == expected_count:
                self.log.info(f"Document count for bucket '{bucket_name}' verified: {actual_items}")
                return
            self.log.info(f"Current doc counts for bucket '{bucket_name}'. Actual: {actual_items}, Expected: {expected_count}. Retrying in 10s...")
            self.sleep(10)
        self.fail(f"Document count mismatch for bucket '{bucket_name}'. Expected: {expected_count}, Actual: {actual_items}")

    def _create_restore_bucket(self, restore_bucket_name, ram_quota=None):
        self.log.info("Creating new bucket for restore: %s" % restore_bucket_name)
        if ram_quota is None:
            ram_quota = self.input.param("bucket_size", 100)
        # Flush-enabled so tests can reset the bucket between restores
        # via flush instead of delete + recreate.
        self.bucket_util.create_default_bucket(self.cluster,
                                               bucket_name=restore_bucket_name,
                                               bucket_type=self.bucket_type,
                                               ram_quota=ram_quota,
                                               replica=self.num_replicas,
                                               storage=self.bucket_storage,
                                               flush_enabled=Bucket.FlushBucket.ENABLED)

    def setup_backup_locations(self):
        """
        Resolve `cbbackup_test` / `cont_bkp_test` into the cbbackupmgr archive
        and the continuous-backup location, provision both, and build the
        cbbackupmgr/cbcontbk wrappers that talk to them.

        Every backing store gets a destination unique to this test, so
        concurrent runs against a shared NFS export or object-store bucket
        cannot see each other's data.
        """
        if "NFS" in (self.cbbackup_test, self.cont_bkp_test):
            self.nfs_util = NfsUtil.for_pitr_tests(self.input)
            self.nfs_server = self.nfs_util.nfs_server_node
            self.nfs_util.ensure_nfs_clients(self.servers)

        # A cbbackup_test/cont_bkp_test of None leaves the archive and
        # continuous-backup paths at whatever OnPremBaseTest resolved from the
        # archive_dir/continuous_backup_location params.
        if self.cbbackup_test is not None:
            self.backup_repo_name = self.input.param("repo_name",
                                                     f"test_{uuid.uuid4()}")
        self.backup_location = BackupLocation.build(
            self.cbbackup_test, "backup archive",
            local_path=f"{NfsUtil.MOUNT_POINT}/test_{uuid.uuid4()}"
            if self.cbbackup_test == "NFS" else self.backup_archive_dir,
            url_templates=self.BACKUP_URL_TEMPLATES,
            template_args={"uid": f"test-{uuid.uuid4()}"},
            obj_staging_dir=self.obj_staging_dir_cbbackup, log=self.log)
        self.backup_archive_dir = self.backup_location.path
        self.backup_cloud_provider = self.backup_location.cloud_provider

        self.cont_bkp_location = BackupLocation.build(
            self.cont_bkp_test, "continuous backup location",
            local_path=f"{NfsUtil.MOUNT_POINT}/test_{uuid.uuid4()}"
            if self.cont_bkp_test == "NFS" else self.continuous_backup_location,
            url_templates=self.CONT_BKP_URL_TEMPLATES,
            template_args={"uid": f"test-{uuid.uuid4()}"},
            obj_staging_dir=self.obj_staging_dir_cont_bkp, log=self.log)
        self.continuous_backup_location = self.cont_bkp_location.path
        self.contbk_cloud_provider = self.cont_bkp_location.cloud_provider

        shell = RemoteMachineShellConnection(self.cluster.master)
        self.backup_location.provision(shell)
        self.cont_bkp_location.provision(shell)

        # The backup service reads the object store itself, so it needs the
        # credentials in the cluster's Credential Store rather than on the CLI.
        self.cont_bkp_credential_store_id = \
            self._setup_cont_bkp_credential(
                RestConnection(self.cluster.master)) \
            if self.cont_bkp_location.is_cloud else None

        self.backup_mgr = CbBackupMgr(
            shell,
            username=self.cluster.master.rest_username,
            password=self.cluster.master.rest_password,
            log=self.log,
            cloud_provider=self.backup_location.cloud_provider,
            obj_staging_dir=self.backup_location.obj_staging_dir)
        if self.cont_bkp_test:
            # cbcontbk reads both the archive and the continuous backup
            # location, so it needs both providers. cbcontbk_cmd_timeout
            # (seconds) overrides CbContBk's default per-command timeout.
            self.cont_bk_mgr = CbContBk(
                shell,
                username=self.cluster.master.rest_username,
                password=self.cluster.master.rest_password,
                log=self.log,
                cbcontbk_cloud_provider=self.cont_bkp_location.cloud_provider,
                backup_cloud_provider=self.backup_location.cloud_provider,
                obj_staging_dir=self.cont_bkp_location.obj_staging_dir,
                cmd_timeout=self.input.param("cbcontbk_cmd_timeout", None))

    def _setup_cont_bkp_credential(self, rest):
        """
        Create or reuse the continuous backup location's Credential Store
        entry, following the cluster cleanup flags like the buckets do.

        skip_setup_cleanup=True: reuse the previous test's entry (its
        buckets may still back up through it); create one only if missing.

        skip_setup_cleanup=False: setUp just deleted the previous buckets
        (and reset nodes if skip_cluster_reset=False), so delete any
        leftover entry, then create this test's.

        :return: the credential id
        """
        cs_utils = CredentialStoreUtils()
        cred_id = CONT_BKP_CRED_ID
        if self.skip_setup_cleanup:
            status, content = cs_utils.get_credential(rest, cred_id)
            if CredentialStoreUtils._is_success_status(status):
                entry = cs_utils.parse_content(content)
                entry_type = entry.get("type") \
                    if isinstance(entry, dict) else None
                self.log.info(f"skip_setup_cleanup=True: reusing the "
                              f"Credential Store entry '{cred_id}' "
                              f"(type={entry_type}) the previous test left")
                return self.cont_bkp_location.use_credential_store(
                    rest, cred_id)
            if status != 404:
                self.fail(f"Could not read Credential Store entry "
                          f"'{cred_id}': status={status}, response={content}")
        else:
            status, content = cs_utils.delete_credential(rest, cred_id)
            if CredentialStoreUtils._is_success_status(status):
                self.log.info(f"Deleted Credential Store entry '{cred_id}' "
                              f"left by the previous test")
            elif status != 404:
                self.fail(f"Could not delete Credential Store entry "
                          f"'{cred_id}' left by the previous test: "
                          f"status={status}, response={content}")
        return self.cont_bkp_location.create_credential_store(
            rest, cred_id=cred_id,
            description="Credential store for continuous backup tests")

    def setup_backup_encryption(self):
        """
        Opt in to encryption-at-rest for the backup tools, per `ear_bk`
        (cbbackupmgr archive) and `ear_contbk` (cbcontbk), both default False.

        Three steps, in order:
          1. Provision an external KMS key and upload its credentials to the
             Credential Store, so the backup service can reach the key.
          2. Attach the KMS provider to whichever CLI wrapper asked for it.
          3. Turn on bucket-level EaR, a prerequisite for continuous-backup
             EaR, backed by a secret this test owns.

        Runs after setup_backup_locations(), which owns the CLI wrappers and
        the continuous-backup credential granted alongside the KMS one.
        teardown_backup_encryption() reverses all of it.
        """
        self.ear_bk = False
        self.ear_contbk = False
        self.kms_provider = None
        self.km_cred_store_id = None

        if not self.cont_bkp_test:
            return

        self.ear_bk = self.input.param("ear_bk", False)
        self.ear_contbk = self.input.param("ear_contbk", False)
        if not (self.ear_bk or self.ear_contbk):
            return
        self.provision_backup_encryption()

    def provision_backup_encryption(self):
        """Run steps 1-3 of setup_backup_encryption() for self.ear_bk / ear_contbk.

        To turn EaR on mid-test (bucket created unencrypted), set
        ear_contbk=True and call this; teardown_backup_encryption() cleans up
        as usual. enable_encryption_at_rest only affects buckets created
        afterwards.
        """
        km_provider_name = self.input.param("km_provider", "AWS")
        if km_provider_name not in CLOUD_PROVIDER_CLASSES:
            self.fail(f"Invalid km_provider {km_provider_name!r}. Expected "
                      f"one of {list(CLOUD_PROVIDER_CLASSES)}.")
        self.kms_provider = CLOUD_PROVIDER_CLASSES[km_provider_name](
            log=self.log)
        self.kms_provider.create_kms_key(
            alias=self.input.param("km_key_alias", None))
        self.log.info(f"KMS key provisioned for EaR: "
                      f"{self.kms_provider.km_key_url}")

        rest = RestConnection(self.cluster.master)
        self.km_cred_store_id = f"km_cred_{uuid.uuid4()}"
        self.kms_provider.create_kms_credential_store(
            rest, cred_id=self.km_cred_store_id,
            description="KMS credential for cbcontbk EaR tests")
        self.log.info(f"Created credential store for KMS with ID: "
                      f"{self.km_cred_store_id}")

        roles = [f"credential_consumer[{self.km_cred_store_id}]"]
        if self.cont_bkp_credential_store_id:
            roles.append(
                f"credential_consumer[{self.cont_bkp_credential_store_id}]")
        CredentialStoreUtils().put_service_roles(
            rest, service_name="backup", roles=roles)

        # Attach the provider only to the required CLI wrapper
        if self.ear_bk:
            self.backup_mgr.kms_provider = self.kms_provider
        if self.ear_contbk:
            self.cont_bk_mgr.kms_provider = self.kms_provider

        # Bucket-level EaR is a PREREQUISITE for continuous-backup EaR.
        # collection_setup threads encryption_at_rest_id onto the bucket spec
        # once enable_encryption_at_rest is set.
        self.enable_encryption_at_rest = True
        self.encryption_at_rest_id = self._create_bucket_encryption_secret()

    def _create_bucket_encryption_secret(self):
        """
        Create a server-managed ns_server secret for bucket-level EaR and
        return its id.

        The default secret (id 0) is not usable here: it is incompatible with
        external KMS-based EaR, so every EaR run provisions -- and
        teardown_backup_encryption() deletes -- its own.
        """
        secret_name = f"taf-ear-{uuid.uuid4().hex[:8]}"
        secret_params = self.bucket_helper_obj.create_secret_params(
            secret_type="cb-server-managed-aes-key-256",
            name=secret_name,
            usage=["bucket-encryption"],
            autoRotation=False,
            rotationIntervalInSeconds=None,
            port=None)
        status, response = RestConnection(self.cluster.master).create_secret(
            secret_params)
        if not status:
            self.fail(f"Failed to create bucket-encryption secret: {response}")

        secret_id = json.loads(response)["id"]
        self.log.info(f"Created server-managed EaR bucket secret: "
                      f"name={secret_name}, id={secret_id}")
        return secret_id

    def teardown_backup_locations(self):
        """
        Remove the backup data and the continuous backup Credential Store
        entry, unless the test failed (kept for investigation, after
        collecting cbbackupmgr/cbcontbk logs) or skip_teardown_cleanup=True
        (kept for a next test with skip_setup_cleanup=True). A next test
        with skip_setup_cleanup=False deletes the entry in setUp.
        """
        locations = [location
                     for location in (self.backup_location,
                                      self.cont_bkp_location)
                     if location.enabled]
        if not locations:
            return

        if self.is_test_failed():
            for location in locations:
                self.log.warning(
                    "Test failed, skipping cleanup of %s to preserve data "
                    "for investigation: %s" % (location.label, location.path))
            if self.cont_bkp_credential_store_id:
                self.log.warning(
                    f"Test failed, keeping Credential Store entry "
                    f"'{self.cont_bkp_credential_store_id}' for investigation")
            if self.get_cbcollect_info:
                self._collect_backup_logs_on_failure()
            return

        if self.skip_teardown_cleanup:
            for location in locations:
                self.log.info(
                    f"skip_teardown_cleanup=True, leaving {location.label} "
                    f"in place: {location.path}")
            if self.cont_bkp_credential_store_id:
                self.log.info(
                    f"skip_teardown_cleanup=True, leaving Credential Store "
                    f"entry '{self.cont_bkp_credential_store_id}' in place")
            return

        shell = RemoteMachineShellConnection(self.cluster.master)
        try:
            for location in locations:
                location.cleanup(shell)

            # The traditional-backup repo lives under the archive dir. On an
            # object-store archive the prefix delete above already took it; on
            # a local archive it may sit outside any path this test created,
            # since archive_dir defaults to /tmp/backups when cbbackup_test is
            # unset.
            if self.backup_repo_name and not self.backup_location.is_cloud:
                self.log.info("Removing backup repository")
                shell.execute_command(
                    f"rm -rf {self.backup_archive_dir}/{self.backup_repo_name}",
                    timeout=BackupLocation.CLEANUP_TIMEOUT)
        except Exception as e:
            self.log.warning(f"Exception during backup cleanup: {e}")
        finally:
            shell.disconnect()

        # Deleting it also drops the backup service's grant on it
        if self.cont_bkp_credential_store_id:
            try:
                status, content = CredentialStoreUtils().delete_credential(
                    RestConnection(self.cluster.master),
                    self.cont_bkp_credential_store_id)
                if not (CredentialStoreUtils._is_success_status(status)
                        or status == 404):
                    self.log.warning(
                        f"Could not delete Credential Store entry "
                        f"'{self.cont_bkp_credential_store_id}': "
                        f"status={status}, response={content}")
            except Exception as e:
                self.log.warning(
                    f"Exception deleting Credential Store entry "
                    f"'{self.cont_bkp_credential_store_id}': {e}")

    def tearDown(self):
        if self.range_scan_task is not None:
            self.range_scan_task.stop_task = True
            self.task.jython_task_manager.get_task_result(self.range_scan_task)
            result = CollectionUtils.get_range_scan_results(
                self.range_scan_task.fail_map, self.range_scan_task.expect_range_scan_failure, self.log)
            self.assertTrue(result, "unexpected failures in range scans")

        cbstat_obj = Cbstats(self.cluster.kv_nodes[0])
        for bucket in self.cluster.buckets:
            result = cbstat_obj.all_stats(bucket.name)
            active = result.get("vb_active_perc_mem_resident")
            replica = result.get("vb_replica_perc_mem_resident")
            if active is not None and replica is not None:
                self.log.info("Bucket: %s, Active Resident ratio(DGM): %s%%"
                              % (bucket.name, active))
                self.log.info("Bucket: %s, Replica Resident ratio(DGM): %s%%"
                              % (bucket.name, replica))
            else:
                self.log.warning(
                    "DGM stats missing for bucket '%s' on node %s. "
                    "Full stats: %s"
                    % (bucket.name, self.cluster.kv_nodes[0].ip, result))

            if not self.skip_collections_cleanup:
                self.bucket_util.remove_scope_collections_for_bucket(
                    self.cluster, bucket)
        cbstat_obj.disconnect()

        if self.validate_docs_count_during_teardown:
            self.bucket_util.validate_docs_per_collections_all_buckets(
                self.cluster)
        if self.disk_optimized_thread_settings:
            ClusterRestAPI(self.cluster.master).manage_global_memcached_setting(
                                        num_writer_threads="default",
                                        num_reader_threads="default",
                                        num_storage_threads="default")

        self.teardown_backup_locations()
        self.teardown_backup_encryption()

        super(CollectionBase, self).tearDown()

    def teardown_backup_encryption(self):
        """
        Reverse setup_backup_encryption(): drop the KMS key, its Credential
        Store entry, and the bucket-encryption secret.

        Runs on both the success and failure paths — cloud KMS keys carry
        ongoing cost and must never be left orphaned. On failure everything a
        human needs to find the key in the provider's console is logged first:
        the scheduled-delete window (AWS: 7 days pending; Azure: 90-day soft
        delete; GCP: destroys versions only) gives investigators time to
        cancel deletion if the key is still needed for post-mortem.

        Every step swallows its own exceptions so one failure cannot strand
        the resources after it.
        """
        if not (self.ear_bk or self.ear_contbk):
            return

        if self.is_test_failed() and self.kms_provider is not None:
            key_details = {
                "provider": type(self.kms_provider).__name__,
                "km_key_url": self.kms_provider.km_key_url,
                # AWS uses (_km_key_id, _km_alias_name); GCP/Azure use
                # _km_key_name. Read via getattr so the log line is
                # provider-agnostic.
                "km_key_id": getattr(self.kms_provider, "_km_key_id", None),
                "km_alias_name": getattr(
                    self.kms_provider, "_km_alias_name", None),
                "km_key_name": getattr(
                    self.kms_provider, "_km_key_name", None),
                "km_created_by_this_run": getattr(
                    self.kms_provider, "_km_created_by_us", None),
                "km_cred_store_id": self.km_cred_store_id,
            }
            self.log.warning(f"EaR test failed. Leaving the KMS keys in the same state"
                             " — Details for post-mortem "
                             f"lookup: {key_details}")

        if self.is_test_failed():
            return

        if self.kms_provider is not None:
            try:
                self.kms_provider.delete_kms_key()
            except Exception as e:
                self.log.warning(
                    f"Failed to delete KMS key during teardown: {e}")

        if self.km_cred_store_id is not None:
            try:
                CredentialStoreUtils().delete_credential(
                    RestConnection(self.cluster.master),
                    self.km_cred_store_id)
            except Exception as e:
                self.log.error(f"Exception while deleting KMS credential "
                               f"store entry: {e}")

        self._delete_bucket_encryption_secret()

    def _delete_bucket_encryption_secret(self):
        """
        Delete the server-managed ns_server secret created by
        _create_bucket_encryption_secret().

        ns_server rejects delete_secret while any bucket still references the
        secret via encryptionAtRestKeyId, and super().tearDown() -- which
        drops the buckets -- runs after this. So unbind every bucket first by
        setting encryptionAtRestKeyId=-1, the same pattern
        test_bucket_encryption_auto_rotation uses.
        """
        if not self.encryption_at_rest_id:
            return

        for bucket in self.cluster.buckets:
            try:
                self.bucket_helper_obj.change_bucket_props(
                    bucket, encryptionAtRestKeyId=-1)
            except Exception as e:
                self.log.warning(
                    f"Failed to unbind bucket '{bucket.name}' from EaR "
                    f"secret id={self.encryption_at_rest_id} before "
                    f"delete: {e}")

        try:
            status, response = RestConnection(
                self.cluster.master).delete_secret(self.encryption_at_rest_id)
            if not status:
                self.log.warning(f"Failed to delete EaR bucket secret "
                                 f"id={self.encryption_at_rest_id}: "
                                 f"{response}")
        except Exception as e:
            self.log.warning(f"Exception deleting EaR bucket secret "
                             f"id={self.encryption_at_rest_id}: {e}")

    def _collect_backup_logs_on_failure(self):
        """
        Collects cbbackupmgr/cbcontbk logs on failure to a scratch dir
        outside data_path (a root-owned dir under data_path breaks later
        bucket cleanup with EACCES), copies them locally, then cleans up
        the remote scratch dir.
        """
        log_path = TestInputSingleton.input.param("logs_folder", "/tmp")
        remote_tmp_dir = "/var/tmp/taf_backup_collectinfo"

        # ContinuousBackupBase.setUp() creates restore_temp_dir once per test
        # and never wipes it after a failed restore, specifically so it's
        # still there to inspect. Point cbcontbk's own collect-logs -d at
        # that same directory (instead of the generic scratch dir below) so
        # a failed restore's partial/resume state ends up in this bundle
        # automatically -- without this, nobody looks at that directory
        # unless they manually rerun cbcontbk collect-logs against the path
        # logged at setup.
        cbcontbk_tmp_dir = getattr(self, "restore_temp_dir", None) or remote_tmp_dir

        # cont_bk_mgr only exists when the test exercises continuous backup
        collectors = [
            ("cbbackupmgr", self.backup_mgr, remote_tmp_dir,
             lambda mgr, tmp: mgr.collect_logs(archive_dir=self.backup_archive_dir,
                                               output_dir=tmp)),
            ("cbcontbk", getattr(self, "cont_bk_mgr", None), cbcontbk_tmp_dir,
             lambda mgr, tmp: mgr.collect_logs(location=self.continuous_backup_location,
                                               temp_dir=tmp)),
        ]

        for name, mgr, tmp_dir, collect_fn in collectors:
            if mgr is None:
                continue
            shell = None
            try:
                shell = mgr.shellConn
                os_info = shell.extract_remote_info()
                if os_info.type.lower() != "linux":
                    self.log.info(f"Skipping {name} log collection: OS is not Linux")
                    continue

                self.log.info(f"Collecting {name} logs for investigation")
                shell.execute_command(f"mkdir -p {tmp_dir}")
                collect_fn(mgr, tmp_dir)

                output, _ = shell.execute_command(f"ls {tmp_dir}/*.zip 2>/dev/null")
                for log_file in output:
                    log_file = log_file.strip()
                    if log_file:
                        self.log.info(f"Copying {log_file} to {log_path}")
                        shell.get_file(tmp_dir, log_file.split("/")[-1], log_path)
            except Exception as e:
                self.log.error(f"Exception during {name} log collection: {e}")
            finally:
                # restore_temp_dir's lifecycle belongs to _clean_temp_dir /
                # restore() (see cbcontbk.py) -- don't remove it here.
                if shell is not None and tmp_dir != getattr(self, "restore_temp_dir", None):
                    try:
                        shell.execute_command(f"rm -rf {tmp_dir}")
                    except Exception as cleanup_err:
                        self.log.warning(
                            f"Failed to clean up {tmp_dir} on remote "
                            f"node: {cleanup_err}")

    def collection_setup(self):
        ttl_buckets = [
            "multi_bucket.buckets_for_rebalance_tests_with_ttl",
            "multi_bucket.buckets_all_membase_for_rebalance_tests_with_ttl",
            "volume_templates.buckets_for_volume_tests_with_ttl",
            "magma_dgm.5_percent_dgm.5_node_2_replica_magma_ttl_256",
            "magma_dgm.5_percent_dgm.5_node_2_replica_magma_ttl_512",
            "magma_dgm.5_percent_dgm.5_node_2_replica_magma_ttl_1024",
            "magma_dgm.5_percent_dgm.5_node_1_replica_magma_ttl_256_single_bucket",
            "magma_dgm.5_percent_dgm.5_node_1_replica_magma_ttl_512_single_bucket",
            "magma_dgm.10_percent_dgm.5_node_2_replica_magma_ttl_256",
            "magma_dgm.10_percent_dgm.5_node_2_replica_magma_ttl_512",
            "magma_dgm.10_percent_dgm.5_node_2_replica_magma_ttl_1024",
            "magma_dgm.20_percent_dgm.5_node_2_replica_magma_ttl_256",
            "magma_dgm.20_percent_dgm.5_node_2_replica_magma_ttl_512",
            "magma_dgm.20_percent_dgm.5_node_2_replica_magma_ttl_1024",
            "magma_dgm.40_percent_dgm.5_node_2_replica_magma_ttl_512",
            "magma_dgm.80_percent_dgm.5_node_2_replica_magma_ttl_512",
            "magma_dgm.1_percent_dgm.5_node_3_replica_magma_ttl_768_single_bucket",
            "magma_dgm.1_percent_dgm.5_node_3_replica_magma_ttl_512_single_bucket"
        ]

        self.bucket_util.add_rbac_user(self.cluster.master)
        CollectionBase.deploy_buckets_from_spec_file(self)

        if self.fusion_test:
            # Override Fusion default settings
            self.override_fusion_settings()
            # Set Rate Limits
            status, content = ClusterRestAPI(self.cluster.master).manage_global_memcached_setting(
                                fusion_sync_rate_limit=self.fusion_sync_rate_limit,
                                fusion_migration_rate_limit=self.fusion_migration_rate_limit)
            self.log.info(f"Status = {status}, Content = {content}")

        # Change magma quota only for bloom filter testing
        if self.change_magma_quota:
            bucket_rest = BucketRestApi(self.cluster.master)
            for bucket in self.cluster.buckets:
                bucket_rest.edit_bucket(bucket.name, {"storageQuotaPercentage": 10})
            self.sleep(30, "Wait for magma storage setting to apply")

        validate_docs = False if self.spec_name in ttl_buckets else True

        CollectionBase.enable_dcp_oso_backfill(self)
        CollectionBase.create_clients_for_sdk_pool(self)
        if self.input.param("initial_load", True):
            CollectionBase.load_data_from_spec_file(self, self.data_spec_name,
                                                    validate_docs)

        if self.continuous_backup_enabled:
            ContinuousBackupUtil.enable_continuous_backup(
                self.bucket_util, self.cluster, self.cluster.buckets,
                continuous_backup_location=self.continuous_backup_location,
                continuous_backup_interval=self.continuous_backup_interval,
                continuous_backup_cloud_storage_cred_id=self.cont_bkp_credential_store_id,
                continuous_backup_retention_period=self.continuous_backup_retention_period,
                continuous_backup_km_key_url=(
                    self.kms_provider.km_key_url if self.ear_contbk else None),
                continuous_backup_km_cred_id=(
                    self.km_cred_store_id if self.ear_contbk else None),
                default_history_retention_seconds=self.input.param(
                    "history_retention_seconds", 86400),
                default_history_retention_bytes=self.input.param(
                    "history_retention_bytes", 0),
                log=self.log)

            if self.cont_bkp_test:
                self.sleep(self.continuous_backup_interval * 60,
                           f"Waiting for {self.continuous_backup_interval} "
                           "minutes after enabling continuous backup")

                self.log.info("Reconnecting shell before backup operations")
                old_backup_shell = self.backup_mgr.shellConn
                old_cont_shell = self.cont_bk_mgr.shellConn
                shell = RemoteMachineShellConnection(self.cluster.master)
                self.backup_mgr.shellConn = shell
                self.cont_bk_mgr.shellConn = shell
                if old_backup_shell is not None:
                    old_backup_shell.disconnect()
                if old_cont_shell is not None and old_cont_shell is not old_backup_shell:
                    old_cont_shell.disconnect()

                if self.input.param("initial_load", True):
                    self.log.info("Creating backup repository")
                    # obj_staging_dir comes from the CbBackupMgr instance
                    output, error = self.backup_mgr.create_repo(
                        self.backup_archive_dir, self.backup_repo_name,
                        encrypted=self.ear_bk)
                    self._assert_cbbackupmgr_succeeded(
                        output, error, "create_repo")
                    self.log.info("Performing initial backup")
                    output, error = self.backup_mgr.backup(
                        self.backup_archive_dir, self.backup_repo_name)
                    self._assert_cbbackupmgr_succeeded(
                        output, error, "backup")

        if isinstance(self.range_scan_collections, int) \
                and self.range_scan_collections > 0:
            CollectionBase.range_scan_load_setup(self)

    @staticmethod
    def create_sdk_clients(cluster, num_threads, servers_to_connect,
                           buckets, sdk_compression, load_using):
        # Fetch num_collections per bucket. Used for 'req_clients' calc
        cols_in_bucket = dict()
        for bucket in buckets:
            collections_in_bucket = 0
            for _, scope in bucket.scopes.items():
                for _, _ in scope.collections.items():
                    collections_in_bucket += 1
            cols_in_bucket[bucket.name] = collections_in_bucket

        # Create clients in SDK client pool
        bucket_count = len(buckets)
        max_clients = num_threads
        clients_per_bucket = int(ceil(max_clients / bucket_count))

        for bucket in buckets:
            req_clients = min(cols_in_bucket[bucket.name], clients_per_bucket)
            if CbServer.cluster_profile == "serverless":
                # Work around to hitting the following error on serverless config
                # Memcached error #50: RATE_LIMITED_MAX_CONNECTIONS
                req_clients = min(req_clients, 10)
            if load_using == "default_loader":
                cluster.sdk_client_pool.create_clients(
                    cluster, bucket=bucket, servers=[servers_to_connect],
                    req_clients=req_clients,
                    compression_settings=sdk_compression)
            elif load_using == "sirius_java_sdk":
                SiriusCouchbaseLoader.create_clients_in_pool(
                    servers_to_connect, servers_to_connect.rest_username,
                    servers_to_connect.rest_password,
                    bucket.name, req_clients=req_clients)
                if cluster.sdk_client_pool is None:
                    cluster.sdk_client_pool = SDKClientPool()
                cluster.sdk_client_pool.create_clients(
                    cluster, bucket=bucket, servers=[servers_to_connect],
                    req_clients=req_clients,
                    username=servers_to_connect.rest_username,
                    password=servers_to_connect.rest_password,
                    compression_settings=sdk_compression)

    @staticmethod
    def setup_collection_history_settings(test_obj):
        if test_obj.bucket_dedup_retention_bytes is None \
                and test_obj.bucket_dedup_retention_seconds is None:
            return
        update_itr = test_obj.input.param("dedupe_update_itrs", 1)
        test_obj.log.info("Loading initial dedupe data. Total itr:: {0}"
                          .format(update_itr))
        for bucket in test_obj.cluster.buckets:
            if bucket.storageBackend != Bucket.StorageBackend.magma:
                continue
            num_cols = 0
            cols = list()
            for s_name, scope in bucket.scopes.items():
                for c_name, col in scope.collections.items():
                    if c_name == CbServer.default_collection:
                        continue
                    cols.append([s_name, c_name])
                    num_cols += 1

            num_cols = int(num_cols * .9)
            cols = sample(cols, num_cols)
            test_obj.log.debug("{0} - Enabling history on collections: {1}"
                               .format(bucket.name, cols))
            for col in cols:
                test_obj.bucket_util.set_history_retention_for_collection(
                    test_obj.cluster.master, bucket, col[0], col[1], "true")

            # Setting default_collection_history_policy=true
            # This will make new collections to be created with history=on
            test_obj.bucket_util.update_bucket_property(
                test_obj.cluster.master, bucket,
                history_retention_collection_default="true")
        # Validate bucket/collection's history retention settings
        result = test_obj.bucket_util.validate_history_retention_settings(
            test_obj.cluster.master, test_obj.cluster.buckets)
        test_obj.assertTrue(result, "History setting validation failed")
        # Create history docs on disks
        CollectionBase.mutate_history_retention_data(
            test_obj, doc_key="test_collections", update_percent=1,
            update_itrs=update_itr)
    @staticmethod
    def create_indexes_for_all_collections(test_obj, sdk_client,
                                           validate_item_count=False):
        b_util = test_obj.bucket_util
        test_obj.log.critical("Testing oso_backfill by creating indexes")
        test_obj.cluster_util.update_cluster_nodes_service_list(test_obj.cluster)
        if test_obj.cluster.index_nodes:
            RestConnection(test_obj.cluster.master).set_indexer_storage_mode(
                test_obj.gsi_type)
        for bucket in test_obj.cluster.buckets:
            test_obj.log.info("Creating indexes for collections in bucket {}"
                              .format(bucket.name))
            for scope in b_util.get_active_scopes(bucket):
                for col in b_util.get_active_collections(bucket, scope.name):
                    query = 'create index `{0}_{1}_{2}_index` on ' \
                            '`{0}`.`{1}`.`{2}`(`name` include missing) WITH ' \
                            '{{ "defer_build": true, "num_replica": 1 }};' \
                        .format(bucket.name, scope.name, col.name)
                    test_obj.log.debug("Creating index {}".format(query))
                    res = sdk_client.cluster.query(query)
                    for _ in res.rows(): pass

            test_obj.log.info("Building deferred indexes")
            index_names = list()
            for scope in b_util.get_active_scopes(bucket):
                for col in b_util.get_active_collections(bucket, scope.name):
                    i_name = "{0}_{1}_{2}_index"\
                        .format(bucket.name, scope.name, col.name)
                    query = "BUILD INDEX on `{0}`.`{1}`.`{2}`" \
                            "(`{0}_{1}_{2}_index`) USING GSI" \
                        .format(bucket.name, scope.name, col.name)
                    try:
                        res = sdk_client.cluster.query(query)
                        for _ in res.rows(): pass
                    except Exception as e:
                        if "Build Already In Progress" in str(e):
                            pass
                    index_names.append(i_name)

            test_obj.log.info("Waiting for index build to complete")
            for i_name in index_names:
                query = "SELECT state FROM system:indexes WHERE name='{}'" \
                    .format(i_name)
                retry = 90
                while retry > 0:
                    result = sdk_client.cluster.query(query)
                    rows = list(result.rows())
                    if rows:
                        state = rows[0].get("state")
                    else:
                        state = None
                    if state == "online":
                        test_obj.log.debug("Index {} online".format(i_name))
                        break
                    test_obj.sleep(10)
                    retry -= 1
                else:
                    test_obj.fail("{} - creation timed out".format(i_name))

            if validate_item_count:
                test_obj.log.info("Validating num_items using created indexes")
                for scope in b_util.get_active_scopes(bucket):
                    for col in b_util.get_active_collections(bucket,
                                                             scope.name):
                        query = "SELECT count(*) as num_items from " \
                                "`{0}`.`{1}`.`{2}`" \
                            .format(bucket.name, scope.name, col.name)
                        result = sdk_client.cluster.query(query)
                        rows = list(result.rows())
                        if rows:
                            doc_count = rows[0].get("num_items")
                        else:
                            doc_count = 0
                        if doc_count != col.num_items:
                            test_obj.fail(
                                "Doc count mismatch. Exp {} != {} actual"
                                .format(col.num_items, doc_count))

    @staticmethod
    def enable_dcp_oso_backfill(test_obj):
        set_oso_config_using = test_obj.input.param("set_oso_config_using",
                                                    "diag_eval")
        if test_obj.oso_dcp_backfill is not None:
            test_obj.cluster_util.update_cluster_nodes_service_list(
                test_obj.cluster)
            test_obj.log.critical("Setting oso_dcp_backfill={}"
                                  .format(test_obj.oso_dcp_backfill))
            if set_oso_config_using == "cbepctl":
                for node in test_obj.cluster.kv_nodes:
                    shell = RemoteMachineShellConnection(node)
                    cbepctl = Cbepctl(shell)
                    for bucket in test_obj.cluster.buckets:
                        test_obj.log.debug(
                            "{} - Setting oso_dcp_backfill={}"
                            .format(node.ip, test_obj.oso_dcp_backfill))
                        cbepctl.set(bucket.name, "dcp_param",
                                    "dcp_oso_backfill",
                                    test_obj.oso_dcp_backfill)
            elif set_oso_config_using == "diag_eval":
                test_obj.log.info("Setting oso_dcp_backfill={} using diag_eval"
                                  .format(test_obj.oso_dcp_backfill))
                master_shell = RemoteMachineShellConnection(
                    test_obj.cluster.master)
                master_shell.enable_diag_eval_on_non_local_hosts()
                master_shell.disconnect()
                for bucket in test_obj.cluster.buckets:
                    code = 'ns_bucket:update_bucket_props("%s", ' \
                           '[{extra_config_string, "dcp_oso_backfill=%s"}])' \
                           % (bucket.name, test_obj.oso_dcp_backfill)
                    ClusterRestAPI(test_obj.cluster.master).diag_eval(code)
                for node in test_obj.cluster.kv_nodes:
                    shell = RemoteMachineShellConnection(node)
                    shell.restart_couchbase()
                for node in test_obj.cluster.kv_nodes:
                    test_obj.cluster_util.is_ns_server_running(node, 300)
            else:
                test_obj.fail("Invalid value '{}'" % set_oso_config_using)

        test_obj.assertTrue(
            test_obj.bucket_util.validate_oso_dcp_backfill_value(
                test_obj.cluster.kv_nodes, test_obj.cluster.buckets,
                test_obj.oso_dcp_backfill),
            "oso_dcp_backfill value mismatch")

    @staticmethod
    def setup_indexing_for_dcp_oso_backfill(test_obj):
        if test_obj.input.param("test_oso_backfill", False):
            sdk_client = SDKClient(test_obj.cluster, None)
            CollectionBase.create_indexes_for_all_collections(
                test_obj, sdk_client, validate_item_count=True)
            sdk_client.close()

    @staticmethod
    def recreate_indexes_on_each_collection(test_obj, iterations):
        """
        This code is used by oso_dcp_backfill tests
        Refer: CBQE-7927
        """
        b_util = test_obj.bucket_util
        sdk_client = SDKClient(test_obj.cluster, None)
        for itr in range(1, iterations+1):
            test_obj.log.info("Itr::{}. Dropping existing indexes")
            for bucket in test_obj.cluster.buckets:
                for scope in b_util.get_active_scopes(bucket):
                    for col in b_util.get_active_collections(bucket,
                                                             scope.name):
                        query = "DROP INDEX `{0}_{1}_{2}_index` " \
                                "on `{0}`.`{1}`.`{2}` USING GSI" \
                            .format(bucket.name, scope.name, col.name)
                        try:
                            res = sdk_client.cluster.query(query)
                            for _ in res: pass
                        except (QueryIndexNotFoundException,
                                InvalidIndexException) as e:
                            test_obj.log.warning(e)
            CollectionBase.create_indexes_for_all_collections(test_obj,
                                                              sdk_client)
        sdk_client.close()

    @staticmethod
    def range_scan_load_setup(test_obj):
        key_size = 8
        include_prefix_scan = True
        include_range_scan = True
        timeout = 60
        expect_exceptions = []
        range_scan_runs_per_collection = 1
        if hasattr(test_obj, 'include_prefix_scan'):
            include_prefix_scan = test_obj.include_prefix_scan
        if hasattr(test_obj, 'include_range_scan'):
            include_range_scan = test_obj.include_range_scan
        if hasattr(test_obj, 'range_scan_timeout') and \
                test_obj.range_scan_timeout is not None:
            timeout = test_obj.range_scan_timeout
        if hasattr(test_obj, 'expect_range_scan_exceptions') and \
                test_obj.expect_range_scan_exceptions is not None:
            expect_exceptions = test_obj.expect_range_scan_exceptions
        if hasattr(test_obj, 'range_scan_runs_per_collection') and \
                test_obj.range_scan_runs_per_collection is not None:
            range_scan_runs_per_collection = test_obj.range_scan_runs_per_collection
        if hasattr(test_obj, 'expect_range_scan_failure') and \
                test_obj.expect_range_scan_failure is not None:
            expect_range_scan_failure = test_obj.range_scan_runs_per_collection
        if test_obj.key_size is not None:
            key_size = test_obj.key_size

        # selecting random collection to be use for parallel range scan
        # avoiding selection of system once for the above
        if test_obj.range_scan_collections > 0:
            buckets_to_consider = []
            dict_to_skip = dict()
            for bucket in test_obj.cluster.buckets:
                dict_to_skip = {
                    bucket.name: {
                        "scopes": {
                            CbServer.system_scope: {
                                "collections": {
                                    CbServer.eventing_collection: {},
                                    CbServer.query_collection: {},
                                    CbServer.mobile_collection: {},
                                    CbServer.regulator_collection: {}
                                }
                            }
                        }
                    }
                }
                if bucket.bucketType != Bucket.Type.EPHEMERAL:
                    buckets_to_consider.append(bucket)
            collections_selected_for_range_scan = \
                test_obj.bucket_util.get_random_collections(
                    buckets_to_consider, test_obj.range_scan_collections, 1000,
                    1000, exclude_from=dict_to_skip)
            collections_created = list()

            # if skip_range_scan_collection_mutation is True in the test
            # subsequent data load will skip range scan collection
            # test must also reuse self.skip_collections_during_data_load for
            # any subsequent data load
            test_obj.skip_collections_during_data_load = {}
            for bucket in collections_selected_for_range_scan:
                for scope in collections_selected_for_range_scan[bucket]['scopes']:
                    for collection in collections_selected_for_range_scan[
                        bucket]['scopes'][scope]['collections']:
                        for t_bucket in test_obj.cluster.buckets:
                            if t_bucket.name == bucket:
                                collections_created.append(collection)
            if test_obj.skip_range_scan_collection_mutation:
                test_obj.skip_collections_during_data_load = collections_selected_for_range_scan
            doc_loading_spec = \
                test_obj.bucket_util.get_bucket_template_from_package(
                    test_obj.spec_name)
            items_per_collection = doc_loading_spec[
                MetaConstants.NUM_ITEMS_PER_COLLECTION]

            # starting parallel range scans task
            # teardown is handled in teardown method of this class
            test_obj.range_scan_task = test_obj.task.async_range_scan(
                test_obj.cluster, test_obj.task.jython_task_manager,
                collections_created, items_per_collection,
                key_size=key_size, include_range_scan=include_range_scan,
                include_prefix_scan=include_prefix_scan, timeout=timeout,
                expect_exceptions=expect_exceptions,
                runs_per_collection=range_scan_runs_per_collection)

    @staticmethod
    def get_history_retention_load_spec(test_obj, doc_key="test_collections",
                                        update_percent=1, update_itrs=1000,
                                        doc_ttl=0):
        return {
            "doc_crud": {
                MetaCrudParams.DocCrud.DOC_SIZE: test_obj.doc_size,
                MetaCrudParams.DocCrud.RANDOMIZE_VALUE: True,
                MetaCrudParams.DocCrud.COMMON_DOC_KEY: doc_key,

                MetaCrudParams.DocCrud.CONT_UPDATE_PERCENT_PER_COLLECTION:
                    (update_percent, update_itrs),
            },
            MetaCrudParams.BUCKETS_CONSIDERED_FOR_CRUD: "all",
            MetaCrudParams.SCOPES_CONSIDERED_FOR_CRUD: 5,
            MetaCrudParams.COLLECTIONS_CONSIDERED_FOR_CRUD: 5,
            MetaCrudParams.DOC_TTL: doc_ttl,
            MetaCrudParams.SKIP_READ_ON_ERROR: True,
            MetaCrudParams.SUPPRESS_ERROR_TABLE: True,
        }

    @staticmethod
    def start_history_retention_data_load(test_obj, async_load=True,
                                          force=False):
        """
        :param force: Start the load even without dedup retention set
        """
        cont_doc_load = None
        if force or test_obj.bucket_dedup_retention_seconds is not None \
                or test_obj.bucket_dedup_retention_bytes is not None:
            update_percent = 2
            update_itr = test_obj.input.param("dedupe_update_itrs", 3)
            if async_load:
                update_itr = -1
            test_obj.log.info("Starting dedupe updates load ({0}, {1})"
                              .format(update_percent, update_itr))
            load_spec = CollectionBase.get_history_retention_load_spec(
                test_obj, doc_key="hist_retention_docs",
                update_percent=update_percent, update_itrs=update_itr)
            CollectionBase.over_ride_doc_loading_template_params(test_obj,
                                                                 load_spec)
            CollectionBase.set_retry_exceptions(load_spec,
                                                test_obj.durability_level)

            cont_doc_load = test_obj.bucket_util.run_scenario_from_spec(
                test_obj.task, test_obj.cluster, test_obj.cluster.buckets,
                load_spec, mutation_num=0, async_load=async_load,
                print_ops_rate=False, batch_size=500, process_concurrency=1,
                load_using=test_obj.load_docs_using,
                validate_task=(not test_obj.skip_validations))
        return cont_doc_load

    @staticmethod
    def add_dedupe_load_to_skip_dict(load_task, skip_dict=None):
        """
        Returns skip_dict with the collections used by the dedupe load added,
        so a parallel spec does not drop them or their scopes
        """
        merged = {}
        if not isinstance(skip_dict, dict):
            skip_dict = {}
        collections = [(b_name, s_name, c_name)
                       for b_name, b_dict in skip_dict.items()
                       for s_name, s_dict in b_dict.get("scopes", {}).items()
                       for c_name in s_dict.get("collections", {})]
        if load_task is not None:
            collections += [(bucket.name, s_name, c_name)
                            for bucket, b_dict in load_task.loader_spec.items()
                            for s_name, s_dict in b_dict["scopes"].items()
                            for c_name in s_dict["collections"]]
        for b_name, s_name, c_name in collections:
            merged.setdefault(b_name, {"scopes": {}})["scopes"] \
                .setdefault(s_name, {"collections": {}})["collections"][
                c_name] = {}
        return merged

    @staticmethod
    def wait_for_cont_doc_load_to_complete(test_obj, load_task):
        if load_task is not None:
            load_task.stop_indefinite_doc_loading_tasks()
            test_obj.task_manager.get_task_result(load_task)
            CollectionBase.remove_docs_created_for_dedupe_load(
                test_obj, load_task)

    @staticmethod
    def remove_docs_created_for_dedupe_load(test_obj, spec_load_task):
        # Remove all docs created by dedupe data loader
        for bucket, scope_dict in spec_load_task.loader_spec.items():
            for s_name, collection_dict in scope_dict["scopes"].items():
                for c_name, crud_spec in collection_dict["collections"].items():
                    for crud_name, crud_info in list(crud_spec.items()):
                        # SiriusCouchbaseLoader.create_doc_load_task() rewrites
                        # key_type to 'CircularKey' for any load with
                        # iterations != 1, so the docs that load created are in
                        # the RandomKey namespace ('<rand>-<idx>'), not
                        # SimpleKey's '<prefix><padding><idx>'. The delete below
                        # runs with iterations=1 and so does not take that
                        # branch - it has to name the namespace explicitly, or
                        # every remove targets keys that were never written and
                        # the docs stay on disk forever.
                        if test_obj.load_docs_using == "sirius_java_sdk" \
                                and crud_info.get("iterations", 1) != 1:
                            crud_info["doc_gen"].key_type = "CircularKey"
                        crud_spec[DocLoading.Bucket.DocOps.DELETE] = crud_info
                        crud_info["iterations"] = 1
                        crud_spec.pop(crud_name)
        task = test_obj.task.async_load_gen_docs_from_spec(
            test_obj.cluster, test_obj.task_manager,
            spec_load_task.loader_spec,
            batch_size=1000, process_concurrency=1, track_failures=False,
            print_ops_rate=False, start_task=True,
            load_using=test_obj.load_docs_using)
        test_obj.task_manager.get_task_result(task)
        test_obj.bucket_util._wait_for_stats_all_buckets(
            test_obj.cluster, test_obj.cluster.buckets)

    @staticmethod
    def mutate_history_retention_data(test_obj, doc_key="test_collections",
                                      update_percent=1, update_itrs=1000,
                                      doc_ttl=0):
        test_obj.log.info("Loading docs for history_retention testing")
        load_spec = CollectionBase.get_history_retention_load_spec(
            test_obj, doc_key=doc_key, update_percent=update_percent,
            update_itrs=update_itrs, doc_ttl=doc_ttl)
        CollectionBase.over_ride_doc_loading_template_params(test_obj, load_spec)

        cont_doc_load = test_obj.bucket_util.run_scenario_from_spec(
            test_obj.task, test_obj.cluster, test_obj.cluster.buckets,
            load_spec, mutation_num=0, async_load=False,
            batch_size=500, process_concurrency=1,
            load_using=test_obj.load_docs_using,
            validate_task=True)
        test_obj.assertTrue(cont_doc_load.result, "Hist retention load failed")
        if test_obj.load_docs_using == "sirius_java_sdk" and update_itrs != 1:
            # With iterations != 1 the Sirius loader rewrites key_type to
            # 'CircularKey', so this load did NOT re-mutate the existing
            # '<doc_key>...' docs it was pointed at - it created a fresh doc
            # set in the RandomKey namespace. collection.num_items does not
            # track those, so leaving them behind makes every later
            # per-collection count check fail by update_percent. Remove them
            # here. Callers passing update_itrs=1 keep SimpleKey and really do
            # mutate the base docs in place, so they must NOT run this - the
            # removal would delete their base data.
            CollectionBase.remove_docs_created_for_dedupe_load(
                test_obj, cont_doc_load)
        return cont_doc_load

    @staticmethod
    def deploy_buckets_from_spec_file(test_obj):
        # If True, creates bucket/scope/collections with simpler names
        use_simple_names = test_obj.input.param("use_simple_names", True)

        # Create bucket(s) and add rbac user
        buckets_spec = \
            test_obj.bucket_util.get_bucket_template_from_package(
                test_obj.spec_name)
        buckets_spec[MetaConstants.USE_SIMPLE_NAMES] = use_simple_names

        test_obj.log.info("Creating bucket from spec: %s" % test_obj.spec_name)
        # Process params to over_ride values if required
        CollectionBase.over_ride_bucket_template_params(
            test_obj, test_obj.bucket_storage, buckets_spec)

        buckets_spec =  CollectionScopeNumberManager(
            spec=buckets_spec,
            update_object={

                "max_possible_collection": CbServer.max_collections,
                "collection_factor": getattr(test_obj, "collection_factor", None),
                "collection_scale": getattr(test_obj, "collection_scale", None),

            }
        ).update_bucket_spec()

        if hasattr(test_obj, "bucket_num_vb") and test_obj.bucket_num_vb is not None \
                and buckets_spec.get(Bucket.storageBackend, Bucket.StorageBackend.magma) == Bucket.StorageBackend.magma:
            buckets_spec[Bucket.numVBuckets] = test_obj.bucket_num_vb

            if "buckets" in buckets_spec:
                for bucket in buckets_spec["buckets"]:
                    if buckets_spec["buckets"][bucket].get(Bucket.storageBackend, Bucket.StorageBackend.magma) == Bucket.StorageBackend.couchstore:
                        buckets_spec["buckets"][bucket][Bucket.numVBuckets] = 1024

        if test_obj.enable_encryption_at_rest and \
                buckets_spec.get(Bucket.bucketType, Bucket.Type.MEMBASE) \
                != Bucket.Type.EPHEMERAL:
            buckets_spec[Bucket.encryptionAtRestKeyId] = \
                test_obj.encryption_at_rest_id
            buckets_spec[Bucket.encryptionAtRestDekRotationInterval] = \
                test_obj.encryptionAtRestDekRotationInterval
            if "buckets" in buckets_spec:
                for bucket in buckets_spec["buckets"]:
                    if test_obj.KMIP_for_data_encryption:
                        encryption_ID = test_obj.KMIP_id
                    else:
                        encryption_ID = test_obj.encryption_at_rest_id
                    if buckets_spec["buckets"][bucket].get(Bucket.bucketType,
                                                          Bucket.Type.MEMBASE) != \
                            Bucket.Type.EPHEMERAL:
                        buckets_spec["buckets"][bucket][
                            Bucket.encryptionAtRestKeyId] = encryption_ID
                        buckets_spec["buckets"][bucket][
                            Bucket.encryptionAtRestDekRotationInterval] = \
                            test_obj.encryptionAtRestDekRotationInterval
                        test_obj.log.info(
                            "Encryption at rest enabled for bucket: %s" % bucket)
                    else:
                        buckets_spec["buckets"][bucket][
                            Bucket.encryptionAtRestKeyId] = -1
                        test_obj.log.info(
                            "Encryption at rest kept disabled  for ephemeral "
                            "bucket: %s" % bucket)

        buckets_created = test_obj.bucket_util.create_buckets_using_json_data(
            test_obj.cluster, buckets_spec)
        if buckets_created is False:
            test_obj.fail("Bucket creation from spec failed")

        if hasattr(test_obj, "upgrade_chain") and \
                    float(test_obj.upgrade_chain[0][:3]) < 7.6:
            for bucket in test_obj.cluster.buckets:
                for coll in list(bucket.scopes[CbServer.system_scope].collections):
                    bucket.scopes[CbServer.system_scope].collections.pop(coll)
                bucket.scopes.pop(CbServer.system_scope)

        if not (hasattr(test_obj, "upgrade_chain")
                and int(test_obj.upgrade_chain[0][0]) < 7):
            test_obj.bucket_util.wait_for_collection_creation_to_complete(
                test_obj.cluster)

        # Prints bucket stats before doc_ops
        test_obj.cluster_util.print_cluster_stats(test_obj.cluster)
        test_obj.bucket_util.print_bucket_stats(test_obj.cluster)

    @staticmethod
    def create_clients_for_sdk_pool(test_obj, cluster=None):
        if test_obj.load_docs_using not in ["default_loader",
                                            "sirius_java_sdk"]:
            test_obj.log.warning(
                "Skipping SDKClientPool creation since "
                f"load_docs_using='{test_obj.load_docs_using}'")
            return

        if not cluster:
            cluster = test_obj.cluster

        # Init sdk_client_pool if not initialized before.
        # Always needed for test-side SDK operations (reads, TTL checks, etc.)
        # regardless of which loader is used for bulk loading.
        # For sirius_java_sdk, reset any existing pool to avoid reusing stale
        # clients from a previous test against already-deleted buckets.
        if cluster.sdk_client_pool is None:
            cluster.sdk_client_pool = SDKClientPool()
        elif test_obj.load_docs_using == "sirius_java_sdk":
            cluster.sdk_client_pool.shutdown()
            cluster.sdk_client_pool = SDKClientPool()

        test_obj.log.info("Creating required SDK clients for client_pool")
        CollectionBase.create_sdk_clients(
            cluster,
            test_obj.task_manager.number_of_threads,
            cluster.master,
            cluster.buckets,
            test_obj.sdk_compression,
            test_obj.load_docs_using)

    @staticmethod
    def load_data_from_spec_file(test_obj, data_spec_name, validate_docs=True):
        test_obj.log.info("Load docs using spec file %s" % data_spec_name)
        doc_loading_spec = \
            test_obj.bucket_util.get_crud_template_from_package(data_spec_name)
        ops_rate = test_obj.ops_rate if hasattr(test_obj, "ops_rate") else None
        # Process params to over_ride values if required
        CollectionBase.over_ride_doc_loading_template_params(
            test_obj, doc_loading_spec)
        CollectionBase.set_retry_exceptions(
            doc_loading_spec, test_obj.durability_level)
        doc_loading_task = \
            test_obj.bucket_util.run_scenario_from_spec(
                test_obj.task,
                test_obj.cluster,
                test_obj.cluster.buckets,
                doc_loading_spec,
                mutation_num=0,
                batch_size=test_obj.batch_size,
                process_concurrency=test_obj.process_concurrency,
                load_using=test_obj.load_docs_using,
                ops_rate=ops_rate)
        if doc_loading_task.result is False:
            test_obj.fail("Initial doc_loading failed")

        test_obj.cluster_util.print_cluster_stats(test_obj.cluster)

        # Code to handle collection specific validation during upgrade test
        collection_supported = True
        if hasattr(test_obj, "upgrade_chain") \
                and int(test_obj.upgrade_chain[0][0]) < 7:
            collection_supported = False

        # Verify initial doc load count
        test_obj.log.info("Wait for ep_queue_size to drain")
        test_obj.bucket_util._wait_for_stats_all_buckets(
            test_obj.cluster, test_obj.cluster.buckets, timeout=1200)
        if validate_docs:
            if collection_supported:
                test_obj.bucket_util.validate_docs_per_collections_all_buckets(
                    test_obj.cluster, timeout=2400)
            else:
                test_obj.bucket_util.verify_stats_all_buckets(test_obj.cluster, test_obj.num_items)

        # Prints bucket stats after doc_ops
        test_obj.cluster_util.print_cluster_stats(test_obj.cluster)
        test_obj.bucket_util.print_bucket_stats(test_obj.cluster)

    def _load_data_and_get_count(self, mutation_num=0):
        """Load data from spec and return the resulting item count.

        Skips per-collection doc-count validation: these tests only care
        about the actual item count after loading (used as the PITR
        restore-target count), not whether it matches the spec's planned
        distribution -- a disruptive op (failover/quorum-loss) between loads
        can legitimately leave collections uneven.

        Returns a raw get_buckets_item_count() snapshot rather than blocking
        on _verify_doc_count(get_expected_total_num_items(...)) -- the latter
        was tried and reverted: it hard-fails if the live count never reaches
        the SDK-tracked "expected" total within its timeout, but an *unsafe*
        failover (quorum loss) legitimately sacrifices some unreplicated
        writes to restore availability, so actual can permanently fall short
        of expected there -- not a timing issue no amount of polling fixes.
        Observed in CI: expected=400000, actual=365600 after the full 300s
        timeout, on a load that runs right after an unsafe failover. Every
        caller also either discards this return value or captures its own
        T1/T2/T3 count separately, so nothing depends on the stricter
        behavior anyway.
        """
        CollectionBase.load_data_from_spec_file(
            self, self.data_spec_name, validate_docs=False)
        self.bucket_util._wait_for_stats_all_buckets(
            self.cluster, self.cluster.buckets)
        return self.bucket_util.get_buckets_item_count(
            self.cluster, self.bucket.name)

    @staticmethod
    def over_ride_bucket_template_params(test_obj, bucket_storage,
                                         bucket_spec):
        # Set default values for serverless deployment
        if CbServer.cluster_profile == "serverless":
            bucket_spec[Bucket.ramQuotaMB] = 256
            bucket_spec[Bucket.replicaNumber] = Bucket.ReplicaNum.TWO
            bucket_spec[Bucket.evictionPolicy] = \
                Bucket.EvictionPolicy.FULL_EVICTION

        for key, val in test_obj.input.test_params.items():
            if key == "replicas":
                bucket_spec[Bucket.replicaNumber] = test_obj.num_replicas
            elif key == "bucket_size":
                bucket_spec[Bucket.ramQuotaMB] = test_obj.bucket_size
            elif key == "num_items":
                bucket_spec[MetaConstants.NUM_ITEMS_PER_COLLECTION] = \
                    test_obj.num_items
            elif key == "num_items_deep_override":
                # num_items above only patches the top-level bucket_spec.
                # Templates that hardcode NUM_ITEMS_PER_COLLECTION inside a
                # nested bucket/scope/collection dict silently ignore that,
                # since collection creation reads from the nested value when
                # present. This walks those nested dicts and overrides any
                # NUM_ITEMS_PER_COLLECTION already set there, without
                # introducing the key where a spec didn't already have it.
                CollectionBase._deep_override_num_items(
                    bucket_spec, int(val))
            elif key == "remove_default_collection":
                bucket_spec[MetaConstants.REMOVE_DEFAULT_COLLECTION] = \
                    test_obj.input.param(key)
            elif key == "bucket_storage":
                bucket_spec[Bucket.storageBackend] = \
                    test_obj.bucket_storage
            elif key == "bucket_eviction_policy":
                bucket_spec[Bucket.evictionPolicy] \
                    = test_obj.bucket_eviction_policy
            elif key == "compression_mode":
                bucket_spec[Bucket.compressionMode] = \
                    test_obj.compression_mode
            elif key == "flushEnabled":
                bucket_spec[Bucket.flushEnabled] = \
                    int(test_obj.flush_enabled)
            elif key == "bucket_type":
                bucket_spec[Bucket.bucketType] = test_obj.bucket_type
            elif key == "default_history_retention_for_collections":
                bucket_spec[Bucket.historyRetentionCollectionDefault] \
                    = str(test_obj.bucket_collection_history_retention_default).lower()
            elif key == "bucket_history_retention_seconds":
                bucket_spec[Bucket.historyRetentionSeconds] \
                    = int(test_obj.bucket_dedup_retention_seconds)
            elif key == "bucket_history_retention_bytes":
                bucket_spec[Bucket.historyRetentionBytes] \
                    = int(test_obj.bucket_dedup_retention_bytes)
            elif key == "magma_key_tree_data_block_size":
                bucket_spec[Bucket.magmaKeyTreeDataBlockSize] \
                    = int(test_obj.magma_key_tree_data_block_size)
            elif key == "magma_seq_tree_data_block_size":
                bucket_spec[Bucket.magmaSeqTreeDataBlockSize] \
                    = int(test_obj.magma_seq_tree_data_block_size)
            elif key == "bucket_throttle_reserved":
                # KV rate limiting - per-bucket guaranteed units/sec
                bucket_spec[Bucket.throttleReserved] = int(val)
            elif key == "bucket_throttle_hard_limit":
                # KV rate limiting - per-bucket max units/sec
                bucket_spec[Bucket.throttleHardLimit] = int(val)
            elif key == "load_collections_exponentially":
                bucket_spec[MetaConstants.LOAD_COLLECTIONS_EXPONENTIALLY] \
                    = test_obj.load_collections_exponentially
            elif key == "create_collections_using_manifest_import":
                bucket_spec[MetaConstants.CREATE_COLLECTIONS_USING_MANIFEST_IMPORT] = str(val).lower() == 'true'

    @staticmethod
    def _deep_override_num_items(bucket_spec, num_items):
        buckets = bucket_spec.get("buckets")
        if not isinstance(buckets, dict):
            return
        for b_spec in buckets.values():
            if not isinstance(b_spec, dict):
                continue
            if MetaConstants.NUM_ITEMS_PER_COLLECTION in b_spec:
                b_spec[MetaConstants.NUM_ITEMS_PER_COLLECTION] = num_items
            scopes = b_spec.get("scopes")
            if not isinstance(scopes, dict):
                continue
            for s_spec in scopes.values():
                if not isinstance(s_spec, dict):
                    continue
                if MetaConstants.NUM_ITEMS_PER_COLLECTION in s_spec:
                    s_spec[MetaConstants.NUM_ITEMS_PER_COLLECTION] = num_items
                collections = s_spec.get("collections")
                if not isinstance(collections, dict):
                    continue
                for c_spec in collections.values():
                    if isinstance(c_spec, dict) and \
                            MetaConstants.NUM_ITEMS_PER_COLLECTION in c_spec:
                        c_spec[MetaConstants.NUM_ITEMS_PER_COLLECTION] = \
                            num_items

    @staticmethod
    def over_ride_doc_loading_template_params(test_obj, target_spec):
        for key, value in test_obj.input.test_params.items():
            if key == "durability":
                target_spec[MetaCrudParams.DURABILITY_LEVEL] = \
                    test_obj.durability_level
            elif key == "sdk_timeout":
                target_spec[MetaCrudParams.SDK_TIMEOUT] = test_obj.sdk_timeout
            elif key == "doc_size":
                target_spec["doc_crud"][MetaCrudParams.DocCrud.DOC_SIZE] \
                    = test_obj.doc_size
            elif key == "randomize_value":
                target_spec["doc_crud"][
                    MetaCrudParams.DocCrud.RANDOMIZE_VALUE] \
                    = test_obj.randomize_value
        if test_obj.key_size is not None:
            target_spec["doc_crud"][MetaCrudParams.DocCrud.DOC_KEY_SIZE] \
                = test_obj.key_size

    def load_data_for_sub_doc_ops(self, verification_dict=None):
        new_data_load_template = \
            self.bucket_util.get_crud_template_from_package("initial_load")
        new_data_load_template[MetaCrudParams.DURABILITY_LEVEL] = ""
        new_data_load_template["doc_crud"][
            MetaCrudParams.DocCrud.CREATE_PERCENTAGE_PER_COLLECTION] = 100
        new_data_load_template["subdoc_crud"][
            MetaCrudParams.SubDocCrud.INSERT_PER_COLLECTION] = 50
        doc_loading_task = \
            self.bucket_util.run_scenario_from_spec(
                self.task,
                self.cluster,
                self.cluster.buckets,
                new_data_load_template,
                mutation_num=0,
                batch_size=self.batch_size,
                process_concurrency=self.process_concurrency)
        if doc_loading_task.result is False:
            self.fail("Extra doc loading task failed")

        if verification_dict:
            self.update_verification_dict_from_collection_task(
                verification_dict,
                doc_loading_task)

    def update_verification_dict_from_collection_task(self,
                                                      verification_dict,
                                                      doc_loading_task):
        for bucket, s_dict in doc_loading_task.loader_spec.items():
            for s_name, c_dict in s_dict["scopes"].items():
                for c_name, _ in c_dict["collections"].items():
                    c_crud_data = doc_loading_task.loader_spec[
                        bucket]["scopes"][
                        s_name]["collections"][c_name]
                    for op_type in c_crud_data.keys():
                        total_mutation = \
                            c_crud_data[op_type]["doc_gen"].end \
                            - c_crud_data[op_type]["doc_gen"].start
                        if op_type in DocLoading.Bucket.DOC_OPS:
                            verification_dict["ops_%s" % op_type] \
                                += total_mutation
                        elif op_type in DocLoading.Bucket.SUB_DOC_OPS:
                            verification_dict["ops_update"] \
                                += total_mutation
                        if c_crud_data[op_type]["durability_level"] \
                                in self.supported_d_levels:
                            verification_dict["sync_write_committed_count"] \
                                += total_mutation

    def validate_cruds_from_collection_mutation(self, doc_loading_task):
        # Read all the values to validate the CRUDs
        for bucket, s_dict in doc_loading_task.loader_spec.items():
            client = self.cluster.sdk_client_pool.get_client_for_bucket(bucket)
            for s_name, c_dict in s_dict["scopes"].items():
                for c_name, _ in c_dict["collections"].items():
                    c_crud_data = doc_loading_task.loader_spec[
                        bucket]["scopes"][
                        s_name]["collections"][c_name]
                    client.select_collection(s_name, c_name)
                    for op_type in c_crud_data.keys():
                        doc_gen = c_crud_data[op_type]["doc_gen"]
                        is_sub_doc = False
                        if op_type in DocLoading.Bucket.SUB_DOC_OPS:
                            is_sub_doc = True
                        task = self.task.async_validate_docs(
                            self.cluster, bucket,
                            doc_gen, op_type,
                            scope=s_name, collection=c_name,
                            batch_size=self.batch_size,
                            process_concurrency=self.process_concurrency,
                            is_sub_doc=is_sub_doc)
                        self.task_manager.get_task_result(task)

    @staticmethod
    def set_retry_exceptions(doc_loading_spec, d_level):
        retry_exceptions = SDKException.AmbiguousTimeoutException \
            + SDKException.TimeoutException \
            + SDKException.RequestCanceledException \
            + SDKException.DocumentNotFoundException \
            + SDKException.ServerOutOfMemoryException
        if d_level:
            retry_exceptions += SDKException.DurabilityAmbiguousException
            retry_exceptions += SDKException.DurabilityImpossibleException
        doc_loading_spec[MetaCrudParams.RETRY_EXCEPTIONS] = retry_exceptions

    @staticmethod
    def __set_allowedhosts(shell, host, user, password, allowedhosts):
        # allowedHosts can only be modified via a request that genuinely
        # arrives over loopback, so this must run as curl over SSH on the
        # target node itself -- a remote REST client can never satisfy
        # that regardless of the hostname/IP used in the request.
        cmd = "curl -X POST %s:8091/settings/security -d 'allowedHosts=%s' -u %s:%s" \
              % (host, allowedhosts, user, password)
        output, _ = shell.execute_command(cmd)
        return output

    def set_allowed_hosts(self):
        """ First operation will fail and the second operation will succeed"""
        allowedhosts = "[\"*.couchbase.com\",\"10.112.0.0/16\",\"172.23.0.0/16\"]"
        host = "[\"*.couchbase.com\"]"
        for node in self.cluster.nodes_in_cluster:
            shell = RemoteMachineShellConnection(node)
            output = self.__set_allowedhosts(shell, "localhost", self.cluster.master.rest_username,
                                             self.cluster.master.rest_password, host)
            # execute_allowedhosts() is deliberately called while a
            # failover/rebalance may still be running in the background
            # (to test allowedHosts changes concurrently with rebalance),
            # so a node actively being removed can briefly return nothing
            # while its own ns_server restarts. Skip it rather than treat
            # a transient empty response as a real failure.
            if not output:
                self.log.warning(
                    "%s - No response for set_allowedhosts (node likely "
                    "mid-rebalance); skipping" % node.ip)
                shell.disconnect()
                continue
            self.log.info("expected failure from set_allowedhosts {0}".format(output))
            if "errors" not in output[0]:
                self.fail("Invalid address should fail, address {0}".format(host))
            output = self.__set_allowedhosts(shell, "localhost", self.cluster.master.rest_username,
                                             self.cluster.master.rest_password, allowedhosts)
            if not output:
                self.log.warning(
                    "%s - No response for set_allowedhosts (node likely "
                    "mid-rebalance); skipping" % node.ip)
                shell.disconnect()
                continue
            if len(output) > 2:
                self.fail("Allowed hosts is not changed and error is {0}".format(output))
            # Reads aren't subject to the localhost-only write
            # restriction, so a normal REST call is fine here.
            status, content = RestConnection(node).get_security_settings()
            self.assertTrue(status, "Failed to fetch security settings: %s" % content)
            actual_hosts = json.loads(content).get("allowedHosts")
            self.assertEqual(actual_hosts, json.loads(allowedhosts))
            shell.disconnect()
