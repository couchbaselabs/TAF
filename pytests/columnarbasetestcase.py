"""
Created on Oct 14, 2023

@author: umang.agrawal
"""
import re
import cluster_utils.cluster_ready_functions
import global_vars
import random
from datetime import datetime, timezone

from bucket_utils.bucket_ready_functions import BucketUtils
from cluster_utils.cluster_ready_functions import ClusterUtils
from capella_utils.columnar import ColumnarInstance, ColumnarUtils
from Jython_tasks.task import DeployColumnarInstance
from pytests.dedicatedbasetestcase import ProvisionedBaseTestCase
from sdk_client3 import SDKClientPool
from threading import Thread
from TestInput import TestInputSingleton
from capella_utils.dedicated import CapellaUtils


def transform_couchbase_version(aws_version):
    """
    Changes the build name from aws to gcp
    Example: enterprise-analytics-2.2.1-1402-arm64-v1.0.0 to enterprise-analytics-2-2-1-1402-arm64-v1-0-0
    """
    return aws_version.replace(".", "-")


def transform_couchbase_version_azure(aws_version):
    """
    Changes the build name from aws to azure
    Example: enterprise-analytics-2.2.1-1402-arm64-v1.0.0 to
    enterprise-analytics-2.2.1-v1402.0.0
    """
    return re.sub(r'-(\d+)-\w+-v\d+\.(\d+\.\d+)$', r'-v\1.\2', aws_version)


class ColumnarBaseTest(ProvisionedBaseTestCase):
    def setUp(self):
        # Subclass tearDowns often raise (e.g. self.fail on cbas cleanup)
        # before reaching this class's tearDown, and unittest skips tearDown
        # when setUp fails. Cleanups still run, so use one as a safety net.
        self._cloud_teardown_ran = False
        self.addCleanup(self._teardown_if_not_run)
        super(ColumnarBaseTest, self).setUp()
        self.log_setup_status(self.__class__.__name__, "started")

        # Columnar instance configuration
        self.num_nodes_in_columnar_instance = self.input.param(
            "num_nodes_in_columnar_instance", 2)
        """ 
        Instance type for columnar instance. Valid values are 
        4vCPUs:16GB, 4vCPUs:32GB, 8vCPUs:32GB, 8vCPUs:64GB, 16vCPUs:64GB, 
        16vCPUs:128GB,
        """
        self.instance_type = self.input.param("instance_type",
                                              "4vCPUs:32GB").split(":")
        provider = self.input.param("columnar_provider", "aws")
        self.columnar_image = self.capella.get("columnar_image", None)
        self.columnar_image_hash = self.capella.get("columnar_image_hash", None)
        if provider == "gcp":
            self.columnar_image = transform_couchbase_version(self.columnar_image)
        elif provider == "azure":
            self.columnar_image = transform_couchbase_version_azure(self.columnar_image)

        # Utility objects
        self.columnar_utils = ColumnarUtils(self.log)

        def populate_columnar_instance_obj(
                tenant, instance_id, instance_name=None, instance_config=None):

            instance_obj = ColumnarInstance(
                tenant_id=tenant.id,
                project_id=tenant.project_id,
                instance_name=instance_name,
                instance_id=instance_id)

            # No instance_config means an existing instance is being reused
            if (instance_config is None
                    and not self.columnar_utils.wait_for_instance_to_be_healthy(
                        self.pod, tenant, instance_obj)):
                raise Exception("Columnar instance {0} is not healthy, cannot "
                                "reuse it".format(instance_id))

            instance_obj.username, instance_obj.password = \
                self.columnar_utils.create_couchbase_cloud_qe_user(
                    self.pod, tenant, instance_obj)

            if not allow_access_from_everywhere_on_instance(
                    tenant, tenant.project_id, instance_obj):
                raise Exception(
                    "Setting Allow IP as 0.0.0.0/0 for instance {0} "
                    "failed".format(instance_obj.instance_id))

            self.columnar_utils.update_columnar_instance_obj(
                self.pod, tenant, instance_obj)
            instance_obj.instance_config = instance_config
            tenant.columnar_instances.append(instance_obj)

            self.log.info("Instance Ready! InstanceID:{} , ClusterID:{}"
                          .format(instance_id, instance_obj.cluster_id))

        def allow_access_from_everywhere_on_instance(
                tenant, project_id, instance_obj):
            response = self.columnar_utils.allow_ip_on_instance(
                self.pod, tenant, project_id, instance_obj)
            if not response:
                return False
            return True

        # Columnar clusters can be reused within a test suite, only when they
        # are deployed on single tenant under single project.
        # Set skip_redeploy to True if you want to reuse the columnar instance.
        self.skip_redeploy = self.input.param("skip_redeploy", True)

        tasks = list()

        # Single tenant, single project and multiple instances
        self.tenant = self.tenants[0]
        self.tenant.project_id = self.tenant.projects[0]
        if not self.capella.get("project", None):
            self.capella["project"] = self.tenant.project_id

        self.capella["clusters"] = ",".join([
            cluster.id for cluster in self.tenant.clusters])

        instance_ids = self.capella.get("instance_id", "")
        if instance_ids:
            instance_ids = instance_ids.split(',')

        provider = self.input.param("columnar_provider", "aws").lower()
        region = {"aws": self.region, "azure": self.azure_region}.get(
            provider, self.gcp_region)
        self.log.info(f"Provider is {provider}")
        self.log.info(f"Region is {region}")
        for i in range(0, self.input.param("num_columnar_instances", 1)):
            if instance_ids and i < len(instance_ids):
                populate_columnar_instance_obj(self.tenant, instance_ids[i])
            else:
                instance_config = (
                    self.columnar_utils.generate_instance_configuration(
                        name=self.prefix + "Columnar_{0}".format(
                            random.randint(1, 100000)),
                        provider = provider,
                        region=region,
                        nodes=self.num_nodes_in_columnar_instance,
                        instance_types={
                            "vcpus": self.instance_type[0],
                            "memory": self.instance_type[1]
                        },
                        token=self.pod.override_key,
                        image=self.columnar_image,
                        image_hash=self.columnar_image_hash))

                self.log.info("Deploying Columnar Instance {}".format(
                    instance_config["name"]))

                deploy_task = DeployColumnarInstance(
                    self.pod, self.tenant, instance_config["name"],
                    instance_config,
                    timeout=self.input.param("deploy_timeout", 7200),
                    retries=self.input.param("deploy_retries", 2))
                self.task_manager.add_new_task(deploy_task)
                tasks.append(deploy_task)

        # Record every ID before asserting, so that none is leaked
        for task in tasks:
            self.task_manager.get_task_result(task)
            if not task.instance_id:
                continue
            # A failed instance is only kept for deletion, never for reuse.
            # Else, so that columnar cluster isn't deployed for current test in
            # case previous test failed in setup after deploying a cluster.
            key = "instance_id" if task.result else "failed_instance_id"
            if self.capella.get(key):
                self.capella[key] += f",{task.instance_id}"
            else:
                self.capella[key] = task.instance_id

        for task in tasks:
            self.assertTrue(task.result, "Cluster deployment failed!")
            populate_columnar_instance_obj(self.tenant, task.instance_id,
                                           task.name, instance_config)

        # Adding db user to each instance.
        for instance in self.tenant.columnar_instances:
            self.cluster_util.print_cluster_stats(instance)

        if self.skip_redeploy:
            self.capella["instance_id"] = ",".join([
                instance.instance_id for instance in
                self.tenant.columnar_instances])

        self.cluster_util = ClusterUtils(self.task_manager)
        self.bucket_util = BucketUtils(self.cluster_util, self.task)

        # Setting global_vars for future reference
        global_vars.cluster_util = self.cluster_util
        global_vars.bucket_util = self.bucket_util

    def has_test_failed(self):
        if hasattr(self._outcome, 'errors'):
            result = self.defaultTestResult()
            self._feedErrorsToResult(result, self._outcome.errors)
        else:
            result = self._outcome.result
        ok = all(test != self for test, text in result.errors + result.failures)
        if ok:
            return False
        else:
            self.log.info('Errors/failures seen during test execution of {}. Errors {} and Failures {}'.format(
                self._testMethodName,
                result.errors,
                result.failures))
            return True

    def collect_logs(self):
        log_links = []
        for instance in self.tenant.columnar_instances + self.tenant.clusters:
            current_date_time = datetime.now(timezone.utc)
            formatted_date_time = current_date_time.strftime("%Y-%m-%d_%H:%M:%S")
            log_id = self._testMethodName + '_' + str(formatted_date_time)
            # internal error for call with ticket id
            if isinstance(instance, cluster_utils.cluster_ready_functions.CBCluster):
                CapellaUtils.trigger_log_collection(self.pod, self.tenant, instance.id, "")
                tasks = CapellaUtils.check_logs_collect_status(self.pod, self.tenant, instance.id)
            else:
                CapellaUtils.trigger_log_collection(self.pod, self.tenant, instance.cluster_id, "")
                tasks = CapellaUtils.check_logs_collect_status(self.pod, self.tenant, instance.cluster_id)
            for key in tasks['perNode']:
                log_links.append(tasks['perNode'][key]['url'])

        self.log.info("Logs collection timezone is UTC, Collect logs at:")
        for link in log_links:
            self.log.info(link)

    def _teardown_if_not_run(self):
        if self._cloud_teardown_ran:
            return
        self.log.warning("Cloud teardown did not run, running it now")
        try:
            ColumnarBaseTest.tearDown(self)
        except Exception as e:
            self.log.error("Cloud teardown failed: {}".format(e))

    def tearDown(self):
        self._cloud_teardown_ran = True
        # addCleanup(self.fail) failures are only reported after tearDown
        test_failed = self.has_test_failed() or any(
            cleanup[0] == self.fail for cleanup in self._cleanups)
        if test_failed:
            try:
                self.collect_logs()
            except Exception as e:
                # Must not stop the cleanup below
                self.log.error("Log collection failed: {}".format(e))

        self.shutdown_task_manager()

        for tenant in self.tenants:
            for instance in tenant.columnar_instances:
                if instance.sdk_client_pool:
                    instance.sdk_client_pool.shutdown()

            for cluster in tenant.clusters:
                if cluster.sdk_client_pool:
                    cluster.sdk_client_pool.shutdown()

        if self.skip_teardown_cleanup:
            return

        delete_instance_threads = list()
        wait_for_instance_delete_threads = list()

        delete_instance_results = list()
        wait_for_instance_delete_results = list()

        def delete_instance(tenant, project_id, instance, result):
            self.log.info(f"Attempt deleting instance: {instance.instance_id}")
            if not self.columnar_utils.delete_instance(
                    self.pod, tenant, project_id, instance):
                result.append(f"Deleting Columnar Instance - {instance.name}, "
                              f"Instance ID - {instance.instance_id} failed")

        def wait_for_instance_deletion(tenant, project_id, instance, results):
            result = self.columnar_utils.wait_for_instance_to_be_destroyed(
                self.pod, tenant, project_id, instance)
            if not result:
                results.append(f"Columnar Instance {instance.instance_id} "
                               "failed to be deleted")
            else:
                self.log.info(f"Columnar Instance {instance.name} "
                              f"successfully deleted")

        def delete_cloud_infra():
            # Add instances which a failed setUp never added to the tenant
            tenant = self.tenants[0]
            known = [i.instance_id for i in tenant.columnar_instances]
            instance_ids = "{0},{1}".format(
                self.capella.get("instance_id") or "",
                self.capella.get("failed_instance_id") or "")
            for instance_id in instance_ids.split(","):
                if instance_id and instance_id not in known:
                    tenant.columnar_instances.append(ColumnarInstance(
                        tenant.id, tenant.project_id,
                        instance_id=instance_id))
            for tenant in self.tenants:
                for instance in tenant.columnar_instances:
                    delete_instance_threads.append(Thread(
                        target=delete_instance,
                        name="delete_instance_thread",
                        args=(tenant, instance.project_id, instance,
                              delete_instance_results,)
                    ))
                    wait_for_instance_delete_threads.append(Thread(
                        target=wait_for_instance_deletion,
                        name="waiter_thread",
                        args=(tenant, instance.project_id, instance,
                              wait_for_instance_delete_results,)
                    ))

            # Raised at the end, so that the rest of the teardown still runs
            error = None
            self.start_threads(delete_instance_threads)
            if delete_instance_results:
                error = ("Following Columnar Instance deletion APIs "
                         f"failed - {delete_instance_results}")
            else:
                self.start_threads(wait_for_instance_delete_threads)
                if wait_for_instance_delete_results:
                    error = (f"Failure while waiting for Columnar Instance "
                             f"to be deleted - {wait_for_instance_delete_results}")

            # So that the capella cluster get's destroyed in
            # ProvisionedBaseTestCase teardown
            self.capella["clusters"] = None

            # On Prod env don't delete project, as the project is used
            # across pipeline.
            if "cloud.couchbase.com" not in self.pod.url_public:
                self.capella["project"] = None
            super(ColumnarBaseTest, self).tearDown()

            for tenant in self.tenants:
                CapellaUtils.revoke_access_secret_key(
                    self.pod, tenant, tenant.api_key_id)

            if error:
                raise Exception(error)

        if self.skip_redeploy:
            # With stop-on-failure a failed test is the last one to run
            if (TestInputSingleton.input.test_params["case_number"] ==
                    TestInputSingleton.input.test_params["no_of_test_identified"]
                    or (test_failed
                        and self.input.param("stop-on-failure", False))):
                delete_cloud_infra()
                # This is required to delete project in
                # dedicatedbasetestcase.py teardown method.
                self.skip_redeploy = False
            else:
                for tenant in self.tenants:
                    CapellaUtils.revoke_access_secret_key(
                        self.pod, tenant, tenant.api_key_id)
        else:
            self.capella["project"] = ""
            try:
                delete_cloud_infra()
            finally:
                # The next test must not reuse an instance being deleted
                self.capella["instance_id"] = ""
                self.capella["failed_instance_id"] = ""

    def start_threads(self, thread_list, async_run=False):
        for thread in thread_list:
            thread.start()
        if not async_run:
            for thread in thread_list:
                thread.join()

    @staticmethod
    def init_sdk_pool_object(instance, num_clients=1,
                             username="Administrator", password="password"):
        """
        Overriding the method from CouchbaseBaseTest class
        :return:
        """
        instance.sdk_client_pool = SDKClientPool()
        instance.sdk_client_pool.create_cluster_clients(
            cluster=instance, servers=[instance.master],
            req_clients=num_clients, username=username, password=password)


class ClusterSetup(ColumnarBaseTest):
    def setUp(self):
        self.log_setup_status("ClusterSetup", "started", "setup")
        super(ClusterSetup, self).setUp()

        self.log_setup_status("ClusterSetup", "complete", "setup")

    def tearDown(self):
        super(ClusterSetup, self).tearDown()
