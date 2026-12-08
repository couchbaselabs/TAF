"""
Created on 4-April-2024

@author: umang.agrawal@couchbase.com
"""
from cbas.cbas_base_EA import CBASBaseTest
from couchbase_utils.cbas_utils.cbas_utils_columnar import CbasUtil as columnarCBASUtil
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader

import os
import json
import time

class ColumnarOnPremBase(CBASBaseTest):

    def _init_node_paths(self, server):
        """
        The first data path change on a fresh analytics node restarts
        ns_server, and can get a 503 although the change is saved.
        Retry on 503 and return the last result to the caller.
        """
        max_attempts = 6
        for attempt in range(1, max_attempts + 1):
            start = time.time()
            status, content = super(
                ColumnarOnPremBase, self)._init_node_paths(server)
            if status:
                break
            self.log.warning(
                f"{server.ip}: node init failed after "
                f"{time.time() - start:.1f}s "
                f"(attempt {attempt}/{max_attempts}): {content}")
            if "temporarily unavailable" not in str(content).lower():
                self.log.error(f"{server.ip}: not a 503, not retrying")
                break
            if attempt == max_attempts:
                self.log.error(
                    f"{server.ip}: still 503 after {max_attempts} attempts")
                break
            self.sleep(10, "Wait for ns_server before retrying node init")
        return status, content

    def setUp(self):
        super(ColumnarOnPremBase, self).setUp()
        self.use_sdk_for_cbas = self.input.param("use_sdk_for_cbas", False)

        self.aws_region = self.input.param("aws_region", "us-west-1")
        self.s3_source_bucket = self.input.param("s3_source_bucket", "columnar-functional-sanity-test-data")
        # renaming from columnar_cbas_utils to cbas_util - Consistent with ColumnarBaseTest (Cloud)
        self.cbas_util = columnarCBASUtil(
            self.task, self.use_sdk_for_cbas)
        self.columnar_cbas_utils = self.cbas_util

        for cluster in self.cb_clusters.values():
            cluster.srv = None
            if hasattr(cluster, "cbas_cc_node"):
                self.analytics_cluster = cluster
                self.columnar_cluster = cluster
            else:
                self.remote_cluster = cluster

    def tearDown(self):
        super(ColumnarOnPremBase, self).tearDown()

    def load_remote_collections(self, cluster, buckets=None,
                                create_start_index=None, create_end_index=None,
                                read_start_index=None, read_end_index=None,
                                update_start_index=None, update_end_index=None,
                                delete_start_index=None, delete_end_index=None,
                                expiry_start_index=None, expiry_end_index=None,
                                create_percent=100, read_percent=0, update_percent=0,
                                delete_percent=0, expiry_percent=0,
                                wait_for_completion=True,
                                template="Hotel",
                                process_concurrency=1,
                                base_vectors_file_path=None):
        buckets = buckets or cluster.buckets
        thread_count = 0
        for bucket in buckets:
            for scope in bucket.scopes.keys():
                if scope == "_system":
                    continue
                for collection in bucket.scopes[scope].collections.keys():
                    thread_count += 1
        per_coll_ops = self.input.param("ops_rate", 20000)//thread_count
        range_deltas = [
            end - start
            for percent, start, end in (
                (create_percent, create_start_index, create_end_index),
                (read_percent, read_start_index, read_end_index),
                (update_percent, update_start_index, update_end_index),
                (delete_percent, delete_start_index, delete_end_index),
                (expiry_percent, expiry_start_index, expiry_end_index))
            if percent > 0 and start is not None and end is not None]
        if range_deltas:
            per_coll_ops = min(per_coll_ops, sum(range_deltas))

        tasks = list()

        for bucket in buckets:
            pattern = [create_percent, read_percent, update_percent, delete_percent, expiry_percent]
            for scope in bucket.scopes.keys():
                for i, collection in enumerate(bucket.scopes[scope].collections.keys()):
                    valType = template
                    if scope == "_system":
                        continue
                    loader = SiriusCouchbaseLoader(
                        server_ip=cluster.master.ip, server_port=cluster.master.port,
                        username="Administrator", password="password",
                        bucket=bucket,
                        scope_name=scope, collection_name=collection,
                        key_prefix="test_docs-", key_size=20, doc_size=256,
                        key_type="SimpleKey", value_type=valType,
                        create_percent=pattern[0], read_percent=pattern[1], update_percent=pattern[2],
                        delete_percent=pattern[3], expiry_percent=pattern[4],
                        create_start_index=create_start_index, create_end_index=create_end_index,
                        read_start_index=read_start_index, read_end_index=read_end_index,
                        update_start_index=update_start_index, update_end_index=update_end_index,
                        delete_start_index=delete_start_index, delete_end_index=delete_end_index,
                        expiry_start_index=expiry_start_index, expiry_end_index=expiry_end_index,
                        process_concurrency=process_concurrency, task_identifier="", ops=per_coll_ops,
                        suppress_error_table=False,
                        track_failures=True,
                        mutate=0,
                        elastic=False, model=self.model, mockVector=self.mockVector, dim=self.dim, base64=self.base64,
                        base_vectors_file_path=base_vectors_file_path)
                    loader.create_doc_load_task()
                    self.task_manager.add_new_task(loader)
                    tasks.append(loader)
        if wait_for_completion:
            self.wait_for_completion(tasks)
        return tasks

    def wait_for_completion(self, tasks):
        # NOTE: create_end_index/delete_end_index are None whenever that op
        # wasn't the one requested (e.g. a delete-only mutation leaves
        # create_end_index=None) - a plain equality/subtraction against None
        # would either misfire or crash, so every branch below is gated on
        # the corresponding *_percent actually being set for this loader.
        for loader in tasks:
            loader.result = self.task_manager.get_task_result(loader)
            collection = loader.bucket.scopes[loader.scope].collections[
                loader.collection]
            is_create_load = (loader.create_percent > 0
                              and loader.create_end_index is not None)
            is_delete_load = (loader.delete_percent > 0
                              and loader.delete_end_index is not None)

            if is_create_load and loader.fail_count == loader.create_end_index:
                self.fail("Doc loading failed for {0}.{1}.{2}"
                            .format(loader.bucket.name,
                                    loader.scope,
                                    loader.collection))
            elif loader.fail_count > 0:
                self.log.error(
                    "{0} Docs failed to load "
                    "for {1}.{2}.{3}"
                    .format(loader.fail_count,
                            loader.bucket.name, loader.scope,
                            loader.collection))
                if is_create_load:
                    collection.num_items = (
                            loader.create_end_index - loader.fail_count)
                elif is_delete_load:
                    deleted = (loader.delete_end_index -
                              loader.delete_start_index - loader.fail_count)
                    collection.num_items -= deleted
                # else: upsert/read-only loads don't change the doc count,
                # partial failures included - nothing to adjust.
            elif is_create_load:
                collection.num_items = loader.create_end_index
            elif is_delete_load:
                collection.num_items -= (
                        loader.delete_end_index - loader.delete_start_index)
            # else: upsert/read-only load - doc count is unchanged.

    """
    This method populates the columnar spec that will be used create 
    columnar entities.
    :param columnar_spec <dict> columnar specs
    :param remote_cluster <obj> remote cluster object.
    :param external_collection_file_formats <list> List of external 
    collection file formats. Accepted values are json, csv, tsv, parquet and avro.
    :param external_dbs <list> List of external databases from where the 
    data has to be ingested. Accepted values are MONGODB, MYSQLDB, POSTGRESQL.
    :param kafka_topics <dict> Should be in below format
    kafka_topics = {
            "confluent": {"MONGODB": [], "POSTGRESQL": [], "MYSQLDB": []},
            "aws_kafka": {"MONGODB": [], "POSTGRESQL": [], "MYSQLDB": []}
        }
    """
    def populate_columnar_infra_spec(
            self, columnar_spec, remote_cluster=None,
            external_collection_file_formats=[], path_on_external_container="",
            aws_kafka_cluster_details=[], confluent_kafka_cluster_details=[],
            external_dbs=[], kafka_topics={},
            aws_kafka_schema_registry_details=[],
            confluent_kafka_schema_registry_details=[]):

        # Updating Database spec
        columnar_spec["database"]["no_of_databases"] = self.input.param(
            "num_db", 1)

        # Updating Dataverse/Scope spec
        columnar_spec["dataverse"]["no_of_dataverses"] = self.input.param(
            "num_dv", 1)

        # Updating Remote Links Spec
        columnar_spec["remote_link"][
            "no_of_remote_links"] = self.input.param("num_remote_links", 0)
        if columnar_spec["remote_link"]["no_of_remote_links"] and remote_cluster:
            status, content = remote_cluster.rest.security.get_trusted_root_certificates()
            if status:
                certificate = content[0]["pem"]
            else:
                self.fail("Failed to get cluster certificate")

            columnar_spec["remote_link"]["properties"] = [{
                "type": "couchbase",
                "hostname": remote_cluster.master.ip,
                "username": remote_cluster.master.rest_username,
                "password": remote_cluster.master.rest_password,
                "encryption": "full",
                "certificate": certificate}]

        # Updating External Links Spec
        columnar_spec["external_link"][
            "no_of_external_links"] = self.input.param("num_external_links", 0)
        if columnar_spec["external_link"]["no_of_external_links"]:
            if self.input.param("external_link_source", "s3") == "azureblob":
                columnar_spec["external_link"]["properties"] = [{
                    "type": "azureblob",
                    "region": self.aws_region,
                    "accountName": self.aws_access_key,
                    "accountKey": self.aws_secret_key,
                    "endpoint": self.aws_endpoint
                }]
            elif self.input.param("external_link_source", "s3") == "gcs":
                try:
                    # gcs_certificate variable should be set in jenkins to use here
                    self.log.info("Fetching certificate file path from the env: gcp_access_file")
                    gcs_certificate = os.getenv('gcp_access_file')
                    with open(gcs_certificate, 'r') as file:
                        # Load JSON data from file
                        data = json.load(file)
                    columnar_spec["external_link"]["properties"] = [{
                        "type": "gcs",
                        "jsonCredentials": data
                    }]
                except Exception as err:
                    raise err
            else:
                columnar_spec["external_link"]["properties"] = [{
                    "type": "s3",
                    "region": self.aws_region,
                    "accessKeyId": self.aws_access_key,
                    "secretAccessKey": self.aws_secret_key,
                    "sessionToken": self.aws_session_token,
                    "serviceEndpoint": self.aws_endpoint
                }]
                if getattr(self, "storage_provider", None) in ["oci", "netapp"]:
                    columnar_spec["external_link"]["properties"][0][
                        "checksumBehavior"] = "when_required"
                    columnar_spec["external_link"]["properties"][0][
                        "pathStyleAddressing"] = True

        # Updating Kafka Links Spec
        columnar_spec["kafka_link"]["no_of_kafka_links"] = self.input.param(
            "num_kafka_links", 0)

        if columnar_spec["kafka_link"]["no_of_kafka_links"]:

            if aws_kafka_cluster_details:
                columnar_spec["kafka_link"]["vendors"].append("aws_kafka")
                columnar_spec["kafka_link"]["kafka_cluster_details"][
                    "aws_kafka"].extend(aws_kafka_cluster_details)
                columnar_spec["kafka_link"]["schema_registry_details"][
                    "aws_kafka"].extend(aws_kafka_schema_registry_details)

            if confluent_kafka_cluster_details:
                columnar_spec["kafka_link"]["vendors"].append("confluent")
                columnar_spec["kafka_link"]["kafka_cluster_details"][
                    "confluent"].extend(confluent_kafka_cluster_details)
                columnar_spec["kafka_link"]["schema_registry_details"][
                    "confluent"].extend(
                    confluent_kafka_schema_registry_details)

        # Updating Remote Dataset Spec
        columnar_spec["remote_dataset"][
            "num_of_remote_datasets"] = self.input.param(
            "num_remote_collections", 0)
        columnar_spec["remote_dataset"]["storage_format"] = "column"

        # Updating External Datasets Spec
        columnar_spec["external_dataset"][
            "num_of_external_datasets"] = self.input.param(
            "num_external_collections", 0)
        columnar_spec["external_dataset"]["external_dataset_properties"] = []
        for file_format in external_collection_file_formats:
            prop = {
                "external_container_name": self.s3_source_bucket,
                "region": self.aws_region,
                "path_on_external_container": path_on_external_container
            }

            if file_format == "json":
                prop.update({
                    "file_format": "json",
                    "include": ["*.json"],
                    "exclude": None,
                    "object_construction_def": None,
                    "redact_warning": None,
                    "header": None,
                    "null_string": None,
                    "parse_json_string": 0,
                    "convert_decimal_to_double": 0,
                    "timezone": ""
                })
            elif file_format == "parquet":
                prop.update({
                    "file_format": "parquet",
                    "include": ["*.parquet"],
                    "exclude": None,
                    "object_construction_def": None,
                    "redact_warning": None,
                    "header": None,
                    "null_string": None,
                    "parse_json_string": 1,
                    "convert_decimal_to_double": 1,
                    "timezone": "GMT"
                })
            elif file_format == "avro":
                prop.update({
                    "file_format": "avro",
                    "include": ["*.avro"],
                    "exclude": None,
                    "object_construction_def": None,
                    "redact_warning": None,
                    "header": None,
                    "null_string": None,
                    "parse_json_string": 0,
                    "convert_decimal_to_double": 0,
                    "timezone": ""
                })
            elif file_format == "csv":
                prop.update({
                    "file_format": "csv",
                    "include": ["*.csv"],
                    "exclude": None,
                    "object_construction_def": (
                        "id string,product_name string,product_link string,"
                        "product_features string,product_specs string,"
                        "product_image_links string,product_reviews string,"
                        "product_category string, price double,avg_rating "
                        "double,num_sold int,upload_date string,weight "
                        "double,quantity int,seller_name string,"
                        "seller_location string,seller_verified boolean,"
                        "template_name string,mutated int,padding string"),
                    "redact_warning": False,
                    "header": True,
                    "null_string": None,
                    "parse_json_string": 0,
                    "convert_decimal_to_double": 0,
                    "timezone": ""
                })
            elif file_format == "tsv":
                prop.update({
                    "file_format": "tsv",
                    "include": ["*.tsv"],
                    "exclude": None,
                    "object_construction_def": (
                        "id string,product_name string,product_link string,"
                        "product_features string,product_specs string,"
                        "product_image_links string,product_reviews string,"
                        "product_category string, price double,avg_rating "
                        "double,num_sold int,upload_date string,weight "
                        "double,quantity int,seller_name string,"
                        "seller_location string,seller_verified boolean,"
                        "template_name string,mutated int,padding string"),
                    "redact_warning": False,
                    "header": True,
                    "null_string": None,
                    "parse_json_string": 0,
                    "convert_decimal_to_double": 0,
                    "timezone": ""
                })
            columnar_spec["external_dataset"][
                "external_dataset_properties"].append(prop)

        # This defines number of standalone collections created for
        # inser/upsert/delete and copy from s3
        # Update Standalone Collection Spec
        columnar_spec["standalone_dataset"][
            "num_of_standalone_coll"] = self.input.param(
            "num_standalone_collections", 0)
        columnar_spec["standalone_dataset"]["storage_format"] = "column"

        # Update Kafka Datasets Spec here.
        columnar_spec["kafka_dataset"][
            "num_of_ds_on_external_db"] = self.input.param(
            "num_kafka_collections", 0)
        if columnar_spec["kafka_dataset"]["num_of_ds_on_external_db"] > 0:
            columnar_spec["kafka_dataset"]["storage_format"] = "column"
            columnar_spec["kafka_dataset"]["data_source"] = external_dbs
            columnar_spec["kafka_dataset"]["kafka_topics"] = kafka_topics

        # Update Synonym Spec here
        columnar_spec["synonym"]["no_of_synonyms"] = self.input.param(
            "num_synonyms", 0)

        # Update Index Spec here
        columnar_spec["index"]["no_of_indexes"] = self.input.param(
            "num_indexes", 0)
        if columnar_spec["index"]["no_of_indexes"] > 0:
            columnar_spec["index"]["indexed_fields"] = [
                "id:string", "id:string-product_name:string"]
        columnar_spec["file_format"] = self.input.param("file_format", "json")
        return columnar_spec

    def _service_request(self, statement, client=None, **kwargs):
        """
        POST a statement to /api/v1/request and return (envelope, response).

        submit_service_request parses the body only on a 2xx, so an error
        envelope reaches the caller as raw text and .get() on it raises.
        This parses the body either way, which is the same discipline
        execute_statement_on_cbas_util already applies on the
        /analytics/service path.

        The response object is returned alongside for callers that must
        assert the wire HTTP status - 400 vs 401 vs 403 - which the envelope
        itself does not carry.

        :param statement: SQL++ statement to execute
        :param client: AnalyticsRestAPI to use instead of self.analytics_api
        :param kwargs: Passed through to submit_service_request
        :return: tuple (parsed response envelope, requests response object)
        """
        api_client = client or self.analytics_api
        _, content, response_obj = api_client.submit_service_request(
            statement, **kwargs)
        if isinstance(content, (str, bytes)):
            try:
                content = json.loads(content)
            except ValueError:
                content = {}
        return content, response_obj

    def _analytics_request(self, statement, client=None, **kwargs):
        """
        POST a statement to /api/v1/request and return the full response dict.

        :param statement: SQL++ statement to execute
        :param client: AnalyticsRestAPI to use instead of self.analytics_api
        :param kwargs: Passed through to submit_service_request
        :return: the full response envelope
        """
        kwargs.setdefault("format", None)
        kwargs.setdefault("pretty", None)
        return self._service_request(statement, client=client, **kwargs)[0]

    @staticmethod
    def _cached_plan(content):
        """
        Read the top-level `cachedPlan` flag from a /api/v1/request envelope.

        :param content: response envelope
        :return: True or False when the field is present, None when it is absent
        """
        cp = content.get("cachedPlan") if isinstance(content, dict) else None
        if isinstance(cp, str):
            return cp.strip().lower() == "true"
        return cp

    def _run_with_cache_flag(self, statement, **kwargs):
        """
        Run a statement and return its cachedPlan flag with the results.

        :param statement: SQL++ statement to execute
        :param kwargs: Passed through to _analytics_request
        :return: tuple (cachedPlan, results, status)
        """
        content = self._analytics_request(statement, **kwargs)
        return (self._cached_plan(content), content.get("results"),
                content.get("status"))

    @staticmethod
    def _norm(results):
        """
        Normalise a result set for order-insensitive comparison.

        :param results: list of result rows
        :return: sorted list of canonical JSON strings
        """
        return sorted(json.dumps(r, sort_keys=True) for r in (results or []))
