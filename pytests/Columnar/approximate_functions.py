"""
Approximate functions (approx_count_distinct_theta, approx_percentile,
array_approx_percentile) - Enterprise Analytics on-prem tests.

Cluster: 1 Couchbase Server KV node (first in the ini) + 3 analytics (OI)
nodes. One test builds every collection the test plan needs:

  hotel_small         200 docs, standalone (Columnar hotel template)
  hotel_large         1M docs, KV bucket loaded with DocLoader (Sirius),
                      remote collection over a Couchbase link
  hotel_remote        200 docs, KV bucket loaded with DocLoader,
                      remote collection (scenario 8)
  hotel_external_s3   200 docs, external collection over S3 files that are
                      written with COPY TO from hotel_small (scenario 8)
  person_mixed        2000 docs, standalone, heterogeneous template
  empty_c             0 docs
  special_vals        39 docs, INF / -INF / NaN groups plus a control
  width_vals          11 docs, integer widths, double and tricky strings
"""
import json
import math
import time
from bisect import bisect_left, bisect_right
from fractions import Fraction

from BucketLib.bucket import Bucket
from cbas_utils.cbas_utils_columnar import CbasUtil as ColumnarCbasUtil
from Columnar.onprem.columnar_onprem_base import ColumnarOnPremBase
from Jython_tasks.java_loader_tasks import SiriusCouchbaseLoader
from cb_server_rest_util.analytics.analytics_api import AnalyticsRestAPI
from security_utils.x509main import x509main
from TestInput import TestInputSingleton


class ApproximateFunctions(ColumnarOnPremBase):
    DV = "Default"
    DB = "Default"
    REMOTE_LINK = "approx_remote_link"
    S3_LINK = "approx_s3_link"
    LARGE_KV = "hotel_large_kv"
    REMOTE_KV = "hotel_remote_kv"
    S3_PATH = "approx_hotel_external"

    def _base_setup(self):
        """Base setUp without its unconditional cleanup_cbas(), which would
        drop the collections built by setup_collections()."""
        if not TestInputSingleton.input.param("skip_cbas_cleanup", True):
            super(ApproximateFunctions, self).setUp()
            return
        original = ColumnarCbasUtil.cleanup_cbas
        ColumnarCbasUtil.cleanup_cbas = lambda *args, **kwargs: True
        try:
            super(ApproximateFunctions, self).setUp()
        finally:
            ColumnarCbasUtil.cleanup_cbas = original

    def setUp(self):
        self._base_setup()
        self.small_docs = self.input.param("small_docs", 200)
        self.large_docs = self.input.param("large_docs", 1000000)
        self.remote_docs = self.input.param("remote_docs", 200)
        self.person_docs = self.input.param("person_docs", 2000)
        self.load_workers = self.input.param("load_workers", 32)
        self.load_timeout = self.input.param("load_timeout", 7200)
        self.large_bucket_ram = self.input.param("large_bucket_ram", 1024)
        self.setup_collections()
        self.log_setup_status(self.__class__.__name__, "Finished",
                              stage=self.setUp.__name__)

    def tearDown(self):
        self.log_setup_status(self.__class__.__name__, "Started",
                              stage=self.tearDown.__name__)
        super(ApproximateFunctions, self).tearDown()
        self.log_setup_status(self.__class__.__name__,
                              "Finished", stage="Teardown")

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------
    def _run(self, statement, what):
        status, _, errors, _, _, _ = \
            self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, statement,
                timeout=self.load_timeout,
                analytics_timeout=self.load_timeout)
        if status != "success":
            self.fail("{0} failed: {1}".format(what, errors))

    def _count(self, name):
        return self.cbas_util.get_num_items_in_cbas_dataset(
            self.columnar_cluster, name)

    def _create_collection(self, name, primary_key=None):
        if not self.cbas_util.create_standalone_collection(
                self.columnar_cluster, name, dataverse_name=self.DV,
                database_name=self.DB, primary_key=primary_key or {}):
            self.fail("Failed to create collection {0}".format(name))

    def _check_count(self, name, expected):
        actual = self._count(name)
        self.assertEqual(actual, expected,
                         "Doc count mismatch in {0}".format(name))
        self.log.info("{0}: {1} docs".format(name, actual))

    # ------------------------------------------------------------------
    # standalone collections
    # ------------------------------------------------------------------
    def create_hotel_small(self):
        self._create_collection("hotel_small")
        if not self.cbas_util.load_doc_to_standalone_collection(
                self.columnar_cluster, "hotel_small", self.DV, self.DB,
                no_of_docs=self.small_docs, document_size=256):
            self.fail("Failed to load hotel_small")
        self._check_count("hotel_small", self.small_docs)

    def create_person_mixed(self):
        self._create_collection("person_mixed", primary_key={"id": "string"})
        if not self.cbas_util.load_doc_to_standalone_collection(
                self.columnar_cluster, "person_mixed", self.DV, self.DB,
                no_of_docs=self.person_docs, max_concurrent_batches=1,
                doc_template="heterogeneous",
                doc_template_params={"heterogeneity": 1}):
            self.fail("Failed to load person_mixed")
        self._check_count("person_mixed", self.person_docs)

    def create_empty_c(self):
        self._create_collection("empty_c")
        self._check_count("empty_c", 0)

    def create_special_vals(self):
        """Groups a, b, c get one bad value each; d is the control."""
        docs = []
        for g, bad in (("a", 'double("INF")'), ("b", 'double("-INF")'),
                       ("c", 'double("NaN")'), ("d", None)):
            for v in range(1, 10):
                docs.append('{{"g": "{0}", "v": {1}.0}}'.format(g, v))
            if bad:
                docs.append('{{"g": "{0}", "v": {1}}}'.format(g, bad))
        self._create_collection("special_vals")
        self._run("INSERT INTO {0}.{1}.special_vals ([{2}]);".format(
            self.DB, self.DV, ", ".join(docs)), "Insert special_vals")
        self._check_count("special_vals", len(docs))

    def create_width_vals(self):
        """Four integer widths, one double, six strings."""
        docs = [
            '{"kind": "int", "v": tinyint(1)}',
            '{"kind": "int", "v": smallint(1)}',
            '{"kind": "int", "v": int(1)}',
            '{"kind": "int", "v": bigint(1)}',
            '{"kind": "double", "v": double(1.0)}']
        for s in ("a", "A", "", "é", "é", "\U0001F600"):
            docs.append('{{"kind": "str", "v": "{0}"}}'.format(s))
        self._create_collection("width_vals")
        self._run("INSERT INTO {0}.{1}.width_vals ([{2}]);".format(
            self.DB, self.DV, ", ".join(docs)), "Insert width_vals")
        self._check_count("width_vals", len(docs))

    # ------------------------------------------------------------------
    # KV bucket + DocLoader + remote collections
    # ------------------------------------------------------------------
    def _create_kv_bucket(self, name, ram_quota):
        cluster = self.remote_cluster
        # A rebuild in a later test finds the bucket of an earlier one
        existing = next((b for b in cluster.buckets if b.name == name), None)
        if existing and not self.bucket_util.delete_bucket(cluster, existing):
            self.fail("Failed to delete existing KV bucket {0}".format(name))
        self.bucket_util.create_default_bucket(
            cluster, bucket_name=name, ram_quota=ram_quota, replica=0,
            storage=Bucket.StorageBackend.couchstore,
            flush_enabled=Bucket.FlushBucket.ENABLED)
        bucket = next((b for b in cluster.buckets if b.name == name), None)
        if bucket is None:
            self.fail("KV bucket {0} was not created".format(name))
        SiriusCouchbaseLoader.create_clients_in_pool(
            cluster.master, cluster.master.rest_username,
            cluster.master.rest_password, name, req_clients=1)
        return bucket

    def _load_kv_bucket(self, bucket, num_docs):
        self.log.info("DocLoader: {0} Hotel docs into {1}".format(
            num_docs, bucket.name))
        self.load_remote_collections(
            self.remote_cluster, buckets=[bucket], template="Hotel",
            create_start_index=0, create_end_index=num_docs,
            process_concurrency=self.load_workers)

    def _create_remote_link(self):
        kv = self.remote_cluster.master
        status, cert, _ = x509main(kv)._get_cluster_ca_cert()
        if not status:
            self.fail(
                "Could not fetch the CA certificate of {0}".format(kv.ip))
        link_props = {
            "name": self.REMOTE_LINK, "scope": self.DV, "type": "couchbase",
            "hostname": kv.ip, "username": kv.rest_username,
            "password": kv.rest_password, "encryption": "full",
            "certificate": json.loads(cert)["cert"]["pem"]}
        if not self.cbas_util.create_remote_link(
                self.columnar_cluster, link_props, create_if_not_exists=True):
            self.fail("Failed to create remote link")

    def create_remote_collections(self):
        large_bucket = self._create_kv_bucket(
            self.LARGE_KV, self.large_bucket_ram)
        remote_bucket = self._create_kv_bucket(self.REMOTE_KV, 256)
        self._load_kv_bucket(remote_bucket, self.remote_docs)
        self._load_kv_bucket(large_bucket, self.large_docs)

        self._create_remote_link()
        for name, bucket in (("hotel_large", self.LARGE_KV),
                             ("hotel_remote", self.REMOTE_KV)):
            if not self.cbas_util.create_remote_dataset(
                    self.columnar_cluster, dataset_name=name,
                    kv_entity=bucket, link_name=self.REMOTE_LINK,
                    dataverse_name=self.DV, database_name=self.DB,
                    if_not_exists=True):
                self.fail("Failed to create remote collection " + name)
        if not self.cbas_util.connect_link(
                self.columnar_cluster, link_name=self.REMOTE_LINK):
            self.fail("Failed to connect link " + self.REMOTE_LINK)
        for name, docs in (("hotel_remote", self.remote_docs),
                           ("hotel_large", self.large_docs)):
            if not self.cbas_util.wait_for_ingestion_complete(
                    self.columnar_cluster, name, docs,
                    timeout=self.load_timeout):
                self.fail("{0} did not ingest {1} docs".format(name, docs))
            self.log.info("{0}: {1} docs".format(name, docs))

    # ------------------------------------------------------------------
    # external S3 collection
    # ------------------------------------------------------------------
    def create_hotel_external_s3(self):
        """Write hotel_small to S3 with COPY TO, then read it back through an
        external collection."""
        # Not columnar_aws_bucket_name: that one is the cluster's own
        # storage bucket. Use a separate bucket, created once unless the
        # `external_s3_bucket` param names an existing one.
        bucket = self.input.param("external_s3_bucket", None)
        if not bucket:
            bucket = "approx-func-hotel-{0}".format(int(time.time()))
            if not self.columnar_s3_obj.create_bucket(
                    bucket, self.columnar_aws_region):
                self.fail("Failed to create S3 bucket " + bucket)
        self.log.info("External S3 bucket: " + bucket)
        link_props = {
            "name": self.S3_LINK, "type": "s3", "region": self.aws_region,
            "accessKeyId": self.aws_access_key,
            "secretAccessKey": self.aws_secret_key,
            "sessionToken": self.aws_session_token,
            "serviceEndpoint": self.aws_endpoint}
        if not self.cbas_util.create_external_link(
                self.columnar_cluster, link_props, create_if_not_exists=True):
            self.fail("Failed to create S3 link")
        if not self.cbas_util.copy_to_s3(
                self.columnar_cluster, collection_name="hotel_small",
                dataverse_name=self.DV, database_name=self.DB,
                destination_bucket=bucket,
                destination_link_name=self.S3_LINK, path=self.S3_PATH,
                file_format="json"):
            self.fail("COPY TO S3 failed")
        if not self.cbas_util.create_dataset_on_external_resource(
                self.columnar_cluster, "hotel_external_s3", bucket,
                self.S3_LINK, if_not_exists=True, dataverse_name=self.DV,
                database_name=self.DB,
                path_on_external_container=self.S3_PATH,
                file_format="json", include="*.json"):
            self.fail("Failed to create hotel_external_s3")
        self._check_count("hotel_external_s3", self.small_docs)

    # ------------------------------------------------------------------
    # collection provisioning: create only what is missing, never drop
    # a good collection. Datasets are dropped only by the final teardown
    # (tearDownEverything resets the cluster, see approximate_functions.conf).
    # ------------------------------------------------------------------
    def _row_count(self, name):
        """COUNT(*) of a collection, or None if it does not exist."""
        status, _, errors, results, _, _ = \
            self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster,
                "SELECT VALUE COUNT(*) FROM {0}.{1}.{2} x;".format(
                    self.DB, self.DV, name),
                timeout=self.load_timeout,
                analytics_timeout=self.load_timeout)
        self.log.info("{0}: status={1}, count={2}, errors={3}".format(
            name, status, results, errors))
        if status != "success" or not results:
            return None
        return results[0]

    def _drop(self, name):
        self.cbas_util.drop_dataset(
            self.columnar_cluster, "{0}.{1}.{2}".format(
                self.DB, self.DV, name), if_exists=True,
            timeout=self.load_timeout, analytics_timeout=self.load_timeout)

    def _provision(self, expected, loader):
        """expected: {collection name: row count}. Run loader only when any
        of them is missing or has a different row count."""
        if all(self._row_count(n) == c for n, c in expected.items()):
            self.log.info("Reusing {0}".format(", ".join(expected)))
            return
        for name in expected:
            self._drop(name)
        loader()

    def setup_collections(self):
        self._provision({"hotel_small": self.small_docs},
                        self.create_hotel_small)
        self._provision({"person_mixed": self.person_docs},
                        self.create_person_mixed)
        self._provision({"empty_c": 0}, self.create_empty_c)
        self._provision({"special_vals": 39}, self.create_special_vals)
        self._provision({"width_vals": 11}, self.create_width_vals)
        self._provision({"hotel_external_s3": self.small_docs},
                        self.create_hotel_external_s3)
        self._provision({"hotel_large": self.large_docs,
                         "hotel_remote": self.remote_docs},
                        self.create_remote_collections)

    # ------------------------------------------------------------------
    # query helpers
    # ------------------------------------------------------------------
    def _results(self, statement):
        status, _, errors, results, _, _ = \
            self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, statement,
                timeout=self.load_timeout,
                analytics_timeout=self.load_timeout)
        if status != "success":
            self.fail("Query failed [{0}]: {1}".format(statement, errors))
        return results

    # ------------------------------------------------------------------
    # test 2: theta input types
    # ------------------------------------------------------------------
    def test_theta_types_datetime(self):
        row = self._results(
            "SELECT approx_count_distinct_theta("
            "datetime_from_unix_time_in_ms(h.price * 1000)) AS dt_a, "
            "COUNT(DISTINCT datetime_from_unix_time_in_ms(h.price * 1000)) "
            "AS dt_e, "
            "approx_count_distinct_theta("
            "date_from_unix_time_in_days(h.price)) AS d_a, "
            "COUNT(DISTINCT date_from_unix_time_in_days(h.price)) AS d_e, "
            "approx_count_distinct_theta("
            "time_from_unix_time_in_ms(h.price * 1000)) AS t_a, "
            "COUNT(DISTINCT time_from_unix_time_in_ms(h.price * 1000)) "
            "AS t_e FROM hotel_small h;")[0]
        self.assertEqual(row["dt_a"], row["dt_e"], "datetime: {0}".format(row))
        self.assertEqual(row["d_a"], row["d_e"], "date: {0}".format(row))
        self.assertEqual(row["t_a"], row["t_e"], "time: {0}".format(row))

    def test_theta_types_mixed(self):
        mixed = ("CASE WHEN h.price % 3 = 0 THEN h.price / 7.0 "
                 "WHEN h.price % 3 = 1 THEN h.avg_rating "
                 "ELSE 'email to inquire about price' END")
        row = self._results(
            "SELECT approx_count_distinct_theta({0}) AS a, "
            "COUNT(DISTINCT {0}) AS e FROM hotel_small h;".format(mixed))[0]
        self.assertEqual(row["a"], row["e"], "mixed CASE: {0}".format(row))
        row = self._results(
            "SELECT approx_count_distinct_theta(p.age) AS a, "
            "COUNT(DISTINCT p.age) AS e FROM person_mixed p;")[0]
        self.assertEqual(row["a"], row["e"], "p.age: {0}".format(row))

    def test_theta_types_nested(self):
        row = self._results(
            "SELECT approx_count_distinct_theta(h.reviews) AS r_a, "
            "COUNT(DISTINCT h.reviews) AS r_e, "
            "approx_count_distinct_theta(h.public_likes) AS l_a, "
            "COUNT(DISTINCT h.public_likes) AS l_e FROM hotel_small h;")[0]
        self.assertEqual(row["r_a"], row["r_e"], "h.reviews: {0}".format(row))
        self.assertEqual(row["l_a"], row["l_e"],
                         "h.public_likes: {0}".format(row))
        row = self._results(
            "SELECT approx_count_distinct_theta(p.name) AS a, "
            "COUNT(DISTINCT p.name) AS e FROM person_mixed p;")[0]
        self.assertEqual(row["a"], row["e"], "p.name: {0}".format(row))

    # ------------------------------------------------------------------
    # test 1: theta basic (steps 1.1, 1.2, 1.5)
    # ------------------------------------------------------------------
    def test_theta_basic(self):
        theta = self._results(
            "SELECT VALUE approx_count_distinct_theta(h.name) "
            "FROM hotel_small h;")[0]
        exact = self._results(
            "SELECT VALUE COUNT(DISTINCT h.name) FROM hotel_small h;")[0]
        self.assertEqual(theta, exact, "theta != COUNT(DISTINCT) on h.name")
        self.assertGreater(exact, 0)
        # bigint: to_string of a bigint has no decimal point ("200"); a
        # double would give "200.0"
        theta_str = self._results(
            "SELECT VALUE to_string(approx_count_distinct_theta(h.name)) "
            "FROM hotel_small h;")[0]
        self.assertEqual(theta_str, str(exact),
                         "theta result is not a bigint: {0}".format(theta_str))

    # ------------------------------------------------------------------
    # test 1: theta with GROUP BY (steps 1.3 and 1.4)
    # ------------------------------------------------------------------
    def test_theta_group_by(self):
        approx = self._results(
            "SELECT h.`type`, approx_count_distinct_theta(h.city) AS c "
            "FROM hotel_small h GROUP BY h.`type` AS `type`;")
        exact = self._results(
            "SELECT h.`type`, COUNT(DISTINCT h.city) AS c "
            "FROM hotel_small h GROUP BY h.`type` AS `type`;")
        approx = {r["type"]: r["c"] for r in approx}
        exact = {r["type"]: r["c"] for r in exact}
        self.assertTrue(exact, "no groups returned")
        self.assertEqual(approx, exact,
                         "theta per group {0} != exact per group {1}".format(
                             approx, exact))

    # ------------------------------------------------------------------
    # tests 3 and 4: KLL (approx_percentile). Exact values are computed in
    # Python from the sorted prices: sorted[ceil(q * N) - 1].
    # ------------------------------------------------------------------
    def _sorted_prices(self):
        return self._results(
            "SELECT VALUE h.price FROM hotel_small h ORDER BY h.price;")

    @staticmethod
    def _exact(values, q):
        rank = math.ceil(Fraction(str(q)) * len(values))
        return values[max(rank - 1, 0)]

    def _approx(self, q, source="hotel_small h"):
        return self._results(
            "SELECT VALUE approx_percentile(h.price, {0}) FROM {1};".format(
                q, source))[0]

    def test_kll_basic(self):
        prices = self._sorted_prices()
        self.assertTrue(prices, "no prices returned")
        for q in (0.5, 0.9, 0.99):
            approx = self._approx(q)
            exact = self._exact(prices, q)
            self.assertEqual(approx, exact,
                             "q={0}: approx {1} != exact {2}".format(
                                 q, approx, exact))
        # double: to_string of a double has a decimal point ("5362.0")
        result = self._results(
            "SELECT VALUE to_string(approx_percentile(h.price, 0.5)) "
            "FROM hotel_small h;")[0]
        self.assertIn(".", result, "result is not a double: " + result)

    def test_kll_group_by(self):
        by_type = {}
        for row in self._results(
                "SELECT h.`type`, h.price FROM hotel_small h;"):
            by_type.setdefault(row["type"], []).append(row["price"])
        approx = {r["type"]: r["p"] for r in self._results(
            "SELECT h.`type`, approx_percentile(h.price, 0.99) AS p "
            "FROM hotel_small h GROUP BY h.`type` AS `type`;")}
        self.assertEqual(set(approx), set(by_type), "groups differ")
        for group, values in by_type.items():
            exact = self._exact(sorted(values), 0.99)
            self.assertEqual(approx[group], exact,
                             "group {0}: approx {1} != exact {2}".format(
                                 group, approx[group], exact))

    def test_kll_boundaries(self):
        prices = set(self._sorted_prices())
        row = self._results(
            "SELECT approx_percentile(h.price, 0) AS q0, "
            "approx_percentile(h.price, 0.25) AS q25, "
            "approx_percentile(h.price, 0.5) AS q50, "
            "approx_percentile(h.price, 0.75) AS q75, "
            "approx_percentile(h.price, 1) AS q1, "
            "MIN(h.price) AS mn, MAX(h.price) AS mx FROM hotel_small h;")[0]
        self.assertEqual(row["q0"], row["mn"], "q=0 != MIN: {0}".format(row))
        self.assertEqual(row["q1"], row["mx"], "q=1 != MAX: {0}".format(row))
        for key in ("q0", "q25", "q50", "q75", "q1"):
            self.assertIn(row[key], prices,
                          "{0} is not a value in the data: {1}".format(
                              key, row))

    def test_kll_median(self):
        prices = self._sorted_prices()
        for n in (9, 10):
            values = prices[:n]
            source = ("(SELECT h.price FROM hotel_small h ORDER BY h.price "
                      "LIMIT {0}) h".format(n))
            approx = self._approx(0.5, source)
            median = self._results(
                "SELECT VALUE MEDIAN(h.price) FROM {0};".format(source))[0]
            lower = self._exact(values, 0.5)
            self.assertEqual(approx, lower,
                             "N={0}: approx {1} != lower middle {2}".format(
                                 n, approx, lower))
            if n % 2:
                self.assertEqual(approx, median,
                                 "N={0}: approx != MEDIAN".format(n))
            else:
                upper = values[n // 2]
                self.assertEqual(median, (lower + upper) / 2.0,
                                 "N={0}: MEDIAN {1} != average of middles "
                                 "{2}, {3}".format(n, median, lower, upper))

    # ------------------------------------------------------------------
    # tests 5 to 7: query shapes (hotel_small)
    # ------------------------------------------------------------------
    def _groups(self):
        """{type: {"names": set of names, "prices": sorted prices}}"""
        groups = {}
        for row in self._results(
                "SELECT h.`type`, h.name, h.price FROM hotel_small h;"):
            group = groups.setdefault(
                row["type"], {"names": set(), "prices": []})
            group["names"].add(row["name"])
            group["prices"].append(row["price"])
        for group in groups.values():
            group["prices"].sort()
        return groups

    def test_having(self):
        groups = self._groups()
        expected_theta = {t for t, g in groups.items()
                          if len(g["names"]) >= 30}
        expected_p50 = {t for t, g in groups.items()
                        if self._exact(g["prices"], 0.5) > 5000}
        theta = {r["type"] for r in self._results(
            "SELECT h.`type` FROM hotel_small h GROUP BY h.`type` AS `type` "
            "HAVING approx_count_distinct_theta(h.name) >= 30;")}
        p50 = {r["type"] for r in self._results(
            "SELECT h.`type` FROM hotel_small h GROUP BY h.`type` AS `type` "
            "HAVING approx_percentile(h.price, 0.5) > 5000;")}
        self.assertEqual(theta, expected_theta, "theta HAVING groups differ")
        self.assertEqual(p50, expected_p50, "percentile HAVING groups differ")

    def test_subqueries(self):
        groups = self._groups()
        # FROM subquery with theta
        rows = self._results(
            "SELECT s.`type` FROM (SELECT h.`type` AS `type`, "
            "approx_count_distinct_theta(h.name) AS n FROM hotel_small h "
            "GROUP BY h.`type` AS `type`) s WHERE s.n > 10;")
        self.assertEqual({r["type"] for r in rows},
                         {t for t, g in groups.items() if len(
                             g["names"]) > 10},
                         "FROM subquery groups differ")
        # scalar subquery with percentile
        p50 = self._results(
            "SELECT VALUE (SELECT VALUE approx_percentile(h.price, 0.5) "
            "FROM hotel_small h)[0];")[0]
        exact = self._exact(self._sorted_prices(), 0.5)
        self.assertEqual(p50, exact,
                         "scalar p50 {0} != exact {1}".format(p50, exact))
        # scalar subquery with theta inside a grouped query
        total = len(set().union(*[g["names"] for g in groups.values()]))
        rows = self._results(
            "SELECT h.`type`, (SELECT VALUE approx_count_distinct_theta("
            "x.name) FROM hotel_small x)[0] AS total FROM hotel_small h "
            "GROUP BY h.`type` AS `type`;")
        self.assertEqual({r["type"] for r in rows}, set(groups))
        for row in rows:
            self.assertEqual(row["total"], total,
                             "group {0}: total {1} != {2}".format(
                                 row["type"], row["total"], total))

    def _compare_alone(self, aggs, group):
        """Each aggregate in `aggs` [(alias, expression)] must return the
        same value alone as inside one combined SELECT."""
        select = ", ".join("{0} AS {1}".format(e, a) for a, e in aggs)
        if group:
            combined = {r["type"]: r for r in self._results(
                "SELECT h.`type`, {0} FROM hotel_small h GROUP BY h.`type` "
                "AS `type`;".format(select))}
        else:
            combined = {None: self._results(
                "SELECT {0} FROM hotel_small h;".format(select))[0]}
        for alias, expr in aggs:
            if group:
                alone = {r["type"]: r["v"] for r in self._results(
                    "SELECT h.`type`, {0} AS v FROM hotel_small h GROUP BY "
                    "h.`type` AS `type`;".format(expr))}
            else:
                alone = {None: self._results(
                    "SELECT VALUE {0} FROM hotel_small h;".format(expr))[0]}
            for key, row in combined.items():
                self.assertEqual(
                    row[alias], alone[key],
                    "{0} group {1}: combined {2} != alone {3}".format(
                        alias, key, row[alias], alone[key]))
        for key, row in combined.items():
            self.assertGreaterEqual(row["p99"], row["p50"],
                                    "group {0}: p99 < p50".format(key))
        return combined

    def test_multiple_aggregates(self):
        common = [("c", "COUNT(*)"), ("s", "SUM(h.price)"),
                  ("p50", "approx_percentile(h.price, 0.5)"),
                  ("p99", "approx_percentile(h.price, 0.99)")]
        row = self._compare_alone(
            common + [("t", "approx_count_distinct_theta(h.`type`)")],
            False)[None]
        prices = self._sorted_prices()
        self.assertEqual(row["c"], len(prices), "COUNT is wrong")
        self.assertEqual(row["s"], sum(prices), "SUM is wrong")
        self._compare_alone(
            common + [("t", "approx_count_distinct_theta(h.name)")], True)

    # ------------------------------------------------------------------
    # tests 9 to 11: array_approx_percentile
    # ------------------------------------------------------------------
    RATINGS = "(SELECT VALUE r.rating.`value` FROM h.reviews r)"

    def _run_full(self, statement):
        """(status, metrics, errors, results, handle, warnings)"""
        return self.cbas_util.execute_statement_on_cbas_util(
            self.columnar_cluster, statement, timeout=self.load_timeout,
            analytics_timeout=self.load_timeout, warnings=10)

    def test_array_percentile_basic(self):
        for source in ("[5, 1, 9, 3, 7]", "{{5, 1, 9, 3, 7}}"):
            result = self._results(
                "SELECT VALUE array_approx_percentile({0}, 0.5);".format(
                    source))[0]
            self.assertEqual(result, 5, "{0}: {1}".format(source, result))
        text = self._results(
            "SELECT VALUE to_string(array_approx_percentile("
            "[5, 1, 9, 3, 7], 0.5));")[0]
        self.assertIn(".", text, "result is not a double: " + text)

        # one value per hotel, from that hotel's own review ratings
        ratings = {r["name"]: r["v"] for r in self._results(
            "SELECT h.name, {0} AS v FROM hotel_small h;".format(
                self.RATINGS))}
        approx = {r["name"]: r["v"] for r in self._results(
            "SELECT h.name, array_approx_percentile({0}, 0.5) AS v "
            "FROM hotel_small h;".format(self.RATINGS))}
        median = {r["name"]: r["v"] for r in self._results(
            "SELECT h.name, array_median({0}) AS v FROM hotel_small h;"
            .format(self.RATINGS))}
        for name, values in ratings.items():
            values = sorted(values)
            if not values:
                self.assertIsNone(approx[name], name + ": empty array")
                continue
            exact = self._exact(values, 0.5)
            self.assertEqual(approx[name], exact,
                             "{0}: {1} != exact {2}".format(
                                 name, approx[name], exact))
            if len(values) % 2:
                self.assertEqual(approx[name], median[name],
                                 name + ": odd length, != array_median")

        # over ARRAY_AGG equals the aggregate
        for q in (0.5, 0.9, 0.99):
            row = self._results(
                "SELECT array_approx_percentile(ARRAY_AGG(h.price), {0}) "
                "AS a, approx_percentile(h.price, {0}) AS b "
                "FROM hotel_small h;".format(q))[0]
            self.assertEqual(row["a"], row["b"], "q={0}: {1}".format(q, row))

        # empty input: same as the aggregate on an empty collection
        empty_array = self._results(
            "SELECT VALUE array_approx_percentile([], 0.5);")[0]
        empty_agg = self._results(
            "SELECT VALUE approx_percentile(x.v, 0.5) FROM empty_c x;")[0]
        self.assertIsNone(empty_array)
        self.assertEqual(empty_array, empty_agg)

    def test_array_percentile_query_shapes(self):
        expected = {t: self._exact(g["prices"], 0.99)
                    for t, g in self._groups().items()}
        grouped = ("SELECT h.`type`, array_approx_percentile("
                   "ARRAY_AGG(h.price), 0.99) AS p FROM hotel_small h "
                   "GROUP BY h.`type` AS `type`")

        def by_type(statement):
            return {r["type"]: r["p"] for r in self._results(statement)}

        self.assertEqual(by_type(grouped + ";"), expected, "GROUP BY")
        self.assertEqual(
            by_type(grouped + " HAVING array_approx_percentile("
                    "ARRAY_AGG(h.price), 0.99) > 9500;"),
            {t: p for t, p in expected.items() if p > 9500}, "HAVING")
        self.assertEqual(
            by_type("SELECT g.`type`, g.p FROM ({0}) g;".format(grouped)),
            expected, "FROM subquery")
        self.assertEqual(
            by_type("SELECT h.`type`, approx_percentile(h.price, 0.99) AS p "
                    "FROM hotel_small h GROUP BY h.`type` AS `type`;"),
            expected, "aggregate form")

    def test_array_percentile_invalid_q(self):
        statements = [
            "SELECT VALUE array_approx_percentile(x.arr, {0}) "
            "FROM empty_c x;".format(q) for q in (1.5, -0.1, 2)]
        statements.append("SELECT VALUE array_approx_percentile([1, 2, 3], "
                          "1.5) FROM hotel_small h;")
        for statement in statements:
            status, _, errors, _, _, _ = self._run_full(statement)
            self.assertNotEqual(status, "success",
                                "should fail to compile: " + statement)
            self.assertEqual(errors[0]["code"], 23033,
                             "{0}: {1}".format(statement, errors))

    def test_array_percentile_invalid_input(self):
        # (statement, a warning is expected). Invalid input gives null plus a
        # warning (not an error); a null argument gives null, no warning.
        cases = [
            ("array_approx_percentile([1, 2, 3], [0.5, 0.9])", True),
            ("array_approx_percentile(5, 0.5)", True),
            ('array_approx_percentile("abc", 0.5)', True),
            ("array_approx_percentile(null, 0.5)", False),
            ("array_median(5)", True),
            ('array_median("abc")', True),
            ("array_median(null)", False)]
        for call, warns in cases:
            status, _, errors, results, _, warnings = self._run_full(
                "SELECT VALUE {0};".format(call))
            self.assertEqual(status, "success",
                             "{0}: {1}".format(call, errors))
            self.assertEqual(results, [None], call)
            self.assertEqual(bool(warnings), warns,
                             "{0}: warnings {1}".format(call, warnings))

    # ------------------------------------------------------------------
    # tests 12 to 14: sketch settings (hotel_large, hotel_small, empty_c).
    # Theta tolerance is 4 / sqrt(K); KLL rank tolerance is the dev's bound.
    # ------------------------------------------------------------------
    THETA_K = "compiler.sketch.theta.k"
    KLL_K = "compiler.sketch.kll.k"
    SKETCH_MEMORY = "compiler.sketch.memory"
    KLL_BOUNDS = {100: 0.0522, 200: 0.0266, 1000: 0.0056}

    def _with_settings(self, settings, query):
        """(status, errors, results); settings is a list of (name, value)"""
        sets = "".join('SET `{0}` "{1}"; '.format(name, value)
                       for name, value in settings)
        status, _, errors, results, _, _ = self._run_full(sets + query)
        return status, errors, results

    def _ok(self, settings, query):
        status, errors, results = self._with_settings(settings, query)
        self.assertEqual(status, "success",
                         "{0} {1}: {2}".format(settings, query, errors))
        return results

    def _theta_phone(self, settings=()):
        return self._ok(
            list(settings),
            "SELECT VALUE approx_count_distinct_theta(h.phone) "
            "FROM hotel_large h;")[0]

    def _rating_count(self):
        return self._results(
            "SELECT VALUE COUNT(*) FROM hotel_large h "
            "WHERE h.avg_rating IS NOT NULL;")[0]

    def _rank_error(self, value, total):
        """|rank of value / total - 0.5| for the median of avg_rating"""
        rank = self._results(
            "SELECT VALUE COUNT(*) FROM hotel_large h "
            "WHERE h.avg_rating <= {0};".format(repr(value)))[0]
        return abs(rank / float(total) - 0.5)

    def _median_rating(self, settings=()):
        return self._ok(
            list(settings),
            "SELECT VALUE approx_percentile(h.avg_rating, 0.5) "
            "FROM hotel_large h;")[0]

    def test_sketch_size_theta(self):
        exact = self._results(
            "SELECT VALUE COUNT(DISTINCT h.phone) FROM hotel_large h;")[0]
        default = self._theta_phone()
        by_k = {k: self._theta_phone([(self.THETA_K, k)])
                for k in (2048, 256, 16384)}
        for k, value in [("default", default)] + list(by_k.items()):
            size = 2048 if k == "default" else k
            error = abs(value - exact) / float(exact)
            self.assertLess(error, 4 / math.sqrt(size),
                            "K={0}: theta {1}, exact {2}, error {3}".format(
                                k, value, exact, error))
        self.assertEqual(default, by_k[2048],
                         "default is not K=2048: {0} vs {1}".format(
                             default, by_k[2048]))
        self.assertEqual(len(set(by_k.values())), 3,
                         "K did not change the result: {0}".format(by_k))
        self.assertEqual(self._theta_phone(), default,
                         "a request without SET did not return to default")

    def test_sketch_size_kll(self):
        total = self._rating_count()
        for k, bound in ((None, 0.0266), (200, 0.0266), (100, 0.0522),
                         (1000, 0.0056)):
            settings = [(self.KLL_K, k)] if k else []
            value = self._median_rating(settings)
            error = self._rank_error(value, total)
            self.assertLess(error, bound,
                            "k={0}: median {1}, rank error {2}".format(
                                k, value, error))

    def test_sketch_settings_combined(self):
        total = self._rating_count()
        theta_256 = self._theta_phone([(self.THETA_K, 256)])
        row = self._ok(
            [(self.THETA_K, 256), (self.KLL_K, 100)],
            "SELECT approx_count_distinct_theta(h.phone) AS theta, "
            "approx_percentile(h.avg_rating, 0.5) AS p50 "
            "FROM hotel_large h;")[0]
        self.assertEqual(row["theta"], theta_256,
                         "theta K=256 not applied: {0}".format(row))
        error = self._rank_error(row["p50"], total)
        self.assertLess(error, self.KLL_BOUNDS[100],
                        "p50 {0}, rank error {1}".format(row["p50"], error))

    def test_sketch_memory(self):
        total = self._rating_count()
        cap = [(self.SKETCH_MEMORY, "256MB")]
        both = ("SELECT approx_count_distinct_theta(h.phone) AS theta, "
                "approx_percentile(h.avg_rating, 0.5) AS p50 "
                "FROM hotel_large h;")
        plain = self._ok([], both)[0]
        capped = self._ok(cap, both)[0]
        self.assertEqual(plain["theta"], capped["theta"],
                         "theta changed by the cap: {0} {1}".format(
                             plain, capped))
        for row in (plain, capped):
            error = self._rank_error(row["p50"], total)
            self.assertLess(error, self.KLL_BOUNDS[200],
                            "p50 {0}, rank error {1}".format(
                                row["p50"], error))

        grouped_theta = (
            "SELECT COUNT(*) AS group_count, SUM(t.theta) AS theta_sum FROM "
            "(SELECT approx_count_distinct_theta(h.phone) AS theta "
            "FROM hotel_large h GROUP BY h.price % 1000 AS g) t;")
        self.assertEqual(self._ok([], grouped_theta),
                         self._ok(cap, grouped_theta),
                         "grouped theta changed by the cap")
        grouped_kll = (
            "SELECT COUNT(*) AS group_count, COUNT(t.p50) AS non_null FROM "
            "(SELECT approx_percentile(h.avg_rating, 0.5) AS p50 "
            "FROM hotel_large h GROUP BY h.price % 1000 AS g) t;")
        rows = (self._ok([], grouped_kll)[0], self._ok(cap, grouped_kll)[0])
        self.assertEqual(rows[0], rows[1], "grouped KLL changed by the cap")
        self.assertEqual(rows[0]["group_count"], rows[0]["non_null"],
                         "null percentiles: {0}".format(rows[0]))

        exact = self._results(
            "SELECT VALUE COUNT(DISTINCT h.phone) FROM hotel_large h;")[0]
        cases = [
            (self.THETA_K, 65536, "SELECT VALUE approx_count_distinct_theta("
                                  "h.phone) FROM hotel_large h;"),
            (self.KLL_K, 30000, "SELECT VALUE approx_percentile("
                                "h.avg_rating, 0.5) FROM hotel_large h;")]
        for setting, value, query in cases:
            settings = [(setting, value)]
            status, errors, _ = self._with_settings(
                settings + [(self.SKETCH_MEMORY, "1KB")], query)
            self.assertNotEqual(status, "success",
                                "{0}={1} with a 1KB cap should fail".format(
                                    setting, value))
            self.assertEqual(errors[0]["code"], 24358, errors)
            self.assertIn(setting, errors[0]["msg"])
            self.assertIn(self.SKETCH_MEMORY, errors[0]["msg"])
            control = self._ok(
                settings + [(self.SKETCH_MEMORY, "64MB")], query)[0]
            if setting == self.THETA_K:
                error = abs(control - exact) / float(exact)
                self.assertLess(error, 4 / math.sqrt(value),
                                "theta {0}, exact {1}".format(control, exact))
        self.assertEqual(
            self._results("SELECT VALUE COUNT(*) FROM hotel_large h;")[0],
            self.large_docs, "service unhealthy after the failed queries")

    def test_sketch_invalid_values(self):
        # one out-of-range value per setting (0), on a populated and an
        # empty collection: both fail at compile time with the same message
        functions = ((self.THETA_K, "approx_count_distinct_theta({0})",
                      "h.name"),
                     (self.KLL_K, "approx_percentile({0}, 0.5)", "h.price"),
                     (self.SKETCH_MEMORY, "approx_percentile({0}, 0.5)",
                      "h.price"))
        for setting, call, small_arg in functions:
            messages = []
            for collection, alias, arg in (("hotel_small", "h", small_arg),
                                           ("empty_c", "x", "x.v")):
                status, errors, _ = self._with_settings(
                    [(setting, "0")],
                    "SELECT VALUE {0} FROM {1} {2};".format(
                        call.format(arg), collection, alias))
                label = "{0}=0 on {1}".format(setting, collection)
                self.assertNotEqual(status, "success", label)
                self.assertEqual(errors[0]["code"], 24001,
                                 "{0}: {1}".format(label, errors))
                messages.append(errors[0]["msg"].split(" (in line")[0])
            self.assertEqual(messages[0], messages[1],
                             "{0}=0: differs between collections".format(
                                 setting))

    # ------------------------------------------------------------------
    # tests 20 to 24 (P0 only): NULL/MISSING, empty input, NaN/INF in the
    # percentile, mixed types in the percentile.
    # ------------------------------------------------------------------
    NO_EMAIL = "(p.email IS NULL OR p.email IS MISSING)"

    def _no_warnings(self, statement):
        status, _, errors, results, _, warnings = self._run_full(statement)
        self.assertEqual(status, "success",
                         "{0}: {1}".format(statement, errors))
        self.assertFalse(
            warnings, "{0}: warnings {1}".format(statement, warnings))
        return results

    @staticmethod
    def _rank_error_in(values, value, q):
        """rank error of value in the sorted list values (ties allowed)"""
        lower = bisect_left(values, value) / float(len(values))
        upper = bisect_right(values, value) / float(len(values))
        return 0 if lower <= q <= upper else min(abs(q - lower),
                                                 abs(q - upper))

    def test_null_missing(self):
        counts = self._results(
            "SELECT SUM(CASE WHEN p.email IS MISSING THEN 1 ELSE 0 END) AS "
            "missing_count, SUM(CASE WHEN p.email IS NULL THEN 1 ELSE 0 END) "
            "AS null_count FROM person_mixed p;")[0]
        self.assertGreater(counts["missing_count"], 0, counts)
        self.assertGreater(counts["null_count"], 0, counts)

        row = self._results(
            "SELECT approx_count_distinct_theta(p.email) AS a, "
            "COUNT(DISTINCT p.email) AS e FROM person_mixed p;")[0]
        self.assertEqual(row["a"], row["e"], "theta != COUNT(DISTINCT): "
                         "{0}".format(row))

        lengths = sorted(self._results(
            "SELECT VALUE LENGTH(p.email) FROM person_mixed p "
            "WHERE is_string(p.email);"))
        derived = ("CASE WHEN {0} THEN NULL ELSE LENGTH(p.email) END".format(
            self.NO_EMAIL))
        for q in (0.5, 0.9):
            approx = self._results(
                "SELECT VALUE approx_percentile({0}, {1}) "
                "FROM person_mixed p;".format(derived, q))[0]
            self.assertEqual(approx, self._exact(lengths, q),
                             "q={0}: {1}".format(q, approx))

        groups = {r["no_email"]: r for r in self._results(
            "SELECT no_email, approx_count_distinct_theta(p.email) AS theta, "
            "COUNT(DISTINCT p.email) AS exact_distinct, "
            "approx_percentile(LENGTH(p.email), 0.5) AS p50 "
            "FROM person_mixed p LET no_email = {0} "
            "GROUP BY no_email;".format(self.NO_EMAIL))}
        self.assertEqual(sorted(groups), [False, True], groups)
        empty, usable = groups[True], groups[False]
        self.assertEqual(empty["theta"], 0, empty)
        self.assertEqual(empty["exact_distinct"], 0, empty)
        self.assertIsNone(empty.get("p50"), empty)
        self.assertEqual(usable["theta"], usable["exact_distinct"], usable)
        self.assertEqual(usable["p50"], self._exact(lengths, 0.5), usable)

    def test_empty_input(self):
        run = self._no_warnings
        self.assertEqual(run("SELECT VALUE approx_count_distinct_theta(x.v) "
                             "FROM empty_c x;"), [0])
        self.assertEqual(run("SELECT VALUE approx_percentile(x.v, 0.5) "
                             "FROM empty_c x;"), [None])
        self.assertEqual(run("SELECT VALUE MEDIAN(x.v) FROM empty_c x;"),
                         [None])
        self.assertEqual(run(
            "SELECT x.g, approx_count_distinct_theta(x.v) AS t, "
            "approx_percentile(x.v, 0.5) AS p FROM empty_c x "
            "GROUP BY x.g AS g;"), [])
        self.assertEqual(run(
            "SELECT h.`type`, approx_count_distinct_theta(h.name) AS t, "
            "approx_percentile(h.price, 0.5) AS p FROM hotel_small h "
            "WHERE h.price < 0 GROUP BY h.`type` AS `type`;"), [])
        for select in (
                "SELECT approx_count_distinct_theta(x.v) AS t, "
                "approx_percentile(x.v, 0.5) AS p, MEDIAN(x.v) AS m "
                "FROM empty_c x;",
                "SELECT approx_count_distinct_theta(h.name) AS t, "
                "approx_percentile(h.price, 0.5) AS p, MEDIAN(h.price) AS m "
                "FROM hotel_small h WHERE h.price < 0;"):
            row = run(select)[0]
            self.assertEqual(row["t"], 0, row)
            self.assertIsNone(row.get("p"), row)
            self.assertEqual(row.get("p"), row.get("m"),
                             "percentile != MEDIAN: {0}".format(row))

    def test_nan_inf_percentile(self):
        columns = (("p50", 0.5), ("p99", 0.99), ("p0", 0), ("p100", 1))
        select = ", ".join(
            "to_string(approx_percentile(x.v, {0})) AS {1}".format(q, name)
            for name, q in columns)
        got = {r["g"]: [r[name] for name, _ in columns]
               for r in self._results(
                   "SELECT x.g, {0} FROM special_vals x "
                   "GROUP BY x.g AS g;".format(select))}
        # 1..9 in every group; a adds INF, b adds -INF, c adds NaN (skipped)
        expected = {"a": ["5.0", "INF", "1.0", "INF"],
                    "b": ["4.0", "9.0", "-INF", "9.0"],
                    "c": ["5.0", "9.0", "1.0", "9.0"],
                    "d": ["5.0", "9.0", "1.0", "9.0"]}
        self.assertEqual(got, expected)
        whole = self._results(
            "SELECT {0} FROM special_vals x;".format(select))[0]
        self.assertEqual([whole[name] for name, _ in columns],
                         ["5.0", "INF", "-INF", "INF"], whole)
        self.assertEqual(self._results(
            'SELECT VALUE approx_percentile(v, 0.5) FROM '
            '[double("NaN"), double("NaN")] v;'), [None])

    def test_mixed_type_percentile(self):
        # person_mixed.age: strings are skipped; the result is the percentile
        # of the numeric rows (about 1000 values, so inside the rank bound)
        self.assertGreater(self._results(
            "SELECT VALUE COUNT(*) FROM person_mixed p "
            "WHERE NOT is_number(p.age);")[0], 0, "no non-numeric ages")
        ages = sorted(self._results(
            "SELECT VALUE p.age FROM person_mixed p WHERE is_number(p.age);"))
        for q in (0.5, 0.9):
            approx = self._results(
                "SELECT VALUE approx_percentile(p.age, {0}) "
                "FROM person_mixed p;".format(q))[0]
            error = self._rank_error_in(ages, approx, q)
            self.assertLess(error, 0.0266,
                            "age q={0}: {1}, rank error {2}".format(
                                q, approx, error))

        # derived numbers and text on hotel_small (133 numbers: exact)
        mixed = ("CASE WHEN h.price % 3 = 0 THEN h.price / 7.0 "
                 "WHEN h.price % 3 = 1 THEN h.avg_rating "
                 "ELSE 'email to inquire about price' END")
        numbers = sorted(v for v in self._results(
            "SELECT VALUE {0} FROM hotel_small h;".format(mixed))
            if isinstance(v, (int, float)))
        self.assertTrue(numbers)
        approx = self._results(
            "SELECT VALUE approx_percentile({0}, 0.5) "
            "FROM hotel_small h;".format(mixed))[0]
        self.assertEqual(approx, self._exact(numbers, 0.5))
        # MB-76344: no type warning is raised for the skipped strings; the plan
        # expects one. Not asserted until that is fixed.

    # ------------------------------------------------------------------
    # tests 27 to 30 (P0 only). array_approx_percentile with a constant bad q
    # is covered by test_array_percentile_invalid_q; q = 0 and 1 by
    # test_kll_boundaries. CREATE VIEW with a bad q is MB-76345 (not tested).
    # ------------------------------------------------------------------
    def test_constant_q_out_of_range(self):
        statements = [
            "SELECT VALUE approx_percentile(x.v, 1.5) FROM empty_c x;",
            "SELECT VALUE approx_percentile(h.price, 1.5) FROM hotel_small h;",
            "SELECT VALUE (SELECT VALUE approx_percentile(h.price, 1.5) "
            "FROM hotel_small h)[0];"]
        for statement in statements:
            status, _, errors, _, _, _ = self._run_full(statement)
            self.assertNotEqual(status, "success",
                                "should fail to compile: " + statement)
            self.assertEqual(errors[0]["code"], 23033,
                             "{0}: {1}".format(statement, errors))
            self.assertIn("between 0 and 1", errors[0]["msg"], errors)

    def test_per_row_q(self):
        only_reviewed = ("WHERE CASE WHEN is_array(h.reviews) THEN "
                         "array_length(h.reviews) > 0 ELSE false END")
        hotels = {r["name"]: r for r in self._results(
            "SELECT h.name, h.avg_rating, h.price, {0} AS ratings "
            "FROM hotel_small h {1};".format(self.RATINGS, only_reviewed))}
        self.assertTrue(hotels, "no hotels with reviews")
        null_q = ("CASE WHEN h.price % 5 = 0 THEN NULL "
                  "ELSE h.avg_rating END")
        # (q expression, q computed in Python, a warning is expected)
        cases = [
            ("h.avg_rating * 3", lambda h: h["avg_rating"] * 3, True),
            (null_q, lambda h: None if h["price"] % 5 == 0
             else h["avg_rating"], False),
            ("to_string(h.price)", lambda h: str(h["price"]), True)]
        for expression, q_of, warns in cases:
            status, _, errors, results, _, warnings = self._run_full(
                "SELECT h.name, array_approx_percentile({0}, {1}) AS p "
                "FROM hotel_small h {2};".format(
                    self.RATINGS, expression, only_reviewed))
            self.assertEqual(status, "success",
                             "{0}: {1}".format(expression, errors))
            self.assertEqual(bool(warnings), warns,
                             "{0}: warnings {1}".format(expression, warnings))
            got = {r["name"]: r.get("p") for r in results}
            self.assertEqual(sorted(got), sorted(hotels), expression)
            bad = 0
            for name, hotel in hotels.items():
                q = q_of(hotel)
                if isinstance(q, (int, float)) and 0 <= q <= 1:
                    expected = self._exact(sorted(hotel["ratings"]), q)
                else:
                    expected = None
                    bad += q is not None
                self.assertEqual(got[name], expected,
                                 "{0}: {1} q={2}".format(expression, name, q))
            if warns:
                self.assertGreater(bad, 0, "{0}: no bad q row".format(
                    expression))

    # ------------------------------------------------------------------
    # tests 31 to 33. Only one example per kind of failure: all the
    # not-found statements share one code and message.
    # ------------------------------------------------------------------
    def test_function_surface(self):
        # internal sketch functions are not callable; wrong argument count
        for call in ("theta_sketch(h.name)", "kll_sketch(h.price)",
                     "approx_percentile(h.price)"):
            statement = "SELECT {0} FROM hotel_small h;".format(call)
            status, _, errors, _, _, _ = self._run_full(statement)
            self.assertNotEqual(status, "success",
                                "should not compile: " + statement)
            self.assertEqual(errors[0]["code"], 24078,
                             "{0}: {1}".format(statement, errors))
        # function names are case-insensitive
        row = self._results(
            "SELECT APPROX_PERCENTILE(h.price, 0.5) AS p_upper, "
            "approx_percentile(h.price, 0.5) AS p_lower, "
            "Approx_Count_Distinct_Theta(h.name) AS t_mixed, "
            "approx_count_distinct_theta(h.name) AS t_lower "
            "FROM hotel_small h;")[0]
        self.assertEqual(row["p_upper"], row["p_lower"], row)
        self.assertEqual(row["t_mixed"], row["t_lower"], row)

    def _view_and_udf(self):
        view = {r["type"]: r["n"] for r in self._results(
            "SELECT v.`type`, v.n FROM v_types v;")}
        return view, self._results("SELECT VALUE p99_price();")[0]

    def _drop_view_and_udf(self):
        # cleanup only: never hides the failure of the test itself
        for statement in ("DROP VIEW v_types IF EXISTS;",
                          "DROP FUNCTION p99_price@0;",
                          "DROP FUNCTION p99_price();"):
            self.cbas_util.execute_statement_on_cbas_util(
                self.columnar_cluster, statement, timeout=self.load_timeout,
                analytics_timeout=self.load_timeout)

    def test_view_udf_restart(self):
        self._drop_view_and_udf()
        self._run(
            "CREATE VIEW v_types AS SELECT h.`type`, "
            "approx_count_distinct_theta(h.name) AS n FROM hotel_small h "
            "GROUP BY h.`type` AS `type`;", "create view")
        self._run(
            "CREATE OR REPLACE FUNCTION p99_price() { (SELECT VALUE "
            "approx_percentile(h.price, 0.99) FROM hotel_small h)[0] };",
            "create function")
        try:
            expected = ({r["type"]: r["n"] for r in self._results(
                "SELECT h.`type`, COUNT(DISTINCT h.name) AS n "
                "FROM hotel_small h GROUP BY h.`type` AS `type`;")},
                self._exact(self._sorted_prices(), 0.99))
            before = self._view_and_udf()
            self.assertEqual(before, expected, "before the restart")
            status, content, _ = AnalyticsRestAPI(
                self.columnar_cluster.master).restart_analytics_service()
            self.assertTrue(status, "restart failed: {0}".format(content))
            self.assertTrue(self.cbas_util.wait_for_cbas_to_recover(
                self.columnar_cluster, timeout=600),
                "Analytics did not recover after the restart")
            self.assertEqual(self._view_and_udf(), before,
                             "view/UDF results changed after the restart")
        finally:
            self._drop_view_and_udf()
