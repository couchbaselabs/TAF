"""
Analytics Iceberg VARIANT tests.

Each test loads a VARIANT dataset into Iceberg (AWS Glue) in the requested encodings, creates
one external collection per table, verifies the row counts and then compares query results
across encodings (serialized is the baseline). Use keep_data=True to leave the bucket /
tables / collections in place for manual testing.

Every table also gets a twin collection (suffix _nopd) with the variant pushdowns turned off;
every query must return exactly the same rows from both.

Test params (conf, comma separated; key/value lists use  k:v;k:v ):
    dataset             shapes | profiles | partial_few | ...  (default shapes)
    rows                rows for generated datasets            (default 100)
    encodings           serialized,full_shred,partial_shred    (default all three)
    table_props         extra Iceberg table props for shredded encodings
                        e.g. table_props=write.parquet.shred-variants:true
    collection_options  extra WITH options for the external collections
                        e.g. collection_options=decimal-to-double:true;variantDepth:5
    cases               test_variant_depth: variantDepth cases, e.g. 2:read_error;3:rows;default:rows
                        key = variantDepth value | default (unset) | empty ("");
                        outcome = rows | read_error | ddl_error
    keep_data           True to skip cleanup                   (default False)
"""
import collections
import datetime
import decimal
import json
import math

from Columnar.iceberg import IcebergTest
from icebergLib import iceberg_variant_fixtures as fx
from icebergLib.iceberg_glue import GlueCatalog
from icebergLib.iceberg_util import IcebergUtil


def _parse_kv(value, typed=False):
    """'a:b;c:d' -> {'a': 'b', 'c': 'd'}"""
    out = {}
    for pair in (value or "").split(";"):
        if pair.strip():
            k, v = pair.split(":", 1)
            v = v.strip()
            if typed:
                v = {"true": True, "false": False}.get(v.lower(), v)
            out[k.strip()] = v
    return out


class IcebergVariantTest(IcebergTest):
    NO_PUSHDOWN = {"variantProjectionPushdown": False, "variantStatsPushdown": False,
                   "variantProjectionPushdownWithDeletes": False, "useDeleteCache": False}

    def setUp(self):
        super(IcebergVariantTest, self).setUp()
        p = self.input.param
        self.dataset = p("dataset", "shapes")
        self.rows = int(p("rows", 100))
        self.encodings = str(p("encodings", ",".join(fx.ENCODINGS))).split(",")
        self.table_props = _parse_kv(p("table_props", ""))
        # Parquet DECIMAL columns need decimal-to-double, else queries fail with 24357;
        # override with collection_options=decimal-to-double:false
        self.collection_options = {"decimal-to-double": True,
                                   **_parse_kv(p("collection_options", ""), typed=True)}
        self.keep_data = str(p("keep_data", False)).lower() == "true"
        self.spark = None
        self.variant_collections = {}   # name -> name, dropped in tearDown

    def tearDown(self):
        self.log_setup_status(self.__class__.__name__, "Started",
                              stage=self.tearDown.__name__)
        self._stop_spark(self.spark)
        if self.keep_data:
            self.log.info("keep_data=True: skipping cleanup of collections, catalog, link, "
                          "Glue tables and S3 bucket")
            # skip IcebergTest.tearDown (it drops catalog/link); run the base one only
            super(IcebergTest, self).tearDown()
            return
        for coll in self.variant_collections.values():
            self.cbas_util.drop_dataset(
                self.analytics_cluster, coll, if_exists=True)
        glue = GlueCatalog(self.iceberg_base)
        for enc in self.encodings:
            self.iceberg_base.table_name = fx.table_name(self.dataset, enc)
            try:
                glue.delete_glue_table()
            except Exception as e:
                self.log.warning(f"Glue table cleanup failed: {e}")
        glue.delete_glue_database()
        glue.delete_s3_bucket()
        super(IcebergVariantTest, self).tearDown()
        self.log_setup_status(self.__class__.__name__,
                              "Finished", stage="Teardown")

    # ---- helpers -------------------------------------------------------------------
    def _create_collection(self, name, table, options=None, expect_error=None):
        with_opts = {"table-format": "iceberg", "namespace": self.iceberg_base.database_name,
                     "tableName": table, **self.collection_options, **(options or {})}
        cmd = (f"CREATE EXTERNAL COLLECTION {name} ON `{self.catalog_name}` "
               f"AT {self.s3link_name} WITH {json.dumps(with_opts)};")
        self.log.info(f"DDL: {cmd}")
        # recorded before running: a negative DDL that wrongly succeeds is dropped too
        self.variant_collections[name] = name
        if expect_error:
            return self._expect_query_error(cmd, expect_error)
        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.analytics_cluster, cmd)
        if status != "success":
            self.fail(f"Failed to create collection {name}: {errors}")

    def _query(self, stmt):
        status, _, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.analytics_cluster, stmt)
        if status != "success":
            self.fail(f"Query failed: {stmt}: {errors}")
        return results

    def _query_with_objects(self, stmt):
        """Returns (results, processedObjects): files read for these tables, one row per file."""
        status, metrics, errors, results, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.analytics_cluster, stmt)
        if status != "success":
            self.fail(f"Query failed: {stmt}: {errors}")
        return results, int(metrics["processedObjects"])

    def _expect_query_error(self, stmt, code):
        status, _, errors, _, _, _ = self.cbas_util.execute_statement_on_cbas_util(
            self.analytics_cluster, stmt)
        codes = code if isinstance(code, (list, tuple)) else [code]
        if status == "success" or any(str(c) not in str(errors) for c in codes):
            self.fail(
                f"Expected error {code} for '{stmt}', got {status}: {errors}")

    def _setup_spark(self):
        """One-time environment setup per test: bucket, Glue database, Spark session, link, catalog."""
        if self.spark is not None:
            return
        b = self.iceberg_base
        glue = GlueCatalog(b)
        glue.create_s3_bucket()
        glue.create_glue_database()
        iceberg_util = IcebergUtil(state=b)
        iceberg_util.create_spark_session(catalog_type=self.catalog_type)
        self.spark = iceberg_util.spark
        self._create_s3_link_and_glue_catalog()

    def _create_collections(self, tables, count, options=None):
        """Collection + no-pushdown twin per table ({key: table}) and per options entry. count =
        expected rows (int, {key: n} or None to skip the check). Returns {key+name+suffix: coll}."""
        colls = {}
        for key, table in tables.items():
            for name, extra in (options or {"": {}}).items():
                for suffix, nopd in (("", {}), ("_nopd", self.NO_PUSHDOWN)):
                    coll = f"ev_{table}{name}{suffix}"
                    self.cbas_util.drop_dataset(
                        self.analytics_cluster, coll, if_exists=True)
                    self._create_collection(coll, table, {**extra, **nopd})
                    n = count.get(key) if isinstance(count, dict) else count
                    if n is not None:
                        got = self._query(
                            f"SELECT VALUE COUNT(*) FROM {coll}")[0]
                        self.assertEqual(got, n, f"{coll}: count {got} != {n}")
                    colls[key + name + suffix] = coll
        return colls

    def _load_variant_tables(self, dataset, rows, encodings, mixed=False, options=None):
        """Write `rows` to Iceberg (one table per encoding, or ONE table with a data file per
        encoding when mixed) and create an external collection plus a no-pushdown twin per table.
        options = {name: extra WITH options} creates one collection pair per entry instead of one.
        Returns {encoding (or 'mixed') [+ name] [+ '_nopd' for the twin]: collection name}."""
        b = self.iceberg_base
        self._setup_spark()

        tables = {}
        if mixed:
            tables["mixed"] = fx.table_name(dataset, "mixed")
            fq = fx.write_mixed_table(
                self.spark, self.catalog_type, b.database_name, tables["mixed"],
                rows, encodings, self.table_props)
            self.log.info(
                f"Wrote {len(rows)} rows to {fq} ({','.join(encodings)})")
        else:
            for enc in encodings:
                tables[enc] = fx.table_name(dataset, enc)
                fq = fx.write_variant_table(
                    self.spark, self.catalog_type, b.database_name, tables[enc],
                    rows, enc, self.table_props)
                self.log.info(f"Wrote {len(rows)} rows to {fq} ({enc})")

        return self._create_collections(tables, len(rows), options)

    def _assert_same(self, colls, query):
        """Run `query` ({c} = collection) on every collection; each result must match the
        first (baseline) one exactly, values and types (3 != 3.0)."""
        def dump(r): return json.dumps(r, sort_keys=True)
        base = next(iter(colls))
        expected = self._query(query.format(c=colls[base]))
        for enc, coll in colls.items():
            if enc == base:
                continue
            actual = self._query(query.format(c=coll))
            diff = [(a, e)
                    for a, e in zip(actual, expected) if dump(a) != dump(e)]
            if len(actual) != len(expected) or diff:
                self.fail(f"{enc} differs from {base} for '{query}': rows "
                          f"{len(actual)} vs {len(expected)}, differing (first 3): {diff[:3]}")

    # ---- tests ---------------------------------------------------------------------
    def test_encoding_transparency(self):
        """Test 1: SELECT * is identical for serialized / fully / partially shredded."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, self.encodings)
        self._assert_same(colls, "SELECT e.* FROM {c} e ORDER BY e.id")

    def test_field_projections(self):
        """Test 2: field projections are identical across the three encodings."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, self.encodings)
        self._assert_same(
            colls, "SELECT e.id, e.payload.`user`, e.payload.age, e.payload.geo, e.payload.tags "
                   "FROM {c} e ORDER BY e.id")

    def test_mixed_encodings_in_one_table(self):
        """Test 3: one table whose data files mix serialized / fully / partially shredded;
        results are checked against the logical dataset (use dataset=profiles)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(
            self.dataset, rows, self.encodings, mixed=True)
        for coll in colls.values():     # default collection and its no-pushdown twin
            for cond, match in (
                    ("e.payload.age > 60", lambda d: d["age"] > 60),
                    ('e.payload.amount = "free"',
                     lambda d: d["amount"] == "free"),
                    ("e.payload.geo IS NOT MISSING", lambda d: "geo" in d)):
                expected = sum(1 for _, d in rows if match(d))
                actual = self._query(
                    f"SELECT VALUE COUNT(*) FROM {coll} e WHERE {cond}")[0]
                self.assertEqual(actual, expected,
                                 f"{coll} filter '{cond}': {actual} != {expected}")
            self.assertEqual(
                self._query(
                    f"SELECT e.id, e.payload FROM {coll} e ORDER BY e.id"),
                [{"id": i, "payload": d} for i, d in rows])

    def test_partial_shredding_few_fields(self):
        """Test 4: typed fields and per-field residual values both read back correctly
        (use dataset=partial_few)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(
            self.dataset, rows, ["serialized", "partial_shred"])
        self._assert_same(colls, "SELECT e.* FROM {c} e ORDER BY e.id")
        for field in rows[0][1]:
            self._assert_same(
                colls, f"SELECT e.id, e.payload.`{field}` AS v FROM {{c}} e ORDER BY e.id")

    def test_nested_object_shredded_or_residual(self):
        """Test 5: nested geo{lat,lng} / tags[0] resolve whether the parent is shredded
        (5b: geo) or left in the residual (5a: geo, 5b: tags)."""
        for dataset in ("nested_geo_residual", "nested_tags_residual"):
            rows = fx.get_rows(dataset, self.rows)
            colls = self._load_variant_tables(
                dataset, rows, ["serialized", "partial_shred"])
            self._assert_same(
                colls, "SELECT e.id, e.payload.geo.lat AS lat, e.payload.geo.lng AS lng, "
                       "CASE WHEN is_array(e.payload.tags) THEN e.payload.tags[0] END AS t0 "
                       "FROM {c} e ORDER BY e.id")

    def test_absent_path_is_missing_not_null(self):
        """Bug: a path with no typed column in a shredded file must read as MISSING, not NULL
        (use dataset=varying_subset, rows=999: 3 files typed {a,b} / {c} / {a,c,d}).
        Fails until fixed: e.g. `b IS NULL` returns 666 instead of 0."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, ["serialized"])
        colls.update(self._load_variant_tables(
            self.dataset, rows, ["partial_shred"] * 3, mixed=True))
        for field in "abcd":
            self._assert_same(
                colls, f"SELECT VALUE COUNT(*) FROM {{c}} e WHERE e.payload.{field} IS NULL")
        self._assert_same(
            colls, "SELECT e.id, e.payload.a, e.payload.b FROM {c} e "
                   "WHERE e.id IN [333, 334, 667] ORDER BY e.id")

    def test_shredded_type_mismatch(self):
        """Test 7: values that don't match the shredded type (string / double / null among ints)
        read back with their original type (use dataset=age_mismatch)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(
            self.dataset, rows, ["serialized", "partial_shred"])
        self._assert_same(
            colls, "SELECT e.id, e.payload.age FROM {c} e ORDER BY e.id")

        def kind(v): return "null" if v is None else "string" if isinstance(
            v, str) else "number"
        expected = dict(collections.Counter(kind(d["age"]) for _, d in rows))
        by_type = ('SELECT t, COUNT(*) AS c FROM {c} e LET t = CASE WHEN is_missing(e.payload.age) '
                   'THEN "missing" WHEN is_null(e.payload.age) THEN "null" WHEN is_string(e.payload.age) '
                   'THEN "string" WHEN is_number(e.payload.age) THEN "number" ELSE "other" END '
                   'GROUP BY t ORDER BY t')
        for coll in colls.values():
            actual = {r["t"]: r["c"]
                      for r in self._query(by_type.format(c=coll))}
            self.assertEqual(actual, expected,
                             f"{coll}: type counts {actual} != {expected}")

    def test_all_types_in_object(self):
        """Test 10: every writable type as a field of an object, identical across the three
        encodings and with the expected values (use dataset=all_types_object)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, self.encodings)
        checks = (
            'SELECT e.payload.bool_true = true AS bool_true, e.payload.bool_false = false AS bool_false, '
            'e.payload.i8_min = -128 AS i8_min, e.payload.i8_max = 127 AS i8_max, '
            'e.payload.i16_min = -32768 AS i16_min, e.payload.i16_max = 32767 AS i16_max, '
            'e.payload.i32_min = -2147483648 AS i32_min, e.payload.i32_max = 2147483647 AS i32_max, '
            'e.payload.i64_min = -9223372036854775807 - 1 AS i64_min, '
            'e.payload.i64_max = 9223372036854775807 AS i64_max, '
            'e.payload.zero = 0 AS zero, e.payload.negative = -5 AS negative, '
            'e.payload.float = 1.5 AS float, e.payload.double = 3.141592653589793 AS double, '
            'e.payload.decimal4 = 99.99 AS decimal4, e.payload.str_empty = "" AS str_empty, '
            'e.payload.str_unicode = "h\u00e9llo \u4e16\u754c \U0001F600" AS str_unicode, '
            'length(e.payload.str_long) = 1000 AS str_long, e.payload.variant_null IS NULL AS variant_null, '
            'e.payload.nested_object.y.z = "deep" AS nested, e.payload.array = [1, 2, 3] AS arr, '
            'e.payload.mixed_array[1] = "a" AS mixed FROM {c} e WHERE e.id = 1')
        self._assert_same(colls, "SELECT e.* FROM {c} e ORDER BY e.id")
        self._assert_same(colls, checks)
        self._assert_same(colls, 'SELECT print_binary(e.payload.binary, "base64") AS b64 '
                                 'FROM {c} e WHERE e.id = 1')
        row = self._query(checks.format(c=next(iter(colls.values()))))[0]
        self.assertTrue(all(row.values()),
                        f"wrong values: {[k for k, v in row.items() if not v]}")

    def test_all_types_top_level(self):
        """Test 11: each type as a bare top-level value, identical across encodings, incl. one
        file per row so every type is the typed top-level column (use dataset=all_types_toplevel)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(
            self.dataset, rows, ["serialized", "full_shred"])
        colls.update(self._load_variant_tables(
            self.dataset, rows, ["partial_shred"] * len(rows), mixed=True))
        self._assert_same(
            colls, "SELECT e.id, e.payload FROM {c} e ORDER BY e.id")
        binary_id = next(i for i, v in rows if "X'" in v)
        b64 = (f'SELECT e.id, print_binary(e.payload, "base64") AS b64 FROM {{c}} e '
               f'WHERE e.id = {binary_id}')
        self._assert_same(colls, b64)
        self.assertEqual(self._query(b64.format(c=next(iter(colls.values()))))[
                         0]["b64"], "3q2+7w==")

    # ---- Tests 12-15: conversion options on one all_types_object table ---------------
    # One serialized table; each option set is a collection pair (default + _nopd twin).
    ALL_TYPES_OPTIONS = {
        # no options at all
        "_def": {"decimal-to-double": False},
        "_base": {},                                          # decimal-to-double only
        "_ts": {"timestamp-to-long": True},
        # fixture has no time value
        "_date": {"date-to-int": True, "time-to-int": True},
        "_tz": {"timezone": "+05:30"},
        "_all": {"timestamp-to-long": True, "date-to-int": True, "time-to-int": True,
                 "timezone": "+05:30"},
    }
    ALL_TYPES_QUERY = (
        'SELECT e.payload.i32_max, e.payload.str_unicode, print_binary(e.payload.binary, "base64") '
        'AS b64, e.payload.date, e.payload.timestamp_tz, e.payload.timestamp_ntz, '
        'e.payload.decimal4, e.payload.decimal8, e.payload.decimal16 FROM {c} e')
    # Expected values come from the fixture literals in iceberg_variant_fixtures._TYPED
    # (timestamp 2024-02-29 12:34:56.123456 UTC, date 2024-02-29, decimals as doubles)
    _TS = datetime.datetime(2024, 2, 29, 12, 34, 56,
                            123456, tzinfo=datetime.timezone.utc)
    TS_DEFAULT = _TS.strftime("%Y-%m-%dT%H:%M:%S.") + \
        f"{_TS.microsecond // 1000:03d}"  # ms
    TS_MICROS = (_TS - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)) // \
        datetime.timedelta(microseconds=1)
    DATE_INT = (_TS.date() - datetime.date(1970, 1, 1)).days
    DECIMALS = {"decimal4": float(decimal.Decimal("99.99")),
                "decimal8": float(decimal.Decimal("1234567890.12345678")),
                "decimal16": float(decimal.Decimal("12345678901234567890.123456789012345678"))}

    def _load_all_types(self, names):
        rows = fx.get_rows(self.dataset, self.rows)
        return self._load_variant_tables(
            self.dataset, rows, ["serialized"],
            options={n: self.ALL_TYPES_OPTIONS[n] for n in names})

    def _check_all_types(self, colls, name, **expected):
        """Row 1 of collection `name` has the expected values (decimals as doubles) and the
        _nopd twin returns exactly the same rows, including the all-null row 2 and the whole
        payload."""
        want = {"i32_max": 2147483647, "str_unicode": "h\u00e9llo \u4e16\u754c \U0001F600",
                "b64": "3q2+7w==", "date": "2024-02-29",
                "timestamp_tz": self.TS_DEFAULT, "timestamp_ntz": self.TS_DEFAULT, **expected}
        coll = colls["serialized" + name]
        row = self._query(self.ALL_TYPES_QUERY.format(
            c=coll) + " WHERE e.id = 1")[0]
        for field, value in want.items():
            self.assertEqual(
                row[field], value, f"{coll}.{field}: {row[field]!r} != {value!r}")
        for field, value in self.DECIMALS.items():
            self.assertTrue(math.isclose(row[field], value, rel_tol=1e-9),
                            f"{coll}.{field}: {row[field]!r} != {value!r}")
        twins = {"default": coll, "nopd": colls["serialized" + name + "_nopd"]}
        self._assert_same(twins, self.ALL_TYPES_QUERY +
                          " WHERE e.id IN [1, 2] ORDER BY e.id")
        self._assert_same(
            twins, "SELECT e.id, e.payload FROM {c} e ORDER BY e.id")

    def test_all_types_default_options(self):
        """Test 12: without decimal-to-double, reads that convert a decimal fail with 24357.
        With projection pushdown (default) only the requested sub-fields are converted, so other
        fields work; the twin converts the whole VARIANT, so they fail too. id-only reads work
        on both. With only decimal-to-double the other types keep their
        defaults: datetimes, date string, base64 binary (use dataset=all_types_object)."""
        colls = self._load_all_types(("_def", "_base"))
        for suffix in ("", "_nopd"):
            coll = colls["serialized_def" + suffix]
            i32_query = f"SELECT VALUE e.payload.i32_max FROM {coll} e WHERE e.id = 1"
            if suffix:
                # pushdown off converts the whole VARIANT, decimals included
                self._expect_query_error(i32_query, 24357)
            else:
                self.assertEqual(self._query(i32_query), [2147483647])
            self._expect_query_error(
                f"SELECT e.payload.decimal4 FROM {coll} e WHERE e.id = 1", 24357)
            self.assertEqual(self._query(
                f"SELECT VALUE e.id FROM {coll} e ORDER BY e.id"), [1, 2])
        self._check_all_types(colls, "_base")

    def test_all_types_conversion_options(self):
        """Test 13: timestamp-to-long -> epoch micros, date-to-int -> days, time-to-int has no
        visible effect (fixture has no time); each option changes only its own type; options
        do not leak between collections (use dataset=all_types_object)."""
        colls = self._load_all_types(("_base", "_ts", "_date", "_all"))
        self._check_all_types(colls, "_ts", timestamp_tz=self.TS_MICROS,
                              timestamp_ntz=self.TS_MICROS)
        self._check_all_types(colls, "_date", date=self.DATE_INT)
        self._check_all_types(colls, "_all", date=self.DATE_INT, timestamp_tz=self.TS_MICROS,
                              timestamp_ntz=self.TS_MICROS)
        # created first, still unaffected
        self._check_all_types(colls, "_base")

    def test_all_types_timezone(self):
        """Test 14: timezone shifts timestamp with time zone only; timestamp-to-long wins
        over timezone (use dataset=all_types_object)."""
        colls = self._load_all_types(("_base", "_tz", "_all"))
        self._check_all_types(
            colls, "_tz", timestamp_tz="2024-02-29T18:04:56.123")
        self._check_all_types(colls, "_all", date=self.DATE_INT, timestamp_tz=self.TS_MICROS,
                              timestamp_ntz=self.TS_MICROS)
        self._check_all_types(colls, "_base")

    def test_invalid_timezone(self):
        """Test 15 (timezone only): an invalid timezone fails the DDL with 24171 (default and
        twin); a valid zone name works (use dataset=all_types_object)."""
        self.ALL_TYPES_OPTIONS["_ok"] = {"timezone": "Asia/Kolkata"}
        colls = self._load_all_types(("_ok",))
        self._check_all_types(
            colls, "_ok", timestamp_tz="2024-02-29T18:04:56.123")
        table = fx.table_name(self.dataset, "serialized")
        for suffix, nopd in (("", {}), ("_nopd", self.NO_PUSHDOWN)):
            self._create_collection(f"ev_{table}_bad_tz{suffix}", table,
                                    {"timezone": "Invalid/Zone", **nopd}, expect_error=24171)

    # ---- Tests 16-21: shapes, nulls, nesting, arrays, empties (dataset=shapes) -------
    SHAPE_KIND_QUERY = (
        'SELECT e.id, CASE WHEN is_missing(e.payload) THEN "missing" WHEN is_null(e.payload) '
        'THEN "null" WHEN is_boolean(e.payload) THEN "boolean" WHEN is_number(e.payload) '
        'THEN "number" WHEN is_string(e.payload) THEN "string" WHEN is_array(e.payload) '
        'THEN "array" WHEN is_object(e.payload) THEN "object" ELSE "other" END AS t '
        'FROM {c} e ORDER BY e.id')

    @staticmethod
    def _is_null_row(v):
        return v is None or v is fx.SQL_NULL

    @staticmethod
    def _kind(v):
        return ("boolean" if isinstance(v, bool) else "number" if isinstance(v, (int, float))
                else "string" if isinstance(v, str) else "array" if isinstance(v, list)
                else "object")

    def _load_shapes(self):
        rows = fx.get_rows(self.dataset, self.rows)
        return dict(rows), self._load_variant_tables(self.dataset, rows, self.encodings)

    def _first_row(self, colls, query):
        """Run `query` on every collection (all must match); return the first one's rows."""
        self._assert_same(colls, query)
        return self._query(query.format(c=next(iter(colls.values()))))

    def test_top_level_shapes_and_nulls(self):
        """Tests 16-17: int / string / object / array / bool / double / variant null / SQL NULL
        rows in one column come back with their own shape, identically across encodings; variant
        null and SQL NULL both read as null and IS [NOT] NULL / MISSING / UNKNOWN agree
        (use dataset=shapes)."""
        docs, colls = self._load_shapes()
        payloads = {r["id"]: r.get("payload") for r in self._first_row(
            colls, "SELECT e.id, e.payload FROM {c} e ORDER BY e.id")}
        kinds = {r["id"]: r["t"]
                 for r in self._first_row(colls, self.SHAPE_KIND_QUERY)}
        for i, v in docs.items():
            if self._is_null_row(v):
                self.assertIsNone(payloads[i], f"id {i}: {payloads[i]!r}")
                self.assertIn(kinds[i], ("null", "missing"), f"id {i}")
            else:
                self.assertEqual(payloads[i], v, f"id {i}")
                self.assertEqual(kinds[i], self._kind(v), f"id {i}")
        null_ids = sorted(i for i, v in docs.items() if self._is_null_row(v))
        ids = {pred: self._first_row(
            colls, f"SELECT VALUE e.id FROM {{c}} e WHERE e.payload {pred} ORDER BY e.id")
            for pred in ("IS NULL", "IS MISSING", "IS UNKNOWN", "IS NOT NULL")}
        self.assertEqual(sorted(ids["IS NULL"] + ids["IS MISSING"]), null_ids)
        self.assertEqual(ids["IS UNKNOWN"], null_ids)
        self.assertEqual(ids["IS NOT NULL"], sorted(set(docs) - set(null_ids)))

    def test_nesting_and_arrays(self):
        """Tests 18-20: object->array->object access, mixed-type array elements (incl. null and
        out-of-range), array of objects and nested arrays incl. UNNEST. Each access is applied
        only to rows where it is valid (indexing an object fails with 24011, as in plain
        Analytics) (use dataset=shapes)."""
        docs, colls = self._load_shapes()
        row = self._first_row(
            # 18
            colls, "SELECT e.payload.a[0].b.c AS v FROM {c} e WHERE e.id = 12")[0]
        self.assertEqual(row["v"], 1)
        q = "SELECT e.payload AS arr, " + ", ".join(                                   # 19
            f"e.payload[{i}] AS e{i}" for i in (0, 1, 2, 3, 4, 5, 99)) + " FROM {c} e WHERE e.id = 4"
        row = self._first_row(colls, q)[0]
        mixed = docs[4]
        self.assertEqual(row["arr"], mixed)
        for i in (0, 1, 2, 4, 5):
            self.assertEqual(row[f"e{i}"], mixed[i], f"element {i}")
        self.assertIsNone(row.get("e3"))            # variant null element
        self.assertIsNone(row.get("e99"))           # out of range: missing
        # 20: array of objects (13) and nested arrays (14)
        self.assertEqual(self._first_row(
            colls, "SELECT e.payload[1].x AS x1 FROM {c} e WHERE e.id = 13")[0]["x1"], 2)
        self.assertEqual(self._first_row(
            colls, "SELECT e.payload[1][0] AS n10 FROM {c} e WHERE e.id = 14")[0]["n10"], 3)
        first = self._first_row(
            colls, "SELECT e.payload[0] AS first FROM {c} e WHERE e.id IN [13, 14] ORDER BY e.id")
        self.assertEqual([r["first"] for r in first],
                         [docs[13][0], docs[14][0]])
        unnested = self._first_row(
            colls, "SELECT e.id, p, x FROM {c} e UNNEST e.payload AS x AT p "
                   "WHERE e.id IN [13, 14] ORDER BY e.id, p")
        for i in (13, 14):
            self.assertEqual([r["x"]
                             for r in unnested if r["id"] == i], docs[i])

    def test_empty_values(self):
        """Test 21: empty object, empty array and empty string are returned as-is; field access
        on them gives missing, element access on the empty array gives missing and on a
        non-array fails with 24011 (use dataset=shapes)."""
        docs, colls = self._load_shapes()
        rows = self._first_row(
            colls, "SELECT e.id, e.payload FROM {c} e WHERE e.id IN [7, 8, 9] ORDER BY e.id")
        self.assertEqual([r["payload"]
                         for r in rows], [docs[7], docs[8], docs[9]])
        for r in self._first_row(
                colls, "SELECT e.id, e.payload.f AS f FROM {c} e WHERE e.id IN [7, 8, 9] "
                       "ORDER BY e.id"):
            self.assertNotIn("f", r, f"id {r['id']}")
        self.assertEqual(self._first_row(
            colls, "SELECT e.payload[0] AS e0 FROM {c} e WHERE e.id = 8"), [{}])
        for coll in colls.values():
            self._expect_query_error(
                f"SELECT e.payload[0] AS e0 FROM {coll} e WHERE e.id = 7", 24011)

    # ---- Tests 22, 23, 28 -------------------------------------------------------------
    def test_deep_nested_projection(self):
        """Test 22: a.b.c three levels deep reads the same in every encoding; rows where `c` or
        `b` is absent / `a` is a scalar return no value (use dataset=deep_nested)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, self.encodings)
        query = "SELECT e.id, e.payload.a.b.c AS c FROM {c} e ORDER BY e.id"
        self._assert_same(colls, query)
        expected = []
        for i, doc in rows:
            b = doc["a"].get("b", {}) if isinstance(doc["a"], dict) else {}
            expected.append({"id": i, **({"c": b["c"]} if "c" in b else {})})
        self.assertEqual(self._query(query.format(
            c=next(iter(colls.values())))), expected)

    def test_array_element_projection(self):
        """Test 23: tags[0], tags[1], tags[99], tags[-1] (residual-only field, present in 4 of
        100 rows). Fails until MB-75059 is fixed: id 1 returns nulls with pushdown on
        (use dataset=profiles)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, self.encodings)
        query = ("SELECT e.id, e.payload.tags[0] AS t0, e.payload.tags[1] AS t1, "
                 "e.payload.tags[99] AS t99, e.payload.tags[-1] AS tneg FROM {c} e "
                 "WHERE e.id IN [1, 25, 50] ORDER BY e.id")
        self._assert_same(colls, query)
        expected = [{"id": 1}] + [{"id": i, "t0": f"t{i}", "t1": "x", "tneg": "x"}
                                  for i in (25, 50)]
        self.assertEqual(self._query(query.format(
            c=next(iter(colls.values())))), expected)

    def test_cross_type_comparison(self):
        """Test 28: comparisons on `val` holding int / double / string / boolean / null / missing /
        decimal return the same ids in every encoding and as the same predicate on plain JSON
        (use dataset=cross_type)."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, self.encodings)
        plain = json.dumps([{"id": i, **d}
                           for i, d in enumerate(fx.CROSS_TYPE_REF, 1)])
        for pred in ("= 25", "= 25.0", '= "25"', "= true", "> 20", "< 15", "BETWEEN 20 AND 30",
                     'IN [25, "25", true]', "IS NULL", "IS MISSING", "= 5.5",
                     "= 9007199254740993"):
            query = f"SELECT VALUE e.id FROM {{c}} e WHERE e.payload.val {pred} ORDER BY e.id"
            self._assert_same(colls, query)
            expected = self._query(
                f"SELECT VALUE e.id FROM {plain} AS e WHERE e.val {pred} ORDER BY e.id")
            actual = self._query(query.format(c=next(iter(colls.values()))))
            self.assertEqual(actual, expected,
                             f"val {pred}: {actual} != plain {expected}")

    # ---- Tests 34-40: variantDepth (one function, one conf line per table) --------------
    def test_variant_depth(self):
        """Tests 34-40: a value with N nested object levels (dataset=nest_N) is readable when
        variantDepth >= N (default 500) and fails with 24086 otherwise; invalid values fail the
        DDL. Each case runs on a collection and its no-pushdown twin. Fails until the
        off-by-one is fixed (nest_3 with variantDepth=3 is rejected today)."""
        cases = _parse_kv(self.input.param("cases", ""))
        levels = int(self.dataset.split("_")[1])
        rows = fx.get_rows(self.dataset, self.rows)
        valid = {k: v for k, v in cases.items() if v != "ddl_error"}
        opts = {f"_d{k}": ({} if k == "default"
                           else {"variantDepth": "" if k == "empty" else k}) for k in valid}
        colls = self._load_variant_tables(
            self.dataset, rows, self.encodings, options=opts)
        query = "SELECT VALUE is_object(e.payload) FROM {c} e"
        doc = 1
        for _ in range(levels):
            doc = {"a": doc}
        for enc in self.encodings:
            for key, outcome in valid.items():
                limit = int(key) if key.isdigit() else 500
                for suffix in ("", "_nopd"):
                    coll = colls[f"{enc}_d{key}{suffix}"]
                    if outcome == "rows":
                        self.assertEqual(self._query(
                            query.format(c=coll)), [True], coll)
                        # deep values stay out of Python (recursion)
                        if levels <= 10:
                            self.assertEqual(self._query(
                                f"SELECT e.id, e.payload FROM {coll} e"),
                                [{"id": 1, "payload": doc}], coll)
                    else:
                        self._expect_query_error(query.format(c=coll), [
                            24086, f"maximum supported depth of {limit}"])
        table = fx.table_name(self.dataset, self.encodings[0])
        for n, key in enumerate(k for k, v in cases.items() if v == "ddl_error"):
            for suffix, nopd in (("", {}), ("_nopd", self.NO_PUSHDOWN)):
                name = f"ev_{table}_bad{n}{suffix}"
                self._create_collection(name, table, {"variantDepth": key, **nopd},
                                        expect_error="variantDepth")
                self._expect_query_error(
                    f"SELECT VALUE COUNT(*) FROM {name}", 24045)

    def test_variant_depth_numeric(self):
        """MB-75388: a numeric (non-string) variantDepth in the DDL is accepted and applied
        (use dataset=nest_3, encodings=serialized). Fails on builds before 3.1.0-1113."""
        rows = fx.get_rows(self.dataset, self.rows)
        self._load_variant_tables(self.dataset, rows, ["serialized"])
        table = fx.table_name(self.dataset, "serialized")
        query = "SELECT VALUE is_object(e.payload) FROM {c} e"
        self._create_collection("ev_depth_num_ok", table, {"variantDepth": 3})
        self.assertEqual(self._query(
            query.format(c="ev_depth_num_ok")), [True])
        self._create_collection("ev_depth_num_low", table, {"variantDepth": 2})
        self._expect_query_error(query.format(c="ev_depth_num_low"), [
            24086, "maximum supported depth of 2"])

    def test_unknown_collection_option(self):
        """MB-75388: an unknown option name fails the DDL naming the option
        (use dataset=nest_3, encodings=serialized). Fails on builds before 3.1.0-1113."""
        rows = fx.get_rows(self.dataset, self.rows)
        self._load_variant_tables(self.dataset, rows, ["serialized"])
        table = fx.table_name(self.dataset, "serialized")
        self._create_collection("ev_unknown_opt", table, {"variantDepht": "3"},
                                expect_error="variantDepht")

    # ---- Tests 56, 57, 59: stats pushdown and invalid pushdown flag (one key case each) ---
    def test_stats_unbounded_files_not_skipped(self):
        """Test 56 (use dataset=stats_buckets): 7 one-row files, bucket = 0..6; files 5-7
        (serialized, metrics none, metrics counts) have no bounds. `bucket = 4` (id 5, in a
        serialized file) must return [5] from the default and twin collections; the default
        reads only the 3 unbounded files (bounded files 1-4 skipped), the twin reads all 7."""
        encs = ["full_shred"] * 4 + ["serialized",
                                     "shred_metrics_none", "shred_metrics_counts"]
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(self.dataset, rows, encs, mixed=True)
        query = "SELECT VALUE e.id FROM {c} e WHERE e.payload.bucket = 4 ORDER BY e.id"
        actual, files = self._query_with_objects(
            query.format(c=colls["mixed"]))
        twin, twin_files = self._query_with_objects(
            query.format(c=colls["mixed_nopd"]))
        self.assertEqual(actual, [5], f"default rows {actual}")
        self.assertEqual(twin, actual, f"twin rows {twin} != default {actual}")
        self.assertEqual(
            files, 3, f"default processedObjects {files}, expected 3 unbounded files")
        self.assertEqual(
            twin_files, 7, f"twin processedObjects {twin_files}, expected 7")

    def test_stats_literal_types(self):
        """Test 57 (use dataset=stats_types): a date literal prunes files. `dt >= date(..)`
        returns the same rows as the twin and the default reads only the 3 matching files."""
        rows = fx.get_rows(self.dataset, self.rows)
        colls = self._load_variant_tables(
            self.dataset, rows, ["full_shred"] * 5, mixed=True)
        query = 'SELECT VALUE e.id FROM {c} e WHERE e.payload.`dt` >= date("2024-01-01") ORDER BY e.id'
        actual, files = self._query_with_objects(
            query.format(c=colls["mixed"]))
        twin, _ = self._query_with_objects(query.format(c=colls["mixed_nopd"]))
        self.assertEqual(actual, twin, f"default {actual} != twin {twin}")
        self.assertEqual(
            files, 3, f"date literal pruning: processedObjects {files}, expected 3")

    def test_invalid_pushdown_flag(self):
        """Test 59: a non-boolean pushdown flag value fails the DDL naming the option
        (use dataset=shapes, encodings=serialized)."""
        self._load_variant_tables(self.dataset, fx.get_rows(
            self.dataset, self.rows), ["serialized"])
        table = fx.table_name(self.dataset, "serialized")
        self._create_collection("ev_bad_flag", table, {"variantProjectionPushdown": "ture"},
                                expect_error=[21008, "variantProjectionPushdown"])

    # ---- Tests 41, 45, 46, 48, 50: Iceberg features + VARIANT (one key case each) -------------
    def test_equality_delete(self):
        """Test 41: equality delete on id (ids 1-3 of 20) on a variant table; default, twin and the
        delete-free oracle return the same rows; ids 1-3 are gone."""
        self._setup_spark()
        t, oracle = fx.write_eq_delete_table(
            self.spark, self.catalog_type, self.iceberg_base.database_name, fx.table_name("eq_delete", "int"))
        colls = self._create_collections({"eq": t, "oracle": oracle}, 17)
        query = 'SELECT t.id, t.v.a AS a FROM {c} t WHERE t.v.a = "a" || to_string(t.id) ORDER BY t.id'
        self._assert_same(colls, query)
        ids = [r["id"] for r in self._query(query.format(c=colls["eq"]))]
        self.assertEqual(ids, list(range(4, 21)), f"surviving ids {ids}")

    def test_time_travel(self):
        """Test 45: a collection pinned to snapshot 1 returns the original 3 rows (s=1); the
        current collection returns the updated rows (ids 1-3 s=3); each equals its twin."""
        self._setup_spark()
        t, snaps = fx.write_time_travel_table(
            self.spark, self.catalog_type, self.iceberg_base.database_name, fx.table_name("time_travel", "v"))
        colls = self._create_collections(
            {"tt": t}, None, {"": {}, "_s1": {"snapshotId": str(snaps[0])}})
        query = "SELECT t.id, t.v.s AS s, t.v.x AS x FROM {c} t ORDER BY t.id"
        self._assert_same({k: colls[k]
                          for k in ("tt_s1", "tt_s1_nopd")}, query)
        self._assert_same({k: colls[k] for k in ("tt", "tt_nopd")}, query)
        old = self._query(query.format(c=colls["tt_s1"]))
        self.assertEqual(old, [{"id": i, "s": 1, "x": f"one{i}"}
                         for i in (1, 2, 3)])
        now = self._query(query.format(c=colls["tt"]))
        self.assertEqual([(r["id"], r["s"]) for r in now],
                         [(1, 3), (2, 3), (3, 3), (4, 2), (5, 2), (6, 2)])

    def test_schema_evolution_add_variant(self):
        """Test 46: rows written before the VARIANT column was added read payload.a as null,
        later rows return their value; default equals the twin."""
        self._setup_spark()
        t = fx.write_evolution_table(
            self.spark, self.catalog_type, self.iceberg_base.database_name, fx.table_name("evolution", "add"))
        colls = self._create_collections({"evo": t}, 6)
        query = "SELECT t.id, t.payload.a AS a FROM {c} t ORDER BY t.id"
        self._assert_same(colls, query)
        rows = self._query(query.format(c=colls["evo"]))
        self.assertEqual([(r["id"], r.get("a")) for r in rows],
                         [(1, None), (2, None), (3, None), (4, 4), (5, 5), (6, 6)])

    def test_rename_then_reuse_variant_column_name(self):
        """Scenario 1: a variant column renamed to b, then a new variant column added under the old name
        a. Reading b.x, b.w and a.y together must return the old rows' b values, same as the twin."""
        self._setup_spark()
        t = fx.write_rename_table(
            self.spark, self.catalog_type, self.iceberg_base.database_name, fx.table_name("rename", "reuse"))
        colls = self._create_collections({"ren": t}, 6)
        query = "SELECT t.id, t.b.x AS x, t.b.w AS w, t.a.y AS y FROM {c} t ORDER BY t.id"
        self._assert_same(colls, query)
        rows = self._query(query.format(c=colls["ren"]))
        self.assertEqual([(r["id"], r.get("x"), r.get("w"), r.get("y")) for r in rows],
                         [(1, 1, "old1", None), (2, 2, "old2", None), (3, 3, "old3", None),
                          (4, 4, "new4", 40), (5, 5, "new5", 50), (6, 6, "new6", 60)])

    def test_partitioned_table(self):
        """Test 48: a partition filter plus a variant predicate returns the right ids and the same
        rows as the twin."""
        self._setup_spark()
        t = fx.write_partitioned_table(
            self.spark, self.catalog_type, self.iceberg_base.database_name, fx.table_name("partitioned", "v"))
        colls = self._create_collections({"part": t}, 30)
        query = "SELECT VALUE t.id FROM {c} t WHERE t.grp = 1 AND t.payload.a > 10 ORDER BY t.id"
        self._assert_same(colls, query)
        self.assertEqual(self._query(query.format(c=colls["part"])), [
                         13, 16, 19, 22, 25, 28])

    def test_variant_in_complex_types(self):
        """Test 50: VARIANT inside struct, list and map reads the same from serialized and shredded
        tables and from their twins."""
        self._setup_spark()
        tables = fx.write_complex_tables(
            self.spark, self.catalog_type, self.iceberg_base.database_name, fx.table_name("complex", "v"))
        colls = self._create_collections(tables, 3)
        for query in ("SELECT t.id, t.s.v.a AS a FROM {c} t ORDER BY t.id",
                      "SELECT t.id, t.l[0].a AS a FROM {c} t ORDER BY t.id",
                      "SELECT t.id, me.`value`.a AS a FROM {c} t UNNEST t.m me ORDER BY t.id",
                      "SELECT t.id, x.a AS a FROM {c} t UNNEST t.l x ORDER BY t.id, x.a"):
            self._assert_same(colls, query)
        got = self._query(
            "SELECT t.id, t.s.v.a AS a FROM {c} t ORDER BY t.id".format(c=colls["ser"]))
        self.assertEqual(got, [{"id": i, "a": i} for i in (1, 2, 3)])

    def test_geometry_column_rejected(self):
        """A GEOMETRY column is rejected naming the column (24337), on the default collection and
        on the twin; the collection itself and COUNT(*) still work."""
        self._setup_spark()
        table = fx.write_geometry_table(
            self.spark, self.catalog_type, self.iceberg_base.database_name, fx.table_name("geo", "geometry"))
        colls = self._create_collections({"geo": table}, 0)
        for coll in colls.values():
            self._expect_query_error(
                f"SELECT t.* FROM {coll} t;", [24337, "'g'"])
