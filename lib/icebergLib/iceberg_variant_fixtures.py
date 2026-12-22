"""
Fixture library for Analytics Iceberg VARIANT testing.

Layers:
  1. Logical datasets  - DATASETS: name -> fn(n) -> [(id, python_value | SQL_NULL)]
  2. Encodings         - ENCODINGS: how the same logical data is physically written
  3. Writer            - write_variant_table(): Spark 4.1 + Iceberg >= 1.11 (format-version 3)

Requires Spark >= 4.1 (VARIANT + shredded writes).
Extra table properties can be passed to tune shredding (see Iceberg docs).
"""
import json
import uuid


class _SqlNull:
    """Marker: SQL NULL in the VARIANT column (vs. a JSON/variant null)."""

    def __repr__(self):
        return "SQL_NULL"


SQL_NULL = _SqlNull()

# Table property that turns shredded VARIANT writes on/off (Iceberg >= 1.11, Spark >= 4.1).
SHRED_PROP = "write.parquet.shred-variants"

# encoding -> table properties. Shredding is switched on/off with SHRED_PROP; which fields get
# typed columns is inferred from the data. A field with conflicting types across rows (e.g.
# `amount` = 99 in one row, "free" in another) cannot get one typed column and stays in the
# residual, which is what makes a file *partially* shredded (see profiles.amount).
ENCODINGS = {
    "serialized": {SHRED_PROP: "false"},
    "full_shred": {SHRED_PROP: "true"},
    "partial_shred": {SHRED_PROP: "true"},
}

# Used only with --mixed: shredded files written with a different Iceberg metrics mode, so the
# file publishes no bounds (stats pushdown tests). The property sticks for later appends.
_ALL_ENCODINGS = {**ENCODINGS,
                  "shred_metrics_none": {SHRED_PROP: "true", "write.metadata.metrics.default": "none"},
                  "shred_metrics_counts": {SHRED_PROP: "true", "write.metadata.metrics.default": "counts"}}


def _shapes(n=None):
    """Heterogeneous top-level shapes (test plan: shape variety / null handling / nesting)."""
    return [
        (1, 42),
        (2, "str"),
        (3, {"user": "alice", "age": 30, "geo": {
         "lat": 1.5, "lng": 2.5}, "tags": ["a", "b"]}),
        (4, [10, "twenty", True, None, {"k": 1}, [1, 2]]),
        (5, None),            # variant null (JSON null)
        (6, SQL_NULL),        # SQL NULL column value
        (7, {}),
        (8, []),
        (9, ""),
        (10, 3.14),
        (11, True),
        (12, {"a": [{"b": {"c": 1}}]}),
        (13, [{"x": 1}, {"x": 2}]),
        (14, [[1, 2], [3]]),
    ]


def _profiles(n=100):
    """Uniform objects: user/age/active always present; geo and tags only in a minority of
    rows so they are natural candidates for the residual (partial shredding)."""
    rows = []
    for i in range(1, n + 1):
        doc = {"user": f"user{i}", "age": 20 + i % 50, "active": i % 2 == 0,
               "country": ["IN", "US", "DE"][i % 3],
               # number in most rows, string in some -> conflicting types -> residual
               "amount": "free" if i % 10 == 3 else 99 + i}
        if i % 10 == 0:
            doc["geo"] = {"lat": i / 10.0, "lng": -i / 10.0}
        if i % 25 == 0:
            doc["tags"] = [f"t{i}", "x"]
        rows.append((i, doc))
    return rows


def _partial_few(n=100):
    """Test 4: only user+age can be typed; every other field has conflicting types
    across rows (within the first 3 rows, so inference sees the conflict)."""
    rows = []
    for i in range(1, n + 1):
        rows.append((i, {
            "user": f"user{i}",
            "age": 20 + i % 50,
            # string vs bool
            "active": "yes" if i % 3 == 1 else (i % 2 == 0),
            # int vs string
            "country": 7 if i % 3 == 2 else ["IN", "US", "DE"][i % 3],
            "score": "n/a" if i % 3 == 0 else i * 1.5,           # string vs double
            # object vs string
            "plan": {"tier": i} if i % 3 == 1 else "gold",
        }))
    return rows


def _nested_geo_residual(n=100):
    """Test 5a: user/age/tags typed; geo is an object in 2/3 of rows, a string in 1/3,
    so the whole geo subtree stays in the residual."""
    rows = []
    for i in range(1, n + 1):
        geo = "unknown" if i % 3 == 0 else {
            "lat": (i % 90) / 10.0, "lng": -(i % 90) / 10.0}
        rows.append((i, {"user": f"user{i}", "age": 20 + i % 50, "geo": geo,
                         "tags": [f"t{i}", "x"]}))
    return rows


def _nested_tags_residual(n=100):
    """Test 5b: geo is always an object (shredded); tags is a list in 2/3 of rows, a string
    in 1/3, so tags stays in the residual."""
    rows = []
    for i in range(1, n + 1):
        tags = "none" if i % 3 == 0 else [f"t{i}", "x"]
        rows.append((i, {"user": f"user{i}", "age": 20 + i % 50,
                         "geo": {"lat": (i % 90) / 10.0, "lng": -(i % 90) / 10.0},
                         "tags": tags}))
    return rows


def _varying_subset(n=999):
    """Test 6: 3 files (chunked like write_mixed_table); keys F1 {a,b}, F2 {c}, F3 {a,c,d}."""
    third = -(-n // 3)
    docs = [{"a": 0, "b": ""}, {"c": 0}, {"a": 0, "c": 0, "d": ""}]
    rows = []
    for i in range(1, n + 1):
        d = dict(docs[(i - 1) // third])
        d.update({k: i if k == "a" else i * 2 if k ==
                 "c" else f"{k}{i}" for k in d})
        rows.append((i, d))
    return rows


def _age_mismatch(n=1000):
    """Test 7: age is an int in 70% of rows, a string / double / JSON null in 10% each."""
    return [(i, {"user": f"user{i}",
                 "age": {1: str(i % 100), 2: i % 100 + 0.5, 3: None}.get(i % 10, i % 100)})
            for i in range(1, n + 1)]


def _age_predicates(n=None):
    """Test 8: 3 files of 8 rows. F1 typed ages 10..20 + residual "40" / 45.5 / null,
    F2 typed 50,60, F3 has no age."""
    ages = [10, 20, 10, 20, 20, "40", 45.5, None] + [50, 60] * 4
    return ([(i, {"user": f"u{i}", "age": a}) for i, a in enumerate(ages, 1)]
            + [(i, {"user": f"u{i}"}) for i in range(17, 25)])


def _empty_typed(n=None):
    """Test 9: 3 files of 6 rows. F1 objects with age, F2 no objects (nothing to shred),
    F3 objects where age is missing in every row."""
    return ([(i, {"user": f"u{i}", "age": i * 10}) for i in range(1, 7)]
            + [(7, 42), (8, "s"), (9, [1, 2]),
                (10, True), (11, None), (12, SQL_NULL)]
            + [(i, {"user": f"u{i}"}) for i in range(13, 18)] + [(18, {})])


class _Sql(str):
    """Marker: a Spark SQL expression yielding the VARIANT (for types JSON can't express)."""


# Spark 4.0 can't write VARIANT time, uuid or nanosecond timestamps.
_TYPED = {
    "bool_true": "true", "bool_false": "false",
    "i8_min": "CAST(-128 AS TINYINT)", "i8_max": "CAST(127 AS TINYINT)",
    "i16_min": "CAST(-32768 AS SMALLINT)", "i16_max": "CAST(32767 AS SMALLINT)",
    "i32_min": "CAST(-2147483648 AS INT)", "i32_max": "CAST(2147483647 AS INT)",
    "i64_min": "CAST(-9223372036854775808 AS BIGINT)",
    "i64_max": "CAST(9223372036854775807 AS BIGINT)",
    "zero": "CAST(0 AS TINYINT)", "negative": "CAST(-5 AS SMALLINT)",
    "float": "CAST(1.5 AS FLOAT)", "double": "CAST(3.141592653589793 AS DOUBLE)",
    "decimal4": "CAST(99.99 AS DECIMAL(4,2))",
    "decimal8": "CAST(1234567890.12345678 AS DECIMAL(18,8))",
    "decimal16": "CAST(12345678901234567890.123456789012345678 AS DECIMAL(38,18))",
    "str_empty": "''", "str_unicode": "'h\u00e9llo \u4e16\u754c \U0001F600'",
    "str_long": "repeat('x', 1000)",
    "binary": "X'DEADBEEF'", "date": "DATE'2024-02-29'",
    "timestamp_tz": "TIMESTAMP'2024-02-29 12:34:56.123456+00:00'",
    "timestamp_ntz": "TIMESTAMP_NTZ'2024-02-29 12:34:56.123456'",
}


def _deep_nested(n=100):
    """Tests 22/24/25: a.b.c three levels deep; every 10th row has no `c`, every 20th row has a
    scalar `a` (absent / non-object paths)."""
    rows = []
    for i in range(1, n + 1):
        a = 5 if i % 20 == 0 else {"b": {"d": "x"}} if i % 10 == 0 else {
            "b": {"c": i, "d": "x"}}
        rows.append((i, {"user": f"user{i}", "a": a, "k": i}))
    return rows


def _cross_type(n=None):
    """Test 28: `val` holds int / double / string / boolean / null / missing / decimal in
    separate rows; ints dominate so shredded files type val as INT and the rest sit in the
    residual."""
    def obj(e): return _Sql(f"to_variant_object(named_struct('val', {e}))")
    rows = [obj("CAST(25 AS INT)"), obj("CAST(25.0 AS DOUBLE)"), obj("'25'"), obj("true"),
            _Sql("parse_json('{\"val\": null}')"),
            _Sql("to_variant_object(named_struct('other', 1))"),
            obj("CAST(25.00 AS DECIMAL(4,2))")]
    rows += [obj(f"CAST({v} AS INT)") for v in (15, 20, 26, 30, 100, -5)]
    return [(i, r) for i, r in enumerate(rows, 1)]


# The same values as plain JSON (decimal 25.00 reads back as the double 25.0); the oracle for Test 28.
CROSS_TYPE_REF = [{"val": 25}, {"val": 25.0}, {"val": "25"}, {"val": True}, {"val": None},
                  {"other": 1}, {"val": 25.0}] + [{"val": v} for v in (15, 20, 26, 30, 100, -5)]


def _nested(depth):
    """variantDepth tests: one row, `depth` object levels ({"a":{"a":...1}}). Spark parses up to
    1000 levels (1001 is rejected by the writer)."""
    return lambda n=None: [(1, _Sql("parse_json('" + '{"a":' * depth + "1" + "}" * depth + "')"))]


def _stats_buckets(n=None):
    """Test 56: filter field `bucket` 0..6, one row per file when written with --mixed and 7
    encodings (see test plan: F0-F3 shredded, F4 serialized, F5 metrics none, F6 counts)."""
    return [(i + 1, {"name": f"n{i}", "bucket": i}) for i in range(7)]


def _stats_types(n=None):
    """Test 57: one row per file (write --mixed with one encoding per row); every field is a
    different Parquet type so bounds differ per file. Strings share a 16-char prefix (Iceberg
    truncates string bounds to 16 chars); `l` is beyond double precision; `d` has NaN, -0.0, 0.0."""
    pre = "a" * 16
    vals = [  # i, l, d, s, b, dt, ts, dec
        ("1", "1", "CAST(1.5 AS DOUBLE)",
         f"'{pre}A'", "true", "2024-01-01", "2024-02-04 12:00:00", "3.14"),
        ("5", "9007199254740993", "CAST(3.0 AS DOUBLE)",
         f"'{pre}B'", "false", "2024-06-01", "2024-02-04 12:00:01", "3.15"),
        ("9", "9007199254740992", "CAST('NaN' AS DOUBLE)",
         f"'{pre}C'", "true", "2025-01-01", "2024-03-01 00:00:00", "0.00"),
        ("5", "-1", "-CAST(0.0 AS DOUBLE)", "'b'", "false",
         "2023-12-31", "2023-01-01 00:00:00", "-3.14"),
        ("100", "0", "CAST(0.0 AS DOUBLE)", "''", "true", "1970-01-01", "1970-01-01 00:00:00", "99.99")]
    return [(n, _Sql("to_variant_object(named_struct("
                     f"'i', CAST({i} AS INT), 'l', CAST({l} AS BIGINT), 'd', {d}, 's', {sv}, "
                     f"'b', {b}, 'dt', DATE'{dt}', 'ts', TIMESTAMP'{ts}+00:00', "
                     f"'dec', CAST({dec} AS DECIMAL(5,2))))"))
            for n, (i, l, d, sv, b, dt, ts, dec) in enumerate(vals, 1)]


def _whole_variant(n=None):
    """Test 58: nested objects / arrays referenced as a whole and by overlapping paths."""
    return [(1, {"a": {"b": 1, "c": "x"}, "arr": [{"x": 1}, {"x": 2}], "k": 5}),
            (2, {"a": {"b": 2}, "arr": [], "k": 6}),
            (3, {"k": 7})]


def _all_types_object(n=None):
    """Test 10: row 1 = object with every writable type as a field; row 2 = same keys, all null."""
    fields = {**_TYPED, "variant_null": "parse_json('null')",
              "nested_object": "named_struct('x', 1, 'y', named_struct('z', 'deep'))",
              "array": "array(1, 2, 3)",
              "mixed_array": "parse_json('[1, \"a\", true, null, {\"k\": 1}]')"}
    obj = _Sql("to_variant_object(named_struct(" + ", ".join(
        f"'{k}', {v}" for k, v in fields.items()) + "))")
    return [(1, obj), (2, _Sql(f"parse_json('{json.dumps(dict.fromkeys(fields))}')"))]


def _all_types_toplevel(n=None):
    """Test 11: one row per type, the whole payload is a single value."""
    exprs = ["parse_json('null')", *[f"CAST({v} AS VARIANT)" for v in _TYPED.values()],
             "CAST(array(1, 2, 3) AS VARIANT)", "parse_json('[1, \"a\", true, null]')",
             "to_variant_object(named_struct('x', 1, 'y', 'z'))"]
    return [(i, _Sql(e)) for i, e in enumerate(exprs, 1)]


DATASETS = {"shapes": _shapes, "profiles": _profiles, "partial_few": _partial_few,
            "nested_geo_residual": _nested_geo_residual,
            "nested_tags_residual": _nested_tags_residual,
            "varying_subset": _varying_subset, "age_mismatch": _age_mismatch,
            "age_predicates": _age_predicates, "empty_typed": _empty_typed,
            "deep_nested": _deep_nested, "stats_buckets": _stats_buckets,
            "stats_types": _stats_types, "whole_variant": _whole_variant,
            **{f"nest_{d}": _nested(d) for d in (0, 1, 2, 3, 499, 500, 501, 999, 1000)}, "cross_type": _cross_type,
            "all_types_object": _all_types_object, "all_types_toplevel": _all_types_toplevel}


def get_rows(dataset, n=100):
    return DATASETS[dataset](n)


def table_name(dataset, encoding):
    return f"variant_{dataset}_{encoding}"


def _insert(spark, fq, rows):
    """Append rows as one data file (repartition(1))."""
    if isinstance(rows[0][1], _Sql):    # typed values JSON can't express
        sel = " UNION ALL ".join(
            f"SELECT {i} AS id, {v} AS payload" for i, v in rows)
        spark.sql(
            f"INSERT INTO {fq} SELECT /*+ REPARTITION(1) */ id, payload FROM ({sel})")
        return
    data = [(i, None if v is SQL_NULL else json.dumps(v)) for i, v in rows]
    spark.createDataFrame(data, "id INT, js STRING").repartition(1) \
        .createOrReplaceTempView("_variant_src")
    spark.sql(f"INSERT INTO {fq} SELECT id, parse_json(js) FROM _variant_src")


def _props_sql(props):
    return ", ".join(f"'{k}'='{v}'" for k, v in props.items())


def write_variant_table(spark, catalog, namespace, table, rows, encoding, extra_props=None):
    """(Re)create `table` with (id INT, payload VARIANT) and load `rows` using `encoding`."""
    fq = f"{catalog}.{namespace}.{table}"
    props = {"format-version": "3", **_ALL_ENCODINGS[encoding]}
    if encoding != "serialized":
        props.update(extra_props or {})
    spark.sql(f"DROP TABLE IF EXISTS {fq}")
    spark.sql(f"CREATE TABLE {fq} (id INT, payload VARIANT) USING iceberg "
              f"TBLPROPERTIES ({_props_sql(props)})")
    _insert(spark, fq, rows)
    return fq


def write_mixed_table(spark, catalog, namespace, table, rows, encodings, extra_props=None):
    """One table, one data file per encoding: `rows` is split into len(encodings) chunks and
    each chunk is appended after switching the shredding property (test plan case 3)."""
    fq = f"{catalog}.{namespace}.{table}"
    chunk = -(-len(rows) // len(encodings))
    spark.sql(f"DROP TABLE IF EXISTS {fq}")
    created = False
    for n, enc in enumerate(encodings):
        part = rows[n * chunk:(n + 1) * chunk]
        if not part:
            continue
        props = dict(_ALL_ENCODINGS[enc])
        if enc != "serialized":
            props.update(extra_props or {})
        if not created:
            spark.sql(f"CREATE TABLE {fq} (id INT, payload VARIANT) USING iceberg "
                      f"TBLPROPERTIES ('format-version'='3', {_props_sql(props)})")
            created = True
        else:
            spark.sql(
                f"ALTER TABLE {fq} SET TBLPROPERTIES ({_props_sql(props)})")
        _insert(spark, fq, part)
    return fq


# ---- Iceberg-feature tables (tests 41, 45, 46, 48, 50) ---------------------------------------
def _v3(shred=True, extra=""):
    return (f"TBLPROPERTIES ('format-version'='3', '{SHRED_PROP}'='{str(shred).lower()}'"
            f"{', ' + extra if extra else ''})")


def _insert_select(spark, fq, select):
    spark.sql(
        f"INSERT INTO {fq} SELECT /*+ REPARTITION(1) */ * FROM ({select})")


def _equality_delete(spark, fq, column, values):
    """Equality delete file through the Iceberg Java API (Spark SQL cannot write them)."""
    j = spark._jvm
    table = j.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, fq)
    schema = table.schema()
    ids = spark._sc._gateway.new_array(j.int, 1)
    ids[0] = schema.findField(column).fieldId()
    cols = j.java.util.ArrayList()
    cols.add(column)
    del_schema = schema.select(cols)
    builder = getattr(j, "org.apache.iceberg.data.GenericFileWriterFactory$Builder")
    factory = builder(table).equalityFieldIds(ids).equalityDeleteRowSchema(del_schema).build()
    out = j.org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(
        table.io().newOutputFile(f"{table.location()}/data/eqdel-{uuid.uuid4()}.parquet"))
    w = factory.newEqualityDeleteWriter(out, table.spec(), None)
    rec = j.org.apache.iceberg.data.GenericRecord.create(del_schema)
    for v in values:
        rec.setField(column, v)
        w.write(rec)
    w.close()
    table.newRowDelta().addDeletes(w.toDeleteFile()).commit()


def write_eq_delete_table(spark, catalog, namespace, table, deleted=(1, 2, 3)):
    """Test 41: ids 1-10 and 11-20 in two data files, an equality delete on `id` removing
    `deleted` (all in file 1), plus a delete-free copy `<table>_oracle`. Returns (table, oracle)."""
    fq, oracle = f"{catalog}.{namespace}.{table}", f"{catalog}.{namespace}.{table}_oracle"
    for t in (fq, oracle):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
        spark.sql(
            f"CREATE TABLE {t} (id INT, v VARIANT) USING iceberg {_v3()}")
    for lo in (1, 11):
        _insert_select(spark, fq, "SELECT CAST(id AS INT) id, parse_json(concat('{\"a\":\"a',id,'\"}')) v "
                                  f"FROM range({lo},{lo + 10})")
    _equality_delete(spark, fq, "id", list(deleted))
    # surviving rows, no deletes
    spark.sql(f"INSERT INTO {oracle} SELECT * FROM {fq}")
    return table, f"{table}_oracle"


def write_time_travel_table(spark, catalog, namespace, table):
    """Test 45: 3 snapshots (ids 1-3 s=1; + ids 4-6 s=2; UPDATE ids 1-3 to s=3).
    Returns (table, [snapshot ids oldest first])."""
    fq = f"{catalog}.{namespace}.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {fq}")
    # Iceberg 1.12.0's vectorized reader fails on shredded VARIANT, which the UPDATE reads
    no_vec = "'read.parquet.vectorization.enabled'='false'"
    spark.sql(f"CREATE TABLE {fq} (id INT, v VARIANT) USING iceberg {_v3(extra=no_vec)}")
    _insert_select(
        spark, fq, "SELECT CAST(id AS INT) id, parse_json(concat('{\"s\":1,\"x\":\"one',id,'\"}')) v FROM range(1,4)")
    _insert_select(
        spark, fq, "SELECT CAST(id AS INT) id, parse_json(concat('{\"s\":2,\"x\":\"two',id,'\"}')) v FROM range(4,7)")
    spark.sql(
        f"UPDATE {fq} SET v = parse_json('{{\"s\":3,\"x\":\"three\"}}') WHERE id <= 3")
    snaps = spark.sql(
        f"SELECT snapshot_id FROM {fq}.snapshots ORDER BY committed_at").collect()
    return table, [r.snapshot_id for r in snaps]


def write_evolution_table(spark, catalog, namespace, table):
    """Test 46: ids 1-3 written before the VARIANT column `payload` was added; ids 4-6 have
    payload {"a": id}."""
    fq = f"{catalog}.{namespace}.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {fq}")
    spark.sql(f"CREATE TABLE {fq} (id INT, name STRING) USING iceberg {_v3()}")
    _insert_select(
        spark, fq, "SELECT CAST(id AS INT) id, concat('n',id) name FROM range(1,4)")
    spark.sql(f"ALTER TABLE {fq} ADD COLUMN payload VARIANT")
    _insert_select(
        spark, fq, "SELECT CAST(id AS INT) id, concat('n',id) name, parse_json(concat('{\"a\":',id,'}')) payload FROM range(4,7)")
    return table


def write_rename_table(spark, catalog, namespace, table):
    """Scenario 1: ids 1-3 written with shredded VARIANT `a` {x, w}; then `a` is renamed to `b` and a NEW
    VARIANT `a` is added; ids 4-6 have b {x, w} and a {y}. The old files keep a Parquet group named `a`
    that is now `b`."""
    fq = f"{catalog}.{namespace}.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {fq}")
    spark.sql(f"CREATE TABLE {fq} (id INT, a VARIANT) USING iceberg {_v3()}")
    _insert_select(
        spark, fq, "SELECT CAST(id AS INT) id, parse_json(concat('{\"x\":', id, ',\"w\":\"old', id, '\"}')) a FROM range(1,4)")
    spark.sql(f"ALTER TABLE {fq} RENAME COLUMN a TO b")
    spark.sql(f"ALTER TABLE {fq} ADD COLUMN a VARIANT")
    _insert_select(
        spark, fq, "SELECT CAST(id AS INT) id, parse_json(concat('{\"x\":', id, ',\"w\":\"new', id, '\"}')) b, "
                   "parse_json(concat('{\"y\":', id * 10, '}')) a FROM range(4,7)")
    return table


def write_partitioned_table(spark, catalog, namespace, table):
    """Test 48: ids 1-30, grp = id % 3, payload {"a": id}; partitioned by grp and bucket(2, id)."""
    fq = f"{catalog}.{namespace}.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {fq}")
    spark.sql(f"CREATE TABLE {fq} (id INT, grp INT, payload VARIANT) USING iceberg "
              f"PARTITIONED BY (grp, bucket(2, id)) {_v3()}")
    spark.sql(f"INSERT INTO {fq} SELECT CAST(id AS INT), CAST(id % 3 AS INT), "
              "parse_json(concat('{\"a\":',id,'}')) FROM range(1,31)")
    return table


def write_complex_tables(spark, catalog, namespace, table):
    """Test 50: VARIANT inside struct / list / map, ids 1-3 ({"a": id}); serialized and shredded
    copies. Returns {"ser": table, "full": table}."""
    out = {}
    for enc, shred in (("ser", False), ("full", True)):
        name = f"{table}_{enc}"
        fq = f"{catalog}.{namespace}.{name}"
        spark.sql(f"DROP TABLE IF EXISTS {fq}")
        spark.sql(f"CREATE TABLE {fq} (id INT, s STRUCT<k:INT,v:VARIANT>, l ARRAY<VARIANT>, m MAP<STRING,VARIANT>) "
                  f"USING iceberg {_v3(shred)}")
        spark.sql(f"INSERT INTO {fq} SELECT CAST(id AS INT), named_struct('k', CAST(id AS INT), "
                  "'v', parse_json(concat('{\"a\":',id,'}'))), "
                  "array(parse_json(concat('{\"a\":',id,'}')), parse_json('{\"a\":0}')), "
                  "map('k', parse_json(concat('{\"a\":',id,'}'))) FROM range(1,4)")
        out[enc] = name
    return out


def write_geometry_table(spark, catalog, namespace, table):
    """Test 'GEOMETRY column rejected': an empty (one empty snapshot) v3 table (id INT, g GEOMETRY),
    created through the Iceberg Java API because Spark 4.0 has no geometry type."""
    j, gw = spark._jvm, spark._sc._gateway
    cat = j.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(
        spark._jsparkSession, catalog)
    T = j.org.apache.iceberg.types.Types
    fields = gw.new_array(T.NestedField, 2)
    fields[0] = T.NestedField.optional(1, "id", T.IntegerType.get())
    fields[1] = T.NestedField.optional(2, "g", T.GeometryType.crs84())
    parts = gw.new_array(j.java.lang.String, 2)
    parts[0], parts[1] = namespace, table
    ident = j.org.apache.iceberg.catalog.TableIdentifier.of(parts)
    cat.dropTable(ident)
    props = j.java.util.HashMap()
    props.put("format-version", "3")
    t = cat.createTable(ident, j.org.apache.iceberg.Schema(fields),
                        j.org.apache.iceberg.PartitionSpec.unpartitioned(), props)
    t.newFastAppend().commit()      # Analytics rejects a table with no snapshots
    return table
