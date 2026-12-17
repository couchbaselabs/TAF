"""
Created on 21-November-2026

@author: vaibhav.somasundaram@couchbase.com

Bounded columnar schemas (MB-72487) - Operational Insights on-prem tests.

A column-format collection gives every field name its own column. With
storageColumnCollapseEnabled (default on), an object whose names keep
growing is collapsed into a key/value map, so the column count stops
rising; names seen before the collapse keep their columns (RC-2).

Fixtures are SQL++ SELECT ... FROM range() statements. Most cases write
them to a KV collection (bcs_kv.s.<coll>) with COPY TO KV, and the records
arrive over DCP (link kvlink) in a column dataset and a ROW twin (which
never collapses) that read the same KV collection. KV updates, deletes,
expiry and documents COPY cannot build go through the SDK. The cases in
SQLPP_CASES load standalone collections with SQL++ INSERT instead. Every
result is checked against its expected value and against the twin. Wide
data written before a collapse stays wide: there is no re-shred (RC-5).
Cases that need a setting the build does not expose (the promotion cap)
assert the intended behaviour and fail with a KNOWN ISSUE message.
"""
import functools
import json
import random
import re
import threading
import time
from datetime import datetime

import requests

from awsLib.s3_data_helper import perform_S3_operation
from BucketLib.BucketOperations import BucketHelper
from CbasLib.CBASOperations import CBASHelper
from cb_server_rest_util.analytics.analytics_api import AnalyticsRestAPI
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from TestInput import TestInputSingleton
from cbas_utils.cbas_utils_columnar import CbasUtil as ColumnarCbasUtil
from cbas_utils.cbas_utils_on_prem import CBASRebalanceUtil
from custom_exceptions.exception import ServerUnavailableException
from py_constants import CbServer
from Columnar.onprem.columnar_onprem_base import ColumnarOnPremBase
from sdk_client3 import SDKClient
from shell_util.remote_connection import RemoteMachineShellConnection

DB = "bcs"
SCOPE = "s"
ROW_FORMAT = "row"
COLUMN_FORMAT = "column"
COLLAPSE_KEY = "storageColumnCollapseEnabled"
PAGE_ZERO_KEY = "storagePageZeroWriter"
KV_BUCKET = "bcs_kv"
KV_LINK = "kvlink"
# Cases that load standalone collections with SQL++: an analytics-side
# primary key (5), the SQL++ wide document (11) and SQL++ DML (24-26).
SQLPP_CASES = {5, 11, 24, 25, 26}
# A DCP dataset stores meta() (id, vbid, seq, cas, flags, expiration) as
# six columns in every partition.
DCP_META_COLUMNS = 6
# Case 53: the collapse metrics on each analytics node's stats endpoints,
# the settings that select collections for the per-collection ones, and
# the schema log lines (analytics_storage_debug.log) that name the
# partition and collection of each decision.
STATS_NODE = "/_prometheusMetrics"
STATS_COLLECTION = "/_prometheusMetricsHigh"
METRICS_KEYS = ("ingestionCollectionMetrics",
                "ingestionCollectionMetricsPatterns",
                "ingestionCollectionMetricsLimit")
TRIGGERS = ("rate", "wide_window", "sparsity", "growing_children")
NODE_GAUGES = {"cbas_column_columns_max": "columns",
               "cbas_column_collapsed_objects_max": "objects",
               "cbas_column_schema_max_bytes": "bytes"}
COLLECTION_GAUGES = {"cbas_collection_column_columns": "columns",
                     "cbas_collection_column_collapsed_objects": "objects",
                     "cbas_collection_column_schema_bytes": "bytes"}
SAMPLE = re.compile(r'^(cbas_(?:column|collection_column|ingestion_collection'
                    r'_metrics)_\w+)(?:\{(.*)\})? (\S+)$')
LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')
SCHEMA_LOG = re.compile(
    r"^(\S+) .*?\[\w+:storage/partition_(\d+)/([^/]+)/([^/]+)/([^/]+)/[^\]]*\] "
    r"(collapsing an object node with \d+ children \(([a-z ]+) trigger\)|"
    r"promoting a key out of a collapsed object node|"
    r"keys promoted out of a collapsed object node went cold)")
# Connection failures that happen before a statement reaches the node
DROPPED = (ServerUnavailableException, requests.exceptions.SSLError,
           requests.exceptions.ConnectTimeout)


def _order(extra="", hot='{"sku_HOT": 9}'):
    """Order i: 2 new item names, sku_HOT in 40% and sku_WARM in 20%;
    `extra` adds item entries."""
    hot_part = "CASE WHEN i % 10 < 4 THEN {0} ELSE {{}} END, ".format(hot)
    return ('{"order_id": i, "customer": ["acme","globex","initech"][i % 3], '
            '"total": i % 500, "items": OBJECT_CONCAT({"sku_" || '
            'to_string(100000 + i): 1 + i % 4, "sku_" || to_string(200000 + i):'
            ' 2}, ' + hot_part + 'CASE WHEN i % 10 < 2 THEN {"sku_WARM": 7} '
            'ELSE {} END' + extra + ')}')


def _promo(p40='{"p40": 1}'):
    """Names added only from order 3000, after the collapse (RC-2)."""
    parts = [(40, p40), (31, '{"p31": 1}'), (30, '{"p30": 1}'),
             (29, '{"p29": 1}'), (20, '{"p20": 1}')]
    return "".join(
        ", CASE WHEN i >= 3000 AND i % 100 < {0} THEN {1} ELSE {{}} END"
        .format(pct, obj) for pct, obj in parts if obj)


def _fixture(pk, doc, size=1000, batches=10, row_doc=None, after=()):
    """Batch b selects ids b*size .. b*size+size-1; "row" selects all of
    them, for a SQL++ twin. "after" holds lists of documents written once
    the batches are in."""
    return {
        "pk": pk, "batches": list(range(batches)), "after": list(after),
        "batch": "WITH b AS {b} SELECT VALUE " + doc
                 + " FROM range(b*{0}, b*{0} + {1}) AS i".format(size, size - 1),
        "row": "SELECT VALUE " + (row_doc or doc)
               + " FROM range(0, {0}) AS i".format(size * batches - 1),
    }


ORDER = _order()
HOT_NAMES = (', CASE WHEN i >= 3000 THEN OBJECT_CONCAT((SELECT VALUE {"hot_" '
             '|| lpad(to_string(n), 2, "0"): 1} FROM range(0, 49) AS n WHERE '
             '(i + n) % 2 = 0)) ELSE {} END')
ADC_DOC = ('{"id": i, "f1": i, "f2": "x", "SecureBank": ["plain-string", '
           '{"EVENT_DATA": {"type": "login", "linked_users": OBJECT_CONCAT('
           '{sha1_hex(to_string(i)): 1719836524913}, {sha1_hex(to_string(i + '
           '1000000)): 1719836524914})}}, {"OTHER": 1}]}')
EDGE_KEYS = [{"id": 90001, "m": {"": 1}}, {"id": 90002, "m": {"k" * 1024: 2}},
             {"id": 90003, "m": {"sku_é\U0001F600": 3}},
             {"id": 90004, "m": {"a.b": 4}},
             {"id": 90005, "m": {"key": 5, "value": 6, "name": 7}},
             {"id": 90006, "m": {"123": 8}},
             {"id": 90007, "m": {"sku_é\U0001F600": 3, "a.b": 4, "key": 5,
                                 "value": 6, "123": 8}}]
# Case 44 (pushdown_map) record: a collapsing items map with a split key
# (early), a promoted key (late), a collapsing root (r_<i>) and a
# collapsing object two levels down.
PD_DOC = ('OBJECT_CONCAT({"id": i, "total": i % 500, "items": OBJECT_CONCAT('
          '{"k_" || to_string(i): 1}, CASE WHEN i < 10 THEN {"early": 1} WHEN '
          'i >= 9000 AND i < 9010 THEN {"early": 2} ELSE {} END, CASE WHEN i >= '
          '3000 AND i < 10000 AND i % 1000 < 3 THEN {"late": 3} WHEN i >= 10000 '
          'AND i % 10 < 6 THEN {"late": 7} ELSE {} END), "a": {"b": OBJECT_CONCAT('
          '{"fixed": i % 7}, {"n_" || to_string(i): i})}}, {"r_" || to_string(i):'
          ' i})')
# Case 30 array-index record: linked_users collapses inside the array
# elements, p40 arrives after the collapse, items holds an array per name.
EV_DOC = ('{"id": i, "SecureBank": ["plain-string", {"EVENT_DATA": {"type": '
          '["login", "logout"][i % 2], "linked_users": OBJECT_CONCAT({"u_" || '
          'to_string(i): i}, {"u_" || to_string(i + 1000000): 1}, CASE WHEN i >= '
          '3000 AND i % 100 < 40 THEN {"p40": i % 7} ELSE {} END)}}], "items": '
          '{"sku_" || to_string(100000 + i): [i % 3, 100 + i % 3]}}')
# Case 45: items collapses; hot is a fixed name in 40% of records.
MEM_DOC = ('{"id": i, "total": i % 500, "items": OBJECT_CONCAT({"k_" || '
           'to_string(i): 1}, CASE WHEN i % 10 < 4 THEN {"hot": 9} ELSE {} END)}')

FIXTURES = {
    "orders": _fixture("order_id", ORDER),
    "orders_promo": _fixture("order_id", _order(_promo())),
    "devices": _fixture(
        "id", '{"id": i, "attrs": OBJECT_CONCAT((SELECT VALUE {"attr_" || '
              'to_string(k): i % 97} FROM range(0, LEAST(60*b + 59, 299)) AS k))}',
        row_doc='{"id": i, "attrs": OBJECT_CONCAT((SELECT VALUE {"attr_" || '
                'to_string(k): i % 97} FROM range(0, LEAST(60*(i DIV 1000) + 59,'
                ' 299)) AS k))}'),
    "events": _fixture(
        "id", 'OBJECT_CONCAT({"id": i, "kind": "evt"}, {"col_" || to_string(i):'
              ' i})', size=500),
    "adc": _fixture("id", ADC_DOC),
    "orders2": _fixture(
        "order_id", ORDER.replace(
            '"total": i % 500, ', '"total": i % 500, "shipping": {"city": '
            '"Pune", "zip": to_string(i % 50)}, "discounts": {"promo_" || '
            'to_string(i): 5}, ')),
    "mixed": _fixture(
        "id", '{"id": i, "m": {"k_" || to_string(i): CASE i % 7 WHEN 0 THEN i '
              'WHEN 1 THEN i + 0.5 WHEN 2 THEN to_string(i) WHEN 3 THEN true '
              'WHEN 4 THEN null WHEN 5 THEN {"qty": i, "price": 1.5} ELSE '
              '[i, i + 1] END}}'),
    "keys": _fixture("id", '{"id": i, "m": {"u_" || to_string(i): i}}',
                     after=[EDGE_KEYS]),
    "capped": _fixture("order_id", _order(HOT_NAMES)),
    "split": _fixture(
        "order_id", _order(', CASE WHEN i < 10 THEN {"sku_EARLY": 1} WHEN '
                           'i >= 9000 AND i < 9010 THEN {"sku_EARLY": 2} '
                           'ELSE {} END')),
    "hourly": {
        "pk": "id", "batches": list(range(1, 31)), "after": [],
        "batch": ('WITH d AS {b} SELECT VALUE {"id": (d-1)*1000 + i, '
                  '"counters": {"2026-11-" || lpad(to_string(d), 2, "0") || "T"'
                  ' || lpad(to_string(i % 24), 2, "0"): i % 5}} FROM range(0, '
                  '999) AS i'),
        "row": ('SELECT VALUE {"id": (d-1)*1000 + i, "counters": {"2026-11-" '
                '|| lpad(to_string(d), 2, "0") || "T" || lpad(to_string(i % '
                '24), 2, "0"): i % 5}} FROM range(1, 30) AS d, range(0, 999) '
                'AS i'),
    },
    "pd": _fixture("id", PD_DOC, batches=15),
    "ev": _fixture("id", EV_DOC),
    "mem": _fixture("id", MEM_DOC, batches=5),
}

# Batches added on top of a fixture by some cases (ids 10000+).
LATE = _order(', CASE WHEN i % 10 < 6 THEN {"sku_LATE": 3} ELSE {} END')
COLD = _order(_promo(p40=None))
UNION = _order(_promo(p40='{"p40": "forty"}'))



def _sql(template, b=None):
    """Fill {b}; templates hold literal braces, so str.format is not used."""
    return template.replace("{b}", str(b))


def _diff(coll, n, key="order_id", row=None):
    return ("diff", coll, row or coll + "_row", key, n)


def _same(a, b):
    """Equality of two records read back as JSON: field order is ignored at
    every level, array order is not, null equals null, and the JSON types
    must match (a boolean never equals a number, 1 never equals 1.0)."""
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_same(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(_same, a, b))
    return type(a) is type(b) and a == b


def _first_diff(a, b, path="$"):
    """The path to the first place two records differ, with both values."""
    if isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(a.keys() | b.keys()):
            if k not in a or k not in b:
                return "{0}.{1}: {2} vs {3}".format(
                    path, k, "missing" if k not in a else "present",
                    "missing" if k not in b else "present")
            if not _same(a[k], b[k]):
                return _first_diff(a[k], b[k], "{0}.{1}".format(path, k))
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        for n, (x, y) in enumerate(zip(a, b)):
            if not _same(x, y):
                return _first_diff(x, y, "{0}[{1}]".format(path, n))
    return "{0}: {1} vs {2}".format(path, json.dumps(a)[:120],
                                    json.dumps(b)[:120])


# Steps per case: ("both", sql with {T}, expected) runs on the collection
# and its twin; ("one", sql, expected); ("diff", coll, twin, key, count);
# ("exec", sql) or ("exec_both", sql);
# ("put", select) writes new records to the collection and its twin;
# ("plan", sql, tokens that must appear). Expected None = twin parity only.
CHECKS = {
    2: [_diff("orders", 10000),
        ("both", "SELECT o.order_id, o.items FROM bcs.s.{T} o WHERE o.order_id "
                 "IN [0, 5, 4999, 9999] ORDER BY o.order_id;",
         [{"order_id": 0, "items": {"sku_100000": 1, "sku_200000": 2,
                                    "sku_HOT": 9, "sku_WARM": 7}},
          {"order_id": 5, "items": {"sku_100005": 2, "sku_200005": 2}},
          {"order_id": 4999, "items": {"sku_104999": 4, "sku_204999": 2}},
          {"order_id": 9999, "items": {"sku_109999": 4, "sku_209999": 2}}]),
        ("both", "SELECT VALUE [COUNT(*), SUM(o.total)] FROM bcs.s.{T} o;",
         [[10000, 2495000]]),
        ("both", "SELECT VALUE [COUNT(*), SUM(p.`value`)] FROM bcs.s.{T} o "
                 "UNNEST OBJECT_PAIRS(o.items) AS p;", [[26000, 95000]]),
        ("both", "SELECT VALUE [SUM(CASE WHEN o.items.sku_NOPE IS MISSING THEN 1"
                 " ELSE 0 END), SUM(CASE WHEN o.items.sku_WARM IS MISSING THEN 1"
                 " ELSE 0 END), SUM(CASE WHEN o.items.sku_WARM IS NOT MISSING "
                 "THEN 1 ELSE 0 END), SUM(CASE WHEN o.items.sku_NOPE IS NULL "
                 "THEN 1 ELSE 0 END)] FROM bcs.s.{T} o;",
         [[10000, 8000, 2000, 0]]),
        ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} o UNNEST OBJECT_PAIRS("
                 "o.items) AS p WHERE get_type(p.`value`) != \"bigint\";", [0])],
    3: [("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} d WHERE "
                 "d.attrs.attr_150 = 3;", [83])],
    4: [("both", "SELECT VALUE e FROM bcs.s.{T} e WHERE e.id IN [0, 4999] "
                 "ORDER BY e.id;",
         [{"id": 0, "kind": "evt", "col_0": 0},
          {"id": 4999, "kind": "evt", "col_4999": 4999}]),
        ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} e WHERE e.kind = "
                 "\"evt\";", [5000])],
    5: [("both", "SELECT VALUE e FROM bcs.s.{T} e WHERE e.id = 1234;",
         [{"id": 1234, "kind": "evt", "col_1234": 1234}]),
        ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} e WHERE e.id BETWEEN 0 "
                 "AND 4999;", [5000]),
        ("plan", "SELECT VALUE COUNT(*) FROM bcs.s.events e WHERE e.id BETWEEN"
                 " 0 AND 4999;", ["index-search"])],
    6: [("both", "SELECT d.id, sb.EVENT_DATA.linked_users FROM bcs.s.{T} AS d "
                 "UNNEST d.SecureBank AS sb WHERE sb.EVENT_DATA.linked_users IS "
                 "NOT MISSING ORDER BY d.id LIMIT 3;", None),
        ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} d UNNEST d.SecureBank AS "
                 "sb UNNEST OBJECT_PAIRS(sb.EVENT_DATA.linked_users) AS p;",
         [20000]),
        _diff("adc", 10000, key="id")],
    7: [("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE o.shipping.zip "
                 "= \"7\";", [200]),
        _diff("orders2", 10000)],
    8: [("both", "SELECT get_type(p.`value`) AS t, COUNT(*) AS c FROM "
                 "bcs.s.{T} x UNNEST OBJECT_PAIRS(x.m) AS p GROUP BY "
                 "get_type(p.`value`) ORDER BY t;",
         [{"t": "array", "c": 1428}, {"t": "bigint", "c": 1429},
          {"t": "boolean", "c": 1429}, {"t": "double", "c": 1429},
          {"t": "null", "c": 1428}, {"t": "object", "c": 1428},
          {"t": "string", "c": 1429}]),
        ("both", "SELECT VALUE [COUNT(*) FILTER (WHERE x.m.k_14 = 14), COUNT(*)"
                 " FILTER (WHERE x.m.k_4 IS NULL), COUNT(*) FILTER (WHERE "
                 "x.m.k_99999 IS MISSING)] FROM bcs.s.{T} x;", [[1, 1, 10000]]),
        _diff("mixed", 10000, key="id")],
    9: [("put", "SELECT VALUE OBJECT_CONCAT({\"order_id\": i, \"customer\": "
                "\"acme\", \"total\": 1}, CASE i % 4 WHEN 0 THEN {\"items\": {}}"
                " WHEN 1 THEN {} WHEN 2 THEN {\"items\": null} ELSE {\"items\": "
                "\"none\"} END) FROM range(10000, 10999) AS i"),
        ("flush", "orders"),
        ("both", "SELECT VALUE [COUNT(*), SUM(CASE WHEN o.items IS MISSING THEN"
                 " 1 ELSE 0 END), SUM(CASE WHEN o.items IS NULL THEN 1 ELSE 0 "
                 "END), SUM(CASE WHEN is_object(o.items) AND OBJECT_LENGTH("
                 "o.items) = 0 THEN 1 ELSE 0 END), SUM(CASE WHEN is_string("
                 "o.items) THEN 1 ELSE 0 END)] FROM bcs.s.{T} o;",
         [[11000, 250, 250, 250, 250]]),
        ("both", "SELECT o.order_id, o.items FROM bcs.s.{T} o WHERE o.order_id "
                 "IN [10000, 10001, 10002, 10003] ORDER BY o.order_id;",
         [{"order_id": 10000, "items": {}}, {"order_id": 10001},
          {"order_id": 10002, "items": None},
          {"order_id": 10003, "items": "none"}])],
    10: [("both", "SELECT VALUE x.m FROM bcs.s.{T} x WHERE x.id >= 90001 ORDER"
                  " BY x.id;", None),
         ("both", "SELECT VALUE [x.m.`sku_\\u00e9\\ud83d\\ude00`, x.m.`a.b`, "
                  "x.m.`key`, x.m.`value`, x.m.`123`] FROM bcs.s.{T} x WHERE "
                  "x.id = 90007;", [[3, 4, 5, 6, 8]]),
         _diff("keys", 10007, key="id")],
    18: [("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE (SOME n IN "
                  "OBJECT_NAMES(o.counters) SATISFIES n LIKE \"2026-11-03%\");",
          [1000]),
         ("both", "SELECT VALUE SUM(p.`value`) FROM bcs.s.{T} o UNNEST "
                  "OBJECT_PAIRS(o.counters) AS p;", [60000])],
    19: [("both", "SELECT VALUE o.order_id FROM bcs.s.{T} o WHERE "
                  "o.items.sku_105005 = 2;", [5005]),
         ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE "
                  "o.items.sku_105005 IS NOT MISSING;", [1])],
    20: [("both", "SELECT VALUE OBJECT_LENGTH(o.items) FROM bcs.s.{T} o WHERE "
                  "o.order_id IN [5000, 5001, 5002, 5009] ORDER BY o.order_id;",
          [4, 4, 3, 2]),
         ("both", "SELECT VALUE ARRAY_SORT(OBJECT_NAMES(o.items)) FROM "
                  "bcs.s.{T} o WHERE o.order_id = 5000;",
          [["sku_105000", "sku_205000", "sku_HOT", "sku_WARM"]]),
         ("both", "SELECT VALUE ARRAY_SORT(OBJECT_VALUES(o.items)) FROM "
                  "bcs.s.{T} o WHERE o.order_id = 5000;", [[1, 2, 7, 9]]),
         ("both", "SELECT VALUE OBJECT_REMOVE(o.items, \"sku_HOT\") FROM "
                  "bcs.s.{T} o WHERE o.order_id = 5000;",
          [{"sku_105000": 1, "sku_205000": 2, "sku_WARM": 7}]),
         ("both", "SELECT VALUE OBJECT_ADD(o.items, \"sku_NEW\", 1) FROM "
                  "bcs.s.{T} o WHERE o.order_id = 5003;",
          [{"sku_105003": 4, "sku_205003": 2, "sku_HOT": 9, "sku_NEW": 1}]),
         ("both", "SELECT p.name AS k, COUNT(*) AS c FROM bcs.s.{T} o UNNEST "
                  "OBJECT_PAIRS(o.items) AS p GROUP BY p.name HAVING COUNT(*) "
                  "> 1 ORDER BY k;",
          [{"k": "sku_HOT", "c": 4000}, {"k": "sku_WARM", "c": 2000}]),
         ("exec", "DROP COLLECTION bcs.s.catalog IF EXISTS;"),
         ("exec", "CREATE COLLECTION bcs.s.catalog PRIMARY KEY (sku: string);"),
         ("exec", "INSERT INTO bcs.s.catalog (SELECT VALUE {\"sku\": \"sku_\" "
                  "|| to_string(100000 + i), \"cat\": [\"toys\",\"food\"][i % "
                  "2]} FROM range(0, 9999) AS i);"),
         ("both", "SELECT c.cat, SUM(p.`value`) AS qty FROM bcs.s.{T} o UNNEST "
                  "OBJECT_PAIRS(o.items) AS p JOIN bcs.s.catalog c ON c.sku = "
                  "p.name GROUP BY c.cat ORDER BY c.cat;",
          [{"cat": "food", "qty": 15000}, {"cat": "toys", "qty": 10000}]),
         ("exec", "DROP COLLECTION bcs.s.catalog IF EXISTS;")],
    21: [("both", "SELECT o.items.sku_EARLY AS v, COUNT(*) AS c FROM bcs.s.{T} "
                  "o WHERE o.items.sku_EARLY IS NOT MISSING GROUP BY "
                  "o.items.sku_EARLY ORDER BY v;",
          [{"v": 1, "c": 10}, {"v": 2, "c": 10}]),
         ("compact", "split"),
         ("one", "SELECT o.items.sku_EARLY AS v, COUNT(*) AS c FROM "
                 "bcs.s.split o WHERE o.items.sku_EARLY IS NOT MISSING GROUP BY"
                 " o.items.sku_EARLY ORDER BY v;",
          [{"v": 1, "c": 10}, {"v": 2, "c": 10}])],
    22: [("both", "SELECT o.customer, COUNT(*) AS c FROM bcs.s.{T} o WHERE "
                  "o.total < 10 GROUP BY o.customer ORDER BY o.customer;",
          [{"customer": "acme", "c": 67}, {"customer": "globex", "c": 66},
           {"customer": "initech", "c": 67}]),
         ("plan", "SELECT o.customer, COUNT(*) AS c FROM bcs.s.orders o WHERE "
                  "o.total < 10 GROUP BY o.customer;", ["customer", "total"])],
}
# Case 31, informational: estimate against pages for a fixed field, a
# map-only key and the whole map.
CBO_QUERIES = ["SELECT VALUE COUNT(o.total) FROM bcs.s.{T} o;",
               "SELECT VALUE o.items.sku_105005 FROM bcs.s.{T} o WHERE "
               "o.items.sku_105005 IS NOT MISSING;",
               "SELECT VALUE o.items FROM bcs.s.{T} o;"]
# Read-only cases may share one orders load (the manual plan's Setup A).
READ_ONLY_ON_ORDERS = {2, 19, 20, 22, 31, 39}
KNOWN_CASES = {}


class BoundedColumnarSchemas(ColumnarOnPremBase):

    QUERY_TIMEOUT = 1800
    RESTART_TIMEOUT = 900
    FLUSH_TIMEOUT = 1800
    FILL_SLACK = 64 * 1024
    FILL_TRIES = 3
    MERGE_TIMEOUT = 900
    NO_SPACE_WAIT = 600

    def _base_setup(self):
        """Run the inherited setUp, optionally without the analytics wipe.

        CBASBaseTest.setUp calls CbasUtil.cleanup_cbas() unconditionally,
        which would drop the shared orders load between conf lines.
        skip_cbas_cleanup (default True) suppresses it for the duration of
        the base setUp only; the original method is always restored.
        """
        if not TestInputSingleton.input.param("skip_cbas_cleanup", True):
            super(BoundedColumnarSchemas, self).setUp()
            return
        original = ColumnarCbasUtil.cleanup_cbas
        ColumnarCbasUtil.cleanup_cbas = lambda *args, **kwargs: True
        try:
            super(BoundedColumnarSchemas, self).setUp()
        finally:
            ColumnarCbasUtil.cleanup_cbas = original

    def setUp(self):
        self._base_setup()
        self.case = self.input.param("case", None)
        self.fixture = self.input.param("fixture", "orders")
        self.scenario = self.input.param("scenario", None)
        self.flat_from = self.input.param("flat_from", None)
        self.equal_to = self.input.param("equal_to", None)
        self.drop_bcs = self.input.param("drop_bcs", False)
        self.analytics_api = AnalyticsRestAPI(self.columnar_cluster.master)
        self.rebalance_util = CBASRebalanceUtil(
            self.cluster_util, self.bucket_util, self.task, False,
            self.cbas_util)
        if not hasattr(self.columnar_cluster, "available_servers"):
            self.columnar_cluster.available_servers = []
        self._cleanup = []
        self.sqlpp = self.case in SQLPP_CASES
        # DCP datasets: collection -> (KV collection, primary key field);
        # KV collection -> documents written to it so far.
        self._dcp_of = {}
        self._kv_items = {}
        self._clients = {}
        self.kv_bucket = None
        self.ingestion_timeout = self.input.param("ingestion_timeout", 1800)
        if not self.cbas_util.create_database(
                self.columnar_cluster, DB, if_not_exists=True):
            self.fail("could not create database {0}".format(DB))
        if not self.cbas_util.create_scope(
                self.columnar_cluster, SCOPE, database_name=DB,
                if_not_exists=True):
            self.fail("could not create scope {0}.{1}".format(DB, SCOPE))
        if not self.sqlpp:
            self._kv_setup()
        self.log_setup_status(self.__class__.__name__, "Finished",
                              stage=self.setUp.__name__)

    def tearDown(self):
        self.log_setup_status(self.__class__.__name__, "Started",
                              stage=self.tearDown.__name__)
        for label, fn in reversed(self._cleanup):
            try:
                fn()
            except Exception as e:                       # noqa: BLE001
                self.log.warning("cleanup '{0}' failed: {1}".format(label, e))
        self._restore_topology_if_shrunk()
        if self.drop_bcs:
            self._run("DROP DATABASE {0} IF EXISTS;".format(DB))
            self.cbas_util.drop_link(self.columnar_cluster, KV_LINK,
                                     if_exists=True)
        super(BoundedColumnarSchemas, self).tearDown()
        self.log_setup_status(self.__class__.__name__, "Finished",
                              stage="Teardown")

    # ---------- helpers

    @staticmethod
    def _known(tag, detail):
        """One wording for failures that are expected on today's builds."""
        return "KNOWN ISSUE {0}: {1}".format(tag, detail)

    def _retry_dropped(self, fn, *args, retry_on=DROPPED, **kwargs):
        """Repeats a call that lost its connection to the node. TAF's REST
        layer raises ServerUnavailableException once its own retry window
        runs out (30 s for the node check made before every statement)."""
        for attempt in range(1, 4):
            try:
                return fn(*args, **kwargs)
            except retry_on as e:
                if attempt == 3:
                    raise
                self.log.warning("connection dropped, retrying: {0}".format(e))
                time.sleep(10)

    def _run(self, stmt, timeout=None):
        timeout = timeout or self.QUERY_TIMEOUT
        return self._retry_dropped(
            self.cbas_util.execute_statement_on_cbas_util,
            self.columnar_cluster, stmt, timeout=timeout,
            analytics_timeout=timeout)

    def _results(self, stmt, timeout=None):
        status, _, errors, results, _, _ = self._run(stmt, timeout)
        if status != "success":
            self.fail("query failed [{0}]: {1}".format(stmt, errors))
        return results

    def _full(self, coll):
        return "{0}.{1}.{2}".format(DB, SCOPE, coll)

    def _flush(self, coll):
        """The flush call is refused while another operation is active on
        the collection (a write in flight), so a refusal is retried for a
        minute."""
        deadline = time.time() + 60
        while not self._retry_dropped(
                self.cbas_util.force_flush_cbas_data_to_disk,
                self.columnar_cluster.cbas_cc_node, "{0}.{1}".format(DB, SCOPE),
                coll, timeout=self.FLUSH_TIMEOUT,
                retry_on=(ServerUnavailableException,
                          requests.exceptions.ConnectionError)):
            if time.time() > deadline:
                self.fail("flush of {0} failed".format(coll))
            self.log.warning("flush of {0} refused, retrying".format(coll))
            time.sleep(2)

    def _cols(self, coll):
        """Per-partition column counts, in partition order (the function
        returns its rows in no fixed order)."""
        by_partition = self._cols_by_partition(coll)
        return [by_partition[p] for p in sorted(by_partition)]

    def _cols_by_partition(self, coll):
        rows = self._results(
            'SELECT VALUE v FROM `estimated-collection-column-count`("{0}", '
            '"{1}", "{2}") v;'.format(DB, SCOPE, coll))
        if not rows:
            self.fail("could not read the column count of {0}".format(coll))
        return {r["id"]: r["columnCount"] for r in rows}

    def _compact(self, coll):
        if not self._retry_dropped(self.cbas_util.compact_dataset,
                                   self.columnar_cluster, self._full(coll)):
            self.fail("COMPACT DATASET {0} failed".format(coll))

    def _config(self):
        status, content, _ = \
            self.cbas_util.fetch_service_parameter_configuration_on_cbas(
                self.columnar_cluster)
        if not status:
            self.fail("could not read /analytics/config/service: {0}"
                      .format(content))
        return content

    # ---------- KV source and DCP load path

    def _kv_setup(self):
        """Bucket bcs_kv with scope s on the KV cluster, and the link
        kvlink to it. Both persist across conf lines, like the bcs
        database; drop_bcs=True drops the link."""
        if getattr(self, "remote_cluster", None) is None:
            self.fail("case {0} loads over DCP and needs a KV cluster in the "
                      "ini: list the KV node first in [servers] with "
                      "profile:default".format(self.case))
        buckets = self.bucket_util.get_all_buckets(self.remote_cluster)
        self.kv_bucket = next((b for b in buckets if b.name == KV_BUCKET), None)
        if self.kv_bucket is None:
            # The framework's cbstats warm-up check has no node list for a
            # bucket on the remote cluster, so wait on the REST status.
            self.bucket_util.create_default_bucket(
                self.remote_cluster, bucket_name=KV_BUCKET,
                replica=self.input.param("kv_replicas", 1),
                ram_quota=self.input.param("kv_bucket_ram", None),
                wait_for_warmup=False)
            self.kv_bucket = self.bucket_util.get_bucket_obj(
                self.remote_cluster.buckets, KV_BUCKET)
            end = time.time() + 300
            while time.time() < end:
                status, info = BucketHelper(
                    self.remote_cluster.master).get_bucket_info(KV_BUCKET)
                if isinstance(info, (str, bytes)):
                    info = json.loads(info or "{}")
                nodes = info.get("nodes", []) if status and info else []
                if nodes and all(n.get("status") == "healthy" for n in nodes):
                    break
                time.sleep(5)
            else:
                self.fail("bucket {0} did not become healthy".format(
                    KV_BUCKET))
        elif self.kv_bucket.name not in [b.name for b in
                                         self.remote_cluster.buckets]:
            self.remote_cluster.buckets.append(self.kv_bucket)
        helper = BucketHelper(self.remote_cluster.master)
        _, manifest = helper.list_scope_collections(KV_BUCKET)
        if SCOPE not in [s["name"] for s in manifest["scopes"]]:
            status, content = helper.create_scope(KV_BUCKET, SCOPE)
            if not status:
                self.fail("could not create scope {0}.{1}: {2}".format(
                    KV_BUCKET, SCOPE, content))
        if self.cbas_util.get_link_info(self.columnar_cluster,
                                        link_name=KV_LINK):
            return
        link = {"name": KV_LINK, "type": "couchbase",
                "hostname": self.remote_cluster.master.ip,
                "username": self.remote_cluster.master.rest_username,
                "password": self.remote_cluster.master.rest_password,
                "encryption": self.input.param("link_encryption", "none")}
        if link["encryption"] == "full":
            status, content = \
                self.remote_cluster.rest.security.get_trusted_root_certificates()
            if not status:
                self.fail("could not read the KV cluster certificate")
            link["certificate"] = content[0]["pem"]
        if not self.cbas_util.create_remote_link(self.columnar_cluster, link):
            self.fail("could not create the link {0}".format(KV_LINK))

    @staticmethod
    def _kv_name(kv):
        return "`{0}`.`{1}`.`{2}`".format(KV_BUCKET, SCOPE, kv)

    def _kv_collection(self, kv):
        """Drop (if present) and recreate bcs_kv.s.<kv>, so each load starts
        from an empty KV collection."""
        helper = BucketHelper(self.remote_cluster.master)
        _, manifest = helper.list_scope_collections(KV_BUCKET)
        names = [c["name"] for s in manifest["scopes"] if s["name"] == SCOPE
                 for c in s["collections"]]
        if kv in names:
            status, content = helper.delete_collection(KV_BUCKET, SCOPE, kv)
            if not status:
                self.fail("could not drop KV collection {0}: {1}".format(
                    kv, content))
        status, content = helper.create_collection(KV_BUCKET, SCOPE,
                                                   {"name": kv})
        if not status:
            self.fail("could not create KV collection {0}: {1}".format(
                kv, content))
        self._kv_items[kv] = 0
        self._clients.pop(kv, None)

    def _connect(self):
        status, _, errors, _, _, _ = self._run(
            "CONNECT LINK {0};".format(KV_LINK))
        if status != "success" and "already connected" not in str(errors).lower():
            self.fail("could not connect {0}: {1}".format(KV_LINK, errors))

    def _dataset(self, coll, kv, storage_format, with_extra=None,
                 function=None, merge_policy=None):
        storage = {"format": storage_format}
        storage.update(with_extra or {})
        with_ = {"storage-format": storage}
        if merge_policy:
            with_["merge-policy"] = {"name": merge_policy}
        self._results("CREATE DATASET {0} WITH {1} ON {2} AT {3}{4};".format(
            self._full(coll), json.dumps(with_),
            self._kv_name(kv), KV_LINK,
            " APPLY FUNCTION {0}".format(function) if function else ""))

    def _create(self, coll, pk, storage_format=COLUMN_FORMAT, kv=None,
                sqlpp=None, with_extra=None, function=None,
                merge_policy=None):
        """A collection to load. Over DCP (the default) it is a dataset on
        the KV collection `kv`: `coll` itself recreates that KV collection
        (dropping every dataset on it), a twin passes kv=<its column
        collection>. With sqlpp (default: the case is in SQLPP_CASES) it
        is a standalone collection."""
        sqlpp = self.sqlpp if sqlpp is None else sqlpp
        kv = kv or coll
        if not sqlpp and kv == coll:
            stale = {c for c, (k, _) in self._dcp_of.items() if k == kv}
            for name in stale | {coll, coll + "_row"}:
                self._run("DROP DATASET {0} IF EXISTS;".format(
                    self._full(name)))
                self._dcp_of.pop(name, None)
            self._kv_collection(kv)
        else:
            self._run("DROP DATASET {0} IF EXISTS;".format(self._full(coll)))
            self._dcp_of.pop(coll, None)
        if not sqlpp:
            self._dataset(coll, kv, storage_format, with_extra, function,
                          merge_policy)
            self._dcp_of[coll] = (kv, pk)
            self._connect()
        elif with_extra:
            storage = {"format": storage_format}
            storage.update(with_extra)
            self._results("CREATE COLLECTION {0} PRIMARY KEY ({1}: bigint) "
                          "WITH {2};".format(self._full(coll), pk, json.dumps(
                              {"storage-format": storage})))
        elif not self._retry_dropped(
                self.cbas_util.create_standalone_collection,
                self.columnar_cluster, coll, ddl_format="COLLECTION",
                if_not_exists=False, dataverse_name=SCOPE, database_name=DB,
                primary_key={pk: "bigint"}, storage_format=storage_format):
            self.fail("could not create {0}".format(coll))

    def _on_kv(self, kv):
        return [c for c, (k, _) in self._dcp_of.items() if k == kv]

    def _settle(self, kv):
        """Wait until every dataset on `kv` holds the documents written to
        it and the link has caught up (updates leave the count unchanged)."""
        for coll in self._on_kv(kv):
            if not self.cbas_util.wait_for_ingestion_complete(
                    self.columnar_cluster, self._full(coll),
                    self._kv_items[kv], timeout=self.ingestion_timeout):
                self.fail("{0} did not reach {1} records over DCP".format(
                    coll, self._kv_items[kv]))
        if not self.cbas_util.wait_for_data_ingestion_in_the_collections(
                self.columnar_cluster, timeout=self.ingestion_timeout):
            self.fail("ingestion over {0} did not catch up".format(KV_LINK))

    def _put(self, coll, select, added=None, settle=True):
        """Write the records `select` returns into `coll`: over DCP, COPY
        TO KV into its KV collection (the twin follows), then wait for
        them; otherwise SQL++ INSERT. `added` is the number of new KV keys
        (default: every record is new; 0 for updates)."""
        if coll not in self._dcp_of:
            self._results("INSERT INTO {0} ({1});".format(self._full(coll),
                                                          select))
            return
        kv, pk = self._dcp_of[coll]
        if added is None:
            added = self._results("SELECT VALUE COUNT(*) FROM ({0}) AS x;"
                                  .format(select))[0]
        if not self._retry_dropped(
                self.cbas_util.copy_to_kv, self.columnar_cluster,
                source_definition=select, dest_bucket=self._kv_name(kv),
                link_name=KV_LINK, primary_key=pk,
                function="to_string(c.{0})", timeout=self.QUERY_TIMEOUT,
                analytics_timeout=self.QUERY_TIMEOUT):
            self.fail("COPY TO KV into {0} failed".format(kv))
        self._kv_items[kv] += added
        if settle:
            self._settle(kv)

    def _put_pair(self, coll, row, select):
        """New records for a collection and its twin: one KV write over
        DCP, two INSERTs with SQL++."""
        self._put(coll, select)
        if row and row not in self._dcp_of:
            self._put(row, select)

    def _upsert_pair(self, coll, row, select):
        """Replace records in a collection and its twin. `select` reads the
        current records from {T}: over DCP the twin is read and the result
        written to KV once; with SQL++ each is upserted from itself."""
        if coll in self._dcp_of:
            self._put(coll, select.replace("{T}", self._full(row)), added=0)
            return
        for t in filter(None, (coll, row)):
            self._results("UPSERT INTO {0} ({1});".format(
                self._full(t), select.replace("{T}", self._full(t))))

    def _delete_pair(self, coll, row, keys, pk="id"):
        """Delete records by primary key: in KV over DCP, with SQL++ DELETE
        on both collections otherwise."""
        if coll in self._dcp_of:
            self._kv_delete(coll, keys)
            return
        for t in filter(None, (coll, row)):
            self._results("DELETE FROM {0} x WHERE x.{1} IN {2};".format(
                self._full(t), pk, json.dumps(list(keys))))

    def _sdk(self, kv):
        """One SDK client per KV collection, renewed when it is recreated."""
        if kv not in self._clients:
            client = SDKClient(self.remote_cluster, self.kv_bucket,
                               scope=SCOPE, collection=kv)
            self._clients[kv] = client
            self._cleanup.append(("close SDK client", client.close))
        return self._clients[kv]

    def _kv_upsert(self, coll, docs, exp=0, added=0, settle=True):
        """Upsert documents (keyed by the primary key as a string) into the
        KV collection behind `coll`. `added` is the number of new keys."""
        kv, pk = self._dcp_of[coll]
        client = self._sdk(kv)
        failed = [d[pk] for d in docs if not client.upsert(
            str(d[pk]), d, exp=exp)["status"]]
        if failed:
            self.fail("KV upsert failed for {0} documents, first {1}".format(
                len(failed), failed[:5]))
        self._kv_items[kv] += added
        if settle:
            self._settle(kv)

    def _kv_delete(self, coll, keys, settle=True):
        kv, _ = self._dcp_of[coll]
        client = self._sdk(kv)
        failed = [k for k in keys if not client.delete(str(k))["status"]]
        if failed:
            self.fail("KV delete failed for {0} keys, first {1}".format(
                len(failed), failed[:5]))
        self._kv_items[kv] -= len(keys)
        if settle:
            self._settle(kv)

    def _kv_get(self, coll, key):
        kv, _ = self._dcp_of[coll]
        result = self._sdk(kv).read(str(key))
        return result["value"] if result["status"] else None

    def _write_docs(self, coll, row, docs):
        """Literal documents: SDK into KV over DCP, SQL++ INSERT otherwise.
        Over DCP this neither counts nor waits: a document ingestion
        rejects never arrives, so the caller decides what to expect."""
        if coll in self._dcp_of:
            self._kv_upsert(coll, docs, settle=False)
            return
        for t in filter(None, (coll, row)):
            self._results("INSERT INTO {0} ({1});".format(self._full(t),
                                                          json.dumps(docs)))

    def _twin_insert(self, row, select):
        """Fill a SQL++ twin in one statement; a DCP twin is already full."""
        if row not in self._dcp_of:
            self._put(row, select)

    def _load(self, coll, batch_sql, batches, row=None, row_sql=None):
        """Write each batch (a SELECT template with {b}) and flush the
        column collection. Over DCP the twin follows each batch; with SQL++
        it gets row_sql in one go. Returns the per-batch column counts."""
        trace = []
        for b in batches:
            self._put(coll, _sql(batch_sql, b))
            self._flush(coll)
            trace.append(self._cols(coll))
            self.log.info("{0} batch {1}: column count sum {2}, max {3}".format(
                coll, b, sum(trace[-1]), max(trace[-1])))
        if row and row_sql:
            self._twin_insert(row, row_sql)
        return trace

    def _provision(self, name, fresh=True, coll=None, twin=True, batches=None,
                   merge_policy=None):
        """Create and load a fixture into `coll` (default: the fixture name)
        and its ROW twin `<coll>_row`. With fresh=False an existing load
        with the expected row count is reused (read-only cases only)."""
        spec = FIXTURES[name]
        coll = coll or name
        row = coll + "_row" if twin else None
        batches = spec["batches"] if batches is None else batches
        if not fresh and self._reusable(coll, row, spec["pk"],
                                        len(batches) * 1000):
            return None
        self._create(coll, spec["pk"], merge_policy=merge_policy)
        if row:
            self._create(row, spec["pk"], ROW_FORMAT, kv=coll)
        row_sql = spec["row"] if batches == spec["batches"] else None
        trace = self._load(coll, spec["batch"], batches, row, row_sql)
        for docs in spec["after"]:
            self._write_docs(coll, row, docs)
            if coll in self._dcp_of:
                if not self.cbas_util.wait_for_data_ingestion_in_the_collections(
                        self.columnar_cluster, timeout=self.ingestion_timeout):
                    self.fail("ingestion over {0} did not catch up".format(
                        KV_LINK))
            self._flush(coll)
        return trace

    def _reusable(self, coll, row, pk, n):
        """A load left by an earlier line with n records (and, over DCP,
        whose last record is in KV) is reused and registered."""
        counts = [self._retry_dropped(
            self.cbas_util.get_num_items_in_cbas_dataset,
            self.columnar_cluster, self._full(c)) for c in filter(None,
                                                                 (coll, row))]
        if set(counts) != {n}:
            return False
        if not self.sqlpp:
            self._dcp_of[coll] = (coll, pk)
            if self._kv_get(coll, n - 1) is None:
                self._dcp_of.pop(coll)
                return False
            if row:
                self._dcp_of[row] = (coll, pk)
            self._kv_items[coll] = n
        self.log.info("reusing {0} ({1} records)".format(coll, n))
        return True

    def _extra_batches(self, coll, doc, batches, row=None):
        """Load batches of `doc` (ids b*1000..) on top of a fixture."""
        batch_sql = ("WITH b AS {b} SELECT VALUE " + doc
                     + " FROM range(b*1000, b*1000 + 999) AS i")
        row_sql = ("SELECT VALUE " + doc + " FROM range({0}, {1}) AS i".format(
            batches[0] * 1000, batches[-1] * 1000 + 999))
        return self._load(coll, batch_sql, batches, row, row_sql)

    def _meta_cols(self, coll):
        return DCP_META_COLUMNS if coll in self._dcp_of else 0

    def _assert_bounded(self, trace, flat_from=None, equal_to=None,
                        coll=None):
        """The per-partition sum stops rising from batch index `flat_from`
        (default: the last 3 batches); with equal_to, every partition holds
        exactly that many document columns at the end."""
        sums = [sum(t) for t in trace]
        start = len(sums) - 3 if flat_from is None else int(flat_from)
        if len(set(sums[start:])) != 1:
            self.fail("column count still rising from batch {0}: sums {1}"
                      .format(start, sums))
        if equal_to is None:
            return
        expected = int(equal_to) + self._meta_cols(coll)
        if set(trace[-1]) != {expected}:
            self.fail("expected every partition at {0} columns ({1} + {2} "
                      "meta), got {3}".format(expected, equal_to,
                                              expected - int(equal_to),
                                              trace[-1]))

    def _page(self, coll, key, cond, limit=None):
        """Records of `coll` matching `cond`, keyed by `key` (a field path)."""
        recs = self._results("SELECT VALUE c FROM {0} c WHERE {1} ORDER BY "
                             "c.{2}{3};".format(self._full(coll), cond, key,
                                                "" if limit is None else
                                                " LIMIT {0}".format(limit)))
        path = key.split(".")
        return [(functools.reduce(lambda o, f: o[f], path, r), r)
                for r in recs]

    def _twin_compare(self, coll, row, key, n):
        """Every record of `coll` equals its twin's, compared here with
        _same() instead of a SQL++ join. Up to `diff_full_max` records every
        record is read, a page at a time; above that, `diff_windows` key
        windows holding `diff_sample` records in all, plus the count, sum,
        minimum and maximum of the key on both sides."""
        stats = "SELECT VALUE [COUNT(*), SUM(c.{0}), MIN(c.{0}), MAX(c.{0})] " \
                "FROM {1} c;"
        got = {t: self._results(stats.format(key, self._full(t)))[0]
               for t in (coll, row)}
        if got[coll] != got[row] or got[coll][0] != n:
            self.fail("{0} vs {1}: [count, key sum, min, max] {2} vs {3}, "
                      "expected count {4}".format(coll, row, got[coll],
                                                 got[row], n))
        lo, hi = got[coll][2], got[coll][3]
        full_max = self.input.param("diff_full_max", 100000)
        page = self.input.param("diff_page", 2000)
        if n <= full_max:
            ranges, last = [], None
            while True:
                part = self._page(coll, key, "TRUE" if last is None else
                                  "c.{0} > {1}".format(key, json.dumps(last)),
                                  page)
                if not part:
                    break
                ranges.append((last, part[-1][0], part))
                last = part[-1][0]
        else:
            if not all(isinstance(v, int) for v in (lo, hi)):
                self.fail("sampling {0} needs an integer key; {1} spans {2} "
                          "to {3}".format(coll, key, lo, hi))
            windows = self.input.param("diff_windows", 10)
            width = max(1, self.input.param("diff_sample", 20000) // windows)
            starts = sorted({lo + (hi - lo - width + 1) * w // max(1, windows - 1)
                             for w in range(windows)})
            ranges = [(a - 1, a + width - 1, None) for a in starts]
        checked, differ = 0, []
        for a, b, part in ranges:
            # (a, b]; in full mode the ranges are contiguous, from below the
            # minimum key to the maximum, so no record of either side is
            # left out.
            cond = "c.{0} <= {1}".format(key, json.dumps(b)) + (
                "" if a is None else " AND c.{0} > {1}".format(
                    key, json.dumps(a)))
            left = dict(part or self._page(coll, key, cond))
            right = dict(self._page(row, key, cond))
            checked += len(left)
            for k in sorted(left.keys() | right.keys(), key=json.dumps):
                if k not in left or k not in right:
                    differ.append("{0}: only in {1}".format(
                        k, coll if k in left else row))
                elif not _same(left[k], right[k]):
                    differ.append("{0}: {1}".format(
                        k, _first_diff(left[k], right[k])))
        self.log.info("{0} vs {1}: {2} records, {3} compared record by record "
                      "({4}), {5} differ".format(
                          coll, row, n, checked,
                          "all" if n <= full_max else "{0} key windows".format(
                              len(ranges)), len(differ)))
        if differ:
            self.fail("{0} vs {1}: {2} records differ; first: {3}".format(
                coll, row, len(differ), differ[:5]))

    def _assert_plan(self, stmt, tokens):
        plan = str(self._results("EXPLAIN " + stmt))
        missing = [t for t in tokens if t not in plan]
        if missing:
            self.fail("plan for [{0}] lacks {1}: {2}".format(
                stmt, missing, plan[:3000]))

    def _run_checks(self, steps, twin_of=None):
        """Run CHECKS-style steps. `twin_of` maps a collection to its twin
        for "both" steps ({T} is replaced by each)."""
        coll, row = twin_of or (None, None)
        for step in steps:
            kind = step[0]
            if kind == "exec":
                self._results(step[1])
            elif kind == "exec_both":
                for t in (coll, row):
                    self._results(step[1].replace("{T}", t))
            elif kind == "put":
                self._put_pair(coll, row, step[1])
            elif kind == "flush":
                self._flush(step[1])
            elif kind == "compact":
                self._compact(step[1])
            elif kind == "plan":
                self._assert_plan(step[1], step[2])
            elif kind == "diff":
                self._twin_compare(*step[1:])
            elif kind == "one":
                got = self._results(step[1])
                if got != step[2]:
                    self.fail("[{0}] expected {1}, got {2}".format(
                        step[1], step[2], got))
            else:
                got = {t: self._results(step[1].replace("{T}", t))
                       for t in (coll, row)}
                if self._norm(got[coll]) != self._norm(got[row]):
                    self.fail("{0} and {1} differ for [{2}]: {3} vs {4}".format(
                        coll, row, step[1], got[coll], got[row]))
                if step[2] is not None and \
                        self._norm(got[coll]) != self._norm(step[2]):
                    self.fail("[{0}] expected {1}, got {2}".format(
                        step[1].replace("{T}", coll), step[2], got[coll]))

    def _run_case(self, case, coll, row):
        try:
            self._run_checks(CHECKS[case], (coll, row))
        except AssertionError as e:
            if case in KNOWN_CASES:
                self.fail(self._known(KNOWN_CASES[case], e))
            raise

    def _await_restart(self, expect_down=True):
        """Wait for analytics to go down (after a restart request) and come
        back, then re-resolve the coordinator node."""
        end = time.time() + (60 if expect_down else 0)
        while time.time() < end:
            try:
                status = self._run("SELECT 1;", timeout=10)[0]
            except Exception:                            # noqa: BLE001
                break
            if status != "success":
                break
            time.sleep(2)
        if not self.cbas_util.wait_for_cbas_to_recover(
                self.columnar_cluster, timeout=self.RESTART_TIMEOUT) or \
                not self.cbas_util.is_analytics_running(
                    self.columnar_cluster, timeout=self.RESTART_TIMEOUT):
            self.fail("analytics did not come back after the restart; on an "
                      "S3-backed cluster check that the nodes' AWS STS "
                      "credentials are fresh")
        cc_ip = self.cbas_util.retrieve_cc_ip_from_master(self.columnar_cluster)
        for node in self.columnar_cluster.cbas_nodes:
            if node.ip == cc_ip:
                self.columnar_cluster.cbas_cc_node = node

    def _restart(self):
        status, content, _ = self.cbas_util.restart_analytics_cluster_uri(
            self.columnar_cluster)
        if not status:
            self.fail("analytics cluster restart failed: {0}".format(content))
        self._await_restart()

    def _restart_with(self, config_map):
        """Change service settings, restart, and check they took effect.
        The original values are restored (with a restart) in tearDown."""
        before = self._config()
        original = {k: before.get(k) for k in config_map}
        if any(original[k] != v for k, v in config_map.items()):
            self._cleanup.append(("restore {0}".format(original),
                                  lambda: self._set_and_restart(original)))
        self._set_and_restart(config_map)

    def _set_and_restart(self, config_map):
        current = self._config()
        if all(current.get(k) == v for k, v in config_map.items()):
            return
        status, content, _ = \
            self.cbas_util.update_service_parameter_configuration_on_cbas(
                self.columnar_cluster, config_map)
        if not status:
            self.fail("could not set {0}: {1}".format(config_map, content))
        self._restart()
        after = self._config()
        wrong = {k: after.get(k) for k, v in config_map.items()
                 if after.get(k) != v}
        if wrong:
            self.fail("settings did not take effect after restart: {0}"
                      .format(wrong))

    def _wide_legacy(self, coll="orders", batches=None, merge_policy=None):
        """Load orders with the switch off (one column per name), then turn
        it back on without reloading."""
        self._restart_with({COLLAPSE_KEY: False})
        trace = self._provision("orders", coll=coll, batches=batches,
                                merge_policy=merge_policy)
        self._set_and_restart({COLLAPSE_KEY: True})
        return trace

    def _promote_keys(self):
        return [k for k in self._config() if "romote" in k]

    def _assert_promoted(self, before, after, detail):
        """A promotion adds columns; without it the sum stays flat."""
        if sum(after) > sum(before):
            return
        self.fail("{0}: column sum {1} -> {2}".format(detail, sum(before),
                                                      sum(after)))

    def _shell(self, node, cmd):
        shell = RemoteMachineShellConnection(node)
        try:
            output, error = shell.execute_command(cmd)
        finally:
            shell.disconnect()
        return output, error

    def _kill_cbas(self, node):
        shell = RemoteMachineShellConnection(node)
        try:
            shell.kill_process("java", "java", signum=9)
            shell.start_couchbase()
        finally:
            shell.disconnect()
        self._await_restart()

    def _non_cc_cbas_node(self):
        cc = self.columnar_cluster.cbas_cc_node
        for node in self.columnar_cluster.cbas_nodes:
            if node.ip != cc.ip:
                return node
        self.fail("no non-coordinator cbas node available")

    def _disk(self, node):
        """(used, avail, mount, dir) of the node's analytics data disk."""
        dirs = self.cbas_util.get_cbas_data_dirs(node)
        if not dirs:
            self.fail("no analytics data dir on {0}".format(node.ip))
        out, _ = self._shell(node, "df -B1 --output=used,avail,target {0} | "
                                   "tail -1".format(dirs[0]))
        used, avail, mount = out[0].split()
        return int(used), int(avail), mount, dirs[0]

    def _fill_disk(self, leave_free):
        """Leave `leave_free` bytes free on every analytics data disk. The
        filler is removed in tearDown (registered before it is created)."""
        for node in self.columnar_cluster.cbas_nodes:
            _, avail, mount, path = self._disk(node)
            if mount == "/":
                self.fail("analytics data dir on {0} is on /; refusing to fill "
                          "the root filesystem".format(node.ip))
            filler = "{0}/bcs_fill.bin".format(path)
            self._cleanup.append(("rm {0} on {1}".format(filler, node.ip),
                                  lambda n=node, f=filler:
                                  self._shell(n, "rm -f {0}".format(f))))
            size = max(avail - int(leave_free), 0)
            for _ in range(self.FILL_TRIES):
                _, error = self._shell(node, "truncate -s {0} {1} && "
                                             "fallocate -l {0} {1}".format(
                                                 size, filler))
                if error:
                    self.fail("fallocate on {0} failed: {1}".format(
                        node.ip, error))
                free = self._disk(node)[1]
                self.log.info("{0}: {1} bytes free after the fill (target {2})"
                              .format(node.ip, free, int(leave_free)))
                if abs(free - leave_free) <= \
                        self.FILL_SLACK + 0.1 * leave_free:
                    break
                size = max(size + free - int(leave_free), 0)
                time.sleep(5)
            else:
                self.fail("fill on {0} left {1} bytes free, wanted {2}"
                          .format(node.ip, free, int(leave_free)))

    def _components(self, coll):
        """{(node ip, index dir): {component: bytes}} for the local primary
        index of `coll` on every analytics node."""
        found = {}
        for node in self.columnar_cluster.cbas_nodes:
            out, _ = self._shell(
                node, "find {0}/@analytics/*/storage/partition_*/{1}/{2}/{3}"
                      "/*/{3} -maxdepth 1 -type f -name '[0-9]*_[0-9]*_*' "
                      "-printf '%h %f %s\\n' 2>/dev/null".format(
                          self._disk(node)[3], DB, SCOPE, coll))
            for line in out:
                parts = line.split()
                if len(parts) != 3:
                    continue
                comps = found.setdefault((node.ip, parts[0]), {})
                name = "_".join(parts[1].split("_")[:2])
                comps[name] = comps.get(name, 0) + int(parts[2])
        if not found:
            self.fail("no local components of {0} found".format(coll))
        return found

    def _wait_merged(self, coll, timeout):
        """COMPACT returns before its merges finish: wait until every
        partition holds one component. False on timeout."""
        start = time.time()
        while True:
            counts = sorted(len(c) for c in self._components(coll).values())
            if counts[-1] == 1:
                self.log.info("{0} merged to one component per partition in "
                              "{1:.0f} s".format(coll, time.time() - start))
                return True
            if time.time() - start > timeout:
                self.log.info("{0} components per partition after {1} s: {2}"
                              .format(coll, timeout, counts))
                return False
            time.sleep(10)

    def _assert_merge_work(self, coll):
        """COMPACT must have components to merge, or it is a no-op and the
        disk and kill checks around it test nothing."""
        counts = sorted(len(c) for c in self._components(coll).values())
        self.log.info("{0} components per partition before COMPACT: {1}"
                      .format(coll, counts))
        if counts[-1] <= 1:
            self.fail("{0}: every partition holds one component, COMPACT has "
                      "nothing to merge".format(coll))

    def _free_disk(self):
        for node in self.columnar_cluster.cbas_nodes:
            self._shell(node, "rm -f {0}/bcs_fill.bin".format(
                self._disk(node)[3]))

    def _in_thread(self, fn):
        out = {}

        def run():
            try:
                out["result"] = fn()
            except Exception as e:                       # noqa: BLE001
                out["error"] = e

        thread = threading.Thread(target=run)
        thread.start()
        return thread, out

    def _restore_topology_if_shrunk(self):
        """Rebalance a cbas node back in if a topology test left the cluster
        short of the count it started with. Never raises.
        """
        expected = getattr(self, "_expected_cbas_nodes", None)
        if expected is None:
            return
        try:
            actual = len(self.cluster_util.get_nodes_from_services_map(
                self.columnar_cluster, service_type="cbas", get_all_nodes=True,
                servers=self.columnar_cluster.nodes_in_cluster))
            if actual >= expected:
                return
            task, self.columnar_cluster.available_servers = \
                self.rebalance_util.rebalance(
                    cluster=self.columnar_cluster, cbas_nodes_in=1,
                    in_node_services=self._spare_services(),
                    available_servers=self.columnar_cluster.available_servers)
            if not self.rebalance_util.wait_for_rebalance_task_to_complete(
                    task, self.columnar_cluster, True, True):
                self.log.error("COULD NOT restore the cbas node - the cluster "
                               "needs manual repair")
        except Exception as e:                           # noqa: BLE001
            self.log.error("topology restore raised: {0}".format(e))

    # ---------- detection and collapse

    def test_collapse_bound(self):
        """Cases 1, 3, 4, 6, 7, 18: the column count stops rising while new
        names keep arriving (case 3: a fixed set of names is not collapsed),
        and every result matches the twin."""
        trace = self._provision(self.fixture)
        self._assert_bounded(trace, self.flat_from, self.equal_to,
                             self.fixture)
        if self.case == 1:
            self._compact(self.fixture)
            if self._cols(self.fixture) != trace[-1]:
                self.fail("COMPACT changed the column count: {0} -> {1}"
                          .format(trace[-1], self._cols(self.fixture)))
            self._run_checks([_diff("orders", 10000)])
        else:
            self._run_case(self.case, self.fixture, self.fixture + "_row")

    def test_query_set(self):
        """Cases 2, 5, 8, 10, 19, 20, 21, 22: queries on a collapsed fixture
        return their expected values and match the twin."""
        self._provision(self.fixture,
                        fresh=self.case not in READ_ONLY_ON_ORDERS)
        if self.case == 10:
            self._edge_keys()
            return
        self._run_case(self.case, self.fixture, self.fixture + "_row")

    def _edge_keys(self):
        """Case 10: every edge-case name reads back. Over DCP, ingestion may
        reject the empty name; then only document 90001 is missing, from
        both collections, and every other document arrived."""
        counts = {c: self.cbas_util.get_num_items_in_cbas_dataset(
            self.columnar_cluster, self._full(c)) for c in ("keys", "keys_row")}
        if set(counts.values()) == {10006}:
            if self._results("SELECT VALUE COUNT(*) FROM bcs.s.keys x WHERE "
                             "x.id = 90001;") != [0]:
                self.fail("10,006 records but 90001 is present: {0}".format(
                    counts))
            self.log.warning("ingestion skipped document 90001 (empty field "
                             "name); check analytics_error.log for its error")
        elif set(counts.values()) != {10007}:
            self.fail("expected 10,007 records (or 10,006 without the empty "
                      "name) on keys and keys_row, got {0}".format(counts))
        n = counts["keys"]
        self._run_checks(CHECKS[10][:2] + [_diff("keys", n, key="id")],
                         ("keys", "keys_row"))

    def test_null_missing(self):
        """Case 9: {}, missing, null and a string in place of a collapsed
        object read back exactly."""
        self._provision("orders")
        self._run_case(9, "orders", "orders_row")

    def test_field_order(self):
        """Case 54: a collapsed object may return its fields in another
        order (RC-8, logged), but = still finds it equal to the twin's: as
        whole records, as the object itself, in a constructor, name by name
        and through OBJECT_REMOVE and OBJECT_PUT."""
        self._provision("orders", fresh=False)
        ids = self._results(
            "SELECT VALUE o.order_id FROM bcs.s.orders o WHERE o.items.sku_HOT "
            "IS NOT MISSING AND o.items.sku_WARM IS NOT MISSING ORDER BY "
            "o.order_id LIMIT 20;")
        reordered = 0
        for i in ids:
            # The order of the names in the response; OBJECT_NAMES() returns
            # the same order for both, so it cannot show the difference.
            names = [list(self._results(
                "SELECT VALUE o.items FROM bcs.s.{0} o WHERE o.order_id = {1};"
                .format(t, i))[0]) for t in ("orders", "orders_row")]
            kv = self._kv_get("orders", i) if "orders" in self._dcp_of else None
            reordered += names[0] != names[1]
            self.log.info("order {0} item names: orders {1} | orders_row {2} "
                          "| KV {3}".format(i, names[0], names[1],
                                            list(kv["items"]) if kv else None))
        self.log.info("{0} of {1} sampled orders return items in another "
                      "order (RC-8, not judged)".format(reordered, len(ids)))

        def unequal(cond):
            return "SUM(CASE WHEN {0} THEN 0 ELSE 1 END)".format(cond)
        by_name = ("(SELECT VALUE p FROM OBJECT_PAIRS(c.items) p ORDER BY "
                   "p.name) = (SELECT VALUE p FROM OBJECT_PAIRS(r.items) p "
                   "ORDER BY p.name)")
        checks = (("whole records", "c = r"),
                  ("items", "c.items = r.items"),
                  ("items in a constructor", '{"v": c.items} = {"v": r.items}'),
                  ("items name by name", by_name),
                  ("OBJECT_REMOVE(items)", 'OBJECT_REMOVE(c.items, "sku_HOT") '
                                           '= OBJECT_REMOVE(r.items, "sku_HOT")'),
                  ("OBJECT_PUT(items)", 'OBJECT_PUT(c.items, "sku_NEW", 1) = '
                                        'OBJECT_PUT(r.items, "sku_NEW", 1)'))
        counts = self._results(
            "SELECT VALUE [COUNT(*), {0}] FROM bcs.s.orders c JOIN "
            "bcs.s.orders_row r ON c.order_id = r.order_id;".format(
                ", ".join(unequal(cond) for _, cond in checks)))[0]
        differing = dict(zip((label for label, _ in checks), counts[1:]))
        self.log.info("joined {0}; differing per comparison: {1}".format(
            counts[0], differing))
        if counts[0] != 10000:
            self.fail("joined {0} orders, expected 10000".format(counts[0]))
        wrong = {k: n for k, n in differing.items() if n}
        if wrong:
            self.fail("the collapsed orders differ from the twin: {0}".format(
                wrong))

    def test_wide_document(self):
        """Case 11: one document with 100,000 dynamic names is stored."""
        names = self.input.param("wide_names", 100000)
        self._create("wide", "id")
        status, _, errors, _, _, _ = self._run(
            "INSERT INTO bcs.s.wide ({{\"id\": 1, \"m\": OBJECT_CONCAT((SELECT"
            " VALUE {{\"k_\" || to_string(k): k}} FROM range(1, {0}) AS k))}});"
            .format(names), timeout=self.input.param("insert_timeout", 1800))
        insert_error = None if status == "success" else errors
        self._flush("wide")
        self._load("wide", 'WITH b AS {b} SELECT VALUE {"id": 1000 + i, "m": '
                           'OBJECT_CONCAT((SELECT VALUE {"n_" || to_string(i) '
                           '|| "_" || to_string(k): k} FROM range(0, 4) AS k))}'
                           ' FROM range(b*1000, b*1000 + 999) AS i', range(5))
        self._compact("wide")
        if insert_error:
            self.fail(self._known("case 11 wide insert (to be filed)",
                                  "a {0}-name document was not stored: {1}"
                                  .format(names, insert_error)))
        self._run_checks([
            ("one", "SELECT VALUE OBJECT_LENGTH(w.m) FROM bcs.s.wide w WHERE "
                    "w.id = 1;", [names]),
            ("one", "SELECT VALUE COUNT(*) FROM bcs.s.wide w;", [5001])])

    def test_leaf_size_cap(self):
        """Case 12: large maps still honour max-leaf-node-size."""
        self._create("bigmap", "id",
                     with_extra={"max-leaf-node-size": "1MB"})
        self._load("bigmap", 'WITH b AS {b} SELECT VALUE {"id": i, "m": '
                             'OBJECT_CONCAT((SELECT VALUE {"v_" || to_string(i)'
                             ' || "_" || to_string(k): repeat("x", 64)} FROM '
                             'range(0, 1999) AS k))} FROM range(b*200, b*200 + '
                             '199) AS i', range(10))
        self._run_checks([("one", "SELECT VALUE COUNT(*) FROM bcs.s.bigmap b "
                                  "UNNEST OBJECT_PAIRS(b.m) AS p;", [4000000])])
        if self.cbas_util.get_collection_storage_size(
                self.columnar_cluster, DB, SCOPE, "bigmap") is None:
            self.fail("storage-size returned nothing for bigmap")

    # ---------- promotion (Gerrit 22298)

    def test_promotion(self):
        """Cases 13-17: names that become popular after the collapse get
        their own column; the cap, no demotion, old map values and a type
        change are honoured."""
        if self.scenario == "bar":
            trace = self._provision("orders_promo")
            self._run_checks([
                ("both", "SELECT VALUE [COUNT(o.items.p40), COUNT(o.items.p31),"
                         " COUNT(o.items.p30), COUNT(o.items.p29), "
                         "COUNT(o.items.p20)] FROM bcs.s.{T} o;",
                 [[2800, 2170, 2100, 2030, 1400]])],
                ("orders_promo", "orders_promo_row"))
            self._assert_promoted(trace[2], trace[-1], "p40 (40%) promotion")
            self._cbo_record("orders_promo", ["SELECT VALUE COUNT(o.items.p40)"
                                              " FROM bcs.s.{T} o;"], analyze=True)
        elif self.scenario == "cap":
            keys = [k for k in self._promote_keys() if "ax" in k]
            if not keys:
                self.fail(self._known(
                    "promote options not exposed",
                    "the config service has no storageColumnCollapsePromote* "
                    "setting, so the cap cannot be set"))
            cap = self.input.param("promote_cap", 5)
            self._restart_with({keys[0]: cap})
            trace = self._provision("capped")
            self._run_checks([
                ("both", "SELECT VALUE [COUNT(*), MIN(c), MAX(c)] FROM (SELECT "
                         "p.name, COUNT(*) AS c FROM bcs.s.{T} o UNNEST "
                         "OBJECT_PAIRS(o.items) AS p WHERE p.name LIKE "
                         "\"hot_%\" GROUP BY p.name) AS t;", [[50, 3500, 3500]])],
                ("capped", "capped_row"))
            self._assert_promoted(trace[2], trace[-1], "hot name promotion")
            grown = [a - b for a, b in zip(trace[-1], trace[2], strict=True)]
            if max(grown) > cap:
                self.fail("a partition promoted {0} names, cap {1}".format(
                    max(grown), cap))
        elif self.scenario == "late":
            self._provision("orders")
            self._upsert_pair(
                "orders", "orders_row",
                "SELECT VALUE OBJECT_PUT(o, \"items\", OBJECT_PUT(o.items, "
                "\"sku_LATE\", 3)) FROM {T} o WHERE o.order_id % 1000 = 0")
            self._flush("orders")
            before = self._cols("orders")
            trace = self._extra_batches("orders", LATE, list(range(10, 15)),
                                        "orders_row")
            self._run_checks([
                ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE "
                         "o.items.sku_LATE = 3;", [3010]),
                ("both", "SELECT VALUE o.order_id FROM bcs.s.{T} o WHERE "
                         "o.items.sku_LATE = 3 AND o.order_id < 10000 ORDER BY "
                         "o.order_id;", list(range(0, 10000, 1000))),
                ("compact", "orders"),
                ("one", "SELECT VALUE COUNT(*) FROM bcs.s.orders o WHERE "
                        "o.items.sku_LATE = 3;", [3010])],
                ("orders", "orders_row"))
            self._assert_promoted(before, trace[-1], "sku_LATE (60%) promotion")
        elif self.scenario in ("cold", "type"):
            trace = self._provision("orders_promo")
            doc, expected = (COLD, ("both", "SELECT VALUE COUNT(*) FROM "
                                    "bcs.s.{T} o WHERE o.items.p40 IS NOT "
                                    "MISSING;", [2800])) \
                if self.scenario == "cold" else \
                (UNION, ("both", "SELECT get_type(o.items.p40) AS t, COUNT(*) "
                         "AS c FROM bcs.s.{T} o WHERE o.items.p40 IS NOT "
                         "MISSING GROUP BY get_type(o.items.p40) ORDER BY t;",
                         [{"t": "bigint", "c": 2800},
                          {"t": "string", "c": 2000}]))
            last = 20 if self.scenario == "cold" else 15
            self._extra_batches("orders_promo", doc, list(range(10, last)),
                                "orders_promo_row")
            if self.scenario == "cold":
                self._compact("orders_promo")
            self._run_checks([expected], ("orders_promo", "orders_promo_row"))
            self._assert_promoted(trace[2], trace[-1], "p40 promotion")
            if sum(self._cols("orders_promo")) < sum(trace[-1]):
                self.fail("a promoted column was dropped (no demotion, RC-3)")
        else:
            self.fail("unknown scenario {0}".format(self.scenario))

    # ---------- writes on collapsed data

    def test_upsert(self):
        """Case 24: UPSERT that removes, adds and changes map keys."""
        self._provision("orders")
        for t in ("orders", "orders_row"):
            self._results(
                "UPSERT INTO bcs.s.{0} (SELECT VALUE OBJECT_PUT(o, \"items\", "
                "OBJECT_CONCAT(OBJECT_REMOVE(o.items, \"sku_\" || to_string("
                "200000 + o.order_id)), {{\"sku_U\" || to_string(o.order_id): "
                "5}})) FROM bcs.s.{0} o WHERE o.order_id % 10 = 3);".format(t))
        self._flush("orders")
        pairs = ("SELECT VALUE [COUNT(*), SUM(p.`value`)] FROM bcs.s.{T} o "
                 "UNNEST OBJECT_PAIRS(o.items) AS p;")
        self._run_checks([("both", pairs, [[26000, 98000]]),
                          ("compact", "orders"),
                          ("one", pairs.replace("{T}", "orders"),
                           [[26000, 98000]]),
                          _diff("orders", 10000)], ("orders", "orders_row"))

    def test_delete(self):
        """Case 25: deleting records leaves no orphan values."""
        self._provision("orders")
        for t in ("orders", "orders_row"):
            self._results("DELETE FROM bcs.s.{0} o WHERE o.order_id % 2 = 0;"
                          .format(t))
        self._flush("orders")
        pairs = "SELECT VALUE COUNT(*) FROM bcs.s.{T} o UNNEST OBJECT_PAIRS(o.items) AS p;"
        self._run_checks([
            ("both", "SELECT VALUE [COUNT(*), SUM(o.total)] FROM bcs.s.{T} o;",
             [[5000, 1250000]]),
            ("both", pairs, [13000]), ("compact", "orders"),
            ("one", pairs.replace("{T}", "orders"), [13000])],
            ("orders", "orders_row"))

    def test_update(self):
        """Case 26: SQL++ UPDATE on a column name, a map-only name and the
        whole object."""
        self._provision("orders")
        for stmt in ("UPDATE bcs.s.{0} AS o SET o.items.sku_HOT = 0 WHERE "
                     "o.order_id < 100;",
                     "UPDATE bcs.s.{0} AS o SET o.items.sku_105005 = 0 WHERE "
                     "o.order_id = 5005;",
                     "UPDATE bcs.s.{0} AS o SET o.items = {{\"only\": 1}} WHERE"
                     " o.order_id = 9999;"):
            for t in ("orders", "orders_row"):
                self._results(stmt.format(t))
        self._run_checks([
            ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE "
                     "o.items.sku_HOT = 9;", [3960]),
            ("both", "SELECT VALUE o.items.sku_105005 FROM bcs.s.{T} o WHERE "
                     "o.order_id = 5005;", [0]),
            ("both", "SELECT VALUE o.items FROM bcs.s.{T} o WHERE o.order_id ="
                     " 9999;", [{"only": 1}])], ("orders", "orders_row"))

    # ---------- indexes and plans

    def _index(self, name, fields, coll, exclude=False):
        """CREATE INDEX; returns the errors of a rejected statement."""
        status, _, errors, _, _, _ = self._run(
            self.cbas_util.generate_create_index_cmd(
                name, [fields], self._full(coll), exclude=exclude))
        return None if status == "success" else errors

    def _plan_uses(self, stmt, coll):
        """The index names an EXPLAIN of `stmt` on `coll` searches."""
        plan = str(self._results("EXPLAIN " + stmt.replace("{T}", coll)))
        if "index-search" not in plan:
            self.fail("no index search for [{0}] on {1}: {2}".format(
                stmt, coll, plan[:3000]))
        return plan

    def _scan_parity(self, coll, row, steps, explain=None):
        """("both", sql, expected) steps on the collection and the twin,
        plus the same filter with every conjunct marked skip-index; with
        `explain`, each statement's plan must search the index given."""
        skipped = []
        for _, stmt, expected in steps:
            head, sep, cond = stmt.partition(" WHERE ")
            hinted = " AND ".join("/*+ skip-index */ " + c
                                  for c in cond.rstrip(";").split(" AND "))
            skipped.append(("one", (head + sep + hinted + ";").replace(
                "{T}", coll), expected))
        self._run_checks(list(steps) + skipped, (coll, row))
        for (_, stmt, _), name in zip(steps, explain or [], strict=False):
            if name and name not in self._plan_uses(stmt, coll):
                self.fail("EXPLAIN of [{0}] on {1} does not use {2}".format(
                    stmt, coll, name))

    def test_secondary_index(self):
        """Case 30: regular and array indexes on keys with their own column,
        map-only, split, promoted and root-map keys, and keys inside array
        elements, return the same rows as a scan before and after updates,
        deletes and COMPACT."""
        self._provision("orders")
        for name, field in (("ix_hot", "items.sku_HOT:bigint"),
                            ("ix_rare", "items.sku_105005:bigint")):
            errors = self._index(name, field, "orders")
            if errors:
                self.fail("could not create {0}: {1}".format(name, errors))
        hot = "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE o.items.sku_HOT = 9;"
        rare = ("SELECT VALUE o.order_id FROM bcs.s.{T} o WHERE "
                "o.items.sku_105005 = 2;")
        self._scan_parity("orders", "orders_row",
                          [("both", hot, [4000]), ("both", rare, [5005])],
                          explain=["ix_hot", "ix_rare"])
        self._extra_batches("orders", ORDER, [10], "orders_row")
        orders_steps = [("both", hot, [4400]), ("both", rare, [5005])]
        self._run_checks(orders_steps, ("orders", "orders_row"))

        # Regular indexes created on the empty pd, before any collapse.
        self._create("pd", "id")
        self._create("pd_row", "id", ROW_FORMAT, kv="pd")
        for name, fields in (("ix_early", "items.early:bigint"),
                             ("ix_late", "items.late:bigint"),
                             ("ix_root", "r_1234:bigint"),
                             ("ix_tot_late", "total:bigint, items.late:bigint")):
            errors = self._index(name, fields, "pd")
            if errors:
                self.fail("could not create {0}: {1}".format(name, errors))
        spec = FIXTURES["pd"]
        self._load("pd", spec["batch"], spec["batches"], "pd_row", spec["row"])
        count = "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE "
        pd_preds = ["o.items.early = 1;", "o.items.early = 2;",
                    "o.items.late = 3;", "o.items.late = 7;",
                    "o.r_1234 = 1234;", "o.total < 10 AND o.items.late = 3;",
                    "o.total < 10 AND o.items.late = 7;"]
        pd_names = ["ix_early", "ix_early", "ix_late", "ix_late", "ix_root",
                    None, None]

        def pd_steps(expected):
            return [("both", count + p, [v])
                    for p, v in zip(pd_preds, expected, strict=True)]

        self._scan_parity("pd", "pd_row", pd_steps([10, 10, 21, 3000, 1, 21,
                                                    60]), explain=pd_names)
        plans = " ".join(self._plan_uses(count + p, "pd")
                         for p in pd_preds[5:])
        if "ix_tot_late" not in plans and "ix_late" not in plans:
            self.fail("the composite filters use neither ix_tot_late nor "
                      "ix_late")

        # Array indexes, also created before any data.
        self._create("ev", "id")
        self._create("ev_row", "id", ROW_FORMAT, kv="ev")
        for name, fields in (
                ("ix_ev_type", "UNNEST SecureBank SELECT EVENT_DATA.`type`: "
                               "string"),
                ("ix_ev_user", "UNNEST SecureBank SELECT "
                               "EVENT_DATA.linked_users.u_5005: bigint"),
                ("ix_ev_p40", "UNNEST SecureBank SELECT "
                              "EVENT_DATA.linked_users.p40: bigint"),
                ("ix_ev_sku", "UNNEST items.sku_105005: bigint")):
            errors = self._index(name, fields, "ev", exclude=True)
            if errors and "Syntax error" in str(errors):
                self.fail("CREATE INDEX {0} has a syntax error: {1}".format(
                    name, errors))
            if errors:
                self.fail(self._known("array indexes on column collections",
                                      "{0} rejected: {1}".format(name, errors)))
        spec = FIXTURES["ev"]
        self._load("ev", spec["batch"], spec["batches"], "ev_row", spec["row"])
        some = ("SELECT VALUE {0} FROM bcs.s.{{T}} e WHERE SOME sb IN "
                "e.SecureBank SATISFIES sb.EVENT_DATA.{1};")
        ev_stmts = [some.format("COUNT(*)", "`type` = \"login\""),
                    some.format("e.id", "linked_users.u_5005 = 5005"),
                    some.format("COUNT(*)", "linked_users.p40 = 3"),
                    "SELECT VALUE e.id FROM bcs.s.{T} e WHERE SOME x IN "
                    "e.items.sku_105005 SATISFIES x = 101;"]
        ev_names = ["ix_ev_type", "ix_ev_user", "ix_ev_p40", "ix_ev_sku"]

        def ev_steps(expected):
            return [("both", s, v)
                    for s, v in zip(ev_stmts, expected, strict=True)]

        self._run_checks(ev_steps([[5000], [5005], [400], [5005]]),
                         ("ev", "ev_row"))
        for stmt, name in zip(ev_stmts, ev_names, strict=True):
            if name not in self._plan_uses(stmt, "ev"):
                self.fail("EXPLAIN of [{0}] does not use {1}".format(stmt,
                                                                    name))

        # Updates and deletes, then the same queries.
        self._upsert_pair(
            "pd", "pd_row", "SELECT VALUE OBJECT_PUT(o, \"items\", "
            "OBJECT_REMOVE(o.items, \"early\")) FROM {T} o WHERE o.id BETWEEN"
            " 9000 AND 9004")
        self._delete_pair("pd", "pd_row", [3000, 3001, 3002])
        event = ("SELECT VALUE OBJECT_PUT(e, \"SecureBank\", [e.SecureBank[0],"
                 " {{\"EVENT_DATA\": OBJECT_PUT(e.SecureBank[1].EVENT_DATA, "
                 "{0})}}]) FROM {{T}} e WHERE {1}")
        self._upsert_pair("ev", "ev_row", event.format("\"type\", \"audit\"",
                                                       "e.id < 100"))
        self._upsert_pair("ev", "ev_row", event.format(
            "\"linked_users\", OBJECT_REMOVE(e.SecureBank[1].EVENT_DATA."
            "linked_users, \"u_5005\")", "e.id = 5005"))
        self._delete_pair("ev", "ev_row", list(range(9000, 10000)))
        for coll in ("pd", "ev"):
            self._flush(coll)
        audit = ("both", some.format("COUNT(*)", "`type` = \"audit\""), [100])
        after = (pd_steps([10, 5, 18, 3000, 1, 18, 60]),
                 ev_steps([[4450], [], [343], [5005]]) + [audit])
        self._scan_parity("pd", "pd_row", after[0])
        self._scan_parity("ev", "ev_row", after[1])

        for coll in ("orders", "pd", "ev"):
            self._compact(coll)
        self._scan_parity("orders", "orders_row", orders_steps)
        self._scan_parity("pd", "pd_row", after[0])
        self._scan_parity("ev", "ev_row", after[1])

    def test_analyze(self):
        """Case 31: ANALYZE COLLECTION and CBO plans work on collapsed data."""
        self._provision("orders", fresh=False)
        if not self.cbas_util.create_sample_for_analytics_collections(
                self.columnar_cluster, self._full("orders"), analytics=False):
            self.fail("ANALYZE COLLECTION failed")
        if not self.cbas_util.verify_sample_present_in_Metadata(
                self.columnar_cluster, "orders", dataverse_name=SCOPE):
            self.fail("no sample index for orders in Metadata.`Index`")
        stmt = ("SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE o.items.sku_HOT ="
                " 9 AND o.customer = \"acme\";")
        self._run_checks([("both", stmt, [1334])], ("orders", "orders_row"))
        self._results("EXPLAIN " + stmt.replace("{T}", "orders"))
        self._cbo_record("orders", CBO_QUERIES)

    @staticmethod
    def _plan_cardinalities(plan):
        """Every optimizer-estimates cardinality in a plan."""
        found = []

        def walk(node):
            if isinstance(node, dict):
                estimates = node.get("optimizer-estimates")
                if isinstance(estimates, dict) and "cardinality" in estimates:
                    found.append(estimates["cardinality"])
                for value in node.values():
                    walk(value)
            elif isinstance(node, list):
                for value in node:
                    walk(value)

        walk(plan)
        return found

    def _cbo_record(self, coll, stmts, analyze=False):
        """Informational, for CBO costing: log each statement's estimated
        cardinalities next to the pages it read. Never fails on numbers."""
        if analyze and not self.cbas_util.create_sample_for_analytics_collections(
                self.columnar_cluster, self._full(coll), analytics=False):
            self.fail("ANALYZE COLLECTION {0} failed".format(coll))
        for stmt in stmts:
            sql = stmt.replace("{T}", coll)
            estimates = self._plan_cardinalities(self._results("EXPLAIN " + sql))
            run = self._analytics_request(sql)
            if run.get("status") != "success":
                self.fail("[{0}] failed: {1}".format(sql, run.get("errors")))
            self.log.info("CBO {0} | estimated cardinalities {1} | "
                          "bufferCachePageReadCount {2} | elapsed {3} | [{4}]"
                          .format(coll, estimates, run["metrics"].get(
                              "bufferCachePageReadCount"), run["metrics"].get(
                              "elapsedTime"), sql))

    def test_row_format(self):
        """Case 39: the column-count function rejects ROW collections."""
        self._provision("orders", fresh=False)
        if not self.cbas_util.get_estimated_column_count(
                self.columnar_cluster, DB, SCOPE, "orders_row",
                validate_error_msg=True, expected_error_code=24283,
                expected_error="Retrieving estimated column count is not "
                               "applicable to storage format type: ROW"):
            self.fail("column count on a ROW collection did not fail with 24283")

    # ---------- configuration and restart (fresh AWS STS creds on S3 clusters)

    def test_whole_read_pages(self):
        """Case 23: whole-record reads touch far fewer pages on a collapsed
        collection than on a wide one; fixed-field reads are unchanged."""
        self._provision("orders")
        self._restart_with({COLLAPSE_KEY: False})
        self._provision("orders", coll="orders_off", twin=False)
        self._set_and_restart({COLLAPSE_KEY: True})
        for coll in ("orders", "orders_off"):
            self._compact(coll)
        ratio = self.input.param("page_ratio", 5)
        queries = {"a": "SELECT VALUE o FROM bcs.s.{0} o;",
                   "b": "SELECT VALUE o.items FROM bcs.s.{0} o;",
                   "c": "SELECT o.customer, COUNT(*) AS c FROM bcs.s.{0} o "
                        "WHERE o.total < 10 GROUP BY o.customer;"}
        pages = {}
        for key, stmt in queries.items():
            seen = {}
            for coll in ("orders", "orders_off", "orders_row"):
                runs = [self._analytics_request(stmt.format(coll))
                        for _ in range(3)]
                if any(r.get("status") != "success" for r in runs):
                    self.fail("[{0}] failed on {1}".format(key, coll))
                seen[coll] = self._norm(runs[0]["results"])
                pages[(key, coll)] = min(
                    r["metrics"].get("bufferCachePageReadCount", 0) for r in runs)
            if len({tuple(v) for v in seen.values()}) != 1:
                self.fail("query {0} results differ across collections".format(key))
        self.log.info("bufferCachePageReadCount: {0}".format(pages))
        for key in ("a", "b"):
            if pages[(key, "orders")] * ratio > pages[(key, "orders_off")]:
                self.fail("query {0}: {1} pages collapsed vs {2} wide, target "
                          "at least {3}x fewer (RC-10 proposal)".format(
                              key, pages[(key, "orders")],
                              pages[(key, "orders_off")], ratio))
        on, off = pages[("c", "orders")], pages[("c", "orders_off")]
        if abs(on - off) > 0.1 * max(on, off):
            self.fail("fixed-field query pages differ by more than 10%: {0} vs"
                      " {1}".format(on, off))
        if sum(self._cols("orders_off")) <= sum(self._cols("orders")):
            self.fail("the wide copy is not wider than the collapsed one")
        for coll in ("orders", "orders_off"):
            self._cbo_record(coll, CBO_QUERIES, analyze=True)

    def test_switch_off(self):
        """Case 38: the switch defaults to on; turning it off after a
        collapse keeps data readable and the object collapsed."""
        if self._config().get(COLLAPSE_KEY) is not True:
            self.fail("{0} is not true by default".format(COLLAPSE_KEY))
        self._provision("orders")
        before = self._cols("orders")
        self._restart_with({COLLAPSE_KEY: False})
        trace = self._extra_batches("orders", ORDER, [10, 11, 12], "orders_row")
        if sum(trace[-1]) != sum(before):
            self.fail("items gained columns with the switch off: {0} -> {1}"
                      .format(sum(before), sum(trace[-1])))
        self._run_checks([_diff("orders", 13000), ("compact", "orders"),
                          _diff("orders", 13000)])
        if self._cols("orders") != trace[-1]:
            self.fail("COMPACT changed the column count with the switch off")

    def test_compact_legacy(self):
        """Cases 32 (shrink) and 33 (coexist): wide components left by the
        switch being off, then COMPACT or ordinary merges. COMPACT keeps the
        old wide columns (no re-shred), and new names collapse."""
        if self.scenario == "shrink":
            wide = self._wide_legacy()[-1]
            thread, out = self._in_thread(
                lambda: self._run_checks([_diff("orders", 10000)]))
            self._compact("orders")
            thread.join(self.QUERY_TIMEOUT)
            if "error" in out:
                self.fail("query during COMPACT failed: {0}".format(out["error"]))
            self._run_checks(CHECKS[2], ("orders", "orders_row"))
            after = self._cols("orders")
            if sum(after) < sum(wide):
                self.fail("COMPACT rewrote the old wide data: column sum {0} "
                          "-> {1}".format(sum(wide), sum(after)))
            trace = self._extra_batches("orders", ORDER, list(range(10, 15)),
                                        "orders_row")
            self._assert_bounded([after] + trace)
            self._run_checks([_diff("orders", 15000)])
        elif self.scenario == "coexist":
            self._restart_with({COLLAPSE_KEY: False})
            self._provision("orders", batches=range(5))
            self._set_and_restart({COLLAPSE_KEY: True})
            self._extra_batches("orders", ORDER, list(range(5, 10)), "orders_row")
            self._twin_insert("orders_row", FIXTURES["orders"]["row"].replace(
                "range(0, 9999)", "range(0, 4999)"))
            checks = CHECKS[2] + CHECKS[19]
            self._run_checks(checks, ("orders", "orders_row"))
            before = self._cols("orders")
            small = ("WITH b AS {b} SELECT VALUE " + ORDER
                     + " FROM range(10000 + b*100, 10000 + b*100 + 99) AS i")
            self._load("orders", small, range(20), "orders_row",
                       "SELECT VALUE " + ORDER + " FROM range(10000, 11999) AS i")
            self._run_checks([_diff("orders", 12000)] + CHECKS[19],
                             ("orders", "orders_row"))
            if sum(self._cols("orders")) < sum(before):
                self.fail("ordinary merges shrank the schema (RC-5 says never)")
        else:
            self.fail("unknown scenario {0}".format(self.scenario))

    def test_compact_disk(self):
        """Cases 34 (peak, tight) and 35 (no_space): COMPACT's temporary
        disk. On an S3-backed cluster the local disk is a cache, so read
        the numbers with that in mind. tight and no_space keep every flushed
        component unmerged, so COMPACT has work to do."""
        if self.scenario == "peak":
            self._wide_legacy()
        else:
            self._wide_legacy(merge_policy="no-merge")
            self._assert_merge_work("orders")
        size = self.cbas_util.get_collection_storage_size(
            self.columnar_cluster, DB, SCOPE, "orders")
        nodes = self.columnar_cluster.cbas_nodes
        share = size / len(nodes)
        if self.scenario == "peak":
            base = sum(self._disk(n)[0] for n in nodes)
            thread, out = self._in_thread(lambda: (
                self._compact("orders"),
                self._wait_merged("orders", self.MERGE_TIMEOUT))[1])
            peak = 0
            while thread.is_alive():
                peak = max(peak, sum(self._disk(n)[0] for n in nodes) - base)
                time.sleep(1)
            if "error" in out:
                self.fail("COMPACT failed: {0}".format(out["error"]))
            if not out["result"]:
                self.fail("COMPACT's merges did not finish in {0} s".format(
                    self.MERGE_TIMEOUT))
            if peak > size * 1.01:
                self.fail("COMPACT used {0} extra bytes, collection is {1}"
                          .format(peak, size))
            if sum(self._disk(n)[0] for n in nodes) > base * 1.01:
                self.fail("COMPACT did not give its disk back")
            self._run_checks(CHECKS[2], ("orders", "orders_row"))
        elif self.scenario == "tight":
            self._fill_disk(1.1 * share)
            self._compact("orders")
            if not self._wait_merged("orders", self.MERGE_TIMEOUT):
                self.fail("COMPACT's merges did not finish in {0} s with 1.1 x "
                          "the share free".format(self.MERGE_TIMEOUT))
            self._free_disk()
            self._run_checks(CHECKS[2], ("orders", "orders_row"))
        elif self.scenario == "no_space":
            smallest = min(b for c in self._components("orders").values()
                           for b in c.values())
            self.log.info("smallest orders component: {0} bytes"
                          .format(smallest))
            self._fill_disk(0.5 * smallest)
            accepted = self.cbas_util.compact_dataset(self.columnar_cluster,
                                                      self._full("orders"))
            self.log.info("COMPACT without enough free disk returned {0}"
                          .format(accepted))
            if not self.cbas_util.wait_for_cbas_to_recover(
                    self.columnar_cluster, timeout=self.RESTART_TIMEOUT):
                self.fail("analytics went down after COMPACT on a full disk")
            if self._wait_merged("orders", self.NO_SPACE_WAIT):
                self.fail("COMPACT merged every partition without enough free "
                          "disk")
            self._free_disk()
            self._run_checks(CHECKS[2], ("orders", "orders_row"))
            self._compact("orders")
            if not self._wait_merged("orders", self.MERGE_TIMEOUT):
                self.fail("COMPACT's merges did not finish in {0} s after the "
                          "disk was freed".format(self.MERGE_TIMEOUT))
        else:
            self.fail("unknown scenario {0}".format(self.scenario))

    def test_kill_during_compact(self):
        """Case 36: killing cbas during COMPACT neither loses nor duplicates
        data, and a second COMPACT succeeds."""
        self._wide_legacy(merge_policy="no-merge")
        self._assert_merge_work("orders")
        thread, _ = self._in_thread(lambda: self._run(
            "COMPACT DATASET {0};".format(self._full("orders"))))
        time.sleep(self.input.param("kill_delay", 5))
        self._kill_cbas(self._non_cc_cbas_node())
        thread.join(self.QUERY_TIMEOUT)
        self._run_checks(CHECKS[2], ("orders", "orders_row"))
        self._compact("orders")

    def test_page_zero_writer(self):
        """Case 40: collapse and reads work with every page-zero writer."""
        writer = self.input.param("writer", "default")
        self._restart_with({PAGE_ZERO_KEY: writer})
        coll = "orders_" + writer
        trace = self._provision("orders", coll=coll)
        self._assert_bounded(trace)
        self._run_checks([_diff(coll, 10000)])

    def test_restart_state(self):
        """Case 41: after a restart new batches stay collapsed (restart);
        a flush killed after the collapse recovers (kill_flush); promoted
        names stay promoted (promoted)."""
        if self.scenario == "restart":
            self._provision("orders")
            before = self._cols("orders")
            self._restart()
            trace = self._extra_batches("orders", ORDER, list(range(10, 15)),
                                        "orders_row")
            if sum(trace[-1]) > sum(before):
                self.fail("columns grew after the restart: {0} -> {1}".format(
                    sum(before), sum(trace[-1])))
            self._run_checks([_diff("orders", 15000)])
        elif self.scenario == "kill_flush":
            for repeat in range(self.input.param("kill_repeats", 5)):
                self._provision("orders", batches=range(6))
                self._put("orders", _sql(FIXTURES["orders"]["batch"], 6))
                thread, _ = self._in_thread(lambda: self._flush("orders"))
                time.sleep(repeat)
                self._kill_cbas(self._non_cc_cbas_node())
                thread.join(self.FLUSH_TIMEOUT)
                self._flush("orders")
                self._load("orders", FIXTURES["orders"]["batch"], range(7, 10))
            self._twin_insert("orders_row", FIXTURES["orders"]["row"])
            self._run_checks(CHECKS[2][:4], ("orders", "orders_row"))
        elif self.scenario == "promoted":
            trace = self._provision("orders_promo")
            self._assert_promoted(trace[2], trace[-1], "p40 promotion")
            self._restart()
            if sum(self._cols("orders_promo")) < sum(trace[-1]):
                self.fail("promoted columns lost after the restart")
        else:
            self.fail("unknown scenario {0}".format(self.scenario))

    def _spare_services(self):
        """Services for a node rebalanced in: the spare's own list from the
        ini (an OI node must run kv and cbas together)."""
        spare = self.columnar_cluster.available_servers
        return (spare[0].services if spare else "") or "kv,cbas"

    def test_rebalance(self):
        """Case 42: rebalancing a node in, then out, moves collapsed
        partitions without changing results."""
        if not self.columnar_cluster.available_servers:
            self.fail("needs a spare node in the ini (available_servers)")
        self._provision("orders")
        bound = max(self._cols("orders"))
        before_nodes = list(self.columnar_cluster.nodes_in_cluster)
        self._expected_cbas_nodes = len(
            self.cluster_util.get_nodes_from_services_map(
                self.columnar_cluster, service_type="cbas", get_all_nodes=True,
                servers=before_nodes))
        for step, batch in (("in", 10), ("out", 11)):
            if step == "in":
                kwargs = {"cbas_nodes_in": 1,
                          "in_node_services": self._spare_services()}
            else:
                added = [n for n in self.columnar_cluster.nodes_in_cluster
                         if n.ip not in {b.ip for b in before_nodes}]
                kwargs = {"cbas_nodes_out": 1, "exclude_nodes":
                          [self.columnar_cluster.master] + added}
            task, self.columnar_cluster.available_servers = \
                self.rebalance_util.rebalance(
                    cluster=self.columnar_cluster,
                    available_servers=self.columnar_cluster.available_servers,
                    **kwargs)
            if not self.rebalance_util.wait_for_rebalance_task_to_complete(
                    task, self.columnar_cluster, True, True):
                self.fail("rebalance {0} failed".format(step))
            self._await_restart(expect_down=False)
            if max(self._cols("orders")) > bound:
                self.fail("a moved partition exceeds the bound after rebalance"
                          " {0}".format(step))
            self._run_checks([_diff("orders", batch * 1000), CHECKS[2][1]],
                             ("orders", "orders_row"))
            trace = self._extra_batches("orders", ORDER, [batch], "orders_row")
            if max(trace[-1]) > bound:
                self.fail("batch {0} added columns after rebalance {1}".format(
                    batch, step))

    # ---------- remote, S3 and transforms

    def _match_kv(self, coll, ids, pk="id", expect=None):
        """The records of `ids` in `coll` equal their KV documents (passed
        through `expect`, e.g. a transform, when given)."""
        got = {r[pk]: r for r in self._results(
            "SELECT VALUE x FROM {0} x WHERE x.{1} IN {2};".format(
                self._full(coll), pk, json.dumps(list(ids))))}
        for i in ids:
            doc = self._kv_get(coll, i)
            want = expect(doc) if expect and doc is not None else doc
            if got.get(i) != want:
                self.fail("{0} record {1} differs from KV: {2} vs {3}".format(
                    coll, i, got.get(i), want))

    def test_remote_dcp_bounded(self):
        """Case 27: a collection fed over DCP with the linked_users shape
        (5 hashes, 216 fixed fields) stays bounded and matches KV."""
        num_docs = self.input.param("num_docs", 1000000)
        step = min(num_docs, 100000)
        fixed = ", ".join('"f{0}": i'.format(k) for k in range(216))
        hashes = ", ".join("{{sha1_hex(to_string(i + {0})): {1}}}".format(
            k * 10000000, 1719836524913 + k) for k in range(5))
        self._create("adc_remote", "id")
        self._create("adc_remote_row", "id", ROW_FORMAT, kv="adc_remote")
        for start in range(0, num_docs, step):
            self._put("adc_remote", 'SELECT VALUE {{"id": i, {0}, "SecureBank":'
                      ' [{{"EVENT_DATA": {{"linked_users": OBJECT_CONCAT({1})}}}}'
                      ']}} FROM range({2}, {3}) AS i'.format(
                          fixed, hashes, start,
                          min(start + step, num_docs) - 1),
                      added=min(step, num_docs - start))
        self._flush("adc_remote")
        cols = self._cols("adc_remote")
        wide = (5 * num_docs) // len(cols) + 216
        if max(cols) * 2 > wide:
            self.fail("linked_users did not collapse: max {0} columns per "
                      "partition (one per hash would be {1})".format(
                          max(cols), wide))
        self._run_checks([_diff("adc_remote", num_docs, key="id")])
        self._match_kv("adc_remote", random.sample(range(num_docs), 100))

    def test_copy_s3_roundtrip(self):
        """Case 28: COPY INTO from S3 collapses the same way, and COPY TO
        exports the original documents (JSON; Parquet with items as
        name/value pairs, since whole records exceed Parquet's schema cap)."""
        bucket = "bcs-roundtrip-{0}".format(int(time.time()))
        creds = {"aws_access_key": self.aws_access_key,
                 "aws_secret_key": self.aws_secret_key,
                 "aws_session_token": self.aws_session_token,
                 "region": self.aws_region, "endpoint_url": self.aws_endpoint}
        if not perform_S3_operation(create_bucket=True, bucket_name=bucket,
                                    **creds):
            self.fail("could not create S3 bucket {0}".format(bucket))
        self._cleanup.append(("delete bucket", lambda: perform_S3_operation(
            delete_bucket=True, bucket_name=bucket, **creds)))
        link = "bcs_s3_link"
        self.cbas_util.drop_link(self.columnar_cluster, link, if_exists=True)
        if not self.cbas_util.create_external_link(self.columnar_cluster, {
                "name": link, "type": "s3", "region": self.aws_region,
                "accessKeyId": self.aws_access_key,
                "secretAccessKey": self.aws_secret_key,
                "sessionToken": self.aws_session_token}):
            self.fail("could not create the S3 link")
        self._cleanup.append(("drop link", lambda: self.cbas_util.drop_link(
            self.columnar_cluster, link, if_exists=True)))
        bound = self._provision("orders")[-1]

        def copy_out(path, fmt, **kwargs):
            return self.cbas_util.copy_to_s3(
                self.columnar_cluster, dataverse_name=SCOPE, database_name=DB,
                destination_bucket=bucket, destination_link_name=link,
                path=path, file_format=fmt, timeout=self.QUERY_TIMEOUT,
                analytics_timeout=self.QUERY_TIMEOUT, **kwargs)

        def copy_in(target, path, fmt):
            self._create(target, "order_id", sqlpp=True)
            if not self.cbas_util.copy_from_external_resource_into_standalone_collection(
                    self.columnar_cluster, target, bucket, link,
                    dataverse_name=SCOPE, database_name=DB, file_format=fmt,
                    path_on_aws_bucket=path):
                self.fail("COPY INTO {0} from {1} failed".format(target, path))
            self._flush(target)

        if not copy_out("bcs/orders", "json", collection_name="orders"):
            self.fail("COPY TO bcs/orders (json) failed")
        copy_in("orders_s3", "bcs/orders", "json")
        if max(self._cols("orders_s3")) > max(bound):
            self.fail("COPY INTO built a wider schema than the batched load")
        # Parquet allows at most 10 record schemas; with items collapsed
        # nearly every order has its own shape, so whole records are refused
        # and items is exported as name/value pairs instead.
        if not copy_out("bcs/out_parquet_whole", "parquet",
                        collection_name="orders_s3", validate_error_msg=True,
                        expected_error="heterogeneous schemas",
                        expected_error_code=23084):
            self.fail("whole-record Parquet export of orders_s3 did not fail "
                      "with 23084 (heterogeneous schemas)")
        if not copy_out("bcs/out_parquet", "parquet", alias_identifier="t",
                        source_definition_query=(
                            "SELECT o.order_id, o.customer, o.total, "
                            "OBJECT_PAIRS(o.items) AS items FROM "
                            "bcs.s.orders_s3 o")):
            self.fail("COPY TO bcs/out_parquet (parquet, items as pairs) failed")
        copy_in("orders_pq", "bcs/out_parquet", "parquet")
        self._run_checks([
            _diff("orders_s3", 10000, row="orders_row"),
            ("one", "SELECT VALUE [COUNT(*), SUM(p.`value`)] FROM bcs.s.orders_pq"
                    " o UNNEST o.items AS p;", [[26000, 95000]]),
            ("one", "SELECT VALUE [COUNT(*), SUM(CASE WHEN q.customer = r.customer"
                    " AND q.total = r.total AND ARRAY_SORT(q.items) = ARRAY_SORT("
                    "OBJECT_PAIRS(r.items)) THEN 0 ELSE 1 END)] FROM bcs.s.orders_pq"
                    " q JOIN bcs.s.orders_row r ON q.order_id = r.order_id;",
             [[10000, 0]])])

    def test_transform_function(self):
        """Case 29: collapse judges the record after the transform. A
        transform that accidentally creates per-document names (an array of
        {id, qty} keyed by id) collapses and stays bounded; one that fixes
        such names ({t_<id>: 1} to {t_id, t_value}) prevents the collapse."""
        num_docs = self.input.param("num_docs", 100000)
        for name, body in (
                ("bykey", "SELECT VALUE OBJECT_REMOVE(OBJECT_PUT(d, "
                          "\"lines_by_id\", OBJECT_CONCAT({\"l_\" || "
                          "to_string(d.lines[0].id): d.lines[0].qty}, {\"l_\" ||"
                          " to_string(d.lines[1].id): d.lines[1].qty})), "
                          "\"lines\") FROM [d] AS d LIMIT 1"),
                ("fixtags", "SELECT VALUE OBJECT_PUT(d, \"tags\", {\"t_id\": "
                            "to_bigint(substr(OBJECT_PAIRS(d.tags)[0].name, 2)),"
                            " \"t_value\": OBJECT_PAIRS(d.tags)[0].`value`}) "
                            "FROM [d] AS d LIMIT 1")):
            if not self.cbas_util.create_udf(
                    self.columnar_cluster, name, dataverse=SCOPE, database=DB,
                    parameters=["d"], or_replace=True, transform_function=True,
                    body=body):
                self.fail("could not create the transform function {0}"
                          .format(name))
        for coll, fn in (("lines", "bykey"), ("tags", "fixtags")):
            self._create(coll, "id", function=self._full(fn))
            self._create(coll + "_row", "id", ROW_FORMAT, kv=coll,
                         function=self._full(fn))
        last = num_docs - 1
        self._put("lines", 'SELECT VALUE {{"id": i, "lines": [{{"id": i, "qty":'
                  ' 1}}, {{"id": i + 1000000, "qty": 2}}]}} FROM range(0, {0}) '
                  'AS i'.format(last), added=num_docs)
        self._put("tags", 'SELECT VALUE {{"id": i, "tags": {{"t_" || '
                  'to_string(i): 1}}}} FROM range(0, {0}) AS i'.format(last),
                  added=num_docs)
        for coll in ("lines", "tags"):
            self._flush(coll)
        pairs = ("both", "SELECT VALUE [COUNT(*), SUM(p.`value`)] FROM "
                         "bcs.s.{T} d UNNEST OBJECT_PAIRS(d.lines_by_id) p;",
                 [[2 * num_docs, 3 * num_docs]])
        self._run_checks([pairs], ("lines", "lines_row"))
        self._run_checks([
            ("both", "SELECT VALUE [COUNT(*), SUM(d.tags.t_value), COUNT(*) "
                     "FILTER (WHERE d.tags.t_id = 5005)] FROM bcs.s.{T} d;",
             [[num_docs, num_docs, 1]])], ("tags", "tags_row"))
        cols = self._cols("lines")
        if max(cols) * 2 > 2 * num_docs // len(cols):
            self.fail("lines_by_id did not collapse: max {0} columns per "
                      "partition".format(max(cols)))
        if max(self._cols("tags")) > 4 + self._meta_cols("tags"):
            self.fail("the fixing transform still built per-document columns:"
                      " {0}".format(self._cols("tags")))

        def bykey(d):
            out = {k: v for k, v in d.items() if k != "lines"}
            out["lines_by_id"] = {"l_{0}".format(x["id"]): x["qty"]
                                  for x in d["lines"][:2]}
            return out

        def fixtags(d):
            name, value = next(iter(d["tags"].items()))
            return dict(d, tags={"t_id": int(name[2:]), "t_value": value})

        sample = random.sample(range(num_docs), 100)
        self._match_kv("lines", sample, expect=bykey)
        self._match_kv("tags", sample, expect=fixtags)

        # Whether a transform can be replaced while datasets use it is a
        # question for dev: a rejected replacement ends the case here.
        if not self.cbas_util.create_udf(
                self.columnar_cluster, "bykey", dataverse=SCOPE, database=DB,
                parameters=["d"], or_replace=True, transform_function=True,
                body="SELECT VALUE d FROM [d] AS d LIMIT 1"):
            self.log.warning("the transform of lines could not be replaced "
                             "while in use; step 5 not run")
            return
        self._put("lines", 'SELECT VALUE {{"id": i, "lines": [{{"id": i, "qty":'
                  ' 1}}, {{"id": i + 1000000, "qty": 2}}]}} FROM range({0}, {1})'
                  ' AS i'.format(num_docs, 2 * num_docs - 1), added=num_docs)
        self._flush("lines")
        mixed = [("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} d;",
                  [2 * num_docs]), pairs]
        self._run_checks(mixed, ("lines", "lines_row"))
        self._compact("lines")
        self._run_checks(mixed, ("lines", "lines_row"))

    # ---------- writes in memory, DCP ingestion, concurrency (draft 8)

    def test_unflushed(self):
        """Case 45: records not yet flushed read correctly on top of
        collapsed disk data, and in-memory versions replaced before the
        flush never reach the schema. Over DCP: a SQL++ statement on a
        standalone collection flushes when it commits, so only KV writes
        leave records in memory."""
        self._provision("mem")
        base = self._cols("mem")

        def mem_doc(lo, hi):
            return "SELECT VALUE " + MEM_DOC + " FROM range({0}, {1}) AS i".format(
                lo, hi)

        self._put("mem", mem_doc(5000, 5099))
        self._kv_delete("mem", range(5000, 5100))
        self._put("mem", "SELECT VALUE {\"id\": i, \"total\": i % 500, "
                         "\"items\": {\"k_\" || to_string(i): \"s\", \"hot\": "
                         "\"nine\"}} FROM range(100, 199) AS i", added=0)
        self._upsert_record_7("mem", flush=False)
        self._put("mem", mem_doc(6000, 6999))
        steps = self._unflushed_steps()
        self._run_checks(steps, ("mem", "mem_row"))
        self._flush("mem")
        self._flush("mem_row")
        after = self._cols("mem")
        self.log.info("COLS(mem) before the unflushed writes {0}, after the "
                      "FLUSH {1}".format(base, after))
        # k_100..k_199 kept their columns from before the collapse, so each
        # gains a string column; every partition they reach gains the
        # string hot; attrs gains v_300 only.
        grown = [a - b for a, b in zip(after, base, strict=True)]
        expected = 100 + sum(1 for g in grown if g > 0) + 1
        if sum(grown) != expected:
            self.fail("replaced in-memory versions reached the schema: the "
                      "partitions gained {0} columns, expected {1} (100 "
                      "string k_ columns, the string hot per partition and "
                      "attrs.v_300); by partition {2}".format(
                          sum(grown), expected, grown))
        self._run_checks(steps, ("mem", "mem_row"))
        self._compact("mem")
        self._run_checks(steps, ("mem", "mem_row"))
        # Control: one flush per version, so each new name reaches disk.
        versions = int(self.input.param("control_versions", 300))
        self._provision("mem", coll="mem2", twin=False)
        self._upsert_record_7("mem2", flush=True, versions=versions)
        self._run_checks([("one", "SELECT VALUE o.attrs FROM bcs.s.mem2 o "
                                  "WHERE o.id = 7;",
                           [{"v_{0}".format(versions): versions}])])
        self.log.info("COLS(mem2) after {0} flushed versions of record 7: {1} "
                      "(recorded for dev)".format(versions, self._cols("mem2")))

    def _upsert_record_7(self, coll, flush, versions=300):
        """KV versions of record 7 (300 by default), each with a new name under attrs.
        Each version is read back before the next is written, so none is
        lost to DCP deduplication."""
        read = "SELECT VALUE o.attrs FROM {0} o WHERE o.id = 7;".format(
            self._full(coll))
        for n in range(1, versions + 1):
            self._kv_upsert(coll, [{"id": 7, "total": 7, "items": {"k_7": 1},
                                    "attrs": {"v_{0}".format(n): n}}],
                            settle=False)
            want = [{"v_{0}".format(n): n}]
            end = time.time() + 120
            while self._results(read) != want:
                if time.time() > end:
                    self.fail("version {0} of record 7 did not reach {1} in "
                              "120 s".format(n, coll))
                time.sleep(0.2)
            if flush:
                self._flush(coll)

    @staticmethod
    def _unflushed_steps():
        """Case 45 step 5 on the collection and the twin, and on the
        collection with predicates that cannot be pushed down."""
        base = "SELECT VALUE COUNT(*) FROM bcs.s.{T} o"
        pairs = " UNNEST OBJECT_PAIRS(o.items) p"
        queries = [
            (base + ";", base + " WHERE o.id + 0 >= 0;", [6000]),
            (base + " WHERE o.items.hot = 9;",
             base + " WHERE o.items.hot + 0 = 9;", [2360]),
            (base + " WHERE o.items.hot = \"nine\";",
             base + " WHERE o.items.hot || \"\" = \"nine\";", [100]),
            (base + " WHERE o.items.k_5050 IS NOT MISSING;",
             base + " WHERE NOT is_missing(o.items.k_5050);", [0]),
            ("SELECT VALUE [COUNT(*), SUM(p.`value`)] FROM bcs.s.{T} o" + pairs
             + " WHERE is_number(p.`value`);", None, [[8260, 27140]]),
            (base + pairs + ";", None, [8460]),
            ("SELECT VALUE o.attrs FROM bcs.s.{T} o WHERE o.id = 7;",
             "SELECT VALUE o.attrs FROM bcs.s.{T} o WHERE o.id + 0 = 7;",
             [{"v_300": 300}])]
        steps = [("both", q, v) for q, _, v in queries]
        steps += [("one", u.replace("{T}", "mem"), v)
                  for _, u, v in queries if u]
        return steps

    def _error_lines(self):
        """OutOfMemoryError and ASX0023 lines in each analytics node's
        analytics_error.log (compared before and after a case)."""
        path = self.input.param(
            "analytics_log", "/opt/couchbase/var/lib/couchbase/logs/"
                             "analytics_error.log")
        counts = {}
        for node in self.columnar_cluster.cbas_nodes:
            out, _ = self._shell(node, "grep -cE 'OutOfMemoryError|ASX0023' "
                                       "{0} || true".format(path))
            counts[node.ip] = int(out[0]) if out and out[0].strip().isdigit() \
                else 0
        return counts

    def _assert_no_new_errors(self, before):
        after = self._error_lines()
        new = {ip: after[ip] - before.get(ip, 0) for ip in after
               if after[ip] > before.get(ip, 0)}
        if new:
            self.fail("new OutOfMemoryError/ASX0023 lines in "
                      "analytics_error.log: {0}".format(new))

    def _heap(self):
        """Heap figures from /analytics/cluster/diagnostics, per node, as
        reported (recorded, not judged)."""
        found = {}

        def walk(node, path):
            if isinstance(node, dict):
                for key, value in node.items():
                    if "heap" in key.lower() and not isinstance(value, list):
                        found[path + key] = value
                    else:
                        walk(value, path + key + ".")
            elif isinstance(node, list):
                for i, value in enumerate(node):
                    walk(value, "{0}{1}.".format(path, i))

        try:
            walk(self.cbas_util.get_analytics_diagnostics(
                self.columnar_cluster).get("nodes", []), "")
        except Exception as e:                           # noqa: BLE001
            found["error"] = str(e)
        return found

    def test_dcp_stream(self):
        """Case 46: a collection fed by a steady DCP stream, with flush
        points chosen by analytics, collapses and stays bounded, keeps up
        with KV and matches it."""
        minutes = self.input.param("duration_min", 60)
        rate = self.input.param("rate", 500)
        tick = 10
        sample_every = self.input.param("sample_min", 5) * 60
        errors = self._error_lines()
        self._create("adc", "id")
        self._create("adc_row", "id", ROW_FORMAT, kv="adc")

        def stream(lo, hi):
            return "SELECT VALUE " + ADC_DOC + " FROM range({0}, {1}) AS i".format(
                lo, hi)

        for start in range(0, 100000, 10000):
            self._put("adc", stream(start, start + 9999), added=10000)
        next_id, samples = 100000, []
        end = time.time() + minutes * 60
        next_sample = time.time()
        while time.time() < end:
            started = time.time()
            chunk = rate * tick
            self._put("adc", stream(next_id, next_id + chunk - 1),
                      added=chunk, settle=False)
            next_id += chunk
            if time.time() >= next_sample:
                count = self.cbas_util.get_num_items_in_cbas_dataset(
                    self.columnar_cluster, self._full("adc"))
                samples.append({"t": int(time.time() - end + minutes * 60),
                                "cols": self._cols("adc"),
                                "count": count,
                                "twin": self.cbas_util.get_num_items_in_cbas_dataset(
                                    self.columnar_cluster, self._full("adc_row")),
                                "kv": self._kv_items["adc"],
                                "lag": self._kv_items["adc"] - count,
                                "heap": self._heap()})
                self.log.info("stream sample: {0}".format(samples[-1]))
                next_sample += sample_every
            time.sleep(max(0, tick - (time.time() - started)))
        catchup = self.input.param("catchup_min", 5) * 60
        timeout, self.ingestion_timeout = self.ingestion_timeout, catchup
        try:
            self._settle("adc")
        finally:
            self.ingestion_timeout = timeout
        for p, series in enumerate(zip(*[s["cols"] for s in samples])):
            if any(b < a for a, b in zip(series, series[1:])):
                self.fail("partition {0} lost columns during the stream: {1}"
                          .format(p, list(series)))
        self._flush("adc")
        settled = self._cols("adc")
        unflushed = [p for p, c in enumerate(settled)
                     if c <= self._meta_cols("adc")]
        if unflushed:
            self.fail("partitions {0} hold no data columns after FLUSH: {1}"
                      .format(unflushed, settled))
        streamed = samples[-1]["cols"]
        shrunk = [p for p, c in enumerate(settled) if c < streamed[p]]
        if shrunk:
            self.fail("partitions {0} lost columns at FLUSH: {1} -> {2}"
                      .format(shrunk, streamed, settled))
        chunk = rate * tick
        self._put("adc", stream(next_id, next_id + chunk - 1), added=chunk)
        next_id += chunk
        self._flush("adc")
        after = self._cols("adc")
        self.log.info("columns per partition after the stream {0}, after one "
                      "more batch {1}".format(settled, after))
        if after != settled:
            self.fail("one more batch added columns: {0} -> {1}".format(
                settled, after))
        lags = [s["lag"] for s in samples]
        quarter = max(1, len(lags) // 4)
        first, last = lags[:quarter], lags[-quarter:]
        if sum(last) / len(last) > 2 * sum(first) / len(first) + rate * 60:
            self.fail("the ingestion gap grew over the run: {0}".format(lags))
        total = next_id
        checks = [("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} d;", [total]),
                  ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} d UNNEST "
                           "d.SecureBank AS sb UNNEST OBJECT_PAIRS("
                           "sb.EVENT_DATA.linked_users) AS p;", [2 * total])]
        self._run_checks(checks, ("adc", "adc_row"))
        self._match_kv("adc", random.sample(range(total), 100))
        self._compact("adc")
        self._run_checks(checks, ("adc", "adc_row"))
        self._assert_no_new_errors(errors)

    @staticmethod
    def _order_doc(i):
        """The ORDER fixture record for id i, as a document."""
        items = {"sku_{0}".format(100000 + i): 1 + i % 4,
                 "sku_{0}".format(200000 + i): 2}
        if i % 10 < 4:
            items["sku_HOT"] = 9
        if i % 10 < 2:
            items["sku_WARM"] = 7
        return {"order_id": i, "customer": ["acme", "globex", "initech"][i % 3],
                "total": i % 500, "items": items}

    def test_kv_mutations(self):
        """Case 47: KV updates of hot documents between flushes, deletes and
        TTL expiry reach a collapsed collection over DCP, and it matches
        KV."""
        self._provision("orders")
        before = self._cols("orders")
        customers = ["acme", "globex", "initech"]
        for n in range(1, 51):
            self._kv_upsert("orders", [
                {"order_id": i, "customer": customers[i % 3], "total": i % 500,
                 "items": {"sku_{0}".format(100000 + i): n,
                           "u_{0}_{1}".format(i, n): 1}}
                for i in range(100)], settle=False)
        self._kv_delete("orders", [i for i in range(10000) if i % 10 == 9],
                        settle=False)
        ttl = self.input.param("ttl", 120)
        self._kv_upsert("orders", [self._order_doc(i) for i in range(5000, 6000)],
                        exp=ttl, added=100, settle=False)
        time.sleep(ttl + 10)
        self.bucket_util._expiry_pager(self.remote_cluster, val=1)
        self._kv_items["orders"] -= 1000
        self._settle("orders")
        self._flush("orders")
        after = self._cols("orders")
        if sum(after) > sum(before):
            self.fail("KV mutations added columns to the collapsed items: sum "
                      "{0} -> {1}".format(sum(before), sum(after)))
        checks = [
            ("both", "SELECT VALUE COUNT(*) FROM bcs.s.{T} o;", [8100]),
            ("both", "SELECT VALUE [COUNT(*), SUM(p.`value`)] FROM bcs.s.{T} o "
                     "UNNEST OBJECT_PAIRS(o.items) p;", [[21540, 84690]]),
            ("both", "SELECT VALUE o.items FROM bcs.s.{T} o WHERE o.order_id IN"
                     " [0, 42, 99] ORDER BY o.order_id;",
             [{"sku_100000": 50, "u_0_50": 1},
              {"sku_100042": 50, "u_42_50": 1}])]
        self._run_checks(checks, ("orders", "orders_row"))
        self._match_kv("orders", [0, 42, 1234, 5005, 7777], pk="order_id")
        self._compact("orders")
        self._run_checks(checks, ("orders", "orders_row"))

    def _restart_node(self, node):
        """Restart analytics on one node and wait for the cluster."""
        self.log.info("restarting analytics on {0} (cc {1})".format(
            node.ip, self.columnar_cluster.cbas_cc_node.ip))
        status, content, _ = CBASHelper(node).restart_analytics_node_uri(
            node.ip)
        if not status:
            self.fail("restart of analytics on {0} failed: {1}".format(
                node.ip, content))
        self._await_restart()

    def _kv_failover(self):
        """Hard fail over a KV node (not the master), recover it with delta
        recovery and rebalance, so DCP rolls analytics back."""
        rest = ClusterRestAPI(self.remote_cluster.master)
        nodes = self.cluster_util.get_nodes(self.remote_cluster.master)
        victims = [n for n in nodes if n.ip != self.remote_cluster.master.ip]
        if not victims:
            self.fail("the KV failover needs at least 2 KV nodes")
        status, content = rest.perform_hard_failover(victims[0].id)
        if not status:
            self.fail("hard failover of {0} failed: {1}".format(
                victims[0].ip, content))
        status, content = rest.set_recovery_type(victims[0].id, "delta")
        if not status:
            self.fail("recovery of {0} failed: {1}".format(victims[0].ip,
                                                          content))
        if not self.cluster_util.rebalance(self.remote_cluster):
            self.fail("KV rebalance after the failover failed")

    def test_dcp_interrupt(self):
        """Case 48: a link reconnect, an analytics node restart and a KV
        failover during ingestion end with a collapsed collection that
        matches KV, with no lost, duplicated or extra-column records.
        placement moves the interruptions: early (just after a batch is
        written), flush (during a FLUSH) or merge (during COMPACT)."""
        placement = self.input.param("placement", "early")
        errors = self._error_lines()
        self._provision("orders", batches=range(5))
        batch = FIXTURES["orders"]["batch"]
        cols = {"start": self._cols("orders")}

        def writer():
            for b in range(5, 10):
                for attempt in range(1, 5):
                    try:
                        self._put("orders", _sql(batch, b), added=1000,
                                  settle=False)
                        break
                    except self.failureException as e:
                        if attempt == 4:
                            raise
                        self.log.warning("writer batch {0} attempt {1} "
                                         "failed, retrying: {2}"
                                         .format(b, attempt, e))
                        self.cbas_util.wait_for_cbas_to_recover(
                            self.columnar_cluster, timeout=180)
                time.sleep(60)

        def during(fn):
            """Run an interruption at the chosen point."""
            if placement == "flush":
                thread, _ = self._in_thread(lambda: self._flush("orders"))
            elif placement == "merge":
                thread, _ = self._in_thread(lambda: self._compact("orders"))
            else:
                thread = None
            fn()
            if thread:
                thread.join(self.QUERY_TIMEOUT)

        def reconnect():
            if not self.cbas_util.disconnect_link(self.columnar_cluster,
                                                  KV_LINK):
                self.fail("could not disconnect {0}".format(KV_LINK))
            time.sleep(60)
            self._connect()

        write_thread, out = self._in_thread(writer)
        for label, fn in (("reconnect", reconnect),
                          ("restart", lambda: self._restart_node(
                              self._non_cc_cbas_node())),
                          ("failover", self._kv_failover)):
            time.sleep(5)
            cols[label] = self._cols("orders")
            during(fn)
        write_thread.join(self.QUERY_TIMEOUT)
        if "error" in out:
            self.fail("the writer failed: {0}".format(out["error"]))
        for b in range(5, 10):
            self._put("orders", _sql(batch, b), added=0, settle=False)
        self._settle("orders")
        self._flush("orders")
        cols["end"] = self._cols("orders")
        self.log.info("COLS around the interruptions: {0}".format(cols))
        if sum(cols["end"]) > max(sum(c) for c in cols.values()
                                  if c is not cols["end"]):
            self.fail("replayed records added columns: {0}".format(cols))
        self._run_checks([_diff("orders", 10000)] + CHECKS[2][1:],
                         ("orders", "orders_row"))
        self._match_kv("orders", random.sample(range(10000), 100),
                       pk="order_id")
        self._assert_no_new_errors(errors)

    def _pings(self):
        """Nodes whose analytics does not answer GET /api/v1/ping."""
        down = []
        for node in self.columnar_cluster.cbas_nodes:
            try:
                ok = requests.get("http://{0}:8095/api/v1/ping".format(node.ip),
                                  auth=(node.rest_username, node.rest_password),
                                  timeout=10).ok
            except requests.exceptions.RequestException:
                ok = False
            if not ok:
                down.append(node)
        return down

    def test_dcp_wide_doc(self):
        """Case 49: one 100,000-name document arriving over DCP is bounded
        by the wide-document cap, and if analytics cannot ingest it,
        replaying it does not take analytics down again (the case 11 bug:
        held until that is fixed)."""
        names = self.input.param("wide_names", 100000)
        watch = self.input.param("watch_min", 30) * 60
        self._create("wide", "id")
        self._put("wide", 'SELECT VALUE {"id": i, "w": {"a": i}} FROM range(0, '
                          '999) AS i', added=1000)
        self._flush("wide")
        before = self._cols("wide")
        kv, _ = self._dcp_of["wide"]
        doc = {"id": 100000, "w": {"k_{0}".format(x): x for x in range(names)}}
        if not self._sdk(kv).upsert("w1", doc)["status"]:
            self.fail("could not write the wide document to KV")
        stops, arrived = [], False
        for _ in range(2):
            end = time.time() + watch
            while time.time() < end and not arrived:
                down = self._pings()
                if down:
                    stops.append([n.ip for n in down])
                    self.log.error("analytics stopped on {0}".format(stops[-1]))
                    self._await_restart(expect_down=False)
                    break
                arrived = self.cbas_util.get_num_items_in_cbas_dataset(
                    self.columnar_cluster, self._full("wide")) == 1001
                time.sleep(30)
            if arrived or not stops:
                break
        if stops:
            self.fail(self._known("case 11 wide-document bug",
                                  "analytics stopped {0} time(s) while "
                                  "ingesting the wide document: {1}".format(
                                      len(stops), stops)))
        if not arrived:
            self.fail("the wide document did not arrive within {0} minutes"
                      .format(watch // 60))
        self._flush("wide")
        self._run_checks([("one", "SELECT VALUE [OBJECT_LENGTH(x.w), "
                                  "x.w.k_{0}] FROM bcs.s.wide x WHERE x.id = "
                                  "100000;".format(names - 1),
                           [[names, names - 1]])])
        grown = max(a - b for a, b in zip(self._cols("wide"), before,
                                          strict=True))
        if grown > self.input.param("wide_cap", 1024) + 8:
            self.fail("a partition gained {0} columns for one wide document"
                      .format(grown))

    def test_concurrency(self):
        """Case 51: collapse happening under concurrent writers, readers,
        flushes, merges, index builds and ANALYZE gives correct results
        with no hang or crash. cc_dcp loads over DCP, cc_sql with SQL++."""
        workers = self.input.param("workers", 8)
        readers = self.input.param("readers", 16)
        errors = self._error_lines()
        for repeat in range(self.input.param("repeats", 1)):
            self.log.info("concurrency run {0} with {1} writers".format(
                repeat + 1, workers))
            self._concurrency_run(workers, readers)
        self._assert_no_new_errors(errors)

    def _concurrency_run(self, workers, readers):
        pairs = (("cc_dcp", "cc_dcp_row", False), ("cc_sql", "cc_sql_row", True))
        for coll, row, sqlpp in pairs:
            self._create(coll, "order_id", sqlpp=sqlpp)
            self._create(row, "order_id", ROW_FORMAT, kv=coll, sqlpp=sqlpp)
        stop, progress, failures = threading.Event(), {}, []
        lock = threading.Lock()
        size = 1000 // workers

        def write(coll, row, w):
            for b in range(10):
                lo = b * 1000 + w * size
                hi = b * 1000 + 999 if w == workers - 1 else lo + size - 1
                select = ("SELECT VALUE " + ORDER
                          + " FROM range({0}, {1}) AS i".format(lo, hi))
                self._put(coll, select, added=0, settle=False)
                if row not in self._dcp_of:
                    self._put(row, select)
                with lock:
                    progress[(coll, w)] = b + 1

        def done_batches():
            with lock:
                return min(progress.get((c, w), 0) for c, _, _ in pairs
                           for w in range(workers))

        def read(n):
            queries = [s[1] for s in CHECKS[2][1:] + CHECKS[19]
                       + CHECKS[20][:6]]
            while not stop.is_set():
                for coll, _, _ in pairs:
                    stmt = queries[n % len(queries)].replace("{T}", coll)
                    status, _, errs, _, _, _ = self._run(stmt, timeout=300)
                    if status != "success":
                        failures.append((stmt, errs))
                    n += 1

        def background():
            last_flush = last_compact = 0
            steps = {2: ("ix_cc_hot", "items.sku_HOT:bigint"),
                     3: ("ix_cc_rare", "items.sku_105005:bigint")}
            analyzed = False
            while not stop.is_set():
                now = time.time()
                if now - last_flush >= 10:
                    for coll, _, _ in pairs:
                        self._flush(coll)
                    last_flush = now
                if now - last_compact >= 120:
                    for coll, _, _ in pairs:
                        self._compact(coll)
                    last_compact = now
                b = done_batches()
                for at in [k for k in steps if b >= k]:
                    name, field = steps.pop(at)
                    for coll, _, _ in pairs:
                        err = self._index(name, field, coll)
                        if err:
                            failures.append(("CREATE INDEX " + name, err))
                if b >= 5 and not analyzed:
                    for coll, _, _ in pairs:
                        if not self.cbas_util.create_sample_for_analytics_collections(
                                self.columnar_cluster, self._full(coll),
                                analytics=False):
                            failures.append(("ANALYZE " + coll, None))
                    analyzed = True
                time.sleep(1)

        writers = [self._in_thread(lambda c=c, r=r, w=w: write(c, r, w))
                   for c, r, _ in pairs for w in range(workers)]
        others = [self._in_thread(lambda n=n: read(n)) for n in range(readers)]
        others.append(self._in_thread(background))
        for thread, _ in writers:
            thread.join(self.QUERY_TIMEOUT)
        stop.set()
        for thread, _ in others:
            thread.join(self.QUERY_TIMEOUT)
        hung = [t for t, _ in writers + others if t.is_alive()]
        failures += [out["error"] for _, out in writers + others
                     if "error" in out]
        if hung or failures:
            self.fail("{0} thread(s) still running, failures: {1}".format(
                len(hung), failures[:10]))
        self._kv_items["cc_dcp"] = 10000
        self._settle("cc_dcp")
        hot = "SELECT VALUE COUNT(*) FROM bcs.s.{T} o WHERE o.items.sku_HOT = 9;"
        rare = ("SELECT VALUE o.order_id FROM bcs.s.{T} o WHERE "
                "o.items.sku_105005 = 2;")
        for coll, row, _ in pairs:
            self._flush(coll)
            self._run_checks([_diff(coll, 10000)] + CHECKS[2][1:], (coll, row))
            self._scan_parity(coll, row, [("both", hot, [4000]),
                                          ("both", rare, [5005])])
            cols = self._cols(coll)
            if max(cols) * 2 > 20002 // len(cols):
                self.fail("{0} did not collapse under concurrency: max {1} "
                          "columns per partition".format(coll, max(cols)))

    # ---------- collapse metrics (case 53)

    @staticmethod
    def _analytics_url(node, path):
        if CbServer.use_https:
            return "https://{0}:18095{1}".format(node.ip, path)
        return "http://{0}:8095{1}".format(node.ip, path)

    def _get(self, node, path, params=None, timeout=60):
        response = self._retry_dropped(
            requests.get, self._analytics_url(node, path), params=params,
            auth=(node.rest_username, node.rest_password), timeout=timeout,
            verify=False, retry_on=(requests.exceptions.ConnectionError,))
        if response.status_code != 200:
            self.fail("GET {0} on {1}: {2} {3}".format(
                path, node.ip, response.status_code, response.text[:300]))
        return response

    def _partition_nodes(self, coll):
        """Partition id -> analytics node, from the connector API's splits
        (the call also flushes the collection)."""
        splits = self._get(self.columnar_cluster.cbas_cc_node,
                           "/analytics/connector",
                           params=[("dataverseName", DB),
                                   ("dataverseName", SCOPE),
                                   ("datasetName", coll)],
                           timeout=self.FLUSH_TIMEOUT).json()["splits"]
        return {int(re.search(r"partition_(\d+)", s["path"]).group(1)):
                s["ip"] for s in splits}

    def _scrape(self, node, path):
        samples = []
        for line in self._get(node, path).text.splitlines():
            m = SAMPLE.match(line)
            if m:
                samples.append((m.group(1), dict(LABEL.findall(m.group(2) or "")),
                                float(m.group(3))))
        return samples

    @staticmethod
    def _figures(samples, prefix, gauges, keep=lambda labels: True):
        """Collapses by trigger, keys promoted, promotions stopped and the
        schema gauges from the <prefix>* samples that `keep` accepts; None
        when there are none."""
        figures = {"collapses": dict.fromkeys(TRIGGERS, 0.0), "promoted": 0.0,
                   "stopped": 0.0, "columns": None, "objects": None,
                   "bytes": None}
        counters = {prefix + "keys_promoted_total": "promoted",
                    prefix + "promotion_stopped_total": "stopped"}
        found = False
        for name, labels, value in samples:
            if not keep(labels):
                continue
            if name == prefix + "object_collapses_total":
                figures["collapses"][labels.get("trigger")] = value
            elif name in counters:
                figures[counters[name]] = value
            elif name in gauges:
                figures[gauges[name]] = value
            else:
                continue
            found = True
        return figures if found else None

    def _read_metrics(self, colls):
        """Node totals, each collection's figures, the collections with a
        series, and the selection gauges, on every analytics node."""
        reading = {"node": {}, "coll": {c: {} for c in colls}, "series": {},
                   "selection": {}}
        for node in self.columnar_cluster.cbas_nodes:
            figures = self._figures(self._scrape(node, STATS_NODE),
                                    "cbas_column_", NODE_GAUGES)
            if figures is None:
                self.fail("{0} reports no cbas_column_* metrics on {1}"
                          .format(node.ip, STATS_NODE))
            reading["node"][node.ip] = figures
            high = self._scrape(node, STATS_COLLECTION)
            for coll in colls:
                reading["coll"][coll][node.ip] = self._figures(
                    high, "cbas_collection_column_", COLLECTION_GAUGES,
                    lambda labels, c=coll: (labels.get("database"),
                                            labels.get("scope"),
                                            labels.get("collection")) ==
                    (DB, SCOPE, c))
            reading["series"][node.ip] = sorted({
                "{0}.{1}.{2}".format(lab.get("database"), lab.get("scope"),
                                     lab.get("collection"))
                for n, lab, _ in high
                if n.startswith("cbas_collection_column_")})
            reading["selection"][node.ip] = {
                lab.get("state"): v for n, lab, v in high
                if n == "cbas_ingestion_collection_metrics_collections"}
        return reading

    @staticmethod
    def _collapses(figures):
        return sum(figures["collapses"].values()) if figures else 0

    def _set_live(self, config_map):
        """Service settings that apply without a restart."""
        status, content, _ = \
            self.cbas_util.update_service_parameter_configuration_on_cbas(
                self.columnar_cluster, config_map)
        if not status:
            self.fail("could not set {0}: {1}".format(config_map, content))
        after = self._config()
        wrong = {k: after.get(k) for k, v in config_map.items()
                 if after.get(k) != v}
        if wrong:
            self.fail("settings did not take effect: {0}".format(wrong))

    def _node_clock(self):
        return {n.ip: float(self._shell(n, "date +%s.%N")[0][0])
                for n in self.columnar_cluster.cbas_nodes}

    def _schema_log(self):
        """Collapse and promotion decisions in each node's storage log, as
        (time, database, scope, collection, partition, kind, trigger)."""
        path = self.input.param(
            "storage_log", "/opt/couchbase/var/lib/couchbase/logs/"
                           "analytics_storage_debug.log")
        events = {}
        for node in self.columnar_cluster.cbas_nodes:
            lines, _ = self._shell(
                node, "zgrep -hE 'collapsing an object node|promoting a key "
                      "out of a collapsed|went cold' {0}* || true".format(path))
            events[node.ip] = []
            for line in lines:
                m = SCHEMA_LOG.match(line)
                if not m:
                    continue
                kind = ("collapse" if m.group(6).startswith("collapsing") else
                        "promoted" if m.group(6).startswith("promoting") else
                        "stopped")
                events[node.ip].append((
                    datetime.fromisoformat(m.group(1)).timestamp(), m.group(3),
                    m.group(4), m.group(5), int(m.group(2)), kind,
                    (m.group(7) or "").replace(" ", "_")))
        return events

    @staticmethod
    def _logged(events, ip, start, end, kind, coll=None, trigger=None):
        return sum(1 for t, db, scope, c, _, k, trig in events[ip]
                   if start <= t <= end and k == kind and
                   (coll is None or (db, scope, c) == (DB, SCOPE, coll)) and
                   (trigger is None or trig == trigger))

    def _metrics_load(self, name, coll, history, colls):
        """Load fixture `name` into `coll` over DCP, reading the metrics
        after each batch's flush. Returns the column counts by partition."""
        spec = FIXTURES[name]
        self._create(coll, spec["pk"])
        for b in spec["batches"]:
            self._put(coll, _sql(spec["batch"], b))
            self._flush(coll)
            history.append(self._read_metrics(colls))
            self.log.info("{0} batch {1}: column count sum {2}; collapses by "
                          "node {3}; promoted by node {4}".format(
                              coll, b, sum(self._cols(coll)),
                              {ip: self._collapses(f) for ip, f in
                               history[-1]["coll"][coll].items()},
                              {ip: f and f["promoted"] for ip, f in
                               history[-1]["coll"][coll].items()}))
        return self._cols_by_partition(coll)

    @staticmethod
    def _counter_drops(history, skip=()):
        """Counters that fell between consecutive readings."""
        drops = []
        for before, after in zip(history[:-1], history[1:], strict=True):
            pairs = [("node", ip, before["node"][ip], after["node"][ip])
                     for ip in after["node"] if ip not in skip]
            pairs += [(c, ip, before["coll"][c].get(ip), f)
                      for c in after["coll"] for ip, f in after["coll"][c].items()
                      if ip not in skip]
            for what, ip, old, new in pairs:
                if not old or not new:
                    continue
                for key in ("promoted", "stopped"):
                    if new[key] < old[key]:
                        drops.append((what, ip, key, old[key], new[key]))
                for trig, value in new["collapses"].items():
                    if value < old["collapses"].get(trig, 0):
                        drops.append((what, ip, trig, old["collapses"][trig],
                                      value))
        return drops

    def test_collapse_metrics(self):
        """Case 53: the stats endpoints count each collapse (by trigger),
        promotion and stopped promotion, per node and per collection, in
        step with the column counts and the schema log."""
        nodes = [n.ip for n in self.columnar_cluster.cbas_nodes]
        colls = ("m_orders", "m_devices", "m_promo", "m_wide2k")
        config = self._config()
        missing = [k for k in METRICS_KEYS if k not in config]
        if missing:
            self.fail("the config service has no {0}".format(missing))
        # An empty pattern list (the default) is rejected on write (21008),
        # so it is left as the test set it; it has no effect while off.
        original = {k: config[k] for k in METRICS_KEYS if config[k] != []}
        self._cleanup.append(("restore {0}".format(original),
                              lambda: self._set_live(original)))
        self._set_live({"ingestionCollectionMetrics": "selected",
                        "ingestionCollectionMetricsPatterns":
                            ["{0}.{1}.m_*".format(DB, SCOPE)]})
        problems = []

        def check(ok, message, per_collection=False):
            if not ok:
                problems.append((message, per_collection))
                self.log.error(message)

        def check_coll(ok, message):
            check(ok, message, per_collection=True)

        c0 = self._node_clock()
        history = [self._read_metrics(colls)]
        c1 = self._node_clock()
        cols, parts, marks = {}, {}, {}
        for name, coll in (("orders", "m_orders"), ("devices", "m_devices"),
                           ("orders_promo", "m_promo")):
            cols[coll] = self._metrics_load(name, coll, history, colls)
            parts[coll] = self._partition_nodes(coll)
            marks[coll] = len(history) - 1
        compact_from = self._node_clock()
        self._compact("m_orders")
        history.append(self._read_metrics(colls))
        compact_to = self._node_clock()
        compacted = history[-1]["coll"]["m_orders"]

        self._create("m_wide2k", "id")
        self._kv_upsert("m_wide2k", [{"id": 1, "w": {
            "n_{0}".format(k): k for k in range(2000)}}], added=1)
        self._flush("m_wide2k")
        c2 = self._node_clock()
        history.append(self._read_metrics(colls))
        c3 = self._node_clock()
        cols["m_wide2k"] = self._cols_by_partition("m_wide2k")
        parts["m_wide2k"] = self._partition_nodes("m_wide2k")
        events = self._schema_log()
        now = history[-1]

        # The node totals cover every collection on the node, so they are
        # compared with every decision logged on it in the same window.
        for ip in nodes:
            old, new = history[0]["node"][ip], now["node"][ip]
            for trig in TRIGGERS:
                delta = new["collapses"][trig] - old["collapses"][trig]
                low = self._logged(events, ip, c1[ip], c2[ip], "collapse",
                                   trigger=trig)
                high = self._logged(events, ip, c0[ip], c3[ip], "collapse",
                                    trigger=trig)
                check(low <= delta <= high,
                      "{0}: {1} collapses counted {2}, logged {3}..{4}".format(
                          ip, trig, delta, low, high))
            for key in ("promoted", "stopped"):
                delta = new[key] - old[key]
                low = self._logged(events, ip, c1[ip], c2[ip], key)
                high = self._logged(events, ip, c0[ip], c3[ip], key)
                check(low <= delta <= high,
                      "{0}: keys {1} counted {2}, logged {3}..{4}".format(
                          ip, key, delta, low, high))

        def coll_check(coll, at):
            reading = history[at] if at is not None else now
            for ip in nodes:
                own = [p for p, n in parts[coll].items() if n == ip]
                fig = reading["coll"][coll].get(ip)
                if not own:
                    continue
                if fig is None:
                    check_coll(False, "{0}: no per-collection series for {1}"
                                      .format(ip, coll))
                    continue
                for kind, counted in (("collapse", self._collapses(fig)),
                                      ("promoted", fig["promoted"]),
                                      ("stopped", fig["stopped"])):
                    logged = self._logged(events, ip, c0[ip], c3[ip], kind,
                                          coll=coll)
                    check_coll(counted == logged,
                               "{0}: {1} {2} counted {3}, logged {4}".format(
                                   ip, coll, kind, counted, logged))
                widest = max(cols[coll][p] for p in own)
                check_coll(fig["columns"] == widest,
                           "{0}: {1} columns gauge {2}, widest partition {3}"
                           .format(ip, coll, fig["columns"], widest))
            return reading

        # orders: items collapses once in every partition, and COMPACT
        # decides nothing.
        coll_check("m_orders", marks["m_orders"])
        orders = now["coll"]["m_orders"]
        total = sum(self._collapses(f) for f in orders.values())
        check_coll(total == len(parts["m_orders"]),
                   "m_orders: {0} collapses counted over {1} partitions".format(
                       total, len(parts["m_orders"])))
        check_coll(all(f is None or f["objects"] == 1 for f in orders.values()),
                   "m_orders: collapsed objects {0}, expected 1 per node".format(
                       {ip: f and f["objects"] for ip, f in orders.items()}))
        loaded = history[marks["m_orders"]]["coll"]["m_orders"]
        check_coll(all(self._collapses(compacted.get(ip)) ==
                       self._collapses(loaded.get(ip)) for ip in nodes) and
                   not any(self._logged(events, ip, compact_from[ip],
                                        compact_to[ip], "collapse", coll="m_orders")
                           for ip in nodes),
                   "COMPACT of m_orders counted or logged a collapse: {0} -> {1}"
                   .format(loaded, compacted))
        self.log.info("m_orders collapses by trigger and node: {0}".format(
            {ip: f and f["collapses"] for ip, f in orders.items()}))

        # devices: a fixed set of names, nothing collapses or is promoted.
        coll_check("m_devices", marks["m_devices"])
        devices = now["coll"]["m_devices"]
        check_coll(all(f is None or (self._collapses(f), f["promoted"],
                                     f["objects"]) == (0, 0, 0)
                       for f in devices.values()),
                   "m_devices counted a collapse or promotion: {0}".format(devices))

        # promotion: one promoted key per extra column over orders.
        coll_check("m_promo", marks["m_promo"])
        promo = now["coll"]["m_promo"]
        for ip in nodes:
            own = [p for p, n in parts["m_promo"].items() if n == ip]
            extra = sum(max(0, cols["m_promo"][p] - cols["m_orders"][p])
                        for p in own)
            fig = promo.get(ip)
            check_coll(own == [] or (fig is not None and fig["promoted"] == extra),
                       "{0}: m_promo keys promoted {1}, extra columns over m_orders "
                       "{2}".format(ip, fig and fig["promoted"], extra))
        check_coll(sum(f["promoted"] for f in promo.values() if f) > 0,
                   "m_promo promoted no key (p40 is promoted in case 13)")
        check_coll(sum(self._collapses(f) for f in promo.values()) ==
                   len(parts["m_promo"]),
                   "m_promo: {0} collapses over {1} partitions".format(
                       sum(self._collapses(f) for f in promo.values()),
                       len(parts["m_promo"])))
        check_coll(all(f is None or f["stopped"] == 0 for f in promo.values()),
                   "m_promo stopped a promotion")

        # one 2,000-name document: one wide-window collapse, on its node.
        widest = max(cols["m_wide2k"], key=cols["m_wide2k"].get)
        home = parts["m_wide2k"][widest]
        wide = now["coll"]["m_wide2k"]
        self._run_checks([("one", "SELECT VALUE OBJECT_LENGTH(x.w) FROM "
                                  "bcs.s.m_wide2k x;", [2000])])
        logged = [(ip, e[4], e[6]) for ip in nodes for e in events[ip]
                  if e[1:4] == (DB, SCOPE, "m_wide2k") and
                  e[5] == "collapse" and
                  c0[ip] <= e[0] <= c3[ip]]
        check(logged == [(home, widest, "wide_window")],
              "m_wide2k collapses logged {0}, expected one wide_window on "
              "{1} partition {2}".format(logged, home, widest))
        fig = wide.get(home)
        check_coll(fig is not None and fig["collapses"]["wide_window"] == 1 and
                   self._collapses(fig) == 1 and
                   fig["columns"] == cols["m_wide2k"][widest] and fig["bytes"],
                   "m_wide2k on {0}: {1}, partition {2} has {3} columns".format(
                       home, fig, widest, cols["m_wide2k"][widest]))
        check_coll(all(self._collapses(f) == 0 for ip, f in wide.items()
                       if ip != home),
                   "m_wide2k collapses counted off its node: {0}".format(wide))
        check(now["node"][home]["columns"] >= cols["m_wide2k"][widest],
              "{0}: node columns gauge {1} below m_wide2k's {2}".format(
                  home, now["node"][home]["columns"],
                  cols["m_wide2k"][widest]))

        # selection: only m_* collections report, all four on each node.
        for ip in nodes:
            check_coll(set(now["series"][ip]) <= {"{0}.{1}.{2}".format(
                DB, SCOPE, c) for c in colls},
                "{0}: unselected collections report: {1}".format(
                    ip, now["series"][ip]))
            check(now["selection"][ip].get("emitted") == len(colls),
                  "{0}: selection gauges {1}, expected {2} emitted".format(
                      ip, now["selection"][ip], len(colls)))

        # a standalone collection under "all": recorded for dev.
        self._set_live({"ingestionCollectionMetrics": "all"})
        self._create("m_sql", "order_id", sqlpp=True)
        for b in range(3):
            self._put("m_sql", _sql(FIXTURES["orders"]["batch"], b))
        self._flush("m_sql")
        sql = self._read_metrics(("m_sql",))
        self.log.warning("standalone m_sql per-collection series under 'all':"
                         " {0} (question for dev)".format(sql["coll"]["m_sql"]))

        # limit 1: one collection emitted per node, the rest excluded.
        self._set_live({"ingestionCollectionMetricsLimit": 1})
        limited = self._read_metrics(colls)
        for ip in nodes:
            check_coll(limited["selection"][ip].get("emitted") == 1 and
                       limited["selection"][ip].get("excluded", 0) >= len(colls) - 1
                       and len(limited["series"][ip]) == 1,
                       "{0}: limit 1 gave {1}, series {2}".format(
                           ip, limited["selection"][ip], limited["series"][ip]))
        self._set_live({"ingestionCollectionMetrics": "selected",
                        "ingestionCollectionMetricsLimit":
                            original["ingestionCollectionMetricsLimit"]})

        # restart one node: its counters start again, its gauges return,
        # and no collapse is decided again.
        before = self._read_metrics(colls)
        node = self._non_cc_cbas_node()
        restart_from = self._node_clock()
        self._restart_node(node)
        for coll in colls:
            self._settle(coll)
            self._cols(coll)
        after = self._read_metrics(colls)
        events = self._schema_log()
        check(self._collapses(after["node"][node.ip]) <
              self._collapses(before["node"][node.ip]),
              "{0}: node collapse total {1} -> {2} across its restart".format(
                  node.ip, self._collapses(before["node"][node.ip]),
                  self._collapses(after["node"][node.ip])))
        for coll in colls:
            old, new = before["coll"][coll], after["coll"][coll]
            if old.get(node.ip) is not None:
                fig = new.get(node.ip)
                check_coll(fig is not None and self._collapses(fig) == 0 and
                           fig["promoted"] == 0 and
                           (fig["columns"], fig["objects"]) ==
                           (old[node.ip]["columns"], old[node.ip]["objects"]),
                           "{0} on restarted {1}: {2} -> {3}".format(
                               coll, node.ip, old[node.ip], fig))
            for ip in nodes:
                if ip != node.ip and old.get(ip) is not None:
                    check_coll(new.get(ip) is not None and
                               self._collapses(new[ip]) == self._collapses(old[ip])
                               and new[ip]["promoted"] == old[ip]["promoted"],
                               "{0} on {1} changed across another node's restart: "
                               "{2} -> {3}".format(coll, ip, old[ip], new.get(ip)))
            relogged = sum(self._logged(events, ip, restart_from[ip],
                                        float("inf"), "collapse", coll=coll)
                           for ip in nodes)
            check(relogged == 0, "{0}: {1} collapses logged again after the "
                                 "restart".format(coll, relogged))
        check(not self._counter_drops(history + [before, after],
                                      skip=(node.ip,)),
              "counters fell: {0}".format(self._counter_drops(
                  history + [before, after], skip=(node.ip,))))

        # switched back: no collection series remain.
        try:
            self._set_live(original)
        except AssertionError as e:
            check(False, "restoring {0} failed: {1}".format(original, e))
        if original["ingestionCollectionMetrics"] == "off":
            end = time.time() + 120
            while True:
                series = self._read_metrics(())["series"]
                if not any(series.values()) or time.time() > end:
                    break
                time.sleep(10)
            check_coll(not any(series.values()),
                       "series remain with the metrics off: {0}".format(series))
        if not problems:
            return
        messages = [m for m, _ in problems]
        if all(c for _, c in problems) and not any(now["series"].values()):
            self.fail(self._known(
                "Bug G (draft, not filed)",
                "no per-collection series on any node; {0} per-collection "
                "check(s) failed: {1}".format(len(messages), messages)))
        self.fail("{0} collapse-metric check(s) failed: {1}".format(
            len(messages), messages))
