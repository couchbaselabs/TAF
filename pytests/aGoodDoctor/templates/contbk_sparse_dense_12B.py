# Continuous backup (cbcontbk) volume workload: 3 buckets, 11,768,364,600 docs.
#   GleamBookUsers0  MSMARCOEmbeddingProduct (sparse)            100 x 8,841,823
#   GleamBookUsers1  MSMARCOSiftEmbeddingProduct (sparse, dense) 100 x 8,841,823
#   GleamBookUsers2  siftBigANN (dense)                          10 x 1,000,000,000
# Most collections have no index or query. Each indexed collection has one
# index and the query it serves, spread evenly over its bucket:
#   GleamBookUsers0  BHIVE 4 sparse; composite 4 sparse; scalar 5
#   GleamBookUsers1  BHIVE 1 sparse, 2 dense; composite 3 sparse, 2 dense; scalar 5
#   GleamBookUsers2  BHIVE 1 dense; composite 1 dense
# Pass mockVector=True: GleamBookUsers1's dense queries need a mock $vector.
# See "Shipped templates" in pytests/aGoodDoctor/AGENTS.md.
{
    "GleamBookUsers0": {
        "key_prefix": "test_docs-",
        "key_size": 32,
        "key_type": "SimpleKey",
        "valType": "MSMARCOEmbeddingProduct",
        "vecFilePath": "/mnt/nfsdata/collection.vecs",
        "scopes": 1,
        "collections": 100,
        "ops": 50000,
        "rebl_ops_rate": 10000,
        "doc_op_percentages": {"create": 0, "update": 100, "delete": 0, "read": 0, "expiry": 0},
        "2iQPS": 10,
        # DocLoader workers per step range. A collection loads at 500/s and
        # mutates at 100/s, well within one MSMARCO worker (~9.5k/s). See
        # "Process concurrency" in pytests/aGoodDoctor/AGENTS.md.
        "process_concurrency": 1,
        "rebl_process_concurrency": 1,
        "collections_defn": [
            # BHIVE sparse, unfiltered
            {
                "collection_id": "GB0_C004",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`sparse` SPARSE VECTOR) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite sparse (size, sparse), size = 5
            {
                "collection_id": "GB0_C012",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size, `sparse` SPARSE VECTOR) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} WHERE size = 5 ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size)
            {
                "collection_id": "GB0_C019",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT meta().id FROM {bucket}.{scope}.{collection} WHERE size = 5 LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # BHIVE sparse INCLUDE (size), size = 5
            {
                "collection_id": "GB0_C027",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`sparse` SPARSE VECTOR) INCLUDE (size) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} WHERE size = 5 ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite sparse (sparse), unfiltered
            {
                "collection_id": "GB0_C035",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(`sparse` SPARSE VECTOR) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size, color, brand)
            {
                "collection_id": "GB0_C042",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size, color, brand) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT brand, color FROM {bucket}.{scope}.{collection} WHERE size = 5 AND color = "Green" LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # BHIVE sparse INCLUDE (size, color), size = 5 AND color
            {
                "collection_id": "GB0_C050",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`sparse` SPARSE VECTOR) INCLUDE (size, color) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} WHERE size = 5 AND color = "Green" ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite sparse (color, size, sparse) by HASH(color), size = 5 AND color
            {
                "collection_id": "GB0_C058",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(color, size, `sparse` SPARSE VECTOR) PARTITION BY HASH(color) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} WHERE size = 5 AND color = "Green" ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (country, type, review)
            {
                "collection_id": "GB0_C065",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(country, type, review) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT country, type FROM {bucket}.{scope}.{collection} WHERE country = "USA" AND review >= 1 LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # BHIVE sparse INCLUDE (size, country), size < 6 AND country
            {
                "collection_id": "GB0_C073",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`sparse` SPARSE VECTOR) INCLUDE (size, country) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}), country FROM {bucket}.{scope}.{collection} WHERE size < 6 AND country = "USA" ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite sparse (country, size, sparse), size < 6 AND country
            {
                "collection_id": "GB0_C081",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(country, size, `sparse` SPARSE VECTOR) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}), country FROM {bucket}.{scope}.{collection} WHERE size < 6 AND country = "USA" ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size)
            {
                "collection_id": "GB0_C088",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT meta().id FROM {bucket}.{scope}.{collection} WHERE size = 5 LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size, color, brand)
            {
                "collection_id": "GB0_C096",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size, color, brand) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT brand, color FROM {bucket}.{scope}.{collection} WHERE size = 5 AND color = "Green" LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            }
        ] + [
            # Every other collection: no indexes, no queries
            {
                "collection_id": f"GB0_C{n:03d}",
                "num_items": 8841823,
                "valType": "MSMARCOEmbeddingProduct",
                "dim": 384,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "2i": {"num_indexes": 0, "num_queries": 0}
            }
            for n in range(1, 101) if n not in (4, 12, 19, 27, 35, 42, 50, 58, 65, 73, 81, 88, 96)
        ]
    },
    "GleamBookUsers1": {
        "key_prefix": "test_docs-",
        "key_size": 32,
        "key_type": "SimpleKey",
        "valType": "MSMARCOSiftEmbeddingProduct",
        "vecFilePath": "/mnt/nfsdata/collection.vecs",
        # The SIFT file the 128-dim `embedding` field is read from
        "baseFilePath": "/mnt/nfsdata/bigann/bigann_base.bvecs",
        "scopes": 1,
        "collections": 100,
        "ops": 50000,
        "rebl_ops_rate": 10000,
        "doc_op_percentages": {"create": 0, "update": 100, "delete": 0, "read": 0, "expiry": 0},
        "2iQPS": 10,
        # DocLoader workers per step range. A collection loads at 500/s and
        # mutates at 100/s, well within one MSMARCO worker (~9.5k/s). See
        # "Process concurrency" in pytests/aGoodDoctor/AGENTS.md.
        "process_concurrency": 1,
        "rebl_process_concurrency": 1,
        "collections_defn": [
            # BHIVE dense INCLUDE (brand, id), brand; SQ8
            {
                "collection_id": "GB1_C004",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "L2_SQUARED", "quantization": "SQ8", "nProbe": 20}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`embedding` VECTOR) INCLUDE (brand, id) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "num_replica":1, {vector}}};'
                ],
                "queries": [
                    'SELECT id from {bucket}.{scope}.{collection} where brand="Nike" ORDER BY APPROX_VECTOR_DISTANCE(embedding, $vector, "{similarity}", {nProbe}) limit 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite sparse (size, sparse), size = 5
            {
                "collection_id": "GB1_C012",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size, `sparse` SPARSE VECTOR) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} WHERE size = 5 ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size)
            {
                "collection_id": "GB1_C019",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT meta().id FROM {bucket}.{scope}.{collection} WHERE size = 5 LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite dense (brand, color, size, embedding, id), brand AND color AND size; RaBitQ
            {
                "collection_id": "GB1_C027",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "L2_SQUARED", "quantization": "RaBitQ", "nProbe": 20}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(`brand`, `color`, `size`, `embedding` VECTOR, `id`) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "num_replica":1, {vector}}};'
                ],
                "queries": [
                    'SELECT id from {bucket}.{scope}.{collection} where brand="Nike" AND color="Green" AND size=5 ORDER BY APPROX_VECTOR_DISTANCE(embedding, $vector, "{similarity}", {nProbe}) limit 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # BHIVE sparse, unfiltered
            {
                "collection_id": "GB1_C035",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`sparse` SPARSE VECTOR) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size, color, brand)
            {
                "collection_id": "GB1_C042",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size, color, brand) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT brand, color FROM {bucket}.{scope}.{collection} WHERE size = 5 AND color = "Green" LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # BHIVE dense INCLUDE (id), unfiltered; PQ128x8
            {
                "collection_id": "GB1_C050",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "L2_SQUARED", "quantization": "PQ128x8", "nProbe": 20}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`embedding` VECTOR) INCLUDE (id) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "num_replica":1, {vector}}};'
                ],
                "queries": [
                    'SELECT id from {bucket}.{scope}.{collection} ORDER BY APPROX_VECTOR_DISTANCE(embedding, $vector, "{similarity}", {nProbe}) limit 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite sparse (color, size, sparse) by HASH(color), size = 5 AND color
            {
                "collection_id": "GB1_C058",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(color, size, `sparse` SPARSE VECTOR) PARTITION BY HASH(color) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) FROM {bucket}.{scope}.{collection} WHERE size = 5 AND color = "Green" ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (country, type, review)
            {
                "collection_id": "GB1_C065",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(country, type, review) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT country, type FROM {bucket}.{scope}.{collection} WHERE country = "USA" AND review >= 1 LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite dense (brand, color, embedding, id), brand AND color; SQ8
            {
                "collection_id": "GB1_C073",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "L2_SQUARED", "quantization": "SQ8", "nProbe": 20}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(`brand`, `color`, `embedding` VECTOR, `id`) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "num_replica":1, {vector}}};'
                ],
                "queries": [
                    'SELECT id from {bucket}.{scope}.{collection} where brand="Nike" AND color="Green" ORDER BY APPROX_VECTOR_DISTANCE(embedding, $vector, "{similarity}", {nProbe}) limit 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite sparse (country, size, sparse), size < 6 AND country
            {
                "collection_id": "GB1_C081",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(country, size, `sparse` SPARSE VECTOR) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "similarity": "DOT", "description": "IVF1024", "scan_nprobes": 20}};'
                ],
                "queries": [
                    'SELECT meta().id, SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}), country FROM {bucket}.{scope}.{collection} WHERE size < 6 AND country = "USA" ORDER BY SPARSE_VECTOR_DISTANCE(`sparse`, $vector, {nProbe}) LIMIT 10'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size)
            {
                "collection_id": "GB1_C088",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT meta().id FROM {bucket}.{scope}.{collection} WHERE size = 5 LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Scalar (size, color, brand)
            {
                "collection_id": "GB1_C096",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(size, color, brand) WITH {{"defer_build":true}};'
                ],
                "queries": [
                    'SELECT brand, color FROM {bucket}.{scope}.{collection} WHERE size = 5 AND color = "Green" LIMIT 100'
                ],
                "queryParams": [{}],
                "2i": {"num_indexes": 1, "num_queries": 1}
            }
        ] + [
            # Every other collection: no indexes, no queries
            {
                "collection_id": f"GB1_C{n:03d}",
                "num_items": 8841823,
                "valType": "MSMARCOSiftEmbeddingProduct",
                "dim": 128,
                "vector": [{"similarity": "DOT", "nProbe": 20, "description": "IVF1024"}],
                "2i": {"num_indexes": 0, "num_queries": 0}
            }
            for n in range(1, 101) if n not in (4, 12, 19, 27, 35, 42, 50, 58, 65, 73, 81, 88, 96)
        ]
    },
    "GleamBookUsers2": {
        "key_prefix": "test_docs-",
        "key_size": 32,
        "key_type": "SimpleKey",
        "valType": "siftBigANN",
        "baseFilePath": "/mnt/nfsdata/bigann",
        "scopes": 1,
        "collections": 10,
        "ops": 50000,
        "rebl_ops_rate": 10000,
        "doc_op_percentages": {"create": 0, "update": 100, "delete": 0, "read": 0, "expiry": 0},
        "2iQPS": 10,
        # DocLoader workers per step range. A collection loads at 5,000/s and
        # mutates at 1,000/s, within one siftBigANN worker (12.7k/s measured at
        # 12,500/s), and 1 divides every step range. See "Process
        # concurrency" in pytests/aGoodDoctor/AGENTS.md.
        "process_concurrency": 1,
        "rebl_process_concurrency": 1,
        "collections_defn": [
            # BHIVE dense INCLUDE (id), unfiltered; RaBitQ
            {
                "collection_id": "GB2_C03",
                "num_items": 1000000000,
                "valType": "siftBigANN",
                "dim": 128,
                "vector": [{"similarity": "L2_SQUARED", "quantization": "RaBitQ", "nProbe": 20}],
                "indexes": [
                    'CREATE VECTOR INDEX {index_name} ON {bucket}.{scope}.{collection}(`embedding` VECTOR) INCLUDE (id) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "num_replica":1, {vector}}};'
                ],
                "queries": [
                    'SELECT id from {bucket}.{scope}.{collection} ORDER BY APPROX_VECTOR_DISTANCE(embedding, $vector, "{similarity}", {nProbe}) limit 10'
                ],
                "2i": {"num_indexes": 1, "num_queries": 1}
            },
            # Composite dense (brand, color, size, embedding, id), brand AND color AND size; PQ128x8
            {
                "collection_id": "GB2_C08",
                "num_items": 1000000000,
                "valType": "siftBigANN",
                "dim": 128,
                "vector": [{"similarity": "L2_SQUARED", "quantization": "PQ128x8", "nProbe": 20}],
                "indexes": [
                    'CREATE INDEX {index_name} ON {bucket}.{scope}.{collection}(`brand`, `color`, `size`, `embedding` VECTOR, `id`) PARTITION BY HASH(meta().id) WITH {{"defer_build":true, "num_replica":1, {vector}}};'
                ],
                "queries": [
                    'SELECT id from {bucket}.{scope}.{collection} where brand="Nike" AND color="Green" AND size=5 ORDER BY APPROX_VECTOR_DISTANCE(embedding, $vector, "{similarity}", {nProbe}) limit 10'
                ],
                "2i": {"num_indexes": 1, "num_queries": 1}
            }
        ] + [
            # Every other collection: no indexes, no queries
            {
                "collection_id": f"GB2_C{n:02d}",
                "num_items": 1000000000,
                "valType": "siftBigANN",
                "dim": 128,
                "vector": [{"similarity": "L2_SQUARED", "quantization": "SQ8", "nProbe": 20}],
                "2i": {"num_indexes": 0, "num_queries": 0}
            }
            for n in range(1, 11) if n not in (3, 8)
        ]
    }
}
