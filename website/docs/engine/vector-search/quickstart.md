---
sidebar_position: 1
sidebar_label: Quick start
---

# Vector search quick start

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul vector search is not a separate vector database: it is a **rebuildable sidecar index on a table**. The IVF + RaBitQ index lives in the same object store as the data (under `_vector_index/` in the table directory). Writes commit data only; a maintenance worker publishes the index asynchronously. Queries run through the regular LakeSoul engine, using pgvector-compatible SQL or the Python SDK. The index only recalls candidate primary keys; the returned rows still follow the native table data's merge-on-read, CDC tombstone and snapshot semantics.

This page covers **table creation → writes/upserts → index build → queries → compaction/GC**. See the [API reference](api.md) for the full surface, [Configuration](configuration.md) for parameters, [Benchmarks](benchmarks.md) for numbers, and [Architecture and cache](architecture.md) / [Upsert and Compaction](upsert-compaction.md) for the design.

## Prerequisites

- **PostgreSQL metadata store** for the LakeSoul catalog;
- **Object store**: local paths work out of the box; S3/MinIO use object-store options (see the end of this page);
- **Python SDK**: `pip install lakesoul`, or `uv run maturin develop` locally; `pyarrow` is required;
- **Primary key**: the table must have one; index keys are the Arrow-Row encoding of the primary-key columns.

```bash
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME='lakesoul_test'
export LAKESOUL_PG_PASSWORD='lakesoul_test'
```

Locally, `./script/meta_init_for_local_test.sh -j 1` initializes the test database (user/password/database are all `lakesoul_test`).

## 1. Create a table and declare the vector column

The vector column must be a fixed-size `Float32` list whose length equals `dim`. `vector_index=` is persisted into the `vector_index_columns` property. New tables automatically persist `vector_index_maintenance=deferred` and `vector_maintenance_mode=balanced`; the write path only commits data.

```python
import numpy as np
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env(namespace="default")

schema = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("title", pa.string(), nullable=False),
    pa.field("embedding", pa.list_(pa.field("item", pa.float32()), 8), nullable=False),
])

table = catalog.create_table(
    "docs",
    path="file:///tmp/lakesoul_docs_quickstart",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=2,          # small example; large tables usually use 4-16
    vector_index=[{
        "column": "embedding",
        "dim": 8,
        "nlist": 2,             # tiny for the example; production uses e.g. 256/1024
        "total_bits": 7,
        "metric": "L2",         # L2 or IP
        "shard_max_delta_ratio": 0.1,  # shard-level retrain threshold
    }],
)
```

The index is sharded by `(partition, hash bucket)`; each hash bucket is one independently buildable/probed shard. See [Configuration](configuration.md) for sizing.

## 2. Writes and upserts

```python
rows = pa.table({
    "id": pa.array([1, 2, 3, 4], type=pa.int64()),
    "title": pa.array(["cat", "kitten", "airplane", "car"]),
    "embedding": pa.FixedSizeListArray.from_arrays(
        pa.array(np.array([
            [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [0.9, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        ], dtype=np.float32).reshape(-1), type=pa.float32()),
        8,
    ),
})
table.write_arrow(rows)   # data only; typically tens of milliseconds
```

**Deferred semantics**:

- A successful write means the data is committed; the index may not cover the new files yet. Queries fall back to an exact scan over uncovered files — correct, just slower;
- Upserts (repeated primary keys) append new versions in the native merge-on-read layer and mask the old copies; the vector side appends delta segments and records mutations;
- Rewrite the same key to upsert:

```python
upsert = pa.table({
    "id": pa.array([2, 5], type=pa.int64()),
    "title": pa.array(["kitten-2", "new-doc"]),
    "embedding": pa.FixedSizeListArray.from_arrays(
        pa.array(np.array([[0.8, 0.2, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                           [0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0]],
                          dtype=np.float32).reshape(-1), type=pa.float32()), 8),
})
table.write_arrow(upsert)
```

> Do not rewrite the same rows just to "trigger" an index build. Write once, then use the maintenance entry points below.

## 3. Build the index

### 3.1 Recommended: maintenance worker (deferred production path)

```bash
# Object-store options file (omit for local paths)
cat > /tmp/lakesoul-object-store.json <<'JSON'
{"fs.s3a.bucket":"your-bucket","fs.s3a.endpoint":"http://127.0.0.1:9000",
 "fs.s3a.access.key":"minioadmin","fs.s3a.secret.key":"minioadmin",
 "fs.s3a.path.style.access":"true"}
JSON

# Long-running worker (maintenance profile: 20 ms poll, bounded consolidation)
lakesoul vector_maintenance --profile maintenance \
  --object-store-options /tmp/lakesoul-object-store.json

# Or a one-shot catch-up for one table (scripts/tests)
lakesoul vector_maintenance --table-id <table-uuid> --once \
  --object-store-options /tmp/lakesoul-object-store.json
```

The worker catches up new files, applies same-generation consolidation (local fold or bounded encoded-run replacement), and retrains a whole shard when `changed rows / live rows > shard_max_delta_ratio`. Successful publications write `index_source_snapshot` (source proof), which is what allows single-query searches to use the index fast path safely.

> **RBAC deployment**: the worker must connect as the metadata table owner or a
> `BYPASSRLS` service role (for example a role that holds
> `base_super_admin_role`); tenants can search the index but cannot publish
> vector metadata. See
> [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).

### 3.2 One-shot explicit rebuild (tests/offline)

```python
# Full rebuild: retrain centroids, publish a new generation and the source proof
table.rebuild_vector_index()

# Rebuild one vector column only
table.rebuild_vector_index(column="embedding")
```

**Caveat**: the incremental `table.build_vector_index()` path publishes a coverage-only commit without a source proof. On a deferred/balanced table, single `rerank=index` searches may then fall back to a full exact scan (still correct, but slower). For one-shot builds prefer `rebuild_vector_index()`, or run the worker `--once` afterwards. `build_table_index(..., rebuild=True)` now uses the proof-publishing rebuild.

> The same privilege rule applies to `rebuild_vector_index()`: in RBAC
> deployments run it as the metadata table owner or a `BYPASSRLS` service role,
> or let the worker publish the index instead.

### 3.3 Verify the index

```python
print(table.properties.get("vector_index_available"))  # should be "true"
result = table.search([1.0,0,0,0,0,0,0,0], top_k=3)
print(result)
```

Use `EXPLAIN` on the SQL form to confirm pushdown:

```python
sql = """
SELECT id FROM "lakesoul"."default"."docs"
ORDER BY array_distance(embedding, ARRAY[1,0,0,0,0,0,0,0])
LIMIT 3
"""
print(session.explain(sql))
```

`LakeSoulVectorSearchExec` in the plan means the top-k was pushed down. A plain `TableScan + Sort` means no pushdown: check the source proof, availability flag and metric match.

## 4. Queries

`catalog.session(...)` reuses one DataFusion session, keeping metadata, index and block caches warm across queries.

- `rerank="index"` (default): order by the quantized index distance, never read the vector column — faster;
- `rerank="exact"`: recall candidates from the index, then re-rank by stored vectors — higher recall, higher cost.

```python
session = catalog.session(vector_search={"nprobe": 2, "exact_overfetch": 2})
q = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]

approx = table.search(q, top_k=3, session=session)                # index-only
exact = table.search(q, top_k=3, rerank="exact", session=session)  # exact rerank
print(exact.to_pydict())

# native batch: multiple queries share one snapshot/index resolution
batch = table.search_batch([q, [0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]],
                           top_k=3, session=session)
print(batch.ids)
print(batch.to_arrow())  # (query_id, rank, id[, distance])
```

Notes:

- A single `table.search` that projects only `id`, with no filter and no pinned snapshot, automatically uses the native N=1 fast path; filters, payload columns, snapshot/tag/as_of keep the SQL path with identical semantics;
- `nprobe` is the main recall/latency knob; do not copy a small dataset's nprobe to a large-nlist dataset such as GloVe/Deep (see [Benchmarks](benchmarks.md));
- Ordering: L2 ascending, inner product descending; `top_k` is the global top-k across buckets;
- `with_distance=True` adds the `__lakesoul_vector_distance` column.

## 5. SQL and pgwire

`table.search` is equivalent to `ORDER BY array_distance(...) LIMIT k`; you can write the SQL directly or use the PostgreSQL-compatible front end:

```python
session.sql("SET lakesoul_vector_search.nprobe = 2")
session.sql("SET lakesoul_vector_search.rerank = 'exact'")

sql = """
SELECT id, title,
       array_distance(embedding, ARRAY[1,0,0,0,0,0,0,0]) AS distance
FROM "lakesoul"."default"."docs"
ORDER BY array_distance(embedding, ARRAY[1,0,0,0,0,0,0,0])
LIMIT 3
"""
print(session.sql(sql).to_pydict())
```

pgwire (`postgres-lakesoul`, read-only by default) supports pgvector syntax:

```python
import psycopg
from pgvector.psycopg import register_vector

conn = psycopg.connect("host=127.0.0.1 port=6543 user=lakesoul_test dbname=default")
register_vector(conn)
conn.execute("SET ivfflat.probes = 2")
rows = conn.execute(
    "SELECT id FROM docs ORDER BY embedding <-> '[1,0,0,0,0,0,0,0]' LIMIT 3"
).fetchall()
```

Writes still go through Python/SQL/Spark/Flink. See the [API reference](api.md#3-pgwire-compatibility) for pgwire semantics.

## 6. Upsert, compaction and GC

### 6.1 Same-generation consolidation

When a delta arrives, the worker consolidates the clusters it touches inside the same generation. The legacy path folds a cluster's base vectors and deltas into a new v0 base segment; the `maintenance` profile runs **bounded encoded-run consolidation**, replacing a cluster's delta run with one segment of the same codebook under per-claim budgets (see [Upsert and compaction](upsert-compaction.md) 4.5): one atomic same-cut publication per admitted batch, at most 8 shards / 4 runs / 20 s per claim, a durable cursor in the claim receipt, and data catch-up yielded to the next pass after physical work. Untouched clusters keep their old segments; the cost follows the changed volume, not a full-table rewrite.

The occupancy watermark admits work only above its targets (`target_segments=8`, `target_bytes=8 MiB`, `target_mutation_records=16`); `--max-segments-per-cluster` (2 in the maintenance profile) sets the threshold and the segment floor. This keeps segK bounded (always 1 in the 1000-round run); `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` (default 2, 0 disables) only bounds the **Python incremental build path**, not queries.

### 6.2 Generation retraining

Local folding erases the drift signal carried by deltas. The worker therefore tracks a durable mutation chain and retrains a whole shard when `changed rows / live rows > shard_max_delta_ratio` (default 0.1): new generation, atomic switch, mutation chain cleared. The 1000-round SIFT run retrained 46 times (about every 21 rounds).

Trigger one consolidation explicitly (testing/operations):

```bash
lakesoul vector_maintenance --table-id <table-uuid> --trigger-consolidation \
  --object-store-options /tmp/lakesoul-object-store.json
```

### 6.3 GC

Index objects are immutable MVCC-style objects; old generations and packs need explicit or background reclaim. **Auto-GC can stay deferred for a long history** (the `retire_vector_objects` 16 MiB history budget plus same-generation exclusion). In the 1000-round run auto-GC passed 7,330 times with `objects_deleted=0`; the effective reclaim was a periodic explicit sweep:

```bash
# Run in a maintenance window; the cursor resumes completed pages.
lakesoul vector_maintenance --table-id <table-uuid> \
  --gc-vector-index-pages --apply-vector-gc \
  --gc-cursor-file /tmp/lakesoul-gc-cursor.json \
  --gc-pages 4 --gc-page-shards 2 --gc-page-objects 256 \
  --object-store-options /tmp/lakesoul-object-store.json
```

`--apply-vector-gc` confirms deletion; the command requires the provisioned GC registry and sweeps only registry-tracked old-generation objects (see [Upsert and compaction](upsert-compaction.md) 7). The legacy direct APIs (`gc_vector_index`, `table.gc_vector_index_objects`) are disabled and return an explicit error.

The 1000-round run above used that earlier direct sweep every three minutes; it reclaimed 26,334 objects / 30.7 GB and kept the bucket at 240-880 MB (after the final rebuild + GC: 568 MB / 135 packs). Schedule the paged sweep in an off-peak window or from your own scheduler.

## 7. Minimal checklist

1. The table has a primary key (`Int64`/`UInt64`); the vector column is a fixed-size `Float32` list with matching `dim`;
2. Writes commit data only; the worker or an explicit rebuild publishes the index;
3. For one-shot builds prefer `table.rebuild_vector_index()` (publishes the source proof); when using the incremental `build_vector_index()`, run the worker `--once` afterwards;
4. Keep the maintenance worker running for long-running upserts and tune `shard_max_delta_ratio`;
5. Watch segK, GC reclaim and bucket size; auto-GC does not guarantee same-generation object reclaim, so schedule periodic explicit GC;
6. SQL ordering must match the metric: L2 ascending, IP descending; use `rerank="exact"` when recall matters more than throughput;
7. In RBAC deployments, run the worker, explicit rebuild and explicit GC as the metadata table owner or a `BYPASSRLS` service role; tenants keep search access but do not publish vector metadata.

## 8. Drop and rebuild

```python
table.rebuild_vector_index()                    # quality repair: retrain, new generation
table.drop_vector_index(column="embedding")     # drop index, keep data
table.recreate_vector_index(column="embedding", dim=8, nlist=2)
```

The index is derived data: dropping it never touches data files, partitions, schema, commits or snapshots; queries fall back to a plain scan (correct, just slower). See the [API reference](api.md#14-drop-index-and-gc) for tombstones, leases and asynchronous cleanup.

## 9. S3 / MinIO

Local paths need no extra configuration. For S3/MinIO, pass object-store options and use an `s3://` path:

```python
OPTIONS = {
    "fs.s3a.bucket": "your-bucket",
    "fs.s3a.endpoint": "http://127.0.0.1:9000",
    "fs.s3a.access.key": "minioadmin",
    "fs.s3a.secret.key": "minioadmin",
    "fs.s3a.path.style.access": "true",
}
catalog = LakeSoulCatalog.from_env(namespace="default", object_store_options=OPTIONS)
# catalog.create_table("docs", path="s3://your-bucket/docs", ...)
```

The index and data use the same bucket and credentials; readers and builders must see the same location.

## 10. Next steps

- [API reference](api.md): Python/SQL/pgwire/Rust interfaces, drop/GC/read-lease semantics;
- [Configuration](configuration.md): nlist/bits, L1/L2 caches, worker settings;
- [Architecture and cache](architecture.md), [Cache design](cache-design.md): how the index works and how to tune the caches;
- [Upsert and Compaction](upsert-compaction.md): same-generation consolidation (local fold / bounded encoded-run replacement), generation retraining, GC details;
- [Benchmarks](benchmarks.md): four-dataset p50/p90/p99/QPS and nprobe trade-offs.
