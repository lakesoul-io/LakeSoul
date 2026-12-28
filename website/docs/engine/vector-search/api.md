---
sidebar_position: 2
sidebar_label: API reference
---

# Vector search API reference

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page is the complete interface reference for LakeSoul vector search: the
Python SDK, DataFusion SQL, pgwire (PostgreSQL-compatible) and Rust. For the
defaults of the index build parameters and for cache configuration see
[Configuration](configuration.md); for a 10-minute walkthrough see
[Quick start](quickstart.md).

## Entry points overview

| Entry point | Best for | Entry object |
|---|---|---|
| Python | Data engineering, notebooks, scripts | `LakeSoulCatalog` / `LakeSoulTable` / `LakeSoulSession` |
| SQL / DataFusion | Warehouse SQL, reporting, BI | `LakeSoulSession.sql` / DataFusion `SessionContext` |
| pgwire | Existing pgvector applications | `lakesoul pg_endpoint` + `psycopg` |
| Rust | Engine integration, server side | `lakesoul-datafusion` / `lakesoul-io` |

All four entry points read the **same table and the same snapshot**: the vector index only recalls candidate primary keys; row content, upsert/delete visibility and partition pruning are still determined by LakeSoul's merge-on-read and table commit semantics.

## 1. Python API

### 1.1 Catalog and table creation

```python
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env(
    namespace="default",                 # default namespace
    object_store_options=None,           # pass object-store options for S3/MinIO
)
table = catalog.table("docs")            # load an existing table
```

The `create_table` signature (keyword arguments):

```python
table = catalog.create_table(
    name,                                # table name
    *,
    path,                                # table root (file:// / s3://)
    schema,                              # pyarrow.Schema
    namespace=None,
    partition_by=(),                     # partition columns
    primary_keys=(),                     # primary-key columns (required)
    hash_bucket_num=None,                # number of hash buckets
    properties=None,                     # table properties
    vector_index=None,                   # vector index declaration (list[dict])
    index_configs=None,                  # generic form: index kind -> declaration
    domain="public",
)
```

Validation at table creation:

- The table must have a primary key, of type `Int64` or `UInt64`;
- Every vector column must exist, and the Python SDK requires type `FixedSizeList<Float32>`;
- The declared `dim` must match the `FixedSizeList` length;
- `total_bits` supports `1`–`9`, `sample_per_centroid` supports `1`–`4096` (default `64`), and `metric` supports `L2` / `IP`.

```python
schema = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("title", pa.string()),
    pa.field("embedding", pa.list_(pa.field("item", pa.float32()), 768), nullable=False),
])

table = catalog.create_table(
    "docs",
    path="s3://my-bucket/tables/docs",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    vector_index=[{
        "column": "embedding",
        "dim": 768,
        "nlist": 256,
        "total_bits": 7,
        "metric": "L2",
    }],
)
```

`vector_index=` is just shorthand for `index_configs={"vector": ...}`; the declaration is serialized into the table property `vector_index_columns` (a JSON array), and the maintenance worker then maintains the index (deferred single mode; writes commit data only). You can also set the property directly:

```python
import json
table = catalog.create_table(
    "docs",
    path="s3://my-bucket/tables/docs",
    schema=schema,
    primary_keys=["id"],
    properties={
        "vector_index_columns": json.dumps(
            [{"column": "embedding", "dim": 768, "nlist": 256, "metric": "L2"}]
        )
    },
)
```

See [Configuration](configuration.md#index-build-parameters) for the complete fields and defaults of the index build parameters.

Table information attributes:

```python
table.path                # table root
table.primary_keys        # primary-key columns
table.hash_bucket_num     # number of hash buckets
table.vector_index_columns# declared vector columns
```

### 1.2 Writes

```python
table.write_arrow(batch)        # commit data only (automatic text and vector maintenance is deferred to the worker/an explicit build)
table.write_daft(daft_df)       # Daft write: commits data only; text and vector indexes are not built inline
```

- Data files and index files are both immutable; updates are done by appending + merge-on-read;
- Vector index writes always commit data only (deferred single mode): the maintenance worker publishes the index after catch-up + same-generation consolidation (local fold or bounded encoded-run replacement) + ratio-based retraining; before publication, queries fall back to an exact scan and results are still correct;
- `rebuild_mode=auto` / `max_delta_ratio` / `shard_max_delta_ratio` are maintenance policy thresholds: the worker uses the durable mutation-chain ratio to decide whole-shard retraining, while an explicit incremental build still decides by per-cluster `max_delta_ratio`;
- Text indexes are also not built inline by the writer: automatic text and vector maintenance is deferred to the unified worker unless `index_maintenance=off`; explicit `build_text_index()` runs in the caller's session;
- Reusing an old query session after writes/rebuilds may read an old snapshot; for consistency verification, reopen the session or set `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0`.

### 1.3 Build, rebuild and declaration

```python
# Backfill/incremental build: parameters default to table properties, explicit arguments override
table.build_vector_index(
    column=None,             # vector column; None = all declared columns
    dim=None, nlist=None, sample_per_centroid=None, total_bits=None,
    metric=None, rotator_type=None, seed=None, use_faster_config=None,
    partition_desc=None,     # "range=2024-01-01", build a single partition only
    partitions=None,         # partition map shorthand
)

# Full rebuild: re-read all active data files of the shard, retrain IVF centroids, publish a new generation
table.rebuild_vector_index(
    column=None,
    partition_desc=None,
    partitions=None,
)
```

`rebuild_vector_index` is not limited by `rebuild_mode`; it is appropriate for:

- obvious data-distribution drift with dropping recall;
- many incremental deltas making index open/merge slow;
- a mutation chain that grew large after many upserts/deletes;
- retraining after changing `nlist` / `sample_per_centroid` / `total_bits` / `metric`.

Queries are unaffected during a rebuild: the new generation is published atomically and readers switch when they resolve the new commit; the old generation is reclaimed by GC.

`rebuild_vector_index` captures an `IndexSourceSnapshot` source proof and records the canonical `covered_files`: registry-backed GC and derived layout maintenance therefore keep working after a rebuild; it uses the active file set from `get_data_files_by_table_id()` (not just new files or the old coverage), matching the data source of a worker auto-rebuild. A full-table rebuild retrains and advances the epoch; incremental `build_vector_index()` and a partition-scoped `rebuild_vector_index(partition_desc=...)` also publish proofs through the per-shard builder, reuse the current epoch and refresh proofs for untouched shards when the partition snapshot advances. Only direct low-level shard-builder calls without metadata table identity remain coverage-only.

In RBAC deployments this explicit rebuild publishes verified vector metadata, so it must run as the metadata table owner or a `BYPASSRLS` service role; a tenant session receives an explicit "metadata owner or a BYPASSRLS service role" error. See [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).

Module-level build API (suited to background tasks/schedulers):

```python
from lakesoul.vector_index import (
    build_partition_vector_index,
    build_table_vector_index,
)

build_partition_vector_index(
    table_name="docs", namespace="default",
    partition_desc="dt=2024-01-01",
    vector_column="embedding", dim=768,
    nlist=256, total_bits=7, metric="L2",
    rotator_type="FhtKac", seed=42, use_faster_config=True,
    store_config=None,       # object-store credentials; None reads LAKESOUL_OBJECT_STORE_*
    rebuild=False,           # True = full rebuild
)

build_table_vector_index(
    table_name="docs", namespace="default",
    vector_column="embedding", dim=768,
    rebuild=False,
)
```

Re-declaring and recreating a dropped index:

```python
table.declare_vector_index([{                 # write back vector_index_columns and clear the drop tombstone
    "column": "embedding", "dim": 768, "nlist": 1024, "metric": "L2",
}])
table.recreate_vector_index(                  # = declare + rebuild
    column="embedding", dim=768, nlist=1024,
    total_bits=7, metric="L2", rotator_type="FhtKac",
    seed=42, use_faster_config=True,
    partition_desc=None, partitions=None,
)
```

### 1.4 Drop index and GC

```python
result = table.drop_vector_index(
    column="embedding",          # None = all declared columns
    partition_desc=None,         # drop a single partition only
    partitions=None,             # partition map shorthand
    keep_declaration=None,       # default: remove the declaration on whole-table drops, keep it on partition-level drops
    purge_files=True,            # whether to delete _vector_index/ objects
    dry_run=False,
    if_exists=True,
    grace_seconds=0.0,           # protection period before object deletion
    wait_for_cleanup=True,       # False = clean up in the background and return immediately
)

# Partition-level drop (forces the declaration to be kept)
table.drop_vector_index(column="embedding", partition_desc="dt=2024-01-01")

# Drop but keep the declaration, then rebuild later
table.drop_vector_index(column="embedding", keep_declaration=True)
table.rebuild_vector_index(column="embedding")

# Clean up objects after a failure/crash; keeps the tombstone, idempotent
table.gc_dropped_vector_index_objects()

# Catalog entry point
catalog.drop_vector_index("docs", column="embedding", keep_declaration=True)
```

Returns a dict:

```python
{
    "table_name": "docs",
    "namespace": "default",
    "columns": ["embedding"],
    "partitions": ["-5"],
    "shards_dropped": 4,
    "objects_deleted": 1024,
    "bytes_deleted": 162010176,
    "declaration_removed": True,
    "dry_run": False,
    "epoch": 3,
    "drop_id": "c1b8...",
    "cleanup": "tombstone_retained",
}
```

`cleanup` values:

| Value | Meaning |
|---|---|
| `completed` | Object cleanup is done (declaration retained) |
| `tombstone_retained` | Object cleanup is done, the declaration was removed, and the tombstone is retained to stop old writers from rebuilding |
| `deferred` | The control plane has been deleted; a background task continues cleaning objects; `drop_id` identifies the task |

Delete only a subset of keys from the index (without deleting data rows):

```python
from lakesoul.vector_index import delete_by_primary_keys

delete_by_primary_keys(
    table_name="docs",
    namespace="default",
    vector_column="embedding",
    keys=pa.table({"id": pa.array([1, 2, 3], type=pa.int64())}),
    store_config=None,
)
```

> **Note**: `delete_by_primary_keys` only writes index tombstones and does not delete table data rows. You must delete/update the data at the same time, otherwise `rebuild_vector_index()` will re-index those rows from the data files. This API commits once per partition per shard.

`drop_table` cascades the cleanup of the `index_shard / index_commit / index_lease / index_drop` control plane, so that rebuilding a table at the same path does not inherit the old index; object files are still handled by table-directory cleanup/maintenance jobs.

### 1.5 Queries

The complete parameters of `table.search`:

```python
result = table.search(
    query,                    # query vector (dimension must match the index)
    column=None,              # required with multiple columns; auto-detected for a single column
    top_k=10,
    metric=None,              # "L2" / "IP"; defaults to the index metric
    rerank="index",           # "index" (default, does not read the vector column) / "exact" (exact rerank) / "auto"
    nprobe=None,              # clusters probed per bucket; defaults to the session setting
    exact_overfetch=None,     # candidate multiplier per bucket in exact mode; default 10
    filter=None,              # SQL predicate, e.g. "lang = 'zh'"
    columns=None,             # projection; returns all non-vector columns by default
    with_distance=False,      # whether to return __lakesoul_vector_distance
    session=None,             # reuse a session (recommended)
    snapshot=None, tag=None, as_of=None,   # fixed snapshot/tag/time point; choose one
    to=None,                  # output adapter: "daft", etc.
)
```

- Results are ordered by distance: L2 ascending, IP descending; `top_k` is the global top-k merged across buckets;
- Pinned-snapshot reads via `snapshot` / `tag` / `as_of` **do not use the vector index** (the index describes the latest files); they go through a regular merge-on-read scan + exact distance ranking — correct results, higher latency;
- `table.to_sql(query, top_k=10)` returns the SQL that is actually executed, useful for auditing or for reuse with another front end.

Batch queries:

```python
batch = table.search_batch(
    queries,                  # (nq, dim)
    column=None,
    top_k=10,
    metric=None,
    rerank="index",           # "index" / "exact" / "auto"
    nprobe=None,
    exact_overfetch=None,
    batch_size=1024,
    parallelism=1,            # cluster-probe parallelism within a single shard
    session=None,
)
batch.ids                     # one primary-key list per query
batch.to_arrow()              # (query_id, rank, id[, distance])
```

`search_batch` prefers the native snapshot batch entry point (the whole batch of queries resolves the shard once and does a single round of sorting); when the table does not satisfy the native entry point requirements (a single `Int64` primary key named `id`; exact mode additionally requires coverage proof, the `LAKESOUL_CACHE` decoded-block cache and a per-file index rank), it automatically falls back to per-query SQL: same ids, but slower. A CDC table is eligible for the native entry when every shard carries a verified protocol-3 source proof with `visibility_complete` and `cdc_visibility_complete`; the exact path reads candidate rows through the native merge-on-read reader so CDC tombstones are applied. For exact re-ranking, the native entry groups up to 1024 queries per local scan when the memory budget allows it (reduced automatically to fit `memory_bytes`); `batch_size` remains an upper bound and the query API is unchanged.

Use the native entry point directly (no silent fallback; errors surface as-is):

```python
session = catalog.session()
result = session.batch_search(
    "docs", queries,
    namespace="default",
    column="embedding",       # required
    top_k=10, nprobe=64, parallelism=1,
    batch_size=0,             # 0 = use the API default
    exact=False,
    exact_overfetch=10,
    metric="L2",
)
```

Session SQL and settings:

```python
session = catalog.session(vector_search={"nprobe": 64, "rerank": "exact"})
session.sql("SET lakesoul_vector_search.nprobe = 128")
session.set_vector_search(nprobe=128, rerank="index", exact_overfetch=10)
session.explain(sql)          # check whether LakeSoulVectorSearchExec appears
session.sql(sql).to_pydict()
```

Low-level scan (get each bucket's candidates and merge them yourself):

```python
candidates = (
    table.scan()
    .options(reader_options={
        "vector_search_column": "embedding",
        "vector_search_query": ",".join(f"{v:.6f}" for v in query),
        "vector_search_top_k": "100",       # number of candidates per shard
        "vector_search_nprobe": "64",
        "vector_search_parallelism": "1",
        "vector_search_metric": "L2",
        "vector_search_order_by": "false",  # when true, output __lakesoul_vector_distance
    })
    .to_arrow_table()
)
top_k = rerank_by_distance(candidates, query, "embedding", 10, metric="L2")
```

Reader options:

| Key | Default | Meaning |
|---|---|---|
| `vector_search_column` | required | Vector column |
| `vector_search_query` | required | Comma-separated float32 query vector |
| `vector_search_top_k` | 10 | Number of candidates **per shard** |
| `vector_search_nprobe` | 64 | Number of clusters to probe |
| `vector_search_parallelism` | 1 | Number of parallel probing groups |
| `vector_search_metric` | L2 | Only used for selection/validation; the index header is authoritative |
| `vector_search_order_by` | false | Output `__lakesoul_vector_distance` |
| `vector_search_requests` | — | Multi-column JSON array (see the multiple-columns section) |

High-level retrieval on the Daft side:

```python
from lakesoul.daft import vector_search, multi_vector_search

df = vector_search(table, query, top_k=10, nprobe=64)        # exact rerank (default)
df = vector_search(table, query, top_k=10, rerank="index")    # index-only
df = multi_vector_search(
    table, {"text_vec": q1, "image_vec": q2},
    top_k=10, weights={"text_vec": 0.7, "image_vec": 0.3},
)
rows = df.collect().to_arrow()
```

Parameters: `top_k`, `nprobe`, `column` (optional for a single column), `metric` (defaults to table properties), `extra_columns`, `rerank`, `parallelism`, `with_distance`.

### 1.6 Maintenance worker, automatic compaction and query diagnostics

**Automatic maintenance**: a table with a declared vector or text index (CDC or non-CDC) is maintained automatically by the unified worker when `index_maintenance` is absent or `deferred`; `off` is the only opt-out. The worker performs:

- same-generation consolidation: delta segments are folded or replaced inside the current generation so a query never reads an unbounded delta stack (built-in maintenance preset: bounded encoded-run replacement with per-claim budgets, one atomic same-cut publication per batch and a durable resume cursor — see [Upsert and compaction](upsert-compaction.md) 4.5);
- drift retraining: when keys changed since the last retrain exceed `shard_max_delta_ratio` (default 0.1), the shard is retrained and atomically switched to a new generation;
- GC: registry-backed automatic reclamation of the objects that proven publications retired;
- automatic text catch-up when `index_maintenance` is absent or `deferred`.

Cluster split / merge / boundary reassignment and automatic generation repack are not part of the shipped maintenance path; a centroid-distribution change is handled by the retrain above (or `REINDEX TABLE`).

**Unified maintenance CLI** (`lakesoul index_maintenance`):

```bash
# Resident production process (all tables)
lakesoul index_maintenance --object-store-options options.json

# One bounded pass for one table
lakesoul index_maintenance --once --table-id <id> \
  --object-store-options options.json

# Read-only maintenance status
lakesoul index_maintenance --stats --table-id <id>
```

**Maintenance diagnostics** (env):

| Variable | Effect |
|---|---|
| `LAKESOUL_VECTOR_WORKER_TRACE=1` | Print maintenance decisions/commit traces |

**Query diagnostics**:

```bash
# Print clusters / block_reads / candidates / lazy_loads and the fallback reason for every query
export LAKESOUL_VECTOR_QUERY_TRACE=1
```

Typical output:

```text
VECTOR_QUERY_TRACE clusters=256 query_clusters=256 block_reads=368 lazy_loads=0 candidates=1818
VECTOR_QUERY_FALLBACK error=Execution error: target vector index is unavailable
```

Common fallback reasons: `vector_index_available=false`, `covered_files` inconsistent with the snapshot file set, the index not yet covering newly written delta files. See [Configuration](configuration.md#maintenance-and-compaction) for parameters and more env vars.

## 2. SQL (DataFusion)

### 2.1 Table creation declaration

Tables and indexes are declared through the `OPTIONS` of SQL `CREATE EXTERNAL TABLE` (same casing as in Spark / Flink):

```sql
CREATE EXTERNAL TABLE "lakesoul".default.docs (
    id        BIGINT NOT NULL PRIMARY KEY,
    title     VARCHAR,
    embedding FLOAT[] NOT NULL
) STORED AS LAKESOUL
LOCATION 's3://my-bucket/tables/docs'
OPTIONS (
    'vector_index_columns'
        '[{"column":"embedding","dim":768,"nlist":256,"total_bits":7,"metric":"L2"}]',
    'hashBucketNum' '4'
);
```

- `vector_index_columns` is a JSON array, so several vector columns can be declared at once;
- `hashBucketNum` determines the number of hash buckets; the index is sharded by bucket;
- The index is written to `{LOCATION}/_vector_index/{column}/{partition}/{bucket}/`;
- You can also create the table with Python; tables created either way are visible to each other and share the same set of indexes;
- The PostgreSQL endpoint also accepts `vector(n)` columns, `CREATE INDEX ... USING
  hnsw|ivfflat|gin`, `REINDEX TABLE` and deferred maintenance; see
  [Vector and text index DDL](../postgres/index-ddl.md) for details.

### 2.2 Vector types and literals

Query vectors support string literals, arrays and casts; `$n` parameters are used for prepared statements (pgwire):

```sql
embedding <-> '[0.12, 0.98, 0.31]'          -- string literal
embedding <-> ARRAY[0.12, 0.98, 0.31]       -- array
CAST('[0.12, 0.98, 0.31]' AS vector(3))     -- explicit type
SELECT id FROM docs ORDER BY embedding <-> $1 LIMIT 10;   -- prepared parameter
```

Columns are floating-point vectors (the Python SDK creates `FixedSizeList<Float32>`; SQL tables can use `FLOAT[]`, with the dimension declared by the index configuration's `dim`). The query vector dimension must match `dim`, otherwise an error is raised (pgwire `$1` / string literals are also validated against `vector(n)` or the opposite column's dimension, not merely compared by shared prefix).

### 2.3 Distance operators and functions

| Form | Returns | Uses the index | Sort direction |
|---|---|---|---|
| `<->` (pgwire) / `array_distance(a, b)` (DataFusion) | Euclidean distance (square root) | Yes (L2) | Ascending |
| `<#>` (pgwire) / `inner_product(a, b)` (DataFusion) | **Negative** inner product | Yes (IP) | Ascending (equivalent to inner product descending) |
| `<=>` (pgwire) | Cosine distance | No, exact computation only | Ascending |

`<#>` returns the negative inner product, so ascending order matches pgvector's ordering. Cosine queries return correct results but do not use the index; when you need indexed cosine similarity, normalize the vectors on write and use `<#>`.

### 2.4 Top-k query shapes

The planner recognizes the `ORDER BY <distance expression> LIMIT k` shape and pushes top-k down into the ANN scan:

```sql
-- exact rerank (the default is sorting by index distance; here we explicitly request exact rerank)
SET lakesoul_vector_search.rerank = 'exact';

SELECT id, title,
       array_distance(embedding, ARRAY[0.1, 0.2, /* ... */]) AS distance
FROM "lakesoul".default.docs
ORDER BY array_distance(embedding, ARRAY[0.1, 0.2, /* ... */])
LIMIT 10;

EXPLAIN
SELECT id FROM "lakesoul".default.docs
ORDER BY array_distance(embedding, ARRAY[0.1, 0.2, /* ... */])
LIMIT 10;
-- Expected: LakeSoulVectorSearchExec(vec=embedding, top_k=10, metric=L2, order_by=false)
```

Inner product uses descending order:

```sql
SELECT id FROM "lakesoul".default.docs
ORDER BY inner_product(embedding, ARRAY[0.1, 0.2, /* ... */]) DESC
LIMIT 10;
```

Multi-column weighted fusion (all columns must use the same metric):

```sql
SELECT id FROM "lakesoul".default.docs
ORDER BY 0.7 * array_distance(text_vec, ARRAY[...])
       + 0.3 * array_distance(image_vec, ARRAY[...])
LIMIT 10;
```

- The index path requires `LIMIT`; without `LIMIT` it falls back to full distance computation;
- If you see a plain `TableScan` + `Sort`, the pushdown did not happen (see the common-error table in [Supported types and limits](#7-supported-types-and-limits)).

### 2.5 Session settings

```sql
SET lakesoul_vector_search.nprobe = 128;
SET lakesoul_vector_search.rerank = 'index';        -- default value
SET lakesoul_vector_search.exact_overfetch = 10;
SET lakesoul_vector_search.parallelism = 4;
SET lakesoul_vector_search.deferred_payload = false;
```

| Key | Default | Meaning |
|---|---|---|
| `lakesoul_vector_search.nprobe` | 64 | Number of clusters probed per shard |
| `lakesoul_vector_search.rerank` | `index` | `index`: sort by quantized index distance, do not read the vector column; `exact`: read the raw vectors for the candidates and re-rank exactly |
| `lakesoul_vector_search.exact_overfetch` | 10 | Candidate multiplier per bucket in exact mode (`top_k * this`) |
| `lakesoul_vector_search.parallelism` | 1 | Number of parallel cluster-probe groups (1 = serial) |
| `lakesoul_vector_search.deferred_payload` | true | Two-phase payload read: rank and keep candidates first, then read the remaining columns |

Process-level overrides: `LAKESOUL_VECTOR_EXACT_OVERFETCH` overrides the candidate multiplier for exact mode; `LAKESOUL_VECTOR_SEARCH_PROFILE` enables per-bucket timing logs (for troubleshooting).

See [pgwire compatibility](#3-pgwire-compatibility) for pgvector settings on pgwire.

### 2.6 Native batch SQL functions

DataFusion and LakeSoul pgwire share the same implementation; the plan shows `VectorBatchSearchExec`, and one call performs a bounded-parallel native batch search (it reuses the snapshot, clusters and FastScan blocks instead of looping over per-row SQL):

```sql
-- Input comes from tables
SELECT query_id, rank, id, distance
FROM lakesoul_vector_search_batch_from_table(
  'lakesoul.default.docs', 'embedding',
  'lakesoul.default.query_vectors', 'qid', 'qvec',
  10, 64, 'L2', 'index'
)
ORDER BY query_id, rank;

-- Input comes from a JSON literal
SELECT * FROM lakesoul_vector_search_batch(
  'lakesoul.default.docs', 'embedding',
  '[[0.1,0.2],[0.3,0.4]]', 10, 64, 'L2', 'index'
);
```

Parameters (positional; all must be literals):

| Position | `lakesoul_vector_search_batch` | `lakesoul_vector_search_batch_from_table` |
|---|---|---|
| 1 | `target`: table identifier | `target`: table identifier |
| 2 | `column`: vector column | `column`: vector column |
| 3 | `queries_json`: JSON array (`[[f32,...], ...]`) | `query_table`: query table identifier |
| 4 | `k` | `qid_col`: query id column (non-null unique Int64) |
| 5 | (optional) `nprobe`, default 64 | `qvec_col`: query vector column (float32 list) |
| 6 | (optional) `metric`: `auto` / `L2` / `IP`, default `auto` | `k` |
| 7 | (optional) `rerank`: `index` / `exact`, default `index` | (optional) `nprobe`, default 64 |
| 8 | (optional) `exact_overfetch`, default 10 | (optional) `metric` / `rerank` / `exact_overfetch` (in that order) |

Output columns: `query_id`, `rank`, `id`, `distance`. Limits:

- Parameters do not support placeholders / dynamic expressions; they must be literals;
- `queries_json` must not exceed 64 MiB and at most 65,536 queries are allowed;
- The table must have a single `Int64` primary key named `id`; the current index commit must cover all files in the snapshot exactly, and the vector column must be fixed-size `Float32`; when this does not hold an explicit error is raised (no silent fallback);
- A CDC table is eligible for the native batch entry only when every shard commit carries a verified protocol-3 source proof with `visibility_complete` and `cdc_visibility_complete` that match the current guard/epoch/codebook. Index-only ranking then trusts the CDC-aware index, while exact re-rank reads candidate rows through the native merge-on-read reader so deleted CDC rows are not returned; a missing or incomplete CDC proof raises an explicit error;
- Execution budgets are tuned with `SET lakesoul_vector_batch.*`:

| Key | Default | Meaning |
|---|---|---|
| `lakesoul_vector_batch.query_window` | 1024 | Number of queries per local native window (1–1024); exact windows are reduced to fit `memory_bytes`, index-only defaults to 256, and distributed workers use a 256-query wire window |
| `lakesoul_vector_batch.parallelism` | 0 | CPU workers per window; 0 = process CPU limit |
| `lakesoul_vector_batch.io_concurrency` | 8 | Concurrent object/block reads (1–64) |
| `lakesoul_vector_batch.memory_bytes` | 134217728 | Instantaneous memory limit for one batch (1 B–128 MiB) |

### 2.7 Drop-index SQL function

```sql
SELECT lakesoul_drop_vector_index(
    'docs', 'default', 'embedding',
    false,   -- keep_declaration
    true,    -- purge_files
    0.0,     -- grace seconds
    true,    -- wait_for_cleanup
    false    -- dry_run
);
```

- Returns one row containing a JSON string (fields match the Python return value);
- Destructive calls require `LAKESOUL_ALLOW_INDEX_DDL=1`; when it is unset only `dry_run=true` is allowed, and the SQL entry point is still subject to the PostgreSQL connection's own permissions;
- This is a scalar DDL function, not `ALTER TABLE ... DROP VECTOR INDEX`.

## 3. pgwire compatibility

`lakesoul pg_endpoint` provides pgvector-style SQL; you can create tables, write data and build indexes through it.
The DDL part (`vector(n)`, `vector_index_columns`, `CREATE INDEX`, `ALTER TABLE`
declarations, `REINDEX TABLE` and deferred maintenance) is documented in
[Vector and text index DDL](../postgres/index-ddl.md). The query side supports the
`<->` / `<#>` / `<=>` distance operators, `'[...]'` string literals, `$1`
prepared parameters, `SET ivfflat.probes` / `SHOW ivfflat.probes`, and the
`lakesoul_vector_search*` functions and session settings mentioned above.

```python
import psycopg
from pgvector.psycopg import register_vector

conn = psycopg.connect("host=127.0.0.1 port=6543 user=lakesoul_test dbname=default")
register_vector(conn)

conn.execute("SET ivfflat.probes = 64")
rows = conn.execute(
    "SELECT id FROM docs ORDER BY embedding <-> '[0.1, 0.2, 0.3, 0.4]' LIMIT 10"
).fetchall()

# Inner product: pgwire's <#> returns the negative inner product, so ascending order means "largest inner product"
conn.execute("SELECT id FROM docs ORDER BY embedding <#> $1 LIMIT 10", (vec,))
conn.execute("SELECT vec <=> %s FROM docs WHERE id = 7", (unit_vec,))
```

- `ivfflat.probes` maps to the number of clusters probed per shard (the same option as `lakesoul_vector_search.nprobe`), **connection-local**, default 64, `0` is rejected;
- Settings such as `SET lakesoul_vector_search.rerank = 'exact'` take effect as well;
- pgwire supports table creation, writes and index DDL; see
  [Vector and text index DDL](../postgres/index-ddl.md) and the PostgreSQL compatibility matrix for the exact syntax and limits;
- Tables are resolved using the current database + `public` schema (e.g. `public.docs`); index pushdown requires the table to have a declared vector index.

## 4. Hybrid search and filtering

Structured filters and vector similarity run in the same plan: the ANN index supplies candidates, and the filter is evaluated during the scan/candidate phase:

```sql
SELECT id, title, embedding <-> $1 AS distance
FROM documents
WHERE tenant_id = 'acme' AND category = 'contract'
ORDER BY embedding <-> $1
LIMIT 10;
```

```python
result = table.search(query, top_k=10, filter="lang = 'zh'")
```

Candidate budget (per shard):

| Entry point / mode | No filter | With filter |
|---|---|---|
| SQL exact | `max(10 × k, 100)` | `max(10 × k, 100)` |
| SQL index-only | `2 × k` | `10 × k` |
| Python exact | `k` | `k` |
| Python index-only | `max(2 × k, k + 8)` | Same as the left column |

When the filter is highly selective, the candidate pool may not contain enough matching rows, so fewer than `k` results are returned. Options:

- increase `nprobe` (probe more clusters);
- let the filter prune partitions or hash buckets (partition columns, pushable predicates such as `<` / `>`);
- fall back to an exact scan for highly selective predicates (correct results, latency grows with the row count).

The engine never silently changes the query shape; use `EXPLAIN` to confirm whether the ANN path is used.

## 5. Multiple columns

Declare multiple vector columns, each of which gets its own index:

```python
vector_index=[
    {"column": "text_vec",  "dim": 768, "nlist": 256, "metric": "L2"},
    {"column": "image_vec", "dim": 512, "nlist": 128, "metric": "L2"},
]
```

```sql
OPTIONS (
  'vector_index_columns'
    '[{"column":"text_vec","dim":768,"nlist":256,"metric":"L2"},
      {"column":"image_vec","dim":512,"nlist":128,"metric":"L2"}]'
)
```

At query time each column performs ANN independently, the candidates are **intersected**, and then ranked by weighted distance:

- exact mode: an upper-level `Sort` computes the weighted exact distance for the candidate rows;
- index mode: the reader computes the weighted index distance, **L2 only**;
- All columns must use the same metric; multiple columns are also constrained by the SQL `ORDER BY ... LIMIT k` shape.

Python multi-column search uses Daft's `multi_vector_search` or the low-level `vector_search_requests`:

```json
[
  {"column":"text_vec","query":"0.1,0.2","top_k":100,"weight":0.7},
  {"column":"image_vec","query":"0.3,0.4","top_k":100,"weight":0.3}
]
```

## 6. Partitions and hash buckets

The identity of an index shard is `(partition_desc, hash_bucket_id)`:

- every range partition and every hash bucket has its own IVF centroids and RaBitQ encoding;
- files from different partitions are never merged into the same shard;
- every partition of a partitioned table has its own index, which can be built/rebuilt/dropped per partition;
- `hash_bucket_num` (SQL: `hashBucketNum`) determines the number of buckets: large tables usually use 4–16, small tables 1–2; buckets can be built and probed in parallel;
- queries prune by partition + locate buckets, load/probe only the relevant shards, and finally merge the global top-k across buckets.

Index directory:

```text
{table_path}/_vector_index/{column}/{partition}/{bucket}/
```

## 7. Supported types and limits

### 7.1 Types and parameters

| Item | Supported range |
|---|---|
| Primary key | A primary key is required; index keys are the Arrow-Row encoding of the primary-key column(s) (single or composite); the native batch path requires a single `Int64` named `id` |
| Vector column | The Python SDK requires `FixedSizeList<Float32>`; the Rust/DataFusion read path also accepts `List` / `LargeList` floating-point arrays and some paths for `Float16` / `Float64`; exact block decoding supports fixed-size vector columns only, variable-length/complex types fall back to the reader |
| `dim` | Must match the `FixedSizeList` length |
| `metric` | `L2`, `IP` (`INNERPRODUCT`); cosine does not use the index |
| `sample_per_centroid` | `1`–`4096`, default `64`; k-means training vectors per IVF centroid; effective sample `min(shard_rows, nlist × sample_per_centroid)`; every shard row is still indexed |
| `total_bits` | `1`–`9` |
| Index mode | exact (exact rerank of candidates) and index-only (quantized distance, L2 only) |

### 7.2 Limits

- **Not a general-purpose vector database**: no cross-table global ANN, no GPU search, no 100% recall guarantee;
- **Restricted SQL shapes**: only patterns such as `ORDER BY <distance> LIMIT k` are recognized; `cosine_distance`, no `LIMIT`, or an unavailable index fall back to an exact scan;
- **Asynchronous index build**: a write returns as soon as the commit succeeds; before the build completes, queries run an exact scan over the uncovered files — correct results, but slower;
- **Pinned snapshots/time travel** do not use the index (the index describes the latest files) and go through an exact scan;
- **Dropping the index** does not affect data correctness; it only makes queries slower; `drop_table` only cascades the index control plane and does not delete object files;
- **Multi-node visibility** is affected by `LAKESOUL_METADATA_TTL_MS` and the local snapshot cache (see [Configuration](configuration.md));
- Vector columns with variable-length/complex types fall back to the reader on the exact path.

### 7.3 Common errors

| Error / symptom | Cause | Fix |
|---|---|---|
| `a vector index requires an id column` | No primary key | Specify `primary_keys` / `PRIMARY KEY` when creating the table |
| `vector index column '...' not found` | Column name misspelled | Check the schema |
| `dim ... does not match schema FixedSizeList size` | `dim` and column length differ | Fix `dim` |
| `total_bits must be between 1 and 9` | Another bit width was passed | Change it to 1–9 |
| `vector column ... must hold Float32` | Python SDK type restriction | Use `Float32` or switch to the Rust path |
| `query vector dimension mismatch` | Wrong query-vector length | Check the query length |
| `vector index at '...' was not resolved by the caller` | Index not built/not resolved | Build the index first, or check the shard prefix |
| `no vector_index_columns property` | The table declared no index, or the declaration was removed on drop | Re-declare + rebuild |
| `EXPLAIN` has no `LakeSoulVectorSearchExec` | Not pushed down | Check the SQL shape, index declaration, metric and primary key |
| Fewer results than `top_k` | Not enough candidates after filtering, or insufficient ANN recall | Increase `nprobe` / overfetch / relax the filter |

## 8. Read leases and tombstone lifecycle

The index control plane is a few separate tables in PostgreSQL: `index_shard` (unique `(kind, index_prefix)`), `index_commit` (with a mutation chain), `index_lease`, `index_read_lease` (read lease), `index_drop` (drop tombstone).

**Read leases**

- The reader lease of an interactive single query defaults to a TTL of 300 seconds and can be overridden with `LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS`;
- Native batch / pinned-snapshot reads use a separate `index_read_lease`: TTL 120 seconds, renewed every 30 seconds; a failed renewal cancels the batch — it is not allowed to keep producing output after losing protection;
- A running native batch request pins the index commit and the raw data files with the read lease; **a logical drop does not cascade-delete these leases**.

**Drop and tombstone**

- `drop_vector_index` deletes derived indexes only: it does not touch Parquet/Vortex data files, partitions, schema, data commits, CDC tombstones or snapshots;
- By default the declaration is removed from `vector_index_columns`; with `keep_declaration=True` the declaration is kept but `vector_index_available` is set to `false`, the planner automatically falls back to a plain scan, and `rebuild` / `declare` set it back to `true`;
- Every drop / re-declare increments the table property `vector_index_epoch`; this process's metadata cache, snapshot cache (key includes the epoch), L1 index cache and lazy shard cache are all invalidated; other nodes see the new epoch after their next table_info refresh;
- The `index_drop` tombstone stops old writers from rebuilding the index: `ensure_shard` returns `IndexDropped` when it sees the tombstone, and `commit_vector_build` becomes a no-op; data writes do not fail because of an index drop;
- With `purge_files=True`, cleanup registers every object of the dropped prefix (segments, pack objects, `_builds` staging, mutation/selector sidecars) in `vector_gc_object_registry` as a retired tombstone before the sweep and acknowledges it (`deleted_at`) after the sweep; live registry rows of the deleted commits are retired in the same transaction, so no live row survives the drop. `gc_dropped_vector_index_objects()` performs the same register-and-acknowledge phases on its retry path;
- Database fences: while the `index_drop` tombstone exists, the `index_commit` trigger rejects any vector publication into the prefix, even a name the registry has never seen; after a declaration-preserving drop or a re-declare clears the prefix tombstone, publication references to retired segment/pack object names stay rejected — packed byte-range references are normalized to their object name first — while fresh names publish normally. Drop cleanup requires the provisioned registry (4.1 migration / `meta_init.sql`); without it, cleanup fails closed instead of deleting unregistered objects;
- With `purge_files=True`, physical cleanup waits for `grace_seconds` and for active read leases to be released; with `wait_for_cleanup=False` the control plane is deleted immediately, `cleanup="deferred"` and `drop_id` are returned, and a background task continues cleaning objects; the state survives process exit and GC can be called again;
- Explicit rebuild and physical cleanup coordinate through the same prefix lock; if cleanup finds the original drop has been superseded by a rebuild, it refuses to delete the new objects;
- State machine: `tombstoned → control_plane_deleted → objects_pending → tombstone_retained / completed` (failure is `objects_failed`, retryable by GC);
- `gc_dropped_vector_index_objects()` registers and acknowledges every object it sweeps and keeps the tombstone; it can be run repeatedly and is idempotent;
- `drop_table` cascades the cleanup of the index control plane (`index_shard / index_commit / index_lease / index_drop`) and, in the same metadata transaction, retires and acknowledges every GC-registry-tracked vector object under the table path through owner-owned `SECURITY DEFINER` delete triggers on `table_info` / `partition_info` (so tenant DDL needs no registry privileges); object files themselves remain owned by the table-directory cleanup (the same lifecycle as data files), so DROP TABLE performs no object-store I/O;

**Index file GC**

Vector object reclamation is registry-backed only: the publication trigger records every referenced object name, and the unified worker's automatic GC retires old-generation objects, waits for pins/leases and grace, deletes them and acknowledges the tombstones; explicit `DROP VECTOR INDEX` cleanup registers its own removals as described above. Content-addressed selector GC (`_selectors/*.bin`) and the rollback of unpublished `_builds/...` outputs also register every object they remove as a retired+deleted tombstone, and defer the deletion if the registry is not provisioned. Table/partition drops retire and acknowledge every registry row under the removed path in the same metadata transaction through owner-owned `SECURITY DEFINER` delete triggers on `table_info` / `partition_info`, so tenant DDL works while the registry stays owner-only. Legacy/direct vector GC entry points are disabled and return an explicit error — see [Upsert and compaction](upsert-compaction.md) 7 for the lifecycle and operational recipe.

## 9. Rust API (brief)

```rust
use lakesoul_datafusion::vector_index::{
    DropVectorIndexOptions, drop_vector_index,
};

let report = drop_vector_index(
    &client, "docs", "default", &object_store_options,
    DropVectorIndexOptions {
        columns: Some(vec!["embedding".into()]),
        keep_declaration: false,
        purge_files: true,
        grace: std::time::Duration::from_secs(300),
        wait_for_cleanup: true,
        ..Default::default()
    },
).await?;
```

Table-level wrapper: `lakesoul_datafusion::lakesoul_table::LakeSoulTable` provides `rebuild_vector_index()` / `drop_vector_index(options)` / `gc_dropped_vector_index_objects()`. Periodic object reclamation runs automatically in `lakesoul index_maintenance` (the legacy `gc_vector_index` API and `table.gc_vector_index_objects()` are disabled and return an explicit error).

Crate responsibilities:

- `lakesoul-vector`: IVF / RaBitQ, segments, mutations, commits;
- `lakesoul-io`: shard builder, search, cache, pk locator;
- `lakesoul-metadata`: index catalog, leases, GC.
