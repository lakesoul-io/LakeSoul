# LakeSoul 4.0 Technical Deep Dive: Vector Search

**Put the vector index back in the table: usage, key design choices, and benchmark results.**

LakeSoul 4.0 is a new-generation lakehouse engine compatible with the PostgreSQL ecosystem. It brings data ingestion, incremental SQL, vector and full-text search, SQL execution, and permission management into one engine. See [Agents Need Their Own Lakehouse, Not a More Complex Data Stack](/blog/2026/11/23/lakesoul-4.0-agent-lakehouse) for the overall architecture and positioning; this post focuses on vector search.

Vector search is exposed through the PostgreSQL protocol and is fully compatible with pgvector clients, the `vector(n)` type, common distance operators, and SQL syntax.

In AI applications, vector search is usually run as a separate service: row data stays in the lakehouse, vectors are copied into a vector database, and applications talk to both systems. In production, teams quickly run into keeping data changes and the index consistent, sharing one permission and version model, joining structured data across systems, and the cost of large-scale vector workloads.

LakeSoul takes a different route: instead of moving vectors into a second system, the vector index is a derived object of the table, built directly on the lakehouse table. A vector column is an ordinary table column. The index stores only primary keys, centroids, quantized codes, and a small amount of metadata. A query first recalls candidate primary keys from the index, then reads rows through the lakehouse table's snapshot, filter, and merge-on-read semantics. The index can be built asynchronously, fall behind, be rebuilt, or be dropped without changing data semantics.

<!-- truncate -->

## 1. Usage: create, write, and query

Vector search is exposed through the PostgreSQL protocol: table creation, writes, index DDL, and queries can all run over pgwire. Create a table with a vector column and declare the index in `vector_index_columns`:

```sql
CREATE TABLE documents (
  id        bigint primary key,
  title     text,
  tenant_id text,
  category  text,
  embedding vector(768)
) WITH (
  vector_index_columns = '[{"column":"embedding","dim":768,"nlist":256,"total_bits":7,"metric":"L2"}]'
);
```

`vector(n)` is stored as a fixed-size `Float32` list. `vector_index_columns` is a JSON array, so a table can declare multiple vector columns. `metric` supports `L2` and `IP`; normalize vectors before using `IP` for cosine. `nlist` defaults to 256 and `total_bits` defaults to 7, supporting 1–9.

Write data:

```sql
INSERT INTO documents (id, title, tenant_id, category, embedding)
SELECT id, title, tenant_id, category, embedding
FROM staging_documents;
```

Writes commit data only; a background process maintains the index incrementally. Newly written rows remain queryable before the index catches up. Existing tables can also add or rebuild indexes with SQL DDL:

```sql
CREATE INDEX documents_embedding_idx ON documents USING hnsw (embedding);

REINDEX TABLE documents;

SELECT lakesoul_rebuild_index('documents', 'vector');
SELECT lakesoul_drop_vector_index(
  'documents', 'default', 'embedding',
  false, true, 0.0, true, false
);
```

`USING hnsw` and `USING ivfflat` are both normalized to LakeSoul's single IVF + RaBitQ implementation. `REINDEX TABLE` / `lakesoul_rebuild_index` rebuild the index; `lakesoul_drop_vector_index` drops only the derived index, leaving data files and snapshots in place.

Queries use pgvector-style SQL:

```sql
SET ivfflat.probes = 64;
SET lakesoul_vector_search.rerank = 'exact';

SELECT id, title, embedding <-> $1 AS distance
FROM documents
WHERE tenant_id = 'acme' AND category = 'contract'
ORDER BY embedding <-> $1
LIMIT 10;
```

On pgwire, `<->` is L2 distance and `<#>` is negative inner product. The vector index supports L2 and IP; `<=>` cosine runs only on the exact computation path. To use the index for cosine search, normalize vectors at write time and query with `<#>` instead. DataFusion SQL offers `array_distance` and `inner_product`; batch queries are available through the `lakesoul_vector_search_batch` / `lakesoul_vector_search_batch_from_table` SQL functions. All entry points converge on the same read path: resolve shards, check the index coverage, recall candidate primary keys, deduplicate by key, read rows, and apply merge-on-read. They return results under the same table snapshot, filters, and permission boundary.

`nprobe` controls how many clusters each shard probes and is the main recall/latency knob. The default `rerank = 'index'` uses quantized distance directly; use `rerank = 'exact'` when higher distance precision is needed, re-ranking candidates by the stored vectors.

## 2. Key design: how the index coexists with the table

### 2.1 A table-resident index that stores candidate keys

A lakehouse table has a full data lifecycle: immutable data files, snapshot-bound commits, merge-on-read updates, CDC delete markers, catalog permissions, and partition/hash-bucket pruning. LakeSoul puts the vector index into the same lifecycle. Data files (Parquet / Vortex) and files under `_vector_index/` live in the same table directory on object storage; index commits, leases, and reclamation state live in PostgreSQL.

The index stores encoded primary keys and quantized vector codes, not row numbers. Primary-key identity is stable across files, so single-column and composite primary keys both work. The index records the primary-key layout; if the table's primary-key structure changes and the index no longer matches the current schema, queries fall back to an exact scan instead of returning wrong results.

The index only finds "which primary keys may be candidates." Row reading locates the data file by primary key, then hands it to merge-on-read to resolve multiple versions of the same key. CDC delete markers, partition filters, and permissions remain table semantics. Python, DataFusion SQL, pgwire, and native batch all share the same table and the same semantics.

A vector index is sharded by `(partition, hash bucket)`, matching LakeSoul's write bucketing. Each shard has independent IVF centroids, an index version, and a reclamation boundary. Writes produce files per bucket, index builds run in parallel per shard, and a reader only handles the shards it needs.

### 2.2 Index structure: IVF + RaBitQ and streaming builds

Each shard trains `nlist` IVF centroids (default 256), and a query probes the nearest `nprobe` clusters (default 64). Vectors in a cluster are rotated (FhtKac by default) and encoded in three parts:

- a 1-bit coarse code used by FastScan for batch distance estimates, packed 32 vectors at a time for SIMD;
- extended codes providing `total_bits - 1` extra bits per dimension (default `total_bits = 7`, supporting 1–9), read only for candidates that pass initial pruning;
- per-vector correction factors that turn quantized codes into a more reliable distance estimate.

`index-only` ranking uses quantized distance directly and never reads the original vector column. `exact` mode rereads original vectors for candidate primary keys and re-ranks them. The raw vectors always stay in the data files; the index stores only primary keys, centroids, codes, and a small amount of metadata.

An index segment uses a split layout: the core region holds cluster metadata, centroids, primary keys, 1-bit coarse codes, and correction factors; the extended region stores extended codes at a fixed stride plus checksums. A query loads only probed clusters. When a single-segment cluster hits the local disk cache, FastScan coarse codes, keys, scalar columns, and candidate extended codes are read directly from the local file's mmap. Multi-segment clusters or cache misses decode the cluster as a whole, so correctness does not depend on the cache state.

Index builds stream data in two passes. Pass one reads data as a stream and performs reservoir sampling capped at `nlist × sample_per_centroid` (default 64 samples per centroid). Pass two streams again, rotates vectors, assigns them to the nearest centroid with blocked GEMM, quantizes them, and writes index segments. Blocked computation avoids materializing an `n × nlist` distance matrix, and sampling decouples k-means training size from shard row count; pass two still quantizes every vector. Builds are reproducible with a fixed seed, and shards build in parallel.

### 2.3 Commit data first, catch up the index later

If writes had to wait for index updates, write latency would be affected by indexing, merges, and retraining, and an index failure could affect writes. LakeSoul's write path commits data only; a background process catches up the index.

When an index is published, PostgreSQL records which data snapshot it is based on, which files it covers, partition versions, and table structure information. Before using the index, a query checks whether the table declares a vector index and the index is available, whether this coverage record matches the current data snapshot, and whether the index version matches the current table state. If any check fails, the query falls back to an exact scan.

When the index is usable but data has advanced and the index has not covered new files yet, the query combines two paths:

```text
covered files: recall candidate primary keys from the index
uncovered files: compute exact distances on current data

merge candidates → deduplicate by primary key → apply delete and update markers → apply filters → global top-k
```

Index lag therefore never drops newly written rows or breaks delete and filter semantics; the cost is reading some extra data files. Index lag is a normal state, not a failure.

Index publication and reclamation also use an atomic commit protocol. Index segments are written to a temporary directory first, then the index version and the coverage record are committed in one PostgreSQL transaction with a version check; on conflict, the process re-resolves and retries. Queries pin an index by commit version and take a read lease, so new commits do not affect in-flight queries. Reclaiming an old index waits for read leases to release and for a grace period. Rebuilds and drops update the version and fence old publishers so a stale process cannot write back an index that was already removed.

### 2.4 Incremental maintenance: append changes and rebuild by ratio

Rewriting the whole index on every upsert or delete is too expensive. LakeSoul maintains the index by appending: published index segments stay unchanged, new and updated vectors go into new incremental segments, and deletes only record the primary key and version. A query keeps the latest copy of each primary key by key and version, then uses delete records to filter out deleted rows and old versions superseded by updates.

When a cluster accumulates enough incremental segments, the background process merges them into one segment within budget. The merge does not reread data files, retrain centroids, or produce a new index generation; it replaces only the segments of merged clusters and leaves other clusters unchanged, with atomic publication.

Whether a full rebuild is needed is decided by the change ratio. The background process records primary keys changed since the last rebuild, and that record is not cleared by local merges. When "changed primary keys / live primary keys" exceeds the threshold (default 0.1), it rereads active data files, retrains centroids, publishes a new index generation, and clears the change record. Maintenance cost follows the change ratio, not the absolute table size.

Old and new index generations switch in one atomic commit. New queries use the new index version; queries already pinned to the old version keep reading the old index under a read lease. The old index is reclaimed only after it has been replaced for longer than the grace period and the last read lease is released.

### 2.5 Read cache: memory, local disk, and object storage

A vector query reads a fair amount of index data, so the bottleneck is usually how much is read, how fast, and whether it is read again, not distance computation itself. LakeSoul uses a three-tier cache:

- **Memory cache** stores query metadata for probed clusters and the resolution result for the current data/index version. When a single-segment cluster hits the local disk cache, coarse index codes, keys, scalar columns, and candidate extended codes are read on demand from the local file's mmap instead of being copied into the memory cache.
- **Local disk cache** lives under `LAKESOUL_CACHE_PATH` and is divided into an index segment cache, a decoded-block cache for `exact` reranking, and an ordinary data page cache, each with its own capacity budget. Index segments are immutable; on a miss, they are fetched from object storage, verified, and written locally.
- **Object storage** holds `_vector_index/` and data files as the source of truth; correctness does not depend on the cache.

The cache stores only published, immutable data and resolution results, never mutable state. Row visibility, delete status, and filter results are always determined by commit metadata in PostgreSQL and the table snapshot. Cache misses, eviction, process restarts, or switching object storage only add read and decode cost and do not change query results.

## 3. Benchmark: LakeSoul vs. pgvector and FAISS IVFPQ

The benchmark uses four datasets: SIFT-128 (1.0M × 128, L2), GIST-960 (1.0M × 960, L2), GloVe-200 (1.18M × 200, IP, normalized), and Deep-96 (9.99M × 96, IP, normalized). The host has 16 vCPU, about 60 GiB memory, no swap, and is shared. LakeSoul vector index, pgvector IVFFlat, pgvector HNSW, and FAISS IVFPQ are all built with 4-way parallelism and queried with 16-way concurrency, matched at similar recall@100.

| Metric | LakeSoul vector index | Comparison |
| --- | --- | --- |
| Build time | 2.4–49.5 s | 3.2–8.1× faster than the fastest baseline (FAISS IVFPQ or pgvector IVFFlat), 46.8–100.9× faster than pgvector HNSW |
| Index size | 151.7–1503.8 MiB | Same order as FAISS IVFPQ (0.93–1.52×), 2.6–4.6× smaller than pgvector IVFFlat, 4.4–9.0× smaller than HNSW |
| Query QPS | SIFT 2,290 / GIST 1,358 / GloVe 998 / Deep 873 | 1.2–37.2× FAISS IVFPQ, 6.0–41.5× pgvector IVFFlat, 1.0–5.6× pgvector HNSW |
| P99 latency | 0.55–2.41 ms | Lowest on 3 of 4 datasets; on Deep, FAISS IVFPQ is 1.60 ms vs. LakeSoul's 2.41 ms |

![LakeSoul vector index build time comparison](lakesoul-vector-build-time.png)

![LakeSoul vector index query QPS comparison](lakesoul-vector-qps.png)

The result is not only about the IVF + RaBitQ quantization kernel. Segment format, sharding, streaming builds, index coverage records, atomic commits, and the object-storage cache all determine whether the index can run inside a lakehouse over time. Writes do not wait for the index, queries use the index only for covered files, lagging or missing indexes fall back to exact paths, and old queries can keep reading the previous generation during a rebuild.

## 4. Use cases and boundaries

A table-resident vector index fits scenarios where data is already in the lakehouse and search needs to follow the table's updates, versions, permissions, and SQL semantics:

- **Enterprise knowledge base / RAG:** documents, chunks, embeddings, tenants, ACLs, and document versions live in one table; tenant, category, and time filters combine with vector top-k in one SQL query.
- **Agent memory / multi-tenant knowledge base:** writes commit data only and maintenance builds the index in the background; queries use the current table snapshot, so index lag never hides new memories.
- **Recommendation and semantic search:** embedding generation, feature computation, and online recall reuse the same table, with batch evaluation and online queries sharing semantics.
- **Multimodal / embodied data:** vectors for images, video, and trajectories live alongside structured metadata and text, sharing snapshots and permissions across batch and online queries.
- **Data platform semantic search:** embeddings for tables, columns, documents, and logs share the catalog, permissions, and versions; asset changes follow table updates without a second directory or search system.

Further reading:

- [Vector search quick start](https://lakesoul-io.github.io/docs/engine/vector-search/quickstart)
- [API reference](https://lakesoul-io.github.io/docs/engine/vector-search/api)
- [Architecture and caching](https://lakesoul-io.github.io/docs/engine/vector-search/architecture)
- [Benchmarks](https://lakesoul-io.github.io/docs/engine/vector-search/benchmarks)
- [Upsert and compaction](https://lakesoul-io.github.io/docs/engine/vector-search/upsert-compaction)
