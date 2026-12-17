---
description: "LakeSoul VectorTable: table-native vector search, from CoverProof and VectorLSM to a four-method benchmark against pgvector IVFFlat/HNSW and FAISS IVFPQ."
---

# LakeSoul VectorTable: Vector Search as a Table-Native Index

**LakeSoul VectorTable: the vector index is a derived object of the table, not a second database.**

In AI applications, vector search is often treated as an independent service: the source data stays in the lakehouse, the vectors are copied into a vector database, and the application talks to two systems. RAG, agent memory, semantic search and recommendation all work this way, but production quickly raises harder questions: when does a new write become visible, how do upserts and deletes stay consistent with retrieval, are permissions and versions the same across both systems, and how does cross-system filtering actually execute?

LakeSoul takes a different route: **instead of moving vectors into a second system, it makes the vector index a derived object of the table.** We call this architecture **LakeSoul VectorTable**. The vector column is a table column; the index stores no full rows or payloads, only primary keys, centroids, quantized codes and a little metadata. A query first recalls candidate primary keys from the index, then reads rows through the lakehouse table's snapshot, filtering and merge-on-read semantics. The index can be built asynchronously, lag behind, be rebuilt or even dropped — none of this changes data semantics.

<!-- truncate -->

## 1. Table-native index: why vector search should belong to the table

A lakehouse table already has a mature lifecycle: data files are immutable, commits bind to a snapshot, updates are merged through merge-on-read, deletes use tombstones and CDC, permissions are attached to the catalog, and queries prune by partitions and hash buckets. If vectors are copied into a second system, these semantics are split in two.

VectorTable puts vector search back into this lifecycle. Data files (Parquet / Vortex) and vector index segments live in the table directory in object storage; commits, coverage proofs (CoverProof), leases and reclamation state live in PostgreSQL. The index only recalls candidate primary keys; row content, filtering, delete visibility and snapshot semantics are still decided by the lakehouse table.

![LakeSoul VectorTable architecture: one table, one execution path, control plane and object storage](./img/lakesoul-vector-search-01-architecture.svg)

*Figure 1: System layers of LakeSoul VectorTable. Queries enter the LakeSoul query engine from the access layer; the DataFusion planner pushes down top-k, the vector search executor uses lakesoul-vector and LakeSoulReader, and VectorCache serves the read path. PostgreSQL stores the control plane; object storage stores table data and `_vector_index/`; lakesoul-io workers build and maintain indexes asynchronously.*

### Primary-key identity: an index that spans data files

The index stores not a row number, but the Arrow-Row encoding of the primary-key column, plus the quantized vector code. This has two direct consequences:

- Primary-key identity is stable across files. Data files are immutable; an upsert only appends a new version. The index can find "which rows are candidates" by primary key without depending on a physical row number.
- Single-column and composite primary keys are supported. The index header records a primary-key layout fingerprint (`key_kind`). If the table's primary-key layout changes and the index can no longer match the current schema, queries fall back to exact scans instead of guessing.

When returning rows, the reader locates them in data files by primary key and lets merge-on-read resolve multiple versions of the same key. The vector index answers "which rows are candidates"; it does not redefine "what a row is".

### Unified semantics: multiple entry points, one table

Python `search` / `search_batch`, DataFusion SQL `array_distance` / `inner_product`, and the PostgreSQL-compatible entry points `<->` / `<#>` all land on LakeSoul's read path: resolve shards, check index coverage proofs, generate candidates, deduplicate by primary key, read rows and merge. Entry points may differ, but the current table snapshot, WHERE filters, merge-on-read and permission boundary must be the same.

The index is also a derived object that can be dropped and rebuilt. The write path does not depend on the index: after data commits, newly started queries can see the new rows; maintenance builds the index afterwards. An index build failure does not roll back data, nor does it block the next write.

## 2. Performance comparison: LakeSoul, pgvector and FAISS IVFPQ

This section compares LakeSoul VectorTable, pgvector IVFFlat, pgvector HNSW and FAISS IVFPQ on four datasets. All four use **four-way build parallelism and 16-way query concurrency**, and are compared at **matched recall@100**.

> **Bottom line.** At matched recall (0.95+), LakeSoul builds **3.2–8.1× faster than the fastest baseline** and **46.8–100.9× faster than HNSW**; its QPS is **1.2–37.2× that of FAISS IVFPQ**, **6.0–41.5× that of pgvector IVFFlat**, and **1.0–5.6× that of HNSW**; its P99 is lowest on 3 of 4 datasets, with FAISS lower on Deep. Its index is on par with FAISS IVFPQ and **2.6–4.6× smaller than pgvector IVFFlat**.

### Benchmark setup and thread counts

- **Hardware and data**: a shared 16-vCPU host with about 60 GiB of RAM and no swap; one dataset at a time. Datasets are SIFT-128 (1.0M × 128, L2), GIST-960 (1.0M × 960, L2), GloVe-200 (1.18M × 200, inner product, normalized) and Deep-96 (9.99M × 96, inner product, normalized).
- **Build**: four-way parallelism for every method — LakeSoul uses four hash buckets; pgvector IVFFlat/HNSW use four parallel workers and `maintenance_work_mem=8GB`; FAISS uses four OpenMP threads.
- **Query**: 16-way concurrency for every method — LakeSoul uses `batch_search(parallelism=16)`; pgvector/HNSW use 16 concurrent connections; FAISS uses one batch call `index.search(test_matrix, 100)` in a single process, with 16 OpenMP threads inside the call. FAISS QPS is the full-batch wall time; its P50/P90/P99 come from separate 100-query chunk calls after timing, normalized by `chunk wall / queries in chunk` — the same batch scope as LakeSoul. FAISS uses a high-`m` configuration (SIFT 128, GIST 960, GloVe 200, Deep 96; `nbits=8`) so that its recall and index size are comparable to LakeSoul's.
- **Statistics**: the same query batches (10,000 for SIFT/GloVe/Deep, 1,000 for GIST), `top_k=100`, first query included; points are chosen at matched recall@100; we report build time, index size, QPS and P99 latency.

### Build time and index size

![Build time across four datasets and four methods; LakeSoul is the shortest bar in every panel](./img/lakesoul-bench-01-build-time.svg)

*Figure 2: Build time, four build workers, one dataset at a time; log scale. LakeSoul builds 3.2–8.1× faster than the fastest baseline (FAISS IVFPQ or pgvector IVFFlat) and 46.8–100.9× faster than pgvector HNSW.*

![Index size across four datasets and four methods; LakeSoul is close to FAISS](./img/lakesoul-bench-02-index-size.svg)

*Figure 3: Index size after build; log scale. LakeSoul's index is 0.93–1.52× FAISS IVFPQ (smaller only on GIST), 2.6–4.6× smaller than pgvector IVFFlat, and 4.4–9.0× smaller than HNSW.*

LakeSoul has the shortest build time on all four datasets — **2.4–49.5 s**, 3.2–8.1× faster than the fastest baseline and 46.8–100.9× faster than HNSW. Its index is **151.7–1503.8 MiB**, on par with FAISS's high-`m` configuration and far below pgvector's float32 index; FAISS is slightly smaller on SIFT/GloVe/Deep because high `m` approaches per-dimension scalar quantization, while lower `m` costs recall.

### Query QPS and P99 latency

![Query QPS at matched recall across four datasets and four methods; LakeSoul has the longest bar in every panel](./img/lakesoul-bench-03-query-qps.svg)

*Figure 4: Query QPS at matched recall, 16-way query concurrency. LakeSoul delivers 1.2–37.2× the QPS of FAISS IVFPQ, 6.0–41.5× that of pgvector IVFFlat and 1.0–5.6× that of HNSW; HNSW recall on GIST/GloVe is 0.919/0.903 at its best tested `ef_search`.*

LakeSoul reaches **2,290 / 1,358 / 998 / 873 QPS**. pgvector HNSW is closest on SIFT (2,221), FAISS is closest on Deep (730), and all baselines fall clearly behind on GIST and GloVe.

![P99 latency across four datasets and four methods; LakeSoul is lowest on three panels and FAISS is slightly lower on Deep](./img/lakesoul-bench-04-p99-latency.svg)

*Figure 5: P99 latency under 16-way query concurrency; log scale. LakeSoul and FAISS are batch chunk-normalized; pgvector/HNSW are per-query. LakeSoul is lowest on 3 of 4 datasets; FAISS is lower on Deep (1.60 vs 2.41 ms).*

LakeSoul's P99 is **0.55–2.41 ms**, lowest on 3 of 4 datasets; on Deep, FAISS's batch chunk-normalized P99 is **1.60 ms**, slightly below LakeSoul's 2.41 ms. pgvector/HNSW per-query P99 is 16.9–665.8 ms. LakeSoul and FAISS are batch chunk-normalized while pgvector/HNSW are per-query — these are not the same statistic, as the figure caption notes.

### Takeaways

- **Build**: with four-way builds, LakeSoul is 3.2–8.1× faster than the fastest baseline and 46.8–100.9× faster than HNSW; its index is on par with FAISS and 2.6–4.6× smaller than pgvector IVFFlat.
- **Query**: at matched recall, LakeSoul's QPS is 1.2–37.2× FAISS, 6.0–41.5× pgvector IVFFlat and 1.0–5.6× HNSW; P99 is 0.55–2.41 ms and lowest on 3 of 4 datasets; pgvector/HNSW per-query P99 is 16.9–665.8 ms, while FAISS's batch P99 is 1.60 ms on Deep.

## 3. System boundaries: LakeSoul VectorTable and vector databases

### Data ownership: two systems, or one table

Let's make the boundary clear first: **a vector database is a standalone system built around vector search; LakeSoul VectorTable is an indexing capability on a lakehouse table.** A typical standalone vector database has its own storage, indexing, transactions, permissions, APIs, and scaling boundaries, which lets it focus on online vector serving. The trade-off is that when the business data already lives in the lakehouse, teams need to maintain a second copy of the data and keep updates, filters, and permissions aligned across the two systems.

| Dimension | Typical standalone vector database | LakeSoul VectorTable |
| --- | --- | --- |
| Data ownership | Vectors and payload are stored a second time and kept consistent with the lakehouse through ETL, dual writes, or sync jobs | Row data and raw vectors stay in the data files; the index stores only primary keys, centroids, quantization codes, and a small amount of metadata, and can be rebuilt at any time |
| Update semantics | The vector database maintains its own upsert / delete and consistency model | Writes commit only data; the index is built asynchronously to catch up; queries compute exact scores for uncovered files |
| Query boundary | Vector APIs plus scalar filtering; cross-table joins and lakehouse data are usually joined in the application layer | Filters and vector top-k are combined inside the SQL / DataFusion plan |
| Versioning and snapshots | Independent vector versions and snapshots | Queries bind to a table snapshot; index commits bind to a CoverProof; pinned snapshots use an exact scan |
| Governance and operations | Separate accounts, permissions, monitoring, backups, and scaling | Shares the catalog, RBAC, and object storage; index publication and reclamation are part of the table's metadata protocol |
| Where it fits | An independent online service centered on vector search | Data is already in the lakehouse, and search must follow updates, versions, permissions, and SQL semantics |

Vector databases differ in their capabilities, and many products also support scalar filtering, hybrid search, and multi-tenancy. The comparison here is not a feature checklist for any particular product, but a matter of system boundaries: who owns the data, where transactions and versions are defined, and where query semantics are closed. In other words, the real difference lies not only in search speed, but in who maintains the data, how updates become visible, and who guarantees consistency.

### Lakehouse integration: five structural advantages

Putting the vector index back into the table is not simply "adding vector database features"; it brings several structural benefits:

1. **One copy of data, one source of truth.** Rows, scalars, and raw vectors all stay in the table; the index is a rebuildable compressed representation. There is no second payload to dual-write, and no separate, continuously synchronized full copy of the data.
2. **Updates and search no longer fight each other.** Once new data is committed, it is immediately visible in the new table snapshot; a lagging index affects only the read path and its cost, not row visibility or filter semantics, and distance accuracy is determined by the rerank mode. Upserts, deletes, CDC tombstones, and merge-on-read are still handled by the lakehouse table; the index only generates candidates on top of those semantics.
3. **Queries can truly use the table's semantics.** Structured filters and vector recall can be expressed in the same query, without pulling search results back to the application to apply business conditions and then query the lakehouse again.
4. **Governance follows the table.** The catalog, permissions, and workspace boundaries do not need to be synchronized to another system; publication of index metadata is still subject to table-level permissions, so tenants can query, but cannot publish indexes at will.
5. **Storage-compute separation and elasticity.** Both data and index segments live in object storage, and compute processes can scale independently; the index is sharded by `(partition, hash bucket)`, so construction, probing, and reclamation can all be parallelized around shards. The same table can still be read and written by Spark, Flink, Presto, and Python jobs; the vector index is an additional derived object and does not change the data file layout.

![Architecture comparison between a standalone vector database and LakeSoul VectorTable](./img/lakesoul-vector-search-02-vectordb-vs-vectortable.svg)

*Figure 6: Two routes. (a) A standalone vector database puts the index and row attributes in a second system, requiring ETL / dual writes / sync; (b) VectorTable keeps rows and indexes in the same table directory, and queries land within the same snapshot, filter, and permission boundary.*

This does not deny the value of standalone vector databases. If the data is not in the lakehouse, if all you need is an independent online vector search service, or if you want a dedicated service boundary for vector workloads, a dedicated vector database remains a natural choice. VectorTable answers a different kind of question: **when the data is already in the lakehouse, can search stay inside the table?**

## 4. Index form: approximate search designed for object storage

The index kernel of `lakesoul-vector` is IVF + RaBitQ. LakeSoul maintains this pipeline in its own repository and, on top of it, implements the sharding, streaming construction, segment format, caching, commit, and maintenance protocols required by lakehouse scenarios. It is not a wrapper around a third-party vector database: from the index kernel and segment format to the PostgreSQL control plane and query pushdown, the implementation forms a closed loop within the LakeSoul repository. The quantization kernel uses IVF + RaBitQ; in engineering terms, what really determines whether this index can run in a lakehouse over the long term are the structures described below.

### Shard alignment: the index scales together with writes

A vector column is split into shards by `(partition, hash bucket)`:

```text
table
├── partition=2024-01, bucket 0  → shard 0
├── partition=2024-01, bucket 1  → shard 1
├── partition=2024-02, bucket 0  → shard 2
└── partition=2024-02, bucket 1  → shard 3
```

Each shard has its own IVF centroids, index header, commit version, and incremental and rebuild policies. In this way, index shards align with LakeSoul's write bucketing: writes produce files per bucket, the index is built in parallel per shard, each reader handles only the buckets it needs at query time, and subsequent incremental updates, rebuilds, and GC also have localized boundaries.

### Two-stage search: coarse estimation first, then refinement

Each shard trains `nlist` centroids (256 by default), and a query probes only the nearest `nprobe` clusters (64 by default). Within each cluster, vectors are first rotated (FhtKac by default) and then represented by a **1-bit coarse code + ex extension code**:

- The 1-bit code is used for FastScan's fast batch coarse estimation and is packed in batches of 32 vectors to facilitate SIMD computation;
- The ex-code provides an additional `total_bits − 1` bits per dimension (default `total_bits = 7`, supporting 1–9) to refine candidates that survive pruning;
- Each vector also stores correction factors that map the quantization codes back to a more reliable distance estimate.

Index distances are therefore quantized: `index-only` ranks directly by quantized distance without reading the raw vector column; when higher distance accuracy is required, `exact` reads back the raw vectors of the candidates and re-ranks them. The index stores only primary keys, centroids, codes, and a small amount of metadata; raw vectors always stay in the data files.

### **CoreEx**: reads follow the candidates

In v2 segments, we call the core / ex partitioned layout **CoreEx**. The core region contains cluster metadata, centroids, primary keys, 1-bit codes, and quantization factors; the ex region stores extension codes at a fixed stride, followed by checksum information at the end.

This split directly shapes how reads work on object storage:

- A query first loads only the probed clusters, not the entire index;
- If a cluster is a single segment and the segment file hits the local L2 cache, FastScan binary codes, primary keys, scalar columns, and candidate ex codes are all served on demand from the local segment's mmap view, and L1 does not copy these large blocks of data;
- For multi-segment clusters or cache misses, the entire cluster is decoded as resident, so correctness does not depend on the cache layout;
- Stage 1 of FastScan first estimates distances and prunes with the current top-k lower bound; only candidates that pass the lower bound go on to read ex-codes. In `exact` mode, the candidate primary keys are then used to look up the raw vectors back in the table.

![Physical structure of the LakeSoul vector index: table, shards, IVF clusters, and core/ex segments](./img/lakesoul-vector-search-03-index-structure.svg)

*Figure 7: The physical form of the index. (a) The table is split into shards by partition/bucket; each shard contains IVF clusters; CoreEx splits a segment into core and ex; on an L2 hit, the segment's mmap view provides zero-copy access, and ex codes are read on demand by offset. (b) Field layout of a CoreEx segment: core contains cluster metadata, centroids, primary keys, 1-bit codes, and quantization factors; ex contains extension codes and checksums.*

### **StreamBuild**: the memory boundary of index construction

The builder runs independently per shard, and fresh / rebuild both follow a two-pass streaming process; we call this build path **StreamBuild**. The first pass streams data in from the data files and performs reservoir sampling, with a sampling cap of `nlist × sample_per_centroid` (64 samples per centroid by default); the second pass continues streaming, applies rotation, assigns vectors to their nearest centroids via blocked GEMM, quantizes them, and writes out segments.

Blocked GEMM avoids materializing the `n × nlist` distance matrix; sampling decouples the training size of k-means from the number of rows in the shard; the second pass still quantizes every vector, so no data is missed because of sampling. Build results are reproducible for a fixed seed, and shards can be built in parallel.

```python
# Declare the vector index when creating the table: tune parameters to data scale and recall targets
vector_index=[{
    "column": "embedding",
    "dim": 768,
    "nlist": 256,
    "sample_per_centroid": 64,
    "total_bits": 7,
    "metric": "L2",   # L2 or IP; cosine requires normalization followed by IP
}]
```

## 5. Decoupled reads and writes: commit first, index later

If writes had to wait for index updates to finish, write latency would compete with index construction, merging, and retraining for resources; if an index update failed, writes would be dragged down with it. VectorTable takes a different approach: **the write path only commits data, and the index is built in the background to catch up based on the coverage proof.**

### **CoverProof**: data stays visible even when the index lags

When an index is published, `index_commit` and the corresponding `index_source_snapshot` are written together in PostgreSQL. We call this coverage proof and its verification protocol **CoverProof** (the source proof in the metadata). A CoverProof records information such as the source snapshot, file list, partition versions, table guard (schema / properties / partition identity), and codebook covered by this index. Whether a query can use the index is determined jointly by three things:

1. A vector index is declared on the table, and `vector_index_available` is true;
2. The CoverProof matches the current data snapshot;
3. The index epoch is consistent with the current table state; the epoch is a version fence for drop / rebuild, preventing an old publisher from writing back to a prefix that has already been invalidated.

### **CoverGate**: use the index only as far as it covers

If these conditions are not met, the index does not participate and the query falls back directly to an exact scan. If the index is available but data commits have moved ahead and the index does not yet cover some active files, the query takes a hybrid path:

```text
covered = files covered by the index commit
pending = current active files − covered

candidates = ANN(covered) ∪ exact_score(pending)
result = merge candidates → deduplicate by primary key → mutation mask → filter → top-k
```

This is the source of the claim that "when the index lags, row visibility and filtering remain correct", and it is also the **CoverGate** query path based on CoverProof. A query does not "trust that the index contains the latest data"; instead, it first verifies what the index covers, and then computes exact scores for files that are not covered. The cost is that a lagging index requires reading more data files; the benefit is that data commits and index maintenance are completely decoupled.

![Commit first, index later: how queries keep data visibility correct when the index lags](./img/lakesoul-vector-search-04-write-index-decoupling.svg)

*Figure 8: Data is committed first, and the index is built later to catch up. (a) W1–W3 are data commits, and I1/I2 are index commits with CoverProof; (b) Q1/Q2/Q3 are in the no-index, partially covered, and fully covered states, respectively, showing active files, covered files, uncovered files, and read paths.*

### **VCP**: index switches do not interrupt queries

We call this publication and reclamation protocol the **Vector Commit Protocol (VCP)**. Index segments are immutable objects, and their file names carry random suffixes; a build first writes to staging, and then commits `index_commit` and the CoverProof in the same PostgreSQL transaction. The commit validates the expected `(generation, version)`; on conflict, it re-resolves and retries. As a result, multiple maintenance workers can work concurrently without overwriting each other's artifacts or publishing a partial layout.

On the read side, the index version is pinned by `commit_id` and a read lease is acquired. Even if new data commits or new index commits arrive, old queries can continue to read the old version safely; GC must wait until read leases are released and a grace period has passed before it can reclaim old objects. Drop / rebuild, in turn, isolates old publishers through epochs and tombstones, preventing deleted prefixes from being written back.

In this protocol, **a lagging index is not a failure**. It is a normal state that is observable and can be described by the coverage proof. Queries maintain correct row semantics for every version: when an index is available, ANN selects candidates and uncovered files are scored exactly; when the index is unavailable, the query falls back to a full exact scan. Index coverage determines only the read path and its cost; distance accuracy is determined separately by the rerank mode.

## 6. Continuous updates: maintenance without rewriting history

### **VectorLSM**: updates and deletes do not rewrite history

With continuous upserts and deletes, the index cannot be fully rewritten every time. VectorTable organizes index maintenance as an append-only lifecycle that we call **VectorLSM**: **base segments + delta segments + mutation chain**.

- New or updated vectors go into a new delta segment for the corresponding cluster; published segments are never rewritten;
- Deletes record a mutation on the index side (primary key and revision) instead of rewriting historical segments;
- At query time, duplicates are first removed by `(key, birth_version)`, keeping the newest copy of each primary key, and a mutation mask then filters out old versions that were deleted or overwritten by an update.

![Continuous updates of the LakeSoul vector index: appends, merging, same-generation consolidation, and new-generation retraining](./img/lakesoul-vector-search-05-update-lifecycle.svg)

*Figure 9: VectorLSM. Base, delta, and mutation chain form the layout of one generation; local consolidation folds multiple delta segments into a single segment and keeps the mutation chain; only when changed/live exceeds the threshold (default 0.1) does it retrain and move to generation g+1, clearing the mutation chain.*

### Local consolidation: touch only the clusters that changed

When the delta segments of a cluster accumulate to a certain point, the maintenance process performs **same-generation consolidation** under a budget constraint: it folds the delta run into a single segment with the same codebook, replacing only the segment list of the clusters it touched while the other clusters keep their layout. It does not read data files, retrain centroids, or switch generations, and publication is still atomic.

### Ratio-based retraining: maintenance cost follows the rate of change

When is retraining needed? Looking only at "how many delta segments there are" is misleading, because consolidation removes delta segments. What stays stable is the **mutation chain**: it records the primary keys changed since the last retrain and is not cleared by same-generation consolidation. The maintenance process uses "changed primary keys / live primary keys" as the drift signal; only when it exceeds the threshold (default 0.1) does it re-read the active files, run k-means again, publish a new generation, and clear the mutation chain.

This design makes maintenance cost follow the "change ratio" rather than the "absolute table size": appends can be cheap, local consolidation converges on demand, and the cost of a full retrain is paid only when the distribution truly drifts. Objects from an old generation do not affect queries that are already reading; GC reclaims them only after the read leases are released and the grace period has ended.

### **GenSwitch**: atomic generation switching on immutable storage

LakeSoul's index objects are immutable: updates do not modify old segments but write new delta segments; local consolidation within a generation only produces new segments and does not retrain centroids; when the change ratio recorded in the mutation chain exceeds the threshold, VectorLSM retrains and writes a new generation. Old and new generations switch over in one atomic commit: new queries resolve to the new `index_commit`, while queries that have already pinned the old commit continue reading the old generation under their read leases; GC reclaims old objects only after the leases are released and the grace period has passed.

VCP decides "how to commit and reclaim"; GenSwitch decides "when to switch generations and how the old generation exits safely". At the implementation level, this state lives in `index_commit`, `index_read_lease`, `index_drop`, and `vector_gc_object_registry`: publication advances the head, readers pin `commit_id`, and reclamation checks leases and grace. It guarantees two things: in-flight queries are not interrupted when a new generation is published, and objects still being read are not deleted when an old generation is reclaimed.

![GenSwitch: atomic generation switching on immutable storage](./img/lakesoul-vector-search-06-gen-switch.svg)

*Figure 10: GenSwitch. C1 and C2 are the previous and next `index_commit`; the old generation stays immutable, new queries resolve to the new head, and old queries pin the old commit with a read lease; GC reclaims old objects only after the leases are released and the grace period has passed.*

## 7. Query execution: one path, multiple entry points

### Query fusion: vector recall enters the lakehouse plan

In SQL, a vector query usually looks like this:

```sql
SET ivfflat.probes = 64;                    -- pgwire: number of clusters probed per shard
SET lakesoul_vector_search.rerank = 'exact';

SELECT id, title, embedding <-> $1 AS distance
FROM documents
WHERE tenant_id = 'acme' AND category = 'contract'
ORDER BY embedding <-> $1
LIMIT 10;
```

The example above uses the PostgreSQL-compatible entry point: `$1` is a prepared parameter and `<->` is L2 distance. DataFusion SQL uses `array_distance` / `inner_product`; the native Python entry points are `search` / `search_batch`. The entry points differ, but the planner recognizes the same `ORDER BY distance LIMIT k` shape in every case, and top-k is pushed down to `LakeSoulVectorSearchExec` or the native `VectorBatchSearchExec`.

One distinction to note: pgwire also supports `<#>` (negative inner product) and `<=>` (cosine), but LakeSoul's vector index supports only L2 and IP, and `<=>` is available only on the exact computation path. To use the index for cosine search, normalize the vectors at write time and then query with `<#>`.

![LakeSoul vector query execution path](./img/lakesoul-vector-search-07-query-path.svg)

*Figure 11: LakeSoul query pipeline. The unified entry point pushes top-k down through the DataFusion planner; the vector search executor recalls candidate primary keys using lakesoul-vector, and LakeSoulReader reads the table at the same snapshot, applies filtering and merge-on-read, and returns the top-k rows.*

### Candidates and rows: results still come from the table

1. **Planning and pushdown.** Recognize the ANN query shape and determine parameters such as `nprobe`, `rerank`, and the candidate budget.
2. **Resolution and protection.** Locate the shard by `(partition, bucket)`, resolve the current index commit and CoverProof, check the epoch / guard, and acquire a read lease on `commit_id`.
3. **Loading and search.** Load only the probed clusters: L1 metadata cache → L2 unified disk cache → L3 object storage. After IVF selects clusters, FastScan makes a coarse estimate with 1-bit codes and performs lower-bound pruning; surviving candidates then read their ex-codes for refinement.
4. **Candidate merging.** Uncovered active files are scored exactly by the reader; candidates are deduplicated by primary key and birth version, and the mutation mask is applied; filtering and CDC tombstones are validated by the native reader.
5. **Row lookup and ranking.** Primary keys locate rows in the data files, and merge-on-read returns the latest row; `index-only` ranks by quantized distance while `exact` re-reads the original vectors and reranks; finally, the results are merged into a global top-k.

### Filtering and reranking: recall first, then validate

A few correctness baselines apply here:

- **Filtering is not "take the top-k first, then drop rows".** A vector query with WHERE first expands the candidate set, uses the reader for predicate and visibility validation, and expands the candidate set further when necessary; when few rows match the filter, it may fall back to an exact scan. The engine will not trade incorrect results for speed.
- **index-only returns approximate distances; exact returns exact distances.** The default is index-only; use exact explicitly when distance accuracy matters. The candidate multiplier for exact mode (`exact_overfetch`) is the knob between accuracy and re-read cost. In either mode, row visibility, filtering, and versions are determined by table semantics.
- **Batch queries are bounded windows.** One call processes multiple queries and reuses the same snapshot, index, and FastScan block; the window, concurrent IO, and transient memory each have independent budgets, rather than being a loop over individual SQL statements.
- **Fixed snapshots do not use the index.** Fixed-version queries such as `snapshot` / `tag` / `as_of` go through the exact scan, because the index describes the latest coverage state; this is a concession to snapshot semantics and part of the boundary.

## 8. Cache design: a three-level read path on a unified cache root

Vector distance computation itself is cheap, but one query reads a large number of index bytes; the bottleneck is often "how much is read, how fast, and whether it is read repeatedly", not compute. LakeSoul's read path does not treat the whole index as an object to be fully loaded at any time; instead, it organizes caching by capacity, bandwidth, and cost. We call this design **VectorCache**.

### **VectorCache**: L1 / L2 / L3 in a unified cache root

The layers of VectorCache have different responsibilities:

- **L1 process memory.** Caches query metadata for probed clusters (centroids, FastScan parameters, etc.), as well as snapshot resolution and proof validation results for a given data/index version. Snapshots are keyed by table and head token and are invalidated automatically when a new data commit or a new index commit changes the head; consecutive queries and batch queries at the same version prepare the snapshot only once. For a single-segment cluster that hits the local segment, binary codes, primary keys, scalar columns, and candidate ex are provided on demand by the local segment's mmap view; L1 does not copy these large blocks of data. L1 metadata capacity is bounded by an internal adaptive budget (about 40% of machine/cgroup memory, clamped to 1–32 GiB); the query working set has a separate admission budget, `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`.
- **L2 unified local disk cache.** All disk caches live under `LAKESOUL_CACHE_PATH` and are split into three subdirectories by purpose: `index-cache/` caches immutable vector segments and mutation sidecars at whole-file granularity, and shares the `LAKESOUL_INDEX_SSD_BYTES` budget (default 1 GiB) and 2Q/LRU policy with the PK locator's mmap indexes; `blocks/` is the block-level decoded cache for exact reranking, taking 10% of the internal adaptive budget by default (overridable with `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`); `pages/` is the regular data-page cache, controlled by `LAKESOUL_CACHE` and `LAKESOUL_CACHE_SIZE`. The index/decoded-block cache budget is separate from the data-page cache budget; when the builder writes new segments it warms `index-cache/`, and a miss is fetched from L3, verified, and filled through a temporary file and an atomic rename. `LAKESOUL_CACHE` is the single global disk switch: when it is unset, pages is off by default while index-cache and blocks work within their budgets; setting it to `0` disables every disk layer. The previously separate `LAKESOUL_VECTOR_CACHE` and `LAKESOUL_VECTOR_MEMORY_BYTES` have been removed; the memory side uses the internal adaptive budget.
- **L3 object storage.** `_vector_index/` and the data files are the only source of truth. L3 does not rely on the cache for correctness; it is itself the source of all index bytes and data files.

Queries first hit the snapshot and L1 cluster metadata; on a miss they read the immutable segment in `index-cache/`; if L2 misses, they fetch from L3 and fill L2. When a single-segment cluster hits L2, FastScan binary codes, primary keys, scalar columns, and candidate ex are accessed on demand through the local file's mmap view, and only the small per-batch FastScan parameters enter L1; multi-segment clusters or cache misses fall back to resident decoding. Candidate vectors for exact reranking are decoded block-wise into `blocks/` and are not kept resident in L1. L2 capacity is computed independently per process; it is not a quota shared across processes.

![VectorCache three-level read path on a unified cache root](./img/lakesoul-vector-search-08-cache.svg)

*Figure 12: VectorCache read path under the unified cache root. L1 caches snapshots and cluster metadata; L2's `index-cache/` caches immutable segments and PK locator indexes at whole-file granularity (`LAKESOUL_INDEX_SSD_BYTES`), `blocks/` caches decoded blocks for exact reranking, and `pages/` is an independent data-page cache; L3 object storage is the source of truth.*

VectorCache also manages "byte budget" and "how many mappings exist at once" separately: small segments are read directly into memory (by default no more than 1 MiB, adjustable with `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES`), and only large segments are mmap'd; the number of concurrently existing segment mappings is capped at 4096 by default (`LAKESOUL_SEGMENT_MAPPING_LIMIT`) and evicted in LRU order. The reason is practical: a 1 GiB index cache can hold tens of thousands of small segments; if every small segment kept an mmap, it would easily hit `vm.max_map_count`, and once mappings run out, memory allocations unrelated to vector computation also fail. Managing capacity and mapping count separately is what makes the cache both fast and stable.

### Caches are not the source of truth: misses, eviction, and restarts do not change results

L1/L2 cache only published, immutable index data, resolution results, and decoded blocks; they do not cache mutable state. Visibility is always determined by `index_commit`, `index_source_snapshot`, epoch/guard, and the LakeSoul data snapshot in PostgreSQL. After a cache hit, results must still follow the current table snapshot, primary-key merge-on-read, CDC delete tombstones, and filter conditions; the cache cannot bypass lakehouse semantics.

Therefore, a cache miss is a normal path: cold starts, head changes, eviction, process restarts, or object-storage bucket switches all cause misses. A miss only adds fallback and decoding cost; it does not change the result. Reads of `_vector_index/` bypass the regular data-page cache, preventing one-off index segments from crowding out the data-page budget; index segments, PK locator indexes, decoded blocks, and regular data pages each have clear budget boundaries. Explicitly setting `LAKESOUL_CACHE=0` disables all disk layers, but it affects only cost, not results.

## 9. Application scenarios: wherever the data lives, there the search lives

### Scenario characteristics: search follows the data

The scenarios where VectorTable fits best share one characteristic: **data writes, updates, and queries already happen in the lakehouse, and retrieval needs to follow those semantics.**

| Scenario | Data shape | Why it fits VectorTable |
| --- | --- | --- |
| Enterprise knowledge base / RAG | Documents, chunks, embeddings, tenants and ACLs, document versions | Documents can be queried as soon as they enter the table; filters such as tenant, category, and time live in the same SQL as vector top-k; existing pgwire clients can keep using familiar syntax |
| Agent long-term memory / multi-tenant knowledge base | Multi-tenant vectors, frequent incremental writes, uneven hot/cold access | Writes only commit data; the index is built in the background to catch up based on coverage proofs; queries are always based on the current table snapshot, so a lagging index does not miss new memories |
| Recommendation and semantic search | User / item / content embeddings, plus behavioral and attribute columns | Embedding production, feature computation, and recall reuse the same table; batch evaluation and online queries share semantics, so there is no need to export vectors and then stitch features back on |
| Multimodal / embodied data | Images, video, robot trajectories, with structured metadata and text | Vectors, text, and scalar columns coexist in the same table; batch processing and online queries share the same data; snapshots and permissions do not need a second copy |
| Data platform semantic search | Embeddings of metadata such as tables, columns, documents, and logs | Search shares the same source as the catalog, permissions, and versions; when data assets change, the index follows the table updates, with no external catalog or second search system to maintain |

### Selection boundaries: when to still choose a standalone vector database

Conversely, if the requirement is "a standalone vector search service unrelated to the lakehouse", or if you want the vector workload to have its own service boundary, a separate resource pool, and API, a dedicated vector database may be more natural. VectorTable is not meant to eliminate vector databases; it addresses the data duplication and semantic fragmentation caused by separating vector search from lakehouse data.

## 10. Conclusion: the index is not a second system

### Five layers, six invariants

Back to the opening question: must vector search become a standalone system? LakeSoul VectorTable's answer is that it does not have to be.

It splits vector search into five clear layers: an index over the primary-key space, verifiable coverage proofs, a convergent update lifecycle, row reads that return to the lakehouse table, and VectorCache supporting the read path. This yields several invariants:

1. There is only one copy of the data; the index stores only primary keys, centroids, quantization codes, and a small amount of metadata, and is a rebuildable derived object.
2. Row visibility, filtering, and version correctness do not depend on index freshness; CoverProof decides which files use the index, uncovered portions are scored exactly, and queries fall back when there is a mismatch; distance precision is determined by the rerank mode.
3. VectorLSM maintains the index with append-only segments, mutation chains, same-generation merges, and retraining for a new generation; GenSwitch guarantees atomic publication of a new generation and safe reclamation of old generations according to read leases.
4. SQL, pgwire, Python, and native batch processing share the same table semantics; filtering and vector search can be completed on the same table.
5. Index storage, commits, publication, and governance all stay within the lakehouse's catalog and object storage boundaries, without adding another database that must be operated separately.
6. Caching changes only the cost of reads; L1/L2 hits, evictions, restarts, or invalidations do not change results, and the source of truth is the L3 objects and PostgreSQL metadata.

### Where the innovation lies: an index system, not an index algorithm

This is where the innovation of **LakeSoul VectorTable** lies: **CoverProof** turns coverage relationships into verifiable proofs, **CoverGate** lets queries use the index according to coverage scope, **VCP** gives index publication and reclamation a recoverable protocol, **VectorLSM** and **GenSwitch** let maintenance handle only changes and switch generations safely, **CoreEx** and **StreamBuild** match the index's layout to object storage, and **VectorCache** lets the read path load only the parts it needs without changing results. The quantization kernel uses IVF + RaBitQ; what LakeSoul built in-house is this lakehouse-oriented index system, not a wrapper around an external vector database.

Ultimately, vector search should not require teams to maintain yet another database; it should become a capability of the table.
