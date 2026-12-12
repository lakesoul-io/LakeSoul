---
sidebar_position: 4
sidebar_label: Architecture and caching
---

# Vector search architecture and caching

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page is written for users and integrators. It explains the **layered structure, data layout, index and query execution, and the three-tier cache (L1 memory / L2 local SSD / L3 object store)** of LakeSoul vector search. For the query interface see the [API reference](api.md), for parameters and cache configuration see [Configuration](configuration.md), and for a quick start see [Quick start](quickstart.md).

## 1. System layers and data flow

Vector search is not a standalone service but a **side-car secondary index** on a LakeSoul table: data files (Parquet / Vortex) and index objects (`_vector_index/`) both live in the table's object store, while metadata lives in PostgreSQL. The index is only responsible for recalling candidate primary keys; the final row content is still determined by the table's merge-on-read, CDC delete tombstones and snapshot semantics.

The complete data flow is as follows: all entry points (Python, SQL, pgwire, native batch) converge in the orchestration layer onto the same `LakeSoulReader` path; only `lakesoul-io` touches both the catalog (lease/pin) and the object store, and `lakesoul-vector` is a pure compute engine that is unaware of lakehouse transactions.

| Layer | Component | Responsibility |
|---|---|---|
| Access layer | Python SDK, DataFusion SQL, pgwire, batch SQL functions | Parse queries, construct reader options, execute SQL/batch calls |
| Orchestration layer | DataFusion rules, `LakeSoulVectorSearchExec`, `LakeSoulReader`, Daft source | Resolve shards, acquire read leases, inject candidates, merge results |
| Index access layer | `lakesoul-io` (`vector/search.rs`, shard builder, cache, pk locator) | Load `ResolvedIndex`, build/commit indexes, cache, row reads |
| Retrieval engine layer | `lakesoul-vector` | IVF probing, RaBitQ distance estimation, FastScan, top-k |
| Storage layer | Object store + PostgreSQL | Data files and index objects; index control plane and commit metadata |

Dependencies are one-way: `lakesoul-vector` does not depend on `lakesoul-io`, and `lakesoul-io` does not depend on DataFusion; SQL, Python and pgwire all ultimately land on the same `LakeSoulReader` path, so the semantics are consistent.

## 2. Data model and object layout

### 2.1 Tables, partitions, buckets and shards

Each vector column of a table is split into index shards by **`(partition_desc, hash_bucket_id)`**:

```text
table
├── partition=2024-01-01, bucket 0  → shard 0
├── partition=2024-01-01, bucket 1  → shard 1
├── partition=2024-01-02, bucket 0  → shard 2
└── ...
```

- `partition_desc` is the path of the partition directory relative to the table root; for a non-partitioned table it is `-5`;
- `bucket_id` is parsed from the data file name (`hash_bucket_num` determines the number of buckets);
- each shard has its own IVF centroids, its own index commit and its own candidate budget; it can be incrementally updated, rebuilt and GC'd independently.

This sharding matches LakeSoul's write sharding: writes produce files per bucket, index builds run in parallel per `(partition, bucket)`, and at query time a reader handles only one bucket, so index loading is localized.

### 2.2 Object store layout

```text
{table_path}/
├── part-..._0000.parquet / .vortex              # data file (immutable)
└── _vector_index/
    └── {vector_column}/
        └── {partition_desc}/
            └── {bucket_id}/
                ├── cluster_0000_0000_<rand>.seg   # base segment
                ├── cluster_0000_0001_<rand>.seg   # delta segment
                ├── cluster_0001_0000_<rand>.seg
                └── _mutations/
                    └── g{generation:08}/
                        ├── <txid>.delta           # mutation delta (LSMD)
                        └── <txid>.checkpoint      # mutation checkpoint (LSMC)
```

- segments are immutable and their file names carry a random suffix, so concurrent builds do not overwrite each other;
- the catalog's segment JSON records each segment's `data_files` (which data files it covers), which is used to discover new files whose "index has not been built yet";
- `_mutations/` holds the side-car objects for upserts/deletes; they do not go into `.seg`.

### 2.3 Index control plane (PostgreSQL)

| Table | Purpose |
|---|---|
| `index_shard` | one row per shard, `unique (kind, index_prefix)`; `index_prefix` is `_vector_index/{column}/{partition}/{bucket}` |
| `index_commit` | one row per index commit: `commit_id`, `generation`, `version`, `header` (index header), `segments` (the cumulative segment list of that generation), `mutation_head` / `mutation_records` |
| `index_lease` | a short-lived lease during build/load, preventing GC from deleting objects in use |
| `index_read_lease` | read-snapshot lease (for fixed-snapshot reads such as native batch), pinning the index commit and raw data files, TTL 120 seconds, renewed every 30 seconds |

Key points:

- each `index_commit` row carries the **cumulative segment list**, so `resolve(prefix)` reads a single row to get the complete index view;
- new commits insert new rows, and old rows are retained by rebuild marking them `superseded_at` (for old readers / time travel);
- the index data itself is not in PG, only in the object store; PG holds the control plane and commit records.

### 2.4 IndexKey: arrow-Row encoding of primary keys

The index stores the **arrow-Row encoding of the primary key columns**, not row numbers:

```text
IndexKey = arrow_row_encode(pk_col_1, pk_col_2, ...)
```

- single-column and composite primary keys are supported; the encoding order is preserved, so it can be sorted/binary-searched directly;
- the index header records `key_kind` (the primary-key layout fingerprint), which is compared with the table's current schema at query time; on mismatch the index is **not used** and the query falls back to a normal scan;
- when reading rows, the same codec decodes the keys into `pk IN (...)`, or they are handed directly to the pk locator for row positioning.

### 2.5 Segment format and commit protocol

Segments have exactly one production format, **v2** (immutable, magic `LSV2`): the core region (cluster id/version, `padded_dim`, centroids, ids, 1-bit code per vector, scalar and quantization factors) comes first, the ex payload follows at a fixed stride, and the file ends with a per-vector CRC table, the core CRC and a fixed trailer; `birth_version` is not inside the segment but recorded in the catalog's segment JSON. The index header is serialized separately (magic `RBQH`, containing `dim`, `metric`, `rotator`, `total_bits`, `key_kind`).

At read time the layout is chosen automatically: for a single-segment cluster whose file is in the local L2, L1 keeps only the core resident and candidate ex is sliced zero-copy from the mmap; for multi-segment (base + delta) clusters, or when the file is not in L2, the whole segment is decoded resident. Correctness does not depend on the cache. The centroid selector of the whole shard is written to the content-addressed `_selectors/<sha256>.bin`, referenced by the index header (v3); an old index header without that reference falls back to the fixed `selector_v1.bin`.


Commit protocol:

```text
1. Write segment files (random suffix, immutable)
2. If there are upserts/deletes, write mutation sidecars
3. catalog.commit_with_mutations(segments, mutation_head, mutation_records,
                                 expected = (generation, version))
```

`commit_with_mutations` validates `expected` and then inserts a new `(generation, version)` row in the same PG transaction; a version conflict returns `IndexVersionConflict`, and the caller re-`resolve`s, rewrites the sidecar and retries (at most 3 times). Segment file names are random, so concurrent segment writes do not conflict.

## 3. Index structure: IVF + RaBitQ

### 3.1 IVF and quantization

Each shard has `nlist` clusters (default 256, effectively clamped to `min(nlist, number of vectors)`), and each cluster has a `padded_dim`-dimensional centroid:

- during build/insert, the nearest centroid is used for coarse assignment;
- during query, only the nearest `nprobe` clusters are probed, keeping the cost bounded.

Each vector is quantized into:

1. **1-bit binary code**: used by FastScan for fast coarse estimation;
2. **ex-code**: `total_bits - 1` bits/dimension, used to refine candidates after accelerated pruning;
3. **per-vector factors**: `f_add` / `f_rescale` / `f_error` (1-bit estimate) and `f_add_ex` / `f_rescale_ex` (ex-code refinement).

Index distances are therefore quantized: `exact` mode recomputes exact distances for candidates, while index-only mode uses the quantized distance directly.

### 3.2 FastScan batch layout

For SIMD friendliness, the vectors of each cluster are packed **32 at a time**: each batch contains the binary codes plus arrays of `f_add`/`f_rescale`/`f_error` factors, while ex-codes are stored per vector (read only for candidates that pass lower-bound pruning).

### 3.3 base / delta segments, fresh / incremental / rebuild

- **base segment** (`segment_version = 0`): one per cluster, containing the centroid and the initial vectors; a rebuild writes a fresh set of base segments;
- **delta segment** (`segment_version = max + 1`): contains only newly added vectors and is merged with the base at query time;
- **fresh build**: when there is no base, re-read all active files of the shard, train centroids with K-Means, quantize in a streaming fashion and write the base;
- **incremental build**: read only the base centroids, rotate new vectors → find the nearest centroid → quantize → flush as delta;
- **rebuild**: re-read all active files of the shard, retrain centroids, write a brand-new base, move to a new generation and clear the mutation chain; the old generation is reclaimed by GC.

### 3.4 Automatic rebuild and on-demand cluster loading

With `rebuild_mode = "auto"` (the default), every write first checks whether the `delta_vectors / base_vectors` ratio of **any cluster** exceeds `max_delta_ratio` (default 1.0); if so, the whole shard is rebuilt, retraining centroids and compacting mutations. `rebuild_mode = "none"` only appends deltas.

**On-demand cluster loading**: a query loads only the clusters it actually probes (centroids stay resident; cluster data is read on demand), avoiding loading the full index for every query. There is no eager/lazy switch; the old `LAKESOUL_VECTOR_LAZY_INDEX` has been removed. If the file of a single-segment cluster is already in the local index cache (IndexSsdCache), the cluster keeps only the core resident (binary/ids/scalars) and candidate ex is read zero-copy from the mmap; multi-segment (base + delta) clusters, or clusters that miss the cache, are decoded whole resident.

## 4. Query execution

### 4.1 Overall flow

```text
SQL / Python / pgwire / batch
  → planner recognises ORDER BY distance LIMIT k (or the batch entry point)
  → resolve shard to get ResolvedIndex (commit_id / header / segments / mutation)
  → acquire read lease (when the index is not in the process cache)
  → load index (L1/L2; L2 includes the index segment cache; on miss read the object store)
  → ANN probes nprobe clusters → candidate IndexKeys + index distances
  → exact scoring for uncovered files
  → dedupe by (key, birth_version), filter by mutation mask
  → row reads (pk locator / pk IN) → merge-on-read picks the latest row
  → index-only sorts directly / exact re-ranks candidates exactly
  → global top-k
```

### 4.2 index-only vs exact

| Mode | Ranking source | Reads vector column | Notes |
|---|---|---|---|
| index-only (default) | quantized index distance | No | faster, less IO; distance is approximate |
| exact | raw vectors of candidate rows | Yes | more accurate recall/ranking; the first query builds the candidate block cache |

- the default `rerank` for SQL/sessions is `index`; `SET lakesoul_vector_search.rerank = 'exact'` or Python `rerank="exact"` enables exact re-ranking;
- exact uses `deferred_payload` for two-phase reads: rank and keep candidates first, then read the remaining columns;
- for multi-column search each column runs its own ANN, candidates are **intersected**, then ranked by weighted distance (index-only supports only the L2 metric).

### 4.3 Candidate generation and exact scoring of uncovered files

The index is built asynchronously after writes, so the data files of a given commit may not yet be covered by the index:

```text
covered = union of all segment.data_files
pending = files of this query - covered
if pending is non-empty:
    read these files directly, compute exact distances, and use them as candidates with birth_version = u64::MAX
```

`u64::MAX` guarantees that the newly computed rows beat the old copies in the index during deduplication; sparse files without vector columns are skipped.

### 4.4 Deduplication and visibility

The index is append-only, so old copies of updated/deleted rows still exist physically. When loading the index, a mask is built from the mutation chain:

```text
visible = no record for this key in mutation
          or birth_version >= mutation.latest_revision(key)
```

Candidates are deduplicated by `HashMap<IndexKey, (birth_version, score)>`, keeping the copy with the larger `birth_version` when keys are equal. When the mutation chain is corrupt, the query falls back to an exact scan and never returns index results containing deleted keys.

### 4.5 Row reads

- **pk locator (preferred)**: each data file maintains a sorted `pk → row number` mapping (built on demand from the primary key columns), and candidates are binary-searched directly to a row range; both Parquet and Vortex are supported, and only matching rows are read;
- **pk IN filter (fallback)**: candidates are encoded as `pk IN (...)` and injected into the scan, which merge-on-read then reads (for composite primary keys this is the Cartesian product of per-column INs; correctness is guaranteed by merge);
- **merge-on-read**: multiple versions of the same primary key are merged keeping the latest, CDC delete tombstones are filtered out, and the latest row is finally returned.

### 4.6 Batch queries

The native batch entry point executes in **bounded windows**: a single call processes at most `query_window` (default 256) queries, probes in parallel within a window grouped by bucket/file, reuses one snapshot, index and FastScan block, and then merges the global top-k; `io_concurrency` (default 8) bounds concurrent object/block reads, and `memory_bytes` (default 128 MiB) bounds transient memory. Queries beyond the window are split into multiple windows executed sequentially, rather than one SQL statement each.

## 5. Caching (in depth)

The vector cache is **in-process** and divided into three tiers:

| Tier | Content | Medium | Role |
|---|---|---|---|
| L1 | cluster cache (on-demand loaded clusters), query snapshots, decoded blocks, block source / file handles | process memory | zero parsing/zero IO for hot queries |
| L2 | **index segment cache IndexSsdCache** (immutable v2 segment bytes, with core/ex splitting enabled) | local SSD (default `<LAKESOUL_CACHE_PATH>/index-cache`) | vector L2: index segments are mmap'd on a hit, core resident + ex zero-copy |
| L3 | data files and `_vector_index/` objects | object store | source of truth |

L1 / L2 only affect speed; the object store is the single source of truth; all cache entries can be dropped at any time and rebuilt from L3.

> Terminology: **the two-level cache of vector search = L1 (process memory) + L2 (index segment cache, `LAKESOUL_INDEX_SSD_BYTES`)**. The data lake's own cache (`LAKESOUL_CACHE_*`) is out of scope for this page; see [Configuration](configuration.md).

### Cache design principles: bandwidth-bound and cache locality

Each distance computation in vector search uses each element once, so **arithmetic intensity is low**, and throughput is usually determined by memory bandwidth rather than compute. The cache is organized tier by tier according to the bandwidth-to-capacity ratio of DRAM / SSD / object store, and clustering provides spatial and temporal locality. LakeSoul's cache design follows this principle:

- **Temporal locality**: the centroid selector and cluster metadata are accessed by every query and stay resident in L1;
- **Spatial locality**: vectors inside an IVF cluster are stored contiguously; the binary core of a selected cluster is only 1/4–1/8 of the raw vectors and stays resident in L1;
- **Bandwidth compression**: ex payloads stay in L2 (immutable v2 segment files, `mmap` zero-copy) and are read only for candidate vectors; full-precision rows are read block-wise only during exact rerank;
- **Tiered fallback**: on an L1 miss, check the local L2 file (`mmap`) first, then go back to the object store; a miss at any tier does not affect correctness.

![Vector search two-level cache: L1 process memory, L2 index segment cache (local SSD), L3 object store](/img/vector-cache-tiers.en.svg)

Cluster load path for a single query:

![Cluster load path for a single query: an L2 (index segment cache) hit goes through mmap zero-copy, a miss falls back to resident decoding](/img/vector-cache-load-path.en.svg)

### 5.1 L1: process-memory cache

L1 consists of several sub-caches, all inside the process, sharing the `LAKESOUL_VECTOR_MEMORY_BYTES` budget (default `512MiB`) and evicted by a byte-weighted LRU:

**cluster cache**

- each shard has one `moka` weighted LRU (weighted by the entry's `memory_bytes`) that caches only the decoded data of the clusters a query actually probes; capacity comes from the L1 cluster budget;
- the key is `(kind, store identity, index prefix, cluster id)`. Store identity is derived from the store configuration (different handles of the same store get the same identity, while different endpoints/buckets/local roots never share entries); the vector path uses an in-process store namespace token (stable for the lifetime of one `ObjectStore` allocation, not shared across different stores);
- `commit_id` is validated before reuse: when the commit advances (incremental commit, rebuild, recreate after drop), old entries no longer hit and are reloaded and replaced under the new commit;
- concurrent misses use singleflight (`try_get_with`), so concurrent queries for the same key load only once;
- an entry exceeding the budget is not retained (moka evicts it immediately); subsequent queries reload it and log a warning; evictions are counted in `lakesoul_index_cache_evictions_total`;
- on a hit, neither an object store read nor a reader lease is needed.

**snapshot, decoded block and handles**

- **query snapshot / provider**: the DataFusion-side snapshot shard cache (at most 2 entries) reuses the resolution result within the same query plan; table metadata additionally has a freshness window controlled by `LAKESOUL_METADATA_TTL_MS` (disabled by default); `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0` disables the snapshot cache;
- **decoded block L1**: exact candidate blocks, keyed by `(source_hash, field_hash, block_id)` where `source_hash` includes the store identity, with capacity from the L1 block budget;
- **block source / file handles**: `VectorBlockSource` open results are cached by data file + column layout (at most 16; `LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE=0` disables it); Vortex file handles and primary-key row indexes are cached by `(store identity, file path)`; data files are immutable, so no invalidation is needed.

**L1 budget**

When using the unified `LAKESOUL_VECTOR_CACHE` / `LAKESOUL_VECTOR_MEMORY_BYTES` configuration surface (default `512MiB`):

```text
LAKESOUL_VECTOR_MEMORY_BYTES
  ├─ cluster cache (probed clusters)       ≈60%   (overridable via LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES)
  ├─ decoded block cache                   ≈30%   (overridable via LAKESOUL_VECTOR_BLOCK_CACHE_BYTES)
  ├─ snapshot                              ≈10%, clamped to 64MiB–512MiB
  └─ query / Arrow buffers                 remaining
```

With the legacy configuration surface (only the old variables set, unified surface not enabled), the historical defaults remain: 512 MiB cluster cache, 512 MiB snapshot, 256 MiB block cache. The L1 total is shared by the in-process cache instances, and `LAKESOUL_VECTOR_CACHE=0` disables the L1 vector cache (index-only becomes slower and exact falls back to the normal reader path).

### 5.2 L2: index segment cache (enable in production)

Index segments are immutable whole files; once cached on local SSD, an on-demand cluster can be mmap'd directly instead of downloading the whole segment from the object store every time. This is the prerequisite for "core resident + ex zero-copy", and it is the vector L2.

- the cache granularity is the **whole index file** (segment / mutation), not a 4 MiB data page;
- `LAKESOUL_INDEX_SSD_BYTES` is the L2 capacity: **1GiB** by default when the vector cache is enabled (unless explicitly set); `0` disables it; the directory `LAKESOUL_INDEX_SSD_DIR` defaults to `<LAKESOUL_CACHE_PATH>/index-cache`;
- the number of retained `mmap`s is bounded by default (LRU limit 4096, overridable via `LAKESOUL_SEGMENT_MAPPING_LIMIT` within 64..16384). The byte budget alone is unsafe: a 1GiB cache holding many small (~15KB) IVF segments would retain tens of thousands of mappings, possibly exhausting `vm.max_map_count` (commonly 65530), after which any allocation needing a new mapping fails; evicted mappings are re-established on demand next time;
- the build phase writes segments into this cache synchronously; on reads it prefers to mmap the local file, and falls back to the object store on a miss;
- single-segment cluster with a file hit: L1 keeps only the core (binary/ids/scalars) and candidate ex is sliced zero-copy from the mmap by offset; multi-segment (base + delta) clusters, or a file miss: the whole segment is decoded resident;
- write path: temporary file → `fsync` → atomic `rename`; eviction deletes the local file; at startup the directory is adopted lazily and trimmed to the budget;
- capacity recommendation ≥ index bytes (GIST 883MB, Deep 1.50GB). When insufficient, the excess goes resident and QPS drops.

The cache only affects the read path, not correctness: a missing, corrupt or checksum-failing file falls back to resident decoding.

### 5.3 L3: object store and page-cache bypass

The object store is the single source of truth. Index reads bypass the data lake's generic page cache:

- reads of index segments under `_vector_index/` **bypass the read-through page cache** (matched by path segment) and go directly to the inner store: these objects are read only once per cold shard, so caching them only adds one HEAD + one local page write; when local persistent caching is needed, use the L2 index segment cache (`IndexSsdCache`) described above;
- exact candidate row reads go through the **raw store alias**: candidates are many one-shot small range reads, so they read the object store directly and do no page-cache accounting; decoded candidate blocks enter the L1 decoded-block cache; for data-lake cache configuration see [Configuration](configuration.md).
- reads of ordinary (non-vector) data files still go through the generic page cache, so the vector index bypass does not affect the cache budget of other lakehouse queries.

### 5.4 Lifetime and invalidation

| Event | L1 | L2 |
|---|---|---|
| hit | returned directly, no access to L2/L3 | reads the local file/page and backfills L1 |
| commit advances (incremental/rebuild) | the new commit does not hit old entries; they are reloaded on the next query | old files are evicted by LRU; the new commit uses new files |
| drop index | L1 index, lazy shard and snapshot caches are cleaned by prefix | old objects are reclaimed by GC / LRU |
| process restart | all lost | **all rebuilt**: the index segment cache (L2) is not reused across processes; the old directory contents are lazily scanned on first access and adopted/evicted by mtime and budget |
| memory/disk over budget | byte-wise LRU eviction | byte-wise LRU eviction and local file deletion |

In-process cache hit statistics (hits/misses/evictions) are exposed via metrics; L2 read/write/hit statistics are accumulated inside the cache instance.


## 6. Concurrency, consistency and GC

- **Commit concurrency**: `index_commit` has `unique(shard_id, generation, version)`; commits validate `expected`, and on conflict the caller rewrites the sidecar and retries; random segment suffixes prevent overwrites.
- **Read consistency**: a query first `resolve`s to a `commit_id` and loads the segment list of that commit; it holds a lease during loading (default 300 seconds for a single query, overridable via `LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS`) and can release it once loading finishes and the data is cached; native batch / fixed-snapshot reads use `index_read_lease` (120 s TTL, renewed every 30 s), and a failed renewal cancels the batch query.
- **drop tombstone**: `drop_vector_index` deletes only the derived index. By default it removes the declaration; when the declaration is kept, `vector_index_available=false` and the planner automatically falls back to a normal scan. drop writes a tombstone to prevent old writers from rebuilding, and bumps `vector_index_epoch` to invalidate metadata/snapshot/L1/lazy caches; physical cleanup waits for the grace period and active read leases to be released, and failed/delayed cleanup can be retried idempotently by GC.
- **GC**: `gc_vector_index` keeps `keep_generations` (default 1) generations per shard and deletes commit rows whose `superseded_at` is older than the grace period (default 3600 seconds) plus segments that are no longer referenced / `_mutations/` of old generations; the write path amortizes execution via `LAKESOUL_INDEX_GC_EVERY` (default every 16 writes).
- **Build failure**: index build failures are reported/logged but do not roll back committed data; segments produced by a successful build whose commit failed become orphans and are reclaimed by a later GC.

## 7. Design trade-offs

| Choice | Benefit | Cost |
|---|---|---|
| IVF + RaBitQ + FastScan with the index stored beside the data | the index can be rebuilt and dropped without affecting data files and transactions; memory/bandwidth far smaller than raw floats | approximate distances, so exact rerank or overfetch is needed; consistency between index and data is maintained by the catalog |
| shard by `(partition, bucket)` | matches write sharding; builds/queries can run in parallel; a single shard can be rebuilt/GC'd independently | more shards means more metadata, objects and threads |
| append-only + base/delta segments | fast writes, no rewriting of history | old copies need a mutation mask; mutation state growth requires rebuild compaction |
| global revision + birth_version + mutation | correct visibility of upserts/deletes across clusters; deletes need no segment rewrite | one extra mask step when a query loads the index; chain corruption requires falling back to an exact scan |
| index-only by default (`rerank='index'`), exact optional | default queries do not read vector columns; low latency, high throughput | distances are quantized; high-recall scenarios must switch to exact |
| IndexKey uses arrow-Row encoding | order-preserving, supports composite primary keys, consistent with the LakeSoul file layout | primary-key schema changes cause a `key_kind` mismatch and require a rebuild |
| v2 segment + on-demand core/ex loading | L1 keeps only the core, candidate ex is mmap'd zero-copy from local L2; hot-query throughput is about 2× | requires local index cache coverage; multi-segment clusters remain resident |
| two-level vector cache + `_vector_index`/candidate-block IO bypassing the page cache | no duplicate caching, no squeezing of the data-lake cache budget, predictable cold-start and hot-query behavior | caches are in-process, not shared across nodes/processes; a restart requires re-warming |

## 8. Deployment and tuning recommendations

### 8.1 Cache capacity

| Cache | Recommendation | Rationale |
|---|---|---|
| index segment cache (`LAKESOUL_INDEX_SSD_BYTES`, a separate budget) | ≥ index bytes (GIST 883MB, Deep 1.50GB), at least covering hot shards | only a file hit gives core-resident + ex zero-copy; without it everything is resident, and GIST drops from 154 to 44 QPS |
| L1 (`LAKESOUL_VECTOR_MEMORY_BYTES`) | the default 512MiB is enough; for Deep, ≥1GiB is recommended | GIST's core is small, and 256MiB already gives about 151 QPS; Deep 256MiB 87.6 → 1GiB 128.0 → 2GiB 145.8 QPS |
| cold start | warm up with representative queries or pre-fill the index cache | the first query reads resident, so cold-start latency is significantly higher |

### 8.2 Index parameters

- `total_bits`: 1 bit is fastest but has low recall; 3 is the space/recall knee; 7 is the production default; 8/9 have diminishing returns and a larger index (Deep 9 bit 1.8GB exceeds L2).
- `nprobe`: the main recall knob. GloVe 512, SIFT 64, GIST 64, Deep 32 can serve as starting points; batch scenarios can trade a smaller nprobe for throughput.
- `exact`: enable when higher recall is needed; the row lookup makes a single query about 48–57ms, 3–10× that of index-only.

### 8.3 Query shape

- batch submits a whole batch of queries at once, amortizing shard resolution and scheduling; reusing a session for single queries keeps the snapshot and caches warm.
- index-only does not read vector columns by default; for exact, a larger `exact_overfetch` gives higher recall and reads more candidate rows.


## 9. Write, upsert and compaction architecture

### 9.1 Full state machine of one write

| Phase | What it does | Artefact | Failure/retry semantics |
|---|---|---|---|
| Data commit | LakeSoul writes Parquet/Vortex and commits a data commit | data files + data commit | data succeeds first; the index is derived, so a failure does not roll back data |
| Index build | read new files → rotate → nearest-centroid assignment → quantize → write delta/base segments | staging segments under `_builds/<lease>/` | build failure affects only the index and can be retried; staging orphans are reclaimed by GC |
| Publish | catalog transaction CAS: insert a new `(generation, version)` commit referencing segments/header/coverage/mutation | `index_commit` row | version conflict → re-resolve and retry; old commits are never overwritten |
| Query visibility | the next `resolve` sees the new commit | new commit_id | old commits remain readable, enabling rollback |

Key point: **data files are immutable, index objects are immutable, and the catalog commit is the only visibility switch**. Therefore "upsert" on the index side is not an in-place modification but "append a delta + update the mutation mask + publish a new commit".

### 9.2 How base / delta / mutation cooperate

- **base segment** (`segment_version=0`): one per cluster, containing the centroid and the initial vectors;
- **delta segment** (`segment_version>0`): contains only newly written/updated vectors, appended to the corresponding cluster;
- **mutation chain**: records the keys that were upserted/deleted and their revisions; a visibility mask is built when a query loads the index:

```text
visible(key) = no such key in mutation
               or seg.birth_version >= mutation.latest_revision(key)
```

- multiple physical copies of the same key are deduplicated by `(key, birth_version)`, keeping the copy with the larger `birth_version`;
- when the mutation chain is corrupt or unreadable, the query falls back to an exact scan and never returns results containing deleted keys.

### 9.3 Local maintenance: split / merge / reassign

Local maintenance replaces only a few cluster segments and does not rewrite the whole shard: a hot cluster is split into 2, two small clusters are merged into 1, and nlist is preserved within the same layout commit; after a split/merge, boundary vectors are reassigned between the old posting and neighboring postings. All three actions are **atomic layout replacements within the same generation** and are completely transparent to the query side.

### 9.4 When to compact / rebuild (all ratio thresholds, independent of dataset size)

| Trigger | Condition | Action | Impact |
|---|---|---|---|
| per-cluster drift | any cluster `delta/base > max_delta_ratio` (default 1.0) | full rebuild of that shard | retrains centroids, fixes hot spots/local drift |
| shard-level drift | `sum(delta)/sum(base) > shard_max_delta_ratio` (default 0.1, 0 disables) | full rebuild of that shard | covers uniform/random drift (per-cluster checks miss it) |
| object growth | within a generation `version > LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS` (default 8) | encoded repack | packs into 1 pack/shard under the same codebook, applies mutations, generation+1 |
| explicit ops | `split/merge/reassign/repack/rebuild` switches | corresponding local maintenance | controllable entry points; thresholds are still validated inside the worker |

### 9.4 The two kinds of "rebuild"

| Kind | Retrains? | Cost | Use |
|---|---|---|---|
| **encoded repack** | No, reuses the codebook | Low (only rewrites objects) | merge segments, apply mutations, make old generations GC-able, control object count |
| **rebuild** | Yes, re-runs k-means + requantization | High (reads all shard data) | drift repair, quality degradation, configuration changes, over-long mutation chains |

In production, daily operation is dominated by delta + local rebalance + periodic repack; rebuild is a quality-repair tool. Measured on four datasets at 100k: after enabling `shard_max_delta_ratio=0.02`, recall under long-round upserts stays near the baseline (SIFT 0.9813–0.9841 vs 0.9842, GLOVE/GIST/DEEP stable), and the final rebuild+GC converges to 4 packs.

## 10. Query execution design: what one query actually does

### 10.1 Query entry points and parameters

```sql
-- SQL: distance ordering + limit triggers ANN
SELECT id, vec <-> ARRAY[...]::float4[] AS d
FROM lakesoul.default.items
ORDER BY d
LIMIT 100;
```

```python
# Python: single query / batch
table.search_batch(
    queries=[q.tolist() for q in queries],
    column="vec",
    top_k=100,
    nprobe=64,
    rerank="index",     # or "exact"
    parallelism=8,
)
```

`nprobe` determines the number of clusters scanned and is the main recall/latency knob; `rerank='index'` ranks only by quantized distance, while `exact` reads raw vectors for the candidates and re-ranks.

### 10.2 The seven steps

1. **Planning**: DataFusion recognizes the ANN shape (ORDER BY distance LIMIT k) or goes straight to the batch entry point;
2. **Shard resolution**: resolve the shard's `commit_id / header / segments / mutation` by `(partition, bucket)`;
3. **Consistency**: acquire a lease/pin; the lease is valid during loading and can be released after entering the cache;
4. **Native batch decision**: if `vector_index_available` and the commit's `covered_files` == the current snapshot file set → native batch; otherwise fall back to exact scan;
5. **Probing**: the selector picks the `nprobe` nearest clusters; cluster data is loaded on demand (L1 hit → L2 mmap → L3 object store);
6. **FastScan**: 32 vectors per batch for 1-bit coarse estimation, then lower-bound pruning and ex-code refinement for candidates;
7. **Merge and row lookup**: dedupe across shards by `IndexKey` (keep the larger `birth_version`) → mutation mask → pk locator to locate rows → merge-on-read → index-only ranking or exact re-ranking → global top-k.

### 10.3 Boundary between native batch and fallback

- native batch requires the commit's recorded covered file set to be **exactly equal** to the query snapshot, to avoid missing or duplicate reads;
- when a delta has just been written and the index is not yet published, `pending = snapshot files - covered` is non-empty, and the query exactly scores the pending files (`birth_version=u64::MAX`) to keep new rows visible;
- when the index is unavailable (dropped/deferred), coverage does not match, or the mutation chain is corrupt, it falls back to exact scan — correctness first;
- `LAKESOUL_VECTOR_QUERY_TRACE=1` prints per-query `clusters / query_clusters / block_reads / lazy_loads / candidates` plus fallback reasons, for diagnosing performance issues.

### 10.4 Window design for batch queries

- at most `query_window` (default 256) queries per call; beyond that the call is split into multiple windows executed sequentially;
- within a window, probes run in parallel grouped by bucket/file, reusing one snapshot, index and FastScan block;
- `io_concurrency` (default 8) bounds concurrent object/block reads, and `memory_bytes` (default 128 MiB) bounds transient memory;
- in this way batch amortizes shard resolution and scheduling while keeping memory bounded.

## 11. IVF + RaBitQ implementation details and optimizations

### 11.1 Build phase

```text
read shard data → sampled/streaming k-means (nlist centroids)
  → rotate each vector (FhtKac / Matrix)
  → nearest-centroid assignment
  → quantization:
       1-bit binary code (FastScan coarse estimate)
       ex-code: total_bits-1 bits/dim (candidate refinement)
       per-vector factors: f_add / f_rescale / f_error / f_add_ex / f_rescale_ex
  → write base segment per cluster; incrementally write delta segments
```

- `total_bits` is the space/recall knob: 1 bit is fastest but has low recall, 3 is the knee, 7 is the production default, 8/9 have diminishing returns;
- the rotator uses FhtKac (fast Hadamard transform) or Matrix; query and build must use the same rotator/seed;
- `padded_dim` guarantees SIMD alignment; the selector stores **rotated + padded** centroids, so local maintenance that needs raw-space means must inverse-transform/recompute.

### 11.2 FastScan and refinement

- vectors within each cluster are packed **32 at a time**, with binary codes and factor arrays stored contiguously for AVX-512 batch accumulation;
- stage 1 estimates distances with 1-bit codes and prunes candidates below the current top-k lower bound directly;
- candidates that pass pruning then read ex-codes for a more precise estimate; in `exact` mode, raw vectors are read back for re-ranking;
- diagnostics (`clusters_probed / vectors_scanned / estimated / skipped_by_lower_bound / extended_evaluations`) quantify the benefit of each stage.

### 11.3 Query-side optimizations

| Optimization | Method | Effect/boundary |
|---|---|---|
| on-demand cluster loading | load only the probed clusters; centroids stay resident | avoids loading the full index; multi-segment clusters need merging |
| two-level cache | L1 core resident + L2 immutable segment mmap zero-copy | 2× hot-query throughput; requires local SSD cache covering the index |
| 32-wide FastScan | SIMD batch coarse estimation | the main compute optimization, limited by memory bandwidth |
| lower-bound pruning | stage 1 skips anything below the heap lower bound | reduces ex-code reads and refinement |
| batch windows | reuse snapshot/index/block, amortize scheduling | higher throughput, single-query latency unchanged |
| candidate union/dedup | dedupe by key + birth_version | correct results across clusters/shards |
| uncovered-file scoring | exact computation for pending files | freshness while the index is built asynchronously |
| exact rerank | read candidate vectors back for re-ranking | high recall, but a single query is ~3–10× slower |

### 11.4 Cache design highlights (see Section 5 for details)

- **L1**: cluster cache (invalidated by commit_id, singleflight, byte-wise LRU), snapshot, decoded block, block source/handles;
- **L2**: the index segment cache controlled by `LAKESOUL_INDEX_SSD_BYTES`, caching whole files, read via mmap, written via atomic rename, evicted by LRU;
- **L3**: object store; `_vector_index/` reads bypass the data-lake page cache, avoiding one-shot cold shards polluting the cache budget;
- the cache only affects speed: a miss/corruption at any tier falls back to the next tier, and the object store is always the single source of truth.

### 11.5 upsert/compaction-side optimizations

- incremental builds read only new files and do not rewrite history;
- layout publication within the same generation replaces only a few cluster segments;
- balance-aware rebalance performs paired split/merge within one commit, preserving nlist so the probe budget under a fixed nprobe is not diluted;
- encoded repack packs under the same codebook, applies mutations and clears the chain, making old generations GC-able and bounding the object count;
- GC reclaims only old generations before keep+grace, and reclaims a selector when no commit references it.

## 12. Measurements and tuning cheat sheet

| Scenario | Recommendation |
|---|---|
| low latency/high throughput | `rerank='index'`, tune `nprobe` starting from 32–64; L2 cache ≥ index bytes |
| high recall | increase `nprobe`, `total_bits`, or use `rerank='exact'` + `exact_overfetch` |
| write/update heavy | enable `rebuild_mode=auto`, set sensible `max_delta_ratio` and `shard_max_delta_ratio`; periodic repack |
| uniform drift | rely on the shard-level `shard_max_delta_ratio` (default 0.1, can be lowered to 0.02–0.05) |
| object count growth | `LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS` (default 8) auto repack + GC |
| verify query path | `LAKESOUL_VECTOR_QUERY_TRACE=1` to see fallbacks; after a write reopen the session or set `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0` |

For the query interface and SQL syntax see the [API reference](api.md), for cache/index parameters see [Configuration](configuration.md), and for measured numbers see [Benchmarks](benchmarks.md).

## Related documents

- [Quick start](quickstart.md): create tables, write, Python / SQL / pgwire queries;
- [API reference](api.md): complete interfaces, index build/drop, read leases and tombstone semantics;
- [Configuration](configuration.md): index parameters, cache budgets and block tuning;
- [Benchmarks](benchmarks.md): measured numbers for index-only / exact, single query / batch.
