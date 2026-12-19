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

At read time the layout is chosen automatically: for a single-segment cluster whose file is in the local L2, FastScan binary codes, key bytes, the four f32 scalar columns and candidate ex bytes are sliced zero-copy from the mmap (keys use a 4-byte offset table per vector; scalar columns read unaligned little-endian f32; only the small per-batch f32 params are copied into aligned buffers), and version/birth use uniform scalars; for multi-segment (base + delta) clusters, or when the file is not in L2, the whole segment is decoded resident. Correctness does not depend on the cache. The centroid selector of the whole shard is written to the content-addressed `_selectors/<sha256>.bin`, referenced by the index header (v3); an old index header without that reference falls back to the fixed `selector_v1.bin`.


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

All of these build actions happen during **index catch-up or an explicit build**; the data write path commits data only and never builds an index:

- **base segment** (`segment_version = 0`): one per cluster, containing the centroid and the initial vectors; a rebuild writes a fresh set of base segments;
- **delta segment** (`segment_version = max + 1`): contains only newly added vectors and is merged with the base at query time;
- **fresh build**: when there is no base, re-read all active files of the shard, train centroids with K-Means, quantize in a streaming fashion and write the base;
- **incremental build (catch-up)**: read only the base centroids, rotate new vectors → find the nearest centroid → quantize → flush as delta;
- **rebuild**: re-read all active files of the shard, retrain centroids, write a brand-new base, move to a new generation and clear the mutation chain; the old generation is reclaimed by GC.

### 3.4 Automatic rebuild and on-demand cluster loading

With `rebuild_mode = "auto"` (the default) the maintenance process evaluates drift during **catch-up/build**, not on every data write:

- **worker-maintained tables** (the default whenever `vector_index_columns` is declared) use the **mutation-chain ratio**: keys changed since the last retrain / live keys > `shard_max_delta_ratio` (default 0.1) retrains the whole shard. Local folding never clears the chain, so the drift signal survives;
- **when the shard threshold is disabled** (`shard_max_delta_ratio=0`), the per-cluster `delta_vectors / base_vectors > max_delta_ratio` (default 1.0) remains as a fallback;
- `rebuild_mode = "none"` only appends deltas and never retrains.

**On-demand cluster loading**: a query loads only the clusters it actually probes (centroids stay resident; cluster data is read on demand), avoiding loading the full index for every query. There is no eager/lazy switch; shards always load lazily. If the file of a single-segment cluster is already in the shared index disk cache (`SegmentByteCache`), FastScan binary codes, key bytes, the four f32 scalar columns and candidate ex are read zero-copy from the mmap (keys use a compact offset table; scalar columns read unaligned; small batch f32 params are copied aligned); multi-segment (base + delta) clusters, or clusters that miss the cache, are decoded whole resident.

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
- **format-independent candidate scoring**: exact re-rank consumes stored vectors through the LakeSoul IO candidate-row reader. Single-query reads resolve sparse candidate rows in one sorted row-selection scan and deliberately avoid expanding them into full logical blocks; multi-query batches reuse cached decoded blocks and coalesce physically adjacent cache misses into one bounded scan (up to the block fill byte budget), so adjacent logical blocks do not repeatedly decode the same Vortex chunk or Parquet page. Vector code never branches on the file format;
- **pk IN filter (fallback)**: candidates are encoded as `pk IN (...)` and injected into the scan, which merge-on-read then reads (for composite primary keys this is the Cartesian product of per-column INs; correctness is guaranteed by merge);
- **merge-on-read**: multiple versions of the same primary key are merged keeping the latest, CDC delete tombstones are filtered out, and the latest row is finally returned.

### 4.6 Batch queries

The native batch entry point executes in **bounded windows**: a single call processes at most `query_window` (default 1024 for local exact re-rank, 256 for index-only and distributed workers) queries, probes in parallel within a window grouped by bucket/file, reuses one snapshot, index and FastScan block, and then merges the global top-k. Exact scoring touches most of the candidate vector column on wide datasets, so a larger local window avoids repeatedly scanning the same data files for every 256 queries; the window is automatically halved until it fits `memory_bytes` (default 128 MiB), which bounds transient memory. `io_concurrency` (default 8) bounds concurrent object/block reads. Queries beyond the window are split into multiple windows executed sequentially, rather than one SQL statement each.

**Exact optimization targets** (to be verified on the benchmark datasets; these are goals, not measurements): exact batch QPS 2–4× higher on Deep/GIST-sized tables where candidate reads touch nearly the whole vector column per 256-query window, while keeping the same `memory_bytes` ceiling; single-query exact removes intermediate Arrow/per-row materialisation and must not regress p50/p99; and all Parquet/Vortex, CDC, upsert and snapshot semantics remain byte-for-byte result compatible. Full benchmark validation should compare same-query window counts, decoded bytes, object-store reads, peak RSS, and returned IDs/distances against the baseline.

**Local A/B validation snapshot** (2026-12-18; synthetic 300k × 960 Vortex table, 1024 queries, `top_k=10`, 256 MiB decoded-block cache, 1 GiB index/page cache, local files, `test-fast` Python extension): changing the window from 256 to 1024 moved median batch QPS from 316 to 735 (**2.33×**) while `VmHWM` stayed at 829 → 828 MiB and all returned Top-10 IDs matched. Single-query exact (`top_k=100`, 100 queries) measured a 153 ms cold first query, 19.1 ms p50 and 26.1 ms p99. These local synthetic numbers are not a replacement for the standard MinIO SIFT/GIST/Deep/GloVe benchmark; use the same-query baseline comparison for release claims.

## 5. Caching (in depth)

The vector cache is **in-process** and divided into three tiers:

| Tier | Content | Medium | Role |
|---|---|---|---|
| L1 | cluster cache (on-demand loaded clusters), query snapshots, block source / file handles | process memory | zero parsing/zero IO for hot queries |
| L2 | index segment cache + PK locator indexes (`<root>/index-cache`), disk-backed decoded blocks (`<root>/blocks`, mmap/page cache), data pages (`<root>/pages`) | local SSD under `LAKESOUL_CACHE_PATH` | vector L2: index segments are mmap'd on a hit, core resident + ex zero-copy; decoded blocks are mmap'd via page cache |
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

L1 consists of several sub-caches, all inside the process, sharing an internal adaptive budget (40% of machine/cgroup memory, clamped to 1–32 GiB) and evicted by byte-weighted LRU.

**cluster cache**

- the lazy cluster cache is sharded (64 byte-weighted LRU shards) and caches only the cluster metadata a query actually probes; mapped binary codes/keys/scalar columns/ex payload remain in the segment mmap and are not copied into heap;
- the key is `(store namespace token, index prefix, commit_id, cluster id)`. The namespace token is stable for one `ObjectStore` allocation and prevents two stores with the same prefix from sharing entries;
- `commit_id` is part of the key: when the commit advances (incremental commit, rebuild, recreate after drop), old entries no longer hit and are reloaded under the new commit;
- concurrent misses use singleflight, so concurrent queries for the same key load only once;
- an eager fallback shard cache (moka weighted LRU) exists only for shards that cannot be opened lazily; snapshot caching skips entries containing eager shards so it cannot pin a full decoded index;
- on a hit, neither an object store read nor a reader lease is needed.

**snapshot, decoded block and handles**

- **query snapshot / provider**: the DataFusion-side snapshot shard cache (at most 2 entries) reuses the resolution result within the same query plan; table metadata additionally has a freshness window controlled by `LAKESOUL_METADATA_TTL_MS` (disabled by default); `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0` disables the snapshot cache;
- **decoded block cache**: exact candidate blocks live in the generic disk-backed cache under `<LAKESOUL_CACHE_PATH>/blocks`, keyed by store identity + file identity + field + block layout; a hit mmaps the block through the page cache (no anonymous per-block LRU), with capacity from the vector block budget (`LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`);
- **block source / file handles**: `VectorBlockSource` open results are cached by data file + column layout (at most 16; `LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE=0` disables it); Vortex file handles and primary-key row indexes are cached by `(store identity, file path)`; data files are immutable, so no invalidation is needed.

**L1 budget**

The internal adaptive budget is cut as follows (these are implementation defaults, not a new env variable):

```text
internal adaptive budget (40% of machine/cgroup memory, 1–32 GiB)
  ├─ cluster metadata budget               ≈90%   (overridable via LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES)
  ├─ snapshot budget                       ≈90%   (shares shard Arcs; overridable via LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES)
  ├─ decoded-block disk budget             ≈10%   (capacity under <root>/blocks; overridable via LAKESOUL_VECTOR_BLOCK_CACHE_BYTES)
  └─ query work                            bounded separately by LAKESOUL_VECTOR_QUERY_BUDGET_BYTES (default: internal adaptive budget)
```

The cluster and snapshot budgets intentionally overlap because snapshot entries reference the same shard handles; decoded blocks are a disk budget rather than anonymous heap. Explicit `LAKESOUL_CACHE=0` disables every disk tier (pages, index-cache, blocks) and zeroes cache budgets while keeping the query working-set budget.

### 5.2 L2: index segment cache (enable in production)

Index segments are immutable files; once cached on local SSD, an on-demand cluster can be mmap'd directly instead of downloading the whole segment from the object store every time. This is the prerequisite for zero-copy binary codes/keys/scalars/ex access, and it is the vector L2.

- the cache granularity is one immutable segment file (also shared with small index artifacts read through `IndexStore`), not a 4 MiB data page;
- L2 capacity is controlled by `LAKESOUL_INDEX_SSD_BYTES`: **1GiB** by default (unless explicitly set); `0` disables it. The directory is `<LAKESOUL_CACHE_PATH>/index-cache` (the single shared cache root), and the budget is shared with PK locator mmap indexes. This budget is separate from the data-page DiskCache (`LAKESOUL_CACHE` / `LAKESOUL_CACHE_SIZE`); explicit `LAKESOUL_CACHE=0` disables all disk tiers;
- the number of retained `mmap`s is bounded by default (LRU limit 4096, overridable via `LAKESOUL_SEGMENT_MAPPING_LIMIT` within 64..16384). The byte budget alone is unsafe: a 1GiB cache holding many small (~15KB) IVF segments would retain tens of thousands of mappings, possibly exhausting `vm.max_map_count` (commonly 65530), after which any allocation needing a new mapping fails; evicted mappings are re-established on demand next time;
- the build phase writes segments into this cache synchronously; on reads it prefers to mmap the local file, and falls back to the object store on a miss; segment fills use 2Q admission (second touch) over a shared byte-weighted LRU;
- single-segment cluster with a file hit: binary codes, keys, the four f32 scalar columns and candidate ex are sliced zero-copy from the mmap (keys via a 4-byte offset table; scalar columns read unaligned little-endian values; only small per-batch f32 params are copied aligned), version/birth use uniform scalars; multi-segment (base + delta) clusters, or a file miss: the whole segment is decoded resident;
- write path: temporary file → atomic `rename`; eviction deletes the local file; the shared directory is trimmed to the byte budget at startup and existing files are adopted lazily on access;
- capacity recommendation ≥ index bytes (GIST 883MB, Deep 1.50GB). When insufficient, the excess goes resident and QPS drops.

The cache only affects the read path, not correctness: a missing, corrupt or checksum-failing file falls back to resident decoding.

### 5.3 L3: object store and page-cache bypass

The object store is the single source of truth. Index reads bypass the data lake's generic page cache:

- reads of index segments under `_vector_index/` **bypass the read-through page cache** (matched by path segment) and go directly to the inner store: these objects are read only once per cold shard, so caching them only adds one HEAD + one local page write; local persistent caching is handled by the shared index disk cache (`SegmentByteCache`) described above;
- exact candidate row reads go through the **raw store alias**: candidates are many one-shot small range reads, so they read the object store directly and do no data-page-cache accounting; decoded candidate blocks enter the disk-backed decoded-block cache under `<root>/blocks` (mmap through the kernel page cache); for cache configuration see [Configuration](configuration.md).
- reads of ordinary (non-vector) data files still go through the data-page cache (`<LAKESOUL_CACHE_PATH>/pages`), so the vector index bypass does not affect the cache budget of other lakehouse queries; PK locator mmap indexes share the index cache budget instead of the data-page budget.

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
- **drop tombstone**: `drop_vector_index` deletes only the derived index. By default it removes the declaration; when the declaration is kept, `vector_index_available=false` and the planner automatically falls back to a normal scan. drop writes a tombstone to prevent old writers from rebuilding, and bumps `vector_index_epoch` to invalidate metadata/snapshot/L1/lazy caches; physical cleanup waits for the grace period and active read leases to be released, registers every removed object as a retired GC-registry tombstone before deleting it and acknowledges it afterwards (and `gc_dropped_vector_index_objects` repeats both phases on retry). The publication trigger rejects vector commits into a dropped prefix and, once the prefix tombstone is cleared, any publication reference to a retired segment/pack object name (packed byte-range references normalize to their object name); data files and the lakehouse write/commit path are untouched.
- **GC**: object reclamation is registry-backed. Every vector publication registers its segment/pack object names in `vector_gc_object_registry`; the unified worker's automatic GC retires old-generation objects, waits for pins/leases and grace, deletes them and acknowledges the tombstones; `DROP VECTOR INDEX` cleanup registers its own removals (see the drop-tombstone bullet). Same-generation replacements stay unreclaimable until a generation switch, and long runs can exceed the history budget and defer reclaim; the unified worker reclaims automatically once a generation switch releases the objects, and no manual GC command remains (see [Upsert and compaction](upsert-compaction.md)). Content-addressed selector GC and unpublished build-output rollback register every removed object as a retired+deleted tombstone (and defer the deletion when the registry is not provisioned); `DROP TABLE` / `DROP PARTITION` retire and acknowledge every registry row under the removed path in the same metadata transaction through owner-owned `SECURITY DEFINER` delete triggers on `table_info` / `partition_info` (so tenant DDL needs no registry privileges while the registry stays owner-only), leaving object files to the native directory cleanup. Legacy direct vector GC (`gc_vector_index`, `table.gc_vector_index_objects`) is disabled; `LAKESOUL_INDEX_GC_EVERY` only amortizes the text-index write-path GC.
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
| v2 segment + on-demand loading | FastScan codes, keys, f32 scalar columns and candidate ex are mmap'd zero-copy from local L2; only small metadata/params stay in L1; hot-query throughput improvement is measured historically (~2×) | requires local index cache coverage; multi-segment clusters remain resident |
| two-level vector cache + `_vector_index`/candidate-block IO bypassing the page cache | no duplicate caching, no squeezing of the data-lake cache budget, predictable cold-start and hot-query behavior | caches are in-process, not shared across nodes/processes; a restart requires re-warming |

## 8. Deployment and tuning recommendations

### 8.1 Cache capacity

| Cache | Recommendation | Rationale |
|---|---|---|
| index segment cache (`LAKESOUL_INDEX_SSD_BYTES`, a separate budget) | ≥ index bytes (GIST 883MB, Deep 1.50GB), at least covering hot shards | only a file hit gives core-resident + ex zero-copy; without it everything is resident, and GIST drops from 154 to 44 QPS |
| process/query memory (`LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`, default internal adaptive budget) | the historical 512MiB measurement was enough for GIST; for Deep, ≥1GiB was faster | GIST's core is small, and 256MiB already gives about 151 QPS; Deep 256MiB 87.6 → 1GiB 128.0 → 2GiB 145.8 QPS (historical benchmark before mmap views) |
| cold start | warm up with representative queries or pre-fill the index cache | the first query reads resident, so cold-start latency is significantly higher |

### 8.2 Index parameters

- `sample_per_centroid`: training vectors per IVF centroid (default 64); the effective reservoir is `min(shard_rows, nlist × sample_per_centroid)`. Raise to 128/256 for high-dimensional or recall-sensitive shards; unlike a fixed per-shard sample size, this scales with nlist and still works when shard row counts are unknown.
- `total_bits`: 1 bit is fastest but has low recall; 3 is the space/recall knee; 7 is the production default; 8/9 have diminishing returns and a larger index (Deep 9 bit 1.8GB exceeds L2).
- `nprobe`: the main recall knob. GloVe 512, SIFT 64, GIST 64, Deep 32 can serve as starting points; batch scenarios can trade a smaller nprobe for throughput.
- `exact`: enable when higher recall is needed; the row lookup makes a single query about 48–57ms, 3–10× that of index-only.

### 8.3 Query shape

- batch submits a whole batch of queries at once, amortizing shard resolution and scheduling; reusing a session for single queries keeps the snapshot and caches warm.
- index-only does not read vector columns by default; for exact, a larger `exact_overfetch` gives higher recall and reads more candidate rows.


## 9. Write, upsert and compaction architecture

The vector index is a **sidecar built after the fact**: the write path only commits data, and a background maintenance process (or an explicit build) publishes coverage later. See [Upsert and compaction](upsert-compaction.md) for the full lifecycle; the figure below is the corresponding data flow and state machine:

![The commit-first, index-later lifecycle: the write path only commits data files and metadata; a worker reconciles and enqueues work, then catches up by building delta segments and publishing the source proof; it folds local clusters and retrains on the mutation-chain ratio; queries still return exact top-k while the index is missing or behind](/img/vector-upsert-lifecycle.en.svg)

### 9.1 Write and build: two phases, five states

| Phase | Who runs it | What it does | Artefact | Failure/retry semantics |
|---|---|---|---|---|
| ① Data commit (sync) | Writer (SQL/Python/pgwire/DataFusion writer) | Write immutable data files + commit a data commit | data files + data commit | data lands first; **the write path builds no index**, and an index failure never rolls data back |
| ② Reconcile and enqueue (async) | Maintenance worker | Compare `desired_source_version` / `completed_source_version`, index epoch and the data frontier; `enqueue_maintenance` when behind | maintenance-queue row | idempotent; duplicate requests are merged |
| ③ Catch-up | Unified worker (`lakesoul index_maintenance`) / explicit build | Read uncovered files → rotate → nearest centroid → quantize → staging delta segments | staging under `_builds/<lease>/` | build failures affect the index only and can be retried; staging orphans are reclaimed by GC |
| ④ Publish (CAS) | Same as above | Write `index_commit` + `index_source_snapshot` (source proof) in one transaction | new commit row | conflict → re-resolve and retry; old commits are never overwritten |
| ⑤ Query visibility | Query | The next `resolve` sees the new commit; active files not covered by that commit are exactly scored by the reader | commit_id | old commits stay readable within lease/grace, enabling rollback |

Key point: **data files are immutable, index objects are immutable, and the catalog commit is the only visibility switch**. Upsert on the index side is therefore not an in-place update but "append a delta + update the mutation mask + publish a new commit", and **data commit and index readiness do not depend on each other**.

> Explicit Python vector builds use the same proof-capture primitives: `table.build_vector_index()` and a **partition-scoped** `rebuild_vector_index(partition_desc=...)` go through the per-shard builder, which captures the coherent source snapshot, uses the canonical metadata shard prefix, publishes `index_commit` + `index_source_snapshot` atomically, and refreshes proofs for untouched shards whose partition snapshot advanced. A **full-table** `rebuild_vector_index()`, `REINDEX TABLE` and the maintenance worker retrain and publish proofs with an epoch bump. Only direct low-level shard-builder calls without metadata table identity remain coverage-only.

### 9.2 How base / delta / mutation cooperate

- **base segment** (`segment_version=0`): one per cluster, containing the centroid and the initial vectors;
- **delta segment** (`segment_version>0`): contains only newly written/updated vectors, appended to the corresponding cluster;
- **mutation chain**: records the keys that were upserted/deleted and their revisions. It has two uses: building the query-time visibility mask, and acting as the drift signal for full-shard retraining:

```text
visible(key) = no such key in mutation
               or seg.birth_version >= mutation.latest_revision(key)
```

- multiple physical copies of the same key are deduplicated by `(key, birth_version)`, keeping the copy with the larger `birth_version`;
- when the mutation chain is corrupt or unreadable, the query falls back to an exact scan and never returns results containing deleted keys;
- same-generation consolidation **never** clears the mutation chain — only a retrain does, which is what makes the retrain cadence track real drift.

### 9.3 Local compaction: folding clusters inside one generation

![One local compaction: cluster C7's base segment and two delta segments (segK=3) are folded into one v0 segment (segK=1) inside the same generation — read base and deltas, apply the mutation chain, pick each key's newest vector by source rank, re-encode; the publish replaces only C7's segment list, other clusters keep their segments, and every cluster folded in the round goes into one pack object](/img/vector-compaction-fold.en.svg)

For worker-maintained tables the unified maintenance executor replaces a cluster's delta run with one same-codebook segment **without retraining centroids and without changing the generation**:

1. Read the cluster's base and all deltas (bounded by the `max_segments` budget);
2. Apply the durable mutation chain so every key resolves to its newest version;
3. Take each key's newest vector in segment order (source rank);
4. Re-encode one v0 base segment with the same codebook;
5. Pack every cluster folded in this round into **one pack object**;
6. Publish by **atomic layout replacement**: only the touched clusters' segment lists change, **untouched clusters keep their old segments**;
7. Old segments are not deleted immediately; they wait for a generation switch + read-lease release + grace, then GC reclaims them.

Consolidation is **claim-driven**: the unified worker reclaims a claim carrying `CONSOLIDATE`. The built-in maintenance preset spends the claim on **bounded encoded-run replacement**: at most 8 shards, 4 encoded runs and a 20 s deadline per claim, each run bounded by 32 MiB / 32k rows / 4 MiB keys. All runs admitted for the same cut are published by **one atomic replacement commit** (one CID) under the exact cut pin and claim staging; a corrupt run, budget overflow, length mismatch or lost pin defers the whole batch, so no partial CID is published. The claim receipt keeps a durable cursor (`resume_after`, `pass_has_debt`) that the next claim resumes from, and a claim that published physical work completes only `CONSOLIDATE`, yielding `INDEX_CATCHUP` to the next reconciliation pass. New data versions are enqueued by reconciliation; there is no separate trigger command. Clusters without deltas and data files stay untouched.

> Cluster split / merge / boundary reassignment and the automatic generation repack prototype are **not part of the shipped maintenance path**. When the centroid distribution itself must change, use the retrain path in 9.4 (or `REINDEX TABLE`).

### 9.4 When a full-shard retrain (new generation) is required

| Trigger | Condition | Action | Impact |
|---|---|---|---|
| worker-maintained ratio retrain | keys changed since the last retrain / live keys > `shard_max_delta_ratio` (default 0.1, 0 disables) | full-shard retrain: re-read active files, re-run k-means, new generation, clear the mutation chain | fixes global drift; same-generation consolidation keeps the chain, so the signal survives |
| per-cluster fallback | any cluster `delta/base > max_delta_ratio` (default 1.0) | full-shard rebuild | only when `shard_max_delta_ratio=0` disables the shard threshold |
| explicit operations | `REINDEX TABLE` / `rebuild_vector_index()` | retrain and publish immediately | no worker wait; good for immediate online repair |

### 9.5 The three kinds of "rewrite"

| Kind | Retrains? | Generation | Cost | Use |
|---|---|---|---|---|
| local fold (LIRE fallback) | No, same codebook | unchanged | Low (only touched clusters are rewritten) | merge segments, apply mutations, keep segK near a constant; fallback when `shard_max_delta_ratio=0` disables the bounded shard policy |
| bounded encoded-run replacement (built-in maintenance preset) | No, same codebook | unchanged | Low–medium (a cluster's delta run becomes one segment; one atomic same-cut publication per batch) | same-generation debt under automatic maintenance; see [Upsert and compaction](upsert-compaction.md) 4.5 |
| retrain (rebuild) | Yes, k-means + requantization | +1 | High (reads all shard data) | drift repair, quality degradation, configuration changes, over-long mutation chains |

In the 1000-round SIFT run (100k → 600k rows) the shard was retrained 46 times (about every 21 rounds), and periodic GC (a historical direct sweep before the unified worker) held the index bucket at a 240–880 MB plateau; see [Benchmarks](benchmarks.md) for the numbers and how to reproduce them.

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
4. **Coverage decision**: take `vector_index_available` and the commit's `covered_files`; active files not covered by that commit are exactly scored by the reader, and the "skip candidate verification" shortcut is enabled only with complete coverage; when the index is unusable the whole query falls back to an exact scan;
5. **Probing**: the selector picks the `nprobe` nearest clusters; cluster data is loaded on demand (L1 hit → L2 mmap → L3 object store);
6. **FastScan**: 32 vectors per batch for 1-bit coarse estimation, then lower-bound pruning and ex-code refinement for candidates;
7. **Merge and row lookup**: dedupe across shards by `IndexKey` (keep the larger `birth_version`) → mutation mask → pk locator to locate rows → merge-on-read → index-only ranking or exact re-ranking → global top-k.

### 10.3 Boundary between native batch and fallback

- A query first `resolve`s to one index commit, and **the index only covers the files of that commit**; active files this query sees that the commit does not cover are exactly scored by the reader per request (`birth_version=u64::MAX`), so a lagging index never misses newly committed rows;
- The "skip candidate verification" shortcut (`can_skip_candidate_verification` / `can_skip_verification`) applies only when coverage is **complete**, there is no CDC column and the mutation chain is empty; with pending files the verification stays on and recovers missed candidates;
- A CDC batch is admitted only when every shard commit has a verified source proof with `visibility_complete` and `cdc_visibility_complete`; index-only ranking uses the CDC-aware index, while exact re-rank reads candidate rows through the native merge-on-read reader so CDC delete tombstones are never returned;
- When the index is unavailable (dropped/never published), the epoch/guard disagrees, the mutation chain is corrupt, or the primary-key schema (`key_kind`) changed, the planner/reader falls back to an exact scan — correctness first;
- `LAKESOUL_VECTOR_QUERY_TRACE=1` prints per-query `clusters / query_clusters / block_reads / lazy_loads / candidates` plus fallback reasons, for diagnosing performance issues.

### 10.4 Window design for batch queries

- at most `query_window` queries per call (default 1024 for local exact re-rank, 256 for index-only and distributed workers); beyond that the call is split into multiple windows executed sequentially;
- exact windows are reduced automatically to fit `memory_bytes`, so a larger window never raises the per-call memory ceiling; distributed workers keep the 256-query wire window;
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
| two-level cache | L1 metadata + L2 immutable segment mmap views | measured ~2× hot-query throughput historically; requires local SSD cache covering the index |
| 32-wide FastScan | SIMD batch coarse estimation | the main compute optimization, limited by memory bandwidth |
| lower-bound pruning | stage 1 skips anything below the heap lower bound | reduces ex-code reads and refinement |
| batch windows | reuse snapshot/index/block, amortize scheduling | higher throughput, single-query latency unchanged |
| candidate union/dedup | dedupe by key + birth_version | correct results across clusters/shards |
| uncovered-file scoring | exact computation for pending files | freshness while the index is built asynchronously |
| exact rerank | read candidate vectors back for re-ranking | high recall, but a single query is ~3–10× slower |

### 11.4 Cache design highlights (see Section 5 for details)

- **L1**: cluster cache (invalidated by commit_id, singleflight, byte-wise LRU), snapshot, block source/handles;
- **L2**: `<root>/index-cache` — the index segment cache and PK locator indexes controlled by `LAKESOUL_INDEX_SSD_BYTES` (independent of `LAKESOUL_CACHE_SIZE`), read via mmap, written via atomic rename, evicted by LRU; `<root>/blocks` — generic disk-backed decoded-block cache (mmap through the page cache, vector block budget); `<root>/pages` — data-page cache (`LAKESOUL_CACHE` / `LAKESOUL_CACHE_SIZE`);
- **L3**: object store; `_vector_index/` reads bypass the data-lake page cache, avoiding one-shot cold shards polluting the cache budget;
- the cache only affects speed: a miss/corruption at any tier falls back to the next tier, and the object store is always the single source of truth.

### 11.5 upsert/compaction-side optimizations

- **Zero index cost on the write path**: a data commit writes files and metadata only; the maintenance worker builds the index afterwards;
- Catch-up reads only uncovered files and never rewrites history; the source proof makes it repeatable, concurrent-safe and crash-retryable;
- Same-generation consolidation replaces only the touched clusters' segments (bounded encoded-run replacement with one atomic same-cut publication per batch; local fold only as the `shard_max_delta_ratio=0` fallback), cutting object count and write amplification;
- Retraining is triggered by the mutation-chain ratio so same-generation consolidation cannot swallow the drift signal; the cost scales with the change ratio, not the dataset size;
- Bounded consolidation: the built-in maintenance preset replaces at most 4 encoded delta runs across 8 shards per claim, and each run is capped at 32 MiB / 32k rows; local fold rewrites only clusters that received deltas, so a claim finishes inside its lease;
- GC reclaims old-generation objects only after keep+grace, and a selector only when no commit references it; automatic reclaim is bounded by the history budget, so long runs may defer until a generation switch, which the unified worker handles automatically (no manual GC command).

## 12. Measurements and tuning cheat sheet

| Scenario | Recommendation |
|---|---|
| low latency/high throughput | `rerank='index'`, tune `nprobe` starting from 32–64; L2 cache ≥ index bytes |
| high recall | increase `nprobe`, `total_bits`, or use `rerank='exact'` + `exact_overfetch` |
| write/update heavy | keep `lakesoul index_maintenance` resident; lower `shard_max_delta_ratio` when needed |
| uniform drift | rely on the shard-level `shard_max_delta_ratio` (default 0.1, can be lowered to 0.02–0.05) |
| object count/bucket growth | automatic GC runs in `lakesoul index_maintenance`; check its registry/lease deferrals and history budget |
| index never becomes usable | check `lease_owner` / `pending_*` in `lakesoul index_maintenance --stats` and that the worker role may publish; confirm `index_maintenance` is not `off` |
| verify query path | `LAKESOUL_VECTOR_QUERY_TRACE=1` to see fallbacks; after a write reopen the session or set `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0` |

For the query interface and SQL syntax see the [API reference](api.md), for cache/index parameters see [Configuration](configuration.md), for measured numbers see [Benchmarks](benchmarks.md), and for maintenance/GC operations see [Upsert and compaction](upsert-compaction.md).

## Related documents

- [Quick start](quickstart.md): create tables, write, Python / SQL / pgwire queries;
- [API reference](api.md): complete interfaces, index build/drop, read leases and tombstone semantics;
- [Configuration](configuration.md): index parameters, cache budgets and block tuning;
- [Benchmarks](benchmarks.md): measured numbers for index-only / exact, single query / batch.
