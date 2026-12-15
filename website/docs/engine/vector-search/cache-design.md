---
sidebar_position: 9
sidebar_label: Cache design
---

# Cache design (L1 / L2 / L3)

This page describes the three cache levels of LakeSoul vector search: process memory L1, the local-SSD index-segment cache L2 and the object store L3, including capacity control, eviction and mapping policy, cache keys and invalidation, process boundaries, diagnostics and capacity planning. See [IVF-RaBitQ build](ivf-rabitq-build.md) for construction and [Query optimization](query-optimization.md) for searches.

## 1. Layers at a glance

```text
L1  process memory
    ├── cluster cache: probed/loaded cluster cores (including ex pointers)
    ├── query snapshot cache: resolved shard/segment/availability snapshot
    └── decoded blocks: vectors decoded block-wise during exact re-rank
L2  local SSD
    └── index segment cache: whole immutable segment files (core + ex)
L3  object store
    └── data files + _vector_index/... (the only source of truth)
```

![Vector search L1/L2/L3 read path](/img/vector-cache-read-path.en.svg)

### 1.1 Three boundaries to remember

1. **Caches are not the source of truth.** L1 and L2 cache only published, immutable index/read results; actual visibility is decided by `index_commit`, `index_source_snapshot`, epoch/guard and the LakeSoul data snapshot in PostgreSQL.
2. **Caches never bypass lakehouse semantics.** Even on a cache hit, results must still follow the current table snapshot, primary-key merge-on-read, CDC delete tombstones and filter predicates; a hit must never resurrect a deleted row.
3. **A cache miss is a normal path.** Cold starts, head changes, eviction, process restarts or an object-store bucket switch all cause misses. A miss only adds fallback and decoding cost; it never changes the result.

### 1.2 Actual query path

A `search` / `search_batch` call roughly performs the following:

1. **Resolve the snapshot**: read the current table/index head and validate the source proof, epoch, covered files and read lease; reuse the resolved result on a snapshot-cache hit.
2. **Load candidate clusters**: check the process-memory L1 cluster cache first; on a hit, run IVF probing directly.
3. **Read segments**: on an L1 miss, check the local-SSD L2 immutable segment cache; on an L2 hit, decode only the necessary core into L1 and read the v2 segment's ex region as an offset slice.
4. **Object-store fallback**: on an L2 miss, read the segment/sidecar from L3, verify it, fill L2 through a temporary file and atomic rename, then build the L1 resident data.
5. **Process results**: ANN produces candidate primary keys; with `rerank=exact`, read the raw vector column and exactly re-rank through the decoded-block cache; when coverage is incomplete, score the uncovered files exactly.

```text
snapshot/head validation
       │
       ├─ snapshot cache hit ───────┐
       └─ miss → PostgreSQL/proof ──┘
                    │
       L1 cluster cache hit? ── yes → IVF probe
                    │ no
       L2 immutable segment hit? ── yes → decode core → IVF probe
                    │ no
       L3 object store → verify → atomically fill L2 → L1 → IVF probe
                    │
       candidate keys → MOR/CDC/filter validation → exact rerank (optional) → top-k
```

Here "cache hit" and "index coverage" are different concepts: an L1/L2 hit only means the index objects were read quickly. If the current `index_commit` does not cover newly written data files, those uncovered files still require exact scoring.

### 1.3 Version changes, cache invalidation and GC

![Cache version invalidation and GC protection](/img/vector-cache-versioning.en.svg)

Cache keys do not hide mutable "current state" inside files. A new data commit or index commit changes the head token, so the snapshot cache is invalidated and revalidated. An old query that already holds an `index_read_lease`/pin can still safely read the old version; new queries read the new version.

An old segment is not deleted merely because a new version exists. It must simultaneously satisfy:

- no active read lease, pin or running query references it;
- `grace_seconds` has elapsed;
- it has been registered as retired in `vector_gc_object_registry`;
- deletion is acknowledged by writing `deleted_at` after the object is removed.

Registry tombstones preserve object identity and prevent a late old publisher from reusing a deleted segment/pack name. In other words: **caches can be evicted and old objects can be GC'd, but cache misses cannot bypass version fences and tombstones.**

### 1.4 Index metadata and version lookup

Vector indexes have three kinds of metadata, stored in PostgreSQL and the object store with different responsibilities:

| Location | Object | Purpose |
|---|---|---|
| `table_info.properties` | `vector_index_columns`, `vector_index_epoch`, `vector_index_available` | Declares indexed columns, the current epoch (drop/rebuild fence) and the planner switch for index availability |
| PostgreSQL `index_shard` | `shard_id`, `kind`, `index_prefix` | Maps a logical shard (table path + vector column + partition + hash bucket) to an integer `shard_id` |
| PostgreSQL `index_commit` | `commit_id`, `shard_id`, `generation`, `version`, `header`, `segments`, `covered_files`, `mutation_head`, `mutation_records`, `superseded_at` | Stores the index version and layout. `header` is the serialized `IndexHeader` (dim, metric, selector path, etc.); `segments` are segment descriptors; `covered_files` are the data files covered by this index version |
| PostgreSQL `index_source_snapshot` | keyed by `commit_id` | Stores the source proof: `table_id`, partition/column/bucket, `source_partition_version`, `index_epoch`, `schema_identity`, `codebook_id`, `visibility_complete`, the proof file list and `table_guard` |
| PostgreSQL `index_read_lease` / `index_lease` | `lease_id`, `commit_id`, `generation`, `version`, `expires_at`, etc. | Read protection for an exact `(prefix, commit_id)`; GC and drop must wait for lease release and grace |
| PostgreSQL `index_drop` / `vector_gc_object_registry` | prefix/object-name tombstones | Prevent an old publisher from recreating a dropped prefix or reusing a deleted object name |
| Object store `_vector_index/...` | immutable segment, pack, mutation/selector sidecar | The actual index bytes; object names are referenced by `segments`/`mutation_head`/`header.selector_path` |

**How a query locates a version:**

1. Read the table path, vector column configuration, `vector_index_epoch` and `vector_index_available` from `table_info`, and determine the data snapshot and active data files for this query;
2. Derive the index prefix from the files' partition descriptor, hash bucket and column name:
   `{table_path}/_vector_index/{column}/{partition_path}/{bucket}`;
   find the matching shard through `index_shard(kind='vector', index_prefix=...)`;
3. Resolve the current head on that shard:
   `index_commit WHERE shard_id=... ORDER BY generation DESC, version DESC LIMIT 1`;
   obtain `commit_id / generation / version / header / segments / covered_files / mutation_*`;
4. Read `index_source_snapshot` by `commit_id` and verify that the source proof, epoch, covered files, `table_guard` and current data snapshot match; on mismatch, unpublished index, drop or epoch mismatch, fall back to an exact scan;
5. Acquire an `index_read_lease`/pin for the matching `(prefix, commit_id)`; if a new commit arrives meanwhile, old queries keep reading the old version and new queries resolve the new head;
6. Read immutable index objects from the object store according to `header` and `segments`; object identity, version and checksums are still validated before reading.

Version identity has two layers:

- **Logical version**: `(generation, version)`. `generation` advances on a whole-shard rebuild/retrain; `version` is the commit sequence within one generation; the head is the first row ordered descending by both;
- **Exact identity**: `commit_id`. Pins/leases, source proofs and GC registration all key on `commit_id`; `superseded_at` marks an old commit replaced by a new head (it may still be referenced by old queries or retained history until read protection is released and GC reclaims it).

For troubleshooting, query the current head and proof directly:

```sql
SELECT s.index_prefix, c.commit_id, c.generation, c.version,
       c.superseded_at, p.source_partition_version, p.index_epoch, p.visibility_complete
FROM index_shard s
JOIN LATERAL (
  SELECT * FROM index_commit
  WHERE shard_id = s.shard_id
  ORDER BY generation DESC, version DESC LIMIT 1
) c ON true
LEFT JOIN index_source_snapshot p ON p.commit_id = c.commit_id
WHERE s.kind = 'vector' AND s.index_prefix = '<prefix>';
```

`session.explain(sql)` shows whether a query used `LakeSoulVectorSearchExec`; set `LAKESOUL_VECTOR_QUERY_TRACE=1` to see resolution/hit/fallback diagnostics; active `index_read_lease` rows directly show the `commit_id`, `generation` and `version` pinned by running queries.

## 2. L1: process memory

### 2.1 Cluster cache

- Caches the per-cluster query metadata (centroid); for a cached v2 segment, FastScan binary codes, key bytes and the four f32 scalar columns (`f_add_ex`/`f_rescale_ex`/`delta`/`vl`) are viewed zero-copy from the segment mmap (key locations use a 4-byte offset table per vector; scalar columns read little-endian values at arbitrary alignment), and only the small per-batch FastScan f32 parameters are copied into an aligned buffer; ex bytes are not resident; a single-segment cluster stores version/birth as uniform scalars instead of per-vector arrays;
- Multi-segment clusters (base + delta/local-rewrite segments) are merged during the query; the merged resident layout is cached, but correctness never depends on the cache;
- Capacity is bounded by the internal adaptive metadata budget (40% of machine/cgroup memory, clamped to 1–32 GiB, no public env knob); searches separately respect the query admission budget (`LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`, defaulting to that adaptive budget) and fail with an actionable error instead of silently paging/swapping;
- Eviction is byte/access-ordered and only affects future hit rates.

### 2.2 Query snapshot cache

- Caches the resolved shards plus availability/source-proof validation for one data/index version;
- Keyed by table + head token; a head change (new data commit or new index commit) invalidates it automatically;
- Consecutive/batch queries at the same version prepare the snapshot once, cutting metadata resolution and lease acquisition; snapshots holding a fully materialized eager-fallback shard are not retained, so the snapshot cache can never pin a full decoded index past the eager cache budget;
- `search_batch` reuses the snapshot inside one window; snapshots never mix across tables or versions.

### 2.3 Decoded blocks (disk-backed generic cache)

- Exact rerank / exact re-read reads vector columns on demand, decodes block-wise and caches the decoded bytes under `<LAKESOUL_CACHE_PATH>/blocks` in the generic decoded-block cache (`lakesoul-io::cache::decoded_block`);
- Files are written via temporary file + atomic rename and read back with a read-only `mmap`; the mapping lives only for the query handle, so there is no anonymous per-block heap LRU and live mappings are bounded by the query working set;
- The key includes the store namespace, file identity, field identity, block position and block layout (block rows/row bytes/row count/layout version), so stores, fields and layout changes cannot pollute each other;
- The cache budget defaults to 10% of the internal adaptive budget and can be overridden with `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`; it is independent of `LAKESOUL_CACHE_SIZE` (data pages), while explicit `LAKESOUL_CACHE=0` disables every disk tier including this one;
- A miss decodes from the data file and fills the cache; a hit faults the block through the kernel page cache and avoids repeated random reads.

## 3. L2: index segment cache (local SSD)

### 3.1 What is cached

- **Whole-file granularity**: each immutable segment / mutation sidecar is one cache file; there is no 4 MiB data-page cache;
- The cache directory is `<LAKESOUL_CACHE_PATH>/index-cache` (the unified root is the only directory setting; `LAKESOUL_INDEX_SSD_DIR` is ignored);
- The same directory and byte budget are shared with the PK locator's mmapped key indexes under `<root>/index-cache/pk`; the unified LRU keeps the total within `LAKESOUL_INDEX_SSD_BYTES`;
- Builders write new segments into this cache and warm it; a query hit uses the local file directly, a miss reads the object store and fills the cache.

### 3.2 Capacity and eviction

- Byte budget `LAKESOUL_INDEX_SSD_BYTES`: default **1 GiB**; `0` disables the index disk cache (vector segments and PK locator indexes). Explicit `LAKESOUL_CACHE=0` also disables every disk tier globally, while leaving it unset keeps these cache budgets active;
- Segment fills use 2Q admission (first touch only reads, second touch admits) on top of the shared byte-LRU that also covers PK locator indexes;
- Writes use a temporary file + atomic `rename`, so readers never see a partial file; eviction only unlinks files;
- After a restart the directory is adopted lazily and old files over budget are trimmed by modification time; **capacity is not shared across processes** — each process computes its own;
- Size the budget to cover the hot index set (e.g. GIST ~883 MB and Deep ~1.5 GB datasets need a matching budget; an undersized budget falls back to resident decoding and lowers QPS).

### 3.3 From file to query: resident core + on-demand ex

A v2 segment splits core and ex:

- On a cache hit, FastScan binary codes, key bytes, the four f32 scalar columns and candidate ex payloads stay zero-copy in the segment mapping (keys use a compact 4-byte offset table; scalar columns read unaligned little-endian f32; only the small per-batch FastScan parameters are copied to an aligned buffer); version/birth use uniform scalars;
- Multi-segment clusters or cache misses fall back to resident decoding, preserving correctness;
- If the ex span is stale (for example the cache file was replaced), the reader re-reads and falls back, avoiding wrong recalls.

### 3.4 Mapping layer: bounded mmap + small-segment heap read (important fix)

The early implementation kept one `mmap` per L2 segment file with an unbounded, never-evicted global mapping table:

- A 1 GiB byte cache can hold many ~15 KB small IVF segments → tens of thousands of mappings;
- Typical `vm.max_map_count=65530`; once exhausted, any allocation that needs a new mapping (including unrelated Rust/NumPy large allocations) fails with ENOMEM;
- Long runs/large indexes therefore showed "plenty of memory but allocation failed" fake OOMs.

The fix has two parts:

1. **Small segments are read into memory**: `SegmentBytes::{Owned, Mapped}`. Segments at or below `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES` (default 1 MiB, 0 disables) are read directly and never mapped; only large segments use mmap;
2. **Bounded mapping LRU**: the number of retained mappings is capped by `LAKESOUL_SEGMENT_MAPPING_LIMIT` (default 4096, range 64–16384); eviction only drops the fast path and never invalidates an `Arc` still held by a query.

Measured: before the fix the same phase reached 26k–63k maps; after it, a 1000-round run peaked at **1,349** maps. Use `segment_mapping_stats()` (cached/limit) and `/proc/<pid>/maps` to diagnose.

### 3.5 Cache keys and consistency

- The key contains the object-store **allocation identity** (bucket/endpoint/allocation token) + relative path, preventing cross-bucket collisions;
- Segment files are immutable: a name/content change produces a new key, and deleting a local cache file never breaks reads (a miss re-fetches);
- Mutable state is never cached: source proof/epoch/availability are validated at the snapshot layer; L2 only caches immutable segment data.

### 3.6 Cache key, state and invalidation matrix

| Cached object | Primary key | When reused | When invalidated / re-fetched |
|---|---|---|---|
| snapshot cache | table identity + head token + epoch + query source definition | table, data head, index head and source proof all match | new data commit, new index commit, drop/rebuild, epoch/guard change |
| L1 cluster cache | object-store allocation identity + segment identity + cluster/layout | immutable segment identity is unchanged and resident data stays within budget | LRU/byte eviction, segment identity change, process restart |
| L2 segment cache | bucket/endpoint allocation identity + relative object path + content/version identity | immutable segment under the same object-store allocation | file evicted, object missing, version/content key change, process rebuild |
| decoded blocks | data-file allocation identity + file version + block position | exact rerank reads the same data-file block repeatedly | data-file version change, cache eviction, block checksum failure |
| mmap mapping | L2 file identity + mapping range | a large segment's ex/core needs zero-copy access | mapping LRU eviction; an `Arc` still held by a query is never forcibly invalidated |

- Data files and `_vector_index/` are the only source of truth;
- Reading from the object store is the normal cold-start/miss path; object-store jitter amplifies p99;
- The vector side does not reuse the shared data-page DiskCache semantics: L2 is the dedicated index/derived disk cache shared by vector segments and PK locator indexes; exact candidate vectors are decoded block-wise into the separate disk-backed decoded-block cache (`<root>/blocks`, mmap via page cache).

**Do not key only by path.** Two buckets, endpoints or object-store allocations can share the same relative path; the key must include allocation identity, otherwise segment data from table A could be served to table B.

**Do not put mutable metadata in L2.** `vector_index_available`, source proof, epoch, coverage and leases belong to the snapshot/metadata layer; L2 only stores immutable segment bytes. When a new head arrives, only the snapshot needs invalidation; local segment files do not need to be scanned and modified.

## 4. Cache hits, misses, and concurrency safety

### 4.1 How hits and misses affect latency

- **Snapshot hit**: avoids PostgreSQL metadata queries, source-proof parsing, shard resolution and part of lease setup; the query still validates read protection.
- **L1 cluster hit**: avoids segment decoding and runs IVF/FastScan directly; this is the hot path that dominates p50.
- **L2 hit**: avoids object-store network reads; small segments are usually heap-read, large segments use bounded mmap.
- **L3 fallback**: reads the object store on cold starts or misses and may fill L2/L1; object-store jitter amplifies p99 most.
- **Decoded-block hit**: only affects `rerank=exact` or exact scoring of uncovered files; it does not change the ANN candidate set.

A single query can combine several states: snapshot hit, some clusters hitting L1, some segments hitting L2, one cold segment falling back to L3, and exact scoring of uncovered new files. This is normal multi-level cache behavior, not an anomaly.

### 4.2 Atomic fill and concurrent reads

L2 writes use a temporary file and atomic `rename`. Therefore:

- a query never sees a half-written segment;
- two threads missing at the same time may cause duplicate fetches or a fill race, but never a corrupted segment;
- before reading, the reader still validates file size, magic/version, content identity and the ex span; on validation failure it deletes the local bad copy and re-fetches;
- eviction only removes the local fast path; it never deletes the source of truth in the object store and never interrupts a query already holding an `Arc`.

L1/L2 are not distributed shared caches. Several processes can point at the same SSD directory, but each process has its own budget and mapping LRU; the same segment may be cached multiple times. For query processes, maintenance workers and benchmark processes, use separate directories or explicitly accept duplicate usage.

### 4.3 Restart and warmup

After a restart:

1. L1 cluster cache, snapshot cache and decoded blocks are all empty;
2. the L2 directory is lazily scanned; only files actually accessed are validated and adopted;
3. the first wave of queries falls back to L3 and rebuilds L1;
4. after the hot shards are warmed up, p50 recovers and L3 jitter has less effect on later queries.

Warm up with the real query distribution rather than scanning every segment. A full scan easily pollutes the 2Q/LRU and evicts the true hot set.

## 5. L3: object store

### 5.1 L3 fallback and consistency

L3 is the only source of truth, containing:

- LakeSoul data files (Parquet/Vortex);
- immutable segments, packs, mutation/selector sidecars and manifests under `_vector_index/...`;
- index metadata in PostgreSQL describing visibility, source proofs, epochs and coverage.

Object-store reads are the normal path for cold starts and L2 misses. Object-store latency directly amplifies the first query and p99, but never changes results; even if the local SSD is wiped, queries can rebuild L2/L1 from L3.

L2 does not reuse the general data-page DiskCache semantics: L2 is a dedicated whole-file cache for vector index segments; exact candidate vectors are decoded block-wise into the disk-backed decoded-block cache under `<LAKESOUL_CACHE_PATH>/blocks` (mmap via page cache).

## 6. Process boundaries, concurrency, and version protection

- All L1 caches are **in-process**; query processes, maintenance workers, Python processes and benchmark processes do not share memory budgets;
- The L2 directory may be accessed by several processes, but each process independently computes capacity and eviction, so duplicate files and duplicate fetches are possible;
- Rebuilding a cache instance within one process can reuse existing L2 files; cross-process reuse is not a protocol guarantee;
- When a query holds an `index_read_lease`/pin, GC cannot delete the old segments it is reading; a new head only causes later queries to re-resolve and never breaks an in-flight query;
- Cache eviction, process restarts and snapshot invalidation are recoverable events, not index corruption.

## 7. Capacity planning

| Scenario | process/query memory (historical sizing) | L2 | Notes |
|---|---|---|---|
| 100k SIFT (~30 MB encoded) | 512 MiB–2 GiB | 1 GiB | defaults are enough; high hit rate |
| 1M SIFT (~300 MB) | 2–4 GiB | ≥ 1 GiB or index size | depends on concurrency and hot set |
| GIST/Deep high dimension | 4 GiB+ | ≥ hot index set (hundreds of MB–1.5 GB) | undersized L2 visibly lowers QPS |
| Multi-process co-location | per-process caps | per-process/shared dirs | keep the total below physical memory/SSD |

The L1 column is historical process-memory sizing from before the mmap-view reductions; current metadata caches use the internal adaptive default and the data itself lives in mmap/page cache, so size `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` for concurrent query work. Rule of thumb: **L2 should at least cover the index files of the hot shards**; leave room for the query budget and build/maintenance workers. Under memory pressure, protect L2 first: mmap views of binary codes/keys/scalars/ex give the largest gain.

## 8. Diagnostics and environment variables

| Variable | Default | Purpose |
|---|---|---|
| `LAKESOUL_CACHE` | unset | Disk cache switch; unset keeps per-tier defaults (pages off, index/blocks on), truthy enables pages too, `0`/`false`/`off` disables all disk tiers |
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | Unified cache root (`pages/`, `index-cache/`, `blocks/`) |
| `LAKESOUL_CACHE_SIZE` | 1 GiB | Data-page cache capacity (when enabled); 0 disables pages |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | Shared index/derived disk cache byte budget (vector segments + PK locator indexes); 0 disables |
| `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` | 10% of internal adaptive budget | Decoded-block disk cache capacity under `<root>/blocks` |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | internal adaptive budget | Vector query memory admission limit |
| `LAKESOUL_SEGMENT_MAPPING_LIMIT` | 4096 | max retained segment mmaps (64–16384) |
| `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES` | 1 MiB | small-segment heap-read threshold; 0 disables |
| `LAKESOUL_VECTOR_*_TIMING`, `VECTOR_READ_PHASE` | off | query/read phase timing |
| `VECTOR_CONSOLIDATION_PREP/MERGE` | off | maintenance phase diagnostics |

- L2 hit/miss/eviction counters are available through the existing `lakesoul_index_cache_*` metrics;
- Inspect the mapping cache with `segment_mapping_stats()` / `/proc/<pid>/maps`;
- When p50 rises, check L2 hit rate and mapping count first, then snapshot reuse and duplicate probing (see query optimization).

## 9. FAQ

- **"Enough memory but still OOM"**: check whether the mmap count approaches `vm.max_map_count`; upgrade to a build with heap-read/bounded LRU, or temporarily lower `LAKESOUL_INDEX_SSD_BYTES`;
- **p50 worsens after restart**: expected when L2 is not reused/lazily adopted; warm up or keep the cache directory;
- **Processes crowd each other out**: capacity is per process, not a global quota; give each process its own budget/directory;
- **What if L2 is disabled**: results stay correct, but every query re-reads/resident-decodes, lowering throughput;
- **Can caches hide data updates**: no. Caches hold immutable segment data only; data/index versions are validated by the snapshot/source proof, and a head change invalidates them.
