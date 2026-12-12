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

Principle: **the object store is always authoritative**; L1/L2 only affect latency, never correctness. Every miss can be rebuilt from the source, and every invalidation is safe.

## 2. L1: process memory

### 2.1 Cluster cache

- Caches the per-cluster core data a query needs (centroid, ids, binary codes, batch parameters); ex bytes are not resident;
- Multi-segment clusters (base + delta/local-rewrite segments) are merged during the query; the merged resident layout is cached, but correctness never depends on the cache;
- Capacity is bounded by `LAKESOUL_VECTOR_MEMORY_BYTES` (per process); searches also respect a separate query memory budget and fail with an actionable error instead of silently paging/swapping;
- Eviction is byte/access-ordered and only affects future hit rates.

### 2.2 Query snapshot cache

- Caches the resolved shards plus availability/source-proof validation for one data/index version;
- Keyed by table + head token; a head change (new data commit or new index commit) invalidates it automatically;
- Consecutive/batch queries at the same version prepare the snapshot once, cutting metadata resolution and lease acquisition;
- `search_batch` reuses the snapshot inside one window; snapshots never mix across tables or versions.

### 2.3 Decoded blocks

- Exact rerank / exact re-read reads vector columns on demand, decodes block-wise and caches the blocks;
- The cache key includes the data-file allocation identity and block position, so objects with the same path in different buckets/endpoints cannot pollute each other;
- A miss reads the object store; a hit avoids repeated random reads.

## 3. L2: index segment cache (local SSD)

### 3.1 What is cached

- **Whole-file granularity**: each immutable segment / mutation sidecar is one cache file; there is no 4 MiB data-page cache;
- The cache directory defaults to `<LAKESOUL_CACHE_PATH>/index-cache` and can be set with `LAKESOUL_INDEX_SSD_DIR`;
- Builders write new segments into this cache and warm it; a query hit uses the local file directly, a miss reads the object store and fills the cache.

### 3.2 Capacity and eviction

- Byte budget `LAKESOUL_INDEX_SSD_BYTES`: default **1 GiB** when the vector cache is enabled; `0` disables L2;
- 2Q/LRU eviction (first touch only reads, second touch admits) limits one-off scan pollution;
- Writes use a temporary file + `fsync` + atomic `rename`, so readers never see a partial file; eviction only unlinks files;
- After a restart the directory is adopted lazily and old files over budget are trimmed by modification time; **capacity is not shared across processes** — each process computes its own;
- Size the budget to cover the hot index set (e.g. GIST ~883 MB and Deep ~1.5 GB datasets need a matching budget; an undersized budget falls back to resident decoding and lowers QPS).

### 3.3 From file to query: resident core + on-demand ex

A v2 segment splits core and ex:

- On a cache hit only **core** is decoded into L1; ex bytes are read as a zero-copy slice at the segment offset for candidates;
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

## 4. L3: object store

- Data files and `_vector_index/` are the only source of truth;
- Reading from the object store is the normal cold-start/miss path; object-store jitter amplifies p99;
- The vector side does not reuse the shared DiskCache data-page semantics: L2 is a dedicated index-segment cache; exact candidate vectors are decoded block-wise into the decoded-blocks cache (an L1 layer).

## 5. Process boundaries and concurrency

- All caches are **in-process**; separate processes (query process, maintenance worker, benchmark process) have independent budgets and do not share;
- A local SSD directory can be used by several processes, but capacity/eviction is per process, which may duplicate files; prefer one directory per process or accept duplication;
- After a restart L1 is empty and L2 lazily adopts existing files; the first queries after a cold start read the object store, and warmup reduces p50;
- Rebuilt cache instances in the same process can reuse existing L2 files; cross-process reuse is not guaranteed.

## 6. Capacity planning

| Scenario | L1 | L2 | Notes |
|---|---|---|---|
| 100k SIFT (~30 MB encoded) | 512 MiB–2 GiB | 1 GiB | defaults are enough; high hit rate |
| 1M SIFT (~300 MB) | 2–4 GiB | ≥ 1 GiB or index size | depends on concurrency and hot set |
| GIST/Deep high dimension | 4 GiB+ | ≥ hot index set (hundreds of MB–1.5 GB) | undersized L2 visibly lowers QPS |
| Multi-process co-location | per-process caps | per-process/shared dirs | keep the total below physical memory/SSD |

Rule of thumb: **L2 should at least cover the index files of the hot shards**; L1 must leave room for the query budget and build/maintenance workers. Under memory pressure, protect L2 first: resident core + zero-copy ex gives the largest gain.

## 7. Diagnostics and environment variables

| Variable | Default | Purpose |
|---|---|---|
| `LAKESOUL_VECTOR_CACHE` | on | master switch for vector caches (deployment-dependent) |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | deployment | L1 process memory budget |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | L2 byte budget; 0 disables |
| `LAKESOUL_INDEX_SSD_DIR` | `<LAKESOUL_CACHE_PATH>/index-cache` | L2 directory |
| `LAKESOUL_SEGMENT_MAPPING_LIMIT` | 4096 | max retained segment mmaps (64–16384) |
| `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES` | 1 MiB | small-segment heap-read threshold; 0 disables |
| `LAKESOUL_VECTOR_*_TIMING`, `VECTOR_READ_PHASE` | off | query/read phase timing |
| `VECTOR_CONSOLIDATION_PREP/MERGE` | off | maintenance phase diagnostics |

- L2 hit/miss/eviction counters are available through the existing `lakesoul_index_cache_*` metrics;
- Inspect the mapping cache with `segment_mapping_stats()` / `/proc/<pid>/maps`;
- When p50 rises, check L2 hit rate and mapping count first, then snapshot reuse and duplicate probing (see query optimization).

## 8. FAQ

- **"Enough memory but still OOM"**: check whether the mmap count approaches `vm.max_map_count`; upgrade to a build with heap-read/bounded LRU, or temporarily lower `LAKESOUL_INDEX_SSD_BYTES`;
- **p50 worsens after restart**: expected when L2 is not reused/lazily adopted; warm up or keep the cache directory;
- **Processes crowd each other out**: capacity is per process, not a global quota; give each process its own budget/directory;
- **What if L2 is disabled**: results stay correct, but every query re-reads/resident-decodes, lowering throughput;
- **Can caches hide data updates**: no. Caches hold immutable segment data only; data/index versions are validated by the snapshot/source proof, and a head change invalidates them.
