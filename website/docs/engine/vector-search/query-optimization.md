---
sidebar_position: 7
sidebar_label: Query optimization
---

# Vector query optimization

This page covers the query path, availability and fallback semantics, candidate recall and exact validation, the differences between SQL/native batch/pgwire, tunable parameters and baseline data. See [IVF-RaBitQ build](ivf-rabitq-build.md) for construction, [Cache design](cache-design.md) for caches and [Upsert and Compaction](upsert-compaction.md) for maintenance.

## 1. Query path overview

```text
SQL:    SELECT ... ORDER BY array_distance(vec, $q) [WHERE ...] LIMIT k
Python: table.search() / search_batch()
        │
        ▼
planner resolves vector-index availability (availability + source proof + epoch)
        │
        ├── available: LakeSoulVectorSearchExec
        │       ├── resolve shard / acquire index snapshot (optional prepared-snapshot reuse)
        │       ├── select nprobe clusters → parallel shard probes → merge candidates
        │       ├── filter/CDC/tombstone handling (candidate validation or exact re-read)
        │       └── rerank = index (approximate distance) or exact (re-rank by stored vectors)
        │
        └── unavailable/uncovered: exact-scan fallback (correct, no ANN speedup)
```

LakeSoul vector search is a **secondary-index query over a table**, not a separate vector database: ANN only recalls candidate primary keys; row contents, concurrent commits, delete tombstones, snapshots and time travel remain guaranteed by the native lakehouse read path.

## 2. Availability, snapshots and fallback

Three conditions decide whether a query uses the index:

1. **Declaration and availability**: the table has `vector_index_columns` and `vector_index_available` is true;
2. **Source proof**: `index_commit` records the data-file/partition version it covers and matches the table guard (schema/properties/partitions); a stale or non-covering index snapshot is never used for the current data version;
3. **Epoch/fencing**: `vector_index_epoch` prevents old installs/table guards from being used by the current planner (drop/rebuild advances the epoch).

Key deferred behavior: **writes commit data only and the maintenance worker (or an explicit build) publishes the index asynchronously**. Before the source proof is ready:

- Queries stay correct: uncovered files go through exact scan; covered old files may use a mixed "index + exact re-read" path;
- The planner may push `ORDER BY distance LIMIT k` down to the index-only path, so source proof is authoritative when data and index versions differ; no wrong results are returned;
- To make the index effective immediately, call any public Python vector build entry point (`build_vector_index()`, `rebuild_vector_index()`, or a partition-scoped rebuild) or keep the maintenance worker running; all of them publish a source proof.

## 3. Candidate recall and exact validation

### 3.1 nprobe and top-k

- `nprobe` selects how many clusters to probe; defaults are dataset-dependent (for example SIFT 128, GIST 64). Larger `nprobe` raises recall and linearly increases probe cost;
- `top_k` is the number of returned rows; the candidate count is expanded by `top_k_padding`/overfetch so filters/tombstones still leave enough rows;
- Results from multiple shards are merged by distance into a global top-k; `parallelism` controls concurrent shard probes.

### 3.2 Filters (WHERE) and candidate coverage

- A vector query with `WHERE` does not simply take the pre-filter top-k and drop rows: it **recalls a larger candidate set**, applies predicate/tombstone validation through the native reader and expands overfetch until enough rows are found or the cap is reached;
- Candidate-file coverage must use the commit-level `covered_files` in `index_commit` (source-proof commits no longer copy per-segment `data_files` into every cluster). A per-segment check would misjudge deferred/filtered queries as uncovered and degrade to limit-before-filter; this is fixed (coverage is O(files));
- CDC tables (`use_cdc` / delete tombstones) are handled by the native MOR reader; the unified maintenance worker auto-publishes CDC-table indexes, and their proofs carry `cdc_visibility_complete`. Uncovered CDC tails fall back to exact scan until caught up; an index commit whose proof is missing or lacks CDC completeness is not used for index-only ordering.

### 3.3 rerank: index vs exact

| rerank | Behavior | When to use |
|---|---|---|
| `index` | Sort by the RaBitQ approximate distance; payload is read only for returned columns | Low latency, approximate distances acceptable |
| `exact` | Re-read candidate vectors by primary key and re-rank exactly (with `exact_overfetch` to widen the candidate pool) | Distance accuracy matters, brute-force comparison |
| default | The query validates candidates with an exact re-read so results match the exact top-k; session options can adjust this | General use |

- `exact_overfetch` sets the candidate multiplier for exact rerank; too small may miss true top-k, too large increases random reads;
- `deferred_payload=true` (default) reads in two phases: primary key/distance first, then payload columns up to the limit, avoiding large-column reads for discarded candidates (see the API reference).

## 4. Batch, parallelism and memory

- **Native batch `search_batch`**: processes many query vectors in one call and probes them in windows; avoids repeated snapshot resolution and lease acquisition compared with per-query calls;
- **Prepared-snapshot reuse**: consecutive queries at the same data/index version prepare the snapshot once; a head-token change invalidates it automatically;
- **Parallelism**: `parallelism` controls concurrent shard probes; too high increases object-store/CPU contention;
- **Memory budget**: the query side has a dedicated budget (lazy cluster-core loading, on-demand ex reads); exceeding it returns an actionable error instead of silently paging;
- Large result sets should be paginated; batch responses keep the same shape as single queries (qid/rank).

## 5. Caches and query latency

Query latency has three components: **snapshot/metadata resolution + candidate cluster loading (L1/L2) + exact re-read/payload columns**.

- L1 (process memory): cluster metadata (small), query snapshots, and per-query working buffers; FastScan codes/keys/scalar columns/ex and decoded blocks come from local mmap/page cache;
- L2 (local SSD segment cache): whole-segment files; on a hit core is resident and ex is read zero-copy;
- L3 (object store): source on a miss; cold start/first queries are visibly slower than steady state.

See [Cache design](cache-design.md) for capacity, the mmap LRU bound and small-segment heap-read. Rule: **L2 should cover at least the hot index set**; an undersized budget degrades to resident decoding, lowering throughput but never correctness.

## 6. Query optimizations already applied (including fixes)

1. **Removed duplicate probing**: an early `NativeBatchSnapshot::search` kept both a parallel and a sequential implementation; the sequential body lacked a `return`, probing every shard twice per query (doubling EXPLAIN counters and roughly doubling p50). After removal p50 dropped from ~4.1 ms to ~2.2–2.6 ms (SIFT 100k).
2. **Snapshot cache and batch preparation**: consecutive queries at the same head reuse a prepared snapshot, cutting metadata resolution and lease acquisition;
3. **O(files) candidate coverage**: commit-level `covered_files` replaces per-segment flattening, avoiding O(segments×files);
4. **Coverage proof for filtered queries**: prefer the commit-level coverage list so `WHERE + ORDER BY LIMIT` on deferred indexes uses the right candidate path;
5. **Two-phase payload**: primary key/distance first, payload columns up to the limit afterwards;
6. **Shard-level parallelism + lazy loading**: only probed clusters load; cold clusters decode on demand;
7. **Observable EXPLAIN**: plans/metrics expose index shard count, probe window and candidate count, making fallbacks and duplicate probing diagnosable.

## 7. Typical latency

- SIFT 100k, nlist=1024, nprobe=128, top_k=100: steady p50 **2.2–2.6 ms** (100-round benchmark); the 1000-round run (data growing to 600k) had p50 median **2.89 ms**, p99 median **6.92 ms** and recall 0.9823–0.9909;
- Cold/first queries or cache misses can take tens of milliseconds; batches/warmup reach steady state;
- Filtered-query latency depends on selectivity and overfetch; highly selective filters may still fall back to exact scan (correct but slower).

Absolute numbers vary with hardware, object store and concurrency; see [Benchmarks](benchmarks.md) for methodology.

## 8. Tuning quick reference

| Parameter | Default | Effect |
|---|---|---|
| `lakesoul_vector_search.nprobe` | dataset-dependent (e.g. 128) | recall↑/latency↑ |
| `lakesoul_vector_search.top_k` / SQL `LIMIT` | caller | returned rows and candidate cost |
| `lakesoul_vector_search.parallelism` | 1 | shard probe parallelism |
| `lakesoul_vector_search.rerank` | `index`/default exact validation | `exact` is more accurate but reads more |
| `lakesoul_vector_search.exact_overfetch` | scenario-dependent | exact-rerank candidate multiplier |
| `lakesoul_vector_search.deferred_payload` | `true` | two-phase payload reads |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | internal adaptive budget (40% machine/cgroup memory, 1–32 GiB) | Vector query memory admission limit |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | Shared index/derived disk cache (vector segments + PK locator indexes); affects steady-state latency |

## 9. Diagnostics and FAQ

- **Query does not use the index**: check `vector_index_available`, whether source proof covers the current data version, and whether drop/rebuild advanced the epoch; deferred tables need the worker to publish;
- **p50 grows over rounds**: check for duplicate probing, snapshot reuse and segment count (segK is bounded by the built-in maintenance preset: 2 segments per cluster and the `target_segments` watermark is 8; `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` only applies to the Python incremental build path, not to queries);
- **p99 spikes**: concurrent GC/rebuild, object-store jitter and L2 misses amplify p99; use `LAKESOUL_VECTOR_*_TIMING`/`VECTOR_READ_PHASE` to break it down;
- **Too few filtered rows**: check overfetch, tombstone/CDC semantics and candidate coverage; the filtered path never trades correctness for speed;
- **CDC tables**: the unified maintenance worker auto-publishes CDC-table indexes with `cdc_visibility_complete` proofs. If the proof is missing/incomplete or the CDC tail is not covered, queries fall back to the exact/native reader path; results still follow the native CDC read.

## 10. Invariants

- No optimization changes native data files, transaction CAS, MOR/CDC, snapshots/time travel, partitioning or catalog semantics;
- The index only affects **how candidates are recalled**; the final rows and order are determined by query semantics (distance + LIMIT + filters);
- Queries must fall back to exact scan and stay correct when the index is unavailable; with an available index, exact rerank matches brute-force results.
