---
sidebar_position: 6
sidebar_label: IVF-RaBitQ build
---

# IVF-RaBitQ index build optimization

This page describes the build model, per-stage optimizations, parallelism and memory strategy, tunable parameters and validation. See [Query optimization](query-optimization.md) for the search side, [Cache design](cache-design.md) for caches and [Upsert and Compaction](upsert-compaction.md) for maintenance.

## 1. Index model and build goals

LakeSoul's vector index is a **rebuildable sidecar on a table** and does not change native data files, transactions or MOR semantics: the index only recalls candidate primary keys; row contents still follow native merge-on-read / CDC tombstones / snapshots.

The index is **IVF + RaBitQ**:

- IVF: `nlist` centroids partition the vector space; a query probes only `nprobe` clusters;
- RaBitQ: vectors inside a cluster are encoded as 1–9-bit rotated quantized codes, with per-cluster correction terms for approximate distances;
- Fixed- and variable-length primary keys are supported; the vector column must be a fixed-size `Float32` list whose length equals `dim`;
- The index is split into independent shards by `(partition, hash bucket)`; each partition/bucket is its own index chain.

The goal is not the absolute minimum build time but an explainable trade-off between recall, query latency, index size and build time. Defaults (`nlist=1024`, `total_bits=7`, ...) are compromises measured on SIFT/GIST/GLOVE/DEEP; see [Benchmarks](benchmarks.md).

## 2. Build pipeline for one shard

Each shard is built independently; the builder logs the per-stage time:

```text
read the shard's active data files (source rank order)
        │
        ▼
reservoir sampling (training sample size = nlist × sample_per_centroid)
        │
        ▼
k-means (15 iterations by default) → nlist centroids
        │
        ▼
build the rotation matrix (FhtKac default; Fht / random / none optional)
        │
        ▼
stream rotate: rotate samples/vectors in blocks
        │
        ▼
stream GEMM: block-wise assignment to the nearest centroid (avoids an O(nlist×n) matrix)
        │
        ▼
stream quantise: RaBitQ core + ex codes into cluster buffers
        │
        ▼
flush_pending: emit immutable segments (SEGV2; v2 segments support resident core + on-demand ex)
        │
        ▼
write the object store → commit index_commit (segments, mutation chain, header)
```

### 2.1 Sampling and k-means

- **Reservoir sampling** avoids loading a whole shard into memory; the reservoir keeps `min(shard_rows, nlist × sample_per_centroid)` training vectors (default `sample_per_centroid=64`, i.e. 64 per centroid), while pass 2 still streams and quantizes every shard row;
- `sample_per_centroid` is configurable (`1`–`4096`): `64` is the default; raise it to `128`/`256` for high-dimensional or multi-modal data when centroids or recall are unstable. Small shards automatically train on all rows, so no per-shard sizing is required; training memory and k-means time grow with `nlist × sample_per_centroid × dim`;
- k-means iterates 15 times by default with a fixed seed (42 by default) so the same input is reproducible;
- Training uses the L2 / inner-product / cosine distance (cosine normalizes vectors first).

### 2.2 Rotation and GEMM

- Default `rotator_type="FhtKac"` (a fast Hadamard variant): rotation spreads vector energy and sharply improves low-bit quantization accuracy;
- `stream rotate` works in blocks, so the full rotated dataset is never materialized;
- `stream GEMM` computes block × centroid assignments with blocked matrix multiplication, reducing memory from `O(n × nlist)` to `O(block × nlist)`; this is why large builds do not OOM.

### 2.3 Quantization and segments

- Every vector gets a `total_bits`-bit-per-dimension core code plus an ex extension code;
- v2 segments separate core and ex: searches keep only core resident and read ex bytes at the segment offset after a candidate passes (**zero-copy**, see cache design);
- A cluster may have several segments (base + delta/local-rewrite). Multi-segment clusters fall back to resident decoding so correctness never depends on caches;
- Built file names carry random suffixes; after writing to the object store the builder commits `index_commit` with CAS/optimistic concurrency, never touching the native data commit.

## 3. Parallelism, sharding and memory budget

- **Shard parallelism**: shards are independent, so the builder can process them in parallel (the Python worker/daemon decides the degree; `build_vector_index` expands by partition and bucket by default);
- **Streaming inside a shard**: sampling, rotate, GEMM and quantise are block-wise, so memory is largely independent of shard size;
- **Memory budget**: query admission uses an internal adaptive default (40% of machine/cgroup memory, 1–32 GiB) overridden by `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`; there is no public vector-memory env. Build memory belongs to the caller's DataFusion session/worker configuration; when build and query share a process, leave headroom for the builder;
- **v2 layout** reduces resident memory: cached single-segment clusters mmap binary codes, keys, scalar columns and ex payload, copying only small per-batch f32 params; multi-segment or cold clusters decode resident. This matters most for high-dimension datasets such as GIST/Deep.

## 4. Build entry points and triggers

| Entry point | Purpose | Notes |
|---|---|---|
| `table.build_vector_index(column=..., rebuild=False)` | one-shot incremental build/catch-up | resolves the complete active shard snapshot, appends only uncovered files and publishes a source proof; proof-refreshes untouched shards when the partition snapshot advances |
| `table.build_vector_index(..., rebuild=True)` / `rebuild_vector_index()` | full retrain | retrains centroids from active files, switches to a new generation atomically and publishes source proofs (full-table rebuild bumps the epoch) |
| `lakesoul index_maintenance` (`--once` or daemon) | production index publication | claim/lease/staging catch-up, same-generation bounded encoded-run consolidation, ratio retraining and automatic GC |
| Python `build_table_index("vector", rebuild=True)` | benchmarks/tests | equivalent to rebuild; used by the bench harness |

**In deferred mode the write path never builds the index**: writes commit data only (typically ~50 ms) and the worker or the explicit entry points above publish index updates. In RBAC deployments every explicit vector publication entry point above requires the metadata table owner or a `BYPASSRLS` service role; tenants can read the index but do not publish vector metadata. The unified worker also runs automatic text catch-up, which requires the metadata table owner because `public.text_maintenance_queue` is owner-only; a `BYPASSRLS`-only role cannot consume it. See [Upsert and Compaction](upsert-compaction.md) and [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).

## 5. Build optimization checklist (ordered by gain)

1. **Streaming + blocked GEMM**: avoid the `n × nlist` distance matrix; memory decouples from shard size;
2. **v2 core/ex split**: cached single-segment clusters mmap binary codes, keys, scalar columns and ex; only small metadata/params stay in heap, lowering L1 pressure;
3. **Deterministic sampling with a fixed seed**: builds are reproducible and comparable across rebuilds/rollbacks;
4. **Shard parallelism**: four hash buckets give four-way parallelism, cutting build time roughly linearly;
5. **Incremental delta builds**: catch-up indexes only new files and does not rewrite history;
6. **Same-generation consolidation instead of full rebuild**: only clusters/runs that received deltas are rewritten (local fold or bounded encoded-run replacement, see Upsert), so maintenance cost scales with the change volume;
7. **Generation-retrain throttling**: a full shard retrain fires only when `changed_rows/live_rows > shard_max_delta_ratio` (default 0.1), avoiding a full rewrite every round;
8. **Sensible nlist/bits**: larger `nlist` raises recall but costs build time/memory; `total_bits=7` is the default compromise and 1–9 is tunable (≤5 bits suits memory-constrained cases);
9. **Control object-store write amplification**: merge segments per publication to reduce index commits and object count;
10. **Build failure never affects successful writes**: the index is derived data; failures are retried under deferred semantics and never change committed data.

### 5.1 About `faster_config`

`use_faster_config=True` (default) uses faster k-means/quantization settings; for recall-critical offline rebuilds it can be disabled to use the more accurate but slower configuration. Keep build parameters (nlist/sample_per_centroid/bits/rotator/seed) in the table declaration so different build paths cannot produce inconsistent indexes.

## 6. Typical build cost

On the same machine, 100k-row SIFT (dim128, nlist=1024, bits=7):

- Explicit/worker build (4 shards) takes about **10 s** (`build_s` in `bench.py`/`upsert_compaction.py`);
- The initial build in a 20-round deferred run takes about **3.9 s** (100k rows, 4 shards, including worker polling);
- In the 1000-round run, a rebuild (`rebuild_s`) takes about **23.5 s** (600k rows, 4 shards, full retrain).

These numbers include object-store I/O and metadata commits; absolute times vary with hardware, object store and concurrency. **Track trends and phase shares, not absolute cross-machine values.** See [Benchmarks](benchmarks.md) for full build/query data.

## 7. Capacity planning and tuning

| Parameter | Default | Recommendation |
|---|---|---|
| `nlist` | 1024 (SIFT/Deep/Glove), 256 (GIST etc.) | Small datasets can use ~`sqrt(rows)`; larger values favor recall but cost build time and centroid memory |
| `sample_per_centroid` | 64 | Training vectors per centroid; 64 keeps the original build cost. Use 128/256 for high-dimensional or recall-sensitive shards; memory ≈ `nlist × sample_per_centroid × dim × 4` (plus a rotated copy) |
| `total_bits` | 7 | 7 is the general compromise; 8–9 improve recall with a larger index; 1–5 for memory-constrained/high-compression cases (measure recall) |
| `rotator_type` | `FhtKac` | Usually no change needed; random rotation is slower |
| `hash_bucket_num` | 4 | Affects shard parallelism and rows/shard; too small increases single-shard build time |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | internal adaptive budget | Query-side admission cap; tune DataFusion/worker memory separately for builds |

## 8. Validation and diagnostics

- Build logs include per-stage time (rotate reservoir / k-means / stream rotate / stream GEMM / stream quantise / flush_pending), which identifies the bottleneck;
- `build_vector_index` returns `partitions_processed`, `shards_succeeded` and `details`, so every partition/bucket can be verified;
- After a build check `vector_index_available`, the source proof and the index commits; see [Query optimization](query-optimization.md) for availability;
- Stability boundary: a failed single-shard build never rolls back data; repeated builds are idempotent (CAS failures retry or go to the worker).

## 9. Boundaries and invariants

- A build only writes vector sidecar objects and vector metadata (`index_shard`/`index_commit`/staging/source proof); it **never modifies native data files, transaction commit semantics, MOR/CDC/snapshots/partitioning/catalog behavior**;
- The index is rebuildable derived data: any build output can be discarded and rebuilt safely;
- A build must preserve the data-commit order of the active file list: the builder assigns source ranks in input order, and larger ranks are newer; reordering the list would let old vectors override newer versions and lower recall;
- Local rewrites inside one generation do not change the generation number; only retraining creates a new generation.
