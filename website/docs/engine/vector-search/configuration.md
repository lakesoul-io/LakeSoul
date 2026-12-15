---
sidebar_position: 3
sidebar_label: Configuration
---

# Vector search configuration

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page lists the **build parameters** of the vector index (stored in the `vector_index_columns` table property) and the **runtime configuration** (environment variables, session settings and cache layers). For a quick start see [Quick start](quickstart.md); for interface semantics see the [API reference](api.md).

## Index build parameters

Every entry of `vector_index=` / `vector_index_columns` supports the following fields:

| Field | Default | Meaning |
|---|---|---|
| `column` | required | Vector column name |
| `dim` | required | Vector dimension; must match the `FixedSizeList` length |
| `nlist` | `256` | Number of IVF clusters; clamped to `min(nlist, N)` in practice |
| `sample_per_centroid` | `64` | k-means training vectors per IVF centroid (`1`–`4096`); effective sample is `min(shard_rows, nlist × sample_per_centroid)` |
| `total_bits` | `7` | Total bits for RaBitQ, supports `1`–`9` |
| `metric` | `L2` | Distance metric: `L2` or `IP` (inner product) |
| `rotator_type` | `FhtKac` | Rotation method: `FhtKac` or `Matrix` |
| `seed` | `42` | Random seed |
| `use_faster_config` | `true` | Fast quantization mode (accuracy loss roughly &lt;1%) |
| `rebuild_mode` | `auto` | Rebuild policy: `auto` fully rebuilds a shard when drift exceeds any threshold; `none` only appends delta segments |
| `max_delta_ratio` | `1.0` | **Cluster-level** rebuild trigger (`delta_vectors / base_vectors`; a cluster with deltas but no base is treated as fully drifted) |
| `shard_max_delta_ratio` | `0.1` | **Shard-level** rebuild trigger (`sum(delta)/sum(base)`); for uniform/random drift, `0` disables it |
| `gc_enabled` | `true` | Whether vector index file GC is enabled for automatic registry sweeps (the write path never builds or GCs vector objects) |
| `gc_grace_seconds` | `3600` | Reader-protection grace before reclaiming a superseded generation (automatic/paged vector GC) |
| `gc_keep_generations` | `1` | Number of generations to keep |

Tuning rules of thumb:

- `nlist`: about `sqrt(rows)` per bucket; ~256–512 for 100k rows and ~1024–4096 for 1M rows. Larger values make clusters finer and builds slower, and require a larger `nprobe` to cover.
- `sample_per_centroid`: training vectors per centroid (default `64`). Only the reservoir used to train centroids is sampled; every shard row is still quantized and indexed. Small shards automatically use all rows, so this does not need per-shard sizing. Raise to `128`/`256` when high-dimensional data or recall is under target (build memory and k-means time grow with `nlist × sample_per_centroid × dim`).
- `total_bits`: `7` (default) gives the best recall and the largest index; `3` / `1` save space/bandwidth at the cost of recall.
- `metric`: must match the query; cosine requires normalizing values at write time and then using IP.
- `hash_bucket_num` (table creation option): 4–16 for parallel builds on large tables, 1–2 for small tables; it is not a field of the index JSON.
- `rebuild_mode=auto` combined with `max_delta_ratio` suits tables whose data distribution drifts; `none` suits append-only tables with a stable distribution.

> The drift policy is evaluated on the **catch-up/explicit-build path** (the data write path only commits data): with `rebuild_mode=auto`, a rebuild is triggered by the shard-level `shard_max_delta_ratio` (default worker policy, signalled by the mutation chain); the per-cluster `max_delta_ratio` is only a fallback when `shard_max_delta_ratio=0`. A rebuild uses the full active data files of that shard. If you reuse an old query session after a write/rebuild, you may read a stale snapshot; reopen the session when verifying, or set `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0`.

## Maintenance and compaction

Vector index maintenance is **automatic by default**. Declaring `vector_index_columns` is enough:
the write paths (Rust/DataFusion writer and Python SDK) only commit native LakeSoul data, and one
long-running unified worker (`lakesoul index_maintenance`) publishes the verified index through the
durable maintenance queue. The worker combines catch-up, bounded same-generation consolidation,
ratio-based retraining, automatic retired-object GC, and deferred text-index catch-up in one process.
No table property is required to turn it on.

Set `index_maintenance=off` on a table to opt it out of automatic maintenance. Text indexes remain
`inline` by default; `index_maintenance=deferred` defers both text and vector work to the unified
worker. `table.build_vector_index()` / `table.rebuild_vector_index()` remain one-shot build entry
points for operations and tests. All public Python vector build entry points publish a verified
source proof: `build_vector_index()`, a full-table `rebuild_vector_index()`, and a partition-scoped
`rebuild_vector_index(partition_desc=...)`. A full-table rebuild retrains and advances the epoch;
incremental and partition-scoped builds reuse the current epoch and proof-refresh untouched shards
whose partition snapshot advanced. Only direct low-level shard-builder calls without a metadata
table id remain coverage-only. Without a worker, queries fall back to an exact scan (or an
index+exact hybrid for covered files); results stay correct but lose the index speedup. In RBAC deployments the worker and explicit builds must connect as the metadata table
owner or a `BYPASSRLS` service role; see [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).

All drift thresholds are ratios; they do not change with dataset size.

### Automatic maintenance (default)

```python
catalog.create_table(
    "docs",
    path="s3://bucket/docs",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    vector_index=[{
        "column": "embedding",
        "dim": 768,
        "nlist": 1024,
        "sample_per_centroid": 64,       # optional; default 64, 128/256 for high-dim or recall
        "max_delta_ratio": 1.0,          # cluster-level drift (fallback only)
        "shard_max_delta_ratio": 0.1,    # shard-level uniform drift (0 disables)
    }],
)
```

Tables with a declared vector index are handled automatically by the worker:

- **No cluster split/merge/reassign switches**: the maintenance path only performs same-generation
  consolidation (fold / encoded-run replacement) and whole-shard retraining on drift; centroid-level
  split, merge and boundary reassignment are not part of it, so no environment switch can trigger
  them;
- **Same-generation consolidation**: the built-in maintenance preset runs **bounded encoded-run
  consolidation**: a cluster's delta run is replaced by one segment of the same codebook under
  per-claim budgets, every admitted batch publishes one atomic same-cut commit, the claim receipt
  keeps the resume cursor, and data catch-up is yielded to the next pass after physical work (caps
  and steps: [Upsert and compaction](upsert-compaction.md) 4.5). Untouched clusters keep their
  segments, so the maintenance cost is proportional to the **number of changed rows**, not the shard
  size. The per-cluster `max_delta_ratio` rebuild is only a fallback when `shard_max_delta_ratio=0`
  explicitly disables the shard-level policy;
- **Whole-shard retraining is only for global drift**: with a positive `shard_max_delta_ratio`, all
  centroids are retrained only when the shard-level change ratio is exceeded (the threshold is a
  ratio and independent of data volume); local drift is handled by same-generation consolidation
  within the same claim. The worker accounts changed rows since the last retrain from the durable
  mutation chain, which consolidation does not clear. When `changed rows / live rows >
  shard_max_delta_ratio` (default 0.1), the shard is fully retrained (re-run k-means, atomically
  switch to a new generation; mutations are applied, the chain is cleared and the object layout is
  reset). The retraining cadence therefore scales with the **change ratio** rather than the absolute
  row count;
- **GC**: the unified worker periodically reclaims retired vector segment objects of old generations
  and staging artifacts that are no longer referenced by any commit. The worker never deletes native
  LakeSoul data, MOR/CDC files, or mutation sidecars still reachable from a live commit.

### Enable maintenance on an existing table

For an existing table that already declares `vector_index_columns`, nothing needs to be enabled.
The planner keeps the index unavailable until the worker or an explicit Python build publishes a
verified source proof; the worker discovers the table on its next reconciliation. To opt a table out instead:

```sql
ALTER TABLE docs SET (index_maintenance = 'off');
```

The legacy `vector_index_maintenance` / `vector_maintenance_mode` / `vector_maintenance` options
were removed before vector search shipped; they are rejected rather than translated.

| Property | How it is used |
|---|---|
| `vector_index_columns` | Declares vector indexes. This alone enables automatic background maintenance. |
| `index_maintenance` | `inline` (default for text), `deferred` (text and vector work left to the unified worker), or `off` (no automatic maintenance). |
| `vector_index_available` | Derived marker: starts `false`, set `true` when the worker or an explicit build publishes a verified proof. |

### Worker and explicit maintenance

`lakesoul index_maintenance` is the single background maintenance command. It has no profile or GC
flags: the maintenance preset (20 ms poll, bounded encoded-run consolidation, watermark admission and
automatic retired-object GC) is compiled in. `--once` runs one bounded pass, `--table-id` scopes the
work, and `--stats` prints read-only watermarks.

```bash
# Long-running production daemon (all tables; multiple processes coordinate via queue claims/leases)
lakesoul index_maintenance --object-store-options /path/to/options.json

# One bounded reconciliation/claim pass for one table
lakesoul index_maintenance --once --table-id <table_id>   --object-store-options /path/to/options.json

# Read-only maintenance status
lakesoul index_maintenance --stats --table-id <table_id>
```

The old `lakesoul index_runner` and `lakesoul vector_maintenance` commands, their tuning flags, and
the manual GC invocation were removed; one process and one set of parameters replace them.

## Cache layers

Cache keys, budgets, eviction and invalidation ordering are described in [Architecture and caching §5](architecture.md) (this page only lists the configuration items).

The vector cache is **in-process** and has three layers:

```text
L1 Memory (in-process)
  ├─ cluster cache (only loads probed clusters, decoded on demand)
  ├─ snapshot (DataFusion query snapshot)
  └─ decoded block (exact candidate blocks)

L2 Local SSD
  └─ index segment cache (IndexSsdCache: immutable v2 segment / mutation files,
      core resident after mmap + zero-copy ex; LAKESOUL_INDEX_SSD_BYTES, default 1GiB)

L3 Object Storage (source of truth)
  └─ data files + _vector_index/...
```

Clusters are always loaded on demand: the old eager mode and the `LAKESOUL_VECTOR_LAZY_INDEX` switch have been removed.

L1 / L2 only affect speed; object storage is the only source of truth. The cache key includes the identity of the actual `ObjectStore` (display form + storage options): same-named paths under different buckets/endpoints never reuse PK locators, decoded blocks, parsed vector shards or index segment cache contents, so data from one store is never mistaken for the same index.

### Lifecycle

- **Within the same process**, a rebuilt cache instance still hits local files already written: the cache identity (including the process nonce) stays stable during one `ObjectStore` allocation;
- **After a process restart the index segment cache (L2) is rebuilt from scratch**: the old directory contents are only lazily scanned on first access, adopted/evicted by mtime and the current budget, and then rebuilt on demand;
- Practical effect: hot queries within the same process hit L1/L2; the first query after a cold start still has to load index segments or candidate blocks from object storage.

### Relationship with the general page cache

Index segments under `_vector_index/` are immutable objects that each cold shard reads only once, so index segment reads **bypass the general read-through page cache** (going directly to the inner store), avoiding the extra overhead of "one HEAD + one local page write" and avoiding squeezing the general DiskCache capacity; local persistent caching of index segments is handled by the L2 index segment cache (`LAKESOUL_INDEX_SSD_BYTES`).

Candidate-row reads on the exact path also bypass the read-through page cache: candidate rows issue many one-off small range reads through a raw store alias (avoiding per-read page cache accounting and duplicate caching), and the decoded candidate blocks enter the decoded-block cache — L1 is a separate block cache (`LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`, about 30% of L1 by default); decoded blocks share the general DiskCache with data pages (`LAKESOUL_CACHE_SIZE`, with an independent `vector-blocks/...` key space, enabled after setting `LAKESOUL_CACHE`), not the index segment cache. So when the exact working set is large, reserve enough `LAKESOUL_CACHE_SIZE` for blocks, otherwise they will evict each other with data pages.

## Runtime configuration

### Common environment variables

These must be set **before** `import lakesoul` (configuration is parsed once at process start; later changes have no effect):

| Variable | Default | Effect |
|---|---|---|
| `LAKESOUL_VECTOR_CACHE` | on | Master switch for the vector cache; `0` / `false` disables L1 and the L2 index segment cache (index-only gets slower, exact falls back to the reader) |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | adaptive when unset (~40% of machine memory, clamped to 1–32 GiB) | Total L1 budget, split internally across cluster / snapshot / block |
| `LAKESOUL_CACHE` | unset | Enables the local-disk cache (read-through page cache, decoded-block L2, PK locator cache); any value enables it, and capacity is determined by `LAKESOUL_CACHE_SIZE`. The decoded-block L2 of the exact path and the native batch exact fast path depend on it |
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | Root directory of the general DiskCache (data pages, PK index, decoded blocks); not the vector L2 |
| `LAKESOUL_CACHE_SIZE` | `1GiB` (when `LAKESOUL_CACHE` is enabled) | Capacity of the general DiskCache; `0` disables it |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB` (when the vector cache is on; `0` disables) | **Capacity of the vector L2 index segment cache**; its directory and budget are independent of the general DiskCache |
| `LAKESOUL_INDEX_SSD_DIR` | `<LAKESOUL_CACHE_PATH>/index-cache` | Directory of `IndexSsdCache` |

The vector L2 (index segment cache) defaults to **1 GiB** when the vector cache is on; use `LAKESOUL_INDEX_SSD_BYTES` to adjust it or set `0` to disable it. The general DiskCache is disabled by default: set `LAKESOUL_CACHE` (e.g. `LAKESOUL_CACHE=1`) to enable caching of data pages/PK/decoded blocks, with capacity controlled by `LAKESOUL_CACHE_SIZE`.

```bash
export LAKESOUL_VECTOR_CACHE=1
export LAKESOUL_VECTOR_MEMORY_BYTES=8GiB
export LAKESOUL_CACHE=1
export LAKESOUL_CACHE_PATH=/data/lakesoul/cache
export LAKESOUL_CACHE_SIZE=100GiB

# Optional: independent persistent cache for index files
export LAKESOUL_INDEX_SSD_BYTES=20GiB
export LAKESOUL_INDEX_SSD_DIR=/data/lakesoul/index-cache
```

### L1 internal budgets

When using the unified `LAKESOUL_VECTOR_CACHE` / `LAKESOUL_VECTOR_MEMORY_BYTES` configuration surface, the L1 budget is roughly split as follows:

```text
LAKESOUL_VECTOR_MEMORY_BYTES
  ├─ cluster cache          ~60%
  ├─ decoded block cache    ~30% (when exact is active)
  ├─ snapshot               ~10% (clamped to 64MiB–512MiB)
  └─ query / Arrow          remaining
```

Older deployments (which only set the legacy variables and do not use the unified configuration surface) keep the historical defaults: 512 MiB of parsed indexes, 512 MiB of snapshots, 256 MiB of block cache.

### Vector block tuning (expert parameters)

The exact path decodes candidate rows block by block (not a whole-file payload). The following variables are for fine-grained control:

| Variable | Default | Notes |
|---|---|---|
| `LAKESOUL_VECTOR_BLOCK_BYTES` | `256KiB` | Target block size in bytes; the block row count is derived from the row width |
| `LAKESOUL_VECTOR_BLOCK_ROWS` | derived | Set the number of rows per block directly (overrides the byte-derived result) |
| `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` | ~30% of the L1 budget | L1 decoded-block cache capacity |
| `LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE` | on | Whether to reuse an already-open `VectorBlockSource`; `0` disables |
| `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` | ~60% of the L1 budget | L1 cluster cache capacity |
| `LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES` | ~10% of the L1 budget | L1 snapshot cache capacity |

### Storage format and layout

The vector index has exactly one production format and no experimental layout switches:

- New indexes always write **v2 segments**: the core region (header, centroid, ids, batch data, scalars) comes first, the ex payload has a fixed stride, and there are per-vector CRCs, a core CRC and a fixed trailer;
- For a cluster with a single segment whose segment file is in the local L2, L1 keeps only the core resident and slices candidate ex data from the mmap with zero copy;
- Clusters with multiple segments (base + delta), or clusters whose files are not in L2, decode the whole segment residently (a single read); correctness does not depend on the cache.

The local index cache is configured with `LAKESOUL_INDEX_SSD_BYTES`: **1GiB** by default under the unified vector cache surface; set it explicitly to `0` to disable it (the legacy configuration surface keeps the opt-in semantics). When enabled, hot indexes use the zero-copy layout; when not enabled, all clusters are loaded residently. `LAKESOUL_VECTOR_SEARCH_PROFILE` still prints batch diagnostics to stderr (`[batch-refine]`, `[ex-split]`).

### Metadata freshness

| Variable | Default | Notes |
|---|---|---|
| `LAKESOUL_METADATA_TTL_MS` | unset / `0` (disabled) | How many milliseconds old the table information/partition list reused by one statement may be; setting it reduces PG round trips per query, at the cost of delaying cross-node visibility of concurrent DDL/commit by up to that window |

In multi-node deployments, the visibility of drop / rebuild / a new epoch is affected by this window and the local snapshot cache; do not enable it, or set it very small, when strong consistency is required.

### Other process-level variables

| Variable | Default | Notes |
|---|---|---|
| `LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS` | `300` | TTL (seconds) of the reader lease for an interactive single query; the native batch read lease is fixed at a 120-second TTL with a 30-second renewal |
| `LAKESOUL_VECTOR_EXACT_OVERFETCH` | takes the session setting (10) | Process-level override of the candidate multiplier per bucket in exact mode |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | Text-index write-path GC cadence; vector index writes build nothing and vector reclamation uses the registry/paged GC instead |
| `LAKESOUL_VECTOR_SEARCH_PROFILE` | off | When set, prints per-bucket timings (troubleshooting) |
| `LAKESOUL_VECTOR_QUERY_TRACE` | off | When set, prints `clusters / block_reads / candidates / lazy_loads` per query and the native batch fallback reason |
| `LAKESOUL_VECTOR_SNAPSHOT_CACHE` | on | Set to `0` to disable the query snapshot cache; after a write/rebuild it is recommended to disable it or reopen the session when reusing an old session |
| `LAKESOUL_READER_PLAN` | off | When set, prints the reader physical plan (troubleshooting) |
| `LAKESOUL_PK_PROFILE` | off | When set, prints pk locator timings (troubleshooting) |

### Session settings

They can be `SET` directly in a DataFusion / pgwire session (see the [API reference](api.md#25-session-settings) for details):

```sql
SET lakesoul_vector_search.nprobe = 64;          -- default 64
SET lakesoul_vector_search.rerank = 'index';     -- default index
SET lakesoul_vector_search.exact_overfetch = 10;
SET lakesoul_vector_search.parallelism = 1;
SET lakesoul_vector_search.deferred_payload = true;

SET ivfflat.probes = 64;                          -- pgwire, equivalent to nprobe
```

| Key | Default | Notes |
|---|---|---|
| `lakesoul_vector_search.nprobe` / `ivfflat.probes` | 64 | Number of clusters probed per shard; larger means higher recall and higher latency |
| `lakesoul_vector_search.rerank` | `index` | `index`: rank by the quantized index distance without reading vector columns; `exact`: read the original vectors of candidates for exact re-ranking |
| `lakesoul_vector_search.exact_overfetch` | 10 | Candidate multiplier per bucket in exact mode |
| `lakesoul_vector_search.parallelism` | 1 | Number of parallel probe groups; keep it at 1 under high concurrency |
| `lakesoul_vector_search.deferred_payload` | true | Two-phase payload read |

The pgwire `ivfflat.probes` is a connection-local setting, default 64; `0` is rejected.

## Cache cleanup and FAQ

```bash
rm -rf "$LAKESOUL_CACHE_PATH"      # general DiskCache, decoded blocks, PK index
rm -rf "$LAKESOUL_INDEX_SSD_DIR"   # vector L2: index segment cache
```

There is no separate payload directory (the exact path no longer generates whole-file payloads).

| Symptom | Cause | Fix |
|---|---|---|
| First query is slow | index / blocks not cached | warm up (run one search first), configure `LAKESOUL_INDEX_SSD_BYTES` |
| index-only is slow after restart | index not in L2 | enable `LAKESOUL_INDEX_SSD_BYTES` |
| exact is repeatedly slow | L2 too small or not configured | increase `LAKESOUL_CACHE_SIZE` |
| exact falls back to the plain reader | no L2 or cache disabled | enable `LAKESOUL_CACHE_SIZE` |
| cache configuration has no effect | set after `import lakesoul` | restart the process and set it before import |
| `IndexSsd` has no effect | only `LAKESOUL_CACHE_SIZE` was set | explicitly set `LAKESOUL_INDEX_SSD_BYTES` |
| low recall | `nprobe` / `total_bits` too small | increase the parameters or rebuild the index |
| slow writes | every small batch triggers a **text** index build (vector indexes are off the write path) | set `auto_build_vector_index=False` for text and build once after batching; vector indexes are left to the worker |
