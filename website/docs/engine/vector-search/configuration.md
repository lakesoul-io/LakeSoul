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
| `total_bits` | `7` | Total bits for RaBitQ, supports `1`–`9` |
| `metric` | `L2` | Distance metric: `L2` or `IP` (inner product) |
| `rotator_type` | `FhtKac` | Rotation method: `FhtKac` or `Matrix` |
| `seed` | `42` | Random seed |
| `use_faster_config` | `true` | Fast quantization mode (accuracy loss roughly &lt;1%) |
| `rebuild_mode` | `auto` | Rebuild policy: `auto` fully rebuilds a shard when drift exceeds any threshold; `none` only appends delta segments |
| `max_delta_ratio` | `1.0` | **Cluster-level** rebuild trigger (`delta_vectors / base_vectors`; a cluster with deltas but no base is treated as fully drifted) |
| `shard_max_delta_ratio` | `0.1` | **Shard-level** rebuild trigger (`sum(delta)/sum(base)`); for uniform/random drift, `0` disables it |
| `gc_enabled` | `true` | Whether vector index file GC is enabled for automatic/paged sweeps (the write path never builds or GCs vector objects) |
| `gc_grace_seconds` | `3600` | Reader-protection grace before reclaiming a superseded generation (automatic/paged vector GC) |
| `gc_keep_generations` | `1` | Number of generations to keep |

Tuning rules of thumb:

- `nlist`: about `sqrt(rows)` per bucket; ~256–512 for 100k rows and ~1024–4096 for 1M rows. Larger values make clusters finer and builds slower, and require a larger `nprobe` to cover.
- `total_bits`: `7` (default) gives the best recall and the largest index; `3` / `1` save space/bandwidth at the cost of recall.
- `metric`: must match the query; cosine requires normalizing values at write time and then using IP.
- `hash_bucket_num` (table creation option): 4–16 for parallel builds on large tables, 1–2 for small tables; it is not a field of the index JSON.
- `rebuild_mode=auto` combined with `max_delta_ratio` suits tables whose data distribution drifts; `none` suits append-only tables with a stable distribution.

> The drift policy is evaluated on the **catch-up/explicit-build path** (the data write path only commits data): with `rebuild_mode=auto`, a rebuild can be triggered by the per-cluster `max_delta_ratio` or by the shard-level `shard_max_delta_ratio` (balanced tables use the latter, signalled by the mutation chain), and a rebuild uses the full active data files of that shard. If you reuse an old query session after a write/rebuild, you may read a stale snapshot; reopen the session when verifying, or set `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0`.

## Maintenance and compaction

Vector index maintenance has a single **deferred** mode: the write paths (the Rust/DataFusion writer and the Python SDK) only commit data and no longer build/rebuild the vector index; the index is published by a long-running maintenance worker (`lakesoul vector_maintenance`) through the existing claim/lease/staging control plane, same-generation consolidation (local fold or bounded encoded-run replacement) and ratio-based retraining. Without a worker, queries fall back to an exact scan based on availability (or an index+exact hybrid for files already covered); results stay correct but there is no index speedup. `table.build_vector_index()` / `table.rebuild_vector_index()` remain one-shot build entry points for operations/testing only. In RBAC deployments the worker and explicit builds must connect as the metadata table owner or a `BYPASSRLS` service role; see [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).

All thresholds are ratios; they do not change with dataset size.

### balanced tables (recommended)

```python
catalog.create_table(
    "docs",
    path="s3://bucket/docs",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    # A new table with vector_index is persisted automatically with
    #   vector_index_maintenance=deferred
    #   vector_maintenance_mode=balanced
    # No manual setup needed; the worker uses this to take over catch-up / same-generation consolidation / retraining.
    properties={},
    vector_index=[{
        "column": "embedding",
        "dim": 768,
        "nlist": 1024,
        "max_delta_ratio": 1.0,          # cluster-level drift
        "shard_max_delta_ratio": 0.1,    # shard-level uniform drift (0 disables)
    }],
)
```

Tables with `vector_maintenance_mode=balanced` are handled automatically by the worker:

- **No cluster split/merge/reassign switches**: the shipped maintenance path only performs same-generation consolidation (fold / encoded-run replacement) and whole-shard retraining on drift; centroid-level split, merge and boundary reassignment are not part of it, so no environment switch can trigger them;
- **Same-generation consolidation (the default behavior of CONSOLIDATE)**: tables with `vector_index_maintenance=deferred` get indexes published by the worker along with a source proof. The `maintenance` profile runs **bounded encoded-run consolidation**: a cluster's delta run is replaced by one segment of the same codebook under per-claim budgets, every admitted batch publishes one atomic same-cut commit, the claim receipt keeps the resume cursor, and data catch-up is yielded to the next pass after physical work (caps and steps: [Upsert and compaction](upsert-compaction.md) 4.5). The legacy path (no profile / bounded consolidation off) folds each touched cluster's current postings + new vectors (applying the durable mutation) into **one new v0 base segment**, atomically replacing that cluster's layout within the same generation. In both cases untouched clusters keep their segments, so the maintenance cost is proportional to the **number of changed rows**, not the shard size;
- **Whole-shard retraining is only for global drift**: for deferred + balanced tables with a positive `shard_max_delta_ratio`, all centroids are retrained only when the shard-level ratio is exceeded (the threshold is a ratio and independent of data volume); local drift is handled by the local rewrite within the same claim. No extra switch is needed — the table properties already express the intent, and the write path builds no index at all. The worker's consolidation scope is decided by which clusters have deltas/runs (see [Upsert and compaction](upsert-compaction.md) 4.6); `--max-segments-per-cluster` (profile presets: online 8 / maintenance 2) is the per-cluster segment threshold above which work is admitted and the segment floor a consolidated cluster reaches (base + one replacement), while the `maintenance` profile additionally gates admission through the occupancy watermark; `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` (default 2, 0 disables) only bounds the **Python incremental build path**, it is not a query-side limit. An explicit rebuild must preserve the data commit order of the active file list (the builder assigns source rank in list order, where a larger rank is newer, so reordering lets old versions override new ones and lowers recall);
- **Periodic full retraining (to preserve quality under long-running upserts)**: same-generation consolidation makes the drift signal based on delta segments permanently 0, so the worker instead uses the durable mutation chain as the signal — the entries in the chain are exactly "the keys changed since the last retraining", and consolidation does **not** clear the chain. When `changed rows / live rows > shard_max_delta_ratio` (default 0.1), the shard is fully retrained (re-run k-means, atomically switch to a new generation; mutations are applied, the chain is cleared and the object layout is reset). The retraining cadence therefore scales with the **change ratio** rather than the absolute row count: 100k rows with 2% changed per round retrain about every 5 rounds; 1M rows with 0.2% changed per round retrain about every 50 rounds. The switch is atomic, and queries keep reading the old generation until it happens.
- **GC**: reclaim pack/segment/staging objects of old generations and selectors no longer referenced by any commit.

### Enable maintenance on an existing table

For a non-CDC table that already declares `vector_index_columns`, run this SQL through the LakeSoul PostgreSQL endpoint with table DDL permission.

```sql
ALTER TABLE docs SET (vector_index_maintenance = 'deferred');
```

This sets `vector_index_maintenance=deferred` and `vector_maintenance_mode=balanced` atomically. The first change advances `vector_index_epoch` and marks the index unavailable until a fresh source proof is published. Repeating the statement with both settings already in place leaves the epoch and availability intact. The worker discovers the table on its next reconciliation, or you can run `lakesoul vector_maintenance --table-id <table_id> --once --profile=maintenance` to start catch-up.

| Property | How it is used |
|---|---|
| `vector_index_maintenance` | The value `deferred` declares background vector ownership. |
| `vector_maintenance_mode` | The value `balanced` opts into the vector worker. The typed form `vector_maintenance: {"mode": "balanced"}` also selects the policy when the scalar property is absent. |
| `index_maintenance` | Selects tables for the general `index_runner`, which maintains text indexes and can build coverage-only vectors for tables ineligible for the balanced worker. The planner also honors `index_maintenance=deferred` as an availability default when `vector_index_available` is absent. |

### Worker and explicit maintenance

Use `lakesoul vector_maintenance` for source-verified maintenance of balanced vector indexes. The general `lakesoul index_runner` leaves eligible vector indexes to this worker and still services deferred text indexes on the same table.

`--profile` is **two scheduling presets for the same worker** (not two implementations, and not a table property): `online` (50 ms poll, catch-up only, compaction deferred) and `maintenance` (20 ms poll, bounded encoded-run consolidation with watermark admission enabled). Omitting `--profile` applies no preset and falls back to explicit per-flag configuration. Note that online marks `CONSOLIDATE` complete without running merges: **an online-only deployment never compacts**, and segment counts only grow between retrains (see the table in [Upsert and compaction](upsert-compaction.md), including the profile × `rebuild_mode` matrix in 4.7); use a maintenance window or `--trigger-consolidation` to catch up.

```bash
# Catch up data and build pending shards (after online writes)
lakesoul vector_maintenance --table-id <table_id> --once --profile=online \
  --object-store-options /path/to/options.json

# Run one maintenance round (bounded same-generation consolidation + ratio retraining)
lakesoul vector_maintenance --table-id <table_id> --trigger-consolidation
lakesoul vector_maintenance --table-id <table_id> --once --profile=maintenance \
  --object-store-options /path/to/options.json

# Explicit GC (paged scan, safely deletes old-generation objects)
lakesoul vector_maintenance --table-id <table_id> --gc-vector-index-pages \
  --apply-vector-gc --gc-pages 20 --gc-page-objects 4096 \
  --gc-cursor-file /tmp/vector-gc.json \
  --object-store-options /path/to/options.json
```

### Long-running daemon (recommended for production)

```bash
# One process can serve all tables (omit --table-id); multiple processes coordinate via claim/lease
lakesoul vector_maintenance --profile=maintenance --poll-millis 100 \
  --vector-gc-auto=true --object-store-options /path/to/options.json
```

`--vector-gc-auto=true` periodically reclaims superseded vector objects; the maintenance profile only bounds local merging, so garbage collection still requires an explicit GC or this switch.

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
