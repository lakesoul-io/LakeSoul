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

Leaving `index_maintenance` unset or setting it to `deferred` allows automatic unified maintenance
for both text and vector indexes; `off` is the only opt-out. Text and vector index maintenance is
never performed inline by a writer: both are deferred to the unified `lakesoul index_maintenance`
worker. `table.build_vector_index()` / `table.rebuild_vector_index()` remain one-shot build entry
points for operations and tests. All public Python vector build entry points publish a verified
source proof: `build_vector_index()`, a full-table `rebuild_vector_index()`, and a partition-scoped
`rebuild_vector_index(partition_desc=...)`. A full-table rebuild retrains and advances the epoch;
incremental and partition-scoped builds reuse the current epoch and proof-refresh untouched shards
whose partition snapshot advanced. Only direct low-level shard-builder calls without a metadata
table id remain coverage-only. Without a worker, queries fall back to an exact scan (or an
index+exact hybrid for covered files); results stay correct but lose the index speedup. In RBAC deployments the worker and explicit builds must connect as the metadata table
owner or a `BYPASSRLS` service role; see [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).
The unified worker also performs automatic text catch-up, which requires the metadata table
owner (or an equivalent owner role) because `public.text_maintenance_queue` is owner-only; a
`BYPASSRLS`-only service role can publish vector metadata but cannot consume that queue.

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
| `index_maintenance` | `deferred` (or unset, equivalent): automatic text and vector maintenance is left to the unified worker; `off`: no automatic maintenance. |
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
  ├─ cluster metadata cache (centroid, per-batch f32 params, small key offset tables)
  └─ snapshot (DataFusion query snapshot)

L2 Local SSD (all under LAKESOUL_CACHE_PATH)
  ├─ index-cache/ — vector segment cache (SegmentByteCache: immutable v2 segment /
  │    mutation files, mmap views for binary codes / keys / scalar columns / ex;
  │    LAKESOUL_INDEX_SSD_BYTES, default 1GiB) + PK locator mmap indexes
  ├─ blocks/ — generic decoded-block cache (mmap'd through page cache)
  └─ pages/ — data-page cache (LAKESOUL_CACHE / LAKESOUL_CACHE_SIZE)

L3 Object Storage (source of truth)
  └─ data files + _vector_index/...
```

Clusters are always loaded on demand; there is no eager mode.

L1 / L2 only affect speed; object storage is the only source of truth. The cache key includes the identity of the actual `ObjectStore` (display form + storage options): same-named paths under different buckets/endpoints never reuse PK locators, decoded blocks, parsed vector shards or index segment cache contents, so data from one store is never mistaken for the same index.

### Lifecycle

- **Within the same process**, a rebuilt cache instance still hits local files already written: the cache identity (including the process nonce) stays stable during one `ObjectStore` allocation;
- **After a process restart the index segment cache (L2) is adopted from disk**: files left by an earlier process are validated on first access, adopted into the LRU, and trimmed to the current budget by modification time; only missing or invalid segments are rebuilt from object storage;
- Practical effect: hot queries within the same process hit L1/L2; the first query after a cold start still has to load index segments or candidate blocks from object storage.

### Relationship with the general page cache

Index segments under `_vector_index/` are immutable objects that each cold shard reads only once, so index segment reads **bypass the data-page read-through cache** (going directly to the inner store), avoiding the extra overhead of "one HEAD + one local page write" and avoiding squeezing the data-page cache capacity; local persistent caching of index segments is handled by the shared index disk cache (`LAKESOUL_INDEX_SSD_BYTES`, under `<LAKESOUL_CACHE_PATH>/index-cache`).

The same shared index disk cache also holds the PK locator's mmapped key indexes (`<root>/index-cache/pk`): they are immutable derived index files, share the `LAKESOUL_INDEX_SSD_BYTES` byte budget and LRU with vector segments, and are independent of `LAKESOUL_CACHE` (which only controls the data-page cache).

Candidate-row reads on the exact path also bypass the data-page page cache: candidate rows issue many one-off small range reads through a raw store alias (avoiding per-read page cache accounting and duplicate caching), and decoded candidate blocks go into the generic disk-backed decoded-block cache under `<LAKESOUL_CACHE_PATH>/blocks` (keyed by store namespace, data-file identity, column/field and block layout). A hit mmaps the block through the kernel page cache instead of copying it into an anonymous heap LRU; the mapping lasts only for the query. Its capacity defaults to 10% of the internal adaptive budget and can be overridden with `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`; it is independent of `LAKESOUL_CACHE_SIZE` (data pages). Explicit `LAKESOUL_CACHE=0` disables every disk tier, including decoded blocks and the vector index cache.

## Runtime configuration

### Common environment variables

These must be set **before** `import lakesoul` (configuration is parsed once at process start; later changes have no effect):

| Variable | Default | Effect |
|---|---|---|
| `LAKESOUL_CACHE` | unset | Disk cache switch. Unset: data-page cache off, vector index/decoded-block disk caches use their budgets. Truthy (`1`/`true`/`on`/other non-empty): data-page cache on as well. `0` / `false` / `off`: disable **all** disk tiers (pages, index-cache, blocks), including vector segment and decoded-block caches |
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | Unified local disk cache root: data pages in `<root>/pages`; immutable index/derived files (vector segments, PK locator indexes) in `<root>/index-cache`; decoded blocks in `<root>/blocks` |
| `LAKESOUL_CACHE_SIZE` | `1GiB` (when the data-page tier is enabled) | Capacity of the data-page DiskCache only; `0` disables the data-page tier |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB` | **Capacity of the shared index/derived disk cache**: vector L2 index segments and PK locator mmap indexes; `0` disables it; independent of the data-page cache |

The vector L2 (index segment cache) defaults to **1 GiB**; use `LAKESOUL_INDEX_SSD_BYTES` to adjust it or set `0` to disable it. The data-page DiskCache is disabled when `LAKESOUL_CACHE` is unset; set `LAKESOUL_CACHE=1` to enable it, with capacity controlled by `LAKESOUL_CACHE_SIZE`. Decoded exact-rerank blocks use the separate disk-backed decoded-block cache (`<root>/blocks`, default 10% of the internal adaptive budget, or `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`).

```bash
export LAKESOUL_CACHE=1
export LAKESOUL_CACHE_PATH=/data/lakesoul/cache
export LAKESOUL_CACHE_SIZE=100GiB

# Optional: independent persistent cache for index files (vector segments + PK indexes)
export LAKESOUL_INDEX_SSD_BYTES=20GiB
```

### Internal memory budgets

There is no public vector-memory environment variable. In-memory cache metadata and the default query admission budget use an internal adaptive budget: **40% of the machine/cgroup memory limit, clamped to 1–32 GiB**. It is split as follows:

```text
internal adaptive budget
  ├─ cluster metadata budget  ~90%   (overridable via LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES)
  ├─ snapshot budget          ~90%   (shares cluster shard Arcs; overridable via LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES)
  ├─ decoded-block disk budget ~10%  (disk capacity under <root>/blocks; overridable via LAKESOUL_VECTOR_BLOCK_CACHE_BYTES)
  └─ query work              controlled separately by LAKESOUL_VECTOR_QUERY_BUDGET_BYTES (default: internal adaptive budget)
```

Large decoded segment data (binary codes, keys, scalar columns, ex payload) lives in the mmap/page cache and is not anonymous heap; the cluster budget mostly bounds remaining metadata and the number of retained mappings. Explicit `LAKESOUL_CACHE=0` disables all disk tiers and zeroes the cache budgets, while the query working-set budget remains available.

### Vector block tuning (expert parameters)

The exact path decodes candidate rows block by block (not a whole-file payload). The following variables are for fine-grained control:

| Variable | Default | Notes |
|---|---|---|
| `LAKESOUL_VECTOR_BLOCK_BYTES` | unset (fixed 256 rows) | When set, target block size in bytes; the block row count is derived from the row width |
| `LAKESOUL_VECTOR_BLOCK_ROWS` | 256 | Set the number of rows per block directly (overrides byte-derived result) |
| `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` | 10% of the internal adaptive budget | Disk-backed decoded-block cache capacity (bytes under `<LAKESOUL_CACHE_PATH>/blocks`, read via mmap/page cache) |
| `LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE` | on | Whether to reuse an already-open `VectorBlockSource`; `0` disables |
| `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` | 90% of the internal adaptive budget | Cluster metadata cache capacity |
| `LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES` | 90% of the internal adaptive budget | Snapshot cache capacity |

### Storage format and layout

The vector index has exactly one production format and no experimental layout switches:

- New indexes always write **v2 segments**: the core region (header, centroid, ids, batch data, scalars) comes first, the ex payload has a fixed stride, and there are per-vector CRCs, a core CRC and a fixed trailer;
- For a cluster with a single segment whose file is in the local L2, FastScan binary codes, key bytes, the four f32 scalar columns and candidate ex data are sliced zero-copy from the mmap; keys use a 4-byte offset table, scalar columns read unaligned little-endian f32, and only small per-batch FastScan f32 params are copied to an aligned buffer; version/birth use uniform scalars;
- Clusters with multiple segments (base + delta), or clusters whose files are not in L2, decode the whole segment residently (a single read); correctness does not depend on the cache.

The local index cache is configured with `LAKESOUL_INDEX_SSD_BYTES`: **1GiB** by default; set it explicitly to `0` to disable it. The cache lives at `<LAKESOUL_CACHE_PATH>/index-cache` and its budget is shared with PK locator indexes. When enabled, hot indexes use the zero-copy layout; when not enabled, all clusters are loaded residently. `LAKESOUL_VECTOR_SEARCH_PROFILE` still prints batch diagnostics to stderr (`[batch-refine]`, `[ex-split]`).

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
| `LAKESOUL_INDEX_GC_EVERY` | `16` | Text-index build GC cadence; vector index writes build nothing and vector reclamation uses the registry/paged GC instead |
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
rm -rf "$LAKESOUL_CACHE_PATH"      # unified root: pages/ (data pages), index-cache/ (vector segments + PK indexes), blocks/ (decoded blocks)
```

There is no separate payload directory (the exact path no longer generates whole-file payloads).

| Symptom | Cause | Fix |
|---|---|---|
| First query is slow | index / blocks not cached | warm up (run one search first), configure `LAKESOUL_INDEX_SSD_BYTES` |
| index-only is slow after restart | index not in L2 | enable `LAKESOUL_INDEX_SSD_BYTES` |
| exact is repeatedly slow | decoded-block cache too small or not configured | increase `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` |
| exact falls back to the plain reader | all disk caches disabled or decoded-block budget zero | unset `LAKESOUL_CACHE=0` and ensure a positive block budget |
| cache configuration has no effect | set after `import lakesoul` | restart the process and set it before import |
| vector L2 or PK index has no effect | index disk cache disabled | set `LAKESOUL_INDEX_SSD_BYTES` to a positive size |
| low recall | `nprobe` / `total_bits` too small | increase the parameters or rebuild the index |
| slow writes | explicit text/vector index builds run synchronously in the caller's session (normal writes only commit data) | keep writes on the commit-only path; remove inline `build_text_index()`/`build_vector_index()` calls and let the deferred `lakesoul index_maintenance` worker catch up |
