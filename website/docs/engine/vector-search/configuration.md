---
sidebar_position: 3
---

# Vector search configuration

Two groups of settings control vector search: the **per-column index build
parameters** stored in the table property `vector_index_columns`, and the
**process/session runtime settings** that control caching, probing and batch
execution.

## Index build parameters

Every entry of the `vector_index_columns` JSON array accepts the following
fields. Only `column` and `dim` are required.

| Field | Default | Meaning |
| --- | --- | --- |
| `column` | required | Vector column name |
| `dim` | required | Vector dimension; must match the column's list size |
| `nlist` | `256` | Number of IVF clusters. Larger is more precise but builds slower and needs a higher `nprobe` |
| `total_bits` | `7` | RaBitQ bits per dimension; `1`–`9` are supported |
| `metric` | `L2` | `L2` (Euclidean) or `IP` (inner product) |
| `rotator_type` | `FhtKac` | Random rotation: `FhtKac` (fast, default) or `Matrix` |
| `seed` | `42` | Random seed for the rotation and k-means |
| `use_faster_config` | `true` | Faster quantization mode with < 1% accuracy loss |
| `rebuild_mode` | `auto` | `auto` rebuilds a shard when a cluster drifts past `max_delta_ratio`; `none` only appends deltas |
| `max_delta_ratio` | `1.0` | Per-cluster rebuild trigger: `delta_vectors / base_vectors > max_delta_ratio` |
| `gc_enabled` | `true` | Delete superseded index files after commits (best effort) |
| `gc_grace_seconds` | `3600` | Superseded files younger than this are kept for readers of old commits |
| `gc_keep_generations` | `1` | Generations to keep, including the current one |

```python
table = catalog.create_table(
    "documents",
    path="s3://my-bucket/warehouse/documents",
    schema=documents_schema,
    primary_keys=["id"],
    vector_index=[{
        "column": "embedding",
        "dim": 768,
        "nlist": 256,
        "total_bits": 7,
        "metric": "L2",
        "rotator_type": "FhtKac",
        "seed": 42,
        "use_faster_config": True,
        "rebuild_mode": "auto",
        "max_delta_ratio": 1.0,
    }],
)
```

The same JSON is accepted in SQL:

```sql
OPTIONS (
  'vector_index_columns'
    '[{"column":"embedding","dim":768,"nlist":256,"total_bits":7,"metric":"L2"}]'
)
```

Vector index maintenance is **deferred-only**. Neither the native
Rust/DataFusion write path nor the Python SDK builds or rebuilds a vector index
during a write: the write commits data and returns, and the resident
maintenance worker (`lakesoul-vector-maintenance`) publishes the index later
through the existing claim/lease/staging control plane. Queries keep returning
correct results in the meantime by falling back to the exact scan (or an
index+exact hybrid when a source proof already covers older files).
`table.build_vector_index()` / `table.rebuild_vector_index()` remain the
explicit one-shot build/rebuild entry points for operations and tests.

Related table-level properties:

| Property | Default | Meaning |
| --- | --- | --- |
| `hash_bucket_num` (create-table argument) | `4` | Hash buckets per partition; each bucket is a separate index shard |
| `index_maintenance` | unset | Set to `deferred` to defer text index maintenance as well; vector indexes are always deferred |
| `vector_index_maintenance` | `deferred` (persisted on table creation) | The only supported vector maintenance mode; `inline` is rejected |

`vector_index_columns` itself can be read or set as a raw JSON table property;
`create_table(vector_index=...)` is the validated shorthand.

## Compaction parameters

Upserts append delta runs; compaction merges them. There are three places to
configure it: the write-time maintenance switch, the `vector_index_maintenance`
table property, and the resident maintenance worker.

| Property | Default | Meaning |
| --- | --- | --- |
| `vector_index_maintenance` | `deferred` | Writes commit data only; the worker (or an explicit build) publishes the index. `inline` is no longer supported |
| `rebuild_mode` (per index entry) | `auto` | `auto` re-clusters a shard when a cluster crosses `max_delta_ratio`; `none` only appends deltas |
| `max_delta_ratio` (per index entry) | `1.0` | Per-cluster trigger for the rebuild policy: `delta_vectors / base_vectors > max_delta_ratio` |
| `shard_max_delta_ratio` (per index entry) | `0.1` | Shard-level uniform-drift trigger. On worker-managed (`deferred`) balanced tables this is the only whole-shard retrain trigger; `0` disables it |
| `vector_maintenance_mode` | `balanced` (persisted for vector tables) | The worker enforces the layout invariants below. The maintenance worker's reconciliation only picks up balanced tables, so vector tables default to this |

The writer never folds vector runs. All catch-up, LIRE local folding and
retraining happens in the maintenance worker, which is why a vector table
needs a worker (daemon or scheduled `--once`) to get its index updated. An
explicit `build_vector_index()` rebuild must keep the data-commit order of its
active file list: the builder assigns per-file source ranks in list order and
newer ranks win, so sorting the list would make stale vectors outrank current
ones.

The worker is configured with a profile; the rest are advanced overrides that
stay available for individual tuning:

| Setting | `--profile=online` | `--profile=maintenance` | Meaning |
| --- | --- | --- | --- |
| `--poll-millis` | `50` | `20` | Queue poll interval (CLI floor 20 ms) |
| `--bounded-consolidation` | off | on | Merge runs under the per-pass budget |
| `--watermark-consolidation` | off | on | Discover debt from real watermarks instead of only explicit claims |
| `--max-segments-per-cluster` | `8` | `2`–`3` | Watermark: a cluster needs merging when its run count exceeds this |
| Catch-up switches | defer on, lagging publication on, throttle 1000 ms | all off | Whether the online write window also consolidates |
| Skip over-budget shards | on | on | Do not revisit shards that exceed the metadata budget |

Fixed internal budgets (not user-facing): at most 4 runs per publication, 4 MiB
metadata per publication, 8 shards per claim, 2 attempts per shard. Whole-claim
and per-shard durations are bounded as well.

### Bounded segments and local rewrites

The maintenance worker keeps a layout invariant instead of rewriting the shard
on every write batch:

- The worker's `CONSOLIDATE` action is a LIRE-style local COW rewrite. Every
  cluster that received delta postings is folded into one new base segment
  holding the current posting plus the new vectors with the durable mutation
  state applied, and published as an atomic same-generation layout replacement.
  One publication packs every cluster folded by that pass into a single object;
  clusters without deltas keep their current segment, so the work is
  proportional to the changed rows instead of the shard size. This is the
  default for worker-managed balanced tables — no extra switch.
- A cluster's query-visible segments stay at or below `K`
  (`--max-segments-per-cluster`, `2` in the maintenance profile); after a local
  fold a cluster holds exactly one segment until the next delta publication.
- A periodic whole-shard **retrain** keeps the centroids current under
  long-running upserts. Folding deltas locally would hide the delta-segment
  drift signal forever, so the worker uses the durable mutation chain instead:
  its entries are exactly the keys changed since the last retrain, and a local
  fold preserves them. When `changed_rows / live_rows` exceeds
  `shard_max_delta_ratio` (default `0.1`) the shard is rebuilt with freshly
  trained centroids in a new generation, which also applies the mutations,
  clears the chain and resets the object layout. The cadence therefore follows
  the churn *fraction*, not the absolute row count: ~5 rounds at 2% churn per
  round on 100k rows, ~50 rounds at 0.2% on 1M rows. Queries keep serving the
  previous generation until the atomic switch.
- `LAKESOUL_VECTOR_AUTO_REPACK_MUTATIONS` (default `0`, operator opt-in)
  re-enables the layout-only repack that reuses the current centroids; the
  version dimension (`LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS`) stays off by
  default because same-generation versions grow with every publication.
  `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` overrides `K` for experiments (`0`
  disables the bound). Inline auto-building is no longer supported, so this
  bound now only affects the worker's local rewrite target and explicit
  incremental builds.
- On a worker-managed table (`vector_index_maintenance=deferred` with
  `vector_maintenance_mode=balanced` and a positive `shard_max_delta_ratio`),
  localized per-cluster drift is delegated to the local rewrite phase and the
  whole shard is retrained only when the shard-level `shard_max_delta_ratio` is
  exceeded. There is no inline maintenance path any more.
- Publishing makes the index usable: the worker marks
  `vector_index_available` **before** it captures the source proof, so the
  proof records the same `vector_index_epoch` it is published under. Marking
  afterwards would bump the epoch and immediately stale the fresh proof, and
  every query would fall back to the legacy scan.

### Recommended operating model

- **Online**: `--profile=online` keeps the write path free of merging — the
  profile installs the defer / lagging-publication / throttle switches itself;
  measured drain is about 1.1 s even with ~1000 segments of real debt, with zero
  merge events.
- **Maintenance window**: stop deferring and run `--profile=maintenance` during
  low peak. With a 1008 → 760 segment debt the window converges in about 37 s
  (runs-per-publication 2 → 4 cut 78.7 s → 52.1 s, and poll 50 → 20 ms cut it
  further); segment count, `ANN 0.975` and `MOR 1.0` stay unchanged.
- **After the window**, verify the segment count. About one run in six stops
  above the target because no cluster exceeds the run threshold
  (`remaining=false` is the contract); run the window once more instead of
  loosening thresholds.

### Deferred-only migration and the maintenance daemon

Vector maintenance has exactly one mode now:

- **New tables**: `create_table(vector_index=...)` persists
  `vector_index_maintenance=deferred` and `vector_maintenance_mode=balanced`
  automatically, so a created table is picked up by the worker as soon as one
  runs against it. Nothing is built inside the write call.
- **Existing inline tables**: a table whose properties still say `inline` (or
  that has no maintenance property at all) is treated as deferred on the next
  write — the write commits data and does not rebuild the index. Queries fall
  back to the exact scan until a worker publishes a source proof. Run the
  worker once (or `table.build_vector_index()`) to migrate the table; then keep
  a worker running.
- **No worker**: vector search still works but stays on the exact-scan
  fallback; `table.build_vector_index()` publishes a one-shot index snapshot
  for the current data version.

Run the daemon (one process can serve every table when `--table-id` is
omitted; multiple processes coordinate through the claim/lease tables):

```bash
lakesoul-vector-maintenance --profile=maintenance --poll-millis 100 \
  --vector-gc-auto=true --object-store-options /path/to/options.json
```

`--vector-gc-auto=true` periodically reclaims superseded vector objects; the
maintenance profile alone keeps consolidation bounded but leaves garbage
reclamation to explicit GC sweeps.

Diagnostics (`LAKESOUL_VECTOR_BUCKET_TIMING`, `VECTOR_CONSOLIDATION_PREP/MERGE`,
`VECTOR_READ_PHASE`, `LAKESOUL_VECTOR_*_TIMING`) are off by default and only
needed when attributing time; see
[API](api.md#upsert-compaction-and-automatic-compaction) for the printed fields.

## Cache tiers

The vector caches are **per process**, in three tiers.  For the exact key layout, budgets,
eviction order and invalidation rules see [Architecture and caching §5](architecture.md#5-caching).

```text
L1  process memory
    cluster cache (probed clusters) / query snapshot / decoded vector blocks
L2  local SSD
    index segment cache (immutable v2 segments; mmap -> core resident + zero-copy ex)
    LAKESOUL_INDEX_SSD_BYTES, default 1GiB when the vector cache is on
L3  object store
    data files + _vector_index/...   (source of truth)
```

Clusters always load on demand: the old eager mode and the
`LAKESOUL_VECTOR_LAZY_INDEX` switch are removed.

Only latency depends on L1/L2; the object store is always authoritative. A
miss re-reads from L3 and refills the upper tiers. In vector context **L2 means
the index segment cache** (`LAKESOUL_INDEX_SSD_BYTES`), not the shared DiskCache. Cache entries are keyed by
the object store's allocation identity as well as the path, so two buckets or
endpoints that serve the same relative path never share entries.

### Lifetime and process boundaries

- **Same process: reuse works.** Rebuilding a cache instance inside a running
  process keeps hitting the files already written to the local caches, because the
  object-store allocation (and its token in the cache key) stays stable.
- **Process restart: the caches are rebuilt, not reused.** The index segment
  cache (L2) does not hit entries written by a previous process. Contents left in the cache
  directories are lazily scanned, adopted or evicted by modification time and
  the current budget, and entries are rewritten on demand. Plan for a cold
  first query after every restart unless you warm the cache.
- **Multiple processes do not share capacity.** Capacity accounting is per
  process, not a global quota for a shared directory. Give each process its own
  cache directory, or accept that entries are duplicated on disk.
- **Vector search does not take the generic page cache by storm.**
  `_vector_index` segments are read through the index segment cache, which has
  its own budget (`LAKESOUL_INDEX_SSD_BYTES`). Exact
  candidate vectors are decoded block by block on demand instead of reading
  whole columns or going through the generic page cache; the decoded blocks are
  admitted to the shared DiskCache, so size `LAKESOUL_CACHE_SIZE` for the
  exact working set.

The L1 budget is split internally between the cluster cache (about 60%), the
decoded-block cache (about 30%, when exact re-rank is active) and snapshot and
query buffers. Index-segment caching is a separate, explicitly sized layer
(`LAKESOUL_INDEX_SSD_BYTES`, default 1 GiB); it is the vector L2 and is not
carved out of the shared DiskCache capacity.

Environment variables are read once per process, when the cache is first
initialized. Set them before importing the Python package or starting the
server; changing them later has no effect.

## Runtime configuration

### Cache and IO

| Variable | Default | Meaning |
| --- | --- | --- |
| `LAKESOUL_VECTOR_CACHE` | on | Master switch for the vector caches; `0`/`false` disables L1 and the L2 index segment cache (queries still work, but cold; exact falls back to the reader path) |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | `512MiB` | L1 total budget (parsed index, lazy clusters, snapshot, decoded blocks, query buffers) |
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | root of the shared DiskCache (data pages, PK index, decoded blocks); not the vector L2 |
| `LAKESOUL_CACHE_SIZE` | `1GiB` when `LAKESOUL_CACHE` is enabled | capacity of the shared DiskCache; `0` disables it |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB` when the vector cache is on; `0` disables it | **vector L2**: index segment cache capacity. Independent of `LAKESOUL_CACHE_SIZE` |
| `LAKESOUL_INDEX_SSD_DIR` | `<LAKESOUL_CACHE_PATH>/index-cache` | Directory of the index segment cache |

Block tunables (expert overrides; the defaults are derived from the L1 budget
and rarely need changing):

| Variable | Default | Meaning |
| --- | --- | --- |
| `LAKESOUL_VECTOR_BLOCK_BYTES` | `256KiB` | Target size of one decoded exact-re-rank block |
| `LAKESOUL_VECTOR_BLOCK_ROWS` | derived (32–1024 per block) | Fixed number of rows per decoded block, overriding `BLOCK_BYTES` |
| `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` | ~30% of L1 (256 MiB in legacy mode) | L1 budget for decoded blocks |
| `LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE` | on | Set to `0` to disable caching of opened block sources |

Example for a search service with a 8 GiB memory budget and a 100 GiB SSD
cache, plus a dedicated 20 GiB index cache:

```bash
export LAKESOUL_VECTOR_CACHE=1
export LAKESOUL_VECTOR_MEMORY_BYTES=8GiB
export LAKESOUL_CACHE_PATH=/data/lakesoul/cache
export LAKESOUL_CACHE_SIZE=100GiB
export LAKESOUL_INDEX_SSD_BYTES=20GiB
export LAKESOUL_INDEX_SSD_DIR=/data/lakesoul/index-cache
```

### Segment format and layout

The vector index has one production format; there are no experimental layout flags:

- New indexes always write **v2 segments**: a core section (header, centroid, ids, batch data, scalars) first, fixed-stride ex payloads, per-vector CRCs, a core CRC and a fixed trailer.
- Single-segment clusters whose segment file is present in the local L2 cache keep only the core resident and slice candidate ex bytes zero-copy from a memory map.
- Multi-segment clusters (base + delta) and clusters whose files are not in L2 decode resident in one read; correctness never depends on the cache.

Size the vector L2 index cache with `LAKESOUL_INDEX_SSD_BYTES` (default `1GiB` when the vector cache is on; `0` disables it). With it enabled, warm indexes get the zero-copy layout; without it every cluster loads resident. `LAKESOUL_VECTOR_SEARCH_PROFILE` still prints batch diagnostics (`[batch-refine]`, `[ex-split]`) to stderr.

### Metadata freshness, maintenance and leases

| Variable | Default | Meaning |
| --- | --- | --- |
| `LAKESOUL_METADATA_TTL_MS` | `0` (disabled) | Reuse table/partition metadata for up to N ms per statement. `0` keeps every statement on the current metadata; enabling it makes concurrent commits and DDL visible within N ms |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | Amortize write-path index GC over every N writes (unless the grace period is 0) |
| `LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS` | `300` | Time-to-live of reader index leases |
| `LAKESOUL_VECTOR_EXACT_OVERFETCH` | unset | Per-process override for `exact_overfetch`; when set it takes precedence over the session setting |
| `LAKESOUL_ALLOW_INDEX_DDL` | unset | Set to `1` to allow destructive `lakesoul_drop_vector_index(...)` calls from SQL; without it only `dry_run` works |

Object-store credentials for index builds are read from the
`LAKESOUL_OBJECT_STORE_*` variables when no explicit `store_config` /
`object_store_options` is passed. See the
[configuration reference](../../reference/configuration.md) for the general
metadata and object-storage variables.

### Session settings

These are per connection (DataFusion session or pgwire connection) and can be
set with SQL:

```sql
SET lakesoul_vector_search.nprobe = 64;
SET lakesoul_vector_search.rerank = 'index';
SET lakesoul_vector_search.parallelism = 4;
SET lakesoul_vector_search.deferred_payload = true;
SET lakesoul_vector_search.exact_overfetch = 10;
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `nprobe` | `64` | IVF clusters probed per bucket |
| `rerank` | `index` | `index` orders by the quantized index distance; `exact` re-ranks candidates against the stored vectors |
| `parallelism` | `1` | Clusters probed concurrently per search; the result set is unchanged |
| `deferred_payload` | `true` | Read payload columns only for the rows the limit can return |
| `exact_overfetch` | `10` | Candidates per bucket in exact mode (`top_k × exact_overfetch`) |

The pgwire endpoint accepts the pgvector spelling as an alias:
`SET ivfflat.probes = 64`.

Native batch execution has its own bounded controls:

```sql
SET lakesoul_vector_batch.query_window = 256;
SET lakesoul_vector_batch.parallelism = 0;
SET lakesoul_vector_batch.io_concurrency = 8;
SET lakesoul_vector_batch.memory_bytes = 134217728;
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `lakesoul_vector_batch.query_window` | `256` | Queries per window (1–256) |
| `lakesoul_vector_batch.parallelism` | `0` | CPU workers per window; `0` uses the process default |
| `lakesoul_vector_batch.io_concurrency` | `8` | Concurrent object/vector-block reads (1–64) |
| `lakesoul_vector_batch.memory_bytes` | `134217728` | Transient batch memory budget (at most 128 MiB) |

## Next

- [API reference](api.md) — the complete Python, SQL and pgwire surface.
- [Benchmarks](benchmarks.md) — measured recall and throughput.
