---
sidebar_position: 8
sidebar_label: Upsert and compaction
---

# Upsert and compaction (vector-index maintenance)

This page describes how the vector index is maintained over LSM/MOR upserts: the deferred write path, delta appends, LIRE local folding, generation ratio retraining, GC and operations. See [IVF-RaBitQ build](ivf-rabitq-build.md) for construction and [Query optimization](query-optimization.md) for searches.

## 1. Premise: the vector index is a rebuildable sidecar

LakeSoul upserts are handled by the native layer: immutable data files + PostgreSQL metadata + merge-on-read (MOR), CAS transaction commits, tombstones/CDC semantics, and unchanged snapshot/time-travel/partition/catalog behavior.

The vector index only does two things:

1. record which data files are already covered (source proof);
2. provide ANN candidate primary keys.

It can therefore be appended to, rewritten, discarded or rebuilt without affecting committed data — the premise for not changing lakehouse core semantics. All vector maintenance goes through the existing control plane: `index_shard` / `index_commit` / `index_source_snapshot` / `index_read_lease` / staging (`_builds/...`).

## 2. Deferred single maintenance mode

All write paths (Rust/DataFusion writer, Python `write_arrow`, daft writer) **only commit data**; they never build or rebuild the index inline:

- One write round is typically ~50 ms (median **53 ms** in the 1000-round run);
- New tables persist `vector_index_maintenance=deferred` and `vector_maintenance_mode=balanced`; an explicit `inline` value is rejected;
- The maintenance worker (daemon or scheduled `--once`) publishes the index through claim/lease/staging;
- Queries fall back to exact scan until the source proof exists, staying correct;
- `build_vector_index()` / `rebuild_vector_index()` are explicit one-shot build/rebuild entry points, not inline maintenance.

Worker entry points:

```bash
# Long-running production worker (one process can serve all tables; omit --table-id)
lakesoul-vector-maintenance --profile maintenance \
  --object-store-options /path/to/options.json

# One-shot catch-up for one table
lakesoul-vector-maintenance --table-id <uuid> --once \
  --object-store-options /path/to/options.json

# Trigger one CONSOLIDATE explicitly (operations/testing)
lakesoul-vector-maintenance --table-id <uuid> --trigger-consolidation \
  --object-store-options /path/to/options.json
```

> The worker connects with a metadata role that can publish vector metadata:
> the metadata table owner or a `BYPASSRLS` service role. In RBAC deployments
> `--once` and consolidation invoked from a tenant session are rejected;
> explicit GC from a tenant session is not admitted (it reclaims nothing). Use
> the service-role connection documented in
> [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).

## 3. What one maintenance round does

### 3.1 Catch-up (DATA → index)

1. The worker discovers a new data version for a partition from the maintenance queue/watermark;
2. It reads the new data files and assigns source ranks in commit order;
3. It builds delta segments for uncovered files into staging and commits a new `index_commit` plus `index_source_snapshot` (source proof);
4. After publication `vector_index_available` stays consistent with the epoch/guard and queries can use the index immediately.

### 3.2 LIRE local COW folding (compaction)

When a cluster receives delta postings the worker rewrites it **inside the same generation**:

- It folds the cluster's current base vectors and new vectors (applying the durable mutation chain) into **one new v0 base segment**;
- The new commit is published by atomic layout replacement: untouched clusters still point to their old segments;
- One publication packs all folded clusters of the round into **one pack object**, reducing object count and write amplification;
- The cost scales with the current data of the touched clusters, not the whole shard — much cheaper than a full rebuild.

**Segment bound**: `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` (default 2, 0 disables) caps the query-visible segments per cluster; the worker folds locally when the cap is exceeded, so queries never slow down linearly with unbounded segments.

### 3.3 Generation ratio retraining (preventing centroid drift)

Local folding absorbs delta signals into the base, so the delta-based drift signal disappears. Full-shard retraining therefore uses the **durable mutation chain**:

- The mutation chain records keys changed since the last retrain; local folding does **not** clear it;
- When `changed rows / live rows > shard_max_delta_ratio` (default 0.1), the shard is fully retrained: re-run k-means, create a new generation, switch atomically, apply mutations, clear the chain and reset the object layout;
- Retraining scales with the **change ratio**, not absolute row count: 100k rows with 2% changed per round retrain about every 5 rounds; the 1000-round SIFT run retrained **46 times** (about every 21 rounds);
- The switch is atomic: queries keep reading the old generation until it completes, and the source proof prevents mixing.

### 3.4 Concurrency control and fencing

- Each shard has one claim/lease owner at a time (`claim_maintenance_actions`); staging artifacts carry the lease token and publication validates source proof/guard/epoch;
- Commits use CAS/optimistic concurrency; if the source data or index head changed, the publication is abandoned and retried without overwriting another writer;
- `index_read_lease` protects queries reading an old snapshot; GC checks leases and grace before deleting.

## 4. Operational parameters and tuning

| Parameter | Default | Notes |
|---|---|---|
| `vector_index_maintenance` | `deferred` (auto on new tables) | the only supported vector maintenance mode |
| `vector_maintenance_mode` | `balanced` (auto on new tables) | the worker takes over catch-up/folding/retraining |
| `shard_max_delta_ratio` | 0.1 | full-shard retrain threshold (ratio, data-size independent) |
| `max_delta_ratio` | 1.0 | per-cluster rebuild threshold for explicit incremental builds/non-balanced tables |
| `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` | 2 | query-visible segments per cluster; 0 disables |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | deployment | vector process memory budget |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | L2 segment cache (see cache design) |
| `--profile` | `maintenance` | worker profile: `online` (50 ms poll, catch-up first) or `maintenance` (20 ms poll, bounded consolidation) |

- High write volume/churn: shorten the worker poll interval or run more workers (claims coordinate per table/partition);
- Recall drifting down: check whether retraining fires (mutation chain/ratio); temporarily lower `shard_max_delta_ratio` for more frequent retraining (higher cost);
- CDC/deletes: the worker does not auto-publish CDC-table indexes; use an explicit build or a dedicated path; query results follow native MOR/CDC semantics.

## 5. GC: why explicit reclamation is needed

Index objects are immutable MVCC-style objects: every publication writes new packs/commits/selectors/source proofs, and objects superseded by a newer commit/generation become garbage. There are two reclaim paths:

1. **Automatic GC** (worker background passes): bounded passes reclaim by generation/lease/grace;
2. **Explicit GC**: `table.gc_vector_index_objects(column="vec", grace_seconds=..., keep_generations=1)` (Python/operations) or paginated explicit GC.

### 5.1 Measured limitation of long runs (root-caused)

- Auto-GC may delete nothing in a long run: `retire_vector_objects` has a **1024-commit / 16 MiB segments-json history budget**; each local fold writes a commit describing thousands of segments, so after a few hundred rounds history reaches ~125 MB and auto-GC conservatively defers (1000-round run: auto-GC **7,330 passes, objects_deleted=0**);
- Paginated explicit GC is subject to the same admission limit; the protocol also **deliberately excludes same-generation replacement objects**, so old packs in the same generation can only be reclaimed after a generation switch; the retrain period (~20 rounds) sets the plateau height;
- Production/long runs must therefore schedule **explicit GC** (maintenance window) as a backstop.

### 5.2 Validated operational recipe

In the 1000-round SIFT run, running every three minutes:

```python
table.gc_vector_index_objects(column="vec", grace_seconds=0.0, keep_generations=1)
```

produced **197 passes, 26,334 objects / 30.7 GB reclaimed**, kept the index bucket at a **240–880 MB** plateau (down from a ~1.24 GB peak) and disk at 12–29 GB; recall/p50/segK were unaffected (recall 0.9823–0.9909, p50 median 2.89 ms, segK=1).

`grace_seconds=0` suits controlled benchmarks/maintenance windows; production should use a grace covering the read-protection window (e.g. 300–3600 s) or run in an off-peak window. The index is a rebuildable sidecar; GC correctness is bounded by source proof/lease/grace.

In RBAC deployments explicit GC must run with a service-role connection (metadata owner or `BYPASSRLS`); from a tenant session the pass is not admitted and reclaims nothing.

### 5.3 Size reference (1000 rounds, 600k rows)

- Periodic-GC plateau: bucket **240–880 MB**;
- After the final rebuild: **815 MB**; after the final explicit GC: **568 MB / 135 packs**;
- Post-GC queries: p50 **3.57 ms**, p99 **5.54 ms**, recall **0.99**;
- For comparison, SIFT 100k live encoded data is ~30 MB; most of the bucket is history/pending-reclaim objects — do not read bucket size as "index data size".

## 6. Why not inline automatic maintenance

Measured cost of inline (building the index inside the write path):

| Mode | One write round | Write amplification (strict writer bytes) | segK |
|---|---:|---:|---:|
| inline | 0.5–2 s (2 s+ on retrain rounds) | 13.05× | 2–8 |
| deferred + worker | **50–63 ms** | **6.25×** | **1** |

The inline bottleneck is object-store upload plus per-shard build/rebuild serialized in the write call; deferred moves maintenance off the critical path and coordinates with claim/lease, avoiding multi-writer contention. After migration, old inline tables are treated as deferred (never silently rebuilt); run the worker once or do an explicit build to migrate. See results document §67 and [Benchmarks](benchmarks.md) for the decision and data.

## 7. Invariants and migration advice

- Vector maintenance only writes sidecar objects and vector-specific metadata; it **does not change native data files, transactions/CAS, MOR/CDC, snapshots, partitioning or catalog semantics**;
- The write path never rolls back data when index publication fails; the index is rebuildable;
- Old inline tables: the next write is treated as deferred; queries fall back to exact until the worker/explicit build publishes proof;
- New tables: automatically deferred+balanced; keep the worker running for automatic maintenance;
- Need the index immediately: use explicit `rebuild_vector_index()` (one-shot, not inline maintenance);
- In RBAC deployments the vector ledger is service-owned: tenants write data and text-index rows and read vector metadata, but publish/GC vector metadata only through the metadata owner or a `BYPASSRLS` service role.

## 8. Troubleshooting

| Symptom | Check |
|---|---|
| Queries always fall back to exact | `vector_index_available`, source-proof coverage, epoch/guard, worker liveness, whether the table is CDC |
| Index bucket keeps growing | whether auto-GC is fully deferred (`VECTOR_GC_AUTO` in daemon logs), whether explicit GC is scheduled, whether generations switch |
| Segment count/latency grows | segK metric, whether CONSOLIDATE ran, `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` |
| Recall drops | whether retraining fired (mutation/ratio), whether build order was disturbed, stale sources |
| Writes are slow | leftover old inline paths/explicit builds on the write path, worker polling/load, object-store I/O |
