---
sidebar_position: 8
sidebar_label: Upsert and compaction
---

# Upsert and compaction (vector-index maintenance)

This page explains how the vector index stays usable on a table that is continuously upserted: what the write path does, who builds the index and when, how index segments are merged (compaction), when a full retrain is required, and how to observe and reclaim objects. See [IVF-RaBitQ build](ivf-rabitq-build.md) for construction parameters, [Query optimization](query-optimization.md) for search settings and [Benchmarks](benchmarks.md) for measurements.

After reading it you should be able to answer five questions:

1. After a write, why is the index not immediately usable — and are query results still correct?
2. Who builds the index in the background, how is it deployed, and how do I confirm it is working?
3. Why do index segments multiply, what exactly does compaction change, and what does it cost?
4. When must the whole shard be retrained instead of locally folded?
5. The index directory keeps growing: which knobs exist and what should I do?

## 0. Four words first

The index side has few concepts, but these four run through the whole page. The rest of the text uses exactly these names.

| Term | Meaning | Where it lives |
|---|---|---|
| **Source proof** | Metadata written with an index commit that declares *which data files of the snapshot this index covers* | Written in the same transaction as the index commit; queries read it to decide whether the index is usable |
| **Segment** | The smallest readable index object: a batch of primary keys plus their vector encoding (v0), organized per cluster | Objects under `_vector_index/<column>/<bucket>/<generation>/...` |
| **Cluster** | An IVF bucket; there are `nlist` of them, and one cluster may map to several segments | Cluster id inside segments |
| **Generation** | The index version produced by a **full retrain**. Local folding stays inside one generation; switching generation is the global retrain | The `<generation>` path component; switched atomically |

> Naming: the table property calls this mode `deferred` (literally "postponed"). This page calls it **"commit first, index later"**, or the action **"background build"**. It means one thing only: **the write path commits data, and a background process builds the index afterwards**. The data layer — data files, transactions/CAS, MOR/CDC, snapshots, partitions, catalog — is untouched.

## 1. Conclusion: writes commit data, a worker builds the index

A write does two things: write immutable data files, commit metadata. The index is not on the write path.

![The commit-first, index-later lifecycle: the write path only commits data files and metadata; a background worker claims maintenance-queue work with a lease, builds delta segments for uncovered files and publishes the source proof, then folds clusters locally within the same generation at the occupancy watermark and retrains on the mutation-chain ratio; queries still return exact top-k while the index is missing or behind](/img/vector-upsert-lifecycle.en.svg)

Three invariants; every detail below follows from them:

1. **The data commit never waits for the index.** A failed index publication does not roll back data and does not block the next write; the index is a rebuildable sidecar.
2. **Query correctness does not depend on the index.** The index only supplies *candidate primary keys*; final distances come from the data column, and files the index does not cover are scored exactly.
3. **Maintenance writes index objects and index metadata only.** It does not touch data files or transactions; it goes through `index_shard` / `index_commit` / `index_source_snapshot` / `index_read_lease` and `_builds/…` staging.

One consequence matters: **an index that lags behind is a normal state, not a failure.** While it lags, queries get slower (exact scan) but stay correct.

## 2. From write to searchable: a complete example

A small table walks through create → write → index not ready → build → searchable. The Python and psql forms are equivalent.

### 2.1 Create the table

Python:

```python
from lakesoul import LakeSoulCatalog
import pyarrow as pa

catalog = LakeSoulCatalog.from_env()
table = catalog.create_table(
    "demo_vec",
    path="file:///tmp/demo_vec",
    schema=pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("vec", pa.list_(pa.float32(), 8)),
        pa.field("payload", pa.int64()),
    ]),
    primary_keys=["id"],
    hash_bucket_num=1,
    vector_index=[{"column": "vec", "dim": 8, "nlist": 64}],
)

print(table.properties["vector_index_maintenance"])  # deferred
print(table.properties["vector_maintenance_mode"])   # balanced
print(table.properties["vector_index_available"])    # False
```

The psql equivalent:

```sql
CREATE TABLE demo_vec (
  id      bigint primary key,
  vec     vector(8),
  payload bigint
) WITH (
  vector_index_columns = '[{"column":"vec","dim":8,"nlist":64}]'
);
```

Creation writes three properties automatically; you don't set them by hand:

| Property | Automatic value | Purpose |
|---|---|---|
| `vector_index_maintenance` | `deferred` | Declares that a background process builds this index; **an explicit `inline` is rejected** |
| `vector_maintenance_mode` | `balanced` | Lets the maintenance worker own the table (otherwise only one-shot builds happen) |
| `vector_index_available` | `false` | Tells the planner to stay off the index until it is published |

Trying to restore the old build-inside-the-write behaviour fails explicitly:

```text
ERROR: vector_index_maintenance="inline" is no longer supported;
       vector indexes are maintained by the deferred worker
```

### 2.2 Write data

```python
rows = pa.table({
    "id": list(range(10_000)),
    "vec": [[i * 0.001 + d for d in range(8)] for i in range(10_000)],
    "payload": list(range(10_000)),
})
table.write_arrow(rows)   # data only; median one round was 53 ms over 1000 rounds
```

After this step the data files and metadata are committed (`SELECT count(*)` already returns 10,000), but the index directory has no usable index commit yet.

### 2.3 Confirm "not ready, but correct"

```python
print(table.properties["vector_index_available"])   # False
result = table.search([0.0] * 8, top_k=3)           # correct: exact scan
```

Check the plan with `EXPLAIN`: `LakeSoulVectorSearchExec` is **absent**, and you get a plain scan plus a sort:

```python
session = catalog.session()
sql = table.to_sql([0.0] * 8, top_k=3)        # the SQL that will actually run
print(session.explain(sql))                   # no LakeSoulVectorSearchExec here
```

### 2.4 Build the index (three entry points, pick by situation)

```bash
# A: long-running maintenance process (recommended in production), see section 3
lakesoul-vector-maintenance --profile maintenance

# B: process one round and exit (operations, testing, one-off catch-up)
lakesoul-vector-maintenance --once --table-id <table_id>

# C: catch-up only, no consolidation (this is what the pg endpoint embeds; here it runs resident)
lakesoul index_runner --index-maintenance-poll-ms 5000
```

For "searchable right after the write", use an explicit build (one-shot, synchronous, not background maintenance). The two entry points differ:

```python
table.build_vector_index()      # legacy coverage-only: no source proof, so deferred/balanced tables stay off the verified single-query fast path
table.rebuild_vector_index()    # same path as the worker/REINDEX: publishes the source proof and bumps the epoch (recommended)
```

psql works too: the first `CREATE INDEX` is an explicit build, `REINDEX TABLE` rebuilds.

```sql
CREATE INDEX demo_vec_idx ON demo_vec USING hnsw (vec);
REINDEX TABLE demo_vec;
```

### 2.5 Confirm the index is usable

```python
print(table.properties["vector_index_available"])   # True
print(session.explain(sql))                          # now contains LakeSoulVectorSearchExec
```

You can also read the maintenance-queue watermarks directly (read-only diagnostics; nothing is claimed or modified):

```bash
lakesoul-vector-maintenance --stats --table-id <table_id>
```

```json
{
  "table_name": "demo_vec",
  "partition": "",
  "state": "idle",
  "requested_actions": 0,
  "desired_source_version": 12,
  "completed_source_version": 12,
  "pending_versions": 0,
  "index_epoch": 3,
  "completed_index_epoch": 3,
  "pending_epochs": 0,
  "attempts": 0,
  "last_error": null,
  "lease_owner": null,
  "age_ms": 812.4
}
```

Read it like this: `pending_versions` / `pending_epochs` at zero and `state` back to `idle` mean the index has caught up; a non-null `last_error` means retries are in progress and the worker log is the next place to look.

## 3. Who builds the index: two roles, three deployments

There are **two different** background processes and they are easy to confuse:

| | Index runner (`lakesoul index_runner`) | Vector maintenance (`lakesoul-vector-maintenance`) |
|---|---|---|
| Responsibility | Builds files that are **not yet covered** (the basic form of catch-up) | Full maintenance: catch-up + local folding + ratio retrain |
| Trigger | Scans tables with `index_maintenance=deferred` | Claims maintenance-queue work (`INDEX_CATCHUP` / `CONSOLIDATE`) |
| Good for | Embedded in the pg endpoint; simplest deployment | Daily maintenance of continuously upserted tables |
| Idempotent | Yes (skips files already covered by the source proof) | Yes (claim/lease gives one owner per shard) |
| Tables covered | Tables with `index_maintenance=deferred` (usually text-index or legacy tables) | Tables with `vector_index_maintenance=deferred` (the default for new tables) |

> Important: **the index runner does not take over vector indexes of new tables** — it only scans `index_maintenance=deferred`. To maintain a new table automatically, run `lakesoul-vector-maintenance` (or build explicitly with `build_vector_index()` / `REINDEX TABLE`). With only the pg endpoint deployed, vector indexes require an explicit build.

### 3.1 Deployment options

**Option 1: embedded in the pg endpoint (default)**

The pg endpoint defaults to `--index-maintenance-executor local` and supervises an `index_runner` child, so nothing extra is deployed:

```bash
lakesoul pg_endpoint --warehouse-prefix s3://bucket/lakesoul ...
```

**Option 2: external process (a Kubernetes Deployment, for example)**

```bash
lakesoul pg_endpoint --index-maintenance-executor external ...
# and elsewhere, running as a resident process
lakesoul index_runner --index-runner-id index-runner-0 \
  --index-maintenance-poll-ms 5000 --index-lease-ttl-ms 60000
```

In `external` mode the endpoint builds nothing itself and only warns that an external runner is required; `off` disables it entirely (queries then always fall back to exact scans).

**Option 3: the vector maintenance process (recommended for balanced tables)**

```bash
# Metadata and service credentials first (see 3.3)
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test
export LAKESOUL_PG_PASSWORD=lakesoul_test

# Object storage uses the same CoreArgs flags and environment variables
export LAKESOUL_WAREHOUSE=s3://lakesoul-data/warehouse
export AWS_ENDPOINT=http://127.0.0.1:9000
export AWS_BUCKET=lakesoul-data
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...

# Resident in production: one process can serve every table (omit --table-id)
lakesoul-vector-maintenance --profile maintenance

# Scope it to one table
lakesoul-vector-maintenance --profile maintenance --table-id <uuid>

# Drain once and exit
lakesoul-vector-maintenance --once

# Enqueue one CONSOLIDATE explicitly (no data writes; vector-side only)
lakesoul-vector-maintenance --table-id <uuid> --trigger-consolidation
```

Object-store options can also come from a file, avoiding secrets on the command line:

```bash
lakesoul-vector-maintenance --profile maintenance \
  --object-store-options /etc/lakesoul/object-store.json
```

### 3.2 Permissions

The worker must connect as a role **that can publish vector metadata**: the metadata table owner, or a `BYPASSRLS` service role.

- In RBAC deployments, a tenant session calling `--once`, `--trigger-consolidation` or explicit GC is rejected (or admitted but reclaims nothing);
- Tenants write data, write text-index rows and read vector metadata, but **cannot** publish or reclaim vector metadata.

See [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance) for the roles.

### 3.3 Leases, idempotency and logs

- At most one claim/lease owner per shard at a time (`claim_maintenance_actions`); staging artifacts carry the lease token and publication re-validates the source proof/guard/epoch.
- Commits use CAS; if the source data or index head moved, the publication is abandoned and retried, **never overwriting another writer's output**.
- Running several workers is therefore safe: they idle against each other instead of duplicating work.
- Start-up logs confirm it is working:

```text
INFO index maintenance runner started runner=index-runner-2742916 poll_ms=5000 lease_ttl_ms=60000
INFO start serving on 127.0.0.1:... (max_connections=...)
```

Failures log `deferred index build failed` with `namespace` / `table` / `error`; retry counts and `last_error` are visible in `--stats`.

## 4. What one maintenance round actually does

### 4.1 Catch-up: data files → index coverage

1. The worker first **reconciles**: for every partition it compares the metadata's `desired_source_version` / `completed_source_version`, the index epoch and the data frontier, and calls `enqueue_maintenance` when it is behind (the write path itself does not enqueue); then it claims work by claim/lease;
2. It reads the new data files and assigns **source ranks in commit order** (this order decides which version of a primary key wins; it must not be shuffled);
3. It builds delta segments for files **not already covered** by the existing index, into staging;
4. It commits a new `index_commit` plus `index_source_snapshot` (the source proof) in one transaction;
5. After publication `vector_index_available` matches the epoch/guard and queries can use the index immediately.

**Only uncovered files are processed** — that is what makes this safe to repeat: re-running, running concurrently, or retrying after a crash never indexes the same batch twice.

### 4.2 Why compaction is still needed

Catch-up only appends "delta segments for new files"; it does not rewrite old segments. With continuous writes a cluster accumulates many segments:

- the number of segments a query must read (segK) grows with the number of write rounds, and latency grows with it;
- every segment carries its own header/metadata, so the object count inflates;
- with too many segments, publishing the metadata itself becomes expensive.

Compaction **merges several segments of the same cluster and the same generation into one larger v0 segment**, holding segK near a constant. It does **not** change the generation and does **not** retrain centroids — that is section 4.4.

This problem has a well-known name and solution in the literature. SPFresh (SOSP'23) calls this maintenance **LIRE: Lightweight Incremental RE-balancing**, and describes it explicitly as "an efficient compaction technique in the high-dimensional space". The paper targets exactly the effect above:

- A cluster-based index (such as SPANN) appends each update to the tail of its nearest posting, so a single update is cheap;
- but postings keep growing (a query scans more vectors, tail latency rises) while centroids stay fixed (recall drops as the distribution drifts);
- the common industry answer is a periodic **global rebuild**: the paper measures 1100 GB of memory, 32 cores and 2 days to rebuild a one-billion-vector DiskANN index.

LIRE replaces the global rebuild with five operations whose goal is to preserve **NPA (nearest posting assignment)** — every vector belongs to the posting nearest to it:

| Operation | Trigger and behaviour in the paper |
|---|---|
| `Insert` / `Delete` | External interfaces: a new vector is appended to its nearest posting; deletes record a version (version map / tombstone), queries filter it out, and the physical removal waits for local rebuild |
| `Split` | When a posting exceeds its length limit it is split into two (two new centroids), which triggers reassignment |
| `Merge` | When a posting falls below the lower threshold it merges with its nearest posting, dropping one centroid, which triggers reassignment |
| `Reassign` | Only boundary vectors move: two necessary NPA conditions select the small set of vectors whose nearest posting may have changed, and they are re-encoded into their new nearest posting |

The paper also proves split-reassign convergence and moves maintenance off the foreground update path with an in-place updater, a local rebuilder and a block controller (versioned blocks give queries a consistent posting view). These mechanisms map onto our implementation as described at the end of 4.3.

### 4.3 What one local fold (LIRE) changes

![One local compaction: cluster C7's base segment plus two delta segments (segK=3) are folded into a single v0 segment (segK=1) inside the same generation — read base and deltas, apply the mutation chain, pick each key's newest vector by source rank, re-encode; the publish replaces only C7's segment list, other clusters keep their segments, and every cluster folded in the round goes into one pack object](/img/vector-compaction-fold.en.svg)

For a cluster that "needs to be merged":

1. Read the cluster's current base segment and all delta segments;
2. Apply the durable mutation chain (keys changed since the last retrain) so the visible version is correct;
3. Resolve every key's **newest** vector by segment order;
4. Re-encode into a **new v0 base segment** (same generation's codebook, no retraining);
5. Write it to staging and pack every cluster folded in this round into **one pack object** (fewer objects);
6. Publish the new commit by **atomic layout replacement**: only the touched clusters' segment lists change, **untouched clusters keep pointing at their old segments**;
7. Old segments are not deleted immediately; they wait for a generation switch, read-lease release and grace, then GC reclaims them (section 7).

Key properties:

- **Cost is proportional to the data of the touched clusters**, not to the shard size;
- **Queries never see half a fold**: publication is atomic, so a reader sees either the old layout or the new one;
- **Data files are untouched**: the inputs are index segments and the mutation chain only.

#### Mapping onto the LIRE paper

Our implementation keeps LIRE's full toolbox, but **its default path is a simplified subset**:

| LIRE (SPFresh, SOSP'23) | LakeSoul implementation | On by default |
|---|---|---|
| `Insert`: append to the nearest posting | The write path appends data files; catch-up writes delta segments for uncovered files (the write path itself builds no index) | Yes |
| `Delete`: version map / tombstone | Durable mutation chain + query-time visibility mask; physical removal happens during folding or retraining | Yes |
| `Split`: split an oversized posting | `split_cluster`: farthest-point initialisation + Lloyd iterations, requiring a balance ratio `min/max ≥ 0.4` (at most 2048 single-point moves); triggered by `LAKESOUL_VECTOR_CLUSTER_SPLIT=1` | No (legacy explicit switch) |
| `Merge`: merge with the nearest posting | Merges only the **closest centroid pair**, and only when both clusters are at or below the shard average × a ratio (`LAKESOUL_VECTOR_MERGE_MAX_RATIO`); the new centroid is the weighted mean; `LAKESOUL_VECTOR_CLUSTER_MERGE=1` | No (legacy explicit switch) |
| `Reassign`: two NPA necessary conditions | `cluster_maintenance.rs` implements Eq1/Eq2: only vectors in the old posting that may still be closest to the old centroid, and vectors in neighbouring postings that a new centroid may have overtaken, need a check; only those boundary vectors are re-encoded | No (legacy explicit switch) |
| Local rebuilding | Same-generation folding: clusters that received deltas are re-encoded into a new v0 segment **without retraining centroids** | Yes (balanced default) |
| version map / block controller | Immutable segment objects + `index_commit(generation, version)` CAS + `index_read_lease` + atomic layout replacement | Yes |
| Global-rebuild backstop | Full-shard retrain on the mutation-chain ratio (new generation) | Yes |

Three differences explain why our default path differs from the paper:

1. **Object storage cannot rewrite in place.** The paper edits postings in place on local SSD; we write immutable segments and swap the layout atomically, so "fold several segments into one" fits the storage model better than "split/merge a posting in place" does.
2. **We are append-only with LSM-style deltas.** The paper inserts straight into a posting and never accumulates segments; we must converge deltas or segK grows with every write round.
3. **The global-drift backstop differs.** The paper relies on continuous LIRE to keep centroids aligned with the distribution; besides folding we rely on "mutation-chain ratio → new-generation retrain" (section 4.4).

So: **LIRE is the full protocol, and our same-generation folding is its default subset on immutable object storage.** Only when the clustering itself must change do we use the legacy split / merge / reassign switches (they rewrite the selector and cluster membership, and cost noticeably more than folding).

> Reference: Xu et al., *SPFresh: Incremental In-Place Update for Billion-Scale Vector Search*, SOSP 2023 ([ACM DL](https://dl.acm.org/doi/10.1145/3600006.3613166), [arXiv:2410.14452](https://arxiv.org/abs/2410.14452)).

### 4.4 When a full retrain (new generation) is required

Local folding absorbs deltas into the base, so the "delta ratio" drift signal disappears. Left alone, centroids would stay at the values trained during the first build and probe quality would decay under long-running upserts.

Retraining therefore watches the **durable mutation chain**:

```text
keys changed since the last retrain / live keys > shard_max_delta_ratio   (default 0.1)
```

- The mutation chain is recorded by the write path, **local folding does not clear it** — only a retrain does;
- When triggered: re-run k-means → new generation → atomic switch → apply mutations → clear the chain → reset the object layout;
- The cadence scales with the **change ratio**, not absolute rows: 100k rows with 2% changed per round retrain about every 4–5 rounds;
- In the 1000-round SIFT run (100k → 600k rows) this fired **46 times**, roughly every 21 rounds.

Tables without balanced maintenance still use the per-cluster `max_delta_ratio` (default 1.0): "rebuild when one cluster's delta share passes the threshold".

![Retrain and reclaim: deltas keep appending inside one generation while local folding only rewrites segments and keeps the mutation chain; once stale/live passes shard_max_delta_ratio the whole shard retrains, switches to a new generation atomically and clears the chain; retired objects wait for read leases and grace before automatic or explicit reclaim — automatic reclaim often defers in long runs because of the history budget and same-generation exclusion, so explicit GC is the backstop](/img/vector-compaction-retrain-gc.en.svg)

### 4.5 Admission budget (how much one round may do)

Every round runs inside a budget; the remainder is left for the next round, so maintenance cannot overwhelm object storage:

| Budget | Default | Meaning |
|---|---:|---|
| `max_shards` | 8 | Shards one claim may touch |
| `max_runs` | 4 | Compactions admitted per claim (including failed attempts) |
| `max_runs_per_publication` | 4 | Segments merged per publication (measured: 2→4 cut the maintenance window from 78.7 s to 52.1 s) |
| `max_attempts_per_shard` | 2 | Attempts per shard per round |
| `max_segments` | 4096 | Segment descriptors in one cut |
| `max_metadata_bytes` | 4 MiB | Serialized metadata bytes per cut |
| `max_proof_bytes` | 2 MiB | Serialized source-proof bytes |
| `max_mutation_records` | 64 | Mutation records carried by one fold |
| `max_input_bytes` / `max_output_bytes` | 32 MiB / 32 MiB | Input/output limits of one encoded compaction |
| `max_rows` | 32,768 | Rows per compaction |
| `max_duration` | 20 s | Admission deadline for a claim (admitted uploads/publications finish) |

These are **safety valves**, not tuning knobs: they keep a single maintenance round from monopolising object storage and metadata transactions on a very large table.

### 4.6 What triggers a fold (watermark signals)

With balanced maintenance enabled, folding is driven by **real occupancy**, not just "is there debt":

| Signal | Default | Meaning |
|---|---:|---|
| `target_segments` | 8 | Merge when a cluster has more segments than this |
| `target_bytes` | 8 MiB | Merge when encoded delta bytes per cluster exceed this |
| `target_mutation_records` | 16 | Merge when the mutation chain is longer than this (a stale-record proxy) |

Any of the three puts the shard into this round's fold candidates; `--trigger-consolidation` queues one round explicitly, ignoring the watermarks.

### 4.7 The online and maintenance profiles

| | `--profile online` | `--profile maintenance` |
|---|---|---|
| Poll interval | 50 ms | 20 ms |
| Bounded consolidation | off (catch-up only) | on |
| Watermark consolidation | off | on |
| Segments per cluster target | 8 | 2 |
| Fits | write-heavy windows, maintenance yields | maintenance windows, draining debt |

Rule of thumb: **online during write-heavy periods, maintenance in a maintenance window**; a single resident process can also stay on maintenance, at a small write-tail cost. Measured, the maintenance profile converged 1008 segments to 760, cut publications from 996 to 510 and left ANN recall at 0.975.

**Does online ever compact?** No. The online profile sets `LAKESOUL_VECTOR_DEFER_CONSOLIDATION=1`, so when the worker claims a job carrying `CONSOLIDATE` it **marks the action complete without running any merge** — that is what keeps compaction out of the write-drain lane. Consequently:

- **An online-only deployment never compacts.** Segment counts keep growing between retrains and query latency drifts up;
- The growth is not unbounded: retraining runs in the catch-up stage and is not gated by this switch. When the mutation-chain ratio crosses its threshold the whole shard is retrained, a fresh base is written and the segment count resets to one per cluster. Tables with little churn (ratio persistently below 0.1) never retrain, so those are the ones that **need a maintenance window**;
- A completed-but-skipped consolidation is only queued again when a new data version appears. To force a round now, run `lakesoul-vector-maintenance --table-id <uuid> --trigger-consolidation` with a maintenance-configured worker.

So there are two correct production shapes: ① keep a maintenance worker resident (slightly worse write tail, constant segment count); ② run online during write peaks and a maintenance cron in off-peak windows to drain debt. Measured, the maintenance profile converged 1008 segments to 760, cut publications from 996 to 510 and left ANN recall at 0.975.

> `--profile` sets four catch-up switches per window (`LAKESOUL_VECTOR_DEFER_CONSOLIDATION`, `LAKESOUL_VECTOR_LAGGING_PUBLICATION`, `LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS`, `LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET`). Changing those variables by hand is advanced tuning; read the controlled comparisons in [Benchmarks](benchmarks.md) first.

### 4.8 Observing one fold

```bash
# Queue watermarks: pending_versions / pending_epochs / attempts / last_error
lakesoul-vector-maintenance --stats --table-id <uuid>

# Physical watermarks: segment and byte counts of the current shards (up to 4096)
lakesoul-vector-maintenance --stats --stats-shard-limit 128 --table-id <uuid>
```

Object-store read/write counters (fold write amplification) print when the process exits:

```bash
export LAKESOUL_VECTOR_IO_ACCOUNT=1
lakesoul-vector-maintenance --once
# VECTOR_IO_ACCOUNT {"gets":...,"put_bytes":...,"segment_gets":...,"data_bytes":...}
```

`segment_*` is index-segment IO and `data_*` is data-file IO — a fold should only grow the former.

## 5. Queries when the index is not ready

Three cases; all are correct, only the path differs:

| Situation | Planner behaviour | Correctness |
|---|---|---|
| No index was ever published (`vector_index_available=false`) | No index path at all: scan plus sort | Exact result |
| An index exists but newer data has been committed | Index supplies candidates, **and active files not covered by the index commit are scored exactly** | Exact result (the common "index is behind" case) |
| Index epoch/guard/proof inconsistent, or a CDC table | Fall back to exact scan | Exact result |

The second row is the core guarantee: an index commit is **bound to a snapshot**, and a query runs a hybrid read of "covered files from the index + exact scoring for uncovered files", so an index can never return wrong answers for newly committed data.

How to confirm:

```python
table.properties["vector_index_available"]        # is the index usable
session.explain(table.to_sql(query, top_k=10))    # does the plan contain LakeSoulVectorSearchExec
```

Readers have one more layer of protection: a query holds an `index_read_lease`, and GC or same-generation retirement must wait for the lease to be released plus grace, so a long query never loses the objects it is reading.

## 6. Parameters and tuning

| Property / flag | Default | Meaning | When to change |
|---|---|---|---|
| `vector_index_columns` | none | Vector index declarations (JSON array) | At table/column creation |
| `vector_index_maintenance` | `deferred` (auto) | **The only supported mode**; an explicit `inline` errors | Leave it alone |
| `vector_maintenance_mode` | `balanced` (auto) | Lets the maintenance worker own the table | Remove it to fall back to manual builds |
| `vector_index_available` | `false` (set to `true` on publish) | Planner gate, maintained by the system | Never edit by hand |
| `shard_max_delta_ratio` | 0.1 | Full-shard retrain threshold (a ratio, size-independent) | Lower it when recall drifts (more retrains, more cost) |
| `max_delta_ratio` | 1.0 | Per-cluster rebuild threshold on non-balanced tables | Only meaningful off the balanced path |
| `--profile` | `maintenance` | `online` (50 ms, catch-up only) / `maintenance` (20 ms, with folding) | Use online while writes dominate |
| `--table-id` | none (all tables) | Scope the process to one table | Per-table isolation |
| `--stats-shard-limit` | 0 | Include physical watermarks in `--stats` (needs `--table-id`, max 4096) | Debugging segment counts |
| `--max-segments-per-cluster` | from the profile (online 8 / maintenance 2) | Segments retained per cluster (hidden advanced flag) | Usually leave it |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | deployment | Vector process memory budget (L1) | Large indexes / high query concurrency |
| `LAKESOUL_VECTOR_CACHE` | off | Master switch for the segment cache (read path) | Turn on for long runs |
| `LAKESOUL_CACHE_SIZE` / `LAKESOUL_CACHE_PATH` | 0 / unset | L2 segment cache size and path | Use together with the switch above |

Three rules of thumb:

1. **High write volume and churn**: shorten the poll interval or run one process per table (claims prevent duplication); switch to the maintenance profile to drain debt.
2. **Recall drifts down over time**: first check whether a retrain ever fired (does `index_epoch` in `--stats` grow); if not, lower `shard_max_delta_ratio` temporarily.
3. **CDC / delete-heavy tables**: the worker does not take over their vector indexes; build explicitly. Query results always follow native MOR/CDC semantics.

## 7. GC: why index objects need separate reclamation

Index objects are immutable MVCC-style objects: every publication writes new packs / commits / source proofs, and objects superseded by a newer version become garbage. Their lifetime differs from data files — they are **not** reclaimed as a side effect of a data commit, so they need their own reclamation.

There are two paths:

**1) Automatic reclaim (inside the worker, off by default)**

```bash
lakesoul-vector-maintenance --table-id <uuid> --vector-gc-auto
```

Bounded passes reclaim by generation/lease/grace. It requires a table scope and is off by default.

**2) Explicit reclaim (recommended, controllable)**

Python (one table, one shot):

```python
table.gc_vector_index_objects(column="vec", grace_seconds=300.0, keep_generations=1)
```

CLI (paginated, resumable, fits a maintenance window on large tables):

```bash
lakesoul-vector-maintenance \
  --table-id <uuid> \
  --gc-vector-index-pages --apply-vector-gc \
  --gc-cursor-file /var/lib/lakesoul/gc-cursor.json \
  --gc-pages 4 --gc-page-shards 2 --gc-page-objects 256
```

`--apply-vector-gc` is the second confirmation for deletion; without it the command errors. `--gc-cursor-file` records progress so a rerun continues.

**Measured limits of long runs (root-caused, not guesses)**

- `retire_vector_objects` has a **1024-commit / 16 MiB segments-json history budget**; every local fold writes a commit describing thousands of segments, so after a few hundred rounds history reaches ~125 MiB and automatic reclaim conservatively defers;
- In the 1000-round run automatic reclaim ran **7,330 passes with `objects_deleted=0`**;
- Paginated explicit reclaim is subject to the same admission limit, and the protocol **deliberately excludes same-generation replacement objects** — old packs of the same generation can only be reclaimed after a generation switch. The retrain period (~20 rounds) therefore sets the plateau height.

**Validated operational recipe**

In the 1000-round SIFT run, executing every three minutes:

```python
table.gc_vector_index_objects(column="vec", grace_seconds=0.0, keep_generations=1)
```

gave **197 passes reclaiming 26,334 objects / 30.7 GB**, held the index bucket at a **240–880 MB** plateau (down from a ~1.24 GB peak) and disk at 12–29 GB; queries were unaffected (recall 0.9823–0.9909, p50 median 2.89 ms, segK=1).

`grace_seconds=0` only suits controlled benchmarks/maintenance windows; production should use a grace covering the read-protection window (300–3600 s, for example) or run in an off-peak window.

**How bucket size actually changes: model and the SIFT 1000-round run**

The index directory (the "bucket" below) neither grows linearly forever nor equals the live data size. It has three parts:

```text
Dir(t) = L(t) + R(t) + O(t)

L(t)  | live index bytes      ≈ rows_live(t) × b_v        (b_v = encoded bytes per vector)
R(t)  | published, unreclaimed = Σ bytes(packs/commits/proofs not yet reclaimed)
O(t)  | staging orphans and failed-retry leftovers (normally ≈ 0)
```

`R(t)` **grows** with every maintenance publication (a fold writes a new pack + commit + source proof) and **shrinks** only when GC runs and the object satisfies "generation switched + read lease released + grace expired". The key constraint: **replaced packs of the same generation cannot be reclaimed** (the protocol deliberately excludes same-generation replacement objects), so between two retrains `R` only grows:

```text
plateau height ≈ P × T_retrain
P        = bytes added per round ≈ Σ(encoded bytes of clusters folded this round)
T_retrain ≈ rounds between retrains, set by shard_max_delta_ratio (≈21 rounds measured)
```

Consequence: **explicit GC only reclaims already-expired objects and cannot lower the plateau**. The plateau is set by "publication volume per round × retrain period"; to actually shrink it, switch generation (retrain/rebuild) and then GC.

The SIFT 1000-round experiment (same dataset as section 5 of [Benchmarks](benchmarks.md)):

| Item | Setting / result |
|---|---|
| Data | SIFT 100k → 600k rows, 1000 rounds × 1500 upserts (1000 override + 500 append) |
| Index | nlist=1024, total_bits=7, `shard_max_delta_ratio=0.1`, `K=2`, balanced daemon |
| GC | explicit GC every 3 minutes (`grace=0, keep_generations=1`) |
| Live index `L` | 600k rows × ≈300 B/row ≈ **180 MB** (~30 MB at 100k, from which `b_v` is inferred) |
| Plateau bucket size | **240–880 MB** ⇒ retained history `R` ≈ 60–700 MB |
| Implied publication volume | `P ≈ R / T_retrain ≈ 3–33 MB/round` (at 600k rows) |
| Retrains | 46 (about every 21 rounds); only after a generation switch do old objects become reclaimable |
| Periodic explicit GC total | 197 passes reclaiming **26,334 objects / 30.7 GB** |
| Final state | after rebuild 815 MB (old and new generation coexist) → after the final explicit GC **568 MB / 135 packs** (~4.2 MB/pack) |
| Automatic reclaim | 7,330 passes with `objects_deleted=0`: same-generation objects cannot be deleted and the history budget (1024 commits / 16 MiB) defers |
| Query impact | after the bucket fell from a ~1.24 GB peak to the plateau: recall 0.9823–0.9909, p50 median 2.89 ms, segK always 1 |

The curve has three phases; matching them to operational actions makes the size easy to judge:

| Phase | Shape | Cause | What to do |
|---|---|---|---|
| ① Linear growth | bucket grows roughly per round; segK may rise too | publication outpaces reclaim, or no generation switch yet | keep the worker running; confirm the maintenance profile is folding |
| ② Plateau | oscillates in 240–880 MB | periodic GC reclaim ≈ publication volume; the rest is "unreclaimable until the next generation switch" | normal state, no action |
| ③ Step down after retrain/rebuild | briefly up (old and new generation coexist), then a sharp drop after GC | a new generation unlocks the old objects → explicit GC removes them | run one explicit GC after a retrain/rebuild (as in 815 MB → 568 MB above) |

> Do not read bucket size as "index data size": the live part is only ~180 MB; the rest is history and pre-switch residue. Judge health by `L` (≈rows × `b_v`), whether the `R` plateau is stable, and `--stats`' `max_cluster_segments` — not by the absolute number.

In RBAC deployments explicit GC must use a service-role connection; a tenant-session pass is not admitted and deletes nothing.

## 8. Invariants and migration

**Invariants**

- Vector maintenance writes sidecar objects and vector-specific metadata only: **it does not change data files, transactions/CAS, MOR/CDC, snapshots/time travel, partitioning or catalog semantics**;
- A failed index publication never rolls back data; the index is rebuildable;
- The write path does not wait for the index; query correctness does not depend on it;
- Text-index write-time maintenance is unaffected — only vector indexes are "commit first, index later".

**Migrating from the old (build-inside-write) model**

"Migration" does not move data: data files, snapshots, time travel, partitions and the catalog are unchanged. Exactly one thing changed — the old version built/updated the vector index **synchronously inside the write path**, while the new version delegates that to the background maintenance worker. So migrating means making an existing table "maintained" again and publishing one source proof.

What happens to a legacy table after the upgrade:

- Writes no longer trigger any index build. Nothing fails and data is committed as usual, but **the index freezes at the state it had before the upgrade**;
- If the property still says `vector_index_maintenance=inline`, that value is no longer executed and can no longer be set through DDL (an explicit attempt is rejected);
- **The table is not taken over automatically**: the worker only processes tables that have both `vector_index_maintenance=deferred` and `vector_maintenance_mode=balanced`; tables created by the old version have neither, and a write does not add them;
- With the property absent, `vector_index_available` defaults to true, so queries still try the old index: covered files go through the index and uncovered files are exactly scored — **results stay correct, but the index never advances**.

Three migration routes:

| Route | What to do | When it fits |
|---|---|---|
| A. Hand it to the worker (recommended) | Add `vector_index_maintenance=deferred` + `vector_maintenance_mode=balanced` to the table properties (new tables persist these automatically; for old tables there is currently no ALTER option, so the metadata properties must be updated), then run one `lakesoul-vector-maintenance --once` or `table.rebuild_vector_index()` to publish the source proof, and keep the worker resident | Long-running tables with continuous writes |
| B. Manual maintenance (legacy) | Leave the properties alone: periodically call `table.rebuild_vector_index()` / `REINDEX TABLE` (both publish the source proof), or `build_vector_index()` for incremental builds (coverage-only commit, so the verified fast path stays off) | Low update frequency, no worker deployment |
| C. Re-declare the index | `SELECT lakesoul_drop_vector_index(...)` then `ALTER TABLE ... SET (vector_index_columns = ...)` to declare it again (epoch+1, `vector_index_available=false`), then `REINDEX TABLE` to build | The indexed column or parameters (nlist/total_bits) must change |

Verifying the migration:

- `--stats` reports `pending_versions = 0` and an empty `lease_owner`;
- `EXPLAIN` shows an index scan rather than the exact ordered scan;
- `LAKESOUL_VECTOR_QUERY_TRACE=1` no longer prints a fallback reason.

## 9. Troubleshooting

| Symptom | Look at (command) | Reading |
|---|---|---|
| Queries always run exact scans | `table.properties["vector_index_available"]`; `session.explain(sql)` | `false` means never published: run the worker or build explicitly; if `true` but no `LakeSoulVectorSearchExec`, check for a CDC table or an epoch mismatch |
| New data seems "invisible to the index" | `SELECT count(*)` and `completed_source_version` from `--stats` | The data commit is independent of the index; query results come from the data, and a lagging index only costs latency |
| Queue debt never drains | `pending_versions` / `pending_epochs` / `attempts` in `--stats --table-id <uuid>` | `attempts` growing with a non-null `last_error`: read the worker log; an empty `lease_owner` means no worker is running |
| Segment count/latency grows | `max_cluster_segments` from `--stats --stats-shard-limit 128`; confirm the profile | Not converging: make sure the maintenance profile (with folding) is used, or run `--trigger-consolidation` |
| Recall drops | Does `index_epoch` in `--stats` grow; `shard_max_delta_ratio` | No growth means retraining never fired: the chain/ratio signal is off, or the table is not on balanced maintenance |
| Index directory keeps growing | Automatic-reclaim counters (`VECTOR_GC_AUTO` logs); is explicit GC scheduled | Deferring is a known limitation; schedule explicit GC as in section 7 |
| Writes became slow | Is an explicit build still called in the write loop; worker load; object-store IO | The write path must not build indexes; if it does, fix the caller |
| Worker won't start / no permission | Start-up log and `--stats` | Under RBAC it must use the metadata owner or a `BYPASSRLS` service role |

## 10. Glossary

| Term | One-line explanation |
|---|---|
| Commit first, index later (`deferred`) | Writes commit data only; a background process builds the index afterwards |
| Source proof | Declares which data files an index commit covers; queries use it to decide usability |
| catch-up | The process of bringing newly committed data files into the index |
| delta segment | A segment holding only newly written vectors |
| base segment (v0) | A merged segment holding keys and their full encoding |
| Local fold (LIRE / compaction) | LIRE is SPFresh's (SOSP'23) lightweight incremental re-balancing protocol; our default is its local re-encoding subset: rewrite one cluster's several segments into a single base segment inside the same generation, without retraining centroids |
| Retrain | Re-running k-means to produce a new generation and replacing the layout globally |
| Mutation chain | A durable object recording keys changed since the last retrain; the retrain signal |
| segK | Segments a query must read; folding keeps it near a constant |
| `vector_index_epoch` | Version of the index declaration, used to validate planning and publication |
