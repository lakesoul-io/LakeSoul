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

![The commit-first, index-later lifecycle: the write path only commits data files and metadata; a background worker claims maintenance-queue work with a lease, builds delta segments for uncovered files and publishes the source proof, then folds local clusters within the same generation and retrains on the mutation-chain ratio; queries still return exact top-k while the index is missing or behind](/img/vector-upsert-lifecycle.en.svg)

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

print(table.properties["vector_index_available"])    # False (maintenance is automatic)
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

Creation marks the index unavailable; background maintenance is automatic once
`vector_index_columns` is declared:

| Property | Automatic value | Purpose |
|---|---|---|
| `vector_index_available` | `false` | Tells the planner to stay off the index until a verified source proof is published |
| `index_maintenance` | absent (equivalent to `deferred`) | Leaving it unset or setting `deferred` allows automatic unified maintenance for text and vector indexes; `off` is the only opt-out |

The legacy `vector_index_maintenance`, `vector_maintenance_mode` and
`vector_maintenance` properties were removed and are rejected.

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

### 2.4 Build the index (one background command, explicit builds for tests)

```bash
# A: long-running unified maintenance process (recommended in production), see section 3
lakesoul index_maintenance

# B: process one bounded round and exit (operations, testing, one-off catch-up)
lakesoul index_maintenance --once --table-id <table_id>
```

For "searchable with the proof-gated index-only path right after the write", use an explicit proof-publishing build (one-shot, synchronous, not background maintenance):

```python
table.build_vector_index()      # incremental build/catch-up: publishes the source proof and refreshes untouched shards
table.rebuild_vector_index()    # full-table retrain, same path as worker/REINDEX: publishes the source proof and bumps the epoch (recommended)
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
lakesoul index_maintenance --stats --table-id <table_id>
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

## 3. Who builds the index: one unified maintenance process

One command owns all automatic index maintenance:

| | `lakesoul index_maintenance` |
|---|---|
| Responsibility | Reconciles vector tables, claims `INDEX_CATCHUP` / `CONSOLIDATE` / `RETRAIN`, catches up deferred text indexes, and reclaims retired vector objects |
| Trigger | Long-running loop, or one bounded `--once` pass |
| Deployment | Child of the PostgreSQL endpoint (`--index-maintenance-executor local`, default), or a separate Deployment (`external`) |
| Progress | Durable vector maintenance queue and lease; deferred text catch-up lease; automatic GC of retired vector objects |
| Tables covered | Every CDC and non-CDC table with a declared vector or text index, unless `index_maintenance=off` |

The old separate `index_runner` and `vector_maintenance` roles and their
profiles/flags were removed. The maintenance preset (20 ms poll, bounded
consolidation, watermark admission, automatic GC) is built in.

### 3.1 Deployment options

**Option 1: embedded in the pg endpoint (default)**

The pg endpoint defaults to `--index-maintenance-executor local` and supervises
one `lakesoul index_maintenance` child, so nothing extra is deployed:

```bash
lakesoul pg_endpoint --warehouse-prefix s3://bucket/lakesoul ...
```

**Option 2: external process (a Kubernetes Deployment, for example)**

```bash
lakesoul pg_endpoint --index-maintenance-executor external ...
# and elsewhere, running as a resident process
lakesoul index_maintenance
```

In `external` mode the endpoint starts no maintenance child; `off` disables it
entirely (queries then always fall back to exact scans).

**Option 3: standalone unified maintenance (recommended for production)**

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

# Resident in production: one process serves every table (omit --table-id)
lakesoul index_maintenance

# Scope it to one table
lakesoul index_maintenance --table-id <uuid>

# Drain once and exit
lakesoul index_maintenance --once
```

Object-store options can also come from a file, avoiding secrets on the command line:

```bash
lakesoul index_maintenance --object-store-options /etc/lakesoul/object-store.json
```

### 3.2 Permissions

The worker must connect as a role **that can publish vector metadata**: the metadata table owner, or a `BYPASSRLS` service role. The same unified worker also performs automatic text catch-up, whose queue is owner-only, so run it as the metadata table owner (or an equivalent owner role) when text maintenance is enabled. A `BYPASSRLS`-only service role can maintain vector metadata but cannot read or write `public.text_maintenance_queue`.

- In RBAC deployments, tenant sessions cannot claim/complete maintenance-queue work and a `--once` run outside the owner/service role is rejected or reclaims nothing;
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

The shipped maintenance path performs same-generation consolidation without retraining and without reading raw vectors: **bounded encoded-run consolidation** (§4.5) replaces a cluster's delta run (two or more delta segments) with one segment of the same codebook under explicit batch budgets. A local cluster fold remains only as a fallback when `shard_max_delta_ratio=0` explicitly disables the shard-level policy.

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
| `Split` / `Merge` / `Reassign` | Not part of the shipped maintenance path: the cluster-level split/merge/reassign prototype was removed, so centroid membership only changes through a full retrain (§4.4) or `REINDEX TABLE` | No |
| Local rebuilding | Same-generation consolidation **without retraining centroids**: the built-in maintenance preset replaces a cluster's delta run with one segment under batch budgets (§4.5); the per-cluster fold remains only as a fallback when `shard_max_delta_ratio=0` | Yes (automatic default) |
| version map / block controller | Immutable segment objects + `index_commit(generation, version)` CAS + `index_read_lease` + atomic layout replacement | Yes |
| Global-rebuild backstop | Full-shard retrain on the mutation-chain ratio (new generation) | Yes |

Three differences explain why our default path differs from the paper:

1. **Object storage cannot rewrite in place.** The paper edits postings in place on local SSD; we write immutable segments and swap the layout atomically, so "fold several segments into one" fits the storage model better than "split/merge a posting in place" does.
2. **We are append-only with LSM-style deltas.** The paper inserts straight into a posting and never accumulates segments; we must converge deltas or segK grows with every write round.
3. **The global-drift backstop differs.** The paper relies on continuous LIRE to keep centroids aligned with the distribution; besides folding we rely on "mutation-chain ratio → new-generation retrain" (section 4.4).

So: **LIRE is the full protocol, and our shipped implementation keeps its same-generation consolidation subset on immutable object storage.** Centroid membership itself changes only through a full retrain (§4.4), never through in-place split/merge/reassign.

> Reference: Xu et al., *SPFresh: Incremental In-Place Update for Billion-Scale Vector Search*, SOSP 2023 ([ACM DL](https://dl.acm.org/doi/10.1145/3600006.3613166), [arXiv:2410.14452](https://arxiv.org/abs/2410.14452)).

### 4.4 When a full retrain (new generation) is required

Local folding absorbs deltas into the base, so the "delta ratio" drift signal disappears. Left alone, centroids would stay at the values trained during the first build and probe quality would decay under long-running upserts.

Retraining therefore watches the **durable mutation chain**:

```text
keys changed since the last retrain / live keys > shard_max_delta_ratio   (default 0.1)
```

- The mutation chain is recorded by the write path, **local folding does not clear it** — only a retrain does;
- When triggered: re-run k-means → new generation → atomic switch → apply mutations → clear the chain → reset the object layout; the k-means reservoir is sized by the index's `sample_per_centroid` (default 64; see [IVF build](ivf-rabitq-build.md));
- The cadence scales with the **change ratio**, not absolute rows: 100k rows with 2% changed per round retrain about every 4–5 rounds;
- In the 1000-round SIFT run (100k → 600k rows) this fired **46 times**, roughly every 21 rounds.

The per-cluster `max_delta_ratio` (default 1.0) is only a fallback when `shard_max_delta_ratio=0` explicitly disables the shard-level policy; automatic worker tables use global drift and consolidate local drift instead.

![Retrain and reclaim: deltas keep appending inside one generation while local folding only rewrites segments and keeps the mutation chain; once stale/live passes shard_max_delta_ratio the whole shard retrains, switches to a new generation atomically and clears the chain; retired objects wait for read leases and grace before the unified worker reclaims them automatically](/img/vector-compaction-retrain-gc.en.svg)

### 4.5 Bounded consolidation: budget-capped merge publication

The unified worker always runs the built-in maintenance preset and executes
`CONSOLIDATE` as **bounded encoded-run consolidation** (`consolidate_claimed_vector_runs`) over
immutable encoded segments — no raw-vector reads and no centroid change. A **run** is one cluster's
delta stack (two or more delta segments); admitting a run replaces it with a **single segment** of
the same codebook, keeping the base segment and every untouched cluster. Each claim admits a bounded
batch, and every batch publishes through **one atomic same-cut replacement commit**.

| Budget | Default | Meaning |
|---|---:|---|
| Shards visited per claim | 8 | At most 8 shard prefixes are prepared in one claim |
| Encoded runs admitted per claim | 4 | Hard admission budget (`max_runs`); each run is one cluster's delta stack |
| Runs per same-cut publication | 4 (`CONSOLIDATION_RUNS_PER_PUBLICATION`, 1..=4) | All runs admitted for one cut are published in one commit |
| Per-run budget | 32 MiB input and 32 MiB output, 32k rows, 4 MiB key bytes | A run that does not fit is deferred instead of partially merged |
| Cut metadata / source proof | 4 MiB / 2 MiB | Descriptor and proof sizes a cut must fit |
| Mutation chain | 64 records, 4 MiB objects | Longer chains are left to retraining (§4.4) |
| Retryable cut conflicts per shard | 2 attempts | A moved cut or head is re-prepared from a fresh view |
| Claim deadline | 20 s | Admission stops at the deadline; an already admitted upload/publication drains |

These are compiled-in budget constants; the unified command exposes no consolidation flags. The
worker derives the budget from the maintenance preset plus the durable claim receipt.

**One batch, one atomic publication**

- All runs admitted for the cut are staged under the claim's `_builds/...` namespace, registered to
  the claim, and published by a single `commit_vector_run_replacement`;
- The commit CAS-checks the exact cut (`cut_id`, generation/version/header/mutation chain) and
  requires the live exact-cut read pin, so a concurrent catch-up or tail publication makes the batch
  retry instead of stacking on a stale cut;
- Only the selected runs' descriptors are replaced: carried-over segments, newer concurrent tails,
  their `data_files`, and the mutation chain keep their exact identity;
- A corrupt run, budget overflow, length mismatch, or lost pin **defers the whole batch**: no partial
  CID is published, and consolidation stops at that shard for this claim.

**Durable cursor and debt**

The claim receipt keeps the consolidation cursor (`vector_consolidation.resume_after`,
`pass_has_debt`, `remaining`, `deferred_shards`, `publication_conflicts`), so a crash, lease expiry
or small page resumes from the next shard prefix on the following claim instead of restarting. Debt
is never dropped: reports record `remaining` and `deferred_shards`.

**Physical progress yields data catch-up**

When a claim carrying both actions actually published consolidation work, the worker completes only
`CONSOLIDATE`, records `vector_catchup.deferred` (`deferred_catchup`) and leaves `INDEX_CATCHUP`
pending for the next reconciliation pass. That keeps physical rewrites and data-file catch-up in
separate passes; a claim that published nothing proceeds with catch-up directly.

**Admission: occupancy watermark or threshold**

Admission is decided from the captured shard view by three real signals against
`target_segments = 8`, `target_bytes = 8 MiB` (encoded delta bytes) and `target_mutation_records = 16`.

- all signals at or below target → skip (`no_work`, no publication);
- any signal above target → admit at the configured width;
- any signal at least 2× target → widen the batch by one run (up to 4).

The segment threshold (2 segments per cluster in the maintenance preset) still admits a cluster only
above its threshold and sets the fold floor (base + one replacement); the occupancy watermark
gates admission on top of it. Bounded consolidation never retrains centroids (§4.4 handles global
drift), never reads native data files, and never deletes objects (§7 registry-backed GC). While the
index lags behind new data, queries stay correct through the pending tail (§5).

### 4.6 What triggers consolidation

A claim carries `CONSOLIDATE` when a new data version makes the worker reconcile and enqueue
`INDEX_CATCHUP | CONSOLIDATE`. There is no operator "trigger consolidation" flag; the resident
worker or a `--once` pass reconciles tables and enqueues work. At the cluster level, candidate runs
are clusters with at least two delta segments, admitted by the budget and occupancy watermark
(§4.5). **Clusters without deltas are untouched**, and a shard with no eligible run is `no_work` for
the round. An explicit `REINDEX`/rebuild bypasses consolidation and retrains the shard.

### 4.7 Maintenance scheduling

The unified command compiles in the **maintenance preset**: 20 ms poll, bounded encoded-run
consolidation, watermark admission, automatic retired-object GC, and data catch-up yielded to the
next reconciliation pass after a physical publication. The old `online` profile and the separate
consolidation/GC flags were removed; a single resident `lakesoul index_maintenance` process is the
supported deployment (or let `pg_endpoint` supervise it).

`rebuild_mode` remains a per-column table setting and controls automatic retraining during catch-up:

| Scenario | Same-generation consolidation | Automatic retraining |
|---|---|---|
| Maintenance worker, `rebuild_mode=auto` (default) | bounded encoded-run consolidation + occupancy watermark | triggered by the shard drift ratio; coexists with bounded consolidation |
| Maintenance worker, `rebuild_mode=none` | bounded encoded-run consolidation + occupancy watermark | disabled (consolidation still compacts segments; useful for tables that should not retrain) |

The worker exports its catch-up switches once at startup (`LAKESOUL_VECTOR_DEFER_CONSOLIDATION=0`,
`LAKESOUL_VECTOR_LAGGING_PUBLICATION=0`, `LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS=0`,
`LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET=1`). Changing those variables by hand is advanced
tuning; read the controlled comparisons in [Benchmarks](benchmarks.md) first.

### 4.8 Observing consolidation

With `LAKESOUL_VECTOR_WORKER_TRACE=1`, bounded consolidation prints one line per phase:

```text
VECTOR_CONSOLIDATION_SETUP table_definition_ms=... shard_page_ms=... shards=... over_budget=...
VECTOR_CONSOLIDATION_PREP prefix=... reason=no_work|watermark_skip|budget|... cut_ms=... work_ms=...
VECTOR_CONSOLIDATION_RESULT runs=... shards=... deferred=... remaining=... elapsed_ms=...
VECTOR_CONSOLIDATION_DEFER prefix=... budget=... length_mismatch=... replacements=... selected=...
VECTOR_CONSOLIDATION_CLAIM actions=... completed=... runs=...
```

```bash
# Queue watermarks: pending_versions / pending_epochs / attempts / last_error
lakesoul index_maintenance --stats --table-id <uuid>
```

Object-store read/write counters (fold write amplification) print when the process exits:

```bash
export LAKESOUL_VECTOR_IO_ACCOUNT=1
lakesoul index_maintenance --once
# VECTOR_IO_ACCOUNT {"gets":...,"put_bytes":...,"segment_gets":...,"data_bytes":...}
```

`segment_*` is index-segment IO and `data_*` is data-file IO — a fold should only grow the former.

## 5. Queries when the index is not ready

Three cases; all are correct, only the path differs:

| Situation | Planner behaviour | Correctness |
|---|---|---|
| No index was ever published (`vector_index_available=false`) | No index path at all: scan plus sort | Exact result |
| An index exists but newer data has been committed | Index supplies candidates, **and active files not covered by the index commit are scored exactly** | Exact result (the common "index is behind" case) |
| Index epoch/guard/proof inconsistent, or a CDC table lacking a CDC-complete proof | Fall back to exact scan | Exact result |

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
| `index_maintenance` | absent (equivalent to `deferred`) | Automatic text and vector maintenance is deferred to the unified worker; `off` is the only opt-out | Only for explicit opt-out |
| `vector_index_available` | `false` (set to `true` on publish) | Planner gate, maintained by the system | Never edit by hand |
| `shard_max_delta_ratio` | 0.1 | Full-shard retrain threshold (a ratio, size-independent) | Lower it when recall drifts (more retrains, more cost) |
| `max_delta_ratio` | 1.0 | Per-cluster rebuild threshold (only when `shard_max_delta_ratio=0`) | Only meaningful with the shard threshold disabled |
| `--table-id` | none (all tables) | Scope the unified process to one table | Per-table isolation |
| `--once` | off | Run one bounded pass and exit | Cron/operations |
| `--stats` | off | Print read-only watermarks | Diagnostics |
| `--object-store-options` | unset | JSON file of native object-store options | S3/MinIO deployments |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | internal adaptive budget | Query-side vector memory admission limit (build memory belongs to the DataFusion session/worker config) | Large indexes / high query concurrency |
| `LAKESOUL_CACHE` | unset | Disk cache switch; `0` disables all disk tiers, truthy also enables data pages | Leave unset unless data-page caching is wanted |
| `LAKESOUL_INDEX_SSD_BYTES` / `LAKESOUL_CACHE_PATH` | 1GiB / `lakesoul_cache_dir` | Shared index disk cache size (vector segments + PK indexes) and unified cache root | Size to the hot index set |

Three rules of thumb:

1. **High write volume and churn**: run one resident `lakesoul index_maintenance` per metadata database (or per table via `--table-id`); queue claims prevent duplicate work. There is no profile switch to choose.
2. **Recall drifts down over time**: first check whether a retrain ever fired (does `index_epoch` in `--stats` grow); if not, lower `shard_max_delta_ratio` temporarily.
3. **CDC / delete-heavy tables**: vector indexes are maintained automatically for CDC tables too; CDC proofs carry `cdc_visibility_complete`, and uncovered CDC tails fall back to the exact scan until caught up. Query results always follow native MOR/CDC semantics.

## 7. GC: why index objects need separate reclamation

Index objects are immutable MVCC-style objects: every publication writes new packs / commits / source proofs, and objects superseded by a newer version become garbage. Their lifetime differs from data files — they are **not** reclaimed as a side effect of a data commit, so they need their own reclamation.

The unified worker reclaims retired vector objects automatically: the maintenance
preset enables bounded passes that delete only registry-admitted, retired segment
objects after their grace window and with no live read/commit lease. The old
manual GC flags were removed with the separate maintenance command; dropped-index
cleanup (`gc_dropped_vector_index_objects()`) remains available for drop retries.

GC admission checks the metadata registry and its GC fence before loading or creating work. If either is missing or fails validation, the pass defers without deleting anything; check metadata provisioning and the registry's ownership, grants and triggers before retrying. Once an object is retired, its registry tombstone reserves the name permanently to prevent delayed publishers from reusing it, so the registry grows with the number of retired object names.

**Measured limits of long runs (root-caused, not guesses)**

- `retire_vector_objects` has a **1024-commit / 16 MiB segments-json history budget**; every local fold writes a commit describing thousands of segments, so after a few hundred rounds history reaches ~125 MiB and automatic reclaim conservatively defers;
- In the 1000-round run automatic reclaim ran **7,330 passes with `objects_deleted=0`**;
- Automatic reclaim is subject to the same admission limit, and the protocol **deliberately excludes same-generation replacement objects** — old packs of the same generation can only be reclaimed after a generation switch. The retrain period (~20 rounds) therefore sets the plateau height.

**`DROP VECTOR INDEX` also writes registry tombstones**

The explicit drop path is not a periodic GC sweep, but it keeps the same durable inventory. With `purge_files=True`, cleanup first lists the prefix and registers every object — segments, pack objects, `_builds` staging, mutation/selector sidecars — as a retired row (`retired_at`, owner evidence, declared size) in `vector_gc_object_registry`; live rows left by the deleted commits are retired in the same transaction. After the object sweep the rows are acknowledged (`deleted_at`), and objects that appeared after the registration listing are inserted as retired+deleted tombstones. A retry through `gc_dropped_vector_index_objects()` runs the same two phases. The registry must be provisioned (4.1 migration / `meta_init.sql`); without it, vector drop cleanup fails closed instead of deleting unregistered objects.

The publication fence therefore stays closed even after the drop tombstone is released: while `index_drop` exists the `index_commit` trigger rejects any publication into the prefix (even an object name the registry has never seen), and once a declaration-preserving drop or an explicit re-declare clears it, every publication reference to a retired segment/pack object name is still rejected — packed references are normalized to their object name first. Fresh names publish normally, so the rebuild after re-declare is unaffected. Content-addressed selector artifacts (`_selectors/<hash>.bin`, legacy `selector_v1.bin`) can be rewritten by a later rebuild under the same name; their drop tombstone remains the historical deletion record, while segment/pack names and the dropped prefix are the publication fences.

**Other vector-object deletion paths**

- **Content-addressed selector GC** (`_selectors/*.bin`): every removed selector is registered as a retired+deleted tombstone with the shard owner evidence; when the registry is not provisioned the selector sweep defers the deletion instead of removing unregistered objects;
- **Unpublished build-output rollback** (`_builds/...` after a failed build or lost pin): every removed staged object is registered as a retired+deleted tombstone; without a provisioned registry the staged objects are kept instead of being deleted unregistered;
- **`DROP TABLE` / `DROP PARTITION`**: `SECURITY DEFINER` delete triggers on `table_info` / `partition_info`, owned by the metadata schema owner, retire and acknowledge every registry-tracked vector object under the removed table/partition path in the same transaction, so no live registry row survives the drop even when the DDL runs in a tenant session; the tenant needs no privileges on the owner-only registry. Object files remain owned by the native table/partition directory cleanup (the same lifecycle as data files), so these DDL paths perform no object-store I/O in the metadata layer.

**Validated operational recipe**

The 1000-round SIFT run executed the then-current direct sweep every three minutes (that API is disabled now; the unified worker's automatic GC above reclaims the same retired generations). It gave **197 passes reclaiming 26,334 objects / 30.7 GB**, held the index bucket at a **240–880 MB** plateau (down from a ~1.24 GB peak) and disk at 12–29 GB; queries were unaffected (recall 0.9823–0.9909, p50 median 2.89 ms, segK=1).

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

Consequence: **GC only reclaims already-expired objects and cannot lower the plateau**. The plateau is set by "publication volume per round × retrain period"; to actually shrink it, switch generation (retrain/rebuild) and then let GC run.

The SIFT 1000-round experiment (same dataset as section 5 of [Benchmarks](benchmarks.md)):

| Item | Setting / result |
|---|---|
| Data | SIFT 100k → 600k rows, 1000 rounds × 1500 upserts (1000 override + 500 append) |
| Index | nlist=1024, total_bits=7, `shard_max_delta_ratio=0.1`, `K=2`, unified maintenance daemon |
| GC | periodic GC every 3 minutes (`grace=0, keep_generations=1`; historical direct-GC run) |
| Live index `L` | 600k rows × ≈300 B/row ≈ **180 MB** (~30 MB at 100k, from which `b_v` is inferred) |
| Plateau bucket size | **240–880 MB** ⇒ retained history `R` ≈ 60–700 MB |
| Implied publication volume | `P ≈ R / T_retrain ≈ 3–33 MB/round` (at 600k rows) |
| Retrains | 46 (about every 21 rounds); only after a generation switch do old objects become reclaimable |
| Periodic GC total | 197 passes reclaiming **26,334 objects / 30.7 GB** |
| Final state | after rebuild 815 MB (old and new generation coexist) → after the final GC **568 MB / 135 packs** (~4.2 MB/pack) |
| Automatic reclaim | 7,330 passes with `objects_deleted=0`: same-generation objects cannot be deleted and the history budget (1024 commits / 16 MiB) defers |
| Query impact | after the bucket fell from a ~1.24 GB peak to the plateau: recall 0.9823–0.9909, p50 median 2.89 ms, segK always 1 |

The curve has three phases; matching them to operational actions makes the size easy to judge:

| Phase | Shape | Cause | What to do |
|---|---|---|---|
| ① Linear growth | bucket grows roughly per round; segK may rise too | publication outpaces reclaim, or no generation switch yet | keep the unified worker running; confirm bounded consolidation is active |
| ② Plateau | oscillates in 240–880 MB | periodic GC reclaim ≈ publication volume; the rest is "unreclaimable until the next generation switch" | normal state, no action |
| ③ Step down after retrain/rebuild | briefly up (old and new generation coexist), then a sharp drop after GC | a new generation unlocks the old objects → automatic GC removes them | let the unified worker run GC after a retrain/rebuild (as in 815 MB → 568 MB above) |

> Do not read bucket size as "index data size": the live part is only ~180 MB; the rest is history and pre-switch residue. Judge health by `L` (≈rows × `b_v`), whether the `R` plateau is stable, and `--stats`' `max_cluster_segments` — not by the absolute number.

In RBAC deployments automatic GC and maintenance-queue work run as the service-role worker; tenant sessions cannot claim or reclaim vector metadata.

## 8. Invariants

**Invariants**

- Vector maintenance writes sidecar objects and vector-specific metadata only: **it does not change data files, transactions/CAS, MOR/CDC, snapshots/time travel, partitioning or catalog semantics**;
- A failed index publication never rolls back data; the index is rebuildable;
- The write path does not wait for the index; query correctness does not depend on it;
- Neither text nor vector indexes are maintained on the write path: writes commit data only, and automatic maintenance is deferred to the unified worker unless `index_maintenance=off`.

## 9. Troubleshooting

| Symptom | Look at (command) | Reading |
|---|---|---|
| Queries always run exact scans | `table.properties["vector_index_available"]`; `session.explain(sql)` | `false` means never published: run the worker or build explicitly; if `true` but no `LakeSoulVectorSearchExec`, check for an epoch/proof mismatch or `index_maintenance=off` |
| New data seems "invisible to the index" | `SELECT count(*)` and `completed_source_version` from `--stats` | The data commit is independent of the index; query results come from the data, and a lagging index only costs latency |
| Queue debt never drains | `pending_versions` / `pending_epochs` / `attempts` in `--stats --table-id <uuid>` | `attempts` growing with a non-null `last_error`: read the worker log; an empty `lease_owner` means no worker is running |
| Segment count/latency grows | Check that `lakesoul index_maintenance` is running and `index_maintenance` is not `off` | Not converging: check worker logs/lease queue; automatic GC and bounded consolidation are built in |
| Recall drops | Does `index_epoch` in `--stats` grow; `shard_max_delta_ratio` | No growth means retraining never fired: the chain/ratio signal is off, or the table is not worker-maintained (`index_maintenance=off`) |
| Index directory keeps growing | Automatic-reclaim counters (`VECTOR_GC_AUTO` logs) and `lakesoul index_maintenance` health | Deferring is a known limitation; see section 7 for the history budget and generation-switch behavior |
| Writes became slow | Is an explicit build still called in the write loop; worker load; object-store IO | The write path must not build indexes; if it does, fix the caller |
| Worker won't start / no permission | Start-up log and `--stats` | Vector publication accepts a `BYPASSRLS` service role, but automatic text catch-up requires the metadata owner (owner-only text queue) |

## 10. Glossary

| Term | One-line explanation |
|---|---|
| Commit first, index later (`deferred`) | Writes commit data only; a background process builds the index afterwards |
| Source proof | Declares which data files an index commit covers; queries use it to decide usability |
| catch-up | The process of bringing newly committed data files into the index |
| delta segment | A segment holding only newly written vectors |
| base segment (v0) | A merged segment holding keys and their full encoding |
| Local fold (LIRE / compaction) | Same-generation consolidation without retraining centroids: bounded encoded-run consolidation replaces a cluster's delta run with one segment under batch budgets (§4.5); a base+delta fold remains only when the shard threshold is disabled |
| Retrain | Re-running k-means to produce a new generation and replacing the layout globally |
| Mutation chain | A durable object recording keys changed since the last retrain; the retrain signal |
| segK | Segments a query must read; folding keeps it near a constant |
| `vector_index_epoch` | Version of the index declaration, used to validate planning and publication |
