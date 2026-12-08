# Staged vector upsert pilot

This opt-in pilot extends `vector_upsert_bench`; the existing CLI/default runs
remain available. It changes only benchmark orchestration and observation. It
uses existing table writers, verified vector maintenance and SQL queries. It
never starts a compactor, creates a database, deletes a table/cache, changes a
native feature, or rewrites historical frozen harnesses/results.

The parent owns all Cargo/runtime commands. Source formatting alone is not
compilation or runtime validation. The build target remains:

```bash
RUSTFLAGS='-Ctarget-feature=+avx2 -Clink-arg=-Wl,--no-rosegment' \
  cargo -q bench -p lakesoul-datafusion --bench vector_upsert_bench \
  --profile profiling --no-run
```

## Fixture and measurement contract

`--pilot-action prepare` creates two unique, deferred, balanced Vortex tables:

- `history`: the deterministic initial dataset at round 0.
- `clean`: one logical row per PK containing the **target round's latest vectors**,
  obtained by replaying the same generator/seed/overwrite rules in RAM. It has
  no historical duplicate rows. Each fixture is written in two source commits
  so the external compactor has actual multi-file input.

The parent compacts **both** fixtures in a bounded native compactor phase and
stops the listener. `seal` requires an explicit parent receipt plus the actual
committed metadata. It checks current partition versions and UUID arrays, every
referenced `CompactionCommit`, and full visible vectors, then builds complete
verified indexes through the existing maintenance API. An operator label or a
small file count alone cannot seal the fixture.

`advance` commits source-only updates and queries **before catch-up**, once per
step. It must observe unchanged index heads during each deferred write. The
initial source was compacted; newly committed pending files deliberately remain
uncompacted in this window. This state is reported as
`deferred-before-catchup`, never as a fully compacted post-update table. There is
no concurrent writer in one measured window: queries run between deterministic
commits, providing an oracle for the exact visible snapshot. The parent must
keep external compaction and maintenance workers stopped during these windows.

`catchup` calls `maintain_verified_vector_indexes` once for history, and verifies
that complete current source proofs cover every active file. It does not compact
source files. `query` performs no write/maintenance and uses a saved manifest in
a fresh process. To compare a post-N-upsert history table with the same-data clean
control, use the manifest whose history round equals the target clean round;
`same_latest_logical_data` must be true. A separate fixture can target each N.
For a fully compacted post-N state as well, the parent can compact history in a
separate untimed phase, stop the listener, and run `seal` again with a new receipt
covering both current fixtures (clean can retain its already compacted snapshot).
Use the newly sealed manifest for those query processes; never combine its
statistics with a pending-tail window as if compaction state were identical.

The control and history use identical dimension, seed, metric, nlist, bits,
nprobe, top-k, exact-overfetch and query vectors at the same final round. A fresh
control index may train a different codebook from an incrementally maintained
index; report absolute recall and its delta, without retuning nprobe to conceal
that difference. Generation/version/segment counts and physical growth are
observations rather than proof that the indexes are byte-identical.

## Commands after the parent prepares the environment

Use a **new** database named `ls_vector_pilot_<unique>`, selected through the
normal `LAKESOUL_PG_*` environment. The harness rejects the old benchmark DB,
`lakesoul_test`, QA DB names, other database prefixes, and cross-database
manifests. Do not use the old runner or old compaction launcher unchanged: they
hardcode the previous database and pre-existing JNI artifacts.

Set `BENCH` to the parent-frozen profiling binary. Each command creates a unique
run directory and JSONL. Manifest paths are printed in `pilot_manifest` records;
use those actual paths in place of the examples below.

```bash
# Deterministic 100k/128d example. All dataset and ANN controls freeze here.
"$BENCH" --pilot-action prepare --maintenance-policy balanced --case repeat \
  --n 100000 --dim 128 --buckets 4 --batch 256 --rounds 4 \
  --nlist 256 --bits 7 --nprobe 16 --topk 10 --seed 42 --threads 8 \
  --queries 16 --steady 200 --work-dir "$PILOT_WORK"

# Parent: compact both printed tables, prove commits, stop the exact listener.
# Then seal the parent-confirmed compacted source and publish verified indexes.
"$BENCH" --pilot-action seal --reuse-manifest "$PREPARED_MANIFEST" \
  --compaction-receipt "$COMPACTION_RECEIPT" --work-dir "$PILOT_WORK"

# Source-only writes, with an explicit pre-catch-up query window after EACH step.
"$BENCH" --pilot-action advance --reuse-manifest "$SEALED_MANIFEST" \
  --pilot-steps 4 --pilot-rerank index --work-dir "$PILOT_WORK"

# The last pending manifest names identical latest logical data on both tables.
# Run each target in its own process and fresh cache directory/cgroup scope.
"$BENCH" --pilot-action query --reuse-manifest "$PENDING_FINAL_MANIFEST" \
  --pilot-target history --pilot-rerank index --work-dir "$PILOT_WORK"
"$BENCH" --pilot-action query --reuse-manifest "$PENDING_FINAL_MANIFEST" \
  --pilot-target clean --pilot-rerank index --work-dir "$PILOT_WORK"

# Explicit catch-up, followed by a NEW query process for a process-first sample.
"$BENCH" --pilot-action catchup --reuse-manifest "$PENDING_FINAL_MANIFEST" \
  --work-dir "$PILOT_WORK"
"$BENCH" --pilot-action query --reuse-manifest "$CAUGHT_UP_MANIFEST" \
  --pilot-target history --pilot-rerank index --work-dir "$PILOT_WORK"
```

`--reuse-manifest PATH` without a pilot action is shorthand for `query`.
Generator/ANN settings, query count, steady-call count, thread count and case
come from the manifest; CLI overrides for those inputs are intentionally ignored
on reuse. Only action, target, rerank, steps, live orchestration limits,
output/work directory, operator label and seal receipt can change. `Args` uses
serde defaults so older manifests without the live controls remain readable.
Old manifest files are never overwritten. The original `query`/`advance`/
`catchup` actions still reject an older manifest after a source/index change;
only the explicit live actions below allow advancing source/index frontiers.
A failing phase is not automatically retried.

For sustained round 33, prepare with `--rounds 33`; advance in explicit steps and
optionally catch up between bounded groups. Default Tail budgets are currently
8 suffix files, 16 MiB descriptor bytes, 4096 decoded rows and 64 MiB decoded
memory per shard. Large deferred groups can legitimately switch to MOR. The
harness records environment overrides and observed paths rather than assuming
Tail was selected. `LAKESOUL_VECTOR_PENDING_TAIL=0` is an existing query escape
hatch for a separately labeled same-snapshot fallback control; it needs no
production code edit.

Use `--pilot-rerank exact` in a **separate process** for an exact-rerank/MOR
read-cost and quality control. `both` is allowed, but only the first mode can be
the process's first vector query. Primary Tail/index-only results use `index`.
The pilot SQL projection is PK-only, flat/non-range and has no CDC/filter; other
capabilities are outside this measured fixture.

## Parent-confirmed native compaction receipt

The JSON must use the real database, both fixture table IDs, current partition
versions and the exact UUID order from their current snapshots. Every UUID must
resolve to an already committed `CompactionCommit`. The parent validates fresh
current profiling FFI/JAR provenance and that the exact listener is stopped;
the benchmark verifies the declared receipt against metadata, not a JVM's loaded
library hashes or process state. The example values below are placeholders for
the parent's observed values, not evidence of a run:

```json
{
  "database": "ls_vector_pilot_<unique>",
  "source_revision": "parent-recorded-source-and-diff-identity",
  "native_profile": "profiling",
  "native_io_sha256": "<64 hexadecimal characters>",
  "native_metadata_sha256": "<64 hexadecimal characters>",
  "listener_stopped": true,
  "partitions": [
    {"table_id":"<history-table-id>","partition_desc":"-5","version":0,
     "compaction_commit_ids":["<actual-compaction-UUIDs-in-snapshot-order>"]},
    {"table_id":"<clean-table-id>","partition_desc":"-5","version":0,
     "compaction_commit_ids":["<actual-compaction-UUIDs-in-snapshot-order>"]}
  ]
}
```

No default test-database init/cleanup is run. All fixture IDs/paths are unique and
all data is retained on failure. Parent compaction can change source file layout
before seal; logical-vector verification must still match the manifest oracle.

## Interpreting JSONL

Every SQL timer covers SQL planning, physical planning and collection. Metric
walking, resource/cache samples, result conversion and recall are outside it.
Each measured call retains the actual executed physical plan and records:

- `executed_vector_counters`: `verified_source_index_only`,
  `verified_source_index_with_tail`, `verified_source_mor_fallback`,
  `pending_tail_rows`, `pending_tail_input_bytes`, `pending_tail_rejected`.
- Nonexclusive `query_class_counts`: `any-tail`, `any-mor`,
  `exact-only`, `unclassified`. `exact-only` means the verified
  source exactly matches the index, not SQL exact rerank. A multi-node query can
  contribute to both any-tail and any-MOR. `path_counts` is the exclusive display
  classification, using MOR > Tail > index-only precedence.
- `mor_fallback_fraction`: successful SQL calls with any MOR counter divided by
  successful SQL calls, stratified by rerank. Missing counters are unknown, not
  fabricated index successes. `unclassified_fraction` is explicit; when it is
  nonzero the observed MOR fraction is tagged as a lower bound, rather than proof
  of the total fallback rate. `path_samples` also distinguishes queries targeting
  recent overwrites from broad queries and retains latency and raw node counters.
- Actual call-order `samples_ms`, P50/P95/P99 and QPS from summed timed durations;
  `wall_ms_including_benchmark_diagnostics` exposes the additional harness cost.
- Cache snapshots, sampled FD/RSS peaks and before/after resources. FD enumeration
  can include its sampling descriptor. RSS includes the benchmark oracle buffers;
  parent cgroup sampling remains necessary for whole-tree peak resource use.

**Tail input bytes are descriptor totals, not measured physical I/O.** Reused
cached tails can report the same descriptor bytes repeatedly. Disk-cache counters
have separate semantics and remain separately named. A zero rejection counter
is not proof that every eligibility or budget check passed.

`query` reconstructs the deterministic oracle in RAM and checks metadata before
its first vector query. `first_is_process_first_vector_query=true` is therefore a
process-first index/data-cache observation with metadata preflight; it does not
claim cold OS page cache or cold PostgreSQL buffers. The harness never flushes
system caches. Fresh per-process cache paths, paired repetitions and explicit
allocator/resource settings belong to the parent runner. Full visible-row/vector
verification follows timings. Pre/post source/index fences must match; drift
invalidates the window. Recall below 1 is reported, not hidden behind process
success or a path counter.

Local observations report active-source bytes from metadata, committed index
segments/bytes and recursive physical index files/bytes including retained
versions/staging (GC remains disabled). Local roots also count Vortex/Parquet
files and reject Parquet. S3 roots report committed metadata metrics and explicitly
mark physical listing unsupported. No remote physical-size total is invented.

## Sustained three-process constant-data workload

`live-query` and `touch-loop` are additive opt-in actions for a parent-managed
**query + writer + maintenance CLI worker** experiment. Each process must have
its own explicit CPU affinity/cgroup, memory/swap limit, cache directory and
log. The benchmark does not spawn the worker or either sibling, configure a
service, change table properties to select an algorithm, or manage cgroups.

This is a **logical no-op overwrite performance control**: the writer changes
native DATA snapshot versions and introduces new physical duplicate-key files,
but copies the exact current f32 bits for each PK. It does not generate new
logical values, append keys, invoke `execute_upsert`, or refresh the index.
The independent worker owns catch-up/consolidation. This control does not replace
the changing-value `advance` phase or the product's changing-value correctness
tests, and it establishes no SLO by itself.

Input must be a sealed/latest manifest with history and clean at the **same
logical round and FNV**. The fixed in-RAM oracle is `latest_at(manifest.round)`
for that role and never advances during these actions. A fresh fixture can use
`prepare --rounds 0`: both tables then contain the same seeded base dataset after
the parent's native compaction and seal. `rounds=0` was already allowed; historical
validation is not relaxed. Existing final-round manifests such as round 33 can
also be used when their definition/configuration and actual visible data pass
all checks. An ordinary pre-final manifest whose history/clean data differ is
rejected.

Before and after either live action, **both** tables are scanned through plain
native MOR, every logical PK is checked once, all vector dimensions/nulls and f32
bits are compared to the fixed oracle, and FNV is recomputed from the actual
id-ordered scan result. A manifest-only FNV comparison is insufficient. These
scans, identity checks and observations use the existing primary-only metadata
pool so a stale read replica cannot stand in for the live source. The plain scan
is not pinned to the before-observation's exact version; observations bound it
and its values must remain constant while legitimate source/index heads advance.

Only these two actions tolerate monotonic native DATA versions and index
generation/version changes. They still reject table lifetime/path/name,
namespace/PK partition spec, schema, properties, seed/index configuration changes,
rewinds or changed identities at an unchanged revision. No old metadata or fake
head is written. Actual before/after source/head stamps remain in the JSONL;
query results are checked against constant logical data, never against a later
changing-value oracle.

Live-only controls (all other generator/ANN inputs still come from the manifest):

| Flag | Default | Bound / meaning |
|---|---:|---|
| `--live-seconds` | 60 | 1–180 seconds for the measured loop; 60–180 is the sustained pilot range |
| `--live-calls` | 100000 | 1–100000 successful steady SQL calls; query stops at count or deadline |
| `--live-warmup` | 16 | 0–1024 calls, excluded from the steady window |
| `--live-updates` | 120 | 1–512 source commits; writer stops at count or deadline |
| `--live-interval-ms` | 1000 | 500–2000 ms between completed writer iterations |

Writer batches use the manifest's frozen `batch` (at most 10,000 rows), rotate
contiguous subsets from a deterministic seed offset across **all** existing keys,
and report the actual unique keys touched. There are at most 64 buckets and a
4096-new-source-file admission/runtime bound. Short runs need not touch every PK;
that coverage count is reported. Deadlines are checked between complete calls:
an in-flight SQL/write and final verification can extend process wall time beyond
the loop limit. Nothing is cancelled midway just to manufacture an exact duration.
Preflight, first query, warmup and postflight are outside the timed steady duration.
The writer interval also includes native write/diagnostic overhead, so it is not a
promise of exactly one commit per second. Query vectors and their workload-class
labels stay fixed at the manifest's logical round: `recent-overwrite` refers to
that last meaningful generator revision, not the latest no-op touch subset. At
round 0 all queries are broad. Parent can derive the actual overlap interval from
write/worker timestamps; writer preflight scans may overlap the live query window
before its first committed touch and must not be mistaken for update throughput.

`live-query` emits and flushes these JSON events in order:

1. `live_native_verification` for each table (`stage=before`).
2. `live_query_first`, then `live_query_warmup`.
3. **`live_query_ready`**: parent may now start the writer and external worker.
4. One `live_query_call` per attempted steady SQL call, with start/end Unix ms,
   actual SQL latency, executed plan path counters, recall, invalid/duplicate keys,
   FD/RSS/cache snapshots and cache deltas. Query index and workload class are
   explicit. Metric walking, result/oracle checks and JSON emission are outside
   SQL timers; whole-window wall QPS also includes that harness overhead.
5. `live_query_measurement_stopped`: actual steady duration, raw latencies,
   P50/P95/P99, timed QPS plus wall QPS, path counts/fractions, recall and resources.
6. Postflight native verifications and **`live_query_stopped`** with status and
   actual observed frontiers. Failed calls/quality checks stop without retries.

The first query is the first vector query **after a full native FNV preflight**;
that scan warms source data. It is not a fully cold-source or cold-OS measurement.
For static process-first/cold-index controls, keep the writer/worker stopped and
use the original `query` action in a separate process with a current manifest and
fresh per-process cache path. Primary `index` and exact-rerank/read-cost controls
remain separate runs; live actions accept only one rerank per process.

Parent launch sequence, after preparing fresh profiling JNI/JAR artifacts,
compacting/sealing the new isolated fixture and stopping the native compactor:

```bash
# (1) Parent runs this in the QUERY cgroup; wait for its flushed JSON readiness.
LAKESOUL_VECTOR_PREPARED_EXCLUSIONS=1 "$BENCH" \
  --pilot-action live-query --reuse-manifest "$SAME_DATA_MANIFEST" \
  --pilot-target history --pilot-rerank index --live-seconds 120 \
  --live-calls 100000 --live-warmup 16 --work-dir "$QUERY_WORK"

# (2) Only AFTER live_query_ready, run this in an independent WRITER cgroup.
# For a 120-second query window, a 60-second writer leaves a drain/tail-observation
# interval; actual overlap is determined from timestamps, not assumed.
"$BENCH" --pilot-action touch-loop --reuse-manifest "$SAME_DATA_MANIFEST" \
  --pilot-target history --live-seconds 60 --live-updates 120 \
  --live-interval-ms 1000 --work-dir "$WRITER_WORK"

# (3) Parent also launches its already-validated vector maintenance CLI command
# after readiness in a third independent WORKER cgroup, with its own log/cache.
# The benchmark never calls that worker command or starts an external compactor.
```

The example commands show separate managed processes, not a single sequential
shell script: the parent supplies process lifetime/worker arguments and readiness
parsing. Collect all three exit statuses, worker progress and real overlapping
intervals. Do not reuse immutable `query` mode under an advancing writer or pool
its results with these live windows. `LAKESOUL_VECTOR_PREPARED_EXCLUSIONS=0|1` is
a per-process environment A/B flag recorded in `run_start.vector_runtime`; invalid
values are rejected for live actions. It never changes table properties. Compare
the flag variants on equivalent fresh fixtures/configurations and report their
actual path/recall/resource observations, not the flag as proof of a selected path.

`touch-loop` emits `touch_loop_ready`, one `touch_loop_write` per source commit,
`touch_loop_measurement_stopped`, postflight checks, a new immutable manifest and
`touch_loop_stopped`. It records actual DATA/index advancement and new files;
there is no index refresh in the writer. The final history/clean frontier captures
are not atomic across tables. If a concurrent worker publishes after capture,
that manifest can immediately become stale and the original strict modes will
correctly reject it. Stopping the worker afterward does not refresh old captures.

For a reproducible **static pending** prepared/keyed A/B, stop the worker before
running exactly one touch. One update skips the interval sleep and does not wait
for `--live-seconds` to expire; it writes once, verifies, saves a **new** manifest
and exits:

```bash
# Parent confirms writer/worker quiescent. Prior manifest stays untouched.
"$BENCH" --pilot-action touch-loop --reuse-manifest "$SAME_DATA_MANIFEST" \
  --pilot-target history --live-updates 1 --work-dir "$TOUCH_ONCE_WORK"
# Read the path from this run's pilot_manifest event; do not use the old manifest.
LAKESOUL_VECTOR_PREPARED_EXCLUSIONS=0 "$BENCH" \
  --pilot-action query --reuse-manifest "$NEW_TOUCHED_MANIFEST" \
  --pilot-target history --pilot-rerank index --work-dir "$STATIC_A_WORK"
LAKESOUL_VECTOR_PREPARED_EXCLUSIONS=1 "$BENCH" \
  --pilot-action query --reuse-manifest "$NEW_TOUCHED_MANIFEST" \
  --pilot-target history --pilot-rerank index --work-dir "$STATIC_B_WORK"
```

`--live_updates 1` is also accepted as an alias for `--live-updates 1`. Parent may
use separate fresh cache paths/processes for both static runs; OS/PG cache state
is still disclosed, not flushed globally. Old manifest JSON without live fields
loads the documented defaults through serde. A stopped receipt proves only what
was checked/emitted by that process; parent must separately verify worker/native
compactor shutdown and preserve all outputs on failure.

Diagnostic collection is opt-in per process: set `LAKESOUL_VECTOR_DIAGNOSTICS=1`
to scan the executed physical plan for every integer metric named with the
`vector_diag_` prefix. Unknown names are retained, not filtered through a fixed
stage list. Raw values are emitted in `vector_diagnostics.raw_metrics`; names
ending in `_ns` are summed by stage and reported in both `stage_sums_ns` and
`stage_sums_ms`. Other diagnostic metrics are separately listed as counts, with
per-metric units. Ordinary runs leave `vector_diagnostics` null. If
`LAKESOUL_VECTOR_SEARCH_PROFILE=1` is also set, the benchmark initializes the
existing formatter subscriber before creating its Tokio runtime; JSON provenance
states whether initialization succeeded. It adds no crate dependency.

These stage durations are **attribution diagnostics, not SLO or throughput
measurements**. Metric walks and stage aggregation happen after the SQL timer.
Stages can be nested or concurrent, so their sum need not equal query latency or
wall time; use the actual per-call latency samples and wall QPS for those claims.
The subscriber/logging mode is opt-in and should be held constant across paired
runs when collecting profile logs.

For the exact-CID source-proof batching candidate, set
`LAKESOUL_VECTOR_BATCH_SOURCE_PROOFS=1` on the query process. The default `0`
retains scalar proof reads at their original cold-path positions; warm snapshot
reuse is unchanged. Both modes retain the same source/head checks, exact pins,
whole-attempt retry, native post-pin recheck and fallback. Batches reject more
than 1,024 raw or 256 distinct CIDs and enforce 4 MiB per-proof / 16 MiB aggregate
JSON proof payload budgets. They never substitute a newer CID. Diagnostic stage
names `proof_lookup`, `view_resolve`, `native_capture`, and `native_recheck` expose
where cold snapshot time goes; they overlap `snapshot` and are not separate SLO
latencies.

The bounded vector worker also accepts
`--consolidation-runs-per-publication 1..4` (default `1`). A wider candidate may
publish several disjoint cluster runs from the same exact cut in one index CID;
it does not raise the claim's admitted-run, row, input, key, or output budgets.
Compare widths with the same executable, source workload, safety gates and
resource controls. Report both published CIDs and rewritten runs, including
failed/admitted work and drain time. Fewer publications do not by themselves
prove better query throughput. Automatic physical GC remains deferred.


Follow `lakesoul-performance-pilot`: Vortex only; fresh current `profiling` FFI
libraries and rebuilt JNI artifacts; jemalloc with
`background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000`; consistent
CPU affinity/cpuset and explicit memory/swap cgroups; cache enabled with explicit
size and a fresh path; bounded external compaction verified then stopped before
measurements. This host has no usable CPU quota controller: disclose affinity
plus memory cgroup rather than claiming `CPUQuota` enforcement. No historical
JNI artifacts from the previous pilot qualify as current compaction provenance.

Only the benchmark source and these notes are changed. The parent supplies the
new database, fresh build, compaction launcher/receipt, cgroup runner and runtime
checks. Existing frozen sources and raw evidence remain untouched.
