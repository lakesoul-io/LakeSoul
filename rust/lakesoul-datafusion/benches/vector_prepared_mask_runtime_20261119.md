# Prepared pending-tail masks: runtime evidence, 2026-11-19

## Status and scope

This is a vector-only experiment. Native transactions/publication, MOR/merge,
CDC, schema evolution, time travel, multi-engine protocols, original-data
compaction/cleanup and permissions are not modified. The index is derived data.
The overall sustained-upsert objective remains open.

R11a produced the static measurements below. Later SDK reader-lifetime and
controlled no-tail engine repairs require a new artifact and separate results;
they must not be described as having these measurements already.

## Matched static pending snapshot

The isolated fixture contains 100,000 distinct int64 PKs and 128-dimensional
float32 vectors, four buckets, L2, 7 bits, nlist=nprobe=64, top-k=10, seed=42,
32 broad queries, four Rayon threads, per-shard search parallelism=1. Both
history and clean tables were written as Vortex, actually compacted by the
unchanged NewCompactionTask, then independently indexed with complete V2 proofs.
Observed CompactionCommit UUIDs, output Vortex magic/sizes and exact listener
STOP are retained in the private pilot receipts.

One real 256-row primitive/deferred native overwrite advanced history DATA from
version2 to3 while its index stayed at the version2 source proof. The writer
copied exact current f32 values. Full native MOR scans before/after verified the
same 100,000 PK/vector values and FNV `0796cf6ebc884d7e` for both tables. This
holds the latest logical oracle constant; it is not a changing-vector benchmark.
Real changed-value and NULL correctness is covered by separate regressions.

Each cohort ran in a fresh process/cache directory, with 12GiB MemoryMax,
swap0, CPU affinity0-7, jemalloc background thread and 5000ms dirty/muzzy decay,
128MiB data cache and 512MiB vector configuration. No CPUQuota enforcement is
claimed. No compiler, native compactor, vector worker or writer overlapped query
timers. Oracle, metrics traversal and JSON/resource diagnostics are outside SQL
timers. OS page cache was not flushed; process-first vector samples follow
metadata preflight and are not called cold-OS measurements.

The same executable used `LAKESOUL_VECTOR_PREPARED_EXCLUSIONS=0/1`. Three
interleaved process pairs plus clean controls each executed 1,000 warm calls.
The executable SHA256 is
`7b1515070cdadbd95bf134632b1a9353233681b54017cc16fc862e2f0a543af1`.

| R11a cohort | Calls | Pooled QPS | P50 ms | P95 ms | P99 ms | Recall@10 |
|---|---:|---:|---:|---:|---:|---:|
| Pending, keyed exclusions | 3000 | 305.116 | 3.292 | 3.617 | 3.768 | 0.9497 |
| Pending, prepared masks | 3000 | 386.643 | 2.571 | 2.800 | 2.989 | 0.9497 |
| Clean, diagnostic only | 3000 | 346.425 | 2.844 | 3.302 | 3.833 | 0.9497 |

Prepared versus keyed improves QPS by26.72% and reduces pooled P95 by22.59%.
All6,000 pending calls used verified-index-with-tail, with zero MOR/unknown,
duplicate keys or invalid keys. Both sides used the original direct eager
engine and identical frozen DATA/index snapshots. Maximum observed FD count
was17 on both. Sampled cgroup peaks were248,643,584 versus252,350,464 bytes;
maximum per-query sampled RSS was227,692 versus228,100KiB. These are observations
for this finite run, not a long-term storage or memory bound.

**Do not use the R11a clean ratio to claim the end-to-end SLO.** Inspection found
that the no-tail controlled API always dispatched eager single queries through
the batch engine, while the original public API and both pending cohorts chose
the direct engine. This was introduced by cancellation wiring. Task40 restores
the original direct selector while preserving cancellation, probe order and
ties. The fair clean comparison must be repeated with the repaired artifact.

The R11a collector recorded six path counters, not the three newly added
prepared-admission counters. The requested flag is recorded, and SQL/core tests
prove admission and warm reuse. R11b will additionally record prepared shard
count, reserved bytes and snapshot-cache hits. Repeated reserved-byte metrics
must not be summed as fresh physical allocations or RSS.

## Data flow and remaining checks

```text
exact pinned immutable index + all pending MOR keys (including NULL shadows)
    -> lifetime-budgeted prepared overlay
    -> final merged cluster row-layout deny words, before pruning/top-k
    -> original direct/batch/lazy ANN engine + exact tail scores
    -> existing global PK/tie reducer
```

Core plans own exact index/keyset Arcs. Lazy completed masks use Weak payload
identity and do not retain payloads or add object reads. A mismatch, busy slot,
budget failure or cancellation uses the controlled keyed fallback. The checked
live reservation cap is32MiB; snapshot accounting charges the same reservation.

R11 functional validation completed23 successful executions (13 function
definitions,22 function/mode cases; one cancellation case repeated), including
L2/IP, bits1/3/7,31/32/33 row boundaries, direct/parallel/tiled/lazy equality,
NULL/outside-top-k shadows, snapshot rollover, budgets/cancel/reload and pinned
same-generation consolidation/GC. The benchmark and worker type-check passed.

Actual SDK execution exposed an early-close exact-pin leak: fully drained
readers released rows, while foreign-thread/early Arrow close could drop the
stream outside a live per-call Tokio runtime. Task39 moves only checked-vector
lifetimes to the persistent IO runtime and owns/cancels/joins the checked source
producer before final pin drop. Unchecked/Text payload paths are retained.

## R11b: repaired current artifact and fair clean control

The current profiling artifact includes Task39, controlled eager engine parity
(Task40), and the three prepared-admission/cache metrics. No ANN parameter,
probe width, quality target or source-proof fence was relaxed. The benchmark
SHA256 is `876e572c7093af48ef187a3e3eaad8c90737e4fa4efe90e47fe3b29de4b172cc`.
A fresh pair of100k Vortex fixtures was prepared and actually compacted with the
new current JNI libraries; the listener was stopped and complete native truth
was verified before timing. Same dataset/ANN/resource settings as R11a apply.

| R11b cohort | Calls | Pooled QPS | P50 ms | P95 ms | P99 ms | Recall@10 |
|---|---:|---:|---:|---:|---:|---:|
| Pending, keyed | 3000 | 304.995 | 3.316 | 3.573 | 4.264 | 0.9497 |
| Pending, prepared | 3000 | 380.379 | 2.622 | 2.804 | 3.216 | 0.9497 |
| Clean, same direct selector | 3000 | 370.619 | 2.692 | 2.909 | 3.027 | 0.9497 |

Prepared/keyed QPS ratio is1.2472. Prepared/clean QPS ratio is1.0263 and P95 ratio
is0.9638. This finite static pending case is at clean-baseline level within the
observed process variation; it is not proof of continuous-write performance.
All9,000 calls succeeded with zero duplicate/invalid keys, MOR or unknown paths.
Pending cohorts all used verified index+tail; clean all used verified index-only.
The new metrics recorded4 prepared shards per prepared query and none for keyed
or clean. Snapshot cache hit was observed for every warm pending call.

The charged prepared reservation was187,496 bytes per cached four-shard
snapshot, not562,488,000 bytes of fresh allocation: the latter is the same gauge
summed over3,000 SQL observations. Peak observed FD count was17 throughout.
Maximum sampled RSS: keyed228,684KiB, prepared229,576KiB, clean213,940KiB.
Sampled cgroup peaks:250,011,648 /252,383,232 /222,388,224 bytes respectively.

R11b added6 successful IO test executions: four checked-stream tests including
foreign-thread close during permanently pending source pulls at capacities0/1/3,
one ordered key/score/revision direct-engine parity matrix, and prepared source
isolation. A fresh Python3.11 SDK loaded the exact new profiling extension
SHA256 `6d312d4bf0fb344a33683955d07fb936341b5be0280405c2e0b82645ddf4b530`.
All3 actual SDK tests passed in6.62s: repeated PK updates/manual builds, explicit
NULL supersession, and detached stream drain/early close/close before first read
across runtime churn. Native rows/file order/bytes/hashes were checked unchanged
by index operations. The tests require actual lease-row deletion within4seconds;
TTL expiry does not count as success. The old3.10 environment/wheel was not used.
Cargo used profile `profiling`; Cargo's inherited build-info label is `release`,
so the invocation receipt and actual loaded binary hash identify this build.

Remaining evidence: sustained writer/query/independent-worker overlap, realistic
write rates and backlog, and longer FD/RSS/physical-object and metadata growth.
The performance fixture deliberately has vector GC disabled to retain immutable
experimental evidence; physical-object growth cannot be claimed bounded from
this run. Separate correctness tests cover obsolete SEG reclamation after exact
pin release. No universal or changing-vector continuous-write SLO claim is made.

Private raw evidence is under
`.git/vector-maintenance/pilot-run-r11-20261119-22ddd5a5/`, especially
`static-ab-r11a-comparison.json`, `static-ab-r11b-comparison.json`, raw logs and
resource records, frozen manifests, profiling receipts and verified compressed
R11a executables. SDK logs are in `.git/vector-maintenance/round11b-sdk-runtime.log`.
No Git commit or push was performed.
