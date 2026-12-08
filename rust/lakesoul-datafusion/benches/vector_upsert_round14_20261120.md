# Vector upsert R14: durable scheduling and bounded batching

Date: 2026-11-20 (Asia/Shanghai). Baseline HEAD and cached origin/main:
`aebeaba247516ae1f946aaa4e4f443aed985926b`, branch `refine_upsert`.
No commit or push was created. The overall sustained-upsert, vector compaction
performance and physical-GC objective remains active and unfinished.

## Current result

The final current-source regression set passed **44 test executions, zero failed
or ignored**, plus the six-package all-target check, repository formatting and
whitespace checks. The scheduling fix is implemented and tested. Two performance
candidates are implemented behind explicit controls, but have not been measured
in a fresh profiling pilot; neither is enabled by default.

| Item | Current behavior | Evidence and limit |
|---|---|---|
| Final catchup creates compaction debt | Worker retains consolidation after a combined claim, or commits consolidation intent before a catchup-only publication | Four-bucket last-write and crash/retry regressions pass |
| Proof lookup batching | Optional one guarded exact-CID statement instead of per-view scalar calls | Metadata, bounds, security and result/path parity pass; default OFF |
| Fixed-codebook consolidation batching | Optional 1–4 disjoint cluster runs from one exact cut per publication | Atomicity, masks, empty endpoints, T-tail and aggregate budgets pass; default 1 |
| Physical vector GC | Deferred before automatic object-store access | No Native lock-order or lease changes made |
| Sustained throughput / wall-time speedup | Not established for these candidates | Requires the next same-binary profiling comparison |

## Durable vector compaction scheduling

The bounded worker previously consolidated before catchup. A final catchup could
therefore cross the segment threshold after a clean sweep, clear its captured
actions, and stop receiving work when no further Native write occurred.

A successful publication now retains physical debt. More importantly, a
catchup-only claim first ORs **only CONSOLIDATE** into the durable queue, then
constructs the catchup publication future. If that enqueue fails, no catchup
future is constructed. This closes the crash window between index publication
and a post-publication receipt; a retry that finds current proofs and reports
noop cannot forget the already persisted physical intent.

Captured action masks and existing lease fencing remain unchanged. Completion
cannot clear the consolidation bit added outside a catchup-only claim's captured
mask. Source watermarks advance only after successful catchup; partial catchup
failure does not pretend success. Page cursors retain their fenced same-epoch
position rather than restarting on every write. A catchup-only noop can cause one
additional verification pass, which then terminates if there is no debt.

```text
CATCHUP-only claim
  -> durable queue OR(CONSOLIDATE)
  -> existing catchup publication
  -> complete only captured CATCHUP / successful source watermark
  -> bounded consolidation passes -> idle

BOTH actions claim
  -> bounded consolidation -> catchup publication
  -> keep newly created consolidation debt -> later passes -> idle
```

The regression creates four buckets with one cluster each and eight segments,
performs a final Native upsert/catchup to reach nine, stops writing, and drains
maintenance alone. The crash variant publishes all four shards without recording
post-publication progress or completion, coalesces a newer queue target, expires
the old vector claim, and observes noop catchup followed by finite consolidation.
Native source UUIDs, file descriptors and file bytes remain unchanged throughout
the consolidation-only portion. Separate tests cover small-page fairness,
backoff, stale claim progress and source-watermark separation.

## Exact-CID proof candidate

`IndexSourceStore::lookup_many(&[i64])` returns a CID-keyed map using one primary
statement and the existing MATERIALIZED V5 relation/ledger/security guard. It
uses the same protocol filter and proof decoder as scalar lookup. It never
substitutes a newer proof for a requested CID; missing, hidden and legacy rows
stay absent, and malformed current-protocol proof fails the batch.

Admission limits are 1,024 raw IDs checked before request-sized allocations,
256 distinct CIDs, 4 MiB per proof and 16 MiB aggregate **JSON proof text**.
The SQL nulls all returned proof payloads on an oversized batch before transport;
the Rust caller rejects the whole batch. These caps describe JSON payloads,
not a bound on every PostgreSQL internal allocation or every scalar column.

The vector plan reads `LAKESOUL_VECTOR_BATCH_SOURCE_PROOFS=1` once when
constructed; default OFF retains scalar calls at their old per-view positions.
The batch path runs only after a cold snapshot has selected its final exact
views. Warm hits return before it. The caller still walks original groups/files
in order and selects each proof by `view.commit_id`. Full-attempt retries rebuild
the complete map. All head/source/definition/UUID/file checks, exact pins,
post-pin Native recheck, tail budgets and fallback remain intact.

Four opt-in attribution timers separate view resolution, proof lookup, Native
capture and Native recheck. They nest within snapshot time; their sum is not a
new SLO latency. Opaque Native commit-conflict errors remain generic rather than
being relabeled as proven CID or source conflicts.

Scalar/batch regression coverage includes single/four/unordered/duplicate/empty
requests, absent and pre-protocol rows, malformed proof, raw/distinct/JSON bounds,
visibility, and ordered result/fallback parity. Tenant visibility additions test
the requested-ID join under RLS, rather than being an exhaustive production-SQL
security audit for arbitrary metadata administrators. Both pending-tail modes
verify cold work, zero new proof/capture work on warm hits, NULL supersession,
repeated PK changes, physically absent vector columns and a preplanned moved
Native source falling back to its original file set.

## Fixed-codebook compaction candidate

`VectorConsolidationBudget.max_runs_per_publication` and the worker option
`--consolidation-runs-per-publication` accept 1–4 and default to 1. Several
eligible cluster runs can share one exact shard cut, header, generation, epoch,
proof, full mutation state and cut pin. Kernels execute sequentially; the caller
publishes only after all replacements succeed, using the pre-existing atomic
multi-cluster metadata API. No metadata API or Native protocol was added.

The claim still admits at most four runs by default. Admission counts runs,
including failed reservations, rather than input segment descriptors or
publications. Row, input, output and key-byte budgets are shared across the batch
and checked again against actual output. Mutation state is prepared once for a
cut. A pin/deadline/budget failure leaves registered staging for existing cleanup
policy; it does not publish a subset or blindly delete uncertain output. Admitted
uploads and publication drain as before. Known conflicts retry within remaining
admission; unknown transport outcomes propagate without deletion or blind replay.

All selected identities and v0 anchors remain validated by the existing
publication API. Each run retains its terminal segment version and birth cut,
including zero-survivor terminal segments. Publication against a newer T preserves
unselected T tail entries, M_T and the exact current predecessor proof. The
concurrent-tail regression uses the original Native writer and existing verified
vector publication API to form a genuine changed-row DATA/index advance before
publishing the older staged replacements; it does not fabricate a source proof.

A fairness review found that equal per-width shares could repeatedly bypass an
old, larger run while four small clusters remained hot. The selector now requires
every batch to include the oldest globally admissible candidate; if that candidate
exceeds a width share, it reduces width. Metadata-level regressions cover a
20,000-row oldest pair falling back to width 1, row/input/output/key limits forcing
width 3, and an oldest pair exceeding the entire budget being safely excluded.
These tests allocate only small descriptors, not 20,000-row data buffers.

The four-cluster correctness fixture proves that four equivalent rewrites can use
four, two, or one successful CIDs at widths 1, 2, or 4, with equal score bits and
visibility. This is a publication-count result, **not a measured wall-time
speedup**. Single-hot-cluster workloads and aggregate budgets may prevent batching.

## Final validation and initial fixture corrections

All tests ran with the `test-fast` profile, one target directory, jobs 4,
CPU affinity 0–7, MemoryMax 20 GiB (metadata-only 16 GiB), swap 0, and a fresh
owned database `ls_vector_r14_qa_be4c487d`. No original performance database,
external compactor, or Native service was used by these regressions.

| Final suite | Successful executions |
|---|---:|
| Metadata source and vector security |7|
| Atomic consolidation batch integration |5|
| Bounded consolidation and worker integration |12|
| Scalar pending tail |4|
| Batch pending tail |4|
| Cluster-selector fairness units |3|
| Durable scheduler units |8|
| Diagnostics/batch fallback parity unit |1|
| **Total** |**44**|

Earlier attempts exposed source-fixture errors, all corrected before the final
set: a moved segment value; Rust SQL continuations concatenating identifiers
(fixed with a raw multiline literal); incomplete duplicate/helper/import/outcome
code from a source handoff; assuming K-means clusters have equal populations;
trying an inline catchup API while a consolidation claim was held; and a CRC
fixture whose small row cap correctly forced width one, bypassing its intended
second run. No Native feature or safety gate was weakened to make tests pass.
Final raw logs, hashes and checks are in `functional-qa-results.json` under the
R14 evidence root. Earlier failures remain available for provenance.

## Native boundary and remaining work

Reviewed Native transaction/metadata client, index-read-lease, C FFI/protobuf,
IO physical plans, integrations, original RBAC and original cleanup sources are
unchanged against fetched main. The metadata schema remains the exact Native main
prefix plus prior vector migrations. This round changes vector-owned proof
queries, optional vector execution, worker/CLI/consolidation orchestration and
vector tests/docs. The previously rejected SEG2 cache remains removed; the vector
segment reader retains its exact pre-prototype implementation.

Before adoption, build fresh current profiling benchmark, worker and Native
libraries, reseal JNI resources coherently, prepare fresh Vortex fixtures, verify
actual Native compaction, stop the listener, and compare scalar/batch and
width 1/2/4 with the same binary/resources/workload. Separate diagnostic attribution
from diagnostic-OFF SLO windows; report publication counts, rewritten runs, bytes,
conflicts, drain time, query quality, p95/p99, memory and overlap. Do not reuse
archived R13 binaries containing the rejected cache as current-source deployment.

Automatic physical GC remains deferred because the unresolved inherited Native
lock order cannot be changed within the user boundary. Long-term metadata/object
growth and changing-distribution sustained-query performance remain unproven.
The goal is not complete.

Evidence root: `.git/vector-maintenance/round14-proof-schedule-44e86605/`.
