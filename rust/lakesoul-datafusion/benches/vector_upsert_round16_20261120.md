# Vector upsert R16: remaining-cost attribution and changing-value races

Date: 2026-11-20 (Asia/Shanghai). Baseline HEAD:
`590f1a404431a5f9b73f8bafccebc86ea31c17e8`, branch `refine_upsert`.
The overall objective remains unfinished. Automatic physical vector GC stays
deferred, and neither proof batching nor wider consolidation is enabled by
default.

## Current observed diagnostic window

The exact R15 profiling ELF identities were restored from the verified gzip
archives, checked against their source hashes, and used without a rebuild. A
fresh dedicated fixture retained the original 100k × 128-dimensional Vortex,
four-bucket, L2/seven-bit, nlist=nprobe64, top10/seed42 controls. It enabled proof
batching, consolidation width4 and diagnostics; snapshot reuse remained enabled.
Actual Native compaction commits and output format were verified and the owned
listener was stopped before measurement. No original database was reused.

The writer made109 actual256-row exact-value overwrites in120seconds, producing
436 Native files (232.53rows/s). All latest Native f32/FNV checks passed, no
query errors/invalid keys/duplicates occurred, and the vector worker drained to
idle with complete current source proofs. The four owned scopes were verified
stopped. This is constant-value diagnostic attribution, not a new SLO comparison.

History:6,886 calls,157.342 SQL QPS and153.012 wall QPS; clean:11,037 calls,
256.136 SQL QPS. History P99 was108.076ms and recall0.95029. SQL timing excludes
post-collect benchmark diagnostics and truth checks; stage spans nest.

| History group | Calls | Mean SQL ms | Mean snapshot ms | Mean payload ms | Mean Native capture / recheck ms |
|---|---:|---:|---:|---:|---:|
| Warm snapshot |6747|4.214|2.204|—|—|
| Snapshot miss, payload cached |27|54.022|49.475|—|14.420 / 14.174|
| Typed payload load |64|98.138|94.602|51.441|10.301 / 9.378|
| MOR fallback |48|158.145|52.515|—|21.464 / —|

The64 cold-load queries produced158 actual shard-cache misses. The48 MOR calls
reported30 pin-unusable rejections and18 current-plan-moved rejections. There
were64 pin-conflict **attempt counts** within MOR calls, not64 failed queries.
No missing/mismatched proof, tail-admission or payload-unsupported rejections
were observed. These checks protect the planned source and remain in place.
Opaque pin failures do not identify a proven Native-source versus index-CID
conflict subtype.

Snapshot-only cold work is dominated by the two existing coherent Native
snapshot calls; it is not the tail reader's startup cost. The typed payload
stage remains large enough to justify separating mutation-state loading from
eager segment read/decode/assembly before proposing further caching. None of
these stage associations proves that all their time is safely recoverable.

## Verified changing-value concurrency coverage

Two vector-only regressions use the existing Native writer, metadata reads,
query planning and claimed consolidation APIs. They park the writer while
capturing truth and a query plan for S, then admit a changed-vector/explicit-NULL
write and consolidation through a barrier. The delayed collector waits for real
DATA S+1 and a successful index-CID publication before executing the saved plan.
The old plan is checked against truth(S), while a fresh plan is checked against
separately captured truth(S+1).

```text
writer parked -> native truth(S) + vector plan(S)
                    |
                 barrier
              /             \
    changed DATA S+1     vector consolidation
              \             /
               explicit acknowledgements
                         |
               execute saved plan(S)
               compare with truth(S)
                         |
               fresh plan -> truth(S+1)
```

The test covers cold and warm/prepared snapshots, typed widths1/4, and external
process-level scalar/batch proof modes. It checks immutable old S file bytes,
Native partition UUID/file-descriptor order and the writer's S+1 receipt, without
requiring derived index views to remain unchanged. It allows the conservative
MOR fallback; it does not weaken freshness to keep an accelerated path selected.
Barrier admission does not claim overlap at a particular internal CAS instruction.
Admitted writer/publication work is joined before cleanup.

## Verified optional payload-stage diagnostics

The diagnostic change preserves the original IO load API and uses an
explicit borrowed observer only from diagnostics-enabled vector plans. It
separates mutation `load_state` wall time from eager segment load/assembly wall
time, and counts actual eager/lazy initializer starts. The observer is not stored
in cache entries or returned shard state. Lazy centroid opening and later lazy
cluster probing are not mislabeled as eager full-segment work. These durations
are not physical I/O counters and cannot be summed with the enclosing SQL timer.
The disabled path adds no diagnostic clock reads or counter registration.

Current-source validation passed61 test executions, zero failed or ignored,
plus the six-package all-target check and repository formatting/diff checks:

| Final suite | Successful executions |
|---|---:|
| IO vector loaders, including three new observer tests |13|
| Diagnostic mode/fallback unit |1|
| Complete six-case pending-tail suite in diagnostic0/1 × scalar/batch modes |24|
| Complete pending-tail suite with forced lazy, diagnostic1 and batch |6|
| Existing batch consolidation, bounded scheduler and worker integrations |17|
| **Total** |**61**|

Each of the two new planned-snapshot tests iterates widths1/4. Both run in all
five pending-tail configurations. Cold means the S tail/prepared snapshot is
cold; fixture setup has already warmed its initial base. The tests check saved
S IDs `[100,101,102]` and fresh S+1 IDs `[103,104,105]`, including an explicit NULL
superseding an old nearest row. The fixed120-second claim has no heartbeat; a
sufficiently slow drain may fail the fixture, not silently pass stale ownership.

The IO tests verify actual eager initialization with mutation, identical score
bits after the unobserved API loads a new CID, same-CID cache hits, missing-MUV
failure without eager assembly work, lazy hits, and owner cancellation followed
by coalesced owner/waiter completion. They do not separately prove waiter-only
cancellation. Initializer counters count attempts, not successful loads: lazy
open failure followed by eager fallback can emit both start events. The outer
payload timer can also include cache waiting and preparation, so the two inner
durations need not cover all of it.

R15 binaries used for the diagnostic window above do **not** contain the new
stage events. Their output cannot provide mutation/segment substage numbers.
A fresh current-source profiling build and coherent Native/JNI reseal are
required for that next measurement. The new diagnostics are not themselves a
claimed speedup or a cache-reuse optimization.

## Resource and scope limits

Runtime controls remain the R15 affinity/memory/swap/cache/jemalloc controls.
The temporary restored raw binaries were removed only after exact SHA checks
and verification that all four diagnostic scopes stopped, releasing3.44GiB.
The compressed exact binaries, sealed JNI resources, source, table data, logs
and receipts remain. New correctness work uses a separate disposable R16 QA
schema; original databases and Native permissions remain untouched.

The automatic-GC recheck found no existing durable per-object retirement API.
Staging registration records a namespace and lease token; expiry does not prove
non-publication or prohibit future filename reuse. Existing publication checks
shard-level tombstones and can accept those filenames later; exact read pins do
not consult a derived-object retirement fence. Deleting outside the prefix lock
would therefore require a non-reusable, vector-owned authority fence enforced by
every vector publication route. This round adds no such protocol and does not
weaken existing readers. Automatic physical GC remains deferred.

Native transaction/data publication, MOR/CDC, schema, history, lease and cleanup
protocols are outside the change scope. Long-run backlog/object bounds,
changing-distribution throughput/recall and safe automatic physical GC are still
unproven. Functional changing-value races must not be described as a dynamic
production performance SLO.

Evidence root: `.git/vector-maintenance/round16-diagnostics-61d1f23d/`.
The diagnostic result is `combo-diagnostic-attribution.json`; exact writer load
and stopped-scope/restore cleanup receipts are stored beside it. Final
current-source test results will be recorded separately.
