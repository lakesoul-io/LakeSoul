# Vector upsert R15: current-main performance comparison

Date: 2026-11-20 (Asia/Shanghai). HEAD and cached origin/main:
`590f1a404431a5f9b73f8bafccebc86ea31c17e8`, branch `refine_upsert`.
The new main commits are retained. No code commit or push was created.

The proof and consolidation candidates retain their defaults: scalar proof reads
and one run per publication. Explicit candidate controls are
`LAKESOUL_VECTOR_BATCH_SOURCE_PROOFS=1` and
`--consolidation-runs-per-publication 2|4`. This report separates controlled
cold-path tests, finite compaction debt and sustained live-query observations.
The whole optimization and safe automatic physical-GC objective is not complete.

## Current-main correctness and scope

All 86 pre-test modified/untracked source files matched their frozen hashes
through the build. This round adds private experiment helpers and this report;
it does not relax the source, definition, ordered UUID/file, currentness,
exact-CID pin, retry, cancellation/drain or MOR fallback checks. Native
transaction, merge/CDC, schema, historical scan, metadata client, lease, C FFI
protocol, integrations, original RBAC and original cleanup sources remain exact
new main in the reviewed scope. No original performance database was used.

The six-package all-target check passed. The new-main `test-fast` validation
passed **52 executions, zero failed or ignored**: 7 metadata/security, 17
compaction/worker, 8 pending-tail across scalar and batch modes, 3 selector
fairness, 8 durable scheduling, 1 fallback parity and 8 merged vector-batch
coverage tests. Native DELETE/TRUNCATE coverage tests added by main remain
present. These correctness timings are not performance measurements.

## Artifact and experiment controls

Fresh current-main `profiling` benchmark, worker, IO and metadata libraries were
built with AVX2, line tables and `--no-rosegment`. SHA-256 values:

| Artifact | SHA-256 |
|---|---|
| Benchmark | `9fb0cc65556eb5ece6fb9672f340669496b8b64aea75872b1ec0985108d384da` |
| Worker | `fa0bb56d17af9dcbc92a9e9faaa6943399abafea6aeb34a5b3ca4f03dba2e054` |
| IO Native | `86bd593a12fe894c2fc1a292222742f94fcabb99cb83df85bb06e9b05d880b4a` |
| Metadata Native | `81fbedf6b622f54eac455b88c2efd9adf75381020cedce0fe9433d366a8ae2bd` |

All 208 current JVM/proto/POM inputs were rechecked against the verified bytecode
source. The JVM bytecode was reused, not claimed as recompiled; both Native JAR
resources were replaced with the fresh R15 libraries and embedded hashes checked.
No old Native library or Python wheel supplied the measured vector code. Each
fixture used its own database/root, actual Native CompactionCommit and Vortex
output checks, followed by owned listener STOP before measurement.

All fixtures: 100k rows, 128 float32 dimensions, four buckets, L2, seven bits,
nlist=nprobe64, top10, seed42 and 32 broad queries. ANN parameters and source
logic are unchanged. Query CPU affinity0–7/MemoryMax12GiB, writer12–13/4GiB,
worker8–11/8GiB; swap0 and Rayon4/2/4. Jemalloc background thread with
5000ms dirty/muzzy decay; explicit128MiB cache/fresh paths and512MiB vector
configuration. CPUQuota enforcement and an OS page-cache flush are not claimed.
Cgroup memory is sampled every50ms, not a guarantee of the true instantaneous
peak. No own compiler or compactor overlapped live timers; controllers record
noise scans and a bounded exact-PID foreign idle Maven exception without signals.

The writer performs real Native/index churn using exact-value overwrites.
The full latest Native f32/FNV oracle is checked before and after query windows.
This proves constant-logical-data behavior, not changing-distribution live SLOs.
Automatic physical GC stays disabled/deferred throughout.

## Controlled proof lookup comparison

A single immutable pending-tail fixture was reused. Both sides explicitly set
snapshot cache to0 to trigger proof/pin/capture setup on every query; typed
payload reuse remained enabled. Two interleaved1,000-call pairs (scalar→batch,
then batch→scalar) provided2,000 calls per setting in each diagnostic mode.

| Diagnostics | Scalar SQL QPS | Batch SQL QPS | Batch/scalar |
|---|---:|---:|---:|
| ON |43.0043|52.3038|1.21625|
| OFF |42.8639|52.1348|1.21629|

Every measured call used the tail path with recall0.9497 and zero MOR, invalid
keys or duplicates. The source manifest hash remained unchanged. The diagnostic
mean proof-lookup stage fell from5.9818ms to1.9868ms; snapshot time fell from
20.6712ms to16.5423ms. Other source/pin/capture checks remained in place.
Stages nest; these are attribution, not additive SQL durations. The OFF result
is a controlled forced-cold-path improvement, not normal warm-query or live SLO.

## Finite fixed-debt consolidation

For each width, a fresh equivalent fixture received exactly12 no-op Native
upserts with verified inline catchup after each. No worker ran during setup.
After writing stopped, the same worker executable ran bounded `--once` passes
until idle. Each claim still admitted at most four runs, with unchanged aggregate
row/input/output/key budgets. Quality and Native DATA/proof/header/mutation
invariants were checked before and after drain.

Initial state was identical:2,140 segments,157 clusters over the eight-segment
threshold, maximum13 segments per cluster. Final state was identical:413
segments, zero hot clusters, maximum2 segments per cluster. Each side rewrote
157 encoded runs.

| Width | New CIDs | Worker passes | Drain wall seconds | Sum of wrapper elapsed seconds |
|---|---:|---:|---:|---:|
|1|157|43|12.7767|6.9997|
|2|79|42|10.1238|4.4906|
|4|41|40|9.3965|4.2710|

Drain wall includes process/cgroup launch, metadata observations and receipt
parsing. It is a finite operational drain comparison, not an in-process kernel
benchmark or long-running daemon rate. Fewer CIDs do not alone establish a
proportional query benefit. The changed grouping preserves every run and does
not increase admission limits. A reverse-order repetition and live-query
comparison are recorded in the final result section below.

## Reverse repetitions and live observations

The finite-debt comparison was repeated in reverse width order. Both repetitions
rewrote the same157 runs, reached the same final segment shape, passed Native
f32/FNV and proof/mutation/header invariants, and drained to idle without physical
GC deletion.

| Width | Wall seconds, first / reverse | Mean wall seconds | Time reduction versus width1 |
|---|---:|---:|---:|
|1|12.7767 / 12.8777|12.8272|—|
|2|10.1238 / 10.0580|10.0909|21.33%|
|4|9.3965 / 9.4636|9.4300|26.48%|

This is a reduction in operational drain time, not the reciprocal throughput
percentage and not a standalone kernel-rate measurement. Publication counts were
157/79/41 on both repetitions, while rewritten runs remained157.

Five fresh live fixtures used the same executable, snapshot cache ON and
diagnostics OFF. Each query window was45seconds of history followed by45seconds
of clean control; a separate writer ran120seconds and a bounded worker remained
alive through both. Native compaction was verified and stopped before every
fixture. Baseline and combination were repeated in reverse order.

| Setting | History SQL QPS | Clean SQL QPS | History P99 ms | MOR calls | Native update batches |
|---|---:|---:|---:|---:|---:|
| Scalar, width1 |147.002|254.083|141.307|69|109|
| Batch proof, width1 |149.279|253.119|127.739|69|108|
| Batch proof, width4 |157.663|255.165|110.648|53|109|
| Batch proof, width4 repeat |164.339|254.967|100.725|47|109|
| Scalar, width1 repeat |146.449|252.936|142.082|68|109|

The baseline mean is146.725 SQL QPS; the combination mean is161.001, a9.73%
increase. Mean descriptive history/clean ratios rise from57.88% to63.12%, a9.06%
relative increase. Clean and history are serial windows, so that normalization is
not a matched-time counterfactual. Two repeats do not provide a formal confidence
interval or a production SLO guarantee. SQL QPS excludes benchmark work after
`collect`; separate wall QPS is preserved in the JSON receipts.

The proof-only live gain of1.55% is inconclusive: it has only one window,108
physical update batches rather than109, and is within plausible scheduling/order
variation. Forced-cold proof improvement must not be extrapolated into that live
result. Warm/no-index-load calls stayed near4.3ms. P99 changes coincide with MOR
and cold-load mix, so they cannot be assigned solely to faster proof queries.
The combination is not a full factorial attribution of proof versus grouping.

Every successful live fixture passed full latest Native f32/FNV validation before
and after, had zero query errors/invalid keys/duplicates, and converged to idle
with complete current proofs. Each update batch is256 rows. Writer/worker overlap
is proved by exact scope/timestamp records, not claimed as continuous worker CPU
activity. Worker failures and physical GC deletes are zero. Bounded exact-CID pins
and source checks remain unchanged. Memory samples and worker publication/run
counts are retained per role; they are not evidence of a universal memory gain.

## Adoption decision

Retain both implementations as explicit vector-only options. Keep proof batching
OFF and consolidation width1 by default. The controlled cold proof and finite-debt
compaction gains are measured and repeatable in this pilot; the combination also
improves this constant-distribution live workload. The current evidence does not
justify enabling them for all workloads, larger dimensions, different mutation
histories, permissions or object stores. It does not reach the clean throughput
target.

## Remaining limits

Automatic physical vector GC remains deferred before object-store I/O because
the inherited Native→vector lock order cannot be changed within the user’s
boundary. Logical consolidation is not physical space reclamation. Long-term
metadata/object bounds, dynamic-distribution recall and production SLOs remain
unproven. This round must not be described as completing those requirements.

Evidence root: `.git/vector-maintenance/round15-pilot-5ccb8164/`. The exact
receipts include `functional-qa-results.json`, `profiling-artifacts.json`,
`debt-compaction-drain-comparison.json` and the per-fixture proof/live logs.
Private initial-launch and disk-guard failures are excluded from measurements
and retained with exact owned-scope cleanup evidence. No guard was bypassed.

After all measured scopes stopped, the seven correctness executables and four
profiling ELF identities were gzip-archived and verified by full decompression
SHA-256. Completed correctness/profiling caches and raw hardlink aliases were
removed; source, table data, logs and sealed JARs remain. The profiling archive
receipt maps original paths to compressed files. Old executable/native paths are
therefore historical, not currently runnable guarantees; restore by the recorded
hash before another pilot. No rebuild or process was left running. The final
profiling archive alone recovered2.65GiB after the earlier cache pruning.

