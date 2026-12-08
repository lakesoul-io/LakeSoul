# Vector upsert R18: aligned FastScan batch-copy evaluation

Baseline HEAD: `590f1a404431a5f9b73f8bafccebc86ea31c17e8`, branch `refine_upsert`.
No code commit or push was created. This report records an explicit, default-OFF
vector compute candidate; the overall sustained-upsert and physical-GC objective
remains unfinished.

## Why this candidate

R17's current-source diagnostic measured 68 cold queries and166 actual eager
shard initializers. Mutation loading averaged1.817ms per cold query, while eager
segment reads, decode, merge and assembly averaged49.471ms inside52.379ms outer
payload time. Mutation was only3.54% of the two inner stages, so no mutation
merge rewrite was adopted. The eager stage includes I/O and CPU work; its size
does not prove all of it is recoverable computation.

The existing segment merge uses the original layout directly for one segment or
when preceding segment boundaries are32-row aligned. Otherwise it repacks all
batches, including full aligned blocks already contained in a single segment.
The candidate avoids only that redundant full-block unpack/repack.

## Exact behavior and guards

`LAKESOUL_VECTOR_REPACK_BATCH_COPY=1` enables a private, once-per-process switch;
default OFF preserves the previous path. The copy runs only when an output block
contains all32 valid rows, its source local offset is a multiple of32, all rows
belong to one segment, the dimension is in the conservative aligned range, and
checked arithmetic plus slice bounds confirm the entire source stride exists.
The stride contains packed codes and all three32-element float factor arrays.
Every unknown, crossing, unaligned or partial block uses the original algorithm.
Partial padding therefore remains zeroed as before.

The full32 code transform is bijective over the source bytes. The old float path
copies/assigns values without arithmetic; the copy preserves bit patterns such as
negative zero, infinities and NaN payloads. IDs, segment versions, birth versions,
extended codes, centroids, mutation state and masks retain their original flow.
Original dimension/ex-bits mismatch checks still execute. The candidate adds no
I/O, store reuse, allocation, task, thread, metadata API or CRC bypass.

```text
original checked segment GET/CRC/decode -> same metadata movement
  -> each output block
       -> full32 + same source + source-aligned + bounded layout: copy stride
       -> otherwise: original unpack/repack and partial padding
  -> same mutation masks -> existing query/pin/source behavior
```

## Correctness evidence

Both process switch settings passed276 successful test executions in total,
including four new byte-equivalence tests explicitly repeated under the catalog
feature and actual catalog publication tests. Two pre-existing performance-only
smokes per mode remained ignored (four ignored executions); none is included in
the276 passing count. An initial feature-gated catalog target ran zero tests and
was subsequently rerun with the catalog feature; only the real3×2 executions
are counted.

New tests compare the candidate with the unmodified per-row codec through an
explicit private boolean, without mutating process environment. They compare all
batch bytes, ID/version/birth arrays, extended codes and factor float bits across
16/32/48/64/128/192 dimensions, several extended-code widths,31/32/33-style
boundaries, empty anchors, regained alignment, large bases plus short tails,
serial/parallel operation, special float bits and partial padding. Small unsupported
fast-path dimensions use the old fallback; layout mismatch errors stay errors.
Existing upsert, logical masking, encoded/bounded compaction, empty-anchor and
metadata-publication regressions run under both process flags.

This verifies bit equivalence and core contracts, not a performance benefit.

## Matched profiling controls

One frozen candidate binary supplies both OFF and ON measurements. Current
benchmark, worker, IO and metadata libraries use the profiling profile, AVX2,
no-rosegment and compressed ELF debug sections retaining line tables. Fresh
Native resources are resealed into the separate private r17b JNI package after
hash verification; unchanged current-HEAD JVM bytecode inputs are revalidated,
not claimed as recompiled. No old Native resource supplies the candidate.

Each fixture has its own database and root. All table files are Vortex. Actual
Native CompactionCommit/output magic and owned listener STOP are checked before
measurements. Query, writer and worker retain prior affinity0–7/12–13/8–11,
MemoryMax12/4/8GiB, swap0, Rayon4/2/4, jemalloc background/5000ms decay, explicit
cache paths and fixed ANN settings. CPUQuota enforcement and OS page-cache flush
are not claimed. Timing excludes truth checks and post-collect diagnostics.

## Forced-load result

The fixture has100k128-dimensional float32 rows, four buckets, L2/seven bits,
nlist=nprobe64, top10, seed42 and32 broad queries. Eight no-op Native upserts
were each followed by verified catchup; a ninth remains as a small pending tail.
No worker or writer runs during timed windows. Read-only descriptors confirm
157 clusters require repacking and2,049 full blocks are eligible by shape. Those
are eligibility counts, not instrumented executed-copy counts.

Both index and snapshot caches are disabled, diagnostics are ON, and every
measured call performs four actual eager shard initializations. Two interleaved
256-call pairs (OFF→ON, then ON→OFF) use the same executable, Native/index heads,
manifest and logical data. Native f32/FNV and full source-head equality are checked
before/after and across windows, with zero MOR/invalid keys/duplicates.

| Setting | Calls | SQL QPS | P50 ms | P95 ms | P99 ms | Recall |
|---|---:|---:|---:|---:|---:|---:|
| OFF |512|11.3538|87.6844|91.2907|98.0628|0.9500|
| ON |512|12.4519|80.1181|81.7521|84.7472|0.9500|

QPS rises9.67% in this controlled forced-load scenario. Eager segment-stage
mean falls from52.4705ms to45.0357ms per query, a14.17% reduction. Outer payload
falls from54.4070ms to46.9537ms, while mutation stays near1.21ms. Stage durations
nest and include I/O/decode/merge/assembly; these are not standalone kernel CPU
timings. Pooled percentiles use the nearest upper empirical rank (median for P50),
which differs slightly from the benchmark's individual-window percentile rule.
The same convention applies to both settings.

This is not an ordinary warm-query or sustained-write SLO result. The normal-cache,
diagnostics-OFF live comparison and final adoption decision are recorded below
once the matched windows finish.

## Normal-cache live result and decision

Four valid live cohorts compare query-only copy OFF/ON with proof batching enabled,
worker consolidation width4, normal vector/snapshot caches and diagnostics OFF.
Each uses a fresh equivalent fixture, the same executable and resource controls,
and109 ×256-row Native overwrites in120seconds. Measurement order is OFF, ON,
ON, OFF. An initial ON fixture was rejected by the final noise scan when an
external editor Cargo build appeared; it is excluded entirely. Its own scopes
exited cleanly, no external process was signalled, and it is not a substitute for
a successful cohort.

| Copy | History SQL QPS | Wall QPS | History P99 ms | MOR calls | Write batches |
|---|---:|---:|---:|---:|---:|
| OFF |158.849|154.833|110.178|51|109|
| ON |158.126|154.175|98.488|45|109|
| ON repeat |154.611|150.822|110.840|54|109|
| OFF repeat |162.348|158.061|103.208|48|109|

Mean history SQL QPS is160.599 OFF and156.369 ON: ON/OFF0.97366, or2.63%
lower in these windows. The descriptive history/clean ratio is also lower
(ON/OFF0.97246). P99 does not move consistently. These two repetitions do not
prove a universal regression; they provide **no sustained-query throughput
benefit evidence**. Warm/no-index-load calls are about4.25–4.27ms OFF and
4.41–4.44ms ON, while MOR and index-load mixtures vary. The tests do not isolate
a causal reason for the difference. All valid cohorts passed Native f32/FNV and
row-quality checks and converged to idle. There is no demonstrated sustained-query
benefit from this candidate.

The candidate source and its tests were subsequently archived under the R18
`rejected-batch-copy` evidence directory. The product hook, process flag and added
tests were removed by restoring `cluster.rs` to its exact pre-candidate R17 bytes,
including all earlier vector work. It was not reset to Git HEAD. No new runtime
verification is claimed for that byte restoration; the retained R16 validation
covers the restored implementation. The R18 binaries remain historical evidence
of the evaluated candidate.

## Scope and remaining limits

No Native transaction, data publication, MOR/CDC, schema/history, lease, permissions
or original cleanup protocol is modified. Existing source/UUID/file checks, exact
CID pins, bounded retries and conservative fallback remain. Automatic physical
vector GC stays deferred, and logical consolidation does not reclaim old objects.

The same-value pilot workload does not establish changing-distribution production
performance. Whole-goal clean-throughput, long-term backlog/object bounds and safe
automatic physical GC remain incomplete. Defaults are not changed by a successful
forced-load micro comparison.

Evidence root is the current `ROUND18_CURRENT` directory. It preserves source
hashes, compiled-artifact hashes, the comparison protocol, prior276-execution QA,
forced-load metrics and per-fixture Native compaction/truth/resource receipts.
