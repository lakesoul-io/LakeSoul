# Vector upsert attribution R13 — 2026-11-20

Current baseline: `aebeaba247516ae1f946aaa4e4f443aed985926b`, branch
`refine_upsert`. The whole objective remains unfinished. This round adds
vector-only attribution and rejects an unproven cache; it does not claim a
sustained-throughput or automatic physical-GC solution. No commit or push.

## Retained change and native boundary

`LAKESOUL_VECTOR_DIAGNOSTICS=1` enables executed-plan counters and six cumulative
nanosecond timers: snapshot, heads, pin, payload load, tail read and probe.
Counters distinguish cache reuse, retries and12 existing rejection paths.
Names register lazily once per plan. Disabled plans skip diagnostic allocation,
registration and clock reads after capturing the environment flag. Timers nest;
attempt/retry counts are not MOR query counts.

Benchmark collection uses the same executed plan after capturing SQL elapsed
time. New values are in the separate `vector_diagnostics` map; the nine original
path counters and SQL timer boundary are preserved. Tracing initialization is
separately opt-in with `LAKESOUL_VECTOR_SEARCH_PROFILE=1`.

Source checks, ordered Native UUIDs, definitions, currentness, exact pins,
cancellation/drain, fallback and result behavior are unchanged. Native commit,
MOR, CDC, schema, historical scan, metadata client, lease protocol, original
ACL/RLS scripts and data cleanup are not changed. Periodic physical GC stays
deferred before store access. These are scoped conclusions, not an exhaustive
platform or hostile-metadata-administrator security sign-off.

```text
original planned file set -> original source/head proof -> exact pins
         -> original post-pin recheck -> payload/tail -> probe -> rows or MOR
                   |                                       |
                   +---- opt-in diagnostics only ----------+
                                      -> collected after SQL timer
```

## Reproduced cold-call association

Exact R12 logs were grouped against each query ID's warm median:

| Non-MOR group | Calls | Mean ms | Excess versus same-ID warm |
|---|---:|---:|---:|
| Typed index loads |34|123.336|4.057 s|
| Tail snapshot miss without index load |27|58.733|1.477 s|
| Warm/no-load |6420|4.058|0.282 s|

The61 cold calls explain95.16% of non-MOR excess by this definition and84.5%
versus same-ID clean medians. This is association, not proven recoverable time.
There were134 shard misses. All27 tail misses were within250ms of an observed
Native commit;22/34 index-load calls were farther away. Exact query CIDs were not
logged in R12. Index-only no-load calls were not mislabeled snapshot hits.

## Validation

Six-package all-target check passed. Final pre-measurement tests:11 decoded-cache
cases,1 diagnostic fallback parity unit, and4 pending-tail cases in each of
three modes (diag0/cache0, diag1/cache0, diag1/cache1):24 successful executions,
no ignored tests. Independent review found and closed two opt-in cache blockers:
weak ETags/reusable null versions cannot identify bytes; Weak-retained dynamic
store allocations must remain charged after client destruction. Writer/format
and the original decoder's field/CRC/error behavior remained unchanged.

Fresh profiling Python extension passed13 current-source Python cases:9 mocked
postcommit boundary cases and4 actual SDK mutation/NULL/close/pin-selection
cases. The controlled rerun used the verified jemalloc path; an earlier
functional invocation with an absent preload path was not used for measurement.

Experimental benchmark SHA256:
`e64f8ed49c55472b69ceb1ca5d49ddb61a1235209b2be34649af9e3b4235216d`.
Experimental extension SHA256:
`a66dc4cd2b344687241d1b50104c73943381dcd322243b6c5ee465b865356c28`.

## Pilot controls

Both cohorts used the same profiling executable,100k128-dimensional Vortex
rows,4buckets,L2,7bits,nlist=nprobe64,top10,seed42 and32 broad queries. The208
unchanged current-HEAD JVM/proto inputs and private POM hashes were rechecked.
Exact current-HEAD JVM bytecode was reused; both JNI Native resources were
resealed from fresh R13 profiling libraries and hash-verified. Actual native
CompactionCommit/Vortex output and listener STOP were checked independently for
each fixture before timing. No old Native fallback.

Query affinity0-7/MemoryMax12GiB, writer12-13/4GiB, worker8-11/8GiB, swap0,
Rayon4/2/4, jemalloc background thread and5000ms decay,128MiB cache and512MiB
vector configuration. No CPUQuota or cold-OS-cache claim. No own compiler or
listener overlapped timing. The exact preverified foreign idle Maven JVM was
not signalled. Writer and worker remained active through the clean control;
queues converged and all owned processes were reaped.

Each writer made109 real256-row native overwrites in120seconds (~232.53rows/s).
Values were exact-value/no-op updates for a full latest native f32 oracle, not a
changing-vector-distribution performance proof. All quality/FNV checks passed.
Automatic physical GC stayed disabled/deferred.

## Observer effect

Two interleaved1000-call pairs on the same immutable pending snapshot, decoded
cache off:

| Diagnostics | Calls | SQL QPS | P50 ms | P95 ms | Recall |
|---|---:|---:|---:|---:|---:|
|0|2000|257.550|3.863|4.097|0.9497|
|1|2000|258.396|3.842|4.105|0.9497|

Ratio1.0033 is within this small experiment's noise, not proof of zero observer
cost. Subsequent live diagnostics are attribution, not SLO certification. All
4000calls used the same tail path with no MOR/invalid/duplicate keys. A private
analysis script initially searched the old path map for new values; correcting
it to the documented `vector_diagnostics` map required no product/input change.

## Actual live attribution, decoded cache off

History6498calls:147.835SQLQPS; clean10912calls:253.200QPS. Warm history mean
4.099ms versus clean3.949ms. No query API errors.

| History class | Calls | SQL mean ms | Snapshot ms | Heads ms | Pin ms | Payload ms | Tail read ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Warm |6365|4.099|2.052|2.024|—|—|—|
| Tail snapshot miss |27|59.747|54.839|2.293|7.657|—|4.344|
| Typed index load |37|121.282|117.659|2.602|7.742|79.787|1.426|
| MOR |69|170.527|64.001|3.729|12.871|—|—|

Spans nest. About40.55ms of tail-miss snapshot time lies outside the measured
non-overlapping head/pin/reader spans. This includes descriptor resolution,
scalar proof queries and Native captures, not proof lookup alone. The actual
tail reader takes4.34ms; it does not explain the59.75ms cold call.

The69 MOR calls reject as47 pin-unusable after bounded retry,19
current-plan-moved and3 proof-mismatch. There were95 pin-conflict attempts in
those47queries. The underlying lease API's source versus CID conflicts are not
yet separated. All original guards remain.

## Decoded SEG2 prototype: rejected for adoption

The default-off prototype used metadata from the original single GET, exact
Weak-checked store identity, a64MiB retained-backing cap and4096bounded keys.
It returned independent buffers with birth0; each CID recomputed its own birth,
mutation state and validity masks. Workers/writers kept their cache flag off.

| Query decoded cache | History SQL QPS | History/clean | Cold payload mean ms | P99 ms |
|---|---:|---:|---:|---:|
|0|147.835|58.39%|79.787|139.095|
|1|146.134|57.10%|94.136|148.899|

One sequential pair does not establish universal regression or a confidence
bound. It did not demonstrate a gain and does not justify adoption. Payload time
includes mutation loading, GET/CRC/decode, merging and fresh-view assembly; no
internal cache-hit counters prove which mechanism caused the difference.

All three prototype files/tests, hashes, receipts and experimental binaries are
archived in the R13 evidence root. The production hook/module/test were removed;
`segment.rs` was restored to its exact R12 pre-prototype bytes, including prior
vector writer fixes, rather than reset to Git HEAD. Diagnostic changes remain.
Experimental R13 binaries retain the rejected code for reproduction and must not
be described as a current-source deployment after removal. Post-removal QA is
recorded separately.

## Next bounded candidate and rejected shortcuts

Task50: exact-CID proof batching. A cold four-bucket attempt currently issues four
sequential primary `source.lookup` statements, each with the same MATERIALIZED
security guard and full proof decoding. One guarded `lookup_many` can reduce
statements/checkouts/security evaluations without reducing the four payloads or
relaxing proof/head/source/UUID/files/pins/whole-retry/fallback. It needs scalar/
batch parity, missing/bad-protocol/malformed/unsafe-ACL/schema tests and a measured
A/B. The full40.55ms is not assumed recoverable. A proof-lookup timer and typed
pin-conflict categories are also needed.

Two shortcuts were not implemented:

- S's lease remains live after S+1, but the Native API does not independently
  compare ordered UUIDs and full descriptors. It cannot by itself justify
  removing the post-pin check. Existing primary historical partition/file APIs
  reuse Native file-op replay, but are independent statements and differ in
  bucket fields, not a complete historical RR VectorBatchMetadata proof.
- Flattening multiple buckets creates one PK merge lane without bucket identity.
  File-level V2 proof is not per-row historical hash ownership. Each tail reader
  already shares TaskContext/RuntimeEnv; `with_io_config` would reuse stale
  file-set OnceCells. Per-bucket Native readers remain unchanged.

Evidence roots:
`.git/vector-maintenance/round13-attribution-39cc53fc/`,
`.git/vector-maintenance/pilot-run-r13-diag0-20261120-29b01521/`,
`.git/vector-maintenance/pilot-run-r13-diag1-20261120-8d72fa29/`.
Full objective, long-term metadata/object bounds and automatic physical GC remain
unfinished.
