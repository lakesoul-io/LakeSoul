# Vector upsert R12: native boundary remediation and runtime evidence

Date: 2026-11-20 (Asia/Shanghai). Baseline and current HEAD:
`aebeaba247516ae1f946aaa4e4f443aed985926b`, branch `refine_upsert`.
All work remains uncommitted; no push occurred. The user-requested fetch/rebase
preserved all seven main commits and the original uncommitted overlay.

## Verdict

The whole objective is **not complete**. Fixed-snapshot pending-tail performance
is at clean-baseline level. The current-source writer/query/worker run completed
without query errors and converged, but sustained SQL throughput was only58.49%
of its matched clean control. Automatic periodic physical vector GC is explicitly
deferred because its prefix/object-I/O lock window can indirectly retain native
locks in waiting readers/publishers. No native lease or transaction protocol was
changed to bypass this constraint. Long-term metadata and object growth remain
unbounded by the current evidence.

The boundary audit found real cross-feature effects; the earlier broad claim
that unchanged native core files meant complete isolation was insufficient.
This round prioritized vector-owned containment and counterexample regressions.

## Boundary changes and limits

- A fourth vector-only migration, V4000005, protects `index_source_snapshot` and
  `maintenance_queue`. Reads follow the native `table_info` visibility; tenant
  write policies are absent. Relations and the vector fencing sequence must be
  owned by the native metadata owner. Schema/temporary shadows are rejected.
  Initial upgrade retains proof bodies/IDs but marks them incomplete, resets
  eligible vector queue work, and aborts rather than discard non-vector work.
  Reapplying an already-protected schema preserves trusted work.
- Native shared index ledger, lease and drop permissions are not changed. New
  verified reads/publication and GC admission reject unsafe writer/owner/ACL
  contexts (PUBLIC, table/column grants, inherited writers and
  `pg_write_all_data`). Such deployments use native fallback or defer. Current
  ACLs cannot attest past immutability; a trusted rebuild is required after an
  unsafe period. This is not cryptographic attestation of the old shared ledger.
- S3 bucket conflicts are rejected against the table URI before a store can be
  opened. Local authority checks remain conservative. Automatic periodic GC
  returns `shards_deferred` and `deferred_native_lock_protocol` without opening
  an object store, starting a cleanup transaction, or listing/deleting objects.
  Existing generic/Text/manual GC paths retain their contracts. A new low-level
  proof-backed API is for explicitly coordinated callers; it is disconnected
  from automatic worker deletion and is not a native-liveness guarantee.
- Python pin selection and runtime choice use IO's canonical vector request
  parser and precedence. Empty/malformed/incomplete vector lists do not create
  unused vector pins or redirect Text-only readers. IO reuses the original
  parsed request list and performs no hook-specific Text parsing. Valid checked
  vector streams retain persistent-runtime early-close cleanup.
- `vector_index_maintenance` is vector-owned. SQL alias handling no longer
  persists the shared generic option just because vector policy is present.
  Vector deferral leaves Text inline; existing generic whole-index deferral and
  Text/manual errors retain their behavior. Optional vector errors are warnings
  after native DATA commit, and Python returns the original WriteResult if the
  remaining hooks succeed. Native commit errors remain errors.

The native DATA publication body, transaction coordinator, MOR/CDC and ordinary
snapshot routes, metadata client, index-read-lease protocol, integrations and
native ACL/RLS scripts remain at fetched main in the reviewed scope. The native
schema is the exact main prefix plus four vector-derived migrations. This is a
scoped source and regression conclusion, not a global safety sign-off for every
platform/combination or malicious metadata administrator.

```text
Native commit (unchanged) -> optional vector hook -> owned proofs/queue/index
                                      |                 |
                                      |                 +-> unsafe trust: fallback/defer
                                      +-> vector error: warning, no native rollback

Periodic physical GC -> validate authority -> deferred before object-store I/O
                                               (native lock protocol unchanged)
```

## Functional validation

On a newly-created disposable database, all final Rust checks passed:

- Five-package all-target check: metadata, IO, DataFusion, ES gateway and Python
  with ci-unify.
-71 successful Rust test executions, including subset/full-suite repeats. This
  is not a count of71 distinct functions. Coverage includes real PostgreSQL
  role/schema isolation and migration idempotence, bounded head parity,
  checked-reader lifetime/selection, bucket and native-lock counterexamples,
  pool-size-one periodic deferral, mixed Text/vector behavior, CDC, pending-tail,
  exact pins, consolidation and queue/source invariants. No final ignored tests.
- Fresh current-main profiling extension SHA256
  `1c2d0bef3b4d9a48b8504884c42ab073831fa153d9d440c32753b2e564cc847d`.
  Python source was copied from current HEAD+WIP into a private Python3.11
  environment; no old wheel was used.
- Nine Python postcommit fault-injection cases passed. Native writer/commit
  calls are mocked in these cases; they prove error boundaries and ordering,
  not native persistence by themselves.
- Four actual SDK cases passed: changing PK/vector updates and manual builds,
  NULL supersession, runtime churn/drain/partial/unpolled close with actual
  lease-row deletion within4seconds, and selected-vector versus Text-only
  request behavior. Native data/file/hash checks remain strict.

An initial pool-one integration attempt failed in fixture setup through the
unchanged native `commit_data_files` convenience helper, before GC admission.
The periodic fixture now seeds only the required generic vector metadata; its
pool-one deferral test passes. Proof-producing setup runs under normal native
pool settings. Native implementation was not changed to make the fixture pass.

## Artifact and pilot controls

Current benchmark SHA256:
`f2e7837d29823a2e8922d3d89747424847b061c5879ac4b3b20973b99b02b3c5`.
Worker SHA256:
`08121881cd69519c4c4f9e9077265796b2a6a569a9355e400659f8bbfd16f66a`.

Both C FFIs, Python extension, benchmark and worker were built together with
Cargo `profiling`, AVX2 and `--no-rosegment`; line tables were checked. The build
info's inherited `release` label does not change the recorded profiling argv.

The private JVM snapshot contained208 actual current-main source/proto files,
1,778,677 bytes, each checked against its HEAD blob. Only private POM copies were
adapted. Their original HEAD POM bytes were verified identical to the earlier
proven private adaptation. Three JARs were compiled freshly and injected with
current profiling FFIs; no old LakeSoul JAR/native fallback or raw-GiB copies.
The original integrations and real `rust/target/release` stayed untouched.

Fresh isolated DB: `ls_vector_pilot_r12_80708e86`, namespace `default`. Two
100,000-row128-dimensional float32 Vortex tables, four buckets, L2,7bits,
nlist=nprobe=64, top-k10,seed42,32 broad queries. Actual native CompactionCommit
UUIDs, Vortex magic/sizes and listener STOP were checked before all query timing.
Source rows and all experimental data were retained.

Each query process used CPU affinity0-7, MemoryMax12GiB, swap0, Rayon4,
128MiB cache,512MiB vector configuration, jemalloc background thread with
5000ms dirty/muzzy decay. Writer:12-13/4GiB/Rayon2; worker:8-11/8GiB/Rayon4.
CPUQuota enforcement is not claimed. No own compiler or compactor overlapped
query timers. One exact foreign70-day idle Maven JVM was not signalled; its
cumulative CPU delta was8clock ticks across the controller.

OS cache was not flushed. Process-first vector queries follow metadata/native
oracle preflight, so they are not called cold-OS measurements. SQL timers exclude
oracle, metrics walks and JSON. Live wall QPS includes benchmark diagnostics.

## Fixed-snapshot A/B

One genuine256-row exact-value native upsert advanced history DATA while the
index stayed at its proven base. Both tables retained the same exact native f32
values and full FNV `0796cf6ebc884d7e`. Three interleaved process pairs plus clean
controls each ran1,000 steady calls, same executable and ANN parameters.

| Cohort | Calls | SQL QPS | P50 ms | P95 ms | P99 ms | Recall@10 |
|---|---:|---:|---:|---:|---:|---:|
| Pending keyed |3000|220.069|4.549|5.060|5.738|0.9497|
| Pending prepared |3000|257.796|3.848|4.175|4.767|0.9497|
| Clean |3000|259.614|3.844|4.013|4.464|0.9497|

Prepared/keyed QPS ratio1.1714; prepared/clean0.9930; P95/clean1.0404.
All9,000 calls succeeded, no MOR/unknown/duplicate/invalid keys. Executed
counters show four prepared shards per prepared call and warm snapshot reuse.

The lower absolute QPS versus pre-audit R11 is not hidden: current trust checks
are enabled for both sides. Do not remove those checks to improve a number.
This static comparison is not the sustained-write result below.

## Real writer/query/independent-worker overlap

The controller completed in191.604seconds with no cleanup errors. History
queries ran45.130s; clean control45.004s. Observed three-process overlap was
44.323s and45.003s respectively. Both phases had the same background writer and
worker. Writer exited naturally, all native FNV checks completed, and worker was
stopped gracefully only after queue/source-proof convergence.

The writer performed109 genuine256-row native overwrites in120.001s:
232.53rows/s,27,904 unique touched PKs and436 new Vortex files. It did not call
index refresh. Exact-value/no-op logical values keep the oracle identical across
concurrent snapshots. This exercises metadata/index churn but is not a
changing-vector-distribution live benchmark. Changed values/NULLs are separate
SDK/correctness evidence.

| Live cohort | Calls | SQL QPS | Wall QPS | P50 ms | P95 ms | P99 ms | Recall@10 |
|---|---:|---:|---:|---:|---:|---:|---:|
| History + upserts |6551|148.548|145.159|4.019|4.681|138.592|0.95054|
| Clean under same background load |11003|253.977|244.491|3.899|4.251|4.702|0.94999|

SQL QPS ratio0.5849; wall ratio0.5937; P95 ratio1.1010. Thus sustained throughput
is **not at the intended near-clean level**. All calls succeeded with correct
row counts and no duplicate/invalid keys. The earlier pin-conflict API failure
did not recur; unsupported snapshots conservatively used native MOR.

History classification:4,542tail,1,939index-only,70MOR,0unknown. The1.0685% MOR
calls averaged175.278ms and consumed12.269s of44.100s SQL time. They drive the
P99. Removing them statistically still leaves only203.608QPS (80.17% of clean),
so fallback is not the only remaining cost; cold shard/snapshot transitions and
metadata planning need further measurement. Index misses increased by134.
It would be incorrect to attribute the entire gap to MOR or to weaken snapshot
proofs/pins to suppress these observations.

Worker:284 delta publications,505 bounded consolidation runs,0failed work items,
14deferred catchups. After natural writer stop it converged to current source,
epoch and no requested actions within the controller's untimed drain budget.
This is bounded finite progress, not a queue-stability proof at every write rate.

Query FD peak18 on both sides. Sampled history RSS475,836KiB versus328,784KiB;
query cgroup peak500,785,152 versus337,743,872 bytes. No long-run leak bound is
claimed from two45s windows.

Final history:14,407 vector objects/47,376,140bytes; clean256/16,352,544bytes.
History retained452 native Vortex files, clean12, no Parquet. Automatic physical
GC did not reclaim anything, so neither object count nor metadata-history growth
has a demonstrated long-term bound. Original data cleanup was not invoked.

## Next work before completion

1. Reduce vector-only cold snapshot/shard transition cost and investigate safe
   snapshot-matching index selection to avoid unnecessary native MOR fallback.
   Preserve the original planned snapshot, native lease protocol and complete
   row-visibility/source proof. No nprobe/recall/TTL gaming.
2. Design/prove vector-owned physical retirement that cannot make native-lock
   holders wait through object I/O. Current periodic deferral must remain until
   that isolation is demonstrated. Existing manual GC is not a substitute for
   claiming automatic safe reclamation.
3. Repeat a longer matched run with changing-value live oracle support, storage
   and metadata-growth measurements, and broader client/runtime coverage.

Raw evidence is under
`.git/vector-maintenance/round12-boundary-a9184722/` (source snapshots,71Rust+
13Python results, artifact SHA receipts) and
`.git/vector-maintenance/pilot-run-r12-20261120-80708e86/` (fresh native receipts,
static A/B, live per-call logs, resource/overlap/drain/cleanup and comparisons).
Rebuildable caches were removed only after recording results and preserving
runnable binaries by hardlink; old R11b binaries were gzip+SHA verified first.
No original data or withdrawn native experiments were restored or deleted.
