# Bounded vector microbatch suffix estimates

This option changes only the optional vector worker's scheduling estimates. Start a worker with `--bounded-consolidation --microbatch --microbatch-bounded-suffix` to select it. With the last flag absent, microbatching uses the previous estimator. Without `--microbatch`, the worker does neither estimate.

## Behavior and resource limits

The new estimator recognizes a local Vortex table with one indexed vector column and at most 16 configured buckets. It checks each current index head against the expected schema and persisted index layout. A primary read-only transaction compares the candidate's table definition, partition version and index epoch with current metadata. It then replays the bounded base file operations and checks each bucket's ordered active file paths against its exact V2 source proof. The current ordered UUID list must extend the base; the intervening Native versions and resulting suffix must be additive. The statement returns only suffix descriptors, not the replayed base. The head and proof reads are separately bounded and still transfer some base metadata.

```text
vector candidate -> validated shard heads -> read-only partition proof
                 -> bounded append descriptors -> optional Vortex footers
                 -> advisory row and byte counts -> existing vector claim
```

The replay caps are 1,024 Native commit UUIDs, 32 intervening versions, 4,096 raw file operations, and 32 returned files / 128 KiB. PostgreSQL statements in the suffix-proof transaction use a 300 ms statement timeout; the optional estimator still has a one-second application deadline for the pass. The existing bounded Vortex footer reader counts physical rows, including repeated keys and explicit NULLs. Partial columns, ambiguous paths, unsupported storage or layouts, missing history, stale guards, and limit failures leave the estimates unknown; threshold-based microbatch execution remains immediately eligible. Time-only admission keeps its original behavior. The actual builder still takes its own source snapshot and performs the existing MOR, pinning, and publication checks.

## Correctness

The real Vortex regression built a verified base of 255 files, then appended 2 files with repeated keys and an explicit NULL. At 256 files the estimators agreed. At 257 files the old estimate was unknown and the new estimate was 4 physical rows plus exactly the sum of 2 file sizes. The actual vector worker published a delta and preserved the Native snapshot and logical row values. Another regression rewrote a historical path under an unchanged UUID in an owned test fixture; the suffix proof correctly rejected it. The suite also exercised stale source versions, missing vector columns and CLI default-off behavior.

44 targeted tests and six-package all-target compilation checks passed. The prior revision's Native implementation and permissions/schema files were unchanged.

## Matched replay

Both arms used the same profiling worker and benchmark binary, with microbatching and short consolidation polling enabled. The only policy difference was the suffix flag. Each arm used a fresh fixture with 20,000 vectors of 64 dimensions, 4 buckets, 32 clusters per bucket, 7-bit encoding, `topK=10` and `nprobe=32`. Native input was 128 batches of 256 changed vectors with about 515 actual rows/s. Each cohort collected 1,024 queries against their own exact revision-specific oracle, with at least 127 observed write/collect overlaps. The 256-file guard was first exceeded at write 64; all cohorts ended with 516 active files. Each fixture had verified Native compaction and Vortex output before measurement; its listener was stopped before timing. All four final Native float32 checks passed, the indexes covered the final source and the worker drained to idle.

| Order | Suffix | Collect QPS | P95 / P99 (ms) | Recall@10 | Coverage P95 (ms) | Publications | After 256 files |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | OFF | 54.65 | 110.04 / 158.25 | 0.96309 | 2580 | 198 | 130 |
| 2 | ON | 59.03 | 101.37 / 149.91 | 0.96279 | 2995 | 167 | 105 |
| 3 | ON | 57.72 | 106.39 / 147.89 | 0.96309 | 3025 | 167 | 98 |
| 4 | OFF | 54.36 | 111.15 / 162.75 | 0.96338 | 2886 | 186 | 127 |

The mean collect QPS was 54.50 OFF and 58.38 ON (+7.1%). Collect QPS is calls divided by total collect time; the paced workload delivered about 16 queries/s over wall time in both arms. Mean publications above the guard fell from 128.5 to 101.5 (-21.0%), and total publications fell from 192 to 167. Coverage P95 increased by 415 ms and 139 ms in the two respective pairs, with sampled source lag P95 rising from 5 to 6 versions. Mean stop-write-to-idle time was 14.25 s OFF and 13.18 s ON.

| Cost per cohort | OFF mean or range | ON mean or range |
|---|---:|---:|
| Catchup service time | 6.11 s | 4.56 s |
| Estimator wall time | 1.83 s | 2.84 s |
| Consolidation service time | 3.65 s | 3.33 s |
| Confirmed consolidation input / output | 7.53 / 2.95 MB | 6.71 / 2.87 MB |
| Native writer/flush/commit service time | 0.88-0.92 s | 0.86-0.93 s |
| Retained index bytes added | 10.39 MB | 9.36 MB |
| Native bytes added | 9,859,240 bytes | 9,859,240 bytes |
| Worker sampled cgroup peak | 101.7-113.7 MiB | 85.4-91.1 MiB |
| Workload sampled cgroup peak | 582.6-583.9 MiB | 563.3-579.8 MiB |
| Worker `rchar` / charged `write_bytes` | 70.6-71.7 / 21.7-22.5 MB | 73.1-73.8 / 18.3 MB |

Estimator and catchup service totals exclude waiting between passes. Linux process I/O and scope memory samples are not measurements of remote object-store traffic or database server memory. Only two short opposite-order pairs were run on this workload. The improved collect performance and reduced maintenance work support retaining this opt-in; the coverage tradeoff and PostgreSQL replay work rule out default activation. Multi-partition, larger metadata, and sustained skewed workloads still need calibration. Query prewarming, all query verification guards, and physical vector GC remain unchanged.

[Comparison and resource receipts](/home/zhibin/LakeSoul/.git/vector-maintenance/round22-bounded-suffix-ZASdvK3n/comparison.json) · [Profiling artifact hashes](/home/zhibin/LakeSoul/.git/vector-maintenance/round22-bounded-suffix-ZASdvK3n/profiling-artifacts.json) · [Regression results](/home/zhibin/LakeSoul/.git/vector-maintenance/round22-bounded-suffix-ZASdvK3n/df-tests.log)

## Follow-up: range partition isolation and PostgreSQL replay cost

A real, three-range-partition Vortex test left one explicit-NULL update pending in the small partition and accumulated 256 changing upserts in its sibling. At 260 active files in the table, the old estimator returned unknown for both; the suffix estimator still returned the small partition's exact one row and file size. The first worker claimed the hot sibling's unknown estimate and published its delta while the small partition waited without a lease. After advancing only the fixture's vector enqueue timestamp past the eligibility deadline, a second worker identity published the small partition even though the hot partition still had consolidation debt. The third partition's head and the whole Native snapshot were unchanged. The test also checks that publishing a new head invalidates its predecessor as a suffix witness. This validates the tested order, not a global fairness or completion-time SLO.

A separate test verified 32 versions/32 files remain eligible for microbatch waiting, while 33 trigger immediate ordinary catchup without losing the pending watermark. The suite also rejected a nonappend history entry with unchanged UUIDs and file paths. **64 targeted test executions and six-package all-target checks passed.** No production estimator or queue changes were made in this follow-up.

For the SQL diagnostic, a fresh compacted four-bucket Vortex fixture used the verified profiling artifacts. Only Native workload setup and verified vector catchup advanced the cut; writers and compactor were stopped during each read-only sample. Each cut held an exact current vector head set and eight real append files from two changing upserts. The prepared production SELECT returned descriptor paths, sizes and columns in exact order both before and after nine samples. Each sample used a newly prepared statement in the same primary read-only repeatable-read transaction, with a 300 ms statement timeout. PostgreSQL 14.5 used 4 MiB `work_mem`. The table below is SQL execution only; each median excludes the first sample. It does not measure round trips, application/proof reads, Vortex footer reads, queue work or end-to-end QPS.

| Indexed base files | Current UUIDs | Returned files / JSON bytes | Median SQL time (ms) | Shared buffer hits |
|---:|---:|---:|---:|---:|
| 4 | 3 | 8 / 1,815 | 1.24 | 52 |
| 516 | 131 | 8 / 1,815 | 25.73 | 488 |
| 2,052 | 515 | 8 / 1,814 | 109.19 | 2,221 |

No reads or temp-block spills were reported in the sampled plans. Buffer hits are PostgreSQL block accesses, not process memory or storage traffic. The table is a target-partition scaling diagnostic, not a fleet or many-sibling PostgreSQL load comparison. Small output does not make server work proportional to the tail. The largest cut replayed 2,060 file operations and made 515 indexed Native commit lookups. A separate timing-enabled plan implicated sorting/grouping the old path keys and raw-path replay.

Two read-only counterfactuals used the same largest cut, six interleaved samples per arm and identical ordered tail results. Replacing basename/path syntax expressions did not help (109.18 → 111.82 ms). Restricting only path-key equality/grouping and the raw replay window to bytewise `COLLATE "C"` reduced the median from **110.19 to 45.16 ms** on this `en_US.utf8` PostgreSQL instance (−59.0%, same 2,221 buffer hits). This was a SQL-only diagnostic. The integrated trial below did not meet the freshness criterion. Do not raise existing limits or prioritize claims using these measurements alone.

[SQL plans and bounded-cut results](</home/zhibin/LakeSoul/.git/vector-maintenance/round23-partition-isolation-BFvUQHLY/suffix-sql-comparison.json>) · [Byte-key diagnostic](</home/zhibin/LakeSoul/.git/vector-maintenance/round23-partition-isolation-BFvUQHLY/byte-identity-sensitivity.json>) · [Follow-up tests](</home/zhibin/LakeSoul/.git/vector-maintenance/round23-partition-isolation-BFvUQHLY/df-tests.log>)

## Follow-up: bytewise path-key trial (withdrawn)

The trial changed only equality, grouping and window partitioning for file identities in the bounded suffix estimator. The original query was byte-identical after removing six marker comments; the alternate was byte-identical to the earlier diagnostic. Regex, numeric file order, exact proof/CID checks and all caps remained unchanged. Both modes agreed with Native replay on the tested Unicode path spellings, duplicate/alias/collision rejection, historical delete/re-add, reuse of a historically deleted path, and a known-empty suffix. The `en_US.utf8` and `C` UTF-8 PostgreSQL 14.5 fixtures, CLI and focused metadata units yielded 29 passing test executions, plus six-package all-target checks. Those tests describe the archived candidate.

Both replay arms used the same worker binary and the same microbatch and bounded-suffix settings. Only bytewise path comparison differed. Each fresh Vortex fixture started at eight active files after verified compaction; the listener stopped before timing. Each run performed 160 actual batches of 256 changed vectors at approximately 257.33 rows/s, with 320 queries (topK=10, nprobe=8) against revision-specific oracles. There were 159 collect/write overlaps in each run. The final Native snapshots passed the float32 check, grew by the same 14,564,088 bytes and reached 1,288 active files. Each cohort recorded 10–12 source versions at which all eight bucket proofs were published and covered more than 1,024 files. This was not a large *starting* index or a multi-partition throughput pilot.

| Order | Bytewise keys | Estimate service sum (s) | Collect QPS | Collect P95 / P99 (ms) | Recall@10 | Sampled coverage P95 / P99 (ms) |
|---|---|---:|---:|---:|---:|---:|
| 1 | OFF | 12.003 | 7.085 | 355.27 / 504.96 | 97.688% | 3,029 / 4,488 |
| 2 | ON | 8.796 | 6.859 | 369.22 / 500.78 | 97.688% | 3,175 / 4,900 |
| 3 | ON | 8.801 | 7.127 | 360.73 / 478.21 | 97.438% | 3,180 / 5,937 |
| 4 | OFF | 11.387 | 6.970 | 359.08 / 501.81 | 97.656% | 3,047 / 4,764 |

The mean reported estimator time fell from 11.70 to 8.80 s (−24.8%) with similar known estimates (122–128 OFF, 128–129 ON). Wall query rate stayed near 2 QPS at the offered cadence. Neither collect QPS nor drain showed a repeatable improvement; drain was 6.128 → 5.233 s and 5.214 → 5.970 s. Coverage P95 increased by 146 and 133 ms; P99 increased by 412 and 1,173 ms. The attribution cannot isolate scheduler phase effects from ordinary run variability; it does not establish a production freshness SLO.

| Per-cohort cost | OFF | ON |
|---|---:|---:|
| Native writer/flush/commit service time | 2.32–2.53 s | 2.79–3.14 s |
| Mean catchup service time | 22.50 s | 22.35 s |
| Mean confirmed consolidation input / output | 8.91 / 3.04 MB | 8.91 / 3.05 MB |
| Mean vector publications | 559 | 552.5 |
| Retained vector bytes added | 10.28–10.29 MB | 10.32–10.39 MB |
| Worker sampled cgroup peak | 95.6–141.3 MiB | 90.5–95.2 MiB |
| Worker `rchar` / charged `write_bytes` | 106.9–107.7 / 20.5–20.6 MB | 108.4–109.0 / 20.5–20.6 MB |

Per bucket, 53–57 distinct mutation heads and one checkpoint were observed. Ledger publications include consolidation and must not be counted as mutation cycles. Server work, cache effects and process I/O differ from physical object-store traffic. The decision was **withdraw the bytewise worker option**: estimator savings alone did not offset the replicated coverage-tail increase. Verified hashes restore the earlier production suffix and range-partition QA sources exactly. The ordinary bounded-suffix and other existing options are unchanged and default off. Native features, query verification and physical vector GC remain unchanged.

[Paired replay and resources](</home/zhibin/LakeSoul/.git/vector-maintenance/round24-bytewise-suffix-8Ro91o2l/comparison.json>) · [Two-locale integration tests](</home/zhibin/LakeSoul/.git/vector-maintenance/round24-bytewise-suffix-8Ro91o2l/tests-locale.log>) · [Archived candidate and test sources](</home/zhibin/LakeSoul/.git/vector-maintenance/round24-bytewise-suffix-8Ro91o2l/tested-candidate-source.tar.gz>)
