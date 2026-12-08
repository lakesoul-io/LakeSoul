# Vector upsert microbatch pilot with changed vectors

The microbatch policy remains opt-in. It coalesces pending vector work per table and partition, uses pending input rows, stored file bytes and queue age for admission, and preserves independent consolidation. The policy was evaluated with 71 successful functional test executions and all-target checks for six packages. The vector-only patch and its regressions are identified by source hashes in the pilot evidence.

## Workload

Each cohort used a fresh local Vortex fixture with 20,000 64-dimensional vectors, four buckets, full probing of 32 clusters per shard, seven-bit L2 quantization and top 10. The seeded trace made 48 Native write batches of 256 changed vectors each. The writer targeted an absolute 500 ms cadence. Each acknowledged revision supplied 24 SQL queries and its own exact top-10 oracle. Before and after the trace, a full Native scan checked the float32 bits and fingerprint. Two repeat pairs used OFF→ON and ON→OFF order.

The candidate used a 768-row threshold, 394,000 stored bytes and a 1,700 ms maximum eligibility delay after the first durable vector enqueue. Both arms used a one-second worker poll, four consolidation runs per publication, the same software artifacts and resource controls. Native compaction was performed against current source and verified from committed UUIDs and physical Vortex output. All listener scopes stopped before measurement. The workload ran with jemalloc, CPUs 0–7, 12 GiB `MemoryMax` and swap disabled. The separate worker used CPUs 8–11, 8 GiB `MemoryMax` and swap disabled.

```text
Native upsert → commit/source revision → plan against that revision
                                     ↘ vector queue → admission → catchup → consolidation
captured plan + Native read guard → collect → compare results with revision oracle
```

## First four cohorts

| Order | Policy | Collect QPS | P95 ms | P99 ms | Recall@10 | Coverage P95 ms | New CIDs | Write stop to idle ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | OFF | 192.72 | 25.56 | 75.13 | 0.9641 | 2,323 | 109 | 26,361 |
| 2 | ON | 209.78 | 19.73 | 61.09 | 0.9637 | 2,762 | 82 | 25,260 |
| 3 | ON | 206.81 | 23.28 | 63.76 | 0.9635 | 2,959 | 78 | 27,081 |
| 4 | OFF | 197.62 | 23.72 | 72.53 | 0.9637 | 2,334 | 109 | 27,327 |

Mean collect QPS rose 6.73% from 195.17 to 208.30. Both arms delivered about 48.6 wall QPS at the prescribed query rate and 522.8 rewritten rows/s. Native write means ranged from 6.02 to 6.78 ms. Every cohort processed 12,288 changed rows and 1,152 queries. The final Native fingerprint was `fnv1a-f32le:a8ec8a6efc1f6218`. The query result checks found zero errors, duplicate keys or invalid keys. These cohorts interleaved queries and Native writes in the same window and measured 0 ms of overlap between individual `collect` and Native write calls.

The candidate reduced total publications from 109 to an average of 80 and reduced catchup publications from 64 and 68 to 48 and 44. All builds stayed incremental. Retained vector objects grew by 4.50–4.52 MB with the policy OFF and 3.65–3.68 MB with it ON. Native storage grew by 3,688,456 bytes in each fixture. The worker used 1.95–2.00 CPU seconds OFF and 1.81–1.88 CPU seconds ON through final drain. Sampled worker cgroup memory peaked at 50.0–52.8 MiB. The process counters and cgroup samples are available in the result bundle.

Coverage measures the first observation at which all shard proofs have reached the write's acknowledged Native source version. Sampling averaged about 230 ms per observation. The increase in coverage P95 was 439 ms in the first pair and 625 ms in the reverse pair. Final coverage was reached within 751–998 ms of the last commit. Independent consolidation and queue drain continued for another 24.50–26.33 seconds. This is the next maintenance cost to address.

## Cohorts with overlapping writes and queries

The overlap replay schedules the last query of each eligible epoch near the next absolute Native write deadline, after releasing the planning lock. Monotonic timestamps recorded 47 concurrent query/write intervals and 156–193 ms of intersection per cohort. All four runs used the same overlap executable and workload. The Native source guard and per-revision reference results covered queries whose collection straddled a write.

| Order | Policy | Collect QPS | P95 ms | P99 ms | Recall@10 | Coverage P95 ms | New CIDs | Write stop to idle ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | OFF | 182.79 | 32.36 | 67.70 | 0.9642 | 2,344 | 110 | 26,412 |
| 2 | ON | 196.64 | 29.70 | 62.44 | 0.9641 | 2,946 | 78 | 27,108 |
| 3 | ON | 191.69 | 28.20 | 67.04 | 0.9641 | 3,250 | 77 | 27,180 |
| 4 | OFF | 179.52 | 32.26 | 65.56 | 0.9641 | 2,334 | 113 | 28,697 |

Mean collect QPS rose 7.18% from 181.16 to 194.17 across the overlapping cohorts. Both arms processed about 48.6 wall QPS and 522.7 rewritten rows/s. Average Native writer, flush and commit time ranged from 6.73 to 6.88 ms. The overall P99 improved in the first pair and increased by 1.48 ms in the reverse pair. All 9,216 queries across the eight cohorts passed their result checks. Each table passed the full Native bitwise check and used the same input and final fingerprint. Final source proofs and the idle queue were checked independently.

The overlap setting reduced publications from an average of 111.5 to 77.5. Vortex bytes grew by exactly 3,688,456 bytes in each fixture. Retained index growth was 4.52–4.64 MB OFF and 3.65–3.67 MB ON. The isolated worker used 1.99–2.09 CPU seconds OFF and 1.82–1.86 CPU seconds ON through drain. Its sampled memory peaks were 49.0–54.5 MiB. The sampled worker process made about 24.5–24.7 MB of bytes visible to read syscalls OFF and 27.7–28.2 MB ON. Its kernel-attributed storage writes were about 11.4–11.9 MB OFF and 7.8 MB ON. These counters incorporate cache and process activity across the worker's lifetime. Source coverage P95 increased by 602 and 916 ms in the two pairs.

## Decision and consolidation attribution

Retain microbatch admission as an explicit option for workloads that can accommodate the measured coverage delay. Keep it disabled by default. The experiment used the Native writer, flush and commit through the real primitive write API. The configured query and write rate and the short 20,000-row fixture bound the interpretation of the performance results.

Across all eight cohorts, the interval from final sampled source coverage to the idle queue lasted 24.50–27.47 seconds. Left-endpoint samples attributed about 94–96% of that interval to pending consolidation alone. The retained ledger shows 23–25 final-source, same-generation publications that reduced the segment count in each interval. Their median timestamp gaps were 1,055–1,057 ms, consistent with the one-second polling cadence. This supports prioritizing a bounded wake-up for ready consolidation debt when source coverage is current. This interval is sampled queue residency and includes scheduling. Worker CPU time records the resource cost separately.

## Short polling for consolidation debt

The explicit `--ready-consolidation-poll-ms 250` option shortens the sleep after a productive consolidation-only claim leaves pending consolidation at the same completed source version and index epoch. A worker can take up to three consecutive short polls before a regular wait. The table scope, single claim per pass, existing lease fences and compaction budgets apply throughout. The default retains the regular poll.

The fixed-debt pair started at source version 18 after 16 batches of changed vectors. Both sides performed 126 encoded rewrites and reduced the same 1,846 active segments to 259. They had identical codebook headers, segment shapes and Native fingerprints. The worker reached idle in **32.49 s with regular polling and 14.50 s with short polling**, a 55.4% reduction. Sampled worker CPU time was 0.395 and 0.387 seconds. All Native Vortex files passed before/after byte checks and the final full logical float32 scan passed.

Both arms in the live comparison used microbatch admission and the overlapping query schedule. Every cohort executed 48 Native writes, 1,152 queries and 127 encoded rewrites. Each recorded 47 queries overlapping Native writes, and all final Native bitwise and source-proof checks passed.

| Order | Poll policy | Collect QPS | P95 ms | P99 ms | Recall@10 | Coverage P95 ms | Write stop to idle s |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Regular | 198.09 | 28.51 | 61.94 | 0.9638 | 2,948 | 27.07 |
| 2 | Short | 194.56 | 27.42 | 61.87 | 0.9641 | 2,968 | 13.59 |
| 3 | Short | 195.77 | 26.61 | 63.51 | 0.9641 | 2,502 | 14.11 |
| 4 | Regular | 194.27 | 26.34 | 61.75 | 0.9645 | 2,879 | 28.88 |

Mean drain time fell from 27.98 s to 13.85 s, a 50.5% reduction. Both arms averaged 78.5 publications, approximately 48.64 wall QPS and 522.7 Native input rows per second. Mean collect QPS was 196.18 and 195.17, respectively. Query P95, P99 and coverage P95 varied between repeats. Worker CPU consumption through final drain was 1.83–1.89 seconds with regular polling and 1.82–2.02 seconds with short polling. Sampled memory peaks were 47.7–51.8 MiB. Short polling remains an opt-in drain improvement. Its 250 ms setting applies to the sleep between worker passes. More frequent passes also run the existing metadata preflight, so the two-table fixture provides a limited estimate of catalog load at fleet scale.

## Extended replay and cost reporting

Four matched runs processed 128 batches of 256 changed vectors. Both policies kept short consolidation polling enabled and used the same profiling executables. Each run executed 1,024 queries against the acknowledged revision of its write epoch. Actual Native ingest stayed between 514.89 and 514.93 rows/s and at least 127 queries overlapped Native writes in every run. Source coverage and the final empty queue were verified independently. Every cohort passed the same final Native float32 fingerprint check.

| Order | Microbatch | Collect QPS | P95/P99 ms | Recall@10 | Coverage P95 ms | New CIDs | Write stop to idle s |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | OFF | 55.37 | 111.03 / 171.61 | 0.9628 | 2,384 | 242 | 12.89 |
| 2 | ON | 54.22 | 107.21 / 170.29 | 0.9632 | 2,548 | 195 | 14.34 |
| 3 | ON | 54.16 | 110.51 / 162.77 | 0.9626 | 2,887 | 189 | 14.04 |
| 4 | OFF | 54.32 | 116.66 / 161.13 | 0.9629 | 2,400 | 240 | 12.74 |

Mean collect throughput was 54.84 QPS OFF and 54.19 ON. Offered query rates were about 16 wall QPS in both settings. Microbatch reduced mean publications from 241 to 192 and confirmed consolidation input from 8.84 to 7.54 MB. Mean accumulated catchup service time fell from 7.75 to 6.16 s per trace. Consolidation service time averaged 3.74 and 3.64 s respectively. The Native writer spent 0.89–0.94 s per trace on writer, flush and commit calls. The service counters include only calls represented in completed worker reports. Encoded work comes from checked segment inputs and outputs of confirmed replacement publications. Native physical growth was 9,859,240 bytes in every fixture. Retained index growth fell from about 12.0 to 10.5 MB. Sampled worker cgroup memory peaks ranged from 98 to 107 MiB.

Every run ended at 516 active files. Revision 64 first exceeded the estimator's 256-file guard. The ON cohorts reduced publications up to that guard from 113–116 to 64–68. Above the guard the respective ranges were 124–129 and 125–127. A whole-table source capture precedes this guard. The observed largest retained cut remained below 650 descriptors, 0.9 MB of cut metadata and 36 KB of source proof. These traces exercised mutation checkpoints and never exceeded 32 mutation records per retained cut. Full catalog head limits therefore remain a separate load case.

The original 16-query extended replay caught up missed writer deadlines by starting the next write immediately after the old plans were ready. This created a feedback cycle once query collection overran. Its enabled runs collected about 52 QPS at 447 rows/s and its controls collected about 95 QPS at 516 rows/s. A separate diagnostic reproduction attributed 713 of 725 MOR fallback calls to a moved source plan, nine to unusable pins and three to source-proof mismatch. With the minimum inter-write interval enforced, both settings could still fall behind at 16 queries per epoch. These 16-query results describe overload of the replay and do not establish performance at matched ingest. The eight-query table uses the corrected executable and achieved comparable actual rates.

Keep microbatch opt-in for reducing publication and retained index cost. In the extended controlled run it increased coverage P95 by 164–487 ms and drain time by about 1.4 s. The short polling option separately accelerates ready consolidation debt. The cost report and its rows, encoded bytes and unchanged source checks passed 32 targeted regression executions. The fixed 20,000-row debt fixture had at most 11 rows in any oldest pair of delta segments.

## Shared budgets for uneven consolidation runs

The explicit `--aggregate-run-budget` option allows compatible runs to use the same aggregate row and byte caps with uneven shares. The selector reserves the oldest admissible two-segment prefix before filling younger slots. It uses the packed choice when it admits more runs and retires at least as many descriptors as equal-share selection. Existing per-claim work limits and exact-cut publication checks also apply to the packed choice.

Two opposite-order pairs used 65,536 Native vectors, four clusters and two 16,384-row variable-value upserts. The four oldest delta pairs had 2,893, 10,533, 11,442 and 7,900 rows. Their sum exactly matched the 32,768-row claim budget. All fixtures completed the same four runs, reading 3,446,184 encoded bytes and publishing 3,443,092 encoded bytes. Native logical float32 values and physical file hashes passed verification. The skewed integration regression also checked bitwise search scores for all returned keys and unchanged source proof.

| Order | Run budgets | Publications | Fixed drain wall s |
|---|---|---:|---:|
| 1 | Equal shares | 2 | 1.181 |
| 2 | Shared aggregate | 1 | 0.159 |
| 3 | Shared aggregate | 1 | 0.161 |
| 4 | Equal shares | 2 | 1.183 |

Mean wall time fell from 1.182 s to 0.160 s. The difference includes one fewer regular one-second poll. Both settings used the same profiling executable and finished the same encoded work. Worker CPU measurements ranged from 0.055 to 0.068 seconds and sampled worker memory ranged from 19.3 to 20.4 MiB. The final aggregate build passed 30 test executions and all-target checks for six packages. [Aggregate-budget comparison](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/aggregate-budget-comparison.json>)

Two live repeat pairs used the same shape, eight 16,384-row changing upserts and eight queries per write epoch. Every run used the same profiling binaries, averaged 9,341–9,344 Native rows/s, executed 64 queries with seven collect/write overlaps and verified the complete final Native values. Coverage P95 stayed between 1,288 and 1,301 ms.

| Order | Run budgets | Collect QPS | P95/P99 ms | Recall@10 | New CIDs | Write stop to idle s |
|---|---|---:|---:|---:|---:|---:|
| 1 | Equal shares | 17.84 | 92.54 / 145.31 | 0.9922 | 24 | 6.305 |
| 2 | Shared aggregate | 18.23 | 89.32 / 128.06 | 0.9938 | 21 | 4.228 |
| 3 | Shared aggregate | 18.19 | 90.04 / 141.53 | 0.9922 | 21 | 4.231 |
| 4 | Equal shares | 17.67 | 92.30 / 145.40 | 0.9922 | 24 | 6.298 |

Mean drain time fell 32.9%, with 20 confirmed runs under equal shares and 23 under shared budgets. Encoded consolidation input rose from 34.64 MB to 37.14 MB. Published consolidation output rose from 27.73 MB to 30.22 MB, and retained index growth rose from 43.22 MB to 45.71 MB. Sampled source freshness and short-window query quality remained comparable, with roughly 50–52 of the 64 queries per run using MOR. This option remains disabled by default. Its measured drain benefit comes with additional encoded work in the live fixture. [Live aggregate-budget comparison](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/aggregate-live-comparison.json>)

## Follow-up beyond the 256-file guard

The [bounded suffix follow-up](<rust/lakesoul-datafusion/benches/vector_upsert_bounded_suffix_20261121.md>) compares the old and partition-local estimators with the same microbatch policy. It reports both the lower publication rate beyond the guard and the added estimation and coverage costs.

## Query-process prewarming feasibility

In the diagnostic replay, 51 verified calls started 145 eager shard initializers. Mean collect time for those calls was 76.28 ms, including 21.00 ms of eager segment read and assembly and 2.84 ms of mutation loading. The other 1,272 verified calls started no initializer and averaged 5.15 ms. The cohort contains mixed index-only and tail calls. These stage timings are an attribution and the query groups have different costs.

The current eager cache loads an exact-CID `Arc` containing segment data and a mutation mask. A lazy handle prepares the selector, and selected cluster payloads are fetched at probe time. Proactive admission requires proof that previously read bytes identify the exact immutable object and a reservation that covers fetch, decode and live Arcs after cache eviction. The catalog carries segment descriptors and the reader checks an embedded CRC. The cache weights cover resident entries. This review leaves production prewarming gated on stronger identity and lifetime-based resource accounting. Physical object collection remains deferred pending an irreversible vector-owned retirement fence.

[Initial cohort measurements](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/initial-pair-details.json>) · [Overlapping cohort measurements](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/overlap-comparison.json>) · [Consolidation attribution](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/post-coverage-consolidation.json>) · [Fixed drain](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/ready-poll-fixed-comparison.json>) · [Live drain](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/ready-poll-live-comparison.json>) · [Paced 128-write comparison](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/paced8-comparison.json>) · [Replay diagnostic](</home/zhibin/LakeSoul/.git/vector-maintenance/round21-changed-replay-4f2d21f9/long-diag-summary.json>)
