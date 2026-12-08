# Full-probe vector consolidation and live eligibility thresholds

This follow-up reused the unmodified, hash-verified R22 profiling benchmark, vector worker and compactor JNI. It did not change LakeSoul production code, Native configuration or vector priority. Fixed-cut trace attribution and untraced live timing are separate experiments.

## Fixed Native cut at higher recall

A new compacted Vortex fixture used the same deterministic 4,096×64 vectors, four buckets and eight clusters as the sparse-probe attribution experiment, but froze `nprobe=8`, `topK=10` before preparation. After actual Native compaction stopped, 104 changing 64-row upserts each published verified vector deltas, with 104 distinct mutation heads and three checkpoints per shard. Pure bounded vector consolidation again reduced the current layout from 2,822 to 64 segments. Native source 106, ordered UUIDs/files, full float32 values and all Vortex hashes were unchanged; query windows attest the current exact CIDs independently before and after the vector-only replacements. The original test's superseded PRE state was not reused.

| Actual local vector read returns | Before | After |
|---|---:|---:|
| Eager first query | 3,671,330 B | 866,751 B |
| Lazy first query | 3,680,194 B | 875,615 B |
| Eager/lazy subsequent 16 queries | 0 B | 0 B |
| Mutation objects per first query | 53,444 B | 53,444 B |
| Lazy initial centroid ranges | 8,864 B | 8,864 B |

At full probe the first lazy query read all of the segment bodies, plus centroid ranges; the first-query lazy savings over eager from selective probing do not carry over. Both modes returned **about 76% fewer bytes after consolidation**. Five raw process-owned traces were re-parsed against their allowed segment and mutation paths and exact reporter boundaries; no buffers were dumped or physical disk/remote bytes inferred. The forced-MOR control returned zero vector bytes across its five query windows. Recall@10 averaged **96.25%** with identical values for each matched query and mode, traced or untraced. Separate untraced SQL plan+collect first samples were 69.57→33.23 ms eager and 63.70→32.24 ms lazy; the subsequent sample sets were 16 calls and do not establish a P99 or production QPS result.

Each of the 32 full old delta prefixes fell within even a four-run equal share (largest observed run 300 rows, 115,404 bytes, 2,700 declared key bytes). The read reduction in this case does not require a different budget allocation or cluster ordering. The 2,790 replaced delta files remained physically present. Confirmed outputs added 364,251 bytes; no reclaim occurred.

## Matched live write/query overlap: threshold 8 vs 4

Four fresh fixtures ran in order **8→4, 4→8**, with actual Vortex Native compaction completed and stopped before timing. Each ran 96 real changing upserts of 256 rows and 288 oracle-scored queries at `nprobe=8`. All recorded 95 collect/write overlaps. Actual ingest was 258.41 rows/s and actual wall query rate about 3.02 QPS in all arms. The Native fingerprint and 7,339,824 bytes of writer growth matched; every case verified final Native float32 values, the covered source and an idle queue. Both arms used the same microbatch, bounded suffix, table-scoped claim, width-four consolidation, and regular/ready polling. Only `--max-segments-per-cluster` differed. This is an eligibility trigger **including the base anchor**, not a hard per-cluster admission cap; both can transiently exceed their threshold. Traces were off during all live performance timing.

| Order | Trigger | Collect QPS | Collect P95/P99 ms | Recall@10 | Coverage P95/P99 ms | Stop-write to idle ms |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 8 | 39.18 | 74.34 / 91.49 | 96.81% | 4,354 / 4,427 | 1,966 |
| 2 | 4 | 35.38 | 76.70 / 104.23 | 97.01% | 4,268 / 4,349 | 3,089 |
| 3 | 4 | 34.37 | 75.42 / 93.25 | 97.08% | 3,371 / 4,371 | 4,097 |
| 4 | 8 | 40.35 | 71.12 / 84.78 | 96.88% | 4,310 / 4,416 | 2,615 |

| Metric per cohort | Trigger 8 | Trigger 4 |
|---|---:|---:|
| Mean new vector CIDs | 149.5 | 211.5 |
| Mean same-source consolidation publications classified inside the write window | 31 | 81.5 |
| Mean actual eager shard loader starts | 138.5 | 176 |
| Final total segment count range | 136–172 | 88–94 |
| Mean consolidation service | 1.11 s | 2.32 s |
| Mean confirmed consolidation encoded input/output | 3.53 / 1.38 MB | 5.98 / 3.51 MB |
| Mean catchup service | 3.09 s | 3.64 s |
| Native write/flush/commit service range | 0.651–0.665 s | 0.653–0.664 s |
| Mean retained index growth | 4.89 MB | 7.04 MB |
| Sampled worker scope peak | 41.6–43.9 MiB | 50.2–52.8 MiB |
| Sampled workload scope peak | 164.2–171.3 MiB | 167.0–171.1 MiB |

The threshold was exercised: at 8, both write windows contained published clusters with 5–8 descriptors, and at 4, pure replacements took place while writing. Publication interval classification uses catalog commit creation timestamps, not a claim about exact visibility. At 4, collected QPS dropped **9.7% and 14.8%**, and P99 was higher in both pairs even though sampled coverage P95/P99 were lower. Sampled catchup-anchor age P95 also fell in both pairs, within the subset with a durable waiting anchor; this does not measure oldest cross-partition age. The MOR query counts were 28→43 and 27→50. Loader events count starts, not unique objects or bytes; repeated publications change exact CIDs and can erase reuse. Live process counters are retained in the receipt, not mixed with the fixed-cut vector-only read bytes.

**Decision: do not lower the threshold for this workload.** Earlier eligibility kept the final descriptor count lower, but more work and more read initializations outweighed that benefit under these paced, single-partition writes. Existing production thresholds and opt-ins are unchanged. A later bounded candidate should shadow-rank actual wait/fill benefit on long/multi-partition or genuinely constrained cuts and compare reasoned costs without changing queue priority, oldest admissibility, exact-CID proof, run budgets or Native behavior. No prewarm, cache-key or physical GC changes are supported by this result.

[Full-probe file attribution and timing](</home/zhibin/LakeSoul/.git/vector-maintenance/round26-recall-pressure-TOvsl6Vn/fixed/comparison.json>) · [Paired live measurement](</home/zhibin/LakeSoul/.git/vector-maintenance/round26-recall-pressure-TOvsl6Vn/live-comparison.json>) · [Shadow budget-fit receipt](</home/zhibin/LakeSoul/.git/vector-maintenance/round26-recall-pressure-TOvsl6Vn/fixed-prefix-fit.json>)
