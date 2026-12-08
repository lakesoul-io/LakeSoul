# Range-partition vector catchup under mixed pressure

## Experiment and guardrails

This is a benchmark-only follow-up. The new range replay uses the existing Native Vortex writer and append path and the unchanged, frozen R22 worker and compactor JNI. It does not change the worker, merge-on-read, metadata protocol, transactions, permissions, leases, or deletion behavior. All four cohorts use the same newly built profiling benchmark. Native compaction committed on all six fixture ranges (three each in history and clean) and stopped before timing.

The fixture has 6,144 × 64 vectors, three contiguous range identities (`part=0/1/2`, with keys assigned by `id % 3`), four hash buckets per range, eight clusters per bucket, and `nprobe=8`, `topK=10`, exact re-ranking. The deterministic trace contains 96 real 256-row changing appends: hot 80, warm 12, sparse 4. Every append is acknowledged against just one advanced Native partition with an appended UUID and its exact flushed files. All other range frontiers remain unchanged for that append. Two queries per epoch use a frozen primary plan witness and retain the existing Native source lease through collection. They check the range, top-k and every returned float32 payload against the revision-specific truth. The planning lock is released before collection; actual read/write overlaps are interval intersections, not an assumption from the schedule.

The isolated worker runs width-four bounded consolidation with trigger 8, one claim per pass, a one-second regular poll, 250 ms ready-CONSO poll, and the same bounded row/byte microbatch thresholds and partition-local suffix estimator. The **only** worker option changed is the maximum catchup eligibility wait, 1,700 versus 1,000 ms. Both are explicit pilot settings, not new defaults. The shorter setting is not a completion deadline. No fabricated enqueue age, timing-time compaction, or physical vector GC was used.

## Matched workload and measured cost

Both opposite-order pairs passed pacing and recall gates. All cohorts wrote approximately **344.4 actual rows/s** and delivered **2.685 wall queries/s**, with 192 successful queries and 95 measured collect/write overlaps each. Each replay saw 81–88 sibling write-call returns during collection and three returns in the queried partition; these are caller-observed write returns, not server commit timestamps. Per-query Recall@10 was 100% in this deterministic exact-rerank workload. Actual MOR and unclassified vector plan outcomes are retained separately; an unclassified outcome is not counted as successful index-only or candidate work.

| Order | Maximum wait | Collect QPS | Collect P95 / P99 (ms) | Hot coverage P95 (ms) | Sparse individual coverage (ms) | Stop-write to idle (ms) |
|---|---:|---:|---:|---:|---|---:|
| 1 | 1,700 ms | 56.35 | 29.18 / 44.56 | 5,919 | 2,625 / 4,110 / 3,603 / 3,207 | 1,735 |
| 2 | 1,000 ms | 58.41 | 29.54 / 42.18 | 4,724 | 1,905 / 1,425 / 3,380 / 2,583 | 3,623 |
| 3 | 1,000 ms | 57.26 | 30.45 / 46.06 | 4,722 | 1,905 / 1,400 / 3,550 / 2,072 | 2,747 |
| 4 | 1,700 ms | 55.63 | 29.85 / 75.09 | 8,070 | 2,626 / 3,030 / 4,899 / 4,095 | 1,526 |

Coverage is elapsed time from the acknowledged write to the first observation of current proofs on all four shards of that range. The observer samples, rather than asserting publish completion timestamps. Each sparse range's four updates were covered while other ranges advanced, and the hot range was still behind when sparse coverage was observed. Every paired sparse observation was earlier at 1,000 ms; the two sparse medians fell by 1,161 and 1,574 ms. There are only four sparse writes per cohort, so no sparse P99 or fleet starvation guarantee is inferred. The hot measured coverage P95 also fell; queue-anchor ages record an observed subset of pending work, not eligible-worker wait or completion age. Query execution got modestly faster on average in these pairs, P95 rose slightly, P99 fell, and wall delivery stayed fixed at the offered pace.

| Per-cohort cost | 1,700 ms | 1,000 ms |
|---|---:|---:|
| New vector publications (two cohorts) | 136 / 133 | 165 / 165 |
| Hot new publications (two cohorts) | 64 / 61 | 93 / 93 |
| Mean catchup service | 3.32 s | 3.99 s |
| Mean reported estimate time | 2.79 s | 2.31 s |
| Mean consolidation service | 0.58 s | 0.78 s |
| Mean confirmed consolidation input / output | 1.75 / 0.40 MB | 2.52 / 0.62 MB |
| Mean retained vector growth | 3.34 MB | 3.91 MB |
| Sampled worker-scope memory peak | 39.7–41.0 MiB | 42.3–42.9 MiB |
| Sampled workload-scope memory peak | 155.1–167.9 MiB | 147.9–150.7 MiB |

Native writer/flush/commit service ranged from 0.679 to 0.702 seconds summed over each trace. All cohorts added the same 384 Vortex files and 7,347,456 Native bytes; final full Native float32 scans and all 12 ordered source UUID/file proofs passed on three independent watermarks. The same-source consolidation counts and the source-advancing publication counts are separated in the receipt: both contributed to the extra hot publications. The sparse and warm publication counts were unchanged. Scoped process I/O samples are retained separately from these confirmed encoded sizes; neither is a measured live vector read-return total. No physical deletion took place.

The worker reported zero failed claims, but catchup was deferred in some combined claims. Retained queue receipts show 0/2 publication-source conflicts in the 1,700 ms cohorts and 1/3 in the 1,000 ms cohorts, all in the hot range. Reads of retained receipts do not reconstruct overwritten attempts. All ranges reached current proofs and idle with no remaining attempts; this does not show zero retries or authorize weakening source fences.

**Decision:** keep production behavior unchanged. The shorter uniform wait improved observed coverage on this workload, at the cost of more hot-range work/storage and slower final drain. This motivates testing a range-local, bounded policy that can improve a sparse range's freshness without forcing extra hot-range publications. It does not yet establish a safe classifier or a default change. Any such trial must preserve the existing earliest eligible claim, source/lease/publication fences and Native semantics; validate with different load shapes and actual ages before rollout.

[Matched measurements and per-range observations](</home/zhibin/LakeSoul/.git/vector-maintenance/round28-range-pressure-x57Sz5LQ/comparison.json>) · [Retained vector queue receipts](</home/zhibin/LakeSoul/.git/vector-maintenance/round28-range-pressure-x57Sz5LQ/final-queue-receipts.json>) · [Benchmark artifact hashes](</home/zhibin/LakeSoul/.git/vector-maintenance/round28-range-pressure-x57Sz5LQ/artifacts.json>)
