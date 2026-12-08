# Encoded vector consolidation with single-lane reconstruction

The bounded vector rewrite now extracts the requested FastScan lane and reuses two scratch buffers for the entire run. It borrows each survivor’s extended code until the existing append copies it into the staging batch. The same packer writes the binary code, the seven stored factors keep their original bit patterns, and the existing output writer controls padding and SEG2 serialization. The checksum, mutation filter, duplicate-key check, budget checks, and catalog publication follow the same path in both arms.

## Fixed-cut service time

Four fresh local Vortex fixtures used one profiling worker in alternating order. Each had 8,192 vectors of dimension 768 and a source frontier with 28 genuine 512-row changes. The sized runs used 14,336 physical rows, 6,911 survivors, 10,725,284 encoded input bytes and 4,995,722 output bytes. Both arms published once and retained seven final segments with matching SHA-256 hashes. Each original segment remained available through verification. The complete fixed-source read proof, compaction receipt and float32 audit passed in each fixture.

| Vector consolidation service | Reference | Single lane | Change |
|---|---:|---:|---:|
| First pair | 67.72 ms | 55.74 ms | −17.7% |
| Reverse-order pair | 67.95 ms | 53.57 ms | −21.2% |

The drain driver also includes process startup and completion polling. Its fixed result was about 303–306 ms. Exact segment and mutation body returns on the first eager query were 16,843,377 bytes before drain and 11,113,815 bytes after drain in both arms. Eight subsequent calls per fixture returned zero vector bytes. The index-only traces matched at 93.33% recall@10, below the 95% indexed performance target for the live tests. The fixed measurements compare service and output parity. [Fixed receipt](/home/zhibin/LakeSoul/.git/vector-maintenance/round31-encoded-reconstruction-1rBH4Wc9/fixed-comparison.json)

## Continued writes and indexed queries

The 64-dimensional workload used 65,536 vectors, four IVF clusters, one bucket and four probes. It continued from 28 staged changes through 48 changing upserts of 1,170 rows. All four independently compacted fixtures delivered 96 valid queries and 47 timed write/collect overlaps. Ingest was about 1,193.5 rows/s and offered wall query delivery was about 2.035 calls/s in each cohort. Each cohort ran 95–96 indexed or pending-tail queries and reached 97.29–97.40% recall@10. All ended at source 78 with identical final Native values, ordered source proofs, and 48 additional Native files totaling 12,579,960 bytes.

| Metric, reference → single lane | First pair | Reverse-order pair |
|---|---:|---:|
| Consolidation service | 846.97 → 805.16 ms | 849.88 → 799.32 ms |
| Native write service | 418.05 → 412.75 ms | 422.91 → 429.25 ms |
| Catchup service | 1.566 → 1.529 s | 1.547 → 1.520 s |
| Collect QPS | 23.54 → 23.98 | 23.71 → 24.31 |
| Collect P95 / P99 | 72.77 / 95.21 → 71.97 / 95.35 ms | 70.90 / 96.15 → 72.32 / 76.12 ms |
| Coverage P95 / P99 | 1,127 / 2,101 → 1,125 / 2,115 ms | 1,133 / 1,205 → 1,124 / 2,094 ms |
| Last write to observed idle | 2,143 → 2,035 ms | 2,205 → 2,076 ms |
| Confirmed encoded input / output | 34.05 / 30.18 → 34.40 / 30.43 MB | 33.97 / 30.16 → 34.28 / 30.38 MB |
| New vector publications | 60 → 59 | 61 → 60 |
| Retained vector storage growth | 38.13 → 38.38 MB | 37.96 → 38.18 MB |
| Sampled worker scope peak | 78.86 → 79.96 MiB | 78.82 → 80.98 MiB |

The live measurements include different completed runs under concurrent publication. The fixed test demonstrates the service gain with identical work. The byte figures in this table come from confirmed worker runs. [Indexed replay receipt](/home/zhibin/LakeSoul/.git/vector-maintenance/round31-encoded-reconstruction-1rBH4Wc9/indexed-comparison.json)

A second live workload used 768 dimensions and 48 changing 512-row batches on each side. It delivered 96 exact-rerank queries with 47 overlaps, 100% recall, and a verified final source. Exact query proof mismatches sent all 96 queries per cohort through Native merge-on-read. Consolidation service fell from 427.30 to 382.67 ms and from 491.98 to 350.30 ms. Confirmed work, coverage, and storage growth varied across pairs. Collect QPS was 11.93 → 11.96 and 11.82 → 11.77. The full report records Native write service, bytes, and sampled cgroup peaks. [High-dimensional replay receipt](/home/zhibin/LakeSoul/.git/vector-maintenance/round31-encoded-reconstruction-1rBH4Wc9/comparison.json)

## Query read returns

Four fresh 64-dimensional indexed replays measured successful local segment and mutation-file read returns in the query windows. The first matched pair read 531.31 → 528.43 MB, and the reverse-order pair read 542.14 → 542.55 MB. Each pair recorded the same eager initialization count per side, 44 and 45 respectively. Ingest was about 1,193.4 rows/s, with 47 overlaps and 97.29–97.40% Recall@10 per cohort. Query-window Native reads can include concurrent writer activity. The latency table above uses the separate untraced runs. [Read-return receipt](/home/zhibin/LakeSoul/.git/vector-maintenance/round36-indexed-read-mJb5FRxN/comparison.json)

Both modes of the trial passed seven catalog-free encoded compaction tests. The retained implementation passed those seven tests again and the differential lane test across six dimensions and all 32 lane positions, including partial final batches. The final workspace also passed 21 Vortex integration tests for vector consolidation and catchup in the dedicated catalog. [Retained test receipt](/home/zhibin/LakeSoul/.git/vector-maintenance/round31-encoded-reconstruction-1rBH4Wc9/retained-qa.json) · [Lane parity log](/home/zhibin/LakeSoul/.git/vector-maintenance/round31-encoded-reconstruction-1rBH4Wc9/retained-lane-parity.log) · [Integration receipt](/home/zhibin/LakeSoul/.git/vector-maintenance/round33-claimed-vector-pins-QuEBGpc6/final-integration.json)
