# Partition-scoped catchup deadline trial

The same worker binary ran four fresh Vortex fixtures in two opposite orders. The table-wide microbatch eligibility wait was 1,700 ms throughout. The trial shortened only `part=2` to 1,000 ms, using the durable first-pending timestamp and the existing queue ordering. All other worker arguments, the sealed workload executable and the compactor JNI libraries matched their controls. The two sealed fixture tables each had three real range partitions and a completed Native compaction before timing began.

Each cohort wrote 96 batches of 256 changed vectors across the hot, warm and sparse ranges with an 80/12/4 split. Actual ingest was 344.39–344.42 rows/s. Each cohort delivered 192 queries, measured 95 overlaps and reached 100% Recall@10 in this exact-rerank workload. Checks compared every returned vector with the expected float32 bits for its acknowledged snapshot. All cohorts reached idle with 12 verified current shard proofs and identical final Native values and growth. Each added 384 Vortex files and 7,347,456 bytes.

| Metric, control → scoped wait | First pair | Reverse-order pair |
|---|---:|---:|
| Sparse coverage median, four writes per cohort (ms) | 3,544 → 1,970 | 3,680 → 1,926 |
| Hot coverage P95 (ms) | 8,216 → 5,267 | 5,830 → 5,274 |
| Warm coverage P95 (ms) | 3,519 → 4,151 | 4,235 → 4,347 |
| Collect QPS | 56.26 → 54.88 | 57.10 → 54.99 |
| Collect P95 / P99 (ms) | 29.47 / 84.18 → 29.60 / 61.42 | 29.81 / 57.03 → 30.06 / 72.77 |
| Stop-write to idle (ms) | 1,512 → 2,885 | 2,828 → 4,240 |
| Total vector publications | 133 → 146 | 141 → 138 |
| Hot vector publications | 61 → 74 | 69 → 66 |
| Consolidation encoded input / output (MB) | 1.73 / 0.40 → 1.98 / 0.47 | 1.85 / 0.43 → 1.79 / 0.43 |
| Retained vector growth (MB) | 3.39 → 3.64 | 3.41 → 3.38 |
| Summed Native write service (ms) | 687 → 752 | 674 → 680 |
| Summed catchup / consolidation service (s) | 3.32 / 0.58 → 3.67 / 0.66 | 3.54 / 0.62 → 3.43 / 0.61 |
| Sampled worker memory peak (MiB) | 40.0 → 41.9 | 42.0 → 41.5 |

Three of the four paired sparse updates gained coverage in each comparison. The remaining sparse update took 968 ms longer in the first pair and 11 ms longer in the reverse-order pair. Coverage uses the first sampled frontier that includes the write, with polling about every 180 ms in these runs. Each of the four sparse updates in each cohort achieved coverage while other ranges advanced. Delivered wall QPS was about 2.686 at the offered pace. The measurement receipt includes sampled process I/O, confirmed consolidation bytes and retained file sizes.

The scoped wait reduced the sparse median by 1.57–1.75 seconds. It reduced collect QPS in both pairs and added 1.37–1.41 seconds to drain. Hot publication count and collect P99 moved in different directions across the pairs. The worker shares its pass timer across ranges, so a local eligibility change can affect when other ranges are examined. A future change to wakeups needs its own matched measurement. The trial was withdrawn based on these results.

[Full comparison](/home/zhibin/LakeSoul/.git/vector-maintenance/round29-partition-deadlines-gq722Ekf/comparison.json) · [Worker artifact hashes](/home/zhibin/LakeSoul/.git/vector-maintenance/round29-partition-deadlines-gq722Ekf/artifacts.json)
