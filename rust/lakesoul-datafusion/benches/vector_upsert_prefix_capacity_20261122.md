# Full-width consolidation at threshold 8

The fixture started from 65,536 vectors of dimension 64 with one shard, four IVF clusters and 28 independent Delta publications. Each publication changed 1,170 values. The resulting 32,760 Delta rows fit under the existing 32,768-row bound. The compacted Native base and 28 append UUIDs defined the held source. All comparisons used the same worker binary, threshold 8, width four and the existing aggregate-budget switch. Each arm had a fresh Vortex fixture with a stopped compactor and exact source and file proofs.

## Fixed-source drain

Four opposite-order runs showed the same data and work counts. Equal shares selected 26,298 rows. The four cluster prefixes held 28, 21, 19 and 28 Delta segments respectively. Two clusters remained above threshold at 9 and 11 descriptors. The trial finished the two peer prefixes within the existing row, byte and key caps, keeping the oldest prefix and the selected cluster order.

| Metric | Equal shares | Full eligible prefixes |
|---|---:|---:|
| Confirmed publications | 2 | 1 |
| Encoded runs | 6 | 4 |
| Physical rows read, including intermediate outputs | 44,793 | 32,760 |
| Encoded input | 4,775,847 B | 3,511,176 B |
| Encoded output | 4,088,968 B | 2,824,297 B |
| Mean drain including `--once` startup and observation | 409 ms | 261 ms |
| Final segment count | 8 | 8 |

The four final anchors and four replacements matched byte for byte across all fixtures. Final Native values, file order, UUID order, codebook and mutation chain checks passed. In separate traced cold queries both arms returned 10,823,277 bytes of vector bodies before drain and 10,136,398 after drain. Eight subsequent queries per run returned zero vector bytes. All matched query recall results averaged 95.56% at top ten. The fixed drain gain came from skipping the intermediate rewrite and one publication.

## Continued writes from the matched cut

Each of four new fixtures regenerated the same 28-publication backlog and then continued through 48 changing upserts of 1,170 rows. The independent worker started after the benchmark certified the starting cut. Each cohort delivered 96 queries at about 2.035 wall queries/s and saw 47 write and collect overlaps and about 1,193 actual rows/s. Recall@10 was 97.29–97.40%. All fixtures reached source 78 with equal final float32 values, exact ordered coverage and 48 added Native Vortex files totaling 12,579,960 bytes.

| Metric, equal shares → full eligible prefixes | First pair | Reverse-order pair |
|---|---:|---:|
| First consolidation descriptors | 24 → 8 | 24 → 8 |
| Total publications | 59 → 57 | 56 → 57 |
| Collect QPS | 23.86 → 23.07 | 20.04 → 23.51 |
| Collect P95 / P99 (ms) | 73.09 / 83.53 → 76.36 / 85.75 | 75.34 / 889.16 → 74.88 / 86.57 |
| Sampled coverage P95 / P99 (ms) | 1,237 / 2,239 → 1,281 / 2,170 | 2,133 / 3,134 → 1,268 / 2,154 |
| Sampled stop-write to idle (ms) | 2,202 → 2,073 | 1,721 → 2,058 |
| Confirmed encoded input (MB) | 34.47 → 34.06 | 32.12 → 34.06 |
| Confirmed encoded output (MB) | 30.49 → 30.29 | 28.40 → 30.29 |
| Eager initializations | 45 → 45 | 42 → 45 |
| Summed Native writer service (ms) | 420 → 411 | 435 → 432 |
| Summed catchup / consolidation service (s) | 1.52 / 0.86 → 1.52 / 0.80 | 2.42 / 0.84 → 1.54 / 0.79 |
| Sampled worker peak (MiB) | 79.75 → 78.93 | 75.04 → 78.59 |

The reverse-order control included an 889 ms collect, of which 862 ms was recorded in read-pin acquisition. The table includes that sample. Process-wide I/O, storage growth, and all per-cohort measurements are in the comparison receipt. The timing cohorts use eager initialization counts. The actual vector read-return measurement applies to the fixed-cut traces above.

The trial has a reproducible fixed-source drain improvement. Full-window publication count, encoded bytes and stop-to-idle changed in both directions under continued writes. The steady-worker trial is withdrawn. The measured case remains available for refining a bounded drain policy and testing its admission under concurrent catchup.

[Fixed and live comparison](/home/zhibin/LakeSoul/.git/vector-maintenance/round30-prefix-capacity-1G2N9zHF/comparison.json) · [Exact prefix budget](/home/zhibin/LakeSoul/.git/vector-maintenance/round30-prefix-capacity-1G2N9zHF/choices.json) · [Fixed fixture evidence](/home/zhibin/LakeSoul/.git/vector-maintenance/round30-prefix-capacity-1G2N9zHF/fixed/result.json)
