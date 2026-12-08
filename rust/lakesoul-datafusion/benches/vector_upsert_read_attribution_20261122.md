# Vector read attribution across one fixed Native cut

## Fixture and controls

This is a local Vortex read-attribution experiment, not a production QPS comparison. The existing R22 profiling benchmark, worker, and compactor JNI were reused after hash verification. No LakeSoul production code, cache identity, priority, queue, reader, or writer was changed or rebuilt.

A fresh compacted fixture used 4,096 64-dimensional vectors, four buckets, eight clusters per bucket, 7-bit L2, `nprobe=2`, and `topK=10`. The Native compactor committed the starting Vortex files and stopped before the experiment. Setup then made 104 changing 64-row upserts with a separate verified delta publication after each acknowledged write. The ledger contains **104 distinct mutation heads and three checkpoints for every shard**, including the checkpoints at publications 33, 65, and 97. There were 420 active history files at the fixed cut (106, `fnv1a-f32le:b9522d1c194d6791`). No Native compaction or writes ran during the read comparison. This serial setup measures mutation ageing; it is not evidence that a live microbatched workload produces the same number of mutations per Native write.

Eight `--once` vector-worker passes processed only the isolated table's consolidation debt, without invoking periodic vector GC. They left the Native partition version, ordered UUIDs, file descriptors and physical Vortex hashes unchanged. Every query window verified the latest Native float32 values and its exact before/after current heads. The post-consolidation queries use the new current CIDs, never predecessor CIDs. Header, anchors, generation, mutation chains and source proofs are equal across the two cuts.

## Measured local file returns

Five short process-owned `strace` windows followed only the isolated query process and its threads. The accounting sums positive return lengths on the exact active `.seg` files and the CRC-checked mutation chains; it pairs interrupted log lines, rejects unclassified vector transfers, and separates full bodies, lazy centroid ranges, and mutation objects. Exact reporter writes delimit the queries; no read buffer contents are recorded. Index SSD caching was disabled while existing process caches remained enabled. The first vector query used a fresh process, not a flushed OS page cache. Plain Native preflight scans are outside the query windows. The measurements are local userspace read-return bytes, not physical disk, remote wire, or memory bytes. Strace latency is excluded from the timing comparison.

| Read metric | Before vector consolidation | After |
|---|---:|---:|
| Current segment count | 2,822 | 64 |
| Eager full segment bytes, first query | 3,617,886 | 813,307 |
| Eager total vector bytes, first query | 3,671,330 | 866,751 |
| Lazy full segment bytes, first query | 933,954 | 205,793 |
| Lazy total vector bytes, first query | 996,262 | 268,101 |
| Lazy bytes, 16 subsequent queries | 2,367,627 | 540,385 |
| Eager bytes, 16 subsequent queries | 0 | 0 |
| Mutation bytes per fresh initialization window (4 shards) | 53,444 | 53,444 |
| Lazy centroid-range bytes per fresh initialization window | 8,864 | 8,864 |

Eager first-query read returns fell **76.4%** and lazy first-query returns fell **73.1%**. The existing diagnostics recorded four corresponding eager or lazy initializers for the first query and snapshot-cache hits for the other 16 calls. Immediate repeats of the first query returned no new vector file bytes in either mode. Five subsequent queries in each lazy window did need more cluster data; their bytes are counted, even though the snapshot was already cached. The separate forced-MOR control returned **zero vector file bytes** and 24,360,592 direct Vortex-file bytes in five query windows (additional Native preflight/check scans excluded). This does not imply that every MOR fallback is free of vector I/O: a real mixed query can read vector objects in an attempted fast path before it falls back.

The confirmed run inputs were 2,790 deltas / 3,168,830 bytes / 6,656 physical rows. Outputs were 32 segments / 364,251 bytes / 3,279 surviving rows. **50.7% of rows in the selected runs were invalidated**, not 50.7% of every indexed row. The 32 base anchors were not selected. The new files add 364,251 retained bytes; all 2,790 retired files are still present. Consolidation reduced the current view's read work; it did not physically reclaim objects.

## Independent timing samples and limits

| Untraced SQL plan + collect | Before | After |
|---|---:|---:|
| Eager first query | 69.70 ms | 33.13 ms |
| Lazy first query | 45.08 ms | 30.10 ms |
| Eager subsequent P95 (16 calls) | 4.61 ms | 4.35 ms |
| Lazy subsequent P95 (16 calls) | 10.11 ms | 4.66 ms |

The eight-query sequence is repeated twice in each subsequent window. Per-query recall was identical across forced eager/lazy modes, both cuts, and traced/untraced processes. Mean Recall@10 in these attained-query sets was **58.75%**, a deliberately selective-probe diagnostic, not a quality target. The untraced windows are too small to support general P99, QPS, or freshness claims. Setup's mean writer/flush/commit and verified catchup service were 26.97 ms and 244.21 ms per acknowledged changing batch. The eight consolidation reports attributed 412.73 ms of service (1.42 s driver wall including process starts and observation); no writes or queries overlapped these passes. This is not a live drain benchmark.

The supported inference is that consolidation removes bytes from full eager loads and later selected lazy fills while doing nothing for an already-warm eager repeat or an unchanged mutation chain. A cost policy should distinguish real fill frequency and payload work from mere descriptor count, and constrain freshness and oldest eligible work separately. The next test should pair higher recall settings and live/skewed queries with coverage and queue age, not turn this one fixed-cut observation into a priority or GC change.

[Read and cost comparison](</home/zhibin/LakeSoul/.git/vector-maintenance/round25-read-attribution-xOTAEUhC/comparison.json>) · [Setup publication ledger](</home/zhibin/LakeSoul/.git/vector-maintenance/round25-read-attribution-xOTAEUhC/before-ledger.json>) · [Exact-cut diagnostic runner](</home/zhibin/LakeSoul/.git/vector-maintenance/round25-read-attribution-xOTAEUhC/run-read-sweep.py>)
