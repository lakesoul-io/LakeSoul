# Live vector read attribution and constrained-prefix audit

This diagnostic separates **bytes returned by actual file reads** from file-size estimates and query latency. It reused the same frozen R22 profiling benchmark/worker/JNI as the untraced threshold experiment. No LakeSoul production code, default, Native writer, reader, cache identity, or storage policy changed.

## Actual return bytes while writes and queries overlap

Four new Vortex cases replayed the same 96 changing 256-row batches, 288 query calls, `nprobe=8`, and the 8→4 / 4→8 threshold order. Their Native compaction receipts were verified and listeners stopped before replay. The worker was not traced. `strace` observed only each freshly launched workload process and its threads, without recording buffers. Both threshold arms used the same trace and cache options (index SSD off, ordinary caches still enabled). These are diagnostic read windows; use the separate untraced R26 experiment for latency, QPS, and freshness comparisons.

Each successful file read was assigned by the journal writes around the corresponding verified query, including work of failed fast-path attempts. The actual `.seg` and mutation file paths and sizes are present in the owned table's retained, verified historical catalog inventory. All vector returns were matched to complete queries; no split payload bodies, off-interval vector bytes, unlisted file reads, alternative vector transfer syscalls, index writes by the workload, or failed body reads were observed. Directory traversal during storage verification is not counted as payload I/O. All 631 read groups matched one recorded physical segment inventory each, without repeated matches for a shard/recorded layout in its run. **An inventory match is not execution pin evidence** and does not turn the epoch's observed heads into pinned CIDs. Native Vortex reads were kept outside vector totals; their process windows can include the concurrent writer and must not be assigned to the query alone.

Every case recorded 95 overlaps and about 258.40 rows/s of actual ingest with the same changed-value oracle sequence and 7,339,824 bytes of Native growth. Queries checked the acknowledged revision, and final Native vectors passed the float32 check. Recall@10 spanned 96.98%–97.22%, within the pair gates. The queues reached verified final coverage and idle. Worker reports included failed attempts (11/12 at threshold 8, 4/3 at threshold 4); sampled errors include source advancement before pinning or vector publication. Those are recovered vector maintenance attempts, not failed Native commits or failed result checks.

| Order | Threshold | Actual segment reads | Mutation reads | Total vector reads | Eager starts | Segment bytes per eager start |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 8 | 37.41 MB | 4.78 MB | 42.20 MB | 136 | 275,089 |
| 2 | 4 | 40.97 MB | 5.98 MB | 46.95 MB | 172 | 238,221 |
| 3 | 4 | 44.03 MB | 6.46 MB | 50.49 MB | 185 | 238,015 |
| 4 | 8 | 37.89 MB | 4.81 MB | 42.71 MB | 138 | 274,592 |

The earlier trigger reduced the read bytes per eager start by **13.4% and 13.3%**, but the fractional increase in starts more than offset it: total vector bytes rose **11.3% and 18.2%**. The traced MOR-class windows in this fixture did not read vector bytes; this is an observation, not a guarantee that a query ending on MOR could never have read vector data in an earlier failed fast path. Measured syscall returns are not disk-device bytes, remote wire bytes, CPU cost, or allocations. Tracing can change overlap and publication timing, so these observations explain a plausible read-churn mechanism but are not a new timing comparison or a universal threshold policy.

Together with the two untraced pairs, the result still supports keeping 8 for this workload. Optimizing for smaller descriptors alone misses how often a new CID causes another load of the shard body and mutation chain.

## Shadow budget fit: no additional packing on the retained skew fixture

Replayed the selector's existing caps offline against the four archived R21 fixed-cut measurements, rehashing the Rust selection and encoded-size sources against their accepted receipts. The old cut really had two deltas per cluster and **32,768 selected rows**, not an invented row or reduced budget. Its historical threshold was 2 (the three-descriptor clusters are ineligible at threshold 8). All lowest delta births tie; cluster ID breaks the tie. This does not test wall-clock or unequal-age fairness.

- First equal-share batch: clusters **0, 1, 3**. The 8,192-row width-four shares cannot fit clusters 1 and 2. Width three retains oldest cluster 0 and fits cluster 1 and 3, leaving 2 for the next publication.
- Existing aggregate batch: **0, 1, 2, 3** at exactly 32,768 rows, 3,446,184 encoded input bytes, and 294,912 declared key bytes. The oldest prefix is unchanged, four descriptors retire instead of three on the first publication, and the real row cap—not byte or key capacity—binds. Both modes perform the same encoded work when drained. No extra prefix extension is possible because both deltas in every cluster are already chosen.
- The selected output is 3,443,092 bytes, with all 32,768 selected rows surviving. That is only 3,092 bytes saved per hypothetical complete cold reload and four fewer bodies. There are **no actual read-frequency observations** in those old fixed-cut receipts. Their row-packing gain is a publication/drain result, not a demonstrated payload- or CPU-savings policy.
- In the distinct R26 fixed full-probe cut, actual first-query bytes saved were 2,804,579 and confirmed encoded input plus output was 3,533,081 bytes (1.26:1). Warm reads saved zero. The byte-only ratio illustrates why measuring later fills matters; it is not a latency or device break-even and must not become a worker threshold.

The next useful candidate should score an exact legal prefix using **observed fill frequency, current wait/coverage age, physical rows and encoded I/O**, with the earliest admissible prefix and existing claim/cap/pin constraints protected. This round found no case for a new rank override. Keep Native/fallback/retry behavior, defaults, cache identity, prewarm, and physical vector GC unchanged.

[Traced read and matched-workload receipt](</home/zhibin/LakeSoul/.git/vector-maintenance/round27-live-reads-PVe5bn3j/live-read-comparison.json>) · [Recovered queue and inventory-match evidence](</home/zhibin/LakeSoul/.git/vector-maintenance/round27-live-reads-PVe5bn3j/recovery-and-layout-matches.json>) · [Constrained-cut fit and encoded size calculation](</home/zhibin/LakeSoul/.git/vector-maintenance/round27-live-reads-PVe5bn3j/shadow-compare.json>) · [Separate untraced threshold experiment](<rust/lakesoul-datafusion/benches/vector_upsert_fullprobe_threshold_20261122.md>)
