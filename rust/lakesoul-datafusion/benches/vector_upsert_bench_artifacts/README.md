# Vector upsert / maintenance benchmark artifacts

Raw result files behind the acceptance numbers in
`../vector_cluster_local_maintenance_results_20261209.md` (§55–§58).
Each JSON is the `result` object the benchmark harness prints and is also
persisted incrementally per round, so a failed run keeps its finished rounds.

**History note:** every file except `sift_20r_post_dedup_fix.json` was recorded
before the duplicated sequential probe was removed from
`NativeBatchSnapshot::search` (§61). Those p50 values are therefore conservative
(upper bounds, roughly 2x the post-fix cost); their relative conclusions
(flat p50 across rounds, bounded p99, stable recall, bounded segment counts) are
unaffected.

Harness: `.bench/upsert_compaction.py` (not committed; local benchmark driver).
Each run: deferred index maintenance (`vector_index_maintenance=deferred`,
`vector_maintenance_mode=balanced`), a maintenance daemon triggered once per
round, `nlist=1024`, `nprobe=128`, `top_k=100`, `shard_max_delta_ratio=0.1`,
`max_segments_per_cluster=2`; 32 warmup queries are excluded, then 200 (100 for
`sift_1m_20r` / `gist_20r`) queries are timed per probe; probes start only after
the pressure heads and `maintenance_queue` are idle. One dataset runs at a time.

| File | Dataset | Rounds | Notes |
|---|---|---:|---|
| `sift_100r_100k.json` | SIFT dim128, 100k → 200k rows | 100 | final acceptance, §55 |
| `sift_1m_20r.json` | SIFT dim128, 1M → 1.02M rows | 20 | 1M streaming, §56 |
| `glove_20r.json` | GLOVE dim200 (IP, normalized), 100k → 120k | 20 | §56 |
| `deep_20r.json` | DEEP dim96 (IP, normalized), 100k → 120k | 20 | §56 |
| `gist_20r.json` | GIST dim960 (L2), 100k → 120k | 20 | §56 |
| `sift_post_fix_20r.json` | SIFT 100k, 20 rounds | 20 | after the coverage-flattening fix (§54): flat p50 |
| `sift_pre_fix_20r_growth.json` | SIFT 100k, 20 rounds | 20 | before the coverage-flattening fix (§54): p50 grows 6.5 → 32 ms |
| `sift_1m_20r_forced_retrain.json` | SIFT dim128, 1M, 20 rounds | 20 | `shard_max_delta_ratio=0.02` to force a retrain (§59): retrain at round 12, chain cleared, p50/recall flat |
| `sift_inline_20r.json` | SIFT 100k, 20 rounds, **inline maintenance** (deferred off) | 20 | negative result (§59): segments grow to 6/cluster and recall drops 0.984 → 0.876; not an accepted mode |
| `sift_inline_20r_segment_fix.json` | SIFT 100k, 20 rounds, **inline maintenance** (deferred off) | 20 | after the inline rebuild ordering/run-bound fix (§63): recall 0.9824–0.9853, seg/cluster ≤2, p50 2.17–2.71 ms; supersedes the negative result above |
| `sift_inline_20r_io.json` | SIFT 100k, 20 rounds, inline maintenance | 20 | strict writer-byte accounting (§64): per-round process `put_bytes` + S3 index-object diff; total write amplification 13.05×, recall 0.9824–0.9853 |
| `sift_deferred_20r_io.json` | SIFT 100k, 20 rounds, deferred + balanced worker | 20 | strict writer-byte accounting (§64): per-round `_vector_index/` object diff; total write amplification 6.25×, retrains at rounds 7/15, recall 0.9824–0.9840 |
| `sift_post_fix_20r_p99_check.json` | SIFT 100k, 20 rounds, 200 queries | 20 | p99-spike reproducibility check (§59.4): p50 4.14–4.44 ms, p99 5.05–9.22 ms, no round >25 ms |
| `sift_20r_post_dedup_fix.json` | SIFT 100k, 20 rounds, 200 queries | 20 | after removing the duplicated sequential probe in native batch search (§61): p50 2.19–2.42 ms, p99 2.66–6.93 ms; every other file predates that fix |
| `sift_100r_post_dedup_fix.json` | SIFT 100k, 100 rounds, 200 queries | 100 | post-dedup-fix 100-round acceptance (§61.3): p50 2.13–2.58 ms (median 2.26), p99 ≤14.38 ms, recall 0.9824–0.9858, segK=1 |
| `sift_deferred_20r_migration.json` | SIFT 100k, 20 rounds, 200 queries | 20 | deferred 20-round recheck **after** removing inline auto-maintenance (§67.4): write median 51 ms, amplification 6.25×, recall 0.9824–0.9840, p50 2.28–2.70 ms, segK=1, GC reclaimed 107.8 MB |
| `sift_1000r_deferred_fixed.json` | SIFT 100k → 600k, 1000 rounds, 100 queries | 1000 | final deferred 1000-round run on the mmap-fixed build (§67.5): recall 0.9823–0.9909, p50 median 2.89 ms, segK always 1, 46 retrains, maps max 1,349, periodic explicit GC reclaimed 26,334 objects / 30.7 GB; auto-GC 7,330 passes all deferred (history budget) |
| `dataset_benchmarks_20261212/` | deep (9.99M), sift (1M), glove (1.18M), gist (1M) | query-only | per-dataset python/datafusion/pgwire × index/exact benchmark after the single-query proof fix (§67.8): e.g. sift single index p50 5.49 ms (was 1357 ms), deep 23.7 ms (was ~12 s), batch 700–2850 QPS; single_nq cropped to 20 and recorded in the manifests |
| `dataset_benchmarks_20261212/glove_nprobe_64_128.jsonl` | glove 1.18M | query-only | glove nprobe=64/128 index sweep at the same batch_nq=10000: batch 1679–1880 / 1298–1443 QPS, recall 0.8664 / 0.9148 (nprobe=512 reference: 701–754 QPS, recall 0.9719) |
| `dataset_benchmarks_20261212/glove_nprobe_256.jsonl` | glove 1.18M | query-only | glove nprobe=256 index: batch ~1015 QPS, recall 0.9516, single p50 6.11 ms (recall climbs 0.8664 → 0.9148 → 0.9516 → 0.9719 for nprobe 64/128/256/512) |

## Derived write-amplification table

These JSONs do not record writer-internal bytes, so the table below is an
**index-object churn metric**, not a strict bytes-written / logical-bytes
ratio:

- `index_added`: sum over rounds of positive deltas of `index.bytes`
  (`index_stats` totals of all index objects; it includes retrain generations
  and superseded local-rewrite packs that GC reclaims only at the end);
- `logical_changed`: rounds × (1000 override + 1000 append) × dim × 4 bytes;
- `ratio = index_added / logical_changed`; `churn = index_added / after-GC bytes`.

| Dataset | Rounds | index_added | logical_changed | ratio | after-GC size | churn |
|---|---:|---:|---:|---:|---:|---:|
| SIFT 100k | 100 | 1627 MiB | 102 MiB | 15.9× | 213 MiB | 7.7× |
| SIFT 1M | 20 | 74 MiB | 21 MiB | 3.6× | 341 MiB | 0.22× |
| GLOVE | 20 | 345 MiB | 32 MiB | 10.8× | 153 MiB | 2.3× |
| DEEP | 20 | 182 MiB | 15 MiB | 11.8× | 81 MiB | 2.2× |
| GIST | 20 | 1095 MiB | 154 MiB | 7.1× | 583 MiB | 1.9× |

Caveats: index entries are quantized (~150 B/row for dim128), so a ratio
against raw f32 logical bytes understates amplification relative to the
encoded data; cadence includes the ratio-driven full-shard retrains (10 in the
SIFT 100-round run) which dominate the total. For cold-start object counts use
`index_after_gc` / `gc` in each file instead.

## Machine / reproducibility

Measurements were taken on the shared development host (16 cores, load
roughly 9–14 during the runs), PostgreSQL + MinIO locally; absolute latency is
therefore environment-dependent. The relative conclusions (flat p50 across
rounds, bounded p99, stable recall, bounded segment counts) are what the
acceptance claims rely on. Some earlier profiler-only timings are not backed
by these files; §57 of the results document marks those with `*`.
