---
sidebar_position: 5
sidebar_label: Benchmarks
---

# Vector index benchmarks (2026-12 latest)

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page contains the current LakeSoul vector-index measurements (updated 2026-12): four-dataset query benchmarks (python/datafusion/pgwire × index/exact, single/batch, p50/p90/p99/recall/QPS), latest build costs, the 1000-round deferred upsert/compaction run, the cache/mmap fixes, a native pgvector baseline (§9: IVFFlat plus a supplementary HNSW run), including the thread-matched rerun in §9.7, and a FAISS IVFPQ baseline (§10).

See [Configuration](configuration.md), [API reference](api.md), [Architecture and cache](architecture.md), [Cache design](cache-design.md), [Upsert and Compaction](upsert-compaction.md) and [IVF-RaBitQ build optimization](ivf-rabitq-build.md).

> **Measurement scope (important)**: §2–§8 data is from deferred-only tables with explicit proof rebuild. Single-query runs use **20 queries** by default (not 200; the **§4.2 SIFT re-test uses 200**); batch is one native call (nq shown per table). Single latency is the p50/p90/p99 of real per-query API calls; batch p50/p90/p99 come from the harness chunk-normalized sampling, not from the total wall time of one call. **The native pgvector baseline in §9 uses a separate scope** (native PostgreSQL, 200 sequential single-connection queries, backend `VmHWM`); §9.5 adds an untuned HNSW run with the same query scope; §9.7 is the thread-matched rerun (4 build workers, 16-way query concurrency) used by the article comparison; §10 is the FAISS IVFPQ baseline (4 OpenMP build threads, 16-way batch query; FAISS batch uses OpenMP=16 internally and chunk-normalized P99, matching LakeSoul batch). These sections use separate scopes and must not be compared directly with the LakeSoul data in §2–§8.

## 1. Latest summary

| Dataset | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| deep | index | 32 | 23.72 | 31.00 | 92.14 | 37.5 | 0.9645 | 1136 | 1.20 | 0.9535 |
| deep | index | 64 | 27.90 | 50.92 | 131.66 | 28.4 | 0.9730 | 1053 | 1.46 | 0.9695 |
| deep | exact | 32 | 65.05 | 77.78 | 824.94 | 8.9 | 0.9850 | 39 | 60.23 | 0.9707 |
| deep | exact | 64 | 68.34 | 96.38 | 819.74 | 8.6 | 0.9975 | 39 | 60.62 | 0.9902 |
| sift | index | 64 | 2.86 | 3.12 | 3.79 | 306.3 | 0.9764 | 2266 | 0.50 | 0.9748 |
| sift | exact | 64 | 10.85 | 23.00 | 165.09 | 52.4 | 0.9999 | 957 | 1.36 | 0.9997 |
| gist | index | 64 | 5.16 | 15.60 | 63.67 | 94.8 | 0.9805 | 1566 | 0.73 | 0.9789 |
| gist | exact | 64 | 158.54 | 170.06 | 294.54 | 5.9 | 0.9995 | 43 | 51.75 | 0.9979 |
| glove | index | 64 | 5.92 | 9.69 | 57.11 | 105.2 | 0.8745 | 1815 | 0.59 | 0.8664 |
| glove | index | 128 | 6.02 | 13.66 | 64.43 | 89.4 | 0.9260 | 1443 | 0.81 | 0.9148 |
| glove | index | 512 (reference) | 7.07 | 19.87 | 106.52 | 68.2 | 0.9730 | 735 | 1.60 | 0.9719 |

Highlights:

- **Index queries are now millisecond-level**: SIFT single p50 2.9–7.3 ms, gist 5.2–9.4 ms, deep (9.99M×96) 22.8–29.9 ms; glove single p50 5.9–8.9 ms at nprobe 64/128 (7–11 ms at 512). Batch QPS: sift 1953–2327, gist 1560–1690, deep 990–1145; glove depends strongly on nprobe: 64 → 1679–1880, 128 → 1298–1443, 512 → 701–754.
- **Glove needs a nprobe trade-off**: recall is 0.8664 at nprobe=64, 0.9148 at 128, 0.9516 at 256 and 0.9719 at 512. At 512 each query probes about 591k rows, 4x more than 128 and 8x more than 64. Recommendation: lower the default from 512 to **128** (recall 0.9148 with 1298–1443 batch QPS); use **256** (recall 0.9516, ~1015 batch QPS) or 512 when higher recall is required.
- **Exact rerank is dominated by candidate reads**: single p50 11–162 ms (SIFT 10.9–25.5 ms; deep 64–72 ms; glove/gist higher because of the payload reads, about 48–162 ms); batch QPS 38–957 (SIFT re-test 731–957, deep still only about 38–40); exact recall approaches 1.0.
- **python/datafusion/pgwire are within the same order of magnitude**; differences come from encoding and cold start, not from the index.
- **GIST-960 `top_k=10` (MinIO run, §4.5)**: index recall@10 0.9650 single / 0.9680 batch; exact recall@10 1.0000 / 0.9980.
- **1000-round deferred upsert/compaction**: recall 0.9823–0.9909, p50 median 2.89 ms, segK always 1, 46 retrains; the periodic GC of that historical run (then a direct sweep) reclaimed 26,334 objects / 30.7 GB and kept the bucket at 240–880 MB.
- **Native pgvector baseline (§9)**: on PostgreSQL 14.5 + pgvector 0.8.0 IVFFlat, sequential single-query p50 (recall@100) is: SIFT 27.3–458.2 ms (0.9761–0.9999), GIST 209.8–722.1 ms (0.9352–0.9993), GloVe 51.5–210.0 ms (0.8629–0.9629), Deep 136.8–568.7 ms (0.9746–0.9932); build 35.1–734.7 s and build RSS 2193–8308 MiB. This is the real PostgreSQL pgvector extension baseline (not LakeSoul's compatibility interface), measured under different algorithm/interface scopes than §4; see §9.
- **Native pgvector HNSW supplement (§9.5)**: one untuned HNSW configuration (`m=16`, `ef_construction=64`, 4 parallel build workers + leader, `maintenance_work_mem=8GB`, `ef_search=100/200/400`). Build 136.0–3404.2 s, index 782.2–7684.4 MiB, leader VmHWM 2132.4–12372.9 MiB; sequential single-query QPS 8.72–401.11 and recall@100 0.6019–0.9950. The §9.5 run was untuned; §9.7 adds the 4-worker-build / 16-way-query matched HNSW run, including a tuned GloVe configuration (`m=32`, `ef_construction=128`, `ef_search=800` recall 0.90313) and Deep.
- **Thread-matched rerun (§9.7)**: 4 build workers for both systems and 16-way query concurrency. pgvector IVFFlat build 17.2–277.6 s, index 521.8–3906.7 MiB; matched-recall QPS 32.68–379.77 at recall 0.9709–0.9850. LakeSoul matched run build 2.4–49.5 s, index 151.7–1503.8 MiB; QPS 872.77–2290.13 at recall 0.9517–0.9790. The HNSW matched-run build/query tables and the tuned GloVe HNSW configuration are in §9.7.
- **FAISS IVFPQ baseline (§10)**: 4 OpenMP build threads; query is a single-process batch with 16 OpenMP threads (`--mode batch`) and chunk-normalized P99; high-m configuration (SIFT 128, GIST 960, GloVe 200, Deep 96; `nbits=8`). Matched-recall QPS 755.12 / 36.46 / 342.59 / 730.40; build 21.2–159.6 s, index 130.0–991.3 MiB, build RSS 787.5–7456.1 MiB, matched-point search RSS 277.5–1290.4 MiB. LakeSoul QPS is 1.2–37.2× at similar recall and build is 3.2–8.1× faster.

### Why is GloVe's batch QPS lower than GIST's?

This is not a typo, and a smaller dimension does not automatically mean faster batches. The candidate volume is determined by `nprobe/nlist`, not only by the row count:

- glove: nlist=1024, nprobe=512 → probes **50%** of the index, about **591k** candidate rows per query;
- gist: nlist=256, nprobe=64 → probes **25%**, about **250k** candidate rows per query;
- a controlled run at the same `batch_nq=1000`: glove **723.7 QPS** (recall 0.9713) vs gist **1474.8 QPS** (recall 0.9789), confirming that glove's 512 probes are the main cause.

Lowering glove's nprobe to 64/128 brings batch QPS back to 1679–1880/1298–1443 at the cost of recall 0.8664/0.9148.

## 2. Environment and method

### 2.1 Environment

| Item | Value |
|---|---|
| CPU | KVM x86_64, 16 vCPU, AVX2 + AVX-512 |
| Memory | ~60 GiB, no swap; shared host |
| Storage | MinIO `http://127.0.0.1:9000`, bucket `lakesoul-bench2`, path-style |
| Metadata | PostgreSQL 14, `127.0.0.1:5432/lakesoul_bench` |
| L2 | `LAKESOUL_INDEX_SSD_BYTES=1GiB` |
| Entries | `table.search` (single) / native batch / datafusion SQL / pgwire |
| Index | deferred-only with explicit proof rebuild; small-segment heap-read + bounded mmap LRU |

### 2.2 Datasets and configuration

| Dataset | Rows | dim | Metric / normalized | nlist | bits | probes | batch_nq |
|---|---:|---:|---|---:|---:|---|---:|
| deep-image-96 | 9,990,000 | 96 | IP / yes | 1024 | 7 | 32, 64 | 10000 |
| sift-128 | 1,000,000 | 128 | L2 / no | 256 | 7 | 64 | 10000 |
| glove-200 | 1,183,514 | 200 | IP / yes | 1024 | 7 | **64, 128 (recommended); 512 (reference)** | 10000 |
| gist-960 | 1,000,000 | 960 | L2 / no | 256 | 7 | 64 | 1000 |

### 2.3 Configuration and thread counts

**Run semantics**

| Parameter | Value | Notes |
|---|---|---|
| Host | 16 vCPU / ~60 GiB / no swap | shared host |
| Table format | Vortex, `hash_bucket_num=4`, primary key `id` | four parallel shards |
| Index maintenance | automatic (`vector_index_columns` declared; no legacy policy property) | explicit `build_table_index(rebuild=True)` / full-table `rebuild_vector_index()` (publishes proof) before queries |
| nlist / bits / sample_per_centroid | see 2.2 (deep/glove nlist=1024, sift/gist nlist=256; bits=7; default sample_per_centroid=64) | build parameters |
| nprobe | deep 32/64; sift 64; gist 64; glove 64/128/256/512 | one fixed nprobe per label |
| top_k | 100 | all queries |
| exact_overfetch | 1 | exact-rerank candidate multiplier |
| single queries | 20 (§4.2 SIFT re-test: 200, `BENCH_SINGLE_NQ=200`) | includes the cold first call, no hidden warmup |
| batch_nq | deep/sift/glove 10000; gist 1000 | one native call |
| batch percentiles | 100-query chunks (`CHUNK_NQ=100`) after the full timing call | not per-query latency inside one batch |

**Threads and processes**

| Component | Threads/concurrency | Notes |
|---|---|---|
| Benchmark supervisor | one process | sequences dataset → API → rerank → nprobe |
| setup/build/query workers | one child per stage | fresh process and owned cache per label |
| Python numeric threads | `OMP_NUM_THREADS=1`, `OPENBLAS_NUM_THREADS=1` | avoids BLAS threads polluting latency |
| native batch `parallelism` | 16 (`BENCH_PARALLELISM` default) | `session.batch_search(..., parallelism=16)` |
| python/datafusion single | sequential per-query calls | one query at a time; the query itself uses the session default parallelism |
| pgwire server | `--worker-threads 4`, separate process/connection | benchmark uses owned ports for pgwire and metrics |
| DataFusion SQL path | session default target partitions | this page does not override DataFusion threads |

**Cache and environment** (reset for every query label)

| Variable | Value |
|---|---|
| `LAKESOUL_INDEX_SSD_BYTES` | 1GiB (L2) |
| `LAKESOUL_CACHE` / `LAKESOUL_CACHE_SIZE` | 1 / 1GiB (general LakeSoul cache, not vector index/decoded-block cache) |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | 4GiB (current default is the internal adaptive budget unless overridden) |
| `LAKESOUL_VECTOR_EX_CODES` | 1 |
| `PYTHONPATH` | `python/src` (locally rebuilt extension) |

**Isolation and cleanup**: one dataset at a time, with its own scratch root and pgwire/metrics ports; no concurrent performance jobs; every label uses a fresh process and an empty cache (the build-cache index-cache is copied in as warm data); PG tables, MinIO prefixes and local caches are removed after the run.

### 2.4 Measurement

- `top_k=100`; recall@100 against the HDF5 ground truth;
- **single**: 20 real queries through the per-query API (§4.2 SIFT re-test: 200); reports p50/p90/p99 and QPS (including the cold first query); percentiles use linear interpolation — with 20 samples p99 is close to the maximum and sensitive to the first cold call, while with 200 samples it is roughly the third-largest value, so the §4.2 re-test p99 is not directly comparable with the old table;
- **batch**: one native call for the whole query set; QPS = nq / wall; p50/p90/p99 are chunk-normalized harness samples;
- every run uses its own process/scratch/ports; queries start right after the build; tables and objects are cleaned afterwards;
- all three APIs run index/exact; deep uses nprobe=32/64, glove additionally compares nprobe 64/128/256 (index), gist uses 64.

### 2.5 Reproduce

```bash
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_bench?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test LAKESOUL_PG_PASSWORD=lakesoul_test
BENCH_SINGLE_NQ=20 BENCH_BATCH_NQ=10000 BENCH_PROBES=64,128 \
PYTHONPATH=python/src python/.venv/bin/python .bench/bench.py \
  --datasets glove --apis python datafusion pgwire --rerank index \
  --output-dir /tmp/bench/glove --scratch-root /tmp/nbatch-glove \
  --port 16644 --metrics-port 29192
```

Run one dataset at a time; full deep uses 9.99M rows, so reserve ≥20 GiB free disk and 30 GiB of memory headroom. The §4.2 SIFT re-test uses `BENCH_SINGLE_NQ=200` (`--datasets sift --rerank index exact`) and a metadata environment initialized with the current RBAC script (55438/lakesoul_verify at the time); all other settings match the command above.

## 3. Build (latest code)

Explicit `build_table_index(rebuild=True)` (publishes source proof); one build, four buckets:

| Dataset | Rows | nlist/bits | Build s | Build RSS MiB | Index MiB | Objects |
|---|---:|---|---:|---:|---:|---:|
| deep-image-96 | 9,990,000 | 1024/7 | 82.3 | 1132 | 1576.9 | 12 |
| gist-960 | 1,000,000 | 256/7 | 42.3 | 1260 | 899.1 | 12 |
| glove-200 | 1,183,514 | 1024/7 | 15.2 | 877 | 334.1 | 12 |
| sift-128 | 1,000,000 | 256/7 | 4.1 | 540 | 159.1 | 12 |

Build time grows mainly with dimension; the 12 objects are the measured total of pack/selector objects for the four hash buckets.

## 4. Four-dataset query results

The `nlist` for each dataset in this section: deep-image-96 **1024**, glove-200 **1024**, sift-128 **256**, gist-960 **256** (same as §2.2; each dataset subsection heading also states it). The `nprobe` values below probe within that `nlist`.

### 4.1 deep-image-96 (9.99M rows, IP, nlist=1024)

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 32 | 23.72 | 31.00 | 92.14 | 37.48 | 0.9645 | 1135.74 | 1.20 | 1.28 | 1.33 | 0.9535 |
| python | index | 64 | 27.90 | 50.92 | 131.66 | 28.36 | 0.9730 | 1052.58 | 1.46 | 1.53 | 1.94 | 0.9695 |
| python | exact | 32 | 65.05 | 77.78 | 824.94 | 8.94 | 0.9850 | 38.76 | 60.23 | 60.86 | 61.38 | 0.9707 |
| python | exact | 64 | 68.34 | 96.38 | 819.74 | 8.55 | 0.9975 | 38.52 | 60.62 | 61.30 | 61.83 | 0.9902 |
| datafusion | index | 32 | 23.15 | 30.73 | 74.88 | 39.40 | 0.9645 | 1144.62 | 1.24 | 1.30 | 1.44 | 0.9535 |
| datafusion | index | 64 | 29.87 | 50.88 | 115.84 | 28.61 | 0.9730 | 1054.73 | 1.50 | 1.57 | 2.20 | 0.9695 |
| datafusion | exact | 32 | 64.35 | 73.68 | 846.54 | 8.93 | 0.9850 | 38.79 | 60.24 | 61.02 | 62.26 | 0.9707 |
| datafusion | exact | 64 | 71.71 | 92.08 | 850.59 | 8.43 | 0.9975 | 38.58 | 60.69 | 61.50 | 62.47 | 0.9902 |
| pgwire | index | 32 | 22.78 | 28.77 | 73.58 | 41.16 | 0.9645 | 1083.24 | 1.36 | 1.41 | 1.64 | 0.9535 |
| pgwire | index | 64 | 29.93 | 51.78 | 121.29 | 28.27 | 0.9730 | 990.35 | 1.59 | 1.69 | 2.15 | 0.9695 |
| pgwire | exact | 32 | 67.58 | 79.88 | 882.83 | 8.53 | 0.9850 | 40.40 | 57.55 | 58.26 | 59.14 | 0.9707 |
| pgwire | exact | 64 | 67.56 | 87.59 | 887.00 | 8.43 | 0.9975 | 40.32 | 57.78 | 58.51 | 59.03 | 0.9902 |

### 4.2 sift-128 (1M rows, L2, nlist=256)

> **2026-12-15 re-test**: this table is a re-run on the current branch `df9a0a161`; `single` uses 200 queries (`BENCH_SINGLE_NQ=200`), and all other settings match §2.3 (nlist=256, bits=7, nprobe=64, batch_nq=10000, L2=1GiB, `exact_overfetch=1`, 4 hash buckets). In the old 20-query sample, python index had a 714.4 ms first query, making single QPS 23.85 < exact 32.45; the re-test's first query is 54.2 ms, and index single QPS is 306.33 > exact 52.39. Compared with the pre-merge `a8dda4687` table, batch index QPS is about 15–20% lower while exact batch is higher; the configuration is unchanged and the difference comes from the current branch build and shared host. The re-test used the current RBAC metadata environment `55438/lakesoul_verify` (5432/lakesoul_bench lacks the vector ledger privilege and the build failed), with a `test-fast` pgwire build; index and query data remained on MinIO `lakesoul-bench2`. Percentiles use linear interpolation: in the old 20-query table p99 is close to the maximum and python index's 714.4 ms first call dominated the old p99 of 583.45 ms; with the 200-query re-test python index has only 2/200 queries >10 ms, so p99 is 3.79 ms; using only the first 20 re-test queries, index p99 would still be 49.32/62.24/45.77 ms. Exact still has 10/200 python queries >50 ms, with python exact p99 at 165.09 ms.

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 2.86 | 3.12 | 3.79 | 306.33 | 0.9764 | 2266.03 | 0.50 | 0.52 | 0.55 | 0.9748 |
| python | exact | 64 | 10.85 | 23.00 | 165.09 | 52.39 | 0.9999 | 957.14 | 1.36 | 1.41 | 1.47 | 0.9997 |
| datafusion | index | 64 | 6.57 | 7.35 | 11.26 | 138.46 | 0.9764 | 2327.45 | 0.51 | 0.54 | 0.66 | 0.9748 |
| datafusion | exact | 64 | 19.92 | 23.11 | 28.21 | 47.10 | 0.9998 | 892.85 | 1.37 | 1.43 | 2.01 | 0.9997 |
| pgwire | index | 64 | 7.32 | 7.82 | 10.17 | 130.75 | 0.9764 | 1952.91 | 0.64 | 0.67 | 0.81 | 0.9748 |
| pgwire | exact | 64 | 25.51 | 29.21 | 40.77 | 37.26 | 0.9998 | 730.89 | 1.90 | 2.01 | 2.42 | 0.9997 |

### 4.3 glove-200 (1.18M rows, IP, nlist=1024)

nprobe=64/128 (recommended, index) comparison:

| API | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| datafusion | 64 | 8.68 | 12.88 | 53.30 | 83.50 | 0.8745 | 1880.37 | 0.64 | 0.67 | 0.70 | 0.8664 |
| datafusion | 128 | 8.87 | 16.51 | 56.96 | 75.15 | 0.9260 | 1405.31 | 0.83 | 0.86 | 0.89 | 0.9148 |
| pgwire | 64 | 8.13 | 11.63 | 51.30 | 89.53 | 0.8745 | 1678.68 | 0.80 | 0.84 | 1.03 | 0.8664 |
| pgwire | 128 | 8.62 | 15.26 | 59.15 | 77.73 | 0.9260 | 1298.44 | 1.02 | 1.06 | 1.10 | 0.9148 |
| python | 256 | 6.11 | 17.89 | 81.96 | 78.9 | 0.9580 | 1015 | 1.06 | 1.11 | 1.14 | 0.9516 |
| python | 64 | 5.92 | 9.69 | 57.11 | 105.22 | 0.8745 | 1815.11 | 0.59 | 0.61 | 0.65 | 0.8664 |
| python | 128 | 6.02 | 13.66 | 64.43 | 89.38 | 0.9260 | 1443.06 | 0.81 | 0.86 | 1.03 | 0.9148 |

nprobe=512 (reference, index + exact):

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 512 | 7.07 | 19.87 | 106.52 | 68.17 | 0.9730 | 735.03 | 1.60 | 1.70 | 2.06 | 0.9719 |
| python | exact | 512 | 162.40 | 170.07 | 354.12 | 5.74 | 0.9945 | 132.08 | 16.71 | 16.99 | 17.50 | 0.9919 |
| datafusion | index | 512 | 11.22 | 23.22 | 104.74 | 55.21 | 0.9730 | 753.63 | 1.60 | 1.68 | 1.84 | 0.9719 |
| datafusion | exact | 512 | 49.77 | 62.70 | 264.42 | 15.75 | 0.9945 | 132.52 | 16.76 | 17.04 | 17.61 | 0.9919 |
| pgwire | index | 512 | 10.07 | 20.45 | 94.05 | 60.98 | 0.9730 | 701.54 | 1.79 | 1.86 | 1.94 | 0.9719 |
| pgwire | exact | 512 | 47.64 | 58.37 | 288.19 | 15.80 | 0.9945 | 133.42 | 16.55 | 16.73 | 17.17 | 0.9919 |

### 4.4 gist-960 (1M rows, L2, nlist=256)

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.16 | 15.60 | 63.67 | 94.81 | 0.9805 | 1566.32 | 0.73 | 0.75 | 0.79 | 0.9789 |
| python | exact | 64 | 158.54 | 170.06 | 294.54 | 5.95 | 0.9995 | 42.61 | 51.75 | 52.16 | 52.50 | 0.9979 |
| datafusion | index | 64 | 9.43 | 20.60 | 61.91 | 68.39 | 0.9805 | 1690.07 | 0.84 | 0.89 | 0.91 | 0.9789 |
| datafusion | exact | 64 | 53.19 | 64.12 | 247.33 | 15.16 | 0.9990 | 42.71 | 52.03 | 52.85 | 53.57 | 0.9979 |
| pgwire | index | 64 | 8.07 | 18.31 | 59.04 | 76.81 | 0.9805 | 1560.14 | 1.31 | 1.34 | 1.40 | 0.9789 |
| pgwire | exact | 64 | 50.10 | 63.48 | 203.91 | 16.61 | 0.9990 | 43.98 | 50.64 | 51.57 | 51.87 | 0.9979 |

A separate `top_k=10` run is in §4.5.

### 4.5 gist-960 top_k=10 (MinIO supplementary run; nlist=256)

This supplement measures the common `top_k=10` setting on the full GIST-960
dataset with **all table data and index objects on MinIO**
(`s3://lakesoul-bench2/...`), using the Python API and the same dataset/index
configuration as §4.4: 1,000,000 rows, dim 960, L2, nlist=256, bits=7,
nprobe=64, 4 hash buckets, Vortex, L2=1GiB, `exact_overfetch=1`.
Run on 2026-12-15 on a 16 vCPU / 60 GiB shared host with the `test-fast`
Python extension and the PostgreSQL 14 schema on port 55438. The 1M rows were
loaded as 20 × 50k commits (63.6 s total); this write phase committed data
only (`write_arrow` never builds a vector index under deferred maintenance).
`rebuild_vector_index()` then took 16.6 s and built the single proof-backed
generation used for the queries; index 857 MiB (table 2.58 GiB). The measurement
conventions follow the native-batch harness: 20 sequential single calls (first
call included), one 1000-query native batch call, and separate 100-query chunk
samples for batch percentiles after the full-batch timing.

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall@10 | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall@10 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.25 | 17.60 | 57.92 | 96.55 | 0.9650 | 1704.87 | 0.66 | 0.67 | 0.68 | 0.9680 |
| python | exact | 64 | 52.04 | 78.26 | 295.98 | 14.44 | 1.0000 | 74.67 | 1.35 | 6.16 | 19.61 | 0.9980 |

- The exact first call was 343.8 ms; exact batch chunk samples dropped from
  1961 ms for the first 100 queries to about 133–177 ms steady-state.
- Compared with the `top_k=100` MinIO table in §4.4, index recall@10 is lower
  (0.9650/0.9680 vs 0.9805/0.9789) because top-10 and top-100 recall are
  different metrics; index throughput is similar or slightly higher (batch
  1705 vs 1566 QPS; single 96.6 vs 94.8 QPS). Exact is cheaper at top-10
  (single p50 52.0 ms vs 158.5 ms; batch 74.7 vs 42.6 QPS) because fewer
  candidate payload rows are read.

### 4.6 Observations

- **API entries**: for the same dataset/parameters, python/datafusion/pgwire index single QPS and latency are in the same order of magnitude; at glove nprobe=128 the batch QPS is 1443/1405/1298 respectively, smaller than the nprobe effect.
- **Glove nprobe choice**: 64 for throughput (batch 1679–1880 QPS, recall 0.8664); 128 as the balance (1298–1443 QPS, recall 0.9148); 256 for higher recall (~1015 QPS, recall 0.9516); 512 for the highest recall (701–754 QPS, recall 0.9719). A default of 128 is recommended, adjusted to the application's recall target.
- **Exact rerank cost**: deep exact batch is only ~38–40 QPS (each candidate reads the 10M-row payload); sift exact batch ~731–957 (re-test), gist ~43, glove ~132–133.
- **p99 spikes**: the occasional 500–900 ms single p99 values are first-call cold starts (snapshot/segment loading), not steady state.
- **Exact p99 by entry point (SIFT re-test)**: python exact has p50 10.85 ms, lower than datafusion's 19.92 ms, but p99 165.09 ms, well above datafusion's 28.21 ms (pgwire 40.77 ms). This is not an index difference: python's id-only single query uses the native batch fast path (`_native_id_only_search` → `batch_search(nq=1, parallelism=1)`), with the first ~20 queries visibly higher (up to 508.2/191.0/164.8 ms, consistent with payload decoded-block cache warm-up), then a faster steady state but a heavier tail; datafusion/pgwire take the SQL/vector-exec path with a steady ~20–28 ms and a flatter tail (first call 195.7/178.9 ms). All three use the same index and candidate set with consistent recall (0.9998–0.9999); the p99 difference comes from the entry execution path and cold-start tail, not from different index implementations.
- **Single vs batch recall**: consistent for the same settings (20/200 vs 10000 query samples differ slightly; the returned IDs for the same query were verified to match).


### 4.7 Cold-start data

The `nlist` values are those in the §4 introduction: 1024 for deep-image-96/glove-200 and 256 for sift-128/gist-960.

The first `single` call includes snapshot resolution, selector/segment loading and initial cluster decoding with a fresh process/cache; `first_ms` is exactly that first call (no hidden warmup). The first batch call covers all queries, so it is not a cold-start latency.

| Dataset | rerank | first_ms (python / datafusion / pgwire) | steady p50 (python) | first / p50 |
|---|---|---:|---:|---:|
| deep-image-96 (np=32) | index | 105.7 / 84.2 / 82.7 ms | 23.7 ms | 4.5x |
| deep-image-96 (np=32) | exact | 999.2 / 1026.3 / 1069.2 ms | 65.1 ms | 15.4x |
| sift-128 (np=64) | index | 54.2 / 69.3 / 52.9 ms | 2.86 ms | 18.9x |
| sift-128 (np=64) | exact | 508.2 / 195.7 / 178.9 ms | 10.85 ms | 46.8x |
| glove-200 (np=512) | index | 125.8 / 122.8 / 110.5 ms | 7.1 ms | 17.7x |
| glove-200 (np=512) | exact | 394.9 / 310.5 / 339.7 ms | 162.4 ms | 2.4x |
| gist-960 (np=64) | index | 73.1 / 68.9 / 66.9 ms | 5.2 ms | 14.1x |
| gist-960 (np=64) | exact | 322.1 / 287.5 / 235.8 ms | 158.5 ms | 2.0x |

Glove cold start by nprobe (python index): 64 → 67.9 ms, 128 → 75.6 ms, 256 → 95.8 ms, 512 → 125.8 ms.

Takeaways:

- index-only cold start is typically **50–150 ms**; in the SIFT re-test the first call is 52.9–69.3 ms across the three entries (python 54.2 ms), and the 714 ms first call from the 20-query run did not recur in the 200-query re-test;
- exact cold start is much higher (**160–1069 ms**; SIFT re-test 178.9–508.2 ms) because candidates are re-read from payload files; deep with 10M rows is the worst;
- use `table.warmup_vector_index(nprobe=...)` or reuse a session/process that has already served queries when first-query latency matters;
- cold-start numbers are sensitive to OS page cache, host load and object-store jitter; treat them as orders of magnitude, not strict cross-system comparisons.

## 5. 1000-round deferred upsert/compaction

SIFT 100k → 600k, 1000 rounds × (1500 upserts: 1000 override + 500 append), automatic unified maintenance daemon, nlist=1024, nprobe=128, K=2, `shard_max_delta_ratio=0.1`; periodic GC every 3 minutes (`grace=0, keep_generations=1`). The run used the direct vector GC API that has since been disabled; the unified worker's registry-backed automatic GC now reclaims the same retired generations.

| Metric | Result |
|---|---|
| Recall over the whole run | 0.9823–0.9909 |
| p50 / p99 median | 2.89 ms / 6.92 ms |
| Median per-round write | 0.053 s |
| segK | always 1 |
| Retrains | 46 (about every 21 rounds) |
| Periodic GC (historical direct sweep) | 197 passes, 26,334 objects / **30.7 GB** reclaimed |
| Bucket size | 240–880 MB plateau; 815 MB after rebuild; 568 MB / 135 packs after final GC |
| After rebuild / after GC | p50 4.69/3.57 ms, p99 8.61/5.54 ms, recall 0.99 |
| Auto-GC | 7,330 passes, objects_deleted=0 (history budget + same-generation exclusion) |
| Peak maps | 1,349 (vs 26k–63k at the same stage before the mmap fix) |

Full percentiles, GC logs and the raw JSON were captured by the benchmark run; the raw artifacts are archived outside the repository.

## 6. Cache and mmap (latest)

- L2 used `LAKESOUL_INDEX_SSD_BYTES=1GiB`; these numbers predate the later mmap-view reductions of cluster metadata;
- segments up to 1 MiB are read into memory; only larger segments are mmap-ed, and the number of retained mappings is bounded by `LAKESOUL_SEGMENT_MAPPING_LIMIT` (default 4096). Before the fix every segment kept a permanent mapping, long runs exhausted `vm.max_map_count` (65530) and unrelated allocations failed; the 1000-round run keeps peak maps at 1,349.
- See [Cache design](cache-design.md) for details.

## 7. Known limitations

1. **Single-query sample crop**: every dataset uses 20 single queries to bound the total run time; the p50/p90/p99 are quantiles of those 20 samples and are suitable for trend comparisons.
2. **Exact rerank cost**: deep exact batch is ~38–40 QPS; reading the payload for 10M-row candidates is a structural cost.
3. **Cold start**: the first single query includes snapshot/segment loading, which is visible as a several-hundred-ms p99 outlier; use `warmup_vector_index` when first-query latency matters.
4. **Shared host**: QPS varies by about ±10% with other host load; batch/recall are more stable.
5. **API differences**: pgwire/datafusion SQL paths include encoding/transfer/planning costs; python native batch is the throughput ceiling.

## 8. Raw data

- Raw benchmark JSON/JSONL artifacts are not committed to the repository; they are archived with the benchmark run.
- The four-dataset and 1000-round results on this page were produced with the tracked bench sources in `rust/lakesoul-datafusion/benches/` (`vector_upsert_bench.rs`, `vector_rebuild_bench.rs`, `text_index_bench.rs`); rerun those binaries to regenerate the raw files.
- The §4.5 `top_k=10` run stores data and index objects on MinIO and uses the Python API; its raw JSON is archived with the run as well.
- The §9.5 HNSW supplement raw JSON is archived with the run; it is not committed to the repository.
- The §9.7 matched-parallelism raw JSON files are committed under `.bench/pgvector-parallel16/` (`<dataset>_ivfflat.json`, `<dataset>_hnsw.json`) together with the runner and README.
- Each run cleans its PG tables, MinIO prefixes and local caches before finishing.

## 9. Native pgvector baseline (PostgreSQL extension)

To provide an external reference for LakeSoul vector search, this section measures the same four HDF5 datasets as §2.2 on **native PostgreSQL with the pgvector extension**. The main measurements use PostgreSQL's `ivfflat` access method; this is **not** LakeSoul's pgvector-compatible protocol mode (`pgwire`), and it does not use LakeSoul's IVF+RaBitQ index or L1/L2 caches. The main tables cover pgvector **IVFFlat** (`lists`/`probes` correspond to the `nlist`/`nprobe` scope in §2.2); §9.5 adds a supplementary, untuned **HNSW** run (`m=16`, `ef_construction=64`, `ef_search=100/200/400`). Sections 9.1–9.6 are exploratory sequential/serial baselines; §9.7 is the thread-matched rerun used by the article comparison.

### 9.1 Environment and method

| Item | Value |
|---|---|
| PostgreSQL | 14.5 (Docker container, official PostgreSQL 14.5 image) |
| pgvector | 0.8.0 (built from source and installed; `CREATE EXTENSION vector`) |
| Machine | Same 16-vCPU / ~60 GiB shared host as §2.1; Python client on the host, PostgreSQL in the container |
| Server settings | `shared_buffers=4GB`, `effective_cache_size=32GB`, `maintenance_work_mem=4GB`, `max_parallel_maintenance_workers=0`, `work_mem=64MB`, `random_page_cost=1.1` |
| Table | `(id bigint PRIMARY KEY, embedding vector(dim))`; one table per dataset, loaded with binary COPY, `ANALYZE` before the index build |
| Index | `USING ivfflat (embedding vector_l2_ops / vector_ip_ops) WITH (lists=N)`; `lists` corresponds to LakeSoul's `nlist`, `probes` to `nprobe` |
| Distance | sift/gist: L2 (`<->`); glove/deep: L2-normalized train/query vectors with IP (`<#>`) |
| Queries | One connection, sequential execution; each `lists × probes` group uses the first **200** HDF5 test queries; `top_k=100`; no warmup, first query included |
| Session settings | `SET enable_seqscan=off; SET max_parallel_workers_per_gather=0; SET ivfflat.iterative_scan=off; SET ivfflat.probes=N`; `EXPLAIN` confirmed IVFFlat index usage for every group |
| Latency / QPS | Per-query wall-clock latency from the Python `psycopg` client; p50/p90/p99 reported; QPS = 200 / total wall time of the 200 queries |
| Recall | recall@100 against HDF5 `neighbors[:200, :100]`, averaged over queries |
| Build RSS | Peak `VmHWM` from `/proc/<pid>/status` of the PostgreSQL backend running `CREATE INDEX`, read inside the container; includes shared-buffer pages mapped and resident in that backend, excludes other backends, the postmaster and OS page cache |
| Query RSS | Each query group uses a new backend; `VmHWM` after its 200 queries, with the same scope as build RSS |
| Build time | Wall time of the `CREATE INDEX` statement; excludes load, `ANALYZE` and `DROP INDEX` |
| Index size | `pg_relation_size(index)` |

- Sections 9.2/9.3 use **sequential single queries on one connection**; they are the historical serial baseline, not the article comparison. §9.7 is the 4-worker-build / 16-way-query matched rerun. pgvector IVFFlat stores full-precision float32 vectors, unlike LakeSoul's IVF+RaBitQ index.
- GIST-960 is high-dimensional and slow per query; to bound the total run, GIST only completed `lists=256` with `probes=16/64` (`lists=1024` and `probes=256` were not run). The other three datasets cover multiple `lists` and `probes` combinations.
- Load time (table creation + binary COPY): sift-128 9.0 s, gist-960 125.4 s, glove-200 25.0 s, deep-image-96 110.8 s; load time is excluded from build time.

### 9.2 Build results

| Dataset | Rows | dim | lists | Build s | Build RSS MiB | Index MiB |
|---|---:|---:|---:|---:|---:|---:|
| sift-128 | 1,000,000 | 128 | 256 | 35.1 | 2193 | 521.9 |
| sift-128 | 1,000,000 | 128 | 1024 | 135.7 | 2726 | 525.2 |
| gist-960 | 1,000,000 | 960 | 256 | 396.1 | 8157 | 3907.8 |
| glove-200 | 1,183,514 | 200 | 256 | 69.4 | 2458 | 1028.5 |
| glove-200 | 1,183,514 | 200 | 1024 | 238.4 | 3939 | 1031.8 |
| deep-image-96 | 9,990,000 | 96 | 256 | 262.9 | 6096 | 3903.4 |
| deep-image-96 | 9,990,000 | 96 | 1024 | 734.7 | 8308 | 3906.5 |

Different `lists` values for one dataset are separate `CREATE INDEX` statements (the previous index is dropped first); each table is loaded once. `Build RSS` includes resident PostgreSQL `shared_buffers` pages, so its absolute values are higher than the LakeSoul process-RSS scope in §3; the two should not be subtracted as the same metric.

### 9.3 Search results

| Dataset | lists | probes | QPS | p50 ms | p90 ms | p99 ms | recall@100 | Query RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | 256 | 16 | 35.25 | 27.34 | 38.30 | 42.49 | 0.9761 | 1059 |
| sift-128 | 256 | 64 | 8.52 | 118.33 | 149.72 | 173.62 | 0.9999 | 1085 |
| sift-128 | 256 | 256 | 2.15 | 458.23 | 473.12 | 612.95 | 0.9999 | 1130 |
| sift-128 | 1024 | 64 | 23.57 | 40.30 | 58.91 | 67.52 | 0.9916 | 1064 |
| gist-960 | 256 | 16 | 4.58 | 209.78 | 279.06 | 390.51 | 0.9352 | 4038 |
| gist-960 | 256 | 64 | 1.43 | 722.15 | 795.32 | 854.55 | 0.9993 | 4179 |
| glove-200 | 256 | 64 | 4.83 | 210.00 | 236.37 | 258.19 | 0.9456 | 1330 |
| glove-200 | 1024 | 64 | 19.26 | 51.46 | 64.42 | 77.41 | 0.8629 | 1365 |
| glove-200 | 1024 | 256 | 5.06 | 197.73 | 223.95 | 240.30 | 0.9629 | 1361 |
| deep-image-96 | 256 | 32 | 1.73 | 568.72 | 676.74 | 1006.24 | 0.9932 | 4036 |
| deep-image-96 | 1024 | 32 | 6.84 | 136.84 | 185.88 | 354.56 | 0.9746 | 4141 |
| deep-image-96 | 1024 | 64 | 3.68 | 266.53 | 337.87 | 428.99 | 0.9931 | 4224 |

Each combination runs 200 queries including the first one; GIST only has the two `lists=256`, `probes=16/64` groups. `Query RSS` is the query backend's `VmHWM`, again including resident `shared_buffers` pages.

### 9.4 Observations and limitations

- **Parameter trade-offs match the existing benchmark**: larger `probes` raises recall and cost; larger `lists` lowers the scanned candidate fraction (`probes/lists`) for the same `probes`, reducing latency and recall. On SIFT, `lists=1024, probes=64` (6.25% scanned) gives p50 40.30 ms and recall 0.9916, while `lists=256, probes=64` (25%) gives 118.33 ms and 0.9999; on GloVe, `lists=1024, probes=64` gives 51.46 ms / 0.8629, `lists=256, probes=64` gives 210.01 ms / 0.9456, and `lists=1024, probes=256` (25%) gives 197.73 ms / 0.9629.
- **Build cost grows with dimension, lists and training size**: on SIFT, `lists=256 → 1024` raises build time from 35.1 s to 135.7 s and build RSS from 2193 MiB to 2726 MiB, while the index itself is nearly the same (521.9 → 525.2 MiB); GIST-960 (1M rows, 960-d) takes 396.1 s, 8157 MiB build RSS and 3907.8 MiB index at `lists=256`; GloVe `lists=256 → 1024` takes 69.4 s → 238.4 s and 2458 → 3939 MiB; Deep (9.99M×96) at `lists=256` takes 262.9 s, 6096 MiB build RSS and a 3903.4 MiB index; `lists=1024` takes 734.7 s, 8308 MiB build RSS and a 3906.5 MiB index.
- **Query latency is driven by scan volume and vector dimension**: at the same 25% candidate fraction, GIST-960 (`lists=256, probes=64`, 1M×960) has p50 722.1 ms while GloVe-200 (`lists=256, probes=64`, 1.18M×200) has 210.0 ms; GIST at only 6.25% (`probes=16`) already measures 209.8 ms, close to GloVe at 25%. The full-precision float32 scan cost of 960-d vectors is very visible. pgvector IVFFlat reads full-precision float32 vectors, so dimension and candidate volume translate directly into memory-bandwidth/CPU cost.
- **Both RSS metrics include shared buffers**: query-backend peaks are about 1.0–1.4 GiB for SIFT/GloVe and 3.9–4.1 GiB for Deep and GIST (more 9.99M-row or 960-d table/index pages resident); build RSS is higher, up to 8308 MiB for Deep and 8157 MiB for GIST. This is not "index-only memory", and it is not directly comparable with LakeSoul's query working-set budget (`LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`, default internal adaptive budget).
- **Deep (9.99M×96)**: `lists=256, probes=32` gives p50 568.72 ms and recall 0.9932; `lists=1024, probes=32` gives 136.84 ms / 0.9746; `lists=1024, probes=64` gives 266.53 ms / 0.9931; query RSS is about 3.9–4.1 GiB. Although it has 9.99M rows, the 96-d vectors are short enough that its latency is below GIST-960's 722 ms group.
- **Relationship to LakeSoul §4**: under this sequential-single-query scope, native pgvector IVFFlat p50 is tens to hundreds of milliseconds; LakeSoul's index path for the same datasets in §4 is millisecond-level and supports 16-way batch queries (materially higher batch QPS). This comes mainly from algorithm and interface differences (full-precision scan vs IVF+RaBitQ compressed codes, L1/L2 caches, 16-way batch execution, different memory/RSS scopes) and should not be read as a same-algorithm speed ratio; the pgvector numbers provide an external baseline.
- **Limitations**: the main run covers IVFFlat only; §9.5 adds one untuned HNSW configuration (`m=16`, `ef_construction=64`, `ef_search=100/200/400`), not an HNSW parameter sweep or an upper bound. GIST has only a subset of groups; 200 query samples are suitable for trend-level quantiles; the shared host adds roughly ±10% QPS variation. Raw JSON and the runner are archived outside the repository with the run. §9.7 is the separate thread-matched rerun used for the article comparison.

### 9.5 HNSW supplement

To cover the graph-index path, the same four HDF5 datasets were measured against pgvector 0.8.0's `hnsw` access method in the same PostgreSQL 14.5 container and on the same host. This is one supplementary, **untuned** configuration: `m=16`, `ef_construction=64`; build with `max_parallel_maintenance_workers=4` (one leader plus four parallel workers) and `maintenance_work_mem=8GB`; query on one connection with `max_parallel_workers_per_gather=0`, `hnsw.iterative_scan=off`, `ef_search=100/200/400`, 200 queries, `top_k=100`, no warmup, first query included. Build time is the wall time of `CREATE INDEX` (excluding load, `ANALYZE`, and `DROP INDEX`); index size is `pg_relation_size(index)`; query latency, QPS, recall@100 and query RSS use the same client/measurement code as §9.1. HNSW build RSS is reported in two scopes: leader backend `VmHWM` (same scope as IVFFlat build RSS) and the sampled peak sum of `VmRSS` over the `CREATE INDEX` leader and its four parallel workers (5 processes). The latter counts shared pages in multiple processes, so it is a sampled sum rather than physical memory and is not comparable to the single-process RSS scopes of IVFFlat or LakeSoul.

| Dataset | Build s | Leader VmHWM MiB | 5-process VmRSS peak MiB | Index MiB |
|---|---:|---:|---:|---:|
| sift-128 | 136.0 | 2132.4 | 6689.0 | 782.2 |
| gist-960 | 896.5 | 8496.7 | 26267.7 | 7684.4 |
| glove-200 | 287.0 | 3046.7 | 8525.7 | 1320.9 |
| deep-image-96 | 3404.2 | 12372.9 | 61857.0 | 6609.4 |

| Dataset | ef_search | QPS | p50 ms | p90 ms | p99 ms | recall@100 | Query RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | 100 | 401.11 | 2.35 | 2.941 | 7.318 | 0.94355 | 1316.2 |
| sift-128 | 200 | 254.47 | 3.854 | 4.697 | 10.272 | 0.98185 | 1319.5 |
| sift-128 | 400 | 158.78 | 6.295 | 7.86 | 12.461 | 0.99495 | 1320.5 |
| gist-960 | 100 | 25.47 | 32.378 | 56.376 | 70.992 | 0.775 | 3967.4 |
| gist-960 | 200 | 59.21 | 16.701 | 23.102 | 27.742 | 0.8779 | 4141.3 |
| gist-960 | 400 | 38.77 | 25.632 | 33.556 | 42.44 | 0.93775 | 4179.5 |
| glove-200 | 100 | 167.21 | 5.49 | 8.142 | 11.314 | 0.6019 | 1515.4 |
| glove-200 | 200 | 169.26 | 5.676 | 7.872 | 12.823 | 0.6907 | 1532.4 |
| glove-200 | 400 | 101.39 | 9.841 | 12.505 | 19.33 | 0.75215 | 1544.0 |
| deep-image-96 | 100 | 8.72 | 35.469 | 142.563 | 842.298 | 0.87045 | 4110.3 |
| deep-image-96 | 200 | 92.88 | 10.758 | 16.715 | 21.428 | 0.93365 | 4179.4 |
| deep-image-96 | 400 | 52.71 | 19.041 | 27.021 | 32.068 | 0.96835 | 4179.5 |

Notes:

- The build configuration differs from IVFFlat: HNSW used four parallel workers and `maintenance_work_mem=8GB`, while the IVFFlat baseline used `max_parallel_maintenance_workers=0` and `maintenance_work_mem=4GB`. Build time and RSS are therefore not a same-configuration comparison.
- The three `ef_search` groups per dataset were run in 100 → 200 → 400 order. GIST and Deep report lower QPS at `ef_search=100` than at `ef_search=200`; this is the raw measured result under first-query cold start and shared-host noise.
- Under this `m=16`/`ef_construction=64` configuration, HNSW recall@100 is lower than IVFFlat on GIST and GloVe and below 1.0 on all datasets. HNSW recall is sensitive to `m`, `ef_construction`, and `ef_search`; this run was not tuned, so the numbers are one measured configuration and not an HNSW upper bound.
- Section 9.5 uses sequential single-connection query measurements. §9.7 is the 4-worker-build / 16-way-query matched HNSW rerun used by the article.
- Raw JSON is archived with the run outside the repository (`sift_hnsw.json`, `gist_hnsw.json`, `glove_hnsw.json`, `deep_hnsw.json`).

### 9.6 Reproduce

```sql
CREATE EXTENSION vector;
CREATE TABLE sift (id bigint PRIMARY KEY, embedding vector(128));
-- load the HDF5 train set with COPY ... FROM STDIN WITH (FORMAT BINARY)
CREATE INDEX sift_lists256 ON sift USING ivfflat (embedding vector_l2_ops) WITH (lists = 256);
SET enable_seqscan = off;
SET max_parallel_workers_per_gather = 0;
SET ivfflat.iterative_scan = off;
SET ivfflat.probes = 64;
SELECT id FROM sift ORDER BY embedding <-> $1 LIMIT 100;
```

Start the server with the settings in §9.1; the build, query and RSS measurement scopes are described in §9.1. The pgvector 0.8.0 extension `.so` and SQL files were compiled from source and installed into the PostgreSQL 14 container.

### 9.7 Thread-matched rerun: pgvector IVFFlat and LakeSoul raw data

Sections 9.1–9.6 are sequential/serial exploratory baselines. The article comparison uses a thread-matched rerun: **four build workers** (LakeSoul: four hash buckets; pgvector: `max_parallel_maintenance_workers=4`, `maintenance_work_mem=8GB`, table `parallel_workers=4`, one leader plus four parallel workers) and **16-way query concurrency** (LakeSoul: `batch_search(parallelism=16)`; pgvector: 16 concurrent connections, one sequential query loop per connection). pgvector IVFFlat/HNSW index scans are not parallel-aware (`EXPLAIN` shows no Gather; `max_parallel_workers_per_gather=0`), so 16 concurrent connections are used to match the query concurrency. Query counts match LakeSoul: 10,000 for SIFT/GloVe/Deep and 1,000 for GIST; `top_k=100`; no warmup, first query included; recall@100 over all queries.

Raw JSON lives in `.bench/pgvector-parallel16/` (runner, README, `<dataset>_ivfflat.json`, `<dataset>_hnsw.json`); the LakeSoul raw run record is `.bench/pgvector-parallel16/lakesoul_single1000_final_summary.json` (`lakesoul-single1000-final`, 16-way batch; build and query from the same run). LakeSoul index MiB is converted from raw `index_bytes / 1024²`, matching pgvector's `pg_relation_size / 1024²`; the §3 column was recorded in decimal MB, so use the values below when comparing against pgvector MiB.

#### pgvector IVFFlat build (four parallel workers)

| Dataset | lists | Build s | Leader VmHWM MiB | 5-process VmRSS peak MiB | Index MiB | Table MiB |
|---|---:|---:|---:|---:|---:|---:|
| sift-128 | 256 | 17.2 | 1357.3 | 2156.7 | 521.8 | 558.2 |
| gist-960 | 256 | 186.9 | 7895.7 | 12137.6 | 3907.8 | 4007.6 |
| glove-200 | 1024 | 109.9 | 2510.8 | 2541.3 | 1031.7 | 1027.6 |
| deep-image-96 | 1024 | 277.6 | 7926.2 | 6242.4 | 3906.7 | 4108.8 |

Build RSS reports the leader `VmHWM` and the sampled peak sum of `VmRSS` over five build processes (leader + four workers; sampled every 200 ms). The five-process sum counts shared pages multiple times and is not physical memory. Deep's leader `VmHWM` keeps rising to 7926.2 MiB after workers exit, so the five-process peak (6242.4 MiB) is below the leader peak. Build time excludes load, `ANALYZE`, and dropping an old index.

#### pgvector IVFFlat queries (16 concurrent connections; fixed nlist, probes sweep)

| Dataset | lists | probes | QPS | p50 ms | p90 ms | p99 ms | recall@100 | Query RSS single-backend peak MiB | 16-backend sum MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | 256 | 16 | 379.77 | 38.81 | 57.60 | 84.86 | 0.97093 | 1147.7 | 18353.5 |
| sift-128 | 256 | 32 | 200.26 | 75.39 | 103.42 | 142.43 | 0.99594 | 1156.3 | 18492.1 |
| sift-128 | 256 | 64 | 101.08 | 157.22 | 193.32 | 251.68 | 0.99977 | 1171.9 | 18739.6 |
| gist-960 | 256 | 16 | 59.33 | 251.35 | 347.81 | 446.87 | 0.92524 | 4037.0 | 63353.3 |
| gist-960 | 256 | 32 | 32.68 | 476.91 | 597.10 | 665.81 | 0.98500 | 4149.1 | 65982.4 |
| gist-960 | 256 | 64 | 17.68 | 890.11 | 1035.10 | 1171.94 | 0.99895 | 4216.0 | 67250.3 |
| glove-200 | 1024 | 64 | 214.27 | 70.05 | 95.31 | 135.69 | 0.85973 | 2159.0 | 34485.4 |
| glove-200 | 1024 | 128 | 110.07 | 139.50 | 175.93 | 229.36 | 0.91859 | 2174.2 | 34743.7 |
| glove-200 | 1024 | 256 | 56.26 | 275.36 | 328.98 | 406.19 | 0.96420 | 2194.8 | 35046.5 |
| deep-image-96 | 1024 | 32 | 83.75 | 182.53 | 253.09 | 366.35 | 0.97752 | 4236.8 | 67762.3 |
| deep-image-96 | 1024 | 64 | 42.68 | 360.86 | 474.79 | 644.50 | 0.99284 | 4253.8 | 68057.8 |

Query RSS is the `VmHWM` of the 16 query backends: single-backend peak and 16-backend sum. The sum also double-counts shared buffers and is not physical memory. Each connection executes its queries sequentially; QPS = total queries / group wall time; p50/p90/p99 aggregate all per-query latencies. GIST has 1,000 queries per group; other datasets have 10,000. No warmup; first query included.

#### LakeSoul matched run (16-way batch; build and query from the same run)

| Dataset | Build s | Build RSS MiB | Index MiB | nprobe | recall@100 | QPS | p50 ms | p90 ms | p99 ms | Query RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | 2.4 | 759.5 | 151.7 | 64 | 0.9748 | 2290.13 | 0.51 | 0.53 | 0.55 | 718.5 |
| gist-960 | 19.0 | 4065.3 | 857.4 | 64 | 0.9790 | 1357.50 | 0.89 | 0.91 | 0.91 | 1311.4 |
| glove-200 | 9.9 | 2183.6 | 318.6 | 256 | 0.9517 | 997.52 | 1.18 | 1.24 | 1.53 | 983.3 |
| deep-image-96 | 49.5 | 2220.7 | 1503.8 | 64 | 0.9697 | 872.77 | 1.98 | 2.14 | 2.41 | 3008.6 |

Notes: LakeSoul build is a four-bucket explicit rebuild; query is Python `batch_search(parallelism=16)`. Query RSS is the query process RSS (one process serving 16-way parallelism). The build times/RSS differ from the §3 historical run (different run/host state); build and query here come from the same run. The article `index.md` matches pgvector probes to LakeSoul recall at the same nlist: SIFT probes=16, GIST 32, GloVe 256, Deep 32; LakeSoul GloVe uses nprobe=256.

#### pgvector HNSW build (four parallel workers; GloVe additionally tuned)

| Dataset | m / ef_construction | Build s | Leader VmHWM MiB | 5-process VmRSS peak MiB | Index MiB |
|---|---|---:|---:|---:|---:|
| sift-128 | m=16, efc=64 | 140.3 | 2169.2 | 6869.1 | 782.1 |
| gist-960 | m=16, efc=64 | 890.5 | 8495.1 | 26643.1 | 7684.2 |
| glove-200 | m=16, efc=64 (untuned) | 294.5 | 3173.5 | 8729.0 | 1320.9 |
| glove-200 | m=32, efc=128 (tuned) | 1003.8 | 3901.6 | 11623.5 | 1541.4 |
| deep-image-96 | m=16, efc=64 | 3318.5 | 12372.5 | 61856.2 | 6610.1 |

#### pgvector HNSW queries (16 concurrent connections; valid `ef_search` range)

| Dataset | m / ef_construction | ef_search | recall@100 | QPS | p50 ms | p90 ms | p99 ms | Query RSS single-backend peak MiB | 16-backend sum MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | m=16, efc=64 | 100 | 0.93644 | 3074.87 | 4.54 | 8.09 | 12.56 | 1591.5 | 25363.9 |
| sift-128 | m=16, efc=64 | 200 | 0.97901 | 2221.22 | 6.19 | 11.18 | 16.85 | 1593.0 | 25393.8 |
| sift-128 | m=16, efc=64 | 400 | 0.99439 | 1620.22 | 8.91 | 14.30 | 21.77 | 1590.3 | 25373.6 |
| gist-960 | m=16, efc=64 | 100 | 0.73861 | 53.46 | 43.40 | 901.51 | 925.59 | 3605.9 | 57097.4 |
| gist-960 | m=16, efc=64 | 200 | 0.84466 | 144.13 | 29.72 | 695.15 | 864.74 | 4028.5 | 64181.2 |
| gist-960 | m=16, efc=64 | 400 | 0.91876 | 241.29 | 42.17 | 69.31 | 403.68 | 4159.5 | 66484.1 |
| glove-200 | m=16, efc=64 (untuned) | 100 | 0.61549 | 1086.66 | 6.08 | 11.15 | 261.70 | 2912.2 | 46552.4 |
| glove-200 | m=16, efc=64 (untuned) | 200 | 0.69961 | 1644.51 | 8.53 | 14.61 | 22.48 | 2938.1 | 46949.5 |
| glove-200 | m=16, efc=64 (untuned) | 400 | 0.76446 | 1097.44 | 13.59 | 19.82 | 31.30 | 2944.1 | 47074.6 |
| glove-200 | m=32, efc=128 (tuned) | 100 | 0.73363 | 1954.29 | 7.45 | 10.22 | 17.71 | 2790.5 | 44562.3 |
| glove-200 | m=32, efc=128 (tuned) | 200 | 0.80204 | 1259.15 | 12.53 | 15.98 | 22.86 | 2809.6 | 44901.3 |
| glove-200 | m=32, efc=128 (tuned) | 400 | 0.85735 | 704.08 | 22.57 | 29.21 | 41.37 | 2816.9 | 45013.1 |
| glove-200 | m=32, efc=128 (tuned) | 800 | 0.90313 | 389.36 | 41.30 | 54.20 | 62.16 | 2821.5 | 45096.3 |
| deep-image-96 | m=16, efc=64 | 100 | 0.87153 | 75.35 | 23.43 | 901.77 | 958.18 | 4178.5 | 66852.6 |
| deep-image-96 | m=16, efc=64 | 200 | 0.93493 | 805.30 | 16.05 | 21.93 | 80.62 | 4179.2 | 66865.1 |
| deep-image-96 | m=16, efc=64 | 400 | 0.96996 | 606.57 | 26.02 | 34.52 | 46.79 | 4179.3 | 66868.8 |

Notes:

- HNSW used `m=16`/`ef_construction=64` for SIFT/GIST/Deep and initially GloVe. GloVe at `ef_search=400` reached only 0.76446 recall, so it was rebuilt and rerun with `m=32`/`ef_construction=128`; at `ef_search=800` recall reaches 0.90313, meeting the 0.9 target. Raw files: `glove_hnsw.json` (untuned) and `glove_hnsw_m32_efc128.json` (tuned).
- The tuned GloVe run also tried `ef_search=1600/3200`; both produced a non-monotonic collapse (recall 0.35018, QPS about 3.8k, p50 about 3.7 ms, below `ef_search=100/800`), likely outside the valid range/fallback of pgvector 0.8.0 in this environment. Those rows are excluded and retained only in `glove_hnsw_m32_efc128.json`.
- On GIST/Deep the `ef_search=100` group has lower QPS and long p90/p99 tails (GIST p90 901.5 ms, Deep p90 901.8 ms); this is the raw result under first-query cold start and shared-host variance. HNSW was not exhaustively tuned and is not an upper bound.
- Build RSS reports leader VmHWM and the sampled 5-process VmRSS peak (four workers); query RSS reports single-backend VmHWM and the 16-backend sum. Multi-process sums double-count shared buffers and are not physical memory.

## 10. FAISS IVFPQ baseline (4 build threads, 16-way batch query)

As a third-party compressed-index reference, this section measures FAISS `IndexIVFPQ` (`faiss-cpu 1.13.2`, CPU) on the same four HDF5 datasets. It uses the same `nlist` as LakeSoul and pgvector (256 for SIFT/GIST, 1024 for GloVe/Deep), the same queries (10,000 for SIFT/GloVe/Deep, 1,000 for GIST), `top_k=100`, the same ground truth and recall@100 definition. **One dataset at a time** (SIFT → GIST → GloVe → Deep); each dataset is built and queried before the next starts, and all index files are removed after the run.

**Build scope**: four OpenMP threads (`OMP_NUM_THREADS=4` and `faiss.omp_set_num_threads(4)`); `/proc/self/status` sampled every 200 ms saw at most five threads (main + four OpenMP workers). Build time is `index.train` + `index.add` wall time, excluding HDF5 load and index write; training uses the full train set (FAISS default `max_points_per_centroid=256` sampling), and `add` inserts all rows. Build and query use separate processes; the index is written to disk and read back into memory by the query process. Build RSS is the build process `VmHWM`; query RSS is the query process `VmHWM` (index + test vectors + runtime), the same single-process scope as LakeSoul's query RSS, not the sum over pgvector's 16 backends.

**Query scope (batch, aligned with LakeSoul)**: one process; `faiss.omp_set_num_threads(16)`; one `index.search(test_matrix, 100)` submits the entire query batch, with 16 OpenMP threads inside the call. QPS is total queries / full-batch wall time; P50/P90/P99 use separate 100-query chunk calls after the full-batch timing, normalized by `chunk wall × 1000 / queries in chunk` — a **chunk-normalized** statistic, the same batch scope as LakeSoul's P99, not per-query latency inside the batch. The earlier connection-style mode (16 concurrent query threads, `index.search` with internal OpenMP=1) is kept in `*_search_connections.json` for comparison; the article uses the batch mode.

**Choice of `m`**: to make PQ code bytes comparable to LakeSoul's 7-bit RaBitQ index and obtain comparable recall, a high `m` is used: SIFT 128, GIST 960, GloVe 200, Deep 96 (`nbits=8`; about 1 byte/dimension plus an 8-byte ID). Low-`m` pilots had clearly lower recall: SIFT m=32 reached only 0.765–0.774 at nprobe 16–128; m=64 reached 0.888–0.903; GIST m=480 reached 0.869–0.936. This FAISS IVFPQ configuration is therefore a **high-m (near per-dimension scalar quantization)** configuration, not a low-bit strong-compression point; pilot logs are in `.bench/faiss-ivfpq/pilots/`. Low-m recall ceilings are too low for a same-recall comparison with LakeSoul/pgvector.

### 10.1 Build and space

| Dataset | nlist | m | nbits | Build threads (requested / max sampled) | train s | add s | Build s | Build RSS MiB | Index MiB |
|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| sift-128 | 256 | 128 | 8 | 4 / 5 | 8.65 | 12.51 | 21.2 | 787.5 | 130.0 |
| gist-960 | 256 | 960 | 8 | 4 / 5 | 60.63 | 93.36 | 154.0 | 5316.8 | 925.0 |
| glove-200 | 1024 | 200 | 8 | 4 / 5 | 41.79 | 32.59 | 74.4 | 1877.7 | 235.8 |
| deep-image-96 | 1024 | 96 | 8 | 4 / 5 | 22.81 | 136.83 | 159.6 | 7456.1 | 991.3 |

The sampler observed at most five threads (main + four workers); effective CPU time / wall time was about 3.5 cores (SIFT), 3.5 (GIST), 2.2 (GloVe), and 2.6 (Deep), since FAISS's train/add internals do not saturate four threads at every stage. Index size is the `faiss.write_index` file size (including 8-byte IDs and centroids), converted to MiB; it is not the same object layout as LakeSoul or pgvector, so treat it as a space reference only.

### 10.2 Query QPS, latency and search RSS (batch, OpenMP=16)

| Dataset | nlist | m | nprobe | recall@100 | QPS | p50 ms | p90 ms | p99 ms (chunk) | Search RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | 256 | 128 | 16 | 0.95126 | 2901.72 | 0.38 | 0.41 | 0.47 | 249.4 |
| sift-128 | 256 | 128 | 32 | 0.97050 | 1474.28 | 0.72 | 0.76 | 0.78 | 270.9 |
| sift-128 | 256 | 128 | 64 | 0.97303 | 755.12 | 1.40 | 1.45 | 1.51 | 277.5 |
| sift-128 | 256 | 128 | 128 | 0.97311 | 391.29 | 2.66 | 2.72 | 2.89 | 316.1 |
| gist-960 | 256 | 960 | 16 | 0.89405 | 134.76 | 7.79 | 8.25 | 8.27 | 1259.8 |
| gist-960 | 256 | 960 | 32 | 0.96251 | 64.22 | 15.15 | 15.96 | 16.40 | 1290.4 |
| gist-960 | 256 | 960 | 64 | 0.98134 | 36.46 | 28.79 | 29.95 | 30.66 | 1290.4 |
| glove-200 | 1024 | 200 | 64 | 0.85703 | 1325.77 | 0.82 | 0.89 | 1.11 | 361.3 |
| glove-200 | 1024 | 200 | 128 | 0.91326 | 681.18 | 1.57 | 1.72 | 1.91 | 429.8 |
| glove-200 | 1024 | 200 | 256 | 0.95550 | 342.59 | 3.09 | 3.25 | 3.31 | 497.9 |
| deep-image-96 | 1024 | 96 | 32 | 0.96612 | 730.40 | 1.49 | 1.55 | 1.60 | 1108.8 |
| deep-image-96 | 1024 | 96 | 64 | 0.97658 | 381.41 | 2.83 | 2.98 | 3.12 | 1139.6 |
| deep-image-96 | 1024 | 96 | 128 | 0.97947 | 195.56 | 5.41 | 5.58 | 5.85 | 1178.7 |
| deep-image-96 | 1024 | 96 | 256 | 0.98011 | 99.85 | 10.47 | 10.69 | 10.98 | 1238.4 |

`nprobe` increases down each dataset and QPS decreases; GIST/Deep query counts match the other systems (1,000/10,000). p50/p90/p99 are 100-query chunk-normalized samples (separate calls after timing), not per-query latency inside the batch, matching LakeSoul's batch sampling. Search RSS is single-process `VmHWM` with the index resident.

### 10.3 Matched-recall comparison with LakeSoul and pgvector

| Dataset | FAISS m / nprobe | FAISS recall | FAISS QPS | LakeSoul nprobe | LakeSoul recall | LakeSoul QPS | LakeSoul / FAISS QPS | pgvector probes | pgvector recall | pgvector QPS |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | m=128 / 64 | 0.97303 | 755.12 | 64 | 0.9748 | 2290.13 | 3.0× | 16 | 0.97093 | 379.77 |
| gist-960 | m=960 / 64 | 0.98134 | 36.46 | 64 | 0.9790 | 1357.50 | 37.2× | 32 | 0.98500 | 32.68 |
| glove-200 | m=200 / 256 | 0.95550 | 342.59 | 256 | 0.9517 | 997.52 | 2.9× | 256 | 0.96420 | 56.26 |
| deep-image-96 | m=96 / 32 | 0.96612 | 730.40 | 64 | 0.9697 | 872.77 | 1.2× | 32 | 0.97752 | 83.75 |

FAISS points are the nprobe whose recall is closest to LakeSoul at the same nlist: SIFT nprobe=64, GIST 64, GloVe 256, Deep 32; the recall difference is 0.0018–0.0038. On SIFT, nprobe=128 and 64 differ by only 0.00008 in recall (0.97311 vs 0.97303); the higher-QPS nprobe=64 is used. At nprobe=128, FAISS QPS is 391.29 and LakeSoul/FAISS is about 5.9×, so the direction is unchanged. At similar recall, LakeSoul QPS is **1.2–37.2×** FAISS; FAISS QPS is higher than pgvector (about 2.0× SIFT, 1.1× GIST, 6.1× GloVe, 8.7× Deep) and its index is much smaller than pgvector's. In exchange, FAISS build time is 3.2–9.0× LakeSoul's (21.2–159.6 s vs 2.4–49.5 s); index size is close to LakeSoul (FAISS is 0.66–1.08× LakeSoul; LakeSoul is 1.17–1.52× on SIFT/GloVe/Deep and 0.93× on GIST); build RSS ranges from slightly lower to about 3.4× (Deep 7456.1 vs 2220.7 MiB); search RSS is below LakeSoul's (277.5–1290.4 MiB vs 718.5–3008.6 MiB), since the FAISS index is resident in one process without LakeSoul's cache/decoded working set.

On P99: LakeSoul and FAISS batch are chunk-normalized; pgvector/HNSW are per-query. LakeSoul is lower on 3 of 4 datasets; on Deep, FAISS is 1.60 ms and LakeSoul is 2.41 ms. The article therefore labels P99 as a mixed scope and does not treat it as the same statistic as pgvector/HNSW's per-query P99.

The FAISS IVFPQ result is: at similar recall and index size it is a stronger compressed-search baseline than pgvector (especially QPS on SIFT/GloVe/Deep), but LakeSoul still wins on build speed, QPS and native lakehouse semantics. The gap is smallest on Deep (LakeSoul QPS 1.2×) and largest on GIST (37.2×).

Raw JSON and scripts: `.bench/faiss-ivfpq/` (`<dataset>_build.json`, `<dataset>_search_batch.json` (article scope), `<dataset>_search_connections.json` (earlier 16-thread × OpenMP=1 connection mode), `bench.py`, `pilots/`, `README.md`).
