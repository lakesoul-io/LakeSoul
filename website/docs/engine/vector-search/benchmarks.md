---
sidebar_position: 5
sidebar_label: Benchmarks
---

# Vector index benchmarks (GloVe / SIFT / GIST / Deep-Image)

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page consolidates LakeSoul vector-index measurements on four standard ANN datasets: **build time, build RSS, index size, index/exact rerank, single vs batch queries, nprobe/total_bits effects, L1/L2 cache sizing, cold start, and upsert/compaction behavior**.

All numbers were produced on a local MinIO + PostgreSQL setup through the Python native API and the scripts in `python/.venv`. See [configuration](configuration.md) for knobs and [API reference](api.md) for the interfaces.

> This page replaces the earlier `benchmark-local-file`, `benchmark-minio-large-512m1g` and old `benchmarks` pages. Some old numbers used different batch sizes/parameters and are not directly comparable; see section 9.

## 1. Summary

| Dataset | Main configuration | index single | p50 | index batch | recall | exact single | exact recall |
|---|---|---:|---:|---:|---:|---:|---:|
| GloVe-200 | nlist=1024, bits=7, nprobe=512 | 122.6 QPS | 7.2 ms | 319.6 QPS (200) | 0.9718 | 19.8 QPS / 48.5 ms | 0.9917 |
| SIFT-128 | nlist=1024, bits=7, nprobe=64 | 288.5 QPS | 2.8 ms | 1,278 QPS (200) | 0.9723 | 46.4 QPS / 20.0 ms | 0.9913 |
| GIST-960 | nlist=1024, bits=7, nprobe=64, L1=1GiB | 133.8 QPS | 6.2 ms | 898.9 QPS (1k) | 0.9564 | 17.8 QPS / 54.3 ms | 0.9655 |
| Deep-Image-96 | nlist=1024, bits=7, nprobe=32, L1=2GiB | 122.9 QPS | 5.2 ms | 614.7 QPS (200) | 0.9489 | 14.2 QPS / 66.3 ms | 0.9664 |

Key takeaways:

- **L1 caches whole clusters, but the hot set of a random query stream is close to the whole index**: one query only touches `nprobe × decoded cluster size × buckets` (≈55MB for GIST, ≈48MB for Deep), so 512MiB is enough for a single query; over 200 random queries almost every cluster is touched, and when L1 cannot hold the decoded index the hit rate drops and misses reload from L2/SSD. GIST (887MB) improves 79.5→133.8 QPS and Deep (1.54GB) 48.6→122.9 QPS after raising L1 to 1GiB/2GiB. With locality (repeated/similar queries) or tiny nprobe, 512MiB can still be sufficient.
- **total_bits now supports 1–9** (previously only 1/3/7): each bit adds ~36MB on GloVe and recall rises monotonically; single-query QPS falls from ~176 (1 bit) to ~111 (9 bit). See 3.1 for the full curve.
- **nprobe is the main recall knob**: GloVe nprobe 16→512 raises recall 0.7323→0.9718 while single-query throughput drops 254.8→120.2 QPS; SIFT already reaches 0.9723 at nprobe=64.
- **index-only is much faster than exact**: exact reads the original payload, 2–5× slower per query; GloVe exact at 49 ms remains the main gap.
- **Cold start measured 148 ms (GloVe) / 69 ms (SIFT)**: this comes from the OS page cache holding segments after build, not from an L2 hit; with a cold page cache or on another node the first query falls back to MinIO (~400 ms). exact first queries add payload reads (GIST 293 ms, GloVe 331 ms, Deep 1002 ms).
- **upsert/compaction reclaims space**: GC right after rebuild returns GIST 298→101MB, Deep 45→18MB, GloVe 63→31MB and 4 segments; `rebuild_mode=none` disables auto rebuild.

## 2. Method

### 2.1 Environment

| Item | Value |
|---|---|
| CPU | KVM x86_64, 1 socket / 8 cores / 2 threads, **16 vCPU**, AVX2 + AVX-512 |
| Memory | ~60 GiB, no swap; host not exclusive |
| Storage | MinIO `http://127.0.0.1:9000`, bucket `lakesoul-bench2`, path-style |
| Metadata | PostgreSQL 14, `127.0.0.1:5432/lakesoul_bench` |
| L2 cache | local SSD (`LAKESOUL_CACHE_PATH`) |
| Build | Rust release, `-C target-cpu=native`, `--features ci-unify` |
| API | Python native (`table.search` / `session.batch_search`) |
| Parallelism | batch `parallelism=16` (fixed) |

### 2.2 Datasets

| Dataset | Base | Query | dim | Metric | Normalized | Default nlist | Default nprobe |
|---|---:|---:|---:|---|---:|---:|---:|
| GloVe-200 | 1,183,514 | 10,000 | 200 | IP | yes | 1024 | 512 |
| SIFT-128 | 1,000,000 | 10,000 | 128 | L2 | no | 256 | 64 |
| GIST-960 | 1,000,000 | 1,000 | 960 | L2 | no | 256 | 64 |
| Deep-Image-96 | 9,990,000 | 10,000 | 96 | IP | yes | 1024 | 32, 64 |

Data comes from the [ann-benchmarks](http://ann-benchmarks.com/) HDF5 files. GloVe/Deep vectors are L2-normalized and searched by inner product; SIFT/GIST use raw vectors and L2 distance.

### 2.3 Measurement protocol

| Item | Value |
|---|---|
| `top_k` | 100 |
| Single | 200 real queries, one call each, including the first; reports QPS, `first_ms`, p50/p90/p99 |
| Batch | one complete native batch call; 200 sampled queries for GloVe/SIFT/Deep, 1000 for GIST (dataset default); `nq` shown in tables |
| recall@100 | intersection of returned IDs with exact top-100 over all current vectors |
| RSS | process `VmRSS`, recorded separately for single and batch |
| exact | rerank of ANN candidates with `exact_overfetch=1`, not a full-scan exact kNN guarantee |
| Cache | unless stated, L1=512MiB (`LAKESOUL_VECTOR_MEMORY_BYTES`), L2=1GiB (`LAKESOUL_INDEX_SSD_BYTES`) |
| Cleanup | after each group, drop table, delete MinIO prefix and local cache; one group at a time |

`first_ms` is the first single query in that process, including snapshot resolution, segment load and the first probe; it depends on whether build warming is visible (section 7).

### 2.4 Build and run

```bash
# extension
PROTOC=$PWD/.bench/bin/protoc RUSTFLAGS="-C target-cpu=native" \
  cargo build --release -p lakesoul-python --features ci-unify
cp -f rust/target/release/liblakesoul_python.so python/src/lakesoul/_lib.abi3.so

export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_bench?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test LAKESOUL_PG_PASSWORD=lakesoul_test

# one group: nlist=1024 / bits=7 / nprobe=512, build + index + exact
BENCH_NLIST=1024 BENCH_BITS=7 BENCH_PROBES=512 \
BENCH_L1=512MiB BENCH_BATCH_NQ=200 BENCH_CACHE=1 \
PYTHONPATH=python/src python/.venv/bin/python .bench/bench.py \
  --datasets glove --apis python --rerank index exact \
  --output-dir /tmp/bench/glove-1024-7
```

`.bench/bench.py` handles table creation, writes, index build, queries and cleanup; `BENCH_NLIST`/`BENCH_BITS`/`BENCH_PROBES`/`BENCH_L1`/`BENCH_BATCH_NQ`/`BENCH_CACHE` select the configuration.

## 3. Build: nlist x total_bits

Re-measured on 2026-12-09 (release build, `-C target-cpu=native`, MinIO + PostgreSQL):

| Dataset | nlist | bits | Build s | Build RSS MiB | Index MiB | Index objects |
|---|---:|---:|---:|---:|---:|---:|
| GloVe-200 | 256 | 3 | 9.7 | 851 | 166.4 | 8 |
| GloVe-200 | 256 | 7 | 10.4 | 946 | 310.8 | 8 |
| GloVe-200 | 1024 | 3 | 14.3 | 778 | 174.5 | 8 |
| GloVe-200 | 1024 | 7 | 15.6 | 855 | 318.9 | 8 |
| SIFT-128 | 256 | 3 | 4.3 | 486 | 94.0 | 8 |
| SIFT-128 | 256 | 7 | 5.1 | 587 | 155.0 | 8 |
| SIFT-128 | 1024 | 3 | 6.9 | 538 | 98.4 | 8 |
| SIFT-128 | 1024 | 7 | 7.2 | 477 | 159.4 | 8 |
| GIST-960 | 256 | 3 | 42.1 | 1078 | 399.7 | 8 |
| GIST-960 | 256 | 7 | 44.9 | 1304 | 857.5 | 8 |
| GIST-960 | 1024 | 3 | 57.2 | 778 | 428.9 | 8 |
| GIST-960 | 1024 | 7 | 62.4 | 900 | 886.7 | 8 |
| Deep-Image-96 | 1024 | 7 | 85.5 | 1200 | 1539.7 | 8 |

Observations:

- Build time is dominated by dimensionality: SIFT 4-7s, GloVe 10-16s, GIST 42-62s, Deep 85-91s.
- nlist 256->1024 changes index size by only +5-8% but raises build time by roughly 20-40%.
- Every index has 8 objects (4 buckets x pack + selector).

### 3.1 total_bits = 1..9 curve (GloVe-200)

Configuration: nlist=1024, nprobe=512, L1=512MiB, L2=1GiB, batch 200; single run, QPS varies by about +/-10%.

| total_bits | ex_bits | Index MB | Single QPS / p50 | Batch QPS | recall@100 | Estimator path |
|---:|---:|---:|---:|---:|---:|---|
| 1 | 0 | 102.2 | 176.3 / 4.9 ms | 525.1 | 0.4555 | dedicated binary (ex0) |
| 2 | 1 | 138.3 | 140.9 / 6.5 ms | 341.3 | 0.6998 | 1-bit mask kernel |
| 3 | 2 | 174.5 | 133.2 / 6.8 ms | 336.3 | 0.8372 | dedicated ex2 (C++ layout) |
| 4 | 3 | 210.6 | 123.1 / 7.5 ms | 307.3 | 0.9012 | generic 3-bit (VBMI) |
| 5 | 4 | 246.7 | 124.1 / 7.2 ms | 324.8 | 0.9453 | 4-bit nibble kernel |
| 6 | 5 | 282.8 | 117.3 / 7.6 ms | 260.3 | 0.9644 | generic 5-bit (VBMI) |
| 7 | 6 | 318.9 | 121.7 / 7.3 ms | 303.7 | 0.9718 | dedicated ex6 (C++ layout) |
| 8 | 7 | 355.0 | 110.7 / 7.9 ms | 272.4 | 0.9740 | generic 7-bit (VBMI) |
| 9 | 8 | 391.2 | 111.0 / 7.8 ms | 311.4 | 0.9747 | 8-bit byte kernel |

Notes:

- recall rises monotonically with total_bits: 0.4555 → 0.6998 → 0.8372 → 0.9012 → 0.9453 → 0.9644 → 0.9718 → 0.9740 → 0.9747；
- Each bit adds about 36MB on GloVe (1.18M x 200 dims).
- 1 bit reaches 176 single-query QPS; 7-9 bits stay around 111-122 QPS.
- Production recommendations remain 1/3/7 (dedicated C++-compatible kernels); 4/5/6/8/9 are available for space-recall experiments.

### 3.2 core/ex split (experimental, on-demand)

**Enabled by default on Unix** (set `LAKESOUL_VECTOR_EX_SPLIT=0` to disable): for single-segment clusters whose files can be mapped from L2, L1 keeps only the core (binary codes, ids, scalars) and candidate ex bytes are sliced zero-copy. Multi-segment (base + delta) clusters and unavailable files fall back to the resident layout, so correctness never depends on the cache.

GIST-960 (nlist=1024, nprobe=64, L1=512MiB, L2=1GiB, batch 1000):

| Mode | single QPS / p50 | batch QPS | recall |
|---|---:|---:|---:|
| Split off (`EX_SPLIT=0`, resident ex) | 76.1 / 12.5ms | 377.0 | 0.9564 |
| v1 core/ex split (**default**) | 148.9 / 5.8ms | 1104.7 | 0.9564 |
| **v2 core/ex split** | **152.3 / 5.8ms** | **1111.7** | **0.9564** |

Deep-Image-96 (nlist=1024, nprobe=32, L1=512MiB, batch 200):

| Configuration | single QPS / p50 | batch QPS | recall |
|---|---:|---:|---:|
| Split off (`EX_SPLIT=0`), L2=1GiB | 48.6 / 20.6ms | 65.6 | 0.9489 |
| v1 split (**default**), L2=1GiB, L1=512MiB | **73.0 / 11.9ms** | **521.0** | 0.9489 |
| v2 split, L2=1GiB | 49.8 / 19.5ms | 79.1 | 0.9489 |
| **v2 split, L1=2GiB** (default path at the same capacity) | 122.9 / 5.2ms(default) | 614.7(default) | 0.9489 |
| v2 cold path, L2=1MiB | 27.8 / 35.9ms | 24.4 | 0.9489 |

Recall matches the default path in every configuration; split is now the Unix default (set `LAKESOUL_VECTOR_EX_SPLIT=0` to force the resident path), and cache sizing only affects throughput.

### 3.3 Optional v2 layout and cold path (experimental)

With `LAKESOUL_VECTOR_SEGMENT_V2=1`, new indexes use v2 segments (core first, fixed-stride ex payloads, per-vector CRCs, core CRC, fixed trailer); v1 indexes keep their original path.

- L2 hit: mmap the whole segment and slice candidate ex bytes zero-copy.
- Cold cluster: core/trailer/CRC in one `get_ranges`; candidate ex ranges are fused per pack object (groups of 8 clusters) with per-payload CRC checks.
- Read/CRC failures are retried once and then returned to the affected queries with the concrete cause (segment/cluster/position) instead of degrading silently.

GIST-960（nlist=1024，nprobe=64，L1=512MiB，batch 1000）：

| Path | recall | single QPS / p50 | batch QPS |
|---|---:|---:|---:|
| Default | 0.9564 | 76.1 / 12.5ms | 377.0 |
| v2 split, L2=1GiB | 0.9564 | **152.3 / 5.8ms** | **1111.7** |
| v2 cold path, L2=1MiB | 0.9564 | 25.2 / 37.3ms | 23.9 |

Deep-Image-96 (nlist=1024, nprobe=32, L1=512MiB, batch 200): v2 cold path recall 0.9489, 27.8 QPS / 35.9ms single; v2 split at L2=1GiB recall 0.9489, 49.8 QPS / 19.5ms single.

Coverage (v2 + split):

| Dataset / bits (path) | recall |
|---|---|---:|
| GloVe-200 / bits=7, cold path L2=1MiB | 0.9718 |
| GIST-960 / bits=3, cold path L2=1MiB | 0.9161 |
| GIST-960 / bits=1, warm path L2=1GiB | 0.7459 |
| GIST-960 / bits=5, warm path L2=1GiB | 0.9507 |
| GIST-960 / bits=9, warm path L2=1GiB | 0.9563 |

## 4. Queries: index vs exact, single vs batch

Format: **single QPS / p50 / p90 / p99 / first_ms; batch QPS (nq); recall**. Defaults: L1=512MiB, L2=1GiB.

### 4.1 GloVe-200 (nprobe=512, L1=512MiB)

| nlist/bits | index single | batch (nq) | index recall | exact single | exact batch (nq) | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 137.1 / 6.8 / 8.7 / 10.4 / 107.7 ms | 347.1（200） | 0.8336 | 20.6 / 47.1 / 51.0 / 63.0 / 306.6 ms | 92.6（200） | 0.9981 |
| 256/7 | 51.8 / 18.2 / 21.4 / 26.2 / 160.7 ms | 304.3（200） | 0.9746 | 17.6 / 55.1 / 60.8 / 67.4 / 311.2 ms | 90.8（200） | 0.9997 |
| 1024/3 | 130.4 / 7.0 / 8.3 / 10.4 / 143.5 ms | 331.0（200） | 0.8372 | 20.3 / 48.0 / 51.7 / 55.5 / 315.5 ms | 91.9（200） | 0.9908 |
| 1024/7 | 122.6 / 7.2 / 9.1 / 21.5 / 148.0 ms | 319.6（200） | 0.9718 | 19.8 / 48.5 / 54.9 / 67.8 / 331.5 ms | 90.4（200） | 0.9917 |

### 4.2 SIFT-128 (nprobe=64, L1=512MiB)

| nlist/bits | index single | batch (nq) | index recall | exact single | exact batch (nq) | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 295.5 / 3.0 / 3.3 / 3.9 / 50.4 ms | 1245.8（200） | 0.8832 | 49.2 / 19.3 / 22.0 / 27.9 / 186.6 ms | 224.8（200） | 0.9999 |
| 256/7 | 279.6 / 3.2 / 3.5 / 4.3 / 55.3 ms | 1258.1（200） | 0.9747 | 46.6 / 20.5 / 23.9 / 26.6 / 196.4 ms | 229.3（200） | 0.9999 |
| 1024/3 | 296.8 / 2.8 / 3.0 / 15.9 / 64.0 ms | 1257.2（200） | 0.8884 | 46.5 / 20.4 / 23.6 / 25.8 / 221.1 ms | 226.6（200） | 0.9913 |
| 1024/7 | 288.5 / 2.8 / 3.0 / 13.1 / 69.4 ms | 1278.0（200） | 0.9723 | 46.4 / 20.0 / 23.7 / 27.9 / 242.1 ms | 223.9（200） | 0.9913 |

### 4.3 GIST-960 (nprobe=64)

| nlist/bits | index single | batch (nq=1000) | index recall | exact single | exact batch | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 108.4 / 8.7 / 10.5 / 21.5 / 93.5 ms | 790.9（1000） | 0.9294 | 18.7 / 52.7 / 58.5 / 65.9 / 312.6 ms | 40.9（1000） | 0.9989 |
| 256/7 | 18.2 / 54.7 / 71.1 / 89.7 / 148.3 ms | 202.1（1000） | 0.9800 | 11.4 / 85.5 / 101.4 / 115.8 / 370.4 ms | 37.3（1000） | 0.9988 |
| 1024/3 | 150.5 / 5.8 / 7.5 / 15.9 / 83.0 ms | 1025.3（1000） | 0.9161 | 19.1 / 51.9 / 57.1 / 68.4 / 268.5 ms | 41.3（1000） | 0.9655 |
| 1024/7 | 79.5 / 11.7 / 16.8 / 22.1 / 98.2 ms | 388.0（1000） | 0.9564 | 17.8 / 54.3 / 61.4 / 66.8 / 293.2 ms | 39.3（1000） | 0.9655 |

Extra: at nprobe=256 the index path reaches 23.6 QPS / 41.6ms, batch 298.3, recall 0.9817; with L1=1GiB it reaches **133.8 QPS / 6.2ms**, batch 898.9, recall 0.9564.

### 4.4 Deep-Image-96

| L1 | nprobe | index single | batch (nq=200) | recall | RSS single/batch MiB |
|---:|---:|---|---:|---:|---:|
| 512MiB | 32 | 48.6 / 20.6 / 27.2 / 33.9 / 95.1 ms | 65.6（200） | 0.9489 | 1165 / 2152 |
| 512MiB | 64 | 26.2 / 38.6 / 51.0 / 63.3 / 121.1 ms | 51.4（200） | 0.9691 | 1192 / 2313 |
| 2GiB | 32 | 122.9 / 5.2 / 15.5 / 32.1 / 89.8 ms | 614.7（200） | 0.9489 | 1920 / 2098 |
| 2GiB | 64 | 109.9 / 5.7 / 16.0 / 63.4 / 116.8 ms | 482.5（200） | 0.9691 | 2005 / 2256 |

Deep-Image exact (1024/7, nprobe=32, L1=512MiB): 14.2 QPS / 66.3ms single, batch 21.8, recall 0.9664, first 1001.9ms.

## 5. nprobe sweep: recall, latency and RSS

### GloVe-200 (nlist=1024, bits=7)

| nprobe | single QPS / p50 | batch (200) | recall | RSS single/batch |
|---:|---|---:|---:|---:|
| 16 | 254.8 / 3.5 ms | 1216.2（200） | 0.7323 | 470 / 490 |
| 64 | 207.4 / 4.2 ms | 731.2（200） | 0.8682 | 559 / 587 |
| 256 | 152.7 / 5.7 ms | 434.3（200） | 0.9518 | 567 / 590 |
| 512 | 120.2 / 7.3 ms | 309.0（200） | 0.9718 | 563 / 588 |

### SIFT-128 (nlist=1024, bits=7)

| nprobe | single QPS / p50 | batch (200) | recall | RSS single/batch |
|---:|---|---:|---:|---:|
| 16 | 302.9 / 2.6 ms | 1773.8（200） | 0.8807 | 377 / 403 |
| 64 | 287.4 / 2.9 ms | 1249.1（200） | 0.9723 | 388 / 414 |
| 256 | 235.4 / 3.6 ms | 788.8（200） | 0.9777 | 385 / 406 |
| 512 | 188.2 / 4.7 ms | 524.2（200） | 0.9777 | 392 / 409 |

### GIST-960 (nlist=1024, bits=7)

| nprobe | single QPS / p50 | batch (1000) | recall | RSS single/batch |
|---:|---|---:|---:|---:|
| 64 | 78.2 / 12.0 ms | 369.4（1000） | 0.9564 | 1297 / 2092 |
| 256 | 23.6 / 41.6 ms | 298.3（1000） | 0.9817 | 1478 / 2279 |

## 6. L1 / L2 cache configuration

### 6.1 GloVe-200 (nlist=1024, bits=7, nprobe=512)

| L1 | L2 | index single | index recall | exact single | exact recall | RSS (index / exact, single/batch MiB) |
|---:|---:|---|---:|---|---:|---|
| 256MiB | 0 | 7.0 / 139.7 ms | 0.9718 | 6.3 / 156.0 ms | 0.9917 | 715/846 · 913/1161 |
| 256MiB | 1GiB | 27.1 / 35.7 ms | 0.9718 | 14.0 / 69.9 ms | 0.9917 | 711/879 · 1189/1378 |
| 1GiB | 0 | 100.4 / 7.2 ms | 0.9718 | 19.5 / 48.0 ms | 0.9917 | 552/571 · 851/1017 |
| 1GiB | 1GiB | 121.5 / 7.5 ms | 0.9718 | 20.1 / 48.2 ms | 0.9917 | 552/574 · 866/1041 |

### 6.2 L1 effect across datasets

| Dataset | Index size | 512MiB L1 | Larger L1 | Gain |
|---|---:|---|---|---|
| SIFT-128 | 159MB | 288.5 QPS / 2.8ms | not needed | - |
| GloVe-200 | 319MB | 122.6 QPS / 7.2ms | 1GiB：121.5 QPS / 7.5ms | flat |
| GIST-960 | 887MB | 79.5 QPS / 11.7ms | 1GiB：**133.8 QPS / 6.2ms** | 1.7× |
| Deep-Image-96 | 1.54GB | 48.6 QPS / 20.6ms | 2GiB：**122.9 QPS / 5.2ms** | 2.5× |

### 6.3 Cache hierarchy: L1 -> L2 -> MinIO (with hit counters)

Read order: ClusterCache (L1) -> SegmentByteCache (L2) -> object store. Build writes `pack_*.seg` / `selector_v1.bin` into L2, so the first query after build already hits.

Measured counters (GIST, L1=512MiB, L2=1GiB, nprobe=64, 200 single + 1000 batch queries, `vector_cache_stats()`):

| Metric | Value |
|---|---:|
| L1 hits / misses | 1,119,195 / 127,594(hit rate 89.8%) |
| L2 hits / misses | 127,594 / 0（100%） |
| L2 bytes read | 34.97 GB |
| L1 resident / capacity | 447 MB / 461 MB |
| L2 used | 883 MB |

L2 on/off control (MinIO and the query process share this host, with a large OS page cache):

| Dataset | Metric | L2=1GiB | L2=0 |
|---|---|---:|---:|
| GloVe-200 (L1=512MiB) | warm single QPS | 122.6 | 100.4 |
| GIST-960 (L1=512MiB) | warm single QPS | 79.5 | 42.3 |
| GIST-960 (L1=512MiB) | first | 98.2 ms | 110.3 ms |

## 7. Cold start and percentiles

| Scenario | first_ms | p50 | p90 | p99 |
|---|---:|---:|---:|---:|
| GloVe index（512MiB，L2=1GiB） | 148.0 | 7.2 | 9.1 | 21.5 |
| SIFT index（512MiB） | 69.4 | 2.8 | 3.0 | 13.1 |
| GIST index（512MiB） | 98.2 | 11.7 | 16.8 | 22.1 |
| GIST exact | 293.2 | 54.3 | 61.4 | 66.8 |
| GloVe exact | 331.5 | 48.5 | 54.9 | 67.8 |
| Deep-Image exact（512MiB） | 1001.9 | 66.3 | 72.7 | 78.8 |

Cold start mostly reflects the OS page cache and local L2 warm-up after build; on another node the first query still goes back to MinIO.

## 8. Upsert and compaction

All three use a 100k base, nlist=256, 3 rounds x 1000 rows (800 updates + 200 inserts) and GC right after rebuild.

### 8.1 GloVe-200 (dim=200, L2 truth, nprobe=64)

| Stage | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | - | 993.0 | 0.9135 | 28.75 MB | 4 | 0 |
| upsert-1 | 0.288 | 275.2 | 0.9134 | — | — | — |
| upsert-2 | 0.316 | 278.3 | 0.9138 | — | — | — |
| upsert-3 | 0.332 | 267.8 | 0.9133 | — | — | — |
| before rebuild | - | — | — | 32.34 MB | 16 | 12 |
| rebuild | 1.279 | — | — | 60.46 MB | 20 | 12 |
| GC immediately | - | 1070.6 | 0.9187 | 29.13 MB | 4 | 0 |

### 8.2 GIST-960 (dim=960, L2, nprobe=64, L1=1GiB)

| Stage | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | - | 997.8 | 0.9834 | 94.53 MB | 4 | 0 |
| upsert-1 | 0.401 | 182.3 | 0.9836 | — | — | — |
| upsert-2 | 4.748 | 1055.8 | 0.9807 | — | — | — |
| upsert-3 | 0.405 | 179.5 | 0.9811 | — | — | — |
| before rebuild | - | — | — | 191.57 MB | 16 | 8 |
| rebuild | 4.828 | — | — | 284.32 MB | 20 | 8 |
| GC immediately | - | 1163.3 | 0.9850 | 96.51 MB | 4 | 0 |

> The 4.75s write and doubled bytes in round 2 come from auto rebuild (consistent with the old page); use `rebuild_mode` / `max_delta_ratio` to control it.

### 8.3 Deep-Image-96 (dim=96, IP, nprobe=32, L1=1GiB)

| Stage | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | - | 1815.0 | 0.9708 | 16.83 MB | 4 | 0 |
| upsert-1 | 0.277 | 182.3 | 0.9704 | — | — | — |
| upsert-2 | 1.582 | 241.4 | 0.9702 | — | — | — |
| upsert-3 | 0.570 | 362.2 | 0.9656 | — | — | — |
| before rebuild | - | — | — | 26.62 MB | 16 | 10 |
| rebuild | 0.781 | — | — | 43.17 MB | 20 | 10 |
| GC immediately | - | 1988.3 | 0.9700 | 17.06 MB | 4 | 0 |

All three keep recall within 1% after upserts, and GC returns to 4 segments and near-baseline bytes.

## 9. Differences from the old pages

The old pages came from different rounds and protocols (e.g., 10k batch for SIFT/GloVe/Deep, 1k for GIST; different nprobe/cache settings). They are not directly comparable. Main differences:

| Item | Old docs | This page |
|---|---|---|
| GloVe index single | 56.0 QPS / 7.106 ms | 122.6 QPS / 7.2 ms (L1=512MiB) |
| GloVe index batch | 1204.3 QPS (10k) | 319.6 QPS (200 sampled) |
| GloVe exact single | 21.4 QPS / 16.724 ms | 19.8 QPS / 48.5 ms |
| SIFT index single | 204.0 QPS / 3.30 ms | 288.5 QPS / 2.8 ms |
| SIFT index batch | 4382.6 QPS (10k) | 1278 QPS (200) |
| GIST index single | 9.9–13.0 QPS | 79.5 (512MiB) / 133.8 (1GiB) QPS |
| Deep index single | 17.5 QPS | 48.6 (512MiB) / 122.9 (2GiB) QPS |
| Build (GloVe) | 57.99 s / 802.8 MiB | 15.6 s / 855 MiB (this host, warmed L2) |

Notes:

- **Batch QPS depends heavily on batch_nq, parallelism and cache state.** The old 10k batch is a different measurement from this page's 200-query samples; a 10k recheck on this host gives 456 QPS for GloVe, below the old 1204. That is a protocol/hardware difference, not evidence of a regression.
- **exact 16.7 ms vs 49 ms**: the old value came from a different round/parameters. This page's 400-candidate, single-window take path is stable at 48.8–49.4 ms; the remaining cost is random row-group payload reads.
- The old GIST/Deep single-query numbers were single-digit to low-teens QPS because L1 was 512MiB while the index was larger; this page adds 1GiB/2GiB results and the index-size/L1 relationship.

## 10. Known limitations

1. **exact is still slow**: GloVe 48.5 ms, GIST 54.3 ms; 400 candidates hit ~100 Vortex row groups (~0.4 ms each), a structural cost without adding an index file.
2. **exact cold start**: GloVe/GIST exact first queries are 293–331 ms and Deep-Image reaches 1002 ms; payload rows are not part of segment warming.
3. **Large GIST/Deep indexes need matching L1**: 887MB and 1.54GB; under-sized L1 collapses single-query throughput and raises RSS.
4. **The L2 benefit is not demonstrated on this host**: a co-located MinIO plus the OS page cache mask it; L2=0 matches L2=1GiB for both hot and cold runs. Verifying L2 needs a remote object store, a cold page cache, or a separate node.
4. **Auto rebuild cost**: update-heavy upserts can trigger a full rebuild (GIST ~5s, transient 2× bytes); tune `rebuild_mode`/`max_delta_ratio`.
5. **Batch percentiles**: batch rows report QPS/recall only; p50/p90/p99 are single-query metrics.
6. **Non-exclusive host**: single-query QPS fluctuates by roughly ±10% between runs (e.g., GloVe 256/7 ranged 51.8–81.4 QPS), while batch/recall stayed stable.

## 11. Raw data

- Each run writes `results.v2.jsonl` with build data, per-query latencies, batch wall time, recall, RSS and query/truth fingerprints;
- tables on this page are aggregated from those JSONL files, kept under `/tmp/sweep/*` and `/tmp/bench-final/*` (not published with the repository);
- every group was cleaned up afterwards: PG tables, `index_shard`/`index_commit`, MinIO prefixes and local caches.

## 12. pgwire (PostgreSQL protocol) variant

Every number above uses **MinIO storage + the Python native API**. This section adds the **pgwire entry point** (LakeSoul's PostgreSQL/pgvector-compatible front end) on the same storage; only the query entry differs, not the storage variant.

Method: `--apis pgwire`, pgwire port 6544, metrics 19091; 200 single queries and 200-query batches; L1 is 512MiB for GloVe and 1GiB for GIST/Deep; other parameters as before. pgwire returns `query_id, rank, id, distance`, which adds encoding/transport cost; client and server RSS are recorded separately.

| Dataset | nprobe | rerank | single QPS / p50 / p90 / p99 | first | batch QPS | recall | client RSS | server RSS (single/batch) |
|---|---:|---|---|---:|---:|---:|---:|---|
| GloVe-200 | 512 | index | 136.0 / 6.7 / 8.2 / 20.2 ms | 121 ms | 329.4 | 0.9718 | 118 MB | 746 / 785 MB |
| GloVe-200 | 512 | exact | 20.9 / 46.3 / 51.0 / 60.7 ms | 331 ms | 92.8 | 0.9917 | 119 MB | 813 / 911 MB |
| SIFT-128 | 64 | index | 327.1 / 2.7 / 3.0 / 8.6 ms | 49 ms | 1236.0 | 0.9723 | 118 MB | 384 / 429 MB |
| SIFT-128 | 64 | exact | 42.5 / 22.8 / 26.3 / 32.6 ms | 176 ms | 227.6 | 0.9913 | 118 MB | 545 / 663 MB |
| GIST-960 | 64 | index | 168.6 / 4.5 / 8.0 / 23.5 ms | 86 ms | 873.2 | 0.9564 | 124 MB | 1241 / 1663 MB |
| GIST-960 | 64 | exact | 20.5 / 47.4 / 53.3 / 69.6 ms | 305 ms | 42.8 | 0.9655 | 124 MB | 1374 / 1631 MB |
| Deep-Image-96 | 32 | index | 73.3 / 12.5 / 21.1 / 30.8 ms | 128 ms | 129.1 | 0.9489 | 118 MB | 1660 / 2730 MB |
| Deep-Image-96 | 32 | exact | 15.7 / 57.7 / 66.3 / 76.2 ms | 1123 ms | 26.2 | 0.9664 | 118 MB | 1849 / 2855 MB |

Comparison with the Python native API (nearest same-parameter, same-L1 runs):

| Dataset | API | index single QPS / p50 | index batch | index recall |
|---|---|---|---:|---:|
| GloVe-200 (L1=512MiB) | Python | 122.6 / 7.2 ms | 319.6 | 0.9718 |
| GloVe-200 (L1=512MiB) | **pgwire** | **136.0 / 6.7 ms** | **329.4** | 0.9718 |
| SIFT-128 (L1=512MiB) | Python | 288.5 / 2.8 ms | 1278.0 | 0.9723 |
| SIFT-128 (L1=512MiB) | **pgwire** | **327.1 / 2.7 ms** | 1236.0 | 0.9723 |
| GIST-960 (L1=1GiB) | Python | 133.8 / 6.2 ms | 898.9 | 0.9564 |
| GIST-960 (L1=1GiB) | **pgwire** | **168.6 / 4.5 ms** | 873.2 | 0.9564 |
| Deep-Image-96 (nprobe=32) | Python (L1=2GiB) | 122.9 / 5.2 ms | 614.7 | 0.9489 |
| Deep-Image-96 (nprobe=32) | **pgwire (L1=1GiB)** | **73.3 / 12.5 ms** | **129.1** | 0.9489 |

Notes:

- pgwire batch is one SQL call over the whole query table, not a client-side SQL loop; single queries are individual `SELECT`s;
- pgwire single-query QPS is higher than Python on GloVe/GIST because the SQL path parallelizes by window and splits client/server; Deep is lower here because pgwire ran with L1=1GiB while the Python row used 2GiB;
- pgwire exact batch (42.8/26.2 QPS) is far below index batch because every candidate row is fetched and encoded row by row;
- SIFT over pgwire is included in the table above (the HDF5 file was restored for this rerun).

Storage note: this section and all previous ones use **MinIO (`s3://lakesoul-bench2`) + PostgreSQL metadata**; the old "local file" variant was folded into this page and removed.
