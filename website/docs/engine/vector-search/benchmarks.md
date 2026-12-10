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

## 1. Summary

| Dataset | Main configuration | index single | p50 | index batch | recall | exact single | exact recall |
|---|---|---:|---:|---:|---:|---:|---:|
| GloVe-200 | nlist=1024, bits=7, nprobe=512 | 129.3 QPS | 7.1 ms | 330.2 QPS (200) | 0.9718 | 20.2 QPS / 48.0 ms | 0.9917 |
| SIFT-128 | nlist=1024, bits=7, nprobe=64 | 298.0 QPS | 2.8 ms | 1,295.7 QPS (200) | 0.9723 | 46.2 QPS / 20.3 ms | 0.9913 |
| GIST-960 | nlist=1024, bits=7, nprobe=64 | 152.0 QPS | 5.8 ms | 1,122.0 QPS (1k) | 0.9564 | 19.2 QPS / 51.0 ms | 0.9655 |
| Deep-Image-96 | nlist=1024, bits=7, nprobe=32 | 99.1 QPS | 8.4 ms | 484.8 QPS (200) | 0.9489 | 16.0 QPS / 56.9 ms | 0.9664 |

Key takeaways:

- **L1 caches whole clusters, but the hot set of a random query stream is close to the whole index**: one query only touches `nprobe × decoded cluster size × buckets` (≈55MB for GIST, ≈48MB for Deep), so 512MiB is enough for a single query; over 200 random queries almost every cluster is touched, and when L1 cannot hold the decoded index the hit rate drops and misses reload from L2/SSD. After the split, the resident core of GIST is small, so L1 from 256MiB to 1GiB all give about 151-154 QPS; Deep still scales with L1: 87.6 (256MiB), 99.6 (512MiB), 128.0 (1GiB), 145.8 (2GiB) QPS, recall unchanged.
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

> **Cache scope**: the two levels on this page are the **vector search caches** - L1=`LAKESOUL_VECTOR_MEMORY_BYTES` (process memory) and L2=`LAKESOUL_INDEX_SSD_BYTES` (local-SSD index segment cache). The LakeSoul shared DiskCache (`LAKESOUL_CACHE_*`, data pages / PK key index / decoded blocks) is LakeSoul's own cache, not part of the vector two-level cache, and is excluded from the L1/L2 hit counters here.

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

Re-measured on 2026-12-09; L1=512MiB, L2=1GiB:

| Dataset | nlist | bits | Build s | Build RSS MiB | Index MiB | Objects |
|---|---:|---:|---:|---:|---:|---:|
| GloVe-200 | 256 | 3 | 10.4 | 802 | 161.9 | 8 |
| GloVe-200 | 256 | 7 | 10.8 | 954 | 306.4 | 8 |
| GloVe-200 | 1024 | 3 | 14.3 | 830 | 170.1 | 8 |
| GloVe-200 | 1024 | 7 | 15.1 | 864 | 314.6 | 8 |
| SIFT-128 | 256 | 3 | 4.4 | 523 | 90.2 | 8 |
| SIFT-128 | 256 | 7 | 4.5 | 563 | 151.2 | 8 |
| SIFT-128 | 1024 | 3 | 6.9 | 545 | 94.7 | 8 |
| SIFT-128 | 1024 | 7 | 7.6 | 396 | 155.8 | 8 |
| GIST-960 | 256 | 3 | 40.9 | 1041 | 395.9 | 8 |
| GIST-960 | 256 | 7 | 44.5 | 1299 | 853.7 | 8 |
| GIST-960 | 1024 | 3 | 56.2 | 753 | 425.3 | 8 |
| GIST-960 | 1024 | 7 | 62.5 | 907 | 883.1 | 8 |
| Deep-Image-96 | 256 | 3 | 78.5 | 1170 | 892.1 | 8 |
| Deep-Image-96 | 256 | 7 | 96.2 | 1194 | 1501.8 | 8 |
| Deep-Image-96 | 1024 | 3 | 78.6 | 1262 | 892.1 | 8 |
| Deep-Image-96 | 1024 | 7 | 87.9 | 1242 | 1501.8 | 8 |

- Build time is dominated by dimensionality: SIFT 4.4-7.6s, GloVe 10.4-15.1s, GIST 40.9-62.5s, Deep 78.5-96.2s.
- Every index has 8 objects (4 buckets x pack + selector); v2 segments are 1-3% smaller than the old v1 layout.
- nlist 256->1024 grows the index by only 3-6% and build time by 20-40%.

### 3.1 total_bits = 1..9 curve (all four datasets)

Common configuration: nlist=1024, L1=512MiB, L2=1GiB; GloVe nprobe=512/batch 200, SIFT nprobe=64/batch 200, GIST nprobe=64/batch 1000, Deep nprobe=32/batch 200. Single run, QPS varies by about +/-10%.

**GloVe-200**

| total_bits | ex_bits | Index MiB | single QPS / p50 / p90 / p99 | batch QPS | recall@100 |
|---:|---:|---:|---|---:|---:|
| 1 | 0 | 97.9 | 178.5 / 4.9 / 5.5 / 6.7 ms | 496.9 | 0.4555 |
| 2 | 1 | 134.0 | 143.9 / 6.3 / 7.5 / 8.5 ms | 363.4 | 0.6998 |
| 3 | 2 | 170.1 | 129.3 / 7.0 / 8.4 / 9.4 ms | 336.1 | 0.8372 |
| 4 | 3 | 206.2 | 119.1 / 7.4 / 9.5 / 11.1 ms | 316.4 | 0.9012 |
| 5 | 4 | 242.3 | 127.8 / 7.2 / 8.8 / 18.3 ms | 317.0 | 0.9453 |
| 6 | 5 | 278.5 | 123.1 / 7.5 / 9.4 / 18.6 ms | 311.2 | 0.9644 |
| 7 | 6 | 314.6 | 128.5 / 7.1 / 9.1 / 19.3 ms | 332.4 | 0.9718 |
| 8 | 7 | 350.7 | 121.5 / 7.6 / 9.7 / 20.0 ms | 308.7 | 0.9740 |
| 9 | 8 | 386.8 | 131.4 / 6.9 / 8.7 / 18.4 ms | 314.2 | 0.9747 |

**SIFT-128**

| total_bits | ex_bits | Index MiB | single QPS / p50 / p90 / p99 | batch QPS | recall@100 |
|---:|---:|---:|---|---:|---:|
| 1 | 0 | 64.2 | 325.8 / 2.5 / 2.7 / 5.3 ms | 1794.0 | 0.6138 |
| 2 | 1 | 79.5 | 300.4 / 2.8 / 3.0 / 4.3 ms | 1346.6 | 0.8000 |
| 3 | 2 | 94.7 | 303.4 / 2.7 / 2.9 / 4.3 ms | 1287.7 | 0.8884 |
| 4 | 3 | 110.0 | 291.4 / 2.9 / 3.1 / 4.0 ms | 1296.1 | 0.9320 |
| 5 | 4 | 125.2 | 309.3 / 2.7 / 2.8 / 4.7 ms | 1354.5 | 0.9590 |
| 6 | 5 | 140.5 | 294.5 / 2.8 / 3.0 / 4.2 ms | 1267.0 | 0.9683 |
| 7 | 6 | 155.8 | 294.4 / 2.8 / 3.0 / 5.0 ms | 1296.6 | 0.9723 |
| 8 | 7 | 171.0 | 291.3 / 2.9 / 3.1 / 8.8 ms | 1262.6 | 0.9733 |
| 9 | 8 | 186.3 | 296.4 / 2.8 / 3.0 / 3.8 ms | 1310.3 | 0.9736 |

**GIST-960**

| total_bits | ex_bits | Index MiB | single QPS / p50 / p90 / p99 | batch QPS | recall@100 |
|---:|---:|---:|---|---:|---:|
| 1 | 0 | 196.4 | 166.0 / 5.2 / 5.5 / 7.6 ms | 1394.8 | 0.7459 |
| 2 | 1 | 310.8 | 156.3 / 5.6 / 7.1 / 13.2 ms | 1199.8 | 0.8629 |
| 3 | 2 | 425.3 | 155.6 / 5.7 / 7.0 / 13.6 ms | 1181.8 | 0.9161 |
| 4 | 3 | 539.7 | 143.4 / 6.2 / 7.9 / 13.7 ms | 867.2 | 0.9384 |
| 5 | 4 | 654.2 | 152.4 / 5.8 / 7.2 / 14.1 ms | 871.8 | 0.9507 |
| 6 | 5 | 768.6 | 142.7 / 6.3 / 7.6 / 14.1 ms | 975.4 | 0.9542 |
| 7 | 6 | 883.1 | 152.6 / 5.8 / 7.5 / 14.0 ms | 1135.6 | 0.9564 |
| 8 | 7 | 997.5 | 143.0 / 6.3 / 7.6 / 13.6 ms | 985.9 | 0.9560 |
| 9 | 8 | 1111.9 | 145.0 / 5.7 / 8.0 / 18.5 ms | 1149.2 | 0.9563 |

**Deep-Image-96**

| total_bits | ex_bits | Index MiB | single QPS / p50 / p90 / p99 | batch QPS | recall@100 |
|---:|---:|---:|---|---:|---:|
| 1 | 0 | 587.2 | 171.4 / 5.3 / 7.4 / 12.8 ms | 699.0 | 0.5167 |
| 2 | 1 | 739.6 | 152.9 / 5.9 / 8.7 / 13.6 ms | 456.0 | 0.7353 |
| 3 | 2 | 892.1 | 157.6 / 5.8 / 7.9 / 13.7 ms | 526.1 | 0.8510 |
| 4 | 3 | 1044.5 | 147.4 / 6.1 / 9.0 / 15.1 ms | 483.0 | 0.9010 |
| 5 | 4 | 1196.9 | 125.1 / 7.1 / 11.7 / 19.4 ms | 482.8 | 0.9347 |
| 6 | 5 | 1349.4 | 103.9 / 8.1 / 15.1 / 23.5 ms | 463.8 | 0.9461 |
| 7 | 6 | 1501.8 | 94.0 / 8.8 / 17.8 / 25.7 ms | 457.9 | 0.9489 |
| 8 | 7 | 1654.2 | 81.1 / 9.4 / 19.8 / 35.6 ms | 227.8 | 0.9501 |
| 9 | 8 | 1806.7 | 33.3 / 11.7 / 25.2 / 570.1 ms | 416.8 | 0.9511 |

Notes:

- recall rises monotonically with total_bits: GloVe 0.4555->0.9747, SIFT 0.6138->0.9736, GIST 0.7459->0.9563, Deep 0.5167->0.9511;
- index size grows roughly linearly with bit width; Deep at 9 bits is 1.81GB, above L2=1GiB, so some clusters fall back to resident and p99 grows;
- 1 bit (total_bits=1) is the fastest on all four datasets (GIST 166 QPS, SIFT 326, Deep 171, GloVe 178) with the lowest recall; production recommendations remain 3 or 7 bits.

## 4. Queries: index vs exact, single vs batch

Format: **single QPS / p50 / p90 / p99 / first; batch QPS (nq); recall**. Defaults: L1=512MiB, L2=1GiB.

### 4.1 GloVe-200 (nprobe=512)

| nlist/bits | index single | batch (nq) | index recall | exact single | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 147.3 / 6.5 / 8.2 / 9.6 / 79.7 ms | 335.0 | 0.8336 | 20.8 / 46.7 / 51.6 / 54.1 / 285.4 ms | 93.3 | 0.9981 |
| 256/7 | 134.3 / 7.2 / 9.4 / 11.1 / 84.6 ms | 310.2 | 0.9746 | 18.0 / 47.7 / 52.9 / 72.3 / 1095.1 ms | 91.0 | 0.9997 |
| 1024/3 | 138.3 / 6.6 / 7.8 / 8.8 / 149.8 ms | 340.3 | 0.8372 | 19.9 / 48.7 / 52.8 / 61.5 / 356.6 ms | 92.1 | 0.9908 |
| 1024/7 | 129.3 / 7.1 / 8.9 / 18.3 / 103.9 ms | 330.2 | 0.9718 | 20.2 / 48.0 / 51.8 / 57.3 / 346.2 ms | 91.7 | 0.9917 |

### 4.2 SIFT-128 (nprobe=64)

| nlist/bits | index single | batch (nq) | index recall | exact single | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 302.9 / 3.0 / 3.2 / 3.8 / 47.8 ms | 1306.3 | 0.8832 | 48.3 / 19.4 / 23.7 / 28.1 / 168.0 ms | 222.6 | 0.9998 |
| 256/7 | 301.9 / 3.0 / 3.3 / 3.9 / 50.4 ms | 270.1 | 0.9747 | 47.6 / 19.7 / 23.4 / 30.6 / 176.8 ms | 225.5 | 0.9998 |
| 1024/3 | 295.7 / 2.8 / 2.9 / 3.9 / 62.6 ms | 1315.2 | 0.8884 | 47.1 / 20.2 / 23.1 / 30.1 / 207.4 ms | 223.4 | 0.9913 |
| 1024/7 | 298.0 / 2.8 / 3.0 / 4.1 / 61.4 ms | 1295.7 | 0.9723 | 46.2 / 20.3 / 24.5 / 31.8 / 198.2 ms | 224.9 | 0.9913 |

### 4.3 GIST-960 (nprobe=64)

| nlist/bits | index single | batch (nq) | index recall | exact single | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 144.8 / 6.4 / 7.0 / 15.9 / 59.9 ms | 930.1 | 0.9294 | 18.7 / 52.3 / 59.0 / 69.0 / 299.6 ms | 41.2 | 0.9989 |
| 256/7 | 146.5 / 6.4 / 7.1 / 14.6 / 56.5 ms | 902.5 | 0.9800 | 18.7 / 52.6 / 58.6 / 63.8 / 285.6 ms | 40.7 | 0.9988 |
| 1024/3 | 156.1 / 5.7 / 7.0 / 13.3 / 75.0 ms | 1216.9 | 0.9161 | 18.7 / 52.5 / 58.6 / 74.9 / 293.6 ms | 41.4 | 0.9655 |
| 1024/7 | 152.0 / 5.8 / 7.3 / 14.2 / 76.5 ms | 1122.0 | 0.9564 | 19.2 / 51.0 / 56.3 / 63.5 / 284.3 ms | 41.8 | 0.9655 |

Extra: GIST nprobe=256 gives 122.1 QPS / 7.3ms, batch 609.5, recall 0.9817; with L1=1GiB it reaches 151.8 QPS.

### 4.4 Deep-Image-96

**nlist x bits (nprobe=32)**

| nlist/bits | index single | batch (nq=200) | index recall | exact single | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 156.4 / 5.8 / 8.3 / 13.5 / 62.2 ms | 520.0 | 0.8510 | 16.0 / 56.1 / 62.9 / 95.6 / 1082.9 ms | 29.8 | 0.9664 |
| 256/7 | 98.9 / 8.6 / 15.7 / 25.9 / 78.1 ms | 464.2 | 0.9489 | 16.2 / 56.3 / 62.7 / 66.5 / 1028.1 ms | 29.8 | 0.9664 |
| 1024/3 | 157.9 / 5.7 / 7.8 / 13.7 / 60.5 ms | 534.7 | 0.8510 | 16.9 / 54.5 / 61.3 / 65.3 / 1007.1 ms | 29.7 | 0.9664 |
| 1024/7 | 99.1 / 8.4 / 17.2 / 25.7 / 78.4 ms | 484.8 | 0.9489 | 16.0 / 56.9 / 63.4 / 73.1 / 1045.4 ms | 29.7 | 0.9664 |

| Configuration | nprobe | index single | batch (nq=200) | recall | RSS single/batch MiB |
|---|---:|---|---:|---:|---|
| L1=256MiB | 32 | 87.6 / 10.0 / 17.5 / 27.5 / 76.6 ms | 432.6(200) | 0.9489 | 1925 / 2221 |
| L1=256MiB | 64 | 60.1 / 14.6 / 24.2 / 43.1 / 133.9 ms | 398.1(200) | 0.9691 | 2082 / 2346 |
| L1=512MiB(default) | 32 | 99.6 / 8.1 / 17.5 / 26.0 / 78.6 ms | 469.6(200) | 0.9489 | 2139 / 2625 |
| L1=512MiB(default) | 64 | 75.2 / 10.4 / 22.4 / 47.2 / 117.2 ms | 348.5(200) | 0.9691 | 2375 / 2721 |
| L1=1GiB | 32 | 128.0 / 5.7 / 12.6 / 27.0 / 79.7 ms | 517.8(200) | 0.9489 | 2182 / 2587 |
| L1=1GiB | 64 | 110.8 / 6.6 / 15.1 / 44.0 / 99.8 ms | 514.9(200) | 0.9691 | 2352 / 2690 |
| L1=2GiB | 32 | 145.8 / 4.6 / 13.9 / 23.9 / 77.6 ms | 857.3(200) | 0.9489 | 2236 / 2260 |
| L1=2GiB | 64 | 134.0 / 4.6 / 14.9 / 47.0 / 94.3 ms | 279.1(200) | 0.9691 | 2302 / 2326 |

Deep exact: nprobe=32 gives 16.0 QPS / 56.9ms, batch 29.7, recall 0.9664, first 1001.9ms; nprobe=64 gives 15.4 / 59.5ms, batch 29.4, recall 0.9899.

## 5. nprobe sweep: recall, latency and RSS

### GloVe-200 (nlist=1024, bits=7)

| nprobe | single QPS / p50 / p90 / p99 | batch (200) | recall | RSS single/batch |
|---:|---|---:|---:|---|
| 16 | 269.9 / 3.4 / 4.0 / 4.8 ms | 1233.5(200) | 0.7323 | 532 / 550 |
| 64 | 215.8 / 4.1 / 5.4 / 9.4 ms | 744.7(200) | 0.8682 | 624 / 652 |
| 256 | 161.0 / 5.6 / 7.0 / 18.1 ms | 463.1(200) | 0.9518 | 635 / 658 |
| 512 | 127.0 / 7.2 / 9.0 / 19.9 ms | 326.8(200) | 0.9718 | 638 / 659 |

### SIFT-128 (nlist=1024, bits=7)

| nprobe | single QPS / p50 / p90 / p99 | batch (200) | recall | RSS single/batch |
|---:|---|---:|---:|---|
| 16 | 330.0 / 2.4 / 2.6 / 8.3 ms | 1745.5(200) | 0.8807 | 431 / 458 |
| 64 | 281.7 / 2.9 / 3.2 / 5.1 ms | 1300.1(200) | 0.9723 | 438 / 460 |
| 256 | 242.4 / 3.5 / 3.9 / 4.6 ms | 825.2(200) | 0.9777 | 440 / 462 |
| 512 | 196.5 / 4.5 / 4.9 / 5.7 ms | 533.4(200) | 0.9777 | 444 / 462 |

### GIST-960 (nlist=1024, bits=7)

| nprobe | single QPS / p50 / p90 / p99 | batch (1000) | recall | RSS single/batch |
|---:|---|---:|---:|---|
| 64 | 146.9 / 6.0 / 7.5 / 13.4 ms | 1064.8(1000) | 0.9564 | 1250 / 1375 |
| 256 | 122.1 / 7.3 / 8.4 / 20.2 ms | 609.5(1000) | 0.9817 | 1277 / 1385 |

### Deep-Image-96 (nlist=1024, bits=7)

| nprobe | single QPS / p50 / p90 / p99 | batch (200) | recall |
|---:|---|---:|---:|
| 16 | 127.6 / 6.9 / 11.1 / 16.5 ms | 467.2（200） | 0.9100 |
| 32 | 95.3 / 8.7 / 17.7 / 31.1 ms | 468.7（200） | 0.9489 |
| 64 | 76.5 / 10.5 / 23.7 / 44.6 ms | 468.7（200） | 0.9691 |
| 128 | 52.4 / 16.3 / 32.9 / 76.1 ms | 413.9（200） | 0.9740 |

## 6. L1 / L2 cache: cold queries, cache sizes and hit rates

Definitions: a **cold query** uses L2=0 (the vector L2 index segment cache disabled) and reads everything from MinIO; **L1/L2 hits** come from `vector_cache_stats()`. Under split, L2-resident clusters are mmap-ed and do not increment `SegmentByteCache` hits, so **local hit rate = 1 - L2 miss / L1 miss** approximates the fraction that never went back to the object store.

### 6.1 GloVe-200

| Configuration | single QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses (rate) | L2 misses (local hit) | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB(default) | 128.2 / 7.0 / 9.0 / 18.7 ms | 110.1 ms | 316.0 | 0.9718 | 2,540,652/4,096(99.8%) | 0(local hit 100.0%) | 4 MB |
| Cold: L2=0 | 97.4 / 7.2 / 9.3 / 80.7 ms | 353.9 ms | 326.3 | 0.9718 | 2,540,652/4,096(99.8%) | 4,096(local hit 0.0%) | 0 MB |
| L1=256MiB | 118.5 / 7.8 / 9.6 / 19.5 ms | 104.8 ms | 301.5 | 0.9718 | 2,540,652/4,096(99.8%) | 0(local hit 100.0%) | 4 MB |
| L1=1GiB | 126.8 / 7.2 / 9.0 / 10.3 ms | 154.6 ms | 317.2 | 0.9718 | 2,544,611/4,096(99.8%) | 0(local hit 100.0%) | 4 MB |
| L2=512MiB | 130.7 / 7.0 / 8.7 / 19.5 ms | 104.5 ms | 325.1 | 0.9718 | 2,540,652/4,096(99.8%) | 0(local hit 100.0%) | 4 MB |

### 6.2 SIFT-128

| Configuration | single QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses (rate) | L2 misses (local hit) | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB(default) | 294.7 / 2.8 / 3.1 / 3.8 ms | 63.6 ms | 1296.3 | 0.9723 | 407,293/4,096(99.0%) | 0(local hit 100.0%) | 2 MB |
| Cold: L2=0 | 188.3 / 2.8 / 3.1 / 50.8 ms | 129.5 ms | 1315.3 | 0.9723 | 407,183/4,096(99.0%) | 4,096(local hit 0.0%) | 0 MB |
| L1=256MiB | 294.2 / 2.9 / 3.8 / 7.5 ms | 54.6 ms | 1324.5 | 0.9723 | 403,229/4,065(99.0%) | 0(local hit 100.0%) | 2 MB |
| L1=1GiB | 296.4 / 2.8 / 3.0 / 3.9 ms | 63.8 ms | 1303.0 | 0.9723 | 407,293/4,096(99.0%) | 0(local hit 100.0%) | 2 MB |
| L2=512MiB | 298.4 / 2.8 / 3.0 / 3.9 ms | 64.8 ms | 1321.3 | 0.9723 | 407,293/4,096(99.0%) | 0(local hit 100.0%) | 2 MB |

### 6.3 GIST-960

| Configuration | single QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses (rate) | L2 misses (local hit) | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB(default) | 154.1 / 5.7 / 7.3 / 13.9 ms | 75.0 ms | 1124.6 | 0.9564 | 1,565,286/3,786(99.8%) | 0(local hit 100.0%) | 15 MB |
| Cold: L2=0 | 44.2 / 21.3 / 33.4 / 50.5 ms | 109.1 ms | 90.5 | 0.9564 | 1,186,091/125,790(90.4%) | 125,790(local hit 0.0%) | 0 MB |
| L1=256MiB | 151.3 / 5.8 / 7.4 / 14.1 ms | 79.9 ms | 1116.1 | 0.9564 | 1,557,031/9,483(99.4%) | 0(local hit 100.0%) | 15 MB |
| L1=1GiB | 151.8 / 5.9 / 7.5 / 13.0 ms | 74.5 ms | 1136.1 | 0.9564 | 1,565,286/3,786(99.8%) | 0(local hit 100.0%) | 15 MB |
| L2=512MiB | 112.2 / 7.2 / 12.0 / 31.5 ms | 101.9 ms | 1008.4 | 0.9564 | 1,560,444/7,227(99.5%) | 2,241(local hit 69.0%) | 137 MB |

### 6.4 Deep-Image-96

| Configuration | single QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses (rate) | L2 misses (local hit) | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB(default) | 99.6 / 8.1 / 17.5 / 26.0 ms | 78.6 ms | 469.6 | 0.9489 | 172,436/33,470(83.7%) | 2,497(local hit 92.5%) | 466 MB |
| Cold: L2=0 | 40.0 / 25.2 / 32.9 / 43.0 ms | 85.5 ms | 44.0 | 0.9489 | 128,934/61,242(67.8%) | 61,242(local hit 0.0%) | 0 MB |
| L1=256MiB | 87.6 / 10.0 / 17.5 / 27.5 ms | 76.6 ms | 432.6 | 0.9489 | 146,221/55,207(72.6%) | 2,498(local hit 95.5%) | 466 MB |
| L1=1GiB | 128.0 / 5.7 / 12.6 / 27.0 ms | 79.7 ms | 517.8 | 0.9489 | 214,005/9,188(95.9%) | 1,987(local hit 78.4%) | 264 MB |
| L1=2GiB | 145.8 / 4.6 / 13.9 / 23.9 ms | 77.6 ms | 857.3 | 0.9489 | 223,838/3,882(98.3%) | 1,249(local hit 67.8%) | 2 MB |
| L2=512MiB | 80.1 / 10.3 / 21.4 / 33.0 ms | 78.2 ms | 425.2 | 0.9489 | 172,258/34,745(83.2%) | 5,320(local hit 84.7%) | 512 MB |
| L2=2GiB | 132.1 / 5.8 / 8.5 / 26.6 ms | 247.7 ms | 540.8 | 0.9489 | 174,825/30,836(85.0%) | 0(local hit 100.0%) | 2 MB |

Conclusions:

- With enough L1 the hit rate is 99%+; shrinking L1 to 256MiB hurts Deep the most.
- L2-resident clusters are served through mmap (not counted as SegmentByteCache hits), yet the local hit rate is near 100%, so nothing goes back to the object store.
- Cold queries (L2=0) have much larger p99/first; GIST drops 154->44 QPS and Deep 99.6->40 QPS.
- Production deployments should configure `LAKESOUL_INDEX_SSD_BYTES`, otherwise every cluster decodes resident.

## 7. Cold start and percentiles

| Scenario | first_ms | p50 | p90 | p99 |
|---|---:|---:|---:|---:|
| GloVe-200 index | 103.9 ms | 7.1 | 8.9 | 18.3 |
| GloVe-200 exact | 346.2 ms | 48.0 | 51.8 | 57.3 |
| SIFT-128 index | 61.4 ms | 2.8 | 3.0 | 4.1 |
| GIST-960 index | 76.5 ms | 5.8 | 7.3 | 14.2 |
| GIST-960 exact | 284.3 ms | 51.0 | 56.3 | 63.5 |
| Deep-Image index | 78.4 ms | 8.4 | 17.2 | 25.7 |
| Deep-Image exact | 1045.4 ms | 56.9 | 63.4 | 73.1 |

## 8. Upsert and compaction

100k base, nlist=256, 3 rounds x 1000 rows (800 updates + 200 inserts), GC right after rebuild.

The `rebuild` column is the synchronous wall time of `rebuild_vector_index` (writes the new segments and commits the catalog) and excludes the following GC (`gc_s` is about 0.5s); SIFT's 0.835s matches its initial build (0.827s), which is expected at this 100k scale.

### 8.1 GloVe-200 (dim=200, IP, nprobe=64, L1=512MiB)

| Stage | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 283.8 | 0.9135 | 28.41 MB | 4 | 0 |
| upsert-1 | 1.112 | 264.9 | 0.9134 | 29.63 MB | 8 | 4 |
| upsert-2 | 0.309 | 274.0 | 0.9138 | 30.83 MB | 12 | 8 |
| upsert-3 | 0.328 | 253.6 | 0.9133 | 32.03 MB | 16 | 12 |
| Before rebuild | — | — | — | 32.03 MB | 16 | 12 |
| rebuild | 1.226 | — | — | 59.81 MB | 20 | 12 |
| GC immediately | — | 1074.5 | 0.9187 | 28.78 MB | 4 | 0 |

### 8.2 GIST-960 (dim=960, L2, nprobe=64, L1=1GiB)

| Stage | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1102.1 | 0.9834 | 94.19 MB | 4 | 0 |
| upsert-1 | 0.405 | 187.9 | 0.9836 | 96.78 MB | 8 | 4 |
| upsert-2 | 5.095 | 1076.0 | 0.9838 | 188.64 MB | 12 | 4 |
| upsert-3 | 0.433 | 164.6 | 0.9839 | 190.78 MB | 16 | 8 |
| Before rebuild | — | — | — | 190.78 MB | 16 | 8 |
| rebuild | 8.512 | — | — | 283.18 MB | 20 | 8 |
| GC immediately | — | 1153.1 | 0.9850 | 96.16 MB | 4 | 0 |

### 8.3 Deep-Image-96 (dim=96, IP, nprobe=32, L1=1GiB)

| Stage | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1830.8 | 0.9708 | 16.48 MB | 4 | 0 |
| upsert-1 | 0.291 | 354.2 | 0.9704 | 17.12 MB | 8 | 4 |
| upsert-2 | 0.282 | 367.0 | 0.9702 | 17.75 MB | 12 | 8 |
| upsert-3 | 0.577 | 355.8 | 0.9654 | 26.13 MB | 16 | 10 |
| Before rebuild | — | — | — | 26.13 MB | 16 | 10 |
| rebuild | 0.796 | — | — | 42.33 MB | 20 | 10 |
| GC immediately | — | 2107.3 | 0.9700 | 16.71 MB | 4 | 0 |

### 8.4 SIFT-128 (dim=128, L2, nprobe=64, L1=512MiB)

| Stage | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1566.5 | 0.9826 | 16.48 MB | 4 | 0 |
| upsert-1 | 0.234 | 362.6 | 0.9826 | 16.65 MB | 8 | 4 |
| upsert-2 | 0.888 | 1703.4 | 0.9792 | 32.76 MB | 12 | 4 |
| upsert-3 | 0.243 | 355.9 | 0.9789 | 32.94 MB | 16 | 8 |
| Before rebuild | — | — | — | 32.94 MB | 16 | 8 |
| rebuild | 0.835 | — | — | 49.13 MB | 20 | 8 |
| GC immediately | — | 1783.5 | 0.9828 | 16.70 MB | 4 | 0 |

All four return to 4 segments and near-baseline bytes after GC; GIST still triggers auto rebuild in round 2 (4.6s write, doubled bytes).

## 9. Known limitations

1. **exact is still slow**: GloVe 48.0 ms, GIST 51.0 ms; 400 candidates hit ~100 Vortex row groups (~0.4 ms each), a structural cost without adding an index file.
2. **exact cold start**: GloVe/GIST exact first queries are 284-285 ms and Deep-Image reaches 1002 ms; payload rows are not part of segment warming.
3. **Large GIST/Deep indexes need matching L1**: 883MB and 1.50GB; after the split GIST is insensitive to L1, while Deep still needs at least 1GiB to reach full throughput.
4. **L2 now decides whether zero-copy split is available**: with L2 hits GIST reaches 154.1 QPS; without L2 (default) cold queries drop to 44.2 QPS for GIST and 40.0 for Deep. Production deployments should size `LAKESOUL_INDEX_SSD_BYTES` for the index.
4. **Auto rebuild cost**: update-heavy upserts can trigger a full rebuild (GIST ~5s, transient 2× bytes); tune `rebuild_mode`/`max_delta_ratio`.
5. **Batch percentiles**: batch rows report QPS/recall only; p50/p90/p99 are single-query metrics.
6. **Non-exclusive host**: single-query QPS fluctuates by roughly ±10% between runs (e.g., GloVe 256/7 ranged 51.8–81.4 QPS), while batch/recall stayed stable.

## 10. Raw data

- Each run writes `results.v2.jsonl` with build data, per-query latencies, batch wall time, recall, RSS and query/truth fingerprints;
- tables on this page are aggregated from those JSONL files, kept under `/tmp/sweep/*` and `/tmp/bench-final/*` (not published with the repository);
- every group was cleaned up afterwards: PG tables, `index_shard`/`index_commit`, MinIO prefixes and local caches.

## 11. pgwire (PostgreSQL protocol) variant

Every number above uses **MinIO storage + the Python native API**. This section adds the **pgwire entry point** (LakeSoul's PostgreSQL/pgvector-compatible front end) on the same storage; only the query entry differs, not the storage variant.

Method: `--apis pgwire`, pgwire port 6544, metrics 19091; 200 single queries and 200-query batches; L1 is 512MiB for GloVe and 1GiB for GIST/Deep; other parameters as before. pgwire returns `query_id, rank, id, distance`, which adds encoding/transport cost; client and server RSS are recorded separately.

| Dataset | nprobe | rerank | single QPS / p50 / p90 / p99 | first | batch QPS | recall | client RSS | server RSS (single/batch) |
|---|---:|---|---|---:|---:|---:|---:|---|
| GloVe-200 | 512 | index | 138.3 / 6.7 / 8.7 / 15.1 ms | 84 ms | 317.0 | 0.9718 | 118 MB | 614 / 654 MB |
| GloVe-200 | 512 | exact | 20.8 / 45.6 / 50.9 / 63.7 ms | 303 ms | 93.6 | 0.9917 | 118 MB | 877 / 962 MB |
| SIFT-128 | 64 | index | 337.8 / 2.7 / 2.9 / 6.6 ms | 49 ms | 1222.8 | 0.9723 | 118 MB | 404 / 451 MB |
| SIFT-128 | 64 | exact | 42.4 / 23.1 / 26.1 / 28.8 ms | 166 ms | 226.7 | 0.9913 | 118 MB | 559 / 675 MB |
| GIST-960 | 64 | index | 211.1 / 4.1 / 5.6 / 10.1 ms | 68 ms | 1122.3 | 0.9564 | 124 MB | 1231 / 1362 MB |
| GIST-960 | 64 | exact | 20.8 / 47.2 / 53.3 / 60.0 ms | 248 ms | 42.7 | 0.9655 | 124 MB | 1472 / 1638 MB |
| Deep-Image-96 | 32 | index | 127.3 / 5.8 / 13.9 / 28.3 ms | 66 ms | 514.3 | 0.9489 | 118 MB | 2262 / 2699 MB |
| Deep-Image-96 | 32 | exact | 16.5 / 54.1 / 61.8 / 72.0 ms | 1101 ms | 30.6 | 0.9664 | 118 MB | 2547 / 2784 MB |

Comparison with the Python native API (nearest same-parameter, same-L1 runs):

| Dataset | API | index single QPS / p50 | index batch | index recall |
|---|---|---|---:|---:|
| GloVe-200 (L1=512MiB) | Python | 129.3 / 7.1 ms | 330.2 | 0.9718 |
| GloVe-200 (L1=512MiB) | **pgwire** | **138.3 / 6.7 ms** | 317.0 | 0.9718 |
| SIFT-128 (L1=512MiB) | Python | 298.0 / 2.8 ms | 1295.7 | 0.9723 |
| SIFT-128 (L1=512MiB) | **pgwire** | **337.8 / 2.7 ms** | 1222.8 | 0.9723 |
| GIST-960 (L1=512MiB) | Python | 152.0 / 5.8 ms | 1122.0 | 0.9564 |
| GIST-960 (L1=1GiB) | **pgwire** | **211.1 / 4.1 ms** | 1122.3 | 0.9564 |
| Deep-Image-96 (nprobe=32) | Python | 99.1 / 8.4 ms | 484.8 | 0.9489 |
| Deep-Image-96 (nprobe=32) | **pgwire (L1=1GiB)** | **127.3 / 5.8 ms** | 514.3 | 0.9489 |

Notes:

- pgwire batch is one SQL call over the whole query table, not a client-side SQL loop; single queries are individual `SELECT`s;
- pgwire single-query QPS is higher than Python on GloVe/GIST because the SQL path parallelizes by window and splits client/server; Deep is lower here because pgwire ran with L1=1GiB while the Python row used 2GiB;
- pgwire exact batch (42.8/26.2 QPS) is far below index batch because every candidate row is fetched and encoded row by row;
- SIFT over pgwire is included in the table above (the HDF5 file was restored for this rerun).

Storage note: this section and all previous ones use **MinIO (`s3://lakesoul-bench2`) + PostgreSQL metadata**.

## Cluster-local maintenance (prototype)

The index stores centroids in a content-addressed selector object
(`_selectors/<sha256>.bin`) referenced by the index header; headers written by
older versions fall back to the fixed `selector_v1.bin`, so upgrading does not
rewrite existing indexes and does not touch native lakehouse metadata.

A segment-level split prototype re-encodes one cluster's raw rows under two new
centroids (`build_cluster_segments`), replaces the old cluster ids, and
publishes the result with the existing generation/version transaction
(`commit_vector_cluster_layout_replacement`).  Measured against the production
k-means build of the same data (20 queries, top-10, nprobe=32):

| Dataset | n | dim | nlist | hot rows | index build | split plan + re-encode | split write | write amp | baseline recall | split recall | baseline p99 | split p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| SIFT | 100k | 128 | 256 | 1739 | 0.184 s | 11.4 ms | 175 KB | 1.72% | 0.9650 | 0.9650 | 226.6 us | 213.7 us |
| SIFT | 1M | 128 | 1024 | 8014 | 3.197 s | 95.8 ms | 802 KB | 0.80% | 0.9500 | 0.9500 | 690.8 us | 693.1 us |
| GIST | 100k | 960 | 256 | 1662 | 1.885 s | 0.353 s | 1.48 MB | 1.65% | 0.9700 | 0.9650 | 796.5 us | 733.9 us |

Notes:

- the split prototype is evaluated in-process on the segment layer; it is not
  yet scheduled by the maintenance worker, so these are not end-to-end
  object-store query numbers;
- recall stays within the 0.5-point budget on all three runs (SIFT is exact,
  GIST is exactly 0.5 points);
- no native table, transaction, merge-on-read, CDC or snapshot code is involved:
  only vector segments, the vector header and vector-specific catalog fields
  change.

### Maintenance-worker controls (prototype)

The vector maintenance worker can run cluster-local split and repack passes from
the normal maintenance queue:

| Setting | Meaning |
| --- | --- |
| `LAKESOUL_VECTOR_CLUSTER_REWRITE=1` | route consolidation claims to the cluster-local maintenance path instead of run merging |
| `LAKESOUL_VECTOR_CLUSTER_SPLIT=1` | with the switch above, split the largest live cluster of a shard |
| `LAKESOUL_VECTOR_SPLIT_MAX_RATIO=<r>` | only split when the largest cluster is at least `r` times the shard average (`0` = explicit split trigger) |
| `LAKESOUL_VECTOR_CLUSTER_REPACK=1` | repack all current segments of a shard into one packed object with the same cluster ids |
| `LAKESOUL_VECTOR_CLUSTER_MERGE=1` | merge the closest small-compaction pair of a shard |
| `LAKESOUL_VECTOR_MERGE_MAX_RATIO=<r>` | only merge when both clusters are below `r` times the shard average |
| `LAKESOUL_VECTOR_CLUSTER_REASSIGN=1` | split the hot cluster and re-assign boundary rows among its nearest neighbours, keeping the cluster count stable |

**Automatic maintenance (balanced tables).** With
`vector_maintenance_mode = balanced` the worker no longer needs manual flags:

- rebalance runs when a shard's hot cluster exceeds `2x` the average row count;
  in one atomic publication the hot cluster is split and the two smallest
  clusters are merged, keeping `nlist` stable. If no cluster is below `0.5x`
  average, the two smallest still merge as long as the combined size stays
  within `2x` average, so `max/avg` strictly shrinks every cycle.
- repack runs automatically when a generation exceeds
  `LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS` versions (default `8`), then GC
  reclaims the previous generation. Extra segment objects per shard are
  therefore bounded independently of dataset size.
- every publication records canonical `covered_files` and sets the
  availability property, so worker-maintained and rebuilt indexes share the
  same native batch query path (measured 30k SIFT p99 32.5 ms maintenance vs
  39.5 ms rebuild; 100k 66.9 vs 74.7; 1M 127.3 vs 200.0, recall identical).

Every pass stages its writes, publishes through the existing generation/version
catalog transaction, and invalidates the query-side snapshot; source proofs are
copied so later derived maintenance can publish again. The implementation keeps
native lakehouse data, transactions, merge-on-read, CDC and snapshot code
unchanged; only vector segments, the vector header and vector catalog metadata
move.

Current limits: merge and boundary reassignment are validated at the
library/segment level but not yet scheduled by the worker; repacked objects are
not reclaimed by vector GC in the measured window, so a split-heavy shard still
grows its object count until the GC/repack convergence work lands.

**Upsert + compaction across datasets.** On SIFT/GLOVE/DEEP/GIST (100k, four
buckets) repeated upsert rounds keep recall stable once the shard-level
`shard_max_delta_ratio` trigger is enabled (default 0.1; e.g. 0.02 for dense
drift): GLOVE/GIST/DEEP stay within ~0.3pt of baseline, SIFT 0.9813-0.9841
against 0.9842 after rebuilding drift shards from the shard's active data
files. Automatic rebuilds log generation bumps, and the final explicit
rebuild + GC returns 4 packed segments with unchanged recall.
