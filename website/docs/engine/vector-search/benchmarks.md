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
| GloVe-200 | nlist=1024, bits=7, nprobe=512 | 99–134 QPS | 6.5–6.8 ms | 396–440 QPS (10k) | 0.9718 | 18.7 QPS / 49 ms | 0.9917 |
| SIFT-128 | nlist=1024, bits=7, nprobe=64 | 199–322 QPS | 2.4–2.5 ms | 1,668–1,685 QPS | 0.9723 | 44.2 QPS / 19.7 ms | 0.9913 |
| GIST-960 | nlist=1024, bits=7, nprobe=64, L1=1GiB | 135.5 QPS | 6.1 ms | 954 QPS (1k) | 0.9564 | 16.3 QPS / 58 ms | 0.9655 |
| Deep-Image-96 | nlist=1024, bits=7, nprobe=32, L1=2GiB | 129.6 QPS | 5.0 ms | 905 QPS | 0.9489 | 15.7 QPS / 53.9 ms | 0.9664 |

Key takeaways:

- **L1 caches whole clusters, but the hot set of a random query stream is close to the whole index**: one query only touches `nprobe × decoded cluster size × buckets` (≈55MB for GIST, ≈48MB for Deep), so 512MiB is enough for a single query; over 200 random queries almost every cluster is touched, and when L1 cannot hold the decoded index the hit rate drops and misses reload from L2/SSD. GIST (887MB) improves 80→135 QPS and Deep (1.54GB) 25–42→110–130 QPS after raising L1 to 1GiB/2GiB. With locality (repeated/similar queries) or tiny nprobe, 512MiB can still be sufficient.
- **total_bits now supports 1–9** (previously only 1/3/7): each bit adds ~36MB on GloVe and recall rises monotonically; single-query QPS falls from ~181 (1 bit) to ~128 (9 bit). See 3.1 for the full curve.
- **nprobe is the main recall knob**: GloVe nprobe 16→512 raises recall 0.7323→0.9718 while single-query throughput drops 176→103 QPS; SIFT already reaches 0.9723 at nprobe=64.
- **index-only is much faster than exact**: exact reads the original payload, 2–5× slower per query; GloVe exact at 49 ms remains the main gap.
- **Cold start measured 142 ms (GloVe) / 65 ms (SIFT), but L2=0 gives the same 142 ms**: this comes from the OS page cache holding segments after build, not from an L2 hit; with a cold page cache or on another node the first query falls back to MinIO (~400 ms). exact first queries add payload reads (GIST 282 ms, GloVe 392 ms, Deep 1015 ms).
- **upsert/compaction reclaims space**: GC right after rebuild returns GIST 298→101MB, Deep 45→18MB, GloVe 80→39MB and 4 segments; `rebuild_mode=none` disables auto rebuild.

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

## 3. Build: nlist × total_bits

| Dataset | nlist | bits | Build s | Build RSS MiB | Index MiB | Objects |
|---|---:|---:|---:|---:|---:|---:|
| GloVe-200 | 256 | 3 | 9.8 | 780–856 | 166.4 | 8 |
| GloVe-200 | 256 | 7 | 10.8 | 928–942 | 310.8 | 8 |
| GloVe-200 | 1024 | 3 | 14.8 | 767–781 | 174.5 | 8 |
| GloVe-200 | 1024 | 7 | 15.0 | 880 | 318.9 | 8 |
| SIFT-128 | 256 | 3 | 4.14 | 545 | 94.0 | 8 |
| SIFT-128 | 256 | 7 | 4.44 | 583 | 155.0 | 8 |
| SIFT-128 | 1024 | 3 | 6.53 | 511 | 98.4 | 8 |
| SIFT-128 | 1024 | 7 | 7.37 | 441 | 159.4 | 8 |
| GIST-960 | 256 | 3 | 40.7 | 1086 | 399.7 | 8 |
| GIST-960 | 256 | 7 | 44.5 | 1295 | 857.5 | 8 |
| GIST-960 | 1024 | 3 | 56.1 | 777 | 428.9 | 8 |
| GIST-960 | 1024 | 7 | 61.2 | 972 | 886.7 | 8 |
| Deep-Image-96 | 1024 | 7 | 90.6–91.2 | 1245–1328 | 1539.7 | 8 |

Observations:

- **bits 3→7**: GloVe +87%, SIFT +65%, GIST +115% (at nlist=256); recall gains are in sections 4–5.
- **nlist 256→1024**: only +5–8% index size, but build time grows ~30–50% (GIST 44.5→61.2s).
- **Dimension dominates build cost**: GIST (960-d) takes 40–61s, 8–10× SIFT (128-d); Deep-Image has 9.99M rows but only 96-d, so build is ~91s.
- Every index is 8 objects (4 hash buckets × pack + selector); build RSS peaks are driven by raw vectors and quantization temporaries.

### 3.1 total_bits = 1..9 curve (GloVe-200)

Configuration: nlist=1024, nprobe=512, L1=512MiB, L2=1GiB, batch 200; single runs, QPS varies ~±10%.

| total_bits | ex_bits | Index MB | Single QPS / p50 | Batch QPS | recall@100 | Estimator path |
|---:|---:|---:|---:|---:|---:|---|
| 1 | 0 | 102.2 | **181.4 / 4.9ms** | **502.4** | 0.4555 | dedicated binary (ex0) |
| 2 | 1 | 138.3 | 161.8 / 5.5ms | 456.1 | 0.6998 | 1-bit mask kernel |
| 3 | 2 | 174.5 | 143.6 / 6.2ms | 429.8 | 0.8372 | dedicated ex2 (C++ layout) |
| 4 | 3 | 210.6 | 134.9 / 6.9ms | 309.6* | 0.9012 | generic 3-bit (VBMI) |
| 5 | 4 | 246.7 | 141.4 / 6.1ms | 416.0 | 0.9453 | 4-bit nibble kernel |
| 6 | 5 | 282.8 | 118.9 / 7.5ms | 342.1* | 0.9644 | generic 5-bit (VBMI) |
| 7 | 6 | 318.9 | 130.9 / 6.7ms | 392.3 | 0.9718 | dedicated ex6 (C++ layout) |
| 8 | 7 | 355.0 | 122.4 / 7.1ms | 352.2 | 0.9740 | generic 7-bit (VBMI) |
| 9 | 8 | 391.2 | 128.0 / 6.8ms | 393.6 | 0.9747 | 8-bit byte kernel |

\* the low batch QPS for 4/6 bit is single-run noise (repeat runs reach 360–410), not a kernel difference.

Takeaways:

- **Recall rises monotonically** with total_bits: 0.4555 → 0.6998 → 0.8372 → 0.9012 → 0.9453 → 0.9644 → 0.9718 → 0.9740 → 0.9747;
- **Index size grows linearly** (~+36MB per bit on GloVe);
- **Throughput falls overall** with more bits: 1 bit is fastest (181 QPS / batch 502), 7–9 bit sit at 120–130 QPS / batch 350–394;
- **3 bit is the sweet spot for size/recall**: 0.8372 recall at 174MB; 7 bit gives 0.9718 at 319MB;
- Production still recommends **1/3/7** (dedicated C++-compatible kernels); 4/5/6/8/9 are usable for space/recall experiments.

Estimator paths:

| Width | Path | Fallback |
|---|---|---|
| 1/3/7 | dedicated AVX-512/AVX2/scalar kernels (C++ layout) | built-in AVX2/scalar |
| 1-bit (total=2) | AVX-512 mask → 0/1 floats + FMA | AVX2/scalar |
| 4-bit (total=5) | nibble → `vpmovzxbd` → FMA | AVX2/scalar |
| 8-bit (total=9) | bytes → `vpmovzxbd` → FMA | AVX2/scalar |
| 3/5/7-bit generic | AVX-512 VBMI (`vpmultishiftqb`, 64 dims/iter) | AVX-512 → AVX2 → scalar |

`total_bits` validation is relaxed from `{1,3,7}` to **1..=9** in Python `create_table` and the Rust build/compaction/reader paths; existing index formats are unchanged.

### 3.2 core/ex split (experimental, on-demand)

Off by default; set `LAKESOUL_VECTOR_EX_SPLIT=1` to enable. The split is per cluster and on demand:

- When every segment file of a cluster can be mapped from the local L2 cache: L1 keeps only binary codes, ids and scalars; ex codes are read zero-copy through the mapping when a candidate is refined;
- When any file is not cached: the cluster loads the original resident layout from object storage, so correctness never depends on cache hits and L2 may be much smaller than the index;
- Nothing is pinned: a mapping keeps the inode alive, so later cache eviction cannot invalidate loaded clusters; new clusters without a cached file fall back to the resident layout;
- Cold start (empty L2) is correct too: unready clusters load resident and split once their files are cached.

GIST-960 (nlist=1024, nprobe=64, L1=512MiB, L2=1GiB, batch 200):

| Mode | Single QPS / p50 | Batch QPS | recall |
|---|---:|---:|---:|
| default (ex resident) | 80.8 / 11.6ms | 372.3 | 0.9564 |
| **core/ex split** | **138.7 / 6.2ms** | **1091.8** | **0.9564** |

Deep-Image-96 (nlist=1024, nprobe=32, L1=512MiB, batch 200; the index is 1.54GB and may exceed L2):

| L2 | Mode | Single QPS / p50 | Batch QPS | recall |
|---:|---|---:|---:|---:|
| 512MiB | core/ex split (mixed, some clusters resident) | 45.5 / 21.5ms | 58.3 | 0.9489 |
| 1GiB | default | 48.0 / 20.3ms | 61.4 | 0.9489 |
| 1GiB | **core/ex split** | **62.6 / 14.6ms** | **84.2** | **0.9489** |
| 2GiB | default | 57.8 / 16.8ms | 162.2 | 0.9489 |
| 2GiB | **core/ex split** | **96.4 / 9.2ms** | **197.5** | **0.9489** |

Notes:

- Recall matches the default path in every configuration (`ex_dot_misses=0`); cache size only changes the hit rate and throughput;
- Under split, `VmRSS` includes reclaimable file-backed mmap pages;
- Experimental and off by default; disabled on non-Unix platforms; no global capacity guard and no pinning.

### 3.3 Optional v2 layout and cold path (experimental)

With `LAKESOUL_VECTOR_SEGMENT_V2=1` new indexes use v2 segments: the core section (header, centroid, ids, batch data, scalars) comes first, ex payloads use a fixed stride, and each segment carries per-vector CRCs, a core CRC and a fixed trailer. Old v1 segments keep their original path and can be mixed.

- **L2 hit**: the whole v2 segment file is memory-mapped and candidate ex bytes are sliced zero-copy;
- **Cold cluster** (file not in L2): only the trailer, core and CRC table are read by ranges (3 reads), then candidate ex payloads are fetched per fastscan batch with one `get_ranges` call and verified;
- Missing/unreadable ranges fall back to the resident layout, so recall is unaffected.

Measured on GIST-960 (nlist=1024, nprobe=64, bits=7):

| Path | recall | single QPS / p50 | ex bytes per query |
|---|---:|---:|---:|
| v1 split, L2=1GiB | 0.9564 | 150.5 / 5.8ms | 0 (mmap) |
| **v2 split, L2=1GiB** | **0.9564** | **152.2 / 5.7ms** | 0 (mmap) |
| v2 cold, L2=1MiB (one range per cluster) | **0.9564** | 13.5 / 74ms | ~0.55–0.64MB |
| v2 cold, fused ranges per pack (group 8) | **0.9564** | **22.7 / 40.8ms** | ~0.63–0.69MB |

Deep-Image-96 (nlist=1024, nprobe=32, bits=7, L2=1MiB): recall **0.9489** (same as default), **27.0 QPS / 36.4ms** per query with fused pack ranges, ex reads ~0.25–0.29MB per query (hundreds of KB). Cold candidate ex reads moved from one range per batch to one range per cluster, then fuse the candidate ranges of a group (default 8) of clusters per pack object into a single `get_ranges`: GIST single-query latency 346ms -> 74ms -> **40.8ms**, Deep 1.08s -> 62ms -> **36.4ms**.

Coverage (v2 + split, cold path at L2=1MiB or warm path at L2=1GiB, nlist=1024):

| Dataset / bits | Path | recall |
|---|---|---:|
| GIST-960 / bits=3 | cold (L2=1MiB, nprobe=64) | 0.9161 (same as default) |
| GloVe-200 / bits=7 | cold (L2=1MiB, nprobe=512) | 0.9718 (same as default) |
| GIST-960 / bits=1 | warm (L2=1GiB, nprobe=64) | 0.7459 (same as default) |
| GIST-960 / bits=5 | warm (L2=1GiB, nprobe=64) | 0.9507 |
| GIST-960 / bits=9 | warm (L2=1GiB, nprobe=64) | 0.9563 |

Cold reads are measured as ex payload bytes actually fetched by ranges per query; earlier global-counter estimates were inflated by concurrent tiles and are replaced by per-tile diagnostics.

The cold path still has room to improve (threshold pre-seeding, merging ranges per pack, hierarchical bounds); it is aimed at mostly-warm caches with a few cold clusters.

Cold-path storage failures never degrade silently: a failed `get_ranges` is retried once, and a persistent failure makes the affected queries return an error carrying the segment key, cluster id, position and both underlying causes. CRC mismatches, payload-count mismatches and missing payloads are reported with the same specificity.

## 4. Queries: index vs exact, single vs batch

Format: **single QPS / p50 / p90 / p99 / first_ms; batch QPS (nq); recall; single RSS / batch RSS**.

### 4.1 GloVe-200 (nprobe=512, L1=512MiB)

| nlist/bits | index single | batch (nq) | index recall | exact single | exact batch (nq) | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 149.9 / 5.5 / 6.7 / 8.2 / 244 ms | 559.4 (200) | 0.8336 | 20.2 / 47.9 / 54.0 / 58.5 / 298 ms | 102.3 (200) | 0.9981 |
| 256/7 | 48.5–81.4 / 10.9–18.8 / 13.4–22.0 / 22.5–34.6 / 258–310 ms | 448.5–467.0 (200) | 0.9746 | 18.6 / 51.6 / 58.0 / 72.1 / 447 ms | 96.8 (200) | 0.9997 |
| 1024/3 | 117.8 / 5.8 / 6.7 / 77.9 / 347 ms | 444.5 (200) | 0.8372 | 19.5 / 49.1 / 52.9 / 79.8 / 504 ms | 96.6 (200) | 0.9908 |
| 1024/7 | 102.4 / 6.8 / 8.5 / 80.1 / 337 ms | 395.9 (200) | 0.9718 | 19.0 / 49.1 / 54.8 / 117.9 / 517 ms | 93.7 (200) | 0.9917 |

Additional:

- 1024/7 with the fixed harness (shared build warming): **single 134.0 QPS / p50 6.5 / p90 8.0 / p99 24.1 / first 142 ms / batch 403.2** (200).
- Official 512MiB 10k batch: index on **99.0 QPS / 6.77 ms / 439.6 QPS / 0.9718 / RSS 587+920 MiB**; index off 103.1 / 6.6 / 471.5 / RSS 581+921 MiB.
- exact on (200 samples): **18.7 QPS / 48.99 ms / batch 96.1 / recall 0.9917 / RSS 852+977 MiB**; exact off 18.9 / 49.44 / 95.3 / RSS 843+966 MiB.

### 4.2 SIFT-128 (nprobe=64, L1=512MiB)

| nlist/bits | index single | batch (nq) | index recall | exact single | exact batch (nq) | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 293.6 / 2.5 / 2.7 / 37.6 / 101 ms | 1933.1 (200) | 0.8832 | 46.6 / 20.2 / 24.0 / 27.4 / 209 ms | 241.7 (200) | 0.9998 |
| 256/7 | 286.1 / 2.6 / 2.8 / 38.6 / 96 ms | 1804.8 (200) | 0.9747 | 47.7 / 19.5 / 23.6 / 27.0 / 211 ms | 237.4 (200) | 0.9998 |
| 1024/3 | 203.9 / 2.4 / 2.8 / 57.3 / 119 ms | 1751.5 (200) | 0.8884 | 43.8 / 20.0 / 24.2 / 75.6 / 308 ms | 233.5 (200) | 0.9913 |
| 1024/7 | 199.3–322.1 / 2.4–2.5 / 2.8 / 19.8–55.8 / 65–128 ms | 1684.8–1668.4 (200) | 0.9723 | 44.2 / 19.7 / 24.4 / 86.2 / 272 ms | 233.4 (200) | 0.9913 |

SIFT exact is only 4–6× slower than index because the 128-d payload is small; with the fixed harness, index p99 drops from 55.8 ms to 19.8 ms.

### 4.3 GIST-960 (nprobe=64)

| nlist/bits | index single | batch (nq=1000) | index recall | RSS single/batch |
|---|---|---:|---:|---:|
| 256/3 | 113.4 / 8.1 / 9.9 / 19.7 / 96 ms | 824.3 | 0.9294 | 793 / 1064 |
| 256/7 | 17.6 / 56.5 / 72.0 / 89.7 / 158 ms | 227.0 | 0.9800 | 1622 / 2361 |
| 1024/3 | 151.3 / 5.7 / 7.5 / 15.9 / 84 ms | **1134.0** | 0.9161 | 687 / 881 |
| 1024/7 | 80.2 / 11.7 / 17.3 / 23.8 / 91 ms | 373.7 | 0.9564 | 1260 / 2163 |

Additional:

| Configuration | index single | batch (nq=1000) | recall | RSS single/batch |
|---|---|---:|---:|---:|
| 1024/7, nprobe=256 | 23.4 / 40.8 / 61.2 / 79.7 / 194 ms | 241.5 | 0.9817 | 1465 / 2272 |
| 1024/7, **L1=1GiB** | **135.5 / 6.1 / 8.9 / 23.4 / 91 ms** | **953.7** | 0.9564 | 1216 / 1589 |
| 1024/7 exact | 16.3 / 58.1 / 64.8 / 171.5 / 282 ms | 38.6 | 0.9655 | 1500 / 2791 |

GIST 256/7 at 17.6 QPS is not a cache bug: with nlist=256 each cluster holds ~3900 vectors, so nprobe=64 scans ~250k vectors per query, 4× the work of nlist=1024 (976 per cluster). The GIST index is 887MB, so 512MiB L1 yields 80 QPS; 1GiB yields 135.5 QPS.

### 4.4 Deep-Image-96

| L1 | nprobe | index single | batch (nq=200) | recall | RSS single/batch |
|---:|---:|---|---:|---:|---:|
| 512MiB | 32 | 42.2 / 21.6 / 29.0 / 43.9 / 90 ms | 61.6 | 0.9489 | 1162 / 2219 |
| 512MiB | 64 | 25.5 / 40.9 / 50.6 / 64.3 / 117 ms | 52.6 | 0.9691 | 1186 / 2384 |
| **2GiB** | 32 | **129.6 / 5.0 / 14.9 / 31.4 / 92 ms** | **904.5** | 0.9489 | 1909 / 2044 |
| **2GiB** | 64 | **110.4 / 5.6 / 15.2 / 60.1 / 134 ms** | **617.9** | 0.9691 | 2015 / 2204 |

The Deep-Image index is 1.54GB and thrashes at 512MiB; 2GiB fits it, improving single-query throughput 3–5× and batch 12–15× with identical recall.

Deep-Image exact (1024/7, nprobe=32, L1=2GiB):

| Metric | Value |
|---|---:|
| Build s / build RSS | 88.2 / 1287 MiB |
| Single QPS / p50 / p90 / p99 | 15.7 / 53.9 / 63.1 / 277.2 ms |
| Single first | 1015 ms |
| Batch (nq=200) | 30.2 QPS |
| recall | 0.9664 |
| RSS single/batch | 2314 / 2710 MiB |

exact p50 is an order of magnitude above index (54 vs 5 ms); first reaches 1015 ms because payload rows are read randomly from 10M rows and the first query builds the candidate row cache.

## 5. nprobe sweep: recall, latency, RSS

Format: **nprobe → single QPS / p50 / batch QPS / recall / single RSS / batch RSS**.

### GloVe-200 (nlist=1024, bits=7)

| nprobe | single QPS / p50 | batch (200) | recall | RSS single/batch |
|---:|---|---:|---:|---:|
| 16 | 175.8 / 4.7 ms | **2016.1** | 0.7323 | 478 / 496 |
| 64 | 142.6 / 4.7 ms | 1187.2 | 0.8682 | 554 / 578 |
| 256 | 116.2 / 5.1 ms | 614.1 | 0.9518 | 555 / 576 |
| 512 | 103.3 / 6.6 ms | 396.5 | 0.9718 | 558 / 577 |

### SIFT-128 (nlist=1024, bits=7)

| nprobe | single QPS / p50 | batch (200) | recall | RSS single/batch |
|---:|---|---:|---:|---:|
| 16 | 216.8 / 2.2 ms | **2502.8** | 0.8807 | 375 / 400 |
| 64 | 200.8 / 2.5 ms | 1642.3 | 0.9723 | 382 / 403 |
| 256 | 172.0 / 3.2 ms | 900.2 | 0.9777 | 385 / 405 |
| 512 | 149.9 / 4.0 ms | 560.3 | 0.9777 | 392 / 409 |

### GIST-960 (nlist=1024, bits=7)

| nprobe | single QPS / p50 | batch (1000) | recall | RSS single/batch |
|---:|---|---:|---:|---:|
| 64 | 80.2 / 11.7 ms | 373.7 | 0.9564 | 1260 / 2163 |
| 256 | 23.4 / 40.8 ms | 241.5 | 0.9817 | 1465 / 2272 |

Takeaways: GloVe needs nprobe=512 for 0.9718; SIFT reaches 0.9723 at 64 and further nprobe barely helps; GIST 64→256 adds 0.025 recall but is 3.4× slower per query. **Batch QPS falls roughly linearly with nprobe**, since each query scans more clusters.

## 6. L1 / L2 cache sizing

### 6.1 GloVe-200 (nlist=1024, bits=7, nprobe=512)

| L1 | L2 | index single | index recall | exact single | exact recall | RSS (index / exact, single/batch) |
|---:|---:|---|---:|---|---:|---|
| 256MiB | 0 | 24.8 / 35.2 ms | 0.9718 | 12.6 / 73.9 ms | 0.9917 | 794/897 · 1091/1275 |
| 256MiB | 1GiB | 22.3 / 40.2 ms | 0.9718 | 12.6 / 73.4 ms | 0.9917 | 745/918 · 1111/1329 |
| 1GiB | 0 | 106.2 / 6.6 ms | 0.9718 | 19.4 / 48.4 ms | 0.9917 | 554/572 · 877/1042 |
| 1GiB | 1GiB | 106.1 / 6.5 ms | 0.9718 | 19.2 / 49.1 ms | 0.9917 | 553/572 · 860/1035 |

### 6.2 L1 effect across datasets

| Dataset | Index size | 512MiB L1 | Larger L1 | Gain |
|---|---:|---|---|---|
| SIFT-128 | 159MB | 199 QPS / 2.4ms | not needed | — |
| GloVe-200 | 319MB | 102 QPS / 6.8ms | 1GiB: 106 QPS / 6.5ms | small |
| GIST-960 | 887MB | 80.2 QPS / 11.7ms | 1GiB: **135.5 QPS / 6.1ms** | 1.7× |
| Deep-Image-96 | 1.54GB | 25–42 QPS / 21–41ms | 2GiB: **110–130 QPS / 5–5.6ms** | 3–5× |

Conclusions:

- **L1 is a cluster cache; hit rate depends on the stream's hot set, not only one query**: a single query touches nprobe × decoded bytes × buckets, but random queries cover nearly all clusters. When L1 is smaller than the decoded index, misses reload clusters from L2/SSD.
- When L1 is below the working set, RSS gets *higher* because of repeated decoding.
- **On this host L2 changes neither hot nor cold results measurably**: GloVe hot 106.1 vs 106.2 QPS and first query 142 vs 142 ms for 1GiB vs 0; GIST (512MiB L1) hot 80.2 vs 79.7 QPS and first 91 vs 101 ms. MinIO and the query process share the host, so segment bytes are served by the OS page cache at L2-like speed. The earlier 417 ms "no-L2 cold start" also had a cold page cache and cannot be attributed to L2. L2 matters when the object store is remote, after eviction, or on a fresh node;
- exact payload rows are not part of the segment cache, so first exact queries still read from MinIO.

### 6.3 Cache hierarchy: L1 → L2 → MinIO (with hit counters)

Default read path:

```
ClusterCache (L1, decoded clusters)
  ├─ hit → scan
  └─ miss → SegmentByteCache (L2, raw segment bytes)
        ├─ hit (memory index, or disk file with a matching key) → pread
        └─ miss → object store get_range / get
                   └─ 2Q: first access is recorded, second access fills asynchronously
```

- Build writes `pack_*.seg` / `selector_v1.bin` **directly into L2**, bypassing 2Q, so a build-then-query run hits L2 on the first query;
- non-packed layouts are warmed in `write_segment` too;
- `LAKESOUL_INDEX_SSD_BYTES=0` disables L2 and L1 misses go straight to MinIO;
- exact payload rows use `pk_locator` / block cache and do **not** go through this chain.

Measured counters (GIST, L1=512MiB, L2=1GiB, nprobe=64, 200 queries, via `vector_cache_stats()`):

| Metric | Value |
|---|---:|
| L1 hits / misses | 84,199 / 18,201 (82.2% hit rate) |
| L2 hits / misses | 18,201 / **0** (100%) |
| L2 bytes read | 5.73 GB (315KB per miss) |
| L1 resident / capacity | 472 MB / 483 MB |
| L2 used / capacity | 905 MB / 1 GiB |

→ **Every L1 miss was served by L2; none went back to MinIO.**

L2 on/off:

| Dataset | Metric | L2=1GiB | L2=0 |
|---|---|---:|---:|
| GloVe-200 | hot single QPS | 106.1 | 106.2 |
| GloVe-200 | first query | 142 ms | 142 ms |
| GIST-960 (L1=512MiB) | hot single QPS | 80.2 | 79.7 |
| GIST-960 (L1=512MiB) | first query | 91 ms | 101 ms |

Why L2 hits do not improve latency here:

- MinIO and the query process share the host, and segment bytes also sit in the OS page cache (`Cached` ≈18GB on this machine);
- L2 `pread` and MinIO `GET` both hit the page cache / the same local SSD, so only object-store protocol overhead is saved;
- 2Q's "first access does not fill" further reduces L2's cold-read benefit.

Conclusion: **L1's benefit is clear and repeatable; L2 is not measurable with a co-located MinIO and a large page cache. It matters with a remote object store, a cold page cache, or a separate node.**

## 7. Cold start and percentiles

| Scenario | first_ms | p50 | p90 | p99 | Note |
|---|---:|---:|---:|---:|---|
| GloVe index (512MiB, warming visible) | **142** | 6.5 | 8.0 | 24.1 | after fixing harness cache paths |
| GloVe index (warming not visible, old harness) | 337 | 6.8 | 8.5 | 80.1 | build/query used different cache dirs |
| SIFT index (warming visible) | **65** | 2.5 | 2.7 | 19.8 | |
| GIST index (512MiB) | 84–96 | 5.7–8.1 | 7.5–9.9 | 15.9–19.7 | |
| GIST exact | 282 | 58.1 | 64.8 | 171.5 | payload reads |
| GloVe exact | 392–517 | 48.8–49.1 | 54.2–54.8 | 67.2–117.9 | payload reads |
| Deep-Image exact (2GiB L1) | 1015 | 53.9 | 63.1 | 277.2 | payload reads across 10M rows |

Mechanism (with measurement correction):

- during build, `pack_*.seg` and `selector_v1.bin` are also written into the local `index-cache/segments`, and the harness seeds that directory into the query process;
- however, with **L2=0 and no warming the GloVe first query is still 142 ms** (the build just wrote the segments and they sit in the OS page cache), so 142 ms does not prove an L2 benefit;
- only with a **cold page cache / another node / a remote object store** does the first query fall back to MinIO (~400 ms), where local L2 warming matters;
- this host has no root to run `drop_caches`, so L2 and page cache cannot be separated in these tests.

## 8. upsert and compaction

All three runs use 100k base rows, nlist=256, 3 rounds × 1000 rows (800 overwrites + 200 inserts), then rebuild followed by immediate GC.

### 8.1 GloVe-200 (dim=200, L2 truth, nprobe=64)

| Phase | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 201.1 | 0.9297 | 39.03 MB | 4 | 0 |
| round1 | 0.410 | 121.5 | 0.9307 | 41.06 MB | 8 | 4 |
| round2 | 0.440 | 116.6 | 0.9307 | 43.05 MB | 12 | 8 |
| round3 | 0.466 | 108.3 | 0.9313 | 45.04 MB | 16 | 12 |
| rebuild | 2.513 | — | 0.9413 | 80.28 MB | 20 | 12 |
| **immediate GC** | — | — | — | **39.45 MB** | **4** | **0** |

### 8.2 GIST-960 (dim=960, L2, nprobe=64, L1=1GiB)

| Phase | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 250.7 | 0.9867 | 101.8 MB | 4 | 0 |
| round1 | 0.453 | 124.2 | 0.9870 | 101.8 MB | 8 | 4 |
| round2 | **4.921** | 309.0 | 0.9880 | **198.6 MB** | 12 | 4 |
| round3 | 0.424 | 106.6 | 0.9897 | 200.8 MB | 16 | 8 |
| rebuild | 5.256 | — | — | 298.0 MB | 20 | 8 |
| **immediate GC** | — | — | — | **101.2 MB** | **4** | **0** |

The 4.9s / doubled-size round2 is an **auto rebuild**, not a failure:

- trigger: `rebuild_mode=auto` and any cluster's `delta_vectors / base_vectors > max_delta_ratio` (default 1.0);
- repeating with `rebuild_mode=none` gives 0.603/0.427/0.436s and 101.8→104.5→107.3MB, so the anomaly disappears;
- `auto + max_delta_ratio=0.005` reproduces round2 exactly (5.0s, doubled bytes);
- with pure inserts of 1000 rows the largest measured cluster delta ratio is 0.11 (base 9 + delta 1), far below 1.0; the script's 800 overwrites per round make the update/delete path trigger the rebuild.

For update-heavy workloads, set `rebuild_mode`/`max_delta_ratio` explicitly and watch rebuild logs/cost.

### 8.3 Deep-Image-96 (dim=96, IP, nprobe=32, L1=1GiB)

| Phase | Write s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 407.7 | 0.9767 | 18.3 MB | 4 | 0 |
| round1 | 0.258 | 198.8 | 0.9763 | 18.3 MB | 8 | 4 |
| round2 | 0.270 | 146.7 | 0.9770 | 19.0 MB | 12 | 8 |
| round3 | 0.566 | 158.1 | 0.9730 | 27.9 MB | 16 | 10 |
| rebuild | 0.965 | — | — | 45.3 MB | 20 | 10 |
| **immediate GC** | — | — | — | **17.9 MB** | **4** | **0** |

All three satisfy: recall does not drop after upserts (&lt;0.5% variation), segments grow by 4 per round, and immediate GC after rebuild returns to 4 segments and near-baseline bytes.

## 9. Differences from the old pages

The old pages came from different rounds and protocols (e.g., 10k batch for SIFT/GloVe/Deep, 1k for GIST; different nprobe/cache settings). They are not directly comparable. Main differences:

| Item | Old docs | This page |
|---|---|---|
| GloVe index single | 56.0 QPS / 7.106 ms | 99–134 QPS / 6.5–6.8 ms (L1=512MiB) |
| GloVe index batch | 1204.3 QPS (10k) | 396–440 QPS (200 sampled; 456 QPS in a 10k recheck) |
| GloVe exact single | 21.4 QPS / 16.724 ms | 18.7 QPS / 48.99 ms |
| SIFT index single | 204.0 QPS / 3.30 ms | 199–322 QPS / 2.4–2.5 ms |
| SIFT index batch | 4382.6 QPS (10k) | 1668–1685 QPS (200) |
| GIST index single | 9.9–13.0 QPS | 80.2 (512MiB) / 135.5 (1GiB) QPS |
| Deep index single | 17.5 QPS | 25.5–42.2 (512MiB) / 110–130 (2GiB) QPS |
| Build (GloVe) | 57.99 s / 802.8 MiB | 15.0 s / 880 MiB (this host, warmed L2) |

Notes:

- **Batch QPS depends heavily on batch_nq, parallelism and cache state.** The old 10k batch is a different measurement from this page's 200-query samples; a 10k recheck on this host gives 456 QPS for GloVe, below the old 1204. That is a protocol/hardware difference, not evidence of a regression.
- **exact 16.7 ms vs 49 ms**: the old value came from a different round/parameters. This page's 400-candidate, single-window take path is stable at 48.8–49.4 ms; the remaining cost is random row-group payload reads.
- The old GIST/Deep single-query numbers were single-digit to low-teens QPS because L1 was 512MiB while the index was larger; this page adds 1GiB/2GiB results and the index-size/L1 relationship.

## 10. Known limitations

1. **exact is still slow**: GloVe 49 ms, GIST 58 ms; 400 candidates hit ~100 Vortex row groups (~0.4 ms each), a structural cost without adding an index file.
2. **exact cold start**: GloVe/GIST exact first queries are 282–392 ms and Deep-Image reaches 1015 ms; payload rows are not part of segment warming.
3. **Large GIST/Deep indexes need matching L1**: 887MB and 1.54GB; under-sized L1 collapses single-query throughput and raises RSS.
4. **The L2 benefit is not demonstrated on this host**: a co-located MinIO plus the OS page cache mask it; L2=0 matches L2=1GiB for both hot and cold runs. Verifying L2 needs a remote object store, a cold page cache, or a separate node.
4. **Auto rebuild cost**: update-heavy upserts can trigger a full rebuild (GIST ~5s, transient 2× bytes); tune `rebuild_mode`/`max_delta_ratio`.
5. **Batch percentiles**: batch rows report QPS/recall only; p50/p90/p99 are single-query metrics.
6. **Non-exclusive host**: single-query QPS fluctuates (e.g., GloVe 256/7 ranged 48.5–81.4 QPS), while batch/recall stayed stable.

## 11. Raw data

- Each run writes `results.v2.jsonl` with build data, per-query latencies, batch wall time, recall, RSS and query/truth fingerprints;
- tables on this page are aggregated from those JSONL files, kept under `/tmp/sweep/*` and `/tmp/bench-final/*` (not published with the repository);
- every group was cleaned up afterwards: PG tables, `index_shard`/`index_commit`, MinIO prefixes and local caches.

## 12. pgwire (PostgreSQL protocol) variant

Every number above uses **MinIO storage + the Python native API**. This section adds the **pgwire entry point** (LakeSoul's PostgreSQL/pgvector-compatible front end) on the same storage; only the query entry differs, not the storage variant.

Method: `--apis pgwire`, pgwire port 6544, metrics 19091; 200 single queries and 200-query batches; L1 is 512MiB for GloVe and 1GiB for GIST/Deep; other parameters as before. pgwire returns `query_id, rank, id, distance`, which adds encoding/transport cost; client and server RSS are recorded separately.

| Dataset | nprobe | rerank | single QPS / p50 / p90 / p99 | first | batch QPS | recall | client RSS | server RSS (single/batch) |
|---|---:|---|---|---:|---:|---:|---:|---|
| GloVe-200 | 512 | index | 151.8 / 5.7 / 7.3 / 19.3 ms | 122 ms | 412.4 | 0.9718 | 120 MB | 741 / 779 MB |
| GloVe-200 | 512 | exact | 20.1 / 46.0 / 51.0 / 59.7 ms | 729 ms | 100.2 | 0.9917 | 120 MB | 820 / 929 MB |
| GIST-960 | 64 | index | 171.3 / 4.4 / 7.9 / 23.3 ms | 87 ms | 907.4 | 0.9564 | 126 MB | 1241 / 1690 MB |
| GIST-960 | 64 | exact | 20.0 / 47.9 / 54.9 / 68.9 ms | 292 ms | 42.3 | 0.9655 | 126 MB | 1361 / 1658 MB |
| Deep-Image-96 | 32 | index | 70.2 / 12.8 / 21.4 / 49.1 ms | 96 ms | 122.0 | 0.9489 | 119 MB | 1642 / 2652 MB |
| Deep-Image-96 | 32 | exact | 15.0 / 60.5 / 68.0 / 86.9 ms | 1107 ms | 26.3 | 0.9664 | 119 MB | 1809 / 2566 MB |

Comparison with the Python native API (nearest same-parameter, same-L1 runs):

| Dataset | API | index single QPS / p50 | index batch | index recall |
|---|---|---|---:|---:|
| GloVe-200 | Python | 99–134 / 6.5–6.8 ms | 396–440 | 0.9718 |
| GloVe-200 | **pgwire** | **151.8 / 5.7 ms** | **412.4** | 0.9718 |
| GIST-960 (L1=1GiB) | Python | 135.5 / 6.1 ms | 953.7 | 0.9564 |
| GIST-960 (L1=1GiB) | **pgwire** | **171.3 / 4.4 ms** | 907.4 | 0.9564 |
| Deep-Image-96 (nprobe=32) | Python (L1=2GiB) | 129.6 / 5.0 ms | 904.5 | 0.9489 |
| Deep-Image-96 (nprobe=32) | **pgwire (L1=1GiB)** | **70.2 / 12.8 ms** | **122.0** | 0.9489 |

Notes:

- pgwire batch is one SQL call over the whole query table, not a client-side SQL loop; single queries are individual `SELECT`s;
- pgwire single-query QPS is higher than Python on GloVe/GIST because the SQL path parallelizes by window and splits client/server; Deep is lower here because pgwire ran with L1=1GiB while the Python row used 2GiB;
- pgwire exact batch (42.3/26.3 QPS) is far below index batch because every candidate row is fetched and encoded row by row;
- **SIFT was not measured over pgwire**: its HDF5 file is not on this host (removed during cleanup and not re-downloaded); the Python SIFT results are in sections 3–5.

Storage note: this section and all previous ones use **MinIO (`s3://lakesoul-bench2`) + PostgreSQL metadata**; the old "local file" variant was folded into this page and removed.
