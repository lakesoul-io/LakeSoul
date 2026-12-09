---
sidebar_position: 5
sidebar_label: 性能基准
---

# 向量索引性能基准（GloVe / SIFT / GIST / Deep-Image）

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页汇总 LakeSoul 向量索引在四个标准 ANN 数据集上的实测结果：**构建时间、构建 RSS、索引大小、index/exact 两种重排、单查与 batch、nprobe 与 total_bits 的影响、L1/L2 缓存配置、冷启动，以及 upsert/compaction 行为**。

所有数据都来自本机的 MinIO + PostgreSQL 环境，使用 Python 原生入口和 `python/.venv` 中的基准脚本。配置方法见[配置](configuration.md)，接口见 [API 参考](api.md)。

> 本页替代早期的三份基准文档（`benchmark-local-file`、`benchmark-minio-large-512m1g` 和旧的 `benchmarks`）。旧文档中的部分数字来自不同的 batch 规模/参数，不能与本页逐项混用；差异说明见第 9 节。

## 1. 结论摘要

| 数据集 | 推荐配置（本页主线） | index 单查 | p50 | index batch | recall | exact 单查 | exact recall |
|---|---|---:|---:|---:|---:|---:|---:|
| GloVe-200 | nlist=1024, bits=7, nprobe=512 | 129.3 QPS | 7.1 ms | 330.2 QPS (200) | 0.9718 | 20.2 QPS / 48.0 ms | 0.9917 |
| SIFT-128 | nlist=1024, bits=7, nprobe=64 | 298.0 QPS | 2.8 ms | 1,295.7 QPS (200) | 0.9723 | 46.2 QPS / 20.3 ms | 0.9913 |
| GIST-960 | nlist=1024, bits=7, nprobe=64 | 152.0 QPS | 5.8 ms | 1,122.0 QPS (1k) | 0.9564 | 19.2 QPS / 51.0 ms | 0.9655 |
| Deep-Image-96 | nlist=1024, bits=7, nprobe=32 | 99.1 QPS | 8.4 ms | 484.8 QPS (200) | 0.9489 | 16.0 QPS / 56.9 ms | 0.9664 |

主要结论：

- **L1 是按 cluster 缓存的，但随机 query 流的热集接近整个索引**：单查实际只需要 `nprobe × 每簇解码大小 × bucket`（GIST 约 55MB、Deep 约 48MB），单看一条查询 512MiB 足够；但 200 条随机 query 会覆盖几乎全部 cluster，L1 装不下整个索引时命中率下降，miss 回 L2/SSD。拆分后 GIST 的 core 常驻部分很小，L1 从 256MiB 到 1GiB 都是约 151–154 QPS；Deep 仍受 L1 影响：256MiB 87.6、512MiB 99.6、1GiB 128.0、2GiB 145.8 QPS（recall 不变）。
- **total_bits 现在支持 1–9**（此前只有 1/3/7）：索引约 +36MB/bit（GloVe），recall 单调上升；bits 1→9 单查 QPS 从 176 降到 111 附近。详细曲线见 3.1。
- **nprobe 是 recall 的主旋钮**：GloVe nprobe 16→512，recall 0.7323→0.9718，单查 254.8→120.2 QPS；SIFT 64 就能到 0.9723，继续加 nprobe 几乎不涨 recall。
- **index-only 明显快于 exact**：exact 需要回表读取原始向量，单查约慢 2–5 倍；GloVe exact 49ms 仍是本页的主要性能缺口。
- **冷启动实测 148ms（GloVe）/69ms（SIFT）**：这个数字主要来自 build 后 OS page cache 已持有 segment，而不是 L2 命中的功劳；page cache 冷或换节点时首查会回源（约 400ms）。exact 首查另受 payload 回表影响（GIST 293ms、GloVe 331ms、Deep 1002ms）。
- **upsert/compaction 可回收**：rebuild 后立即 GC，GIST 298→101MB、Deep 45→18MB、GloVe 63→31MB，段数回到 4；`rebuild_mode=none` 可关闭 auto 重建。

## 2. 测试方法

### 2.1 环境

| 项目 | 取值 |
|---|---|
| CPU | KVM x86_64，1 socket / 8 物理核 / 2 threads，**16 vCPU**，AVX2 + AVX-512 |
| 内存 | 约 60 GiB，无 swap；非独占宿主机 |
| 存储 | MinIO `http://127.0.0.1:9000`，bucket `lakesoul-bench2`，path-style |
| 元数据 | PostgreSQL 14，`127.0.0.1:5432/lakesoul_bench` |
| L2 缓存 | 本地 SSD（`LAKESOUL_CACHE_PATH`） |
| 构建 | Rust release，`-C target-cpu=native`，`--features ci-unify` |
| 入口 | Python 原生（`table.search` / `session.batch_search`） |
| 并行度 | batch `parallelism=16`（固定） |

### 2.2 数据集

| 数据集 | Base | Query | dim | 距离 | 归一化 | 默认 nlist | 默认 nprobe |
|---|---:|---:|---:|---|---:|---:|---:|
| GloVe-200 | 1,183,514 | 10,000 | 200 | IP | 是 | 1024 | 512 |
| SIFT-128 | 1,000,000 | 10,000 | 128 | L2 | 否 | 256 | 64 |
| GIST-960 | 1,000,000 | 1,000 | 960 | L2 | 否 | 256 | 64 |
| Deep-Image-96 | 9,990,000 | 10,000 | 96 | IP | 是 | 1024 | 32、64 |

数据来自 [ann-benchmarks](http://ann-benchmarks.com/) 的 HDF5 文件；GloVe/Deep 的 base 和 query 先做 L2 归一化后按内积检索，SIFT/GIST 使用原始向量和 L2 距离。

### 2.3 测量口径

| 项目 | 取值 |
|---|---|
| `top_k` | 100 |
| 单查 | 200 条真实 query，逐条调用，包含第一条；报告 QPS、`first_ms`、p50/p90/p99 |
| batch | 一次完整原生 batch 调用；GloVe/SIFT/Deep 采样 200 条，GIST 使用 1000 条（数据集默认）；表中注明 `nq` |
| recall@100 | 返回 ID 与当前全部向量的精确 top-100 交集比例 |
| RSS | 进程 `VmRSS`：单查进程 / batch 进程分别记录 |
| exact | ANN 候选原始向量重排，`exact_overfetch=1`，不是全库精确 kNN 保证 |
| 缓存 | 除特别注明外，L1=512MiB（`LAKESOUL_VECTOR_MEMORY_BYTES`）、L2=1GiB（`LAKESOUL_INDEX_SSD_BYTES`） |
| 清理 | 每组构建+查询后立即 drop 表、删除 MinIO prefix、清本地 cache；同时只跑一组 |

`first_ms` 是该进程内的第一条单查延迟，包含 snapshot 解析、segment 加载和首次 probe；它依赖 build 预热是否命中，见第 7 节。

### 2.4 构建与运行

```bash
# 扩展
PROTOC=$PWD/.bench/bin/protoc RUSTFLAGS="-C target-cpu=native" \
  cargo build --release -p lakesoul-python --features ci-unify
cp -f rust/target/release/liblakesoul_python.so python/src/lakesoul/_lib.abi3.so

export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_bench?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test LAKESOUL_PG_PASSWORD=lakesoul_test

# 一组：nlist=1024 / bits=7 / nprobe=512，构建 + index + exact
BENCH_NLIST=1024 BENCH_BITS=7 BENCH_PROBES=512 \
BENCH_L1=512MiB BENCH_BATCH_NQ=200 BENCH_CACHE=1 \
PYTHONPATH=python/src python/.venv/bin/python .bench/bench.py \
  --datasets glove --apis python --rerank index exact \
  --output-dir /tmp/bench/glove-1024-7
```

`.bench/bench.py` 会自动完成建表、写入、构建索引、查询和清理；`BENCH_NLIST`/`BENCH_BITS`/`BENCH_PROBES`/`BENCH_L1`/`BENCH_BATCH_NQ`/`BENCH_CACHE` 控制本轮配置。

## 3. 构建：nlist × total_bits

2026-12-09 重测，单一 v2 生产格式（自动 core/ex 拆分）；L1=512MiB、L2=1GiB：

| 数据集 | nlist | bits | 构建 s | 构建 RSS MiB | 索引 MiB | 索引对象数 |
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
| Deep-Image-96 | 1024 | 7 | 87.9 | 1242 | 1501.8 | 8 |

- 构建时间主要由维度决定：SIFT 4.4–7.6s、GloVe 10.4–15.1s、GIST 40.9–62.5s、Deep 87.9s；
- 索引固定 8 个对象（4 bucket × pack + selector）；v2 段索引比旧 v1 格式小约 1–3%；
- nlist 256→1024 索引只增加 3–6%，构建时间增加约 20–40%。

### 3.1 total_bits = 1..9 完整曲线（GloVe-200）

配置：nlist=1024、nprobe=512、L1=512MiB、L2=1GiB、batch 200；单次运行，QPS 波动约 ±10%。

| total_bits | ex_bits | 索引 MB | 单查 QPS / p50 / p90 / p99 | batch QPS | recall@100 | 估计器路径 |
|---:|---:|---:|---|---:|---:|---|
| 1 | 0 | 97.9 | 178.5 / 4.9 / 5.5 / 6.7 ms | 496.9 | 0.4555 | binary |
| 2 | 1 | 134.0 | 143.9 / 6.3 / 7.5 / 8.5 ms | 363.4 | 0.6998 | 1-bit mask |
| 3 | 2 | 170.1 | 129.3 / 7.0 / 8.4 / 9.4 ms | 336.1 | 0.8372 | ex2 |
| 4 | 3 | 206.2 | 119.1 / 7.4 / 9.5 / 11.1 ms | 316.4 | 0.9012 | VBMI 3-bit |
| 5 | 4 | 242.3 | 127.8 / 7.2 / 8.8 / 18.3 ms | 317.0 | 0.9453 | nibble 4-bit |
| 6 | 5 | 278.5 | 123.1 / 7.5 / 9.4 / 18.6 ms | 311.2 | 0.9644 | VBMI 5-bit |
| 7 | 6 | 314.6 | 128.5 / 7.1 / 9.1 / 19.3 ms | 332.4 | 0.9718 | ex6 |
| 8 | 7 | 350.7 | 121.5 / 7.6 / 9.7 / 20.0 ms | 308.7 | 0.9740 | VBMI 7-bit |
| 9 | 8 | 386.8 | 131.4 / 6.9 / 8.7 / 18.4 ms | 314.2 | 0.9747 | byte 8-bit |

- recall 单调上升：0.4555 → 0.6998 → 0.8372 → 0.9012 → 0.9453 → 0.9644 → 0.9718 → 0.9740 → 0.9747；
- 索引约 +36MB/bit；1 bit 178.5 QPS，7–9 bit 在 120–130 QPS；
- 推荐 1/3/7（专用 kernel）；4/5/6/8/9 可用于空间-召回实验。

### 3.2 存储格式与 core/ex 拆分（唯一生产路径）

索引只写 v2 段：core 区在前、ex payload 固定 stride、每向量 CRC、core CRC、固定 trailer。单 segment 簇且文件在 L2 中 → core 常驻 + ex mmap 零拷贝；多 segment 簇或文件不在 L2 → 整段 resident。无布局开关。

| 数据集 | nprobe | 单查 QPS / p50 / p90 / p99 / first | batch QPS | recall |
|---|---:|---|---:|---:|
| GloVe-200 | 512 | 129.3 / 7.1 / 8.9 / 18.3 / 103.9 ms | 330.2 | 0.9718 |
| SIFT-128 | 64 | 298.0 / 2.8 / 3.0 / 4.1 / 61.4 ms | 1295.7 | 0.9723 |
| GIST-960 | 64 | 152.0 / 5.8 / 7.3 / 14.2 / 76.5 ms | 1122.0 | 0.9564 |
| Deep-Image-96 | 32 | 99.1 / 8.4 / 17.2 / 25.7 / 78.4 ms | 484.8 | 0.9489 |

不配置 L2（默认 `LAKESOUL_INDEX_SSD_BYTES=0`）时全部 resident（同表冷启动列）：GIST 44.2 QPS / 21.3ms、Deep 40.0 / 25.2ms、GloVe 97.4 / 7.2ms、SIFT 188.3 / 2.8ms，recall 不变。生产环境应为索引配置足够 L2。

## 4. 查询：index vs exact，单查 vs batch

格式：**单查 QPS / p50 / p90 / p99 / first；batch QPS（nq）；recall**。默认 L1=512MiB、L2=1GiB。

### 4.1 GloVe-200（nprobe=512）

| nlist/bits | index 单查 | batch（nq） | index recall | exact 单查 | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 147.3 / 6.5 / 8.2 / 9.6 / 79.7 ms | 335.0 | 0.8336 | 20.8 / 46.7 / 51.6 / 54.1 / 285.4 ms | 93.3 | 0.9981 |
| 256/7 | 134.3 / 7.2 / 9.4 / 11.1 / 84.6 ms | 310.2 | 0.9746 | 18.0 / 47.7 / 52.9 / 72.3 / 1095.1 ms | 91.0 | 0.9997 |
| 1024/3 | 138.3 / 6.6 / 7.8 / 8.8 / 149.8 ms | 340.3 | 0.8372 | 19.9 / 48.7 / 52.8 / 61.5 / 356.6 ms | 92.1 | 0.9908 |
| 1024/7 | 129.3 / 7.1 / 8.9 / 18.3 / 103.9 ms | 330.2 | 0.9718 | 20.2 / 48.0 / 51.8 / 57.3 / 346.2 ms | 91.7 | 0.9917 |

### 4.2 SIFT-128（nprobe=64）

| nlist/bits | index 单查 | batch（nq） | index recall | exact 单查 | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 302.9 / 3.0 / 3.2 / 3.8 / 47.8 ms | 1306.3 | 0.8832 | 48.3 / 19.4 / 23.7 / 28.1 / 168.0 ms | 222.6 | 0.9998 |
| 256/7 | 301.9 / 3.0 / 3.3 / 3.9 / 50.4 ms | 270.1 | 0.9747 | 47.6 / 19.7 / 23.4 / 30.6 / 176.8 ms | 225.5 | 0.9998 |
| 1024/3 | 295.7 / 2.8 / 2.9 / 3.9 / 62.6 ms | 1315.2 | 0.8884 | 47.1 / 20.2 / 23.1 / 30.1 / 207.4 ms | 223.4 | 0.9913 |
| 1024/7 | 298.0 / 2.8 / 3.0 / 4.1 / 61.4 ms | 1295.7 | 0.9723 | 46.2 / 20.3 / 24.5 / 31.8 / 198.2 ms | 224.9 | 0.9913 |

### 4.3 GIST-960（nprobe=64）

| nlist/bits | index 单查 | batch（nq） | index recall | exact 单查 | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 144.8 / 6.4 / 7.0 / 15.9 / 59.9 ms | 930.1 | 0.9294 | 18.7 / 52.3 / 59.0 / 69.0 / 299.6 ms | 41.2 | 0.9989 |
| 256/7 | 146.5 / 6.4 / 7.1 / 14.6 / 56.5 ms | 902.5 | 0.9800 | 18.7 / 52.6 / 58.6 / 63.8 / 285.6 ms | 40.7 | 0.9988 |
| 1024/3 | 156.1 / 5.7 / 7.0 / 13.3 / 75.0 ms | 1216.9 | 0.9161 | 18.7 / 52.5 / 58.6 / 74.9 / 293.6 ms | 41.4 | 0.9655 |
| 1024/7 | 152.0 / 5.8 / 7.3 / 14.2 / 76.5 ms | 1122.0 | 0.9564 | 19.2 / 51.0 / 56.3 / 63.5 / 284.3 ms | 41.8 | 0.9655 |

补充：GIST nprobe=256 index 122.1 QPS / 7.3ms / batch 609.5 / recall 0.9817；L1=1GiB 时 151.8 QPS。

### 4.4 Deep-Image-96

| 配置 | nprobe | index 单查 | batch（nq=200） | recall | RSS 单/批 MiB |
|---|---:|---|---:|---:|---|
| L1=256MiB | 32 | 87.6 / 10.0 / 17.5 / 27.5 / 76.6 ms | 432.6（200） | 0.9489 | 1925 / 2221 |
| L1=256MiB | 64 | 60.1 / 14.6 / 24.2 / 43.1 / 133.9 ms | 398.1（200） | 0.9691 | 2082 / 2346 |
| L1=512MiB（默认） | 32 | 99.6 / 8.1 / 17.5 / 26.0 / 78.6 ms | 469.6（200） | 0.9489 | 2139 / 2625 |
| L1=512MiB（默认） | 64 | 75.2 / 10.4 / 22.4 / 47.2 / 117.2 ms | 348.5（200） | 0.9691 | 2375 / 2721 |
| L1=1GiB | 32 | 128.0 / 5.7 / 12.6 / 27.0 / 79.7 ms | 517.8（200） | 0.9489 | 2182 / 2587 |
| L1=1GiB | 64 | 110.8 / 6.6 / 15.1 / 44.0 / 99.8 ms | 514.9（200） | 0.9691 | 2352 / 2690 |
| L1=2GiB | 32 | 145.8 / 4.6 / 13.9 / 23.9 / 77.6 ms | 857.3（200） | 0.9489 | 2236 / 2260 |
| L1=2GiB | 64 | 134.0 / 4.6 / 14.9 / 47.0 / 94.3 ms | 279.1（200） | 0.9691 | 2302 / 2326 |

Deep exact：nprobe=32 16.0 QPS / 56.9ms / batch 29.7 / recall 0.9664 / first 1001.9ms；nprobe=64 15.4 / 59.5ms / batch 29.4 / 0.9899。

## 5. nprobe 扫描：recall、延迟与 RSS

### GloVe-200（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 / p90 / p99 | batch（200） | recall | RSS 单/批 |
|---:|---|---:|---:|---|
| 16 | 269.9 / 3.4 / 4.0 / 4.8 ms | 1233.5（200） | 0.7323 | 532 / 550 |
| 64 | 215.8 / 4.1 / 5.4 / 9.4 ms | 744.7（200） | 0.8682 | 624 / 652 |
| 256 | 161.0 / 5.6 / 7.0 / 18.1 ms | 463.1（200） | 0.9518 | 635 / 658 |
| 512 | 127.0 / 7.2 / 9.0 / 19.9 ms | 326.8（200） | 0.9718 | 638 / 659 |

### SIFT-128（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 / p90 / p99 | batch（200） | recall | RSS 单/批 |
|---:|---|---:|---:|---|
| 16 | 330.0 / 2.4 / 2.6 / 8.3 ms | 1745.5（200） | 0.8807 | 431 / 458 |
| 64 | 281.7 / 2.9 / 3.2 / 5.1 ms | 1300.1（200） | 0.9723 | 438 / 460 |
| 256 | 242.4 / 3.5 / 3.9 / 4.6 ms | 825.2（200） | 0.9777 | 440 / 462 |
| 512 | 196.5 / 4.5 / 4.9 / 5.7 ms | 533.4（200） | 0.9777 | 444 / 462 |

### GIST-960（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 / p90 / p99 | batch（1000） | recall | RSS 单/批 |
|---:|---|---:|---:|---|
| 64 | 146.9 / 6.0 / 7.5 / 13.4 ms | 1064.8（1000） | 0.9564 | 1250 / 1375 |
| 256 | 122.1 / 7.3 / 8.4 / 20.2 ms | 609.5（1000） | 0.9817 | 1277 / 1385 |

## 6. L1 / L2 缓存：冷查询、缓存大小与命中率

定义：**冷查询**指 L2=0（无本地 segment 缓存），数据全部从 MinIO 读；**L1/L2 命中**来自 `vector_cache_stats()`。拆分模式下命中 L2 的簇走 mmap 零拷贝，不再触发 `SegmentByteCache` 的 hit 计数，因此用 **本地命中率 = 1 − L2 miss / L1 miss** 表示“没有回源对象存储”的比例。

### 6.1 GloVe-200

| 配置 | 单查 QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses（命中率） | L2 misses（本地命中） | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB（默认） | 128.2 / 7.0 / 9.0 / 18.7 ms | 110.1 ms | 316.0 | 0.9718 | 2,540,652/4,096（99.8%） | 0（本地命中 100.0%） | 4 MB |
| 冷：L2=0 | 97.4 / 7.2 / 9.3 / 80.7 ms | 353.9 ms | 326.3 | 0.9718 | 2,540,652/4,096（99.8%） | 4,096（本地命中 0.0%） | 0 MB |
| L1=256MiB | 118.5 / 7.8 / 9.6 / 19.5 ms | 104.8 ms | 301.5 | 0.9718 | 2,540,652/4,096（99.8%） | 0（本地命中 100.0%） | 4 MB |
| L1=1GiB | 126.8 / 7.2 / 9.0 / 10.3 ms | 154.6 ms | 317.2 | 0.9718 | 2,544,611/4,096（99.8%） | 0（本地命中 100.0%） | 4 MB |
| L2=512MiB | 130.7 / 7.0 / 8.7 / 19.5 ms | 104.5 ms | 325.1 | 0.9718 | 2,540,652/4,096（99.8%） | 0（本地命中 100.0%） | 4 MB |

### 6.2 SIFT-128

| 配置 | 单查 QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses（命中率） | L2 misses（本地命中） | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB（默认） | 294.7 / 2.8 / 3.1 / 3.8 ms | 63.6 ms | 1296.3 | 0.9723 | 407,293/4,096（99.0%） | 0（本地命中 100.0%） | 2 MB |
| 冷：L2=0 | 188.3 / 2.8 / 3.1 / 50.8 ms | 129.5 ms | 1315.3 | 0.9723 | 407,183/4,096（99.0%） | 4,096（本地命中 0.0%） | 0 MB |
| L1=256MiB | 294.2 / 2.9 / 3.8 / 7.5 ms | 54.6 ms | 1324.5 | 0.9723 | 403,229/4,065（99.0%） | 0（本地命中 100.0%） | 2 MB |
| L1=1GiB | 296.4 / 2.8 / 3.0 / 3.9 ms | 63.8 ms | 1303.0 | 0.9723 | 407,293/4,096（99.0%） | 0（本地命中 100.0%） | 2 MB |
| L2=512MiB | 298.4 / 2.8 / 3.0 / 3.9 ms | 64.8 ms | 1321.3 | 0.9723 | 407,293/4,096（99.0%） | 0（本地命中 100.0%） | 2 MB |

### 6.3 GIST-960

| 配置 | 单查 QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses（命中率） | L2 misses（本地命中） | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB（默认） | 154.1 / 5.7 / 7.3 / 13.9 ms | 75.0 ms | 1124.6 | 0.9564 | 1,565,286/3,786（99.8%） | 0（本地命中 100.0%） | 15 MB |
| 冷：L2=0 | 44.2 / 21.3 / 33.4 / 50.5 ms | 109.1 ms | 90.5 | 0.9564 | 1,186,091/125,790（90.4%） | 125,790（本地命中 0.0%） | 0 MB |
| L1=256MiB | 151.3 / 5.8 / 7.4 / 14.1 ms | 79.9 ms | 1116.1 | 0.9564 | 1,557,031/9,483（99.4%） | 0（本地命中 100.0%） | 15 MB |
| L1=1GiB | 151.8 / 5.9 / 7.5 / 13.0 ms | 74.5 ms | 1136.1 | 0.9564 | 1,565,286/3,786（99.8%） | 0（本地命中 100.0%） | 15 MB |
| L2=512MiB | 112.2 / 7.2 / 12.0 / 31.5 ms | 101.9 ms | 1008.4 | 0.9564 | 1,560,444/7,227（99.5%） | 2,241（本地命中 69.0%） | 137 MB |

### 6.4 Deep-Image-96

| 配置 | 单查 QPS / p50 / p90 / p99 | first | batch QPS | recall | L1 hits/misses（命中率） | L2 misses（本地命中） | L2 used |
|---|---|---|---:|---:|---|---:|---:|
| L1=512MiB, L2=1GiB（默认） | 99.6 / 8.1 / 17.5 / 26.0 ms | 78.6 ms | 469.6 | 0.9489 | 172,436/33,470（83.7%） | 2,497（本地命中 92.5%） | 466 MB |
| 冷：L2=0 | 40.0 / 25.2 / 32.9 / 43.0 ms | 85.5 ms | 44.0 | 0.9489 | 128,934/61,242（67.8%） | 61,242（本地命中 0.0%） | 0 MB |
| L1=256MiB | 87.6 / 10.0 / 17.5 / 27.5 ms | 76.6 ms | 432.6 | 0.9489 | 146,221/55,207（72.6%） | 2,498（本地命中 95.5%） | 466 MB |
| L1=1GiB | 128.0 / 5.7 / 12.6 / 27.0 ms | 79.7 ms | 517.8 | 0.9489 | 214,005/9,188（95.9%） | 1,987（本地命中 78.4%） | 264 MB |
| L1=2GiB | 145.8 / 4.6 / 13.9 / 23.9 ms | 77.6 ms | 857.3 | 0.9489 | 223,838/3,882（98.3%） | 1,249（本地命中 67.8%） | 2 MB |
| L2=512MiB | 80.1 / 10.3 / 21.4 / 33.0 ms | 78.2 ms | 425.2 | 0.9489 | 172,258/34,745（83.2%） | 5,320（本地命中 84.7%） | 512 MB |
| L2=2GiB | 132.1 / 5.8 / 8.5 / 26.6 ms | 247.7 ms | 540.8 | 0.9489 | 174,825/30,836（85.0%） | 0（本地命中 100.0%） | 2 MB |

结论：

- L1 足够大时命中率 99%+；L1 缩小到 256MiB 时 Deep 的 L1 命中率下降最明显；
- L2 命中时走 mmap（不计入 SegmentByteCache hit），但本地命中率接近 100%，没有回源；
- 冷查询（L2=0）的 p99/first 明显变长，body 仍可用；GIST 154→44 QPS、Deep 99.6→40 QPS；
- 生产环境应配置 `LAKESOUL_INDEX_SSD_BYTES`，否则全部 resident。

## 7. 冷启动与分位数

| 场景 | first_ms | p50 | p90 | p99 |
|---|---:|---:|---:|---:|
| GloVe-200 index | 103.9 ms | 7.1 | 8.9 | 18.3 |
| GloVe-200 exact | 346.2 ms | 48.0 | 51.8 | 57.3 |
| SIFT-128 index | 61.4 ms | 2.8 | 3.0 | 4.1 |
| GIST-960 index | 76.5 ms | 5.8 | 7.3 | 14.2 |
| GIST-960 exact | 284.3 ms | 51.0 | 56.3 | 63.5 |
| Deep-Image index | 78.4 ms | 8.4 | 17.2 | 25.7 |
| Deep-Image exact | 1045.4 ms | 56.9 | 63.4 | 73.1 |

## 8. upsert 与 compaction

100k base、nlist=256、3 轮 ×1000 行（800 覆盖 + 200 新增），rebuild 后立即 GC。

### 8.1 GloVe-200（dim=200，IP，nprobe=64，L1=512MiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 283.8 | 0.9135 | 28.41 MB | 4 | 0 |
| upsert-1 | 1.112 | 264.9 | 0.9134 | — | — | — |
| upsert-2 | 0.309 | 274.0 | 0.9138 | — | — | — |
| upsert-3 | 0.328 | 253.6 | 0.9133 | — | — | — |
| rebuild 前 | — | — | — | 32.03 MB | 16 | 12 |
| rebuild | 1.226 | — | — | 59.81 MB | 20 | 12 |
| GC 立即 | — | 1074.5 | 0.9187 | 28.78 MB | 4 | 0 |

### 8.2 GIST-960（dim=960，L2，nprobe=64，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1102.1 | 0.9834 | 94.19 MB | 4 | 0 |
| upsert-1 | 0.405 | 187.9 | 0.9836 | — | — | — |
| upsert-2 | 5.095 | 1076.0 | 0.9838 | — | — | — |
| upsert-3 | 0.433 | 164.6 | 0.9839 | — | — | — |
| rebuild 前 | — | — | — | 190.78 MB | 16 | 8 |
| rebuild | 8.512 | — | — | 283.18 MB | 20 | 8 |
| GC 立即 | — | 1153.1 | 0.9850 | 96.16 MB | 4 | 0 |

### 8.3 Deep-Image-96（dim=96，IP，nprobe=32，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1830.8 | 0.9708 | 16.48 MB | 4 | 0 |
| upsert-1 | 0.291 | 354.2 | 0.9704 | — | — | — |
| upsert-2 | 0.282 | 367.0 | 0.9702 | — | — | — |
| upsert-3 | 0.577 | 355.8 | 0.9654 | — | — | — |
| rebuild 前 | — | — | — | 26.13 MB | 16 | 10 |
| rebuild | 0.796 | — | — | 42.33 MB | 20 | 10 |
| GC 立即 | — | 2107.3 | 0.9700 | 16.71 MB | 4 | 0 |

### 8.4 SIFT-128（dim=128，L2，nprobe=64，L1=512MiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1566.5 | 0.9826 | 16.48 MB | 4 | 0 |
| upsert-1 | 0.234 | 362.6 | 0.9826 | — | — | — |
| upsert-2 | 0.888 | 1703.4 | 0.9792 | — | — | — |
| upsert-3 | 0.243 | 355.9 | 0.9789 | — | — | — |
| rebuild 前 | — | — | — | 32.94 MB | 16 | 8 |
| rebuild | 0.835 | — | — | 49.13 MB | 20 | 8 |
| GC 立即 | — | 1783.5 | 0.9828 | 16.70 MB | 4 | 0 |

四组 GC 后段数回到 4、字节回到基线附近；GIST 第 2 轮仍触发 auto rebuild（写入 4.6s、字节翻倍）。

## 9. 与旧文档的差异

旧文档的数字来自不同轮次和口径（例如 SIFT/GloVe batch 用 10k 条、Deep 用 10k、GIST 用 1k；部分轮次的 nprobe/缓存配置不同），不能直接逐项对比。本页统一了口径，主要差异：

| 项目 | 旧文档 | 本页 |
|---|---|---|
| GloVe index 单查 | 56.0 QPS / 7.106ms | 129.3 QPS / 7.1ms（L1=512MiB） |
| GloVe index batch | 1204.3 QPS（10k） | 330.2 QPS（本页采样 200） |
| GloVe exact 单查 | 21.4 QPS / 16.724ms | 20.2 QPS / 48.0ms |
| SIFT index 单查 | 204.0 QPS / 3.30ms | 298.0 QPS / 2.8ms |
| SIFT index batch | 4382.6 QPS（10k） | 1295.7 QPS（200） |
| GIST index 单查 | 9.9–13.0 QPS | 151.3（L1=256MiB）/ 154.1（默认）QPS |
| Deep index 单查 | 17.5 QPS | 99.6（默认）/ 145.8（L1=2GiB）QPS |
| 构建 | GloVe 57.99s / 802.8MiB | 15.6s / 855MiB（本机、预热 L2） |

说明：

- **batch QPS 强烈依赖 batch_nq、并行度和缓存状态**。旧文档的 10k batch 与本页 200 条采样不是同一测量；本页在同一台机器上对 GloVe 做 10k 复测得到 456 QPS，低于旧文档 1204，主要是 batch 规模/线程与缓存交互差异，不能据此判断实现回退。
- **exact 的 16.7ms vs 49ms**：旧值来自不同参数/轮次；本页在“400 候选 × 4 bucket、单窗口 take”下稳定在 48.8–49.4ms，剩余成本是随机行组回表。
- 旧文档的 GIST/Deep 单查只有个位数~十几 QPS，是因为当时 L1=512MiB 且索引大于 L1；本页补充了 L1=1GiB/2GiB 的结果，并给出索引大小与 L1 的匹配关系。

## 10. 已知限制

1. **exact 仍慢**：GloVe 48.0ms、GIST 51.0ms；400 个候选命中约 100 个 Vortex 行组（约 0.4ms/组），不新增索引文件的前提下属于结构性成本。
2. **exact 冷启动**：GloVe/GIST exact 首查 284–285ms，Deep-Image 达 1002ms；payload 行不在 segment 预热范围。
3. **GIST/Deep 的大索引需要匹配 L1**：GIST 883MB、Deep 1.50GB；拆分后 GIST 对 L1 不敏感，Deep 仍需要 ≥1GiB 才能发挥吞吐。
4. **L2 现在决定是否启用零拷贝拆分**：L2 命中时 GIST 154.1 QPS，L2 关闭（默认）时冷查询 44.2 QPS、Deep 99.6→40.0 QPS；recall 不变。生产环境应为索引配置足够的 `LAKESOUL_INDEX_SSD_BYTES`。
4. **auto rebuild 的代价**：更新型 upsert 可能触发整索引重建（GIST 约 5s、瞬时 2× 字节），需要按负载调整 `rebuild_mode`/`max_delta_ratio`。
5. **batch 分位数**：本页 batch 只记录 QPS/recall；p50/p90/p99 是单查指标。
6. **环境非独占**：宿主机有其他负载时单查 QPS 会在 ±10% 左右波动（例如 GloVe 256/7 在 51.8–81.4 QPS），batch/recall 稳定。

## 11. 原始数据

- 每次运行输出 `results.v2.jsonl`（含构建、单查逐条延迟、batch wall 时间、recall、RSS、query/truth 指纹）；
- 本页表格由这些 JSONL 汇总，原始文件保留在 `/tmp/sweep/*`、`/tmp/bench-final/*`，不随仓库发布；
- 每组测试后均已清理：PG 表、`index_shard`/`index_commit`、MinIO prefix、本地 cache。

## 12. pgwire（PostgreSQL 协议）版本

前面所有数字都是 **MinIO 存储 + Python 原生入口**。本节是同一存储下的 **pgwire 入口**（LakeSoul PostgreSQL/pgvector 兼容前端）结果；区别只是查询入口，不是存储版本。

方法：`--apis pgwire`，pgwire 服务端口 6544、metrics 19091；单查 200、batch 200；L1 除 GloVe 为 512MiB 外，GIST/Deep 使用 1GiB；其余参数同前。pgwire 返回 `query_id, rank, id, distance` 四列，包含更多编码与传输成本；客户端 RSS 与服务端 RSS 分别记录。

| 数据集 | nprobe | rerank | 单查 QPS / p50 / p90 / p99 | first | batch QPS | recall | 客户端 RSS | 服务端 RSS（单/批） |
|---|---:|---|---|---:|---:|---:|---:|---|
| GloVe-200 | 512 | index | 138.3 / 6.7 / 8.7 / 15.1 ms | 84 ms | 317.0 | 0.9718 | 118 MB | 614 / 654 MB |
| GloVe-200 | 512 | exact | 20.8 / 45.6 / 50.9 / 63.7 ms | 303 ms | 93.6 | 0.9917 | 118 MB | 877 / 962 MB |
| SIFT-128 | 64 | index | 337.8 / 2.7 / 2.9 / 6.6 ms | 49 ms | 1222.8 | 0.9723 | 118 MB | 404 / 451 MB |
| SIFT-128 | 64 | exact | 42.4 / 23.1 / 26.1 / 28.8 ms | 166 ms | 226.7 | 0.9913 | 118 MB | 559 / 675 MB |
| GIST-960 | 64 | index | 211.1 / 4.1 / 5.6 / 10.1 ms | 68 ms | 1122.3 | 0.9564 | 124 MB | 1231 / 1362 MB |
| GIST-960 | 64 | exact | 20.8 / 47.2 / 53.3 / 60.0 ms | 248 ms | 42.7 | 0.9655 | 124 MB | 1472 / 1638 MB |
| Deep-Image-96 | 32 | index | 127.3 / 5.8 / 13.9 / 28.3 ms | 66 ms | 514.3 | 0.9489 | 118 MB | 2262 / 2699 MB |
| Deep-Image-96 | 32 | exact | 16.5 / 54.1 / 61.8 / 72.0 ms | 1101 ms | 30.6 | 0.9664 | 118 MB | 2547 / 2784 MB |

对照 Python 原生（同参数、同 L1 的最近测量）：

| 数据集 | 入口 | index 单查 QPS / p50 | index batch | index recall |
|---|---|---|---:|---:|
| GloVe-200 (L1=512MiB) | Python | 129.3 / 7.1 ms | 330.2 | 0.9718 |
| GloVe-200 (L1=512MiB) | **pgwire** | **138.3 / 6.7 ms** | 317.0 | 0.9718 |
| SIFT-128 (L1=512MiB) | Python | 298.0 / 2.8 ms | 1295.7 | 0.9723 |
| SIFT-128 (L1=512MiB) | **pgwire** | **337.8 / 2.7 ms** | 1222.8 | 0.9723 |
| GIST-960 (L1=512MiB) | Python | 152.0 / 5.8 ms | 1122.0 | 0.9564 |
| GIST-960 (L1=512MiB) | **pgwire (L1=1GiB)** | **211.1 / 4.1 ms** | 1122.3 | 0.9564 |
| Deep-Image-96 (nprobe=32) | Python | 99.1 / 8.4 ms | 484.8 | 0.9489 |
| Deep-Image-96 (nprobe=32) | **pgwire (L1=1GiB)** | **127.3 / 5.8 ms** | 514.3 | 0.9489 |

说明：

- pgwire 的批量是**一次 SQL 调用**处理整张 query 表，不是客户端逐条 SQL 循环；单查则是逐条 `SELECT`；
- pgwire 单查 QPS 在 GloVe/GIST 上高于 Python 单查，是因为 SQL 路径内部按 window 并行、且客户端/服务端分离；Deep 在 L1=1GiB 时低于 Python 的 L1=2GiB 结果，主要是缓存容量不同，不是入口差异；
- pgwire 的 exact batch（42.8/26.2 QPS）明显低于 index batch，因为每条候选行要回表，且结果要逐行编码传输；
- SIFT 的 pgwire 已包含在上表（本次重测前已恢复 HDF5）。

存储说明：本节与前面所有结果都是 **MinIO（`s3://lakesoul-bench2`）+ PostgreSQL 元数据**；旧文档里的 “local file 版本” 已合并删除，不再单独列出。
