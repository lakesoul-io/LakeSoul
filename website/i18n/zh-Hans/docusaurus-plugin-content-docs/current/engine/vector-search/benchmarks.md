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

> **缓存口径**：本页的两级缓存指**向量检索的两级缓存**——L1=`LAKESOUL_VECTOR_MEMORY_BYTES`（进程内存）、L2=`LAKESOUL_INDEX_SSD_BYTES`（本地 SSD 索引段缓存）。LakeSoul 通用 DiskCache（`LAKESOUL_CACHE_*`，数据页 / PK key index / decoded block）是 LakeSoul 自身的缓存，不属于向量两级缓存，也不参与这里的 L1/L2 命中统计。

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

2026-12-09 重测；L1=512MiB、L2=1GiB：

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
| Deep-Image-96 | 256 | 3 | 78.5 | 1170 | 892.1 | 8 |
| Deep-Image-96 | 256 | 7 | 96.2 | 1194 | 1501.8 | 8 |
| Deep-Image-96 | 1024 | 3 | 78.6 | 1262 | 892.1 | 8 |
| Deep-Image-96 | 1024 | 7 | 87.9 | 1242 | 1501.8 | 8 |

- 构建时间主要由维度决定：SIFT 4.4–7.6s、GloVe 10.4–15.1s、GIST 40.9–62.5s、Deep 78.5–96.2s；
- 索引固定 8 个对象（4 bucket × pack + selector）；v2 段索引比旧 v1 格式小约 1–3%；
- nlist 256→1024 索引只增加 3–6%，构建时间增加约 20–40%。

### 3.1 total_bits = 1..9 完整曲线（四数据集）

统一配置：nlist=1024、L1=512MiB、L2=1GiB；GloVe nprobe=512/batch 200，SIFT nprobe=64/batch 200，GIST nprobe=64/batch 1000，Deep nprobe=32/batch 200。单次运行，QPS 波动约 ±10%。

**GloVe-200**

| total_bits | ex_bits | 索引 MiB | 单查 QPS / p50 / p90 / p99 | batch QPS | recall@100 |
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

| total_bits | ex_bits | 索引 MiB | 单查 QPS / p50 / p90 / p99 | batch QPS | recall@100 |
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

| total_bits | ex_bits | 索引 MiB | 单查 QPS / p50 / p90 / p99 | batch QPS | recall@100 |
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

| total_bits | ex_bits | 索引 MiB | 单查 QPS / p50 / p90 / p99 | batch QPS | recall@100 |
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

要点：

- recall 均随 total_bits 单调上升：GloVe 0.4555→0.9747、SIFT 0.6138→0.9736、GIST 0.7459→0.9563、Deep 0.5167→0.9511；
- 索引大小按位宽近似线性增长；Deep 9 bit 索引 1.81GB，超过 L2=1GiB，部分簇回退 resident，p99 明显变大；
- 1-bit（total_bits=1）在四个数据集上都是最快（GIST 166 QPS、SIFT 326、Deep 171、GloVe 178），但 recall 最低；生产推荐 3 或 7 bit。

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

**nlist × bits（nprobe=32）**

| nlist/bits | index 单查 | batch（nq=200） | index recall | exact 单查 | exact batch | exact recall |
|---|---|---|---|---|---|---|
| 256/3 | 156.4 / 5.8 / 8.3 / 13.5 / 62.2 ms | 520.0 | 0.8510 | 16.0 / 56.1 / 62.9 / 95.6 / 1082.9 ms | 29.8 | 0.9664 |
| 256/7 | 98.9 / 8.6 / 15.7 / 25.9 / 78.1 ms | 464.2 | 0.9489 | 16.2 / 56.3 / 62.7 / 66.5 / 1028.1 ms | 29.8 | 0.9664 |
| 1024/3 | 157.9 / 5.7 / 7.8 / 13.7 / 60.5 ms | 534.7 | 0.8510 | 16.9 / 54.5 / 61.3 / 65.3 / 1007.1 ms | 29.7 | 0.9664 |
| 1024/7 | 99.1 / 8.4 / 17.2 / 25.7 / 78.4 ms | 484.8 | 0.9489 | 16.0 / 56.9 / 63.4 / 73.1 / 1045.4 ms | 29.7 | 0.9664 |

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

### Deep-Image-96（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 / p90 / p99 | batch（200） | recall |
|---:|---|---:|---:|
| 16 | 127.6 / 6.9 / 11.1 / 16.5 ms | 467.2（200） | 0.9100 |
| 32 | 95.3 / 8.7 / 17.7 / 31.1 ms | 468.7（200） | 0.9489 |
| 64 | 76.5 / 10.5 / 23.7 / 44.6 ms | 468.7（200） | 0.9691 |
| 128 | 52.4 / 16.3 / 32.9 / 76.1 ms | 413.9（200） | 0.9740 |

## 6. L1 / L2 缓存：冷查询、缓存大小与命中率

定义：**冷查询**指 L2=0（向量 L2 索引段缓存关闭），数据全部从 MinIO 读；**L1/L2 命中**来自 `vector_cache_stats()`。拆分模式下命中 L2 的簇走 mmap 零拷贝，不再触发 `SegmentByteCache` 的 hit 计数，因此用 **本地命中率 = 1 − L2 miss / L1 miss** 表示“没有回源对象存储”的比例。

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

`rebuild` 列是 `rebuild_vector_index` 的同步墙钟时间（写入新 segment + 提交 catalog），不含随后的 GC（`gc_s` 约 0.5s）；SIFT 的 0.835s 与首次构建 0.827s 同量级，符合 100k 小数据集的规模。

### 8.1 GloVe-200（dim=200，IP，nprobe=64，L1=512MiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 283.8 | 0.9135 | 28.41 MB | 4 | 0 |
| upsert-1 | 1.112 | 264.9 | 0.9134 | 29.63 MB | 8 | 4 |
| upsert-2 | 0.309 | 274.0 | 0.9138 | 30.83 MB | 12 | 8 |
| upsert-3 | 0.328 | 253.6 | 0.9133 | 32.03 MB | 16 | 12 |
| rebuild 前 | — | — | — | 32.03 MB | 16 | 12 |
| rebuild | 1.226 | — | — | 59.81 MB | 20 | 12 |
| GC 立即 | — | 1074.5 | 0.9187 | 28.78 MB | 4 | 0 |

### 8.2 GIST-960（dim=960，L2，nprobe=64，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1102.1 | 0.9834 | 94.19 MB | 4 | 0 |
| upsert-1 | 0.405 | 187.9 | 0.9836 | 96.78 MB | 8 | 4 |
| upsert-2 | 5.095 | 1076.0 | 0.9838 | 188.64 MB | 12 | 4 |
| upsert-3 | 0.433 | 164.6 | 0.9839 | 190.78 MB | 16 | 8 |
| rebuild 前 | — | — | — | 190.78 MB | 16 | 8 |
| rebuild | 8.512 | — | — | 283.18 MB | 20 | 8 |
| GC 立即 | — | 1153.1 | 0.9850 | 96.16 MB | 4 | 0 |

### 8.3 Deep-Image-96（dim=96，IP，nprobe=32，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1830.8 | 0.9708 | 16.48 MB | 4 | 0 |
| upsert-1 | 0.291 | 354.2 | 0.9704 | 17.12 MB | 8 | 4 |
| upsert-2 | 0.282 | 367.0 | 0.9702 | 17.75 MB | 12 | 8 |
| upsert-3 | 0.577 | 355.8 | 0.9654 | 26.13 MB | 16 | 10 |
| rebuild 前 | — | — | — | 26.13 MB | 16 | 10 |
| rebuild | 0.796 | — | — | 42.33 MB | 20 | 10 |
| GC 立即 | — | 2107.3 | 0.9700 | 16.71 MB | 4 | 0 |

### 8.4 SIFT-128（dim=128，L2，nprobe=64，L1=512MiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---|---:|---:|
| baseline | — | 1566.5 | 0.9826 | 16.48 MB | 4 | 0 |
| upsert-1 | 0.234 | 362.6 | 0.9826 | 16.65 MB | 8 | 4 |
| upsert-2 | 0.888 | 1703.4 | 0.9792 | 32.76 MB | 12 | 4 |
| upsert-3 | 0.243 | 355.9 | 0.9789 | 32.94 MB | 16 | 8 |
| rebuild 前 | — | — | — | 32.94 MB | 16 | 8 |
| rebuild | 0.835 | — | — | 49.13 MB | 20 | 8 |
| GC 立即 | — | 1783.5 | 0.9828 | 16.70 MB | 4 | 0 |

四组 GC 后段数回到 4、字节回到基线附近；GIST 第 2 轮仍触发 auto rebuild（写入 4.6s、字节翻倍）。

## 9. 已知限制

1. **exact 仍慢**：GloVe 48.0ms、GIST 51.0ms；400 个候选命中约 100 个 Vortex 行组（约 0.4ms/组），不新增索引文件的前提下属于结构性成本。
2. **exact 冷启动**：GloVe/GIST exact 首查 284–285ms，Deep-Image 达 1002ms；payload 行不在 segment 预热范围。
3. **GIST/Deep 的大索引需要匹配 L1**：GIST 883MB、Deep 1.50GB；拆分后 GIST 对 L1 不敏感，Deep 仍需要 ≥1GiB 才能发挥吞吐。
4. **L2 现在决定是否启用零拷贝拆分**：L2 命中时 GIST 154.1 QPS，L2 关闭（默认）时冷查询 44.2 QPS、Deep 99.6→40.0 QPS；recall 不变。生产环境应为索引配置足够的 `LAKESOUL_INDEX_SSD_BYTES`。
4. **auto rebuild 的代价**：更新型 upsert 可能触发整索引重建（GIST 约 5s、瞬时 2× 字节），需要按负载调整 `rebuild_mode`/`max_delta_ratio`。
5. **batch 分位数**：本页 batch 只记录 QPS/recall；p50/p90/p99 是单查指标。
6. **环境非独占**：宿主机有其他负载时单查 QPS 会在 ±10% 左右波动（例如 GloVe 256/7 在 51.8–81.4 QPS），batch/recall 稳定。

## 10. 原始数据

- 每次运行输出 `results.v2.jsonl`（含构建、单查逐条延迟、batch wall 时间、recall、RSS、query/truth 指纹）；
- 本页表格由这些 JSONL 汇总，原始文件保留在 `/tmp/sweep/*`、`/tmp/bench-final/*`，不随仓库发布；
- 每组测试后均已清理：PG 表、`index_shard`/`index_commit`、MinIO prefix、本地 cache。

## 11. pgwire（PostgreSQL 协议）版本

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

存储说明：本节与前面所有结果都是 **MinIO（`s3://lakesoul-bench2`）+ PostgreSQL 元数据**。

## Cluster 局部维护（原型）

索引把 centroid 目录写入 content-addressed selector 对象
（`_selectors/<sha256>.bin`），由索引 header 引用；旧版本写出的 header 回退到固定
`selector_v1.bin`，因此升级不重写已有索引，也不修改湖仓原生元数据。

segment 级 split 原型把一个簇的原始行按两个新 centroid 重编码
（`build_cluster_segments`），替换旧 cluster id，并复用现有的 generation/version
事务发布（`commit_vector_cluster_layout_replacement`）。与同一份数据的生产 k-means
构建对比（20 条 query，top-10，nprobe=32）：

| 数据集 | n | 维度 | nlist | hot rows | 索引构建 | split 规划+重编码 | split 写字节 | 写放大 | baseline recall | split recall | baseline p99 | split p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| SIFT | 100k | 128 | 256 | 1739 | 0.184 s | 11.4 ms | 175 KB | 1.72% | 0.9650 | 0.9650 | 226.6 us | 213.7 us |
| SIFT | 1M | 128 | 1024 | 8014 | 3.197 s | 95.8 ms | 802 KB | 0.80% | 0.9500 | 0.9500 | 690.8 us | 693.1 us |
| GIST | 100k | 960 | 256 | 1662 | 1.885 s | 0.353 s | 1.48 MB | 1.65% | 0.9700 | 0.9650 | 796.5 us | 733.9 us |

说明：

- split 原型在进程内、segment 层评估，尚未由 maintenance worker 调度，因此这些不是对象存储端到端查询数字；
- 三次实测 recall 都在 0.5pt 预算内（SIFT 完全一致，GIST 恰好 0.5pt）；
- 不涉及任何原生表、事务、merge-on-read、CDC 或 snapshot 代码：只改向量 segment、向量 header 和向量专属 catalog 字段。

### maintenance worker 控制项（原型）

向量维护 worker 可以在正常维护队列中执行 cluster 局部 split 与 repack：

| 配置 | 含义 |
| --- | --- |
| `LAKESOUL_VECTOR_CLUSTER_REWRITE=1` | 让 consolidation claim 走 cluster 局部维护路径，而不是 run 合并 |
| `LAKESOUL_VECTOR_CLUSTER_SPLIT=1` | 配合上一项，拆分 shard 中 live 行最多的簇 |
| `LAKESOUL_VECTOR_SPLIT_MAX_RATIO=<r>` | 仅当最大簇行数 ≥ r × shard 平均值时才 split（0 = 显式触发即拆分） |
| `LAKESOUL_VECTOR_CLUSTER_REPACK=1` | 把 shard 当前全部 segment 用相同 cluster id 重新打包成一个 pack 对象 |
| `LAKESOUL_VECTOR_CLUSTER_MERGE=1` | 合并 shard 中最近 centroid 的小簇对 |
| `LAKESOUL_VECTOR_MERGE_MAX_RATIO=<r>` | 两个簇都小于 r × shard 平均行数时才 merge |
| `LAKESOUL_VECTOR_CLUSTER_REASSIGN=1` | 拆分 hot cluster，并把边界行重分配到最近邻居，保持 cluster 数不变 |

**自动维护（balanced 表）。** 设置 `vector_maintenance_mode = balanced` 后，worker 不再依赖手工开关：

- 当某个 shard 的 hot cluster 超过平均行数 `2x` 时自动 rebalance：一次原子发布内
  拆分 hot cluster、合并两个最小 cluster，`nlist` 保持不变。若没有低于 `0.5x`
  平均的小簇，只要合并后不超过 `2x` 平均，仍合并两个最小簇，因此 `max/avg`
  每轮严格下降；
- 当一代索引的 `version` 超过 `LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS`（默认 `8`）
  时自动 repack，随后 GC 回收旧 generation；每 shard 的额外 segment 对象数与
  数据规模无关，天然有界；
- 所有发布统一写 canonical `covered_files` 并置 availability，worker 维护索引
  与 rebuild 索引走同一 native batch 查询路径（实测 30k SIFT p99 维护 32.5 ms
  vs rebuild 39.5 ms；100k 66.9 vs 74.7；1M 127.3 vs 200.0，recall 一致）。

每次执行都先写 staging，再通过既有 generation/version catalog 事务发布，并让查询侧 snapshot 失效；source proof 会复制，因此后续派生维护还能继续发布。实现不修改原生湖仓数据、事务、merge-on-read、CDC 或 snapshot 代码，只动向量 segment、向量 header 与向量 catalog 元数据。

当前限制：merge 与边界 reassign 已在库/segment 层验证，但尚未由 worker 调度；repack 后的旧对象在实测窗口内尚未被 vector GC 回收，split 较多的 shard 在 GC/repack 收敛工作完成前对象数仍会增长。

**四数据集 upsert + compaction。** 在 SIFT/GLOVE/DEEP/GIST（100k、4 bucket）上重复 upsert 时，
开启 shard 级 `shard_max_delta_ratio` 触发（默认 0.1，稠密漂移可用 0.02）后 recall 保持稳定：
GLOVE/GIST/DEEP 与 baseline 相差约 0.3pt 以内，SIFT 为 0.9813–0.9841（baseline 0.9842），
drift rebuild 使用 shard 的 active 文件集。自动重建会产生 generation bump，最终显式 rebuild + GC
收敛为 4 个 packed segment，recall 不变。
