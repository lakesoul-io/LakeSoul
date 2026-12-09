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
| GloVe-200 | nlist=1024, bits=7, nprobe=512 | 122.6 QPS | 7.2 ms | 319.6 QPS（200） | 0.9718 | 19.8 QPS / 48.5 ms | 0.9917 |
| SIFT-128 | nlist=1024, bits=7, nprobe=64 | 288.5 QPS | 2.8 ms | 1,278 QPS（200） | 0.9723 | 46.4 QPS / 20.0 ms | 0.9913 |
| GIST-960 | nlist=1024, bits=7, nprobe=64，L1=1GiB | 133.8 QPS | 6.2 ms | 898.9 QPS（1k） | 0.9564 | 17.8 QPS / 54.3 ms | 0.9655 |
| Deep-Image-96 | nlist=1024, bits=7, nprobe=32，L1=2GiB | 122.9 QPS | 5.2 ms | 614.7 QPS（200） | 0.9489 | 14.2 QPS / 66.3 ms | 0.9664 |

主要结论：

- **L1 是按 cluster 缓存的，但随机 query 流的热集接近整个索引**：单查实际只需要 `nprobe × 每簇解码大小 × bucket`（GIST 约 55MB、Deep 约 48MB），单看一条查询 512MiB 足够；但 200 条随机 query 会覆盖几乎全部 cluster，L1 装不下整个索引时命中率下降，miss 回 L2/SSD。GIST（887MiB）从 79.5→133.8 QPS、Deep（1.54GiB）从 48.6→122.9 QPS 是把 L1 提到 1GiB/2GiB 后；如果 query 集中（重复/相似查询）或 nprobe 很小，512MiB 也可能足够。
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

2026-12-09 重测（release，`-C target-cpu=native`，MinIO + PostgreSQL）：

| 数据集 | nlist | bits | 构建 s | 构建 RSS MiB | 索引 MiB | 索引对象数 |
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

观察：

- 构建时间主要由维度决定：SIFT 4–7s、GloVe 10–16s、GIST 42–62s、Deep 85–91s；
- nlist 256→1024 对索引大小影响只有 +5–8%，但构建时间增加约 20–40%；
- 索引固定为 8 个对象（4 bucket × pack + selector）。

### 3.1 total_bits = 1..9 完整曲线（GloVe-200）

配置：nlist=1024、nprobe=512、L1=512MiB、L2=1GiB、batch 200；单次运行，QPS 波动约 ±10%。

| total_bits | ex_bits | 索引 MB | 单查 QPS / p50 | batch QPS | recall@100 | 估计器路径 |
|---:|---:|---:|---:|---:|---:|---|
| 1 | 0 | 102.2 | 176.3 / 4.9 ms | 525.1 | 0.4555 | 专用 binary（ex0） |
| 2 | 1 | 138.3 | 140.9 / 6.5 ms | 341.3 | 0.6998 | 1-bit 掩码 kernel |
| 3 | 2 | 174.5 | 133.2 / 6.8 ms | 336.3 | 0.8372 | 专用 ex2（C++ 布局） |
| 4 | 3 | 210.6 | 123.1 / 7.5 ms | 307.3 | 0.9012 | 通用 3-bit（VBMI） |
| 5 | 4 | 246.7 | 124.1 / 7.2 ms | 324.8 | 0.9453 | 4-bit nibble kernel |
| 6 | 5 | 282.8 | 117.3 / 7.6 ms | 260.3 | 0.9644 | 通用 5-bit（VBMI） |
| 7 | 6 | 318.9 | 121.7 / 7.3 ms | 303.7 | 0.9718 | 专用 ex6（C++ 布局） |
| 8 | 7 | 355.0 | 110.7 / 7.9 ms | 272.4 | 0.9740 | 通用 7-bit（VBMI） |
| 9 | 8 | 391.2 | 111.0 / 7.8 ms | 311.4 | 0.9747 | 8-bit 字节 kernel |

要点：

- recall 随 total_bits 单调上升：0.4555 → 0.6998 → 0.8372 → 0.9012 → 0.9453 → 0.9644 → 0.9718 → 0.9740 → 0.9747；
- 索引约 +36MB/bit（GloVe 1.18M × 200 维）；
- 1 bit 单查 176 QPS，7–9 bit 在 111–122 QPS 附近；
- 生产推荐仍是 1/3/7（专用 C++ 兼容格式）；4/5/6/8/9 已可用，适合做“空间-召回”实验。

### 3.2 core/ex 拆分（实验特性，按需加载）

**Unix 默认开启**（`LAKESOUL_VECTOR_EX_SPLIT=0` 可关闭）：单 segment 簇的所有文件都能从 L2 映射时，L1 只常驻 core（binary + ids + 标量），候选 ex 零拷贝切片；多 segment（base + delta）簇和文件不可用的簇回退 resident，正确性不依赖缓存。

GIST-960（nlist=1024，nprobe=64，L1=512MiB，L2=1GiB，batch 1000）：

| 模式 | single QPS / p50 | batch QPS | recall |
|---|---:|---:|---:|
| 关闭拆分（`EX_SPLIT=0`，ex 常驻） | 76.1 / 12.5ms | 377.0 | 0.9564 |
| v1 core/ex 拆分（**默认**） | 148.9 / 5.8ms | 1104.7 | 0.9564 |
| **v2 core/ex 拆分** | **152.3 / 5.8ms** | **1111.7** | **0.9564** |

Deep-Image-96（nlist=1024，nprobe=32，L1=512MiB，batch 200）：

| 配置 | single QPS / p50 | batch QPS | recall |
|---|---:|---:|---:|
| 关闭拆分（`EX_SPLIT=0`），L2=1GiB | 48.6 / 20.6ms | 65.6 | 0.9489 |
| v1 拆分（**默认**），L2=1GiB，L1=512MiB | **73.0 / 11.9ms** | **521.0** | 0.9489 |
| v2 拆分，L2=1GiB | 49.8 / 19.5ms | 79.1 | 0.9489 |
| **v2 拆分，L1=2GiB**（默认路径同容量） | 122.9 / 5.2ms（默认） | 614.7（默认） | 0.9489 |
| v2 冷路径，L2=1MiB | 27.8 / 35.9ms | 24.4 | 0.9489 |

所有配置 recall 与默认路径一致；拆分现在是 Unix 默认，关闭拆分需显式设 `LAKESOUL_VECTOR_EX_SPLIT=0`。

### 3.3 可选 v2 格式与冷路径（实验）

`LAKESOUL_VECTOR_SEGMENT_V2=1` 时新索引写成 v2 段（core 区在前、固定 stride ex、每向量 CRC、core CRC、固定 trailer）；旧 v1 索引仍走原路径。

- L2 命中：mmap 整段，候选 ex 零拷贝切片；
- 冷簇：core/trailer/CRC 合并为一次 `get_ranges`；候选 ex 按 pack 对象融合成一次 `get_ranges`（默认 8 簇一组）并逐条 CRC 校验；
- 读取失败/校验失败：重试一次后向查询返回具体原因（segment/cluster/position），不静默降级。

GIST-960（nlist=1024，nprobe=64，L1=512MiB，batch 1000）：

| 路径 | recall | single QPS / p50 | batch QPS |
|---|---:|---:|---:|
| 默认 | 0.9564 | 76.1 / 12.5ms | 377.0 |
| v2 拆分，L2=1GiB | 0.9564 | **152.3 / 5.8ms** | **1111.7** |
| v2 冷路径，L2=1MiB | 0.9564 | 25.2 / 37.3ms | 23.9 |

Deep-Image-96（nlist=1024，nprobe=32，L1=512MiB，batch 200）：v2 冷路径 recall 0.9489，single 27.8 QPS / 35.9ms；v2 拆分 L2=1GiB recall 0.9489，single 49.8 QPS / 19.5ms。

覆盖验证（v2 + split）：

| 数据集 / bits（路径） | recall |
|---|---:|
| GloVe-200 / bits=7，冷路径 L2=1MiB | 0.9718 |
| GIST-960 / bits=3，冷路径 L2=1MiB | 0.9161 |
| GIST-960 / bits=1，热路径 L2=1GiB | 0.7459 |
| GIST-960 / bits=5，热路径 L2=1GiB | 0.9507 |
| GIST-960 / bits=9，热路径 L2=1GiB | 0.9563 |

## 4. 查询：index vs exact，单查 vs batch

格式：**单查 QPS / p50 / p90 / p99 / first_ms；batch QPS（nq）；recall**。默认 L1=512MiB、L2=1GiB。

### 4.1 GloVe-200（nprobe=512，L1=512MiB）

| nlist/bits | index 单查 | batch（nq） | index recall | exact 单查 | exact batch（nq） | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 137.1 / 6.8 / 8.7 / 10.4 / 107.7 ms | 347.1（200） | 0.8336 | 20.6 / 47.1 / 51.0 / 63.0 / 306.6 ms | 92.6（200） | 0.9981 |
| 256/7 | 51.8 / 18.2 / 21.4 / 26.2 / 160.7 ms | 304.3（200） | 0.9746 | 17.6 / 55.1 / 60.8 / 67.4 / 311.2 ms | 90.8（200） | 0.9997 |
| 1024/3 | 130.4 / 7.0 / 8.3 / 10.4 / 143.5 ms | 331.0（200） | 0.8372 | 20.3 / 48.0 / 51.7 / 55.5 / 315.5 ms | 91.9（200） | 0.9908 |
| 1024/7 | 122.6 / 7.2 / 9.1 / 21.5 / 148.0 ms | 319.6（200） | 0.9718 | 19.8 / 48.5 / 54.9 / 67.8 / 331.5 ms | 90.4（200） | 0.9917 |

### 4.2 SIFT-128（nprobe=64，L1=512MiB）

| nlist/bits | index 单查 | batch（nq） | index recall | exact 单查 | exact batch（nq） | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 295.5 / 3.0 / 3.3 / 3.9 / 50.4 ms | 1245.8（200） | 0.8832 | 49.2 / 19.3 / 22.0 / 27.9 / 186.6 ms | 224.8（200） | 0.9999 |
| 256/7 | 279.6 / 3.2 / 3.5 / 4.3 / 55.3 ms | 1258.1（200） | 0.9747 | 46.6 / 20.5 / 23.9 / 26.6 / 196.4 ms | 229.3（200） | 0.9999 |
| 1024/3 | 296.8 / 2.8 / 3.0 / 15.9 / 64.0 ms | 1257.2（200） | 0.8884 | 46.5 / 20.4 / 23.6 / 25.8 / 221.1 ms | 226.6（200） | 0.9913 |
| 1024/7 | 288.5 / 2.8 / 3.0 / 13.1 / 69.4 ms | 1278.0（200） | 0.9723 | 46.4 / 20.0 / 23.7 / 27.9 / 242.1 ms | 223.9（200） | 0.9913 |

### 4.3 GIST-960（nprobe=64）

| nlist/bits | index 单查 | batch（nq=1000） | index recall | exact 单查 | exact batch | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 108.4 / 8.7 / 10.5 / 21.5 / 93.5 ms | 790.9（1000） | 0.9294 | 18.7 / 52.7 / 58.5 / 65.9 / 312.6 ms | 40.9（1000） | 0.9989 |
| 256/7 | 18.2 / 54.7 / 71.1 / 89.7 / 148.3 ms | 202.1（1000） | 0.9800 | 11.4 / 85.5 / 101.4 / 115.8 / 370.4 ms | 37.3（1000） | 0.9988 |
| 1024/3 | 150.5 / 5.8 / 7.5 / 15.9 / 83.0 ms | 1025.3（1000） | 0.9161 | 19.1 / 51.9 / 57.1 / 68.4 / 268.5 ms | 41.3（1000） | 0.9655 |
| 1024/7 | 79.5 / 11.7 / 16.8 / 22.1 / 98.2 ms | 388.0（1000） | 0.9564 | 17.8 / 54.3 / 61.4 / 66.8 / 293.2 ms | 39.3（1000） | 0.9655 |

补充：nprobe=256 时 index 23.6 QPS / p50 41.6ms、batch 298.3、recall 0.9817；L1=1GiB 时 index **133.8 QPS / 6.2ms**、batch 898.9、recall 0.9564。

### 4.4 Deep-Image-96

| L1 | nprobe | index 单查 | batch（nq=200） | recall | RSS 单/批 MiB |
|---:|---:|---|---:|---:|---:|
| 512MiB | 32 | 48.6 / 20.6 / 27.2 / 33.9 / 95.1 ms | 65.6（200） | 0.9489 | 1165 / 2152 |
| 512MiB | 64 | 26.2 / 38.6 / 51.0 / 63.3 / 121.1 ms | 51.4（200） | 0.9691 | 1192 / 2313 |
| 2GiB | 32 | 122.9 / 5.2 / 15.5 / 32.1 / 89.8 ms | 614.7（200） | 0.9489 | 1920 / 2098 |
| 2GiB | 64 | 109.9 / 5.7 / 16.0 / 63.4 / 116.8 ms | 482.5（200） | 0.9691 | 2005 / 2256 |

Deep-Image exact（1024/7，nprobe=32，L1=512MiB）：单查 14.2 QPS / 66.3ms、batch 21.8、recall 0.9664、first 1001.9ms。

## 5. nprobe 扫描：recall、延迟与 RSS

### GloVe-200（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 | batch（200） | recall | RSS 单/批 |
|---:|---|---:|---:|---:|
| 16 | 254.8 / 3.5 ms | 1216.2（200） | 0.7323 | 470 / 490 |
| 64 | 207.4 / 4.2 ms | 731.2（200） | 0.8682 | 559 / 587 |
| 256 | 152.7 / 5.7 ms | 434.3（200） | 0.9518 | 567 / 590 |
| 512 | 120.2 / 7.3 ms | 309.0（200） | 0.9718 | 563 / 588 |

### SIFT-128（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 | batch（200） | recall | RSS 单/批 |
|---:|---|---:|---:|---:|
| 16 | 302.9 / 2.6 ms | 1773.8（200） | 0.8807 | 377 / 403 |
| 64 | 287.4 / 2.9 ms | 1249.1（200） | 0.9723 | 388 / 414 |
| 256 | 235.4 / 3.6 ms | 788.8（200） | 0.9777 | 385 / 406 |
| 512 | 188.2 / 4.7 ms | 524.2（200） | 0.9777 | 392 / 409 |

### GIST-960（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 | batch（1000） | recall | RSS 单/批 |
|---:|---|---:|---:|---:|
| 64 | 78.2 / 12.0 ms | 369.4（1000） | 0.9564 | 1297 / 2092 |
| 256 | 23.6 / 41.6 ms | 298.3（1000） | 0.9817 | 1478 / 2279 |

## 6. L1 / L2 缓存配置

### 6.1 GloVe-200（nlist=1024，bits=7，nprobe=512）

| L1 | L2 | index 单查 | index recall | exact 单查 | exact recall | RSS（index / exact，单/批 MiB） |
|---:|---:|---|---:|---|---:|---|
| 256MiB | 0 | 7.0 / 139.7 ms | 0.9718 | 6.3 / 156.0 ms | 0.9917 | 715/846 · 913/1161 |
| 256MiB | 1GiB | 27.1 / 35.7 ms | 0.9718 | 14.0 / 69.9 ms | 0.9917 | 711/879 · 1189/1378 |
| 1GiB | 0 | 100.4 / 7.2 ms | 0.9718 | 19.5 / 48.0 ms | 0.9917 | 552/571 · 851/1017 |
| 1GiB | 1GiB | 121.5 / 7.5 ms | 0.9718 | 20.1 / 48.2 ms | 0.9917 | 552/574 · 866/1041 |

### 6.2 跨数据集的 L1 效果

| 数据集 | 索引大小 | 512MiB L1 | 更大 L1 | 提升 |
|---|---:|---|---|---|
| SIFT-128 | 159MB | 288.5 QPS / 2.8ms | 不做（已足够） | — |
| GloVe-200 | 319MB | 122.6 QPS / 7.2ms | 1GiB：121.5 QPS / 7.5ms | 基本持平 |
| GIST-960 | 887MB | 79.5 QPS / 11.7ms | 1GiB：**133.8 QPS / 6.2ms** | 1.7× |
| Deep-Image-96 | 1.54GB | 48.6 QPS / 20.6ms | 2GiB：**122.9 QPS / 5.2ms** | 2.5× |

### 6.3 缓存层级：L1 → L2 → MinIO（含命中实测）

读取顺序：ClusterCache(L1) → SegmentByteCache(L2) → 对象存储。build 阶段会把 `pack_*.seg` / `selector_v1.bin` 直接写进 L2，所以“先 build 再查”的首查即可命中。

实测计数（GIST，L1=512MiB，L2=1GiB，nprobe=64，200 条单查 + 1000 条 batch，`vector_cache_stats()`）：

| 指标 | 数值 |
|---|---:|
| L1 hits / misses | 1,119,195 / 127,594（命中率 89.8%） |
| L2 hits / misses | 127,594 / 0（100%） |
| L2 读出字节 | 34.97 GB |
| L1 resident / capacity | 447 MB / 461 MB |
| L2 used | 883 MB |

L2 开/关对照（本机 MinIO 与查询进程同机，OS page cache 很大）：

| 数据集 | 指标 | L2=1GiB | L2=0 |
|---|---|---:|---:|
| GloVe-200（L1=512MiB） | 热查询单查 QPS | 122.6 | 100.4 |
| GIST-960（L1=512MiB） | 热查询单查 QPS | 79.5 | 42.3 |
| GIST-960（L1=512MiB） | first | 98.2 ms | 110.3 ms |

## 7. 冷启动与分位数

| 场景 | first_ms | p50 | p90 | p99 |
|---|---:|---:|---:|---:|
| GloVe index（512MiB，L2=1GiB） | 148.0 | 7.2 | 9.1 | 21.5 |
| SIFT index（512MiB） | 69.4 | 2.8 | 3.0 | 13.1 |
| GIST index（512MiB） | 98.2 | 11.7 | 16.8 | 22.1 |
| GIST exact | 293.2 | 54.3 | 61.4 | 66.8 |
| GloVe exact | 331.5 | 48.5 | 54.9 | 67.8 |
| Deep-Image exact（512MiB） | 1001.9 | 66.3 | 72.7 | 78.8 |

冷启动主要来自 build 后的 OS page cache 与本地 L2 预热；换节点首次查询仍会回源 MinIO。

## 8. upsert 与 compaction

三组都是 100k base、nlist=256、3 轮 ×1000 行（800 覆盖 + 200 新增），rebuild 后立即 GC。

### 8.1 GloVe-200（dim=200，L2 真值，nprobe=64）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 993.0 | 0.9135 | 28.75 MB | 4 | 0 |
| upsert-1 | 0.288 | 275.2 | 0.9134 | — | — | — |
| upsert-2 | 0.316 | 278.3 | 0.9138 | — | — | — |
| upsert-3 | 0.332 | 267.8 | 0.9133 | — | — | — |
| 重建前 | — | — | — | 32.34 MB | 16 | 12 |
| rebuild | 1.279 | — | — | 60.46 MB | 20 | 12 |
| GC 立即 | — | 1070.6 | 0.9187 | 29.13 MB | 4 | 0 |

### 8.2 GIST-960（dim=960，L2，nprobe=64，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 997.8 | 0.9834 | 94.53 MB | 4 | 0 |
| upsert-1 | 0.401 | 182.3 | 0.9836 | — | — | — |
| upsert-2 | 4.748 | 1055.8 | 0.9807 | — | — | — |
| upsert-3 | 0.405 | 179.5 | 0.9811 | — | — | — |
| 重建前 | — | — | — | 191.57 MB | 16 | 8 |
| rebuild | 4.828 | — | — | 284.32 MB | 20 | 8 |
| GC 立即 | — | 1163.3 | 0.9850 | 96.51 MB | 4 | 0 |

> 第 2 轮写入 4.75s、字节翻倍是 auto rebuild 触发整索引重建（与旧文档一致）；可用 `rebuild_mode` / `max_delta_ratio` 控制。

### 8.3 Deep-Image-96（dim=96，IP，nprobe=32，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 1815.0 | 0.9708 | 16.83 MB | 4 | 0 |
| upsert-1 | 0.277 | 182.3 | 0.9704 | — | — | — |
| upsert-2 | 1.582 | 241.4 | 0.9702 | — | — | — |
| upsert-3 | 0.570 | 362.2 | 0.9656 | — | — | — |
| 重建前 | — | — | — | 26.62 MB | 16 | 10 |
| rebuild | 0.781 | — | — | 43.17 MB | 20 | 10 |
| GC 立即 | — | 1988.3 | 0.9700 | 17.06 MB | 4 | 0 |

三组均满足：upsert 后 recall 波动 &lt;1%，GC 后段数回到 4、字节回到基线附近。

## 9. 与旧文档的差异

旧文档的数字来自不同轮次和口径（例如 SIFT/GloVe batch 用 10k 条、Deep 用 10k、GIST 用 1k；部分轮次的 nprobe/缓存配置不同），不能直接逐项对比。本页统一了口径，主要差异：

| 项目 | 旧文档 | 本页 |
|---|---|---|
| GloVe index 单查 | 56.0 QPS / 7.106ms | 122.6 QPS / 7.2ms（L1=512MiB） |
| GloVe index batch | 1204.3 QPS（10k） | 319.6 QPS（本页采样 200） |
| GloVe exact 单查 | 21.4 QPS / 16.724ms | 19.8 QPS / 48.5ms |
| SIFT index 单查 | 204.0 QPS / 3.30ms | 288.5 QPS / 2.8ms |
| SIFT index batch | 4382.6 QPS（10k） | 1278 QPS（200） |
| GIST index 单查 | 9.9–13.0 QPS | 79.5（512MiB）/ 133.8（1GiB）QPS |
| Deep index 单查 | 17.5 QPS | 48.6（512MiB）/ 122.9（2GiB）QPS |
| 构建 | GloVe 57.99s / 802.8MiB | 15.6s / 855MiB（本机、预热 L2） |

说明：

- **batch QPS 强烈依赖 batch_nq、并行度和缓存状态**。旧文档的 10k batch 与本页 200 条采样不是同一测量；本页在同一台机器上对 GloVe 做 10k 复测得到 456 QPS，低于旧文档 1204，主要是 batch 规模/线程与缓存交互差异，不能据此判断实现回退。
- **exact 的 16.7ms vs 49ms**：旧值来自不同参数/轮次；本页在“400 候选 × 4 bucket、单窗口 take”下稳定在 48.8–49.4ms，剩余成本是随机行组回表。
- 旧文档的 GIST/Deep 单查只有个位数~十几 QPS，是因为当时 L1=512MiB 且索引大于 L1；本页补充了 L1=1GiB/2GiB 的结果，并给出索引大小与 L1 的匹配关系。

## 10. 已知限制

1. **exact 仍慢**：GloVe 48.5ms、GIST 54.3ms；400 个候选命中约 100 个 Vortex 行组（约 0.4ms/组），不新增索引文件的前提下属于结构性成本。
2. **exact 冷启动**：GloVe/GIST exact 首查 293–331ms，Deep-Image 达 1002ms；payload 行不在 segment 预热范围。
3. **GIST/Deep 的大索引需要匹配 L1**：GIST 887MB、Deep 1.54GB；L1 不足时单查 QPS 塌陷且 RSS 升高。
4. **L2 的收益未被本机实验证明**：MinIO 同机 + OS page cache 掩盖了 L2；L2=0 时热/冷都与 L2=1GiB 基本相同。要验证 L2 需要远端对象存储、冷 page cache 或独立节点。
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
| GloVe-200 | 512 | index | 136.0 / 6.7 / 8.2 / 20.2 ms | 121 ms | 329.4 | 0.9718 | 118 MB | 746 / 785 MB |
| GloVe-200 | 512 | exact | 20.9 / 46.3 / 51.0 / 60.7 ms | 331 ms | 92.8 | 0.9917 | 119 MB | 813 / 911 MB |
| SIFT-128 | 64 | index | 327.1 / 2.7 / 3.0 / 8.6 ms | 49 ms | 1236.0 | 0.9723 | 118 MB | 384 / 429 MB |
| SIFT-128 | 64 | exact | 42.5 / 22.8 / 26.3 / 32.6 ms | 176 ms | 227.6 | 0.9913 | 118 MB | 545 / 663 MB |
| GIST-960 | 64 | index | 168.6 / 4.5 / 8.0 / 23.5 ms | 86 ms | 873.2 | 0.9564 | 124 MB | 1241 / 1663 MB |
| GIST-960 | 64 | exact | 20.5 / 47.4 / 53.3 / 69.6 ms | 305 ms | 42.8 | 0.9655 | 124 MB | 1374 / 1631 MB |
| Deep-Image-96 | 32 | index | 73.3 / 12.5 / 21.1 / 30.8 ms | 128 ms | 129.1 | 0.9489 | 118 MB | 1660 / 2730 MB |
| Deep-Image-96 | 32 | exact | 15.7 / 57.7 / 66.3 / 76.2 ms | 1123 ms | 26.2 | 0.9664 | 118 MB | 1849 / 2855 MB |

对照 Python 原生（同参数、同 L1 的最近测量）：

| 数据集 | 入口 | index 单查 QPS / p50 | index batch | index recall |
|---|---|---|---:|---:|
| GloVe-200 (L1=512MiB) | Python | 122.6 / 7.2 ms | 319.6 | 0.9718 |
| GloVe-200 (L1=512MiB) | **pgwire** | **136.0 / 6.7 ms** | **329.4** | 0.9718 |
| SIFT-128 (L1=512MiB) | Python | 288.5 / 2.8 ms | 1278.0 | 0.9723 |
| SIFT-128 (L1=512MiB) | **pgwire** | **327.1 / 2.7 ms** | 1236.0 | 0.9723 |
| GIST-960 (L1=1GiB) | Python | 133.8 / 6.2 ms | 898.9 | 0.9564 |
| GIST-960 (L1=1GiB) | **pgwire** | **168.6 / 4.5 ms** | 873.2 | 0.9564 |
| Deep-Image-96 (nprobe=32) | Python (L1=2GiB) | 122.9 / 5.2 ms | 614.7 | 0.9489 |
| Deep-Image-96 (nprobe=32) | **pgwire (L1=1GiB)** | **73.3 / 12.5 ms** | **129.1** | 0.9489 |

说明：

- pgwire 的批量是**一次 SQL 调用**处理整张 query 表，不是客户端逐条 SQL 循环；单查则是逐条 `SELECT`；
- pgwire 单查 QPS 在 GloVe/GIST 上高于 Python 单查，是因为 SQL 路径内部按 window 并行、且客户端/服务端分离；Deep 在 L1=1GiB 时低于 Python 的 L1=2GiB 结果，主要是缓存容量不同，不是入口差异；
- pgwire 的 exact batch（42.8/26.2 QPS）明显低于 index batch，因为每条候选行要回表，且结果要逐行编码传输；
- SIFT 的 pgwire 已包含在上表（本次重测前已恢复 HDF5）。

存储说明：本节与前面所有结果都是 **MinIO（`s3://lakesoul-bench2`）+ PostgreSQL 元数据**；旧文档里的 “local file 版本” 已合并删除，不再单独列出。
