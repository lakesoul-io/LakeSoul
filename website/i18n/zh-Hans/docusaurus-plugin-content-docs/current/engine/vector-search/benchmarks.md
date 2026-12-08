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
| GloVe-200 | nlist=1024, bits=7, nprobe=512 | 99–134 QPS | 6.5–6.8 ms | 396–440 QPS（10k） | 0.9718 | 18.7 QPS / 49 ms | 0.9917 |
| SIFT-128 | nlist=1024, bits=7, nprobe=64 | 199–322 QPS | 2.4–2.5 ms | 1,668–1,685 QPS | 0.9723 | 44.2 QPS / 19.7 ms | 0.9913 |
| GIST-960 | nlist=1024, bits=7, nprobe=64，L1=1GiB | 135.5 QPS | 6.1 ms | 954 QPS（1k） | 0.9564 | 16.3 QPS / 58 ms | 0.9655 |
| Deep-Image-96 | nlist=1024, bits=7, nprobe=32，L1=2GiB | 129.6 QPS | 5.0 ms | 905 QPS | 0.9489 | 15.7 QPS / 53.9 ms | 0.9664 |

主要结论：

- **L1 是按 cluster 缓存的，但随机 query 流的热集接近整个索引**：单查实际只需要 `nprobe × 每簇解码大小 × bucket`（GIST 约 55MB、Deep 约 48MB），单看一条查询 512MiB 足够；但 200 条随机 query 会覆盖几乎全部 cluster，L1 装不下整个索引时命中率下降，miss 回 L2/SSD。GIST（887MiB）从 80→135 QPS、Deep（1.54GiB）从 25–42→110–130 QPS 是把 L1 提到 1GiB/2GiB 后；如果 query 集中（重复/相似查询）或 nprobe 很小，512MiB 也可能足够。
- **total_bits 现在支持 1–9**（此前只有 1/3/7）：索引约 +36MB/bit（GloVe），recall 单调上升；bits 1→9 单查 QPS 从 181 降到 128 附近。详细曲线见 3.1。
- **nprobe 是 recall 的主旋钮**：GloVe nprobe 16→512，recall 0.7323→0.9718，单查 176→103 QPS；SIFT 64 就能到 0.9723，继续加 nprobe 几乎不涨 recall。
- **index-only 明显快于 exact**：exact 需要回表读取原始向量，单查约慢 2–5 倍；GloVe exact 49ms 仍是本页的主要性能缺口。
- **冷启动实测 142ms（GloVe）/65ms（SIFT）**，但 **L2=0 时同样是 142ms**：这个数字主要来自 build 后 OS page cache 已持有 segment，而不是 L2 命中的功劳；page cache 冷或换节点时首查会回源（约 400ms）。exact 首查另受 payload 回表影响（GIST 282ms、GloVe 392ms、Deep 1015ms）。
- **upsert/compaction 可回收**：rebuild 后立即 GC，GIST 298→101MB、Deep 45→18MB、GloVe 80→39MB，段数回到 4；`rebuild_mode=none` 可关闭 auto 重建。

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

| 数据集 | nlist | bits | 构建 s | 构建 RSS MiB | 索引 MiB | 索引对象数 |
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

观察：

- **bits 3→7**：GloVe +87%、SIFT +65%、GIST +115%（nlist=256 时 +114%）；召回的提升见第 4、5 节。
- **nlist 256→1024**：索引只 +5–8%，构建时间增加约 30–50%（GIST 44.5→61.2s）。
- **维度决定构建成本**：GIST（960 维）构建 40–61s，是 SIFT（128 维）的 8–10 倍；Deep-Image 有 999 万行但只有 96 维，构建约 91s。
- 索引都是 8 个对象（4 个 hash bucket × pack + selector）；内存与构建 RSS 的峰值主要来自原始向量和量化临时区。

### 3.1 total_bits = 1..9 完整曲线（GloVe-200）

配置：nlist=1024、nprobe=512、L1=512MiB、L2=1GiB、batch 200；单次运行，QPS 波动约 ±10%。

| total_bits | ex_bits | 索引 MB | 单查 QPS / p50 | batch QPS | recall@100 | 估计器路径 |
|---:|---:|---:|---:|---:|---:|---|
| 1 | 0 | 102.2 | **181.4 / 4.9ms** | **502.4** | 0.4555 | 专用 binary（ex0） |
| 2 | 1 | 138.3 | 161.8 / 5.5ms | 456.1 | 0.6998 | 1-bit 掩码 kernel |
| 3 | 2 | 174.5 | 143.6 / 6.2ms | 429.8 | 0.8372 | 专用 ex2（C++ 布局） |
| 4 | 3 | 210.6 | 134.9 / 6.9ms | 309.6* | 0.9012 | 通用 3-bit（VBMI） |
| 5 | 4 | 246.7 | 141.4 / 6.1ms | 416.0 | 0.9453 | 4-bit nibble kernel |
| 6 | 5 | 282.8 | 118.9 / 7.5ms | 342.1* | 0.9644 | 通用 5-bit（VBMI） |
| 7 | 6 | 318.9 | 130.9 / 6.7ms | 392.3 | 0.9718 | 专用 ex6（C++ 布局） |
| 8 | 7 | 355.0 | 122.4 / 7.1ms | 352.2 | 0.9740 | 通用 7-bit（VBMI） |
| 9 | 8 | 391.2 | 128.0 / 6.8ms | 393.6 | 0.9747 | 8-bit 字节 kernel |

\* 4/6 bit 的 batch 偏低是单次运行噪声（同配置重复运行可到 360–410），不代表 kernel 差异。

要点：

- **recall 随 total_bits 单调上升**：0.4555 → 0.6998 → 0.8372 → 0.9012 → 0.9453 → 0.9644 → 0.9718 → 0.9740 → 0.9747；
- **索引线性增长**：约 +36MB/bit（GloVe 1.18M × 200 维）；
- **速度总体随 bits 下降**：1 bit 最快（181 QPS / batch 502），7–9 bit 在 120–130 QPS / batch 350–394；
- **3 bit 是性价比拐点**：recall 0.8372，索引 174MB，batch 430；7 bit recall 0.9718、索引 319MB；
- 生产推荐仍是 **1/3/7**（专用 C++ 兼容格式），4/5/6/8/9 已可用，适合做“空间-召回”实验。

支持的估计器路径：

| 位宽 | 路径 | 兜底 |
|---|---|---|
| 1/3/7 | 专用 AVX-512/AVX2/标量 kernel（C++ 兼容布局） | 自带 AVX2/scalar |
| 1-bit（total=2） | AVX-512 掩码 → 0/1 浮点 + FMA | AVX2/scalar |
| 4-bit（total=5） | nibble → `vpmovzxbd` → FMA | AVX2/scalar |
| 8-bit（total=9） | 字节 → `vpmovzxbd` → FMA | AVX2/scalar |
| 3/5/7-bit 通用 | AVX-512 VBMI（`vpmultishiftqb`，64 维/迭代） | AVX-512 → AVX2 → scalar |

`total_bits` 的校验已从 `{1,3,7}` 放宽到 **1..=9**（Python `create_table`、Rust 构建/compaction/reader 一致），旧索引格式不变。

### 3.2 core/ex 拆分（实验特性，按需加载）

默认关闭，设置 `LAKESOUL_VECTOR_EX_SPLIT=1` 开启。语义是**逐簇按需**：

- 簇的所有 segment 文件当前能从本地 L2 映射（`mmap`）时：L1 只常驻 binary code + ids + 标量，ex codes 不常驻；重排候选时按该向量在段内的偏移零拷贝读取；
- 任一文件不在 L2：该簇直接从对象存储按原格式加载（ex 常驻），**不依赖缓存命中**，因此 L2 可以远小于索引；
- 不 pin 任何文件：映射会保持 inode 存活，后续缓存淘汰不影响已加载簇；新簇文件缺失时自动走常驻回退；
- 冷启动（L2 全空）同样正确：未就绪的簇常驻，缓存就绪后的簇拆分。

GIST-960（nlist=1024，nprobe=64，L1=512MiB，L2=1GiB，batch 200）：

| 模式 | single QPS / p50 | batch QPS | recall |
|---|---:|---:|---:|
| 默认（ex 常驻） | 80.8 / 11.6ms | 372.3 | 0.9564 |
| **core/ex 拆分** | **138.7 / 6.2ms** | **1091.8** | **0.9564** |

Deep-Image-96（nlist=1024，nprobe=32，L1=512MiB，batch 200；索引 1.54GB，可大于 L2）：

| L2 | 模式 | single QPS / p50 | batch QPS | recall |
|---:|---|---:|---:|---:|
| 512MiB | core/ex 拆分（混合：部分簇常驻） | 45.5 / 21.5ms | 58.3 | 0.9489 |
| 1GiB | 默认 | 48.0 / 20.3ms | 61.4 | 0.9489 |
| 1GiB | **core/ex 拆分** | **62.6 / 14.6ms** | **84.2** | **0.9489** |
| 2GiB | 默认 | 57.8 / 16.8ms | 162.2 | 0.9489 |
| 2GiB | **core/ex 拆分** | **96.4 / 9.2ms** | **197.5** | **0.9489** |

说明：

- 所有配置 recall 与默认路径完全一致（`ex_dot_misses=0`），缓存大小只影响命中率和吞吐；
- 拆分模式下 `VmRSS` 会包含 mmap 的文件页（可回收，非匿名内存）；
- 当前为实验开关，默认关闭；非 Unix 平台自动禁用；无全局容量守卫、无 pin。

### 3.3 可选 v2 格式与冷路径（实验）

设置 `LAKESOUL_VECTOR_SEGMENT_V2=1` 时新索引写成 v2 段：core 区（header/centroid/ids/batch/标量）在前，ex 载荷按固定 stride 存放，带每向量 CRC、每段 core CRC 和固定 trailer。旧 v1 索引仍走原路径，可混合读取。

- **L2 命中**：mmap 整个 v2 段文件，按候选零拷贝切片 ex；
- **冷簇**（文件不在 L2）：只按范围读 trailer/core/CRC 表（3 次 range 读），扫描时按 fastscan batch 批量 `get_ranges` 取候选 ex 并逐条校验；
- 读取失败/校验失败自动回退到整段 resident 解码，recall 不受影响。

实测（GIST-960，nlist=1024，nprobe=64，bits=7）：

| 路径 | recall | single QPS / p50 | 每次查询 ex 读取量 |
|---|---:|---:|---:|
| v1 split，L2=1GiB | 0.9564 | 150.5 / 5.8ms | 0（mmap） |
| **v2 split，L2=1GiB** | **0.9564** | **152.2 / 5.7ms** | 0（mmap） |
| v2 冷路径，L2=1MiB（每簇一次 range） | **0.9564** | 13.5 / 74ms | 约 0.55–0.64MB |
| v2 冷路径（按 pack 融合 range，组=8） | **0.9564** | **22.7 / 40.8ms** | 约 0.63–0.69MB |

Deep-Image-96（nlist=1024，nprobe=32，bits=7，L2=1MiB）：recall **0.9489**（与默认一致），单查 **27.0 QPS / 36.4ms**（按 pack 融合 range），每次查询 ex 读取量约 0.25–0.29MB（百 KB 级）。冷簇候选 ex 读取从“每 batch 一次”改为“每簇一次”，再进一步把同一组（默认 8 个）簇的候选 range 按 pack 对象融合成一次 `get_ranges`：GIST 单查 346ms → 74ms → **40.8ms**，Deep 1.08s → 62ms → **36.4ms**。

覆盖验证（v2 + split，L2=1MiB 冷路径或 L2=1GiB 热路径，nlist=1024）：

| 数据集 / bits | 路径 | recall |
|---|---|---:|
| GIST-960 / bits=3 | 冷路径（L2=1MiB，nprobe=64） | 0.9161（与默认一致） |
| GloVe-200 / bits=7 | 冷路径（L2=1MiB，nprobe=512） | 0.9718（与默认一致） |
| GIST-960 / bits=1 | 热路径（L2=1GiB，nprobe=64） | 0.7459（与默认一致） |
| GIST-960 / bits=5 | 热路径（L2=1GiB，nprobe=64） | 0.9507 |
| GIST-960 / bits=9 | 热路径（L2=1GiB，nprobe=64） | 0.9563 |

冷路径读取量按“每查询实际 range 读取的 ex payload 字节”统计；早期按全局计数/查询数估算会被并发 tile 放大，这里已改为逐 tile 统计。

冷路径仍可优化（阈值预热、按 pack 合并 range、层次聚类上界），当前优先用于“L2 大部分命中 + 少量冷簇”的场景。

冷路径的存储异常不会静默降级：`get_ranges` 失败会重试一次，仍失败则直接让相关查询返回错误，信息包含 `segment`、簇 id、`position`、重试前后的具体原因；CRC 不匹配、返回数量不符、缺 payload 同样报具体错误。

## 4. 查询：index vs exact，单查 vs batch

格式：**单查 QPS / p50 / p90 / p99 / first_ms；batch QPS（nq）；recall；单查 RSS / batch RSS**。

### 4.1 GloVe-200（nprobe=512，L1=512MiB）

| nlist/bits | index 单查 | batch（nq） | index recall | exact 单查 | exact batch（nq） | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 149.9 / 5.5 / 6.7 / 8.2 / 244 ms | 559.4（200） | 0.8336 | 20.2 / 47.9 / 54.0 / 58.5 / 298 ms | 102.3（200） | 0.9981 |
| 256/7 | 48.5–81.4 / 10.9–18.8 / 13.4–22.0 / 22.5–34.6 / 258–310 ms | 448.5–467.0（200） | 0.9746 | 18.6 / 51.6 / 58.0 / 72.1 / 447 ms | 96.8（200） | 0.9997 |
| 1024/3 | 117.8 / 5.8 / 6.7 / 77.9 / 347 ms | 444.5（200） | 0.8372 | 19.5 / 49.1 / 52.9 / 79.8 / 504 ms | 96.6（200） | 0.9908 |
| 1024/7 | 102.4 / 6.8 / 8.5 / 80.1 / 337 ms | 395.9（200） | 0.9718 | 19.0 / 49.1 / 54.8 / 117.9 / 517 ms | 93.7（200） | 0.9917 |

补充：

- 1024/7 在修复过的 harness（build 预热共享）下：**单查 134.0 QPS / p50 6.5ms / p90 8.0ms / p99 24.1ms / first 142ms / batch 403.2**（200 条）；
- 512MiB 的官方最终 10k batch：index on **99.0 QPS / 6.77ms / 439.6 QPS / 0.9718 / RSS 587+920MiB**，index off 103.1 / 6.6ms / 471.5 / RSS 581+921MiB；
- exact on（采样 200）：**18.7 QPS / 48.99ms / batch 96.1 / recall 0.9917 / RSS 852+977MiB**；exact off：18.9 / 49.44ms / 95.3 / RSS 843+966MiB。

### 4.2 SIFT-128（nprobe=64，L1=512MiB）

| nlist/bits | index 单查 | batch（nq） | index recall | exact 单查 | exact batch（nq） | exact recall |
|---|---|---|---:|---|---:|---:|
| 256/3 | 293.6 / 2.5 / 2.7 / 37.6 / 101 ms | 1933.1（200） | 0.8832 | 46.6 / 20.2 / 24.0 / 27.4 / 209 ms | 241.7（200） | 0.9998 |
| 256/7 | 286.1 / 2.6 / 2.8 / 38.6 / 96 ms | 1804.8（200） | 0.9747 | 47.7 / 19.5 / 23.6 / 27.0 / 211 ms | 237.4（200） | 0.9998 |
| 1024/3 | 203.9 / 2.4 / 2.8 / 57.3 / 119 ms | 1751.5（200） | 0.8884 | 43.8 / 20.0 / 24.2 / 75.6 / 308 ms | 233.5（200） | 0.9913 |
| 1024/7 | 199.3–322.1 / 2.4–2.5 / 2.8 / 19.8–55.8 / 65–128 ms | 1684.8–1668.4（200） | 0.9723 | 44.2 / 19.7 / 24.4 / 86.2 / 272 ms | 233.4（200） | 0.9913 |

SIFT 的 exact 只比 index 慢约 4–6 倍，因为 128 维 payload 较小；修复后的 index p99 从 55.8ms 降到 19.8ms。

### 4.3 GIST-960（nprobe=64）

| nlist/bits | index 单查 | batch（nq=1000） | index recall | RSS 单/批 |
|---|---|---:|---:|---:|
| 256/3 | 113.4 / 8.1 / 9.9 / 19.7 / 96 ms | 824.3 | 0.9294 | 793 / 1064 |
| 256/7 | 17.6 / 56.5 / 72.0 / 89.7 / 158 ms | 227.0 | 0.9800 | 1622 / 2361 |
| 1024/3 | 151.3 / 5.7 / 7.5 / 15.9 / 84 ms | **1134.0** | 0.9161 | 687 / 881 |
| 1024/7 | 80.2 / 11.7 / 17.3 / 23.8 / 91 ms | 373.7 | 0.9564 | 1260 / 2163 |

补充：

| 配置 | index 单查 | batch（nq=1000） | recall | RSS 单/批 |
|---|---|---:|---:|---:|
| 1024/7，nprobe=256 | 23.4 / 40.8 / 61.2 / 79.7 / 194 ms | 241.5 | 0.9817 | 1465 / 2272 |
| 1024/7，**L1=1GiB** | **135.5 / 6.1 / 8.9 / 23.4 / 91 ms** | **953.7** | 0.9564 | 1216 / 1589 |
| 1024/7 exact | 16.3 / 58.1 / 64.8 / 171.5 / 282 ms | 38.6 | 0.9655 | 1500 / 2791 |

GIST 256/7 的 17.6 QPS 不是缓存 bug：nlist=256 时每簇约 3900 个向量，nprobe=64 每查扫约 25 万向量，是 nlist=1024（每簇 976）的 4 倍计算量。GIST 索引 887MB，512MiB L1 下 80 QPS，1GiB 后 135.5 QPS。

### 4.4 Deep-Image-96

| L1 | nprobe | index 单查 | batch（nq=200） | recall | RSS 单/批 |
|---:|---:|---|---:|---:|---:|
| 512MiB | 32 | 42.2 / 21.6 / 29.0 / 43.9 / 90 ms | 61.6 | 0.9489 | 1162 / 2219 |
| 512MiB | 64 | 25.5 / 40.9 / 50.6 / 64.3 / 117 ms | 52.6 | 0.9691 | 1186 / 2384 |
| **2GiB** | 32 | **129.6 / 5.0 / 14.9 / 31.4 / 92 ms** | **904.5** | 0.9489 | 1909 / 2044 |
| **2GiB** | 64 | **110.4 / 5.6 / 15.2 / 60.1 / 134 ms** | **617.9** | 0.9691 | 2015 / 2204 |

Deep-Image 索引 1.54GB，512MiB L1 下严重抖动；2GiB 刚好容纳，单查提升 3–5 倍、batch 提升 12–15 倍，recall 完全不变。

Deep-Image exact（1024/7，nprobe=32，L1=2GiB）：

| 指标 | 数值 |
|---|---:|
| 构建 s / 构建 RSS | 88.2 / 1287 MiB |
| 单查 QPS / p50 / p90 / p99 | 15.7 / 53.9 / 63.1 / 277.2 ms |
| 单查 first | 1015 ms |
| batch（nq=200） | 30.2 QPS |
| recall | 0.9664 |
| RSS 单/批 | 2314 / 2710 MiB |

exact 的 p50 与 index 同量级（54 vs 5ms 是 index 的 10 倍），first 达到 1015ms：1000 万行的 payload 行随机回表，首查要建立候选行缓存。

## 5. nprobe 扫描：recall、延迟与 RSS

格式：**nprobe → 单查 QPS / p50 / batch QPS / recall / 单查 RSS / batch RSS**。

### GloVe-200（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 | batch（200） | recall | RSS 单/批 |
|---:|---|---:|---:|---:|
| 16 | 175.8 / 4.7 ms | **2016.1** | 0.7323 | 478 / 496 |
| 64 | 142.6 / 4.7 ms | 1187.2 | 0.8682 | 554 / 578 |
| 256 | 116.2 / 5.1 ms | 614.1 | 0.9518 | 555 / 576 |
| 512 | 103.3 / 6.6 ms | 396.5 | 0.9718 | 558 / 577 |

### SIFT-128（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 | batch（200） | recall | RSS 单/批 |
|---:|---|---:|---:|---:|
| 16 | 216.8 / 2.2 ms | **2502.8** | 0.8807 | 375 / 400 |
| 64 | 200.8 / 2.5 ms | 1642.3 | 0.9723 | 382 / 403 |
| 256 | 172.0 / 3.2 ms | 900.2 | 0.9777 | 385 / 405 |
| 512 | 149.9 / 4.0 ms | 560.3 | 0.9777 | 392 / 409 |

### GIST-960（nlist=1024，bits=7）

| nprobe | 单查 QPS / p50 | batch（1000） | recall | RSS 单/批 |
|---:|---|---:|---:|---:|
| 64 | 80.2 / 11.7 ms | 373.7 | 0.9564 | 1260 / 2163 |
| 256 | 23.4 / 40.8 ms | 241.5 | 0.9817 | 1465 / 2272 |

结论：GloVe 在 nprobe=512 才到 0.9718；SIFT 64 已到 0.9723，继续加 nprobe 收益很小；GIST 从 64→256 recall +0.025、单查慢 3.4 倍。**batch QPS 随 nprobe 近似线性下降**，因为每个 query 要扫描更多簇。

## 6. L1 / L2 缓存配置

### 6.1 GloVe-200（nlist=1024，bits=7，nprobe=512）

| L1 | L2 | index 单查 | index recall | exact 单查 | exact recall | RSS（index / exact，单/批） |
|---:|---:|---|---:|---|---:|---|
| 256MiB | 0 | 24.8 / 35.2 ms | 0.9718 | 12.6 / 73.9 ms | 0.9917 | 794/897 · 1091/1275 |
| 256MiB | 1GiB | 22.3 / 40.2 ms | 0.9718 | 12.6 / 73.4 ms | 0.9917 | 745/918 · 1111/1329 |
| 1GiB | 0 | 106.2 / 6.6 ms | 0.9718 | 19.4 / 48.4 ms | 0.9917 | 554/572 · 877/1042 |
| 1GiB | 1GiB | 106.1 / 6.5 ms | 0.9718 | 19.2 / 49.1 ms | 0.9917 | 553/572 · 860/1035 |

### 6.2 跨数据集的 L1 效果

| 数据集 | 索引大小 | 512MiB L1 | 更大 L1 | 提升 |
|---|---:|---|---|---|
| SIFT-128 | 159MB | 199 QPS / 2.4ms | 不做（已足够） | — |
| GloVe-200 | 319MB | 102 QPS / 6.8ms | 1GiB：106 QPS / 6.5ms | 小 |
| GIST-960 | 887MB | 80.2 QPS / 11.7ms | 1GiB：**135.5 QPS / 6.1ms** | 1.7× |
| Deep-Image-96 | 1.54GB | 25–42 QPS / 21–41ms | 2GiB：**110–130 QPS / 5–5.6ms** | 3–5× |

结论：

- **L1 是 cluster 级缓存，命中率取决于“查询流的热集”而不只是单条查询**：单查工作集 = nprobe × 每簇解码大小 × bucket；但随机 query 的并集接近全部 cluster，L1 小于解码后索引时，未命中的簇要从 L2/SSD 重载；
- L1 小于工作集时 RSS 反而更高（反复解码的瞬时内存）；
- **L2 在本机既不影响热查询，也不影响冷查询**：GloVe 热查询 1GiB vs 0 为 106.1 vs 106.2 QPS，首查 142 vs 142ms；GIST（512MiB L1）热查询 80.2 vs 79.7 QPS，首查 91 vs 101ms。原因是 MinIO 与查询进程同机，segment 字节被 OS page cache 承接，L2 的 SSD 读与 page-cache 读速度相同；此前的 417ms“无 L2 冷启动”是 page cache 也冷的状态，不能归因于 L2。远端对象存储/新节点/清 page cache 时 L2 才会影响 L1 miss 与首查；
- exact 的 payload 行不在 L2 的 segment 缓存里，首查仍要回表。

### 6.3 缓存层级：L1 → L2 → MinIO（含命中实测）

默认读取顺序：

```
ClusterCache (L1，解码后的 cluster)
  ├─ 命中 → 直接 scan
  └─ miss → SegmentByteCache (L2，segment 原始字节)
        ├─ 命中（内存索引，或磁盘文件校验 key 后采用）→ pread
        └─ miss → 对象存储 get_range / get
                   └─ 2Q：第一次访问只记录，第二次访问才异步 fill
```

- build 阶段会把 `pack_*.seg` / `selector_v1.bin` **直接写进 L2**，绕过 2Q，所以“先 build 再查”的首查就能命中；
- 单文件（非 packed）布局在 `write_segment` 里也会预热；
- `LAKESOUL_INDEX_SSD_BYTES=0` 时 L2 关闭，L1 miss 直接读 MinIO；
- exact 的 payload 行走 `pk_locator` / block cache，**不经过这条链**。

实测计数（GIST，L1=512MiB，L2=1GiB，nprobe=64，200 条查询；通过 `vector_cache_stats()` 读取）：

| 指标 | 数值 |
|---|---:|
| L1 hits / misses | 84,199 / 18,201（命中率 82.2%） |
| L2 hits / misses | 18,201 / **0**（100%） |
| L2 读出字节 | 5.73 GB（平均 315KB / 次 miss） |
| L1 resident / capacity | 472 MB / 483 MB |
| L2 used / capacity | 905 MB / 1 GiB |

→ **每一次 L1 miss 都由 L2 接住，没有回源 MinIO。**

L2 开/关对照：

| 数据集 | 指标 | L2=1GiB | L2=0 |
|---|---|---:|---:|
| GloVe-200 | 热查询单查 QPS | 106.1 | 106.2 |
| GloVe-200 | 首查 first | 142 ms | 142 ms |
| GIST-960（L1=512MiB） | 热查询单查 QPS | 80.2 | 79.7 |
| GIST-960（L1=512MiB） | 首查 first | 91 ms | 101 ms |

为什么 L2 命中了却没有提升：

- MinIO 与查询进程同机，segment 字节同时在 OS page cache 里（本机 `Cached` 约 18GB）；
- L2 的 `pread` 与 MinIO 的 `GET` 都命中 page cache / 同一块本地 SSD，省下的只是对象存储协议开销；
- 2Q 的“首次访问不落盘”也降低了 L2 在冷读场景的收益。

因此本页的结论是：**L1 的收益明确且可重复；L2 在本机同机 MinIO + 大 page cache 下不可测，只有在远端对象存储、冷 page cache 或独立节点上才能体现。**

## 7. 冷启动与分位数

| 场景 | first_ms | p50 | p90 | p99 | 说明 |
|---|---:|---:|---:|---:|---|
| GloVe index（512MiB，预热生效） | **142** | 6.5 | 8.0 | 24.1 | 修复 harness 缓存目录后 |
| GloVe index（预热未生效，旧 harness） | 337 | 6.8 | 8.5 | 80.1 | build/query 目录不一致 |
| SIFT index（预热生效） | **65** | 2.5 | 2.7 | 19.8 | |
| GIST index（512MiB） | 84–96 | 5.7–8.1 | 7.5–9.9 | 15.9–19.7 | |
| GIST exact | 282 | 58.1 | 64.8 | 171.5 | payload 回表 |
| GloVe exact | 392–517 | 48.8–49.1 | 54.2–54.8 | 67.2–117.9 | payload 回表 |
| Deep-Image exact（2GiB L1） | 1015 | 53.9 | 63.1 | 277.2 | 1000 万行 payload 回表 |

冷启动机制：

- build 阶段把 `pack_*.seg`、`selector_v1.bin` 同步预热到本地 `index-cache/segments`；
- 查询前把 build 的预热目录种入该 query 进程的 cache（harness 修复点）；查询进程按 key 校验后直接采用，不再读 MinIO；
- 单文件（非 packed）布局在 `write_segment` 里也会预热；
- 因此“冷查询 &lt;200ms”依赖索引在本机构建或本节点曾预热过；换一台机器首次查询仍会回源 MinIO（约 400ms 量级）。

## 8. upsert 与 compaction

三组都是 100k base、nlist=256、3 轮 ×1000 行（800 覆盖 + 200 新增），rebuild 后立即 GC。

### 8.1 GloVe-200（dim=200，L2 真值，nprobe=64）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 201.1 | 0.9297 | 39.03 MB | 4 | 0 |
| round1 | 0.410 | 121.5 | 0.9307 | 41.06 MB | 8 | 4 |
| round2 | 0.440 | 116.6 | 0.9307 | 43.05 MB | 12 | 8 |
| round3 | 0.466 | 108.3 | 0.9313 | 45.04 MB | 16 | 12 |
| rebuild | 2.513 | — | 0.9413 | 80.28 MB | 20 | 12 |
| **GC 立即** | — | — | — | **39.45 MB** | **4** | **0** |

### 8.2 GIST-960（dim=960，L2，nprobe=64，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 250.7 | 0.9867 | 101.8 MB | 4 | 0 |
| round1 | 0.453 | 124.2 | 0.9870 | 101.8 MB | 8 | 4 |
| round2 | **4.921** | 309.0 | 0.9880 | **198.6 MB** | 12 | 4 |
| round3 | 0.424 | 106.6 | 0.9897 | 200.8 MB | 16 | 8 |
| rebuild | 5.256 | — | — | 298.0 MB | 20 | 8 |
| **GC 立即** | — | — | — | **101.2 MB** | **4** | **0** |

**round2 的 4.9s / 字节翻倍是 auto rebuild 触发的整索引重建**，不是崩溃：

- 触发条件是 `rebuild_mode=auto` 且任一 cluster 的 `delta_vectors / base_vectors > max_delta_ratio`（默认 1.0）；
- 用 `rebuild_mode=none` 重跑，三轮写入变为 0.603/0.427/0.436s、字节 101.8→104.5→107.3MB，说明异常消失；
- 用 `auto + max_delta_ratio=0.005` 可精确复现 round2 的 5.0s / 字节翻倍；
- 纯插入 1000 行时实测最大簇 delta 比例为 0.11（base 9 + delta 1），远低于 1.0；脚本每轮含 800 行覆盖更新，更新/删除路径的统计更容易触发重建。

对更新密集负载，建议显式设置 `rebuild_mode` 或 `max_delta_ratio`，并关注 rebuild 日志/耗时。

### 8.3 Deep-Image-96（dim=96，IP，nprobe=32，L1=1GiB）

| 阶段 | 写入 s | QPS | recall | bytes | segments | mutations |
|---|---:|---:|---:|---:|---:|---:|
| baseline | — | 407.7 | 0.9767 | 18.3 MB | 4 | 0 |
| round1 | 0.258 | 198.8 | 0.9763 | 18.3 MB | 8 | 4 |
| round2 | 0.270 | 146.7 | 0.9770 | 19.0 MB | 12 | 8 |
| round3 | 0.566 | 158.1 | 0.9730 | 27.9 MB | 16 | 10 |
| rebuild | 0.965 | — | — | 45.3 MB | 20 | 10 |
| **GC 立即** | — | — | — | **17.9 MB** | **4** | **0** |

三组都满足：upsert 后 recall 不降（波动 &lt;0.5%）、段数按 4 递增、rebuild 后 GC 立即回到 4 段且字节回到基线附近。

## 9. 与旧文档的差异

旧文档的数字来自不同轮次和口径（例如 SIFT/GloVe batch 用 10k 条、Deep 用 10k、GIST 用 1k；部分轮次的 nprobe/缓存配置不同），不能直接逐项对比。本页统一了口径，主要差异：

| 项目 | 旧文档 | 本页 |
|---|---|---|
| GloVe index 单查 | 56.0 QPS / 7.106ms | 99–134 QPS / 6.5–6.8ms（L1=512MiB） |
| GloVe index batch | 1204.3 QPS（10k） | 396–440 QPS（本页采样 200；10k 复测 456 QPS） |
| GloVe exact 单查 | 21.4 QPS / 16.724ms | 18.7 QPS / 48.99ms |
| SIFT index 单查 | 204.0 QPS / 3.30ms | 199–322 QPS / 2.4–2.5ms |
| SIFT index batch | 4382.6 QPS（10k） | 1668–1685 QPS（200） |
| GIST index 单查 | 9.9–13.0 QPS | 80.2（512MiB）/ 135.5（1GiB）QPS |
| Deep index 单查 | 17.5 QPS | 25.5–42.2（512MiB）/ 110–130（2GiB）QPS |
| 构建 | GloVe 57.99s / 802.8MiB | 15.0s / 880MiB（本机、预热 L2） |

说明：

- **batch QPS 强烈依赖 batch_nq、并行度和缓存状态**。旧文档的 10k batch 与本页 200 条采样不是同一测量；本页在同一台机器上对 GloVe 做 10k 复测得到 456 QPS，低于旧文档 1204，主要是 batch 规模/线程与缓存交互差异，不能据此判断实现回退。
- **exact 的 16.7ms vs 49ms**：旧值来自不同参数/轮次；本页在“400 候选 × 4 bucket、单窗口 take”下稳定在 48.8–49.4ms，剩余成本是随机行组回表。
- 旧文档的 GIST/Deep 单查只有个位数~十几 QPS，是因为当时 L1=512MiB 且索引大于 L1；本页补充了 L1=1GiB/2GiB 的结果，并给出索引大小与 L1 的匹配关系。

## 10. 已知限制

1. **exact 仍慢**：GloVe 49ms、GIST 58ms；400 个候选命中约 100 个 Vortex 行组（约 0.4ms/组），不新增索引文件的前提下属于结构性成本。
2. **exact 冷启动**：GloVe/GIST exact 首查 282–392ms，Deep-Image 达 1015ms；payload 行不在 segment 预热范围。
3. **GIST/Deep 的大索引需要匹配 L1**：GIST 887MB、Deep 1.54GB；L1 不足时单查 QPS 塌陷且 RSS 升高。
4. **L2 的收益未被本机实验证明**：MinIO 同机 + OS page cache 掩盖了 L2；L2=0 时热/冷都与 L2=1GiB 基本相同。要验证 L2 需要远端对象存储、冷 page cache 或独立节点。
4. **auto rebuild 的代价**：更新型 upsert 可能触发整索引重建（GIST 约 5s、瞬时 2× 字节），需要按负载调整 `rebuild_mode`/`max_delta_ratio`。
5. **batch 分位数**：本页 batch 只记录 QPS/recall；p50/p90/p99 是单查指标。
6. **环境非独占**：宿主机有其他负载时单查 QPS 会波动（例如 GloVe 256/7 单查在 48.5–81.4 QPS 之间波动，batch/recall 稳定）。

## 11. 原始数据

- 每次运行输出 `results.v2.jsonl`（含构建、单查逐条延迟、batch wall 时间、recall、RSS、query/truth 指纹）；
- 本页表格由这些 JSONL 汇总，原始文件保留在 `/tmp/sweep/*`、`/tmp/bench-final/*`，不随仓库发布；
- 每组测试后均已清理：PG 表、`index_shard`/`index_commit`、MinIO prefix、本地 cache。

## 12. pgwire（PostgreSQL 协议）版本

前面所有数字都是 **MinIO 存储 + Python 原生入口**。本节是同一存储下的 **pgwire 入口**（LakeSoul PostgreSQL/pgvector 兼容前端）结果；区别只是查询入口，不是存储版本。

方法：`--apis pgwire`，pgwire 服务端口 6544、metrics 19091；单查 200、batch 200；L1 除 GloVe 为 512MiB 外，GIST/Deep 使用 1GiB；其余参数同前。pgwire 返回 `query_id, rank, id, distance` 四列，包含更多编码与传输成本；客户端 RSS 与服务端 RSS 分别记录。

| 数据集 | nprobe | rerank | 单查 QPS / p50 / p90 / p99 | first | batch QPS | recall | 客户端 RSS | 服务端 RSS（单/批） |
|---|---:|---|---|---:|---:|---:|---:|---|
| GloVe-200 | 512 | index | 151.8 / 5.7 / 7.3 / 19.3 ms | 122 ms | 412.4 | 0.9718 | 120 MB | 741 / 779 MB |
| GloVe-200 | 512 | exact | 20.1 / 46.0 / 51.0 / 59.7 ms | 729 ms | 100.2 | 0.9917 | 120 MB | 820 / 929 MB |
| GIST-960 | 64 | index | 171.3 / 4.4 / 7.9 / 23.3 ms | 87 ms | 907.4 | 0.9564 | 126 MB | 1241 / 1690 MB |
| GIST-960 | 64 | exact | 20.0 / 47.9 / 54.9 / 68.9 ms | 292 ms | 42.3 | 0.9655 | 126 MB | 1361 / 1658 MB |
| Deep-Image-96 | 32 | index | 70.2 / 12.8 / 21.4 / 49.1 ms | 96 ms | 122.0 | 0.9489 | 119 MB | 1642 / 2652 MB |
| Deep-Image-96 | 32 | exact | 15.0 / 60.5 / 68.0 / 86.9 ms | 1107 ms | 26.3 | 0.9664 | 119 MB | 1809 / 2566 MB |

对照 Python 原生（同参数、同 L1 的最近测量）：

| 数据集 | 入口 | index 单查 QPS / p50 | index batch | index recall |
|---|---|---|---:|---:|
| GloVe-200 | Python | 99–134 / 6.5–6.8 ms | 396–440 | 0.9718 |
| GloVe-200 | **pgwire** | **151.8 / 5.7 ms** | **412.4** | 0.9718 |
| GIST-960（L1=1GiB） | Python | 135.5 / 6.1 ms | 953.7 | 0.9564 |
| GIST-960（L1=1GiB） | **pgwire** | **171.3 / 4.4 ms** | 907.4 | 0.9564 |
| Deep-Image-96（nprobe=32） | Python（L1=2GiB） | 129.6 / 5.0 ms | 904.5 | 0.9489 |
| Deep-Image-96（nprobe=32） | **pgwire（L1=1GiB）** | **70.2 / 12.8 ms** | **122.0** | 0.9489 |

说明：

- pgwire 的批量是**一次 SQL 调用**处理整张 query 表，不是客户端逐条 SQL 循环；单查则是逐条 `SELECT`；
- pgwire 单查 QPS 在 GloVe/GIST 上高于 Python 单查，是因为 SQL 路径内部按 window 并行、且客户端/服务端分离；Deep 在 L1=1GiB 时低于 Python 的 L1=2GiB 结果，主要是缓存容量不同，不是入口差异；
- pgwire 的 exact batch（42.3/26.3 QPS）明显低于 index batch，因为每条候选行要回表，且结果要逐行编码传输；
- **SIFT 的 pgwire 未测**：SIFT HDF5 当前不在本机（此前清理后未恢复），且不再自动下载；Python 版本的 SIFT 结果见第 3–5 节。

存储说明：本节与前面所有结果都是 **MinIO（`s3://lakesoul-bench2`）+ PostgreSQL 元数据**；旧文档里的 “local file 版本” 已合并删除，不再单独列出。
