---
sidebar_position: 5
sidebar_label: 性能基准
---

# 向量索引性能基准（2026-12 最新）

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页是 LakeSoul 向量索引**当前代码**的实测结果，更新到 2026-12：包含四数据集查询基准（python/datafusion/pgwire × index/exact、single/batch、p50/p90/p99/recall/QPS）、最新构建耗时、1000 轮 deferred upsert/compaction 长稳、缓存/mmap 修复，原生 pgvector 扩展基线（§9：IVFFlat 与补充的 HNSW 运行，含 §9.7 线程对齐重测），以及 FAISS IVFPQ 基线（§10）。

配置方法见[配置](configuration.md)，接口见 [API 参考](api.md)，架构见[架构与缓存](architecture.md)、[缓存设计](cache-design.md)，维护语义见 [Upsert 与 Compaction](upsert-compaction.md)，索引构建见 [IVF-RaBitQ 构建优化](ivf-rabitq-build.md)。

> **口径说明（重要）**：本页 §2–§8 数据来自 deferred-only 表 + 显式 proof rebuild；single 默认只跑 **20 条**（原 200 条；**§4.2 SIFT 复测为 200 条**），batch 为单次 native 调用（nq 见各表）；single 延迟是逐条真实 API 调用的 p50/p90/p99，batch 的 p50/p90/p99 是 harness 的 chunk-normalized 采样，不是单次调用总耗时。**§9 的原生 pgvector 基线使用独立口径**（原生 PostgreSQL、200 条单连接顺序查询、backend `VmHWM`）；§9.5 补充了一组未调参的 HNSW 运行，查询口径相同；§9.7 是文章对比所用的线程对齐重测（4 路构建、16 路查询并发）；§10 是 FAISS IVFPQ 基线（4 OpenMP 构建线程、16 路 batch 查询；FAISS batch 内 OpenMP=16、P99 为 chunk-normalized，与 LakeSoul batch 同口径）。这两节使用独立口径，不应与 §2–§8 的 LakeSoul 数据直接对比。

## 1. 最新结论摘要

| 数据集 | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch recall |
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
| glove | index | 512（参考） | 7.07 | 19.87 | 106.52 | 68.2 | 0.9730 | 735 | 1.60 | 0.9719 |

要点：

- **index 查询已全面进入 ms 级**：SIFT single p50 2.9–7.3 ms、gist 5.2–9.4 ms、deep（9.99M×96）22.8–29.9 ms；glove 在 nprobe=64/128 时 single p50 5.9–8.9 ms（nprobe=512 时约 7–11 ms）。batch QPS：sift 1953–2327、gist 1560–1690、deep 990–1145；glove 随 nprobe 变化很大：64 → 1679–1880、128 → 1298–1443、512 → 701–754。
- **glove 的 nprobe 需要取舍**：nprobe=64 recall 0.8664、128 recall 0.9148、256 recall 0.9516、512 recall 0.9719；512 每条约探测 59 万行，是 128 的 4 倍、64 的 8 倍。默认建议从 512 降到 **128**（recall 0.9148，batch 1298–1443 QPS）；需要更高召回时用 **256**（recall 0.9516，batch ~1015 QPS）或 512。
- **exact 是候选回表成本**：single p50 11–162 ms（SIFT 10.9–25.5 ms；deep 64–72 ms；glove/gist 因 dim/行数回表更高，约 48–162 ms）；batch QPS 38–957（SIFT 复测 731–957，deep 仍仅约 38–40）；exact recall 接近 1.0。
- **python/datafusion/pgwire 三个入口数量级一致**；差异主要来自入口编码与冷启动，不是索引差异。
- **GIST-960 `top_k=10`（MinIO 运行，§4.5）**：index recall@10 单条 0.9650 / batch 0.9680；exact recall@10 1.0000 / 0.9980。
- **1000 轮 deferred upsert/compaction**：recall 0.9823–0.9909、p50 中位 2.89 ms、segK 恒为 1、46 次重训；该历史长跑的周期 GC（当时为直接回收）回收 26,334 objects / 30.7 GB，桶 240–880 MB。
- **原生 pgvector 基线（§9）**：PostgreSQL 14.5 + pgvector 0.8.0 的 IVFFlat 上，单连接顺序查询 p50（recall@100）为：SIFT 27.3–458.2 ms（0.9761–0.9999）、GIST 209.8–722.1 ms（0.9352–0.9993）、GloVe 51.5–210.0 ms（0.8629–0.9629）、Deep 136.8–568.7 ms（0.9746–0.9932）；构建 35.1–734.7 s、构建 RSS 2193–8308 MiB。该组是真实 PostgreSQL pgvector 扩展基线（非 LakeSoul 兼容接口），与 §4 的算法/接口口径不同，详见 §9。
- **原生 pgvector HNSW 补充（§9.5）**：一组未调参的 HNSW 配置（`m=16`、`ef_construction=64`、4 个并行构建 worker + leader、`maintenance_work_mem=8GB`、`ef_search=100/200/400`）。构建 136.0–3404.2 s、索引 782.2–7684.4 MiB、leader VmHWM 2132.4–12372.9 MiB；单连接顺序查询 QPS 8.72–401.11、recall@100 0.6019–0.9950。§9.5 为未调参运行；§9.7 补充了 4 路构建 / 16 路并发的 HNSW 匹配重测，其中 GloVe 调参为 `m=32`、`ef_construction=128`，`ef_search=800` 时 recall 0.90313，并包含 Deep。
- **线程对齐重测（§9.7）**：两边 4 路构建、16 路查询并发。pgvector IVFFlat 构建 17.2–277.6 s、索引 521.8–3906.7 MiB；匹配 recall 下 QPS 32.68–379.77（recall 0.9709–0.9850）。LakeSoul 匹配运行构建 2.4–49.5 s、索引 151.7–1503.8 MiB；QPS 872.77–2290.13（recall 0.9517–0.9790）。HNSW 的匹配构建/查询表与 GloVe 调参配置见 §9.7。
- **FAISS IVFPQ 基线（§10）**：4 个 OpenMP 构建线程；查询为单进程 batch、16 个 OpenMP 线程（`--mode batch`），P99 为 100-query chunk-normalized；高 m（SIFT 128、GIST 960、GloVe 200、Deep 96，`nbits=8`）在相近 recall 下 QPS 755.12/36.46/342.59/730.40；构建 21.2–159.6 s、索引 130.0–991.3 MiB、构建 RSS 787.5–7456.1 MiB、匹配点搜索 RSS 277.5–1290.4 MiB。LakeSoul 同 recall 下 QPS 为其 1.2–37.2 倍，构建快 3.2–8.1 倍。

### 为什么 glove 的 batch QPS 不如 gist？

不是笔误，也不是维度更小就该更快。batch 的候选量由 `nprobe/nlist` 决定，而不是只看总行数：

- glove：nlist=1024、nprobe=512 → 探测 **50%** 的索引，每条约 **591k** 行候选；
- gist：nlist=256、nprobe=64 → 探测 **25%**，每条约 **250k** 行候选；
- 同一 `batch_nq=1000` 的对照实测：glove **723.7 QPS**（recall 0.9713）vs gist **1474.8 QPS**（recall 0.9789）——确认 glove 的 512 probes 是主因。

把 glove 的 nprobe 降到 64/128 后，batch QPS 立刻回到 1679–1880/1298–1443，代价是 recall 降到 0.8664/0.9148。

## 2. 环境与方法

### 2.1 环境

| 项目 | 取值 |
|---|---|
| CPU | KVM x86_64，16 vCPU，AVX2 + AVX-512 |
| 内存 | ~60 GiB，无 swap；非独占宿主机 |
| 存储 | MinIO `http://127.0.0.1:9000`，bucket `lakesoul-bench2`，path-style |
| 元数据 | PostgreSQL 14，`127.0.0.1:5432/lakesoul_bench` |
| L2 | `LAKESOUL_INDEX_SSD_BYTES=1GiB` |
| 入口 | `table.search`（single）/ native batch / datafusion SQL / pgwire |
| 索引 | deferred-only、显式 proof rebuild；小段 heap-read + mmap 有界 LRU 修复 |

### 2.2 数据集与配置（最新）

| 数据集 | 行数 | dim | 距离/归一化 | nlist | bits | probes | batch_nq |
|---|---:|---:|---|---:|---:|---|---:|
| deep-image-96 | 9,990,000 | 96 | IP / 是 | 1024 | 7 | 32、64 | 10000 |
| sift-128 | 1,000,000 | 128 | L2 / 否 | 256 | 7 | 64 | 10000 |
| glove-200 | 1,183,514 | 200 | IP / 是 | 1024 | 7 | **64、128（推荐）；512（参考）** | 10000 |
| gist-960 | 1,000,000 | 960 | L2 / 否 | 256 | 7 | 64 | 1000 |

### 2.3 配置参数与线程数

**运行语义**

| 参数 | 取值 | 说明 |
|---|---|---|
| 机器 | 16 vCPU / ~60 GiB / 无 swap | 非独占宿主机 |
| 表格式 | Vortex，`hash_bucket_num=4`，主键 `id` | 4 个 shard 并行单元 |
| 索引维护 | 自动（声明 `vector_index_columns` 即可，无旧策略属性） | 查询前显式 `build_table_index(rebuild=True)` / 全表 `rebuild_vector_index()`（发布 proof） |
| nlist / bits / sample_per_centroid | 见 2.2（deep/glove nlist=1024，sift/gist nlist=256；bits=7；sample_per_centroid 默认 64） | 构建参数 |
| nprobe | deep 32/64；sift 64；gist 64；glove 64/128/256/512 | 每个 label 固定一个 nprobe |
| top_k | 100 | 所有查询 |
| exact_overfetch | 1 | exact rerank 的候选倍数 |
| single 条数 | 20（§4.2 SIFT 复测 200，`BENCH_SINGLE_NQ=200`） | 含第一条冷查询，无隐藏 warmup |
| batch_nq | deep/sift/glove 10000；gist 1000 | 一次 native 调用 |
| batch 分位采样 | 每 100 条一组（`CHUNK_NQ=100`），在完整 timing 之后单独调用 | 不是单次 batch 内逐 query 延迟 |

**线程与进程**

| 组件 | 线程/并发 | 说明 |
|---|---|---|
| 基准主进程 | 1 个 supervisor | 顺序执行 dataset → API → rerank → nprobe |
| setup/build/query worker | 每个阶段独立子进程 | 每 label 新进程，独占 cache 目录 |
| Python 数值线程 | `OMP_NUM_THREADS=1`、`OPENBLAS_NUM_THREADS=1` | 避免 BLAS 线程干扰延迟测量 |
| native batch `parallelism` | 16（`BENCH_PARALLELISM` 默认） | `session.batch_search(..., parallelism=16)` |
| python/datafusion single | 逐条顺序调用 | 不并行发多条 query；单条内部使用 session 默认并行度 |
| pgwire 服务端 | `--worker-threads 4`，独立进程/连接 | benchmark 用自己的端口与 metrics 端口 |
| DataFusion SQL 路径 | session 默认 target partitions | 本页没有额外覆盖 DataFusion 线程配置 |

**缓存与环境变量**（每个 query label 重新设置）

| 变量 | 取值 |
|---|---|
| `LAKESOUL_INDEX_SSD_BYTES` | 1GiB（L2） |
| `LAKESOUL_CACHE` / `LAKESOUL_CACHE_SIZE` | 1 / 1GiB（LakeSoul 通用缓存，非向量索引/decoded-block 缓存） |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | 4GiB（当前默认是内部自适应预算，除非显式覆盖） |
| `LAKESOUL_VECTOR_EX_CODES` | 1 |
| `PYTHONPATH` | `python/src`（使用本机重建的扩展） |

**隔离与清理**：每个数据集单独一次运行，独立 scratch root、pgwire/metrics 端口；同一时间只跑一个性能任务；每个 label 使用 fresh 进程和空 cache（build-cache 的 index-cache 会复制进来作为预热）；运行后删除 PG 表、MinIO prefix 与本地 cache。

### 2.4 测量口径

- `top_k=100`；recall@100 对 HDF5 ground truth；
- **single**：20 条真实查询逐条 API 调用（§4.2 SIFT 复测为 200 条），报告 p50/p90/p99、QPS（含首条冷启动）；分位数按线性插值计算——20 条样本时 p99 接近最大值、易受首查冷启动影响，200 条样本时 p99 约对应第 3 大值，因此 §4.2 复测的 p99 与旧表不可直接比较；
- **batch**：一次 native 调用处理全部 query；QPS = nq / wall；p50/p90/p99 由 harness 按 chunk 归一化采样；
- 每次运行独立进程/scratch/端口；构建后立即跑查询，清理表与对象；
- 三个 API 各跑 index/exact；deep 跑 nprobe=32/64，glove 补充 64/128/256 nprobe 对照（index），gist 跑 64。

### 2.5 复现命令

```bash
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_bench?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test LAKESOUL_PG_PASSWORD=lakesoul_test
BENCH_SINGLE_NQ=20 BENCH_BATCH_NQ=10000 BENCH_PROBES=64,128 \
PYTHONPATH=python/src python/.venv/bin/python .bench/bench.py \
  --datasets glove --apis python datafusion pgwire --rerank index \
  --output-dir /tmp/bench/glove --scratch-root /tmp/nbatch-glove \
  --port 16644 --metrics-port 29192
```

每个数据集单独运行；deep 全量 9.99M 行，建议准备 ≥20 GiB 空闲磁盘和 30 GiB 内存余量。§4.2 的 SIFT 复测使用 `BENCH_SINGLE_NQ=200`（`--datasets sift --rerank index exact`），并在已执行当前 RBAC 初始化的元数据环境（复测时为 `55438/lakesoul_verify`）运行；其余配置与上面的命令相同。

## 3. 构建（最新代码）

显式 `build_table_index(rebuild=True)`（当前会发布 source proof）；单次构建、4 bucket：

| 数据集 | 行数 | nlist/bits | 构建 s | 构建 RSS MiB | 索引 MiB | 索引对象数 |
|---|---:|---|---:|---:|---:|---:|
| deep-image-96 | 9,990,000 | 1024/7 | 82.3 | 1132 | 1576.9 | 12 |
| gist-960 | 1,000,000 | 256/7 | 42.3 | 1260 | 899.1 | 12 |
| glove-200 | 1,183,514 | 1024/7 | 15.2 | 877 | 334.1 | 12 |
| sift-128 | 1,000,000 | 256/7 | 4.1 | 540 | 159.1 | 12 |

构建时间主要随维度增长；12 个对象为 4 个 hash bucket 的 pack/selector 等对象合计（实测值）。

## 4. 四数据集查询结果（最新）

本节各数据集的 `nlist`：deep-image-96 **1024**、glove-200 **1024**、sift-128 **256**、gist-960 **256**（与 §2.2 一致，各数据集小节标题也会标出）；表中的 `nprobe` 是在对应 `nlist` 下的探测数。

### 4.1 deep-image-96（9.99M 行，IP，nlist=1024）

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

### 4.2 sift-128（1M 行，L2，nlist=256）

> **2026-12-15 复测**：本表为当前分支 `df9a0a161` 的复测结果，`single` 使用 200 条（`BENCH_SINGLE_NQ=200`），其余配置同 §2.3（nlist=256、bits=7、nprobe=64、batch_nq=10000、L2=1GiB、`exact_overfetch=1`、hash bucket=4）。原 20 条样本中 python index 首查 714.4 ms，使 single QPS 23.85 < exact 32.45；复测首查 54.2 ms，index single QPS 306.33 > exact 52.39。与合并前 `a8dda4687` 的旧表相比，batch index QPS 约低 15–20%、exact batch 更高；配置未变，差异来自当前分支构建与共享宿主机状态。复测元数据为当前 RBAC 环境 `55438/lakesoul_verify`（5432/lakesoul_bench 缺少 vector ledger 权限，build 失败），pgwire 为 `test-fast` 构建；索引与查询数据仍在 MinIO `lakesoul-bench2`。p99 采用线性插值：旧表 20 条样本时 p99 接近最大值，python index 首查 714.4 ms 主导了旧 p99 583.45 ms；复测 200 条样本下 python index 仅 2/200 条 >10 ms，p99 为 3.79 ms；若只取复测前 20 条，index p99 仍为 49.32/62.24/45.77 ms。exact 仍有 10/200 条 >50 ms，python exact p99 165.09 ms。

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 2.86 | 3.12 | 3.79 | 306.33 | 0.9764 | 2266.03 | 0.50 | 0.52 | 0.55 | 0.9748 |
| python | exact | 64 | 10.85 | 23.00 | 165.09 | 52.39 | 0.9999 | 957.14 | 1.36 | 1.41 | 1.47 | 0.9997 |
| datafusion | index | 64 | 6.57 | 7.35 | 11.26 | 138.46 | 0.9764 | 2327.45 | 0.51 | 0.54 | 0.66 | 0.9748 |
| datafusion | exact | 64 | 19.92 | 23.11 | 28.21 | 47.10 | 0.9998 | 892.85 | 1.37 | 1.43 | 2.01 | 0.9997 |
| pgwire | index | 64 | 7.32 | 7.82 | 10.17 | 130.75 | 0.9764 | 1952.91 | 0.64 | 0.67 | 0.81 | 0.9748 |
| pgwire | exact | 64 | 25.51 | 29.21 | 40.77 | 37.26 | 0.9998 | 730.89 | 1.90 | 2.01 | 2.42 | 0.9997 |

### 4.3 glove-200（1.18M 行，IP，nlist=1024）

nprobe=64/128（推荐，index）对照：

| API | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| datafusion | 64 | 8.68 | 12.88 | 53.30 | 83.50 | 0.8745 | 1880.37 | 0.64 | 0.67 | 0.70 | 0.8664 |
| datafusion | 128 | 8.87 | 16.51 | 56.96 | 75.15 | 0.9260 | 1405.31 | 0.83 | 0.86 | 0.89 | 0.9148 |
| pgwire | 64 | 8.13 | 11.63 | 51.30 | 89.53 | 0.8745 | 1678.68 | 0.80 | 0.84 | 1.03 | 0.8664 |
| pgwire | 128 | 8.62 | 15.26 | 59.15 | 77.73 | 0.9260 | 1298.44 | 1.02 | 1.06 | 1.10 | 0.9148 |
| python | 256 | 6.11 | 17.89 | 81.96 | 78.9 | 0.9580 | 1015 | 1.06 | 1.11 | 1.14 | 0.9516 |
| python | 64 | 5.92 | 9.69 | 57.11 | 105.22 | 0.8745 | 1815.11 | 0.59 | 0.61 | 0.65 | 0.8664 |
| python | 128 | 6.02 | 13.66 | 64.43 | 89.38 | 0.9260 | 1443.06 | 0.81 | 0.86 | 1.03 | 0.9148 |

nprobe=512（历史参考，index + exact）：

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 512 | 7.07 | 19.87 | 106.52 | 68.17 | 0.9730 | 735.03 | 1.60 | 1.70 | 2.06 | 0.9719 |
| python | exact | 512 | 162.40 | 170.07 | 354.12 | 5.74 | 0.9945 | 132.08 | 16.71 | 16.99 | 17.50 | 0.9919 |
| datafusion | index | 512 | 11.22 | 23.22 | 104.74 | 55.21 | 0.9730 | 753.63 | 1.60 | 1.68 | 1.84 | 0.9719 |
| datafusion | exact | 512 | 49.77 | 62.70 | 264.42 | 15.75 | 0.9945 | 132.52 | 16.76 | 17.04 | 17.61 | 0.9919 |
| pgwire | index | 512 | 10.07 | 20.45 | 94.05 | 60.98 | 0.9730 | 701.54 | 1.79 | 1.86 | 1.94 | 0.9719 |
| pgwire | exact | 512 | 47.64 | 58.37 | 288.19 | 15.80 | 0.9945 | 133.42 | 16.55 | 16.73 | 17.17 | 0.9919 |

### 4.4 gist-960（1M 行，L2，nlist=256）

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.16 | 15.60 | 63.67 | 94.81 | 0.9805 | 1566.32 | 0.73 | 0.75 | 0.79 | 0.9789 |
| python | exact | 64 | 158.54 | 170.06 | 294.54 | 5.95 | 0.9995 | 42.61 | 51.75 | 52.16 | 52.50 | 0.9979 |
| datafusion | index | 64 | 9.43 | 20.60 | 61.91 | 68.39 | 0.9805 | 1690.07 | 0.84 | 0.89 | 0.91 | 0.9789 |
| datafusion | exact | 64 | 53.19 | 64.12 | 247.33 | 15.16 | 0.9990 | 42.71 | 52.03 | 52.85 | 53.57 | 0.9979 |
| pgwire | index | 64 | 8.07 | 18.31 | 59.04 | 76.81 | 0.9805 | 1560.14 | 1.31 | 1.34 | 1.40 | 0.9789 |
| pgwire | exact | 64 | 50.10 | 63.48 | 203.91 | 16.61 | 0.9990 | 43.98 | 50.64 | 51.57 | 51.87 | 0.9979 |

单独的 `top_k=10` 运行见 §4.5。

### 4.5 gist-960 top_k=10（MinIO 运行，补充测量；nlist=256）

本补充在完整 GIST-960 上测量常用的 `top_k=10` 设置，**表数据和索引对象全部存放在 MinIO**（`s3://lakesoul-bench2/...`），使用 Python API，数据集与索引配置同 §4.4：1,000,000 行、dim 960、L2、nlist=256、bits=7、nprobe=64、4 个 hash bucket、Vortex、L2=1GiB、`exact_overfetch=1`。运行日期 2026-12-15，16 vCPU / 60 GiB 共享宿主机，Python 扩展以 `test-fast` 构建，PostgreSQL 14 schema 位于 55438 端口。1M 行按 20 × 50k 提交（合计 63.6 s）；写入阶段只提交数据（deferred 维护下 `write_arrow` 不会内联构建向量索引）。随后 `rebuild_vector_index()` 耗时 16.6 s，构建查询所用的单一 proof-backed generation；索引 857 MiB（表 2.58 GiB）。测量口径与 native-batch harness 一致：20 次顺序单查（包含首次调用）、一次 1000-query 的 native batch，以及整批计时之后单独做 100-query chunk 采样得到 batch 分位数。

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall@10 | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall@10 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.25 | 17.60 | 57.92 | 96.55 | 0.9650 | 1704.87 | 0.66 | 0.67 | 0.68 | 0.9680 |
| python | exact | 64 | 52.04 | 78.26 | 295.98 | 14.44 | 1.0000 | 74.67 | 1.35 | 6.16 | 19.61 | 0.9980 |

- exact 的首次调用为 343.8 ms；exact batch 的 chunk 采样从首个 100 query 的 1961 ms 降到稳态约 133–177 ms。
- 与 §4.4 的 `top_k=100` MinIO 表相比，index recall@10 更低（0.9650/0.9680 vs 0.9805/0.9789），因为 top-10 与 top-100 recall 是不同指标；index 吞吐接近或略高（batch 1705 vs 1566 QPS；single 96.6 vs 94.8 QPS）。top-10 下 exact 更便宜（single p50 52.0 ms vs 158.5 ms；batch 74.7 vs 42.6 QPS），因为需要读取的候选 payload 行更少。

### 4.6 观察

- **API 入口差异**：同一数据集/参数下 python/datafusion/pgwire 的 index single QPS 与延迟在同一数量级；glove nprobe=128 时 batch QPS 分别为 1443/1405/1298，说明入口差异小于 nprobe 带来的差异。
- **glove 的 nprobe 选择**：64 追求吞吐（batch 1679–1880 QPS，recall 0.8664）；128 平衡（1298–1443 QPS，recall 0.9148）；256 较高召回（~1015 QPS，recall 0.9516）；512 高召回（701–754 QPS，recall 0.9719）。生产默认建议 128，按业务 recall 目标再调。
- **exact 的代价**：deep 的 exact batch 只有 ~38–40 QPS（每次候选回表 10M 行数据）；sift exact batch ~731–957（复测）、gist ~43、glove ~132–133。
- **p99 尖峰**：single p99 中 500–900 ms 的个别值来自进程首次冷启动（snapshot/segment 加载），不是稳态。
- **exact p99 的入口差异（SIFT 复测）**：python exact 的 p50 为 10.85 ms，低于 datafusion 的 19.92 ms，但 p99 为 165.09 ms，明显高于 datafusion 的 28.21 ms（pgwire 为 40.77 ms）。原因不是索引不同：python 的 id-only single 走 native batch 快路径（`_native_id_only_search` → `batch_search(nq=1, parallelism=1)`），前约 20 条明显偏高（最大 508.2/191.0/164.8 ms，表现为 payload 解码缓存预热），之后稳态更快、尾部更重；datafusion/pgwire 走 SQL/vector exec 路径，稳态约 20–28 ms、尾部更平（首条 195.7/178.9 ms）。三入口使用同一个索引与候选集，recall 一致（0.9998–0.9999）；p99 差异来自入口执行路径与冷启动尾部，而不是索引实现。
- **single 与 batch 的 recall**：同一设置下一致（single 的 20/200 条样本与 batch 的 10000 条样本会有采样差异；同一 query 的返回 ID 已验证一致）。


### 4.7 冷启动数据

本节的 `nlist` 同 §4 开头：deep-image-96/glove-200 为 1024，sift-128/gist-960 为 256。

`single` 的第 1 条调用包含：新进程/新 cache 下的 snapshot 解析、selector/segment 加载、首批 cluster 解码；`first_ms` 就是这第一条的延迟（没有隐藏 warmup）。batch 的第一次调用包含全部 query，不能直接作为“冷启动延迟”。

| 数据集 | rerank | first_ms（python / datafusion / pgwire） | 稳态 p50（python） | first / p50 |
|---|---|---:|---:|---:|
| deep-image-96（np=32） | index | 105.7 / 84.2 / 82.7 ms | 23.7 ms | 4.5× |
| deep-image-96（np=32） | exact | 999.2 / 1026.3 / 1069.2 ms | 65.1 ms | 15.4× |
| sift-128（np=64） | index | 54.2 / 69.3 / 52.9 ms | 2.86 ms | 18.9× |
| sift-128（np=64） | exact | 508.2 / 195.7 / 178.9 ms | 10.85 ms | 46.8× |
| glove-200（np=512） | index | 125.8 / 122.8 / 110.5 ms | 7.1 ms | 17.7× |
| glove-200（np=512） | exact | 394.9 / 310.5 / 339.7 ms | 162.4 ms | 2.4× |
| gist-960（np=64） | index | 73.1 / 68.9 / 66.9 ms | 5.2 ms | 14.1× |
| gist-960（np=64） | exact | 322.1 / 287.5 / 235.8 ms | 158.5 ms | 2.0× |

glove 不同 nprobe 的冷启动（python）：64 → 67.9 ms、128 → 75.6 ms、256 → 95.8 ms、512 → 125.8 ms（index）。

结论：

- index-only 冷启动一般在 **50–150 ms**；SIFT 复测三入口首条为 52.9–69.3 ms（python 54.2 ms），原 20 条运行中的 714 ms 首条离群值在 200 条复测中未再出现；
- exact 冷启动明显更高（**160–1069 ms**；SIFT 复测 178.9–508.2 ms）：候选召回后还要回表读取 payload，deep 10M 行最明显；
- 需要低延迟首查时调用 `table.warmup_vector_index(nprobe=...)` 预热，或复用已经服务过查询的 session/进程；
- 冷启动值受 OS page cache、宿主机负载和对象存储抖动影响较大，适合看数量级，不适合做严格横向比较。

## 5. 1000 轮 deferred upsert/compaction 长稳

SIFT 100k → 600k，1000 轮 ×（1500 upsert：1000 override + 500 append），自动统一维护 daemon，nlist=1024、nprobe=128、K=2、`shard_max_delta_ratio=0.1`；每 3 分钟周期 GC（`grace=0, keep_generations=1`）。该长跑使用的是现已禁用的直接向量 GC API；现在由统一 worker 的 registry 自动 GC 回收同样的旧 generation。

| 指标 | 结果 |
|---|---|
| 全程 recall | 0.9823–0.9909 |
| p50 / p99 中位 | 2.89 ms / 6.92 ms |
| 单轮写入中位 | 0.053 s |
| segK | 恒为 1 |
| 重训次数 | 46（约每 21 轮） |
| 周期 GC（历史直接回收） | 197 次 pass，回收 26,334 objects / **30.7 GB** |
| 桶体积 | 平台 240–880 MB；rebuild 后 815 MB；最终 GC 后 568 MB / 135 packs |
| after-rebuild / after-GC | p50 4.69/3.57 ms，p99 8.61/5.54 ms，recall 0.99 |
| auto-GC | 7,330 次 pass，objects_deleted=0（history 预算 + same-generation 排除） |
| maps 峰值 | 1,349（mmap 修复前同阶段 2.6–6.3 万） |

完整分位数、GC 日志与原始 JSON 由 benchmark 运行采集，原始文件归档在仓库外。

## 6. 缓存与 mmap（最新）

- L2 使用 `LAKESOUL_INDEX_SSD_BYTES=1GiB`；这些数据早于后续 cluster 元数据的 mmap 视图改造；
- 小段（≤1 MiB）直接读入内存，大段才 mmap；保留 mmap 数由 `LAKESOUL_SEGMENT_MAPPING_LIMIT`（默认 4096）限制。修复前每段一个永久 mmap，长跑会耗尽 `vm.max_map_count`（65530）导致无关分配失败；1000 轮长稳修复后 maps 峰值 1,349。
- 缓存设计详见[缓存设计](cache-design.md)。

## 7. 已知限制

1. **single 样本裁剪**：所有数据集 single 为 20 条，用于控制总运行时间；p50/p90/p99 是这 20 条样本的分位数，适合看趋势；
2. **exact 回表成本**：deep exact batch ~38–40 QPS，10M 行候选回表是结构性成本；
3. **冷启动**：single 第一条包含 snapshot/segment 加载，p99 中可见数百 ms 的离群值；需要低延迟首查时使用 `warmup_vector_index`；
4. **非独占环境**：宿主机有其他负载时 QPS 波动约 ±10%，batch/recall 更稳定；
5. **API 差异**：pgwire/datafusion 的 SQL 路径包含编码/传输/planning 成本；python native batch 是吞吐上限。

## 8. 原始数据

- 原始 benchmark JSON/JSONL 不提交到仓库，而是与 benchmark 运行一起归档；
- 本页的四数据集与 1000 轮长稳结果由仓库内保留的 bench 源码（`rust/lakesoul-datafusion/benches/` 下的 `vector_upsert_bench.rs`、`vector_rebuild_bench.rs`、`text_index_bench.rs`）产生；需要原始文件时重跑这些 bench 即可；
- §4.5 的 `top_k=10` 运行的数据和索引对象都在 MinIO，使用 Python API；其原始 JSON 同样随运行归档。
- 每组运行结束后都会清理 PG 表、MinIO prefix 与本地 cache。

## 9. 原生 pgvector 基线（PostgreSQL 扩展）

为给 LakeSoul 向量检索提供一个外部参照，本节在**原生 PostgreSQL + pgvector 扩展**上，对与 §2.2 相同的四个 HDF5 数据集做了单独测量。主体测量由 PostgreSQL 的 `ivfflat` 访问方法执行：**不是** LakeSoul 的 pgvector 兼容协议模式（`pgwire`），也不经过 LakeSoul 的 IVF+RaBitQ 索引或 L1/L2 缓存。主体表格覆盖 pgvector **IVFFlat**（`lists`/`probes` 与 §2.2 的 `nlist`/`nprobe` 口径对应）；§9.5 补充了一组未调参的 **HNSW** 运行（`m=16`、`ef_construction=64`、`ef_search=100/200/400`）。§9.1–§9.6 是探索性的顺序/串行基线；§9.7 是文章对比所用的线程对齐重测。

### 9.1 环境与测量口径

| 项目 | 取值 |
|---|---|
| PostgreSQL | 14.5（Docker 容器，PostgreSQL 官方 14.5 镜像） |
| pgvector | 0.8.0（源码编译安装，`CREATE EXTENSION vector`） |
| 机器 | 与 §2.1 同一 16 vCPU / ~60 GiB 共享宿主机；Python 客户端在宿主机，PostgreSQL 在容器内 |
| 服务端参数 | `shared_buffers=4GB`、`effective_cache_size=32GB`、`maintenance_work_mem=4GB`、`max_parallel_maintenance_workers=0`、`work_mem=64MB`、`random_page_cost=1.1` |
| 表结构 | `(id bigint PRIMARY KEY, embedding vector(dim))`；每个数据集单独一张表，binary COPY 装载，`ANALYZE` 后建索引 |
| 索引 | `USING ivfflat (embedding vector_l2_ops / vector_ip_ops) WITH (lists=N)`；`lists` 对应 LakeSoul 的 `nlist`，`probes` 对应 `nprobe` |
| 距离 | sift/gist：L2（`<->`）；glove/deep：训练与查询向量做 L2 归一化后 IP（`<#>`） |
| 查询 | 单连接、逐条顺序执行；每个 `lists × probes` 组取 HDF5 测试集前 **200** 条查询；`top_k=100`；无 warmup，第一条计入统计 |
| 会话设置 | `SET enable_seqscan=off; SET max_parallel_workers_per_gather=0; SET ivfflat.iterative_scan=off; SET ivfflat.probes=N`；`EXPLAIN` 确认所有组均使用 IVFFlat 索引 |
| 延迟 / QPS | 每条查询的 Python `psycopg` 客户端墙钟延迟，报告 p50/p90/p99；QPS = 200 / 200 条查询总墙钟 |
| Recall | recall@100，对 HDF5 `neighbors[:200, :100]` 计算平均交集比例 |
| 构建 RSS | `CREATE INDEX` 所在 PostgreSQL backend 的 `/proc/<pid>/status` 峰值 `VmHWM`，在容器内读取；包含该 backend 映射并驻留的 shared buffers 页，不含其他 backend、postmaster 与 OS page cache |
| 检索 RSS | 每个查询组新建 backend，执行 200 条查询后的 `VmHWM`；口径同上 |
| 构建时间 | `CREATE INDEX` 语句墙钟时间；不含装载、`ANALYZE` 和 `DROP INDEX` |
| 索引大小 | `pg_relation_size(index)` |

- §9.2/§9.3 的 QPS 是**单连接顺序单查**，属于历史串行基线，不是文章对比口径；§9.7 是 4 路构建 / 16 路查询的线程对齐重测。pgvector IVFFlat 保存全精度 float32 向量，也与 LakeSoul 的 IVF+RaBitQ 不是同一种索引结构。
- GIST-960 维度高、单条查询慢；为控制总运行时间，GIST 只完成了 `lists=256` 的 `probes=16/64` 两组（`lists=1024` 与 `probes=256` 未运行）。其余三个数据集均覆盖多个 `lists` 与 `probes` 组合。
- 装载（含建表，binary COPY）耗时：sift-128 9.0 s、gist-960 125.4 s、glove-200 25.0 s、deep-image-96 110.8 s；装载时间不计入构建耗时。

### 9.2 构建结果

| 数据集 | 行数 | dim | lists | 构建 s | 构建 RSS MiB | 索引 MiB |
|---|---:|---:|---:|---:|---:|---:|
| sift-128 | 1,000,000 | 128 | 256 | 35.1 | 2193 | 521.9 |
| sift-128 | 1,000,000 | 128 | 1024 | 135.7 | 2726 | 525.2 |
| gist-960 | 1,000,000 | 960 | 256 | 396.1 | 8157 | 3907.8 |
| glove-200 | 1,183,514 | 200 | 256 | 69.4 | 2458 | 1028.5 |
| glove-200 | 1,183,514 | 200 | 1024 | 238.4 | 3939 | 1031.8 |
| deep-image-96 | 9,990,000 | 96 | 256 | 262.9 | 6096 | 3903.4 |
| deep-image-96 | 9,990,000 | 96 | 1024 | 734.7 | 8308 | 3906.5 |

同一数据集的不同 `lists` 是两次独立的 `CREATE INDEX`（每次先 `DROP` 旧索引）；表只装载一次。`构建 RSS` 包含 PostgreSQL `shared_buffers` 驻留页，因此绝对值高于 LakeSoul 进程 RSS 口径（§3），两者不应当作同一指标直接相减。

### 9.3 检索结果

| 数据集 | lists | probes | QPS | p50 ms | p90 ms | p99 ms | recall@100 | 查询 RSS MiB |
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

每个组合 200 条查询，第一条计入统计；GIST 只有 `lists=256` 的 `probes=16/64` 两组；`查询 RSS` 为查询 backend 的 `VmHWM`，同样包含 `shared_buffers` 驻留页。

### 9.4 观察与限制

- **参数权衡与既有基准一致**：`probes` 增大，召回上升、延迟和 QPS 代价同步上升；`lists` 增大后，同一 `probes` 下实际扫描的候选比例（`probes/lists`）下降，延迟下降、召回也下降。SIFT 上 `lists=1024, probes=64`（扫描 6.25%）的 p50 为 40.30 ms、recall 0.9916，而 `lists=256, probes=64`（扫描 25%）为 118.33 ms、recall 0.9999；GloVe 上 `lists=1024, probes=64` 为 51.46 ms / 0.8629，`lists=256, probes=64` 为 210.01 ms / 0.9456，`lists=1024, probes=256`（25%）为 197.73 ms / 0.9629。
- **构建成本随维度、lists 与训练规模增长**：SIFT `lists=256 → 1024` 的构建时间从 35.1 s 增至 135.7 s，构建 RSS 从 2193 MiB 增至 2726 MiB，索引本身几乎相同（521.9 → 525.2 MiB）；GIST-960（1M 行、960 维）单次 `lists=256` 构建 396.1 s、构建 RSS 8157 MiB、索引 3907.8 MiB；GloVe `lists=256 → 1024` 构建 69.4 s → 238.4 s、RSS 2458 → 3939 MiB；Deep（9.99M×96）`lists=256` 构建 262.9 s、构建 RSS 6096 MiB、索引 3903.4 MiB，`lists=1024` 构建 734.7 s、构建 RSS 8308 MiB、索引 3906.5 MiB。
- **检索延迟主要由扫描量和向量维度决定**：在同一 25% 候选比例下，GIST-960（`lists=256, probes=64`，1M×960）p50 为 722.1 ms，GloVe-200（`lists=256, probes=64`，1.18M×200）为 210.0 ms；GIST 仅 6.25% 候选比例（`probes=16`）的 p50 209.8 ms 已接近 GloVe 25% 候选比例的 210.0 ms，960 维全精度向量扫描的成本非常明显。pgvector IVFFlat 的查询需要读取全精度 float32 向量，维度和候选量会直接转化为内存带宽/CPU 成本。
- **查询 RSS 与构建 RSS 都包含 shared buffers**：SIFT/GloVe 查询 backend 峰值约 1.0–1.4 GiB，Deep 与 GIST 约 3.9–4.1 GiB（9.99M 行或 960 维表与索引页驻留更多）；构建 RSS 更高，Deep 最高 8308 MiB、GIST 8157 MiB。该数字不是“索引本身占用”，也不能与 LakeSoul 的查询工作集预算（`LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`，默认内部自适应预算）直接对比。
- **Deep（9.99M×96）**：`lists=256, probes=32` 的 p50 为 568.72 ms、recall 0.9932；`lists=1024, probes=32` 为 136.84 ms / 0.9746；`lists=1024, probes=64` 为 266.53 ms / 0.9931；查询 RSS 约 3.9–4.1 GiB。行数虽为 9.99M，但 96 维向量较短，单查询延迟低于 GIST-960 的 722 ms 档。
- **与 LakeSoul §4 的关系**：在本节的单连接顺序单查口径下，原生 pgvector IVFFlat 的 p50 为几十到数百 ms；LakeSoul 在 §4 中同数据集的 index 路径是 ms 级，且支持 16 路批量查询（batch QPS 显著更高）。这主要来自算法与接口差异（全精度扫描 vs IVF+RaBitQ 压缩码、L1/L2 缓存、16 路批量执行、不同的内存/RSS 口径），不应解读为同一索引算法在相同条件下的速度比；pgvector 数据用于给出外部基线。
- **限制**：主体仅测 IVFFlat；§9.5 补充一组未调参的 HNSW 配置（`m=16`、`ef_construction=64`、`ef_search=100/200/400`），不是 HNSW 参数扫描或上限。GIST 为部分参数组；查询样本 200 条，分位数适合看趋势；运行在共享宿主机上，QPS 会受其他负载影响（±10% 量级）。原始 JSON 与运行脚本随本次运行归档在仓库外。§9.7 是单独用于文章对比的线程对齐重测。

### 9.5 HNSW 补充

为覆盖图索引路线，我们在同一 PostgreSQL 14.5 容器、同一宿主机与同一批四个 HDF5 数据集上，补充测了 pgvector 0.8.0 的 `hnsw` 访问方法。这组是**未调参**的单配置：`m=16`、`ef_construction=64`；构建使用 `max_parallel_maintenance_workers=4`（1 个 leader + 4 个 parallel workers）和 `maintenance_work_mem=8GB`；查询为单连接、`max_parallel_workers_per_gather=0`、`hnsw.iterative_scan=off`，`ef_search=100/200/400`，200 个 query，`top_k=100`，无预热、首条计入。构建时间为 `CREATE INDEX` 墙钟时间（不含装载、`ANALYZE` 和 `DROP INDEX`）；索引大小为 `pg_relation_size(index)`；查询延迟、QPS、recall@100 与查询 RSS 使用与 §9.1 相同的客户端和测量代码。HNSW 构建 RSS 给出两种口径：leader backend 的 `VmHWM`（与 IVFFlat 构建 RSS 同口径），以及 `CREATE INDEX` leader 与 4 个 parallel workers（共 5 个进程）的 `VmRSS` 采样峰值之和。后者会把共享内存页在多个进程中重复计入，是采样合计而非物理内存，不能与 IVFFlat 或 LakeSoul 的单进程 RSS 口径直接比较。

| 数据集 | 构建 s | leader VmHWM MiB | 5 进程 VmRSS 峰值 MiB | 索引 MiB |
|---|---:|---:|---:|---:|
| sift-128 | 136.0 | 2132.4 | 6689.0 | 782.2 |
| gist-960 | 896.5 | 8496.7 | 26267.7 | 7684.4 |
| glove-200 | 287.0 | 3046.7 | 8525.7 | 1320.9 |
| deep-image-96 | 3404.2 | 12372.9 | 61857.0 | 6609.4 |

| 数据集 | ef_search | QPS | p50 ms | p90 ms | p99 ms | recall@100 | 查询 RSS MiB |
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

说明：

- 构建配置与 IVFFlat 不同：HNSW 使用 4 个并行 worker 与 `maintenance_work_mem=8GB`，IVFFlat 基线使用 `max_parallel_maintenance_workers=0` 与 `maintenance_work_mem=4GB`；构建时间与 RSS 不是同配置对比。
- 每个数据集的三个 `ef_search` 组按 100 → 200 → 400 顺序运行。GIST、Deep 在 `ef_search=100` 的 QPS 低于 `ef_search=200`；这是首条 query 冷启动与共享主机波动下的原始测量结果。
- 在该 `m=16`/`ef_construction=64` 配置下，HNSW 的 recall@100 在 GIST 与 GloVe 上低于 IVFFlat，且所有数据集都低于 1.0。HNSW 召回对 `m`、`ef_construction`、`ef_search` 敏感；本次未调参，因此这些数字只代表这一组配置，不是 HNSW 上限。
- §9.5 表中是单连接顺序查询；§9.7 是文章对比所用的 4 路构建 / 16 路查询 HNSW 线程对齐重测。
- 原始 JSON 随运行归档在仓库外（`sift_hnsw.json`、`gist_hnsw.json`、`glove_hnsw.json`、`deep_hnsw.json`）。

### 9.6 复现要点

```sql
CREATE EXTENSION vector;
CREATE TABLE sift (id bigint PRIMARY KEY, embedding vector(128));
-- 通过 COPY ... FROM STDIN WITH (FORMAT BINARY) 装载 HDF5 训练集
CREATE INDEX sift_lists256 ON sift USING ivfflat (embedding vector_l2_ops) WITH (lists = 256);
SET enable_seqscan = off;
SET max_parallel_workers_per_gather = 0;
SET ivfflat.iterative_scan = off;
SET ivfflat.probes = 64;
SELECT id FROM sift ORDER BY embedding <-> $1 LIMIT 100;
```

服务端使用 §9.1 的参数启动；构建、查询和 RSS 采样口径见 §9.1。pgvector 0.8.0 的扩展 `.so` 与 SQL 由源码编译后安装到 PostgreSQL 14 容器中。

### 9.7 线程对齐重测：pgvector IVFFlat 与 LakeSoul 原始数据

§9.1–§9.6 是顺序/串行探索基线。文章对比使用线程对齐重测：**构建并行度 4**（LakeSoul 4 个 hash bucket；pgvector `max_parallel_maintenance_workers=4`、`maintenance_work_mem=8GB`，并给表设置 `parallel_workers=4`，实际拉起 1 个 leader + 4 个 parallel workers），**查询并发度 16**（LakeSoul `batch_search(parallelism=16)`；pgvector 16 个并发连接，每连接顺序查询）。pgvector 的 IVFFlat/HNSW index scan 不会被 PostgreSQL parallel workers 并行化（`EXPLAIN` 无 Gather；`max_parallel_workers_per_gather=0`），所以用 16 个连接对齐并发度。query 数与 LakeSoul 一致：SIFT/GloVe/Deep 10,000、GIST 1,000；`top_k=100`；无预热、首条计入；recall@100 基于全部 query。

原始 JSON 保存在 `.bench/pgvector-parallel16/`（运行脚本、README、`<dataset>_ivfflat.json`、`<dataset>_hnsw.json`）；LakeSoul 侧原始运行记录保存在 `.bench/pgvector-parallel16/lakesoul_single1000_final_summary.json`（`lakesoul-single1000-final`，16 路 batch；构建与查询来自同一运行）。LakeSoul 索引 MiB 由原始 `index_bytes / 1024²` 换算，和 pgvector 的 `pg_relation_size / 1024²` 统一为 MiB；§3 表中该列此前按十进制 MB 记录，必要时以本节换算值为准。

#### pgvector IVFFlat 构建（4 路并行）

| 数据集 | lists | 构建 s | leader VmHWM MiB | 5 进程 VmRSS 峰值 MiB | 索引 MiB | 表 MiB |
|---|---:|---:|---:|---:|---:|---:|
| sift-128 | 256 | 17.2 | 1357.3 | 2156.7 | 521.8 | 558.2 |
| gist-960 | 256 | 186.9 | 7895.7 | 12137.6 | 3907.8 | 4007.6 |
| glove-200 | 1024 | 109.9 | 2510.8 | 2541.3 | 1031.7 | 1027.6 |
| deep-image-96 | 1024 | 277.6 | 7926.2 | 6242.4 | 3906.7 | 4108.8 |

构建 RSS：leader VmHWM 和 5 进程 VmRSS 峰值（leader + 4 workers，每 200 ms 采样）；5 进程合计会把共享内存页重复计入，不能当作物理内存总量。Deep 的 leader VmHWM 在 workers 退出后升到 7926.2 MiB，故 5 进程峰值（6242.4 MiB）低于 leader 峰值。构建时间不含 load、`ANALYZE`、删旧索引。

#### pgvector IVFFlat 查询（16 路并发；固定 nlist，probes 扫描）

| 数据集 | lists | probes | QPS | p50 ms | p90 ms | p99 ms | recall@100 | 查询 RSS 单后端峰值 MiB | 16 后端合计 MiB |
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

查询 RSS 为 16 个查询 backend 的 VmHWM：单后端峰值和 16 后端合计；合计同样重复计入 shared buffers，不是物理内存总量。每个连接的查询顺序执行；QPS = 总 query 数 / 组墙钟时间；p50/p90/p99 聚合全部 query 延迟。GIST 每组的 query 数是 1,000，其余为 10,000。首条 query 计入，无预热。

#### LakeSoul 匹配运行（16 路 batch；构建与查询同 run）

| 数据集 | 构建 s | 构建 RSS MiB | 索引 MiB | nprobe | recall@100 | QPS | p50 ms | p90 ms | p99 ms | 查询 RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | 2.4 | 759.5 | 151.7 | 64 | 0.9748 | 2290.13 | 0.51 | 0.53 | 0.55 | 718.5 |
| gist-960 | 19.0 | 4065.3 | 857.4 | 64 | 0.9790 | 1357.50 | 0.89 | 0.91 | 0.91 | 1311.4 |
| glove-200 | 9.9 | 2183.6 | 318.6 | 256 | 0.9517 | 997.52 | 1.18 | 1.24 | 1.53 | 983.3 |
| deep-image-96 | 49.5 | 2220.7 | 1503.8 | 64 | 0.9697 | 872.77 | 1.98 | 2.14 | 2.41 | 3008.6 |

说明：LakeSoul 构建为 4 个 hash bucket 分片、显式 rebuild；查询为 Python `batch_search(parallelism=16)`。查询 RSS 为查询进程 RSS（单进程承载 16 路并行）。该运行的构建时间/构建 RSS 与 §3 的历史运行不同（§3 为不同批次/宿主机状态）；本节的构建与查询取自同一运行。文章 `index.md` 用相同 nlist 下与 LakeSoul recall 最接近的 pgvector probes 做对比：SIFT probes=16、GIST 32、GloVe 256、Deep 32；LakeSoul GloVe 使用 nprobe=256。

#### pgvector HNSW 构建（4 路并行；GloVe 另外做调参）

| 数据集 | m / ef_construction | 构建 s | leader VmHWM MiB | 5 进程 VmRSS 峰值 MiB | 索引 MiB |
|---|---|---:|---:|---:|---:|
| sift-128 | m=16, efc=64 | 140.3 | 2169.2 | 6869.1 | 782.1 |
| gist-960 | m=16, efc=64 | 890.5 | 8495.1 | 26643.1 | 7684.2 |
| glove-200 | m=16, efc=64（未调参） | 294.5 | 3173.5 | 8729.0 | 1320.9 |
| glove-200 | m=32, efc=128（调参） | 1003.8 | 3901.6 | 11623.5 | 1541.4 |
| deep-image-96 | m=16, efc=64 | 3318.5 | 12372.5 | 61856.2 | 6610.1 |

#### pgvector HNSW 查询（16 路并发；有效 ef_search 区间）

| 数据集 | m / ef_construction | ef_search | recall@100 | QPS | p50 ms | p90 ms | p99 ms | 查询 RSS 单后端峰值 MiB | 16 后端合计 MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | m=16, efc=64 | 100 | 0.93644 | 3074.87 | 4.54 | 8.09 | 12.56 | 1591.5 | 25363.9 |
| sift-128 | m=16, efc=64 | 200 | 0.97901 | 2221.22 | 6.19 | 11.18 | 16.85 | 1593.0 | 25393.8 |
| sift-128 | m=16, efc=64 | 400 | 0.99439 | 1620.22 | 8.91 | 14.30 | 21.77 | 1590.3 | 25373.6 |
| gist-960 | m=16, efc=64 | 100 | 0.73861 | 53.46 | 43.40 | 901.51 | 925.59 | 3605.9 | 57097.4 |
| gist-960 | m=16, efc=64 | 200 | 0.84466 | 144.13 | 29.72 | 695.15 | 864.74 | 4028.5 | 64181.2 |
| gist-960 | m=16, efc=64 | 400 | 0.91876 | 241.29 | 42.17 | 69.31 | 403.68 | 4159.5 | 66484.1 |
| glove-200 | m=16, efc=64（未调参） | 100 | 0.61549 | 1086.66 | 6.08 | 11.15 | 261.71 | 2912.2 | 46552.4 |
| glove-200 | m=16, efc=64（未调参） | 200 | 0.69961 | 1644.51 | 8.53 | 14.61 | 22.48 | 2938.1 | 46949.5 |
| glove-200 | m=16, efc=64（未调参） | 400 | 0.76446 | 1097.44 | 13.59 | 19.82 | 31.30 | 2944.1 | 47074.6 |
| glove-200 | m=32, efc=128（调参） | 100 | 0.73363 | 1954.29 | 7.45 | 10.22 | 17.71 | 2790.5 | 44562.3 |
| glove-200 | m=32, efc=128（调参） | 200 | 0.80204 | 1259.15 | 12.53 | 15.98 | 22.86 | 2809.6 | 44901.3 |
| glove-200 | m=32, efc=128（调参） | 400 | 0.85735 | 704.08 | 22.57 | 29.21 | 41.37 | 2816.9 | 45013.1 |
| glove-200 | m=32, efc=128（调参） | 800 | 0.90313 | 389.36 | 41.30 | 54.20 | 62.16 | 2821.5 | 45096.3 |
| deep-image-96 | m=16, efc=64 | 100 | 0.87153 | 75.35 | 23.43 | 901.77 | 958.18 | 4178.5 | 66852.6 |
| deep-image-96 | m=16, efc=64 | 200 | 0.93493 | 805.30 | 16.05 | 21.93 | 80.62 | 4179.2 | 66865.1 |
| deep-image-96 | m=16, efc=64 | 400 | 0.96996 | 606.57 | 26.02 | 34.52 | 46.79 | 4179.3 | 66868.8 |

注：

- HNSW 使用 `m=16`/`ef_construction=64`（GloVe 初始未调参）；GloVe 在该配置下 `ef_search=400` 的 recall 只有 0.76446，因此按调参要求用 `m=32`/`ef_construction=128` 重建并重测，`ef_search=800` 达到 recall 0.90313，满足 0.9 目标。未调参 GloVe 与调参 GloVe 的原始数据分别保存在 `glove_hnsw.json` 和 `glove_hnsw_m32_efc128.json`。
- 调参 GloVe 还跑了 `ef_search=1600/3200`，出现非单调异常回退（两组 recall 均为 0.35018、QPS 约 3.8k、p50 约 3.7 ms；低于 ef_search=100/800），疑似超出该环境 pgvector 0.8.0 的有效范围/回退，不纳入对比，原始数值保留在 `glove_hnsw_m32_efc128.json`。
- GIST/Deep 的 `ef_search=100` 组 QPS 低于更高 ef 组、p90/p99 长尾（GIST p90 901.5 ms、Deep p90 901.8 ms），是首条 query 冷启动与共享主机波动的原始结果。HNSW 未做完整参数扫描，不是上限。
- HNSW 构建 RSS 报告 leader VmHWM 与 5 进程 VmRSS 峰值合计（4 workers）；查询 RSS 报告单后端 VmHWM 与 16 后端合计；多进程/多后端合计会重复计入 shared buffers，不是物理内存总量。

## 10. FAISS IVFPQ 基线（4 路构建、16 路 batch 查询）

为补充第三方压缩索引参照，本节在四个 HDF5 数据集上测了 FAISS 的 `IndexIVFPQ`（`faiss-cpu 1.13.2`，CPU）。它和 LakeSoul、pgvector 使用相同的 nlist（SIFT/GIST 256，GloVe/Deep 1024）、相同的 query（SIFT/GloVe/Deep 10,000，GIST 1,000）、`top_k=100`、相同 ground truth 和 recall@100 口径；**逐个数据集顺序构建/查询**（SIFT → GIST → GloVe → Deep），每个数据集构建/查询完成后再跑下一个；全部完成后删除索引文件。

**构建口径**：4 个 OpenMP 线程（`OMP_NUM_THREADS=4` 且 `faiss.omp_set_num_threads(4)`）；每 200 ms 采样 `/proc/self/status`，最多观察到 5 个线程（main + 4 个 OpenMP worker）。构建时间为 `index.train` + `index.add` 墙钟，不含 HDF5 读取、索引写盘；训练使用完整 train 集（FAISS 默认 `max_points_per_centroid=256` 采样），`add` 全量行。构建和查询分两个独立进程；索引写入磁盘后由查询进程重新读入内存。构建 RSS 为构建进程 `VmHWM`；搜索 RSS 为查询进程 `VmHWM`（索引 + 测试向量 + 运行时），与 LakeSoul 的单进程查询 RSS 同口径，不是 pgvector 16 backend 合计。

**查询口径（batch，与 LakeSoul 对齐）**：单进程；调用前设置 `faiss.omp_set_num_threads(16)`；一次 `index.search(test_matrix, 100)` 提交整个 query batch，由 16 个 OpenMP 线程在调用内部并行。QPS 为总 query 数 / 完整 batch 墙钟；P50/P90/P99 在完整计时之后，再用 100-query chunk 单独调用，按 `chunk 墙钟 × 1000 / chunk query 数` 归一化后取分位数——这是 **chunk-normalized** 口径，与 LakeSoul batch 的 P99 相同，不是 batch 内部逐条 query 的 P99。旧的“16 个并发查询线程、每次 `index.search` 内部 OpenMP=1”连接式口径保存在 `*_search_connections.json`，用于对比调用模型；正文采用 batch 口径。

**m 的选择**：为让 PQ 码字节数接近 LakeSoul 7-bit RaBitQ 的索引体量并取得可比 recall，采用高 m：SIFT 128、GIST 960、GloVe 200、Deep 96（`nbits=8`，每维约 1 byte，另加 8-byte ID）。低 m pilot 的 recall 明显更低：SIFT m=32 在 nprobe 16–128 只有 0.765–0.774，m=64 为 0.888–0.903；GIST m=480 为 0.869–0.936。因此这里的 FAISS IVFPQ 是**高 m（接近逐维标量量化）**的配置，不是低比特强压缩点；原始 pilot 日志在 `.bench/faiss-ivfpq/pilots/`。低 m 的 recall 上限不足以和 LakeSoul/pgvector 做同 recall 对比。

### 10.1 构建与空间

| 数据集 | nlist | m | nbits | 构建线程（请求 / 实测最大） | train s | add s | 构建 s | 构建 RSS MiB | 索引 MiB |
|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| sift-128 | 256 | 128 | 8 | 4 / 5 | 8.65 | 12.51 | 21.2 | 787.5 | 130.0 |
| gist-960 | 256 | 960 | 8 | 4 / 5 | 60.63 | 93.36 | 154.0 | 5316.8 | 925.0 |
| glove-200 | 1024 | 200 | 8 | 4 / 5 | 41.79 | 32.59 | 74.4 | 1877.7 | 235.8 |
| deep-image-96 | 1024 | 96 | 8 | 4 / 5 | 22.81 | 136.83 | 159.6 | 7456.1 | 991.3 |

构建线程实测最多 5 个（main + 4 workers）；实际 CPU 时间 / 墙钟时间约 SIFT 3.5 核、GIST 3.5 核、GloVe 2.2 核、Deep 2.6 核，FAISS 的 train/add 内部并非每个阶段都能把 4 个线程跑满。索引大小为 `faiss.write_index` 文件大小（包含 8-byte IDs 与 centroids），换算为 MiB；与 LakeSoul/pgvector 的索引定义不同，不能按算法细节解释差异，只作为空间占用参照。

### 10.2 查询 QPS、延迟与搜索 RSS（batch、OpenMP=16）

| 数据集 | nlist | m | nprobe | recall@100 | QPS | p50 ms | p90 ms | p99 ms（chunk） | 搜索 RSS MiB |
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

说明：`nprobe` 依次增大，QPS 随之下降；GIST/Deep 的 1,000/10,000 query 数与其他系统一致。p50/p90/p99 为 100-query chunk 归一化采样（计时后单独调用），不是 batch 内部逐条延迟；与 LakeSoul batch 的采样方式相同。搜索 RSS 为单进程 `VmHWM`，索引常驻内存。

### 10.3 与 LakeSoul、pgvector 的相近 recall 对比

| 数据集 | FAISS m / nprobe | FAISS recall | FAISS QPS | LakeSoul nprobe | LakeSoul recall | LakeSoul QPS | LakeSoul / FAISS QPS | pgvector probes | pgvector recall | pgvector QPS |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sift-128 | m=128 / 64 | 0.97303 | 755.12 | 64 | 0.9748 | 2290.13 | 3.0× | 16 | 0.97093 | 379.77 |
| gist-960 | m=960 / 64 | 0.98134 | 36.46 | 64 | 0.9790 | 1357.50 | 37.2× | 32 | 0.98500 | 32.68 |
| glove-200 | m=200 / 256 | 0.95550 | 342.59 | 256 | 0.9517 | 997.52 | 2.9× | 256 | 0.96420 | 56.26 |
| deep-image-96 | m=96 / 32 | 0.96612 | 730.40 | 64 | 0.9697 | 872.77 | 1.2× | 32 | 0.97752 | 83.75 |

FAISS 的匹配点按同一 nlist 下与 LakeSoul recall 最接近的 nprobe 选取：SIFT nprobe=64、GIST 64、GloVe 256、Deep 32；两边 recall 差 0.0018–0.0038。SIFT 的 nprobe=128 与 64 的 recall 只差 0.00008（0.97311 vs 0.97303），这里取 QPS 更高的 nprobe=64；若取 128，FAISS QPS 为 391.29、LakeSoul/FAISS 约 5.9×，结论方向不变。LakeSoul 在相近 recall 下 QPS 是 FAISS 的 **1.2–37.2 倍**；FAISS 的 QPS 高于 pgvector（SIFT 约 2.0 倍、GIST 约 1.1 倍、GloVe 约 6.1 倍、Deep 约 8.7 倍），索引也远小于 pgvector。作为交换，FAISS 的构建耗时是 LakeSoul 的 3.2–9.0 倍（21.2–159.6 s 对 2.4–49.5 s）；索引体积与 LakeSoul 接近（FAISS 为 LakeSoul 的 0.66–1.08 倍；即 LakeSoul 在 SIFT/GloVe/Deep 上为 FAISS 的 1.17–1.52 倍，GIST 上为 0.93 倍）；构建 RSS 从略低到约 3.4 倍（Deep 7456.1 对 2220.7 MiB）；搜索 RSS 低于 LakeSoul（277.5–1290.4 MiB 对 718.5–3008.6 MiB），因为 FAISS 索引常驻单进程且没有 LakeSoul 的缓存/解码工作集。

P99 方面：LakeSoul 与 FAISS batch 都是 chunk-normalized；pgvector/HNSW 是逐条 P99。在 3/4 数据集 LakeSoul 更低，Deep 上 FAISS 为 1.60 ms、LakeSoul 为 2.41 ms；因此文章把 P99 标注为混合口径，不把它当作与 pgvector/HNSW 完全同统计量的比较。

FAISS IVFPQ 的结论是：在“相近 recall + 相近索引体积”口径下，它是比 pgvector 更强的压缩检索基线（尤其是 SIFT/GloVe/Deep 的 QPS），但 LakeSoul 仍以更快的构建、更高的 QPS 和原生湖仓语义胜出；这一点在 Deep 上最接近（LakeSoul QPS 仅 1.2 倍），在 GIST 上差距最大（37.2 倍）。

原始 JSON 与脚本：`.bench/faiss-ivfpq/`（`<dataset>_build.json`、`<dataset>_search_batch.json`（正文口径）、`<dataset>_search_connections.json`（旧的 16 线程 × OpenMP=1 连接式口径）、`bench.py`、`pilots/`、`README.md`）。
