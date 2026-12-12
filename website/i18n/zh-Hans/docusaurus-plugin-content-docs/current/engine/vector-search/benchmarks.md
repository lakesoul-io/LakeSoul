---
sidebar_position: 5
sidebar_label: 性能基准
---

# 向量索引性能基准（2026-12 最新）

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页是 LakeSoul 向量索引**当前代码**的实测结果，更新到 2026-12：包含四数据集查询基准（python/datafusion/pgwire × index/exact、single/batch、p50/p90/p99/recall/QPS）、最新构建耗时、1000 轮 deferred upsert/compaction 长稳、单条查询 exact 兜底的根因修复，以及缓存/mmap 修复。

配置方法见[配置](configuration.md)，接口见 [API 参考](api.md)，架构见[架构与缓存](architecture.md)、[缓存设计](cache-design.md)，维护语义见 [Upsert 与 Compaction](upsert-compaction.md)，索引构建见 [IVF-RaBitQ 构建优化](ivf-rabitq-build.md)。

> **口径说明（重要）**：本页数据来自 deferred-only 表 + 显式 proof rebuild；single 只跑 **20 条**（原 200 条），batch 为单次 native 调用（nq 见各表）；single 延迟是逐条真实 API 调用的 p50/p90/p99，batch 的 p50/p90/p99 是 harness 的 chunk-normalized 采样，不是单次调用总耗时。旧版页面中 200 条 single / 200 条 batch 的数据属于历史口径，不能与本页直接比较；历史原始数据仍保留在 git 历史与结果文档中。

## 1. 最新结论摘要

| 数据集 | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| deep | index | 32 | 23.72 | 31.00 | 92.14 | 37.5 | 0.9645 | 1136 | 1.20 | 0.9535 |
| deep | index | 64 | 27.90 | 50.92 | 131.66 | 28.4 | 0.9730 | 1053 | 1.46 | 0.9695 |
| deep | exact | 32 | 65.05 | 77.78 | 824.94 | 8.9 | 0.9850 | 39 | 60.23 | 0.9707 |
| deep | exact | 64 | 68.34 | 96.38 | 819.74 | 8.6 | 0.9975 | 39 | 60.62 | 0.9902 |
| sift | index | 64 | 5.49 | 8.26 | 583.45 | 23.8 | 0.9700 | 2762 | 0.41 | 0.9747 |
| sift | exact | 64 | 21.76 | 25.21 | 169.99 | 32.4 | 1.0000 | 318 | 6.88 | 0.9997 |
| glove | index | 512 | 7.07 | 19.87 | 106.52 | 68.2 | 0.9730 | 735 | 1.60 | 0.9719 |
| glove | exact | 512 | 162.40 | 170.07 | 354.12 | 5.7 | 0.9945 | 132 | 16.71 | 0.9919 |
| gist | index | 64 | 5.16 | 15.60 | 63.67 | 94.8 | 0.9805 | 1566 | 0.73 | 0.9789 |
| gist | exact | 64 | 158.54 | 170.06 | 294.54 | 5.9 | 0.9995 | 43 | 51.75 | 0.9979 |

要点：

- **index 查询已全面进入 ms 级**：SIFT single p50 5.2–5.5 ms、glove 7.1–11.2 ms、gist 5.2–9.4 ms；deep（9.99M×96）22.8–29.9 ms。batch QPS：sift 2389–2850、glove 701–754、gist 1560–1690、deep 990–1145。
- **exact 是候选回表成本**：single p50 21–162 ms（SIFT 21–24 ms；deep 64–72 ms；glove/gist 因 dim/行数回表更高，约 48–162 ms），batch QPS 38–318；exact recall 接近 1.0。
- **python/datafusion/pgwire 三个入口数量级一致**，同一数据集/参数下的差异主要来自入口编码与冷启动，不是索引差异。
- **1000 轮 deferred upsert/compaction**：recall 0.9823–0.9909、p50 中位 2.89 ms、segK 恒为 1、46 次重训；周期显式 GC 回收 26,334 objects / 30.7 GB，桶 240–880 MB。
- **单条查询修复**：此前 deferred 表上单条 `rerank=index` 会退化成 exact 全表扫描（SIFT p50 1357 ms、deep ~12 s、RSS 10–14 GB）；修复后 SIFT **5.49 ms**、deep **23.7 ms**、RSS **~3 GB**（见 §7）。

## 2. 环境与方法

### 2.1 环境

| 项目 | 取值 |
|---|---|
| CPU | KVM x86_64，16 vCPU，AVX2 + AVX-512 |
| 内存 | ~60 GiB，无 swap；非独占宿主机 |
| 存储 | MinIO `http://127.0.0.1:9000`，bucket `lakesoul-bench2`，path-style |
| 元数据 | PostgreSQL 14，`127.0.0.1:5432/lakesoul_bench` |
| L1 | `LAKESOUL_VECTOR_MEMORY_BYTES=512MiB` |
| L2 | `LAKESOUL_INDEX_SSD_BYTES=1GiB` |
| 入口 | `table.search`（single）/ native batch / datafusion SQL / pgwire |
| 索引 | deferred-only、显式 proof rebuild；小段 heap-read + mmap 有界 LRU 修复 |

### 2.2 数据集与配置（最新）

| 数据集 | 行数 | dim | 距离/归一化 | nlist | bits | probes | batch_nq |
|---|---:|---:|---|---:|---:|---|---:|
| deep-image-96 | 9,990,000 | 96 | IP / 是 | 1024 | 7 | 32、64 | 10000 |
| sift-128 | 1,000,000 | 128 | L2 / 否 | 256 | 7 | 64 | 10000 |
| glove-200 | 1,183,514 | 200 | IP / 是 | 1024 | 7 | 512 | 10000 |
| gist-960 | 1,000,000 | 960 | L2 / 否 | 256 | 7 | 64 | 1000 |

### 2.3 测量口径

- `top_k=100`；recall@100 对 HDF5 ground truth；
- **single**：20 条真实查询逐条 API 调用，报告 p50/p90/p99、QPS（含首条冷启动）；
- **batch**：一次 native 调用处理全部 query；QPS = nq / wall；p50/p90/p99 由 harness 按 chunk 归一化采样；
- 每次运行独立进程/scratch/端口；构建后立即跑查询，清理表与对象；
- 三个 API 各跑 index/exact；deep 跑 nprobe=32/64，其余数据集跑各自默认 probes。

### 2.4 复现命令

```bash
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_bench?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test LAKESOUL_PG_PASSWORD=lakesoul_test
BENCH_SINGLE_NQ=20 BENCH_BATCH_NQ=10000 \
PYTHONPATH=python/src python/.venv/bin/python .bench/bench.py \
  --datasets sift --apis python datafusion pgwire --rerank index exact \
  --output-dir /tmp/bench/sift --scratch-root /tmp/nbatch-sift \
  --port 16644 --metrics-port 29192
```

每个数据集单独运行；deep 全量 9.99M 行，建议准备 ≥20 GiB 空闲磁盘和 30 GiB 内存余量。

## 3. 构建（最新代码）

显式 `build_table_index(rebuild=True)`（当前会发布 source proof）；单次构建、4 bucket：

| 数据集 | 行数 | nlist/bits | 构建 s | 构建 RSS MiB | 索引 MiB | 索引对象数 |
|---|---:|---|---:|---:|---:|---:|
| deep-image-96 | 9,990,000 | 1024/7 | 82.3 | 1132 | 1576.9 | 12 |
| gist-960 | 1,000,000 | 256/7 | 42.3 | 1260 | 899.1 | 12 |
| glove-200 | 1,183,514 | 1024/7 | 15.2 | 877 | 334.1 | 12 |
| sift-128 | 1,000,000 | 256/7 | 4.1 | 540 | 159.1 | 12 |

构建时间主要随维度增长；索引对象数 12 为 4 个 hash bucket 的 pack/selector 等对象合计（实测值）。旧页面的 nlist×bits 扫描（2026-12-09）是历史口径，结论仍可参考：`total_bits=7` 是通用折中，bits 1–9 的召回/体积曲线见结果文档的历史参数扫描章节。

## 4. 四数据集查询结果（最新）

### 4.1 deep-image-96（9.99M 行，IP）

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

### 4.2 sift-128（1M 行，L2）

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.49 | 8.26 | 583.45 | 23.85 | 0.9700 | 2761.93 | 0.41 | 0.45 | 0.50 | 0.9747 |
| python | exact | 64 | 21.76 | 25.21 | 169.99 | 32.45 | 1.0000 | 317.73 | 6.88 | 7.06 | 7.22 | 0.9997 |
| datafusion | index | 64 | 5.23 | 7.39 | 56.77 | 109.62 | 0.9700 | 2849.88 | 0.42 | 0.45 | 0.47 | 0.9747 |
| datafusion | exact | 64 | 21.20 | 25.54 | 149.42 | 34.49 | 0.9995 | 316.89 | 6.92 | 7.06 | 7.18 | 0.9997 |
| pgwire | index | 64 | 5.24 | 7.28 | 44.91 | 125.38 | 0.9700 | 2389.03 | 0.49 | 0.53 | 0.64 | 0.9747 |
| pgwire | exact | 64 | 23.59 | 27.79 | 134.99 | 33.05 | 1.0000 | 316.50 | 6.94 | 7.11 | 7.20 | 0.9997 |

### 4.3 glove-200（1.18M 行，IP）

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 512 | 7.07 | 19.87 | 106.52 | 68.17 | 0.9730 | 735.03 | 1.60 | 1.70 | 2.06 | 0.9719 |
| python | exact | 512 | 162.40 | 170.07 | 354.12 | 5.74 | 0.9945 | 132.08 | 16.71 | 16.99 | 17.50 | 0.9919 |
| datafusion | index | 512 | 11.22 | 23.22 | 104.74 | 55.21 | 0.9730 | 753.63 | 1.60 | 1.68 | 1.84 | 0.9719 |
| datafusion | exact | 512 | 49.77 | 62.70 | 264.42 | 15.75 | 0.9945 | 132.52 | 16.76 | 17.04 | 17.61 | 0.9919 |
| pgwire | index | 512 | 10.07 | 20.45 | 94.05 | 60.98 | 0.9730 | 701.54 | 1.79 | 1.86 | 1.94 | 0.9719 |
| pgwire | exact | 512 | 47.64 | 58.37 | 288.19 | 15.80 | 0.9945 | 133.42 | 16.55 | 16.73 | 17.17 | 0.9919 |

### 4.4 gist-960（1M 行，L2）

| API | rerank | nprobe | single p50 ms | single p90 ms | single p99 ms | single QPS | single recall | batch QPS | batch p50 ms | batch p90 ms | batch p99 ms | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.16 | 15.60 | 63.67 | 94.81 | 0.9805 | 1566.32 | 0.73 | 0.75 | 0.79 | 0.9789 |
| python | exact | 64 | 158.54 | 170.06 | 294.54 | 5.95 | 0.9995 | 42.61 | 51.75 | 52.16 | 52.50 | 0.9979 |
| datafusion | index | 64 | 9.43 | 20.60 | 61.91 | 68.39 | 0.9805 | 1690.07 | 0.84 | 0.89 | 0.91 | 0.9789 |
| datafusion | exact | 64 | 53.19 | 64.12 | 247.33 | 15.16 | 0.9990 | 42.71 | 52.03 | 52.85 | 53.57 | 0.9979 |
| pgwire | index | 64 | 8.07 | 18.31 | 59.04 | 76.81 | 0.9805 | 1560.14 | 1.31 | 1.34 | 1.40 | 0.9789 |
| pgwire | exact | 64 | 50.10 | 63.48 | 203.91 | 16.61 | 0.9990 | 43.98 | 50.64 | 51.57 | 51.87 | 0.9979 |

### 4.5 观察

- **API 入口差异**：python index single QPS 23.9–125.4、datafusion 28.6–109.6、pgwire 28.3–125.4（随数据集/参数变化）；同 recall 下数量级一致。GloVe/gist 的 python single QPS 含首次 cold call（单条延迟高），稳态看 p50。
- **exact 的代价**：deep 的 exact batch 只有 ~38–40 QPS（每次候选回表 10M 行数据）；sift exact batch ~317、gist ~43、glove ~132–133。需要精确重排时优先缩小 candidates/overfetch。
- **p99 尖峰**：single p99 中 500–900 ms 的个别值来自进程首次冷启动（snapshot/segment 加载），不是稳态；稳态 p90 通常在 10–50 ms。
- **single 与 batch 的 recall**：同一设置下一致（single 的 20 条样本与 batch 的 10000 条样本会有采样差异；同一 query 的返回 ID 已验证一致）。

## 5. 1000 轮 deferred upsert/compaction 长稳

SIFT 100k → 600k，1000 轮 ×（1500 upsert：1000 override + 500 append），deferred + balanced daemon，nlist=1024、nprobe=128、K=2、`shard_max_delta_ratio=0.1`；每 3 分钟周期显式 GC（`grace=0, keep_generations=1`）。

| 指标 | 结果 |
|---|---|
| 全程 recall | 0.9823–0.9909 |
| p50 / p99 中位 | 2.89 ms / 6.92 ms |
| 单轮写入中位 | 0.053 s |
| segK | 恒为 1 |
| 重训次数 | 46（约每 21 轮） |
| 周期显式 GC | 197 次 pass，回收 26,334 objects / **30.7 GB** |
| 桶体积 | 平台 240–880 MB；rebuild 后 815 MB；最终 GC 后 568 MB / 135 packs |
| after-rebuild / after-GC | p50 4.69/3.57 ms，p99 8.61/5.54 ms，recall 0.99 |
| auto-GC | 7,330 次 pass，objects_deleted=0（history 预算 + same-generation 排除） |
| maps 峰值 | 1,349（mmap 修复前同阶段 2.6–6.3 万） |

完整分位数、GC 日志与 JSON 见结果文档 §67.5 与 `vector_upsert_bench_artifacts/sift_1000r_deferred_fixed.json`。

## 6. 单条查询 exact 兜底的根因与修复（2026-12）

**现象**：deferred/balanced 表上单条 `rerank=index` 不走索引。修复前 SIFT single p50 **1357 ms / recall 1.0**（exact 全表）；deep single **~12 s**、query worker RSS **10–14 GB**；而 batch SIFT 2546 QPS。

**根因**：

1. Python 显式 build 走 per-shard legacy builder，没有写 `index_source_snapshot`，balanced 表的 verified_source_mode 取不到 proof，退 `build_configs(search=false)` 全量 MOR 精确扫描；
2. Rust rebuild 在 capture proof 之后又 bump 了一次 epoch，table guard 变化使已发布 proof 被判 stale；
3. Python `search` 只有 SQL 路径，单条无法复用 native N=1 快路径；
4. planner 对 `CAST(vec AS List(Float64))` 的 IP 形态本身可 pushdown（已补回归测试），不是规则问题。

**修复**（`b1f0b3de1`、`3c42a0d5f`）：显式 rebuild 改走 Rust proof-publishing rebuild（单次 epoch bump）；Python `search` 在纯 `id` 投影、无 filter/pinned snapshot 时直接走 native `batch_search`（N=1），其余语义自动回退 SQL；补充 planner cast/IP 和 Python 端到端回归测试。

| 指标 | 修复前 | 修复后 |
|---|---:|---:|
| SIFT single index p50 / recall | 1357 ms / 1.0000 | **5.49 ms / 0.9700** |
| deep single index p50 | ~12 s | **23.7 ms** |
| deep query worker RSS | 10–14 GB | **~3.0 GB** |
| SIFT batch QPS | 2546 | 2762 |
| 显式 rebuild 后 proof | 0 行 | 4 行（每 shard 1 条） |

## 7. 缓存与 mmap（最新）

- L1 `LAKESOUL_VECTOR_MEMORY_BYTES=512MiB`（本页），L2 `LAKESOUL_INDEX_SSD_BYTES=1GiB`；
- 小段（≤1 MiB）直接读入内存，大段才 mmap；保留 mmap 数由 `LAKESOUL_SEGMENT_MAPPING_LIMIT`（默认 4096）限制。修复前每段一个永久 mmap，长跑会耗尽 `vm.max_map_count`（65530）导致无关分配失败；1000 轮长稳修复后 maps 峰值 1,349。
- 缓存设计详见[缓存设计](cache-design.md)。

## 8. 已知限制

1. **single 样本裁剪**：deep/sift/glove/gist 的 single 均为 20 条（原 200），是为了控制 exact 兜底耗时；p50/p90/p99 已足够看趋势，但不要与旧页面 200 条数据直接比较；
2. **exact 回表成本**：deep exact batch ~38–40 QPS，10M 行候选回表是结构性成本；
3. **冷启动**：single 第一条包含 snapshot/segment 加载，p99 中可见数百 ms 的离群值；需要低延迟首查时使用 `warmup_vector_index`；
4. **非独占环境**：宿主机有其他负载时 QPS 波动约 ±10%，batch/recall 更稳定；
5. **API 差异**：pgwire/datafusion 的 SQL 路径包含编码/传输/planning 成本；python native batch 是吞吐上限。

## 9. 原始数据

- 四数据集：`rust/lakesoul-datafusion/benches/vector_upsert_bench_artifacts/dataset_benchmarks_20261212/`（`deep/sift/glove/gist.jsonl`、`manifest.json`、`summary.json`）；
- 1000 轮长稳：同目录 `sift_1000r_deferred_fixed.json`，分析见 `benches/vector_cluster_local_maintenance_results_20261209.md` §67.5/§67.8/§67.9；
- 每组运行后已清理 PG 表、MinIO prefix 与本地 cache；原始 JSONL 保留在仓库 artifacts 目录。

### 历史数据

2026-12-09 及更早的 nlist×bits 扫描、nprobe 扫描、L1/L2 缓存扫描、pgwire 单查、Cluster 局部维护原型等数据是**旧 harness（200 single / 200–1000 batch、inline 时代）**的结果，保留在 git 历史和结果文档中，不与本页混用。
