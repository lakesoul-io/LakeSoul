---
sidebar_position: 8
sidebar_label: 性能基准
---

# 文本索引 Benchmark

LakeSoul 的全文检索基于 **倒排索引**（Tantivy），随数据写入增量维护。每次写入都会在数据文件之外生成不可变的索引 *delta*；compaction 将它们合并成新的 split，并清除被删除行的索引项。检索时先取每个 split 的 BM25 top-k，按主键合并候选，再对候选行的当前文本做**精确校验**后才返回。本文记录用于量化该行为的 benchmark 套件、在真实检索语料上的实测结果，以及每个实验的结论。

> **版本说明**：T1–T7 是此前在本地 NVMe 上完成的场景矩阵（100K/2M 文档子集，32 核），用于分析更新、重建、分词器和 SQL/网关路径。2026-12 对查询主键列解析、构建删除路径和 bundle 上传做了优化，并按生产表路径重测了端到端 Python scan / DataFusion SQL（真实 MinIO，主表 1 shard，4-bucket 对照）；详见 [T8 端到端复测](#t8--2026-12-端到端复测python-scan--datafusion-sqlminio)。两轮实验的机器、数据规模和访问路径不同，T1–T7 的绝对延迟不能直接横向比较。

Benchmark 由一个自包含的 Rust 场景执行器
（`rust/lakesoul-datafusion/benches/text_index_bench.rs`）实现，由
`script/benchmark/text/run.sh` 编排，数据准备在
`script/benchmark/text/download.py`，出图在
`script/benchmark/text/plot.py`，网关场景在
`script/benchmark/text/gateway_bench.py`。

## Benchmark 回答的问题

| # | 实验 | 回答的问题 |
|---|------|-----------|
| **T1** | 重建策略 × 更新模式 | 追加、同主键重写、删除、主题漂移会不会让检索退化？什么时候重建 shard 才划算？ |
| **T2** | 全新构建 | 分词器（`jieba` / `default` / `en_stem`）、位置索引与原文存储如何影响构建速度、索引大小与质量？构建如何扩展到百万级文档？ |
| **T3** | 重建触发 | 生产环境的漂移触发条件何时命中？漂移能否预测质量下降？ |
| **T4** | 按索引状态检索 | 全新索引、含累积 delta 的索引、刚重建的索引，在候选数扫描下的延迟与召回差异？ |
| **T5** | Shard 数量 | 索引拆分到更多 shard 后，构建时间与查询延迟的代价是什么？ |
| **T6** | 端到端 DataFusion SQL | 通过 SQL 路径写入的吞吐，以及 `text_match` + `text_score` 查询延迟如何？ |
| **T7** | 端到端 ES 网关 | 通过 Elasticsearch 兼容 HTTP API 的批量写入与 `_search` 表现如何？ |
| **T8** | 端到端复测（Python scan / DataFusion SQL） | 经 Python SDK 写入并构建索引后，Python 有序 scan 与 DataFusion SQL 的真实端到端延迟、QPS、构建/RSS 及一致性如何？旧引擎级结果作为附录对照。 |

## 测试环境

| 项目 | 值 |
|------|----|
| 机器 | Linux，32 核 CPU，62 GB 内存，本地 NVMe SSD |
| 构建 | `cargo bench` release，16 个工作线程 |
| 存储 | 本地文件系统；表数据为 Parquet，每个 hash bucket 一个文件 |
| 分词器 | 除专门对比外均为 `jieba` |
| 索引配置 | `with_positions = true`，`stored = false` |
| 检索 | BM25，按分数全局 top-k，开启精确校验，每 shard 100 个候选 |
| 指标 | 基于数据集 qrels 的 nDCG@10、Recall@100、MRR@10；以及相对精确单索引 BM25 基线的 Recall@10 |
| 随机种子 | 42（固定，负载确定） |

### 数据集

| 数据集 | 文档数 | 有标注查询 | 用途 |
|--------|-------:|-----------:|------|
| SciFact (BEIR) | 5,183 | 339 | 冒烟测试（`run.sh quick`） |
| MS MARCO | 8.8M | 7,437 dev | 英文主实验；取 100K/300K/1M/2M 文档子集 |
| T2Retrieval | 118,605 | 22,812 dev | 中文实验（取前 100K 文档） |

`download.py` 将数据流式转换为 `corpus.jsonl` / `queries.jsonl` /
`qrels.tsv`（来自 Hugging Face 的 MTEB 镜像），Rust 执行器本身不访问网络。执行器会把 qrels 限制在已加载子集内的文档上，并只评估在子集内至少有一个已标注文档的查询，使子集上的指标仍然有意义（MS MARCO 100K 子集中有 34 个查询带标注）。

## Benchmark 的工作方式

### 负载

增量实验使用 **100,000 篇基础文档** 和 **10 轮 × 10,000 篇更新**。每轮把新文档写成 LakeSoul 数据文件，然后以新文件加表内活跃文件调用生产环境的 `auto_build_text_index` 策略，与一次写入提交完全一致。

### 更新模式

| 模式 | 说明 |
|------|------|
| `append` | 新主键——语料增长。 |
| `rewrite` | 用新文本重写已有主键——语料规模不变，索引累积新版本。 |
| `delete` | 删除此前写入的文档（CDC 墓碑）——语料收缩。 |
| `topic-shift` | 新文档取自语料中不同主题区域——词汇逐渐偏离查询。 |

### 重建策略

| 策略 | 行为 |
|------|------|
| `none` | 只做增量 delta（`rebuild_mode: "none"`）。 |
| `auto@r` | 生产策略：当 shard 的 `delta / base` 文档比超过 `max_delta_ratio = r` 时重建。 |
| `periodic (3)` | 增量维护，每 3 轮强制重建一次。 |
| `always` | 每轮强制重建（成本上界）。 |

`periodic` 与 `always` 也通过同一 `auto_build_text_index` 调用（把 `max_delta_ratio` 设得极小）表达，因此测量的是同一条代码路径。

### 指标

- **nDCG@10 / MRR@10 / Recall@100**：基于当前活跃行对应 qrels 的检索质量。
- **Recall@10 vs 精确 BM25**：索引结果与「同一批活跃行上的精确单索引 BM25」的一致度；低于 100% 说明候选有损失，等于 100% 说明索引排序与精确 BM25 排序一致。
- **p50 / p95 / p99、QPS**：走生产 scan 路径的查询延迟与吞吐。
- **构建/更新时间**：全新构建、单次增量索引维护、单次重建的墙钟时间；用 **docs/s** 归一化。
- **峰值 RSS**：进程峰值内存（`VmHWM`）。
- **bytes/doc 与索引大小**：`_text_index/` 下的 bundle 字节数。
- **漂移信号**：shard catalog 的 `delta / base` 文档比。
- **丢弃的陈旧候选（dropped stale）**：被精确校验丢弃的候选数。

## 结果

### T1 — 重建策略 × 更新模式

**目标**：确认增量维护的文本索引是否会随版本累积而质量下降，以及能否用更便宜的策略代替重建。

**方法**：100K 基础 + 10 × 10K 更新，每轮都基于 qrels 测质量（相对精确 BM25 的 recall@10 与 nDCG@10）。

| 策略 | 重建次数 | 索引维护耗时（总计） | 最低 recall@10 vs BM25 | 最终 nDCG@10 | 最终 recall@100 | 索引大小 |
|------|--------:|---------------------:|-----------------------:|-------------:|----------------:|--------:|
| `none` | 0 | 1.3 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `auto@1.0` | 0 | 1.2 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `auto@2.0` | 0 | 1.3 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `auto@0.5` | 1 | 3.6 s | 100.0% | 0.337 | 82.4% | 56 MB |
| `auto@0.25` | 2 | 7.7 s | 100.0% | 0.336 | 82.4% | 77 MB |
| `periodic (3)` | 3 | 9.2 s | 100.0% | 0.336 | 82.4% | 98 MB |
| `always` | 5 | 13.5 s | 100.0% | 0.336 | 82.4% | 141 MB |

十轮共 100K 文档的增量索引维护总计只花 **约 1.3 s**；一次重建约 2.5 s 与 33 MB。重建**并不会**提升检索质量：增量索引始终与精确 BM25 排序一致（相对基线 recall@10 100%），因为校验会用当前文本重查每个候选。默认策略 `auto@1.0` 在该负载下从不触发，也不产生任何成本；更激进的策略带来 3–10 倍的维护成本和 2–4 倍的磁盘占用，却让 nDCG@10 略降——重建后文档统计量变小，反而损失了质量。

**更新模式（auto@1.0）：**

| 模式 | 重建次数 | 索引维护耗时（总计） | 最低 recall@10 vs BM25 | 最终 nDCG@10 | 最终 recall@100 | 索引大小 |
|------|--------:|---------------------:|-----------------------:|-------------:|----------------:|--------:|
| `append` | 0 | 1.2 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `rewrite` | 0 | 1.2 s | 100.0% | 0.378 | 82.4% | 34 MB |
| `topic-shift` | 0 | 1.2 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `delete` | 0 | 0.0 s | 90.6% | 0.644 | 82.4% | 33 MB |

追加、同主键重写与主题漂移全程不丢候选。只有删除模式出现回落（最后一轮 90.6%：此时 90% 的语料已被删除，每个查询的 100 个候选中约 89 个是被校验丢弃的陈旧版本）；批量删除后做一次重建可以清掉这些条目、恢复完整候选余量。注意 nDCG 随语料缩小而升高——干扰文档变少，BM25 本身变简单了。

![T1 策略与成本](/img/text-benchmark/t1_msmarco_policy_recall_cost.png)

### T2 — 全新构建

**分词器、位置与原文存储（MS MARCO 100K）：**

| 分词器 | 位置 | 存储原文 | 构建 docs/s | bytes/doc | 构建耗时 | nDCG@10 | Recall@100 | p50 |
|--------|------|---------|------------:|----------:|--------:|--------:|-----------:|----:|
| `jieba` | 是 | 否 | 39,921 | 343.2 | 2.5 s | 0.350 | 82.4% | 8.1 ms |
| `jieba` | 否 | 否 | 44,526 | 227.1 | 2.2 s | 0.350 | 82.4% | 9.2 ms |
| `jieba` | 是 | 是 | 34,496 | 535.1 | 2.9 s | 0.350 | 82.4% | 8.0 ms |
| `default` | 是 | 否 | 93,087 | 269.7 | 1.1 s | 0.354 | 85.3% | 7.3 ms |
| `default` | 否 | 否 | 79,027 | 215.9 | 1.3 s | 0.354 | 85.3% | 7.5 ms |
| `en_stem` | 是 | 否 | 44,747 | 261.3 | 2.2 s | **0.368** | 82.4% | 8.4 ms |
| `en_stem` | 否 | 否 | 48,904 | 208.5 | 2.0 s | **0.368** | 82.4% | 8.4 ms |

- 英文质量最好的是 `en_stem`（nDCG 0.368，`default` 0.354、`jieba` 0.350），构建比 `default` 慢 30–50%。
- **位置索引**占索引体积的 15–30%，用于短语查询；只需要词项匹配时可以关闭。
- **存储原文**每篇约 190 字节，对检索路径没有收益（校验文本来自数据文件）；除非客户端直接从索引读原文，否则应关闭。
- `jieba` 处理英文要付分词成本却没有质量收益——分词器应按语言选择。

**中文（T2Retrieval，前 100K 文档）：**

| 分词器 | 构建耗时 | docs/s | bytes/doc | nDCG@10 | Recall@100 | p50 | QPS |
|--------|--------:|-------:|----------:|--------:|-----------:|----:|----:|
| `jieba` | 20.1 s | 4,968 | 2,497 | **0.642** | **80.5%** | 29.9 ms | 30 |
| `default` | 42.4 s | 2,356 | 2,760 | 0.016 | 1.6% | 0.9 ms | 397 |

中文必须使用 `jieba`：`default` 会把整段连续中文当成一个词项，几乎匹配不到东西（它更快只是因为这种超长词项的索引与检索都便宜）。

**规模扩展（MS MARCO，`jieba` + 位置）：**

| 文档数 | 构建耗时 | docs/s | 数据写入 | bytes/doc | 索引大小 | 峰值 RSS | nDCG@10 | Recall@100 | p50 | QPS |
|-------:|--------:|-------:|--------:|----------:|--------:|--------:|--------:|-----------:|----:|----:|
| 100,000 | 2.5 s | 39,921 | 0.3 s | 343.2 | 33 MB | 552 MB | 0.350 | 82.4% | 8.1 ms | 94 |
| 300,000 | 9.0 s | 33,262 | 0.8 s | 338.8 | 97 MB | 1.3 GB | 0.279 | 76.5% | 9.7 ms | 72 |
| 1,000,000 | 30.3 s | 32,953 | 1.9 s | 334.4 | 319 MB | 3.4 GB | 0.202 | 67.6% | 12.1 ms | 45 |
| 2,000,000 | 63.3 s | 31,605 | 3.6 s | 332.7 | 635 MB | 6.9 GB | 0.190 | 58.8% | 17.1 ms | 26 |

索引稳定在每篇 300 字节出头（约为原始 Parquet 文本的三分之一）；构建时间与内存线性增长（2M 文档 63 s、峰值 6.9 GB）。检索延迟从 100K 到 2M 翻倍。质量随语料增大而下降是因为 MS MARCO 的标注相对更大的文档池更稀疏——索引没有丢候选（相对精确 BM25 的 recall@10 始终 100%）。

![T2 参数矩阵](/img/text-benchmark/t2_params_matrix.png)

![T2 构建规模](/img/text-benchmark/t2_msmarco_scaling.png)

### T3 — 重建触发

**目标**：生产环境的漂移信号何时触发？它能否预测质量下降？

| 模式 | 首次 `delta/base >= 1.0` 的轮次 | 实际重建轮次 |
|------|-------------------------------:|------------:|
| `append` | 10 | — |
| `rewrite` | 10 | — |
| `topic-shift` | 10 | — |

每轮 10% 增长时，**写入量**比值到第 10 轮才到达 1.0（shard 内 100K base + 100K delta），本轮结束时还没有超过默认阈值，因此没有触发重建。该比值统计的是写入文档数：`rewrite` 和 `delete` 的活跃语料不增长，比值却同样累积，`topic-shift` 改变词汇但完全不改变比值。对文本索引而言这是一个**成本启发式**（约束 delta 构建量），而不是质量警报：精确校验让检索质量与索引陈旧程度无关。

![T3 漂移与重建](/img/text-benchmark/t3_msmarco_trigger.png)

### T4 — 按索引状态检索

**目标**：在全新索引、累积三轮 delta 的索引、刚重建的索引三种状态下，扫描每 shard 候选数，测读路径。

三种状态都是 130,000 活跃文档：`fresh`（一次构建）、`delta`（100K 基础 + 30K 追加，7 个 split）、`rebuilt`（同一批数据经生产重建，1 个 split）。

| 状态 | 候选/shard | Recall@10 vs 精确 BM25 | Recall@100 | p50 | QPS | 校验 |
|------|----------:|-----------------------:|-----------:|----:|----:|-----:|
| fresh | 10 | 100.0% | 61.8% | 4.7 ms | 196 | 3.3 ms |
| fresh | 20 | 100.0% | 73.5% | 4.5 ms | 220 | 3.3 ms |
| fresh | 40 | 100.0% | 73.5% | 5.2 ms | 186 | 3.8 ms |
| fresh | **100** | 100.0% | 82.4% | 8.2 ms | 126 | 5.7 ms |
| fresh | 200 | 100.0% | 82.4% | 12.5 ms | 82 | 9.1 ms |
| delta | 10 | 100.0% | 61.8% | 4.5 ms | 196 | 3.0 ms |
| delta | 100 | 100.0% | 82.4% | 8.5 ms | 114 | 5.7 ms |
| delta | 200 | 100.0% | 82.4% | 13.0 ms | 74 | 8.3 ms |
| rebuilt | 10 | 100.0% | 58.8% | 5.0 ms | 188 | 3.3 ms |
| rebuilt | 100 | 100.0% | 82.4% | 8.5 ms | 117 | 6.0 ms |
| rebuilt | 200 | 100.0% | 82.4% | 16.7 ms | 64 | 11.3 ms |
| fresh，关闭校验 | 100 | 100.0% | 82.4% | **2.6 ms** | 335 | — |

- 在**任意**候选数下索引排序都与精确 BM25 一致（候选数取 10 时 recall@10 vs 精确 BM25 仍为 100%）：BM25 排序足够局部化，按 split 取 top-k 再合并即可复现。
- Recall@100 在约 100 个候选时饱和，正好是生产默认值；取 200 没有收益，延迟却多约 50%。
- 校验每查询 3–6 ms（对扫描到的候选行重建一个内存小索引），但能让陈旧的索引项对客户端不可见；关闭后查询快 3 倍。只有在陈旧命中可接受时才应关闭。
- 刚重建的索引检索**并不更快**（本例略慢）：一次重建的价值在于压缩 split、清除已删除条目的索引项，而不是加速查询。

![T4 索引状态](/img/text-benchmark/t4_msmarco_search_states.png)

![T4 校验开销](/img/text-benchmark/t4_msmarco_verify_cost.png)

### T5 — Shard 数量

**目标**：同样 100K 文档分布到 1、4、16、64 个 shard（hash bucket），每 shard 100 候选，测构建与检索。

| Shards | 构建耗时 | docs/s | 索引大小 | Splits | nDCG@10 | Recall@100 | p50 | QPS |
|-------:|--------:|-------:|--------:|-------:|--------:|-----------:|----:|----:|
| 1 | 2.8 s | 36,163 | 33 MB | 1 | 0.350 | 82.4% | 9.6 ms | 100 |
| 4 | 2.9 s | 34,903 | 37 MB | 4 | 0.352 | 82.4% | 21.1 ms | 44 |
| 16 | 4.2 s | 24,049 | 41 MB | 16 | 0.314 | 82.4% | 67.9 ms | 14 |
| 64 | 22.9 s | 4,371 | 45 MB | 64 | 0.319 | 82.4% | 236.8 ms | 4 |

查询延迟几乎随 shard 数线性增长——每个 shard 都要检索、取候选并校验，候选预算还按 shard 数倍增（每 shard 100）。64 个 shard 时构建吞吐骤降，因为每个 shard 有独立 writer，Tantivy 的索引开销按 split 计。按 split 的 BM25 统计量还让合并排序略偏（nDCG 0.314–0.352 对单 shard 的 0.350）。shard 数按写入并行度取尽可能少；分片不是加速检索的手段。

![T5 Shard 数量](/img/text-benchmark/t5_msmarco_shards.png)

### T6 — 端到端 DataFusion SQL

**目标**：走生产写入与查询路径（Spark 风格 SQL）：`INSERT` 基础与增量批次，然后用 `text_index_columns` 表选项声明索引，执行
`SELECT ... WHERE text_match(content, '...') ORDER BY text_score(content, '...') DESC LIMIT 10`。

| 测量项 | 值 |
|--------|----|
| 基础写入（100K 行） | 3.4 s（29,101 行/s） |
| 增量写入（10K 行） | 0.16 s / 0.14 s |
| 查询 p50 / QPS | 117.7 ms / 8.4 |
| nDCG@10 / Recall@100 | 0.350 / 82.4% |
| 规划器是否使用索引 | 是（用 `EXPLAIN` 验证） |

SQL 路径的质量与 scan API 一致，但延迟约为其 14 倍（117 ms 对 8 ms），因为每次查询都要经过完整的 DataFusion 计划与批处理管线，而不是 scan API 的直接候选路径。对延迟敏感的客户端应用 scan API 取分，用 SQL 做过滤/连接。

![T6 SQL](/img/text-benchmark/t6_sql.png)

### T7 — ES 兼容网关

**目标**：通过 HTTP 驱动 Elasticsearch 兼容网关：批量写入 20K 篇 MS MARCO 文档，执行 `match` 检索，再做两轮各 2,000 篇重写并复测。

| 测量项 | 值 |
|--------|----|
| 批量写入 | 1,161 docs/s（20,000 篇 17.2 s） |
| 检索 p50 / QPS | 347 ms / 3.3 |
| nDCG@10 / Recall@100 | 0.604 / 85.7% |
| 重写第 1 轮 | 2,000 篇，1,271 docs/s；质量不变 |
| 重写第 2 轮 | 2,000 篇，1,240 docs/s；质量不变 |

后续的网关优化又复测了同样的 20K/4-bucket 配置：批量写入约 1.0–1.2K docs/s、检索 p50 约 0.42 s（存在运行间波动）；[网关性能调参](../../connectors/elasticsearch-gateway.md#性能调参)中记录的 1 bucket 配置写入约 2.9K docs/s、检索 p50 约 76 ms；开启网关的延迟索引维护（deferred）后同一张表写入约 12.9K docs/s，后台追平后检索 p50 约 46 ms。质量与引擎一致（带标注的 MS MARCO 子集较小，因此绝对 nDCG 高于全语料）。每次 HTTP 写入与检索都要付 merge-on-read 加索引维护的成本，默认 4 个 bucket 的布局又把检索延迟按 shard 数放大；网关面向 WeKnora 类客户端的兼容性，而不是延迟优化端点。

![T7 网关](/img/text-benchmark/t7_gateway.png)

### T8 — 2026-12 端到端复测：Python scan / DataFusion SQL（MinIO）

> **口径说明**：此前 T8 直接调用 `lakesoul-text` 的 `PreparedTextIndex`/`write_split`（crate 级 harness），只衡量索引引擎内部路径，不能代表生产端到端延迟。本版按真实表路径重测：Python SDK 流式写入数据到 MinIO 并调用 `build_text_index()`；查询走 Python 有序 scan 与 DataFusion SQL，二者查同一张表、同一份索引。随后对查询执行链做了修复，并在满足精确覆盖条件时启用 index-only 快路径；旧引擎级结果保留在文末附录。

**口径**：

- 表数据和 `.split` 都存放在真实 MinIO（bucket `lakesoul-text-bm25-bench`，前缀 `rootcause-20261221/`）。
- `hash_bucket_num=1`，与旧引擎级/单索引基线口径一致；SDK 默认 4，4-bucket 对照见下。
- 构建：Python `write_arrow` 流式写入（`auto_build_index=False`）后调用 `build_text_index()`；分别记录写数据和索引构建耗时，峰值为进程 `VmHWM`。
- 查询：top-100；Python 有序 scan 使用 `text_search_order_by=true`、`text_search_limit=100`、`columns=("id",)`；DataFusion SQL 使用 `SELECT id ... WHERE text_match(body, q) ORDER BY text_score(body, q) DESC LIMIT 100`。两者每 bucket 候选预算均为 `max(10 × 100, 100) = 1000`；单线程顺序查询；warmup 20 条；每个入口独立进程；cgroup `CPUQuota=1600%` / `MemoryMax=48G`，jemalloc。
- 查询集：SciFact（300/300）、TREC-COVID（50/50）使用全部评估查询；T2Retrieval、MS MARCO、mMARCO 使用 100 条等距采样（`stride:100/22812`、`stride:100/6980`、`stride:100/6980`），质量指标仅代表采样集。
- 精确覆盖 index-only 快路径：当有序查询只投影主键/分数、单个 split 覆盖当前 bucket 全部活动文件、索引 header 与表分词器配置一致、无待应用 mutation 且没有额外过滤时，直接由索引返回候选 PK 与 BM25 分数。SQL 中投影 `text_score(...)` 会把文本列带进 scan 投影，因此走精确校验；上表 SQL 延迟仅投影 `id`，Python scan 在 `columns=("id",)` 或 `columns=("id", "__lakesoul_text_score")` 时满足快路径条件。CDC 表还要求 split 由 CDC 可见行构建（`cdc_visibility_complete=true`）并记录匹配的 `cdc_change_column`：CDC 写会从完整活动快照重建受影响的 `(partition, bucket)` shard，并在 merge-on-read 后过滤 delete 墓碑；无剩余文档时仍发布覆盖完整活动文件的空 split。旧格式/增量多 split 索引、用其他 change column 构建的 CDC split、索引滞后、payload 投影和额外谓词回退到 merge-on-read + 精确校验读路径。

**构建（Python SDK，1 shard，真实 MinIO）**：

| 数据集 | 文档数 | 写数据 (s) | 构建索引 (s) | 总计 (s) | 构建峰值 RSS (MiB) |
|---|---:|---:|---:|---:|---:|
| SciFact | 5,183 | 0.32 | 0.23 | 0.55 | 226.6 |
| TREC-COVID | 171,332 | 6.98 | 3.24 | 10.22 | 705.7 |
| T2Retrieval | 118,605 | 8.35 | 20.43 | 28.79 | 913.9 |
| MS MARCO | 8,841,823 | 92.18 | 94.14 | 186.32 | 6,204.5 |
| mMARCO | 8,841,823 | 96.77 | 239.99 | 336.76 | 5,536.4 |

**查询延迟（top-100，1 shard，快路径；查询语法修复后）**：

| 数据集 | 延迟查询数 | 优化前 scan p50 / QPS | 优化前 SQL p50 / QPS | 最终 scan p50 / QPS | 最终 SQL p50 / QPS | 集合/顺序一致 |
|---|---:|---|---|---|---|---:|
| SciFact | 300 全查询 | 58.13 / 16.96 | 69.48 / 14.28 | **6.93 / 142.7** | **7.35 / 135.6** | 300/300 全部 |
| TREC-COVID | 50 全查询 | 250.80 / 3.97 | 248.84 / 3.79 | **12.70 / 75.8** | **13.15 / 74.0** | 50/50 全部 |
| T2Retrieval | 100 采样 | 536.08 / 1.84 | 531.11 / 1.86 | **7.94 / 120.4** | **8.10 / 120.7** | 100/100 全部 |
| MS MARCO | 100 采样 | 1,761.83 / 0.57 | 1,598.55 / 0.62 | **19.69 / 42.3** | **20.30 / 41.5** | 100/100 全部 |
| mMARCO | 100 采样 | 1,771.34 / 0.56 | 1,581.02 / 0.62 | **13.66 / 62.9** | **14.38 / 61.6** | 100/100 全部 |

T2Retrieval/MS MARCO/mMARCO 的延迟仍为 100 条采样；质量得分见下表，均为全查询集。

**质量得分（全查询，查询语法修复后）**：

| 数据集 | 查询数 | nDCG@10 | MRR@10 | Recall@10 | Recall@100 | 对比其他方法（最佳 nDCG） |
|---|---:|---:|---:|---:|---:|---|
| SciFact（1b） | 300 | **0.661084** | 0.627037 | 0.790944 | **0.889222** | bm25s 0.662213（-0.0011）；Recall@100 高于三种基线 |
| SciFact（4b） | 300 | **0.660019** | 0.627249 | 0.785111 | 0.889222 | 与 1b 的差异来自按 shard 的 BM25 统计量 |
| TREC-COVID | 50 | **0.570176** | 0.810833 | 0.015966 | 0.097368 | Lucene 0.573483（-0.0033）；Tantivy 0.568486（+0.0017） |
| T2Retrieval | 22,812 | **0.626140** | 0.777706 | 0.611616 | 0.790229 | bm25s 0.629801（-0.0037）；Tantivy 0.624300（+0.0018） |
| MS MARCO | 6,980 | **0.220687** | 0.177003 | 0.368350 | 0.625251 | bm25s 0.222503（-0.0018）；Tantivy 0.221119（-0.0004） |
| mMARCO | 6,980 | **0.146956** | 0.118067 | 0.246347 | 0.469210 | Lucene 0.153082（-0.0061）；Tantivy 0.142494（+0.0045） |

**4-bucket 对照（SDK 默认 shard 数）**：

| 数据集 | 优化前 scan p50 | 优化前 SQL p50 | 最终 scan p50 / QPS | 最终 SQL p50 / QPS | 集合/顺序一致 |
|---|---:|---:|---|---|---:|
| SciFact 4b | 177.50 ms | 90.32 ms | **22.75 ms / 43.5** | **12.91 ms / 76.4** | 300/300 全部 |
| TREC-COVID 4b | 274.87 ms | 138.75 ms | 未纳入本次快路径复测 | 未纳入 | - |

SciFact 4b 的质量得分为 nDCG@10 0.660019、Recall@100 0.889222。

**中间对照（校验/SQL 修复后、index-only 之前）**：SciFact 1b 为 27.79 / 31.23 ms，SciFact 4b 为 58.62 / 33.18 ms，TREC-COVID 为 295.06 / 286.13 ms，T2Retrieval 为 479.07 / 472.16 ms；说明直接分词校验与 SQL 修复降低了一部分成本，但回表仍是主成本，index-only 才把延迟降到 8–20 ms 量级。

**根因与修复**：

1. **每批候选校验重建临时 Tantivy 索引**。旧 `matching_ids` 调用 `matching_scores_with`，为候选行创建内存 writer、提交后再查。自然语言查询实际是 analyzer 词项 OR；修复后普通 OR 查询直接分词匹配，显式 Tantivy 语法保留原解析路径并复用 analyzer。消融：1000 行时 SciFact 7.51 ms vs 30.49 ms、T2Retrieval 71.93 ms vs 192.72 ms（ID 一致）。
2. **回表与候选预算占主成本**。TREC-COVID 在快路径前的阶段探针中，`read_ms` 约 270–295 ms，验证约 0.8–29 ms，排序 < 0.5 ms。只优化校验不足以接近引擎级，必须消除回表。
3. **SQL 残余 `text_match` 分词器不一致**。旧 SQL 物理计划中的残余 `FilterExec` 使用 2 参数默认 `jieba`，而表配置是 `default`；SciFact 的 9 条含 `-`/`+` 的查询因此少行（同一查询 2 参数匹配 1046 行、4 参数表配置匹配 1174 行）。修复：逻辑下推规则把残余 `text_match` 改写为表配置 analyzer；有序且只有该精确 `text_match` 时去掉重复 `FilterExec`。
4. **SQL 投影未裁剪**：旧文本 scan 忽略 projection，`SELECT id` 实际返回 `id, body`；现已裁剪并补充回归。
5. **Python metadata pool 与 lease 生命周期**：进程级 catalog 曾在每次查询的临时 Tokio runtime 上初始化 bb8 pool，空结果后 runtime 销毁导致后续查询超时；现将 catalog 绑定到 `GLOBAL_RUNTIME`。`OneReader`/同步 reader 在正常读取、构造失败、`start()` 失败与 stream 析构路径上都进入 `GLOBAL_RUNTIME` 再释放索引租约；SQL 文本执行器也在读取结束后进入 `GLOBAL_RUNTIME` 再丢弃 reader。回归测试直接查询 `index_lease` 表断言租约行已删除。
6. **缺少可信覆盖证明**：快路径要求精确文件覆盖、analyzer 配置一致、无待应用 mutation；CDC 表还要求 CDC 可见构建证明，且证明记录的 change column 必须与当前表属性一致。CDC 全量重建现在会携带该身份，包括全删除 shard 发布的覆盖空 split；旧格式/其他 change column 的 CDC 索引、增量 CDC 索引、payload 投影与额外过滤仍走精确校验回退。
7. **自然语言查询被误判为显式语法（质量根因）**：旧 `has_query_syntax` 把任意 `-`、`+`、括号、冒号、`*` 等字符都切到 QueryParser；修复后只有明确语法形式才走查询解析器。证据与全查询得分见下。

**质量得分修复（2026-12-21）**：

旧入口的触发比例为 SciFact 131/300、TREC-COVID 40/50、T2Retrieval 144/22,812、MS MARCO 74/6,980、mMARCO 24/6,980。自然语言中的 `COVID-19`、`0-dimensional`、`G-CSF`、`Ca2+`、`(SIDS)`、`16:9` 等被 QueryParser 当成否定、短语或分组；bm25s/Tantivy/Lucene 基线均按词项 OR 解析。同一索引的 plain-query 诊断：

| 数据集 | raw nDCG@10 | plain nDCG@10 | raw Recall@100 | plain Recall@100 |
|---|---:|---:|---:|---:|
| SciFact | 0.626916 | 0.661084 | 0.849222 | 0.889222 |
| TREC-COVID | 0.439940 | 0.568882 | 0.078649 | 0.097368 |
| T2Retrieval | 0.620504 | 0.624595 | 0.784722 | 0.789645 |

修复后自然语言标点按普通文本处理；只有引号短语、独立 `AND`/`OR`/`NOT`/`TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~` 模糊和 `^` 权重走 QueryParser。随后又修正了 `jieba` 分析器：`tantivy-jieba` 会把 `；`、`：`、空白等作为 token 计入文档长度，而 bm25s/Lucene 只保留词字符；现在 `jieba` 过滤纯标点/空白 token 并按词序重排位置（中文引号短语仍只匹配连续词序列）。重建索引后 T2Retrieval nDCG@10 从 0.624185 升到 **0.626140**（高于 Tantivy 0.624300），mMARCO 从 0.142536 升到 **0.146956**（高于 Tantivy 0.142494）。剩余与 bm25s/Lucene 约 0.003/0.006 的差距来自 jieba 词典/分词模式实现差异（Python jieba、huaban jieba-analysis vs tantivy-jieba），不是 BM25 排序差异。显式布尔语法（如 `apple AND pie`、`(apple OR banana) AND pie`）保留原有 QueryParser 语义，并已加入回归测试。

**正确性与边界**：

- 查询语法与 `jieba` 标点过滤修复改变了含自然语言标点查询的排序/文档长度，因此 SciFact/TREC/T2/mMARCO 的得分提升、逐查询结果与修复前不同，这是预期修正；修复后 scan 与 SQL 在全部数据集上集合与顺序 100% 一致（SciFact/TREC 全查询；T2/MS/mMARCO 采样；T2/mMARCO 过滤版 100/100）。
- 快路径性能验证（查询语法修复前）曾与优化前逐查询 ID 完全一致；当前快路径与回退路径共用同一索引搜索/打分，回退路径由更新、CDC、payload 与混合 bucket 回归测试覆盖。
- CDC 快路径由多文件 insert/update/delete/reinsert 回归覆盖：重建 split 覆盖全部活动文件并带 `cdc_visibility_complete=true` 与记录的 `cdc_change_column`；Python 有序 scan 与 SQL（仅投影 PK）只返回可见行，并实际命中 index-only 快路径。SQL 投影 `text_score(...)` 会走精确校验路径，另有回归校验其 ID 与 BM25 分数与 Python index-only 结果一致。
- CDC 增量维护由双 bucket 回归覆盖：写入一个 bucket 时只重建受影响的 `(partition, bucket)` shard（仍读取该 shard 全部活动文件），未命中 shard 保留原 split；契约测试验证按配置/分区隔离失败并在尝试完全部剩余组合后聚合报错。另有回归在 CDC 表上切换 `lakesoul_cdc_change_column`：旧 split 不再满足快路径身份，查询回退精确扫描，维护用新列重建 shard 并记录新证明。
- 分区 CDC 表由双分区回归覆盖：SQL 物化 `dt` 并正确返回 `SELECT id, dt` 投影，分区谓词可裁剪到单个分区，update/delete 以及跨分区移动（旧分区 delete + 新分区 insert）会重建各分区可见 split，全删除分区不返回陈旧行并在重新写入后恢复；Python 有序 scan 保持按分区快路径，SQL 分区扫描走精确校验路径。
- `pytest tests/text -q` 39 passed（含有序扫描任意投影、显式分数投影、PK tie-break、显式 `text_search_order_by=false`、`to_arrow_dataset()`/`to_scan_config()` 拒绝、`index_lease` 行清理断言、单/双 bucket CDC、多文件 insert/update/delete/reinsert、稀疏 CDC 写、全删除空 split 快路径/恢复、CDC 触摸 shard 重建、维护失败隔离、旧扩展/旧 spec 兼容、canonical CDC 属性解析、Daft 写、有序 scan、分区 CDC 表，以及 Python 快路径 BM25 分数与 SQL 精确校验投影的一致性测试）；Rust `text_search_tests` 13 passed（含延迟维护 CDC、覆盖空 split、CDC change-column 证明失效与分区 CDC SQL）；`lakesoul-text` 30 + 9 passed；`lakesoul-io` lib 302 passed、1 ignored，`io_contracts` 122 passed、9 ignored（含 CDC builder 拒绝 base+增量）。
- CDC 表现在在 CDC-aware 全量重建后支持 BM25 精确覆盖快路径；全删除 CDC 重建会发布覆盖空 split 并由快路径返回空；活动文件集合与当前索引不一致的时间旅行快照、旧格式/其他 change column 的 CDC split、非 CDC 无 split 的 shard、SQL 分区扫描、payload 投影与额外谓词仍走精确校验回退。额外谓词在 `LIMIT` 之后求值的问题仍需把过滤下推到 top-k 之前。CDC 4-bucket 大语料尚未做基准测试。
- 4-bucket 下 SQL 快路径（12.91 ms）仍快于 Python scan（22.75 ms）：SQL 并行读取 bucket，Python scan 在 Python 侧合并再排序。
- 质量口径：全部为全查询集；延迟口径：SciFact/TREC-COVID 为全查询，T2Retrieval/MS MARCO/mMARCO 为 100 条等距采样。

### T8 附录 — 引擎级参考（旧口径，非端到端）

下面保留旧 T8 的 crate 级结果，**只用于对比 `lakesoul-text` 引擎内部优化效果**，不代表 Python scan 或 DataFusion SQL 的端到端延迟。

| 数据集 | 旧引擎 p50 (ms) | 新引擎 p50 (ms) | 最佳 p50 | 旧 QPS | 新 QPS | 最佳 QPS | 旧构建 (s) | 新构建 (s) | 新峰值 RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| SciFact | 0.370 | 0.208 | 0.208（bm25s） | 2,480 | 4,228 | 4,589（bm25s） | 0.175 | 0.176 | 45.5 |
| TREC-COVID | 3.308 | 2.360 | 1.535（bm25s） | 297 | 422 | 647（bm25s） | 3.423 | 3.338 | 341.0 |
| T2Retrieval | 1.086 | 0.431 | 0.552（Lucene） | 832 | 1,833 | 1,631（Lucene） | 21.429 | 20.504 | 536.2 |
| MS MARCO | 55.024 | 5.122 | 5.149（Lucene） | 17.1 | 117.0 | 137.6（Lucene） | 130.016 | 98.097 | 5,317.7 |
| mMARCO | 43.903 | 3.847 | 3.669（Lucene） | 21.6 | 163.1 | 197.3（Lucene） | 292.685 | 244.726 | 5,203.7 |

引擎级优化的实现与消融（逐文档 `delete_term` 导致 MS MARCO 构建 98.10 → 123.56 s、峰值 RSS 5,318 → 15,475 MiB；多 segment 方案被否决等）仍保留在 `/home/zhibin/text_benchmarks/OPTIMIZED_RESULTS.md`；该文中的所有延迟/构建数字均为 crate 级，不是上表的端到端口径。

## Benchmark 发现的问题

跑完整矩阵的过程中暴露了两个引擎缺陷，均已在本次系列中修复：

1. **Split 构建时后台合并的竞态。** 构建 200 万文档的 shard 时可能失败并报 Tantivy 的 *"segments that were merged could not be found"*：后台 merge 策略在读取 segment 列表与执行强制合并之间退休了这些 segment。现在构建 split 期间禁用后台合并，显式合并看到的是稳定的 segment 列表。
2. **中文查询被解析为短语。** 当字段带位置索引时，Tantivy 会把不含空白的字面量转成短语查询，于是中文整句只能匹配包含该整句的文档。T2Retrieval 的 nDCG 只有 0.038、几乎没有候选；将普通查询文本按分词结果做 OR 组合后升到 0.642（recall@100 80.5%），与独立的 jieba BM25 基线一致。
3. **自然语言查询被误判为显式语法。** 旧 `has_query_syntax` 把任意 `-`、`+`、括号、冒号、`*` 等字符都切到 QueryParser；SciFact/TREC-COVID 的 `COVID-19`、`0-dimensional`、`G-CSF`、`(SIDS)` 等被当作否定/短语/分组，nDCG 明显低于其他实现。2026-12-21 已改为只有明确语法形式才走 QueryParser，自然语言标点按普通文本分析；SciFact/TREC-COVID 的 nDCG 从 0.6269/0.4399 恢复到 0.6611/0.5702，详见 T8。

## 结论

- **让索引累积 delta 即可。** 由于校验是精确的，陈旧索引项不会降低文本检索质量；生产默认 `auto@1.0` 只在远超本文负载的写入量下才重建，不触发时零成本。
- **重建是为了磁盘，不是为了质量。** 重建压缩大量小 split 并清除已删除条目的索引项（删除模式是唯一候选余量下降的模式）；它不会让查询更快，还会因统计量变化微调 nDCG。
- **分词器按语言选择。** 英文用 `en_stem`，中文必须用 `jieba`；除非需要短语查询或直接从索引读原文，否则关闭位置索引与原文存储。
- **少用 shard。** 延迟随 shard 数近似线性增长，按 split 的 BM25 统计量还会让全局排序变近似；每个分区从 1 个 shard 起步，只有写入并行度需要时才增加。
- **候选数 100 是甜点。** Recall@100 在此饱和；更多候选只增延迟，在本文语料上无收益。
- **端到端入口按实测选择。** 旧结论“scan 一定更快 / SQL 多约 100 ms”不成立：1 shard 下 Python 有序 scan 与 DataFusion SQL 同量级，4 bucket 时 SQL 更快（见 T8）；HTTP 网关是兼容层，不是最低延迟路径。
- **查询语法决定小集质量。** 自然语言查询中的 `-`、`+`、括号、冒号、中间 `*` 应按普通文本分析；只有引号短语、独立 `AND/OR/NOT/TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~`/`^` 才走 QueryParser。修复后 SciFact/TREC-COVID 的 nDCG@10 从 0.6269/0.4399 恢复到 **0.6611/0.5702**，与 bm25s/Tantivy/Lucene 持平；T2Retrieval/mMARCO 与 bm25s/Lucene 剩余的约 0.005/0.011 差距来自 jieba 实现差异。
- **热路径已去重。** 查询只对每个不可变 split 打开一次 reader 和主键列；构建对严格递增唯一主键流跳过逐文档删除，并通过流式 bundle 上传避免整索引内存副本。这些改动不改变索引格式、upsert/compaction 语义，详见 T8。

## 复现

```sh
# 1. 数据集（首次从 Hugging Face MTEB 镜像流式下载）
uv run --with datasets python script/benchmark/text/download.py scifact \
    --out ~/data/lakesoul-text-bench/scifact
uv run --with datasets python script/benchmark/text/download.py msmarco \
    --out ~/data/lakesoul-text-bench/msmarco-100000 --limit 100000

# 2. 场景执行器（需要 PostgreSQL 元数据）
LAKESOUL_PG_URL=... script/benchmark/text/run.sh quick   # SciFact 冒烟（T1-T6）
LAKESOUL_PG_URL=... script/benchmark/text/run.sh all     # 全量矩阵（T1-T7）

# 3. 出图
uv run --with matplotlib python script/benchmark/text/plot.py \
    --results benchmark-results/text-<timestamp>
```

常用场景参数：`--scenario build|search|stream|trigger|sql`、`--limit`、`--query-limit`、`--tokenizer`、`--no-positions`、`--stored`、`--shards`、`--candidates`、`--candidate-sweep`、`--policy`、`--max-delta-ratio`、`--drift`、`--rounds`、`--per-round`、`--work-dir`（配合 `search` 复用已构建的表）与 `--out`（JSON 结果）。

## 参见

- [快速开始](quickstart.md)、[API 参考](api.md)、[配置](configuration.md)、[架构与缓存](architecture.md)：全量复测对应的接口与实现说明。
- [Python/Daft 文本检索](../../python/text-search.md)：API、SQL 接口与排序函数。
- [ES 兼容网关](../../connectors/elasticsearch-gateway.md)：T7 使用的 HTTP 契约。
- [向量索引 Benchmark](../vector-search/benchmarks.md)：ANN 索引的同类研究（那里陈旧候选**确实**会损失召回）。
