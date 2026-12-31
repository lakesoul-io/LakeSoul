---
sidebar_position: 8
sidebar_label: 性能基准
---

# 文本索引 Benchmark

LakeSoul 的全文检索基于 **倒排索引**（Tantivy），随数据写入增量维护。每次写入都会在数据文件之外生成不可变的索引 *delta*；compaction 将它们合并成新的 split，并清除被删除行的索引项。检索时先在读取阶段将一个多 split shard 的所有 split segment 合成为一个 shard 级 Tantivy `Index`/`Searcher`（单 split 路径不变），在该 shard 内按 shard 级 BM25 top-k 取候选；跨 shard 按主键合并候选，再对候选行的当前文本做**精确校验**后才返回。本文记录用于量化该行为的 benchmark 套件、在真实检索语料上的实测结果，以及每个实验的结论。

> **版本说明**：T1–T7 是此前在本地 NVMe 上完成的场景矩阵（100K/2M 文档子集，32 核），用于分析更新、重建、分词器和 SQL/网关路径。2026-12 对查询主键列解析、构建删除路径和 bundle 上传做了优化，并按生产表路径重测了端到端 Python scan / DataFusion SQL（真实 MinIO，主表 1 shard，4-bucket 对照）；详见 [T8 端到端复测](#t8--2026-12-端到端复测python-scan--datafusion-sqlminio)。2026-12-26 进一步在真实 MinIO 上完成 [T9 数据集级四入口真实 CDC 复测](#t9--2026-12-数据集级四入口真实-cdc-复测minio)：五个数据集串行、真实 insert/update/delete CDC、四个入口（含 ES 网关）、CDC 后查询与文本索引 compaction，并修复 mutation-backed 查询的 live BM25 统计口径。T1–T7 的机器、数据规模和访问路径与 T8/T9 不同，绝对延迟不能直接横向比较；T8 的部分统计量/CDC 描述已被后续实现取代，见 T9-9。**T8/T9 的 QPS/延迟均在 2026-12 共享缓存改造前测得**，本文保留为缓存前基线；2026-12-29 新增 [T10 共享缓存 QPS 与命中率实测](#t10--2026-12-共享缓存-qps-与命中率实测minio-四入口)，在真实 MinIO 上按 L1=500MiB / L2=2GiB 四入口实测缓存 off/冷 L2/热 L2、QPS 与 L1/L2 命中率。T10 五数据集矩阵与 T10-5 的 SciFact 复测均为**历史缓存实现测量**（旧矩阵早于 keyed L2 container、lazy lease provider、L1 记账、commit 准入、后台清理/adopt，以及第二轮 per-kind/L2/fill 指标、Python/Daft 文本懒租约、跨进程 fill 锁与映射 L2 首次打开全量校验）；2026-12-30 已在**最终代码**上对五个数据集全部重跑缓存大小矩阵（见 [T10-6](#t10-6-最终代码五数据集缓存大小实测2026-12-30)），当前行为与结果以 T10-6 与[架构与缓存](architecture.md)为准。

> **Phase 1 细粒度缓存（2026-12-30）**：下文 T10-6 是 Phase 1 之前的单 split 缓存基线。Phase 1 的多 split 写入、per-split L1/L2 缓存与 P/S/U 放置已在 T10 数据集上实测（SciFact 1 个 split，TREC-COVID/T2Retrieval 2 个，MS MARCO 12 个，mMARCO-zh 13 个）；结果与边界见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)。该实测覆盖非 CDC 共享表上的 native、SQL 与 `pg_endpoint` 入口；ES/CDC 的多 split 优化留待后续，ES benchmark 表使用 CDC，因此仍保持单 split。下文 T10-6 各节中的“最终代码”均指 Phase 1 之前的单 split 缓存代码。

> **读时 shard 合成（2026-12-31）**：多 split shard 现在始终在读取时合成为一个 shard 级 Tantivy `Index`/`Searcher`；没有环境开关或新用户参数，单 split 路径不变。所有查询语法的 BM25 统计量与 top-k 都以合成后的 shard 为边界，旧的 per-split 排名/分数漂移已消除。在 mutation-backed 或排除主键的 shard 上，普通查询使用 live/排除感知统计；显式语法的 term、phrase、boolean、boost 节点也使用调用方传入或内部计算的 shard 级 live/排除感知统计，消除了这些节点在 compaction 前后的分数漂移。Tantivy 0.26 仍有一个上游例外：`PhrasePrefixQuery` 忽略外部 `Bm25StatisticsProvider`，直接从 searcher 打分，因此短 phrase-prefix 的 BM25 仍使用 shard 级 inclusive searcher 语料（命中仍按 mutation/exclusion 过滤）；少量短前缀残余也来自 per-segment `max_expansions` 与并列截断，而非 per-split BM25 统计。SQL/Python/ES 的普通查询仍使用跨 shard 全局/live 统计，直接多 shard benchmark 使用合并后的跨 shard live 统计；跨多个 hash bucket 时显式语法按设计保留 shard-local 统计（显式语法没有跨 bucket 全局统计），因此仍可能与单一全局索引不同。Benchmark 现报告 `recall_at_10`、`dcg_at_10`、`ndcg_at_10`（IDCG@10）、`recall_at_100`、`mrr_at_10`。为覆盖多 split 合成，本轮使用了降低的 split target：SciFact（39 splits，128KiB target）exact top-k recall 为 0.9982，plain qrels 为 Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10 0.6611，与单索引精确基线一致。热缓存 QPS（TREC-COVID/T2Retrieval 用 8MiB target，MS MARCO 1M 用 16MiB target）：TREC-COVID（171k 文档，9 splits）约 942（单 split 基线 481；plain nDCG@10 0.5710），T2Retrieval（118k，21 splits）约 551，MS MARCO 1M（9 splits）约 667。cache-off 与 Partial 放置对极小 split 仍更慢，因为每次查询都要打开全部 segment reader。T4/T5/T8/T9 也早于读时 shard 合成；文中关于按 split 取 top-k 合并、按 split 的 BM25 统计量或多 split 候选排序差异的表述均描述此前实现，作为历史证据保留。
>
> **composed reader 准入与 benchmark 守卫**：Full 放置只有在规划器的保守 L1 准入检查通过时才保留 composed reader：view 基础估算 + 已加载 mutation 链的估算堆占用 + composed reader 估算 + 全部 split entry 固定估算 + L1 split 与 ≤1MiB L2 split 的计费 payload 双份（view + split entry）。否则放置仍为 Full（split entry 继续缓存），但每个查询构建 transient composed reader 并在查询后释放。对 mutation-backed shard，在 view L1 miss 时，mutation 链先用同一懒读租约加载，规划器预留其实际 `estimated_heap_bytes()`；warm view L1 hit 跳过规划与 mutation 侧车读取（split entry 也命中 L1 时不取租约）。同一 view snapshot 上，保留 composed reader 时并发冷 composed 构建按 view snapshot 串行化：一个查询构建 reader，其余查询等待并共享它；未保留时每查询构建 transient reader。`--scenario search` 现在在存在活跃数据文件但 catalog 有 0 个 split 时快速失败，避免共享测试元数据库被其他测试清理后静默产生零命中结果。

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
| **T9** | 数据集级四入口真实 CDC 复测 | 真实 insert/update/delete CDC 与文本索引 compaction 下，Python native / DataFusion SQL / `pg_endpoint` / ES 网关的构建、维护、QPS/p50/p90/p99、得分、质量、RSS、一致性与资源释放如何？ |
| **T10** | 共享缓存 QPS 与命中率实测（四入口，历史） | L1=500MiB、L2=2GiB 同时开启时，五个真实 MinIO 数据集在 Python native / DataFusion SQL / `pg_endpoint` / ES 网关上的缓存 off/冷 L2/热 L2 QPS、p50 与 L1/L2 命中率如何？旧矩阵见 T10；最终代码结果见 T10-6。 |
| **T10-6** | 最终代码缓存大小扫描（四入口） | 最终代码上，L1 预算 1MiB–2GiB、L2 预算 0–2GiB 如何影响五个 T10 数据集的 QPS、可缓存边界与逐查询一致性？ |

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

- **qrels 质量**：`recall_at_10`、`dcg_at_10`（平均原始 DCG@10）、`ndcg_at_10`（IDCG@10）、`recall_at_100`、`mrr_at_10`，基于当前活跃行对应 qrels。未传 `--qrels` 时 aggregate 为 `0.0`；无判定相关性的 per-variant 组为 `null`。
- **Recall@10 vs 精确 BM25 / exact top-k 保真**：索引结果与「同一批活跃行上的精确单索引 BM25」的一致度；低于 100% 说明候选有损失，等于 100% 说明索引排序与精确 BM25 排序一致。`--query-mode plain|explicit|both` 选择普通查询、确定性显式语法变体或两者。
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

- 这次历史 T4 运行（早于读时 shard 合成，split 分别检索再合并）在**任意**候选数下索引排序都与精确 BM25 一致（候选数取 10 时 recall@10 vs 精确 BM25 仍为 100%）：当时按 split 取 top-k 再合并已足够接近。当前合成模型下，多 split shard 以 shard 级统计打分，排序不再依赖 per-split 合并顺序；见上方读时合成说明。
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

查询延迟几乎随 shard 数线性增长——每个 shard 都要检索、取候选并校验，候选预算还按 shard 数倍增（每 shard 100）。64 个 shard 时构建吞吐骤降，因为每个 shard 有独立 writer，Tantivy 的索引开销按 split 计。本次 T5 早于全局 live BM25 统计与读时 shard 合成：其 nDCG 波动（0.314–0.352 对单 shard 的 0.350）反映旧 per-shard/per-split 统计。当前模型下，每个 shard 内的多 split 合成 shard 级；普通查询合并跨 shard 全局/live 统计，显式语法在不同 hash bucket 之间按设计保留 shard 本地统计。shard 数按写入并行度取尽可能少；分片不是加速检索的手段。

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

> **历史口径提示（2026-12-26）**：T8 中“CDC 写会从完整活动快照重建受影响 shard”“按 shard 的 BM25 统计量”“额外谓词在 LIMIT 后求值”等描述已被后续实现取代；普通查询的统计口径、增量 CDC 与谓词下推更正见 [T9-9](#t9-9-对-t8-口径的更正与边界)。T8 数字保留为当时历史记录。

> **口径说明**：此前 T8 直接调用 `lakesoul-text` 的 `PreparedTextIndex`/`write_split`（crate 级 harness），只衡量索引引擎内部路径，不能代表生产端到端延迟。本版按真实表路径重测：Python SDK 流式写入数据到 MinIO 并调用 `build_text_index()`；查询走 Python 有序 scan 与 DataFusion SQL，二者查同一张表、同一份索引。随后对查询执行链做了修复，并在满足精确覆盖条件时启用 index-only 快路径；旧引擎级结果保留在文末附录。

**口径**：

- 表数据和 `.split` 都存放在真实 MinIO（bucket `lakesoul-text-bm25-bench`，前缀 `rootcause-20261221/`）。
- `hash_bucket_num=1`，与旧引擎级/单索引基线口径一致；SDK 默认 4，4-bucket 对照见下。
- 构建：Python `write_arrow` 流式写入后调用 `build_text_index()`；分别记录写数据和索引构建耗时，峰值为进程 `VmHWM`。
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

### T9 — 2026-12 数据集级四入口真实 CDC 复测（MinIO）

> **口径与历史说明**：T9 在真实 MinIO 上按数据集**串行**执行“构建 → 初始查询 → 真实 CDC（insert / update / delete）→ 统一维护追平 → 查询 → 文本索引 compaction → 查询 → 释放”的完整闭环，同时覆盖四个入口：Python native、DataFusion SQL、`pg_endpoint`、ES 兼容网关 `_search`。与 T1–T8 不同，T9 的每个数据集都使用启用了 CDC 的表（`use_cdc=true`、`lakesoul_cdc_change_column=op`）；共享表通过 Python SDK 写入真实 CDC ops，ES 表是另一张同样启用 CDC 的 LakeSoul 表，由 `_delete_by_query` + `_bulk` 应用等价变更。每个数据集结束后删除共享表、ES 表、MinIO 前缀与本地临时文件，并校验对象、表、维护队列与进程全部释放，再开始下一个数据集。
>
> T1–T8 仍是历史记录，其中的统计量、CDC 维护与谓词下推描述以 T9-9 的更正为准；T9 的数字与 T8 不可直接相减。**T9-R** 补充了隔离复跑与三项核实：原始 T9 运行存在同机并发/未静默 IO 干扰，若干尾延迟和 MS MARCO SQL compaction 后 QPS 的归因以 T9-R 为准；T9-1～T9-6 保留原始测量值。

#### T9 测试环境与表配置

| 项目 | 值 |
|---|---|
| 机器 | Linux 5.15，16 核 CPU，60 GB 内存；单机本地 MinIO（`127.0.0.1:9000`）、PostgreSQL 14 元数据；未设置 cgroup 限额 |
| 版本 | 分支 `feature/lakesoul-text-performance`，基线 `45d2dce85`（rebased onto `origin/main`）+ T9 live 统计修复；`lakesoul` / `lakesoul-es-gateway` / Python 扩展哈希见 T9 报告 |
| 表布局 | 每数据集 1 个 hash bucket，单分区；共享表与 ES 表各一张，均启用 `use_cdc=true`、change column `op` |
| 索引配置 | 英文 `default`、中文 `jieba`；`with_positions=false`、`stored=false`；`rebuild_mode=auto`、`max_delta_ratio=1.0` |
| 初始写入 | Python `write_arrow` 写入 `op=insert`，随后显式 `build_text_index()`；ES 侧同语料经 `_bulk` 灌入，由统一维护构建索引 |
| 查询形状 | top-100；单客户端顺序查询；每入口独立子进程；warmup 20 条（8.8M 数据集的 ES 为 5 条）；`k=100` |
| 计时口径 | native/SQL/`pg_endpoint` 用 ID-only 计时遍（与 T8 及此前三入口基准一致）；ES `_search` 为端到端 HTTP 计时，包含候选检索/回表校验与 `_source`（本基准只请求 `source_id`），与 ID-only QPS 非同等工作量；另测得分投影，不计入 QPS |
| 质量口径 | 基于 qrels 的 nDCG@10 / nDCG@100 / MRR@10 / Recall@100；与 native 的 top-10 顺序、top-100 集合、分数差对比 |
| 维护口径 | 网关 `index_maintenance_executor=external`、`pg_endpoint --index-maintenance-executor external`；每个窗口由基准启动同一 `lakesoul index_maintenance` 进程并等待队列收敛，见下 |

#### T9 负载：真实 CDC、查询采样与 compaction

- **真实 CDC**：每个数据集按 `updates = min(max(500, n/10), 100000)`、`deletes = min(max(200, n/20), 25000)`、`inserts = min(max(200, n/20), 25000)` 生成真实 `insert` / `update` / `delete` 行；变更行避开被评测查询的 qrel 文档，避免质量变化混入“评测文档被删”。共享表经 Python writer 以 `op` 列写入；ES 表中 `update` 实现为 delete + insert，`delete` 为 delete，`insert` 为 insert，删除走 `_delete_by_query`，插入走 `_bulk`。
- **CDC 正确性标记**：每类 update/delete/insert 选取 marker 文档，旧文本带 `zzold`/`zzdel`、新文本带 `zznew`/`zzins` 标记（纯字母，避免分词差异）；另写入哨兵 token `lakesoulr39updatetoken`。初始阶段校验旧标记不存在、哨兵不可见；CDC 后与 compaction 后校验旧标记全部不可见、新标记与哨兵可见且 top-1 精确。小/中语料每类 8 个 marker（32 次标记查询/入口/阶段）；8.8M 语料为控制 ES 扫描成本每类 4 个（16 次）。
- **compaction 口径**：T9 的 compaction 是**文本索引显式重建**（`lakesoul_rebuild_index(..., 'text')`），把 CDC 后的 base + delta split 合并为一个完整 split；**不对数据文件做数据 compaction**，共享表/ES 表的 CDC 数据文件仍保留。旧索引 generation 在自动 GC 宽限期内保留（默认 `gc_grace_seconds=3600`、`gc_keep_generations=1`）；T9 只测重建、追平与之后查询，不测宽限期后的 GC 回收。
- **统一维护**：网关与 `pg_endpoint` 均配置外部维护执行器，由基准在每个阶段启动同一 `lakesoul index_maintenance` 可执行文件（与生产默认 `local` 模式监督的子进程是同一 binary），等待维护队列收敛后停止；这排除了隐藏维护子进程对 RSS 与耗时的干扰。查询阶段均发生在维护追平之后，pending 为空；未测 pending 期间的检索行为。
- **查询集与采样**：SciFact（300 条）、TREC-COVID（50 条）使用全部有标注查询；T2Retrieval 使用 100 条等距采样；MS MARCO / mMARCO 各使用 50 条等距采样。8.8M 语料上 ES 网关的单次 `_search` 需要回表读取候选行做精确校验并返回 `_source`（本基准只请求 `source_id`），成本随数据文件数与字节数增长，因此 ES 只跑这 50 条中的前 20 条（warmup 5 条），且这 20 条 `_search` 均返回分数；native/SQL/`pg_endpoint` 仍跑全部 50 条，但得分投影只跑前 10 条。采样集的 nDCG/延迟只代表该采样集；ES 的 20 条是 50 条等距采样的前缀，不是独立均匀采样。
- **得分投影**：native 独立运行 `text_search_scores=true`；SQL / `pg_endpoint` 运行 `SELECT id, text_score(...) AS score ...`；ES 的 `_search` 本身返回 `_score`，计时与得分同一次。SQL / `pg_endpoint` 的宽得分投影与 ID-only 首遍计划不同，故单列；QPS 以 ID-only 首遍为准，避免把投影成本混入主延迟。

#### T9 结果

#### T9-1 数据规模与真实 CDC 变更

| 数据集 | 文档数 | 查询 native/SQL/PG | 查询 ES | 更新 | 删除 | 插入 | 变更合计 | tokenizer | 标记查询/入口/阶段 | shared 数据/索引 (MiB) | ES 文件/数据/索引 (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| scifact | 5,183 | 300 | 300 | 518 | 259 | 259 | 1,036 | default | 32（16 旧 + 16 新） | 2.5 / 1.4 | 6 / 2.9 / 1.5 |
| trec-covid | 171,332 | 50 | 50 | 17,133 | 8,566 | 8,566 | 34,265 | default | 32（16 旧 + 16 新） | 61.8 / 27.7 | 150 / 73.2 / 31.4 |
| t2retrieval | 118,605 | 100 | 100 | 11,860 | 5,930 | 5,930 | 23,720 | jieba | 32（16 旧 + 16 新） | 99.6 / 57.0 | 192 / 139.2 / 60.1 |
| msmarco-passage | 8,841,823 | 50 | 20 | 100,000 | 25,000 | 25,000 | 150,000 | default | 16（8 旧 + 8 新） | 960.5 / 656.7 | 3,098 / 1,360 / 830.4 |
| mmarco-zh | 8,841,823 | 50 | 20 | 100,000 | 25,000 | 25,000 | 150,000 | jieba | 16（8 旧 + 8 新） | 988.8 / 721.3 | 2,956 / 1,588 / 895.0 |

查询列为计时查询数；ES 在大数据集上按首 N 条采样（见 T9-7）。shared 数据/索引与 ES 文件/数据/索引列为**初始构建后**口径；compaction 后旧索引 generation 保留，索引对象数与字节数会增加（见 T9-7）。`标记查询/入口/阶段` 为每阶段每入口的 stale + new 标记查询总数：小/中语料每类 update/delete/insert 各 8 个 marker（旧标记来自 update+delete 共 16、新标记来自 update+insert 共 16，合计 32 次）；8.8M 语料每类 4 个（8 旧 + 8 新 = 16 次）。

#### T9-2 索引构建、CDC 写入与 compaction

| 数据集 | shared write (s) | shared index (s) | shared total (s) | ES bulk (s, docs/s) | ES catch-up (s) | ES build total (s) | 初始维护 shared/ES (s) | CDC shared 写 (s) | CDC ES 写 (s) | CDC 维护 shared/ES (s) | compaction shared/ES (s) | compaction 维护 (s) | wall (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scifact | 0.46 | 0.29 | 0.75 | 0.36 (14,478) | 0.16 | 0.57 | 0.08/0.16 | 0.08 | 0.12 | 0.08/0.16 | 0.29/0.29 | 0.16 | 182 |
| trec-covid | 6.10 | 4.58 | 10.68 | 8.13 (21,072) | 5.47 | 13.65 | 5.39/5.47 | 0.83 | 4.84 | 2.00/0.83 | 4.70/5.15 | 0.16 | 252 |
| t2retrieval | 8.63 | 30.57 | 39.20 | 8.60 (13,797) | 34.04 | 42.69 | 33.96/34.04 | 0.53 | 3.91 | 6.98/3.48 | 30.72/32.82 | 0.16 | 766 |
| msmarco-passage | 76.47 | 133.38 | 209.85 | 242.81 (36,414) | 161.30 | 404.18 | 161.23/161.30 | 1.29 | 77.23 | 3.93/2.19 | 126.73/160.17 | 0.16 | 1,911 |
| mmarco-zh | 72.97 | 341.95 | 414.92 | 228.11 (38,761) | 391.28 | 619.45 | 391.20/391.28 | 1.35 | 82.44 | 10.20/5.52 | 339.37/391.19 | 0.16 | 2,601 |

共享表构建包含 Python `write_arrow` 与显式 `build_text_index`；ES 构建包含 `_bulk` 灌数与统一维护 `index_maintenance` 初始追平。`ES build total` = `bulk_s` + `ES catch-up`；`bulk_s` 还含 `_bulk` 前后约 0.05 s 的准备/收尾，因此 `ES build total` 比 `ES bulk + ES catch-up` 略大（表中四舍五入后差 0.05–0.07 s）。`初始维护 shared/ES` 列为初始追平窗口内两表各自的表追平耗时（窗口 elapsed 为两者较大值，本次均为 ES 腿略大），**不要与 `ES build total` 相加**。CDC 维护与 compaction 均通过同一 `lakesoul index_maintenance` 进程完成；CDC 维护列取“表追平”耗时（shared/ES），MS MARCO 的维护进程退出等待使该窗口墙钟为 34.45 s；compaction shared/ES 为显式 `lakesoul_rebuild_index(...,'text')` 重建耗时，compaction 维护列为随后的统一维护复核耗时。CDC ES 写包含“update/delete 先删旧行、update/insert 再插入新行”，因此 MS MARCO 的 150,000 条变更表现为 125,000 次删除 + 125,000 次插入。

#### T9-3a 初始阶段查询性能（建索引后、CDC 前）

| 数据集 | 入口 | 计时查询数 | QPS | p50 (ms) | p90 (ms) | p99 (ms) | mean (ms) | max (ms) | 分数投影 p50 (ms) | 分数投影查询数 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scifact | Python native | 300 | 160.4 | 6.13 | 6.70 | 9.40 | 6.23 | 11.44 | 6.21 | 300 |
| scifact | DataFusion SQL | 300 | 99.5 | 8.70 | 9.43 | 13.11 | 10.05 | 355.17 | 26.88 | 300 |
| scifact | pg_endpoint | 300 | 102.7 | 9.58 | 10.42 | 12.07 | 9.74 | 13.02 | 31.28 | 300 |
| scifact | ES gateway | 300 | 12.9 | 77.02 | 82.02 | 87.81 | 77.29 | 112.48 | 77.02 | 300 |
| trec-covid | Python native | 50 | 64.9 | 14.53 | 18.69 | 49.00 | 15.42 | 49.00 | 14.55 | 50 |
| trec-covid | DataFusion SQL | 50 | 56.2 | 16.87 | 20.75 | 50.76 | 17.80 | 50.76 | 180.47 | 50 |
| trec-covid | pg_endpoint | 50 | 53.2 | 17.73 | 22.40 | 51.79 | 18.79 | 51.79 | 232.99 | 50 |
| trec-covid | ES gateway | 50 | 2.5 | 392.79 | 413.22 | 569.34 | 397.80 | 569.34 | 392.79 | 50 |
| t2retrieval | Python native | 100 | 131.4 | 7.47 | 8.79 | 11.44 | 7.61 | 13.88 | 7.41 | 100 |
| t2retrieval | DataFusion SQL | 100 | 98.3 | 10.06 | 11.54 | 15.35 | 10.17 | 16.04 | 269.49 | 100 |
| t2retrieval | pg_endpoint | 100 | 92.4 | 10.70 | 12.15 | 13.94 | 10.83 | 15.36 | 373.25 | 100 |
| t2retrieval | ES gateway | 100 | 1.04 | 939.51 | 1,134 | 1,272 | 962.71 | 1,307 | 939.51 | 100 |
| msmarco-passage | Python native | 50 | 28.4 | 30.49 | 57.05 | 104.64 | 35.21 | 104.64 | 39.93 | 10 |
| msmarco-passage | DataFusion SQL | 50 | 26.5 | 33.11 | 59.08 | 106.80 | 37.72 | 106.80 | 555.46 | 10 |
| msmarco-passage | pg_endpoint | 50 | 25.8 | 33.53 | 60.55 | 107.92 | 38.78 | 107.92 | 169.01 | 10 |
| msmarco-passage | ES gateway | 20 | 0.25 | 3,975 | 4,207 | 4,458 | 3,999 | 4,458 | 3,975 | 20 |
| mmarco-zh | Python native | 50 | 40.7 | 20.02 | 46.43 | 77.03 | 24.56 | 77.03 | 12.22 | 10 |
| mmarco-zh | DataFusion SQL | 50 | 37.5 | 22.70 | 46.95 | 78.99 | 26.67 | 78.99 | 139.68 | 10 |
| mmarco-zh | pg_endpoint | 50 | 22.3 | 27.29 | 55.57 | 701.50 | 44.86 | 701.50 | 149.68 | 10 |
| mmarco-zh | ES gateway | 20 | 0.25 | 3,963 | 4,213 | 4,281 | 3,977 | 4,281 | 3,963 | 20 |

SciFact 初始阶段 SQL 单次 max 355.17 ms（q167；p50 8.70 ms、p99 13.11 ms，仅 1/300 条；后续两阶段 max 为 14.95/16.09 ms）。该单次尾在 T9-R 隔离复跑中未复现（max 16.56 ms、QPS 99.46→113.08），归因为原始运行同机并发/IO 干扰；T9-R 隔离复跑新出现的写回型尾见 T9-R-2。其余初始值处于单 split 快路径量级。

#### T9-3b CDC 后查询性能（增量维护追平、compaction 前）

| 数据集 | 入口 | 计时查询数 | QPS | p50 (ms) | p90 (ms) | p99 (ms) | mean (ms) | max (ms) | 分数投影 p50 (ms) | 分数投影查询数 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scifact | Python native | 300 | 132.3 | 7.31 | 8.77 | 11.17 | 7.56 | 12.20 | 7.42 | 300 |
| scifact | DataFusion SQL | 300 | 98.1 | 9.95 | 11.60 | 13.99 | 10.19 | 14.95 | 32.86 | 300 |
| scifact | pg_endpoint | 300 | 89.3 | 10.96 | 12.52 | 14.81 | 11.20 | 15.39 | 36.89 | 300 |
| scifact | ES gateway | 300 | 12.3 | 80.51 | 86.72 | 95.24 | 81.07 | 115.56 | 80.51 | 300 |
| trec-covid | Python native | 50 | 19.4 | 49.39 | 62.38 | 104.36 | 51.47 | 104.36 | 44.41 | 50 |
| trec-covid | DataFusion SQL | 50 | 12.9 | 51.25 | 68.09 | 580.76 | 77.55 | 580.76 | 232.88 | 50 |
| trec-covid | pg_endpoint | 50 | 11.2 | 53.08 | 108.91 | 558.17 | 89.10 | 558.17 | 282.12 | 50 |
| trec-covid | ES gateway | 50 | 2.1 | 465.60 | 482.23 | 518.40 | 465.34 | 518.40 | 465.60 | 50 |
| t2retrieval | Python native | 100 | 36.0 | 26.89 | 43.74 | 66.10 | 27.77 | 81.30 | 29.26 | 100 |
| t2retrieval | DataFusion SQL | 100 | 33.2 | 29.63 | 46.82 | 68.40 | 30.16 | 83.30 | 318.87 | 100 |
| t2retrieval | pg_endpoint | 100 | 32.6 | 30.13 | 47.27 | 68.79 | 30.71 | 82.98 | 405.42 | 100 |
| t2retrieval | ES gateway | 100 | 0.98 | 1,007 | 1,197 | 1,304 | 1,025 | 1,440 | 1,007 | 100 |
| msmarco-passage | Python native | 50 | 0.71 | 1,409 | 2,119 | 2,965 | 1,415 | 2,965 | 1,259 | 10 |
| msmarco-passage | DataFusion SQL | 50 | 0.71 | 1,408 | 2,116 | 2,967 | 1,415 | 2,967 | 1,410 | 10 |
| msmarco-passage | pg_endpoint | 50 | 0.72 | 1,383 | 2,084 | 2,903 | 1,392 | 2,903 | 1,433 | 10 |
| msmarco-passage | ES gateway | 20 | 0.18 | 5,402 | 6,164 | 8,605 | 5,530 | 8,605 | 5,402 | 20 |
| mmarco-zh | Python native | 50 | 1.02 | 1,037 | 2,038 | 2,547 | 978.65 | 2,547 | 110.89 | 10 |
| mmarco-zh | DataFusion SQL | 50 | 1.00 | 1,054 | 2,079 | 2,592 | 998.37 | 2,592 | 311.10 | 10 |
| mmarco-zh | pg_endpoint | 50 | 1.02 | 1,037 | 2,033 | 2,553 | 982.50 | 2,553 | 273.91 | 10 |
| mmarco-zh | ES gateway | 20 | 0.19 | 4,831 | 7,264 | 7,745 | 5,211 | 7,745 | 4,831 | 20 |

native/SQL/pg_endpoint 的 QPS 与 p50/p90/p99 来自 ID-only 计时遍（与 T8 及此前三入口基准口径一致）；ES 的 `_search` 为端到端 HTTP 计时，包含候选检索、回表精确校验/全局重打分与 `_source`（本基准只请求 `source_id`），故 ES QPS 与 ID-only QPS 不是同等工作量，不能直接当作引擎性能倍数（其成本随 ES 数据文件数/字节数增长，见 T9-7）。**得分投影 p50**：native/SQL/pg_endpoint 为另行测量、不计入 QPS；ES 的 `_search` 同时返回 `_score`，故 ES 该列等于其 p50，不是另一次测量、也不存在单独的 ES 得分遍。SQL/pg_endpoint 的宽得分投影明显慢于 ID-only 首遍。**分位数方法**：p50/p90/p99 使用 nearest-rank（`round((n-1)*q)`），因此 50 条查询的 p99 即最大值、20 条 ES 样本的 p99 也即最大值，仅作量级参考。mMARCO CDC 后三入口 p50 1,037–1,054 ms、p90 2,033–2,079 ms、p99 2,547–2,592 ms、QPS 1.00–1.02；逐查询延迟从 34 ms 到 2,547 ms，取决于查询词项的 postings 规模。**8.84M 得分投影 p50 只覆盖前 10 条查询**，不能与该表 50 条全量 ID-only p50 直接比较：MS MARCO CDC 后 native 得分 p50 1,258.54 ms 对应前 10 条 ID-only 中位约 1,311 ms（50 条全量 p50 1,408.79 ms）。mMARCO 得分遍同样只采样前 10 条，其 ID-only 延迟中位约 110 ms（前 10 条内三入口中位 109.5–112.3 ms），因此 native 得分 p50 110.89 ms 与该子集一致，不能与 50 条全量 p50 1,037 ms 直接比较；SQL/PG 得分 p50 311.10/273.91 ms 才体现宽投影增量。T9-R 隔离复跑中 8.84M CDC 后三入口的 p90/p99 与得分投影尾为确定性 live 统计/宽投影成本（MS MARCO p99 2,903–2,955 ms；mMARCO 2,577–2,594 ms，得分 p90 1,874–2,050/1,127–1,251 ms），见 T9-R-3。

#### T9-3c compaction 后查询性能

| 数据集 | 入口 | 计时查询数 | QPS | p50 (ms) | p90 (ms) | p99 (ms) | mean (ms) | max (ms) | 分数投影 p50 (ms) | 分数投影查询数 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scifact | Python native | 300 | 159.6 | 6.15 | 6.70 | 8.91 | 6.26 | 10.72 | 6.33 | 300 |
| scifact | DataFusion SQL | 300 | 112.8 | 8.73 | 9.31 | 10.56 | 8.86 | 16.09 | 31.20 | 300 |
| scifact | pg_endpoint | 300 | 101.9 | 9.68 | 10.47 | 12.76 | 9.82 | 14.68 | 35.57 | 300 |
| scifact | ES gateway | 300 | 12.6 | 79.37 | 85.16 | 89.93 | 79.55 | 100.89 | 79.37 | 300 |
| trec-covid | Python native | 50 | 65.0 | 14.66 | 18.52 | 47.60 | 15.39 | 47.60 | 14.66 | 50 |
| trec-covid | DataFusion SQL | 50 | 55.5 | 17.33 | 21.10 | 50.17 | 18.00 | 50.17 | 199.81 | 50 |
| trec-covid | pg_endpoint | 50 | 53.0 | 17.81 | 22.26 | 50.68 | 18.87 | 50.68 | 247.97 | 50 |
| trec-covid | ES gateway | 50 | 2.3 | 429.49 | 446.02 | 485.86 | 430.15 | 485.86 | 429.49 | 50 |
| t2retrieval | Python native | 100 | 134.7 | 7.33 | 8.64 | 10.00 | 7.42 | 11.37 | 7.91 | 100 |
| t2retrieval | DataFusion SQL | 100 | 98.7 | 9.93 | 11.30 | 12.62 | 10.13 | 13.95 | 294.48 | 100 |
| t2retrieval | pg_endpoint | 100 | 89.7 | 10.91 | 12.42 | 14.82 | 11.15 | 14.92 | 390.99 | 100 |
| t2retrieval | ES gateway | 100 | 1.00 | 977.97 | 1,180 | 1,310 | 1,002 | 1,345 | 977.97 | 100 |
| msmarco-passage | Python native | 50 | 27.7 | 30.70 | 58.54 | 105.47 | 36.10 | 105.47 | 41.10 | 10 |
| msmarco-passage | DataFusion SQL | 50 | 9.6 | 35.95 | 102.39 | 953.46 | 104.66 | 953.46 | 217.92 | 10 |
| msmarco-passage | pg_endpoint | 50 | 24.9 | 35.01 | 62.86 | 109.70 | 40.22 | 109.70 | 205.88 | 10 |
| msmarco-passage | ES gateway | 20 | 0.24 | 4,085 | 4,257 | 4,539 | 4,091 | 4,539 | 4,085 | 20 |
| mmarco-zh | Python native | 50 | 39.6 | 21.18 | 45.17 | 77.67 | 25.23 | 77.67 | 12.82 | 10 |
| mmarco-zh | DataFusion SQL | 50 | 35.4 | 24.40 | 48.38 | 79.97 | 28.22 | 79.97 | 208.54 | 10 |
| mmarco-zh | pg_endpoint | 50 | 33.5 | 25.20 | 49.08 | 91.64 | 29.82 | 91.64 | 175.99 | 10 |
| mmarco-zh | ES gateway | 20 | 0.24 | 4,163 | 4,360 | 4,553 | 4,114 | 4,553 | 4,163 | 20 |

MS MARCO 的 SQL compaction 后 QPS 9.6 由 q25–q31 连续 7 条中的 4 条慢查询主导（509.12 / 953.46 / 919.98 / 897.39 ms，qids 115704/925766/669979/114037）；p50 35.95 ms、p90 102.39 ms。同阶段 native/PG 同 4 条为 10.8–36.3 / 14.4–40.4 ms，top-100 完全一致；这 4 条在初始阶段为 20.9/37.7/17.2/20.9 ms。SQL 其余 46 条均值 42.46 ms、QPS≈23.55（q0–q24 均值 39.2 ms、q32–q49 均值 40.0 ms），q26/27/30 也轻度抬高（102/74/75 ms），异常集中在 q25–q31 的连续窗口。**T9-R 隔离复跑中该块未复现**：SQL 全部 50 条 max 108.30 ms、p99 108.30 ms、p50 33.86 ms、QPS 25.80（native 27.81、PG 24.98，SQL 为 native 的 92.8%，无短时停顿）；结合原始运行存在同机并发/未静默 IO（如 TREC CDC 窗口 29–35 条工具命令/min、MS 初始构建 20–30 条/min），原块归因为环境/IO/写回干扰，不是 SQL 引擎停顿。mMARCO compaction 后三入口 p50 21.18–25.20 ms、QPS 33.5–39.6，ES 4,163 ms（QPS 0.24），与初始 20.02–27.29 ms 同一量级。**ES 口径更正**：T9-R-4 拆分显示 CDC 后 ES 的增量来自 `lease`（live 统计：MS 31→1,374 ms、mMARCO 22→915 ms）与 `fetch`（候选回表）；compaction 后 `lease` 恢复到 31/22 ms、`fetch` 仍高（3,728/3,726 ms，数据文件 3,161/3,017 个不减少），故总延迟接近初始但略高（MS 3,999→4,128 ms；mMARCO 3,997→4,109 ms），不是“完全不恢复”。另：mMARCO 初始阶段 PG 单条 701.50 ms（q3）在隔离复跑中降至 max 80.34 ms（QPS 22.29→35.71）；TREC-COVID CDC 后 SQL 3/50、PG 5/50 超过 200 ms（p99 580.76/558.17 ms）在隔离复跑中降至 p99 106.43/108.00 ms（QPS 12.90/11.22→19.12/18.63）。隔离复跑仍有写回/PK 定位缓存型环境尾（MS 初始 PG、mMARCO compaction 后 SQL/PG、mMARCO 初始 PG 得分遍），见 T9-R-2。

#### T9-4 质量、得分与一致性

| 数据集 | 阶段 | native nDCG@10 | SQL/PG nDCG@10 | ES nDCG@10 | ES 子集 native nDCG@10 | native top1 均分 | SQL/PG top1 均分 | ES top1 均分（同计分集） | SQL/PG top-10 顺序一致 | ES top-10 完全相等；元素重合 | ES top-100 完全相等；元素重合 | ES 分数差 mean / max（对数） |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scifact | initial | 0.6611 | 0.6611 | 0.6617 | 同全量 | 32.52 | 32.52 | 32.23 | 300/300；300/300 | 243/300；98.1% | 49/300；98.6% | 0.1157 / 1.3280（29,581 对） |
| scifact | after_upsert | 0.6640 | 0.6640 | 0.6643 | 同全量 | 32.71 | 32.71 | 32.42 | 300/300；300/300 | 228/300；97.6% | 38/300；98.6% | 0.1188 / 1.3816（29,577 对） |
| scifact | after_compaction | 0.6640 | 0.6640 | 0.6643 | 同全量 | 32.71 | 32.71 | 32.42 | 300/300；300/300 | 228/300；97.6% | 38/300；98.6% | 0.1188 / 1.3816（29,577 对） |
| trec-covid | initial | 0.5696 | 0.5696 | 0.5594 | 同全量 | 26.18 | 26.18 | 25.99 | 50/50；50/50 | 28/50；95.4% | 1/50；97.0% | 0.1929 / 1.2576（4,851 对） |
| trec-covid | after_upsert | 0.5677 | 0.5677 | 0.5590 | 同全量 | 26.48 | 26.48 | 26.28 | 50/50；50/50 | 26/50；94.4% | 2/50；97.0% | 0.1985 / 1.3018（4,849 对） |
| trec-covid | after_compaction | 0.5681 | 0.5681 | 0.5590 | 同全量 | 26.48 | 26.48 | 26.28 | 50/50；50/50 | 26/50；94.4% | 2/50；97.0% | 0.1985 / 1.3018（4,849 对） |
| t2retrieval | initial | 0.5559 | 0.5559 | 0.5546 | 同全量 | 36.64 | 36.64 | 36.45 | 100/100；100/100 | 80/100；97.9% | 16/100；98.4% | 0.1365 / 1.7095（9,842 对） |
| t2retrieval | after_upsert | 0.5593 | 0.5593 | 0.5569 | 同全量 | 36.82 | 36.82 | 36.62 | 100/100；100/100 | 81/100；98.1% | 11/100；98.3% | 0.1387 / 1.7273（9,831 对） |
| t2retrieval | after_compaction | 0.5593 | 0.5593 | 0.5569 | 同全量 | 36.82 | 36.82 | 36.62 | 100/100；100/100 | 81/100；98.1% | 11/100；98.3% | 0.1387 / 1.7273（9,831 对） |
| msmarco-passage | initial | 0.1947 | 0.1947 | 0.1546 | 0.1612 | 29.96 | 29.96 | 29.86 | 50/50；50/50 | 20/20；100.0% | 0/20；97.8% | 0.0873 / 0.9600（977 对） |
| msmarco-passage | after_upsert | 0.1951 | 0.1951 | 0.1555 | 0.1621 | 29.96 | 29.96 | 29.86 | 50/50；50/50 | 20/20；100.0% | 0/20；97.8% | 0.0876 / 0.9610（977 对） |
| msmarco-passage | after_compaction | 0.1951 | 0.1951 | 0.1555 | 0.1621 | 29.96 | 29.96 | 29.86 | 50/50；50/50 | 20/20；100.0% | 0/20；97.8% | 0.0876 / 0.9610（977 对） |
| mmarco-zh | initial | 0.0852 | 0.0852 | 0.0315 | 0.0315 | 46.26 | 46.26 | 46.19 | 50/50；50/50 | 17/20；98.0% | 0/20；97.9% | 0.1368 / 1.3161（977 对） |
| mmarco-zh | after_upsert | 0.0852 | 0.0852 | 0.0315 | 0.0315 | 46.25 | 46.25 | 46.18 | 50/50；50/50 | 16/20；97.5% | 1/20；97.8% | 0.1352 / 1.3177（975 对） |
| mmarco-zh | after_compaction | 0.0852 | 0.0852 | 0.0315 | 0.0315 | 46.25 | 46.25 | 46.18 | 50/50；50/50 | 16/20；97.5% | 1/20；97.8% | 0.1352 / 1.3177（975 对） |

**列定义与重合率口径**：`SQL/PG top-10 顺序一致` 的两个值分别为 SQL 与 PG 相对 native 的 top-10 顺序完全一致查询数（全部阶段均为全部查询；pgwire 浮点末位差见正文）。`ES top-10/top-100 完全相等` 为整组集合完全相同的查询数；同列的 `元素重合` 为逐查询交集元素数 /（k × 查询数）：五数据集三阶段 top-10 元素重合率为 94.4%–100%（SciFact 97.6%–98.1%、TREC-COVID 94.4%–95.4%、T2Retrieval 97.9%–98.1%、MS MARCO 100%、mMARCO 97.5%–98.0%），top-100 为 97.0%–98.6%（SciFact 98.6%、TREC-COVID 97.0%、T2Retrieval 98.3%–98.4%、MS MARCO 97.8%、mMARCO 97.8%）。因此 `完全相等 0/20` 等是整组完全一致口径，不代表候选大量缺失。ES 与 native 的 BM25 公式/IDF 口径不同，不要求逐条 score/顺序相等。

**计分查询集与 top1/分数差**：`ES 子集 native nDCG@10` 仅在 ES 采样查询时给出同 20 条子集对照（“同全量”表示 ES 使用全部查询）。8.84M 上 native/SQL/pg_endpoint 得分投影只跑前 10 条查询，而 ES 的 20 条 `_search` 均返回分数；为同子集比较，表中 `ES top1 均分` 与 `ES 分数差`（公共文档上的绝对分数差 `|ES − native|`）按与 native 重叠的 10 条计分查询计算（MS MARCO 977 对、mMARCO 977/975 对），不与 native 的 10 条直接比较；ES 全 20 条 top1 均分为 29.42（MS MARCO）与 41.67（mMARCO）。SciFact/TREC-COVID/T2Retrieval 为全查询计分。

MS MARCO 的 ES 仅对 50 条中的前 20 条采样：同 20 条子集上 native nDCG@10 为 0.1612/0.1621，ES 为 0.1546/0.1555；ES 与 native 的 top-10 集合 20/20 完全相等、顺序完全一致 7/20（初始）与 6/20（CDC/compaction 后），top-100 元素重合 97.8%（1,956/2,000）。mMARCO 的 ES 同样取前 20 条：该子集上 native/SQL/PG 与 ES 的 nDCG@10 均为 0.0315（全量 50 条 native 为 0.0852，前 20 条本身质量较低，不能直接对比全量）；ES 与 native 的 top-10 集合 16–17/20 完全相等、元素重合 97.5%–98.0%（196/200 初始、195/200 之后），顺序完全一致 7–8/20，top-100 元素重合 97.8%（1,957/2,000 初始、1,955/2,000 之后），top-100 集合完全相等 0–1/20。mMARCO 的 CDC 后 vs compaction 后：native/SQL/PG 的 top-10 与 top-100 集合均 50/50 一致，nDCG@10 与 top1 均分相同；top-10 顺序 49/50（唯一差异是两条文档 55.609318 分并列、tie 顺序不同），top-100 顺序 37/50（并列/微浮点差异，公共文档最大分差 7.6e-6）；ES 20/20 逐查询完全一致。

#### T9-5 RSS 峰值（MiB）

| 数据集 | shared 构建 HWM | 初始维护 HWM | CDC 维护 HWM | compaction 维护 HWM | 网关 HWM | PG server HWM | native worker | SQL ID-only steady / 峰值 | pg_endpoint client | ES client |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scifact | 241 | 152 | 154 | 154 | 234 | 585 | 138 | 178 / 533 | 42 | 29 |
| trec-covid | 814 | 607 | 292 | 166 | 832 | 1,046 | 175 | 214 / 785 | 47 | 34 |
| t2retrieval | 1,237 | 983 | 387 | 157 | 951 | 1,620 | 249 | 291 / 1,375 | 41 | 28 |
| msmarco-passage | 2,997 | 5,071 | 427 | 156 | 5,996 | 6,215 | 790 | 770 / 1,128 | 47 | 34 |
| mmarco-zh | 3,071 | 4,601 | 467 | 168 | 6,097 | 5,060 | 861 | 883 / 1,304 | 47 | 34 |

各 worker 为独立子进程的 `VmHWM`（查询 worker 取三阶段最大）；网关/PG server 取阶段采样与 CDC 写入、compaction 窗口最大；维护进程取初始/CDC/compaction 三窗口最大。**不可跨列直接比较**：native worker 与 SQL worker 是进程内引擎（Python + PyArrow + Rust/DataFusion + 加载的索引/候选行/宽投影都算在同一进程），所以 8.84M 上 native 峰值 790/861 MiB、SQL 稳态 770/883 MiB（峰值 1,128/1,304 MiB）主要对应 shared 索引 656.7/721.3 MiB 加进程基线；`pg_endpoint client`（41–47 MiB）与 `ES client`（28–34 MiB）只是薄客户端（psycopg / http.client），查询引擎在独立的 `PG server HWM`（585–6,215 MiB，含 compaction 重建）与 `网关 HWM`（234–6,097 MiB，含 ES CDC 写入/查询）列里，薄客户端只持有返回的 ID/分数。基线差也体现在 setup：native 约 106–115 MiB、SQL 约 125–134 MiB，而 pg client 38–46 MiB、ES client 26–34 MiB（import 约 25–34 MiB）。`SQL ID-only steady` 是 warmup 后、宽得分投影前的稳态 RSS，峰值则包含 300/100/50/10 条（或采样）`text_score` 宽投影；例如 SciFact 为 178 → 533 MiB、TREC-COVID 214 → 785 MiB、T2Retrieval 291 → 1,375 MiB、MS MARCO 770 → 1,128 MiB、mMARCO 883 → 1,304 MiB（T2 文档长，宽投影峰值最突出）。native/ES worker 不含 SQL 宽得分投影；ES 的 `_search` 在计时中同时返回分数，其 worker 峰值含候选校验与响应处理。PG server 的峰值同样包含得分投影，且两个 8.8M 数据集的 PG server 峰值主要来自 compaction 重建（同一 `pg_endpoint` 进程内执行 `lakesoul_rebuild_index`）：MS MARCO 6,215 MiB、mMARCO 5,060 MiB，不是查询；仅看查询阶段，PG server 峰值为 MS MARCO 1,116 MiB（CDC 后）、mMARCO 1,274 MiB（CDC 后），与 native/SQL 同量级。mMARCO 与 MS MARCO 网关的 HWM 6,097/5,996 MiB 出现在 ES CDC 写入与 CDC 后查询阶段；mMARCO 初始维护 worker 4,601 MiB 来自 `jieba` 重建 ES 索引，是五数据集维护峰值第二高（最高为 MS MARCO 5,071 MiB）。T9 测量时未新增缓存或独立维护进程，RSS 硬线沿用 2026-12 下旬受控 A/B 结论（多桶并行维护最坏 +8.5%、三入口查询 RSS ≤+1.4%）。

#### T9-6 CDC 验证、释放与环境探针

| 数据集 | CDC 验证 initial / after_upsert / after_compaction | 标记检查/入口/阶段 | 哨兵 initial / after_upsert / after_compaction 命中 | S3 剩余对象 | 剩余表 | 队列残余 | 进程/子进程已停 | 释放对象数 | 释放字节 | S3 list p50/p99 开始→结束 (ms) | wall (s) |
|---|---|---:|---|---:|---:|---:|---|---:|---:|---|---:|
| scifact | 通过 / 通过 / 通过 | 32 | 0 / 100 / 100 | 0 | 0 | 0 | 是 | 22 | 12.8 MiB | 2.17/3.95 → 2.00/3.60 | 182 |
| trec-covid | 通过 / 通过 / 通过 | 32 | 0 / 100 / 100 | 0 | 0 | 0 | 是 | 199 | 288.8 MiB | 2.04/3.72 → 2.03/4.52 | 252 |
| t2retrieval | 通过 / 通过 / 通过 | 32 | 0 / 100 / 100 | 0 | 0 | 0 | 是 | 238 | 541.6 MiB | 2.02/3.80 → 2.36/4.35 | 766 |
| msmarco-passage | 通过 / 通过 / 通过 | 16 | 0 / 100 / 100 | 0 | 0 | 0 | 是 | 3,256 | 5,376 MiB | 2.06/3.86 → 1.98/3.47 | 1,911 |
| mmarco-zh | 通过 / 通过 / 通过 | 16 | 0 / 100 / 100 | 0 | 0 | 0 | 是 | 3,111 | 5,903 MiB | 2.05/3.56 → 1.98/3.67 | 2,601 |

哨兵为 `lakesoulr39updatetoken`（期望命中的是全部 update+insert 文档；返回 top-k=100，故 after_upsert/after_compaction 阶段 hits=100 且全部属于期望集合即通过）。“标记检查/入口/阶段”为每阶段每入口的 stale+new 标记查询总数（32 或 16）；小/中语料每类 marker 8 个，8.8M 语料每类 4 个，另加哨兵查询。`初始 / CDC 后 / compaction 后` 三阶段均校验；S3 探针为 40 次 list 的 p50/p99，用于量化共享 MinIO 环境的尾部；`pg_select1_ms` 另见正文/JSON。

#### T9-7 结论与观察

**构建与 CDC 维护**

- 共享表构建由 Python 写数据与显式 `build_text_index` 组成；T2Retrieval 文档长（压缩后数据约 100 MiB），构建索引 30.57 s；TREC-COVID 171,332 篇只需 4.58 s；MS MARCO 8.84M 篇写入 76.47 s + 构建索引 133.38 s（数据/索引 960.5/656.7 MiB）；中文 mMARCO 8.84M 篇在 `jieba` 下写入 72.97 s + 构建索引 341.95 s（约为英文 `default` 的 2.6×），数据/索引 988.8/721.3 MiB。ES 侧 bulk 吞吐在 13.8K–38.8K docs/s；小/中语料的大头是初始维护追平（T2Retrieval 34.04 s、TREC-COVID 5.47 s），MS MARCO 的 ES `_bulk` 灌数 242.81 s（36,414 docs/s，3,098 个批次/文件）与初始追平 161.30 s 合计约 404 s；mMARCO 的 ES `_bulk` 228.11 s（38,761 docs/s，2,956 批/文件）与初始追平（`jieba` 建索引）391.28 s，合计约 619 s。
- 真实 CDC 写入：共享表按 `op` 批量写入，耗时在亚秒到秒级（MS MARCO 150,000 行 1.29 s，87 个数据文件）；ES 侧由 `_delete_by_query`（按 `source_id` 精确删除，需扫描表）与 `_bulk` 组成，删除成本明显高于插入：TREC-COVID 删 25,699 行 2.94 s、插 25,699 行 1.65 s；T2Retrieval 删/插各 17,790 行 2.26 s/1.31 s；MS MARCO 删 125,000 行分 3 块共 72.93 s（约 1,714 行/s）、插 125,000 行 3.76 s（33,263 行/s），写后 ES 表 3,161 个数据文件；mMARCO 的 ES 删/插 125,000/125,000 行合计 82.44 s（删 3 块 78.17 s、插 43 批 3.72 s），写后 ES 表 3,017 个数据文件，共享表 86 个数据文件；mMARCO 共享表 150,000 行写入 1.35 s（86 个数据文件）。CDC 后统一维护把两表追平：T2Retrieval shared 6.98 s / ES 3.48 s，TREC-COVID shared 2.00 s / ES 0.83 s，MS MARCO shared 3.93 s / ES 2.19 s，mMARCO shared 10.20 s / ES 5.52 s（`jieba` 增量建索引慢于英文），SciFact 均为亚秒级；增量 CDC 使用 `cdc_delta` split + mutation 链，不再全量重建。
- 文本索引 compaction 的耗时与一次全量重建同量级：SciFact 0.29 s、TREC-COVID 4.70/5.15 s、T2Retrieval 30.72/32.82 s、MS MARCO shared 126.73 s / ES 160.17 s、mMARCO shared 339.37 s / ES 391.19 s；之后统一维护仅需约 0.16 s 复核并推进 commit（全部数据集 0.16 s；MS MARCO 的 CDC 维护进程窗口含约 30 s 退出等待，表追平本身为 3.93/2.19 s）。compaction 只重建文本索引，数据文件与 CDC delta 保留（MS MARCO 仍为 87/3,161 个数据文件，mMARCO 仍为 86/3,017 个；mMARCO 索引重建后 shared/ES 索引由 734/912 MiB 变为 1,456/1,805 MiB，即新旧 generation 并存。自动 GC 存在，默认 `gc_enabled=true`、`gc_grace_seconds=3600`、`gc_keep_generations=1`，写后每 16 次写（进程内摊销）/维护循环每 300 s 触发、`lakesoul index_maintenance --once` 也会 sweep；T9 在 compaction 后数分钟内即查询并释放表，未等 1 h 宽限期，因此旧 generation 按设计保留）。

**查询性能（完整表格见 T9-3a/b/c）**

- **初始与 compaction 后**：native/SQL/`pg_endpoint` 在所有数据集上都处于毫秒级（SciFact 6–10 ms、TREC-COVID 15–18 ms、T2Retrieval 7–11 ms、MS MARCO 30–36 ms、mMARCO 20–27 ms）；这是单 split、无 mutation 的索引快路径量级。compaction 把 CDC 后的 base + delta 合并回单 split 后，p50/p99 基本恢复到初始水平（TREC-COVID native 49.4 → 14.7 ms；T2Retrieval 26.9 → 7.3 ms；MS MARCO SQL/PG 1,408/1,383 → 36/35 ms；mMARCO native/SQL/PG 1,037/1,054/1,037 → 21.18/24.40/25.20 ms，ES 4,831 → 4,163 ms）。mMARCO 初始阶段 PG 有一条 701.50 ms 尾延迟（原报告 q3，实际第 4 条；p50 27.29 ms、p90 55.57 ms；同查询 native/SQL 为 11.1/13.3 ms）；SciFact 初始阶段 SQL 有一条 355.17 ms 单次尾（原报告 q167，实际第 168 条；p50 8.70 ms、p99 13.11 ms；后续两阶段 max 为 14.95/16.09 ms）。两条在 T9-R 隔离复跑中均未复现（mMARCO PG max 80.34 ms；SciFact SQL max 16.56 ms），归因为原始运行的同机并发/IO 干扰；隔离复跑残差尾见 T9-R-2。
- **CDC 后（未 compaction）**：索引是 base + delta 多 split，且存在 mutation 链，普通查询必须使用 live 统计（排除被 mutation 隐藏的 base 文档并重算语料文档数、token 总数与词项 df）。在 8.84M 语料上这项成本被显著放大：MS MARCO native 1,408.79 ms、SQL 1,407.72 ms、PG 1,382.70 ms（p50），QPS 约 0.7；mMARCO native 1,037.12 ms、SQL 1,054.23 ms、PG 1,036.89 ms（p50），QPS 1.00–1.02；三者 p50 几乎相同，说明共同瓶颈在 live BM25 统计计算，而不是某个入口的客户端、协议或网络开销。mMARCO 的逐查询延迟从 34 ms 到 2,547 ms（p90 约 2.0–2.1 s、p99 约 2.5–2.6 s），随查询词项的 postings 规模变化；中文 `jieba` 查询的 p50 低于英文 MS MARCO，但高 postings 查询仍达 2 s 级。T2Retrieval（118,605 篇）同口径为 26.89 ms，SciFact 为 7.31 ms；成本随语料与词项 postings 规模增长。compaction 后 mutation 为空，查询直接使用索引内统计，MS MARCO 恢复至 30.70/35.95/35.01 ms；原始 QPS 为 27.70/9.55/24.86，其中 SQL 受 q25–q31 内 4 条 0.51–0.95 s 慢查询影响，T9-R 隔离复跑为 27.81/25.80/24.98（SQL 无停顿，见 T9-R-1/2），mMARCO 恢复至 21.18/24.40/25.20 ms、QPS 39.6/35.4/33.5（T9-R 隔离值 39.52/27.16/10.78，后二者受环境尾影响）。**这是 T9 测量时（共享缓存改造前）保证 live 统计正确性的代价；缓存阶段已增加 shard snapshot 级有界统计缓存与 single-key 并发去重，查询级/跨 shard live 统计仍需按查询词计算，本文数值作为改造前基线保留；共享缓存阶段的初始单 split 四入口实测见 T10。**
- **SQL / `pg_endpoint` 尾延迟与 QPS 口径**：原始 T9 中 TREC-COVID CDC 后 SQL 3/50、PG 5/50 条超过 200 ms（SQL 378/454/581 ms、PG 216–558 ms，p99 580.76/558.17 ms；同阶段 native p99 104.36 ms），MS MARCO compaction 后 SQL 的 QPS 9.55 来自 q25–q31 内 4 条 509–953 ms 慢查询。**T9-R 隔离复跑中这些块状尾全部消失**（TREC p99 106.43/108.00 ms、QPS 19.12/18.63；MS SQL max 108.30 ms、QPS 25.80；SciFact SQL max 16.56 ms；mMARCO PG max 80.34 ms），原运行期间的并发工具活动与未静默 IO 被认定为来源（TREC CDC 窗口 29–35 条命令/min、MS 初始 20–30 条/min）；详见 T9-R-1/2。T9-R 隔离复跑仍在 MS 初始 PG、mMARCO compaction 后 SQL/PG 与 mMARCO 初始 PG 得分遍观察到 0.23–1.02 s 写回/PK 定位缓存型环境尾（T9-R-2）；30 s 静默复跑使 PG ID 尾消失但尾部转向 SQL 得分遍，说明其环境/缓存 IO 本质。原始值保留在 T9-3 表与 T9-9；QPS 是顺序单客户端 `n / 总墙钟`，对少数慢查询极敏感，应与 p50/p90/p99 一起解读。
- **ES 网关**：ES 计时是 `_search` 端到端 HTTP，包含候选检索、候选回表读取（每查询最多 1,000 个）、重新分词与全局 BM25 重打分、与 `_source`（本基准只请求 `source_id`）。T9-R-4 的阶段拆分（T9-R 隔离运行）给出：初始 `shard_search` p50 0.7/9.1/1.9/29.1/17.8 ms（SciFact/TREC/T2/MS MARCO/mMARCO），与 native ID-only p50（6.2/14.3/7.2/29.6/20.1 ms）同量级；但 `fetch` 占 53%/89%/56%/91%/91%，`verify` 占 41%/7%/41%/≤1.1%/≤1.1%，8.84M 的 `fetch` 为 3,667/3,657 ms、`files` 254/233 ms、`shard_search` 29.1/17.8 ms。**ES QPS 低是真实的端到端网关成本（候选回表/校验 + 约 3,000 个 ES 数据文件），不是 BM25 索引检索慢，也不能与 native/SQL/PG 的 ID-only QPS（shared 表 11–87 个文件）直接比较为引擎性能倍数。** CDC 后 ES 增量主要来自 `lease`（live 统计：MS 31→1,374 ms、mMARCO 22→915 ms）与 `fetch`；compaction 后 `lease` 恢复（31/22 ms），`fetch` 仍高（3,728/3,726 ms，数据文件不减少），总延迟接近初始但略高约 3%（MS 3,999→5,436→4,128 ms；mMARCO 3,997→4,884→4,109 ms），ES QPS 0.18/0.19→0.25/0.24–0.25；旧文“ES 不恢复”已更正。8.84M 上 ES 只跑 50 条中的前 20 条（warmup 5），候选回表校验是主成本；本阶段未加 index-only 快路径或缓存，网关优化属于后续阶段。
- **得分投影**：native 的分数投影与 ID-only 基本同量级；SQL / `pg_endpoint` 投影 `text_score(...)` 会走宽投影/校验计划，耗时显著更高：SciFact 27–37 ms、TREC-COVID 180–282 ms、T2Retrieval 269–405 ms；MS MARCO 初始 SQL 555.46 ms、PG 169.01 ms（ID-only 33.11/33.53 ms），CDC 后随 live 统计升至 1,409.71/1,432.58 ms，compaction 后 217.92/205.88 ms；mMARCO 初始 SQL/PG 139.68/149.68 ms、native 12.22 ms，CDC 后 311.10/273.91 ms、native 110.89 ms，compaction 后 208.54/175.99 ms、native 12.82 ms；8.8M 上只采样前 10 条（MS MARCO CDC 后 native 得分 p50 1,258.54 ms 对应前 10 条 ID-only 中位约 1,311 ms，不能与 50 条全量 p50 1,408.79 ms 直接比较；mMARCO CDC 后 native 110.89 ms 对应前 10 条 ID-only 中位约 112 ms，不能与 50 条全量 p50 1,037 ms 直接比较；初始/compaction 后同理）。生产上若只需要 ID 列表，应避免在 SQL 中宽投影 `text_score`；需要分数时参考 T9-3 的分数投影列。
- 首个查询的冷启动、以及每阶段 warmup（默认 20 条；8.8M ES 为 5 条）不计入 QPS/p50；每入口独立进程，避免跨入口缓存或共享状态；单客户端顺序查询，不包含并发。8.84M 上首条宽得分投影为 0.17–1.06 s（SQL/PG；native 9.5–36.3 ms），T9-R 已增加 1 条不计时得分 warmup，并把首条记入 `score_warmup_ms`（T9-R-3；T9-3 原始表的得分遍未含该 warmup）。

**质量、得分与一致性（见 T9-4）**

- **native / SQL / `pg_endpoint` 三者逐查询一致**：在全部五个数据集的全部三阶段、同一阶段内，top-10 顺序与 top-100 集合均完全一致（SciFact 300/300、TREC-COVID 50/50、T2Retrieval 100/100、MS MARCO 50/50、mMARCO 50/50）；nDCG@10 与 top-1 均分一致，SQL 分数差为 0，pgwire 仅浮点末位差异（MS MARCO 实测 max 1.89e-6，mMARCO max 3.63e-6，SciFact/T2 约 3.7e-6，全部 ≤ 3.8e-6）。
- **ES 与 native 的差异来自 BM25 实现/分词口径，且采样时须同子集比较**：SciFact/TREC-COVID/T2Retrieval 上两者 nDCG@10 可高可低（SciFact 0.6617 vs 0.6611，TREC-COVID 0.5594 vs 0.5696，T2Retrieval 0.5546 vs 0.5559）。按“整组 top-10 集合完全相等”的查询比例，三阶段为 52%–100%（TREC-COVID 26–28/50、T2Retrieval 80–81/100、SciFact 228–243/300、MS MARCO 20/20、mMARCO 16–17/20）；但这**不是**逐查询元素重合率：五数据集 top-10 元素重合率为 94.4%–100%（SciFact 97.6%–98.1%、TREC-COVID 94.4%–95.4%、T2Retrieval 97.9%–98.1%、MS MARCO 100%、mMARCO 97.5%–98.0%），top-100 元素重合率为 97.0%–98.6%（SciFact 98.6%、TREC-COVID 97.0%、T2Retrieval 98.3%–98.4%、MS MARCO 97.8%、mMARCO 97.8%）。因此“top-100 集合完全相等 0/20”等只是整组完全一致口径，不代表候选大量缺失。MS MARCO 的 ES 只跑 50 条中的前 20 条，不能把其 0.1546 与 50 条全量的 0.1947 直接比较：同为这 20 条子集时 native 为 0.1612/0.1621、ES 为 0.1546/0.1555，且 top-10 集合 20/20 完全相等、顺序完全一致 7/20（初始）与 6/20（CDC/compaction 后），top-100 元素重合 97.8%（1,956/2,000）。mMARCO 同样只跑前 20 条，该子集上 native/SQL/PG 与 ES 的 nDCG@10 **均为 0.0315**（全量 50 条 native 为 0.0852：前 20 条本身质量较低，不能拿 ES 的 0.0315 对比全量 0.0852）；ES 与 native 的 top-10 集合 16–17/20 完全相等、元素重合 97.5%–98.0%（196/200 初始、195/200 之后）、顺序完全一致 7–8/20，top-100 元素重合 97.8%（1,957/2,000 初始、1,955/2,000 之后），top-100 集合完全相等 0–1/20。**计分集差异**：8.84M 上 native/SQL/PG 只对前 10 条查询计分，ES 对 20 条均计分；T9-4 的 ES top1 均分与分数差按同 10 条重叠查询计算（ES 全 20 条 top1 均分为 29.42（MS MARCO）/41.67（mMARCO），不能与 native 的 10 条直接比较）。这些是网关 BM25 公式/IDF 与 tokenization 的实现差异，不是索引缺失或 CDC 可见性错误。
- **CDC 后与 compaction 后的 ES 一致性**：修复后，在全部五个数据集上，ES 的 `after_upsert` 与 `after_compaction` 逐查询 top-10 顺序、top-100 集合、分数全部一致（SciFact 300/300、TREC-COVID 50/50、T2Retrieval 100/100、MS MARCO 20/20、mMARCO 20/20，分数差 0）。这是网关改用 live 统计的直接证据。
- **CDC 后多 split 与 compaction 后单 split 的 native 差异（读时合成前历史结果）**：SciFact、T2Retrieval 与 MS MARCO 在 `after_upsert` 与 `after_compaction` 之间逐查询完全一致（300/300、100/100、50/50）。TREC-COVID 有 10/50 条查询的 top-10 顺序变化（top-10 集合 49/50、top-100 集合 47/50 相同），nDCG@10 从 0.5677 变为 0.5681；mMARCO 的 top-10 与 top-100 **集合均 50/50 相同**、nDCG/top1 均分相同，但 top-10 顺序 49/50（唯一差异是两条文档并列 55.609318 分、tie 顺序不同），top-100 顺序 37/50（并列/微浮点差异，公共文档最大分差 7.6e-6）。当时 TREC-COVID 的差异来自 CDC 后按 base/delta split 分别取候选后再按 live 统计全局重排，与 compaction 后单 split 全量排序存在候选预算相关的小幅差异；读时合成后，同一 shard 内不再有 per-split 候选截断。mMARCO 的差异仅是近乎相等分数的 tie 顺序，并无候选丢失。两者排序分数均与 live 语料一致，不是陈旧文档可见性错误（CDC 标记与哨兵全部通过）。ES 自身对候选做全量校验与重打分，两阶段完全一致。
- **CDC 标记与哨兵**：三阶段、四入口、全部五个数据集的标记查询与哨兵验证均通过（T9-6）：旧 `zzold`/`zzdel` 不可见，新 `zznew`/`zzins` 可见且排第一，哨兵在初始阶段不可见、CDC 后与 compaction 后返回 top-100 全部属于 update+insert 文档（mMARCO 每类 4 个 marker，共 8 个旧 marker + 8 个新 marker、16 次标记查询；哨兵 expected=125,000，after/compaction 命中 100 且全部属于期望集合）。质量变化（如 TREC-COVID nDCG 0.5696 → 0.5677/0.5681）来自真实 CDC 语料变化与读时合成前的多 split 候选差异，不是标记/可见性失败。

**RSS（见 T9-5）**

- T9 测量时未新增缓存、未新增独立文本维护进程，也未修改数据/索引格式；修复只改变“取 live 还是 inclusive 统计”的选择，不引入常驻结构。RSS 不增的受控 A/B 证据来自 2026-12 下旬的受控复测：并行维护最坏 +8.5%（8 bucket，446.1 vs 411.1 MiB），4 bucket 三路并行曾以 +10.05% 被驳回；查询 RSS 变化 ≤ +1.4%。T9 报告的是真实 CDC 全流程的绝对峰值，不替代该受控 A/B 结论。
- 主要峰值来源：共享表构建 Python 进程、统一维护进程、Python/SQL 查询 worker、网关进程与 PG server。长文档/大语料会显著抬高它们：MS MARCO 的 shared 构建 HWM 2,997 MiB、初始维护 HWM 5,071 MiB；mMARCO 的 shared 构建 HWM 3,071 MiB、初始维护 HWM 4,601 MiB（`jieba` 重建 ES 索引，为五数据集维护峰值第二高）；网关 HWM MS MARCO 5,996 MiB、mMARCO 6,097 MiB（均出现在 ES CDC 写入与 CDC 后查询阶段，一次 `_search` 要在 3,000 左右文件上回表做候选校验（`_source` 仅请求 `source_id`））；PG server HWM MS MARCO 6,215 MiB、mMARCO 5,060 MiB，其主要峰值来自 compaction 重建（同一 `pg_endpoint` 进程内执行 `lakesoul_rebuild_index`），而非查询（mMARCO CDC 后查询阶段 PG server 峰值仅 1,274 MiB）。它们随语料与文件数增长，不是新缓存。
- 查询 worker 的峰值为 `VmHWM`，包含 warmup、计时遍与得分投影；QPS 只取 ID-only 计时遍。SQL worker 的 ID-only steady 明显低于含宽投影的峰值（SciFact 178 vs 533 MiB、TREC-COVID 214 vs 785 MiB、T2Retrieval 291 vs 1,375 MiB、MS MARCO 770 vs 1,128 MiB、mMARCO 883 vs 1,304 MiB）；native worker 峰值 MS MARCO 790 MiB、mMARCO 861 MiB。PG server 峰值同样包含得分投影与 8.8M 的 compaction 重建。维护 worker 的峰值取初始/CDC/compaction 三窗口最大（compaction 重建的 HWM 计入 PG server，因为重建经由 `pg_endpoint` 的 `lakesoul_rebuild_index`；compaction 维护复核窗口 154–168 MiB，最大为 mMARCO 168 MiB）；查询 worker 与网关峰值不含初建维护进程。注意 `pg_endpoint client` 与 `ES client` 是薄客户端（查询期 41–47/28–34 MiB；setup 期 pg client 低至 38 MiB），查询引擎内存在 `PG server`/`网关` 列；native/SQL worker 是进程内引擎，不能与薄客户端直接比较。

**释放与环境**

- 每个数据集结束后：删除共享表与 ES 表、停止网关/pg_endpoint 及其子进程、删除 MinIO 前缀下全部对象与本地 `upsert.jsonl.gz`；校验 `objects_remaining=0`、`tables_remaining=0`、`queue_rows_remaining=0`、`maintenance_gone=true`、`gateway_child_gone=true`（T9-6）。mMARCO 释放 3,111 个对象、5,903 MiB，本地 `upsert.jsonl.gz` 18.6 MB；MS MARCO 释放 3,256 个对象、5,376 MiB。全部五个数据集串行完成，未并行占用多份索引；mMARCO 全程墙钟 2,601 s。
- MinIO 环境探针在数据集开始/结束时各做 40 次 list：p50 约 2–3 ms、p99 约 4–6 ms（T9-6）；尾延迟分析时可作为共享对象存储基线。

#### T9-8 修复：CDC mutation 后 live BM25 统计口径

T9 期间发现并修复两处**只影响文本检索统计口径**的问题，未改 LakeSoul 表/快照/MOR/CDC/commit 语义，测量时也未新增缓存或维护进程：

1. **native 默认路径**：`rust/lakesoul-io/src/text/search.rs` 中，mutation-backed 多 split 的 plain 查询在调用方未显式传入统计量时使用了 inclusive stats（把被 mutation 隐藏的 base 文档计入 corpus）；T9 时改为默认使用 `live_stats_for_terms`。当时 mutation-free 多 split 仍使用 inclusive stats（其本身即 live 语料），单 split 仍使用本地统计，显式语法查询保持分片本地 stats 语义；读时 shard 合成后，同一 shard 内的多 split 使用合成 searcher 的 shard 级统计；mutation-backed/排除 shard 上的 plain 与显式 provider-aware 节点（term/phrase/boolean/boost）都使用 live/排除感知统计，`PhrasePrefixQuery` 仍使用 searcher 语料；跨 bucket 的显式语法仍保留 shard-local 统计。
2. **ES 网关全局重打分**：`rust/lakesoul-es-gateway/src/search.rs` 的候选校验/全局重打分原先调用 `shard_stats`（inclusive）；新增 `shard_live_stats` 包装并改用之，使网关与 SQL 执行器、native 默认路径使用同一 live 语料统计。
3. **回归**：新增 `mutation_backed_multi_split_uses_live_statistics_by_default`（`lakesoul-io`），构造 base+delta 两 split 与 mutation 链（update/delete/new），断言默认路径与显式 live 统计逐 ID 分数一致、`shard_live_stats` 返回 live `num_docs`，且旧/删除文档被隐藏。修复前该测试报 `id 3: default score 0.6075201 != live BM25 score 0.4904281`；修复后通过。
4. **端到端证据**：修复前 SciFact ES 在 `after_upsert` 的 nDCG@10 为 0.6657、top1 均分 32.49（与 `after_compaction` 的 0.6643/32.42 不一致）；修复后 `after_upsert` 与 `after_compaction` 完全一致（0.6643/32.42，top-10 300/300，分数差 0）。TREC-COVID、T2Retrieval、MS MARCO 与 mMARCO 同样在修复后达到两阶段完全一致（T9-4；mMARCO 20/20），native/SQL/PG 在同一阶段的 top-10 顺序逐查询一致（mMARCO 50/50）。

#### T9-9 对 T8 口径的更正与边界

- **统计量**：T8 中“按 shard 的 BM25 统计量”及其 4-bucket 质量差（0.660019 vs 1b 0.661084）是当时口径；T8 之后普通查询改为查询级统计（当前：mutation-backed/排除 shard 上的 plain 与显式 provider-aware 节点都使用 live/排除感知统计；mutation-free shard 内多 split 在读取时合成后使用 shard 级统计；跨 bucket 的显式语法按设计保留 shard-local 统计；mutation-free 单 split 保持本地统计；`PhrasePrefixQuery` 例外），2026-12 下旬三入口受控复测中 1b/4b 的 nDCG@10 均为 0.6611。T9 未重跑 4-bucket；T9 各表显式使用 1 bucket。
- **CDC 维护**：T8 所述“CDC 写从完整活动快照重建受影响 shard”已过时；当前增量 CDC 使用 `cdc_delta` split + mutation 链，只有证明失效、链损坏、analyzer/header 变化或显式/auto compaction 才全量重建。T9 全部数据集均走增量 CDC 并验证标记/哨兵。
- **谓词与 LIMIT**：T8 记录的“额外谓词在 LIMIT 后求值”已修复；残余谓词会在 LIMIT 前强制精确求值（T8 之后的查询门禁修复）。T9 未使用额外谓词，不覆盖该路径。
- **快路径与 pending**：T8 的 index-only 快路径条件在后续查询门禁中已扩展（覆盖证明、mutation-backed、CDC 可见性证明、投影形状、pending-tail 等，见[架构](architecture.md#4-查询数据流)）；T9 查询均在维护追平后执行，未测 pending 期间行为。T9 观测到 CDC 后查询成本主要随 live 统计计算增长（native/SQL/PG 的 p50 几乎相同），compaction 后 mutation 为空、直接使用索引内统计而恢复；T9 未逐查询验证快路径命中，也未对“live 统计 vs 回表校验”做消融，因此不把 CDC 后延迟简单归因于“未走快路径”。SQL 的 pending-tail 行为不在 T9 覆盖范围。
- **ES 网关成本与 QPS 口径**：T9 的 ES 延迟是 `_search` 端到端 HTTP（候选检索 + 回表精确校验/全局重打分 + `_source`；本基准只请求 `source_id`），不是索引引擎内部延迟。T9-R-4 拆分显示初始阶段 `shard_search` p50 0.7/9.1/1.9/29.1/17.8 ms 与 native ID-only 同量级，`fetch` 占 53%/89%/56%/91%/91%，`verify` 占 41%/7%/41%/≤1.1%/≤1.1%，8.84M 的 `fetch` 约 3.7 s、`shard_search` 约 29 ms；候选回表读取（ES 表约 3,000 个数据文件，每查询最多 1,000 候选）而非 BM25 索引是主成本。当前网关没有 index-only/跳过校验的快路径，T10 的缓存改造未改变这一点。**ES QPS 与 native/SQL/PG 的 ID-only QPS 不是同等工作量，不能直接换算为引擎性能倍数**；8.8M 上 ES 只跑 50 条中的前 20 条（marker 每类 4 个，但全部标记/哨兵查询仍执行），也不能与 50 条全量查询集直接对比。ES 延迟/文件数曲线：SciFact 77 ms（6 文件）→ TREC 393–466 ms（150–172）→ T2 940–1,007 ms（192–217）→ 8.84M 3,963–5,402 ms（约 3,000 文件）。CDC 后 `lease`（live 统计）与 `fetch` 同时增加；compaction 后 `lease` 恢复、`fetch` 因数据文件不减少仍高，故总延迟接近初始但略高约 3%（MS 3,999→5,436→4,128 ms；mMARCO 3,997→4,884→4,109 ms；QPS 0.18/0.19→0.25/0.24–0.25），不是“完全不恢复”。
- **compaction 范围与自动 GC**：T9 只做文本索引 compaction/重建，不做数据文件 compaction；数据文件数与 CDC delta 保留。自动 GC 是存在的：默认 `gc_enabled=true`、`gc_grace_seconds=3600`、`gc_keep_generations=1`，写后摊销（每 16 次写）、维护循环每 300 s 以及 `lakesoul index_maintenance --once` 都会 sweep；但 T9 在 compaction 后数分钟内即查询并释放表，未等 1 h 宽限期，因此旧 generation 按设计保留（mMARCO 索引 734/912→1,456/1,805 MiB 含旧 generation），T9 未验证宽限期后旧文件被自动删除。
- **CDC 后 vs compaction 后排序**：mMARCO 的 top-10/top-100 集合与 nDCG/top1 均分一致，但 top-10 顺序 49/50（并列 55.609318 分的 tie 顺序）、top-100 顺序 37/50（并列/微浮点差异，公共文档最大分差 7.6e-6）；TREC-COVID top-10 顺序 40/50（top-10 集合 49/50）、top-100 集合 47/50。不要把“nDCG 相同”写成“逐查询顺序相同”；也不要把 tie 顺序差异当成候选丢失。
- **RSS 口径**：native/SQL worker 是进程内引擎（Python + PyArrow + Rust/DataFusion + 索引/候选行/宽投影），8.84M 上 native 峰值 790/861 MiB、SQL 稳态 770/883 MiB 主要对应 shared 索引 656.7/721.3 MiB 加约 100–160 MiB 进程基线；`pg_endpoint client`（41–47 MiB）与 `ES client`（28–34 MiB）只是薄客户端，引擎内存在 `PG server HWM`（585–6,215 MiB）与 `网关 HWM`（234–6,097 MiB）列，薄客户端只持有返回行。SQL 峰值包含宽 `text_score` 投影（T2Retrieval 291→1,375 MiB、TREC 214→785 MiB、SciFact 178→533 MiB），native 峰值不含宽投影；不能把 worker 与薄客户端跨列比较。详见 T9-5 表注。
- **尾部延迟与 QPS**：QPS 为顺序单客户端 `n / 总墙钟`，对少数慢查询极敏感。原始 T9 中 MS MARCO compaction 后 SQL QPS 9.55 来自 q25–q31 内 4 条 0.51–0.95 s 慢查询（其余 46 条 QPS≈23.5、p50 35.95 ms），TREC-COVID CDC 后 SQL/PG p99 580.76/558.17 ms、SciFact 初始 SQL 单条 355.17 ms、mMARCO 初始 PG 单条 701.50 ms；**T9-R 隔离复跑中这些块状/单条尾均未复现**（MS SQL max 108.30 ms、QPS 25.80；TREC p99 106.43/108.00 ms；SciFact max 16.56 ms；mMARCO max 80.34 ms），归因为原始运行的同机并发/未静默 IO。T9-R 隔离复跑仍有 MS 初始 PG、mMARCO compaction 后 SQL/PG 与 mMARCO 初始 PG 得分遍等 0.23–1.02 s 写回/PK 定位缓存型环境尾（T9-R-2），30 s 静默复跑证明其随缓存/写回在入口间转移；确定性 CDC live 统计与宽投影尾见 T9-R-3。原始值保留，详见 T9-3 表注与 T9-R。
- **环境**：单机 MinIO + 本地 PostgreSQL，无真实云 S3/跨机 RTT；未设 cgroup，RSS 为 VmHWM；未测并发写/维护与并发查询、未测向量检索、未测 4-bucket、未测 pending 查询与额外谓词。
- **查询采样**：T2Retrieval 100 条、MS MARCO/mMARCO 50 条（ES 20 条、warmup 5 条；native/SQL/PG 得分投影 10 条，ES 20 条 `_search` 均返回分数）为等距采样；SciFact/TREC-COVID 为全查询。ES 的 nDCG/重合率在采样时以同子集对照（T9-4 的 `ES 子集 native nDCG@10`）；mMARCO 的前 20 条子集 native/ES nDCG 均为 0.0315，而全量 50 条 native 为 0.0852，说明采样前缀质量明显低于全量，绝对不能跨子集比较。p99 在 20 条 ES 样本上统计意义有限；p50/p90/p99 使用 nearest-rank，50 条样本的 p99 即最大值，仅作量级参考。

#### T9-R 隔离复跑：ES QPS 口径、MS MARCO SQL QPS 与尾延迟归因（2026-12-26 晚）

> 本小节是对 T9 原始运行的三项核实与补充，**不替换 T9-1～T9-6 的原始测量，也不改产品代码**。原始结果保留在 `archive_run1/`，隔离复跑在 `results/`；T9-3 表仍列原始值，相关表注与本小节给出更正与隔离值。T9-R 使用与 T9 相同的二进制与配置，只增加外部测量控制（IO 静默、监控、网关计时、得分 warmup），未新增/修改缓存、维护或查询语义。

**方法与边界**

- **原始 T9 的同机干扰**：原始运行期间同一台 16 核主机上存在并发 agent/工具与诊断命令（TREC-COVID CDC 后窗口记录到 29–35 条命令/min，MS MARCO 初始构建窗口 20–30 条/min），且未做 IO 静默；TREC-COVID、SciFact、MS MARCO 的若干尾延迟均出现在该原始运行。原始值保留，但在 T9-R 中不再把它们归因于某个查询入口。
- **隔离复跑控制**：五个数据集仍逐个串行、每数据集结束释放；无并发工具调用；每个查询阶段开始前执行 `os.sync()`，再等待 **5 s IO 静默**（整盘写 ≤8 MB/s、读 ≤32 MB/s、PSI IO ≤10 ms/s 连续 5 s；最长 180 s；实际等待 5.0–9.0 s）。每 0.5 s 采样 CPU/IO/PSI/脏页/MinIO/PG 监控。网关开启 `LAKESOUL_ES_GATEWAY_TIMING=1`；得分遍增加 **1 条不计时 warmup**（结果记入 `score_warmup_ms`），与 ID-only 已有 warmup 对称；不预热、不清空、不新增任何产品缓存。
- **正确性**：隔离复跑五个数据集 `completed=true`、三阶段 `cdc_verification.all_ok=true`、对象/表/队列/进程释放全部通过；CDC 标记与哨兵与原始一致。墙钟 SciFact 200.5 s、TREC-COVID 260.3 s、T2Retrieval 781.8 s、MS MARCO 1,940.2 s、mMARCO 2,727.5 s。
- **mMARCO 30 s 静默复跑**：为验证残差尾是否由写回引起，另以 30 s 静默窗重跑 mMARCO（实际等待 49.1/30.1/30.1 s，`archive_settle30/`）；该次数据**未混入** T9-R 主表，仅用于归因对照。
- T9-R 表：T9-R-1 为原始 vs 隔离关键阶段；T9-R-2 为隔离残差尾；T9-R-3 为 8.84M CDC 后确定性尾；T9-R-4 为 ES 阶段拆分。完整 60 行（五数据集×三阶段×四入口）见 `results/T9R_full.md`。

#### T9-R-1 原始 T9 与隔离复跑的关键差异（仅列受影响/对照阶段）

| 数据集 | 阶段 | 入口 | 原始 QPS | 原始 p50 / p99 / max (ms) | 隔离 QPS | 隔离 p50 / p99 / max (ms) | 说明 |
|---|---|---|---:|---|---:|---|---|
| scifact | 初始 | Python native | 160.4 | 6.13 / 9.40 / 11.44 | 158.2 | 6.21 / 9.29 / 10.77 | 对照 |
| scifact | 初始 | DataFusion SQL | 99.5 | 8.70 / 13.11 / 355.17 | 113.1 | 8.68 / 13.87 / 16.56 | 原第 168 条（原报告 q167）355.17 ms 消失；QPS +13.7%，max 16.56 ms |
| scifact | 初始 | pg_endpoint | 102.7 | 9.58 / 12.07 / 13.02 | 99.7 | 9.74 / 13.64 / 16.94 | 对照 |
| trec-covid | CDC 后 | Python native | 19.4 | 49.39 / 104.36 / 104.36 | 19.4 | 49.51 / 108.07 / 108.07 | 对照 |
| trec-covid | CDC 后 | DataFusion SQL | 12.9 | 51.25 / 580.76 / 580.76 | 19.1 | 49.41 / 106.43 / 106.43 | 原 3/50 条 378–581 ms 消失；p99 580.76→106.43 ms，QPS 12.90→19.12 |
| trec-covid | CDC 后 | pg_endpoint | 11.2 | 53.08 / 558.17 / 558.17 | 18.6 | 51.09 / 108.00 / 108.00 | 原 5/50 条 216–558 ms 消失；p99 558.17→108.00 ms，QPS 11.22→18.63 |
| trec-covid | CDC 后 | ES gateway | 2.1 | 465.60 / 518.40 / 518.40 | 2.1 | 463.82 / 514.15 / 514.15 | 端到端基本不变（QPS 2.15） |
| msmarco-passage | 初始 | Python native | 28.4 | 30.49 / 104.64 / 104.64 | 28.3 | 29.60 / 106.19 / 106.19 | 对照 |
| msmarco-passage | 初始 | pg_endpoint | 25.8 | 33.53 / 107.92 / 107.92 | 10.4 | 35.16 / 933.45 / 933.45 | 隔离出现 4 条 235–933 ms 写回尾（第 6/8/10/12 条），QPS 25.79→10.43；见 T9-R-2 |
| msmarco-passage | compaction 后 | Python native | 27.7 | 30.70 / 105.47 / 105.47 | 27.8 | 30.79 / 104.98 / 104.98 | 对照 |
| msmarco-passage | compaction 后 | DataFusion SQL | 9.6 | 35.95 / 953.46 / 953.46 | 25.8 | 33.86 / 108.30 / 108.30 | 原第 26–32 条（原报告 q25–q31，0-based）块消失；QPS 9.55→25.80，p99 953.46→108.30 ms，为 native 的 92.8% |
| msmarco-passage | compaction 后 | pg_endpoint | 24.9 | 35.01 / 109.70 / 109.70 | 25.0 | 34.94 / 109.48 / 109.48 | 对照 |
| msmarco-passage | compaction 后 | ES gateway | 0.24 | 4,084.51 / 4,539.02 / 4,539.02 | 0.25 | 4,127.93 / 4,304.66 / 4,304.66 | 端到端 0.24→0.25（+4%） |
| mmarco-zh | 初始 | Python native | 40.7 | 20.02 / 77.03 / 77.03 | 41.0 | 20.06 / 77.23 / 77.23 | 对照 |
| mmarco-zh | 初始 | DataFusion SQL | 37.5 | 22.70 / 78.99 / 78.99 | 37.4 | 22.49 / 79.17 / 79.17 | 对照 |
| mmarco-zh | 初始 | pg_endpoint | 22.3 | 27.29 / 701.50 / 701.50 | 35.7 | 24.31 / 80.34 / 80.34 | 原第 4 条（原报告 q3）701.50 ms 消失；QPS 22.29→35.71；隔离得分遍 p90 870.8 ms 见 T9-R-2 |
| mmarco-zh | compaction 后 | Python native | 39.6 | 21.18 / 77.67 / 77.67 | 39.5 | 21.58 / 77.37 / 77.37 | 对照 |
| mmarco-zh | compaction 后 | DataFusion SQL | 35.4 | 24.40 / 79.97 / 79.97 | 27.2 | 24.31 / 446.66 / 446.66 | 隔离出现第 45 条 446.66 ms；QPS 35.43→27.16；30 s 静默复跑中消失，改由得分遍承担尾部 |
| mmarco-zh | compaction 后 | pg_endpoint | 33.5 | 25.20 / 91.64 / 91.64 | 10.8 | 26.15 / 921.07 / 921.07 | 隔离出现第 17/21/22/24 条 399–921 ms；QPS 33.54→10.78；30 s 静默复跑后 p99 81.18 ms、QPS 33.89 |
| mmarco-zh | compaction 后 | ES gateway | 0.24 | 4,162.51 / 4,553.03 / 4,553.03 | 0.25 | 4,059.46 / 4,454.05 / 4,454.05 | 端到端 0.24→0.25（+4%） |

原始 T9 为 `archive_run1/results`；隔离复跑为当前 `results/`（五数据集同口径：`os.sync()` + 5 s IO 静默窗、每阶段独立监控、得分遍首条 warmup 单列、网关计时开启）。T2Retrieval 三阶段 QPS 差异 ≤3%、ID-only 无尾；其得分遍尾部见 T9-R-2。完整 60 行（五数据集×三阶段×四入口）见 `results/T9R_full.md`。

#### T9-R-2 隔离复跑残差尾延迟（ID-only 与得分遍）

| 数据集 | 阶段 | 入口 | QPS | ID p50 / p90 / p99 / max (ms) | 得分 p50 / p90 / max (ms) | 尾部查询与归因 |
|---|---|---|---:|---|---|---|
| msmarco-passage | 初始 | pg_endpoint | 10.4 | 35.16 / 86.82 / 933.45 / 933.45 | 170.62 / 209.17 / 255.63 | ID 尾第 6/8/10/12 条（qid 810394/1082893/1086760/1090472）234.7/933.5/858.0/915.0 ms；监控 20:26:15–18 写回 ~260 MB/s（盘+分区重复计数口径）、PSI IO 81–497 ms/s，落在 PG 起始窗口；写回型环境尾 |
| mmarco-zh | 初始 | pg_endpoint | 35.7 | 24.31 / 47.70 / 80.34 / 80.34 | 181.42 / 870.76 / 1,020.23 | ID 干净（p99 80.34 ms）；得分遍第 2/3/5/7 条（qid 45757/74759/140238/201154）791.9/1020.2/761.9/870.8 ms；监控 21:06:34–38 写回 114–261 MB/s；得分 warmup 921 ms |
| mmarco-zh | compaction 后 | DataFusion SQL | 27.2 | 24.31 / 49.60 / 446.66 / 446.66 | 184.76 / 215.82 / 282.55 | ID 第 45 条（qid 1090789）446.7 ms；本地 PK 定位缓存 `.idx` 于 21:30:15–17 写入 74 个文件，随后写回；30 s 静默复跑中该 ID 尾消失（p99 80.84 ms），但得分遍第 1/2 条≈1 s、warmup 2.0 s |
| mmarco-zh | compaction 后 | pg_endpoint | 10.8 | 26.15 / 81.79 / 921.07 / 921.07 | 169.22 / 214.46 / 218.67 | ID 第 17/21/22/24 条（qid 575407/702790/736347/795991）398.6/822.7/897.7/921.1 ms；同一 21:30:15–17 缓存写入后的写回窗口；30 s 静默复跑后 PG p99 81.18 ms、QPS 33.89 |
| t2retrieval | CDC 后 | DataFusion SQL | 32.9 | 29.33 / 47.51 / 68.88 / 83.39 | 315.99 / 364.21 / 545.71 | ID-only 无尾（max 83.39 ms）；得分遍 1 条 545.7 ms（p50 316.0 ms），宽投影 + 偶发查询/IO；ID-only 与原始一致 |
| t2retrieval | compaction 后 | DataFusion SQL | 98.2 | 9.98 / 11.43 / 13.97 / 14.03 | 293.16 / 321.19 / 505.49 | ID-only 无尾（max 14.03 ms）；得分遍 1 条 505.5 ms（p50 293.2 ms）；宽投影主导，无秒级停顿 |

`VmHWM`/监控与查询 worker 独立；以上尾部不改变同一阶段其余查询的 p50/p90 量级。mMarco 的 30 s 静默复跑另存于 `archive_settle30/`，未混入本表隔离结果。

#### T9-R-3 8.84M CDC 后（未 compaction）的确定性尾部

| 数据集 | 入口 | ID QPS | ID p50 / p90 / p99 / max (ms) | 得分 p50 / p90 / max (ms) | 首条得分 warmup (ms) |
|---|---|---:|---|---|---:|
| msmarco-passage | Python native | 0.71 | 1,420.13 / 2,113.91 / 2,954.86 / 2,954.86 | 1,257.34 / 1,873.24 / 2,082.25 | 1,408.3 |
| msmarco-passage | DataFusion SQL | 0.71 | 1,409.33 / 2,131.23 / 2,952.83 / 2,952.83 | 1,446.11 / 2,050.49 / 2,249.75 | 2,481.1 |
| msmarco-passage | pg_endpoint | 0.72 | 1,382.81 / 2,090.71 / 2,903.42 / 2,903.42 | 1,389.26 / 2,018.33 / 2,216.28 | 1,551.5 |
| mmarco-zh | Python native | 1.00 | 1,050.17 / 2,067.99 / 2,591.79 / 2,591.79 | 114.18 / 1,126.50 / 2,024.69 | 94.1 |
| mmarco-zh | DataFusion SQL | 1.00 | 1,057.74 / 2,068.66 / 2,594.13 / 2,594.13 | 275.17 / 1,251.34 / 2,223.65 | 1,148.1 |
| mmarco-zh | pg_endpoint | 1.02 | 1,041.16 / 2,033.76 / 2,577.05 / 2,577.05 | 285.22 / 1,234.71 / 2,196.43 | 274.9 |

该表尾延迟是 CDC 后多 split + mutation 的 live BM25 统计与 8.84M 宽得分投影成本，随查询词项 postings 规模变化；三入口 p50/p90/p99 接近，compaction 后恢复到毫秒级（MS MARCO native/SQL/PG 27.81/25.80/24.98 QPS；mMARCO 39.52/27.16/10.78 QPS，后二者受 T9-R-2 环境尾影响）。

#### T9-R-4 ES 网关 `_search` 端到端阶段拆分（计时查询中位数）

| 数据集 | 阶段 | ES QPS | ES p50 (ms) | total p50 (ms) | files p50 | shard p50 / lease p50 (ms) | fetch p50（占比） | verify p50（占比） | 候选 |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|
| scifact | 初始 | 13.0 | 77.13 | 76.40 | 1.10 | 0.70 / 2.30 | 40.20（53%） | 31.30（41%） | 1000 |
| scifact | CDC 后 | 12.3 | 80.86 | 80.10 | 1.10 | 1.90 / 3.50 | 42.90（54%） | 31.30（39%） | 1000 |
| scifact | compaction 后 | 12.6 | 79.17 | 78.50 | 1.10 | 0.70 / 2.30 | 42.70（54%） | 31.20（40%） | 1000 |
| trec-covid | 初始 | 2.6 | 392.22 | 391.40 | 3.10 | 9.05 / 10.75 | 347.90（89%） | 28.05（7%） | 1000 |
| trec-covid | CDC 后 | 2.1 | 463.82 | 463.05 | 3.40 | 42.95 / 44.45 | 386.55（83%） | 28.05（6%） | 1000 |
| trec-covid | compaction 后 | 2.3 | 424.22 | 423.65 | 3.40 | 8.95 / 10.70 | 380.90（90%） | 28.00（7%） | 1000 |
| t2retrieval | 初始 | 1.05 | 940.62 | 939.15 | 3.90 | 1.85 / 3.60 | 539.50（56%） | 388.50（41%） | 1000 |
| t2retrieval | CDC 后 | 0.98 | 992.15 | 991.15 | 4.30 | 22.60 / 24.75 | 582.10（57%） | 382.40（39%） | 1000 |
| t2retrieval | compaction 后 | 1.01 | 964.32 | 963.05 | 4.40 | 1.80 / 3.70 | 579.20（58%） | 382.50（40%） | 1000 |
| msmarco-passage | 初始 | 0.25 | 3,998.72 | 3,986.85 | 253.85 | 29.10 / 31.05 | 3,667.45（91%） | 8.90（0%） | 1000 |
| msmarco-passage | CDC 后 | 0.18 | 5,435.64 | 5,416.15 | 263.70 | 1,370.95 / 1,374.40 | 3,768.25（68%） | 8.80（0%） | 1000 |
| msmarco-passage | compaction 后 | 0.25 | 4,127.93 | 4,092.05 | 263.30 | 29.25 / 31.30 | 3,728.50（92%） | 8.80（0%） | 1000 |
| mmarco-zh | 初始 | 0.25 | 3,997.45 | 3,971.05 | 232.55 | 17.80 / 21.70 | 3,656.65（91%） | 44.65（1%） | 1000 |
| mmarco-zh | CDC 后 | 0.19 | 4,884.38 | 4,813.40 | 241.20 | 911.25 / 914.65 | 3,755.05（72%） | 44.30（1%） | 1000 |
| mmarco-zh | compaction 后 | 0.24 | 4,109.47 | 4,098.85 | 241.20 | 17.50 / 22.15 | 3,725.95（91%） | 44.35（1%） | 1000 |

数据来自 `results/gateway_timing.json`（`LAKESOUL_ES_GATEWAY_TIMING=1`；按 `phase.json` 窗口取 `search.total` 的第 warmup+1 至 warmup+queries 条，并与同查询 `search.text` / `search.keyword_verify` 合并）。mMARCO 的网关计时取自 30 s 静默复跑（`archive_settle30/`）；与隔离复跑相比 ES p50 差 ≤1.3%（初始 3,997.45 vs 3,978.60 ms、CDC 后 4,884.38 vs 4,885.61 ms、compaction 后 4,109.47 vs 4,059.46 ms），QPS 相差 ≤0.01；其余数据集取自隔离复跑。`fetch` 是候选回表读取（`id IN (...)` 路径），`verify` 是全局 BM25 重打分；`lease` 含分片检索与 CDC live 统计。

##### 1. ES QPS：真实的端到端网关成本，不是同等工作量下的引擎对比

- **QPS 的分母是完整 `_search`**：ES QPS 为顺序单客户端 `20 / 总墙钟`（8.84M 采样 20 条；小/中语料全量），p50 为 77.13 / 392.22 / 940.62 / 3,998.72 / 3,978.60 ms（SciFact / TREC / T2 / MS MARCO / mMARCO 初始；mMARCO 为隔离复跑值，T9-R-4 使用 30 s 复跑 3,997.45 ms）。T9-R-4 把计时查询按网关阶段拆开：`files`（文件解析/元数据）、`shard_search`（分片索引检索）、`lease`（租约 + 分片检索 + CDC live 统计）、`fetch`（候选回表读取 `id IN (...)`）、`verify`（候选重新分词与全局 BM25 重打分），以及 `_source`（本基准只请求 `source_id`，量很小）。
- **索引检索本身与 native 同量级**：`shard_search` p50 在 SciFact/TREC/T2/MS MARCO/mMARCO 初始分别为 0.70 / 9.05 / 1.85 / 29.10 / 17.80 ms，与同阶段 native ID-only p50（6.21 / 14.31 / 7.23 / 29.60 / 20.06 ms）同一量级；CDC 后 mMARCO `shard_search` 911.25 ms 与 native 1,050.17 ms 也同量级（均含 live 统计）。8.84M 初始 ES 总延迟 3,999 ms 中，`fetch` 3,667 ms（91%）、`files` 254 ms（6%）、`shard_search` 29 ms（0.7%）、`verify` 9 ms；即 **BM25 索引检索只占不到 1%，QPS 0.25 几乎全部花在 1,000 个候选的回表读取与校验上**。T2 的 `verify` 388.5 ms（41%）与 `fetch` 539.5 ms（56%）共同主导，SciFact 为 `fetch` 40.2 ms（53%）+ `verify` 31.3 ms（41%），TREC 为 `fetch` 347.9 ms（89%）+ `verify` 28.1 ms（7%）。
- **为何不能与 native/SQL/PG 的 ID-only QPS 直接比**：native/SQL/PG 的 QPS 来自 ID-only 索引路径，查 shared 表（8.84M 初始/CDC 后/compaction 后数据文件 12/87/87 个；mMARCO 11/86/86），不读取候选正文、不重新分词、不计算全局重打分；ES 的 `_search` 在 ES 表（3,098–3,161 / 2,956–3,017 个数据文件）上每查询取最多 1,000 个候选回表校验并返回分数，且 8.84M 只跑 20/50 条。**ES QPS 是 ES 入口的端到端成本，可用于 ES SLO 与纵向比较；不能换算成引擎性能倍数。** 要做同工作量引擎对比，需要网关 index-only 快路径或相同的候选校验预算/表文件布局；本阶段未做该改造（也未加缓存）。
- **CDC 后与 compaction 后的恢复（更正旧表述）**：CDC 后 ES 增量主要来自 `lease` 的 live 统计（MS 31.1→1,374.4 ms，mMARCO 21.7→914.7 ms）和 `fetch`（3,667→3,768 ms / 3,657→3,755 ms）；compaction 后 `lease` 恢复到 31.3 / 22.2 ms，`fetch` 仍为 3,728 / 3,726 ms（ES 表数据文件不减少，分别为 3,161 / 3,017 个），总延迟 3,999→5,436→4,128 ms（MS）与 3,997→4,884→4,109 ms（mMARCO）。因此 **compaction 恢复了 live 统计成本，ES 总延迟接近初始但略高约 3%**（来自仍高的 `fetch` 与更多数据文件）；旧文“compaction 不减少数据文件，故 ES 不恢复”不准确，已改为“`lease` 恢复、`fetch` 不降、总延迟接近初始”。ES QPS 0.18→0.25（MS）、0.19→0.25（mMARCO 隔离复跑；30 s 复跑 0.19→0.24）也说明基本恢复，而非停在 CDC 后水平。

##### 2. MS MARCO DataFusion SQL QPS：不是短时停顿；原始 9.6 是环境假象

- **原始现象**：T9-3c 中 MS MARCO compaction 后 SQL QPS 9.55，由 q25–q31 连续 7 条中的 4 条慢查询主导（509.12/953.46/919.98/897.39 ms；其余 46 条均值 42.46 ms、p50 35.95 ms、p90 102.39 ms）。同阶段 native/PG 同 4 条为 10.8–36.3/14.4–40.4 ms，top-100 完全一致；同 4 条在初始阶段为 20.9/37.7/17.2/20.9 ms。这更像一次落在 SQL 阶段窗口内的环境停顿，而非查询内容。
- **隔离复跑结果**：SQL 全部 50 条 max 108.30 ms、p99 108.30 ms、p50 33.86 ms、**QPS 25.80**；native QPS 27.81（p50 30.79 ms）、PG 24.98（p50 34.94 ms）。SQL 为 native 的 **92.8%**，p50 仅高 3.1 ms、平均高约 2.8 ms（QPS 25.80 vs 27.81），是正常的 DataFusion 执行开销，**没有“短时停顿”**；原 9.6 的 4 条慢查询块没有复现（隔离 max 108.30 ms）。原始运行与 TREC-COVID CDC 后 SQL/PG 尾、SciFact 初始 SQL 单条尾同处一个未隔离/有同机并发的运行；隔离后三者分别降至 p99 106.43/108.00 ms 与 max 16.56 ms。**根因归为原始运行的环境/IO/写回干扰，不是 SQL 入口或查询计划。** 原始值仍保留在 T9-3c、T9-7 与 T9-9，作为原始测量的记录；T9-R-1 给出原始与隔离对照。
- **与隔离复跑其他尾部区分**：T9-R 隔离运行中 MS MARCO **初始**阶段 PG 出现 4 条 235–933 ms 写回尾（第 6/8/10/12 条；QPS 10.43），mMARCO compaction 后 SQL/PG 也出现环境尾；它们与 SQL compaction 后 QPS 无关，见下一节。

##### 3. 尾延迟：确定性成本 vs 环境/缓存写回尾

**3.1 原始 T9 的引擎/入口尾已在隔离复跑中消失**

| 原尾部 | 原始值 | 隔离复跑 | 归因 |
|---|---|---|---|
| SciFact 初始 SQL q167 | max 355.17 ms；QPS 99.46 | max 16.56 ms；QPS 113.08 | 原始同机并发/IO；单条，非 SQL 计划 |
| TREC-COVID CDC 后 SQL | 3/50 超 200 ms；p99 580.76 ms；QPS 12.90 | p99 106.43 ms；QPS 19.12 | 原始同机并发/IO；隔离后与 native/PG 同量级 |
| TREC-COVID CDC 后 PG | 5/50 超 200 ms；p99 558.17 ms；QPS 11.22 | p99 108.00 ms；QPS 18.63 | 同上 |
| MS MARCO compaction 后 SQL | 4 条 509–953 ms；QPS 9.55 | max 108.30 ms；QPS 25.80 | 原始环境/写回；见上一节 |
| mMARCO 初始 PG q3 | max 701.50 ms；QPS 22.29 | max 80.34 ms；QPS 35.71 | 原始环境/IO；隔离后 ID 尾消失（但得分遍见 3.3） |

**3.2 确定性尾部：CDC live 统计与宽得分投影（预期成本，非偶发）**

- T9-R-3 显示 8.84M CDC 后三入口的 p50 1,041–1,420 ms、p90 2,033–2,131 ms、p99 2,577–2,955 ms，三入口几乎相同；逐查询延迟随 postings 规模分布，是 compaction 前必需计算 live 文档数/词项 df 的成本。compaction 后 mutation 为空，恢复毫秒级（MS MARCO native/SQL/PG QPS 27.81/25.80/24.98；mMARCO 39.52/27.16/10.78，后二者受 3.3 环境尾影响）。
- 宽得分投影：SQL/PG 得分遍 p50 在 MS MARCO compaction 后为 206/199 ms、mMARCO 初始 141/181 ms、CDC 后 1,446/1,389 ms（native 1,257 ms）；T2 为 273–406 ms、TREC 176–276 ms。T2 CDC 后 SQL 1 条 545.7 ms（qid 20264）、compaction 后 1 条 505.5 ms（qid 12294）是宽投影 + 单次查询/IO 方差；ID-only 无尾（max 83.39 / 14.03 ms）。8.84M 得分遍只跑前 10 条，不能与 50 条 ID-only p50 混比（见 T9-3 表注）。
- **冷首条得分**：8.84M 上首条宽投影 SQL/PG 为 0.17–1.06 s（MS 初始 954.9/956.8 ms、compaction 1,064.7/173.1 ms；mMARCO 初始 1,037.5/921.1 ms、compaction 1,020.2/168.4 ms），native 为 9.5–36.3 ms；原 T9 只对 ID 遍 warmup，首条得分会污染得分遍 p90/max。T9-R 增加 1 条不计时得分 warmup，并将首条记录为 `score_warmup_ms`；例如 MS 初始 SQL 得分遍由（隔离 pre-warmup 运行）p90 606.6/max 982.8 ms 降到 p90 196.0/max 202.9 ms。首条冷启动本身仍是确定成本，已单列不混入计时 p90/max。

**3.3 隔离复跑残差：宿主写回与现有 PK 定位缓存冷建（环境尾，不是引擎尾）**

T9-R-2 列出隔离复跑中仍出现的 0.23–1.02 s 尾部；0.5 s 监控与缓存文件时间戳给出了可重复的对应关系：

- **MS MARCO 初始 PG**：ID 尾第 6/8/10/12 条（qid 810394/1082893/1086760/1090472）234.7/933.5/858.0/915.0 ms，QPS 10.43；监控 20:26:15–18 出现写回突发（当时脚本把整盘 `vda` 与分区 `vda1` 相加导致写带宽显示约 260 MB/s；整盘实际约 130 MB/s、IO util 接近饱和，PSI IO 81–497 ms/s），正落在 PG 起始窗口。PG 得分遍同期反而干净（p90 209.2/max 255.6 ms）。该尾与查询内容、PG 协议无关。
- **mMARCO 初始 PG 得分遍**：ID-only 干净（p99 80.34 ms）；得分遍第 2/3/5/7 条（qid 45757/74759/140238/201154）791.9/1,020.2/761.9/870.8 ms；监控 21:06:34–38 写回 114–261 MB/s（同一重复计数口径），首条 warmup 为 921.1 ms。同阶段 SQL/native 得分遍干净。
- **mMARCO compaction 后 SQL/PG**：第 45 条 446.7 ms（qid 1090789，SQL）、第 17/21/22/24 条（qid 575407/702790/736347/795991）398.6/822.7/897.7/921.1 ms（PG）；本地 PK 定位缓存（`<cache>/index-cache/pk/*.idx`，`lakesoul-io/src/pk_locator.rs` 的既有功能）在 21:30:15–17 写入 74 个文件，写回窗口紧随其后。
- **30 s 静默复跑对照**：mMARCO 实际等待 49.1/30.1/30.1 s 后，PG compaction 后 ID 尾消失（p99 81.18 ms、QPS 33.89），初始 PG 也干净（p99 80.11 ms）；但尾部转移到 SQL 得分遍（初始 p90 931.8/max 1,353.7 ms，compaction 首条 warmup 2,016.6 ms、p90 978.7 ms）并出现 native 单条 357.9 ms。此次缓存 `.idx` 在 21:53:23–26 集中写入 2,978 个（ES warmup 期间，20 条 ES 计时查询仍 p50 3,997 ms）；compaction 后 74 个 `.idx` 在 22:17:13–17 写入，正落在 SQL 得分遍。**尾部随缓存/写回发生时刻在入口之间转移，而不是固定在某个引擎/入口**，说明其环境/缓存 IO 本质。
- **PK 定位缓存说明**：它是现有代码在查询路径按需构建的每文件主键定位索引（非本阶段新增）；T9 未清空、未预热、未禁用。初始 mMarco 的 `.idx` 在 ES warmup 一次性构建 2,978 个（约 3 s），其写回会与计时阶段重叠；T9-R 未做消融或缓存预热，故只报告现象与关联，不把它当作引擎性能结论。要完全消除这类尾部，需要在 warmup 后再等 IO 静默、或在后续缓存/测量阶段预热/预建 PK 定位缓存；T9 按当时要求未改缓存。
- **残余边界**：T9-R 主隔离复跑仍是“5 s 静默 + 5s 后写回”的组合，不能保证消除所有延迟写回；30 s 复跑说明加长静默可消除 PG ID 尾但可能把尾部推向别的入口。因此 T9-R 不宣称尾延迟已全部清零，而是：原始 T9 的假性引擎尾已复现并纠正；确定性尾已单列；残差环境尾已定位到写回/PK 缓存 IO 并公开原始值与复跑证据。完全干净的测量需要把 warmup 后静默/缓存预热纳入下一轮协议（属于后续缓存/测量阶段，不改变本轮产品代码与接口）。

##### 4. 对 T9 正文的更正汇总

- T9-7 与 T9-9 中“MS MARCO compaction 后 SQL QPS 9.6 来自 q25–q31 短时停顿/未归因”“TREC-COVID CDC 后 SQL/PG 尾主要来自 live 统计与查询路径”“SciFact 初始 SQL 355 ms、mMARCO 初始 PG 701 ms 未归因”改为：**原始运行的环境/IO/写回干扰；隔离复跑均未复现**，对应值见 T9-R-1；隔离复跑新出现的环境尾见 T9-R-2。
- T9-7/T9-9 的“ES compaction 后不恢复”改为：**`lease`/live 统计恢复，`fetch` 仍高，总延迟接近初始但略高（约 3%）**；ES QPS 与 native/SQL/PG ID-only QPS 不可直接换算；阶段拆分见 T9-R-4。
- T9-3 表注给出原始与隔离对照及 T9-R 引用；T9-7“首查询冷启动”补充得分遍的 `score_warmup_ms` 单列。T9-1～T9-6 的原始数值未改动；T9-R 仅补充隔离测量、归因与边界。

#### T9-10 复现

T9 的基准脚本、原始 JSON、日志与报告位于基准工作区 `/home/zhibin/text_benchmarks/r39/`（不随产品仓库提交）：`scripts/r39_bench.py`（MinIO 全流程）、`scripts/summarize_r39.py`（汇总表）、`results/<dataset>/`（每阶段四入口 JSON、`dataset_result.json`、`eval.json`）、`results/summary_tables.md` 与 `REPORT.md`。

```sh
# 单个数据集（串行；内部会构建、真实 CDC、compaction、查询、清理）
python scripts/r39_bench.py run --dataset scifact --maint-timeout 1200
# 8.8M 数据集（查询采样以控制 ES 扫描耗时，见 T9 负载说明）
python scripts/r39_bench.py run --dataset msmarco-passage --query-limit 50 \
  --es-query-limit 20 --es-warmup 5 --score-limit 10 --maint-timeout 1800
# 中文 8.8M 数据集（mMARCO-zh）
python scripts/r39_bench.py run --dataset mmarco-zh --query-limit 50 \
  --es-query-limit 20 --es-warmup 5 --score-limit 10 --maint-timeout 1800
# 汇总（原始 T9 结果；默认读取 results/）
python scripts/summarize_r39.py
# 隔离复跑（T9-R）：每阶段前 IO 静默、监控、网关计时、得分 warmup；串行执行
export LAKESOUL_ES_GATEWAY_TIMING=1
bash scripts/run_clean_one.sh scifact
bash scripts/run_clean_one.sh trec-covid
bash scripts/run_clean_one.sh t2retrieval
bash scripts/run_clean_one.sh msmarco-passage --query-limit 50 --es-query-limit 20 --es-warmup 5 --score-limit 10 --maint-timeout 1800
bash scripts/run_clean_one.sh mmarco-zh --query-limit 50 --es-query-limit 20 --es-warmup 5 --score-limit 10 --maint-timeout 1800
# 隔离复跑表与 ES 阶段拆分
python scripts/summarize_t9r.py
python scripts/parse_gateway_timing.py
```

T9 使用的二进制为分支上带 live 统计修复的 `lakesoul`、`lakesoul-es-gateway` 与 Python 扩展；哈希、提交与逐阶段原始输出见 `/home/zhibin/text_benchmarks/r39/REPORT.md`。T9-R 的原始数据在 `archive_run1/`，隔离复跑在 `results/`（当前目录），30 s 静默对照在 `archive_settle30/`；监控日志为 `logs/clean_monitor_<dataset>.csv`。`R39_SETTLE_QUIET_S` 可调静默窗（默认 5 s；mMARCO 对照为 30 s）；`R39_SUMMARY_RESULTS_DIR`/`R39_SUMMARY_OUT_DIR` 可用于从原始归档重新生成 T9 汇总表。

### T10 — 2026-12 共享缓存 QPS 与命中率实测（MinIO 四入口）

> **范围（历史）**：T10 测共享 L1/L2 缓存对**初始单 split** 文本索引查询的影响，使用五个真实 BEIR 数据集，表数据与 `.split` 均在真实 MinIO。每个数据集全量写入并显式 `build_text_index()` 构建单 split 索引（不跑 CDC/compaction/宽得分投影）；四个入口分别跑 cache off / 冷 L2 / 热 L2（两次重启）并记录 QPS、p50 与 L1/L2 命中率。T10 与 T8/T9 的构建路径、缓存状态、查询采样和 ES 数据文件数不同，绝对 QPS 不能与 T8/T9 直接相减。zh-Hans T10 章节保留各入口 p50、命中率/一致性与清理表。
>
> **历史状态**：T10-1/T10-2 表格、基于它们的 T10-3 设计评估与 T10-5 SciFact 复测均早于最终缓存准入与保护修正（严格 2Q、单 split 半预算、L1 单 entry 硬上限、不可缓存 shard 直通、PK locator predicate 稀疏回退），仅作为历史记录保留，不能当作当前代码行为。2026-12-30 已在最终代码上对五个数据集全部重跑缓存大小矩阵，当前结果见 **T10-6**。

#### T10 负载与配置

- **环境**：Linux 32 核 / 62GB，本地 MinIO（bucket `lakesoul-text-bm25-bench`）、PostgreSQL `ls_r39_bench`，单机串行；表 1 bucket、单分区。共享表为普通（非 CDC）表 `id/body`；ES 表按网关固定 schema（`content`/`source_id`/…/`__cdc_op`）由 Python 直接写入并显式建索引（不走 `_bulk` 与维护进程，但查询仍走真实 `lakesoul-es-gateway` 校验与查询路径）。
- **缓存**：L1=`LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES=500MiB`（524,288,000 B，与 vector 共用的进程级 Moka cluster 池）、L2=`LAKESOUL_INDEX_SSD_BYTES=2GiB`（2,147,483,648 B，与 vector segments/PK locator 共享的 `IndexDiskCache`），两层同时开启。`off`=`LAKESOUL_CACHE=0`；`cold`=新进程 + 空 L2 目录，首次访问回源，按 2Q 延迟异步填充（T10 旧构建首次访问不填、第二次访问才填；旧构建还对超过 L1 budget 的 shard 在首次 search miss 触发填充；当前实现为严格 2Q、半预算与 L1 单 entry 硬上限，见 T10-6），warmup 后等待填充完成再计时；`warm1`/`warm2`=新进程 + 同一已有 L2 目录。
- **查询**：top-100、ID-only（native/SQL/PG 分别走有序 `table.scan`、`text_match`+`text_score`、psql 到 `pg_endpoint`；ES 走 `_search`，包含候选回表校验与 `_source.source_id`，与前三者不是同等工作量）。warmup：native/SQL/PG 20 条，ES 5 条；查询数：SciFact 300、TREC-COVID 50、T2Retrieval 100、MS MARCO 50、mMARCO 50；ES 在 T2Retrieval/MS MARCO/mMARCO 按 T9 口径取 20 条采样。
- **命中率**：`LAKESOUL_VECTOR_SEARCH_PROFILE=1` 打印 `[cache] hit/miss`（L1）与 `[cache] l2 hit/miss`（L2，含字节数与共享预算）。实测 native 每查询 1 次 cache access，SQL/PG/ES 每查询 2 次，因此下表用 hits/misses 与命中率，而不是“每查询命中率”。每个数据集结束后删除两张表、删除该数据集 MinIO 前缀、删除本地 L2 缓存并核对为 0；T10 开始前已清空 MinIO 中 T8/r38/pytest 旧遗留（12.4 GiB）。

#### T10-1 QPS 与 p50（历史）

3 次缓存模式（off / cold / warm 两次重启）中，cold 为 1 次、warm 为 warm1+warm2 的平均值；QPS 和 p50 均为计时遍结果：

| 数据集 | 入口 | 查询数 | cache off QPS / p50 | 冷 L2 QPS / p50 | 热 L2 QPS / p50 | 热 L2 ÷ off |
|---|---|---:|---:|---:|---:|---:|
| SciFact | native | 300 | 114.33 / 8.55 ms | 159.23 / 6.17 ms | 155.54 / 6.27 ms | 1.36× |
| SciFact | SQL | 300 | 72.33 / 13.74 ms | 130.61 / 7.64 ms | 134.03 / 7.40 ms | 1.85× |
| SciFact | PG | 300 | 74.90 / 13.25 ms | 120.47 / 8.16 ms | 119.04 / 8.22 ms | 1.59× |
| SciFact | ES | 300 | 13.76 / 72.54 ms | 15.44 / 64.65 ms | 15.48 / 64.33 ms | 1.12× |
| TREC-COVID | native | 50 | 21.00 / 46.55 ms | 64.92 / 14.46 ms | 64.80 / 14.57 ms | 3.09× |
| TREC-COVID | SQL | 50 | 11.95 / 82.47 ms | 60.97 / 15.51 ms | 61.08 / 15.52 ms | 5.11× |
| TREC-COVID | PG | 50 | 11.70 / 84.81 ms | 57.68 / 16.44 ms | 58.48 / 16.20 ms | 5.00× |
| TREC-COVID | ES | 50 | 4.53 / 219.83 ms | 3.31 / 301.57 ms | 3.30 / 301.36 ms | 0.73× |
| T2Retrieval | native | 100 | 13.80 / 71.88 ms | 134.65 / 7.24 ms | 134.77 / 7.22 ms | 9.76× |
| T2Retrieval | SQL | 100 | 6.94 / 143.20 ms | 111.49 / 8.75 ms | 116.37 / 8.43 ms | 16.76× |
| T2Retrieval | PG | 100 | 6.83 / 146.05 ms | 106.52 / 9.30 ms | 108.31 / 9.12 ms | 15.86× |
| T2Retrieval | ES | 20 | 1.41 / 643.42 ms | 1.26 / 740.11 ms | 1.26 / 731.08 ms | 0.89× |
| MS MARCO | native | 50 | 1.32 / 752.19 ms | 28.64 / 29.87 ms | 28.28 / 30.11 ms | 21.48× |
| MS MARCO | SQL | 50 | 0.67 / 1491.50 ms | 27.54 / 31.08 ms | 27.84 / 31.00 ms | 41.52× |
| MS MARCO | PG | 50 | 0.64 / 1555.47 ms | 26.69 / 32.28 ms | 27.06 / 32.06 ms | 42.33× |
| MS MARCO | ES | 20 | 0.46 / 2173.24 ms | 0.90 / 1143.45 ms | 0.90 / 1147.88 ms | 1.96× |
| mmarco-zh | native | 50 | 1.21 / 816.94 ms | 40.17 / 20.31 ms | 40.89 / 20.36 ms | 33.71× |
| mmarco-zh | SQL | 50 | 0.61 / 1634.91 ms | 38.55 / 21.32 ms | 39.50 / 21.29 ms | 65.02× |
| mmarco-zh | PG | 50 | 0.59 / 1688.89 ms | 36.99 / 22.23 ms | 38.17 / 22.05 ms | 64.73× |
| mmarco-zh | ES | 20 | 0.43 / 2314.93 ms | 0.84 / 1188.59 ms | 0.86 / 1168.05 ms | 2.00× |

说明：

- `off` 下 `LAKESOUL_CACHE=0` 同时关闭 L1、L2 以及其他磁盘缓存层，text 查询每次从 MinIO 读取 `.split` 并重新打开 reader；因此 8.8M 单 split（MS MARCO 约 688.6MB）的 off QPS 很低（native 1.32 QPS、SQL 0.67、PG 0.64）。T9 的旧基线仍使用旧的本地 split 物化/reader 路径，不能把这组 off 数字与 T9 直接对比。
- SQL/PG 的查询执行与 native 同量级；PG 客户端用单个 psql 会话计时，包含少量 psql 输出/协议开销；ES 的 `_search` 包含 HTTP、候选回表与校验，QPS 与前三者不是同等工作量；且 T10 的 ES 表数据文件数远少于 T9（SciFact/TREC-COVID 1 个、T2Retrieval 2 个、MS MARCO 14 个；T9 为 6–3,000 个），因此 ES 延迟显著低于 T9 的 ES 绝对值。
- TREC-COVID/T2Retrieval 的 ES 在 cache on 下比 off 略慢（TREC 4.53→3.30 QPS、T2 1.41→1.26 QPS）：`off` 同时关闭解码块等磁盘缓存，而 ES 主成本是候选回表/校验，text L1/L2 缓存只覆盖检索段；该结果说明不可把 native/SQL/PG 的缓存收益外推到 ES。T10 运行时尚无 lazy lease provider，租约获取仍在每次查询路径上；当前实现中 SQL 执行器、ES 网关与 Python/Daft 文本路径都只在 L1 miss 时取文本读租约（L1 命中不取；向量仍使用 pinned checked read lease）。这是历史旧构建的结果：T10-6 在 PK locator predicate 稀疏回退修复后，ES 所有可缓存配置均 >1×（默认 1.10–3.25×）。
- mMARCO 单 split 756,367,382 B（约 721.3MiB）同样大于 L1 500MiB，冷启动模式与 MS MARCO 相同（L1 3 次 miss、L2 1 hit/2 miss），native/SQL/PG 热 L2 QPS 约 38–41、ES 0.86；T10 的 ES 表数据文件数按 SciFact/TREC-COVID/T2Retrieval/MS MARCO/mMARCO 分别为 1/1/2/14/13，远少于 T9 的 6/150–172/192–217/约 3,000/约 3,000。

#### T10-2 L1/L2 命中率与结果一致性（历史）

命中率按 cache-on 运行（cold + warm1 + warm2）汇总；L2 分冷启动与热重启：

| 数据集 | 入口 | L1 命中/未命中 | L1 命中率 | 冷 L2 命中/未命中 | 热 L2 命中/未命中 |
|---|---|---:|---:|---:|---:|
| SciFact | native | 957 / 3 | 99.69% | 0 / 1 | 2 / 0 |
| SciFact | SQL | 1,917 / 3 | 99.84% | 0 / 1 | 2 / 0 |
| SciFact | PG | 1,917 / 3 | 99.84% | 0 / 1 | 2 / 0 |
| SciFact | ES | 1,827 / 3 | 99.84% | 0 / 1 | 2 / 0 |
| TREC-COVID | native | 207 / 3 | 98.57% | 0 / 1 | 2 / 0 |
| TREC-COVID | SQL | 417 / 3 | 99.29% | 0 / 1 | 2 / 0 |
| TREC-COVID | PG | 417 / 3 | 99.29% | 0 / 1 | 2 / 0 |
| TREC-COVID | ES | 327 / 3 | 99.09% | 0 / 1 | 2 / 0 |
| T2Retrieval | native | 357 / 3 | 99.17% | 0 / 1 | 2 / 0 |
| T2Retrieval | SQL | 717 / 3 | 99.58% | 0 / 1 | 2 / 0 |
| T2Retrieval | PG | 717 / 3 | 99.58% | 0 / 1 | 2 / 0 |
| T2Retrieval | ES | 147 / 3 | 98.00% | 0 / 1 | 2 / 0 |
| MS MARCO | native | 205 / 5 | 97.62% | 1 / 2 | 2 / 0 |
| MS MARCO | SQL | 415 / 5 | 98.81% | 1 / 2 | 2 / 0 |
| MS MARCO | PG | 415 / 5 | 98.81% | 1 / 2 | 2 / 0 |
| MS MARCO | ES | 146 / 4 | 97.33% | 1 / 1 | 2 / 0 |
| mmarco-zh | native | 205 / 5 | 97.62% | 1 / 2 | 2 / 0 |
| mmarco-zh | SQL | 415 / 5 | 98.81% | 1 / 2 | 2 / 0 |
| mmarco-zh | PG | 415 / 5 | 98.81% | 1 / 2 | 2 / 0 |
| mmarco-zh | ES | 146 / 4 | 97.33% | 1 / 1 | 2 / 0 |

五个数据集全部 cache-on 运行合计：L1 `12,286 hits / 74 misses`（99.40%），L2 `48 hits / 26 misses`（64.86%；这是冷 L2 首访 miss 与热 L2 重启命中的混合值；热重启单独为 100%）。

- **热 L2 重启命中率 100%（历史 T10 旧构建）**：每个 warm 进程的首次 L1 miss 都由 L2 命中（`2/0`，warm1+warm2）；冷 L2 进程首次访问按设计为 L2 miss，随后按 2Q 延迟填充（旧构建对超过 L1 budget 的 shard 在首次 search miss 即触发填充；当前实现为严格 2Q，见 T10-6）。
- **L1 命中率不是全量缓存效率**：每个查询进程只加载 1 个 bucket 的 1 个 shard，然后连续跑 50–300 条查询，所以 L1 命中率天然很高（98%–99.8%），不能代表多 shard、频繁重启或大量并发写的高 churn 场景；L2 访问数每个进程只有 1–3 次。
- **MS MARCO 的 L1 超预算现象（历史 T10 旧构建）**：单 split 约 688.6MB，大于 L1 500MiB（524.3MB）；冷启动出现 3 次 L1 miss（而不是 1 次）、L2 出现 1 hit/2 miss，热启动则 1 次 L1 miss 后全部命中（mmap entry 约 5 KB）。当时 Moka 并非单 entry 硬上限，可能短暂驻留超预算 entry，旧构建还会在首次 search miss 触发 2Q 填充。当前实现从不插入超过 L1 预算的 entry、采用严格 2Q，并在 L2 填充成功后重开较小的 mmap-backed entry（可进入 L1）；T10-6 已在最终代码上重跑两个 8.8M 数据集（含默认可缓存配置与 `L1=500MiB/L2=0` 不可缓存配置）。
- **结果一致性**：native/SQL/PG 在 cache off/cold/warm 以及彼此之间 top-100 顺序 100% 一致（SciFact 300/300、TREC-COVID 50/50、T2Retrieval 100/100、MS MARCO 50/50、mMARCO 50/50）。ES 的各缓存模式之间逐查询完全一致（300/300、50/50、20/20、20/20）；ES 与 native 的排序不一致（如 SciFact 仅 49/300 top-100 集合相同）来自网关/原生 BM25 评分口径与候选集差异（T9 已有同样边界），与缓存无关。
- **清理**：每个数据集结束时两张表均删除、MinIO 数据集前缀对象数为 0、本地 L2 缓存目录删除；SciFact/TREC-COVID/T2Retrieval/MS MARCO/mMARCO 分别释放 4/7.8MiB、4/179.2MiB、5/313.3MiB、28/3,245.1MiB、26/3,431.0MiB。

#### T10-3 设计评估（历史）

- **L1/L2 对 ID-only 检索有效**：热 L2 重启 100% 命中；native/SQL/PG 在关缓存时必须每次回源读取并打开 `.split`，8.8M 上 QPS 提升 21–42×，小/中语料提升 1.4–16.8×；冷 L2 只在每进程首访问支付一次回源成本，后续由 L1 承接。
- **修复了一个真实缺陷**：T10 首轮 SciFact 实测发现 Python native 每个查询使用临时 tokio runtime，`tokio::spawn` 的 2Q 填充任务随 runtime 销毁被取消，留下完整 `.tmp`、导致 native warm 始终 L2 miss（而 SQL 走进程级 runtime 可命中）；已将填充任务改到 `lakesoul_io::session::GLOBAL_RUNTIME`，复测后 native warm L2 命中 100%。该修复不改变查询语义，只保证异步填充能完成。
- **L1=500MiB 对 8.8M 单 bucket 偏小（历史旧构建）**：MS MARCO/mMARCO 单 split 约 688.6/756.4MB（656.7/721.3MiB）；旧构建冷启动会出现额外 L1 miss/重载，当时 Moka 也可能暂存超预算 entry，首次 search miss 即触发 2Q 填充。当前实现中超过 L1 预算的 entry 只服务当前查询、不插入（因此每次命中前需重载），但 L2=2GiB 足以容纳单 split：填充后以较小 mmap entry 重开即可进入 L1；T10-6 默认配置下 8.8M native/SQL/PG 仍达 23–43×。若 L2 也放不下（如 L1=500MiB/L2=0），则与 off 同速。
- **ES 不因文本缓存而线性变快**：ES 缓存只影响 `shard_search`/`lease` 段，候选回表与校验仍占主导（T9-R-4）；T10 的 ES 表仅 1–14 个数据文件，绝对值不可与 T9 的约 3,000 文件 ES 表比较。T10 未给网关增加 index-only/跳过校验快路径。旧 T10 在 TREC/T2 的 ES 回退（0.73×/0.89×）根因是 L2 启用时 PK locator 随机 take 变慢，已由 predicate 稀疏回退修复；T10-6 中 ES 所有可缓存配置均 >1×（默认 1.10–3.25×）。
- **边界**：单 bucket、单进程顺序查询、无并发写/维护；L1 命中率被“每进程只加载一个 shard、连续查询几十到几百条”放大；L2 只测了冷启动和两次进程重启；T10 未覆盖多进程共享 L2、跨进程 fill 去重、keyed container 校验成本或 lazy lease 的 QPS 收益。这些属于旧 T10 运行的覆盖限制；当前实现已加入跨进程 `.lock.tmp` fill 锁与映射 L2 的延迟 CRC 校验（进程内首次打开全量校验一次，按 path+len+mtime 记忆，同进程重载不重扫）。T10-6 已在最终代码上对五个数据集全部重测，但仍是单 bucket、单进程顺序查询，未覆盖并发、多进程共享 L2 或高 churn；生产应按自身 shard 数、重启频率和并发负载重新测量。旧 T10 数字仍是早期缓存实现的观测。

#### T10-4 复现（历史 T10）

基准脚本、逐次 JSON/日志与汇总表位于 `/home/zhibin/text_benchmarks/cache_bench/e2e/`（不随产品仓库提交）：`e2e_cache_bench.py`、`summarize_e2e.py`、`SUMMARY.md`、`<dataset>/summary.json` 与 `<dataset>/logs/`。

```sh
# 逐个数据集串行；每个数据集内部依次 build shared、native/SQL/PG、build ES、ES，最后清理
python /home/zhibin/text_benchmarks/cache_bench/e2e/e2e_cache_bench.py run --dataset scifact
python /home/zhibin/text_benchmarks/cache_bench/e2e/e2e_cache_bench.py run --dataset trec-covid
python /home/zhibin/text_benchmarks/cache_bench/e2e/e2e_cache_bench.py run --dataset t2retrieval
python /home/zhibin/text_benchmarks/cache_bench/e2e/e2e_cache_bench.py run --dataset msmarco-passage
python /home/zhibin/text_benchmarks/cache_bench/e2e/e2e_cache_bench.py run --dataset mmarco-zh
/home/zhibin/LakeSoul/python/.venv/bin/python /home/zhibin/text_benchmarks/cache_bench/e2e/summarize_e2e.py
```

#### T10-5 最终实现 SciFact 复测（2026-12-30；历史，已被 T10-6 取代）

本次 SciFact 单数据集复测（第二轮缓存改进：L1 per-kind 与 text L2/fill 指标、Python/Daft 文本懒租约、跨进程 `.lock.tmp` fill 锁、映射 L2 缓存文件进程内首次打开全量 CRC 校验）早于严格 2Q 准入、单 split 半预算上限、L1 单 entry 硬上限、uncached loader 直通与 PK locator 稀疏回退；仅保留作历史记录，当前行为与结果以 T10-6 为准。范围与旧 T10 相同：单 split、L1=500MiB / L2=2GiB、300 查询、20 warmup（ES 为 5），off / cold / warm1 / warm2。当时 `trec-covid`、`t2retrieval`、`msmarco-passage`、`mmarco-zh` 未重跑。

| 入口 | Off QPS / p50 | 冷 L2 QPS / p50 | Warm1 QPS / p50 | Warm2 QPS / p50 |
|---|---:|---:|---:|---:|
| native | 115.38 / 8.55 ms | 204.68 / 4.76 ms | 200.61 / 4.86 ms | 203.16 / 4.82 ms |
| SQL | 68.36 / 14.53 ms | 133.67 / 7.37 ms | 132.61 / 7.41 ms | 129.81 / 7.42 ms |
| PG | 63.62 / 15.55 ms | 119.29 / 8.24 ms | 120.30 / 8.20 ms | 119.54 / 8.28 ms |
| ES | 13.32 / 75.01 ms | 14.79 / 67.38 ms | 15.35 / 64.98 ms | 15.54 / 64.32 ms |

- **命中率（cache-on，四入口合计）**：L1 6,614 hit / 16 miss（6,614/6,630 = 99.76%）；L2 12 hit / 4 miss（75%）。cold 每个入口各 1 次 L2 miss 后 fill，heap-backed L1 entry 失效后再由 L2 hit 1 次；warm1/warm2 各自 L2 4/4（100%）。
- **一致性**：同一入口的 off/cold/warm1/warm2 均 300/300 exact-order 且 300/300 set-equal；native/SQL/PG 相互 300/300 exact-order 且 set-equal；ES 与 native 仍为 49/300 set-equal（0/300 exact-order），即 T9 所记的 ES 评分公式/IDF 与候选集口径差异，与旧 SciFact 结果相同。
- **运行与清理**：总耗时 132.9 s；两张表均删除，MinIO 表前缀对象 4→0，本地 L2 缓存目录已删除。
- **范围（历史）**：本阶段仅复测 SciFact；上文五数据集 T10 表格与 8.8M 超 L1 预算观察仍是旧构建结果。T10-6 已在最终代码上重跑全部五个数据集。

#### T10-6 最终代码五数据集缓存大小实测（2026-12-30）

2026-12-30 在最终代码上对全部五个 T10 数据集（`scifact`、`trec-covid`、`t2retrieval`、`msmarco-passage`、`mmarco-zh`）完成 L1/L2 缓存大小矩阵实测。运行严格串行：一次只跑一个数据集、一个配置、一个入口/worker 进程，没有任何并行 benchmark。每个数据集只构建一次初始单 split 索引（`build_text_index()`，ES 另有自己的表），矩阵只改变 L1/L2 预算，不改索引或查询。L1 通过 `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES`（共享 Moka cluster/L1 池）配置，L2 通过 `LAKESOUL_INDEX_SSD_BYTES`（共享 `IndexDiskCache`）配置；默认配置为 L1=500MiB / L2=2GiB。

查询负载与入口口径沿用 T10：真实 MinIO、四个入口（Python native 有序 scan、DataFusion SQL、`pg_endpoint`、ES 网关 `_search`）；查询数 SciFact 300、TREC-COVID 50、T2Retrieval 100、MS MARCO 50、mMARCO-zh 50，ES 在 T2Retrieval、MS MARCO、mMARCO-zh 取 20 条采样。warmup 为 native/SQL/PG 20 条、ES 5 条。`off` = `LAKESOUL_CACHE=0`（关闭全部磁盘缓存层，每次查询都从 MinIO 重新读取 `.split`）；`cold` 从空 L2 目录开始；`warm1` 是在同一 L2 目录上的新 worker 进程。cold 在 warmup 后等待异步 2Q 填充完成再计时。`off` 在 SciFact/TREC-COVID/T2Retrieval 重复 3 次、在 MS MARCO/mMARCO-zh 重复 1 次（取中位数）；其余配置每个模式运行 1 次。

**配置覆盖**

| 数据集 | 配置 | 模式 |
|---|---|---|
| SciFact、TREC-COVID、T2Retrieval | 11 组：`off`；L1/L2 = 1MiB/2GiB、16MiB/2GiB、500MiB/2GiB、2GiB/2GiB、500MiB/0、500MiB/1MiB、500MiB/8MiB、500MiB/256MiB、2GiB/0、1MiB/1MiB | `off` ×3；L2>0 配置跑 `cold`+`warm1`；L2=0 配置只跑 `cold` |
| MS MARCO、mMARCO-zh | 6 组：`off`；L1/L2 = 1MiB/2GiB、500MiB/2GiB、2GiB/2GiB、2GiB/0、500MiB/0 | `off` ×1；L2=2GiB 配置跑 `cold`+`warm1`；L2=0 配置只跑 `cold` |

矩阵覆盖 L1 1MiB/16MiB/500MiB/2GiB 与 L2 0/1MiB/8MiB/256MiB/2GiB。8.8M 数据集**没有**跑全部 11 组：它们的单 split 为 656.7MiB/721.3MiB，半预算放不下 split 的小 L2 尺寸由三个较小数据集覆盖；8.8M 上跑代表性可缓存配置，并额外跑一个不可缓存配置（`L1=500MiB/L2=0`）验证不回归。

本次初始 split 大小：

| 数据集 | 文档数 | 初始 split |
|---|---:|---:|
| SciFact | 5,183 | 1.4MiB |
| TREC-COVID | 171,332 | 27.7MiB |
| T2Retrieval | 118,605 | 57.0MiB |
| MS MARCO | 8,841,823 | 656.7MiB |
| mMARCO-zh | 8,841,823 | 721.3MiB |

**默认配置（L1=500MiB / L2=2GiB）**

| 数据集 | 入口 | Off QPS / p50 | 冷 L2 QPS / p50（× off） | Warm1 QPS / p50（× off） |
|---|---|---:|---:|---:|
| SciFact | native | 120.72 / 8.14 ms | 200.86 / 4.85 ms（1.66×） | 199.80 / 4.81 ms（1.66×） |
| SciFact | SQL | 71.18 / 13.92 ms | 134.46 / 7.35 ms（1.89×） | 131.32 / 7.37 ms（1.84×） |
| SciFact | PG | 66.30 / 14.83 ms | 120.40 / 8.20 ms（1.82×） | 118.63 / 8.28 ms（1.79×） |
| SciFact | ES | 13.53 / 73.92 ms | 14.91 / 66.95 ms（1.10×） | 14.79 / 67.58 ms（1.09×） |
| TREC-COVID | native | 30.85 / 31.57 ms | 71.63 / 13.01 ms（2.32×） | 72.15 / 12.99 ms（2.34×） |
| TREC-COVID | SQL | 18.49 / 53.19 ms | 58.84 / 15.56 ms（3.18×） | 61.17 / 15.42 ms（3.31×） |
| TREC-COVID | PG | 11.56 / 85.73 ms | 57.63 / 16.46 ms（4.99×） | 58.20 / 16.27 ms（5.04×） |
| TREC-COVID | ES | 4.44 / 225.59 ms | 6.69 / 149.11 ms（1.51×） | 6.58 / 150.34 ms（1.48×） |
| T2Retrieval | native | 13.33 / 74.77 ms | 167.03 / 5.82 ms（12.54×） | 167.70 / 5.83 ms（12.59×） |
| T2Retrieval | SQL | 6.63 / 150.57 ms | 117.30 / 8.36 ms（17.69×） | 112.93 / 8.70 ms（17.03×） |
| T2Retrieval | PG | 6.69 / 149.10 ms | 105.67 / 9.33 ms（15.80×） | 108.16 / 9.05 ms（16.17×） |
| T2Retrieval | ES | 1.40 / 668.05 ms | 1.76 / 505.17 ms（1.26×） | 1.76 / 504.05 ms（1.26×） |
| MS MARCO | native | 1.27 / 777.06 ms | 29.73 / 28.67 ms（23.43×） | 29.77 / 28.63 ms（23.46×） |
| MS MARCO | SQL | 0.65 / 1527.14 ms | 27.69 / 31.17 ms（42.85×） | 27.85 / 30.98 ms（43.10×） |
| MS MARCO | PG | 0.64 / 1541.54 ms | 26.85 / 32.44 ms（41.72×） | 26.34 / 32.16 ms（40.93×） |
| MS MARCO | ES | 0.45 / 2230.30 ms | 1.44 / 683.84 ms（3.22×） | 1.45 / 699.25 ms（3.24×） |
| mMARCO-zh | native | 1.20 / 824.57 ms | 43.68 / 18.71 ms（36.43×） | 43.91 / 18.66 ms（36.62×） |
| mMARCO-zh | SQL | 0.61 / 1638.32 ms | 39.10 / 21.40 ms（64.40×） | 39.77 / 21.10 ms（65.50×） |
| mMARCO-zh | PG | 0.61 / 1634.08 ms | 37.57 / 22.30 ms（62.00×） | 38.05 / 22.53 ms（62.79×） |
| mMARCO-zh | ES | 0.42 / 2372.76 ms | 1.36 / 727.81 ms（3.25×） | 1.37 / 731.23 ms（3.28×） |

**可缓存配置范围**（各可缓存配置的最小–最大加速比）：

| 数据集 | 配置数 | native | SQL | PG | ES | ES 默认配置 |
|---|---:|---:|---:|---:|---:|---:|
| SciFact | 11 | 1.64–1.70× | 1.82–1.90× | 1.76–1.82× | 1.08–1.10× | 1.10× |
| TREC-COVID | 11 | 2.27–2.35× | 3.18–3.34× | 4.78–5.04× | 1.46–1.51× | 1.51× |
| T2Retrieval | 11 | 12.20–12.64× | 16.30–17.81× | 15.45–16.17× | 1.24–1.27× | 1.26× |
| MS MARCO | 6 | 22.94–23.53× | 40.72–43.10× | 40.93–41.78× | 3.20–3.33× | 3.22× |
| mMARCO-zh | 6 | 35.81–36.69× | 55.06–65.50× | 62.00–63.12× | 3.19–3.29× | 3.25× |

所有可缓存配置对每个入口都取得 >1× 加速。native/SQL/PG 的最佳加速分别为：SciFact 1.70–1.90×、TREC-COVID 2.35–5.04×、T2Retrieval 12.64–17.81×、MS MARCO 23.53–43.10×、mMARCO-zh 36.69–65.50×。

**不可缓存边界**：当 L1 预算小于 `sum(split.file_size)` 且没有任何 split 能进入 L2 半预算时，两层都放不下该 split；这些配置与 off 基本同速（属于运行/查询波动）：

| 数据集 | 不可缓存配置 | 相对 off |
|---|---|---:|
| SciFact | `L1=1MiB/L2=1MiB` | 0.95–1.00× |
| TREC-COVID | `L1=1MiB/L2=1MiB` | 0.98–1.01× |
| T2Retrieval | `L1=1MiB/L2=1MiB` | 0.99–1.02× |
| MS MARCO | `L1=500MiB/L2=0` | 1.04× |
| mMARCO-zh | `L1=500MiB/L2=0` | 1.02–1.03× |

整体为 off 的 0.95–1.04×。对这些配置不宣称加速，也不把它们当作回退挡板；缓存要产生收益，必须 L1 能容纳 shard 的堆形式，或 L2 半预算能容纳至少一个 split 且填充后重开的 entry 足够小可进入 L1。默认预算下 8.8M 的 split 可经 L2 缓存：heap 形式超过 L1=500MiB，但 656.7/721.3MiB 小于 1GiB 半预算，填充后重开的 mmap-backed entry 可进入 L1。

**ES 回退根因已修复**：旧 2026-12-29 T10 矩阵中，ES 在启用 L2 后于 TREC-COVID（4.53→3.30 QPS，0.73×）与 T2Retrieval（1.41→1.26，0.89×）出现回退。根因不是 text 缓存本身：`LAKESOUL_INDEX_SSD_BYTES > 0` 会同时启用 PK locator，而 ES 候选回表（由 DataFusion 执行的 `pk IN (...)` predicate）在 medium/large 表上走了 locator 的随机行号 take，触碰大量 row chunks，比顺序扫描更慢。最终的 predicate 稀疏度规则在 `key_count < 16` 时保持点查走索引路径，`key_count >= 16` 时仅当 `query_rows >= key_count * 100_000` 才使用 indexed take，secondary-index 路径保留 `4,096 rows/key`。这是通用的行数/键数规则，不是 ES 专属逻辑，也与数据文件格式无关（Vortex 与 Parquet 同一规则）。修复后 T10-6 中 ES 所有可缓存配置均优于 off；默认配置下 ES 达 1.10×（SciFact）、1.51×（TREC-COVID）、1.26×（T2Retrieval）、3.22×（MS MARCO）、3.25×（mMARCO-zh）。ES 仍需支付 HTTP、DataFusion 候选回表与校验成本，因此收益小于 ID-only 入口。

**结果一致性**：每个入口的每种缓存配置/模式都与其自身的 `off` 结果逐查询一致：exact-order 与 set-equal 均 100%——SciFact 300/300、TREC-COVID 50/50、T2Retrieval 100/100（ES 20/20）、MS MARCO 50/50（ES 20/20）、mMARCO-zh 50/50（ES 20/20）。ES 与 native 的排序仍不同（网关 BM25/IDF 与候选集口径差异，见 T9）；T10-6 检查的是各入口对自身 off 基线的一致性。

**固定查询开销限制小/中数据集加速上限**：即使缓存完全免费，固定查询开销也会限制小/中语料的加速比——例如 TREC-COVID native 缓存后 p50 约 13.0ms、off 为 31.6ms，理论上限约 2.4×；SciFact native off 8.14ms、缓存后 4.81ms（约 1.7×）。10×+ 的收益出现在 off 需要反复读取并打开整个 split 的场景（T2Retrieval、MS MARCO、mMARCO-zh）；ES 还包含固定的 HTTP/候选校验成本。默认配置命中行为：warm1 每个入口各 1 次 L1 miss 均由 L2 命中（每数据集 L2 4/4、无 miss）；cold 在 2Q 填充前有预期 L2 miss（8.8M 还会在填充完成、mmap entry 可进入 L1 之前出现额外 L1 miss）。

**范围与限制**：T10-6 是最终代码的五数据集实测；T10-5 复测与上文 T10-1/T10-2 表格属历史缓存构建结果。负载为单 bucket、单进程、各入口顺序查询：没有并发写/维护、没有多进程共享 L2、没有高 churn 或多 shard 运行。8.8M 覆盖有限（6 组配置、off 1 次重复；小 L2 尺寸由较小数据集覆盖）。L1 命中率被工作负载放大，且绝对 QPS 不能跨入口比较（ES 含 HTTP 与候选回表/校验），也不能与 T8/T9 比较。

## 结论

- **让索引累积 delta 即可，但 CDC 后应尽早 compaction。** 由于校验是精确的，陈旧索引项不会降低文本检索质量；生产默认 `auto@1.0` 不触发时无需为质量重建。但 T9（测于读时 shard 合成前，当时 CDC 后为 base+delta 多 split 分别检索）显示：CDC 增量后索引为 base+delta 多 split + mutation，普通查询必须计算 live BM25 统计（排除被隐藏文档并重算文档数/token 数/词项 df），p50/p99 明显高于单 split；显式 compaction 合并回单 split 后延迟恢复（TREC-COVID native p50 49.4 → 14.7 ms，T2Retrieval 26.9 → 7.3 ms，MS MARCO 30.5 → 1,408.8 → 30.7 ms；ES 网关对比见 T9-7）。
- **重建/compaction 仍不是为了质量。** T9 中 CDC 后与 compaction 后 nDCG 基本不变（TREC-COVID 因读时合成前的多 split 候选差异仅 0.0004；MS MARCO 0.1947 → 0.1951）；它的收益是回收磁盘/清理墓碑并恢复单 split 快路径。T1–T7 的“不会让查询更快”只适用于当时无 CDC 增量维护的场景。
- **真实 CDC 必须统一 live 统计口径。** mutation 链隐藏的 base 文档不能计入 BM25 的文档频率/平均长度；native 默认路径与 ES 网关全局重打分在 T9 中修复为使用 live 统计（当前实现中，mutation-backed/排除 shard 上的 plain 与显式 provider-aware 节点都使用 live/排除感知统计；`PhrasePrefixQuery` 仍使用 searcher 语料；跨 bucket 的显式语法保留 shard-local 统计）。修复后 native/SQL/`pg_endpoint` 在同一阶段逐查询一致，ES 的 CDC 后与 compaction 后逐查询一致；详情与证据见 T9-8。
- **分词器按语言选择。** 英文用 `en_stem`，中文必须用 `jieba`；除非需要短语查询或直接从索引读原文，否则关闭位置索引与原文存储。
- **少用 shard，并区分统计范围。** 延迟随 shard 数近似线性增长，因为每个 shard 都要检索与校验；每个 shard 内的多 split 在读取时合成为 shard 级 searcher（旧的 per-split 排序漂移已消除），跨 hash bucket 时显式语法按设计保留 shard-local 统计，普通查询则合并跨 shard 全局/live 统计。T9 的 TREC-COVID 10/50 条 top-10 顺序变化等多 split 差异属于读时合成前的历史结果；SciFact、T2Retrieval、MS MARCO 无差异。每个分区从 1 个 shard 起步，只有写入并行度需要时才增加。
- **候选数 100 是甜点。** Recall@100 在此饱和；更多候选只增延迟，在本文语料上无收益。
- **端到端入口按实测选择。** 旧结论“scan 一定更快 / SQL 多约 100 ms”不成立：1 shard 下 Python 有序 scan 与 DataFusion SQL 同量级，4 bucket 时 SQL 更快（见 T8）。T9 进一步显示 native/SQL/`pg_endpoint` 在 CDC 全流程逐查询一致且延迟接近；ES 网关 `_search` 是端到端 HTTP 计价，主成本是候选回表校验/全局重打分（`_source` 本基准只请求 `source_id`），与 native/SQL/PG 的 ID-only QPS 非同等工作量；延迟随数据文件数增长（SciFact 约 77 ms/6 文件、T2Retrieval 约 940 ms/192–217 文件、8.8M 约 4.0–5.4 s/约 3,000 文件），适合兼容层而非最低延迟路径；当前网关没有 index-only 快路径，8.8M 按 20/50 条采样测量。
- **查询语法决定小集质量。** 自然语言查询中的 `-`、`+`、括号、冒号、中间 `*` 应按普通文本分析；只有引号短语、独立 `AND/OR/NOT/TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~`/`^` 才走 QueryParser。修复后 SciFact/TREC-COVID 的 nDCG@10 从 0.6269/0.4399 恢复到 **0.6611/0.5702**，与 bm25s/Tantivy/Lucene 持平；T2Retrieval/mMARCO 与 bm25s/Lucene 剩余的约 0.005/0.011 差距来自 jieba 实现差异。
- **热路径已去重。** 查询对每个不可变 split 只打开一次只读 bundle；多 split shard 在读取时合成为 shard 级 searcher（Full 放置且准入通过时复用缓存的 composed reader，否则每查询构建 transient reader），并缓存每 segment 的主键列；构建对严格递增唯一主键流跳过逐文档删除，并通过流式 bundle 上传避免整索引内存副本。这些改动不改变索引格式、upsert/compaction 语义，详见 T8。
- **RSS 约束**：T9 测量时未新增缓存、未新增独立维护进程；2026-12 下旬受控 A/B 实测中并行维护最坏 +8.5%、三入口查询 ≤+1.4%，继续作为 RSS 不增证据；T9 给出真实 CDC 全流程的绝对峰值（T9-5）：MS MARCO shared 构建 2,997 MiB、初始维护 5,071 MiB、网关 5,996 MiB、PG server 6,215 MiB（主要来自 compaction 重建）。
- **共享缓存（T10-6，最终代码）**：L1=500MiB、L2=2GiB 同时开启时，native/SQL/PG 在真实 MinIO 上显著受益——默认配置下 SciFact 提升 1.66–1.89×、TREC-COVID 2.32–5.04×、T2Retrieval 12.54–17.69×、MS MARCO 23.43–43.10×、mMARCO-zh 36.43–65.50×；最佳可缓存配置分别达到 1.70–1.90×、2.35–5.04×、12.64–17.81×、23.53–43.10×、36.69–65.50×。ES 在所有可缓存配置上均提升（默认 1.10×/1.51×/1.26×/3.22×/3.25×），旧 T10 的 L2-on 回退已由 PK locator predicate 稀疏回退修复；但 ES 仍需候选回表/校验，收益小于 ID-only 入口。两层都放不下 split 时，cache-on 与 off 同速（0.95–1.04×）；缓存收益需要某一层能保留 shard。T10-6 已在最终代码上重跑全部五个数据集；旧 T10/T10-5 数字是历史缓存构建结果。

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

T9 使用独立的 MinIO 四入口真实 CDC 基准脚本（`/home/zhibin/text_benchmarks/r39/scripts/r39_bench.py`，不随产品仓库提交）：

```sh
# 串行运行单个数据集（内部完成构建、真实 CDC、compaction、查询与释放）
python /home/zhibin/text_benchmarks/r39/scripts/r39_bench.py run --dataset scifact --maint-timeout 1200
# 8.8M 数据集按 T9 采样口径控制 ES 扫描成本
python /home/zhibin/text_benchmarks/r39/scripts/r39_bench.py run --dataset msmarco-passage \
  --query-limit 50 --es-query-limit 20 --es-warmup 5 --score-limit 10 --maint-timeout 1800
# 中文 8.8M 数据集
python /home/zhibin/text_benchmarks/r39/scripts/r39_bench.py run --dataset mmarco-zh \
  --query-limit 50 --es-query-limit 20 --es-warmup 5 --score-limit 10 --maint-timeout 1800
python /home/zhibin/text_benchmarks/r39/scripts/summarize_r39.py
```

完整口径、原始 JSON 与报告：`/home/zhibin/text_benchmarks/r39/REPORT.md`、`/home/zhibin/text_benchmarks/r39/results/`。

常用场景参数：`--scenario build|search|stream|trigger|sql`、`--limit`、`--query-limit`、`--tokenizer`、`--no-positions`、`--stored`、`--shards`、`--candidates`、`--candidate-sweep`、`--policy`、`--max-delta-ratio`、`--drift`、`--rounds`、`--per-round`、`--work-dir`（配合 `search` 复用已构建的表）与 `--out`（JSON 结果）。

## 参见

- [快速开始](quickstart.md)、[API 参考](api.md)、[配置](configuration.md)、[架构与缓存](architecture.md)：全量复测对应的接口与实现说明。
- [Python/Daft 文本检索](../../python/text-search.md)：API、SQL 接口与排序函数。
- [ES 兼容网关](../../connectors/elasticsearch-gateway.md)：T7 使用的 HTTP 契约。
- T9 完整报告与原始结果：`/home/zhibin/text_benchmarks/r39/REPORT.md`、`/home/zhibin/text_benchmarks/r39/results/`（基准工作区，不随仓库提交）。
- [向量索引 Benchmark](../vector-search/benchmarks.md)：ANN 索引的同类研究（那里陈旧候选**确实**会损失召回）。
