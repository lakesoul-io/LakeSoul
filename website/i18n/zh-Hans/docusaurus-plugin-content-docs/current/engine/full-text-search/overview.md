---
sidebar_position: 1
sidebar_label: 概览
---

# 全文检索

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul 在表数据旁边维护 Tantivy 全文索引，用 BM25 排序。写路径只提交数据；自动维护由统一的 `lakesoul index_maintenance` 进程异步追平。满足覆盖证明的 top-k 查询由索引回答，避免逐候选回表；无法证明时回退精确校验或扫描。

## 能获得什么

- **`text_match(column, query)`** 作为过滤谓词。
- **`text_score(column, query)`** 投影 BM25 分数，或放在 `ORDER BY` 里做排序。
- **Top-k 下推**：`WHERE text_match(...) ORDER BY text_score(...) DESC LIMIT k` 从索引返回全局 top-k。
- **同一个引擎**：全文结果可以和向量检索、普通 SQL 的 join 和聚合组合。

## 性能与实现要点

- **统一维护**：写路径只提交数据文件；`lakesoul index_maintenance` 通过持久化队列/租约异步追平（PG 端点与 ES 网关默认 `local` 子进程监督，也支持 `external`/`off`）。同一文本列的各 shard 默认并行构建（shard 数 ≤4 → 2 路，>4 → 3 路）；长驻每 300 秒、`--once` 每轮执行表级文本 GC sweep。显式构建（`build_text_index()`、PG `REINDEX TABLE`/`lakesoul_rebuild_index`、非 deferred 的 `CREATE INDEX`）是同步入口，不属于写路径。
- **共享缓存与准备好的查询路径**：text 与 vector 共用进程内 Moka shard cache（L1，TinyLFU 准入）和本地磁盘 `IndexDiskCache`（L2，`<LAKESOUL_CACHE_PATH>/index-cache` 的 `text` namespace，与 vector segments/PK 共用 `LAKESOUL_INDEX_SSD_BYTES`）。L2 命中先校验 keyed `LSXC` 缓存文件（header、完整 cache key、payload 长度与文件长度；≤1 MiB payload 堆读并每次校验每文件 CRC，更大映射 payload 在进程级 mapping 上限内 mmap，并在进程内首次打开未变化文件时全量校验一次 CRC；mapping 上限 4096，映射有界且淘汰只 unlink 文件，不耗尽地址空间），再通过只读 `SplitBundle` 打开，不再解包。L2 采用严格 L1 级 2Q：同一 shard 的第二次逻辑 search 访问才异步填 L2（超过 L1 budget 没有首次访问例外；跨进程用 `<hash>.lock.tmp` 锁协调，已有本 key 有效文件则复用）；填完后丢弃 heap-backed L1 entry，下一次查询从 L2 重新打开（大文件 mmap，小文件堆读）。单 split 缓存文件长度（`20 + key.len() + split.file_size`）需 ≤ `LAKESOUL_INDEX_SSD_BYTES` 的一半才可缓存（vector segment 用 1/4）；超限 split 在 split 层跳过 L2 lookup（不打开/校验文件、不记 L2 miss）且永不写 L2；旧文件超过当前上限时留在原处但不被 serve。L1 对单 entry 有硬上限：超过 L1 预算的 entry 只服务当前查询、不插入 L1（每次访问都会重载），避免巨大 shard 挤掉已驻留 entry；若没有任何 split 能进入 L2 半预算且 shard 最小堆（`sum(split.file_size)`）超过 L1，text loader 直接走与 cache-off 相同的 uncached loader（租约语义不变）；而堆形式超过 L1 的 shard 仍可在 L2 填充后以 mmap entry 进入 L1（例如约 688 MB 单 split 在 L1=500MiB、L2=2GiB 下重开为约 133 KiB heap）。每个 split 的 reader snapshot 和主键 fast-field 列在 L1 复用；SQL、ES 网关与 Python/Daft 传入 lazy 租约 provider，L1 命中跳过读租约，L1 miss 在读取对象存储前按精确 resolved commit 取租约。缓存不参与覆盖证明/CDC/精确校验等正确性判断。
- **流式索引构建与上传**：构建器从 merge-on-read 行流逐批写入 Tantivy，不需要先把整个 shard 的文本收集到内存；输入主键严格递增且唯一时跳过逐文档 `delete_term`，否则回退通用 upsert 路径（最后一条胜出）。索引打包使用 `LSTX v1` 格式，按文件流式计算 CRC 并通过通用 `object_store` 分块上传；不依赖 Parquet/Vortex 或特定对象存储实现。
- **快路径与精确校验**：SQL 未分区单主键普通有序查询在证明成立时可走 index-only、宽投影（只物化 top-k）或 mutation 覆盖（CDC 增量/非 CDC 重叠链），存在未覆盖活动文件时走 pending-tail；Python 有序 scan 只对 PK/分数窄投影走 index-only，payload 投影回退校验，且不实现 pending-tail；Daft 仍是候选+校验。无法证明时回退 merge-on-read + 精确校验（普通 OR 用 `matching_ids`，显式 Tantivy 语法用 `matching_scores`）。CDC 表由统一维护做增量追平，显式构建仍全量重建；旧版本通过 mutation 链或精确校验被过滤。
- **全局排名**：普通查询（非显式 Tantivy 语法）使用 live 统计：SQL 与多 bucket 的 Python/Daft 查询在查询时合并参与 shard 的 live BM25 统计（Python/Daft 要求每 bucket 恰一个文本 shard，否则回落 native 默认）；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计（clean 多 split 合并 inclusive，单 clean split 本地即全局）。显式 Tantivy 语法与底层 split 级原语（`PreparedTextIndex`/`search_splits`）仍使用本地统计。2026-12 下旬复测的 Python native / SQL / pg_endpoint 三入口（1b/4b）p50 与 baseline 在 ±1% 内，nDCG@10 均为 0.6611（300/300 parity）。
- **实测边界**：2026-12 下旬本地门禁中并行维护 4/8/16/32 bucket 的中位加速为 1.50×/1.88×/1.90×/2.01×，峰值 RSS 最坏 +8.5%（≤10% 约束内）；门禁并非全绿——并发写/维护与 pending-tail 查询重叠时 p50 约 +19%、p99 达 1.66–2.43×，冷启动无收益，filter-only pending bucket 仍整桶精确扫描。T9 的五个数据集真实 CDC 复测中，普通查询在追平后 native/SQL/pg_endpoint 的 top-10 顺序在 SciFact 300/300、T2Retrieval 100/100、MS MARCO 50/50 上一致；ES 网关追平与 compaction 后 `nDCG@10` 在 SciFact 均为 0.664347（与原生 BM25 公式/IDF 口径不同，不要求逐条分数相等）。多 split 与 compaction 单 split 之间，TREC-COVID 有 10/50 条 top-10 顺序差异，mMARCO 集合与 nDCG 相同但并列分数导致顺序 49/50（top-100 顺序 37/50）；ES 在五个数据集上两阶段逐查询完全一致。T9 另显示 CDC 后 live 统计在 8.84M 语料上成本显著（MS MARCO native/SQL/pg_endpoint p50 约 1.4 s，mMARCO 约 1.04–1.05 s；compaction 后分别恢复约 30–36 ms 与 21–25 ms）；这些 T9 数据测于共享缓存改造前，缓存阶段已实现上述 L1/L2、2Q 填充、metadata 批量解析和 shard 统计缓存，但未重新测量 8.8M 的 live 统计收益。T10 五数据集已在真实 MinIO 上完成初始单 split 的四入口实测：2026-12-29 的早期缓存实现矩阵与 2026-12-30 的 SciFact 单集复测（T10-5）均为历史缓存构建结果；2026-12-30 在 Phase 1 之前的代码上已对五个数据集全部重跑缓存大小矩阵（T10-6，含 L1 1MiB–2GiB、L2 0–2GiB 扫描，不含 CDC 后 live 统计）；Phase 1 多 split 实测（64MiB 目标）见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)。默认 L1=500MiB/L2=2GiB 下 native/SQL/PG 提升 SciFact 1.66–1.89×、TREC-COVID 2.32–5.04×、T2Retrieval 12.54–17.69×、MS MARCO 23.43–43.10×、mMARCO-zh 36.43–65.50×；ES 在所有可缓存配置上均提升（1.08–3.33×；默认冷 L2 1.10–3.25×）；在上述 Phase 1 之前基线中，两层都放不下时与 off 同速（0.95–1.04×）。详见[架构 §8](architecture.md)与 [Benchmarks](benchmarks.md)（含 T8 历史、T9 四入口复测、T10 历史与 T10-6 Phase 1 之前实测）。

T8（2026-12，MinIO，1 shard / 4-bucket 对照）是快路径早期的端到端口径：MS MARCO 写入 92.2 s、构建 94.1 s、峰值 RSS 6.20 GiB，top-100 p50 为 Python scan 19.69 ms / DataFusion SQL 20.30 ms（100 条采样）；旧口径为 1,762 / 1,599 ms。T8 的延迟、质量与 4-bucket 对照保留为历史证据；Python 排序扫描的接口说明见 [API 参考](api.md) 与[配置](configuration.md)，当前查询路径与边界以本文、[架构](architecture.md)和 T9 为准。

## 示例

```sql
SELECT id, title, body
FROM documents
WHERE text_match(body, 'lakehouse')
ORDER BY text_score(body, 'lakehouse') DESC
LIMIT 10;
```

## 创建索引

文本索引可以通过 Python SDK 或 PostgreSQL DDL 在表上声明：

```python
catalog.create_table(
    name="documents",
    path="s3://my-bucket/warehouse/documents",
    schema=documents_schema,
    primary_keys=["id"],
    text_index=[{"column": "body", "tokenizer": "jieba"}],
)
```

```sql
-- PostgreSQL 端点：建表时声明，或在已有表上 CREATE INDEX
CREATE INDEX docs_body_idx ON docs USING gin (body);
```

之后 PostgreSQL 端点用 `text_match` 和 `text_score` 查询这张表。写入只提交数据文件；自动维护由 `lakesoul index_maintenance` 追平，显式构建/重建与 PG `CREATE INDEX` 的 deferred 语义见[索引管理](index-management.md)和[PostgreSQL 索引 DDL](../postgres/index-ddl.md)。

## 下一步

- [快速开始](quickstart.md)
- [API 参考](api.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [文本 SQL 参考](sql-reference.md)
- [索引管理](index-management.md)
- [Benchmark](benchmarks.md)
