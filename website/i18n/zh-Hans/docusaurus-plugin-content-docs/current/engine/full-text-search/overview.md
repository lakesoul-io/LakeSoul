---
sidebar_position: 1
sidebar_label: 概览
---

# 全文检索

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul 在表数据旁边维护 Tantivy 全文索引，用 BM25 排序。索引由后台 worker 异步维护，top-k 查询由索引回答，而不是全表扫描。

## 能获得什么

- **`text_match(column, query)`** 作为过滤谓词。
- **`text_score(column, query)`** 投影 BM25 分数，或放在 `ORDER BY` 里做排序。
- **Top-k 下推**：`WHERE text_match(...) ORDER BY text_score(...) DESC LIMIT k` 从索引返回全局 top-k。
- **同一个引擎**：全文结果可以和向量检索、普通 SQL 的 join 和聚合组合。

## 性能与实现要点

- **准备好的查询路径**：每个不可变 split 的 reader snapshot 和主键 fast-field 列会被缓存，后续查询复用，避免在每个 top-k 命中上重开主键列。生产分片缓存保存的是 prepared split，而不是每次查询重建 reader。
- **流式索引构建**：构建器从 merge-on-read 行流逐批写入 Tantivy，不需要先把整个 shard 的文本收集到内存。输入主键严格递增且唯一时跳过逐文档 `delete_term`；无法证明顺序或存在重复主键时回退通用 upsert 路径，保持“最后一条胜出”语义。
- **流式 bundle 上传**：索引打包使用 `LSTX v1` 格式，按文件流式计算 CRC，并通过通用 `object_store` API 分块上传；不依赖 Parquet、Vortex 或其他湖仓数据文件格式，也不依赖特定对象存储实现。
- **精确校验与 index-only 快路径**：查询先由各 split 返回 BM25 top-k 候选，再结合当前行文本做精确校验，因此历史版本或已删除行不会作为结果返回。对于有序 PK/score 查询，若单个 split 完整覆盖当前 bucket 的全部活动文件、索引 analyzer 与表配置一致且无待应用 mutation，可直接由索引返回候选和分数，跳过回表。CDC 表在 split 由 CDC 可见行构建（merge-on-read 后过滤 delete 墓碑）且记录的 change column 与表属性一致时同样满足条件；CDC 写会使被写到的 shard 从完整活动快照重建为单个这样的 split，无剩余文档时发布覆盖空 split。旧格式/增量多 split、用其他 change column 构建的 CDC split、索引滞后、payload 投影与额外过滤仍回退精确校验。跨 split 的陈旧候选仍可能占用候选预算，大量更新后应适时 compaction。

在 8.84M 文档全量 MS MARCO（真实 MinIO）上，需要区分两层口径：

- **引擎级**（Rust `lakesoul-text` 直接查询 prepared split，旧口径）：p50 从 55.0 ms 降到 5.12 ms，构建峰值 RSS 从 15.8 GiB 降到 5.3 GiB，索引构建从 130.0 s 降到 98.1 s。该数字只衡量索引引擎本身，**不是** Python scan / DataFusion SQL 的端到端延迟。
- **端到端（index-only 快路径，2026-12-21 查询修复后）**（Python SDK 流式写入 + `build_text_index`，同一张表用 Python 有序 scan 或 DataFusion SQL 查 top-100，单 shard）：MS MARCO 数据写入 92.2 s、索引构建 94.1 s、构建峰值 RSS 6.20 GiB；100 条均匀采样查询中，Python scan p50 为 19.69 ms（42.3 QPS），DataFusion SQL p50 为 20.30 ms（41.5 QPS），两者 top-100 集合与顺序一致。修复前同一口径为 1,762 / 1,599 ms；主要成本曾是 10× 候选过取、精确校验回表、SQL 残余谓词与投影问题、Python 物化。SciFact、TREC-COVID、T2Retrieval、mMARCO 及 CDC/更新/回退路径的结果和边界见 T8。
- **质量得分（全查询，2026-12-21 查询语法与 jieba 标点过滤修复后）**：nDCG@10 为 SciFact **0.661084**、TREC-COVID **0.570176**、T2Retrieval **0.626140**、MS MARCO **0.220687**、mMARCO **0.146956**；SciFact/TREC-COVID 与 bm25s/Tantivy/Lucene 基本持平，T2Retrieval/mMARCO 高于 Tantivy、距 bm25s/Lucene 约 0.003/0.006（jieba 实现差异）；完整对照见 T8。

完整对比、查询采样口径和 4-bucket 对照见 [Benchmark](benchmarks.md) 的 T8 一节。Python 排序扫描的接口说明见 [API 参考](api.md) 与[配置](configuration.md)。

## 示例

```sql
SELECT id, title, body
FROM documents
WHERE text_match(body, 'lakehouse')
ORDER BY text_score(body, 'lakehouse') DESC
LIMIT 10;
```

## 创建索引

文本索引通过 Python SDK 在表上声明：

```python
catalog.create_table(
    name="documents",
    path="s3://my-bucket/warehouse/documents",
    schema=documents_schema,
    primary_keys=["id"],
    text_index=[{"column": "body", "tokenizer": "jieba"}],
)
```

之后 PostgreSQL 端点用 `text_match` 和 `text_score` 查询这张表。

## 下一步

- [快速开始](quickstart.md)
- [API 参考](api.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [文本 SQL 参考](sql-reference.md)
- [索引管理](index-management.md)
- [Benchmark](benchmarks.md)
