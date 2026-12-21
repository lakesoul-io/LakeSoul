---
sidebar_position: 1
sidebar_label: 概览
---

# 全文检索

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul 在表数据旁边维护 Tantivy 全文索引，用 BM25 排序。索引随写入维护，top-k 查询由索引回答，而不是全表扫描。

## 能获得什么

- **`text_match(column, query)`** 作为过滤谓词。
- **`text_score(column, query)`** 投影 BM25 分数，或放在 `ORDER BY` 里做排序。
- **Top-k 下推**：`WHERE text_match(...) ORDER BY text_score(...) DESC LIMIT k` 从索引返回全局 top-k。
- **同一个引擎**：全文结果可以和向量检索、普通 SQL 的 join 和聚合组合。

## 性能与实现要点

- **准备好的查询路径**：每个不可变 split 的 reader snapshot 和主键 fast-field 列会被缓存，后续查询复用，避免在每个 top-k 命中上重开主键列。生产分片缓存保存的是 prepared split，而不是每次查询重建 reader。
- **流式索引构建**：构建器从 merge-on-read 行流逐批写入 Tantivy，不需要先把整个 shard 的文本收集到内存。输入主键严格递增且唯一时跳过逐文档 `delete_term`；无法证明顺序或存在重复主键时回退通用 upsert 路径，保持“最后一条胜出”语义。
- **流式 bundle 上传**：索引打包使用 `LSTX v1` 格式，按文件流式计算 CRC，并通过通用 `object_store` API 分块上传；不依赖 Parquet、Vortex 或其他湖仓数据文件格式，也不依赖特定对象存储实现。
- **精确校验**：查询先由各 split 返回 BM25 top-k 候选，再结合当前行文本做精确校验，因此历史版本或已删除行不会作为结果返回；跨 split 的陈旧候选仍可能占用候选预算，使用大量更新后应适时执行 compaction。

在 8.84M 文档全量 MS MARCO 上（真实 MinIO），上述优化使查询 p50 从 55.0 ms 降到 5.12 ms、构建峰值 RSS 从 15.8 GiB 降到 5.3 GiB、构建时间从 130.0 s 降到 98.1 s；完整对比见 [Benchmark](benchmarks.md) 的 T8 一节。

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
