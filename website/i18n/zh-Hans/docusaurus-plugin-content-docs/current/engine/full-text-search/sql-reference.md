---
sidebar_position: 6
sidebar_label: SQL 参考
---

# 文本 SQL 参考

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## 函数

| 函数 | 返回 | 用途 |
| --- | --- | --- |
| `text_match(column, query)` | Boolean | 过滤谓词 |
| `text_score(column, query)` | BM25 分数 | 投影到结果集，或用于 `ORDER BY` |

`text_match` 对列求值查询。`text_score` 提供 BM25 分数，可以投影到结果集（也支持别名），并可用在 `ORDER BY ... DESC` 中参与排序。

## Top-k 查询

```sql
SELECT id, title, text_score(body, 'lakehouse') AS score
FROM documents
WHERE text_match(body, 'lakehouse')
ORDER BY text_score(body, 'lakehouse') DESC
LIMIT 10;
```

规划器识别这个模式，向文本索引请求全局 top-k。索引路径需要有限的 `LIMIT`；`text_score` 可以直接出现在 `SELECT`/`ORDER BY` 中，也可以用别名排序。

只过滤、不排序时也可以使用 `text_score`：

```sql
SELECT id, text_score(body, 'lakehouse') AS score
FROM documents
WHERE text_match(body, 'lakehouse')
LIMIT 10;
```

`SELECT *` 不会暴露内部使用的分数列。

## 只过滤、不排序

```sql
SELECT id, title
FROM documents
WHERE text_match(body, 'lakehouse');
```

有有限 `LIMIT` 时，`text_match` 仍可走索引候选路径；如果没有 `ORDER BY text_score(...) DESC`，SQL 不保证结果顺序，但索引仍可能用于生成候选并减少扫描量。没有有限 `LIMIT` 时，规划器回退到精确扫描；结果仍然正确，但不使用 top-k 索引路径。

## 规则

- `text_score` 可以投影到结果集，也可出现在 `ORDER BY ... DESC` 中；别名排序受支持。
- 没有有限 `LIMIT` 时，规划器回退到精确扫描。
- 列必须通过 Python SDK 声明了文本索引。
- 查询串是标量表达式；支持参数。
- 多个 `text_match` 谓词按普通布尔过滤求值。
- 索引路径返回的候选会再由 `text_match`（或 I/O 层的精确校验）对当前行复核，陈旧索引项不会作为结果返回。
- 残余 `text_match` 会改写为表配置的分词器；当查询只有该精确 `text_match` 且有 `ORDER BY text_score DESC LIMIT k` 时，上层重复过滤会被去掉，由索引精确校验负责。
- 自然语言查询中的 `-`、`+`、括号、冒号等按普通标点处理，只有显式语法（引号短语、独立 `AND`/`OR`/`NOT`/`TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~`/`^`）才使用查询解析器。
- 满足精确覆盖条件（单个 split 覆盖 bucket 全部活动文件、配置一致、仅投影 PK/score、无待应用 mutation；CDC 表还要求由全量重建产生的 CDC 可见 split 且记录的 change column 与表属性一致）时走 index-only 快路径。SQL 中投影 `text_score(...)` 会把文本列带进 scan 投影，因此 SQL 的分数查询走精确校验路径；Python 有序 scan 只投影主键与 `__lakesoul_text_score` 时走快路径。CDC 写入会从全部活动文件重建受影响 shard；全删除重建会发布覆盖空 split，快路径返回空。带额外谓词（如 `AND id > 0`）或 payload 投影的查询仍走回表校验，额外谓词在 `LIMIT` 之后求值。分区表上的 SQL scan 会物化分区列并尊重投影，但分区表的 SQL 文本查询目前仍走精确校验路径；Python 有序 scan 仍可按分区使用精确覆盖快路径。

## 分词器

索引按列选择一个分词器：

| 分词器 | 行为 |
| --- | --- |
| `jieba` | 中文分词（默认） |
| `default` | Tantivy 默认分词器 |
| `en_stem` | 英文词干 |
| `whitespace` | 按空白切分 |
| `raw` | 整个值作为一个 token |

分词器在创建索引时固定。

## 下一步

- [快速开始](quickstart.md)
- [API 参考](api.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [索引管理](index-management.md)
- [Benchmark](benchmarks.md)
- [向量检索](../vector-search/quickstart.md)
