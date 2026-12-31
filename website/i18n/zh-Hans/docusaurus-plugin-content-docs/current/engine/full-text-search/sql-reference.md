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

规划器识别这个模式，向文本索引请求全局 top-k。索引路径需要有限的 `LIMIT`；`text_score` 可以直接出现在 `SELECT`/`ORDER BY` 中，也可以用别名排序。普通查询（非显式 Tantivy 语法）的跨 bucket 分数使用查询级 live BM25 统计；显式语法在 shard 内使用 shard 级统计（多 split 合成），在 mutation-backed/排除 shard 上 provider-aware 显式节点也使用 live/排除感知统计（`PhrasePrefixQuery` 例外），跨 bucket 按设计保留 shard 本地统计（无跨 bucket 全局统计）。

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

有有限 `LIMIT` 时，`text_match` 仍可走索引候选路径；如果没有 `ORDER BY text_score(...) DESC`，SQL 不保证结果顺序，但索引仍可能用于生成候选并减少扫描量。仅过滤且 bucket 健康时可走候选路径；涉及 pending bucket 时按设计回退精确扫描。没有有限 `LIMIT` 时，规划器回退到精确扫描；结果仍然正确，但不使用 top-k 索引路径。

## 规则

- `text_score` 可以投影到结果集，也可出现在 `ORDER BY ... DESC` 中；别名排序受支持。`text_score` 投影不会强制逐候选回表（SQL 宽投影只物化 top-k 行）；没有 `text_match` 的 `text_score` 查询不会下推文本检索。
- 没有有限 `LIMIT` 时，规划器回退到精确扫描。有限 `LIMIT` 下，每 bucket 候选预算为 `max(10 × (LIMIT + OFFSET), 100)`（无 `OFFSET` 时即 `max(10 × LIMIT, 100)`；`LIMIT + OFFSET > 10,000` 回退精确扫描）。带 `OFFSET` 时，下推的 top-k 预算为 `LIMIT + OFFSET`，外层 `Limit` 再丢弃前 `OFFSET` 行。
- 列可以通过 Python `text_index`、表属性 `text_index_columns` 或 PostgreSQL `CREATE INDEX ... USING gin` 声明文本索引。只有显式设置 `index_maintenance='deferred'` 时，`CREATE INDEX` 才只声明不构建；其余情况会同步构建已有数据。详见[索引管理](index-management.md)与 [PostgreSQL 索引 DDL](../postgres/index-ddl.md#后台索引维护)。
- 查询串是标量表达式；支持参数。
- 多个 `text_match` 谓词按普通布尔过滤求值。带额外残余谓词（如 `AND id > 0`）时整查询走精确扫描，谓词在 `LIMIT` **之前**求值；不要假设先 LIMIT 再过滤。
- 回退路径返回的候选会再由精确校验对当前行复核，陈旧索引项不会作为结果返回；健康快路径通过覆盖证明/mutation 链在 top-k 前过滤，等价于精确结果。CDC 表由统一维护增量追平，CDC 表的显式构建始终全量重建；修改 `lakesoul_cdc_change_column` 会使旧证明失效并回退校验，直到维护重建。
- 残余 `text_match` 会改写为表配置的分词器；当查询只有该精确 `text_match` 且有 `ORDER BY text_score DESC LIMIT k` 时，上层重复过滤会被去掉。健康快路径（覆盖证明/mutation 链）下不再逐候选回表；回退或不可证明时仍由 I/O 层精确校验负责。
- 自然语言查询中的 `-`、`+`、括号、冒号等按普通标点处理，只有显式语法（引号短语、独立 `AND`/`OR`/`NOT`/`TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~`/`^`）才使用查询解析器。引号短语需要 `with_positions=true`。
- **快路径（仅 DataFusion SQL / pg_endpoint）**：未分区、单主键、普通查询、`ORDER BY text_score DESC` 时，以下情况可跳过回表：
  - 窄投影（只投影 PK/分数）：单 split exact-cover（无 mutation；CDC 单 split 需为当前 change column 的 `cdc_visibility_complete` 快照），或非 CDC 多 split 全部 `clean_chain=true` 且并集精确覆盖；
  - 宽投影（如 `SELECT id, body`、投影 `text_score(...)`；输出列可直接映射到数据文件）：全健康或 clean pending 前缀时用索引排名，再按主键只物化 top-k 行（pending 尾部先精确扫描参与排名）；无法映射时回退；
  - mutation-backed 覆盖：合法 mutation 链（CDC 增量 `base + cdc_delta` 或非 CDC 重叠 upsert），collector 在 top-k 前按链过滤陈旧项；CDC 还需 `text_index_cdc_proof_ready`（当前 change column 的完整证明；全删除的覆盖空 split 有效）；
  - pending-tail：存在未覆盖活动文件时，已覆盖前缀走索引、尾部精确扫描；尾部触及的主键（CDC 含墓碑）在 top-k 前从索引前缀排除（上限 10,000）；超过上限或证明不成立时整查询回退精确扫描。
- **回退与边界**：非 `text_score` 排序（如 `ORDER BY id`）、仅过滤（无 `ORDER BY`）且涉及 pending bucket、`LIMIT + OFFSET > 10,000`、SQL 分区查询（走精确校验路径）、残余谓词、无法映射到文件列的宽投影、legacy 重叠多 split 且无 mutation 链、CDC 证明不匹配/时间旅行不一致时，走精确扫描/校验。仅过滤且 bucket 健康时可走候选路径，但不保证顺序。
- **统计与排序**：普通查询（非显式 Tantivy 语法）的跨 shard 分数使用查询级 live BM25 统计；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计，mutation-free shard 使用合成后的 shard 级统计。单个 hash-bucket shard 内的多 split 在读取时合成为一个 shard 级 searcher；在 mutation-backed 或排除主键的 shard 上，plain 与显式 term/phrase/boolean/boost 节点使用调用方传入或内部计算的 shard 级 live/排除感知统计，消除这些节点在 compaction 前后的分数漂移；`PhrasePrefixQuery` 仍从 shard 级 inclusive searcher 语料打分（命中仍按 mutation/exclusion 过滤）；少量短前缀残余也来自 per-segment `max_expansions`/并列截断。显式 Tantivy 语法/查询期 analyzer 覆盖跨多个 hash bucket 时按设计保留 shard 本地统计（无跨 bucket 全局统计），因此可能与单一全局索引不同。快路径的 tie 截断顺序不保证与全量精确排序相同；set/tie-aware/recall 与 nDCG 保持一致。
- **Python 与 Daft**：Python 有序 scan 仅 PK/分数窄投影可走 index-only，payload 投影回退校验；pending-tail 与宽投影 top-k 物化不在 Python native 路径中，Python 有序 scan 只基于已解析索引 shard 的候选、不扫描未覆盖的活动文件，索引未追平时请等维护追平或使用 SQL 有序查询。Daft `text_search` 仍是每 bucket `max(3 × top_k, 16)` 候选 + 校验 + 全局排序，普通查询使用查询级 live 统计（多 bucket 由 Python 层合并，单 bucket 或某 bucket 非单 shard 时回落 native 默认），且不走 pending-tail/宽投影快路径。
- 分区表上的 SQL scan 会物化分区列并尊重投影，但 SQL 分区文本查询走精确校验路径；Python 有序 scan 在投影仅为 PK/分数且分区 shard 覆盖成立时可按分区走快路径。
- `SELECT *` 不包含分数列；需要分数时显式投影 `text_score(...)` 或 `__lakesoul_text_score`（Python scan）。

## 分词器

索引按列选择一个分词器：

| 分词器 | 行为 |
| --- | --- |
| `jieba` | 中文分词（默认） |
| `default` | Tantivy 默认分词器 |
| `en_stem` | 英文词干 |
| `whitespace` | 按空白切分 |
| `raw` | 整个值作为一个 token |

分词器在创建索引时固定。修改分词器时需同步更新表属性并执行重建；自动维护也会检测 analyzer/header 与表属性不一致并重建。索引声明、自动/显式构建与 PG `CREATE INDEX` 语义见[索引管理](index-management.md)；快路径结果与精确校验的机制见[架构](architecture.md)。

## 下一步

- [快速开始](quickstart.md)
- [API 参考](api.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [索引管理](index-management.md)
- [Benchmark](benchmarks.md)
- [向量检索](../vector-search/quickstart.md)
