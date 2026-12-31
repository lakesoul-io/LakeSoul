---
sidebar_position: 2
sidebar_label: 快速开始
---

# 全文检索快速开始

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页演示最小可用流程：建表时声明文本列、写入数据、通过 Daft/SQL 检索，以及维护与重建。接口细节见 [API 参考](api.md)，参数见[配置](configuration.md)。

## 前置条件

- 已配置 LakeSoul 的 PostgreSQL 元数据库和对象存储（S3/兼容 S3、本地文件系统等）。
- Python 环境已安装 LakeSoul SDK 和 Daft（使用 Daft API 时）。
- 表必须有 `Int64` 或 `UInt64` 主键；被索引的列必须是 `Utf8`、`LargeUtf8` 或 `Utf8View`。

## 1. 建表并声明文本索引

```python
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env()

schema = pa.schema(
    [
        pa.field("id", pa.uint64(), nullable=False),
        pa.field("body", pa.string(), nullable=False),
    ]
)

docs = catalog.create_table(
    "documents",
    path="s3://my-bucket/warehouse/documents",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    text_index=[
        {
            "column": "body",
            "tokenizer": "default",   # 中文改为 "jieba"
            "with_positions": True,
            "stored": False,
        }
    ],
)
```

- `text_index` 可以传单个对象或对象列表；多列会分别建立索引。
- `tokenizer`：英文通常用 `default`（需要英文词干时用 `en_stem`），中文用 `jieba`。
- `with_positions=True` 支持短语查询；`stored=False` 表示不在索引里保存原文（原文仍从数据文件读取）。

PostgreSQL 端点也可以直接用 DDL 声明文本索引：建表时设置 `text_index_columns` 属性，或在已有表上声明 `CREATE INDEX`。

```sql
-- PostgreSQL 端点：建表时声明
CREATE TABLE docs (id BIGINT NOT NULL PRIMARY KEY, body TEXT)
WITH (text_index_columns = '[{"column":"body","tokenizer":"jieba"}]');

-- 或在已有表上声明文本索引
CREATE INDEX docs_body_idx ON docs USING gin (body);
```

只有显式设置 `index_maintenance='deferred'` 时，`CREATE INDEX` 才只声明不构建；未设置或 `off` 时会在返回前同步构建已有数据。`CREATE INDEX`、`REINDEX TABLE` 与 `lakesoul_rebuild_index` 的完整语义见[索引管理](index-management.md)和[PostgreSQL 索引 DDL](../postgres/index-ddl.md#后台索引维护)。

## 2. 写入数据

```python
batch = pa.record_batch(
    [
        pa.array([1, 2, 3], type=pa.uint64()),
        pa.array(
            ["quick brown fox", "lazy dog", "lakehouse full text search"],
            type=pa.string(),
        ),
    ],
    schema=schema,
)

docs.write_arrow(batch)
```

`write_arrow` 只提交数据：自动文本维护由统一的 `lakesoul index_maintenance` 后台进程在提交后追平。`write_daft` 与 `write_ray` 行为一致，`auto_build_index` 仅为源码兼容保留。若没有维护进程且需要立即发布索引，可显式调用 `build_text_index()`：

```python
docs.write_arrow(batch)
docs.build_text_index()  # 显式同步构建；统一维护进程同样会追平
```

自动维护在 CDC base 证明有效时做增量追平；`build_text_index()` 等显式构建对 CDC 表始终全量重建。CDC 增量、显式全量与 `rebuild_mode=none` 的区别见[索引管理](index-management.md)。

## 3. 检索

### 通过 Daft

`lakesoul.daft.text_search` 返回按全局 BM25 分数排序的 top-k：

```python
from lakesoul.daft import text_search

result = (
    text_search(docs, "quick fox", top_k=5, with_score=True)
    .collect()
    .to_arrow()
)
print(result.column("id").to_pylist())
```

### 通过 SQL（DataFusion / PostgreSQL 端点）

```sql
SELECT id, body, text_score(body, 'quick fox') AS score
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 5;
```

- `text_match` 是精确过滤谓词，`text_score` 是 BM25 分数。
- 有限 `LIMIT` 配合 `text_match` 时规划器会走索引候选路径；`ORDER BY text_score(...) DESC` 决定相关性顺序。
- 也可以使用 `ORDER BY score DESC` 按投影别名排序。

说明：

- 普通查询（非显式 Tantivy 语法）的跨 bucket 分数使用查询级 live BM25 统计；`text_score` 可以投影，SQL 宽投影只物化 top-k 行，不再因此强制逐候选回表。
- `ORDER BY text_score DESC` 的未分区单主键查询可走 index-only、宽投影、mutation 覆盖或 pending-tail；带残余谓词（在 `LIMIT` 前求值）、按非 `text_score` 排序、仅过滤且 pending bucket、`LIMIT+OFFSET > 10,000` 或分区 SQL 会回退精确校验/扫描。
- 普通查询把自然语言按分词器切分为词项后做 OR；自然语言中的 `-`、`+`、括号、冒号按普通标点处理。只有显式语法（引号短语、独立 `AND`/`OR`/`NOT`/`TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~`/`^`）才走查询解析器；引号短语需要 `with_positions=true`。同一 hash-bucket shard 内的多 split 在读取时合成，显式语法使用 shard 级统计；跨多个 hash bucket 时仍按设计保留 shard 本地统计（不参与查询级 live 统计）。

详见[文本 SQL 参考](sql-reference.md)与[架构](architecture.md)。

### 通过 scan API

需要纯 Python/Arrow 的全局 BM25 top-k 时，可以使用与 DataFusion SQL 相同语义的排序选项：

```python
rows = (
    docs.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_order_by": "true",   # 等价于 ORDER BY text_score DESC
            "text_search_limit": "20",        # 等价于 LIMIT 20
        }
    )
    .to_arrow_table()
)
```

排序模式会自动使用与 SQL `LIMIT` 相同的每 bucket 候选预算 `max(10 × limit, 100)`，返回按 BM25 降序（同分按主键升序）的全局 top-k；不显式请求 `text_search_scores=true` 时不会输出内部分数列。多 bucket 普通查询在每 bucket 恰一个文本 shard 时使用查询级 live BM25 统计，否则回落 native 默认；显式语法在 shard 内使用 shard 级统计（多 split 合成），跨 bucket 保留 shard 本地统计。`columns=("id",)` 的 Python 有序 scan 在覆盖证明成立时可走窄快路径；payload 投影回退校验，且 Python 有序 scan 不实现 pending-tail、不扫描未覆盖的活动文件，索引未追平时请等待维护追平或改用 SQL 有序查询。

```python
# 低层候选模式：不排序，适合自定义合并
candidates = (
    docs.scan()
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_top_k": "20",
            "text_search_scores": "true",
        }
    )
    .to_arrow_table()
)
```

更多选项见 [API 参考](api.md)。

## 4. 更新、删除与校验

同一个主键再次写入新文本即可完成 upsert：

```python
docs.write_arrow(
    pa.record_batch(
        [pa.array([2], type=pa.uint64()), pa.array(["updated dog"], type=pa.string())],
        schema=schema,
    )
)
```

旧索引项不会作为结果返回：SQL 健康快路径通过覆盖证明/mutation 链在 top-k 前过滤旧版本，回退路径对当前行做精确校验；索引追平后（满足条件的 SQL 有序普通查询还可通过 pending-tail 覆盖未追平的新文件）`"updated dog"` 可正常命中，Python 有序 scan 与 Daft 需等统一维护追平。大量更新或删除后，`rebuild_mode=auto` 会按 delta/base 或 mutation 陈旧比例自动 compaction；`rebuild_mode=none` 只关闭这种自动压缩，不阻止必要的修复性重建。因此通常不需要每次更新后手动重建；修改分词器/CDC change column 后需要立即生效，或想在维护窗口回收磁盘时，可显式重建：

```python
# 从当前活跃数据文件重建所有 shard
docs.build_text_index(rebuild=True)

# 只重建某一列
docs.build_text_index(column="body", rebuild=True)
```

自动维护在 CDC base 证明有效时做增量追平（`cdc_delta` + mutation 链）；显式构建对 CDC 表始终全量重建。SQL 的宽投影/pending-tail 与 Python 有序 scan 的窄快路径边界见 [架构](architecture.md)；按分区重建或模块级入口见 [API 参考](api.md) 和[索引管理](index-management.md)。

## 下一步

- [API 参考](api.md)：Python、scan、Daft、SQL 和 Rust crate 接口。
- [配置](configuration.md)：构建参数、维护模式、缓存与读写选项。
- [架构与缓存](architecture.md)：split 生命周期、构建/查询数据流和精确校验。
- [文本 SQL 参考](sql-reference.md)、[索引管理](index-management.md)与 [PostgreSQL 索引 DDL](../postgres/index-ddl.md)。
- [性能基准](benchmarks.md)：历史 T1–T8 口径与 T9 四入口复测。
