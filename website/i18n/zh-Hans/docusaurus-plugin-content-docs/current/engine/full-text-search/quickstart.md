---
sidebar_position: 2
sidebar_label: 快速开始
---

# 全文检索快速开始

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页演示最小可用流程：建表时声明文本列、写入数据、通过 Daft/SQL 检索，以及手动重建。接口细节见 [API 参考](api.md)，参数见[配置](configuration.md)。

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

`write_arrow` 只提交数据：自动文本维护由统一的 `lakesoul index_maintenance` 后台 worker 在提交后追平。`write_daft` 与 `write_ray` 行为一致，`auto_build_index` 仅为源码兼容保留。若没有 worker 且需要立即发布索引，可显式调用 `build_text_index()`：

```python
docs.write_arrow(batch)
docs.build_text_index()  # 显式同步构建；后台 worker 同样会追平
```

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

排序模式会自动使用与 SQL `LIMIT` 相同的每 bucket 候选预算 `max(10 × limit, 100)`，返回按 BM25 降序（同分按主键升序）的全局 top-k；不显式请求 `text_search_scores=true` 时不会输出内部分数列。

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

旧的索引 split 可能仍包含 `"lazy dog"` 的旧版本，但检索会对当前行文本做精确校验，所以旧文本不会返回；`"updated dog"` 可以正常命中。大量更新后，旧版本仍可能占用每个 bucket 的候选预算，可按需重建索引：

```python
# 从当前活跃数据文件重建所有 shard
docs.build_text_index(rebuild=True)

# 只重建某一列
docs.build_text_index(column="body", rebuild=True)
```

也可以按分区重建，或使用模块级入口；见 [API 参考](api.md) 和[索引管理](index-management.md)。

## 下一步

- [API 参考](api.md)：Python、scan、Daft、SQL 和 Rust crate 接口。
- [配置](configuration.md)：构建参数、维护模式、缓存与读写选项。
- [架构与缓存](architecture.md)：split 生命周期、查询/构建数据流和精确校验。
- [文本 SQL 参考](sql-reference.md) 与[索引管理](index-management.md)。
- [性能基准](benchmarks.md)：全量语料优化复测和参数建议。
