---
sidebar_position: 3
sidebar_label: API 参考
---

# 全文检索 API 参考

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本文按调用层次列出全文检索接口：Python SDK/scan、Daft、SQL（DataFusion/pgwire）、ES 兼容网关，以及底层 `lakesoul-text` Rust crate。最后给出构建、检索和精确校验的语义约定。快速上手见[快速开始](quickstart.md)，SQL 细节见[文本 SQL 参考](sql-reference.md)。

## 1. 接口分层

| 层次 | 入口 | 说明 |
|---|---|---|
| 表声明/维护 | `create_table(text_index=...)`、`build_text_index()`、`build_table_text_index`/`build_partition_text_index` | 声明并构建/重建文本索引 |
| Scan API | `table.scan().options(reader_options={...})` | 默认返回候选行；设置 `text_search_order_by=true` + `text_search_limit=k` 后返回与 DataFusion SQL 一致的全局 BM25 top-k |
| Daft | `lakesoul.daft.text_search(table_or_scan, query, ...)` | 惰性 DataFrame，返回全局 top-k 并按分数排序 |
| SQL | `text_match(column, query)`、`text_score(column, query)` | DataFusion / PostgreSQL 端点查询 |
| ES 兼容网关 | `POST/GET /{index}/_search` | Elasticsearch 兼容 HTTP 入口，见[网关文档](../../connectors/elasticsearch-gateway.md) |
| Rust crate | `lakesoul-text` 的构建、缓存和检索 API | 可独立于 LakeSoul IO/metadata 构建和查询 `.split` |

## 2. Python SDK

### 2.1 表声明与写入

```python
table = catalog.create_table(
    "documents",
    path="s3://bucket/warehouse/documents",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    text_index=[
        {"column": "body", "tokenizer": "jieba"},
    ],
)
```

`text_index` 的参数与默认值见[配置](configuration.md)。建表时会校验主键类型、文本列类型、分词器和 `max_delta_ratio` 等字段。

`table.write_arrow(batch)`、`table.write_daft(...)` 与 `table.write_ray(...)` 都只提交数据；自动文本维护由统一的 `lakesoul index_maintenance` worker 异步追平。`auto_build_index` / `auto_build_vector_index` 仅为源码兼容保留，已无效果。需要立即构建或重建时调用 `build_text_index()`。

### 2.2 构建或重建

```python
table.build_text_index(
    column="body",          # 省略时取表属性；多列时必须指定
    tokenizer="en_stem",    # 覆盖表属性，可选
    with_positions=True,
    stored=False,
    partition_desc="range=2024-01-01",
    rebuild=False,
)
```

- 省略 `column`/参数时使用 `text_index_columns` 表属性中的配置；显式参数只覆盖本次构建。
- `rebuild=False`：对未覆盖的新文件追加 delta split。
- `rebuild=True`：从 shard 的全部活跃数据文件重建（新 generation），用于全量修复、压缩或修改分词器后重建。
- `partitions={"range": "2024-01-01"}` 是 `partition_desc` 的映射写法；两者不能同时传。

模块级入口：

```python
from lakesoul.text_index import (
    build_table_text_index,
    build_partition_text_index,
)

build_table_text_index(
    table_name="documents",
    namespace="default",
    text_column="body",
    tokenizer="jieba",
    rebuild=False,
    store_config=None,  # 省略时为本地存储；对象存储表请显式传入
)

build_partition_text_index(
    table_name="documents",
    namespace="default",
    partition_desc="range=2024-01-01",
    text_column="body",
    rebuild=True,
)
```

两者都返回构建摘要（状态、分区/shard 数量和路径等）。`store_config` 支持对象存储凭证；模块级入口省略 `store_config` 时默认按本地存储处理，对象存储表请显式传入，或优先使用自动读取表对象存储配置的 `table.build_text_index()`。

### 2.3 Scan API 的 `reader_options`

**与 DataFusion SQL 一致的全局 top-k（推荐）**：设置 `text_search_order_by="true"` 和 `text_search_limit=k`。scan 会自动采用与 SQL `LIMIT k` 相同的每 bucket 候选预算 `max(10 × k, 100)`，按 BM25 分数降序（同分按主键升序）排序并截断到 `k`：

```python
rows = (
    table.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_column": "body",
            "text_search_order_by": "true",   # 等价于 SQL ORDER BY text_score DESC
            "text_search_limit": "100",       # 等价于 SQL LIMIT 100
        }
    )
    .to_arrow_table()
)
```

它对应 SQL：

```sql
SELECT id FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 100;
```

内部为了排序会请求分数并启用精确校验；如果未显式设置 `text_search_scores=true`，`__lakesoul_text_score` 会从输出中移除，因此结果列与 SQL 的 `SELECT` 一致。默认情况下（未设置 `text_search_order_by`）scan 仍是低层候选接口：每个 bucket 取 `text_search_top_k` 个候选，不保证全局顺序。

```python
# 低层候选扫描：不排序，适合自己合并/自定义排序
candidates = (
    table.scan()
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_column": "body",
            "text_search_top_k": "20",
            "text_search_scores": "true",
            "text_search_verify": "true",
        }
    )
    .to_arrow_table()
)
```

| 键 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `text_search_query` | String | 必填 | 查询字符串 |
| `text_search_column` | String | 自动推断 | 只声明一个文本列时可省略；多列必须显式指定 |
| `text_search_order_by` | `"true"`/`"false"` | `false` | 为 `true` 时按 BM25 降序、同分按主键升序做全局排序；需要同时设置 `text_search_limit` |
| `text_search_limit` | String 整数 | - | 全局返回行数，语义同 SQL `LIMIT k`；设置后自动使用 `max(10 × k, 100)` 的每 bucket 候选预算 |
| `text_search_top_k` | String 整数 | `10` | 低层候选模式：**每个 shard/bucket** 的候选数量；排序模式会被 SQL 等价预算覆盖 |
| `text_search_scores` | `"true"`/`"false"` | `false` | 在保留列 `__lakesoul_text_score` 返回 BM25 分数；请求分数会启用精确校验 |
| `text_search_verify` | `"true"`/`"false"` | `true` | 对当前行做精确校验；排序模式强制开启，SQL 下推时由上层谓词复核 |

返回行为：

- 排序模式（`text_search_order_by=true`）：全局按 BM25 排序并截断到 `text_search_limit`，结果集合和顺序与同参数的 DataFusion SQL 一致（同分按主键升序）。
- 低层模式：每个 shard/bucket 独立取 `text_search_top_k` 个候选；最终结果数量上限约为 `top_k × shard 数`，不保证全局顺序。
- 设置 `text_search_scores=true` 或显式投影 `__lakesoul_text_score` 时，会返回保留分数列；否则不会出现（排序模式内部使用的分数也不会暴露）。
- 有序 scan 即使只投影 payload 列，也会在内部读取全部主键列，用于精确校验与同分 tie-break；调用方未请求的主键列会从输出中移除。
- 对当前行做精确校验后，已更新或已删除行的陈旧索引项不会返回；但陈旧候选仍会占用候选预算。
- 排序模式支持 `to_arrow_table()`、`to_batches()`、`to_reader()`、`to_daft()`；`to_ray()`/`to_torch()`/`to_huggingface()` 不支持全局排序，会明确报错。`to_arrow_dataset()` 和 `to_scan_config()` 无法表达 Python 层的全局排序与截断，对有序 scan 也会抛出 `ValueError`。

## 3. Daft API

```python
from lakesoul.daft import text_search

df = text_search(
    table_or_scan,          # LakeSoulTable 或已配置的 LakeSoulScan
    "quick fox",            # 查询字符串
    top_k=10,               # 全局返回行数，按分数从高到低
    column=None,            # 多文本列时必须指定
    with_score=False,       # 保留 __lakesoul_text_score
    extra_columns=["ts"],   # 额外返回列
)
rows = df.collect().to_arrow()
```

- 每个 Daft task 负责一个 bucket，调用该 bucket 的文本索引；候选数按 `max(top_k × 3, 16)` 过取，避免精确校验剔除陈旧候选后不足。
- Daft 在候选上按 BM25 分数全局排序并截断到 `top_k`；因此返回顺序由分数决定（跨 bucket 使用各自 BM25 统计量，属于近似排序，与 Elasticsearch 默认跨 shard 行为一致）。
- 主键列与被检索的文本列总会返回；未设置 `with_score=True` 时分数列会被移除。
- 空查询、无文本索引、未声明的列、多个列未显式指定 `column` 都会抛出 `ValueError`。

实现上，`text_search` 使用 scan API 的 `text_search_scores=true` 路径，并在 Daft 中完成最终排序。需要自定义合并逻辑时可以直接使用 `scan.to_daft()` 搭配 `reader_options`。

## 4. SQL API

DataFusion 注册了 `text_match` 和 `text_score` UDF：

```sql
SELECT id, body, text_score(body, 'quick fox') AS score
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 10;
```

完整规则（`LIMIT`、别名排序、没有 `ORDER BY`、多个谓词、无索引列回退等）见[文本 SQL 参考](sql-reference.md)。要点：

- `text_match` 是精确过滤谓词；有有限 `LIMIT` 时规划器可能走索引候选路径。
- `text_score` 可以投影到结果，也可以用于 `ORDER BY ... DESC`；需要有限 `LIMIT` 才会走索引 top-k。
- 带 `ORDER BY text_score(...) DESC` 时，索引返回按各 bucket/split BM25 分数合并的近似全局 top-k；精确校验/上层 `text_match` 负责剔除陈旧候选。
- 普通查询文本按索引分词器切分为词项后做 OR；嵌入自然语言中的 `-`、`+`、括号、冒号等按普通标点处理。显式语法（引号短语、独立 `AND/OR/NOT/TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~`/`^`）才走 QueryParser；引号短语需要 `with_positions=true`。

## 5. Rust `lakesoul-text` API

`lakesoul-text` crate 可以脱离 LakeSoul IO/元数据独立使用，输入 `(u64 主键, 文本)`，输出一个自包含 `.split` 对象。主要公开 API：

### 5.1 配置与构建

```rust
use lakesoul_text::{TextIndexConfig, TextSplitMode, TextSplitWriter};

let config = TextIndexConfig {
    column_name: "body".to_string(),
    tokenizer: "default".to_string(),
    with_positions: false,
    stored: false,
};

// 流式构建：不需要先把所有文档放进一个 Vec
let mut writer = TextSplitWriter::new(
    &config,
    128 * 1024 * 1024,                 // Tantivy writer 预算
    TextSplitMode::StrictlyIncreasing, // 输入主键必须严格递增且唯一
)?;
writer.add_document(1, "quick fox")?;
writer.add_document(2, "lazy dog")?;
let entry = writer.finish(&store, "table/_text_index/body/-5/0").await?;
```

- `TextSplitMode::StrictlyIncreasing`：要求主键严格递增且唯一；违反时 `add_document` 返回 `TextError::NonIncreasingKey`，调用方应丢弃该 writer。满足条件时跳过逐文档 `delete_term`。
- `TextSplitMode::Upsert`：允许任意顺序和重复主键，语义为“最后一条胜出”。
- `TextSplitWriter::with_force_single_segment(config, budget, mode, false)` 可保留多 segment 布局（默认会强制合并为一个 segment）。
- `write_split(&store, prefix, &config, &docs, budget)` 是接收完整 `&[(u64, String)]` 的兼容入口，会自动判断是否可按严格递增路径构建。
- `finish()` 完成 Tantivy commit/merge，并通过通用 `object_store` multipart API 流式上传 `LSTX v1` bundle。

### 5.2 打开缓存与查询

```rust
use lakesoul_text::{PreparedTextIndex, SplitCache};

let cache = SplitCache::from_env();
let index = cache.open(&store, prefix, &entry).await?;

// 一次打开，多次查询；reader snapshot 和主键列会复用
let prepared = PreparedTextIndex::open(&index)?;
let hits = prepared.search("quick fox", 10)?;
```

- `SplitCache::open(&store, index_prefix, entry)`：如果本地缓存不存在，则从对象存储下载、校验 CRC 并解包到 `LAKESOUL_TEXT_SPLIT_CACHE_DIR`（默认系统临时目录）后 `Index::open_in_dir`。
- `PreparedTextIndex::open(&index)`：固定 searcher snapshot，按 segment 缓存主键 fast-field 列；`search`/`search_with(query, top_k, analyzer)` 复用这些资源。
- `search_index(&index, query, top_k)` 与 `search_index_with(..., analyzer)`：一次性查询兼容入口；内部不再在命中循环里重开主键列。
- `search_splits(&indexes, query, top_k_per_split, top_k)`：逐 split 查询后调用 `merge_hits`，按主键保留最高分并排序。
- `verify::matching_ids` / `matching_scores`：对一组当前行 `(pk, Option<text>)` 返回精确匹配结果与分数。普通 OR 查询复用 analyzer 直接做词项匹配；显式 Tantivy 语法或批内分数使用内存小 Tantivy 索引。
- 精确覆盖快路径（`text_search_index_only`）：单个 split 的 `data_files` 恰好覆盖 bucket 全部活动文件、analyzer 配置一致、仅 PK/score 投影、无待应用 mutation 且无额外过滤时，直接返回候选 PK 与分数。CDC 表还要求 split 由 CDC 可见行构建（`cdc_visibility_complete=true`）且记录的 `cdc_change_column` 与当前表/查询一致，两者都只由“走 CDC-aware reader、从全部活动文件重建”产生；覆盖空 split 仍有效并返回空。旧格式/多 split 索引、用其他 change column 构建的 split 与快照不匹配时回退行校验。

### 5.3 构建/查询约定

- 主键在 split 内是 `u64`；返回 `TextHit { id: u64, score: f32 }`。
- `TextSplitEntry` 包含 `split_id`、`filename`、`num_docs`、`file_size`、`format_version`、`data_files`、`cdc_visibility_complete`，以及 CDC 构建时记录的可选 `cdc_change_column`。
- CDC 文本构建始终是整 shard 重建：`TextShardIndexBuilder` 会拒绝同时使用 `with_base` 与 `with_cdc_column`，而不是发布一个标记为 CDC 可见的 delta split。没有可索引文档的 CDC 全量重建会发布覆盖空 split，以保持证明精确。
- `TextSplitWriter::finish` 失败或中途丢弃时不会发布 catalog 条目；对象必须先上传成功，再由上层提交 `IndexCatalog`。
- 索引格式、bundle CRC 和旧 `.split` 读取器保持兼容；不依赖 Parquet/Vortex 或某个特定对象存储实现。

## 6. 错误与限制

- 无文本索引属性时，Python `scan`/Daft 会抛出 `ValueError`；SQL 侧的 `text_match` 在没有索引的表上仍可作为精确全表谓词使用。
- 多个文本列时必须显式指定 `text_search_column`/`column`。
- `text_search_top_k` 是**每个 shard** 的候选数，不是全局返回上限；最终行数受 shard 数和精确校验影响。
- 跨 shard BM25 统计量各自独立，排序是近似全局排序；需要严格的全语料 BM25 排名时，应把候选分数汇总或选用支持全局统计的检索路径。
- 当前不对 `text_score` 单独使用（没有 `text_match`/有限 `LIMIT`）的情形提供加速路径；见[SQL 参考](sql-reference.md)。
- `with_positions=false` 时短语查询不可用；`stored=false` 时索引不返回原文。
- 生产 SQL 路径还包括 merge-on-read、精确校验和多 bucket 合并，绝对延迟应与[性能基准](benchmarks.md)的 scan/Daft/SQL 口径区分。

## 下一步

- [快速开始](quickstart.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [文本 SQL 参考](sql-reference.md)
- [索引管理](index-management.md)
- [性能基准](benchmarks.md)
