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
| 表声明/维护 | `create_table(text_index=...)`、`build_text_index()`、`build_table_text_index`/`build_partition_text_index`、PG `CREATE INDEX`/`REINDEX TABLE`/`lakesoul_rebuild_index`、`lakesoul index_maintenance` | 声明、显式构建/重建与统一自动维护 |
| Scan API | `table.scan().options(reader_options={...})` | 默认返回候选行；设置 `text_search_order_by=true` + `text_search_limit=k` 后返回与 DataFusion SQL 一致的全局 BM25 top-k |
| Daft | `lakesoul.daft.text_search(table_or_scan, query, ...)` | 惰性 DataFrame，返回全局 top-k 并按分数排序 |
| SQL | `text_match(column, query)`、`text_score(column, query)` | DataFusion / PostgreSQL 端点查询 |
| ES 兼容网关 | `POST/GET /{index}/_search` | Elasticsearch 兼容 HTTP 入口，见[网关文档](../../connectors/elasticsearch-gateway.md) |
| Rust crate | `lakesoul-text` 的构建、缓存和检索 API；`lakesoul-io` 的 shard builder | 可独立于 LakeSoul IO/metadata 构建和查询 `.split` |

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

`table.write_arrow(batch)`、`table.write_daft(...)` 与 `table.write_ray(...)` 都只提交数据；自动文本维护由统一的 `lakesoul index_maintenance` 进程异步追平。`auto_build_index` / `auto_build_vector_index` 仅为源码兼容保留，已无效果。需要立即构建或重建时调用 `build_text_index()`。

PostgreSQL 端点也可以直接用 SQL 声明文本索引（`CREATE INDEX ... USING gin` 或 `text_index_columns` 属性），见[索引管理](index-management.md)与 [PostgreSQL 索引 DDL](../postgres/index-ddl.md)。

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
- CDC 表例外：Python 与模块级显式构建在 CDC 表上会把 `rebuild=False` 提升为全量重建（`cdc_visibility_complete=true`）；增量 `cdc_delta` 追平只由统一维护进程执行。需要 CDC 增量追平请使用统一维护，或直接 `rebuild=True`。
- 显式 `tokenizer` 只覆盖本次构建，不会改写表属性；后续统一维护若发现 header/analyzer 与表属性不一致，会按表属性重建。修改分词器时请同步更新 `text_index_columns` 并显式重建。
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

模块级函数与 `table.build_text_index()` 都是同步显式入口；CDC 表上同样强制全量重建。SQL 入口（PG `CREATE INDEX`/`REINDEX TABLE`/`lakesoul_rebuild_index`）见[索引管理](index-management.md)。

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

排序模式内部会请求分数并启用精确校验语义：命中 index-only 快路径时，由覆盖证明/mutation 链保证结果，不逐候选回表；回退路径执行真实校验。若未显式设置 `text_search_scores=true`，内部分数列会从输出中移除，因此结果列与 SQL 的 `SELECT` 一致；设置后 `__lakesoul_text_score` 保留。默认情况下（未设置 `text_search_order_by`）scan 仍是低层候选接口：每个 bucket 取 `text_search_top_k` 个候选，不保证全局顺序。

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
| `text_search_scores` | `"true"`/`"false"` | `false` | 在保留列 `__lakesoul_text_score` 返回 BM25 分数。排序/分数模式内部需要分数；请求分数不再必然触发逐候选回表（快路径由证明保证） |
| `text_search_verify` | `"true"`/`"false"` | `true` | 回退/候选路径对当前行做精确校验；排序/分数模式内部启用精确校验语义。快路径以覆盖证明/mutation 链代替回表；关闭校验只影响回退路径，不建议关闭 |
| `text_search_index_only` | `"true"`/`"false"` | 排序模式自动设置 | 允许 native reader 在覆盖证明成立、analyzer 匹配且仅投影主键/分数时走 index-only；一般无需手动指定 |

返回行为：

- 排序模式（`text_search_order_by=true`）：全局按 BM25 排序并截断到 `text_search_limit`；在相同过滤/投影与已追平索引下，结果集合和顺序与同参数的 DataFusion SQL 一致（同分按主键升序）。普通查询跨 bucket 使用查询级 live BM25 统计；多 bucket 合并要求每个 bucket 恰有一个同配置的文本 shard，否则回落 native 默认统计；显式 Tantivy 语法仍按 shard 本地统计。
- 排序模式的 Python 有序 scan 仅当只投影主键（可含 `__lakesoul_text_score`）、每个参与 bucket 恰解析到一个 shard 且该 shard 满足覆盖证明、analyzer 匹配时走 native index-only 快路径；投影 payload 列时回退候选+校验读路径，由 Python 层完成最终 top-k。**带前缀证明与 touched-key 排除的 pending-tail 前缀+尾部混合与宽投影 top-k 物化目前只在 SQL 执行器实现**（ES 网关另有自己的尾部扫描+整体校验路径）；Python 有序 scan 只基于已解析索引 shard 的候选，不扫描未覆盖的数据文件，索引未追平时请等待维护追平，或改用 SQL 有序查询。
- 分区表：按分区扫描时，若投影仅为 PK/分数且该分区 shard 覆盖证明成立，可按分区走 index-only；投影分区/payload 列或覆盖不成立时回退校验。SQL 分区查询走校验路径。
- 低层模式：每个 shard/bucket 独立取 `text_search_top_k` 个候选；最终结果数量上限约为 `top_k × shard 数`，不保证全局顺序。
- 设置 `text_search_scores=true` 或显式投影 `__lakesoul_text_score` 时，会返回保留分数列；否则不会出现（排序模式内部使用的分数也不会暴露）。
- 有序 scan 即使只投影 payload 列，也会在内部读取全部主键列，用于精确校验与同分 tie-break；调用方未请求的主键列会从输出中移除。
- 回退/候选路径会对当前行做精确校验，已更新或已删除行的陈旧索引项不会返回；陈旧候选仍可能占用候选预算。健康 SQL 快路径通过覆盖证明/mutation 链在 top-k 前过滤；Python payload 投影走校验。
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

- 每个 Daft task 负责一个 bucket，调用该 bucket 的文本索引；native reader 会逐个校验候选，每 bucket 候选数按 `max(top_k × 3, 16)` 过取，避免校验剔除陈旧候选后不足。
- Daft 在候选上按 BM25 分数全局排序并截断到 `top_k`。普通查询（非显式 Tantivy 语法）的跨 bucket 排序使用查询级 live BM25 统计（由 Python 层预先计算并随 scan 配置传入；要求每个 bucket 恰有一个同配置文本 shard，单 bucket 或任一 bucket 不满足时回落到 native 默认统计，mutation-backed shard 使用 live 统计、clean 多 split 合并 inclusive、单 clean split 本地即全局）；显式 Tantivy 语法仍按 shard 本地统计。
- 该入口走候选+校验路径，不走 SQL 的 index-only、宽投影或 pending-tail 快路径，因此 over-fetch 仍用于补足校验淘汰的陈旧候选；索引未追平时请先等待维护追平。
- 主键列与被检索的文本列总会返回；未设置 `with_score=True` 时分数列会被移除。
- 空查询、无文本索引、未声明的列、多个列未显式指定 `column` 都会抛出 `ValueError`。

实现上，`text_search` 使用 scan API 的 `text_search_scores=true` 路径并在 Daft 中完成最终排序；读取使用查询级 live 文本统计。需要自定义合并逻辑时可以直接使用 `scan.to_daft()` 搭配 `reader_options`（SQL 风格的全局 top-k 检查见[文本 SQL 参考](sql-reference.md)）。

## 4. SQL API

DataFusion 注册了 `text_match` 和 `text_score` UDF：

```sql
SELECT id, body, text_score(body, 'quick fox') AS score
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 10;
```

完整规则（`LIMIT`、别名排序、没有 `ORDER BY`、多个谓词、无索引列回退、分区、深分页等）见[文本 SQL 参考](sql-reference.md)；索引声明与 DDL 见[索引管理](index-management.md) / [PostgreSQL 索引 DDL](../postgres/index-ddl.md)。要点：

- `text_match` 是精确过滤谓词；有限 `LIMIT` 下，未分区单主键、普通查询、`ORDER BY text_score DESC` 可走索引快路径，每 bucket 候选预算为 `max(10 × (LIMIT + OFFSET), 100)`（无 `OFFSET` 时即 `max(10 × LIMIT, 100)`）。
- `text_score` 可以投影，也可以驱动或别名排序；SQL 将它物理替换为内部分数列，不再因为投影分数而强制逐候选回表。
- 快路径：
  - 窄投影（只投影主键/分数）在覆盖证明成立时直接返回索引 PK/分数；
  - 宽投影（`SELECT id, body` 或投影 `text_score(...)`；输出列可直接映射到数据文件）在全健康（含 mutation-backed）或 clean pending 前缀时用索引排名，再按主键只物化 top-k 行（pending 尾部先精确扫描参与排名）；无法映射时回退；
  - 覆盖证明包括单 split exact-cover、非 CDC 多 split clean chain、或 mutation-backed 覆盖（CDC 增量 `base + cdc_delta` / 非 CDC 重叠 upsert 的 mutation 链，collector 在 top-k 前过滤陈旧项）；CDC 还需当前 change column 的 CDC 证明；
  - 有 pending 活动文件时，未分区单主键普通有序查询走 pending-tail：已覆盖前缀走索引、尾部精确扫描，尾部触及主键（CDC 含墓碑）在 top-k 前排除（上限 10,000）；超过上限或证明不成立时回退精确扫描。
- 普通查询的跨 bucket 分数使用查询级 live BM25 统计；显式 Tantivy 语法仍按 shard 本地统计（已知边界）。
- 以下走精确扫描/校验：带额外残余谓词（在 `LIMIT` **之前**求值）、`ORDER BY` 非 `text_score`、`LIMIT + OFFSET > 10,000`、仅过滤（无 `ORDER BY`）且涉及 pending bucket、SQL 分区查询（物化分区列，走精确校验路径）、无法映射到文件列的宽投影、以及覆盖证明/CDC 证明失效的索引。仅过滤且 bucket 健康时可走候选路径，但不保证顺序。
- 普通查询文本按索引分词器切分为词项后做 OR；嵌入自然语言中的 `-`、`+`、括号、冒号等按普通标点处理。显式语法（引号短语、独立 `AND/OR/NOT/TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~`/`^`）才走 QueryParser；引号短语需要 `with_positions=true`。
- 快路径的 tie 截断顺序不保证与全量精确排序相同；set/tie-aware/recall 与 nDCG 保持一致。优化器统计/查询计划请以 `EXPLAIN` 和 SQL 参考为准。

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
- 执行器层快路径在覆盖证明与配置匹配时跳过回表：无 mutation 的单 split exact-cover 或非 CDC 多 split clean chain；带 mutation 链的覆盖（CDC 增量 `base + cdc_delta` 或非 CDC 重叠 upsert）；CDC 还需 `cdc_visibility_complete` 快照或合法增量证明且记录的 `cdc_change_column` 与当前一致。SQL 的宽投影（含 `text_score` 投影）在全健康或 clean pending 前缀时用索引排 top-k 后只物化 top-k 行（pending 尾部先精确扫描）；宽投影和 pending-tail 是 SQL executor 能力，不在底层 `PreparedTextIndex`/`search_splits` API 内。
- 底层 `PreparedTextIndex`/`search_splits` 原语默认按 split 本地统计合并候选，不做跨 shard 查询级 BM25、pending-tail 或宽投影物化；调用方可通过 `search_with_stats` 系列传入 `CorpusStats`。`lakesoul-io` 的 `search_resolved_shard*` 负责 shard 内默认统计合并：mutation-backed shard 使用 live 统计；clean 多 split 合并 inclusive 统计；单 clean split 与显式 Tantivy 语法保持本地统计。跨 shard 的查询级统计由 SQL/Python/Daft 上层计算传入，ES 网关自行合并。
- Python native 有序 scan 的 index-only 只接受 PK/可选分数列的窄投影；payload 投影回退候选+校验读路径；多 split 打开是并行/并发加载 mutation 链的，单 split 仍内联；没有 pending-tail 或宽投影物化。

### 5.3 构建/查询约定

- 主键在 split 内是 `u64`；返回 `TextHit { id: u64, score: f32 }`。
- `TextSplitEntry` 包含 `split_id`、`filename`、`num_docs`、`file_size`、`format_version`、`data_files`、`cdc_visibility_complete`、`cdc_delta`、`birth_version`、`clean_chain`，以及可选的 `cdc_change_column`。这些字段共同决定 commit 能否走 index-only/CDC/mutation 快路径：非 CDC 多 split 需全部 `clean_chain=true`；CDC 快照用 `cdc_visibility_complete`，CDC 增量用 `cdc_delta`（两者互斥）；`birth_version` 用于 mutation 链可见性判断。
- CDC 构建语义（`lakesoul_io::text::builder::TextShardIndexBuilder`）：无 `with_base` 且设置 `with_cdc_column` 时构建 CDC 可见全量快照（`cdc_visibility_complete=true`，过滤 delete 墓碑，记录 `cdc_change_column`）；同时设置 `with_base` 与 `with_cdc_column` 时构建增量 `cdc_delta` split（读取原始 delta 事件、所有触及主键含墓碑作为 mutation keys、`cdc_delta=true`、`cdc_visibility_complete=false`、`clean_chain=false`），由上层 commit 的 mutation 链隐藏旧版本。CDC 全量/增量在无可索引文档时都可发布覆盖空 split，以保持文件覆盖与证明精确（全量用完整快照；增量用 `cdc_delta` + mutation 链）。显式构建 API/SQL 对 CDC 始终全量重建；只有统一维护会使用增量 `with_base`。
- 非 CDC 重叠 upsert 仍可构建 mutation 链：builder 仅在 base 可证明或已有合法 mutation 链时写侧车；legacy 无侧车链不会凭空取得证明，查询回退校验，`auto` 下重建。
- `TextSplitWriter::finish` 失败或中途丢弃时不会发布 catalog 条目；对象必须先上传成功，再由上层提交 `IndexCatalog`。
- 索引格式、bundle CRC 和旧 `.split` 读取器保持兼容；不依赖 Parquet/Vortex 或某个特定对象存储实现。

## 6. 错误与限制

- 无文本索引属性时，Python `scan`/Daft 会抛出 `ValueError`；SQL 侧的 `text_match` 在没有索引的表上仍可作为精确全表谓词使用。
- 多个文本列时必须显式指定 `text_search_column`/`column`；可用的声明方式包括 Python `text_index`、表属性 `text_index_columns` 与 PG `CREATE INDEX ... USING gin`。
- `text_search_top_k` 是**每个 shard** 的候选数，不是全局返回上限；最终行数受 shard 数、候选预算与覆盖/校验路径影响。
- 跨 shard 排名：普通查询（非显式 Tantivy 语法）的 SQL 以及多 bucket 的 Python 有序/分数查询、Daft 普通查询使用查询级 live BM25 统计（单 bucket 回落 native 默认：mutation-backed 使用 live，clean 多 split 合并 inclusive，单 clean split 本地即全局）；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计（clean 多 split 合并 inclusive、单 clean split 本地即全局）。Python/Daft 合并查询级统计要求每个 bucket 恰有一个同配置文本 shard，否则回落 native 默认统计。显式 Tantivy 语法/查询期 analyzer 覆盖、底层 `PreparedTextIndex`/`search_splits` 原语与低层候选接口仍使用 shard 本地统计，此时为近似排名。需要严格全语料排名且使用显式语法时，请改用普通查询或聚合候选分数。
- 没有专用快路径的情形：无 `text_match` 的 `text_score` 查询、`ORDER BY` 非 `text_score`、带额外残余谓词（在 `LIMIT` 前求值）、仅过滤且 pending bucket、`LIMIT + OFFSET > 10,000`、SQL 分区查询、Python payload 投影；这些走精确扫描/校验，见[文本 SQL 参考](sql-reference.md)。
- Python 有序 scan 的 index-only 仅限 PK/分数窄投影与覆盖证明；payload 投影回退校验；带前缀证明与 touched-key 排除的 pending-tail 混合与宽投影 top-k 物化目前只在 SQL executor 实现（ES 网关另有尾部扫描+整体校验路径）。Python 有序 scan 不扫描未覆盖的活动文件，索引未追平时请等待维护追平或改用 SQL。Daft 同样是候选+校验路径，不走 pending-tail/宽投影快路径。
- 快路径 tie 截断顺序不保证与全量精确排序相同；set/tie-aware/recall 与 nDCG 保持一致。
- 冷启动（未缓存 split/首次打开）无快路径收益；`SplitCache` 无硬上限/淘汰，需监控磁盘；`LAKESOUL_CACHE=0` 会关闭进程内 prepared reader 缓存。
- `with_positions=false` 时短语查询不可用；`stored=false` 时索引不返回原文。
- 生产 SQL 的延迟取决于查询形状：健康快路径可跳过逐候选回表、只物化 top-k；回退/legacy/filter-only pending 仍需 merge-on-read、精确校验与多 bucket 合并。绝对延迟应与[性能基准](benchmarks.md)中的历史 T8 与 T9 复测区分口径。
- 并行维护/GC 的内部诊断变量 `LAKESOUL_TEXT_MAINT_JOBS`、`LAKESOUL_TEXT_MAINT_TRACE` 不属于稳定 API；默认并行度由 shard 数自动决定（≤4→2，>4→3）。T9 的五数据集复测验证了普通查询的追平/compaction 一致性与端到端延迟量级，但并发/混合负载、真实云 S3 与跨机网络仍未验证。

## 下一步

- [快速开始](quickstart.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [文本 SQL 参考](sql-reference.md)
- [索引管理](index-management.md)
- [性能基准](benchmarks.md)
