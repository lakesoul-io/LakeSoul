---
sidebar_position: 5
sidebar_label: 配置
---

# 全文检索配置

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本文列出全文检索的**构建参数**（`text_index_columns` 表属性）、**维护模式**、**查询选项**和**运行时环境变量**。接口语义见 [API 参考](api.md)，内部结构见[架构与缓存](architecture.md)，快速上手见[快速开始](quickstart.md)。

## 1. 文本索引构建参数

在 `create_table(text_index=[...])` 或 `text_index_columns` 属性中声明。每个条目是一个 JSON 对象：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `column` | 必填 | 文本列名；必须是 `Utf8`、`LargeUtf8` 或 `Utf8View` |
| `tokenizer` | `jieba` | `jieba`、`default`、`en_stem`、`whitespace` 或 `raw` |
| `with_positions` | `true` | 记录词位置，支持短语查询；关闭可减小索引，但短语查询不可用 |
| `stored` | `false` | 在索引中保存原文；检索本身不需要，除非需要从索引直接取原文 |
| `rebuild_mode` | `auto` | `auto`：delta 超过阈值时从活跃文件重建 shard；`none`：只追加 delta。CDC 表无论此设置如何，都会从活跃文件重建被写到的 `(partition, bucket)` shard |
| `max_delta_ratio` | `1.0` | 文本 compaction 阈值：`delta_docs / base_docs > max_delta_ratio` 时重建；必须大于 0 |
| `shard_max_delta_ratio` | `0.1` | 通用索引字段；**文本自动构建当前只使用 `max_delta_ratio`**，该字段不参与文本触发 |
| `gc_enabled` | `true` | 写路径提交成功后是否触发尽力而为的旧 split GC |
| `gc_grace_seconds` | `3600` | 被取代的对象在删除前保留的宽限期，同时受读 lease 保护 |
| `gc_keep_generations` | `1` | 保留的 generation 数（包含当前 generation） |

> 文本构建的 `rebuild_mode=auto` 决策发生在**本次增量构建之前**，依据是已提交 catalog 中当前 generation 的 `base = 第一个 split 文档数`、`delta = 总 split 文档数 - base`。因此纯追加也会累积 delta，达到阈值后的下一次写入会触发整 shard 重建。`rebuild_mode=none` 适合只追加、且愿意手动 compaction 的表。

> **CDC 文本索引**只由 canonical 表属性 `lakesoul_cdc_change_column` 启用，旧的 `cdc_change_column` 读取别名对文本不生效。构建出的 split 会把该列记录为 CDC 证明的一部分，因此修改该属性（或切换 CDC 开关）会使旧证明失效：查询回退精确校验，维护会用新列重建 shard。修改 change column 后建议执行一次显式重建。

### 1.1 分词器选择

| 分词器 | 行为 | 适用场景 |
|---|---|---|
| `default` | Tantivy 默认的词边界切分，词项小写化 | 英文、拉丁文本（没有词干化） |
| `en_stem` | `default` 加英文词干化 | 英文检索，通常能提升召回/质量 |
| `jieba` | 中文分词 + 丢弃纯标点/空白 token + 小写化；位置按词序重排 | 中文或中英混合文本（默认） |
| `whitespace` | 按空白切分 | 预分词文本、标识符 |
| `raw` | 整个值作为一个词项 | 精确值匹配/枚举 |

分词器在建表时固定；修改分词器需要重建索引（`rebuild=True`）。查询期不支持切换分词器；查询串按索引时的分词器分析。`jieba` 会保留中英文混合文本的大小写不敏感匹配。

### 1.2 构建示例

```python
text_index=[
    {
        "column": "body",
        "tokenizer": "en_stem",
        "with_positions": False,
        "stored": False,
        "rebuild_mode": "auto",
        "max_delta_ratio": 1.0,
    }
]
```

等价地，可以直接设置表属性（例如 PostgreSQL DDL 或 `properties=`）：

```sql
ALTER TABLE documents SET (
    text_index_columns = '[{"column":"body","tokenizer":"en_stem"}]'
);
```

多列索引会为每个列维护独立的 split 集合；查询时通过 `text_search_column`/`column` 指定列，或在只有一列时自动推断。

## 2. 表级选项

| 选项 | 默认值 | 说明 |
|---|---|---|
| `primary_keys` | 必填（有文本索引时） | 必须是单个 `Int64` 或 `UInt64` 列；索引返回该主键并用于回表/精确校验 |
| `hash_bucket_num` | SDK 有主键时默认 `4`；底层缺省 `1` | 表级 hash bucket 数，决定索引 shard 数和查询 fan-out |
| `text_index_columns` | 空 | 文本索引声明 JSON；`text_index=` 是 Python SDK 的简写 |
| `index_maintenance` | `inline`（文本） | `inline`：写提交后维护；`deferred`：交给统一后台维护进程；`off`：关闭自动维护 |

关于 `hash_bucket_num`：

- 更多 bucket 能并行构建、并行查询，但每个 bucket 独立取候选并合并，查询延迟随 shard 数增长；索引空间和 BM25 统计也按 bucket 分开。
- 除非写入并行度需要，建议从 1–4 个 bucket 起步；建表时显式指定便于控制。（参考[性能基准](benchmarks.md) T5。）
- 改变 bucket 数会影响已有数据的 shard 归属；调整后需要重新构建索引，生产变更前应评估迁移成本。

`index_maintenance` 的模式：

- **`inline`（默认）**：在数据提交后由调用者/写路径直接构建和提交索引。Python `write_arrow`/`write_daft` 默认走这条路径；失败可能返回错误，但数据提交已完成。
- **`deferred`**：在 DataFusion/SQL 写路径中，数据写入只提交数据文件，索引由后台维护进程补齐；适合希望把索引构建移出写路径的部署。需要部署统一的 `lakesoul index_maintenance` 进程（或触发相应维护入口），否则索引不会自动追上。Python `write_arrow`/`write_daft` 默认仍会在写后维护文本索引，可用 `auto_build_index=False`（`write_daft` 为 `auto_build_vector_index=False`）跳过，交由后台补齐。
- **`off`**：不自动维护索引；使用 `build_text_index()`/显式构建 API 手动维护。
- Python `write_arrow` 可以用 `auto_build_index=False` 跳过单次写入的自动维护；`write_ray` 不会自动构建索引。

## 3. 构建 API 参数

```python
table.build_text_index(
    column="body",              # 省略时使用表属性；多列时必须指定
    tokenizer="en_stem",        # 可选覆盖
    with_positions=True,
    stored=False,
    partition_desc="range=2024-01-01",  # 只构建一个分区
    rebuild=False,              # True：从全部活跃文件重建
)
```

- `table.build_text_index()` 使用表属性中的索引配置和表对象存储配置。
- 模块级 `build_table_text_index` / `build_partition_text_index` 显式传入 `store_config`；省略时默认本地存储，对象存储表请显式传入对象存储凭证。
- `rebuild=True` 会新建 generation 并从活跃数据文件重建；`rebuild=False` 只对未覆盖的新文件追加 delta split。
- `partition_desc` 与 `partitions=`（映射写法，如 `{"range": "2024-01-01"}`）互斥。

## 4. 查询选项

### 4.1 Scan API（`reader_options`）

| 键 | 默认值 | 说明 |
|---|---|---|
| `text_search_query` | 必填 | 查询字符串 |
| `text_search_column` | 自动推断 | 只能索引一个文本列时自动填充；多列必须显式设置 |
| `text_search_order_by` | `false` | 为 `true` 时按 BM25 分数降序、同分按主键升序做全局排序；需要同时设置 `text_search_limit` |
| `text_search_limit` | - | 全局返回行数，语义同 SQL `LIMIT k`；排序模式自动使用 `max(10 × k, 100)` 的每 bucket 候选预算 |
| `text_search_top_k` | `10` | 低层候选模式：每个 shard/bucket 的候选数量，不是全局返回上限；排序模式会被 SQL 等价预算覆盖 |
| `text_search_scores` | `false` | 暴露 `__lakesoul_text_score`（BM25 分数）；请求分数通常启用精确校验，精确覆盖快路径可直接返回索引分数；排序模式内部总是请求分数 |
| `text_search_verify` | `true` | 对当前行执行精确校验；请求分数或排序时始终启用 |

与 DataFusion SQL 一致的排序扫描示例：

```python
rows = (
    table.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_order_by": "true",
            "text_search_limit": "100",
        }
    )
    .to_arrow_table()
)
```

低层候选扫描示例（不排序，适合自己合并）：

```python
rows = (
    table.scan()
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

### 4.2 Daft

`lakesoul.daft.text_search` 的 `top_k` 是全局返回行数；内部每个 bucket 的候选数为 `max(top_k × 3, 16)`，并在 Daft 中按 BM25 分数排序。`with_score=True` 保留 `__lakesoul_text_score`，`extra_columns` 指定额外返回列。详见 [API 参考](api.md)。

### 4.3 SQL

- `text_score`/`text_match` 的查询语法和限制见[文本 SQL 参考](sql-reference.md)。
- 索引 top-k 路径需要有限 `LIMIT`；SQL 下推时每个 bucket 的候选预算为 `max(10 × LIMIT, 100)`，上层 `text_match` 谓词（或 I/O 精确校验）过滤陈旧候选。精确覆盖的 PK/score 有序查询（单个 split 覆盖全部活动文件、配置一致、无待应用 mutation、无额外过滤；CDC 表需 CDC 可见全量重建且记录的 change column 与表属性一致）会走 index-only 快路径；其他查询回退精确校验。SQL 中投影 `text_score(...)` 会把文本列带进 scan 投影，因此 SQL 分数查询仍走精确校验；Python 有序 scan 投影主键 + `__lakesoul_text_score` 时走快路径。CDC 写入会从完整活动文件重建被写到的 shard；全删除重建会发布覆盖空 split，快路径返回空结果。分区表会物化分区列并尊重 SQL 投影，但分区表的 SQL 文本查询目前走精确校验路径（Python 有序 scan 仍可按分区使用精确覆盖快路径）。
- `ORDER BY text_score(...) DESC` 决定相关性排序；`text_score` 可以投影，也可以用别名排序。

## 5. 运行时环境变量

| 变量 | 默认值 | 作用 |
|---|---|---|
| `LAKESOUL_TEXT_SPLIT_CACHE_DIR` | 系统临时目录下的 `lakesoul_text_split_cache` | `SplitCache` 本地物化目录；存放下载并校验后的 `.split` 文件。需保证可写、容量足够 |
| `LAKESOUL_TEXT_PROFILE` | 未设置 | 设置该环境变量后，在构建完成时向 stderr 输出 `docs/commit/merge/upload` 阶段耗时，用于定位构建瓶颈 |
| `LAKESOUL_CACHE` | 未设置 | 显式设为 `0`/`false`/`off` 会关闭进程内 index cache（文本查询需要重新加载 split）以及统一下游磁盘缓存；未设置时进程内 shard cache 启用，容量来自统一自适应 index cache 预算（约按机器内存 40% 计算、clamp 到 1–32 GiB，其中 index cache 约占 90%） |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | 非零 GC 宽限期下，写路径每 N 次执行一次旧 split GC；宽限期为 0 时每次执行 |

注意事项：

- `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 与向量缓存使用的 `LAKESOUL_CACHE_PATH` 是**不同的目录**；文本 split 的本地物化不占用统一 SSD 索引缓存预算。
- `LAKESOUL_CACHE=0` 会禁用内存中的 prepared split 缓存，但本地 `SplitCache` 目录本身仍由 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 管理。若要在不关闭缓存的情况下释放磁盘空间，可直接清理该目录（不要删除正在被进程打开的目录；新查询会按需重新物化）。
- 只读查询可以通过 `LAKESOUL_VECTOR_SEARCH_PROFILE` 观察通用 index cache 命中/未命中日志；文本构建阶段诊断使用 `LAKESOUL_TEXT_PROFILE`。
- 进程重启后，内存中的 `PreparedTextIndex`/searcher 会丢失；若 `SplitCache` 目录仍保留，则只重新 open，不需重新下载。

## 6. 调参建议

| 目标 | 建议 |
|---|---|
| 中文检索 | 使用 `jieba`；除非明确需要词干化，不要用 `en_stem` 处理中文 |
| 英文检索 | 默认 `default`；需要召回时评估 `en_stem`（构建稍慢，索引略大） |
| 减少索引体积/构建时间 | 不需要短语查询时设 `with_positions=false`；不需要原文时保持 `stored=false` |
| 控制查询 fan-out | 减少 `hash_bucket_num`；一个 bucket 时全局合并最便宜 |
| 控制旧版本积累 | `rebuild_mode=auto`、`max_delta_ratio` 按更新比例调整；大量更新后执行 `build_text_index(rebuild=True)` |
| 避免候选预算被陈旧项占用 | 更新/删除比例高时缩短 `max_delta_ratio`（更频繁 compaction）或在维护窗口重建 |
| 写入延迟敏感 | 评估 `index_maintenance=deferred` 并使用统一维护进程；或写入后手动 `build_text_index()` |
| 构建内存 | 避免依赖完整索引内存打包；批量写入时控制单次写入规模，观察 `LAKESOUL_TEXT_PROFILE` 的 merge/upload 阶段 |

## 7. 常见问题

| 现象 | 原因 | 处理 |
|---|---|---|
| 建表失败：缺少主键/主键类型错误 | 文本索引需要单个 `Int64` 或 `UInt64` 主键 | 设置 `primary_keys`，并确保主键列类型符合要求 |
| `text search requires a text_index_columns property` | 表未声明文本索引 | 建表时传 `text_index=[...]` 或设置 `text_index_columns` 表属性 |
| 多列时查询报错 | 未指定检索列 | 设置 `text_search_column` / `column` |
| 短语查询没有命中 | 构建时 `with_positions=false` | 使用 `with_positions=true` 重新构建 |
| 修改分词器后查询不符合预期 | 查询按索引时分词器分析 | 使用新 `tokenizer` 执行 `build_text_index(rebuild=True)` |
| 更新后仍返回旧内容 | 索引候选包含旧版本 | 确认走了精确校验路径；检查 `text_search_verify`、SQL 谓词和 cache/commit 刷新 |
| 首次查询慢 | split 尚未物化或 reader 未准备 | 预热查询；确认 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 可写且位于合适的磁盘 |
| 每次查询都慢 | 进程内 cache 被关闭或每次 commit 改变 | 检查是否设置 `LAKESOUL_CACHE=0`、是否频繁写入导致新 commit/重新加载 |
| 磁盘占用高 | 本地 SplitCache 累积或旧 generation 未到 GC 宽限期 | 检查 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 和 GC 配置；按维护流程清理 |
| 写入返回索引错误但数据已提交 | 索引维护发生在数据提交之后；CDC 维护会在尝试其余 partition/配置后聚合报错 | 重试 `build_text_index()`/`rebuild=True`，或切换到 `deferred` 后台维护 |
| CDC 删除后仍能命中旧结果，或快路径未生效 | 表使用旧 `cdc_change_column`，或索引由其他 CDC change column 构建 | 使用 `lakesoul_cdc_change_column`；修改后执行 `build_text_index(rebuild=True)` |

## 下一步

- [快速开始](quickstart.md)
- [API 参考](api.md)
- [架构与缓存](architecture.md)
- [文本 SQL 参考](sql-reference.md)
- [索引管理](index-management.md)
- [性能基准](benchmarks.md)
