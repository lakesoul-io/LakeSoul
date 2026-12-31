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
| `rebuild_mode` | `auto` | `auto`：达到阈值时从活跃文件重建 shard；`none`：关闭自动 compaction，只追加 delta/`cdc_delta`（必要的修复性重建仍会执行） |
| `max_delta_ratio` | `1.0` | 文本 compaction 阈值，必须大于 0：无 mutation 时 `(total_docs - base_docs) / base_docs > max_delta_ratio`（`base_docs > 0` 才触发），带 mutation 链时陈旧主键数 / live 文档数 `>= max_delta_ratio`（`live_docs > 0`）触发重建 |
| `shard_max_delta_ratio` | `0.1` | 通用索引字段；**文本自动构建当前只使用 `max_delta_ratio`**，该字段不参与文本触发 |
| `gc_enabled` | `true` | 是否按 `LAKESOUL_INDEX_GC_EVERY` 摊销执行构建后的 shard GC；表级 sweep 也会跳过 `gc_enabled=false` 的列 |
| `gc_grace_seconds` | `3600` | 被取代的对象在删除前保留的宽限期，同时受读 lease 保护 |
| `gc_keep_generations` | `1` | 保留的 generation 数（包含当前 generation） |

> 文本构建的 `rebuild_mode=auto` 决策发生在**本次增量构建之前**。无 mutation 时依据当前 generation 的 `base = 第一个 split 文档数`、`delta = 当前 commit 全部 split 文档数 - base`；纯追加也会累积 delta，达到阈值后的下一次维护构建会触发整 shard 重建。带 mutation 链时（CDC 增量或非 CDC 重叠 upsert），还会按链中陈旧 distinct 主键数与当前 commit 全部 split 文档数之和（`live_docs`）比较，`live_docs > 0` 且陈旧主键数 / `live_docs` `>= max_delta_ratio` 时重建；这覆盖了删除或空文本等不产生 delta 文档的更新。`rebuild_mode=none` 只关闭自动 compaction，不阻止 analyzer/header 变化、不完整或畸形 build-group、损坏或缺失 mutation 链以及 CDC 证明失效触发的修复性重建。

> **CDC 文本索引**只由 canonical 表属性 `lakesoul_cdc_change_column` 启用，旧的 `cdc_change_column` 读取别名对文本不生效。统一维护在 CDC 表上追加 `cdc_delta` split（`cdc_visibility_complete=false`）并通过 commit 的 mutation 链隐藏旧版本；显式构建（`build_text_index()`、PG `REINDEX TABLE`/`lakesoul_rebuild_index`、非 deferred 的 `CREATE INDEX`）在 CDC 表上仍强制全量重建，生成 `cdc_visibility_complete=true` 的快照。构建出的 split 会把 change column 记录为 CDC 证明的一部分，因此修改该属性（或切换 CDC 开关）会使旧证明失效：查询回退精确校验，维护会用新列重建 shard。修改 change column 后建议执行一次显式重建。

### 1.1 分词器选择

| 分词器 | 行为 | 适用场景 |
|---|---|---|
| `default` | Tantivy 默认的词边界切分，词项小写化 | 英文、拉丁文本（没有词干化） |
| `en_stem` | `default` 加英文词干化 | 英文检索，通常能提升召回/质量 |
| `jieba` | 中文分词 + 丢弃纯标点/空白 token + 小写化；位置按词序重排 | 中文或中英混合文本（默认） |
| `whitespace` | 按空白切分 | 预分词文本、标识符 |
| `raw` | 整个值作为一个词项 | 精确值匹配/枚举 |

分词器在建表时固定；修改分词器需要重建索引（`build_text_index(rebuild=True)` 或 SQL 显式重建）。SQL/Scan 查询选项不暴露分词器切换，查询串默认按索引时的分词器分析；Rust API 的 `analyzer` 参数与显式校验的 `_with` 变体支持普通查询的查询期 analyzer 覆盖（不改变索引分词器），显式 Tantivy 语法查询仍使用字段的索引时分词器。`jieba` 会保留中英文混合文本的大小写不敏感匹配。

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
| `hash_bucket_num` | Python SDK 有主键时、PG 建表与 ES 网关均为 `4`；仅底层元数据缺省时按 `1` 处理 | 表级 hash bucket 数，决定索引 shard 数和查询 fan-out |
| `text_index_columns` | 空 | 文本索引声明 JSON；`text_index=` 是 Python SDK 的简写 |
| `index_maintenance` | 未设置（等价于 `deferred`） | `deferred`：交给统一维护进程（默认）；`off`：关闭自动维护 |

关于 `hash_bucket_num`：

- 更多 bucket 能并行构建（2026-12 下旬起同一列各 shard 默认并行维护）与并行查询，但每个 bucket 独立取候选再合并，查询延迟随 shard 数增长；索引空间按 bucket 存储。
- BM25 统计量按 shard 存储。普通查询（非显式 Tantivy 语法）在需要分数时使用 live 统计：SQL 以及多 bucket 的 Python 有序/分数查询与 Daft 普通查询由上层合并查询级 live 统计（Python/Daft 要求每个 bucket 恰有一个文本 shard，否则回落 native 默认统计）；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计。同一 shard 内多 split 在读取时合成；在 mutation-backed 或排除主键的 shard 上，普通查询与显式 term/phrase/boolean/boost 节点使用 shard 级 live/排除感知统计（`PhrasePrefixQuery` 仍使用 shard 级 inclusive searcher 语料，命中仍过滤）；显式语法跨多个 hash bucket 时按设计保留 shard 本地统计（无跨 bucket 全局统计）；底层 `PreparedTextIndex`/`search_splits` 原语仍可按 split 本地统计调用（见 [架构与缓存](architecture.md) §7）。
- 除非写入并行度需要，建议从 1–4 个 bucket 起步；建表时显式指定便于控制。（参考[性能基准](benchmarks.md) T5。）
- 改变 bucket 数会影响已有数据的 shard 归属；调整后需要重新构建索引，生产变更前应评估迁移成本。

`index_maintenance` 的模式：

- **`deferred`（默认，未设置与它等价）**：写入只提交数据文件，文本和向量索引由统一的 `lakesoul index_maintenance` 进程自动追平。所有写入路径均为 deferred：DataFusion/PG SQL、Python `write_arrow`/`write_daft`/`write_ray`、Daft 以及 ES 网关。自动追平依赖运行的维护进程；shard 尚未追平时，满足条件的 SQL 有序普通查询可用 pending-tail 混合路径，其他查询回退到数据行/精确校验路径（Python 有序 scan 不会扫描未覆盖文件，需等追平或改用 SQL）。
- **`off`**：不自动维护索引（统一维护与表级 GC sweep 都会跳过该表）；使用显式构建 API 手动维护。显式 `CREATE INDEX` 在 `off` 表上仍会同步构建已有数据。
- 自动维护把“未设置”与 `deferred` 等价，只有 `off` 关闭。不要仅用 `index_maintenance=deferred` 推断表一定缺少自动维护；应同时确认有维护进程在运行（PG 端点/ES 网关的 `local` 执行器，或外部部署的 `lakesoul index_maintenance`）。

**统一维护入口**：

- `lakesoul index_maintenance` 是文本、向量与文本/向量 GC 的唯一自动维护入口。长驻模式持续消费；`--once` 执行一轮有限认领后退出；`--table-id` 限定表；`--stats` 打印向量维护状态；`--object-store-options <FILE>` 指定对象存储配置。
- 安装了 `public.text_maintenance_queue`（4.1 元数据迁移 `V4000001`）时，文本补建按 `(table, column)` 目标从持久化队列认领，带租约与退避；未安装该表时回退到旧的 deferred 扫描与 `maintenance.lease`。
- **PG 端点**：`pg_endpoint --index-maintenance-executor local|external|off`（默认 `local`，监督一个 `lakesoul index_maintenance` 子进程；环境变量 `LAKESOUL_PG_INDEX_MAINTENANCE_EXECUTOR` 可覆盖）。
- **ES 兼容网关**：配置 `index_maintenance_executor = "local" | "external" | "off"`（默认 `local`）。`local` 由网关监督一个 `lakesoul index_maintenance` 子进程；`external` 由运维自行部署；`off` 关闭自动追平。`index_maintenance_bin`（或环境变量 `LAKESOUL_INDEX_MAINTENANCE_BIN`）定位 `lakesoul` 可执行文件，解析顺序为：`index_maintenance_bin` → `LAKESOUL_INDEX_MAINTENANCE_BIN` → 网关可执行文件同级或上级目录中的 `lakesoul` → `PATH`。`LAKESOUL_ES_INDEX_MAINTENANCE_EXECUTOR` 可覆盖配置的 executor（非法值告警并回退配置值）。子进程继承网关的 `LAKESOUL_PG_*` 元数据环境；`[lakesoul]` 的 warehouse/endpoint/S3 配置以 `LAKESOUL_WAREHOUSE` / `AWS_*` 转发（`AWS_S3_VIRTUAL_HOST_STYLE` 固定在转发值），其他对象存储环境变量继承。网关自身写路径仍从网关进程的 `AWS_*` 环境解析对象存储。退出时子进程先收到 SIGTERM，等待 5 秒后强杀；Linux 上设置父进程死亡信号；监督器退避从 1 秒指数增长到 60 秒，稳定运行 ≥60 秒后重置。旧 `index_build` 接受 `deferred`，并将 `inline` 作为 `deferred` 的别名（二者均为 deferred-only）；旧 `index_build_interval_secs` 为兼容保留但已忽略。
- 显式构建（`build_text_index()`、PG `CREATE INDEX`（非 deferred 表）、`REINDEX TABLE`、`lakesoul_rebuild_index`）是同步运维入口，不属于 upsert/compaction 写路径。只有显式 `index_maintenance='deferred'` 时，PG `CREATE INDEX` 才只声明不构建；默认未设置或 `off` 时会同步构建已有数据。SQL 入口详见 [PostgreSQL 索引 DDL](../postgres/index-ddl.md#后台索引维护) 与[索引管理](index-management.md)。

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
- **CDC 表例外**：Python 与模块级显式构建在 CDC 表上会把 `rebuild=False` 提升为全量重建（`cdc_visibility_complete=true`）；增量 `cdc_delta` 追平只由统一维护进程执行。需要 CDC 增量追平请使用统一维护，或直接 `rebuild=True`。
- 显式 `tokenizer` 只覆盖本次构建，不会改写表属性；后续统一维护若发现 header/analyzer 与表属性不一致，会按表属性重建。修改分词器时请同步更新 `text_index_columns` 并显式重建。
- `partition_desc` 与 `partitions=`（映射写法，如 `{"range": "2024-01-01"}`）互斥。

## 4. 查询选项

### 4.1 Scan API（`reader_options`）

| 键 | 默认值 | 说明 |
|---|---|---|
| `text_search_query` | 必填 | 查询字符串 |
| `text_search_column` | 自动推断 | 只声明一个文本列时自动填充；多列必须显式设置 |
| `text_search_order_by` | `false` | 为 `true` 时按 BM25 分数降序、同分按主键升序做全局排序；需要同时设置 `text_search_limit` |
| `text_search_limit` | - | 全局返回行数，语义同 SQL `LIMIT k`；排序模式自动使用 `max(10 × k, 100)` 的每 bucket 候选预算 |
| `text_search_top_k` | `10` | 低层候选模式：每个 shard/bucket 的候选数量，不是全局返回上限；排序模式会被 SQL 等价预算覆盖 |
| `text_search_scores` | `false` | 暴露 `__lakesoul_text_score`（BM25 分数）。排序/分数模式内部需要分数，但请求分数不再必然触发逐候选回表：快路径由覆盖证明/mutation 链保证；回退路径仍会精确校验 |
| `text_search_verify` | `true` | 回退/候选路径对当前行执行精确校验；排序/分数模式内部始终启用精确校验语义。快路径以覆盖证明/mutation 链代替回表；关闭校验只影响回退路径，不建议关闭 |
| `text_search_index_only` | 排序模式自动设置 | 允许 native reader 在覆盖证明成立、analyzer 匹配且仅投影主键/分数时走 index-only；一般无需手动指定 |

排序模式（`text_search_order_by=true`）的行为：

- Python 有序 scan 仅在只投影主键（可含 `__lakesoul_text_score`）、每个参与 bucket 恰解析到一个 shard 且该 shard 满足覆盖证明、analyzer 匹配时，走 native index-only 快路径；投影 payload 列时回退候选+校验读路径，由 Python 层完成最终 top-k。
- **带前缀证明与 touched-key 排除的 pending-tail 前缀+尾部混合与宽投影 top-k 物化只在 SQL 执行器实现**（ES 网关另有尾部扫描+整体校验路径）。Python 有序 scan 只基于已解析索引 shard 的候选，不扫描未覆盖的数据文件；索引尚未追平（存在未覆盖活动文件）时，请等待维护追平后查询，或改用 SQL 有序查询。
- 普通查询在需要分数时使用查询级 live BM25 统计（多 bucket 由 Python 层合并，要求每个参与 bucket 恰有一个同配置文本 shard，否则回落 native 默认；单 bucket 时 native 默认路径在 mutation-backed shard 上使用 live 统计、mutation-free shard 使用合成后的 shard 级统计）；显式语法在 shard 内使用 shard 级统计，在 mutation-backed/排除 shard 上 term/phrase/boolean/boost 节点也使用 live/排除感知统计（`PhrasePrefixQuery` 例外），跨 bucket 保留 shard 本地统计（无跨 bucket 全局统计）。
- 分区表按分区扫描时，若投影仅为主键/分数且该分区 shard 覆盖证明成立，可按分区走 index-only；投影分区/payload 列或覆盖不成立时回退校验。SQL 分区查询走精确校验路径。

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

`lakesoul.daft.text_search` 的 `top_k` 是全局返回行数；每个 bucket 取 `max(top_k × 3, 16)` 个候选，native reader 逐个校验后在 Daft 中按 BM25 分数全局排序并截断。普通查询（非显式 Tantivy 语法）的跨 bucket 排序使用查询级 live BM25 统计（由 Python 层预先计算并随 scan 配置传入）；显式语法在 shard 内使用 shard 级统计，在 mutation-backed/排除 shard 上 provider-aware 显式节点使用 live/排除感知统计（`PhrasePrefixQuery` 例外），跨 bucket 保留 shard 本地统计。该入口走候选+校验路径，不走 SQL 的 index-only、宽投影或 pending-tail 快路径，因此 over-fetch 仍用于补足校验淘汰的陈旧候选。`with_score=True` 保留 `__lakesoul_text_score`，`extra_columns` 指定额外返回列；主键列与被检索文本列总会返回。空查询、无文本索引、未声明列、多列未显式指定 `column` 都会抛出 `ValueError`。详见 [API 参考](api.md)。

### 4.3 SQL

- `text_score`/`text_match` 的查询语法和限制见[文本 SQL 参考](sql-reference.md)。
- 索引 top-k 路径需要有限 `LIMIT`；每个 bucket 的候选预算为 `max(10 × (LIMIT + OFFSET), 100)`（无 `OFFSET` 时即 `max(10 × LIMIT, 100)`）。回退/候选路径由上层 `text_match` 谓词或 I/O 精确校验过滤陈旧候选；健康快路径由覆盖证明/mutation 链在 top-k 前过滤。带 `OFFSET` 时，下推的 top-k 预算为 `LIMIT + OFFSET`，外层 `Limit` 再丢弃前 `OFFSET` 行。
- 未分区、单主键、普通查询且 `ORDER BY text_score(...) DESC` 时，证明成立可走以下 index-backed 路径：
  - 窄投影（主键/分数）index-only；
  - 宽投影（含 `SELECT id, body`、投影 `text_score(...)`，输出列可直接映射到数据文件）先按索引排 top-k，再只物化 top-k 行；
  - mutation-backed 覆盖（CDC 增量 `base + cdc_delta` 或非 CDC 重叠 upsert 链）在 collector 取 top-k 前按 mutation 链过滤陈旧项；
  - 存在未覆盖活动文件时走 pending-tail 前缀+尾部混合：已覆盖前缀走索引，尾部活动文件精确扫描，尾部触及的主键（CDC 含墓碑）在 top-k 前从索引前缀排除，上限 10,000；超过上限或重叠/覆盖无法证明时整查询回退精确扫描。
- 回退场景：legacy 重叠多 split 且无 mutation 链、CDC 证明过期/change column 不匹配、快照与活动文件不一致、SQL 分区查询、仅过滤且 pending bucket、残余谓词、`ORDER BY` 非 `text_score`、`LIMIT+OFFSET > 10,000`、宽投影无法映射到文件列。回退时读取当前行并精确校验，**残余谓词在 `LIMIT` 前求值**，不会先截断再过滤。
- `text_score(...)` 投影会由物理规则替换为扫描的内部分数列，不再因为投影分数而触发逐候选回表；`ORDER BY text_score(...) DESC` 决定相关性排序，`text_score` 可以投影，也可以用别名排序。
- 普通查询跨 shard 使用查询级 live BM25 统计（SQL 执行器在查询开始时合并参与 shard 的 live 统计并传入）；显式语法在 shard 内使用 shard 级统计，在 mutation-backed/排除 shard 上 term/phrase/boolean/boost 节点也使用 live/排除感知统计（`PhrasePrefixQuery` 例外），跨 bucket 保留 shard 本地统计。单个 shard 内多 split 在读取时合成，因此不再有 per-split 排名漂移；跨 bucket 显式语法仍按设计使用 shard-local 统计。CDC 增量追平在未触发 compaction 或证明失效时追加 `cdc_delta` split 与 mutation 链，而非每次全量重建；追平后的普通查询与 compaction 后使用同一套 live 统计（见[架构与缓存](architecture.md) §8.2）。

## 5. 运行时环境变量

| 变量 | 默认值 | 作用 |
|---|---|---|
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | 统一磁盘缓存根目录。文本 split 缓存位于 `<root>/index-cache/text/`，与 vector `segments`、PK locator `pk` 共用同一个 `index-cache`；需要可写、容量足够，生产建议使用绝对路径 |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB` | 共享 index/derived 磁盘缓存预算（vector segments + PK locator + text splits 共用同一个字节 LRU）；`0` 禁用 L2 |
| `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` | `64MiB` | 有序非 CDC 文本构建中单个不可变 split 的目标 bundle 大小；支持字节或 `KiB`/`MiB`/`GiB`；`0` 关闭轮转。CDC 构建与无序 fallback 构建始终单 split |
| `LAKESOUL_TEXT_PROFILE` | 未设置 | 设置该环境变量后，每个 split 完成时向 stderr 输出 `docs` 数、`commit_s`/`merge_s`/`upload_s` 阶段耗时与 `force_single_segment` 标志，用于定位构建瓶颈 |
| `LAKESOUL_CACHE` | 未设置 | 显式设为 `0`/`false`/`off` 会同时关闭进程内 L1 index cache 和所有磁盘缓存层（text 查询每次重新加载 split）；未设置时 L1 启用，L2 由 `LAKESOUL_INDEX_SSD_BYTES` 控制。L1 容量来自统一自适应预算（约按机器/cgroup 内存 40% 计算、clamp 到 1–32 GiB，其中 cluster/已加载索引 shard 池约占 90%），可由既有专家变量 `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` 覆盖（与 vector 共用） |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | 非零 GC 宽限期下，shard 构建提交后每 N 次执行一次该 shard 的旧 split GC（宽限期为 0 时每次执行）。该变量不控制统一维护的表级 GC sweep（长驻每 300 秒，`--once` 每轮必扫） |

注意事项：

- **Phase 1 多 split 缓存（2026-12-30）。** 有序非 CDC 构建现在按 `LAKESOUL_TEXT_SPLIT_TARGET_BYTES`（默认 64MiB）轮转成不可变 split，因此重建后的 shard 通常包含多个 split。L1 文本缓存由一个小型 shard view 加每个 split 一个 keyed entry 组成，L1/L2 放置由 P/S/U 规划器确定性决定：L2 先接收最大的合格 split，其余 split 在容纳得下的前提下固定在 L1，剩下的 split 不缓存（U）并在每次查询时读 L3。下文的 per-split 半预算、2Q 填充、keyed 容器与硬上限规则按 split 生效；某个 split 填充成功后只丢弃该 split 的 L1 entry；只有当规划器找不到可行覆盖时，shard 才回退为 bypass。CDC 构建（full rebuild 与 delta）和无序 fallback 构建仍保持单 split。**读时 shard 合成（2026-12-31）：** 多 split shard 始终在读取时合成为一个 shard 级 `Index`/`Searcher`（无环境开关或新用户参数；单 split 路径不变）；多 split 的 split entry 只保留不可变 `SplitBundle`，view 仅在规划器的保守 L1 准入检查通过时为 Full 放置缓存一个 composed reader（在 L2 填充或 L1 重开导致 bundle 分配变化时重建并释放旧 reader）；否则放置仍为 Full、split entry 继续缓存，但每个查询构建 transient reader。同一 view snapshot 上，保留 composed reader 时并发冷 composed 构建共享一个 reader；未保留时每查询构建 transient reader；冷/Partial 放置使用 transient reader。实测结果与边界见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)。
- 文本索引不再有独立的本地 split 缓存目录；旧的 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 和 `SplitCache` 已移除。文本 split 与 vector segments、PK locator 共用 `<LAKESOUL_CACHE_PATH>/index-cache`、`LAKESOUL_INDEX_SSD_BYTES` 预算和全局字节 LRU，**没有 per-kind 固定配额**。设置旧变量 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 时只 warn-once 并忽略。
- L1 与 vector 共用进程级 Moka（TinyLFU 准入 + LRU）；L1 只按进程私有堆记账——prepared reader 估算（base + 每 segment）或 Full 多 split view 的 composed reader 估算、L3 内存 bundle 或 L2 堆读（≤1 MiB，或大文件 mmap 失败/超限回退）的 payload 实际字节、已加载 mutation 链的估算堆占用和每 shard 固定 128 KiB 统计缓存预留。mmap 文件页属于 OS page cache，不再按 `.split` 文件大小重复计入 L1；L2 命中且 mmap 成功时不加 payload 字节。Full 多 split view 还计入其可保留的 composed payload，而 split entry 仍各自计费 payload（保守双计）；对 mutation-backed shard，在 view L1 miss 时，mutation 链先用同一懒读租约加载，规划器预留其实际 `estimated_heap_bytes()`（view 权重仍计同一估算），并只在完整保守计费（view 基础 + 已加载 mutation 链的估算堆占用 + composed reader 估算 + split entry 固定估算 + 双计 payload）可放入 L1 时才准入 composed-reader 缓存，否则保留 split entry 但使用 transient reader。warm view L1 hit 跳过规划与 mutation 侧车读取（split entry 也命中 L1 时不取租约）。双计是刻意保守策略，不会少记内存，但 L1 预算紧张时可能禁用 composed-reader 缓存。冷 text 流量不会用静态优先级挤掉 vector；如果两类热集之和超过共享预算，需要增大预算或分进程部署。L1 对单 entry 还有硬上限：`memory_bytes()` 超过 L1 预算的 entry 仍返回并服务当前查询，但不会插入，因此每次访问都会 miss 并重载（warning 记录该 shard 超过缓存预算）；该规则对 text 与 vector entry 一致，避免一个巨大 shard 挤掉已驻留 entry 或让 L1 名义容量失真，也与 vector 的 cluster cache（超预算 cluster 不插入）及 L2 的 segment 上限（超过预算 1/4 不缓存）原则一致。
- 缓存文件是一个 split 对应一个 `text` namespace 文件：key 由 store 的 `disk_identity()`（已知 backend 为 `v1|<backend identity>`，opaque store 为 `v1|mem:<process token>`）和完整对象路径组成；文件为 keyed `LSXC` 容器（magic、版本、key 长度、payload 长度、完整 key，后接 LSTX payload）。首次从 L3 读取后以内存 bundle 暂存在 shard snapshot；只有同一 shard 第二次逻辑 search 访问才异步写 L2（严格 2Q：超过 L1 budget 的 entry 也没有首次访问例外；临时文件 + fsync + 原子 rename；查询不等待写盘；进程内同 split 填充去重，并发上限 2；填到进程级 runtime 上，不会被 Python 临时 runtime 取消）。跨进程 fill 用 cache_path 旁的 `<hash>.lock.tmp` 锁协调：`create_new`（O_CREAT|O_EXCL）创建、RAII guard Drop 删除，锁 mtime ≥10 分钟视为 stale 并只接管一次；拿锁后若已有本 key 有效文件，先全量 `verify_checksums` 再复用（不重写，记 `existing`），若文件属于其他 key 则保留并返回 `busy`，损坏文件则原子替换。`Busy`/`Retry`/`dedup` 保留 pending 供下次 search 访问重试，`Fatal`/`Rejected` 不保留。填充结果由 `lakesoul_text_cache_fill_total{outcome="written|existing|retry|busy|fatal|rejected|dedup"}` 观测，仅 `written` 且成功进入 L2 LRU 才累加 `lakesoul_text_cache_fill_bytes_total`；L2 命中/未命中由 `lakesoul_text_split_cache_hits_total` / `_misses_total` 观测。某个 split 填充成功后只丢弃该 split 的 heap-backed L1 entry，下一次查询从 L2 重新打开（大文件 mmap，小文件堆读）。单 split 缓存文件需 ≤ 共享 L2 预算一半（`20 + key.len() + split.file_size <= LAKESOUL_INDEX_SSD_BYTES / 2`），超限 split 永不写 L2；半预算规则按 split 应用，使一个大 split 可缓存同时给其他 split 或 vector 留空间；split 轮转由 `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` 单独控制，不是缓存容量配置项。要缓存某个 split，应把 `LAKESOUL_INDEX_SSD_BYTES` 配到其缓存文件长度的至少 2 倍（默认 1 GiB 下，超过 512 MiB 的缓存文件不缓存）。不具备 L2 资格的 split 在 split 层直接跳过 L2 lookup（不打开/校验文件、不记 L2 miss）；旧目录中超过当前一半上限的缓存文件留在原处但不被 serve，预算增大且文件仍有效时可再次使用。重启后条目按访问 lazy adopt（`IndexDiskCache::global()` 只启动一次性后台清理：删除超过 1 小时的 `.tmp`（含残留 `.lock.tmp`）/零长度文件，超预算时淘汰未 tracked 文件并跳过 tracked；之后把剩余、本进程可见旧文件按 mtime 顺序 adopt 进 LRU，超预算时淘汰最旧 tracked 并在锁外 unlink，使 `used_bytes()` 反映 tracked 磁盘量、后续 fill 按共享预算淘汰旧文件，避免重启后目录增长到约 2× capacity）。L2 命中通过只读 `SplitBundle` 打开，不再解包成目录。
- `LAKESOUL_INDEX_SSD_BYTES > 0` 同时启用 PK locator，它使用同一个共享 L2 池。ES 网关的候选行回表仍是 DataFusion 的 `pk IN (...)` 过滤；predicate 查找只在点查（`key_count < 16`）或 `query_rows >= key_count * 100_000` 时使用 locator 的 indexed row take，否则回退 regular scan（secondary-index 候选保留 `4,096 rows/key`）。这是通用的行数/键数稀疏度规则，不是 ES 专属，也与 Vortex/Parquet 无关；它避免 cache-on 拖慢 ES 候选回表。
- L2 命中校验 `LSXC` header、完整 key、payload 长度与文件长度；≤1 MiB payload 堆读并每次校验每文件 CRC；更大 payload 走 mmap（进程级 4096 个 mapping 上限，超限或 mmap 失败回退堆读并校验）。映射数量始终有界且淘汰只 unlink 文件，因此 L2 映射/淘汰不会耗尽进程地址空间；进程内首次打开某个未变化缓存文件时全量 `verify_checksums` 并记录 `(path,len,mtime)` 指纹（最多 4096 条），之后同进程重载未变化文件跳过重扫并 `mark_checksums_verified`；文件重写（指纹变化）会重新校验；校验失败走 open 阶段 invalidate + L3 回退。直接使用低层 `SplitBundle`/`BundleDirectory` API 时仍可在文件首次访问时懒校验。首次下载校验 size、magic、footer 和每个文件 CRC；key 不匹配按 miss 处理且不删除其他 key 的文件；header/长度/结构损坏、open 阶段 CRC 失败或 Tantivy 打开失败才 invalidate 并回退 L3，其他 I/O 失败只回退不删除文件。
- 当规划器覆盖不到任何 split（或覆盖字节低于 shard 总量的 1/8）时，text loader 会跳过 L1/L2 get/insert 与 2Q 准入，各 split 在 split 层跳过 L2 lookup，并直接调用与 cache-off 相同的 loader；租约语义不变。此时 cache-on 与 cache-off 同速。例如约 688 MB 的 MS MARCO 单 split 在 L1=500MiB、L2=2GiB 下仍可经 L2 mmap entry（约 133 KiB heap）进入 L1；若 L1=500MiB 且 L2=0 或 256MiB，则两层都放不下，走 uncached 路径。
- **实测缓存大小行为（T10-6，Phase 1 之前）。** Phase 1 之前的代码在默认 L1=500MiB/L2=2GiB 下，native/SQL/PG 的 QPS 提升为：SciFact 1.66–1.89×、TREC-COVID 2.32–5.04×、T2Retrieval 12.54–17.69×、MS MARCO 23.43–43.10×、mMARCO-zh 36.43–65.50×；ES 在所有可缓存配置上均提升（1.08–3.33×；默认冷 L2 1.10–3.25×），仍受候选回表/校验成本限制。当 L1 与 L2 半预算都放不下 split（例如小数据集的 `L1=1MiB/L2=1MiB`、8.8M 的 `L1=500MiB/L2=0`）时，cache-on 与 off 同速（0.95–1.04×）。8.8M 数据集只跑了代表性可缓存配置加一个不可缓存配置；详见 [Benchmarks T10-6](benchmarks.md#t10-6-最终代码五数据集缓存大小实测2026-12-30)。读时合成前的 Phase 1 多 split 实测（64MiB 目标）为历史结果（MS MARCO native 在 L2=2GiB 下达到 53–54 QPS，L2=1GiB 54.3，L1=500MiB/L2=0 6.4；mMARCO-zh 在 L2=2GiB 下约 70 QPS）。读时 shard 合成（2026-12-31）后，TREC-COVID（171k，9 splits）热缓存 QPS 约 942（单 split 481）、T2Retrieval（118k，21 splits）约 551、MS MARCO 1M（9 splits）约 667；SciFact 39 splits exact top-k recall 0.9982，plain qrels 与单索引一致（Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10 0.6611）。详见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)。
- L2 预算、启动清理/adopt 与进程内 fill 去重均按进程：多进程共享缓存目录不共享 `used_bytes`，可能重复 adopt/淘汰同一批文件，清理与查询并发时极端窗口可能重新下载。跨进程 fill 锁只串行化 L2 写盘（冷 miss 时多进程仍可能各自下载一次，stale 锁接管存在 TOCTOU，最坏短暂双写但临时文件名唯一且原子 rename），多进程 LRU 计量仍不共享；映射 L2 文件按 `(进程, 路径, 长度, mtime)` 首次打开时校验一次，验证后被外部篡改且保持长度/mtime 不会再次发现。
- `_text_index` 对象与 vector segments 一样绕过数据页 `ReadThroughCache`，避免 split 占据两份缓存。
- 租约：SQL、ES 网关与 Python/Daft 传入 `IndexLeaseProvider`，L1 命中不取读租约，L1 miss 在缓存 loader 内按精确 resolved commit 取租约（即使随后 L2 命中）；Python/Daft 用 `resolve_text_index_shards` 解析文本 commit（不取租约）、L1 miss 时经 `CatalogTextLeaseProvider` 懒取租约，向量路径保持 pinned checked lease；维护构建器 base open 不取租约。纯文本扫描的 reader 仍使用每次调用创建的 runtime，文本租约在缓存 loader 内 drop（释放在当前 runtime 上 fire-and-forget，无 runtime 时由 TTL 兜底）。
- `LAKESOUL_CACHE=0` 会同时禁用 L1 和 L2；若只想释放磁盘空间，可增大共享预算管理/清理 `<LAKESOUL_CACHE_PATH>/index-cache`（不要在进程使用缓存文件时删除正在打开的目录；新查询会按需重新填充）。
- 进程重启会丢失内存中的 `PreparedTextIndex`/searcher；若共享 L2 缓存目录仍保留，则只需做 keyed container 校验与 mmap/open，不需重新下载（首次 L2 miss 仍需下载并异步填充；严格 2Q 下同一 shard 第二次逻辑 search 访问才触发填充，超过 L1 预算的 shard 也一样）。超过 L1 预算的 entry 不会插入 L1；若 L1 与 L2 半预算都放不下该 shard，则走 uncached loader。
- 只读查询可以通过 `LAKESOUL_VECTOR_SEARCH_PROFILE` 观察共享 index cache 的 L1 命中/未命中，以及 text split 的 L2 命中/未命中日志（含 L2 字节数与预算）；文本构建阶段诊断使用 `LAKESOUL_TEXT_PROFILE`。L1 指标为全局 `lakesoul_index_cache_{hits,misses,evictions}_total` 加 per-kind `lakesoul_index_cache_{hits,misses,evictions}_by_kind_total{kind="text|vector|unknown"}`（key 首段解析 kind，无法识别/legacy key 归 `unknown`）；仍无 namespace 维度与 per-kind 配额。text L2/fill 指标见上文。`lakesoul_text_split_live_mappings` 是进程级 gauge，表示上次缓存 shard 打开时采样的 split-bundle mmap 数量（4096 映射上限不变）；旧 commit/L2 mapping 滞留受 L1 LRU 与该上限约束，没有 TTL 清理。
- `LAKESOUL_TEXT_MAINT_JOBS`/`LAKESOUL_TEXT_MAINT_TRACE` 仅供内部诊断，不是用户调参项；同列 shard 的并行度由代码按 shard 数自动选择（≤4 → 2 路，>4 → 3 路，且不超过 shard 数，单 shard 串行）。
- 表级文本 GC sweep 从元数据选表、从索引 catalog 枚举 shard；因此没有任何活动数据文件的表（例如删除或清空全部行后的空表）仍会回收旧索引对象。已删除表不再有 catalog 行，其遗留对象需要对象存储生命周期或人工清理。

## 6. 调参建议

| 目标 | 建议 |
|---|---|
| 中文检索 | 使用 `jieba`；除非明确需要词干化，不要用 `en_stem` 处理中文 |
| 英文检索 | 默认 `default`；需要召回时评估 `en_stem`（构建稍慢，索引略大） |
| 减少索引体积/构建时间 | 不需要短语查询时设 `with_positions=false`；不需要原文时保持 `stored=false` |
| 控制查询 fan-out | 减少 `hash_bucket_num`；一个 bucket 时全局合并最便宜 |
| 缓存命中率/QPS | 确认 L1 未被 `LAKESOUL_CACHE=0` 关闭、`<LAKESOUL_CACHE_PATH>/index-cache` 可写；按 vector+text+PK 热集之和调整 `LAKESOUL_INDEX_SSD_BYTES`，不要试图为 text 单独配置一套缓存，并留意 Full 多 split view 为 composed reader/payload 计入的保守 L1 占用（放不下时放置仍为 Full，但查询使用 transient composed reader）；大于 L1 的 shard 需要 L2 半预算能容纳一个 split（填充后以较小 mmap entry 进入 L1）、P/S/U 规划器下的多 split 覆盖，或切分 shard，因为超过 L1 预算的 entry 不会被插入。Phase 1 按 `LAKESOUL_TEXT_SPLIT_TARGET_BYTES`（默认 64MiB）切分有序构建；建议目标保持在 64–128MiB |
| 控制旧版本积累 | 保持 `rebuild_mode=auto`；默认 `max_delta_ratio=1.0` 会按 delta/base 与 mutation 陈旧键/live 文档比例自动 compaction；大量更新后若需立即回收磁盘或减少旧项，可执行 `build_text_index(rebuild=True)`，但正确性不依赖手动重建 |
| 避免候选预算被陈旧项占用 | 更新/删除比例高时缩短 `max_delta_ratio`（更频繁 compaction）或在维护窗口重建；健康 SQL 快路径通过 mutation 链在 top-k 前过滤陈旧项，回退/legacy 路径仍可能占用预算 |
| 写入延迟敏感 | 保持统一维护进程（`lakesoul index_maintenance`）常驻；PG 端点与 ES 网关默认 `local` 执行器会监督子进程，也可设为 `external` 自行部署；写入已是 deferred-only，按追平 SLO 配置维护能力。ES 网关不再使用旧的后台构建器配置，`index_build_interval_secs` 已无效 |
| 维护并行度/内存 | 无需手动调并行度：shard 数 ≤4 默认 2 路、>4 默认 3 路（不超过 shard 数）。2026-12 下旬本地基准（SciFact 2k、80 轮）4/8/16/32 bucket 中位加速为 1.50×/1.88×/1.90×/2.01×，峰值 RSS 最坏 +8.5%（≤10% 约束内）；`LAKESOUL_TEXT_MAINT_JOBS` 仅供内部诊断 |
| SQL 快路径未命中 | 检查是否带残余谓词、`ORDER BY` 非 `text_score`、`LIMIT + OFFSET > 10,000`、pending bucket 或分区表；这些按设计回退精确扫描/校验 |
| 构建内存 | 避免依赖完整索引内存打包；批量写入时控制单次写入规模，观察 `LAKESOUL_TEXT_PROFILE` 的 merge/upload 阶段 |

## 7. 常见问题

| 现象 | 原因 | 处理 |
|---|---|---|
| 建表失败：缺少主键/主键类型错误 | 文本索引需要单个 `Int64` 或 `UInt64` 主键 | 设置 `primary_keys`，并确保主键列类型符合要求 |
| `text search requires a text_index_columns property` | 表未声明文本索引 | 建表时传 `text_index=[...]` 或设置 `text_index_columns` 表属性 |
| 多列时查询报错 | 未指定检索列 | 设置 `text_search_column` / `column` |
| 短语查询没有命中 | 构建时 `with_positions=false` | 使用 `with_positions=true` 重新构建 |
| 修改分词器后查询不符合预期 | 查询按索引时分词器分析；统一维护也会检测 analyzer/header 与表属性不一致并重建 | 更新 `text_index_columns` 中的 `tokenizer`，并执行 `build_text_index(rebuild=True)`；若只临时覆盖构建参数，后续维护会按表属性重建 |
| 更新后仍返回旧内容 | 命中回退/候选路径，或 CDC 证明未重建，或关闭了校验 | 确认查询路径：SQL 快路径由 mutation 链在 top-k 前过滤，回退/候选路径由精确校验过滤；检查 `text_search_verify=false`、CDC change column、cache/commit 刷新；一般无需手动重建 |
| 刚更新后查询不到新内容 | 自动维护尚未追平；Python 有序 scan 的快路径要求覆盖证明 | 检查 `lakesoul index_maintenance`、`text_maintenance_queue` 租约/退避或网关子进程；等待追平，必要时显式 `build_text_index()`；SQL 有序查询支持 pending-tail，Python 有序 scan 应等追平或改用 SQL |
| 首次查询慢 | L2 未命中/尚未填充或 reader 未准备；冷启动无快路径收益 | 预热查询；确认 `LAKESOUL_CACHE_PATH` 可写且位于合适磁盘、`LAKESOUL_INDEX_SSD_BYTES` 足够；首个 shard 需要一次 L3 读取并准备 reader，L2 填充推迟到第二次逻辑 search 访问（严格 2Q，与 shard 大小无关） |
| 每次查询都慢 | L1 被关闭、频繁 commit 改变、或共享缓存预算不足导致 eviction | 检查是否设置 `LAKESOUL_CACHE=0`、是否频繁写入产生新 commit，以及 text/vector/PK 热集是否超过 L1 预算或 `LAKESOUL_INDEX_SSD_BYTES`；必要时扩容或分进程；超过 L1 预算的 entry 不会被插入且每次查询都重载；当 P/S/U 规划器覆盖不足 shard 字节的 1/8 时，loader 按设计以 cache-off 同速运行——将 split 目标保持在 64–128MiB，配置 L1/L2 使规划器能覆盖热 split，把 `LAKESOUL_INDEX_SSD_BYTES` 配到单个 split 缓存文件长度的至少 2 倍（使 L2 填充后可重开较小的 mmap entry），或切分 shard |
| 磁盘占用高 | 共享 `index-cache` 中文本/向量/PK 缓存竞争、旧 generation 未到 GC 宽限期，或已删除表不再有 catalog 行 | 检查 `LAKESOUL_CACHE_PATH` 下 `index-cache` 的命名空间用量、`LAKESOUL_INDEX_SSD_BYTES`、`gc_enabled`、`gc_grace_seconds`、`gc_keep_generations`；确认维护进程常驻（长驻 300s sweep，`--once` 每轮必扫）；已删除表遗留对象需人工/生命周期回收 |
| 写入后索引维护失败 | 统一维护追平失败或索引配置非法；数据提交已经成功 | 查看维护进程/子进程日志与退避、队列/租约状态；修复配置后重试 `build_text_index()`；确认 `pg_endpoint`/ES 网关 executor 为 `local` 或 `external`；`off` 表需显式构建；期间 SQL 按 pending-tail/精确扫描返回正确结果，Python 有序 scan 与 Daft 需等维护恢复追平（或显式构建）才能看到未覆盖的新文件 |
| CDC 删除后仍能命中旧结果，或快路径未生效 | 表使用旧 `cdc_change_column`，或索引由其他 CDC change column 构建，或增量证明失效 | 使用 `lakesoul_cdc_change_column`；修改属性后等待统一维护重建或执行 `build_text_index(rebuild=True)`；确认 CDC base 证明与 mutation 链完整；全删除后应看到覆盖空 split |
| SQL 查询未走快路径 | 查询形状不在快路径范围（残余谓词、非 `text_score` 排序、仅过滤 pending bucket、深分页、分区表） | 移除残余谓词或改写为索引可证明的形状；服务端为 SQL/`pg_endpoint` 时再检查 pending-tail/宽投影条件 |
| Python 有序查询在索引未追平时缺少新写入行 | Python 有序 scan 不实现 pending-tail，只基于已解析索引 shard 的候选 | 等待统一维护追平后查询，或改用 SQL 有序查询（支持 pending-tail） |
| 维护进程未追平 | 没有运行的 `lakesoul index_maintenance`；表中 `index_maintenance=off`；或 PG/ES 的 executor 设为 `off`/`external` 但未另行部署 | 确认维护进程在运行并查看日志与维护状态；检查表属性和 executor 配置 |

## 下一步

- [快速开始](quickstart.md)：最小可用流程。
- [API 参考](api.md)：Python、Daft、SQL 与 Rust 接口。
- [架构与缓存](architecture.md)：对象布局、查询数据流与已知边界。
- [文本 SQL 参考](sql-reference.md)：查询下推、快路径与边界。
- [索引管理](index-management.md)：声明、构建、重建与维护。
- [性能基准](benchmarks.md)：历史 T1–T8 口径与 T9 四入口复测。
