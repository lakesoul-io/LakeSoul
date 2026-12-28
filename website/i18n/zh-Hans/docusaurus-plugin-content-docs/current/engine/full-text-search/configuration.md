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

> 文本构建的 `rebuild_mode=auto` 决策发生在**本次增量构建之前**。无 mutation 时依据当前 generation 的 `base = 第一个 split 文档数`、`delta = 当前 commit 全部 split 文档数 - base`；纯追加也会累积 delta，达到阈值后的下一次维护构建会触发整 shard 重建。带 mutation 链时（CDC 增量或非 CDC 重叠 upsert），还会按链中陈旧 distinct 主键数与当前 commit 全部 split 文档数之和（`live_docs`）比较，`live_docs > 0` 且陈旧主键数 / `live_docs` `>= max_delta_ratio` 时重建；这覆盖了删除或空文本等不产生 delta 文档的更新。`rebuild_mode=none` 只关闭自动 compaction，不阻止 analyzer/header 变化、损坏或缺失 mutation 链以及 CDC 证明失效触发的修复性重建。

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
- BM25 统计量按 shard 存储。普通查询（非显式 Tantivy 语法）在需要分数时使用 live 统计：SQL 以及多 bucket 的 Python 有序/分数查询与 Daft 普通查询由上层合并查询级 live 统计（Python/Daft 要求每个 bucket 恰有一个文本 shard，否则回落 native 默认统计）；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计（clean 多 split 合并 inclusive，单 clean split 本地即全局）；显式语法与底层 split 级原语（`PreparedTextIndex`/`search_splits`）仍按 split 本地统计（见 [架构与缓存](architecture.md) §7）。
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
- 普通查询在需要分数时使用查询级 live BM25 统计（多 bucket 由 Python 层合并，要求每个参与 bucket 恰有一个同配置文本 shard，否则回落 native 默认；单 bucket 时 native 默认路径在 mutation-backed shard 上使用 live 统计、clean 多 split 合并 inclusive 统计、单 clean split 本地统计即全局）；显式 Tantivy 语法仍按 shard 本地统计。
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

`lakesoul.daft.text_search` 的 `top_k` 是全局返回行数；每个 bucket 取 `max(top_k × 3, 16)` 个候选，native reader 逐个校验后在 Daft 中按 BM25 分数全局排序并截断。普通查询（非显式 Tantivy 语法）的跨 bucket 排序使用查询级 live BM25 统计（由 Python 层预先计算并随 scan 配置传入）；显式语法仍按 shard 本地统计。该入口走候选+校验路径，不走 SQL 的 index-only、宽投影或 pending-tail 快路径，因此 over-fetch 仍用于补足校验淘汰的陈旧候选。`with_score=True` 保留 `__lakesoul_text_score`，`extra_columns` 指定额外返回列；主键列与被检索文本列总会返回。空查询、无文本索引、未声明列、多列未显式指定 `column` 都会抛出 `ValueError`。详见 [API 参考](api.md)。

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
- 普通查询跨 shard 使用查询级 live BM25 统计（SQL 执行器在查询开始时合并参与 shard 的 live 统计并传入）；显式 Tantivy 语法仍按 shard 本地统计。CDC 增量追平在未触发 compaction 或证明失效时追加 `cdc_delta` split 与 mutation 链，而非每次全量重建；追平后的普通查询与 compaction 后使用同一套 live 统计（见[架构与缓存](architecture.md) §8.2）。

## 5. 运行时环境变量

| 变量 | 默认值 | 作用 |
|---|---|---|
| `LAKESOUL_TEXT_SPLIT_CACHE_DIR` | 系统临时目录下的 `lakesoul_text_split_cache` | `SplitCache` 本地物化目录；存放下载并校验后的 `.split` 文件。需保证可写、容量足够 |
| `LAKESOUL_TEXT_PROFILE` | 未设置 | 设置该环境变量后，每个 split 完成时向 stderr 输出 `docs` 数、`commit_s`/`merge_s`/`upload_s` 阶段耗时与 `force_single_segment` 标志，用于定位构建瓶颈 |
| `LAKESOUL_CACHE` | 未设置 | 显式设为 `0`/`false`/`off` 会关闭进程内 index cache（文本查询需要重新加载 split）以及统一下游磁盘缓存；未设置时进程内 shard cache 启用，容量来自统一自适应 index cache 预算（约按机器内存 40% 计算、clamp 到 1–32 GiB，其中 index cache 约占 90%） |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | 非零 GC 宽限期下，shard 构建提交后每 N 次执行一次该 shard 的旧 split GC（宽限期为 0 时每次执行）。该变量不控制统一维护的表级 GC sweep（长驻每 300 秒，`--once` 每轮必扫） |

注意事项：

- `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 与向量缓存使用的 `LAKESOUL_CACHE_PATH` 是**不同的目录**；文本 split 的本地物化不占用统一 SSD 索引缓存预算。
- `LAKESOUL_CACHE=0` 会禁用内存中的 prepared split 缓存，但本地 `SplitCache` 目录本身仍由 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 管理。若要在不关闭缓存的情况下释放磁盘空间，可直接清理该目录（不要删除正在被进程打开的目录；新查询会按需重新物化）。
- `SplitCache` 当前**没有硬上限或淘汰**，长期运行/多租户部署需监控并清理该目录。
- 只读查询可以通过 `LAKESOUL_VECTOR_SEARCH_PROFILE` 观察通用 index cache 命中/未命中日志；文本构建阶段诊断使用 `LAKESOUL_TEXT_PROFILE`。
- `LAKESOUL_TEXT_MAINT_JOBS`/`LAKESOUL_TEXT_MAINT_TRACE` 仅供内部诊断，不是用户调参项；同列 shard 的并行度由代码按 shard 数自动选择（≤4 → 2 路，>4 → 3 路，且不超过 shard 数，单 shard 串行）。
- 进程重启后，内存中的 `PreparedTextIndex`/searcher 会丢失；若 `SplitCache` 目录仍保留，则只重新 open，不需重新下载。
- 表级文本 GC sweep 从元数据选表、从索引 catalog 枚举 shard；因此没有任何活动数据文件的表（例如删除或清空全部行后的空表）仍会回收旧索引对象。已删除表不再有 catalog 行，其遗留对象需要对象存储生命周期或人工清理。

## 6. 调参建议

| 目标 | 建议 |
|---|---|
| 中文检索 | 使用 `jieba`；除非明确需要词干化，不要用 `en_stem` 处理中文 |
| 英文检索 | 默认 `default`；需要召回时评估 `en_stem`（构建稍慢，索引略大） |
| 减少索引体积/构建时间 | 不需要短语查询时设 `with_positions=false`；不需要原文时保持 `stored=false` |
| 控制查询 fan-out | 减少 `hash_bucket_num`；一个 bucket 时全局合并最便宜 |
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
| 首次查询慢 | split 尚未物化或 reader 未准备 | 预热查询；确认 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 可写且位于合适的磁盘；冷启动无快路径收益 |
| 每次查询都慢 | 进程内 cache 被关闭或每次 commit 改变 | 检查是否设置 `LAKESOUL_CACHE=0`、是否频繁写入导致新 commit/重新加载 |
| 磁盘占用高 | 本地 SplitCache 累积、旧 generation 未到 GC 宽限期/保留代数，或已删除表不再有 catalog 行 | 检查 `LAKESOUL_TEXT_SPLIT_CACHE_DIR`、`gc_enabled`、`gc_grace_seconds`、`gc_keep_generations`；确认维护进程常驻（长驻 300s sweep，`--once` 每轮必扫）；已删除表的遗留对象需人工/生命周期回收 |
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
