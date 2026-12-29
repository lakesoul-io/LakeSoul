---
sidebar_position: 4
sidebar_label: 架构与缓存
---

# 全文检索架构与缓存

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页面向使用者和集成方，说明 LakeSoul 全文检索的分层、split 数据布局、构建/查询数据流、精确校验、upsert/compaction 以及进程内/本地缓存。接口见 [API 参考](api.md)，参数见[配置](configuration.md)，快速上手见[快速开始](quickstart.md)。

## 1. 系统分层

全文检索不是独立服务，而是 LakeSoul 表上的**旁路二级索引**：

- 数据文件（Parquet 或 Vortex）仍是行的唯一事实来源；
- 文本索引保存不可变 split（`_text_index/` 下的 `.split` 对象），只负责返回候选主键和 BM25 分数；
- 最终返回哪些行、行的哪些版本可见，仍由表的 merge-on-read、CDC 删除墓碑、快照和精确校验决定。

| 层 | 组件 | 职责 |
|---|---|---|
| 接入层 | Python SDK、scan API、Daft、DataFusion SQL、pgwire、ES 兼容网关 | 建表/写入、声明文本索引、构造查询 |
| 编排层 | `lakesoul-datafusion`（`text_index.rs`、`index_maintenance.rs`、planner、UDF、`LakeSoulTextSearchExec`） | 统一维护构建/GC、查询下推、候选预算、精确校验 |
| IO/缓存层 | `lakesoul-io/src/text/`、`index/cache.rs`、`index/gc.rs` | shard 构建、mutation 链、split 打开与缓存、候选过滤、校验流 |
| 检索引擎层 | `lakesoul-text` | Tantivy index、BM25 top-k、split 读写、精确文本匹配、统计量合并 |
| 存储/控制面 | 对象存储、PostgreSQL | 数据文件与 `.split`/mutation 对象；`index_shard`/`index_commit` 与维护队列等元数据 |

`lakesoul-text` 刻意不依赖 `lakesoul-io` 或 metadata：它接收 `(u64 主键, 文本)` 行，生成一个自包含 split 对象，并可在 standalone 场景下打开、查询。IO 和 DataFusion 层负责把表文件、catalog commit、mutation 链、lease 和查询语义接起来。

## 2. 数据模型与对象布局

### 2.1 表、shard 和 split

每个文本索引列按 **`(partition_desc, hash_bucket_id)`** 切分为 shard：

```text
documents/_text_index/body/
├── -5/0/1234abcd....split        # 无分区表的 shard 0
├── -5/1/5678efgh....split
├── range=2024-01-01/0/....
└── ...
```

- 无分区表的 partition_desc 为 `-5`；分区表每个分区单独成 shard，不共享统计量。
- `bucket_id` 来自数据文件名，由建表时的 `hash_bucket_num` 决定（Python SDK 有主键时、PG 建表与 ES 网关默认 `4`；仅底层元数据缺少该属性时按 `1` 处理）。
- 每个 split 是一个不可变 Tantivy 索引，打包成**单个对象** `{split_id}.split`。一个 shard 可以有一个 base split 和多个 delta split；CDC 增量追平产生 `cdc_delta` split，全量 CDC 快照标记 `cdc_visibility_complete`。
- 数据文件中的记录只要覆盖在 split 的 `data_files` 中，就表示“该文件已被这个 split 索引”；未覆盖的新文件不进入索引候选。未覆盖文件存在时，SQL 有序普通查询可使用 pending-tail 混合（已覆盖前缀走索引、尾部精确扫描，见 §4.2）；其他查询回退到数据行/校验路径。
- BM25 统计量在索引内按 shard/split 存储。普通查询（非显式 Tantivy 语法）在需要分数时使用 live 统计：SQL（含 `pg_endpoint`）以及多 bucket 的 Python 有序/分数 scan、Daft 普通查询由上层合并参与 shard 的 live 统计；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计（clean 多 split 合并 inclusive 统计，单 clean split 本地统计即全局）；显式语法与查询期 analyzer 覆盖仍使用 shard 本地统计（已知边界）。

### 2.2 Catalog 提交模型

文本索引和向量索引共用 PostgreSQL 的索引账本（`index_shard` / `index_commit` 等）：

- `index_shard` 标识 shard（`kind='text'`、`index_prefix`）；
- `index_commit` 记录每个 generation 的 `version`、`header`（包含 `TextIndexConfig` 等）、累计 `segments`、活动文件覆盖（`covered_files`）以及 mutation 链入口（`mutation_head`、`mutation_records`）；
- 每个 text segment 记录 `data_files`、`cdc_visibility_complete`、`cdc_delta`、`cdc_change_column`、`birth_version`、`clean_chain` 等证明字段；“出生版本不早于主键最新 mutation 版本”的文档才视为 live；
- **Delta**：同 generation 追加新的 split 到累计列表，并可按需发布 mutation 侧车/链；
- **Rebuild**：新 generation，旧 commit 标记被取代并保留到 GC 宽限期结束；
- 提交由上层在 split 与 mutation 对象上传成功后执行；构建或上传失败不会发布新 commit。

### 2.3 Split Bundle 格式

```text
LSTX | format_version | Tantivy files... | footer JSON | footer_len (u32 LE)
```

- header：`LSTX` magic + 格式版本；
- payload：`meta.json` 和 segment 文件（terms/postings/fast fields/field norms 等）；
- footer：`num_docs` 以及每个文件的 `{name, offset, len, crc32}`；
- 读取时校验 magic、版本、大小和每个文件的 CRC，再物化到本地缓存并打开。

Split 内固定 schema：

| 字段 | 类型 | 配置 | 用途 |
|---|---|---|---|
| `__lakesoul_pk` | `u64` | `INDEXED \| FAST` | 把 doc 地址映射回表主键，并支持 upsert 删除 |
| `text` | 文本 | 分析并索引；可选 positions/stored | BM25 检索字段 |

分词器不持久化在 Tantivy segment 中：构建和打开 split 时都按 `TextIndexConfig` 注册（`jieba`、`default`、`en_stem`、`whitespace`、`raw`）。写入时可强制合并为单个 segment，以减少查询时的 per-segment 开销；多 segment 仍可存在同一个 split 对象中。

## 3. 构建数据流

```text
数据提交（write_arrow / write_daft / SQL INSERT / CDC）
  │
  └─ 写路径只提交数据文件（不构建、不压缩索引）
       │
       └─ 统一维护进程（lakesoul index_maintenance；队列/租约认领）或显式构建
            ├─ 按 (partition, bucket, column) 分组 pending/active 文件；多列顺序处理、同列 shard 并行
            ├─ 逐 shard 决定增量或全量重建：
            │    ├─ analyzer/header 变化、CDC 证明失效、mutation 链损坏/缺失 → 重建（none 也修复）
            │    ├─ 非 CDC base 不可证明 → auto 重建；none 只追加
            │    ├─ auto 且 delta/base > max_delta_ratio，或 mutation 陈旧键/live >= max_delta_ratio → 重建
            │    └─ 否：非 CDC 追加 delta（必要时写 mutation 侧车）；CDC 追加 cdc_delta（写 mutation 链）
            ├─ 同一列默认并行：shard 数 ≤4 → 2 路，>4 → 3 路（不超过 shard 数）；单 shard 串行
            ├─ 每 shard：TextShardIndexBuilder（lakesoul-io）
            │    ├─ 全量/非 CDC：merge-on-read 当前行；CDC 全量：CDC-aware reader 过滤墓碑
            │    ├─ CDC 增量：读取原始 delta 事件；墓碑不出文档，但全部触及主键进入 mutation keys
            │    ├─ 严格递增唯一主键？ → StrictlyIncreasing；否则回退 Upsert（最后一条胜出）
            │    ├─ 本地 Tantivy → 单 segment（默认）；流式 LSTX → object_store multipart 上传
            │    └─ 每 shard IndexCatalog commit（Delta/Rebuild）+ mutation 侧车/链 + 构建后摊销 GC
            └─ 统一维护周期性执行表级文本 GC sweep（长驻每 300s；--once 必扫）
```

关键点：

- **写路径与维护分离**：所有写路径（SQL INSERT、Python `write_*`、Daft、ES 网关）只提交数据文件；自动维护的唯一入口是 `lakesoul index_maintenance`（安装 `public.text_maintenance_queue` 时按列目标认领持久化队列并带租约/退避；未安装时回退旧的 deferred 扫描与 `maintenance.lease`；长驻消费，`--once` 一轮退出）。显式构建（`build_text_index()`、PG `REINDEX TABLE`/`lakesoul_rebuild_index`、非 deferred 的 `CREATE INDEX`）是同步入口，不属于写路径。
- **Build 输入是 merge-on-read 输出**。同一主键的多个物理版本在进入 builder 前合并为当前可见行。非 CDC 全量/增量和 CDC 全量走当前行；CDC 增量走原始 delta 事件，删除墓碑不产生文档但被记录为 mutation keys。
- **CDC 的两种构建**：无 `with_base` 时构建 CDC 可见全量快照（`cdc_visibility_complete=true`，记录准确的 `cdc_change_column`）；同时有 `with_base` + `with_cdc_column` 时构建增量 `cdc_delta=true` split（`cdc_visibility_complete=false`、`clean_chain=false`），由 commit 的 mutation 链在查询期隐藏旧版本。CDC 全量/增量在无可索引文档时都可发布覆盖空 split；全量空快照携带完整证明，使全删除 shard 不再 pending，增量空 split 由 mutation 链与文件覆盖保持证明。
- **增量与重建判定**：默认 `rebuild_mode=auto`、`max_delta_ratio=1.0`；触发条件见[配置 §1](configuration.md#1-文本索引构建参数)与 §6。`rebuild_mode=none` 只禁用自动 compaction；analyzer/header 变化、损坏/缺失 mutation 链、CDC 证明失效仍触发修复性重建。显式构建按 `rebuild` 参数决定：`rebuild=True` 全量，非 CDC 的 `rebuild=False` 可追加 delta；CDC 表的显式构建即使 `rebuild=False` 也提升为全量。
- **并行维护**：同一列各 shard 在独立 OS 线程（`text-maint-N`）上并行 resolve/build/commit/sidecar/GC；默认 shard 数 ≤4 → 2 路，>4 → 3 路，且不超过 shard 数；单 shard 走原串行路径。每 shard 独立 prefix/commit；单 shard CAS 冲突或 panic 被隔离为该 shard 错误并汇总，其他 shard 仍可提交，失败 shard 下一轮重试。并行度由代码按 shard 数决定，不是表参数；`LAKESOUL_TEXT_MAINT_JOBS`/`LAKESOUL_TEXT_MAINT_TRACE` 仅供内部诊断。
- **严格递增快路径**：输入主键严格递增且唯一时跳过逐文档 `delete_term`；顺序不满足或出现重复主键时丢弃临时索引并回退通用 upsert 路径（同一输入中最后一条胜出）。
- **流式处理与打包**：builder 按批读取 Arrow、流式写 Tantivy；LSTX 文件顺序读取并边读边算 CRC，通过 `object_store` multipart 分块上传，不在内存保留两份完整索引。
- **失败处理**：构建/提交失败不删除已提交数据文件，旧索引继续可读；统一维护按退避重试并尝试剩余分区/列，最后聚合错误；失败 shard 保留旧 split，已覆盖数据仍按索引/校验路径查询；未覆盖的新文件不会被 Python 有序 scan/Daft 看到，SQL 有序普通查询可用 pending-tail，其他查询回退精确扫描。`--once` 或长驻都会做文本 GC sweep：跳过 `index_maintenance=off` 与 `gc_enabled=false` 的表；候选表来自元数据、shard 从索引 catalog 枚举，因此所有活动数据文件都被删除或清空的表仍会被 sweep；单 shard GC 失败只记日志并继续。

## 4. 查询数据流

```text
SQL / Python scan / Daft / ES gateway
  │
  ├─ 解析 text_index_columns、当前 commit 与 CDC identity
  ├─ 读取/加载 split（SplitCache → 本地文件 → Tantivy）；多 split 并行打开，mutation 链并发加载
  ├─ PreparedTextIndex：缓存 searcher snapshot + 每 segment 主键列
  ├─ 每个 split：分析查询 → TopDocs(BM25) → 主键物化
  ├─ 合并候选；普通查询按 live 统计重算/合并（查询级或 shard 内默认），显式语法按 shard 本地统计
  ├─ SQL 有序普通查询：
  │    ├─ 覆盖证明成立：窄投影索引直出；宽投影只用索引排 top-k 后物化 top-k 行
  │    ├─ 有 pending 文件：前缀+尾部混合（前缀索引、尾部精确扫描；触及主键前移排除；>10k 回退）
  │    └─ 不满足：回退精确扫描/校验
  └─ 其他场景：读取当前行（merge-on-read / CDC 后）→ 精确校验（matching_ids / matching_scores）→ 真实命中行
```

### 4.1 入口差异

- **Scan API（Python native）**：默认是低层候选接口：每个 bucket 的 reader 取 `text_search_top_k` 个候选，不保证全局顺序。设置 `text_search_order_by=true` + `text_search_limit=k` 后，Python 层按每 bucket `max(10 × k, 100)` 收集候选，使用查询级 live BM25 统计（多 bucket 普通查询由 Python 层合并，要求每个参与 bucket 恰有一个同配置的文本 shard，否则回落 native 默认统计；单 bucket 时 native 默认路径在 mutation-backed shard 上使用 live 统计、clean 多 split 合并 inclusive 统计、单 clean split 本地统计即全局；显式语法仍按 shard 本地统计），按分数降序、同分主键升序排序并截断到 `k`。排序模式内部会自动设置 `text_search_index_only=true`；仅当投影为主键/分数、每个参与 bucket 恰解析到一个 shard 且该 shard 满足覆盖证明（mutation-backed 或 clean cover）、analyzer 匹配时，native reader 才走 index-only 快路径；payload 投影回退验证读路径，由 Python 层完成最终 top-k。**pending-tail 与宽投影 top-k 物化是 SQL executor 的能力，Python native 有序 scan 未实现**；Python 有序 scan 只基于已解析索引 shard 的候选，不扫描未覆盖的数据文件，因此索引未追平时应等待维护追平，或改用 SQL 有序查询。
- **Daft `text_search`**：每个 bucket 取 `max(top_k × 3, 16)` 候选，native reader 逐个校验后在 Daft 中按 BM25 全局排序、截断；普通查询的分数使用查询级 live 统计（单 bucket 或某个 bucket 不是单 shard 时回落到 native 默认），显式语法仍按本地统计。该入口不走 SQL 的 index-only/宽投影/pending-tail 快路径，因此 over-fetch 仍用于补足校验淘汰；索引未追平时应先等待维护追平。
- **SQL（DataFusion / pg_endpoint）**：`text_match` + 有限 `LIMIT` 下推到 `LakeSoulTextSearchExec`；每 bucket 候选预算 `max(10 × (LIMIT + OFFSET), 100)`（无 `OFFSET` 时即 `max(10 × LIMIT, 100)`）。未分区、单主键、普通查询且 `ORDER BY text_score DESC` 时，证明成立可走：
  - 窄投影（主键/分数）index-only；
  - 宽投影（含 `SELECT id, body`、投影 `text_score(...)`，输出列可直接映射到数据文件）index-only 排序 + 只物化 top-k 行；
  - mutation-backed 覆盖（CDC 增量 / 非 CDC 重叠 upsert）在 collector 中先按 mutation 链过滤陈旧项再取 top-k；
  - pending 文件存在时走前缀+尾部混合（见 §4.2）。
  `text_score` 投影经物理规则替换为内部分数列，不再因为投影分数而强制回表；`ORDER BY` 非 `text_score`、残余谓词、仅过滤 pending bucket、`LIMIT+OFFSET >10,000` 走精确扫描/校验；SQL 分区查询走精确校验路径。普通查询跨 shard 使用查询级 live 统计；显式语法仍按 shard 本地统计（详见[文本 SQL 参考](sql-reference.md)）。
- **ES-compatible gateway**：复用文本索引与校验路径提供 `_search`；普通查询在候选检索和语料级重打分两个阶段都使用 live 统计：候选检索按 shard 默认（mutation-backed shard 用 live；clean 多 split 合并 inclusive；单 clean split 本地即全局），重打分前再合并各 shard 与尾部的 live 统计，因此追平后与 compaction 后使用同一套 live 语料统计。索引未覆盖的活动文件由网关自己的尾部扫描补足，并与前缀/尾部统计合并后对候选做全局重排和精确校验；它不走 SQL 的跳过回表快路径，也没有 touched-key 前缀排除，陈旧前缀候选仍可能占用候选预算。自动维护由统一维护进程负责（见[网关文档](../../connectors/elasticsearch-gateway.md)）；网关的并发/混合负载与 pending 尾部场景未作为公开性能结论验证；T9 给出其追平/压缩前后的排序质量与采样端到端延迟量级（见 §8.2），不要用 SQL 快路径数字推断网关延迟。

### 4.2 精确校验

索引只返回**可能命中**的主键，索引中的文本可能是旧版本。回退时的精确校验为：

```text
候选主键 → 当前行（merge-on-read + CDC 墓碑过滤）
         → matching_ids(config, rows, query)
              普通 OR 查询：复用 analyzer 直接做词项匹配
              显式 Tantivy 语法或批内分数：matching_scores() 建小 Tantivy 索引
         → 丢弃不匹配/已删除的行，保留候选 BM25 分数
```

**覆盖证明成立时跳过回表**（SQL executor 支持下列 1–3；Python native 窄投影支持 1、2 并额外要求 4；pending-tail（3）仅 SQL 执行器）：

1. **无 mutation 的 clean cover**：单个 split 恰好覆盖全部活动文件（非 CDC 单 split 保留旧 exact-cover 信任；CDC 单 split 必须是当前 change column 的 `cdc_visibility_complete` 快照），或非 CDC 多 split 全为 `clean_chain=true` 且并集恰好覆盖活动文件。
2. **mutation-backed cover**：commit 带合法 mutation 链（`mutation_head` + `mutation_records` + `text_mutation_incremental_ready`），覆盖 CDC 增量（`base + cdc_delta`）或非 CDC 重叠 upsert 链；collector 在 top-k 前按 mutation 链过滤陈旧文档，因此窄投影可直接返回、宽投影可只物化 top-k。CDC 还需 `text_index_cdc_proof_ready`：base/增量 split 都记录当前 change column，证明完整；全删除的覆盖空快照有效。
3. **pending-tail 混合（SQL 有序普通查询）**：存在未覆盖活动文件时，已覆盖前缀需满足 CDC 增量就绪、非 CDC mutation 就绪或 exact-cover 前缀；尾部活动文件精确扫描。尾部触及的主键（CDC 含原始墓碑；非 CDC 含空文本等可见行）在 top-k 前从索引前缀排除，上限 `10,000`；前缀与尾部使用同一份合并统计（mutation-backed 前缀用 live 统计）；超过上限或重叠/覆盖无法证明时整查询回退精确扫描。
4. **Python native 窄投影**：仅主键（可含 `__lakesoul_text_score`）、每个 bucket reader 的覆盖证明成立（单个 resolved shard）、analyzer 匹配时由 native reader 直接返回候选分数；没有宽投影物化或 pending-tail。

**回退与校验场景**：legacy 重叠多 split 且无 mutation 链、CDC 证明过期/change column 不匹配、快照与活动文件不一致、SQL 分区查询、仅过滤且 pending bucket、残余谓词、`ORDER BY` 非 `text_score`、`LIMIT+OFFSET >10,000`、宽投影无法映射到文件列、Python payload 投影、Daft 候选路径。回退时读取当前行并精确校验；普通 OR 用 `matching_ids`，显式语法/批内分数用 `matching_scores`，两者使用与索引一致的 tokenizer。**残余谓词在 `LIMIT` 前求值**，不会先截断再过滤。

**因此**：

- 已更新为不再匹配的文本、空文本或已删除的行不会出现在结果中；旧版本通过 mutation 链（健康快路径）或精确校验（回退路径）被过滤。
- “精确性”指候选行匹配判定与快路径证明；候选预算仍是每桶 `max(10 × (LIMIT + OFFSET), 100)`（无 `OFFSET` 时即 `max(10 × LIMIT, 100)`）。回退路径与无 mutation 证明的 legacy 链上，陈旧项仍可能占用预算；健康快路径通过 mutation 链在 top-k 前消除它们。大量更新后仍建议让 `auto` compaction/显式重建回收空间。
- 快路径的 tie 截断顺序不保证与单索引全量排序完全相同；set、tie-aware 指标、recall 与 nDCG 在 2026-12 下旬本地对照中一致。普通查询的跨 shard 分数使用 live 统计（SQL 以及多 bucket 的 Python/Daft 由上层合并查询级统计；单 bucket 回落 native 默认，原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计）；显式语法仍使用 shard 本地统计，可能产生近似排名。
- 精确校验有每批候选的 CPU/回表成本；请求分数不再必然触发校验（SQL 的 `text_score` 投影可走宽投影快路径），只有回退路径或未覆盖证明的查询才逐候选复核。SQL 在残余 `text_match` 已由上层校验时去掉重复 `FilterExec`。

### 4.3 查询热路径

旧实现会对每个 top-k 命中调用 `fast_fields().u64(PK_FIELD)`；在 8.84M 文档上约 0.51–0.53 ms/命中。当前：

- `PreparedTextIndex` 在 open 时固定 `IndexReader`/`Searcher` 快照，并按 segment 缓存 `Column<u64>`；命中循环只按 DocId 读主键。
- 生产 `CachedTextShard` 保存 prepared split；多 split shard 并行打开（下载/解包/Tantivy open 并行），mutation 链与 split 并发加载；单 split 保持内联、无额外调度。冷启动（新进程/首次打开未缓存 split）不享受该收益。
- 查询开始时合并 live BM25 统计：SQL 以及多 bucket 的 Python 有序/分数查询由上层计算查询级统计；原生有序 scan 使用 shard 内 live 统计（clean 多 split 合并 inclusive）；ES 网关在候选检索时使用 shard 默认统计、在语料级重打分时使用合并后的 live 统计；显式语法保持 shard 本地统计。
- 宽投影只物化 top-k 行；未覆盖文件由 SQL pending-tail 精确扫描尾部；Python native 无 pending-tail。
- `search_index` 兼容入口每次查询只打开一次主键列。

## 5. 缓存机制

文本索引有**进程内 shard 缓存**和**本地 split 文件缓存**两层，对象存储是唯一事实来源。

### 5.1 进程内 shard 缓存

- 实现：`lakesoul-io/src/index/cache.rs`（Moka LRU，按字节预算）；
- 键：`(kind, store identity, index_prefix)`，值同时记录解析时的 `commit_id`；
- 值：`CachedTextShard { commit_id, prepared, bytes, ... }`；同一 commit 的查询复用已打开的 Tantivy、prepared reader/PK 列、mutation 链以及按查询词缓存的 inclusive/live 统计量；
- 失效：resolve 到新的 commit（delta/rebuild）时，旧 entry 不再命中；新查询加载新 split；
- 容量：沿用统一 index cache 的自适应内存预算；`LAKESOUL_CACHE=0` 会关闭进程内 index cache（同时关闭统一磁盘缓存层）；未设置时按默认预算启用；
- 命中/未命中/淘汰可通过指标 `lakesoul_index_cache_hits_total`、`lakesoul_index_cache_misses_total`、`lakesoul_index_cache_evictions_total` 观察。

### 5.2 本地 split 文件缓存（`SplitCache`）

- 路径：`{root}/{sanitized_index_prefix}/{split_id}/`；
- 默认根目录：`LAKESOUL_TEXT_SPLIT_CACHE_DIR`，未设置时为系统临时目录下的 `lakesoul_text_split_cache`；
- 首次打开：从对象存储读取 `{split_id}.split`，校验 `file_size`、header、footer 和每个文件 CRC，解包到临时目录后原子 rename 到缓存目录；
- 后续打开：若 `meta.json` 存在则直接 `Index::open_in_dir` 复用 mmap 文件；
- 本地缓存不包含 commit 生成逻辑；更新的 split 使用新的随机 `split_id`，不会覆盖旧目录。旧目录由部署方按缓存清理策略回收。

一次打开成本 = 下载/解包/校验/打开 Tantivy；查询阶段不再访问 MinIO，除非发生了新的 `SplitCache::open` 或进程内 shard cache miss。进程重启后的首个查询需要重新物化（若使用临时目录）并重新准备 reader。**`SplitCache` 当前没有硬上限或淘汰机制**，需要监控磁盘并自行清理。

### 5.3 缓存与租约/GC 的关系

- 删除旧 generation 前，catalog GC 会检查读 lease 和 `gc_grace_seconds` 宽限期，避免删除正在被查询读取的对象；
- 本地 `SplitCache` 目录可以保留旧 split 文件，但查询只依赖当前已解析的 catalog commit；`SplitCache` 当前没有硬上限/淘汰，需监控并清理本地目录；
- 压缩（rebuild）产生新 generation 后，旧 split 不会立即删除；读者持有的 lease 过期且宽限期结束后才回收；
- 除构建后按 `LAKESOUL_INDEX_GC_EVERY` 摊销的 shard GC 外，统一维护执行表级文本 GC sweep：长驻每 300 秒，`--once` 每轮必扫；跳过 `index_maintenance=off`、`gc_enabled=false` 的表；候选表来自元数据、shard 从索引 catalog 枚举，因此没有活动数据文件的表仍会被 sweep；单 shard 失败只记录日志并继续；不触碰活动数据文件；
- 已删除表不再有 catalog 行，其遗留对象可能保留，需结合对象存储生命周期/人工回收。

## 6. Upsert 与 compaction

- **写路径只提交数据**：写入不构建/不压缩索引；自动维护由统一维护进程异步追平，显式构建同步执行。
- **非 CDC 增量**：默认追加 delta split。若新文件与旧文件主键重叠，且 base 可证明（clean chain/单个受信快照）或已有合法 mutation 链，builder 同时写 mutation 侧车/链，把本批触及的主键（含空文本等未产生文档的行）记录为 mutation keys；查询在 top-k 前过滤旧版本。legacy 重叠链没有侧车时不能凭空建立证明，回退校验并在 `auto` 下重建。
- **CDC 增量**：base 为当前 change column 的可见快照或已有合法链时，追加 `cdc_delta=true` split（`cdc_visibility_complete=false`、`clean_chain=false`）；读取原始 delta 事件，墓碑不产生文档但全部触及主键进入 mutation keys。只删除/零文档的增量仍发布带精确文件覆盖的 `cdc_delta` 空 split。`cdc_visibility_complete` 与 `cdc_delta` 互斥。显式构建/SQL 重建对 CDC 仍是全量重建；只有统一维护做增量。
- **自动 compaction**：`rebuild_mode=auto`、`max_delta_ratio=1.0` 时，满足任一条件就从 shard 全部活动文件重建新 base split：`(total_docs - base_docs) / base_docs > max_delta_ratio`（base 为当前 generation 第一个 split；纯追加也会累积 delta）；或 mutation 链陈旧主键数 / live 文档数 `>= max_delta_ratio`（`live_docs > 0`，`live_docs` 取当前 commit 全部 split 的 `num_docs` 之和；覆盖删除/空文本等不产生 delta 文档的历史）。压缩在写触发的下一次维护构建中完成，无需等定时任务。
- **`rebuild_mode=none`**：只关闭自动 compaction，不阻止 analyzer/header 变化、损坏/缺失 mutation 链、CDC 证明失效触发的修复性重建；非 CDC legacy 重叠 base 在 `none` 下保持追加、不自动修复。
- **显式重建**：`build_text_index(rebuild=True)`、`REINDEX TABLE`、`lakesoul_rebuild_index` 从活跃文件全量重建；CDC 表显式构建即使 `rebuild=False` 也全量重建。修改分词器/CDC change column 后，建议显式重建以立即生效（统一维护也会检测并重建）。
- **可见性**：健康 SQL 快路径通过覆盖证明/mutation 链在 top-k 前过滤旧版本；回退路径用精确校验过滤；旧索引项仍可能占用回退候选预算。Python 有序 scan 的 payload 投影回退校验；SQL pending-tail 见 §4.2；Python 有序 scan 在索引未追平时应等待维护追平或改用 SQL 有序查询。
- **严格递增快路径与 upsert 的关系**：严格递增快路径只改变新 split 的写入方式（跳过不必要的 `delete_term`），不改变跨 split 可见性；不能证明严格递增唯一的输入回退带 `delete_term` 的 upsert 模式。
- **物理删除**：旧 split 由构建后摊销 GC 和统一维护表级 sweep 在宽限期/lease 后删除；`gc_keep_generations` 控制保留代数。

## 7. 一致性与边界

- **对象存储提交顺序**：先上传完整 `.split`，再提交 catalog；上传失败不发布 catalog 条目。
- **并发构建**：同一列各 shard 默认并行（≤4 → 2 路、>4 → 3 路）；每 shard 独立 prefix/commit，CAS 冲突/panic 按 shard 隔离、整轮聚合报错，失败 shard 下一轮重试。查询按解析到的 commit 固定 split 集合；在途查询持有旧 commit/lease。
- **跨 shard 排序与 BM25 统计**：BM25 统计量在索引内按 shard 存储。普通查询（非显式 Tantivy 语法）的 SQL 以及多 bucket 的 Python 有序/分数查询、Daft 普通查询在查询时使用合并后的查询级 live 统计，与 SQL 的全局 top-k 语义一致；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计，clean 多 split 合并 inclusive 统计，单 clean split 本地统计即全局。显式 Tantivy 语法/查询期 analyzer 覆盖仍按 shard 本地统计（已知边界）；底层 `PreparedTextIndex`/`search_splits` 原语默认仍按 split 本地统计，`search_resolved_shard*` 层负责 shard 内默认合并，跨 shard 查询级统计由上层传入或由网关自行合并。Daft 与 Python payload 路径走候选+校验，不享有 SQL 的宽投影/pending-tail 快路径。Python/Daft 的查询级统计合并要求每个参与 bucket 恰有一个文本 shard；不满足时（如多 split 的 bucket）回落 native 默认统计，跨 bucket 排序可能为近似。
- **快路径边界**：SQL 的 index-only/宽投影/pending-tail 仅适用于未分区、单主键、普通查询、`ORDER BY text_score DESC` 的特定形状；残余谓词、非 `text_score` 排序、仅过滤 pending bucket、`LIMIT+OFFSET >10,000` 按设计回退，SQL 分区查询走精确校验路径。Python 有序 scan 仅窄投影走 index-only；payload 投影回退校验；索引未追平时应等待维护追平或使用 SQL。快路径的 tie 截断顺序可能与全量精确排序不同，但 set/recall/质量指标一致。
- **证明与时间旅行**：CDC 证明绑定 change column、活动文件与 commit snapshot；修改属性、活动文件重写、旧格式/其他 change column、活动文件与索引不一致的时间旅行快照都会使证明失效并回退校验；全删除的 CDC 全量重建发布覆盖空 split，使快路径返回空。`cdc_delta` 与 `cdc_visibility_complete` 互斥。
- **格式独立性**：`.split` 是自包含对象，只依赖通用 `object_store` 接口；文本索引不要求表数据是 Parquet 或 Vortex，也不依赖 MinIO 等某个对象存储实现。
- **数据正确性**：索引是旁路派生数据；数据文件、commit、snapshot、MOR/CDC、time travel 语义不因文本索引改变。
- **冷启动与缓存**：进程重启/首次打开要下载、解包、准备 reader，冷启动无快路径收益；`SplitCache` 无硬上限/淘汰，需监控磁盘；进程内 cache 关闭（`LAKESOUL_CACHE=0`）会失去 prepared reader 复用。
- **维护资源与并发**：并行维护以更高峰值 RSS 换取维护吞吐（2026-12 下旬本地实测 4/8/16/32 bucket 峰值 RSS 最坏 +8.5%，在 10% 约束内）；维护与查询/写入并发时，pending-tail 查询与 catch-up 可能争用 CPU/IO，尾延迟会上升（同轮门禁中并发场景 p50 约 +19%、p99 为 1.66–2.43×）。`LAKESOUL_TEXT_MAINT_JOBS`/`LAKESOUL_TEXT_MAINT_TRACE` 仅为内部诊断，不是用户调参项。
- **查询门禁并非全绿**：2026-12 下旬本地门禁中，h8b 的 p99 尾部、clean multi-split 与宽投影的边界差异尚未完全归因；冷启动（新 generation/清空 split cache）无收益，`ms4b` 冷启动仍慢于 baseline；并发维护/写入与 pending-tail 查询重叠的尾延迟上升是真实代价；filter-only pending bucket 仍整桶精确扫描。这些是已量化的残余，不是全量通过。
- **已知残余**：filter-only pending bucket 仍整桶精确扫描；显式语法跨 shard 全局统计未实现；`SplitCache` 无淘汰；真实云 S3、跨机网络、PG 主备/网络分区、S3 长时间 5xx 与 ES 网关查询延迟基线未验证（T9 在五个数据集上验证了 ES 网关追平/压缩前后的结果一致与端到端延迟，但 8.8M 为 20/50 条采样、未做并发/混合负载）；旧格式/其他 change column 的 split 仍回退校验，需显式重建；ES 网关与原生 BM25 的评分公式/IDF 口径不同，不要求分数或逐条顺序相等。生产上线前应按自身数据量、并发与查询形状复测。

## 8. 性能复测

2026-12 在多个 BEIR 数据集与 MS MARCO、真实 MinIO 上的复测见 [Benchmark](benchmarks.md) 的 T8 与 T9 两节。T8 区分两层口径：

- **引擎级**（Rust `lakesoul-text` 直接查询 prepared split）：查询主键列复用使 MS MARCO p50 从 55.0 ms 降到 5.12 ms；流式构建和上传使构建峰值 RSS 从 15.8 GiB 降到 5.3 GiB；删除路径消融证明逐文档 `delete_term` 是此前构建时间和内存的主要来源。
- **端到端（index-only 快路径，查询修复后）**（Python SDK 写入 + `build_text_index`，Python 有序 scan / DataFusion SQL 查同一张表）：MS MARCO 数据写入 92.2 s、索引构建 94.1 s、构建峰值 RSS 6.20 GiB；top-100 查询 p50 为 Python scan 19.69 ms / DataFusion SQL 20.30 ms（100 条采样），两者结果集合与顺序一致。修复前同口径为 1,762 / 1,599 ms；旧成本来自 10× 候选过取、精确校验回表、SQL 残余谓词/投影问题与 Python 物化，而不是引擎内 BM25 打分本身。

### 8.1 并行维护与查询路径（2026-12 下旬）

- **并行维护**：本地 NVMe、SciFact 2k、200 updates/轮、80 轮（grace 10s）下，4/8/16/32 bucket 的维护中位加速分别为 1.50×/1.88×/1.90×/2.01×；峰值 RSS 变化 -2.7%/+8.5%/+6.7%/+1.0%，最坏为 8 bucket +8.5%（RSS 约束 ≤10%）。因此默认并行度按 shard 数选 2/3 路，4 bucket 保持 2 路。该结果只反映维护构建，不等于查询延迟。
- **查询路径**：2026-12 下旬本地门禁中，健康、CDC 增量、pending-tail、宽投影与残余谓词语义均按设计走 index-backed 或精确回退路径，质量/tie-aware 与 baseline 一致；Python native / DataFusion SQL / pg_endpoint 三入口（1b/4b）对照 p50 在 ±1% 内、nDCG@10 均为 0.6611（300/300 parity）。但门禁**并非全部干净通过**：并发写/维护与 pending-tail 查询重叠时 p50 约 +19%、p99 达 1.66–2.43×；冷启动无收益；h8b 等尾部差异尚未完全归因；filter-only pending bucket 仍整桶精确扫描。
- 完整数据、采样口径与已知问题见 [Benchmarks](benchmarks.md) 的 T9 一节；生产评估请以自己的写入并发、查询形状、缓存状态和数据规模为准。

### 8.2 增量 CDC 与 live BM25 统计（2026-12 下旬）

T9 在五个数据集（SciFact 5,183、TREC-COVID 171,332、T2Retrieval 118,605、MS MARCO/mMARCO 各 8,841,823 文档；均 1 bucket）上做真实 CDC 复测，覆盖 1,036–150,000 条变更（update/delete/insert）与统一维护追平。下面先列 SciFact（300 查询、`default` 分词器）的逐条证据，再给跨数据集边界：

- `native`、`sql`、`pg_endpoint` 在 SciFact 的 top-10 顺序 300/300 个查询上完全一致，`native` 与 `sql` 的分数差为 0；`pg_endpoint` 经 pgwire 传输只有约 10⁻⁶ 量级的浮点误差（实测 ≤3.8×10⁻⁶）。compaction 后仍为 300/300；T2Retrieval（100/100）与 MS MARCO（50/50）在 CDC 后与 compaction 后逐查询完全一致；mMARCO 在同一阶段的三入口 50/50 一致，CDC 后与 compaction 后的 top-10/top-100 集合均 50/50 相同、nDCG/top1 均分相同，但 top-10 顺序 49/50（两条 55.609318 分并列的 tie 顺序）、top-100 顺序 37/50（并列/微浮点差异，公共文档最大分差 7.6e-6）。
- `es` 网关在 SciFact upsert 追平后与 compaction 后的 top-10 结果及分数完全一致，`nDCG@10` 均为 0.664347（top-1 平均分 32.4169）；同一阶段 `native`/`sql`/`pg_endpoint` 的 `nDCG@10` 均为 0.664004。ES 网关与原生 BM25 的评分公式/IDF 口径不同，不要求两者分数或逐条顺序相等；T9 中 ES 在全部五个数据集上追平后与 compaction 后均逐查询完全一致（MS MARCO 与 mMARCO 各 20/20）。
- **跨数据集边界**：TREC-COVID 的 `native`/`sql`/`pg_endpoint` 在 CDC 后与 compaction 后之间有 10/50 条查询的 top-10 顺序变化（top-10 集合 49/50、top-100 集合 47/50 相同），`nDCG@10` 从 0.5677 变为 0.5681；mMARCO 的集合与 nDCG 相同，仅 top-10/top-100 顺序因并列/微浮点差异分别为 49/50 与 37/50；SciFact、T2Retrieval、MS MARCO 逐查询完全一致。TREC-COVID 的顺序差异来自 CDC 后按 base/delta 多 split 分别取候选再按 live 统计全局重排，与 compaction 后单 split 全量排序存在候选预算相关的小幅差异；mMARCO 的差异仅是近乎相等分数的 tie 顺序，无候选丢失。排序统计口径均与 live 语料一致，不是陈旧文档可见性错误（标记/哨兵全部通过）。
- **结果说明**：普通查询在 mutation-backed shard 上使用 live 统计后，CDC 增量追平与 compaction 后的 BM25 统计口径一致；但多 split 候选预算仍可能让 `native`/`sql`/`pg_endpoint` 的 top-k 顺序与单 split 全量排序有少量差异（T9 的 TREC-COVID 10/50、mMARCO tie 顺序 49/50 与 37/50；SciFact、T2Retrieval、MS MARCO 无差异），不能承诺任意数据集逐条顺序完全相同。ES 网关因对候选做全量校验与重打分，在 T9 中两阶段完全一致，但与原生 BM25 评分口径不同；显式 Tantivy 语法仍按 shard 本地统计，不在此一致性承诺内。
- **性能边界**：T9 还观测到 CDC 后 live 统计在 8.84M 语料上成本显著——MS MARCO 的 `native`/`sql`/`pg_endpoint` p50 从约 30–34 ms 升至约 1.4 s、QPS 从约 26–28 降至约 0.7；mMARCO 从约 20–27 ms 升至约 1.04–1.05 s、QPS 约 1.0，逐查询 34 ms–2.5 s，随词项 postings 规模变化；三入口 p50 几乎相同，说明是共同的 live 统计计算成本。compaction 后 mutation 为空、直接使用索引内统计，MS MARCO 恢复至约 30–36 ms，mMARCO 恢复至约 21–25 ms。本阶段未新增缓存，后续缓存阶段应优先优化 live 统计。

完整数据、复现口径与残余项见 [Benchmarks](benchmarks.md) 的 T9 一节。
