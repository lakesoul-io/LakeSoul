---
sidebar_position: 4
sidebar_label: 架构与缓存
---

# 全文检索架构与缓存

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页面向使用者和集成方，说明 LakeSoul 全文检索的分层、split 数据布局、构建/查询数据流、精确校验、upsert/compaction 以及进程内/本地缓存。缓存设计依据与不变量见[缓存设计](cache-design.md)，接口见 [API 参考](api.md)，参数见[配置](configuration.md)，快速上手见[快速开始](quickstart.md)。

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
- BM25 统计量在索引内按 shard/split 存储。普通查询（非显式 Tantivy 语法）在需要分数时使用 live 统计：SQL（含 `pg_endpoint`）以及多 bucket 的 Python 有序/分数 scan、Daft 普通查询由上层合并参与 shard 的 live 统计；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计。**读时 shard 合成（2026-12-31）：** 多 split shard 始终在读取时合成为一个 shard 级 `Index`/`Searcher`，因此同一 shard 内所有查询语法使用 shard 级 BM25 统计与 top-k，旧的 per-split 排序/分数漂移已消除。在 mutation-backed 或排除主键的 shard 上，普通查询使用 live/排除感知统计；显式 term/phrase/boolean/boost 节点也使用调用方传入或内部计算的 shard 级 live/排除感知统计，消除这些节点在 compaction 前后的分数漂移。Tantivy 0.26 的 `PhrasePrefixQuery` 是上游例外：它忽略外部统计 provider，直接从 searcher 打分，因此短 phrase-prefix BM25 仍使用 shard 级 inclusive searcher 语料（命中仍按 mutation/exclusion 过滤）；少量短前缀残余也来自 per-segment `max_expansions`/并列截断。跨多个 hash bucket 时，显式语法与查询期 analyzer 覆盖仍按设计保留 shard 本地统计（无跨 bucket 全局统计）；普通查询仍合并跨 shard live 统计。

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
- 构建端在流式打包时计算并记录每个文件的 CRC；首次从对象存储下载时校验文件大小、magic、版本和每个文件的 CRC。L2 命中读取时先校验 keyed `LSXC` 缓存容器（magic、版本、key 长度、payload 长度、完整 cache key）以及 payload 长度和文件长度，再通过只读 `SplitBundle` 直接打开，**不会解包成目录**；同时校验 LSTX footer 边界与文件偏移。payload ≤1 MiB 时堆读并校验每个文件 CRC32；更大 payload 走 mmap，进程级 mapping 上限 4096，超限或 mmap 失败回退堆读并校验 CRC；生产 L2 路径在进程内首次打开某个未变化的映射缓存文件时全量校验一次全部文件 CRC（按 path+len+mtime 记忆，文件重写会重新校验），之后同进程重载不重扫；直接使用低层 `SplitBundle` API 时仍可按文件在首次访问时懒校验。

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
- **增量与重建判定**：默认 `rebuild_mode=auto`、`max_delta_ratio=1.0`；触发条件见[配置 §1](configuration.md#1-文本索引构建参数)与 §6。`rebuild_mode=none` 只禁用自动 compaction；analyzer/header 变化、不完整或畸形 build-group、损坏/缺失 mutation 链、CDC 证明失效仍触发修复性重建。显式构建按 `rebuild` 参数决定：`rebuild=True` 全量，非 CDC 的 `rebuild=False` 可追加 delta；CDC 表的显式构建即使 `rebuild=False` 也提升为全量。
- **并行维护**：同一列各 shard 在独立 OS 线程（`text-maint-N`）上并行 resolve/build/commit/sidecar/GC；默认 shard 数 ≤4 → 2 路，>4 → 3 路，且不超过 shard 数；单 shard 走原串行路径。每 shard 独立 prefix/commit；单 shard CAS 冲突或 panic 被隔离为该 shard 错误并汇总，其他 shard 仍可提交，失败 shard 下一轮重试。并行度由代码按 shard 数决定，不是表参数；`LAKESOUL_TEXT_MAINT_JOBS`/`LAKESOUL_TEXT_MAINT_TRACE` 仅供内部诊断。
- **严格递增快路径**：输入主键严格递增且唯一时跳过逐文档 `delete_term`；顺序不满足或出现重复主键时丢弃临时索引并回退通用 upsert 路径（同一输入中最后一条胜出）。
- **流式处理与打包**：builder 按批读取 Arrow、流式写 Tantivy；LSTX 文件顺序读取并边读边算 CRC，通过 `object_store` multipart 分块上传，不在内存保留两份完整索引。
- **失败处理**：构建/提交失败不删除已提交数据文件，旧索引继续可读；统一维护按退避重试并尝试剩余分区/列，最后聚合错误；失败 shard 保留旧 split，已覆盖数据仍按索引/校验路径查询；未覆盖的新文件不会被 Python 有序 scan/Daft 看到，SQL 有序普通查询可用 pending-tail，其他查询回退精确扫描。`--once` 或长驻都会做文本 GC sweep：跳过 `index_maintenance=off` 与 `gc_enabled=false` 的表；候选表来自元数据、shard 从索引 catalog 枚举，因此所有活动数据文件都被删除或清空的表仍会被 sweep；单 shard GC 失败只记日志并继续。

## 4. 查询数据流

```text
SQL / Python scan / Daft / ES gateway
  │
  ├─ 解析 text_index_columns、当前 commit 与 CDC identity
  ├─ view L1 命中：复用缓存的放置与 mutation 状态（不做规划，也不重读 mutation 侧车）
  ├─ view L1 miss：按精确 resolved commit 取租约 →（mutation-backed）先加载 mutation 链 → 以实际估算堆占用规划放置 → L2/L3 → SplitBundle
  ├─ 单 split：PreparedTextIndex（searcher snapshot + 每 segment 主键列）
  ├─ 多 split：读取时将全部 split segment 合成为一个 shard 级 Index/Searcher
  │    （Full 放置仅在规划器准入检查通过时复用 view 缓存的 composed reader；冷/Partial 及未准入 Full 使用 query 级 transient reader）
  ├─ 分析查询 → shard 级 TopDocs(BM25) → 主键物化
  ├─ 跨 shard 按主键合并候选；普通查询按 live 统计重算/合并（查询级或 shard 内默认）；mutation-backed/排除 shard 上 plain 与显式 provider-aware 节点使用 live/排除感知统计（`PhrasePrefixQuery` 例外），跨 bucket 显式语法保留 shard 本地统计
  ├─ SQL 有序普通查询：
  │    ├─ 覆盖证明成立：窄投影索引直出；宽投影只用索引排 top-k 后物化 top-k 行
  │    ├─ 有 pending 文件：前缀+尾部混合（前缀索引、尾部精确扫描；触及主键前移排除；>10k 回退）
  │    └─ 不满足：回退精确扫描/校验
  └─ 其他场景：读取当前行（merge-on-read / CDC 后）→ 精确校验（matching_ids / matching_scores）→ 真实命中行
```

### 4.1 入口差异

- **Scan API（Python native）**：默认是低层候选接口：每个 bucket 的 reader 取 `text_search_top_k` 个候选，不保证全局顺序。设置 `text_search_order_by=true` + `text_search_limit=k` 后，Python 层按每 bucket `max(10 × k, 100)` 收集候选，使用查询级 live BM25 统计（多 bucket 普通查询由 Python 层合并，要求每个参与 bucket 恰有一个同配置的文本 shard，否则回落 native 默认统计；单 bucket 时 native 默认路径在 mutation-backed shard 上使用 live 统计，shard 内多 split 合成后统一使用 shard 级统计；显式语法在 shard 内为 shard 级，mutation-backed/排除 shard 上 provider-aware 显式节点使用 live/排除感知统计（`PhrasePrefixQuery` 例外）；跨 bucket 保留 shard 本地统计），按分数降序、同分主键升序排序并截断到 `k`。排序模式内部会自动设置 `text_search_index_only=true`；仅当投影为主键/分数、每个参与 bucket 恰解析到一个 shard 且该 shard 满足覆盖证明（mutation-backed 或 clean cover）、analyzer 匹配时，native reader 才走 index-only 快路径；payload 投影回退验证读路径，由 Python 层完成最终 top-k。**pending-tail 与宽投影 top-k 物化是 SQL executor 的能力，Python native 有序 scan 未实现**；Python 有序 scan 只基于已解析索引 shard 的候选，不扫描未覆盖的数据文件，因此索引未追平时应等待维护追平，或改用 SQL 有序查询。
- **Daft `text_search`**：每个 bucket 取 `max(top_k × 3, 16)` 候选，native reader 逐个校验后在 Daft 中按 BM25 全局排序、截断；普通查询的分数使用查询级 live 统计（单 bucket 或某个 bucket 不是单 shard 时回落到 native 默认），显式语法在 shard 内使用 shard 级统计（mutation-backed/排除 shard 上 provider-aware 显式节点使用 live/排除感知统计，`PhrasePrefixQuery` 例外）；跨 bucket 保留 shard 本地统计。该入口不走 SQL 的 index-only/宽投影/pending-tail 快路径，因此 over-fetch 仍用于补足校验淘汰；索引未追平时应先等待维护追平。
- **SQL（DataFusion / pg_endpoint）**：`text_match` + 有限 `LIMIT` 下推到 `LakeSoulTextSearchExec`；每 bucket 候选预算 `max(10 × (LIMIT + OFFSET), 100)`（无 `OFFSET` 时即 `max(10 × LIMIT, 100)`）。未分区、单主键、普通查询且 `ORDER BY text_score DESC` 时，证明成立可走：
  - 窄投影（主键/分数）index-only；
  - 宽投影（含 `SELECT id, body`、投影 `text_score(...)`，输出列可直接映射到数据文件）index-only 排序 + 只物化 top-k 行；
  - mutation-backed 覆盖（CDC 增量 / 非 CDC 重叠 upsert）在 collector 中先按 mutation 链过滤陈旧项再取 top-k；
  - pending 文件存在时走前缀+尾部混合（见 §4.2）。
  `text_score` 投影经物理规则替换为内部分数列，不再因为投影分数而强制回表；`ORDER BY` 非 `text_score`、残余谓词、仅过滤 pending bucket、`LIMIT+OFFSET >10,000` 走精确扫描/校验；SQL 分区查询走精确校验路径。普通查询跨 shard 使用查询级 live 统计；显式语法在 shard 内使用 shard 级统计（mutation-backed/排除 shard 上 provider-aware 显式节点使用 live/排除感知统计，`PhrasePrefixQuery` 例外）；跨 bucket 保留 shard 本地统计（详见[文本 SQL 参考](sql-reference.md)）。
- **ES-compatible gateway**：复用文本索引与校验路径提供 `_search`；普通查询在候选检索和语料级重打分两个阶段都使用 live 统计：候选检索按 shard 默认（mutation-backed shard 用 live；mutation-free shard 使用合成后的 shard 级统计），重打分前再合并各 shard 与尾部的 live 统计，因此追平后与 compaction 后使用同一套 live 语料统计。网关先为每个 shard 计算一次 live 统计，并通过 `supplied_stats` 传给检索 collector，避免同一批 postings 被重复扫描。索引未覆盖的活动文件由网关自己的尾部扫描补足，并与前缀/尾部统计合并后对候选做全局重排和精确校验；它不走 SQL 的跳过回表快路径，也没有 touched-key 前缀排除，陈旧前缀候选仍可能占用候选预算。自动维护由统一维护进程负责（见[网关文档](../../connectors/elasticsearch-gateway.md)）；网关的并发/混合负载与 pending 尾部场景未作为公开性能结论验证；T9 给出其追平/压缩前后的排序质量与采样端到端延迟量级（见 §8.2），不要用 SQL 快路径数字推断网关延迟。

所有入口共享 §6–§7 的统计规则：在 mutation-backed 或排除主键的 shard 上，plain 与 provider-aware 显式节点（term/phrase/boolean/boost）使用 live/排除感知统计；`PhrasePrefixQuery` 仍从 shard 级 inclusive searcher 语料打分；跨多个 hash bucket 的显式语法保持 shard-local 统计。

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

上述证明都要求 split 列表组成完整、结构合法的 build group。多 part 构建缺 part 时，剩余 part 仍会列出全部 `data_files`，因此不能只看并集：布局不完整或畸形时 SQL 与 ES 网关回退精确扫描，Python/Daft 文本 scan 返回维护提示，统一维护在所有 `rebuild_mode` 下修复该 shard。

**回退与校验场景**：legacy 重叠多 split 且无 mutation 链、CDC 证明过期/change column 不匹配、快照与活动文件不一致、SQL 分区查询、仅过滤且 pending bucket、残余谓词、`ORDER BY` 非 `text_score`、`LIMIT+OFFSET >10,000`、宽投影无法映射到文件列、Python payload 投影、Daft 候选路径。回退时读取当前行并精确校验；普通 OR 用 `matching_ids`，显式语法/批内分数用 `matching_scores`，两者使用与索引一致的 tokenizer。**残余谓词在 `LIMIT` 前求值**，不会先截断再过滤。

**因此**：

- 已更新为不再匹配的文本、空文本或已删除的行不会出现在结果中；旧版本通过 mutation 链（健康快路径）或精确校验（回退路径）被过滤。
- “精确性”指候选行匹配判定与快路径证明；候选预算仍是每桶 `max(10 × (LIMIT + OFFSET), 100)`（无 `OFFSET` 时即 `max(10 × LIMIT, 100)`）。回退路径与无 mutation 证明的 legacy 链上，陈旧项仍可能占用预算；健康快路径通过 mutation 链在 top-k 前消除它们。大量更新后仍建议让 `auto` compaction/显式重建回收空间。
- 快路径的 tie 截断顺序不保证与单索引全量排序完全相同；set、tie-aware 指标、recall 与 nDCG 在 2026-12 下旬本地对照中一致。普通查询的跨 shard 分数使用 live 统计（SQL 以及多 bucket 的 Python/Daft 由上层合并查询级统计；单 bucket 回落 native 默认，原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计）；在 mutation-backed 或排除主键的 shard 上，显式 term/phrase/boolean/boost 节点也使用 shard 级 live/排除感知统计，`PhrasePrefixQuery` 仍使用 shard 级 inclusive searcher 语料（命中过滤）；跨多个 hash bucket 时显式语法按设计保留 shard 本地统计，可能与单一全局索引不同。
- 精确校验有每批候选的 CPU/回表成本；请求分数不再必然触发校验（SQL 的 `text_score` 投影可走宽投影快路径），只有回退路径或未覆盖证明的查询才逐候选复核。SQL 在残余 `text_match` 已由上层校验时去掉重复 `FilterExec`。

### 4.3 查询热路径

旧实现会对每个 top-k 命中调用 `fast_fields().u64(PK_FIELD)`；在 8.84M 文档上约 0.51–0.53 ms/命中。当前：

- `PreparedTextIndex` 在 open 时固定 `IndexReader`/`Searcher` 快照，并按 segment 缓存 `Column<u64>`；命中循环只按 DocId 读主键。
- 单 split shard 直接保存其 `PreparedTextIndex`，保持现有内联路径、无额外调度。多 split shard 的 per-split entry 只保留不可变 `SplitBundle`，读取时将全部 split segment 合成为一个 shard 级 Tantivy `Index`/`Searcher`；段级检索在共享有界 executor 上并行。composed reader 按 view snapshot 构建：保留它时，同一 view snapshot 上的并发冷构建被串行化，一个查询构建时其余查询等待并共享它；未保留时每查询构建 transient reader。Full 放置只有在规划器的保守 L1 准入检查通过时才在 view 中保留并复用该 reader（view 基础 + 已加载 mutation 链的估算堆占用 + composed reader 估算 + split entry 固定估算 + 双计 payload）；否则放置仍为 Full、split entry 继续缓存，但每个查询构建并释放 transient reader。冷/Partial 放置也使用 transient reader。对 mutation-backed shard，在 view L1 miss 时，loader 会按精确 resolved commit 取懒读租约并先加载 mutation 链且预加载到 view loader，使规划器预留其实际 `estimated_heap_bytes()`；warm view L1 hit 跳过规划与 mutation 侧车读取（split entry 也命中 L1 时不取租约）。冷启动（新进程或首次打开未缓存 split）不享受 prepared/composed reader 收益。
- L1 命中直接复用单 split 的 prepared reader 或多 split 的缓存 composed reader，不重新打开 split、不取读租约；对 mutation-backed shard，view L1 miss 时缓存 loader 按精确 resolved commit 取读租约，并先加载 mutation 链供规划器使用其实际估算堆占用。
- 查询开始时合并 live BM25 统计：SQL 以及多 bucket 的 Python 有序/分数查询由上层计算查询级统计；原生有序 scan 使用 shard 内 live 统计；ES 网关在候选检索时使用 shard 默认统计、在语料级重打分时使用合并后的 live 统计。同一 shard 内多 split 合成后，所有语法使用 shard 级统计。在 mutation-backed 或排除主键的 shard 上，普通查询与显式 term/phrase/boolean/boost 节点都使用 live/排除感知统计；`PhrasePrefixQuery` 仍从 shard 级 inclusive searcher 语料打分（命中仍按 mutation/exclusion 过滤）；显式语法跨多个 hash bucket 时按设计保留 shard 本地统计。
- 宽投影只物化 top-k 行；未覆盖文件由 SQL pending-tail 精确扫描尾部；Python native 无 pending-tail。
- `search_index` 兼容入口每次查询只打开一次主键列。

## 5. 缓存机制

文本与向量共用 LakeSoul 的统一索引缓存体系，对象存储是唯一事实来源。缓存分为**进程内 L1** 和**本地磁盘 L2** 两层；缓存只影响延迟，不参与覆盖证明、mutation 链、CDC 可见性或租约正确性判断，也没有查询结果缓存。

### 5.1 进程内 shard 缓存（L1）

> **Phase 1 多 split 缓存（2026-12-30）。** 有序非 CDC 构建现在按 `LAKESOUL_TEXT_SPLIT_TARGET_BYTES`（默认 64MiB；`0` 关闭）轮转 split。下文的 L1 text value 现在是一个小型 **shard view**（split 描述、P/S/U 放置、mutation 链与统计缓存）加**每个 split 一个 keyed entry**；下文的 per-split 准备、记账、2Q 填充与硬上限规则适用于这些 split entry。L1/L2 放置由确定性 P/S/U 规划器决定。**读时 shard 合成（2026-12-31）：** 多 split shard 始终在读取时合成为一个 shard 级 `Index`/`Searcher`（无环境开关或新用户参数）；split entry 只保留不可变 `SplitBundle`，shard view 仅在规划器的保守 L1 准入检查通过时为 Full 放置缓存一个 composed reader，并在 L2 填充或 L1 淘汰/重开导致 bundle 分配变化时重建并释放旧 reader；未准入的 Full 与冷/Partial 放置使用 query 级 transient composed reader。对 mutation-backed shard，在 view L1 miss 时，mutation 链先用同一懒读租约加载并预加载到 view loader，规划器预留其实际 `estimated_heap_bytes()`（view 权重仍计同一估算）；warm view L1 hit 跳过规划与 mutation 侧车读取。保留 composed reader 时，并发冷 composed 构建按 view snapshot 串行化并共享一个 reader；未保留时每查询构建 transient reader。单 split 路径不变。规则、实测与边界见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)。

- 实现：`lakesoul-io/src/index/cache.rs` 的进程级 Moka（TinyLFU 准入 + LRU 淘汰，按字节预算），text 与 vector 使用同一个 cache，不再有 text 专用缓存实例。
- 键：keyed L1 文本 entry 使用 `(kind, StoreCacheNamespace::token(), normalized index_prefix, subkey)`，prefix 统一去掉尾部 `/`；**shard view** 的 subkey 为 `v:<commit_id>`，每个**per-split entry** 的 subkey 为 `s:<commit_id>:<split_id>`。`token()` 是进程内身份（process nonce + store id），只用于 L1，entry 不跨进程共享；L2 使用独立的跨进程 `disk_identity()`。每个 entry 同时记录解析时的 `commit_id`。
- 值：shard **view** 保存 commit id、split 描述、P/S/U 放置、mutation 链、split 数与有界统计缓存；多 split 且 Full 放置且准入通过时，view 还保存当前 bundle 分配上的一个 composed reader。单 split 的 **split entry** 保存其 prepared reader/PK 列、prepared 堆记账与 pending L2 填充；多 split 的 **split entry** 只保存不可变 `SplitBundle`、堆记账与 pending L2 填充（composed reader 是 shard 级查询快照）。不再有公开 `bytes` 字段，`heap_bytes` 为私有字段并用于 L1 记账。同一 commit 的查询复用已打开的 Tantivy、单 split prepared reader/PK 列或多 split composed reader、mutation 链以及按查询词缓存的 inclusive/live 统计量。
- 准入与并发：shard loader 不再使用 Moka `try_get_with`，改为 per-key 分片 async lock + 全局 invalidate `RwLock`：同 key 同 commit 的并发 miss 只加载一次，等待者复用 entry；不同 commit 不 join；旧 commit 查询在竞争中失败后直接执行自己的 loader 并返回，不写入/驱逐/替换新 entry；新 commit 加载成功后直接 insert 替换旧 entry；loader 错误只属于本查询，不传播给其他 commit 的等待者。`invalidate`/`invalidate_scoped_commit` 取写锁，等待 in-flight load 完成后删除，避免加载结果把已失效 entry 复活；scoped 变体只删除精确 commit，并统一 prefix 尾部 `/`。
- 内存记账：L1 只计进程私有堆。每个 prepared reader 计估算值（`size_of::<PreparedTextIndex>()` + 4 KiB base + 每 segment 1 KiB）；Full 多 split view 另计 composed reader 估算与可保留 composed bundle 的 payload（L1 split 及不超过 1 MiB 的 L2 split），而 split entry 仍保留各自的堆记账（因此保留的 payload 被保守双计，避免少记，但 L1 预算紧张时可能禁用 composed-reader 缓存）；已加载 mutation 链的 `estimated_heap_bytes()` 计入 view 权重，且对 mutation-backed shard 在 view L1 miss 时先加载再规划，规划器预留同一估算堆后才准入 composed-reader 缓存；另计每 shard 固定 128 KiB 统计缓存预留。payload 按 `SplitBundle::heap_payload_bytes()` 区分 backing：L3 内存 bundle、L2 命中的 ≤1 MiB 小文件堆读、以及大文件 mmap 超限/失败回退堆读，均计入实际堆 payload 字节；L2 命中且 mmap 成功时 payload 为 0、只计 prepared reader 估算（mmap 文件页属于 OS page cache）。某个 cacheable split 填充到 L2 后，只 invalidate 该 split 的 heap-backed entry，下一次查询改为从 L2 重新打开该 split：大文件 mmap 打开后 L1 权重显著下降，堆读路径（≤1 MiB 或回退）payload 仍计入 L1。
- 单 entry 硬上限：`get_or_load` / `get_or_load_scoped` 在插入前检查 entry 的 `memory_bytes()` 是否超过 L1 预算；超过整个预算的 entry 仍服务当前查询，但不会插入，每次访问都会 miss 并重新加载，同时记录 warning。该规则对 text 与 vector entry 一致，与 vector cluster cache（cluster 超过其 L1 cluster 缓存预算时同样只服务当前查询而不缓存）以及 L2 的“segment 超过预算 1/4 不缓存”原则对应；它防止一个巨大 shard 挤掉已驻留 entry 或让 L1 名义容量失真，映射数量仍由每进程 4096 上限单独约束。text shard 若堆形式超过 L1，在 L2 填充后以 mmap entry 重新打开、私有堆大幅下降，仍可进入 L1。2Q 准入计数独立于 L1 entry（§5.2），因此堆形式超过 L1 但具备 L2 资格的 split 仍可在第二次逻辑 search 访问时填充 L2。
- 统计缓存：inclusive/live `CorpusStats` 与 `live_df` 在每个 shard snapshot 内使用有界 Moka（64/256 项）和同 key single-flight；`live_base` 使用单独的 Moka(1) 单飞。错误保留为 `Arc<TextError>`，不再转成字符串；超过 32 个查询词项、任一词项超过 1 KiB 或查询词项总字节超过 8 KiB 时不缓存；`live_stats_for_terms_excluding` 不缓存。统计、搜索、`contains_any_ids` 计算走有界 blocking 池；遗留进程内互斥锁对 poison 做恢复。
- 容量：沿用统一自适应 index cache 预算（约按机器/cgroup 内存 40% 计算、clamp 到 1–32 GiB，其中 cluster/已加载索引 shard 池约占 90%），也可由既有专家变量 `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` 覆盖（与 vector 共用，不是 text 专属配置）；`LAKESOUL_CACHE=0` 会同时关闭 L1 与 L2；未设置时按默认预算启用。L1 没有 per-kind 固定配额，text 与 vector 由同一个 Moka 池按频率公平竞争。
- 租约：SQL 执行器、ES gateway 与 Python/Daft 文本路径不再在 `reader_config` 中预取 lease，也不再探测 `is_loaded_scoped`；它们把 `IndexLeaseProvider` 通过 `LakeSoulIOConfig::with_index_lease_provider` 传给 io 层，并显式传给 global/hybrid 统计、membership、gateway search/stats 与 Python 的 `shard_live_stats_leased`。缓存 loader 只在 L1 miss 时调用 provider，按精确 resolved commit 调 `acquire_lease_at` 并持有到 load 完成；L1 命中不取 lease，L1 miss（即使随后命中 L2）仍会先取 lease，避免 mutation 侧车或 L3 回退读取失去读保护；对 mutation-backed shard，在 view L1 miss 时，mutation 链会在同一租约下先加载，其实际 `estimated_heap_bytes()` 传给 L1 规划器。warm view L1 hit 跳过规划与 mutation 侧车读取（split entry 也命中 L1 时不取 lease）。Python/Daft 用 `resolve_text_index_shards` 解析文本 commit（不取 lease），L1 miss 时经 `CatalogTextLeaseProvider` 懒取租约；`_sync_reader`/`_one_reader` 通过 `with_index_lease_provider` 传入，`_text_global_stats` 不再预取文本租约；向量路径保持 pinned checked read lease。纯文本扫描的 reader 仍使用每次调用创建的 runtime，文本租约在缓存 loader 内 drop（释放在当前 runtime 上 fire-and-forget，无 runtime 时由 TTL 兜底）。维护构建器 base open 不传 provider、不取 lease。
- 观测：L1 全局 `lakesoul_index_cache_hits_total`、`lakesoul_index_cache_misses_total`、`lakesoul_index_cache_evictions_total` 保持不变，并新增 per-kind `lakesoul_index_cache_{hits,misses,evictions}_by_kind_total{kind="text|vector|unknown"}`（key 首段解析 kind，无法识别/legacy key 归 `unknown`）；L1 仍没有 namespace 维度，也没有 per-kind 配额。`LAKESOUL_VECTOR_SEARCH_PROFILE` 仍可打印共享 index cache 的 L1 命中/未命中，以及 text split 的 L2 命中/未命中日志（含缓存字节数与共享预算）；text L2/fill 与 `lakesoul_text_split_live_mappings` 指标见 §5.2。`IndexDiskCache::used_bytes_in(namespace)` 只能报告本进程 tracked 用量。

### 5.2 本地 split 文件缓存（共享 `IndexDiskCache`）

- 根目录：`<LAKESOUL_CACHE_PATH>/index-cache`；text 使用 `text` namespace，和 vector `segments`、PK locator `pk` 共用同一个 `IndexDiskCache` 全局实例、`LAKESOUL_INDEX_SSD_BYTES`（默认 1 GiB，0 关闭）字节预算和全局 LRU。`_text_index` 对象与 vector segments 一样绕过数据页 `ReadThroughCache`，避免 split 在 page cache 中重复。
- 缓存单元与键：一个 `.split` 对象 = 一个缓存文件；key 为 `disk_identity + '\0' + full object path`（`prefix/filename`，含 split UUID）。`disk_identity()` 对注册 backend、`LakeSoulS3Store` 或规范化 `LocalFileSystem` root 为 `v1|<backend identity>`，对 opaque store 为 `v1|mem:<process token>`；不再直接对 store 的 Display/Debug 字符串做 hash，而是使用已知 backend 的规范化 identity。`IndexDiskCache::path_for("text", key, "split")` 对完整 key 做 64-bit FNV-1a 生成 `text/<hash>.split`；header 绑定完整 key，路径碰撞按 miss 处理。不再有独立目录 `LAKESOUL_TEXT_SPLIT_CACHE_DIR`，旧变量设置时 warn-once 后忽略。
- 缓存容器与打开：缓存文件为 keyed container：`LSXC magic(4) + version(4) + key_len(4) + payload_len(8) + key + LSTX payload`（固定头 20 字节）。L2 命中先校验 magic、版本、key、payload 长度和文件长度，再通过 `lakesoul_text::SplitBundle` 的只读 Tantivy `Directory` 打开（`OwnedBytes` 零拷贝切片），**不再解包成目录**。payload ≤1 MiB 堆读并校验每文件 CRC32；更大 payload 走 mmap，受进程级 4096 个 live mapping 上限约束（超限或 mmap 失败回退堆读并校验 CRC）；映射数量始终有界，L2 淘汰只 unlink 文件，因此 L2 映射/淘汰不会耗尽进程地址空间。对映射 payload，生产 L2 路径在进程内首次打开某个未变化缓存文件时全量 `verify_checksums` 并记录 `(path, len, mtime)` 指纹（最多 4096 条）；之后同进程重载未变化文件跳过全量扫描并 `mark_checksums_verified`，文件重写（指纹变化）会重新校验；校验失败走 open 阶段的损坏回退（invalidate + L3），坏文件不会留在 L1。直接使用低层 `SplitBundle`/`BundleDirectory` API 时仍按文件在首次访问时懒校验。`CacheKeyMismatch` 不删除他人 key 文件并按 miss 回退 L3；header/长度/结构损坏、open 阶段 CRC 失败或 Tantivy 打开失败才 invalidate。超过当前单 split 一半上限（`LAKESOUL_INDEX_SSD_BYTES / 2`）的 split 在 split 层直接跳过 L2 lookup：不打开/校验 L2 文件、不记 L2 miss，也不会 invalidate 旧目录中的超限文件；旧文件留在原处（只受正常 LRU/启动清理约束）但不被 serve，若预算之后增大且文件仍对 key 有效，后续 lookup 可再次使用。校验通过的有效文件才 lazy adopt 进共享 LRU。
- 填充（L1 级 2Q）：只有**逻辑 search 访问**计数（`search_resolved_shard*`、`search_request`、gateway search）；metadata/统计探测（`shard_has_mutation`、`shard_live_stats`、`shard_contains_any_ids`、`open_cached_shard`）不计数。2Q 准入计数按 `(namespace token, prefix, commit_id, split_id)` 记录在进程内有界表（上限 4096），只由 L2 放置的 split 推进，不在 L1 entry 上；清表只丢 2Q 历史。首次访问某个 L2-placed split 时从 L3 读取，以内存 bundle 打开并作为 pending fill 暂存在 split snapshot，不立即写盘；严格 2Q 下只有该 split 第二次逻辑 search 访问才触发异步写 L2 缓存文件（即使 entry 超过 L1 budget 也不在首次访问填充；临时文件 + fsync + 原子 rename，查询不等待写盘）。单 split 缓存文件必须 ≤ 共享 L2 预算一半（`20 + key.len + split.file_size <= LAKESOUL_INDEX_SSD_BYTES / 2`）：vector segment 超过预算 1/4 不缓存，而 text 的半预算规则按 split 应用，用 1/2 缓存一个热点 split 同时给其他 split 或 vector 留出空间；split 轮转由 `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` 单独控制，不是缓存容量配置项；超限 split 不进入 L2 放置、不排队 pending。同一 split 路径的填充做进程内 inflight 去重，全局并发上限 2；填充任务运行在进程级 runtime 上，不随调用方（如 Python native scan 的临时 runtime）销毁而取消。跨进程 fill 用 cache_path 旁的 `<hash>.lock.tmp` 锁协调：`create_new`（O_CREAT|O_EXCL）创建、RAII guard Drop 删除，锁 mtime ≥10 分钟视为 stale 并只接管一次；拿锁后若已有本 key 有效文件，先全量 `verify_checksums` 再复用（不重写，记 `existing`），若文件属于其他 key（路径碰撞）则保留并返回 `busy`，损坏文件则原子替换。outcome 语义：`written`（实际写入新文件并成功进入 L2 LRU）、`existing`（已有本 key 有效文件，全量校验后复用未重写并成功进入 L2 LRU）、`retry`（临时 I/O/写入/semaphore 失败；保留 pending）、`busy`（其他进程持锁或路径属于其他 key；保留 pending，debug 日志）、`dedup`（同 split 已在进程内填充中；保留 pending）、`fatal`（fill 任务 join 失败；不保留 pending）、`rejected`（`IndexDiskCache` 未接纳写入文件，例如共享预算已不足或缓存被关闭；不保留 pending）。fill 结果由 `lakesoul_text_cache_fill_total{outcome="written|existing|retry|busy|fatal|rejected|dedup"}` 观测，仅 `written` 且成功进入 L2 LRU 才累加 `lakesoul_text_cache_fill_bytes_total`；L2 命中/未命中由 `lakesoul_text_split_cache_hits_total` / `_misses_total` 观测；进程级 gauge `lakesoul_text_split_live_mappings` 报告上次缓存 shard 打开时采样的 split-bundle mmap 数量（4096 映射上限不变）。某个 split 填充成功后只丢弃该 split 的 heap-backed L1 entry，下一次查询从 L2 重新打开该 split：大文件 mmap 打开后 L1 权重下降，≤1 MiB 或 mmap 回退的堆读 payload 仍计入 L1。若某 split 的缓存文件超过共享 L2 预算的一半，则该 split 不进入 L2 放置、不排队 pending，按 L3/U 路径打开。
- 不可缓存 shard 直接走 uncached loader：当 P/S/U 规划器无法覆盖任何 split（或覆盖不足 shard 字节的 1/8，例如所有 split 都超过 L2 半预算且 L1 也无法固定任何一个）时，规划器返回 bypass；打开 shard 时跳过 L1 get/insert 与 2Q 准入，直接调用与 cache-off 相同的 loader（`load_uncached`）；各 split 也在 split 层跳过 L2 lookup（不打开/校验 L2 文件、不记 L2 miss）；租约语义不变（需要访问对象存储时仍按原 provider 取租约，与 cache-off 一致）。因此 bypass 判决下 cache-on 不支付无命中的缓存簿记开销，与 cache-off 同速。Partial 覆盖则不同：固定在 L1 或放入 L2 的 split 省掉其 L3 读取，只有 U split 每次查询读 L3。约 688 MB 的 MS MARCO 单 split 在 L1=500MiB、L2=2GiB 下经 L2 mmap entry（约 133 KiB heap）仍可进入 L1；读时合成前的 Phase 1 中同一语料被切成 12 个 split，L2=2GiB 可覆盖全部，L1=500MiB/L2=0 则固定 8 个、留下 4 个 U，获得部分加速而非 cache-off 同速（见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)）。
- 校验与恢复：首次下载校验 `file_size`、header、footer 和每个文件 CRC；L2 命中按上述小/大 payload/映射规则校验 keyed container 与 footer/边界，fill 复用已有文件前也全量 `verify_checksums`；结构损坏、长度不符、open 阶段 CRC 失败或 Tantivy 打开失败时 invalidate 该缓存文件并回退 L3，其他 I/O 失败只回退不删除文件。重启后条目在首次访问时 lazy adopt。`IndexDiskCache::global()` 不做查询前同步全目录扫描，只启动一次性后台清理线程：删除超过 1 小时的 `.tmp`（含残留 `.lock.tmp` 锁文件）/零长度文件；总量超过预算时按 mtime 淘汰**未 tracked**文件（跳过 tracked entries，unlink 前再次检查是否被并发重新插入）；之后把剩余、本进程可见旧文件按 mtime 顺序 adopt 进 LRU（若 `used + size > capacity` 先淘汰最旧 tracked，并在锁外 unlink），使 `used_bytes()` 反映本进程 tracked 的磁盘量、后续 fill 按共享预算淘汰旧文件，避免重启后目录增长到约 2× capacity。目录创建、LRU 淘汰 unlink、invalidate unlink 均在状态锁外执行并二次检查，避免误删并发重新插入的文件。
- 容量与回收：共享字节 LRU 淘汰，单 split 缓存文件超过共享预算一半时不缓存；L1 单 entry 超过 L1 预算时只服务当前查询、不插入（§5.1）；淘汰只 unlink 文件，已打开 fd/mmap/Arc 在 Unix 上继续有效；映射数量受每进程 4096 上限约束且淘汰只 unlink，不会耗尽进程地址空间；旧 commit/L2 mapping 滞留仅受 L1 LRU 与 4096 mapping 上限约束（可用 `lakesoul_text_split_live_mappings` 观测），没有 TTL 清理；进程重启后容量按进程计算，不跨进程共享计量；启动清理/adopt 也按进程执行，进程间不协调预算，清理与查询并发时极端窗口可能重新下载；跨进程 fill 锁只串行化 L2 写盘（冷 miss 时多进程仍可能各自下载一次，stale 锁接管存在 TOCTOU，最坏短暂双写但临时文件名唯一且原子 rename），多进程 LRU 计量仍不共享；旧 split 文件由 LRU 回收，不依赖对象存储 GC。
- 降低读写放大：不再产生解包目录；一次性 shard 不写 L2（2Q）；热点 shard 只写一次；构建端默认不额外复制缓存文件。

### 5.3 缓存与租约/GC 的关系

- 删除旧 generation 前，catalog GC 会检查读 lease 和 `gc_grace_seconds` 宽限期，避免删除正在被查询读取的对象。文本路径中 SQL 执行器、ES gateway 与 Python/Daft 的 lease provider 在 L1 miss 的缓存 loader 内按精确 resolved commit 取租约；L1 命中不访问对象存储、不取租约。Python/Daft 不再预取文本 lease，向量路径保持 pinned checked lease；维护构建器 base open 不取 lease；若精确 resolved commit 已不存在（如已被 GC），`acquire_lease_at` 返回无租约，缓存 loader fail closed 而不是无租约读取对象存储（SQL 的 prefix+tail hybrid 可回退精确扫描）。
- L2 缓存文件是对象存储对象的本地副本，不参与对象存储 GC 判断；对象 GC 删除旧 generation 不影响已持久化的 L2 副本，也不影响已打开 mmap 的查询；L2 文件由共享 LRU 回收。
- 压缩（rebuild）产生新 generation 后，旧 split 不会立即删除；读者持有的 lease 过期且宽限期结束后才回收。
- 除构建后按 `LAKESOUL_INDEX_GC_EVERY` 摊销的 shard GC 外，统一维护执行表级文本 GC sweep：长驻每 300 秒，`--once` 每轮必扫；跳过 `index_maintenance=off`、`gc_enabled=false` 的表；候选表来自元数据、shard 从索引 catalog 枚举，因此没有活动数据文件的表仍会被 sweep；单 shard 失败只记录日志并继续；不触碰活动数据文件。
- 已删除表不再有 catalog 行，其遗留对象可能保留，需结合对象存储生命周期/人工回收。

### 5.4 混合检索预留

- text 的 SQL 执行器把各 bucket 的索引 commit 解析合并为一次 `resolve_cached_many`；text 和 vector 使用同一 `StoreCacheNamespace` 抽象、L1/L2 缓存边界与 lazy 租约 provider 边界，混合查询可以复用两种 kind 各自独立的 prepared cache。
- `lakesoul-io/src/index/snapshot.rs` 定义了 `RetrievalSnapshot`/`RetrievalSnapshotKey` 边界（`get`/`put`/`invalidate_table`/`invalidate_prefix`/`clear`），key 含 table identity、snapshot token 与 store identity；TTL 上限 60s、每表 2 个/全局 8 个上限，提供 `ensure_valid`（过期与 lease 校验），淘汰/失效 snapshot 及其 lease 在锁外 drop。**它尚未接入 hybrid 查询计划，也没有生产调用方**；现有 vector/text 查询仍各自解析并在 loader 内按需取租约，完整 hybrid 计划、共享 table snapshot 解析与候选 union 回表仍待实现。

## 6. Upsert 与 compaction

- **写路径只提交数据**：写入不构建/不压缩索引；自动维护由统一维护进程异步追平，显式构建同步执行。
- **非 CDC 增量**：默认追加 delta split。若新文件与旧文件主键重叠，且 base 可证明（clean chain/单个受信快照）或已有合法 mutation 链，builder 同时写 mutation 侧车/链，把本批触及的主键（含空文本等未产生文档的行）记录为 mutation keys；查询在 top-k 前过滤旧版本。legacy 重叠链没有侧车时不能凭空建立证明，回退校验并在 `auto` 下重建。
- **CDC 增量**：base 为当前 change column 的可见快照或已有合法链时，追加 `cdc_delta=true` split（`cdc_visibility_complete=false`、`clean_chain=false`）；读取原始 delta 事件，墓碑不产生文档但全部触及主键进入 mutation keys。只删除/零文档的增量仍发布带精确文件覆盖的 `cdc_delta` 空 split。`cdc_visibility_complete` 与 `cdc_delta` 互斥。显式构建/SQL 重建对 CDC 仍是全量重建；只有统一维护做增量。
- **自动 compaction**：`rebuild_mode=auto`、`max_delta_ratio=1.0` 时，满足任一条件就从 shard 全部活动文件重建新 base split：`(total_docs - base_docs) / base_docs > max_delta_ratio`（base 为当前 generation 第一个 split；纯追加也会累积 delta）；或 mutation 链陈旧主键数 / live 文档数 `>= max_delta_ratio`（`live_docs > 0`，`live_docs` 取当前 commit 全部 split 的 `num_docs` 之和；覆盖删除/空文本等不产生 delta 文档的历史）。压缩在写触发的下一次维护构建中完成，无需等定时任务。
- **`rebuild_mode=none`**：只关闭自动 compaction，不阻止 analyzer/header 变化、不完整或畸形 build-group、损坏/缺失 mutation 链、CDC 证明失效触发的修复性重建；非 CDC legacy 重叠 base 在 `none` 下保持追加、不自动修复。
- **显式重建**：`build_text_index(rebuild=True)`、`REINDEX TABLE`、`lakesoul_rebuild_index` 从活跃文件全量重建；CDC 表显式构建即使 `rebuild=False` 也全量重建。修改分词器/CDC change column 后，建议显式重建以立即生效（统一维护也会检测并重建）。
- **可见性**：健康 SQL 快路径通过覆盖证明/mutation 链在 top-k 前过滤旧版本；回退路径用精确校验过滤；旧索引项仍可能占用回退候选预算。Python 有序 scan 的 payload 投影回退校验；SQL pending-tail 见 §4.2；Python 有序 scan 在索引未追平时应等待维护追平或改用 SQL 有序查询。
- **严格递增快路径与 upsert 的关系**：严格递增快路径只改变新 split 的写入方式（跳过不必要的 `delete_term`），不改变跨 split 可见性；不能证明严格递增唯一的输入回退带 `delete_term` 的 upsert 模式。
- **物理删除**：旧 split 由构建后摊销 GC 和统一维护表级 sweep 在宽限期/lease 后删除；`gc_keep_generations` 控制保留代数。

## 7. 一致性与边界

- **对象存储提交顺序**：先上传完整 `.split`，再提交 catalog；上传失败不发布 catalog 条目。
- **并发构建**：同一列各 shard 默认并行（≤4 → 2 路、>4 → 3 路）；每 shard 独立 prefix/commit，CAS 冲突/panic 按 shard 隔离、整轮聚合报错，失败 shard 下一轮重试。查询按解析到的 commit 固定 split 集合；在途查询持有旧 commit/lease。
- **跨 shard 排序与 BM25 统计**：BM25 统计量在索引内按 shard 存储。普通查询（非显式 Tantivy 语法）的 SQL 以及多 bucket 的 Python 有序/分数查询、Daft 普通查询在查询时使用合并后的查询级 live 统计，与 SQL 的全局 top-k 语义一致；原生有序 scan 与 ES 网关在 mutation-backed shard 上默认使用 live 统计。单个 hash-bucket shard 内的多 split 在读取时合成为一个 shard 级 searcher；在 mutation-backed 或排除主键的 shard 上，plain 与 provider-aware 显式节点（term/phrase/boolean/boost）使用 live/排除感知统计，`PhrasePrefixQuery` 仍从 shard 级 inclusive searcher 语料打分（命中仍按 mutation/exclusion 过滤）；旧的 per-split 漂移已消除。显式 Tantivy 语法/查询期 analyzer 覆盖跨多个 hash bucket 时仍按设计保留 shard 本地统计（无跨 bucket 全局统计），因此可能与单一全局索引不同。底层 `PreparedTextIndex`/`search_splits` 原语仍可按 split 本地统计调用，但生产多 split shard 路径不再使用 per-split top-k 合并；跨 shard 查询级统计由上层传入或由网关自行合并。Daft 与 Python payload 路径走候选+校验，不享有 SQL 的宽投影/pending-tail 快路径。Python/Daft 的查询级统计合并要求每个参与 bucket 恰有一个文本 shard；不满足时回落 native 默认统计，跨 bucket 排序可能因 shard 本地统计而不同（属于跨 bucket 设计边界，不是多 split 合并问题）。
- **快路径边界**：SQL 的 index-only/宽投影/pending-tail 仅适用于未分区、单主键、普通查询、`ORDER BY text_score DESC` 的特定形状；残余谓词、非 `text_score` 排序、仅过滤 pending bucket、`LIMIT+OFFSET >10,000` 按设计回退，SQL 分区查询走精确校验路径。Python 有序 scan 仅窄投影走 index-only；payload 投影回退校验；索引未追平时应等待维护追平或使用 SQL。快路径的 tie 截断顺序可能与全量精确排序不同，但 set/recall/质量指标一致。
- **证明与时间旅行**：CDC 证明绑定 change column、活动文件与 commit snapshot；修改属性、活动文件重写、旧格式/其他 change column、活动文件与索引不一致的时间旅行快照都会使证明失效并回退校验；全删除的 CDC 全量重建发布覆盖空 split，使快路径返回空。`cdc_delta` 与 `cdc_visibility_complete` 互斥。
- **格式独立性**：`.split` 是自包含对象，只依赖通用 `object_store` 接口；文本索引不要求表数据是 Parquet 或 Vortex，也不依赖 MinIO 等某个对象存储实现。
- **PK locator 与 ES 候选回表**：`LAKESOUL_INDEX_SSD_BYTES > 0` 也会启用 PK locator，它使用同一个共享 L2 池。ES gateway 的候选行回表仍是 DataFusion 的 `pk IN (...)` 过滤；缓存启用时该 predicate 可走 PK locator 的随机行号 take，在 medium/large 表上会触碰大量 row chunks，可能比顺序扫描更慢。因此 locator 的 predicate 路径（`pk_locator.rs::try_build_key_inputs`）在 `key_count < 16` 时保持点查走索引路径，`key_count >= 16` 时仅当 `query_rows >= key_count * 100_000` 才使用 indexed take，否则回退 regular scan。secondary-index 候选路径保留较低的 `4,096 rows/key` 阈值；处理 lazy work unit 时用 `unit_count` 恢复 query-wide 行数估计。这是通用的行数/键数规则，不是 ES 专属逻辑，也与数据文件格式无关（Vortex 与 Parquet 共用同一判定，缓存本身不依赖任何一种格式）。该回退避免启用缓存后反而比顺序扫描更慢。
- **数据正确性**：索引是旁路派生数据；数据文件、commit、snapshot、MOR/CDC、time travel 语义不因文本索引改变。
- **冷启动与缓存**：进程重启会丢失 L1，首个查询需重新准备 reader；多 split shard 还会丢失缓存的 composed reader（Full 放置且准入通过时）。L2 若保留可只做 keyed container 校验 + mmap/open，不再下载/解包。L1 miss 时按精确 resolved commit 取读租约（即使随后命中 L2）；L3 miss 才支付一次下载和延迟的 2Q 异步填充（严格 2Q 下只在某个 L2-placed split 第二次逻辑 search 访问时填充，超过 L1 budget 的 split 也没有首次访问例外；单 split 缓存文件需 ≤ 共享 L2 预算一半才可缓存）。`LAKESOUL_CACHE=0` 会同时关闭 L1 与 L2。缓存按 L1 的 TinyLFU/LRU 和 L2 的共享字节 LRU 公平竞争，没有 per-kind 固定配额；text 的冷流量不会把 vector 热条目按固定优先级挤掉，但如果两类热集之和超过共享预算，需要扩容现有预算或分进程部署。当前 commit 准入还保证旧 commit 查询不会驱逐新 entry。重启后 `IndexDiskCache` 启动清理会删除超龄 `.tmp`（含残留 `.lock.tmp`）/超预算 untracked 文件，并把剩余本进程可见旧文件 adopt 进 LRU，使后续 fill 受共享预算约束、目录不会涨到约 2× capacity；但多进程仍各自计量，清理与查询并发时极端窗口可能重下；映射 L2 文件在进程内首次打开未变化文件时全量校验一次 CRC（之后同进程重载不重扫，文件重写会重新校验）。旧 T10 五数据集实测（L1=500MiB/L2=2GiB、真实 MinIO 四入口）显示热 L2 重启命中率 100%，但 8.8M 单 split 约 688.6–756.4MB > 500MiB L1 时旧实现冷启动会出现额外 L1 miss/重载（当时 Moka 可能暂存超预算 entry）。当前实现中首次 L3 加载仍把 heap payload 计入 L1，但 L1 对单 entry 有硬上限：超过 L1 预算的 entry 只服务当前查询、不会插入，因此每次访问都重载并记录 warning，也不会挤掉已驻留 entry。严格 2Q 下超预算 split 仍只在第二次逻辑 search 访问时触发 2Q 填充，填充完成后只丢弃该 split 的 heap entry、下一次查询从 L2 重新打开更小的 mmap entry（例如约 688 MB 的单 split 在 L1=500MiB、L2=2GiB 下重开为约 133 KiB heap）并可进入 L1；若 P/S/U 规划器覆盖不足 shard 字节的 1/8，loader 直接走 uncached 路径，与 cache-off 同速（租约语义不变）。L1 预算仍应至少覆盖热 shard 或切分 shard；2026-12-30 在 Phase 1 之前的代码上已对五个数据集全部重跑缓存大小矩阵（T10-6）：默认 L1=500MiB/L2=2GiB 下 native/SQL/PG 提升 SciFact 1.66–1.89×、TREC-COVID 2.32–5.04×、T2Retrieval 12.54–17.69×、MS MARCO 23.43–43.10×、mMARCO-zh 36.43–65.50×；可缓存配置全部 >1×，两层都放不下时与 off 同速（0.95–1.04×）。旧 T10 五数据集与 T10-5 SciFact 复测均为历史缓存构建结果。读时合成前的 Phase 1 多 split 实测（64MiB 目标）为历史结果；读时 shard 合成（2026-12-31）在降低 split target 的配置下（SciFact 128KiB；TREC-COVID/T2Retrieval 8MiB；MS MARCO 1M 16MiB）测得：TREC-COVID（171k，9 splits）热缓存 QPS 约 942（单 split 481）、T2Retrieval（118k，21 splits）约 551、MS MARCO 1M（9 splits）约 667；SciFact 39 splits exact top-k recall 0.9982，plain qrels 与单索引一致（Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10 0.6611）。详见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)。
- **维护资源与并发**：并行维护以更高峰值 RSS 换取维护吞吐（2026-12 下旬本地实测 4/8/16/32 bucket 峰值 RSS 最坏 +8.5%，在 10% 约束内）；维护与查询/写入并发时，pending-tail 查询与 catch-up 可能争用 CPU/IO，尾延迟会上升（同轮门禁中并发场景 p50 约 +19%、p99 为 1.66–2.43×）。`LAKESOUL_TEXT_MAINT_JOBS`/`LAKESOUL_TEXT_MAINT_TRACE` 仅为内部诊断，不是用户调参项。
- **查询门禁并非全绿**：2026-12 下旬本地门禁中，h8b 的 p99 尾部、clean multi-split 与宽投影的边界差异尚未完全归因；冷启动（新 generation/清空 split cache）无收益，`ms4b` 冷启动仍慢于 baseline；并发维护/写入与 pending-tail 查询重叠的尾延迟上升是真实代价；filter-only pending bucket 仍整桶精确扫描。这些是已量化的残余，不是全量通过。
- **已知残余**：filter-only pending bucket 仍整桶精确扫描；显式语法跨 shard 全局统计未实现；L1/L2 无 per-kind 配额，text 与 vector 在共享池中按 TinyLFU/共享 LRU 竞争，热集同时超出预算时需要扩容或分进程；L2 缓存容量、启动清理/adopt 与进程内 fill 去重均按进程计算，多进程共享目录不共享计量；跨进程 fill 用 `.lock.tmp` 协调（O_EXCL、10 分钟 stale 接管、已有本 key 有效文件复用、他人 key 文件保留），但冷 miss 仍可能多进程各下载一次、stale 接管存在 TOCTOU、多进程 LRU 仍不共享；清理与查询并发时极端窗口可能重新下载；旧 commit/L2 mapping 滞留受 L1 LRU 与 4096 mapping 上限约束（`lakesoul_text_split_live_mappings` 观测），无 TTL 清理；映射 L2 文件在进程内首次打开未变化文件时全量校验一次 CRC（按 path+len+mtime 指纹，同进程重载不重扫；验证后被外部篡改且保持长度/mtime 不会再次发现），直接 `SplitBundle` API 仍可在文件首次访问时懒校验；统计缓存按每 shard 固定 128 KiB 预留；L1 指标已按 kind 拆分（text/vector/unknown）但无 namespace 维度；Python/Daft 用文本懒租约、向量保持 pinned checked lease，维护构建器 base open 不取 lease；`RetrievalSnapshot` 边界未接入 hybrid 查询计划；真实云 S3、跨机网络、PG 主备/网络分区、S3 长时间 5xx 与 ES 网关查询延迟基线未验证（T9 在五个数据集上验证了 ES 网关追平/压缩前后的结果一致与端到端延迟，但 8.8M 为 20/50 条采样、未做并发/混合负载）；旧格式/其他 change column 的 split 仍回退校验，需显式重建；ES 网关与原生 BM25 的评分公式/IDF 口径不同，不要求分数或逐条顺序相等。生产上线前应按自身数据量、并发与查询形状复测。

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
- **跨数据集边界（读时 shard 合成前历史结果）**：TREC-COVID 的 `native`/`sql`/`pg_endpoint` 在 CDC 后与 compaction 后之间有 10/50 条查询的 top-10 顺序变化（top-10 集合 49/50、top-100 集合 47/50 相同），`nDCG@10` 从 0.5677 变为 0.5681；mMARCO 的集合与 nDCG 相同，仅 top-10/top-100 顺序因并列/微浮点差异分别为 49/50 与 37/50；SciFact、T2Retrieval、MS MARCO 逐查询完全一致。当时 TREC-COVID 的顺序差异来自 CDC 后按 base/delta 多 split 分别取候选再按 live 统计全局重排，与 compaction 后单 split 全量排序存在候选预算相关的小幅差异；读时合成后同一 shard 内不再有 per-split 候选截断。mMARCO 的差异仅是近乎相等分数的 tie 顺序，无候选丢失。排序统计口径均与 live 语料一致，不是陈旧文档可见性错误（标记/哨兵全部通过）。
- **结果说明**：普通查询在 mutation-backed shard 上使用 live 统计后，CDC 增量追平与 compaction 后的 BM25 统计口径一致。读时 shard 合成前的多 split 候选预算曾让 `native`/`sql`/`pg_endpoint` 的 top-k 顺序与单 split 全量排序有少量差异（T9 的 TREC-COVID 10/50、mMARCO tie 顺序 49/50 与 37/50；SciFact、T2Retrieval、MS MARCO 无差异）；当前同一 shard 内的多 split 在读取时合成，不再有该 per-split 候选差异。跨多个 hash bucket 的显式语法仍按设计保留 shard 本地统计，因此不在此一致性承诺内。ES 网关因对候选做全量校验与重打分，在 T9 中两阶段完全一致，但与原生 BM25 评分口径不同。
- **性能边界**：T9 还观测到 CDC 后 live 统计在 8.84M 语料上成本显著——MS MARCO 的 `native`/`sql`/`pg_endpoint` p50 从约 30–34 ms 升至约 1.4 s、QPS 从约 26–28 降至约 0.7；mMARCO 从约 20–27 ms 升至约 1.04–1.05 s、QPS 约 1.0，逐查询 34 ms–2.5 s，随词项 postings 规模变化；三入口 p50 几乎相同，说明是共同的 live 统计计算成本。compaction 后 mutation 为空、直接使用索引内统计，MS MARCO 恢复至约 30–36 ms，mMARCO 恢复至约 21–25 ms。上述 T9 数据测于共享缓存改造之前；缓存改造实现的是 L1/L2 检索缓存、2Q 填充、统计缓存和 metadata 批量解析，T9 的 live 统计数据仍是改造前基线；初始单 split 的共享缓存 QPS/命中率实测见 [Benchmarks T10](benchmarks.md#t10--2026-12-共享缓存-qps-与命中率实测minio-四入口)（五数据集 T10 测于旧实现；2026-12-30 在 Phase 1 之前的代码上已对五个数据集全部重跑缓存大小矩阵，见 T10-6；旧 T10 与 T10-5 为历史缓存构建结果；Phase 1 多 split 实测见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)；冷启动机制以当前实现说明为准）。

完整数据、复现口径与残余项见 [Benchmarks](benchmarks.md) 的 T9 一节。
