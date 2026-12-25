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
| 编排层 | `lakesoul-datafusion`（`text_index.rs`、planner、UDF、`LakeSoulTextSearchExec`） | 自动构建/重建、查询下推、候选预算、精确校验 |
| IO/缓存层 | `lakesoul-io/src/text/`、`index/cache.rs`、`index/gc.rs` | shard 构建、split 打开与缓存、候选过滤、校验流 |
| 检索引擎层 | `lakesoul-text` | Tantivy index、BM25 top-k、split 读写、精确文本匹配 |
| 存储/控制面 | 对象存储、PostgreSQL | 数据文件与 `.split` 对象；`index_shard`/`index_commit` 等元数据 |

`lakesoul-text` 刻意不依赖 `lakesoul-io` 或 metadata：它接收 `(u64 主键, 文本)` 行，生成一个自包含 split 对象，并可在 standalone 场景下打开、查询。IO 和 DataFusion 层负责把表文件、catalog commit、lease 和查询语义接起来。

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
- `bucket_id` 来自数据文件名，由建表时的 `hash_bucket_num` 决定（默认 1）。
- 每个 split 是一个不可变 Tantivy 索引，打包成**单个对象** `{split_id}.split`。一个 shard 可以有一个 base split 和多个 delta split。
- 数据文件中的记录只要覆盖在 split 的 `data_files` 中，就表示“该文件已被这个 split 索引”；新文件在索引追上之前不会出现在索引候选里（查询回退到数据行）。

### 2.2 Catalog 提交模型

文本索引和向量索引共用 PostgreSQL 的索引账本（`index_shard` / `index_commit` 等）：

- `index_shard` 标识 shard（`kind='text'`、`index_prefix`）；
- `index_commit` 记录每个 generation 的 `version`、`header`（包含 `TextIndexConfig` 等）和累计 `segments` 列表；
- **Delta**：同 generation 追加新的 split 到累计列表；
- **Rebuild**：新 generation，旧 commit 标记被取代并保留到 GC 宽限期结束；
- 提交由上层在 split 上传成功后执行；构建或上传统失败不会发布新 commit。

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
  └─ 写路径只提交数据文件（不构建、不压实索引）
       │
       └─ 统一维护 worker（lakesoul index_maintenance）或显式构建
            ├─ 按 (partition, bucket, column) 分组 pending/active 文件
            ├─ 决定 delta 构建或全量重建：
            │    ├─ CDC 表 → 从全部 active 文件重建受影响的 shard
            │    └─ delta/base 漂移超过 max_delta_ratio → 从全部 active 文件重建
            ├─ TextShardIndexBuilder（lakesoul-io）
            │    ├─ merge-on-read 行流（当前行版本，CDC 删除按配置过滤）
            │    ├─ 严格递增唯一主键？ → TextSplitWriter::StrictlyIncreasing
            │    │    否则回退 TextSplitMode::Upsert（delete-before-add）
            │    ├─ 本地 Tantivy 构建 → 强制单 segment（默认）
            │    └─ 流式 LSTX bundle → 通用 object_store multipart 上传
            ├─ IndexCatalog commit（Delta 或 Rebuild）
            └─ 成功提交后按配置触发尽力而为的 GC
```

关键点：

- **Build 输入是 merge-on-read 输出**。同一主键的多个物理版本在进入 builder 前已按当前可见行合并。CDC 表走 CDC-aware reader（过滤 delete 墓碑）并强制从全部活动文件重建整个 shard，因此生成的单个 split 记录 `cdc_visibility_complete = true`、构建时使用的准确 `cdc_change_column`，且 `data_files` 覆盖完整活动快照。CDC 重建没有任何可索引文档时（例如全表删除）仍会发布一个携带该证明的空 split，避免 shard 被视为永久 pending。
- **严格递增快路径**：输入主键严格递增且唯一时，新 split 不可能被同一输入内的旧版本覆盖，因此跳过每篇文档的 `delete_term`。顺序不满足或出现重复主键时，builder 立即丢弃临时索引并回退通用 upsert 路径；后者保留“同一输入中最后一条胜出”的语义。
- **流式处理**：builder 从 `stream_shard_batches` 逐批读取 Arrow batch，按批提取 `(pk, text)` 并写入 Tantivy，不再一次加载整个 shard 的 RecordBatch 和字符串。
- **流式打包**：LSTX 文件按文件顺序读取并在读取时计算 CRC，通过 `object_store` multipart 以固定大小分块上传；内存中不会保留两份完整索引。
- **Rebuild 覆盖范围**：`auto` 模式按漂移阈值从 shard 的全部活跃数据文件重建；非 CDC 表的 `none` 模式只追加 delta；手动 `build_text_index(rebuild=True)` 走同一重建路径。CDC 表每次维护追平都从完整活动文件重建受影响的 `(partition, bucket)` shard（自动维护只重建写到的 shard，每个被选 shard 仍读取其全部活动文件；显式 `build_text_index` 重建全部 shard，delta split 无法撤回旧版本/删除墓碑）；旧格式、增量 CDC 索引或 `cdc_change_column` 与当前表属性不一致的 CDC split 在重建前不会进入快路径。
- **失败处理**：索引构建由后台 worker（或显式构建）执行，数据写入不等待、也不因索引失败而回滚。构建或索引提交失败不会删除已提交的湖仓数据文件，旧索引仍可供读取；worker 按退避重试并尝试其余受影响的 partition 与已配置文本列，最后汇总全部失败；失败 shard 保留旧 split 并在重建成功前回退精确校验。

## 4. 查询数据流

```text
SQL / scan / Daft
  │
  ├─ 解析 text_index_columns 和当前 catalog commit
  ├─ 读取或加载 split（SplitCache → 本地文件 → Tantivy Index）
  ├─ PreparedTextIndex：缓存 searcher snapshot + 每 segment 的主键列
  ├─ 每个 split：分析查询 → TopDocs（BM25）→ 主键物化
  ├─ 按主键合并候选（保留最高分）
  ├─ 注入候选主键过滤条件
  ├─ 精确覆盖快路径（单 split 覆盖全部活动文件、CDC 表带 CDC 可见性证明且 change column 匹配、配置一致、仅 PK/score、无 mutation）→ 直接返回候选与分数（可能为空）
  └─ 其他场景：读取当前行（merge-on-read / CDC 后）→ 精确校验 → 返回真实命中行
```

### 4.1 入口差异

- **Scan API**：默认是低层候选接口：每个 bucket 的 reader 取 `text_search_top_k` 个候选，结果上限约为 `top_k × shard 数`，不保证全局顺序。设置 `text_search_order_by=true` + `text_search_limit=k` 后，Python 层在候选上按 `max(10 × k, 100)` 每 bucket 预算收集、按 BM25 分数降序（同分按主键升序）排序并截断到 `k`，返回与 DataFusion SQL `LIMIT k` 一致的全局 top-k；请求 `text_search_scores=true` 时额外返回 `__lakesoul_text_score`。
- **Daft `text_search`**：如上取每 bucket 候选（默认按 `max(top_k × 3, 16)` 过取），在 Daft 中按分数全局排序并截断到 `top_k`。
- **SQL**：`text_match` + 有限 `LIMIT` 下推为 `LakeSoulTextSearchExec`；它按 bucket 读取索引，默认候选数为 `max(10 × LIMIT, 100)`，再由扫描上的精确谓词/校验过滤。`ORDER BY text_score(...) DESC` 启用按分数返回；`text_score` 可以投影。精确的单一 `text_match` 有序查询会在逻辑优化阶段改写为表配置 analyzer 并去掉重复的 `FilterExec`；仅投影 PK/score 且满足 §4.2 快路径条件时直接使用 index-only 结果，否则回退精确校验。
- **ES 兼容网关**：使用同一套底层索引和精确校验，对外提供 Elasticsearch 风格 `_search`；细节见[网关文档](../../connectors/elasticsearch-gateway.md)。

### 4.2 精确校验

索引只返回**可能命中**的主键，索引中的文本可能是旧版本：

```text
候选主键 → 当前行（merge-on-read + CDC 墓碑过滤）
         → matching_ids(config, rows, query)
              普通 OR 查询：复用 analyzer 直接做词项匹配
              显式 Tantivy 语法：保留原 QueryParser 语义
         → 丢弃不匹配/已删除的行，保留候选 BM25 分数
```

对于**精确覆盖**的查询（单个 split 的 `data_files` 恰好覆盖当前 bucket 全部活动文件、索引 header/analyzer 一致、只投影 PK/score、无待应用 mutation、无额外过滤），reader 直接返回索引候选 PK 与分数，跳过上面的回表和校验。SQL 中投影 `text_score(...)` 会把文本列带进 scan 投影，因此 SQL 分数查询走精确校验；Python 有序 scan 只投影主键与 `__lakesoul_text_score` 时满足条件。CDC 表还要求 split 带有 CDC 可见性构建证明（`cdc_visibility_complete`）且记录的 `cdc_change_column` 与当前表/查询一致，该证明只由“走 CDC-aware reader、从全部活动文件重建”产生。覆盖空 split 仍构成精确覆盖证明，因此全删除 shard 走快路径并返回空。旧 CDC 索引、用其他 change column 构建的 split、多 split/增量索引、活动文件集合与 split 覆盖不一致的快照、以及任何没有证明的构建都会自动回退。分区表的 SQL scan 会物化分区列并尊重投影，目前仍走精确校验路径；Python 有序 scan 仍可按分区使用精确覆盖快路径。

因此：

- 已更新为不再匹配的文本、空文本或已删除的行不会出现在结果中；
- 精确性指的是“候选行的匹配判定”；若一个 shard 长期未 compact，旧索引项仍可能占用 top-k/候选预算，导致真正的新行进入不了候选集。大量更新后应执行 rebuild/compaction；
- 精确校验会增加每批候选的 CPU 开销；SQL 在残余 `text_match` 已由索引校验承担时去掉重复 `FilterExec`，请求分数时仍保留校验（除非命中精确覆盖快路径）。

### 4.3 查询热路径

旧实现会在**每个 top-k 命中**上重新调用 `fast_fields().u64(PK_FIELD)`；在 8.84M 文档上每次约 0.51–0.53 ms，是此前大集 p50 的主要来源。现在：

- `PreparedTextIndex` 在打开 split 时固定 `IndexReader`/`Searcher` 快照，并按 segment 缓存 `Column<u64>`；
- 命中循环只按 `DocId` 读取主键；
- 生产 `CachedTextShard` 直接缓存 prepared split；
- `search_index` 兼容入口也只在每次查询开始时打开一次列。

## 5. 缓存机制

文本索引有**进程内 shard 缓存**和**本地 split 文件缓存**两层，对象存储是唯一事实来源。

### 5.1 进程内 shard 缓存

- 实现：`lakesoul-io/src/index/cache.rs`（Moka LRU，按字节预算）；
- 键：`(kind, store identity, index_prefix)`，值同时记录解析时的 `commit_id`；
- 值：`CachedTextShard { commit_id, indexes, prepared, bytes }`；同一 commit 的查询复用已打开的 Tantivy 和 prepared reader/PK 列；
- 失效：resolve 到新的 commit（delta/rebuild）时，旧 entry 不再命中；新查询加载新 split；
- 容量：沿用统一 index cache 的自适应内存预算；`LAKESOUL_CACHE=0` 会关闭进程内 index cache（同时关闭统一磁盘缓存层）；未设置时按默认预算启用；
- 命中/未命中/淘汰可通过指标 `lakesoul_index_cache_hits_total`、`lakesoul_index_cache_misses_total`、`lakesoul_index_cache_evictions_total` 观察。

### 5.2 本地 split 文件缓存（`SplitCache`）

- 路径：`{root}/{sanitized_index_prefix}/{split_id}/`；
- 默认根目录：`LAKESOUL_TEXT_SPLIT_CACHE_DIR`，未设置时为系统临时目录下的 `lakesoul_text_split_cache`；
- 首次打开：从对象存储读取 `{split_id}.split`，校验 `file_size`、header、footer 和每个文件 CRC，解包到临时目录后原子 rename 到缓存目录；
- 后续打开：若 `meta.json` 存在则直接 `Index::open_in_dir` 复用 mmap 文件；
- 本地缓存不包含 commit 生成逻辑；更新的 split 使用新的随机 `split_id`，不会覆盖旧目录。旧目录由部署方按缓存清理策略回收。

一次打开成本 = 下载/解包/校验/打开 Tantivy；查询阶段不再访问 MinIO，除非发生了新的 `SplitCache::open` 或进程内 shard cache miss。进程重启后的首个查询需要重新物化（若使用临时目录）并重新准备 reader。

### 5.3 缓存与租约/GC 的关系

- 删除旧 generation 前，catalog GC 会检查读 lease 和 `gc_grace_seconds` 宽限期，避免删除正在被查询读取的对象；
- 本地 `SplitCache` 目录可以保留旧 split 文件，但查询只依赖当前已解析的 catalog commit；
- 压缩（rebuild）产生新 generation 后，旧 split 不会立即删除；读者持有的 lease 过期且宽限期结束后才回收。

## 6. Upsert 与 compaction

- **Delta 追加**：每次写入只为新文件追加新 split；旧 split 中的旧版本仍然存在。
- **精确校验**保证查询不返回过期候选；旧条目仍可能占候选预算。
- **自动 compaction**：默认 `rebuild_mode=auto`、`max_delta_ratio=1.0`。当 `(total_docs - base_docs) / base_docs > max_delta_ratio`（base 为当前 generation 的第一个 split）时，从 shard 的全部活跃数据文件重建一个新 split，发布新 generation。
- **手动重建**：`build_text_index(rebuild=True)` / `build_table_text_index(..., rebuild=True)` 强制从活跃文件重建；修改分词的场景也需要重建。
- **物理删除**：旧 split 由 GC 在宽限期和 lease 结束后删除；`rebuild_mode=none` 只追加 delta，不自动压缩。
- **严格递增快路径与 upsert 的关系**：快路径只改变新 split 的写入方式（省略不必要的 delete），不改变跨 split 的可见性规则；任何不能被证明为严格递增唯一的输入都会回退到带 `delete_term` 的 upsert 模式。

## 7. 一致性与边界

- **对象存储提交顺序**：先上传完整 `.split` 对象，再提交 catalog；上传失败时不会发布 catalog 条目。
- **并发**：不同 shard 可以并行构建；同一 shard 的并发提交由 catalog 的 generation/version 机制协调；查询按解析到的 commit 固定 split 集合。
- **跨 shard 排序**：BM25 统计量按 split/shard 独立计算，跨 shard 合并是近似全局排序，不保证与单索引全语料 BM25 完全一致。
- **格式独立性**：`.split` 是自包含对象，只依赖通用 `object_store` 接口；文本索引不要求表数据是 Parquet 或 Vortex，也不依赖 MinIO 等某个对象存储实现。
- **数据正确性**：索引是旁路派生数据；数据文件、commit、snapshot、MOR/CDC 和 time travel 语义不因文本索引改变。

## 8. 性能复测

2026-12 在完整 BEIR 数据集、真实 MinIO 上的复测见 [Benchmark 的 T8 一节](benchmarks.md)。该节区分两层口径：

- **引擎级**（Rust `lakesoul-text` 直接查询 prepared split）：查询主键列复用使 MS MARCO p50 从 55.0 ms 降到 5.12 ms；流式构建和上传使构建峰值 RSS 从 15.8 GiB 降到 5.3 GiB；删除路径消融证明逐文档 `delete_term` 是此前构建时间和内存的主要来源。
- **端到端（index-only 快路径，查询修复后）**（Python SDK 写入 + `build_text_index`，Python 有序 scan / DataFusion SQL 查同一张表）：MS MARCO 数据写入 92.2 s、索引构建 94.1 s、构建峰值 RSS 6.20 GiB；top-100 查询 p50 为 Python scan 19.69 ms / DataFusion SQL 20.30 ms（100 条采样），两者结果集合与顺序一致。修复前同口径为 1,762 / 1,599 ms；旧成本来自 10× 候选过取、精确校验回表、SQL 残余谓词/投影问题与 Python 物化，而不是引擎内 BM25 打分本身。

完整数据、消融、采样口径与已知问题见 T8。
