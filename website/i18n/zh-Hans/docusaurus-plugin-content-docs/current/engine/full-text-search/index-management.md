---
sidebar_position: 7
sidebar_label: 索引管理
---

# 文本索引管理

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

文本索引可以用 Python SDK 或 PostgreSQL DDL 声明。索引存放在表路径下，写入只提交数据，由统一维护进程（或显式构建）之后更新索引。

## 声明索引

```python
catalog.create_table(
    name="documents",
    path="s3://my-bucket/warehouse/documents",
    schema=documents_schema,
    primary_keys=["id"],
    text_index=[{
        "column": "body",
        "tokenizer": "jieba",
        "with_positions": True,
    }],
)
```

| 键 | 默认值 | 含义 |
| --- | --- | --- |
| `column` | 必填 | `Utf8` / `LargeUtf8` / `Utf8View` 列 |
| `tokenizer` | `jieba` | `jieba`、`default`、`en_stem`、`whitespace`、`raw` |
| `with_positions` | `True` | 存储位置，用于短语查询 |
| `stored` | `False` | 在索引里存原文 |
| `rebuild_mode` | `auto` | `auto` 或 `none`；`none` 只关闭自动 compaction，必要修复仍会重建 |
| `max_delta_ratio` | `1.0` | compaction 阈值：delta/base 文档比 `>` 该值，或 mutation 陈旧主键数/live 文档数 `>=` 该值（`live_docs` 为当前 commit 全部 split 文档数之和） |

表需要单个 `Int64` 或 `UInt64` 主键。配置存在表属性 `text_index_columns` 上；写入只提交数据，由统一的 `lakesoul index_maintenance` 进程（或显式构建）在之后更新索引。字段含义与默认值见[配置](configuration.md)。

## 构建或重建

```python
from lakesoul.text_index import build_table_text_index

build_table_text_index(
    table_name="documents",
    namespace="default",
    text_column="body",
    tokenizer="jieba",
)
```

按分区：

```python
from lakesoul.text_index import build_partition_text_index

build_partition_text_index(
    table_name="documents",
    namespace="default",
    partition_desc="range=2026-01-01",
    text_column="body",
    tokenizer="jieba",
)
```

`rebuild=True` 会从活跃数据文件重建每个 shard。模块级入口的 `store_config` 接受对象存储凭证；省略时默认按本地存储处理，对象存储表请显式传入，或使用自动读取表的对象存储配置的 `table.build_text_index()`。

**显式构建与自动维护的区别**：统一维护进程在 CDC base 证明有效时可以做增量追平（追加 `cdc_delta` split + mutation 链）；Python `build_text_index()`、`build_table_text_index()`、`build_partition_text_index()` 以及 SQL 的 `REINDEX TABLE`/`lakesoul_rebuild_index` 对 CDC 表始终从活跃数据文件全量重建，即使 `rebuild=False` 也会被提升为全量重建。`rebuild_mode=none` 不影响显式构建对 CDC 的全量语义。

## SQL 入口（PostgreSQL 端点）

在 PostgreSQL 端点可以用 SQL 声明和重建文本索引（前三种声明方式按需任选其一）：

```sql
-- 建表时声明
CREATE TABLE docs (
  id   bigint primary key,
  body text
) WITH (text_index_columns = '[{"column":"body"}]');

-- 已有表声明（只更新属性，不在 DDL 内同步构建）
ALTER TABLE docs SET (text_index_columns = '[{"column":"body"}]');

-- 也可用 CREATE INDEX 声明；USING gin 是文本索引，也接受 bm25/text 拼写
CREATE INDEX docs_body_idx ON docs USING gin (body);

-- 显式全量重建
REINDEX TABLE docs;
SELECT lakesoul_rebuild_index('docs', 'text');   -- all | vector | text
```

- `CREATE INDEX ... USING gin (body)` 声明文本索引（`USING bm25`/`text` 也可）；与向量索引共用 DDL，索引由 `(table, kind, column)` 标识。PostgreSQL 创建的索引名会写入声明项，因此支持 `REINDEX INDEX name` 与 `DROP INDEX name`；由 Spark/Flink/Python 创建的无名声明在 PG 中通常按 `<table>_<column>_idx` 名称呈现（冲突时追加序号）。`DROP INDEX` 会删除声明并清理索引数据（向量索引也可用 `lakesoul_drop_vector_index` 删除）；事务内 `DROP INDEX`、`DROP INDEX ... ON table`、`REINDEX SCHEMA/DATABASE` 以及 IVM 管理表上的 `DROP INDEX`/`REINDEX INDEX` 会被拒绝。
- 在显式设置 `index_maintenance = 'deferred'` 的表上，`CREATE INDEX` 只保存声明，由统一维护进程构建；在默认（未设置）或 `off` 的表上，`CREATE INDEX` 会在返回前同步构建已有数据。自动维护则把未设置与 `deferred` 等价，只有 `off` 关闭。
- `ALTER TABLE ... SET (text_index_columns = ...)` 只声明/替换属性；若表开启自动维护，随后由统一维护追平，否则（或需立即生效时）用 `REINDEX TABLE` 显式构建。`REINDEX TABLE` 重建表上全部已声明索引，`REINDEX INDEX name` 只重建指定索引；`lakesoul_rebuild_index` 可指定 `all`/`vector`/`text`。这些都是同步显式入口，不属于写路径。
- 完整 DDL 兼容性、`index_maintenance` 语义、队列/租约与 Helm/部署选项见 [PostgreSQL 索引 DDL](../postgres/index-ddl.md) 和 [后台索引维护](../postgres/index-ddl.md#后台索引维护)。

## Shard 与维护

- 索引按 `(partition_desc, hash_bucket_id)` 切分 shard；每个 split 是 `LSTX v1` 不可变 bundle。写入路径不构建索引：数据文件提交后先作为 pending 活动文件存在；未覆盖的文件不会出现在索引候选中，查询按路径回退（SQL 有序普通查询可使用 pending-tail 混合，见[架构](architecture.md)）。
- 查询读取全部 resolved commit 的 split；多 split shard 在读取时将所有 split segment 合成为一个 shard 级 Tantivy searcher（单 split 路径不变），返回 shard 级候选后跨 shard 按主键合并候选并回表校验。text 与 vector 共用进程内 Moka shard cache（L1，TinyLFU 准入）和共享 `IndexDiskCache`（L2，`<LAKESOUL_CACHE_PATH>/index-cache` 的 `text` namespace）；L2 命中先校验 keyed `LSXC` 缓存文件（完整 key、payload 长度、文件长度）再通过只读 `SplitBundle` 打开，不解包；≤1 MiB payload 堆读并每次校验每文件 CRC；更大映射 payload 在进程内首次打开某个未变化文件时全量校验一次 CRC（按 path+len+mtime 指纹，之后同进程重载不重扫，文件重写会重新校验；校验失败走 invalidate + L3），低层 `SplitBundle` API 仍可在文件首次访问时懒校验；映射数量受每进程 4096 上限约束且淘汰只 unlink，不会耗尽进程地址空间；`lakesoul_text_split_live_mappings` 报告上次缓存 shard 打开时采样的 split-bundle mmap 数量，旧 commit/L2 mapping 滞留受 L1 LRU 与该上限约束且无 TTL 清理。L1 复用单 split 的 prepared reader/PK fast-field 列，或 Full 放置且 L1 准入通过时的多 split composed reader；多 split split entry 只保留不可变 `SplitBundle`，未准入时放置仍为 Full、split entry 继续缓存，但查询构建 transient composed reader。同一 view snapshot 上，保留 composed reader 时并发冷构建共享一个 reader；未保留时每查询构建 transient reader；composed reader 在 L2 填充/L1 重开导致 bundle 分配变化时重建并释放。SQL、ES 网关与 Python/Daft 注入 lazy `IndexLeaseProvider`，L1 命中跳过租约、L1 miss 在缓存 loader 内按精确 resolved commit 取租约（Python/Daft 用 `resolve_text_index_shards` 解析文本 commit，L1 miss 时经 `CatalogTextLeaseProvider` 懒取租约，向量保持 pinned checked lease；维护构建器 base open 不取租约）。
- 统一维护：`lakesoul index_maintenance` 是自动维护的唯一入口（文本 + 向量 + 文本/向量 GC）。长驻模式持续消费；`--once` 执行一轮有限认领后退出；`--table-id` 限定表；`--stats` 打印向量维护状态；`--object-store-options <FILE>` 指定对象存储配置。文本补建通过持久化 `public.text_maintenance_queue`（4.1 元数据迁移 `V4000001`）按列目标认领，带租约与退避，多个维护进程不会重复认领；数据库未安装该表时回退旧的 deferred 扫描与 `maintenance.lease`。RBAC 部署中，worker 必须以元数据表 owner（或等价 owner 角色）连接，因为该队列仅限 owner；`BYPASSRLS` 服务角色可以发布向量元数据，但不能读写文本队列。见[工作空间与 RBAC](../../operations/workspace-and-rbac.md#索引元数据与向量维护)。
- 部署：PG 端点 `pg_endpoint --index-maintenance-executor local|external|off`（默认 `local`，监督一个子进程）；ES 网关 `index_maintenance_executor = "local" | "external" | "off"`（默认 `local`，监督同一个 `lakesoul index_maintenance` 子命令；`external` 由独立 Deployment 运行；`off` 关闭自动追平）。`index_build` 接受 `deferred`，并将 `inline` 作为 `deferred` 的别名（二者均为 deferred-only）；`index_build_interval_secs` 已忽略。
- 增量与 compaction：非 CDC 表默认追加 delta split；主键重叠的 upsert 在 base 可证明（clean chain/单个受信快照）或已有合法 mutation 链时，同时写 mutation 侧车/链（查询在 top-k 前过滤陈旧项）。CDC 表在 base 证明有效时追加 `cdc_delta` split，并把被触及的全部主键（含墓碑）写入 mutation 链；`cdc_delta` 与 `cdc_visibility_complete` 互斥。
- 查询统计：普通查询（非显式 Tantivy 语法）在 mutation-backed shard 上使用 live 统计——SQL 以及多 bucket 的 Python/Daft 查询由上层合并查询级 live 统计（Python/Daft 要求每个 bucket 恰有一个文本 shard，否则回落 native 默认统计）；原生有序 scan 默认使用 shard 内 live 统计，mutation-free shard 使用合成后的 shard 级统计；ES 网关在候选检索与语料级重打分两个阶段都使用 live 统计（重打分前合并各 shard 与尾部统计）。单个 hash-bucket shard 内的多 split 在读取时合成；在 mutation-backed 或排除主键的 shard 上，plain 与显式 term/phrase/boolean/boost 节点使用调用方传入或内部计算的 shard 级 live/排除感知统计，消除这些节点在 compaction 前后的分数漂移；`PhrasePrefixQuery` 仍从 shard 级 inclusive searcher 语料打分（命中仍过滤）；旧的 per-split 漂移已消除。显式 Tantivy 语法跨多个 hash bucket 时按设计保留 shard 本地统计（无跨 bucket 全局统计）。因此同一引擎在 CDC 增量追平后与 compaction 后的普通查询使用同一套 live 语料统计；T9 中 CDC 后多 split 分别取候选再全局重排与 compaction 后单 split 全量排序的少量顺序差异属于读时合成前的历史结果（TREC-COVID top-10 顺序 40/50、top-10 集合 49/50、top-100 集合 47/50；mMARCO 的 top-10/top-100 集合与 nDCG 相同，仅并列/微浮点导致顺序为 49/50 与 37/50；SciFact 300/300、T2Retrieval 100/100、MS MARCO 50/50 无差异）。ES 网关与原生 BM25 的评分公式/IDF 口径不同，不要求两者顺序相等，但 T9 中 ES 在全部五个数据集上追平后与 compaction 后逐查询完全一致。CDC 后 live 统计在 8.84M 语料上成本显著（MS MARCO 三入口 p50 约 1.4 s、mMARCO 约 1.04–1.05 s；compaction 后分别恢复约 30–36 ms 与 21–25 ms）；缓存改造已为每个 shard snapshot 增加有界 inclusive/live 统计缓存（Moka LRU + single-flight；`live_base` 为独立 Moka(1) 单飞；错误保留 `Arc<TextError>`；>32 个查询词项、任一词项 >1KiB 或总词项字节 >8KiB 不缓存），但查询级/跨 shard live 统计仍需按查询词计算，上述 T9 数值是缓存改造前的基线（详见[架构 §8](architecture.md#8-性能复测)与 [Benchmark](benchmarks.md) 的 T9 一节）；初始单 split 的共享缓存实测另见 T10：2026-12-29 的早期缓存实现矩阵与 2026-12-30 的 SciFact 单集复测（T10-5）均为历史缓存构建结果；2026-12-30 在 Phase 1 之前的代码上已对五个数据集全部重跑缓存大小矩阵（T10-6）：默认 L1=500MiB/L2=2GiB 下 native/SQL/PG 提升 SciFact 1.66–1.89×、TREC-COVID 2.32–5.04×、T2Retrieval 12.54–17.69×、MS MARCO 23.43–43.10×、mMARCO-zh 36.43–65.50×，ES 在所有可缓存配置上均提升（1.08–3.33×；默认冷 L2 1.10–3.25×），在上述基线中不可缓存配置为 off 的 0.95–1.04×；详见 [Benchmarks T10-6](benchmarks.md#t10-6-最终代码五数据集缓存大小实测2026-12-30)。读时合成前的 Phase 1 多 split 实测（64MiB 目标）为历史结果；读时 shard 合成（2026-12-31）后，TREC-COVID（171k，9 splits）热缓存 QPS 约 942（单 split 481）、T2Retrieval（118k，21 splits）约 551、MS MARCO 1M（9 splits）约 667；SciFact 39 splits exact top-k recall 0.9982，plain qrels 与单索引一致（0.7909/0.6978/0.6611）。详见[缓存设计 §9.3](cache-design.md#93-缓存粒度与后续方向)。
- 以下任一情况会从 shard 全部活动文件重建：
  - 新 shard 或缺少可读 commit（首次构建/修复）；
  - analyzer/header 与表属性不一致（即使 `rebuild_mode=none`）；
  - build-group 布局不完整或格式错误（任何模式下都会修复）；
  - CDC base 证明失效（旧格式、change column 不匹配、活动文件重写、时间旅行快照不匹配等）或 mutation 链损坏/缺失；非 CDC 的重叠/legacy base 在 `auto` 下修复；
  - `auto` compaction：`(total_docs - base_docs) / base_docs > max_delta_ratio`（`base_docs > 0`），或 mutation 链陈旧主键数 / live 文档数 `>= max_delta_ratio`（`live_docs > 0`，取当前 commit 全部 split 的 `num_docs` 之和）；
  - 显式 `rebuild=True`（非 CDC）或 CDC 表的显式构建（即使 `rebuild=False`；见上）。
- `rebuild_mode=none` 只禁用自动 compaction，不阻止 analyzer、不完整或畸形 build-group、损坏/缺失 mutation 链、CDC 证明失效触发的修复性重建；delta/base 与 mutation 陈旧比例条件不触发。**不要把它理解成“任何情况下都不重建”**。
- CDC 失败/空结果：维护按已配置文本列与受影响分区继续处理剩余工作，最后聚合报错；失败 shard 保留旧 split 并回退精确校验；未覆盖的新文件对 Python 有序 scan/Daft 不可见，SQL 满足条件时走 pending-tail 或精确扫描。全删除/零文档时：全量重建发布 `cdc_visibility_complete=true` 的覆盖空快照（快路径返回空，维护不再重复重建）；增量追平发布 `cdc_delta=true` 的空 split（文件覆盖仍精确）并记录 mutation keys。`auto` 下 CDC 增量追平不产生新的全量快照，除非触发 compaction、证明失效/链损坏或 analyzer/header 变化；显式构建仍为全量重建。
- 并行构建：同一文本列的各 shard 在独立 OS 线程（`text-maint-N`）上并行 resolve → 构建 → CAS 提交 → mutation 侧车 → GC；多个文本列之间顺序处理。默认并行度：shard 数 ≤4 → 2 路，>4 → 3 路，且不超过 shard 数；单 shard 串行。每 shard 独立 index prefix/commit；单 shard 的 CAS 冲突或构建 panic 被隔离并汇总为整轮错误，其他 shard 仍可提交，失败 shard 下一轮重试。2026-12 下旬本地基准（SciFact 2k、80 轮）4/8/16/32 bucket 中位加速 1.50×/1.88×/1.90×/2.01×，峰值 RSS 最坏 +8.5%（8 bucket，≤10% 约束内）；因此 4 bucket 保持 2 路。并行度不是表参数；`LAKESOUL_TEXT_MAINT_JOBS`/`LAKESOUL_TEXT_MAINT_TRACE` 仅供内部诊断。
- GC：旧 generation 的 split 在 `gc_grace_seconds`、读 lease 与 `gc_keep_generations` 约束下删除。构建后的摊销 GC 由 `LAKESOUL_INDEX_GC_EVERY` 控制；统一维护另做表级 sweep：长驻每 300 秒一次，`--once` 每轮必扫；跳过 `index_maintenance=off` 的表和 `gc_enabled=false` 的列；候选表来自元数据、shard 从索引 catalog 枚举，因此没有活动数据文件的表仍会 sweep；单 shard 失败只记录日志并继续。已删除表不再有 catalog 行，遗留对象需人工/对象存储生命周期回收。
- 提交与可见性：新索引 commit 原子切换；在途查询固定旧 commit；commit 准入保证旧 commit 查询不会驱逐已缓存的新 L1 entry。进程重启后 L1 丢失（含多 split 的 composed reader），首个查询需重新准备 reader；共享 L2（`<LAKESOUL_CACHE_PATH>/index-cache` 的 `text` namespace）若已有 split 缓存则只做 keyed container 校验 + mmap/open，不再解包。L1 miss 时按精确 resolved commit 取读租约（即使随后命中 L2）；L3 miss 才支付一次下载和延迟的 2Q 异步填充（严格 2Q 下只在同一 shard 第二次逻辑 search 访问时填充，没有 L1 budget 例外；所有 cacheable split 填充成功后，下一次查询从 L2 重新打开）。L1 对单 entry 有硬上限：超过 L1 预算的 entry 只服务当前查询、不会插入（记录 warning），因此每次访问都重载；L2 填充后重开的 mmap entry 则小得多（例如约 688 MB 单 split 在 L1=500MiB、L2=2GiB 下重开为约 133 KiB heap），可以进入 L1；若没有任何 split 能进入 L2 半预算且 shard 最小堆超过 L1，loader 会绕过缓存并在 split 层跳过 L2 lookup，以 cache-off 同速运行且租约语义不变。单 split 缓存文件长度（`20 + key.len() + split.file_size`）需 ≤ `LAKESOUL_INDEX_SSD_BYTES` 的一半才可缓存，超限 split 在 split 层跳过 L2 lookup（不打开/校验文件、不记 L2 miss）且永不写 L2；旧目录中超过当前一半上限的文件留在原处但不被 serve。L2 与 vector/PK 共用 `LAKESOUL_INDEX_SSD_BYTES` 预算和全局 LRU，没有 per-kind 固定配额；L2 容量、启动清理/adopt 与进程内 fill 去重均按进程计算：重启清理会 adopt 可见旧文件使后续 fill 受预算约束、目录不会涨到约 2× capacity，但多进程不协调淘汰且清理与查询并发时极端窗口可能重下；跨进程 fill 用 `.lock.tmp` 协调（O_EXCL、10 分钟 stale 接管、已有本 key 有效文件复用），冷 miss 仍可能多进程各下载一次且 LRU 计量不共享；映射 L2 文件在进程内首次打开未变化文件时全量校验一次 CRC（按 path+len+mtime 指纹，之后同进程重载不重扫；验证后被外部篡改且保持长度/mtime 不会再次发现）；`LAKESOUL_CACHE=0` 同时关闭 L1/L2。
- 构建器：从 shard 的 merge-on-read 行流读取并流式写入 Tantivy；输入主键严格递增且唯一时跳过逐文档 `delete_term`，否则回退通用 upsert 路径（同一输入中最后一条胜出）。split 的 `data_files` 记录本次覆盖的文件，CDC 还记录 `cdc_change_column`；`clean_chain` 只在非 CDC 严格递增/无重叠证明成立时为 true。
- 旧版本可能暂时留在旧 split 中。SQL 健康快路径通过覆盖证明/mutation 链在 top-k 前过滤陈旧项；回退路径仍可能让陈旧候选占用预算。`auto` 会按上述比例自动 compaction，频繁更新/删除时无需等待人工重建；`none` 或 legacy 索引则适合在维护窗口显式重建。
- 索引 bundle 是自包含的 `LSTX v1` 对象，只依赖通用 `object_store` 接口；上传按文件流式计算 CRC 并分块写入，不需要在内存中保存完整 bundle。它不依赖底层表使用 Parquet 还是 Vortex，也不依赖某个特定对象存储实现。

## 下一步

- [快速开始](quickstart.md)
- [API 参考](api.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [文本 SQL 参考](sql-reference.md)
- [PostgreSQL 索引 DDL](../postgres/index-ddl.md)
- [Benchmark](benchmarks.md)
