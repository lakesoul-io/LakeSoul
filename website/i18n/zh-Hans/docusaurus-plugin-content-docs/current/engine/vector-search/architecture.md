---
sidebar_position: 4
sidebar_label: 架构与缓存
---

# 向量检索架构与缓存

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本文面向使用者和集成方，说明 LakeSoul 向量检索的**分层结构、数据布局、索引与查询执行方式，以及三级缓存（L1 内存 / L2 本地 SSD / L3 对象存储）**。查询接口见 [API 参考](api.md)，参数与缓存配置见[配置](configuration.md)，快速上手见[快速开始](quickstart.md)。

## 1. 系统分层与数据流

向量检索不是独立服务，而是 LakeSoul 表上的**旁路二级索引**：数据文件（Parquet / Vortex）和索引对象（`_vector_index/`）都放在表的对象存储上，元数据放在 PostgreSQL。索引只负责召回候选主键，最终行内容仍由表的 merge-on-read、CDC 删除墓碑和快照语义决定。

![LakeSoul 向量检索分层架构：接入层 → DataFusion 编排 → lakesoul-io 索引访问/缓存 → lakesoul-vector 检索引擎 → PostgreSQL/对象存储](./img/vector-search-architecture.zh.svg)

上图是完整的数据流：所有入口（Python、SQL、pgwire、native batch）在编排层汇合到同一条 `LakeSoulReader` 路径；只有 `lakesoul-io` 同时接触 catalog（lease/pin）和对象存储，`lakesoul-vector` 是纯计算引擎，不感知湖仓事务。

| 层 | 组件 | 职责 |
|---|---|---|
| 接入层 | Python SDK、DataFusion SQL、pgwire、批量 SQL 函数 | 解析查询、构造 reader options、执行 SQL/批量调用 |
| 编排层 | DataFusion 规则、`LakeSoulVectorSearchExec`、`LakeSoulReader`、Daft source | 解析 shard、取读租约/lease、注入候选、合并结果 |
| 索引访问层 | `lakesoul-io`（`vector/search.rs`、shard builder、cache、pk locator） | 加载 `ResolvedIndex`、构建/提交索引、缓存、行读取 |
| 检索引擎层 | `lakesoul-vector` | IVF 探测、RaBitQ 距离估计、FastScan、top-k |
| 存储层 | 对象存储 + PostgreSQL | 数据文件与索引对象；索引控制面与提交元数据 |

依赖方向是单向的：`lakesoul-vector` 不依赖 `lakesoul-io`，`lakesoul-io` 不依赖 DataFusion；SQL、Python、pgwire 最终都落到同一个 `LakeSoulReader` 路径，因此 semantics 一致。

## 2. 数据模型与对象布局

### 2.1 表、分区、bucket 与 shard

一个表的每个向量列按 **`(partition_desc, hash_bucket_id)`** 切分为索引 shard：

```text
table
├── partition=2024-01-01, bucket 0  → shard 0
├── partition=2024-01-01, bucket 1  → shard 1
├── partition=2024-01-02, bucket 0  → shard 2
└── ...
```

- `partition_desc` 是分区目录相对表根的路径，无分区表为 `-5`；
- `bucket_id` 从数据文件名解析（`hash_bucket_num` 决定分桶数）；
- 每个 shard 有独立的 IVF 质心、独立的索引 commit 和独立的候选预算；可以独立增量、rebuild、GC。

这样分片与 LakeSoul 的写入分片一致：写入按 bucket 产生文件，索引构建按 `(partition, bucket)` 并行；查询时一个 reader 只负责一个 bucket，索引加载局部化。

### 2.2 对象存储布局

![索引数据模型：表 → (partition, bucket) → shard → cluster/segment，以及对应的对象目录与 index_commit 指针](./img/vector-search-storage-model.zh.svg)

```text
{table_path}/
├── part-..._0000.parquet / .vortex              # 数据文件（不可变）
└── _vector_index/
    └── {vector_column}/
        └── {partition_desc}/
            └── {bucket_id}/
                ├── cluster_0000_0000_<rand>.seg   # base segment
                ├── cluster_0000_0001_<rand>.seg   # delta segment
                ├── cluster_0001_0000_<rand>.seg
                └── _mutations/
                    └── g{generation:08}/
                        ├── <txid>.delta           # mutation delta（LSMD）
                        └── <txid>.checkpoint      # mutation checkpoint（LSMC）
```

- segment 不可变，文件名带随机后缀，并发构建不会互相覆盖；
- catalog 的 segment JSON 记录每个 segment 的 `data_files`（覆盖了哪些数据文件），用于发现“索引还没构建”的新文件；
- `_mutations/` 是 upsert/delete 的旁路对象，不进入 `.seg`。

### 2.3 索引控制面（PostgreSQL）

| 表 | 作用 |
|---|---|
| `index_shard` | 一个 shard 一行，`unique (kind, index_prefix)`；`index_prefix` 即 `_vector_index/{column}/{partition}/{bucket}` |
| `index_commit` | 每次索引提交一行：`commit_id`、`generation`、`version`、`header`（索引头）、`segments`（该 generation 的累计 segment 列表）、`mutation_head` / `mutation_records` |
| `index_lease` | 构建/加载期间的短租约，防止 GC 删除正在使用的对象 |
| `index_read_lease` | 读快照租约（原生 batch 等固定快照读取），固定索引 commit 和原始数据文件，TTL 120 秒、每 30 秒续租 |

要点：

- `index_commit` 每行携带**累计 segment 列表**，`resolve(prefix)` 只读一行即可得到完整索引视图；
- 新提交插入新行，旧行由 rebuild 标记 `superseded_at` 保留（供旧 reader / 时间旅行使用）；
- 索引数据本身不在 PG 中，只在对象存储；PG 里是控制面和提交记录。

### 2.4 IndexKey：主键的 arrow-Row 编码

索引里存的是**主键列的 arrow-Row 编码**，不是行号：

```text
IndexKey = arrow_row_encode(pk_col_1, pk_col_2, ...)
```

- 支持单列和复合主键；编码顺序保持，可直接排序/二分；
- 索引 header 记录 `key_kind`（主键布局指纹），查询时与表当前 schema 比对；不一致时**不使用索引**，回退普通扫描；
- 读取行时用同一 codec 解码为 `pk IN (...)`，或直接交给 pk locator 做行定位。

### 2.5 Segment 格式与提交协议

segment 只有一种生产格式 **v2**（不可变，magic `LSV2`）：core 区（cluster id/version、`padded_dim`、质心、ids、每向量 1-bit code、标量与量化因子）在前，ex payload 按固定 stride 存放，末尾是每向量 CRC 表、core CRC 与固定 trailer；`birth_version` 不在 segment 内，而是记录在 catalog 的 segment JSON 中。索引 header 单独序列化（magic `RBQH`，含 `dim`、`metric`、`rotator`、`total_bits`、`key_kind`）。

读取时自动选择布局：单 segment 簇且文件在本机 L2 中时，FastScan binary codes、key 字节、四个 f32 标量列与候选 ex 都从 mmap 零拷贝切片（key 使用 4 字节 offset 表；标量列按未对齐 little-endian f32 读取；仅少量每批 f32 参数复制到对齐缓冲），version/birth 使用 uniform 标量；多 segment（base + delta）簇或文件不在 L2 时整段 resident 解码。正确性不依赖缓存。 全 shard 的 centroid 目录（selector）写入 content-addressed `_selectors/<sha256>.bin`，由索引 header（v3）引用；旧索引 header 没有该引用时回退固定 `selector_v1.bin`。


提交协议：

```text
1. 写 segment 文件（随机后缀，不可变）
2. 如有 upsert/delete，写 mutation sidecar
3. catalog.commit_with_mutations(segments, mutation_head, mutation_records,
                                 expected = (generation, version))
```

`commit_with_mutations` 在同一个 PG 事务里校验 `expected` 后插入新 `(generation, version)` 行；版本冲突返回 `IndexVersionConflict`，调用方重新 `resolve` 后重写 sidecar 并重试（最多 3 次）。segment 文件名随机，所以并发的 segment 写入不会冲突。

## 3. 索引结构：IVF + RaBitQ

### 3.1 IVF 与量化

每个 shard 有 `nlist` 个 cluster（默认 256，实际 clamp 到 `min(nlist, 向量数)`），每个 cluster 有一个 `padded_dim` 维质心：

- 构建/插入时用最近质心做 coarse assignment；
- 查询时只探测最近的 `nprobe` 个 cluster，成本可控。

每个向量被量化成：

1. **1-bit binary code**：用于 FastScan 快速粗估；
2. **ex-code**：`total_bits - 1` 位/维，用于对加速剪枝后的候选做精化；
3. **per-vector factors**：`f_add` / `f_rescale` / `f_error`（1-bit 估计）与 `f_add_ex` / `f_rescale_ex`（ex-code 精化）。

因此索引距离是量化的：exact 模式会对候选重算精确距离，index-only 模式直接使用量化距离。

![IVF + RaBitQ 索引结构：shard 内的 nlist 个 cluster、base/delta segment，以及 rotate → 最近质心分配 → 1-bit/ex-code 量化流水线](./img/vector-search-ivf-rabitq.zh.svg)

### 3.2 FastScan 批布局

为 SIMD 友好，每个 cluster 的向量按 **32 个一批**打包：每批包含 binary codes 以及 `f_add`/`f_rescale`/`f_error` 因子的数组，ex-code 单独按向量存放（只对通过下界剪枝的候选读取）。

![FastScan 与 RaBitQ 查询链路：32 向量一批的快速估计、下界剪枝、ex-code 精化，以及 cluster 内 binary core 与 ex-code 的布局](./img/vector-search-fastscan.zh.svg)

### 3.3 base / delta segment、fresh / incremental / rebuild

这些构建动作都发生在**索引补建或显式构建**里（数据写入路径只提交数据，不构建索引）：

- **base segment**（`segment_version = 0`）：每个 cluster 一个，含质心与初始向量；rebuild 时重写一套 base；
- **delta segment**（`segment_version = max + 1`）：只包含新增向量，查询时与 base 合并；
- **fresh build**：无 base 时重读 shard 全部活跃文件、K-Means 训练质心、流式量化并写 base；
- **incremental build（catch-up）**：只读已有 base 质心，新向量 rotate → 最近质心 → 量化 → flush 为 delta；
- **rebuild**：重读 shard 全部活跃文件、重新训练质心、写全新 base、进入新 generation、清空 mutation 链，旧 generation 由 GC 回收。

### 3.4 自动 rebuild 与 cluster 按需加载

`rebuild_mode = "auto"`（默认）时，维护进程在 **catch-up / 补建阶段**评估漂移并决定是否 rebuild，而不是在每次数据写入时：

- **worker 维护表**（声明 `vector_index_columns` 即默认）用 **mutation 链比例**：自上次重训以来的变更主键数 / 存活主键数 > `shard_max_delta_ratio`（默认 0.1）时整 shard 重训。同代合并不会清空 mutation 链，所以漂移信号不会丢；
- **关闭 shard 阈值时**（`shard_max_delta_ratio=0`）才沿用 per-cluster 的 `delta_vectors / base_vectors > max_delta_ratio`（默认 1.0）；
- `rebuild_mode = "none"` 只追加 delta，不重训。

**cluster 按需加载**：查询只加载实际 probe 到的 cluster（质心常驻、cluster 数据按需读取），避免为每个查询加载完整索引。该行为没有 eager/lazy 开关，始终按需加载。单 segment 簇的文件若已在本机共享索引磁盘缓存（`SegmentByteCache`）中，FastScan binary codes、key 字节、四个 f32 标量列与候选 ex 从 mmap 零拷贝读取（key 使用紧凑 offset 表，标量列按未对齐读取），多 segment（base + delta）簇或未命中缓存的簇整段 resident 解码。

## 4. 查询执行

### 4.1 总流程

```text
SQL / Python / pgwire / batch
  → 规划器识别 ORDER BY 距离 LIMIT k（或 batch 入口）
  → resolve shard 得到 ResolvedIndex（commit_id / header / segments / mutation）
  → 取读租约（索引不在进程缓存时）
  → 加载索引（L1/L2，L2 含索引段缓存；miss 时读对象存储）
  → ANN 探测 nprobe 个 cluster → 候选 IndexKey + 索引距离
  → 未覆盖文件精确补算
  → 按 (key, birth_version) 去重，过滤 mutation 掩码
  → 行读取（pk locator / pk IN）→ merge-on-read 取最新行
  → index-only 直接排序 / exact 对候选精确重排
  → 全局 top-k
```

### 4.2 index-only 与 exact

| 模式 | 排序来源 | 是否读向量列 | 说明 |
|---|---|---|---|
| index-only（默认） | 索引量化距离 | 否 | 更快、IO 更少；距离是近似值 |
| exact | 候选行的原始向量 | 是 | 召回/排序更准确；首查需构建候选 block 缓存 |

- SQL / 会话的默认 `rerank` 是 `index`；`SET lakesoul_vector_search.rerank = 'exact'` 或 Python `rerank="exact"` 启用精确重排；
- exact 会用 `deferred_payload` 做两阶段读取：先排序保留候选，再读其余列；
- 多列检索时每列独立 ANN，候选取**交集**，再按加权距离排序（index-only 仅支持 L2）。

### 4.3 候选生成与未覆盖文件补算

索引是写入后异步构建的，因此某个 commit 的数据文件可能尚未被索引覆盖：

```text
covered = 所有 segment.data_files 的并集
pending = 本次查询的文件 - covered
if pending 非空:
    直接读这些文件、精确计算距离，作为 birth_version = u64::MAX 的候选
```

`u64::MAX` 保证补算出的新行在去重时胜过索引里的旧副本；没有向量列的稀疏文件会被跳过。

### 4.4 去重与可见性

索引 append-only，更新/删除的旧副本仍物理存在。加载索引时按 mutation 链构建掩码：

```text
可见 = mutation 中没有该 key 的记录
       或 birth_version >= mutation.latest_revision(key)
```

候选按 `HashMap<IndexKey, (birth_version, score)>` 去重，key 相同时保留 `birth_version` 更大的副本。mutation 链损坏时回退精确扫描，不返回含已删除 key 的索引结果。

### 4.5 行读取

- **pk locator（优先）**：每个数据文件维护一份排序的 `pk → 行号` 映射（按需从主键列构建），候选直接二分定位到行范围；支持 Parquet 和 Vortex，只读命中的行；
- **格式无关的候选向量评分**：exact 精排通过 LakeSoul IO 的统一候选行读取接口获取表中的原始向量。单条查询用一次排序后的 row-selection scan 读取稀疏候选行，不把它们展开成完整逻辑块；批量查询复用已解码块，并把物理相邻的缓存 miss 合并成一次有界扫描（受块填充字节预算限制），避免相邻逻辑块反复解码同一个 Vortex chunk 或 Parquet page。向量检索层不按文件格式分支；
- **pk IN 过滤（回退）**：把候选编码成 `pk IN (...)` 注入 scan，交给 merge-on-read 读取（复合主键时为各列 IN 的笛卡尔积，正确性由 merge 保证）；
- **merge-on-read**：同一主键多版本合并保留最新、过滤 CDC 删除墓碑，最终返回最新行。

### 4.6 批量查询

原生批量入口按**有界 window** 执行：一次调用最多处理 `query_window`（本地 exact 精排默认 1024，index-only 与分布式 worker 默认 256）个 query，window 内按 bucket/文件分组并行探测，复用同一份快照、索引和 FastScan block，再合并全局 top-k。exact 评分在宽数据集上会触及大部分候选向量列，更大的本地 window 避免每 256 个 query 就重复扫描相同数据文件；window 会自动减半直到满足 `memory_bytes`（默认 128 MiB），因此不会抬高瞬时内存上限。`io_concurrency`（默认 8）限制并发对象/block 读。超过 window 的 query 会切成多个 window 顺序执行，而不是逐条 SQL。

**exact 优化目标**（需在基准数据集上验证，以下是目标而非实测值）：在 Deep/GIST 规模、每个 256-query 窗口几乎触及整列向量的场景，exact batch QPS 达到当前基线的 2–4 倍，同时保持同一 `memory_bytes` 上限；single exact 去掉中间 Arrow/逐行物化且 p50/p99 不回退；Parquet/Vortex、CDC、upsert 和快照语义返回结果完全一致。完整基准验证应在同 query 下对比窗口数、解码字节、对象存储读取量、峰值 RSS 以及返回 ID/距离。

**本地 A/B 验证快照**（2026-12-18；合成的 300k × 960 Vortex 表、1024 条 query、`top_k=10`、256 MiB decoded-block 缓存、1 GiB 索引/页缓存、本地文件、`test-fast` Python 扩展）：窗口从 256 增加到 1024 后，batch 中位 QPS 从 316 提升到 735（**2.33×**），`VmHWM` 保持 829 → 828 MiB，返回的 Top-10 ID 完全一致。single exact（`top_k=100`、100 条 query）冷启动首条 153 ms、p50 19.1 ms、p99 26.1 ms。这些是本地合成数据结果，不替代标准 MinIO SIFT/GIST/Deep/GloVe 基准；对外性能结论仍应以同 query 的基线对比为准。

## 5. 缓存机制（重点）

向量缓存是**进程内**的，分三层：

| 层 | 内容 | 介质 | 作用 |
|---|---|---|---|
| L1 | cluster 缓存（按需加载的簇）、查询快照、block source / 文件句柄 | 进程内存 | 热查询零解析/零 IO |
| L2 | 索引段缓存 + PK locator 索引（`<root>/index-cache`）、磁盘 decoded-block 缓存（`<root>/blocks`，mmap/page cache）、数据页（`<root>/pages`） | 本地 SSD（统一位于 `LAKESOUL_CACHE_PATH`） | 向量 L2：索引段命中后 mmap，core 常驻 + ex 零拷贝；decoded block 通过 page cache mmap |
| L3 | 数据文件与 `_vector_index/` 对象 | 对象存储 | source of truth |

![缓存机制总览：L1 进程内存、L2 本地 SSD 索引段缓存、L3 对象存储；容量均通过环境变量配置，图中为默认值；下方为一次 cluster 加载的查找/回退路径](./img/vector-search-cache-design.zh.svg)

L1 / L2 只影响速度，对象存储是唯一事实来源；所有缓存条目都可以在任意时刻丢弃并从 L3 重新构建。

> 术语：**向量检索的两级缓存 = L1（进程内存）+ L2（索引段缓存，`LAKESOUL_INDEX_SSD_BYTES`）**。数据湖自身的缓存（`LAKESOUL_CACHE_*`）不在本页范围内，见[配置](configuration.md)。

### 缓存设计原则：带宽受限与缓存局部性

向量检索的每次距离计算只使用每个元素一次，**算术强度低**，因此吞吐通常由内存带宽而不是算力决定。缓存按 DRAM / SSD / 对象存储的带宽-容量比逐层组织，并用聚类提供空间局部性与时间局部性。LakeSoul 的缓存设计遵循这一原则：

- **时间局部性**：centroid selector 与 cluster 元数据被所有查询访问，常驻 L1；
- **空间局部性**：IVF 簇内向量连续存放，选中簇的 binary core 只占原始向量的 1/4–1/8，常驻 L1；
- **带宽压缩**：ex 载荷留在 L2（不可变 v2 segment 文件，`mmap` 零拷贝），只有候选向量才读取；full-precision 行只在 exact rerank 时按 block 读取；
- **逐层回退**：L1 未命中先查 L2 本地文件（`mmap`），再回源对象存储；任何一层缺失都不影响正确性。

![向量检索两级缓存：L1 进程内存、L2 索引段缓存（本地 SSD）、L3 对象存储](./img/vector-cache-tiers.zh.svg)

单次查询的簇加载路径：

![单次查询的簇加载路径：L2（索引段缓存）命中走 mmap 零拷贝，未命中回退 resident](./img/vector-cache-load-path.zh.svg)

### 5.1 L1：进程内存缓存

L1 由多个子缓存组成，全部位于进程内，共享内部自适应预算（机器/cgroup 内存的 40%，clamp 到 1–32 GiB），按字节加权 LRU 淘汰。

**cluster cache**

- lazy cluster cache 分为 64 个按字节加权的 LRU 分片，只缓存查询实际 probe 到的 cluster 元数据；binary codes / keys / 标量列 / ex payload 仍留在 segment mmap 中，不复制到堆；
- key 为 `(store namespace token, index prefix, commit_id, cluster id)`。namespace token 在同一个 `ObjectStore` 分配期间稳定，避免不同 store 共享条目；
- `commit_id` 是 key 的一部分：commit 前进（增量提交、rebuild、drop 后重建）后旧条目不再命中，按新 commit 重新加载；
- 并发 miss 使用 singleflight，同一 key 的并发查询只加载一次；
- eager fallback shard cache（moka 加权 LRU）只在无法 lazy 打开时使用；snapshot cache 会跳过包含 eager shard 的条目，避免钉住整份解码索引；
- 命中时不需要读对象存储，也不需要 reader lease。

**snapshot、decoded block 与句柄**（decoded block 已改为磁盘缓存，不再按 L1 堆预算统计）

- **查询快照 / provider**：DataFusion 侧的 snapshot shard 缓存（最多 2 份）复用同一查询计划内的解析结果；表元数据另有 `LAKESOUL_METADATA_TTL_MS` 控制的新鲜度窗口（默认关闭）；`LAKESOUL_VECTOR_SNAPSHOT_CACHE=0` 可关闭快照缓存；
- **decoded block 缓存**：exact 候选块位于 `<LAKESOUL_CACHE_PATH>/blocks` 下的通用磁盘缓存，key 含 store 身份 + 文件身份 + 字段 + block 布局；命中时 mmap 走 page cache（无匿名按块 LRU），容量为向量 block 预算（`LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`）；
- **block source / 文件句柄**：`VectorBlockSource` 打开结果按数据文件+列布局缓存（最多 16 个，`LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE=0` 关闭）；Vortex 文件句柄与主键行索引按 `(store 身份, 文件路径)` 缓存，数据文件不可变，因此不需要失效。

**L1 预算**

内部自适应预算按如下比例分配（这些是实现默认值，不是新的环境变量）：

```text
内部自适应预算（机器/cgroup 内存 40%，clamp 1–32 GiB）
  ├─ cluster 元数据预算                    ≈90%   （可用 LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES 覆盖）
  ├─ snapshot 预算                         ≈90%   （与 cluster 共享 shard Arc；可用 LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES 覆盖）
  ├─ decoded-block 磁盘预算                ≈10%   （<root>/blocks 容量；可用 LAKESOUL_VECTOR_BLOCK_CACHE_BYTES 覆盖）
  └─ 查询工作内存                          由 LAKESOUL_VECTOR_QUERY_BUDGET_BYTES 单独限制（默认：内部自适应预算）
```

cluster 与 snapshot 预算有意重叠，因为 snapshot 条目引用同一批 shard handle；decoded block 是磁盘预算而不是匿名堆预算。显式 `LAKESOUL_CACHE=0` 会关闭所有磁盘层（pages、index-cache、blocks）并将缓存预算清零，但查询工作集预算仍保留。

### 5.2 L2：索引段缓存（生产建议启用）

索引段是不可变文件；缓存在本地 SSD 后，按需加载的 cluster 可以直接 mmap，而不必每次从对象存储整段下载。这是 binary codes/keys/标量列/ex 零拷贝访问的前提，也是向量检索的 L2。

- 缓存粒度是一个不可变 segment 文件（也与 `IndexStore` 读取的小型索引产物共享），不是 4 MiB 数据页；
- L2 容量由 `LAKESOUL_INDEX_SSD_BYTES` 控制：默认 **1GiB**（未显式设置时），设 `0` 关闭；目录为 `<LAKESOUL_CACHE_PATH>/index-cache`（统一缓存根目录），预算与 PK locator mmap 索引共享；注意它与数据页 DiskCache（`LAKESOUL_CACHE` / `LAKESOUL_CACHE_SIZE`）是两份独立预算；显式 `LAKESOUL_CACHE=0` 会同时关闭所有磁盘层；
- 保留的 `mmap` 数量默认有界（LRU 上限 4096，可用 `LAKESOUL_SEGMENT_MAPPING_LIMIT` 覆盖 64..16384）。只看字节预算不安全：1GiB 缓存装大量小（~15KB）IVF 段会保留数万个映射，可能耗尽 `vm.max_map_count`（常见 65530），之后任何需要新映射的分配都会失败；被淘汰的映射会在下次按需重新建立；
- build 阶段会把 segment 同步写入该缓存；读取时优先 mmap 本地文件，命中失败再回源对象存储；segment 填充使用 2Q 准入（二次访问），叠加共享字节加权 LRU；
- 单 segment 簇且文件命中：FastScan binary codes、key 字节、四个 f32 标量列与候选 ex 都按偏移从 mmap 零拷贝访问（key 使用 4 字节 offset 表，标量列按未对齐 little-endian f32 读取；仅少量每批 f32 参数复制到对齐缓冲），version/birth 使用 uniform 标量；多 segment（base + delta）簇或文件未命中：整段 resident 解码；
- 写入流程：临时文件 → 原子 `rename`；eviction 删除本地文件；启动时按字节预算修剪目录，已有文件在访问时惰性 adopt；
- 容量建议 ≥ 索引字节数（GIST 883MB、Deep 1.50GB）。不足时超出部分走 resident，QPS 会下降。

缓存只影响读取路径，不影响正确性：文件缺失、损坏或校验失败都会回退 resident 解码。

### 5.3 L3：对象存储与 page cache 旁路

对象存储是唯一事实来源。索引读取绕过数据湖的通用 page cache：

- `_vector_index/` 下的索引段读取**绕过 read-through page cache**（按路径段匹配），直接走 inner store：这些对象每个冷 shard 只读一次，缓存它们只会增加一次 HEAD + 一次本地页写；本地持久缓存由上节的共享索引磁盘缓存（`SegmentByteCache`）负责；
- exact 候选行读取走 **raw store alias**：候选是大量一次性小 range 读，直接读对象存储、不做数据页缓存记账；解码后的候选 block 进入 `<root>/blocks` 下的磁盘 decoded-block 缓存（mmap 走 page cache）；缓存配置见[配置](configuration.md)。
- 普通（非向量）数据文件的读取仍走通用 page cache，向量索引的旁路不会影响湖仓其他查询的缓存预算。

### 5.4 生命周期与失效

| 事件 | L1 | L2 |
|---|---|---|
| 命中 | 直接返回，不访问 L2/L3 | 读本地文件/页并回填 L1 |
| commit 前进（增量/rebuild） | 新 commit 不命中旧条目，下次查询重新加载 | 旧文件由 LRU 淘汰；新 commit 是新文件 |
| drop index | 按 prefix 清理 L1 index、lazy shard、snapshot 缓存 | 旧对象由 GC / LRU 回收 |
| 进程重启 | 全部丢失 | **全部重建**：索引段缓存（L2）不跨进程复用；旧目录内容只在首次访问时被惰性扫描、按 mtime 与预算采用/淘汰 |
| 内存/磁盘超预算 | 按字节 LRU 淘汰 | 按字节 LRU 淘汰并删除本地文件 |

进程内缓存命中统计（hits/misses/evictions）通过 metrics 暴露；L2 的读写/命中统计在缓存实例内累计。


## 6. 并发、一致性与 GC

- **提交并发**：`index_commit` 有 `unique(shard_id, generation, version)`；提交校验 `expected`，冲突时调用方重写 sidecar 并重试；segment 随机后缀避免覆盖。
- **读一致性**：查询先 `resolve` 到某个 `commit_id`，加载该 commit 的 segment 列表；加载期间持有 lease（单查默认 300 秒，可用 `LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS` 覆盖），加载完成进入缓存后即可释放；原生 batch / 固定快照读使用 `index_read_lease`（120 秒 TTL、30 秒续租），续租失败取消批查询。
- **drop tombstone**：`drop_vector_index` 只删派生索引。默认移除声明；保留声明时 `vector_index_available=false`，planner 自动回退普通扫描。drop 写入 tombstone 阻止旧 writer 重建，递增 `vector_index_epoch` 使 metadata/snapshot/L1/lazy 缓存失效；物理清理等待 grace 与活跃读租约释放，删除前把每个被删对象登记为 registry retired 墓碑、删除后再确认（`gc_dropped_vector_index_objects` 重试时重复这两阶段）。发布触发器拒绝进入已 drop 前缀的向量提交，并在前缀 tombstone 释放后继续拒绝引用已 retired 段/pack 对象名的发布（packed 字节范围引用归一化为对象名）；数据文件与湖仓写/提交路径不受影响。
- **GC**：对象回收走 registry。每次向量发布在 `vector_gc_object_registry` 登记段/pack 对象名；统一 worker 的自动 GC 退役旧 generation 对象、等待 pin/租约与 grace 后删除并确认墓碑；`DROP VECTOR INDEX` 清理会登记自己的删除（见 drop tombstone 条目）。同代替换对象要等 generation 切换后才能回收，历史预算会限制单轮准入。内容寻址 selector GC 与未发布构建产物回滚会把删除的每个对象登记为 retired+deleted 墓碑（registry 未初始化时推迟删除）；`DROP TABLE` / `DROP PARTITION` 在同一元数据事务里通过 `table_info` / `partition_info` 上 owner 持有的 `SECURITY DEFINER` 删除触发器，把被删路径下的 registry 行全部退休并确认（租户 DDL 无需 registry 权限，registry 仍保持 owner-only），对象文件仍由原生目录清理负责。旧的直接向量 GC（`gc_vector_index`、`table.gc_vector_index_objects`）已禁用；`LAKESOUL_INDEX_GC_EVERY` 只用于文本索引的写路径 GC。
- **构建失败**：索引构建失败会报错/记录，但不回滚已提交的数据；构建成功但提交失败产生的 segment 成为孤儿，由后续 GC 回收。

## 7. 设计取舍

| 选择 | 收益 | 代价 |
|---|---|---|
| IVF + RaBitQ + FastScan，索引旁路存放 | 索引可重建、可删除，不影响数据文件与事务；内存/带宽远小于原始 float | 近似距离，需要 exact rerank 或 overfetch；索引与数据的一致性由 catalog 维护 |
| 按 `(partition, bucket)` 分 shard | 与写入分片一致，构建/查询可并行，单 shard 可独立 rebuild/GC | shard 数多时元数据、对象数、线程数增加 |
| append-only + base/delta segment | 写入快，不重写历史 | 旧副本需要 mutation 掩码；mutation 状态增长后需要 rebuild 压缩 |
| 全局 revision + birth_version + mutation | 跨 cluster 的 upsert/delete 可见性正确，删除无需重写 segment | 查询加载时多一步掩码；链损坏需回退精确扫描 |
| 默认 index-only（`rerank='index'`），exact 可选 | 默认查询不读向量列，延迟低、吞吐高 | 距离是量化值；高召回场景需切到 exact |
| IndexKey 用 arrow-Row 编码 | 顺序保持、支持复合主键、与 LakeSoul 文件布局一致 | 主键 schema 变化导致 `key_kind` 不匹配，需要 rebuild |
| v2 段 + 按需加载 | FastScan codes、keys、f32 标量列与候选 ex 从本地 L2 mmap 零拷贝；只有小型元数据/参数常驻 L1；热查询吞吐提升为历史测量（约 2×） | 需要本机索引缓存覆盖索引；多 segment 簇仍 resident |
| 两级向量缓存 + `_vector_index`/候选块 IO 旁路 page cache | 无重复缓存、不挤占数据湖缓存预算，冷启动与热查询行为可预期 | 缓存是进程内的，多节点/多进程不共享；重启后需要重新预热 |

## 8. 部署与调优建议

### 8.1 缓存容量

| 缓存 | 建议 | 理由 |
|---|---|---|
| 索引段缓存（`LAKESOUL_INDEX_SSD_BYTES`，独立预算） | ≥ 索引字节数（GIST 883MB、Deep 1.50GB），至少覆盖热 shard | 只有文件命中才走 core 常驻 + ex 零拷贝；不配时全部 resident，GIST 从 154 降到 44 QPS |
| 进程/查询内存（`LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`，默认内部自适应预算） | 历史 512MiB 测量对 GIST 够用；Deep 建议 ≥1GiB | GIST 的 core 很小，256MiB 已约 151 QPS；Deep 256MiB 87.6 → 1GiB 128.0 → 2GiB 145.8 QPS（mmap 视图改造前的历史基准） |
| 冷启动 | 预热代表查询或提前填充索引缓存 | 首次查询按 resident 读取，冷启动延迟显著更高 |

### 8.2 索引参数

- `sample_per_centroid`：每个 IVF centroid 的训练向量数（默认 64）；有效 reservoir 为 `min(shard_rows, nlist × sample_per_centroid)`。高维或召回敏感 shard 可调到 128/256；它随 nlist 缩放、不是按 shard 固定的采样行数，因此不知道 shard 行数时也能用。
- `total_bits`：1 bit 最快但 recall 低；3 是空间/召回拐点；7 为生产默认；8/9 收益递减、索引更大（Deep 9 bit 1.8GB 超过 L2）。
- `nprobe`：recall 主旋钮。GloVe 512、SIFT 64、GIST 64、Deep 32 可作为起点；batch 场景可用更小 nprobe 换吞吐。
- `exact`：需要更高 recall 时开启；回表使单查约 48–57ms，是 index-only 的 3–10 倍。

### 8.3 查询形态

- batch 一次提交整批 query，摊薄 shard 解析和调度；单查复用 session 可让 snapshot 与缓存保持温热。
- index-only 默认不读向量列；exact 的 `exact_overfetch` 越大 recall 越高、候选行读取越多。


## 9. 写入、upsert 与 compaction 架构

向量索引是**事后补建的旁路索引**：写路径只提交数据，后台维护进程（或显式构建）补建并发布源覆盖证明。完整生命周期见 [Upsert 与 Compaction](upsert-compaction.md)，下图是对应的数据流与状态：

![先提交、后建索引的生命周期：写入路径只提交数据文件与元数据；worker 对账后入队、认领，catch-up 建 delta 段并发布源覆盖证明；随后做同代局部合并、按比例重训；查询在索引缺失或落后时仍返回精确 top-k](./img/vector-upsert-lifecycle.zh.svg)

### 9.1 写入与补建：两个阶段、五个状态

| 阶段 | 谁执行 | 做什么 | 发布物 | 失败/重试语义 |
|---|---|---|---|---|
| ① 数据提交（同步） | 写入端（SQL/Python/pgwire/DataFusion writer） | 写不可变数据文件 + 提交 data commit | 数据文件 + data commit | 数据先生效；**写路径不做任何索引构建**，索引失败不回滚数据 |
| ② 对账入队（异步） | 维护 worker | 比较 `desired_source_version` / `completed_source_version`、index epoch 与数据水位，落后则 `enqueue_maintenance` | 维护队列行 | 幂等；重复入队会被合并 |
| ③ 补建 catch-up | 统一 worker（`lakesoul index_maintenance`）/ 显式构建 | 读未覆盖文件 → rotate → 最近质心 → 量化 → staging delta 段 | `_builds/<lease>/` staging | 构建失败只影响索引，可重试；staging 孤儿由 GC 回收 |
| ④ 发布（CAS） | 同上 | 同一事务写 `index_commit` + `index_source_snapshot`（源覆盖证明） | 新 commit 行 | 冲突则 re-resolve 重试；绝不覆盖旧 commit |
| ⑤ 查询可见 | 查询 | 下一次 `resolve` 看到新 commit；未被该 commit 覆盖的活动文件由 reader 精确补分 | commit_id | 旧 commit 在 lease/grace 内仍可读，支持回滚 |

关键点：**数据文件不可变、索引对象不可变、catalog commit 是唯一可见性开关**。因此 upsert 在索引侧不是原地修改，而是“追加 delta + 更新 mutation 掩码 + 发布新 commit”，而且**数据提交与索引就绪互不依赖**。

> 显式 Python 向量构建复用同一套证明捕获原语：`table.build_vector_index()` 与**指定分区**的 `rebuild_vector_index(partition_desc=...)` 走 per-shard builder，捕获一致的源快照、使用元数据 canonical shard 前缀，将 `index_commit` 与 `index_source_snapshot` 原子发布，并为分区快照已推进但文件未变的 shard 刷新证明。**全表** `rebuild_vector_index()`、`REINDEX TABLE` 与维护 worker 会重训、发布证明并推进 epoch。只有不携带元数据 table identity 的底层 shard builder 直接调用仍是 coverage-only。



### 9.2 base / delta / mutation 的协作

- **base segment**（`segment_version=0`）：每个 cluster 一个，包含质心与初始向量；
- **delta segment**（`segment_version>0`）：只包含新写入/更新的向量，追加到对应 cluster；
- **mutation 链**：记录被 upsert/delete 的 key 及其 revision。它有两个用途：查询构建可见性掩码，以及作为整 shard 重训的漂移信号：

```text
可见(key) = mutation 中没有该 key
          或 seg.birth_version >= mutation.latest_revision(key)
```

- 同一个 key 的多个物理副本按 `(key, birth_version)` 去重，保留 `birth_version` 更大的副本；
- mutation 链损坏或不可读时，查询回退精确扫描，绝不返回含已删除 key 的结果；
- 同代合并**不会**清空 mutation 链，只有重训才会——这是重训节奏能反映真实漂移的前提。

### 9.3 局部合并（compaction）：同一代内折叠 cluster

![一次局部合并：cluster C7 的 base 段与两个 delta 段（segK=3）在同代内折叠成一个 v0 段（segK=1）；读 base 与 delta、应用 mutation 链、按 source rank 取最新向量、重新编码；发布只替换 C7 的段列表，其他 cluster 仍指向原段，本轮被合并的 cluster 打进一个 pack](./img/vector-compaction-fold.zh.svg)

worker 维护表由统一进程做同代合并：把同一 cluster 的 delta run 替换成一个同 codebook 段，**不重训质心、不换 generation**。

1. 读该 cluster 的 base + 全部 delta（受 `max_segments` 预算约束）；
2. 应用 durable mutation 链，保证每个主键解析到最新版本；
3. 按段顺序（source rank）取每个主键的最新向量；
4. 用同一 codebook 重新编码成一个 v0 base 段；
5. 一个发布里把所有被合并的 cluster 打进**一个 pack 对象**；
6. 以**原子布局替换**发布：只替换被触达 cluster 的段列表，**未触达的 cluster 仍指向原段**；
7. 旧段不立即删除，等代切换 + 读租约 + grace 之后由 GC 回收。

合并是 **claim 驱动**的：统一 worker 认领到带 `CONSOLIDATE` 的 claim 后执行。维护预设把 claim 花在**有界 encoded-run 替换**上：每 claim 最多 8 个 shard、4 个 run、20 s 截止，每个 run 受 32 MiB / 32k 行 / 4 MiB key 预算约束。同一 cut 准入的所有 run 通过**一次原子替换提交**（一个 CID）发布，受精确 cut pin 与 claim staging 保护；坏 run、预算超限、替换数量不匹配或 pin 失效都会推迟整批，不会发布部分 CID。claim receipt 保存持久化游标（`resume_after`、`pass_has_debt`）供下一个 claim 续跑；已发布物理工作的 claim 只完成 `CONSOLIDATE`，把 `INDEX_CATCHUP` 让给下一次对账 pass。新数据版本由对账自动入队，没有单独的触发命令。没有 delta 的 cluster 与数据文件都不动。

> cluster 的 split / merge / 边界 reassign 以及自动 generation repack **不属于已发布的维护路径**。需要改变质心分布本身时，走 9.4 的重训（或 `REINDEX TABLE`）。

### 9.4 何时需要整 shard 重训（新 generation）

| 触发 | 条件 | 动作 | 影响 |
|---|---|---|---|
| worker 表比例重训 | 自上次重训以来变更主键数 / 存活主键数 > `shard_max_delta_ratio`（默认 0.1，0 关闭） | 全 shard 重训：重读 active 文件、重新 k-means、新 generation、清空 mutation 链 | 修正全局漂移；局部合并不清空链，信号不会丢 |
| per-cluster 回退 | 任一 cluster `delta/base > max_delta_ratio`（默认 1.0） | 全 shard rebuild | 仅当 `shard_max_delta_ratio=0` 关闭 shard 阈值时 |
| 运维显式 | `REINDEX TABLE` / `rebuild_vector_index()` | 重训并立即发布 | 不等 worker，适合线上即时修复 |

### 9.5 三种“重写”的区别

| 类型 | 是否重新训练 | generation | 代价 | 用途 |
|---|---|---|---|---|
| 局部折叠（LIRE 回退） | 否，同 codebook | 不变 | 低（只重写被触达 cluster） | 合并段、应用 mutation、把 segK 压回常数级；仅在 `shard_max_delta_ratio=0` 关闭有界 shard 策略时作为回退 |
| 有界 encoded-run 替换（内置维护预设） | 否，同 codebook | 不变 | 低–中（一个 cluster 的 delta run 替换成 1 个段；每批一次同 cut 原子发布） | 自动维护下的同代债；见[维护页](upsert-compaction.md) 4.5 |
| 重训（rebuild） | 是，重新 k-means + 重新量化 | +1 | 高（读全 shard 数据） | 漂移修复、质量下降、配置变更、mutation 链过长 |

1000 轮 SIFT 长跑（10 万 → 60 万行）实测：重训 46 次（约每 21 轮一次），周期 GC（统一 worker 之前的旧直接回收）把索引桶压到 240–880 MB 平台；数字与复现方法见[性能基准](benchmarks.md)。

## 10. 查询执行设计：一次查询到底做了什么

![查询执行路径：规划 → shard 解析/lease → native batch 判定 → cluster 加载与 FastScan → 去重/回表 → top-k](./img/vector-search-query-path.zh.svg)

### 10.1 查询入口与参数

```sql
-- SQL：距离排序 + limit 触发 ANN
SELECT id, vec <-> ARRAY[...]::float4[] AS d
FROM lakesoul.default.items
ORDER BY d
LIMIT 100;
```

```python
# Python：单查 / 批量
table.search_batch(
    queries=[q.tolist() for q in queries],
    column="vec",
    top_k=100,
    nprobe=64,
    rerank="index",     # 或 "exact"
    parallelism=8,
)
```

`nprobe` 决定扫描的 cluster 数，是 recall/延迟的主旋钮；`rerank='index'` 只用量化距离排序，`exact` 对候选回表读取原始向量重排。

### 10.2 七个步骤

1. **规划**：DataFusion 识别 ANN 形态（ORDER BY 距离 LIMIT k）或直接走 batch 入口；
2. **shard 解析**：按 `(partition, bucket)` 解析出 shard 的 `commit_id / header / segments / mutation`；
3. **一致性**：取 lease/pin；加载期间 lease 有效，进入缓存后可释放；
4. **覆盖判定**：取 `vector_index_available` 与 commit 的 `covered_files`；未被该 commit 覆盖的活动文件交给 reader 精确补分，覆盖完整时才启用“候选免校验”；索引不可用时整体回退 exact scan；
5. **探测**：selector 选 `nprobe` 个最近 cluster；cluster 数据按需加载（L1 命中 → L2 mmap → L3 对象存储）；
6. **FastScan**：32 向量一批做 1-bit 粗估，下界剪枝后候选读 ex-code 精化；
7. **合并与回表**：跨 shard 按 `IndexKey` 去重（保留较大 `birth_version`）→ mutation 掩码 → pk locator 定位行 → merge-on-read → index-only 排序或 exact 重排 → 全局 top-k。

### 10.3 native batch 与 fallback 的边界

- 查询先 `resolve` 到一个索引 commit，**索引只覆盖该提交时的文件**；本次查询活动文件中未被覆盖的部分由 reader 对每个请求精确补分（`birth_version=u64::MAX`），因此索引落后不会漏读新行；
- “候选免校验”优化（`can_skip_candidate_verification` / `can_skip_verification`）只在**覆盖完整**、无 CDC 列、mutation 链为空等条件同时成立时才生效；存在 pending 文件时保留校验，把漏掉的候选补回来；
- CDC 批量查询只有在每个 shard commit 都携带 `visibility_complete` 与 `cdc_visibility_complete` 的完整 source proof 时才会进入原生批量路径；index-only 使用 CDC-aware 索引，exact 重排通过原生 merge-on-read reader 读取候选行，确保 CDC 删除墓碑不会被返回；
- 索引不可用（drop/从未发布）、epoch/guard 不一致、mutation 链损坏、主键 schema（`key_kind`）变化时，规划器/reader 回退 exact scan，正确性优先；
- `LAKESOUL_VECTOR_QUERY_TRACE=1` 会打印每 query 的 `clusters / query_clusters / block_reads / lazy_loads / candidates` 以及 fallback 原因。

### 10.4 批量查询的 window 设计

- 一次调用最多 `query_window` 个 query（本地 exact 精排默认 1024，index-only 与分布式 worker 默认 256）；超过则切成多个 window 顺序执行；
- exact window 会自动缩小到满足 `memory_bytes`，不会抬高单次调用内存上限；分布式 worker 保持 256-query 线协议窗口；
- window 内按 bucket/文件分组并行探测，复用同一份 snapshot、索引和 FastScan block；
- `io_concurrency`（默认 8）限制并发对象/block 读，`memory_bytes`（默认 128 MiB）限制瞬时内存；
- 这样 batch 摊薄了 shard 解析与调度成本，同时保持内存有界。

## 11. IVF + RaBitQ 实现细节与优化方法

### 11.1 构建阶段

```text
读取 shard 数据 → 采样/流式 k-means（nlist 个质心）
  → 每个向量 rotate（FhtKac / Matrix）
  → 最近质心分配
  → 量化：
       1-bit binary code（FastScan 粗估）
       ex-code：total_bits-1 位/维（候选精化）
       per-vector factors：f_add / f_rescale / f_error / f_add_ex / f_rescale_ex
  → 按 cluster 写 base segment；增量写 delta segment
```

- `total_bits` 是空间/召回旋钮：1 bit 最快但 recall 低，3 是拐点，7 为生产默认，8/9 收益递减；
- rotator 使用 FhtKac（快速 Hadamard 变换）或 Matrix；查询与构建必须使用同一 rotator/seed；
- `padded_dim` 保证 SIMD 对齐；selector 中保存的是 **rotated + padded** 质心，局部维护需要 raw 空间均值时需反变换/重算。

### 11.2 FastScan 与精化

- 每个 cluster 内向量按 **32 个一批**打包，binary code 与因子数组连续存放，便于 AVX-512 批量累加；
- stage-1 用 1-bit code 估计距离，低于当前 top-k 下界的候选直接剪枝；
- 通过剪枝的候选再读 ex-code 做更精确估计；`exact` 模式再回表读原始向量重排；
- diagnostics（`clusters_probed / vectors_scanned / estimated / skipped_by_lower_bound / extended_evaluations`）可量化每一阶段的收益。

### 11.3 查询侧优化

| 优化 | 方法 | 效果/边界 |
|---|---|---|
| cluster 按需加载 | 只加载 probe 到的 cluster，质心常驻 | 避免加载完整索引；多 segment 簇需合并 |
| 两级缓存 | L1 元数据 + L2 不可变 segment mmap 视图 | 历史测量热查询约 2× 吞吐；需本地 SSD 缓存覆盖索引 |
| 32 批 FastScan | SIMD 批量粗估 | 主要计算优化，受内存带宽限制 |
| 下界剪枝 | stage-1 低于堆下界即跳过 | 减少 ex-code 读取与精化 |
| 批量 window | 复用 snapshot/索引/block，摊薄调度 | 吞吐提升，单查延迟不变 |
| 候选并集/去重 | 按 key 去重 + birth_version | 多 cluster/多 shard 结果正确 |
| 未覆盖补算 | pending 文件精确计算 | 索引异步构建期间保证新鲜度 |
| exact rerank | 候选回表读向量重排 | 高召回，但单查约 3–10× 延迟 |

### 11.4 缓存设计要点（详见第 5 节）

- **L1**：cluster cache（按 commit_id 失效、singleflight、按字节 LRU）、snapshot、block source/句柄；
- **L2**：`<root>/index-cache` —— `LAKESOUL_INDEX_SSD_BYTES` 控制的向量索引段缓存与 PK locator 索引（与 `LAKESOUL_CACHE_SIZE` 独立），mmap 读取、原子 rename 写入、LRU 淘汰；`<root>/blocks` —— 通用磁盘 decoded-block 缓存（mmap 走 page cache，向量 block 预算）；`<root>/pages` —— 数据页缓存（`LAKESOUL_CACHE` / `LAKESOUL_CACHE_SIZE`）；
- **L3**：对象存储；`_vector_index/` 读取绕过数据湖 page cache，避免一次性冷 shard 污染缓存预算；
- 缓存只影响速度：任何一层缺失/损坏都会回退到下一层，对象存储永远是唯一事实来源。

### 11.5 upsert/compaction 侧优化

- **写路径零索引成本**：数据提交只写文件与元数据，索引由维护 worker 事后补建；
- 补建只读未覆盖文件，不重写历史；源覆盖证明让它可以重复执行、并发执行、崩溃后重试；
- 同代合并只替换被触达 cluster 的段（局部折叠，或有界 encoded-run 替换——每批一次同 cut 原子发布），降低对象数与写放大；
- 用 mutation 链比例触发重训，避免同代合并把漂移信号吃掉；重训代价随变更比例而非数据量增长；
- 有界合并：内置 maintenance 预设每 claim 最多跨 8 个 shard 替换 4 个 encoded run，每个 run 受 32 MiB / 32k 行预算约束；局部折叠只重写收到 delta 的 cluster，保证单个 claim 在租约内完成；
- GC 只回收 keep+grace 之前的旧代对象，selector 无 commit 引用时才回收；自动回收受历史预算限制，长跑可能 defer 到换代后才回收，由统一 worker 自动处理，无需手动 GC。

## 12. 实测与调优速查

| 场景 | 建议 |
|---|---|
| 追求低延迟/高吞吐 | `rerank='index'`，`nprobe` 从 32–64 起调；L2 缓存 ≥ 索引字节数 |
| 追求高 recall | 提高 `nprobe`、`total_bits`，或 `rerank='exact'` + `exact_overfetch` |
| 写多/更新多 | 让 `lakesoul index_maintenance` 常驻；必要时调小 `shard_max_delta_ratio` |
| 漂移均匀 | 依赖 shard 级 `shard_max_delta_ratio`（默认 0.1，可降到 0.02–0.05） |
| 对象数/桶体积增长 | 自动 GC 在 `lakesoul index_maintenance` 中运行；检查 registry/租约 deferral 与历史预算 |
| 索引一直不生效 | 查 `lakesoul index_maintenance --stats` 的 `lease_owner` / `pending_*`，并确认 worker 角色有发布权限、`index_maintenance` 不是 `off` |
| 验证查询路径 | `LAKESOUL_VECTOR_QUERY_TRACE=1` 看 fallback；写后重开 session 或 `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0` |

查询接口与 SQL 语法见 [API 参考](api.md)，缓存/索引参数见[配置](configuration.md)，实测数字见[性能基准](benchmarks.md)，维护与 GC 运维见 [Upsert 与 Compaction](upsert-compaction.md)。

## 相关文档

- [快速开始](quickstart.md)：建表、写入、Python / SQL / pgwire 查询；
- [API 参考](api.md)：完整接口、索引构建/删除、读租约与 tombstone 语义；
- [配置](configuration.md)：索引参数、缓存预算与 block 调优；
- [性能基准](benchmarks.md)：index-only / exact、单查 / batch 的实测数字。
