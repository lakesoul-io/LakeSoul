---
sidebar_position: 3
sidebar_label: 配置
---

# 向量检索配置

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本文列出向量索引的**构建参数**（写入 `vector_index_columns` 表属性）与**运行时配置**（环境变量、会话设置、缓存层级）。快速上手见[快速开始](quickstart.md)，接口语义见 [API 参考](api.md)。

## 索引构建参数

`vector_index=` / `vector_index_columns` 的每个条目支持以下字段：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `column` | 必填 | 向量列名 |
| `dim` | 必填 | 向量维度，必须与 `FixedSizeList` 长度一致 |
| `nlist` | `256` | IVF cluster 数；实际会被 clamp 到 `min(nlist, N)` |
| `sample_per_centroid` | `64` | k-means 每个 centroid 的训练向量数（`1`–`4096`）；有效样本 `min(shard_rows, nlist × sample_per_centroid)` |
| `total_bits` | `7` | RaBitQ 总位数，支持 `1`–`9` |
| `metric` | `L2` | 距离度量：`L2` 或 `IP`（内积） |
| `rotator_type` | `FhtKac` | 旋转方式：`FhtKac` 或 `Matrix` |
| `seed` | `42` | 随机种子 |
| `use_faster_config` | `true` | 快速量化模式（精度损失约 &lt;1%） |
| `rebuild_mode` | `auto` | 重建策略：`auto` 在漂移超过任一阈值时对该 shard 全量 rebuild；`none` 只追加 delta segment |
| `max_delta_ratio` | `1.0` | **cluster 级**重建触发阈值（`delta_vectors / base_vectors`；无 base 但已有 delta 的 cluster 视为完全漂移） |
| `shard_max_delta_ratio` | `0.1` | **shard 级**重建触发阈值（`sum(delta)/sum(base)`）；用于均匀/随机漂移，`0` 关闭 |
| `gc_enabled` | `true` | 自动/分页向量 GC 是否启用（写路径不构建也不回收向量对象） |
| `gc_grace_seconds` | `3600` | generation 被取代后的读保护宽限期（自动/分页向量 GC） |
| `gc_keep_generations` | `1` | 保留的 generation 数 |

参数调优经验：

- `nlist`：每 bucket 约 `sqrt(rows)`；10 万行约 256–512，100 万行约 1024–4096。越大 cluster 越细、构建越慢，需要更大的 `nprobe` 才能覆盖。
- `sample_per_centroid`：每个 centroid 的训练向量数（默认 `64`）。只采样训练 centroid 的 reservoir，shard 内所有向量仍会全部量化并写入索引；小 shard 自动全量训练，不需要按 shard 行数配置。高维或召回不足时可调到 `128`/`256`（构建内存和 k-means 时间随 `nlist × sample_per_centroid × dim` 增长）。
- `total_bits`：`7`（默认）召回最好、索引最大；`3` / `1` 更省空间/带宽，召回下降。
- `metric`：必须与查询一致；cosine 需要写入时归一化后使用 IP。
- `hash_bucket_num`（建表选项）：大表 4–16 并行构建，小表 1–2；不是索引 JSON 的字段。
- `rebuild_mode=auto` 配合 `max_delta_ratio` 适合数据分布会漂移的表；`none` 适合只追加、分布稳定的表。

> 漂移策略在**补建/显式构建路径**上评估（数据写路径只提交数据）：`rebuild_mode=auto` 时由 shard 级 `shard_max_delta_ratio` 触发重建（默认 worker 策略，信号来自 mutation 链）；仅当 `shard_max_delta_ratio=0` 关闭 shard 级策略时，才回退到 per-cluster `max_delta_ratio`。重建读取该 shard 的完整 active 数据文件。构建/重建后如果复用旧的查询 session，可能读到旧快照；验证时重开 session 或设置 `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0`。

## 维护与压缩

向量索引维护**默认自动开启**。只要声明 `vector_index_columns`，写路径（Rust/DataFusion writer 与 Python SDK）只提交湖仓原生数据，由统一的常驻进程 `lakesoul index_maintenance` 通过持久化维护队列发布带源覆盖证明的索引，并完成补建、同代有界合并、按比例重训、旧对象自动 GC，以及延迟文本索引补建。不需要任何表属性来开启。

把 `index_maintenance=off` 写进表属性即可关闭该表的自动维护。文本索引默认仍为 `inline`；`index_maintenance=deferred` 会同时把文本和向量维护交给统一 worker。`table.build_vector_index()` / `table.rebuild_vector_index()` 仍保留为运维/测试的一次性构建入口。所有公开的 Python 向量构建入口都会发布源覆盖证明：`build_vector_index()`、全表 `rebuild_vector_index()` 以及指定分区的 `rebuild_vector_index(partition_desc=...)`。全表 rebuild 会重训并推进 epoch；增量构建与分区 rebuild 复用当前 epoch，并会为分区快照已推进但文件未变的 shard 刷新证明。只有不携带元数据 table id 的底层 shard builder 直接调用仍是 coverage-only。没有 worker 时查询按证明/覆盖情况回退 exact scan（或已覆盖文件的 index+exact 混合路径），结果正确但失去索引加速。RBAC 部署中，worker 和显式构建必须以元数据表 owner 或 `BYPASSRLS` 服务角色连接；见[工作空间与 RBAC](../../operations/workspace-and-rbac.md#索引元数据与向量维护)。

阈值全部是比例值，不随数据集大小变化。

### 自动维护（默认）

```python
catalog.create_table(
    "docs",
    path="s3://bucket/docs",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    vector_index=[{
        "column": "embedding",
        "dim": 768,
        "nlist": 1024,
        "sample_per_centroid": 64,       # 可选；默认 64，高维/召回优先可调 128/256
        "max_delta_ratio": 1.0,          # cluster 级漂移（仅回退路径）
        "shard_max_delta_ratio": 0.1,    # shard 级均匀漂移（0 关闭）
    }],
)
```

声明了向量索引的表由 worker 自动维护：

- **没有 split/merge/reassign 开关**：维护路径只做同代合并（折叠 / encoded-run 替换）与按漂移触发的整 shard 重训；cluster 级 split、merge、边界 reassign 不在其中，也没有任何环境变量能触发它们；
- **同代合并**：内置的 maintenance 预设执行**有界 encoded-run 合并**：在每 claim 预算内把一个 cluster 的 delta run 替换成同 codebook 的一个段，每批只发布一次同 cut 原子提交，claim receipt 保存恢复游标，物理发布后把数据 catch-up 顺延到下一个 pass（上限与流程见[维护页](upsert-compaction.md) 4.5）。未触达的 cluster 保持原段不动，所以维护成本与**变更行数**成正比、与 shard 大小无关。per-cluster `max_delta_ratio` 重建仅在显式设置 `shard_max_delta_ratio=0` 时作为回退；
- **整 shard 重训只用于全局漂移**：配置了正 `shard_max_delta_ratio` 时，只有 shard 级变更比例超过阈值才重训全部 centroid（阈值是比例、与数据量无关），局部漂移由同一 claim 内的同代合并处理。worker 用 durable mutation 链统计“自上次重训以来变更的行数”（合并不会清链）；当 `变更行数 / 存活行数 > shard_max_delta_ratio`（默认 0.1）时，对该 shard 做全量重训（重新 k-means、新 generation 原子切换；同时应用 mutation、清空链、重置对象布局）。重训节奏因此随**变更比例**而非绝对行数缩放；
- **GC**：统一 worker 周期性回收旧 generation 的向量段对象与不再被任何 commit 引用的 staging 产物；不会删除湖仓原生数据、MOR/CDC 文件，也不会删除仍被 live commit 引用的 mutation sidecar。

### 为已有表调整维护

对于已声明 `vector_index_columns` 的表，无需再开启任何东西。规划器会保持索引不可用，直到 worker 或显式 Python 构建发布源覆盖证明；worker 在下次对账时发现该表。若要关闭自动维护：

```sql
ALTER TABLE docs SET (index_maintenance = 'off');
```

旧的 `vector_index_maintenance` / `vector_maintenance_mode` / `vector_maintenance` 属性在向量检索发布前已移除，传入会被直接拒绝，不做兼容转换。

| 属性 | 用途 |
|---|---|
| `vector_index_columns` | 声明向量索引。只声明它就会开启自动后台维护。 |
| `index_maintenance` | `inline`（文本默认）、`deferred`（文本与向量都交给统一 worker）或 `off`（关闭该表的自动维护）。 |
| `vector_index_available` | 派生标记：初始 `false`，worker 或显式构建发布源覆盖证明后置为 `true`。 |

### 统一 worker 与显式维护

`lakesoul index_maintenance` 是唯一的后台维护命令，内置 maintenance 预设（20 ms 轮询、有界 encoded-run 合并、占用水位准入与自动 GC），不再有 profile 或 GC 开关。`--once` 执行一轮有界 pass，`--table-id` 限定单表，`--stats` 打印只读水位。

```bash
# 常驻生产进程（所有表；多进程通过队列 claim/lease 协同）
lakesoul index_maintenance --object-store-options /path/to/options.json

# 针对单表执行一轮有界对账/claim pass
lakesoul index_maintenance --once --table-id <table_id> \
  --object-store-options /path/to/options.json

# 只读维护状态
lakesoul index_maintenance --stats --table-id <table_id>
```

旧的 `lakesoul index_runner`、`lakesoul vector_maintenance` 命令及其调优参数、手动 GC 调用均已移除；一个进程、一组参数即可完成全部后台维护。

## 缓存层级

缓存键、预算、淘汰与失效顺序见[架构与缓存 §5](architecture.md)（本页只列配置项）。

向量缓存是**进程内**的，分三层：

```text
L1 Memory（进程内）
  ├─ cluster 缓存（只加载 probe 的 cluster，按需解码）
  ├─ snapshot（DataFusion 查询快照）
  └─ decoded block（exact 候选块）

L2 Local SSD
  └─ 索引段缓存（IndexSsdCache：不可变 v2 segment / mutation 文件，
      mmap 后 core 常驻 + ex 零拷贝；LAKESOUL_INDEX_SSD_BYTES，默认 1GiB）

L3 Object Storage（source of truth）
  └─ 数据文件 + _vector_index/...
```

cluster 始终按需加载：旧的 eager 模式与 `LAKESOUL_VECTOR_LAZY_INDEX` 开关已移除。

L1 / L2 只影响速度，对象存储是唯一事实来源。缓存键包含实际 `ObjectStore` 的身份（display 形式 + 存储选项）：不同 bucket / endpoint 的同名路径不会复用 PK locator、decoded block、parsed vector shard 或索引段缓存内容，避免把另一个 store 的数据当成同一份索引。

### 生命周期

- **同一进程内**重建缓存实例仍能命中已写入的本地文件：同一个 `ObjectStore` 分配期间缓存身份（含进程 nonce）保持稳定；
- **进程重启后索引段缓存（L2）从零重建**：旧目录内容只在首次访问时被惰性扫描、按 mtime 与当前预算采用/淘汰，随后按需重建；
- 实际收益：同进程内热查询命中 L1/L2；冷启动首查仍需从对象存储加载索引段或候选 block。

### 与通用 page cache 的关系

`_vector_index/` 下的索引段是不可变对象、每个冷 shard 只读一次，因此索引段读取**绕过通用 read-through page cache**（直接走 inner store），避免"一次 HEAD + 一次本地页写"的额外开销，也避免挤占通用 DiskCache 的容量；索引段的本地持久缓存由 L2 索引段缓存（`LAKESOUL_INDEX_SSD_BYTES`）负责。

exact 路径的候选行读取同样不经过 read-through page cache：候选行通过 raw store alias 发出大量一次性小 range 读（避免每次读的页缓存记账与重复缓存），解码后的候选 block 进入 decoded-block 缓存——L1 是独立的 block cache（`LAKESOUL_VECTOR_BLOCK_CACHE_BYTES`，默认约占 L1 的 30%）；decoded block 与数据页共享通用 DiskCache（`LAKESOUL_CACHE_SIZE`，`vector-blocks/...` 独立 key 空间，设置 `LAKESOUL_CACHE` 后启用），而不是索引段缓存。因此 exact 工作集大时要为 block 预留足够的 `LAKESOUL_CACHE_SIZE`，否则会与数据页互相挤出。

## 运行时配置

### 公共环境变量

必须在 `import lakesoul` **之前**设置（配置在进程启动时一次性解析，之后修改不生效）：

| 变量 | 默认 | 作用 |
|---|---|---|
| `LAKESOUL_VECTOR_CACHE` | 开 | 向量缓存总开关；`0` / `false` 关闭 L1 与 L2 索引段缓存（index-only 变慢，exact 回退 reader） |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | 未设置时自适应（约 40% 机器内存，clamp 1–32 GiB） | L1 总预算，内部按 cluster / snapshot / block 分配 |
| `LAKESOUL_CACHE` | 未设置 | 本地盘缓存（read-through page cache、decoded block L2、PK locator 缓存）的启用开关；设置任意值即启用，容量由 `LAKESOUL_CACHE_SIZE` 决定。exact 路径的 decoded-block L2 与原生 batch exact 快速路径依赖它 |
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | 通用 DiskCache 根目录（数据页、PK index、decoded block），不是向量 L2 |
| `LAKESOUL_CACHE_SIZE` | `1GiB`（启用 `LAKESOUL_CACHE` 时） | 通用 DiskCache 容量；`0` 关闭该缓存 |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB`（向量缓存开启时；`0` 关闭） | **向量 L2 索引段缓存容量**；目录与预算独立于通用 DiskCache |
| `LAKESOUL_INDEX_SSD_DIR` | `<LAKESOUL_CACHE_PATH>/index-cache` | `IndexSsdCache` 目录 |

向量 L2（索引段缓存）在向量缓存开启时默认 **1 GiB**，可用 `LAKESOUL_INDEX_SSD_BYTES` 调整或设 `0` 关闭。通用 DiskCache 默认不启用：设置 `LAKESOUL_CACHE`（如 `LAKESOUL_CACHE=1`）打开数据页/PK/decoded-block 缓存，容量由 `LAKESOUL_CACHE_SIZE` 控制。

```bash
export LAKESOUL_VECTOR_CACHE=1
export LAKESOUL_VECTOR_MEMORY_BYTES=8GiB
export LAKESOUL_CACHE=1
export LAKESOUL_CACHE_PATH=/data/lakesoul/cache
export LAKESOUL_CACHE_SIZE=100GiB

# 可选：索引文件独立持久缓存
export LAKESOUL_INDEX_SSD_BYTES=20GiB
export LAKESOUL_INDEX_SSD_DIR=/data/lakesoul/index-cache
```

### L1 内部预算

当使用统一的 `LAKESOUL_VECTOR_CACHE` / `LAKESOUL_VECTOR_MEMORY_BYTES` 配置面时，L1 预算大致按以下比例切分：

```text
LAKESOUL_VECTOR_MEMORY_BYTES
  ├─ cluster cache          ~60%
  ├─ decoded block cache    ~30%（exact 活跃时）
  ├─ snapshot               ~10%（clamp 到 64MiB–512MiB）
  └─ query / Arrow          剩余
```

旧部署（只设置旧变量、未启用统一配置面）保持历史默认：512 MiB 已解析索引、512 MiB snapshot、256 MiB block cache。

### 向量 block 调优（专家参数）

exact 路径按 block 解码候选行（不是整文件 payload）。以下变量在需要精细控制时使用：

| 变量 | 默认 | 说明 |
|---|---|---|
| `LAKESOUL_VECTOR_BLOCK_BYTES` | `256KiB` | 目标 block 字节数；按行宽换算 block 行数 |
| `LAKESOUL_VECTOR_BLOCK_ROWS` | 派生 | 直接指定每个 block 的行数（覆盖按字节换算的结果） |
| `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` | L1 预算的 ~30% | L1 decoded-block 缓存容量 |
| `LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE` | 开 | 是否复用已打开的 `VectorBlockSource`；`0` 关闭 |
| `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` | L1 预算的 ~60% | L1 cluster 缓存容量 |
| `LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES` | L1 预算的 ~10% | L1 snapshot 缓存容量 |

### 存储格式与布局

向量索引只有一种生产格式，没有实验性布局开关：

- 新索引一律写 **v2 段**：core 区（header、centroid、ids、batch data、标量）在前，ex payload 固定 stride，带每向量 CRC、core CRC 和固定 trailer；
- 单 segment 簇且 segment 文件在本机 L2 中时，L1 只常驻 core，候选 ex 从 mmap 零拷贝切片；
- 多 segment（base + delta）簇、或文件不在 L2 的簇整段 resident 解码（一次读取），正确性不依赖缓存。

本机索引缓存用 `LAKESOUL_INDEX_SSD_BYTES` 配置：统一向量缓存面下默认 **1GiB**；显式设 `0` 关闭（旧配置面保持 opt-in 语义）。开启后热索引走零拷贝布局；不开启时所有簇 resident 加载。`LAKESOUL_VECTOR_SEARCH_PROFILE` 仍会向 stderr 打印 batch 诊断（`[batch-refine]`、`[ex-split]`）。

### 元数据新鲜度

| 变量 | 默认 | 说明 |
|---|---|---|
| `LAKESOUL_METADATA_TTL_MS` | 未设置 / `0`（关闭） | 一条语句可以复用多少毫秒前取到的表信息/分区列表；设置后减少每查询的 PG 往返，代价是并发 DDL/commit 的跨节点可见性最多延迟该窗口 |

多节点部署时，drop / 重建 / 新 epoch 的可见性受该窗口和本地 snapshot cache 影响；需要强一致时不要开启或设置很小。

### 其它进程级变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS` | `300` | 交互式单查 reader lease 的 TTL（秒）；原生 batch 的读租约固定为 120 秒 TTL、30 秒续租 |
| `LAKESOUL_VECTOR_EXACT_OVERFETCH` | 取会话设置（10） | 进程级覆盖 exact 模式每 bucket 的候选倍数 |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | 文本索引写路径 GC 的节流；向量写入不构建索引，向量回收走 registry/自动 GC，不使用该变量 |
| `LAKESOUL_VECTOR_SEARCH_PROFILE` | 关闭 | 设置后打印每个 bucket 的耗时（排障） |
| `LAKESOUL_VECTOR_QUERY_TRACE` | 关闭 | 设置后打印每 query 的 `clusters / block_reads / candidates / lazy_loads` 及 native batch fallback 原因 |
| `LAKESOUL_VECTOR_SNAPSHOT_CACHE` | 开 | 设为 `0` 关闭查询快照缓存；写入/rebuild 后复用旧 session 时建议关闭或重开 session |
| `LAKESOUL_READER_PLAN` | 关闭 | 设置后打印 reader 物理计划（排障） |
| `LAKESOUL_PK_PROFILE` | 关闭 | 设置后打印 pk locator 耗时（排障） |

### 会话设置

DataFusion / pgwire 会话内可直接 `SET`（详见 [API 参考](api.md#25-会话设置)）：

```sql
SET lakesoul_vector_search.nprobe = 64;          -- 默认 64
SET lakesoul_vector_search.rerank = 'index';     -- 默认 index
SET lakesoul_vector_search.exact_overfetch = 10;
SET lakesoul_vector_search.parallelism = 1;
SET lakesoul_vector_search.deferred_payload = true;

SET ivfflat.probes = 64;                          -- pgwire，等价于 nprobe
```

| Key | 默认 | 说明 |
|---|---|---|
| `lakesoul_vector_search.nprobe` / `ivfflat.probes` | 64 | 每个 shard 探测的 cluster 数；越大召回越高、延迟越高 |
| `lakesoul_vector_search.rerank` | `index` | `index`：按索引量化距离排序、不读向量列；`exact`：候选读原始向量精确重排 |
| `lakesoul_vector_search.exact_overfetch` | 10 | exact 模式每 bucket 候选倍数 |
| `lakesoul_vector_search.parallelism` | 1 | 并行探测组数；高并发场景保持 1 |
| `lakesoul_vector_search.deferred_payload` | true | 两阶段读 payload |

pgwire 的 `ivfflat.probes` 是连接本地设置，默认 64，`0` 会被拒绝。

## 缓存清理与常见问题

```bash
rm -rf "$LAKESOUL_CACHE_PATH"      # 通用 DiskCache、decoded block、PK index
rm -rf "$LAKESOUL_INDEX_SSD_DIR"   # 向量 L2：索引段缓存
```

没有独立的 payload 目录（exact 路径不再生成整文件 payload）。

| 现象 | 原因 | 处理 |
|---|---|---|
| 首次查询慢 | 索引 / block 未缓存 | 预热（先跑一次检索）、配置 `LAKESOUL_INDEX_SSD_BYTES` |
| 重启后 index-only 慢 | 索引不在 L2 | 开启 `LAKESOUL_INDEX_SSD_BYTES` |
| exact 反复慢 | L2 太小或未配置 | 增大 `LAKESOUL_CACHE_SIZE` |
| exact 回退普通 reader | 没有 L2 或缓存关闭 | 开启 `LAKESOUL_CACHE_SIZE` |
| 缓存配置不生效 | 在 `import lakesoul` 之后才设置 | 重启进程，在 import 前设置 |
| `IndexSsd` 不生效 | 只设置了 `LAKESOUL_CACHE_SIZE` | 显式设置 `LAKESOUL_INDEX_SSD_BYTES` |
| 召回低 | `nprobe` / `total_bits` 小 | 调大参数或重建索引 |
| 写入慢 | 每个小批都触发了文本索引构建（向量索引已不在写路径） | 文本索引用 `auto_build_vector_index=False` 批量后统一补建；向量索引交给 worker |
