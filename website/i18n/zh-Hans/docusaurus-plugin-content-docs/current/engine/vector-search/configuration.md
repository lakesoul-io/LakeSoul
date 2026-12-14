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
| `total_bits` | `7` | RaBitQ 总位数，支持 `1`–`9` |
| `metric` | `L2` | 距离度量：`L2` 或 `IP`（内积） |
| `rotator_type` | `FhtKac` | 旋转方式：`FhtKac` 或 `Matrix` |
| `seed` | `42` | 随机种子 |
| `use_faster_config` | `true` | 快速量化模式（精度损失约 &lt;1%） |
| `rebuild_mode` | `auto` | 重建策略：`auto` 在漂移超过任一阈值时对该 shard 全量 rebuild；`none` 只追加 delta segment |
| `max_delta_ratio` | `1.0` | **cluster 级**重建触发阈值（`delta_vectors / base_vectors`；无 base 但已有 delta 的 cluster 视为完全漂移） |
| `shard_max_delta_ratio` | `0.1` | **shard 级**重建触发阈值（`sum(delta)/sum(base)`）；用于均匀/随机漂移，`0` 关闭 |
| `gc_enabled` | `true` | 写入后是否执行索引文件 GC |
| `gc_grace_seconds` | `3600` | generation 被取代后的回收宽限期 |
| `gc_keep_generations` | `1` | 保留的 generation 数 |

参数调优经验：

- `nlist`：每 bucket 约 `sqrt(rows)`；10 万行约 256–512，100 万行约 1024–4096。越大 cluster 越细、构建越慢，需要更大的 `nprobe` 才能覆盖。
- `total_bits`：`7`（默认）召回最好、索引最大；`3` / `1` 更省空间/带宽，召回下降。
- `metric`：必须与查询一致；cosine 需要写入时归一化后使用 IP。
- `hash_bucket_num`（建表选项）：大表 4–16 并行构建，小表 1–2；不是索引 JSON 的字段。
- `rebuild_mode=auto` 配合 `max_delta_ratio` 适合数据分布会漂移的表；`none` 适合只追加、分布稳定的表。

> 漂移策略在**补建/显式构建路径**上评估（数据写路径只提交数据）：`rebuild_mode=auto` 时可被 per-cluster `max_delta_ratio` 或 shard 级 `shard_max_delta_ratio` 触发（balanced 表使用后者、信号来自 mutation 链），重建读取该 shard 的完整 active 数据文件。构建/重建后如果复用旧的查询 session，可能读到旧快照；验证时重开 session 或设置 `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0`。

## 维护与压缩

索引维护是 **deferred 单一模式**：写路径（Rust/DataFusion writer 与 Python SDK）只提交数据，不再构建/重建向量索引；索引由常驻维护 worker（`lakesoul-vector-maintenance`）通过既有 claim/lease/staging 控制面、LIRE 局部折叠与比例重训发布。没有 worker 时查询按 availability 回退 exact scan（或对已覆盖文件走 index+exact 混合），结果正确但无索引加速；`table.build_vector_index()` / `table.rebuild_vector_index()` 只作为运维/测试的一次性构建入口。RBAC 部署中，worker 和显式 build 必须以元数据表 owner 或 `BYPASSRLS` 服务角色连接；见[工作空间与 RBAC](../../operations/workspace-and-rbac.md#索引元数据与向量维护)。

阈值全部是比例值，不随数据集大小变化。

### balanced 表（推荐）

```python
catalog.create_table(
    "docs",
    path="s3://bucket/docs",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    # 新建含 vector_index 的表会自动持久化
    #   vector_index_maintenance=deferred
    #   vector_maintenance_mode=balanced
    # 无需手工设置；worker 会据此接管 catch-up / LIRE 折叠 / 重训。
    properties={},
    vector_index=[{
        "column": "embedding",
        "dim": 768,
        "nlist": 1024,
        "max_delta_ratio": 1.0,          # cluster 级漂移
        "shard_max_delta_ratio": 0.1,    # shard 级均匀漂移（0 关闭）
    }],
)
```

`vector_maintenance_mode=balanced` 的表会由 worker 自动执行：

- **旧版局部维护开关（legacy）**：hot split / small merge / 边界 reassign / balance-aware rebalance 的实现与开关仍保留在代码里（见下方 worker 环境变量表），但**当前维护 worker 不调用**它们；balanced 表的默认 CONSOLIDATE 是下一条的同代折叠；
- **局部重构（默认路径，CONSOLIDATE 的默认行为）**：`vector_index_maintenance=deferred` 的表由 worker 发布带 source proof 的索引；凡收到 delta posting 的 cluster，worker 会把它当前的 posting + 新向量（应用 durable mutation）折叠成**一份新的 v0 base segment**，在同一 generation 内原子替换该 cluster 的 layout。一次发布把本轮所有被折叠的 cluster 打进同一个 pack 对象；没有 delta 的 cluster 保持原段不动，所以维护成本与**变更行数**成正比、与 shard 大小无关。不需要任何开关；
- **整 shard 重训只用于全局漂移**：deferred + balanced 且配置了正 `shard_max_delta_ratio` 的表，只有 shard 级比例被超过时才重训全部 centroid（阈值是比例、与数据量无关），局部漂移由同一 claim 内的 local rewrite 处理；不需要额外开关，表属性已表达意图。inline 自动维护已移除：写路径不再重建索引。worker 的段数目标由 `--max-segments-per-cluster`（profile 预设：online 8 / maintenance 2）与水位 `target_segments` 决定；`LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS`（默认 2，0 关闭）只作用于 **Python 增量构建路径**的 cluster 段数上界，不是查询侧限制。显式重建必须保持 active 文件列表的 data commit 顺序（builder 按列表顺序分配 source rank、rank 越大越新，重排序会让旧版本压过新版本并使 recall 下降）；
- **周期性全量重训（保证长时间 upsert 质量）**：局部折叠会让基于 delta 段的漂移信号永远为 0，因此 worker 改用 durable mutation 链作为信号——链中的 entry 恰好是“自上次重训以来变更的 key”，且局部折叠**不会**清链。当 `变更行数 / 存活行数 > shard_max_delta_ratio`（默认 0.1）时，对该 shard 做全量重训（重新 k-means、新 generation 原子切换；同时应用 mutation、清空链、重置对象布局）。重训节奏因此随**变更比例**而非绝对行数缩放：10 万行、每轮 2% 变更约 5 轮一次；100 万行、每轮 0.2% 变更约 50 轮一次。切换是原子的，查询在切换前继续读旧 generation。
- `LAKESOUL_VECTOR_AUTO_REPACK_MUTATIONS` 与 `LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS` 默认都是 `0`（关闭），只是运维显式开启的“复用当前 centroid 的纯布局 repack”实验开关；balanced 表的对象数由同代折叠 + GC 控制，不依赖 repack；
- **GC**：回收旧 generation 的 pack/segment/staging 对象与不再被任何 commit 引用的 selector。

### worker 与显式维护

worker 入口为 `lakesoul-vector-maintenance`（Rust）。注意 pg 端点内置的 `index_runner` 只扫 `index_maintenance=deferred` 的表，**不会**接管新表（`vector_index_maintenance=deferred`）的向量索引：

`--profile` 是**同一个 worker 的两套调度预设**（不是两套实现，也不是表属性）：`online`（50 ms 轮询、只做 catch-up、合并推迟）与 `maintenance`（20 ms 轮询、开启按水位的局部折叠）。省略 `--profile` 则不套用任何预设，回到逐项显式配置。注意 online 会把 `CONSOLIDATE` 标记完成但不执行合并：**只跑 online 等于从不 compaction**，段数只会在重训之间增长（表格见[维护页](upsert-compaction.md)），需要 maintenance 窗口或 `--trigger-consolidation` 补做。

```bash
# 追平数据并构建待处理 shard（在线写入后）
lakesoul-vector-maintenance --table-id <table_id> --once --profile=online \
  --object-store-options /path/to/options.json

# 执行一轮维护（同代折叠 + 按比例重训）
lakesoul-vector-maintenance --table-id <table_id> --trigger-consolidation
lakesoul-vector-maintenance --table-id <table_id> --once --profile=maintenance \
  --object-store-options /path/to/options.json

# 显式 GC（分页扫描，安全删除旧 generation 对象）
lakesoul-vector-maintenance --table-id <table_id> --gc-vector-index-pages \
  --apply-vector-gc --gc-pages 20 --gc-page-objects 4096 \
  --gc-cursor-file /tmp/vector-gc.json \
  --object-store-options /path/to/options.json
```

### 常驻 daemon（生产推荐）

```bash
# 一个进程可服务所有表（省略 --table-id）；多进程通过 claim/lease 协同
lakesoul-vector-maintenance --profile=maintenance --poll-millis 100 \
  --vector-gc-auto=true --object-store-options /path/to/options.json
```

`--vector-gc-auto=true` 周期性回收被取代的向量对象；maintenance profile 只保证局部合并有界，垃圾回收仍需显式 GC 或该开关。

### 从 inline 迁移

- 新建表：`create_table(vector_index=...)` 自动持久化 `vector_index_maintenance=deferred` 与 `vector_maintenance_mode=balanced`，无需额外属性；
- 旧 inline 表：写路径不再构建索引，但**也不会自动被 worker 接管**——worker 只处理同时具备 `vector_index_maintenance=deferred` 与 `vector_maintenance_mode=balanced` 的表，旧版本建的表两者都没有。升级后索引冻结在旧状态（查询仍正确，未覆盖文件精确补分）；要迁移需补上这两个属性（旧表暂无能设置它们的 ALTER 选项，需更新元数据属性），再跑一次 worker 或 `table.rebuild_vector_index()` / `REINDEX TABLE` 发布 source proof，之后保持 worker 常驻；
- 没有 worker：向量查询仍正确（exact fallback），但不会有索引加速；`table.build_vector_index()` 只写 coverage-only 提交（legacy），需要验证过的快路径时用 `table.rebuild_vector_index()`。

### worker 环境变量

| 变量 | 默认 | 作用 |
|---|---|---|
| `LAKESOUL_VECTOR_CLUSTER_SPLIT` | 关 | `1`：显式 split 维护（legacy 显式路径，worker 默认不调用） |
| `LAKESOUL_VECTOR_CLUSTER_MERGE` | 关 | `1`：显式 merge 维护（legacy 显式路径） |
| `LAKESOUL_VECTOR_CLUSTER_REASSIGN` | 关 | `1`：边界向量 reassign（legacy 显式路径，保持 nlist） |
| `LAKESOUL_VECTOR_CLUSTER_REBALANCE` | 关 | `1`：成对 split/merge 的 balance-aware rebalance（legacy 显式路径） |
| `LAKESOUL_VECTOR_CLUSTER_REPACK` | 关 | `1`：generation repack（encoded rebuild，legacy 显式路径） |
| `LAKESOUL_VECTOR_CLUSTER_REWRITE` | 关 | 已废弃：局部 COW 重写是 worker 的默认 CONSOLIDATE 行为，无需开关 |
| `LAKESOUL_VECTOR_SPLIT_MAX_RATIO` / `LAKESOUL_VECTOR_MERGE_MAX_RATIO` | `0`（不限制） | split/merge 的 watermark 比例（相对 shard 平均行数） |
| `LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS` | `0`（关闭） | generation 内 version 超过该值时自动 repack；默认关闭，避免同 generation 发布频次导致每轮全量重写 |
| `LAKESOUL_VECTOR_AUTO_REPACK_MUTATIONS` | `0`（关闭） | mutation 链记录数超过该值时自动 repack（折叠并清空链）；设置正数才启用 |
| `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` | `2` | 仅 Python 增量构建路径的 cluster 段数上界：达到时按完整 active 文件重建该 shard；`0` 关闭。查询侧不受它约束 |
| `LAKESOUL_VECTOR_WORKER_TRACE` | 关 | `1`：打印维护决策与提交轨迹 |

`split/merge/reassign/rewrite/repack` 是 **legacy 显式维护**开关（非 balanced 默认路径）：balanced 表的默认维护是同代折叠 + 比例重训，不需要这些开关；它们仍可用于对照实验或运维调试。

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
| `LAKESOUL_INDEX_GC_EVERY` | `16` | 索引发布路径（补建/显式构建）每 N 次索引写摊销执行一次有界索引文件 GC |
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
