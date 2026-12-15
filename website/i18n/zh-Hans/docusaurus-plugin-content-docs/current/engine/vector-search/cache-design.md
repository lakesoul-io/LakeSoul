---
sidebar_position: 9
sidebar_label: 缓存设计
---

# 缓存设计（L1 / L2 / L3）

本文详细说明 LakeSoul 向量检索的三级缓存：进程内存 L1、本地 SSD 索引段缓存 L2、对象存储 L3；包括容量控制、淘汰与映射策略、缓存键与失效、进程边界、诊断指标和容量规划。构建见 [IVF-RaBitQ 构建优化](ivf-rabitq-build.md)，查询见[查询优化](query-optimization.md)。

## 1. 分层总览

```text
L1  进程内存
    ├── cluster cache：已探测/加载的簇 core（含 ex 指针）
    ├── query snapshot cache：解析后的 shard/segment/可用性快照
    └── decoded blocks：精确重查时按块解码的向量
L2  本地 SSD
    └── index segment cache：不可变 segment 文件的整文件缓存（core + ex）
L3  对象存储
    └── 数据文件 + _vector_index/...（唯一事实源）
```


![向量检索的 L1/L2/L3 读路径](./img/vector-cache-read-path.zh.svg)

### 1.1 先记住三个边界

1. **缓存不是事实源。** L1 和 L2 只缓存已经发布的、不可变的索引/读取结果；真正的可见性由 PostgreSQL 中的 `index_commit`、`index_source_snapshot`、epoch/guard 以及 LakeSoul 数据快照决定。
2. **缓存不绕过湖仓语义。** 命中缓存后仍要按照当前表快照、主键 merge-on-read、CDC 删除墓碑和过滤条件返回结果；缓存命中不能让旧行重新出现。
3. **缓存 miss 是正常路径。** 冷启动、head 变化、淘汰、进程重启或对象存储换桶都会导致 miss。miss 只增加回源和解码成本，不改变结果。

### 1.2 一次查询的实际路径

一次 `search` / `search_batch` 大致按以下顺序执行：

1. **解析 snapshot**：读取当前表/索引 head，验证 source proof、epoch、覆盖文件和读 lease；snapshot cache 命中时复用解析结果。
2. **加载候选簇**：先查进程内 L1 cluster cache；命中则直接进行 IVF probe。
3. **读取 segment**：L1 未命中时查本地 SSD L2 的 immutable segment；L2 命中后只把必要的 core 解码进 L1，v2 segment 的 ex 区域按偏移切片读取。
4. **对象存储回源**：L2 未命中时，从 L3 读取 segment/sidecar，校验后通过临时文件和原子 rename 填充 L2，再建立 L1 resident 数据。
5. **处理结果**：ANN 产生候选 primary key；`rerank=exact` 时读取原始向量列并使用 decoded-block cache 精确重排；覆盖不完整时，对未覆盖文件执行精确评分。

```text
snapshot/head 校验
       │
       ├─ snapshot cache hit ───────┐
       └─ miss → PostgreSQL/proof ──┘
                    │
       L1 cluster cache hit? ── 是 → IVF probe
                    │ 否
       L2 immutable segment hit? ── 是 → core 解码 → IVF probe
                    │ 否
       L3 object store → 校验 → 原子填充 L2 → L1 → IVF probe
                    │
       candidate keys → MOR/CDC/过滤校验 → exact rerank（可选）→ top-k
```

这里的“缓存命中”与“索引覆盖”是两个不同概念：L1/L2 命中只表示索引对象读取得快；如果当前 `index_commit` 没有覆盖新数据文件，仍需要对未覆盖文件精确评分。

### 1.3 版本变化、缓存失效与 GC

![向量缓存的版本失效与 GC 保护](./img/vector-cache-versioning.zh.svg)

缓存键不会把可变的“当前状态”藏在文件里。新数据 commit 或新 index commit 会改变 head token；snapshot cache 因此失效并重新验证。旧查询如果已经持有 `index_read_lease`/pin，仍然可以安全读取旧版本；新查询读取新版本。

旧 segment 不会因为出现新版本就立即删除。它必须同时满足：

- 没有活跃读 lease、pin 或正在运行的查询；
- 已超过 `grace_seconds`；
- 已在 `vector_gc_object_registry` 中登记为 retired；
- 删除完成后再写入 `deleted_at` ACK。

registry 墓碑会保留对象身份，防止迟到的旧 publisher 重新引用已经删除的 segment/pack 名称。也就是说：**缓存可以被淘汰，旧对象可以被 GC，但版本栅栏和墓碑不能被缓存 miss 绕过。**

### 1.4 索引元数据怎么存、查询如何定位版本

向量索引有三类元数据，分别存放在 PostgreSQL 和对象存储，职责不同：

| 位置 | 对象 | 作用 |
|---|---|---|
| `table_info.properties` | `vector_index_columns`、`vector_index_epoch`、`vector_index_available` | 声明索引列、当前 epoch（drop/重建栅栏）和索引是否可用的规划器开关 |
| PostgreSQL `index_shard` | `shard_id`、`kind`、`index_prefix` | 把一个逻辑 shard（表路径 + 向量列 + 分区 + hash bucket）映射为整数 `shard_id` |
| PostgreSQL `index_commit` | `commit_id`、`shard_id`、`generation`、`version`、`header`、`segments`、`covered_files`、`mutation_head`、`mutation_records`、`superseded_at` | 保存索引版本和布局。`header` 是序列化的 `IndexHeader`（含 dim、metric、selector 路径等），`segments` 是段描述符，`covered_files` 是该索引版本覆盖的数据文件 |
| PostgreSQL `index_source_snapshot` | 以 `commit_id` 为主键 | 保存 source proof：`table_id`、分区/column/bucket、`source_partition_version`、`index_epoch`、`schema_identity`、`codebook_id`、`visibility_complete`、proof 文件清单、`table_guard` |
| PostgreSQL `index_read_lease` / `index_lease` | `lease_id`、`commit_id`、`generation`、`version`、`expires_at` 等 | 查询对精确 `(prefix, commit_id)` 的读保护；GC 与 drop 必须等待 lease 释放与 grace |
| PostgreSQL `index_drop` / `vector_gc_object_registry` | 前缀/对象名墓碑 | 防止旧 publisher 重建已删除前缀或复用已删除对象名 |
| 对象存储 `_vector_index/...` | immutable segment、pack、mutation/selector sidecar | 索引的实际字节；对象名由 `segments`/`mutation_head`/`header.selector_path` 引用 |

**查询如何定位版本：**

1. 从 `table_info` 读取表路径、向量列配置、`vector_index_epoch`、`vector_index_available`，并确定本次查询的数据快照和活跃数据文件；
2. 由文件的分区描述、hash bucket 和列名推导 index prefix：
   `{table_path}/_vector_index/{column}/{partition_path}/{bucket}`；
   通过 `index_shard(kind='vector', index_prefix=...)` 找到对应 shard；
3. 在该 shard 上解析当前 head：
   `index_commit WHERE shard_id=... ORDER BY generation DESC, version DESC LIMIT 1`；
   得到 `commit_id / generation / version / header / segments / covered_files / mutation_*`；
4. 用 `commit_id` 读取 `index_source_snapshot`，验证 source proof、epoch、覆盖文件、`table_guard` 和当前数据快照是否匹配；不匹配、索引未发布、被 drop 或 epoch 不一致时回退精确扫描；
5. 对匹配的 `(prefix, commit_id)` 获取 `index_read_lease`/pin；如果期间有新 commit，旧查询仍读旧版本，新查询重新解析到新 head；
6. 按 `header` 和 `segments` 到对象存储读取不可变索引对象；读取前仍校验对象身份、版本和校验和。

版本标识分两层：

- **逻辑版本**：`(generation, version)`。`generation` 在整 shard 重建/重训时推进，`version` 是同一 generation 内的提交序号；head 是二者降序的第一个；
- **精确身份**：`commit_id`。pin/lease、source proof、GC 登记都以 `commit_id` 为准；`superseded_at` 标记被新 head 取代的旧 commit（仍可能被旧查询/保留历史引用，直到读保护释放并被 GC 回收）。

实际排查时可以直接查当前 head 和 proof：

```sql
SELECT s.index_prefix, c.commit_id, c.generation, c.version,
       c.superseded_at, p.source_partition_version, p.index_epoch, p.visibility_complete
FROM index_shard s
JOIN LATERAL (
  SELECT * FROM index_commit
  WHERE shard_id = s.shard_id
  ORDER BY generation DESC, version DESC LIMIT 1
) c ON true
LEFT JOIN index_source_snapshot p ON p.commit_id = c.commit_id
WHERE s.kind = 'vector' AND s.index_prefix = '<prefix>';
```

`session.explain(sql)` 可以看出查询是否走了 `LakeSoulVectorSearchExec`；设置 `LAKESOUL_VECTOR_QUERY_TRACE=1` 可以查看解析/命中/回退诊断；活跃的 `index_read_lease` 行可以直接看到正在被查询固定的 `commit_id`、`generation` 和 `version`。

## 2. L1：进程内存

### 2.1 cluster cache

- 按“簇”缓存查询需要的元数据（centroid）；对命中本地 L2 的 v2 segment，FastScan binary codes、key 字节与四个 f32 标量列（`f_add_ex`/`f_rescale_ex`/`delta`/`vl`）都直接从 segment mmap 零拷贝访问（key 用每向量 4 字节 offset 表；标量列按任意字节偏移读取 little-endian f32），仅每批少量 FastScan f32 参数复制到对齐缓冲；ex 字节不常驻；单 segment 簇的 version/birth 使用 uniform 标量表示；
- 多 segment 簇（base + delta/局部重写段）在查询时合并；合并后的 resident 布局会缓存，但正确性不依赖缓存；
- 容量由内部自适应元数据预算约束（机器/cgroup 内存的 40%，clamp 到 1–32 GiB，无公开环境变量）；查询另受 query admission 预算限制（`LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`，默认等于该自适应预算），超出时给出可操作错误而不是静默换页/交换；
- 淘汰按字节/访问顺序进行；淘汰只影响后续命中率。

### 2.2 query snapshot cache

- 缓存“某个数据/索引版本下的 shard 解析结果 + 可用性/source proof 校验”；
- 以表 + head token 为键；head 变化（新数据 commit 或新 index commit）自动失效；
- 同一版本的连续/批量查询只准备一次 snapshot，显著降低元数据解析和租约获取开销；包含完整物化 eager 回退 shard 的 snapshot 不会被保留，避免 snapshot cache 把整份解码索引钉在 eager cache 预算之外；
- 批量入口 `search_batch` 在窗口内复用该 snapshot；跨表/跨版本不会混用。

### 2.3 decoded blocks（磁盘通用缓存）

- exact rerank / 精确重查按需读取向量列，按块解码并缓存到 `<LAKESOUL_CACHE_PATH>/blocks` 下的通用 decoded-block 缓存（`lakesoul-io::cache::decoded_block`）；
- 文件通过临时文件 + 原子 rename 写入，读取时只读 mmap；mapping 仅随本次查询句柄存活，因此没有匿名按块堆 LRU，活跃映射数受查询工作集限制；
- 缓存键包含 store 命名空间、文件身份、字段身份、块位置与块布局（block rows/行字节数/总行数/布局版本），避免不同 store、字段或布局变化互相污染；
- 缓存预算默认为内部自适应预算的 10%，可用 `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` 覆盖；独立于 `LAKESOUL_CACHE_SIZE`（数据页），显式 `LAKESOUL_CACHE=0` 会关闭包括本层在内的所有磁盘层；
- 未命中时从数据文件解码并回填；命中后通过内核 page cache 映射块，减少重复随机读。

## 3. L2：索引段缓存（本地 SSD）

### 3.1 缓存什么

- **整文件粒度**：每个 immutable segment / mutation sidecar 是一个缓存文件，不做 4 MiB 数据页粒度缓存；
- 缓存目录为 `<LAKESOUL_CACHE_PATH>/index-cache`（统一根目录是唯一的目录配置，`LAKESOUL_INDEX_SSD_DIR` 会被忽略）；
- 同一目录和字节预算也与 PK locator 的 mmap 索引（`<root>/index-cache/pk`）共享，统一 LRU 将总占用限制在 `LAKESOUL_INDEX_SSD_BYTES` 内；
- 构建器会把新段写入该缓存并预热；查询命中时直接用本地文件，未命中回源对象存储并尝试填充。

### 3.2 容量与淘汰

- 字节预算 `LAKESOUL_INDEX_SSD_BYTES`：默认 **1 GiB**；`0` 关闭索引磁盘缓存（向量 segment 与 PK locator 索引）。显式 `LAKESOUL_CACHE=0` 也全局关闭所有磁盘层；未设置则保留这些缓存预算；
- segment 填充使用 2Q 准入（首次访问只读不填，第二次访问才准入），叠加共享字节 LRU（同时覆盖 PK locator 索引）减少一次性扫描污染；
- 写入通过临时文件 + 原子 `rename`，避免读到半截文件；淘汰只 unlink 文件；
- 重启后目录被懒扫描接管，超出预算的旧文件按修改时间修剪；**跨进程不共享容量**，每个进程独立计算；
- 建议预算 ≥ 索引热集（例如 GIST 883 MB、Deep 1.5 GB 量级的数据集需要相应预算；预算不足会退化为 resident 解码，QPS 下降）。

### 3.3 从文件到查询：core 常驻 + ex 按需

v2 segment 把 core 与 ex 分区：

- 缓存命中时 FastScan binary codes、key 字节、四个 f32 标量列与候选 ex 字节都通过段文件偏移**零拷贝访问**（key 使用 4 字节 offset 表，标量列按未对齐 little-endian f32 读取；仅少量每批 FastScan 参数复制到对齐缓冲）；version/birth 使用 uniform 标量；
- 多段簇或缓存未命中时回退为 resident 解码，保证正确性；
- 校验候选 ex span 时若发现文件/偏移不匹配（例如缓存被替换），会自动回退重读，避免错误召回。

### 3.4 映射层：mmap 有界化 + 小段 heap-read（重要修复）

早期实现为每个 L2 段文件保留一个 `mmap`，且全局映射表**无上限、永不淘汰**：

- 1 GiB 字节缓存可容纳大量 ~15 KB 的小 IVF 段 → 数万个映射；
- 常见系统 `vm.max_map_count=65530`；映射耗尽后，任何需要新映射的分配（包括无关的 Rust/NumPy 大分配）都会 ENOMEM；
- 长跑/大索引会因此出现“内存充足但分配失败”的假 OOM。

现已修复为两层：

1. **小段读入内存**：`SegmentBytes::{Owned, Mapped}`。≤ `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES`（默认 1 MiB，0 关闭）的段文件直接 `read` 进进程内存，不产生 mmap；只有大段走 mmap；
2. **映射有界 LRU**：保留的 mmap 数量由 `LAKESOUL_SEGMENT_MAPPING_LIMIT`（默认 4096，范围 64–16384）限制，淘汰只丢弃缓存快路径，不失效查询仍持有的 Arc。

实测：修复前同阶段 maps 可达 2.6 万–6.3 万；修复后 1000 轮长稳 maps 峰值 **1,349**。诊断可用 `segment_mapping_stats()`（cached/limit）及进程 `/proc/<pid>/maps`。

### 3.5 缓存键与一致性

- 缓存键包含对象存储**分配身份**（bucket/endpoint/allocation token）+ 相对路径，避免不同桶/端点同路径互相污染；
- 段文件不可变：文件名/内容变化即换键；外部删除缓存文件不会破坏读路径（缺文件自动回源）；
- 缓存不缓存“可变状态”：source proof/epoch/可用性在 snapshot 层校验，L2 只缓存不可变段数据。


### 3.6 缓存键、状态和失效矩阵

- 数据文件与 `_vector_index/` 是唯一事实源；
- 查询回源是冷启动/缓存未命中时的正常路径；对象存储抖动会放大 p99；
- 向量侧不使用共享 DiskCache 的数据页缓存语义：L2 是独立索引/派生磁盘缓存（向量 segment 与 PK locator 索引共享）；exact 候选向量按块解码并进入独立的磁盘 decoded-block 缓存（`<root>/blocks`，mmap 走 page cache）。

| 缓存对象 | 主要键 | 何时复用 | 何时失效/回源 |
|---|---|---|---|
| snapshot cache | 表身份 + head token + epoch + 查询源定义 | 表、数据 head、索引 head 和 source proof 都一致 | 新 data commit、新 index commit、drop/rebuild、epoch/guard 变化 |
| L1 cluster cache | object-store 分配身份 + segment identity + cluster/layout | immutable segment 身份不变，且 resident 数据仍在预算内 | LRU/字节淘汰、segment 身份变化、进程重启 |
| L2 segment cache | bucket/endpoint 分配身份 + 相对对象路径 + 内容/版本身份 | 同一对象存储分配下的 immutable segment | 文件被淘汰、对象不存在、版本/内容换键、进程重建 |
| decoded blocks | 数据文件分配身份 + 文件版本 + block 位置 | exact rerank 重复读取同一数据文件块 | 数据文件版本变化、缓存淘汰、块校验失败 |
| mmap mapping | L2 文件身份 + 映射范围 | 大段的 ex/core 需要零拷贝访问 | mapping LRU 淘汰；仍被查询持有的 `Arc` 不会被强制失效 |

**不要只用路径当缓存键。** 两个 bucket、endpoint 或对象存储分配可能拥有相同的相对路径；键中必须带分配身份，否则会把 A 表的 segment 错误地提供给 B 表。

**不要把可变元数据放进 L2。** `vector_index_available`、source proof、epoch、覆盖文件和 lease 都属于 snapshot/metadata 层；L2 只存 immutable segment bytes。这样新 head 到来时，只需让 snapshot 失效，不需要扫描并修改所有本地 segment 文件。

## 4. 缓存命中、失效与并发安全

### 4.1 命中和未命中如何影响延迟

- **snapshot 命中**：省掉 PostgreSQL 元数据查询、source proof 解析、shard 解析和部分 lease 准备；但查询仍会校验读保护。
- **L1 cluster 命中**：省掉 segment 解码，直接运行 IVF/FastScan；这是最影响 p50 的热路径。
- **L2 命中**：省掉对象存储网络读取；小段通常 heap-read，大段按有界 mmap 读取。
- **L3 回源**：冷启动或 miss 时读取对象存储，并可能填充 L2/L1；对象存储抖动最容易放大 p99。
- **decoded-block 命中**：只影响 `rerank=exact` 或未覆盖文件的精确评分；不会改变 ANN 候选集合。

一个查询可以同时出现多种状态：snapshot 命中、部分 cluster L1 命中、部分 segment L2 命中、一个冷 segment 从 L3 回源，再对未覆盖新文件做精确评分。这不是异常，而是多级缓存的正常混合路径。

### 4.2 原子填充和并发读

L2 写入使用临时文件和原子 `rename`。因此：

- 查询不会看到半个 segment；
- 两个线程同时 miss 时，最多产生重复回源或一次填充竞争，不会产生损坏的 segment；
- 读取前仍会校验文件大小、magic/version、内容身份和 ex span；校验失败就删除本地坏副本并回源；
- 淘汰只删除本地快路径，不能删除对象存储中的事实源，也不会中断已经持有 `Arc` 的查询。

L1/L2 不是分布式共享缓存。多个进程可以指向同一个 SSD 目录，但每个进程拥有独立的预算和 mapping LRU；同一 segment 可能被重复缓存。对查询进程、maintenance worker 和 benchmark 进程，建议使用独立目录，或明确接受重复占用。

### 4.3 重启和预热

重启后：

1. L1 cluster、snapshot、decoded blocks 全部清空；
2. L2 目录懒扫描，只有真正访问到的文件才被验证和接管；
3. 第一波查询从 L3 回源并重新建立 L1；
4. 热 shard 预热完成后，p50 恢复，L3 抖动对后续查询的影响下降。

预热建议使用真实业务查询分布，而不是完整扫描所有 segment。完整扫描容易污染 2Q/LRU，把真正的热点挤出缓存。

## 5. L3：对象存储

### 5.1 L3 回源与一致性

L3 是唯一事实源，包含：

- LakeSoul 数据文件（Parquet/Vortex）；
- `_vector_index/...` 下的 immutable segment、pack、mutation/selector sidecar 和 manifest；
- PostgreSQL 中描述可见性、source proof、epoch 和覆盖关系的索引 metadata。

对象存储读取是冷启动和 L2 miss 时的正常路径。对象存储延迟会直接放大首个查询和 p99，但不会改变结果；即使本地 SSD 被清空，查询也能从 L3 重建 L2/L1。

L2 不复用普通数据页 DiskCache 的语义：L2 是专门面向向量索引段的整文件缓存；exact 候选向量则按数据 block 解码，进入 `<LAKESOUL_CACHE_PATH>/blocks` 下的磁盘 decoded-block 缓存（mmap 走 page cache）。

## 6. 进程边界、并发与版本保护

- 所有 L1 缓存都是**进程内**的；查询进程、maintenance worker、Python 进程和 benchmark 进程不共享内存预算；
- L2 目录可以被多个进程访问，但容量和淘汰由各进程独立计算，可能出现重复文件和重复回源；
- 同一进程重建 cache 实例可以复用已有 L2 文件，但跨进程复用不是协议保证；
- 一个查询持有 `index_read_lease`/pin 时，GC 不能删除它正在读取的旧 segment；新 head 到来只会让后续查询重新解析，不会破坏正在运行的查询；
- cache eviction、进程重启和 snapshot invalidation 都是可恢复事件，不属于索引损坏。

## 7. 容量规划建议

| 场景 | 进程/查询内存（历史口径） | L2 | 说明 |
|---|---|---|---|
| 100k SIFT（~30 MB 编码） | 512 MiB–2 GiB | 1 GiB | 默认即可，命中率高 |
| 1M SIFT（~300 MB 量级） | 2–4 GiB | ≥ 1 GiB 或索引大小 | 取决于查询并发与热集 |
| GIST/Deep 大 dim | 4 GiB+ | ≥ 索引热集（数百 MB–1.5 GB） | 预算不足 QPS 明显下降 |
| 多进程混部 | 各自限制 | 各自目录/共享目录 | 注意总量不要超过物理内存/SSD |

L1 列是 mmap 视图改造前的历史进程内存口径；当前元数据缓存使用内部自适应默认，数据本身位于 mmap/page cache，并发查询工作内存应配置 `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES`。经验：**L2 预算至少覆盖热 shard 的索引文件**；同时给 query budget 与构建/维护 worker 留出内存。内存紧张时优先保 L2，binary codes/keys/标量列/ex 的 mmap 视图收益最大。

## 8. 诊断指标与环境变量

| 环境变量 | 默认 | 作用 |
|---|---|---|
| `LAKESOUL_CACHE` | 未设置 | 磁盘缓存开关；未设置保持各层默认（数据页关闭，索引/decoded block 开启），真值同时开启数据页，`0`/`false`/`off` 关闭所有磁盘层 |
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | 统一缓存根目录（`pages/`、`index-cache/`、`blocks/`） |
| `LAKESOUL_CACHE_SIZE` | 1 GiB | 数据页缓存容量（启用时）；0 关闭数据页缓存 |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | 共享索引/派生磁盘缓存字节预算（向量 segment + PK locator 索引）；0 关闭 |
| `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` | 内部自适应预算的 10% | `<root>/blocks` decoded-block 磁盘缓存容量 |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | 内部自适应预算 | 向量查询内存准入上限 |
| `LAKESOUL_SEGMENT_MAPPING_LIMIT` | 4096 | 保留的段 mmap 数量上限（64–16384） |
| `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES` | 1 MiB | 小段 heap-read 阈值；0 关闭 |
| `LAKESOUL_VECTOR_*_TIMING`、`VECTOR_READ_PHASE` | 关 | 查询/读阶段耗时诊断 |
| `VECTOR_CONSOLIDATION_PREP/MERGE` | 关 | 维护阶段诊断 |

- L2 命中/未命中/淘汰计数通过既有 index cache 指标（`lakesoul_index_cache_*`）观测；
- 映射缓存可用 `segment_mapping_stats()` / `/proc/<pid>/maps` 观察；
- 排查 p50 升高：先看 L2 命中率与映射数是否异常，再看 snapshot 是否复用、是否有重复探测（见查询优化）。

## 9. 常见问题

- **“内存够却 OOM”**：检查 mmap 数是否接近 `vm.max_map_count`；升级到含 heap-read/有界 LRU 的版本，或临时调小 `LAKESOUL_INDEX_SSD_BYTES`；
- **重启后 p50 变差**：L2 目录未被复用/懒接管，属预期；预热或保留缓存目录；
- **多进程互相挤占**：缓存容量按进程计，不是全局配额；给每进程独立预算/目录；
- **L2 关了会怎样**：结果仍正确，但每次查询回源/ resident 解码，吞吐下降；
- **缓存会掩盖数据更新吗**：不会。缓存只保存不可变段数据；数据/索引版本由 snapshot/source proof 校验，head 变化即失效。
