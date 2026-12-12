---
sidebar_position: 8
sidebar_label: Upsert 与 Compaction
---

# Upsert 与 Compaction（向量索引维护）

本文说明 LakeSoul 向量索引在 LSM/MOR upsert 数据上的维护模型：deferred 写路径、delta 追加、LIRE 局部折叠、generation 比例重训、GC 与运维。索引构建见 [IVF-RaBitQ 构建优化](ivf-rabitq-build.md)，查询见[查询优化](query-optimization.md)。

## 1. 前提：向量索引是湖仓之上的可重建 sidecar

LakeSoul 的 upsert 由原生数据层完成：不可变数据文件 + PostgreSQL 元数据 + merge-on-read（MOR），事务提交是 CAS，删除/CDC 用墓碑与 MOR 语义处理，快照/时间旅行/分区/catalog 语义均不变。

向量索引只做两件事：

1. 记录“哪些数据文件已被索引覆盖”（source proof）；
2. 提供 ANN 候选主键。

因此索引侧可以追加、重写、丢弃、重建，而不影响已提交的数据；这正是不修改湖仓核心语义的前提。所有向量维护只经过既有控制面：`index_shard` / `index_commit` / `index_source_snapshot` / `index_read_lease` / staging（`_builds/…`）。

## 2. deferred 单一维护模式

写路径（Rust/DataFusion writer、Python `write_arrow`、daft writer）**只提交数据**，不构建/重建索引：

- 单轮写入通常 ~50 ms（1000 轮实测中位 **53 ms**）；
- 新表自动持久化 `vector_index_maintenance=deferred` 与 `vector_maintenance_mode=balanced`；显式 `inline` 会被拒绝；
- 索引由维护 worker（daemon 或定时 `--once`）通过 claim/lease/staging 协议发布；
- 查询在 source proof 就绪前回退 exact scan，结果仍正确；
- 显式 `build_vector_index()` / `rebuild_vector_index()` 是一次性构建/重建入口，不属于 inline 维护。

worker 入口：

```bash
# 生产常驻（一个进程可服务所有表；省略 --table-id 即可）
lakesoul-vector-maintenance --profile maintenance \
  --object-store-options /path/to/options.json

# 定时一次性处理某张表
lakesoul-vector-maintenance --table-id <uuid> --once \
  --object-store-options /path/to/options.json

# 显式触发一次 CONSOLIDATE（运维/测试）
lakesoul-vector-maintenance --table-id <uuid> --trigger-consolidation \
  --object-store-options /path/to/options.json
```

> worker 必须以能发布向量元数据的 role 连接：元数据表 owner 或 `BYPASSRLS` 服务角色。RBAC 部署中，租户 session 调用 `--once`、consolidation 会被拒绝；租户 session 的显式 GC 不会被准入（不回收任何对象）。请使用[工作空间与 RBAC](../../operations/workspace-and-rbac.md#索引元数据与向量维护)中说明的服务角色连接。

## 3. 一轮维护做了什么

### 3.1 catch-up（DATA → 索引）

1. worker 从维护队列/水位发现某分区有新数据版本；
2. 读取新数据文件，按文件在提交中的顺序建立 source rank；
3. 对未覆盖文件构建 delta segment，写入 staging，提交新的 `index_commit` 与 `index_source_snapshot`（source proof）；
4. 发布后 `vector_index_available` 与 epoch/guard 保持一致，查询可立即使用。

### 3.2 LIRE 局部 COW 折叠（Compaction）

当某 cluster 收到 delta posting 时，worker 在**同一个 generation 内**做局部重写：

- 把该 cluster 当前的 base 向量与新向量（应用 durable mutation 链）折叠成**一个新的 v0 base segment**；
- 以原子布局替换的方式发布新 commit：未变化的 cluster 仍指向原 segment；
- 一次 publication 把本轮所有被折叠的 cluster 打进**一个 pack 对象**，减少对象数与写放大；
- 成本与“被触达的 cluster 的当前数据量”相关，而不是整个 shard；相比全量重建显著便宜。

**段数上界**：`LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS`（默认 2，0 关闭）约束每个 cluster 的查询可见段数；worker 在段数超限时做局部折叠，保证查询不会因段数失控而线性变慢。

### 3.3 generation 比例重训（防止 centroid 漂移）

局部折叠会把 delta 信号折叠进 base，导致基于 delta 段的漂移信号消失。因此整 shard 重训使用 **durable mutation 链**作为信号：

- mutation 链记录“自上次重训以来变更的 key”，局部折叠**不会**清空它；
- 当 `变更行数 / 存活行数 > shard_max_delta_ratio`（默认 0.1）时，对该 shard 全量重训：重新 k-means、新 generation、原子切换、应用 mutation、清空链、重置对象布局；
- 重训节奏随**变更比例**而非绝对行数缩放：100k 行每轮 2% 变更约 5 轮一次；1000 轮 SIFT 实测共 **46 次**重训（约每 21 轮一次）；
- 切换是原子的：查询在切换完成前继续读旧 generation，source proof 保证不会混用。

### 3.4 并发控制与 fencing

- 每个 shard 同一时间只有一个 claim/lease owner（`claim_maintenance_actions`），staging 产物带 lease token，发布前校验 source proof/guard/epoch；
- 提交用 CAS/乐观并发；发现源数据或索引头已变化时放弃本次发布并重试，不覆盖别人的产物；
- `index_read_lease` 保护正在阅读旧快照的查询；GC 在删除前检查租约与 grace。

## 4. 运维参数与调优

| 参数 | 默认 | 说明 |
|---|---|---|
| `vector_index_maintenance` | `deferred`（新表自动写入） | 唯一支持的向量维护模式 |
| `vector_maintenance_mode` | `balanced`（新表自动写入） | worker 据此接管 catch-up/折叠/重训 |
| `shard_max_delta_ratio` | 0.1 | 整 shard 重训阈值（比例，与数据量无关） |
| `max_delta_ratio` | 1.0 | 显式增量构建/非 balanced 表的 per-cluster 重建阈值 |
| `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` | 2 | 每 cluster 查询可见段数上界；0 关闭 |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | 依部署 | 向量进程内存预算 |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | L2 段缓存（见缓存设计） |
| `--profile` | `maintenance` | worker 模式：`online`（50ms 轮询、catch-up 优先）或 `maintenance`（20ms 轮询、有界 consolidation） |
| `--max-segments-per-cluster` | maintenance profile 2–3 | 水位合并目标 |

- 写入规模大、churn 高：优先缩短 worker 轮询间隔或给 worker 更多并发（多进程按表/分区协调，claim 保证不重复）；
- 召回随时间下降：检查重训是否触发（mutation 链/ratio），必要时临时调小 `shard_max_delta_ratio` 强制更频繁重训（成本更高）；
- CDC/删除：worker 不自动发布 CDC 表的索引，需显式构建或专用路径；查询结果由原生 MOR/CDC 语义决定。

## 5. GC：为什么需要显式回收

索引对象是 MVCC 风格不可变对象：每次发布写新 pack/commit/selector/source proof，旧对象在 newer commit/generation 之后变成垃圾。回收有两条路径：

1. **automatic GC**（`--vector-gc-auto=true`）：bounded pass，按 generation/lease/grace 回收；
2. **显式 GC**：`table.gc_vector_index_objects(column="vec", grace_seconds=..., keep_generations=1)`（Python/运维）或分页显式 GC。

### 5.1 长跑实测发现的限制（已定位）

- auto-GC 在长跑中可能完全不删除：`retire_vector_objects` 有 **1024 commit / 16 MiB segments-json** 的 history 预算；每轮局部折叠写一条含上千 segment 描述的 commit，几百轮后历史达 ~125 MB，直接超预算而保守 defer（1000 轮实测 auto-GC **7,330 次 pass、objects_deleted=0**）；
- 分页显式 GC 也受同一 admission 限制；此外协议设计**刻意排除 same-generation replacement objects**，同 generation 内的旧 pack 要等 generation 切换后才可回收；局部折叠的重训周期（约 20 轮）决定了平台高度；
- 因此生产/长跑必须安排**显式 GC**（维护窗口）作为兜底。

### 5.2 已验证的运维方案

r8 1000 轮实测：每 3 分钟执行一次

```python
table.gc_vector_index_objects(column="vec", grace_seconds=0.0, keep_generations=1)
```

共 **197 次 pass，回收 26,334 objects / 30.7 GB**，把索引桶从峰值 ~1.24 GB 压到 **240–880 MB** 平台；磁盘稳定在 12–29 GB；查询 recall/p50/segK 不受影响（recall 0.9823–0.9909、p50 中位 2.89 ms、segK=1）。

注意：`grace_seconds=0` 适合可控基准/维护窗口；生产建议用覆盖读保护窗口的 grace（如 300–3600 s），或在低峰维护窗口执行。索引是可重建 sidecar，GC 的正确性边界由 source proof/lease/grace 保证。

RBAC 部署中，显式 GC 必须用服务角色连接（元数据表 owner 或 `BYPASSRLS`）；租户 session 的 pass 不会被准入，也不会回收任何对象。

### 5.3 体积参考（1000 轮、600k 行）

- 周期 GC 平台：桶 **240–880 MB**；
- 结束时 rebuild 后 **815 MB**，最终显式 GC 后 **568 MB / 135 packs**；
- after-GC 查询：p50 **3.57 ms**、p99 **5.54 ms**、recall **0.99**；
- 对比：SIFT 100k live 编码数据约 30 MB，桶中绝大部分是历史/待回收对象——不要把桶大小误读为“索引数据大小”。

## 6. 为什么不做 inline 自动维护

inline（写路径内建索引）实测的代价：

| 模式 | 单轮写入 | 写放大（严格 writer-byte） | segK |
|---|---:|---:|---:|
| inline | 0.5–2 s（重训轮 2 s+） | 13.05× | 2–8 |
| deferred + worker | **50–63 ms** | **6.25×** | **1** |

inline 的瓶颈是对象存储上传 + 每个 shard 的构建/重建都在写调用里串行；deferred 把维护移出临界路径，并用 claim/lease 协调，避免多 writer 竞争。迁移后旧 inline 表按 deferred 处理（不会静默重建），跑一次 worker 或显式 build 即可迁移。详细决策与数据见结果文档 §67 与[性能基准](benchmarks.md)。

## 7. 不变量与迁移建议

- 向量维护只写 sidecar 对象与向量专属元数据，**不改原生数据文件、事务/CAS、MOR/CDC、快照、分区、catalog 语义**；
- 写路径在索引发布失败时不回滚数据；索引可重建；
- 旧 inline 表：下一次写入按 deferred 处理；查询回退 exact，直到 worker/显式 build 发布 proof；
- 新表：自动 deferred+balanced；保持 worker 常驻即可自动维护；
- 需要立即索引：显式 `rebuild_vector_index()`（一次性、发布 source proof，不属于 inline 维护）；legacy `build_vector_index()` 需再跑 worker `--once`；
- RBAC 部署中向量账本属于服务端：租户可以写数据和文本索引行、读取向量元数据，但只有元数据表 owner 或 `BYPASSRLS` 服务角色可以发布/GC 向量元数据。

## 8. 故障排查

| 现象 | 检查 |
|---|---|
| 查询一直 exact fallback | `vector_index_available`、source proof 覆盖、epoch/guard、worker 是否存活、表是否 CDC |
| 索引桶持续增长 | auto-GC 是否全部 deferred（daemon 日志 `VECTOR_GC_AUTO`）、是否安排显式 GC、generation 是否在切换 |
| 段数/延迟增长 | segK 指标、CONSOLIDATE 是否执行、`LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` |
| 召回下降 | 是否触发重训（mutation/ratio）、构建顺序是否被打乱、是否有 stale source |
| 写入慢 | 是否仍有旧 inline 路径/显式 build 在写路径、worker 轮询/负载、对象存储 I/O |
