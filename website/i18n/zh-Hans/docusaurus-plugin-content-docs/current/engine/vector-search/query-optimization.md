---
sidebar_position: 7
sidebar_label: 查询优化
---

# 向量查询优化

本文说明 LakeSoul 向量检索的查询路径、可用性与回退语义、候选召回与精确校验、SQL/原生批量/pgwire 三条入口的差异，以及可调参数和基准数据。索引构建见 [IVF-RaBitQ 构建优化](ivf-rabitq-build.md)，缓存见[缓存设计](cache-design.md)，维护语义见 [Upsert 与 Compaction](upsert-compaction.md)。

## 1. 查询路径总览

```text
SQL:  SELECT ... ORDER BY array_distance(vec, $q) [WHERE ...] LIMIT k
Python: table.search() / search_batch()
        │
        ▼
规划器识别 vector index 可用性（availability + source proof + epoch）
        │
        ├── 可用：LakeSoulVectorSearchExec
        │       ├── 解析 shard / 获取 index snapshot（可选 prepared snapshot 复用）
        │       ├── 选择 nprobe 簇 → 并行 shard 探测 → 合并候选
        │       ├── 过滤/CDC/墓碑处理（候选校验或 exact 重查）
        │       └── rerank = index（返回近似距离）或 exact（读向量重排）
        │
        └── 不可用/未覆盖：exact scan 回退（结果正确，无 ANN 加速）
```

LakeSoul 的向量检索是**表上的二级索引查询**，不是独立向量数据库：ANN 只负责召回候选主键，行内容、并发提交、删除墓碑、快照与时间旅行仍由原生湖仓读路径保证。

## 2. 可用性、快照与回退语义

查询是否走索引由三件事共同决定：

1. **声明与可用性**：表有 `vector_index_columns`，且 `vector_index_available` 为真；
2. **source proof**：index_commit 记录了它覆盖的数据文件/分区版本，并与表 guard（schema/properties/分区）匹配；过期或未覆盖的索引快照不会被用于当前数据版本；
3. **epoch/fencing**：`vector_index_epoch` 防止旧安装/旧 table guard 的索引被当前规划器使用（drop/rebuild 会推进 epoch）。

deferred 模式下的关键行为：**写入只提交数据，索引由维护 worker（或显式 build）异步发布**。在 source proof 就绪前：

- 查询仍然正确：未覆盖的文件走 exact scan；已有覆盖的旧文件可走“索引 + exact 重查”混合路径；
- 规划器可能把 `ORDER BY distance LIMIT k` 下推为 index-only 路径，因此数据版本与索引版本不一致时以 source proof 为准，不会返回错误结果；
- 想让索引立即生效：调用任意公开的 Python 向量构建入口（`build_vector_index()`、`rebuild_vector_index()` 或指定分区 rebuild），或保持维护 worker 运行；它们都会发布 source proof。

## 3. 候选召回与精确校验

### 3.1 nprobe 与 top-k

- `nprobe` 决定探测多少个簇；默认与数据集相关（SIFT 128，GIST 64 等）。增大 `nprobe` 提升召回，但线性增加探测成本；
- `top_k` 是最终返回行数；索引候选数会按 `top_k_padding`/overfetch 放大，保证过滤/墓碑后仍能凑够结果；
- 多 shard 结果按距离合并后取全局 top-k；`parallelism` 控制并行探测的 shard 数。

### 3.2 过滤（WHERE）与候选覆盖

- 带 `WHERE` 的 vector 查询不会直接返回“过滤前 top-k 再丢行”，而是**先召回更大的候选集**，再用原生 reader 做谓词/墓碑校验，必要时扩大 overfetch 直到凑够或达到上限；
- 候选文件的覆盖校验必须依据 index_commit 的**commit 级 `covered_files`**（source-proof 提交不再把每个 segment 的 `data_files` 复制到所有 cluster）。若仍按 per-segment 列表校验，deferred/filtered 查询会误判未覆盖并退化为 limit-before-filter；该问题已修复（候选覆盖为 O(files)）；
- CDC 表（`use_cdc` / 删除墓碑）由 native MOR reader 处理；统一维护 worker 会自动发布 CDC 表索引，其证明携带 `cdc_visibility_complete`。未覆盖的 CDC 尾部在追平前回退精确扫描；缺少完整 CDC 证明的索引提交不用于 index-only 排序。

### 3.3 rerank：index vs exact

| rerank | 行为 | 适用 |
|---|---|---|
| `index` | 直接使用 RaBitQ 近似距离排序，读 payload 仅用于返回列 | 低延迟、可接受近似距离 |
| `exact` | 用候选主键回读向量做精确距离重排（配合 `exact_overfetch` 扩大候选池） | 距离精度敏感、与暴力结果对比 |
| 默认 | 查询会做 exact 候选重查（命中候选后校验），保证结果与精确 top-k 一致；可用 session 选项关闭/调整 | 通用 |

- `exact_overfetch` 决定 exact rerank 的候选倍数；过小可能漏掉真 top-k，过大增加随机读；
- `deferred_payload=true`（默认）为两阶段读：先只读主键/距离，再按 limit 读 payload 列，避免为丢弃的候选读大列；详情见 API 文档。

## 4. 批量、并行与内存

- **原生批量入口** `search_batch`：一次调用处理多个查询向量，内部按窗口批量探测；比逐条调用减少重复的 snapshot 解析与租约开销；
- **prepared snapshot 复用**：同一数据/索引版本下连续查询只准备一次 snapshot；head token 变化时自动失效；
- **并行度**：`parallelism` 控制 shard 探测并发；过高会放大对象存储/CPU 争用；
- **内存预算**：查询侧有独立的 query memory budget（大索引懒加载簇 core、按需读 ex）；超出预算会给出可操作的错误，而不是静默换页；
- 大结果集建议分页；batch 查询的返回格式与单条查询一致（保留 qid/rank）。

## 5. 缓存与查询延迟

查询延迟主要由三部分组成：**snapshot/元数据解析 + 候选簇加载（L1/L2）+ 精确重查/返回列读取**。

- L1（进程内存）：cluster 元数据（很小）、query snapshot 与每查询工作缓冲；FastScan codes/keys/标量列/ex 与 decoded blocks 来自本地 mmap/page cache；
- L2（本地 SSD 索引段缓存）：整段文件缓存，命中后 core 常驻、ex 零拷贝读取；
- L3（对象存储）：未命中时回源；冷启动/首次查询明显慢于稳态。

缓存容量、映射数上限（mmap LRU）、小段 heap-read 等细节见[缓存设计](cache-design.md)。原则：**L2 预算至少覆盖索引热集**；预算不足时查询会退化为 resident 解码，吞吐下降但结果仍正确。

## 6. 已做的查询优化（含修复）

1. **删除重复探测**：早期 `NativeBatchSnapshot::search` 同时保留并行实现与顺序实现，顺序体缺少 `return` 导致每次查询把每个 shard 探测两遍（EXPLAIN 指标翻倍、p50 约翻倍）。删除后 p50 从 ~4.1 ms 降到 ~2.2–2.6 ms（SIFT 100k）。
2. **snapshot 缓存与批量准备**：同 head 的连续查询复用 prepared snapshot，减少元数据解析与租约获取；
3. **候选覆盖校验 O(files)**：commit 级 `covered_files` 替代 per-segment 扁平化，避免 O(segments×files)；
4. **filtered 查询的覆盖证明**：优先使用 commit 级覆盖列表，保证 deferred 索引上的 `WHERE + ORDER BY LIMIT` 走正确的候选路径；
5. **两阶段 payload**：先主键/距离，后按 limit 读 payload；
6. **shard 级并行 + 懒加载**：只加载探测到的簇，cold cluster 按需解码；
7. **EXPLAIN 可观测**：查询计划/指标可显示 index shard 数、探测窗口、候选数，便于定位回退与重复探测。

## 7. 典型延迟数据

- SIFT 100k，nlist=1024，nprobe=128，top_k=100：稳态 p50 **2.2–2.6 ms**（100 轮基准）；1000 轮长稳（数据增长到 600k）p50 中位 **2.89 ms**、p99 中位 **6.92 ms**，recall 0.9823–0.9909；
- 首次冷查询/缓存未命中可达数十毫秒；批量/预热后进入稳态；
- filtered 查询的延迟取决于过滤选择率与 overfetch；高选择性过滤仍可能回退到 exact scan（正确但更慢）。

绝对值随机器、对象存储和并发变化，基准方法见[性能基准](benchmarks.md)。

## 8. 调参速查

| 参数 | 默认 | 影响 |
|---|---|---|
| `lakesoul_vector_search.nprobe` | 依数据集（如 128） | 召回↑/延迟↑ |
| `lakesoul_vector_search.top_k` / SQL `LIMIT` | 调用方 | 返回行数与候选成本 |
| `lakesoul_vector_search.parallelism` | 1 | shard 并行度 |
| `lakesoul_vector_search.rerank` | `index`/默认精确校验 | `exact` 更准但读放大 |
| `lakesoul_vector_search.exact_overfetch` | 依场景 | exact 重排候选倍数 |
| `lakesoul_vector_search.deferred_payload` | `true` | 两阶段读 payload |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | 内部自适应预算（机器/cgroup 内存 40%，1–32 GiB） | 向量查询内存准入上限 |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | 共享索引/派生磁盘缓存（向量 segment + PK locator 索引），影响稳态延迟 |

## 9. 诊断与常见问题

- **查询没走索引**：检查 `vector_index_available`、source proof 是否覆盖当前数据版本、epoch 是否被 drop/rebuild 推进；deferred 表需 worker 发布；
- **p50 随轮次增长**：检查是否有重复探测、snapshot 是否复用、段数是否失控（segK 由内置维护预设的有界合并控制：收到 delta 的 cluster 会被替换成 1 段；`LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS` 只作用于 Python 增量构建路径，不约束查询）；
- **p99 尖峰**：GC/重建与查询并发、对象存储抖动、L2 miss 都会放大 p99；用 `LAKESOUL_VECTOR_*_TIMING`/`VECTOR_READ_PHASE` 等诊断变量分解；
- **过滤结果不足**：检查 overfetch、墓碑/CDC 语义与候选覆盖；过滤路径不会以错误结果换速度；
- **CDC 表**：统一维护 worker 会自动发布带 `cdc_visibility_complete` 证明的 CDC 表索引；如果证明缺失/不完整或 CDC 尾部尚未覆盖，查询回退精确扫描/原生 reader 路径，结果仍以原生 CDC 读为准。

## 10. 不变量

- 任何优化都不改变原生数据文件、事务 CAS、MOR/CDC、快照/时间旅行、分区与 catalog 语义；
- 索引只影响“如何召回候选”，最终返回行与顺序由查询语义（距离 + LIMIT + 过滤）决定；
- 查询在索引不可用时必须回退 exact scan 且结果正确；索引可用时 exact rerank 保证与暴力结果一致。
