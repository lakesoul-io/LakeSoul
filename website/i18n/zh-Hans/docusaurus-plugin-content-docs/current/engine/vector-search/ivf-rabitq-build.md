---
sidebar_position: 6
sidebar_label: IVF-RaBitQ 构建优化
---

# IVF-RaBitQ 索引构建优化

本文说明 LakeSoul 向量索引的构建模型、每个阶段的优化点、并行与内存策略，以及可调参数和验证方法。查询侧优化见[查询优化](query-optimization.md)，缓存细节见[缓存设计](cache-design.md)，维护/压缩见[Upsert 与 Compaction](upsert-compaction.md)。

## 1. 索引模型与构建目标

LakeSoul 的向量索引是表上的**可重建 sidecar**，不改变原生数据文件、事务与 MOR 语义：索引只负责召回候选主键，最终行内容仍由原生 merge-on-read / CDC 墓碑 / 快照语义决定。

当前索引类型是 **IVF + RaBitQ**：

- IVF：用 `nlist` 个 centroid 把向量空间分簇，查询只探测 `nprobe` 个簇；
- RaBitQ：把簇内向量编码成 1–9 bit 的旋转量化码，配合每个簇的校正项近似距离；
- 定长/变长主键与向量列都支持；向量列必须是 `Float32` 定长列表，`dim` 与列长度一致；
- 索引按 `(partition, hash bucket)` 切成独立 shard；每个 partition 的每个 bucket 是一条独立的 index 链。

构建阶段的目标不是“最低构建时间”，而是在召回、查询延迟、索引体积、构建时间之间的可解释权衡。默认值（如 `nlist=1024`、`total_bits=7`）是 SIFT/GIST/GLOVE/DEEP 多数据集基准上的折中，详见[性能基准](benchmarks.md)。

## 2. 一条 shard 的构建流水线

构建器按 shard 独立执行，典型阶段（`build_vector_index` 的日志会打印各阶段耗时）：

```text
读入 shard 的 active data files（按源文件 rank 顺序）
        │
        ▼
reservoir sampling（采样训练集，上限 = nlist × sample_per_centroid）
        │
        ▼
k-means（默认 15 轮迭代）得到 nlist 个 centroid
        │
        ▼
生成旋转矩阵（FhtKac 默认；可选 Fht / random / none）
        │
        ▼
stream rotate：按块旋转样本/向量
        │
        ▼
stream GEMM：批量分配到最近 centroid（分块 GEMM，避免 O(nlist×n) 的大矩阵）
        │
        ▼
stream quantise：RaBitQ 量化（core 码 + ex 扩展码）并写入簇缓冲区
        │
        ▼
flush_pending：生成不可变 segment（SEGV2 格式，v2 段支持 core 常驻 + ex 按需读取）
        │
        ▼
写对象存储 → 提交 index_commit（含 segment 列表、mutation 链、header）
```

### 2.1 采样与 k-means

- 采样使用 **reservoir sampling**，避免把完整 shard 读入内存；reservoir 最多保留 `min(shard_rows, nlist × sample_per_centroid)` 条训练向量（默认 `sample_per_centroid=64`，即每 centroid 64 条），第二遍仍会流式量化并写入 shard 的全部向量；
- `sample_per_centroid` 可配置（`1`–`4096`）：默认 `64`；高维或多模态数据在 centroid 质量或召回不足时可调到 `128`/`256`。小 shard 会自动使用全部行，因此不需要按 shard 行数配置；训练内存与 k-means 时间随 `nlist × sample_per_centroid × dim` 增长；
- k-means 默认迭代 15 轮，使用固定种子（默认 42）保证同一输入可重复；
- 训练目标为 L2 / inner product / cosine 对应的距离度量（cosine 会先归一化向量）。

### 2.2 旋转与 GEMM

- 默认 `rotator_type="FhtKac"`（快速 Hadamard 变体）：旋转把向量能量摊平，显著提高低 bit 量化的精度；
- `stream rotate` 分块处理，避免一次性物化旋转后的全量数据；
- `stream GEMM` 用分块矩阵乘计算“块 × centroid”的分配，把内存从 `O(n × nlist)` 降到 `O(block × nlist)`，这是大表构建不会 OOM 的关键。

### 2.3 量化与 segment

- 每个向量写 `total_bits` 位/维的 core code，并生成 ex 扩展码；
- v2 segment 把 core 区与 ex 区分离：查询只常驻 core，命中候选后再按偏移读取 ex 字节（**零拷贝**，见缓存设计）；
- 同一 cluster 可能有多个 segment（base + delta/局部重写段）。查询时多段的簇会退化为 resident 解码，这是为了正确性不依赖缓存；
- 构建出的文件名带随机后缀，写入对象存储后提交 `index_commit`；提交是 CAS/乐观并发，不触碰原生数据 commit。

## 3. 并行、分片与内存预算

- **分片并行**：shard 之间互相独立，构建器可以按 shard 并行（Python 侧由 worker/daemon 决定并行度；`build_vector_index` 默认按分区和 bucket 展开）；
- **单 shard 内部流式处理**：采样、rotate、GEMM、quantise 都按块处理，内存占用与 shard 大小基本无关；
- **内存预算**：查询准入默认使用内部自适应预算（机器/cgroup 内存 40%，1–32 GiB），可用 `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` 覆盖；没有公开的向量内存环境变量。构建内存属于调用方 DataFusion session/worker 配置；构建和查询共享同一进程时建议给构建留出余量；
- **v2 段布局**减少常驻内存：缓存的单 segment 簇通过 mmap 访问 binary codes、keys、标量列与 ex payload，仅复制少量每批 FastScan f32 参数；多 segment 或未命中缓存的簇走 resident 解码。这对 GIST/Deep 这类大 dim 数据集尤其重要。

## 4. 构建入口与触发方式

| 入口 | 用途 | 说明 |
|---|---|---|
| `table.build_vector_index(column=..., rebuild=False)` | 一次性增量构建/补建 | 从完整 active shard 快照出发，只处理未覆盖的新文件并发布 source proof；分区快照推进但文件未变的 shard 会刷新 proof |
| `table.build_vector_index(..., rebuild=True)` / `rebuild_vector_index()` | 全量重训 | 从 active files 重新训练 centroid，新 generation 原子切换并发布 source proof（全表 rebuild 推进 epoch） |
| `lakesoul index_maintenance`（`--once` 或 daemon） | 生产内索引发布 | 通过 claim/lease/staging 做 catch-up、同代有界 encoded-run 合并、比例重训与自动 GC |
| Python `build_table_index("vector", rebuild=True)` | 基准/测试驱动 | 与上面 rebuild 等价，bench 脚本使用该入口 |

**deferred 模式下写路径不会构建索引**：写入只提交数据（通常 ~50 ms），索引由维护 worker 或上述显式入口发布。RBAC 部署中，上述所有显式向量发布入口都需要元数据表 owner 或 `BYPASSRLS` 服务角色；租户可以读取索引，但不能发布向量元数据。同一个统一 worker 也执行自动文本补建，而 `public.text_maintenance_queue` 仅限 owner，因此文本补建必须以元数据表 owner 运行；`BYPASSRLS` 服务角色不能消费该队列。详见 [Upsert 与 Compaction](upsert-compaction.md) 与[工作空间与 RBAC](../../operations/workspace-and-rbac.md#索引元数据与向量维护)。

## 5. 构建优化清单（按收益排序）

1. **流式 + 分块 GEMM**：避免 `n × nlist` 距离矩阵，内存与 shard 大小解耦；
2. **v2 段 core/ex 分离**：缓存的单 segment 簇通过 mmap 访问 binary codes、keys、标量列与 ex，堆内只保留小型元数据/参数，降低 L1 压力；
3. **确定性采样与固定种子**：构建结果可复现，重建/回滚可对比；
4. **shard 并行**：4 个 hash bucket 天然四路并行，构建时间近似线性下降；
5. **增量 delta 构建**：catch-up 只索引新文件，不重写历史段；
6. **同代合并代替全量重建**：只重写收到 delta 的 cluster/run（局部折叠或有界 encoded-run 替换，见 Upsert 文档），维护成本 ∝ 变更量；
7. **generation 重训节流**：整 shard 重训只在 `changed_rows/live_rows > shard_max_delta_ratio` 时触发，默认 0.1；避免每轮全量重写；
8. **合理 nlist/bits**：`nlist` 越大召回越高但构建/内存越大；`total_bits` 7 是默认折中，1–9 可调（5 位以下适合内存敏感场景）；
9. **对象存储写放大控制**：一次 publication 尽量合并 segment，减少 index commit 与对象数量；
10. **构建失败不影响写成功**：索引是派生对象，构建失败按 deferred 语义重试，不改变已提交数据。

### 5.1 关于 `faster_config`

`use_faster_config=True`（默认）使用更快的 k-means/量化配置；对召回极其敏感的场景可以关闭，用更精确但更慢的配置做离线重建。构建参数（nlist/sample_per_centroid/bits/rotator/seed）建议固定在表声明里，避免不同构建路径产生不一致的索引。

## 6. 典型构建耗时参考

同一台机器、100k 行 SIFT（dim128，nlist=1024，bits=7）：

- 显式/worker 构建（4 shard）总计约 **10 s**（`bench.py`/`upsert_compaction.py` 的 `build_s` 字段）；
- 20 轮 deferred 长稳中的初始构建约 **3.9 s**（100k 行、4 shard，含 worker 轮询等待）；
- 1000 轮长稳中，重建（`rebuild_s`）约 **23.5 s**（600k 行、4 shard，全量重训）。

这些数字包含对象存储 I/O 与元数据提交；绝对时间随机器、对象存储与并发变化，**看趋势与阶段占比，不要跨机器比较绝对值**。更完整的构建/查询基准见[性能基准](benchmarks.md)。

## 7. 容量规划与调参建议

| 参数 | 默认 | 建议 |
|---|---|---|
| `nlist` | 1024（SIFT/Deep/Glove），256（GIST 等） | 数据量小时可降到 `sqrt(rows)` 量级；召回优先可增大，但构建和常驻 centroid 内存同比增加 |
| `sample_per_centroid` | 64 | 每个 centroid 的训练向量数；64 保持原构建开销，高维或召回敏感 shard 可用 128/256；内存约 `nlist × sample_per_centroid × dim × 4`（另加旋转副本） |
| `total_bits` | 7 | 7 为通用折中；8–9 提升召回但索引更大；1–5 用于内存受限或高压缩场景（需实测召回） |
| `rotator_type` | `FhtKac` | 一般不需要改；随机旋转更慢 |
| `hash_bucket_num` | 4 | 影响 shard 并行度与单 shard 行数；过小会放大单 shard 构建时间 |
| `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` | 内部自适应预算 | 查询侧准入上限；构建内存需单独通过 DataFusion/worker 配置控制 |

## 8. 验证与诊断

- 构建日志包含各阶段耗时（rotate reservoir / k-means / stream rotate / stream GEMM / stream quantise / flush_pending），据此判断瓶颈；
- `build_vector_index` 返回 `partitions_processed`、`shards_succeeded`、`details`，可用于校验每分区/每 bucket 都成功；
- 索引构建后检查 `vector_index_available`、source proof 与 index commit；查询可用性见[查询优化](query-optimization.md)；
- 构建的稳定性边界：单 shard 构建失败不会回滚数据；重复构建是幂等的（CAS 失败会重试/交给 worker）。

## 9. 边界与不变量

- 构建只写向量 sidecar 对象与向量专属元数据（index_shard/index_commit/staging/source proof），**不修改原生数据文件、事务提交语义、MOR/CDC/快照/分区/catalog 行为**；
- 索引是可重建派生对象：任何构建产物都可以安全丢弃并重建；
- 构建必须保持 active 文件列表的 data-commit 顺序：builder 按输入顺序分配 source rank，rank 越大越新；重排文件列表会让旧向量压过新版本，导致 recall 下降；
- 同 generation 内局部重写不改变 generation 号；只有重训会生成新 generation。
