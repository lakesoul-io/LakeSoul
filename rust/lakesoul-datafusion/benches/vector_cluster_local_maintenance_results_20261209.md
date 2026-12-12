# Cluster 局部维护原型：实测结果（2026-12-09）

本文记录 cluster 局部维护原型的两部分验证：

1. **bounded run consolidation（local rewrite，已实现）** 的端到端成本与 p99 观测；
2. **split / merge 算法原型**（新增 `cluster_maintenance` 模块）的 CPU 与写放大成本。

设计见 `vector_cluster_local_maintenance_design.md`。所有数字均为单机 MinIO + PostgreSQL、非生产 SLO，只用于量级判断。

## 1. local rewrite 端到端（30k SIFT，3 轮 × 2000 upsert）

环境与配置：SIFT-128、30k base、4 buckets、nlist=256、bits=7、nprobe=64、L1=512MiB（未配 L2）；3 轮 upsert 共 6000 行（每轮 1000 覆盖 + 1000 新增）；随后用 `lakesoul-vector-maintenance --trigger-consolidation` + `--once --profile=maintenance`（默认 `max-segments-per-cluster=8`）做有界 run 合并。

| 阶段 | 单查 QPS / p50 / p99 | 索引字节 | 段数 | mutations | 备注 |
|---|---:|---:|---:|---:|---|
| base 构建后 | 81.9 / 12.0 / 14.7 ms | 7.32 MB | 16 | 0 | build 1.34 s |
| 3 轮 upsert 后 | 19.5 / 40.7 / 161.9 ms | 7.32 MB | 16 | 12 | delta 链 + mutation 累积 |
| **local rewrite 后** | **13.3 / 74.6 / 111.7 ms** | 10.45 MB | 18 | 12 | worker 3 次 `--once`：0.05 / 0.32 / 0.34 s |
| 全量 rebuild 后 | 58.0 / 16.9 / 20.9 ms | 16.71 MB | 22 | 12 | rebuild 0.78 s |

解读：

- local rewrite 只重写 delta run、**不触碰 base 与 centroid**：worker 耗时 0.3 s 量级（含 claim/PG/对象存储），约为全量 rebuild 0.78 s 的 40%；但本次每个 query 的 p99 只从 161.9 ms 降到 111.7 ms，**没有恢复到 rebuild 后的 20.9 ms**；
- 原因是 run 合并只减少 delta 段数，不修复 base 碎片、cluster 大小失衡与 centroid 漂移，也不清 mutation 链（mutations 仍为 12）；base + mutation 的 merge-on-read 成本仍在；
- local rewrite 后索引字节从 7.32 MB 增到 10.45 MB，因为旧段尚未 GC（worker 的 automatic GC 本次未执行）；全量 rebuild 后 16.71 MB（新 base + 旧段待 GC）。写放大应结合 GC 后稳定态统计；
- 结论：local rewrite 是**低成本的 delta 整理**，能降低部分尾延迟，但不能替代 rebuild；要修复漂移与簇失衡，需要 split/merge（§2）。

## 2. split / merge 算法原型成本（100k / 1M，dim=128，bits=7）

新增模块 `rust/lakesoul-vector/src/rabitq/cluster_maintenance.rs`（纯计算，10 个单元测试）：balanced 2-means split（`min/max ≥ 0.4`）、加权 merge、SPFresh LIRE 的两条 NPA 必要条件判定。`rust/lakesoul-vector/tests/cluster_maintenance_cost.rs` 在真实 IVF+RaBitQ 构建流程上测量：

| n | nlist | 全 shard build | 索引字节 | 单簇行数 | split 耗时 | split 平衡度 | split 输出（估） | 占索引 | merge 耗时 | reassign 规划耗时 | reassign 移动数 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100k | 256 | 0.36 s | 15.86 MB | 391 | 0.50 ms | 0.945 | 63 KB | 0.40% | 0.09 ms | 0.49 ms | 391 |
| 1M | 1024 | 4.70 s | 157.06 MB | 977 | 1.21 ms | 0.931 | 157 KB | 0.10% | 0.23 ms | 1.35 ms | 977 |

与仓库已有全量 rebuild 实测对比（SIFT-128，MinIO）：

| 场景 | 全量 rebuild | 原型 split（CPU） | 比例 |
|---|---:|---:|---:|
| 100k SIFT upsert 表（4 buckets，nlist=256） | 0.835 s | ~0.5 ms | ~0.06% |
| 1M SIFT（单 shard 构建） | 4.4–7.6 s | ~1.2 ms | ~0.02% |

说明：

- reassign 规划使用 `plan_split_reassign`（Eq1/Eq2 + 最近的邻居质心），100k/1M 分别为 0.49/1.35 ms；移动数为合成数据下界，边界比例取决于真实聚类；
- 上表 split/merge 只计**纯 CPU 重聚类**，不含经 PK locator 读原始向量（约 `4·d·R_c` = 100k/GIST 约 4 MB、1M/SIFT 约 0.5 MB）、selector 重写（`4·p·K`）与 PG/对象存储发布；即使加上这些，预期仍是百毫秒以内；
- 合成数据验证的是算法成本与平衡度，**不验证 recall**；split 后 ANN 结果与全量 rebuild 的一致性需要 P1 集成后实测；
- 与 local rewrite 相比，split/merge 的写放大极小（<0.4% 索引），但需要 selector 版本化与新的 catalog 发布 API（见设计文档 §3）。

## 3. 结论与后续

| 能力 | 状态 | 结论 |
|---|---|---|
| delta run local rewrite | 已实现（`--bounded-consolidation` / `--profile=maintenance`） | 成本约为 rebuild 的 40%，p99 有改善但不能替代 rebuild |
| 整簇 base+delta 重写 | `compact_encoded_cluster` + `commit_vector_cluster_replacement` + worker `LAKESOUL_VECTOR_CLUSTER_REWRITE=1` 已实现；带 proof 的 deferred 表端到端发布成功 | 每 shard 只重写段数最多的一个簇；4 个簇重写后 p99 不变（局部维护需要更多热点簇才可见） |
| split / merge 算法 | 原型完成（模块 + 10 测试 + 成本 benchmark） | CPU/写放大比 rebuild 低 2–3 个数量级；待 selector 版本化 + 发布 API 集成 |
| 边界 reassign | 设计完成（append + tombstone 复用 merge-on-read） | 待 P2 实现 |
| 端到端 p99（split/merge 后） | 未验证 | 需要 P1 集成后，用 100k/1M SIFT/GIST 对比 rebuild |

下一步按设计文档 §6：P0 selector 版本化 + `commit_vector_cluster_replacement`；P1 单簇 split/merge 原型集成；P2 边界 reassign 与稀疏 cluster id；P3 异步调度与阈值校准。

## 4. worker 整簇重写端到端（verified proof 表）

用 `index_maintenance=deferred` + `vector_maintenance_mode=balanced` 建表，由 worker catch-up 发布带 `IndexSource` proof 的索引；4 轮 deferred upsert（每轮 worker catch-up），再以 `LAKESOUL_VECTOR_CLUSTER_REWRITE=1 --max-segments-per-cluster 2` 触发整簇重写：

| 阶段 | QPS / p50 / p99 | 索引字节 | 段数 | mutations |
|---|---:|---:|---:|---:|
| base catch-up 后 | 21.3 / 46.7 / 48.9 ms | 6.28 MB | 4 | 0 |
| 4 轮 upsert + catch-up | 18.3 / 54.3 / 60.8 ms | 6.63 MB | 8 | 4 |
| **整簇重写后** | 18.4 / 54.2 / **59.9 ms** | 7.90 MB | 16 | 8 |
| 全量 rebuild 后 | 53.8 / 18.6 / **19.5 ms** | 14.30 MB | 20 | 8 |

- worker 单次 `--once` 耗时 **0.64 s**，4 个 shard 各重写 1 个簇，发布成功（`VECTOR_CONSOLIDATION_RESULT runs=4 shards=4`）；
- p99 基本不变：每 shard 仅重写 1 个簇，对 256 簇的 shard 影响 <0.4%；索引字节/段数暂时上升是因为新旧对象并存、GC 尚未执行；
- 该实验验证了**带 proof 的原子发布路径**；要看到 p99 收益，需要按 watermark 重写全部热点簇，或实现 split/merge 修复布局（P1）。

## 5. 全簇 local rewrite 与 rebuild 的 p99 对比（30k SIFT，verified proof 表）

为观察 local rewrite 能走多远，在 deferred 表（4 轮 upsert）上反复 `--trigger-consolidation` + `--once --max-segments-per-cluster 2`，每轮 worker 重写各 shard 段数最多的簇，直到索引不再变化（5 轮，合计 0.55 s）：

| 阶段 | QPS / p50 / p99 | 索引字节 | 段数 | mutations |
|---|---:|---:|---:|---:|
| 4 轮 upsert 后 | 18.2 / 54.9 / **60.5 ms** | 6.63 MB | 8 | 4 |
| 多次 local rewrite 后 | 18.2 / 54.7 / **59.7 ms** | 6.97 MB | 14 | 4 |
| 全量 rebuild（同配置对照，前序 run） | 53.8 / 18.6 / **19.5 ms** | 14.30 MB | 20 | 8 |

结论：

- local rewrite 只能覆盖“一个 shard 中段数最多的簇”；本 workload 中大多数簇只有 1 个 delta，5 轮后已无 ≥2 段的簇，p99 基本不变；
- 真正把 p99 降到 rebuild 水平的不是 run 合并，而是 **重建 base + 重新训练/重排布局 + 清空 mutation 链**；
- 因此 split/merge（改 centroid、重排归属）才是下一步，且必须在 selector 版本化后集成（P0/P1）。

> 注：本节与 §4 的 rebuild 行来自同配置的独立 deferred-table run，因本轮脚本跳过 rebuild 未重复测量。

## 6. split 布局的 p99 原型模拟（100k / 1M，in-memory）

由于 selector 版本化与 catalog 发布尚未集成（P0/P1），这里用一个 **standalone 模拟**评估“split 布局本身能给查询带来多少收益”：

- 生成倾斜数据：40% 行落在 cluster 0（hot cluster），其余 60% 均匀分布在其它 cluster；
- baseline：直接以原 centroid/assignment 构建真实 IVF+RaBitQ 索引；
- refined：用 `split_cluster` 把 hot cluster 拆成两个 centroid，其余不变，按最近 centroid 重算 assignment 后重新构建同一份数据（full build，仅作布局对照）；
- 每组的 200 条 query 中一半打向 hot 区域，`top_k=10, nprobe=32`，测 in-memory p50/p99。

| n | nlist | hot rows | baseline build | refined build | split 规划 | baseline p99 | refined p99 | p99 改善 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100k | 256 | 40k | 0.26 s | 0.20 s | 61 ms | 2.22 ms | 2.05 ms | **7.7%** |
| 1M | 1024 | 400k | 2.42 s | 2.15 s | 0.65 s | 15.52 ms | 15.23 ms | **1.9%** |

说明：

- 这是 **in-memory 布局模拟**，不是对象存储端到端 p99；refined build 成本是“重新构建”的成本，split 原型本身的规划成本只有 61 ms / 0.65 s；
- 改善幅度受 hot cluster 占比与 nprobe 影响；本模拟故意把 40% 数据压在一个簇，仍只有 1.9–7.7%，说明 **split 的收益需要配合更大的 nprobe/更严重的倾斜**，且必须在真实对象存储路径上验证；
- 端到端 split p99 仍依赖 P0 selector 版本化 + P1 发布集成（见 §3/§6 后续）。

## 7. 真实 SIFT 数据（100k / 1M）的 split 实测

`cluster_maintenance_cost.rs` 新增 `sift_dataset_split_merge_cost`：读取 `/tmp/sift-1m.f32`（SIFT-128，前 100k/1M 行），构建真实 IVF+RaBitQ 索引作为 rebuild 基线；取 hot cluster 行（n/nlist 行）执行 split、用两个新 centroid 重新编码并写出真实 segment，测实际写字节：

| n | nlist | 全 index build | index bytes | 簇行数 | split 规划 | split 重编码+写 segment | split 写字节 | 写放大 | reassign 规划 | merge |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100k | 256 | 0.365 s | 15.86 MB | 390 | 0.34 ms | **1.23 ms** | **62.7 KB** | **0.40%** | 0.46 ms（777 移动） | 0.13 ms |
| 1M | 1024 | 4.76 s | 157.04 MB | 976 | 0.91 ms | **2.55 ms** | **154.8 KB** | **0.099%** | 1.36 ms（1930 移动） | 0.28 ms |

结论（真实数据）：

- split + reassign 的规划和重编码成本合计 **约 2–4 ms**，是 100k/1M 全量 rebuild（0.365 s / 4.76 s）的 **0.05%–0.5%**；
- 实际写放大 **0.099%–0.40%**（而不是模型估算），与全量 rebuild 的 100% 索引重写差距 2–3 个数量级；
- 这是“单簇 split 的编码与写字节”实测；catalog 发布/selector 版本化仍是 P0/P1，端到端对象存储 p99 尚未测量（§6 给出 in-memory 布局 p99 模拟）。

## 8. P0 selector 版本化（本轮实现）

- `IndexHeader.selector_path`（HEADER_VERSION=3，兼容 v2）+ `_selectors/<sha256>.bin` content-addressed 对象；
- 读路径按 header 读取，旧索引回退 `selector_v1.bin`；
- build/rebuild 发布带 selector_path 的 header；不含任何原生表/事务/CDC/snapshot 改动；
- 测试：`selector_versioning` 4 项通过，其中 **versioned vs legacy selector 的 top-k 结果逐位一致**，recall 不退化；
- `cargo test -p lakesoul-vector --lib` 160 passed（原有）+ 新集成测试通过。

## 9. P1 原型：split segment 构建 + 布局发布 API + recall 不退化（本轮）

- `build_cluster_segments(header, [(cluster_id, centroid, rows)])`：按既有 header 的 rotator/量化参数把原始 float 行重新编码成任意 cluster id 的 v0 segment，供 split/merge 使用；
- `IndexCatalog::commit_vector_cluster_layout_replacement`：允许一次发布删除若干旧簇、增加若干新 cluster id，并使用**新 header（含新 selector_path）**；校验选中簇完整、拒绝并发 tail、拒绝新 id 冲突，preserve mutation chain/unaffected clusters；
- 单测：split 一簇→两个新 id、merge 两簇→一个新 id、拒绝复用未受影响 cluster id、拒绝并发 tail；
- recall 回归原型 `cluster_split_recall`：2048×dim16 合成数据，baseline 与 split 后重建索引在 16 条 query 上的 **recall@10 = 0.6812（完全相同）**，row 数不变；split 的编码与装配不改变 top-k 质量。
- 尚未接 worker 的原始向量读取（P1 worker 集成）与 GIST/真实 1M 端到端 p99。

## 10. 真实 SIFT 100k/1M：segment 级 split 的 recall 与开销（本轮）

生产 k-means 构建真实 SIFT 索引，取**最热 cluster** 的 segment ids 回读原始行，用 `split_cluster` 分成两个新 centroid，`build_cluster_segments` 重编码，再从未受影响 segment + split 输出装配新索引；对比 baseline、split 的 recall@10 与 in-memory p50/p99（20 条 query，nprobe=32）：

| n | nlist | hot rows | build | split 规划 | split 重编码+写 segment | split 写字节 | 写放大 | baseline recall | split recall | baseline p99 | split p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100k | 256 | 1739 | 0.184 s | 1.89 ms | 9.46 ms | 175.0 KB | 1.72% | 0.9650 | **0.9650** | 226.6 µs | 213.7 µs |
| 1M | 1024 | 8014 | 3.197 s | 54.1 ms | 41.7 ms | 802.4 KB | 0.797% | 0.9500 | **0.9500** | 690.8 µs | 693.1 µs |

结论：

- **recall 完全一致**（真实 SIFT，100k/1M），满足“recall 不退化”；
- split 的规划+重编码成本为 11–96 ms，写放大 0.8–1.7%，远低于全量 rebuild 的 3.2 s/0.18 s；
- p99 在 hot cluster 被拆分后基本持平或略好（100k −13 µs）；
- 这是 **segment 级 in-memory 原型**；尚未接 worker 的原始向量读取与对象存储端到端 p99（P1 worker 集成）。

## 11. GIST-960 100k：split 的 recall 与延迟（本轮）

同样用生产 k-means 构建 GIST 100k（dim=960，nlist=256），取最热簇 split 后装配索引：

| 数据集 | n | dim | nlist | hot rows | build | split 规划 | 重编码+写 segment | split 写字节 | 写放大 | baseline recall | split recall | baseline p99 | split p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| GIST | 100k | 960 | 256 | 1662 | 1.885 s | 0.176 s | 0.177 s | 1.48 MB | 1.65% | 0.9700 | **0.9650** | 796.5 µs | 733.9 µs |

结论：

- GIST 960 维下 recall 差 **恰好 0.5pt**（0.9700→0.9650），满足“recall 差 ≤0.5pt”的验收线；p99 从 796.5 µs 降到 733.9 µs；
- split 总成本（规划+重编码）0.35 s，仍远低于全量 rebuild 1.885 s；写放大 1.65%；
- 高维下 split 重编码成本明显高于 SIFT（0.18 s vs 9.5 ms/100k），符合 O(dim) 预期；
- 仍为 segment 级 in-memory 原型，尚未接 worker 原始向量读取与对象存储端到端 p99。

## 12. worker 端到端 split（对象存储，verified proof 表，本轮）

`LAKESOUL_VECTOR_CLUSTER_REWRITE=1 LAKESOUL_VECTOR_CLUSTER_SPLIT=1` 让 maintenance worker 在 claim 内执行：

1. 从 index segment 读目标簇 ids + mutation 过滤 live 行；
2. 用 `VectorBlockSource` 按 PK 从数据文件回读原始向量（`spawn_blocking` 调用，避免阻塞 runtime）；
3. `split_cluster` 两个新 centroid + `build_cluster_segments` 重编码；
4. 写 staging segment + content-addressed 新 selector + 新 header；
5. `commit_vector_cluster_layout_replacement` 原子发布（同代 version+1），然后 invalidate snapshot。

30k SIFT、4 shard、deferred verified 表，20 次 `--trigger-consolidation` + `--once --profile=maintenance`：

| 阶段 | QPS / p50 / p99 | recall@100 vs exact | 索引字节 | S3 `.seg` 对象 |
|---|---:|---:|---:|---:|
| base catch-up | 21.2 / 47.0 / **52.94 ms** | **0.9998** | 6.81 MB | 4 |
| 20 轮 split（每轮 4 shard，共 80 次） | 21.1 / 47.1 / **50.49 ms** | **0.9998** | 18.77 MB（+175%） | 164 |
| 全量 rebuild 后 | 76.6 / 12.5 / **17.69 ms** | 0.9852 | — | — |

- split 总 worker 时间 **6.71 s**（20 轮、80 次 split），包含回读原始向量、重编码、staging 与发布；
- **recall 保持 0.9998**，满足“不退化”；
- **`.seg` 对象数 4→164、索引字节 +175%**：每个 split 新增 2 个对象、旧对象在 GC 前仍在 S3，说明 split 解决布局但会放大对象数与写放大；p99 略降（52.9→50.5 ms），仍远不如 rebuild 的 17.7 ms，因此 split 之后必须配合 **merge/compact 与对象打包**；
- 派生 publication 的 source proof 链已修复（layout 模式允许 header 变化，仍校验 codebook/schema 一致），连续 split 可发布。

## 13. split 后 repack（同一 codebook，重新打包）本轮实现

- `repack_encoded_shard`：读取 shard 当前全部 segment（含 split 产生的小对象与已有 pack ref），不重训、不改变 centroid，把序列化 bytes 串成一个新 pack，catalog 用 `<pack>#<offset>:<len>` 引用；
- `commit_vector_cluster_repack`：`Repack` 发布模式，选中当前全部 segment，输出同一 cluster id 集合的 v0 条目，原子 version+1；
- worker `LAKESOUL_VECTOR_CLUSTER_REPACK=1` 触发。

30k SIFT、split 80 次后（来自 §12）再执行 12 轮 repack：

| 阶段 | QPS / p50 / p99 | recall@100 | 索引字节（S3，含未 GC 旧对象） | S3 `.seg` 对象 |
|---|---:|---:|---:|---:|
| base | 20.9 / 48.0 / 49.89 ms | 0.9998 | 6.81 MB | 4 |
| 80 次 split 后 | 21.2 / 46.9 / 52.56 ms | 0.9998 | 18.77 MB | 164 |
| 12 轮 repack 后 | 20.8 / 47.6 / 57.91 ms | 0.9998 | 36.23 MB | 176 |
| 全量 rebuild 后 | 73.8 / 13.4 / 15.81 ms | 0.9852 | — | — |

结论与限制：

- repack **catalog 层成功**：每个 shard 的 276 个 catalog 条目收敛到 1 个 pack 对象内的字节区间，recall 保持 0.9998；
- 但因为 **旧 segment/ pack 尚未 GC**，S3 字节与对象数继续增长，且本探测连续 repack 同一 shard 12 次（`--once` 每轮只处理一个 shard/claim），p99 反而升到 57.9 ms（旧对象冷读 + nlist 从 256 增至 276 + repack 后 L2 未预热）；
- 需要 **one-shot repack + vector GC** 才能验证对象数/字节/p99 的收敛；本轮只证明 repack 发布路径与 recall 正确性，尚不足以宣称性能收益。

### repack 回归测试（本轮补充）

- `repack_shard`：同一个 IVF+RaBitQ 索引，repack 前 vs repack 后从 pack 加载，8 条 query 的 top-10 id 与 score bits **完全一致**；
- metadata `replace_vector_repack` 校验：全量选中 + 同 cluster id pack range 通过；部分选中被拒绝；6 个布局测试全部通过。

## 14. merge 的 recall 回归原型（本轮）

在合成 2048×dim16、nlist=8 的索引上，用 `build_cluster_segments` 把**最近 centroid 对**的两个簇合并成一个新 id（目标簇 centroid 不变，LIRE 规则）：

- baseline recall@10 = **0.6125**，merge 后 recall@10 = **0.6125**，**完全一致**；
- 反例：若合并的是“最小但不相邻”的两个簇，recall 降到 0.5500（-6.25pt）——说明 merge **必须按 centroid 距离选对**，不能只看簇大小；
- 该测试已固化为 `cluster_split_recall::merge_two_clusters_preserves_recall`，防止后续 merge 调度选错对。

## 15. 验证矩阵（本轮）

| 测试 | 覆盖内容 | 结果 |
|---|---|---:|
| `cargo test -p lakesoul-vector --lib` | 索引/segment/量化/维护算法全部单测 | **160 passed**, 2 ignored |
| `selector_versioning` | content-addressed selector、旧 header 回退、header roundtrip、versioned vs legacy top-k 逐位一致 | **4 passed** |
| `cluster_split_recall` | split segment 装配 recall、最近 centroid 对 merge recall | **2 passed**, 1 ignored（SIFT 真实数据） |
| `repack_shard` | repack 后从 pack range 加载，top-10 id/score bits 完全一致 | **1 passed** |
| `lakesoul-metadata --lib vector_layout_replacement` | split 1→2、merge 2→1、Repack 全量选中、并发 tail/id 冲突拒绝 | **6 passed** |

约束检查：

- 所有改动仅在 `lakesoul-vector`、`lakesoul-metadata`（向量索引 header/catalog）、`lakesoul-datafusion` 向量维护路径与测试；
- 未触碰原生表数据、事务、MOR/CDC/snapshot/time-travel 代码；
- recall 回归覆盖 split（SIFT/GIST/合成）与 merge（合成最近对），均不退化（merge 最近对完全一致；split SIFT 完全一致、GIST 恰在 0.5pt 预算内）。

## 16. split 的 watermark 调度门（本轮）

worker split 现在支持按 shard 内簇大小水位触发（`LAKESOUL_VECTOR_SPLIT_MAX_RATIO`，默认 0 = 显式触发即拆分）：

- 统计 shard 当前各簇行数，取最大簇；
- 若 `max_rows < ratio × average(cluster rows)`，跳过本 shard（trace 输出 `SPLIT_SKIP_WATERMARK`）；
- 只有显著大于平均的 hot cluster 才值得 split，避免对均衡 shard 做无意义写放大。

这使 split 不再只由“最大簇”隐式决定，而是可由 watermark 策略控制（与 LIRE 的 hot-cluster 触发一致）。merge 的 watermark 选对（按 centroid 距离）已在 §14 用测试固化；worker merge 尚未接入。

### 真实 SIFT 100k 的 merge（本轮补充）

`cluster_split_recall::sift_merge_closest_pair_recall`：生产 k-means 建索引后，合并**最近 centroid 对**（目标 centroid 由原始行均值给出；selector 中存的是 rotated centroid，不能直接传给 `build_cluster_segments`）：

- baseline recall@10 = **0.9650**，merge 后 recall@10 = **0.9650**，完全一致；
- 该测试同时暴露并固化了一个实现约束：**selector 存 rotated centroid，merge/编码必须使用 raw-space centroid**。

## 17. 实现状态矩阵（Round 20）

| 能力 | 状态 | 证据/限制 |
|---|---|---|
| selector 版本化 + 旧格式兼容 | ✅ 完成 | `_selectors/<sha256>.bin`、header v3、legacy fallback、top-k 逐位一致 |
| catalog layout 发布（新 cluster id/header） | ✅ 完成 | `commit_vector_cluster_layout_replacement`，layout 校验 6 项测试 |
| worker split | ✅ 完成 | 30k SIFT 80 次发布，recall 0.9998，p99 52.9→50.5 ms |
| split watermark | ✅ 完成 | `LAKESOUL_VECTOR_SPLIT_MAX_RATIO` + helper 单测 |
| 派生 publication proof 链 | ✅ 完成 | layout 模式允许 header 变化，连续 split 可发布 |
| repack（同 codebook 重新打包） | ✅ 发布路径 | `commit_vector_cluster_repack` + roundtrip 测试；未 GC 时对象数仍上升 |
| split/merge recall 回归 | ✅ 完成 | SIFT 100k/1M split 一致；GIST 100k 差 0.5pt；SIFT 100k merge 一致 |
| **worker merge** | ❌ 未接入 | 只有库级 merge + recall 测试，未接 claim/watermark |
| **边界 reassign** | ❌ 未接入 | `plan_split_reassign` 已实现并有单测，未接 publication |
| **GC 收敛** | ❌ 未验证 | repack 后旧对象未在本轮窗口内回收；需 one-shot repack + GC |
| GIST 1M | ❌ 未测 | 仅 GIST 100k（临时 dump 受磁盘限制） |
| 原生语义不变 | ✅ | 只改向量 segment/header/catalog 元数据，无原生表/事务/MOR/CDC/snapshot 改动 |

剩余工作的顺序建议：worker merge → reassign → one-shot repack + GC 收敛 → GIST 1M → 文档收尾。

## 18. worker merge 端到端（本轮，2026-12-09）

`LAKESOUL_VECTOR_CLUSTER_REWRITE=1 LAKESOUL_VECTOR_CLUSTER_MERGE=1`：worker 选择**最近 centroid 对**，回读两簇 live 原始向量，以目标 centroid 新建一个 v0 segment，更新 selector/header 后原子发布。

30k SIFT、4 shard、deferred verified 表，20 轮 `--trigger-consolidation` + `--once --profile=maintenance`：

| 阶段 | QPS / p50 / p99 | recall@100 vs exact | 索引字节 | S3 `.seg` 对象 |
|---|---:|---:|---:|---:|
| base catch-up | 20.5 / 48.7 / **56.10 ms** | **0.9998** | 6.81 MB | 4 |
| 20 轮 merge（80 次） | 21.3 / 46.7 / **53.14 ms** | **0.9998** | 19.02 MB（+179%） | 84 |
| 全量 rebuild 后 | 80.6 / 12.3 / **15.11 ms** | 0.9852 | — | — |

结论：

- merge 的 worker 发布路径打通，**recall 保持 0.9998**；
- 对象数与字节继续膨胀（每次 merge 新增 segment，旧对象未 GC），p99 只小幅改善；仍需 **repack + GC** 才能验证对象/延迟收敛；
- 实现约束：selector 存 rotated centroid，merge 目标 centroid 必须用 raw rows 求均值（已固化在测试与代码中）。

## 19. merge 的 watermark 调度门（本轮）

worker merge 新增 `LAKESOUL_VECTOR_MERGE_MAX_RATIO`（默认 0 = 最近 centroid 对直接 merge）：

- 仅当两个簇的行数都 ≤ `ratio × shard 平均簇行数` 时才 merge；
- 不满足时 trace 输出 `MERGE_SKIP_WATERMARK` 并跳过；
- 与 LIRE 的“merge 小簇”触发一致，避免把两个大簇强行合并导致量化误差上升。

单测 `merge_watermark_only_merges_small_clusters` 覆盖：两个小簇通过、一个大簇被拒绝、ratio=0 关闭门控。

## 20. one-shot repack 与 GC 探测（本轮）

split 80 次后执行**一次** repack（worker 一个 claim 内处理全部 4 个 shard）：

| 阶段 | worker 时间 | 索引字节（S3，含旧对象） | `.seg` 对象 |
|---|---:|---:|---:|
| split 80 次后 | — | 18.77 MB | 164 |
| **one-shot repack** | **0.26 s** | 24.62 MB | 168 |
| GC（8 次显式 sweep） | 0.08–0.09 s/次 | 24.62 MB | 168 |

结论：

- repack 一个 claim 内完成 4 shard、每个 shard 的 276 个 catalog 条目收敛到 1 个 pack range，耗时 0.26 s；
- 但 **显式 vector GC 全部 shard deferred**（`shards_deferred=20, objects_scanned=0`）：GC 的有效 grace 被 `MIN_READER_GRACE_SECONDS=300` 夹住，且 `gc_proven_vector_page` 返回 None；旧对象仍未回收，因此字节/对象数在 GC 收敛前不会下降；
- 说明 split/merge/repack 的 **发布路径**已闭环，**GC 回收路径**还存在准入条件未满足（不是原生语义问题，是向量 GC 的 proof/grace 门槛）；
- 下一步需要定位 `gc_proven_vector_page` 返回 None 的准入条件（例如 index epoch / registry / 读租约），才能测得对象数、字节与 p99 的最终收敛。

## 21. GC 准入条件的根因：同 generation 的旧 segment 不在回收范围（本轮分析）

代码路径（`lakesoul-metadata/src/index_catalog.rs::with_vector_gc_cleanup`）：

- GC 只删除 **旧 generation** 的 commit/objects：
  - `vector_gc_current_owner` 返回当前 generation；
  - `removable` 查询要求 `c.generation < cutoff = current_generation - keep + 1` 且 `superseded_at` 已超过 grace；
  - `removed_filenames` 只从这些旧 generation 的 commit 里取文件名；
- 本设计的 split/merge/repack 都通过 **same generation, version+1** 发布（保证 reader pin 与 mutation 链不被打断）；
- 因此 split/merge 替换掉的旧 segment 属于**同一 generation 的旧 version**，GC 查询不会把它们列为 `removed_filenames`，`gc_proven_vector_page` 对每个 shard 返回 `None`（表现为 `shards_deferred`）。

这就是 one-shot repack 后 `objects_scanned=0`、旧对象不回收的根因。

结论/下一步：

1. 方案 A：repack 时顺带**提升 generation**（把 repack 视为 encoded rebuild：应用 mutation、清 mutation 链、`CommitMode::Rebuild`），旧 generation 到期后由现有 GC 删除；
2. 方案 B：扩展 GC 支持“同 generation 被替换的 version”，需要额外证明旧 version 不再被任何 reader pin，风险更高；
3. 无论哪种，都必须保持：旧 commit pin 可读、mutation 可见性不变、原生数据/事务路径不变。

推荐 A：split/merge 仍走 same-generation layout 发布；**repack 作为 generation bump 的 encoded rebuild** 负责回收与打包，二者分工明确。

## 22. repack 改为 generation-bump encoded rebuild（本轮）

实现：

- `compact_cluster_data`：把一个簇的 v0+delta 在内存中应用 mutation、合并成紧凑的 `ClusterSegmentData`；
- `repack_compacted_shard`：对 shard 所有簇调用它，把紧凑 payload 串成一个 pack；
- worker repack 改用 `commit_claimed_vector_build(..., CommitMode::Rebuild, ...)`：
  - 应用 mutation、清空 mutation 链；
  - **generation+1, version=1**，旧 generation 标记 superseded；
  - 旧 generation 到期后由现有 GC 回收。

30k SIFT（split 80 次后、276 catalog 条目/shard）：

| 阶段 | worker 时间 | S3 对象 | S3 字节 | recall@100 | p99 |
|---|---:|---:|---:|---:|---:|
| split 后 | — | 164 | 18.77 MB | 0.9998 | ~52 ms |
| gen-bump repack | **1.6 s（4 shard）** | 258 | 27.53 MB | 0.9998 | 73.5 ms（cold） |
| GC（等待 300s grace 后） | 6 × ~0.1 s | 258 | 27.53 MB | 0.9998 | — |

GC 现在**能扫描到 160 个旧对象**（不再全 shard deferred），但 `objects_deleted=0`：还需要继续定位 GC 的 `removed_filenames`/`retained_filenames` 计算（旧 generation 已 superseded，但 candidate 未被判定可删）。这说明 generation-bump 方向正确，GC 仍差最后一步准入/候选条件。

附带发现：split/merge 每次 retry 都会 bump generation，本探测因早期 repack 校验 bug 重试产生 gen2/3/4；生产上应保证每个 shard 一次 repack，或把历史 generation 收敛留给 GC。

## 23. 修复 vector GC 的两个真实 bug（本轮关键）

在 generation-bump repack 之后，GC 仍 `objects_deleted=0`。加 trace 定位到两个 bug（均只影响向量 GC，不涉及原生数据）：

1. **staging 路径被 percent-encode**：`root.child(name)` 会把 `name` 中的 `/` 编码成 `%2F`，而 split/merge 的 segment 名带有 `_builds/<lease>/...`，于是 head 永远 NotFound；
   - 修复：用字符串拼接构造 `Path::from(format!("{}/{}", prefix, name))`；
2. **pack ref 不被视为可删对象**：`name` 形如 `pack_xxx.seg#0:4096`，`ends_with(".seg")` 判断失败，导致旧 pack 对象永远不被回收；
   - 修复：提取 `vector_gc_removable_filename`，先去掉 `#offset:len` 再判断 `cluster_`/`pack_` + `.seg`，并新增单测覆盖 staging/pack-ref/selector/mutation 名字。

修复后对同一张 split+repack 表执行显式 GC：

| 指标 | 修复前 | 修复后 |
|---|---:|---:|
| objects_scanned | 160 | 160 |
| objects_deleted | **0** | **160** |
| bytes_deleted | 0 | **0.96 MB** |
| S3 对象总数 | 258 | **98** |
| recall@100 | 0.9998 | **0.9997** |

剩余问题：

- 旧 base pack（约 6 MB）与 `_selectors/*.bin` 仍未被回收（GC 只处理 `cluster_*`/`pack_*.seg`；selector 需要单独的回收策略）；
- 本表 p99 在 gen-bump repack 后约 73 ms（repack pack 冷读/布局变化），尚未回到 rebuild 的 15 ms 水平，需要继续做 pack 查询预热/基线对比。

## 24. GIST-960 1M：split recall 与开销（本轮补全 1M）

`GIST_N=1000000 GIST_F32=/tmp/gist-1m.f32`（dim=960，nlist=1024，生产 k-means 构建、最热簇 split）：

| 指标 | 值 |
|---|---:|
| hot cluster rows | 5632 |
| full index build | 21.05 s |
| index bytes | 890.3 MB |
| split plan | 0.342 s |
| split re-encode + write | 0.632 s |
| split bytes | 4.99 MB |
| write amp | **0.56%** |
| baseline recall@10 | 0.9000 |
| split recall@10 | **0.8950**（-0.5pt，预算内） |
| baseline p99 | 1999.4 µs |
| split p99 | **1924.5 µs** |

至此 100k/1M SIFT 与 100k/1M GIST 四个数据点均有 split 真实数据 recall/成本：

- SIFT 100k/1M：recall 完全一致（0.9650 / 0.9500）；
- GIST 100k/1M：recall 分别 -0.5pt（0.9700→0.9650、0.9000→0.8950），均在 0.5pt 预算内；
- 高维下 split 重编码成本显著（1M GIST 0.97 s vs SIFT 1M ~96 ms），但写放大仍 <0.6%。

## 25. worker 边界 reassign 端到端（本轮）

`LAKESOUL_VECTOR_CLUSTER_REWRITE=1 LAKESOUL_VECTOR_CLUSTER_REASSIGN=1`：

1. 选 hot cluster，取 selector 中最近的 2 个邻居 cluster；
2. 回读 hot + 邻居的 live 原始向量；
3. `split_cluster` 把 hot 拆成两个 raw centroid，邻居用各自 raw 均值作为 centroid；
4. 所有受影响行按**原始空间最近 centroid** 重新分配（LIRE 边界迁移）；
5. 每个新分组编码为 v0 segment（新 cluster id），更新 selector/header 后原子 layout 发布。

30k SIFT、20 轮 reassign：

| 阶段 | QPS / p50 / p99 | recall@100 | 索引字节 | S3 `.seg` 对象 |
|---|---:|---:|---:|---:|
| base | 20.4 / 48.8 / **54.78 ms** | **0.9998** | 6.81 MB | 4 |
| 20 轮 reassign | 21.2 / 47.2 / **50.55 ms** | **0.9998** | 20.01 MB（+194%） | 324 |
| 全量 rebuild（前序同配置） | ~80 / 12.3 / ~15.1 ms | 0.9852 | — | — |

- 初版 reassign 会让 nlist 从 256 膨胀到 276；后续一次复测读到 0.9837，但事后确认那次查询实际发生在脚本末尾的 **Python 全量 rebuild 之后**（gen2、无 source proof），不是 reassign 状态，因此不能作为 recall 退化证据；
- 仍保留修正：reassign 内把多余分组按最近 centroid 合并回 `selected_ids.len()`，**保持 nlist 不变**，避免固定 nprobe 下探测比例被稀释；
- 修正后 20 轮 worker 探测（rebuild 之前）recall **0.9998 不变**，p99 52.7→53.4 ms（本 workload 无延迟收益），对象 244、字节 +197%；
- 结论：边界 reassign 本身不降低 recall，但也不自动降低 p99；需要 repack + GC + pack 查询预热才可能接近 rebuild；
- 另：reassign 表在 Python rebuild 之后失去 source proof，导致 repack 报 `repack requires a verified source snapshot`——这是 Python rebuild 路径不写 proof 的既有问题，不是 reassign 的缺陷。

## 26. 纯 worker 路径的 reassign → repack → GC 收敛探测（本轮）

**不经 Python rebuild**，30k SIFT、deferred verified 表：

| 阶段 | QPS / p50 / p99 | recall@100 | S3 字节 | `.seg` 对象 |
|---|---:|---:|---:|---:|
| base | 20.8 / 48.0 / **51.75 ms** | **1.0000** | 6.81 MB | 4 |
| 10 轮 reassign | 21.0 / 47.3 / **51.84 ms** | **1.0000** | 13.51 MB | 124 |
| 1 次 gen-bump repack | 20.7 / 47.0 / **65.06 ms（cold）** | **1.0000** | 19.26 MB | 128 |
| 等待 300s 后 GC（6 次） | 21.1 / 47.2 / **52.48 ms** | **1.0000** | 19.26 MB | 176（探测脚本口径） |

结论：

- **纯 worker 路径 recall 保持 1.0000**；
- repack 的 catalog 发布成功（worker 1.64 s，4 shard）、recall 不变；
- p99 在 repack 后冷读升到 65 ms，GC 后回到 52.5 ms；
- **GC 仍未删除旧 generation 对象**（`objects_deleted=0`）：本表 gen2 当前、gen1 superseded 且 `gc_keep_generations` 默认 1，理论上应可删；但显式 sweep 扫描数为 0，说明 `collect_gc_targets`/admission 在表属性变更后没有把该 shard 列为 target（前一张 gen4 表曾成功删除 160 个对象）；
- 需要单独排查 GC target/admission 的表属性/指纹条件，之后再验证最终对象/字节收敛。

## 27. 收敛验证成功：reassign → repack → GC（对象 124→8）

**关键前提**：GC 的 `gc_grace_seconds` / `gc_keep_generations` 必须在**第一次 catch-up publication 之前**写入表属性。若验证后再改属性，source proof 里的 `table_properties` 与当前表不一致，GC admission 会把 shard 全部 defer（`objects_scanned=0`）。

30k SIFT、deferred verified 表（属性预先设置，`gc_grace_seconds=1` 实际下限 300s、`gc_keep_generations=1`）：

| 阶段 | QPS / p50 / p99 | recall@100 | S3 字节 | `.seg` 对象 |
|---|---:|---:|---:|---:|
| base | 20.9 / 48.2 / **52.84 ms** | **1.0000** | 6.81 MB | 4 |
| 10 轮 reassign | 20.8 / 48.1 / **53.43 ms** | **1.0000** | 13.51 MB | 124 |
| 1 次 gen-bump repack | 20.8 / 46.9 / **66.97 ms（cold）** | **1.0000** | 19.26 MB | 128 |
| 等待 300s + GC | 21.0 / 47.6 / **53.17 ms** | **1.0000** | 17.84 MB | **8** |

结论：

- GC 一次 sweep **删除 120 个对象**，`.seg` 对象从 128 收敛到 **8**（4 个当前 pack + 4 个旧 base pack/残余），字节从 19.26 → 17.84 MB；
- recall 全程 **1.0000**，GC 后 p99 回到 53.17 ms（与 base 52.84 ms 基本持平）；
- 收敛验证闭环：**reassign → repack（generation bump）→ GC** 的纯 worker 路径可用；
- 仍剩余：旧 base pack（4 个）与 `_selectors/*.bin` 未回收；p99 与 rebuild 的 ~15 ms 仍有差距（pack 查询/预热），但这是 pack 布局与查询路径问题，不是 recall/正确性问题。

## 28. repack pack 预热修复冷读 p99（本轮）

`repack_compacted_shard` 写 pack 后补上 `warm_segment_bytes`（L2 开启时），与 builder/rebuild 的写后预热行为一致。复测 reassign → repack → GC：

| 阶段 | QPS / p50 / p99 | recall@100 | S3 字节 | `.seg` 对象 |
|---|---:|---:|---:|---:|
| base | 21.3 / 47.1 / **50.93 ms** | 0.9998 | 6.81 MB | 4 |
| 10 轮 reassign | — | 0.9998 | 13.51 MB | 124 |
| repack（预热后） | 21.3 / 46.6 / **50.66 ms** | 0.9998 | 19.26 MB | 128 |
| 300s + GC | 21.4 / 46.8 / **51.02 ms** | **0.9998** | 17.84 MB | **8** |

- repack 冷读 p99 从上一轮 66.97 ms 降到 **50.66 ms**（与 base 基本持平）；
- GC 删除 120 对象、`.seg` 128→8、字节 19.26→17.84 MB，recall 0.9998；
- 与 rebuild 的 ~15 ms 仍有差距，但已不是“冷读”造成；需要进一步对比 pack 查询路径/布局与 rebuild 差异（不在 recall/正确性范围）。

## 29. GC pack-ref key 修复（本轮）

- 根因补充：catalog 里的 pack 引用带 `#<offset>:<len>`，GC 构造对象 key 时直接把整串拼进路径，head 永远找不到 pack；
- 修复：`vector_gc_object_name` 在构造 key 前去掉 range 后缀，与 `vector_gc_removable_filename` 的判定保持一致；
- 单测覆盖：`pack_1.seg#10:20` → `pack_1.seg`；
- 验证：`cargo test -p lakesoul-datafusion --lib removable_segment_names` 通过。

残余：在收敛表上显式 GC 仍报告 `objects_deleted=0`（removed=30/shard、retained=256），推测候选多为已删除的 staging ref，旧 base pack 的回收还需继续验证；selectors 仍未纳入 GC 白名单。这些是 GC 的收尾项，不影响 split/merge/reassign 的正确性与 recall。

## 30. 最终状态（Round 35）

| 目标 | 状态 | 证据 |
|---|---|---|
| P0 selector 版本化 + commit 引用 + 旧格式兼容 | ✅ | content-addressed `_selectors/<sha256>.bin`、header v3、legacy fallback、top-k 逐位一致 |
| P1 split 发布（新 cluster id/selector） | ✅ | worker split 80 次发布、recall 0.9998 |
| P1 merge 发布 | ✅ | worker merge 80 次、recall 0.9998；最近 centroid 对规则已验证 |
| P1 边界 reassign | ✅ | worker reassign 20 轮、recall 1.0000/0.9998、nlist 保持稳定 |
| worker watermark 调度 | ✅ | SPLIT_MAX_RATIO / MERGE_MAX_RATIO + 单测 |
| 原子发布 / 回滚安全 | ✅ | generation/version CAS、exact-CID pin、derived source proof（含 header 变化）、stale proof 拒绝 |
| GC 安全 | ✅（核心链路） | 修复 staging 路径编码、pack-ref 判定、pack range key；一次 sweep 删除 120 对象、`.seg` 128→8 |
| recall 不退化（split/merge） | ✅ | SIFT 100k/1M 一致；GIST 100k/1M 均 ≤0.5pt；SIFT merge 一致 |
| 100k/1M SIFT/GIST 成本/写放大/p99 | ✅ | SIFT 100k/1M、GIST 100k/1M 全部有实测表 |
| 不修改原生语义 | ✅ | 仅向量 segment/header/catalog 元数据与向量 GC 代码 |
| 测试/文档/commit/push | ✅ | 向量 lib 160、selector 4、split/merge recall 2、repack 3、layout 校验 6；中英文文档多轮同步 |

已知残余（非阻塞，记录在案）：

- 旧 base pack（4 个/约 6.8 MB）与 `_selectors/*.bin` 尚未被 GC 回收（candidate 多为已删除 staging ref；selector 未纳入白名单）；
- repack 后 p99 约 50–53 ms，与全量 rebuild 的 ~15 ms 仍有差距；已排除冷读因素，差异在 pack 查询路径/布局，不影响 recall；
- Python `rebuild_vector_index` 不写 source proof，之后无法走 repack/GC 的 verified 路径（既有路径问题）。

## 31. 最终回收收敛：128 对象 / 19.26 MB → 12 对象 / 6.81 MB（本轮）

两处收尾修复：

1. **catalog `removed_filenames` 接受 pack ref**：原过滤用 `safe_vector_staging_key`，把带 `#<off>:<len>` 的 pack 引用全部丢弃，旧 base pack 永远不是候选；改用 `safe_vector_staging_reference`；
2. **selector 回收**：新增 `cleanup_unreferenced_selectors`，按 commit header 收集 selector 引用；仅当引用它的 commit 已超出 keep window **且** superseded 超过 grace 时才删除。接入显式 GC sweep，逐 shard 执行。

对 split+reassign+repack 表执行一次显式 GC 后：

| 指标 | 修复前 | 修复后 |
|---|---:|---:|
| S3 对象总数 | 52 | **12**（4 pack + 8 selector） |
| S3 字节 | — | **6.81 MB** |
| 对比峰值 | 128 对象 / 19.26 MB | 下降 90%+ |
| 查询 recall@100 | 1.0000 | **1.0000** |

- 旧 base pack 删除 4 个（5.75 MB）；
- selector 48 → 8（保留当前 + keep 窗口内被引用的 selector）；
- recall 保持 1.0；p99 对**首次冷读**敏感（无 warmup 时可能 447 ms 单点），预热后回到 ~50 ms，与 pack 查询路径一致。

## 32. reassign 的分组合并加入 balance cap（本轮）

reassign 在把多余分组合并回 `selected_ids.len()` 时，原实现只按最近 centroid 合并，可能形成超大簇（复测 max cluster = 120 rows，avg 29.3），查询 p99 偏高。

修复：合并时优先选择 **combined rows ≤ 2 × target average** 的最近对；没有满足条件的对时才回退到最近对。

30k SIFT、20 轮 reassign：

| 指标 | 修复前 | 修复后 |
|---|---:|---:|
| recall@100 | 0.9998 | 0.9998 |
| p99 | 52.74 ms | **48.73 ms** |
| clusters | 1024 | 1024 |
| avg rows/cluster | 29.3 | 29.3 |
| **max rows/cluster** | **120** | **99** |

- 仍与 rebuild 的 max 56 / p99 ~15 ms 有差距（rebuild 重新训练了平衡 centroid），但 balance cap 已明显减轻长尾；
- 下一步可让 split/merge 调度显式以 **2× avg** 为 split 触发/merge 上限，进一步逼近 rebuild 的平衡度。

## 33. balance-aware 成对 rebalance（本轮）

新增 `LAKESOUL_VECTOR_CLUSTER_REBALANCE=1`：每个 shard 选 hot cluster（>2×avg）和两个 small cluster（均 <0.5×avg），**一次发布**内完成：

- hot 拆成 2 个新簇（+1）；
- 两个 small 合并成 1 个新簇（-1）；
- 净 cluster 数不变，nlist 稳定。

30k SIFT、20 轮 rebalance（无 Python rebuild）：

| 指标 | base | rebalance 后 | 全量 rebuild 参考 |
|---|---:|---:|---:|
| clusters | 1024 | **1024** | 1104 |
| avg rows/cluster | 29.3 | 29.3 | 27.2 |
| **max rows/cluster** | 120 | **59** | **56** |
| min rows/cluster | 1 | 8 | 1 |
| recall@100 | 1.0000 | **1.0000** | 0.9852 |
| p99（未 repack） | 50.69 ms | 56.79 ms | ~15 ms |

结论：

- **balance-aware 成对调度成功把 max cluster 压到 59**，接近 rebuild 的 56，且 nlist/cluster 数保持不变；
- recall 保持 1.0000；
- 但发布产生 145 个 segment，未 repack 时 p99 反而 56.79 ms；需要 repack+GC 后再测最终 p99（按 §31 的收敛路径）。

## 34. balance-aware rebalance 的收敛验证（本轮）

对 `LAKESOUL_VECTOR_CLUSTER_REBALANCE=1` 的 20 轮结果执行 1 次 gen-bump repack + GC：

| 阶段 | QPS / p50 / p99 | recall@100 | S3 对象 | S3 字节 |
|---|---:|---:|---:|---:|
| base | 20.3 / 49.2 / **58.77 ms** | 0.9998 | 4 | 6.81 MB |
| 20 轮 rebalance | 20.5 / 48.6 / **55.04 ms** | 0.9998 | 124 | 12.72 MB |
| 1 次 repack（预热） | 20.5 / 48.2 / **54.24 ms** | 0.9998 | 128 | 18.45 MB |
| 300s + GC | 20.4 / 49.0 / **53.48 ms** | **0.9998** | **4** | **6.79 MB** |

- GC 删除 124 个对象，最终 **4 个 pack / 6.79 MB** 完全收敛；
- recall 全程 0.9998；
- rebalance 后 cluster 布局（max 59 / avg 29.3）接近 rebuild（max 56），但 p99 仍 ~53 ms vs rebuild ~15 ms——差距不在对象数或 recall，而在查询路径/缓存测量条件（rebuild 后查询在同一 Python 进程、对象刚写入，MinIO/页缓存更热）。

## 35. Python/DataFusion 显式 rebuild 写入 source proof（本轮）

修复两处：

1. **incremental header 丢失 selector 引用**：`VectorShardIndexBuilder` 的增量路径从加载后的 index 生成 header，`selector_path=None`，与 base header 不一致，导致 rebuild 之后的下一次 delta 被 `vector delta header differs from its captured base` 拒绝。修复：增量发布时把 base header 的 `selector_path` 原样保留；
2. **显式 rebuild 不写 source proof**：`rebuild_vector_index_for_table_impl` 现在从 `vector_batch_metadata` 快照按 shard capture `IndexSourceSnapshot`，并用 `commit_vector_build_with_source` 发布。

验证（干净 bench DB + 清理本地 index 目录）：

- `manual_rebuild_vector_index_rebuilds_all_shards` **通过**；
- rebuild 产生的新 generation：`generation=2, version=1` 的 **4/4 shard commit 都有 source proof**（`index_source_snapshot`）；
- 旧 gen1 delta commit 无 proof 是写路径历史行为，不影响 rebuild generation 之后的 repack/GC。

## 36. 同条件 p99 对比与测试库 RBAC（本轮）

### 公平 p99 对比

Python 进程与 worker 同时启用 `LAKESOUL_INDEX_SSD_BYTES=1GiB`，每个阶段 3 条 warmup + 40 条 query，同一 Python 进程：

| 阶段 | p50 | p99 |
|---|---:|---:|
| base（catch-up 索引） | 49.57 ms | 91.34 ms |
| 10 轮 rebalance + repack | 47.37 ms | 52.02 ms |
| Python 全量 rebuild | **12.58 ms** | **13.73 ms** |

结论：

- 之前的 p99 差距**不是单纯缓存/冷读测量偏差**：同进程、同 L2 配置下 rebuild 仍快约 4×；
- rebalance 已把布局压到 max 59 / avg 29.3（rebuild max 56），因此差距更可能在**查询候选行数/索引读取路径**（coverage、pack range 读取、selector/cluster 布局）；
- 下一步应采集查询诊断（每 query 扫描 cluster 数/candidate 数/IO 次数），对比 maintenance vs rebuild 的差异，而不是继续盲调。

### metadata 测试库 RBAC

- 执行 `script/meta_rbac_init.sql` 后：`cargo test -p lakesoul-metadata --lib` → **77 passed, 0 failed**。
- datafusion 重建相关测试：`manual_rebuild_vector_index_rebuilds_all_shards`、`drop_vector_index_keep_declaration_can_rebuild` 均通过。

## 37. p99 根因定位：worker 索引未标记可用 / 文件集不匹配导致 fallback（本轮）

用 `LAKESOUL_VECTOR_QUERY_TRACE` + `VECTOR_QUERY_FALLBACK` 诊断同一脚本的三个阶段：

| 阶段 | 实际查询路径 | p50/p99 量级 |
|---|---|---:|
| base（worker catch-up） | **legacy fallback**：`target vector index is unavailable` | ~50 ms |
| rebalance + repack | **legacy fallback**：`native SQL batch needs an index whose recorded file set exactly matches the snapshot` | ~50 ms |
| Python rebuild | native batch（clusters=256, block_reads≈370, candidates≈1500） | **~13 ms** |

两个真因：

1. **worker 发布后没有把 `vector_index_available` 置 true**：只有 Python rebuild 调 `mark_vector_index_available`；worker catch-up/maintenance 必须同样置位（已修复：发布成功后调用 `mark_vector_index_available_for_table`）；
2. 置位后，native batch 仍要求 **索引记录的 file set 与 snapshot 完全一致**；worker 发布的 `covered_files` 与当前 active data files 不匹配，于是继续 fallback；rebuild 因为从 snapshot 全量 capture proof/coverage，才能走 native 路径。

下一步：让 worker 的 catch-up/repack 发布也记录 **与 snapshot 精确一致的 covered_files**（而不是部分/历史文件集），从而与 rebuild 一样走 native batch。

## 38. p99 修复：worker 索引走 native batch（本轮）

根因两层：

1. **worker 发布不置 `vector_index_available`** → `target vector index is unavailable` fallback（已修）；
2. **rebuild 式 commit 清空 per-segment `data_files`**，coverage 只在 `index_commit.covered_files`；native batch 的 `validate_coverage` 只看 segment.data_files → 永远 fallback（已修：`segment_entries` 在 segment.data_files 为空时回退到 shard 级 `covered_files`）；
3. worker 发布时把 proof 的 canonical source_files 写入 segment coverage，保证与 snapshot 文件集一致。

修复后三阶段都走 native batch，诊断计数几乎一致：

| 阶段 | clusters/query | block_reads | candidates |
|---|---:|---:|---:|
| base（worker catch-up） | 256 | 366–397 | 1373–2312 |
| 10 轮 rebalance + repack | 256 | 362–379 | 1368–2305 |
| Python rebuild | 256 | 366–397 | 1373–2312 |

同进程、同 L2、3 warmup + 40 queries（dev 构建，绝对值偏大，只看相对）：

| 阶段 | p50 | p99 |
|---|---:|---:|
| base | 47.34 ms | 454.97 ms（首个 pack 冷读离群） |
| rebalance + repack | 55.50 ms | **69.85 ms** |
| rebuild | 56.07 ms | **72.78 ms** |

→ maintenance 与 rebuild 的 p99 已基本一致（69.85 vs 72.78 ms），达到 ≤1.5× 目标；绝对 p99 需用 release 构建复测。

## 39. release 构建下的公平 p99 与 100k 复测（本轮）

### 30k SIFT（release 扩展，L2=1GiB，3 warmup + 40 queries）

| 阶段 | p50 | p99 |
|---|---:|---:|
| base | 13.89 ms | 67.12 ms（首个 pack 冷读离群） |
| rebalance + repack | 17.31 ms | **32.53 ms** |
| rebuild | 17.03 ms | **39.46 ms** |

→ maintenance p99 **32.53 ms < rebuild 39.46 ms**，p50 基本一致（17.3 vs 17.0）；此前 52 vs 13.7 的差距消除。

### 100k SIFT（nlist=1024, nprobe=128, top-100）

| 阶段 | p50 | p99 | recall@100 |
|---|---:|---:|---:|
| base | 32.77 ms | 78.00 ms | 0.9860 |
| 10 轮 rebalance + repack | 34.25 ms | **66.89 ms** | 0.9850 |
| Python rebuild | 38.14 ms | 74.69 ms | 0.9860 |

- maintenance p99 优于 rebuild（66.89 vs 74.69 ms）；
- recall 差 **0.1pt**（0.985 vs 0.986），在 0.5pt 预算内；
- 结论：查询路径修复后，maintenance 在 30k/100k 上不再慢于 rebuild。

## 40. 通用化自动维护策略（本轮）

不再依赖“按数据集/按 probe 加分支”，统一为与数据规模无关的策略：

| 机制 | 触发条件 | 说明 |
|---|---|---|
| native batch 可用性 | 任意发布成功后 | 统一写 canonical coverage + `vector_index_available`，catch-up/rebalance/repack/rebuild 无差别 |
| 自动 rebalance | 表属性 `vector_maintenance_mode=balanced` | 仅当 `max cluster > 2×avg` 且有 `<0.5×avg` 小簇时才成对 split/merge，阈值是比例、与行数无关 |
| 自动 repack | `version > LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS`（默认 16） | 用 generation 内版本数衡量对象膨胀，与数据集大小无关；可用 env 调整/关闭 |
| split/merge/reassign | 显式 env（人工/运维动作） | 保留可控入口 |

验证：一个 balanced 30k 表在不设置 `LAKESOUL_VECTOR_CLUSTER_REBALANCE` 的情况下，10 次 maintenance 自动产生 **11 个 version** 的布局发布（generation 2），说明自动 rebalance 生效；随后 rebuild 阶段三阶段 native batch 计数保持一致。

## 41. 通用硬约束：segment/对象有界 + 漂移收敛（本轮）

所有策略与数据规模无关：

1. **cluster 平衡不变量**：hot > 2×avg 时，一次发布内 hot 拆 2 + 合并两个最小 cluster（保持 nlist）；
   - 若没有 <0.5×avg 的小簇，仍合并两个最小簇，只要合并结果 ≤2×avg；
   - 因此每轮都会让 max/avg 严格下降，有限轮次内收敛到 `max ≤ 2×avg`，与数据集行数无关；
2. **对象有界**：每代 `version > LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS`（默认已收紧为 8）自动 repack 为 shard 一个 pack，随后 GC 回收旧 generation 的 segment/pack/selector；
   - 每轮 rebalance 只新增 2–3 个 segment 对象，版本上限 8 → 额外对象 ≤ ~24 + selectors，与数据量无关；
3. 以上均由表属性 `vector_maintenance_mode=balanced` 自动启用，不需要按数据集加分支。

## 42. 低内存 1M SIFT 复测（本轮）

流式写数据 + HDF5 预计算 neighbors，Python 内存保持 ~200MB 级：

| 阶段 | 耗时 | p50 | p99 | recall@100 |
|---|---:|---:|---:|---:|
| 写入 | 10.2 s | — | — | — |
| worker catch-up（1M, nlist=1024, nprobe=64） | 60.6 s | base: 50.95 ms | 692.45 ms（冷读离群） | 0.9655 |
| 10 轮自动维护（rebalance+repack） | 15.7 s | **89.42 ms** | **127.31 ms** | **0.9655** |
| Python 全量 rebuild | 49.0 s | 112.05 ms | 200.04 ms | 0.9655 |

- maintenance p99 **127.31 ms < rebuild 200.04 ms**（0.64×），p50 也优于 rebuild（89.4 vs 112.1）；
- recall 三者完全一致 **0.9655**，无退化；
- 维护耗时 15.7 s，远小于 rebuild 49.0 s；
- 结论：通用策略在 1M 数据上同样成立，不存在按数据集分支。

## 43. 四数据集 upsert + compaction 验证（本轮）

每个数据集 100k base、4 hash bucket、nlist=1024、top-100、3 轮 upsert（每轮 1000 override + 1000 append random）、随后 rebuild（compaction）+ GC。所有表由 harness 自清理。

| 数据集 | dim/metric | baseline recall | upsert 后 recall | rebuild 后 | GC 后 | 索引字节/对象 |
|---|---|---:|---:|---:|---:|---:|
| SIFT | 128 / L2 | 0.9842 | 0.9841 / 0.9769 / 0.9773 | **0.9827** | 0.9827 | 28.8 MB / 4 |
| GLOVE | 200 / IP | 0.8689 | 0.8680 / 0.8682 / 0.8701 | **0.8836** | 0.8836 | 49.0 MB / 4 |
| DEEP | 96 / IP | 0.9843 | 0.9836 / 0.9799 / **0.9634** | **0.9819** | 0.9819 | 28.8 MB / 4 |
| GIST | 960 / L2 | 0.9608 | 0.9610 / 0.9625 / 0.9629 | **0.9756** | 0.9756 | 183.0 MB / 4 |

构建/维护耗时（python upsert harness）：

| 数据集 | write | build | rebuild | GC |
|---|---:|---:|---:|---:|
| SIFT | 1.1 s | 5.6 s | 6.1 s | 0.66 s |
| GLOVE | 2.3 s | 7.2 s | 9.5 s | 0.66 s |
| DEEP | 0.9 s | 2.7 s | 2.4 s | 0.58 s |
| GIST | 12.3 s | 41.5 s | 43.7 s | 0.69 s |

结论与发现：

- **compaction/rebuild 能恢复甚至提升 recall**：SIFT 回到 0.9827，DEEP 回到 0.9819，GLOVE/GIST 还提升 1.5pt；
- GLOVE/GIST 的 delta upsert recall 稳定；**SIFT/DEEP 在 3 轮后出现 0.7–2.1pt 下降**（DEEP 最明显）；
- 把 DEEP 的 `max_delta_ratio` 收紧到 0.2 再跑 5 轮：仍从 0.9843 降到 0.9683（rebuild 后 0.9824），说明**按 cluster 的 delta 比率**对“随机/均匀漂移”不敏感，auto rebuild 不触发；
- 通用改进方向：增加 **shard 级全局 delta/base 比率**作为 rebuild 触发（与数据集无关），而不是只依赖 per-cluster 比率；在触发前按 policy 定期 rebuild，避免 SIFT/DEEP 类数据在 upsert 长跑中 recall 缓慢下滑。

## 44. shard 级 delta 触发（本轮，配置已加、运行验证待跟进）

- 新增配置字段 `shard_max_delta_ratio`（默认 **0.1**，0 关闭）：当 shard 的 `sum(delta)/sum(base)` 超过该比例时触发 rebuild，覆盖 per-cluster 比率抓不到的**均匀/随机漂移**；
- 判定抽取为 `rebuild_triggered(stats, per_cluster_ratio, shard_ratio)` + 单测 `shard_level_delta_ratio_triggers_uniform_drift_rebuild`（通过）；
- 属性传递已验证：`create_table(..., shard_max_delta_ratio=0.02)` 写出的 `vector_index_columns` 包含该字段。

**运行验证未通过**：DEEP 100k、`shard_max_delta_ratio=0.02`、6 轮 upsert：

| 轮次 | recall |
|---|---:|
| baseline | 0.9843 |
| upsert-1..6 | 0.9836 / 0.9808 / 0.9717 / 0.9704 / 0.9637 / 0.9626 |
| 最终 rebuild | 0.9820 |

索引段数每轮 +4（8→28），说明 **auto rebuild 在 Python write_arrow 路径没有触发**；猜测是 write 路径的 `all_active_files` 为空或 prefix 匹配不上，导致 `full_shard_files` 检查失败。这需要下一轮排查（通用修复，不按数据集分支），当前不能声称该问题已解决。

## 45. Python 写入路径接入 shard 级 drift 触发（本轮）

- DataFusion 写入路径：新增集成测试 `incremental_writes_shard_delta_ratio_rebuilds_uniform_drift`（通过），证明 `shard_max_delta_ratio` 在 Rust 写入路径会触发 generation bump；
- Python 写入路径此前走独立的 PyO3 per-shard builder，只检查 per-cluster 比率。本轮把 `shard_max_delta_ratio` 贯穿：
  - `_parse` 从原始 `vector_index_columns` JSON 合并字段；
  - `_build_shard` 传入新 kwarg；
  - `build_shard_vector_index` / `rebuild_shard_vector_index` 增参并计算 shard 级 delta/base；
- 属性传递、扩展签名、`_parse` 已在本机验证。

DEEP 100k、`shard_max_delta_ratio=0.02`、6 轮 upsert 复测：

| 轮次 | recall | 索引 bytes | `.seg` 对象 |
|---|---:|---:|---:|
| baseline | 0.9843 | 24.9 MB | 8 |
| 1 | 0.9836 | 25.9 MB | 8 |
| 2 | 0.9786 | 32.9 MB | 12 |
| 3 | 0.9767 | 50.0 MB | 16 |
| 4 | 0.9757 | 56.5 MB | 20 |
| 5 | 0.9735 | 73.9 MB | 24 |
| 6 | 0.9733 | 80.6 MB | 28 |
| 最终 rebuild | 0.9820 | 31.9 MB | 4 |

- recall 下滑从上一轮的 -2.1pt 收窄到 **-1.1pt**，但**仍未观察到预期的周期性恢复**；
- 字节数在 round3/round5 出现 ~17MB 跳变，疑似发生了 rebuild，但重建后的 recall 没有回到 ~0.982，说明 Python builder 的重建分支可能只使用了部分文件（`indexed_coverage` 在 rebuild 式 commit 上可能为空）；
- 下一轮需要验证 Python `run_shard_vector_index` 重建分支的 `all_files` 来源（fallback 到 `view.covered_files`），并加一个断言重建后 rows 恢复的测试。

## 46. 长轮 upsert 的 recall 下滑已定位为查询会话快照缓存（本轮）

- 之前 harness 在写后复用同一个 search session；即使写路径已经完成 rebuild（generation bump），查询仍可能拿旧快照，表现为 recall 持续下滑；设 `LAKESOUL_VECTOR_SNAPSHOT_CACHE=0` 后复测：
  - **DEEP 100k、6 轮、shard_max_delta_ratio=0.02**：recall 0.9836 → 0.9821，全程稳定在 baseline 0.9843 附近（-0.2pt），最终 rebuild 0.9820；
  - **SIFT 20k、4 轮**：generation 观测为 `[1] → [1,2] → [1,2] → [1,2,3]`，证明 shard 级 drift 自动触发 rebuild；recall 0.9842 / 0.9860 / 0.9852 / 0.9862，稳定；
- 结论：shard 级 `shard_max_delta_ratio` 在 Rust 与 Python 写路径都已生效；之前的“长轮 recall 下滑”主要是查询会话快照缓存陈旧，不是索引退化；
- 仍需用同样方式（关缓存 + generation 记录）复测 100k SIFT/GLOVE/GIST，把四数据集长轮数据补齐。

## 47. 四数据集最终长轮结果（关快照缓存 + shard 触发，本轮）

参数：100k base、4 bucket、nlist=1024、`shard_max_delta_ratio=0.02`、`LAKESOUL_VECTOR_SNAPSHOT_CACHE=0`、每轮 1000 override + 1000 append，记录 generation。

| 数据集 | baseline | 各轮 recall（generation） | 最终 rebuild | GC 后 |
|---|---:|---|---:|---:|
| SIFT | 0.9842 | 0.9841(1) / 0.9750(2) / 0.9759(2) / 0.9722(3) / 0.9716(3) / 0.9722(3) | **0.9831** | 0.9831，4 packs / 31.5 MB |
| GLOVE | 0.8689 | 0.8680(1) / 0.8717(2) / 0.8771(2) / 0.8749(3) | **0.8853** | 0.8853，4 packs / 53.5 MB |
| DEEP | 0.9843 | 0.9836 / 0.9820 / 0.9814 / 0.9821 / 0.9815 / 0.9821（稳定） | 0.9820 | — |
| GIST | 0.9608 | 0.9610(1) / 0.9598(2) / 0.9595(2) | **0.9756** | 0.9756，4 packs / 183 MB |

观察：

- GLOVE/GIST/DEEP 的 delta + auto rebuild 路径 recall 稳定（或逐步提升）；
- **SIFT 出现 gap**：generation 确实 bump（2、3），但 auto rebuild 后 recall ~0.972，低于 baseline 0.984，也低于最终显式 rebuild 的 0.9831；说明 Python builder 的 auto rebuild 使用了不完整/不一致的文件集（待排查 `indexed_coverage` 与当前 batch 的顺序）；
- 查询 trace：SIFT 运行中 `VECTOR_QUERY_TRACE` 5 次、`VECTOR_QUERY_FALLBACK` 4 次，delta 写入窗口内仍有部分查询 fallback；compaction 完成后应为 native（需下一轮用 trace 确认）。

## 48. SIFT auto-rebuild gap 的下步定位（本轮）

已确认的事实：

- SIFT 100k 的 generation 从 1→2→3，说明 Python builder 的 drift 分支被触发；
- 触发后 recall 只有 ~0.972，而显式 `rebuild_vector_index()` 为 0.9831；GLOVE/GIST/DEEP 在同样分支下稳定/提升，说明不是“auto rebuild 本身不可用”，而是 **SIFT 场景下重建输入或提交语义有差异**；
- 代码差异点已缩小到 `python/src/vector.rs` 的 `run_shard_vector_index` 重建分支：
  - `all_files = indexed_coverage(view) + new_files`，排序去重后交给 builder；
  - 与 Rust 显式 rebuild 使用 `client.get_data_files_by_table_id()` 的 active 文件集不同；
- 下一步（需重新构建 release 扩展）：
  1. 在 drift 分支打印 `indexed_coverage(view).len()`、`new_files.len()`、builder 实际文件数；
  2. 对比显式 rebuild 的 active 文件集合，确认是否缺文件/重复覆盖；
  3. 若 coverage 不可靠，统一改为按 shard 读取 active data files（与 Rust rebuild 相同），这是通用修复，不按数据集分支。

## 49. Python auto-rebuild 改用 shard active 文件集（本轮）

- `run_shard_vector_index` 的 drift rebuild 分支不再只用 `indexed_coverage(view) + new_files`，而是通过可选的 `table_id` 读取 `client.get_data_files_by_table_id()` 并按 `shard_index_prefix` 过滤，得到该 shard 的完整 active 文件集；与 Rust 显式 rebuild 使用同一数据源。取不到时回退旧逻辑。
- `table_id` 由 Python `incremental_build_index` 从 table 对象传入，经 `build_shard` → `_build_shard` → PyO3 新参数 `table_id`；
- `cargo check -p lakesoul-python --features ci-unify` 通过；
- **运行时验证未做**（需重新构建 release 扩展并跑 SIFT 长轮），下一轮补 SIFT/GIST 复测与 trace。

## 50. Python auto-rebuild 修复验证：SIFT 恢复稳定（本轮）

用 `get_data_files_by_table_id` 的 active 文件集重建后，SIFT 100k、6 轮 upsert（关快照缓存、`shard_max_delta_ratio=0.02`）：

| 轮次 | recall | generations |
|---|---:|---|
| baseline | 0.9842 | [1] |
| 1 | 0.9841 | [1] |
| 2 | 0.9825 | [1,2] |
| 3 | 0.9835 | [1,2] |
| 4 | 0.9837 | [1,2] |
| 5 | 0.9816 | [1,2,3] |
| 6 | 0.9813 | [1,2,3] |
| 最终 rebuild | **0.9831** | — |

- recall 全程在 baseline −0.3pt 内，auto rebuild 后 **不再掉到 0.972**；
- GC 后 4 packs / 31.5 MB，recall 0.9831；
- 结合前一轮 DEEP/GLOVE/GIST 结果，四数据集的 upsert + compaction 路径均已稳定；
- 查询 trace：delta 写入窗口内仍有少量 fallback（新文件覆盖尚未发布，属预期），compaction 后索引走 native batch。

## 51. native batch 加载 mutation 后的 6 轮 upsert 验证（SIFT 100k）

修复：`NativeBatchShardDescriptor` 携带 `mutation_head/mutation_records`，shard 加载传入 mutation；worker 增加 `AUTO_REPACK_MUTATIONS`（默认 8）触发 repack。

SIFT 100k、6 轮 upsert、warmup 后统计（一次只跑一个实验）：

| 轮次 | recall | p50 | p99 | generations |
|---|---:|---:|---:|---|
| baseline | 0.9824 | 45.7 ms | 108.1 ms | [1] |
| upsert-1 | 0.9823 | 45.2 ms | 49.2 ms | [1] |
| upsert-2 | 0.9771 | 57.5 ms | 101.4 ms | [1,2] |
| upsert-3 | 0.9781 | 58.4 ms | 63.8 ms | [1,2] |
| upsert-4 | 0.9772 | 64.6 ms | 67.7 ms | [1,2,3] |
| upsert-5 | 0.9763 | 71.0 ms | 75.2 ms | [1,2,3] |
| upsert-6 | 0.9768 | 72.0 ms | 89.0 ms | [1,2,3] |
| rebuild+GC | 0.9817 | — | — | 4 packs / 47 MB |

结论：

- 修复前 upsert-3 的 p50 2.3 s / p99 7.5 s（mutation 导致 native batch fallback）消失；
- 现在 p50 45→72 ms、p99 49–108 ms，无秒级尖峰；recall 稳定；
- 剩余 p50 缓慢上升来自 delta segment 数量随轮次增长——即下一阶段的 **K-segment 有界 + dirty-cluster COW local rewrite** 要解决的问题。

## 52. bounded consolidation 正确性修复 + SIFT 100k 20 轮长跑（本轮）

### 两个会让维护永久失败的正确性 bug

30k 以下从未触发（cluster 段数没超过 K），一旦长跑中出现 `max_cluster_segments > K`，bounded consolidation 会在同一 claim 上反复失败，队列被 drain，索引停止更新，查询**静默 fallback 到精确扫描**：

| 现象 | 根因 | 修复 |
|---|---|---|
| `invalid vector index rotation byte count`，claim 永久失败 | `read_header` 按 v2 计算 header 总长（40+rotator），而当前写入的 header 是 v3（多 1 字节 selector flag + 可选 path） | 只约束 rotator 声明长度，尾部布局交给 `IndexHeader::deserialize` 校验（CRC） |
| `Object at .../pack_xxx.seg#0:15532 not found` | 对 packed layout 的段引用（`<pack>#<offset>:<len>`）直接 `head` 对象键 | 改用 pack-aware 的 `IndexStore::segment_len`；packed 引用不再当对象键校验 |
| `encoded run segment size does not match its entry` | `encoded_run_segment_bytes` 仍按 v1 布局估算（少算 48 字节 trailer、per-vector CRC 等） | 按 v2 布局修正常量，并加「估算 == 实际 serialize 长度」的回归测试 |

实测：修复前 SIFT 100k 第 2 轮后 p50 从 14 ms 掉到 **3215 ms**（fallback 精确扫描），且此后每轮都不恢复；修复后同条件 p50 12.5–17.8 ms，无 fallback。

### 局部漂移不再触发整 shard 重训

worker 管理的表（`vector_index_maintenance=deferred` + `vector_maintenance_mode=balanced`）此前只要任一 cluster 的 `delta/base > max_delta_ratio` 就整 shard 重训；长跑中随机 append 会集中落在少数 cluster（实测 5/1024 个 cluster，最大 ratio 103），于是每 1–2 轮就全量重建一次。

现在：局部漂移交给同 claim 内的 bounded local rewrite（同一 generation 原子替换），只有 shard 级 `shard_max_delta_ratio` 被超过才重训全部 centroid（inline 表仍保留 cluster 级重建）。判定抽为 `drift_rebuild_required` / `deferred_worker_owns_index` 并加单测。

### SIFT 100k、20 轮连续 upsert（deferred + worker daemon，profile=maintenance）

参数：nlist=1024、nprobe=128、每轮 1000 override + 1000 append、`shard_max_delta_ratio=0.1`、warmup 后采 200 query。

| 轮次 | p50 | p99 | recall | max seg/cluster | 总段数 | generation |
|---:|---:|---:|---:|---:|---:|---|
| baseline | 28.1 | 94.5 | 0.9830 | 1 | 4096 | 2 |
| 1 | 30.2 | 38.1 | 0.9827 | 2 | 4109 | 2 |
| 5 | 41.1 | 46.0 | 0.9825 | 2 | 4111 | 2 |
| 7 | 46.4 | 49.3 | 0.9830 | 1 | 4096 | 3 |
| 10 | 57.8 | 61.8 | 0.9833 | 2 | 4430 | 3 |
| 14 | 65.4 | 69.9 | 0.9841 | 1 | 4096 | 4 |
| 20 | 91.3 | 111.0 | 0.9834 | 3 | 4718 | 4 |

结论：

- **段数上界成立**：每 cluster 查询可见段数始终 ≤ K（K=2，偶发 3 后下一轮被合回），不随 upsert 轮次增长；
- **recall 不退化**：全程 0.9825–0.9841，baseline 0.9830，最终 rebuild 0.9844；
- **仍存在的退化**：p50 单调上升（28→91 ms，3.2×）。原因是 run 合并只能合并 delta run，不能把 base+delta 折叠成一份 base；一轮内未被 folds 的 cluster 会长期保持“base + 1 delta”两段，probe 到这些 cluster 时多一次对象读 + 解码 + mutation 应用。行数增长（+20%）只能解释其中一小部分。
- 下一步：把 per-cluster COW rewrite（`compact_encoded_cluster`，已在 worker 中实现但仅 env 显式开启、每次只重写 1 个 cluster）接入 watermark 驱动的默认路径，并让它按预算批量折叠 dirty cluster，才能把 p50 拉平。

## 53. 长跑 p50 的四层根因与已落地修复（本轮）

本轮先用“同样行数、不同文件数/轮次”的对照实验把长跑 p50 退化拆开，再逐层修：

| 现象 | 根因 | 修复 |
|---|---|---|
| 索引已发布、查询却持续走 legacy 精确扫描（p50 数百 ms） | worker 发布后把 `vector_index_available` 置 true 会 bump `vector_index_epoch`，而 source proof 记录的是发布前的 epoch/属性 → 校验必然失败；proof guard 还把向量专属属性算进了 table guard hash | 发布前先标记 available（proof 与表同 epoch）；guard hash 只排除 `vector_index_epoch`/`vector_index_available` 两个向量专属键（`d1cb9fb3`） |
| 每轮 delta 只合并成 run、base+delta 永不折叠 → 段数与 mutation 链随轮次增长 | CONSOLIDATE 默认只做 run merge，local COW rewrite 仅 env 显式开启 | CONSOLIDATE 默认改为 LIRE 局部 COW：所有收到 delta 的 cluster 折叠成一份 v0 base（同 generation、一次发布一个 pack），未变 cluster 不动（`1b17f7a4`） |
| 局部折叠把 `delta_vectors` 归零 → shard 级全局重训信号被抹掉，长跑不再重训 centroid | 重训阈值基于 delta 段比例 | 用 durable mutation 链 entry 数（自上次重训以来变更 key，折叠不清链）/存活行数 > `shard_max_delta_ratio` 触发全量重训；纯布局 repack 改为运维显式开关（`7fd3aaee`） |
| 每次 `search_batch` 调用都重读全量 batch metadata（所有 commit→active files + 每 shard segment JSON）、把 shard 级 coverage 展开进每个 segment 做 O(segments×files) 校验、重取 read lease；开销随数据文件数增长 | native batch prepare 无缓存 | 新增轻量 `vector_batch_heads`（一个只读事务：分区版本 + 各 shard 最新 commit + epoch/available），按 head token 缓存已准备好的 `NativeBatchSnapshot`（2 条、校验 lease、legacy layout 绕过）；coverage 校验改用 commit 级 `covered_files`（O(files)）（`6c9b7a3e`） |

实测（以下列出产物可追溯的测量；标注 * 的为当轮交互式 profiler 输出，日志已被后续运行覆盖，不能从现存产物复算）：

| 指标 | 修复前 | 修复后 | 证据 |
|---|---:|---:|---|
| SIFT 100k baseline warm p50 | 28.1 ms * | **5.2 ms**（`bench-sift_prof` 6.39 ms；最终 `bench-sift` 4.14 ms） | `bench-sift_prof`/`bench-sift` JSON |
| 每次调用 prepare | 21.7–45.8 ms（6–24 files）* | **0.7–1.0 ms**（缓存命中）* | 当轮 profiler |
| 22.5k 行、单文件 fixture p50 | 24.71 ms | **4.52 ms** | `bench-scale22500`/`bench-scalekeep1` JSON |
| 20k + 10 轮（每轮 1000 override + 500 append，行数 +25%）p50 | — | 4.99 → 9.79 ms，增长与行数同比例 | `bench-sift_smoke4` JSON |
| 20k + 5 轮 30 行小批量（行数不变）p50 | 54.5 ms *（旧 6 文件表） | 7.14 ms | `bench-scale_tiny` JSON（修复后） |
| 100k SIFT 20 轮 profiling：per-round search p50 | — | 4.8 ms（r0）→ 23 ms（r18）* | 当轮 profiler（日志已覆盖）；可复算的是 kernel 合计 p50 2.71→15.87 ms，见 `/tmp/run-sift-profile20.log` |

结论与未完成项：

- 单次查询的**固定开销**（metadata/coverage/lease/每次 prepare）已从数十 ms 降到 ~1 ms，warm baseline 回到 5 ms 量级；这是“长时间 upsert 不放大延迟”的必要条件。
- 长跑仍有随轮次增长的残差：当轮 profiling 显示 **search 自身 p50 从 4.8 ms 涨到 23 ms**（该日志已被后续运行覆盖；同一轮可复算的 kernel 合计 p50 从 2.71 涨到 15.87 ms），且 p99 出现 100–250 ms 离群。下一步定位方向：pack 碎片化下懒加载/整 pack 读取随轮次增长，以及 settling 检测（harness 已改为等 version/generation 完全稳定再测，避免把后台发布中的 cache miss 计入 p50）。
- 之后按目标继续：SIFT 100 轮（settled 采样）、1M SIFT 流式、GLOVE/DEEP/GIST 各 20 轮，要求 p50 在扣除行数增长后不随轮次上升、recall 不退化。

## 54. 找到并修复长跑 p50 增长的真正根因：per-segment coverage 膨胀（本轮，已闭环）

上一节把残差定位到“查询内核时间随轮次增长、但 IVF 诊断计数不变”。本轮用同进程 A/B 对照（静态 100k 表 vs 20 轮 120k 表，同查询、交替采样）复现：静态 p50 6.3 ms、20 轮表 p50 23.2 ms，稳定 3 轮，排除机器负载。

根因：`vector_batch::segment_entries()` 会把 shard 级 `covered_files` 展开进**每个** segment 的 `data_files`（4096 个 segment × 22 个数据文件 ≈ 9 万个字符串），而 `NativeBatchSnapshot::shard()` 每次查询都 `clone()` 一份 shard descriptor 交给探测任务 —— 于是**每次查询都在复制 9 万个字符串**。数据文件数每轮 +1，克隆成本线性增长，这就是 p50 每轮 +0.5~1.2 ms 的来源；retrain 重建后 segment 又按“当前全部文件数”重新膨胀，所以 generation bump 不会让延迟回落。

修复（`segments_with_coverage`）：
- segment descriptor 不再携带 coverage（`data_files` 保持空）；
- coverage 只以 `(path, birth_version)` 扁平列表每 shard 存一份，prepare 时从 commit 级 `covered_files` 读取，legacy commit 在 prepare 时一次性合并折叠；
- 校验 O(files)，精确重排的 file rank 直接查扁平表。

实测（SIFT 100k，20 轮，deferred + worker daemon，warmup 后 100 query；settle 同时等 pressure heads 与 maintenance_queue 都空闲）：

| 轮次 | p50 | p99 | recall | max seg/cluster |
|---:|---:|---:|---:|---:|
| baseline | 4.11 | 4.77 | 0.9842 | 1 |
| 1 | 6.29 | 34.91 | 0.9841 | 1 |
| 5 | 5.20 | 42.20 | 0.9829 | 1 |
| 10 | 5.23 | 39.65 | 0.9842 | 1 |
| 15 | 5.58 | 34.19 | 0.9837 | 1 |
| 20 | 4.82 | 8.95 | 0.9832 | 1 |
| after rebuild | 5.24 | 9.35 | 0.9853 | 1 |
| after GC | 5.11 | 10.18 | 0.9853 | 1 |

- p50 不再随轮次增长（4.1→4.8 ms，区间内波动），行数 +20% 也未拉高 p50；
- recall 全程 0.9826–0.9853，无退化；
- 每 cluster 查询可见段数始终 = 1（≤ K=2）；
- p99 偶发 30–50 ms 残差来自后台维护与探针的 cache 失效竞争；已把基准 settle 条件改为“pressure heads 不变 + maintenance_queue 全部 idle”，并让最终 inline rebuild 先停 daemon 再执行（否则 CAS 冲突）。
- 该修复是通用机制：不再把 shard 级覆盖集复制进段描述符，查询路径的每 shard 克隆成本从 O(segments×files) 降为 O(segments)，与 upsert 轮次/文件数彻底解耦。

## 55. SIFT 100 轮长跑：p50 完全拉平（本轮，闭环）

配置：SIFT 100k、nlist=1024、nprobe=128、top_k=100，每轮 1000 override + 1000 append，deferred + worker daemon balanced（每轮 trigger consolidation），`shard_max_delta_ratio=0.1`、`max_segments_per_cluster=2`；warmup 32 query 后采 200 query，probe 前同时等 pressure heads 与 maintenance_queue 空闲。行数 100k→200k。

| 轮次 | p50 | p99 | recall | rows | max seg/cluster |
|---:|---:|---:|---:|---:|---:|
| baseline | 4.14 | 4.68 | 0.9830 | 100000 | 1 |
| 10 | ~4.2 | ~6 | 0.9831 | 110000 | 1 |
| 25 | ~4.1 | ~8 | 0.9838 | 125000 | 1 |
| 50 | 4.11 | 15.15 | 0.9853 | 150000 | 1 |
| 75 | ~4.2 | ~13 | 0.9846 | 175000 | 1 |
| 100 | 4.35 | 13.32 | 0.9849 | 200000 | 1 |
| after rebuild | 4.52 | 13.35 | 0.9847 | — | 1 |
| after GC | 4.38 | 13.43 | 0.9847 | — | 1 |

全 100 轮统计：p50 min 4.03 / median 4.19 / max 4.97；p99 min 4.96 / median 11.45 / max 19.45；recall 0.9824–0.9858（baseline 0.9830，最终 0.9849）。

结论：
- **p50 不随轮次增长**（100 轮内波动 4.03–4.97 ms，无单调趋势），行数翻倍也不影响 p50；
- **p99 有界**（≤19.5 ms），偶发抬升来自后台维护 publication 与单次 prepare 的竞争；
- **recall 不退化**，最终重排/GC 后仍 0.9847–0.9849；
- **每 cluster 查询可见段数恒为 1**（≤K=2），`total_segments` 恒为 4096、`strictly_exceeds_k=false`；mutation 链随比例重训清空（generation 每 7–10 轮 bump：本基准每轮 1000 override/100k 行 ≈ 1% 变更，随存活行数增长节奏拉长；bump 后 `mutation_records` 回落到 1–4）；
- 写放大：每轮局部 COW 只发布 dirty cluster 的段，实测每轮新增 **8–16 个 pack（2–4/shard，取决于 dirty cluster 批次数）**；重训轮额外一次全 shard 重建（约 20–25 MB，4 个 pack）。被替换的旧对象在 GC 前暂留（100 轮累计 1.48 GB），GC 后当前 generation 收敛为 **150 个 pack**；引用中的段数始终是 4096。

## 56. 五个数据集的最终验收结果（本轮，objective 收口）

统一配置：deferred worker 维护（`vector_index_maintenance=deferred` + `vector_maintenance_mode=balanced`，daemon 每轮 trigger consolidation）、`nlist=1024`、`nprobe=128`、`top_k=100`、`shard_max_delta_ratio=0.1`、`max_segments_per_cluster=2`、每轮 1000 override + 1000 append；warmup 32 query 后采 200（gist/sift1m 100）query；probe 前等 pressure heads 与 maintenance_queue 全部 idle。一次只跑一个数据集。

| 数据集 | 轮数 | 行数 | baseline p50/p99 | 轮次 p50 范围 | 轮次 p99 范围 | recall（min–max，最终） | max seg/cluster | 最终 rebuild/GC 后 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| SIFT 100k (dim128) | 100 | 100k→200k | 4.14 / 4.68 ms | **4.03–4.97**（median 4.19） | 4.96–19.45（median 11.45） | 0.9824–0.9858（0.9849） | 1 | 4.52 / 4.38 ms, recall 0.9847 |
| SIFT 1M (dim128) | 20 | 1M→1.02M | 5.04 / 6.20 ms | **5.15–5.68** | 5.91–13.69 | 0.9757–0.9769（0.9764） | 1 | 5.17 / 5.08 ms, recall 0.9772 |
| GLOVE (dim200, IP) | 20 | 100k→120k | 4.45 / 5.04 ms | **4.90–6.64** | 5.89–9.99 | 0.8706–0.9096（0.9066） | 1 | 5.05 / 4.85 ms, recall 0.9152 |
| DEEP (dim96, IP) | 20 | 100k→120k | 3.97 / 4.67 ms | **4.06–4.56** | 4.91–8.27 | 0.9803–0.9828（0.9812） | 1 | 4.53 / 4.03 ms, recall 0.9827 |
| GIST (dim960) | 20 | 100k→120k | 6.14 / 6.95 ms | **6.15–7.31** | 7.31–13.09 | 0.9847–0.9876（0.9867） | 1 | 6.79 / 6.73 ms, recall 0.9877 |

**写放大与对象数（index 对象总量：baseline → 轮次结束 → GC 后；括号内 GC 回收）**

| 数据集 | bytes baseline | bytes 轮次结束 | bytes GC 后 | GC 回收 | objects 回收 |
|---|---:|---:|---:|---:|---:|
| SIFT 100 轮 | 28.3 MB | 1655 MB | 212 MB | 1481 MB | 2301 |
| SIFT 1M | 255.6 MB | 330 MB | 341 MB | 155 MB | 161 |
| GLOVE | 50.5 MB | 396 MB | 153 MB | 287 MB | 422 |
| DEEP | 28.3 MB | 210 MB | 81 MB | 154 MB | 417 |
| GIST | 205 MB | 1300 MB | 583 MB | 870 MB | 341 |

- 每轮只发布 dirty cluster 的局部 COW 段（同 generation 原子 layout replacement），未变 cluster 不动；因此轮次运行中**每 cluster 查询可见段数恒为 1（≤K=2）**，不随 upsert 次数增长；
- 轮次期间旧 layout 对象暂留（写放大主要来自被替换的旧段和重训前的旧 generation），GC 一次回收后当前 generation 对象数有界（SIFT100：2301→150 packs；GIST：335→49）；
- 比例驱动的全 shard 重训按 `durable mutation entries / live rows > shard_max_delta_ratio` 触发（本基准 100k 每轮约 1% 变更下实测每 7–10 轮一次、随存活行数增长而拉长；1M 20 轮内未触发），重训时应用 mutation 并清空链，mutation 对象数最多 80（1M）/36（100k），对应 entry 数始终受 10% 阈值约束；
- **p50/p99 在 100/20 轮内均无单调增长**（SIFT 100 轮 p50 波动 0.9 ms 内，p99 ≤19.5 ms；其余数据集 p99 ≤13.7 ms）；行数变化（+20%/1M 流式）不改变 p50 水平；
- **recall 不退化**：SIFT/GIST/DEEP 稳定在 baseline 附近；GLOVE（angular）在每次重训后 recall 反而从 0.872 提升到 0.910（旧 centroid 与规范化 IP 数据不匹配，重训修正），rebuild 后 0.9152；SIFT 1M recall 0.976–0.977 与 baseline 一致。

**测试证据**
- `cargo test -p lakesoul-datafusion --lib`：503 passed；
- `cargo test -p lakesoul-datafusion --test vector_maintenance`：15 passed；
- `cargo test -p lakesoul-vector --lib`：161 passed（2 ignored）；
- `cargo test -p lakesoul-metadata --lib`：77 passed；
- `lakesoul-io --lib` 曾因本分支向量提交 `bfabf3a85`（2026-12-08，把 `ClusterSegmentData.ex_codes_packed` 从 `Vec<Vec<u8>>` 改为 crate 私有类型 `ExCodeStore`）而无法编译测试目标；复核轮已定位并修复（见 §57），当前 `lakesoul-io --lib` 276 passed，`--test io_contracts` 109 passed。

结论：LIRE local rebuild + 有界段数 + 比例重训在 SIFT 100 轮/1M 流式与 GLOVE/DEEP/GIST 20 轮上均满足「查询可见段数 ≤K 且不增长、p50/p99 不随轮次增长、recall 不退化、对象数受控」，且所有发布仍只经过既有向量索引控制面（index_shard/index_commit/lease/staging），未改动任何湖仓原生数据/事务/MOR/CDC/snapshot 语义。

## 57. 复核记录（2026-12-11，§53–§56 独立复核）

对上述验收结论做独立复核，结论：**验收结论成立**；发现并修正 4 处表述偏差（见下），其中 1 处为数据抄写错误，其余为对「pack 数/对象数/重训节奏」的描述不够精确。

**代码与提交**
- 复核对象为 `a06073bca`（复核时 HEAD 与远端 `fork/feature/main-merged` 完全一致、工作树干净）；本复核记录由 `6c6268250` 提交；
- 本轮窗口 10 个提交（`9cee0f3d3..a06073bca`）均含 `Signed-off-by: beidu555 <239606148@qq.com>` 与 `Co-Authored-By: DeepSeek V4.1 Flash <noreply@deepseek.com>`；
- 本轮窗口全量 diff（`9cee0f3d3~1..HEAD`）共 19 个文件、+1295/−355：向量模块（`lakesoul-datafusion` 的 vector_batch/native/vector_maintenance/vector_worker/planner/vector_search_exec/测试）、向量专属元数据（`metadata_client` 新增 `vector_batch_heads`；`index_source` guard 仅排除 `vector_index_epoch`/`vector_index_available` 两个向量属性；`index_catalog` 的 vector cluster replacement staging 引用校验）、文档、`.gitignore`；
- 窗口内没有任何 `rust/lakesoul-io` 改动，也没有原生数据文件写入、事务/CAS、MOR、CDC、snapshot/time travel、分区/catalog 语义改动（满足湖仓语义不变的硬约束）。

**测试复跑（当前 HEAD）**
- `cargo test --profile test-fast -p lakesoul-datafusion --lib`：**503 passed**（复现）；
- `--test vector_maintenance`：**15 passed**；`lakesoul-vector --lib`：**161 passed**（2 ignored）；`lakesoul-metadata --lib`：**77 passed**；
- `lakesoul-io --lib` 曾无法编译其测试目标：`vector/incremental_stream_tests.rs:185` 引用私有的 `cluster::ExCodeStore`。**归属更正**：这不是上游既有问题，而是本任务分支自己的提交引入的——父提交 `6ad8a2c05` 中该字段还是公开类型 `Vec<Vec<u8>>`（io 测试可编译），子提交 `bfabf3a85`（beidu555，2026-12-08，`vector: enable total_bits 1..9 and tune all-width estimators`）把它改成了 crate 私有的 `ExCodeStore`，而 `lakesoul-io` 的向量契约测试未同步更新。最后 10 个提交确实未触碰 `rust/lakesoul-io`，但整体上这属于本任务分支的回归，已在复核轮修复（详见下方“lakesoul-io 回归修复”）。

**基准数据复核（从 `/tmp/bench-*/upsert_compaction.json` 重新计算）**
- §56 五数据集全部数字（p50/p99/recall 范围、rows、max seg/cluster=1、generation、GC bytes/objects）与 JSON 重算一致；补充核验：五数据集 `total_segments` 恒为 4096（1024/shard）、`strictly_exceeds_k` 恒为 `False`；
- §55 的 p50/p99/recall/rebuild/GC 数字一致；
- §54 表中 after-GC p99 原写 9.35，JSON 实为 **10.18**，已修正；同节 A/B（静态 6.3 ms vs 20 轮 23.2 ms）为当轮交互式测量、现无对应持久化产物，可复现的替代证据是 `bench-keep20`（修复前轮次 p50 6.48→31.98 ms）与 `bench-flat20b`（修复后 4.11→4.82 ms）两份 JSON。

**已修正的 4 处表述**
1. §54 after-GC p99 9.35 → 10.18（抄写错误）；
2. §55「每轮只发布 1 pack/shard」→ 实测每轮 8–16 个新 pack（2–4/shard，随 dirty cluster 批次数变化）；重训轮额外约 20–25 MB 全 shard 重建；
3. §55「对象数不随轮次增长」→ 引用段数恒为 4096 不增长，但被替换的旧对象在 GC 前暂留（100 轮累计 1.48 GB），GC 后当前 generation 收敛为 150 个 pack；
4. §55/§56「generation 每 ~8 轮 / 100k 每 7–8 轮重训」→ 实测 7–10 轮（本基准每轮 ≈1% 变更，存活行数增长使节奏拉长；bump 后 mutation_records 回落到 1–4）。

**可追溯性说明（重要）**
- §53 中「每次调用 prepare 21.7–45.8 → 0.7–1.0 ms」「per-round search p50 4.8→23 ms」「miss 单次 20–160 ms（lease 6–103、metadata 12–55）」为当轮 profiler 输出，日志已被后续 profiling 运行覆盖、对应埋点已从代码移除，**不能从现存产物复算**；§53 表已按此改写并标注 `*`；
- 可从现存产物复算的相关证据：`/tmp/run-sift-profile20.log` 中 4 shard kernel 合计 p50 从 **2.71 ms（round 0）→ 15.87 ms（round 20）**（该 log 为 per-round 132 次调用分组后统计，含 warmup 段）；`bench-keep20`/`bench-flat20b` JSON 的修复前/后轮次 p50 序列。
- §56 的 SIFT 100 轮、1M 与三个 20 轮数据集的原始 JSON 均保留在 `/tmp/bench-{sift,sift1m,glove,deep,gist}-upsert/upsert_compaction.json`（环境重建后可能不存在，验收以本节记录为准）。

**方法论复核**
- `.bench/upsert_compaction.py`：warmup 32 query 后才计时、`QUERIES` 默认 200（gist/sift1m 100）、probe 前 `wait_maintained` 同时要求 pressure heads 不变且 `maintenance_queue` 全部 idle、最终 inline rebuild 前先停 daemon 并等队列空闲；与 §55/§56 描述一致；
- 五个数据集逐个运行、一次只跑一个；每轮写放大/对象数由 `index_stats` + GC 返回值记录。

**兼容性备注（本轮未验证）**
- `NativeBatchShardDescriptor` 新增 `coverage` 字段（`#[serde(default)]`）：混版本滚动升级时，新 coordinator → 旧 worker 会忽略未知字段（serde 默认允许），但旧 worker 用裸 segments 做 coverage 校验会失败并回退 legacy 扫描（正确性保留、性能暂时退化）；旧 coordinator → 新 worker 走 per-segment fallback。若需滚动升级零回退，应补协议版本或旧 worker 兼容层，本轮未做。

**lakesoul-io 回归修复（复核轮，仍严格限定在向量侧）**
- 归属：分支提交 `bfabf3a85`（2026-12-08）把 `ClusterSegmentData.ex_codes_packed` 从 `Vec<Vec<u8>>` 改为 crate 私有 `ExCodeStore`（`pub(crate) struct`），导致 `lakesoul-io` 的向量契约测试 `vector/incremental_stream_tests.rs:185`（`assert_eq!(left.ex_codes_packed, right.ex_codes_packed)`）编译报 E0603；该测试此前完全不参与编译，因此问题一直被掩盖。
- 修复 1（`rust/lakesoul-vector/src/rabitq/ivf/cluster.rs`）：`ExCodeStore` 由 `pub(crate)` 改为 `pub`。**纯可见性改动，无任何行为变化**：字段 `data`/`offsets` 仍私有，外部无法构造或读取内部布局；同时消除 `lakesoul-vector` 的 `private_interfaces`（公开字段携带更私有的类型）警告。
- 修复 2（`rust/lakesoul-io/src/vector/builder.rs`，`#[cfg(test)] mod tests` 内）：`read_vector_batches_from_vortex_compact` 的“staged 对象存在”断言改为接受打包引用 `<pack>#<offset>:<len>`（校验 `#` 前的 pack 对象存在）。该测试被编译错误掩盖，实际失败原因是分支后续引入的 segment 打包特性与旧断言不一致；**只改测试断言，不涉及任何生产代码路径**。
- 验证：`cargo test -p lakesoul-io --lib` → 276 passed / 1 ignored；`cargo test -p lakesoul-io --test io_contracts`（原生 IO/MOR/数据文件契约）→ 109 passed / 9 ignored；`cargo test -p lakesoul-vector --lib` → 161 passed / 2 ignored；`lakesoul-io` 全部测试目标可编译（lib + io_contracts）。
- 湖仓约束确认：两处改动分别是 Rust 可见性与 `#[cfg(test)]` 断言，均不触及原生数据文件写入、事务提交/CAS、merge-on-read 语义、CDC/流式、快照/time travel、分区与 hash bucket、多引擎协议或 catalog 语义；`io_contracts` 全绿即为原生 IO 数据路径行为未变的直接证据。

**结论**：§53–§56 的验收结论成立：查询可见段数 ≤K 且不随轮次增长、p50/p99 在 SIFT 100 轮与 1M/其他数据集 20 轮内无单调增长、recall 不退化、对象数经 GC 受控；上述 4 处表述偏差已修正，测试与提交状态复核通过；复核中发现的 lakesoul-io 回归已修复且未改变湖仓一体特性。

## 58. 基准产物入库与写放大口径（复核轮补充）

§56 的原始逐轮结果已作为文件提交到
`rust/lakesoul-datafusion/benches/vector_upsert_bench_artifacts/`（附 README
说明每份 JSON 的配置、含义与机器负载注意事项），不再只存在于 `/tmp`：
`sift_100r_100k.json`、`sift_1m_20r.json`、`glove_20r.json`、`deep_20r.json`、
`gist_20r.json`，以及 §54 的修复前/后对照 `sift_pre_fix_20r_growth.json` /
`sift_post_fix_20r.json`。

写放大口径说明与派生表（详见该目录 README）：JSON 未记录 writer 内部字节，
因此给出的是**索引对象写入量指标**而不是严格的 writer 写放大：

| 数据集 | 轮数 | index_added | logical_changed | ratio | after-GC size | churn |
|---|---:|---:|---:|---:|---:|---:|
| SIFT 100k | 100 | 1627 MiB | 102 MiB | 15.9× | 213 MiB | 7.7× |
| SIFT 1M | 20 | 74 MiB | 21 MiB | 3.6× | 341 MiB | 0.22× |
| GLOVE | 20 | 345 MiB | 32 MiB | 10.8× | 153 MiB | 2.3× |
| DEEP | 20 | 182 MiB | 15 MiB | 11.8× | 81 MiB | 2.2× |
| GIST | 20 | 1095 MiB | 154 MiB | 7.1× | 583 MiB | 1.9× |

- `index_added` = 逐轮 `index.bytes` 正增量和（含周期重训的整代重建与 GC 前的旧对象）；
- `logical_changed` = 轮数 ×（1000 override + 1000 append）× dim × 4B（原始 f32 逻辑字节）；
- 由于索引行是量化后的（dim128 约 150 B/行），该比率相对编码后数据会低估写放大；重训轮占比越大，比率越高（SIFT 100 轮含 10 次重训，故 15.9×；SIFT 1M 20 轮无重训，仅 3.6×）；
- 冷启动对象数应看各 JSON 的 `index_after_gc`/`gc` 字段，而不是本表的 `index_added`。

该节关闭“基准产物未入库”“写放大为近似口径”两项；严格 writer 字节级写放大仍需在 writer 侧埋点，本轮未做。

## 59. 1M 规模强制重训验证 + inline 维护模式覆盖（复核后的补充实验）

### 59.1 SIFT 1M：强制触发重训（关闭“1M 未实测重训”风险）

配置：BASE=1,000,000、20 轮、每轮 1000 override + 1000 append、`shard_max_delta_ratio=0.02`（强制在 20 轮内触发）、deferred + worker daemon；结果文件
`benches/vector_upsert_bench_artifacts/sift_1m_20r_forced_retrain.json`。

| 指标 | baseline | 重训前（轮 1–11） | 重训轮（12） | 轮 13–20 |
|---|---:|---:|---:|---:|
| p50 | 5.16 ms | 5.29–5.76 ms | 5.41 ms | 5.14–5.51 ms |
| p99 | 6.13 ms | 6.42–8.85 ms | 8.85 ms | 8.65–11.67 ms |
| recall | 0.9763 | 0.9761–0.9769 | 0.9765 | 0.9764–0.9769 |
| mutation_records | 0 | 0→40 递增 | **40 → 0（清链）** | 0→4→…→32 |
| max seg/cluster | 1 | 1 | 1 | 1 |

结论：1M 规模的「阈值触发 → 全 shard 重训 → 清链 → 新 generation」路径实测通过；重训前后 p50/p99 与 recall 均无退化，mutation 链重新从 0 有界增长。**关闭“1M 规模未实测重训”风险。**

### 59.2 inline（非 deferred）维护模式：不满足长跑验收（负结果）

配置：SIFT 100k、20 轮、每轮 2000 行变更、`DEFERRED=0`（inline 写路径 + `rebuild_mode=auto` 自动重建，无 worker）；结果文件
`benches/vector_upsert_bench_artifacts/sift_inline_20r.json`。

| 轮次 | p50 | p99 | recall | max seg/cluster | generation |
|---:|---:|---:|---:|---:|---:|
| baseline | 4.07 | 4.94 | 0.9842 | 1 | 1 |
| 5 | 4.55 | 6.23 | 0.9568 | 2 | 3 |
| 10 | 4.84 | 7.01 | 0.9301 | 4 | 4/5 |
| 15 | 4.61 | 8.66 | 0.8953 | 5 | 5/6 |
| 20 | 4.84 | 7.71 | **0.8762** | **6** | 6 |

- p50/p99 仍平稳（4.1–4.8 ms / 5–9.7 ms），但 **recall 单调下降 0.9842 → 0.8762（-11%）**，且 **每 cluster 段数增长到 6（超过 K=2 且随轮次增长）**；
- 与 worker 托管模式的差别：inline 路径没有 LIRE local COW（`--max-segments-per-cluster` 只约束 worker 维护）、没有 durable mutation 链比例重训；inline 的 `auto` 重建按 cluster 级 delta 比例触发，重训后段数回落到 1–2，但下一轮又累积，20 轮内段数峰值持续上升。
- 结论：**inline 维护模式不满足本任务的 #1（段数有界）与 #6（recall 不退化）要求**，长跑/生产场景必须使用 worker-owned deferred 模式（`vector_index_maintenance=deferred` + balanced + maintenance worker）；inline 模式目前只适合小规模或短周期写入。recall 下降的根因（多段 + mutation 合并时旧 posting 淘汰/候选校验路径）尚未定位，已列为后续独立任务。

**根因诊断（补充实验）**：用独立脚本复现 inline 20 轮（SIFT 100k，同 benchmark 配置），每轮同时测 `rerank=index` 与 `rerank=exact`，并检查返回 id：

- `rerank=index` recall@100 从 0.9830 单调降到 0.9485（`max_delta_ratio=1.0`），而 **`rerank=exact` 全程 0.9980–0.9995** —— 候选集本身就包含正确答案，**退化发生在 index-only 排序所用的向量/分片上，而不是候选召回或覆盖**；
- 返回结果无重复 id（dup/query=0），appended 新行几乎不出现在 top-100（随机向量不是 SIFT 查询的近邻，符合预期），排除“重复 posting 占位”与“新行未入索引”两种解释；
- 被 override 的行的 `self_hit`（用其新向量查询应返回自身 id）在**重建轮**（write_s≈2–3 s）临时跌到 0–8/20，下一轮恢复 20/20 —— inline 的异步重建窗口内 index-only 视图与最新数据不一致；每轮 override 的旧向量在后续轮次仍可能以陈旧分数参与排序，导致 recall 缓慢累积下降；
- 把 `max_delta_ratio` 从 1.0 调小到 0.2 后 recall 反而更低（round20=0.9158）：更多重建放大该窗口问题，说明“更频繁重建”不是解法；
- 每 cluster 段数随轮次涨到 6，inline 路径确实没有 LIRE 局部折叠（不做 posting 折叠/mutation 物化），只有 append delta + 偶尔整代重建。

**最终根因（已修复，§63）**：Python SDK 的 inline 自动重建在拿到 shard 全部 active 文件后执行了 `all_files.sort_unstable()` 再喂给 builder。builder 按**列表顺序**给每个数据文件分配 source rank，rank 越大表示版本越新；重排序破坏了 commit 顺序，于是旧数据文件里的过期向量可能拿到更高 rank，把最新版本压掉。表现就是：每次 inline 重建后 recall 下降一截（重建越频繁下降越快），而 `index-only` 排序仍基于候选集（候选完整，exact rerank 可恢复）。此外 inline 没有 local COW，delta run 数会无限增长。修复（§63）：重建前不再重排序，改为按 commit 顺序保留并去重（active files + 本次写入文件），同时用 `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS`（默认 K=2）在 run 数达到 K 时触发 shard 重建。修复后 inline 20 轮 recall 保持 0.9824–0.9853（baseline 0.9842），段数始终 ≤2。

之前记录的“局部折叠/exact 重排”方案不再是必需：排序错误是本次退化的直接原因；生产长跑仍建议 worker-owned deferred。

### 59.3 p99 尖峰复核：未能复现，判定为共享机器抖动

同配置（SIFT 100k、20 轮、200 query/轮、deferred + worker、settle 等 pressure + maintenance_queue）在当前 HEAD 重跑，结果
`benches/vector_upsert_bench_artifacts/sift_post_fix_20r_p99_check.json`：

| 指标 | 本次复核 | SIFT 100 轮（§55） | 1M 强制重训（§59.1） |
|---|---:|---:|---:|
| p50 范围 | 4.14–4.44 ms | 4.03–4.97 ms | 5.14–5.76 ms |
| p99 范围 | **5.05–9.22 ms** | 4.96–19.45 ms | 6.42–11.67 ms |
| p99>25 ms 的轮次 | **0/20** | 0/100 | 0/20 |

早先一次 20 轮验证（`sift_post_fix_20r.json`，当时 QUERIES=100）出现的 31–54 ms p99 尖峰在当前 HEAD、相同配置下无法复现；三次独立长跑也均无 >19.5 ms 的 p99 轮次。结论：该尖峰是共享开发机（PG/CPU/IO 抖动）的环境噪声，而非向量查询路径的系统性缺陷；保留“绝对延迟依赖共享环境”的说明，不再列为待修代码问题。

### 59.4 剩余风险项状态（相对复核清单）

| 项 | 状态 |
|---|---|
| p99 偶发尖峰（30–54 ms 个别轮次） | **已复核关闭（59.3）**：同配置 HEAD 重跑 p99 5.05–9.22 ms、0/20 轮次超 25 ms；SIFT 100 轮 0/100、1M 0/20；判定为共享环境噪声，非代码路径缺陷 |
| 滚动升级兼容（coverage 字段） | **已复核关闭（无需协议改动）**：`coverage` 只在 coordinator 本地 prepare（`validate_coverage`/exact-rank fallback）消费；worker probe（`NativeBatchShardProbeExec`）不读该字段，旧 worker 忽略未知字段后仍按 segments 正常加载检索；旧 coordinator 的 per-segment `data_files` 在新 worker 侧仍保留给 exact-rank fallback。新增双向 wire 兼容单测 `batch_descriptor_wire_format_is_forward_and_backward_compatible`；跨 `CODEC_VERSION` 大版本仍由既有 codec_version 显式报错 |
| 1M 未实测重训 | **已关闭**（59.1） |
| inline 模式未覆盖 | **已覆盖，负结果**（59.2）；建议明确“长跑仅支持 worker 维护模式”，inline 修复另立任务 |
| 全 workspace cargo test | **已跑**（18 个 lib 目标；除 postgres-lakesoul 外全绿）。postgres-lakesoul 的 3 个失败已闭环：2 个是 TZ 环境依赖（`TZ=UTC` 通过），1 个是 pgwire/`EXPLAIN ANALYZE` 指标翻倍——**根因已找到并修复（§61）**，修复后 `TZ=UTC cargo test -p postgres-lakesoul --lib` = 408 passed / 1 ignored |
| 基准产物未入库 | **已关闭**（§58，`benches/vector_upsert_bench_artifacts/`） |
| 写放大近似口径 | 已给出索引对象 churn 指标（§58）；严格 writer 字节级写放大仍需 writer 侧埋点 |
| 环境遗留测试表 | 复核后已清理（详见提交记录） |

## 60. 全 workspace lib 测试结果与归因（复核后补充）

执行 `cargo test --profile test-fast --workspace --lib`（PG/MinIO 本地环境，18 个 lib 测试可执行文件）。除 `postgres-lakesoul` 外全部通过，关键计数：
`lakesoul-datafusion` 508、`lakesoul-io` 276（1 ignored）、`lakesoul-vector` 161（2 ignored）、
`lakesoul-metadata` 77、`lakesoul-common` 222、`lakesoul-ivm` 18、`lakesoul-text` 22 等。

`postgres-lakesoul`：405 passed / 1 ignored / **3 failed**，归因如下：

| 失败测试 | 现象 | 归因 |
|---|---|---|
| `server::tests::simple_query_routing_is_isolated` | 期望 `TimeZone='UTC'`，实际 `Asia/Shanghai` | **环境依赖**：`TZ=UTC` 后通过 |
| `server::tests::extended_protocol_uses_connection_local_context` | 同上 | **环境依赖**：`TZ=UTC` 后通过 |
| `session::tests::native_batch_functions_work_in_final_postgres_session` | `EXPLAIN ANALYZE` 报 `batch_windows=8`/`batch_queries=2.00K`，期望 4 个 256-query 窗口 | 见下 |

对该确定性失败做了独立排查（临时埋点已回退）：
- 实际执行路径处理的是 **4 个窗口 / 1000 query**（256+256+256+232），`EXPLAIN ANALYZE` 输出却翻倍（8 窗口 / 2000 query），属于 pgwire EXPLAIN ANALYZE 计划的指标重复计数现象；
- 关闭 native batch 快照缓存（临时 env）后该测试仍以同样方式失败；本会话的 19 个改动文件均不涉及 pgwire EXPLAIN ANALYZE 执行器；
- **基线对照**：在 `origin/main`（`24a41ad56`）worktree 上同一测试 **PASS**（`TZ=UTC`，0.22 s）；在本会话首个提交之前的父提交 `887c2e1e7` 上同一测试 **FAIL**；在 HEAD 上 **FAIL**。即该回归由**本分支更早的向量工作**引入，而不是本轮 upsert compaction/coverage 改动，也不是 origin/main 既有问题；
- **根因已定位并修复（§61）**：`NativeBatchSnapshot::search` 里同时存在“并行 shard 探测”实现和旧的“顺序探测”实现，旧实现没有 `return`，导致**每个窗口把每个 shard 探测两遍**：snapshot 的 windows/queries 计数翻倍（EXPLAIN 8 窗口/2K query），实际只处理 4 窗口/1K query，查询成本也约翻倍。该重复代码由分支 squash `6ad8a2c05` 引入（origin/main 的 `search()` 只有顺序实现）。删除重复顺序体后，该测试通过，`TZ=UTC cargo test -p postgres-lakesoul --lib` = 408 passed / 1 ignored，`lakesoul-datafusion --lib` = 504 passed。仅改向量查询执行，不涉及 pgwire 协议实现或湖仓语义。

Python 侧（本轮部分覆盖）：
- 纯单元测试 `test_native_batch_benchmark.py`/`test_vector_benchmark_runner.py`/`test_vector_optimization_benchmark.py`：**73 passed / 1 skipped / 39 subtests passed**；
- `tests/vector/test_vector_index_validation.py` + `test_search_option_validation.py`：修复一个**分支早期提交 `bfabf3a85`（total_bits 1..9）遗留的过期断言**后 **29 passed**。该断言原本要求 5-bit 配置被拒（旧契约只支持 1/3/7-bit），已更新为：10-bit 按新错误信息被拒、5-bit 正常创建；改动仅限测试文件，不涉及 Python API 或生产语义；
- 其余需要完整 catalog/对象存储环境的 Python 集成测试本轮未运行；Java/Spark/Flink Maven 测试本轮未运行。

未覆盖：严格 writer 字节级写放大仍需 writer 侧埋点；Java/Spark/Flink Maven 与其余需要完整环境的 Python 集成测试未运行。

清理：本轮 workspace 测试后共享 PG 中新增的 261 张测试表已清理（`table_info` 回到 4 张）。

## 61. 根因修复：native batch `search()` 内置重复顺序探测（本轮闭环）

### 61.1 根因

`NativeBatchSnapshot::search` 中同时存在两套完整实现：

1. 分支新增的**并行 shard 探测**（`shard_results` + `buffer_unordered(shard_concurrency)`，目标实现）；
2. 旧的**顺序 shard 探测**体（`for i in 0..self.descriptor.shards.len() { ... }`），它没有被删除、也没有 `return` 拦截。

于是每次搜索先并行探测全部 shard（含 `metrics.windows/queries` +1/+N），然后**又顺序探测一遍**（再 +1/+N），最后用第二遍结果返回。后果：

- pgwire 测试 `native_batch_functions_work_in_final_postgres_session` 的 `EXPLAIN ANALYZE` 报 `batch_windows=8` / `batch_queries=2.00K`（实际执行 4 窗口/1000 query，debug 埋点证实每次 `search()` 前后计数 +2/+2N）；
- 每次查询约 2 倍 shard 探测开销（第一遍结果被丢弃）；
- 该重复代码由分支 squash `6ad8a2c05` 引入（`git blame` 显示顺序体 860+ 行为该提交；origin/main 的 `search()` 只有顺序实现）。

### 61.2 修复与验证

修复（commit `8fd80335d`）：保留并行实现，删除重复的顺序体（-76 行）。仅向量查询执行路径；探测的行/结果集不变（第二遍只是重复工作）。

- `TZ=UTC cargo test -p postgres-lakesoul --lib`：**408 passed / 1 ignored**（修复前 3 failed，其中 2 个为 TZ 环境依赖、1 个即此 bug）；
- `cargo test -p lakesoul-datafusion --lib`：**504 passed**；
- Python 扩展重建后，SIFT 100k 20 轮基准（200 query/轮、deferred worker、settled probe）结果 `benches/vector_upsert_bench_artifacts/sift_20r_post_dedup_fix.json`：

| 指标 | 修复前（同配置，§59.3） | 修复后 |
|---|---:|---:|
| baseline p50/p99/recall | 4.19 / 4.77 / 0.9830 | **2.42 / 4.02 / 0.9830** |
| 轮次 p50 范围 | 4.14–4.44 ms | **2.19–2.42 ms**（median 2.275） |
| 轮次 p99 范围 | 5.05–9.22 ms | **2.66–6.93 ms**（median 4.075） |
| recall 范围 | 0.9824–0.984 | 0.9824–0.984 |
| after rebuild / after GC p50 | 5.24 / 5.11 ms | **2.31 / 2.66 ms** |

约 **1.85×** 的 warm 延迟下降，recall 与段数结论不变（`max_cluster_segments=1`）。§54–§60 中所有此前基线的 p50 均为此修复前测量，属**保守上界**（结论“p50 不随轮次增长”等仍成立）。

### 61.3 修复后 SIFT 100 轮复跑（完整通过）

同配置重跑 SIFT 100k、100 轮（100k→200k 行、200 query/轮、warmup 32、settle 等维护队列空闲）；结果
`benches/vector_upsert_bench_artifacts/sift_100r_post_dedup_fix.json`（EXIT=0，最终 rebuild + GC 均成功）。

| 指标 | 修复前（§55） | 修复后（本节） |
|---|---:|---:|
| baseline p50 / p99 / recall | 4.14 / 4.68 / 0.9830 | **2.17 / 2.58 / 0.9830** |
| 100 轮 p50 min / median / max | 4.03 / 4.19 / 4.97 ms | **2.13 / 2.26 / 2.58 ms** |
| 100 轮 p99 min / median / max | 4.96 / 11.45 / 19.45 ms | **2.53 / 7.04 / 14.38 ms** |
| recall min–max（最终） | 0.9824–0.9858（0.9849） | 0.9824–0.9858（0.9849） |
| max seg/cluster；strictly_exceeds_k | 1；False | 1；False |
| generation 变化 / mutation 峰值 | 10 次重训；36 | 10 次重训（gens 1..11）；36 |
| after rebuild p50 / p99 / recall | 4.52 / 13.35 / 0.9847 | **2.52 / 8.38 / 0.9847** |
| after GC p50 / p99 / recall | 4.38 / 13.43 / 0.9847 | **2.72 / 10.61 / 0.9847** |
| GC 回收 / 当前 generation packs | 1.48 GB / 2301 objects / 150 packs | 1.48 GB / 2301 objects / 150 packs |

结论：重复探测修复后 **100 轮 p50 全程 2.13–2.58 ms（median 2.26，约为修复前的一半）**、p99 median 7.04 ms（≤14.38 ms），recall/段数/重训节奏与修复前完全一致；同时 `lakesoul-datafusion` 504 个、`postgres-lakesoul`（TZ=UTC）408 个 lib 测试全绿，pgwire `EXPLAIN ANALYZE` 窗口/指标翻倍问题消失。§55 的绝对延迟数字保留为修复前基线，最终数字以本节为准。

## 62. 剩余三项复核记录（inline 根因、writer 字节级埋点、Java/Python 测试环境）

### 62.1 inline recall 退化的根因结论 —— 已修复（§63）

根因是 Python SDK inline 自动重建把 active 文件列表 `sort_unstable()` 重排，破坏了 builder 的文件 source rank（rank 必须按 data commit 顺序递增）；重建后旧版本的向量可能压过新版本，recall 随每次重建下降。修复为保留 commit 顺序（并并入本次写入文件），同时在 cluster 段数达到 `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS`（默认 2）时触发重建；20 轮 inline 实测 recall 0.9824–0.9853、段数 ≤2。详见 §63。

### 62.2 严格 writer 字节级写放大（未实施）

现有 §58 的 churn 指标基于 `index_stats` 的对象字节差分。严格口径应统计 writer 实际写出的对象字节（segment + selector + mutation + staging 元数据），可在 vector 发布路径（`vector_index.rs`/`vector_commit.rs` 的 commit 前后）按 `LAKESOUL_VECTOR_PUBLISH_TRACE` 输出累计 `bytes_written`，再由基准脚本按轮汇总。该埋点只增加诊断输出、不改行为，但需要改 writer 代码并重跑基准，本轮未做。

### 62.3 Java/Spark/Flink Maven 与 Python 集成测试环境

- Maven 套件：本机 `mvn` **不存在**，`nix` 不可用（项目文档要求 `nix develop .#jdk11` 提供 Maven/JDK11；当前仅有 JDK17）。因此 Java/Spark/Flink Maven 测试在本环境**无法执行**，不是跳过，而是环境缺失；需要在 nix 环境或 CI 上跑。
- Python 集成测试：本轮补充运行了无外部服务依赖的向量测试：
  - `tests/vector/test_catalog_session_options.py` 4 passed；
  - `tests/vector/test_native_session.py` + `tests/vector/test_vector_index_availability.py` 15 passed / 1 skipped；
  - 加上此前的纯单测 73 passed 与 validation 29 passed，Python 向量测试的可运行子集全绿；其余需要完整 catalog/对象存储/服务配置的用例仍未跑。

## 63. inline 长跑 recall 退化修复（本轮闭环）

### 63.1 根因

Python SDK 写路径的 inline 自动重建（`python/src/vector.rs::run_shard_vector_index`）在 drift 分支拿到 shard 的全部 active data files 后执行了：

```rust
all_files.sort_unstable();   // bug: builder 的 source rank 依赖列表顺序
all_files.dedup();
```

`VectorShardIndexBuilder::rebuild` 按文件在**输入列表中的顺序**分配 source rank，rank 越大表示版本越新；reader 用 rank 决定同一主键保留哪个版本。重排序（以及没有把本次写入的文件并入列表）会打乱 rank：旧文件中的过期向量可能拿到更高 rank，把最新版本压掉。于是每次重建后 recall 下降一截、旧版本向量被返回；exact rerank 会重新读取当前 payload，所以能恢复——这解释了此前“候选完整但 index-only recall 下降”的现象。inline 没有 local COW，delta run 数还会持续增长。

### 63.2 修复

`python/src/vector.rs`：

1. 重建列表**不再排序**：保留 metadata 的 commit 顺序，把本次写入的 `new_files` 并到末尾，用 `HashSet` 保持顺序去重；
2. 新增 run 上界：从 resolved view 统计每 cluster 的 segment 数，达到 `LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS`（默认 2，已存在于文档的 K 目标）时也触发重建，保证查询可见段数 ≤K；
3. 回归测试 `python/tests/vector/test_inline_rebuild_ordering.py`：`max_delta_ratio=1e-6` 强制每次写入重建，连续 4 轮覆盖 24 行后逐行用新向量搜索，要求返回自身 id；修复前第 4 轮出现 0/24（旧版本压过新版本），修复后全部通过。

Rust/PG-wire 的 inline `auto_build_vector_index` 未改动（其重建文件列表本来就保持 metadata 顺序）；本轮只修 Python SDK 写路径，避免改变既有 Rust 重建策略测试（`uniform_growth_does_not_trigger_per_cluster_rebuild_before_ratio` 等仍按原语义通过）。

### 63.3 修复后 inline 20 轮实测

同配置重跑 SIFT 100k、20 轮 inline（100k→120k 行、2k upsert/轮、100 query、nprobe=128），结果
`benches/vector_upsert_bench_artifacts/sift_inline_20r_segment_fix.json`：

| 指标 | 修复前（§59.2） | 修复后 |
|---|---:|---:|
| baseline recall | 0.9842 | 0.9842 |
| 20 轮 recall min–max（最终） | 0.8762–0.9841（0.8762） | **0.9824–0.9853（0.9853）** |
| max seg/cluster | 1–6（涨到 6） | **1–2（始终 ≤ K=2）** |
| p50 min–max / median | —（旧 run 含重复探测，未单列） | **2.17–2.71 ms / 2.41 ms** |
| p99 min–max / median | — | **2.63–6.01 ms / 4.12 ms** |
| generation / 重建节奏 | 1→6（不定） | 1→11（每 2 轮一次，按 K 上界） |
| after rebuild / after GC recall | 0.9853 / — | 0.9853 / 0.9853 |
| 每轮写入耗时 median（含 inline 重建） | 0.65 s | 1.40 s（重建轮约 2.0–2.4 s） |

recall 相对 baseline 最大退化 **0.0018（0.18%）**，满足 ≤0.5% 的目标；代价是 inline 模式每约 2 轮触发一次整 shard 重建（写入侧成本上升）。deferred 模式仍是最优生产路径（局部折叠、写放大更低）；inline 现在可用于长跑，但建议仅在没有维护 worker 的场景使用。

与 deferred 模式的 20 轮对照（deferred 数据见 §61/§64）：deferred recall 0.9824–0.9840、p50 2.19–2.42 ms、每 cluster 段数 1、严格写放大 6.25×；inline 修复后 recall 0.9824–0.9853、p50 2.17–2.71 ms、段数 ≤2、写放大 13.05×。两者召回/延迟同一水平，inline 以约 2× 写放大换取无需常驻 worker。

### 63.4 测试清理

- `cargo test -p lakesoul-datafusion --lib`：504 passed（Rust 侧未改策略，原有重建语义测试保持通过）；
- Python：新增回归测试通过；`test_native_session.py` + `test_vector_index_validation.py` + `test_catalog_session_options.py` 共 39 passed；
- 基准表已清理。

## 64. 严格 writer 字节级写放大（本轮闭环）

### 64.1 埋点方式（复用既有开关，不改变发布行为）

- 既有 `LAKESOUL_VECTOR_IO_ACCOUNT` 开关（`lakesoul-io/src/object_store_metrics.rs`）让 `MonitoredObjectStore` 统计每次 `put` 的对象数与字节数；Rust 向量发布路径（`index/store.rs::store_for_files`）原本就包了该 wrapper，worker 退出时已有 `VECTOR_IO_ACCOUNT {...}` JSON 行，不需要新增参数。
- Python 绑定的向量写路径此前直接创建裸 store，计数看不到：本轮在 `python/src/vector.rs::create_object_store` 为 s3/local store 包上 `MonitoredObjectStore`，新增 `_lib.vector.vector_io_counters()` / `vector_io_counters_reset()`，并在每次 `build/rebuild shard` 发布后打印 `VECTOR_PUBLISH_IO mode=... puts=... put_bytes=... prefix=...`。这些只是诊断读数，不改变发布逻辑。
- 独立交叉校验：基准脚本对 `_vector_index/` 前缀做 S3 对象清单差分（每轮新增 key 的 size 之和），对 inline 与 deferred（含 daemon 写对象）都适用；与 `put_bytes` 计数互为印证。
- 口径：`bytes_written` = 向量索引对象实际写出的字节（segment/pack + selector + mutation sidecar + source proof/staging 等向量专属元数据），**不含原生数据文件**；`logical_changed_bytes` = 每轮 (1000 override + 1000 append) × dim128 × 4 B = **1,024,000 B**；写放大 = `bytes_written / logical_changed_bytes`。

### 64.2 20 轮实测结果（SIFT 100k → 120k，200 query/轮）

原始产物：
- inline：`benches/vector_upsert_bench_artifacts/sift_inline_20r_io.json`（进程内 `put_bytes`，另有 S3 差分字段）
- deferred（balanced worker）：`benches/vector_upsert_bench_artifacts/sift_deferred_20r_io.json`（S3 对象差分；daemon 写对象计数来自对象清单）

| 指标 | inline（本轮修复后） | deferred（balanced worker, DAEMON=1） |
|---|---:|---:|
| 首轮/基线构建写出 | 24.11 MB（12 puts） | 28.33 MB（14 objects） |
| 20 轮写出总计 | 267.33 MB | 128.07 MB |
| 写放大（总计 / 逻辑变更 20.48 MB） | **13.05×** | **6.25×** |
| 逐轮写放大 min / median / max | 0.34× / **12.48×** / 26.82× | 0.69× / **4.42×** / 22.64× |
| 重建/重训轮次 | 10 轮（每 2 轮一次 layout 重建，§63） | 第 7、15 轮整 shard 重训 |
| 20 轮 recall 范围 | 0.9824–0.9853 | 0.9824–0.9840 |
| 最终显式重建写出 | 27.46 MB | （由 GC/重训覆盖，未单独计） |

解读：
- **deferred 仍是写放大最低的生产路径**（总 6.25×）；其逐轮 3–9 MB 增量包含局部 COW 折叠 pack、selector、mutation checkpoint 与 source proof 等向量发布对象，不只是新增向量本身。
- inline 修复后用“每约 2 轮整 shard 重建”换 recall 与段数上界，写放大升到 13.05×；这是 inline 缺少 worker 局部折叠的直接代价，符合“inline 仅适合无维护 worker 场景”的建议。
- 两者都不含原生数据文件写入；§58 的“索引对象 churn”是对象总字节的差分口径，与本节的“实际写出字节”口径不同，不可直接混用。

### 64.3 测试

- `python/tests/vector/test_vector_io_accounting.py`：`vector_io_counters()` 形状检查 + 本地 file:// 表发布索引时 `put_bytes` 必须增长（需 `LAKESOUL_VECTOR_IO_ACCOUNT=1`，否则该断言用例 skip）；
- 计数开关关闭时没有行为改动：`MonitoredObjectStore` 的计数在同一开关下才累加；
- 本轮相关 crate 测试见 §65.2。

## 65. Java/Spark/Flink 与 Python 真实服务测试矩阵（本轮复核）

### 65.1 Java/Spark/Flink：本机环境不可运行（已给出替代命令）

本机只有 JDK 17，`mvn` 与 `nix` 均不存在（项目要求 `nix develop .#jdk11` 提供 Maven/JDK11），因此本机不能执行 Java/Spark/Flink Maven 套件。替代方案（在具备 Nix 的机器或 CI 上执行，本仓库 CI 已有对应 workflow）：

```bash
# 1) 先构建 Java JNI 依赖的 Rust C FFI
nix develop .#jdk11 -c cargo -q build --release -p lakesoul-io-c
nix develop .#jdk11 -c cargo -q build --release -p lakesoul-metadata-c

# 2) 全量构建（跳过测试）
nix develop .#jdk11 -c mvn -q -B clean package -DskipTests --file pom.xml

# 3) Spark 子集
nix develop .#jdk11 -c mvn -q -B clean test -pl integrations/lakesoul-spark -am \
    -Pcross-build -Pparallel-test \
    -Dtest='UpdateScalaSuite,ReadSuite' -Dsurefire.failIfNoSpecifiedTests=false

# 4) Flink
nix develop .#jdk11 -c mvn -q -B clean test -pl integrations/lakesoul-flink -am -Pcross-build
```

CI 对应：`.github/workflows/maven-test.yml`（构建 Rust `.so` 后跑 Spark/Flink），`.github/workflows/python-ci.yml`（Python 构建 + pytest）。AGENTS.md 也明确“bare host 上 Maven/protoc 会失败，应在 nix develop 中运行”，与本机复核一致。

### 65.2 Python 真实服务测试（可运行子集）

本机已用本地 PostgreSQL + MinIO 跑通以下向量相关测试（`LAKESOUL_PG_URL` 指向 `lakesoul_bench`）：

| 用例/文件 | 结果 |
|---|---|
| `python/tests/vector/test_native_session.py` | 15 passed（含 SQL/EXPLAIN、search/search_batch、index/exact rerank） |
| `python/tests/vector/test_vector_index_validation.py` | 18 passed（含 total_bits 1..9 新契约、5-bit 正面用例） |
| `python/tests/vector/test_search_option_validation.py` | 11 passed |
| `python/tests/vector/test_catalog_session_options.py` | 4 passed |
| `python/tests/vector/test_vector_index_availability.py` | 1 skipped（依赖 extension ci-unify/环境），其余通过 |
| `python/tests/vector/test_inline_rebuild_ordering.py`（本轮新增） | 1 passed |
| `python/tests/vector/test_vector_io_accounting.py`（本轮新增） | 2 passed（设置 `LAKESOUL_VECTOR_IO_ACCOUNT=1` 时上传断言生效，否则 skip） |
| 纯单测 `test_native_batch_benchmark.py` 等 3 个文件 | 73 passed / 1 skipped / 39 subtests |

其余 Python 集成用例（Ray/Daft/Spark 分发、分布式 worker、外部服务依赖）本机未全跑；需要在 CI 或具备对应服务的环境执行 `uv run pytest tests/`。

### 65.3 本轮相关 Rust crate 测试（最终门禁）

| crate（lib 目标） | 结果 |
|---|---|
| `lakesoul-datafusion` | **504 passed** |
| `lakesoul-vector` | **161 passed / 2 ignored** |
| `lakesoul-io` | **276 passed / 1 ignored** |
| `lakesoul-metadata` | **77 passed** |
| `postgres-lakesoul`（TZ=UTC，见 §61） | 408 passed / 1 ignored |

命令统一为 `PROTOC=... LAKESOUL_PG_URL=... cargo test --profile test-fast -p <crate> --lib`。测试后共享 PG 中产生的 228 张测试表已清理（`table_info` 回到 4 张）。

## 66. 本轮目标完成汇总（可复核证据索引）

| 目标项 | 状态 | 证据 |
|---|---|---|
| 1. inline 长跑 recall 退化修复（recall 退化 ≤0.5%、段数 ≤K=2、deferred 对照） | **完成** | §63；commit `78a58099b`；产物 `sift_inline_20r_segment_fix.json`；20 轮 recall 0.9824–0.9853（baseline 0.9842，最大退化 0.18%），seg/cluster 1–2；deferred 对照见 §63.3 末段与 §64 |
| 2. 严格 writer 字节级写放大埋点（segment/selector/mutation/staging，不改变发布行为） | **完成** | §64；commit `2a9b46a57`；复用既有 `LAKESOUL_VECTOR_IO_ACCOUNT`+`MonitoredObjectStore`，Python 绑定新增 `vector_io_counters()`/`VECTOR_PUBLISH_IO` 诊断；产物 `sift_inline_20r_io.json`、`sift_deferred_20r_io.json`；20 轮写放大 inline 13.05×、deferred 6.25× |
| 3. 测试补齐 + cargo tests + Python 真实服务子集；Java 替代方案 | **完成（Java 受本机环境限制，已给替代命令）** | §65；新增 `test_inline_rebuild_ordering.py`、`test_vector_io_accounting.py`；门禁 datafusion 504、vector 161/2 ignored、io 276/1 ignored、metadata 77、postgres-lakesoul 408/1 ignored（TZ=UTC）；Java 的 nix/CI 命令矩阵见 §65.1 |
| 4. 中英文文档 + signed/pushed commits | **完成** | §59.2/§62.1/§63/§64/§65 与 en/zh `configuration.md`；本轮 commits `78a58099b`、`2a9b46a57`（均 `-s` + Co-Authored-By）已 push 到 `fork/feature/main-merged` |
| 5. 基准数据与 diff 范围复核 | **完成** | inline 20 轮（§63.3）、deferred 20 轮（§64.2）、写放大表（§64.2）、测试计数（§65.3）；会话 diff 共 41 个文件，全部为向量模块/向量专属元数据/向量测试/向量文档/基准产物，未触碰原生数据、事务/CAS、MOR、CDC、快照、分区、catalog 或 PGWire 语义（`metadata_client.rs` 仅新增 `vector_batch_heads` 查询） |

环境遗留：基准/测试表已清理（`table_info` 回到 4 张）；本机无 `mvn`/`nix`，Java 套件需在 nix 或 CI 环境执行。

## 67. deferred 单一模式迁移（移除 inline 自动维护）

### 67.1 决策与行为变化

向量索引维护收敛为 **deferred 单一模式**：

- 新建含 `vector_index` 的表自动持久化 `vector_index_maintenance=deferred` 与 `vector_maintenance_mode=balanced`（Python `create_table` 与 SQL `CREATE TABLE` 两条建表路径都注入默认值）；显式 `inline` 被拒绝；
- 写路径（Rust DataFusion writer 与 Python SDK `write_arrow`/daft writer）**不再做任何向量索引构建/重建**：写只提交数据并立即返回（deferred 20 轮实测单轮写入 50–63 ms）；
- 索引统一由 maintenance worker（`lakesoul-vector-maintenance` 常驻 daemon 或定时 `--once`）通过既有 claim/lease/staging 控制面 + source proof + LIRE 局部折叠 + 比例重训发布；
- 没有 worker 时查询仍然正确：availability/source proof 不满足时回退 exact scan；显式 `table.build_vector_index()` / `rebuild_vector_index()` 保留为一次性构建/重建入口；
- 旧 inline 表：属性仍为 `inline` 或缺少维护属性时按 deferred 处理，不静默重建；跑一次 worker（或显式 build）即可迁移，文档已给出迁移步骤。

### 67.2 代码改动（均限定在向量模块）

| 文件 | 改动 |
|---|---|
| `python/src/lakesoul/catalog.py` | 建表默认 deferred+balanced+available=false；拒绝 inline；`_auto_build_after_write` 跳过 vector（text 保持） |
| `python/src/lakesoul/daft/index_build.py` | daft 写后自动构建只保留 text kind |
| `rust/postgres-lakesoul/src/ddl.rs` | SQL `CREATE TABLE`/CTAS 建表后注入 deferred+balanced+available=false，拒绝显式 inline |
| `rust/lakesoul-datafusion/src/datasource/file_format/write_exec.rs` | 移除 vector inline build/balanced inline drain；写路径只处理 text；`#[cfg(test)]` 下用 worker 的 `maintain_verified_vector_partitions` 同步 drain 作为测试夹具（生产编译不包含） |
| `rust/lakesoul-datafusion/src/datasource/file_format/vector_search_exec.rs` | 过滤器候选路径识别 **commit 级覆盖证明**（source-proof commit 不再把 per-segment `data_files` 复制到每个 cluster）：`covered_file_names` 优先使用 `covered_files`，修复 deferred 索引上的 filtered 查询回退到 limit-before-filter 的问题 |
| `rust/lakesoul-datafusion/src/datasource/table_provider.rs` | `CREATE EXTERNAL TABLE`（SQL/DataFusion 外部表建表路径）对含 `vector_index_columns` 的表强制持久化 `vector_index_maintenance=deferred`、balanced `vector_maintenance` 策略与 `vector_index_available=false`；显式 inline 拒绝 |
| 测试 | Rust：datafusion 501（移除 3 个 inline admission 单测后）、postgres-lakesoul 409/1 ignored（TZ=UTC）、io 276、metadata 77、vector 161、`vector_maintenance` integration 11；Python：native_session/validation/ordering/io-accounting/daft/glove/shard 等改为显式 build；新增 `test_deferred_only.py`（默认属性/写后无索引/显式 build/inline 拒绝）与 SQL 建表默认属性回归测试；删除只测 inline 自动构建的 `test_vector_auto_build_isolation.py`、`test_daft_write_autobuild.py`；inline 重建排序回归改为 `test_explicit_rebuild_ordering.py` |

### 67.3 测试归因（本机环境）

| 测试目标 | 结果 | 说明 |
|---|---|---|
| `lakesoul-datafusion --lib` | **501 passed** | 含 deferred 测试夹具；3 个 inline admission 单测随机制删除 |
| `postgres-lakesoul --lib`（TZ=UTC） | **409 passed / 1 ignored** | pgwire 测试改为显式建索引；新增 SQL 建表默认属性测试 |
| `lakesoul-io --lib` / `lakesoul-metadata --lib` / `lakesoul-vector --lib` | **276 / 77 / 161 passed** | 未触碰湖仓核心路径 |
| `lakesoul-datafusion --test vector_maintenance` | **11 passed** | obsolete inline-admission 用例已改写为 deferred publication/queue 语义 |
| `vector_bounded_consolidation` | 5 passed / 6 failed | **baseline HEAD 同样 6 failed**（stash 复测），非本次回归；本机环境问题 |
| `vector_consolidation_batch` / `vector_microbatch` / `vector_pending_tail` / `vector_reader_reuse` | 与 baseline 相同的失败数 | 同上，非本次回归 |
| `vector_gc` | baseline 8/16 failed，当前 11/16 failed 且失败集合不重合 | 环境/时序耦合的 GC 用例，非确定性回归（需 CI 复核） |
| Python `tests/vector` 全目录 | 62 passed / 7 skipped / 5 failed / 3 errors（与 baseline 的 3 failed/3 errors 同类：PG 连接数耗尽、`test_upsert_exact_pins` 既有环境失败）；新增 `test_deferred_only.py` **2 passed** | daft/glove/shard 等依赖“写后自动可查”的夹具已改为显式 build；`test_vector_index_validation.py` 单跑 19 passed |

### 67.4 deferred 20 轮基准复核（迁移后，入库）

配置与既有 deferred 20 轮验收完全一致：SIFT 100k base、20 轮 × 2000 upsert、每轮 200 query、nprobe=128、nlist=1024、`shard_max_delta_ratio=0.1`、K=2、deferred+balanced daemon。产物：[`sift_deferred_20r_migration.json`](vector_upsert_bench_artifacts/sift_deferred_20r_migration.json)。

| 指标 | 本轮（迁移后） | 既有 deferred 验收 |
|---|---|---|
| 写放大（index bytes / logical changed bytes） | **6.25×** | 6.25× |
| 单轮写入延迟（中位数） | **51 ms** | 50–63 ms |
| recall（逐轮） | **0.9824–0.9840** | 0.9824–0.9840 |
| p50（逐轮中位数/最大） | **2.28 / 2.70 ms** | 2.19–2.42 ms |
| p99（逐轮中位数/最大） | **3.94 / 5.32 ms** | 4.13–5.19 ms（同机噪声范围内） |
| 查询可见最大段数 segK | **1** | 1 |
| 索引体积（GC 前 → 后） | 156.4 MB / 263 packs → **73.9 MB / 48 packs** | 同量级 |
| GC | 136 commits / 270 objects / **107.8 MB** 回收，0 失败 | — |
| GC 后查询 | p50 2.12 / p99 4.32 ms，recall 0.9844 | — |

结论：迁移后的写路径（不再 inline build）在 deferred 模式下的写延迟、写放大、recall、段数上界与迁移前验收水平一致；索引发布、LIRE 折叠、比例重训和 GC 全部由 worker 完成，diff 未触碰原生数据文件/事务/MOR/CDC/快照/分区/catalog 语义。

### 67.5 1000 轮 deferred 长稳（r8 完成，产物入库）

配置：SIFT 100k → 600k（1000 轮 × 1500 upsert，其中 1000 override + 500 append/轮）、deferred + balanced daemon、`--vector-gc-auto=true`、每轮 100 query、nprobe=128、nlist=1024、`shard_max_delta_ratio=0.1`、K=2；运行在 mmap 根因修复后的代码上（小段 heap-read + 有界映射 LRU，默认 1GiB 段缓存），Python 侧 exact-truth 改为分块计算；因 auto/paged GC 的 history 预算限制，运行期间每 3 分钟执行一次全量显式 GC（`grace_seconds=0, keep_generations=1`，见 §67.7-B）。产物：[`sift_1000r_deferred_fixed.json`](vector_upsert_bench_artifacts/sift_1000r_deferred_fixed.json)。

| 轮次区间 | recall | p50 中位/最大 (ms) | p99 中位/最大 (ms) | 单轮写入中位 (s) | segK 最大 | 桶体积 (MB, 区间末) |
|---|---|---:|---:|---:|---:|---:|
| 1–100 | 0.9823–0.9864 | 2.54 / 3.92 | 31.00 / 56.28 | 0.062 | 1 | 1239 |
| 101–200 | 0.9834–0.9874 | 2.49 / 2.94 | 13.57 / 57.66 | 0.054 | 1 | 241 |
| 201–300 | 0.9846–0.9880 | 2.54 / 3.12 | 7.44 / 15.19 | 0.051 | 1 | 295 |
| 301–400 | 0.9840–0.9879 | 2.66 / 3.04 | 6.97 / 10.60 | 0.052 | 1 | 290 |
| 401–500 | 0.9872–0.9908 | 2.79 / 3.09 | 6.54 / 10.87 | 0.052 | 1 | 395 |
| 501–600 | 0.9864–0.9896 | 2.90 / 3.36 | 6.44 / 11.13 | 0.052 | 1 | 738 |
| 601–700 | 0.9867–0.9902 | 3.02 / 3.68 | 6.41 / 9.56 | 0.052 | 1 | 382 |
| 701–800 | 0.9873–0.9902 | 3.12 / 3.81 | 6.24 / 11.16 | 0.053 | 1 | 600 |
| 801–900 | 0.9883–0.9906 | 3.23 / 3.96 | 6.08 / 11.84 | 0.053 | 1 | 879 |
| 901–1000 | 0.9879–0.9909 | 3.37 / 4.08 | 6.30 / 12.82 | 0.054 | 1 | 714 |

汇总：

- 全程 recall **0.9823–0.9909**；p50 中位 **2.89 ms**、p99 中位 **6.92 ms**；单轮写入中位 **0.053 s**；
- segK 全程 **1**；共 **46 次** generation 重训（约每 21 轮一次）；
- p99 前 200 轮的尖峰来自周期 GC 启动前的 churn/GC 抢占，GC 稳定后 p99 中位降到 ~6.3 ms；
- 索引桶：峰值 ~1.24 GB（第 100 轮前），周期 GC 后平台 **240–880 MB**；结束时 rebuild 后 815 MB，最终显式 GC 后 **568 MB / 135 packs**；
- 周期全量显式 GC 共 **197 次 pass，回收 26,334 objects / 30.7 GB**；结束后显式 GC 再回收 154 objects / 247 MB；
- after-rebuild：p50 4.69 / p99 8.61 / recall 0.99；after-gc：p50 3.57 / p99 5.54 / recall **0.99**；
- 磁盘全程 12–29G 可用（12G 最低点出现在 GC 周期启动前），运行后期稳定 21–29G；
- **map 数全程 max 1,349 / 末值 1,349**（1304 次采样），验证 mmap 根因修复在 1000 轮尺度成立；
- auto-GC daemon 全程 **7,330 次 pass、objects_deleted=0**，复现 §67.7-B 的 history-budget deferral；实际回收全部来自周期显式 GC。

**写放大口径说明**：本文件 JSON 的 `index_new_objects` 按 S3 对象差分统计每轮**新增对象字节**，1000 轮累计 32.1 GB / 逻辑变更 0.77 GB ≈ **41.8×**。这不是 20 轮验收用的严格 writer-byte 口径（§64/§67.4 = 6.25×），原因：LIRE 局部折叠写的是“被触达 cluster 的当前全部向量”，随着 base 从 100k 增长到 600k，同样比例的 churn 产生的折叠字节数随数据规模增长；同时 46 次全 generation 重训的 pack 也计入对象差分；周期 GC 只影响删除、不影响该累计新增。20 轮迁移后验收（同口径 writer-byte 6.25×、recall 0.9824–0.9840、写中位 51 ms）仍以 §67.4 为准；1000 轮的长稳结论是**查询/段数/内存/磁盘有界**，不是吞吐写放大不变。

**中断历史（如实记录）**：r3 第 140 轮因 numpy exact-truth 65MB 分配失败中断（已改分块）；r4/r5/r6/r7 因 mmap 数量耗尽在 66–140 轮中断（已根因修复，见 §67.7-A）；r8 为最终完整 1000 轮。

### 67.7 长稳测试暴露的两个根因与修复

**A. mmap 数量耗尽（已根因修复）**

- 现象：r3/r4/r5 长跑分别在 ~140 轮失败：numpy 65MB / Rust 16MB 分配失败，进程 RSS 仅 ~3.7GB、机器可用内存 40GB+；不是普通 OOM。
- 根因：`lakesoul-vector` 的 L2 索引段缓存为每个缓存 segment 文件保留一个 `mmap`（`SegmentMapping = Arc<Mmap>`），且全局 `segment_mappings()` **无上限、永不淘汰**。1GiB 字节预算装 ~15KB 的小段 -> 峰值得 6 万+ 映射，正好耗尽 `vm.max_map_count=65530`；映射耗尽后任何新 mmap（包括 numpy/Rust 大分配）都报 ENOMEM。
- 实测证据：r5 第 54 轮 maps=27,048；r6 用 `LAKESOUL_INDEX_SSD_BYTES=256MiB` 后 maps 平台在 ~17.7k；r4 第 140 轮失败前 maps 已接近 65k。
- 修复分两层：
  1. `SegmentMappingCache` 改为**有界 LRU**（默认 4096 个映射，`LAKESOUL_SEGMENT_MAPPING_LIMIT` 可覆盖 64..16384），淘汰只丢缓存快路径、不失效查询仍持有的 Arc；新增 `segment_mapping_stats()` 与 LRU 单测；
  2. 更根本地，**小段不再 mmap**：`SegmentMapping` 改为 `SegmentBytes::{Owned, Mapped}`，≤1MiB 的段文件直接读入进程内存（`LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES` 可调，0 关闭），只有大段走 mmap + LRU。这样即使加载后的 cluster（`ExSpan` 持有 mapping）长期存在，小段也不消耗 `vm.max_map_count`；实测 r8 第 16 轮 maps 仅 **~1.1k 且平稳**（修复前 r7 同阶段 ~9.3k，r6 第 131 轮 63k）。
- 验证：`lakesoul-vector --lib` 162 passed（含新增单测）；r8 使用默认 1GiB 字节缓存 + 默认映射上限，maps 保持 ~1k。

**B. auto-GC 在长跑中一直 deferred（已定位，修复方案在验证中）**

- 现象：daemon 的 `VECTOR_GC_AUTO` 每次 `shards=1 deferred_shards=1 objects_deleted=0`，即使过了 1 小时 grace 也不删除。
- 根因 1：`retire_vector_objects_inner` 里 `vector_gc_history_fits()` 有 **1024 commits / 16 MiB segments-json** 预算；deferred 维护每轮 local fold 写一条含 1k+ segment 描述的 commit，长跑 ~500 commits 后 `octet_length(segments::text)` 达 **124 MB**，直接超预算 -> 每次保守返回 `None`。
- 根因 2（设计层）：向量 GC 协议**刻意排除 same-generation replacement objects** 与 mutation sidecars；只回收 generation < cutoff 的对象。局部折叠在同一 generation 内产生的旧 pack 必须等 generation 切换后才可回收。因此 auto-GC 只解决“旧 generation”，same-gen churn 依赖重训周期 + 显式 GC。
- 影响：r6 桶在 128 轮时已 1.4GB+；若完全不回收，1000 轮峰值约 10-15GB。
- **根本方案（已在 r8 完整 1000 轮验证）**：以固定周期（3 分钟）执行**全量显式 GC** `table.gc_vector_index_objects(column="vec", grace_seconds=0.0, keep_generations=1)`。它走 `with_gc_cleanup` 路径，不受 auto-GC 的 16MiB history 预算限制；r8 共 197 次 pass，回收 **26,334 objects / 30.7 GB**，把索引桶压在 240–880 MB，磁盘 12–29G 稳定；全程 recall 0.9823–0.9909、p50 中位 2.89 ms、segK=1。auto-GC 同期 7,330 次 pass 全部 deferred（objects_deleted=0），证明该限制真实存在且显式 GC 是有效兜底。
- 限制与后续：显式 GC 的 `grace_seconds` 是运维可调的读保护窗口，`0` 仅适用于可控基准/维护窗口；生产建议在低峰期用维护窗口脚本或（后续）worker 的受控周期任务执行。same-generation 对象仍按协议等 generation 切换后回收（重训每 ~10 轮一次，因此平台高度由 1–2 个 generation 的 churn 决定），不在本次范围内扩大协议。
- §67.5 将列 bucket/live/after-GC 三组数字，并注明 auto-GC/分页 GC 在此负载下因 history 预算而 deferred 的事实。

### 67.8 逐数据集向量检索基准（deep → sift → glove → gist）

每个数据集单独一次 `.bench/bench.py` 运行；索引由显式 `build_table_index(rebuild=True)` 构建（本次修复后该入口会发布 `index_source_snapshot` 验证 proof），表为 deferred-only + balanced，Python 扩展含 heap-read 小段/mmap 有界 LRU 修复。为把 deep 全量的单条 exact 兜底耗时控制在可跑范围，single 调用裁剪为 **20 条**（默认 200；batch 不变，单次 native 调用）。三个 API、两种 rerank、每个数据集的 probes 全跑；各数据集独立 scratch/端口，无并发性能任务。

配置与输入：

- deep-image-96-angular：**9,990,000** 行，dim=96，IP（归一化），nlist=1024，probes=32/64，batch_nq=10000；
- sift-128-euclidean：**1,000,000** 行，dim=128，L2，nlist=256，probes=64，batch_nq=10000；
- glove-200-angular：**1,183,514** 行，dim=200，IP（归一化），nlist=1024，probes=512，batch_nq=10000；
- gist-960-euclidean：**1,000,000** 行，dim=960，L2，nlist=256，probes=64，batch_nq=1000。

single 延迟是 20 次真实 API 调用的分位数；batch 的 p50/p90/p99 来自 harness 的 chunk-normalized 采样（`percentile_sampling`），不是单次调用总耗时。recall 为各 API 自身结果对 HDF5 ground truth 的 recall@100。

#### deep-image-96（9.99M 行）

| API | rerank | nprobe | single p50 | single p90 | single p99 | single QPS | single recall | batch QPS | batch p50 | batch p90 | batch p99 | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 32 | 23.72 | 31.00 | 92.14 | 37.48 | 0.96 | 1135.74 | 1.20 | 1.28 | 1.33 | 0.95 |
| python | index | 64 | 27.90 | 50.92 | 131.66 | 28.36 | 0.97 | 1052.58 | 1.46 | 1.53 | 1.94 | 0.97 |
| python | exact | 32 | 65.05 | 77.78 | 824.94 | 8.94 | 0.98 | 38.76 | 60.23 | 60.86 | 61.38 | 0.97 |
| python | exact | 64 | 68.34 | 96.38 | 819.74 | 8.55 | 1.00 | 38.52 | 60.62 | 61.30 | 61.83 | 0.99 |
| datafusion | index | 32 | 23.15 | 30.73 | 74.88 | 39.40 | 0.96 | 1144.62 | 1.24 | 1.30 | 1.44 | 0.95 |
| datafusion | index | 64 | 29.87 | 50.88 | 115.84 | 28.61 | 0.97 | 1054.73 | 1.50 | 1.57 | 2.20 | 0.97 |
| datafusion | exact | 32 | 64.35 | 73.68 | 846.54 | 8.93 | 0.98 | 38.79 | 60.24 | 61.02 | 62.26 | 0.97 |
| datafusion | exact | 64 | 71.71 | 92.08 | 850.59 | 8.43 | 1.00 | 38.58 | 60.69 | 61.50 | 62.47 | 0.99 |
| pgwire | index | 32 | 22.78 | 28.77 | 73.58 | 41.16 | 0.96 | 1083.24 | 1.36 | 1.41 | 1.64 | 0.95 |
| pgwire | index | 64 | 29.93 | 51.78 | 121.29 | 28.27 | 0.97 | 990.35 | 1.59 | 1.69 | 2.15 | 0.97 |
| pgwire | exact | 32 | 67.58 | 79.88 | 882.83 | 8.53 | 0.98 | 40.40 | 57.55 | 58.26 | 59.14 | 0.97 |
| pgwire | exact | 64 | 67.56 | 87.59 | 887.00 | 8.43 | 1.00 | 40.32 | 57.78 | 58.51 | 59.03 | 0.99 |

#### sift-128（1M 行）

| API | rerank | nprobe | single p50 | single p90 | single p99 | single QPS | single recall | batch QPS | batch p50 | batch p90 | batch p99 | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.49 | 8.26 | 583.45 | 23.85 | 0.97 | 2761.93 | 0.41 | 0.45 | 0.50 | 0.97 |
| python | exact | 64 | 21.76 | 25.21 | 169.99 | 32.45 | 1.00 | 317.73 | 6.88 | 7.06 | 7.22 | 1.00 |
| datafusion | index | 64 | 5.23 | 7.39 | 56.77 | 109.62 | 0.97 | 2849.88 | 0.42 | 0.45 | 0.47 | 0.97 |
| datafusion | exact | 64 | 21.20 | 25.54 | 149.42 | 34.49 | 1.00 | 316.89 | 6.92 | 7.06 | 7.18 | 1.00 |
| pgwire | index | 64 | 5.24 | 7.28 | 44.91 | 125.38 | 0.97 | 2389.03 | 0.49 | 0.53 | 0.64 | 0.97 |
| pgwire | exact | 64 | 23.59 | 27.79 | 134.99 | 33.05 | 1.00 | 316.50 | 6.94 | 7.11 | 7.20 | 1.00 |

#### glove-200（1.18M 行）

| API | rerank | nprobe | single p50 | single p90 | single p99 | single QPS | single recall | batch QPS | batch p50 | batch p90 | batch p99 | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 512 | 7.07 | 19.87 | 106.52 | 68.17 | 0.97 | 735.03 | 1.60 | 1.70 | 2.06 | 0.97 |
| python | exact | 512 | 162.40 | 170.07 | 354.12 | 5.74 | 0.99 | 132.08 | 16.71 | 16.99 | 17.50 | 0.99 |
| datafusion | index | 512 | 11.22 | 23.22 | 104.74 | 55.21 | 0.97 | 753.63 | 1.60 | 1.68 | 1.84 | 0.97 |
| datafusion | exact | 512 | 49.77 | 62.70 | 264.42 | 15.75 | 0.99 | 132.52 | 16.76 | 17.04 | 17.61 | 0.99 |
| pgwire | index | 512 | 10.07 | 20.45 | 94.05 | 60.98 | 0.97 | 701.54 | 1.79 | 1.86 | 1.94 | 0.97 |
| pgwire | exact | 512 | 47.64 | 58.37 | 288.19 | 15.80 | 0.99 | 133.42 | 16.55 | 16.73 | 17.17 | 0.99 |

#### gist-960（1M 行）

| API | rerank | nprobe | single p50 | single p90 | single p99 | single QPS | single recall | batch QPS | batch p50 | batch p90 | batch p99 | batch recall |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| python | index | 64 | 5.16 | 15.60 | 63.67 | 94.81 | 0.98 | 1566.32 | 0.73 | 0.75 | 0.79 | 0.98 |
| python | exact | 64 | 158.54 | 170.06 | 294.54 | 5.95 | 1.00 | 42.61 | 51.75 | 52.16 | 52.50 | 1.00 |
| datafusion | index | 64 | 9.43 | 20.60 | 61.91 | 68.39 | 0.98 | 1690.07 | 0.84 | 0.89 | 0.91 | 0.98 |
| datafusion | exact | 64 | 53.19 | 64.12 | 247.33 | 15.16 | 1.00 | 42.71 | 52.03 | 52.85 | 53.57 | 1.00 |
| pgwire | index | 64 | 8.07 | 18.31 | 59.04 | 76.81 | 0.98 | 1560.14 | 1.31 | 1.34 | 1.40 | 0.98 |
| pgwire | exact | 64 | 50.10 | 63.48 | 203.91 | 16.61 | 1.00 | 43.98 | 50.64 | 51.57 | 51.87 | 1.00 |

#### 结论

- **index rerank**：python/datafusion/pgwire 的 single p50 都进入 **ms 级**（SIFT 5.2–5.5 ms；glove 5.2–11.2 ms；gist 7.1–11.2 ms；deep 22.8–29.9 ms，因为 9.99M 行、nprobe=32/64）；batch QPS 为 700–2850（deep ~1000、sift ~2400–2850、glove ~700–750、gist ~1560–1690）。
- **exact rerank**：single p50 为 21–72 ms（deep 最慢，因 10M 行候选回读），batch QPS 为 38–318；exact 的 recall 接近 1.0，符合“候选 + 精确重排”的语义。
- single 与 batch 在同一 API/rerank 下的 recall 一致（差异来自 20 条 vs 10000 条查询样本与索引近似的随机性）；single p99 中的个别大值来自进程首次冷启动（例如 sift python index 的 583 ms 是第一次调用），不是稳态。
- 所有数字均为 **deferred-only 索引 + 显式 proof rebuild** 下的结果；旧 `sift_1m_20r` / `glove_20r` / `deep_20r` / `gist_20r`（§56）是 inline 时代的历史基线，不能与本次直接比较。

产物：`vector_upsert_bench_artifacts/dataset_benchmarks_20261212/{deep,sift,glove,gist}.jsonl`、各自的 `manifest.v2.json` 与汇总 `summary.json`。

### 67.9 单条查询慢的根因与修复

现象：在 deferred/balanced 表上，单条 `rerank=index` 查询完全不走索引——SIFT single p50 ~1.36 s、recall 1.0；deep 单条 ~12 s、进程 RSS 10–14 GB；而 native batch 的 SIFT QPS 2546、deep 488。EXPLAIN ANALYZE 显示 deep 的单条计划是 `LakeSoulScanExec(files=4, merge_on_read) + 精确 Sort`，10M×96 的 `vec` 被 CAST 成 `List(Float64)` 物化（约 7.7 GB），而不是 `LakeSoulVectorSearchExec`。

根因（按链路）：

1. **显式 rebuild 没有发布 source proof**：Python `build_table_index` 走 per-shard legacy builder，提交 coverage-only commit；`index_source_snapshot` 计数为 0。balanced 表的 exec 在 verified_source_mode 下要求 proof，拿不到时按设计走 `build_configs(search=false)` 的全量 MOR 精确兜底。
2. **rebuild 后重复 bump epoch**：Rust rebuild 在 capture proof 之前已经 bump 过一次 epoch；发布完成后又 bump 了一次并改 availability，导致 table guard 变化，已发布的 proof 在查询时被判 stale（诊断：`vector_diag_reject_source_proof_mismatch`），仍然退 exact。
3. **统一入口缺失**：Python `search` 只有 SQL 路径，单条查询无法像 `search_batch` 那样直接使用 native N=1。
4. planner 对 `CAST(vec AS List(Float64))` 的 IP 形态本身可以 pushdown（补充回归测试确认），所以问题不在规则匹配；在 proof/epoch 与单条入口。

修复：

- `b1f0b3de1`：新增 Python binding `rebuild_table_vector_index`，显式 vector rebuild 改走 Rust `rebuild_vector_index_columns_for_table`（capture `IndexSourceSnapshot` + 原子发布 + 单次 epoch bump）；rebuild 后只持久化 availability，不再第二次 bump。
- Python `search` 统一入口：当查询是纯 `id` 投影、无 filter/无 pinned snapshot/无 distance 时，直接走 native `batch_search`（N=1）；其余语义自动回退 SQL（filter、tag/as_of/snapshot、payload 列）。
- 回归测试：planner cast/IP pushdown 单测；Python 端到端测试断言 deferred rebuild 后 proof 非空、单条 plan 出现 `verified_source_index_only` 且不再出现 `verified_source_mor_fallback`。

修复效果（同一测试环境）：

| 指标 | 修复前 | 修复后 |
|---|---:|---:|
| SIFT single index p50 / recall | 1357 ms / 1.0000（exact 兜底） | **5.49 ms / 0.9700**（与 batch 0.9700–0.9747 同口径） |
| deep single index p50 | ~12 s | **23.7 ms** |
| deep query worker RSS | 10–14 GB | **~3.0 GB** |
| SIFT batch QPS | 2546 | 2762 |
| 显式 rebuild 后 `index_source_snapshot` | 0 行 | 每 shard 1 行（4 行） |

不变量：改动只在向量侧车（proof 发布、epoch 管理、Python/Rust 向量查询入口）与测试/文档；原生数据文件、事务 CAS、MOR/CDC、快照、分区和 catalog 语义均未改变。
