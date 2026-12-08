# 向量 upsert：当前运行验证（2026-11-19）

最新结果：R3 在数据暂停写入时完成一次固定码本的向量编码合并后，33 轮 upsert 历史表的稳态 QPS 达到相同最新数据干净表的 93.6%，P95 高约 5.3%，码本和数据源证明不变。这个静态窗口结果不代表持续并发写入、有界 tail 保留和长期自动维护已经完成。下面分别保留 R2、R3 缓存优化、R3 编码合并的独立证据，不能混用。

## 范围与可复现性

- 只修改向量查询、派生索引及向量专属配置/元数据。原生事务、数据提交、MOR、CDC、schema/time travel、数据 compaction/清理和权限实现保持不变。
- 基础提交 `71e49c4a0b7e6adc89d126b621e54fba16a0605a`；冻结二进制 SHA256 `a5b5bb619bd0f4c1352737d75736f787519935c5090b8c86ecc21cceb3efc9ef`。
- 源码覆盖层与逐文件哈希保存在 [R2 源码清单](</home/zhibin/LakeSoul/.git/vector-maintenance/pilot-run-20261119-9a4890fa/artifacts/vector-source-r2.json>) 和 [源码归档](</home/zhibin/LakeSoul/.git/vector-maintenance/pilot-run-20261119-9a4890fa/artifacts/vector-source-r2.tar.gz>)。
- 使用两个全新专用测试库，未触碰原 benchmark DB。私有 JVM 包由当前 Java/Scala/protobuf 源码构建，并嵌入新 profiling FFI 库；未覆盖仓库原生源码或旧 release 资源。
- 运行现有 NewCompactionTask，向专用夹具发送原有通知格式；私有启动配置将 L0 文件阈值设为 2，匹配两批初始输入。真实 CompactionCommit 已逐 UUID 校验，精确 listener scope 停止后才测量。前两次未完成合并的启动尝试不计入结果。

## 测试口径

- Vortex-only，100,000 行、128 维、4 buckets；33 轮纯数据 upsert，每轮覆盖 256 个已有 PK，最终逻辑行数不变。
- nlist=64、nprobe=64、7 bits、top-k=10、seed=42；两组使用完全相同的参数和 32 个查询向量，不通过调 nprobe 隐藏召回差异。
- 显式索引 catch-up 每四轮执行一次；每轮在 catch-up 前测 pending-tail。这里是串行写入/查询窗口，不是同时运行的 writer/query 压测，也不是自动 daemon 的完成证据。
- 对照表一次写入最终第 33 轮的最新向量，再 compact 并建索引；最终两表全量可见向量指纹相同。历史表初始已 compact，后续数据文件保持其真实 upsert 历史；不能称为 post-N 原始数据已全部 compact。
- 每个独立查询进程测 1 次首查和 1000 次稳态调用；每种状态三对进程，交错顺序。SQL 计时包括规划、物理规划与收集；oracle、指标遍历和全量可见性验证在计时之外。
- CPU affinity 0–7、4 个工作线程、RAYON=4、MemoryMax=12GiB、swap=0；不声称 CPUQuota 被强制。jemalloc background thread 开启，dirty/muzzy decay 都为 5000ms。每进程新 cache path、128MiB data cache、512MiB vector memory budget。
- 数据和索引元数据在查询前后均被围栏校验；首查是“新进程首个向量查询”，OS page cache 未清理。

## 100k / 33 轮结果

每行聚合三次独立进程的 3000 次稳态查询。QPS 用总查询数除以总 SQL 计时；P95 来自合并后的原始延迟样本。

| 状态 | QPS | P95 ms | recall@10 | 路径 | 历史/对照 QPS |
|---|---:|---:|---:|---|---:|
| 最后一轮待追平：历史表 | 229.9 | 4.550 | 94.69% | 3000/3000 Tail | 59.94% |
| 同数据干净表 | 383.5 | 2.781 | 93.75% | 3000/3000 index-only | — |
| 最后一轮已追平：历史表 | 273.6 | 3.959 | 94.69% | 3000/3000 index-only | 73.00% |
| 同数据干净表 | 374.8 | 2.925 | 93.75% | 3000/3000 index-only | — |

- 所有 33 个 pending 窗口的最新全量向量验证均通过。最终逻辑指纹一致；没有重复或无效结果 key。
- 上述所有查询的完整 MOR 回退均为 0；未分类路径也为 0。因此差距并非因隐藏地退回全表读取。
- 新进程首查：历史表待追平约 166–174ms，已追平约 122ms；干净表约 42ms。它不是清空 OS cache 后的物理冷读结果。
- 稳态进程 FD 峰值均为 17。历史表 RSS 峰值约 238MiB（pending）/223MiB（caught-up），对照约 213MiB/211MiB；采样 cgroup 峰值另见原始记录，不能当成内核完整峰值。
- 纯数据写阶段中位约 7.07ms、最大约 13.09ms；显式 catch-up 约 87–146ms。这些不是整个 execute_upsert API 的端到端时延。
- 当前历史索引有 2300 个 segment、108448 条物理向量、20,429,708 segment bytes；对照为 256 个、100000 条、16,340,896 bytes。此计数是当前索引 view，未将保留代和 staging 当成当前数据。测试禁用 GC 以保留证据，不能据此宣称长期磁盘增长有界。

完整原始数据与每轮路径、资源、写入/catch-up 样本在 [100k 对照 JSON](</home/zhibin/LakeSoul/.git/vector-maintenance/pilot-run-20261119-9a4890fa/main100k-comparison.json>)；每个动作和原始 JSONL 均在其同目录中保留。

## R3 热缓存校验优化复测

使用相同的第 33 轮数据、相同索引 CID 和相同测试参数；没有额外写入或合并索引。R3 二进制 SHA256 为 `8d17f17901826b1d208664d965308fea67b88070e52984b6e913997a4fa316f3`。

| 状态 | QPS（3000 次） | P95 ms | recall@10 | 历史/对照 QPS |
|---|---:|---:|---:|---:|
| R3 已追平历史表 | 294.7 | 3.535 | 94.69% | 75.57% |
| R3 同数据干净表 | 390.0 | 2.721 | 93.75% | — |

热查询仍逐次检查主库 head、native source 版本、epoch、码本、表 guard 与有效读租约。不可变文件证明只在冷加载完整验证；缓存键增加完整计划定义、UUID、文件组等绑定，防止跨 schema/属性/分区定义复用。82 次相关测试执行全部通过。

历史表绝对 QPS 比 R2 约高 7.7%，但对照组也有变动；归一化后的比例仅由约 73.0% 提升至 75.6%。因此这不是目标达成证据，剩余碎片和索引访问成本仍需处理。R3 pending-tail、并发写入与自动 consolidation 尚未复测。原始数据见 [R3 对照 JSON](</home/zhibin/LakeSoul/.git/vector-maintenance/pilot-run-20261119-9a4890fa/main100k-r3-cache-comparison.json>)。

## R3 固定码本编码合并复测

在相同的第 33 轮数据上，运行一次现有向量 worker：claimed=1、completed=1、failed=0，4 个 shard 完成全代编码合并。没有原始数据写入，也没有运行新的原始数据 compaction。每个 shard 的 header SHA256 和完整 source proof SHA256 前后完全相同，证明不是通过重新训练码本或换数据获得结果。

索引段数由 2300 降为 256。worker 进程、队列处理、读取、编码整理和发布合计约 0.643s；这是静止数据上的一次批处理耗时，不是持续写入下的尾延迟界限。旧证据和旧代索引对象继续保留。

| 状态 | QPS（3000 次） | P95 ms | recall@10 | 历史/对照 QPS |
|---|---:|---:|---:|---:|
| R3 编码合并后历史表 | 361.7 | 2.921 | 94.69% | 93.63% |
| R3 同数据干净表 | 386.4 | 2.774 | 93.75% | — |

相对 R3 合并前历史表，QPS 提高约 22.7%。所有 6000 次稳态查询均为 index-only，无 MOR 回退、无重复/无效 key，完整可见向量仍匹配相同逻辑指纹。新进程首查约 59ms，对照约 43ms（未清 OS cache）。FD 峰值均为 17，RSS 峰值约 214MiB 对 210MiB。

这里使用的是现有全代合并和严格 source/CAS 发布，尚未启用同代 segment 删除或并发 tail 保留。原始记录见 [编码合并对照 JSON](</home/zhibin/LakeSoul/.git/vector-maintenance/pilot-run-20261119-9a4890fa/main100k-r3-conso-comparison.json>) 和 [发布前后证明](</home/zhibin/LakeSoul/.git/vector-maintenance/pilot-run-20261119-9a4890fa/main100k-vector-consolidation-observation.json>)。

## 小规模流程验证

4096 行、32 维、两轮 upsert，每组仅 12 次稳态调用：Tail 约 499 QPS，对照约 529 QPS，约为 94.25%；同快照关闭 Tail 后为约 126 QPS。Tail 与 ANN 对照召回同为 82.5%，完整 MOR 为 100%。样本过短、召回也不同，不能把约 3.95 倍的 Tail/MOR 差异当成等质量的大规模加速比或 SLO 达标证据。详见 [小规模对照 JSON](</home/zhibin/LakeSoul/.git/vector-maintenance/pilot-run-20261119-9a4890fa/smoke-comparison.json>)。

## 发现与后续

1. 真实跨引擎测试发现未知嵌套向量策略对象会经 JVM 属性映射变成字符串。只在向量模块增加显式扁平 `vector_maintenance_mode=balanced`；未改原生序列化器。旧 typed object 仍支持，未知值/字符串化对象保持 legacy 默认。
2. 原有热缓存重复逐文件验证不可变证明，成本随历史文件数增长。R3 已验证完整定义/UUID/文件组绑定的缓存键，冷加载完整验证不变；其小幅收益单独列出，不替换 R2 数据。
3. 有界同代编码合并仍未启用。先补空 v0 anchor 后多次非对齐追加的 reader 修复、每个精确 pinned CID 的 vector GC 保护，再处理旧 generation-only lease 的 resolve→lease 空隙和专用向量替换发布。
4. 仍需独立自动维护与并发 writer/query、长时间资源/文件增长、SDK 和进一步召回验证。当前目标保持进行中。
