# 向量 upsert 吞吐与 compaction 改进报告

日期：2026-11-23
分支：`refine_upsert`，已快进到上游 `main`（`6d7bd145`）。
保留版本＝当前工作区（39 个已跟踪文件修改 + 72 个新增文件），由下列逐项验收通过的改动组成；未通过试验的候选源码均已恢复，不在此版本中。

## 一、结论摘要

| 关注点 | 基线 → 保留版 | 口径 |
|---|---|---|
| **upsert 写入吞吐** | 完整 `execute_upsert` 总耗时中位 **−24.7%**，等效写入吞吐 **+32.8%**（本地 3 对） | 33 轮 × 1000 PK 覆盖写，同输入、同 harness、同机同 cgroup |
| **upsert 后查询 QPS** | index 模式 **4.24 → 19.38 QPS**（×4.57）；exact 模式 **4.20 → 17.99 QPS**（×4.28） | 第 33 轮稳态，每模式 200 次调用 |
| **compaction 服务时间** | 固定同等工作量 **−17.7% / −21.2%**（两对反序） | 8,192×768、28×512 变更、14,336 行输入、6,911 存活 |
| **compaction 输出** | 编码输入 10,725,284 B、输出 4,995,722 B、7 个分段，两臂**逐字节一致** | 收益只来自服务耗时，不靠牺牲压缩率或重建更多 |
| **可选聚合压缩** | CIDs **2 → 1**、墙钟 **1.182 → 0.160 s**、排空 **6.302 → 4.230 s** | 默认关闭，显式开启 |

这些数字来自单机受控 A/B 与固定切点，不是生产 SLO。

## 二、upsert 写入吞吐

优化目标是"反复覆盖同一个 PK 的向量 upsert"：写入要提交 Native DATA、更新向量索引、并让后续查询立刻看到新值。三版对比：A＝上游原始实现，B＝六个核心写路径文件优化，C＝B＋query 侧复用已解析的索引视图/reader 上下文（即保留版本）。

每对用 100,000 个逻辑 PK、128 维、4 buckets、`nlist=256`、bits=7、`nprobe=16`、top-k=10；33 轮、每轮覆盖 1,000 个现有键；完整 `table.execute_upsert(batch)` 在计时区内，数据生成、oracle、校验都在计时外；同对输入一致、顺序交错、独立进程/表/缓存根。

| 对比 | 实际计时口径 | 配对数 | 每对总耗时降幅 | 等效吞吐 |
|---|---|---:|---:|---:|
| 本地 A → B | 完整 `execute_upsert` | 3 | 中位 **10.974%**（10.699–11.598%） | **×1.123（+12.3%）** |
| 本地 A → C | 完整 `execute_upsert` | 3 | 中位 **24.705%**（21.326–32.133%） | **×1.328（+32.8%）** |
| 百万行 A → C（趋势检查） | 完整 `execute_upsert` | 1（不作三对结论） | **19.215%** | ×1.238（+23.8%） |
| 对象存储 A → C | writer+metadata `Tdata` + 一次索引刷新 | 3 | 中位 **89.796%**（89.620–89.908%） | ×9.80 |
| 对象存储 A → C | 上述流程中的 `Tindex` | 3 | 中位 **90.127%**（89.943–90.239%） | ×10.13 |

说明：

1. 对象存储（S3 协议）的降幅主要来自远端索引刷新阶段，属于该存储条件下的结果，不能当作本地或生产集群的普遍倍率。
2. 百万行只跑了 1 对，只作规模趋势，不作为结论区间。
3. 写入吞吐是由"同一工作量总耗时下降"换算的等效值，不是单独测的极限写入 QPS；本轮所有对照都刻意保持相同输入与速率，避免用放慢写入换取好看数字。

## 三、upsert 后的查询 QPS

原问题不只是写入慢：每轮 upsert 之后，查询会在候选校验路径里按 bucket/查询新建 IO session 与 store，缓存命名空间随 store 分配身份变化，同样的索引/PK locator 被重复写入不同 namespace，磁盘缓存条目各自持有文件句柄，最终既降低命中率又耗尽 FD。保留版本让候选验证复用原 `TaskContext`/runtime/store，保持原命名空间。

| 第 33 轮稳态 | A | C（保留版） | 倍率 |
|---|---:|---:|---:|
| index 模式 QPS | 4.241 | **19.375** | 4.32 / 4.57 / 4.64（三对） |
| exact 模式 QPS | 4.199 | **17.987** | 4.26 / 4.30 / 4.25（三对） |
| index 模式 P95 / P99 | 241.6 / 276.6 ms | **56.0 / 59.6 ms** | — |
| exact 模式 P95 / P99 | 246.1 / 264.2 ms | **60.0 / 61.6 ms** | — |
| 采样 FD 峰值 | 57,462 / 57,577 / 57,453 | **606 / 614 / 596** | — |
| 对象存储 index / exact QPS（每模式 32 次调用） | 0.897 / 0.885 | **18.401 / 16.792** | 20.79 / 20.00 / 20.50；18.80 / 18.14 / 18.99 |

recall 配对差值在三对中均为 0，最新表校验全部通过；但绝对 recall 随种子为 0.43/0.409/0.3915，不能把"差值为 0"当作高召回证据。首查延迟未改善（部分模式变慢），收益在稳态查询。

## 四、compaction / consolidation 改进

### 4.1 编码重建（默认开启）

增量压缩只重编码仍存活的簇：提取目标 FastScan lane，复用两块 scratch，借用存活簇的扩展码，由原 packer 写码、原写入器处理 padding 与 SEG2 序列化；CRC、mutation 过滤、重复键、预算、发布路径两侧完全相同。

| 固定同等工作量 | 基线 | 保留版 | 变化 |
|---|---:|---:|---:|
| 第一对压缩服务耗时 | 67.72 ms | **55.74 ms** | **−17.7%** |
| 反序对压缩服务耗时 | 67.95 ms | **53.57 ms** | **−21.2%** |
| 编码输入 / 输出字节 | 10,725,284 / 4,995,722 B | 同 | 一致 |
| 最终分段 | 7 段、SHA-256 相同 | 同 | 一致 |
| 排空驱动耗时 | ~303–306 ms | 同 | 一致（含启动/轮询） |

在线持续写场景下（64D、48×1,170 真实变更、47 次写/查重叠、~1,193.5 rows/s）：

| | 第一对 | 反序对 |
|---|---:|---:|
| 压缩服务 | 846.97 → 805.16 ms | 849.88 → 799.32 ms |
| Native 写入服务 | 418.05 → 412.75 ms | 422.91 → 429.25 ms |
| 追赶服务 | 1.566 → 1.529 s | 1.547 → 1.520 s |
| 新向量发布次数 | 60 → 59 | 61 → 60 |

### 4.2 可选聚合压缩（默认关闭）

同一批四簇各 2 个 delta 的合并，按共享行/字节/输入/输出上限做更宽选择：

| 指标 | 基线 | 开启聚合 |
|---|---:|---:|
| 合并 CIDs | 2 | **1** |
| 完成墙钟 | 1.182 s | **0.160 s** |
| 平均排空（8×16,384 变更） | 6.302 s | **4.230 s** |
| 编码输入 / 输出 | 3,446,184 / 3,443,092 B | 完全一致 |

代价是驻留索引字节略增（+2.49 MB，23 vs 20 次合并），因此保持按表显式开启。

### 4.3 与压缩相关的其他保留改动

- lane repack：64D 读+装配 38.710 → 34.494 ms；768D 的 stage 21.836 → 13.542 ms（同输出字节）。
- 编码重建后首查 eager 读取量 16,843,377 → 11,113,815 B，热查询 0 字节。

## 五、边界与未采纳项

- 以上为单机固定切点/受控 pilot（自有 PG + 自有对象存储根）结果；跨表规模、远端网络延迟、多租户并发未验证。
- **未提升**：首查延迟（部分场景变慢）、部分覆盖 P95 与排空在个别对比中变差，故微批与聚合压缩保持默认关闭。
- **已撤回、不在保留版本**：staging 进度读取复用（Vortex 反序收益 3.67% < 5% 门槛）、固定 CID 证明预取（仅接口级见证）、估算器批量证明读取（覆盖/排空退化）、Vortex 专属谓词（违反格式无关约束）、调度/融合发布类候选。
- 证据限制：upsert A/B 的原始 `runs/` 逐运行目录已按"清理缓存"要求删除，保留的是汇总报告、冻结二进制收据（`baseline-final-binary.json`、`candidate-reader-reuse-binary.json` 等）与 harness；如需逐运行 analysis.json，需要按同一脚本重跑三对。

## 六、证据位置

- upsert A/B 汇总与协议：[vector_upsert_findings.md](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_findings.md>)
- 压缩服务时间：[vector_upsert_encoded_reconstruction_20261122.md](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_encoded_reconstruction_20261122.md>)
- lane repack：[vector_upsert_lane_repack_20261122.md](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_lane_repack_20261122.md>)
- 微批/聚合/轮询：[vector_upsert_microbatch_20261121.md](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_microbatch_20261121.md>)、[vector_upsert_bounded_suffix_20261121.md](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bounded_suffix_20261121.md>)
- 冻结二进制与 harness 收据：`.git/upsert-perf/{baseline-final-binary,candidate-reader-reuse-binary,*.json}`
- 逐轮字节级收据与结论：`.git/vector-maintenance/STATE.md` 及各 `round*/assessment.md`、`verification.sha256`
