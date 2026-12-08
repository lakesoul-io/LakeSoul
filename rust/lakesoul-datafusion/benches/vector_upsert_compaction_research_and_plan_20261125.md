# LakeSoul 向量 Upsert 与 Compaction 性能调研和建议

> **实施结果（2026-11-25）**：N=1/2/4各3次真正独立bucket线程对照已完成，N4 median drain仅−12.5%，未达门槛，产品并发代码/CLI已撤回；streaming保持开启。后续条件研究候选不代表当前产品已实现。以[当前方案](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_compaction_improvement_plan.md>)和[bucket结果](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/bucket-concurrency/RESULT.md>)为准。用户随后要求保留流式，已复现并最小修复fresh空簇v0缺失；[流式修复证据](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/streaming-anchors/RESULT.md>)。


> **2026-11-25 测量审计更正**：旧证据中的 `drain=1s` 从 bench（含最终查询）退出后才开始采样，不证明最后写入→索引追平≤1s；部分 `recall=1.0` 实际来自 MOR 精确回退，不是 index-only ANN。旧 lag 只对 publication frontier 取少量样本，不是每次写入可见性分布。原始数据保留，但相关“验收达标”须重新测量；详见 [测量更正](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/measurement-corrections-20261125.md>) 与 [复算JSON](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/historical-measurement-audit.json>)。后续 N=1/2/4 并发实验先修测量，绝不引用旧1s/MOR召回作为性能门槛已过的证据。


日期：2026-11-25

范围：当前 `refine_upsert` 工作区中的向量索引/维护实现与已存实验。本文是实现前调研与后续方案，不代表本文列出的候选均已实现或有收益。硬边界：不改变 Native DATA/事务/MOR/CDC/schema/snapshot/time-travel、多引擎协议、权限、lease/WAL、原生 compaction/cleanup；不引入原生写侧反压；不改变向量对象/segment 格式；新并发/调度能力默认保持 1/关闭，必须经 A/B 后才考虑推广。

## 1. 调研结论

LakeSoul 的向量索引是 Native 表的派生索引，不是第二套权威数据。它的正确性建立在：Native 提交先完成；索引 builder 只基于一个 coherent current-head snapshot 构建；source proof 与当前分区 version/UUID 顺序/活跃文件相符；索引 commit 通过 catalog CAS 发布；查询通过 source coverage、mutation mask 和 uncovered-file exact scan 修补索引尚未覆盖的尾部。

因此，安全性能优化的优先级为：

1. 把向量索引维护从 Native 写请求路径进一步隔离，现有 defer + 独立 worker 是已经实测有效的主收益；不要改 Native commit。
2. 缩短“处理一个 current-head snapshot”的墙钟时间，优先验证对不同 bucket 的有限并发；不能把同一 snapshot 切成较早 S 发布，因为 proof 合同明确禁止。
3. 保持 immutable base + append-only delta，按有界、可观测、有读者 pin/CAS 的方式做 consolidation；先测真实 stale 清理量与 query read amplification，再调度，不用 `mutation_records` 冒充失效比例。
4. Compaction/维护一律由 vector worker 处理，不阻塞 DATA commit；预算、lag 与失败留在向量维护层。

## 2. 外部系统调研

| 系统 | 官方/一手材料支持的机制 | 可借鉴 | 不适用于 LakeSoul 的部分 |
|---|---|---|---|
| Milvus | 当前官方 upsert 文档说明 override 是新行写入加旧实体删除；merge/partial update 会强一致取旧实体、合并字段后写新版本并删除旧实体。Data Processing 文档说明 WAL 排序后生成 growing/sealed immutable segments，background flush/handoff；MEP 16 的目标是合并小段、在安全条件下清理 deleted rows。 | immutable segment、异步整理、段数/任务状态可观测；以小段和删除清理评估 compaction 收益。 | Milvus 的 WAL/TSO/分布式协调及删除日志不能移植到 Native 路径；LakeSoul 不改提交/WAL 或原生删除语义。 |
| FAISS | FAISS 官方 wiki/API 是索引库 API：`remove_ids` 对 IVF 通常遍历条目判断删除；`merge_into` 要求索引兼容并执行离线/显式合并。它不承担数据库事务、upsert 调度或自动 compaction。 | 维护和版本可见性由上层负责；合并要保证同 codebook/兼容 header。LakeSoul 已有 worker、mutation sidecar、proof 和 catalog CAS。 | 不能将同步 remove/add 当作 LakeSoul upsert，也不能忽略源版本/lease/pin 并直接删旧段。 |
| AnalyticDB PG Nova | Alibaba Cloud 当前官方文档将 Delta-Base 写架构描述为：新数据先落内存 Delta，后台合并主索引；backlog 达阈值时可自动 backpressure；提供 Delta stats/flush 运维接口。其查询参数和索引类型也可按工作负载调优。 | Delta/Base 解耦、真实占用水位、只读 stats、后台合并/显式运维入口。 | Nova 写侧 soft delay/hard blocking 会影响上游写入；此点与本项目“Native 写成功不依赖向量索引”硬约束冲突，不采用。Nova 内部实现细节未在公开文档完整披露，不对其内部 compaction 算法做推断。 |

一手来源：

- [Milvus Upsert Entities](https://milvus.io/docs/upsert-entities.md)
- [Milvus Data Processing](https://milvus.io/docs/data_processing.md)
- [Milvus MEP 16 – Compaction](https://wiki.lfaidata.foundation/download/temp/pdfexport-20220521-210522-1237-4323/MIL-MEP16--Compaction-210522-1237-4324.pdf)
- [FAISS Special operations on indexes](https://github.com/facebookresearch/faiss/wiki/Special-operations-on-indexes)
- [FAISS `ivflib::merge_into`](https://faiss.ai/cpp_api/namespace/namespacefaiss_1_1ivflib.html)
- [Alibaba Cloud Nova vector search engine](https://www.alibabacloud.com/help/en/analyticdb/analyticdb-for-postgresql/user-guide/create-nova-vector-index-beta)

注意：Milvus/MNova 机制属于其各自产品设计，不是 LakeSoul 的语义目标；Milvus 用户文档有版本差异。本文只把上述作为机制对照，不把它们的默认值直接套给 LakeSoul。Nova 文档描述 Delta-Base/backpressure 能力，但没有完整公开后台 merge 细节，因此不推断其内部 compaction 粒度。

## 3. 当前代码路径

### 3.1 Upsert/索引 catch-up

```text
Native 写入并提交 DATA（权威数据路径，不应改动）
  └─ 写入回调读取表的 vector properties
      ├─ legacy inline：请求线程内 claim + builder + index catalog publish
      └─ balanced/defer：只 enqueue vector maintenance action
          └─ worker reconcile → microbatch admission（如启用）→ claim/heartbeat
              └─ coherent current-head VectorBatchMetadata snapshot
                  └─ pin snapshot 的 exact index commit CID
                      └─ partition/bucket/column group 遍历
                          ├─ source proof = 本次 current head + 完整 bucket active files
                          ├─ proof 可复用时增量 builder（否则 full MOR rebuild）
                          ├─ segment 写入 protected staging
                          └─ source-proof + CAS 发布
```

相关入口与实现：

- 写回调读取向量准入属性：[write_exec.rs](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/datasource/file_format/write_exec.rs:2020>)。
- `InlineAdmission::{Always,DeferAll,LagBound}` 以及缺省仍走 inline：[vector_maintenance.rs](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_maintenance.rs:130>)。
- inline 路径 enqueue 后依 policy defer 或 claim：[vector_maintenance.rs](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_maintenance.rs:310>)。
- worker 配置默认 `claim_limit=1`、poll=5s，bounded consolidation/microbatch/watermark 均默认关闭：[vector_worker.rs](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_worker.rs:40>)。
- worker loop 一次 claim 后执行、通过 heartbeat 保 lease，并按 completion CAS 完成：[vector_worker.rs](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_worker.rs:433>)、[claim execution](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_worker.rs:899>)。
- 一个 source snapshot 对 claim 分区分桶，现有 `for table_config` 与 `for group` 顺序执行：[vector_maintenance.rs](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_maintenance.rs:481>)、[group loop](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_maintenance.rs:579>)。
- suffix eligible 时走 incremental builder；不满足当前 column/key coverage 时使用完整 MOR source rebuild：[vector_maintenance.rs](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_maintenance.rs:637>)、[fallback](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_maintenance.rs:701>)。
- `VectorShardIndexBuilder::build_incremental` 目前 `read_batches()` 形成完整 `Vec<IdAndVecBatch>` 后再插入/flush：[builder](</home/zhibin/LakeSoul/rust/lakesoul-io/src/vector/builder.rs:503>)。

### 3.2 查询与 compaction

```text
Index current commit
  ├─ IVF+RaBitQ base anchor / delta segments
  ├─ mutation sidecar（按 key/revision 隐藏旧副本）
  └─ CoveredFiles 比 active data file set
      ├─ 已覆盖部分：IVF 搜索 + mutation mask
      └─ 未覆盖文件：LakeSoulReader exact scan，精确打分后合并 top-k

Vector worker consolidation
  └─ 读取 shard page / current commit view
      └─ 按 cluster oldest eligible delta runs 选有界工作
          └─ exact CID pin + mutation chain bounded load
              └─ compact_encoded_run → protected staging
                  └─ CAS replace selected runs；pin 失效/冲突不删除数据
```

- 覆盖文件的比较与 pending tail 分流：[vector search `CoveredFiles`](</home/zhibin/LakeSoul/rust/lakesoul-io/src/vector/search.rs:143>)、[uncovered scan](</home/zhibin/LakeSoul/rust/lakesoul-io/src/vector/search.rs:1380>)。
- mutation 是 vector-only sidecar，按 key 记录最新删除/更新 revision；旧副本逻辑失效，不触碰 Native 文件：[mutation model](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/mutation.rs:1>)。
- 向量加载时按 mutation state 构建 invalid mask：[index assemble](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/ivf/mod.rs:2840>)。
- `ConsolidationWatermark` 目前测 max cluster segment count / file bytes / mutation chain records；records 只是失效/清理工作的代理：[watermark](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_consolidation.rs:74>)。
- consolidation 有 max shards/runs/segments/bytes/rows/keys/mutation-chain/time、cursor、exact pins 与 source/CAS fence：[budget](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_consolidation.rs:41>)、[run selection](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_consolidation.rs:910>)。

## 4. 历史报告数字（见文首测量审计更正，不能作为新验收基线）

### 已实测

- 历史 burst：inline 34 次 upsert 总耗时 11,191.7 ms、P50 323.5 ms；defer + worker 微批总耗时 369.8 ms、P50 7.15 ms（约 30.3×）。[FINAL-REPORT](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/FINAL-REPORT.md:14>)。
- 修订 P2 burst 3×3：inline P50/P95/P99 中位数 330/511/621 ms；defer+worker 为 7.36/9.97/118.44 ms；3/3 drain=1s、first shard 151–386ms、segments=1024、recall=1.0。但这不是 200-round inline 稳态比较。[复验](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/p2-revised-slo-validation.md:1>)。
- 稳态 200×2000 行：worker 每个配置仅有两次大批发布；更紧 microbatch 门控未显著降低 lag，P95 仍 2.088–2.214 s。[稳态测量](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/m7-sustained-freshness.md:1>)。
- `nlist=256`、4 buckets 时 1,024 是每 cluster 一个 base segment 的布局下限；defer + bounded consolidation 可达到此下限。[段数测试](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/m4-delta-segments.md:1>)。
- 水位 consolidation 债务 fixture 从 4 pass 减到 2 pass；真实浅债务稳态无稳定收益，默认关闭；P3 曾报告 1,272 段的一次离群，随后 6 次复现试验均未重现。[P3 A/B](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/p3-watermark-consolidation.md:1>)、[离群调查](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/p3-outlier-analysis.md:1>)。

### 事实 vs 推断

- **事实**：不同 bucket 的主循环串行；worker catch-up 按 captured current-head snapshot；proof publication 必须 current head；incremental builder 会保留整批输入 batches；查询会 exact-scan uncovered files；consolidation 受 bounds/pins/CAS 保护。
- **事实**：m141 提高 `RAYON_NUM_THREADS` 后单桶 worker 在 writer 并发下更慢；该试验没有启动独立 bucket tasks。
- **推断，需实验**：对独立 bucket build futures 做 N=2/4 semaphore 限并发，有机会缩短 catch-up wall time；也可能因 GEMM/存储/内存争抢而降低吞吐。当前证据不能提前宣称有益或不可行。
- **推断，需实验**：流式增量读取可能减少 `Vec<IdAndVecBatch>` 的峰值内存/复制；效果取决于 Reader batch 形成、RaBitQ insert 与 flush 的成本，且代码复杂度/错误回滚成本高于 bucket concurrency。
- **当前不支持的 claim**：`mutation_records / vectors` 不是真实失效比例；查询 segment count 不直接等于每个热查询读取的物理文件数；没有数据前不能把其作为 compaction 自动触发的质量目标。

## 5. 关键正确性合同：不能选较早 S 发布

[source proof recorder](</home/zhibin/LakeSoul/rust/lakesoul-metadata/src/index_source.rs:654>) 查询当前 `partition_info` version/snapshot，并拒绝 proof version 或 UUID order 不匹配；[claim fence](</home/zhibin/LakeSoul/rust/lakesoul-metadata/src/index_catalog.rs:760>) 还要求 `claim.source_version <= proof.source_partition_version`。故选旧 S 即使能从历史 API 读取，也不能成功发布。原 bounded-S 代码尝试与假设已回滚，详见 [负结果报告](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/p2-bounded-catchup-neg.md:1>)。

同时，bucket-level parallel 只是在**同一个 captured head snapshot**内将相互独立的 bucket build 同时执行；它不改变 proof 内容、version、UUID、file coverage 或 publication fence。若 Native head 在 build 中前进，当前行为仍可能发生冲突并全量重试。

## 6. 推荐优化方案

### 6.1 Upsert 首要方案：有限 bucket 并发，默认 N=1

为 balanced/vector worker 增加 `build_parallelism: 1..=4` 和 CLI `--build-parallelism`，缺省 N=1；只有 bounded verified worker 显式 N>1 时启用。每个 `(column,bucket)` job：

1. 共享同一个 `VectorBatchMetadata` 与已验证的 table properties/schema identity；
2. 读取 captured `index_views` 中本 bucket 的 commit，沿用现有 source-proof eligibility、exact pin 与 fallback 逻辑；
3. 使用独立 staging prefix 和同一 table/partition head source proof；
4. 仅对不同 canonical shard prefix 并发 build/publish；每 bucket 的内部 segment/object uploads 仍遵循现有 semaphore/预算；
5. 收齐所有 job 的结果后再完成 claim；不能在某 future 错误后 drop 尚未观察 publication outcome 的其他 futures。任何 conflict/failure 保留 current queue retry；已成功发布的 bucket 下次基于 proof exact-noop。

预计优点：并行化当前串行的多 bucket 服务时间，可避免将 Rayon 全局线程池加大带来的 sibling contention。风险：bucket build 都会消耗 CPU/RSS/ObjectStore connections；并发太高反而影响写线程/查询；source 在中途前进将导致若干桶完成后其余桶 proof conflict，产生重复工作。必须限制在 1..=4，并测 N=1/2/4。

### 6.2 Upsert 次要方案：流式增量 builder，单独做试验

当前 `build_incremental` 将 suffix 物化成 `Vec<IdAndVecBatch>`。可以考虑 Reader Stream → 对每个 batch `insert_batch`，结束后统一 `flush_with_mutations`。必须逐项保持：

- repeated key last-wins across prior pending and new batches;
- NULL vector row 仍写 mutation mask 隐藏旧向量；
- suffix 缺 vector/PK column 时走完整 MOR rebuild；
- source_files/metadata_snapshot 的 proof coverage 与原 batch 路径相同；
- staging artifacts、lease expiry、错误时 publication 的安全语义不变。

先测 peak RSS、copy/alloc、CPU 与 wall time；若无稳定收益即删掉，不能与 bucket parallel 同一轮混测。

### 6.3 Compaction：基于真实收益数据校准，不扩大默认自动范围

现有做法安全骨架应保持：immutable segments、bounded run/bytes/rows/time、oldest-first、exact-CID read pin、protected staging、catalog CAS；mutation apply 后替换选中 delta，不删除旧对象、不改 Native cleanup。

下一步先增加**只读/可观测**：

- 每次 compaction：segments/bytes/vector rows 前后、`physical_before/live_after` 计算的真实 stale ratio、mutation entries/chain object bytes、耗时、budget defer 原因；
- 查询冷 miss 与加载阶段：mutation chain、eager/lazy segment bytes 与耗时；查询热路径：nprobe、候选数、uncovered exact-tail 文件/行数与耗时；
- `mutation_records` 只作为“sidecar chain 长度”，不可称为 stale ratio；tail rows/files 是 freshness cost，不能直接叫 index segment read amplification。

达到下列情况之一后才触发阈值校准：cluster delta segments 超过阈值；bytes 超 budget 的可回收比例足够；真实 stale ratio 高；冷 cache load 或 exact-tail cost 高。采用上下不同的进入/退出阈值（hysteresis），防止反复启动；worker 保留单 claim bounds。自动水位现默认关闭；真实数据验证无稳定读收益时不推广。

### 6.4 只读运维指标

已有 `--stats --stats-shard-limit` 在有限 shard 内返回当前 segments/encoded bytes/max cluster segments。可扩充的是只读统计字段和分页，但不得把统计查询塞进默认 Native write path 或每次 worker tick；limit≤4096，table prefix 限域，不打开 segment object 本体。

## 7. 实施与验收顺序

| 阶段 | 事项 | 验收 |
|---|---|---|
| 0 | 更正旧文档事实与 proof 负结果；记录 worktree dirty baseline | source proof 与 §2/§8/§10 结论一致；不覆盖用户既有更改 |
| 1 | bucket build concurrency prototype，默认 N=1 | 3 次隔离稳态 N=1/2/4；同时测首次/末次 shard visible、catch-up wall+CPU、RSS、upsert P50/P95/P99、query P50/P95、recall、segments/drain。研究成功信号：N=2/4 稳定降低 catch-up 和 lag（目标 ≥30%），且 upsert/query不劣、recall=1、最终 segments≤1024、drain≤1s。否则撤回并归档。 |
| 2 | 流式 incremental builder（独立变量） | 单独内存/CPU A/B；last-wins/null/partial MOR/schema mismatch/rebuild/proof 一组正确性测试；无收益回滚。 |
| 3 | compaction 真实 stale/read cost 观测 | observer 只读、低开销、默认关闭；校准前后查询与 merge 成本；没证据时维持当前 default-off watermark。 |
| 4 | 全面回归和不变性检查 | vector_maintenance、vector_bounded_consolidation、index_source、vector_action_completion、CLI tests、原生 metadata/io gate；fmt/check；dirty baseline 比对；不提交 commit。 |

性能实验先对照数据库 tmpfs/RAM 限额（1GiB tmpfs/2GiB RAM），每次最多运行一个 isolated DB，记录 Vortex、profile、jemalloc/cgroup、cache、writer settings；结束后 drop 本轮数据库。不要拿 m141 的 RAYON=8 数字当 bucket concurrency 的替代 A/B。

## 8. 当前执行入口

已归档机制调研：[Milvus/FAISS/Nova survey](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_compaction_survey.md>)；实施与 P1–P4 进度：[improvement plan](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_compaction_improvement_plan.md>)。本方案的首要代码实验仅为 vector worker bucket-level concurrency，默认 N=1；source proof 和 Native 语义不动。
