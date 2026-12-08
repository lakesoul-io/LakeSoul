# 向量引擎的 upsert 与 compaction：Milvus / FAISS / Nova(ADB-PG) 调研

> **2026-11-25 一手资料复核更正**：FAISS支持的IndexIVF具有`update_vectors`，不能写成“只可删旧再插新”；Flat类删除会收缩存储并使顺序ID移位，不是普遍留下洞。LakeSoul向量侧已有mutation sidecar，不是只有source_files无需墓碑。旧drain/lag/recall性能解释也有采样与MOR回退偏差，以[当前方案](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_compaction_improvement_plan.md>)和[测量更正](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/measurement-corrections-20261125.md>)为准。


日期：2026-11-24
范围：机制与代价对比，不比较绝对性能（无同一夹具数据）。
可信度标注：**[一手]** 官方文档/论文/设计文档；**[二手]** 第三方分析或社区文章（默认值以官方源码为准，本文不当成官方承诺）；
**[推断]** 由架构与已知语义推导，未从一手材料确认。

---

## 0. 阅读结论（TL;DR）

三者处在不同层次，取舍都是"写放大 vs 读放大"：

- **Milvus**：追加式写入（growing → sealed segment）+ **墓碑删除** + 后台 **段合并/删除清理**。更新 = 新版本追加 + 旧版本标记删除，压缩前旧数据仍参与扫描。
- **FAISS**：**索引库，不是数据库**。提供`add/add_with_ids/remove_ids`，支持的IVF类型还有`update_vectors`并需适当DirectMap；没有数据库级事务upsert或常驻自动compaction服务，合并（`ivflib::merge_into`）与调度由调用方负责。
- **Nova（ADB-PG 自研）**：**内存 Delta 文件 + 异步合并进 Base 索引**，写入与主索引构建解耦；**按 Delta 填充率做写侧反压**（软限 10%、硬限 30%），并提供 `nova_flush_index()` / `nova_delta_stats()` 运维接口。是三者里唯一把"解耦 + 水位可观测 + 反压"做成完整体系的。

对 LakeSoul 的启示（详见 §5）：我们已经具备"Delta 段 + Base + 发布围栏"的同类骨架，缺的是 **Nova 式的"真实水位信号"**（段数/字节/Delta 填充率）来驱动 consolidation，以及一个**可观测的 delta 水位视图**；而 Nova 的写侧反压与我们的硬约束冲突（不允许给原生 DATA 写加背压），只能做向量侧排队/延迟 claim。

---

## 1. Milvus

### 1.1 upsert 语义 **[一手]**

官方文档给出两种模式：

- **override 模式**：对已存在的主键，`upsert` = 插入请求携带的新数据 + 删除同主键的旧实体（先删后插的语义合并）。
- **merge 模式**：先查询旧实体、把请求字段合并进去，再写入并删除旧实体。
- autoID 集合的 partial update 例外：只更新已存在实体，不插入新实体。

来源：[Upsert Entities](https://milvus.io/docs/upsert-entities.md)。

### 1.2 写入与删除路径 **[一手]**

- 写入先进入 **growing segment**（可写段，Streaming Node 负责，WAL + 内存统计），随后 flush 为 **sealed segment**（不可变），在 sealed 段上建索引。
- 删除不是立即物理删除，而是记录删除（delete log/墓碑，带时间戳），查询按一致性级别与时间戳过滤；物理清理留给 compaction。

来源：[Data Processing](https://milvus.io/docs/data_processing.md)、[Data Processing v3.0](https://milvus.io/docs/v3.0.x/data_processing.md)。

### 1.3 compaction 设计 **[一手设计文档]**

MEP-16 定义 compaction 的两个目标：

1. **合并小段**，提升查询效率（小段来源：DataCoord 在段打开过久时自动 flush、用户手动 flush、以及高写入下频繁封段）；
2. **清理已删除行**，回收磁盘空间（删除行在不再被任何快照/查询需要后移除）。

并提供 SDK 触发 compaction 的接口（手动触发 + 后台策略）。来源：[MEP 16 – Compaction](https://wiki.lfaidata.foundation/download/temp/pdfexport-20220521-210522-1237-4323/MIL-MEP16--Compaction-210522-1237-4324.pdf)。

### 1.4 触发信号（默认值） **[二手，需以官方 paramtable 为准]**

第三方对 Milvus 3.0 源码/默认参数的解读：

- `dataCoord.segment.sealProportion = 0.12`（段行数达到上限的约 10.8%–12% 即可能封口，带 ±10% jitter 避免同时封口）；
- `dataCoord.segment.maxLife = 86400s`（段寿命 24 小时强制封口）；
- seal worker 默认每分钟扫描一次（容量/时间/blocking-L0 三类策略）；
- 删除比例达到阈值（常见说法约 20%）是触发删除清理压缩的条件之一。

来源：[Milvus 3.0 段数与封口默认值](https://cloud.tencent.cn/developer/article/2766196)（二手）、[CS-Notes 大模型应用笔记](https://raw.githubusercontent.com/CyC2018/CS-Notes/master/notes/%E5%A4%A7%E6%A8%A1%E5%9E%8B%E5%BA%94%E7%94%A8.md)（二手）。

### 1.5 代价

- 更新/删除越多，墓碑与段越多，压缩前查询要扫更多段与过滤墓碑；社区有大量 upsert 导致查询时间戳滞后、删除比例高时查询延迟尖刺的反馈（二手）。
- `upsert` 产生的 delete 日志本身是写放大，社区在讨论"只由 upsert 产生的 delete 是否可以不落盘"：见 [milvus-io/milvus#30121](https://github.com/milvus-io/milvus/issues/30121)。
- 可见性受一致性级别影响：默认 Bounded（约 5s 内写入可能不可见），要读己之写需 Strong（二手，见 CS-Notes）。

---

## 2. FAISS

### 2.1 没有数据库级 upsert，支持部分索引的更新原语 **[一手]**

FAISS是进程内检索库，提供`add/add_with_ids/remove_ids/reconstruct`；`IndexIVF`还暴露`update_vectors`，适用性依类型/DirectMap。调用方可封装删除后追加或使用更新原语，但事务、幂等、并发一致性、持久化发布与后台维护仍由上层负责。

来源：[Faiss indexes wiki](https://github.com/facebookresearch/faiss/wiki/Faiss-indexes)、[IndexIVF C++ API](https://faiss.ai/cpp_api/struct/structfaiss_1_1IndexIVF.html)。

### 2.2 删除能力按索引类型而异 **[一手 API + 二手解读]**

- `IndexIVF::remove_ids` 受支持：默认做一次全表扫描（`IDSelector` 逐个判断）；若 `DirectMap=Hashtable` 且 `IDSelectorArray`，可以只删指定元素；`DirectMap=Array` 不支持删除（需要整体移位，官方注释认为不实用）。
- 官方wiki明确：`IndexFlat/IndexPQ/IndexLSH`等顺序索引删除后会使后续顺序ID移位；不能将其概括为“留洞直到重建”。
- `IndexIVF/IndexIDMap2`显式保存用户ID，删除不改变其他向量ID。ID保持不变与物理存储是否收缩是不同问题；不应把稳定ID误解释为物理空洞。
- 不同索引支持的删除原语有差别；图索引不能由IVF的删除行为类推。

来源：[IndexIVF C++ API](https://faiss.ai/cpp_api/struct/structfaiss_1_1IndexIVF.html)、[Apache Ignite FAISS 笔记](https://cwiki.apache.org/confluence/spaces/IGNITE/pages/395381312/FAISS)（二手）、[Handling Updates and Deletes in a Search Index](https://dev.to/multigrid/handling-updates-and-deletes-in-a-search-index-42jp)（二手）。

### 2.3 compaction 完全交给使用者 **[一手 API]**

- `faiss::ivflib::merge_into(Index* index0, Index* index1, bool shift_ids)`：把 index1 合并进 index0，要求两者参数与训练一致（`check_compatible_for_merge`），合并后 index1 清空；可平移 id。
- `IndexFlat::merge_from` / `IndexShards` 用于拼接；`merge_ondisk`（contrib）用于磁盘分片合并。
- 没有后台 compaction 线程，也没有"墓碑回收"：要回收空间/修正分布，通常周期性**重建**（re-train + re-add）或离线合并。

来源：[faiss::ivflib](https://faiss.ai/cpp_api/namespace/namespacefaiss_1_1ivflib.html)、[FAISS wiki](https://github.com/facebookresearch/faiss/wiki/Faiss-indexes)、[LEANN IVF backend 的 add/remove 封装](https://pypi.org/project/leann-backend-ivf/)（二手示例：上层自己实现"删旧再插新"）。

### 2.4 启示

FAISS 明确把"派生索引的维护"留给上层：这不构成产品级 upsert/compaction 语义，只是一个可组合的索引库。LakeSoul 的向量维护层本质上要自己承担 FAISS 不做的那部分。

---

## 3. Nova（AnalyticDB PostgreSQL 自研向量引擎）

### 3.1 Delta-Base 写架构 **[一手，官方文档]**

官方能力表原文要点：

> **Delta-Base write architecture**: Decouples data writes from primary index building. New data is first written to in-memory Delta files and asynchronously merged into the primary index in the background. **Automatic backpressure is applied when write backlogs accumulate.**

来源：[Nova vector search engine（英文）](https://www.alibabacloud.com/help/en/analyticdb/analyticdb-for-postgresql/user-guide/create-nova-vector-index-beta)、[Nova 向量检索引擎（中文）](https://help.aliyun.com/zh/analyticdb/analyticdb-for-postgresql/user-guide/create-nova-vector-index-beta)。

### 3.2 反压参数（文档参数表，默认值） **[一手文档；数值取自同源镜像页面]**

| 参数 | 含义 | 默认值 |
|---|---|---|
| `fastann.nova_backpressure_enable` | 是否启用写侧反压 | `true` |
| `fastann.nova_backpressure_soft_fullness` | Delta 填充率达到该比例后开始加延迟 | `0.1` |
| `fastann.nova_backpressure_soft_delay_min_ms` / `_max_ms` | 软限阶段注入的延迟范围 | 5 ms / 15 ms |
| `fastann.nova_backpressure_hard_fullness` | Delta 填充率达到该比例后阻塞写入 | `0.3` |
| `fastann.nova_backpressure_hard_timeout_ms` | 硬限阶段最长等待 | 1000 ms |

即：**Delta 填充率 10% 开始限速、30% 开始阻塞**，用写入侧延迟换合并时间。

### 3.3 运维与可观测接口 **[一手文档]**

- `nova_flush_index()`：手动触发 Delta → Base 的合并。
- `nova_delta_stats(index)`：查看 Delta 文件状态，输出包含 `delta_id`、`num_vecs`、`file_size`、`status`（如 `flushing`）等。

这两点说明 Nova 把"合并"做成了**可观测、可手动干预**的一等操作，而不是纯后台黑盒。

### 3.4 索引形态 **[一手文档 + 论文摘要]**

- **NovaM**（内存图索引）：以 HNSW 为基础，针对内存场景优化（论文摘要/片段提到 duplicate merging、space reuse、lock-free scan/insert/vacuum）。
- **NovaD**（磁盘分区索引）：图导航 + 分区存储（少量导航数据在内存、主体在磁盘），支持 RaBitQ/SQ8/PQ 量化，自适应扫描、动态扩容。
- 其他：`CREATE INDEX CONCURRENTLY` 在线建索引、INCLUDE 列、PCA 自动降维、autotune。

来源：[Nova 文档](https://www.alibabacloud.com/help/en/analyticdb/analyticdb-for-postgresql/user-guide/create-nova-vector-index-beta)、[Nova: A Multi-Purpose Vector Engine (VLDB vol.19, p4453)](https://www.vldb.org/pvldb/vol19/p4453-zhou.pdf)。

### 3.5 upsert 的实现含义 **[推断]**

ADB-PG 是 PostgreSQL 内核产品：业务 `UPDATE` 产生新行版本，旧版本由 PG 的 MVCC/可见性过滤。结合 Delta-Base 架构可推断：

- 新向量先写入 Delta 层（内存文件），查询时把 **Base 结果 + Delta 结果** 做归并，并用可见性/版本信息裁剪旧版本；
- 旧向量不需要立即物理删除，等 Delta→Base 合并时随 Base 重写一起收敛；
- 因此 upsert 的写放大被压在 Delta 层，merge 是批量的、后台的。

**注意**：论文 PDF 无法直接抓取全文（仅能拿到摘要与检索片段），上述"Delta 层记录新版本、旧版本靠可见性过滤"的细节**未从一手材料逐条确认**，标记为推断；引用论文时只能确认"双层层级 delta-base、两级 WAL、即时可见、无锁查询"这些摘要级结论。

### 3.6 compaction 策略（推断 + 一手证据结合）

- 触发与限流信号是 **Delta 填充率水位**（10% 软限/30% 硬限）——一手参数表直接支持；
- 合并动作是**异步后台 + 可手动 `nova_flush_index()`**——一手；
- 合并的粒度/成本模型（每次合并多少、如何选择 base 分区）论文应有描述，但受限于 PDF 未能核实，标记为未知。

---

## 4. 对比表

| 维度 | Milvus | FAISS | Nova (ADB-PG) |
|---|---|---|---|
| upsert 抽象 | insert + delete（override）或查改删（merge）**[一手]** | 支持的类型可用`update_vectors`或remove/add封装；无数据库事务语义 **[一手]** | PG `UPDATE`/`DELETE` + Delta 层记录新版本 **[推断]** |
| 新数据落点 | growing → sealed segment **[一手]** | 直接进索引结构 | 内存 Delta 文件 → 异步合并进 Base **[一手]** |
| 删除表示 | 墓碑（delete log/时间戳），查询过滤 **[一手]** | 物理/逻辑删除视索引；IVF 不做 id 紧凑化 **[一手]** | 旧版本靠可见性过滤，合并时收敛 **[推断]** |
| 可见性 | 依赖一致性级别（默认 Bounded≈5s）**[二手]** | 调用返回即可见（本进程） | 论文称"即时可见" **[论文摘要]** |
| compaction 触发 | 小段合并 + 删除清理；比例/寿命/周期扫描 **[一手设计+二手默认值]** | 无自动；使用者用 `merge_into`/重建 **[一手]** | Delta 填充率水位 + 后台异步 + 手动 flush **[一手]** |
| 写压力控制 | 无显式反压（配额/限流在外层） | 无（进程内库） | **显式反压**：10% 软限延迟 5–15ms，30% 硬限阻塞 ≤1s **[一手]** |
| 读路径 | 多段 + 墓碑过滤 + 段剪枝 | 单索引（或 IndexShards） | Base + Delta 两级合并 **[一手架构]** |
| 可观测性 | 段/compaction 任务状态（运维面） | 无（库内） | `nova_delta_stats()`：delta_id/num_vecs/file_size/status **[一手]** |
| 主要代价 | 段/墓碑膨胀；压缩滞后拖慢查询；upsert 的 delete 写放大 **[二手反馈]** | 删除/更新支持和成本依索引/DirectMap；并发发布和后台维护由调用方保证 | Delta 追不上时写延迟上升（设计取舍）；合并占后台资源 **[一手参数+推断]** |

---

## 5. 对 LakeSoul 向量维护的映射

> 只引用本仓库本会话已产出的实测证据：`FINAL-REPORT.md`（阶段一）、`PHASE2-REPORT.md`（阶段二）、`m6`–`m10` 系列。

### 5.1 结构上我们与三者哪一类同构

- LakeSoul 向量索引是**派生结构**：Native DATA 以 LSM/追加方式提交（`InsertOp::Replace`，不重写旧行），向量侧维护 **base anchor + 每 cluster 的 delta 段**，查询用 source proof + exact-CID 围栏保证"索引落后时走 pending tail/MOR"。
- 这与 **Nova 的 Delta-Base** 和 **Milvus 的 sealed segment + 新版本追加** 同构：都是"不可变 base + 追加增量 + 后台合并"。
- 与Milvus的差异：Native源文件/MOR为权威版本；向量侧**同时使用mutation sidecar**记录key/revision，以隐藏旧encoded副本。proof证明源覆盖，不能代替行级旧副本mask；source_files前缀eligibility、mutation state与query tail合并须共同保证正确性。
- 与 FAISS 的差异：FAISS 无自动维护；我们的 worker/准入/发布围栏正是补上这一层。

### 5.2 可直接借鉴的三点

1. **用水位（真实段数/字节量）而不是"债务标记"驱动 consolidation**。
   Nova 用 Delta 填充率 10%/30% 作为限流与合并信号；Milvus 用删除比例/段寿命触发。我们阶段二试过"用上一页债务标记 + defer 数"驱动合并宽度，A/B 完全无差异（该负载无债务，`m10-adaptive-consolidation-neg.md`），说明**标记不是水位**。若要重试，应读真实段数/字节（多一次分片元数据读，需证明净收益）。
2. **把"可观测"做成一等接口**。
   Nova 有 `nova_delta_stats()`；Milvus 有 compaction 任务状态。我们已有 `PublishedShard`（覆盖文件数 + 发布时间）和队列 `progress`（catchup/consolidation 计数），可以补一个"delta 水位视图"（pending 版本数/文件数/最老年龄 + 当前段数），让运维能判断"该合并还是该加压"。
3. **合并的可控性**：Nova 提供 `nova_flush_index()` 手动触发；我们的 bounded consolidation 已有 `max_segments_per_cluster`、`consolidation-runs-per-publication` 等预算，可再暴露一个"手动触发一轮 consolidation"的入口（仅向量侧，不触碰原生写路径）。

### 5.3 一条不能借鉴的红线

Nova 在写侧做反压（Delta 30% 满时阻塞写入最长 1s）。我们的硬约束是**绝不能给原生 DATA 写入加背压**、向量索引不得成为原生写成功的前置条件。因此：

- 只能做"向量维护任务自身的排队/延迟 claim/降低并行"（阶段一已实现 defer/lag 准入）；
- 积压的代价必须由向量侧承担（查询走 tail/MOR、维护任务排队），不能反压到 Native commit。

### 5.4 与已有实测证据的对照

| 引擎机制 | 我们的对应实现与证据 |
|---|---|
| Nova Delta→Base 异步合并 | worker catch-up + consolidation；突发 34 轮 upsert 从 11,191.7 ms 降到 369.8 ms（30.3×，`FINAL-REPORT.md`） |
| 合并/可见性滞后 | commit→visible 延迟 P50 869→591 ms（`--poll-millis 200`），持续写入 P50 870/P95 2,214 ms（`m2`、`m7`） |
| 段膨胀与合并下限 | 末态 1,024 段 = buckets×nlist 的布局下限、delta 0（`m4-delta-segments.md`） |
| 合并调度不收敛的风险 | 我们发现并修复 consolidation 债务活锁：排空 300s 未完成 → 32 ms（`m6-steady-sustained.md`） |
| 多写者正确性 | 2/4 个独立进程并发写同表：0 错误、P50≈7.7/9.2 ms、队列 1–4 s 排空（`m9-multiprocess.md`） |

### 5.5 由此得到的候选后续实验（未实施）

1. **水位驱动 consolidation**：在合并前读取真实分片段数/字节（或从 catalog 快照统计），按水位选择 runs 宽度与是否合并；先在"能产生合并债务"的负载下验证信号有效，再做 OFF/ON。
2. **有界 catch-up（较早源版本 S）**：Nova 用 Delta 上限控制单次合并体量，我们用"选择较早 S + 保留后续水位"达到同样目的；前置是向量专属历史分区快照查询（`m8-bounded-catchup-feasibility.md`）。
3. **delta 水位视图**：在 worker 报告中输出 pending 版本数/文件数/最老年龄/当前段数，作为运维与自适应调度的输入。

---

## 6. 来源清单

一手（官方文档/论文/设计文档）：

1. Milvus Upsert Entities：<https://milvus.io/docs/upsert-entities.md>
2. Milvus Data Processing：<https://milvus.io/docs/data_processing.md>
3. Milvus MEP 16 – Compaction：<https://wiki.lfaidata.foundation/download/temp/pdfexport-20220521-210522-1237-4323/MIL-MEP16--Compaction-210522-1237-4324.pdf>
4. FAISS IndexIVF C++ API：<https://faiss.ai/cpp_api/struct/structfaiss_1_1IndexIVF.html>
5. FAISS faiss::ivflib（merge_into）：<https://faiss.ai/cpp_api/namespace/namespacefaiss_1_1ivflib.html>
6. FAISS wiki（Faiss indexes）：<https://github.com/facebookresearch/faiss/wiki/Faiss-indexes>
7. Nova 文档（英文）：<https://www.alibabacloud.com/help/en/analyticdb/analyticdb-for-postgresql/user-guide/create-nova-vector-index-beta>
8. Nova 文档（中文）：<https://help.aliyun.com/zh/analyticdb/analyticdb-for-postgresql/user-guide/create-nova-vector-index-beta>
9. Nova VLDB 论文：<https://www.vldb.org/pvldb/vol19/p4453-zhou.pdf>

二手（第三方分析/社区）：10. Milvus 3.0 段数与封口默认值（腾讯云社区）：<https://cloud.tencent.cn/developer/article/2766196> 11. CS-Notes 大模型应用（Milvus 默认一致性/删除比例）：<https://raw.githubusercontent.com/CyC2018/CS-Notes/master/notes/%E5%A4%A7%E6%A8%A1%E5%9E%8B%E5%BA%94%E7%94%A8.md> 12. milvus-io/milvus#30121（upsert 的 delete 写放大讨论）：<https://github.com/milvus-io/milvus/issues/30121> 13. Apache Ignite FAISS 笔记（remove_ids 与 DirectMap）：<https://cwiki.apache.org/confluence/spaces/IGNITE/pages/395381312/FAISS> 14. Handling Updates and Deletes in a Search Index：<https://dev.to/multigrid/handling-updates-and-deletes-in-a-search-index-42jp>

---

## 7. 局限

- 未做同一夹具的性能对比，本文只比较机制与代价；
- Nova 论文 PDF 无法完整抓取，论文细节（合并粒度、成本模型、upsert 的版本裁剪）只基于摘要与检索片段，相关处已标 **[推断]**；
- Milvus 默认阈值来自二手源码解读，官方以 paramtable 为准；不同版本可能变化；
- FAISS 不同索引类型的删除支持差异较大，本文只覆盖 IVF/IDMap/Flat 的常见结论，未逐索引枚举。

## 8. 一手复核补充（2026-11-25）

- [FAISS官方wiki原文](https://raw.githubusercontent.com/wiki/facebookresearch/faiss/Special-operations-on-indexes.md)明确DirectMap、sequential ID shift与IVF显式ID语义；[IndexIVF API](https://faiss.ai/cpp_api/struct/structfaiss_1_1IndexIVF.html)含`update_vectors`。没有数据库upsert服务不等于没有任何更新API。
- LakeSoul真实delta/source/流式/compaction代码核对与最新负结果统一写入[当前实施方案](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_compaction_improvement_plan.md>)；本survey历史性能表仅是原记录，不能绕过文首测量更正当成已达标SLO。
