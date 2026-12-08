# LakeSoul 向量 upsert 与 compaction 改进方案

更新：2026-11-25。依据：当前工作区代码、一手公开资料、可复核的实验 JSON。**必须保留流式构建，LakeSoul 原生特性不变。**

本文以当前实现为准，替换先前相互矛盾的较早快照 S 方案和不准确的测量结论。研究背景见[详细调研](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_compaction_research_and_plan_20261125.md>)；历史原始记录保留，不将未证实的性能目标写作已达标。

## 0. 结论与当前状态

当前最有证据的 upsert 收益来自**把派生向量索引工作移出写调用，合并后交给独立 worker**。历史 burst 的写调用 P50 从约330ms降至7–8ms；这是调用延迟下降，不能解释为总CPU/索引工作量减少30倍。

本轮对不同bucket做真正的独立线程并发（N=1/2/4各3次）后，严格“最后API ACK→全部索引proof当前、队列idle、最终catalog重读”的median drain为2976.6/2835.7/2604.9ms。N=4改善12.5%，未过≥30%/≤1s门槛，**产品并发原型已撤回，worker恢复串行**。流式一直开启，没有以物化路径绕过问题。

compaction方面已有自动worker/阈值/有界encoded合并骨架；水位策略在合成债务fixture可减少pass，真实负载净收益未证明。下一步应先区分**delta小段整理、base旧行回收、mutation链开销**，再以真实工作量/查询成本决定预算，不能只放大pass或用mutation对象数量代替失效比例。

用户关注的流式边界确实存在：空cluster缺少v0 anchor。已用修复前失败测试复现，并通过最小向量层修复保持streaming、补齐空簇质心段；三项定向测试通过，broader回归见[修复结果](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/streaming-anchors/RESULT.md>)及其日志。

| 项目 | 当前状态 | 证据/边界 |
|---|---|---|
| 独立worker + vector准入 | 已有，显式启用 | 写调用P50有历史收益，不能承诺旧“1s freshness” |
| vector历史分区快照只读查询 | 已有 | 诊断用途；不会授权旧S发布 |
| 旧S有界catch-up | 已否决、回滚 | current-head proof合同拒绝 |
| N=1/2/4 bucket并发 | 已直接实测、回滚产品代码 | median drain改善不足，非原生语义限制推导的“不可能” |
| watermark consolidation | 已有，默认关 | 合成债务fixture4→2 pass；真实收益未达推广门槛 |
| 队列/分片只读stats + 手动入队 | 已有 | 手动仅补充，默认请求不做新统计 |
| fresh流式空簇v0 | 最小修复，定向测试3/3 | 保留chunk flush、现有段格式和小shard回退 |

## 1. 不改变原生特性的实施边界

允许本方案修改：vector维护/查询/核心计算模块、向量维护CLI、vector专属只读元数据查询、bench/测试。原生文件中已存在的会话dirty改动不能覆盖或误报为本轮修改；以当前worktree内容指纹作为本轮保护基线。

禁止修改：

- Native事务和DATA提交、MOR/merge/CDC、schema演进、snapshot/time travel、多引擎协议。
- 权限、lease/WAL协议、原生compaction/cleanup/retention策略。
- 原生表schema、原生commit成功条件，以及原生写调用对向量新功能的反向依赖。
- 已有source proof/head/UUID顺序/active-file coverage合同、CAS和exact-CID pins。
- Native写侧反压；向量物理GC、exact-CID预热和新segment格式也不在此轮范围。

背景维护仍会使用CPU/内存/PG/对象存储资源；“不改语义”不等于资源争用为零。通过独立cgroup/预算控制干扰，实测写入和查询的尾延迟，而不是承诺任何后台任务对前台完全无成本。

## 2. 同类引擎的借鉴与边界

| 系统 | 一手资料确认的机制 | 对LakeSoul的映射 |
|---|---|---|
| Milvus | override upsert为新实体写入+旧实体删除；merge mode先强一致读旧行合并。growing/sealed不可变segment、后台flush/handoff；MEP16以小段合并和deleted rows清理为目标。 | 借鉴后台整理与物理/逻辑失效分开；Native行版本/MOR继续作权威，不复制Milvus WAL/TSO/删除事务。 |
| FAISS | 进程内索引库；删除/兼容索引merge等API由上层编排，无数据库级事务和自动compaction服务。 | LakeSoul已有mutation/proof/pins/CAS/worker应继续负责维护协议；不拿同步删旧add新替代Native upsert。 |
| ADB-PG Nova | 官方明确Delta-Base解耦：新数据入Delta、后台合并Base；有delta stats/flush入口和写侧backpressure。 | 借鉴Delta/Base、水位观测、后台自动化；不采用会延迟/阻塞Native DATA commit的反压。公开资料未完整披露内部merge算法，不能推断实现细节。 |

来源：[Milvus upsert](https://milvus.io/docs/upsert-entities.md)、[Milvus数据处理](https://milvus.io/docs/data_processing.md)、[Milvus MEP16](https://wiki.lfaidata.foundation/download/temp/pdfexport-20220521-210522-1237-4323/MIL-MEP16--Compaction-210522-1237-4324.pdf)、[FAISS特殊操作](https://github.com/facebookresearch/faiss/wiki/Special-operations-on-indexes)、[FAISS ivflib](https://faiss.ai/cpp_api/namespace/namespacefaiss_1_1ivflib.html)、[Nova官方文档](https://www.alibabacloud.com/help/en/analyticdb/analyticdb-for-postgresql/user-guide/create-nova-vector-index-beta)。

## 3. 当前代码的数据流

```text
Native DATA commit（权威源，不修改）
    → 已有vector回调：按表策略inline，或只enqueue向量维护
    → 独立worker：reconcile / microbatch / claim / heartbeat
    → 捕获coherent current-head source+index snapshot
    → exact-CID pin → 按bucket构建/重建 → protected staging
    → 校验当前head source proof + catalog CAS → 完成/保留任务

查询：已覆盖源文件的IVF+RaBitQ + mutation mask
    + 未覆盖active files的exact pending-tail / 必要的MOR fallback

向量compaction：exact index cut pin → 选有界delta run
    → 读取encoded行并按mutation过滤 → 写replacement到staging
    → CAS替换所选段，保留未选段/并发新增段/读者所需旧CID
```

入口：[向量准入和catch-up](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_maintenance.rs>)、[worker](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_worker.rs>)、[有界consolidation](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_consolidation.rs>)、[IO builder](</home/zhibin/LakeSoul/rust/lakesoul-io/src/vector/builder.rs>)、[mutation](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/mutation.rs>)、[source proof recorder](</home/zhibin/LakeSoul/rust/lakesoul-metadata/src/index_source.rs:654>)。

### 3.1 为什么不能发布较早S

`record_source_in_transaction`要求proof source partition version和snapshot UUID序列等于发布时head。claim fence又拒绝`claim.source_version > proof.source_partition_version`。故当前合同下，历史快照只读API与“允许发布历史proof”完全是两回事。更早的方案误读了比较方向；旧S、bounded completion改动已经回滚，不再作为实施主线。[负结果](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/p2-bounded-catchup-neg.md>)。

### 3.2 保留的流式构建到底是什么

- fresh/rebuild默认`build_with_chunk_flush`：先采样/训练，再读一遍输入，边量化边刷cluster chunk、清payload。
- 非流式：完整物化input和encoded index，结束后统一`write_base_segments`。保留为小shard兼容回退、完整内存库API实现和`STREAMING_BUILD=0`应急/调试开关。
- 有base的增量upsert当前物化suffix批次；不与fresh chunk流式混为一谈。
- `chunk_bytes`是每cluster阈值、batch边界检查，不是process RSS硬上限；多cluster和scratch仍占内存。
- 流式返回的是header有效、payload已落盘的产物，不能直接当完整内存索引fetch/search；可加载其segments恢复完整对象。encoded compaction直接读header/segments/store，不要求采用非流式构建。
- pass2错误经side slot在返回产物前转Err；不是静默成功，但可能有未发布staging对象，必须保持现有发布保护。

[流式边界核对](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/streaming-build-boundaries.md>)。

## 4. 性能证据如何解读

### 4.1 历史测量的更正

旧`drained_at_s=1`从bench退出后才poll，bench在最后写入后已运行oracle/query/verification。它不能证明“写停→追平≤1s”。旧lag只用少数publication frontier样本，不能称为每写可见性百分位；旧recall1.0部分来自exact/MOR fallback，不能称ANN召回不劣化。

只读复算poff1/pon1的最后写事件→全桶publication下界为1889/1998ms；其最终`rerank=index`实际MOR4/4。完整更正：[测量说明](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/measurement-corrections-20261125.md>)、[复算JSON](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/historical-measurement-audit.json>)。原始数据不覆盖，旧验收不再作为已达标结论。

### 4.2 本轮真正bucket并发3×3

固定Vortex、100k/128维、4桶/nlist256、200×2000行、streaming=1/chunk64MiB，固定bench/worker CPU+内存及Rayon，交错N=1/2/4各3次；每臂独立数据库、同二进制hash。

| 档位 | median ACK→drain | 相对N=1 | median upsert P50 / P95 | 最终段数 | index-only ANN recall |
|---|---:|---:|---:|---:|---:|
| N=1 | 2976.6ms | — | 8.179 / 9.025ms | 2017 | 0.975 |
| N=2 | 2835.7ms | −4.7% | 8.263 / 8.940ms | 2017 | 0.975 |
| N=4 | 2604.9ms | −12.5% | 8.341 / 9.200ms | 2017 | 0.975 |

ANN使用nprobe=nlist并验证4/4 index-only；exact/MOR另测recall1.0。全probe仍存在量化误差，不能预设ANN一定1.0。2017=1024base+993delta，所有桶present；queue idle不代表anchor-floor compaction。

N4未达≥30%/≤1s门槛，因此**产品实现/CLI已撤回**。旧RAYON=8实验并不能否定bucket并发；本次才是直接证据，而且结论仅限本工作负载/资源配置。[完整试验](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/bucket-concurrency/RESULT.md>)、[聚合JSON](</home/zhibin/LakeSoul/.git/vector-maintenance/round70-upsert-perf/bucket-concurrency/ab-steady-20261125T170644-60b067/analysis.json>)。

## 5. Upsert后续优化方案

### 5.1 先使用已有异步维护能力，显式部署

保留当前默认行为；向量表可选择balanced和已有`vector_inline_admission`，配合独立worker。`defer`必须有worker/队列监控；`lag`是已有写回调兜底策略，不是硬性全局freshness SLO，停止新写/多进程窗口等情况须单独验证。不能为保证新鲜度在Native commit加等待或背压。

研究配置起点：poll200ms、microbatch minrows2000/wait500ms、bounded consolidation和runs-per-publication2。它是对照起点，不是生产SLO保证；watermark仍默认关。

### 5.2 候选：流式消费增量suffix，保留fresh chunk流式

增量builder现把suffix转成完整`Vec<IdAndVecBatch>`后insert/flush。可另做vector-only实验：Reader stream逐batch消费、复用prepared insert scratch、结束统一写delta，降低输入物化峰值。

必须保留：跨batch last-wins、NULL vector的source key mutation、缺vector/PK列则完整MOR重建、proof coverage/metadata顺序、codebook/key layout检查、staging/CAS失败语义。不能对相同key跨chunk错误去重，不能把partial update当独立完整向量。该候选尚未实施，也不影响现有fresh流式默认。

评价：峰值RSS/分配量、encoded行数、CPU与ACK→current-head时间；逐变量比较，无净收益撤回。bucket并发已经不达门槛，不和此候选混测。

### 5.3 先补流式正确性边界

fresh流式从未收到数据的cluster也必须有v0 centroid anchor。最小补丁在fresh finalization只对`versions[cid]==0`写零行v0，非空chunk仍边算边落盘。增量loader拒绝中间cidgap，避免把present cluster压缩重编号后写错delta。格式不变、Native不变、没有新增读写协议。

小shard的effective_nlist收缩是另一项后续能力，不应把它和本次补锚同时重构；保持既有`total<nlist`兼容回退和人工逃生阀。尾部历史缺簇无法仅靠当前header判定原nlist，须如实报告限制。

## 6. Compaction性能与自动化方案

### 6.1 当前实现能做什么

worker可自动处理CONSOLIDATE；有界encoded运行保留base anchor，选择同cluster的多个delta合并，按oldest出生版本公平选择。存在max runs/shards/bytes/rows/key/mutation/time和cursor，发布经exact-CID pin/CAS，不触碰Native文件。

watermark当前读`max_cluster_segments / encoded_bytes / mutation_records`并决定Skip/Base/Boost。但随后仍有`has_work(segments,threshold)`及run chooser：**字节/链条超阈值本身不能使不满足段数条件的cluster进入合并**。因此它不是完整的“失效回收/读放大调度器”。

默认阈值8、1base+1delta通常不会被整理；只把阈值改小也不能让现有delta-only chooser任意重写base。不能承诺所有负载最终只有每cluster一个文件。

### 6.2 先分清三类工作，避免错误信号

1. **delta小段合并**：适用多个delta；成本看读写encoded bytes、减少文件数量、cold-load耗时。沿用当前run replacement和格式，不重训codebook。
2. **过期base行回收/anchor整理**：重复覆盖使物理行和mutation mask累积时，delta-only合并不足。评估已有full encoded snapshot consolidation流程的有界调度；若必须新增anchor replacement，须独立审查并保持centroid/header、并发mutation、新增delta和exact pins全部正确，不能简单把base塞进当前只支持delta的函数。
3. **mutation链加载成本**：`mutation_records`是对象数，不是失效行数。checkpoint缩短链并不等于清理旧物理行；只有真实过滤结果才能给stale ratio。

### 6.3 自动调度建议（候选，未推广）

- 常驻vector worker是主入口；手动触发为运维补充。新策略对向量表显式启用，先默认关；Native不增加任何依赖。
- 先利用已有compaction统计`physical_before/live_after/bytes_before/bytes_after/segments_before/after`记录真实收益；按可信cut version标注。查询侧分别观察cold index load、mutation load、热candidate工作量、exact tail成本，避免用文件数冒充每次热查询的扫描工作。
- 分别为段合并、旧行回收、链加载设置候选队列；加入最老任务等待上限、上下水位滞回、每轮时间/内存/读写字节预算。需要吞吐稳定性：写入制造的维护工作长期超过服务能力时，单改阈值无法解决，应降向量后台调度范围/扩大独立维护资源；仍不反压Native。
- 只有可合并工作才retry；定量区分no-work、永久预算不合适、暂时冲突。保留现有防活锁护栏；旧“最多3次无差别重试”使drain变慢，已否决，不再复用。
- 以实际目标定义完成：queue idle代表无排队任务；target achieved另用current proof+完整bucket+segment/byte/dead-row目标验证。两者不得混为一谈。

## 7. 运维接口与观测

现有接口：

- `--stats [--table-id T]`：队列状态/desired/completed/progress概要；age字段是距队列更新时间，不能当最老pending写入年龄。
- `--stats --table-id T --stats-shard-limit N`：显式物理统计，返回segments/encoded bytes/max cluster segments，limit≤4096；当前是有限prefix采样/截断，不是真正可续页cursor。
- `--trigger-consolidation --table-id T`：对该表分区入队后退出；由worker消费，不保证立即达到布局下限。
- trace bucket/catch-up/consolidation，publication现有source version诊断用于版本核对；不从file count通用推断版本。

只读stats仍应继续预算化：当前组合函数会读取完整table metadata来推prefix；下一步优化成轻量表定义/分区prefix只读查询、明确statement timeout/metadata bytes与分页，才能称“总读取工作有硬上界”。输出limit不等于数据库扫描/反序列化成本自动有同样上界。

## 8. 后续实验与验收

1. **先修正确性和计量**：流式补锚pre-fix失败→post-fix通过；保留旧测量更正；Native关键文件内容hash检查，不仅mtime。
2. **增量流式消费单变量实验**：不改变fresh chunk流式；同一输入/seed/key/格式、同binary，比较峰值RSS与服务时间；语义用Native MOR oracle核对。
3. **自动compaction债务fixture**：构造段数超过阈值、base失效高和单delta低段数三类负载；每类分别验证目标/合并量/公平性，不能只展示合成pass减少。
4. **端到端对照**：每个候选≥3次交错、隔离数据库/cache、固定CPU/内存/jemalloc/streaming/chunk/Rayon；从最后API ACK单调计时到全部proof当前+queue idle后fresh state；最终query在drain后按ANN/index+tail/MOR分别记录。
5. **报告全部结果**：bootstrap单列、写调用P50/P95/P99、worker墙钟/CPU/RSS/IO、drain、完整桶数、segments/base/delta、ANN recall与exact oracle；未覆盖/timeout不可删样本或当0ms。不能用4个query样本声称稳定生产P99。
6. **门槛与回滚**：目标值事先声明；候选应实测改善主要指标并不恶化写/查尾延迟及质量。不通过就回滚产品代码、保留脚本/JSON/原因，不用修改验收口径掩盖原目标未达到。

## 9. 回归与原生不变性

- 向量核心、流式anchor回归、encoded/bounded compaction、empty-anchor repack。
- verified维护、bounded consolidation、worker/CLI、index-source proof/完成队列集成测试。
- 原生metadata/io/MOR/CDC/schema/cleanup已有回归；标准QA库需用现有RBAC脚本完整初始化，环境缺失不得改权限代码“修绿”。
- 使用本会话固定target/profile及构建预算；不用debug/release额外构建树。
- 本轮保护文件内容hash：DATA写exec、Native Table模块、元数据DDL、IO reader、source proof/catalog；新改动必须限于向量builder/维护诊断/bench/tests/docs。
- 不提交commit/push；已存在dirty改动保持，不把整个worktree“与HEAD不同”误报成本轮侵入Native。

## 10. 当前可执行结论

保留流式，补它的持久化边界；保留原串行worker和已验证的写调用解耦能力；自动compaction继续使用有界向量维护骨架，watermark未证明真实收益前不推广。旧S发布不实施、bucket并发已直接实测后撤回。后续提升应以**真实增量构建成本、base失效回收、查询实际开销**为依据，遵守Native零语义变更与可回退要求。


## 11. Round71 执行增量与过期对象回收（2026-11-26）

### 增量输入streaming候选：有规模限定的内存收益，默认仍关闭

实现位于IO vector builder private implementation，显式opt-in `with_streaming_incremental(true)` / `LAKESOUL_TRIAL_VECTOR_STREAMING_INCREMENTAL=1`；默认false，fresh chunk streaming与空簇v0 anchor毫无改变。逐MOR Reader batch编码所有来源key（NULL行也登记），提取非NULL向量后顺序插入；source/error/codec检查全部完成后才统一flush。语义测试5/5：真实多文件Vortex、复合key/重复key、独立NULL key、fake多batchlast-wins、empty/all-NULL no delta、late read error no output、key-kind拒绝。

严格同binary/cgroup/交错3×A/B和JSON在 [streaming-ab-summary.json](</home/zhibin/LakeSoul/.git/vector-maintenance/round71-streaming-incremental/streaming-ab-summary.json>)；完整verification+logs见 `builder-ab-*`，MOR语义测试在 `incremental-tests-fixed.log`。

| Vortex fixture | 输入流 | median build(ms) materialized→stream | build HWM增量(MiB) materialized→stream | 结论 |
|---|---|---:|---:|---|
| 200k×128, nlist64 | append-only，3× | 1795.7→1801.0 | 322.0→284.2 (−11.7%) | 小/常规工作量未达RSS20%或时间15%门槛 |
| 400k×512, nlist64 | append-only，3× | 12929.8→12752.6 | 1655.3→893.2 (−46.0%) | 大维度/批次有显著峰值下降，时间+1.37% | 

两档encoded payload/source-key signatures逐臂完全一致；400k×512绝对peak HWM median 1681.3→919.2MiB。CPU ticks无显著变化，proc-rchar约相同（约689MB；它是进程IO统计且page cache下read_bytes≈0，不能伪称物理读取字节）。

真实execute-upsert worker端到端100k×128 repeat200×2000，OFF/ON各3×：HWM外部RSS median 876.2→828.7MiB (−5.4%)；写P50 8.220→8.292ms、P95 8.830→8.777ms、P99 9.326→9.868ms；真实lastACK→全部proof/current+idle queue median 2846.0→2835.5ms（−0.37%）；终态两组均2017段/993delta。ANN都4/4 `index-only`、recall0.975，exact都是4/4 MOR、recall1.0。worker无失败且正常退出。**部署决策：保留显式opt-in，仅建议受RSS约束/高维大suffix场景影子验证；默认off。不要宣称小suffix明显性能提升或端到端drain提升。** 构建fixture append-only，更新语义由独立回归覆盖；bench验证直接读segment，不组装index查询。

### 过期向量对象的实测释放与操作

用户要求及时释放磁盘。向量worker periodic GC目前明确metadata-only preflight；直接自动扫对象在index-prefix lock下做I/O，可能阻塞持Native data-table锁等待prefix的publisher/readers。我们没有取消/改变Native lock顺序，也没将慢I/O塞进自动worker循环。

增加了**显式运维 one-shot**：

```text
lakesoul-vector-maintenance --gc-vector-index-pages --apply-vector-gc \
  --table-id TABLE_ID --gc-cursor-file /durable/path/vector-gc-cursor.json \
  --gc-pages 4 --gc-page-shards 1 --gc-page-objects 256 \
  --object-store-options options.json
```

仅查该table的`gc_enabled`向量索引canonical prefixes；每页一次既有`gc_shard_page`+catalog prefix lock，限制prefix数量和object entries，JSON报告objects/bytes、effective grace、continuation cursor。配置grace低于300秒会clamp至300秒；绝不对零grace进行物理GC。current catalog references、exact reader pins/leases、active staging仍依赖现有`with_gc_cleanup` retention逻辑保护。必须在低峰maintenance window执行，不能自动接入worker。配置gc_enabled/keep-generations以外，页不会改变catalog/source proof。

本地FS隔离集成用例真删了一个mtime过期的21-byte旧vector segment、保留current head segment，报告`objects_deleted=1, bytes_deleted=21, effective_grace=300`；6项`vector_gc`测试、GC CLI parser测试和全部DF target check通过。`bytes_deleted`=object store metadata size合计，不自动等同S3账单或设备块立即回收。

**仍未解决的释放边界**：balanced write path不跑GC；worker自动GC只preflight；同代run-replacement的retired段需要显式page sweep；current-generation mutation sidecars仍保留；已删除generation及staging则按既有retention/grace规则。one-shot能安全回收符合条件的过期/孤儿vector objects，但不是持续无人值守服务。若需要真正自动释放，须单独解决长锁下object I/O与Native锁顺序，当前目标禁止改Native因此不自动化。

保留流式构建、正确性/审计负结果与已修复空cluster anchor；无提交/推送。Round71 `.git` 清理只删被验证完成的benchmark `data/cache/fixture` 目录，保留所有结果和日志，累计释放约13.7GB；target/prototype archive保留。SHA256基线与退出码见 `.git/vector-maintenance/round71-streaming-incremental/`。


### 11. Round71 follow-up after the disk-pressure request (2026-11-26)

The `.git` pressure was completed-run generated Vortex input/cache data, not the active Cargo target. Exact-path receipts document 13.74GB decimal cleanup while preserving all result JSONL/log/config/cleanup evidence; current single profiling target remains. See [Round71 results](</home/zhibin/LakeSoul/.git/vector-maintenance/round71-streaming-incremental/RESULT.md>).

The explicit incremental suffix stream is retained **opt-in, default off**: 400k×512 reduced baseline-adjusted build HWM growth 46% (1655→893MiB) with 1.37% faster build; 200k×128 reduced it 11.7% but was 0.3% slower. Same encoded signatures and semantic tests; 100k×128 end-to-end drain improved only 0.37%, ANN index-only recall0.975 and exact/MOR1.0. Use only for measured high-memory/high-dimensional workloads, not a general latency default.

Responding to timely disk release, added explicit manual bounded `--gc-vector-index-pages --apply-vector-gc` CLI/cursor operation, not automatic worker I/O. Per invocation bounds pages/shards/object entries; effective grace >=300s; current references/pins/leases/staging retain through existing catalog GC. Isolated local-FS fixture reports and deletes one obsolete 21-byte vector `.seg`, retains current head. Full periodic physical GC remains deferred to avoid inherited Native-table/prefix lock wait amplification. Current-generation mutation sidecars remain unreclaimed; this change only cleans eligible old unreferenced Vector objects. This explicit page API is not called automatically; plan maintenance windows and inspect bytes/count reports.

## 12. Round72：drain 相位拆解、catch-up 阻塞修复与自动 compaction 死锁定位（2026-11-26）

完整数据与证据见 [PERF-FINDINGS.md](</home/zhibin/LakeSoul/.git/vector-maintenance/round72-auto-vector-gc/PERF-FINDINGS.md>)；自动 compaction 的覆盖去重方案见 [coverage-design.md](</home/zhibin/LakeSoul/.git/vector-maintenance/round72-auto-vector-gc/coverage-design.md>)。

1. **相位拆解**（100k×128，4 桶/nlist256，200×2000）：catch-up 1864–1879ms 中 insert 47% / publish 29% / read 15%；proof current 之后仍有 ~0.85s 尾巴，其中 consolidation 尝试 411–428ms 且 `deferred=4`。
2. **修复"持续写入下 catch-up 完全不可用"**：`acquire_snapshot_read_views` 的 frontier 精确相等检查使每次 catch-up 在 pin 阶段就失败（15/15），积压被推到最后一个 pass。新增 `SnapshotFrontier::AllowAdvance`（只允许前进、拒绝回退/缺失/乱序，其余检查不变），catch-up 改走新入口；严格入口行为不变并新增接受/拒绝矩阵单测。探针显示 catch-up 变为增量推进（7/22/…/172 批 suffix），drain 2732→2312ms、proofs-current 2130→1659ms。
3. **发布侧仍是完全追平的障碍**：`source partition version or UUID order changed before publication` 让剩余 8 次 catch-up 在 commit 时失败。该语义是 verified proof 的核心，必须连同查询侧 coverage 消费一起设计（允许落后但同源的 proof），本轮不改。
4. **自动 compaction 死锁定位**：catch-up 每个 dirty cluster 一个 delta 段，每段重复完整 suffix 覆盖列表（单次 pass ≈8.9MB），累计数十 MB 击穿 4MiB 元数据预算，consolidation 一律 `cut_conflict`，段数永不收敛。方案：commit 级 `covered_files`（含 birth_version）+ 段级列表可选 + 老 commit union 回退；单纯提高预算已实测无效并撤回。
5. **配置级收益**：worker `RAYON_NUM_THREADS` 2→8 使 insert −46%、catch-up −24%、drain −9%，写调用无回归（待 3 次交错复核后才作为推荐）。
6. **撤回项**：centroid 缓存（load 实测 2ms，无收益）、consolidation 预算放宽（无有效发布）、bucket 并发维持撤回。

尚未完成：发布侧 lag-proof 设计、覆盖去重落地、自动 compaction 收敛实测、GEMM/量化 insert 的进一步加速、drain ≤1s 验收。以上均需 ≥3 次交错同 binary 对照后才可宣称改善。

## 13. Round73：自动 compaction 空转修复（A/B 验证通过）

问题与根因：shard commit 描述符超出 worker 元数据预算时，consolidation 每轮仍会访问全部 shard、各花约 100ms 才判定超预算，然后 `deferred` 退出——这段空转正好落在 drain 窗口内（实测尾巴中位数 764.7ms），既拖慢追平也让队列保持 pending，属于典型的"自动调度空转"。

修复：`shard_page` 在服务端一并返回 `jsonb_array_length(segments)` 与 `octet_length(segments::text)+octet_length(header)`；超预算 shard 直接跳过并计入 `budget_skipped_shards`（不记 debt）。带可逆开关 `LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET=0`（恢复旧行为）。

同 binary、仅切环境变量、3 次交错 A/B：

| 指标（中位数） | 旧路径 | 新路径 | 变化 |
|---|---:|---:|---:|
| drain | 2505.3 ms | **1972.3 ms** | **−21.3%** |
| consolidation 尾巴 | 764.7 ms | **363.6 ms** | **−52.5%** |
| upsert P50 / P95 | 8.20 / 10.1 ms | 8.20 / 9.7 ms | 0 / −4% |

回归：`lakesoul-metadata` 50/50、`vector_gc` 15/15 全绿。已知代价：精确尺寸查询在 ~36MB 描述符的 shard 上约 106ms/页；`pg_column_size` 因 TOAST 压缩会漏判（实测尾巴反弹），故保留精确 `octet_length`——该开销应由 commit 级覆盖去重消除。

未完成（按优先级）：发布侧 lag-proof 设计、commit 级覆盖去重落地（解锁自动 compaction 真正收敛）、drain ≤1s 总目标、current base 失效行与同代 mutation 侧车回收。

## 14. Round74：commit 级覆盖列表（发布元数据降 99%，drain −37%）

把每个 delta 段重复的输入文件列表提升为**每 commit 一次的 `covered_files`**（`[{path, birth_version}]`，nullable，向量专属；`birth_version` 保留同 key 多副本的 rank 语义）。写入在 `commit_vector_build_inner` 推导覆盖并清空新段列表；读取端 skip-verification 与 rank 映射优先用 commit 覆盖，老 commit 继续段 union；pending-tail 仍基于 proof 的 `source_files`。迁移 `V4000008`，`meta_init.sql`/`CREATE_TABLES_SQL` 同步；不 backfill，text index 不受影响。

实测（3 次同 binary）：`max(octet_length(segments::text))` 9–36MB → **108KB**；commit 覆盖 8/8；drain 中位数 1972.3 → **1249.0 ms（−36.7%）**；ANN index-only 4/4 recall 0.975、exact/MOR 4/4 recall 1.0，与历史一致；upsert P50 持平（一次 P95 偏高待复核）。回归 metadata 50/50、vector_gc 15/15、streaming 3/3、upsert 4/4。

下一步：让 run-replacement 继承 cut 覆盖并清列表（否则 consolidation 生效后 bloat 部分回归），随后验证自动 compaction 在真实债务上真正收敛、以及 drain ≤1s。

## 15. Round75：run-replacement 覆盖继承 + 债务 fixture 的阻塞结论

run-replacement 现在继承 cut 的 commit 覆盖并在覆盖已知时清空段列表（provenance 仍逐段校验），避免 consolidation 发布时把重复覆盖列表写回。回归 metadata 50/50、vector_gc 15/15、datafusion 全 target 编译 0 error。

债务实测（真实 Vortex、阈值 2）显示 worker 只完成 1 次增量 delta 发布（每 shard = base + 1 delta），于是 `has_work` 正确判定无债务。根因是发布侧仍要求 proof 的 partition version/UUID 顺序完全等于当前 frontier：写入推进时增量发布几乎必失败，既不能持续发布小 delta，也不能自然积累段债务。**因此自动 compaction 的真实债务验收以 lag-proof 为前提**，下一轮先做该设计（允许落后但同源证明 + 查询侧 coverage 差集），再构造"多次写入-停顿"债务 fixture 验证收敛。

## 16. Round76：lag-proof 发布（默认关）+ 测量陷阱

新增 `SourceFrontier::{Exact, AllowLag}`：后台 catch-up 可发布"描述祖先 frontier"的 proof，但要求该版本 partition 行仍存在、snapshot UUID 完全一致、当前 frontier 不后退；head token 的 current_partition_version 取实时值，查询侧据此走 coverage 差集回退。开启后写入期即可增量发布（8 commit/shard、0 deferral），drain 中位 1005ms；但写尾延迟回归（P95 15.3ms、P99 24.6ms vs 10.1/13.7），故**默认关闭**（`LAKESOUL_VECTOR_LAGGING_PUBLICATION=1` opt-in）。

注意：本轮 lag 测量使用 checkpoints=0,100,200，而 round5 的 1249ms 基线是 0,200；中途 checkpoint 会让 worker 追平一次，两者不可直接比较。下一步固定 checkpoints、仅切 env 做 3 次交错 A/B，并考虑按时间/行数节流发布后再决定是否默认开启。

## 17. Round77：lag 开关固定 checkpoint A/B（未达门槛，默认关）

同 binary、仅切 env、checkpoints 0,200、3 次交错：drain 1155.5 → **970.3 ms（−16.0%，首次进入 ≤1s）**，但 upsert P95 9.90→16.80 ms、P99 13.60→23.20 ms（+70%），commits 8→24–28。预注册门槛"drain 改善且写尾不恶化"未达成，因此保持 `LAKESOUL_VECTOR_LAGGING_PUBLICATION` 默认关。下一步：给后台发布加节流（最小间隔/最小行数），把发布次数压到 3–4 次/shard，再复测；达标后才考虑默认开启。自动 compaction 的真实债务验收仍以该节流后的稳定发布节奏为前提。

## 18. Round78：节流点诊断与方法学更正

用现有 `--poll-millis` 做诊断（同 binary）：lag/poll50 = commits 28、drain 1237ms、P95 16.12；lag/poll150 = commits 24、drain **1412ms**、P95 **13.46**。提高轮询间隔能轻度改善写尾但**恶化 drain**（还比 strict 的 1156ms 差），所以轮询节奏不是正确的节流点；应对"后台发布准入"节流（每 shard 最小发布间隔/最小累积行数），而不影响最终追平节奏。

同时更正 round7 的结论：lag 的 drain 波动为 937–1472ms（跨会话 6 次），"970ms 首次进入 ≤1s"不成立，只是低值样本；≤1s 验收需要 ≥5 次交错并报告区间。lag 开关继续默认关。

## 19. Round79：发布准入节流（实现完成，150ms 空转）

新增 `LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS` 与重启安全的 `head_commit_age_millis()`，delta 构建前按 head commit 年龄准入；默认关闭，strict 路径不变。150ms 阈值实测 **throttled=0、commits 仍 28**：该负载每 shard 自然发布间隔约 240ms，阈值太低导致闸门从未触发（null result）。下一步用 `VECTOR_CATCHUP_THROTTLED` 作为前置断言，阈值取 400–600ms 或改用"最小累积行数"，先证明闸门生效再比较 P95；若仍压不回 ≤10ms，应转向"proof 事务/行锁竞争"假设。

## 20. Round80：节流 500ms 生效但假设被推翻（负结果）

lag=1、仅差 interval、3 次：commits 28→20–24、throttled 8–9，P95 17.19→14.57（仍远高于 strict 的 9.90），drain 反而 1222→**1587ms**（比 strict 1156 差）。结论：发布频率不是写尾回归主因（减少 30% 发布只换回 2.6ms），下一步应采样 worker 的对象存储 IO/CPU 与 PG 锁等待，而不是继续调阈值。lag 与节流保持默认关，strict 路径不受影响。

## 21. Round81：写尾回归归因到发布事务（决定性隔离实验）

lag=1 且 interval=2000ms（写入期零增量发布、throttled 44–48）时 P95 9.59 / P99 12.52，与 strict（9.90/13.60）一致；而 strict 模式仍会构建（只是发布失败），说明**构建不影响写尾，成本在发布事务**（mutation 对象 + catalog 事务 + proof/行锁）。结合 interval=500ms 时 20–24 次发布 → P95 14.57，可判定影响与"写入窗口内的发布次数"近似成正比。

可行区间：写入窗口内每 shard 发布 2–3 次（阈值约 600–700ms）应能把 P95 拉回 ~10ms，drain 期望 1.0–1.2s。下一步预注册实验：interval=600ms、≥5 次交错，门槛 P95 ≤10.5ms 且 drain 中位 ≤1200ms。

## 22. Round82：interval=600ms 验收（部分达标）

5×5 交错：drain 中位 1244→**966ms（−22.3%，区间 820–1735）**、P95 9.67→**11.76（+21.6%）**、P99 14.37→20.51、commits 8→20–24、throttled 8–12。预注册门槛（drain ≤1200 且 P95 ≤10.5）**drain 通过、P95 差 1.26ms**，因此不默认开启。相对无节流的 P95 +70%，600ms 节流把写尾代价压到 +21.6% 且保住 drain 收益。

下一步：interval=1000ms 再做 5 次交错，同一门槛；若仍不能同时满足，则把该能力作为默认关的文档化 opt-in（P95 +22% / drain −22%）交付并停止调参。

## 23. Round83：lag + interval=1000ms **通过预注册门槛**

5×5 交错：drain 中位 1216→**1111ms（−8.6%，区间收紧到 960–1168）**、P95 9.64→**10.09（+4.7%，门槛 ≤10.5 通过）**、P50 +0.8%、P99 13.82→18.21、commits 8→16、throttled 20–24。门槛（P95 ≤10.5 且 drain ≤1200）全部达成。

完整曲线（同负载同方法）：strict 9.64/1216 → 无节流 17.19/1222 → 600ms 11.76/966（820–1735）→ **1000ms 10.09/1111（960–1168）** → 2000ms 9.59/1940。

交付形态：保持默认关，作为文档化 opt-in profile（`LAKESOUL_VECTOR_LAGGING_PUBLICATION=1` + `LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS=1000`）；是否翻成默认值是可回退的独立产品决策，本轮不改默认。

## 24. Round84：真实债务下的自动 compaction——收敛成立但 drain 被摧毁

lag+1000ms 让写入期持续发布以自然积累债务，`--max-segments-per-cluster` 2 vs 8 对照（各 2 次）：

- thr=8（无债务）：16 commits、单 commit 最大 1008 段、consolidation 0 run、drain 1165 ms、P95 9.7、ANN 0.975。
- thr=2（有债务）：**760 段（−24.6%）**、997 commits、1957 个 run / 616 个有工作的 pass、ANN 0.975 不变，但 **drain 78.9–79.9 s（66×）**。

结论：合并收敛已被真实债务证实；但自动 compaction 在 drain 窗口内持续发布（997 个 commit）会反复打断"全桶 current + 队列 idle"的观测。下一项设计缺陷已定位：自动 compaction 必须与追平/写入互斥——(a) 追平或队列 pending 时暂停 consolidation 发布；(b) drain 判定忽略"不改 source proof 版本"的 consolidation commit；(c) 限制每 pass 合并量与发布次数。不得放宽 proof/lease/CAS。
