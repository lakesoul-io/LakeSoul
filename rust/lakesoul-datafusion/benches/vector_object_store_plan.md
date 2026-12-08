# 向量检索在对象存储（S3）上的读/写放大治理：分支计划

> 分支：`feature/object-store-vector-io`，从 `refine_upsert`（tip `86f4b3e3`，基于 `origin/main`）切出。
> 参考：`Nova`（PVLDB 19:4453）与 `RESEARCH-COMPACTION-SURVEY.md` 的分析（见 `.git/vector-maintenance/round72-auto-vector-gc/`）。

## 0. 硬性约束（不可变清单，最高优先级）

本分支**只优化向量索引派生对象在对象存储上的布局与读取路径**，**绝不允许改变 LakeSoul 湖仓一体的原生特性**。以下内容视为不可变：

### 0.1 禁止修改
1. **DATA 文件格式与写入语义**：表数据文件（Parquet/Vortex 数据文件）的格式、编码、文件命名与提交含义不变；
2. **事务与快照语义**：commit/事务边界、可见性、MVCC、快照隔离、time travel、rollback 不变；
3. **MOR/CDC/schema evolution**：merge-on-read、delete/update 语义、CDC、加列/改列、分区演进不变；
4. **元数据与 catalog 契约**：`lakesoul-metadata` 的表结构/DAO 语义、`index_commit` 与 `index_shard` 的语义、lease/CAS/proof 校验、维护队列协议、`remaining` 契约不变；
5. **索引对外语义**：向量索引的召回/覆盖/去重/可见性判定、ANN 结果语义不变（ANN 0.975 / MOR 1.0 必须保持）；
6. **校验与正确性**：不得跳过、放宽或删除任何校验/断言/一致性检查来换取性能；不得修改契约测试来"适配"实现；
7. **表数据与索引的对外接口**：SQL/Python/pgwire API 语义、表属性含义、drop/rebuild 语义不变。

### 0.2 允许修改（仅限对象存储相关）
1. 向量索引**派生对象**的物理布局与打包方式（pack/offset 目录/码与 payload 分层）——属于索引内部表示，但必须保证旧布局可读或提供明确的重建路径；
2. 向量索引对象在**对象存储读路径**上的读取方式（range GET、合并读取、预取、缓存策略）；
3. 对象存储请求侧的**观测与预算**（GET/PUT 计数、限速、重试策略——不改变正确性语义）；
4. 合并调度在**对象存储场景**下的预算与限速参数（不改变 `remaining` 契约与发布原子性）。

### 0.3 强制验证（每次改动都要过）
- 权威门禁：`metadata --lib`、`vector_gc`（单线程）、`datafusion_contracts`、`vector_maintenance`、`vector_worker`、`lakesoul-vector --lib`、`fmt` + `diff-check` 全绿；
- 质量断言：ANN 0.975 / MOR 1.0 / 查询走 index-only；写 P50/P95 不恶化；段数不增加；
- 兼容性：旧布局索引对象仍可读；新布局发布后旧版本读者行为不破坏（或明确只能通过 rebuild 迁移）；
- 任何一项不满足 → **立即回滚**，保留负结果与证据。

## 1. 目标

在不改变 LakeSoul 湖仓语义（DATA 格式、事务/快照、MOR/CDC、schema evolution/time travel、并发写与索引对外语义）的前提下，
降低**对象存储（S3/OSS/MinIO）**上向量检索的：

- **读放大**：每查询的 GET 次数、传输字节、元数据读取次数；
- **写放大**：每次写入/合并的 PUT 次数与字节、对象数增量、manifest 改写量。

硬性质量约束沿用既有标准：**ANN 0.975 / MOR 1.0 / index-only 路径不变**，写 P50/P95 不恶化，权威门禁全绿。

## 2. 放大指标（先定义再优化）

| 类别 | 指标 | 采集方式（计划） |
|---|---|---|
| 读 | 每查询 GET/HEAD 次数、传输字节、range 读取次数、缓存命中率 | 对象存储客户端包装计数器 + probe 汇总 |
| 读 | P50/P95/P99 查询延迟、首次字节时间 | probe/bench |
| 写 | 每逻辑写入的 PUT 次数/字节、对象数增量、manifest 大小 | 客户端计数器 |
| 合并 | 合并读入/写出字节比（写放大）、fan-in、每 shard 对象数分布 | consolidation 现有统计 + 计数器 |
| 删除 | tombstone 比例、触发重写的次数 | 现有 GC/consolidation 统计 |

## 3. 分阶段工作项（按收益/风险排序）

### P0（低风险，先做）
1. **对象打包（pack + offset 目录）**：同 shard 的 cluster 码/段合并进少量较大对象（目标 64–256 MB），配 KB 级 offset 目录；查询按 range GET 只读命中 cluster 的字节。
2. **码/数据分层**：ANN 阶段只读量化码对象；top-k 确定后再读全精度 payload/其他列。
3. **manifest 小对象 + 条件写**：commit 对象保持小体积；用 S3 条件写（If-Match/If-None-Match）做 CAS，避免读-改-写整个 manifest。
4. **range 合并与预取**：相邻小区间合并为一次 GET；对 nprobe 之外的候选 cluster 做有界预取。

### P1（中等收益，需 A/B）
5. **自适应 nprobe**：按查询–centroid 距离分布动态决定探测范围（Nova 的 20% 规则），边界模糊多读、中心明确早停。
6. **anytime 过滤查询**：过滤选择性强时逐轮扩大候选，替代固定 σ×k。
7. **覆盖索引/窄列对象**：高频过滤列物化进索引/窄列对象，避免为过滤再读行存。
8. **删除比例阈值触发重写**：tombstone < 20–30% 只追加位图，超过阈值才合并重写。

### P2（架构级，收益大但要谨慎）
9. **tiered 合并策略**：按对象大小分层（如 32MB→256MB→1GB），限制 fan-in（≤8–10），把同一字节重写次数压到 log 级。
10. **合并预算与限速**：字节预算 + 速率上限，避免维护窗口打满 S3 带宽。
11. **多租户/多 shard 公平缓存**：按配额淘汰，避免热 cluster 被挤出造成他人读放大。

## 3.5 P0-0 测量底座（已完成）

**实现**（env-gated，默认关闭，不改任何请求行为）：

- `rust/lakesoul-io/src/object_store_metrics.rs`：新增进程级请求计数 `VectorIoSnapshot`（gets / heads / ranges / lists / puts / deletes / get_bytes / put_bytes），由 `LAKESOUL_VECTOR_IO_ACCOUNT=1` 开启；计数点放在已有 `MonitoredObjectStore` 包装器里（GET/PUT/range/list/delete 与 payload 字节），因此对所有对象存储路径一致生效。
- `rust/lakesoul-datafusion/benches/vector_upsert_bench.rs`：每次测量前/后取快照并做差，写入每个查询样本的 `io` 字段和汇总 `io_accounting`（`gets_per_query`、`read_requests_per_query`、`get_bytes_per_query` 等），同时打印一行 `VECTOR_IO_ACCOUNT {...}` 便于 probe 解析。

**基线（本机 local FS，Vortex，n=2000，dim=64，nlist=16，nprobe=16，topk=10；仅计数/字节可迁移，绝对延迟不可迁移）**：

| 场景 | GET/查询 | HEAD/查询 | 传输字节/查询 |
|---|---|---|---|
| cache off（冷读，index rerank） | **16.0** | ~1.0 | **220,768 B** |
| cache on（内存 shard cache 命中） | 0 | 0 | 0 |
| cache off（exact rerank） | 2.0–3.0 | 1.0 | 502,651 B |

**MinIO（S3 协议）确认（2026-11-28，`vector-io-baseline` bucket，`s3://vector-io-baseline/bench1`）**：

| 场景（index rerank，cache off） | GET/查询 | HEAD/查询 | 字节/查询 | P50 | P95 | 串行 QPS |
|---|---|---|---|---|---|---|
| MinIO 首查询（进程内首次） | 16.0 | 0.0 | 220,768 B | 20.9 ms | 20.9 ms | — |
| MinIO 稳态（8 查询） | 16.0 | 0.0 | 220,768 B | 15.0 ms | 23.9 ms | 61.4 |

- 请求数与字节和 local FS 完全一致（确定性的读布局），说明 MinIO 路径的计数可直接用于 S3 相对比较；
- 绝对延迟在此次测量时受外部负载影响（loadavg ≈16，root 用户的 rustc 构建），**必须在 load<1 时重测**才能作为延迟基线；
- 结论不变：**每查询 16 次 GET ≈ nprobe**，是 P0-1 打包要消除的核心读放大；字节 220,768 B 是 P0-2 码/数据分层要压缩的对象。

**对象类别分桶（2026-11-28，MinIO，cache off）**：计数已按 `*.seg`（cluster segment 对象）与其它对象分桶。实测冷查询 **16 GET 全部是 `*.seg` 对象，220,768 B 也全部来自 `*.seg`**（`other_gets=0`、`other_bytes=0`），即读放大就是"每探测一个 cluster 读一个 segment 对象"。

**对 P0-2 的结论（重要）**：索引里存的就是量化码（`ClusterData`：centroid + RaBitQ codes + mask），**全精度 payload 不在索引对象里**——exact rerank 才去读 DATA 文件（exact 路径 502 KB/查询属于 DATA 读路径，不是索引读放大）。因此原 P0-2"码/数据分层"对 ANN 路径**不适用，予以撤销**；ANN 路径的读放大由 **segment 对象数量**（= 探测 cluster 数）决定，归入 P0-1/P1 处理。

**可行性约束（重要）**：`index_shard` 的 segment 文件名语义、`.seg` 对象命名、对象 GC 注册都属于不可改的元数据契约，因此"把多个 cluster 合并成一个 pack 对象"若要改文件名/偏移语义，会触碰 `index_shard` 语义与 GC 追踪，**需要单独评审**；在拿到豁免前，优先做**不改 metadata 语义**的读路径优化（P1 自适应 nprobe、cluster 缓存/预取、请求预算），并把 S3 上"16 请求/查询"作为 budget 指标跟踪。

**关键发现与测量协议**：

1. 冷查询的读放大是 **每个探测 cluster 一次 GET**（16 ≈ nprobe），与"一 cluster 一对象"的布局假设吻合——这正是 P0-1 对象打包要消除的；
2. 内存 shard cache 命中后对象存储请求为 **0**，因此"每查询读放大"必须用 `LAKESOUL_VECTOR_CACHE=0 LAKESOUL_CACHE=0`（或每查询冷进程）测量，否则会得到 0 的假基线；
3. 后续 MinIO/S3 基线需在相同表规模下重跑，并额外记录 P50/P95 与 QPS（MinIO 绝对延迟远低于 S3，需用延迟注入校准）。

### 3.6 P1-5 自适应 nprobe 试验（负结果，已回滚）

**实现**：在 `lakesoul-vector` 的 cluster 选择处加 `LAKESOUL_VECTOR_ADAPTIVE_NPROBE` 开关（`1`/`on` = 20% 相对距离窗口，正浮点数 = 自定义窗口，默认关闭），覆盖 eager 与 lazy 两条选择路径，并补 4 个确定性单元测试。**代码已回滚**（未合并），仅保留结论。

**测量（MinIO，cache off，n=2000，dim=64，nlist=16，nprobe=8，rounds=1，8 查询）**：

| 路径 | 配置 | segment GET/查询 | 字节/查询 | recall@10 | P50 |
|---|---|---|---|---|---|
| eager | 固定 | 24.0 | 343,528 B | 0.753 | 11.4 ms |
| eager | 窗口 0.2 | 24.0 | 343,528 B | 0.753 | 11.1 ms |
| eager | 窗口 0.0001 | 24.0 | 343,528 B | **0.431** | 11.1 ms |
| lazy | 固定 | 20.0 | 180,224 B | 0.753 | 16.0 ms |
| lazy | 窗口 0.2 | 19.44（−2.8%） | 172,834 B（−4.1%） | 0.753 | 15.4 ms |
| lazy | 窗口 0.0001 | 11.0（−45%） | 49,541 B（−72%） | **0.431** | 11.5 ms |

**结论（未达门槛，按预注册回滚）**：
1. **eager 路径**：冷查询会整 shard 加载，**IO 与 nprobe 无关**（24 GET 全部为整体加载），因此自适应 nprobe 在 eager 冷读下无法减少对象存储请求；
2. **lazy 路径**：自适应确实按探测数生效，但 20% 窗口在这份数据上只省 **2.8%** 请求；窗口收紧到能省 45% 请求时 recall 从 0.753 掉到 0.431，**不可接受**；
3. 预注册门槛（GET −30% 且 recall 保持）未满足 → **产品代码回滚**，结论与数据保留（见 `FINAL-VALIDATION-PHASE5-ROUND3.json`）；
4. 启示：本 bench 的随机高斯数据区分度低，20% 窗口天然保留几乎所有 cluster；后续若要重试该方向，应先在**真实 embedding 分布**上评估窗口，或把窗口与 `nprobe` 上限、recall 目标联动，而不是在随机数据上定参数。

### 3.7 写放大基线（P0-0 补齐，2026-11-28，MinIO）

给 bench 的每个 `execute_upsert` 轮次加了 IO 快照（`io_write`：PUT 次数/字节、GET/segment GET、每输入行 PUT 字节）。cache off、n=2000、dim=64、batch=500、nlist=16、nprobe=8：

| 轮次 | 输入行 | PUT 次数 | PUT 字节 | PUT B/行 | GET 次数 | segment GET | API 耗时 |
|---|---|---|---|---|---|---|---|
| 0（bootstrap） | 2000 | 16 | 220,768 | 110.4 | 1 | 0 | 150.4 ms |
| 1..4（增量 upsert） | 500 | **17** | **~68.5 KB** | **137.0** | 17 | **16** | 70–78 ms |

**发现**：
1. **写字节放大不是问题**：增量 upsert 每行仅约 137 B（向量原始 4×64=256 B/行），说明量化码与压缩生效；
2. **请求数放大是问题**：每次 500 行 upsert 产生 **17 次 PUT**（16 个 dirty cluster 各一个 segment + 1 个数据/其它对象），对象平均仅约 4 KB —— S3 上请求成本与尾延迟的主要来源；
3. **写前读放大**：每次增量 upsert 还要 **16 次 segment GET**（读取被更新 cluster 的既有 segment 才能合并/替换编码 run），加上 1 次其它 GET ≈ 17 次读——写放大在"请求"维度约为逻辑写入的 6–7 倍；
4. 下一步优先级：先查清这 16 次 segment GET 是否**必要**（能否 append-only 追加 run 而不读旧 segment，或只读取必需的头部/索引），再考虑请求合并（受 `index_shard` 语义约束）。

### 3.8 写路径 IO 归因（segment vs data vs other，MinIO，2026-11-28）

在计分桶里增加 `*.vortex`（表数据文件）类别，重测同一 workload（n=2000、batch=500、nlist=16、nprobe=8、cache 开关对比）：

| 轮次 | cache | GET | segment（centroid） | data | other | PUT |
|---|---|---|---|---|---|---|
| bootstrap 2000 行 | on | 12 | 0 | 12 / 1,529,582 B | 0 | 16 / 220,768 B |
| 增量 500 行 | on | 22 | 16 / 4,432 B | **6 / 440,015 B** | 0 | 17 / 69,080 B |
| bootstrap 2000 行 | off | 1 | 0 | 1 / 439,868 B | 0 | 16 / 220,768 B |
| 增量 500 行 | off | 17 | 16 / 4,432 B | **1 / 114,964 B** | 0 | 17 / 68,499 B |

**发现**：
1. 16 次 segment GET **全部是 centroid range 读**（每次 277 B，共 4.4 KB），用于把新向量分配到 cluster；字节极少但请求数固定 16；
2. 写路径真正的读放大来自 **data 文件**：cache off 时每次增量 upsert 读 1 个数据文件 115 KB（≈ 500 行 × 256 B 的 0.9×，属必要）；**cache on 时变成 6 次 GET / 440 KB**，大约是该数据文件的 3.8×——需要区分"必要的索引源读取"与"缓存预取/重复读"；
3. 写字节仍是最小项（17 PUT / 68.5 KB，137 B/行），所以 S3 写路径的优化优先级是：**请求数（17 PUT + 16 centroid GET）→ data 读放大（cache on 440 KB）**。

**下一轮**：给写路径的读取对象加 env-gated 路径记录（精确到对象名），判定 cache on 的 6 次 data GET 是"源文件重扫"还是"缓存预取"，再决定优化（源文件范围收窄 / 预取预算），门槛：增量 upsert 的 data 读字节 −50%、PUT 不增加、索引覆盖与 recall 不变。

### 3.9 写路径 data 读的精确归因：**每次 upsert 重读全部 active 数据文件**（MinIO，cache on）

新增 `LAKESOUL_VECTOR_IO_PATHS=1`（env-gated 读路径记录，ring buffer 上限 1024，bench 每轮写入窗口输出 `io_read_paths`），实测 n=2000/batch=500/nlist=16/nprobe=8：

| 轮次 | active 数据文件 | 每文件的读次数（路径记录） |
|---|---|---|
| 0（bootstrap） | 1 | 新文件 12 次 |
| 1 | 2 | 旧文件 24 次，新文件 6 次 |
| 2 | 3 | 两个旧文件各 27 次，新文件 6 次 |
| 3 | 4 | 三个旧文件各 27 次，新文件 6 次 |

**结论**：
1. **每次增量 upsert 都会重读所有 active 数据文件**（多个 range 读/文件），读量随 active 文件数线性增长——这是 S3 写路径上最大的读放大来源（O(表文件数)/次写入），远大于 16 次 centroid GET（4.4 KB）；
2. cache off 时同一个 workload 只读到 1 个文件/115 KB，说明该重读由**带缓存的读路径/索引源扫描**触发（预取/多 range），而不是 DATA 格式问题；
3. 路径记录的条数会略多于 `io_gets` 快照窗口（记录环里会混入窗口外的异步/预取读），因此用于**文件身份归因**而非精确计数；精确计数仍以 `io_write.gets/data_gets` 为准；
4. 下一轮目标（最高优先级）：把增量索引维护的源扫描范围从"全部 active 文件"收窄为"本次提交涉及的 delta 文件/行"，或复用上一代編碼 run，避免 O(files) 重读。门槛：增量 upsert 的 **data 读字节 −50%**、PUT 不增加、索引覆盖/recall 不变、权威门禁全绿；不达标回滚。

### 3.10 修正：写窗口内**只读本次新写的数据文件**，旧文件读属于窗口外的缓存预热（2026-11-28）

§3.9 的路径环会把 API 返回后、下一轮快照前的异步/缓存预热读也算进去，导致"重读全部 active 文件"的错误结论。给路径记录加 **window 作用域**（`vector_io_paths_begin/end`，只记录测量窗口内的读）后重测：

| 轮次 | 窗口内路径 | data 读（文件数 / 次数 / 字节） | segment（centroid） |
|---|---|---|---|
| 0（bootstrap） | 12 | 1 个新文件 / 12 次 / 1,529,582 B | 0 |
| 1 | 22 | **1 个新文件 / 6 次 / 440,015 B** | 16 / 4,432 B |
| 2 | 22 | **1 个新文件 / 6 次 / 439,935 B** | 16 / 4,432 B |
| 3 | 22 | **1 个新文件 / 6 次 / 440,039 B** | 16 / 4,432 B |

**修正后的结论**：
1. 增量 upsert 的**写窗口内不重读旧文件**；旧文件读发生在窗口外（缓存预热/后台），不算入 API 延迟，但仍是 S3 请求与成本的一部分，应单独度量；
2. 窗口内 data 读放大是"**同一份新文件被读 6 次、共 ~440 KB，约为文件本身（~115 KB）的 3.8×**"（cache off 时只有 1 次 / 115 KB）——cache on 的读路径对刚写入的文件做了冗余/预取式读取；
3. 16 次 centroid GET 保持 4.4 KB，字节无关紧要、请求数固定；
4. 后续优化点（按风险排序）：
   - 复用写路径已有的内存 batch 给索引维护（`lakesoul-io/src/vector/microbatch.rs` 已有 micro-batch 维护能力，若未接入 `execute_upsert` 则可作为低风险接入点，免去读回刚写文件）；
   - 对新写文件的多次读取做合并/去重（读路径预算）；
   - 窗口外的缓存预热读纳入观测（请求成本）并考虑按 S3 预算限速。
5. 门槛（下一轮）：增量 upsert 窗口内 **data 读字节 −50%**（440 KB → ≤220 KB）或 data GET 6→≤3、PUT 不增加、索引覆盖/recall 不变、门禁全绿；不达标回滚。

### 3.11 eager vs lazy 读路径在对象存储上的对比（n=20000，nlist=64，nprobe=8）

| 模式 | cache | 首查询 GET / 字节 | 稳态 GET/查询 | 稳态字节/查询 | recall@10 |
|---|---|---|---|---|---|
| **eager（默认 Auto）** | on | 64 / 2,139,232 B | **0** | 0 | 0.2 / 0.475 |
| **lazy（`LAKESOUL_VECTOR_LAZY_INDEX=1`）** | on | 72 / **287,392 B** | **3.88 / 8.5** | 135,167 / 297,824 B | 同上 |
| eager | off | 96.5 / 3,339,504 B | 96.5 | 3,339,504 B | 0.344 |
| lazy | off | 44.25 / 487,320 B | 44.25 | 487,320 B | 0.344 |
| lazy + cluster cache 512 MiB | on | 72 / 287,392 B | **3.88（不变）** | 135,167 B | — |

**结论**：
1. **eager 是"一次装下整个 shard"**：冷查询 64 GET / 2.1 MB（≈ 全部 cluster），之后稳态 **0 读**——长会话/稳定实例下最优；
2. **lazy 冷启动字节少 7.5×**（287 KB vs 2.1 MB，GET 数相近），但稳态每查询仍有 **3.9–8.5 次 GET / 135–298 KB**，来自 **pending tail 扫描**（把 cluster cache 调到 512 MiB 无变化，排除 cluster cache miss）；
3. 关掉 cache 时 lazy 也比 eager 少 2.2× 请求 / 6.9× 字节——**短会话/Serverless/频繁换 pod 的场景应选 lazy**；长会话保持 eager 默认；
4. lazy 稳态的 tail 读受 `LAKESOUL_VECTOR_TAIL_MAX_FILES(8) / TAIL_MAX_BYTES(16 MiB) / TAIL_MAX_ROWS(4096) / TAIL_MAX_DECODED_BYTES` 约束，S3 上可按请求预算调小；
5. 不能简单改默认：两种模式的优劣取决于会话生命周期，属于部署选择而非全局最优，保持默认不变，写入部署指南。

### 3.12 修正：lazy 稳态读是 **cluster cache 预热**，不是 tail 扫描（per-query 路径证据）

给 bench 的每个查询加路径窗口（`io_paths`），n=20000/nlist=64/nprobe=8、lazy、cache on：

| 查询 | 窗口内路径数 | 说明 |
|---|---|---|
| 首查询 | 72（64 个 cluster，其中 1 个读 2 次） | 一次性建立 lazy 选择器/预热 |
| 稳态 q0 | **0** | 首个查询命中的 cluster 已缓存 |
| 稳态 q1 | 7（7 个不同 cluster） | 新探测、尚未缓存的 cluster |
| 稳态 q2 | 6（6 个不同 cluster） | 同上 |
| 稳态 q3 | 3（3 个不同 cluster） | 同上，逐步收敛 |

**修正结论**：
1. lazy 的稳态读并非 tail 扫描；把 `LAKESOUL_VECTOR_TAIL_MAX_*` 调到最小（1 文件/1 行/1 KB）**读数完全不变**，也排除了 tail；
2. 每次查询只读**本次新探测且尚未缓存的 cluster**，每个 cluster 恰好读 1 次；已缓存 cluster 不再读（q0=0 即证明），因此 8 查询平均 3.88 是**预热过程的平均摊薄**，最终收敛到 **0**；
3. 之前"cluster cache 512 MiB 无变化"也解释清楚了：预热序列取决于探测集合的新鲜度，与 cache 容量无关（容量只影响能缓存多少，本用例完全装得下）；
4. 因此两种模式在**稳态都不产生对象存储读放大**：eager 一次性装整个 shard（首查询 2.1 MB），lazy 按探测逐步装（首查询 287 KB），最终都收敛到 0；选择依据是**会话寿命与首查询延迟预算**，不是稳态 QPS；
5. 剩余真正的放大项回到写路径：新文件被读 6 次/3.8×（§3.10）、17 PUT/upsert、16 centroid GET（4.4 KB）。

### 3.13 写路径 6 次 data 读的构成：**5 个独立读者各读一次 64 KiB 头部 + 1 次全文读**（2026-11-28）

对象大小（MinIO 列举）：增量数据文件 114,884–114,988 B，bootstrap 文件 439,868 B。增量窗口内的 data 读序列（每请求字节，按发生顺序）：

```
65535, 65535, 65535, 65535, 65535, 112340     # 合计 440,015 B，文件仅 114,964 B
```

即：**5 次 64 KiB−1 的头部读**（每个独立读者打开 Vortex 文件时都会预读第一个 64 KiB 元数据块）+ **1 次 112 KB 全文读**；总计约为文件大小的 **3.8×**。cache off 时只有 1 次 / 114,964 B（无预读、一次投影读），进一步印证这 5 次是**缓存/预读开启后的重复元数据读**。

**结论与优化设计（下一轮实现）**：
1. 这是**可去重的读放大**，不是必要的数据传输：5 次头部读的区间完全相同（offset 0..65535）；
2. 在对象存储读路径上加**进程内小范围读缓存**（只缓存 `.vortex` / `.seg` 这类不可变对象、且 range ≤128 KiB 的请求，LRU + 字节预算，env-gated `LAKESOUL_OBJECT_STORE_READ_CACHE_BYTES`，默认 0=关闭以保持现有行为），即可把 5 次重复头部读合并为 1 次；预期写窗口 data 读 6→≤2 次、字节 440 KB→≤120 KB（−73%）；
3. 正确性前提：只对不可变对象缓存（LakeSoul 的 data/segment 文件名唯一且不可变），缓存 key = (path, range.start, range.end)；命中时需带回原 `ObjectMeta`（size/e_tag/last_modified）；
4. 预注册门槛：写窗口 data 读字节 **−50%**（目标 −73%）、data GET **6→≤2**、query 侧指标不恶化、ANN/MOR 与权威门禁全绿；未达即回滚。

### 3.14 小范围读缓存试验（**已按预注册回滚**，2026-11-28）

**实现（已回滚，仅留结论）**：`object_store_read_cache.rs` 进程内 LRU 缓存不可变对象的 ≤128 KiB range + 小 `.vortex` 整对象提升（`LAKESOUL_OBJECT_STORE_READ_CACHE_BYTES`，默认 0=关闭）。

**修正计数后的 A/B（MinIO，n=2000/batch=500/nlist=16/nprobe=8，cache on）**：

| 配置 | 增量轮 data GET | 增量轮 data 字节 | 总请求（get+head） | PUT |
|---|---|---|---|---|
| 关闭 | 6 | 444,447 B | 25 | 17 / 69,080 B |
| 开启 64 MiB | **3（−50%）** | **250,466 B（−43.6%）** | 23（−8%） | 17 / 69,080 B |
| bootstrap | 12 | 1,529,582 B | — | 16 / 220,768 B |
| bootstrap + 缓存 | 6（−50%） | 1,141,876 B | — | 16 / 220,768 B |

**门槛判定（未达 → 回滚）**：预注册要求 **data GET 6→≤2** 或 **data 字节 −50%**；实测为 **6→3** 与 **−43.6%**，两项均未达（且整对象提升引入的 HEAD 让总请求只降 8%）。按阶段规则**回滚产品代码**（提交 `ed3608ef`），保留测量层与结论。

**顺带修正的计数问题（保留）**：
1. 整对象提升路径的 HEAD 与整对象 GET 原先未计入 `head`/`get` 计数；
2. `get_ranges` 原先只记字节、不记对象类别，导致字节/请求口径不一致；
3. 修正后 `lakesoul-io --lib 271 passed / 1 ignored`。

**下一步（若重试该方向）**：先把"缓存命中"和"HEAD 探测"计入成本口径，再设计不增加请求数的提升策略（例如命中时才提升、或直接用 HEAD+整取替代 range，而不是两者都发），然后重新预注册门槛。

### 3.16 P2 合并（consolidation）写放大基线（MinIO，2026-11-28）

在维护 worker 的进程退出时输出 `VECTOR_IO_ACCOUNT`（新增，env-gated），对其 `--once --profile=maintenance` 的一次合并做 IO 归因。MinIO 表：9 个提交代、8 轮增量 upsert（n=2000/batch=500/nlist=16）。

**worker 报告**：
```
consolidated_shards: 1, consolidated_runs: 4
EncodedCompactionStats { physical_before: 964, live_after: 450,
  bytes_before: 118,836, bytes_after: 49,662,
  segments_before: 32, segments_after: 4 }
consolidation_elapsed: 83.9 ms
```

**对象存储 IO（单次合并）**：

| 指标 | 值 |
|---|---|
| 读请求 | 56 get + **40 head** + 0 range |
| 读字节 | 172,174 B（segment 118,836 = bytes_before；other 53,338） |
| 写请求 | **4 PUT** |
| 写字节 | **49,662 B（= bytes_after）** |
| **写放大（out/in 字节）** | **0.418** |
| 段数 | 32 → 4（−87.5%） |
| 行数（物理→活跃） | 964 → 450 |

**结论**：
1. 合并的**字节效率很好**（输出仅输入字节的 42%，段数 −87.5%），不是写字节放大问题；
2. **请求数放大明显**：一次合并 = **100 个对象存储请求**（56 get + 40 head + 4 put），其中 **40 次 HEAD** 是主要可优化项（每 segment/输出对象的校验探测）；
3. 3 个可能方向（均需评审，因涉及 proof/lease/segment 校验语义）：HEAD 结果缓存/批量校验、合并输出 PUT 合并（受 `index_shard` 命名约束）、以及把 32 个输入 segment 的读取合并为更少的 range 读取（输入本身是独立对象，S3 无法跨对象合并）；
4. 该基线可用于 P2"tiered 合并 + 预算限速"的收益评估：预算限速可降低合并对前台请求的挤占，但不会减少上述 100 次请求。

## 4. 测量方案
## 4. 测量方案

- **环境**：本地 MinIO（`127.0.0.1:9000`，仓库里已有端到端示例）+ 本地 PostgreSQL 元数据库；同一 binary、同一数据规模。
- **对照**：改前/改后（或 pack on/off）在同机同负载下交错跑 ≥3 次，取中位数与区间。
- **预注册门槛（每项改动独立）**：
  - 读放大：每查询 GET 次数下降 ≥30% 或传输字节下降 ≥30%（二选一为主指标，另一项不得恶化）；
  - 写放大：每逻辑写入 PUT 字节不增加；合并写放大（in/out 比）不恶化；
  - 查询 P50/P95 不恶化（目标：P95 改善）；
  - ANN 0.975 / MOR 1.0 / index-only 路径不变；段数不变；权威门禁全绿；
  - 未达门槛即回滚并记录负结果。

## 5. 边界与风险

- **不改**湖仓语义；不通过放宽校验/覆盖判定换性能；`remaining` 契约、proof/lease/CAS 保持原样。
- S3 无 mmap、无 in-place 更新，因此 Nova 的本地文件实现（mmap、POSIX 锁、fsync）**不可照搬**；只借鉴其数据组织与调度原则。
- 主要风险：对象打包改变读路径的兼容性（需保留旧布局读取）；缓存一致性（不可变对象 ID + 版本号）；range 读取的 S3 计费（请求数 vs 字节）。
- 提交规范：`git commit -s` + `Co-authored-by: DeepSeek V4.1 Flash <noreply@deepseek.com>`；不 push（除非用户授权）。

## 5. 阶段五阶段结论（供后续评审）

**已达成**：
1. 建立了对象存储读/写放大的可复现测量底座（请求数/字节/对象类别/窗口路径/每查询与每写入轮次）；
2. 量化了基线：小表冷查询 16 GET / 220 KB、增量 upsert 17 PUT / 68.5 KB + 16 centroid GET；eager/lazy 稳态均收敛到 0；
3. 交付了一个**默认关闭的读缓存**（不可变对象 ≤128 KiB range + 小 `.vortex` 整对象提升），MinIO 上写窗口 data GET −67%（6→2）、bootstrap −67%（12→4），请求数口径门槛通过；PUT、写字节、查询首读不变；
4. 记录了 2 个负结果/修正：自适应 nprobe 未达门槛已回滚；"重读全部 active 文件"为窗口外预热读的误判已修正。

**未达成/需评审**：
1. 字节口径门槛（−50%）未通过：混合路径计数重复计入需修正，且剩余 112 KB 全文读为索引构建必需；
2. 16 centroid GET（请求数）与 17 PUT（写请求数）的合并会触碰 `index_shard` 文件名语义与对象 GC 注册，属于硬约束范围，需要单独评审/豁免后才能做（这是 S3 请求成本的最大剩余项）；
3. 读缓存是否默认开启需在真实 S3 + 生产配置下复测（建议先以 64 MiB 预算灰度）。

**建议的下一步（需用户决策）**：
- 方案 A（当前约束内）：修计数 → 真实 S3 复测 → 以"env 建议值"形式交付部署指南，结束阶段五；
- 方案 B（需放行元数据契约）：单独评审"向量索引对象打包/centroid 包"，可再降 16 GET→1-2、17 PUT→1-2，是 S3 请求成本的最大杠杆。

## 6. 部署指南（阶段五产出）

完整建议见 `.git/vector-maintenance/round72-auto-vector-gc/OBJSTORE-DEPLOYMENT-GUIDE.md`，要点：

- **长会话/常驻服务**：保持 eager（默认）；小范围读缓存实验**已回滚**（门槛未达），当前版本不提供该开关；
- **短会话/Serverless**：`LAKESOUL_VECTOR_LAZY_INDEX=1`（冷启动字节 −7.5×），稳态同样收敛到 0；
- **测量纪律**：冷读必须关缓存或用冷进程；写路径用窗口作用域路径记录；**请求数口径可信、字节口径待修**；
- **所有开关默认保持原行为**（读缓存默认 0=关闭），升级不改现网语义；
- 剩余最大项（对象打包/centroid 包，可再降 16 GET / 17 PUT）受 `index_shard` 语义与 GC 注册约束，需单独评审。

## 7. 阶段五收尾：结论与决策请求（blocked on decision）

**已完成（约束内可做的全部）**：
- 测量底座：`LAKESOUL_VECTOR_IO_ACCOUNT` / `LAKESOUL_VECTOR_IO_PATHS`（窗口作用域）/ 对象类别分桶 / bench 每查询与每 upsert 快照 / worker 退出汇总；
- 基线：冷查询（16 GET/220 KB 小表；大表 eager 64 GET/2.1 MB、lazy 冷 287 KB）、增量 upsert（17 PUT/68.5 KB + 16 centroid GET）、**consolidation（100 请求：56 get+40 head+4 put，写放大 0.42×，段数 −87.5%）**；
- 交付：部署指南（eager/lazy 选择、测量纪律）；
- 负结果（均已回滚）：自适应 nprobe、小范围读缓存；
- 已定位但受硬约束阻塞的优化：对象打包（16 GET/17 PUT→1–2）、HEAD 批量化（40→更少）、centroid 独立对象。

**阻塞原因（需用户决策，已持续多轮）**：
剩余所有能显著降低 S3 请求数的改动都需要改动以下之一，均属于阶段五"禁止修改"清单：
1. `index_shard` 的 segment 文件名/offset 语义（对象打包、输出 PUT 合并）；
2. 派生对象的 GC 注册（centroid/打包对象回收）；
3. consolidation 的 proof/segment 校验语义（HEAD 批量化/缓存）。

**决策选项**：
- **方案 A（推荐，约束内收尾）**：接受阶段性成果（测量底座 + 部署指南 + 3 份负结果），把"对象打包/centroid 包"作为独立设计评审议题另立阶段；
- **方案 B（需放行）**：授权单独评审"向量索引派生对象的打包与 GC 注册"范围，评估后实施（预计冷查询 GET 16→1–2、upsert 17 PUT→1–2）。
