# 向量索引 Cluster 局部维护：split / merge、边界 reassign 与 selector 版本化设计

本文承接 `vector_maintenance_design.md` 的范围边界：LakeSoul 原生表数据、事务、MOR/merge、CDC、schema 演进、快照/time travel、多引擎协议与原始数据 compaction 均不改变；只改向量模块、向量专属元数据和向量查询规划。四条不变式决定了下面的发布模型：对象存储不可变、查询侧 merge-on-read、catalog 用单个 PostgreSQL 事务发布、向量索引是可重建派生结构。

文中路径与行为均取自 `feature/main-merged` 当前代码；与既有描述不一致处以代码为准，集中在 §2.4。

## 1. 目标与非目标

目标：在**单个 shard（partition × bucket × 向量列）内部只重写受影响的 cluster**，修复持续 upsert 造成的两类退化：

- **cluster 大小失衡**：热 cluster 的活跃行数远高于 `rows/nlist`，查询命中它的代价与尾延迟上升；
- **centroid 漂移**：新数据分布偏移后，旧 centroid 不再代表簇内向量，边界上出现大量"应属邻居簇"的向量，`nprobe` 内召回率下降。

手段是三种 cluster 级操作：`split`（一个簇拆成两个新 centroid）、`merge`（一个簇并入最近邻簇）、`reassign`（把边界向量改配到邻居簇，不改 centroid）。三者都不触发全 shard rebuild，不改 `IndexHeader` 的码本参数（dim/padded_dim/metric/total_bits/rotator），也不改原生数据事务与表数据。

非目标：

- 不改变原生数据文件、`partition_info`、快照和 time travel；不删除或改写 LakeSoul 原始数据对象。
- 不替代全量 rebuild：nlist 上限、centroid 全集重新训练、码本/量化参数变化、cluster id 压缩，仍然走 `rebuild_vector_index`（`vector_index.rs:1541`，`CommitMode::Rebuild` + epoch bump）。
- 不做规划器、JVM 或 pgwire 协议层改造；新布局只通过 catalog 字段表达，旧读者继续按"未知即回退"处理。
- 首版只支持单向量列、PK 可定位（`VectorBlockSource` 可用）的表；不支持的格式 fail-closed 为 defer，绝不发布近似重编码。

## 2. 现状（以代码为准）

### 2.1 bounded run consolidation 已覆盖什么

`vector_consolidation.rs::consolidate_claimed_vector_runs`（第 241 行）在一个 `CONSOLIDATE` claim 内对单个 shard 做有界处理：

1. 从 catalog 取最新 commit 作为 cut，校验 source proof、table guard、index epoch 与 codebook（第 950–983 行）；
2. 用 `acquire_pinned_read_views` 对**精确 commit id** 加读租约（第 985–998 行，`index_read_lease`，TTL 120s，见 `index_read_lease.rs:22`）；
3. 选择某 cluster 中至少两段 delta 连续 run，调用 `lakesoul_vector::compaction::compact_encoded_run`（`compaction.rs:247` 起）：只重排量化码/因子、保持 centroid 与 header 不变，把存活行 birth 提升到 `cut.version`，masked 行丢弃，输出段 version 取被选中段的最大 version；
4. 输出写到 `_builds/<lease_token>-<uuid>/` 并由 `register_index_staging` 登记（第 419–443 行）；
5. 用 `IndexCatalog::commit_vector_run_replacement`（`index_catalog.rs:1692`）在**同一 generation 内 version+1** 原子发布：prefix 锁 + `table_info` FOR SHARE + claim 校验 + 精确 cut pin 校验 + staging 登记校验，只替换被选中的 run，保留并发 tail、mutation chain 和 `covered_files`，并沿 `record_derived_source_from_current` 复制 cut 的 proof（codebook_id 必须相同）；
6. 发布成功后 `invalidate_snapshot_prefix` 清读者快照缓存。

因此：**delta 段数、编码冗余和 tombstone 堆积**已经可以本地消化；cluster 数量、centroid 和向量归属完全没有变化。

### 2.2 split / merge / reassign 未覆盖什么

- `ClusterIndexStat`（`index_catalog.rs:298`）只统计每簇 `base_vectors/delta_vectors`，auto rebuild 只在**任一簇 delta 比 > `max_delta_ratio`** 时重建**整个 shard**（`vector_index.rs:1254–1293`）；簇失衡与 centroid 漂移仍只能靠全量 rebuild 解决。
- 没有"cluster 布局"这一概念：centroid 集合、cluster id 到向量集合的映射、nlist 值都不在任何 commit 元数据里。
- `IndexHeader`（`segment.rs:701`）只有 `dim/padded_dim/metric/rotator_type/rotator_data/ex_bits/total_bits/key_kind`，**不含 nlist 或 centroid 指纹**；因此"centroid 变了"无法从 header 判断，现有 header 相等性校验也不会拦住它。
- 增量 builder 的 `IvfRabitqBuilder::load`（`ivf/builder.rs:289`）要求 segment 的 cluster id 从 0 连续（第 296–310 行），删掉一个 cluster id 会直接报 `cluster ids are not contiguous from zero`；merge 若让 id 出现空洞，所有后续增量写入都会失败。

### 2.3 当前 selector / header / catalog 的限制

- selector 是**固定路径** `selector_v1.bin`（`segment.rs:1296`），`write_selector` 直接 `put` 覆盖（第 1359–1377 行），`read_selector` 按路径读（第 1380 行），失败仅 best-effort。
- 读路径在 `LazyIvfIndex::open`（`lazy.rs:228`）里按固定路径读 selector，唯一的防错是 `entries.len() == entry_list.len()`（第 253–260 行）；这里**只比数量、不比 centroid 内容**。同 nlist 而 centroid 变化时，读者会拿到形状正确但内容过期的 selector 去选 probe 簇 —— 不报错，只静默掉召回。eager 增量路径同样只按"数量/位置"判断 selector 是否可用（`ivf/builder.rs:314–325`）。
- selector 字节缓存的 key 是对象路径（`segment.rs:478–497`），覆盖写同一个 `selector_v1.bin` 后，任何进程（尤其长驻读者和 builder）可能继续命中旧字节，无法按 commit 失效。
- `index_commit` 没有 selector/layout 列（DDL 见 `script/meta_init.sql:373`）；读租约只 pin `(generation, version, commit_id)`。`IndexCommitView` 也没有布局字段。
- mutation 记录是**纯 key→revision**，不含 cluster 信息（`mutation.rs:1–6`），`is_valid(key, birth)` 全局生效（第 111–116 行）。这决定边界迁移必须走"新副本 birth ≥ mutation revision"的既有 upsert 语义，不能"只 mask 源簇那一条"。
- 生产 GC 只删除 `cluster_*`/`pack_*.seg`（`vector_gc_engine.rs:86`、`vector_index.rs:369`），`selector_v1.bin` 既不进 retained 集合也不被清理：现状是"不删也不管"，新增版本化 selector 必须同时补保留与回收。

### 2.4 与任务描述不一致之处（以代码为准）

- `--bounded-consolidation` 在 base config 中默认 `false`（`bin/lakesoul-vector-maintenance.rs:171`），但 `--profile maintenance` preset 会把它置为 `true`（`vector_worker.rs:92`）；"默认关闭"只对不带 profile 的调用成立。
- selector 现在**没有**按 commit pin：读者 pin 的是 commit，selector 却按固定路径读取，二者可能不同代。这正是 §3.4 要修的核心问题。
- `commit_vector_run_replacement` 已保留并发 tail（`replace_vector_runs`，`index_catalog.rs:2176`）；split/merge 不能简单沿用，因为被改写 cluster 的新 tail 段是用旧 centroid 编码的，必须拒绝而不是保留。

## 3. split / merge 设计

### 3.1 触发指标

每轮从当前 `IndexCommitView` 与 mutation 统计（不读数据文件）算出候选，沿用 `ConsolidationWatermark` 的风格做成显式阈值：

| 指标 | 计算 | 默认阈值（待实测） | 用途 |
|---|---|---|---|
| `occupancy_c` | 簇 c 的物理行数 / `target`，`target = ceil(R_shard / nlist)` | `split > 4.0`，`merge < 0.25` | split/merge 主触发 |
| `delta_ratio_c` | `delta_vectors/base_vectors`（已有 `ClusterIndexStat`） | `> max_delta_ratio`（复用配置） | 优先本地处理而非 rebuild |
| `boundary_ratio_c` | 满足 §3.3 NPA 必要条件的行占比（对簇 payload 做有界采样，用 `reconstruct_packed_vector` 近似距离） | `> 0.15` | 决定是否跑 reassign |
| `drift_c` | `||mean(v) − centroid_c|| / mean_intra_distance`，同样采样近似 | `> 0.30` | 触发 centroid 刷新/split |
| `nlist_cap` | `nlist >= cap`（如配置值 4×） | 命中则强制 rebuild | 防止 split 无限增长 |

说明：`ClusterIndexStat` 的行数是物理行数，masked 行未扣除；对 split 它只是上界（可接受），对 merge 必须在任务内读 mutation 状态算出精确活跃行数后再决定是否发布。触发阶段绝不读数据文件，所有近似只影响"是否发起任务"，不影响发布内容。

### 3.2 输入：经 PK locator 读原始 float 向量

split/reassign 必须重新编码，编码必须基于**原始 float 向量**（RaBitQ 码是相对 centroid 的残差，换 centroid 后旧码不可复用）。输入来源固定为数据文件，而不是反量化：

1. 用 cut 的 commit 级 `covered_files`（`CoveredDataFile { path, birth_version }`）枚举该 shard 覆盖的数据文件；
2. 对每个文件用 `pk_locator::VectorBlockSource::open_cached` 打开（`pk_locator.rs:3889`）：它复用 LakeSoul 的 per-file PK 索引与解码 block 缓存；
3. 用 `take_multi_file_ranked(sources, ranks, keys)`（`pk_locator.rs:4221`）按 `covered_files.birth_version` 作为 rank，一次取回"merge-on-read 可见版本"的原始 float 向量；rank 相同视为版本歧义，调用返回 `None`；
4. 任一步返回 `None`（不支持格式、有 row_ids 索引、`LAKESOUL_VECTOR_CACHE` 关闭导致不可用、歧义）→ **defer 整个任务**，绝不回退到反量化或近似向量发布。

成本上界（写成任务预算，超限直接 skip 而不是无限重试）：

- 受影响簇活跃行 `R_c <= 65_536`、原始向量输入 `≤ 32 MiB`；
- 邻居边界候选 `N_c <= 8_192` 行；
- 覆盖数据文件 `≤ 64` 个；
- mutation 链 `≤ 4_096` 条且序列化 `≤ 8 MiB`；
- 单次发布编辑的 cluster 数 `≤ 4`（同一 layout 版本内合并成一次提交，摊薄 PG 与 selector 写）。

### 3.3 算法

**split（balanced 2-means）**：对簇 c 的活跃行做 2-means，要求 split 平衡度 `min(size)/max(size) >= 0.4`（即两边各约落在 `[0.29, 0.71]`）：

1. 初始化：取 c 与最近邻簇 centroid 的中点方向作为切分方向，投影后取中位数分两半；或取距离最远的两点。两者取初始 SSE 更小者；
2. 只跑 `T ≤ 8` 轮 Lloyd，每轮按距离分配后检查容量约束；超出则把超出侧最远的行按"到两中心距离差最小"移回，迭代至满足或放弃；
3. 收敛后要求 `D(centroid_1, centroid_2) >= ε·mean_intra_distance`（否则 split 无意义，回到 merge/reassign 或 rebuild）；
4. 新 chunk 的编码用 `IvfRabitqIndex::train_with_clusters`（`ivf/mod.rs:729`）的思路：传入两中心与预计算 assignment，复用现有 rotator/quantizer 对受影响行重编码；
5. cluster id 分配：保留旧 id 给较大的子簇，新 id 取当前 `max_cluster_id + 1`（保持 eager 加载的"从 0 连续"前提）；`nlist += 1` 记入 layout。

**merge（并入最近 centroid）**：源簇 s 的活跃行并入目标簇 `a = argmin_{B≠s} D(c_s, c_B)`。

- 目标 centroid 保持不变（避免重编码目标簇已有数据），源簇行按目标 centroid 重编码后作为目标簇的新 delta 段（`segment_version` 取目标簇当前最大值 + 1，与 builder 的增量 flush 规则一致，见 `ivf/builder.rs:900–940`）；
- 要求 `R_s + R_a <= 2·target`，否则拒绝该次 merge（先 split 或 defer），避免合并后再立刻触发 split 的死循环；
- 源簇 id 在首版保留为**空 anchor 簇**（写一个 0 行的 v0 anchor 段、centroid 不变），保证 cluster id 连续、eager/incremental 加载不失败；真正的"删除并重排 id"留到全量 rebuild 或 P2 的稀疏 id 支持；
- `nlist` 不变，selector 内容不变 —— 这也是唯一一个不需要动 selector 的布局操作。

**边界 reassign 的 NPA 筛选**（两条必要条件来自 SPFresh LIRE §3.3，但成本模型按对象存储改写）：设 v 当前属于旧质心 `A_o`，split 产生 `A_1/A_2`，邻居质心为 `B`。split 同时造成两类 NPA 违例，两条必要条件分别覆盖它们：

- 必要条件一（旧簇方向，LIRE 式 (1)）：`D(v,A_o) <= D(v,A_i)` 对每个新质心成立，即 v 相对旧质心并不比新质心远，它仍可能需要改配到 `A_o` 的外部 NPA 邻居（图 4 的黄点：最近簇可能变成 B）；若某个新质心已经严格更近，v 由 split 内部重分配处理即可；
- 必要条件二（邻居簇方向）：邻居簇 B 中的 v 若满足 `D(v,A_i) <= D(v,A_o)`（某新质心已不比旧质心远），该行必须重新检查，可能被新质心反超（图 4 的绿点：最近簇可能变成 `A_2`）；
- 两条条件都只是"需要检查"的保守筛选；真实改配仍以 `D(v,B) < D(v,A_o)` / `D(v,A_i) < D(v,A_o)` 且目标为全局最近 centroid 为准。

实现优化（不属于论文条件，本设计附加）：只在 `A_o` 的 NPA 近邻表（按 centroid 距离取前 m 个，m≈8）里找候选，并用三角不等式剪枝 —— 对候选 B，若 `D(v,A_o) <= D(A_o,B)/2`，则 `D(v,B) >= D(A_o,B) − D(v,A_o) >= D(v,A_o)`，B 不可能更近，可跳过。合并操作不产生新质心，只需把源簇全部行对目标簇及其 NPA 邻居重算一遍归属。

与 SPFresh 的差异（必须写进实现注释）：SPFresh 在 NVMe 上原地追加 posting、用内存 version map 和 block controller 把 split/reassign 限制在少数 posting block；LakeSoul 的 posting 是不可变对象 + 编码段，不能原地改，必须"读原始向量 → 重编码 → 写新段 → PG 单事务发布"，因此多出原始向量读、rotator/quantize CPU 和 PG 往返三项固定成本；LIRE 的价值在于把**重编码集合**限制在受影响簇 + NPA 边界行，而不是把写入做成原地操作。级联 split（reassign 把目标簇撑爆）在同一 publication 内不处理，留到下一轮，配置最大编辑数保证收敛。

### 3.4 发布模型：cluster layout 版本 + 版本化 selector

catalog 需要新增一层"布局"元数据，与 generation/version 正交：

```sql
-- V4xxxx__vector_cluster_layout.sql（设计示意，不是本次改动）
alter table index_commit add column if not exists layout_version bigint;      -- NULL=legacy
alter table index_commit add column if not exists layout_cluster_ids integer[]; -- NULL=0..nlist-1
alter table index_commit add column if not exists selector_path text;        -- 相对 shard 前缀
alter table index_commit add column if not exists selector_sha256 bytea;      -- 32B
alter table index_commit add column if not exists selector_entries integer;
```

`IndexCommitView` 增加 `layout: Option<VectorLayoutRef { version, cluster_ids, selector: SelectorRef { path, sha256, entries } }>`。规则：

1. **正常 upsert/consolidation 继承布局**：任何新 commit 插入时把前驱的 layout 列原样带入（包括 `selector_path`），不得写 NULL 或改回 `selector_v1.bin`；布局只由 cluster 级操作按 `version+1` 推进。
2. **selector 版本化写入**：布局变化时把 selector 写到本次 staging 目录 `_builds/<lease>-<uuid>/selector.bin`（与段文件一致，唯一路径、不覆盖），commit 记录路径 + sha256；`selector_v1.bin` 冻结为 legacy 布局，cluster 布局操作永不覆盖它（全量 rebuild 因 epoch bump 会迫使旧读者回退，仍可更新 v1）。
3. **读端按 commit 精确读 selector**：`LazyIvfIndex::open`/`IvfRabitqBuilder::load` 改为接收 `layout: Option<&VectorLayoutRef>`；有 layout 时按 `selector_path` 读并校验 sha256、条目数与 cluster id 列表，不匹配则回退到"从 pinned commit 的 v0 锚段读 centroid"；无 layout（legacy commit）才走 `selector_v1.bin`。sha256/条目数校验把"同 nlist 但 centroid 过期"从静默召回损失变成可检测的 fallback。
4. **新提交 API `commit_vector_cluster_replacement`**（对齐 `commit_vector_run_replacement`，同 generation `version+1`、保留 mutation chain 与 `covered_files`）。请求体区分两种输出：`replaced: [(cluster_id, outputs)]` 表示该簇的全部段被整体替换（split 的父子簇、merge 的源簇）；`appended_deltas: [(cluster_id, segment)]` 表示在保留既有段的前提下追加新 delta（merge/reassign 的目标簇，`segment_version = 该簇当前最大 version + 1`、`birth_version = 新 commit version`）。发布在单个 PG 事务内：

```text
advisory lock(table_id) → table_info FOR SHARE → prefix lock → claim 校验
→ index_drop 校验 → 读 shard/cut/current（含 layout 列）
→ 校验 cut identity(generation, version, header, mutation, coverage, layout_version)
→ 校验 exact-CID pin 仍存活（vector_cut_pin_live）
→ 校验 staging 已登记给本 claim；预算校验
→ 受影响簇：cut 之后不得出现新段（否则 conflict，重试/放弃）
→ version = current.version+1，layout_version = cut.layout_version+1
→ 写入 replaced 输出 + appended delta + 新 selector 引用 + 继承的 mutation chain
→ 由 cut proof 派生新 proof（同 source 快照/文件序列/epoch/table guard，新 codebook_id）
→ 重读 claim/pin → commit
```

5. **source proof 派生**：现有 `record_derived_source_from_current`（`index_source.rs:846`）要求 cut 与 current 的 `codebook_id` 相同，split 改 centroid 后不满足。新增 `record_cluster_layout_source_from_cut`：校验 table/partition/epoch/schema identity/table guard/`metadata_snapshot`/`source_files` 与 cut **完全一致**，只允许 `codebook_id` 换成新 UUID；这样该 shard 的读端头 token 校验（`vector_search_exec.rs:97–120` 的 `codebook_id` 对比）仍然成立，且不影响其它 shard 的 proof 与表级 epoch（不 bump epoch，避免全表 proof 失效）。
6. **并发 tail**：cut 到发布之间若有同簇新段，重编码依据（旧 centroid）已失效，必须返回 `CommitConflict`；调用方重新 pin 后重试（最多 `max_attempts_per_shard` 次）。未受影响簇的 tail 正常保留。这个语义与 run replacement 的"保留 tail"不同，需要显式测试。

### 3.5 边界向量迁移：append + tombstone 优先，何时重写

- **split / merge 本身**已经要重写受影响簇的段（split 的父簇、merge 的源簇），被移动的行直接在输出段里改属，**不需要 mutation**：发布后每个 key 在该 shard 内仍只有一份存活副本。
- **纯 reassign（P2）**不改任何 centroid，也不该重写邻居 base 段。做法复用现有 upsert 机制：
  1. 把改配行按**目标簇 centroid** 重编码成目标簇的新 delta 段；
  2. 新段的 `birth_version` 由 CommitMode::Delta 路径统一 stamp 为 `current.version+1`（`vector_commit.rs:219–241`）；
  3. 同一 revision 把被移动 key 写进 mutation delta（`upserted_keys`，`vector_commit.rs:238–260`）。
  由 `MutationState::is_valid(key, birth)`（`mutation.rs:111`）：目标副本 `birth = T+1 >= T+1` 有效，源簇旧副本 `birth < T+1` 被 mask。写入量是 `O(改配行)`，与邻居簇大小无关；源簇里留下的死行由 bounded consolidation 的 masked-row 清理（`compact_encoded_run` 会丢弃）或 GC 消化。
- 何时仍要重写源簇：源簇死行比例超过阈值、或源簇同时是 split/merge 的参与簇、或 mutation 链超过 checkpoint 上限（`MAX_MUTATION_RECORDS = 32`）。这些情形走 split/merge 的输出段而不是 append。

### 3.6 generation 发布与读者兼容

- **同一 generation、version+1**：split/merge 不改码本参数、只改布局，且必须保留 mutation chain（否则其它簇的 tombstone 复活），而 `CommitMode::Rebuild` 会清空 mutation chain（`index_catalog.rs:2389`、`2406`）。因此布局提交走"同代替换"语义。
- 代价：同代替换的旧对象只由**精确 commit pin** 保护（`collect_vector_retained_filenames_excluding`，`index_catalog.rs:2651`），generation 级 lease 不够。因此 split/merge 必须与 bounded consolidation 同一个 rollout 门槛：**所有向量 reader/builder 已升级到 exact-CID pin**，未携带 checked pin 的普通读者保持原有行为（不会读到被替换的布局）。
- 新 generation 只留给全量 rebuild；rebuild 时用新 selector 路径、清 mutation chain、bump epoch（现有逻辑 `vector_index.rs:1559–1561`），并顺便把稀疏 cluster id 压回连续。
- 旧读者读新布局：split 改变 cluster 数量，旧 fixed-path selector 的"数量相同"防错不成立（数量不同会回退到逐簇读 v0 centroid，结果正确但慢）；同 nlist 的 centroid 刷新（P3）才是必须靠 sha256 校验兜底的场景。因此门禁上要求 reader 先升级，与 `vector_maintenance_design.md` 中 `--bounded-consolidation` 的 rollout 条件一致。

## 4. GC 与失败回滚

核心原则：**不可变对象不需要回滚，只需要"不发布 + GC"**。发布点是唯一可见性边界；任何失败都只留下不可达对象。

- **staging 不可见**：segments 与 selector 都写在 `_builds/<lease>-<uuid>/`，由 `register_index_staging`（`maintenance.rs:912`）绑定 claim 与 lease token；未提交前只有本 claim 知道路径，GC 通过 `protected_object_prefixes` 跳过它。
- **CAS / 并发冲突**：`commit_vector_cluster_replacement` 返回 `CommitConflict` 时不发布、不删除；本轮放弃该簇，下一轮重新 pin。上传成功但提交结果未知（网络错误）时保留 staging，交给后续带 fencing 的清理，不盲目删除对象。
- **selector 原子性**：不做"覆盖写 + 期望原子"，而是每次布局写新对象，commit 行引用 + sha256。因此不存在"读到写了一半的 selector"：要么旧 commit 指向旧对象，要么新 commit 指向完整新对象。
- **旧 selector 回收**：`collect_vector_retained_filenames*` 需要把保留 commit 的 `selector_path` 一起纳入 retained 集合；GC 的 `keep_file`/`delete_retired_vector_batch` 目前只接受 `cluster_*`/`pack_*.seg`（`vector_gc_engine.rs:86`），要扩展一个受控的 selector 名称校验（必须在 `_builds/` 或 `_selectors/` 下、`.bin` 结尾、且不在 retained 集合），并按 grace 删除。未改 GC 之前，新 selector 只会泄漏不会被误删，作为 P0 的已知中间态。
- **孤儿对象**：claim 过期/失败留下的 `_builds/` 目录由 staging 清理路径按 grace 回收；已发布但被后续布局替换的 selector 由"不再被任何保留 commit 引用 + grace"回收。`keep_generations` 对 selector 不适用，selector 的保留只跟 commit 引用走。
- **租约 / 权威 timeline**：读租约（`index_read_lease`，120s TTL，可续）保护被 pin 的 commit 及其 segment + selector；`index_lease`/`index_drop` 与 prefix 锁的加锁顺序沿用 `try_commit` 现有序列（table advisory → table FOR SHARE → prefix → claim），新 API 不得引入新的锁顺序。原生 DATA timeline 与索引 timeline 仍独立：本设计不要求原生写路径停写，只要求发布时校验"受影响簇没有 cut 之后的段"。

## 5. 成本模型

记：`R` = shard 活跃行数，`K = nlist`，`d` = 维度，`p` = padded_dim，`b = total_bits`，`R_c` = 受影响簇行数，`N_c` = NPA 边界候选行数，`s ≈ p/8 + p·(b−1)/8 + 16 + key_len` 为每行编码字节（FastScan/因子/键的近似），`F` = 覆盖数据文件数。

split 单簇：

```text
读字节  ≈ 4·d·(R_c + N_c) + (key_len + 8)·Σ_{f∈F} rows_f · [PK 索引冷启动]
写字节  ≈ s·(R_c + N_c) + 4·p·(K+1) + |commit row|
CPU     ≈ (R_c + N_c)·(rotate 2p + encode p·b/8) + T·(R_c+N_c)·2p + N_c·m·p
时间    ≈ 读/BW_read + 写/BW_write + CPU/吞吐 + 2·PG RTT + 锁等待
```

整 shard rebuild（对照）：

```text
读字节 ≈ 4·d·R + 4·p·K
CPU    ≈ 15·K·d·R（KMeans 15 轮）+ R·encode
写字节 ≈ s·R + 4·p·K
```

比值：I/O 主导时 ≈ `(R_c+N_c)/R`；k-means 主导时 ≈ `T·(R_c+N_c)/(15·K·R)`。因此 K 越大、热簇越小，收益越大；固定成本（PK 索引首次打开、PG 往返、对象请求数）在小簇时占主导。

用仓库已有实测粗估（`website/docs/engine/vector-search/benchmarks.md` §3、§8；单机 MinIO，非生产 SLO）：

| 场景 | 实测值 | split 估算 | 结论 |
|---|---|---|---|
| 1M SIFT，4 buckets，nlist 256 | 整表 build 4.4 s；nlist 1024 时 7.6 s（index 90–156 MiB） | 每 bucket R≈250k、target≈977；4× 热簇 ≈3.9k 行 → 读 ≈3 MB、写 ≈0.6 MB，加边界 ≤2× | 行数占比 1.56%（单 bucket）、0.39%（整表）；即使按对象存储有效带宽 100 MB/s、再加固定成本，估计 0.1–0.3 s，约为整表 rebuild 的 2–7% |
| 100k SIFT upsert 场景 | rebuild 0.835 s，首次 build 0.827 s（49.13 MB，20 段） | 每 bucket R≈25k、target≈98，4× 热簇 ≈390 行 → 读 ≈0.2 MB、写 ≈59 KB | 固定成本占主导，估计 20–80 ms；单 bucket 对比 ≈209 ms，整表对比 0.835 s |
| 100k GIST upsert 场景 | rebuild 8.512 s（283.18 MB，维度 960） | 4× 热簇 ≈390 行 → 读 ≈1.5 MB、写 ≈0.39 MB | 重写字节仅为 rebuild 的 ~0.14%，收益最明显；但 selector 每次重写 `4pK≈1 MB`，必须按 publication 摊薄 |
| 100k 场景全表 | 单次 upsert 11.2 s / 33 轮（见 `vector_maintenance_design.md`） | 同上 | 维护成本应低于一次 rebuild 的 1/10 才值得默认开启 |

以上都是**模型估算，不是实测**。原型必须输出每类操作的 `input_bytes/output_bytes/objects_read/objects_written/encode_ms/pg_ms/total_ms` 与 split 前后簇大小、召回变化；只有实测证明"总维护开销 < 同数据量 rebuild 的 X%"并且召回不降，才允许进入默认阈值校准。

### 5.1 原型实测（2026-12-09）

`rust/lakesoul-vector/tests/cluster_maintenance_cost.rs` 在真实 IVF+RaBitQ 构建流程上测量了「全 shard build vs 单 cluster split/merge」的 CPU 与写出字节（合成聚类数据，dim=128，bits=7，L2；`cargo test -p lakesoul-vector --test cluster_maintenance_cost -- --ignored --nocapture`，test-fast profile，单机）：

| n | nlist | 全 shard build | 索引字节 | 簇行数 | split 耗时 | split 平衡度 | split 输出字节（估） | 占索引 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100k | 256 | 0.414 s | 15.86 MB | 391 | 0.498 ms | 0.945 | 63.2 KB | 0.40% |
| 1M | 1024 | 5.67 s | 157.06 MB | 977 | 1.23 ms | 0.931 | 156.5 KB | 0.0997% |

merge（两簇合并）：100k 0.097 ms / 126 KB，1M 0.235 ms / 313 KB。

结论与限制：

- **纯 CPU 局部操作只有全量 build 的 0.02%–0.12%**，写出字节 <0.4% 索引；与 SPFresh「局部 rebalance 远便宜于全局 rebuild」的判断一致；
- 上表**不含**从数据文件经 PK locator 读取原始 float（约 `4·d·R_c` 字节）、selector 重写（`4pK≈0.5/2 MB`）、PG 事务与对象存储 PUT；加上这些固定成本后仍是毫秒–百毫秒级，远小于 1M 全量 build 5.67 s；
- 合成数据只验证算法成本，不验证召回；split 后的 recall 与「同数据全量 rebuild」对比、以及真实 100k/1M SIFT/GIST 的端到端 p99 仍需 P1 集成后实测（见 §6 验收）。


## 6. 分阶段落地

**P0：selector 版本化 + cluster layout 发布 API（无新算法）**

- 新增 catalog 列与 `VectorLayoutRef`；所有既有 commit 插入路径继承 layout；`commit_vector_cluster_replacement` 实现，但只用于"布局不变的重发布"（golden 测试：与 `commit_vector_run_replacement` 输出等价）。
- reader/builder 按 commit 的 `selector_path + sha256` 读 selector，校验失败回退 v0 锚段；legacy commit 仍走 `selector_v1.bin`。
- source proof 新派生函数 + migration 脚本（`script/meta_init.sql` 与迁移工具同步）。
- 验收：旧代码构建的索引可被新代码读写；CRC/sha 篡改时自动 fallback；同 commit 下 selector 读取结果与逐簇锚段读一致；不增加暖查询对象 GET（仅新增一次 selector GET，且命中 L2 缓存）；除列定义外无表数据写入。

**P1：split / merge 单簇原型**

- 触发指标与预算；`VectorBlockSource` 读取路径；balanced 2-means；merge 选最近 centroid（目标 centroid 不变、源簇空 anchor）；同一 publication 支持 ≤4 个编辑。
- 验收：合成倾斜数据（单簇注入 4× 行）后 split 使两子簇平衡度 `min/max >= 0.4`；split/merge 后 ANN 结果与"同数据全量 rebuild"的 top-k 一致性在允许误差内（例如 recall 差 ≤0.5pt）；并发 upsert 打到受影响簇时发布稳定返回 conflict 并最终成功；崩溃/重启不产生可见半成品；旧读者读到新布局时数量不匹配即回退且结果正确。

**P2：边界 reassign 与稀疏 cluster id**

- 实现 NPA 筛选与"目标簇 delta + mutation tombstone"路径（不改邻居 base）；支持 merge 后删除空 cluster id 的稀疏布局：layout 显式携带 `cluster_ids`，`IvfRabitqBuilder::load` 去除"从 0 连续"假设，insert/flush 用显式 cid 映射。
- 验收：漂移数据（逐步平移分布 10% 行）上，reassign 后 nprobe=64 的 recall@100 相比不做处理提升可测；邻居 base 段对象数不增加；空 id 的 shard 可继续 upsert 与查询；hash 校验 + 精确 pin 下，旧读者不会读到被替换布局。

**P3：异步调度与指标**

- 在 worker 中增加 `CLUSTER_REBALANCE` 动作与分页游标（复用 `MaintenanceActions`/progress receipt 机制）；按 shard 压力轮转，限制每轮编辑数与时长；暴露 cluster 大小分布、boundary ratio、split/merge 次数、被拒绝的 tail conflict、GC 回收 selector 数；阈值进入 profile 配置。
- 验收：长时间 upsert 压测下 cluster 大小 P99/最大值收敛、无 livelock（连续两轮无进展即 settle）；维护期间查询 QPS/P95 无显著回归；worker 重启后可恢复；参数有实测依据并写入运维说明。

## 7. 风险与未决问题

1. **selector 原子性**：依赖"唯一路径 + commit 引用 + sha256"；需要确认对象存储 `put` 的幂等/覆盖语义不会影响同一 uuid 的重试（重试必须复用同一 staging uuid 或直接放弃该次）。未决：是否需要在 selector 对象头写 `layout_version` 便于运维排查。
2. **读端缓存失效**：selector 字节缓存按路径 key，版本化路径天然规避；但 `CachedSnapshotShard`/`VectorSnapshotCache` 的 key 是否包含 layout（当前只含 commit/generation/version/文件列表）需要复核；发布后必须调用 `invalidate_snapshot_prefix`。未决：incremental builder 的进程内 base 缓存（`ResolvedIndex`）是否会在布局变化后复用旧 centroid。
3. **并发写**：受影响簇的 tail 直接判 conflict；但正常 upsert 也会读 selector/锚段，若它在布局提交**之前**加载了旧 centroid、提交**之后**才发布新 delta 段，该段的 centroid 与 layout 不一致。需要在增量发布事务里校验 base layout_version 与最新 commit 的 layout_version 相等，否则拒绝并重算。
4. **catalog 迁移与回滚**：新列可空、`layout_version NULL` 视为 legacy，故旧代码读新行不需要改；但旧代码写新行会出现 NULL，新代码必须按 legacy 处理。回滚到旧版本时，已发布的新布局 commit 仍会被旧读者按"数量不匹配 → v0 锚段"消费，结果正确；若旧读者遇到同 nlist 的 centroid 刷新（P3）则只可能读到新布局 selector 的旧缓存 —— 因此 P3 必须在所有读者升级后开启。未决：是否需要 `vector_index_available` 之外的表级开关来禁止未升级客户端写入。
5. **跨引擎兼容**：Spark/Flink/Presto 走 JNI 与既有 reader 路径，向量快路径是 Rust/DataFusion；JVM 侧不解析 `index_commit.layout_*`，依赖"未知 proof/未知布局即回退 exact scan"。需要确认 Java 端是否存在直接读 `index_commit.segments` 的地方（若存在，必须显式忽略新列或在 JNI 层过滤）。
6. **召回与 nlist 增长**：split 使 nlist 增长，nprobe 固定时每簇行数下降、召回结构改变；merge 空簇不改变 selector，但空簇仍可能被 probe（浪费一个 nprobe 名额）。P1 只保留空 anchor，P2 才通过稀疏 id 真正移除；期间需要用 recall 指标验证，不能只看簇大小。
7. **固定成本与冷缓存**：PK locator 首次打开数据文件要建/载 per-file key 索引，冷缓存下行数虽小但请求数可能不低；`VectorBlockSource` 受 `LAKESOUL_VECTOR_CACHE` 与格式能力限制。未决：是否需要在维护 worker 里预热 block source，还是接受 defer。
8. **对象存储差异**：本设计假定无 rename / 无原子目录；selector 与段都按唯一路径直接写，发布只改 DB。若未来使用支持条件写的对象存储，可把 selector 写入改为条件 put 以进一步减少孤儿，但不是正确性前提。

## 8. P0 实现修订（2026-12-09）

设计初稿建议给 `index_commit` 增加 `selector_path` 列。实现时采用更小侵入的等价方案：**把 selector 引用放进 `IndexHeader`**（catalog 的 `header` 本来就是 opaque bytea，不涉及原生表数据/事务）：

- `IndexHeader` 增加 `selector_path: Option<String>`，HEADER_VERSION 升到 3，同时兼容解析 v2（selector_path=None）；
- selector 写入 content-addressed 对象 `_selectors/<sha256>.bin`（相同 centroid 集合得到同一对象，可安全重复写），header 引用该相对路径；
- 读路径 `read_selector_for_header` 优先按 header 的版本化路径读，缺失/旧索引回退固定 `selector_v1.bin`；
- build/rebuild 在写 selector 后设置 header.selector_path，再发布 commit；
- 新增 `selector_versioning` 测试：content-addressed 路径稳定性、旧 header 回退、header round-trip、**versioned vs legacy selector 的搜索结果逐位一致（recall 不退化）**。

这样 split/merge 发布只需提交带新 selector_path 的新 header；旧读者按旧 commit header 读旧 selector，新读者读新 selector，无需改原生湖仓元数据。

## 9. P1 实现修订（2026-12-09）

- split/merge 的编码原语：`build_cluster_segments(header, [(cluster_id, centroid, raw_rows)])`，使用现有 rotator/量化参数，不重新训练 codebook；
- 发布原语：`commit_vector_cluster_layout_replacement` 以**新 header**（携带新 selector_path）在同一 generation version+1 发布，允许删除旧 cluster id、增加新 id；校验选中簇在 cut/current 完整一致（拒绝并发 tail）、新 id 不与保留簇冲突；
- 边界 reassign 仍按设计：plan 阶段用 `plan_split_reassign`，发布阶段对迁移行采用 append delta + 同 revision mutation，复用 merge-on-read（待 worker 集成）；
- recall 回归：segment 级 split 原型与 baseline 的 recall@10 完全一致（0.6812）。
