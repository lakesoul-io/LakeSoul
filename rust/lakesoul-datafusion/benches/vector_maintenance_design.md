# 向量检索与向量索引维护：开发状态

本分支只优化向量检索及其可重建索引。持续 upsert 的长期 QPS/P95 目标尚未完成实测，默认维护阈值仍需校准。

## 范围边界

LakeSoul 原有表数据、事务元数据和读写语义保持不变。本工作不修改原生事务或数据发布、MOR/merge、CDC、schema 演进、快照/time travel、多引擎协议、原始数据 compaction/清理及权限行为。

向量索引是可选派生结构。只允许向量模块、向量专属元数据、向量查询规划和可选索引回调发生变化。不支持的新快路径必须退出优化，由原有读取路径执行。自定义 merge、历史视图和未证明的 CDC 可见性均不能按默认覆盖语义猜测结果。

此前涉及 JVM compaction/清理、原生发布围栏和发布事务 outbox 的实验已撤出当前工作区并保留备份。当前方案不在 `partition_info` 或 `table_info` 上安装向量维护触发器，也不要求原生 writer 参与新的向量发布协议。

## 数据流

```text
LakeSoul 原有数据发布（不修改）
        │
        ├─> 可选的现有向量索引回调，仅处理触及分区
        │
        └─> 向量服务只读巡检主库版本与索引证明
                       │
                 向量专属持久队列
                       │
                claim + heartbeat
                       │
           原有 reader 读取已有源数据快照
                       │
              注册 staging，构建索引对象
                       │
           index CAS + 精确 source proof 发布
                       │
             查询核对当前数据与 proof
                  ┌────┴────┐
                一致       未证明/失效
                  │          │
             向量索引       原有 MOR
```

数据与索引独立发布。源数据可以在向量构建或发布过程中继续前进；读端仍须核对精确文件顺序、分区版本、schema/属性 guard、epoch、码本和索引 head。当前方案不声称消除了所有索引滞后窗口，不通过修改原生数据事务来达成性能目标。

## 增量与合并

普通增量仅处理已证明的有序源文件后缀，并要求新快照 UUID 数组保留旧数组的有序前缀。后缀内同主键先使用原有 reader 的合并语义；NULL 向量更新也记录 key mutation，避免旧向量继续参与结果。每个增量文件还必须明确记录向量列与全部 PK 列。若列信息未知或缺少向量列，不能把读取时补出的 NULL 当成显式 NULL，而是从完整源快照构建向量索引。原生部分列更新的继承行为不变。

向量可见性证明升级为 V2，并绑定原有分区定义。V1 证明保持存储，但 V2 查询将其视为未知，等待独立向量重建后再进入快路径。向量计划同时携带 table ID、原始定义和有序 snapshot UUID；向量文件列表缓存也以 UUID 身份区分分区版本重建，避免只按版本号复用。

请求级 PK 排除与有界后缀混合查询已接入 eager/lazy 快路径。读取计划快照中已验证的有序文件后缀时，复用原有 LakeSoulReader/MOR，先收集全部后缀 PK（包括显式 NULL 向量），再计算非 NULL 向量候选；临时 PK 集合在 ANN top-k 之前与持久有效位相交，最终合并 ANN 与后缀候选，不修改缓存索引或 mutation 状态。快路径同时持有精确索引与完整源快照的既有读租约，并在取得租约后复核表定义、分区 UUID 顺序和文件描述。

首版仅用于已验证、单向量列、无范围分区/CDC/自定义 merge/用户过滤/暂存写入的 PK-only `rerank=index` 查询。每个 bucket 默认最多 8 个后缀文件、16 MiB 输入、4096 行及 64 MiB 解码缓存；未知物理列、部分列更新、超限或校验失败均沿用完整 MOR。`LAKESOUL_VECTOR_PENDING_TAIL=0` 可关闭此快路径。分别记录 `verified_source_index_only`、`verified_source_index_with_tail`、`verified_source_mor_fallback`，以及 `pending_tail_rows`、`pending_tail_input_bytes`、`pending_tail_rejected`；输入字节数来自文件描述，不能当作 warm 查询的实际对象存储读取量。

编码合并直接拷贝和重排已有量化码、因子和质心，保持 codebook/header，不解码原始向量、不运行 KMeans。默认完整分片合并仍采用严格 CAS 和新代发布；数据变化时可能放弃本次输出。本轮另接入显式开启的有界同代合并，正在进行运行回归；它不要求 Native DATA 停止推进，部署前必须先升级所有向量 reader/builder 为 exact-CID pin。

```text
精确 pin 的索引 cut V + 完整 M_V
          │ 选取一个 cluster 的有预算 delta 前缀（至少两段）
          ▼
拷贝存活量化码，birth=V，保留 terminal segment version 和 v0
          │ 注册 claim-owned staging；等待上传结果
          ▼
事务读取最新 T：只替换仍完全匹配的选定段
保留 T 的其他段/并发 tail + M_T，精确复制 T 的 source proof
          │ 普通 source 发布的完整当前数据校验不变
          ▼
GC 保留当前 head、每个活跃 exact-CID 的完整引用及旧式代租约
```

源数据推进、索引版本、segment version 与 birth/mutation revision 是不同的时钟。不能把存活记录的 birth 改成发布时的 T+1，否则会复活编码期间已被新 mutation 删除的旧值。并发 generation/header/schema/epoch/选定段身份变化均拒绝该输出；未知发布结果保留 staging，不盲删对象。

所有对象维护仅针对向量索引的 segment、mutation 和 staging 文件，不删除或改写 LakeSoul 的原始数据文件。

## 启用条件

仅新增向量证明和向量服务队列元数据：

- `V4000003__vector_maintenance.sql`：精确源快照证明和 table guard。
- `V4000004__maintenance_queue.sql`：持久任务、lease 和 fencing token。
- `V4000005__vector_source_visibility_v2.sql`：仅升级向量证明表的版本约束；旧 V1 行保留但不再作为完整可见性依据。

不存在原生数据提交 outbox 依赖。服务启动与周期巡检负责发现新增数据、缺失任务及同版本下失效的向量证明。索引策略只能显式选择，默认 legacy 行为保持不变。

```json
{
  "index_maintenance": "inline",
  "vector_maintenance_mode": "balanced"
}
```

给已有向量表启用时，应读取并合并完整属性，再通过现有 CAS 接口写回。上面的 JSON 仅表示向量策略字段，不能用属性替换接口覆盖原有 CDC、分桶等配置。

跨引擎往返推荐使用扁平字符串 `vector_maintenance_mode`，因为原生 JVM 属性映射为字符串值，不保证保留未知嵌套对象。原有 typed object `vector_maintenance: {"mode":"balanced", ...}` 仍支持；该对象被字符串化后不会被猜测为有效策略。显式扁平字段优先，只有精确的 `balanced` 才启用，`legacy`、未知值和缺失值均不启用优化。扁平开关可通过现有完整属性/CAS API 配置，不要求改动原生序列化器；编码合并仍受默认 2GiB 输入预算约束。

`inline` 是数据发布之后的可选向量回调：仅处理本次触及分区，只有成功领取 catch-up 子任务才构建索引。若分区已由其他向量任务持有，立即留给队列和巡检处理，不再轮询等待五秒。查询是否可用索引由精确 proof 决定；回调返回并不代表一个繁忙分区已经完成追赶。索引维护失败不能把已成功提交的数据写入误报为失败。

`deferred` 使用已有维护选项延后索引构建，由独立向量 worker 追赶。显式维护 API 仍返回自身的构建或发布错误，便于诊断。

## 运行向量 worker

沿用元数据客户端的 `LAKESOUL_PG_*` 连接配置；巡检与 proof 检查读主库，不依赖原生 writer 通知。

```bash
cargo run --locked --profile profiling -p lakesoul-datafusion \
  --bin lakesoul-vector-maintenance -- \
  --owner vector-maintenance-1 \
  --claim-limit 1 \
  --lease-seconds 120 \
  --poll-seconds 5 \
  --max-segments-per-cluster 8
```

可用 `--table-id <metadata-table-id>` 限制向量维护范围；`--once` 执行一个有界任务批次。对象存储配置通过 `--object-store-options <json-file>` 提供，格式沿用既有 IO 字符串配置映射，不输出凭据。

每批最多 claim 4 个分区，默认 1 个；heartbeat 从领取后开始，批次内向量构建由单许可 semaphore 限制。失去租约、源证明变化或 index CAS 冲突会拒绝旧输出发布。进度诊断仅裁剪向量执行器自己拥有的字段。

初始阈值为每 cluster 8 段，并检查 mutation 对象积累。完整分片编码输入默认上限 2GiB；这是输入预算而非 RSS 上限，部署仍需独立资源限制。这些参数尚不是实测最优值。

`--bounded-consolidation` 是显式 rollout 开关，默认关闭，仅供全部向量客户端已升级 exact-CID pin 的部署使用。未携带 checked vector pin 的普通读者和 Text 路径保持原有行为；携带 pin 的 detached stream 会继续持有并验证其 guard。

有界模式默认每批最多访问 8 个 shard、接纳 4 次编码尝试、每 shard 最多重试 2 次；单 cut 最多 4096 个段、4MiB 描述、2MiB proof、64 个 mutation 对象且序列化总计最多 4MiB。单 run 上限为 32MiB 输入/输出、32768 行、4MiB key 字节和 16MiB mutation 状态。发布事务对并发增长后的 cut/T 另有 16MiB/65536 段硬上限，单 proof 上限 8MiB。20 秒限制接纳新工作，不在上传或 SQL 提交中途丢弃 future；它不是网络故障下的端到端时延上限。

分页游标和本轮未完成工作标记写入带 fencing token 的进度记录，跨 Native DATA target 继续轮转。conso-only 不再先执行 catch-up，也不推进数据追赶水位；预算耗尽保留 pending。一个分页完成不能抹掉前页遗留工作。合并与 catch-up 同时请求时先做物理合并；catch-up 暂时失败仍保留其动作和旧水位，已确认的索引发布不会被回滚或删除。持续写入的 QPS/P95、吞吐与参数仍待单独实测。

向量 daemon 只处理 `INDEX_CATCHUP | CONSOLIDATE`；不执行或改动原生数据 compaction。其他 action 位不会被向量回调误完成。原始数据压缩仍由已有引擎负责，向量巡检从其已提交结果发现源变化。

## 向量对象 GC

daemon 每轮最多访问 4 个向量分片，每分片扫描 4096 个对象，删除并发上限 8。游标按完整相对路径继续，分片按稳定顺序轮转；保留当前代、读取租约引用对象和 active staging。

每个物理页前重新检查表归属和向量 GC 配置。各向量列的 `gc_enabled`、grace 和保留代数独立生效。`--once` 仅执行任务批次，周期 GC 由常驻循环提供。不能以 grace 代替 staging/读取租约保护。

## 验证与剩余事项

验证重点是向量结果与原有 reader 的最新逻辑结果一致：重复 upsert、NULL 更新、冷热查询、未知 proof 回退、码本不变的编码合并、过期 claim、后台重启、繁忙分区不等待及无原生触发器的巡检恢复。

仍需完成持续写下的有界索引合并与并发 tail 发布、exact/payload/native-batch 的进一步加速、分区重建/epoch 回退等索引队列生命周期恢复、跨 SDK 兼容，以及干净 latest-data 对照下的长期 QPS/P95、召回率、FD/RSS 和索引文件增长测量。

回退时停止向量 worker，关闭新向量优化策略，并保留租约有效期内仍被引用的索引对象。原生表数据及事务记录无需回滚或重写。

## Write-path inline admission (default off)

By default the balanced write path claims and builds the vector maintenance it
just queued, inside the table write call. A vector-only table property can move
that work to an independent worker while keeping a hard freshness budget:

```json
vector_inline_admission = {"mode": "lag", "max_index_lag_ms": 2000}
```

- `mode=lag` with a positive `max_index_lag_ms`: the write call only enqueues
  while the per-partition deferral window is younger than the budget; once the
  budget is exhausted it claims inline and builds, so a missing or stalled
  worker cannot leave the derived index arbitrarily stale.
- `mode=defer`: enqueue only (trials that run a worker continuously).
- Missing property, invalid values, or a zero budget keep the existing inline
  path and add no metadata read.

Environment overrides used by the private benchmarks:
`LAKESOUL_TRIAL_VECTOR_DEFER_INLINE_TABLE[_PREFIX]`,
`LAKESOUL_TRIAL_VECTOR_MAX_INDEX_LAG_TABLE_PREFIX`,
`LAKESOUL_TRIAL_VECTOR_MAX_INDEX_LAG_MS`.

Measured on one host (Vortex, 100k rows x 128 dim, 33 rounds x 1,000-row
upserts, 4 buckets, nlist 256), same binary, isolated databases:

| arm | 34-round upsert time | P50 | P99 | final segments |
|---|---:|---:|---:|---:|
| baseline (inline, no worker) | 11,191.7 ms | 323.5 ms | 647.9 ms | 20,850 |
| compaction worker only | 10,659.5 ms | 316.3 ms | 654.7 ms | 19,866 |
| defer-all + worker microbatch | 369.8 ms | 7.15 ms | 122.8 ms | 3,527 |
| lag 2 s, no worker | 1,451.4 ms | 7.17 ms | 529.5 ms | 2,949 (index covers all files) |
| lag 2 s + worker, continuous writes | 379.5 ms | 7.23 ms | 124.9 ms | 768 (worker still draining) |

The property is vector-only: no Native write, commit, MOR, CDC, schema,
time-travel, permission, lease, WAL or compaction semantics change. Readers
already fall back to the pending tail / MOR while the index lags, and the
existing source-proof and exact-CID gates are unchanged.

## Freshness metric plan (next change, vector module only)

Goal: quantify commit -> index-visible latency without touching the Native
write path.

1. In `vector_maintenance.rs`, extend `VerifiedMaintenanceReport` with
   `shards: Vec<PublishedShard>` where
   `PublishedShard { partition: String, bucket: u32, covered_data_files: usize,
   published_unix_ms: i64 }`.
2. Populate one entry at the existing per-shard publication site (the place
   that already knows the exact source proof and the new commit id), using the
   proof's `source_files.len()` as `covered_data_files` and `SystemTime::now()`
   as `published_unix_ms`. No new metadata table and no extra query.
3. Surface the same fields in the worker/benchmark report so the existing
   benchmark JSONL records `covered_data_files` together with a publication
   timestamp per bucket.
4. The benchmark already records the wall clock of each upsert round and the
   per-bucket `covered_data_files` afterwards, so
   `published_unix_ms - round_write_unix_ms` gives the commit -> visible lag
   distribution; the pending-tail/MOR fallback keeps reads correct meanwhile.

Acceptance for this step: one same-binary run reports P50/P95 of the lag, no
extra metadata read, no change outside the vector module and benchmark.

## Recommended rollout (evidence-based, optional, default off)

All knobs below are vector-only and default to today's behaviour; the numbers are
from one host (Vortex, 100k x 128, 4 buckets, nlist 256, 33 x 1,000-row upserts)
and must be re-validated before any default changes.

| Setting | Recommended | Why (measured) |
|---|---|---|
| `vector_inline_admission` | `{"mode":"lag","max_index_lag_ms":2000}` when a worker is deployed; omit to keep today's inline path | defer-all + worker: upsert 11,191.7 -> 369.8 ms (30.3x), P50 323.5 -> 7.15 ms; lag budget keeps the derived index bounded even with no worker (1,451.4 ms / 7.7x, index ends fully covering) |
| catch-up worker | `--microbatch`, `--microbatch-min-rows 2000`, `--microbatch-max-wait-ms 500`, `--poll-millis 200` | 200 ms polling cut visible lag P50 from 1.06 s to 0.59 s; microbatch coalesces per-round builds |
| consolidation | `--max-segments-per-cluster 8`, `--bounded-consolidation`, `--consolidation-runs-per-publication 2` | compaction-only worker cannot keep up (per-round segments ~600 vs 2 runs/publication); bounded mode keeps a fair, resumable pass |
| visibility budget | keep `microbatch-max-wait-ms` at or below the desired commit->visible SLO/2 | measured P95 lag tracks the wait window plus worker pickup/build |

Operational notes:

- Without any worker, use `{"mode":"lag", ...}` rather than `{"mode":"defer"}`; defer alone has no freshness bound.
- Readers stay correct at any lag: uncovered files fall back to the pending tail / MOR path and the source-proof and exact-CID gates are unchanged.
- Do not lower `poll-millis` below 100 (validation) and watch worker CPU; the remaining lag is in-process claim/build cadence, not the poll timer.
- Physical vector GC stays out of scope: deletion needs a cross-publication unreachable-object fence plus reader protection, which this work does not provide.

## Known gaps (not yet covered)

- No multi-writer client mode in the benchmark: `--threads` only sets runtime threads, so N concurrent `execute_upsert` clients on one table are unmeasured.
- All numbers come from a single host with fixed cuts; they are not a production SLO.
- The commit->visible metric is published in the worker receipt and the `VECTOR_PUBLISHED_SHARDS` log line; the benchmark-based lag uses publication time minus the newest covered write round, a millisecond-level proxy.
