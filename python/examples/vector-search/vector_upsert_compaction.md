# LakeSoul 向量 Upsert 与 Compaction：现状、改进与自动化

> 适用版本：当前 `feature/object-store-vector-io` 工作区（含 2026-11 的 upsert/compaction 修复）。
> 相关代码/文档：`python/src/lakesoul/{catalog,vector_index}.py`、`rust/lakesoul-datafusion/src/vector_{worker,consolidation}.rs`、
> `rust/lakesoul-datafusion/src/bin/lakesoul-vector-maintenance.rs`、`website/docs/engine/vector-search/{api,configuration,architecture}.md`、
> 基准：`python/examples/vector-search/ann_hdf5_bench/`。教程：`python/examples/vector-search/tutorial/vector_upsert_compaction.ipynb`。

## 0. 一句话结论

向量 upsert 现在走 **“写数据 + 追加 delta 索引段”** 的增量路径；查询通过 **index-key fast path + per-segment coverage** 直接命中索引，不再退化到 reader 扫描；索引的 **run 合并（compaction）** 由常驻维护 worker 自动发现水位并原子发布，**auto rebuild（重训 k-means）** 由 `rebuild_mode=auto` / `max_delta_ratio` 策略在写路径自动触发；Python 侧可用 `build_vector_index`（增量追平）、`rebuild_vector_index`（全量重训/compaction）、`gc_vector_index_objects`（回收旧 generation）显式执行同样的维护。

旧实现下，增量写 25 个 commit 后 DeepImage-96/GloVe-200 的 recall 分别只有 **0.58–0.60 / 0.013–0.26**、索引查询 **100–350 ms**；现在达到 **0.79–0.95**、**~3 ms**，与全量 rebuild 后一致。

---

## 1. 三层概念（先分清，避免把三种“整理”混为一谈）

| 层 | 每次 upsert 产生什么 | 谁负责合并/整理 |
|---|---|---|
| **数据文件层** | 每 commit 一个数据文件（LSM/MOR，原生语义） | 原生表级 compaction/GC（本主题不改） |
| **向量索引层（base + delta run）** | 受影响的 `(partition, hash bucket)` shard 中，每个被触达 cluster 追加一个 **delta run**（一组编码段），base 永不重写 | ① 写后自动增量维护；② `lakesoul-vector-maintenance` worker 做 **run consolidation**；③ `rebuild_vector_index()` 重训 generation |
| **索引对象/GC** | 每次 rebuild/consolidation 发布新 generation/run replacement，旧对象变成 superseded | `gc_enabled`/worker GC，或 Python `gc_vector_index_objects()` |

**关键点**：run consolidation **不改变可见行集**（行、tombstone、coverage proof 都不变，只改物理布局）；`rebuild` 会换 generation 并重训 IVF；GC 只删 superseded 旧对象。

---

## 2. 旧实现的问题（before）

1. **每个 commit 内联做完整索引维护**
   50k 行的一次 upsert 与一次 load commit 成本几乎相同；灌库时写延迟被索引维护占满。

2. **增量查询走慢路径**
   delta commit 会带 durable mutation chain，而“只投影主键”的 index-key fast path 要求 `mutation_head_absent`，于是增量维护过的表**所有查询都回退到 per-bucket reader**：
   - 实测 GloVe-200：**17.0 ms → 2.9 ms**（修复后，与 rebuild 后 2.8 ms 持平）；
   - 50k 基准：GIST-960 **198→5.4 ms（small）/ 357→5.9 ms（large）**，DeepImage-96 **112→2.6 / 350→2.8 ms**，GloVe-200 **109→3.0 / 267→3.4 ms**。

3. **IP 增量的两个正确性缺陷**
   - 两条 exact 重打分路径返回原始内积，而 RaBitQ resolver 的 IP score 约定是 `dot - 1`，导致 pending 行全部排在已索引行之前；
   - delta commit 只在 commit 级记录 coverage、清空 per-segment `data_files`，reader 把整个 delta commit 当“未覆盖”并在每次查询时精确重扫。
   两者修复后 recall 才恢复（见下表）。

4. **Python/后台路径不做 auto rebuild**
   `build_shard_vector_index()` 和背景 catch-up worker 只会永远 append delta，从不检查 `rebuild_mode`/`max_delta_ratio`。结果：25 个 commit 后仍用第 1 个 commit 的 k-means 质心，**InnerProduct 的 probe 顺序严重漂移**：
   - GloVe-200 25 commit 后 recall@10 仅 **0.26–0.51**，必须显式 rebuild 才回到 0.80；
   - DeepImage-96 也只有 **0.58–0.60**。

5. **旧 generation 不回收**
   rebuild 发布新 generation 但不删旧对象，索引目录会涨到 **2.0–2.4×**（GloVe-200：799 MB → 1910 MB；1M DeepImage-96 每个 generation 162 MB，多次 rebuild 后 522→846 MB）。

---

## 3. 现在的改进（after）

### 3.1 写路径：inline / deferred / worker 三种形态

- 默认 `write_arrow(..., auto_build_vector_index=True)`：提交数据后对受影响的 shard **增量维护**（只追加 delta，不重写 base）。
- 批量导入：`auto_build_vector_index=False`，或表属性 `vector_index_maintenance="deferred"`，提交只写数据；最后 `table.build_vector_index()` 一次性追平。
- 常驻 worker：`lakesoul-vector-maintenance` 从元数据 `maintenance_queue` 领取 shard，做 catch-up（追平增量）和 run consolidation；带 lease/CAS、可 `--once`/`--stats`/按 `--table-id` 限定。

### 3.2 查询侧：增量索引与 rebuild 后同速、同召回

- **index-key fast path 允许 delta commit**：新增 `can_skip_candidate_verification`（candidate-only，不读 payload；CDC 列仍拒绝，coverage 证明不变），`expected_snapshot` 增加 `keys_only` 标志；完整验证和 exact rerank 仍走严格检查。
- **保留 per-segment coverage**：delta 段携带自己的少量 data file 路径，reader 不再把整个 delta commit 当未覆盖。
- **IP score 统一转换**：reader 侧 uncovered 文件 + DataFusion pending-tail 两条 exact 路径都经过 `lakesoul_vector::rabitq::ip_index_score`，与索引距离约定一致。
- 结果：增量表查询延迟与 rebuild 后一致（DeepImage/GloVe 约 3 ms；GIST-960 从 198/357 ms 降到 5.4/5.9 ms）。

### 3.3 自动 rebuild（重训 IVF）策略

- 每个索引声明有 `rebuild_mode`（默认 `auto`）与 `max_delta_ratio`（默认 `1.0`）；
- 触发条件：**任一 cluster** 的 `delta_vectors / base_vectors > max_delta_ratio` 时，从该 shard 的全部 active 文件重训（per-cluster 检测对“局部漂移”更敏感，不会因均匀增长误触发）；
- 该策略现在在**执行自动索引维护的写路径**中生效：native Rust/DataFusion 写路径与 connectors，以及修复后的 Python shard builder/背景 catch-up worker（ANN 基准中 large 组的 upsert p50 上升即来自写路径偶发 auto-rebuild；总 load 吞吐保持不低于修复前）。
- `rebuild_mode="none"` 可退化为只 append delta。

### 3.4 Run consolidation（compaction）的原子流程

worker 对每个 cluster 最多选择 **4 个 run** 做合并，流程：

```
cut        选择该 cluster 最多 4 个可安全合并的 run
proof      证明候选所覆盖的数据文件集合
definition 确认该 cut 仍是 shard 的 live 定义
pin        固定读视图
mutation   检查 mutation chain 与每 run 的不可变大小
merge      重新编码选中的 run（实测读开销 ~0 ms）
publish    一次元数据事务发布 encoded-run replacement（校验 cut identity、lease、CAS、staging prefix、metadata 预算）
```

- 发布是原子的：读者要么看到旧 run，要么看到 replacement；可见行不变；
- 触发条件：cluster **cuttable**（≥2 个 `segment_version>0` 的 run）且（run 数 > `max-segments-per-cluster`，默认 online=8 / maintenance=2–3，或 watermark debt 触发）；
- 预算有界：每 publication ≤4 runs、≤4 MiB metadata、每 claim ≤8 shards、每 shard ≤2 attempts，超预算 shard 跳过，下轮再试；
- `remaining` 契约：还有 shard 要访问或本轮有 debt 并发布了工作 → 继续；否则确定性停止（运维不要强行调低阈值“刷”段数）。

### 3.5 旧 generation/对象的 GC

- 表属性：`gc_enabled`（默认 true）、`gc_grace_seconds`（默认 3600，生产建议 ≥300）、`gc_keep_generations`（默认 1）；
- Python API：`table.gc_vector_index_objects(grace_seconds=300, keep_generations=1)` 扫描每个 shard 的 retired commits/generations，尊重 pin/lease 与读者保护期；
- worker 也可执行有界物理 GC（`--gc-vector-index-pages --apply-vector-gc --gc-cursor-file ...`，仅显式调用，周期 worker 不会自动做物理删除）；
- 实测：1M DeepImage-96 **809 → 445 MB / 776 ms**（54 retired commits、13,857 对象、删除 364 MB）；小规模 1M demo **522 → 162 MB / 762 ms**。

---

## 4. 提高了多少（before / after）

### 4.1 增量 25-commit 后的召回与延迟（index-only，200 queries；ANN 基准）

| 数据集/组 | 修复前 recall@10 → 修复后 | 修复前 p50 → 修复后 | rebuild 后 recall（参照） |
|---|---|---|---|
| DeepImage-96 small | **0.602 → 0.946** | **112 ms → 2.6 ms** | 0.946 |
| DeepImage-96 large | **0.583 → 0.949** | **347 ms → 2.9 ms** | 0.949 |
| GloVe-200 small | **0.013 → 0.800** | **106 ms → 3.0 ms** | 0.805 |
| GloVe-200 large | **0.013 → 0.792** | **242 ms → 3.4 ms** | 0.778 |

> 增量表与 rebuild 后 recall 相同 → **日常不再需要 rebuild 来保证正确性或延迟**；GloVe-200 的 0.73–0.80 是 `nprobe=16/nlist=256` 的 ANN 上限，不是增量维护造成的。

### 4.2 全量规模（scale 基准：Deep 1M、GloVe 1,183,514、GIST 1M）

| 指标 | DeepImage-96 | GloVe-200 | GIST-960 |
|---|---|---|---|
| load 吞吐（rows/s） | 32,075 | 15,968 | 2,933 |
| upsert 吞吐（rows/s） | 25,929 | 15,700 | 3,203 |
| rebuild/compaction 耗时 | 4.66 s | 19.89 s | 60.65 s |
| 查询 p50（load 后 / upsert 后 / rebuild 后） | 3.25 / 3.33 / 3.55 ms | 3.96 / 4.81 / 4.62 ms | 248.95 / 469.5 / **24.05 ms** |
| recall（load / upsert / rebuild） | 0.946 / 0.924 / 0.924 | 0.809 / 0.796 / 0.796 | 0.938 / 0.911 / 0.947 |

- Deep/GloVe 的 upsert 后查询仍与 rebuild 后同量级；GIST-960 的 249/470 ms 是 **默认 512 MiB L1 预算装不下 960 维 shard** 的 I/O 抖动，设 `LAKESOUL_VECTOR_MEMORY_BYTES=8GiB` 后 load 后查询 **19 ms**（rebuild 后 20 ms），recall 不变；
- 索引目录在一次 rebuild 后增长约 **2.0–2.4×**（旧 generation 未 GC），用 GC 可回到 live generation 大小。

### 4.3 inline vs deferred（GloVe-200，1,183,514 行，24×50k commits）

| 方式 | load 总时间 | load 吞吐 | 维护/rebuild | 查询 p50 | recall@10 |
|---|---|---|---|---|---|
| inline（每 commit 自动维护 + auto rebuild） | 74.1 s | 16.0k rows/s | rebuild 19.9 s | 4.81 ms（upsert 后） | 0.809（load 后） |
| **deferred + 一次 maintenance pass** | **43.8 s** | **27.0k rows/s** | **8.0 s** | **3.8 ms** | **0.825** |

- deferred 不维护期间查询会回退到 exact 扫描；因此要配套 worker 或一次性 `build_vector_index()`；
- 一次性维护在全量数据上只训一次 k-means，召回略好于多次 auto-rebuild。

### 4.4 自动 worker 的合并成本（configuration.md 的验收数据）

- **online profile**：~1000 segments 真实债务下 drain ≈ **1.1 s**、0 次 merge（写入路径不受合并干扰）；
- **maintenance window**：1008 → 760 segments 债务约 **37 s** 收敛；`runs-per-publication` 2 → 4 把时间从 **78.7 s 降到 52.1 s**；poll 50 → 20 ms 进一步下降；segment 数、ANN 0.975、MOR 1.0 不变；
- 大约 1/6 的 run 会停在目标之上（没有 cluster 超过阈值，`remaining=false` 是契约），再跑一次窗口即可，不要放松阈值。

---

## 5. Compaction 是怎么自动的（部署与 API）

### 5.1 自动增量维护（默认）

```python
# 默认写完自动增量维护（只追加 delta）
table.write_arrow(batch)

# 批量导入：只写数据，最后统一 build
table.write_arrow(batch, auto_build_vector_index=False)
table.build_vector_index()
```

建表/声明索引时按需设置：

```python
vector_index=[{
    "column": "embedding",
    "dim": 768,
    "nlist": 256,
    "total_bits": 7,
    "metric": "L2",
    "rebuild_mode": "auto",     # auto rebuild on per-cluster drift
    "max_delta_ratio": 1.0,     # delta/base > 1.0 triggers re-train
    "gc_enabled": True,
    "gc_grace_seconds": 300,
    "gc_keep_generations": 1,
}]
# 或建表后设置表属性：
# table.properties["vector_index_maintenance"] = "deferred"
```

### 5.2 常驻维护 worker（run consolidation + catch-up 的主体）

```bash
# 在线写入窗口：只做 catch-up，合并延后（50 ms poll，defer/throttle on）
lakesoul-vector-maintenance --profile=online

# 低峰维护窗口：主动发现债务并收敛（20 ms poll，bounded + watermark consolidation）
lakesoul-vector-maintenance --profile=maintenance

# CI/运维单次执行与观测
lakesoul-vector-maintenance --profile=maintenance --once
lakesoul-vector-maintenance --stats --table-id <table-id>
lakesoul-vector-maintenance --trigger-consolidation --table-id <table-id>
```

| 设置 | online | maintenance |
|---|---|---|
| poll | 50 ms | 20 ms |
| bounded consolidation | off | **on** |
| watermark consolidation | off | **on** |
| max-segments-per-cluster | 8 | 2–3 |
| defer / lagging publication / catch-up throttle | on / on / 1000 ms | 全部 off |

worker 通过元数据 `maintenance_queue` 的 **lease + CAS** 领取 shard，按上面的 `cut→proof→definition→pin→mutation→merge→publish` 流程发布原子 replacement；`VECTOR_CONSOLIDATION_RESULT/PREP/MERGE` 可观测。

### 5.3 全量整理 / 重训（显式 compaction）

```python
table.rebuild_vector_index()        # 重读全部 active 文件、重训 k-means、发布新 generation
table.gc_vector_index_objects(grace_seconds=300, keep_generations=1)  # 回收旧 generation（在 rebuild/窗口后做）
```

- `rebuild_vector_index()` 是**全量**操作（Deep 4.7 s / GloVe 19.9 s / GIST 60.7 s），重复调用成本相同，不是增量；应放在灌库批次之间/维护窗口，而不是每次 commit；
- Python 的 `lakesoul.index.compact_index()` 对 vector 返回 0（只对带 drift 语义的 text 索引生效），vector run consolidation 只由 worker 调度。

### 5.4 推荐运维模型

1. **在线期**：`--profile=online`（或写后 inline），保证写入与查询；合并/GC 不在线做；
2. **低峰维护窗口**：切到 `--profile=maintenance --once`（或常驻 maintenance），让 watermark 发现 run 债务并收敛；完成后 `--stats`/segment 数验证；
3. **批次之间**：如用 `vector_index_maintenance=deferred`，在批末调用 `table.build_vector_index()`；漂移明显时用 `rebuild_vector_index()`；
4. **rebuild/窗口之后**：执行 `gc_vector_index_objects(grace_seconds≥300)`（或 datafusion worker 的 GC），把目录压回 live generation 大小；
5. **大维度/大 shard**：把 `LAKESOUL_VECTOR_MEMORY_BYTES` 调到能装下 live index（例如 GIST-960 1M 用 8 GiB），否则查询会退化成反复 I/O（与 compaction 本身无关）。

---

## 6. 复现与证据

- 基准与脚本：`python/examples/vector-search/ann_hdf5_bench/`
  - `results/SUMMARY.md`（50k 组）、`results/scale/SUMMARY.md`（全量规模）、`results/bulk-maintenance/SUMMARY.md`（deferred + GC）
  - `ann_hdf5_bench.py`、`verify_maintenance.py`；本文件的 before/after 数字来自该目录 README 与三份 SUMMARY
- 教程：`python/examples/vector-search/tutorial/vector_upsert_compaction.ipynb`（概念 + 两种自动维护形态）、`vector_upsert_compaction_bench.ipynb`（upsert/compaction 计时口径）
- 设计/实验记录：`rust/lakesoul-datafusion/benches/vector_upsert_compaction_improvement_plan.md`
- 相关提交（便于追根因）：
  - `3f5807a6 vector: let incremental commits use the index-key fast path`
  - `6e2a6713 vector: keep per-segment coverage on delta commits`
  - `ea47e323 vector: apply the auto-rebuild drift policy in the python maintenance path`
  - `ee1ec17d bench: record detailed upsert/compaction timings and full-scale runs`
  - `75225752 vector: add index-generation GC and benchmark the maintenance schedules`

> 注意：不同机器/负载下绝对数值会变化；before/after 对比均来自同一目录的同一套基准（50k 组或全量组），相对改善可信。GIST-960 的 249/470 ms 与 24 ms 的差异是 L1 缓存预算问题，已在 README 中给出 `LAKESOUL_VECTOR_MEMORY_BYTES=8GiB` 的复测（19/20 ms）。

