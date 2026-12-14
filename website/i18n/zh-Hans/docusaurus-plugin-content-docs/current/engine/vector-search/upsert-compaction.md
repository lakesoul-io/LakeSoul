---
sidebar_position: 8
sidebar_label: Upsert 与 Compaction
---

# Upsert 与 Compaction（向量索引维护）

本页讲**向量索引在持续 upsert 的表上如何保持可用**：写入时索引做什么、由谁在什么时候补建、索引段如何合并（compaction）、什么时候必须重训、如何观测与回收。索引本身的构建参数见 [IVF-RaBitQ 构建优化](ivf-rabitq-build.md)，查询参数见[查询优化](query-optimization.md)，实测数据见[性能基准](benchmarks.md)。

读完后你应该能回答五个问题：

1. 写入数据后，为什么索引没有立刻可用？查询还对不对？
2. 谁在后台建索引，怎么部署，怎么确认它在工作？
3. 索引段为什么会变多，compaction 具体改了哪些对象，代价多大？
4. 什么时候必须整 shard 重训，而不是继续做局部合并？
5. 索引目录一直变大怎么办，哪些参数可以调？

## 0. 先对齐四个词

索引侧的概念不多，但这四个词贯穿全文。后文一律使用这里的叫法。

| 词 | 含义 | 在存储上的样子 |
|---|---|---|
| **源覆盖证明**（source proof） | 一条随索引提交写入的元数据，声明“这次索引覆盖了当前快照里的哪些数据文件” | 与索引提交同事务写入，查询按它判断能否直接用索引 |
| **段**（segment） | 索引最小的可读对象：一批主键 + 向量编码（v0 编码），按 cluster 组织 | `_vector_index/<列名>/<分桶>/<代>/...` 下的对象 |
| **cluster（聚类桶）** | IVF 的聚类单元，`nlist` 个；一个 cluster 可以对应多个段 | 段内的 cluster 编号 |
| **代**（generation） | 一次**全量重训**产生的索引版本。局部合并只在同一代内进行，切换代才是全局重训 | 路径中的 `<代>`，原子切换 |

> 名称说明：表属性里这个模式叫 `deferred`（字面“延后”）。本文称它为**「先提交、后建索引」**，或者动作**「后台补建」**——含义只有一个：**写入只提交数据，索引由后台进程事后再建**。数据层（数据文件、事务/CAS、MOR/CDC、快照、分区、catalog）完全不变。

## 1. 结论：写入只提交数据，索引由后台补建

一次写入只做两件事：写不可变数据文件、提交元数据。索引不在写路径里。

![先提交、后建索引的完整生命周期：写入路径只提交数据文件与元数据；后台 worker 通过 claim/lease 认领维护队列，先做 catch-up 建 delta 段并发布源覆盖证明，再按水位做同代局部合并、按 mutation 链比例重训；查询在索引缺失或落后时仍返回精确 top-k](./img/vector-upsert-lifecycle.zh.svg)

三条不变量，后文所有细节都由此推出：

1. **数据提交不等索引。** 索引发布失败不回滚数据，也不阻塞下一次写入；索引是可重建的 sidecar。
2. **查询正确性不依赖索引。** 索引只提供“候选主键”，最终距离由数据列计算；索引缺失或未覆盖的文件按精确扫描补齐。
3. **维护只写索引对象与索引元数据。** 不碰数据文件、不碰事务，只经过 `index_shard` / `index_commit` / `index_source_snapshot` / `index_read_lease` 与 `_builds/…` staging。

由此得到一个重要推论：**索引“落后”是正常状态，不是故障**。落后时查询变慢（精确扫描），但结果正确。

## 2. 从写入到可检索：一个完整例子

下面用一张小表走完“建表 → 写入 → 索引未就绪 → 补建 → 可检索”。Python 与 psql 两种写法等价。

### 2.1 建表

Python：

```python
from lakesoul import LakeSoulCatalog
import pyarrow as pa

catalog = LakeSoulCatalog.from_env()
table = catalog.create_table(
    "demo_vec",
    path="file:///tmp/demo_vec",
    schema=pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("vec", pa.list_(pa.float32(), 8)),
        pa.field("payload", pa.int64()),
    ]),
    primary_keys=["id"],
    hash_bucket_num=1,
    vector_index=[{"column": "vec", "dim": 8, "nlist": 64}],
)

print(table.properties["vector_index_maintenance"])  # deferred
print(table.properties["vector_maintenance_mode"])   # balanced
print(table.properties["vector_index_available"])    # False
```

psql 等价写法：

```sql
CREATE TABLE demo_vec (
  id      bigint primary key,
  vec     vector(8),
  payload bigint
) WITH (
  vector_index_columns = '[{"column":"vec","dim":8,"nlist":64}]'
);
```

建表时系统自动写入三个属性，不需要手工设置：

| 属性 | 自动值 | 作用 |
|---|---|---|
| `vector_index_maintenance` | `deferred` | 声明这个索引由后台补建；**显式写 `inline` 会直接报错** |
| `vector_maintenance_mode` | `balanced` | 让维护 worker 接管这张表（否则只有一次性构建） |
| `vector_index_available` | `false` | 告诉查询规划器：索引还没发布，先别走索引路径 |

试图恢复旧的写内建模式会得到明确报错：

```text
ERROR: vector_index_maintenance="inline" is no longer supported;
       vector indexes are maintained by the deferred worker
```

### 2.2 写入数据

```python
rows = pa.table({
    "id": list(range(10_000)),
    "vec": [[i * 0.001 + d for d in range(8)] for i in range(10_000)],
    "payload": list(range(10_000)),
})
table.write_arrow(rows)   # 只提交数据；1000 轮实测单轮写入中位 53 ms
```

这一步结束后：数据文件和元数据已经提交（`SELECT count(*)` 立刻能看到 1 万行），但索引目录里还没有可用的索引提交。

### 2.3 确认“索引未就绪，但查询正确”

```python
print(table.properties["vector_index_available"])   # False
result = table.search([0.0] * 8, top_k=3)           # 正确，走精确扫描
```

用 `EXPLAIN` 看计划：此时**不出现** `LakeSoulVectorSearchExec`，是普通扫描 + 排序：

```python
session = catalog.session()
sql = table.to_sql([0.0] * 8, top_k=3)        # 实际要执行的 SQL
print(session.explain(sql))                   # 计划里没有 LakeSoulVectorSearchExec
```

### 2.4 补建索引（三种入口，按场景选）

```bash
# 入口 A：常驻维护进程（生产推荐），见第 3 节
lakesoul-vector-maintenance --profile maintenance

# 入口 B：只处理一轮就退出（运维/测试/一次性补数据）
lakesoul-vector-maintenance --once --table-id <table_id>

# 入口 C：只做补建、不做后续合并（pg 端点内置的就是它；这里常驻）
lakesoul index_runner --index-maintenance-poll-ms 5000
```

若希望“写完立刻可检索”，用显式构建（一次性、同步，不属于后台维护）。注意两个入口语义不同：

```python
table.build_vector_index()      # legacy coverage-only：不写 source proof，deferred/balanced 表仍不走验证过的单条快路径
table.rebuild_vector_index()    # 与 worker/REINDEX 同路径：发布源覆盖证明并推进 epoch（推荐）
```

psql 也可以：首次 `CREATE INDEX` 就是显式构建，`REINDEX TABLE` 是重建。

```sql
CREATE INDEX demo_vec_idx ON demo_vec USING hnsw (vec);
REINDEX TABLE demo_vec;
```

### 2.5 确认索引已可用

```python
print(table.properties["vector_index_available"])   # True
print(session.explain(sql))                          # 计划中出现 LakeSoulVectorSearchExec
```

也可以直接看维护队列水位（只读诊断，不会认领或修改任何数据）：

```bash
lakesoul-vector-maintenance --stats --table-id <table_id>
```

```json
{
  "table_name": "demo_vec",
  "partition": "",
  "state": "idle",
  "requested_actions": 0,
  "desired_source_version": 12,
  "completed_source_version": 12,
  "pending_versions": 0,
  "index_epoch": 3,
  "completed_index_epoch": 3,
  "pending_epochs": 0,
  "attempts": 0,
  "last_error": null,
  "lease_owner": null,
  "age_ms": 812.4
}
```

判读方式很直接：`pending_versions` / `pending_epochs` 归零、`state` 回到 `idle`，说明已经追上；`last_error` 非空说明重试中，需要看 worker 日志。

## 3. 谁在建索引：两个角色、三种部署

后台有**两个不同职责**的进程，容易混淆，先分清：

| | 索引 runner（`lakesoul index_runner`） | 向量维护进程（`lakesoul-vector-maintenance`） |
|---|---|---|
| 职责 | 补建**尚未被覆盖**的数据文件（catch-up 的基础形态） | 完整维护：catch-up + 局部合并 + 比例重训 |
| 触发 | 按 `index_maintenance=deferred` 扫表 | 认领维护队列（`INDEX_CATCHUP` / `CONSOLIDATE`） |
| 适合 | pg 端点内置、最简部署 | 长跑 upsert 表的日常维护 |
| 是否幂等 | 是（按源覆盖证明跳过已覆盖文件） | 是（claim/lease 保证同一 shard 只有一个 owner） |
| 覆盖的表 | `index_maintenance=deferred` 的表（多为文本索引/旧表） | `vector_index_maintenance=deferred` 的表（新表默认） |

> 关键区别：**新表的向量索引不会由 `index_runner` 接管**——它只扫 `index_maintenance=deferred`。新表要自动维护，必须跑 `lakesoul-vector-maintenance`（或显式 `build_vector_index()` / `REINDEX TABLE`）。只部署 pg 端点时，向量索引只能靠显式构建。

### 3.1 部署方式

**方式一：pg 端点内置（默认）**

pg 端点默认 `--index-maintenance-executor local`，会拉起一个 `index_runner` 子进程，无需额外部署：

```bash
lakesoul pg_endpoint --warehouse-prefix s3://bucket/lakesoul ...
```

**方式二：外部独立进程（Kubernetes Deployment 等）**

```bash
lakesoul pg_endpoint --index-maintenance-executor external ...
# 然后在别处常驻
lakesoul index_runner --index-runner-id index-runner-0 \
  --index-maintenance-poll-ms 5000 --index-lease-ttl-ms 60000
```

`external` 模式下端点自己不做补建，只提示需要外部 runner；`off` 模式完全关闭（查询会一直回退精确扫描）。

**方式三：向量维护进程（balanced 表的推荐形态）**

```bash
# 先准备元数据与服务凭据（见 3.2）
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test
export LAKESOUL_PG_PASSWORD=lakesoul_test

# S3/对象存储用 CoreArgs 的同名参数与环境变量
export LAKESOUL_WAREHOUSE=s3://lakesoul-data/warehouse
export AWS_ENDPOINT=http://127.0.0.1:9000
export AWS_BUCKET=lakesoul-data
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...

# 生产常驻：一个进程可服务所有表（省略 --table-id）
lakesoul-vector-maintenance --profile maintenance

# 只跑一张表
lakesoul-vector-maintenance --profile maintenance --table-id <uuid>

# 一次性把债还完再退出
lakesoul-vector-maintenance --once

# 显式排队一次 CONSOLIDATE（不写数据，只触发向量侧合并）
lakesoul-vector-maintenance --table-id <uuid> --trigger-consolidation
```

对象存储选项也可以放文件，避免命令行泄露密钥：

```bash
lakesoul-vector-maintenance --profile maintenance \
  --object-store-options /etc/lakesoul/object-store.json
```

### 3.2 权限要求

worker 必须以**能发布向量元数据**的角色连接：元数据表 owner，或 `BYPASSRLS` 服务角色。

- RBAC 部署中，租户 session 调用 `--once`、`--trigger-consolidation` 或显式 GC 会被拒绝（或准入后不回收任何对象）；
- 租户可以写数据、写文本索引行、读向量元数据，但**不能**发布/回收向量元数据。

具体角色见[工作空间与 RBAC](../../operations/workspace-and-rbac.md#索引元数据与向量维护)。

### 3.3 租约、幂等与日志

- 一个 shard 同一时刻只有一个 claim/lease owner（`claim_maintenance_actions`）；staging 产物带 lease token，发布前校验源覆盖证明/guard/epoch。
- 提交用 CAS；发现源数据或索引头已变化就放弃并重试，**不会覆盖别人的产物**。
- 因此多开几个 worker 是安全的：它们只会互相空转，不会重复写。
- 启动日志可确认在工作：

```text
INFO index maintenance runner started runner=index-runner-2742916 poll_ms=5000 lease_ttl_ms=60000
INFO start serving on 127.0.0.1:... (max_connections=...)
```

失败时会带 `namespace` / `table` / `error` 打 `deferred index build failed`，重试次数与 `last_error` 可在 `--stats` 里看到。

## 4. 一轮维护到底做了什么

### 4.1 catch-up：数据文件 → 索引覆盖

1. worker 先**对账**：比较每个分区元数据的 `desired_source_version` / `completed_source_version`、索引 epoch 与数据水位，发现落后就 `enqueue_maintenance` 入队（写路径本身不入队），随后按 claim/lease 认领；
2. 读取新数据文件，**按文件在提交中的顺序**建立 source rank（这个顺序决定同一主键的覆盖优先级，不能打乱）；
3. 对“未被现有索引覆盖”的文件构建 delta 段，写入 staging；
4. 在一个事务里提交新的 `index_commit` + `index_source_snapshot`（源覆盖证明）；
5. 发布后 `vector_index_available` 与 epoch/guard 保持一致，查询可立即使用该索引。

**只处理未覆盖文件**是这套机制能反复运行的关键：重复执行、并发执行、崩溃后重跑都不会重复建同一批文件。

### 4.2 为什么还需要 compaction

catch-up 每轮只追加“新文件对应的 delta 段”，并不重写旧段。写入持续发生，一个 cluster 会逐渐累积多个段：

- 查询要读的段数（segK）随写入轮数线性增长，延迟跟着涨；
- 每段都有自己的头/元数据，索引目录对象数膨胀；
- 段太多时元数据发布本身也会变重。

compaction 就是**把同一代内、同一 cluster 的多个段合并成一个更大的 v0 段**，把 segK 压回常数级。它**不改 generation，不重训 centroid**——那是第 4.4 节的重训。

这套问题在文献里有成熟的名字与解法。SPFresh（SOSP'23）把这类维护称为 **LIRE：Lightweight Incremental RE-balancing**，并明确把它视为"高维空间中的一种 compaction"（论文原话：*Essentially, LIRE can be considered as an efficient compaction technique in the high-dimensional space*）。论文针对的正是上面的现象：

- 基于 cluster 的索引（如 SPANN）每次更新只在"最近的 posting"尾部追加，单次代价很小；
- 但 posting 会变长（查询要扫更多向量，尾部延迟上升），质心却固定不变（分布漂移后 recall 下降）；
- 业界普遍做法是周期性**全局重建**兜底：论文实测 10 亿向量的 DiskANN 重建需要 1100 GB 内存、32 核、2 天。

LIRE 用五个操作替代全局重建，核心是维持 **NPA（nearest posting assignment）**——每个向量都应属于离它最近的 posting：

| 操作 | 论文中的触发与做法 |
|---|---|
| `Insert` / `Delete` | 外部接口：新向量追加到最近 posting 尾部；删除记版本（version map / 墓碑），查询过滤，物理删除留到局部重建 |
| `Split` | posting 超过长度上限时一分为二（生成两个新质心），随后触发 reassign |
| `Merge` | posting 低于下限时与最近的 posting 合并、删掉一个质心，随后触发 reassign |
| `Reassign` | 只搬"边界向量"：用两条 NPA 必要条件筛出可能因新质心而归属变化的少量向量，重新编码到最近的 posting |

论文还证明了 split-reassign 会收敛，并用 in-place updater、local rebuilder、block controller 三个模块把维护挪出前台更新关键路径（版本化的块保证查询看到一致的 posting 视图）。这些机制与我们的实现有明确对应关系，见 4.3 末尾的对照表。

### 4.3 一次局部合并（LIRE）具体改了什么

![一次局部合并：cluster C7 的 base 段与两个 delta 段（segK=3）在同一个 generation 内被折叠成一个 v0 段（segK=1）；读 base 与 delta、应用 mutation 链、按 source rank 取每个主键的最新向量、重新编码；发布时只替换 C7 的段列表，其他 cluster 仍指向原段，本轮被合并的 cluster 打进一个 pack 对象](./img/vector-compaction-fold.zh.svg)

对一个“需要合并”的 cluster：

1. 读出该 cluster 当前的 base 段与所有 delta 段；
2. 应用 durable mutation 链（记录自上次重训以来变更过的主键），保证最终可见版本正确；
3. 按段顺序解析出每个主键的**最新**向量；
4. 重新编码成一个**新的 v0 base 段**（同一代的编码参数，不解码重训）；
5. 写入 staging，一个发布里把所有被合并的 cluster 打成**一个 pack 对象**（减少对象数）；
6. 以**原子布局替换**发布新的 commit：只替换被触达 cluster 的段列表，**未触达的 cluster 仍指向原段**；
7. 旧段不会立刻删除，等新一代切换 + 读租约释放 + grace 之后由 GC 回收（见第 7 节）。

关键性质：

- **代价与“被触达 cluster 的当前数据量”成正比**，与整 shard 数据量无关；
- **查询不会看到半个合并**：发布是原子的，读取要么全看到旧布局、要么全看到新布局；
- **不影响数据文件**：合并的输入是索引段与 mutation 链，不读也不写数据文件。

#### 与 LIRE 论文的对应关系

我们的实现保留了 LIRE 的完整工具集，但**默认路径是其中一个简化子集**：

| LIRE（SPFresh，SOSP'23） | LakeSoul 实现 | 默认启用 |
|---|---|---|
| `Insert`：追加到最近 posting | 写路径追加数据文件；catch-up 为未覆盖文件写 delta 段（写路径本身不建索引） | 是 |
| `Delete`：version map / 墓碑 | durable mutation 链 + 查询期可见性掩码；物理丢弃发生在折叠或重训时 | 是 |
| `Split`：posting 过长一分为二 | `split_cluster`：最远点初始化 + Lloyd 迭代，要求平衡比 `min/max ≥ 0.4`（最多 2048 次单点搬迁）；`LAKESOUL_VECTOR_CLUSTER_SPLIT=1` 显式触发 | 否（legacy 显式开关） |
| `Merge`：与最近 posting 合并 | 只合并**最近质心对**，且两个 cluster 的行数都不超过 shard 平均 × 比例（`LAKESOUL_VECTOR_MERGE_MAX_RATIO`）；新质心为加权均值；`LAKESOUL_VECTOR_CLUSTER_MERGE=1` | 否（legacy 显式开关） |
| `Reassign`：NPA 两条必要条件 | `cluster_maintenance.rs` 实现 Eq1/Eq2：旧 posting 中"仍可能以旧质心最近"的向量、邻居 posting 中"可能被新质心反超"的向量才进入检查；只重编码这部分边界向量 | 否（legacy 显式开关） |
| 局部重编码（local rebuilding） | 同代折叠：把收到 delta 的 cluster 重编码成新的 v0 段，**不改质心** | 是（balanced 默认） |
| version map / block controller | 不可变段对象 + `index_commit(generation, version)` 的 CAS + `index_read_lease` + 原子布局替换 | 是 |
| 全局重建兜底 | 按 mutation 链比例触发整 shard 重训（新 generation） | 是 |

三个关键差异，决定了我们的默认路径与论文不同：

1. **对象存储不支持原地改写**。论文在本地 SSD 上原地改 posting；我们写不可变段再原子替换布局，因此"把多段折叠成一段"比"split/merge 原地改写 posting"更贴合存储模型。
2. **我们是 append-only + LSM 风格的 delta**。论文插入直接进 posting，不存在"段越积越多"的问题；我们必须把 delta 收敛，否则 segK 随写入轮次增长。
3. **全局漂移的兜底不同**。论文靠持续的 LIRE 让质心贴合分布；我们在折叠之外用"mutation 链比例 → 新 generation 重训"兜底（第 4.4 节）。

因此：**LIRE 是完整协议，本文的"同代折叠"是它在不可变对象存储上的默认子集**；需要改变 cluster 的划分或数量时，才使用 legacy 的 split / merge / reassign 开关（它们会改写 selector 与 cluster 归属，代价明显高于折叠）。

> 参考：Xu et al., *SPFresh: Incremental In-Place Update for Billion-Scale Vector Search*, SOSP 2023（[ACM DL](https://dl.acm.org/doi/10.1145/3600006.3613166)、[arXiv:2410.14452](https://arxiv.org/abs/2410.14452)）。

### 4.4 什么时候必须全量重训（新 generation）

局部合并会把 delta 折叠进 base，因此“delta 占比”这个漂移信号会消失。如果把合并做到底，centroid 就永远停在第一次训练的结果上，长期 upsert 会让探测质量下降。

所以重训改用**durable mutation 链**作为信号：

```text
自上次重训以来变更的主键数 / 存活主键数 > shard_max_delta_ratio（默认 0.1）
```

- mutation 链由写入侧记录，**局部合并不会清空它**，只有重训会清空；
- 触发后：重跑 k-means → 新 generation → 原子切换 → 应用 mutation → 清空链 → 重布局对象；
- 节奏随**变更比例**而非绝对行数：10 万行每轮变更 2%，约 4~5 轮触发一次；
- 1000 轮 SIFT 长跑（10 万 → 60 万行）实测共 **46 次重训**，约每 21 轮一次。

未开启 balanced 维护的表仍按 per-cluster 的 `max_delta_ratio`（默认 1.0）判断，含义是“某个 cluster 的 delta 占比超过阈值就重建”。

![重训与回收：同一 generation 内 delta 不断追加、局部合并只折叠段而不清空 mutation 链；当 stale/live 超过 shard_max_delta_ratio 时整 shard 重训并原子切到新 generation、清空链；旧代对象要等读租约与 grace 过期后才能被自动或显式回收——自动回收在长跑中常因历史预算与同代排除而 defer，需要显式 GC 兜底](./img/vector-compaction-retrain-gc.zh.svg)

### 4.5 合并的准入预算（一轮最多做多少）

每轮合并都在预算内执行，超出就留给下一轮，避免维护进程拖垮对象存储：

| 预算 | 默认 | 含义 |
|---|---:|---|
| `max_shards` | 8 | 一次 claim 最多触碰多少 shard |
| `max_runs` | 4 | 一次 claim 最多准入多少次合并（含失败尝试） |
| `max_runs_per_publication` | 4 | 一次发布最多合并多少段（实测 2→4 把维护窗口从 78.7 s 降到 52.1 s） |
| `max_attempts_per_shard` | 2 | 同一 shard 一轮最多尝试次数 |
| `max_segments` | 4096 | 一次 cut 的段描述符上限 |
| `max_metadata_bytes` | 4 MiB | 一次 cut 的元数据字节上限 |
| `max_proof_bytes` | 2 MiB | 源覆盖证明序列化上限 |
| `max_mutation_records` | 64 | 一次合并携带的 mutation 记录上限 |
| `max_input_bytes` / `max_output_bytes` | 32 MiB / 32 MiB | 单次编码合并的输入/输出上限 |
| `max_rows` | 32,768 | 单次合并的最大行数 |
| `max_duration` | 20 s | claim 的准入时限（已准入的上传/发布会跑完） |

这些预算不是可调项而是**安全阀**：它们保证一次维护不会因为一张超大表而长时间占用对象存储与元数据事务。

### 4.6 什么时候会触发合并（watermark 信号）

开启 balanced 维护后，合并由**真实水位**驱动，而不是只看“有没有债”：

| 信号 | 默认阈值 | 含义 |
|---|---:|---|
| `target_segments` | 8 | 单 cluster 段数超过此值需要合并 |
| `target_bytes` | 8 MiB | 单 cluster 已编码 delta 字节超过此值需要合并 |
| `target_mutation_records` | 16 | mutation 链长度超过此值（陈旧记录代理指标） |

三个信号任一超阈值，该 shard 就进入本轮合并候选；`--trigger-consolidation` 则是人工无视水位直接排队一轮。

### 4.7 online / maintenance 两个 profile

| | `--profile online` | `--profile maintenance` |
|---|---|---|
| 轮询间隔 | 50 ms | 20 ms |
| bounded consolidation | 关闭（只做 catch-up） | 开启 |
| watermark consolidation | 关闭 | 开启 |
| 每 cluster 段数目标 | 8 | 2 |
| 适用 | 写入优先，维护让路 | 维护优先，追赶债 |

选型建议：**写入密集时段用 online，维护窗口用 maintenance**；一个常驻进程也可以固定用 maintenance，代价是写尾延迟略差。实测 maintenance profile 把 1008 段收敛到 760 段、发布次数 996 → 510、ANN recall 0.975 不变。

**online 到底会不会合并？** 不会。online 会设置 `LAKESOUL_VECTOR_DEFER_CONSOLIDATION=1`，worker 认领到带 `CONSOLIDATE` 的 claim 时**只把它标记为完成、不执行任何合并**（这是为了让合并不占用写入排空通道）。因此：

- **只部署 online = 从不做 compaction**。段数在两次重训之间会持续上涨，查询延迟随之上升；
- 段数并非无界：catch-up 阶段的重训不受该开关影响，mutation 链比例超阈值时会整 shard 重训、写全新 base，段数被重置回每 cluster 1 段。写少或变更比例长期低于 0.1 的表不会触发重训，这类表**只能靠 maintenance 窗口合并**；
- 合并请求被"应答完成"后，只有出现新的数据版本才会重新排队。若想立刻补一轮合并，用 `lakesoul-vector-maintenance --table-id <uuid> --trigger-consolidation`（需 maintenance 配置的 worker 执行）。

所以生产上的两种正确形态是：① 常驻 maintenance（写尾延迟略差、段数恒定）；② 写高峰跑 online、低峰跑 maintenance 定时任务追债。实测 maintenance profile 把 1008 段收敛到 760 段、发布次数 996 → 510、ANN recall 0.975 不变。

> `--profile` 会把四个 catch-up 开关按窗口一次性写好（`LAKESOUL_VECTOR_DEFER_CONSOLIDATION`、`LAKESOUL_VECTOR_LAGGING_PUBLICATION`、`LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS`、`LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET`）。手工改这些环境变量属于高级调参，先看 [性能基准](benchmarks.md) 的对照数据。

### 4.8 观测一次合并

```bash
# 队列水位：pending_versions / pending_epochs / attempts / last_error
lakesoul-vector-maintenance --stats --table-id <uuid>

# 物理水位：当前 shard 的段数、字节数（最多 4096 个 shard）
lakesoul-vector-maintenance --stats --stats-shard-limit 128 --table-id <uuid>
```

对象存储读写计数（合并写放大）在进程退出时打印：

```bash
export LAKESOUL_VECTOR_IO_ACCOUNT=1
lakesoul-vector-maintenance --once
# VECTOR_IO_ACCOUNT {"gets":...,"put_bytes":...,"segment_gets":...,"data_bytes":...}
```

`segment_*` 是索引段 IO，`data_*` 是数据文件 IO——合并只应该让前者增长。

## 5. 索引没就绪时，查询会发生什么

分三种情况，行为都正确，只是路径不同：

| 情况 | 规划器行为 | 结果正确性 |
|---|---|---|
| 从没发布过索引（`vector_index_available=false`） | 完全不走索引，普通扫描 + 排序 | 精确结果 |
| 已发布索引，但之后又有新数据提交 | 走索引取候选，**对未被索引提交覆盖的活动文件额外做精确打分** | 精确结果（这是“索引落后”最常见形态） |
| 索引 epoch/guard/证明不一致，或 CDC 表 | 回退精确扫描 | 精确结果 |

第二条是这套设计的核心保障：索引提交是**绑定到某个快照**的，查询用的是“已覆盖文件 + 未覆盖文件精确补分”的混合读，因此不存在“索引看不到新数据”的错答。

确认方式：

```python
table.properties["vector_index_available"]        # 索引是否可用
session.explain(table.to_sql(query, top_k=10))    # 计划里是否出现 LakeSoulVectorSearchExec
```

读取端还有一层保护：查询会持有 `index_read_lease`，GC 与同代段回收必须等租约释放 + grace 之后才动手，长查询不会被“回收掉正在读的对象”。

## 6. 参数与调优

| 属性 / 参数 | 默认 | 说明 | 什么时候改 |
|---|---|---|---|
| `vector_index_columns` | 无 | 向量索引声明（JSON 数组） | 建表/加列时 |
| `vector_index_maintenance` | `deferred`（自动写入） | **唯一支持的模式**；显式 `inline` 直接报错 | 不要改 |
| `vector_maintenance_mode` | `balanced`（自动写入） | 让维护 worker 接管该表 | 不需要时可移除，退化为手动构建 |
| `vector_index_available` | `false`（发布后置 `true`） | 查询规划开关，由系统维护 | 不要手改 |
| `shard_max_delta_ratio` | 0.1 | 整 shard 重训阈值（比例，与数据量无关） | 召回下降时调小（更频繁重训，成本更高） |
| `max_delta_ratio` | 1.0 | 非 balanced 表的 per-cluster 重建阈值 | 只在非 balanced 表上有意义 |
| `--profile` | `maintenance` | `online`（50 ms，仅 catch-up）/ `maintenance`（20 ms，含合并） | 写入优先用 online |
| `--table-id` | 无（全部表） | 限定进程服务范围 | 按表隔离维护时 |
| `--stats-shard-limit` | 0 | `--stats` 时附带物理水位（需 `--table-id`，上限 4096） | 排查段数问题 |
| `--max-segments-per-cluster` | 由 profile 决定（online 8 / maintenance 2） | 每 cluster 保留段数目标（隐藏高级参数） | 一般不要动 |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | 依部署 | 向量进程内存预算（L1） | 大索引/高并发查询 |
| `LAKESOUL_VECTOR_CACHE` | 关闭 | 段缓存总开关（读路径加速） | 长跑建议开启 |
| `LAKESOUL_CACHE_SIZE` / `LAKESOUL_CACHE_PATH` | 0 / 未设置 | L2 段缓存大小与路径 | 配合上一条 |

调优三条经验：

1. **写入规模大、churn 高**：缩短维护进程轮询或按表拆多个进程（claim 保证不重复），必要时用 maintenance profile 追债。
2. **召回随时间下降**：先确认是否触发过重训（`--stats` 的 `index_epoch` 是否增长）；必要时临时调小 `shard_max_delta_ratio`。
3. **CDC / 删除多的表**：维护进程不会自动接管这类表的向量索引，需要显式构建；查询结果始终由原生 MOR/CDC 语义决定。

## 7. GC：索引对象为什么要单独回收

索引对象是 MVCC 风格的不可变对象：每次发布写新的 pack / commit / 源覆盖证明，被更新版本取代的旧对象就变成垃圾。这与数据文件的生命周期不同，**不会因为数据提交而被顺带清掉**，需要单独回收。

有两条回收路径：

**1）自动回收（worker 内，默认关闭）**

```bash
lakesoul-vector-maintenance --table-id <uuid> --vector-gc-auto
```

按 generation/lease/grace 做有界回收。注意它需要限定表范围，且默认关闭。

**2）显式回收（推荐，可控）**

Python（单表、一次性）：

```python
table.gc_vector_index_objects(column="vec", grace_seconds=300.0, keep_generations=1)
```

CLI（分页、可断点续跑，适合大表维护窗口）：

```bash
lakesoul-vector-maintenance \
  --table-id <uuid> \
  --gc-vector-index-pages --apply-vector-gc \
  --gc-cursor-file /var/lib/lakesoul/gc-cursor.json \
  --gc-pages 4 --gc-page-shards 2 --gc-page-objects 256
```

`--apply-vector-gc` 是删除的二次确认，缺了它命令会直接报错；`--gc-cursor-file` 记录进度，重跑继续。

**长跑的实测限制（已定位，不是猜测）**

- `retire_vector_objects` 有 **1024 次提交 / 16 MiB segments-json** 的历史预算；每轮局部合并写一条描述上千个段的 commit，几百轮后历史达 ~125 MiB，自动回收会保守 defer；
- 1000 轮长跑中自动回收跑了 **7,330 次 pass、`objects_deleted=0`**；
- 分页显式回收也受同一准入限制，且协议**刻意排除同代替换对象**——同代的旧 pack 要等 generation 切换后才能回收。所以清理平台的“高度”由重训周期（约 20 轮）决定。

**验证过的运维配方**

1000 轮 SIFT 长跑中，每 3 分钟执行一次 `gc_vector_index_objects(column="vec", grace_seconds=0.0, keep_generations=1)`：

- **197 次 pass，回收 26,334 objects / 30.7 GB**；
- 索引桶从峰值 ~1.24 GB 压到 **240–880 MB** 平台；磁盘稳定在 12–29 GB；
- 查询不受影响：recall 0.9823–0.9909、p50 中位 2.89 ms、segK 恒为 1。

`grace_seconds=0` 只适合可控基准/维护窗口；生产建议用覆盖读保护窗口的 grace（如 300–3600 s），或在低峰窗口执行。

**桶体积怎么变化：模型与 SIFT 1000 轮实测**

索引目录（下文称"桶"）不是一直线性增长，也不是恒等于存活数据量。它由三部分构成：

```text
Dir(t) = L(t) + R(t) + O(t)

L(t)  ｜存活索引字节   ≈ rows_live(t) × b_v           （b_v = 每向量编码开销）
R(t)  ｜已发布但未回收  = Σ bytes(已发布且未回收的 pack/commit/证明)
O(t)  ｜staging 孤儿与失败重试残留（正常应接近 0）
```

`R(t)` 的**增长**来自每次维护发布（同代折叠写新 pack + commit + 源覆盖证明），**下降**只发生在 GC 且对象满足"已换代 + 读租约释放 + grace 过期"。关键约束是：**同一代内被替换的旧 pack 不可回收**（协议刻意排除 same-generation replacement objects），所以两次重训之间 `R` 只增不减：

```text
平台高度(平台期) ≈ P × T_retrain
P        = 每轮发布新增字节 ≈ Σ(被本轮折叠的 cluster 的编码字节)
T_retrain ≈ 重训间隔（轮），默认由 shard_max_delta_ratio 决定（实测约 21 轮）
```

推论：**显式 GC 只回收"已过期"的对象，不能压低平台高度**；平台高度由"每轮发布量 × 重训周期"决定。要真正缩小，需要换代（重训/rebuild）后再 GC。

SIFT 1000 轮实验（`benchmarks.md` 第 5 节的同一组数据）：

| 项目 | 设置 / 结果 |
|---|---|
| 数据 | SIFT 100k → 600k 行，1000 轮 × 1500 upsert（1000 override + 500 append） |
| 索引 | nlist=1024、total_bits=7、`shard_max_delta_ratio=0.1`、`K=2`、balanced daemon |
| GC | 每 3 分钟显式 GC（`grace=0, keep_generations=1`） |
| 存活索引 `L` | 600k 行 × ≈300 B/行 ≈ **180 MB**（100k 时约 30 MB，可反推 `b_v`） |
| 平台期桶体积 | **240–880 MB** ⇒ 历史残留 `R` ≈ 60–700 MB |
| 隐含每轮发布量 | `P ≈ R / T_retrain ≈ 3–33 MB/轮`（600k 行时） |
| 重训次数 | 46 次（约每 21 轮一次），每次换代后旧代对象才进入可回收 |
| 周期显式 GC 累计 | 197 次 pass，回收 **26,334 objects / 30.7 GB** |
| 结束状态 | rebuild 后 815 MB（新旧代并存）→ 最终显式 GC 后 **568 MB / 135 packs**（≈4.2 MB/pack） |
| 自动回收 | 7,330 次 pass、`objects_deleted=0`：同代对象不可删 + 历史预算（1024 commit / 16 MiB）defer |
| 查询影响 | 桶体积从峰值 ~1.24 GB 压到平台后：recall 0.9823–0.9909、p50 中位 2.89 ms、segK 恒为 1 |

曲线形状分三个阶段，对照运维动作更容易判断：

| 阶段 | 特征 | 原因 | 该做什么 |
|---|---|---|---|
| ① 线性增长 | 桶体积随轮次近似线性上升，segK 也可能上升 | 发布速度 > 回收速度，或还没到换代 | 保持 worker 运行；确认 maintenance profile 在做折叠 |
| ② 平台 | 在 240–880 MB 区间波动 | 周期 GC 回收量 ≈ 发布量；剩余是"未换代不可回收"的对象 | 正常状态，不需要处理 |
| ③ 换代/重建后阶梯下降 | 先短暂上升（新旧代并存），GC 后陡降 | 新 generation 发布 → 旧代对象解锁 → 显式 GC 回收 | 重训/rebuild 后补一次显式 GC（如上面的 815 MB → 568 MB） |

> 不要把桶体积当成"索引数据大小"：存活部分只有约 180 MB，其余是历史对象与未换代残留。判断健康度看 `L`（≈行数×`b_v`）、`R` 的平台是否稳定、以及 `--stats` 的 `max_cluster_segments`，而不是看绝对值。

RBAC 部署中显式 GC 必须用服务角色连接；租户 session 的回收不会被准入，也不会删除任何对象。

## 8. 不变量与迁移

**不变量**

- 向量维护只写 sidecar 对象与向量专属元数据：**不改数据文件、事务/CAS、MOR/CDC、快照/时间旅行、分区、catalog 语义**；
- 索引发布失败不回滚数据，索引可随时重建；
- 写入路径不等待索引；查询正确性不依赖索引；
- 文本索引的写时维护不受影响，向量索引才是“先提交、后建索引”。

**从旧版本（写内建索引）迁移**

"迁移"不是搬数据：数据文件、快照、时间旅行、分区与 catalog 都不变。变化只有一处——旧版本在**写路径里同步构建/更新**向量索引，新版本把这件事交给后台维护 worker。所以迁移 = 让已存在的表重新获得"被维护的索引"，并发布一次源覆盖证明。

升级后旧表会发生什么：

- 写入不再触发任何索引构建。旧表不报错、数据照常提交，但**索引冻结在升级前的最后状态**；
- 若属性里还写着 `vector_index_maintenance=inline`：该值不再被执行，也不能再通过 DDL 设置（显式设置会被拒绝）；
- **旧表不会被自动接管**：worker 只处理同时具备 `vector_index_maintenance=deferred` 与 `vector_maintenance_mode=balanced` 的表，旧版本建的表两者都没有，写入也不会替它补上；
- 属性缺失时 `vector_index_available` 默认为 true，查询仍会尝试使用旧索引：已覆盖文件走索引、未覆盖文件精确补分——**结果正确，但索引不会再前进**。

三条迁移路线：

| 路线 | 做法 | 适合 |
|---|---|---|
| A. 交给后台 worker（推荐） | 把表属性补成 `vector_index_maintenance=deferred` + `vector_maintenance_mode=balanced`（新版本建表会自动写入；旧表目前没有对应的 ALTER 选项，需要更新元数据属性），然后跑一轮 `lakesoul-vector-maintenance --once` 或 `table.rebuild_vector_index()` 发布源覆盖证明，之后保持 worker 常驻 | 长期在线、持续写入 |
| B. 手工维护（legacy） | 不改属性：定期 `table.rebuild_vector_index()` / `REINDEX TABLE`（均发布源覆盖证明），或 `build_vector_index()` 做增量构建（只写 coverage-only 提交，验证过的快路径不生效） | 索引更新频率低、不打算部署 worker |
| C. 重建索引声明 | `SELECT lakesoul_drop_vector_index(...)` 之后 `ALTER TABLE ... SET (vector_index_columns = ...)` 重新声明（epoch+1、`vector_index_available=false`），再 `REINDEX TABLE` 构建 | 需要改索引列或参数（nlist/total_bits 等） |

验证迁移完成：

- `--stats` 显示 `pending_versions = 0`、`lease_owner` 为空；
- `EXPLAIN` 能看到索引扫描节点，而不是 exact ordered scan；
- `LAKESOUL_VECTOR_QUERY_TRACE=1` 的查询不再打印 fallback 原因。

## 9. 故障排查

| 现象 | 先看什么（命令） | 判读 |
|---|---|---|
| 查询一直走精确扫描 | `table.properties["vector_index_available"]`；`EXPLAIN VERBOSE` | 为 `false` 说明从未发布：跑 worker 或显式构建；为 `true` 仍无 `LakeSoulVectorSearchExec`，看是否 CDC 表或 epoch 不一致 |
| 写入后查询“看不到新数据” | `SELECT count(*)` 与索引 `--stats` 的 `completed_source_version` | 数据提交独立于索引；查询结果由数据决定，索引落后只影响延迟 |
| 队列一直有债 | `--stats --table-id <uuid>` 的 `pending_versions`/`pending_epochs`/`attempts` | `attempts` 持续增长且 `last_error` 非空：看 worker 日志；`lease_owner` 为空说明没有 worker 在跑 |
| 段数/延迟增长 | `--stats --stats-shard-limit 128 --table-id <uuid>` 看 `max_cluster_segments`；确认 profile | 段数不收敛：确认用的是 maintenance profile（含合并），或手动 `--trigger-consolidation` |
| 召回下降 | `--stats` 的 `index_epoch` 是否增长；`shard_max_delta_ratio` | 长期不增长说明重训没触发：链/比例信号被关掉，或表未启用 balanced 维护 |
| 索引目录持续增长 | 自动回收计数（`VECTOR_GC_AUTO` 日志）、是否安排显式 GC | 自动回收 defer 是已知限制，按第 7 节排显式 GC |
| 写入变慢 | 写路径是否还有显式 build；worker 负载；对象存储 IO | 写入不应包含任何索引构建；如仍有，检查调用方是否在写循环里调 `build_vector_index` |
| worker 起不来/无权限 | 启动日志与 `--stats` | RBAC 下必须用元数据 owner 或 `BYPASSRLS` 服务角色 |

## 10. 术语速查

| 术语 | 一句话解释 |
|---|---|
| 先提交、后建索引（`deferred`） | 写入只提交数据；索引由后台进程事后补建 |
| 源覆盖证明（source proof） | 索引提交里声明“覆盖了哪些数据文件”，查询据此判断是否可用 |
| catch-up | 把新数据文件纳入索引的过程 |
| delta 段 | 只包含新写入向量的段 |
| base 段（v0） | 合并后的段，包含主键与完整编码 |
| 局部合并（LIRE / compaction） | LIRE = SPFresh（SOSP'23）的轻量增量再平衡协议；本实现默认取其"局部重编码"子集：同一代内把某 cluster 的多个段重写成一个 base 段，不改质心 |
| 重训（retrain） | 重新 k-means，产生新 generation，全局替换 |
| mutation 链 | 记录自上次重训以来变更主键的 durable 对象，是重训信号 |
| segK | 一次查询需要读取的段数，应被合并控制在常数级 |
| `vector_index_epoch` | 索引声明的版本号，用于校验规划与发布的一致性 |
