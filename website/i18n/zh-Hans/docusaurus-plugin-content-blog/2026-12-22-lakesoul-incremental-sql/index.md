# LakeSoul 4.0 技术揭秘：SQL 增量计算

**用一条普通的 `INSERT ... SELECT` 持续维护结果表：算子覆盖、游标原子提交与 TPC-H SF100 实测。**

LakeSoul 4.0 是一个兼容 PostgreSQL 生态的新一代湖仓引擎，把数据接入、增量计算、向量与全文检索、SQL 执行和权限管理放在同一个引擎中。整体架构和定位可以看[《Agent 需要自己的湖仓，而不是一套更复杂的数据栈》](/zh-Hans/blog/2026/11/23/lakesoul-4.0-agent-lakehouse)；本文聚焦其中的 SQL 增量计算。

数据仓库里的派生表通常按固定周期重算：把同样的聚合、关联或窗口查询在全量数据上再跑一遍，覆盖结果，等待下一轮。当一轮只变化少量数据时，大部分计算都是重复工作。表越大、查询越复杂，全量重算越容易成为数据链路的主要成本。

LakeSoul 的增量 SQL 保持 SQL 写法不变。一条普通的 `INSERT ... SELECT` 第一次执行时构建目标表，之后的执行只读取上一次游标之后的源表提交，只写入发生变化的行。目标表仍然是普通的 LakeSoul 表。在真实数据链路里，这套设计最值得关注的是两点：一是能增量维护的 SQL 算子范围足够宽，二是用游标保证提交、重试、重建和并发写入下的一致性。

<!-- truncate -->

## 1. 一条语句，不是新的数据库对象

LakeSoul 没有引入 `CREATE MATERIALIZED VIEW`，也没有流表、动态表或单独的 refresh 命令。增量 SQL 就是普通表上的一条 `INSERT ... SELECT`，是否按增量执行由连接级开关控制：

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO daily_revenue (day, region, revenue)
SELECT date_trunc('day', o.ts) AS day,
       c.region,
       sum(o.amount) AS revenue
FROM orders o
JOIN customers c ON o.customer_id = c.id
GROUP BY 1, 2;
```

开关关闭时，同一条语句就是普通插入。`INSERT ... VALUES` 始终是普通插入，不受开关影响。

目标表本身是普通表，需要主键和 CDC 变更列，例如：

```sql
CREATE TABLE daily_revenue (
  day     date not null,
  region  text not null,
  revenue numeric(20,4),
  "rowKinds" text,
  PRIMARY KEY (day, region)
) PARTITIONED BY (day)
  WITH (hash_bucket_num = 4, use_cdc = true);
```

主键用来定位目标行，`rowKinds` 和 `use_cdc = true` 让引擎能够为源表中消失的行写入撤回记录。目标表仍然可以被 SQL、BI、Python、Spark、Flink 等直接读取，也可以按分区选择批量回填或增量维护。

LakeSoul 不内置调度器。什么时候执行由 Airflow、DolphinScheduler、cron 或应用决定，引擎只负责计算本次变化并保证提交一致。这一点和物化视图、流计算作业不同：不需要维护额外的视图对象、作业状态或专用调度。

## 2. 一次刷新如何发生

一次增量运行的流程：

```text
源表提交 ──► 变更窗口 ──► 查询 delta ──► 目标表 delta
                  │
                  └── 目标表提交后游标才推进
```

1. 引擎从目标表上次记录的游标开始，读取源表之后的提交窗口。
2. 根据窗口中的 insert/update/delete，计算查询结果中发生变化的行。
3. 将目标表 delta 和游标推进放在同一步提交。
4. 同一次运行重试时，引擎会识别已经消费过的窗口，跳过已写入的行。

第一次运行会从当前源表状态 bootstrap 目标表。之后每次运行只处理游标之后的新提交。如果查询定义发生变化、目标表 schema 发生无法协调的变化，或目标表状态丢失，下一次运行会从完整源表重建，并以一次原子提交发布。重建不会先清空用户可见的目标表，读取方不会看到空表。

游标一致性体现在几个操作细节里：

- **提交与游标原子推进**：目标提交和游标推进一起成功或一起失败，失败重试不会重复写入，也不会出现目标已写入但窗口被再次消费的情况。
- **顺序消费与重放安全**：每个消费过的源窗口记录在按目标表索引的 epoch 表中，重试同一窗口时直接跳过已处理部分。
- **分区感知**：如果源表按范围分区，运行只读取有新提交的源分区；目标表也只替换自己拥有的分区，其他分区保持不变。
- **并发控制**：同一目标表的两次运行由 per-target lease 串行化，后一次等待或失败；其他引擎在本次运行负责的分区写入提交会在运行前和提交前被检测到，发生冲突时运行失败，而不是静默覆盖。compaction 提交可以正常通过，其他分区的普通写入可以并发执行。
- **保留期感知**：一次运行需要游标到当前之间的源表历史版本。清理任务需要感知最慢游标并保留这段历史；如果历史缺失，本次运行会失败，下一次运行会从当前状态重建。

分布式执行也遵循同一套语义：coordinator 负责解析源表窗口、记录 epoch 并提交文件，worker 负责扫描、lookup 和写入；所有 worker 需要启用 IVM 并使用相同的协议版本。

## 3. SQL 算子覆盖：聚合、Join、窗口、子查询

增量 SQL 的难点不在单表投影，而在复杂查询的算子都能正确维护。LakeSoul 支持的查询形状覆盖了常见数据链路：

| 类别 | 支持的形状 | 说明 |
| --- | --- | --- |
| 投影与过滤 | `SELECT` / `WHERE`、`DISTINCT`、`DISTINCT ON` | 过滤条件可以和无关标量子查询比较 |
| 聚合 | `SUM`、`COUNT`、`AVG`、`MIN`、`MAX`、`GROUP BY`、`HAVING` | 支持 `COUNT(DISTINCT)`、`SUM(DISTINCT)`、`STDDEV` / `VAR` / `MEDIAN` / `PERCENTILE`、`CORR` / `COVAR` / `REGR_*`、`STRING_AGG`、`ARRAY_AGG`、位运算聚合等 |
| 分组集合 | `GROUPING SETS`、`ROLLUP`、`CUBE` | 展开为成员集合；`SUM`、`COUNT`、`AVG` 保持增量布局，其他组合按集合重算 |
| 窗口与 Top-K | `ROW_NUMBER() OVER (PARTITION BY ...)`、分区 Top-K、全局 `ORDER BY ... LIMIT k` | 按受影响分区维护，边界平局由源表主键打破 |
| Join | 内等值 Join、Lookup `LEFT JOIN`、3–32 表内 Join、左深 Join 链、`CROSS JOIN`、`LEFT` / `RIGHT` / `FULL` 外连接 | 两侧都是主键表；支持 `IS NOT DISTINCT FROM` Join 键；事实表 `LEFT JOIN` 外部表作为维表 |
| 集合运算 | `UNION`、`UNION ALL`、`INTERSECT`、`EXCEPT` 及 `ALL` 变体 | 去重与按元组计数都支持 |
| 半连接与相关查询 | `[NOT] EXISTS`、`IN`、`ANY`、`ALL`、select 列表中的相关标量聚合、`WHERE` 中的相关标量子查询 | 子查询涉及的表会和主表一起监听变化 |

复杂查询可以写成一条 SQL。例如下面这条语句同时使用了 CTE、Join、`ROW_NUMBER()` 窗口和 Top-K 过滤：

```sql
INSERT INTO regional_top_orders (region, order_id, amount)
WITH paid AS (
  SELECT id, customer_id, amount
  FROM orders
  WHERE status = 'paid'
)
SELECT region, order_id, amount
FROM (
  SELECT c.region,
         p.id AS order_id,
         p.amount,
         row_number() OVER (
           PARTITION BY c.region
           ORDER BY p.amount DESC, p.id
         ) AS rn
  FROM paid p
  JOIN customers c ON p.customer_id = c.id
) ranked
WHERE rn <= 10;
```

目标表 `regional_top_orders` 同样按主键和 CDC 表定义，主键为 `(region, order_id)`。查询在首次运行构建每地区金额最高的前 10 条订单；源表有新订单、订单金额变化或订单删除时，重新执行同一条语句会更新受影响地区的 Top-K 结果，并把掉出 Top-K 的行撤回。

像 Join、半连接、相关标量子查询这类不能直接独立维护的部分，会在分析阶段拆成内部派生步骤（derived steps），由引擎自动物化和增量维护。用户不需要手动拆 SQL，也不需要管理中间表；内部状态表和派生步骤表对用户 SQL 隐藏。

## 4. 完整示例：从建表到刷新

目标表按前面的 `daily_revenue` DDL 创建，数据接入后第一次执行：

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO daily_revenue (day, region, revenue)
SELECT date_trunc('day', o.ts) AS day,
       c.region,
       sum(o.amount) AS revenue
FROM orders o
JOIN customers c ON o.customer_id = c.id
GROUP BY 1, 2;
```

第一次执行计算当前 `orders` 和 `customers` 的完整结果，写入目标表。之后在 `orders` 中插入新订单、修改金额或删除记录，或者修改 `customers` 的地区信息，再执行同一条 `INSERT ... SELECT`，引擎只处理游标之后提交的变化，目标表中只更新受影响的 `(day, region)` 行。

调度方式保持不变。把这条语句放进 Airflow、DolphinScheduler、cron 或应用里，每次到点执行即可。历史分区可以用批量方式回填，新分区用增量方式维护；如果查询定义修改，下一次运行会自动重建并以原子提交发布新结果。

外部表也可以作为维表参与增量查询，例如通过 FDW 关联远端客户表：

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO enriched_orders
SELECT o.id, o.amount, c.segment
FROM orders o
LEFT JOIN remote_customers c ON o.customer_id = c.id;
```

外部表只能作为 `LEFT JOIN` 的右侧维表，遵循 processing-time lookup 语义：只有当带主键的 LakeSoul 源表发生变化时才刷新，刷新时按受影响的 join key 读取外部表的当前内容。外部表自身的变化不会触发刷新，也不会自动撤回已有结果；需要重新校准时可以重建。

## 5. 增量性能的关键优化

增量刷新能否比全量重算快，取决于三件事：只读取受影响的 key、复用已有的状态，以及避免生成重复扫描和多余 shuffle 的执行计划。LakeSoul 在这三个层面都做了针对性优化。

### 5.1 用主键查找 current 和 before image

一次增量刷新需要两种输入：发生变化后的当前结果（current image），以及用于撤回旧结果的变更前数据（before image）。如果每轮都全量扫描源表或物化结果来得到它们，增量计算就退化成了全量扫描。

LakeSoul 的源表和内部状态表都按主键组织。刷新时，引擎从变更窗口拿到受影响的 key，通过主键查找直接读取这些 key 对应的行：

- **current image**：join 的事实侧或维度侧发生变化时，只按受影响的 key 读取源表当前对应的行，再和另一侧的当前状态组合；如果 key 不是源表主键，则读取按 join key 键控的内部状态表。
- **before image**：需要撤回的旧结果按主键从 MV 或状态表中查找；源表的 before image 按该分区窗口起始版本读取，而不是按当前版本读取。这样即使不同源分区的游标推进速度不同，读到的仍然是同一个窗口对应的状态。
- **存储布局配合查找**：keyed 表按主键哈希分桶，桶内按主键有序。批量 key 查找会先排序再与文件内的主键索引归并，只读取可能命中的文件和数据块。Vortex 内部表默认按 1024 行分块并启用行级主键索引，索引缓存在本地缓存中，后续刷新可以直接复用；Parquet 页粒度较大，随机点查通常不如扫描，因此默认不启用索引。

在 10M 行的星型 Join 测试中，使用 Vortex 主键索引后，1% 变更下 join 步骤的读状态耗时约 0.4 秒，而同样的全量重建约 2.0 到 2.8 秒。首次刷新需要构建主键索引，后续稳态刷新复用索引，这也是基准测试中冷刷新和 Warm 刷新差异的主要来源之一。

### 5.2 把 MV 本身作为状态复用

很多增量计算框架会为每个物化视图再维护一份内部状态表。LakeSoul 会尽量复用 MV 输出本身作为状态，减少一份拷贝和一次写入。

以 `SUM`、`COUNT`、`AVG` 分组聚合为例，目标表中保存的是分组键以及 `sum_v`、`count_v`、非空计数等累加列。下一轮刷新只需要按受影响的分组读取这些旧值，加上 delta 中的增量和减量，再把新结果写回目标表，不需要创建额外的状态表，也不需要重新扫描整个分组。对于投影和行级视图，目标表中的行标识、列值和变更类型同样可以直接用来定位需要撤回的旧行。

当算子的输出列不足以推导下一次状态时，引擎才会创建紧凑的内部状态表。例如 `MIN` / `MAX`、`COUNT(DISTINCT)`、半连接等会使用内部 value-count 或 keyed state 表；这些表对用户 SQL 隐藏，和目标表一起在同一个 epoch 中更新。MV 本身和内部状态表都可以作为后续刷新或上层派生视图的输入。

### 5.3 查询计划优化规则

LakeSoul 基于 DataFusion 增加了面向自身主键表和更新链路的优化规则，对完整查询和刷新计划都有作用：

- **Join 顺序调整**：内连接从过滤后最小的表开始，沿着等值连接键逐步扩展，避免先扫描和 shuffle 大事实表再被选择性条件下过滤。
- **广播 Join**：较小的 build 侧在预算内使用 broadcast hash join，省去对大表的重新分区。
- **半连接/反连接下推**：只依赖单侧的存在性过滤尽量下推到内连接或聚合之前，先过滤掉不需要参与 Join 的行。
- **存在性聚合复用**：外层聚合对同一个事实表和度量重复求和时，复用 `IN` / `EXISTS` 子查询已经算出的聚合值，直接去掉一次事实表扫描。
- **聚合阶段选择**：聚合键是表 hash bucket 列的前缀时，使用一次分区聚合代替两阶段 shuffle。
- **刷新会话的内存控制**：刷新需要物化派生状态，hash build 预算会更保守；超限的直接 hash join 会退化为可 spill 的 sort-merge join，避免大状态刷新时内存不足。
- **状态初始化和中间结果复用**：空的 join side state 只在另一侧发生变化时初始化，避免首次刷新复制整张事实表；一帧中被多个下游分支使用的 keyed join delta、旧输出和 lookup 值只物化一次，避免重复执行同一批主键查找。

这些规则和前面的主键查找、状态复用一起，把刷新路径的读、写和 shuffle 都限制在变更窗口及受影响 key 的范围内。

## 6. 性能实测：TPC-H SF100

我们在 TPC-H 衍生查询集上跑了 22 条查询，每轮向源表写入 1,000 行变化数据，对比同一查询的增量刷新（Warm，稳态）与全量重算（Full）。测试环境为 release 构建、单机 8 核 50 GiB cgroup、32 GiB cache、每张主键表 8 个 hash bucket、8 个执行分区。

![LakeSoul 增量 SQL 在 TPC-H SF100 上的加速比](lakesoul-4.0-tpch-sf100-ivm-speedup.png)

22 条查询全部获得加速，加速比在 3.0× 到 202.0× 之间，综合加速 21.92×。其中 `q01` 为 202.0×，`q09` 为 138.8×，`q19` 为 135.5×，`q17` 为 101.3×。

测试中的首轮冷刷新会构建每文件的主键索引，耗时明显高于稳态；图中的 Warm 指标是构建完成后的稳态刷新。22 条查询覆盖单表聚合、多表 Join、聚合、半连接与反连接、HAVING、CTE、外连接和标量子查询等形状；这是 TPC-H 衍生负载，不是官方审计结果。该结果来自一次代表性的 release 运行，同一台机器上的多次运行会有几十个百分点的波动；实际收益取决于每轮变化数据量、表规模、查询复杂度和缓存状态，不能把单个查询的加速比直接外推到所有查询。

## 7. 适用场景与快速体验

增量 SQL 适合持续更新的派生表、代价较高的 Join 或聚合，以及已经通过 LakeSoul 写入数据的链路。它不替代调度系统，也不限制目标表的读取方式。一次性转换、只追加且没有主键的源、启用了 RLS 的查询，以及形状不在支持列表里的语句，应继续使用普通批量 SQL 或显式回退全量。

本地快速体验：

```bash
docker run -d --name lakesoul-all-in-one \
  -p 5433:5433 \
  ghcr.io/lakesoul-io/lakesoul-all-in-one:latest

psql "postgresql://lakesoul:lakesoul@127.0.0.1:5433/default"
```

更多文档：

- [增量 SQL 概览](https://lakesoul-io.github.io/zh-Hans/docs/engine/incremental-sql/overview)
- [上手](https://lakesoul-io.github.io/zh-Hans/docs/engine/incremental-sql/getting-started)
- [支持的查询](https://lakesoul-io.github.io/zh-Hans/docs/engine/incremental-sql/supported-queries)
- [一致性与限制](https://lakesoul-io.github.io/zh-Hans/docs/engine/incremental-sql/consistency-and-limits)
- [外部表作为维表](https://lakesoul-io.github.io/zh-Hans/docs/engine/incremental-sql/external-tables)
