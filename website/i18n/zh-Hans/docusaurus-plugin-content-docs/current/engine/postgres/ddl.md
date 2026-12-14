---
sidebar_position: 2
sidebar_label: DDL
---

# DDL

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

PostgreSQL 前端支持 `CREATE TABLE`、`CREATE TABLE AS`、会话级临时表、`CREATE VIEW` 和 `DROP TABLE`/`DROP VIEW`。database/schema DDL、以及未限定 `CREATE TABLE` 使用哪个 schema，见[目录与 Schema](catalog.md)。持久表通过 LakeSoul catalog 创建；`CREATE TABLE` 和 `CREATE TABLE AS` 需要服务端配置 warehouse 位置（`--warehouse-prefix`）。

## CREATE TABLE

```sql
CREATE TABLE orders (
  id     bigint primary key,
  day    date not null,
  region text not null,
  amount numeric(20,4)
) PARTITIONED BY (day)
  WITH (hash_bucket_num = 8, file_format = 'vortex-compact');
```

- **主键**可以写成列约束（`id bigint primary key`）或表约束（`PRIMARY KEY (id)`）。
- `PARTITIONED BY (col, ...)` 使用已有列，声明范围分区。分区列必须在表中声明，并应设为 `NOT NULL`。
- `WITH (...)` 配置表，见下面的选项。

`PARTITIONED BY` 是 LakeSoul/Hive 形式：它引用已有列。PostgreSQL 的 `PARTITION BY` 子句不被接受。

## CREATE TABLE AS

```sql
CREATE TABLE orders_copy AS
SELECT id, day, amount FROM orders WHERE day >= DATE '2026-01-01';
```

目标表的 schema 由 SELECT 推断。可以用列名列表重命名输出列：

```sql
CREATE TABLE t (id, label) AS SELECT order_id, region FROM orders;
```

CTAS 没有声明主键的表约束语法。LakeSoul 扩展
`WITH (primary_key = 'column')` 指定一个输出列作为主键，该列会被标记为
`NOT NULL`，目标表按带主键的 LakeSoul 表创建：

```sql
CREATE TABLE snapshots
  WITH (primary_key = 'dbt_scd_id') AS
SELECT id, md5(id::text) AS dbt_scd_id, valid_to FROM source;
```

`primary_key` 只被 `CREATE TABLE AS` 接受；普通 `CREATE TABLE` 应在列上或表约束中
声明 `PRIMARY KEY`。查询输出中的 Arrow view 类型（`Utf8View` 等）会按归一化类型
存储，因此主键列可以被哈希。

在 `BEGIN` 块内，表定义和数据都会暂存，由 `COMMIT` 一起发布；回滚则都不留下。块外先建表再插入，插入失败时会尽力删除新表。推断出的类型
如果不在 `CREATE TABLE` 支持的类型集合内，会以 `0A000` 拒绝。

## 临时表

`CREATE TEMP TABLE` 创建会话级临时表：

- 位于 `pg_temp` schema，未限定名会遮蔽 search path 中的同名表；
- 不写 LakeSoul metadata，其他会话和其他引擎看不到；
- 数据以 Parquet 文件存放在服务端临时目录（`--temp-dir` 或
  `LAKESOUL_PG_TEMP_DIR`）；
- 被 `DROP TABLE`、断开连接或创建它的事务回滚时删除。

当前支持 `CREATE TEMP TABLE [AS SELECT]`、`SELECT` 和 `DROP TABLE`。
临时表上的 `INSERT`、`UPDATE`、`DELETE`、`TRUNCATE` 在本版本返回 `0A000`。
`CREATE TEMP TABLE AS` 可以使用列名列表；`CREATE TEMP TABLE name (columns...)`
创建空表。

## 表选项

| 选项 | 取值 | 含义 |
| --- | --- | --- |
| `hash_bucket_num` | `1..=32768` | 主键表的哈希桶数；默认 `4` |
| `file_format` | `parquet`、`vortex`、`vortex-compact` | 物理文件格式；默认 `vortex-compact` |
| `append_only` | `true`、`false` | Append-only 表，不做主键合并 |
| `use_cdc` | `true`、`false` | CDC 表，带变更列；删除和增量 SQL 目标需要它 |
| `lakesoul_cdc_change_column` | 列名 | CDC 变更列；默认 `rowKinds` |
| `primary_key` | 列名 | 仅 `CREATE TABLE AS`：把一个输出列作为主键 |

未知选项会以 `0A000` 拒绝，而不是被忽略。

向量/文本索引声明（`vector_index_columns`、`text_index_columns`、
`index_maintenance`）统一见[向量与文本索引 DDL](index-ddl.md)。

`use_cdc = true` 需要一个变更列。声明 `rowKinds`，或用 `lakesoul_cdc_change_column` 指定其他列。没有它，删除无法表示，增量 SQL 目标也无法撤回行。

## 类型

`CREATE TABLE` 接受一组固定的列类型：

| PostgreSQL 类型 | 存储为 |
| --- | --- |
| `smallint`、`int2` | `Int16` |
| `integer`、`int`、`int4` | `Int32` |
| `bigint`、`int8` | `Int64` |
| `real`、`float4` | `Float32` |
| `double precision`、`float8` | `Float64` |
| `boolean` | `Boolean` |
| `text`、`varchar`、`char` | `Utf8`；`varchar(n)`/`char(n)` 在 `pg.typmod` 中保留长度 |
| `uuid` | `Utf8`，带 `pg.type=uuid` 标记 |
| `INT[]`、`TEXT[]` 等 | `List<element>`；受支持标量类型的一维数组 |
| `json` | `Utf8`，带 `arrow.json` 扩展 |
| `jsonb` | `Utf8`，带 `arrow.json` 和 `pg.json` 标记 |
| `date` | `Date32` |
| `time(p)` | `p=0/3` 为 `Time32`，`p=6` 为 `Time64` |
| `timestamp(p)` | `p=0/3/6` 为 `Timestamp`，默认 6 |
| `timestamptz(p)` | `p=0/3/6` 的 UTC `Timestamp` |
| `bytea` | Binary |
| `numeric(p, s)`、`decimal(p, s)` | `p <= 38` 为 `Decimal128`，`p <= 76` 为 `Decimal256` |
| `money` | `Decimal128(19,2)`，带 `pg.type=money` 标记 |

`numeric` 和 `decimal` 必须显式写出精度和小数位；不带参数的 `numeric` 和精度超过 76
会被拒绝。`time(p)`/`timestamp(p)` 只接受 `p = 0, 3, 6`；其他精度会拒绝。
`interval` 和 `inet` 列不支持（interval 表达式仍然可用）。表以外的类型会以 `0A000` 拒绝。

pgvector 的 `vector(n)` / `vector` 列类型和向量字面量形式见
[向量与文本索引 DDL](index-ddl.md)。

完整映射和查询侧类型行为见[数据类型](../../reference/data-types.md)。

## 向量索引与文本索引

`vector(n)` 列、`vector_index_columns`、`text_index_columns`、`CREATE INDEX`、
`REINDEX TABLE` 和 deferred 索引维护统一见
[向量与文本索引 DDL](index-ddl.md)。

## 视图

```sql
CREATE VIEW high_orders AS
SELECT id, amount FROM orders WHERE amount > 1000;

CREATE OR REPLACE VIEW high_orders AS
SELECT id, amount FROM orders WHERE amount > 100;

ALTER TABLE high_orders RENAME TO large_orders;
DROP VIEW large_orders;
```

视图是元数据对象，存放在 `pg.views`，不是 LakeSoul 表，因此其他引擎不会把它们
看成空表。视图可以查询表，也可以查询其他视图。`CREATE VIEW` 支持可选的输出列名
列表，并在当前事务块内生效；`CREATE OR REPLACE VIEW` 要求输出列兼容。
`ALTER TABLE <view> RENAME TO` 对视图可用；表 rename 仍不支持。

对视图执行 `DROP TABLE`、对表执行 `DROP VIEW` 返回 SQLSTATE `42809`。
删除基表不会级联删除依赖视图；删除源表前请先删除或重建视图。

只有视图的创建者或视图所在域的空间管理员可以替换、删除或重命名视图。
`ALTER TABLE ... OWNER TO` 可以把表或视图转给同域的其他启用用户；当前 owner
或空间管理员可以执行转交。

表或视图可以通过 `ALTER TABLE <relation> SET SCHEMA <schema>` 在 schema 之间
移动（视图同样使用该语句）：

```sql
ALTER TABLE orders SET SCHEMA analytics;
ALTER TABLE analytics.high_orders SET SCHEMA marts;
```

需要拥有该关系（或属于其所在域的空间管理员）并且对目标 schema 有 `CREATE`
权限。目标 schema 必须存在，且不能已有同名关系；缺失关系遵循 `IF EXISTS`。
物理数据路径不会改变，与 PostgreSQL 只改目录名的语义一致。在 `public` 与自定义
schema 之间移动还会改变哪些引擎能看到该表（`public` 与 Spark/Flink 共享），且该
操作参与事务块。

## DROP TABLE

```sql
DROP TABLE orders;
```

支持 `DROP TABLE IF EXISTS`。删除表会移除 catalog 记录；数据文件遵循正常的清理策略。

## 被拒绝的子句

前端会拒绝以下子句，而不是静默忽略：

- `CREATE EXTERNAL TABLE`、`CREATE OR REPLACE TABLE`
- `LIKE`、`CLONE`、`INHERITS`、`PARTITION OF`、`FOR VALUES`
- `UNIQUE`、`CHECK`、`FOREIGN KEY` 约束，以及列默认值
- `STORED AS` / `LOCATION`（改用 `WITH (file_format = ...)` 和服务端 warehouse）
- 受支持形式之外的 `PRIMARY KEY` 子句
- 临时表上的 `INSERT`、`UPDATE`、`DELETE`、`TRUNCATE`
- `CREATE MATERIALIZED VIEW`

每次拒绝都返回 SQLSTATE `0A000`，消息里会指出具体子句。
索引相关的拒绝形式见[向量与文本索引 DDL](index-ddl.md#被拒绝的形式)。

## 下一步

- [向量与文本索引 DDL](index-ddl.md)
- [写入与 Upsert](insert-and-upsert.md)
- [数据类型](../../reference/data-types.md)
- [物理文件格式](../../operations/physical-file-formats.md)
