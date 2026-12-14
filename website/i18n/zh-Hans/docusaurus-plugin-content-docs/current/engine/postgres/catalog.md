---
sidebar_position: 1.5
sidebar_label: 目录与 Schema
---

# 目录与 Schema

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

PostgreSQL 端点通过 PostgreSQL 的三级目录模型呈现 LakeSoul：**database → schema → relation**。本页说明这三层如何映射到 LakeSoul、连接如何选择 database、未写 schema 时如何取默认值、`search_path` 如何临时改变一个会话的解析结果，以及当前支持哪些 database/schema DDL。

## 层级

```text
LakeSoul namespace "default"        PostgreSQL database "default"
├── public                          共享 schema（Spark / Flink / S3）
│   ├── orders                      表
│   ├── orders_view                 视图
│   └── orders_id_idx               向量/文本索引
├── marts                           仅 PostgreSQL 可见的 schema
│   ├── daily_sales                 表
│   └── daily_sales_view            视图
├── pg_temp                         会话级临时表
├── pg_catalog                      PostgreSQL 目录关系
└── information_schema              SQL 标准元数据视图
```

- **Database**：一个 LakeSoul namespace。一个连接只对应一个 database。`current_database()` 返回 namespace 名。
- **Schema**：database 内的分组。`public` 是 Spark/Flink 共享层；其他 schema（`marts`、`staging` 等）是仅 PostgreSQL 可见的分组，Spark、Flink 和 S3 路径看不到其中的表和视图。
- **Relation**：表、视图或索引。relation 在所属 schema 内唯一；同名对象可以分别存在于 `public` 和 `marts`。索引始终位于其表所在的 schema。

表数据位于服务端 warehouse 下：`public` 表是
`<warehouse>/<database>/<table>`，自定义 schema 表是
`<warehouse>/<database>/<schema>/<table>`。目录布局不会让 schema 变成第二个
namespace：这些表仍然属于同一个 LakeSoul namespace。

`pg_catalog` 和 `information_schema` 是端点提供的虚拟 schema；临时 relation 位于 `pg_temp`，只属于当前连接。

## 连接 database

PostgreSQL 客户端在连接时选择 database，database 名就是 LakeSoul namespace：

```bash
psql "postgresql://lakesoul:lakesoul@127.0.0.1:5433/default"
```

```text
jdbc:postgresql://127.0.0.1:5433/default
```

```python
import psycopg

with psycopg.connect(
    "host=127.0.0.1 port=5433 dbname=default user=lakesoul password=lakesoul"
) as connection:
    ...
```

- 连接参数 `dbname`（libpq/psycopg）或 `database`（JDBC）就是 namespace。客户端没有写时，沿用 PostgreSQL 的习惯：用用户名作为 database 名。该名称必须是当前连接可见的 namespace。
- 连接一个不是 LakeSoul namespace 的 database，会在启动时以 `FATAL XX000`（`database "..." does not exist`）失败。快速开始使用 `script/meta_init.sql` 创建的 `default`。
- `CREATE DATABASE` 会创建 namespace，但不会切换当前连接。要使用新 database，请用新名称重新连接。
- 其他可见 namespace 会出现在 `pg_database` 和 `psql \l` 中，但当前连接不能读取其中的表。跨 database 读写会被拒绝；PostgreSQL schema 不是第二个 namespace。

认证和租户隔离与目录层是分开的。JWT、`--rbac`、database 权限和 domain 见[认证与权限](authentication.md)。

## 未写 schema 时如何解析

Database 始终是当前连接的 database；schema 通过会话的 **`search_path`** 解析。relation 名本身必须写出。

### 默认 path

默认 path 是：

```text
public, pg_catalog
```

解析顺序与 PostgreSQL 一致：

1. `pg_temp` 优先，除非 path 显式列出它（临时 schema 只有在本连接创建过临时对象后才存在）。
2. `pg_catalog` 在 path 之前，除非 path 显式列出它。
3. 其余 path 条目按顺序搜索。

path 保存在连接内，不写入 LakeSoul metadata。`SET search_path` 只影响当前连接；新连接重新使用默认 path。客户端也可以在启动包中预置：既可传 `search_path` 启动参数，也可写进 libpq 的 `options` 字符串（`-csearch_path=marts,public`，即 psycopg2/dlt 的形式）；该值成为连接的初始 path，`RESET search_path` 恢复的也是它。

### 各类语句使用的 schema

| 语句 | 未限定名的解析结果 |
| --- | --- |
| `SELECT`、`INSERT`、`UPDATE`、`DELETE`、`COPY`、`TRUNCATE` 的源/目标 | 先 `pg_temp`、再 `pg_catalog`、再 path；取第一个匹配的 relation |
| `CREATE TABLE`、`CREATE TABLE AS`、`CREATE VIEW` | `current_schema()`：显式 path 中第一个存在的 schema |
| `ALTER TABLE`、`DROP TABLE`、`DROP VIEW`、`COMMENT ON`、`GRANT`/`REVOKE`、`TRUNCATE`、`COPY` | path 中第一个匹配的 relation |
| `CREATE INDEX`、`DROP INDEX`、`REINDEX INDEX` | 表所在 schema；索引名按 path 解析 |
| `current_schema()`、`current_schemas()`、`regclass` 转换 | 同一个 path |

`current_schema()` 返回显式 path 中第一个**存在**的 schema；path 为空时返回 `NULL`，此时未限定的 `CREATE TABLE` 返回 `3F000`（`no schema has been selected to create in`）。`current_schemas(true)` 还会包含隐式的 `pg_temp`（有临时表时）和 `pg_catalog`。

所有 path 条目都没有找到时返回 `42P01`；当 `public` 不在 path 中时，**不会**回退到 `public`。无论 path 为空还是只包含不存在的 schema，错误都与 PostgreSQL 的 `42P01` 一致。

### 示例

假设 `public.orders` 和 `marts.orders` 同时存在：

```sql
-- 默认 path：public.orders
SELECT * FROM orders;

-- 让 marts 优先
SET search_path = marts, public;
SELECT * FROM orders;          -- marts.orders
SELECT * FROM public.orders;   -- 仍然是 public.orders

-- 在 path 中第一个存在的 schema 中创建
CREATE TABLE orders_new (id bigint primary key);
-- 创建 marts.orders_new

-- 不在 path 中的 schema 不参与搜索
SET search_path = public;
SELECT * FROM marts.orders;    -- 显式名称仍然可用
```

完整 relation 名始终可以写成 `schema.table`；三段式名称只有在第一段是当前连接的 database 时才接受。

## 只修改当前会话的 path

```sql
SHOW search_path;
SET search_path = marts, public;
SET SCHEMA 'marts';              -- 等价于 SET search_path = marts
SELECT current_schema();         -- marts
SELECT current_schemas(false);   -- {marts}

SET search_path = DEFAULT;       -- 恢复 public, pg_catalog
RESET search_path;               -- 同上
RESET ALL;                       -- 恢复全部会话设置
DISCARD ALL;                     -- 清理全部会话状态，包括 path
```

`pg_dump` 使用函数形式：

```sql
SELECT set_config('search_path', 'marts, public', false);
```

- path 是**连接级**状态，不写入 LakeSoul metadata，也不会共享给其他连接、Spark 或 Flink。
- `SET search_path` 不参与事务：`ROLLBACK` 不会恢复它。`SET LOCAL search_path` 返回 `0A000`，请使用普通 `SET`。
- path 中的 `$user` 表示当前用户；如果对应 schema 不存在则跳过。名称统一折叠为小写，查询路径只接受小写 schema 名。
- extended protocol 的 prepared statement 在 `Parse` 阶段解析 relation 名；修改 path 后需要重新 Parse。
- `pg_table_is_visible` 仍然把所有可见 relation 报告为 visible，因此 psql 的 `\dt`/`\d` 列表不会按 path 过滤；多个 schema 有同名对象时请写限定名。

## Database DDL

Database 就是 LakeSoul namespace。`CREATE DATABASE` 创建 namespace，不切换当前连接的 database。

```sql
CREATE DATABASE analytics;
CREATE DATABASE IF NOT EXISTS analytics;
```

- `CREATE DATABASE` 需要 `CREATEDB`，或在 `--rbac` 下需要 domain 管理员；namespace 的 `ro/rw` ACL 不覆盖它。
- 不能在事务块内执行（`0A000`）。
- 名称重复返回 `42P04`；`IF NOT EXISTS` 使其变成 no-op。
- 新 namespace 会出现在有权连接的 `pg_database`/`psql \l` 中。要创建 schema 和表，请重新连接到 `analytics`。
- 未实现 `DROP DATABASE`。namespace 生命周期由 LakeSoul catalog 工具管理，而不是这层 SQL。
- database 名和其他未加引号的标识符一样折叠为小写；请使用不含 `.` 的简单名称。

## Schema DDL

Schema 在当前 database 内创建：

```sql
CREATE SCHEMA marts;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA marts AUTHORIZATION alice;
CREATE SCHEMA AUTHORIZATION alice;    -- schema 名默认取 alice

ALTER SCHEMA marts RENAME TO analytics;
ALTER SCHEMA marts OWNER TO alice;
COMMENT ON SCHEMA marts IS 'analytics marts';
COMMENT ON SCHEMA marts IS NULL;

DROP SCHEMA marts;               -- 只能删除空 schema
DROP SCHEMA marts CASCADE;       -- 连同其中的表和视图一起删除
DROP SCHEMA IF EXISTS marts;
```

- Schema DDL 参与显式事务块：提交前其他连接看不到 create、rename、owner、comment 或 drop；`ROLLBACK` 恢复之前的状态。cascade drop 回滚时会连同表、视图、行和注释一起恢复。
- `CREATE SCHEMA AUTHORIZATION` 和 `ALTER SCHEMA ... OWNER TO` 设置 schema owner。`--rbac` 下角色必须存在，且当前用户必须能 `SET ROLE` 到该角色；没有 `--rbac` 时接受该名称。
- `DROP SCHEMA` 只接受空 schema。`DROP SCHEMA ... CASCADE` 先删除 schema 内所有表和视图，再删除 schema。`DROP SCHEMA public` 和 `ALTER SCHEMA public` 返回 `0A000`；`COMMENT ON SCHEMA public` 存储为 namespace comment。
- `ALTER SCHEMA ... RENAME TO` 只改目录。表数据仍保留 warehouse 中原路径（与 PostgreSQL 一致：rename schema 不搬文件）。
- `ALTER TABLE <relation> SET SCHEMA <schema>` 把单个表或视图移到其他 schema；需要该关系的所有权以及目标 schema 的 `CREATE` 权限，不改变物理表路径；跨越 `public` 时会同步更新其他引擎是否可见。见[DDL](ddl.md)。
- schema 记录创建者和 domain。在它获得显式授权之前，namespace 读者拥有 `USAGE`，只有创建者或 domain 管理员可以在其中创建对象或删除它；`has_schema_privilege(schema, 'USAGE'|'CREATE')` 报告有效规则。
- 显式 schema ACL 已支持：

  ```sql
  GRANT USAGE, CREATE ON SCHEMA marts TO bob;
  GRANT USAGE ON SCHEMA marts TO team_b.carol WITH GRANT OPTION;
  REVOKE USAGE ON SCHEMA marts FROM PUBLIC;
  REVOKE GRANT OPTION FOR USAGE ON SCHEMA marts FROM bob;
  ```

  `USAGE` 与 `CREATE` 互相独立，`ALL PRIVILEGES` 同时授予两者。某 schema 的第一次授权会把旧默认物化为一行 domain 级 `USAGE`，因此给一个用户授 `CREATE` 不会锁死其他 namespace 读者；`REVOKE USAGE FROM PUBLIC` 才移除该默认。没有 schema `USAGE` 时，即使有表授权也无法访问其中的表。规则如下：

  - schema owner 与其 domain 管理员恒有两项权限（隐式、不可撤销）；schema DDL（drop/rename/owner/comment）仍要求 owner 或 domain 管理员身份，仅有 `CREATE` 授权不够。
  - namespace 权限仍是上限：`USAGE` 还需要 namespace 可读，显式 `CREATE` 授权还需要 namespace 可写。
  - `PUBLIC` 表示 schema 所属 domain 的全体用户（与表授权同一映射）；跨 domain 用户写作 `domain.user`，跨 domain 只能授 `USAGE`。
  - 转授沿用表授权的 grantor 链：持有 `WITH GRANT OPTION` 者可再授权，`RESTRICT` 在存在从属授权时拒绝撤销，`CASCADE` 一并撤销。
  - `GRANT`/`REVOKE ON SCHEMA public` 被拒绝，`public` 沿用 namespace 写权限。授权要求 `--rbac`，且与表授权一样在事务块外执行。`psql \dn+` 会显示最终的 `nspacl`。
- schema 名为小写、不能包含 `.`、不能以 `pg_` 开头；`public`、`pg_catalog`、`information_schema` 是保留名称。
- 另一个连接创建的 schema，要等本连接的 catalog 快照刷新后才可见；新连接立即可见。需要马上使用时请重新连接。

表、视图和索引创建在 schema 中：

```sql
CREATE TABLE marts.daily_sales (
  id bigint primary key,
  amount numeric(20,4),
  embedding vector(8)
);
CREATE TABLE marts.raw_sales AS SELECT * FROM marts.daily_sales;
CREATE VIEW marts.high_sales AS
  SELECT * FROM marts.daily_sales WHERE amount > 100;
CREATE INDEX daily_sales_idx ON marts.daily_sales USING hnsw (embedding);
```

未限定的 `CREATE TABLE`/`CREATE VIEW` 使用 `current_schema()`；`ALTER`、`DROP`、`COMMENT`、`GRANT` 按 path 解析，因此 `public` 和自定义 schema 有同名对象时要写限定名。表选项、类型和分区见 [DDL](ddl.md)；索引声明和命名见[向量与文本索引 DDL](index-ddl.md)。

## 读取目录

| 内容 | 位置 |
| --- | --- |
| 当前 database / schema | `current_database()`、`current_schema()`、`current_schemas(false)` |
| Databases | `pg_database`、`psql \l` |
| Schemas | `pg_namespace`、`information_schema.schemata`、`psql \dn` |
| 表与视图 | `pg_class`、`pg_tables`、`pg_views`、`information_schema.tables`、`psql \dt`/`\dv`/`\d name` |
| 列与类型 | `pg_attribute`、`information_schema.columns`、`psql \d name` |
| 索引 | `pg_index`、`pg_indexes`、`pg_get_indexdef`、`psql \di` |
| 视图定义 | `pg_views`、`pg_get_viewdef` |
| 注释与 ACL | `pg_description`、`pg_class.relacl`、`has_*_privilege`；见[行级安全](row-level-security.md) |

`pg_database` 列出可见 namespace；当前 namespace 可以查询。其他 namespace 只作为 database 出现，其 relation 不能从当前连接读取。`pg_namespace` 列出当前 database 的 schema，包括 `public`、自定义 schema 和虚拟 schema。

## 限制

- 一个连接一个 database。三段式名称必须是当前 database；跨 database 读写会被拒绝。
- 未实现 `DROP DATABASE`。
- `GRANT`/`REVOKE ON SCHEMA public` 不支持；`public` 沿用 namespace 权限。schema 授权与表授权一样在事务块外执行。
- 拒绝 `SET LOCAL search_path`；`SET search_path` 不随 `ROLLBACK` 恢复。
- prepared statement 在 `Parse` 阶段绑定 relation 名；修改 path 后需要重新 Parse。
- `pg_table_is_visible` 始终把可见 relation 报告为 visible，因此 psql 列表不按 path 过滤。
- type、function、operator 目前不通过 `search_path` 解析。
- 其他连接创建的 schema/表要等 catalog 快照刷新后才可见，与其他目录元数据一致。

## 下一步

- [DDL](ddl.md)
- [向量与文本索引 DDL](index-ddl.md)
- [事务](transactions-and-catalog.md)
- [认证与权限](authentication.md)
- [兼容性](compatibility.md)
