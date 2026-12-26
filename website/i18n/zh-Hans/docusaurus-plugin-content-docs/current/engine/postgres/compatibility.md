---
sidebar_position: 5
sidebar_label: 兼容性
---

# 兼容性

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul 是 **PostgreSQL-native，不是 drop-in 的 PostgreSQL**。wire protocol 和 SQL 表面是原生实现的，这一页记录当前覆盖范围。

## 兼容层级

| 层级 | 含义 | 状态 |
| --- | --- | --- |
| **连接性** | PostgreSQL 客户端可以连接并执行查询 | `psql`、pgjdbc、psycopg、libpq 工具；更广泛的 BI/导入工具认证仍在进行 |
| **SQL 表面** | 下面列出的语句和语义 | 见本页表格 |
| **数据集成** | 通过 PostgreSQL sink 写入的工具 | vector.dev、SeaTunnel、Flink JDBC 和 ADBC（已认证）、dlt（有限支持）；见[数据集成工具](integrations/index.md) |
| **生态** | 依赖 PostgreSQL catalog 行为的工具 | `pg_catalog`、`information_schema`、`psql \d`；更广泛的 BI introspection 仍在进行 |

## 支持

| 领域 | 语句 |
| --- | --- |
| 查询 | 带 join、聚合、窗口、CTE、`UNION`/`INTERSECT`/`EXCEPT`、子查询的 `SELECT` |
| DDL | 用于 LakeSoul namespace 的 `CREATE DATABASE [IF NOT EXISTS]`、`CREATE SCHEMA [IF NOT EXISTS] [AUTHORIZATION]`、`DROP SCHEMA [IF EXISTS] [CASCADE]`、`ALTER SCHEMA ... RENAME/OWNER TO`、`COMMENT ON SCHEMA`、`CREATE TABLE`、`CREATE TABLE AS`、会话级 `CREATE TEMP TABLE [AS]`、`CREATE [OR REPLACE] VIEW`、`ALTER VIEW ... AS`、`DROP TABLE`/`DROP VIEW`、视图 rename、`ALTER TABLE ... SET SCHEMA`、`ALTER TABLE` schema evolution（加列/加宽列、`SET`/`RESET` 支持的选项）、`COMMENT ON TABLE/COLUMN`、`CREATE TABLE ... COMMENT`、`ADD COLUMN ... COMMENT`、向量/文本索引的 `CREATE INDEX`、`DROP INDEX`、`REINDEX TABLE`/`REINDEX INDEX`、主键、`PARTITIONED BY`、`WITH (...)` |
| 写入 | `INSERT ... VALUES` 与 `INSERT ... SELECT`（均支持 `RETURNING *`/列引用）、`COPY ... FROM STDIN`（TEXT、CSV 和 binary）和 `COPY ... TO STDOUT`（TEXT、CSV 和 binary）、主键表上的 `UPDATE`（CDC 写 tombstone 加新行）、dbt snapshot 使用的单源等值 `UPDATE ... FROM`（其他形态会被拒绝）、`DELETE`（CDC tombstone、分区清空或分区重写）和 `TRUNCATE`（含 `PARTITION (...)`）、`ON CONFLICT DO NOTHING`、通用 `ON CONFLICT ... DO UPDATE`（部分列、表达式和 conflict `WHERE`） |
| 安全 | 行级安全（`ENABLE`/`DISABLE`/`FORCE`/`NO FORCE`）、`CREATE`/`ALTER`/`DROP POLICY`、表/列/schema/database 级 `GRANT`/`REVOKE`、`pg_policy`/`pg_policies`、`pg_class.relacl`、`information_schema.table_privileges`/`column_privileges` 和 `has_*_privilege` 函数（可用 `has_schema_privilege` 检查当前用户的 schema 访问权限）；需要 `--rbac` |
| 订阅 | `CREATE SUBSCRIPTION`、`ALTER SUBSCRIPTION ... ENABLE/DISABLE`、`DROP SUBSCRIPTION`，把源 PostgreSQL 逻辑复制到 LakeSoul CDC 表 |
| 事务 | Autocommit、`READ COMMITTED`；LakeSoul 写入和表/schema DDL 使用 deferred publication 的 `BEGIN`/`COMMIT`/`ROLLBACK` 与 savepoint |
| 目录 | `pg_catalog`、`information_schema`、`psql \d`/`\dt`/`\l`/`\dn`/`\du`、`pg_cursors`、`pg_settings`、`pg_roles`、`pg_description`、`pg_views`、`pg_get_viewdef`、`pg_index`、`pg_indexes`、`pg_get_indexdef`、psql `\di`/`\d` 的索引段、`current_database()`、`current_user`/`session_user`、`to_regtype`、`current_setting`/`set_config`、`psycopg2` 和 `psycopg`（版本 3）dialect 下的 SQLAlchemy reflection |
| 会话 | `SHOW`/`SHOW ALL`、`SET TIME ZONE`、`statement_timeout`、`search_path`、`ivfflat.probes`、`RESET`、`DISCARD ALL` |
| 报表 | `date_trunc`、`date_part`/`extract`、PostgreSQL 日期/时间 pattern 的 `to_char`、`generate_series`、`DISTINCT ON`、`ROLLUP`/`GROUPING SETS`/`CUBE` |
| 向量 | `vector(n)`、`<->`、`<#>`、`<=>`、`ORDER BY ... LIMIT k`、精确回退、ANN |
| 全文 | `text_score(column, query)`，配合 `ORDER BY ... DESC LIMIT k` |

`INTERSECT ALL` 为每行保留 `min(m, n)` 份，`EXCEPT ALL` 保留
`max(m - n, 0)` 份。普通查询和 IVM 维护的视图都遵循此规则。

层级、连接参数、默认 schema 解析和 database/schema DDL 见[目录与 Schema](catalog.md)。
下面的段落记录兼容性细节。

`public` 是 Spark/Flink 共享层。其他 PostgreSQL schema 是同一 LakeSoul
namespace 内的 PostgreSQL-only 分组；Spark、Flink 和 S3 路径看不到其中的表。
schema 的 create、rename、owner、comment 和 drop 参与显式事务块。
`DROP SCHEMA` 只接受空 schema，除非用 `CASCADE` 先删除其中的表和视图。
ACL、GRANT 和行策略按
`(namespace, schema, table)` 解析，因此同名的 public 与自定义 schema 表拥有
独立的访问规则。索引声明、`REINDEX` 和索引维护按 catalog 解析到的表身份
定位，`marts.t` 上的 vector/text 索引不会影响 `public.t`；
`SHOW TAGS schema.table` 也会解析到同一张表。`pg_class.relacl`/
`relrowsecurity` 和 `pg_policy.polrelid` 按 `(nspname, relname)` 解析，同名的
public 与自定义 schema 表各自报告 ACL/RLS 状态；`information_schema.views`
使用 PostgreSQL 的 `view_definition` 列。`pg_views` 列出每个 view 的 owner
和存储的 definition，`pg_get_viewdef` 同时接受 OID 和 text 名称。表 comment 存在
`table_info.properties.comment`，列 comment 存在 Arrow field metadata 的
`spark_comment`，因此 Spark、Flink、Presto 与 PostgreSQL 看到同一份注释。
`COMMENT ON TABLE/COLUMN`、`CREATE TABLE ... COMMENT` 和
`ADD COLUMN ... COMMENT` 会写入；`col_description`/`obj_description` 读取。
schema comment 存在 `pg.schemas.comment`，通过 `pg_description`/
`obj_description` 暴露；view comment 尚未存储。relation/schema 名不能包含
`.`（会让 `schema.table` key 产生歧义），以 `pg_` 开头的 schema 名保留。

向量/文本索引是带名字的 PostgreSQL relation。`CREATE INDEX name` 把名字写进
`{kind}_index_columns` 的声明条目；Spark、Flink 或 Python SDK 创建的声明没有
名字，按 PostgreSQL 默认名 `<table>_<column>_idx` 报告。`DROP INDEX` 和
`REINDEX INDEX` 按该名字解析；`pg_class` 为每个索引报告 `relkind = 'i'`，并
把所属表的 `relhasindex` 置为 true；`pg_index`/`pg_indexes` 提供 catalog 行，
`pg_get_indexdef` 提供定义。psql `\di` 可以列出索引，`\d table` 显示
`Indexes:` 段；直接用 `\d index_name` 描述索引本身尚未实现。
主键没有 B-tree 索引，因此 `\di` 和 `\d table` 不会列出主键索引。`CREATE INDEX`
会检查索引名与同一 schema 的表、视图和索引是否冲突；其他连接并发创建、或
直接在声明里写 `name` 仍可能绕过检查。其他引擎创建的索引保留默认名，需要
自定义名字时先 DROP 再重建。用 `ALTER TABLE ... SET (text_index_columns =
'[]')` 删除文本声明不会清理索引文件；请改用 `DROP INDEX`。

自定义 schema 会记录创建者与所属 domain。在获得显式授权之前，namespace
的读者可以使用该 schema，但只有 owner 或所属 domain 的管理员可以在其中
建对象或删除它。显式 `GRANT`/`REVOKE ON SCHEMA`（`USAGE`/`CREATE`、
`WITH GRANT OPTION`、`CASCADE`/`RESTRICT`）随后按被授权者替换该默认；
第一次授权会把旧默认物化为一行 domain 级 `USAGE`。
`has_schema_privilege(schema, 'USAGE'|'CREATE')` 按有效规则返回。
`public` 仍沿用 namespace 写权限，不接受 schema ACL。
`ALTER SCHEMA ... RENAME TO` 只改目录；表数据保留 warehouse 中原路径。
`SET search_path` / `SET SCHEMA` 按 PostgreSQL
语义解析未限定关系名：先 `pg_temp`，再 `pg_catalog`（除非 path 显式列出），
最后按 path 顺序解析。未限定的 `CREATE TABLE`/`CREATE VIEW` 使用
`current_schema()`；`ALTER`、`DROP`、`COMMENT`、`GRANT`、`TRUNCATE`、`COPY`、
`CREATE INDEX`、`DROP INDEX` 和 `REINDEX INDEX` 使用 path 中第一个同名关系。
`current_schema()`、`current_schemas()`、`set_config('search_path', ...)` 以及
单段 `regclass` 转换也遵循该 path。默认 path 仍是 `public, pg_catalog`，
名称统一折叠为小写。

会话设置（包括 `search_path`）遵循事务块：`COMMIT` 保留普通 `SET`，`ROLLBACK`
撤销它，`SET LOCAL` 在事务块结束时失效。详见
[会话设置](transactions-and-catalog.md#会话设置)。`pg_table_is_visible` 同样遵循
该 path，因此不带 schema 的 psql `\dt`、`\di` 和 `\d` 只显示未限定名能找到的关系。要列出其他
schema，请使用 `\dt schema.*`。

扩展协议（prepared statement）在 `Parse` 阶段解析关系名；修改 `search_path`
后需要重新 Parse，才能按新 path 绑定。

## 拒绝

以下操作返回 SQLSTATE `0A000`，而不是被静默忽略：

- `DELETE ... USING`、临时表上的 `INSERT`/`UPDATE`/`DELETE`/`TRUNCATE`、`CREATE MATERIALIZED VIEW`
- `COPY ... TO` 文件或程序、`COPY ... FROM` 文件或程序、导入的多维 binary 数组/vector 值，以及 [COPY](copy.md) 中列出的选项
- 多语句 simple-query batch（即使自带 `BEGIN`）内的 `COPY`、`TRUNCATE`、
  `CREATE`/`DROP SCHEMA` 以及表、视图和索引的 DDL，还有其中与角色、`GRANT`/`REVOKE`
  或策略语句混用的写入
- 显式事务块内的 `CREATE INDEX`、`DROP INDEX`、`REINDEX`、`TRUNCATE`、
  `CREATE DATABASE`、`ALTER TABLE ... OWNER TO`、IVM 维护和订阅，以及非 CDC
  `DELETE`（不带 `RETURNING` 且不受行策略约束的普通主键表除外）
- SQL 语句 `PREPARE`、`EXECUTE` 和 `DEALLOCATE`（wire protocol 的 prepared statement 可用）
- 显式事务块内的 `CREATE POLICY`、RLS 变更、`GRANT` 和 `REVOKE`；以及没有
  `--rbac` 时的上述语句
- 调用者受 RLS 约束时，CDC 表（或使用 custom merge operator 的表）上的整行
  `INSERT ... ON CONFLICT DO UPDATE`；owner、空间管理员或具有全局/域级 RLS bypass
  的用户可以使用。非 CDC 表上的通用 upsert 会应用 INSERT/UPDATE 策略；
  `RETURNING` 遵循 SELECT 策略和列级授权
- 策略表达式中的子查询、聚合、窗口函数、集合返回函数和 volatile 函数
- `GRANTED BY`、`AS GRANTOR`、`CURRENT GRANTS`；role 授权上的 `WITH ADMIN OPTION`
- 无主键表、append-only 表上的 `UPDATE`，单源等值合并以外的
  `UPDATE ... FROM` 形态，以及更新主键、分区列或 CDC 变更列；append-only 表和无主键 CDC 表上的 `DELETE`
- 分区表上的 `ON CONFLICT`；CDC 表的通用 `DO UPDATE`；修改冲突键
- `REPEATABLE READ` 和 `SERIALIZABLE`
- `LIKE`、`CLONE`、`INHERITS`
- 列默认值、`UNIQUE`、`CHECK`、`FOREIGN KEY` 约束
- btree/hash/GiST/BRIN 索引、表达式/多列/部分索引、`REINDEX SCHEMA/DATABASE`
  和 `ALTER INDEX ... RENAME`；已声明的 vector/text 索引请用 `REINDEX TABLE`
  或 `REINDEX INDEX`
- `COMMENT ON VIEW`
- `GRANT`/`REVOKE ... ON SCHEMA public`；schema 权限不是 `USAGE`、`CREATE`
  或 `ALL`；跨 domain 的 `CREATE` 授权
- 针对其他 database、public 域 database、跨域 grantee 或带 `WITH GRANT OPTION`
  的 `GRANT`/`REVOKE ... ON DATABASE`；权限不是 `CONNECT`、`TEMPORARY`、`CREATE`
  或 `ALL`
- `SET LOCAL SCHEMA`；请使用 `SET LOCAL search_path`
- DDL 里的 `STORED AS` / `LOCATION`（改用 `WITH (file_format = ...)`）
- PostgreSQL 扩展、PL/pgSQL、`LISTEN`/`NOTIFY`

## SQLSTATE 映射

| SQLSTATE | 含义 |
| --- | --- |
| `0A000` | 功能不支持 |
| `23505` | 重复主键 |
| `25P02` | 当前事务已中止 |
| `25P03` | 事务空闲超时，连接被关闭 |
| `40001` | 序列化失败；重试 |
| `42601` | 语法错误或列数不匹配 |
| `22P02` | 列类型的文本表示非法 |
| `22P04` | `COPY` 数据流或行格式错误 |
| `23502` | NOT NULL 违反 |
| `42703` | 列不存在 |
| `42804` | 类型不匹配 |
| `42P01` | 表不存在 |
| `42P07` | 表已存在 |
| `42701` | 列重复 |
| `42P16` | 表定义非法 |
| `3F000` | schema 名非法 |
| `22023` | 参数值非法 |
| `22007` | 日期时间格式非法 |
| `57014` | 查询被取消（`statement_timeout`） |
| `XX000` | 内部错误，或启动时 database 不存在 |

少数错误是从引擎错误映射来的，而不是精确复现。例如非法整数转换返回 `XX000`，而 PostgreSQL 返回 `22P02`。已知边界见 [SQL 错误参考](../../reference/sql-errors.md)。

## 客户端基线

真实驱动基线位于 `rust/postgres-lakesoul/client-compat/`。它当前对运行中的端点
执行 psycopg2、psycopg3、SQLAlchemy 和 pgjdbc，覆盖连接/`SELECT`、参数化写入
（包括 `bytea`）、`COPY ... FROM STDIN`（TEXT/CSV/binary）和 `COPY ... TO STDOUT`
（psycopg2、psycopg3 和 pgjdbc `CopyManager` 的 TEXT/CSV/binary）、batch、UPSERT、事务、重复键恢复、
catalog 发现
（`SHOW`、`pg_settings`、`pg_roles`、psql `\d`/`\dt`/`\di`/`\l`/`\dn`）、
SQLAlchemy reflection、forward-only named cursor、fetch-size cursor 和
Metabase 风格的启动语句。

核心 Python 和 JDBC 工作流已通过基线，包括 psql `\d`、`bytea` 往返和
SQLAlchemy reflection。Named cursor 目前只支持
forward-only、非 holdable；`WITH HOLD`、`SCROLL` 和 backward fetch 会显式拒绝。
已知缺口会显式保留，而不是隐藏：`RETURNING` 表达式，以及
`pg_dump --data-only`（它在打开 REPEATABLE READ 事务时就会失败，其表发现查询还使用
当前 parser 不接受的 `OPERATOR(pg_catalog.=) ANY`）。数字 `to_char`
pattern 未实现，会显式报错。`current_user` 会在进入兼容 parser 前被保留，因此可以
和 `session_user` 同时选择。`psql \du` 已可用；在 `--rbac` 下会显示真实 role OID
和 `memberof`。按 role 的表/列授权和 `SET ROLE` 已支持。psql 18 的详细形式
`\d+`、`\dt+`、`\di+`、`\l+`、`\dn+` 和 `\du+` 会失败。SQLAlchemy reflection 通过两种
dialect 覆盖 `public` 和自定义 schema 中的列、主键、comment 以及已声明的向量/文本索引。
版本要求和每个缺口的状态见该目录的
README。

## 版本策略

SQL 表面跟随引擎，而不是某个 PostgreSQL 版本。`version()` 返回一个 PostgreSQL
兼容的基线字符串（`PostgreSQL 14.0 (LakeSoul ... / DataFusion ...)`），以便
SQLAlchemy 等驱动初始化 PostgreSQL dialect。后缀标明实际引擎；该字符串只是
功能发现兼容层，不表示完整 PostgreSQL 14 对齐。以上表格就是契约。

## 下一步

- [目录与 Schema](catalog.md)
- [DDL](ddl.md)
- [写入与 Upsert](insert-and-upsert.md)
- [DELETE 与 TRUNCATE](delete-and-truncate.md)
- [COPY](copy.md)
- [事务](transactions-and-catalog.md)
- [dbt](dbt.md)
- [SQL 错误](../../reference/sql-errors.md)
