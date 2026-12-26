---
sidebar_position: 4
sidebar_label: 事务
---

# 事务

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## 事务

端点支持 **autocommit** 和显式事务块，可见性为 **READ COMMITTED**。事务块内的写入会先写文件，但直到 `COMMIT` 才发布元数据；其他连接在提交前看不到任何数据。`COMMIT` 在一个元数据事务中发布所有表的 staged 写入；`ROLLBACK` 删除 staged 文件。

- 支持 `BEGIN` / `COMMIT` / `ROLLBACK`。块内读取会看到已发布快照加上本块已 staged 的写入。
- 表和 schema DDL（`CREATE`/`DROP`/`ALTER TABLE`、`CREATE SCHEMA`、
  `ALTER SCHEMA`、`COMMENT ON SCHEMA` 和 `DROP SCHEMA`）会在块内 staged，并在
  `COMMIT` 时与数据写入在同一个元数据事务中发布。提交前其他连接看不到；
  `ROLLBACK` 不会留下表、schema 或文件。`CREATE TABLE` 之后的同块语句可以
  立即使用新表，也可以使用同块中先创建的 schema。`DROP SCHEMA` 只接受空
  schema，除非用 `CASCADE` 先删除其中的表和视图；两种形式都会检查块内暂存
  对象和已发布元数据。
- 支持 `SAVEPOINT`、`RELEASE SAVEPOINT`、`ROLLBACK TO SAVEPOINT`。savepoint
  会记录本块已 staged 的数据、表 DDL 和 schema DDL；`ROLLBACK TO SAVEPOINT`
  丢弃其后的修改，并可从失败事务中恢复。
- 事务块内的 `CREATE INDEX`、`DROP INDEX`、`REINDEX`、`TRUNCATE`、
  `CREATE DATABASE`、`ALTER TABLE ... OWNER TO`、IVM 维护、订阅、用户和
  GRANT 仍以 `0A000` 拒绝。非 CDC `DELETE` 在块内只支持普通主键表，且不能带
  `RETURNING` 或受行策略约束。CDC `DELETE` 和 `COPY ... FROM STDIN` 会在块内
  staged，并由 `COMMIT` 发布。
- `REPEATABLE READ`、`SERIALIZABLE` 及其 `SET` 形式会以 `0A000` 拒绝。
- 失败事务之后的语句返回 `25P02`，直到 `ROLLBACK` 或成功的
  `ROLLBACK TO SAVEPOINT`。失败块里的 `COMMIT` 会以回滚结束事务，与 PostgreSQL 一致。
- `COMMIT` 返回 `40003` 表示事务可能已经发布。重试前请先检查其修改是否存在，
  不要把该错误当作回滚。如果包含 DDL 的事务块丢失了提交响应，coordinator 会开始
  重新加载目录，错误返回时加载可能仍在进行。
- 事务块外的多语句 simple-query 消息在一个隐式事务中运行：其中的写入一起提交；
  某条语句失败时，之前的写入和 `SET` 修改都会回滚。它遵循事务块的规则。
- 表、视图和索引的 DDL 以及 `CREATE SCHEMA`、`DROP SCHEMA` 在任何多语句消息中都会以
  `0A000` 拒绝，即使消息自带 `BEGIN` 和 `COMMIT`。要在事务中执行 DDL，请把
  `BEGIN`、每条语句和 `COMMIT` 作为单独的消息发送。`psql -c` 把整个字符串作为一条
  消息发送，`psql -f` 逐条发送语句。
- 客户端通过扩展协议在一个 `Sync` 之前以 pipeline 方式发送的语句也在一个隐式事务中
  运行。它们在 `Sync` 时一起提交，第一个错误会回滚整组语句。表 DDL 会随整组语句
  staged。在显式事务块内，`Sync` 会保持事务块打开，出错则使事务块失败。
- `TRUNCATE`、`CREATE INDEX`、`DROP INDEX` 和 `REINDEX` 需要 autocommit，不能加入这样的
  语句组。请在 `Sync` 之前单独发送每一条。如果同组中之前已有写入，或在 `Sync` 之前还有
  其他语句或 `Flush`，它会以 `0A000` 被拒绝。
- 在 autocommit 下，语句组中的第一条写入、DDL 或 `SET`（`COPY ... FROM STDIN` 除外）在下一条
  消息到达后才开始执行。客户端如果要等待它的结果（包括 `RETURNING` 行或错误），必须先发送
  `Flush` 或 `Sync`。`Flush` 会返回结果，但不会提交。`Flush` 之前的语句和之后的语句都必须是
  事务块允许的语句。只能在 autocommit 下执行的写入，例如[通用 `DO UPDATE`](insert-and-upsert.md)
  或[外部表](federation.md)写入，之后请直接发送 `Sync`。
- `SET ROLE`、`RESET ROLE`、`GRANT`、`REVOKE`、`ALTER USER` 和策略语句立即生效。
  包含这类语句且没有写入的消息会逐条执行，不使用隐式事务，因此后面的失败不会撤销
  前面的语句。与写入混用时，整条消息会在执行前以 `0A000` 拒绝。
- `statement_timeout` 会以 `57014` 取消正在运行的查询；连接仍可继续使用。计时从语句开始
  执行时算起，不包括等待下一条消息的时间。
- `idle_in_transaction_session_timeout` 默认关闭，在客户端发送下一条语句时检查。如果
  显式事务块的空闲时间超过该值，服务器会回滚事务块，以 `25P03` 返回 `FATAL` 并关闭
  连接。不再发送任何消息的客户端会一直占用连接槽位和 staged 文件，直到断开连接。

## 目录

PostgreSQL 端点通过专门的目录模型呈现 database、schema 和 relation：一个
PostgreSQL database 映射一个 LakeSoul namespace，`public` 是 Spark/Flink
共享层，自定义 schema 是仅 PostgreSQL 可见的分组；未限定 relation 名遵循
会话 `search_path`。层级、连接参数、默认解析、会话 `SET search_path` 行为以及
database/schema DDL 见[目录与 Schema](catalog.md)。

## 会话设置

端点接受并应用：

| 设置 | 作用 |
| --- | --- |
| `SET TIME ZONE` / `SET timezone` | 时间戳渲染和解析的会话时区 |
| `SET statement_timeout` | 每条语句的预算 |
| `SET search_path` | 解析未限定关系名；不跨越 database 边界 |
| `SET ivfflat.probes` | 向量扫描的 ANN probe 数 |
| `RESET ALL` / `DISCARD ALL` | 恢复连接默认值 |

会话设置与 PostgreSQL 一样遵循事务块：

- `COMMIT` 保留块内的 `SET`；`ROLLBACK` 或失败的 `COMMIT` 恢复 `BEGIN` 时的值。
- `SET LOCAL` 在事务块结束时失效；在作为一个隐式事务运行的多语句消息中，它在消息
  结束时失效。在扩展协议语句组中，如果 `SET LOCAL` 之后、`Sync` 之前还有其他 `Execute`，
  它对其后的语句生效，并在 `Sync` 时失效。其他情况下（例如单独发送时），它只给出 `25P01`
  警告，不改变任何值。
- `ROLLBACK TO SAVEPOINT` 恢复 savepoint 时的值。

未知设置返回 `42704`，`SET GLOBAL` 返回 `0A000`。在事务块外，如果多语句消息
不作为一个事务运行（例如它出现在 `BEGIN` 之前），`SET LOCAL TIME ZONE` 也返回 `0A000`。
无效值返回 `22023`；但对在此端点不起作用的设置（如 `lock_timeout`、`client_min_messages`），普通 `SET` 会被接受并忽略。

## 下一步

- [目录与 Schema](catalog.md)
- [兼容性](compatibility.md)
- [运维](operations.md)
