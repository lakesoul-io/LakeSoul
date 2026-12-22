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
- 事务块内的 `CREATE INDEX`、`REINDEX`、`TRUNCATE`、IVM 维护、订阅、用户和
  GRANT 仍以 `0A000` 拒绝。`COPY ... FROM STDIN` 是写入：它会在块内 staged，
  并由 `COMMIT` 发布。
- `REPEATABLE READ`、`SERIALIZABLE` 及其 `SET` 形式会以 `0A000` 拒绝。
- 失败事务之后的语句返回 `25P02`，直到 `ROLLBACK` 或成功的
  `ROLLBACK TO SAVEPOINT`。失败块里的 `COMMIT` 会以回滚结束事务，与 PostgreSQL 一致。
- CDC `DELETE` 是 tombstone append，会在块内正常 staged；块内读取通过
  read-your-writes 看到删除效果。
- 事务块外的多语句 simple-query 消息在一个隐式事务中运行：其中的写入一起提交；
  某条语句失败时，之前的写入和 `SET` 修改都会回滚。它遵循事务块的规则，但表 DDL
  会被拒绝；请单独发送 DDL，或使用显式事务块。
- `SET ROLE`、`RESET ROLE`、`GRANT`、`REVOKE`、`ALTER USER` 和策略语句立即生效。
  包含这类语句且没有写入的消息会逐条执行，不使用隐式事务，因此后面的失败不会撤销
  前面的语句。与写入混用时，整条消息会在执行前以 `0A000` 拒绝。
- `statement_timeout` 会以 `57014` 取消正在运行的查询；连接仍可继续使用。
- 未实现 `idle_in_transaction_session_timeout`。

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
  结束时失效。其他情况下，它只给出 `25P01` 警告，不改变任何值。
- `ROLLBACK TO SAVEPOINT` 恢复 savepoint 时的值。

未知设置返回 `42704`，`SET GLOBAL` 返回 `0A000`。在事务块外，如果多语句消息
不作为一个事务运行（例如它出现在 `BEGIN` 之前），`SET LOCAL TIME ZONE` 也返回 `0A000`。
无效值返回 `22023`；但对在此端点不起作用的设置（如 `lock_timeout`、`client_min_messages`），普通 `SET` 会被接受并忽略。

## 下一步

- [目录与 Schema](catalog.md)
- [兼容性](compatibility.md)
- [运维](operations.md)
