---
sidebar_position: 1
sidebar_label: 概览
---

# PostgreSQL 前端

<!--
SPDX-FileCopyrightText: 2023 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul pg_endpoint` 是实现了 PostgreSQL wire protocol 的 LakeSoul 引擎。把 `psql`、JDBC、`pgx` 或 BI 工具接到它上面，语句就在湖仓引擎里、在对象存储上执行。

它不是 PostgreSQL 扩展。没有 Postgres 进程执行查询，也没有数据被复制进 Postgres 堆表；元数据库是独立的基础设施。

## `lakesoul` 可执行文件

`lakesoul` 是 LakeSoul 唯一的可执行文件，包含 PostgreSQL wire 端点、分布式 worker 和逻辑复制订阅进程。部署镜像因此只包含一个二进制，而不是每个角色一个。三个角色共享对象存储和元数据配置，但各自独立启动。

| 子命令 | 角色 | 替代 |
| --- | --- | --- |
| `lakesoul pg_endpoint` | PostgreSQL wire 端点和查询 coordinator | `postgres-lakesoul` |
| `lakesoul worker` | 执行 scan、shuffle 和 merge 阶段的分布式 worker | `lakesoul-worker` |
| `lakesoul subscribe` | 单个逻辑复制订阅进程 | `postgres-lakesoul --subscribe` |

从仓库根目录构建：

```bash
# 开发构建：rust/target/debug/lakesoul
cargo build -p lakesoul --bin lakesoul

# 发布镜像使用的 profile：rust/target/binary/lakesoul
cargo build --profile binary -p lakesoul --bin lakesoul
```

`binary` profile 继承 `release` 并设置 `panic = "abort"`，同时保留符号，panic backtrace 仍能看到函数名。`nix build .#image` 用同一 profile 构建镜像，可执行文件位于 `/app/lakesoul`。

每个角色有自己的参数，完整列表用对应子命令的 `--help` 查看：

```bash
lakesoul pg_endpoint --help
lakesoul worker --help
lakesoul subscribe --help
```

端点还把只运行 supervisor 的模式保留为参数：`lakesoul pg_endpoint --subscription-runner` 只运行订阅 reconciler，`lakesoul pg_endpoint --index-maintenance-runner` 只运行 deferred 索引 builder。在 `local` 模式下，端点会自己启动这些子进程。`lakesoul subscribe` 通常由订阅 supervisor 拉起；只有调试或使用自定义 supervisor 时才需要手工启动。

为了兼容旧部署，镜像保留 `/app/postgres-lakesoul` 和 `/app/lakesoul-worker` 指向 `/app/lakesoul` 的 symlink，二进制会根据可执行文件名分派。新的 manifest 和命令应使用上面的子命令。

## 启动

```bash
cargo run -p lakesoul -- pg_endpoint --port 5433 \
  --warehouse-prefix file:///tmp/lakesoul/warehouse
```

元数据库和第一张表见[快速开始：PostgreSQL 端点](../../get-started/quickstart-postgres.md)。

## 支持范围

| 领域 | 支持 |
| --- | --- |
| **连接** | PostgreSQL wire protocol、simple 与 extended query protocol、`pg_catalog`、`psql \d` |
| **DDL** | `CREATE TABLE`、`DROP TABLE`、向量/文本索引的 `CREATE INDEX`、`REINDEX TABLE`、主键、`PARTITIONED BY`、`WITH (...)` 选项 |
| **写入** | `INSERT ... VALUES`（含 `RETURNING`）、`INSERT ... SELECT`、`COPY ... FROM STDIN`、主键表上的 `UPDATE`（CDC 写 tombstone 加新行）、`DELETE`（CDC tombstone、分区清空和分区重写）、`TRUNCATE`（含 `PARTITION (...)`）、`ON CONFLICT DO NOTHING`、通用 `ON CONFLICT ... DO UPDATE`（部分列、表达式和 conflict `WHERE`） |
| **查询** | DataFusion SQL 表面，包括 join、聚合、窗口、CTE 和集合运算 |
| **检索** | 兼容 pgvector 的向量操作符、BM25 的 `text_score` |
| **增量 SQL** | 会话开启后，`INSERT ... SELECT` 维护目标表 |
| **订阅** | `CREATE/DROP/ALTER SUBSCRIPTION` 把 PostgreSQL logical replication 或 MySQL binlog 的变更写入 LakeSoul CDC 表，支持受管快照、schema evolution 和多表订阅 |
| **后台查询** | `lakesoul_submit` 让长 `SELECT` / `INSERT ... SELECT` 脱离提交连接运行，之后可按 query id 轮询、取结果和取消 |
| **事务** | Autocommit 和显式事务块；`READ COMMITTED`；写入使用 deferred publication；失败事务恢复 |
| **目录** | 一个 database 映射一个 LakeSoul namespace；用户表在 `public` |

## 不支持

`COPY ... TO` 文件、`COPY ... FROM` 文件、`CREATE TABLE AS`、`CREATE TEMP TABLE`、`DELETE ... USING`、非 `READ COMMITTED` 隔离级别，以及多语句 simple-query batch 里的写入，都会以 SQLSTATE `0A000` 被拒绝。显式事务块里的写入使用 deferred publication；Phase 1 中非 CDC `DELETE` 重写和 `TRUNCATE` 在事务块内会被拒绝。完整列表见[兼容性矩阵](compatibility.md)。

## 下一步

- [DDL](ddl.md)
- [写入与 Upsert](insert-and-upsert.md)
- [DELETE 与 TRUNCATE](delete-and-truncate.md)
- [COPY](copy.md)
- [事务与目录](transactions-and-catalog.md)
- [PostgreSQL 订阅](subscription.md)
- [后台查询](detached-queries.md)
- [兼容性](compatibility.md)
- [运维](operations.md)
