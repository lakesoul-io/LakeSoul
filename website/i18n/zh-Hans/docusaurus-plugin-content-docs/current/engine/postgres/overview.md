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

`lakesoul` 是 LakeSoul 唯一的可执行文件，包含 PostgreSQL wire 端点、分布式 worker、逻辑复制订阅进程和后台 runner。部署镜像因此只包含一个二进制，而不是每个角色一个。所有角色共享对象存储和元数据配置，但各自独立启动。

| 子命令 | 角色 |
| --- | --- |
| `lakesoul pg_endpoint` | PostgreSQL wire 端点和查询 coordinator |
| `lakesoul worker` | 执行 scan、shuffle 和 merge 阶段的分布式 worker |
| `lakesoul subscribe` | 单个逻辑复制订阅进程 |
| `lakesoul index_runner` | 为 `index_maintenance = deferred` 的表构建 pending 索引 |
| `lakesoul vector_maintenance` | 补建、合并、重训和回收向量索引 |
| `lakesoul subscription_runner` | external 订阅执行模式下管理订阅子进程的 supervisor |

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
lakesoul index_runner --help
lakesoul vector_maintenance --help
lakesoul subscription_runner --help
```

`index_runner` 和 `subscription_runner` 复用端点的 parser，它们的 `--help`
同时列出共享的 metadata、对象存储和内存参数，以及 runner 自己的参数。
`vector_maintenance` 使用专门的维护参数，通过 `LAKESOUL_PG_*` 读取元数据凭据。

### 角色子命令

- `lakesoul pg_endpoint` 启动 PostgreSQL wire server 和查询 coordinator。参数见[运维](operations.md)；本地启动示例见[启动](#启动)。
- `lakesoul worker` 加入分布式执行集群，执行 scan、shuffle 和 merge 阶段。它需要和端点相同的元数据与 warehouse 配置；示例见[Compaction 与清理](compaction-and-cleanup.md#压缩)。
- `lakesoul subscribe --subscription-id <id>` 运行 metadata 中保存的单个订阅。订阅 supervisor 会自动拉起它；只有调试或使用自定义 supervisor 时才需要手工启动。
- `lakesoul index_runner` 为 `index_maintenance = deferred` 的表构建 pending 索引。在 `local` 模式下，端点会自己启动并监督这个子命令；`external` 把它交给独立 Deployment。可以运行一个或多个实例：`maintenance.lease` 中的租约保证同一时间只有一个实例在工作。
- `lakesoul vector_maintenance --profile maintenance` 运行后台向量索引维护。支持常驻、`--once` 单次补建、只读 `--stats` 和显式分页 GC，部署和参数示例见 [Upsert 与 Compaction](../vector-search/upsert-compaction.md)。
- `lakesoul subscription_runner` 在 `--subscription-executor external` 时运行订阅 supervisor，管理 `lakesoul subscribe` 子进程及其租约；只应运行一个副本。

端点仍然接受 `--index-maintenance-runner` 和 `--subscription-runner`，作为这两个 runner 模式的底层参数。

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
| **DDL** | `CREATE DATABASE [IF NOT EXISTS]`、`CREATE SCHEMA [IF NOT EXISTS] [AUTHORIZATION]`、`DROP SCHEMA [CASCADE]`、`ALTER SCHEMA ... RENAME/OWNER TO`、`COMMENT ON SCHEMA`、`CREATE TABLE`/`CREATE TABLE AS`/`CREATE VIEW`、`DROP TABLE`/`DROP VIEW`、向量/文本索引的 `CREATE INDEX`、`REINDEX TABLE`、主键、`PARTITIONED BY`、`WITH (...)` 选项 |
| **写入** | `INSERT ... VALUES`（含 `RETURNING`）、`INSERT ... SELECT`、`COPY ... FROM STDIN`、主键表上的 `UPDATE`（CDC 写 tombstone 加新行）、`DELETE`（CDC tombstone、分区清空和分区重写）、`TRUNCATE`（含 `PARTITION (...)`）、`ON CONFLICT DO NOTHING`、通用 `ON CONFLICT ... DO UPDATE`（部分列、表达式和 conflict `WHERE`） |
| **查询** | DataFusion SQL 表面，包括 join、聚合、窗口、CTE 和集合运算 |
| **检索** | 兼容 pgvector 的向量操作符、BM25 的 `text_score` |
| **增量 SQL** | 会话开启后，`INSERT ... SELECT` 维护目标表 |
| **订阅** | `CREATE/DROP/ALTER SUBSCRIPTION` 把 PostgreSQL logical replication 或 MySQL binlog 的变更写入 LakeSoul CDC 表，支持受管快照、schema evolution 和多表订阅 |
| **后台查询** | `lakesoul_submit` 让长 `SELECT` / `INSERT ... SELECT` 脱离提交连接运行，之后可按 query id 轮询、取结果和取消 |
| **事务** | Autocommit 和显式事务块；`READ COMMITTED`；写入使用 deferred publication；失败事务恢复 |
| **目录** | 一个 database 映射一个 LakeSoul namespace；`public` 是共享读写层，自定义 schema 仅 PostgreSQL 可见；未限定 relation 名遵循 `search_path`；见[目录与 Schema](catalog.md) |

## 不支持

`COPY ... TO` 文件、`COPY ... FROM` 文件、`DROP DATABASE`、`DELETE ... USING`、非 `READ COMMITTED` 隔离级别，以及多语句 simple-query batch 里的写入，都会以 SQLSTATE `0A000` 被拒绝。显式事务块里的写入使用 deferred publication；Phase 1 中非 CDC `DELETE` 重写和 `TRUNCATE` 在事务块内会被拒绝。完整列表见[兼容性矩阵](compatibility.md)。

## 下一步

- [目录与 Schema](catalog.md)
- [DDL](ddl.md)
- [写入与 Upsert](insert-and-upsert.md)
- [DELETE 与 TRUNCATE](delete-and-truncate.md)
- [COPY](copy.md)
- [事务](transactions-and-catalog.md)
- [PostgreSQL 订阅](subscription.md)
- [后台查询](detached-queries.md)
- [兼容性](compatibility.md)
- [运维](operations.md)
