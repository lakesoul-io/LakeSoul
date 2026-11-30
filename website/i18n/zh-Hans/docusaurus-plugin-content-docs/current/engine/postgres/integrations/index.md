---
sidebar_position: 1
---

# 数据集成工具

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本节记录真正运行在 `postgres-lakesoul` PostgreSQL wire 前端的工具，而不仅仅是语言驱动。每个页面列出配置、工具实际生成的写入语句、认证级别和验证版本。

## 认证级别

| 级别 | 含义 |
| --- | --- |
| **Certified** | 真实工具或 connector 在 CI 中按默认写入路径和页面配置运行通过。 |
| **Limited** | 真实工具可以运行，但需要特定模式或设置；至少一种常用模式仍被阻塞。 |
| **Planned** | 下一批计划中的工具，尚未做兼容性承诺。 |
| **Blocked** | 工具的正常写入路径依赖服务端尚未实现的能力；页面记录具体阻塞点，不用变通路径冒充支持。 |

## 工具

| 工具 | 写入路径 | 状态 |
| --- | --- | --- |
| [vector.dev](vector.md) | `INSERT ... SELECT * FROM jsonb_populate_recordset(NULL::t, $1)` | Certified：真实二进制，append |
| [dlt](dlt.md) | `INSERT` 与 CSV `COPY`；append/replace | Limited：需要单语句 DDL 设置；merge 阻塞 |
| [Apache SeaTunnel](seatunnel.md) | JDBC 批量 INSERT、`INSERT ... ON CONFLICT` upsert | Certified：真实本地引擎，append/upsert |
| [Flink JDBC](flink-jdbc.md) | JDBC INSERT、`INSERT ... ON CONFLICT` upsert/delete | Certified：真实 connector，append/upsert/delete |
| [ADBC](adbc.md) | binary `COPY (query) TO STDOUT` 与 `adbc_ingest` binary `COPY FROM STDIN` | Certified：读 + flat scalar ingest；数组写入/metadata 待补 |

语言驱动基线是另一套：psycopg2、psycopg3、SQLAlchemy、pgjdbc 和 pgvector 见
[`client-compat`](https://github.com/lakesoul-io/LakeSoul/tree/main/rust/postgres-lakesoul/client-compat)。

## 尚未认证

| 工具 | 状态 | 原因 |
| --- | --- | --- |
| Kafka Connect JDBC sink | Planned | JDBC 批量/upsert/delete 路径；需要 Kafka Connect harness |
| Debezium JDBC sink | Planned | 同一套 Kafka Connect runtime；生成 `ON CONFLICT` upsert |
| DataX | Planned | JDBC 批量 INSERT；启动器需要 Java 入口 |
| Embulk | Limited 目标 | `insert_direct` 走 COPY；merge 模式需要中间表和 CTE |
| Airbyte destination-postgres | Planned | 3.x Direct Load 需要 connector 级 SQL 验证 |
| Apache NiFi | Planned | `PutDatabaseRecord` over JDBC；Docker 测试较重 |
| Meltano target-postgres | Blocked | 临时表、数据修改 CTE 和 `xmax` |
| dbt-postgres | Blocked | table 模型用 `CREATE TABLE AS`；view 和 incremental 需要不支持的 DDL |

## 运行基线

metadata PostgreSQL 需要先初始化仓库 schema。构建 server 后运行：

```sh
cargo build --profile test-fast -p postgres-lakesoul
TOOLS=vector,dlt,seatunnel,flink-jdbc,adbc \
  ./rust/postgres-lakesoul/client-compat/integrations/run.sh
```

runner 会启动自己的 server，使用 `--require-tls`、临时 warehouse 和随机 loopback 端口。所有工具都用 `sslmode=require` 连接。版本固定在
[`integrations/versions.env`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/versions.env)。

## 明确不承诺的范围

前端当前拒绝 `MERGE INTO`、`CREATE TABLE AS`、`CREATE TEMP TABLE`、`CREATE VIEW`、数据修改 CTE、`UPDATE ... FROM` 和 `DELETE ... USING`。依赖这些能力的工具标记为 Blocked，不会通过改写后的路径偷偷认证。
