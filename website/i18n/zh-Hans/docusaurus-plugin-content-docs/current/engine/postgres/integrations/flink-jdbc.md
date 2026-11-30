---
sidebar_position: 5
---

# Flink JDBC

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

Apache Flink 的 JDBC connector 通过 DataStream 或 Table API 写表。它的 PostgreSQL dialect 生成：

```sql
-- append
INSERT INTO "flink_append" ("id", "val") VALUES (?, ?)
-- upsert（sink 带主键）
INSERT INTO "flink_upsert" ("id", "val") VALUES (?, ?)
ON CONFLICT ("id") DO UPDATE SET "val" = EXCLUDED."val"
-- delete
DELETE FROM "flink_upsert" WHERE "id" = ?
```

## 配置

```sql
CREATE TABLE orders_sink (
  id BIGINT NOT NULL,
  amount DOUBLE,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://HOST:5432/default?sslmode=require',
  'table-name' = 'orders',
  'username' = 'USER',
  'password' = 'PASSWORD',
  'driver' = 'org.postgresql.Driver',
  'sink.buffer-flush.max-rows' = '1000',
  'sink.buffer-flush.interval' = '1s'
);
```

Flink DDL 只存在于 Flink catalog；目标表必须已经在 LakeSoul 中存在。这个 sink 不会创建或修改目标表。

带 `RowKind.UPDATE_AFTER`/`DELETE` 的 changelog 流加上 sink DDL 的主键，会选择 connector 的 upsert/delete executor；没有主键的 insert-only 流使用普通 `INSERT`。

## 写入行为

| 路径 | 状态 | SQL |
| --- | --- | --- |
| Append（sink 无主键） | Certified | `INSERT ... VALUES` |
| Upsert（sink 主键 + changelog） | Certified | `INSERT ... ON CONFLICT (...) DO UPDATE SET ...` |
| Delete（changelog `DELETE`） | Certified | `DELETE ... WHERE pk = ?` |
| Exactly-once / XA | 未纳入基线 | 未覆盖 connector 的 XA 路径 |

Flink schema 中主键列必须声明为 `NOT NULL`；否则 Flink 在规划 sink 前就会拒绝可空主键。

## 已验证基线

- Flink **1.20.5**，`flink-connector-jdbc` **3.4.0-1.20**，`flink-connector-jdbc-postgres` **3.4.0-1.20**，JDK 11。
- 本地 MiniCluster 先向主键表写入 insert/update/delete changelog，再向第二张表做 append-only 写入；测试用 JDBC 读回两张表。
- 测试：
  [`client-compat/integrations/flink-jdbc/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/flink-jdbc/test.sh)
- CI job：`client-compat` / `integration-compat`。

## 常见问题

| 现象 | 原因 |
| --- | --- |
| `Invalid primary key ... Column ... is nullable` | 在 Flink schema 中把主键列声明为 `NOT NULL`。 |
| job 无法启动 / 缺 `ExecutionConfig` | 用普通 JVM 运行 connector；Maven `exec:java` 的 plugin classloader 不是 Flink user-code classloader。 |
| `relation ... does not exist` | 目标表未创建；Flink JDBC sink 不执行 DDL。 |
| 计划中没有 `ON CONFLICT` | sink 表没有主键，或输入是 insert-only。 |
