---
sidebar_position: 4
---

# Apache SeaTunnel

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

[Apache SeaTunnel](https://seatunnel.apache.org/) 是数据集成引擎。它的 JDBC sink 根据上游 schema 和行类型生成 SQL；PostgreSQL 的 upsert 形态是：

```sql
INSERT INTO "public"."orders" ("id", "amount")
VALUES (?, ?)
ON CONFLICT ("id") DO UPDATE SET "amount" = EXCLUDED."amount"
```

## 配置

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    schema = { fields { id = "bigint", val = "string" } }
    rows = [
      { kind = INSERT, fields = [1, "one"] },
      { kind = INSERT, fields = [2, "two"] }
    ]
  }
}

sink {
  Jdbc {
    plugin_input = "fake"
    driver = "org.postgresql.Driver"
    url = "jdbc:postgresql://HOST:5432/default?sslmode=require"
    username = "USER"
    password = "PASSWORD"
    generate_sink_sql = true
    database = "default"
    table = "public.orders"
    primary_keys = ["id"]
    schema_save_mode = "IGNORE"
    data_save_mode = "APPEND_DATA"
    enable_upsert = true
    batch_size = 2
  }
}
```

`database` 是 PostgreSQL 数据库名（同时用于 JDBC URL），`table` 携带 schema 和表名（`public.orders`）。不要把 `database` 设为 `public`，否则 SeaTunnel 会尝试连接名为 `public` 的数据库。

目标表必须预先存在。`schema_save_mode = "IGNORE"` 阻止 SeaTunnel 发 DDL；`data_save_mode = "APPEND_DATA"` 保留已有数据。

## 写入行为

| 模式 | 状态 | SQL |
| --- | --- | --- |
| 生成 append（`generate_sink_sql=true`，无 `primary_keys`） | Certified | `INSERT ... VALUES` |
| 生成 upsert（`primary_keys` + `enable_upsert=true`） | Certified | `INSERT ... ON CONFLICT (...) DO UPDATE SET ... = EXCLUDED....` |
| `data_save_mode = "DROP_DATA"` | 未纳入基线 | SeaTunnel 会 truncate/清空目标 |
| `use_copy_statement = true` | 未纳入基线 | SeaTunnel 的 pgjdbc `CopyManager` 路径 |
| `is_exactly_once = true` | 不支持 | 需要 XA 事务；保持 false |

SeaTunnel 在解析目标表时会探测 JDBC index metadata。LakeSoul 暴露主键但没有二级索引，因此 2.3.13 会记录一条非致命的 `_pg_expandarray` 警告。显式设置 `primary_keys`，生成的 SQL 就不依赖该探测。

## 已验证基线

- SeaTunnel **2.3.13**，本地 Zeta 引擎（`-m local`），JDK 11。
- append 和 upsert job 使用显式 `FakeSource` 行；upsert job 运行两次，更新一个 key 并插入另一个；用 psql 读回行。
- 测试：
  [`client-compat/integrations/seatunnel/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/seatunnel/test.sh)
- CI job：`client-compat` / `integration-compat`。

## 常见问题

| 现象 | 原因 |
| --- | --- |
| `schema "default" does not exist` | `database` 不是 PostgreSQL 数据库名；使用 JDBC URL 中的数据库。 |
| `database "public" does not exist` | 把 `database` 设成了 schema；schema 应放在 `table` 中。 |
| 生成的 SQL 没有 `ON CONFLICT` | 缺少 `primary_keys` 或 `enable_upsert` 为 false。 |
| `_pg_expandarray` 警告 | SeaTunnel 的可选索引探测；显式设置 `primary_keys` 时不影响写入。 |
