---
sidebar_position: 2
---

# vector.dev

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

[vector.dev](https://vector.dev/) 是日志与指标管道。它的 `postgres` sink 每批写入：

```sql
INSERT INTO <table>
SELECT * FROM jsonb_populate_recordset(NULL::<table>, $1)
```

前端会把该形态改写成 `VALUES` 源，JSON 语义保持一致。本页认证真实二进制在 sink 默认 append 行为下的表现。

## 配置

```toml
[sources.in]
type = "stdin"
decoding.codec = "json"
framing.method = "newline_delimited"

[sinks.pg]
type = "postgres"
inputs = ["in"]
endpoint = "postgresql://USER:PASSWORD@HOST:5432/default?sslmode=require"
table = "vector_events"
pool_size = 1

[sinks.pg.batch]
max_events = 2
timeout_secs = 1
```

目标表需要预先创建。JSON 对象的 key 映射到列名；缺少 key 时该行写 `NULL`。单条事件违反约束会导致整批失败，这与 vector 自己的文档一致。

```sql
CREATE TABLE vector_events (
    id BIGINT PRIMARY KEY,
    name TEXT,
    value DOUBLE PRECISION
);
```

## 写入行为

| 行为 | 支持 |
| --- | --- |
| append 批次 | 是 |
| `jsonb_populate_recordset` 形态 | 是，由 wire 前端改写 |
| `ON CONFLICT DO NOTHING` | vector 0.62 没有该 sink 选项；SQL 形态由 psycopg 基线覆盖 |
| upsert | 否；改用带 upsert 的工具或先做去重 |

标准 runner 要求 TLS；endpoint 使用 `sslmode=require`。自签名测试证书在 `require` 模式下不校验证书链。

## 已验证基线

- vector **0.62.0**（`x86_64-unknown-linux-gnu`），真实二进制。
- 三条 JSON 事件、`max_events = 2`，覆盖 sink 的批次边界；进程停止后比对行和值。
- 测试：
  [`client-compat/integrations/vector/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/vector/test.sh)
- CI job：`client-compat` / `integration-compat`。

## 常见问题

| 现象 | 原因 |
| --- | --- |
| `relation "..." does not exist` | vector 不建表；先创建目标表。 |
| 单条事件触发 `23505` | sink 没有 upsert；使用唯一 key 或在 SQL 层 `DO NOTHING`。 |
| 整批失败 | 单条格式错误或重复事件会让 `jsonb_populate_recordset` 整批失败；排查时可调小 `max_events`。 |
