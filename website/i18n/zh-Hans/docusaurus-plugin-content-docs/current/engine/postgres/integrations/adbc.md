---
sidebar_position: 6
---

# ADBC（Arrow Database Connectivity）

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

[ADBC PostgreSQL driver](https://arrow.apache.org/adbc/current/driver/postgresql.html)
是 libpq-based 的 Arrow 客户端。它默认不发送普通逐行 `SELECT`：

- **读**：`COPY (<query>) TO STDOUT (FORMAT binary)`
- **写**：`adbc_ingest` / `COPY <table> (<columns>) FROM STDIN (FORMAT binary)`
- **事务**：ADBC 在 statement 前开启事务，`commit()` 时发布

前端支持两个方向的 binary COPY：flat scalar 列和一维数组。Binary 导出复用
PostgreSQL 结果路径的 Arrow 编码器，因此 `uuid`、`jsonb`、`money`、`numeric`、
日期/时间和数组保持 PostgreSQL 表示。Catalog metadata
（`adbc_get_objects`、`adbc_get_table_schema`、`adbc_get_statistics`）由
`pg_catalog` 和 table provider 回答。

## 连接

```python
import adbc_driver_postgresql.dbapi as adbc

connection = adbc.connect(
    "postgresql://USER:PASSWORD@HOST:5432/default?sslmode=require"
)
```

驱动使用 `libpq`；Python wheel 需要系统 libpq（仓库的 PostgreSQL client 包会
提供）。标准 TLS 测试服务使用 `sslmode=require`。

## 读

```python
with connection.cursor() as cursor:
    cursor.execute("SELECT id, name, amount FROM orders ORDER BY id")
    table = cursor.fetch_arrow_table()
```

默认 `use_copy=true`。ADBC 先 prepare/describe，再执行
`COPY (SELECT ...) TO STDOUT (FORMAT binary)`。服务端发送 PGCOPY header、
每行一个 `CopyData` 和 trailer；空结果是 header 加 trailer。

| 读取路径 | 状态 |
| --- | --- |
| 默认 binary `COPY` | Certified |
| flat scalar、`numeric`、`uuid`、`jsonb`、日期/时间 | Certified |
| 一维数组 | Certified |
| `use_copy=disabled`（binary extended-result fallback） | 已认证 |

## 写

```python
import pyarrow as pa

data = pa.table({
    "id": pa.array([1, 2], pa.int64()),
    "name": pa.array(["one", "two"], pa.string()),
})

with connection.cursor() as cursor:
    cursor.adbc_ingest("orders", data, mode="create")
connection.commit()
```

`adbc_ingest` 的 `create`、`append`、`replace` 和 `create_append` 在 flat scalar
列上已认证。ADBC 在事务内 append，`connection.commit()` 时发布。数组、`uuid` 和
`jsonb` ingest 在预建表上以 `mode="append"` 认证；ADBC 发送 PostgreSQL binary
数组布局，服务端按标量规则解码每个元素（包括 `jsonb` 的 version 字节）。

ADBC 按 Arrow schema 建表。Arrow `Decimal` 映射为无精度 PostgreSQL `numeric`；
LakeSoul 当前拒绝无精度 `NUMERIC`。Decimal 数据请预建 `NUMERIC(p,s)` 表并使用
`mode="append"`，或等待 DDL 策略决策。

| 写入路径 | 状态 |
| --- | --- |
| `mode="create"` / `"create_append"` / `"replace"` | flat scalar 已认证 |
| `mode="append"` 到已有 flat 表 | 已认证 |
| Decimal append 到 `NUMERIC(p,s)` | 已认证 |
| 数组 append（`text[]`、`bigint[]`、`numeric[]`、`uuid[]`、`jsonb[]`） | 已认证，一维 |
| `adbc_get_objects` | 已认证：catalog/schema/table/column/主键 |
| `adbc_get_table_schema` | 已认证 |
| `adbc_get_statistics` | 空结果：LakeSoul 没有 `ANALYZE` |

## 已验证基线

- `adbc-driver-postgresql` **1.13.0**、`pyarrow`、真实 Python ADBC DBAPI。
- 默认 binary COPY 读取：flat scalar、`numeric`、`uuid`、`jsonb`、一维数组、
  NULL、空结果和参数化查询。
- 写入：`adbc_ingest` create/append/replace/create_append、decimal append、
  数组/`uuid`/`jsonb` append 和事务回滚。
- Metadata：`adbc_get_objects`（含主键约束）、`adbc_get_table_schema`、
  `adbc_get_statistics` 和 `adbc_get_table_types`。
- 读取回退：`use_copy=false` 的 extended binary result。
- 测试：
  [`client-compat/integrations/adbc/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/adbc/test.sh)
- CI job：`client-compat` / `integration-compat`。

## 常见问题

| 现象 | 原因 |
| --- | --- |
| `Failed to prepare query ... ?` | ADBC 驱动发送 PostgreSQL 原生 `$1` 占位符，不是 DBAPI `?`；使用 `$1`、`$2`。 |
| `Failed to execute COPY ... missing end-of-data marker` | 旧 server 强制要求 optional binary trailer；当前 server 在完整行边界接受 `CopyDone`。 |
| `Column ... does not exist in target table` | ADBC append 使用 `"schema" . "table"`；当前 `parse_ident` shim 会去掉该空白。 |
| `mode="create"` 的 `numeric` DDL 错误 | Arrow Decimal 变成无精度 `numeric`；预建 `NUMERIC(p,s)` 并用 append。 |
| `jsonb[]` ingest 失败 | Arrow 字段需要 canonical `arrow.json` extension（`pa.json_()`）；普通字符串列表不会被标记为 JSON。 |
| 多维数组被拒绝 | LakeSoul 只存一维 Arrow list；`ndim > 1` 或下界不是 1 的 PostgreSQL 数组返回 `0A000`。 |
| `adbc_get_statistics` 没有行 | LakeSoul 没有 `ANALYZE`/`pg_stats`；调用成功但统计列表为空。 |
