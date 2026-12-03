---
sidebar_position: 3
---

# dlt

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

[dlt](https://dlthub.com/) 是 Python ELT 库。Postgres destination 会把规范化文件用 `INSERT ... VALUES` 或 `COPY ... FROM STDIN WITH (FORMAT CSV, ...)` 写入目标表。

## 配置

```python
import dlt
from dlt.destinations import postgres

pipeline = dlt.pipeline(
    pipeline_name="orders",
    dataset_name="public",  # 也可以是 "marts" 这样的 PostgreSQL-only schema
    destination=postgres(
        credentials="postgresql://USER:PASSWORD@HOST:5432/default?sslmode=require",
        # wire 前端拒绝多语句 simple-query 里的 DDL。dlt 需要逐条执行 schema update。
        supports_multiple_statements=False,
        # 通用 CREATE INDEX 不在支持的索引范围内。
        create_indexes=False,
    ),
)

pipeline.run(
    [{"id": 1, "amount": 42.0}],
    table_name="orders",
    write_disposition="append",
    loader_file_format="insert_values",
)
```

`dataset_name` 映射到所连接 LakeSoul namespace 内的 PostgreSQL schema。`public` 是 Spark/Flink 共享层；其他名称是 PostgreSQL-only schema。dlt 还会在所选 schema 创建自己的 `_dlt_loads`、`_dlt_version` 和 `_dlt_pipeline_state` 表。

## 写入行为

| 模式 | 状态 | 实现 |
| --- | --- | --- |
| `append` + `insert_values` | Certified | 批量 `INSERT ... VALUES` |
| `append` + `csv` | Certified | `COPY ... FROM STDIN WITH (FORMAT CSV, FORCE_NULL (...))` |
| `replace`（默认策略） | Certified | 用新 load 替换整表内容 |
| `merge` / upsert | **Blocked** | dlt 生成 `MERGE INTO`，并使用 staging/temporary 表 |
| `insert-from-staging` / `staging-optimized` replace | **Blocked** | 需要 staging 表和 `INSERT` 支持；临时表只支持 CTAS/SELECT/DROP |

`merge` 不是配置细节：dlt 的 Postgres destination 用 `MERGE INTO` 做 upsert，并为多种 merge 策略创建 staging 表。前端尚未实现 `MERGE`；临时表虽然支持 CTAS、SELECT 和 DROP，但不支持 dlt staging 路径需要的 `INSERT`。因此 merge pipeline 应改用 `append`/`replace`，或在 LakeSoul 之外完成合并。

## 必需的 dlt 设置

- `supports_multiple_statements=False`：dlt 默认把整个 schema update 放在一条 simple-query 消息里。前端拒绝多语句 batch 中的 DDL，因为这些语句并不共享同一个事务。该 capability 让 dlt 逐条执行 DDL。
- `create_indexes=False`：dlt 否则会为 hint 创建 `UNIQUE` 索引；通用 btree/unique 索引不在支持范围内。

## 已验证基线

- dlt **1.32.0** 加 `postgres` extra，真实 pipeline。
- 覆盖 `insert_values` append、CSV/COPY append 和 `write_disposition="replace"`；每次运行后用 psycopg2 读回行。
- 自定义 dataset schema（`dataset_name="marts"`）的 append、CSV/COPY 和 replace。`public` 仍是 Spark/Flink 可见的共享层。
- 测试：
  [`client-compat/integrations/dlt/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/dlt/test.sh)
- CI job：`client-compat` / `integration-compat`。

## 常见问题

| 现象 | 原因 |
| --- | --- |
| `LakeSoul DDL cannot be combined with other statements` | `supports_multiple_statements` 仍为 `True`；在 destination 上设为 `False`。 |
| `COPY option FORCE_NULL` unsupported | 旧的 server 构建；当前 server 已实现 CSV `FORCE_NULL`。 |
| `MERGE` / `CREATE TEMPORARY TABLE` 报错 | 使用了 `write_disposition="merge"` 或 staging replace 策略；改用 append/replace。 |
| dlt state 指向已删除的 warehouse 文件 | 上次运行使用了不同 warehouse，留下 `_dlt_*` 元数据；删除这些表或使用新的 namespace。 |
