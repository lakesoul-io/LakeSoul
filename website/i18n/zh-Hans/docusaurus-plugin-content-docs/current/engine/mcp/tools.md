---
sidebar_position: 2
sidebar_label: 工具
---

# MCP 工具

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

所有工具统一使用 `lakesoul_` 前缀。只读工具对所有已认证的 workspace 用户开放；写工具
需要 `readwrite` 或 `admin`，管理类工具需要 `admin`，角色矩阵见[概览](overview.md#鉴权与角色)。

涉及 DDL、订阅、FDW 对象或向量索引变更的工具都使用[概览](overview.md#两阶段确认)中
描述的两阶段确认：第一次调用返回 `confirmation_required` 和预览，第二次调用携带同样的
参数以及 `confirm_token`。

除非特别说明，`schema` 默认为 `public`，`table` 和 `column` 是标识符，`table` 在当前
配置的 LakeSoul database（namespace）中解析。查询参数使用 psycopg `%s` 占位符。

## 上下文

### `lakesoul_whoami`

返回当前的 `sub`、`group`、workspace `role`、令牌过期时间和服务名。该工具不连接
LakeSoul，建议在选择工作流前先调用。

## Catalog

### `lakesoul_list_namespaces`

列出当前 workspace 可见的 LakeSoul namespace，返回 `namespace` 字段。

### `lakesoul_list_tables`

参数：可选 `schema`，可选 `pattern`（大小写不敏感的表名片段）。返回当前 database 中
表和视图的 `table_schema`、`table_name` 和 `table_type`。

### `lakesoul_describe_table`

参数：`table`，可选 `schema`。

返回：

- `columns`：`information_schema.columns` 行；
- `primary_key`：来自 `pg_index` 的有序主键列名；
- `indexes`：`pg_indexes` 行，包含向量和全文索引声明；
- `warnings`：可选，当某个可选的 catalog 查询不可用时出现。

### `lakesoul_list_snapshots`

参数：`table`，可选 `schema`。对表执行 `SHOW TAGS`，返回带标签的快照和版本信息。

## SQL

### `lakesoul_query`

参数：`sql`，可选 `params`（列表）、`max_rows`、`timeout_ms`。

在 `READ ONLY` 事务中执行恰好一条只读 SQL。返回 `columns`、`rows`、`row_count` 和
`truncated`。`max_rows` 受 `LAKESOUL_MCP_QUERY_MAX_LIMIT` 限制（默认最大 2000）。

```json
{
  "sql": "SELECT id, title FROM documents WHERE tenant_id = %s ORDER BY id LIMIT 20",
  "params": ["acme"]
}
```

`lakesoul_query` 会拒绝数据修改语句以及第一关键字不是只读关键字的语句。写操作请使用
`lakesoul_execute`。

### `lakesoul_explain`

参数：`sql`，可选 `params`、`timeout_ms`。执行 `EXPLAIN <sql>`，不实际执行语句，返回
计划行。

### `lakesoul_execute`

参数：`sql`，可选 `params`、`timeout_ms`、`confirm_token`。

在一个事务中执行一条或多条 DML 或表/schema DDL。`readwrite` 可以执行 DML（`INSERT`、
`UPDATE`、`DELETE`、`MERGE`）；DDL（表和 schema 上的 `CREATE`、`ALTER`、`DROP`、
`TRUNCATE`、`COMMENT`）需要 `admin`，第一次调用返回 `confirmation_required`。

`lakesoul_execute` 不接受的语句：

- `GRANT`、`REVOKE`、用户/角色/用户组管理；
- 订阅、FDW、扩展以及向量/全文索引 DDL；
- 携带连接串或凭据的语句；
- `SET`、`BEGIN` 等会话控制语句。

只有 `sql` 包含单条语句时才能使用 `params`。

```json
{
  "sql": "CREATE TABLE events (id bigint primary key, body text)",
  "confirm_token": "<token from the first call>"
}
```

## 向量检索

### `lakesoul_vector_search`

参数：`table`、`column`、`query_vector`，可选 `top_k`（默认 10）、`schema`、
`filter_sql`、`metric`、`nprobe`、`rerank`、`exact_overfetch`、`select_columns`、
`timeout_ms`。

- `query_vector` 是数字组成的 JSON 数组，可以传列表或 JSON 字符串。
- `metric` 支持 `L2`（`<->`）、`IP`（`<#>`，负内积按升序）和 `cosine`（`<=>`）。
  cosine 走精确计算路径，不能使用向量索引；需要索引做 cosine 检索时应在写入时归一化
  向量并使用 `IP`。
- `filter_sql` 会作为 `WHERE` 条件追加。
- `nprobe` 设置 `lakesoul_vector_search.nprobe`；`rerank` 为 `index` 或 `exact`；
  `exact_overfetch` 设置精确模式下的候选倍数。
- `select_columns` 默认为全部列，建议只选择主键和需要的列。

返回标准查询结果（`columns`、`rows`、`row_count`、`truncated`），并附带 `metric` 和
可选的 `note`。

```json
{
  "table": "documents",
  "column": "embedding",
  "query_vector": [0.12, 0.98, 0.31],
  "top_k": 10,
  "metric": "L2",
  "filter_sql": "tenant_id = 'acme'",
  "select_columns": ["id", "title"],
  "nprobe": 64
}
```

### `lakesoul_describe_vector_index`

参数：`table`，可选 `schema`、`column`。

返回 `pg_indexes` 中的向量索引声明（名称和定义）。LakeSoul 目前还没有暴露完整的构建
进度和覆盖状态，该工具只返回声明信息。

### `lakesoul_create_vector_index`

角色：`admin`。需要确认。

参数：`table`、`column`，可选 `schema`、`index_name`（默认 `<table>_<column>_idx`）、
`metric`（`L2` 或 `IP`）、`dim`（用于可变长向量列）。

执行 `CREATE INDEX ... ON ... USING hnsw (...)`，可通过 `WITH` 传入 `metric` 和 `dim`。
LakeSoul 会校验表、向量列和索引配置。

### `lakesoul_rebuild_vector_index`

角色：`admin`。需要确认。

参数：`table`，可选 `schema`。调用
`lakesoul_rebuild_index('<table>', 'vector')` 重建表上的所有向量索引。耗时较长的重建会
受服务配置的语句超时限制。

### `lakesoul_drop_vector_index`

角色：`admin`。除 `dry_run=true` 外需要确认。

参数：`table`、`column`，可选 `schema`、`keep_declaration`（默认 `false`）、
`purge_files`（默认 `true`）、`grace_seconds`（默认 `0.0`）、`wait_for_cleanup`（默认
`false`）、`dry_run`（默认 `false`）、`confirm_token`。

调用 `lakesoul_drop_vector_index` 并返回其报告。建议先用 `dry_run=true` 查看计划执行的
操作。非 dry-run 的 SQL 删除需要 endpoint 允许索引 DDL
（`LAKESOUL_ALLOW_INDEX_DDL=1`）；如果 endpoint 禁用了它，工具会返回 LakeSoul 的错误。

## 增量 SQL

### `lakesoul_run_incremental_sql`

角色：`readwrite` 或 `admin`。

参数：`sql`，可选 `params`、`timeout_ms`。

执行恰好一条 `INSERT ... SELECT` 语句。服务会在同一连接上先执行
`SET lakesoul.ivm.enabled = on`，然后在一个事务中执行该语句。第一次执行会自动
bootstrap 目标表；后续执行只读取目标游标之后的新提交，并只写入变化的行。

- 目标表应为带 CDC 变更列（默认 `rowKinds`）的主键表。
- 工具只返回本次执行结果；LakeSoul 的游标目前无法通过该服务查询。
- 不保存任务或调度配置；调度和 Airflow 集成属于后续版本。
- 执行是重放安全的：超时后重试同一语句是安全的，LakeSoul 会跳过已提交的窗口。

```json
{
  "sql": "INSERT INTO daily_revenue SELECT date_trunc('day', ts) AS day, region, sum(amount) FROM orders GROUP BY 1, 2"
}
```

## 订阅

订阅状态工具调用 LakeSoul pgwire endpoint 暴露的函数；权限由 LakeSoul 校验，
`source_url` 返回时已脱敏。

### `lakesoul_list_subscriptions`

调用 `lakesoul_subscriptions()`，返回状态、快照进度、处理和源端位置、`lag_bytes`、
`lag_seconds`、`metrics_updated_at` 和 `last_error`。

### `lakesoul_describe_subscription`

参数：`subscription_id`。

返回 `found`、订阅汇总信息，以及 `lakesoul_subscription_tables()` 的逐表明细（快照
状态/百分比/行数、数据位置、lag 和最近错误）。

### `lakesoul_create_subscription`

角色：`admin`。需要确认。

参数：

- `name`：订阅标识；
- `source_kind`：`postgres` 或 `mysql`；
- `connection`：源连接串（敏感）；
- `tables`：非空的 `{ "source": "...", "target": "..." }` 映射列表；source 和 target
  可以写成 `schema.table` 或 `namespace.table`；
- `publication`：PostgreSQL 必填，MySQL 不允许传入；
- `options`：可选的 `WITH` 标量选项（例如 `snapshot`、`auto_create`、
  `schema_evolution`、`commit_rows`）；MySQL 必须包含 `server_id`。

工具执行 `CREATE SUBSCRIPTION ... TABLES (...) WITH (...)`，返回命令结果和
`subscription_id`。之后可以用 `lakesoul_describe_subscription` 查看快照和流式同步状态。

### `lakesoul_enable_subscription`

角色：`admin`。需要确认。执行 `ALTER SUBSCRIPTION ... ENABLE`，从持久化 watermark 继续。

### `lakesoul_disable_subscription`

角色：`admin`。需要确认。执行 `ALTER SUBSCRIPTION ... DISABLE`。源端 replication slot
会保留，长时间停用可能导致源端 WAL 堆积。

### `lakesoul_drop_subscription`

角色：`admin`。需要确认。执行 `DROP SUBSCRIPTION ...`，删除源端 slot 和订阅元数据；
不会删除自动创建的目标表。

## FDW

### `lakesoul_list_foreign_servers`

列出 `pg_foreign_server` 行，不返回凭据。该工具要求 LakeSoul endpoint 暴露
`pg_foreign_server` catalog；如果部署的 endpoint 不支持，会返回 catalog 错误。

### `lakesoul_create_foreign_server`

角色：`admin`。需要确认。

参数：`name`、`driver`、`uri`，可选 `dialect`、`options`（标量值），以及
`confirm_token`。

执行 `CREATE EXTENSION IF NOT EXISTS adbc_fdw` 和
`CREATE SERVER ... FOREIGN DATA WRAPPER adbc_fdw OPTIONS (...)`。`uri` 按敏感信息处理。
支持的 `dialect` 值为 `postgres`、`mysql`、`sqlite`、`duckdb`、`bigquery`、
`snowflake` 和 `generic`。

### `lakesoul_create_user_mapping`

角色：`admin`。需要确认。

参数：`server`、`user`、`password`，可选 `options`、`confirm_token`。

执行 `CREATE USER MAPPING FOR CURRENT_USER SERVER ... OPTIONS (user ..., password ...)`。
密码和选项值会在预览、错误和审计记录中脱敏。

### `lakesoul_drop_foreign_server`

角色：`admin`。需要确认。参数：`server`，可选 `cascade`（默认 `false`）。执行
`DROP SERVER ...`。不带 `CASCADE` 时，如果仍有依赖的 foreign table，LakeSoul 会拒绝
删除。

### `lakesoul_create_foreign_table`

角色：`admin`。需要确认。

参数：`name`、`server`、`remote_schema`、`remote_table`、`columns`（非空的
`{ "name": "...", "type": "..." }` 列表），可选 `schema`、`confirm_token`。

创建 foreign table 定义。LakeSoul 当前没有实现 `IMPORT FOREIGN SCHEMA`，需要显式提供
列定义。列类型会校验为简单的 PostgreSQL 类型名（例如 `bigint`、`numeric(20,4)`、
`text[]`）。

### `lakesoul_drop_foreign_table`

角色：`admin`。需要确认。参数：`name`，可选 `schema`、`confirm_token`。只删除
foreign table 定义。

## 错误与结果约定

- 认证失败或工具角色不足会在工具执行前被拒绝。
- LakeSoul SQL 错误会作为 MCP 工具错误返回，凭据会脱敏；可用时保留 SQLSTATE。
- `lakesoul_query`、`lakesoul_explain` 和 `lakesoul_vector_search` 返回结构化的小结果
  对象；使用前检查 `truncated`。
- `confirmation_required` 不是错误，表示需要用户查看预览并确认后，再携带确认令牌调用
  同一工具。
