---
sidebar_position: 2
sidebar_label: Tools
---

# MCP tools

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

All tools are prefixed with `lakesoul_`. Read-only tools are available to every
authenticated workspace user. Write tools require `readwrite` or `admin`, and
administrative tools require `admin`; see the role table in the
[overview](overview.md#authentication-and-roles).

Tools that change DDL, subscriptions, FDW objects or vector indexes use the
two-step confirmation flow described in the
[overview](overview.md#two-step-confirmation): the first call returns
`confirmation_required` with a preview, and the second call repeats the same
arguments with `confirm_token`.

Unless stated otherwise, `schema` defaults to `public`, `table` and `column`
are identifiers, and `table` is resolved in the configured LakeSoul database
(namespace). Query parameters use psycopg `%s` placeholders.

## Context

### `lakesoul_whoami`

Returns the current `sub`, `group`, workspace `role`, token expiry and server
name. It does not connect to LakeSoul. Call it before choosing a workflow.

## Catalog

### `lakesoul_list_namespaces`

Lists LakeSoul namespaces visible to the current workspace as `namespace` rows.

### `lakesoul_list_tables`

Parameters: optional `schema`, optional `pattern` (a case-insensitive name
substring). Returns `table_schema`, `table_name` and `table_type` for tables and
views in the current database.

### `lakesoul_describe_table`

Parameters: `table`, optional `schema`.

Returns:

- `columns`: `information_schema.columns` rows;
- `primary_key`: ordered primary-key column names from `pg_index`;
- `indexes`: `pg_indexes` rows, including vector and text index declarations;
- `warnings`: optional introspection warnings when an optional catalog query is
  unavailable.

### `lakesoul_list_snapshots`

Parameters: `table`, optional `schema`. Runs `SHOW TAGS` for the table and
returns tagged snapshots and version information.

## SQL

### `lakesoul_query`

Parameters: `sql`, optional `params` (list), optional `max_rows`, optional
`timeout_ms`.

Runs exactly one read-only SQL statement in a `READ ONLY` transaction. The
result has `columns`, `rows`, `row_count` and `truncated`. `max_rows` is capped
by `LAKESOUL_MCP_QUERY_MAX_LIMIT` (default maximum 2000).

```json
{
  "sql": "SELECT id, title FROM documents WHERE tenant_id = %s ORDER BY id LIMIT 20",
  "params": ["acme"]
}
```

`lakesoul_query` rejects data-modifying statements and statements that start
with a non-read keyword. Use `lakesoul_execute` for writes.

### `lakesoul_explain`

Parameters: `sql`, optional `params`, optional `timeout_ms`. Runs
`EXPLAIN <sql>` without executing the statement and returns the plan rows.

### `lakesoul_execute`

Parameters: `sql`, optional `params`, optional `timeout_ms`, optional
`confirm_token`.

Runs one or more DML or table/schema DDL statements in a single transaction.
`readwrite` may run DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`); DDL (`CREATE`,
`ALTER`, `DROP`, `TRUNCATE`, `COMMENT` on tables/schemas) requires `admin` and
returns `confirmation_required` on the first call.

Not accepted through `lakesoul_execute`:

- `GRANT`, `REVOKE`, user/role/group management;
- subscription, FDW, extension and vector/text index DDL;
- statements carrying connection strings or credentials;
- session-control statements such as `SET` or `BEGIN`.

`params` are supported only when `sql` contains a single statement.

```json
{
  "sql": "CREATE TABLE events (id bigint primary key, body text)",
  "confirm_token": "<token from the first call>"
}
```

## Vector search

### `lakesoul_vector_search`

Parameters: `table`, `column`, `query_vector`, optional `top_k` (default 10),
`schema`, `filter_sql`, `metric`, `nprobe`, `rerank`, `exact_overfetch`,
`select_columns`, `timeout_ms`.

- `query_vector` is a JSON array of numbers, either as a list or a JSON string.
- `metric` is `L2` (`<->`), `IP` (`<#>`, negative inner product ordered
  ascending) or `cosine` (`<=>`). Cosine uses the exact path and cannot use the
  vector index; normalize vectors and use `IP` for indexed cosine search.
- `filter_sql` is appended as a `WHERE` condition.
- `nprobe` sets `lakesoul_vector_search.nprobe`; `rerank` is `index` or
  `exact`; `exact_overfetch` sets the candidate multiplier for exact mode.
- `select_columns` defaults to all columns. Include the primary key and only
  the columns needed.

Returns the normal query result (`columns`, `rows`, `row_count`, `truncated`)
plus `metric` and an optional `note`.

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

Parameters: `table`, optional `schema`, optional `column`.

Returns vector index declarations from `pg_indexes` (name and definition).
Complete build progress and coverage status are not exposed by LakeSoul yet;
the tool reports only declarations.

### `lakesoul_create_vector_index`

Role: `admin`. Confirmation required.

Parameters: `table`, `column`, optional `schema`, `index_name` (default
`<table>_<column>_idx`), `metric` (`L2` or `IP`), `dim` (for variable-length
vector columns).

Executes `CREATE INDEX ... ON ... USING hnsw (...)` with optional `WITH`
options for `metric` and `dim`. LakeSoul verifies the table, vector column and
index configuration.

### `lakesoul_rebuild_vector_index`

Role: `admin`. Confirmation required.

Parameters: `table`, optional `schema`. Calls
`lakesoul_rebuild_index('<table>', 'vector')` to rebuild all vector indexes of
the table. Long rebuilds are subject to the statement timeout configured for
the server.

### `lakesoul_drop_vector_index`

Role: `admin`. Confirmation required unless `dry_run=true`.

Parameters: `table`, `column`, optional `schema`, `keep_declaration` (default
`false`), `purge_files` (default `true`), `grace_seconds` (default `0.0`),
`wait_for_cleanup` (default `false`), `dry_run` (default `false`),
`confirm_token`.

Calls `lakesoul_drop_vector_index` and returns its report. Start with
`dry_run=true` to inspect the action. Non-dry-run SQL drops require the LakeSoul
endpoint to allow index DDL (`LAKESOUL_ALLOW_INDEX_DDL=1`); if the endpoint
disables it, the tool returns the LakeSoul error.

## Incremental SQL

### `lakesoul_run_incremental_sql`

Role: `readwrite` or `admin`.

Parameters: `sql`, optional `params`, optional `timeout_ms`.

Executes exactly one `INSERT ... SELECT` statement. On the same connection the
server first runs `SET lakesoul.ivm.enabled = on`, then executes the statement
inside one transaction. The first run bootstraps the target; later runs read
only source commits after the target's cursor and write only changed rows.

- The target is expected to be a keyed CDC table with the change column
  (`rowKinds` by default).
- The tool returns the execution result only. LakeSoul's cursor cannot be
  queried by this server.
- No task or schedule is stored. Scheduling and Airflow integration belong to a
  later version.
- Runs are replay-safe: retrying after a timeout is safe because LakeSoul skips
  windows already committed.

```json
{
  "sql": "INSERT INTO daily_revenue SELECT date_trunc('day', ts) AS day, region, sum(amount) FROM orders GROUP BY 1, 2"
}
```

## Subscriptions

Subscription status tools call the functions exposed by the LakeSoul pgwire
endpoint. Permissions are checked by LakeSoul and `source_url` is returned with
credentials redacted.

### `lakesoul_list_subscriptions`

Calls `lakesoul_subscriptions()` and returns state, snapshot progress,
processed/source positions, `lag_bytes`, `lag_seconds`,
`metrics_updated_at` and `last_error`.

### `lakesoul_describe_subscription`

Parameter: `subscription_id`.

Returns `found`, the subscription summary and per-table rows from
`lakesoul_subscription_tables()` (snapshot state/percent/rows, data position,
lag and last error).

### `lakesoul_create_subscription`

Role: `admin`. Confirmation required.

Parameters:

- `name`: subscription identifier;
- `source_kind`: `postgres` or `mysql`;
- `connection`: source connection string (sensitive);
- `tables`: non-empty list of `{ "source": "...", "target": "..." }` mappings;
  source and target may be qualified as `schema.table` or `namespace.table`;
- `publication`: required for PostgreSQL, forbidden for MySQL;
- `options`: optional `WITH` options as scalars (for example `snapshot`,
  `auto_create`, `schema_evolution`, `commit_rows`); MySQL requires
  `server_id`.

The tool runs `CREATE SUBSCRIPTION ... TABLES (...) WITH (...)` and returns the
command result plus `subscription_id`. Use
`lakesoul_describe_subscription` to follow snapshot and streaming state.

### `lakesoul_enable_subscription`

Role: `admin`. Confirmation required. Runs `ALTER SUBSCRIPTION ... ENABLE` and
resumes from the persisted watermark.

### `lakesoul_disable_subscription`

Role: `admin`. Confirmation required. Runs `ALTER SUBSCRIPTION ... DISABLE`.
The source replication slot is kept, so a long pause may retain WAL on the
source.

### `lakesoul_drop_subscription`

Role: `admin`. Confirmation required. Runs `DROP SUBSCRIPTION ...`, drops the
source slot and removes subscription metadata. An auto-created target table is
not dropped.

## FDW

### `lakesoul_list_foreign_servers`

Lists `pg_foreign_server` rows without credentials. This requires the LakeSoul
endpoint to expose the `pg_foreign_server` catalog view; if the deployed
endpoint does not expose it, the tool returns the catalog error.

### `lakesoul_create_foreign_server`

Role: `admin`. Confirmation required.

Parameters: `name`, `driver`, `uri`, optional `dialect`, optional `options`
(scalar values), `confirm_token`.

Runs `CREATE EXTENSION IF NOT EXISTS adbc_fdw` and
`CREATE SERVER ... FOREIGN DATA WRAPPER adbc_fdw OPTIONS (...)`. `uri` is
treated as sensitive. Supported dialect values are `postgres`, `mysql`,
`sqlite`, `duckdb`, `bigquery`, `snowflake` and `generic`.

### `lakesoul_create_user_mapping`

Role: `admin`. Confirmation required.

Parameters: `server`, `user`, `password`, optional `options`, `confirm_token`.

Runs `CREATE USER MAPPING FOR CURRENT_USER SERVER ... OPTIONS (user ..., password ...)`.
The password and option values are redacted from previews, errors and audit
records.

### `lakesoul_drop_foreign_server`

Role: `admin`. Confirmation required. Parameters: `server`, optional `cascade`
(default `false`). Runs `DROP SERVER ...`. Without `CASCADE`, LakeSoul refuses to
drop a server that still has dependent foreign tables.

### `lakesoul_create_foreign_table`

Role: `admin`. Confirmation required.

Parameters: `name`, `server`, `remote_schema`, `remote_table`, `columns`
(non-empty list of `{ "name": "...", "type": "..." }`), optional `schema`,
`confirm_token`.

Creates a foreign table definition. `IMPORT FOREIGN SCHEMA` is not implemented
by LakeSoul, so the columns must be supplied explicitly. Column types are
validated as simple PostgreSQL type names (for example `bigint`,
`numeric(20,4)`, `text[]`).

### `lakesoul_drop_foreign_table`

Role: `admin`. Confirmation required. Parameters: `name`, optional `schema`,
`confirm_token`. Drops only the foreign table definition.

## Error and result conventions

- Authentication failures and insufficient tool roles are rejected before the
  tool runs.
- LakeSoul SQL errors are returned as MCP tool errors with credentials
  redacted. SQLSTATE is preserved where available.
- `lakesoul_query`, `lakesoul_explain` and `lakesoul_vector_search` results are
  small structured objects. Check `truncated` before assuming a result is
  complete.
- A `confirmation_required` response is not an error; it means the user must
  review the preview and approve the action before the tool is called again.
