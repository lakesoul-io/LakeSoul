---
name: lakesoul-fdw
description: Configure and use LakeSoul ADBC foreign data wrappers (FDW). Use for creating foreign servers, user mappings and foreign tables, and querying external PostgreSQL, MySQL, SQLite, DuckDB, BigQuery, Snowflake, Trino or S3 files alongside LakeSoul tables.
---

# LakeSoul FDW

LakeSoul exposes foreign tables through the `adbc_fdw` wrapper. The server
needs the matching ADBC driver installed; this MCP server does not install
drivers.

## Inspect

- `lakesoul_list_foreign_servers` lists registered servers without exposing
  credentials.
- `lakesoul_describe_table` shows a foreign table's columns and primary key
  when it is in the current database.
- Query foreign tables with `lakesoul_query`, including joins with LakeSoul
  tables.

## Create

All mutations require `admin` and a two-step confirmation.

1. `lakesoul_create_foreign_server` with `name`, `driver`, `uri` and optional
   `dialect` / options. The tool runs `CREATE EXTENSION IF NOT EXISTS adbc_fdw`
   and `CREATE SERVER ... FOREIGN DATA WRAPPER adbc_fdw OPTIONS (...)`.
   Supported dialect values are `postgres`, `mysql`, `sqlite`, `duckdb`,
   `bigquery`, `snowflake` and `generic`.
2. `lakesoul_create_user_mapping` with `server`, `user`, `password` and optional
   options. It creates a mapping for `CURRENT_USER`.
3. `lakesoul_create_foreign_table` with the local table name, `server`,
   remote schema/table and explicit column definitions (`name` and SQL `type`).
   `IMPORT FOREIGN SCHEMA` is not implemented by LakeSoul; always provide the
   column list.

For S3/Parquet/CSV/JSON external tables, use the server options documented by
LakeSoul instead of database credentials.

`uri`, `password` and other options may contain credentials. Pass them only to
the dedicated FDW tools; do not repeat them in conversation summaries or use
`lakesoul_execute` for credential-bearing DDL. The MCP server redacts them in
previews, errors and logs, but LakeSoul stores server options and user mappings
in its metadata PostgreSQL.

## Confirm and clean up

Each create/drop returns `confirmation_required` on the first call. Show the
preview to the user, get approval, then repeat with the same arguments plus
`confirm_token`.

- `lakesoul_drop_foreign_table` drops only the foreign table definition.
- `lakesoul_drop_foreign_server` drops a server; use `cascade=true` only after
  confirming which dependent foreign tables and mappings will be removed.
