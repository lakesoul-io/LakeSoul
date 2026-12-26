---
name: lakesoul-query
description: Explore the LakeSoul catalog and run safe SQL. Use for listing namespaces/tables, describing tables and snapshots, read-only queries, EXPLAIN and controlled DML/table DDL.
---

# LakeSoul query and SQL

## Explore the catalog

1. `lakesoul_whoami` to confirm workspace and role.
2. `lakesoul_list_namespaces` lists visible LakeSoul namespaces (databases).
3. `lakesoul_list_tables` lists tables/views in the current database; filter by
   `schema` or `pattern`.
4. `lakesoul_describe_table` returns columns, primary key and declared indexes.
5. `lakesoul_list_snapshots` lists tagged snapshots/versions for a table.

The database in the MCP configuration is the current LakeSoul namespace. Use
`schema` for PostgreSQL-only schemas inside that namespace; `public` is the
shared LakeSoul layer.

## Read queries

- Use `lakesoul_query` with one read-only SQL statement. It runs in a READ ONLY
  transaction and returns `columns`, `rows`, `row_count` and `truncated`.
- Keep result sets small. Ask for specific columns and add `LIMIT`; do not
  fetch full tables unless the user needs them.
- Use `params` for query values when possible.
- Use `lakesoul_explain` to inspect a plan before running an expensive query.
  Confirm whether vector search used the index path or fell back to exact scan.
- If `truncated` is true, tell the user the result was capped and offer a
  narrower query or a higher `max_rows` within server limits.

## Writes

- DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`) and table/schema DDL go through
  `lakesoul_execute` in one transaction.
- DML requires `readwrite` or `admin`; DDL requires `admin`.
- DDL returns `confirmation_required` on the first call. Show the preview and
  get explicit user approval, then repeat the same call with the same arguments
  plus `confirm_token`.
- `lakesoul_execute` rejects access-control statements, credential-bearing
  statements and feature-specific DDL (subscriptions, FDW, vector indexes).
  Use the dedicated tool for those.
- Prefer explicit columns and `WHERE` clauses for UPDATE/DELETE. Verify affected
  row counts after execution.

## Errors

If LakeSoul rejects a statement for permissions or unsupported syntax, report
the error and the current role. Do not retry through a different tool.
