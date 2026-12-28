---
name: lakesoul-incremental-sql
description: Run LakeSoul incremental SQL with an INSERT ... SELECT statement. Use for incrementally maintaining a derived keyed CDC table, understanding bootstrap versus incremental runs, and handling timeouts.
---

# LakeSoul incremental SQL

LakeSoul incremental SQL is a statement, not a materialized-view object. There
is no separate definition, refresh command or built-in scheduler in this MCP
server.

## Run an incremental statement

Use `lakesoul_run_incremental_sql` (requires `readwrite` or `admin`):

```sql
INSERT INTO daily_revenue
SELECT date_trunc('day', ts) AS day, region, sum(amount)
FROM orders
GROUP BY 1, 2
```

The tool executes exactly one `INSERT ... SELECT` statement. It sets
`lakesoul.ivm.enabled = on` in the same connection before running the
statement. Do not send multiple statements, DDL or plain SELECT through this
tool.

Before running:

1. Confirm the target table exists and is a keyed table carrying the CDC change
   column (`rowKinds` by default). Use `lakesoul_describe_table` to inspect its
   columns and primary key.
2. Check that the user has write access to the target table.
3. Explain that the first run bootstraps the target from the current source
   state and can be slow; later runs consume only commits since the last cursor
   and write changed rows.
4. If the query definition or target schema changes, the next run may rebuild
   from the full source in one atomic commit.

## Behavior and limits

- The cursor is maintained by LakeSoul; this MCP server cannot query cursor
  state. Report only the execution result returned by the tool.
- There is no scheduler. Do not say a task will run periodically. If the user
  needs scheduling, explain that it belongs to an external orchestrator and is
  outside this server's current scope.
- Runs are replay-safe: if a call times out or is interrupted, retrying the
  same statement is safe because LakeSoul skips windows already committed.
- Use `lakesoul_query` to verify target contents after a run.
- The tool result is synchronous and subject to the configured timeout. For a
  slow bootstrap, tell the user it may need to be retried or run with a higher
  timeout.
