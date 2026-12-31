---
name: lakesoul
description: Use LakeSoul 4.0 through the lakesoul_* MCP tools. Start here to choose the right LakeSoul workflow for catalog queries, SQL, vector search, incremental SQL, subscriptions or FDW.
---

# LakeSoul

Use the LakeSoul MCP server for all LakeSoul work. The caller's LakeSoul JWT
selects the workspace (`group`), the user (`sub`) and the MCP role (`admin`,
`readwrite` or `readonly`). LakeSoul RBAC, table ACL and RLS remain the final
authority.

## Start every session

1. Call `lakesoul_whoami` to confirm the user, workspace, role and token expiry.
2. Use the role to choose available tools:
   - `readonly`: catalog, read-only SQL, EXPLAIN, vector search, subscription
     status and foreign server listing.
   - `readwrite`: read-only tools plus DML and `lakesoul_run_incremental_sql`.
   - `admin`: all tools, including DDL, vector index management, subscription
     management and FDW management.
3. Never try to bypass a permission error by calling another tool. Report it to
   the user.

## Choose a workflow

- Catalog, SQL, EXPLAIN, result shaping: read `lakesoul-query`.
- Vector search or vector indexes: read `lakesoul-vector`.
- `INSERT ... SELECT` incremental maintenance: read `lakesoul-incremental-sql`.
- PostgreSQL/MySQL subscriptions: read `lakesoul-subscription`.
- ADBC foreign servers and foreign tables: read `lakesoul-fdw`.

## Global safety rules

- Never print, repeat or store the JWT or any password/connection string the
  user supplies. Do not ask the user to paste a JWT into the chat.
- Tools marked as requiring confirmation return
  `status: "confirmation_required"` with a preview and a short-lived
  `confirmation_token`. Show the preview and wait for explicit user approval
  before calling the same tool again with the same arguments plus the token.
- Use `lakesoul_query` for reads. Do not use `lakesoul_execute` for SELECT.
- Access-control statements (`GRANT`, `REVOKE`, user/role management) and
  credential-bearing DDL are not available through this MCP server. Do not
  attempt to run them through `lakesoul_execute`.
- There is no scheduler in this server. Do not claim a task will run later.
- Incremental cursors are not queryable. Do not invent cursor positions.
