---
sidebar_position: 1
sidebar_label: Overview
---

# LakeSoul MCP Server

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The LakeSoul MCP server is a standalone [FastMCP](https://gofastmcp.com/)
service in the `lakesoul-agents/` directory. That directory is the home for
LakeSoul's agent-facing capabilities: the MCP server is the current component,
and a semantic layer REST API for metrics, semantics and lineage is planned to
join it later.

The MCP server exposes LakeSoul 4.0 through the PostgreSQL wire endpoint so AI
agents can inspect the catalog, run SQL, search vectors, execute incremental
SQL, manage subscriptions and query federated tables. A set of portable Agent
Skills ships alongside the server.

## What it provides

| Capability | Tools | Notes |
| --- | --- | --- |
| Context and catalog | `lakesoul_whoami`, namespaces, tables, table description, tagged snapshots | Uses the caller's workspace and permissions |
| SQL | `lakesoul_query`, `lakesoul_explain`, `lakesoul_execute` | Read queries use a `READ ONLY` transaction; DDL needs admin and confirmation |
| Vector search | `lakesoul_vector_search`, vector index describe/create/rebuild/drop | pgvector-compatible L2, IP and cosine SQL |
| Incremental SQL | `lakesoul_run_incremental_sql` | Executes one `INSERT ... SELECT` with `lakesoul.ivm.enabled = on` |
| Subscriptions | List, describe, create, enable, disable and drop PostgreSQL/MySQL subscriptions | Status comes from `lakesoul_subscriptions()` and `lakesoul_subscription_tables()` |
| FDW | Foreign servers, user mappings and foreign tables | Uses `adbc_fdw`; drivers must be installed on the LakeSoul side |

The full list of tools and parameters is in [MCP tools](tools.md).

### Not included in the current version

- User, role, `GRANT` and `REVOKE` management.
- Built-in scheduling, stored jobs, service accounts or Airflow integration.
- Multi-cluster routing; the server connects to one configured pgwire endpoint.
- Incremental cursor queries, which LakeSoul does not expose yet.
- Full vector index build/coverage status; the server only returns index
  declarations through `pg_indexes`.
- Embedding generation or RAG orchestration.

## Architecture

```text
Agent + Skills
      │  HTTP + Authorization: Bearer <LakeSoul JWT>
      ▼
LakeSoul MCP server (FastMCP)
      │  validates JWT, gates tools by role, confirms risky actions, audits
      │  TLS + caller JWT as the pgwire credential
      ▼
LakeSoul pgwire endpoint (--jwt-auth --rbac)
      │
      ▼
Metadata PostgreSQL + object storage
```

The MCP server does not store users or passwords. Each request is executed as
the user in the JWT, so LakeSoul's workspace RBAC, table ACL and row-level
security remain the final authority.

## Prerequisites

- A LakeSoul pgwire endpoint started with `--jwt-auth --rbac` and TLS.
- LakeSoul users and workspace roles managed through the existing LakeSoul
  administration flow.
- Python 3.11 or newer and `uv` for running the server.
- Optional:
  - `LAKESOUL_ALLOW_INDEX_DDL=1` on the endpoint to allow non-dry-run SQL
    vector index drops.
  - A subscription runner when using subscriptions (see
    [Subscriptions](../postgres/subscription.md)).
  - ADBC drivers installed on the LakeSoul endpoint and workers for FDW.

## Authentication and roles

The server accepts LakeSoul HS256 JWTs in the `Authorization: Bearer` header.
The claims are:

```json
{
  "sub": "alice",
  "group": "team_a",
  "role": "readwrite",
  "exp": 1790000000
}
```

- `sub` is the LakeSoul user.
- `group` is the LakeSoul workspace/domain. It selects the workspace; there is
  no workspace parameter on the tools.
- `role` is `admin`, `readwrite` or `readonly`. A missing or unknown role is
  treated as `readonly`.
- `exp` is required.

The role controls which MCP tools are visible and callable:

| Role | Capabilities |
| --- | --- |
| `readonly` | Catalog, read-only SQL, EXPLAIN, vector search, subscription status, foreign server listing |
| `readwrite` | `readonly` plus DML through `lakesoul_execute` and incremental SQL execution |
| `admin` | All tools, including DDL, vector index management, subscription lifecycle and FDW management |

The role is a gate in the MCP server, not a replacement for LakeSoul
authorization. A `readonly` token cannot call write tools, while an `admin`
token whose LakeSoul user lacks a table privilege still receives the
corresponding LakeSoul permission error.

Mint a token with the existing LakeSoul token command:

```bash
lakesoul token --user alice --group team_a --role readwrite --ttl 1h
```

The default role is `readonly`. LakeSoul pgwire ignores the `role` claim; its
own RBAC and ACL checks still apply to every statement. See
[Authentication and permissions](../postgres/authentication.md) for the JWT
signing and pgwire details.

The JWT is used only on the server-to-pgwire hop. Do not paste a JWT into a
chat prompt or expect the MCP server to print it back.

## Configuration

| Environment variable | Default | Description |
| --- | --- | --- |
| `LAKESOUL_JWT_SECRET` | derived from `LAKESOUL_PG_USERNAME` / `LAKESOUL_PG_PASSWORD` when set | HS256 secret for verifying LakeSoul JWTs |
| `LAKESOUL_PG_HOST` | `127.0.0.1` | LakeSoul pgwire host |
| `LAKESOUL_PG_PORT` | `5432` | LakeSoul pgwire port |
| `LAKESOUL_PG_DB` | `default` | LakeSoul namespace/database used by the connection |
| `LAKESOUL_PG_SSLMODE` | `require` | libpq SSL mode |
| `LAKESOUL_PG_CONNECT_TIMEOUT` | `10` | Connection timeout in seconds |
| `LAKESOUL_PG_STATEMENT_TIMEOUT_MS` | `30000` | Default statement timeout |
| `LAKESOUL_MCP_CONFIRM_SECRET` | derived from the JWT secret | HMAC secret for confirmation tokens |
| `LAKESOUL_MCP_CONFIRM_TTL_SECONDS` | `300` | Confirmation token lifetime |
| `LAKESOUL_MCP_QUERY_DEFAULT_LIMIT` | `200` | Default row cap for queries |
| `LAKESOUL_MCP_QUERY_MAX_LIMIT` | `2000` | Maximum row cap for queries |
| `LAKESOUL_MCP_VECTOR_MAX_TOP_K` | `1000` | Maximum vector search `top_k` |
| `LAKESOUL_MCP_HOST` | `127.0.0.1` | MCP HTTP listen address |
| `LAKESOUL_MCP_PORT` | `8000` | MCP HTTP listen port |
| `LAKESOUL_MCP_PATH` | `/mcp` | MCP HTTP path |
| `LAKESOUL_MCP_SKILLS_DIR` | package/repo `skills` directory | Skills directory served over MCP |
| `LAKESOUL_MCP_SKILLS_RELOAD` | `false` | Rescan skills on each request (development) |

LakeSoul derives its JWT signing secret from the metadata credentials:

```text
md5("!@" + LAKESOUL_PG_USERNAME + "#" + LAKESOUL_PG_PASSWORD + "&*")
```

If `LAKESOUL_JWT_SECRET` is omitted, the MCP server computes the same value from
`LAKESOUL_PG_USERNAME` and `LAKESOUL_PG_PASSWORD`. The MCP server should be
deployed as a trusted service because verifying HS256 tokens requires the
shared signing secret, as with the other LakeSoul services.

## Install and run

```bash
cd lakesoul-agents
uv sync --extra dev

export LAKESOUL_JWT_SECRET='<the LakeSoul signing secret>'
export LAKESOUL_PG_HOST=127.0.0.1
export LAKESOUL_PG_PORT=5432
export LAKESOUL_PG_DB=default

uv run lakesoul-mcp
```

The server listens on `http://127.0.0.1:8000/mcp` by default. Override the
address with `--host`, `--port` or `--path`, or with the corresponding
environment variables.

## Connect an MCP client

Configure the client with the MCP server URL and a LakeSoul JWT bearer token.
The exact configuration format differs by client; the essential fields are:

```json
{
  "type": "http",
  "url": "http://127.0.0.1:8000/mcp",
  "headers": {
    "Authorization": "Bearer ${LAKESOUL_JWT}"
  }
}
```

The client must support an HTTP MCP transport with a custom `Authorization`
header. Do not put a long-lived admin token into shared configuration; mint a
short-lived token for the role the agent needs.

A quick interaction sequence after connecting:

1. Call `lakesoul_whoami` to check the user, workspace, role and token expiry.
2. Use `lakesoul_list_tables` and `lakesoul_describe_table` to orient in the
   catalog.
3. Run a read query with `lakesoul_query`, or choose a domain tool from
   [MCP tools](tools.md).

## Two-step confirmation

DDL, destructive and administrative tools return this response on the first
call:

```json
{
  "status": "confirmation_required",
  "tool": "lakesoul_drop_subscription",
  "preview": {"sql": "DROP SUBSCRIPTION \"users_from_app\"", "warning": "..."},
  "confirmation_token": "...",
  "expires_at": 1790000300
}
```

Review the preview with the user. After explicit approval, call the same tool
again with the same arguments and the `confirm_token` parameter set to the
returned token. Confirmation tokens are bound to the user, workspace, tool and
argument digest, expire after the configured TTL and are single-use. This
mechanism works in any MCP client and does not depend on client-side
elicitation support.

## Credential handling

Subscriptions and FDW need source credentials:

- `lakesoul_create_subscription` takes a connection string.
- `lakesoul_create_foreign_server` takes a `uri` and optional options.
- `lakesoul_create_user_mapping` takes a user and password.

These values are passed only to the server for the current call. They are not
stored by the MCP server, and previews, errors and audit records are redacted.
The caller chooses whether to provide credentials in conversation or read them
from a local configuration file; in either case, avoid repeating them in
summaries.

LakeSoul itself persists subscription definitions and FDW user mappings in its
metadata PostgreSQL. Protect that database with appropriate access controls.

## Audit logging

Every tool call emits one structured record on the `lakesoul_mcp.audit` logger:

```json
{
  "event": "lakesoul_mcp_tool_call",
  "tool": "lakesoul_query",
  "sub": "alice",
  "group": "team_a",
  "role": "readonly",
  "status": "ok",
  "duration_ms": 12.4
}
```

Tool arguments, results, JWTs and credentials are not logged.

## Skills

Portable Agent Skills are in `lakesoul-agents/skills/` and are also served
directly over MCP:

| Skill | Use |
| --- | --- |
| `lakesoul` | Router: check identity and choose the right workflow |
| `lakesoul-query` | Catalog exploration, read-only SQL, EXPLAIN, DML and table DDL |
| `lakesoul-vector` | Vector search, tuning, index create/rebuild/drop |
| `lakesoul-incremental-sql` | Incremental `INSERT ... SELECT` execution and limits |
| `lakesoul-subscription` | Subscription creation, status/lag interpretation and lifecycle |
| `lakesoul-fdw` | ADBC foreign servers, mappings and foreign tables |

### Skills over MCP

The server publishes the same skills through the MCP Skills extension
(FastMCP 4.2+). Clients that support skills-over-MCP, including current Claude
Code, Codex and OpenCode clients when their MCP integration exposes the
extension, discover skills with `skills/list` and read files from resource URIs
such as `skill://lakesoul/SKILL.md`. Supporting files are only fetched when the
agent reads them, and clients verify them against the manifest.

No local skill installation is needed for those clients; configure the MCP
server URL and JWT as described above. Each skill is a directory with a generic
`SKILL.md` in `lakesoul-agents/skills/`, which remains available for clients
that do not yet support skills-over-MCP: copy or install those directories
using the client's local skill discovery mechanism. The MCP URL and JWT belong
in the client's MCP server configuration, not in the skills.

The server resolves the skills directory from the package or repository by
default. `LAKESOUL_MCP_SKILLS_DIR` can point it elsewhere and
`LAKESOUL_MCP_SKILLS_RELOAD=true` rescans on each request during development.
Built wheels include the default skills.

To verify that a server publishes skills:

```bash
fastmcp list http://127.0.0.1:8000/mcp --skills --auth "$LAKESOUL_JWT"
```

## Further reading

- [MCP tools](tools.md)
- [PostgreSQL front end](../postgres/overview.md)
- [Subscriptions](../postgres/subscription.md)
- [Vector search](../vector-search/quickstart.md)
- [Incremental SQL](../incremental-sql/overview.md)
- [Foreign tables](../postgres/federation.md)
