# LakeSoul Agents

Agent-facing services for LakeSoul 4.0. This directory is the home for
LakeSoul's agent-facing capabilities; its first component is the MCP server
below. A semantic layer REST API (metrics, semantics, lineage) is planned to
join it here later.

## LakeSoul 4.0 MCP Server

A FastMCP service exposing LakeSoul 4.0 through the PostgreSQL wire endpoint, with
LakeSoul JWT authentication, role-gated tools and portable Agent Skills.

### Scope (v1)

Included:

- Catalog and metadata inspection
- Read-only SQL and EXPLAIN
- Guarded DML / table and schema DDL
- Vector search and vector index create/rebuild/drop
- Incremental SQL execution (`INSERT ... SELECT` with `lakesoul.ivm.enabled = on`)
- Subscription create/status/enable/disable/drop
- FDW server/user mapping/foreign table management
- Skills for Codex, OpenCode and Claude Code compatible Agent Skills clients

Not included in v1:

- User, role and GRANT/REVOKE management
- Built-in scheduler, scheduled task storage, service accounts and Airflow integration
- Multi-cluster routing (one pgwire endpoint is configured)
- Incremental cursor queries (not exposed by LakeSoul yet)
- Full vector index build/coverage status (only `pg_indexes` declarations are returned)
- Embedding generation or RAG orchestration

### Configuration

Environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `LAKESOUL_JWT_SECRET` | derived from `LAKESOUL_PG_USERNAME` / `LAKESOUL_PG_PASSWORD` if set | HS256 secret used to verify LakeSoul JWTs |
| `LAKESOUL_PG_HOST` | `127.0.0.1` | LakeSoul pgwire host |
| `LAKESOUL_PG_PORT` | `5432` | LakeSoul pgwire port |
| `LAKESOUL_PG_DB` | `default` | LakeSoul namespace/database to connect to |
| `LAKESOUL_PG_SSLMODE` | `require` | libpq SSL mode for the pgwire connection |
| `LAKESOUL_PG_CONNECT_TIMEOUT` | `10` | Connection timeout in seconds |
| `LAKESOUL_PG_STATEMENT_TIMEOUT_MS` | `30000` | Default statement timeout |
| `LAKESOUL_MCP_CONFIRM_SECRET` | derived from JWT secret | HMAC secret for two-step confirmation tokens |
| `LAKESOUL_MCP_CONFIRM_TTL_SECONDS` | `300` | Confirmation token lifetime |
| `LAKESOUL_MCP_QUERY_DEFAULT_LIMIT` | `200` | Default row cap for read queries |
| `LAKESOUL_MCP_QUERY_MAX_LIMIT` | `2000` | Maximum row cap for read queries |
| `LAKESOUL_MCP_VECTOR_MAX_TOP_K` | `1000` | Maximum vector search top_k |
| `LAKESOUL_MCP_HOST` | `127.0.0.1` | MCP HTTP listen host |
| `LAKESOUL_MCP_PORT` | `8000` | MCP HTTP listen port |
| `LAKESOUL_MCP_PATH` | `/mcp` | MCP HTTP path |
| `LAKESOUL_MCP_SKILLS_DIR` | package/repo `skills` directory | Skills directory served over MCP |
| `LAKESOUL_MCP_SKILLS_RELOAD` | `false` | Rescan the skills directory on each request (development) |

LakeSoul's JWT signing secret is derived from metadata credentials as:

```text
md5("!@" + LAKESOUL_PG_USERNAME + "#" + LAKESOUL_PG_PASSWORD + "&*")
```

The JWT is passed by the MCP client in `Authorization: Bearer <jwt>`. MCP
validates it and uses the same token to authenticate to pgwire; the token is
never put in tool arguments, logs or tool results.

### JWT claims

```json
{
  "sub": "alice",
  "group": "team_a",
  "role": "readwrite",
  "exp": 1790000000
}
```

- `sub` is the LakeSoul user.
- `group` is the LakeSoul workspace/domain.
- `role` is `admin`, `readwrite` or `readonly`. A missing or unknown role is
  treated as `readonly` (fail safe). The role gates MCP tools; LakeSoul RBAC,
  table ACL and RLS remain authoritative.
- `exp` is required.

Mint a token with the existing LakeSoul token command and select the MCP role
with `--role`:

```bash
lakesoul token --user alice --group team_a --role readwrite --ttl 1h
```

The default role is `readonly`. LakeSoul pgwire ignores the extra `role` claim;
its own RBAC/ACL checks still apply to every statement.

### Run

```bash
cd lakesoul-agents
uv sync --extra dev
export LAKESOUL_JWT_SECRET='<the LakeSoul signing secret>'
export LAKESOUL_PG_HOST=127.0.0.1
export LAKESOUL_PG_PORT=5432
export LAKESOUL_PG_DB=default
uv run lakesoul-mcp
```

The server speaks Streamable HTTP at `http://<host>:<port>/mcp` by default.

The target pgwire endpoint should be started with `--jwt-auth --rbac` and TLS.
For `lakesoul_drop_vector_index` with `dry_run=false`, the endpoint must also
allow SQL index DDL (`LAKESOUL_ALLOW_INDEX_DDL=1`); otherwise use `dry_run=true`
to inspect the plan.

### Two-step confirmation

Destructive, DDL and administrative tools require confirmation. The first call
returns `status: "confirmation_required"` with a preview and a short-lived
confirmation token bound to the caller, tool and arguments. Review the preview
with the user, then call the same tool with the same arguments plus
`confirmation_token`.

This works in any MCP client and does not depend on client-side elicitation.

### Audit logging

Each tool call emits one structured JSON log record on the
`lakesoul_mcp.audit` logger with `tool`, `sub`, `group`, `role`, `status` and
`duration_ms`. Tool arguments, results, tokens and credentials are not logged.

### Credential handling

`lakesoul_create_subscription` accepts a connection string, and
`lakesoul_create_foreign_server` / `lakesoul_create_user_mapping` accept source
credentials. These values are used only to build the SQL for that call; they are
not written to MCP storage, logs or audit summaries, and errors/results are
redacted. LakeSoul itself persists subscription definitions and FDW user
mappings in its metadata PostgreSQL; protect that database accordingly.

### Skills

The portable skills live in `lakesoul-agents/skills/`:

- `lakesoul`
- `lakesoul-query`
- `lakesoul-vector`
- `lakesoul-incremental-sql`
- `lakesoul-subscription`
- `lakesoul-fdw`

Each is a directory with a `SKILL.md` using generic YAML frontmatter and
Markdown. They are served in two ways:

1. **Skills over MCP** (preferred): the server publishes the same skills through
   the MCP Skills extension (FastMCP 4.2+). Clients that support the extension,
   including current Claude Code, Codex and OpenCode clients, can discover them
   with `skills/list`, read them from URIs such as
   `skill://lakesoul/SKILL.md`, and fetch any supporting files without local
   installation.
2. **Local skill directories**: clients without skills-over-MCP support can
   copy or install the directories from `lakesoul-agents/skills/` into their
   skills location. The MCP URL and JWT are supplied by each client's MCP
   server configuration, not by the skills.

`LAKESOUL_MCP_SKILLS_DIR` can override the skills root; built wheels include the
default skills. For a quick server-side check:

```bash
fastmcp list http://127.0.0.1:8000/mcp --skills --auth "$LAKESOUL_JWT"
```

### Tests

```bash
cd lakesoul-agents
uv run pytest
uv run ruff check src tests
```
