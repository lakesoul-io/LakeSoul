# Data-integration compatibility baselines

This directory certifies that real data-integration tools can write through the
`postgres-lakesoul` PostgreSQL wire front end. It complements the language-client
baseline in the parent directory: the parent proves driver and SQL-surface
behaviour, while these tests run the tool itself (or its real connector code)
against a disposable server.

## Tools

| Tool | Write path | Status |
| --- | --- | --- |
| `vector` | `INSERT ... SELECT * FROM jsonb_populate_recordset(NULL::t, $1)`, optional `DO NOTHING` | real binary, append |
| `dlt` | `INSERT` and `COPY` load jobs; `write_disposition="append"` / `"replace"` | real pipeline; merge is not claimed |

`dlt` merge/upsert is deliberately outside this baseline. dlt generates
`MERGE INTO` and stages rows in temporary/staging tables; the wire front end
does not implement `MERGE`, `CREATE TEMPORARY TABLE ... AS`, or the staging
schema/table setup yet. The page documents that boundary rather than hiding it.

## Run

The metadata PostgreSQL must be initialised with the repository schema. Build
the server first:

```sh
cargo build --profile test-fast -p postgres-lakesoul
./rust/postgres-lakesoul/client-compat/integrations/run.sh
```

Use `TOOLS=vector,dlt` to select suites. The runner starts its own server with
TLS required, a temporary warehouse, and a free loopback port; it exports the
usual `PGHOST`/`PGPORT`/`PGDATABASE`/`PGUSER`/`PGPASSWORD` variables and
`PGSSLMODE=require`.

Set `POSTGRES_LAKESOUL_BIN` when the binary lives elsewhere. Downloadable tool
archives are cached in `$CLIENT_COMPAT_CACHE` (default
`$HOME/.cache/lakesoul-client-compat`); Python dependencies for `dlt` are
resolved by `uv` if it is on `PATH`.

Versions are pinned in [`versions.env`](versions.env). Change a version only
together with its documentation page and the recorded baseline.

## Assertions

Each tool owns a table and checks the exact rows after the tool exits. The
vector suite covers a batch larger than `max_events` and the
`on_conflict = "do_nothing"` path. The dlt suite covers append through the
`insert_values` and `csv` loaders plus `write_disposition="replace"`; it queries
the table with psycopg2 after every run.

A tool that starts failing must update its page's status and the table above
instead of silently widening the compatibility claim.
