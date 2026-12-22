# Data-integration compatibility baselines

This directory certifies that real data-integration tools can write through the
`postgres-lakesoul` PostgreSQL wire front end. It complements the language-client
baseline in the parent directory: the parent proves driver and SQL-surface
behaviour, while these tests run the tool itself (or its real connector code)
against a disposable server.

## Tools

| Tool | Write path | Status |
| --- | --- | --- |
| `vector` | `INSERT ... SELECT * FROM jsonb_populate_recordset(NULL::t, $1)` | real binary, append |
| `dlt` | `INSERT` and `COPY` load jobs; `write_disposition="append"` / `"replace"`; custom dataset schemas | real pipeline; merge is not claimed |
| `seatunnel` | generated `INSERT` and `INSERT ... ON CONFLICT ... DO UPDATE` | real local Zeta engine, append/upsert |
| `flink-jdbc` | Flink JDBC `INSERT`, `ON CONFLICT` upsert and `DELETE` | real connector, append/upsert/delete |
| `adbc` | ADBC binary `COPY (query) TO STDOUT` and `adbc_ingest` `COPY FROM STDIN` | real Python driver; flat scalar and array read/write, catalog metadata |

`dlt` merge/upsert is deliberately outside this baseline because the wire front
end does not implement `MERGE` yet. Custom dataset schemas and temporary/staging
tables are supported; the page documents the remaining boundary rather than
hiding it.

## Run

The metadata PostgreSQL must be initialised with the repository schema. Build
the server first:

```sh
cargo build --profile test-fast -p lakesoul --bin lakesoul
./rust/postgres-lakesoul/client-compat/integrations/run.sh
```

Use `TOOLS=vector,dlt,seatunnel,flink-jdbc,adbc` to select suites (the default
is `vector,dlt`). The runner starts its own server with TLS required, a temporary
warehouse, and a free loopback port; it exports the usual
`PGHOST`/`PGPORT`/`PGDATABASE`/`PGUSER`/`PGPASSWORD` variables and
`PGSSLMODE=require`. SeaTunnel's distribution is about 430 MB and is cached;
Flink resolves its connector dependencies through Maven.

Set `POSTGRES_LAKESOUL_BIN` when the binary lives elsewhere. Downloadable tool
archives are cached in `$CLIENT_COMPAT_CACHE` (default
`$HOME/.cache/lakesoul-client-compat`); Python dependencies for `dlt` are
resolved by `uv` if it is on `PATH`. Direct downloads retry transient HTTP
429/5xx responses, fall back across mirrors (Apache for the SeaTunnel archive,
Google's Maven Central mirror and then Maven Central for its jars), and move a
file into the cache only after a complete transfer.

Versions are pinned in [`versions.env`](versions.env). Change a version only
together with its documentation page and the recorded baseline.

## Assertions

Each tool owns a table and checks the exact rows after the tool exits. The
vector suite covers a batch larger than `max_events`. The dlt suite covers
append through the `insert_values` and `csv` loaders plus
`write_disposition="replace"`; it queries the table with psycopg2 after every
run. SeaTunnel runs an append job and an upsert job (including an update and a
new key). Flink runs a changelog with insert, update and delete plus a separate
append-only insert, then reads both tables back with JDBC.

A tool that starts failing must update its page's status and the table above
instead of silently widening the compatibility claim.
