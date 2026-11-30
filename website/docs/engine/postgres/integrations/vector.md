---
sidebar_position: 2
---

# vector.dev

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

[vector.dev](https://vector.dev/) is a log and metrics pipeline. Its `postgres`
sink writes each batch with:

```sql
INSERT INTO <table>
SELECT * FROM jsonb_populate_recordset(NULL::<table>, $1)
```

The front end rewrites that shape into a `VALUES` source with the same JSON
semantics. This page covers the real binary with the sink's default append
behaviour.

## Configuration

```toml
[sources.in]
type = "stdin"
decoding.codec = "json"
framing.method = "newline_delimited"

[sinks.pg]
type = "postgres"
inputs = ["in"]
endpoint = "postgresql://USER:PASSWORD@HOST:5432/default?sslmode=require"
table = "vector_events"
pool_size = 1

[sinks.pg.batch]
max_events = 2
timeout_secs = 1
```

The target table must exist. JSON object keys map to column names; a missing
key writes `NULL` for that row. A single event that violates a constraint fails
the whole batch, which is what vector's own documentation says.

```sql
CREATE TABLE vector_events (
    id BIGINT PRIMARY KEY,
    name TEXT,
    value DOUBLE PRECISION
);
```

## Write behaviour

| Behaviour | Support |
| --- | --- |
| Append batches | Yes |
| `jsonb_populate_recordset` shape | Yes; rewritten by the wire front end |
| `ON CONFLICT DO NOTHING` | Vector 0.62 has no sink option for it; the SQL shape is covered by the psycopg baseline |
| Upsert | No; use a tool with an upsert sink or pre-deduplicate |

TLS is required by the standard test runner. Use `sslmode=require` in the
endpoint; the self-signed test certificate is accepted by `require` without
chain validation.

## Verified baseline

- vector **0.62.0** (`x86_64-unknown-linux-gnu`), real binary.
- Three JSON events with `max_events = 2`, proving the sink's batch boundary;
  rows and values are compared after the process is stopped.
- Test:
  [`client-compat/integrations/vector/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/vector/test.sh)
- CI job: `client-compat` / `integration-compat`.

## Common issues

| Symptom | Cause |
| --- | --- |
| `relation "..." does not exist` | Vector does not create the table; create it first. |
| `23505` on one event | The sink has no upsert; use unique keys or `DO NOTHING` at the SQL layer. |
| Whole batch fails | A single malformed or duplicate event fails `jsonb_populate_recordset`; lower `max_events` while diagnosing. |
