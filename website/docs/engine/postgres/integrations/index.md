---
sidebar_position: 1
---

# Data integration tools

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This section records data-integration tools that have been run against the
`lakesoul pg_endpoint` PostgreSQL wire front end, not just against a language
driver. Each page lists the exact configuration, the write statements the tool
generates, the certification level, and the version that was tested.

## Certification levels

| Level | Meaning |
| --- | --- |
| **Certified** | The real tool or connector runs in CI with its default write path and the page's configuration. |
| **Limited** | The real tool runs, but only with a documented mode or setting; at least one common mode remains blocked. |
| **Planned** | The tool is a target for the next batch; no compatibility claim yet. |
| **Blocked** | The tool's normal write path needs a server capability that does not exist yet; the page records the exact blocker instead of a workaround claim. |

## Tools

| Tool | Write path | Status |
| --- | --- | --- |
| [vector.dev](vector.md) | `INSERT ... SELECT * FROM jsonb_populate_recordset(NULL::t, $1)` | Certified: real binary, append |
| [dlt](dlt.md) | `INSERT` and CSV `COPY`; append and replace, including custom dataset schemas | Limited: requires one-statement DDL setting; merge is blocked |
| [Apache SeaTunnel](seatunnel.md) | JDBC batch insert, `INSERT ... ON CONFLICT` upsert | Certified: real local engine, append/upsert |
| [Flink JDBC](flink-jdbc.md) | JDBC insert and `INSERT ... ON CONFLICT` upsert/delete | Certified: real connector, append/upsert/delete |
| [ADBC](adbc.md) | binary `COPY (query) TO STDOUT` and `adbc_ingest` binary `COPY FROM STDIN` | Certified: read/write flat scalar and arrays; catalog metadata |

The language-driver baseline is separate: see
[`client-compat`](https://github.com/lakesoul-io/LakeSoul/tree/main/rust/postgres-lakesoul/client-compat)
for psycopg2, psycopg3, SQLAlchemy, pgjdbc and pgvector.

## Not yet certified

| Tool | Status | Why |
| --- | --- | --- |
| Kafka Connect JDBC sink | Planned | JDBC batch/upsert/delete path; needs a Kafka Connect harness |
| Debezium JDBC sink | Planned | Same Kafka Connect runtime; generated `ON CONFLICT` upsert |
| DataX | Planned | JDBC batch insert; launcher needs a Java entry point |
| Embulk | Limited target | `insert_direct` uses COPY; merge modes need intermediate tables and CTEs |
| Airbyte destination-postgres | Planned | 3.x Direct Load needs a connector-level SQL check |
| Apache NiFi | Planned | `PutDatabaseRecord` over JDBC; Docker test is heavy |
| Meltano target-postgres | Blocked | Data-modifying CTEs and `xmax` |
| dbt-postgres | Blocked | Generic table rebuilds use `CREATE TABLE AS` plus `ALTER TABLE ... RENAME`; use the [dbt-lakesoul adapter](../dbt.md) instead |

## Running the baselines

The metadata PostgreSQL must use the repository schema. Build the server and
run the selected tools:

```sh
cargo build --profile test-fast -p lakesoul --bin lakesoul
TOOLS=vector,dlt,seatunnel,flink-jdbc,adbc \
  ./rust/postgres-lakesoul/client-compat/integrations/run.sh
```

The runner starts its own server with `--require-tls`, a temporary warehouse and
a free loopback port. Every tool connects with `sslmode=require`. Versions are
pinned in
[`integrations/versions.env`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/versions.env).

## What is deliberately not claimed

`MERGE INTO`, data-modifying CTEs, `DELETE ... USING`, and `UPDATE ... FROM`
shapes other than the single-source equality merge are refused by the front
end. `CREATE TABLE AS`, temporary tables and views are supported, but a tool
that rebuilds tables through them still needs a path the adapter generates
deliberately; tools whose normal load path depends on a refused statement are
marked Blocked instead of being silently certified through a different code
path. The [dbt-lakesoul adapter](../dbt.md) is the supported dbt entry point.
