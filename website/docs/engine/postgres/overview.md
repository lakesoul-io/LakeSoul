---
sidebar_position: 1
sidebar_label: Overview
---

# PostgreSQL front end

<!--
SPDX-FileCopyrightText: 2023 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul pg_endpoint` is the LakeSoul engine implementing the PostgreSQL wire
protocol. Point `psql`, JDBC, `pgx` or a BI tool at it and the statements execute
in the lakehouse engine over object storage.

This is not a PostgreSQL extension. There is no Postgres process executing the
query, and no data is copied into Postgres heap tables. The metadata database is
separate infrastructure.

## The `lakesoul` executable

`lakesoul` is the single LakeSoul executable. It contains the PostgreSQL wire
endpoint, the distributed worker and the logical-replication subscriber, so a
deployment image ships one binary instead of one binary per role. The roles
share the object-store and metadata configuration but start independently.

| Subcommand | Role | Replaces |
| --- | --- | --- |
| `lakesoul pg_endpoint` | PostgreSQL wire endpoint and query coordinator | `postgres-lakesoul` |
| `lakesoul worker` | Distributed worker executing scan, shuffle and merge stages | `lakesoul-worker` |
| `lakesoul subscribe` | One logical-replication subscriber process | `postgres-lakesoul --subscribe` |

Build it from the repository root:

```bash
# Development build: rust/target/debug/lakesoul
cargo build -p lakesoul --bin lakesoul

# Shipped profile: rust/target/binary/lakesoul
cargo build --profile binary -p lakesoul --bin lakesoul
```

The `binary` profile inherits `release` and sets `panic = "abort"`; it keeps
symbols so panic backtraces still show function names. `nix build .#image`
builds the same profile and places the executable at `/app/lakesoul` in the
container image.

Each role takes its own flags; run the subcommand with `--help` for the full
list:

```bash
lakesoul pg_endpoint --help
lakesoul worker --help
lakesoul subscribe --help
```

The endpoint also keeps the supervisor-only modes as flags:
`lakesoul pg_endpoint --subscription-runner` runs only the subscription
reconciler, and `lakesoul pg_endpoint --index-maintenance-runner` runs only the
deferred-index builder. In `local` mode the endpoint starts those children
itself. `lakesoul subscribe` is normally started by the subscription supervisor;
run it by hand only for debugging or with a custom supervisor.

For compatibility, the image keeps `/app/postgres-lakesoul` and
`/app/lakesoul-worker` as symlinks to `/app/lakesoul`, and the binary dispatches
on the executable name. New manifests and commands should use the subcommands
above.

## Start it

```bash
cargo run -p lakesoul -- pg_endpoint --port 5433 \
  --warehouse-prefix file:///tmp/lakesoul/warehouse
```

See [Quick start: the PostgreSQL endpoint](../../get-started/quickstart-postgres.md)
for the metadata database and the first table.

## What works

| Area | Support |
| --- | --- |
| **Connectivity** | PostgreSQL wire protocol, simple and extended query protocol, `pg_catalog`, `psql \d` |
| **DDL** | `CREATE TABLE`, `DROP TABLE`, `CREATE INDEX` for vector/text indexes, `REINDEX TABLE`, primary keys, `PARTITIONED BY`, `WITH (...)` options |
| **Writes** | `INSERT ... VALUES` (including `RETURNING`), `INSERT ... SELECT`, `COPY ... FROM STDIN`, `UPDATE` on primary-key tables (CDC writes a tombstone plus a new row), `DELETE` (CDC tombstones, partition clears and rewrites), `TRUNCATE` (including `PARTITION (...)`), `ON CONFLICT DO NOTHING`, general `ON CONFLICT ... DO UPDATE` (partial columns, expressions and conflict `WHERE`) |
| **Queries** | The DataFusion SQL surface, including joins, aggregates, windows, CTEs and set operations |
| **Search** | pgvector-compatible vector operators, `text_score` for BM25 |
| **Incremental SQL** | `INSERT ... SELECT` maintains its target when the session enables it |
| **Subscriptions** | `CREATE/DROP/ALTER SUBSCRIPTION` replicates PostgreSQL logical replication or MySQL binlog changes into LakeSoul CDC tables, with managed snapshots, schema evolution and multi-table subscriptions |
| **Detached queries** | `lakesoul_submit` runs a long `SELECT` or `INSERT ... SELECT` outside the submitting connection; poll, fetch and cancel it by query id |
| **Transactions** | Autocommit and explicit blocks; `READ COMMITTED`; deferred publication for writes; failed-transaction recovery |
| **Isolation** | One database maps to one LakeSoul namespace; user tables live in `public` |

## What does not

`COPY ... TO` a file, `COPY ... FROM` a file, `CREATE TABLE AS`,
`CREATE TEMP TABLE`, `DELETE ... USING`, non-`READ COMMITTED` isolation, and
writes inside a multi-statement simple-query batch are refused with SQLSTATE
`0A000`. Writes inside an explicit block use deferred publication; a non-CDC
`DELETE` rewrite and `TRUNCATE` are refused there in Phase 1. See the
[compatibility matrix](compatibility.md) for the full list.

## Next

- [DDL](ddl.md)
- [Insert and upsert](insert-and-upsert.md)
- [DELETE and TRUNCATE](delete-and-truncate.md)
- [COPY](copy.md)
- [Transactions and catalog](transactions-and-catalog.md)
- [PostgreSQL subscriptions](subscription.md)
- [Detached queries](detached-queries.md)
- [Compatibility](compatibility.md)
- [Operations](operations.md)
