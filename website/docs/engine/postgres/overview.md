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
endpoint, the distributed worker, the logical-replication subscriber and the
background runners, so a deployment image ships one binary instead of one
binary per role. The roles share the object-store and metadata configuration
but start independently.

| Subcommand | Role |
| --- | --- |
| `lakesoul pg_endpoint` | PostgreSQL wire endpoint and query coordinator |
| `lakesoul worker` | Distributed worker executing scan, shuffle and merge stages |
| `lakesoul subscribe` | One logical-replication subscriber process |
| `lakesoul index_runner` | Builds pending indexes for `index_maintenance = deferred` tables |
| `lakesoul vector_maintenance` | Maintains vector indexes with catch-up, compaction, retraining and GC |
| `lakesoul subscription_runner` | Supervises subscriber processes for the external subscription executor |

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
lakesoul index_runner --help
lakesoul vector_maintenance --help
lakesoul subscription_runner --help
```

The `index_runner` and `subscription_runner` subcommands reuse the endpoint
parser. Their `--help` lists shared metadata, object-store and memory flags
alongside runner-specific options. `vector_maintenance` has its own maintenance
parser and reads metadata credentials from `LAKESOUL_PG_*`.

### Role commands

- `lakesoul pg_endpoint` starts the PostgreSQL wire server and query
  coordinator. It accepts the flags in [Operations](operations.md); see
  [Start it](#start-it) for a local example.
- `lakesoul worker` joins the distributed execution cluster and runs scan,
  shuffle and merge stages. It needs the same metadata and warehouse settings
  as the endpoint; see
  [Compaction and cleanup](compaction-and-cleanup.md#compaction) for an example.
- `lakesoul subscribe --subscription-id <id>` runs one subscriber stored in
  metadata. The subscription supervisor starts it automatically; run it by hand
  only for debugging or with a custom supervisor.
- `lakesoul index_runner` builds pending indexes for tables with
  `index_maintenance = deferred`. In `local` mode the endpoint starts and
  supervises that subcommand itself; `external` leaves it to a separate
  Deployment. Run one or more instances: a lease in `maintenance.lease` keeps
  the work single-owner.
- `lakesoul vector_maintenance --profile maintenance` runs background vector
  index maintenance. It supports resident operation, one-shot catch-up with
  `--once`, read-only `--stats` and explicit paginated GC. Deployment and flag
  examples are in [Upsert and compaction](../vector-search/upsert-compaction.md).
- `lakesoul subscription_runner` runs the subscription supervisor for
  `--subscription-executor external`. It owns `lakesoul subscribe` children and
  their leases; run one replica.

The endpoint still accepts `--index-maintenance-runner` and
`--subscription-runner` as the underlying flags for the two runner modes.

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
| **DDL** | `CREATE DATABASE [IF NOT EXISTS]`, `CREATE SCHEMA [IF NOT EXISTS] [AUTHORIZATION]`, `DROP SCHEMA [CASCADE]`, `ALTER SCHEMA ... RENAME/OWNER TO`, `COMMENT ON SCHEMA`, `CREATE TABLE`/`CREATE TABLE AS`/`CREATE VIEW`, `DROP TABLE`/`DROP VIEW`, `CREATE INDEX` for vector/text indexes, `REINDEX TABLE`, primary keys, `PARTITIONED BY`, `WITH (...)` options |
| **Writes** | `INSERT ... VALUES` (including `RETURNING`), `INSERT ... SELECT`, `COPY ... FROM STDIN`, `UPDATE` on primary-key tables (CDC writes a tombstone plus a new row), `DELETE` (CDC tombstones, partition clears and rewrites), `TRUNCATE` (including `PARTITION (...)`), `ON CONFLICT DO NOTHING`, general `ON CONFLICT ... DO UPDATE` (partial columns, expressions and conflict `WHERE`) |
| **Queries** | The DataFusion SQL surface, including joins, aggregates, windows, CTEs and set operations |
| **Search** | pgvector-compatible vector operators, `text_score` for BM25 |
| **Incremental SQL** | `INSERT ... SELECT` maintains its target when the session enables it |
| **Subscriptions** | `CREATE/DROP/ALTER SUBSCRIPTION` replicates PostgreSQL logical replication or MySQL binlog changes into LakeSoul CDC tables, with managed snapshots, schema evolution and multi-table subscriptions |
| **Detached queries** | `lakesoul_submit` runs a long `SELECT` or `INSERT ... SELECT` outside the submitting connection; poll, fetch and cancel it by query id |
| **Transactions** | Autocommit and explicit blocks; `READ COMMITTED`; deferred publication for writes; failed-transaction recovery |
| **Catalog** | One database maps to one LakeSoul namespace; `public` is the shared read/write layer; custom schemas are PostgreSQL-only; unqualified relation names follow `search_path`; see [Catalog and schemas](catalog.md) |

## What does not

`COPY ... TO` a file, `COPY ... FROM` a file, `DROP DATABASE`,
`DELETE ... USING`, non-`READ COMMITTED` isolation,
and writes inside a multi-statement simple-query batch are refused with SQLSTATE
`0A000`. Writes inside an explicit block use deferred publication; a non-CDC
`DELETE` rewrite and `TRUNCATE` are refused there in Phase 1. See the
[compatibility matrix](compatibility.md) for the full list.

## Next

- [Catalog and schemas](catalog.md)
- [DDL](ddl.md)
- [Insert and upsert](insert-and-upsert.md)
- [DELETE and TRUNCATE](delete-and-truncate.md)
- [COPY](copy.md)
- [Transactions](transactions-and-catalog.md)
- [PostgreSQL subscriptions](subscription.md)
- [Detached queries](detached-queries.md)
- [Compatibility](compatibility.md)
- [Operations](operations.md)
