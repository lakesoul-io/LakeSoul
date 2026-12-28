---
sidebar_position: 4
sidebar_label: Transactions
---

# Transactions

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## Transactions

The endpoint supports **autocommit** and explicit transaction blocks with
**READ COMMITTED** visibility. A write inside a block writes its files but
publishes no metadata until `COMMIT`; other connections see nothing before the
commit. `COMMIT` publishes every staged write of every table in one metadata
transaction. `ROLLBACK` deletes the staged files.

- `BEGIN` / `COMMIT` / `ROLLBACK` are accepted. Reads inside a block see the
  published snapshot plus that block's staged writes.
- Table and schema DDL (`CREATE`/`DROP`/`ALTER TABLE`, `CREATE SCHEMA`,
  `ALTER SCHEMA`, `COMMENT ON SCHEMA` and `DROP SCHEMA`) is staged in a block
  and published by `COMMIT` in the same metadata transaction as the block's
  data writes. A peer sees nothing before the commit, and `ROLLBACK` leaves no
  table, schema or file behind. A `CREATE TABLE` is immediately usable by
  later statements of the same block, including a schema created earlier in
  that block. `DROP SCHEMA` accepts only empty schemas unless `CASCADE` drops
  their tables and views; both forms check the block's pending objects as well
  as published metadata.
- `SAVEPOINT`, `RELEASE SAVEPOINT` and `ROLLBACK TO SAVEPOINT` are supported.
  A savepoint captures the block's staged data, table DDL and schema DDL;
  `ROLLBACK TO SAVEPOINT` discards the changes after it and recovers a failed
  transaction.
- `CREATE INDEX`, `DROP INDEX`, `REINDEX`, `TRUNCATE`, `CREATE DATABASE`,
  `ALTER TABLE ... OWNER TO`, IVM maintenance, subscriptions, users
  and grants inside a block are still refused with `0A000`. Non-CDC `DELETE`
  is supported inside a block only on ordinary primary-key tables, without
  `RETURNING` or applicable row policies. CDC `DELETE` and
  `COPY ... FROM STDIN` are staged in the block and published by `COMMIT`.
- `REPEATABLE READ`, `SERIALIZABLE` and their `SET` forms are refused with
  `0A000`.
- A failed transaction returns `25P02` for subsequent statements until
  `ROLLBACK` or a successful `ROLLBACK TO SAVEPOINT`. `COMMIT` inside a failed
  block ends the transaction as a rollback, matching PostgreSQL.
- `COMMIT` returning `40003` means the transaction may already be published.
  Check for its changes before retrying; do not treat this error as a rollback.
  If a block with DDL loses its commit reply, the coordinator starts a catalog
  reload, which may still be running when the error arrives.
- A multi-statement simple-query message outside a block runs in one implicit
  transaction: its writes commit together, and a failing statement rolls back
  the earlier writes and `SET` changes. The rules for a block apply.
- DDL on tables, views and indexes, `CREATE SCHEMA` and `DROP SCHEMA` are
  refused with `0A000` in every multi-statement message, even one with its own
  `BEGIN` and `COMMIT`. To run DDL in a transaction, send `BEGIN`, each
  statement and `COMMIT` as separate messages. `psql -c` sends its whole string
  as one message, and `psql -f` sends one statement at a time.
- Statements that a client pipelines through the extended protocol before one
  `Sync` also run in one implicit transaction. They commit together at `Sync`,
  and the first error rolls back the whole group. Table DDL is staged with the
  group. Inside an explicit block, `Sync` keeps the block open and an error
  fails the block.
- `TRUNCATE`, `CREATE INDEX`, `DROP INDEX` and `REINDEX` need autocommit and
  cannot be part of such a group. Send each one alone before its `Sync`. After a
  write in the same group, or when another statement or a `Flush` comes before
  `Sync`, it is refused with `0A000`.
- In autocommit, the first write, DDL or `SET` of a group, except
  `COPY ... FROM STDIN`, runs only after the next message arrives. A client that
  waits for its result, including `RETURNING` rows or an error, must first send
  `Flush` or `Sync`. `Flush` delivers the results and does not commit. The
  statement before a `Flush` and those after it must be allowed in a transaction
  block. Send `Sync` directly after an autocommit-only write, such as a
  [general `DO UPDATE`](insert-and-upsert.md) or a
  [foreign table](federation.md) write.
- `SET ROLE`, `RESET ROLE`, `GRANT`, `REVOKE`, `ALTER USER` and policy statements
  take effect immediately. A message containing one, and no write, runs statement
  by statement without the implicit transaction, so a later failure does not undo
  the earlier statements. Combining one with a write is refused with `0A000`
  before anything runs.
- `statement_timeout` cancels a running query with `57014`; the connection
  remains usable. The time starts when the statement starts to run and does not
  include the wait for the next message.
- `idle_in_transaction_session_timeout` is off by default and is checked when
  the client sends its next statement. If an explicit block was idle for longer,
  the server rolls it back, answers `FATAL` with `25P03` and closes the
  connection. A client that sends nothing more keeps its connection slot and
  staged files until it disconnects.

## Catalog

Database, schema and relation names are presented through a dedicated catalog:
one PostgreSQL database maps to one LakeSoul namespace, `public` is the shared
spark/Flink layer, and custom schemas are PostgreSQL-only groupings. Unqualified
relation names follow the session `search_path`. See
[Catalog and schemas](catalog.md) for the hierarchy, connection fields, default
resolution, session `SET search_path` behaviour and database/schema DDL.

## Session settings

The endpoint accepts and applies:

| Setting | Effect |
| --- | --- |
| `SET TIME ZONE` / `SET timezone` | Session time zone for timestamp rendering and parsing |
| `SET statement_timeout` | Per-statement budget |
| `SET search_path` | Resolves unqualified relation names; does not cross the database boundary |
| `SET ivfflat.probes` | ANN probe count for vector scans |
| `RESET ALL` / `DISCARD ALL` | Restore the connection defaults |

Settings follow transaction blocks as in PostgreSQL:

- `COMMIT` keeps a `SET` made in the block; `ROLLBACK`, or a `COMMIT` that fails,
  restores the values from `BEGIN`.
- `SET LOCAL` lasts until the block ends, or until the end of a multi-statement
  message that runs as one implicit transaction. In an extended-protocol group,
  a `SET LOCAL` followed by another `Execute` before `Sync` applies to the
  statements after it and ends at `Sync`. Otherwise, such as when it is sent
  alone, it warns `25P01` and changes nothing.
- `ROLLBACK TO SAVEPOINT` restores the values at the savepoint.

Unknown settings return `42704`, and `SET GLOBAL` returns `0A000`.
`SET LOCAL TIME ZONE` also returns `0A000` outside a block in a multi-statement
message that does not run as one transaction, such as one where it comes before
`BEGIN`. Invalid values return `22023`, except that a plain `SET` of a
setting with no effect here, such as `lock_timeout` or `client_min_messages`, is
accepted and ignored.

## Next

- [Catalog and schemas](catalog.md)
- [Compatibility](compatibility.md)
- [Operations](operations.md)
