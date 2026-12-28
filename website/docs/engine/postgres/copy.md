---
sidebar_position: 3.5
---

# COPY

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The PostgreSQL copy sub-protocol moves rows in bulk in both directions.
`COPY ... FROM STDIN` is the path importers use instead of many single-row
`INSERT`s; `COPY ... TO STDOUT` is the export path used by report exports and
data movers. Clients include Airbyte and Singer, `psql \copy`, pgjdbc
`CopyManager`, psycopg2 `copy_expert`/`copy_from` and psycopg3
`cursor.copy()`.

```sql
COPY orders (id, day, region, amount) FROM STDIN;
```

The client streams the rows, ends the copy, and the server answers
`COPY <rows>`.

## Formats

TEXT (the default), CSV and binary are implemented in both directions. The
binary export path is what Arrow clients such as ADBC use by default:

```sql
COPY orders FROM STDIN;
COPY orders FROM STDIN WITH (FORMAT csv, HEADER true);
COPY orders FROM STDIN WITH (FORMAT binary);
COPY orders FROM STDIN WITH (FORMAT text, DELIMITER '|', NULL 'NULL');
```

| Option | TEXT | CSV | Binary |
| --- | --- | --- | --- |
| `FORMAT text` / `FORMAT csv` / `FORMAT binary` | yes | yes | yes |
| `DELIMITER` | one byte, default tab | one byte, default comma | refused (`42601`) |
| `NULL` | default `\N` | default unquoted empty field | `-1` field length |
| `HEADER` | refused (`42601`) | import: skips the first record; export: writes column names | refused (`42601`) |
| `QUOTE`, `ESCAPE` | refused (`42601`) | one byte, default `"` | refused (`42601`) |
| `FORCE_NULL` | refused (`42601`) | listed columns treat a quoted empty field as NULL | refused (`42601`) |
| `ENCODING` | `UTF8` only | `UTF8` only | `UTF8` only |

TEXT values follow PostgreSQL's COPY escaping: `\b`, `\f`, `\n`, `\r`, `\t`,
`\v`, `\\`, octal and `\x` sequences, and a backslash before the delimiter
protects it. A line of `\.` ends the data stream.

CSV values may be quoted, and a quoted field can contain the delimiter,
newlines and doubled quotes; `\r\n` record terminators are accepted. Only an
unquoted empty field is NULL, so `""` is the empty string unless `FORCE_NULL`
lists its column. With a custom `NULL` string, a quoted field with that text is
still data.

Binary import follows PostgreSQL's `PGCOPY` stream format: a 19-byte header
(`PGCOPY\n\xff\r\n\0`, zero flags, zero extension length), then one `int16`
field count and one `int32` length plus payload per field, ending with an
`int16` `-1` field count. A field length of `-1` is NULL. Any piece may be
split across `CopyData` frames. The supported binary value types are the core
scalars: `boolean`, `smallint`, `integer`, `bigint`, `real`, `double
precision`, `numeric`, `text`/`varchar`/`char`, `bytea`, `uuid`, `money`,
`date`, `time`, `timestamp`, `timestamptz`, `json` and `jsonb`, plus
one-dimensional arrays of those types. Elements use the same binary layout as
the scalar types (including the `jsonb` version byte); multidimensional
arrays and pgvector values are refused with `0A000`.

Binary export uses the same `PGCOPY` header and trailer. Each row is one
`CopyData` message; an empty result is a header plus the `-1` trailer. The
Arrow encoder covers the same scalar types plus one-dimensional arrays,
`uuid`, `json`/`jsonb` and `money`; this is the default path for ADBC's
`COPY (<query>) TO STDOUT (FORMAT binary)` read.

Column values are converted by the target column's PostgreSQL input rules:
`boolean`, `smallint`/`integer`/`bigint`, `real`/`double precision`,
`numeric(p,s)` (rounded to the column scale), `text`, `varchar(n)`, `char(n)`,
`uuid`, `money`, arrays, `bytea` (hex `\x...` or the legacy escape form),
`date`, `time(p)`, `timestamp(p)`, `timestamptz(p)`, plus the other types
`CREATE TABLE` accepts. An unparsable value reports `22P02` (`22007` for
date/time) instead of writing a different value.

## Semantics

- For a native LakeSoul table, one `COPY ... FROM STDIN` is all-or-nothing, and
  its rows are published with the extended-query group or transaction block that
  contains it. A duplicate key (`23505`), a NOT NULL violation (`23502`) or a
  malformed row (`22P02`/`22P04`) publishes **none** of the rows, not even the
  rows before the failing one.
- Inside `BEGIN`/`COMMIT`, a copy into a LakeSoul table is staged like an
  `INSERT` and published by `COMMIT`; `ROLLBACK` removes it. Other connections
  see nothing before the commit.
- An extended-protocol `COPY ... FROM STDIN`, even when sent alone, requires a
  LakeSoul table that a transaction block can stage. Foreign and external-file
  tables are refused with `0A000`, as they are inside an explicit block. In
  autocommit, a simple-query `COPY` into one keeps the semantics of
  [foreign table](federation.md) writes.
- Without a column list, the stream must carry every table column in table
  order. An explicit list may omit columns: they are written as NULL (or the
  column default, when the table declares one).
- An empty copy writes nothing and returns `COPY 0`.
- A COPY (either direction) cannot share a simple-query batch; the batch is
  refused with `0A000` before it runs.
- The client can abort with CopyFail; staged files are cleaned up and the
  statement reports `57014`. The connection stays usable.
- Decoded rows stream to the write plan in bounded batches. `CopyDone` ends the
  upload. For a LakeSoul table, the way the `COPY` was sent decides when its rows
  are published. An aborted copy cancels the write and cleans up its staged
  files.
  - A simple-query `COPY` in autocommit is committed before the server answers
    `COPY <rows>`.
  - An extended-protocol `COPY` in autocommit belongs to an implicit transaction
    that the `Sync` after `CopyDone` commits. More statements can follow
    `CopyDone` in the same group. `COPY <rows>` can arrive before that commit,
    and a later error in the group discards the rows.
  - Inside an explicit block, `COMMIT` publishes the rows.
- The COPY write executes on the coordinator even when distributed workers are
  configured: the client stream is process-local and cannot be shipped to a
  worker. Queries over the loaded table still use the workers normally.
- Splitting a very large load into several `COPY` statements is still useful for
  retry granularity and for producing several data files, but it is no longer
  required to bound memory.
- With `--rbac`, `COPY` enforces row policies and column privileges like the
  equivalent `SELECT` / `INSERT`: `COPY ... FROM` applies the `INSERT` column
  checks and `WITH CHECK` policies, `COPY ... TO` applies the `SELECT` column
  checks and `USING` policies. See
  [Row-level security and column privileges](row-level-security.md).
- An export never hangs the server. If the statement after a `COPY ... TO`
  never returns, the copy stream is still alive on the client; see
  [Client hangs on the statement after an export](#client-hangs-on-the-statement-after-an-export).

## Export: COPY TO STDOUT

```sql
COPY orders TO STDOUT;
COPY orders (id, amount) TO STDOUT WITH (FORMAT csv, HEADER true);
COPY orders TO STDOUT WITH (FORMAT binary);
COPY (SELECT id, amount FROM orders WHERE amount > 0 ORDER BY id)
  TO STDOUT WITH (FORMAT csv);
```

The server streams one `CopyData` row at a time and ends with `COPY <rows>`.
`HEADER` is written together with the first data row; an export with zero rows
carries no header in TEXT/CSV and a header plus binary trailer in `FORMAT
binary`. TEXT, CSV and binary use the same options as the import direction.
The rows come from the query plan, so a table copy sees the block's staged
writes inside a transaction, and a query copy supports `ORDER BY`, filters and
joins. A table copy without `ORDER BY` has no guaranteed row order.

### Client hangs on the statement after an export

A driver can finish the `CopyOutStream` at `CopyDone` while keeping the
receiver for the rest of the `COPY` response alive. The trailing
`CommandComplete` and `ReadyForQuery` are then queued there and never drained.
That is harmless on its own, but when the server sends them in a separate read
batch the next statement's reply has to wait behind them, and the client blocks
on a statement the server has already finished:

```
COPY   -> CopyDone           stream yields None, receiver stays alive
       -> CommandComplete    queued in that receiver, not drained
       -> ReadyForQuery
SELECT -> Parse / Execute    reply cannot reach the client
       -> stream dropped     client drains COPY, then the SELECT reply arrives
```

Release the stream — leave the `with` block, exhaust the iterator, or drop it —
before issuing the next statement on the same connection. This is client-side
protocol bookkeeping, not a server hang: it does not depend on the format or
the merge mode, and `COPY` has already succeeded when it strikes. A client
library that reuses a connection after each export (ADBC's binary results, for
one) has to close the export first.

## Not supported

These are refused explicitly instead of being approximated:

- `COPY ... TO` a file or program, and `COPY ... FROM` a file or program
- pgvector values on import, and multidimensional binary arrays
- text/CSV-only options (`DELIMITER`, `NULL`, `HEADER`, `QUOTE`, `ESCAPE`)
  combined with `FORMAT binary`
- `FREEZE`, `FORCE_QUOTE`, `FORCE_NOT_NULL`
- data embedded in the statement text (`COPY t FROM STDIN; ...`)

## Clients

| Client | Entry point |
| --- | --- |
| psycopg2 | `cursor.copy_expert(...)`, `cursor.copy_from(...)`; `copy_expert` for export |
| psycopg3 | `cursor.copy(...)` with `copy.write` / `copy.write_row` / `copy.read` |
| pgjdbc | `connection.unwrap(PGConnection.class).getCopyAPI().copyIn(...)` / `copyOut(...)` |
| psql | `\copy orders FROM 'orders.csv' ...` / `\copy orders TO 'orders.csv' ...` |
| ADBC PostgreSQL driver | default binary `COPY` for query results and `adbc_ingest`; see [ADBC](integrations/adbc.md) |

```python
with cursor.copy(
    "COPY orders (id, amount) FROM STDIN WITH (FORMAT csv)"
) as copy:
    copy.write("1,42.00\n")
    copy.write("2,7.50\n")

with cursor.copy(
    "COPY orders (id, amount) TO STDOUT WITH (FORMAT csv)"
) as copy:
    for chunk in copy:
        print(chunk)
```
