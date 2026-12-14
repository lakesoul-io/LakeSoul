---
sidebar_position: 2
---

# DDL

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The PostgreSQL front end supports `CREATE TABLE`, `CREATE TABLE AS`,
session-local temporary tables, `CREATE VIEW` and `DROP TABLE`/`DROP VIEW`.
Database and schema DDL, including which schema an unqualified `CREATE TABLE`
uses, is documented in [Catalog and schemas](catalog.md). Persistent tables are created
through the LakeSoul catalog; `CREATE TABLE` and `CREATE TABLE AS` need a
warehouse location configured on the server (`--warehouse-prefix`).

## CREATE TABLE

```sql
CREATE TABLE orders (
  id     bigint primary key,
  day    date not null,
  region text not null,
  amount numeric(20,4)
) PARTITIONED BY (day)
  WITH (hash_bucket_num = 8, file_format = 'vortex-compact');
```

- A **primary key** can be declared as a column constraint (`id bigint primary
  key`) or a table constraint (`PRIMARY KEY (id)`).
- `PARTITIONED BY (col, ...)` uses existing columns and declares range
  partitions. Partition columns must be declared in the table and should be
  `NOT NULL`.
- `WITH (...)` configures the table. See the options below.

`PARTITIONED BY` is the LakeSoul/Hive form: it names existing columns. PostgreSQL's
`PARTITION BY` clause is not accepted.

## CREATE TABLE AS

```sql
CREATE TABLE orders_copy AS
SELECT id, day, amount FROM orders WHERE day >= DATE '2026-01-01';
```

The target schema is inferred from the SELECT. A column list may rename the
output columns:

```sql
CREATE TABLE t (id, label) AS SELECT order_id, region FROM orders;
```

CTAS has no table-constraint syntax for a primary key. The LakeSoul extension
`WITH (primary_key = 'column')` names one output column as the key; the column
is marked `NOT NULL` and the table is built as a keyed LakeSoul table:

```sql
CREATE TABLE snapshots
  WITH (primary_key = 'dbt_scd_id') AS
SELECT id, md5(id::text) AS dbt_scd_id, valid_to FROM source;
```

`primary_key` is accepted by `CREATE TABLE AS` only; a plain `CREATE TABLE`
declares `PRIMARY KEY` on the column or as a table constraint instead. Query
output that uses Arrow view types (`Utf8View` and friends) is stored as the
normalized type, so a primary-key column is hashable.

Inside a `BEGIN` block the table definition and the rows are staged and
published by `COMMIT`; a rollback leaves neither.
Outside a block the table is created first and filled by the following insert;
a failed insert removes the new table on a best-effort basis. Inferred types
outside the `CREATE TABLE` type set are refused with `0A000`.

## Temporary tables

`CREATE TEMP TABLE` creates a session-local relation. Temporary tables:

- live in the `pg_temp` schema and shadow unqualified names in the search path;
- do not write LakeSoul metadata, so other sessions and other engines cannot
  see them;
- store data as Parquet files under the server's temp directory
  (`--temp-dir` or `LAKESOUL_PG_TEMP_DIR`);
- are removed by `DROP TABLE`, by disconnecting, and by rolling back the block
  that created them.

The supported statements are `CREATE TEMP TABLE [AS SELECT]`, `SELECT` and
`DROP TABLE`. `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` on a temporary table
return `0A000` in this version. `CREATE TEMP TABLE AS` may use a column list;
`CREATE TEMP TABLE name (columns...)` creates an empty table.

## Table options

| Option | Values | Meaning |
| --- | --- | --- |
| `hash_bucket_num` | `1..=32768` | Hash buckets for a primary-key table; default `4` |
| `file_format` | `parquet`, `vortex`, `vortex-compact` | Physical file format; default `vortex-compact` |
| `append_only` | `true`, `false` | Append-only table; no primary-key merge |
| `use_cdc` | `true`, `false` | CDC table with a change column; required for deletes and incremental SQL targets |
| `lakesoul_cdc_change_column` | column name | Change column for CDC; defaults to `rowKinds` |
| `primary_key` | column name | `CREATE TABLE AS` only: one output column becomes the primary key |

An unknown option is rejected with `0A000` rather than ignored.

Vector/text index declarations (`vector_index_columns`, `text_index_columns`,
`index_maintenance`) are documented in [Vector and text index DDL](index-ddl.md).

`use_cdc = true` requires a change column. Declare `rowKinds`, or name another column with `lakesoul_cdc_change_column`. Without it, deletes cannot be represented, and an incremental SQL target cannot retract rows.

## Types

`CREATE TABLE` accepts a fixed set of column types:

| PostgreSQL type | Stored as |
| --- | --- |
| `smallint`, `int2` | `Int16` |
| `integer`, `int`, `int4` | `Int32` |
| `bigint`, `int8` | `Int64` |
| `real`, `float4` | `Float32` |
| `double precision`, `float8` | `Float64` |
| `boolean` | `Boolean` |
| `text`, `varchar`, `char` | `Utf8`; `varchar(n)`/`char(n)` keep their length in `pg.typmod` |
| `uuid` | `Utf8` with a `pg.type=uuid` marker |
| `INT[]`, `TEXT[]`, ... | `List<element>`; one-dimensional arrays of supported scalar types |
| `json` | `Utf8` with the `arrow.json` extension |
| `jsonb` | `Utf8` with `arrow.json` and `pg.json` markers |
| `date` | `Date32` |
| `time(p)` | `Time32` for `p=0/3`, `Time64` for `p=6` |
| `timestamp(p)` | `Timestamp` for `p=0/3/6`; default `6` |
| `timestamptz(p)` | UTC `Timestamp` for `p=0/3/6` |
| `bytea` | Binary |
| `numeric(p, s)`, `decimal(p, s)` | `Decimal128` for `p <= 38`, `Decimal256` for `p <= 76` |
| `money` | `Decimal128(19,2)` with a `pg.type=money` marker |

`numeric` and `decimal` require an explicit precision and scale; bare `numeric`
is rejected, as is precision above 76. `time(p)`/`timestamp(p)` accept only
`p = 0, 3, 6`; other precisions are rejected. `interval` and `inet` columns are
rejected (interval expressions still work). Types outside this table are
rejected with `0A000`.

The pgvector `vector(n)` / `vector` column types and the accepted vector-literal
forms are documented in [Vector and text index DDL](index-ddl.md).

See [Data types](../../reference/data-types.md) for the full mapping and the
query-side type behaviour.

## Vector and text indexes

`vector(n)` columns, `vector_index_columns`, `text_index_columns`,
`CREATE INDEX`, `REINDEX TABLE` and deferred index maintenance are documented
in [Vector and text index DDL](index-ddl.md).

## Views

```sql
CREATE VIEW high_orders AS
SELECT id, amount FROM orders WHERE amount > 1000;

CREATE OR REPLACE VIEW high_orders AS
SELECT id, amount FROM orders WHERE amount > 100;

ALTER TABLE high_orders RENAME TO large_orders;
DROP VIEW large_orders;
```

Views are metadata-only objects stored in `pg.views`; they are not LakeSoul
tables, so other engines do not see them as empty tables. A view can select
from tables and from other views. `CREATE VIEW` accepts an optional output
column list and runs in the current transaction block; `CREATE OR REPLACE
VIEW` requires compatible output columns. `ALTER TABLE <view> RENAME TO` is
supported for views; table rename is still refused.

`DROP TABLE` on a view and `DROP VIEW` on a table report SQLSTATE `42809`.
Dropping a base table does not cascade to dependent views; recreate or drop the
view before dropping its source.

Only a view's creator or a space administrator of its domain may replace, drop
or rename it. `ALTER TABLE ... OWNER TO` transfers a table or view to another
enabled user of its domain; the current owner or a space administrator performs
the transfer.

A table or view can move between schemas with
`ALTER TABLE <relation> SET SCHEMA <schema>` (or the same statement on a
view):

```sql
ALTER TABLE orders SET SCHEMA analytics;
ALTER TABLE analytics.high_orders SET SCHEMA marts;
```

The relation owner (or a space administrator of its domain) and `CREATE` on
the target schema are required. The target schema must exist and must not
already contain a relation with that name; missing relations follow
`IF EXISTS`. The physical data path does not change, matching PostgreSQL's
rename-only semantics. Moving between `public` and a custom schema also
updates which engines can see the table (`public` is shared with
Spark/Flink), and the move participates in transaction blocks.

## DROP TABLE

```sql
DROP TABLE orders;
```

`DROP TABLE IF EXISTS` is supported. Dropping a table removes its catalog entry;
data files follow the normal cleanup policy.

## Refused clauses

The front end refuses, rather than silently ignoring:

- `CREATE EXTERNAL TABLE`, `CREATE OR REPLACE TABLE`
- `LIKE`, `CLONE`, `INHERITS`, `PARTITION OF`, `FOR VALUES`
- `UNIQUE`, `CHECK` and `FOREIGN KEY` constraints, and column defaults
- `STORED AS` / `LOCATION` (use `WITH (file_format = ...)` and the server
  warehouse instead)
- `PRIMARY KEY` as a clause outside the supported column/table constraint forms
- `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` on temporary tables
- `CREATE MATERIALIZED VIEW`

Each refusal returns SQLSTATE `0A000` with a message naming the clause.
Index-specific refusals are listed in
[Vector and text index DDL](index-ddl.md#refused-forms).

## Next

- [Vector and text index DDL](index-ddl.md)
- [Insert and upsert](insert-and-upsert.md)
- [Data types](../../reference/data-types.md)
- [Physical file formats](../../operations/physical-file-formats.md)
