---
sidebar_position: 5
---

# Compatibility

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul is **PostgreSQL-native, not a drop-in PostgreSQL**. The wire protocol
and the SQL surface are implemented natively, and this page records what is
covered today.

## Compatibility tiers

| Tier | Meaning | Status |
| --- | --- | --- |
| **Connectivity** | A PostgreSQL client can connect and run a query | `psql`, pgjdbc, psycopg, libpq-based tools; broader BI/import tool certification is in progress |
| **SQL surface** | The statements and semantics below | See the tables on this page |
| **Data integration** | Tools that write through PostgreSQL sinks | vector.dev, SeaTunnel, Flink JDBC and ADBC (certified), dlt (limited); see [Data integration tools](integrations/index.md) |
| **Ecosystem** | Tools that rely on PostgreSQL catalog behaviour | `pg_catalog`, `information_schema`, `psql \d`; broader BI introspection is in progress |

## Supported

| Area | Statements |
| --- | --- |
| Queries | `SELECT` with joins, aggregates, windows, CTEs, `UNION`/`INTERSECT`/`EXCEPT`, subqueries |
| DDL | `CREATE DATABASE [IF NOT EXISTS]` for LakeSoul namespaces, `CREATE SCHEMA [IF NOT EXISTS] [AUTHORIZATION]`, `DROP SCHEMA [IF EXISTS] [CASCADE]`, `ALTER SCHEMA ... RENAME/OWNER TO`, `COMMENT ON SCHEMA`, `CREATE TABLE`, `CREATE TABLE AS`, session-local `CREATE TEMP TABLE [AS]`, `CREATE [OR REPLACE] VIEW`, `ALTER VIEW ... AS`, `DROP TABLE`/`DROP VIEW`, view rename, `ALTER TABLE ... SET SCHEMA`, `ALTER TABLE` schema evolution (add/widen columns, `SET`/`RESET` supported options), `COMMENT ON TABLE/COLUMN`, `CREATE TABLE ... COMMENT`, `ADD COLUMN ... COMMENT`, `CREATE INDEX` for vector/text declarations, `DROP INDEX`, `REINDEX TABLE`/`REINDEX INDEX`, primary keys, `PARTITIONED BY`, `WITH (...)` |
| Writes | `INSERT ... VALUES` and `INSERT ... SELECT` (both with `RETURNING *`/column references), `COPY ... FROM STDIN` (TEXT, CSV and binary) and `COPY ... TO STDOUT` (TEXT, CSV and binary), `UPDATE` on primary-key tables (CDC writes a tombstone plus a new row version), the single-source equality form of `UPDATE ... FROM` that dbt snapshots use (other shapes are refused), `DELETE` (CDC tombstone, partition clear or partition rewrite) and `TRUNCATE` (including `PARTITION (...)`), `ON CONFLICT DO NOTHING`, general `ON CONFLICT ... DO UPDATE` (partial column lists, expressions and conflict `WHERE`) |
| Security | Row-level security (`ENABLE`/`DISABLE`/`FORCE`/`NO FORCE`), `CREATE`/`ALTER`/`DROP POLICY`, table/column/schema/database `GRANT`/`REVOKE`, `pg_policy`/`pg_policies`, `pg_class.relacl`, `information_schema.table_privileges`/`column_privileges` and the `has_*_privilege` functions, including `has_schema_privilege` for the current user's schema access; requires `--rbac` |
| Subscriptions | `CREATE SUBSCRIPTION`, `ALTER SUBSCRIPTION ... ENABLE/DISABLE`, `DROP SUBSCRIPTION` for logical replication into a LakeSoul CDC table |
| Transactions | Autocommit and `READ COMMITTED`; `BEGIN`/`COMMIT`/`ROLLBACK` and savepoints with deferred publication for LakeSoul writes and table/schema DDL |
| Catalog | `pg_catalog`, `information_schema`, `psql \d`/`\dt`/`\l`/`\dn`/`\du`, `pg_cursors`, `pg_settings`, `pg_roles`, `pg_description`, `pg_views`, `pg_get_viewdef`, `pg_index`, `pg_indexes`, `pg_get_indexdef`, psql `\di`/`\d` index sections, `current_database()`, `current_user`/`session_user`, `to_regtype`, `current_setting`/`set_config`, SQLAlchemy reflection through the `psycopg2` and `psycopg` (version 3) dialects |
| Session | `SHOW`/`SHOW ALL`, `SET TIME ZONE`, `statement_timeout`, `search_path`, `ivfflat.probes`, `RESET`, `DISCARD ALL` |
| Reporting | `date_trunc`, `date_part`/`extract`, `to_char` with PostgreSQL date/time patterns, `generate_series`, `DISTINCT ON`, `ROLLUP`/`GROUPING SETS`/`CUBE` |
| Vector | `vector(n)`, `<->`, `<#>`, `<=>`, `ORDER BY ... LIMIT k`, exact fallback, ANN |
| Full text | `text_score(column, query)` with `ORDER BY ... DESC LIMIT k` |

`INTERSECT ALL` returns `min(m, n)` copies of each row; `EXCEPT ALL` returns
`max(m - n, 0)`. This applies to both plain queries and IVM-maintained views.

The hierarchy, connection fields, default schema resolution and
database/schema DDL are documented in [Catalog and schemas](catalog.md). The
paragraphs below record compatibility details.

`public` is the shared Spark/Flink layer. Other PostgreSQL schemas are
PostgreSQL-only groupings inside the same LakeSoul namespace; Spark, Flink and
the S3 path do not see their tables. Schema create, rename, owner changes,
comments and drops participate in explicit transaction blocks. `DROP SCHEMA`
accepts only empty schemas unless `CASCADE` drops its tables and views first.
ACLs, grants and row policies are
resolved per `(namespace, schema, table)`, so same-named public and custom
relations have independent access rules. Index declarations, `REINDEX` and
index maintenance use the table identity the catalog resolved, so a vector or
text index on `marts.t` never touches `public.t`; `SHOW TAGS schema.table`
resolves the same relation. `pg_class.relacl`/`relrowsecurity` and
`pg_policy.polrelid` resolve by `(nspname, relname)`, so same-named public and
custom tables report their own ACL/RLS state. `information_schema.views`
exposes PostgreSQL's `view_definition`. `pg_views` lists each view with its
owner and stored definition, and `pg_get_viewdef` accepts both OID and text
view names. Table comments are stored in
`table_info.properties.comment` and column comments in the Arrow field
metadata `spark_comment`, so Spark, Flink and Presto see the same comments as
PostgreSQL. `COMMENT ON TABLE`/`COLUMN`, `CREATE TABLE ... COMMENT` and
`ADD COLUMN ... COMMENT` write them; `col_description` and `obj_description`
read them. Schema comments are stored in `pg.schemas.comment` and exposed by
`pg_description`/`obj_description`; view comments are not stored. Relation and
schema names
may not contain `.` (it would make `schema.table` keys ambiguous), and schema
names starting with `pg_` are reserved.

Vector and text indexes are named PostgreSQL relations. `CREATE INDEX name`
stores the name in the `{kind}_index_columns` declaration entry; declarations
created by Spark, Flink or the Python SDK carry no name and are reported under
PostgreSQL's default `<table>_<column>_idx` name. `DROP INDEX` and
`REINDEX INDEX` resolve that name, `pg_class` reports each index with
`relkind = 'i'` and sets `relhasindex` on its table, `pg_index`/`pg_indexes`
expose the catalog rows and `pg_get_indexdef` the definition. psql `\di`
lists them and `\d table` shows the `Indexes:` section; describing an index
itself with `\d index_name` is not implemented. A primary key has no B-tree
index, so `\di` and `\d table` do not list one. `CREATE INDEX`
enforces index-name uniqueness against the schema's tables, views and
indexes; a concurrent create in another connection, or a name embedded
directly in a declaration, can still bypass that check. An index created by
another engine keeps its default name; drop and recreate it to choose one.
Removing a text declaration with `ALTER TABLE ... SET (text_index_columns =
'[]')` does not delete its files; use `DROP INDEX`.

A custom schema records the creating user and domain. Until it receives an
explicit grant, namespace readers may use it, but only its owner or a domain
administrator may create objects in it or drop it. Explicit
`GRANT`/`REVOKE ON SCHEMA` (`USAGE`/`CREATE`, `WITH GRANT OPTION`,
`CASCADE`/`RESTRICT`) then replaces that default per grantee; the first
grant materializes the legacy default as a domain-wide `USAGE` row.
`has_schema_privilege(schema, 'USAGE'|'CREATE')` reports the effective rule.
`public` keeps the namespace-write rule and takes no schema ACL.
`ALTER SCHEMA ... RENAME TO` changes only the catalog; table
data keeps its existing warehouse path.
`SET search_path` / `SET SCHEMA` resolve unqualified relation names the way
PostgreSQL does: `pg_temp`, then `pg_catalog` (unless the path places it
explicitly), then the path. Unqualified `CREATE TABLE`/`CREATE VIEW` targets use
`current_schema()`; `ALTER`, `DROP`, `COMMENT`, `GRANT`, `TRUNCATE`, `COPY`,
`CREATE INDEX`, `DROP INDEX` and `REINDEX INDEX` use the first matching
relation. `current_schema()`, `current_schemas()`, `set_config('search_path',
...)` and one-part `regclass` casts follow the same path. The default path stays
`public, pg_catalog`. Names are folded to lower case.

Session settings follow transaction blocks, `search_path` included: `COMMIT`
keeps a plain `SET`, `ROLLBACK` undoes it, and `SET LOCAL` lasts until the block
ends. See [Session settings](transactions-and-catalog.md#session-settings).
`pg_table_is_visible` follows the path as well, so psql's `\dt`, `\di` and
`\d` without a schema show only the relations that an unqualified name finds. Use
`\dt schema.*` to list another schema.

An extended-protocol prepared statement resolves its relation names at `Parse`.
After changing `search_path`, parse the statement again to bind the new path.

## Refused

These return SQLSTATE `0A000` rather than being silently ignored:

- `DELETE ... USING`, `INSERT`/`UPDATE`/`DELETE`/`TRUNCATE` on temporary tables, `CREATE MATERIALIZED VIEW`
- `COPY ... TO` a file or program, `COPY ... FROM` a file or program,
  multidimensional binary arrays/vector values on import, and the COPY options
  listed in [COPY](copy.md)
- `COPY`, `TRUNCATE`, `CREATE`/`DROP SCHEMA` and DDL on tables, views and indexes
  inside a multi-statement simple-query batch, even one with its own `BEGIN`,
  and a write combined there with a role, `GRANT`/`REVOKE` or policy statement
- `CREATE INDEX`, `DROP INDEX`, `REINDEX`, `TRUNCATE`, `CREATE DATABASE`,
  `ALTER TABLE ... OWNER TO`, IVM maintenance and subscriptions inside an
  explicit transaction block, and a non-CDC `DELETE` there unless it targets an
  ordinary primary-key table without `RETURNING` or applicable row policies
- The SQL statements `PREPARE`, `EXECUTE` and `DEALLOCATE` (prepared statements
  of the wire protocol work)
- `CREATE POLICY`, RLS changes, `GRANT` and `REVOKE` inside an explicit
  transaction block, and any of them without `--rbac`
- the full-row `INSERT ... ON CONFLICT DO UPDATE` on a CDC table (or a table
  with a custom merge operator) when the caller is subject to RLS; the owner,
  a space administrator, or a global/domain-scoped RLS bypass user may use it.
  The general upsert on a non-CDC table applies the INSERT and UPDATE policies;
  `RETURNING` follows the `SELECT` policies and column grants
- Policy expressions with subqueries, aggregates, window functions,
  set-returning functions or volatile functions
- `GRANTED BY`, `AS GRANTOR` and `CURRENT GRANTS`; `WITH ADMIN OPTION` on role
  grants
- `UPDATE` on tables without a primary key, append-only tables, `UPDATE ... FROM`
  shapes other than a single-source equality merge, and assignments to
  primary-key, partition or CDC change columns;
  `DELETE` on append-only tables and on CDC tables without a primary key
- `ON CONFLICT` on range-partitioned tables; the general `DO UPDATE` form on CDC
  tables; and changing the conflict key
- `REPEATABLE READ` and `SERIALIZABLE`
- `LIKE`, `CLONE`, `INHERITS`
- Column defaults, `UNIQUE`, `CHECK` and `FOREIGN KEY` constraints
- btree/hash/GiST/BRIN indexes, expression, multi-column and partial indexes,
  `REINDEX SCHEMA/DATABASE` and `ALTER INDEX ... RENAME`; use `REINDEX TABLE`
  or `REINDEX INDEX` for the declared vector/text indexes
- `COMMENT ON VIEW`
- `GRANT`/`REVOKE ... ON SCHEMA public`; privileges other than `USAGE`,
  `CREATE` and `ALL` on a schema; a cross-domain `CREATE` grant
- `GRANT`/`REVOKE ... ON DATABASE` for another database, a public-domain
  database, a cross-domain grantee or `WITH GRANT OPTION`; privileges other
  than `CONNECT`, `TEMPORARY`, `CREATE` and `ALL`
- `SET LOCAL SCHEMA`; use `SET LOCAL search_path`
- `STORED AS` / `LOCATION` in DDL (use `WITH (file_format = ...)`)
- PostgreSQL extensions, PL/pgSQL and `LISTEN`/`NOTIFY`

## SQLSTATE mapping

| SQLSTATE | Meaning |
| --- | --- |
| `0A000` | Feature not supported |
| `23505` | Duplicate key |
| `25P02` | Current transaction is aborted |
| `25P03` | Idle transaction timed out and the connection is closed |
| `40001` | Serialization failure; retry |
| `42601` | Syntax error or column-count mismatch |
| `22P02` | Invalid text representation for a column type |
| `22P04` | Malformed `COPY` stream or row |
| `23502` | NOT NULL violation |
| `42703` | Undefined column |
| `42804` | Datatype mismatch |
| `42P01` | Undefined table |
| `42P07` | Duplicate table |
| `42701` | Duplicate column |
| `42P16` | Invalid table definition |
| `3F000` | Invalid schema name |
| `22023` | Invalid parameter value |
| `22007` | Invalid datetime format |
| `57014` | Query canceled (`statement_timeout`) |
| `XX000` | Internal error or unknown database at startup |

A few errors are mapped from engine errors rather than reproduced exactly. For
example, an invalid integer conversion returns `XX000` where PostgreSQL returns
`22P02`; the [SQL errors reference](../../reference/sql-errors.md) lists the
known boundaries.

## Client baseline

A real-driver baseline lives in
`rust/postgres-lakesoul/client-compat/`. It currently runs psycopg2, psycopg3,
SQLAlchemy and pgjdbc against a live endpoint and covers connect/`SELECT`,
parameterized writes including `bytea`, `COPY ... FROM STDIN` (TEXT, CSV and
binary) and `COPY ... TO STDOUT` (TEXT, CSV and binary through psycopg2,
psycopg3 and pgjdbc `CopyManager`), batches, UPSERT,
transactions, duplicate-key recovery, catalog discovery (`SHOW`, `pg_settings`,
`pg_roles`, psql `\d`/`\dt`/`\di`/`\l`/`\dn`), SQLAlchemy reflection,
forward-only named cursors, fetch-size cursors and Metabase-style startup
statements.

The current baseline passes the core Python and JDBC workflows, including psql
`\d`, `bytea` round-trips and SQLAlchemy reflection. Named
cursors are forward-only and non-holdable; `WITH HOLD`,
`SCROLL` and backward fetches are explicitly refused. Known gaps are kept
visible rather than hidden: `RETURNING` expressions, and
`pg_dump --data-only` (it stops at its REPEATABLE READ transaction, and its
table discovery query uses `OPERATOR(pg_catalog.=) ANY`, which this parser does
not accept). Numeric
`to_char` patterns are not
implemented and fail explicitly. `current_user` is preserved for `SET ROLE`
by a pre-parser rewrite, so it can be selected together with `session_user`.
`psql \du` works with real role OIDs and `memberof` values under `--rbac`;
role-targeted table/column grants and `SET ROLE` are supported. The detailed
psql forms `\d+`, `\dt+`, `\di+`, `\l+`, `\dn+` and `\du+` fail with psql 18.
SQLAlchemy reflection covers columns, primary keys, comments and declared
vector/text indexes in `public` and custom schemas through both dialects. See
the README in that directory for version requirements and the status of each gap.

## Version policy

The SQL surface follows the engine, not a PostgreSQL release. `version()`
returns a PostgreSQL-compatible baseline string (`PostgreSQL 14.0 (LakeSoul ...
/ DataFusion ...)`) so drivers such as SQLAlchemy can initialize their
PostgreSQL dialect. The suffix identifies the actual engine; the string is a
feature-discovery compatibility shim, not a claim of PostgreSQL 14 parity.
Treat the tables above as the contract.

## Next

- [Catalog and schemas](catalog.md)
- [DDL](ddl.md)
- [Insert and upsert](insert-and-upsert.md)
- [COPY](copy.md)
- [Transactions](transactions-and-catalog.md)
- [dbt](dbt.md)
- [SQL errors](../../reference/sql-errors.md)
