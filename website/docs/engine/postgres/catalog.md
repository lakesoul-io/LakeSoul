---
sidebar_position: 1.5
sidebar_label: Catalog and schemas
---

# Catalog and schemas

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The PostgreSQL endpoint presents LakeSoul through PostgreSQL's three-level
catalog: **database → schema → relation**. This page explains how the levels
map to LakeSoul, how a connection chooses its database, how an omitted schema
is resolved, how `search_path` changes the resolution for one session, and
which database/schema DDL is supported.

## The hierarchy

```text
LakeSoul namespace "default"        PostgreSQL database "default"
├── public                          shared schema (Spark / Flink / S3)
│   ├── orders                      table
│   ├── orders_view                 view
│   └── orders_id_idx               vector/text index
├── marts                           PostgreSQL-only schema
│   ├── daily_sales                 table
│   └── daily_sales_view            view
├── pg_temp                         session-local temporary tables
├── pg_catalog                      PostgreSQL catalog relations
└── information_schema              SQL standard metadata views
```

- **Database** — one LakeSoul namespace. A connection addresses exactly one
  database. `current_database()` returns the namespace name.
- **Schema** — a grouping inside that database. `public` is the shared
  Spark/Flink layer. Any other schema (`marts`, `staging`, ...) is a
  PostgreSQL-only grouping: its tables and views are visible through this
  endpoint but not through Spark, Flink or the S3 path.
- **Relation** — a table, view or index. A relation name is unique within its
  schema; the same name may exist in `public` and in `marts`. Indexes live in
  the schema of their table.

Table data sits under the server warehouse as
`<warehouse>/<database>/<table>` for `public` and
`<warehouse>/<database>/<schema>/<table>` for a custom schema. The directory
layout does not make a schema a second namespace: all of these tables still
belong to the same LakeSoul namespace.

`pg_catalog` and `information_schema` are virtual schemas supplied by the
endpoint. Temporary relations live in `pg_temp` and belong to one connection.

## Connect to a database

A PostgreSQL client selects the database at connection time. The database name
is the LakeSoul namespace:

```bash
psql "postgresql://lakesoul:lakesoul@127.0.0.1:5433/default"
```

```text
jdbc:postgresql://127.0.0.1:5433/default
```

```python
import psycopg

with psycopg.connect(
    "host=127.0.0.1 port=5433 dbname=default user=lakesoul password=lakesoul"
) as connection:
    ...
```

- The `dbname` (libpq) / `database` (JDBC) / `dbname` (psycopg) field is the
  namespace. If a client omits it, the usual PostgreSQL default applies: the
  user name is used as the database name. The name must be a namespace this
  connection can see.
- A database that is not a LakeSoul namespace fails at start-up with
  `FATAL XX000` (`database "..." does not exist`). The quick start uses the
  `default` namespace created by `script/meta_init.sql`.
- `CREATE DATABASE` adds a namespace, but does not switch the current
  connection. Reconnect with the new database name to use it.
- Other visible namespaces appear in `pg_database` and `psql \l`, but their
  tables are not readable from this connection. Cross-database reads and
  writes are refused. A PostgreSQL schema is not a second namespace.

Authentication and tenant isolation are separate from the catalog. See
[Authentication and permissions](authentication.md) for JWT, `--rbac`, database
privileges and domains.

## Resolve an omitted schema

The database is always the current connection's database. The schema is
resolved through the session **`search_path`**; a relation name always has to be
written.

### The default path

The default path is:

```text
public, pg_catalog
```

Resolution follows PostgreSQL:

1. `pg_temp` is searched first unless the path lists it explicitly. (The
   temporary schema only has relations after this connection creates one.)
2. `pg_catalog` is searched before the path unless the path lists it
   explicitly.
3. The remaining path entries are searched in order.

The path is stored in the connection, not in LakeSoul metadata. `SET
search_path` affects only the current connection; a new connection starts with
the default path again. A client may preset it in the startup packet, either
as a `search_path` startup parameter or inside the libpq `options` string
(`-csearch_path=marts,public`, the form psycopg2/dlt send); that value
becomes the connection's initial path and what `RESET search_path` restores.

### What each statement uses

| Statement | Unqualified name resolves to |
| --- | --- |
| `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `COPY`, `TRUNCATE` source/target | `pg_temp`, `pg_catalog`, then the path; the first matching relation |
| `CREATE TABLE`, `CREATE TABLE AS`, `CREATE VIEW` | `current_schema()`: the first existing schema in the explicit path |
| `ALTER TABLE`, `DROP TABLE`, `DROP VIEW`, `COMMENT ON`, `GRANT`/`REVOKE`, `TRUNCATE`, `COPY` | The first matching relation in the path |
| `CREATE INDEX`, `DROP INDEX`, `REINDEX INDEX` | The table's schema; an index name is resolved through the path |
| `current_schema()`, `current_schemas()`, `regclass` casts | The same path |

`current_schema()` returns the first **existing** explicit path entry. If the
path is empty, it returns `NULL`; an unqualified `CREATE TABLE` then fails with
`3F000` (`no schema has been selected to create in`). `current_schemas(true)`
also includes the implicit `pg_temp` (when it has tables) and `pg_catalog`.

A name that no path entry holds is `42P01`. It does **not** fall back to
`public` when `public` is not in the path; the error stays the same PostgreSQL
`42P01` whether the path is empty or only missing schemas are listed.

### Examples

Assume both `public.orders` and `marts.orders` exist:

```sql
-- Default path: public.orders.
SELECT * FROM orders;

-- Resolve through marts first.
SET search_path = marts, public;
SELECT * FROM orders;          -- marts.orders
SELECT * FROM public.orders;   -- still public.orders

-- Create in the first existing schema of the path.
CREATE TABLE orders_new (id bigint primary key);
-- creates marts.orders_new

-- A schema that is not in the path is not searched.
SET search_path = public;
SELECT * FROM marts.orders;    -- explicit name still works
```

The full relation name can always be written as `schema.table`; a three-part
name is accepted only when its database is the current connection's database.

## Change the path for one session

```sql
SHOW search_path;
SET search_path = marts, public;
SET SCHEMA 'marts';              -- equivalent to SET search_path = marts
SELECT current_schema();         -- marts
SELECT current_schemas(false);   -- {marts}

SET search_path = DEFAULT;       -- back to public, pg_catalog
RESET search_path;               -- same
RESET ALL;                       -- all session settings
DISCARD ALL;                     -- all session state, including the path
```

`set_config` is the function form used by `pg_dump`:

```sql
SELECT set_config('search_path', 'marts, public', false);
```

- The path is **connection-local**. It is not written to LakeSoul metadata and
  is not shared with other connections, Spark or Flink.
- `SET search_path` follows the transaction block: `COMMIT` keeps it and
  `ROLLBACK` restores the previous path. `SET LOCAL search_path` lasts until the
  block ends.
- `$user` in the path means the current user. If no schema with that name
  exists it is skipped. Names are folded to lower case and the query path
  accepts only lower-case schema names.
- An extended-protocol prepared statement resolves its relation names at
  `Parse`. After changing the path, parse the statement again.
- `pg_table_is_visible` still reports every relation it can see as visible, so
  psql `\dt`/`\d` listings are not filtered by the path. Qualify the name when
  several schemas contain it.

## Database DDL

A database is a LakeSoul namespace. `CREATE DATABASE` creates the namespace; it
does not change the connection's current database.

```sql
CREATE DATABASE analytics;
CREATE DATABASE IF NOT EXISTS analytics;
```

- `CREATE DATABASE` requires `CREATEDB`, or a domain administrator under
  `--rbac`; the namespace `ro/rw` ACL does not grant it.
- It cannot run inside a transaction block (`0A000`).
- A duplicate name is `42P04`; `IF NOT EXISTS` makes it a no-op.
- The new namespace appears in `pg_database`/`psql \l` for connections that can
  see it. Reconnect to `analytics` to create schemas and tables in it.
- `DROP DATABASE` is not implemented. Namespace lifecycle is managed by the
  LakeSoul catalog tooling, not by this SQL surface.
- Database names are folded to lower case like other unquoted identifiers;
  use a plain name rather than one containing `.`.

## Schema DDL

Schemas are created inside the current database:

```sql
CREATE SCHEMA marts;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA marts AUTHORIZATION alice;
CREATE SCHEMA AUTHORIZATION alice;    -- schema name defaults to alice

ALTER SCHEMA marts RENAME TO analytics;
ALTER SCHEMA marts OWNER TO alice;
COMMENT ON SCHEMA marts IS 'analytics marts';
COMMENT ON SCHEMA marts IS NULL;

DROP SCHEMA marts;               -- only when empty
DROP SCHEMA marts CASCADE;       -- drops its tables and views
DROP SCHEMA IF EXISTS marts;
```

- Schema DDL participates in explicit transaction blocks: a peer cannot see a
  create, rename, owner change, comment or drop before `COMMIT`, and `ROLLBACK`
  restores the previous state. A cascaded drop is restored with its tables,
  views, rows and comments.
- `CREATE SCHEMA AUTHORIZATION` and `ALTER SCHEMA ... OWNER TO` set the schema
  owner. Under `--rbac` the role must exist and the current user must be able to
  `SET ROLE` to it; without `--rbac` the name is accepted.
- `DROP SCHEMA` accepts only empty schemas. `DROP SCHEMA ... CASCADE` drops
  every table and view in the schema and then the schema itself. `DROP SCHEMA
  public` and `ALTER SCHEMA public` are refused with `0A000`; `COMMENT ON
  SCHEMA public` is stored as the namespace comment.
- `ALTER SCHEMA ... RENAME TO` updates the catalog only. Table data keeps its
  existing path under the warehouse (as with PostgreSQL, where renaming a
  schema does not move files).
- `ALTER TABLE <relation> SET SCHEMA <schema>` moves one table or view to
  another schema; it requires ownership of the relation and `CREATE` on the
  target schema, leaves the physical table path unchanged, and updates which
  engines see a table when it crosses `public`. See [DDL](ddl.md).
- A schema records its creator and domain. Until it receives an explicit
  grant, namespace readers get `USAGE`; only the creator or a domain
  administrator may create objects in it or drop it.
  `has_schema_privilege(schema, 'USAGE'|'CREATE')` reports the effective rule.
- Explicit schema ACLs are supported:

  ```sql
  GRANT USAGE, CREATE ON SCHEMA marts TO bob;
  GRANT USAGE ON SCHEMA marts TO team_b.carol WITH GRANT OPTION;
  REVOKE USAGE ON SCHEMA marts FROM PUBLIC;
  REVOKE GRANT OPTION FOR USAGE ON SCHEMA marts FROM bob;
  ```

  `USAGE` and `CREATE` are independent; `ALL PRIVILEGES` grants both. The
  first grant on a schema materializes the legacy default as a domain-wide
  `USAGE` row, so granting `CREATE` to one user does not lock out the other
  namespace readers; `REVOKE USAGE FROM PUBLIC` then removes that default.
  Without schema `USAGE`, a table in the schema is unreachable even with a
  table grant. Rules:

  - The schema owner and a domain administrator of its domain always hold both
    privileges implicitly; they cannot be revoked, and schema DDL
    (drop/rename/owner/comment) still requires ownership or domain admin
    rights — a `CREATE` grant alone is not enough.
  - The namespace privilege remains an upper bound: schema access also needs
    namespace read (for `USAGE`) or write (for an explicit `CREATE` grant).
  - `PUBLIC` means every user of the schema's domain (the same mapping as
    table grants); cross-domain users are named `domain.user`. A cross-domain
    grant may only be `USAGE`.
  - Delegation follows the table grantor chain: `WITH GRANT OPTION` holders
    may re-grant, `RESTRICT` refuses a revoke with dependent grants, and
    `CASCADE` revokes them.
  - `GRANT`/`REVOKE ON SCHEMA public` is refused; `public` keeps the namespace
    write rule. Grants require `--rbac` and, like table grants, run outside
    transaction blocks. `psql \dn+` shows the resulting `nspacl`.
- Schema names are lower-case, may not contain `.`, may not start with `pg_`,
  and `public`, `pg_catalog` and `information_schema` are reserved.
- A schema created by another connection becomes visible to this connection
  after the normal catalog snapshot refresh; a new connection sees it
  immediately. To use it without waiting, reconnect.

Tables, views and indexes are created inside a schema:

```sql
CREATE TABLE marts.daily_sales (
  id bigint primary key,
  amount numeric(20,4),
  embedding vector(8)
);
CREATE TABLE marts.raw_sales AS SELECT * FROM marts.daily_sales;
CREATE VIEW marts.high_sales AS
  SELECT * FROM marts.daily_sales WHERE amount > 100;
CREATE INDEX daily_sales_idx ON marts.daily_sales USING hnsw (embedding);
```

An unqualified `CREATE TABLE`/`CREATE VIEW` uses `current_schema()`.
`ALTER`, `DROP`, `COMMENT` and `GRANT` resolve through the path, so qualify the
name when `public` and a custom schema both contain it. See [DDL](ddl.md) for
table options, types and partitioning, and
[Vector and text index DDL](index-ddl.md) for index declarations and naming.

## Read the catalog

| What | Where |
| --- | --- |
| Current database / schema | `current_database()`, `current_schema()`, `current_schemas(false)` |
| Databases | `pg_database`, `psql \l` |
| Schemas | `pg_namespace`, `information_schema.schemata`, `psql \dn` |
| Tables and views | `pg_class`, `pg_tables`, `pg_views`, `information_schema.tables`, `psql \dt`/`\dv`/`\d name` |
| Columns and types | `pg_attribute`, `information_schema.columns`, `psql \d name` |
| Indexes | `pg_index`, `pg_indexes`, `pg_get_indexdef`, `psql \di` |
| View definitions | `pg_views`, `pg_get_viewdef` |
| Comments and ACL | `pg_description`, `pg_class.relacl`, `has_*_privilege`; see [Row-level security](row-level-security.md) |

`pg_database` lists visible namespaces; the current one can be queried. The
other namespaces are listed as databases but their relations are not readable
from this connection. `pg_namespace` lists the schemas of the current database,
including `public`, custom schemas and the virtual schemas.

## Limits

- One connection, one database. A three-part name must name the current
  database; cross-database reads and writes are refused.
- `DROP DATABASE` is not implemented.
- `GRANT`/`REVOKE ON SCHEMA public` is not supported; `public` follows the
  namespace privilege. Schema grants run outside transaction blocks, like
  table grants.
- `SET LOCAL SCHEMA` is not supported; use `SET LOCAL search_path`.
- Prepared statements bind relation names at `Parse`; parse again after
  changing the path.
- `pg_table_is_visible` always reports visible relations as visible, so psql
  listings are not path-filtered.
- Types, functions and operators are not resolved through `search_path` yet.
- A schema or table created by a peer is visible after this connection's
  catalog snapshot refreshes, like other catalog metadata.

## Next

- [DDL](ddl.md)
- [Vector and text index DDL](index-ddl.md)
- [Transactions](transactions-and-catalog.md)
- [Authentication and permissions](authentication.md)
- [Compatibility](compatibility.md)
