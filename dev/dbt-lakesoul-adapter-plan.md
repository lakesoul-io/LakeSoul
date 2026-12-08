# LakeSoul dbt adapter — initial usable version

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## Status

Implemented in `integrations/dbt/dbt-lakesoul` (first usable version). See the
adapter README for the delivered behavior and the remaining TODOs.

The server-side follow-up (CTAS, temporary tables, views and snapshots) is
planned in [`postgres-dbt-ddl-plan.md`](postgres-dbt-ddl-plan.md). PR1 of that
plan (CTAS and Parquet-backed temporary tables) is implemented; views and
snapshots remain.

Implementation notes that differ from the original sketch:

- incremental models upsert directly from the model query; no permanent staging
  table is needed;
- because LakeSoul refuses `ON CONFLICT DO UPDATE` inside an explicit
  transaction, the adapter commits pending schema changes and runs the upsert
  outside a transaction;
- the connection manager keeps psycopg2 in autocommit mode and sends
  `BEGIN`/`COMMIT`/`ROLLBACK` explicitly, so `auto_begin=False` really means
  autocommit;
- table and seed materializations still use explicit `CREATE TABLE` + `INSERT`
  inside one dbt transaction.

## Goal

Ship a thin, LakeSoul-owned dbt adapter that makes the common dbt workflows
work against the PostgreSQL wire endpoint without pretending to be a complete
PostgreSQL implementation.

The first usable version targets:

- `dbt run` with `materialized='table'`
- `dbt seed`
- `dbt test`
- `dbt docs generate` for tables
- `incremental` with `append` and a simple-column `unique_key`
- all relations in the `public` schema
- `dbt show` and `dbt compile`

It deliberately does **not** try to make dbt-postgres's full materialization
matrix work against PostgreSQL semantics.

## Product boundary

### Schema: public only

dbt does not require multiple schemas for the first version. The adapter
enforces:

- profile `schema` must be `public`;
- models with a custom `schema` config fail at dbt compile/run time with a clear
  error;
- `generate_schema_name` never creates a non-public schema;
- `create_schema` is a no-op for `public` and an error for anything else;
- `drop_schema` is a no-op for `public`;
- `check_schema_exists` returns true only for `public`;
- `list_schemas` reports `public` (and `pg_catalog` only if dbt needs it);
- adapter relation rendering omits the database component and always renders
  `public.<name>`.

Server-side `CREATE SCHEMA` / `DROP SCHEMA` are not required for this version.
The server can keep returning `0A000` for non-public schema DDL.

### Not in the first version

These are explicit TODOs, not hidden fallbacks:

- `CREATE TABLE AS` on the server (adapter uses explicit DDL instead)
- `CREATE TEMP TABLE` (adapter uses permanent staging tables)
- `CREATE VIEW`
- `CREATE MATERIALIZED VIEW`
- `ALTER TABLE ... RENAME`
- `MERGE`
- custom schemas
- `COMMENT ON`
- btree/unique indexes
- dbt snapshots
- dbt `clone`
- `dbt-postgres`-style full catalog compatibility

## Why an adapter instead of full PG compatibility

The expensive PostgreSQL features are exactly the ones whose semantics do not
map cleanly to LakeSoul:

- views need a persistent view-definition model and a view provider;
- temp tables need a session-local relation catalog;
- rename needs a metadata rename operation and a table-path policy;
- merge needs PostgreSQL MERGE semantics or a substantial rewrite;
- schemas need a second namespace dimension.

A thin adapter can generate SQL that LakeSoul already supports and can avoid
these features:

- table materialization: drop target + explicit `CREATE TABLE` + `INSERT ...
  SELECT` (no CTAS, no rename);
- incremental staging: a permanent `__dbt_tmp` table in `public`, not a temp
  table;
- incremental merge: `INSERT ... ON CONFLICT DO UPDATE` on a table created with
  the appropriate primary key, not `MERGE`;
- seed: separate `CREATE TABLE` and `INSERT` statements, not a batch;
- view: explicitly unsupported, or materialized as a table if the product
  decision is to accept the semantic difference;
- docs/indexes: no-op or adapter-side warnings; table/column comments are
  stored by the endpoint and written through `COMMENT ON`.

This keeps the server contract to LakeSoul-expressible DDL/DML and avoids
implementing half of PostgreSQL just for dbt.

## Server requirements

The adapter still depends on the PG wire server for core DDL/DML. The first
version requires:

| Capability | Current state | Required |
| --- | --- | --- |
| `CREATE TABLE` with explicit columns | yes | yes |
| `CREATE TABLE ... PRIMARY KEY` / `NOT NULL` | yes | yes, for incremental upsert targets |
| `INSERT ... SELECT` | yes | yes |
| `INSERT ... ON CONFLICT DO UPDATE` | yes | yes, for incremental upsert |
| `DELETE` outside a transaction block (rewrite path) | yes | fallback only |
| `DROP TABLE` | yes | yes |
| `ALTER TABLE ADD COLUMN` | yes | yes, `on_schema_change: append_new_columns` |
| `BEGIN` / `COMMIT` / `ROLLBACK` | yes | yes |
| `SAVEPOINT` | yes | optional |
| Current-database three-part DDL names | no | recommended; adapter also omits the database |

Not required in the first version:

- `CREATE TABLE AS`
- `CREATE TEMP TABLE`
- `CREATE VIEW`
- `CREATE MATERIALIZED VIEW`
- `ALTER TABLE ... RENAME`
- `MERGE`
- `CREATE SCHEMA` / `DROP SCHEMA`
- `COMMENT ON`
- btree/unique indexes
- multi-statement DDL + DML batches

## Adapter layout

Proposed location:

```text
integrations/dbt/dbt-lakesoul/
  pyproject.toml
  dbt/adapters/lakesoul/
    __init__.py          # AdapterPlugin
    connections.py       # PostgresConnectionManager subclass
    impl.py              # PostgresAdapter subclass
    relation.py          # PostgresRelation subclass
    column.py            # optional type helpers
  dbt/include/lakesoul/
    dbt_project.yml
    macros/
      adapters.sql
      schema.sql
      catalog.sql
      materializations/
        table.sql
        view.sql
        incremental.sql
        seed.sql
```

Adapter profile:

```yaml
your_project:
  target: dev
  outputs:
    dev:
      type: lakesoul
      host: 127.0.0.1
      port: 5432
      user: ...
      password: ...
      dbname: default
      schema: public
```

### Python classes

- `LakesoulAdapter(PostgresAdapter)`
- `LakesoulConnectionManager(PostgresConnectionManager)`
- `LakesoulRelation(PostgresRelation)`:
  - include policy excludes `database`;
  - schema is validated as `public`;
  - render as `public.<identifier>`.
- `AdapterPlugin` registers `type: lakesoul`.

Keep a supported dbt-core/dbt-postgres version range and pin it in the package
metadata. Do not fork dbt-postgres.

## Type inference without server CTAS

The adapter cannot use `CREATE TABLE AS` in the first version, so table
materialization must generate an explicit `CREATE TABLE`.

Add an adapter method used by the materialization:

```python
LakesoulAdapter.get_columns_in_query(sql: str) -> list[dbt Column]
```

Implementation approach:

1. Execute a probe:

   ```sql
   SELECT * FROM (<model sql>) __dbt_lakesoul_probe LIMIT 0
   ```

2. Use the DB-API cursor description for column names and type OIDs.
3. Map OIDs to PostgreSQL type names once per connection, using
   `pg_type`/`format_type`, and expose them as `dbt.adapters.base.Column`
   objects.
4. Reject duplicate column names and unsupported/ambiguous types with a clear
   adapter error.

The generated DDL is:

```sql
CREATE TABLE "public"."model" (
  "col1" <type1>,
  "col2" <type2>
);
INSERT INTO "public"."model" ("col1", "col2")
SELECT "col1", "col2" FROM (<model sql>) __dbt_lakesoul_insert;
```

For a table with `unique_key`, the adapter may add a primary key on the simple
unique-key columns. Composite simple columns are allowed if LakeSoul supports
the key. Expressions and non-column unique keys are rejected with a clear error
in the first version.

This keeps type inference in Python where the driver description is available,
not in Jinja.

## Materializations

### `table`

Custom `materialization table, lakesoul`:

1. If the target exists, `drop table if exists`.
2. Infer columns from the model SQL.
3. Create the target table explicitly.
4. `INSERT ... SELECT`.
5. Create no secondary indexes.

No intermediate relation, no rename. This is not atomic; document the brief
window where the target does not exist. This is an accepted first-version
trade-off.

### `seed`

Custom `materialization seed, lakesoul`:

1. If the target exists, drop it.
2. `CREATE TABLE` with dbt's inferred seed column types.
3. Insert rows in batches as separate statements.
4. Never emit `CREATE ...; INSERT ...` as one statement.
5. Never use `TRUNCATE` inside a transaction.

Seeds are static, so drop/recreate is acceptable for the first version.

### `incremental`

Custom `materialization incremental, lakesoul`:

- First run: same as table materialization.
- Subsequent run with no `unique_key`: insert from a permanent staging table.
- Subsequent run with a simple `unique_key`:
  - table created with a primary key on the unique-key columns;
  - `INSERT ... ON CONFLICT (<keys>) DO UPDATE SET ...` from the staging table;
  - no `MERGE`, no temp table, no rename.
- `incremental_strategy='append'`: insert.
- `incremental_strategy='delete+insert'`: either map to the same upsert when the
  unique key is simple, or fail with a clear error in the first version.
- `incremental_strategy='merge'`: fail with a clear error unless the adapter
  maps it to upsert; do not silently change merge semantics.
- `full-refresh`: drop and recreate the target.
- `on_schema_change='append_new_columns'`: `ALTER TABLE ADD COLUMN` supported.
- `on_schema_change='sync_all_columns'`: fail in the first version because
  drop/rename column are TODOs.

Staging tables are permanent tables named with a dbt-unique suffix in `public`,
and are dropped at the end of the run.

### `view`

First-version decision: **fail clearly**.

Reason: materializing a view as a table changes dbt's `is_view`, full-refresh
and state semantics. The error should say:

```text
LakeSoul dbt adapter does not support materialized='view' yet.
Set +materialized: table for this model.
```

If the product decision changes later, the alternative is to materialize views
as tables with a WARNING and document the semantic difference. Do not silently
pretend it is a real view.

### `snapshot`

First version: fail clearly. Snapshots depend on merge/delete semantics and a
stable snapshot target; defer until the merge or delete+insert story is
designed.

### `test` / `docs`

- Generic tests are query-only and should work on tables.
- `store_failures`: use the table materialization (CTAS is not required).
- `persist_docs`: implemented for table and column descriptions; comments
  round-trip through `table_info.properties.comment` and the Arrow field
  metadata `spark_comment`.
- `dbt docs generate`: table catalog and table/column comments are supported;
  views are TODO.

## Catalog overrides

Override dbt-postgres catalog macros so dbt does not query unsupported views:

- `list_relations_without_caching`: query only tables via `pg_tables` /
  `pg_class`; do not union `pg_views`, `pg_matviews` or `pg_proc`.
- `get_columns_in_relation`: use `information_schema.columns` with the
  connection's current database and `public` schema, avoiding a three-part
  relation name.
- `get_show_indexes`: return empty; the macro uses `array_agg`/`ANY(indkey)`,
  which the endpoint does not support. `pg_index`/`pg_indexes` now describe the
  vector/text indexes, so users can query them directly.
- `get_relation`: table-only.
- `list_schemas`, `check_schema_exists`, `create_schema`, `drop_schema`: public
  only as above.

Adapter relation type is always `table` in the first version.

## DDL/DML server TODOs

These remain server TODOs and are not part of the adapter's first version:

1. `CREATE TABLE AS` (general PG feature; adapter has its own explicit path)
2. `CREATE TEMP TABLE`
3. `CREATE VIEW` / `DROP VIEW`
4. `CREATE MATERIALIZED VIEW` / refresh
5. `ALTER TABLE ... RENAME TO`
6. `MERGE`
7. `CREATE SCHEMA` / `DROP SCHEMA`
8. btree / unique indexes
10. `ALTER TABLE DROP/RENAME COLUMN`
11. multi-statement implicit transactions (Phase 3; not required if adapter
    issues separate statements)

Recommended cheap server compatibility fix, independent of the adapter:

- accept `database.public.table` in `CREATE/DROP/ALTER TABLE` when `database`
  matches the connection's database, and normalize it to `public.table`.

This avoids surprising failures in user SQL and in dbt packages that still
render three-part names, even though the adapter itself omits the database.

## Testing plan

### Adapter unit tests

- public-only schema validation;
- relation rendering omits database;
- type inference from `SELECT * FROM (...) LIMIT 0`;
- duplicate column detection;
- `unique_key` validation (simple columns vs expressions);
- materialization SQL generation.

### Integration tests against LakeSoul PG wire

Use a small dbt project with:

- `materialized='table'` model;
- `dbt seed`;
- `dbt test`;
- `incremental` append model run twice;
- `incremental` unique-key model run twice, verifying update and insert;
- `on_schema_change='append_new_columns'`;
- `materialized='view'` expecting the adapter's clear error;
- custom schema expecting the adapter's clear error;
- `dbt docs generate` for table catalog.

Run at least two dbt-postgres versions in CI once the adapter has a version
range.

### Server contract tests

The server tests added for this work should cover only the required surface:

- explicit `CREATE TABLE` + `PRIMARY KEY` / `NOT NULL`;
- `INSERT ... SELECT`;
- `INSERT ... ON CONFLICT DO UPDATE`;
- `DROP TABLE`;
- `ALTER TABLE ADD COLUMN`;
- current-database three-part DDL names if implemented;
- transaction/savepoint behavior already covered by the transaction contract.

## Phases

### Phase A: adapter skeleton and table/seed

- package skeleton and plugin registration;
- `LakesoulRelation`, public-only schema;
- type inference helper;
- table materialization;
- seed materialization;
- catalog table-only overrides;
- integration project for table/seed/test/docs;
- README and supported-version table.

### Phase B: incremental

- permanent staging tables;
- append incremental;
- simple-column unique-key upsert;
- full refresh;
- `append_new_columns`;
- clear errors for merge/delete+insert/sync-all-columns.

### Phase C: polish

- view decision: clear error or documented table materialization;
- `store_failures` if needed;
- adapter unit tests;
- CI matrix;
- docs in `website/docs/engine/postgres/` and adapter README.

### Phase D: optional server features

Only if needed after the adapter proves the common path:

- server `CREATE TABLE AS`;
- server temp tables;
- server views/materialized views;
- rename;
- merge;
- batch transactions;
- schemas.

## Definition of done for the first usable version

A dbt project with `schema: public`, `materialized='table'`, seeds and simple
incremental models can:

1. `dbt seed`
2. `dbt run`
3. `dbt test`
4. `dbt docs generate`
5. re-run incrementals with append and simple unique-key upsert
6. receive clear errors for view, snapshot, custom schema and complex
   unique-key/strategy configurations

## Risks

- dbt adapter APIs and global materializations change between versions; pin and
  test a small supported range.
- Type inference from cursor descriptions can miss PostgreSQL-specific type
  modifiers; test numeric/timestamp/array/vector columns explicitly.
- Dropping and recreating tables is not atomic; concurrent readers may see a
  missing target during a run.
- dbt packages (`dbt_utils`, `dbt_expectations`) may use PostgreSQL functions or
  catalog queries outside this first-version surface; add a macro-level
  compatibility suite only when a package is declared supported.
- The adapter must not silently degrade view/snapshot semantics; clear errors
  are preferred over wrong results.
