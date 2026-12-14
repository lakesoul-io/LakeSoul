# dbt-lakesoul

A thin dbt adapter for LakeSoul's PostgreSQL wire endpoint.

LakeSoul speaks the PostgreSQL protocol but implements a deliberately smaller
SQL surface than PostgreSQL. This adapter keeps that boundary explicit: it
generates SQL that LakeSoul can execute today and fails early with an actionable
error for PostgreSQL features LakeSoul does not model (materialized views,
table renames, `MERGE`, btree indexes). PostgreSQL schemas are
supported: `public` is the shared Spark/Flink layer, and custom schemas stay
inside the PostgreSQL endpoint.

The adapter is built on `dbt-postgres` (it is not a fork) and is tested against
dbt-core 1.10, 1.11 and 1.12.

It requires a LakeSoul server with transactional DDL (`BEGIN`/`COMMIT` staging
`CREATE TABLE`, `DROP TABLE`, `ALTER TABLE`, `CREATE SCHEMA`, `DROP SCHEMA`);
table and seed materializations build inside one dbt transaction.

## Status

First usable version. Supported:

- `dbt seed`
- `dbt run` with `materialized='table'`
- `dbt test` (generic and singular)
- `dbt docs generate` for tables
- `dbt test --store-failures` and dbt unit tests
- `dbt run` with `materialized='view'`
- `dbt snapshot` with the `timestamp` and `check` strategies
- `dbt compile`, `dbt parse`, `dbt show`, `dbt debug`
- `persist_docs` for table and column descriptions
- custom PostgreSQL schemas, including empty-schema creation before models
- `incremental` with:
  - `incremental_strategy='append'`
  - `incremental_strategy='merge'` and the default strategy with a simple
    `unique_key`
  - `on_schema_change` `ignore`, `fail` and `append_new_columns`
  - `grants` config on models, seeds and snapshots (requires an `--rbac`
    endpoint; grants run after the model commits, outside the transaction,
    and are issued without a revoke diff because relations are recreated)
  - `--full-refresh`

Explicitly not supported yet:

- `materialized='materialized_view'`
- dbt clone
- `search_path`-dependent unqualified SQL (use schema-qualified relations)
- enforced model contracts
- btree or unique indexes
- table rename (`ALTER TABLE <table> RENAME`); view rename is supported
- incremental `microbatch`, custom strategies, predicates
- expressions or multi-part names in `unique_key`
- source freshness (`get_relation_last_modified`)

These fail with a clear compiler or database error; they are not silently
emulated with different semantics.

## Install

From a LakeSoul checkout:

```sh
cd integrations/dbt/dbt-lakesoul
python -m pip install -e .
```

For a non-editable install build a wheel with `python -m build` and install it
in the same environment as `dbt-core`/`dbt-postgres`.

## Profile

```yaml
your_project:
  target: dev
  outputs:
    dev:
      type: lakesoul
      host: 127.0.0.1
      port: 55432
      user: lakesoul_test
      password: lakesoul_test
      dbname: default      # the LakeSoul namespace served by the endpoint
      schema: public
      threads: 4
```

- `database`/`dbname` is the LakeSoul namespace, not a PostgreSQL database.
- `schema` is the target PostgreSQL schema. `public` is the shared layer;
  any other name is a PostgreSQL-only schema inside the same namespace.
- The profile `role` option is not supported; use the endpoint's user/JWT
  authentication.
- Relation names are rendered as `<schema>.<name>` in the connected namespace;
  the database component is not part of a LakeSoul relation name.
- Model-level `database` configs must match the profile database; a different
  namespace is rejected. Sources must also point at the profile database; the
  adapter does not read across LakeSoul namespaces.
- Model, seed and column identifiers must be lowercase and use only letters,
  digits and underscores. LakeSoul folds unquoted identifiers and rejects quoted
  names whose folding would change them. Column names are always quoted by the
  adapter; if a model or seed name is a SQL reserved word, enable identifier
  quoting in the profile or rename it.

## Schemas

`public` is the shared layer visible to Spark/Flink. Any other schema is
PostgreSQL-only: its tables use `table_info.pg_schema` and are deliberately
absent from `table_name_id`, so other engines cannot see them.

- The profile `schema` is the default target schema.
- `{{ config(schema='analytics') }}` follows dbt's default naming convention:
  `<target schema>_analytics`. Override `generate_schema_name` in the project
  to use the custom name alone.
- `create_schema`, `list_schemas` and `check_schema_exists` use the server's
  schema registry, so an empty schema is visible to every thread's connection.
- `drop_schema` drops an empty schema; a non-empty schema must be emptied first
  (`DROP SCHEMA CASCADE` is not implemented).
- Keep model and source names schema-qualified. `search_path` is not
  implemented by the endpoint. ACLs, grants and row policies are resolved per
  `(namespace, schema, table)`, so same-named public and custom relations have
  independent access rules.

## Materializations

### table

`dbt test --store-failures` and unit tests use `CREATE TABLE AS`; unit tests use
`CREATE TEMP TABLE AS`. The endpoint accepts both in the target schema; temporary tables
are session-local Parquet relations and support CTAS, SELECT and DROP only.

Table models build an explicit table instead of `CREATE TABLE AS`:

1. infer columns with `select * from (<model>) ... limit 0`
2. `drop table if exists` when the target already exists
3. `create table` with explicit PostgreSQL types
4. `insert into ... select ...`

dbt wraps these statements in one transaction. Against LakeSoul this is a
transactional replacement of the target table: a failed build rolls back the
drop/create/insert and leaves the previous table in place.

A table model must not reference its own target table (`{{ this }}`), because
the target is dropped before the insert is executed. Incremental models can use
`{{ this }}` because their target is not dropped. `unique_key` on a table model
is ignored, matching dbt's table semantics; use an incremental model when a
primary key is needed.

### view

`materialized='view'` creates a PostgreSQL view over the compiled SELECT. Views
are metadata-only objects stored in `pg.views`; they are not LakeSoul tables,
so other engines do not list them as empty tables. The adapter lists relations
through `pg_class`, which lets dbt recreate and rename a view on each run.
Materialized views are still unsupported.

### snapshot

`dbt snapshot` creates its target with
`create table ... with (primary_key = '<dbt_scd_id>') as ...`, which gives the
first run a keyed LakeSoul table; the key column follows
`snapshot_table_column_names`. Later runs stage the new rows in a temporary
table and merge them with dbt's `UPDATE ... FROM` and `INSERT ... SELECT`.

- The endpoint rewrites the single-source equality update into a correlated
  assignment plus `EXISTS`, so the staging table must hold at most one row per
  `dbt_scd_id`. dbt writes exactly that; duplicate staging keys would pick one
  value instead of failing.
- `timestamp` and `check` strategies, `hard_deletes='ignore'` and
  `dbt_valid_to_current` use the standard dbt-postgres merge.
- Column widening calls `ALTER TABLE ... ALTER COLUMN ... TYPE ...` instead of
  the default drop/rename flow.
- A target created before snapshot support has no primary key. Run
  `dbt snapshot --full-refresh` once to rebuild it.

### seed

Seeds are always rebuilt: the adapter drops the seed table, creates it with the
column types inferred by dbt, and inserts rows in batches. The default
dbt-postgres seed materialization combines `create` and `insert` in one
multi-statement message, which LakeSoul refuses; this adapter issues separate
statements.

### incremental

- First run and `--full-refresh`: explicit `CREATE TABLE` + `INSERT`.
- `append`: plain `INSERT ... SELECT`.
- `merge`, `delete+insert` and the default strategy with a simple `unique_key`:
  `INSERT ... ON CONFLICT (<key>) DO UPDATE SET ...`.
  - The target is created with a primary key on the `unique_key` columns.
    Switching an existing table target to a keyed incremental model requires
    `--full-refresh` so the primary key is created; without it, LakeSoul
    reports that no matching unique constraint exists.
  - The key must be simple lowercase column names (a composite key is a list of
    simple columns).
  - LakeSoul rejects `ON CONFLICT DO UPDATE` inside an explicit transaction.
    This adapter therefore commits schema changes and then runs the upsert
    outside a transaction. A failed upsert publishes nothing, but schema
    changes already committed during the same run are kept.
  - `delete+insert` is implemented as an upsert, so the model must produce
    every target column. If it does not, the adapter fails instead of silently
    keeping old values. Use `incremental_strategy='merge'` to allow partial
    column lists.
- `merge` requires `unique_key`; `append` ignores it (dbt semantics).
- Source rows that repeat a `unique_key` value fail with LakeSoul's duplicate
  key error. The adapter does not deduplicate for you.
- `on_schema_change`:
  - `ignore`: insert only columns present in both source and target.
  - `fail`: error if either side has extra columns.
  - `append_new_columns`: `ALTER TABLE ADD COLUMN` for source-only columns.
  - `sync_all_columns`: same as append_new_columns, but target-only columns
    produce an error because LakeSoul DDL cannot drop columns yet.
- Type-only changes are not detected by schema-change handling. Use
  `--full-refresh`, or run the supported `ALTER TABLE ... ALTER COLUMN ...
  TYPE ...` widening manually.
- `predicates` / `incremental_predicates` and `microbatch` are not supported.

## Type inference

The adapter inspects the PostgreSQL RowDescription of `select * from (<model>)
limit 0`. It maps common scalar and one-dimensional array types to LakeSoul DDL
types, for example `int8` → `bigint`, `varchar` → `character varying`, `numeric`
→ `numeric(p,s)`, `timestamptz` → `timestamp with time zone`.

Known limits:

- The LakeSoul endpoint does not report typmods on result columns, so a
  `varchar` result becomes unbounded `character varying`, and a `numeric` result
  without a typmod becomes `numeric(76,38)`.
- `timestamp(p)`/`time(p)` precision is not carried through inference; the
  default precision is used.
- `char(n)` is created as `character varying`, because LakeSoul does not
  emulate PostgreSQL's blank padding.
- pgvector columns are not inferred yet; cast them to text or create the vector
  column separately.
- Unsupported PostgreSQL types (`interval`, `inet`, `timetz`, ...) fail with a
  clear error.
- Duplicate output column names fail; add aliases.

For seeds, the adapter uses dbt's agate type inference with LakeSoul-friendly
types (`text`, `bigint`, `double precision`, `boolean`, `date`, `timestamp`,
`time`).

## Catalog and docs

The endpoint's `information_schema.columns` reports Arrow physical type names
(`Int64`, `Utf8`). This adapter reads `pg_class`/`pg_attribute` and
`pg_catalog.format_type` instead, so `dbt docs generate` shows PostgreSQL types
and schema-change detection sees stable names.

The catalog query also lists PostgreSQL views through `pg_class`; index
metadata remains empty. Table and column comments are written by
`persist_docs` through `COMMENT ON` and are visible to `dbt docs generate`
through `obj_description`/`col_description`.

## Transactions

The LakeSoul endpoint supports explicit `BEGIN`/`COMMIT`/`ROLLBACK`,
`SAVEPOINT` and transactional DDL. It rejects `INSERT ... ON CONFLICT DO UPDATE`
inside an explicit transaction because the upsert executor publishes through its
own path.

To make both models work, this adapter:

- keeps psycopg2 in autocommit mode;
- sends `BEGIN`/`COMMIT` explicitly through dbt's transaction tracking;
- sends `ROLLBACK` explicitly when dbt rolls a failed node back;
- runs incremental upserts with `auto_begin=False` after committing pending
  schema changes.

This is intentional and is the main behavioural difference from
`dbt-postgres`.

## Development

```sh
python -m pip install -e '.[test]'
pytest
```

The integration project runs everything against a live endpoint:

```sh
cd integration_tests
LAKESOUL_DBT_HOST=127.0.0.1 \
LAKESOUL_DBT_PORT=55432 \
LAKESOUL_DBT_DATABASE=default \
LAKESOUL_DBT_USER=lakesoul_test \
LAKESOUL_DBT_PASSWORD=lakesoul_test \
./run.sh
```

`run.sh` executes `dbt seed`, `dbt run`, two `dbt snapshot` runs with changed
source data, `dbt test`, `dbt docs generate` and a second `dbt run` to exercise
the incremental upsert autocommit path.

The same project also runs against regular PostgreSQL, which is useful for
macro changes that do not touch LakeSoul-specific SQL. Set
`LAKESOUL_DBT_SNAPSHOTS=0` there: snapshot targets are created with the
LakeSoul CTAS `primary_key` option, which PostgreSQL rejects.
