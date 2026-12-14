---
sidebar_position: 6.5
---

# dbt

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`dbt-lakesoul` is a thin dbt adapter for the PostgreSQL wire endpoint. It is
built on `dbt-postgres`, but generates only the SQL that LakeSoul can execute
and fails early for PostgreSQL features LakeSoul does not model. It requires a
server with transactional DDL support.

The adapter lives in
[`integrations/dbt/dbt-lakesoul`](https://github.com/lakesoul-io/LakeSoul/tree/main/integrations/dbt/dbt-lakesoul).

## Supported workflow

- `dbt seed`, `dbt run`, `dbt test`, `dbt docs generate`
- `dbt test --store-failures`
- dbt unit tests (`CREATE TEMP TABLE AS`)
- `materialized='table'` and `materialized='view'`
- `dbt snapshot` with the `timestamp` and `check` strategies
- `incremental` with `append`, `merge`, `delete+insert` and the default
  strategy when `unique_key` is simple
- `on_schema_change`: `ignore`, `fail`, `append_new_columns`
- `persist_docs` for table and column descriptions
- `grants` config on models, seeds and snapshots (requires an `--rbac`
  endpoint; see [Grants](#grants))
- custom PostgreSQL schemas, including empty-schema creation before models
- `--full-refresh`
- `dbt compile`, `dbt parse`, `dbt show`, `dbt debug`

Not supported yet:

- materialized views
- enforced contracts
- indexes
- table rename (`ALTER TABLE <table> RENAME`); view rename is supported
- incremental `microbatch`, custom strategies and predicates
- expressions in `unique_key`

Unsupported features raise a compiler or database error; they are not silently
changed into different semantics.

## Install

```sh
cd integrations/dbt/dbt-lakesoul
python -m pip install -e .
```

Use the same Python environment as `dbt-core`/`dbt-postgres`.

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

`dbname`/`database` is the LakeSoul namespace, not a PostgreSQL database.
`schema` is the target PostgreSQL schema. `public` is the shared Spark/Flink
layer; any other name is a PostgreSQL-only schema inside the same namespace.
Relations render as `<schema>.<name>`.

Model, seed and column identifiers must be lowercase letters, digits and
underscores. LakeSoul folds unquoted identifiers and rejects quoted names whose
folding would change them.

## Schemas

`public` is the shared layer visible to Spark/Flink. Any other schema is
PostgreSQL-only: its tables use `table_info.pg_schema` and are deliberately
absent from `table_name_id`, so other engines cannot see them.

- `{{ config(schema='analytics') }}` follows dbt's default naming convention:
  `<target schema>_analytics`. Override `generate_schema_name` in the project
  to use the custom name alone.
- `create_schema`, `list_schemas` and `check_schema_exists` use the server's
  schema registry, so an empty schema is visible to every thread's connection.
- `drop_schema` uses `DROP SCHEMA ... CASCADE`, so a schema left with models,
  views or stale relations can be cleaned up.
- Unqualified model and source names resolve through the session `search_path`.
  Keep names schema-qualified when one model must address a table in a
  different schema regardless of the connection's path.
- ACLs, grants and row policies are resolved per `(namespace, schema, table)`,
  so `public.t` and `marts.t` have independent access rules.

### Grants

The `grants` config (`+grants` in `dbt_project.yml`, or per model) is applied
with one `GRANT` statement per privilege after the model transaction commits,
because the endpoint refuses `GRANT` inside a transaction block. The commits
mirror the incremental upsert path: if a grant fails, the model itself is
already published. Grants are issued directly without a revoke diff: models
are dropped and recreated, so previous grants never carry over (the same
assumption dbt-postgres makes with `copy_grants=False`). This requires an
endpoint started with `--rbac` and a token user; without `--rbac` the
endpoint refuses `GRANT` and the run fails. Schema-level privileges for
post-hooks (`GRANT USAGE ON SCHEMA ...`) use the endpoint's schema ACLs; see
[Catalog and schemas](catalog.md#schema-ddl).

## How models are built

`materialized='table'` does not use `CREATE TABLE AS`. The adapter:

1. infers the query columns with `select * from (<model>) ... limit 0`;
2. drops the existing target;
3. creates the target with explicit PostgreSQL types;
4. runs `insert into ... select ...`.

dbt wraps them in one transaction, so a failed build rolls the drop/create/insert
back and keeps the previous table. A table model must not reference its own
target (`{{ this }}`), because the target is dropped before the insert.

View models use `CREATE VIEW`; the adapter lists them through `pg_class`, so
dbt can recreate and rename them on each run.

`dbt test --store-failures` and unit tests use `CREATE TABLE AS`; unit tests use
`CREATE TEMP TABLE AS`. Store-failures tables use the relation's target schema;
unit-test fixtures use `pg_temp`. Temporary tables are session-local Parquet
relations: only CTAS, SELECT and DROP are supported, so dbt's test fixtures
work but `INSERT`/`UPDATE`/`DELETE` against a temp table do not.

`incremental` with a simple `unique_key` creates the target with a primary key
and uses `INSERT ... ON CONFLICT DO UPDATE`. LakeSoul rejects that statement
inside an explicit transaction, so the adapter commits pending schema changes
and runs the upsert outside a transaction. A failed upsert publishes nothing;
schema changes already committed during the same run are kept.

`delete+insert` is implemented as an upsert. The model must then produce every
target column; otherwise the adapter fails instead of silently keeping old
values. Use `merge` for partial column lists.

### snapshots

`dbt snapshot` creates its target with
`create table ... with (primary_key = '<dbt_scd_id>') as ...`, so the first run
produces a keyed LakeSoul table; the key column follows
`snapshot_table_column_names`. Later runs stage the new rows in a temporary
table and merge with dbt's `UPDATE ... FROM` plus `INSERT ... SELECT`. The
endpoint rewrites the single-source equality update into a correlated
assignment and an `EXISTS`, so the staging table must hold at most one row per
`dbt_scd_id` (dbt writes exactly that).

When dbt widens a target column, the adapter uses `ALTER TABLE ... ALTER COLUMN
... TYPE` instead of the default drop/rename flow. A snapshot target created
before this support existed has no primary key; run `dbt snapshot
--full-refresh` once to rebuild it.

## Types

The adapter maps the PostgreSQL types reported by the endpoint to LakeSoul DDL
types. Because the endpoint does not report typmods for result columns, a
`numeric` result without a typmod becomes `numeric(76,38)`, and `varchar`
becomes unbounded `character varying`. `timestamp(p)`/`time(p)` precision is
not carried through inference. pgvector columns must be cast to text for now.

Seeds use dbt's agate inference with `text`, `bigint`, `double precision`,
`boolean`, `date`, `timestamp` and `time`.

## Catalog

The endpoint's `information_schema.columns` describes Arrow physical types.
The adapter reads `pg_class`/`pg_attribute` and `pg_catalog.format_type`
instead, so `dbt docs generate` shows PostgreSQL types and schema-change
detection sees stable names. `pg_index`/`pg_indexes` list the vector/text
indexes; dbt's `show indexes` macro itself stays empty because it uses array
operators the endpoint does not implement.

## Try it

The integration project can run against a LakeSoul endpoint or regular
PostgreSQL:

```sh
cd integrations/dbt/dbt-lakesoul/integration_tests
LAKESOUL_DBT_HOST=127.0.0.1 \
LAKESOUL_DBT_PORT=55432 \
LAKESOUL_DBT_DATABASE=default \
LAKESOUL_DBT_USER=lakesoul_test \
LAKESOUL_DBT_PASSWORD=lakesoul_test \
./run.sh
```

See the adapter
[README](https://github.com/lakesoul-io/LakeSoul/tree/main/integrations/dbt/dbt-lakesoul)
for the full behavioural notes and limitations.

## Next

- [Catalog and schemas](catalog.md)
- [Transactions](transactions-and-catalog.md)
- [DDL](ddl.md)
- [Compatibility](compatibility.md)
