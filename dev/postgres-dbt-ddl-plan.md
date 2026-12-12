# PostgreSQL DDL/DML for dbt

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## Scope

This plan covers the PostgreSQL wire-endpoint features the dbt adapter needs
after its first usable version. It is deliberately limited to:

- dbt and dlt append/replace workflows; `MERGE` and `information_schema`
  type rewriting remain out of scope for this phase;
- PostgreSQL schemas inside one LakeSoul namespace: `public` is the shared
  Spark/Flink layer, non-public schemas are PG-only;
- no materialized views;
- views stored in a dedicated metadata table (`pg.views`);
- temporary tables backed by local Parquet files and a session-local
  `pg_temp` schema.

The dbt adapter remains thin: it supports the shared `public` layer and
PostgreSQL-only custom schemas, keeps its custom incremental upsert
materialization, and gets the remaining dbt materializations from server
support.

## Implementation status

- PR1 (permanent CTAS, Parquet-backed temporary tables and `pg_temp`, adapter
  temp-column reflection, store-failures/unit-test support): merged in
  [#1413](https://github.com/lakesoul-io/LakeSoul/pull/1413).
- PR2 (views, view rename, `pg.views`, adapter view materialization): merged in
  [#1414](https://github.com/lakesoul-io/LakeSoul/pull/1414).
- PR3 (snapshot target primary key, `UPDATE ... FROM`, `alter_column_type`,
  snapshot integration test): merged in
  [#1417](https://github.com/lakesoul-io/LakeSoul/pull/1417).
- PR4 (PostgreSQL schema support: `pg_schema`, schema registry, custom-schema
  DDL/DML, dbt adapter custom schemas): in progress on
  `feature/pg-schema-catalog`.
- PR5 (optional server-backed CI, remaining adapter refinements) remains.

## PostgreSQL schemas

Schemas live inside one LakeSoul namespace and are PG-only:

```
PostgreSQL:   database (LakeSoul namespace) -> schema (PG-only) -> table
Spark/Flink:  catalog (LakeSoul)            -> database (namespace) -> table
```

- `table_info.pg_schema` (default `public`) makes `(namespace, schema, name)`
  the PostgreSQL identity. Non-public tables deliberately have no
  `table_name_id` row, so Spark/Flink keep their three-level catalog and only
  see `public`.
- `pg.schemas` is the registry of PostgreSQL-only schema names, with the
  creator and domain that own the schema. It makes an empty schema visible to
  every connection (dbt creates schemas before models) and lets a long-lived
  connection discover a peer-created schema through the refreshed catalog
  snapshot.
- `CREATE SCHEMA` / `DROP SCHEMA` are supported; `public` is implicit and
  cannot be dropped. Namespace readers have `USAGE`; only the schema owner or
  a domain administrator has `CREATE`/`DROP` (`has_schema_privilege` reports
  it). Explicit `GRANT/REVOKE ON SCHEMA` is not modeled. `DROP SCHEMA
  CASCADE`, `ALTER SCHEMA` and `COMMENT ON SCHEMA` are refused with `0A000`.
- DML keeps the resolved schema: the physical planner re-reads the target by
  `(namespace, pg_schema, name)`, and CTAS builds a qualified INSERT target.
- The catalog snapshot also carries `(schema, table)` names, so
  `pg_class`/`information_schema` listings see tables created by peers.
- `pg_class.relacl`/`relrowsecurity` and `pg_policy.polrelid` resolve by
  `(nspname, relname)`; `information_schema.views` uses the PostgreSQL
  `view_definition` column. Table comments live in
  `table_info.properties.comment`; column comments live in the Arrow field
  metadata `spark_comment`, so `COMMENT ON TABLE/COLUMN` and
  `col_description`/`obj_description` interoperate with Spark/Flink/Presto.
- dbt adapter: `generate_schema_name`, `create_schema`, `list_schemas` and
  `check_schema_exists` support custom schemas. The default naming convention
  is dbt's `<target schema>_<custom schema>`.
- Limits: unqualified names resolve through the session `search_path`
  (`pg_temp`, `pg_catalog`, then the listed schemas). `DROP SCHEMA CASCADE`
  is a follow-up. ACLs, grants and policies are keyed by
  `(namespace, pg_schema, table_name)`, so same-named public and custom tables
  have independent access rules.


## Target dbt features

| dbt feature | Statements | Current | Needed |
| --- | --- | --- | --- |
| `table` (adapter) | `CREATE TABLE` + `INSERT ... SELECT` + `DROP` | yes | none |
| `seed`, `incremental` (adapter) | `CREATE TABLE`, `INSERT`, `ON CONFLICT DO UPDATE`, `ADD COLUMN` | yes | none |
| `view` | `CREATE VIEW`, `ALTER TABLE ... RENAME`, `DROP VIEW` | yes | none |
| `snapshot` | `CREATE TABLE AS`, `CREATE TEMP TABLE AS`, `UPDATE ... FROM` | yes | none |
| `dbt test --store-failures` | `CREATE TABLE AS` or `CREATE VIEW` | yes | none |
| `dbt unit tests` | `CREATE TEMP TABLE AS` + temp column reflection | yes | none |
| `dbt docs generate` | `pg_class` / `pg_attribute` | yes | views in the catalog |

`ALTER TABLE ... RENAME` for **tables** remains out of scope. dbt
table-to-view or view-to-table materialization changes fail with a clear
adapter error.

## Views: `pg.views`

Views are persistent metadata rows, not LakeSoul tables. Add
`script/metadata-migrations/V4000001__release_4_1_0.sql` and mirror it in
`script/meta_init.sql`:

```sql
create schema if not exists pg;

create table if not exists pg.views
(
    view_id              text primary key,
    view_namespace       text not null references namespace(namespace) on delete cascade,
    view_schema          text not null default 'public',
    view_name            text not null,
    definition           text not null,
    table_schema         text not null,
    table_schema_arrow_ipc bytea,
    table_schema_arrow_ipc_json_hash text,
    domain               text not null default 'public',
    creator              text not null,
    created_at           timestamptz not null default now(),
    updated_at           timestamptz not null default now(),
    unique (view_namespace, view_schema, view_name)
);
```

- `view_schema` is fixed to `public` for now; the column keeps the door open
  for a later schema feature.
- `definition` stores the SELECT text; the schema columns store the output
  schema inferred when the view was created, so `pg_class`/`pg_attribute` can
  describe a view even if a base relation is currently absent.
- Add metadata client operations following the existing `DaoType` pattern:
  list, insert, update/replace, rename and delete.
- Extend `MetadataChangeSet` with view changes so a view created, replaced,
  renamed or dropped inside a transaction block is published by the same
  metadata transaction as table DDL. If that proves too invasive, apply the
  view changes after the main commit in a second metadata transaction and
  document the non-atomic mixed-DDL case.

### View DDL semantics

- `CREATE [OR REPLACE] VIEW` accepts a plain view only. `MATERIALIZED`,
  `TEMPORARY`, `WITH CHECK OPTION`, `SECURITY` and `WITH (...)` are refused
  with `0A000`.
- `DROP VIEW [IF EXISTS]`; `DROP TABLE` on a view and `DROP VIEW` on a table
  report `42809`.
- `ALTER TABLE view RENAME TO` updates `pg.views.view_name`; table rename is
  still refused.
- `CREATE VIEW` checks for a relation with the same name (table or view) and
  reports `42P07`.
- The SELECT is planned before the view is stored, so missing relations and
  base-table ACL failures surface when the view is created.
- `CREATE OR REPLACE VIEW` requires compatible output columns: same names and
  types, or new columns appended at the end; otherwise `42P16`.
- Views over views are supported. They are installed in creation order and
  lazily rebuilt when a connection first resolves a view it has not loaded.
- Read access follows the namespace visibility/domain check. Base-table ACLs
  are still enforced when the view is scanned (security-invoker semantics).
  Create, replace, rename and drop require namespace write.
- Dropping a base table does not cascade to dependent views; a later query
  fails until dbt rebuilds the view. This matches the rerunnable dbt model
  lifecycle and avoids blocking `--full-refresh`.

### Catalog and adapter

- `PgPublicSchema` keeps a view map and resolves views before/alongside
  LakeSoul tables. A view provider reports `TableType::View`, so
  `pg_class.relkind = 'v'` and `pg_attribute` lists its columns.
- `pg_views` is synthesized from the view catalog (`schemaname`, `viewname`,
  `viewowner`, `definition`); `pg_get_viewdef` supports the OID and text
  overloads. The adapter still lists relations through `pg_class`, which also
  keeps view columns available through `pg_attribute`.
- `pg_index`/`pg_indexes`/`pg_get_indexdef` are synthesized from the
  `{kind}_index_columns` declarations. The PostgreSQL name is stored in the
  declaration entry (`"name"`); declarations from Spark/Flink/Python have no
  name and are reported as `<table>_<column>_idx`. `pg_class` appends
  `relkind = 'i'` rows and sets `relhasindex` on the owning table; `DROP INDEX`
  and `REINDEX INDEX` resolve the same names. The adapter still returns empty
  from `get_show_indexes` because its macro uses array operators.
- Adapter changes:
  - `list_relations_without_caching` uses `pg_class`/`pg_namespace` and reports
    `view` for `relkind = 'v'`;
  - `get_catalog_relations` reports `VIEW` for views;
  - `create_view_as` and view rename no longer raise;
  - table rename and table/view materialization switches still raise a clear
    error.

## CTAS and temporary tables

### Permanent `CREATE TABLE AS`

- Infer the table schema from the SELECT's Arrow output schema.
- Reuse the `CREATE TABLE` path for warehouse/path/ACL/options; no primary key
  unless the CTAS carries the LakeSoul `WITH (primary_key = '...')` extension
  (added with snapshot support).
- Inside a transaction block the table definition is staged and the insert is
  staged; `COMMIT` publishes both atomically.
- Outside a block the table is created and then filled; a failed insert drops
  the new table on a best-effort basis. dbt's CTAS paths always run inside a
  block.
- Normalize column names like `CREATE TABLE`, reject duplicate or unsupported
  output types, and reject parameters in the CTAS query.

### Temporary tables: Parquet + `pg_temp`

Temporary tables are session-local relations backed by local Parquet files.
They do **not** write LakeSoul `table_info`, commits or ACL rows; they never
appear in another session or engine's catalog.

- `--temp-dir` (or `LAKESOUL_PG_TEMP_DIR`) selects the temp root; default is a
  directory under the system temp dir. Each connection gets a unique session
  directory; each temp table gets a unique subdirectory.
- `CREATE TEMP TABLE AS SELECT` executes the SELECT and writes Parquet files
  into the table directory. The Arrow schema is kept in memory.
- `CREATE TEMP TABLE name (columns...)` creates an empty Parquet table.
- `SELECT` scans the directory with DataFusion's Parquet listing table; an
  empty directory returns an empty result with the stored schema.
- `DROP TABLE` removes the directory and the session catalog entry.
- Scope for this phase is CTAS / SELECT / DROP only. `INSERT`, `UPDATE`,
  `DELETE` and `TRUNCATE` on temp tables are refused with `0A000`.
- `pg_temp` is a virtual schema in the connection catalog; unqualified names
  check the temp catalog before `public`, matching PostgreSQL's shadowing.
  `pg_class`/`pg_attribute` list temp tables under `pg_temp`.
- Cleanup:
  - full `ROLLBACK` removes temp tables created in the block and restores
    temp tables dropped in it (savepoint-level temp rollback may be a
    follow-up, documented);
  - disconnecting removes the session directory;
  - start-up sweeps stale session directories older than a retention window.
- Adapter `get_columns_in_relation` handles `relation.schema is none` by
  querying `pg_class` for the name under `pg_temp`.

## Snapshot support

### Snapshot target primary key

dbt creates a snapshot target with `CREATE TABLE AS`, which has no primary
key; LakeSoul's `UPDATE` requires a primary-key table.

The adapter detects `model.resource_type == 'snapshot'` in
`create_table_as` and emits:

```sql
create table <target>
with (primary_key = 'dbt_scd_id')
as ( <snapshot build sql> );
```

The server CTAS path accepts the LakeSoul extension `WITH
(primary_key = 'column')`, validates that the column exists, marks it
non-nullable and creates the table with that primary key. Existing snapshot
tables need one `--full-refresh`.

The column name follows `snapshot_table_column_names.dbt_scd_id` when the
snapshot config overrides the default.

### `UPDATE ... FROM`

dbt's snapshot merge is a single-source `UPDATE ... FROM` with equality join
conditions. The server rewrites this restricted shape before planning:

- reject multiple FROM items, joins, and `RETURNING` from this path;
- replace source-column assignments with correlated scalar subqueries over the
  source, filtered by the join conditions;
- add `EXISTS (...)` for the source filter to the outer WHERE, keeping the
  target predicates;
- reject shapes that do not match this pattern with `0A000`.

The planner accepts a correlated scalar subquery only when it is aggregated
(or its inner relation proves uniqueness, which a temp staging table cannot).
The rewrite therefore assigns `max(<source value>)`: dbt stages one row per
`dbt_scd_id`, so the aggregate sees exactly that value. The assignment and the
`EXISTS` share the join conditions; the source filter runs in both.

### Column widening

dbt snapshots call `expand_target_column_types`; the default macro drops and
renames columns, which LakeSoul does not support. The adapter adds
`lakesoul__alter_column_type`:

```sql
alter table <relation> alter column <column> type <new_type>
```

LakeSoul's `ALTER COLUMN TYPE` supports lossless widening.

## Delivery

| PR | Content | Acceptance |
| --- | --- | --- |
| PR1 | permanent CTAS, Parquet temp tables + `pg_temp`, temp column reflection, `store_failures` / unit tests | `dbt test --store-failures` and unit tests pass |
| PR2 | `pg.views` migration, view DDL/catalog/transaction, adapter view materialization and catalog | two consecutive `dbt run`s with views; `docs generate` shows views |
| PR3 | snapshot CTAS primary key, `UPDATE ... FROM` rewrite, `alter_column_type`, snapshot integration test | snapshot runs twice with correct history; merged in #1417 |
| PR4 | `pg_schema`, schema registry, custom-schema DDL/DML, adapter custom schemas | `dbt` integration passes with a non-public target schema and 2 threads |
| PR5 | optional server-backed dbt CI and remaining adapter refinements | adapter CI runs the integration project against `postgres-lakesoul` |

## Boundaries

- No cross-namespace models; one database per connection.
- Non-public schemas are PG-only and invisible to Spark/Flink.
- `search_path` resolves tables, views and indexes; types, functions and
  operators are still schema-qualified.
- ACLs, grants and policies are resolved by `(namespace, pg_schema, table_name)`;
  same-named public and custom relations are independent.
- No materialized views.
- `DROP SCHEMA CASCADE` is not implemented; a non-empty schema must be emptied
  first.
- No table rename; table/view materialization switches fail clearly.
- View ACL is namespace-level; base-table ACLs still apply at scan time.
- `pg_views`/`pg_get_viewdef` are available; dbt still lists relations through
  `pg_class`.
- `pg_index`/`pg_indexes`/`pg_get_indexdef` are available; dbt's
  `get_show_indexes` macro remains empty (array operators), but the catalog can
  be queried directly.
- Temp tables use local disk; capacity and stale-directory cleanup are
  operational concerns.
- `sql_header` with test/snapshot CTAS is not supported.
- Existing deployments must apply the `V4000001` migration.
