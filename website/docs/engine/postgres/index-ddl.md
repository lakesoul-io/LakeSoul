---
sidebar_position: 2.5
sidebar_label: Vector & text index DDL
---

# Vector and text index DDL

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul vector and text indexes are declared on the table and maintained as
derived objects. The PostgreSQL endpoint exposes the declarations through
ordinary DDL, so a table can be created, indexed and searched without leaving
`psql` or a PostgreSQL driver. Python and Spark use the same table properties;
see [Vector search API](../vector-search/api.md) and
[Full-text search](../full-text-search/overview.md) for those APIs.

An index is a relation in its table's schema. `CREATE INDEX` puts the index in
the schema of the table; `DROP INDEX` and `REINDEX INDEX` resolve an unqualified
index name through the session `search_path`. See
[Catalog and schemas](catalog.md).

## Create a table

A vector index needs a primary key and a vector column. A text index needs a
primary key and a text column. Declare the indexes in the same `CREATE TABLE`:

```sql
CREATE TABLE docs (
  id        bigint primary key,
  body      text,
  embedding vector(8)
) WITH (
  vector_index_columns = '[{"column":"embedding","dim":8}]',
  text_index_columns   = '[{"column":"body"}]'
);
```

`vector(n)` is stored as `FixedSizeList(Float32, n)` with the `pg.vector`
marker; a bare `vector` is a variable-length `List(Float32)`. A vector index
needs a dimension, so use `vector(n)` or pass `dim` in the declaration/property.
`vector_index_columns` and `text_index_columns` are JSON arrays, so several
columns can be declared at once.

The same properties are understood by every LakeSoul engine. In Python they are
written by `vector_index=` / `text_index=` and `properties`, and in DataFusion
SQL by the `vector_index_columns` / `text_index_columns` options.

### Table options

| Option | Values | Meaning |
| --- | --- | --- |
| `vector_index_columns` | JSON array | Vector index declarations, e.g. `'[{"column":"embedding","dim":8}]'` |
| `text_index_columns` | JSON array | Text index declarations, e.g. `'[{"column":"body"}]'` |
| `index_maintenance` | `deferred`, `off` | `deferred` commits data only and leaves index builds to the background runner (default); `off` disables automatic maintenance |

`index_maintenance` defaults to `deferred`: writes commit data only, and the
unified background runner catches up pending text and vector shards. `off` is
the only automatic-maintenance opt-out.

### Insert vectors

`INSERT ... VALUES` accepts the pgvector text form for a vector column, either
bare or cast:

```sql
INSERT INTO docs VALUES
  (1, 'apple banana', '[1,0,0,0,0,0,0,0]'),
  (2, 'banana cherry', '[0,1,0,0,0,0,0,0]'::vector(8));
```

## Create an index on an existing table

```sql
CREATE INDEX docs_embedding_idx ON docs USING hnsw (embedding)
  WITH (m = 16, ef_construction = 64);

CREATE INDEX docs_body_idx ON docs USING gin (body);
```

- LakeSoul has one vector-index implementation, so `USING hnsw` and
  `USING ivfflat` are accepted and normalized to it. `WITH (lists = ..., m =
  ..., ef_construction = ...)` is accepted for compatibility and ignored.
- `USING gin` declares a text index. A text index also accepts the
  full-text spellings `USING bm25` / `USING text`.
- An operator class `vector_l2_ops` / `vector_ip_ops` selects L2 / inner
  product. `vector_cosine_ops` is refused because the index supports only L2
  and IP.
- One column per statement is supported, without expressions, `INCLUDE` or a
  partial `WHERE`.
- Index names are accepted for client compatibility but not stored. LakeSoul
  identifies an index by `(table, column)`, so `DROP INDEX name` and
  `REINDEX INDEX name` are not available. Use
  `lakesoul_drop_vector_index` to drop a vector index.
- On a table with `index_maintenance = 'deferred'`, `CREATE INDEX` stores the
  declaration and the background runner builds it. On a table with the default
  (no property) or `off`, the explicit `CREATE INDEX` statement builds the index
  over existing rows before returning.

`CREATE INDEX` infers the kind from the column when `USING` is omitted:
a float-list column declares a vector index and a `text` column declares a text
index. Any other type asks for an explicit method.

## Change declarations

```sql
ALTER TABLE docs SET (index_maintenance = 'deferred');
ALTER TABLE docs SET (vector_index_columns =
  '[{"column":"embedding","dim":8}]');
ALTER TABLE docs SET (text_index_columns = '[{"column":"body"}]');
ALTER TABLE docs RESET (index_maintenance);
```

`ALTER TABLE ... SET` only declares or replaces index properties; it does not
build them. `REINDEX TABLE` builds them. `SET (vector_index_columns = '[]')`
and `RESET (vector_index_columns)` are refused: removing a declaration through
`ALTER TABLE` would leave index files behind. Use
`lakesoul_drop_vector_index` instead.

## Build and rebuild

```sql
REINDEX TABLE docs;
SELECT lakesoul_rebuild_index('docs', 'all');  -- all | vector | text
```

`REINDEX TABLE` rebuilds every declared index of the table from all active data
files. `lakesoul_rebuild_index` is the SQL function form; its kind argument is
`all`, `vector` or `text`. Under `--rbac`, both `lakesoul_rebuild_index` and
`lakesoul_drop_vector_index` require the table owner or a space administrator,
even though they are invoked as `SELECT` functions.

## Background index maintenance

Text and vector indexes are maintained automatically by one unified process:
writes commit data files only, and the worker publishes verified source proofs,
performs text catch-up, bounded same-generation consolidation, ratio retraining
and automatic GC. `index_maintenance = 'off'` is the only table-level automatic
maintenance opt-out; the default and `deferred` both defer text and vector
catch-up to the worker. Explicit `REINDEX TABLE`, `lakesoul_rebuild_index`, and
`CREATE INDEX` on a non-deferred table remain synchronous maintenance entry
points; they are not part of the upsert/compaction write path.

- `lakesoul pg_endpoint --index-maintenance-executor local` starts and supervises
  one `lakesoul index_maintenance` child. This is the all-in-one default.
- `--index-maintenance-executor external` leaves it to a separate Deployment.
  The Helm chart's `indexMaintenance.mode=runner` runs
  `lakesoul index_maintenance`; `coordinator` uses the local child, and `off`
  disables background index maintenance.
- Vector work is coordinated through the durable `maintenance_queue`; text
  catch-up uses the durable per-column `public.text_maintenance_queue` (added by
  the 4.1 metadata migration, `V4000001`). On a database where that table is not
  yet installed, the new binary falls back to the legacy deferred scan; while
  the table exists, each text runner pass also holds the shared
  `maintenance.lease`, so several coordinators/runners and any old-version
  runner do not duplicate work.

To run the unified worker yourself, start one or more
`lakesoul index_maintenance` processes with the same metadata and object-store
environment as the endpoint:

```bash
lakesoul index_maintenance --object-store-options /etc/lakesoul/object-store.json
```

A newly declared vector index starts unavailable. Until the worker (or an
explicit build) publishes a verified source proof, the planner keeps the exact
ordered scan instead of requesting the proof-gated index-only path. If a build
fails, the declaration stays unavailable and the exact scan keeps answering (or
the candidate/exact path uses an existing coverage-only index). Text search on a
not-yet-built declaration is still correct: queries fall back to exact scan or
the pending-tail hybrid until the worker has built the index.

The lease table is created by `script/meta_init.sql`.

### Rolling upgrades

- Old binaries ignore `public.text_maintenance_queue` and keep their legacy
  deferred scan plus `maintenance.lease`; new binaries on a database without the
  new table fall back to the same scan, so the worker can be started before or
  after the metadata migration.
- Old text workers select only tables that explicitly carry
  `index_maintenance = 'deferred'`. During a mixed-version window where old
  workers must catch up new writes, set that property explicitly on the table;
  declarations that omit it (the default) or carry historical values are caught
  up by the new worker. Deploy the new `lakesoul index_maintenance` runner
  together with the new writers.

## Refused forms

These are refused with SQLSTATE `0A000`:

- `CREATE INDEX ... USING btree/hash/gist/brin`
- multi-column, expression, `INCLUDE` and partial (`WHERE`) indexes
- `UNIQUE` indexes
- `CREATE INDEX ... USING hnsw` with a cosine operator class
- `DROP INDEX` and `REINDEX INDEX/SCHEMA/DATABASE`
- removing a vector declaration with `ALTER TABLE ... SET ... '[]'` or `RESET`

`DROP INDEX` is not the vector drop path. Use:

```sql
SELECT lakesoul_drop_vector_index(
  'docs',      -- table
  'default',   -- namespace
  'embedding', -- column
  false,       -- keep_declaration
  true,        -- purge_files
  0.0,         -- grace seconds
  true,        -- wait_for_cleanup
  false        -- dry_run
);
```

## See also

- [Catalog and schemas](catalog.md) — database, schema and `search_path` resolution.
- [PostgreSQL DDL](ddl.md) — ordinary table and column DDL.
- [Vector search API](../vector-search/api.md) — Python, SQL and pgwire search.
- [Full-text search](../full-text-search/overview.md) — text index and BM25 API.
- [Vector search quick start](../vector-search/quickstart.md).
