---
sidebar_position: 6
---

# ADBC (Arrow Database Connectivity)

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The [ADBC PostgreSQL driver](https://arrow.apache.org/adbc/current/driver/postgresql.html)
is a libpq-based Arrow client. It does not issue ordinary row-by-row `SELECT`
results by default:

- **read**: `COPY (<query>) TO STDOUT (FORMAT binary)`
- **write**: `adbc_ingest` / `COPY <table> (<columns>) FROM STDIN (FORMAT binary)`
- **transaction**: ADBC opens a transaction before a statement and publishes it
  on `commit()`

The front end supports binary COPY in both directions for flat scalar columns
and one-dimensional arrays. Binary export uses the same Arrow encoder as the
PostgreSQL result path, so `uuid`, `jsonb`, `money`, `numeric`, dates/timestamps
and arrays keep their PostgreSQL representation. Catalog metadata
(`adbc_get_objects`, `adbc_get_table_schema`, `adbc_get_statistics`) is
answered from `pg_catalog` and the table provider.

## Connection

```python
import adbc_driver_postgresql.dbapi as adbc

connection = adbc.connect(
    "postgresql://USER:PASSWORD@HOST:5432/default?sslmode=require"
)
```

The driver uses `libpq`; the Python wheel needs the system libpq (the
repository's PostgreSQL client package provides it). Use `sslmode=require` for
the standard TLS test server.

## Read

```python
with connection.cursor() as cursor:
    cursor.execute("SELECT id, name, amount FROM orders ORDER BY id")
    table = cursor.fetch_arrow_table()
```

With `use_copy` enabled (the default), ADBC prepares the query, describes the
result types, then runs `COPY (SELECT ...) TO STDOUT (FORMAT binary)`. The
server streams the PGCOPY header, one `CopyData` row per result row and the
trailer. An empty result is a header plus trailer.

| Read path | Status |
| --- | --- |
| Default binary `COPY` | Certified |
| Flat scalar, `numeric`, `uuid`, `jsonb`, date/time/timestamp | Certified |
| One-dimensional arrays | Certified |
| `use_copy=disabled` (binary extended-result fallback) | Certified |

## Write

```python
import pyarrow as pa

data = pa.table({
    "id": pa.array([1, 2], pa.int64()),
    "name": pa.array(["one", "two"], pa.string()),
})

with connection.cursor() as cursor:
    cursor.adbc_ingest("orders", data, mode="create")
connection.commit()
```

`adbc_ingest` modes `create`, `append`, `replace` and `create_append` are
certified for flat scalar columns. ADBC appends inside a transaction, so
`connection.commit()` publishes the rows. Arrays, `uuid` and `jsonb` ingest is
certified with `mode="append"` to a pre-created table; ADBC sends PostgreSQL's
binary array layout and the server decodes each element with the scalar rules
(including the `jsonb` version byte).

ADBC creates a table from the Arrow schema. Arrow `Decimal` maps to an
unbounded PostgreSQL `numeric`; LakeSoul currently rejects `NUMERIC` without a
precision. Use a pre-created `NUMERIC(p,s)` table with `mode="append"` for
decimal data, or wait for the DDL policy decision.

| Write path | Status |
| --- | --- |
| `mode="create"` / `"create_append"` / `"replace"` | Certified for flat scalar |
| `mode="append"` to an existing flat table | Certified |
| Decimal append to `NUMERIC(p,s)` | Certified |
| Array append (`text[]`, `bigint[]`, `numeric[]`, `uuid[]`, `jsonb[]`) | Certified, one-dimensional |
| `adbc_get_objects` | Certified: catalogs/schemas/tables/columns/primary keys |
| `adbc_get_table_schema` | Certified |
| `adbc_get_statistics` | Empty stream: LakeSoul has no `ANALYZE` |

## Verified baseline

- `adbc-driver-postgresql` **1.13.0**, `pyarrow`, real Python ADBC DBAPI.
- Read with the default binary COPY path: flat scalars, `numeric`, `uuid`,
  `jsonb`, one-dimensional arrays, NULLs, empty results and a parameterized
  query.
- Write: `adbc_ingest` create/append/replace/create_append, decimal append,
  array/`uuid`/`jsonb` append and transaction rollback.
- Metadata: `adbc_get_objects` (including the primary-key constraint),
  `adbc_get_table_schema`, `adbc_get_statistics` and `adbc_get_table_types`.
- Read fallback: `use_copy=false` through the extended binary result.
- Test:
  [`client-compat/integrations/adbc/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/adbc/test.sh)
- CI job: `client-compat` / `integration-compat`.

## Common issues

| Symptom | Cause |
| --- | --- |
| `Failed to prepare query ... ?` | The ADBC driver sends PostgreSQL-native `$1` placeholders, not DBAPI `?`; use `$1`, `$2`. |
| `Failed to execute COPY ... missing end-of-data marker` | Older server build required the optional binary trailer; current server accepts `CopyDone` at a complete row boundary. |
| `Column ... does not exist in target table` | ADBC append resolves `"schema" . "table"`; the current `parse_ident` shim trims that whitespace. |
| `numeric` DDL error on `mode="create"` | Arrow Decimal becomes unbounded `numeric`; pre-create `NUMERIC(p,s)` and use append. |
| Array of `jsonb` fails on ingest | The Arrow field must use the canonical `arrow.json` extension (`pa.json_()`); a plain string list is not tagged as JSON. |
| Multidimensional array is rejected | LakeSoul stores one-dimensional Arrow lists; PostgreSQL arrays with `ndim > 1` or a lower bound other than 1 return `0A000`. |
| `adbc_get_statistics` returns no rows | LakeSoul does not implement `ANALYZE`/`pg_stats`; the call succeeds with an empty statistics list. |
