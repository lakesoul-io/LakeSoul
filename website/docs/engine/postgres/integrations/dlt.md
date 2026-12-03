---
sidebar_position: 3
---

# dlt

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

[dlt](https://dlthub.com/) is a Python ELT library. The Postgres destination
loads normalized files with `INSERT ... VALUES` or with
`COPY ... FROM STDIN WITH (FORMAT CSV, ...)`.

## Configuration

```python
import dlt
from dlt.destinations import postgres

pipeline = dlt.pipeline(
    pipeline_name="orders",
    dataset_name="public",  # or a PostgreSQL-only schema such as "marts"
    destination=postgres(
        credentials="postgresql://USER:PASSWORD@HOST:5432/default?sslmode=require",
        # The wire front end refuses DDL in a multi-statement simple-query
        # batch. dlt must send its schema update one statement at a time.
        supports_multiple_statements=False,
        # General CREATE INDEX is outside the supported index surface.
        create_indexes=False,
    ),
)

pipeline.run(
    [{"id": 1, "amount": 42.0}],
    table_name="orders",
    write_disposition="append",
    loader_file_format="insert_values",
)
```

`dataset_name` maps to a PostgreSQL schema inside the connected LakeSoul
namespace. `public` is the shared Spark/Flink layer; any other name is a
PostgreSQL-only schema. dlt also creates its own `_dlt_loads`, `_dlt_version`
and `_dlt_pipeline_state` tables in the chosen schema.

## Write behaviour

| Mode | Status | Implementation |
| --- | --- | --- |
| `append`, `insert_values` | Certified | Batched `INSERT ... VALUES` |
| `append`, `csv` | Certified | `COPY ... FROM STDIN WITH (FORMAT CSV, FORCE_NULL (...))` |
| `replace` (default strategy) | Certified | Replaces the table contents with the new load |
| `merge` / upsert | **Blocked** | dlt emits `MERGE INTO` and stages rows in staging/temporary tables |
| `insert-from-staging` / `staging-optimized` replace | **Blocked** | Needs staging tables plus `INSERT` support; temporary tables are CTAS/SELECT/DROP only |

`merge` is not a configuration detail: dlt's Postgres destination uses
`MERGE INTO` for upsert and creates staging tables for several merge strategies.
The front end does not implement `MERGE`; temporary tables exist but only
support CTAS, SELECT and DROP, not the `INSERT` dlt's staging path needs, so a
merge pipeline must use `append`/`replace` or perform the merge outside
LakeSoul.

## Required dlt settings

- `supports_multiple_statements=False`: dlt normally sends the whole schema
  update as one simple-query message. The front end refuses DDL in a
  multi-statement batch because those statements do not share one transaction.
  The capability makes dlt execute each DDL statement separately.
- `create_indexes=False`: dlt otherwise creates a `UNIQUE` index for hints;
  general btree/unique index creation is outside the supported index surface.

## Verified baseline

- dlt **1.32.0** with the `postgres` extra, real pipeline.
- Append with the `insert_values` loader, append with the CSV/COPY loader, and
  `write_disposition="replace"`; rows are read back with psycopg2.
- Custom dataset schema (`dataset_name="marts"`) with append, CSV/COPY and
  replace. `public` remains the Spark/Flink-visible layer.
- Test:
  [`client-compat/integrations/dlt/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/dlt/test.sh)
- CI job: `client-compat` / `integration-compat`.

## Common issues

| Symptom | Cause |
| --- | --- |
| `LakeSoul DDL cannot be combined with other statements` | `supports_multiple_statements` is still `True`; set it to `False` on the destination. |
| `COPY option FORCE_NULL` unsupported | Older server build; the current server implements CSV `FORCE_NULL`. |
| `MERGE`/`CREATE TEMPORARY TABLE` error | `write_disposition="merge"` or a staging replace strategy; use append/replace. |
| dlt state points at a deleted warehouse file | A previous run used a different warehouse and left `_dlt_*` metadata; drop those tables or use a fresh namespace. |
