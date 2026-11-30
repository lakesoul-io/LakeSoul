---
sidebar_position: 4
---

# Apache SeaTunnel

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

[Apache SeaTunnel](https://seatunnel.apache.org/) is a data-integration engine.
Its JDBC sink generates SQL from the upstream schema and row kind; for
PostgreSQL the upsert form is:

```sql
INSERT INTO "public"."orders" ("id", "amount")
VALUES (?, ?)
ON CONFLICT ("id") DO UPDATE SET "amount" = EXCLUDED."amount"
```

## Configuration

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    schema = { fields { id = "bigint", val = "string" } }
    rows = [
      { kind = INSERT, fields = [1, "one"] },
      { kind = INSERT, fields = [2, "two"] }
    ]
  }
}

sink {
  Jdbc {
    plugin_input = "fake"
    driver = "org.postgresql.Driver"
    url = "jdbc:postgresql://HOST:5432/default?sslmode=require"
    username = "USER"
    password = "PASSWORD"
    generate_sink_sql = true
    database = "default"
    table = "public.orders"
    primary_keys = ["id"]
    schema_save_mode = "IGNORE"
    data_save_mode = "APPEND_DATA"
    enable_upsert = true
    batch_size = 2
  }
}
```

`database` is the PostgreSQL database (it also feeds the JDBC URL), while
`table` carries the schema and table (`public.orders`). Do not set `database`
to `public`; SeaTunnel would try to connect to a database named `public`.

The target table must exist. `schema_save_mode = "IGNORE"` keeps SeaTunnel from
issuing DDL; `data_save_mode = "APPEND_DATA"` preserves existing rows.

## Write behaviour

| Mode | Status | SQL |
| --- | --- | --- |
| Generated append (`generate_sink_sql=true`, no `primary_keys`) | Certified | `INSERT ... VALUES` |
| Generated upsert (`primary_keys` + `enable_upsert=true`) | Certified | `INSERT ... ON CONFLICT (...) DO UPDATE SET ... = EXCLUDED....` |
| `data_save_mode = "DROP_DATA"` | Not in the baseline | SeaTunnel would truncate/clear the target |
| `use_copy_statement = true` | Not in the baseline | SeaTunnel's pgjdbc `CopyManager` path |
| `is_exactly_once = true` | Not supported | Requires XA transactions; leave it false |

SeaTunnel probes JDBC index metadata while resolving the target table. LakeSoul
exposes primary keys but no secondary indexes, so 2.3.13 logs a non-fatal
`_pg_expandarray` warning during that probe. Set `primary_keys` explicitly so
the generated SQL does not depend on that probe.

## Verified baseline

- SeaTunnel **2.3.13**, local Zeta engine (`-m local`), JDK 11.
- Append and upsert jobs with explicit `FakeSource` rows; the upsert job runs
  twice, updating one key and inserting another; rows are read back with psql.
- Test:
  [`client-compat/integrations/seatunnel/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/seatunnel/test.sh)
- CI job: `client-compat` / `integration-compat`.

## Common issues

| Symptom | Cause |
| --- | --- |
| `schema "default" does not exist` | `database` is not the PostgreSQL database; use the database from the JDBC URL. |
| `database "public" does not exist` | `database` was set to the schema name; put the schema in `table` instead. |
| Generated SQL has no `ON CONFLICT` | `primary_keys` is missing or `enable_upsert` is false. |
| `_pg_expandarray` warning | SeaTunnel's optional index probe; harmless when `primary_keys` is explicit. |
