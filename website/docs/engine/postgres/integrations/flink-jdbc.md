---
sidebar_position: 5
---

# Flink JDBC

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

Apache Flink's JDBC connector writes table rows through the DataStream or
Table API. Its PostgreSQL dialect generates:

```sql
-- append
INSERT INTO "flink_append" ("id", "val") VALUES (?, ?)
-- upsert (sink has a primary key)
INSERT INTO "flink_upsert" ("id", "val") VALUES (?, ?)
ON CONFLICT ("id") DO UPDATE SET "val" = EXCLUDED."val"
-- delete
DELETE FROM "flink_upsert" WHERE "id" = ?
```

## Configuration

```sql
CREATE TABLE orders_sink (
  id BIGINT NOT NULL,
  amount DOUBLE,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://HOST:5432/default?sslmode=require',
  'table-name' = 'orders',
  'username' = 'USER',
  'password' = 'PASSWORD',
  'driver' = 'org.postgresql.Driver',
  'sink.buffer-flush.max-rows' = '1000',
  'sink.buffer-flush.interval' = '1s'
);
```

The Flink DDL is local to the Flink catalog; the target table must already
exist in LakeSoul. Flink does not create or alter the target table through this
sink.

A changelog stream with `RowKind.UPDATE_AFTER`/`DELETE` and a primary key in
the sink DDL selects the connector's upsert and delete executors. An
insert-only stream without a primary key uses the plain `INSERT` path.

## Write behaviour

| Path | Status | SQL |
| --- | --- | --- |
| Append (no sink primary key) | Certified | `INSERT ... VALUES` |
| Upsert (sink primary key + changelog) | Certified | `INSERT ... ON CONFLICT (...) DO UPDATE SET ...` |
| Delete (changelog `DELETE`) | Certified | `DELETE ... WHERE pk = ?` |
| Exactly-once / XA | Not in the baseline | The connector's XA path is not exercised |

`id` must be declared `NOT NULL` in the Flink schema; Flink rejects a nullable
primary-key column before planning the sink.

## Verified baseline

- Flink **1.20.5**, `flink-connector-jdbc` **3.4.0-1.20**,
  `flink-connector-jdbc-postgres` **3.4.0-1.20**, JDK 11.
- A local MiniCluster runs a changelog (insert, update, delete) into a
  primary-key table, then an append-only insert into a second table; the test
  reads both tables back with JDBC.
- Test:
  [`client-compat/integrations/flink-jdbc/test.sh`](https://github.com/lakesoul-io/LakeSoul/blob/main/rust/postgres-lakesoul/client-compat/integrations/flink-jdbc/test.sh)
- CI job: `client-compat` / `integration-compat`.

## Common issues

| Symptom | Cause |
| --- | --- |
| `Invalid primary key ... Column ... is nullable` | Declare the key `NOT NULL` in the Flink schema. |
| Job cannot start / missing `ExecutionConfig` | Run the connector in a plain JVM; Maven's `exec:java` plugin classloader is not the Flink user-code classloader. |
| `relation ... does not exist` | The target table is not created; Flink's JDBC sink does not run DDL. |
| No `ON CONFLICT` in the plan | The sink table has no primary key, or the input is insert-only. |
