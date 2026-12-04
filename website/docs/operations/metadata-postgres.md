---
sidebar_position: 1
---

# Setup LakeSoul Meta DB

<!--
SPDX-FileCopyrightText: 2023 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul use `LAKESOUL_HOME` (case insensitive) environment variable or `lakesoul_home` JVM property (case sensitive) to locate config file. The config file consists of required LakeSoul configs such as Postgres's connection info. An example property file is like the following:
```ini
lakesoul.pg.driver=com.lakesoul.shaded.org.postgresql.Driver
lakesoul.pg.url=jdbc:postgresql://localhost:5432/lakesoul_test?stringtype=unspecified
lakesoul.pg.username=lakesoul_test
lakesoul.pg.password=lakesoul_test
```
The above values are also the default values. So if you followed the quick start guide to start a PostgreSQL instance for local testing, you dont't have to set these configs manually.

In production, change the connection url, username and password according to your deployment.

If the property file cannot be read, `LAKESOUL_PG_DRIVER`, `LAKESOUL_PG_URL`, `LAKESOUL_PG_USERNAME` and `LAKESOUL_PG_PASSWORD` environment variables will be used to set corresponding values.

If the configurations cannot be found through environment variables, the JVM Property values of `lakesoul.pg.dirver`, `lakesoul.pg.url`, `lakesoul.pg.username` and `lakesoul.pg.password` will be searched respectively. If a configuration item is not configured, its default value is used.

:::caution
Version 2.0.1 and before only supports `lakesoul_home` env (in lower case) to locate the property file.
:::

:::caution
Since 2.1.0, the Spark and Flink jars already include all their dependencies via maven shade plugin. And the PG driver class name should become `com.lakesoul.shaded.org.postgresql.Driver`. And before 2.0.1 (included), the driver class name was `org.postgresql.Driver`.
:::

Then create LakeSoul meta tables:
```bash
PGPASSWORD=lakesoul_test psql -h localhost -p 5432 -U lakesoul_test -f script/meta_init.sql
```
`meta_init.sql` is located under `script` dir in the source code. It creates
the complete metadata schema for a new deployment: the core LakeSoul tables,
snapshots and tags, the secondary-index catalog, subscriptions, federation,
and the IVM and detached-query job tables.

For an existing deployment, do not recreate the database. Apply the metadata
migrations instead:

```bash
python3 script/metadata_migrate.py migrate \
  --database-url postgresql://lakesoul_test@localhost:5432/lakesoul_test
```

Use `status` to list applied and pending versions and `check` to verify that
the schema is current. Migrations live in `script/metadata-migrations/` and are
applied in version order.

4.1 has not shipped, so every post-4.0 metadata change is folded into
`V4000001__release_4_1_0.sql`, including `table_info.pg_schema`, the
PostgreSQL schema registry (`pg.schemas`, with each schema's `creator` and
`domain`) and `pg.views`. Existing schemas adopt the namespace creator/domain
during the upgrade. Fresh deployments get the same objects from
`script/meta_init.sql`. After 4.1 ships, add new versioned files instead of
editing `V4000001`.
