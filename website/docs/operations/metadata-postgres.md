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

## Direct metadata database clients

A client that connects to the metadata database directly is subject to the
table ACL on the rows behind time travel, snapshots, tags and secondary
indexes: `table_snapshot`, `snapshot_commit`, `table_snapshot_tag`,
`index_shard`, `index_commit`, `index_lease`, `index_read_lease` and
`index_drop` are visible only while `lakesoul_table_privilege` returns `ro` or
`rw`, and writes require `rw`. A reader may still take and release an index read
lease. The PostgreSQL front-end rows in `pg.views` and `pg.schemas` follow the
namespace privilege, so a direct client sees only the views and schemas of
namespaces it can read. The compaction discard queue follows the same rule: a
client sees a row only while it can read the queue row's table, and may enqueue
a file only under a table it can write. The grant directories themselves are
not a cross-domain directory either: `table_acl` and `namespace_acl` rows are
visible only for tables and namespaces the caller can see, and `domain_admin`
is limited to the caller's own and public domains. The pg-wire service uses a
privileged metadata connection and is not limited by these policies.

The service-only schemas are covered as well: federation servers and foreign
tables follow their domain (public objects are readable by everyone), user
mappings are visible only to their own user or a space administrator, detached
jobs are private to their submitter and to space administrators of the job's
domain, IVM internals require write access to the materialized view's target
table, and a subscription is visible only while the caller can write every
target table.
