---
sidebar_position: 2
---

# Quick start: the PostgreSQL endpoint

<!--
SPDX-FileCopyrightText: 2023 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page starts the LakeSoul engine, exposes it over the PostgreSQL wire
protocol, and runs a first `CREATE TABLE` / `INSERT` / `SELECT` from `psql`.
There are two paths: a one-container quick start, and a manual deployment with
separate metadata and endpoint containers.

## One-container quick start

The all-in-one image contains PostgreSQL metadata, one distributed worker and
the coordinator:

```bash
docker run -d --name lakesoul-all-in-one \
  --restart unless-stopped \
  -p 127.0.0.1:5433:5433 \
  -v "$PWD/warehouse:/warehouse" \
  -v "$PWD/pgdata:/var/lib/postgresql/data" \
  ghcr.io/lakesoul-io/lakesoul-all-in-one:latest

psql "postgresql://lakesoul:lakesoul@127.0.0.1:5433/default"
```

The warehouse is `./warehouse` and the metadata data directory is `./pgdata`.
Add `-v "$PWD/scratch:/var/scratch"` if you want spill and temporary files
outside the container. On ARM hosts, add `--platform linux/amd64` to the
command. Replace `:latest` with a version tag to pin a release, or use
`:dev-latest` / `:dev-<short-sha>` for development images. See
[`docker/lakesoul-all-in-one`](https://github.com/lakesoul-io/LakeSoul/tree/main/docker/lakesoul-all-in-one)
for configuration and caveats.

## Manual deployment

The manual path runs the metadata PostgreSQL and the endpoint as separate
containers.

### Prerequisites

- Docker with the `docker` CLI.
- `psql` on the machine where you connect.
- A checkout of this repository for `script/meta_init.sql`.
- Optional: credentials for an S3-compatible object store.

### 1. Start the metadata database

Create a Docker network once (skip this if it already exists):

```bash
docker network create lakesoul
```

LakeSoul stores table and commit metadata in PostgreSQL. This database is **not**
the endpoint users connect to; it is the metadata store.

```bash
docker run -d --name lakesoul-pg --network lakesoul -p 5432:5432 \
  -e POSTGRES_USER=lakesoul_test \
  -e POSTGRES_PASSWORD=lakesoul_test \
  -e POSTGRES_DB=lakesoul_test \
  postgres:18

docker cp script/meta_init.sql lakesoul-pg:/
docker exec -i lakesoul-pg sh -c \
  "PGPASSWORD=lakesoul_test psql -U lakesoul_test -f meta_init.sql"
```

The schema creates the `default` namespace. If you already have a PostgreSQL
instance, run `script/meta_init.sql` against it and point the endpoint's
`LAKESOUL_PG_URL` at that database instead.

### 2. Start the endpoint

Create the local warehouse directory first:

```bash
mkdir -p warehouse
```

The `ghcr.io/lakesoul-io/lakesoul` image contains the `lakesoul` executable
(endpoint, worker, subscriber and runners). It starts `lakesoul pg_endpoint` by
default and executes locally unless workers are configured.

```bash
docker run -d --name lakesoul-endpoint --network lakesoul \
  --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:5433:5433 \
  -e LAKESOUL_PG_URL='jdbc:postgresql://lakesoul-pg:5432/lakesoul_test?stringtype=unspecified' \
  -e LAKESOUL_PG_USERNAME=lakesoul_test \
  -e LAKESOUL_PG_PASSWORD=lakesoul_test \
  -v "$PWD/warehouse:/warehouse" \
  ghcr.io/lakesoul-io/lakesoul:latest \
  --bind 0.0.0.0 --port 5433 --warehouse-prefix file:///warehouse
```

The endpoint is published at `127.0.0.1:5433`; the local warehouse is
`./warehouse`. The command runs as your host user so the bind mount is
writable; Kubernetes runs the same image as `65534`. Override the
`LAKESOUL_PG_*` variables when your metadata database is elsewhere.
`--warehouse-prefix` is required for `CREATE TABLE`: it is the location new
table data is written to, either a local path (`file:///...`) or an object store
prefix (`s3://bucket/warehouse`). For distributed execution, start the worker
role with `--entrypoint /app/lakesoul` and pass `worker ...` as the container
command, with the same `--user` and warehouse volume, then restart the
endpoint with `--distributed-workers http://lakesoul-worker:50051`. Use `:dev-latest` instead of `:latest` for the
daily development image.

### 3. Connect

In PostgreSQL, a database maps to a LakeSoul namespace. The quick start uses the
`default` namespace created by `meta_init.sql`:

```bash
psql "postgresql://lakesoul_test:lakesoul_test@127.0.0.1:5433/default"
```

Any PostgreSQL client works: `psql`, JDBC, `pgx`, DBeaver, or a BI tool.

The database is the LakeSoul namespace. Inside it, `public` is the shared
schema; create another schema (for example `marts`) when tables should stay
PostgreSQL-only. An unqualified table name resolves through the session
`search_path`, which defaults to `public, pg_catalog`:

```sql
CREATE SCHEMA marts;
CREATE TABLE marts.orders (id bigint primary key);
SET search_path = marts, public;
SELECT count(*) FROM orders;   -- marts.orders
```

The hierarchy, connection defaults, `SET search_path` behaviour and database
/schema DDL are described in
[Catalog and schemas](../engine/postgres/catalog.md).

### 4. Create, insert, query

```sql
CREATE TABLE orders (
  id     bigint primary key,
  region text,
  amount numeric(20,4)
) WITH (hash_bucket_num = 8);

INSERT INTO orders VALUES (1, 'APAC', 42.00)
ON CONFLICT (id) DO UPDATE
SET region = EXCLUDED.region,
    amount = EXCLUDED.amount;

SELECT region, sum(amount) FROM orders GROUP BY 1;
```

`hash_bucket_num` controls the hash partitioning of a primary-key table.
`numeric` requires an explicit precision and scale; `numeric` without them is
rejected.

`psql \d orders` works, and so do `pg_catalog` queries.

### 5. Next steps

- [Catalog and schemas](../engine/postgres/catalog.md) — database/schema
  hierarchy, default resolution, `search_path` and database/schema DDL.
- [DDL](../engine/postgres/ddl.md) — table options, types, partitioning and the
  clauses LakeSoul refuses.
- [Insert and upsert](../engine/postgres/insert-and-upsert.md) — `ON CONFLICT`
  semantics, duplicate keys, and the write path.
- [Incremental SQL](../engine/incremental-sql/getting-started.md) — maintain a
  target from the table's commit log with `INSERT ... SELECT`.
- [PostgreSQL subscriptions](../engine/postgres/subscription.md) — replicate a
  source PostgreSQL publication into a LakeSoul CDC table.
- [Vector search](../engine/vector-search/quickstart.md) — pgvector-compatible SQL over
  lake-resident ANN indexes.

### Object storage

Pass object store credentials when the warehouse prefix is on S3 or an
S3-compatible store. Replace the endpoint container from step 2:

```bash
docker rm -f lakesoul-endpoint
docker run -d --name lakesoul-endpoint --network lakesoul \
  --add-host=host.docker.internal:host-gateway \
  -p 127.0.0.1:5433:5433 \
  -e LAKESOUL_PG_URL='jdbc:postgresql://lakesoul-pg:5432/lakesoul_test?stringtype=unspecified' \
  -e LAKESOUL_PG_USERNAME=lakesoul_test \
  -e LAKESOUL_PG_PASSWORD=lakesoul_test \
  ghcr.io/lakesoul-io/lakesoul:latest \
  --bind 0.0.0.0 --port 5433 \
  --warehouse-prefix s3://lakesoul-test-bucket/warehouse \
  --endpoint http://host.docker.internal:9000 \
  --s3-bucket lakesoul-test-bucket \
  --s3-access-key rustfsadmin \
  --s3-secret-key rustfsadmin
```

Use the object store's service name instead of `host.docker.internal` when it
runs on the same Docker network. Add `--s3-virtual-host-style` for stores that
require virtual-hosted requests.

### Troubleshooting

- **`FATAL: database ... does not exist`** — connect to an existing namespace.
  The quick start uses `default`; create additional namespaces with the
  management API or the Python catalog.
- **`CREATE TABLE needs a configured warehouse`** — pass `--warehouse-prefix`
  to the endpoint container.
- **Connection refused** — check the port mapping, the `--bind`/`--port`
  arguments, and `docker logs lakesoul-endpoint`.
