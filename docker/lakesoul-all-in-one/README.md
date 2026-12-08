# Single-container LakeSoul

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

One container runs:

- PostgreSQL 18 for LakeSoul metadata (`127.0.0.1:5432`, database `lakesoul`);
- one `lakesoul worker` (`127.0.0.1:50051`);
- the `lakesoul pg_endpoint` endpoint on the host at `127.0.0.1:5433`, with one
  supervised `lakesoul index_runner` child for `index_maintenance=deferred`
  tables;
- one `lakesoul background_maintenance` process that compacts and cleans the
  shared metadata database, including the `lakesoul_meta` mirror tables.

JWT authentication and RBAC are off by default. IVM is always installed and
new connections start with `lakesoul.ivm.enabled = on`. This is a local,
single-trusted-node shape; do not publish port 5433 on an untrusted network.

## Run

The release workflow publishes the image to GHCR as
`ghcr.io/lakesoul-io/lakesoul-all-in-one:<version>` and moves `:latest` on
release tags. Start the published image with:

```bash
docker run -d --name lakesoul-all-in-one \
  --restart unless-stopped \
  -p 127.0.0.1:5433:5433 \
  -v "$PWD/warehouse:/warehouse" \
  -v "$PWD/pgdata:/var/lib/postgresql/data" \
  ghcr.io/lakesoul-io/lakesoul-all-in-one:latest

psql "postgresql://lakesoul:lakesoul@127.0.0.1:5433/default"
```

The bind mounts keep table data in `./warehouse` and metadata in `./pgdata`.
Add `-v "$PWD/scratch:/var/scratch"` if you want spill and temporary files
outside the container. On ARM hosts, add `--platform linux/amd64` to the
command. Development builds are published as `:dev-<short-sha>` and
`:dev-latest`; release builds use the Rust version and `:latest`. `docker rm -f
lakesoul-all-in-one` removes the container; the bind mounts remain.

The first start runs `initdb` and applies `script/meta_init.sql`. Later starts
reuse the data directory; apply metadata migrations when upgrading from an
older LakeSoul release instead of deleting it.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `POSTGRES_USER` | `lakesoul` | metadata user |
| `POSTGRES_PASSWORD` | `lakesoul` | metadata password (also used by the coordinator) |
| `POSTGRES_DB` | `lakesoul` | metadata database |
| `LAKESOUL_WAREHOUSE` | `file:///warehouse` | table data prefix |
| `LAKESOUL_PG_PORT` | `5433` | PG wire port |
| `LAKESOUL_PG_IVM_DEFAULT` | `true` | new sessions start with IVM on |
| `LAKESOUL_PG_INDEX_MAINTENANCE_EXECUTOR` | `local` | deferred-index builder child (`local`, `external`, `off`) |
| `LAKESOUL_PG_JWT_AUTH` | `false` | JWT authentication |
| `LAKESOUL_PG_RBAC` | `false` | domain enforcement (requires JWT) |
| `LAKESOUL_MIRROR_ENABLED` | `true` | create the same-database `lakesoul_meta` mirror |
| `MAINTENANCE_COMPACTION_PERIOD_SECONDS` | `60` | compaction period |
| `MAINTENANCE_CLEAN_PERIOD_SECONDS` | `60` | cleanup period |
| `MAINTENANCE_HISTORY_RETENTION_SECONDS` | `86400` | partition-history retention |
| `MAINTENANCE_DISCARD_RETENTION_SECONDS` | `3600` | discard-queue retention |
| `MAINTENANCE_THREADS` | `4` | maintenance Tokio threads |
| `WORKER_THREADS` | `4` | worker Tokio threads |
| `WORKER_MEMORY_LIMIT` | `4Gi` | worker DataFusion execution pool |
| `WORKER_VORTEX_DECODE_BUDGET` | `1Gi` | worker Vortex decode budget |
| `COORDINATOR_THREADS` | `4` | coordinator Tokio threads |
| `COORDINATOR_MEMORY_LIMIT` | `2Gi` | coordinator DataFusion execution pool |
| `COORDINATOR_VORTEX_DECODE_BUDGET` | `512Mi` | coordinator Vortex decode budget |
| `LAKESOUL_DISTRIBUTED_TARGET_PARTITIONS` | `4` | lanes per distributed task |

The worker and coordinator are separate processes, but Docker only limits the
whole container. `WORKER_MEMORY_LIMIT` is a DataFusion execution budget, not a
cgroup limit. For hard per-worker isolation, run the worker as its own service
(a split deployment) or use the Kubernetes chart.

The container runs every process as `nobody` (65534) after the entrypoint has
chowned the bind mounts.

The entrypoint waits for PostgreSQL and the worker before starting the
coordinator, starts the maintenance process once the endpoint is listening,
and exits the container if any of the four processes dies; the restart policy
then starts a clean supervisor. For an external readiness probe, use
`pg_isready -h 127.0.0.1 -p 5433`.

## Verify

```sql
CREATE TABLE orders (id bigint PRIMARY KEY, amount numeric(20,4))
  WITH (hash_bucket_num = 4);
INSERT INTO orders VALUES (1, 42.0);
SELECT * FROM orders;

SET lakesoul.ivm.enabled = on;
SHOW lakesoul.ivm.enabled;
```

`SHOW lakesoul.ivm.enabled` is `on` on a new connection because the entrypoint
sets `LAKESOUL_PG_IVM_DEFAULT=true`.

Small queries may still run on the coordinator. The distributed planner keeps
scans below `LAKESOUL_DISTRIBUTED_BYTES_PER_PARTITION * target_partitions` local;
lower that value or use a larger table to force work onto the worker.

## Metadata mirror and maintenance

The endpoint and the mirror use the **same metadata database**. The entrypoint
creates the `lakesoul_meta_publication` and, once the database has its first
commit, the `lakesoul_meta_mirror` subscription. The subscription creates the
`lakesoul_meta` tables; the maintenance process then compacts and cleans both
the user tables and the mirror tables (`--include-mirror-namespace`).

The subscription waits for the first metadata commit because an empty
`data_commit_info` initial snapshot cannot advance the target watermark. Create
a table and write one row after startup; the entrypoint notices the commit and
creates the mirror within a few seconds. The endpoint is usable before that;
only compaction and the mirror wait for the first commit. Set
`LAKESOUL_MIRROR_ENABLED=false` to skip the mirror entirely.

## Data safety

- `pgdata` and `warehouse` must be backed up together; metadata without table
  files, or table files without metadata, cannot be recovered.
- The image is a development/evaluation shape. It runs one PostgreSQL instance
  with no HA and one worker; production deployments should use the Kubernetes
  chart with an external metadata PostgreSQL and object storage.
