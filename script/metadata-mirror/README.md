# Mirror LakeSoul metadata

Use a PostgreSQL source with the LakeSoul metadata schema, logical WAL and a
replication user that can read the three source tables. The destination
`postgres-lakesoul` endpoint **uses the same metadata database**: point its
`LAKESOUL_PG_URL` at the source database and do not configure
`LAKESOUL_PG_SECONDARY_URL` for the mirror. The `lakesoul_meta` namespace is a
virtual database in the endpoint, but the mirror tables' metadata rows live in
the shared metadata database.

Mirror commits write new rows into the three source metadata tables, so the
subscription sees its own writes. This feedback loop is bounded when
compaction and cleanup run against the same database: start
`lakesoul background_maintenance --include-mirror-namespace` so the mirror
tables are compacted and their old history is retired. Without it the mirror's
own metadata grows without bound and discovery slows down.

Run the scripts from the repository root. Use the existing
`LAKESOUL_PG_URL`, `LAKESOUL_PG_USERNAME` and `LAKESOUL_PG_PASSWORD`
variables in the provisioning shell for the shared database. For example,
`LAKESOUL_PG_URL` can be
`jdbc:postgresql://localhost:5432/lakesoul?stringtype=unspecified`. The helper
converts it to a PostgreSQL URI for the subscriber. It also accepts a
PostgreSQL URI with credentials.

Set `LAKESOUL_MIRROR_DESTINATION_URL` to the destination LakeSoul SQL
endpoint and an existing namespace such as `default`. Connect as a user
allowed to create databases and subscriptions. The SQL script creates
`lakesoul_meta` using `CREATE DATABASE IF NOT EXISTS` and maps the subscription
to its tables from the same connection.

Create the subscription only after the source `public.data_commit_info` has at
least one row. An empty initial snapshot of that table cannot advance the
target watermark, and the subscriber refuses to stream until it is
resnapshotted. The all-in-one image waits for the first metadata commit before
creating the subscription automatically.

```bash
mirror_source_url=$(python3 script/metadata-mirror/source_url.py) &&
psql -X -v ON_ERROR_STOP=1 -d "$mirror_source_url" \
  -f script/metadata-mirror/source.sql &&
lakesoul_mirror_source_dsn="$mirror_source_url" \
  psql -X -v ON_ERROR_STOP=1 -d "$LAKESOUL_MIRROR_DESTINATION_URL" \
  -f script/metadata-mirror/subscribe.sql
```

The managed subscription creates the empty targets with the source primary
keys and then copies the initial rows before applying WAL changes.

| Target | Primary key |
| --- | --- |
| `lakesoul_meta.table_info` | `table_id` |
| `lakesoul_meta.partition_info` | `table_id, partition_desc, version` |
| `lakesoul_meta.data_commit_info` | `table_id, partition_desc, commit_id` |

The mirror stores UUIDs as text. It stores `snapshot` and `file_ops` as JSON
text in source array order, including empty arrays. Each target commits
independently. A reader that consumes a partition snapshot must wait until all
referenced commit rows have arrived and are marked committed.

For an end-to-end smoke test, point the same environment variables at a
**fresh disposable** database and use an existing namespace such as `default`
in the destination endpoint URL. Initialize the database with the
repository's metadata setup and use a `postgres-lakesoul` build that includes
the metadata array decoders and `CREATE DATABASE` support. The test connects
to `lakesoul_meta` to verify the data after creating the subscription.

The smoke test creates the publication and subscription and verifies the
initial load, inserts, updates and deletes. It leaves the publication,
subscription, targets and remaining fixtures for inspection, including on
failure. Use a fresh database and a source PostgreSQL instance where the
`lakesoul_meta_mirror` replication slot name is available. PostgreSQL reserves
slot names across all databases in the instance.

```bash
bash script/metadata-mirror/smoke_test.sh
```
