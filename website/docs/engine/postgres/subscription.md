---
sidebar_position: 7
---

# Subscriptions

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul pg_endpoint` can subscribe to a PostgreSQL logical replication
publication or a MySQL 8.0/8.4 binlog stream and write changes into LakeSoul CDC
tables. Subscriptions are created from the PostgreSQL endpoint:
`CREATE SUBSCRIPTION` validates the source and target, stores the definition and
progress in the metadata PostgreSQL, and starts a supervised subscriber process.

This is logical replication into LakeSoul, not a PostgreSQL extension and not a
separate CDC cluster. Each source table maps to one target table, and a target
table is reserved to one subscription. A multi-table subscription uses one
source stream and one subscriber process for all of its tables.

## Supported sources

### PostgreSQL

A PostgreSQL source must be:

- PostgreSQL 14 or newer, running as a primary (not a hot standby);
- configured with `wal_level = logical`, enough `max_replication_slots` and
  `max_wal_senders`;
- an ordinary table in the `public` schema, with a primary key and
  `REPLICA IDENTITY FULL`;
- published by a publication that publishes `insert`, `update` and `delete`
  (not `truncate`).

The source user needs `REPLICATION` and `SELECT` on the source tables. Use a
dedicated replication user with only the privileges it needs.

```conf
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
```

Restart PostgreSQL after changing `wal_level`. Create the table, replica
identity and publication:

```sql
CREATE TABLE public.users (
  id         bigint PRIMARY KEY,
  name       text NOT NULL,
  amount     numeric(20,4),
  updated_at timestamptz
);

ALTER TABLE public.users REPLICA IDENTITY FULL;

CREATE PUBLICATION app_pub
  FOR TABLE public.users
  WITH (publish = 'insert,update,delete');
```

`REPLICA IDENTITY FULL` is required because it provides the complete old tuple,
including unchanged TOAST values, for `UPDATE` and `DELETE`. The subscriber
fills unchanged TOAST columns from the old tuple; without FULL those values are
unavailable. Set `max_slot_wal_keep_size` to a value that fits the WAL a
subscription may need to retain, and run large initial copies outside peak
hours.

#### PostgreSQL type mapping

| PostgreSQL source type | LakeSoul/Arrow type | Notes |
| --- | --- | --- |
| `boolean` | `Boolean` | |
| `smallint`, `int2` | `Int16` | |
| `integer`, `int`, `int4` | `Int32` | |
| `bigint`, `int8` | `Int64` | |
| `real`, `float4` | `Float32` | |
| `double precision`, `float8` | `Float64` | |
| `numeric(p,s)` | `Decimal128(p,s)` | `1 <= p <= 38`, `0 <= s <= p` |
| `text`, `varchar`, `char`, `name` | `Utf8` | |
| `bytea` | `Binary` | |
| `date` | `Date32` | |
| `time` | `Time64(Microsecond)` | |
| `timestamp` | `Timestamp(Microsecond)` | No time zone |
| `timestamptz` | `Timestamp(Microsecond, UTC)` | |
| `uuid` | `Utf8` | |
| `json`, `jsonb` | `Utf8` | Target keeps JSON logical-type markers; `jsonb` values are normalized |

An unconstrained `numeric` is not auto-created; create the target explicitly
with `numeric(precision, scale)`. See [Schema evolution](#schema-evolution) for
supported changes.

### MySQL

A MySQL source must be MySQL 8.0 or 8.4, running as a primary, with:

- `binlog_format=ROW`
- `binlog_row_image=FULL`
- `binlog_row_metadata=FULL`
- an empty `binlog_row_value_options`

The source user needs `SELECT`, `REPLICATION SLAVE` (or `REPLICATION REPLICA`)
and `REPLICATION CLIENT`. `server_id` is required for a MySQL subscription and
must not equal the source server's own id or another subscriber's id.

MySQL subscriptions read `ROW` binlog events. They have no `PUBLICATION` or
replication slot; the subscription's binlog position and GTID set are stored in
metadata. If the binlog is purged before the subscriber resumes, the
subscription stops and requires a resnapshot.

#### MySQL type mapping

| MySQL source type | LakeSoul/Arrow type | Notes |
| --- | --- | --- |
| `TINYINT` | `Int8` / `UInt8` | `UNSIGNED` maps to `UInt8` |
| `SMALLINT` | `Int16` / `UInt16` | |
| `MEDIUMINT` | `Int32` / `UInt32` | |
| `INT`, `INTEGER` | `Int32` / `UInt32` | |
| `BIGINT` | `Int64` / `UInt64` | |
| `DECIMAL(p,s)`, `NUMERIC(p,s)` | `Decimal128(p,s)` | `p <= 38` |
| `FLOAT` | `Float32` | |
| `DOUBLE`, `REAL` | `Float64` | |
| `BIT` | `Binary` | |
| `DATE` | `Date32` | |
| `DATETIME` | `Timestamp(Microsecond)` | No time zone |
| `TIMESTAMP` | `Timestamp(Microsecond, UTC)` | |
| `TIME` | `Int64` | Microseconds |
| `YEAR` | `Int16` | |
| `CHAR`, `VARCHAR`, `TEXT` families | `Utf8` | |
| `BINARY`, `VARBINARY`, `BLOB` families | `Binary` | |
| `ENUM`, `SET` | `Utf8` | |
| `JSON` | `Utf8` | Target keeps JSON logical-type marker |

Unsupported MySQL source types are `GEOMETRY`, `VECTOR`, `DECIMAL` above 38
digits, text that cannot be decoded in its declared charset, and zero dates.

## Target tables

Targets can be created automatically. With `auto_create = true`, a missing
target is created under the server's warehouse as
`<warehouse>/<target_namespace>/<target_table>`. The table gets the source
column names and types, the source primary key, `hash_bucket_num = 4`,
`file_format = vortex-compact`, and a `rowKinds text` CDC column. The source
must not already have a column with the configured `cdc_column` name.

The SQL server uses its `--warehouse-prefix`; CLI subscriptions pass
`--warehouse-prefix` (or `LAKESOUL_WAREHOUSE`). `DROP SUBSCRIPTION` does not
drop a target that was created automatically.

A target can also be created manually through the PostgreSQL endpoint. The
database you connect to is the target LakeSoul namespace:

```sql
CREATE TABLE users (
  id         bigint PRIMARY KEY,
  name       text NOT NULL,
  amount     numeric(20,4),
  updated_at timestamptz,
  "rowKinds" text
) WITH (
  use_cdc = true,
  lakesoul_cdc_change_column = 'rowKinds',
  hash_bucket_num = 4
);
```

The target's non-CDC columns must match the source columns by name and compatible
type, the primary key must match, and the table must not be range-partitioned.
The table must be empty when a managed snapshot is created. Keep the CDC column
out of the source; the subscriber fills it.

### Schema evolution

`schema_evolution = 'auto'` is the default. The target schema only moves
forward:

- a new source column is appended as nullable; existing target rows read
  `NULL` for it;
- `smallint → integer → bigint`, `real → double precision`, and decimal
  precision/scale widening update the target type; old data files are cast at
  read time;
- `DROP NOT NULL` relaxes the target column to nullable;
- text/varchar/char, json/jsonb and uuid/text changes that share Arrow `Utf8`
  need no target change; a target created or extended by the subscriber keeps
  the `arrow.json` / `pg.json` markers for `json` and `jsonb` sources;
- a source type that becomes narrower keeps the already wider target type.

For PostgreSQL, the subscriber learns about a change from the next pgoutput
`Relation` message, which PostgreSQL sends when the table is next used. A
change made while the subscriber is stopped is reconciled from the source
catalog at startup. WAL rows from an older `Relation` version are still decoded:
columns added later are filled with `NULL`, and old types are cast to the newer
target type.

For MySQL, `ALTER TABLE` supports `ADD COLUMN`, safe numeric widening and
relaxing `NOT NULL`; `DROP`, `RENAME`, `TRUNCATE` and narrowing are rejected.

The following are rejected instead of guessed:

- `DROP COLUMN` and `RENAME COLUMN`;
- primary-key name or type changes;
- narrowing a target that cannot store the source type;
- cross-family changes such as `integer → text`;
- `timestamp` ↔ `timestamptz`;
- adding a column with a default (existing target rows cannot be backfilled);
- auto-creating a table with an unconstrained `numeric` (create it explicitly
  with `numeric(precision, scale)`).

Set `schema_evolution = 'none'` to stop on any mismatch instead of changing the
target.

## Create a subscription

`CONNECTION` is a `postgresql://`/`postgres://` URL for PostgreSQL or a
`mysql://` URL for MySQL. For PostgreSQL it is an ordinary libpq-style
connection string; the subscriber adds the replication parameter internally.

### PostgreSQL single-table subscription

```sql
CREATE SUBSCRIPTION users_from_app
CONNECTION 'postgresql://user:pass@source:5432/app'
PUBLICATION app_pub
WITH (
  source_table         = 'public.users',
  target_table         = 'users',
  snapshot             = 'managed',
  auto_create          = true,
  schema_evolution     = 'auto',
  cdc_column           = 'rowKinds',
  slot_name            = 'users_from_app',
  primary_key          = 'id',
  commit_rows          = 50000,
  commit_interval_ms   = 1000,
  snapshot_batch_rows  = 50000,
  snapshot_batch_bytes = 67108864,
  snapshot_parallelism = 4,
  snapshot_memory_bytes = 1073741824
);
```

`CREATE SUBSCRIPTION` validates the source and target before writing metadata.
It returns after the local subscriber process has started; the initial snapshot
continues in the background. The target namespace is the database in the
connection unless `namespace.table` is used in `target_table`.

### PostgreSQL multi-table subscription

A subscription can map several source tables from one publication to several
LakeSoul targets. The tables share one logical replication slot and one
subscriber process; each table still has its own LakeSoul commit and progress.

```sql
CREATE SUBSCRIPTION app_all
CONNECTION 'postgresql://user:pass@source:5432/app'
PUBLICATION app_pub
TABLES (
  public.users    TO users,
  public.orders   TO analytics.orders,
  public.payments TO billing.payments
)
WITH (
  snapshot = 'managed',
  commit_rows = 50000
);
```

A target without a namespace uses the endpoint database. An explicit
`namespace.table` target is opened in that LakeSoul namespace. Targets may be
pre-created or auto-created, and each table evolves independently. A target is
reserved to one subscription.

Managed snapshots are supported per table. Each table is copied from its own
slot (created for that table and dropped afterward) at its own snapshot LSN and
committed as soon as that table is complete; there is no cross-table snapshot
atomicity. Keep one extra replication-slot slot available in
`max_replication_slots`. `snapshot = 'none'` continues to accept pre-initialized
targets.

Each table commits independently; there is no cross-table atomic commit.
`processed_lsn` advances only after every table in the batch has committed.

### MySQL subscription

```sql
CREATE SUBSCRIPTION mysql_users
CONNECTION 'mysql://user:pass@mysql:3306/app'
TABLES (users TO users)
WITH (
  server_id = 1001,          -- required, unique on this MySQL server
  gtid_mode = 'auto',        -- auto | on | off
  snapshot = 'auto',
  snapshot_locking = 'none', -- none | flush
  auto_create = true,
  schema_evolution = 'auto'
);
```

`snapshot_locking = 'none'` records the binlog position before opening the
consistent snapshot. The snapshot and stream overlap; the target primary key
makes replay converge. `flush` holds `FLUSH TABLES WITH READ LOCK` while the
position and snapshot transaction are established, which is exact but needs
`RELOAD` and briefly blocks writes. A managed snapshot requires empty targets.
`snapshot = 'none'` accepts preloaded targets; seed the binlog position at the
current head, so quiesce writes while preloading.

`snapshot_parallelism` (default 4) opens up to that many snapshot readers. A
table with a single integer primary key is split into key ranges; composite or
non-integer keys parallelize at table granularity instead. Each range/table is
committed independently, and the binlog stream starts at the boundary recorded
before the readers, so overlapping ranges converge by primary key. With
`snapshot_locking = 'flush'`, all reader read views are opened and pinned under
the lock. With `none`, readers can observe slightly different points in time;
the target is eventually consistent once the stream catches up.

Data progress is committed to LakeSoul per batch; no global transaction spans
worker tasks.

### Parameters

| Option | Applies to | Default | Meaning |
| --- | --- | --- | --- |
| `source_table` | PostgreSQL, MySQL | required | Source table for a single-table subscription. PostgreSQL accepts `public.users` or `users`; MySQL accepts `users` or `database.users` (matching the connection database). Cannot be combined with `TABLES` |
| `target_table` | PostgreSQL, MySQL | required | Target table, `table` or `namespace.table`; defaults to the current database |
| `TABLES (...)` | PostgreSQL, MySQL | none | Multi-table mapping `source TO target`; cannot be combined with `source_table`, `target_table` or `primary_key` |
| `snapshot` | PostgreSQL, MySQL | `auto` | `auto` and `managed` copy the initial table; `none` skips the copy and starts from the current source position |
| `auto_create` | PostgreSQL, MySQL | `false` | Create a missing target from the source schema; requires a warehouse |
| `schema_evolution` | PostgreSQL, MySQL | `auto` | `auto` adds nullable columns, widens safe types and relaxes `NOT NULL`; `none` stops on a mismatch |
| `cdc_column` | PostgreSQL, MySQL | `rowKinds` | CDC change column used when creating a target |
| `slot_name` | PostgreSQL | subscription name | Replication slot name; must not already exist |
| `primary_key` | PostgreSQL, MySQL | inferred | Source/target primary-key columns; inferred from the target table when omitted. Not allowed with `TABLES` |
| `commit_rows` | PostgreSQL, MySQL | `50000` | Flush a streaming batch after this many distinct keys |
| `commit_interval_ms` | PostgreSQL, MySQL | `1000` | Maximum delay before flushing a streaming batch |
| `snapshot_batch_rows` | PostgreSQL, MySQL | `50000` | Rows per snapshot file batch |
| `snapshot_batch_bytes` | PostgreSQL | `67108864` | Bytes per snapshot file batch |
| `snapshot_parallelism` | PostgreSQL, MySQL | `4` | Parallel snapshot readers. PostgreSQL uses parallel COPY readers importing the same exported snapshot; MySQL uses key-range/table readers |
| `snapshot_memory_bytes` | PostgreSQL, MySQL | `1073741824` | Process-wide DataFusion memory pool shared by snapshot writers; `0` is unbounded |
| `server_id` | MySQL | required | Unique 32-bit replication client id; must differ from the source server id and other subscribers |
| `gtid_mode` | MySQL | `auto` | `auto`, `on` or `off` |
| `snapshot_locking` | MySQL | `none` | `none` or `flush`; see the MySQL subscription notes above |

`PUBLICATION` is a PostgreSQL-only clause. MySQL subscriptions use `TABLES`
mapping syntax and must specify `server_id`.

### Snapshot behavior

For PostgreSQL, the initial snapshot splits the source table into CTID ranges,
runs one COPY reader per range, and lets every reader write its own files. All
readers import the same exported snapshot, so the parallel copy still has one
consistent point. Writers share `snapshot_memory_bytes` instead of each taking
an independent budget. The target stays empty until all readers finish and one
commit publishes the complete snapshot.

For both source kinds, a managed snapshot requires an empty target.
`snapshot = none` accepts a pre-initialized target and starts from the current
source position, applying only subsequent changes.

## Alter a subscription

```sql
ALTER SUBSCRIPTION users_from_app DISABLE;
ALTER SUBSCRIPTION users_from_app ENABLE;
```

- `DISABLE` stops the subscriber process but keeps the PostgreSQL replication
  slot. A long pause therefore retains WAL on the source.
- `ENABLE` starts the process again from the persisted watermark.
- SQL-created subscriptions that are enabled are started again when the local
  endpoint or the external subscription runner starts.
- A child that exits unexpectedly is recorded as `error`; it is not retried in a
  loop. `ENABLE` or an endpoint restart starts it again.

With the external runner, `ALTER ... ENABLE` returns after writing the desired
state; `ALTER ... DISABLE` waits up to 30 seconds for the runner to reach
`disabled`. A timeout returns SQLSTATE `55006`; the row stays in `disabling` so
a later command can retry once the runner is available.

## Drop a subscription

```sql
DROP SUBSCRIPTION users_from_app;
DROP SUBSCRIPTION IF EXISTS users_from_app;
```

`DROP` stops the subscriber process, drops the PostgreSQL source replication
slot, and removes the subscription metadata. It does not drop a target table
that was created automatically. MySQL has no replication slot; its metadata and
binlog position are removed.

With the external runner, `DROP SUBSCRIPTION` waits up to 30 seconds for the
runner to remove the row. A timeout returns SQLSTATE `55006`; the row stays in
`dropping` so a later command can retry.

## Check subscription status and replication lag

Query subscription status from the PostgreSQL endpoint:

```sql
SELECT subscription_id, state, source_url,
       snapshot_state, snapshot_complete, snapshot_percent,
       snapshot_rows_done, snapshot_rows_estimated,
       snapshot_tables_done, snapshot_tables_total,
       processed_position, source_position,
       lag_bytes, lag_seconds,
       metrics_updated_at, last_error
FROM lakesoul_subscriptions();

SELECT subscription_id, source_schema, source_table,
       target_namespace, target_table,
       snapshot_state, snapshot_percent,
       snapshot_rows_done, snapshot_rows_estimated,
       data_position, lag_bytes, last_error
FROM lakesoul_subscription_tables()
WHERE subscription_id = 'users_from_app';
```

Example output while the initial snapshot is still copying (`snapshot_percent` is
an estimate; the target table is still empty):

| subscription_id | state | source_url | snapshot_state | snapshot_complete | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | snapshot_tables_done | snapshot_tables_total | processed_position | source_position | lag_bytes | lag_seconds | metrics_updated_at | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| users_from_app | snapshotting | postgresql://source.internal:5432/app | copying | false | 62.5 | 625000 | 1000000 | 0 | 1 | 0/0 | NULL | NULL | NULL | NULL | NULL |

After the snapshot completes and streaming catches up (example values are
illustrative; `lag_bytes` is `0/16B8C50 - 0/16B6C50 = 8192`):

| subscription_id | state | source_url | snapshot_state | snapshot_complete | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | snapshot_tables_done | snapshot_tables_total | processed_position | source_position | lag_bytes | lag_seconds | metrics_updated_at | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| users_from_app | streaming | postgresql://source.internal:5432/app | done | true | 100 | 1000000 | 1000000 | 1 | 1 | 0/16B6C50 | 0/16B8C50 | 8192 | 0.42 | 2026-01-15 10:30:05.000 | NULL |

A MySQL streaming subscription uses a binlog file:position position:

| subscription_id | state | source_url | snapshot_state | snapshot_complete | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | snapshot_tables_done | snapshot_tables_total | processed_position | source_position | lag_bytes | lag_seconds | metrics_updated_at | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| mysql_users | streaming | mysql://mysql.internal:3306/app | done | true | 100 | 25000 | 25000 | 1 | 1 | mysql-bin.000123:45678 | mysql-bin.000123:46024 | 346 | 0.18 | 2026-01-15 10:30:05.000 | NULL |

For a multi-table subscription, `lakesoul_subscription_tables()` shows per-table
progress and, for PostgreSQL, per-table `lag_bytes`:

| subscription_id | source_schema | source_table | target_namespace | target_table | snapshot_state | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | data_position | lag_bytes | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| app_all | public | users | default | users | done | 100 | 1000000 | 1000000 | 0/16B6C50 | 4096 | NULL |
| app_all | public | orders | analytics | orders | done | 100 | 250000 | 250000 | 0/16B6C00 | 8192 | NULL |

`state` moves through `starting`, `snapshotting`, `streaming`, `stopped`,
`disabled` and `error`. `snapshot_state` is `pending`, `copying`, `done` or
`failed`; `snapshot_complete` is true after all mapped tables finish their
initial snapshot (or when `snapshot = none`). `source_url` keeps the host, port,
database and non-secret options, with user/password credentials redacted.

`snapshot_percent` is approximate. While copying it uses the source catalog row
estimate (PostgreSQL `pg_class.reltuples`, MySQL `information_schema.TABLES`)
or the relation/binlog data size when row estimates are unavailable; it is
capped at `99.9` until the atomic snapshot commit completes.
`snapshot_state = done` reports `100`. A missing estimate and an incomplete
snapshot report `NULL` rather than inventing a percentage. The target table
stays empty until the snapshot completes.

After entering `streaming`:

- `lag_bytes` is the byte distance between the latest sampled source position
  (`pg_current_wal_flush_lsn()` for PostgreSQL, binlog file position for MySQL)
  and the applied position. It is an approximate backlog indicator and can
  include WAL/binlog traffic outside the subscription.
- `lag_seconds` is the end-to-end apply latency of the latest applied
  transaction: local completion time minus the source transaction commit
  timestamp. It stays flat when the source is idle and assumes the source and
  subscriber clocks are reasonably synchronized.
- Both lag fields are `NULL` unless the subscription is `streaming`;
  `metrics_updated_at` shows the freshness of the last source-position sample.
- In multi-table PostgreSQL subscriptions, `lakesoul_subscription_tables()`
  also exposes per-table `lag_bytes` relative to that table's `data_lsn`.

The metadata PostgreSQL remains available for administration:

```sql
-- Run against the metadata database, not the endpoint.
SELECT subscription_id, state, last_error
FROM subscription.subscriptions;

SELECT subscription_id, snapshot_state, snapshot_lsn, data_lsn, state
FROM subscription.tables;
```

The subscriber process writes to a per-subscription log. Configure the log
directory with `--subscription-log-dir` when starting the endpoint; if it is not
set, `LAKESOUL_LOG_DIR` is used, otherwise a directory under the system temporary
directory is used.

## External subscription runner

By default the endpoint starts subscriber children itself (`local` executor).
For Kubernetes, or to keep snapshot CPU and memory out of the coordinator Pod,
run the endpoint with an external executor and start a dedicated runner:

```bash
# Coordinator: only write desired state and wait for the runner where needed.
lakesoul pg_endpoint --subscription-executor external ...

# One runner owns subscriber children and their leases.
lakesoul subscription_runner \
  --runner-id "$HOSTNAME" \
  --subscription-log-dir /var/log/lakesoul/subscriptions
```

The runner reconciles `subscription.subscriptions` on a poll interval. It holds
`subscription.progress.owner` / `lease_expires_at` while a child runs, starts
children for `starting`, stops them for `disabled`, and completes `dropping`.
Run one runner replica: the lease prevents two runners from managing one
subscription, but it is not yet a full HA protocol, and MySQL sources do not
have a replication-slot guard against a duplicate subscriber.

CLI-created subscriptions are not reconciled by the runner; they remain
manually managed.

## CLI mode

For manual operation, the same subscriber can be started directly:

```bash
lakesoul subscribe \
  --source-url 'postgresql://user:pass@source:5432/app' \
  --publication app_pub \
  --slot users_from_app \
  --source-table public.users \
  --target-table users \
  --target-namespace default \
  --primary-key id \
  --snapshot managed \
  --auto-create \
  --schema-evolution auto \
  --warehouse-prefix file:///data/lakesoul \
  --snapshot-parallelism 4 \
  --snapshot-memory-bytes 1073741824
```

`--snapshot` accepts `auto`, `managed` and `none`. `--schema-evolution` accepts
`auto` and `none`; `--auto-create` requires `--warehouse-prefix` when the target
is missing. `--snapshot-parallelism` sets the number of snapshot readers, and
`--snapshot-memory-bytes` bounds the DataFusion pool shared by their writers
(`0` is unbounded). `--dry-run` validates the source, target and types without
creating a slot or writing subscription metadata. CLI-created subscriptions are
stored in the metadata database but are not auto-started by the endpoint.

## How it works

1. `CREATE SUBSCRIPTION` validates the source publication/binlog settings,
   source table, primary key and column types, then validates the target CDC
   table.
2. The definition and zero progress are written to
   `subscription.subscriptions`, `subscription.tables` and
   `subscription.progress`.
3. The endpoint (local mode) or the standalone runner (external mode) starts a
   child process:

   ```text
   lakesoul subscribe --subscription-id <name>
   ```

4. For `auto` and `managed`, the child runs the initial snapshot. PostgreSQL
   splits the table into CTID ranges and runs one COPY reader per range; all
   readers import the same exported snapshot and share one bounded memory pool.
   After every reader finishes, all files are published in one atomic LakeSoul
   commit at the consistent point. Readers therefore see either an empty target
   or the complete snapshot. MySQL uses the configured snapshot locking and
   key-range/table readers.
5. After the handoff, changes are accumulated per source transaction. A batch is
   written and published with one LakeSoul commit. The commit id records the
   source LSN/binlog position, so replaying from an older source position skips
   data that was already applied.
6. The metadata progress additionally records transactions that touched no
   subscribed table.

## Security note

For SQL-created subscriptions, the source connection string, including its
credentials, is stored in the metadata PostgreSQL so the supervisor can restart
the child. Protect the metadata database and its backups, and use a
least-privilege source user. Status output redacts user/password credentials
from `source_url`.

## Next

- [Quick start: the PostgreSQL endpoint](../../get-started/quickstart-postgres.md)
- [DDL](ddl.md)
- [Insert and upsert](insert-and-upsert.md)
- [Operations](operations.md)
- [Metadata store](../../operations/metadata-postgres.md)
