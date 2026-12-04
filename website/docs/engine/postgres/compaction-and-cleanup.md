---
sidebar_position: 7.5
---

# Compaction and cleanup

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul-compaction` and `lakesoul-clean` are long-running Rust services that
keep table storage healthy. They use the same metadata PostgreSQL database and
object store as `postgres-lakesoul` and the workers; neither serves SQL.

| Service | What it does | Deletes objects |
| --- | --- | --- |
| `lakesoul-compaction` | Merges small files written by batch and streaming jobs | No; it enqueues replaced files in the discard queue |
| `lakesoul-clean` | Retires old partition history, applies `partition.ttl`, and deletes expired discard entries | Yes |

## Before you start

- Initialize the metadata schema with the existing `script/meta_init.sql` or
  `script/metadata_migrate.py`; see [Metadata store](../../operations/metadata-postgres.md).
- Set `LAKESOUL_PG_URL`, `LAKESOUL_PG_USERNAME` and `LAKESOUL_PG_PASSWORD` for
  the metadata database; the examples below omit them.
- Configure the object store: `--warehouse-prefix` plus the S3 endpoint,
  bucket and credentials. Every process that reads or deletes table files must
  use the same values.
- Compaction discovers candidates from a metadata mirror in the
  `lakesoul_meta` namespace. Set up the mirror as described in
  `script/metadata-mirror/README.md`: point `LAKESOUL_PG_URL` at the source
  metadata database and `LAKESOUL_PG_SECONDARY_URL` at the mirror database.
  For a single-node test, both can point at one database that contains the
  `lakesoul_meta` tables.
- Compaction needs at least one worker (`lakesoul worker`). The coordinator exits at
  startup when worker discovery is not configured.

## Build the binaries

Run these commands from the repository root:

```bash
# Compaction coordinator and cleaner (one crate, two binaries)
cargo build --release -p lakesoul-datafusion --features ivm \
  --bin lakesoul-compaction --bin lakesoul-clean

# Compaction worker (execution side, unified binary)
cargo build --release -p lakesoul --bin lakesoul
```

The binaries are in `rust/target/release/`. Add that directory to `PATH` in every shell that starts a service:

```bash
export PATH="$PWD/rust/target/release:$PATH"
```

- `lakesoul-compaction`: the compaction coordinator. It requires at least one discoverable worker (`lakesoul worker`), and must be built with the `ivm` feature.
- `lakesoul-clean`: the cleaner. It does not need a worker; to run only cleanup, build just `--bin lakesoul-clean` and skip the worker.
- `lakesoul worker`: the compaction execution side, provided by the unified `lakesoul` binary. It always enables IVM. Build or reuse the binary, but its protocol version must match the coordinator; otherwise the coordinator drops every worker.

## Compaction

Start one or more workers. They must see the source metadata database and the
table data:

```bash
lakesoul worker \
  --bind 0.0.0.0 --port 50051 \
  --warehouse-prefix s3://bucket/warehouse \
  --endpoint http://s3:9000 \
  --s3-bucket bucket \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY"
```

Start the coordinator with the workers' addresses:

```bash
lakesoul-compaction \
  --discovery static \
  --distributed-workers http://worker-0:50051,http://worker-1:50051 \
  --period-seconds 60 \
  --mirror-namespace lakesoul_meta \
  --exclude-namespace czods,lakesoul_meta_pq \
  --exclude-table default.legacy_table \
  --warehouse-prefix s3://bucket/warehouse \
  --endpoint http://s3:9000 \
  --s3-bucket bucket \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY"
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--period-seconds` | `60` | Scan and execute period |
| `--execution-timeout-seconds` | `3600` | Maximum seconds to dispatch and collect worker results for one partition. Discovery and PostgreSQL publication run outside this timeout. |
| `--mirror-namespace` | `lakesoul_meta` | Namespace holding the mirrored source metadata |
| `--exclude-namespace` | — | Comma-separated namespaces to skip |
| `--exclude-table` | — | Comma-separated `namespace.table` pairs to skip |
| `--metrics-addr` | — | Prometheus listener (`LAKESOUL_COMPACTION_METRICS_ADDR`) |
| `--discovery` | inferred | `static` or `kubernetes`; inferred from `--distributed-workers` |

Every period the coordinator reads the latest partition version per
`(table_id, partition_desc)` from the mirror and rotates through the
candidates. Partitions that meet the compaction policy are compacted through
the workers; the result is published to the source metadata database as a
`CompactionCommit`, and the replaced files are inserted into
`discard_compressed_file_info`. Compaction does not delete files.

The coordinator uses a built-in policy. L0 processing starts at four L0 files in a bucket. Rolling is enabled for all eligible tables by default, with a 256 MiB input target for L1 merges. The CLI has no flag for a per-table rolling list or for changing that target. When migrating from Spark, account for any tables you previously left out of rolling.

Rust compaction supports hash-bucketed tables with default merge semantics. Parquet blob compaction preserves tagged values and existing packs. Each new data file receives a `.blobref` listing the packs referenced by its input bucket. Every input in a selected blob bucket must have a readable sidecar with a JSON `packs` array, including `[]` for inline-only data. A missing sidecar fails compaction of that partition before the bucket writes any files. Blobs in Vortex files are unsupported. Exclude tables that require a custom merge operator with `--exclude-table`.

Use `--exclude-namespace` and `--exclude-table` to keep internal, mirror or
test tables out of discovery. A candidate that is already stale in the source
database is skipped and retried on a later scan.

Workers can also be discovered from Kubernetes EndpointSlices; see
[distributed execution](operations.md#distributed-execution) for the shared
discovery flags.

## Cleanup

```bash
lakesoul-clean \
  --period-seconds 60 \
  --history-retention-seconds 86400 \
  --discard-retention-seconds 3600 \
  --discard-page-size 100 \
  --partitions-per-tick 100 \
  --warehouse-prefix s3://bucket/warehouse \
  --endpoint http://s3:9000 \
  --s3-bucket bucket \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY"
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--period-seconds` | `60` | Cleanup period |
| `--history-retention-seconds` | required | Age before historical partition versions may be retired, measured on the database clock |
| `--discard-retention-seconds` | required | Grace period for discard entries, and the retained-snapshot protection window |
| `--discard-page-size` | `100` | Maximum discard rows per page. A tick can process several pages. |
| `--partitions-per-tick` | `100` | Maximum distinct partitions processed per tick. TTL and history for the same partition count once. |
| `--partition-ttl` | off | Also drop partitions whose table property `partition.ttl` has expired |
| `--shadow` | off | Preview decisions without changing metadata or object storage |
| `--metrics-addr` | — | Prometheus listener |

Each tick runs the discard and partition phases, alternating which goes first
so neither starves.

**Discard phase.** A row is eligible for deletion checks when its age, measured from
`discard_compressed_file_info.timestamp` on the source PostgreSQL clock, reaches
`--discard-retention-seconds`. A candidate is protected by a
pinned commit, a retained partition snapshot (pinned, unknown time, inside the
retention window, latest version, or an IVM cursor/pending version), or an
active reader lease on a vector-index table. For each unprotected path the
cleaner deletes the object and its `.blobref` sidecar, then acknowledges the
queue row; a failed delete leaves the row queued for the next tick.

**Partition phase.** The cleaner checks the age of each historical version using
`partition_info.timestamp`. It can retire unprotected versions older than the
history window that precede a qualifying `UpdateCommit` or `CompactionCommit`.
In the same transaction it enqueues eligible file paths and removes the retired
metadata. Existing discard rows keep their original timestamps.

**Partition TTL.** With `--partition-ttl`, a partition whose latest version is
older than its table property `partition.ttl` (days) is dropped as a whole.
Its files enter the discard queue and follow the same delayed deletion. TTL
runs first. Applying a TTL plan (or previewing a ready TTL plan in shadow mode)
finishes that partition for the tick. A skipped or deferred TTL plan still
allows history cleanup to be considered.

**Preview.** `--shadow` runs the same discovery and protection checks but does
not delete, fence, sweep leases or acknowledge. Each discard path is logged as
`WouldDelete` or `Protected("reason")`, and partition plans are logged without
being applied. Preview reflects the cleaner's own judgment at one point in
time; it is not an independent safety proof and does not cover changes that
land between the protection check and the physical delete.

:::warning
Execute mode needs the object-store flags. Without `--warehouse-prefix` and the
matching S3 settings, every delete fails with `No suitable object store found`
and the rows stay queued. Only paths under the configured warehouse authority
have a registered store; paths in other buckets fail the same way. `--shadow`
does not exercise deletion, so it cannot detect a missing object-store
configuration.
:::

Run one `lakesoul-clean` per metadata database. The process handles SIGTERM by
finishing the in-flight page or partition and then exiting.

Do not run the Rust cleaner and the Flink async clean service against the same
discard queue at the same time; choose one cleaner per database. See
[Async clean service](../../operations/async-clean-service.md) for the Flink
job.

## Sizing the retention windows

- Set `--discard-retention-seconds` to cover the longest-running reader (query,
  snapshot read, IVM replay, or vector-index lease). It is also the protection
  window for retained partition snapshots.
- Set `--history-retention-seconds` to match the time-travel history you need
  to keep. Data older than this window may disappear from metadata.
- `partition.ttl` is per table and expressed in days. It is a data-lifecycle
  policy, independent of the two global retention flags.

For example, set both windows to one hour. A version written at 10:00 is retired at 12:00. For a file replaced by compaction, the earliest deletion check depends on the discard row:

| File's discard history | Earliest deletion check |
| --- | --- |
| History cleanup first enqueues the path at 12:00 | 13:00 |
| Rust compaction already enqueued the path at 11:30 | 12:30 |

Deletion happens on a subsequent eligible scan after protection checks pass. A query that already resolved the old path can still need it after the grace period expires. For existing Spark discard rows, check the stored timestamp before switching cleaners. Spark can write the file's original modification time, so a recently replaced file can already qualify for deletion checks on the first Rust scan.

## Observability

`lakesoul-compaction` exposes:

- `lakesoul_compaction_candidates_total`
- `lakesoul_compaction_partitions_total{outcome}`
- `lakesoul_compaction_scan_errors_total`
- `lakesoul_compaction_scan_duration_seconds`
- `lakesoul_compaction_tick_duration_seconds`

`lakesoul-clean` exposes `lakesoul_clean_tick_errors_total` and logs individual
delete failures and shadow decisions. A successful compaction is logged as
`published compaction`; a failed one is logged per partition. Set `RUST_LOG` to
change the log filter.

## Next

- [PostgreSQL subscriptions](subscription.md)
- [Operations](operations.md)
- [Async clean service](../../operations/async-clean-service.md)
- [Global automatic compaction service](../../operations/compaction.md)
