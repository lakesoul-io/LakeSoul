---
sidebar_position: 7.5
---

# Compaction and cleanup

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul background_maintenance` is a long-running subcommand of the
`lakesoul` binary that keeps table storage healthy. One process runs the
compaction coordinator and the cleanup loop against the same metadata
PostgreSQL database and object store as the `pg_endpoint` and `worker`
subcommands. It does not serve SQL.

| Loop | What it does | Deletes objects |
| --- | --- | --- |
| Compaction | Merges small files written by batch and streaming jobs | No; it enqueues replaced files in the discard queue |
| Cleanup | Retires old partition history, applies `partition.ttl`, and deletes expired discard entries | Yes |

## Before you start

- Initialize the metadata schema with the existing `script/meta_init.sql` or
  `script/metadata_migrate.py`; see [Metadata store](../../operations/metadata-postgres.md).
- Set `LAKESOUL_PG_URL`, `LAKESOUL_PG_USERNAME` and `LAKESOUL_PG_PASSWORD` for
  the metadata database; the examples below omit them.
- Configure the object store: `--warehouse-prefix` plus the S3 endpoint,
  bucket and credentials. Every process that reads or deletes table files must
  use the same values.
- Compaction discovers candidates from a metadata mirror in the
  `lakesoul_meta` namespace. The mirror lives in the same metadata database:
  point `LAKESOUL_PG_URL` at that database and follow
  `script/metadata-mirror/README.md`.
- Compaction needs at least one worker (`lakesoul worker`). The process exits
  at startup when worker discovery is not configured.

## Build

Run these commands from the repository root:

```bash
# Worker, endpoint, subscriber and background maintenance (one binary)
cargo build --release -p lakesoul --bin lakesoul
```

The binary is in `rust/target/release/`. Add that directory to `PATH` in every
shell that starts a service:

```bash
export PATH="$PWD/rust/target/release:$PATH"
```

`lakesoul background_maintenance` enables the `ivm` feature of the execution
layer, so its protocol version matches `lakesoul worker`. If the worker and
maintenance binaries come from different builds, the coordinator drops every
worker.

## Background maintenance

Start one or more workers. They must see the metadata database and the table
data:

```bash
lakesoul worker \
  --bind 0.0.0.0 --port 50051 \
  --warehouse-prefix s3://bucket/warehouse \
  --endpoint http://s3:9000 \
  --s3-bucket bucket \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY"
```

Start one maintenance process with the workers' addresses:

```bash
lakesoul background_maintenance \
  --discovery static \
  --distributed-workers http://worker-0:50051,http://worker-1:50051 \
  --compaction-period-seconds 60 \
  --clean-period-seconds 60 \
  --execution-timeout-seconds 3600 \
  --history-retention-seconds 86400 \
  --discard-retention-seconds 3600 \
  --mirror-namespace lakesoul_meta \
  --exclude-namespace czods \
  --exclude-table default.legacy_table \
  --warehouse-prefix s3://bucket/warehouse \
  --endpoint http://s3:9000 \
  --s3-bucket bucket \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY"
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--compaction-period-seconds` | `60` | Compaction scan and execute period |
| `--clean-period-seconds` | `60` | Cleanup period |
| `--execution-timeout-seconds` | `3600` | Maximum seconds to dispatch and collect worker results for one compaction partition. Discovery and PostgreSQL publication run outside this timeout. |
| `--history-retention-seconds` | `86400` | Age before historical partition versions may be retired, measured on the database clock |
| `--discard-retention-seconds` | `3600` | Grace period for discard entries, and the retained-snapshot protection window |
| `--mirror-namespace` | `lakesoul_meta` | Namespace holding the mirrored source metadata |
| `--include-mirror-namespace` | on | Also compact and clean the mirror tables. |
| `--exclude-namespace` | — | Comma-separated namespaces to skip |
| `--exclude-table` | — | Comma-separated `namespace.table` pairs to skip |
| `--l0-file-num-limit` | `4` | L0 file count that triggers compaction |
| `--discard-page-size` | `100` | Maximum discard rows per page. A tick can process several pages. |
| `--partitions-per-tick` | `100` | Maximum distinct partitions processed per cleanup tick |
| `--partition-ttl` | off | Also drop partitions whose table property `partition.ttl` has expired |
| `--compaction-discovery` | `ivm` | `ivm` maintains expanded mirror views (heads, snapshot refs, file ops, readiness, active files) incrementally and reads candidates from them; `sql` replays the mirror JSON in one full scan per tick. Any IVM failure falls back to `sql`, then to per-partition discovery |
| `--cleanup-discovery` | `ivm` | Partition-cleanup discovery backend: `ivm` maintains per-partition timestamp aggregates over the mirror incrementally; `sql` scans the mirror stats per tick; `legacy` scans and plans against source PostgreSQL directly. Any failure falls back to the next backend |
| `--shadow` | off | Preview cleanup decisions and skip compaction; no metadata or objects change |
| `--metrics-addr` | — | Prometheus listener (`LAKESOUL_MAINTENANCE_METRICS_ADDR`) |
| `--discovery` | inferred | `static` or `kubernetes`; inferred from `--distributed-workers` |

The two loops run concurrently in one process. A SIGTERM cancels both: cleanup
finishes its in-flight page or partition, and compaction stops at the next
partition boundary.

## Compaction

Every compaction period the coordinator reads the latest partition version per
`(table_id, partition_desc)` from the mirror and rotates through the
candidates. By default the mirror expansion (head snapshots expanded to
commit refs, commit file operations, per-partition readiness and the active
file set) is maintained incrementally as IVM views in the mirror namespace
(`compaction_heads`, `compaction_refs`, `compaction_ops`, `compaction_ready`,
`compaction_active`), so a tick only folds the mirror changelog delta since
the last refresh; `--compaction-discovery sql` selects the full-scan replay
instead. Partitions that meet the compaction policy are compacted through
the workers; the result is published to the source metadata database as a
`CompactionCommit`, and the replaced files are inserted into
`discard_compressed_file_info`. Compaction does not delete files.

A candidate whose source version was replaced by a newer `UpdateCommit` or
`CompactionCommit` is skipped and retried on a later scan. Append-only lag is
safe: publication carries the commits that landed after the mirror read
forward, so a mirror that is a few commits behind still compacts.

The coordinator uses a built-in policy. L0 processing starts at four L0 files in a bucket. Rolling is enabled for all eligible tables by default, with a 256 MiB input target for L1 merges. The CLI has no flag for a per-table rolling list or for changing that target. When migrating from Spark, account for any tables you previously left out of rolling.

Rust compaction supports hash-bucketed tables with default merge semantics. Parquet and Vortex (including vortex-compact) blob compaction preserves tagged values and existing packs. Each new data file receives a `.blobref` listing the packs referenced by its input bucket. Every input in a selected blob bucket must have a readable sidecar with a JSON `packs` array, including `[]` for inline-only data. A missing sidecar fails compaction of that partition before the bucket writes any files. Exclude tables that require a custom merge operator with `--exclude-table`.

Use `--exclude-namespace` and `--exclude-table` to keep internal or test
tables out of discovery. Workers can also be discovered from Kubernetes
EndpointSlices; see [distributed execution](operations.md#distributed-execution)
for the shared discovery flags.

## Cleanup

Each cleanup tick runs the discard and partition phases, alternating which goes
first so neither starves.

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
In the same transaction the cleaner enqueues eligible file paths and removes
the retired metadata. Existing discard rows keep their original timestamps.
Candidates and plans are computed from the metadata mirror selected by
`--cleanup-discovery`: the IVM backend maintains oldest/latest/replacement
timestamp aggregates per partition incrementally and evaluates the retention
windows against them each tick, then reads the candidate partition's version
log from the mirror. Applying a plan revalidates it against source PostgreSQL
in the same transaction, so mirror lag can only cause a replan. The mirror
tables' own cleanup still runs on the source-PG path.

**Partition TTL.** With `--partition-ttl`, a partition whose latest version is
older than its table property `partition.ttl` (days) is dropped as a whole.
Its files enter the discard queue and follow the same delayed deletion. TTL
runs first. Applying a TTL plan (or previewing a ready TTL plan in shadow mode)
finishes that partition for the tick. A skipped or deferred TTL plan still
allows history cleanup to be considered.

**Preview.** `--shadow` runs the same discovery and protection checks but does
not delete, fence, sweep leases or acknowledge, and it disables compaction.
Each discard path is logged as `WouldDelete` or `Protected("reason")`, and
partition plans are logged without being applied. Preview reflects the
cleaner's own judgment at one point in time; it is not an independent safety
proof and does not cover changes that land between the protection check and
the physical delete.

:::warning
Execute mode needs the object-store flags. Without `--warehouse-prefix` and the
matching S3 settings, every delete fails with `No suitable object store found`
and the rows stay queued. Only paths under the configured warehouse authority
have a registered store; paths in other buckets fail the same way. `--shadow`
does not exercise deletion, so it cannot detect a missing object-store
configuration.
:::

Run one background maintenance process per metadata database. Do not run the
Rust cleaner and the Flink async clean service against the same discard queue
at the same time; choose one cleaner per database. See
[Async clean service](../../operations/async-clean-service.md) for the Flink
job.

## Discovery cost at scale

Both discovery loops maintain their mirror aggregates incrementally, so a
tick's cost tracks the change since the last tick rather than the total
mirror size. The measurements below are from local bench runs (test-fast
build, local filesystem, December 2026); each round applies one small
delta — one appended commit for compaction, one new partition version for
cleanup — and measures refresh plus scan.

Compaction discovery (10,000 partitions × 20 commits × 5 ops, about 1M
active files; delta = 1 appended commit):

| Configuration | Incremental refresh | Full SQL replay |
| --- | --- | --- |
| 64 buckets, disk cache off, fused chain | ~3.4 s | ~1.2 s |
| 64 buckets, disk cache on (`LAKESOUL_CACHE`, the Helm default), pre-change chain | ~1.9 s | ~1.1 s |

The chain folds the former `compaction_ops` projection away (`is_del` is
derived from `file_op` downstream); recreate existing view tables to pick up
the new chain. Discovery views default to 4 hash buckets, configurable with
`--discovery-view-buckets` (or `LAKESOUL_DISCOVERY_VIEW_BUCKETS`); at the
default 4 buckets the refresh is ~6.6 s (disk cache off) and ~3.5 s (disk
cache on) with the pre-change chain, so raise the bucket count for large
mirrors. The table's cache-on row is the pre-change-chain measurement; the
fused chain has not been re-measured with the cache on.

Cleanup discovery (mirror `partition_info` rows; delta = 1 new version in
one partition):

| Mirror rows | IVM, no delta | IVM, 1-partition delta | SQL scan, no delta | SQL scan, delta |
| --- | --- | --- | --- | --- |
| 200k (10k × 20) | 137 ms | 1.20 s | 144 ms | 113 ms |
| 1M (10k × 100) | 115 ms | 1.83 s | 492 ms | 474 ms |

Reading these numbers:

- Rows scanned and written per incremental round are constant
  (compaction: 1,875 scanned / 840 written at every scale measured),
  independent of mirror size. The full replay scans all 1,000,010 rows.
- IVM refresh time depends on the delta size plus a fixed per-refresh
  overhead (a zero-delta tick costs ~130 ms at any mirror size, for both
  loops). Growing the clean mirror 5× (200k → 1M rows) raised the delta
  refresh only ~1.5× (1.20 s → 1.83 s), while the SQL scan grew ~3.4×.
- At 1M rows on local disk a full SQL replay/scan is still cheaper
  wall-clock than one IVM refresh. The IVM advantage is bounded IO per
  tick: on remote object storage the SQL backend re-reads the whole
  mirror JSON every tick, so its cost grows linearly with total
  metadata, while the IVM cost stays near-constant as the mirror grows.
- Enabling the disk cache roughly halves the compaction refresh. The
  Helm chart does this by default via the cache PVC (see
  `backgroundMaintenance.cache`). With the cache on, the first round
  after bootstrap also builds pk-locator indexes for new files;
  steady-state rounds are stable. At 2M active files the cache-on refresh is
  ~6.9 s against a ~2.1 s replay: rows scanned stay constant, but
  locator take cost grows mildly with file size, so the wall-clock
  crossover against a local full scan is at larger mirrors than
  1–2M rows. The crossover arrives much earlier against remote
  object storage, where the replay re-reads the whole mirror.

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

The process registers as `lakesoul-background-maintenance` and exposes:

- `lakesoul_compaction_candidates_total`
- `lakesoul_compaction_partitions_total{outcome}`
- `lakesoul_compaction_scan_errors_total`
- `lakesoul_compaction_scan_duration_seconds`
- `lakesoul_compaction_tick_duration_seconds`
- `lakesoul_clean_tick_errors_total`

A successful compaction is logged as `published compaction`; a failed one is
logged per partition. Cleanup logs individual delete failures and shadow
decisions. Set `RUST_LOG` to change the log filter.

## Next

- [PostgreSQL subscriptions](subscription.md)
- [Operations](operations.md)
- [Async clean service](../../operations/async-clean-service.md)
- [Global automatic compaction service](../../operations/compaction.md)
