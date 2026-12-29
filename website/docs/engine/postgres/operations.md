---
sidebar_position: 6
---

# Operations

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## Server flags

The flags below belong to `lakesoul pg_endpoint`. The binary, its `worker`,
`subscribe` and runner roles, and the build commands are introduced in
[Overview](overview.md#the-lakesoul-executable).

| Flag | Default | Meaning |
| --- | --- | --- |
| `--bind` | `127.0.0.1` | Bind address (`LAKESOUL_PG_BIND`) |
| `-p`, `--port` | `5432` | Listen port (`LAKESOUL_PG_PORT`) |
| `--warehouse-prefix` | — | Base location for new table data (`LAKESOUL_WAREHOUSE`) |
| `--endpoint` | — | S3-compatible endpoint (`AWS_ENDPOINT`) |
| `--s3-bucket` | — | Default bucket (`AWS_BUCKET`) |
| `--s3-access-key` | — | Access key (`AWS_ACCESS_KEY_ID`) |
| `--s3-secret-key` | — | Secret key (`AWS_SECRET_ACCESS_KEY`) |
| `--s3-virtual-host-style` | `false` | Use virtual-hosted S3 requests |
| `--worker-threads` | `2` | Tokio worker threads |
| `--metrics-addr` | `127.0.0.1:19090` | Prometheus metrics listener |
| `--no-metrics` | off | Do not start the Prometheus endpoint |
| `--subscription-log-dir` | `LAKESOUL_LOG_DIR` or a temp directory | Logs for supervised subscription processes |
| `--max-connections` | `0` (unlimited) | Concurrent connections |
| `--max-queries-per-user` | `0` | Concurrent statements per user |
| `--max-result-rows` | `0` | Row limit per statement |
| `--max-result-bytes` | `0` | Encoded result size limit per statement |
| `--ivm-default` | off | Start new sessions with `lakesoul.ivm.enabled = on` (`LAKESOUL_PG_IVM_DEFAULT`) |
| `--subscription-executor` | `local` | `local` starts subscriber children in this server; `external` leaves them to `lakesoul subscription_runner` (`LAKESOUL_PG_SUBSCRIPTION_EXECUTOR`) |
| `--subscription-runner` | off | Run only the subscription supervisor, without the PG wire server (equivalent to `lakesoul subscription_runner`) |
| `--runner-id` | hostname / pid | Lease owner for the subscription runner |
| `--runner-poll-ms` | `2000` | Subscription runner reconcile interval |
| `--index-maintenance-executor` | `local` | `local` supervises one unified maintenance child; `external` leaves it to a Deployment; `off` disables the child (`LAKESOUL_PG_INDEX_MAINTENANCE_EXECUTOR`) |
| `--distributed-workers` | — | Comma-separated worker endpoints |
| `--distributed-fallback-to-local` | — | Run a query locally when distributed planning fails |
| `--tls-cert` | — | PEM certificate chain for TLS (`LAKESOUL_PG_TLS_CERT`) |
| `--tls-key` | — | PEM PKCS#8 private key for TLS (`LAKESOUL_PG_TLS_KEY`) |
| `--require-tls` | off | Refuse clients that do not negotiate TLS (`LAKESOUL_PG_REQUIRE_TLS`) |
| `--jwt-auth` | off | Require a LakeSoul JWT as the connection password (`LAKESOUL_PG_JWT_AUTH`) |
| `--rbac` | off | Confine each connection to the token's domain (`LAKESOUL_PG_RBAC`, requires `--jwt-auth`) |

Incremental SQL and distributed execution can be enabled together; every worker
must be built with IVM and the same protocol generation.

IVM is always installed. `--ivm-default` only changes the initial value of the
per-session `lakesoul.ivm.enabled` switch; `SET` still overrides it.

`--subscription-executor external` makes `CREATE/DROP/ALTER SUBSCRIPTION`
control-plane operations in metadata. A separate process must run
`lakesoul subscription_runner`; see
[PostgreSQL subscriptions](subscription.md).

`--index-maintenance-executor local` starts one child
`lakesoul index_maintenance` and restarts it with backoff. The child runs
automatic vector maintenance (catch-up, bounded consolidation, retraining and
GC), deferred text catch-up, and survives as the single background maintenance
owner; `external` leaves that process to a separate Deployment (the Helm chart's
`indexMaintenance.mode: runner`, which runs `lakesoul index_maintenance`).
Vector work is coordinated through the durable `maintenance_queue`; deferred
text catch-up holds a lease in `maintenance.lease`. Both require the metadata
schema from `script/meta_init.sql` or `script/metadata_migrate.py`.

`--jwt-auth` and `--rbac` are covered in
[Authentication and Permissions](authentication.md).

## Runtime limits

Limits are enforced per connection and per statement. A result that exceeds
`--max-result-rows` or `--max-result-bytes` fails the statement instead of
streaming an unbounded result. `--max-queries-per-user` limits concurrent
statements for one user; `--max-connections` limits the process.

## Metrics

The server exposes Prometheus metrics on `--metrics-addr`:

- `lakesoul_query_requests_total`, `lakesoul_query_rows_total`,
  `lakesoul_query_duration_seconds` — query outcomes and latency, labelled by
  outcome.
- `lakesoul_memory_reservation_failures_total` — memory admission failures.
- `lakesoul_worker_discovery_snapshot_age_seconds`,
  `lakesoul_worker_discovery_eligible_workers`,
  `lakesoul_worker_discovery_refresh_failures_total` — distributed discovery.
- `lakesoul_auth_failures_total{reason}` — connections refused during token
  authentication, by reason.

## Cancellation

PostgreSQL cancel requests are honoured: cancelling a query stops the execution
and releases its workers. A cancelled statement does not leave the connection
unusable.

## Logs and tracing

`RUST_LOG` controls the log filter. `LAKESOUL_LOG_DIR` tees logs to a directory
for collection, and `SIGHUP` reloads the filter from
`LAKESOUL_LOG_FILTER_FILE`. OTLP tracing is enabled when the tracing
configuration provides an endpoint.

## Distributed execution

```bash
cargo run -p lakesoul -- pg_endpoint --port 5433 \
  --warehouse-prefix s3://bucket/warehouse \
  --distributed-workers http://127.0.0.1:50051,http://127.0.0.1:50052
```

The coordinator plans across the workers and falls back to local execution only
when `--distributed-fallback-to-local` is set. Kubernetes discovery is available
with `--discovery kubernetes --k8s-worker-service ... --k8s-namespace ...`.

A one-worker deployment raises the default per-stage task cap from one to two,
because a stage with a single task is kept on the coordinator. Set
`--distributed-max-tasks-per-stage` explicitly to use more of the worker's
execution threads; the default preserves one task per worker on deployments with
several workers.

### Configure worker task admission

Set these options on each `lakesoul worker`. Start with the defaults below and
test representative queries, including multi-stage joins, aggregates and
shuffles. Keep the same object store settings as the coordinator.

```bash
lakesoul worker \
  --soft-max-active-tasks 32 \
  --hard-max-active-tasks 64 \
  --admission-queue-size 256 \
  --admission-wait-timeout-secs 60
```

| Flag | Environment variable | Default | Meaning |
| --- | --- | ---: | --- |
| `--soft-max-active-tasks` | `LAKESOUL_WORKER_SOFT_MAX_ACTIVE_TASKS` | 32 | At this many active tasks, new tasks from younger queries wait and sampling is deferred. Zero disables the soft limit. |
| `--hard-max-active-tasks` | `LAKESOUL_WORKER_HARD_MAX_ACTIVE_TASKS` | 64 | Maximum active tasks across all queries on this worker. Must be at least the soft limit. |
| `--admission-queue-size` | `LAKESOUL_WORKER_ADMISSION_QUEUE_SIZE` | 256 | Maximum distinct waiting tasks per worker. Zero immediately rejects any task that would have to wait. |
| `--admission-wait-timeout-secs` | `LAKESOUL_WORKER_ADMISSION_WAIT_TIMEOUT_SECS` | 60 | Positive integer seconds that one `ExecuteTask` request may wait for admission. Execution time is excluded. Configure statement timeouts separately. |

Flags override environment variables. The first three options take nonnegative
integers. For a hard limit only, explicitly set the soft limit to zero or its
default of 32 will still apply. Setting both limits to zero disables task
count limits and leaves worker memory monitoring enabled.

#### Helm worker profiles

The Helm chart provides `workerProfiles` presets selected by `worker.profile`:

```bash
helm upgrade --install lakesoul rust/postgres-lakesoul/helm/lakesoul-pg \
  --set worker.profile=4c8g
```

| Profile | Resources | Threads | Memory limit | Vortex budget | Soft | Hard |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `4c8g` | 4C / 8Gi | 4 | 4Gi | 1Gi | 16 | 32 |
| `8c16g` | 8C / 16Gi | 8 | 8Gi | 2Gi | 32 | 64 |
| `16c32g` | 16C / 32Gi | 16 | 16Gi | 4Gi | 64 | 128 |

Worker Profiles provide default resource and admission settings based on CPU
and memory size. The presets use Guaranteed resources (`requests == limits`) and
follow `soft = CPU * 4`, `hard = CPU * 8`, `memory_limit = Memory * 50%`, and
`vortex_decode_budget = Memory * 12.5%`. Admission thresholds are empirical
initial values; actual capacity depends on query complexity, data distribution,
and storage performance, so adjust them from production monitoring. The `4c8g`
preset is the initial reference; validate larger sizes on the target nodes.
Queue policy is global under `worker.admission`: `queueSize` and
`waitTimeoutSecs` default to `128` and `60` when a profile is selected. When no
profile is selected and those fields are unset, no admission CLI flags are
emitted, preserving the worker defaults (`256`/`60`) and existing
`extraEnv`/`extraArgs` configuration:

```bash
helm upgrade --install lakesoul rust/postgres-lakesoul/helm/lakesoul-pg \
  --set worker.profile=4c8g \
  --set worker.admission.queueSize=256 \
  --set worker.admission.waitTimeoutSecs=120
```

Use `worker.overrides` for partial overrides after profile selection; the
override map is deep-merged over the selected profile and global admission
settings (or explicit `worker.*` fallback) and validated before rendering:

```bash
helm upgrade --install lakesoul rust/postgres-lakesoul/helm/lakesoul-pg \
  --set worker.profile=4c8g \
  --set worker.overrides.admission.softMaxActiveTasks=20
```

Precedence is `worker.overrides > workerProfiles[worker.profile] / global
worker.admission > worker defaults`. When `worker.profile` is empty, set the
explicit `worker.resources`, `worker.threads`, and `worker.execution` values
instead. Overriding resources can break the Guaranteed and profile sizing
assumptions; revalidate after such changes.

#### How tasks are counted

Each worker counts independently. One query can run several stages with
multiple tasks on the same worker. Partition streams for the same task
(`TaskKey`) share a slot. The worker's `--worker-threads` controls runtime
threads and the coordinator's `--distributed-max-tasks-per-stage` caps planned
tasks per stage. Neither caps active tasks across concurrent statements.

For example, with a soft limit of 2 and a hard limit of 4, suppose query A
holds two slots. A younger query B waits. As the oldest query among those
running or waiting on this worker, A can start two more tasks to feed its
downstream stages. If A then asks for another task, the worker rejects it
immediately to avoid waiting on slots A itself holds. B can still wait within
the queue and timeout limits. The queue favors older queries. Once A finishes,
B can become the oldest query.

#### Tuning a deployment

1. **Run a demanding query at low concurrency.** Check the plan, peak memory
   and duration. Leave room between the soft and hard limits for overlapping
   stages. Equal limits remove this headroom.
2. **Increase concurrency gradually.** Track throughput, p95 latency, execution
   pool usage and resident memory (RSS). Under memory pressure, lower the soft
   limit or reduce tasks per stage. If requests frequently wait and memory
   permits, raise the soft limit in small steps and retest. Tasks vary in
   memory consumption, so keep a separate memory budget.
3. **Size the queue for your latency target.** For interactive workloads that
   can wait five seconds per admission, try `--admission-wait-timeout-secs 5`.
   If the caller already rate limits and retries, `--admission-queue-size 0`
   returns busy errors immediately. For batch jobs, start with the default
   queue to absorb bursts. Reduce submission rate or add workers for sustained
   overload.

| Error | What to check |
| --- | --- |
| `worker admission hard limit exceeded` | The oldest query ran out of slots. Check overlapping stages and task distribution. Reduce per-stage parallelism or raise the hard limit if memory permits. A longer timeout cannot help. |
| `worker admission queue full` | The queue was full or disabled. Reduce concurrent submissions. Increase capacity only for short bursts when extra latency is acceptable. |
| `worker admission wait timed out` | A request waited too long for a slot. Check long queries and busy workers before extending the wait within the client's deadline. |

## Next

- [Compaction and cleanup](compaction-and-cleanup.md)
- [Authentication and Permissions](authentication.md)
- [Compatibility](compatibility.md)
- [Metadata store](../../operations/metadata-postgres.md)
- [Workspace and RBAC](../../operations/workspace-and-rbac.md)
