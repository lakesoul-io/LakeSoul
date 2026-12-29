---
sidebar_position: 6
sidebar_label: 运维
---

# 运维

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## 服务参数

下面的参数属于 `lakesoul pg_endpoint`。`lakesoul` 二进制、`worker`、`subscribe`
和 runner 角色，以及构建方式见[概览](overview.md)。

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--bind` | `127.0.0.1` | 绑定地址（`LAKESOUL_PG_BIND`） |
| `-p`、`--port` | `5432` | 监听端口（`LAKESOUL_PG_PORT`） |
| `--warehouse-prefix` | — | 新表数据的基础位置（`LAKESOUL_WAREHOUSE`） |
| `--endpoint` | — | S3 兼容端点（`AWS_ENDPOINT`） |
| `--s3-bucket` | — | 默认 bucket（`AWS_BUCKET`） |
| `--s3-access-key` | — | Access key（`AWS_ACCESS_KEY_ID`） |
| `--s3-secret-key` | — | Secret key（`AWS_SECRET_ACCESS_KEY`） |
| `--s3-virtual-host-style` | `false` | 使用 virtual-hosted S3 请求 |
| `--worker-threads` | `2` | Tokio worker 线程数 |
| `--metrics-addr` | `127.0.0.1:19090` | Prometheus 指标监听地址 |
| `--no-metrics` | 关闭 | 不启动 Prometheus 指标端点 |
| `--subscription-log-dir` | `LAKESOUL_LOG_DIR` 或临时目录 | 受监管订阅进程的日志目录 |
| `--max-connections` | `0`（不限） | 并发连接数 |
| `--max-queries-per-user` | `0` | 每个用户的并发语句数 |
| `--max-result-rows` | `0` | 每条语句的行数上限 |
| `--max-result-bytes` | `0` | 每条语句的编码结果大小上限 |
| `--ivm-default` | 关闭 | 新连接默认 `lakesoul.ivm.enabled = on`（`LAKESOUL_PG_IVM_DEFAULT`） |
| `--subscription-executor` | `local` | `local` 由本进程拉起订阅子进程；`external` 交给 `lakesoul subscription_runner`（`LAKESOUL_PG_SUBSCRIPTION_EXECUTOR`） |
| `--subscription-runner` | 关闭 | 只运行订阅 supervisor，不启动 PG wire server（等价于 `lakesoul subscription_runner`） |
| `--runner-id` | 主机名 / pid | 订阅 runner 的租约 owner |
| `--runner-poll-ms` | `2000` | 订阅 runner 的 reconcile 间隔 |
| `--index-maintenance-executor` | `local` | `local` 监督一个统一维护子进程；`external` 交给独立 Deployment；`off` 关闭该子进程（`LAKESOUL_PG_INDEX_MAINTENANCE_EXECUTOR`） |
| `--distributed-workers` | — | 逗号分隔的 worker 端点 |
| `--distributed-fallback-to-local` | — | 分布式计划失败时本地执行 |
| `--tls-cert` | — | TLS 的 PEM 证书链（`LAKESOUL_PG_TLS_CERT`） |
| `--tls-key` | — | TLS 的 PEM PKCS#8 私钥（`LAKESOUL_PG_TLS_KEY`） |
| `--require-tls` | 关闭 | 拒绝没有协商 TLS 的连接（`LAKESOUL_PG_REQUIRE_TLS`） |
| `--jwt-auth` | 关闭 | 要求连接以 LakeSoul JWT 作为密码（`LAKESOUL_PG_JWT_AUTH`） |
| `--rbac` | 关闭 | 把每条连接限制在 token 的域内（`LAKESOUL_PG_RBAC`，需要 `--jwt-auth`） |

增量 SQL 与分布式执行可以同时启用；每个 worker 都必须启用 IVM，并使用相同的协议版本。

IVM 总是安装；`--ivm-default` 只改变每个连接 `lakesoul.ivm.enabled` 的初始值，
连接仍可用 `SET` 覆盖。

`--subscription-executor external` 使 `CREATE/DROP/ALTER SUBSCRIPTION` 变成
metadata 控制面操作；必须另外运行 `lakesoul subscription_runner`，
详见[PostgreSQL 订阅](subscription.md)。

`--index-maintenance-executor local` 会启动一个 `lakesoul index_maintenance`
子进程，并在退出后按退避重启。该进程统一承担自动向量维护（补建、有界合并、重训与
GC）和延迟文本补建；`external` 把它交给独立 Deployment（Helm 的
`indexMaintenance.mode: runner` 会运行 `lakesoul index_maintenance`）。向量任务
通过持久化 `maintenance_queue` 协调；延迟文本补建在 `maintenance.lease` 中持有租约。
两者依赖 `script/meta_init.sql` 或 `script/metadata_migrate.py` 安装的 metadata
schema。

`--jwt-auth` 与 `--rbac` 详见[认证与权限](authentication.md)。

## 运行时限制

限制按连接和语句生效。结果超过 `--max-result-rows` 或 `--max-result-bytes` 时语句失败，而不是流式返回无界结果。`--max-queries-per-user` 限制单个用户的并发语句；`--max-connections` 限制进程连接数。

## 指标

服务在 `--metrics-addr` 上暴露 Prometheus 指标：

- `lakesoul_query_requests_total`、`lakesoul_query_rows_total`、`lakesoul_query_duration_seconds` —— 查询结果和延迟，按 outcome 标注。
- `lakesoul_memory_reservation_failures_total` —— 内存准入失败。
- `lakesoul_worker_discovery_snapshot_age_seconds`、`lakesoul_worker_discovery_eligible_workers`、`lakesoul_worker_discovery_refresh_failures_total` —— 分布式发现。
- `lakesoul_auth_failures_total{reason}` —— token 认证阶段被拒绝的连接，按原因区分。

## 取消

PostgreSQL cancel 请求会被处理：取消查询会停止执行并释放 worker。被取消的语句不会让连接不可用。

## 日志与 tracing

`RUST_LOG` 控制日志过滤器。`LAKESOUL_LOG_DIR` 把日志复制到目录供采集，`SIGHUP` 会从 `LAKESOUL_LOG_FILTER_FILE` 重新加载过滤器。tracing 配置提供 endpoint 时会启用 OTLP。

## 分布式执行

```bash
cargo run -p lakesoul -- pg_endpoint --port 5433 \
  --warehouse-prefix s3://bucket/warehouse \
  --distributed-workers http://127.0.0.1:50051,http://127.0.0.1:50052
```

coordinator 会跨 worker 计划；只有在设置 `--distributed-fallback-to-local` 时才会回退到本地执行。Kubernetes 发现使用 `--discovery kubernetes --k8s-worker-service ... --k8s-namespace ...`。

单 worker 部署会把默认的每 stage task 上限从 1 提升到 2，因为只有一个 task 的 stage 会留在 coordinator。要使用 worker 的更多执行线程，请显式设置 `--distributed-max-tasks-per-stage`；多 worker 部署仍保持每个 worker 一个 task 的默认值。

### 配置 worker 任务准入

在每个 `lakesoul worker` 进程上设置以下参数。建议先用默认值压测典型查询，尤其是包含多阶段 JOIN、聚合和 shuffle 的查询。下面的命令显式写出了默认值，部署时请沿用与 coordinator 一致的对象存储配置。

```bash
lakesoul worker \
  --soft-max-active-tasks 32 \
  --hard-max-active-tasks 64 \
  --admission-queue-size 256 \
  --admission-wait-timeout-secs 60
```

| 命令行参数 | 环境变量 | 默认值 | 含义 |
| --- | --- | ---: | --- |
| `--soft-max-active-tasks` | `LAKESOUL_WORKER_SOFT_MAX_ACTIVE_TASKS` | 32 | 活跃任务数达到软上限时，较新查询的新任务排队，采样任务推迟。设为 0 关闭软上限。 |
| `--hard-max-active-tasks` | `LAKESOUL_WORKER_HARD_MAX_ACTIVE_TASKS` | 64 | 单个 worker 上所有查询共享的活跃任务上限。必须大于或等于软上限。 |
| `--admission-queue-size` | `LAKESOUL_WORKER_ADMISSION_QUEUE_SIZE` | 256 | 每个 worker 最多允许多少个不同的任务等待。设为 0 时，凡是需要排队的任务都会立即被拒绝。 |
| `--admission-wait-timeout-secs` | `LAKESOUL_WORKER_ADMISSION_WAIT_TIMEOUT_SECS` | 60 | 单次 `ExecuteTask` 请求等待准入的最长秒数，正整数。任务开始执行后不再计时，整条 SQL 的超时需另行配置。 |

命令行参数优先于同名配置的环境变量。前三项均为非负整数。只设硬上限时，请显式把软上限设为 0，否则默认软上限 32 仍然生效。两个上限都设为 0 可关闭任务数限制，worker 仍然监控内存。

#### Helm worker profile

Helm chart 提供 `workerProfiles` 预设，通过 `worker.profile` 选择：

```bash
helm upgrade --install lakesoul rust/postgres-lakesoul/helm/lakesoul-pg \
  --set worker.profile=4c8g
```

| Profile | 资源 | 线程 | 内存上限 | Vortex 预算 | Soft | Hard |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `4c8g` | 4C / 8Gi | 4 | 4Gi | 1Gi | 16 | 32 |
| `8c16g` | 8C / 16Gi | 8 | 8Gi | 2Gi | 32 | 64 |
| `16c32g` | 16C / 32Gi | 16 | 16Gi | 4Gi | 64 | 128 |

Worker Profile 提供基于 CPU 和内存规格的默认资源配置。预设使用
Guaranteed 资源（`requests == limits`），并按 `soft = CPU * 4`、
`hard = CPU * 8`、`memory_limit = Memory * 50%`、
`vortex_decode_budget = Memory * 12.5%` 计算。任务准入阈值为经验初始值，
实际承载能力受查询复杂度、数据分布和存储性能影响，建议根据生产环境监控
结果进行调整。`4c8g` 为初始参考预设；更大规格请在目标节点验证。
排队策略由全局 `worker.admission` 管理：选择 profile 时，
`queueSize` 和 `waitTimeoutSecs` 默认分别为 `128` 和 `60`。未选择 profile
且这两个字段未设置时，不会下发 admission CLI 参数，保留 Worker 默认值
（`256`/`60`）以及已有的 `extraEnv`/`extraArgs` 配置：

```bash
helm upgrade --install lakesoul rust/postgres-lakesoul/helm/lakesoul-pg \
  --set worker.profile=4c8g \
  --set worker.admission.queueSize=256 \
  --set worker.admission.waitTimeoutSecs=120
```

选择 profile 后如需覆盖单项字段，使用 `worker.overrides`；它会在 profile
和全局 admission 配置（或显式 `worker.*` 回落值）之上深合并，并在渲染前校验：

```bash
helm upgrade --install lakesoul rust/postgres-lakesoul/helm/lakesoul-pg \
  --set worker.profile=4c8g \
  --set worker.overrides.admission.softMaxActiveTasks=20
```

优先级为 `worker.overrides > workerProfiles[worker.profile] / 全局 worker.admission > Worker 默认值`。
`worker.profile` 为空时，使用显式的 `worker.resources`、`worker.threads` 和
`worker.execution` 配置。覆盖资源会破坏 Guaranteed 和 profile 规格假设，
修改后需要重新验证内存和准入限制。

#### 怎样计算并发量

每个 worker 独立计数。一个查询可跨多个阶段，每个阶段都可能在同一 worker 上运行多个任务。同一任务（`TaskKey`）的多个分区流共用一个名额。调节 `--worker-threads` 会改变运行时线程数，调节 coordinator 的 `--distributed-max-tasks-per-stage` 会改变单阶段计划任务数。两者都不能直接限定多条 SQL 的总并发任务数。

例如软上限为 2、硬上限为 4，查询 A 在该 worker 上已占用两个名额。较新的查询 B 需要等待。A 作为该 worker 活跃和等待查询中最早的查询，还可以启动两个任务，让依赖上游数据的阶段继续推进。如果此时 A 再请求一个新任务，worker 会立即拒绝，以免 A 等待自己占用的名额。B 仍可在队列容量和等待时间允许的范围内等待。队列优先处理较早的查询，A 完成后 B 可以成为最早的查询。

#### 推荐调优步骤

1. **先验证单条重查询。** 在低并发下运行最复杂的 SQL，检查执行计划、内存峰值和耗时。给软、硬上限之间留出余量，让多个阶段能同时推进。两者相等时没有这部分余量。
2. **再逐步增加并发。** 同时观察吞吐量、P95 延迟、执行内存池和进程常驻内存（RSS）。内存紧张时先降低软上限或减少每阶段任务数。内存充足但排队频繁时，小幅提高软上限后复测。每个任务的内存用量不同，任务数限制不能替代内存预算。
3. **按延迟目标设置队列。** 例如交互查询最多愿意为单次准入等待 5 秒，可先试 `--admission-wait-timeout-secs 5`。上游已有重试和限流时，可用 `--admission-queue-size 0` 快速返回繁忙错误。批处理允许短时积压时先保留默认队列，持续过载时应降低提交速率或扩容。

| 报错 | 排查和处理 |
| --- | --- |
| `worker admission hard limit exceeded` | 最早查询也用完了名额。检查阶段重叠和任务分布，降低每阶段并行度，或在确认内存充足后提高硬上限。加长等待时间对此无效。 |
| `worker admission queue full` | 需要等待时队列已满或被禁用。先减少同时提交的查询，仅在短时突发且允许增加延迟时扩大队列。 |
| `worker admission wait timed out` | 请求在规定时间内未获得名额。检查长查询和繁忙 worker，确认客户端剩余等待时间后再考虑延长超时。 |

## 下一步

- [压缩与清理](compaction-and-cleanup.md)
- [认证与权限](authentication.md)
- [兼容性](compatibility.md)
- [元数据存储](../../operations/metadata-postgres.md)
- [工作空间与 RBAC](../../operations/workspace-and-rbac.md)
