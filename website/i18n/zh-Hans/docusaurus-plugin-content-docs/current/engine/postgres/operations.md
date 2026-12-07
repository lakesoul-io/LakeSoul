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
| `--index-maintenance-executor` | `local` | `local` 监督一个索引维护子进程；`external` 交给独立 Deployment；`off` 关闭 deferred 构建（`LAKESOUL_PG_INDEX_MAINTENANCE_EXECUTOR`） |
| `--index-maintenance-runner` | 关闭 | 只运行 deferred 索引 builder，不启动 PG wire server（等价于 `lakesoul index_runner`） |
| `--index-runner-id` | hostname / pid | 索引 runner 的租约 owner（`LAKESOUL_PG_INDEX_RUNNER_ID`） |
| `--index-maintenance-poll-ms` | `5000` | deferred 索引扫描间隔 |
| `--index-lease-ttl-ms` | `60000` | 租约有效期；构建大索引时由心跳续约 |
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

`--index-maintenance-executor local` 会启动一个 `lakesoul index_runner`
子进程，并在退出后按退避重启。该进程为 `index_maintenance = 'deferred'` 的表
构建 pending 索引；`external` 把它交给独立 Deployment（Helm 的
`indexMaintenance.mode: runner` 会运行 `lakesoul index_runner`）。
runner 会在 `maintenance.lease` 中持有租约，同一时间只有一个 runner 工作。
租约依赖 `script/meta_init.sql` 或 `script/metadata_migrate.py` 安装的
metadata schema。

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

## 下一步

- [压缩与清理](compaction-and-cleanup.md)
- [认证与权限](authentication.md)
- [兼容性](compatibility.md)
- [元数据存储](../../operations/metadata-postgres.md)
- [工作空间与 RBAC](../../operations/workspace-and-rbac.md)
