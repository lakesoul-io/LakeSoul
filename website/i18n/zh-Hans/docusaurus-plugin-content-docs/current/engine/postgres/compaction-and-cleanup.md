---
sidebar_position: 7.5
sidebar_label: 压缩与清理
---

# 压缩与清理

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul-compaction` 和 `lakesoul-clean` 是长期运行的 Rust 服务，用于维护表的存储状态。它们和 `postgres-lakesoul`、worker 使用同一个元数据 PostgreSQL 库和对象存储，本身不提供 SQL 服务。

| 服务 | 作用 | 是否删除对象 |
| --- | --- | --- |
| `lakesoul-compaction` | 合并批/流写入产生的小文件 | 否，只把被替换的文件写入 discard 队列 |
| `lakesoul-clean` | 退休历史分区版本、执行 `partition.ttl`、删除到期的 discard 对象 | 是 |

## 准备工作

- 用仓库已有的 `script/meta_init.sql` 或 `script/metadata_migrate.py` 初始化元数据 schema，详见[元数据存储](../../operations/metadata-postgres.md)。
- 设置 `LAKESOUL_PG_URL`、`LAKESOUL_PG_USERNAME`、`LAKESOUL_PG_PASSWORD` 指向元数据库；下面的示例省略了这些环境变量。
- 配置对象存储：`--warehouse-prefix` 以及 S3 endpoint、bucket 和密钥。所有读写表文件的进程必须使用相同配置。
- 压缩的候选来自 `lakesoul_meta` 命名空间下的元数据镜像。按 `script/metadata-mirror/README.md` 搭好镜像，把 `LAKESOUL_PG_URL` 指向源元数据库，把 `LAKESOUL_PG_SECONDARY_URL` 指向镜像库。单机测试时，如果同一个库里已有 `lakesoul_meta` 表，两处也可以指向同一个库。
- 压缩至少需要一个 worker（`lakesoul worker`）；没有配置 worker discovery 时，协调器启动会直接报错退出。

## 构建二进制

在仓库根目录构建：

```bash
# 压缩协调器和清理器（同一个 crate，两个 bin）
cargo build --release -p lakesoul-datafusion --features ivm \
  --bin lakesoul-compaction --bin lakesoul-clean

# 压缩 worker（执行端，统一二进制）
cargo build --release -p lakesoul --bin lakesoul
```

产物在 `rust/target/release/`。在每个启动服务的 shell 中加入 `PATH`：

```bash
export PATH="$PWD/rust/target/release:$PATH"
```

- `lakesoul-compaction`：压缩协调器，必须有至少一个可发现的 worker（`lakesoul worker`）；构建时必须带 `ivm` feature。
- `lakesoul-clean`：清理器，不需要 worker；只跑清理时可以只构建 `--bin lakesoul-clean`，不必构建 worker。
- `lakesoul worker`：压缩执行端，由统一二进制 `lakesoul` 的 `worker` 子命令提供；固定启用 IVM；可以单独构建或复用已部署实例，但协议版本必须和协调器一致，否则协调器会丢弃所有 worker。

## 压缩

首先启动一个或多个 worker。它们必须能访问源元数据库和表数据：

```bash
lakesoul worker \
  --bind 0.0.0.0 --port 50051 \
  --warehouse-prefix s3://bucket/warehouse \
  --endpoint http://s3:9000 \
  --s3-bucket bucket \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY"
```

然后使用 worker 地址启动协调器：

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

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--period-seconds` | `60` | 扫描和执行周期 |
| `--execution-timeout-seconds` | `3600` | 单个分区从派发 Worker 到收齐结果的最长秒数。候选发现和 PG 提交在这个超时范围之外。 |
| `--mirror-namespace` | `lakesoul_meta` | 存放源元数据镜像的命名空间 |
| `--exclude-namespace` | — | 逗号分隔的跳过命名空间 |
| `--exclude-table` | — | 逗号分隔的 `namespace.table` 跳过列表 |
| `--metrics-addr` | — | Prometheus 监听地址（`LAKESOUL_COMPACTION_METRICS_ADDR`） |
| `--discovery` | 自动推断 | `static` 或 `kubernetes`；给了 `--distributed-workers` 会推断为 `static` |

每个周期，协调器从镜像读取每个 `(table_id, partition_desc)` 的最新版本，并轮转候选。满足压缩策略的分区通过 worker 执行压缩，结果以 `CompactionCommit` 写回源元数据库，被替换的文件写入 `discard_compressed_file_info`。压缩本身不删除文件。

协调器使用内置策略。一个桶的 L0 文件达到 4 个时开始处理 L0。默认对所有符合条件的表启用 rolling，L1 每组合并的输入目标为 256 MiB。当前 CLI 没有设置 rolling 表名单或调整该目标的参数。从 Spark 迁移时，需要核对原先哪些表启用了 rolling。

Rust 压缩支持使用默认合并语义的 hash 分桶表。Parquet 和 Vortex（含 vortex-compact）blob 表压缩时保留原有的编码值和 pack，每个新数据文件的 `.blobref` 记录输入桶引用的 pack。选中桶的每个输入文件都必须有可读的 sidecar，其中包含 JSON 数组 `packs`；即使全部值都是 inline，也要写 `packs: []`。缺少 sidecar 时，该桶在写文件前报错，该分区本次压缩失败。依赖自定义 merge operator 的表应通过 `--exclude-table` 排除。

使用 `--exclude-namespace` 和 `--exclude-table` 将内部表、镜像表或测试表排除在发现范围之外。如果候选在源库中已经过期（镜像落后），会被跳过并在后续扫描中重试。

worker 也可以通过 Kubernetes EndpointSlice 发现；通用发现参数见[分布式执行](operations.md#分布式执行)。

## 清理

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

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--period-seconds` | `60` | 清理周期 |
| `--history-retention-seconds` | 必填 | 历史分区版本可以退休的年龄，按数据库时钟计算 |
| `--discard-retention-seconds` | 必填 | discard 行的宽限期，同时也是保留快照的保护窗口 |
| `--discard-page-size` | `100` | 每页最多读取的 discard 行数，一轮可处理多页。 |
| `--partitions-per-tick` | `100` | 每轮最多处理的不同分区数，同一分区同时检查 TTL 和历史版本只计一次。 |
| `--partition-ttl` | 关闭 | 同时清理 `partition.ttl` 已到期的分区 |
| `--shadow` | 关闭 | 只预览，不修改元数据和对象存储 |
| `--metrics-addr` | — | Prometheus 监听地址 |

每轮执行 discard 和 partition 两个阶段，并交替两个阶段的执行顺序，避免任一阶段长期得不到执行。

**discard 阶段。** 按源 PG 时钟计算，从 `discard_compressed_file_info.timestamp` 起经过 `--discard-retention-seconds`，该行就进入删除检查。候选若被以下任一项保护，就不会删除：pinned commit；保留的分区快照（pinned、时间未知、在 retention 窗口内、最新版本、或 IVM cursor/pending 引用）；以及 vector 表上未过期的 reader lease。通过检查的路径会删除对象和 `.blobref` sidecar，成功后 ack 对应的队列行；删除失败的行留在队列里，下一轮重试。

**partition 阶段。** cleaner 使用 `partition_info.timestamp` 判断历史版本的年龄。版本超过历史保留窗口、早于符合清理条件的 `UpdateCommit` 或 `CompactionCommit`，并通过保护检查后，才可以清理。cleaner 在同一事务中将需要清理的文件路径加入 discard 队列，并删除已淘汰的元数据。路径已在队列中时，保留原队列时间。

**分区 TTL。** 开启 `--partition-ttl` 后，如果分区最新版本的时间早于表属性 `partition.ttl`（天），整个分区会被删除。文件同样进入 discard 队列并延迟删除。同一分区优先检查 TTL。执行模式成功应用 TTL 计划，或预览模式得到可执行的 TTL 计划后，本轮结束该分区的处理。TTL 跳过或延期时，仍会检查该分区的历史版本。

**预览。** `--shadow` 使用同一套发现和保护检查，但不删除、不 fence、不清 lease、不 ack。每条 discard 路径输出 `WouldDelete` 或 `Protected("原因")`，partition 计划只打印不执行。预览代表 cleaner 在某一时刻的判断，不是独立的安全证明，也无法覆盖保护检查之后、真正删除之前新产生的 pin/reader。

:::warning
execute 模式必须带对象存储参数。没有 `--warehouse-prefix` 和对应的 S3 配置时，每次删除都会报 `No suitable object store found`，队列行不会 ack。只有配置的 warehouse authority 下的路径有已注册的 store，其他 bucket 的路径同样会失败。`--shadow` 不执行删除，因此发现不了缺少对象存储配置的问题。
:::

每个元数据库运行一个 `lakesoul-clean`。进程收到 SIGTERM 时会先完成当前页或分区，再退出。

不要同时使用 Rust cleaner 和 Flink async clean service 处理同一个 discard 队列；同一个库只选一个清理进程。Flink 侧说明见[异步清理服务](../../operations/async-clean-service.md)。

## retention 配置

- `--discard-retention-seconds` 覆盖最长的读者：查询、快照读、IVM 回放或 vector 索引租约。它也是保留分区快照的保护窗口。
- `--history-retention-seconds` 对应需要保留的 time travel 历史。超过这个窗口的数据可能从元数据中消失。
- `partition.ttl` 是表级属性，单位是天，属于数据生命周期策略，和两个全局 retention 参数相互独立。

例如，将两个窗口都设为 1 小时：10:00 写入的版本在 12:00 被清理；旧文件最早进入删除检查的时间取决于其 discard 记录：

| 旧文件的入队情况 | 最早进入删除检查的时间 |
| --- | --- |
| 历史清理在 12:00 首次将路径入队 | 13:00 |
| Rust 压缩已在 11:30 将路径入队 | 12:30 |

到期后，cleaner 在扫描到该行并通过保护检查后才会实际删除。已解析旧路径的查询如果运行时间超过宽限期，仍可能无法读取文件。从 Spark 切换清理服务时，还应核对已有 discard 行的时间。Spark 可能写入文件原始的修改时间，因此最近被替换的旧文件可能在 Rust 首轮扫描时即进入删除检查。

## 可观测性

`lakesoul-compaction` 暴露：

- `lakesoul_compaction_candidates_total`
- `lakesoul_compaction_partitions_total{outcome}`
- `lakesoul_compaction_scan_errors_total`
- `lakesoul_compaction_scan_duration_seconds`
- `lakesoul_compaction_tick_duration_seconds`

`lakesoul-clean` 暴露 `lakesoul_clean_tick_errors_total`，并输出单条删除失败和 shadow 决策的日志。压缩成功会记录 `published compaction`，失败按分区记录。日志过滤用 `RUST_LOG`。

## 下一步

- [PostgreSQL 订阅](subscription.md)
- [运维](operations.md)
- [异步清理服务](../../operations/async-clean-service.md)
- [全局自动压缩服务](../../operations/compaction.md)
