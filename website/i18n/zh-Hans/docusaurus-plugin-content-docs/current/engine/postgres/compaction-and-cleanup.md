---
sidebar_position: 7.5
sidebar_label: 压缩与清理
---

# 压缩与清理

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul background_maintenance` 是 `lakesoul` 二进制的长期运行子命令，用于维护表的存储状态。一个进程同时运行压缩协调器和清理循环，与 `pg_endpoint`、`worker` 子命令使用同一个元数据 PostgreSQL 库和对象存储，本身不提供 SQL 服务。

| 循环 | 作用 | 是否删除对象 |
| --- | --- | --- |
| 压缩 | 合并批/流写入产生的小文件 | 否，只把被替换的文件写入 discard 队列 |
| 清理 | 退休历史分区版本、执行 `partition.ttl`、删除到期的 discard 对象 | 是 |

## 准备工作

- 用仓库已有的 `script/meta_init.sql` 或 `script/metadata_migrate.py` 初始化元数据 schema，详见[元数据存储](../../operations/metadata-postgres.md)。
- 设置 `LAKESOUL_PG_URL`、`LAKESOUL_PG_USERNAME`、`LAKESOUL_PG_PASSWORD` 指向元数据库；下面的示例省略了这些环境变量。
- 配置对象存储：`--warehouse-prefix` 以及 S3 endpoint、bucket 和密钥。所有读写表文件的进程必须使用相同配置。
- 压缩的候选来自 `lakesoul_meta` 命名空间下的元数据镜像。镜像放在同一个元数据库里：把 `LAKESOUL_PG_URL` 指向该库，具体步骤见 `script/metadata-mirror/README.md`。
- 压缩至少需要一个 worker（`lakesoul worker`）；没有配置 worker discovery 时，进程启动会直接报错退出。

## 构建二进制

在仓库根目录构建：

```bash
# worker、endpoint、subscriber 和 background maintenance 共用一个二进制
cargo build --release -p lakesoul --bin lakesoul
```

产物在 `rust/target/release/`。在每个启动服务的 shell 中加入 `PATH`：

```bash
export PATH="$PWD/rust/target/release:$PATH"
```

`lakesoul background_maintenance` 会启用执行层的 `ivm` feature，因此协议版本和 `lakesoul worker` 一致。worker 和 maintenance 如果来自不同构建，协调器会丢弃所有 worker。

## Background maintenance

首先启动一个或多个 worker。它们必须能访问元数据库和表数据：

```bash
lakesoul worker \
  --bind 0.0.0.0 --port 50051 \
  --warehouse-prefix s3://bucket/warehouse \
  --endpoint http://s3:9000 \
  --s3-bucket bucket \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY"
```

然后使用 worker 地址启动一个 maintenance 进程：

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

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--compaction-period-seconds` | `60` | 压缩扫描和执行周期 |
| `--clean-period-seconds` | `60` | 清理周期 |
| `--execution-timeout-seconds` | `3600` | 单个分区从派发 Worker 到收齐结果的最长秒数。候选发现和 PG 提交在这个超时范围之外。 |
| `--history-retention-seconds` | `86400` | 历史分区版本可以退休的年龄，按数据库时钟计算 |
| `--discard-retention-seconds` | `3600` | discard 行的宽限期，同时也是保留快照的保护窗口 |
| `--mirror-namespace` | `lakesoul_meta` | 存放源元数据镜像的命名空间 |
| `--include-mirror-namespace` | 开启 | 同时压缩和清理镜像表。 |
| `--exclude-namespace` | — | 逗号分隔的跳过命名空间 |
| `--exclude-table` | — | 逗号分隔的 `namespace.table` 跳过列表 |
| `--l0-file-num-limit` | `4` | 触发压缩的 L0 文件数 |
| `--discard-page-size` | `100` | 每页最多读取的 discard 行数，一轮可处理多页。 |
| `--partitions-per-tick` | `100` | 每轮最多处理的不同分区数 |
| `--partition-ttl` | 关闭 | 同时清理 `partition.ttl` 已到期的分区 |
| `--compaction-discovery` | `ivm` | `ivm` 增量维护展开的 mirror 视图（heads、snapshot refs、file ops、就绪状态、active 文件集）并从中读取候选；`sql` 每 tick 全量回放 mirror JSON。任一 IVM 失败都会回退到 `sql`，再回退到逐分区发现 |
| `--cleanup-discovery` | `ivm` | 分区清理发现后端：`ivm` 在 mirror 上增量维护每个分区的 timestamp 聚合；`sql` 每 tick 扫描 mirror 统计；`legacy` 直接扫描并规划源 PostgreSQL。任一失败都会回退到下一后端 |
| `--shadow` | 关闭 | 只预览清理决策并跳过压缩，不修改元数据和对象存储 |
| `--metrics-addr` | — | Prometheus 监听地址（`LAKESOUL_MAINTENANCE_METRICS_ADDR`） |
| `--discovery` | 自动推断 | `static` 或 `kubernetes`；给了 `--distributed-workers` 会推断为 `static` |

两个循环在同一个进程里并发运行。收到 SIGTERM 时两者都会取消：清理先完成当前页或分区，压缩在下一个分区边界停止。

## 压缩

每个压缩周期，协调器从镜像读取每个 `(table_id, partition_desc)` 的最新版本，并轮转候选。满足压缩策略的分区通过 worker 执行压缩，结果以 `CompactionCommit` 写回源元数据库，被替换的文件写入 `discard_compressed_file_info`。压缩本身不删除文件。

如果候选在源库中已经被新的 `UpdateCommit` 或 `CompactionCommit` 替换，会被跳过并在后续扫描中重试。只追加的落后是安全的：发布路径会把镜像读取之后落地的提交携带到新快照里，因此落后几个提交的镜像仍然可以压缩。

协调器使用内置策略。一个桶的 L0 文件达到 4 个时开始处理 L0。默认对所有符合条件的表启用 rolling，L1 每组合并的输入目标为 256 MiB。当前 CLI 没有设置 rolling 表名单或调整该目标的参数。从 Spark 迁移时，需要核对原先哪些表启用了 rolling。

Rust 压缩支持使用默认合并语义的 hash 分桶表。Parquet 和 Vortex（含 vortex-compact）blob 表压缩时保留原有的编码值和 pack，每个新数据文件的 `.blobref` 记录输入桶引用的 pack。选中桶的每个输入文件都必须有可读的 sidecar，其中包含 JSON 数组 `packs`；即使全部值都是 inline，也要写 `packs: []`。缺少 sidecar 时，该桶在写文件前报错，该分区本次压缩失败。依赖自定义 merge operator 的表应通过 `--exclude-table` 排除。

使用 `--exclude-namespace` 和 `--exclude-table` 将内部表或测试表排除在发现范围之外。worker 也可以通过 Kubernetes EndpointSlice 发现；通用发现参数见[分布式执行](operations.md#分布式执行)。

## 清理

每轮执行 discard 和 partition 两个阶段，并交替两个阶段的执行顺序，避免任一阶段长期得不到执行。

**discard 阶段。** 按源 PG 时钟计算，从 `discard_compressed_file_info.timestamp` 起经过 `--discard-retention-seconds`，该行就进入删除检查。候选若被以下任一项保护，就不会删除：pinned commit；保留的分区快照（pinned、时间未知、在 retention 窗口内、最新版本、或 IVM cursor/pending 引用）；以及 vector 表上未过期的 reader lease。通过检查的路径会删除对象和 `.blobref` sidecar，成功后 ack 对应的队列行；删除失败的行留在队列里，下一轮重试。

**partition 阶段。** cleaner 使用 `partition_info.timestamp` 判断历史版本的年龄。版本超过历史保留窗口、早于符合清理条件的 `UpdateCommit` 或 `CompactionCommit`，并通过保护检查后，才可以清理。cleaner 在同一事务中将需要清理的文件路径加入 discard 队列，并删除已淘汰的元数据。路径已在队列中时，保留原队列时间。候选与计划由 `--cleanup-discovery` 选择的后端从元数据镜像计算：IVM 后端增量维护每个分区的 oldest/latest/replacement timestamp 聚合，每 tick 对其求值保留窗口，再从镜像读取候选分区的版本日志。应用计划时会在同一事务内对源 PostgreSQL 复验，因此镜像滞后只会导致重规划。镜像表自身的清理仍走源 PG 路径。

**分区 TTL。** 开启 `--partition-ttl` 后，如果分区最新版本的时间早于表属性 `partition.ttl`（天），整个分区会被删除。文件同样进入 discard 队列并延迟删除。同一分区优先检查 TTL。执行模式成功应用 TTL 计划，或预览模式得到可执行的 TTL 计划后，本轮结束该分区的处理。TTL 跳过或延期时，仍会检查该分区的历史版本。

**预览。** `--shadow` 使用同一套发现和保护检查，但不删除、不 fence、不清 lease、不 ack，并且关闭压缩。每条 discard 路径输出 `WouldDelete` 或 `Protected("原因")`，partition 计划只打印不执行。预览代表 cleaner 在某一时刻的判断，不是独立的安全证明，也无法覆盖保护检查之后、真正删除之前新产生的 pin/reader。

:::warning
execute 模式必须带对象存储参数。没有 `--warehouse-prefix` 和对应的 S3 配置时，每次删除都会报 `No suitable object store found`，队列行不会 ack。只有配置的 warehouse authority 下的路径有已注册的 store，其他 bucket 的路径同样会失败。`--shadow` 不执行删除，因此发现不了缺少对象存储配置的问题。
:::

每个元数据库运行一个 background maintenance 进程。不要同时使用 Rust cleaner 和 Flink async clean service 处理同一个 discard 队列；同一个库只选一个清理进程。Flink 侧说明见[异步清理服务](../../operations/async-clean-service.md)。

## 规模下发现成本

两个发现循环都在镜像上增量维护聚合，因此每 tick 的成本取决于与上次 tick 之间的增量，而不是镜像总量。下表来自本地 bench（test-fast 构建、本地文件系统、2026 年 12 月）：每轮施加一个小增量（compaction 为追加 1 个 commit，cleanup 为单个分区新增 1 个版本），测量刷新与扫描耗时。

压缩发现（10,000 分区 × 20 commit × 5 op，约 100 万 active 文件；增量为追加 1 个 commit）：

| 配置 | 增量刷新 | 全量 SQL 回放 |
| --- | --- | --- |
| 64 buckets，磁盘缓存关，融合链路 | ~3.4 s | ~1.2 s |
| 64 buckets，磁盘缓存开（`LAKESOUL_CACHE`，Helm 默认），改动前链路 | ~1.9 s | ~1.1 s |

链路已去掉原 `compaction_ops` 投影视图（`is_del` 改为在下游从 `file_op` 推导）；已有视图表需要重建才能采用新的链路。发现视图默认使用 4 个 hash bucket，可通过 `--discovery-view-buckets`（或 `LAKESOUL_DISCOVERY_VIEW_BUCKETS`）配置；使用默认的 4 个 bucket 与改动前链路时，同一刷新 cache 关约 6.6 s、cache 开约 3.5 s，大镜像应提高 bucket 数。表中 cache 开一行是改动前链路的测量结果；融合链路开启 cache 后尚未重新测量。

清理发现（镜像 `partition_info` 行数；增量为单个分区新增 1 个版本）：

| 镜像行数 | IVM 无增量 | IVM 单分区增量 | SQL 无增量 | SQL 单分区增量 |
| --- | --- | --- | --- | --- |
| 200k（10k × 20） | 137 ms | 1.20 s | 144 ms | 113 ms |
| 1M（10k × 100） | 115 ms | 1.83 s | 492 ms | 474 ms |

如何读这些数字：

- 每轮增量扫描/写入的行数恒定（compaction 在各测量规模均为扫描 1,875 行、写入 840 行），与镜像大小无关；全量回放扫描全部 1,000,010 行。
- IVM 刷新耗时取决于增量大小加固定的每轮刷新开销（零增量 tick 在任何镜像规模下约 130 ms，两个循环相同）。清理镜像扩大 5 倍（200k → 1M 行）时，增量刷新仅增长约 1.5 倍（1.20 s → 1.83 s），而 SQL 扫描增长约 3.4 倍。
- 在本地磁盘 1M 行规模下，全量 SQL 回放/扫描的墙钟时间仍低于一次 IVM 刷新。IVM 的优势是每 tick 的 IO 有界：镜像位于远程对象存储时，SQL 后端每 tick 都要重读整个镜像 JSON，成本随元数据总量线性增长，而 IVM 成本在镜像增长时保持近似恒定。
- 打开磁盘缓存后压缩刷新约减半。Helm chart 通过 cache PVC 默认打开（见 `backgroundMaintenance.cache`）。cache 开启时，bootstrap 后的第一轮还会为新文件构建 pk locator 索引；稳态轮次稳定。2M active 文件时，cache 开启的刷新约 6.9 s，vs 全量回放约 2.1 s：扫描行数保持恒定，但 locator take 成本随文件大小温和增长，因此在本地全量扫描面前的墙钟交叉点在大于 1–2M 行的镜像规模；镜像位于远程对象存储时，交叉点会早得多，因为回放每次都要重读整个镜像。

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

进程注册为 `lakesoul-background-maintenance`，暴露：

- `lakesoul_compaction_candidates_total`
- `lakesoul_compaction_partitions_total{outcome}`
- `lakesoul_compaction_scan_errors_total`
- `lakesoul_compaction_scan_duration_seconds`
- `lakesoul_compaction_tick_duration_seconds`
- `lakesoul_clean_tick_errors_total`

压缩成功会记录 `published compaction`，失败按分区记录。清理会输出单条删除失败和 shadow 决策的日志。日志过滤用 `RUST_LOG`。

## 下一步

- [PostgreSQL 订阅](subscription.md)
- [运维](operations.md)
- [异步清理服务](../../operations/async-clean-service.md)
- [全局自动压缩服务](../../operations/compaction.md)
