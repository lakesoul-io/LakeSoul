---
sidebar_position: 5.5
sidebar_label: 使用 Helm 部署
---

# 使用 Helm 部署

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

从 GitHub Container Registry（GHCR）安装 `lakesoul` Chart，默认部署一个兼容
PostgreSQL 协议的协调器和两个 Worker。本例使用外部 PostgreSQL 存储元数据，
使用兼容 S3 的对象存储保存表数据。

## 准备集群

使用 Helm 3.8 或更高版本，并将 `kubectl` 指向 Kubernetes 1.27 或更高版本的集群。
对于新建的 PostgreSQL 14+ 元数据库，先用
[`meta_init.sql`](https://github.com/lakesoul-io/LakeSoul/blob/main/script/meta_init.sql)
初始化。确保集群能访问元数据库和对象存储桶。

如果命名空间尚不存在，先创建它。将示例中的地址和桶名替换为实际值，并在终端设置
`PG_PASSWORD`、`AWS_ACCESS_KEY_ID` 和 `AWS_SECRET_ACCESS_KEY`。
如果已有这两个 Secret，可跳过此步。

```bash
kubectl create namespace lakesoul
kubectl -n lakesoul create secret generic lakesoul-metadata \
  --from-literal=pg-url='jdbc:postgresql://metadata:5432/lakesoul?stringtype=unspecified' \
  --from-literal=pg-username=lakesoul \
  --from-literal=pg-password="$PG_PASSWORD"

kubectl -n lakesoul create secret generic lakesoul-warehouse \
  --from-literal=warehouse='s3://bucket/warehouse' \
  --from-literal=aws-endpoint='https://s3.example.com' \
  --from-literal=aws-bucket='bucket' \
  --from-literal=aws-access-key-id="$AWS_ACCESS_KEY_ID" \
  --from-literal=aws-secret-access-key="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=aws-s3-virtual-host-style='true'
```

## 下载并检查 Chart

示例使用官方 `lakesoul-io` 仓库，版本为 `1.0.0`。如果包是私有的，先用有读取
权限的账号执行 `helm registry login ghcr.io`。

```bash
VERSION=1.0.0
CHART="./lakesoul-${VERSION}.tgz"
helm pull oci://ghcr.io/lakesoul-io/charts/lakesoul --version "$VERSION"
helm show chart "$CHART"
```

将以下内容保存为 `lakesoul-values.yaml`。`4c8g` 为**每个 Worker** 申请
4 核 CPU 和 8 GiB 内存。Chart 版本与容器镜像标签独立，生产环境建议将
`image.tag` 从默认的 `latest` 改为经过验证的发布版本。

```yaml
metadata:
  existingSecret: lakesoul-metadata
warehouse:
  existingSecret: lakesoul-warehouse
worker:
  profile: 4c8g
```

## 安装并验证

先在本地渲染并检查资源清单，确认后再安装。

```bash
helm template lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml
```

```bash
helm upgrade --install lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml --wait
kubectl -n lakesoul get pods
kubectl -n lakesoul port-forward svc/lakesoul-lakesoul-coordinator 5432:5432
```

保持端口转发运行，在另一个终端测试连接。

```bash
psql "postgresql://postgres@127.0.0.1:5432/default" -c 'SELECT 1;'
```

## 核心配置

下面按组件说明主要配置项。完整参数列表见
[`helm/lakesoul/values.yaml`](https://github.com/lakesoul-io/LakeSoul/blob/main/helm/lakesoul/values.yaml)；
可通过 `-f` 或 `--set` 覆盖。

### 全局配置

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `image.repository` | `ghcr.io/lakesoul-io/lakesoul` | Coordinator、Worker 和维护/订阅 Runner 使用的镜像仓库。 |
| `image.tag` | `latest` | 镜像标签；生产环境建议固定到经过验证的版本。 |
| `image.pullPolicy` | `IfNotPresent` | 镜像拉取策略。 |
| `image.pullSecrets` | `[]` | 私有镜像仓库拉取凭证。 |
| `nameOverride` / `fullnameOverride` | `""` | 覆盖 Chart 名称或生成资源名前缀。 |
| `serviceAccount.create` | `true` | 为各组件创建 ServiceAccount。 |
| `serviceAccount.coordinatorName` / `workerName` / `runnerName` | `""` | 使用已有 ServiceAccount；留空时使用 Chart 生成的名称。 |
| `serviceAccount.imagePullSecrets` | `[]` | 添加到生成 ServiceAccount 的镜像拉取凭证。 |

### 元数据 PostgreSQL

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `metadata.existingSecret` | `""` | 已有 Secret，包含 `pg-url`、`pg-username`、`pg-password`；生产环境推荐使用。 |
| `metadata.url` / `username` / `password` | `""` | `existingSecret` 为空时使用的内联连接配置；`url` 为 JDBC 格式。 |
| `metadata.initSchema` | `false` | 通过 Job 对外部数据库执行 `meta_init.sql`。 |
| `metadata.psqlUrl` | `""` | `initSchema` Job 使用的 libpq 格式连接串。 |
| `metadata.initImage` | `postgres:18` | 初始化 Schema Job 使用的镜像。 |
| `metadata.postgresql.enabled` | `false` | 部署 Chart 内置的单副本 PostgreSQL StatefulSet；仅用于开发/评估。 |
| `metadata.postgresql.image` | `postgres:18` | 内置 PostgreSQL 镜像。 |
| `metadata.postgresql.database` / `username` | `lakesoul` / `lakesoul` | 内置 PostgreSQL 的数据库名和用户名。 |
| `metadata.postgresql.password` | `""` | 开启内置 PostgreSQL 时必填。 |
| `metadata.postgresql.existingSecret` | `""` | 使用已有 Secret 代替 Chart 创建的 PostgreSQL Secret。 |
| `metadata.postgresql.persistence.size` / `storageClassName` | `10Gi` / `""` | 数据 PVC 大小和 StorageClass（留空使用集群默认）。 |
| `metadata.postgresql.resources` | requests 250m / 512Mi；limits 2 CPU / 2Gi | 内置 PostgreSQL 的资源请求和限制。 |

### 表数据仓库

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `warehouse.type` | `s3` | `s3` 使用 S3 兼容存储；`pvc` 仅用于单节点评估。 |
| `warehouse.prefix` | `""` | Warehouse URI 前缀；内联 S3 配置时默认为 `s3://<bucket>/warehouse`。 |
| `warehouse.existingSecret` | `""` | 已有 Secret，包含 `warehouse`、`aws-endpoint`、`aws-bucket`、`aws-access-key-id`、`aws-secret-access-key`、`aws-s3-virtual-host-style`。 |
| `warehouse.s3.endpoint` / `bucket` | `""` | 内联配置的 S3 兼容端点和桶名。 |
| `warehouse.s3.accessKeyId` / `secretAccessKey` | `""` | 内联 S3 凭证。 |
| `warehouse.s3.virtualHostStyle` | `false` | 是否使用 virtual-hosted-style S3 URL。 |
| `warehouse.pvc.existingClaim` | `""` | `warehouse.type=pvc` 时使用的已有 PVC。 |
| `warehouse.pvc.size` | `50Gi` | 本地 warehouse PVC 大小。 |
| `warehouse.pvc.storageClassName` | `""` | 本地 PVC 的 StorageClass（留空使用集群默认）。 |
| `warehouse.pvc.accessModes` | `[ReadWriteOnce]` | 本地 warehouse PVC 访问模式。 |

### Coordinator

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `coordinator.replicas` | `1` | 必须为 `1`，Schema 会拒绝其他值。 |
| `coordinator.service.type` / `port` | `ClusterIP` / `5432` | PostgreSQL wire Service 类型和端口。 |
| `coordinator.resources` | requests 500m / 1Gi；limits 2 CPU / 4Gi | CPU 和内存请求/限制。 |
| `coordinator.threads` | `4` | 传给 `--worker-threads` 的线程数。 |
| `coordinator.execution.memoryLimit` | `2Gi` | 执行内存池上限（`--memory-limit`）。 |
| `coordinator.execution.vortexDecodeBudget` | `512Mi` | Vortex 解码预算（`--vortex-decode-budget`）。 |
| `coordinator.scratch.storageClass` / `size` | `""` / `20Gi` | Scratch PVC 的 StorageClass 和大小。 |
| `coordinator.extraEnv` / `extraArgs` | `[]` / `[]` | 额外环境变量和 CLI 参数。 |
| `coordinator.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | 空 | 调度和 Pod 元数据控制。 |

### Worker

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `worker.replicas` | `2` | Worker 副本数。 |
| `worker.service.port` | `50051` | Worker Flight Service 端口。 |
| `worker.profile` | `""` | 选择 `workerProfiles` 预设（`4c8g`、`8c16g` 或 `16c32g`）；为空时使用下面的显式字段。 |
| `worker.overrides` | `{}` | 在 profile/全局 admission 选择之后应用的局部深合并覆盖。 |
| `worker.resources` | requests 500m / 2Gi；limits 4 CPU / 8Gi | 未选择 profile 时的 Worker Pod 资源。 |
| `worker.threads` | `4` | 未选择 profile 时的 Worker 线程数。 |
| `worker.execution.memoryLimit` | `4Gi` | 执行内存池上限；需小于容器内存限制。 |
| `worker.execution.vortexDecodeBudget` | `1Gi` | Vortex 解码预算。 |
| `worker.admission.queueSize` | 未设置 | 全局准入队列长度。profile 模式默认 `128`；未选 profile 时只有显式设置才下发（Worker 默认 `256`）。 |
| `worker.admission.waitTimeoutSecs` | 未设置 | 全局准入等待超时（秒）。profile 模式默认 `60`；未选 profile 时只有显式设置才下发（Worker 默认 `60`）。 |
| `worker.scratch.storageClass` / `size` | `""` / `40Gi` | Scratch PVC 的 StorageClass 和大小。 |
| `worker.extraEnv` / `extraArgs` | `[]` / `[]` | 额外环境变量和 CLI 参数。 |
| `worker.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | 空 | 调度和 Pod 元数据控制。 |

预设值、准入优先级和覆盖校验见下文 [Worker 规格](#worker-规格)。

### 分布式执行

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `distributed.discovery` | `kubernetes` | Worker 发现方式：`kubernetes` 或 `static`。 |
| `distributed.workerService` | `""` | 覆盖用于发现的 Worker Service 名称。 |
| `distributed.staticWorkers` | `[]` | `discovery=static` 时的 Worker URL 列表。 |
| `distributed.pollIntervalSeconds` | `5` | 发现轮询间隔（秒）。 |
| `distributed.maxStalenessSeconds` | `30` | 发现状态允许的最大过期时间（秒）。 |
| `distributed.fallbackLocal` | `false` | 分布式计划无法执行时是否回退到 Coordinator 本地执行；生产建议保持 `false`，失败时直接报错。 |
| `distributed.targetPartitions` | `4` | 扫描目标分区数。 |
| `distributed.bytesPerPartition` | `16777216` | 每个分区目标字节数（16 MiB）。 |
| `distributed.maxTasksPerStage` | `0` | 每个 stage 规划的最大 Worker 任务数；`0` 表示不限制。 |
| `distributed.locality` | `false` | 是否启用 Worker 本地性感知规划。 |

### IVM 与鉴权

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `ivm.defaultEnabled` | `true` | 新会话默认的 `lakesoul.ivm.enabled` 值。 |
| `ivm.viewParallelism` | `1` | IVM 视图并行度。 |
| `ivm.maxActiveTasks` | `4` | IVM 最大活跃任务数。 |
| `ivm.maxDerivedSteps` | `64` | IVM 最大派生步骤数。 |
| `ivm.stateIndex` | `auto` | IVM 状态索引模式。 |
| `ivm.internalFileFormat` | `vortex` | IVM 状态内部文件格式。 |
| `ivm.rebuildRatio` / `topkMaterializeBytes` | `""` | 可选调优覆盖项；留空使用应用默认值。 |
| `auth.jwt` | `false` | 开启 JWT 鉴权；开启后 `helm test` 不会创建测试 Pod。 |
| `auth.rbac` | `false` | 开启 RBAC。 |
| `auth.rbacDomain` | `""` | RBAC 域。 |

### 订阅与后台维护

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `subscriptions.mode` | `runner` | `runner` 使用独立 Subscription Runner Deployment；`coordinator` 在 Coordinator 内启动子进程，要求 `coordinator.replicas=1`。 |
| `subscriptions.logDir` | `/var/log/lakesoul/subscriptions` | Runner Pod 中的订阅日志目录。 |
| `subscriptions.runner.replicas` | `1` | Subscription Runner 副本数。 |
| `subscriptions.runner.resources` | requests 250m / 512Mi；limits 2 CPU / 4Gi | Runner 资源。 |
| `subscriptions.runner.threads` | `2` | Runner 工作线程数。 |
| `subscriptions.runner.execution.memoryLimit` | `2Gi` | Runner 执行内存上限。 |
| `subscriptions.runner.execution.vortexDecodeBudget` | `512Mi` | Runner Vortex 解码预算。 |
| `subscriptions.runner.pollMs` | `2000` | Runner 轮询间隔（毫秒）。 |
| `subscriptions.runner.extraEnv` / `extraArgs` | `[]` / `[]` | Runner 额外环境变量和 CLI 参数。 |
| `subscriptions.runner.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | 空 | Runner 调度和 Pod 元数据控制。 |
| `indexMaintenance.mode` | `runner` | `runner` 部署独立索引维护 Deployment；`coordinator` 在 Coordinator 内运行一个子进程；`off` 关闭后台索引维护。 |
| `indexMaintenance.runner.replicas` | `1` | 索引维护 Runner 副本数。 |
| `indexMaintenance.runner.resources` | requests 250m / 512Mi；limits 2 CPU / 4Gi | Runner 资源。 |
| `indexMaintenance.runner.extraEnv` / `extraArgs` | `[]` / `[]` | Runner 额外环境变量和 CLI 参数。 |
| `indexMaintenance.runner.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | 空 | Runner 调度和 Pod 元数据控制。 |
| `backgroundMaintenance.enabled` | `false` | 开启 compaction/cleanup 维护；同一元数据库只能在一个 release 中开启。 |
| `backgroundMaintenance.replicas` | `1` | 必须为 `1`。 |
| `backgroundMaintenance.compactionPeriodSeconds` / `cleanPeriodSeconds` | `60` / `60` | Compaction 和 cleanup 周期（秒）。 |
| `backgroundMaintenance.executionTimeoutSeconds` | `3600` | 维护执行超时（秒）。 |
| `backgroundMaintenance.historyRetentionSeconds` / `discardRetentionSeconds` | `86400` / `3600` | 历史版本和丢弃文件保留时间（秒）。 |
| `backgroundMaintenance.includeMirrorNamespace` / `mirrorNamespace` | `true` / `lakesoul_meta` | 是否同时维护镜像 Namespace。 |
| `backgroundMaintenance.l0FileNumLimit` / `threads` | `4` / `4` | L0 compaction 文件数上限和工作线程数。 |
| `backgroundMaintenance.resources` | requests 250m / 1Gi；limits 2 CPU / 4Gi | 维护 Pod 资源。 |
| `backgroundMaintenance.scratch.storageClass` / `size` | `""` / `20Gi` | Scratch PVC 的 StorageClass 和大小。 |
| `backgroundMaintenance.extraEnv` / `extraArgs` | `[]` / `[]` | 额外环境变量和 CLI 参数。 |
| `backgroundMaintenance.cache.enabled` | `true` | 是否创建并挂载维护磁盘缓存 PVC。 |
| `backgroundMaintenance.cache.existingClaim` | `""` | 维护缓存使用的已有 PVC。 |
| `backgroundMaintenance.cache.storageClassName` / `size` / `accessModes` | `""` / `10Gi` / `[ReadWriteOnce]` | 缓存 PVC 配置。 |
| `backgroundMaintenance.cache.path` | `/var/cache/lakesoul` | 缓存挂载路径及 `LAKESOUL_CACHE_PATH`。 |
| `backgroundMaintenance.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | 空 | 维护组件调度和 Pod 元数据控制。 |

### 可观测性与集群控制

Coordinator 和 Worker 的指标端点始终暴露在端口 `19090` 和 `19091`。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `observability.serviceMonitor.enabled` | `false` | 创建 Prometheus Operator `ServiceMonitor` 资源，需要已安装 CRD。 |
| `observability.serviceMonitor.interval` | `15s` | 抓取间隔。 |
| `observability.serviceMonitor.labels` | `{}` | 添加到 ServiceMonitor 的额外 labels。 |
| `observability.tracing.otlpEndpoint` | `""` | Coordinator 的 OTLP 追踪端点；留空关闭导出。 |
| `networkPolicy.enabled` | `false` | 创建 NetworkPolicy 资源。 |
| `networkPolicy.apiServerCidr` / `metadataCidr` / `objectStoreCidr` / `sourcePostgresCidr` | `""` | 开启 NetworkPolicy 时允许的 CIDR；留空表示该类 egress 不限制。 |
| `pdb.worker.enabled` / `minAvailable` | `false` / `1` | Worker PodDisruptionBudget。 |
| `tests.enabled` / `tests.image` | `true` / `postgres:18` | Chart 连接测试 Pod；开启 `auth.jwt` 时不会创建。 |

## Worker 规格

在 `lakesoul-values.yaml` 中通过 `worker.profile` 选择预设规格。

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
helm upgrade lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml \
  --set worker.profile=4c8g \
  --set worker.admission.queueSize=256 \
  --set worker.admission.waitTimeoutSecs=120
```

选择 profile 后如需覆盖单项字段，使用 `worker.overrides`；它会在 profile
和全局 admission 配置（或显式 `worker.*` 回落值）之上深合并，并在渲染前校验：

```bash
helm upgrade lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml \
  --set worker.profile=4c8g \
  --set worker.overrides.admission.softMaxActiveTasks=20
```

选择 profile 或通过 `worker.overrides.admission` 可配置的准入字段：

| 字段 | 可设置位置 | 说明 |
| --- | --- | --- |
| `softMaxActiveTasks` | `workerProfiles` / `worker.overrides.admission` | 活跃任务软上限；超过后有新任务排队，最老的查询可使用 hard headroom。 |
| `hardMaxActiveTasks` | `workerProfiles` / `worker.overrides.admission` | 活跃任务硬上限；必须大于等于 `softMaxActiveTasks`。 |
| `queueSize` | `worker.admission` / `worker.overrides.admission` | 准入队列长度（选择 profile 时默认 `128`）。 |
| `waitTimeoutSecs` | `worker.admission` / `worker.overrides.admission` | 准入队列最大等待时间（秒，选择 profile 时默认 `60`）。 |

Schema 只接受三个内置 profile 名（`4c8g`、`8c16g`、`16c32g`）；需要按 release
微调时使用 `worker.overrides`。不要在 `worker.extraArgs` 中再传准入参数，渲染时
检测到重复的准入 flag 会直接失败。

优先级为 `worker.overrides > workerProfiles[worker.profile] / 全局 worker.admission > Worker 默认值`。
`worker.profile` 为空时，使用显式的 `worker.resources`、`worker.threads` 和
`worker.execution` 配置。覆盖资源会破坏 Guaranteed 和 profile 规格假设，
修改后需要重新验证内存和准入限制。

## 测试与发布

Chart 校验由 GitHub Actions 执行：

- `.github/workflows/helm-lint.yml`：`helm/**` 或该 workflow 修改时执行
  `helm lint` 和 `helm template`。
- `.github/workflows/helm-test.yml`：在 kind 集群中用 `values-dev.yaml` 实际部署
  Chart，等待 Pod Ready 后执行带重试的 `helm test`。由 `helm/**` 修改触发的
  PR/push 测试使用 `dev-latest` 镜像；每日定时 `LakeSoul Endpoint Image` 构建
  成功后通过 `workflow_run` 触发，测试该次构建提交对应的 `dev-<commit-sha>` 镜像和
  同一提交的 Chart。每日运行用于回归确认 LakeSoul 运行时改动不会破坏 Helm
  Chart，也支持手动 dispatch。
- `.github/workflows/helm-release.yml`：手动 dispatch 或推送
  `helmchart-v<Chart.yaml version>` tag 时打包并推送到
  `oci://ghcr.io/<owner>/charts/lakesoul`；tag 会与
  `helm/lakesoul/Chart.yaml` 的版本校验。

本地检查：

```bash
helm lint helm/lakesoul -f helm/lakesoul/values-dev.yaml
helm template lakesoul helm/lakesoul -f helm/lakesoul/values-dev.yaml
```
