---
sidebar_position: 5.5
sidebar_label: 使用 Helm 部署
---

# 使用 Helm 部署

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

从 GitHub Container Registry（GHCR）安装 `lakesoul-pg` Chart，默认部署一个兼容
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

将 `OWNER` 设为发布 Chart 的 GitHub 组织或用户名。示例假设 `lakesoul-io`
已发布 `0.1.0`。如果包是私有的，先用有读取权限的账号执行
`helm registry login ghcr.io`。

```bash
OWNER=lakesoul-io
VERSION=0.1.0
CHART="./lakesoul-pg-${VERSION}.tgz"
helm pull "oci://ghcr.io/${OWNER}/charts/lakesoul-pg" --version "$VERSION"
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
kubectl -n lakesoul port-forward svc/lakesoul-lakesoul-pg-coordinator 5432:5432
```

保持端口转发运行，在另一个终端测试连接。

```bash
psql "postgresql://postgres@127.0.0.1:5432/default" -c 'SELECT 1;'
```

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

优先级为 `worker.overrides > workerProfiles[worker.profile] / 全局 worker.admission > Worker 默认值`。
`worker.profile` 为空时，使用显式的 `worker.resources`、`worker.threads` 和
`worker.execution` 配置。覆盖资源会破坏 Guaranteed 和 profile 规格假设，
修改后需要重新验证内存和准入限制。
