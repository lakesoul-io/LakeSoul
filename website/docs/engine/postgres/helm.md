---
sidebar_position: 5.5
---

# Deploy with Helm

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

Install the `lakesoul` chart from GitHub Container Registry (GHCR) to run
one PostgreSQL wire coordinator and two workers. This example uses external
PostgreSQL for metadata and S3-compatible storage for table data.

## Prepare the cluster

Use Helm 3.8 or later and point `kubectl` at a Kubernetes 1.27 or later cluster.
Initialize a new PostgreSQL 14+ metadata database with
[`meta_init.sql`](https://github.com/lakesoul-io/LakeSoul/blob/main/script/meta_init.sql).
The cluster must be able to reach the database and the warehouse bucket.

Create the namespace if needed. Replace the example endpoints and bucket,
and set `PG_PASSWORD`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in your shell.
If the two Secrets already exist, skip this step.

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

## Download and inspect the chart

Use the official `lakesoul-io` repository. This example uses version `1.0.0`.
For a private package, run `helm registry login ghcr.io` with an account that
can read it.

```bash
VERSION=1.0.0
CHART="./lakesoul-${VERSION}.tgz"
helm pull oci://ghcr.io/lakesoul-io/charts/lakesoul --version "$VERSION"
helm show chart "$CHART"
```

Save the following as `lakesoul-values.yaml`. The `4c8g` profile requests
4 CPUs and 8 GiB **per worker**. The chart version and container image tag
are independent. For production, set `image.tag` to a tested release instead
of the default `latest`.

```yaml
metadata:
  existingSecret: lakesoul-metadata
warehouse:
  existingSecret: lakesoul-warehouse
worker:
  profile: 4c8g
```

## Install and verify

Review the rendered manifests before applying them.

```bash
helm template lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml
```

```bash
helm upgrade --install lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml --wait
kubectl -n lakesoul get pods
kubectl -n lakesoul port-forward svc/lakesoul-lakesoul-coordinator 5432:5432
```

Keep port forwarding running and test the connection in another terminal.

```bash
psql "postgresql://postgres@127.0.0.1:5432/default" -c 'SELECT 1;'
```

## Core configuration

The tables below summarize the main chart values by section. The complete
value list lives in
[`helm/lakesoul/values.yaml`](https://github.com/lakesoul-io/LakeSoul/blob/main/helm/lakesoul/values.yaml);
override values with `-f` or `--set`.

### Global

| Key | Default | Description |
| --- | --- | --- |
| `image.repository` | `ghcr.io/lakesoul-io/lakesoul` | Image repository used by the coordinator, workers, and runners. |
| `image.tag` | `latest` | Image tag. Pin a tested release in production. |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy. |
| `image.pullSecrets` | `[]` | Pull secrets for private images. |
| `nameOverride` / `fullnameOverride` | `""` | Override the chart name or generated resource prefix. |
| `serviceAccount.create` | `true` | Create per-component service accounts. |
| `serviceAccount.coordinatorName` / `workerName` / `runnerName` | `""` | Existing service account names; empty generates names. |
| `serviceAccount.imagePullSecrets` | `[]` | Pull secrets added to the generated service accounts. |

### Metadata PostgreSQL

| Key | Default | Description |
| --- | --- | --- |
| `metadata.existingSecret` | `""` | Existing Secret with keys `pg-url`, `pg-username`, and `pg-password`. Recommended for production. |
| `metadata.url` / `username` / `password` | `""` | Inline connection settings when `existingSecret` is empty. `url` is JDBC-formatted. |
| `metadata.initSchema` | `false` | Run `meta_init.sql` from a Job against an external database. |
| `metadata.psqlUrl` | `""` | libpq-style URL used by the `initSchema` Job. |
| `metadata.initImage` | `postgres:18` | Image used by the schema-init Job. |
| `metadata.postgresql.enabled` | `false` | Deploy the bundled single-replica PostgreSQL StatefulSet. Development/evaluation only. |
| `metadata.postgresql.image` | `postgres:18` | Image for the bundled PostgreSQL. |
| `metadata.postgresql.database` / `username` | `lakesoul` / `lakesoul` | Database and user for the bundled PostgreSQL. |
| `metadata.postgresql.password` | `""` | Required when the bundled PostgreSQL is enabled. |
| `metadata.postgresql.existingSecret` | `""` | Existing Secret for the bundled PostgreSQL instead of a chart-created Secret. |
| `metadata.postgresql.persistence.size` / `storageClassName` | `10Gi` / `""` | Data PVC size and storage class (empty uses the cluster default). |
| `metadata.postgresql.resources` | requests 250m / 512Mi; limits 2 CPU / 2Gi | Resource requests and limits for the bundled PostgreSQL. |

### Warehouse

| Key | Default | Description |
| --- | --- | --- |
| `warehouse.type` | `s3` | `s3` for S3-compatible storage; `pvc` only for single-node evaluation. |
| `warehouse.prefix` | `""` | Warehouse URI prefix; defaults to `s3://<bucket>/warehouse` for inline S3 settings. |
| `warehouse.existingSecret` | `""` | Existing Secret with keys `warehouse`, `aws-endpoint`, `aws-bucket`, `aws-access-key-id`, `aws-secret-access-key`, and `aws-s3-virtual-host-style`. |
| `warehouse.s3.endpoint` / `bucket` | `""` | S3-compatible endpoint and bucket for inline configuration. |
| `warehouse.s3.accessKeyId` / `secretAccessKey` | `""` | Inline S3 credentials. |
| `warehouse.s3.virtualHostStyle` | `false` | Use virtual-hosted-style S3 URLs. |
| `warehouse.pvc.existingClaim` | `""` | Existing PVC when `warehouse.type=pvc`. |
| `warehouse.pvc.size` | `50Gi` | Size of the local warehouse PVC. |
| `warehouse.pvc.storageClassName` | `""` | Storage class for the local PVC (empty uses the cluster default). |
| `warehouse.pvc.accessModes` | `[ReadWriteOnce]` | Access modes for the local warehouse PVC. |

### Coordinator

| Key | Default | Description |
| --- | --- | --- |
| `coordinator.replicas` | `1` | Must be `1`; the schema rejects other values. |
| `coordinator.service.type` / `port` | `ClusterIP` / `5432` | PostgreSQL wire Service type and port. |
| `coordinator.resources` | requests 500m / 1Gi; limits 2 CPU / 4Gi | CPU and memory requests/limits. |
| `coordinator.threads` | `4` | Worker threads passed as `--worker-threads`. |
| `coordinator.execution.memoryLimit` | `2Gi` | Execution memory pool limit (`--memory-limit`). |
| `coordinator.execution.vortexDecodeBudget` | `512Mi` | Vortex decode budget (`--vortex-decode-budget`). |
| `coordinator.scratch.storageClass` / `size` | `""` / `20Gi` | Scratch PVC storage class and size. |
| `coordinator.extraEnv` / `extraArgs` | `[]` / `[]` | Additional environment variables and CLI arguments. |
| `coordinator.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | empty | Scheduling and Pod metadata controls. |

### Worker

| Key | Default | Description |
| --- | --- | --- |
| `worker.replicas` | `2` | Number of worker replicas. |
| `worker.service.port` | `50051` | Worker Flight Service port. |
| `worker.profile` | `""` | Select a preset from `workerProfiles` (`4c8g`, `8c16g`, or `16c32g`); empty uses the explicit fields below. |
| `worker.overrides` | `{}` | Partial deep-merge overrides applied after profile/global admission selection. |
| `worker.resources` | requests 500m / 2Gi; limits 4 CPU / 8Gi | Worker Pod resources when no profile is selected. |
| `worker.threads` | `4` | Worker threads when no profile is selected. |
| `worker.execution.memoryLimit` | `4Gi` | Execution memory pool limit; keep it below the container memory limit. |
| `worker.execution.vortexDecodeBudget` | `1Gi` | Vortex decode budget. |
| `worker.admission.queueSize` | unset | Global admission queue size. Profile mode defaults to `128`; without a profile it is only passed when set (worker default `256`). |
| `worker.admission.waitTimeoutSecs` | unset | Global admission wait timeout. Profile mode defaults to `60`; without a profile it is only passed when set (worker default `60`). |
| `worker.scratch.storageClass` / `size` | `""` / `40Gi` | Scratch PVC storage class and size. |
| `worker.extraEnv` / `extraArgs` | `[]` / `[]` | Additional environment variables and CLI arguments. |
| `worker.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | empty | Scheduling and Pod metadata controls. |

See [Worker profiles](#worker-profiles) below for preset values, admission
precedence, and override validation.

### Distributed execution

| Key | Default | Description |
| --- | --- | --- |
| `distributed.discovery` | `kubernetes` | Worker discovery mode: `kubernetes` or `static`. |
| `distributed.workerService` | `""` | Override the worker Service name used for discovery. |
| `distributed.staticWorkers` | `[]` | Worker URLs when `discovery=static`. |
| `distributed.pollIntervalSeconds` | `5` | Discovery polling interval. |
| `distributed.maxStalenessSeconds` | `30` | Maximum accepted staleness of discovery state. |
| `distributed.fallbackLocal` | `false` | Fall back to coordinator-local execution when distributed planning cannot run; keep `false` to fail instead. |
| `distributed.targetPartitions` | `4` | Target scan partition count. |
| `distributed.bytesPerPartition` | `16777216` | Byte target per partition (16 MiB). |
| `distributed.maxTasksPerStage` | `0` | Maximum planned worker tasks per stage; `0` disables the limit. |
| `distributed.locality` | `false` | Enable worker locality-aware planning. |

### IVM and authentication

| Key | Default | Description |
| --- | --- | --- |
| `ivm.defaultEnabled` | `true` | Default `lakesoul.ivm.enabled` value for new sessions. |
| `ivm.viewParallelism` | `1` | IVM view parallelism. |
| `ivm.maxActiveTasks` | `4` | Maximum active IVM tasks. |
| `ivm.maxDerivedSteps` | `64` | Maximum derived IVM steps. |
| `ivm.stateIndex` | `auto` | IVM state index mode. |
| `ivm.internalFileFormat` | `vortex` | Internal file format for IVM state. |
| `ivm.rebuildRatio` / `topkMaterializeBytes` | `""` | Optional tuning overrides; empty uses application defaults. |
| `auth.jwt` | `false` | Enable JWT authentication. `helm test` is skipped when enabled. |
| `auth.rbac` | `false` | Enable RBAC. |
| `auth.rbacDomain` | `""` | RBAC domain. |

### Subscriptions and maintenance

| Key | Default | Description |
| --- | --- | --- |
| `subscriptions.mode` | `runner` | `runner` runs a separate subscription runner Deployment; `coordinator` runs children inside the coordinator and requires `coordinator.replicas=1`. |
| `subscriptions.logDir` | `/var/log/lakesoul/subscriptions` | Subscription log directory in the runner Pod. |
| `subscriptions.runner.replicas` | `1` | Subscription runner replicas. |
| `subscriptions.runner.resources` | requests 250m / 512Mi; limits 2 CPU / 4Gi | Runner resources. |
| `subscriptions.runner.threads` | `2` | Runner worker threads. |
| `subscriptions.runner.execution.memoryLimit` | `2Gi` | Runner execution memory limit. |
| `subscriptions.runner.execution.vortexDecodeBudget` | `512Mi` | Runner Vortex decode budget. |
| `subscriptions.runner.pollMs` | `2000` | Runner polling interval in milliseconds. |
| `subscriptions.runner.extraEnv` / `extraArgs` | `[]` / `[]` | Additional runner environment variables and CLI arguments. |
| `subscriptions.runner.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | empty | Runner scheduling and Pod metadata controls. |
| `indexMaintenance.mode` | `runner` | `runner` deploys a separate index-maintenance Deployment; `coordinator` runs one child in the coordinator; `off` disables background index maintenance. |
| `indexMaintenance.runner.replicas` | `1` | Index-maintenance runner replicas. |
| `indexMaintenance.runner.resources` | requests 250m / 512Mi; limits 2 CPU / 4Gi | Runner resources. |
| `indexMaintenance.runner.extraEnv` / `extraArgs` | `[]` / `[]` | Additional runner environment variables and CLI arguments. |
| `indexMaintenance.runner.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | empty | Runner scheduling and Pod metadata controls. |
| `backgroundMaintenance.enabled` | `false` | Enable compaction and cleanup. Enable in exactly one release per metadata database. |
| `backgroundMaintenance.replicas` | `1` | Must be `1`. |
| `backgroundMaintenance.compactionPeriodSeconds` / `cleanPeriodSeconds` | `60` / `60` | Compaction and cleanup periods in seconds. |
| `backgroundMaintenance.executionTimeoutSeconds` | `3600` | Maintenance execution timeout in seconds. |
| `backgroundMaintenance.historyRetentionSeconds` / `discardRetentionSeconds` | `86400` / `3600` | History and discarded-file retention in seconds. |
| `backgroundMaintenance.includeMirrorNamespace` / `mirrorNamespace` | `true` / `lakesoul_meta` | Also maintain the mirror namespace. |
| `backgroundMaintenance.l0FileNumLimit` / `threads` | `4` / `4` | L0 compaction file limit and worker threads. |
| `backgroundMaintenance.resources` | requests 250m / 1Gi; limits 2 CPU / 4Gi | Maintenance Pod resources. |
| `backgroundMaintenance.scratch.storageClass` / `size` | `""` / `20Gi` | Scratch PVC storage class and size. |
| `backgroundMaintenance.extraEnv` / `extraArgs` | `[]` / `[]` | Additional environment variables and CLI arguments. |
| `backgroundMaintenance.cache.enabled` | `true` | Provision and mount the maintenance disk cache PVC. |
| `backgroundMaintenance.cache.existingClaim` | `""` | Existing PVC for the maintenance cache. |
| `backgroundMaintenance.cache.storageClassName` / `size` / `accessModes` | `""` / `10Gi` / `[ReadWriteOnce]` | Cache PVC settings. |
| `backgroundMaintenance.cache.path` | `/var/cache/lakesoul` | Cache mount path and `LAKESOUL_CACHE_PATH`. |
| `backgroundMaintenance.nodeSelector` / `tolerations` / `affinity` / `podAnnotations` | empty | Maintenance scheduling and Pod metadata controls. |

### Observability and cluster controls

Coordinator and worker metrics endpoints are always exposed on ports `19090`
and `19091`.

| Key | Default | Description |
| --- | --- | --- |
| `observability.serviceMonitor.enabled` | `false` | Create Prometheus Operator `ServiceMonitor` resources. Requires the CRDs. |
| `observability.serviceMonitor.interval` | `15s` | Scrape interval. |
| `observability.serviceMonitor.labels` | `{}` | Extra labels added to ServiceMonitor resources. |
| `observability.tracing.otlpEndpoint` | `""` | Coordinator OTLP tracing endpoint; empty disables export. |
| `networkPolicy.enabled` | `false` | Create NetworkPolicy resources. |
| `networkPolicy.apiServerCidr` / `metadataCidr` / `objectStoreCidr` / `sourcePostgresCidr` | `""` | Allowed CIDRs when NetworkPolicy is enabled; empty allows all egress of that kind. |
| `pdb.worker.enabled` / `minAvailable` | `false` / `1` | Worker PodDisruptionBudget. |
| `tests.enabled` / `tests.image` | `true` / `postgres:18` | Chart connection test Pod; skipped when `auth.jwt` is enabled. |

## Worker profiles

Select a preset with `worker.profile` in `lakesoul-values.yaml`.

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
helm upgrade lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml \
  --set worker.profile=4c8g \
  --set worker.admission.queueSize=256 \
  --set worker.admission.waitTimeoutSecs=120
```

Use `worker.overrides` for partial overrides after profile selection; the
override map is deep-merged over the selected profile and global admission
settings (or explicit `worker.*` fallback) and validated before rendering:

```bash
helm upgrade lakesoul "$CHART" -n lakesoul -f lakesoul-values.yaml \
  --set worker.profile=4c8g \
  --set worker.overrides.admission.softMaxActiveTasks=20
```

Admission fields accepted after profile selection or through
`worker.overrides.admission`:

| Field | Accepted in | Description |
| --- | --- | --- |
| `softMaxActiveTasks` | `workerProfiles` / `worker.overrides.admission` | Active-task threshold above which new tasks queue; the oldest query may use hard headroom. |
| `hardMaxActiveTasks` | `workerProfiles` / `worker.overrides.admission` | Maximum active task slots; must be greater than or equal to `softMaxActiveTasks`. |
| `queueSize` | `worker.admission` / `worker.overrides.admission` | Admission queue capacity (defaults to `128` with a profile selected). |
| `waitTimeoutSecs` | `worker.admission` / `worker.overrides.admission` | Maximum wait in the admission queue in seconds (defaults to `60` with a profile selected). |

The schema accepts only the three built-in profile names (`4c8g`, `8c16g`,
`16c32g`); use `worker.overrides` for partial per-release adjustments. Do not
pass admission flags through `worker.extraArgs`; rendering fails when an
effective admission flag is duplicated there.

Precedence is `worker.overrides > workerProfiles[worker.profile] / global
worker.admission > worker defaults`. When `worker.profile` is empty, set the
explicit `worker.resources`, `worker.threads`, and `worker.execution` values
instead. Overriding resources can break the Guaranteed and profile sizing
assumptions; revalidate after such changes.

## Testing and release

Chart validation runs in GitHub Actions:

- `.github/workflows/helm-lint.yml` lints and renders the chart whenever
  `helm/**` or the workflow changes.
- `.github/workflows/helm-test.yml` deploys the chart into a kind cluster with
  `values-dev.yaml`, waits for the Pods, and runs `helm test` with retries.
  Runs triggered by `helm/**` changes use the `dev-latest` image. After a
  successful scheduled `LakeSoul Endpoint Image` build, a `workflow_run`
  trigger tests the image built from that commit (`dev-<commit-sha>`) against
  the chart from the same commit. This daily regression confirms LakeSoul
  runtime changes still work with the Helm chart. Manual dispatch is also
  supported.
- `.github/workflows/helm-release.yml` packages the chart and pushes it to
  `oci://ghcr.io/<owner>/charts/lakesoul` on manual dispatch or on a
  `helmchart-v<Chart.yaml version>` tag. The tag is checked against the
  version in `helm/lakesoul/Chart.yaml`.

Local checks:

```bash
helm lint helm/lakesoul -f helm/lakesoul/values-dev.yaml
helm template lakesoul helm/lakesoul -f helm/lakesoul/values-dev.yaml
```
