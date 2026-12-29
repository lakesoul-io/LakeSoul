---
sidebar_position: 5.5
---

# Deploy with Helm

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

Install the `lakesoul-pg` chart from GitHub Container Registry (GHCR) to run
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

Use the GHCR owner that published the chart. The example assumes version
`0.1.0` is available under `lakesoul-io`. For a private package, run
`helm registry login ghcr.io` with an account that can read it.

```bash
OWNER=lakesoul-io
VERSION=0.1.0
CHART="./lakesoul-pg-${VERSION}.tgz"
helm pull "oci://ghcr.io/${OWNER}/charts/lakesoul-pg" --version "$VERSION"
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
kubectl -n lakesoul port-forward svc/lakesoul-lakesoul-pg-coordinator 5432:5432
```

Keep port forwarding running and test the connection in another terminal.

```bash
psql "postgresql://postgres@127.0.0.1:5432/default" -c 'SELECT 1;'
```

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

Precedence is `worker.overrides > workerProfiles[worker.profile] / global
worker.admission > worker defaults`. When `worker.profile` is empty, set the
explicit `worker.resources`, `worker.threads`, and `worker.execution` values
instead. Overriding resources can break the Guaranteed and profile sizing
assumptions; revalidate after such changes.
