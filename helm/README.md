# LakeSoul Helm charts

This directory contains the Kubernetes Helm charts for LakeSoul.

## Charts

| Chart | Path | Purpose |
| --- | --- | --- |
| `lakesoul` | [`lakesoul/`](lakesoul/README.md) | PostgreSQL-wire coordinator, distributed workers, and optional maintenance/subscription runners |

The chart was moved here from `rust/postgres-lakesoul/helm` so
Kubernetes deployment packaging lives at the repository root. The minimal
hand-applied Kubernetes YAML remains under `rust/postgres-lakesoul/k8s/`.

## Quick start

See [`lakesoul/README.md`](lakesoul/README.md) for secrets, warehouse
configuration, and all chart values. A minimal install looks like:

```bash
helm install lakesoul helm/lakesoul \
  --namespace lakesoul --create-namespace \
  --set metadata.existingSecret=lakesoul-metadata \
  --set warehouse.existingSecret=lakesoul-warehouse
```

The chart defaults to image `ghcr.io/lakesoul-io/lakesoul:latest`; override
`image.repository` / `image.tag` for another build.

The single-node/kind evaluation values are available in
[`lakesoul/values-dev.yaml`](lakesoul/values-dev.yaml).

## Worker profiles

Workers can select a size preset with `worker.profile`; see the chart README
for the full values and override rules.

```bash
helm upgrade --install lakesoul helm/lakesoul \
  --namespace lakesoul \
  --set worker.profile=4c8g
```

| Profile | Resources | Threads | Memory limit | Vortex budget | Soft | Hard |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `4c8g` | 4C / 8Gi | 4 | 4Gi | 1Gi | 16 | 32 |
| `8c16g` | 8C / 16Gi | 8 | 8Gi | 2Gi | 32 | 64 |
| `16c32g` | 16C / 32Gi | 16 | 16Gi | 4Gi | 64 | 128 |

The presets use Guaranteed resources (`requests == limits`) and derive values
as `worker_threads = CPU`, `memory_limit = Memory * 50%`,
`vortex_decode_budget = Memory * 12.5%`, `soft = CPU * 4`, and
`hard = CPU * 8`. Admission thresholds are empirical initial values; capacity
depends on query complexity, data distribution, and storage performance, so
adjust them from production monitoring. `4c8g` is the initial reference preset;
validate larger profiles on the target nodes.

Global queue policy (`worker.admission.queueSize` / `waitTimeoutSecs`) and
partial `worker.overrides` are documented in
[`lakesoul/README.md`](lakesoul/README.md) and the PostgreSQL Helm deployment
guide at [`website/docs/engine/postgres/helm.md`](../website/docs/engine/postgres/helm.md).

## Validation

```bash
helm lint helm/lakesoul
helm lint helm/lakesoul -f helm/lakesoul/values-dev.yaml

helm template lakesoul helm/lakesoul \
  --set metadata.existingSecret=lakesoul-metadata \
  --set warehouse.existingSecret=lakesoul-warehouse \
  --set worker.profile=4c8g
```

The Helm lint workflow is `.github/workflows/helm-lint.yml`. The kind smoke test
workflow is `.github/workflows/helm-test.yml`: it runs on `helm/**` changes and
manual dispatch using `ghcr.io/<owner>/lakesoul:dev-latest`, and after each
successful scheduled `LakeSoul Endpoint Image` build via `workflow_run` using
that build's `dev-<commit-sha>` image. It installs the chart with
`values-dev.yaml`, then runs `helm test` with retries.

## Releasing a chart

The workflow `.github/workflows/helm-release.yml` packages and publishes the
chart to GHCR:

- Manual: run the `Release Helm chart` workflow; the version comes from
  `helm/lakesoul/Chart.yaml`.
- Tag: push a tag named `helmchart-v<Chart.yaml version>` (for example
  `helmchart-v1.0.0`). A tag whose suffix does not match `Chart.yaml` fails
  validation.

The workflow lints the chart, packages it with `helm package`, and pushes the
packaged chart as an OCI artifact with `helm push` to GHCR:

```text
oci://ghcr.io/lakesoul-io/charts/lakesoul
```

It does not create a GitHub Release or update GitHub Pages. The version in the
OCI artifact comes from `helm/lakesoul/Chart.yaml`. The workflow needs
`packages: write` for GHCR; make the resulting GHCR package public in the
repository package settings if anonymous pulls are required.

Example:

```bash
helm install lakesoul \
  oci://ghcr.io/lakesoul-io/charts/lakesoul \
  --version 1.0.0
```
