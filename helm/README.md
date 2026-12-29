# LakeSoul Helm charts

This directory contains the Kubernetes Helm charts for LakeSoul.

## Charts

| Chart | Path | Purpose |
| --- | --- | --- |
| `lakesoul-pg` | [`lakesoul/`](lakesoul/README.md) | PostgreSQL-wire coordinator, distributed workers, and optional maintenance/subscription runners |

The chart was moved here from `rust/postgres-lakesoul/helm/lakesoul-pg` so
Kubernetes deployment packaging lives at the repository root. The minimal
hand-applied Kubernetes YAML remains under `rust/postgres-lakesoul/k8s/`.

## Quick start

See [`lakesoul/README.md`](lakesoul/README.md) for secrets, warehouse
configuration, and all chart values. A minimal install looks like:

```bash
helm install lakesoul helm/lakesoul \
  --namespace lakesoul --create-namespace \
  --set metadata.existingSecret=lakesoul-metadata \
  --set warehouse.existingSecret=lakesoul-warehouse \
  --set image.repository=<registry>/lakesoul-k8s \
  --set image.tag=<tag>
```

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
[`lakesoul/README.md`](lakesoul/README.md) and the PostgreSQL operations
guide at [`website/docs/engine/postgres/operations.md`](../website/docs/engine/postgres/operations.md).

## Validation

```bash
helm lint helm/lakesoul
helm lint helm/lakesoul -f helm/lakesoul/values-dev.yaml

helm template lakesoul helm/lakesoul \
  --set metadata.existingSecret=lakesoul-metadata \
  --set warehouse.existingSecret=lakesoul-warehouse \
  --set worker.profile=4c8g
```

The Helm lint workflow is `.github/workflows/helm-lint.yml`.
