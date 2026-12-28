---
sidebar_position: 7
---

# Vector Search

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul's Python SDK can declare a vector column on a table, maintain an
**IVF + RaBitQ** index as data is written, and run approximate nearest-neighbour
search through the normal scan API. The index lives in the same object store as
the table data and follows the table's snapshot and merge-on-read semantics.

```python
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env(namespace="default")

schema = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("title", pa.string()),
    pa.field("vec", pa.list_(pa.field("item", pa.float32()), 768), nullable=False),
])

table = catalog.create_table(
    "doc_embeddings",
    path="s3://bucket/path/doc_embeddings",
    schema=schema,
    primary_keys=["id"],
    vector_index=[{
        "column": "vec",
        "dim": 768,
        "metric": "L2",
        "sample_per_centroid": 64,  # optional; default 64, 128/256 for high-dim or recall
    }],
)

table.write_arrow(rows)          # commits data; the worker or an explicit build publishes the vector index

hits = table.search(query, top_k=10, rerank="exact")
print(hits.to_pydict())
```

- `create_table(..., vector_index=[...])` stores the configuration in the
  `vector_index_columns` property and accepts the build parameters in
  [configuration](../engine/vector-search/configuration.md), including
  `sample_per_centroid` (default 64 training vectors per IVF centroid; raise to
  128/256 for high-dimensional or recall-sensitive shards). Background maintenance is automatic: the
  write path commits only native LakeSoul data and a `lakesoul index_maintenance`
  worker publishes the index asynchronously (queries fall back to an exact scan
  until the source proof is ready). In RBAC deployments explicit vector
  rebuilds may run as the metadata table owner or a `BYPASSRLS` service role.
  The unified worker also performs automatic text catch-up, which requires the
  metadata table owner because `public.text_maintenance_queue` is owner-only;
  see [Workspace and RBAC](../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).
- `table.search` returns an Arrow table ordered by distance. The default
  `rerank="index"` never reads the vector column; `rerank="exact"` re-ranks the
  candidates against the stored vectors. `table.search_batch` runs many queries
  against one snapshot.
- `table.build_vector_index()`, `table.rebuild_vector_index()` and
  `table.drop_vector_index()` maintain the derived index without touching table
  data. Explicit builds publish verified source proofs, including
  partition-scoped rebuilds; incremental builds also refresh proofs for
  untouched shards when the partition snapshot advances.

The full Python, SQL and pgwire surface is in the
[vector-search API reference](../engine/vector-search/api.md); index parameters
and caching are in [configuration](../engine/vector-search/configuration.md) and
measured performance is in [benchmarks](../engine/vector-search/benchmarks.md).
For a step-by-step introduction, start with the
[vector-search quick start](../engine/vector-search/quickstart.md).
