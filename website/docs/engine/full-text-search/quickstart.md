---
sidebar_position: 2
sidebar_label: Quickstart
---

# Full-text search quickstart

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page shows the shortest path: declare a text column when creating a table,
write data, search through Daft or SQL, and rebuild the index when needed. For
full interfaces see [API reference](api.md), and for parameters see
[Configuration](configuration.md).

## Prerequisites

- LakeSoul metadata (PostgreSQL) and object storage (S3-compatible or local
  filesystem) are configured.
- The Python environment has the LakeSoul SDK and, for the Daft API, Daft.
- The table has an `Int64` or `UInt64` primary key; indexed columns must be
  `Utf8`, `LargeUtf8`, or `Utf8View`.

## 1. Create a table with a text index

```python
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env()

schema = pa.schema(
    [
        pa.field("id", pa.uint64(), nullable=False),
        pa.field("body", pa.string(), nullable=False),
    ]
)

docs = catalog.create_table(
    "documents",
    path="s3://my-bucket/warehouse/documents",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    text_index=[
        {
            "column": "body",
            "tokenizer": "default",   # use "jieba" for Chinese
            "with_positions": True,
            "stored": False,
        }
    ],
)
```

- `text_index` accepts one config object or a list; multiple columns get
  independent indexes.
- `tokenizer`: use `default` for English (or `en_stem` for stemming) and
  `jieba` for Chinese.
- `with_positions=True` enables phrase queries. `stored=False` keeps the
  original text out of the index (it is still read from data files).

## 2. Write data

```python
batch = pa.record_batch(
    [
        pa.array([1, 2, 3], type=pa.uint64()),
        pa.array(
            ["quick brown fox", "lazy dog", "lakehouse full text search"],
            type=pa.string(),
        ),
    ],
    schema=schema,
)

docs.write_arrow(batch)
```

`write_arrow` commits data only: automatic text maintenance is deferred to the
unified background worker (`lakesoul index_maintenance`), which catches up the
text index after the commit. `write_daft` and `write_ray` behave the same way,
and `auto_build_index` is kept only for source compatibility. To publish the
index immediately without a worker, call `build_text_index()`:

```python
docs.write_arrow(batch)
docs.build_text_index()  # explicit synchronous build; the worker also catches up
```

## 3. Search

### Daft

`lakesoul.daft.text_search` returns the global top-k ordered by BM25 score:

```python
from lakesoul.daft import text_search

result = (
    text_search(docs, "quick fox", top_k=5, with_score=True)
    .collect()
    .to_arrow()
)
print(result.column("id").to_pylist())
```

### SQL (DataFusion / PostgreSQL endpoint)

```sql
SELECT id, body, text_score(body, 'quick fox') AS score
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 5;
```

- `text_match` is the exact filter predicate; `text_score` is the BM25 score.
- With a finite `LIMIT` and `text_match`, the planner can use the index
  candidate path. `ORDER BY text_score(...) DESC` sets the relevance order;
  `ORDER BY score DESC` on the projected alias works too.

### Scan API

For a pure Python/Arrow global BM25 top-k with the same semantics as DataFusion
SQL, use the ordering options:

```python
rows = (
    docs.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_order_by": "true",   # equivalent to ORDER BY text_score DESC
            "text_search_limit": "20",        # equivalent to LIMIT 20
        }
    )
    .to_arrow_table()
)
```

Ordering mode uses the same per-bucket candidate budget as SQL `LIMIT`
(`max(10 × limit, 100)`) and returns global top-k by BM25 descending (ties by
primary key ascending); the internal score column is omitted unless
`text_search_scores=true` is requested.

```python
# Low-level candidate mode: unsorted, for custom merging
candidates = (
    docs.scan()
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_top_k": "20",
            "text_search_scores": "true",
        }
    )
    .to_arrow_table()
)
```

See [API reference](api.md) for all options.

## 4. Updates, deletes, and verification

Rewrite a primary key to upsert its text:

```python
docs.write_arrow(
    pa.record_batch(
        [pa.array([2], type=pa.uint64()), pa.array(["updated dog"], type=pa.string())],
        schema=schema,
    )
)
```

Old splits may still contain the previous `"lazy dog"` version, but search
verifies candidates against the current row text, so the stale text is not
returned and `"updated dog"` matches. After many updates, old entries may still
consume candidate slots in each bucket; rebuild when needed:

```python
# Rebuild all shards from their active data files
docs.build_text_index(rebuild=True)

# Rebuild one column
docs.build_text_index(column="body", rebuild=True)
```

You can also rebuild a single partition or use the module-level functions; see
[API reference](api.md) and [Index management](index-management.md).

## Next

- [API reference](api.md): Python, scan, Daft, SQL, and Rust crate APIs.
- [Configuration](configuration.md): build parameters, maintenance modes,
  caches, and read/write options.
- [Architecture and cache](architecture.md): split lifecycle, build/query data
  flow, and exact verification.
- [Text SQL reference](sql-reference.md) and
  [Index management](index-management.md).
- [Benchmarks](benchmarks.md): full-corpus optimization results and tuning
  guidance.
