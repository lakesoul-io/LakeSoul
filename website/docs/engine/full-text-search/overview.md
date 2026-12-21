---
sidebar_position: 1
sidebar_label: Overview
---

# Full-text search

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul keeps a Tantivy full-text index next to the table data and ranks results
with BM25. The index is maintained on write, and a top-k query is answered from
the index instead of a full scan.

## What you get

- **`text_match(column, query)`** as a filter predicate.
- **`text_score(column, query)`** projected for BM25 scores, or used in
  `ORDER BY` for ranking.
- **Top-k pushdown**: `WHERE text_match(...) ORDER BY text_score(...) DESC LIMIT k`
  returns the global top-k from the index.
- **Same engine**: join, filter and aggregate full-text results with vector search
  and ordinary SQL.

## Performance and implementation highlights

- **Prepared query path**: each immutable split caches a reader snapshot and
  primary-key fast-field columns; queries reuse them instead of reopening the
  primary-key column for every top-k hit. The production shard cache holds
  prepared splits rather than recreating readers per query.
- **Streaming index build**: the builder streams merge-on-read batches into
  Tantivy instead of collecting every shard row in memory. Strictly increasing
  unique keys skip per-document `delete_term`; inputs without a proven order or
  unique keys fall back to the normal upsert path (last occurrence wins).
- **Streaming bundle upload**: `LSTX v1` bundles compute CRCs while streaming and
  upload in chunks through the generic `object_store` API; the index does not
  depend on Parquet, Vortex, or a particular object store.
- **Exact verification**: splits return BM25 candidates, then current row text is
  checked exactly, so superseded or deleted rows are not returned. Stale
  candidates can still consume candidate budget; compact after heavy updates.

On full MS MARCO (8.84M documents, real MinIO), two measurement levels must be
kept separate:

- **Engine level** (Rust `lakesoul-text` querying a prepared split, previous
  scope): query p50 55.0 ms → 5.12 ms, build peak RSS 15.8 GiB → 5.3 GiB, index
  build 130.0 s → 98.1 s. This measures the index engine only, **not** Python
  scan or DataFusion SQL end-to-end latency.
- **End to end** (Python SDK streaming write + `build_text_index`; the same table
  queried through Python ordered scan or DataFusion SQL top-100, one shard):
  data write 109.7 s + index build 94.2 s, build peak RSS 6.29 GiB; over 100
  evenly spaced queries, Python scan p50 was 1,762 ms (0.57 QPS) and DataFusion
  SQL p50 was 1,599 ms (0.62 QPS); both entries returned identical top-100
  results. End-to-end cost is dominated by the 10× candidate over-fetch for
  `LIMIT 100`, exact verification row reads, SQL planning, and Python scan
  materialization.

See the T8 section in [Benchmarks](benchmarks.md) for the full comparison,
query sampling, and 4-bucket sensitivity check. Python ordered scan options are
documented in [API reference](api.md) and [Configuration](configuration.md).

## Example

```sql
SELECT id, title, body
FROM documents
WHERE text_match(body, 'lakehouse')
ORDER BY text_score(body, 'lakehouse') DESC
LIMIT 10;
```

## Index creation

The text index is declared through the Python SDK, next to the table:

```python
catalog.create_table(
    name="documents",
    path="s3://my-bucket/warehouse/documents",
    schema=documents_schema,
    primary_keys=["id"],
    text_index=[{"column": "body", "tokenizer": "jieba"}],
)
```

The PostgreSQL endpoint then queries the table with `text_match` and `text_score`.

## Next

- [Quickstart](quickstart.md)
- [API reference](api.md)
- [Configuration](configuration.md)
- [Architecture and cache](architecture.md)
- [Text SQL reference](sql-reference.md)
- [Text index management](index-management.md)
- [Benchmarks](benchmarks.md)
