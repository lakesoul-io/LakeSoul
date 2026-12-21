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

On full MS MARCO (8.84M documents, real MinIO), these optimizations reduce query
p50 from 55.0 ms to 5.12 ms, build peak RSS from 15.8 GiB to 5.3 GiB, and build
time from 130.0 s to 98.1 s. See the T8 section in [Benchmarks](benchmarks.md)
for the full comparison.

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
