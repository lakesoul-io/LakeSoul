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
with BM25. The index is maintained asynchronously by the background worker, and
a top-k query is answered from the index instead of a full scan.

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
- **Exact verification and index-only fast path**: splits return BM25
  candidates, then current row text is checked exactly, so superseded or
  deleted rows are not returned. For ordered PK/score queries, when one split
  covers every active file of the bucket, the analyzer matches the table
  configuration, and there are no pending mutations, candidates and scores can
  be returned directly from the index without row reads. CDC tables qualify
  when the split was built from CDC-visible rows (delete tombstones filtered
  after merge-on-read) with a matching recorded change column; CDC writes
  rebuild the touched shard from the complete active snapshot into one such
  split, including a covered empty split when no rows remain. Legacy/delta/
  multi-split indexes, CDC splits built with another change column, lagging
  builds, payload projections and extra filters fall back to exact
  verification. Stale candidates can still consume candidate budget; compact
  after heavy updates.

On full MS MARCO (8.84M documents, real MinIO), two measurement levels must be
kept separate:

- **Engine level** (Rust `lakesoul-text` querying a prepared split, previous
  scope): query p50 55.0 ms → 5.12 ms, build peak RSS 15.8 GiB → 5.3 GiB, index
  build 130.0 s → 98.1 s. This measures the index engine only, **not** Python
  scan or DataFusion SQL end-to-end latency.
- **End to end (index-only fast path, after the 2026-12-21 query fixes)**
  (Python SDK streaming write + `build_text_index`; the same table queried
  through Python ordered scan or DataFusion SQL top-100, one shard): MS MARCO
  data write 92.2 s + index build 94.1 s, build peak RSS 6.20 GiB; over 100
  evenly spaced queries, Python scan p50 was 19.69 ms (42.3 QPS) and
  DataFusion SQL p50 was 20.30 ms (41.5 QPS); both entries returned identical
  top-100 sets and orders. Before the fixes the same scope measured 1,762 /
  1,599 ms; the old cost was dominated by the 10× candidate over-fetch for
  `LIMIT 100`, exact verification row reads, SQL residual predicate and
  projection issues, and Python materialization. See T8 for SciFact,
  TREC-COVID, T2Retrieval, mMARCO, and CDC/update/fallback scope.
- **Quality (full query sets, after the 2026-12-21 query-syntax and jieba
  punctuation-filter fixes):** nDCG@10 is SciFact **0.661084**, TREC-COVID
  **0.570176**, T2Retrieval **0.626140**, MS MARCO **0.220687** and mMARCO
  **0.146956**. SciFact/TREC-COVID match bm25s/Tantivy/Lucene; T2Retrieval and
  mMARCO are above Tantivy and about 0.003/0.006 below bm25s/Lucene through
  jieba implementation differences. The full comparison is in T8.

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
