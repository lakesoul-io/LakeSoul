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

- **Shared cache and prepared query path**: text and vector share one in-process
  Moka shard cache (L1, TinyLFU admission) and the shared local-disk
  `IndexDiskCache` (L2, `<LAKESOUL_CACHE_PATH>/index-cache` `text` namespace,
  sharing `LAKESOUL_INDEX_SSD_BYTES` with vector segments/PK). An L2 hit
  validates a keyed `LSXC` cache file (header, full cache key, payload length and
  file length; small payloads are heap-read with per-file CRC verification on
  every hit, while larger mapped payloads are CRC-verified once per process on
  the first open of an unchanged file; mappings are capped at 4096 per process
  and eviction only unlinks files, so L2 mappings and eviction do not exhaust
  the address space) and opens it through the read-only
  `SplitBundle` without unpacking. L2 uses strict L1-level 2Q: the second logical
  search access to a shard asynchronously fills L2 (no L1-budget exception; a
  `<hash>.lock.tmp` lock coordinates fills across processes, and an existing
  valid file is reused), after which the heap-backed L1 entry is dropped and
  reloaded from L2. A split is cacheable only when its cache file length
  (`20 + key.len() + split.file_size`) is at most half `LAKESOUL_INDEX_SSD_BYTES`
  (vector segments use one quarter); over-limit splits skip L2 lookup at the
  split level (no file open/validation and no L2 miss count) and are never
  written, while an existing file above the current limit is left in place but
  not served. L1 enforces a
  hard single-entry limit: an entry above the L1 budget serves the current query
  but is not inserted, so it reloads on every access instead of evicting
  resident entries. If no split fits the L2 half-budget and the shard's minimum
  heap footprint (`sum(split.file_size)`) exceeds L1, the text loader bypasses
  the cache, skips L2 lookup per split, and calls the same direct loader as
  cache-off with unchanged lease
  semantics; a shard whose heap form exceeds L1 can still benefit when L2 holds
  a split and the fill reopens it as a small mmap-backed entry (for example a
  ~688 MB split with L1=500MiB/L2=2GiB reopens at ~133 KiB heap). For a
  single-split shard, the prepared reader snapshot and primary-key fast-field
  columns are reused in L1; for a multi-split shard, split entries keep only
  immutable `SplitBundle`s and the shard view may cache one composed shard-wide
  reader on Full placement when the planner's conservative L1 admission check
  fits (rebuilt/released when L2 fill or L1 reopen changes bundle allocations;
  otherwise Full placement uses transient readers); cold/Partial placements
  build a transient reader per query, and concurrent cold builds share a
  retained reader per view snapshot. `lakesoul_text_split_live_mappings`
  reports the split-bundle mmap count sampled at the last cached shard open;
  old-commit/L2-mapping retention is bounded by
  the L1 LRU and the 4096 mapping cap with no TTL cleanup. SQL, the ES gateway
  and Python/Daft pass a lazy lease provider so
  an L1 hit skips the read lease; an L1 miss leases the exact resolved commit
  before reading object storage. The cache never participates in
  coverage-proof, CDC, or exact-verification correctness.
- **Streaming index build**: the builder streams merge-on-read batches into
  Tantivy instead of collecting every shard row in memory. Strictly increasing
  unique keys skip per-document `delete_term`; inputs without a proven order or
  unique keys fall back to the normal upsert path (last occurrence wins).
- **Streaming bundle upload**: `LSTX v1` bundles compute CRCs while streaming and
  upload in chunks through the generic `object_store` API; the index does not
  depend on Parquet, Vortex, or a particular object store.
- **Exact verification and index fast paths**: splits return BM25 candidates,
  then current row text is checked exactly, so superseded or deleted rows are
  not returned. Ordered queries can skip full row reads when a coverage proof
  holds: a clean cover (one split covering every active file, or clean non-CDC
  multi-split chains), a valid mutation chain (CDC `base + cdc_delta` or non-CDC
  overlapping upserts) that filters stale documents before top-k, or an SQL
  pending-tail prefix. CDC tables are maintained incrementally when the base
  proof is valid; explicit CDC builds and repair/compaction rebuild from the
  complete active snapshot. Ordinary queries use live BM25 statistics on
  mutation-backed shards; on those shards (or when primary keys are excluded),
  explicit term/phrase/boolean/boost nodes also use live/exclusion-aware
  statistics, while short phrase-prefix BM25 remains on the inclusive searcher
  corpus; legacy/invalid proofs, payload projections, extra filters and other
  fallbacks use exact verification. Stale entries can still
  consume candidate budget on fallback paths; compact after heavy updates.

On full MS MARCO (8.84M documents, real MinIO), two measurement levels must be
kept separate:

- **Engine level** (Rust `lakesoul-text` querying a prepared single split, previous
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

These T8 measurements (and the T9 runs documented on the zh-Hans benchmark
page) predate the shared L1/L2 text cache work; the cache layer is described in
[Architecture and cache](architecture.md#5-caching). The 2026-12-29 T10 matrix
and the 2026-12-30 SciFact-only recheck (T10-3) are historical cache-build
results. On 2026-12-30 the pre-Phase-1 code was re-run on all five datasets with an
L1/L2 cache-size sweep (T10-6, no CDC post-live-statistics): at the default
L1=500MiB/L2=2GiB, native/SQL/PG speedups are SciFact 1.66–1.89×, TREC-COVID
2.32–5.04×, T2Retrieval 12.54–17.69×, MS MARCO 23.43–43.10× and mMARCO-zh
36.43–65.50×; ES improves on every cacheable configuration (1.08–3.33×;
default cold-L2 1.10–3.25×) after the PK-locator fallback; in that
pre-Phase-1 baseline, when neither L1 nor the L2 half-budget could hold a
split, cache-on matched off speed (0.95–1.04×). Pre-composition Phase 1
multi-split measurements (64MiB target) are historical. Read-time shard
composition (2026-12-31) now composes a multi-split shard into one shard-wide
searcher for every query syntax, and the old per-split ranking drift is gone.
On mutation-backed or exclusion-filtered shards, provider-aware explicit nodes
(term, phrase, boolean, boost) use live/exclusion-aware statistics;
`PhrasePrefixQuery` remains on the shard-wide inclusive searcher corpus (hits
are still filtered). Across buckets explicit syntax intentionally keeps
shard-local statistics (no cross-bucket global stats for explicit) while plain
queries merge cross-shard global/live statistics. On SciFact (39 splits) exact
top-k recall is 0.9982 and plain qrels match the single-index baseline
(Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10 0.6611); warm-cache QPS is ~942 on
TREC-COVID (171k docs, 9 splits; single-split baseline 481), ~551 on T2Retrieval
(118k, 21 splits) and ~667 on MS MARCO 1M (9 splits); cache-off/Partial
placement remains slower for tiny splits. Details are in
[Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions)
and
[Benchmarks T10-6](benchmarks.md#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement);
the zh-Hans benchmark page has the full tables.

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
