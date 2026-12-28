---
sidebar_position: 3
sidebar_label: API reference
---

# Full-text search API reference

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page lists the full-text interfaces by layer: Python SDK/scan, Daft, SQL
(DataFusion/pgwire), the ES-compatible gateway, and the lower-level
`lakesoul-text` Rust crate. It closes with build, search, and verification
contracts. For the shortest path see [Quickstart](quickstart.md); for SQL rules
see [Text SQL reference](sql-reference.md).

## 1. Layers

| Layer | Entry point | Purpose |
|---|---|---|
| Table declaration/maintenance | `create_table(text_index=...)`, `build_text_index()`, `build_table_text_index` / `build_partition_text_index` | Declare and build/rebuild the text index |
| Scan API | `table.scan().options(reader_options={...})` | Verified candidates by default; with `text_search_order_by=true` + `text_search_limit=k`, returns the same global BM25 top-k as DataFusion SQL |
| Daft | `lakesoul.daft.text_search(table_or_scan, query, ...)` | Lazy DataFrame returning globally sorted top-k |
| SQL | `text_match(column, query)`, `text_score(column, query)` | DataFusion / PostgreSQL endpoint queries |
| ES-compatible gateway | `POST/GET /{index}/_search` | Elasticsearch-compatible HTTP entry; see [gateway docs](../../connectors/elasticsearch-gateway.md) |
| Rust crate | `lakesoul-text` build, cache, and search APIs | Standalone `.split` build/query without LakeSoul IO/metadata |

## 2. Python SDK

### 2.1 Declaration and writes

```python
table = catalog.create_table(
    "documents",
    path="s3://bucket/warehouse/documents",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    text_index=[
        {"column": "body", "tokenizer": "jieba"},
    ],
)
```

See [Configuration](configuration.md) for fields and defaults. Table creation
validates the primary-key type, text-column type, tokenizer, and
`max_delta_ratio`.

`table.write_arrow(batch)`, `table.write_daft(...)` and `table.write_ray(...)`
commit data only; automatic text maintenance is deferred to the unified
`lakesoul index_maintenance` worker. `auto_build_index` / `auto_build_vector_index`
remain accepted for source compatibility and are no-ops. Call
`build_text_index()` for an explicit synchronous build or rebuild.

### 2.2 Build or rebuild

```python
table.build_text_index(
    column="body",          # defaults to table properties; required for multiple columns
    tokenizer="en_stem",    # optional override
    with_positions=True,
    stored=False,
    partition_desc="range=2024-01-01",
    rebuild=False,
)
```

- Omitted arguments come from the `text_index_columns` table property; explicit
  arguments override them for this build.
- `rebuild=False` appends a delta split for newly covered files.
- `rebuild=True` rebuilds from all active data files of the shard (a new
  generation), for repair, compaction, or after changing the tokenizer.
- `partitions={"range": "2024-01-01"}` is the mapping form of
  `partition_desc`; do not pass both.

Module-level entry points:

```python
from lakesoul.text_index import (
    build_table_text_index,
    build_partition_text_index,
)

build_table_text_index(
    table_name="documents",
    namespace="default",
    text_column="body",
    tokenizer="jieba",
    rebuild=False,
    store_config=None,  # omitted means local storage; pass object-store options for S3
)

build_partition_text_index(
    table_name="documents",
    namespace="default",
    partition_desc="range=2024-01-01",
    text_column="body",
    rebuild=True,
)
```

Both return a build summary (status, partition/shard counts, and paths).
`store_config` carries object-store credentials; when omitted the module-level
functions default to local storage. For object-store tables, pass it explicitly
or use `table.build_text_index()`, which reads the table's object-store config.

### 2.3 Scan `reader_options`

**Global top-k consistent with DataFusion SQL (recommended):** set
`text_search_order_by="true"` and `text_search_limit=k`. The scan uses the same
per-bucket candidate budget as SQL `LIMIT k` (`max(10 × k, 100)`), sorts by BM25
score descending (ties by primary key ascending), and truncates to `k`:

```python
rows = (
    table.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_column": "body",
            "text_search_order_by": "true",   # equivalent to ORDER BY text_score DESC
            "text_search_limit": "100",       # equivalent to LIMIT 100
        }
    )
    .to_arrow_table()
)
```

This matches SQL:

```sql
SELECT id FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 100;
```

Scores are requested internally for sorting and exact verification is enabled; if
`text_search_scores=true` was not requested, `__lakesoul_text_score` is removed
from the output, so the projected columns match SQL. Without
`text_search_order_by`, the scan remains a low-level candidate interface: each
bucket takes `text_search_top_k` candidates and global order is not guaranteed.

```python
# Low-level candidate scan: unsorted, for custom merging
candidates = (
    table.scan()
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_column": "body",
            "text_search_top_k": "20",
            "text_search_scores": "true",
            "text_search_verify": "true",
        }
    )
    .to_arrow_table()
)
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `text_search_query` | String | required | Query string |
| `text_search_column` | String | inferred | Optional with one text column; required with multiple |
| `text_search_order_by` | `"true"`/`"false"` | `false` | When `true`, global BM25 descending sort with primary-key ascending tie-break; requires `text_search_limit` |
| `text_search_limit` | String integer | - | Global row limit, same as SQL `LIMIT k`; enables the `max(10 × k, 100)` per-bucket candidate budget |
| `text_search_top_k` | String integer | `10` | Low-level candidate mode: candidates **per shard/bucket**; ordering mode overrides it with the SQL-equivalent budget |
| `text_search_scores` | `"true"`/`"false"` | `false` | Return BM25 score in reserved column `__lakesoul_text_score`; also enables exact verification |
| `text_search_verify` | `"true"`/`"false"` | `true` | Verify candidates against current rows; always enabled for scores/ordering; SQL pushdown leaves exact checking to the residual predicate |

Behavior:

- Ordering mode (`text_search_order_by=true`): globally sorted by BM25 and
  truncated to `text_search_limit`; the result set and order match DataFusion SQL
  with the same parameters (ties by primary key ascending).
- Low-level mode: each shard/bucket takes its own top-k; total rows are bounded
  by roughly `top_k × number of shards`; no global order is guaranteed.
- With `text_search_scores=true` or an explicit `__lakesoul_text_score`
  projection, the score column is returned; otherwise it is absent (including
  internal ordering scores).
- Ordered scans read all primary-key columns internally for verification and
  tie-breaking even when the caller projects only payload columns; keys the
  caller did not request are dropped from the output.
- Exact verification drops stale index entries from updated or deleted rows,
  but stale candidates can still consume the candidate budget.
- Ordering mode supports `to_arrow_table()`, `to_batches()`, `to_reader()`, and
  `to_daft()`; `to_ray()`/`to_torch()`/`to_huggingface()` reject global ordering
  explicitly. `to_arrow_dataset()` and `to_scan_config()` also reject ordered
  scans with a `ValueError` because they cannot express the Python-side global
  sort and limit.

## 3. Daft API

```python
from lakesoul.daft import text_search

df = text_search(
    table_or_scan,          # LakeSoulTable or configured LakeSoulScan
    "quick fox",            # query string
    top_k=10,               # global rows, best score first
    column=None,            # required when multiple text columns exist
    with_score=False,       # keep __lakesoul_text_score
    extra_columns=["ts"],   # additional returned columns
)
rows = df.collect().to_arrow()
```

- Each Daft task handles one bucket and calls that bucket's text index; it
  over-fetches `max(top_k × 3, 16)` candidates to compensate for stale entries
  dropped by verification.
- Daft sorts candidates globally by BM25 score and truncates to `top_k`.
  Ordinary queries merge query-wide live BM25 statistics when each bucket has a
  single text shard (otherwise native defaults apply); multi-split candidate
  merging can still produce minor ordering differences versus post-compaction
  ordering.
- Primary key and searched text column are always returned; the score column is
  removed unless `with_score=True`.
- Empty queries, a missing text index, an undeclared column, or multiple
  columns without an explicit `column` raise `ValueError`.

`text_search` uses the scan path with `text_search_scores=true` and performs the
final ordering in Daft. For custom merging, use `scan.to_daft()` with
`reader_options`.

## 4. SQL API

DataFusion registers the `text_match` and `text_score` UDFs:

```sql
SELECT id, body, text_score(body, 'quick fox') AS score
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 10;
```

Full rules (`LIMIT`, alias ordering, queries without `ORDER BY`, multiple
predicates, fallback without an index) are in the
[Text SQL reference](sql-reference.md). In short:

- `text_match` is an exact filter predicate; with a finite `LIMIT` the planner
  may use the index candidate path.
- `text_score` is projectable and can drive `ORDER BY ... DESC`; the index top-k
  path requires a finite `LIMIT`.
- With `ORDER BY text_score(...) DESC`, SQL returns a global top-k. Ordinary
  queries use query-wide live BM25 statistics across shards; fast paths can
  return candidates directly from coverage proofs, while fallback paths verify
  against current rows and drop stale candidates.
- Plain query text is analyzed into OR terms; embedded `-`, `+`, parentheses
  and colons in natural language are ordinary punctuation. Only explicit syntax
  (quoted phrases, standalone `AND`/`OR`/`NOT`/`TO`, leading unary `+`/`-`,
  `text:` field prefix, prefix/suffix wildcards, `~`/`^`) uses the parser;
  quoted phrases require `with_positions=true`.

## 5. Rust `lakesoul-text` API

`lakesoul-text` can be used without LakeSoul IO or metadata: it consumes
`(u64 primary key, text)` rows and produces a self-contained `.split` object.

### 5.1 Configuration and build

```rust
use lakesoul_text::{TextIndexConfig, TextSplitMode, TextSplitWriter};

let config = TextIndexConfig {
    column_name: "body".to_string(),
    tokenizer: "default".to_string(),
    with_positions: false,
    stored: false,
};

// Streaming build: no need to hold all documents in a Vec first
let mut writer = TextSplitWriter::new(
    &config,
    128 * 1024 * 1024,                 // Tantivy writer budget
    TextSplitMode::StrictlyIncreasing, // keys must be strictly increasing and unique
)?;
writer.add_document(1, "quick fox")?;
writer.add_document(2, "lazy dog")?;
let entry = writer.finish(&store, "table/_text_index/body/-5/0").await?;
```

- `TextSplitMode::StrictlyIncreasing` requires unique, strictly increasing keys.
  A violation returns `TextError::NonIncreasingKey`; the caller should discard
  the writer. This path skips per-document `delete_term`.
- `TextSplitMode::Upsert` allows arbitrary order and duplicate keys with
  last-write-wins semantics.
- `TextSplitWriter::with_force_single_segment(config, budget, mode, false)` keeps
  multi-segment layouts; the default force-merges into one segment.
- `write_split(&store, prefix, &config, &docs, budget)` is the compatibility
  entry taking a complete `&[(u64, String)]`; it picks the strict path when the
  input is strictly increasing.
- `finish()` commits/merges the Tantivy index and streams the `LSTX v1` bundle
  through the generic `object_store` multipart API.

### 5.2 Cached open and search

```rust
use lakesoul_text::{PreparedTextIndex, SplitCache};

let cache = SplitCache::from_env();
let index = cache.open(&store, prefix, &entry).await?;

// Open once, query many times; reader snapshot and PK columns are reused
let prepared = PreparedTextIndex::open(&index)?;
let hits = prepared.search("quick fox", 10)?;
```

- `SplitCache::open(&store, index_prefix, entry)` downloads, verifies CRCs, and
  unpacks the split into `LAKESOUL_TEXT_SPLIT_CACHE_DIR` (system temp by
  default) when the local copy is absent, then opens it with
  `Index::open_in_dir`.
- `PreparedTextIndex::open(&index)` fixes a searcher snapshot and caches the
  primary-key fast-field column per segment; `search`/`search_with(query,
  top_k, analyzer)` reuse them.
- `search_index(&index, query, top_k)` and `search_index_with(..., analyzer)` are
  one-off compatibility entry points; they no longer reopen the PK column inside
  the hit loop.
- `search_splits(&indexes, query, top_k_per_split, top_k)` searches each split
  and calls `merge_hits` to keep the best score per key.
- `verify::matching_ids` / `matching_scores` evaluate current `(pk, Option<text>)`
  rows and return exact matches with scores. Plain OR queries reuse the analyzer
  for direct term matching; explicit Tantivy syntax or in-batch scores use a tiny
  in-memory Tantivy index.
- The index fast paths (`text_search_index_only`) return candidates and scores
  without full row reads when a coverage proof holds: a single split covering
  every active file, clean non-CDC multi-split chains whose union covers the
  active files, or a valid mutation chain (CDC `base + cdc_delta` or non-CDC
  overlapping upserts) that filters stale documents before top-k. CDC requires a
  matching `cdc_change_column`; a single CDC split must be a
  `cdc_visibility_complete` snapshot, while mutation-backed CDC spans are
  validated by `text_cdc_incremental_ready`/`text_index_cdc_proof_ready`.
  Pending-tail prefixes (SQL), wide projections and other executor-specific
  paths are described in the [SQL reference](sql-reference.md) and
  [Architecture](architecture.md). A covered empty split is valid and returns no
  hits; legacy/overlapping indexes without a mutation chain, splits built with
  another change column, and mismatched snapshots use row verification.

### 5.3 Contracts

- Primary keys inside a split are `u64`; results are `TextHit { id: u64, score:
  f32 }`.
- `TextSplitEntry` contains `split_id`, `filename`, `num_docs`, `file_size`,
  `format_version`, `data_files`, `cdc_visibility_complete`, `cdc_delta`, and
  the optional `cdc_change_column` recorded for CDC builds; commits may also
  carry mutation-chain metadata for incremental covers.
- CDC full builds and incremental CDC delta builds share `TextShardIndexBuilder`:
  without `with_base`, `with_cdc_column(column)` reads CDC-visible rows and
  publishes a `cdc_visibility_complete` snapshot recording the change column;
  with `with_base`, it publishes a `cdc_delta` split containing only newly touched
  rows. `cdc_delta` and `cdc_visibility_complete` are mutually exclusive. A CDC
  full rebuild with no indexable documents publishes a covered empty split so
  the proof remains exact; an incremental CDC catch-up with no documents
  publishes an empty `cdc_delta` split and records its mutation keys.
- If `TextSplitWriter::finish` fails or the writer is dropped early, no catalog
  entry is published; the object must upload successfully before the upper layer
  commits `IndexCatalog`.
- The bundle format, CRCs, and existing `.split` readers remain compatible; it
  does not depend on Parquet/Vortex or a particular object store.

## 6. Errors and limits

- Without a text-index property, Python scan/Daft raise `ValueError`; SQL
  `text_match` still works as an exact full-scan predicate on tables without a
  text index.
- With multiple text columns, pass `text_search_column`/`column` explicitly.
- `text_search_top_k` is candidates **per shard**, not a global row cap; final
  rows depend on shard count and exact verification.
- BM25 statistics are corpus-wide for ordinary queries on mutation-backed
  shards: SQL and multi-bucket Python/Daft queries merge query-wide live
  statistics, native ordered scans and the ES gateway use live statistics, and
  explicit Tantivy syntax keeps per-shard local statistics. Multi-split
  candidate merging can still introduce minor ordering differences versus
  post-compaction ordering.
- No dedicated fast path is provided for `text_score` without `text_match` and a
  finite `LIMIT`; see [Text SQL reference](sql-reference.md).
- `with_positions=false` disables phrase queries; `stored=false` means the index
  cannot return original text.
- Production SQL also pays merge-on-read, exact verification, and multi-bucket
  merging; keep absolute latencies distinct from the scan/Daft/SQL measurements
  in [Benchmarks](benchmarks.md).

## Next

- [Quickstart](quickstart.md)
- [Configuration](configuration.md)
- [Architecture and cache](architecture.md)
- [Text SQL reference](sql-reference.md)
- [Index management](index-management.md)
- [Benchmarks](benchmarks.md)
