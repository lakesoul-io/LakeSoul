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
| Rust crate | `lakesoul-text` build, bundle-open and search APIs; `lakesoul-io` shard builder and shared cache integration | Standalone `.split` build/query without LakeSoul IO/metadata |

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
  single text shard (otherwise native defaults apply). Within a bucket, splits
  are composed shard-wide at read time, so multi-split no longer introduces
  per-split ordering drift. On mutation-backed or exclusion-filtered shards,
  explicit term/phrase/boolean/boost nodes use shard-wide live/exclusion-aware
  statistics; short phrase-prefix BM25 remains on the shard-wide inclusive
  searcher corpus (hits are still filtered). Across buckets, explicit syntax
  intentionally keeps shard-local statistics and can differ from a single
  global index by design (plain queries still use query-wide live statistics).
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
use lakesoul_text::{PreparedTextIndex, SplitBundle};

// Low-level API: open .split bytes from object storage or a local cache file
let bundle = SplitBundle::from_bytes(split_bytes)?; // or SplitBundle::from_file(&cached_path)?
bundle.verify_checksums()?;
let index = bundle.open_index()?;

// Production L2 path: open the keyed local cache container written by the
// shared IndexDiskCache (LSXC header + LSTX payload), validating the key first.
let bundle = SplitBundle::from_cache_file(&cached_path, &cache_key, payload_len)?;
let index = bundle.open_index()?;

// Open once, query many times; reader snapshot and PK columns are reused
let prepared = PreparedTextIndex::open(&index)?;
let hits = prepared.search("quick fox", 10)?;
```

- `SplitBundle::from_bytes` / `SplitBundle::from_file` parse the LSTX
  header/footer and provide a read-only Tantivy `Directory`, opening the index
  through zero-copy `OwnedBytes` slices; the split is not unpacked into a
  directory. The footer parser validates file ranges are ordered and
  non-overlapping, file names are safe and `meta.json` is present.
  `verify_checksums()` checks every file's CRC32, and `heap_payload_bytes()`
  reports the payload bytes the bundle owns on the heap (`0` when it is
  mmap-backed), which the shard cache uses for L1 accounting.
  `mark_checksums_verified()` marks a bundle verified without rescanning (for
  callers that already checked those exact contents in this process); opening
  through `BundleDirectory` otherwise verifies each mapped file's CRC lazily on
  its first access.
- `SplitBundle::from_cache_file(path, expected_key, expected_payload_len)` opens
  the keyed `LSXC` local cache container (`magic`, version, key length, payload
  length, full key, then the LSTX payload). It validates the header, key,
  payload length and file length and returns `TextError::CacheKeyMismatch` for a
  valid file written for another key (callers must not treat that as corruption
  or unlink the file); header/size corruption is `TextError::Invalid`. Payloads
  ≤1 MiB are read into the heap and their per-file CRCs verified; larger
  payloads are memmapped under a process-wide cap of 4096 live mappings (falling
  back to a CRC-verified heap read when the cap is reached or `mmap` fails);
  mappings are bounded per process and eviction only unlinks files, so L2
  mappings/eviction do not exhaust the process address space. The low-level open
  of a mapped payload verifies each file lazily on its first
  `BundleDirectory` access. The production L2 path (`open_split_cached`) instead
  verifies all file CRCs once per process on the first open of an unchanged
  mapped cache file, fingerprinting `(path, len, mtime)`; later loads of the
  unchanged file skip the full scan and call `mark_checksums_verified`, a
  rewritten file is verified again, and a failed check goes through `invalidate`
  plus L3 fallback.
- Production query paths do not hand object-store bytes directly to
  `SplitBundle`: `lakesoul-io` manages L2 through the shared `IndexDiskCache`
  (`<LAKESOUL_CACHE_PATH>/index-cache` with the `text` namespace and the
  `LAKESOUL_INDEX_SSD_BYTES` budget, shared with vector/PK); the key combines
  the store's `disk_identity()` with the full object path, and an L2 hit opens
  the cached file with `SplitBundle::from_cache_file`. The in-process L1 is
  `lakesoul-io`'s shared Moka cache: a small shard view plus per-split keyed
  entries. A multi-split entry holds only its immutable `SplitBundle`; a Full
  placement caches one composed reader only when the planner's conservative L1
  admission check fits, and rebuilds/releases it when an L2 fill/reopen or L1
  eviction/reopen changes bundle allocations (otherwise Full placement keeps
  cached split entries and each query builds a transient reader). For a retained
  reader, concurrent cold composed builds are serialized per view snapshot and
  share it; transient placements build a per-query reader. A
  single-split entry keeps its prepared reader. L1 keys use the
  process-local `StoreCacheNamespace::token()` rather than the L2 disk identity.
  A text split is cached only if its cache file length
  (`20 + key.len() + split.file_size`) is at most half `LAKESOUL_INDEX_SSD_BYTES`
  (vector segments use one quarter); an ineligible split skips L2 lookup at the
  split level (no file open/validation and no L2 miss count), and an existing
  file above the current half-budget limit is left in place but not served. L1
  has a hard single-entry limit: an entry whose `memory_bytes()` exceeds the L1 budget is
  served to the current query but not inserted, so it reloads on every access
  (with a warning). When no split fits the L2 half-budget and the shard's minimum
  heap footprint (`sum(split.file_size)`) exceeds L1, the text loader bypasses
  the shared cache and calls the same direct loader as cache-off; ineligible
  splits also skip their L2 lookup at the split level, and lease handling is
  unchanged.
- L2 fill uses L1-level 2Q and counts only logical search accesses: the first
  shard search reads object storage and keeps the bundle pending, while the
  second logical search access to that shard asynchronously writes the local
  cache file (strict 2Q; an entry above the L1 budget is not filled on its first
  access). Writes use a temp file + fsync + atomic rename, with in-process fills
  deduplicated per split and capped at 2 concurrent writes. Cross-process fills
  coordinate via a sibling `<hash>.lock.tmp` file created with `create_new`
  (O_EXCL, RAII unlink); a lock at least 10 minutes old is taken over once. Under
  the lock an existing valid cache file for this key is fully
  `verify_checksums`-checked and reused without rewriting, a valid file for
  another key is preserved and reported busy, and a corrupt file is atomically
  replaced. Busy/retry/dedup outcomes keep the pending bundle for a later search
  access; fatal (fill-task join failure) and rejected (not admitted by
  `IndexDiskCache`, e.g. the shared budget shrank or the cache was disabled
  before insert) do not.
  Fills emit `lakesoul_text_cache_fill_total{outcome="written|existing|retry|busy|fatal|rejected|dedup"}`
  (bytes increase `lakesoul_text_cache_fill_bytes_total` only on an admitted
  `written` fill), and L2 lookups emit
  `lakesoul_text_split_cache_hits_total` / `_misses_total`. Once all cacheable
  splits are filled, the heap-backed L1 entry is dropped and the next query
  reopens it from L2 (mmap-backed for larger payloads, heap-read for small
  ones). `SplitCache` and `LAKESOUL_TEXT_SPLIT_CACHE_DIR` were removed (the old
  variable is warned about once and ignored).
- Read leases are acquired lazily: `LakeSoulIOConfig::with_index_lease_provider`
  supplies an `IndexLeaseProvider` to the cache loader, which leases the exact
  resolved commit (`acquire_lease_at`) only on an L1 miss and holds it for the
  load. L1 hits never acquire a lease; an L1 miss acquires one even when the
  split payloads then hit L2, because the loader may read the mutation sidecar
  or fall back to L3. For a mutation-backed shard, on a view L1 miss, the
  mutation chain is loaded first under this lease and the planner reserves its
  actual `estimated_heap_bytes()`; a warm view L1 hit skips both the planner and
  the mutation-sidecar read. The SQL executor, ES gateway and Python/Daft use
  this provider;
  Python/Daft resolve text commits with `resolve_text_index_shards` (no lease),
  pass `CatalogTextLeaseProvider` via `with_index_lease_provider`, and compute
  cross-bucket stats through `shard_live_stats_leased`; `_text_global_stats` no
  longer pre-fetches text leases. Vector commits keep their pinned checked read
  leases, and the maintenance builder's base open passes no provider. A pure-text
  scan still uses a per-call runtime; the text lease drops in the cache loader
  (release is fire-and-forget on the current runtime, TTL as fallback).
- `PreparedTextIndex::open(&index)` fixes a searcher snapshot and caches the
  primary-key fast-field column per segment; `search`/`search_with(query,
  top_k, analyzer)` reuse them.
- `query_terms_for_statistics(query, analyzer)` extracts term leaves for
  explicit and plain queries; `search_with_stats(...)` / `search_with_stats_filtered`
  supply statistics to every provider-aware Tantivy node (term, phrase, boolean,
  boost). Tantivy 0.26's `PhrasePrefixQuery` remains an exception and scores
  from the searcher.
- `search_index(&index, query, top_k)` and `search_index_with(..., analyzer)` are
  one-off compatibility entry points; they no longer reopen the PK column inside
  the hit loop.
- `search_splits(&indexes, query, top_k_per_split, top_k)` searches each split
  and calls `merge_hits` to keep the best score per key. This low-level helper
  remains for callers holding separate indexes; production multi-split shard
  queries compose one shard-wide searcher at read time instead of merging
  per-split top-k.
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
  statistics, native ordered scans and the ES gateway use live statistics.
  Within one hash-bucket shard, every query syntax uses shard-wide statistics
  because all splits are composed into one searcher at read time; within a
  shard, provider-aware explicit nodes (term, phrase, boolean, boost) use
  live/exclusion-aware statistics on mutation-backed or exclusion-filtered
  shards, removing pre-/post-compaction score drift for those nodes.
  `PhrasePrefixQuery` remains an exception in Tantivy 0.26: it ignores the
  external statistics provider and scores from the searcher, so short
  phrase-prefix BM25 still uses the shard-wide inclusive searcher corpus (hits
  are still mutation/exclusion filtered); rare short-prefix residuals also come
  from per-segment `max_expansions`/ties. Across multiple hash buckets, explicit
  Tantivy syntax intentionally keeps shard-local statistics and can differ from
  a single global index by design.
- No dedicated fast path is provided for `text_score` without `text_match` and a
  finite `LIMIT`; see [Text SQL reference](sql-reference.md).
- `with_positions=false` disables phrase queries; `stored=false` means the index
  cannot return original text.
- Cold starts (uncached split/first open) get no fast-path benefit; L1 is lost
  on process restart, while a surviving shared L2 only needs the keyed-container
  validation plus open (the first L2 miss still downloads and fills
  asynchronously on the second search access to that split; an entry above the L1
  budget is no exception); `LAKESOUL_CACHE=0` disables both L1 and L2; L1/L2 share
  budgets with vector and have no per-kind fixed quota. L1 enforces a hard
  single-entry limit — an entry above the L1 budget is served to the current
  query but never inserted, so it reloads on every access instead of evicting
  resident entries — and a shard bypasses the cache only when the P/S/U
  planner covers no split or less than one eighth of its bytes; partial
  coverage pins/places the covered splits and only U splits read L3. At the
  pre-composition 64MiB-target Phase 1 baseline, MS MARCO's 12 splits are fully
  covered at L1=500MiB/L2=2GiB and L2=1GiB, while L1=500MiB/L2=0 pins eight and
  leaves four U (a partial speed-up). T10-6 (pre-Phase-1 cache-size sweep) measured default-budget native/
  SQL/PG gains of 1.66–1.89× (SciFact), 2.32–5.04× (TREC-COVID), 12.54–17.69×
  (T2Retrieval), 23.43–43.10× (MS MARCO) and 36.43–65.50× (mMARCO-zh), ES gains
  on every cacheable configuration (1.08–3.33×; default cold-L2 1.10–3.25×),
  and 0.95–1.04× of off for uncacheable configurations. Pre-composition Phase 1
  multi-split results are historical:
  [Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions)
  (MS MARCO native 53–54 QPS at L2=2GiB, 54.3 at L2=1GiB, 6.4 at L1=500MiB/L2=0).
  After read-time shard composition (2026-12-31), warm-cache QPS is ~942 on
  TREC-COVID (171k docs, 9 splits; single-split baseline 481), ~551 on
  T2Retrieval (118k, 21 splits) and ~667 on MS MARCO 1M (9 splits); SciFact
  (39 splits) exact top-k recall is 0.9982 and its plain qrels match the
  single-index baseline (Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10 0.6611).
  See
  [Benchmarks T10-6](benchmarks.md#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement).
  An older-commit query never evicts a newer cached entry; invalidate waits for
  in-flight loads.
  Current limitations: a mapped (>1 MiB) L2 file is CRC-verified once per process
  on the first open of an unchanged file (fingerprint: path+length+mtime); later
  loads skip the rescan, and a file tampered with after verification while
  keeping the same length and mtime is not re-detected. The low-level
  `SplitBundle` API can still verify mapped files lazily per file on first access. The
  `RetrievalSnapshot` boundary is not wired into a hybrid query plan; large
  mapped payloads are bounded to 4096 mappings per process and eviction only
  unlinks files, so mappings/eviction do not exhaust the address space;
  `lakesoul_text_split_live_mappings` reports the mapping count sampled at the
  last cached shard open, while old-commit/L2-mapping retention is bounded by
  the L1 LRU and that cap and has no TTL cleanup; L1
  metrics have a per-kind dimension (text/vector/unknown) but no namespace
  dimension;
  Python/Daft use the lazy text lease provider while vector commits keep pinned
  checked leases, and the maintenance builder's base open takes no lease; L2
  capacity accounting is per process, while cross-process fill coordination uses
  a `.lock.tmp` file (O_EXCL, 10-minute stale takeover; cold misses can still
  download once per process and stale takeover can briefly double-write, with
  unique temp names and atomic rename). Startup
  cleanup adopts visible files into the per-process LRU and removes `.tmp`
  (including residual `.lock.tmp` files) older than one hour, so a restart does
  not let the directory grow toward 2× the budget, but a cleanup concurrent with
  queries can cause an extreme re-download window.
- ES gateway candidate verification fetches rows with a DataFusion
  `pk IN (...)` predicate. When `LAKESOUL_INDEX_SSD_BYTES > 0` (which also
  enables the PK locator in the shared L2 pool), predicate lookups keep point
  lookups on the indexed path for `key_count < 16` and use the indexed take for
  `key_count >= 16` only when `query_rows >= key_count * 100_000`; otherwise they
  fall back to a regular scan. This is a generic rows/keys rule independent of
  ES and of the data-file format (Vortex/Parquet); see
  [Cache design §5.5](cache-design.md#55-pk-locator-sharing-and-sparse-predicate-fallback).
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
