---
sidebar_position: 4
sidebar_label: Architecture and cache
---

# Full-text search architecture and cache

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page explains LakeSoul full-text search for users and integrators: layers,
split layout, build/search flows, exact verification, upsert/compaction, and
in-process/local caches. See [API reference](api.md) for interfaces,
[Configuration](configuration.md) for parameters, and [Quickstart](quickstart.md)
for the short path.

## 1. Layers

Full-text search is not a separate service; it is a **secondary index beside the
table**:

- Table data files (Parquet or Vortex) remain the source of truth for rows.
- Text indexes store immutable splits (`.split` objects under `_text_index/`) that
  return candidate primary keys and BM25 scores.
- Which rows and versions are visible is still determined by merge-on-read, CDC
  tombstones, snapshots, and exact verification.

| Layer | Component | Responsibility |
|---|---|---|
| Access | Python SDK, scan API, Daft, DataFusion SQL, pgwire, ES gateway | Declare indexes and issue queries |
| Orchestration | `lakesoul-datafusion` (`text_index.rs`, planner, UDF, `LakeSoulTextSearchExec`) | Auto build/rebuild, pushdown, candidate budget, exact verification |
| IO/cache | `lakesoul-io/src/text/`, `index/cache.rs`, `index/gc.rs` | Shard build, split open/cache, candidate filtering, verify stream |
| Engine | `lakesoul-text` | Tantivy index, BM25 top-k, split I/O, exact matching |
| Storage/control | Object storage, PostgreSQL | Data files and `.split` objects; `index_shard`/`index_commit` metadata |

`lakesoul-text` deliberately does not depend on `lakesoul-io` or metadata: it
accepts `(u64 key, text)` rows, produces a self-contained split, and can open and
query it standalone.

## 2. Data model and object layout

### 2.1 Tables, shards, splits

Each indexed text column is sharded by **`(partition_desc, hash_bucket_id)`**:

```text
documents/_text_index/body/
├── -5/0/1234abcd....split        # unpartitioned table, shard 0
├── -5/1/5678efgh....split
├── range=2024-01-01/0/....
└── ...
```

- Unpartitioned tables use `-5`; each partition of a partitioned table is a
  separate shard and does not share statistics.
- `bucket_id` comes from the data-file name and is controlled by the table's
  `hash_bucket_num` (default 4 when created with a primary key through the
  Python SDK; lower layers fall back to 1 when absent).
- A split is an immutable Tantivy index packaged into **one object**
  `{split_id}.split`. A shard may have one base split and multiple delta splits.
- A split records the `data_files` it covers; new data files are not represented
  in index candidates until a split covers them (queries still read their rows).

### 2.2 Catalog commits

Text and vector indexes share the PostgreSQL index ledger (`index_shard`,
`index_commit`, and related tables):

- `index_shard` identifies a shard (`kind='text'`, `index_prefix`).
- `index_commit` stores each generation's `version`, `header` (including
  `TextIndexConfig`), and accumulated `segments` list.
- **Delta** appends a new split to the same generation's list.
- **Rebuild** creates a new generation; the old commit is retained until GC grace
  expires.
- The upper layer commits only after the split object has uploaded successfully;
  a failed build/upload publishes no commit.

### 2.3 Split bundle format

```text
LSTX | format_version | Tantivy files... | footer JSON | footer_len (u32 LE)
```

- Header: `LSTX` magic and format version.
- Payload: `meta.json` and segment files (terms, postings, fast fields, field
  norms, etc.).
- Footer: `num_docs` and `{name, offset, len, crc32}` per file.
- On read, magic, version, size, and every file CRC are checked before the files
  are materialized to local cache and opened.

Fixed split schema:

| Field | Type | Options | Purpose |
|---|---|---|---|
| `__lakesoul_pk` | `u64` | `INDEXED \| FAST` | Map doc addresses back to table keys and support upsert deletes |
| `text` | text | indexed; optional positions/stored | BM25 searched field |

The tokenizer is not persisted in Tantivy segment metadata: both build and open
register it from `TextIndexConfig` (`jieba`, `default`, `en_stem`, `whitespace`,
`raw`). Builds merge into one segment by default to avoid per-segment query
overhead; multi-segment splits remain valid objects.

## 3. Build flow

```text
Data commit (write_arrow / write_daft / SQL INSERT / CDC)
  │
  └─ write path commits data files only (no index build, no index compaction)
       │
       └─ unified maintenance worker (lakesoul index_maintenance) or explicit build
            ├─ group pending/active files by (partition, bucket, column)
            ├─ decide delta vs full rebuild:
            │    ├─ CDC table → rebuild touched shards from every active file
            │    └─ delta/base drift exceeds max_delta_ratio → rebuild from every active file
            ├─ TextShardIndexBuilder (lakesoul-io)
            │    ├─ merge-on-read row stream (current versions; CDC deletes filtered when configured)
            │    ├─ strictly increasing unique keys? → TextSplitWriter::StrictlyIncreasing
            │    │    otherwise fall back to TextSplitMode::Upsert (delete-before-add)
            │    ├─ local Tantivy build → force one segment (default)
            │    └─ streaming LSTX bundle → generic object_store multipart upload
            ├─ IndexCatalog commit (Delta or Rebuild)
            └─ best-effort GC after a successful commit, subject to config
```

Key points:

- **Build input is the merge-on-read output.** Multiple physical versions of a key
  are merged to the current visible row before the builder sees them. CDC tables
  use the CDC-aware reader (delete tombstones filtered) and force a full shard
  rebuild from every active file, so the single resulting split records
  `cdc_visibility_complete = true`, the exact `cdc_change_column` used for the
  build, and one `data_files` list covering the whole active snapshot. When a
  CDC rebuild has no indexable documents (for example all rows were deleted),
  it still publishes an empty split carrying that proof so the shard is not
  treated as permanently pending.
- **Strictly increasing fast path.** If keys are strictly increasing and unique,
  the new split cannot be superseded by an earlier row in the same input, so the
  builder skips per-document `delete_term`. If order or uniqueness cannot be
  proven, it drops the temporary index and falls back to the full upsert path
  (last occurrence wins within the input).
- **Streaming.** The builder reads Arrow batches from `stream_shard_batches`,
  extracts `(pk, text)` per batch, and writes to Tantivy without collecting the
  whole shard's RecordBatches and strings.
- **Streaming packaging.** LSTX files are read sequentially, CRC'd while
  streaming, and written via `object_store` multipart in fixed-size chunks; two
  full copies of the index never need to stay in memory.
- **Rebuild scope.** `build_text_index(rebuild=True)` and worker auto triggers
  read all active files of the shard; `rebuild_mode=none` only appends deltas
  for non-CDC tables. CDC tables always rebuild each touched shard from its
  complete active file set because delta splits cannot retract updates or delete
  tombstones; worker CDC maintenance rebuilds only the touched `(partition,
  bucket)` shards of the write (each from its full active files), while explicit
  `build_text_index` rebuilds every shard. Legacy or incremental CDC indexes,
  and CDC splits whose recorded change column differs from the table property,
  therefore stop using the fast path until rebuilt.
- **Failure handling.** Index builds run in the maintenance worker (or an
  explicit build), never in the data write path; a build or index-commit failure
  does not delete committed data files and leaves the previous index readable,
  while the worker retries with backoff. Worker CDC maintenance attempts every
  remaining touched partition and configured text column, then reports all
  failures together; a failed shard keeps its older split and stays on exact
  verification until a later rebuild succeeds.

## 4. Search flow

```text
SQL / scan / Daft
  │
  ├─ parse text_index_columns and the current catalog commit
  ├─ read or load splits (SplitCache → local files → Tantivy Index)
  ├─ PreparedTextIndex: cached searcher snapshot + PK column per segment
  ├─ per split: analyze query → TopDocs (BM25) → materialize primary keys
  ├─ merge candidates by primary key (keep highest score)
  ├─ inject a primary-key candidate filter
  ├─ exact-cover fast path (one split covers all active files, CDC-visible build with matching change column for CDC tables, matching analyzer, PK/score only, no mutations) → return candidates and scores (possibly empty)
  └─ otherwise read current rows (merge-on-read / CDC) → exact verification → return real matches
```

### 4.1 Entry points

- **Scan API**: by default a low-level candidate interface: each bucket's reader
  takes `text_search_top_k` candidates (roughly `top_k × shards` rows maximum),
  with no global order. With `text_search_order_by=true` + `text_search_limit=k`,
  the Python layer collects candidates with the `max(10 × k, 100)` per-bucket
  budget and sorts/truncates by BM25 descending (ties by primary key ascending),
  producing the same global top-k as DataFusion SQL `LIMIT k`; with
  `text_search_scores=true` it also returns `__lakesoul_text_score`.
- **Daft `text_search`**: over-fetches `max(top_k × 3, 16)` per bucket, sorts
  globally by score in Daft, and truncates to `top_k`.
- **SQL**: `text_match` + finite `LIMIT` pushes down to
  `LakeSoulTextSearchExec`; each bucket's default candidate budget is
  `max(10 × LIMIT, 100)`, then the residual predicate/verification filters stale
  rows. `ORDER BY text_score(...) DESC` orders by score; `text_score` is
  projectable.
- **ES-compatible gateway**: same underlying index and verification via an
  Elasticsearch-style `_search`; see [gateway docs](../../connectors/elasticsearch-gateway.md).

### 4.2 Exact verification

The index returns **possible** matches whose indexed text may be stale:

```text
candidate primary keys → current rows (merge-on-read + CDC tombstone filtering)
                       → matching_scores(config, rows, query)
                            rebuild tiny in-memory Tantivy over current text with same tokenizer
                       → drop non-matching/deleted rows, keep current BM25 scores
```

For an **exact-cover** query (one split covering every active file of the bucket,
matching analyzer/header, PK/score-only projection, no pending mutations and no
extra filter), the reader returns candidate PKs and scores directly from the
index, skipping the row read and verification above. In SQL, projecting
`text_score(...)` keeps the text column in the scan projection, so
score-projecting SQL queries use verification instead; Python ordered scans
projecting only the PK and `__lakesoul_text_score` qualify. CDC tables
additionally require `cdc_visibility_complete` and a `cdc_change_column` equal
to the current table/query change column; both are produced only by a full
rebuild over all active files through the CDC-aware reader. A covered empty
split is still an exact-cover proof, so an all-delete shard uses the fast path
and returns no hits. Legacy CDC indexes, splits built with another change
column, multi-split/incremental indexes, snapshots whose active files differ
from the split's coverage, or builds without the proof fall back automatically.
SQL scans of partitioned tables materialise the range-partition columns and
honour the projection, and currently stay on the verified path; Python ordered
scans can still use the per-partition exact-cover fast path.

Consequences:

- Rows updated to text that no longer matches, empty text, or deleted rows are
  not returned.
- Exactness refers to the **match predicate on candidates**. If a shard has not
  been compacted for a long time, stale index entries can consume top-k/candidate
  budget and keep genuinely matching new rows out of the candidate set. Rebuild
  after substantial updates.
- Verification adds CPU cost per candidate batch; SQL can disable duplicated I/O
  verification when the upper `text_match` predicate already verifies, but score
  requests still enable verification.

### 4.3 Hot query path

The old implementation called `fast_fields().u64(PK_FIELD)` **for every top-k
hit**. On 8.84M documents this cost about 0.51–0.53 ms per hit and dominated
large-set p50 latency. Today:

- `PreparedTextIndex` fixes an `IndexReader`/`Searcher` snapshot at open and
  caches a `Column<u64>` per segment.
- The hit loop only reads the primary key by `DocId`.
- The production `CachedTextShard` stores prepared splits.
- The `search_index` compatibility entry opens the columns once per query.

## 5. Caching

There are two layers: an **in-process shard cache** and a **local split-file
cache**; object storage remains the source of truth.

### 5.1 In-process shard cache

- Implementation: `lakesoul-io/src/index/cache.rs` (Moka LRU with byte budget).
- Key: `(kind, store identity, index_prefix)`; value records the resolved
  `commit_id`.
- Value: `CachedTextShard { commit_id, indexes, prepared, bytes }`; queries for
  the same commit reuse open Tantivy indexes and prepared readers/PK columns.
- Invalidation: resolving a new commit (delta/rebuild) stops hitting the old
  entry; new queries load the new splits.
- Capacity: uses the unified adaptive index cache budget. `LAKESOUL_CACHE=0`
  disables the in-process index cache (and unified disk cache tiers); unset keeps
  the default budget enabled.
- Observe `lakesoul_index_cache_hits_total`, `_misses_total`, and
  `_evictions_total`.

### 5.2 Local split-file cache (`SplitCache`)

- Path: `{root}/{sanitized_index_prefix}/{split_id}/`.
- Default root: `LAKESOUL_TEXT_SPLIT_CACHE_DIR`, otherwise
  `lakesoul_text_split_cache` under the system temp directory.
- First open: read `{split_id}.split` from object storage, verify file size,
  header, footer, and every file CRC, unpack to a staging directory, and
  atomically rename into place.
- Later opens: if `meta.json` exists, reuse the materialized directory with
  `Index::open_in_dir` (mmap-backed).
- Each new split has a random `split_id`; updates never overwrite old cache
  directories. Reclaim old directories according to your deployment policy.

The open cost is download + unpack + verify + Tantivy open. Query-time access
does not hit object storage unless a new `SplitCache::open` or in-process cache
miss occurs. After a process restart, the first query re-materializes the split
or reopens an existing local directory and must prepare its reader again.

### 5.3 Cache, leases, and GC

- Before deleting old generations, catalog GC checks read leases and the
  `gc_grace_seconds` window so objects in active queries are not removed.
- A local `SplitCache` may retain old split files, but queries depend only on the
  current resolved catalog commit.
- After compaction (rebuild) creates a new generation, old splits remain until
  readers release their leases and the grace period expires.

## 6. Upsert and compaction

- **Delta append**: each write appends a new split for new files; old versions in
  older splits remain.
- **Exact verification** prevents stale rows from being returned; stale entries
  may still consume candidate budget.
- **Auto compaction**: default `rebuild_mode=auto`, `max_delta_ratio=1.0`. When
  `(total_docs - base_docs) / base_docs > max_delta_ratio` (the first split of
  the generation is the base), the shard is rebuilt from all active files into a
  new split and a new generation.
- **Manual rebuild**: `build_text_index(rebuild=True)` /
  `build_table_text_index(..., rebuild=True)` force a rebuild from active files;
  required after changing the tokenizer.
- **Physical deletion**: GC removes old splits after the grace period and leases
  expire; `rebuild_mode=none` never auto-compacts.
- **Strict fast path vs upsert**: the fast path changes only how a new split is
  written (omitting unnecessary deletes), not cross-split visibility. Any input
  not proven strictly increasing and unique falls back to the delete-before-add
  upsert mode.

## 7. Consistency and boundaries

- **Upload before commit**: the complete `.split` is uploaded first, then the
  catalog is committed; a failed upload publishes no catalog entry.
- **Concurrency**: different shards can build in parallel; concurrent commits to
  the same shard are coordinated by catalog generation/version; queries fix the
  split set from the commit they resolved.
- **Cross-shard ranking**: BM25 statistics are per split/shard, so cross-shard
  merging is approximately global BM25, not exact corpus-wide BM25.
- **Format independence**: `.split` is self-contained and uses only the generic
  `object_store` interface; text indexes do not require Parquet or Vortex data or
  a particular object-store implementation such as MinIO.
- **Data correctness**: the index is derived data; data files, commits,
  snapshots, MOR/CDC, and time travel semantics are not changed by text indexes.

## 8. Performance re-measurement

The 2026-12 re-test on full BEIR corpora and real MinIO is documented in
[Benchmarks T8](benchmarks.md#t8--2026-12-end-to-end-retest-python-scan--datafusion-sql-minio).
It separates two measurement levels:

- **Engine level** (Rust `lakesoul-text` querying a prepared split directly):
  prepared primary-key column reuse cuts MS MARCO p50 from 55.0 ms to 5.12 ms;
  streaming build/upload cuts peak build RSS from 15.8 GiB to 5.3 GiB; a
  delete-path ablation shows per-document `delete_term` was the main source of
  the old build time and memory.
- **End to end (index-only fast path, after the query fixes)** (Python SDK
  write + `build_text_index`, then Python ordered scan or DataFusion SQL over
  the same table): MS MARCO data write 92.2 s, index build 94.1 s, peak build
  RSS 6.20 GiB; top-100 query p50 is 19.69 ms for Python scan and 20.30 ms for
  DataFusion SQL (100-query sample), with identical result sets and orders.
  Before the fixes the same scope measured 1,762 / 1,599 ms; the old cost was
  dominated by the 10× candidate over-fetch, exact verification row reads, SQL
  residual predicate/projection issues, and Python scan materialization rather
  than BM25 scoring inside the engine.

See T8 for the complete tables, sampling, and known limitations.
