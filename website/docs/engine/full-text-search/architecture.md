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
  separate shard and does not share split-level statistics (ordinary queries
  merge query-wide live statistics on mutation-backed shards).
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
            │    ├─ analyzer/header change, invalid CDC proof, damaged/missing chain, or non-CDC legacy base → rebuild
            │    ├─ auto and delta/base or stale-key/live ratio exceeds max_delta_ratio → rebuild
            │    └─ otherwise append delta (non-CDC) or cdc_delta + mutation chain (CDC)
            ├─ TextShardIndexBuilder (lakesoul-io)
            │    ├─ full/non-CDC: merge-on-read current rows; CDC full: CDC-aware reader filters tombstones
            │    ├─ CDC delta: read raw delta events; tombstones produce no documents but all touched keys enter the mutation chain
            │    ├─ strictly increasing unique keys? → TextSplitWriter::StrictlyIncreasing
            │    │    otherwise fall back to TextSplitMode::Upsert (delete-before-add)
            │    ├─ local Tantivy build → force one segment (default)
            │    └─ streaming LSTX bundle → generic object_store multipart upload
            ├─ IndexCatalog commit (Delta or Rebuild) + mutation chain when applicable
            └─ GC sweep / best-effort GC after a successful commit, subject to config
```

Key points:

- **Build input is merge-on-read output for full and non-CDC builds**, while CDC
  incremental builds read the raw delta events: tombstones produce no documents
  but every touched primary key (including empty text) enters the mutation
  chain. A CDC full build uses the CDC-aware reader (delete tombstones filtered)
  and records `cdc_visibility_complete = true`, the exact `cdc_change_column`,
  and one `data_files` list covering the active snapshot; a CDC incremental build
  (`base + cdc_delta`) records `cdc_delta = true` (mutually exclusive with
  `cdc_visibility_complete`) and relies on the commit's mutation chain at query
  time. Rebuilds with no indexable documents publish covered empty splits (full
  snapshots carry the proof; empty `cdc_delta` splits keep coverage through the
  chain and files).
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
- **Rebuild scope.** Full rebuilds read all active files of the shard and occur
  when a shard is new/unreadable, analyzer/header mismatches, the CDC base proof
  is invalid or the mutation chain is damaged/missing, a non-CDC
  overlapping/legacy base is repaired in `auto` mode, `auto` compaction triggers
  (delta/base or stale-key/live ratio), or an explicit rebuild is requested.
  `rebuild_mode=none` disables automatic compaction only; analyzer, chain and
  CDC-proof failures still trigger repair rebuilds. Explicit CDC builds always
  rebuild from all active files. Automatic maintenance touches only the affected
  `(partition, bucket)` shards; parallel per-shard builds use a bounded dynamic
  job count (two jobs for up to four shards, three for more; capped at the shard
  count; a single shard is serial) and isolate per-shard CAS/panic failures,
  reporting them together. Legacy/invalid CDC spans and splits with another
  change column fall back to verified reads until rebuilt.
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
  ├─ coverage fast path (clean cover, mutation-backed chain, or SQL pending-tail prefix; matching analyzer, query-wide live stats; PK/score-only or mappable SQL wide projections) → return/filter candidates and scores
  └─ otherwise read current rows (merge-on-read / CDC) → exact verification → return real matches
```

### 4.1 Entry points

- **Scan API**: by default a low-level candidate interface: each bucket's reader
  takes `text_search_top_k` candidates (roughly `top_k × shards` rows maximum),
  with no global order. With `text_search_order_by=true` + `text_search_limit=k`,
  the Python layer collects candidates with the `max(10 × k, 100)` per-bucket
  budget, uses query-wide live BM25 statistics when each participating bucket has
  a single text shard (otherwise native defaults), and sorts/truncates by BM25
  descending (ties by primary key ascending), matching DataFusion SQL `LIMIT k`;
  with `text_search_scores=true` it also returns `__lakesoul_text_score`.
  Index-only applies to PK/score narrow projections over resolved shards;
  pending-tail and wide top-k materialization are SQL-only.
- **Daft `text_search`**: over-fetches `max(top_k × 3, 16)` per bucket, verifies
  candidates, sorts globally by score in Daft, and truncates to `top_k`. Ordinary
  queries use query-wide live statistics when each bucket has a single text
  shard (otherwise native defaults); Daft does not use SQL index-only/pending-tail
  fast paths.
- **SQL**: `text_match` + finite `LIMIT` pushes down to
  `LakeSoulTextSearchExec`; each bucket's default candidate budget is
  `max(10 × LIMIT, 100)`. SQL can use index-only for narrow PK/score projections,
  index ranking + top-k materialization for mappable wide projections, mutation
  chains to filter stale candidates before top-k, and pending-tail hybrid
  execution for uncovered files. `ORDER BY text_score(...) DESC` orders by score;
  `text_score` is projectable. See [SQL reference](sql-reference.md).
- **ES-compatible gateway**: reuses the text index and verification through an
  Elasticsearch-style `_search`, uses live BM25 statistics for candidate
  retrieval and corpus-wide rescoring, and scans uncovered tail files itself;
  see [gateway docs](../../connectors/elasticsearch-gateway.md).

### 4.2 Exact verification

The index returns **possible** matches whose indexed text may be stale:

```text
candidate primary keys → current rows (merge-on-read + CDC tombstone filtering)
                       → matching_scores(config, rows, query)
                            rebuild tiny in-memory Tantivy over current text with same tokenizer
                       → drop non-matching/deleted rows, keep current BM25 scores
```

For a **coverage-proof** query, the reader or SQL executor can skip full row reads:

- **Clean cover:** one split covering every active file (a CDC single split must
  be a `cdc_visibility_complete` snapshot for the current change column), or
  non-CDC multi-split chains that are all clean and whose union covers the active
  files.
- **Mutation-backed cover:** the commit carries a valid mutation chain
  (`mutation_head` + `mutation_records` + `text_mutation_incremental_ready`),
  covering CDC `base + cdc_delta` or non-CDC overlapping upserts. Collectors
  filter stale documents through the chain before top-k; CDC also requires
  `text_index_cdc_proof_ready`, and a covered empty snapshot is valid.
- **Pending-tail (SQL ordered plain queries):** when uncovered active files
  exist, the covered prefix uses the index and the tail is scanned exactly;
  tail-touched keys (including CDC tombstones) are excluded from the index prefix
  before top-k, up to a limit; beyond that or without a valid proof, the query
  falls back to exact scan.

In SQL, narrow PK/score projections use index-only; wide projections that map to
data columns (including `text_score(...)`) use index ranking plus top-k
materialization. Python ordered scans use index-only only for PK/score narrow
projections over resolved index shards; payload projections, Daft candidate
paths, SQL partitioned scans, non-`text_score` ordering, residual predicates,
`LIMIT+OFFSET > 10,000`, legacy overlapping chains without mutation proof,
mismatched CDC/time-travel proofs, and filter-only pending buckets fall back to
verified reads. A covered empty split is still a valid proof and returns no hits.
Tie truncation in the SQL fast path is not guaranteed to match full exact
sorting, while sets, tie-aware/recall metrics and nDCG are preserved.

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

## 6. Upsert, compaction and live statistics

- **Incremental maintenance:** non-CDC catch-ups append delta splits; overlapping
  upserts write mutation sidecars/chains when the base proof allows it. CDC
  tables with a valid base proof append `cdc_delta` splits and a mutation chain;
  explicit CDC builds, proof/chain failures and compaction rebuild from all
  active files. `cdc_delta` and `cdc_visibility_complete` are mutually exclusive.
- **Stale-row handling:** mutation-chain filtering drops stale documents before
  top-k on mutation-backed covers; on fallback paths exact verification drops
  stale rows, but stale entries may consume candidate budget.
- **Auto compaction**: default `rebuild_mode=auto`, `max_delta_ratio=1.0`. Rebuild
  from all active files when `(total_docs - base_docs) / base_docs >
  max_delta_ratio` (the first split of the generation is the base), or when
  stale mutation keys / live docs reach `max_delta_ratio` (`live_docs > 0`).
  `rebuild_mode=none` disables automatic compaction only; analyzer,
  mutation-chain and CDC-proof failures still trigger repair rebuilds.
- **Explicit rebuild**: `build_text_index(rebuild=True)` /
  `build_table_text_index(..., rebuild=True)` and PostgreSQL `REINDEX` /
  `lakesoul_rebuild_index` rebuild from active files; explicit CDC builds are
  always full even with `rebuild=False`; required after changing the tokenizer.
- **Parallel maintenance and GC:** per-column shards build on parallel OS threads
  with a bounded dynamic job count (two for up to four shards, three for more;
  capped at the shard count; single shard serial); per-shard CAS/panic failures
  are isolated. Text GC sweeps run on `--once` and periodically in long-running
  mode; old splits are removed only after `gc_grace_seconds`, reader leases and
  `gc_keep_generations`.
- **Live BM25 statistics:** ordinary (non-explicit syntax) queries use live
  statistics on mutation-backed shards. SQL and multi-bucket Python/Daft queries
  merge query-wide live statistics; native ordered scans use shard-live
  statistics by default (inclusive merge for clean multi-split, local for a
  single clean split); the ES gateway uses live statistics for candidate
  retrieval and rescoring. Explicit syntax keeps per-shard local statistics.
  Multi-split candidate merging can still produce minor ordering differences
  versus post-compaction ordering.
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
- **Cross-shard ranking**: ordinary (non-explicit syntax) queries merge
  query-wide live BM25 statistics on mutation-backed shards, so cross-shard
  ranking uses current corpus statistics; explicit Tantivy syntax keeps per-split
  local statistics, and multi-split candidate merging can still produce minor
  ordering differences versus post-compaction ordering.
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
