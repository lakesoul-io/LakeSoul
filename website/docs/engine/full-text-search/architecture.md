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
in-process/local caches. See [Cache design](cache-design.md) for the cache
rationale and invariants, [API reference](api.md) for interfaces,
[Configuration](configuration.md) for parameters, and
[Quickstart](quickstart.md) for the short path.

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
- Build computes and records each file's CRC while streaming the bundle; the
  first download from object storage checks file size, magic, version and every
  file CRC. On an L2 hit, the read path checks magic, version, footer bounds and
  file offsets, then opens the read-only `SplitBundle` directly — **the split is
  never unpacked into a directory**. A local L2 cache file wraps the same LSTX
  payload in a keyed `LSXC` container (magic, version, key length, payload length
  and the full cache key); an L2 hit validates that header, key, payload length
  and file length. Cached payloads up to 1 MiB are read into the heap and their
  per-file CRCs are verified on every hit. Larger mapped payloads are verified
  once per process on the first open of an unchanged cache file (fingerprint:
  path, length and mtime; a rewritten file is verified again); later loads in the
  same process skip the full CRC scan. The low-level `SplitBundle`/`BundleDirectory`
  API can still verify each mapped file lazily on its first access.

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
  ├─ view L1 hit: reuse cached placement and mutation state (no planner or mutation-sidecar read)
  ├─ view L1 miss: lease at resolved commit → (mutation-backed) load mutation chain → plan placement with its actual estimated heap → L2/L3 → SplitBundle
  ├─ single split: PreparedTextIndex (searcher snapshot + PK column per segment)
  ├─ multi-split: compose all split segments into one shard-wide Index/Searcher
  │    (Full placement reuses the view's composed reader only if admitted; else/cold/Partial build a transient reader)
  ├─ analyze query → shard-wide TopDocs (BM25) → materialize primary keys
  ├─ merge candidates by primary key across shards (keep highest score)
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
  retrieval and corpus-wide rescoring, computes each shard's live statistics
  once and passes them into the search collector so the same postings are not
  scanned twice, and scans uncovered tail files itself;
  see [gateway docs](../../connectors/elasticsearch-gateway.md).

All entry points share the statistics rules in §6–§7: on mutation-backed or
exclusion-filtered shards, plain queries and provider-aware explicit nodes
(term, phrase, boolean, boost) use live/exclusion-aware statistics;
`PhrasePrefixQuery` remains an exception that scores from the shard-wide
inclusive searcher corpus, and explicit syntax across multiple hash buckets
stays shard-local.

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

All of these proofs first require the split list to form complete, structurally
valid build groups. The remaining parts of a truncated multi-part build still
list every `data_files` entry, so a union of recorded coverage is not enough:
an incomplete or malformed group makes SQL and the ES gateway fall back to
exact scanning, Python/Daft text scans fail with a maintenance hint, and
maintenance repairs the shard in every `rebuild_mode`.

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
- A single-split shard stores its `PreparedTextIndex` directly and keeps the
  existing inline path with no extra scheduling. A multi-split shard keeps only
  immutable `SplitBundle`s in its per-split entries and composes all split
  segments into one shard-wide Tantivy `Index`/`Searcher` at read time;
  segment-level search runs on the shared bounded executor. For a retained
  composed reader, concurrent cold builds are serialized per view snapshot, so
  one query builds while others wait and share that reader; transient
  placements build a per-query reader. A Full placement
  retains the composed reader only when the planner's conservative L1
  admission check fits (view base + loaded mutation chain's estimated heap +
  composed-reader estimate + split-entry fixed estimates + double-charged
  payload); otherwise the placement stays Full with cached split entries but
  each query builds and drops a transient reader. Cold and Partial placements
  also use a transient reader. For a mutation-backed shard, on a view L1 miss,
  the loader acquires the lazy read lease for the exact resolved commit and
  loads the mutation chain first and passes the preloaded state to the view
  loader, so the planner reserves its actual `estimated_heap_bytes()`; a warm
  view L1 hit skips both the planner and the mutation-sidecar read (with warm
  split entries, no lease is acquired). Cold starts (new process or first open
  of an uncached split) do not get the
  prepared/composed reader benefit. An L1 hit serves the single-split prepared
  reader or the cached composed reader without reopening splits or acquiring a
  read lease.
- The `search_index` compatibility entry opens the columns once per query.

## 5. Caching

Text and vector share LakeSoul's unified index cache; object storage remains the
source of truth. The cache has two layers, an **in-process L1** and a **local
disk L2**. Caches affect latency only: they do not participate in coverage
proofs, mutation chains, CDC visibility, or lease correctness, and there is no
query-result cache.

### 5.1 In-process shard cache (L1)

> **Phase 1 multi-split cache (2026-12-30).** Ordered non-CDC builds now rotate
> splits at `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` (default 64MiB; `0` disables).
> The L1 text value described below is now a small **shard view** (split
> descriptors, P/S/U placement, mutation chain and statistics caches) plus
> **one keyed entry per split**; the per-split preparation, accounting, 2Q fill
> and hard-limit rules below apply to those split entries. L1/L2 placement is
> determined by the deterministic P/S/U planner. **Read-time shard composition
> (2026-12-31):** a multi-split shard always composes one shard-wide
> `Index`/`Searcher` at read time (no environment switch or new user
> parameter); split entries then hold only immutable `SplitBundle`s, the shard
> view may cache one composed reader for Full placement and rebuilds/releases
> it when L2 fill or an L1 eviction/reopen changes bundle allocations, and cold
> or Partial placements use a per-query transient composed reader. For a
> mutation-backed shard, on a view L1 miss, the mutation chain is loaded first
> under the same lazy read lease and preloaded into the view loader, so the
> planner reserves the loaded mutation table's actual `estimated_heap_bytes()`
> (the view weight charges the same estimate) and admits the cached composed
> reader only when the full conservative L1 charge fits; otherwise the placement
> stays Full but queries use transient readers. A warm view L1 hit skips both
> the planner and the mutation-sidecar read.
> When the reader is retained, concurrent cold composed builds are serialized
> per view snapshot and share it; otherwise each query builds a transient
> reader. The single-split path is unchanged. See
> [Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions)
> for the placement rules, measurements and boundaries.

- Implementation: the process-wide Moka cache in
  `lakesoul-io/src/index/cache.rs` (TinyLFU admission + LRU eviction, byte
  budget); text and vector use the same cache, with no text-specific cache
  instance.
- Key: keyed L1 text entries use `(kind, StoreCacheNamespace::token(),
  normalized index_prefix, subkey)`, with trailing `/` trimmed; the **shard
  view** subkey is `v:<commit_id>` and each **per-split entry** subkey is
  `s:<commit_id>:<split_id>`. `token()` is process-local (a process nonce plus
  the store id) and is used only for L1, so entries never cross processes; the
  L2 key uses the separate cross-process `disk_identity()` instead. Each entry
  also records the `commit_id` it was resolved at.
- Value: the shard **view** holds the commit id, split descriptors, P/S/U
  placement, mutation chain, split count, bounded statistics caches and — for
  Full placement of a multi-split shard when the conservative admission check
  fits — one composed reader over the current bundle allocations. A
  single-split **split entry** holds its prepared
  reader/PK columns; a multi-split **split entry** holds only the immutable
  `SplitBundle`, heap accounting and pending L2 fill for that one split (the
  composed reader is the shard-wide query snapshot). There is no public `bytes`
  field; `heap_bytes` is private and used for L1 accounting. Queries for the
  same commit reuse open Tantivy indexes, single-split prepared readers/PK
  columns or the composed multi-split reader, the mutation chain and
  inclusive/live statistics keyed by query terms.
- Admission and concurrency: Moka `try_get_with` is no longer used for shard
  loads. Loaders run under a per-key sharded async lock plus a global
  invalidation `RwLock`: the same commit loads once and waiters reuse the entry;
  different commits never join each other; an older-commit query that loses the
  cache race serves its own loader result without writing, evicting or replacing
  the newer entry; a newer commit inserts and replaces the old entry; a loader
  error belongs only to its own query and is not propagated to other commits'
  waiters. `invalidate`/`invalidate_scoped_commit` take the write guard, wait for
  in-flight loads, then remove entries, so a load cannot resurrect an invalidated
  shard; the scoped variant removes only the exact commit and normalizes the
  prefix.
- Memory accounting: L1 charges process-private heap only. Each prepared reader
  is charged an estimate (`size_of::<PreparedTextIndex>()` + 4 KiB base + 1 KiB
  per segment); a Full multi-split view additionally charges the composed
  reader estimate and the payload bytes of the composed bundles that can be
  retained (L1 splits plus L2 splits no larger than 1 MiB), and its split
  entries keep their own heap accounting (so retained payload is conservatively
  double-charged, which avoids under-counting but can disable composed-reader
  caching on tight L1 budgets); the loaded mutation chain's
  `estimated_heap_bytes()` is charged to the view, and for a mutation-backed
  shard, on a view L1 miss the mutation chain is loaded before planning so the
  planner reserves that same estimated heap before admitting composed-reader
  caching; each shard also reserves a fixed 128 KiB for its bounded statistics
  caches. Payload bytes follow the bundle's backing via
  `SplitBundle::heap_payload_bytes()`:
  an in-memory L3 bundle, an L2 hit with a small (≤1 MiB) heap-read payload,
  and a larger L2 payload that fell back to a heap read (mapping cap exhausted
  or `mmap` failed) all add their actual heap payload bytes; an L2 hit that
  successfully mmaps its payload adds no payload bytes and charges only the
  prepared-reader estimate (mmap file pages belong to the OS page cache). After
  all cacheable splits are filled to L2, the heap-backed entry is invalidated
  and the next query reopens a cache-backed entry; large mmap-backed payloads
  then take much less L1, while heap-read payloads (≤1 MiB or mapping fallback)
  remain charged.
- Single-entry hard limit: before inserting, `get_or_load` /
  `get_or_load_scoped` compare an entry's `memory_bytes()` with the L1 budget. An
  entry larger than the whole budget is still served to the current query, but
  it is never inserted; every access is a miss that reloads, and a warning logs
  that the shard exceeds the cache budget and reloads on every query. The rule
  applies to text and vector entries in the shared L1. Like vector's cluster
  cache (a cluster above its L1 cluster-cache budget is served without caching)
  and the L2 rule that a segment above 1/4 of the budget is not cached, it keeps
  one huge shard from evicting resident entries or inflating the nominal L1
  budget; mapping/address-space use stays separately bounded by the
  4096-mapping cap. A text shard that is too large in heap form can fit after an
  L2 fill, when it reopens mmap-backed and reports much smaller private heap.
  The 2Q admission table is external to the entry (§5.2), so an L2-eligible
  oversized shard can still fill on its second logical search access.
- Statistics cache: inclusive/live `CorpusStats` and `live_df` use bounded Moka
  caches (64/256 entries) with per-key single-flight inside each shard snapshot;
  `live_base` is a separate `Moka(1)` single-flight. Errors stay `Arc<TextError>`
  instead of being stringified; queries with more than 32 terms, any single term
  longer than 1 KiB, or more than 8 KiB total query-term bytes bypass the
  statistics caches; `live_stats_for_terms_excluding` is not cached.
  Statistics, search and `contains_any_ids` run on a bounded blocking pool;
  poisoned process-local mutexes recover.
- Capacity: uses the unified adaptive index cache budget (~40% of machine/cgroup
  memory clamped to 1–32 GiB; the shared cluster/loaded-shard pool is ~90% of
  it), which can also be overridden by the existing expert variable
  `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` (shared with vector, not text-specific).
  `LAKESOUL_CACHE=0` disables both L1 and L2; unset enables the default budget.
  L1 has no per-kind fixed quota; text and vector fairly compete by frequency in
  the same Moka pool.
- Leases: the SQL executor, ES gateway and Python/Daft text path no longer
  pre-fetch text leases in `reader_config` or probe `is_loaded_scoped`; they pass
  an `IndexLeaseProvider` to the IO layer
  (`LakeSoulIOConfig::with_index_lease_provider`) and explicitly to
  global/hybrid statistics, membership checks, gateway search/statistics and
  Python's `shard_live_stats_leased`. The cache loader calls the provider only on
  an L1 miss, leases the exact resolved commit (`acquire_lease_at`) and holds the
  lease for the load. L1 hits never acquire a lease; an L1 miss acquires one even
  when the split payloads then hit L2, so mutation-sidecar or L3 fallback reads
  keep read protection. For a mutation-backed shard, on a view L1 miss, the
  mutation chain is loaded first under this lease and the planner reserves its
  actual `estimated_heap_bytes()`.
  Python/Daft resolve text commits with `resolve_text_index_shards` (no lease) and
  lazy-lease a miss through `CatalogTextLeaseProvider`; `_sync_reader`/`_one_reader`
  pass the provider via `with_index_lease_provider`, and `_text_global_stats` no
  longer pre-fetches text leases. Vector commits keep their pinned checked read
  leases. A pure-text scan still uses a per-call runtime; the text lease drops
  inside the cache loader (release is fire-and-forget on the current runtime, with
  the lease TTL as fallback). The maintenance builder's base open passes no
  provider and takes no lease.
- Observe L1 with the global `lakesoul_index_cache_{hits,misses,evictions}_total`
  counters plus the per-kind
  `lakesoul_index_cache_{hits,misses,evictions}_by_kind_total{kind="text|vector|unknown"}`
  counters (kind parsed from the first key segment; unrecognized/legacy keys count
  as `unknown`). L1 has no namespace dimension and no per-kind quota.
  `LAKESOUL_VECTOR_SEARCH_PROFILE` can still print shared index-cache L1 hit/miss
  logs and text-split L2 hit/miss logs (with cached bytes and the shared budget);
  text L2/fill counters are described in §5.2.

### 5.2 Local split-file cache (shared `IndexDiskCache`)

- Root: `<LAKESOUL_CACHE_PATH>/index-cache`; text uses the `text` namespace and
  shares the same `IndexDiskCache` global instance, `LAKESOUL_INDEX_SSD_BYTES`
  (default 1 GiB, 0 disables) byte budget and global LRU with vector `segments`
  and the PK locator `pk`. `_text_index` objects bypass the data-page
  `ReadThroughCache` (like vector segments) so splits are not duplicated in the
  page cache.
- Unit and key: one `.split` object = one cache file. The key is
  `disk_identity + '\0' + full object path` (`prefix/filename`, including the
  split UUID); `disk_identity()` is `v1|<backend identity>` for registered
  backends, `LakeSoulS3Store` or a canonical `LocalFileSystem` root, and
  `v1|mem:<process token>` for opaque stores. The cache key no longer hashes a
  raw Display/Debug string of the store.
  `IndexDiskCache::path_for("text", key, "split")` hashes the full key with
  64-bit FNV-1a to `text/<hash>.split`; the header binds the full key,
  so a path collision is treated as a miss. There is no separate
  `LAKESOUL_TEXT_SPLIT_CACHE_DIR` directory anymore; setting the old variable is
  warned about once and ignored.
- Container and open: the cache file is a keyed container —
  `LSXC magic (4) + version (4) + key_len (4) + payload_len (8) + key + LSTX
  payload` (20-byte fixed header). An L2 hit validates magic, version, key,
  payload length and file length before opening the read-only
  `lakesoul_text::SplitBundle` (`OwnedBytes` zero-copy slices) — **no directory
  unpacking**. Payloads at most 1 MiB are read into the heap and their per-file
  CRC32s are verified on every hit; larger payloads are memmapped under a
  process-wide cap of
  4096 live mappings (if the cap is exhausted or `mmap` fails, the payload is
  read into the heap and CRC-verified). For a mapped payload, the production L2
  path verifies all file CRCs once per process on the first open of an unchanged
  cache file and remembers a `(path, len, mtime)` fingerprint (bounded to 4096
  entries); later loads of the unchanged file in the same process skip the full
  scan and mark the bundle verified, while a rewritten file (new fingerprint) is
  verified again. A verification failure goes through the open-time corrupt path
  (`invalidate` + L3 fallback), so a bad file is not left in L1. The low-level
  `SplitBundle`/`BundleDirectory` API still verifies each mapped file lazily on
  first access. A `CacheKeyMismatch` leaves the other key's file in place and
  falls back to L3, while a corrupt header/size/structure, open-time CRC failure
  or Tantivy open failure invalidates the file.
  A split above the current per-split half-budget limit
  (`LAKESOUL_INDEX_SSD_BYTES / 2`) skips the L2 lookup at the split level: the
  loader does not open or validate a cache file, does not count an L2 miss and
  does not invalidate an older over-limit file. That file is left in place
  (subject only to normal LRU/startup cleanup) and is not served; if the budget
  later grows and the file is still valid for its key, a later lookup can reuse
  it. After validation an eligible file is lazily adopted into the shared LRU.
- Fill (L1-level 2Q): only logical search accesses count — `search_resolved_shard*`,
  `search_request` and gateway search; metadata/statistics probes
  (`shard_has_mutation`, `shard_live_stats`, `shard_contains_any_ids`,
  `open_cached_shard`) do not. The admission counter is a bounded process-local
  table keyed by `(namespace token, prefix, commit_id, split_id)` (4096 entries);
  clearing it only forgets 2Q history. The first access to an L2-placed split
  reads L3, opens an in-memory bundle and keeps it as a pending fill without
  writing disk; only a second logical search access to that split triggers the asynchronous fill
  (strict 2Q: an entry larger than the L1 budget is no exception). A split is
  eligible only when the cache is enabled and its cache file length
  (`20 + key.len() + split.file_size`) is at most half the shared L2 budget
  (`LAKESOUL_INDEX_SSD_BYTES / 2`); over-limit splits are never queued and
  the planner only admits L2 splits under the same 1/2 rule. This mirrors the
  vector rule (one quarter per segment): the half-budget rule is applied per
  split, keeping one large hot split cacheable while leaving room for other
  splits or vector entries; split rotation is controlled separately by
  `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` (not a cache-capacity setting). The fill writes a
  temp file + fsync + atomic rename and the query does not wait. In-process
  fills are deduplicated per split path and capped at 2 concurrent fills, and
  run on the process-wide runtime so a caller such as the Python native scan
  dropping its per-query runtime cannot cancel them. Cross-process fills are
  coordinated by a
  sibling `<hash>.lock.tmp` file created with `create_new` (O_CREAT|O_EXCL) and
  removed by an RAII guard; a lock whose mtime is at least 10 minutes old is
  treated as stale and taken over once. Under the lock, an existing valid cache
  file for this exact key is fully `verify_checksums`-checked and reused without
  rewriting; a valid file for another key (path collision) is preserved and
  reported as busy; a corrupt file at our key is atomically replaced. Outcome
  semantics: `written` (new file written and admitted to the L2 LRU),
  `existing` (a valid file for this key already existed, was fully verified and
  is reused without rewriting and admitted to the L2 LRU), `retry` (transient
  I/O/write/semaphore failure; pending kept), `busy` (another process holds the
  lock or the path belongs to another key; pending kept, logged at debug),
  `dedup` (the same split is already being filled in this process; pending
  kept), `fatal` (fill-task join failure; pending dropped) and `rejected`
  (`IndexDiskCache` did not admit the written file, e.g. the shared budget
  shrank or the cache was disabled between admission and insert; pending
  dropped). Fill attempts are observed via
  `lakesoul_text_cache_fill_total{outcome="written|existing|retry|busy|fatal|rejected|dedup"}`
  and only a successful `written` fill that is admitted to the L2 LRU increments
  `lakesoul_text_cache_fill_bytes_total`; L2 lookups are observed via
  `lakesoul_text_split_cache_hits_total` and `_misses_total`. The process gauge
  `lakesoul_text_split_live_mappings` reports the split-bundle mmap count
  sampled at the last cached shard open; the 4096-mapping cap is unchanged.
  Once a split is
  filled, only that split's heap-backed L1 entry is invalidated; the next query
  reopens it from L2. Large mmap-backed payloads then take much less
  L1, while ≤1 MiB heap-read or mmap-fallback payloads remain charged. A split
  whose cache file exceeds half the shared L2 budget is never queued and stays
  opened from memory.
- Uncacheable shards take the direct loader: the P/S/U planner returns bypass
  when it can cover no split or less than one eighth of the shard's bytes
  (for example when every split exceeds the L2 half-budget and L1 cannot pin
  any). The loader then skips the L1 get/insert and 2Q admission path and calls
  the same direct loader as cache-off (`load_uncached`); each ineligible split
  also skips its L2 lookup at the split level (no file open/validation and no L2
  miss count), and lease acquisition is unchanged. Cache-on therefore does not
  add overhead for a bypass verdict. Partial coverage is different: splits
  pinned in L1 or placed in L2 save their L3 reads while only U splits are read
  from L3 on every query. A shard whose heap form exceeds L1 can still benefit
  when L2 holds some or all splits and fills reopen them mmap-backed with much
  smaller heap. In the pre-Phase-1 single-split layout, a ~688 MB MS MARCO
  split at L1=500MiB/L2=2GiB reopened at ~133 KiB heap; in Phase 1 the same
  corpus is split into 12 parts, so L2=2GiB covers all of them and
  L1=500MiB/L2=0 pins eight while leaving four U (a partial speed-up instead of
  cache-off speed; see [Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions)).
- Validation and recovery: the first download checks `file_size`, header, footer
  and every file CRC; an L2-hit read checks the keyed container plus
  header/footer/bounds and the small/large/mapped CRC rules above, and fill
  reuse of an existing file verifies all checksums first; a corrupt
  header/size/structure, open-time CRC failure or Tantivy-open failure is
  invalidated and falls back to L3 (other I/O failures fall back without
  deleting). After a restart, entries are lazily adopted on first access.
  `IndexDiskCache::global()` no longer scans the whole directory synchronously;
  it starts a one-shot background cleanup thread that removes only `.tmp`
  (including leftover `.lock.tmp` fill locks) and zero-length files older than
  one hour and, if the total exceeds the budget, evicts untracked files by mtime
  while skipping tracked entries. It then adopts every remaining visible file into the
  LRU in mtime order (when `used + size > capacity` the oldest tracked entries
  are evicted and unlinked outside the lock), so `used_bytes()` reflects the
  tracked disk footprint and later fills evict old files instead of letting the
  directory grow toward 2× capacity. Directory creation and LRU/invalidate
  unlinks happen outside the cache state lock with a re-check before unlink, so
  a file re-inserted concurrently is not deleted.
- Capacity and reclaim: shared byte LRU; a single split whose cache file exceeds
  half the shared budget is not cached; eviction only unlinks the file, while
  open fds/mmaps/Arcs remain valid on Unix; capacity accounting is per process
  after restart and is not shared across processes; startup cleanup/adoption is
  per process, so
  processes do not coordinate their budgets and a cleanup concurrent with
  queries has an extreme window where an evicted file is re-downloaded later.
  Old split files are reclaimed by the LRU without depending on object-store GC.
  Mappings are bounded to 4096 live entries per process and eviction only unlinks
  files, so L2 mappings and eviction do not exhaust the process address space.
  Old-commit/L2-mapping retention is bounded by the L1 LRU and this mapping cap
  (observable via `lakesoul_text_split_live_mappings`) and has no TTL cleanup.
  L1 has the corresponding single-entry hard limit: an entry above the L1 budget
  is served without being inserted, keeping a huge shard from evicting resident
  entries or inflating the nominal budget (see §5.1).
- Lower read/write amplification: no unpacked directories; one-shot shards do not
  write L2 (2Q); hot shards are written once; the build path does not copy cache
  files by default.

### 5.3 Caches, leases, and GC

- Before deleting old generations, catalog GC checks read leases and the
  `gc_grace_seconds` window so objects being read by active queries are not
  removed. For text, the SQL executor, ES gateway and Python/Daft lease providers
  pin the exact resolved commit inside the cache loader on an L1 miss; an L1 hit
  does not touch object storage and acquires no lease. Python/Daft no longer
  pre-fetch text leases; vector commits keep their pinned checked leases. The
  maintenance builder's base open takes none. If the exact resolved commit no
  longer exists (for example it was already collected), `acquire_lease_at`
  returns no lease and the cache loader fails closed instead of reading object
  storage unleased (the SQL prefix+tail hybrid may degrade to an exact scan).
- L2 cache files are local copies of object-store objects and do not participate
  in object-store GC decisions; deleting old generations from object storage
  affects neither persisted L2 copies nor queries with open mmaps; the shared
  LRU reclaims L2 files.
- After compaction (rebuild) creates a new generation, old splits remain until
  readers release their leases and the grace period expires.
- Besides the post-build shard GC amortized by `LAKESOUL_INDEX_GC_EVERY`,
  unified maintenance runs a table-level text GC sweep every 300 seconds in
  long-running mode and on every `--once` round; tables with
  `index_maintenance=off` or `gc_enabled=false` are skipped. Candidate tables
  come from metadata and shards are enumerated from the index catalog, so a
  table with no active data files is still swept; a single-shard failure is
  logged and the sweep continues; active data files are never touched.
- A dropped table has no catalog rows left, so leftover objects may remain and
  need object-store lifecycle rules or manual cleanup.

### 5.4 Hybrid retrieval reservation

- The text SQL executor batches per-bucket index-commit resolution into one
  `resolve_cached_many` call; text and vector use the same `StoreCacheNamespace`
  abstraction, L1/L2 cache boundaries and lazy lease-provider boundary, so hybrid
  queries can reuse the two kinds' independent prepared caches.
- `lakesoul-io/src/index/snapshot.rs` defines a `RetrievalSnapshot` /
  `RetrievalSnapshotKey` boundary with `get`/`put`/`invalidate_table`/
  `invalidate_prefix`/`clear`, keyed by table identity, snapshot token and store
  identity. It clamps the snapshot TTL to 60 s, bounds snapshots to 2 per table
  and 8 globally, provides `ensure_valid` (expiry plus lease validity), and
  drops evicted/invalidated snapshots and their leases outside the cache lock.
  **It is not wired into the hybrid query plan and has no production caller**;
  existing vector/text queries still resolve and lease their indexes
  independently. The full hybrid plan, shared table snapshot resolution and
  candidate-union re-read remain future work.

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
  malformed-build-group, mutation-chain and CDC-proof failures still trigger
  repair rebuilds.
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
  statistics by default; the ES gateway uses live statistics for candidate
  retrieval and rescoring. Within a shard, multi-split segments are composed
  into one shard-wide searcher at read time, so every query syntax uses
  shard-wide BM25 statistics and top-k; the old per-split ranking/score drift is
  gone. On mutation-backed or exclusion-filtered shards, plain queries use
  live/exclusion-aware statistics, and explicit term/phrase/boolean/boost nodes
  also use caller-supplied or internally computed shard-wide live/exclusion-aware
  statistics, which removes pre-/post-compaction score drift for those nodes.
  `PhrasePrefixQuery` remains an exception in Tantivy 0.26: it ignores the
  external `Bm25StatisticsProvider` and scores from the searcher, so short
  phrase-prefix BM25 still uses the shard-wide inclusive searcher corpus (hits
  are still mutation/exclusion filtered); rare short-prefix residuals also come
  from per-segment `max_expansions`/ties. Explicit syntax intentionally keeps
  shard-local statistics across multiple hash buckets (no cross-bucket global
  stats for explicit), so it can still differ from a single global index by
  design.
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
  ranking uses current corpus statistics. Within one hash-bucket shard, all
  splits are composed into one shard-wide searcher at read time, so explicit
  Tantivy syntax uses shard-wide statistics; provider-aware explicit nodes
  (term, phrase, boolean, boost) use live/exclusion-aware statistics on
  mutation-backed or exclusion-filtered shards, while `PhrasePrefixQuery`
  remains on the shard-wide inclusive searcher corpus (hits are still filtered).
  The old per-split ranking/score drift is gone. Across multiple hash buckets,
  explicit syntax intentionally keeps shard-local statistics, so it can still
  differ from a single global index by design.
- **Format independence**: `.split` is self-contained and uses only the generic
  `object_store` interface; text indexes do not require Parquet or Vortex data or
  a particular object-store implementation such as MinIO.
- **Cold start and cache**: a process restart loses L1 and the first query must
  prepare readers again; if L2 survives, it only needs keyed-container
  validation plus mmap/open rather than download/unpack. An L1 miss takes a read
  lease (even when L2 then hits); an L3 miss pays one download and a deferred 2Q
  async fill on the second search access to that L2-placed split (strict 2Q: an entry
  above the L1 budget is not filled on its first access). An entry above the L1
  budget is also never inserted into L1; it serves the current query and reloads
  on every access unless a later L2 fill makes the reopened mmap-backed entry
  small enough to fit. If the P/S/U planner covers no split or less than one
  eighth of the shard's bytes, the loader takes the uncached path and runs at cache-off speed with unchanged
  lease semantics. `LAKESOUL_CACHE=0`
  disables both L1 and L2. L1 (TinyLFU/LRU) and the L2 shared byte LRU compete
  fairly with no per-kind fixed quota; text cold traffic does not displace vector hot entries by
  fixed priority, but if both hot sets exceed the shared budget, increase the
  budget or split processes. Current commit admission also keeps an older-commit
  query from evicting a newer cached entry.
- **Cache boundaries**: filter-only pending buckets still exact-scan the whole
  bucket; explicit-syntax cross-shard global statistics are not implemented;
  L1/L2 have no per-kind quotas and share their pools; old-commit/L2-mapping
  retention is bounded by the L1 LRU and the 4096-mapping cap (observable via
  `lakesoul_text_split_live_mappings`) and has no TTL cleanup; L2 capacity accounting is
  per process, so multiple processes sharing a cache directory do not share
  accounting. Cross-process fill coordination uses a sibling `.lock.tmp` file
  (O_EXCL, 10-minute stale takeover) so only one process writes an L2 file and an
  existing valid file is reused; cold misses can still download the same split
  once per process, stale-lock takeover is racy (a brief double write is possible,
  with unique temp names and atomic rename), and per-process LRU accounting is
  still not shared. Startup
  cleanup adopts this process's visible files into the LRU, so a restart does not
  leave the directory growing toward 2× the budget, but processes do not
  coordinate eviction and a cleanup running concurrently with queries has an
  extreme re-download window. Large mapped L2 files are CRC-verified once per
  process on the first open of an unchanged file (fingerprint: path+length+mtime);
  later loads skip the rescan, and a file tampered with after verification while
  keeping the same length and mtime is not re-detected. The low-level
  `SplitBundle` API verifies mapped files lazily per file on first access.
  Statistics caches are reserved at a fixed 128 KiB per shard; L1 metrics have a
  per-kind dimension (text/vector/unknown) but no namespace dimension.
  Python/Daft use the lazy text lease provider (vector commits keep pinned checked
  leases) and the maintenance builder's base open takes no lease; the
  `RetrievalSnapshot` boundary is not wired. L1 enforces a hard single-entry
  limit: when one split's in-memory entry exceeds the L1 budget (for example an
  8.8M single split of ~657–721 MiB with L1=500MiB), the entry serves the current
  query but is never inserted, so it reloads on every access and logs a warning
  instead of evicting resident entries or inflating the nominal budget. A
  successful 2Q fill lets the next query reopen a small mmap-backed entry (for
  example ~133 KiB heap for a ~688 MB split at L1=500MiB/L2=2GiB) that can enter
  L1; if neither L1 nor the L2 half-budget can retain a split, the loader takes
  the uncached path and runs at cache-off speed with unchanged lease semantics.
  Size L1 for the hot shard or split shards. Re-measure on your own data size,
  concurrency and query shapes before production rollout.
- **PK locator and ES candidate verification**: `LAKESOUL_INDEX_SSD_BYTES > 0`
  also enables the PK locator in the same shared L2 pool. The ES gateway's
  candidate row fetch is still a DataFusion `pk IN (...)` filter; when the cache
  is enabled that predicate can use the PK locator's random row-id take, which on
  medium/large tables touches many row chunks and can be slower than a sequential
  scan. The locator's predicate path (`pk_locator.rs::try_build_key_inputs`)
  therefore keeps point lookups on the indexed path when `key_count < 16`, and
  for `key_count >= 16` uses the indexed take only when
  `query_rows >= key_count * 100_000`; otherwise it falls back to the regular
  scan. The secondary-index candidate path keeps a lower `4,096 rows/key`
  threshold, and lazy work units restore the query-wide row estimate via
  `unit_count`. This is a generic rows/keys rule, not ES-specific logic, and it
  is independent of the data-file format (Vortex and Parquet follow the same
  rule; the cache itself does not depend on either). The fallback prevents the
  cache-on path from being slower than a sequential scan on medium/large tables.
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

These T8 numbers were measured before the shared L1/L2 text cache work; §5
describes the cache layer that postdates them. The 2026-12-29 five-dataset T10
cache phase (and the 2026-12-30 SciFact-only recheck, T10-3) are historical
cache-build results, kept in [Benchmarks](benchmarks.md) for traceability. On
2026-12-30 the pre-Phase-1 code was re-run on all five datasets with an L1/L2
cache-size sweep (T10-6): with the default L1=500MiB / L2=2GiB, native/SQL/PG
speedups are SciFact 1.66–1.89×, TREC-COVID 2.32–5.04×, T2Retrieval
12.54–17.69×, MS MARCO 23.43–43.10× and mMARCO-zh 36.43–65.50×; every cacheable
configuration improves every entry, and when neither L1 nor the L2 half-budget
can hold a split, cache-on matches off speed (0.95–1.04×). ES improves on every
cacheable configuration after the PK-locator predicate sparsity fallback, but
still pays candidate fetch/verification. T10-6 is the pre-Phase-1 single-split
baseline. Pre-composition Phase 1 measurements (64MiB target) are historical
(for example MS MARCO native 53–54 QPS at L2=2GiB and 54.3 at L2=1GiB). After
read-time shard composition (2026-12-31) with reduced split targets,
warm-cache QPS is ~942 on TREC-COVID
(171k docs, 9 splits; single-split baseline 481; plain nDCG@10 0.5710), ~551 on
T2Retrieval (118k, 21 splits) and ~667 on MS MARCO 1M (9 splits); SciFact
(39 splits) exact top-k recall is 0.9982 and its plain qrels match the
single-index baseline (Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10 0.6611).
Current results are summarized in
[Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions)
and the read-time composition note in [Benchmarks](benchmarks.md). See
[Benchmarks T10-6](benchmarks.md#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement)
for the full method, tables and limits. See T8 for the complete tables, sampling
and known limitations; T9 (dataset-scale CDC retest) is documented on the
zh-Hans benchmark page and in [Index management](index-management.md).
