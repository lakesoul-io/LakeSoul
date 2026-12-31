---
sidebar_position: 5
sidebar_label: Configuration
---

# Full-text search configuration

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page lists **build parameters** (`text_index_columns` table property),
**maintenance mode**, **query options**, and **runtime environment variables**.
For API semantics see [API reference](api.md), internals see
[Architecture and cache](architecture.md), and the short path see
[Quickstart](quickstart.md).

## 1. Text index build parameters

Declared in `create_table(text_index=[...])` or in the `text_index_columns`
property. Each entry is a JSON object:

| Field | Default | Meaning |
|---|---|---|
| `column` | required | Text column; must be `Utf8`, `LargeUtf8`, or `Utf8View` |
| `tokenizer` | `jieba` | `jieba`, `default`, `en_stem`, `whitespace`, or `raw` |
| `with_positions` | `true` | Index term positions for phrase queries; disabling shrinks the index but removes phrase support |
| `stored` | `false` | Store original text in the index; not needed for search unless reading text directly from the index |
| `rebuild_mode` | `auto` | `auto`: compact a shard from active files when delta/base or stale-key/live ratios reach `max_delta_ratio`; `none`: disable automatic compaction only (repair rebuilds still run) |
| `max_delta_ratio` | `1.0` | Text compaction threshold: rebuild when `delta_docs / base_docs > max_delta_ratio` or stale mutation keys / live docs `>= max_delta_ratio`; must be > 0 |
| `shard_max_delta_ratio` | `0.1` | Shared index field; **the text auto-build path currently uses only `max_delta_ratio`** |
| `gc_enabled` | `true` | Collect superseded generations after maintenance commits; table-wide sweeps run in the unified maintenance process |
| `gc_grace_seconds` | `3600` | Grace period for superseded objects; also protected by read leases |
| `gc_keep_generations` | `1` | Generations to retain (including the current one) |

> In `rebuild_mode=auto`, the maintenance worker checks drift **before** the
> incremental build, using the committed catalog: `base` is the document count
> of the first split in the current generation and `delta = total split
> documents - base`. It rebuilds from all active files when `delta / base >
> max_delta_ratio`, or when stale mutation keys / live docs reach
> `max_delta_ratio`. Pure appends accumulate delta too, so a later catch-up
> triggers compaction once the threshold is exceeded. `rebuild_mode=none` suits
> append-only tables where compaction is run manually; it disables automatic
> compaction only, not analyzer, malformed-build-group, mutation-chain or
> CDC-proof repair rebuilds.

> **CDC text indexes** are enabled only by the canonical
> `lakesoul_cdc_change_column` table property; the legacy `cdc_change_column`
> read alias is not honoured for text. When the base proof is valid, automatic
> maintenance appends incremental `cdc_delta` splits plus a mutation chain; full
> rebuilds record the complete snapshot (`cdc_visibility_complete`) and the
> change column as the CDC proof. Changing the property (or switching CDC
> on/off) invalidates the old proof: queries fall back to verification and
> maintenance rebuilds the shard. Explicit CDC builds always rebuild from active
> files; run one after changing the change column.

### 1.1 Tokenizers

| Tokenizer | Behavior | Suggested use |
|---|---|---|
| `default` | Tantivy default word-boundary tokenization + lowercasing | English / Latin text without stemming |
| `en_stem` | `default` plus English stemming | English search, often better recall/quality |
| `jieba` | Chinese segmentation, punctuation/whitespace filtering + lowercasing; positions renumbered | Chinese or mixed Chinese/English (default) |
| `whitespace` | Split on whitespace | Pre-tokenized text or identifiers |
| `raw` | Entire value as one token | Exact-value matching/enumerations |

The tokenizer is fixed at table creation. Changing it requires rebuilding the
index (`rebuild=True`). Query-time tokenizer switching is not supported; query
text is analyzed with the index tokenizer.

### 1.2 Example

```python
text_index=[
    {
        "column": "body",
        "tokenizer": "en_stem",
        "with_positions": False,
        "stored": False,
        "rebuild_mode": "auto",
        "max_delta_ratio": 1.0,
    }
]
```

The same declaration can be set as a table property:

```sql
ALTER TABLE documents SET (
    text_index_columns = '[{"column":"body","tokenizer":"en_stem"}]'
);
```

Multiple indexed columns maintain independent split sets; specify the target with
`text_search_column`/`column`, or omit it when only one text column exists.

## 2. Table options

| Option | Default | Meaning |
|---|---|---|
| `primary_keys` | required for a text index | Must be a single `Int64` or `UInt64` column; returned as the hit key and used for row lookup/verification |
| `hash_bucket_num` | Python SDK: `4` when a primary key exists; lower layer: `1` | Number of hash buckets; controls shard count and query fan-out |
| `text_index_columns` | empty | JSON declaration of text indexes; `text_index=` is the Python SDK shorthand |
| `index_maintenance` | `deferred` | `deferred`: background maintenance (default); `off`: no automatic maintenance |

About `hash_bucket_num`:

- More buckets parallelize build and query work, but each bucket takes its own
  candidates and results are merged; query latency grows with shard count. BM25
  statistics and index overhead are stored per bucket; ordinary queries merge
  query-wide live statistics on mutation-backed shards. Within one bucket, a
  multi-split shard is composed into one shard-wide searcher at read time, so
  explicit term/phrase/boolean/boost nodes use shard-wide live/exclusion-aware
  statistics on mutation-backed or exclusion-filtered shards (short phrase-prefix
  BM25 remains on the shard-wide inclusive searcher corpus); across buckets
  explicit syntax intentionally remains shard-local.
- Start with 1–4 buckets unless write parallelism requires more; set it
  explicitly for predictable layouts (see T5 in [Benchmarks](benchmarks.md)).
- Changing bucket count affects shard placement of existing data; rebuild the
  index and evaluate migration costs before changing it in production.

`index_maintenance` modes:

- **`deferred` (default)**: writes commit data only; the unified background
  maintenance process (`lakesoul index_maintenance`) catches up pending text
  and vector shards. The ES gateway supervises the same command as a child by
  default (`index_maintenance_executor = "local"`), or an external runner owns
  it. Every write path is deferred — DataFusion/PG SQL, Python
  `write_arrow`/`write_daft`/`write_ray`, Daft, and the ES gateway. A running
  maintenance process is required for automatic catch-up; while a shard is
  pending, queries fall back to exact scan or the pending-tail hybrid path.
- **`off`**: no automatic maintenance; use `build_text_index()` / explicit build
  APIs.
- Explicit build operations (`build_text_index()`, `REBUILD TABLE`,
  `lakesoul_rebuild_index`) are synchronous maintenance entry points; they are
  not part of the upsert/compaction write path.

## 3. Build API parameters

```python
table.build_text_index(
    column="body",              # defaults to table properties; required for multiple columns
    tokenizer="en_stem",        # optional override
    with_positions=True,
    stored=False,
    partition_desc="range=2024-01-01",  # one partition only
    rebuild=False,              # True: rebuild from all active files
)
```

- `table.build_text_index()` uses the table's index configuration and its
  object-store configuration.
- Module-level `build_table_text_index` / `build_partition_text_index` accept an
  explicit `store_config`; when omitted they default to local storage, so pass
  object-store credentials for S3/object-store tables.
- `rebuild=True` creates a new generation from active files; `rebuild=False` only
  appends a delta split for newly covered files.
- `partition_desc` and `partitions=` (mapping form, e.g. `{"range":
  "2024-01-01"}`) are mutually exclusive.

## 4. Query options

### 4.1 Scan API (`reader_options`)

| Key | Default | Meaning |
|---|---|---|
| `text_search_query` | required | Query string |
| `text_search_column` | inferred | Filled when exactly one text column is declared; required with multiple columns |
| `text_search_order_by` | `false` | When `true`, global BM25 descending sort with primary-key ascending tie-break; requires `text_search_limit` |
| `text_search_limit` | - | Global row limit, same as SQL `LIMIT k`; ordering mode uses the `max(10 × k, 100)` per-bucket candidate budget |
| `text_search_top_k` | `10` | Low-level candidate mode: candidates **per shard/bucket**, not a global row cap; overridden in ordering mode |
| `text_search_scores` | `false` | Expose `__lakesoul_text_score` (BM25); requesting scores enables verification, while the PK/score index-only fast path can return index scores directly; ordering mode requests scores internally |
| `text_search_verify` | `true` | Verify candidates against current rows; always enabled when scores or ordering are requested |

SQL-equivalent ordered scan:

```python
rows = (
    table.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_order_by": "true",
            "text_search_limit": "100",
        }
    )
    .to_arrow_table()
)
```

Low-level candidate scan (unsorted, for custom merging):

```python
rows = (
    table.scan()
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

### 4.2 Daft

`lakesoul.daft.text_search` returns global `top_k` rows; per bucket it uses
`max(top_k × 3, 16)` candidates and sorts globally in Daft. `with_score=True`
retains `__lakesoul_text_score`; `extra_columns` adds projected columns. See
[API reference](api.md).

### 4.3 SQL

- Query syntax and limits: [Text SQL reference](sql-reference.md).
- The index top-k path requires a finite `LIMIT`. SQL fast paths (unpartitioned,
  single primary key, plain queries, `ORDER BY text_score DESC`) can skip full
  row reads for clean covers, mutation-backed chains (CDC `base + cdc_delta` or
  non-CDC overlapping upserts), narrow PK/score projections, mappable wide
  projections, and pending-tail prefixes; other shapes fall back to verification.
  Residual predicates are evaluated before `LIMIT`; see
  [SQL reference](sql-reference.md) for the full fast-path and boundary list.
  CDC tables are maintained incrementally, while explicit CDC builds always
  rebuild from active files; an all-delete rebuild publishes a covered empty
  split. Ordinary queries use query-wide live BM25 statistics across shards;
  explicit term/phrase/boolean/boost nodes use shard-wide live/exclusion-aware
  statistics inside a shard on mutation-backed or exclusion-filtered shards
  (short phrase-prefix BM25 remains on the inclusive searcher corpus), while
  explicit syntax across hash buckets keeps per-shard statistics; Python ordered scans can
  still take the per-partition PK/score fast path. The SQL candidate budget per
  bucket is `max(10 × LIMIT, 100)`.
- `ORDER BY text_score(...) DESC` defines relevance ordering; `text_score` is
  projectable and alias ordering is supported.

## 5. Runtime environment variables

| Variable | Default | Purpose |
|---|---|---|
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | Unified disk cache root. Text split cache lives under `<root>/index-cache/text/` and shares `index-cache` with vector `segments` and the PK locator `pk`; must be writable with sufficient capacity, and an absolute path is recommended in production |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB` | Shared index/derived disk cache budget (vector segments + PK locator + text splits share one byte LRU); `0` disables L2 |
| `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` | `64MiB` | Target bundle size of one immutable split for ordered non-CDC text builds; accepts bytes or `KiB`/`MiB`/`GiB`; `0` disables rotation. CDC builds and unordered fallback builds always stay single-split |
| `LAKESOUL_TEXT_PROFILE` | unset | When this environment variable is set, prints `docs/commit/merge/upload` stage timings to stderr at build completion |
| `LAKESOUL_CACHE` | unset | `0`/`false`/`off` disables both the in-process L1 index cache and all disk cache tiers (text queries reload splits every time); unset enables L1, while L2 is controlled by `LAKESOUL_INDEX_SSD_BYTES`. L1 capacity comes from the unified adaptive budget (~40% of machine/cgroup memory clamped to 1–32 GiB; the cluster/loaded-shard pool is ~90% of it), overridable by the existing expert variable `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` (shared with vector) |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | With a non-zero GC grace period, run post-commit shard GC on every Nth text index shard commit; with zero grace, run on every commit. The unified maintenance worker also sweeps GC periodically |

Notes:

- **Phase 1 multi-split caching (2026-12-30).** Ordered non-CDC builds now
  rotate into immutable splits at `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` (default
  64MiB), so a rebuilt shard usually contains several splits. The L1 text entry
  is a small shard view plus one keyed entry per split, and L1/L2 placement is
  chosen deterministically by the P/S/U planner: L2 takes the largest eligible
  splits, L1 pins remaining splits while they fit, and leftover splits are
  uncached (U) and read from L3 on every query. The per-split half-budget, 2Q
  fill, keyed-container and hard-limit rules below apply per split; a fill
  invalidates only that split's L1 entry, and a shard bypasses the cache only
  when the planner finds no viable coverage. CDC builds (full rebuild and
  delta) and unordered fallback builds remain single-split. **Read-time shard
  composition (2026-12-31):** a multi-split shard always composes one
  shard-wide `Index`/`Searcher` at read time (no environment switch or new
  user parameter; the single-split path is unchanged). Multi-split split
  entries hold only immutable `SplitBundle`s; a Full placement may cache one
  composed reader only when the planner's conservative L1 admission check fits
  (view base + loaded mutation chain's estimated heap + composed-reader
  estimate + split-entry fixed estimates + double-charged payload); otherwise
  it keeps cached split entries and builds a transient reader per query. For a
  mutation-backed shard, on a view L1 miss the mutation chain is loaded first
  with the same lazy read lease and the planner reserves its actual
  `estimated_heap_bytes()`; a warm view L1 hit skips both the planner and the
  mutation-sidecar read (with warm split entries, no lease is acquired).
  Concurrent cold builds share a retained reader per view snapshot, and a
  cached reader is rebuilt/released when L2 fill or L1 reopen changes bundle
  allocations. Cold/Partial placements, and placements whose reader was not
  admitted, use a transient reader.
  See
  [Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions)
  for measured results and boundaries.
- Text indexes no longer have a dedicated local split cache directory; the old
  `LAKESOUL_TEXT_SPLIT_CACHE_DIR` and `SplitCache` were removed. Text splits
  share `<LAKESOUL_CACHE_PATH>/index-cache`, the `LAKESOUL_INDEX_SSD_BYTES`
  budget and the global byte LRU with vector segments and the PK locator, with
  **no per-kind fixed quota**. Setting the old
  `LAKESOUL_TEXT_SPLIT_CACHE_DIR` variable is warned about once and ignored.
- L1 shares the process-wide Moka pool with vector (TinyLFU admission + LRU);
  L1 counts process-private heap only — prepared-reader estimates (base + per
  segment) or a Full multi-split view's composed-reader estimate, heap payload
  bytes for an in-memory L3 bundle or an L2 hit whose payload is heap-read
  (≤1 MiB, or a larger file that fell back from `mmap`), the loaded mutation
  chain's estimated heap, and a fixed 128 KiB reservation for the bounded
  statistics caches. A Full multi-split view also charges the composed payload
  bytes it may retain, while its split entries still charge their own payload
  (a conservative double-count). For a mutation-backed shard, on a view L1 miss,
  the mutation chain is loaded first and the planner reserves its actual
  `estimated_heap_bytes()` (the view weight charges the same estimate);
  composed-reader caching is admitted only when the full conservative charge
  fits L1; otherwise split entries stay
  cached but queries use a transient composed reader. mmap file pages
  belong to the OS page cache and are not counted again as `.split` size; an L2
  hit that successfully mmaps its payload adds no payload bytes. Cold text
  traffic does not displace vector hot entries by static priority; if both hot
  sets exceed the shared budget, increase
  the budget or split processes. L1 also enforces a hard single-entry limit: an
  entry whose `memory_bytes()` exceeds the L1 budget is returned to the current
  query but never inserted, so it produces a miss and reloads on every access
  (a warning logs that the shard exceeds the cache budget). The rule applies to
  text and vector entries and keeps one huge shard from evicting resident entries
  or making the nominal budget meaningless; it mirrors vector's cluster-cache
  and segment policies (an over-budget cluster is not inserted, and a segment
  above 1/4 of the L2 budget is not cached).
- One `.split` maps to one `text` namespace cache file: the key combines the
  store's `disk_identity()` (`v1|<backend identity>`, or `v1|mem:<process token>`
  for opaque stores) with the full object path, and the file is a keyed `LSXC`
  container (`magic`, version, key length, payload length, full key, then the
  LSTX payload). The first L3 read opens an in-memory bundle and keeps it in the
  shard snapshot; only a second logical search access to the same shard fills L2
  asynchronously (strict 2Q: an entry larger than the L1 budget is no exception;
  temp file + fsync + atomic rename; the query does not wait, in-process fills
  are deduplicated per split, capped at 2 concurrent writes, and run on the
  process-wide runtime so a per-query runtime cannot cancel them).
  Cross-process fills coordinate through a sibling `<hash>.lock.tmp` lock created
  with `create_new` (O_CREAT|O_EXCL) and removed by an RAII guard; a lock whose
  mtime is at least 10 minutes old is taken over once. Under the lock an existing
  valid file for this key is fully `verify_checksums`-checked and reused without
  rewriting, a valid file for another key is preserved and reported busy, and a
  corrupt file is atomically replaced. Busy/retry/dedup outcomes keep the pending
  bundle for a later search access; fatal and rejected outcomes do not. Fill
  attempts emit
  `lakesoul_text_cache_fill_total{outcome="written|existing|retry|busy|fatal|rejected|dedup"}`
  (only an admitted `written` fill adds
  `lakesoul_text_cache_fill_bytes_total`); L2 lookups emit
  `lakesoul_text_split_cache_hits_total` / `_misses_total`. After a split is
  filled, only that split's heap-backed L1 entry is dropped and the
  next query reopens it from L2 (mmap-backed for larger payloads, heap-read for small
  ones). A split is cacheable only if its cache file length
  (`20 + key.len() + split.file_size`) is at most half the shared L2 budget
  (`LAKESOUL_INDEX_SSD_BYTES / 2`); over-limit splits are never written to L2.
  This mirrors the vector cap (one quarter per
  segment): the half-budget rule is applied per split, keeping a large split
  cacheable while leaving room for other splits or vector entries; split
  rotation is controlled separately by `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` (not
  a cache-capacity setting). To cache a split, size `LAKESOUL_INDEX_SSD_BYTES` to at least twice its cache file length
  (with the default 1 GiB budget, a cache file above 512 MiB is not cached). An
  ineligible split skips the L2 lookup at the split level (no file open or
  validation and no L2 miss count); an existing file above the current
  half-budget limit is left in place but is not served, and can be reused if the
  budget later grows and the file is still valid. After a restart, entries are
  lazily adopted on access;
  the shared `IndexDiskCache` starts a one-shot background cleanup that removes
  only `.tmp`/zero-length files (including leftover `.lock.tmp` locks) older
  than one hour and, over budget, untracked files by mtime (tracked entries
  survive). It then adopts every remaining visible file into the LRU in mtime
  order (evicting the oldest tracked entries and unlinking victims outside the
  lock when over budget), so
  `used_bytes()` reflects the tracked disk footprint and later fills evict old
  files instead of letting the directory grow toward 2× capacity. An L2 hit
  opens the read-only `SplitBundle` without unpacking it into a directory.
- When the planner covers no split (or less than one eighth of the shard's
  bytes), the text loader bypasses the L1 get/insert and 2Q admission path and
  calls the same direct loader as cache-off; ineligible splits also skip their
  L2 lookup at the split level (no file open/validation and no L2 miss count),
  and lease acquisition is unchanged. Cache-on then runs at cache-off speed for
  that shard instead of paying cache bookkeeping. For a ~688 MB MS MARCO
  single split, L1=500MiB with L2=2GiB still caches it after L2 fill as a
  ~133 KiB mmap-backed entry; with L1=500MiB and L2=0 or 256MiB, the split fits
  neither tier and takes the uncached path.
- **Measured cache-size behavior (T10-6, pre-Phase-1).** On the pre-Phase-1 code with the default
  L1=500MiB/L2=2GiB, native/SQL/PG QPS improves by 1.66–1.89× (SciFact),
  2.32–5.04× (TREC-COVID), 12.54–17.69× (T2Retrieval), 23.43–43.10× (MS MARCO)
  and 36.43–65.50× (mMARCO-zh); ES improves on every cacheable configuration
  (1.08–3.33×; default cold-L2 1.10–3.25×) and remains limited by candidate
  fetch/verification. When neither L1 nor the L2 half-budget can hold
  a split (for example `L1=1MiB/L2=1MiB` on the smaller datasets or
  `L1=500MiB/L2=0` on 8.8M), cache-on matches off speed (0.95–1.04×). The 8.8M
  datasets were tested with representative cacheable configurations plus one
  uncacheable configuration; see [Benchmarks T10-6](benchmarks.md#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement).
  Pre-composition Phase 1 multi-split results (64MiB target) are historical:
  [Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions):
  MS MARCO native reaches 53–54 QPS at L2=2GiB, 54.3 at L2=1GiB (previously
  bypassed), and 6.4 at L1=500MiB/L2=0 (previously ~1.3); mMARCO-zh reaches
  ~70 QPS at L2=2GiB. After read-time shard composition (2026-12-31),
  warm-cache QPS is ~942 on TREC-COVID (171k docs, 9 splits; single-split
  baseline 481), ~551 on T2Retrieval (118k, 21 splits) and ~667 on MS MARCO 1M
  (9 splits); SciFact (39 splits) exact top-k recall is 0.9982 and its plain
  qrels match the single-index baseline (0.7909/0.6978/0.6611).
- The L2 budget, cleanup and adoption are per process: multiple processes sharing
  a cache directory do not share `used_bytes`, can adopt/evict the same files,
  and a cleanup concurrent with queries has an extreme re-download window.
  Cross-process fill coordination uses the `.lock.tmp` lock above (one writer per
  split, existing valid file reused); cold misses can still download the same
  split once per process, stale-lock takeover is racy (a brief double write with
  unique temp names and atomic rename is possible), and per-process LRU
  accounting is not shared.
- Setting `LAKESOUL_INDEX_SSD_BYTES > 0` also enables the PK locator in the same
  shared L2 pool. The ES gateway's candidate row fetch remains a DataFusion
  `pk IN (...)` filter; predicate lookups use the locator's indexed row take only
  for point lookups (`key_count < 16`) or when
  `query_rows >= key_count * 100_000`, otherwise falling back to a regular scan
  (secondary-index candidates keep `4,096 rows/key`). The rule is a generic
  rows/keys sparsity rule, not ES-specific, and independent of Vortex/Parquet;
  it prevents cache-on from slowing ES candidate fetches.
- L2 hit validation checks the `LSXC` header, full key, payload length and file
  length. Payloads ≤1 MiB are heap-read and CRC-verified on every hit. Larger
  payloads are mmap-backed (process-wide cap of 4096 mappings, falling back to a
  verified heap read when the cap is reached or `mmap` fails). Mappings are
  bounded per process and eviction only unlinks files, so L2 mappings and
  eviction do not exhaust the process address space; the production L2 path
  verifies all file CRCs once per process on the first open of an unchanged
  mapped file and remembers `(path, len, mtime)` (up to 4096 fingerprints), so
  later loads of the unchanged file skip the full scan and mark the bundle
  verified while a rewritten file is verified again. The low-level
  `SplitBundle`/`BundleDirectory` API can still verify each mapped file lazily on
  its first access. A verification failure at open invalidates the file and
  falls back to L3; fill reuse of an existing valid file verifies all checksums
  first. The first download verifies size, magic, footer and every file CRC. A
  key mismatch is treated as a miss and leaves the other key's file in place; a
  corrupt header/size/structure or Tantivy open failure is invalidated and falls
  back to L3, while other I/O failures fall back without deleting the file.
- `_text_index` objects bypass the data-page `ReadThroughCache` (like vector
  segments), so text splits are not duplicated in the page cache.
- Leases: SQL, the ES gateway and Python/Daft pass an `IndexLeaseProvider` so an
  L1 hit skips the read lease and an L1 miss leases the exact resolved commit
  inside the cache loader (even if L2 then hits). Python/Daft resolve text commits
  without a lease and use `CatalogTextLeaseProvider` on a miss; vector commits
  keep their pinned checked read leases. The maintenance builder's base open
  takes no lease. A pure-text scan still uses a per-call runtime; the text lease
  drops in the cache loader (release fire-and-forget on the current runtime, TTL
  fallback).
- `LAKESOUL_CACHE=0` disables both L1 and L2; to free disk only, manage or clean
  `<LAKESOUL_CACHE_PATH>/index-cache` via the shared budget instead (do not delete
  directories while a process is using cached files; new queries refill on
  demand).
- After a process restart, in-memory shard views, single-split
  `PreparedTextIndex` readers and multi-split composed readers are lost; if the
  shared L2 directory survives, only mmap/open is needed, not download
  (the first L2 miss still downloads and fills asynchronously; strict 2Q means
  the fill starts on the shard's second logical search access, including for
  shards larger than the L1 budget). An entry above the L1 budget is never
  inserted into L1, and a shard that fits neither L1 nor the L2 half-budget uses
  the uncached loader.
- Read-only queries can observe shared index-cache L1 hits/misses and text-split
  L2 hits/misses through `LAKESOUL_VECTOR_SEARCH_PROFILE` (with cached bytes and
  the shared budget); build-stage diagnostics use `LAKESOUL_TEXT_PROFILE`. L1
  metrics are the global `lakesoul_index_cache_{hits,misses,evictions}_total`
  counters plus the per-kind
  `lakesoul_index_cache_{hits,misses,evictions}_by_kind_total{kind="text|vector|unknown"}`
  counters (first key segment; unrecognized/legacy keys count as `unknown`); L1
  still has no namespace dimension and no per-kind quota. Text L2/fill metrics
  are described above. `lakesoul_text_split_live_mappings` is a process gauge
  for the split-bundle mmap count sampled at the last cached shard open (4096
  cap unchanged); old-commit and L2-mapping retention is bounded by the L1 LRU
  and that cap, with no TTL cleanup.

## 6. Tuning guidance

| Goal | Guidance |
|---|---|
| Chinese search | Use `jieba`; do not use `en_stem` for Chinese |
| English search | Start with `default`; evaluate `en_stem` for recall (slower build, slightly larger index) |
| Smaller index/faster build | Set `with_positions=false` when phrase queries are not needed; keep `stored=false` unless needed |
| Control query fan-out | Reduce `hash_bucket_num`; one bucket has the cheapest global merge |
| Cache hit rate/QPS | Confirm L1 is not disabled by `LAKESOUL_CACHE=0` and `<LAKESOUL_CACHE_PATH>/index-cache` is writable; size `LAKESOUL_INDEX_SSD_BYTES` for the combined vector + text + PK hot set rather than configuring a separate text cache, including the conservative L1 charge for a Full multi-split view's composed reader/payload (if it does not fit, the placement stays Full but queries use transient composed readers); a shard larger than L1 needs an L2 half-budget that can hold a split (so fill reopens a small mmap-backed entry), multi-split coverage under the P/S/U planner, or sharding, because an over-L1 entry is never inserted. Phase 1 splits ordered builds at `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` (default 64MiB); keep the target in the 64–128MiB range |
| Control stale versions | Use `rebuild_mode=auto` and tune `max_delta_ratio`; run `build_text_index(rebuild=True)` after heavy updates |
| Avoid candidate budget starvation | Use a smaller `max_delta_ratio` (more frequent compaction) or rebuild during a maintenance window |
| Write-latency sensitive | Keep the unified maintenance process (`lakesoul index_maintenance`) running, or let the ES gateway supervise it (`index_maintenance_executor = "local"`); writes are deferred-only, so size worker capacity to keep catch-up latency within your SLO |
| Build memory | Avoid full-index in-memory buffering; control per-write volume and inspect merge/upload stages with `LAKESOUL_TEXT_PROFILE` |

## 7. Troubleshooting

| Symptom | Cause | Action |
|---|---|---|
| Table creation fails: missing/incorrect primary key | A text index needs one `Int64` or `UInt64` primary key | Set `primary_keys` and ensure the type |
| `text search requires a text_index_columns property` | Table has no text index declaration | Pass `text_index=[...]` or set `text_index_columns` |
| Query errors with multiple columns | No search column specified | Set `text_search_column` / `column` |
| Phrase query misses | Built with `with_positions=false` | Rebuild with `with_positions=true` |
| Query does not reflect a tokenizer change | Query uses the index-time tokenizer | Run `build_text_index(rebuild=True)` with the new `tokenizer` |
| Old content still returned after an update | Index candidates include old versions | Confirm exact verification / `text_search_verify` / SQL predicate and cache/commit refresh |
| First query is slow | L2 miss or not yet filled, or reader not prepared; cold starts get no fast-path benefit | Warm up queries; ensure `LAKESOUL_CACHE_PATH` is writable on suitable disk and `LAKESOUL_INDEX_SSD_BYTES` is sufficient; the first shard access pays one L3 read and reader preparation, and L2 fill is deferred to the second logical search access (strict 2Q), regardless of shard size |
| Every query is slow | L1 disabled, commit changing every query, or shared cache budget too small causing evictions | Check `LAKESOUL_CACHE=0`, write frequency causing new commits, and whether the text/vector/PK hot sets exceed the L1 budget or `LAKESOUL_INDEX_SSD_BYTES`; increase the budget or split processes; an entry above the L1 budget is never inserted and reloads on every query, and when the P/S/U planner covers less than one eighth of the shard's bytes the loader runs at cache-off speed by design — keep the split target in the 64–128MiB range, size L1/L2 so the planner can cover the hot splits, raise `LAKESOUL_INDEX_SSD_BYTES` to at least 2× a split's cache file length so L2 fill can reopen an mmap-backed entry, or split shards |
| High disk usage | Shared `index-cache` contention between text/vector/PK, old generations inside GC grace, or dropped tables with no catalog rows left | Inspect namespace usage under `<LAKESOUL_CACHE_PATH>/index-cache`, `LAKESOUL_INDEX_SSD_BYTES`, `gc_enabled`, `gc_grace_seconds`, `gc_keep_generations`; ensure maintenance is running (300s sweep, `--once` every round); clean leftover objects for dropped tables manually or via lifecycle rules |
| Index maintenance fails after a write | Deferred worker catch-up fails or the index configuration is invalid; the data commit already succeeded | Inspect the maintenance worker logs/backoff, fix the configuration, then retry `build_text_index()`/`rebuild=True`; queries keep falling back to exact scan meanwhile |
| CDC deletes still match or the fast path is not used | Table uses legacy `cdc_change_column`, or the index was built with another CDC change column | Use `lakesoul_cdc_change_column`; run `build_text_index(rebuild=True)` after changing it |

## Next

- [Quickstart](quickstart.md)
- [API reference](api.md)
- [Architecture and cache](architecture.md)
- [Text SQL reference](sql-reference.md)
- [Index management](index-management.md)
- [Benchmarks](benchmarks.md)
