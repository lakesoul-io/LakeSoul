---
sidebar_position: 7
---

# Text index management

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

Text indexes are declared and built through the Python SDK. The index lives under
the table path; writes commit data only and the unified maintenance worker (or
an explicit build) maintains the index asynchronously.

## Declare an index

```python
catalog.create_table(
    name="documents",
    path="s3://my-bucket/warehouse/documents",
    schema=documents_schema,
    primary_keys=["id"],
    text_index=[{
        "column": "body",
        "tokenizer": "jieba",
        "with_positions": True,
    }],
)
```

| Key | Default | Meaning |
| --- | --- | --- |
| `column` | required | `Utf8` / `Utf8View` column |
| `tokenizer` | `jieba` | `jieba`, `default`, `en_stem`, `whitespace`, `raw` |
| `with_positions` | `True` | Store positions for phrase queries |
| `stored` | `False` | Store the original text in the index |
| `rebuild_mode` | `auto` | `auto` or `none`; `none` disables automatic compaction only, repair rebuilds still run |
| `max_delta_ratio` | `1.0` | Compaction threshold for delta/base documents or stale mutation keys / live documents |

The table needs an `Int64` or `UInt64` primary key. The configuration is stored on
the table; writes commit data only and the unified `lakesoul index_maintenance`
worker (or an explicit build) updates the index afterwards.

## Build or rebuild

```python
from lakesoul.text_index import build_table_text_index

build_table_text_index(
    table_name="documents",
    namespace="default",
    text_column="body",
    tokenizer="jieba",
)
```

Per partition:

```python
from lakesoul.text_index import build_partition_text_index

build_partition_text_index(
    table_name="documents",
    namespace="default",
    partition_desc="range=2026-01-01",
    text_column="body",
    tokenizer="jieba",
)
```

`rebuild=True` rebuilds every shard from its active data files. Module-level
entry points take `store_config` for object-store credentials; when omitted they
default to local storage, so pass object-store options for object-store tables or
use `table.build_text_index()`, which reads the table's object-store config.

Explicit build entry points (`build_text_index()`, `build_table_text_index()`,
`build_partition_text_index()`, PostgreSQL `REINDEX TABLE` /
`lakesoul_rebuild_index`) are synchronous. Automatic maintenance is separate:
when a shard's base proof is valid, the unified worker appends `delta` /
`cdc_delta` splits and a mutation chain; explicit CDC builds (and explicit
`CREATE INDEX` on non-deferred tables) always rebuild from all active files, even
when `rebuild=False`. See [PostgreSQL index DDL](../postgres/index-ddl.md) for
`CREATE INDEX` and `index_maintenance` semantics.

## Shards and maintenance

- The index is built per (partition, hash bucket) shard. Each split is an
  immutable `.split` bundle; maintenance appends delta splits for newly covered
  files and existing splits are never modified in place.
- A query reads all splits of the resolved catalog commit; a multi-split shard
  composes all split segments into one shard-wide Tantivy searcher at read
  time (the single-split path is unchanged), returns shard-level candidates,
  then merges candidates by primary key across shards and verifies them against
  current row text. Text and vector share
  one in-process Moka shard cache (L1, TinyLFU admission) and the shared
  `IndexDiskCache` (L2, `<LAKESOUL_CACHE_PATH>/index-cache` with the `text`
  namespace). An L2 hit validates the keyed `LSXC` cache file (full key, payload
  length and file length) and opens it through the read-only `SplitBundle`
  without unpacking; payloads up to 1 MiB are heap-read with per-file CRC
  verification on every hit, while mapped payloads are CRC-verified once per
  process on the first open of an unchanged cache file (fingerprint:
  path+length+mtime; a rewritten file is verified again), and a verification
  failure invalidates the file and falls back to L3. The low-level `SplitBundle`
  API can still verify mapped files lazily per file on first access. L1 reuses
  the single-split prepared reader snapshot and primary-key fast-field columns,
  or a Full-placement composed reader for a multi-split shard when the
  planner's conservative L1 admission check fits, rather than reopening the
  column per hit. Multi-split split entries hold only immutable `SplitBundle`s;
  when the composed reader does not fit, the placement stays Full with cached
  split entries but queries build transient readers. When the reader is
  retained, concurrent cold composed builds are serialized per view snapshot
  and share it; a cached reader is rebuilt and released when an L2 fill/reopen
  or an L1 eviction/reopen changes bundle allocations.
  SQL, the ES gateway and Python/Daft pass a lazy
  `IndexLeaseProvider`, so an L1 hit skips lease acquisition while an L1 miss
  leases the exact resolved commit in the cache loader (vector commits keep
  pinned checked leases; the maintenance builder's base open takes none).
- CDC tables use incremental maintenance when the base proof is valid: the
  worker appends a `cdc_delta` split for newly covered files and records every
  touched primary key (including tombstones and empty text) in the commit's
  mutation chain. The base snapshot plus mutation-backed deltas is verified by
  `text_cdc_incremental_ready`; queries filter stale documents through the chain
  before top-k and require the `cdc_change_column` to match the table.
  `cdc_delta` and `cdc_visibility_complete` are mutually exclusive. Automatic
  maintenance touches only the `(partition, bucket)` shards affected by the
  write; explicit builds cover every shard.
- CDC full rebuilds filter delete tombstones after merge-on-read and publish one
  snapshot covering the complete active file set (`cdc_visibility_complete =
  true` plus the recorded `cdc_change_column`), which is the exact-cover proof
  for the index-only fast path. An all-delete/zero-document full rebuild
  publishes a covered empty split so maintenance stops rebuilding it and the fast
  path can return an empty result; an incremental catch-up with no indexable
  documents publishes an empty `cdc_delta` split and records its mutation keys.
- A shard is rebuilt from all active files when: it is new or has no readable
  commit; the analyzer/header differs from the table property; its build-group
  layout is incomplete or malformed (repaired in every mode); the CDC base proof
  is invalid (legacy format, change-column mismatch, rewritten active files,
  time-travel mismatch) or the mutation chain is missing/damaged; a non-CDC
  overlapping/legacy base is repaired in `auto` mode; `auto` compaction
  triggers; or an explicit rebuild is requested. `rebuild_mode=none` disables
  automatic compaction only — analyzer, malformed-build-group, mutation-chain
  and CDC-proof failures still trigger repair rebuilds.
- CDC maintenance isolates failures per configured text column and touched
  partition: it attempts the remaining work, then raises one aggregate error.
  A failed shard keeps its previous split and falls back to verification;
  uncovered files are not visible to Python ordered scans or Daft, while SQL
  uses pending-tail or exact scan.
- Text maintenance is claimed from `public.text_maintenance_queue`
  (`V4000001`, keyed by table, partition and text column) with leases and
  backoff; without the table, the worker falls back to the legacy deferred scan
  and maintenance lease. In RBAC deployments the worker must connect as the
  metadata table owner (or an equivalent owner role), because this queue is
  owner-only; a `BYPASSRLS` service role can publish vector metadata but
  cannot read or write the text queue. See
  [Workspace and RBAC](../../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).
  Per-column shards build in parallel OS threads with a
  bounded dynamic job count (two jobs for up to four shards, three for more;
  capped at the shard count; a single shard is serial). A shard's CAS conflict
  or panic is isolated and reported with the round's errors; other shards can
  still commit.
- Query statistics: ordinary (non-explicit Tantivy syntax) queries use live
  corpus statistics on mutation-backed shards. SQL and multi-bucket Python/Daft
  queries merge query-wide live statistics; native ordered scans use shard-live
  statistics by default; the ES gateway uses live statistics for candidate
  retrieval and corpus-wide rescoring. Within a shard, multi-split segments are
  composed shard-wide at read time, so every query syntax uses shard-wide BM25
  statistics and top-k. On mutation-backed or exclusion-filtered shards, plain
  queries use live/exclusion-aware statistics, and explicit
  term/phrase/boolean/boost nodes also use caller-supplied or internally
  computed shard-wide live/exclusion-aware statistics, removing
  pre-/post-compaction score drift for those nodes. Tantivy 0.26's
  `PhrasePrefixQuery` ignores the external statistics provider and scores from
  the searcher, so short phrase-prefix BM25 still uses the shard-wide inclusive
  searcher corpus (hits are still mutation/exclusion filtered); rare
  short-prefix residuals also come from per-segment `max_expansions`/ties.
  Explicit syntax intentionally keeps shard-local statistics across multiple
  hash buckets (no cross-bucket global stats for explicit). The old per-split
  ranking/score drift and T9's multi-split candidate-order differences predate
  composition and are historical. The cache
  phase adds bounded inclusive/live statistics
  caches (Moka LRU + per-key single-flight; `live_base` is a separate
  `Moka(1)` single-flight; errors stay `Arc<TextError>`; queries with more than
  32 terms or exceeding 1 KiB per term / 8 KiB total query-term bytes are not
  cached) to each shard snapshot, but query-wide/cross-shard
  live statistics still depend on the query terms; the T9 8.84M live-statistics
  costs are a pre-cache baseline. T10 separately measured initial single-split
  cache behavior on MinIO (not CDC post-live-statistics); its 2026-12-29 matrix
  and the 2026-12-30 SciFact-only recheck (T10-3) are historical cache-build
  results. On 2026-12-30 the pre-Phase-1 code was re-run on all five datasets in
  T10-6: with default L1=500MiB/L2=2GiB, native/SQL/PG gains are SciFact
  1.66–1.89×, TREC-COVID 2.32–5.04×, T2Retrieval 12.54–17.69×, MS MARCO
  23.43–43.10× and mMARCO-zh 36.43–65.50×; ES gains on every cacheable
  configuration (1.08–3.33×; default cold-L2 1.10–3.25×); uncacheable
  configurations run at 0.95–1.04× of off. Pre-composition Phase 1 multi-split
  measurements (64MiB target) are historical; after read-time shard
  composition (2026-12-31), warm-cache QPS is ~942 on TREC-COVID (171k docs,
  9 splits; single-split 481), ~551 on T2Retrieval (118k, 21 splits) and ~667
  on MS MARCO 1M (9 splits), and SciFact (39 splits) exact top-k recall is
  0.9982 with plain qrels matching the single-index baseline. Results are
  summarized in
  [Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions).
  See
  [Benchmarks T10-6](benchmarks.md#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement).
- Text GC sweeps run on every `--once` round and periodically in long-running
  mode, skipping tables with `index_maintenance=off` or `gc_enabled=false`.
  Candidate tables come from metadata and their shard prefixes from the index
  catalog, so a table whose active data files were all removed (for example an
  empty table after deleting or truncating all rows) is still swept. A dropped
  table has no catalog rows left, so any remaining objects need object-store
  lifecycle rules or manual cleanup. A per-shard GC failure is logged and does
  not stop the sweep.
- A new index commit switches queries to the new split set; in-flight queries
  keep their resolved snapshot; commit admission keeps an older-commit query
  from evicting a newer cached L1 entry. A process restart loses L1 and the
  first query prepares readers again; if the shared L2
  (`<LAKESOUL_CACHE_PATH>/index-cache` `text` namespace) still holds the split,
  it only needs keyed-container validation plus mmap/open without unpacking. An
  L1 miss takes a read lease (even if L2 then hits); an L3 miss pays one
  download plus a deferred 2Q async fill on the shard's second logical search
  access (strict 2Q; no L1-budget exception; after all cacheable splits are filled
  the next query reloads a cache-backed entry). L1 has a hard single-entry
  limit: an entry above the L1 budget serves the current query but is not
  inserted (with a warning), so it reloads on every access; after a successful
  L2 fill the reopened mmap-backed entry is much smaller (for example a ~688 MB
  split at L1=500MiB/L2=2GiB becomes ~133 KiB heap) and can fit. When no split
  fits the L2 half-budget and the shard's minimum heap footprint exceeds L1, the
  loader bypasses the cache, skips L2 lookup per split, and runs at cache-off
  speed with the same lease semantics. A split is cacheable only if its cache file length
  (`20 + key.len() + split.file_size`) is at most half `LAKESOUL_INDEX_SSD_BYTES`;
  over-limit splits are never written, and an existing file above the current
  half-budget limit is left in place but not served (an ineligible split skips
  its L2 lookup; no file open, validation or L2 miss count). L2 shares
  `LAKESOUL_INDEX_SSD_BYTES` and the global LRU with vector/PK and has no
  per-kind fixed quota; L2 capacity, in-process fill deduplication and startup
  cleanup/adoption are per process (restarts do not leave the directory growing
  toward 2× the budget, but concurrent cleanup and queries have an extreme
  re-download window). Cross-process fills coordinate through a sibling
  `<hash>.lock.tmp` file (O_EXCL, 10-minute stale takeover, existing valid file
  reused; cold misses can still download once per process, and stale takeover can
  briefly double-write with unique temp names and atomic rename). Mapped L2 files
  are CRC-verified once per process on the first open of an unchanged file
  (fingerprint: path+length+mtime); later loads skip the rescan and a file
  tampered with after verification while keeping length and mtime is not
  re-detected. Mappings are capped at 4096 per process and eviction only unlinks
  files, so L2 mappings and eviction do not exhaust the address space.
  `lakesoul_text_split_live_mappings` reports the split-bundle mmap count
  sampled at the last cached shard open; old-commit/L2-mapping retention is
  bounded by the L1 LRU and that cap and has no TTL cleanup.
  `LAKESOUL_CACHE=0` disables L1 and L2.
- The builder streams merge-on-read rows into Tantivy. Strictly increasing unique
  primary keys skip per-document `delete_term`; when order is not proven or keys
  repeat, it falls back to the upsert path where the last occurrence wins.
- Old versions of a key may remain in older delta splits; mutation-chain
  filtering and exact verification drop stale rows, but stale entries can
  consume candidate budget on fallback paths, so compact after heavy updates.
- In `auto` mode, compaction rebuilds from all active files of the shard when
  `(total_docs - base_docs) / base_docs > max_delta_ratio` (the first split of
  the generation is the base), or when stale mutation keys / live docs reach
  `max_delta_ratio` (`live_docs > 0`). Old generation splits are removed only
  after the GC grace period and reader leases expire. Set `rebuild_mode="none"`
  to disable automatic compaction and run it yourself; repair/rebuild triggers
  still apply.
- A bundle is a self-contained `LSTX v1` object using the generic `object_store`
  API. Upload computes CRCs while streaming and writes in chunks without keeping
  a full bundle in memory. It does not depend on Parquet or Vortex data files or
  on a specific object-store implementation.

## Next

- [Quickstart](quickstart.md)
- [API reference](api.md)
- [Configuration](configuration.md)
- [Architecture and cache](architecture.md)
- [Text SQL reference](sql-reference.md)
- [Benchmarks](benchmarks.md)
