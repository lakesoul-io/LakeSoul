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
> compaction only, not analyzer, mutation-chain or CDC-proof repair rebuilds.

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
  query-wide live statistics on mutation-backed shards, while explicit syntax
  keeps local statistics.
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
  split. Ordinary queries use query-wide live BM25 statistics across shards
  (explicit Tantivy syntax keeps per-shard statistics); Python ordered scans can
  still take the per-partition PK/score fast path. The SQL candidate budget per
  bucket is `max(10 × LIMIT, 100)`.
- `ORDER BY text_score(...) DESC` defines relevance ordering; `text_score` is
  projectable and alias ordering is supported.

## 5. Runtime environment variables

| Variable | Default | Purpose |
|---|---|---|
| `LAKESOUL_TEXT_SPLIT_CACHE_DIR` | `lakesoul_text_split_cache` in the system temp dir | Local `SplitCache` materialization root for downloaded/verified `.split` files; must be writable with sufficient capacity |
| `LAKESOUL_TEXT_PROFILE` | unset | When this environment variable is set, prints `docs/commit/merge/upload` stage timings to stderr at build completion |
| `LAKESOUL_CACHE` | unset | `0`/`false`/`off` disables the in-process index cache (text queries must reload splits) and unified disk cache tiers; unset enables the in-process shard cache using the adaptive index cache budget (~40% of memory clamped to 1–32 GiB, ~90% of it for the index cache) |
| `LAKESOUL_INDEX_GC_EVERY` | `16` | With a non-zero GC grace period, run post-commit shard GC on every Nth text index shard commit; with zero grace, run on every commit. The unified maintenance worker also sweeps GC periodically |

Notes:

- `LAKESOUL_TEXT_SPLIT_CACHE_DIR` is **separate** from the vector cache's
  `LAKESOUL_CACHE_PATH`; text split materialization does not consume the unified
  SSD index cache budget.
- `LAKESOUL_CACHE=0` disables the in-memory prepared-split cache; the local
  `SplitCache` directory is still managed by `LAKESOUL_TEXT_SPLIT_CACHE_DIR`. To
  free disk without disabling caches, clean that directory (avoid deleting it
  while a process is using it; new opens materialize again on demand).
- In-process cache hits/misses can be seen through `LAKESOUL_VECTOR_SEARCH_PROFILE`
  diagnostics; build-stage diagnostics use `LAKESOUL_TEXT_PROFILE`.
- After a process restart, in-memory `PreparedTextIndex`/searcher state is lost;
  if the `SplitCache` directory survives, only open is needed, not download.

## 6. Tuning guidance

| Goal | Guidance |
|---|---|
| Chinese search | Use `jieba`; do not use `en_stem` for Chinese |
| English search | Start with `default`; evaluate `en_stem` for recall (slower build, slightly larger index) |
| Smaller index/faster build | Set `with_positions=false` when phrase queries are not needed; keep `stored=false` unless needed |
| Control query fan-out | Reduce `hash_bucket_num`; one bucket has the cheapest global merge |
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
| First query is slow | Split not materialized or reader not prepared | Warm up queries; ensure `LAKESOUL_TEXT_SPLIT_CACHE_DIR` is writable and on suitable disk |
| Every query is slow | In-process cache disabled or commit changes every query | Check `LAKESOUL_CACHE=0` and write frequency causing reloads |
| High disk usage | Accumulated local `SplitCache` or old generations inside GC grace | Inspect `LAKESOUL_TEXT_SPLIT_CACHE_DIR` and GC settings; follow maintenance procedures |
| Index maintenance fails after a write | Deferred worker catch-up fails or the index configuration is invalid; the data commit already succeeded | Inspect the maintenance worker logs/backoff, fix the configuration, then retry `build_text_index()`/`rebuild=True`; queries keep falling back to exact scan meanwhile |
| CDC deletes still match or the fast path is not used | Table uses legacy `cdc_change_column`, or the index was built with another CDC change column | Use `lakesoul_cdc_change_column`; run `build_text_index(rebuild=True)` after changing it |

## Next

- [Quickstart](quickstart.md)
- [API reference](api.md)
- [Architecture and cache](architecture.md)
- [Text SQL reference](sql-reference.md)
- [Index management](index-management.md)
- [Benchmarks](benchmarks.md)
