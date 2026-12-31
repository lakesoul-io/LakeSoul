---
sidebar_position: 8
---

# Text Search

LakeSoul provides full-text search built on a **Tantivy** index. The index is stored on the same object store as the table data, is built and maintained asynchronously by the background maintenance worker, and is queried through the scan API, through Daft, or through the DataFusion SQL engine.

Because a row may be updated after it was indexed, the index can contain stale versions of it. Searches therefore normally run an exact verification pass over the **current** rows after merge-on-read, so the rows returned are always true matches. For ordered PK/score scans, the index-only fast path can return candidates and scores directly when a coverage proof holds: one split covering every active file (a CDC split must be a `cdc_visibility_complete` snapshot for the current change column), or a valid clean/mutation-backed chain (CDC `base + cdc_delta` or non-CDC overlapping upserts), with a matching analyzer configuration. Automatic CDC maintenance appends incremental `cdc_delta` splits and a mutation chain when the base proof is valid; explicit CDC builds and repair/compaction rebuilds read the complete active snapshot. Legacy/overlapping indexes without a mutation chain, payload projections and extra filters still use verification.

The Python SDK supports:

- declaring text columns at table creation;
- committing data through `write_arrow`, `write_daft` and `write_ray`; writes never build or compact secondary indexes — the unified `lakesoul index_maintenance` worker updates the index and compacts drifted shards asynchronously;
- exact full-text filtering through `table.scan()` with `reader_options`;
- text search through `lakesoul.daft.text_search`;
- explicit (re)building with `build_text_index()`.

## Declare text columns at table creation

Pass `text_index=` to `create_table` to declare one or more text columns. The configuration is stored in the `text_index_columns` table property as JSON.

```python
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env()

schema = pa.schema(
    [
        pa.field("id", pa.uint64(), False),
        pa.field("body", pa.string(), False),
    ]
)

table = catalog.create_table(
    "documents",
    path="s3://bucket/path/documents",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=16,
    text_index=[
        {
            "column": "body",
            "tokenizer": "jieba",
        }
    ],
)
```

Each entry accepts the following fields:

| Field | Description | Default |
|-------|-------------|---------|
| `column` | Text column name (required) | - |
| `tokenizer` | Analyzer: `"jieba"`, `"default"`, `"en_stem"`, `"whitespace"`, or `"raw"` | `"jieba"` |
| `with_positions` | Index term positions so phrase queries work; disabling shrinks the index but drops phrase support | `true` |
| `stored` | Also store the original text in the index (needed for snippets/highlighting, not for search) | `false` |
| `rebuild_mode` | Compaction policy: `"auto"` rebuilds a shard once delta/base or stale mutation-key/live-document ratios reach `max_delta_ratio`; `"none"` disables automatic compaction only | `"auto"` |
| `max_delta_ratio` | Compaction trigger: delta/base document ratio or stale mutation-key/live-document ratio | `1.0` |

`jieba` is Chinese word segmentation followed by lowercasing, so mixed Chinese/English text matches case-insensitively. The other analyzers are Tantivy's built-ins (`default` tokenizes on word boundaries and lowercases, `en_stem` additionally applies an English stemmer).

Multiple text columns are supported by passing a list of entries; each column gets its own index.

The configuration is validated when the table is created, before any metadata is written:

- the table must define a primary key, and it must be `UInt64` or `Int64` (the index maps search results to primary key values);
- each text column must exist and be `Utf8`, `LargeUtf8`, or `Utf8View`;
- the tokenizer must be one of the supported names;
- `rebuild_mode` must be `"auto"` or `"none"`, and `max_delta_ratio` must be positive.

You may instead pass the same configuration through the raw property:

```python
import json

table = catalog.create_table(
    "documents",
    path="s3://bucket/path/documents",
    schema=schema,
    primary_keys=["id"],
    properties={
        "text_index_columns": json.dumps(
            [{"column": "body", "tokenizer": "jieba", "with_positions": True}]
        )
    },
)
```

### Compaction policy (folding delta splits)

Each maintenance catch-up appends delta splits for newly covered files; superseded and deleted rows stay in older splits until the shard is rebuilt. Two fields control how this is handled:

- `rebuild_mode`: `"auto"` (default) or `"none"`. In `"auto"` mode the maintenance worker rebuilds a shard from **all** of its active data files into a single fresh split once `(total_documents - base_documents) / base_documents > max_delta_ratio` (the base is the first split of the current generation), or once stale mutation keys / live documents reach `max_delta_ratio`. `"none"` disables automatic compaction only; analyzer/header changes, damaged or missing mutation chains and invalid CDC proofs still trigger repair rebuilds.
- `max_delta_ratio`: the threshold (default `1.0`, meaning "about as many delta documents as the base holds") for both the delta/base document ratio and the stale mutation-key / live-document ratio. Compaction amortizes its own cost: writing roughly as much data as the base holds triggers the next rebuild.

```python
text_index=[
    {
        "column": "body",
        "rebuild_mode": "auto",   # "auto" (default) or "none"
        "max_delta_ratio": 1.0,   # compact when delta/base exceeds this
    }
]
```

Stale splits are harmless for correctness — exact verification or mutation-chain filtering drops stale rows — and compaction removes them for good: rebuilt splits are written with Tantivy `delete_term`, so only the newest version of each primary key survives in the new split.

## Deferred index maintenance

Every Python write path (`write_arrow`, `write_daft`, `write_ray`) commits data only; none of them builds or compacts text or vector index shards. Automatic maintenance is deferred to the unified background worker (`lakesoul index_maintenance`), which claims targets from `public.text_maintenance_queue` when available, appends **delta** or **`cdc_delta`** splits, compacts shards when the delta/base or stale-key ratio triggers, rebuilds on analyzer/proof/chain failures, and sweeps old generations. Repeated catch-ups are incremental; CDC tables use incremental `cdc_delta` maintenance when the base proof is valid, while explicit CDC builds and repair/compaction rebuilds read the complete active snapshot. While a shard is pending, SQL-executor queries can fall back to exact scan or the pending-tail hybrid; Python SDK and Daft scans intentionally do not implement that fallback and instead fail fast with a maintenance hint when index coverage or analyzer completeness cannot be proven, rather than returning partial pending-tail results.

Automatic text maintenance uses the owner-only `public.text_maintenance_queue`: the queue is revoked from `PUBLIC` and from `base_super_admin_role`, `base_admin_role` and `base_user_role`, so the metadata table owner (or an equivalent owner role) must run the unified worker for text catch-up. The V4000001 migration transfers queue ownership to the metadata table owner. Tenants may still write text-kind `index_shard` / `index_commit` ledger rows, and explicit `build_text_index()` runs in the caller's tenant session and maintains those rows; vector-kind rows remain service-owned. Vector maintenance requires the metadata table owner or a `BYPASSRLS` service role (for example `base_super_admin_role`, which has `BYPASSRLS` but cannot read or write the text queue). See [Workspace and RBAC](../operations/workspace-and-rbac.md#index-metadata-and-vector-maintenance).

```python
table.write_arrow(batch1)  # commits data only
table.write_arrow(batch2)  # commits data only
# run the maintenance worker (or build_text_index()) to publish the index
```

`auto_build_index` / `auto_build_vector_index` are kept for source compatibility and are no-ops:

```python
table.write_arrow(batch, auto_build_index=False)   # accepted; writes are always deferred
table.write_daft(rows, auto_build_vector_index=False)  # accepted; no-op
```

For an explicit distributed catch-up, `lakesoul.daft.index_build.build_index_daft(table, result)` still runs the Daft actor-pool UDF over the new files and compacts drifted shards; normal writes never call it. To build or rebuild the index directly, call `build_text_index()`. Parameters default to the table properties and can be overridden:

```python
table.build_text_index()                          # all configured columns, properties' params
table.build_text_index(column="body")             # a single text column
table.build_text_index(column="body", tokenizer="en_stem")
table.build_text_index(partition_desc="range=2024-01-01")
table.build_text_index(column="body", partitions={"range": "2024-01-01"})
```

Pass `rebuild=True` to rebuild each shard from scratch — all of its active data files re-read into one fresh split instead of a delta — which is also the way to compact on demand:

```python
table.build_text_index(rebuild=True)
```

## Text search through the scan API

Text search is triggered through the scan API by setting `reader_options`.

For a global BM25 top-k consistent with DataFusion SQL, set
`text_search_order_by="true"` and `text_search_limit="k"`:

```python
matches = (
    table.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_order_by": "true",   # ORDER BY text_score DESC
            "text_search_limit": "10",        # LIMIT 10
        }
    )
    .to_arrow_table()
)
print(matches.column("id").to_pylist())
```

This uses the same per-bucket candidate budget as SQL `LIMIT 10`
(`max(10 × 10, 100)`), sorts by BM25 descending (ties by primary key ascending),
and truncates to `text_search_limit`; the internal score column is hidden unless
`text_search_scores=true` is requested.

The lower-level candidate mode remains available (unsorted, for custom merges):

```python
candidates = (
    table.scan()
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_top_k": "10",
        }
    )
    .to_arrow_table()
)
```

Supported `reader_options`:

| Key | Description | Default |
|-----|-------------|---------|
| `text_search_query` | Query string (required) | - |
| `text_search_column` | Text column to search | auto-detected when the table has one text column |
| `text_search_order_by` | `"true"` enables global BM25 ordering (ties by primary key ascending); requires `text_search_limit` | `false` |
| `text_search_limit` | Global row limit, equivalent to SQL `LIMIT`; enables the `max(10 × limit, 100)` per-bucket candidate budget | - |
| `text_search_top_k` | Candidate count per shard (bucket) | 10 |
| `text_search_scores` | Expose the BM25 score of each verified row in the reserved `__lakesoul_text_score` column; requesting scores enables the verification pass, while the PK/score index-only fast path can return index scores directly when coverage proofs hold | `false` |
| `text_search_verify` | Run the exact verification pass over the current rows | `true` |

Each per-bucket reader searches its own index and keeps its top-`top_k` candidates; the native reader then verifies candidates against the current row text after merge-on-read, or returns them directly when the coverage proof allows the PK/score index-only fast path, so updated or deleted rows never leak into the result. In low-level mode the result is the set of exact matches among the candidates, bounded by `top_k × number_of_shards`, and is not globally ordered. Ordered mode collects candidates with the SQL-equivalent budget and returns the global top-k; the documented ordering applies to `to_arrow_table()`, `to_batches()`, `to_reader()`, and `to_daft()`. Set `text_search_scores=true` to also read each row's BM25 score in the reserved `__lakesoul_text_score` column — `lakesoul.daft.text_search` uses it to rank results globally.

The text column is read from the table properties, so for a single text column you only need to provide the query. When the table has multiple text columns, set `text_search_column` explicitly.

## Text search through Daft

`lakesoul.daft.text_search` wraps the same candidate scan into a lazy Daft pipeline:

```python
from lakesoul.daft import text_search

df = text_search(
    table,                  # LakeSoulTable or LakeSoulScan
    "quick fox",            # query string
    top_k=10,               # rows to return globally, best first
    # column="body",        # required only when multiple columns are indexed
    # with_score=True,      # also return the BM25 score column
    extra_columns=["ts"],   # additional columns to return
)

result = df.collect().to_arrow()
print(result.column("id").to_pylist())  # best-scoring first
```

`text_search` accepts either a table or a configured scan. When a scan is passed, its partition pruning and runtime options are kept — for example, searching only one range partition. The primary key and the text column are always read. It returns the global top-`top_k` exact matches, best BM25 score first: each task searches its bucket's index for a candidate set (sized from `top_k` with over-fetch so verification cannot leave the result short), the native reader verifies the candidates against the current rows, and the candidates are ranked by score and truncated to `top_k`. The scores are dropped unless `with_score=True`.

Ordinary Daft queries merge query-wide live BM25 statistics when each bucket has a single text shard (otherwise native defaults apply), so cross-bucket plain ordering is consistent with SQL/Python on mutation-backed shards. Within a bucket, splits are composed shard-wide at read time, so multi-split no longer produces per-split ordering drift. On mutation-backed or exclusion-filtered shards, explicit term/phrase/boolean/boost nodes use live/exclusion-aware statistics; short phrase-prefix BM25 remains on the shard-wide inclusive searcher corpus (hits are still filtered). Across buckets, explicit syntax intentionally keeps shard-local statistics and can differ from a single global index by design.

`scan.to_daft()` with `reader_options` remains available for callers that want to run their own merge logic.

## Text search through SQL (DataFusion)

The LakeSoul DataFusion session registers a boolean `text_match(column, query)` UDF, so text search is also available to SQL:

```sql
SELECT id, body
FROM documents
WHERE text_match(body, 'quick fox')
LIMIT 10;
```

With a finite `LIMIT`, the planner pushes the search down to the text index (`EXPLAIN` shows `LakeSoulTextSearchExec`) and evaluates the `text_match` predicate exactly above the scan, which removes stale candidates. Without a `LIMIT`, there is no candidate pushdown: the query falls back to a full scan and evaluates `text_match` exactly over every row.

`ORDER BY text_score(column, query) DESC` adds relevance ranking; the scan then returns the global top-`LIMIT` rows by BM25 score:

```sql
SELECT id, body
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 10;
```

`text_score` can also be projected into the result, together with a `text_match` filter and a finite `LIMIT` (the score of a row comes from the same candidate scan):

```sql
SELECT id, text_score(body, 'quick fox') AS score
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 10;
```

`ORDER BY score DESC` over the projected alias works as well. Ordinary queries use query-wide live BM25 statistics across shards, and the ES-compatible gateway rescores with the same corpus-wide live statistics. Within one hash-bucket shard, all splits are composed into one shard-wide searcher at read time. On mutation-backed or exclusion-filtered shards, plain queries use live/exclusion-aware statistics, and explicit term/phrase/boolean/boost nodes also use caller-supplied or internally computed shard-wide live/exclusion-aware statistics, removing pre-/post-compaction score drift for those nodes. `PhrasePrefixQuery` remains an exception in Tantivy 0.26: it ignores the external statistics provider and scores from the searcher, so short phrase-prefix BM25 still uses the shard-wide inclusive searcher corpus (hits are still filtered). Across multiple buckets, explicit Tantivy syntax intentionally keeps shard-local statistics (no cross-bucket global stats for explicit) and can differ from a single global index by design.

`text_match` works on tables without a text index too, again as an exact full-scan predicate. When several `text_match` terms are combined with `AND`, only the first one is pushed down as an index search; all of them are still evaluated exactly.

Plain query text is analyzed into terms that are OR-combined (each term contributes to the BM25 score), so a Chinese sentence matches documents that share its words instead of being parsed as an exact phrase. Punctuation such as hyphens, plus signs, parentheses and colons is treated as ordinary text by default, for example `COVID-19`, `0-dimensional`, `Ca2+`, `(SIDS)`, `c++` and `8*13`. Only explicit syntax forms use Tantivy's query parser: quoted phrases (`"quick fox"`, requiring `with_positions=true`), standalone `AND`/`OR`/`NOT`/`TO`, a leading unary `+`/`-` (`+apple`, `-banana`), the `text:` field prefix, prefix/suffix wildcards (`appl*`, `*.xaml`), fuzzy terms (`apple~1`) and boosts (`apple^2`).

## Query syntax and analyzers

- Natural-language queries are analyzed into terms with the index analyzer and OR-combined, so Chinese sentences match by words rather than as one phrase; embedded `-`, `+`, parentheses, colons and mid-token `*` (for example `8*13`, `16:9`) are not treated as query syntax.
- Only explicit syntax uses Tantivy's query parser: quoted phrases, standalone uppercase `AND`/`OR`/`NOT`/`TO`, leading unary `+`/`-`, the `text:` field prefix, prefix/suffix wildcards, `~` fuzzy and `^` boost terms.
- Parentheses alone no longer trigger the parser; grouping such as `(apple OR pie)` still does through its `OR`, while `(SIDS)` is ordinary punctuation.
- Quoted phrases match consecutive positions; they need `with_positions=true` (the default). With positions disabled, phrase syntax cannot match.
- The analyzer is fixed at index time by `tokenizer`. The `jieba` analyzer segments Chinese words, drops pure punctuation/whitespace tokens and lowercases the rest; `default`/`en_stem` are Tantivy's word-boundary analyzers. The SQL/Daft surface has no query-time analyzer override — searching a jieba index with the query string is always consistent with how the text was indexed (the ES-compatible gateway's `match` query does accept an `analyzer`).
- The `jieba` analyzer now keeps only tokens containing a letter, digit or CJK character and renumbers positions contiguously; punctuation therefore no longer enters BM25 document lengths or matching, and quoted Chinese phrases match only contiguous token sequences. Existing jieba indexes remain searchable; rebuild them to obtain the corrected document lengths and phrase behavior.

## How it works

- Each table keeps one index per text column at `{table_path}/_text_index/{column}/{partition}/{bucket}/`.
- The shard identity is `(partition_desc, hash_bucket_id)`: files from different range partitions are never merged into one shard, so partitioned tables get a separate index per partition.
- A split is one immutable Tantivy index bundled into a single object (`{split_id}.split`): the Tantivy files followed by a JSON footer with per-file offsets and CRCs. Readers open splits read-only through the L1/L2 cache bundles without unpacking them.
- A search composes all splits of a multi-split shard into one shard-wide Tantivy searcher at read time (the single-split path is unchanged); the shard scores a shard-wide BM25 top-k, and candidates from different shards are merged by primary key (keeping the best score). The reader injects the candidate ids as a `pk IN (...)` filter, and the verification pass re-checks each candidate's current text — after merge-on-read resolved row versions and dropped CDC delete tombstones — before the rows are returned.
- The BM25 score of every candidate travels with it and is attached to rows that pass verification or come directly from an index-only fast path, so `text_search_scores` and the Daft ranking compare the same scores that selected the candidates.
- Index maintenance runs asynchronously after the data commit: it never blocks or fails the data write, and a failed worker build or compaction leaves the previous index (and correctness) intact while the worker retries with backoff.
- The index directory follows the data lifecycle: automatic GC removes generations that have been superseded for longer than `gc_grace_seconds`, keeping `gc_keep_generations` generations.

## Limitations

- Ordinary (non-explicit Tantivy syntax) queries on mutation-backed shards use live BM25 statistics: SQL and multi-bucket Python/Daft queries merge query-wide live statistics, native ordered scans use shard-live statistics by default, and the ES gateway uses live statistics for candidate retrieval and corpus-wide rescoring. Within one hash-bucket shard, all splits are composed into one shard-wide searcher at read time. On mutation-backed or exclusion-filtered shards, plain queries use live/exclusion-aware statistics, and explicit term/phrase/boolean/boost nodes also use caller-supplied or internally computed shard-wide live/exclusion-aware statistics, removing pre-/post-compaction score drift for those nodes. `PhrasePrefixQuery` remains an exception in Tantivy 0.26: it ignores the external statistics provider and scores from the searcher, so short phrase-prefix BM25 still uses the shard-wide inclusive searcher corpus (hits are still filtered); rare short-prefix residuals also come from per-segment `max_expansions`/ties. Across multiple buckets explicit syntax intentionally keeps shard-local statistics (no cross-bucket global stats for explicit) and can differ from a single global index by design.
- `text_score` in SQL requires a `text_match` filter and a finite `LIMIT`; outside that shape read scores through `text_search_scores` or Daft's `with_score=True`.
- Multiple text columns require an explicit `text_search_column`/`column`.
- Phrase queries require `with_positions=true` (the default); with positions disabled only term/boolean queries are available.
- No write path builds or updates secondary indexes; use the maintenance worker or `build_text_index()`.
- Automatic CDC maintenance uses incremental `cdc_delta` splits plus a mutation chain when the base proof is valid; explicit CDC builds, proof/chain failures and compaction rebuild the shard from all active files. Legacy/overlapping CDC indexes, time-travel snapshots whose active files differ from current coverage, and pending prefixes fall back to verified reads; SQL ordered queries can use the pending-tail hybrid for uncovered files.
- Pending-tail fallback and wide top-k materialization are SQL-executor capabilities; Python SDK and Daft scans intentionally do not implement the pending-tail fallback and fail fast with a maintenance hint when index coverage or analyzer completeness cannot be proven. They do not return partial pending-tail results. Wait for maintenance catch-up (or use SQL ordered queries) when a table has uncovered files.
- The index is currently reachable from the Python SDK/Daft and from the DataFusion SQL engine; Spark/Flink integration is not exposed yet.

## See also

- [Text index benchmark](/docs/engine/full-text-search/benchmarks) for build, search and
  incremental-update measurements on MS MARCO and T2Retrieval, and the
  analyzer/shard/candidate guidance derived from them.
- [ES-compatible gateway](/docs/connectors/elasticsearch-gateway) to serve the same
  text search over WeKnora's Elasticsearch HTTP contract.
