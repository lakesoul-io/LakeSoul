---
sidebar_position: 6
---

# Text SQL reference

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

## Functions

| Function | Returns | Use |
| --- | --- | --- |
| `text_match(column, query)` | Boolean | A filter predicate |
| `text_score(column, query)` | BM25 score | Project into the result set, or use in `ORDER BY` |

`text_match` evaluates the query against the column. `text_score` supplies the
BM25 score; it can be projected (including as an alias) and used in
`ORDER BY ... DESC`.

## Top-k query

```sql
SELECT id, title, text_score(body, 'lakehouse') AS score
FROM documents
WHERE text_match(body, 'lakehouse')
ORDER BY text_score(body, 'lakehouse') DESC
LIMIT 10;
```

The planner recognises the pattern and asks the text index for the global top-k.
The index path requires a finite `LIMIT`; `text_score` can appear in `SELECT`/
`ORDER BY`, and ordering by the alias is supported.

A score can also be projected without a relevance sort:

```sql
SELECT id, text_score(body, 'lakehouse') AS score
FROM documents
WHERE text_match(body, 'lakehouse')
LIMIT 10;
```

`SELECT *` does not expose the internal score column.

## Filter without ranking

```sql
SELECT id, title
FROM documents
WHERE text_match(body, 'lakehouse');
```

With a finite `LIMIT`, `text_match` can still use the index candidate path. If
there is no `ORDER BY text_score(...) DESC`, SQL does not guarantee result order;
the index may still be used to generate candidates and reduce scanning. Without a
finite `LIMIT`, the planner falls back to an exact scan; results remain correct
but do not use the top-k index path.

## Rules

- `text_score` can be projected and used in `ORDER BY ... DESC`; alias ordering is
  supported.
- Without a finite `LIMIT`, the planner falls back to an exact scan.
- The column must have a text index declared through the Python SDK.
- The query string is a scalar expression; parameters are supported.
- Multiple `text_match` predicates are evaluated as ordinary boolean filters.
- Candidates from the index path are re-checked against current rows by
  `text_match` (or the I/O exact verification pass), so stale index entries are
  not returned.
- Residual `text_match` predicates are rewritten to the table analyzer. When the
  query has only that exact `text_match` plus `ORDER BY text_score DESC LIMIT k`,
  the duplicate upper filter is removed and the scan verification is the single
  exact check.
- Natural-language punctuation (`-`, `+`, parentheses, colons) is treated as
  ordinary text; only explicit syntax (quoted phrases, standalone
  `AND`/`OR`/`NOT`/`TO`, leading unary `+`/`-`, `text:` field prefix,
  prefix/suffix wildcards, `~`/`^`) uses the query parser.
- Fallback candidates are re-verified against current rows, so stale index
  entries are not returned. Healthy fast paths filter stale documents before
  top-k through coverage proofs or mutation chains.
- CDC tables are maintained incrementally by the unified worker; explicit CDC
  builds always rebuild from active files. Changing `lakesoul_cdc_change_column`
  invalidates the old proof and falls back to verification until maintenance
  rebuilds the shard.
- **Fast paths (DataFusion SQL / pg_endpoint only):** for unpartitioned,
  single-primary-key, plain queries with `ORDER BY text_score DESC`, the
  following can skip full row reads:
  - Narrow PK/score projections: one split covering every active file without
    mutations (a CDC single split must be a `cdc_visibility_complete` snapshot
    for the current change column), or non-CDC multi-split chains whose union
    exactly covers active files and are all clean.
  - Wide projections (for example `SELECT id, body`, or `text_score(...)` when
    output columns map directly to data files): index ranking plus top-k row
    materialization; pending tails are scanned exactly and participate in
    ranking.
  - Mutation-backed covers: valid mutation chains (CDC `base + cdc_delta`,
    non-CDC overlapping upserts); the collector filters stale documents before
    top-k. CDC also requires `text_index_cdc_proof_ready`; a covered empty
    snapshot after deleting all rows is valid.
  - Pending-tail: when uncovered active files exist, the covered prefix uses the
    index and the tail is scanned exactly; tail-touched keys (including CDC
    tombstones) are excluded from the index prefix before top-k, up to a limit.
    Above the limit or when coverage/proof cannot be established, the whole
    query falls back to exact scan.
- **Fallbacks and boundaries:** non-`text_score` ordering, filter-only queries
  with pending buckets, `LIMIT + OFFSET > 10,000`, SQL partitioned scans,
  residual predicates, wide projections that cannot map to file columns, legacy
  overlapping splits without a mutation chain, and mismatched CDC/time-travel
  proofs use exact scan/verification. Filter-only queries on healthy buckets may
  use the candidate path but do not guarantee order. Residual predicates are
  evaluated before `LIMIT`.
- **Statistics and ordering:** ordinary (non-explicit Tantivy syntax) queries
  use live BM25 statistics on mutation-backed shards. SQL and multi-bucket
  Python/Daft queries merge query-wide live statistics across participating
  shards; native ordered scans use shard-live statistics by default; the ES
  gateway uses live statistics for candidate retrieval and corpus-wide
  rescoring. Within a shard, a multi-split shard is composed into one
  shard-wide searcher at read time, so all query syntaxes use shard-wide BM25
  statistics and top-k. On mutation-backed or exclusion-filtered shards, plain
  queries use live/exclusion-aware statistics, and explicit
  term/phrase/boolean/boost nodes also use caller-supplied or internally
  computed shard-wide live/exclusion-aware statistics, removing
  pre-/post-compaction score drift for those nodes. Tantivy 0.26's
  `PhrasePrefixQuery` ignores the external statistics provider and scores from
  the searcher, so short phrase-prefix BM25 still uses the shard-wide inclusive
  searcher corpus (hits are still mutation/exclusion filtered); rare
  short-prefix residuals also come from per-segment `max_expansions`/tie
  handling. Explicit Tantivy syntax and query-time analyzer overrides
  intentionally keep shard-local statistics across multiple hash buckets (no
  cross-bucket global stats for explicit), so they can still differ from a
  single global index by design. Fast-path tie truncation is not guaranteed to
  match full exact sorting; sets, tie-aware/recall metrics and nDCG are
  preserved.
- **Python and Daft:** Python ordered scans use index-only only for PK/score
  narrow projections over resolved index shards; payload projections fall back to
  verification. Pending-tail and wide top-k materialization are not implemented
  in Python native paths: Python ordered scans read resolved shards only and do
  not scan uncovered active files, so wait for maintenance catch-up or use SQL
  ordered queries when files are pending. Daft `text_search` uses
  `max(3 × top_k, 16)` candidates per bucket plus verification and global
  ranking; ordinary queries use query-wide live statistics when each bucket has a
  single text shard (otherwise native defaults), and Daft does not use SQL
  index-only/pending-tail/wide-projection fast paths.
- On partitioned tables, SQL scans materialise partition columns and honour the
  projection, but SQL partitioned text queries currently stay on the verified
  path; Python ordered scans can still use the per-partition PK/score fast path.

## Tokenizers

The index is built with one tokenizer per column:

| Tokenizer | Behaviour |
| --- | --- |
| `jieba` | Chinese word segmentation (default) |
| `default` | Tantivy's default tokenizer |
| `en_stem` | English stemming |
| `whitespace` | Whitespace splitting |
| `raw` | One token for the whole value |

The tokenizer is fixed when the index is created.

## Next

- [Quickstart](quickstart.md)
- [API reference](api.md)
- [Configuration](configuration.md)
- [Architecture and cache](architecture.md)
- [Text index management](index-management.md)
- [Benchmarks](benchmarks.md)
- [Vector search](../vector-search/quickstart.md)
