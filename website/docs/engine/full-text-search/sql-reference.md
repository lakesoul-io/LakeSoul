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
- Exact-cover queries (one split covering every active file of the bucket,
  matching analyzer, PK/score-only projection, no pending mutations; CDC tables
  also need a CDC-visible split built by a full rebuild whose recorded change
  column matches the table property) use the index-only fast path. In SQL,
  projecting `text_score(...)` keeps the text column in the scan projection, so
  score-projecting SQL queries are served by the verified path; Python ordered
  scans projecting only the PK and `__lakesoul_text_score` use the fast path.
  CDC writes rebuild the touched shard from all active files; an all-delete
  rebuild publishes a covered empty split, and the fast path returns no rows.
  Queries with extra predicates (for example `AND id > 0`) or payload
  projections still read and verify rows; extra predicates are evaluated after
  `LIMIT`. On partitioned tables the SQL scan materialises the partition
  columns and honours the projection, but SQL partitioned text queries
  currently stay on the verified path; Python ordered scans can still use the
  per-partition exact-cover fast path.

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
