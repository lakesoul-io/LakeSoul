---
name: lakesoul-vector
description: Run vector similarity search and manage LakeSoul vector indexes. Use for choosing distance metrics, tuning nprobe/rerank, creating or rebuilding indexes, and checking declared indexes.
---

# LakeSoul vector search

## Search

Use `lakesoul_vector_search` with:

- `table`, `column`, and `schema` (default `public`);
- `query_vector` as a JSON array of numbers (e.g. `[0.1, 0.2, 0.3]`);
- `top_k` (default 10);
- `metric`: `L2` (operator `<->`), `IP` (operator `<#>`, negative inner
  product ordered ascending), or `cosine` (operator `<=>`).
- Optional `filter_sql`, `select_columns`, `nprobe`, `rerank`
  (`index` or `exact`) and `exact_overfetch`.

Guidance:

- For indexed cosine search, normalize vectors at write time and use `IP`.
  `cosine` runs only on the exact computation path and cannot use the vector
  index.
- `nprobe` is the main recall/latency knob (default 64). Start with 32–64 and
  increase when recall is too low.
- `rerank='index'` is the default and uses quantized index distance. Use
  `rerank='exact'` when distance precision matters; it reads original vectors
  and is slower.
- If the user gives a filter, make sure it is valid SQL for the table.
- Keep `select_columns` narrow; avoid returning the vector column unless the
  user asks for it.

## Index management

- `lakesoul_describe_vector_index` returns declared vector indexes from
  `pg_indexes` (name and definition). It does not report build progress,
  coverage or lag; do not claim that an index is built just because it is
  declared. Queries remain correct when an index is unavailable because
  LakeSoul falls back to exact scoring.
- `lakesoul_create_vector_index` (admin): declare/create an index with
  `USING hnsw`, optional `metric` (`L2` or `IP`) and optional `dim` for
  variable-length vector columns. Confirm the preview with the user first.
- `lakesoul_rebuild_vector_index` (admin): rebuild all vector indexes of a
  table with `lakesoul_rebuild_index(table, 'vector')`. Confirm first.
- `lakesoul_drop_vector_index` (admin): wraps `lakesoul_drop_vector_index`.
  Start with `dry_run=true` to inspect the planned action. Non-dry-run calls
  need confirmation and the LakeSoul endpoint must allow SQL index DDL
  (`LAKESOUL_ALLOW_INDEX_DDL=1`). If it is disabled, report the error instead of
  trying a different path.

## Confirmation

Index create/rebuild/drop calls return `confirmation_required` on the first
call (except `dry_run=true`). Show the preview, get explicit approval, and
repeat the same call with the same arguments plus `confirm_token`.
