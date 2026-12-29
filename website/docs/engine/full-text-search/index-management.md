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
- A query reads all splits of the resolved catalog commit, merges candidates by
  primary key, and verifies them against current row text. `SplitCache`
  materializes splits into local cache; the in-process cache reuses prepared
  reader snapshots and primary-key fast-field columns rather than reopening the
  column per hit.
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
  commit; the analyzer/header differs from the table property; the CDC base proof
  is invalid (legacy format, change-column mismatch, rewritten active files,
  time-travel mismatch) or the mutation chain is missing/damaged; a non-CDC
  overlapping/legacy base is repaired in `auto` mode; `auto` compaction
  triggers; or an explicit rebuild is requested. `rebuild_mode=none` disables
  automatic compaction only — analyzer, mutation-chain and CDC-proof failures
  still trigger repair rebuilds.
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
  statistics by default (inclusive merge for clean multi-split, local statistics
  for a single clean split); the ES gateway uses live statistics for candidate
  retrieval and corpus-wide rescoring. Explicit Tantivy syntax keeps per-shard
  local statistics.
- Text GC sweeps run on every `--once` round and periodically in long-running
  mode, skipping tables with `index_maintenance=off` or `gc_enabled=false`.
  Candidate tables come from metadata and their shard prefixes from the index
  catalog, so a table whose active data files were all removed (for example an
  empty table after deleting or truncating all rows) is still swept. A dropped
  table has no catalog rows left, so any remaining objects need object-store
  lifecycle rules or manual cleanup. A per-shard GC failure is logged and does
  not stop the sweep.
- A new index commit switches queries to the new split set; in-flight queries
  keep their resolved snapshot. The first open after a process restart pays
  download/unpack and reader preparation once if the local cache is absent.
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
