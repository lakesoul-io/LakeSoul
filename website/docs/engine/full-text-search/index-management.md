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
| `rebuild_mode` | `auto` | `auto` or `none` |
| `max_delta_ratio` | `1.0` | Delta-to-base ratio that triggers compaction |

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

## Shards and maintenance

- The index is built per (partition, hash bucket) shard. Each split is an
  immutable `.split` bundle; new rows append delta splits and existing splits are
  never modified in place.
- A query reads all splits of the resolved catalog commit, merges candidates by
  primary key, and verifies them against current row text. `SplitCache`
  materializes splits into local cache; the in-process cache reuses prepared
  reader snapshots and primary-key fast-field columns rather than reopening the
  column per hit.
- CDC tables are rebuilt from all active files on every maintenance catch-up:
  the builder filters delete tombstones after merge-on-read and writes one split
  covering the complete active snapshot (`cdc_visibility_complete = true` and
  the recorded `cdc_change_column`), which is the exact-cover proof for the
  index-only fast path. Automatic maintenance rebuilds only the touched
  `(partition, bucket)` shards, while each selected shard still reads all of its
  active files; explicit rebuilds cover every shard. An
  all-delete/zero-document CDC rebuild publishes a covered empty split so
  deferred maintenance stops rebuilding it and the fast path can return an
  empty result. Incremental delta splits are not used for CDC tables; legacy
  CDC indexes or splits built with another change column stay on verified
  reads until rebuilt.
- CDC maintenance isolates failures per configured text column and touched
  partition: it attempts the remaining work, then raises one aggregate error.
  A failed shard keeps its previous split and falls back to verification.
- A new index commit switches queries to the new split set; in-flight queries
  keep their resolved snapshot. The first open after a process restart pays
  download/unpack and reader preparation once if the local cache is absent.
- The builder streams merge-on-read rows into Tantivy. Strictly increasing unique
  primary keys skip per-document `delete_term`; when order is not proven or keys
  repeat, it falls back to the upsert path where the last occurrence wins.
- Old versions of a key may remain in older delta splits; exact verification
  filters stale candidates, but they can consume candidate budget, so compact
  after heavy updates.
- When the delta-to-base ratio exceeds `max_delta_ratio`, `auto` mode rebuilds
  from all active files of the shard. Old generation splits are removed only
  after the GC grace period and reader leases expire. Set `rebuild_mode="none"`
  to disable automatic compaction and run it yourself.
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
