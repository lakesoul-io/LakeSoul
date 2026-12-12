<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

# Compaction discovery: one full SQL for candidate files

## Background

The compaction coordinator in `lakesoul background_maintenance` works in two
logical stages per partition:

1. **Discovery** — compute the partition's current active file set: the `add`
   operations of every commit in the head snapshot that no later operation in
   the snapshot deletes. This includes files from previous compactions
   (`compactdirN`) and newer L0 files; level/bucket classification is not part
   of discovery.
2. **Execution** — group the files by bucket, apply the tiered policy
   (`bucket_has_work`, `plan_runs`), dispatch merges to workers and publish a
   `CompactCommit`.

Stage 2 is unchanged by this plan. Stage 1 today runs **per partition**:
`tick` calls `load_snapshot` for every head partition, which does a
`table_info` probe, a snapshot-commit join against the mirror, a replay over a
throwaway session, and a Rust row loop (`file_level`, `parse_bucket_id`,
`bucket_count`) — and only then does `bucket_has_work` discover that most
partitions have no work. The cost per tick is O(partitions × snapshot replay),
paid for idle partitions too.

## Phase 1 (this change): one plain SQL for all partitions

`CompactionCoordinator::scan_active_snapshots` runs a single DataFusion SQL
over the three mirror tables and returns one `LoadedSnapshot` per ready
partition that has at least one active file. Rust groups the result rows by
`(table_id, partition_desc)`, derives level/bucket per file, and hands each
snapshot to the existing execution tail (`prepare_task` → `plan_runs` →
worker runs → `publish_compacted_snapshot`).

```sql
WITH heads AS (          -- latest version per partition, joined to table_info
  SELECT h.*, t.table_namespace, …all table_info columns needed downstream…
  FROM (SELECT p.*, row_number() OVER (PARTITION BY table_id, partition_desc
                                         ORDER BY version DESC) AS r
        FROM <mirror>.partition_info p) h
  LEFT JOIN <mirror>.table_info t ON t.table_id = h.table_id
  WHERE h.r = 1 [<exclude filters, same NULL semantics as scan_candidates>]
),
refs AS (                -- snapshot expansion WITH positions (new UDF)
  SELECT h.*, ref.commit_pos, ref.commit_id
  FROM heads h, unnest(mirror_snapshot_refs(h.snapshot)) AS ref
),
joined AS (              -- completeness of every referenced commit
  SELECT r.*, c.commit_id AS matched_commit_id, c.committed, c.file_ops,
         c.timestamp AS commit_ts, (t.table_id IS NULL) AS table_missing
  FROM refs r
  LEFT JOIN <mirror>.data_commit_info c
    ON c.table_id = r.table_id AND c.partition_desc = r.partition_desc
   AND c.commit_id = r.commit_id
),
readiness AS (           -- per-partition verdicts, replacing load_snapshot checks
  SELECT table_id, partition_desc,
         count(*) AS ref_rows,
         count(DISTINCT commit_id) AS distinct_refs,
         count(DISTINCT commit_pos) AS distinct_pos,
         sum(matched_commit_id IS NULL) AS missing,
         sum(matched_commit_id IS NOT NULL AND NOT coalesce(committed, false)) AS uncommitted,
         max(table_missing) AS table_missing
  FROM joined GROUP BY table_id, partition_desc
),
ready AS (SELECT j.* FROM joined j JOIN readiness d USING (table_id, partition_desc)
          WHERE d.missing = 0 AND d.uncommitted = 0 AND d.table_missing = 0
            AND d.ref_rows = d.distinct_refs AND d.ref_rows = d.distinct_pos),
expanded AS (SELECT r.*, unnest(mirror_file_ops(r.file_ops)) AS op FROM ready r),
ops AS (SELECT *, op.op_pos, op.path, op.file_op, op.size, op.file_exist_cols FROM expanded),
replayed AS (            -- identical replay to load_snapshot, partition-wide
  SELECT *, sum(CASE WHEN file_op = 'del' THEN 1 ELSE 0 END)
             OVER (PARTITION BY table_id, partition_desc, path
                   ORDER BY commit_pos, op_pos
                   ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS later_deletes
  FROM ops)
SELECT <head + table columns>, mirror_snapshot(snapshot) AS ids,
       path, size, file_exist_cols, commit_ts, commit_pos, op_pos
FROM replayed WHERE file_op = 'add' AND later_deletes = 0
```

Notes:

- **New UDF `mirror_snapshot_refs(json) -> List<Struct<commit_pos, commit_id>>`**,
  registered next to `mirror_snapshot`/`mirror_file_ops` in
  `register_mirror_functions`. Needed because DataFusion's `UNNEST` has no
  `WITH ORDINALITY`; replay order is snapshot position, not timestamp. It
  validates UUIDs exactly like `decode_ids`.
- **Readiness replaces the `load_snapshot` checks in SQL**: missing commit
  rows, `committed = false`, missing `table_info`, duplicate snapshot ids
  (`ref_rows ≠ distinct_refs`) and duplicate mirror commit rows
  (`ref_rows ≠ distinct_pos`, join fan-out). Partitions failing any check are
  excluded from the result — the same partitions `load_snapshot` calls
  `NotReady`.
- **Only committed snapshot commits are decoded**: `mirror_file_ops` runs
  after the readiness filter, so an uncommitted commit carrying invalid JSON
  cannot fail the query (matching `load_snapshot`, which also only replays
  committed commits). A *committed* commit with invalid ops still fails the
  whole query; see fallback below.
- **Rust side per partition**: build `TableInfo`/`PartitionInfo` from the
  first row of each group (all rows of a group carry the same head/table
  columns; snapshot ids are decoded once per partition from the
  `mirror_snapshot` list column), sort files by `(commit_pos, op_pos)`, then
  apply the existing stable descending-level sort. Level (`file_level`) and
  bucket (`parse_bucket_id`, `bucket_count` validation) stay in Rust with
  their current semantics, including the error text. A partition whose files
  fail bucket/level validation is skipped with a warning and counter,
  mirroring today's per-partition error handling inside `tick`.
- **Empty partitions disappear.** A ready partition with zero active files
  produces no rows and is not visited — previously it cost a full
  `load_snapshot` to end in `no_work`. `lakesoul_compaction_candidates_total`
  now counts partitions with active files that enter the tick loop; the
  per-outcome partition counter and the tick cursor (rotate by
  `(table_id, partition_desc)`) keep their meaning over that set.
- **Fallback**: `tick` runs the legacy path (`scan_candidates` +
  per-partition `load_snapshot`) when `scan_active_snapshots` errors, and
  logs the failure with a counter. The shared execution tail is factored into
  `compact_loaded`, so both paths publish identically and the legacy path
  stays as the safety net while the SQL path beds in. The fallback is removed
  once the SQL path has soaked (tracked as follow-up work, not now).

Out of scope for phase 1: grouping rows into snapshots currently materializes
all active files of all partitions in a `BTreeMap` before the tick loop.
Snapshot lengths are bounded by the commits since the last
compaction/update commit, and active files are the live working set;
streaming the scan in `(table_id, partition_desc)` order is a follow-up if
memory becomes a concern.

## Phase 2 (implemented): IVM-maintained discovery

Implemented as a follow-up change on top of phase 1:

- `lakesoul-ivm` gained a fan-out view kind (one `unnest` of a list column or
  scalar-UDF call over one keyed source; MV identity is the parent PK plus
  `__ivm_pos`). Refresh diffs each changed parent's decoded element list
  against the children the MV already holds, so append-mostly snapshots cost
  one row per append. Every other `UNNEST` shape keeps the hard refusal.
- The coordinator bootstraps six views in the mirror namespace —
  `compaction_heads` (top-k over `partition_info`), `compaction_refs`
  (fan-out of `mirror_snapshot_refs`), `compaction_ops_raw` (fan-out of
  `mirror_file_ops` over committed commits), `compaction_ops` (row
  projection adding `is_del`), `compaction_ready` (readiness decomposed into
  anti-join + distinct-keys views, since an aggregate over the lookup join
  only routes to derived steps), and `compaction_active` (join + window +
  filter over derived steps). Each tick refreshes the chain from the active
  statement upstream-first and scans the views; snapshot-id duplication and
  missing table metadata are gated in Rust at scan time.
- Because the LakeSoul catalog hides IVM-internal tables, discovery plans
  against a plain session with mirror UDFs and every discovery table
  registered as a provider; a session factory hands out fresh clones of it
  for refresh/fallback planning.
- `--compaction-discovery ivm|sql` (default `ivm`). Fallback chain per tick:
  IVM → plain-SQL scan → legacy per-partition discovery, each failure
  counted (`lakesoul_compaction_discovery_fallback_total`).
- One IVM runtime bug fixed along the way: semi/anti refresh selected right
  columns with `col()`, which lowercases unquoted identifiers and loses the
  mixed-case `rowKinds` change column; it now uses `column_expr`.

The original phase-2 analysis follows for reference.

Replay cost is still O(all snapshot ops) per tick in phase 1. The
incremental form of the same SQL is obstructed by exactly one thing: the IVM
analyzer hard-rejects user `UNNEST` (`rust/lakesoul-ivm/src/sql.rs`,
`unnest_unsupported` — no `UnsupportedShape` attachment, so not even the
Tier-2 full-recompute fallback applies). The remaining shapes (DISTINCT ON
heads, keyed inner joins, window `SUM` with frames, readiness aggregates with
HAVING, MV-over-MV chain refresh) are all supported. Phase 2 therefore hinges
on either an IVM fan-out view kind (keyed parent → unnested child rows keyed
by parent PK + position, with child-set diffing on parent updates) or a
Rust-side delta maintainer for the expanded refs/ops tables, after which the
SQL above becomes an IVM view definition with only the unnest steps replaced
by references to the expanded tables. The SQL above is written so that the
phase-2 definition differs only in those two CTEs. Three probes must pass
before phase 2 starts: join→window→filter chaining in the analyzer, fan-out
sources feeding joins, and mirror-table changelog visibility for replicated
insert/update/delete deltas.
