---
sidebar_position: 7
sidebar_label: DELETE and TRUNCATE
---

# DELETE and TRUNCATE

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`DELETE` and `TRUNCATE` publish new metadata versions. They never delete an
object synchronously: the old commits and files stay in place, so a pinned
snapshot can still read the pre-delete relation, and GC reclaims unreferenced
objects later.

## DELETE

```sql
DELETE FROM orders WHERE id = 42;
DELETE FROM events WHERE day = '2026-01-01';
DELETE FROM orders WHERE id = 42 RETURNING id, amount;
```

How the rows are removed depends on the table:

| Table | Representation |
| --- | --- |
| CDC table with a primary key | A tombstone row: the change column becomes `'delete'` |
| Ordinary primary-key table, without `RETURNING` or applicable row policies | The affected partitions are rewritten without the matching rows |
| Other non-CDC deletes, partition-only predicate | An empty snapshot for the matching partitions |
| Other non-CDC deletes, other predicates | The affected partitions are rewritten without the matching rows |
| `appendOnly` table | Refused with `0A000` |
| CDC table without a primary key | Refused with `0A000` |

The non-CDC rewrite writes the current merge-on-read relation to new files and
replaces the affected partitions with one `UpdateCommit`. The cost is the size
of those partitions, not the number of deleted rows. On the other non-CDC
path, a partition-only predicate (`day = ...`, `part IN (...)`) avoids the
rewrite.

A CDC tombstone is a rebaseable merge commit, so a compatible concurrent write
folds into the new partition snapshot instead of returning `40001`; an
intervening update/delete rewrite still conflicts. CDC `UPDATE` uses the same
path: it writes a tombstone for the old key and a new row version in one
commit.

`DELETE ... RETURNING` returns the deleted rows. The result is collected before
the metadata commit and is subject to the server's result limits.

With `--rbac`, `DELETE` applies the table's `DELETE` row policies and, when the
statement has a `WHERE` or `RETURNING`, its `SELECT` policies. Columns read by
the predicate need column-level `SELECT`; `DELETE` itself has no column form.
See [Row-level security and column privileges](row-level-security.md).

### Boundaries

- `DELETE ... USING`, `ORDER BY`, `LIMIT` and multi-table deletes are refused
  with `0A000` (Phase 1).
- On an ordinary primary-key table without applicable row policies, `DELETE`
  without `RETURNING` can run in an explicit transaction. Later statements
  in the block see its deletions; peers see them only after `COMMIT`.
  Other non-CDC rewrites are still refused inside a block. CDC tombstones
  can also be staged inside a block.
- The transactional primary-key path supports predicate subqueries with
  `IN`, uncorrelated `NOT IN`, `EXISTS`, and `NOT EXISTS`. An `IN` or `NOT IN`
  subquery must be a top-level `AND` condition of its `WHERE`. One nested in
  another expression, such as `OR`, returns `0A000`, and so does a correlated
  `NOT IN`. Quantified comparisons with a subquery are not supported:
  `> ALL (SELECT ...)` returns `0A000`, and `= ANY (SELECT ...)` fails during
  planning with `XX000`. Use `IN` in place of `= ANY`.
- In a multi-statement simple-query message, `DELETE` follows the rules of an
  explicit block and commits or rolls back with the whole message; `TRUNCATE` is
  refused there.
- The target may not be a foreign table, an external-file table, a subscription
  target or an IVM internal table.

## TRUNCATE

```sql
TRUNCATE TABLE orders;
TRUNCATE TABLE orders PARTITION (day = '2026-01-01');
TRUNCATE TABLE orders, order_items;            -- one metadata transaction
TRUNCATE TABLE IF EXISTS staging;              -- missing table: success
```

`TRUNCATE` publishes an empty snapshot for every selected partition. The
partition version advances and its so-far-visible commits are no longer in the
snapshot; the commit history and files remain available to time travel and are
removed by GC after the retention window.

- `PARTITION (...)` accepts `column = value` terms and must name every range
  partition column. It is a LakeSoul extension, not PostgreSQL syntax.
- Multiple tables are published in one metadata transaction: either every
  selected partition is cleared or none is.
- `ONLY`, `CASCADE` and `RESTART IDENTITY` are accepted as no-ops (`NOTICE` is
  not emitted): LakeSoul has no inheritance, foreign keys or sequences.
- A missing table is `42P01` unless `IF EXISTS` is given.
- With `--rbac`, `TRUNCATE` requires table-level write access; a column-only
  grant is not enough. Row policies do not apply, matching PostgreSQL.

`TRUNCATE` is refused inside an explicit transaction block.

## Time travel, indexes and GC

- Old files are not removed by these statements. A pinned snapshot still reads
  the pre-delete relation; the clean service removes files that no snapshot or
  tag pins after the retention window.
- The vector and text search paths compare a shard's indexed files with the
  current active files. A DELETE/TRUNCATE changes that set, so a stale shard is
  rejected and the query falls back to the exact scan. The default rerank mode
  therefore never returns a deleted row.
- After a non-CDC DELETE rewrite, the server rebuilds pending vector/text index
  shards for the rewritten files. A failed build is logged and leaves the
  search path on the exact fallback; the data is already published.
