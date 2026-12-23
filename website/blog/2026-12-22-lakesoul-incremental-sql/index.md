# LakeSoul 4.0 Technical Deep Dive: Incremental SQL

**Run an ordinary `INSERT ... SELECT` as a continuously maintained statement, with broad operator coverage, atomic cursor commits, and TPC-H SF100 results.**

LakeSoul 4.0 is a new-generation lakehouse engine compatible with the PostgreSQL ecosystem. It brings data ingestion, incremental SQL, vector and full-text search, SQL execution, and permission management into one engine. See [Agents Need Their Own Lakehouse, Not a More Complex Data Stack](/blog/2026/11/23/lakesoul-4.0-agent-lakehouse) for the overall architecture and positioning; this post focuses on SQL incremental computation.

Derived tables in a warehouse are usually refreshed on a schedule: run the same aggregation, join, or window query over all source data, replace the result, and wait for the next round. When only a small fraction of rows changed, most of the computation is repeated work. As tables grow and queries gain joins, windows, and subqueries, full recomputation becomes the main cost of keeping a dashboard or downstream table current.

LakeSoul incremental SQL keeps the SQL surface unchanged. A regular `INSERT ... SELECT` builds the target on its first execution; later runs read only the source commits after the last cursor and write only rows that changed. The target remains an ordinary LakeSoul table. Two parts of the design matter most in production pipelines: the range of SQL operators that can be maintained incrementally, and cursor-based consistency across commits, retries, rebuilds, and concurrent writers.

<!-- truncate -->

## 1. One statement, not a new database object

LakeSoul does not introduce `CREATE MATERIALIZED VIEW`, stream tables, dynamic tables, or a separate refresh command. Incremental SQL is a regular `INSERT ... SELECT` over an ordinary table, enabled per connection:

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO daily_revenue (day, region, revenue)
SELECT date_trunc('day', o.ts) AS day,
       c.region,
       sum(o.amount) AS revenue
FROM orders o
JOIN customers c ON o.customer_id = c.id
GROUP BY 1, 2;
```

With the setting off, the same statement is a normal insert. `INSERT ... VALUES` is always a normal insert.

The target is an ordinary table with a primary key and a CDC change column:

```sql
CREATE TABLE daily_revenue (
  day     date not null,
  region  text not null,
  revenue numeric(20,4),
  "rowKinds" text,
  PRIMARY KEY (day, region)
) PARTITIONED BY (day)
  WITH (hash_bucket_num = 4, use_cdc = true);
```

The primary key identifies target rows. `rowKinds` and `use_cdc = true` let the engine write retractions for rows that disappear from the source. The target can still be read directly by SQL, BI tools, Python, Spark, Flink, and other engines, and partitions can be backfilled in batch or maintained incrementally.

LakeSoul has no built-in scheduler. Airflow, DolphinScheduler, cron, or the application decides when to run the statement; the engine computes the change and keeps the commit consistent. This differs from materialized views and streaming jobs: there is no extra view object, job state, or dedicated scheduler to maintain.

## 2. How a refresh runs

The flow of an incremental run:

```text
source commits ──► changelog window ──► query delta ──► target delta
                        │
                        └── cursor advances only after target commit
```

1. The engine starts from the target's last recorded cursor and reads the source commit window after it.
2. It folds the inserts, updates, and deletes in that window into the query and computes the rows that changed.
3. It commits the target delta and advances the cursor in the same step.
4. If the same run is retried, the engine recognizes the window as already consumed and skips the rows already written.

The first run bootstraps the target from the current source state. Later runs process only commits after the cursor. If the query definition changes, the target schema changes in a way the engine cannot reconcile, or the target loses its state, the next run rebuilds from the full source and publishes the result in a single atomic commit. The rebuild does not truncate the user-visible target first, so readers never see an empty table.

Cursor consistency shows up in several operational details:

- **Atomic commit and cursor advance.** The target commit and cursor advance succeed or fail together. A retry does not write the window twice, and a committed target cannot be followed by another consumption of the same window.
- **Ordered consumption and replay safety.** Every consumed source window is recorded in an epoch table keyed by the target. Replaying the same window skips the work already applied.
- **Partition awareness.** If the source is range-partitioned, a run reads only source partitions with new commits. The target also replaces only the partitions it owns; other partitions stay unchanged.
- **Concurrency control.** Two runs against the same target are serialized by a per-target lease; the second waits or fails. Writes committed by another engine in a partition owned by the run are detected before the run and again before its commit; the run fails instead of silently overwriting them. Compaction commits are allowed, and ordinary writes to other partitions can proceed concurrently.
- **Retention awareness.** A run needs the source history between its cursor and the present. Cleanup must be cursor-aware and keep the history from the slowest cursor forward. If history is missing, the run fails and the next run rebuilds from the current state.

Distributed execution follows the same contract. The coordinator resolves source windows, records epochs, and commits files; workers perform scans, lookups, and writes. Every worker must have IVM enabled and use the same protocol generation.

## 3. SQL operator coverage: aggregates, joins, windows, subqueries

The hard part of incremental maintenance is not a single-table projection; it is maintaining every operator in a complex query correctly. LakeSoul covers the shapes that appear in typical data pipelines:

| Category | Supported shapes | Notes |
| --- | --- | --- |
| Projection and filters | `SELECT` / `WHERE`, `DISTINCT`, `DISTINCT ON` | Filters may compare against an uncorrelated scalar subquery |
| Aggregates | `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `HAVING` | Includes `COUNT(DISTINCT)`, `SUM(DISTINCT)`, `STDDEV` / `VAR` / `MEDIAN` / `PERCENTILE`, `CORR` / `COVAR` / `REGR_*`, `STRING_AGG`, `ARRAY_AGG`, bitwise aggregates, and more |
| Grouping sets | `GROUPING SETS`, `ROLLUP`, `CUBE` | Expanded to their member sets; `SUM`, `COUNT`, and `AVG` keep the incremental layout, other combinations are recomputed per set |
| Windows and top-k | `ROW_NUMBER() OVER (PARTITION BY ...)`, top-k per partition, global `ORDER BY ... LIMIT k` | Maintained by recomputing affected partitions; ties at the boundary are broken by source primary keys |
| Joins | Inner equi-join, lookup `LEFT JOIN`, multi-way inner joins over 3–32 tables, left-deep join chains, `CROSS JOIN`, `LEFT` / `RIGHT` / `FULL` outer joins | Both sides are keyed; `IS NOT DISTINCT FROM` join keys are supported; a fact table can `LEFT JOIN` a foreign table as a dimension |
| Set operations | `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`, and their `ALL` variants | Supports deduplication and per-tuple match counts |
| Semi/anti and correlated queries | `[NOT] EXISTS`, `IN`, `ANY`, `ALL`, correlated scalar aggregates in the select list, correlated scalar filters in `WHERE` | Subquery tables are watched for changes together with the main source |

Complex queries stay in one SQL statement. The example below combines a CTE, a join, a `ROW_NUMBER()` window, and a top-k filter:

```sql
INSERT INTO regional_top_orders (region, order_id, amount)
WITH paid AS (
  SELECT id, customer_id, amount
  FROM orders
  WHERE status = 'paid'
)
SELECT region, order_id, amount
FROM (
  SELECT c.region,
         p.id AS order_id,
         p.amount,
         row_number() OVER (
           PARTITION BY c.region
           ORDER BY p.amount DESC, p.id
         ) AS rn
  FROM paid p
  JOIN customers c ON p.customer_id = c.id
) ranked
WHERE rn <= 10;
```

The target `regional_top_orders` is a keyed CDC table with primary key `(region, order_id)`. The first run builds the top 10 orders by amount for each region. When new orders arrive, amounts change, or orders are deleted, re-running the same statement updates the affected regions and retracts rows that fall out of the top 10.

Parts that cannot be maintained independently, such as joins, semi/anti joins, and correlated scalar subqueries, are split during analysis into internal derived steps that the engine materializes and maintains incrementally. Users do not need to split the SQL or manage intermediate tables; internal state and derived-step tables are hidden from user SQL.

## 4. End-to-end example: from table DDL to refresh

Create the target with the `daily_revenue` DDL shown above, then run the first refresh:

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO daily_revenue (day, region, revenue)
SELECT date_trunc('day', o.ts) AS day,
       c.region,
       sum(o.amount) AS revenue
FROM orders o
JOIN customers c ON o.customer_id = c.id
GROUP BY 1, 2;
```

The first run computes the full current result over `orders` and `customers` and writes it to the target. After inserting new orders, changing amounts, deleting orders, or updating a customer's region, run the same `INSERT ... SELECT` again. The engine processes only commits after the cursor and updates only the affected `(day, region)` rows in the target.

Scheduling stays the same. Put the statement in Airflow, DolphinScheduler, cron, or an application and run it on schedule. Historical partitions can be backfilled in batch while new partitions are maintained incrementally. If the query definition changes, the next run rebuilds the target and publishes the new result atomically.

A foreign table can participate as a dimension, for example joining a remote customer table through FDW:

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO enriched_orders
SELECT o.id, o.amount, c.segment
FROM orders o
LEFT JOIN remote_customers c ON o.customer_id = c.id;
```

A foreign table is only supported as the right-side dimension of a `LEFT JOIN` and follows processing-time lookup semantics: the view refreshes when its keyed LakeSoul source changes, reading the foreign table's current content for the affected join keys. Changes in the foreign table alone do not trigger a refresh or retract existing rows; rebuild when a full reconciliation is needed.

## 5. Key optimizations for incremental performance

Whether an incremental refresh beats full recomputation depends on three things: reading only affected keys, reusing existing state, and avoiding plans that rescan data or add unnecessary shuffles. LakeSoul optimizes all three.

### 5.1 PK lookups for current and before images

An incremental refresh needs two views of the data: the new result after the change (current image) and the previous data needed to retract old results (before image). Scanning the source table or materialized output in full to get them would turn incremental maintenance back into a full scan.

Sources and internal state tables in LakeSoul are keyed. From the change window, the engine collects the affected keys and reads only the matching rows through primary-key lookup:

- **Current image.** When the fact or dimension side of a join changes, affected keys read the current source rows by key and combine them with the other side's current state. If the key is not the source primary key, the engine reads an internal state table keyed by the join key.
- **Before image.** Old results to retract are looked up by primary key in the MV or state table. The before image of a source table is read at the partition's window-start version, not at the current version, so partitions whose cursors advance at different speeds still read the state that belongs to the same window.
- **Storage layout aligned with lookup.** Keyed tables are hash-bucketed by primary key and sorted by key within each file. A batch of keys is sorted and merged against the per-file primary-key index, so only candidate files and data blocks are read. Internal Vortex tables default to 1024-row blocks with a row-level primary-key index cached locally for reuse by later refreshes. Parquet pages span too many rows for random key lookups to skip pages effectively, so the index is off by default there.

On a 10M-row star join, with the Vortex PK index the join step's state read at 1% change took about 0.4s, compared with 2.0–2.8s for the same full rebuild. The first refresh has to build the PK indexes; steady-state refreshes reuse them, which is a main reason for the cold/warm gap in the benchmarks.

### 5.2 Reusing the MV itself as state

Many incremental systems maintain a second internal state table for each materialized view. LakeSoul reuses the MV output as state whenever it is sufficient, avoiding an extra copy and an extra write.

For grouped `SUM`, `COUNT`, and `AVG`, the target table stores the group key along with accumulator columns such as `sum_v`, `count_v`, and non-null count. The next refresh reads the old values for affected groups, applies the delta's additions and retractions, and writes the new row. No separate state table is needed and the group does not have to be rescanned. For row-level projections, the target row's identity, values, and change kind already locate the old rows that need retraction.

Only when an operator's output columns cannot derive the next state does the engine create a compact internal state table. `MIN` / `MAX`, `COUNT(DISTINCT)`, semi/anti joins, and similar shapes use internal value-count or keyed state tables. They are hidden from user SQL and updated in the same epoch as the target. Both the MV itself and the internal state tables can serve as inputs to later refreshes or upstream derived views.

### 5.3 Planner optimizations

LakeSoul extends the DataFusion planner with rules for its keyed tables and update paths. They cover full queries and refresh plans:

- **Join ordering:** inner joins start from the smallest filtered table and grow along equi-join keys, instead of scanning and shuffling a large fact table before selective filters apply.
- **Broadcast joins:** a small build side within budget uses a broadcast hash join instead of repartitioning the large side.
- **Semi/anti join pushdown:** existence filters that depend on one side are pushed below inner joins or aggregates so rows are filtered before the join.
- **Existence-aggregate reuse:** when an outer aggregate sums the same measure over the same fact table that an `IN` / `EXISTS` subquery already aggregated, the rule reuses the subquery's sum and removes one fact-table scan.
- **Aggregate stage selection:** when the group keys are a prefix of a table's hash bucket columns, the plan uses one partitioned aggregate instead of a two-stage shuffle.
- **Memory budget in refresh sessions:** refreshes materialize derived state, so the hash-build budget is more conservative. A direct hash join over budget falls back to a spillable sort-merge join instead of running out of memory.
- **State initialization and frame reuse:** an empty join side state is initialized only when the other side changes, avoiding a full fact-table copy on the first refresh. Within one frame, keyed join deltas, old outputs, and lookup values used by multiple branches are materialized once instead of running the same key lookups repeatedly.

Together with PK lookup and state reuse, these rules keep the reads, writes, and shuffles of a refresh within the change window and affected keys.

## 6. Benchmark: TPC-H SF100

We ran 22 queries from a TPC-H-derived workload, applying 1,000 changed rows to the source per round and comparing the same query's warm incremental refresh against full recomputation. The environment was a release build on a single node with an 8-core / 50 GiB cgroup, 32 GiB cache, 8 hash buckets per keyed table, and 8 execution partitions.

![LakeSoul incremental SQL speedup on TPC-H SF100](lakesoul-4.0-tpch-sf100-ivm-speedup.png)

All 22 queries were faster, with speedups between 3.0× and 202.0× and an aggregate speedup of 21.92×. `q01` reached 202.0×, `q09` 138.8×, `q19` 135.5×, and `q17` 101.3×.

The cold first refresh in the benchmark builds per-file primary-key indexes and takes noticeably longer than steady state. The warm values in the chart are measured after that index build. The 22 queries cover single-table aggregates, multi-table joins, semi/anti joins, `HAVING`, CTEs, outer joins, scalar subqueries, and other shapes. This is a TPC-H-derived workload, not an audited TPC-H result. These numbers come from one representative release run, and repeated runs on the same machine can vary by tens of percent. Actual gain depends on the delta size, table size, query complexity, and cache state; a single query's speedup does not generalize to every workload.

## 7. When to use it and trying it locally

Incremental SQL fits continuously updated derived tables, expensive joins or aggregates, and pipelines already writing through LakeSoul. It does not replace a scheduler or restrict how the target is read. One-off transformations, append-only sources without keys, queries with RLS enabled, and shapes outside the supported list should use normal batch SQL or an explicit full-recompute fallback.

Local quick start:

```bash
docker run -d --name lakesoul-all-in-one \
  -p 5433:5433 \
  ghcr.io/lakesoul-io/lakesoul-all-in-one:latest

psql "postgresql://lakesoul:lakesoul@127.0.0.1:5433/default"
```

Further reading:

- [Incremental SQL overview](https://lakesoul-io.github.io/docs/engine/incremental-sql/overview)
- [Getting started](https://lakesoul-io.github.io/docs/engine/incremental-sql/getting-started)
- [Supported queries](https://lakesoul-io.github.io/docs/engine/incremental-sql/supported-queries)
- [Consistency and limits](https://lakesoul-io.github.io/docs/engine/incremental-sql/consistency-and-limits)
- [External tables as dimensions](https://lakesoul-io.github.io/docs/engine/incremental-sql/external-tables)
