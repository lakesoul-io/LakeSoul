# TPC-H-derived IVM workload

This directory holds the TPC-H-derived query set the IVM benchmark maintains.
The SQL is derived from
`rust/postgres-lakesoul/benchmark/workloads/tpch/queries/`; the data generator,
reference answers and strict comparison rules stay in that directory.

These are **TPC-H-derived queries, not an official or audited TPC-H result**.
The workload does not implement TPC-H's complete execution, refresh, reporting
or audit requirements.

## Deviations

1. **The final `ORDER BY` / `LIMIT` is applied at read time.** A materialized
   view stores the unordered result; the presentation order and row limit are
   applied when the view is queried. Without this, the IVM analyzer rejects a
   `Sort` without `LIMIT` (`projection over a sort`).
2. **Computed money expressions are cast to `DECIMAL(18,2)` before `SUM`.**
   `l_extendedprice * (1 - l_discount)` is `DECIMAL(38,4)` in DataFusion; the
   IVM decimal-accumulator guard rejects a `SUM` whose argument has no
   headroom. The cast keeps the TPC-H 2-decimal result scale and is the
   documented IVM-compatible form. `SUM(l_quantity)` and `SUM(l_extendedprice)`
   are already `DECIMAL(15,2)` and need no cast.

## Query set

The checked-in set is all 22 TPC-H-derived queries:

| Query | Shape | Analyzer result |
|---|---|---|
| `q01` | single-table aggregate | `incremental` |
| `q02` | 5-table join + correlated min-cost scalar subquery | `derived` (join + scalar steps materialized) |
| `q03` | 3-table join + aggregate | `derived` (join materialized) |
| `q04` | semi join + aggregate | `derived` (semi/anti join materialized) |
| `q05` | 6-table join + aggregate | `derived` (join materialized) |
| `q06` | single-table global aggregate | `incremental` |
| `q07` | derived table + 6-table join + aggregate | `derived` (join materialized) |
| `q09` | derived table + 6-table join + aggregate | `derived` (join materialized) |
| `q10` | 4-table join + aggregate | `derived` (join materialized) |
| `q12` | 2-table join + conditional aggregate | `derived` (join materialized) |
| `q14` | 2-table join + conditional aggregate + division | `derived` (join materialized) |
| `q16` | 2-table join + `COUNT(DISTINCT)` + anti join | `derived` (join + anti-join steps materialized) |
| `q19` | 2-table join + `OR` filter + global aggregate | `derived` (join with residual pair filter materialized) |
| `q08` | 4-table join + conditional aggregate + division | `derived` (join materialized) |
| `q11` | 3-table join + aggregate + `HAVING` scalar subquery | `derived` (join + lookup steps materialized) |
| `q13` | left join + aggregate + `count` distribution | `derived` (single-sided outer join + aggregate steps materialized) |
| `q15` | CTE aggregate + join + `= (SELECT max(...))` | `derived` (aggregate + join steps materialized) |
| `q17` | aggregate + correlated scalar subquery in `WHERE` | `derived` (semi/anti + scalar aggregate steps materialized) |
| `q18` | 3-table join + aggregate + `HAVING` quantity subquery | `derived` (join + semi steps materialized) |
| `q20` | `IN` over nested semi/scalar subqueries + join | `derived` (semi/anti + scalar aggregate steps materialized) |
| `q21` | 4-table join + `EXISTS`/`NOT EXISTS` + aggregate | `derived` (semi/anti steps materialized) |
| `q22` | aggregate + `IN` over a filtered aggregate | `derived` (filter/aggregate steps materialized) |

`derived` means the analyzer asks the executor to materialize an internal
derived view (a keyed join, semi/anti step or subquery aggregate) and
re-analyze the outer statement.  The executor does this automatically; every
step is maintained incrementally, not recomputed from scratch, and a view that
would fall back to Tier-2 recompute is rejected by the benchmark harness.

All 22 queries maintain genuinely incremental views.  Recent fixes closed the
remaining shape gaps without per-query IVM special cases:

- full `TableReference` schema prefixes survive derived-step renames and
  refresh-session relation registration (`q02`);
- inner joins accept generic disjunctive residual pair filters, and an
  ambiguous unqualified join-filter column resolves against the operand that
  has it (`q19`, `q21`);
- single-sided wide outer payloads are maintainable and semi/anti output
  mappings carry matched right keys back to left keys (`q13`);
- a correlated scalar subquery materializes its computed projection value
  (e.g. `0.2 * avg(l_quantity)`) rather than only the raw aggregate call (`q17`).

Target tables are created with `WITH (use_cdc = true,
lakesoul_cdc_change_column = 'rowKinds')`: the maintenance writer emits
tombstone (`rowKinds = 'delete'`) rows, and catalog scans only honor them
when the table declares the CDC column — without it a pure delete resurrects
as a regular row.  The harness DDL carries the option for exactly this
reason.

## Benchmark harness and protocol

`postgres-lakesoul/tests/contracts/tpch_ivm_bench.rs` is the manual PG-wire
harness.  It materializes the TPC-H fixture once, creates an incremental and
a full target per query, applies the same query-specific delta to the sources
for both targets, and verifies the two targets with `EXCEPT ALL`.

Run it in the **release** profile for timings; `test-fast` is for correctness
checks only.  On a shared local host the benchmark metadata connection uses a
role with `synchronous_commit = off`: PostgreSQL checkpoints and writeback on
the same disk as the local warehouse otherwise add hundreds of milliseconds to
each millisecond metadata commit during large state writes, masking the
query-maintenance timings.  Create the role once (durability of metadata
commits is not what this benchmark measures):

```sql
CREATE ROLE lakesoul_bench LOGIN SUPERUSER PASSWORD 'lakesoul_test';
ALTER ROLE lakesoul_bench SET synchronous_commit = off;
```

```sh
LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified' \
LAKESOUL_PG_USERNAME=lakesoul_bench LAKESOUL_PG_PASSWORD=lakesoul_test \
LAKESOUL_TPCH_SCALE=1 LAKESOUL_TPCH_CACHE=1 LAKESOUL_TPCH_CACHE_SIZE=4GiB \
DATAFUSION_EXECUTION_TARGET_PARTITIONS=8 \
LAKESOUL_MEMORY_LIMIT=16Gi LAKESOUL_VORTEX_DECODE_BUDGET=4Gi \
LAKESOUL_TPCH_IVM_CHANGE_ROWS=1000 \
LAKESOUL_TPCH_FIXTURE_DIR=/path/to/tpch-fixture \
cargo test --release -p postgres-lakesoul --test contracts \
    tpch_ivm_refresh_benchmark -- --ignored --nocapture
```

`LAKESOUL_TPCH_FIXTURE_DIR` is optional; omitting it keeps the original
single-run disposable warehouse behavior.  When set, the run prints
`tpch fixture manifest written` or `tpch fixture reused` / `tpch fixture reuse
proof` and, per query, `fixture reset: metadata_rows=... dropped_tables=...`.

Per query the harness runs:

1. **Bootstrap** the incremental target: create the CDC target and run
   `INSERT ... SELECT` once with `lakesoul.ivm.enabled = on` (timed
   separately).  Then build the full reference target with IVM off (an
   untimed full build) and verify both targets.  `ensure_incremental` reads
   the IVM metadata and fails the query if the target or any derived step is
   a Tier-2 fallback view, or if any benchmark table (target, full target,
   derived steps and internal state tables) has `hashBucketNum` other than 8.
2. **Incremental refreshes** (`LAKESOUL_TPCH_IVM_REFRESHES`, default 2):
   before each round the management connection applies the query's source
   delta to the same tables the full target reads, and asserts the incremental
   target result actually changed.  The measured refresh is
   `INSERT INTO <incremental target> SELECT ...` with IVM on.  Round 0 is
   **cold**: its first window also builds persistent per-file key indexes and
   spills where needed.  Round 1 (and later) is **warm steady-state** keyed
   maintenance; the results tables report both, and a single-round p50 is the
   warm value.
3. **Full recompute** once at the final source state: `DELETE` followed by
   `INSERT ... SELECT` into the full target with `lakesoul.ivm.enabled = off`,
   timed as one statement; the harness then verifies `EXCEPT ALL` between
   targets again.  `Speedup` in the tables is full recompute time divided by
   warm incremental time.

`DATAFUSION_EXECUTION_TARGET_PARTITIONS=8` is required for a parallel
single-node run: LakeSoul defaults a single-node session to
`datafusion.execution.target_partitions = 1`, which makes scans, aggregates
and joins single-partition; the server's `--worker-threads` flag only sizes
the Tokio pool.  Set it to the cgroup core count (8 here).  `LAKESOUL_TPCH_CACHE=1`
starts the server with `LAKESOUL_CACHE` on a
per-run temporary directory (`LAKESOUL_TPCH_CACHE_SIZE` sets its size; the
runs below use 4 GiB at SF1, 16 GiB at SF10 and 32 GiB at SF100).  The cache
is not optional for a meaningful IVM number: the persistent primary-key
lookup keeps its per-file index there, and without it every keyed probe falls
back to a full state-table scan.  Opened lookup handles are cached, and
concurrent builders of the same file/key index are coalesced, so parallel
lookup operators do not each scan and write a copy of the same index file.  Every keyed table in the run — the fixture
sources, incremental and full targets, derived steps and internal state
tables — uses `TPCH_HASH_BUCKETS=8` (`tests/support/tpch.rs`; the harness
passes `hash_bucket_num = 8` for both targets and verifies all tables).
`LAKESOUL_MEMORY_LIMIT` and `LAKESOUL_VORTEX_DECODE_BUDGET` are passed to the
server as `--memory-limit`/`--vortex-decode-budget`; the runs below use
16 GiB / 4 GiB.  SF100 additionally needs `LAKESOUL_IVM_WRITE_POOL_SIZE=8GB`
(its per-bucket writer sort windows use 10M rows / 1 GiB each) and eight
generator partitions (`fixture_generator_parts` in `tests/support/tpch.rs`),
and runs under a 50 GiB / 8-core cgroup (`systemd-run --user --scope -p
MemoryMax=50G -p MemorySwapMax=0 -p CPUQuota=800%`).  Fixture loading itself
takes roughly 20 minutes at SF100 because lineitem generation is dominated by
the Parquet writer, so repeated subsets can reuse one generated fixture:
`LAKESOUL_TPCH_FIXTURE_DIR=/path` persists the fixture namespace and warehouse
and writes `manifest.json` with the base `partition_info` versions and
`data_commit_info` commit set for every source table.  The first run in that
directory generates the fixture once; later runs verify and reuse it without
regenerating data.  Each benchmark query returns its source-table metadata to
that frozen base snapshot (deleting the delta commits from metadata) and drops
its target/derived/state/index tables and their warehouse directories before
the next query, so the delta rows of one query cannot leak into the next and
derived state does not accumulate across queries.  The temporary cache and
server log still live in a per-run temp directory.  Set
`LAKESOUL_TPCH_FIXTURE_DROP=1` on the final run (or remove the fixture
directory and its metadata namespace) to reclaim the persistent fixture.  Even
with per-query cleanup, run SF100 in bounded subsets such as
`LAKESOUL_TPCH_IVM_QUERIES=q14,q08,q13,q16` (or equivalent) so the server
process exits and releases cached file handles between groups.

Each query gets a delta that actually changes its result: a fixed lineitem
insert with `l_shipdate = 1995-06-01` would miss `q06`'s ship-date window, for
example.  The harness's `Delta` cases insert or update rows shaped to each
query's filters and join keys (1,000 changed rows per round where the shape
allows: lineitem rows for most queries, partsupp/part batches for `q16`/`q02`,
order/lineitem pairs for `q04`/`q21`, a qualifying part lineitem for `q17`,
and fresh Canada supplier/partsupp/lineitem rows for `q20`).  The same
statement is applied to the source tables read by both targets, and the
harness compares the two targets after every round.  Because the full target
receives the same query and delta, the speedup measures the maintenance
strategy rather than a different query.

## Release results

The tables below are from release-profile runs of the checked-in harness on a
single local node (PostgreSQL metadata with the benchmark role above, local
warehouse, 50 GiB / 8-core cgroup with `CPUQuota=800%`,
`DATAFUSION_EXECUTION_TARGET_PARTITIONS=8`, 16 GiB execution memory limit
and 4 GiB Vortex decode budget, all keyed tables with 8 hash buckets,
`LAKESOUL_TPCH_CACHE=1`, 1,000 changed rows per round, the default two
incremental refreshes and one full recompute per query).  The SF1 and SF10
tables report `Cold` (round 0, including first-window per-file index
construction), `Warm` (round 1, steady-state keyed maintenance), `Full` (one
full recompute at the final source state), and `Speedup` (`Full / Warm`).
(The harness also prints `incr_avg` across all rounds; `Speedup` is
deliberately not computed from that average because including the cold round
would understate the steady-state refresh advantage.)  At SF100 the retained
derived state for all 22 queries in one incremental sweep exceeds the local
disk budget, so the final release run below is the all-22 full-recompute path
(same query SQL with `lakesoul.ivm.enabled = off`, one persistent SF100
fixture, per-query target cleanup) on 8 cores; incremental refresh at SF100 is
available through the harness's bounded `LAKESOUL_TPCH_IVM_QUERIES` subsets.
Same-machine variance between runs is tens of percent; treat the numbers as
one representative release run at each scale rather than a precision
benchmark.  The three division queries use numeric comparison tolerances:
`q08` and `q17` 1e-4 (their displayed values are rounded to four decimals)
and `q14` 1e-10; parallel summation can move a value across a rounding
boundary by the last displayed digit.

### SF1 (release)

| Query | Cold refresh (round 0) | Warm refresh (round 1) | Full recompute | Speedup (full / warm) |
|---|---:|---:|---:|---:|
| `q01` | 296 ms | 87 ms | 242 ms | 2.79x |
| `q02` | 642 ms | 353 ms | 158 ms | 0.45x |
| `q03` | 228 ms | 172 ms | 138 ms | 0.80x |
| `q04` | 341 ms | 222 ms | 98 ms | 0.44x |
| `q05` | 241 ms | 220 ms | 151 ms | 0.69x |
| `q06` | 46 ms | 56 ms | 119 ms | 2.14x |
| `q07` | 259 ms | 826 ms | 224 ms | 0.27x |
| `q08` | 701 ms | 461 ms | 172 ms | 0.37x |
| `q09` | 451 ms | 362 ms | 285 ms | 0.79x |
| `q10` | 363 ms | 369 ms | 234 ms | 0.63x |
| `q11` | 320 ms | 325 ms | 54 ms | 0.17x |
| `q12` | 199 ms | 184 ms | 123 ms | 0.67x |
| `q13` | 447 ms | 271 ms | 82 ms | 0.30x |
| `q14` | 281 ms | 242 ms | 134 ms | 0.55x |
| `q15` | 330 ms | 307 ms | 130 ms | 0.42x |
| `q16` | 522 ms | 457 ms | 94 ms | 0.21x |
| `q17` | 383 ms | 705 ms | 168 ms | 0.24x |
| `q18` | 3.24 s | 524 ms | 152 ms | 0.29x |
| `q19` | 247 ms | 226 ms | 164 ms | 0.73x |
| `q20` | 480 ms | 364 ms | 160 ms | 0.44x |
| `q21` | 1.79 s | 478 ms | 276 ms | 0.58x |
| `q22` | 965 ms | 323 ms | 52 ms | 0.16x |

### SF10 (release, 16 GiB cache, 4 GB write pool)

The SF10 rows are retained from an earlier release run.  The later host-side
full-query optimizations are disabled when `lakesoul.ivm.enabled = on`, so
they do not change the refresh path, and the later refresh-session
optimizations (lazy join side-state materialization, join mirror epoch cache,
`HAVING` accumulator state and globally bounded `HAVING` lookup rescans) are
not reflected in this table either.  Rerun the harness with a persistent SF10
fixture to refresh these rows against the final source state.

| Query | Cold refresh (round 0) | Warm refresh (round 1) | Full recompute | Speedup (full / warm) |
|---|---:|---:|---:|---:|
| `q01` | 1.96 s | 62 ms | 1.85 s | 29.63x |
| `q02` | 1.89 s | 300 ms | 1.09 s | 3.62x |
| `q03` | 1.53 s | 1.06 s | 1.42 s | 1.35x |
| `q04` | 1.69 s | 241 ms | 986 ms | 4.09x |
| `q05` | 1.01 s | 941 ms | 3.09 s | 3.28x |
| `q06` | 49 ms | 57 ms | 725 ms | 12.77x |
| `q07` | 534 ms | 524 ms | 4.69 s | 8.94x |
| `q08` | 2.77 s | 2.48 s | 4.10 s | 1.65x |
| `q09` | 1.48 s | 345 ms | 5.58 s | 16.15x |
| `q10` | 646 ms | 553 ms | 1.80 s | 3.26x |
| `q11` | 825 ms | 643 ms | 677 ms | 1.05x |
| `q12` | 12.6 s | 351 ms | 1.08 s | 3.07x |
| `q13` | 1.80 s | 251 ms | 670 ms | 2.67x |
| `q14` | 16.2 s | 396 ms | 923 ms | 2.33x |
| `q15` | 262 ms | 273 ms | 1.69 s | 6.18x |
| `q16` | 1.95 s | 632 ms | 335 ms | 0.53x |
| `q17` | 1.89 s | 439 ms | 5.05 s | 11.50x |
| `q18` | 35.5 s | 2.59 s | 5.34 s | 2.06x |
| `q19` | 21.3 s | 240 ms | 1.40 s | 5.84x |
| `q20` | 2.46 s | 493 ms | 1.49 s | 3.02x |
| `q21` | 9.54 s | 694 ms | 7.24 s | 10.43x |
| `q22` | 1.19 s | 816 ms | 581 ms | 0.71x |

### SF100 (release, 32 GiB cache, 8 GB write pool, 8 buckets / 8 parts)

| Query | Full recompute | Rows |
|---|---:|---:|
| `q01` | 27.74 s | 4 |
| `q02` | 3.33 s | 47,107 |
| `q03` | 17.03 s | 1,131,041 |
| `q04` | 12.84 s | 5 |
| `q05` | 18.90 s | 5 |
| `q06` | 14.80 s | 1 |
| `q07` | 19.40 s | 4 |
| `q08` | 18.72 s | 2 |
| `q09` | 30.09 s | 175 |
| `q10` | 23.16 s | 3,884,218 |
| `q11` | 1.53 s | 92,698 |
| `q12` | 16.42 s | 2 |
| `q13` | 8.05 s | 45 |
| `q14` | 16.26 s | 1 |
| `q15` | 14.72 s | 1 |
| `q16` | 1.79 s | 27,840 |
| `q17` | 32.01 s | 1 |
| `q18` | 23.81 s | 6,398 |
| `q19` | 20.75 s | 1 |
| `q20` | 18.65 s | 17,971 |
| `q21` | 42.09 s | 39,950 |
| `q22` | 1.46 s | 7 |
| **Total** | **383.55 s** | |

### SF100 IVM refresh subset (release, 32 GiB cache, 8 GB write pool, 8 buckets / 8 parts)

The full 22-query incremental sweep is not run in one bounded release job at
SF100: materializing every query's derived join/semi-join state and running
all bootstrap and reference-target builds takes far longer and writes much
more temporary state than the SF1/SF10 sweeps.  The table below is a bounded
`LAKESOUL_TPCH_IVM_QUERIES` subset run with the same persistent SF100
fixture, 1,000 changed rows per round, two incremental refreshes and one full
recompute per query, and per-query cleanup.  Every query passed `EXCEPT ALL`,
the no-Tier-2-fallback check and the `hashBucketNum = 8` check for every
target/derived/state table.  The `Full recompute` column is the harness's
in-round full recompute and matches the all-22 SF100 full table above within
run-to-run variance.

| Query | Bootstrap | Cold refresh (round 0) | Warm refresh (round 1) | Full recompute | Speedup (full / warm) |
|---|---:|---:|---:|---:|---:|
| `q01` | 34.17 s | 20.71 s | 171 ms | 26.68 s | 155.90x |
| `q02` | 120.76 s | 19.39 s | 410 ms | 3.16 s | 7.70x |
| `q03` | 103.75 s | 7.40 s | 1.26 s | 17.28 s | 13.67x |
| `q04` | 160.83 s | 384.60 s | 434 ms | 13.81 s | 31.79x |
| `q06` | 25.20 s | 90 ms | 83 ms | 14.94 s | 180.14x |
| `q11` | 34.77 s | 7.99 s | 3.19 s | 1.72 s | 0.54x |
| `q15` | 25.73 s | 666 ms | 588 ms | 15.52 s | 26.40x |
| `q16` | 72.40 s | 20.41 s | 3.20 s | 1.71 s | 0.53x |
| `q19` | 756.65 s | 856 ms | 368 ms | 20.89 s | 56.82x |
| `q22` | 53.64 s | 11.84 s | 5.18 s | 1.43 s | 0.28x |

The subset spans simple/global aggregates (`q01`, `q06`), derived joins and
multi-aggregates (`q02`, `q03`, `q15`, `q16`, `q19`), a semi-join aggregate
(`q04`), a global `HAVING` lookup (`q11`) and a row view with a scalar
subquery (`q22`).  The heavy derived-state bootstraps (`q18`, `q21`) were not
completed in the bounded SF100 attempt; `q10` also hit the 16 GiB execution
memory limit during incremental bootstrap (`ResourcesExhausted` in
non-spillable hash-join inputs while materializing its derived join state).

## Results discussion

The final SF100 all-22 full-recompute run totals **383.55 s** (6 min 23.5 s),
down from 950.80 s for the first all-22 SF100 release run (-59.7%) and from
451.20 s before the final q18/q21 optimization round (-15.0%).  Every query's
row count matches the baseline run, and the run completed with no OOM or
server errors under the 50 GiB / 8-core cgroup, 16 GiB execution memory
limit, 4 GiB Vortex decode budget, and 8 hash buckets per keyed table.

The final round added generic planner and execution mechanisms rather than
query-specific branches:

- **Join ordering (`JoinReorderRule`)**: inner-join trees are reordered from
  the smallest filtered leaf along equi-join edges where at least one side is
  a primary key.  Plans with an edge between two non-key columns (for example
  TPC-H Q05's supplier/customer nation-key equality) keep their original
  order, avoiding many-to-many intermediates; this rule also cut Q07 and Q11
  full recompute time.
- **Broadcast hash joins (`LakeSoulJoinRule`)**: small reduced build sides
  (including the preserved side of semi/anti joins) run as `CollectLeft` hash
  joins within a bounded broadcast budget, avoiding large hash repartitions
  of fact tables (Q18, Q21, Q05, and other star/chain joins).
- **Aggregate stage selection (`LakeSoulAggregateStageRule`)**: when a grouped
  aggregate keys are a strict prefix of a LakeSoul table's composite hash
  bucket columns, the query uses a single `SinglePartitioned` aggregate after
  one hash repartition instead of a poorly reducing partial aggregate and a
  second shuffle (Q18).
- **Existence-aggregate reuse (`AggregateJoinReuseRule`)**: when an outer
  aggregate sums the same measure over the same key as the grouped aggregate
  behind an `IN`/existence filter, the subquery's sum is carried through the
  preserved side and the outer fact scan/join is removed (Q18: 50.14 s to
  23.81 s, -52.5%).
- **Semi/anti pushdown and join sizing**: `SemiAntiJoinPushdownRule` pushes
  filterless existence joins through inner joins and pushes existence keys
  below grouped aggregates, while improved projected-byte join estimates and
  the memory-pool hash build budget keep large joins on the correct side
  (Q17, Q21: 57.37 s to 42.09 s, -26.6%).

The refresh-session work in this round also removed refresh-path full scans
that the host-side planner rewrites do not affect:

- **Lazy join side-state seeding**: an empty join side state is now seeded
  from its full source only when the opposite side changes in the window; a
  side that is never probed no longer copies its full fact table.  At SF1
  cold round 0, `q12` went from 1.27 s to 156–199 ms, `q14` from 1.51 s to
  217–281 ms and `q19` from 1.90 s to 165–247 ms.
- **Join mirror epoch cache**: the `max_table_epoch` staleness check for a
  join pair index/output mirror used to scan both tables in full on every
  refresh.  The runtime now caches verified mirror/output partition-version
  pairs and falls back to the scan only on a version change or cache miss.
- **`HAVING` accumulator state**: `SUM`/`COUNT` views with `HAVING` keep every
  group's accumulator in a keyed auxiliary state (`sum_count_state`), update
  only the affected groups, and project the changed groups passing `HAVING`
  into the MV; `q18` no longer rescans the full `lineitem` source and MV on
  every refresh.  At SF1 its warm refresh dropped from 548 ms to 410–524 ms
  with no full scans.
- **Global `HAVING` lookup reuse**: for a decreasing global lookup over the
  same derived source, the lookup aggregate is evaluated once, registered as
  a precomputed one-row lookup, and the source re-read is restricted to the
  delta and existing-MV groups through the recomputed index.  At SF1 `q11`
  warm refresh scans dropped from 356k rows to ~46k rows.
- **Join side-state delta fixes**: side-state delta updates now route source
  primary-key lookups with `effective_bucket_columns()` (fixture tables carry
  no explicit bucket-column property) and warm the source PK index during the
  cold side-state sync window.  This cut SF100 `q16` warm refresh from 83.0 s
  in the first measurement to 3.20 s (and from 33.0 s after the routing fix to
  3.20 s after the cold-index warmup).

The SF100 bounded subset shows the expected split: aggregate/join queries
with affected-key maintenance (`q01`, `q02`, `q03`, `q04`, `q06`, `q15`,
`q19`) reach 7.7x–180x speedup over the full recompute, while `q11` (still
rescanning its global lookup table once per refresh) and `q22` (a row view
whose scalar-subquery change re-evaluates the scalar input and MV) remain
slower than full recompute at SF100.  Materializing large derived join states
also explains the long SF100 bootstrap times (`q19` 12.6 min) and why the
all-22 IVM sweep stays a bounded-subset evaluation.

The SF1 all-22 release harness was rerun on the final source state and
passed the full correctness protocol (`EXCEPT ALL` after bootstrap and every
refresh, no Tier-2 fallback, and bucket checks); the SF100 table above was
produced with the same checked-in query SQL and persistent-fixture protocol.


## Coverage matrix

The coverage harness plans each statement, optimizes it, and asks
`analyze_select` whether the shape is maintainable.  Run it from the repository
root:

```sh
cargo run -p lakesoul-ivm --example ivm_tpch_coverage
```

The matrix has four columns:

- `as-written`: the checked-in TPC-H query, including its final
  `ORDER BY`/`LIMIT`.
- `mv-definition`: the same query with the top-level `ORDER BY`/`LIMIT`
  removed, but without the decimal casts.
- `ivm-definition`: the checked-in IVM query in this directory.
- `Detail`: the analyzer's first-line reason when the shape is not directly
  maintainable.

Current result: all 22 `ivm-definition` rows are `incremental` or `derived`,
and all 22 are verified end to end by the release benchmark harness
(`EXCEPT ALL` after bootstrap and every refresh), with no Tier-2 fallback
views.  The benchmark tables above cover SF1, SF10 and SF100; the same 22
queries also pass the correctness check at SF0.1.