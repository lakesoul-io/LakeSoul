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

The checked-in set is the first benchmark tranche:

| Query | Shape | Analyzer result |
|---|---|---|
| `q01` | single-table aggregate | `incremental` |
| `q03` | 3-table join + aggregate | `derived` (join materialized) |
| `q04` | semi join + aggregate | `derived` (join materialized) |
| `q05` | 6-table join + aggregate | `derived` (join materialized) |
| `q06` | single-table global aggregate | `incremental` |
| `q07` | derived table + 6-table join + aggregate | `derived` (executor rejects, see below) |
| `q09` | derived table + 6-table join + aggregate | `derived` (executor rejects, see below) |
| `q10` | 4-table join + aggregate | `derived` (join materialized) |
| `q12` | 2-table join + conditional aggregate | `derived` (executor rejects, see below) |
| `q14` | 2-table join + conditional aggregate + division | `derived` (executor rejects, see below) |
| `q16` | 2-table join + `COUNT(DISTINCT)` + anti join | `derived` (executor rejects, see below) |
| `q19` | 2-table join + `OR` filter + global aggregate | `derived` (join materialized) |

`derived` means the analyzer asks the executor to materialize an internal
derived view (a keyed join or projection) and re-analyze the outer statement.
The executor does this automatically; it is still incremental maintenance, not
a Tier-2 full recompute.

The remaining TPC-H queries are outside the first tranche because they need
correlated scalar subqueries in `WHERE`/`HAVING`, aggregate subqueries in
`IN`, or nested subqueries (`q02`, `q11`, `q15`, `q17`, `q18`, `q20`, `q22`).
`q08` needs the same decimal cast and can be added after verification; `q13`
and `q21` are candidate additions once the derived-view path is exercised.

## First end-to-end results

`postgres-lakesoul/tests/contracts/tpch_ivm_bench.rs` is the manual PG-wire
harness. It materializes the TPC-H fixture, creates an incremental and a full
target per query, applies the same delta to both, and checks the two targets
with `EXCEPT ALL`.

Run it with the local disk cache enabled:

```sh
LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified' \
LAKESOUL_PG_USERNAME=lakesoul_test LAKESOUL_PG_PASSWORD=lakesoul_test \
LAKESOUL_TPCH_SCALE=1 LAKESOUL_TPCH_CACHE=1 \
LAKESOUL_TPCH_IVM_ROUNDS=3 LAKESOUL_TPCH_IVM_WARMUP=1 \
LAKESOUL_TPCH_IVM_CHANGE_ROWS=1000 \
cargo test --profile test-fast -p postgres-lakesoul --test contracts \
    tpch_ivm_refresh_benchmark -- --ignored --nocapture
```

`LAKESOUL_TPCH_CACHE=1` starts the server with `LAKESOUL_CACHE` on a
per-run temporary directory (`LAKESOUL_TPCH_CACHE_SIZE` sets its size, default
`2GiB`; SF10 needs `16GiB` to keep the per-file key indexes resident).  The cache is not optional for a meaningful IVM
number: the persistent primary-key lookup keeps its per-file index in that
cache, and without it every keyed probe falls back to a full state-table scan.
In that fallback the derived join re-reads the whole source per refresh: an
uncached run of this harness took 9,471 ms for `q03` and 8,454 ms for `q01`,
so a run without the cache measures the fallback, not the keyed refresh.

Each query gets a delta that actually changes its result.  A fixed delta would
not do: a `lineitem` insert with `l_shipdate = 1995-06-01` misses the `q06`
ship-date window, so the incremental refresh would fold nothing and the
comparison would measure empty-refresh overhead instead of maintenance.  The
measured deltas are one `lineitem` insert per round (`q01`/`q06`: shipped 1994; `q03`: shipped after 1995-03-15; `q05`: 1994
ASIA-region orders whose supplier is in the customer's nation; `q10`: 1993 Q4
orders with `l_returnflag = 'R'`).  The full target receives the same statement
as the incremental one.  The harness also snapshots the target before every
round and fails when the delta left it unchanged, so a delta that misses the
query's filters cannot be measured as a fast refresh.

At SF1, `pk` layout, 1,000 changed rows per round, one warmup and three
measured rounds, on the local RustFS/PostgreSQL setup:

| Query | Incremental p50 | Full p50 | Speedup |
|---|---|---|---|
| `q01` | 5,098 ms | 1,289 ms | 0.25x |
| `q03` | 2,845 ms | 1,368 ms | 0.48x |
| `q04` | 4,669 ms | 470 ms | 0.10x |
| `q05` | 2,823 ms | 1,763 ms | 0.62x |
| `q06` | 454 ms | 560 ms | 1.23x |
| `q10` | 2,985 ms | 2,035 ms | 0.68x |
| `q19` | 562 ms | 997 ms | 1.78x |

`q01` is the expected worst case for incremental maintenance.  It mixes `SUM`,
`AVG` and `COUNT`, so the analyzer keeps it on the row-state multi-aggregate
view: the state holds one row per source row, and a refresh recomputes every
affected group from the state rows of that group.  With only four groups, 1,000
changed rows touch all of them and the recompute reads essentially the whole
`lineitem` state.  A sum/count state per aggregate (rather than per source row)
would make this delta-proportional; that is future work.

`q06` is the only single-table query that wins.  It is maintained as a
row-state multi-aggregate view (the `SELECT 1 AS id` wrapper makes the
projection computed), so a refresh re-reads the state rows of every affected
group; with one global group that is the whole state.  The refresh is therefore
still linear in the source, but it scans the narrow state columns instead of
the full `lineitem` scan and aggregation, which is where the 1.23x comes from.
A plain sum/count view (no computed projection) would be delta-proportional;
that is the aggregate-state work listed below.

`q03`/`q05`/`q10` are correct and materially faster than the uncached runs, but
they remain slower than one full recompute at this delta size.  Their derived
joins maintain a per-source join-key index and probe it once per changed key;
with 1,000 changed rows that costs more than a single pass over `lineitem`.
Their deltas are also small relative to the query filters, so the full
recompute is already selective.

`q04` is the worst shape: a semi join whose `EXISTS` predicate makes a refresh
recompute the affected order rows against `lineitem`, and the 1,000 new orders
plus their 1,000 new line items cost 4.7 s against a 470 ms full query.  It is
the clearest target for the semi-join maintenance path.

`q19` is the second query that wins (1.78x): a global aggregate over a highly
selective join, so its row state only holds the few `lineitem`/`part` matches
that pass the brand/container/size filters, and a refresh folds the 1,000 new
rows into that small state while the full recompute scans `lineitem`.

### Scale factor

The expectation that a larger table favors incremental maintenance does not
hold for the current implementation.  `q06` (global aggregate) and `q03`
(three-table join) at SF1 and SF10, with the same 1,000-row delta per round:

| Query | SF1 | SF10 |
|---|---|---|
| `q06` | 1.23x (454 / 560 ms) | 1.56x (3,022 / 4,713 ms) |
| `q03` | 0.48x (2,845 / 1,368 ms) | 0.38x (21,810 / 8,179 ms) |

`q06` improves only from 1.23x to 1.56x: its row-state multi-aggregate view
re-reads the state rows of the affected groups, and with one global group that
is the whole (60M-row) state.  Both sides grow with the table; the refresh wins
only because it scans narrower columns.

`q03` stays below 1x.  Its refresh grew 7.7x from SF1 to SF10 (2.8 s to 21.8 s)
while the delta stayed at 1,000 rows, so the keyed join path is still close to
linear in the source at this size; the full recompute grew 6x in the same
range.  The derived-join refresh is not yet a large-table strategy.

The SF10 numbers need a larger lookup cache: the per-file key indexes of a
60M-row source do not fit in the 2 GiB the SF1 runs use.  The first SF10 `q03`
run with 2 GiB took 83 s (0.08x); with 16 GiB
(`LAKESOUL_TPCH_CACHE_SIZE=16GiB`) it is 21.8 s.  The 2 GiB figure measures
index thrash, not the steady state.

The decimal cast matters: `SUM(CAST(price * (1 - discount) AS DECIMAL(18,2)))`
rounds each row before the sum.  The analyzer used to drop the cast and sum the
4-decimal products, which differed from the full query by 0.01 in 261 order
groups at SF1.  The analyzer now preserves a decimal cast and drops only the
planner's non-decimal numeric coercion.

### Queries that are not maintained end to end

The analyzer accepts the shape of every query in the set, but the executor
still has to materialize the derived steps.  Five queries fail that stage:

| Query | Error | Gap |
|---|---|---|
| `q07` | two `n_name` columns collide in the multi-join output; the aliased derived projection also makes the group keys nullable | multi-join output naming, nullable derived keys |
| `q09` | `GROUP BY expressions need an alias` for `extract(year ...)` | computed group key through a derived projection |
| `q12` | `a derived view does not expose the column l_orderkey` | derived join drops a source key the conditional aggregate needs |
| `q14` | `a derived view does not expose the column p_partkey`; the result type is `Float64`, not a decimal | same as `q12`, plus a division type |
| `q16` | `a lookup chain step must be an inner or left join` | derived anti-join step |

`q16` is the clearest case: `ps_suppkey NOT IN (SELECT ... FROM supplier ...)`
needs a derived anti-join, the statement becomes a Tier-2 fallback, and the
fallback's nullable `p_brand`/`p_type`/`p_size` cannot match a primary key that
forces `NOT NULL`, so even the fallback target is rejected.

These five are excluded from the measured set.  They are the next analyzer or
executor work items, and each error above names the missing piece.

## Coverage matrix

The coverage harness plans each statement, optimizes it, and asks
`analyze_select` whether the shape is maintainable. Run it from the repository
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

Current result: all 12 `ivm-definition` rows are `incremental` or `derived`.
`derived` is the analyzer's answer; the executor still has to materialize the
derived step.  Seven of the eleven non-`q16` queries are verified end to end
(`q01`, `q03`, `q04`, `q05`, `q06`, `q10`, `q19`); the other four fail at
materialization with the errors listed above.
