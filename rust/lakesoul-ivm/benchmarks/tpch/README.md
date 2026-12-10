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
| `q07` | derived table + 6-table join + aggregate | `derived` (subquery materialized) |
| `q09` | derived table + 6-table join + aggregate | `derived` (subquery materialized) |
| `q10` | 4-table join + aggregate | `derived` (join materialized) |
| `q12` | 2-table join + conditional aggregate | `derived` (join materialized) |
| `q14` | 2-table join + conditional aggregate + division | `derived` (projection materialized) |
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
per-run temporary directory.  The cache is not optional for a meaningful IVM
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
| `q06` | 454 ms | 560 ms | 1.23x |
| `q03` | 2,845 ms | 1,368 ms | 0.48x |
| `q05` | 2,823 ms | 1,763 ms | 0.62x |
| `q10` | 2,985 ms | 2,035 ms | 0.68x |

`q01` is the expected worst case for incremental maintenance.  It mixes `SUM`,
`AVG` and `COUNT`, so the analyzer keeps it on the row-state multi-aggregate
view: the state holds one row per source row, and a refresh recomputes every
affected group from the state rows of that group.  With only four groups, 1,000
changed rows touch all of them and the recompute reads essentially the whole
`lineitem` state.  A sum/count state per aggregate (rather than per source row)
would make this delta-proportional; that is future work.

`q06` is the only query that wins.  It has a single global aggregate, the delta
passes its ship-date/discount/quantity filters, and the full recompute has to
scan the 6M-row `lineitem` table while the incremental refresh folds 1,000
rows.  The margin is small (1.23x) because the projected columns are narrow and
the scan is cheap.

`q03`/`q05`/`q10` are correct and materially faster than the uncached runs, but
they remain slower than one full recompute at this delta size.  Their derived
joins maintain a per-source join-key index and probe it once per changed key;
with 1,000 changed rows that costs more than a single pass over `lineitem`.
Their deltas are also small relative to the query filters, so the full
recompute is already selective.

The decimal cast matters: `SUM(CAST(price * (1 - discount) AS DECIMAL(18,2)))`
rounds each row before the sum.  The analyzer used to drop the cast and sum the
4-decimal products, which differed from the full query by 0.01 in 261 order
groups at SF1.  The analyzer now preserves a decimal cast and drops only the
planner's non-decimal numeric coercion.

### `q16` is not maintained end to end

`q16`'s `ps_suppkey NOT IN (SELECT ... FROM supplier ...)` needs the executor
to materialize a derived anti-join step, and `materialize_derived` only accepts
inner and left joins:

```text
a lookup chain step must be an inner or left join
```

The statement therefore becomes a Tier-2 fallback, and the grouped
`p_brand`/`p_type`/`p_size` are nullable in the fallback schema while a target
primary key forces `NOT NULL`, so a keyed target is rejected as well.  `q16` is
excluded from the measured set; it is the first shape to add when a derived
anti join is supported.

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
derived step.  `q16` is the first case where it cannot, so its end-to-end
result is a Tier-2 fallback.  The five measured queries above are the
end-to-end verified subset.
