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
| `q01` | 1,220 ms | 1,038 ms | 0.85x |
| `q03` | 1,088 ms | 1,283 ms | 1.18x |
| `q04` | 348 ms | 839 ms | 2.41x |
| `q05` | 886 ms | 1,359 ms | 1.53x |
| `q06` | 358 ms | 539 ms | 1.51x |
| `q10` | 862 ms | 1,838 ms | 2.13x |
| `q19` | 827 ms | 2,102 ms | 2.54x |

`q01` is the remaining worst case: it mixes `SUM`, `AVG` and `COUNT`, so the
analyzer keeps it on the row-state multi-aggregate view, and a refresh
recomputes every affected group from the state rows of that group.  With four
groups the delta touches all of them and the recompute reads essentially the
whole `lineitem` state.  It is still the shape a per-aggregate sum/count state
would fix.

`q06` keeps the same row-state layout (one global group), so its refresh is
linear in the source as well; it wins because the state columns are narrower
than the full scan and aggregation.

`q03`/`q05`/`q10` now beat the full recompute at this delta size.  That is the
effect of the index-cache fix below: before it, their keyed probes rebuilt the
per-file key index on every refresh, which dominated the run; with the index
reused, 1,000 changed keys are cheaper than a full `lineitem` scan.

`q04` (semi join) and `q19` (selective global aggregate) win the most: their
full recompute is expensive relative to the delta work.

### Where the refresh time goes

The SF1 `q03` refresh was profiled through the pk-locator index log.  One
refresh issued 152 key-index loads totalling 1.85 s of a 2.70 s statement (68%)
with **zero cache hits**: the persistent index key included the object-store
*allocation* id, and every refresh builds a new `SessionContext` (hence new
store instances), so the same file's index was rebuilt for each session — four
times per refresh in the traces.  A larger cache did not help (8 GiB showed the
same 152 rebuilds), while the SF10 2 GiB run rebuilt so much that `q03` fell to
0.08x.

The fix gives the persistent index a stable identity: the URL the store was
registered under (`store_cache_namespace_identified` in
`lakesoul-io/src/cache/store_namespace.rs`, passed from
`LookupSource::open`).  The same refresh then issues 49 loads (15 hits, 460 ms)
and takes 1.0 s; the remaining builds are files written by the refresh itself
(delta and epoch files), which are new by definition.

This is why every query above improved between the first measurement and this
table: the cost was index rebuilding, not keyed probing.

### Scale factor

`q06` (global aggregate) and `q03` (three-table join) at SF1 and SF10, with the
same 1,000-row delta per round (SF10 uses a 16 GiB cache):

| Query | SF1 | SF10 |
|---|---|---|
| `q06` | 1.51x (358 / 539 ms) | 1.61x (2,825 / 4,553 ms) |
| `q03` | 1.18x (1,088 / 1,283 ms) | 1.64x (4,599 / 7,530 ms) |

`q03` improves with scale: the keyed refresh stays at 4.6 s while the full
recompute grows to 7.5 s.  Before the index-cache fix below, the same SF10
refresh took 21.8 s (0.38x, or 83 s and 0.08x with the 2 GiB cache) because
every session rebuilt the per-file indexes.

`q06` barely moves.  Its row-state multi-aggregate view re-reads the state rows
of the affected groups, and with one global group that is the whole 60M-row
state: both sides grow with the table and the refresh wins only by scanning
narrower columns.  A per-aggregate sum/count state is what would make this
delta-proportional.

The full-recompute baseline at SF10 also uses the lookup cache path only for
its scan, so the comparison is not biased by the index fix: both targets read
the same source files, and only the incremental side performs keyed probes.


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
