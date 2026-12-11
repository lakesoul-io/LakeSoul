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
| `q07` | derived table + 6-table join + aggregate | `derived` (join materialized) |
| `q09` | derived table + 6-table join + aggregate | `derived` (join materialized) |
| `q10` | 4-table join + aggregate | `derived` (join materialized) |
| `q12` | 2-table join + conditional aggregate | `derived` (join materialized) |
| `q14` | 2-table join + conditional aggregate + division | `derived` (join materialized) |
| `q16` | 2-table join + `COUNT(DISTINCT)` + anti join | `derived` (join + anti-join steps materialized) |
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
orders with `l_returnflag = 'R'`; `q07`: shipped 1995 between FRANCE and
GERMANY customer/supplier nations; `q09`: on a `%green%` part through its
partsupp; `q12`: `MAIL` mode with ship < commit < receipt in February 1994;
`q14`: on a `PROMO%` part shipped September 1995), except `q16`, which
inserts fresh complaint-free partsupps into a new brand/type/size group.
The full target receives the same statement
as the incremental one.  The harness also snapshots the target before every
round and fails when the delta left it unchanged, so a delta that misses the
query's filters cannot be measured as a fast refresh.

At SF1, `pk` layout, 1,000 changed rows per round, one warmup and three
measured rounds, on the local RustFS/PostgreSQL setup (same-machine variance
between runs is on the order of tens of percent; earlier runs of the first
seven queries measured 6.14x/1.22x/2.29x/1.29x/4.96x/2.53x/2.59x for
`q01`/`q03`/`q04`/`q05`/`q06`/`q10`/`q19`):

| Query | Incremental p50 | Full p50 | Speedup |
|---|---|---|---|
| `q01` | 133 ms | 1,051 ms | 7.90x |
| `q03` | 949 ms | 984 ms | 1.04x |
| `q04` | 329 ms | 848 ms | 2.58x |
| `q05` | 838 ms | 1,171 ms | 1.40x |
| `q06` | 104 ms | 531 ms | 5.10x |
| `q07` | 1,501 ms | 1,681 ms | 1.12x |
| `q09` | 622 ms | 1,874 ms | 3.01x |
| `q10` | 799 ms | 1,599 ms | 2.00x |
| `q12` | 402 ms | 1,664 ms | 4.14x |
| `q14` | 511 ms | 1,725 ms | 3.38x |
| `q16` | 743 ms | 249 ms | 0.34x |
| `q19` | 873 ms | 2,171 ms | 2.49x |

`q01` is now the best result, and it shows what the per-group accumulator
state buys.  It mixes four `SUM`s, three `AVG`s and a `COUNT`, so the analyzer
previously kept it on the row-state multi-aggregate view: the state held one
row per source row, and a refresh recomputed every affected group from that
group's rows — all four groups, every round.  The MV-as-state layout now
stores one accumulator row per group (each aggregate's sum and non-null
count, in the MV itself, bucketed by the group keys), so a refresh folds the
1,000-row delta into four state rows: 157 ms against a 964 ms full scan.

`q06` is a global aggregate behind a computed projection (`SELECT 1 AS id`),
which used to take the recompute path: a global group over the whole source
every round.  It now takes the same accumulator layout under a synthesized
constant group key, so its refresh folds the delta into the single state row
and stays flat in the table size (see the scale table below).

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

`q01` (four sums, three averages, one count), `q06` (global aggregate) and
`q03` (three-table join) at SF1 and SF10, with the same 1,000-row delta per
round (SF10 uses a 16 GiB cache):

| Query | SF1 | SF10 |
|---|---|---|
| `q01` | 6.14x (157 / 964 ms) | 71.05x (146 / 10,392 ms) |
| `q06` | 4.96x (102 / 504 ms) | 38.47x (116 / 4,478 ms) |
| `q03` | 1.22x (1,000 / 1,223 ms) | 1.64x (4,599 / 7,530 ms) |

`q01` is the scale proof for the accumulator state: its incremental refresh
is 146 ms at SF10 against 157 ms at SF1 — the table is ten times larger and
the refresh does not move, because it folds the delta into four state rows.
The full recompute grows from 964 ms to 10.4 s.

`q03` improves with scale as well: the keyed refresh stays at 4.6 s while the
full recompute grows to 7.5 s.  Before the index-cache fix below, the same
SF10 refresh took 21.8 s (0.38x, or 83 s and 0.08x with the 2 GiB cache)
because every session rebuilt the per-file indexes.

`q06` behaves like `q01` at scale: 116 ms at SF10 against 102 ms at SF1,
because the refresh folds 1,000 rows into the single accumulator row instead
of re-reading the state of its one global group (the whole source).  A global
aggregate over an empty source is still exactly one row (NULL sum, zero
count); the merge writes it as an insert with NULL measures rather than the
coalesced zero.

The full-recompute baseline at SF10 also uses the lookup cache path only for
its scan, so the comparison is not biased by the index fix: both targets read
the same source files, and only the incremental side performs keyed probes.


The decimal cast matters: `SUM(CAST(price * (1 - discount) AS DECIMAL(18,2)))`
rounds each row before the sum.  The analyzer used to drop the cast and sum the
4-decimal products, which differed from the full query by 0.01 in 261 order
groups at SF1.  The analyzer now preserves a decimal cast and drops only the
planner's non-decimal numeric coercion.

### The five formerly-unsupported queries

Materializing their derived steps needed five generic executor gaps closed:

- **Pair-join right keys** (`q12`, `q14`): a derived inner join materializes
  each key pair once under the left name, but the derived layer required
  every subplan field to be exposed, so the right name (`l_orderkey`,
  `p_partkey`) failed the check.  The mapping now aliases the right name to
  the left name's column (sound for inner joins, where matched keys are
  equal by construction).
- **Computed group-key aliases** (`q07`, `q09`): the optimizer substitutes a
  derived projection's `extract(year ...)` expression into the grouping key,
  leaving no alias above the aggregate.  The analyzer now recovers the
  alias from the aggregate's own output field (identifier-guarded) or a
  reverse hoisted lookup.
- **Strict key nullability** (`q07`, `q09`): `extract` over a `NOT NULL`
  date reported nullable, but group keys become primary keys.  Key fields
  now tighten nullability when every referenced column is non-nullable and
  the expression contains only strict constructs.
- **Colliding multi-join output names** (`q07`): two `nation` sources both
  carry `n_name`.  A derived multi-join now materializes the later collision
  under its qualified name and the rename matches qualified references, so
  `n1.n_name` and `n2.n_name` stay distinct instead of conflating.
- **Residual pair filters and anti-join steps** (`q07`, `q16`): Q7's
  `(FRANCE, GERMANY) OR (GERMANY, FRANCE)` nation pairing is neither a side
  filter nor a column comparison, so multi-join conjuncts that span sources
  now materialize as pair filters over the joined frame.  Q16's `NOT IN`
  over a join tree cuts its left side as a derived step, after which the
  existing semi/anti maintenance applies unchanged.

Two honest caveats in the numbers above:

- `q14` compares at 1e-10, not bit-exactly.  Its result is a `Float64`
  division: the maintained side divides `DECIMAL(28,2)` accumulator
  measures, the full scan divides `DECIMAL(38)` sums, and the last bits
  differ (`16.289894711091513` vs `...517` at SF0.1).  The sums are exact;
  only the division rounding differs, so the harness casts both sides to
  `DECIMAL(28,10)` for the comparison, as TPC-H itself tolerates.
- `q16` was slower incrementally at this delta size (0.34x at SF1, 0.93x at
  SF10) before a pair-index fix.  Profiled by chain step, the anti-join and
  distinct steps are flat in the table size; the pair-join step was not
  (423 ms at SF1, 1,754 ms at SF10), split between a full pair-index
  re-sync every refresh (410 ms at SF10) and join side-state delta
  application (~1,050 ms, mostly the first incremental round's cold
  indexes; the warm round's side-state work is ~125 ms).  The re-sync was a
  staleness-check artifact: it compared global latest partition
  timestamps, but the index is appended just *before* the output in the
  same refresh, so it always looked older and was judged stale after every
  successful refresh.  Mirror currency is now judged by epoch watermark
  (max `__ivm_epoch` over current rows, which a lagging mirror cannot
  reach).  At SF10 `q16` then measures 947 ms against 1,971 ms full
  (2.08x; the two measured rounds are 2,278 ms cold and 947 ms warm); at
  SF1 it remeasures at 682 ms (0.36x), where the full recompute is only
  242 ms.  `q12`/`q14`, the other pair-join derived steps, share the fix.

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

Current result: all 12 `ivm-definition` rows are `incremental` or `derived`,
and all twelve are verified end to end by the benchmark harness above
(`EXCEPT ALL` after bootstrap and every round; `q14` at 1e-10 tolerance, see
the results section).
