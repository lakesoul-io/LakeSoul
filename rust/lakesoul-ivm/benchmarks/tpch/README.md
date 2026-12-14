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

The checked-in set is all 22 queries, in two tranches:

| Query | Shape | Analyzer result |
|---|---|---|
| `q01` | single-table aggregate | `incremental` |
| `q02` | 5-table join + correlated min-cost scalar subquery | `derived` (join + scalar steps materialized) |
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
| `q08` | 4-table join + conditional aggregate + division | `derived` (join materialized) |
| `q11` | 3-table join + aggregate + `HAVING` scalar subquery | `derived` (join + lookup steps materialized) |
| `q13` | left join + aggregate + `count` distribution | `derived` (join materialized) |
| `q15` | CTE aggregate + join + `= (SELECT max(...))` | `derived` (aggregate + join steps materialized) |
| `q17` | aggregate + correlated scalar subquery in `WHERE` | `derived` (scalar step materialized) |
| `q18` | 3-table join + aggregate + `HAVING` quantity subquery | `derived` (join + semi steps materialized) |
| `q20` | `IN` over nested semi/scalar subqueries + join | `derived` (semi/scalar steps materialized) |
| `q21` | 4-table join + `EXISTS`/`NOT EXISTS` + aggregate | `derived` (semi/anti steps materialized) |
| `q22` | aggregate + `IN` over a filtered aggregate | `derived` (filter/aggregate steps materialized) |

`derived` means the analyzer asks the executor to materialize an internal
derived view (a keyed join or projection) and re-analyze the outer statement.
The executor does this automatically; it is still incremental maintenance, not
a Tier-2 full recompute.

The second tranche (`q08`, `q11`, `q13`, `q15`, `q17`, `q18`, `q20`, `q21`,
`q22`) exercises the scalar-subquery derived steps: the analyzer
materializes the subquery's aggregate as its own view and joins its result
back, for correlated scalars in `WHERE`/`HAVING`, `IN` membership, and
`EXISTS`/`NOT EXISTS` alike.  `q02` (correlated minimum in the filter)
joined the set after the CDC-target fix below: its earlier "phantom row"
divergence was the same missing `use_cdc` declaration — stale winner rows
resurrected in both targets (the incremental sink's tombstones and the full
target's `DELETE` markers were both ignored by catalog scans) — not a scan
or repartitioning defect.  It now passes at SF0.1/SF1/SF10.

Target tables are created with `WITH (use_cdc = true,
lakesoul_cdc_change_column = 'rowKinds')`: the maintenance writer emits
`tombstone` (`rowKinds = 'delete'`) rows, and catalog scans only honor them
when the table declares the CDC column — without it a pure delete resurrects
as a regular row.  The harness DDL carries the option for exactly this
reason.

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
`2GiB`; SF10 needs `16GiB` and SF100 `32GiB` to keep the per-file key indexes
resident).  SF100 additionally needs `LAKESOUL_IVM_WRITE_POOL_SIZE=8GB`: the
default 500mb writer pool cannot hold the sort reservation of a
600M-row-scale write (q10's bootstrap fails against it).  Run SF100 under a
memory/CPU cgroup (e.g. `systemd-run --user --scope -p MemoryMax=50G
-p CPUQuota=800%`) — on a 62 GiB host an uncapped run plus fixture loading
will OOM the machine — and budget several hundred GB of free disk: one
run's derived MVs and join-key indexes accumulate across queries until
cleanup (split the query list if disk is tight).  The cache is not optional for a meaningful IVM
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

The original twelve queries at SF1, SF10 and SF100 (plus `q02` at SF1/SF10),
with the same 1,000-row delta per
round (SF10 uses a 16 GiB cache; SF100 uses 32 GiB, eight hash buckets and
eight generator partitions, under a 50 GiB / 8-core cgroup — see the run
notes under the SF1 table).  Speedup is full-recompute time over incremental
time; the SF1 column is the latest three-round run (with the CDC target
DDL above), SF10/SF100 are 2–3 rounds from the earlier scale run:

| Query | SF1 | SF10 | SF100 |
|---|---|---|---|
| `q01` | 8.25x (156 / 1,284 ms) | 59.39x (176 / 10,447 ms) | 600.95x (286 / 171,579 ms) |
| `q02` | 0.91x (534 / 483 ms) | 4.51x (711 / 3,204 ms) | not run |
| `q03` | 1.16x (1,178 / 1,368 ms) | 1.82x (4,662 / 8,497 ms) | 9.16x (18,701 / 171,246 ms) |
| `q04` | 3.04x (379 / 1,152 ms) | 15.91x (466 / 7,410 ms) | 64.93x (2,528 / 164,147 ms) |
| `q05` | 1.62x (1,050 / 1,703 ms) | 3.10x (3,895 / 12,057 ms) | 5.67x (27,824 / 157,867 ms) |
| `q06` | 6.67x (126 / 841 ms) | 28.55x (155 / 4,430 ms) | 614.51x (264 / 171,556 ms) |
| `q07` | 2.10x (952 / 1,998 ms) | 2.13x (7,094 / 15,136 ms) | 32.68x (5,900 / 192,810 ms) |
| `q09` | 2.86x (771 / 2,205 ms) | 18.85x (887 / 16,712 ms) | 15.49x (13,134 / 203,458 ms) |
| `q10` | 2.51x (837 / 2,102 ms) | 7.96x (1,742 / 13,862 ms) | 21.33x (9,705 / 206,980 ms) |
| `q12` | 4.48x (452 / 2,026 ms) | 31.16x (458 / 14,265 ms) | 238.76x (781 / 186,466 ms) |
| `q14` | 3.36x (479 / 1,608 ms) | 18.73x (566 / 10,604 ms) | 102.37x (1,679 / 171,866 ms) |
| `q16` | 0.36x (810 / 292 ms) | 2.05x (933 / 1,913 ms) | 1.99x (12,257 / 24,348 ms) |
| `q19` | 3.29x (768 / 2,528 ms) | 2.98x (5,553 / 16,559 ms) | 5.06x (39,691 / 200,732 ms) |

The second tranche (scalar-subquery shapes) at SF1, same protocol
(1,000-row-class deltas, one warmup, three rounds; `q11`/`q17`/`q20` deltas
are sized to cross their thresholds):

| Query | SF1 |
|---|---|
| `q08` | 0.81x (2,339 / 1,892 ms) |
| `q11` | 0.74x (552 / 407 ms) |
| `q13` | 1.03x (356 / 368 ms) |
| `q15` | 4.64x (697 / 3,232 ms) |
| `q17` | 3.34x (523 / 1,747 ms) |
| `q18` | 1.60x (1,141 / 1,823 ms) |
| `q20` | 2.03x (522 / 1,060 ms) |
| `q21` | 2.62x (990 / 2,595 ms) |
| `q22` | 0.28x (523 / 147 ms) |

SF10/SF100 numbers for the second tranche are not recorded yet.  Two shapes
stay below a full recompute at SF1 and need cheaper re-evaluation before
they improve further:

- `q11` (0.56 → 0.74x) now materializes the shared join once — the outer
  aggregate and its `HAVING` subquery used to create two identical
  multi-join steps; the structural dedup key ignores which payload columns a
  consumer prunes and reuses the wider step.  A global lookup change that
  only raised the bar also restricts the source re-read to the delta groups
  plus the MV's groups through the recomputed index instead of rescanning
  the source.  The remaining cost is the every-round full aggregation of
  the global lookup plus fixed per-step overhead.  Replacing that full
  aggregation with a persisted running total was implemented and measured:
  it is slower (the full sum costs ~50 ms while the extra state reads,
  writes and planning cost more) and the MV-value short-circuit it enables
  needs the aggregate values the MV already holds, so it was reverted.
- `q22` (0.13 → 0.28x): a row view whose scalar-filter values only move in
  the direction that shrinks the passing set now re-evaluates the delta
  rows plus the MV's own rows instead of every source row, and unchanged
  materialized rows are no longer delete/reinserted.  The remaining cost is
  the semi/anti step over the customer aggregate, which still re-checks
  every passing customer on a scalar change.
- `q08` recomputes its conditional aggregates over the joined derived
  source; at SF1 that costs slightly more than the full query's single
  pass.

The pattern is consistent: single-table aggregates (`q01`, `q06`) stay flat
in absolute time (hundreds of milliseconds at every scale) while the full
recompute grows linearly, so the speedup grows roughly with the table.
Multi-join queries (`q03`, `q05`, `q07`, `q19`) improve more slowly — their
keyed walks still touch index files scattered over the whole source — but
every query is faster incrementally from SF10 up, including `q16` (2x at
both SF10 and SF100 after the pair-index fix below).

`q01` is the scale proof for the accumulator state: its incremental refresh
is 176 ms at SF10 and 286 ms at SF100 against 157 ms at SF1 — the table is a
hundred times larger and the refresh barely moves, because it folds the
delta into four state rows.  The full recompute grows from 964 ms to 171 s.

`q03` improves with scale as well: the keyed refresh is 4.7 s at SF10 and
18.7 s at SF100 while the full recompute grows to 171 s.  Before the
index-cache fix below, the same SF10 refresh took 21.8 s (0.38x, or 83 s and
0.08x with the 2 GiB cache) because every session rebuilt the per-file
indexes.

`q06` behaves like `q01` at scale: 155 ms at SF10 and 264 ms at SF100,
because the refresh folds 1,000 rows into the single accumulator row instead
of re-reading the state of its one global group (the whole source).  A global
aggregate over an empty source is still exactly one row (NULL sum, zero
count); the merge writes it as an insert with NULL measures rather than the
coalesced zero.

The full-recompute baseline also uses the lookup cache path only for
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
  SF10 before the pair-index fix; 2.05x at SF10 and 1.99x at SF100 after
  it).  Profiled by chain step, the anti-join and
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
the results section) at SF0.1, SF1, SF10 and SF100.
