# Refresh benchmark (B0)

`examples/ivm_bench.rs` measures whether incremental maintenance pays off
against a full recompute of the **same statement**.  Every round appends the
same change batch to the source and times two independent views:

| View | Statement | Expected action |
|---|---|---|
| incremental | `INSERT INTO <mv> SELECT ...` | `incremental` |
| full baseline | `INSERT OVERWRITE <mv> SELECT ...` | `overwrite` |

Both views share the plan, the source, the file format and the write path, so
the difference is the maintenance strategy itself.  The source write is timed
separately and is not part of the refresh numbers.

Shapes: `row` (projection + filter), `sum_count` (grouped aggregate),
`lookup` (a left join to a keyed dimension), `multi_join` (a three-way inner
chain), `top_k` (a partitioned `row_number`), `chain` (a lookup view feeding a
row view, both refreshed end to end), `partitioned` (a range-partitioned
source and view whose changes stay in one partition) and `skew` (a
`sum_count` whose hot group holds most of the rows).  `both` runs row and
sum_count, `all` runs every shape, each with its own tables.  `--mix` sets the
insert/update/delete weights and `--secondary-change` the fraction of
mutations aimed at the dimension/non-fact side.

The IO counters (`B1`) attribute files read, rows scanned/written and bytes
written per view and round; a fixed report and the remaining shapes (derived
chains, partitions, skew) follow in `B2b`/`B3`.

## Setup

The local development services (`devenv up`) provide PostgreSQL and RustFS
(S3) at `127.0.0.1:5432` and `127.0.0.1:9000`.  Create the bucket once:

```sh
uv run --quiet --no-project --with boto3 python - <<'PY'
import boto3
client = boto3.client(
    "s3",
    endpoint_url="http://127.0.0.1:9000",
    aws_access_key_id="rustfsadmin",
    aws_secret_access_key="rustfsadmin",
    region_name="us-east-1",
)
client.create_bucket(Bucket="lakesoul-test-bucket")
PY
```

Environment:

```sh
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test
export LAKESOUL_PG_PASSWORD=lakesoul_test
export AWS_ENDPOINT=http://127.0.0.1:9000
export AWS_ACCESS_KEY_ID=rustfsadmin
export AWS_SECRET_ACCESS_KEY=rustfsadmin
export AWS_REGION=us-east-1
```

## Run

Build in release mode for timing (`--release`); `--profile test-fast` is fine
for a functional smoke test.

```sh
# Smoke test on the local filesystem.
cargo run --release -p lakesoul-ivm --example ivm_bench -- \
    --storage local --rows 20000 --groups 200 --change-rows 200 --rounds 5

# Default S3 run: both shapes, 100k rows, 1% change per round.
cargo run --release -p lakesoul-ivm --example ivm_bench -- \
    --shape both --rows 100000 --change-ratio 0.01 --rounds 15

# Scaling run: same change size on a larger table.
cargo run --release -p lakesoul-ivm --example ivm_bench -- \
    --rows 1000000 --groups 10000 --change-rows 1000 --rounds 15 \
    --verify-every 5 --out /tmp/ivm-bench-1m.csv
```

`--help` lists every flag.  The main ones:

| Flag | Meaning |
|---|---|
| `--shape <row\|sum_count\|both>` | views to measure |
| `--rows <N>` | source rows to seed |
| `--change-ratio <F>` / `--change-rows <N>` | changes per round (fraction or absolute) |
| `--rounds <N>` / `--warmup <N>` | measured and unmeasured rounds |
| `--groups <N>` | distinct groups (aggregate cost knob) |
| `--mix <I,U,D>` | insert/update/delete weights (default `1,1,1`) |
| `--dim-rows <N>` | dimension rows for the lookup shape (default `rows/2`) |
| `--secondary-change <F>` | mutations aimed at the non-fact side (default `0.2`) |
| `--partitions <N>` | range partitions for the partitioned shape (default `10`) |
| `--hot-partition <N>` | the partition all partitioned changes hit (default `0`) |
| `--skew <F>` | hot-group share for the skew shape (default `0.8`) |
| `--storage <local\|s3>` | table storage |
| `--bucket` / `--prefix` | S3 location |
| `--out <FILE>` | write the CSV there instead of stdout |
| `--verify-every <N>` | compare the two views every N rounds (`0`: at the end) |
| `--keep` | keep the tables after the run |

Each run creates uniquely named tables under
`s3://<bucket>/<prefix>/<run-id>/` (or a temporary directory), verifies that
the actions are `incremental` and `overwrite`, optionally compares the two
views row by row, and drops the tables at the end.  S3 objects are not
deleted; use a prefix and clean it up out of band.

## Output

Per round, one CSV row per shape:

```
shape,round,change_rows,source_write_ms,incr_ms,full_ms,speedup,
incr_files,incr_rows_scanned,incr_rows_written,incr_mv_bytes,incr_io_bytes,
full_files,full_rows_scanned,full_rows_written,full_mv_bytes,full_io_bytes,
incr_action,full_action
row,3,1000,31.706,173.670,968.256,5.58,54,40278,267,8131,1233650,20,20134,19879,145126,706938,incremental,overwrite
```

The IO columns come from the refresh-scoped counters
(`lakesoul_ivm_refresh_files_read`, `_rows_scanned`, `lakesoul_ivm_mv_rows_written`,
`lakesoul_ivm_mv_bytes_written`) and from `lakesoul_object_store_bytes_total`:
`*_io_bytes` is 0 on local storage (plain filesystem reads are not object-store
requests) and covers reads plus writes on S3.

The trailing table summarizes p50/p95 for both paths:

```
shape      rows      groups    change    incr_p50   full_p50   speedup  incr_p95   full_p95
row        20000     200       200       144.0ms    746.8ms    5.2x     173.7ms    968.3ms
sum_count  20000     200       200       311.7ms    1103.7ms   3.5x     335.2ms    1151.5ms
```

Five-shape smoke on RustFS (20k fact rows, 200 changes per round,
`--profile test-fast`, so indicative only):

| shape | incr p50 | full p50 | speedup | incr rows scanned | incr rows written |
|---|---|---|---|---|---|
| row | 176–229 ms | 654–828 ms | 3.6–3.7x | ~40k (pre-P1) | 260–267 |
| sum_count | 229–257 ms | 1060–1132 ms | 4.4–4.6x | ~460 | 254–274 |
| lookup | 210–248 ms | 716–841 ms | 3.4x | ~50k (pre-P1b) | 284–300 |
| multi_join | 294 ms | 817–951 ms | 2.8–3.2x | ~81k | 265–270 |
| top_k | 284–549 ms | 1258–2590 ms | 4.4–4.7x | ~21k | 1270–1390 |
| chain | 456–513 ms | 2222–2297 ms | 4.3–5.0x | ~101k | 564–592 |
| partitioned | 409–453 ms | 473–509 ms | 1.1–1.2x | ~320 | 8–10 |
| skew | 307–325 ms | 1358–3246 ms | 4.4–10.0x | ~367 | 54–76 |

How to read it:

* the `row` scanned count in the smoke table predates P1 (§10.179); the keyed
  row refresh now reads only the changed keys (a few dozen rows at this size);
* **speedup** = `full_p50 / incr_p50`.  The incremental path should win at
  small change ratios and on large tables;
* the incremental latency should stay **flat as the table grows** for a fixed
  change size — run the same `--change-rows` at `--rows 1e5` and `--rows 1e7`
  and compare `incr_p50`;
* the **break-even** change ratio is where `incr_ms` approaches `full_ms`;
  sweep `--change-ratio` on a fixed table;
* `sum_count` scales with the number of **affected groups**, not just the
  changed rows: with `--groups 200` and 200 changes almost every group is
  touched, which is the expected worst case;
* the IO columns explain a speedup: at a small table the incremental `row`
  refresh can read **more** files and bytes than the full recompute (it walks
  its materialized state to retract the changed tuples) while writing far
  fewer rows and finishing faster; the balance shifts as the table grows.
  Always read the latency and the IO columns together;
* `partitioned` shows the pruning (`~320` rows scanned against a 20k-row
  source) but its latency is still dominated by fixed per-refresh overhead at
  this size; the gap should widen with the table;
* `skew` is a `sum_count`, whose mergeable state makes the hot group cheap
  (`~367` rows scanned); a MIN/MAX or `COUNT(DISTINCT)` skew variant would
  recompute the whole hot group and is a recorded follow-up;
* the join shapes currently read the **full current source state** on every
  refresh (the affected-key computation seeds from the current left rows and
  the materialized view), so their latency gain comes from writing far fewer
  rows; key-filtered reads are a recorded follow-up.  A benchmark run of a
  lookup view is also how the `limit(0, None)` affected-set bug was found
  (DataFusion treats `None` as no fetch limit, so the lookup view was
  rewritten in full every round — fixed to an empty seed, see PLAN §10.176).
  The pair left/full joins keep a **conservative all-keys seed** because a
  changed join key can drop the other side's old match; making them
  key-filtered needs a before-match expansion (recorded follow-up).

## Results (release build, local RustFS)

Environment: one Linux host, PostgreSQL 14 and RustFS at `127.0.0.1:9000`, a
`--release` build, Parquet, four hash buckets, `--groups 1000`, 2 warmup +
8 measured rounds (a few retried groups used 1 + 6), changes mixed
insert/update/delete 1:1:1 with 20% aimed at the non-fact side for the
two-source shapes.  Each cell is `incremental p50 -> full overwrite p50
(speedup)` in ms.  Raw CSVs are in [`bench-results/`](bench-results/).

The `row` cells were measured again after the P1 key-filtered read change
(PLAN §10.179): its `incr_rows_scanned` fell from ~2x the table to 16 / 165 /
1662 rows at 0.01% / 0.1% / 1%, and the 1M-row speedup rose from 4.7x / 4.1x /
3.4x to 7.4x / 7.2x / 6.4x.  The 1M/10% cell (100k changed keys, above the
filter threshold) was not re-measured.  The `lookup` 0.01% cells were measured
again after the P1b key-filtered lookup read (PLAN §10.180): at 1M it scans
322 rows instead of ~2.5M and p50 falls from 1632ms to 1505ms (3.4x -> 3.6x),
while at 1e5 the latency is flat within run noise; its file count is unchanged,
so the fixed floor still dominates.  The other lookup cells (¹) and the
remaining shapes still read their full sources and are from the B3 run.

Baseline tables (B3; `row`/`lookup` updated through P1b; **pre-R1**):

1e5 fact rows:

| shape | 0.01% changes | 1% changes |
|---|---|---|
| row | 222 -> 1227 (5.5x) | 254 -> 1218 (4.8x) |
| sum_count | 339 -> 1245 (3.7x) | 396 -> 2573 (6.5x) |
| lookup | 379 -> 1224 (3.2x) | 469 -> 1392 (3.0x) |
| multi_join | 583 -> 1336 (2.3x) | 680 -> 2531 (3.7x) |
| top_k | 349 -> 1236 (3.5x) | 495 -> 3100 (6.3x) |
| chain | 723 -> 2567 (3.6x) | 910 -> 3224 (3.5x) |
| partitioned | 702 -> 774 (1.1x) | 826 -> 885 (1.1x) |
| skew | 354 -> 1808 (5.1x) | 390 -> 2676 (6.9x) |

1e6 fact rows:

| shape | 0.01% | 0.1% | 1% | 10% |
|---|---|---|---|---|
| row | 645 -> 4740 (7.4x) | 674 -> 4856 (7.2x) | 1055 -> 6776 (6.4x) | 4410 -> 5206 (1.2x) |
| sum_count | 781 -> 1659 (2.1x) | 860 -> 2350 (2.7x) | 1041 -> 1827 (1.8x) | 11511 -> 2110 (**0.2x**) |
| lookup | 1505 -> 5430 (3.6x) | 1568 -> 5111 (3.3x)¹ | 3613 -> 5994 (1.7x)¹ | not measured |
| multi_join | 2749 -> 6357 (2.3x) | not measured | 6280 -> 6443 (1.0x) | not measured |
| top_k | 910 -> 2327 (2.6x) | not measured | 993 -> 1703 (1.7x) | not measured |
| chain | 3213 -> 11136 (3.5x) | not measured | 7489 -> 11396 (1.5x) | not measured |
| partitioned | not measured | — | not measured | — |
| skew | 805 -> 1689 (2.1x) | not measured | 1952 -> 1762 (0.9x) | not measured |

**R1 state-write coalescing (1M/0.01%, same environment)** — refresh output is
appended in up-to-1M-row chunks instead of one file per executor batch.  The
full path uses the same write helper, so it also got much faster:

| shape | incr before | incr after | full before | full after | speedup after | incr files before -> after |
|---|---|---|---|---|---|---|
| row | 667 | **235** | 4770 | 879 | 3.7x | 518 -> 30 |
| sum_count | 786 | 680 | 1688 | **650** | 0.96x | 668 -> 544 |
| lookup | 1514 | 1017 | 5449 | 1098 | 1.08x | 1334 -> 826 |
| multi_join | 2768 | 2143 | 6365 | 2442 | 1.14x | 2100 -> 1592 |
| top_k | 913 | 743 | 2353 | **691** | 0.93x | 672 -> 548 |
| chain | 3219 | 1589 | 11256 | 1905 | 1.20x | 2634 -> 1100 |

The state tables now stay at a few files per append (the 50k-row layout test
asserts <= 8 for an initial refresh or overwrite), but the bench source seed
still writes 8192-row batches, so joins and chain still open 800-1600 files.
After R1 the two paths are both file-bound: the incremental win survives where
the MV is large and the source read is avoided (`row`, 3.7x), is small for the
join family (1.08-1.20x), and **disappears for small-MV aggregates/top-k**
(0.93-0.96x), where a full overwrite is now cheaper.  This motivates the
cost-based fallback (ROADMAP §G, R2) before more read-path work.

`partitioned` at 1M and `lookup` at 10% could not be measured: the local
RustFS returned intermittent 500 / connection-reset errors while serving the
1M-row partitions under large deltas (a service limitation, not a view
behaviour).  The 100% change points accumulate one full-table update file
per round without compaction; they are pathological and were stopped.  The
`partitioned` 1e5 cells already show the pruning (18–1627 rows scanned
against 100k), with the latency floor masking it at this size.

### State-read key index experiment (2026-10)

The 10M star benchmark reads its join state (the join MV) to produce the
delete rows' before-images.  That read used a key `IN` predicate only, so the
row-level pk index (`lakesoul-io/src/pk_locator.rs`) was extended with a sorted
merge lookup (one pass over each file's index instead of one binary search per
key) and the candidate cap was made configurable.  Measured on this host,
local storage, four buckets, 1 warmup + 2–3 rounds (join step p50 in ms):

| ratio | Parquet scan + `IN` | Parquet + index | **Vortex + index** | Vortex-compact + index | full rebuild (Parquet / Vortex) |
|---|---|---|---|---|---|
| 0.01% | 367–422 | 639–674 | **182–204** | — | 2.6–2.8 s / 2.0–2.1 s |
| 0.1% | 390–457 | 757–904 | **266–279** | — | 2.7 s / 2.1–2.2 s |
| 1% | 756–1258 | 965–990 | **402–421** | 635–662 | 2.6–2.8 s / 2.0–2.2 s |
| 3% | — | — | **707–721** | — | 2.2 s |

The format decides whether the index pays:

* **Parquet**: the index is slower at every ratio.  `LAKESOUL_PK_PROFILE=1`
  shows `take` costing 340–740 ms for 150–1,700 matched rows over 3–8 files.
  A page holds tens of thousands of rows, so at 0.01%–1% of 10M almost every
  page still contains a key; the row selection cannot skip pages and the index
  only removes comparisons.  Off by default.
* **Vortex**: the index wins 2–3x.  The sink writes every column in
  **1024-row blocks** (128 KiB data blocks), so a scattered candidate reads
  only the blocks with a match.  `take` falls to 45–170 ms and the join drops
  to 182/266/418 ms at 0.01%/0.1%/1%.  Chain totals: **0.25–0.27 s** at 0.01%,
  **0.33–0.35 s** at 0.1%, **0.48–0.56 s** at 1%, **0.79–0.80 s** at 3%,
  against a 2.0–2.2 s full rebuild — ~4x at 1% and ~8x at 0.01%.  On by default
  for Vortex tables (the index needs `LAKESOUL_CACHE`; without it the read
  falls back to a scan, and the no-cache Vortex join at 1% is 742–1285 ms, i.e.
  Parquet-level).  Vortex-compact (zstd) still beats Parquet but pays
  decompression: 635–662 ms at 1% vs 402–421 ms uncompressed.

Vortex also speeds up the full recompute itself (2.0–2.2 s vs 2.6–2.8 s),
mostly on the aggregate rebuild.  `IvmOptions::state_index = StateIndexMode::Force` still forces the
index on for Parquet (clustered key sets and point lookups can benefit there).

Consequence for the refresh path: on Parquet the state read is throughput-bound
at ~one full pass, so the incremental join only saves the MV rewrite, while the
downstream aggregate saves its whole pass by consuming the join MV's
delete/insert delta; the cost-based rebuild fallback (4% change ratio) covers
the ratios where even that no longer pays.  On Vortex the state read becomes
delta-proportional through 3%, so the target scenario should use Vortex tables
with the local cache enabled.

The rebuild crossover is calibrated per format (`lookup_chain`,
`IvmOptions::rebuild_ratio` overrides): Parquet 4%, Vortex **8%**.  On Vortex,
chain totals (incremental vs forced rebuild) are 5%: **1.18–1.37 s** vs
2.20–2.27 s, 6%: **1.29–1.35 s** vs 2.38–2.45 s, 7%: **1.51–1.63 s** vs
2.37–2.45 s, 8%: 1.83–2.34 s vs **1.69–1.93 s** — incremental wins up to 7%,
so the old 4% threshold left 1.5–1.7x on the table.  More buckets do not help
on one node: 8 buckets at 1% is 550–583 ms vs 402–421 ms with 4 (file count
1272 vs 636).

### Column projection and object storage (2026-10)

Two follow-ups from the state-read experiment:

* **Column projection on the before-state read.**  A `SUM/COUNT` refresh over a
  keyed CDC table reads the before-state of the changed keys; only the merge
  key, the change column, the group/value/count columns and the predicate
  columns are needed.  `sum_count_source_projection` now pushes that
  projection into the reader (`read_before_window_filtered_projected`).  On a
  10M-row source with 8 payload columns (`examples/ivm_bench_wide.rs`) the
  refresh drops from 1401/1351 ms to 1332/1172 ms (~9–12%) at 1% change; a
  narrow source has nothing to prune.  The projection is always on.
* **Object storage (RustFS, loopback S3) at 1M/1%.**  The state is only four
  MV files here, so the fixed per-request cost dominates and the ranking flips
  relative to local NVMe: Parquet join 235–250 ms / agg 91–100 ms; Vortex
  (uncompressed) join 252–330 / agg 180–202; Vortex-compact join 413–415 / agg
  178–386.  Uncompressed Vortex also uploads more bytes (source write 94–196 ms
  vs 30–37 ms for Parquet).  The 10M local result (Vortex+index 402–421 ms
  join) relies on the index skipping 1024-row blocks; at 1M on object storage
  there is little to skip.  Measure at 10M on the target object store before
  choosing a format; `vortex-compact` is the candidate when bandwidth/bytes
  dominate, uncompressed Vortex when read latency does.

## What the numbers say

* **Reads and file counts are the dominant cost.**  The incremental refresh
  of `top_k`, `multi_join` and `chain` reads the full current sources every
  round regardless of the change size (multi_join ~4x the table, chain ~5x;
  `incr rows scanned` in the CSVs).  `lookup` is key-filtered (PLAN §10.180)
  but still opens every source file, so its latency gain is small until the
  file floor is addressed.  After R1 the full overwrite is fast too (a 1M-row
  MV write is now a handful of files), which is why the relative speedups in
  the R1 table shrink even though absolute incremental latency improved.  `row` now reads the delta plus the affected keys of its state
  (`read_current_filtered` with a primary-key `IN` list, up to 4096 keys;
  PLAN §10.179), so it scans 16 rows instead of ~1.9M at 1M/0.01% and its
  speedup roughly doubles.  The speedups therefore come from writing far fewer
  rows (129–592 vs 1,000,000 at 0.01%), and they decay as the delta grows
  (multi_join 2.3x at 0.01% but 1.0x at 1%).
* **Latency tracks the file count, not the rows.**  At 1M rows `lookup` reads
  1334 files in 1514 ms while `row` reads 518 in 667 ms: the 816-file gap
  accounts for 847 ms, about **1.0 ms per file**; `chain` reads 2634 files in
  3219 ms and its 5M scanned rows cost only ~0.25 s more.  The marginal cost
  is roughly **0.3 us per scanned row** and **4 us per written row**, so one
  file costs about as much as 3000–4000 scanned rows.
* **The state table is written as many tiny files**: a 100k-row `--keep` run
  wrote **107 files** for the incremental MV and **208** for the full-recompute
  MV (5–8 KB each), plus 56 files for the source; at 1M the MV is ~488 files
  by extrapolation (8192-row batches, four buckets).  The bench seed
  (`--batch 8192`) fragments every source the same way, so a join reads 2–5
  fragmented sources plus the MV (1300–2700 files at 1M).  The next lever is
  therefore file-count reduction (state-file coalescing first, then source
  compaction), not more row filtering; see `ROADMAP.md` §G.
* **A fixed floor of ~0.1–0.3 s per refresh** remains after the file term:
  `partitioned` scans only 18–1627 rows yet takes 0.70–1.9 s (568–702 files);
  planning, metadata round trips, S3 LIST/HEAD and the epoch commit dominate
  there.  The floor is about 2x higher on S3 than on local storage.
* **High change ratios erase the advantage**: `sum_count` at 10% changes is
  0.2x (11.5 s vs 2.1 s), `skew` at 1% is 0.9x and `multi_join` at 1% is 1.0x —
  the incremental delta/merge work grows with the batch while the full
  recompute stays a single sequential scan and write.
* **Partition pruning works** (18–1627 rows scanned for the partitioned
  shape) but needs a larger table to outweigh the fixed floor.
* **Mergeable aggregates are skew-insensitive**: the `skew` shape scans only
  ~18k rows at 1M/1% because `sum_count` keeps a group state; MIN/MAX or
  `COUNT(DISTINCT)` variants would rescan the hot group (recorded follow-up).

## Methodology notes

* Timing wraps `IvmSqlExecutor::execute`, so it includes planning, metadata,
  the source scan, the merge and the commit; source writes are separate.
* The full baseline is `INSERT OVERWRITE` on the same statement: it truncates
  and rewrites the whole MV, the cheapest fair "recompute everything".
* Warmup rounds are excluded from the summary; results are deterministic for
  a given `--seed`, and the CSV keeps every measured round so paired
  comparisons are possible.
* File format is Parquet; the initial seed uses `--batch` rows per write, so
  the table starts with `rows / batch` files per bucket.  File counts matter
  on S3; keep `--batch` consistent across runs you compare.
* B0 does not yet report bytes scanned or rows written (B1 adds the counters);
  for now compare wall-clock, actions and the change/group knobs.
* Pin the environment (same machine, same PostgreSQL, same RustFS) when
  comparing runs; object-store latency and OS caches dominate small-change
  rounds.

## Compaction discovery chain (compaction shape, 2026-12)

`--shape compaction` seeds synthetic mirror tables (`partition_info`,
`data_commit_info`, `table_info`) at `P` partitions × `H` commits × `K` ops
and maintains the coordinator's eleven discovery views (heads top-k, refs and
ops fan-outs, readiness anti-join/distinct chain, joined multi-join, del-max
aggregate, lookup, active row projection) with the executor. Each round
applies one scenario delta (`noop`, `append`, `flip`,
`deletepath`, `newpartition`) touching a single partition, refreshes the
active statement (upstream chain included), and asserts the active view
agrees row-for-row with the plain-SQL replay. `--profile test-fast`, local
storage; indicative only.

Incremental refresh per round (median of the printed rounds):

| scenario | scale | incr | files read | rows scanned | rows written |
|---|---|---|---|---|---|
| noop | P=10..10000, H=5..20 | 125–170 ms (flat) | 0 | 0 | 0 |
| append (Δ=1 commit) | P=10/100/1000, H=20, K=5 | 1.73 s / 1.86 s / 2.71 s → ~2.0–2.5 s at P=1000 | 112 | 2414 | 848 |
| append | P=10000, H=20, K=5 (~1M joined rows) | 11.6 s → 7.2 s → 6.1 s (3.6 s with `LAKESOUL_CACHE=1`) | 112 | 2414 | 848 |
| append | P=100, H=100, K=5 | 2.45 s | 112 | 11214 | 4048 |
| flip (P=1000) | H=20, K=5 | 2.6–2.9 s → 2.1 s | 112–140 | ~2500 | ~860 |
| deletepath (P=1000) | H=20, K=5 | 3.2 s → 2.5 s | ~152 | 4218 | 862 |
| newpartition (P=1000) | H=20, K=5 | 2.5 s → 2.0 s | 112 | 201 | 44 |

### View layout and cache (1M rows, 2026-12)

The discovery view tables default to 4 hash buckets.  A keyed probe without
the persistent pk locator reads the whole bucket slice, so each refresh
touches roughly a quarter of its MV even when the delta is one commit.
Raising the view bucket count (`--discovery-view-buckets`, or
`BENCH_BUCKETS=64` in the benchmark; existing tables keep their layout until
recreated) and folding the `compaction_ops` projection view away (`is_del`
is derived from `file_op` in the `del_max` filter and the `active` filter)
changes the 1M-row chain (P=10000, H=20, K=5, delta = 1 appended commit) as
follows; the disk cache then bounds the remaining probes:

| configuration | chain refresh | active-view scan | full SQL replay |
|---|---|---|---|
| 4 buckets, cache off (pre-change chain) | 6.6 s | 0.15 s | 1.1 s |
| 64 buckets, cache off, ops fused | 3.4 s | 0.17 s | 1.2 s |
| 64 buckets, cache on (pre-change chain) | 1.9 s warm (2.5 s cold) | 0.16 s | 1.1 s |

The cache-on row is the pre-change chain; the fused chain has not been
re-measured with the cache on. At the default 4 buckets the pre-change chain
was ~6.6 s with the cache off and ~3.5 s with it on.

Per-view epochs at 64 buckets (ops view fused away): heads 431, refs 53,
ops_raw 78, refs_keys 176, bad_refs 721, ready 86, joined 478, del_max
370, lookup 471, active 333 ms.  Layout is the dominant lever for the
probe-bound views; the remaining hot spots are `bad_refs` (anti-join
side-state maintenance plus probes against the mirror commits),
`heads` (top-k rank-state maintenance) and the `joined`/`lookup` probes.
Explicit full-table reads (`current_table_frame`) do not occur in this
chain — every view's `full_scans` counter is zero; the cost is
bucket-slice reads and per-view epoch overhead.  Even the best
configuration stays above the local replay: eleven view refreshes each
pay planning, a file write and a metadata commit, and the coordinator
scans the whole active view every tick.  On local disk the one-pass
replay is therefore the cheaper backend at 1M rows; the IVM backend's
bounded IO pays off where a tick must not re-read the whole mirror
(object storage), which is what the deployment default targets.

Readings:

* **IO is delta-local**: files read / rows scanned / rows written are constant
  abscissa P at fixed delta (scanned and written scale with the *affected
  partition's* snapshot `H×K` — tuple recompute amplification — not with the
  table); a fresh partition scans 201 rows total.
* **Wall time is not delta-local yet**: at ~1M joined rows one append refresh
  takes ~12 s while scanning 2414 rows. Per-view epochs attribute most of it
  to `joined` (5.8–6.3 s) and `del_max` (1.6 s). (An earlier reading blamed
  the legacy full-frame recompute path; instrumentation showed the keyed
  walk *is* taken for every changed source. The actual costs were repeated
  pk-locator file opens inside the walk: a narrow-index probe plus a PK
  probe per edge, per-refresh maintenance of four index tables, and an
  old-tuples MV lookup that could not route by bucket for sources other
  than source 0, opening every MV file per changed source.)
* **Multi-join fast-path fixes** (joined epoch at ~1M rows: 5.8 s → ~1.1 s;
  at P=1000 ~790 ms → ~265 ms): plain edges whose keys are a prefix of the
  target source's primary key no longer build a narrow join-key index —
  the walk probes the source PK locator directly (refs→ops, refs→ready),
  and only the refs-by-`commit_id` edge keeps an index; the old-tuples
  lookup key is extended with the MV identity columns tied to the changed
  source by join equalities (every MV tuple satisfies them, so the match
  is unchanged) so bucket routing applies to every source; binary index
  probes prune partition groups by the plain key columns when the index
  is range-partitioned; `IvmTable::has_current_files` short-circuits the
  index seed check.
* **Value-count (del_max) refresh fixes**: the refresh CTE was executed
  three times per refresh, each time repeating the before-image lookup
  over the joined MV and scanning the whole group state table for the
  epoch replay guard (`already`). The before image is now materialized
  once, and the replay guard reads a keyed lookup restricted to the
  affected counts keys (the only keys that can appear in `state_ins`).
  del_max epoch at ~1M rows: ~1.7 s → ~0.68 s (cache off) / ~0.40 s
  (cache on); files read and rows scanned drop accordingly. The lookup
  join refresh showed no repeated-execution waste — its remaining cost
  (~1.1 s cache-off / ~0.55 s cache-on at 1M) is the inherent per-probe
  take over the joined/output MV bucket files, which the pk locator
  (cache on) bounds but does not eliminate on Parquet. Enabling
  `LAKESOUL_CACHE` for the maintenance process (Helm `extraEnv`) halves
  the whole chain at 1M (6.1 s → 3.6 s) and is the recorded deployment
  follow-up; it is not set by default in the binary because the switch
  is presence-based (any value enables) and the cache path/size are
  deployment choices. The fixed ~130 ms zero-delta chain overhead
  dominates small scales.
* Two runtime fixes came out of building this shape: multi-join *rebuild*
  now sorts its output by the identity columns before writing (the writer
  requires PK order; the incremental path already sorted), and semi/anti
  refresh selects right columns with `column_expr` instead of `col()` (the
  latter lowercases unquoted identifiers and loses the mixed-case `rowKinds`
  change column).
