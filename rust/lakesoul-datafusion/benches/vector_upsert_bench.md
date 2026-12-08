# Vector upsert benchmark

`vector_upsert_bench` is a self-contained `harness = false` benchmark requiring
PostgreSQL LakeSoul metadata. It creates unique tables and roots, uses only Vortex
data, writes JSONL to stdout and a new file, and never deletes tables or files.
A failed run leaves its table, index objects and flushed results for inspection.
No production table names or reusable roots are accepted.

## Coordinated build and smoke run

Run from the repository root. Coordinate **every Cargo command with Lead**; these
are handoff commands, not evidence that compilation or execution has passed.
The build target is package `lakesoul-datafusion`, bench `vector_upsert_bench`.
Use the same profiling flags/profile for both sides of a performance comparison.

```bash
RUSTFLAGS='-Ctarget-feature=+avx2 -Clink-arg=-Wl,--no-rosegment' \
  cargo -q bench -p lakesoul-datafusion --bench vector_upsert_bench \
    --profile profiling --no-run
```

After the coordinated build, a small correctness smoke run (not publishable
performance) is:

```bash
RUSTFLAGS='-Ctarget-feature=+avx2 -Clink-arg=-Wl,--no-rosegment' \
  cargo -q bench -p lakesoul-datafusion --bench vector_upsert_bench \
    --profile profiling -- \
    --case all --n 512 --dim 16 --batch 64 --rounds 2 \
    --buckets 1 --nlist 4 --bits 7 --nprobe 4 --topk 10 \
    --queries 4 --steady 4 --query-batch-size 4 --checkpoints 0,1,2 \
    --work-dir /tmp/lakesoul_test/vector_upsert_smoke
```

For actual measurements, follow `lakesoul-performance-pilot`: jemalloc with
`MALLOC_CONF=background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000`, explicit
CPU/memory cgroup limits, and explicit per-experiment cache settings. Use a unique
cache directory and identical limits on both sides. Compaction is a separately
bounded, untimed preparation phase, with commits verified by the operator; stop
the listener before timed writes/refreshes. The harness never launches compaction
and reports the supplied `--compaction-state` label without treating it as proof.
It also fails if an index changes during the primitive data-only phase.
The default 33-round run is intentionally uncompacted between rounds to expose
mutation/segment accumulation; label that separately from a compacted pilot and
never compare runs with differing compaction state.

```bash
# With PostgreSQL environment, jemalloc/cache settings and cgroup already set:
RUSTFLAGS='-Ctarget-feature=+avx2 -Clink-arg=-Wl,--no-rosegment' \
  cargo -q bench -p lakesoul-datafusion --bench vector_upsert_bench \
    --profile profiling -- \
    --case repeat --n 100000 --dim 128 --batch 10000 --rounds 33 \
    --buckets 8 --nlist 64 --bits 7 --nprobe 32 --topk 10 \
    --seed 42 --checkpoints 0,1,2,4,8,16,32,33 \
    --work-dir /tmp/lakesoul_test/vector_upsert_pilot \
    --compaction-state no-concurrent-compaction
```

For S3, add `--table-root s3://bucket/dedicated-benchmark-prefix`. The harness adds
`/<run-id>/<case>`; credentials/endpoint use `CoreArgs::from_env` (`AWS_ENDPOINT`,
`AWS_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
`AWS_S3_VIRTUAL_HOST_STYLE`, optionally `LAKESOUL_WAREHOUSE`). Metadata uses the
usual `LAKESOUL_PG_URL`, `LAKESOUL_PG_USERNAME`, `LAKESOUL_PG_PASSWORD` variables.
Local table roots may also be supplied. No S3 bucket is created automatically.

## Workloads and controls

- `repeat`: exactly `n` logical PKs throughout; each round overwrites `batch`
  distinct existing keys with deterministic replacement vectors.
- `append`: same deterministic base; each round adds `batch` new keys.
- `mixed`: `round(batch * overwrite-ratio)` overwrites, the rest new keys.
- `all` (default): separate unique tables for all three cases, sequentially.
  Use separate processes per case when cache/process isolation matters.

Synthetic f32 vectors use a stateless seeded integer generator. The oracle stores
one vector per logical PK and replaces its vector on overwrite. It never counts
old vectors as extra truth. When the current round overwrote keys, half the
queries (rounded up) target those keys' latest vectors; the rest sample all
logical keys. Bootstrap and append-only rounds use broad queries only. Both
use deterministic small noise; JSONL records the actual split and overwritten
key count. Query values may change at later checkpoints. `--bits` accepts only
the kernel-supported values `1`, `3`, and `7`.
Recall uses exact f64 L2 over all latest logical vectors, with deterministic ID
tie-breaking. Each checkpoint also reads the real LakeSoul merge-on-read table
and checks every key and every f32 vector exactly, after query timings.

`--help` lists all controls. `--write-entry primitive|execute-upsert` selects
separate measurement paths (default `primitive`). `--batch` is mutations per round;
`--write-batch-size` is Arrow rows per writer call in primitive mode only;
`--query-batch-size` is the provider request's internal window (0 = API default).
`--queries` controls oracle/provider batch query count; `--steady` controls serial
single-query calls. Bootstrap and final checkpoints always run. Checkpoints at
32/33 are supported directly. `--rebuild-mode none` (default) exposes incremental
accumulation; `auto` runs the existing policy with `--max-delta-ratio` and the real
active-file snapshot. GC is disabled to preserve diagnostic objects.

## Timing and result interpretation

```text
seeded changes -> Arrow batch [untimed]
    -> get_writer -> write batches -> flush -> metadata commit [Tdata]
    -> active-file/metadata inspection [untimed, separately reported]
    -> auto_build_vector_index exactly once [Tindex]
    -> SQL first/steady + real provider batch calls [query timings]
    -> recall, EXPLAIN and complete latest-row verification [untimed]
```

The default **primitive Tdata + Tindex** path above is not a whole
`execute_upsert` measurement. `execute_upsert_end_to_end_ms` is explicitly null.
The table retains its real vector configuration and deferred maintenance
property; direct writer and commit APIs perform no automatic index refresh.
Bootstrap reports table creation, base data, initial index, and wall time
separately. Each round reports data/index durations, input overwrite/append
counts, logical row count, active file count, RSS, and per-shard
generation/version/mutation/segment counts. Stored-vector counters can include
superseded versions and are not logical rows.

With `--write-entry execute-upsert`, a separate helper creates the table with
**inline** maintenance and times exactly `table.execute_upsert(batch).await`.
It never calls the primitive writer helper or explicit `auto_build_vector_index`.
`execute_upsert_end_to_end_ms` contains actual API-call latency; `tdata_ms`,
`tindex_ms`, and `primitive_tdata_plus_tindex_ms` are null. Active-file listing,
Vortex validation, index metadata, oracle work and the same quality checkpoints
run outside the timer. The table API receives one prepared Arrow batch;
`--write-batch-size` does not subdivide that API call. `--rebuild-mode auto` and
`--max-delta-ratio` independently control the real inline maintenance policy.
Every JSONL record identifies its `write_entry`.

To measure the API, add `--write-entry execute-upsert` to either invocation above.
Run both entries separately when comparing component and whole-operation costs.
**An API error is not retried:** data may already have committed before inline
index maintenance failed. The error record and post-call metadata diagnostics
are preserved, and the benchmark stops without another explicit index refresh.

Single SQL timings include planning and collection, excluding result parsing and
oracle work. First means first at that checkpoint, **not process-cold**: builders,
previous checkpoints and earlier query modes can share caches. Steady p50/p95/p99
are actual serial call latencies; `samples_ms` preserves raw call order. Summary
calculation is outside timed calls. QPS is calls divided by summed timed durations.
Provider batch reports one actual call's wall time/QPS, never fabricated
per-query percentiles. Provider lookup/request construction is untimed.

Both `index` and `exact` call the real
`LakeSoulTableProvider::vector_batch_search`. Its internal native-versus-legacy
verification dispatch is not exposed and is reported as unknown. Errors are
recorded; an explicit serial SQL loop is then attempted with its own timing and
path label. This is a benchmark fallback, not evidence of a native batch success.
SQL EXPLAIN is saved after timings so the operator can inspect observed execution
nodes. Query errors and quality counts are visible in JSONL even when the final
latest-table correctness scan succeeds. Do not treat process success alone as
proof of an error-free query path or sufficient recall.
