# PostgreSQL SQL compatibility tests

The `lakesoul pg_endpoint` command (the `postgres-lakesoul` crate) implements the PostgreSQL protocol: it supports queries, `CREATE TABLE`/`DROP TABLE`, the schema-evolution forms of `ALTER TABLE`, `INSERT`, `UPDATE` on primary-key tables (CDC tables use a tombstone plus a new row version), and the general `INSERT ... ON CONFLICT DO UPDATE` within the boundaries below, but is not a complete PostgreSQL. The matrix below records the concrete evidence for each integration target; it does not treat every DataFusion SQL capability as verified compatibility.

> The same binary can run the PostgreSQL logical-replication subscriber with `--subscribe`; the server also supports `CREATE/DROP/ALTER SUBSCRIPTION` and performs synchronization through a local child process (or a separate `lakesoul subscription_runner` with `--subscription-executor external`), see the [subscription design notes](SUBSCRIBE.md). It is not part of the SQL compatibility matrix below.

## Running

Run from the repository root in a development environment with the native build dependencies configured (`nix develop` recommended):

```sh
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test
export LAKESOUL_PG_PASSWORD=lakesoul_test
export TZ=UTC

# Prepare the dedicated test database on first use; this script wipes the test database, do not use it on production databases.
./script/meta_init_for_local_test.sh -j 1

LAKESOUL_IO_USE_V2_MERGE=false cargo -q test -p postgres-lakesoul --test contracts --test sqllogic -- --nocapture
LAKESOUL_IO_USE_V2_MERGE=true cargo -q test -p postgres-lakesoul --test contracts --test sqllogic -- --nocapture
```

This requires a reachable, initialized, and migrated PostgreSQL, plus the repository's native build dependencies such as `protoc`, the Vortex `flatc`, and Clang/libclang; the TPC-H targets additionally require Python 3.11+ and use only the standard library. No separate PG wire service or hand-made fixtures are needed; these targets use a local warehouse, do not depend on S3/RustFS, and do not require pgvector in a reference PostgreSQL.

The workspace pins `datafusion-common`, `datafusion-expr`, `datafusion-physical-plan` and `datafusion-sql` to the same Git `rev` in the root `Cargo.toml` (`mag1c1an1/datafusion`, branch `feature/lakesoul-55.2`, based on upstream `55.2.0`). The physical-plan patch retains the repartition spill-pool deadlock fix and the `ScalarSubqueryCardinalityError` used for SQLSTATE `21000` mapping; the SQL patch preserves `INTERSECT ALL` and `EXCEPT ALL` multiplicities; the SQL, common and expr patches together merge `USING` / `NATURAL` join keys as PostgreSQL does. The other DataFusion crates still come from crates.io to avoid incompatible type sets. When updating the pin, rerun the scalar-subquery, spill, set-operation and join-key regressions.

In addition to the existing legacy/v2 default member tests, CI explicitly runs:

```sh
cargo -q test --profile test-fast -p postgres-lakesoul --test contracts --test sqllogic --jobs 4 -- --nocapture
```

The workspace `default-members` is unchanged. Known defects are kept as named,
explicitly ignored strict reproductions; they are excluded from passing
compatibility claims, and normal tests never skip for lack of a service.
Projection scalar subquery multi-row, `SET TIME ZONE`/connection reset,
SHOW metadata, NUMERIC zero scale, and the NOT NULL error for a literal `NULL`
in `INSERT ... VALUES` have been fixed and are normal gates.

## SQLLogicTest over the PostgreSQL service

`tests/sqllogic.rs` reads `tests/slt/**/*.slt` at runtime and uses the same real
child-process harness as the protocol contracts. Each run owns a namespace,
warehouse and reference schema. Simple text and extended binary each run in
standalone and distributed modes. Distributed mode starts two real Flight worker
services as tasks in the test process, with a separate coordinator child and
`--distributed-fallback-local=false`. Each file gets fresh connections, and
cleanup also runs on failure (including worker tasks and RPC ports). Missing
metadata PostgreSQL, invalid scripts and an empty file selection fail the test.
Use PostgreSQL 18 to match CI for the full target: the imported scripts contain
syntax such as aliasless `FROM` subqueries that PostgreSQL 14 rejects. No
separately started endpoint is needed.

```sh
LAKESOUL_IO_USE_V2_MERGE=false cargo -q test --profile test-fast -p postgres-lakesoul --test sqllogic --jobs 4 -- --nocapture
LAKESOUL_IO_USE_V2_MERGE=true cargo -q test --profile test-fast -p postgres-lakesoul --test sqllogic --jobs 4 -- --nocapture
# Only the two distributed protocol runners:
cargo -q test --profile test-fast -p postgres-lakesoul --test sqllogic sqllogic_distributed -- --nocapture
# Select filenames by substring; no matches is an error.
LAKESOUL_SLT_FILTER=queries.slt cargo -q test --profile test-fast -p postgres-lakesoul --test sqllogic -- --nocapture
```

- `tests/slt/pg/`: identical SQL and checked-in answers run against both LakeSoul
  and reference PostgreSQL. The initial files cover NULL/expressions, aggregates,
  joins, paging, CTEs/subqueries, sets/windows, types, CREATE/DROP/ALTER,
  INSERT/UPDATE/UPSERT, transactions and session time zones.
  INTEGER array tests use explicit element-type casts rather than claiming
  PostgreSQL-equivalent inference for untyped integer literals.
- `tests/slt/lakesoul/`: LakeSoul extensions and deliberate refusals, run only
  against LakeSoul; initially partitioned tables, `INSERT ... RETURNING` with
  a column projection, append multiplicity and unsupported `DELETE ... USING`,
  expressions in `RETURNING`, CTAS and `SET LOCAL lakesoul.read.time_travel`
  outside a block (which warns `25P01` and changes nothing). This is a separate
  contract, not PostgreSQL equivalence.
  Multiple scalar projections use explicit aliases in the portable scripts:
  duplicate generated subquery column names currently fail LakeSoul planning
  with `XX000` (PostgreSQL accepts them), recorded separately in the LakeSoul file.
- `tests/slt/distributed/`: portable SQL run on LakeSoul and PostgreSQL only
  in distributed mode. `remote_write.slt` seeds four independent source commits,
  copies eight rows through INSERT SELECT and checks worker `23505`/`23502`
  errors and recovery. Rust then checks runtime EXPLAIN ANALYZE for two-task
  remote execution and shuffle, and primary metadata plus real files for one
  publication with one write id and task suffixes 0/1. The target directory must
  contain exactly its committed files, with no uncommitted metadata, including
  records with empty file lists. This proof always runs in distributed mode
  even when `LAKESOUL_SLT_FILTER` selects another file; a filter matching no
  applicable file still fails before startup. To select `distributed/` files,
  use the `sqllogic_distributed` test-name filter so standalone tests do not
  report an empty selection.
- Use `statement ok`, `statement count N`, `statement error (23505)`,
  `query IRT [rowsort]`, or `query error (21000)`. Errors check the driver's
  actual server SQLSTATE, never an error-message pattern. Recovery queries
  follow errors. Keep one SQL command per record.
- Answers compare exact rendered cells without trimming, floating-point
  tolerances, wildcard matching or deduplication. Default order is significant;
  use `rowsort` for a multiset, preserving duplicate rows. SQL NULL is `NULL`,
  an empty string is `(empty)`. Whitespace/quotes/backslashes and literal marker
  strings are JSON-quoted: the literal string `NULL` is `"NULL"`, and padded
  text is `" β "`. Decimal scale remains visible (`0.00`).
- I/R/T are coarse integer/real/text categories; NUMERIC belongs to R but is
  decoded exactly, without conversion to float. Extended checks categories
  against Describe OIDs; simple checks column count because tokio-postgres
  hides simple-query OIDs. Precise OIDs, column names, codecs and parameter
  rebinding remain in the existing Rust contracts.
- The gate rejects skip/onlyif, retries, halt, hash/control directives, named
  connections and shell commands rather than silently reducing coverage.
  Each new regression is a reviewed SQL/answer file, automatically discovered;
  there is no automatic answer-update mode. Both legacy/v2 CI compatibility
  commands explicitly include `--test sqllogic`.

The standalone normal corpus has 14 files and 220 SQL records (130 queries, 90
statements). Distributed mode runs those same files plus the 11-record remote-write
script (15 files, 231 records total). Records include expected errors, not just
successful commands; enabling worker discovery alone is not accepted as remote
execution evidence. `pg/semantic_boundaries.slt` distinguishes `ROWS`, `RANGE`
and `GROUPS` using tied and gapped sort keys, and checks aggregate `FILTER` on
FALSE/NULL predicates, NULL values and empty input.
`pg/ddl_dml.slt` checks that both a literal `NULL` in `INSERT ... VALUES`
and a nullable `INSERT ... SELECT` expression return `23502` when written
to a `NOT NULL` column, over both wire protocols. The literal case
previously returned an Arrow `XX000` in the simple protocol. INSERT source
batches now allow NULLs so the sink can enforce the target constraint.

The upstream regression fixtures are pinned to PostgreSQL **REL_18_6**, full
commit `724edf9bde9d356724ad384a2e196edc3c9f80f7`. Original SQL, `.out`,
`COPYRIGHT`, hashes and selected ranges are checked in under
[`tests/upstream/postgresql/`](tests/upstream/postgresql/README.md). Every derived
record has original SQL/output line references. The first selection contains
60 queries and 41 setup statements from `subselect.sql` and `join.sql`; SQL is
unchanged and answers come from PostgreSQL's checked-in outputs. Of these,
58 queries and all 41 setup statements enter `tests/slt/pg/upstream/` and the
ordinary four protocol/execution runners, including eight `join.sql` queries
enabled by the `USING` join fix and two `subselect.sql` queries enabled by the
PostgreSQL-compatible FLOAT text formatter. The second selection adds 22
self-contained queries from `aggregates.sql` and `window.sql`: 20 run in the
normal gate, including six `RANGE` frame queries near the
`smallint`/`int`/`bigint` limits enabled by the `generate_series` alias fix, the
bounded sliding-frame `bool_and`/`bool_or` query enabled by the `retract_batch`
fix, and the `lag`/`lead` query over an unconstrained `::numeric` enabled by
the minimal-scale numeric formatter. CI needs no source downloads.

The four incompatible queries across both batches keep strict PostgreSQL
answers in `tests/known_defects/upstream/`. They cover scalar UNION parsing
and outer references in aggregate FILTER. They are not counted as passing
coverage. A named ignored test first validates the
reference PostgreSQL answers, then checks
every LakeSoul query in all four protocol/execution combinations and reports all
failures; a fixture failure still stops that suite. Run it explicitly:

```sh
cargo -q test --profile test-fast -p postgres-lakesoul --test sqllogic upstream_postgresql_known_defects -- --exact --ignored --nocapture
```

Keep these answers unchanged when fixing the incompatibilities and promote each
fixed query to the normal gate. The imports are selections, not a claim that
PostgreSQL's full regression suite passes. Imported queries use `rowsort`,
preserving duplicate rows; handwritten cases also check explicit ordering.

Before the set-operation fix, the complete default target passed with
**6 passed / 3 ignored** on each merge mode. Only the upstream reproduction
remains ignored.

`tests/slt/pg/set_all.slt` checks `INTERSECT ALL` and `EXCEPT ALL` with
unequal duplicate and NULL counts, several columns, nesting, `0.0`/`-0.0` and
values equal only after type coercion. PostgreSQL keeps the smaller count for
intersection and subtracts counts for difference. Upstream DataFusion 56 plans
both as a membership semi/anti join (apache/datafusion#12955, #12956); the
workspace patches `datafusion-sql` (lakesoul-io/LakeSoul#1320) to count each
distinct row per side, join the counts and expand the surviving copies. The
same file keeps a null-safe `EXISTS` a membership test, and
`tests/slt/lakesoul/set_all_membership.slt` does the same for an explicit
`LEFT SEMI/ANTI JOIN ... IS NOT DISTINCT FROM`, which PostgreSQL cannot parse.
IVM restores the counted plan to the semi/anti join before optimizing it for
analysis and maintains the counts from the join.

`SELECT x FROM generate_series(1, 3) x` uses the table alias as the column
name in both simple and extended queries (`tests/slt/pg/queries.slt`).
Explicit column lists and `WITH ORDINALITY` are unchanged, as are other
functions. Unaliased `generate_series(...)` still exposes `value` rather than
PostgreSQL's `generate_series`.

An unconstrained `::numeric` cast still uses `Decimal(38, 10)`: `1::numeric`
prints `1.0000000000` instead of PostgreSQL's `1`.

`tests/slt/pg/join_using.slt` checks that a `USING` / `NATURAL` join outputs
one merged column per key, as PostgreSQL does: the left key for `INNER` and
`LEFT` joins, the right key for `RIGHT` joins and `COALESCE(left, right)` for
`FULL` joins; `SELECT *` lists the merged keys first; an unqualified key in
`WHERE`, `GROUP BY`, the select list and a correlated subquery is the merged
one, a qualified key keeps its side's value, and a chained `FULL` join matches
on the previous merged key. Upstream DataFusion 56 uses the left key for every
join type (apache/datafusion#22881): right-only rows lost their key and
`WHERE k = ...` after a `LEFT` or `FULL` join was ambiguous. The workspace
patches `datafusion-sql`, `datafusion-common` and `datafusion-expr` to project
the merged keys under a reserved `__using_join_<n>` qualifier that name
resolution prefers; the unparser writes them back as plain `USING` SQL.
An aliased join (`(a JOIN b USING (k)) AS j`) exposes the merged key and each
side's other columns, and keys of different types merge to their common type.
Known boundary: in `FROM (a JOIN b USING (k)), c` where `c` also has `k`, a
bare `k` resolves to the merged key, where PostgreSQL reports it ambiguous.
Explicit projections that repeat an output name (for example, `SELECT id, id`)
still fail at planning with `XX000`, unlike PostgreSQL. Give the columns
distinct aliases, including inside subqueries, set operations and
`INSERT ... SELECT` sources.

Local validation on 2026-11-16 used an isolated PostgreSQL 18.6 metadata
instance: legacy/v2 each **4 passed / 1 ignored** in `sqllogic`, and each
**5 passed / 0 ignored** in the existing `sql_compat` target. Explicitly running
the then-ignored literal-NULL case failed with a `23502` versus `XX000`
mismatch. A runtime-added wrong-answer file failed both protocols and was
removed; a filter matching no files failed before process startup. Harness
cleanup proofs cover normal and failed runs; final metadata/index/schema/connection counts were zero,
and the temporary PostgreSQL was stopped and removed. Target-scoped Clippy
(`--no-deps -- -D warnings`), changed-file rustfmt and workflow actionlint passed.
These initial standalone results do not claim a new run of TPC-H, all other
contracts, or GitHub Actions.

The distributed runner exposed a scalar-subquery correctness defect: upstream's
`with_distributed_planner()` disabled physical scalar subqueries, allowing
`SELECT (SELECT val FROM items WHERE id = 1)` to return two rows instead of
`21000`. `LakeSoulSessionFactory` keeps runtime cardinality checks for
uncorrelated scalars by default. Its optimizer can reuse the join rewrite for
scalars whose output is a global aggregate (no `GROUP BY`), such as
`SELECT AVG(val) FROM items`. A global aggregate produces one row even on
empty input, so the join cannot multiply outer rows. The existing worker path
can then split the scans and run partial aggregation remotely while finalizing
the scalar aggregate once.

If a filter or projection also contains an uncorrelated scalar subquery that
cannot be proved single-row, the optimizer leaves the runtime checks in place.
The placement gate keeps statements with surviving runtime subqueries on the
coordinator; this is not `fallback_to_local`. The shared SLT cases cover NULL
from an empty-input `AVG` and `21000` for multi-row scalars, including grouped
aggregates and a projection combining a single-row `AVG` with a multi-row
scalar. The DataFusion tests `test_scalar_subquery_aggregates_once_over_split_scans`
and `sql_mor_value_aggregates_and_nullability_survive_distribution` independently
require worker stages for the single-row `AVG` scans. Both regressions passed
with legacy and v2 merge; the full `sqllogic` target on PostgreSQL 18.6 also
passed in both modes (**6 passed / 2 ignored** each).

After adding the distributed runners and that correction, PostgreSQL 18.6
acceptance on 2026-11-16 passed in both legacy and v2: `sqllogic` **6 passed /
1 ignored**, `sql_compat` **5 passed**, `update_contract` **4 passed**, and
`upsert_contract` **4 passed**. At the time, the only ignored test was the
literal-NULL SQLSTATE reproduction. Each distributed protocol run observed four
source commits/files, remote two-task shuffle with runtime metrics, and one
publication containing five real files with a common write id and task indexes
0/1 (the proof requires both tasks, not a fixed number of files). Runtime-injected
wrong answers still failed after the mandatory remote proof despite filename
filtering; empty selections failed before startup. Deliberately invalid
coordinator startup also reclaimed both worker tasks and all four ports.
Clippy passed for the DataFusion library and SLT target with `--no-deps -- -D
warnings`; changed-file rustfmt and workflow actionlint also passed. Final
metadata/index/schema/connection residual counts were zero, and the isolated
PostgreSQL was stopped with its port and data directory reclaimed.

The pinned upstream import was validated on 2026-11-17 with an isolated
PostgreSQL 18.6 instance. Legacy and v2 each passed the complete normal SLT target
with **6 passed / 2 ignored**, including the 89 new normal records in all four
protocol/execution combinations and the mandatory distributed proof. Explicitly
running the upstream reproduction on both merges checked all 12 queries against
PostgreSQL in every combination, then failed as intended: 12 LakeSoul differences
per simple run and 10 per extended run. Snapshot hashes and every imported
SQL/output line reference were checked; target-scoped Clippy and rustfmt passed.
All 11 metadata/index/namespace/schema/connection residual counts were zero;
the temporary PostgreSQL was stopped and its port and data directory reclaimed.
Other test targets and GitHub Actions were not rerun for this import.

The second import was verified on the current checkout against an isolated
PostgreSQL 18.6 service. The full normal SLT target passed on legacy and v2
(**6 passed / 2 ignored** each), including the new cases in both protocols and
execution modes. The strict upstream runner verified all 22 answers on PostgreSQL
in each configuration, then failed as intended on LakeSoul (22 simple / 20
extended differences per execution mode). After all runs, the same 11 residual
counts were zero and the temporary services and resources were reclaimed.

```text
.slt SQL + expected rows → tokio-postgres → real PG socket → LakeSoul files
                        → same SQL on reference PostgreSQL (pg/ only)
                        → exact answers / server SQLSTATE
```

## IVM incremental entry point

The service always installs the IVM runtime; both ordinary `INSERT` and IVM incremental maintenance can coexist for the same user table:

```sql
-- Airflow IVM task
SET lakesoul.ivm.enabled = on;
INSERT INTO target SELECT ... FROM source;

-- Ordinary batch/streaming write
SET lakesoul.ivm.enabled = off;   -- default
INSERT INTO target ...;
```

- Only `INSERT ... SELECT` enters IVM; `INSERT ... VALUES` is always an ordinary INSERT.
- IVM statements require autocommit; explicit transactions and multi-statement simple-query batches are rejected.
- The target table must already have `rowKinds` (the LakeSoul CDC change column); PG DDL allows declaring this exact column name as the quoted `"rowKinds"`. If `__ivm_epoch` is missing, the service adds it to the table schema and automatically rebuilds the data.
- A rebuild happens automatically when the definition changes or the state is empty or dirty. A rebuild uses a single atomic `UpdateCommit` against the user-visible target and does not truncate first, so readers never see an empty table.
- The target table can use `PARTITIONED BY`. IVM records the partitions it has published; a rebuild replaces only those partitions and leaves all others untouched.
- If an external engine produces a data commit in a partition IVM owns or is writing in this run, IVM detects it at refresh start and before commit and reports an error; compaction commits are allowed. Ordinary batch/streaming writes on different partitions can coexist with IVM.
- IVM works together with distributed mode. The coordinator owns refresh orchestration, epochs, and commits; workers execute serializable scan/lookup/write stages, writing only staged files and never `ivm.epochs`. Example:

  ```sh
  lakesoul pg_endpoint \
    --discovery static \
    --distributed-workers http://worker-0:50051,http://worker-1:50051 \
    --distributed-target-partitions 8 \
    --ivm-view-parallelism 2 \
    --ivm-max-active-tasks 4

  lakesoul worker --bind 0.0.0.0 --port 50051 \
    --ivm-view-parallelism 2 \
    --ivm-max-active-tasks 4
  ```

  Workers must use the same protocol generation (`lakesoul-distributed/7-ivm`) with IVM enabled; mixed versions fail during discovery/decode. The coordinator and every worker must install the same `--ivm-*` options (`view_parallelism`, `max_active_tasks`, `max_derived_steps`, `state_index`, `internal_file_format`, and the writer/vortex options); these are process-local and workers do not inherit them from the coordinator's plan. With no worker available, or with `--distributed-fallback-local`, refresh runs on the coordinator.
- Distributed IVM's keyed lookup uses datafusion-distributed's Range bucket shuffle. This repository pins the `lakesoul-ivm-range-shuffle` branch, so the range repartition can run on workers; external deployments on a datafusion-distributed version without Range shuffle keep that stage on the coordinator, with unchanged single-node semantics.

## Data path, isolation, and adjudication

- `tests/support/mod.rs` creates tables through the admin-side `LakeSoulSessionFactory` / `SessionContext`; the base fixture writes through SQL, while the storage fixture uses the native writer to preserve real missing-column schemas. The real `postgres-lakesoul` child process built by Cargo starts only after all fixtures are complete.
- Each suite owns an independent LakeSoul namespace (the catalog suite owns a second namespace as well), a temporary warehouse, a PostgreSQL reference schema, and distinct dynamic PG/metrics ports. The service's external contract is LakeSoul namespace → same-named PG database, with user tables inside a database uniformly `public.table`; namespaces are not mapped to PG schemas. The reference PG's dedicated schema/`search_path` is used only for test resource isolation and does not imply that the service exposes a same-named schema; PG-equivalent queries use identical SQL with no implicit rewriting, while catalog mapping is asserted against a separately known LakeSoul contract.
- The base fixture's two-sided INSERT consumes the same explicit VALUES constants; the storage fixture's PG tables explicitly write the final relation independently derived from the commit input. UTC and ISO/YMD date formats are fixed, and reference text columns use `COLLATE "C"`.
- Base tables include NULLs, empty strings, UTF-8 text with whitespace, and duplicate keys. `pk_items` uses a single bucket and two independent commits, with key 1 updated from `(10,'old')` to `(99,'new')`; metadata must contain at least two commits and two files that actually exist, and the query must return the final three rows.
- Readiness requires completing a protocol query, three fixture queries, and a metrics-port connection. Missing dependencies, early child exit, timeouts, or fixture errors all fail.
- `tokio-postgres::simple_query` validates text; `prepare` / `query` validate extended binary, column names, common type OIDs, and real client decoding. The driver hides simple-query OIDs, so that field is not claimed to be checked.
- Unordered results are compared as multisets, preserving duplicates; ordered results are compared row by row. NULL is not equal to the empty string, text is not trimmed, and integers/DECIMALs do not go through floating-point approximation or benchmark tolerances.
- Controlled startup failures, suite errors, panics, and timeouts all run cleanup: shut down connection tasks, kill + wait for the child process, verify both ports are released, and remove self-created metadata/reference schemas/temporary directories. Metadata cleanup first drops tables recorded by the fixture, then enumerates the namespace's remaining tables from the primary PG's `table_info` (tables created by the service under test are not in that ledger, and phase seven DDL creates exactly such tables), so a failed or interrupted suite leaves no table rows behind either. Failures retain the original error, cleanup errors, and service logs; uncontrolled exits such as a forcibly killed test process rely on the CI outer lifecycle as a backstop.
- Within one integration target, the handoff from port reservation release to child-process readiness is serialized to prevent another suite from selecting a not-yet-bound port; queries from independent suites may still run concurrently. Do not build/overwrite a binary that is starting up in the same Cargo output directory; run the bootstrap test commands serially as described above.

## Supported matrix

`tests/contracts/sql_compat.rs` runs phase one base cases, `sql_compat/semantics.rs` runs phase two additions, and the projection scalar subquery cardinality normal gate; `tests/contracts/session_contract.rs` runs sessions, write refusals, and commit visibility; `tests/contracts/storage_contract.rs` runs phase three · 3.1 storage contracts; `tests/contracts/catalog_contract.rs` runs phase three · 3.2 database/public mapping; `tests/contracts/vector_contract.rs` runs phase three · 3.3 vector protocol, exact fallback, and ANN; `tests/contracts/tpch_contract.rs` runs phase four strict q01–q22 and the failure-exit contract; `tests/contracts/insert_contract.rs` runs phase eight INSERT and the existing restricted upsert; `tests/contracts/update_contract.rs` runs phase nine UPDATE; `tests/contracts/upsert_contract.rs` runs the general UPSERT PG differential matrix (see "General UPSERT"); `tests/contracts/delete_truncate_contract.rs` runs DELETE/TRUNCATE (coordinator and two-worker). Case IDs appear in `--nocapture` output and failure reports.

| Contract | Verified scope | Specific cases |
| --- | --- | --- |
| PG equivalent | NULL projection, IS NULL, COALESCE of explicit INTEGER, CASE; strict distinction between NULL/empty string/UTF-8 whitespace | `null-expressions`, text + binary |
| PG equivalent | Three-valued logic, AND/OR, NOT IN with NULL | `null-three-valued-logic`, text + binary |
| PG equivalent | COUNT(*)/COUNT(col)/SUM on empty and all-NULL tables, and MIN/MAX on empty tables | `empty-aggregate`, `all-null-aggregate`, text + binary |
| PG equivalent | Expansion of duplicate JOIN keys, multiset duplicate counts, NULL keys not equal | `duplicate-null-key-join`, `duplicate-output-multiplicity`, text + binary |
| PG equivalent | Parameters inferred as INT4 from an INTEGER column, explicit INT4, one Statement bound with 1/2/NULL/1 | `parameter-inferred`, `parameter-typed`, binary |
| LakeSoul-specific | Primary-key merge across two commits and two files; old values must not be returned as extra rows; checked against the final value after a PG upsert | `pk-cross-commit`, text + binary; legacy + v2 |
| PG equivalent (limited scope) | Non-zero DECIMAL/NUMERIC exact values, positive and negative numbers, NULL, maximum precision (20,4), integer bound (19,0), returned NUMERIC OID, scale of non-NULL values | `decimal-codec`, text + binary; `rust_decimal` decoding |
| LakeSoul-specific | Dynamic type discovery for `ARRAY[...]::vector(3)`, catalog identity/OID consistency, pgvector binary decoding and text output | `vector-discovery`; no hard-coded extension OID |
| Explicitly rejected | Simple `COPY items TO STDOUT` returns server-side SQLSTATE `0A000`; the first subsequent query succeeds and reads the fixture's four rows | `server-sqlstate` |
| Type compatibility boundary | `COALESCE(INTEGER column, -1)` values agree, but LakeSoul returns INT8 while PG returns INT4; common equivalence cases explicitly `CAST(-1 AS INTEGER)` on both sides | `literal-type-boundary`; the type difference is not claimed as PG equivalence |

Passing the non-zero DECIMAL cases does not mean arbitrary PostgreSQL NUMERIC precision is supported; the client and existing service encoding use `rust_decimal`'s limited representation range. The phase one vector probe only proves type discovery and result decoding for representative values; parameter, distance, and index execution evidence is in phase three · 3.3.

### Phase two additions

Common equivalence queries run the same SQL through simple text and extended binary; the extended path checks column names, OIDs, and actual codec decoding, and does not substitute text success for binary verification.

| Contract | Verified scope | Specific cases |
| --- | --- | --- |
| PG equivalent | NULL grouping, COUNT/SUM, HAVING; NULL aggregate conditions | `group-null-key-having`, `group-null-aggregate-having` |
| PG equivalent | Unmatched rows of FULL/LEFT outer joins; filter differences between ON and WHERE | `full-outer-join-unmatched`, `left-join-on-keeps-unmatched`, `left-join-where-filters-unmatched` |
| PG equivalent | Multi-column total ordering, NULLS FIRST/LAST, LIMIT 0, OFFSET 0/out of range, pagination | `order-nulls-first-last`, `limit-zero`, `offset-zero`, `limit-offset`, `offset-past-end` |
| PG equivalent | Signed integer division/remainder and integer bounds; non-zero DECIMAL arithmetic, exact values, and independent scale assertions | `integer-division-and-bounds`, `decimal-arithmetic` |
| PG equivalent | CTEs, correlated EXISTS; a scalar subquery that genuinely returns zero rows produces NULL | `cte-grouped`, `correlated-exists`, `scalar-subquery-zero-rows` |
| PG equivalent (scalar value/cardinality) | Projection scalar subquery: zero rows → typed NULL, one row → value, explicit `LIMIT 1` still legal; multiple rows (including extra NULLs or equal values) produce execution-time `21000` on both sides; simple/extended, first read recovery on the same connection, rebinding and post-error reuse of the same prepared Statement; correlated MAX evaluated per outer row; low batch configuration and physical executor input with multiple batches/multiple partitions; both protocols verify explicit-transaction failure and ROLLBACK recovery, with identical `25P02` on both sides for a failed transaction (see the failed-transaction contract below) | `projection-scalar-*`, `correlated-scalar-per-outer-row`; `ScalarSubqueryExec` row-count regression |
| PG equivalent | UNION deduplication, UNION ALL duplicate counts, NULL equivalence and deduplication in INTERSECT/EXCEPT | `union-distinct`, `union-all-duplicates`, `intersect-null`, `except-null` |
| PG equivalent | RANK ties, ROW_NUMBER with a unique ordering key, partitions, and explicit ROWS frame; ranking explicitly CAST to BIGINT on both sides | `window-rank-frame` |
| PG equivalent | UTF-8, empty strings, quotes/backslashes, character length/slicing/replacement/concatenation, quoted aliases with mixed case | `string-literals`, `string-operations-on-fixture`, `quoted-identifiers` |
| PG equivalent (UTC) | Leap-day DATE, microsecond TIMESTAMP, TIMESTAMPTZ, and chrono binary decoding | `temporal-literals`; dynamic time zones are covered by the phase two `time-zone-*` contracts |
| PG equivalent | INTEGER[] empty array, NULL array, NULL elements, 1-based indexing and out of range; real array binary decoding | `array-shapes` |
| PG equivalent | SET statement_timeout makes a subsequent real query return 57014; an existing peer's budget is unaffected and completes the same aggregation | `statement-timeout`; independent short-budget connection, no sleep or elapsed-time tolerance |
| PG equivalent | `SET TIME ZONE`, `SET SESSION TIME ZONE`, `SET timezone =`/`TO` switch the real execution time zone; simple text and extended binary match PG, SHOW TimeZone matches (column name is the parameter's canonical spelling `TimeZone`, `SHOW timezone` and `SHOW TimeZone` are identical), extended Describe reports `TimeZone`/`text` for both spellings, consistent with the `Execute` response and PG's `TimeZone|text`, and SET is followed by a TimeZone `ParameterStatus`; a Statement Parsed before SET adopts the new time zone at Execute; existing peers and new connections stay on UTC | `time-zone`, `time-zone-spelling`, `time-zone-describe`, `time-zone-parameter-status`; raw wire is used for the exact startup/SET/RESET message sequence (the transaction contract reads the driver's own ParameterStatus state instead); `SET TIME ZONE TO/= ...` is a sqlparser extension and is annotated separately |
| PG equivalent (error) | Unknown time zone yields server-side `22023` for both simple and extended Execute, does not change the current time zone, and the connection remains readable | `time-zone-invalid`; SQLSTATE is compared with PG separately, not the error text |
| LakeSoul connection defaults | `RESET TIME ZONE`/`RESET timezone`/`RESET ALL`/`DISCARD ALL` restore this connection's startup defaults (execution time zone, statement_timeout, search_path, ivfflat.probes, client metadata), verified for both simple and extended; after reset the same reused connection can still read fixtures; peers and new connections are unaffected; unknown parameters give `42704` | `time-zone-reset-*`; startup defaults are read from a one-off unconfigured connection, the child process pins `TZ=UTC` and does not inherit the test machine's time zone; `RESET TIME ZONE` works only as a single statement (rewritten in both simple and extended Parse), and a multi-statement batch is still a syntax error |
| Planning semantics | The logical plan embeds session settings (e.g. the target type of `CAST(... AS TIMESTAMPTZ)` carries the time zone at plan time), so a Statement executed again after `SET`/`RESET`/`DISCARD` is replanned; a suspended portal keeps the plan of its result | The generation counter is per connection and not shared across connections; replanning reuses the Statement's parameter types, and result types already Described by the client are unchanged |
| PG equivalent (transactions) | Session settings follow transaction blocks: ordinary `SET` survives `COMMIT`; `ROLLBACK`, `COMMIT` of a failed block and a failed publication restore the values at `BEGIN`; `SET LOCAL` expires when the block ends (`COMMIT` keeps the session value under that setting's override, even when another setting has an ordinary `SET` in the same block); `ROLLBACK TO SAVEPOINT` restores the values at the savepoint, also when recovering a failed block; `RESET`/`RESET ALL` inside a block are rolled back too. Covered settings: `TimeZone` (plus `SET datafusion.execution.time_zone`), `search_path`, `statement_timeout`, `DateStyle`/`IntervalStyle`/`bytea_output`/`extra_float_digits`/`application_name`, `datafusion.*` (except `datafusion.runtime.*`, whose RuntimeEnv is not in the snapshot), `ivfflat.probes`, `lakesoul.ivm.enabled`, `lakesoul.read.time_travel`, `idle_in_transaction_session_timeout`, `row_security`, and `set_config` values including its `is_local` flag inside an explicit block. Statements are re-planned after restorations, and peers stay isolated. Whenever `application_name`, `DateStyle`, `IntervalStyle`, `TimeZone`, `default_transaction_read_only` or `search_path` differs from the value the client was last told, whatever changed it, a `ParameterStatus` precedes the next `ReadyForQuery` (LakeSoul also reports `bytea_output` and `extra_float_digits`, which PG does not). Values are validated and shown in PG's canonical form (`SET datestyle = iso, dmy` shows `ISO, DMY`): an invalid one is `22023`, a read-only parameter `55P02`. Outside a block `SET LOCAL` validates the value, warns `25P01` and changes nothing. Compared with PG over simple and extended protocol: `SHOW` and `ParameterStatus` for the common settings, the SQLSTATE of invalid values, a Statement prepared before any change, and an untouched peer | `time-zone-transaction`, `time-zone-scope`, `settings-transaction`, `lakesoul-settings-transaction`; boundaries: `set_config(..., true)` outside any transaction block (a single-statement auto-commit message) still applies immediately because there is no statement-end callback to drop it; `SET LOCAL` of a value this server cannot honor is `0A000` (`transaction_isolation` above `READ COMMITTED`, a `client_encoding` other than UTF-8, `standard_conforming_strings = off`); plain `SET` of a parameter without effect here (`lock_timeout`, `client_min_messages`, `check_function_bodies`, `xmloption`, `client_encoding`, `transaction_isolation`) is acknowledged without being validated or stored; a multi-statement simple-query message runs in an implicit block whose `SET LOCAL` expires at the end; `RESET ALL` and `DISCARD ALL` outside a block restore the connection's startup defaults (LakeSoul includes the libpq startup `search_path`, PG's `RESET search_path` returns its compiled default) |
| Explicitly rejected | `SET GLOBAL` is `0A000` and changes no state; `SET LOCAL datafusion.runtime.*` is `0A000`; a `SET LOCAL` before an explicit transaction control statement in a mixed message is `0A000`; unsupported `DISCARD PLANS/SEQUENCES/TEMP` are `0A000` in both simple and extended Parse | `time-zone-scope`, `time-zone-discard-variant`; sqlparser cannot distinguish `SET GLOBAL TIME ZONE` from the SESSION form, so that spelling is treated as SESSION |
| PG equivalent (failed transaction) | A simple execution/extended Parse error fails the transaction and subsequent statements are rejected; identical SQL gives `25P02` on both sides, with extended covering Parse and Execute of "a statement prepared in a healthy transaction", while syntax errors are still reported before `25P02`; `COMMIT` inside the failed block reports no error on either side and ends the transaction with ROLLBACK; the first read after ROLLBACK succeeds | `failed-transaction-simple`, `failed-transaction-extended-parse` |
| PG equivalent (extended Parse) | More than one SQL statement in a Parse request returns `42601`; no statement is stored or executed. A trailing semicolon and semicolons inside literals or comments do not count as extra statements. Simple-query batches are unchanged. | `session_contract::extended_parse_rejects_multiple_statements` |
| Explicitly rejected | REPEATABLE READ/SERIALIZABLE and the corresponding default-isolation-level SET are 0A000 in both simple and Parse; the first subsequent read succeeds | `isolation-simple/parse`, `isolation-guc-simple/parse` |
| After a write | `SET TRANSACTION ISOLATION LEVEL` in a block that has already staged a write is 25001 ("must be called before any query") and fails the block; assigning the block's current `READ COMMITTED` level again stays a no-op like PostgreSQL | `transaction_contract::set_transaction_after_a_write_is_refused` |
| Explicitly rejected, no persisted side effects | UPDATE on tables without a primary key, plus DELETE/CTAS/`DROP VIEW`/TRUNCATE/COPY, are 0A000 in both simple and Parse; in-scope UPDATE is covered in phase nine; first read, authoritative snapshot, reconnect read; the first read in a batch stream really executes, and a SET after a refused write does not execute | `read-only-*`, `read-only-batch` |
| Client-side rejection, not impersonating a server error | Parameter count/Rust parameter type mismatch is rejected locally with no SQLSTATE; the connection remains usable afterwards | `parameter-count-mismatch`, `parameter-type-mismatch` |
| Error mapping | Invalid integer conversion: LakeSoul XX000/PG 22P02 is a recorded mapping boundary, as is integer overflow in a `SELECT` (LakeSoul XX000/PG 22003; it raises instead of returning a wrapped value); multi-row scalar subqueries in WHERE and projection are execution-time `21000` on both sides (not a Parse rejection); both check the server error and connection recovery | `invalid-conversion`, `integer-overflow`, `parameter-server-cast`, `scalar-subquery-multirow`, `projection-scalar-cardinality` |
| PG equivalent (error) | An unknown column is `42703` and an unqualified name that two FROM items share is `42702`: in the select list, `WHERE`, `ORDER BY`, `GROUP BY`, `JOIN ... USING`, a correlated subquery, and `UPDATE`/`DELETE`/`INSERT ... SELECT` (which change nothing), over simple and extended Parse. Recorded boundary: a qualifier no FROM item has (`x.id`) is `42703` where PostgreSQL says `42P01` ("missing FROM-clause entry"), because DataFusion reports it the same way as an unknown column of an outer query's table. A schema error raised inside an analyzer or optimizer rule stays `XX000` | `tests/slt/pg/queries.slt` and `ddl_dml.slt` (both sides), the boundary in `tests/slt/lakesoul/partition_and_refusals.slt`, `server::tests::unresolved_columns_map_to_postgres_sqlstates` |
| Type mapping boundary | Uncast rank/row_number: LakeSoul maps UInt64 to NUMERIC, PG gives INT8; values are identical, different OIDs are checked separately | `window-native-types` |
| LakeSoul commit publication semantics | After an admin-side commit, build a barrier from the primary PG's partition version, snapshot, and committed data records; the first SELECT in the same READ COMMITTED transaction must see the new value, including the same Statement Parsed/Described/executed before the commit, with no polling SELECT | `read-committed-first-select`, simple + prepared binary, legacy + v2 |

`tests/support/state.rs`'s write-refusal snapshot reads the primary PostgreSQL's namespace, table_info/name/path, partition_info, and all data_commit_info (including uncommitted records) directly, then reads the three tables' values through the admin side and compares the warehouse directory and full file bytes. The service-under-test's own read cache or a successful reconnect cannot substitute for the authoritative check. Driver tasks of additional clients are also reclaimed by the harness.

`statement_timeout` also constrains SET itself; a connection with an extremely short budget is not guaranteed to complete an online increase within the original budget. This case closes its own short-budget connection; transaction/write-refusal recovery is verified by separate cases.

### Phase three · 3.1: storage semantics

The 27 new SQL cases run the same SQL through simple text and extended binary, compare against independent expectations and the PG final relation, preserve duplicate counts, and check column names, binary OIDs, and real decoding. The classification here is **final-relation checking of LakeSoul-specific semantics**, not a claim that PostgreSQL implements LakeSoul's merge/CDC write semantics.

| Storage contract | Consumer-visible error to catch | Specific cases |
| --- | --- | --- |
| Append-only preserves exactly identical rows across files | Erroneous deduplication reducing the bag, group counts, or aggregate values; NULL confused with empty string | `append-duplicate-rows-preserved`, `append-grouped-multiplicity`, `append-aggregate-multiplicity`, `append-empty-label-is-not-null`, `append-null-label-filter` |
| Merge across commits first, then evaluate non-key predicates | Old versions resurrect when the old value satisfies the predicate but the new one does not; key filters return old values or duplicate versions | `merge-superseded-value-filter`, `merge-updated-value-filter`, `merge-key-filter-projection`, `merge-one-latest-row-per-key` |
| Missing columns contribute nothing, explicit NULL overrides; a new key with no contributed value reads as NULL | Treating a missing column as NULL overriding the old value, filling NULL with zero, reading only the newest file; trusting storage NOT NULL causing wrong IS NULL/COUNT(col) | `partial-full-projection`, `partial-null-value-filter`, `partial-not-null-value-filter`, `partial-filter-after-merge-updated-value`, `partial-filter-on-omitted-column`, `partial-aggregate-counts` |
| Primary-key merge within a partition, same key independent across partitions | Erroneous global deduplication, partition value/filter mismatches, historical versions entering cross-partition aggregates or JOINs | `partition-same-key-independent`, `partition-pruned-latest`, `partition-nonkey-filter-after-merge`, `partition-cross-aggregate`, `partition-cross-join` |
| CDC tombstones removed after merge, and a later insert can reinsert the key | Leaking tombstones when the projection omits op; non-key filters resurrecting deleted/updated old rows; wrong delete/reinsert order; wrong aggregate/JOIN counts | `cdc-live-projection-drops-tombstones`, `cdc-deleted-key-key-lookup`, `cdc-non-key-filter-no-resurrection`, `cdc-reinserted-key-exposes-new-value`, `cdc-visible-version-accounting`, `cdc-change-column-groups`, `cdc-join-no-tombstone-leak` |

`tests/support/storage.rs` uses the existing `create_io_config_builder`, the native writer, and `LakeSoulTable::commit_flush_result`, with each write committed independently and awaited. It reads each newly published actual Parquet file, checks the physical column set and the multiset of original input rows, then checks that each partition's latest metadata snapshot spans multiple commits and that all active files really exist. Thus the full columns `(id,v,w)` from a partial update, the missing columns `(id,v)`, and the primary-key-only `(id)` really come from different physical schemas, and SQL INSERT's implicit NULL is not passed off as a missing column. Partition columns are omitted from physical files; their correct values are verified by real queries.

New fixtures are created before startup, and all tables are registered with the existing cleanup immediately; startup failures and suite failures must also clean up the new tables. Both success and failure emit physical proof and cleanup proof. It never waits for the catalog or data to be "eventually correct" by polling the SELECT under test, and it does not substitute full-plan text snapshots for result assertions.

### Phase three · 3.2: namespace → database, user tables fixed to public

The same real service process connects to two independent namespaces: both have `mapping_items`, but with alpha/beta data respectively, and each has a table that exists only in its own database. All namespaces and files are prepared before startup; no new reference PG database is created, the reference side's fixture schema is not treated as the external schema, and cross-database access is not simulated by renaming within a single connection. The following is **LakeSoul-specific catalog semantics**: it asserts results independently determined by fixtures/mapping contracts directly, and does not compare the reference connection's irrelevant `current_database()` or schema identity.

| Contract | Consumer-visible error to catch | Specific cases |
| --- | --- | --- |
| The connected database is the namespace, and the default user schema is public | Wrong identity returned, namespace treated as a schema; existing/new primary connections reading peer data after using a peer | `catalog_mapping_identity_*`, `catalog_mapping_unqualified_*`, `catalog_mapping_qualified_*` |
| Databases are discoverable, schemas do not leak namespaces | `pg_database` missing/duplicating controlled namespaces; `pg_namespace` exposing other user schemas or missing public/pg_catalog | `catalog_mapping_pg_database_primary/peer`, `catalog_mapping_pg_namespace_primary/peer`; the database list filters to its own names to avoid interference from concurrent suites, while the schema list is asserted completely |
| User table/column catalog ownership in the current database is correct | `pg_class` leaking another database's private tables, or a relation OID resolving to the wrong columns in `pg_attribute` | `catalog_mapping_pg_class_public_primary/peer`, `catalog_mapping_pg_attribute_primary/peer`; OIDs are used only in real JOINs, never hard-coded |
| Three-part qualified names work for the current database, and cross-database/namespace-as-schema is unreadable | Impersonating isolation with "all qualified names fail"; reading the other side's same-named or private tables; connection identity corrupted after rejection | `iso-own-catalog-*`, `iso-cross-schema-*`, `iso-cross-catalog-*`, `iso-foreign-unqualified/public-*` |
| search_path cannot bypass database isolation | Reading peer data after putting the peer namespace before public, or a setting leaking to another connection | `iso-search-path-*`; SHOW confirms the setting is recorded, then queries still return own data, the other side's private tables are still rejected, and existing peer/primary settings are unchanged |
| A nonexistent database is rejected at connection startup | Silently connecting to the default namespace, mistaking a transport error for a server rejection, or corrupting existing connections | `iso-unknown-database-startup`, checking the real ErrorResponse `FATAL XX000`, after which primary/peer still read their own data |

Query/catalog results run simple text and extended binary, checking column names, binary OIDs, and actual decoding. Cross-database/missing-table rejections cover simple execution and extended Parse respectively, both checking the current service's SQLSTATE `XX000`; after each rejection, the **first query** directly reads this connection's `public.mapping_items`, without reconnecting or sending a probe query first. This error code and the unknown-database `FATAL XX000` are recorded mapping boundaries, not claims of equivalence with PostgreSQL SQLSTATE.

The catalog contract replays `psql \d`'s column probe over the simple protocol using the table's advertised OID. It checks that the parser's join rewrite returns only that table's column names, formatted types, and default expressions, in column order.

`tests/support/catalog.rs` verifies that new tables' namespaces and published files really reside in the owned warehouse; the harness tracks the second namespace, every table in it, and all extra connection tasks, using the same normal/failure teardown. The connection helper retains the real `tokio-postgres::Error` source, and the startup SQLSTATE is not guessed from an error string. This only proves default public lookup, catalog ownership, and no-bypass; it does not promise arbitrary user schemas or full search_path resolution compatibility.

### Phase three · 3.3: vector codec, exact fallback, and ANN

`tests/support/vector.rs` creates three tables in its own namespace/warehouse: `vector_values` stores two fixed vectors and one NULL; `vector_plain` and `vector_ann` store the same 64 8-dimensional float32 inputs, and the latter automatically builds a single-bucket, nlist=4, 7-bit, L2, seed=42 index. Before the service starts, it decodes the real Parquet values one by one, resolves the committed header/segment list from the metadata index catalog, reads each segment payload, and checks file size, data-file coverage, 64 vectors, and at least two non-empty IVF clusters. The no-index table requires no shards in the control plane and no index directory on disk; SQL success or a non-empty directory alone is not index proof.

| Contract | Consumer-visible error to catch | Specific cases |
| --- | --- | --- |
| Dynamic vector type and real client codec | Hard-coded OIDs, Describe/catalog mismatch, wrong parameter or result byte format, NULL filled as an empty vector | `vector-type-discovery`, `vector-stored-binary/text`, `vector-indexed-stored-binary/text`; official `pgvector::Vector`; reference PG need not have the extension installed |
| Distance and NULL | Wrong L2, wrong `<#>` sign, cosine missing normalization, any NULL operand becoming a value/raising an error | `vector-distance-binary/text`, `vector-null-literal-binary/text`, `vector-null-stored-binary/text`; independent f64 algorithm over known f32 inputs, absolute tolerance `1e-9` for L2/negative inner product and `1e-12` for cosine, without modifying the common strict comparator |
| Rebinding the same Statement | Explicit `$1::vector(8)` or bare `$1` type inference failure, stale parameters, wrong NULL shape | `vector-parameter-explicit/bare`; two different vectors, NULL, the first vector, distances of actually stored rows, and result decoding |
| Explicit rejection and connection recovery | Mismatched dimensions computed over a common prefix, invalid text accepted, client-side local errors impersonating server rejection | `vector-reject-declared-dim-literal`, `vector-reject-bare-literal-dim`, `vector-reject-malformed-*`, `vector-reject-parameter-dim`, `vector-reject-bare-parameter-length`; the first read after each error directly reads this connection's fixture |
| Exact fallback when no usable index exists | Returning a candidate subset without a configured index, or using an L2 index for cosine | `vector-no-index-exact-route/top5`, `vector-incompatible-metric-exact-route/top5`; the final physical plan has no vector index node and does perform a real data scan, with an independent exact Top-5, text + binary |
| ANN proves both path and quality | Full scan impersonating ANN, or the index used but neighbor results wrong | `vector-ann-physical-index-route`, `vector-ann-controlled-recall-at5`; the final physical plan contains `LakeSoulVectorSearchExec`, recall@5=1 on the controlled corpus, text + binary; arbitrary ANN is not promised to match exact Top-K |
| Actual effect of probes and connection isolation | SET ignored, stale budget captured at prepare time, change leaking to an existing peer, restore ineffective | `vector-probes-*`; two connections and a K=64 Statement created before the change, nprobe=4 returns all 64 IDs, changing to 1 yields an ordered proper subset (locally observed 32 rows), and the existing peer still returns everything; switching both ways and restoring are verified |
| Invalid probes do not change execution state | Out-of-range/non-integer values accepted or polluting the last valid budget | `vector-probes-invalid-value*`; 0/32769/invalid text all give `22023` in simple and extended execution, and the first identical ANN Statement after the error still uses the original budget |

These are independent assertions of **LakeSoul vector protocol and index behavior**, not a diff against a reference PG with pgvector installed. The indexed table's `vec` returns the dynamic vector type directly; a `FLOAT[]` column without index configuration is still float4[], the codec cases explicitly project `vec::vector(8)`, and arbitrary float arrays are not claimed to become vectors automatically. Variable-length columns themselves declare no dimension; tests distinguish Parse/parameter-decoding rejection of explicit `vector(8)` from execution-time length checks for bare parameters. Current planning/execution errors are `XX000`, declared-dimension parameter decoding and invalid probes are `22023`, and not all error codes are claimed to equal pgvector's.

`EXPLAIN VERBOSE` selects only the final `physical_plan` row to inspect local nodes, does not snapshot the full plan, and does not treat logical markers as proof the index executed. Actual query results and changes in probes' candidate coverage together provide execution evidence; SET/SHOW echo is not proof probes took effect. SHOW values are verified in text/extended, and extended Describe also asserts `ivfflat.probes`/`text` consistency with the `Execute` response (`vector-probes-show-describe`); broader `SHOW` metadata is not claimed as verified.

**Scope remains limited:** the above are representative cases, not a compatibility promise for every SQL/type/storage-layout combination. The TPC-H workload below uses separate adjudication rules, and passing it does not imply PostgreSQL equivalence for arbitrary SQL.

### Phase four: strict TPC-H workload

`tpch_contract` creates eight real LakeSoul tables with the native `tpchgen-rs@7490bbd` UDTF and starts the PG service only after all are published. Defaults are SF 0.1/PK/Parquet; region/nation use one generated shard while the other tables use four fixed shards; the PK layout fixes two hash buckets, with one INSERT commit per table. Currency/quantity columns are DECIMAL(15,2), four integer columns are INT, keys are BIGINT, and dates are DATE.

Fixtures verify file ownership, commit snapshots, row counts, and physical types from authoritative metadata and actual Parquet footers. SF 0.1 has 866,602 rows total and 600,572 in lineitem; `pkmonth` additionally checks orders' 80 monthly partitions, lineitem's 84, and actual file coverage. All data and error-injection files live under this suite's namespace/temporary directory.

The strict entry point is `benchmark/driver/lsbench/strict_tpch.py`, reusing the existing wire client, q01–q22, and the SF 0.1/1/10 CSV answers, **without regenerating answers, modifying queries to accommodate results, or changing the original benchmark's sampled-exit behavior**. Q11's single template expands to `0.1`/`1.0`/`10.0` by SF, and integer division is not treated as the correct expectation.

- Each complete run executes all 22 queries through simple text and extended text separately; extended is **not binary codec evidence**. The session fixes UTC/ISO-YMD/UTF8/four execution partitions.
- Exit 0 requires each selected query ID to execute exactly once, with expected/attempted/completed/matched all consistent, and checks the full wire response and collected row counts; there is no warmup, retry, or reconnect.
- Missing answers exit 2 during precheck; wrong numeric answers exit 1; after a SQL error, a succeeding next query still exits 1; after a timeout, remaining queries are marked not executed and exit 1. These four real-subprocess negative cases run in every target, and the error reason, SQLSTATE, and completion ledger are readable from JSON.
- Only this workload uses absolute error ≤0.01 or relative error ≤1e-6 against reference values, positional column matching, CSV empty fields/trailing spaces, and ORDER BY ties rules. The core `support::compare` still compares values, NULLs, text, and binary types exactly and is unaffected. This is a TPC-H-derived regression, not an official TPC-H score or full PG compatibility certification.

| CI entry | SF | Layout and execution | Merge and protocol |
| --- | --- | --- | --- |
| PR/daily `rust-ci.yml` | 0.1 | PK, single coordinator | legacy/v2; simple/extended text |
| Sunday scheduled `tpch-compat.yml` | 1 | PK single-node, nopk two-worker, pkmonth two-worker | legacy/v2; both text protocols |
| Manual `tpch-compat.yml` | optional 0.1/1/10 | Same three combinations | Same |

Two workers means two real Flight gRPC services using the same owned warehouse; the coordinator discovers them statically and disables local fallback. Before execution it actually runs `EXPLAIN ANALYZE`, and there must be a remote stage with two tasks, network shuffle, and runtime metrics. Unpartitioned PK scans stay local and are not passed off as remote coverage. Worker tasks, RPC ports, and the Python driver subprocess are likewise reclaimed.

```sh
# Reproduce one expanded combination locally; the harness still creates, commits, and cleans up the data itself.
LAKESOUL_TPCH_SCALE=1 LAKESOUL_TPCH_LAYOUT=nopk LAKESOUL_TPCH_WORKERS=2 \
  LAKESOUL_IO_USE_V2_MERGE=true \
  cargo -q test -p postgres-lakesoul --test contracts tpch_contract -- --nocapture
```

For the standalone CLI's usage and report contract against existing data from the same source, see the [driver README](benchmark/driver/README.md#strict-tpc-h-regression-gate). The CLI's `--layout` is a data label; only the automatic fixture provides metadata/physical proof of the actual storage layout.

### Phase seven: DDL (`CREATE TABLE`/`DROP TABLE`)

DDL is handled by the statement hook in `src/ddl.rs`, bypassing both DataFusion's own DDL planning and admin-side SQL. `CREATE TABLE` constructs a provider with the same `LakeSoulTableProvider::new_from_create_external_table` used internally by the service. Outside a transaction block it publishes metadata through `SchemaProvider::register_table`; `DROP TABLE` goes through the cascading delete of `SchemaProvider::deregister_table`. Inside a block both are staged in `DdlChanges`, the connection-local catalog overlay makes them visible to later statements, and `COMMIT` publishes them through the metadata changeset. The table path is fixed to `{warehouse}/{namespace}/{table}`, and clients do not provide `LOCATION`, so tables in different PG databases cannot land in the same directory. Table and column names are folded to lowercase per PG rules (unquoted); quoted names whose folding would change them are rejected outright: the provider itself folds schema, column names, and `table_info.table_name`, so accepting such names would mean a silent rename, while `table_info`'s `partitions`, `table_path`, and subsequent reads/writes all depend on that single identity.

`PARTITIONED BY` is this service's LakeSoul SQL extension: it partitions by the values of existing columns, not PostgreSQL declarative partitioning:

```sql
CREATE TABLE partition_items (
    part INTEGER NOT NULL,
    id BIGINT PRIMARY KEY,
    val TEXT
)
PARTITIONED BY (part)
WITH (hash_bucket_num = 4);
```

Multiple partition columns are supported, with declaration order preserved; partition columns and primary keys are declared separately, `hash_bucket_num` controls hash bucketing within each partition, and global primary-key uniqueness across partitions is not promised. Omitting `file_format` still uses `vortex-compact`. No PG child tables or partition bounds are created, and client `LOCATION`/`STORED AS` is not exposed.

| Contract | Verified scope | Specific cases |
| --- | --- | --- |
| LakeSoul table-creation semantics | After creation, the `table_info` row's namespace is the connected database, `table_path` is `{namespace}/{table}` under this warehouse, primary-key columns are written to `partitions` (`;id`), `hashBucketNum` defaults to 4, `file_format` defaults to `vortex-compact` (when `WITH (file_format = ...)` is omitted); tables without a primary key have no `hashBucketNum`; visible in `pg_class`, `SELECT` returns zero rows, and column OIDs are INT8/TEXT/NUMERIC/TIMESTAMPTZ; a new connection sees the same | `create_table_publishes_metadata` |
| LakeSoul partition DDL | simple and extended `PARTITIONED BY (col, ...)` reference existing columns and support no-PK tables, PK tables, multiple columns, and identifier folding; `table_info.partitions` preserves declaration order (e.g. `region,part;id`); Parse publishes no table, CREATE pre-creates no subpartitions, DROP removes table metadata | `partitioned_by_creates_range_partitions` |
| Partition declaration rejections | Undeclared partition column `42703`, duplicate partition column after folding `42701`, partition item with a type/mixed-case quoted name `0A000`; expressions and empty lists are rejected by the upstream parser (the current error mapping does not guarantee PG `42601`); PG `PARTITION BY RANGE/LIST/HASH` and `PARTITION OF ... FOR VALUES` remain `0A000`; both simple and extended Parse reject, and authoritative metadata and file bytes are unchanged | `partition_ddl_rejections_leave_no_trace` |
| PG conflict semantics | Same-name `CREATE TABLE` returns `42P07` and leaves the original table untouched; `IF NOT EXISTS` succeeds with an unchanged `table_id` and still 1 metadata row; when the table exists, `IF NOT EXISTS` with a different column declaration also leaves the original schema unchanged | `duplicate_and_if_not_exists`, `if_not_exists_keeps_the_existing_schema` |
| `DROP TABLE` cascade | Counts by the captured `table_id` before the drop (`1/1/1/0/0`); afterwards the same `table_id` has zero rows in `table_info`/`table_name_id`/`table_path_id`/`partition_info`/`data_commit_info`, and `pg_class` no longer lists it; a second `DROP` gives `42P01` | `drop_table_removes_metadata` |
| `IF EXISTS` idempotence | `DROP TABLE IF EXISTS` on a nonexistent table succeeds; the same holds with multiple names in one statement | `drop_absent_and_if_exists` |
| Multi-name `DROP` all-or-nothing | `DROP TABLE a, missing` gives `42P01`, `DROP TABLE a, nosuchschema.b` gives `3F000`, and in both cases `a` and its metadata remain unchanged; all names are validated before the first deletion | `drop_table_is_all_or_nothing` |
| Identifiers | Unquoted names fold to lowercase: `Orders(ID, Label)` creates `orders`, `partitions` is `;id`, the path ends with `/orders`, and `pg_class`/`SELECT` column names are `id/label`; `"Orders"`, `"../../outside"`, `"/tmp/outside"`, `"escaped?x=1"`, and the column name `"a,b"` all give `0A000` and publish no metadata | `identifiers_are_folded_and_contained` |
| `WITH` options | `hash_bucket_num`/`file_format`/`append_only`/`use_cdc`/`lakesoul_cdc_change_column` are written to table properties (measured explicit values land as `hashBucketNum`/`file_format`/`appendOnly`/`use_cdc`/`lakesoul_cdc_change_column`, not overridden by the `vortex-compact` default; `vortex_row_block_size`/`vortex_data_block_target_bytes` shape only the columns declared in `vector_index_columns`, which `CREATE TABLE` here cannot declare, so they are `0A000` at Parse by the same rule as `ALTER TABLE ... SET` (an invalid value is still `22023`); `append_only`/`use_cdc` accept `true`/`false` (case-insensitive, canonicalized to lowercase). `append_only` at the INSERT layer still only persists, and UPDATE is explicitly rejected for append-only tables; `use_cdc` and the change column are **live semantics**: the write side enables `stable_sort`, and the read side filters `change column != 'delete'` after merge, with `delete` rows acting as tombstones and a later `insert` able to revive the key; the change column must be a declared column, and when `use_cdc = true` is given without one it defaults to `rowKinds` (column names fold at this layer, so the property stores `rowkinds`)); the old spellings `hashbucketnum`/`hashBucketNum` are rejected as `0A000` in both simple and extended | `options_and_column_types`, `cdc_options_reach_properties`, `refusal_matrix_creates_nothing`, `extended_protocol_creates_and_drops` |
| Explicitly rejected, no side effects | `CREATE TABLE AS`, `TEMPORARY`, `OR REPLACE`, `INHERITS`, `PARTITION BY`, `NUMERIC` without precision or above 76 digits, `INTERVAL`, `INET`, `TIMESTAMP(1/2/4/5)`, `TIME(1/2/4/5)`, multidimensional arrays, `DEFAULT`, `UNIQUE`, `CHECK`, `FOREIGN KEY`, `DEFERRABLE` and other constraint features, `FLOAT(0)`, unknown `WITH` options, three-part qualified names, `CREATE SCHEMA`, `DROP VIEW` are all `0A000`; duplicate column `42701` (also two names that differ only in case in any script, such as `Ä` and `ä`, which Spark would resolve as one column; see `lakesoul_common::schema_evolution::column_names_collide`), duplicate column in the primary key `42P16`, primary key referencing a nonexistent column `42703`, `NULL`/`NOT NULL` conflict `42601`; `hash_bucket_num = 0` and `-1`, `append_only = 'yes'`, `use_cdc = 'maybe'`, and `use_cdc = true` without a declared change column give `22023`; `lakesoul_cdc_change_column` pointing at a nonexistent column gives `42703`; a nonexistent schema gives `3F000`; after each rejection the connection can still query, and no metadata is published or appears in `pg_class` | `refusal_matrix_creates_nothing` |
| Extended protocol | `CREATE`/`DROP` via extended Parse/Execute behave identically to simple; AST-decidable rejections (CTAS, `INET`, unsupported precision) return `0A000` at Parse, while `DROP`'s schema resolution is deferred to Execute like PG (`3F000`) | `extended_protocol_creates_and_drops` |
| Prepared-plan invalidation (same-connection DDL) | After a successful same-connection `CREATE TABLE`/`DROP TABLE`, the connection's `SettingsGeneration` advances (once per statement; rejections do not advance); a previously Parsed prepared statement is replanned on its next `Execute`: after `DROP`, execution reports `42P01`, and after `DROP` + same-name `CREATE` it binds the new table; rejected DDL does not affect existing plans | `same_connection_ddl_replans_prepared_statements` |
| Cross-connection catalog binding boundary | A prepared statement binds catalog objects at Parse. After another connection's `DROP`, this connection's old plan still executes the original `table_id`: the scan finds no committed files and returns zero rows rather than `42P01`; only a new Prepare sees the deletion, whose SQLSTATE is the catalog resolution boundary `XX000`. After another connection's `DROP` + same-name `CREATE`, the old plan still reads the old `table_id` (no rows), and a new Prepare reads the new table. An already Parsed `INSERT` resolves its target from metadata at Execute, and reports `42P01` if the target was dropped | `cross_connection_drop_keeps_the_bound_plan`, `cross_connection_drop_and_recreate_keeps_the_bound_plan`, `insert_contract::prepared_insert_into_dropped_table_leaves_no_state`; classified as `lakesoul-catalog-binding`, not claimed as PG equivalent |
| Data freshness | Data commits differ from DDL: Parse only produces a logical plan, and the physical scan re-lists files at every `Execute`, so committed data needs no new Prepare; the first SELECT in the same READ COMMITTED transaction already covers that guarantee | `session_contract::read-committed-first-select` |
| Transaction boundary | Table DDL is staged inside `BEGIN`: `CREATE`/`DROP`/`ALTER TABLE` publish at `COMMIT` in the same metadata transaction as the block's data, later statements of the block see the pending definition, and `ROLLBACK` leaves no metadata or files behind. `CREATE INDEX`/`REINDEX`/`TRUNCATE` remain `0A000` inside a block | `ddl_is_staged_inside_a_transaction`, `transaction_contract` |
| Simple query batch | A multi-statement simple-query message outside an explicit block runs in one implicit transaction: INSERT/UPDATE/DELETE stage and commit together, and a later failure rolls back earlier successful statements, their files and their settings changes; DDL mixed into such a batch is still refused with `0A000` (`implicit transaction blocks do not support DDL`), and splitting it into separate messages makes the same statements succeed. `SET`/`RESET ROLE`, `GRANT`/`REVOKE`, `ALTER USER` and policy statements take effect immediately: a message containing one and no write runs statement by statement without the implicit transaction, and combining one with a write is refused with `0A000` before the first statement | `implicit_batch_is_one_transaction`, `simple_query_batch_with_ddl_is_refused`, `alter_is_refused_in_a_simple_query_batch`, `access_control_statements_in_a_simple_query_batch` |

Known boundaries: the refusal matrix and `Parse`-stage validation cover the AST-decidable parts (types, options, constraints, missing schema, unconfigured warehouse), while an existing table is an execution-time `42P07`, matching PG; a direct simple `SELECT` on a dropped table is still the catalog resolution boundary `XX000` (see phase three · 3.2), not `42P01`. After same-connection DDL, `Execute` of an old prepared statement first checks catalog binding and reports `42P01` (see "Prepared-plan invalidation (same-connection DDL)"); cross-connection DDL does not advance this connection's generation, so the old plan continues executing its original binding and requires a new Prepare, as described in "Cross-connection catalog binding boundary". Data commits are not subject to this restriction: the physical scan re-lists files at every `Execute`, so new commits need no new Prepare.

Column type mapping covers the scalar types above plus `uuid`, one-dimensional arrays of supported scalar types, `time(p)`/`timestamp(p)` for Arrow units 0/3/6, `money` (stored as `Decimal128(19,2)`), and `numeric(p,s)` up to 76 digits (`Decimal256`). `varchar(n)`/`char(n)` length and `numeric(p,s)`/`time(p)`/`timestamp(p)` typmods survive in field metadata and are reported through `pg_attribute`; length and precision are enforced on writes. `char(n)` blank padding and trailing-space comparison are not emulated, and timestamp fractions beyond the selected Arrow unit are truncated rather than PostgreSQL-rounded. `uuid` is stored as canonical UTF-8 text with a `pg.type=uuid` marker; the wire layer reports the UUID OID and converts to 16 bytes for binary clients. Arrays are one-dimensional and cannot be primary keys or partition columns. `interval` and `inet` are not column types: interval expressions still work, but Parquet/Vortex cannot persist Arrow intervals and Arrow has no inet type. `json`/`jsonb` columns are stored as `Utf8` with the Arrow canonical `arrow.json` extension and a `pg.json` marker; `jsonb` is canonicalized on the PostgreSQL wire and subscription paths, and `->`/`->>`/`#>`/`#>>`/`?` are available. `CREATE TABLE AS` is unsupported by product decision (not pending implementation): it is rejected outright at Parse, creating no empty table, publishing no metadata, and appearing nowhere in `pg_class`. The table path and table property choices for DDL are determined by the service; clients cannot override them with `LOCATION`/`STORED AS`; an immediate multi-name `DROP` is not transactional at the metadata level, and after validation passes, a mid-way cascade failure may still leave a partial result; inside a block all names are one changeset.

#### `ALTER TABLE` (schema evolution)

`ALTER TABLE` is answered by the same hook, with the policy in `src/alter.rs` and the shared rule in `lakesoul_common::schema_evolution` (the one every LakeSoul writer should apply). A LakeSoul table has one current schema; every file keeps the schema it was written with, and readers match columns **by name**, cast each file to the table type, and read absent columns as NULL. So only changes every engine can follow without rewriting a file are accepted:

```sql
ALTER TABLE t ADD [COLUMN] [IF NOT EXISTS] note TEXT [NULL];      -- appended, nullable, no default
ALTER TABLE t ALTER [COLUMN] qty [SET DATA] TYPE BIGINT;           -- lossless widening only
ALTER TABLE t ALTER [COLUMN] qty DROP NOT NULL;                    -- non-key columns
ALTER TABLE t SET (vortex_row_block_size = 4096);                  -- vector index columns only
ALTER TABLE t RESET (vortex_row_block_size);
```

Widenings: `smallint -> integer | bigint`, `integer -> bigint`, `real -> double precision`, `numeric(p,s) -> numeric(p',s')` with `s' >= s` and `p'-s' >= p-s` (including `Decimal128 -> Decimal256`), `varchar(n) -> varchar(m)`/`char(n) -> char(m)` with `m >= n`, and `time(p) -> time(q)`/`timestamp(p) -> timestamp(q)` with `q >= p`; the same type is a no-op. Several actions in one statement are validated together and published together, or not at all. The new definition is published by `MetaDataClient::alter_table_definition`: one metadata transaction locks the `table_info` row `FOR UPDATE`, requires it to still be the definition that was validated, and rewrites `table_schema` (Arrow-Java JSON, readable by Spark/Flink) together with its Arrow IPC mirror and hash, and/or `properties`; `domain` and every other property are kept.

| Contract | Verified scope | Specific cases |
| --- | --- | --- |
| Added columns read NULL in old files | Primary-key (including an upsert over an old key), append-only and range-partitioned tables: rows written before `ADD COLUMN` read NULL, rows written after carry the value, in text and binary; the IPC mirror still matches `table_schema` | `alter_add_column_reads_null` |
| Widening | `int -> bigint`, `smallint -> int`, `numeric(10,2) -> numeric(14,3)`, `real -> double` in one statement; OIDs become INT8/INT4/NUMERIC/FLOAT8, old values are preserved, values only the wider type holds are accepted, `sum` spans old and new files | `alter_widens_types` |
| `DROP NOT NULL` | NULL into a `NOT NULL` column is `23502` before and accepted after | `alter_drop_not_null` |
| Options | `SET` stores `vortex_row_block_size`/`vortex_data_block_target_bytes` on a Vortex table declaring `vector_index_columns`, the only columns those options shape (the meaning the Python SDK and DataFusion give them); on a table without one, or a Parquet table, `SET` is `0A000` and changes nothing, since writers would ignore the value; `RESET` (rewritten to the internal `SET (k = NULL)` form, since sqlparser has no `ALTER TABLE ... RESET`) removes only its key, also over the extended protocol; `hashBucketNum` is kept | `alter_set_reset_options` |
| Refusal matrix, no side effects | `0A000`: `DROP COLUMN`, `RENAME COLUMN`, `RENAME TO`, `ADD COLUMN ... NOT NULL / DEFAULT / PRIMARY KEY / UNIQUE`, unsupported types; array primary keys/partition columns, `SET NOT NULL`, `SET/DROP DEFAULT`, `TYPE ... USING`, a non-widening type change, any change to a range-partition or CDC column, the layout options (`hash_bucket_num`, `file_format`, `append_only`, `use_cdc`, `lakesoul_cdc_change_column`) and unknown options, constraints, `OWNER TO`, `SET LOCATION`, a statement mixing a refused action with an accepted one. `42P16`: any change to a primary-key column. `42701`: duplicate column, compared like Spark compares names case-insensitively, Unicode included (`ä` next to `Ä`; with `IF NOT EXISTS` too, since the column asked for does not exist), and `ADD COLUMN IF NOT EXISTS` naming a column of another type; of the same name and type it is a `NOTICE` and a no-op. `42703`: unknown column. `42P01`: absent table (with `IF EXISTS` a `NOTICE`). `3F000`: a schema other than `public`. `22023`: an invalid option value. Each refusal leaves `table_info` byte-identical and the connection usable | `alter_refusal_matrix_changes_nothing` |
| Owned tables | An IVM table (`lakesoul.ivm.*` properties) and the target of an existing subscription are `0A000`; the latter succeeds once the subscription is gone. A foreign (federation) table is `0A000` | `alter_owned_tables_are_refused` |
| Commit boundary | Like `CREATE`/`DROP`: `0A000` inside `BEGIN` and in a multi-statement simple query | `alter_is_refused_in_a_batch_and_a_block` |
| Concurrent redefinition | ALTER waits for a client transaction already using the table; its staged write commits before the new definition is published, and old rows remain readable with NULL in the added column | `alter_waits_for_a_block_using_the_definition` |
| Prepared statements | A successful `ALTER` advances this connection's settings generation through the same path as `CREATE`/`DROP` (proven by `same_connection_ddl_replans_prepared_statements`); a peer's does not (cross-connection catalog binding boundary above). An `INSERT` resolves its target at `Execute`, so one prepared before the `ALTER` - on this connection or a peer - writes against the new definition (an `INSERT` of NULL into a column whose `NOT NULL` was dropped succeeds), as does a fresh statement | `alter_replans_prepared_statements` |
| Result types of prepared statements | A replan must not change a result the client already described: after a same-connection `ALTER` widens a selected column (`int4` -> `int8`) or `SELECT *` gains a column, `Execute` of the earlier statement is `0A000` "cached plan must not change result type" (as PostgreSQL), on every later `Execute` too, instead of sending rows the client decodes with the old types; a statement whose result columns are unchanged is replanned and runs, and a fresh Prepare describes the new types. The comparison is on column names and PostgreSQL types as `Describe` reports them, so Arrow-only differences (`Utf8`/`Utf8View`, nullability) do not refuse a replan; it applies to every replan (`SET`, `DROP` + `CREATE`), not only `ALTER` | `alter_keeps_described_result_types` |

Boundaries: there is no schema history, so time travel reads old snapshots with the current schema; an added column reads NULL in older files (no DEFAULT backfill); evolution is never materialized - old-schema files keep their type until a rewrite, and per-file schema inference stays part of planning; `DROP COLUMN`/`RENAME COLUMN` would need column ids in the metadata and every engine, a separate design. A plain autocommit `INSERT` publishes without comparing the table definition, so one planned before a concurrent `ALTER` still commits: its files lack the added column (read as NULL) or carry the narrower type (cast on read), which the rule above makes safe; `UPDATE`, upserts and transaction blocks compare the definition and report `40001`. Metric: `lakesoul_alter_table_total{outcome}` counts `ALTER TABLE` statements as `applied`, `noop`, `refused`, `conflict` (`40001`) or `error`; a statement refused at Parse is counted there, once.

**One rule for every in-tree writer.** The PostgreSQL and MySQL subscribers and the IVM runtime apply their schema changes through the same `check_evolution` and publish them through the same identity-checked `alter_table_definition`: a concurrent redefinition makes them re-read the target and evolve again once, then fail, instead of overwriting it; the Arrow IPC mirror is rewritten, not cleared. The subscribers keep their own source-driven rules on top (exact primary-key type, text CDC column, no column with a source default; the MySQL subscriber never changes a target type, a source type must already fit). `MetaDataClient::update_table_schema` remains for external callers and is unchecked.

**Spark parity.** Spark's `ALTER TABLE ... CHANGE COLUMN` (`canChangeDataType`) accepts any type change `Cast.canCast` allows, wider than this rule. A Spark-changed column the Rust reader can still cast reads fine; files whose types cannot be cast to each other make every scan of the table fail with `42804` (datatype_mismatch, naming the column; a failure while casting a single batch is still `XX000`). Tightening Spark to the same list is a separate follow-up.

### Phase eight: INSERT

`INSERT` is handled by `InsertStatementHook` in `src/insert.rs`, which takes over the statement at both Parse and Execute, then hands it to DataFusion's own DML planning and the LakeSoul sink. Writes still commit once per statement: `INSERT INTO t VALUES (...)` (multi-row), `INSERT INTO t SELECT ...`, explicit column lists, and `$n` parameter binding share the same path. The success tag is `INSERT 0 n`, where `n` is the number of rows the sink actually wrote.

| Contract | Verified scope | Specific cases |
| --- | --- | --- |
| Writes, visibility, and metadata | After a multi-row `VALUES` write to an append table, both the same connection and new connections can read immediately; one `INSERT` produces exactly one committed `data_commit_info` and one `partition_info` (first version is 0); committed files exist in this warehouse | `insert_contract::plain_insert_writes_rows_metadata_and_files` |
| Extended protocol and parameters | A prepared `INSERT` with an explicit column list declares parameter types (primary key `int8`), and the same Statement bound and executed twice in a row yields correct row counts and results | `insert_contract::parameterized_insert_executes_twice` |
| Primary-key conflict semantics | A plain `INSERT` into a PK table hitting an existing key returns `23505` without overwriting or committing; the authoritative snapshot is completely identical before and after the failed statement | `insert_contract::duplicate_key_leaves_no_state` |
| NOT NULL | `INSERT ... VALUES` with a literal NULL for a `NOT NULL` primary-key column returns `23502` and commits no files or metadata, in both simple and extended protocols | `insert_contract::not_null_violation_is_23502` |
| `ON CONFLICT DO NOTHING` | Conflicting rows are discarded and non-conflicting rows are written, with the tag counting only actually inserted rows; existing keys' values are unchanged | `insert_contract::on_conflict_do_nothing_skips_conflicts` |
| `ON CONFLICT DO UPDATE` | The existing "all columns `EXCLUDED`, each non-key column `= EXCLUDED.col`" form remains compatible with a whole-row replace; general partial-column/expression/conflict-`WHERE` forms are covered by "General UPSERT" below | `insert_contract::on_conflict_do_update_replaces_the_row`, `upsert_contract::upsert_contract` |
| Atomic multi-partition publication | When one `INSERT` writes 3 range partitions, all rows become visible at once; each partition has one committed `data_commit_info`, `partition_info` has 3 rows all at version 0, and all committed files exist | `insert_contract::multi_partition_insert_publishes_atomically` |
| Real IO after PG partition DDL | simple PG DDL with default `vortex-compact` and extended PG DDL with explicit Parquet; PG INSERT writes across partitions, verifying authoritative partition versions, commit descriptions, and actual file directories; filtering, aggregation, and same-key independence across partitions; after a backend second `INSERT OR REPLACE` commit, PG reads the exact merged rows in the same partition; MOR/append scans remain correct when the multi-column partition order differs from the schema order | `partitioned_table_created_by_pg_writes_and_merges`, `extended_partitioned_table_writes_parquet`, `multi_column_partition_order_is_preserved` |
| Explicitly rejected, no side effects | `RETURNING` on a plain `INSERT`, non-primary-key conflict targets, nonexistent table `42P01`, cross-database `3D000`, cross-schema `3F000`; the authoritative snapshot is unchanged after each rejection. A write inside a `BEGIN` block or a multi-statement simple-query implicit transaction is staged instead of rejected (see "Phase ten: transactions"). `DO UPDATE`'s own rejection boundaries are in "General UPSERT" below | `insert_contract::refusal_matrix_changes_nothing` |
| Source analysis and PG SQLSTATE | Before planning, the source is analyzed per PG semantics: column-count mismatch `42601`, assignment type mismatch `42804`, string literal not convertible to the target type `22P02`, with SQLSTATE identical to the reference PostgreSQL on both simple and extended paths; when column-list-less `VALUES` and `SELECT` have fewer columns than the table, NULLs are appended per default-value semantics and the write succeeds; `VALUES ('42')`, `SELECT '42'`, and the mixed projection `SELECT id, '7'` written into `INTEGER` yield 42/42/7 respectively; the authoritative snapshot is unchanged before and after each rejection | `insert_contract::insert_analysis_matches_postgres` |

Semantic boundaries (LakeSoul-specific; PG equivalence is not claimed):

- Primary-key tables are merge-on-read. A plain `INSERT` is insert-only, and a duplicate key raises an error rather than PG's "delete then insert"; `ON CONFLICT DO NOTHING` filters conflicting rows on the sink side. The existing "all columns + each column `= EXCLUDED.col`" form of `ON CONFLICT DO UPDATE` still maps to a whole-row replace; the general partial-column, old-value/`EXCLUDED` expression, and conflict-`WHERE` forms use the read-modify-write planner described under "General UPSERT" below, where their boundaries are listed.
- A range-partitioned table's primary key is unique only within a partition; PG's plain `INSERT` allows the same key in different partitions, but a duplicate key within the same partition is still `23505`. PG `ON CONFLICT` on partitioned tables is currently still `0A000`; the cross-commit merge above is verified via backend `INSERT OR REPLACE` and cannot be taken as evidence that PG partitioned-table upsert is supported.
- One statement on a non-PK range-partitioned table may write multiple partitions. The commit puts all `DataCommitInfo` into one PostgreSQL transaction and publishes all partition versions at once; readers see only the whole statement. Parquet files are written to object storage before metadata; a failed or cancelled statement (including a metadata publication failure) deletes this run's attempted files, and orphan files left by a process crash are handled by GC—the file layer is not atomic.
- Cancellation: if the result stream is dropped before the commit starts, nothing is published and files are cleaned up; once metadata commit has begun it cannot be interrupted (single transaction, millisecond scale).
- Concurrent write conflicts: when snapshot validation finds a partition version advanced by another writer, `40001` is returned (retryable) rather than `23505`—at this step LakeSoul cannot distinguish "same-key conflict" from "any concurrent commit", and the client only gets `23505` after retrying. An indeterminate commit result (`InsertCommitOutcomeUnknown`) remains server-side `XX000`, and files are retained.
- Post-commit maintenance failure: if automatic vector/text index construction fails after a successful metadata commit, the statement still returns an error, but the rows are already committed and visible. Clients must not treat such a failed INSERT as not having taken effect.
- `ON CONFLICT DO UPDATE` with the source repeating the same primary key is judged row by row by "does the later input hit a row this command already inserted or updated": a hit gives `21000` (`ON CONFLICT DO UPDATE command cannot affect row a second time`) and publishes nothing for the whole statement; the check precedes the later row's own conflict `WHERE`, but a row skipped by an earlier `WHERE` and therefore unmodified can be updated by later input. `DO NOTHING` still discards duplicate rows without error, like PG. Acceptance status and boundaries are in "General UPSERT" below, with the evidence in [UPSERT_CONTRACTS.md](UPSERT_CONTRACTS.md).
- Transactions: a write inside a `BEGIN` block is staged and published by `COMMIT` (deferred publication, see "Phase ten: transactions"). A multi-statement simple-query batch outside an explicit block runs in one implicit transaction: its INSERT/UPDATE/DELETE statements commit together, and a later failure rolls back earlier statements, files and settings; DDL mixed into such a batch stays refused with `0A000`.
- For LakeSoul tables, `INSERT ... VALUES ... RETURNING` accepts target columns (optionally aliased) or `*`. The `VALUES` input is limited to literals, parameters, and supported forms such as casts of those values. `RETURNING` evaluates the source a second time, before the write, so `INSERT ... SELECT ... RETURNING` is accepted only for a source that reads no table and calls only immutable functions (for example `SELECT` of literals or parameters); a source that reads a table, or has a volatile or stable function or a subquery, is `0A000` (the same source without `RETURNING` still inserts). Computed expressions in the `RETURNING` list are not supported. `ON CONFLICT DO NOTHING ... RETURNING` returns only the proposed rows whose key had no committed match, keeping the first source row for a repeated key, and is covered under the upsert boundaries below.
- Source analysis: before planning, the source is checked per PostgreSQL semantics. When the number of expressions in an explicit column list differs from the list, or a column-list-less `VALUES`/`SELECT` is wider than the table, the result is `42601` (`more expressions than target columns`); when an explicit column list is wider than the source, `42601` (`more target columns than expressions`); when a column-list-less `VALUES` or `SELECT` is narrower than the table, NULLs are appended per PG default-value semantics (there is currently no `DEFAULT`, so NULL is appended). Untyped literals and typed expressions are handled separately: bare literals in `VALUES` rows and in `INSERT ... SELECT` projections are resolved against the target column, with string literals converted and failure as `22P02` (`invalid input syntax for type ...`); typed expressions such as numeric/boolean literals, function and `CAST` expressions, and column references in `SELECT` projections are checked against the PG assignment cast matrix, with violations as `42804` (`column "c" is of type X but expression is of type Y`). The matrix covers within numeric families and numeric→string, boolean→boolean/string, text→text, within date/timestamp families and →string, and bytea→bytea/string; unlisted source types are always `42804`. String length overflow (`22001`) and varchar(n)/char(n) length validation are out of scope; when a `SELECT` projection contains a `*` wildcard, column positions cannot be mapped from the AST, so that case falls back to planning-time type checking and does not claim full equivalence with PG's untyped-literal rules. This analysis does not change `SELECT` expression conversion: `SELECT 'abc'::int` remains the recorded `XX000` mapping boundary (see the "Error mapping" row in phase two). Duplicate primary keys within an upsert statement produce `21000` when a later input hits a row this command already inserted or updated; see "General UPSERT" below.
- Runtime value failures in writes keep PostgreSQL's class on `INSERT`, `UPDATE` and upsert, including their `RETURNING` evaluation and writes on a worker: a value that does not fit its target type (an integer or float narrowed out of range, a decimal over its precision) is `22003`, a value that does not convert `22P02`, and division by zero `22012`. Integer `+`, `-`, `*` and unary `-` raise on overflow instead of wrapping around: after type coercion they are planned as checked functions (`lakesoul_checked_add` and siblings, also registered on workers and in IVM refresh sessions, which re-parse stored view expressions), so a write fails with `22003` and a `SELECT` fails as well (reported as `XX000`, see "Error mapping"). Federated tables evaluate a filter that contains such arithmetic locally instead of pushing it to the remote database. `LAKESOUL_CHECKED_INTEGER_ARITHMETIC=0` restores DataFusion's wrapping arithmetic. Known boundary: DataFusion types a bare integer literal as `BIGINT`, so `int4_col * 2147483647` is computed in `BIGINT` where PostgreSQL overflows `int4`; write `CAST(2147483647 AS INTEGER)` for PostgreSQL's typing.

#### General UPSERT

The general form of `ON CONFLICT ... DO UPDATE` is planned by `lakesoul-datafusion::planner::upsert` and shares the fixed primary-database snapshot and exact-version publication with UPDATE; `insert.rs` only analyzes and infers parameter types at Parse, then re-checks the target identity, binds this execution's parameters, and captures the snapshot at Execute. `tests/contracts/upsert_contract.rs` and the native `tests::sql_upsert_tests` are this section's regressions; legacy/v2, simple/extended, local and real dual-Flight-worker (fallback disabled), and vector/text index scenarios have all been exercised, with evidence and the matrix in [UPSERT_CONTRACTS.md](UPSERT_CONTRACTS.md). Unlisted shapes are still rejected with `0A000` or an existing SQLSTATE.

First-delivery boundaries (code facts; the regressions are this section's matrix and the native `tests::sql_upsert_tests`):

- The target must be a LakeSoul table that is non-CDC, has a primary key, is not range-partitioned, uses overwrite-style merge, and is not `appendOnly`; `SET` cannot modify primary-key or partition columns (`0A000`).
- Partial `INSERT` column lists and partial `SET` are supported: unassigned columns keep the old row, and an explicit `NULL` overrides. `EXCLUDED` is the complete would-be inserted row after the existing INSERT padding rules, not just the explicitly listed columns. When every assignment is a plain `col = EXCLUDED.col` and the INSERT supplies every key, the physical write is **sparse**: only the keys and written columns are present in the data file, and LakeSoul partial-file merge preserves the other columns. When the INSERT lists only keys and assigned columns (and every `NOT NULL` column is a key or assigned) and the statement has no `RETURNING`, the commit is a rebaseable `MergeCommit`. A listed column without an assignment is written too, carrying the old row's value on a conflict or the INSERT value for a new key, so that statement keeps strict CAS and reports `40001` on a concurrent write instead of reverting it. Any assignment that reads the old row (for example `n = t.n + EXCLUDED.n`) or a conflict `WHERE` keeps the full-row write and strict CAS, so a concurrent increment is still reported as `40001` instead of being lost.
- `SET` and conflict `WHERE` support constants, old values, `EXCLUDED` expressions, and multi-column assignments against the same old row; same-value updates still count, a conflict `WHERE` that is false/NULL skips the row without counting, and new keys are not filtered by that `WHERE`. A bare string literal written directly (optionally parenthesized) in a conflict `WHERE` is treated as PG `unknown` and evaluated in boolean context (`'true'`/`'false'` take effect, invalid spellings are `22P02`); an explicit `::text` is still `42804`. Compound expressions containing a bare literal (e.g. `NOT 'true'`) are still reported as typed expressions with `42804`.
- Name binding follows PG: a target alias replaces the original name (the original name is `42P01`), bare-column ambiguity is `42702`, a qualified `SET` target is `42703`, omitting the `DO UPDATE` conflict target is `42601`, and a table without a primary key is `42P10`.
- The source executes once; an explicit source `ORDER BY` decides duplicate-key order. If a later input hits a row this command already inserted or updated, `21000` is raised first (even if that later row's `WHERE` is false); a row that was skipped and left unmodified can still be updated by later input. A failure publishes nothing for the whole statement. Whenever the source can observe expression types (`DISTINCT`, `UNION`/`EXCEPT`/`INTERSECT`, `ORDER BY`, `LIMIT`), assignment conversion runs only on the rows read out, and inside the source only PG `unknown` values (string literals, `NULL`, `$n`) are typed against the target column; for example, a numeric source sorts numerically before writing to a `TEXT` column, and duplicate keys are detected only after deduplication. A plain `VALUES` list without those semantics keeps per-value typing against the target column (PG likewise coerces each row expression; the list itself does not deduplicate or sort).
- `RETURNING` (target columns or `*`) reports the row the conflict action produced, in source order: a new key returns its inserted row, a conflicting key its updated row (unassigned columns keep the old value, assignments see the old row), and a key whose conflict `WHERE` is false or NULL is not returned. `DO NOTHING RETURNING` reports only the rows that were inserted: a key the snapshot already holds returns nothing, and a repeated source key returns its first row once; an INSERT `WITH CHECK` policy still applies to every proposed row, and the returned rows follow the SELECT policy and column grants. It is evaluated by a second plan over the same fixed snapshot before the write, so with `RETURNING` a source that reads a table (another table is not pinned, and an unordered `LIMIT` may pick other rows), and a function that is not immutable (`random()`, `now()`) or a subquery in the source, `SET` or conflict `WHERE`, are refused with `0A000`. A runtime error in `SET` or `WHERE` reports the same SQLSTATE as without `RETURNING` (`22P02`, `22012`); when it hits a repeated source key, it is reported instead of the `21000` the write would raise. Nothing is published either way.
- Incoming-row type/NOT NULL validation precedes the conflict action (even when the row is ultimately skipped by `WHERE`); output-row constraints are checked only when that row is actually produced, and a late failure rolls back the whole statement.
- Prepared statements do not reuse the data snapshot from Parse; Execute resolves the catalog once and compares the captured `table_id` with the Parse-time target, returning `42P01` after another connection's DROP/same-name recreation and never publishing to the new `table_id`.
- Known limitation: `$n` in `VALUES`/`SELECT` gets its parameter type from the target column's PostgreSQL type spelling. UUID, varchar/char, money, time and numeric parameters are covered by the semantic type metadata; interval and other columns without a spelling still report an `unknown` parameter type at Parse. Plain INSERT infers these types through DataFusion's INSERT planning; general UPSERT does not reuse that path (it rejects the existing shape where a derived `VALUES` has more columns than the target).
- Deliberate differences: modifying the conflict key is `0A000` (PG allows it); a non-primary-key conflict target is `0A000` (PG `42P10`); range-partitioned tables with `ON CONFLICT` are `0A000`; CDC tables keep only the existing "all columns `EXCLUDED`" form, and the general old-value form is `0A000`; on a table subject to RLS that full-row form is refused unless the caller has a global or domain-scoped RLS bypass; `appendOnly` and multi-statement write batches remain rejected. A general UPSERT and `DO NOTHING ... RETURNING` inside a `BEGIN` block are refused with `0A000` (their executor publishes through its own path and does not stage into the block).
- Concurrency granularity is the range-partition version (the table's single partition when there is no range): a concurrent writer advancing the version returns `40001`, and the client must retry the whole statement; PG row locks are not promised. An empty source, or one where every conflict `WHERE` skips, is `INSERT 0 0` and produces no files or metadata publication.
- Index maintenance follows INSERT's post-commit policy; `indexed_upsert_contract` in `tests/contracts/upsert_contract.rs` covers the vector/text scenarios, and the native `tests::sql_upsert_tests` cover concurrency and memory scenarios.

C7 acceptance entry point (already executed; set `LAKESOUL_IO_USE_V2_MERGE` per legacy/v2):

```sh
cargo test --profile test-fast -p postgres-lakesoul --bins --test contracts upsert_contract:: --jobs 4 -- --nocapture
cargo test --profile test-fast -p lakesoul-datafusion --lib tests::sql_upsert_tests --jobs 4
```

#### Distributed INSERT

With worker discovery configured, `INSERT ... SELECT` uses the same automatic stage partitioning as queries; without workers or when explicitly entering local planning fallback, the single-node path is used. Distribution does not change the PG conflict semantics above, nor does it mean every statement is parallel: `VALUES`, global aggregates/LIMIT, and similar remain constrained by existing task placement.

```text
source query → worker LakeSoulWriteExec → Arrow file reports
                                     ↓
          coordinator LakeSoulCommitExec → one metadata publication → index maintenance → INSERT 0 n
```

- Workers only write files and do not connect to the LakeSoul metadata service. The primary key's existing-key scan captures one complete snapshot during coordinator planning and ships it as a nested physical plan with the write node, with each worker validating it independently in a streaming fashion; snapshot version comparison and publication happen only on the coordinator.
- Network hash ensures the same key goes to the same worker; workers then sort and generate persistent buckets with LakeSoul's original hash. DataFusion network partition numbers must not be treated as LakeSoul buckets. The number of write tasks need not equal `hashBucketNum`: each task can write multiple persistent buckets; multi-task file names include a task suffix to avoid overwrites.
- Workers preserve typed unique-key/NOT NULL errors in reports, and the coordinator restores `23505`/`23502`; losing the snapshot race during primary-key publication is still `40001`. `n` is the sum of rows across all successful file reports, with Skip counting only actually inserted rows.
- If any report stream fails, nothing is published; the coordinator drains the remaining reports, cleans up this statement's files, and looks up not-yet-reported files by statement id. Pre-commit cancellation of a healthy worker is also cleaned up; when the report channel disconnects, the write task stops all writers and cleans up itself. Worker/coordinator process crashes can still leave orphan files, handled by GC. When the commit result is indeterminate (connection interruption), whether it was published is determined only on the primary database by commit id; on query failure, files are retained as "possibly published".
- The current unpublished protocol is codec `2` (`lakesoul-distributed/2`; `lakesoul-distributed/2-ivm` with the `ivm` feature): general UPSERT adds the `UpsertExec` wire encoding after the IVM/external-file codecs and explicitly encodes the source-order column as a physical ordering requirement. The protocol is still in development, so the same number covers every unpublished build: the coordinator and workers must use the same build and be updated/restarted together. **Do not bump the codec version during development**: append new codecs to the end of the list and keep `2`; bump only once the protocol is released and cross-deployment compatibility is required. Discovery cannot distinguish different development builds that share this number, and a static worker list only probes versions when the resolver is built or updated.

### Phase nine: UPDATE

`src/update.rs` takes over PG simple and extended Parse/Execute; the shared implementation lives in `lakesoul-datafusion::planner::update`. It supports only LakeSoul tables that are **non-CDC, have a primary key, are not appendOnly, and use overwrite-style merge**; an explicit `UseLast` is equivalent to the default overwrite-style merge. Range-partitioned tables can be updated, but primary-key and partition columns cannot appear in SET. An ordinary data column that happens to be named `op`/`rowKinds` does not turn a table into CDC.

```sql
UPDATE counters
SET n = n + 1, label = NULL
WHERE id = 1;
```

- All SET expressions read the same old row; unassigned columns keep their old values, and explicit NULL overrides. WHERE is evaluated on the current relation after primary-key merge and cannot update historical versions; WHERE is not required to mention keys or partition conditions. Without WHERE, all current rows are updated.
- Expressions reuse existing SELECT capabilities: equality-correlated and uncorrelated scalar subqueries can be used in assignments, and a multi-row scalar result is `21000` and publishes nothing. Non-equality correlated scalar subqueries that SELECT itself does not support (e.g. correlation `src.id > dst.id`) are out of scope for this extension and are not faked as supported via LIMIT 1/NULL rewriting. Write plans that still contain runtime subqueries execute as a single coordinator plan, so their shared result/cardinality state and errors are not split across different worker write tasks; ordinary UPDATEs already decorrelated into joins still use the distributed write stage, and the configuration semantics of `fallback_to_local=false` are unchanged.
- The success tag is `UPDATE N`; same-value assignments still count as matched rows, and zero matches returns `UPDATE 0` without producing files or a publication.
- Old files are not modified in place. A new version of the complete new row is written while old active files are retained, and the current relation is obtained through the existing merge-on-read; a non-CDC UPDATE uses AppendCommit and does not automatically generate CDC events. On a CDC table the same statement writes a tombstone for the old key and an `insert` row for the new value in the same single AppendCommit. Both rows come from one scan that evaluates `WHERE` once per matched row, so a volatile predicate or a non-deterministic subquery (`random()`, `LIMIT` without a total order) cannot give a key a tombstone without its new row. The change column is reserved for those markers, and the tag still counts matched rows, not the two versions written for each.
- Each Execute re-checks the target identity, schema, and table properties on the primary database and captures a fixed partition snapshot. A prepared statement does not reuse the data snapshot from Parse; an old UPDATE binding after another connection's DROP/same-name recreation returns `42P01` and cannot write to the new table_id.
- The commit compares exact versions of affected partitions and publishes multiple partitions atomically in one step. A plain INSERT/UPDATE/DELETE conflict returns `40001` without silently rebasing after refreshing head and without automatic retry; the client must retry the whole statement. The exceptions are the upserts whose rows do not read the old row: the sparse `ON CONFLICT DO UPDATE` (every assignment a plain `col = EXCLUDED.col`, the INSERT listing only keys and assigned columns, every `NOT NULL` column a key or assigned, and no `RETURNING`) and the all-columns-`EXCLUDED` form. Their publication retries inside the metadata client by re-reading the current partition version and regenerating the snapshot, without recomputing rows or re-uploading files. Compaction/append/merge commits in between are rebased into the new snapshot; an intervening update or delete is a conflict (`40001`). The five-attempt budget (`MAX_COMMIT_ATTEMPTS = 5`) still applies under heavy contention. Every other upsert, and CDC `UPDATE` and `DELETE`, keep the strict check: their rows were computed from the old row, and replaying them on a newer head could lose a concurrent change to the same key or bring back a key a peer deleted (`cdc_rebase_race` holds one writer before publication to prove each case). The validation granularity is the whole range partition, or the table's single partition when there is no range; PG row-lock concurrency capabilities are not promised.
- No primary key, appendOnly, non-overwrite merge-op, assigning the CDC change column, modifying primary-key/partition columns, and `UPDATE ... FROM` are unsupported. A CDC `UPDATE` accepts empty tables and `WHERE false` like a non-CDC one. `RETURNING` is supported for both paths. An `UPDATE` inside a `BEGIN` block or a multi-statement simple-query implicit transaction is staged and published when the block or batch commits. Data-modifying CTEs are explicitly rejected by the statement guard as `0A000`, so DataFusion planning gaps are not exposed as internal errors and unsupported transactional behavior is not disguised.
- CAS publication and single-table DROP share/exclusive-lock the same `table_info` row; single-table cascading metadata deletion completes in one transaction. This guarantee does not extend to global serialization of generic commit_data writes, multi-table DROP, or GC/read leases.
- File generation precedes publication, and only files explicitly known to be unpublished may be cleaned up. Index maintenance follows INSERT's post-commit policy: a maintenance error does not mean data rollback, and data files must not be deleted when publication succeeded or the commit result is unknown.

`tests/contracts/update_contract.rs` contains a protocol behavior matrix shared between local and dual-Flight-worker runs, plus retrieval contracts for UPDATE after real vector/text indexes are pre-built. Default exact reranking must not return old versions; index-only mode still follows the existing approximate-retrieval semantics and does not promise immediate deletion of historical index entries. There is also a real index-write failure case: the client receives a maintenance error, but the new value is committed and other rows and committed data files are retained. `tests/contracts/session_contract/readonly.rs` keeps the no-primary-key rejection and verifies that supported UPDATE is no longer blocked by the blanket guard.

Lower-level concurrency acceptance must use a **dedicated test metadata database** (`libtest`'s existing initialization wipes it) and must not point at development data. PG tests may share that dedicated database but must not run in parallel with `libtest`:

```sh
cargo -q test --profile test-fast -p lakesoul-metadata --test metadata_contracts update_commit:: --jobs 4
cargo -q test --profile test-fast -p lakesoul-datafusion --lib tests::update_concurrency_tests --jobs 4
```

Concurrency cases use real object-store gates/metadata locks to create interleavings, not sleep-based collisions; they check versions, all commit records, actual files, and the final relation. General UPSERT uses the same snapshot/CAS publication path and has its own acceptance run with the evidence in [UPSERT_CONTRACTS.md](UPSERT_CONTRACTS.md); its pass counts cannot replace this section's UPDATE cases.

### Phase ten: transactions

`src/transaction.rs` takes over `BEGIN`/`COMMIT`/`ROLLBACK` and adds **deferred publication**: a write inside a block writes its Parquet files but publishes no metadata, and `COMMIT` publishes every staged write of every table in one PostgreSQL metadata transaction. `ROLLBACK`, or any ending that publishes nothing, deletes the staged files.

```sql
BEGIN;
INSERT INTO counters (id, n) VALUES (1, 1);
UPDATE counters SET n = n + 1 WHERE id = 1;
COMMIT;
```

- Nothing a block writes is visible to another connection before `COMMIT`; the first `SELECT` of a peer after `COMMIT` sees it (the same barrier as `read-committed-first-select`). `COMMIT` publishes every table's new partition versions atomically: one PostgreSQL transaction, `table_info` rows share-locked in `table_id` order, identity/schema/properties re-checked per table, one partition version per partition holding that block's commits in statement order (`tests/transaction_commit.rs`).
- `ROLLBACK` leaves the metadata rows and the warehouse bytes exactly as they were: the staged files are deleted, not leaked (`transaction_contract::rollback_discards_a_staged_insert`).
- A block that loses a partition-version race at `COMMIT` gets `40001` with its files deleted, and the connection reports `I` - the next statement runs instead of failing with `25P02`. An undetermined outcome is `40003` (see **`COMMIT` outcomes** below).
- **Read-your-writes.** A scan inside the block applies staged file additions and removals to the published snapshot in statement order (`table_provider::overlay_staged_files`). A later statement sees rows inserted or updated by the block and does not see rows it deleted. Rollback unlinks only new files created by the block, never an old file removed from the block's read view.
- Reads inside a block are per-statement `READ COMMITTED` over the published snapshot plus the block's own staged writes; another connection's committed change is visible to the block's later statements, never to the block's own earlier ones. While a block has staged writes, the vector/text index rewrites are skipped (`fallback_reason=staged_writes`): the shards describe published files only, so the exact scan answers instead. `ORDER BY vec <-> … LIMIT` and `text_match(…)` are therefore exact and correct inside a block, in both rerank modes; `text_score(…)` is refused there (the score is produced by the index node), so a client that needs scores searches after `COMMIT`. `REPEATABLE READ`/`SERIALIZABLE` are refused with `0A000`.
- Each statement validates the partitions it wrote against the versions it saw, and `COMMIT` keeps one requirement per partition. A partition one statement saw absent (`-1`) and another saw at a version, or two versions for the same partition, mean a peer committed in between: `COMMIT` answers `40001` and publishes nothing (`transaction_contract::a_peer_commit_between_statements_is_a_serialization_failure`).
- Table DDL is staged with the block's data: `CREATE TABLE`, `DROP TABLE` and `ALTER TABLE` publish in the same metadata transaction as `COMMIT`, `ROLLBACK` leaves neither table nor files behind, and later statements of the block see the pending definition through a connection-local catalog overlay. `SAVEPOINT`, `RELEASE SAVEPOINT` and `ROLLBACK TO SAVEPOINT` are supported; `ROLLBACK TO` also recovers a failed block.
- Refused inside a block: `CREATE INDEX`/`REINDEX`, `TRUNCATE`, IVM maintenance, subscriptions, users/grants (`0A000`); `COMMIT`/`ROLLBACK AND CHAIN` (`0A000`); `DISCARD ALL` (`25001`). `COPY ... FROM STDIN` is staged like an insert. Multi-statement simple-query batches (implicit transactions) stage INSERT/UPDATE/DELETE together; DDL mixed into such a batch is still refused, and `DISCARD ALL` in one is `25001`, as in PostgreSQL.
- **Read-only blocks.** `BEGIN READ ONLY`, `SET TRANSACTION READ ONLY` and, for blocks opened without an access mode, `default_transaction_read_only` (set by `SET`, or by `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY`, which leaves an open block's mode alone) mark the block read-only: statements that change data or schema (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE TABLE`, `CREATE TABLE`/`DROP TABLE`/`ALTER TABLE`, `CREATE INDEX`, `COPY ... FROM`, `COMMENT`, `ALTER VIEW`, `ALTER SCHEMA`, `CREATE DATABASE`, `GRANT`/`REVOKE`, and the write inside `EXPLAIN ANALYZE`) are refused with `25006` ("cannot execute <tag> in a read-only transaction") and the failure ends the block like any other error (`transaction_contract::read_only_block_refuses_writes`, `transaction_regressions`). Reads still run, and `SET TRANSACTION READ WRITE` switches the block back before a statement, as in PostgreSQL. `ROLLBACK TO SAVEPOINT` restores the access mode the block had at the savepoint, and `READ WRITE` inside a savepoint of a read-only block is `25001`. Boundary: switching to read-write after a statement is accepted instead of PostgreSQL's `25001`, because the front end does not count statement snapshots.
- After `COMMIT` publishes the data, the coordinator maintains inline text indexes once per table over everything the block published. Vector indexes are updated by deferred maintenance or an explicit build. Staged files stay out of both indexes and `ROLLBACK` publishes neither data nor index shards. A text index build failure after publication is logged as a warning and `COMMIT` still succeeds (`vector_contract::transaction`).
- The metadata publication runs detached from the statement, so a cancel request or `statement_timeout` cannot make a `COMMIT` delete files it may have published: the task publishes or deletes exactly once. A cancellation during the (post-publication) index build costs shards, never data (`server::tests::dropping_a_published_block_deletes_nothing`).
- **`COMMIT` outcomes.** A race or a definite abort of the metadata transaction answers `40001` (or the server's `40P01`/`55P03`/`57014`), publishes no table of the block and deletes its files. When the metadata `COMMIT` was sent but its reply was lost, or the publication task panicked, the block may be published: `COMMIT` answers `40003`, keeps the files and is not replayed, so the client has to check for the block's changes before retrying; GC reclaims kept files that turn out unpublished. For a lost reply on a block with DDL, the coordinator starts a catalog reload and waits up to a second; if the reload takes longer, it continues in the background. Settings go back to their values at `BEGIN`, as for every failed `COMMIT`. Any other failure is `XX000` and is also definite: it happened before the metadata `COMMIT`, or the metadata server rejected the `COMMIT` itself (a deferred constraint, `40002`), so nothing was published. Either way the connection is idle afterwards (`commit_outcome_contract`, with a deadlock injected at the metadata `COMMIT` and a proxy that drops its reply, over a primary-key and an append-only table and over a block that creates a table; `server::tests::commit_failures_map_to_postgres_sqlstates`).
- **Bounds and cleanup.** `--max-staged-files-per-transaction` / `--max-staged-bytes-per-transaction` (`LAKESOUL_PG_MAX_STAGED_*`) refuse a write that would exceed them with `54000` and keep the block's accepted writes staged (`transaction::staged_limit_tests`); the counter `lakesoul_transaction_staged_limit_total{resource}` records refusals; `lakesoul_open_transactions` and `lakesoul_staged_files` are gauges owned by the block state, and `lakesoul_transaction_commits_total{outcome}` counts block ends as `commit`, `rollback`, `failure` or `unknown` (a `40003` COMMIT whose metadata reply was lost is `unknown`; `commit_outcome_contract::lost_commit_reply_counts_as_unknown_outcome`). A connection that goes away with an open block hands its staged files to a deletion task (`Drop for ConnectionSession`); without a live runtime the files are left to GC. `idle_in_transaction_session_timeout` is enforced lazily (2026-12-14): `SET idle_in_transaction_session_timeout` and `set_config` accept PostgreSQL time values (`ms`/`us`/`s`/`min`/`h`/`d`, case-sensitive, or bare milliseconds, at most `INT_MAX` ms; `0` disables; invalid values are `22023`), a startup value (a startup parameter or `-c` in libpq `options`) is the connection's default that `SET ... TO DEFAULT`/`RESET` return to, and `SHOW` uses PostgreSQL's display form (`5s`, `100ms`). Idle time is the wait between statements, as in PostgreSQL: the clock restarts when a statement (or a `COPY` data message) finishes, so a long statement is never idle time. At the next statement boundary past the timeout the block's metadata transaction is rolled back, its staged files and temporary tables are deleted, and that statement is answered `FATAL 25P03` (pgwire closes the connection on a fatal response). A client that never sends another message keeps its block - and its files - until it disconnects, when they are deleted.
- **Portals.** As in PostgreSQL, a portal belongs to the savepoint it was bound under: `ROLLBACK TO SAVEPOINT` closes every later portal and SQL cursor, whether it ran or not, and earlier ones keep their position. `CLOSE ALL` closes the portals of the extended protocol too, except the one that runs it; prepared statements stay. `Sync` keeps the unnamed portal while an explicit block is open; the next `Bind` to it, a simple `Query` with a statement and the end of the block close it (`portal_lifetimes`). A suspended portal, also the unnamed one, holds its statement slot. At the limit a `Parse` or the `Execute` of another portal is refused with `53400` and the suspended portal keeps its rows: read it to the end or `Close` it, which needs no slot. A simple `Query` of up to 8 KiB, such as `ROLLBACK`, takes the slot of the unnamed portal it replaces; a longer one is refused.
- **Open pipelines.** `idle_in_transaction_session_timeout` does not apply to the implicit transaction of an extended-protocol pipeline. This is PostgreSQL's rule: its timer starts when the server sends `ReadyForQuery` inside a transaction, and neither `Execute` nor `Flush` sends one. A client that sends a write or `set_config` and then stays silent before `Sync` therefore keeps the transaction open, whatever the timeout is.
  - *Held meanwhile:* the staged files and settings snapshot and, once a statement has read or written a LakeSoul table, one metadata connection with an open transaction and a share lock on the `table_info` row of each such table. Concurrent reads and writes go on; `ALTER TABLE` and `DROP TABLE` of those tables wait. Nothing is published (`pipeline_transactions::pipeline_holds_and_releases_resources`).
  - *Released by:* `Sync` or `COMMIT`, which publish; `ROLLBACK` or any error, which discard; and the end of the connection, which discards. A cancel request ends only a running statement, so it does nothing to a silent client. `statement_timeout` does not run between messages either.
  - *Mitigation:* close abandoned client connections (a pooler or driver timeout), watch `lakesoul_open_transactions` and `lakesoul_staged_files`, and bound the damage with `--max-connections` and `--max-staged-*-per-transaction`. TCP keepalive (`--tcp-keepalive-*`) removes peers that vanished, not ones that are only silent. PostgreSQL's own bound for this state is `transaction_timeout`, which LakeSoul does not implement.
  - *After `BEGIN`:* the group becomes an explicit block, and the timeout applies as above.
  - *Difference:* a simple `Query` that joins an open pipeline does answer `ReadyForQuery` (`T`), and PostgreSQL starts the timer there. LakeSoul keeps the exemption until the group ends.

### Autocommit append publication

For PG autocommit `INSERT` into tables without a primary key, the coordinator
validates the table identity and publishes the statement's data commits and
partition versions in one metadata transaction. Partition version races and
definite serialization or deadlock aborts can retry with a fresh head.

On a definite abort, the coordinator deletes only the files from that write.
A lost metadata `COMMIT` reply returns `40003`: the coordinator retains the
files and does not replay the write. Native callers' commit protocols and
explicit PG transaction publication are unchanged.

### Phase eleven: DELETE and TRUNCATE

`DELETE` and `TRUNCATE` are handled by `src/delete.rs` and `src/truncate.rs`.
Both publish new metadata versions and never delete an object synchronously:
old commits and files remain readable through a pinned snapshot and are
reclaimed by GC after the retention window.

`DELETE` selects its representation from the table and the predicate:

| Table / predicate | Representation |
| --- | --- |
| CDC table with a primary key | tombstone row (`change column = 'delete'`) written through the ordinary INSERT sink |
| ordinary primary-key table, no `RETURNING` or applicable row policies | atomic partition rewrites against exact file lists; can stage inside an explicit transaction |
| non-CDC, predicate only names range-partition columns | `commit_replace` with empty snapshots for the matching partitions |
| non-CDC, any other predicate | the affected partitions are rewritten without the matching rows and replaced with one `UpdateCommit` |
| no primary key | the whole table or the affected partitions are rewritten |
| `appendOnly` | `0A000` |
| CDC without a primary key | `0A000` |

For the primary-key rewrite, only `TRUE` matches the `WHERE` predicate; `FALSE`
and `NULL` keep the row. The coordinator binds the match and survivor scans to
the same partition files, including transaction-local additions and removals.
The commit checks the table identity and partition versions. A race returns
`40001`; if the commit outcome is unknown (`40003`), the coordinator retains
potentially published files. Incremental readers rebuild rewritten partitions.

This path supports `IN (SELECT ...)`, uncorrelated `NOT IN`, and
`EXISTS`/`NOT EXISTS` in the predicate. It evaluates subqueries in a single
`WHERE` query against the fixed target files, then rewrites survivors by key.
Nested or correlated `NOT IN` and quantified `ANY`/`ALL` are refused with
`0A000` rather than risking different SQL NULL semantics.

The other rewrites run a survivor query with a fixed snapshot, collect its
files through a private `StagedWriteSink`, and publish with
`MetaDataClient::commit_replace`. That sink reports no staged commits, so the
query reads the published relation rather than its own output.
`DELETE ... RETURNING` evaluates the returning projection on the same fixed
snapshot before the commit.

`TRUNCATE` publishes an empty snapshot per selected partition through
`MetaDataClient::commit_delete` (single table) or `commit_truncate` (multiple
tables, one transaction), both `DeleteCommit`, version + 1. `PARTITION
(...)` accepts `column = value` terms and must name every range partition
column. Multiple tables are published in one metadata transaction. `ONLY`,
`CASCADE`, `RESTART IDENTITY` are no-ops; `IF EXISTS` skips a missing table.

Contracts (`tests/contracts/delete_truncate_contract.rs`, coordinator and two-worker):

| Contract | Verified scope |
| --- | --- |
| Non-CDC rewrite | no-PK duplicate rows, PK tables, `RETURNING`, prepared statements, NULL three-valued predicates; one new partition version; deleted rows are gone |
| CDC tombstone | `DELETE` hides the key, a later insert revives it, a block stages the tombstone and read-your-writes hides it, rollback restores it, no-PK CDC is `0A000` |
| Partition clear | `DELETE ... WHERE part = ...` publishes an empty snapshot without rewriting; a general predicate rewrites the remaining partitions |
| `TRUNCATE` | single/multi-table, `PARTITION (...)`, prepared/extended protocol, `IF EXISTS`, `RESTART IDENTITY CASCADE`, empty snapshots, writes after truncate |
| Refusals | missing table `42P01`, `DELETE ... USING` and append-only `DELETE` `0A000`; `TRUNCATE` and non-CDC rewrites other than the ordinary primary-key path are refused inside a block (including a simple-query implicit batch); keyed DELETE stages with its implicit batch |
| Distributed | the rewrite path runs with two real Flight workers and local fallback disabled |

The vector/text coverage proof now also requires every indexed file to still be
active (`covered_files_are_active` in `lakesoul-datafusion/src/vector_batch.rs`).
Without that, a shard that still named a file removed by `DELETE`/`TRUNCATE`
could answer an index-only query with stale candidates. After a rewrite the
server rebuilds pending vector/text index shards; a failed build is logged and
leaves the search path on its exact fallback.

`DELETE ... USING`/`ORDER BY`/`LIMIT` and multi-table `DELETE` are refused.
`TRUNCATE` cannot run inside an explicit transaction. The rewrite cost is the
size of the affected partitions, not the number of rows deleted. `MERGE` is
not implemented.

### Server resource limits and the server-owned deadline

`--max-connections` / `LAKESOUL_PG_MAX_CONNECTIONS` bounds open sessions, and `--max-queries-per-user` / `--max-concurrent-queries` bound statements per user and server-wide; both admission checks and both slot grants happen under one lock, and `lakesoul_active_queries` plus `lakesoul_admission_rejected_total` expose them. `--max-result-rows`, `--max-result-bytes`, `--max-staged-files-per-transaction` and `--max-staged-bytes-per-transaction` bound results and staged transaction files (`0` means unlimited for these existing limits).

`--server-execution-timeout-ms` / `LAKESOUL_PG_SERVER_EXECUTION_TIMEOUT_MS` (default `0`, unlimited) is a deadline clients cannot relax. Each execution round uses the shorter of this deadline and the client's `statement_timeout`, including Parse planning and a resumed `Execute`. Expiry returns SQLSTATE `57014`. This setting does not limit how long a portal can remain suspended or how long the server can spend sending the final error response.

### Transport cleanup timeout

`--transport-cleanup-timeout-ms` / `LAKESOUL_PG_TRANSPORT_CLEANUP_TIMEOUT_MS`
(default `1000` ms, `0` to disable) bounds the time spent sending control
responses, reporting errors and flushing the connection. It applies to startup
and to every control frame of SimpleQuery, the extended protocol and COPY in
both directions, including `ParseComplete`, `CommandComplete`,
`PortalSuspended`, `CopyDone` and `CopyFail`. It does not set a deadline for
planning, query execution or normal `DataRow` and `CopyData` streaming.
The execution deadline above still applies independently. Bind parameter
processing and Describe schema construction do not consume the write budget.

A control frame waits for the data buffered before it, so its deadline includes
sending the end of the result. Raise the timeout when clients on slow links read
very large rows. A `COPY ... FROM STDIN` counts as completed, and releases its
statement slot, before its `CommandComplete` is sent.

If the client stops reading and cleanup times out, the server drops the socket
and write buffers instead of waiting for a graceful close. This releases the
connection's permits, portals and staged files through the normal drop path.
Monitor `lakesoul_transport_cleanup_timeout_total` and
`lakesoul_forced_closures_total{reason}` for these closures.

### Time travel: `lakesoul_table_scan(table, mode, value)`

The SQL entry point for the provider's `snapshot_view()`. The three arguments
are string literals; `mode` is `timestamp` (RFC3339 with an explicit offset,
`<=` semantics per partition), `tag`, or `snapshot_id` (alias `version`):

```sql
SELECT * FROM lakesoul_table_scan('events', 'timestamp', '2026-11-20T10:00:00+08:00');
SELECT * FROM lakesoul_table_scan('events', 'tag', 'release-2026-11');
SELECT * FROM lakesoul_table_scan('events', 'snapshot_id', '42');
```

The function resolves the table through the session catalog (so ACL/RBAC
visibility applies), wraps the provider with `snapshot_view()`, and returns a
per-query pinned scan. It stores nothing in the session: a plain `SELECT` still
sees the latest commit, and reading an old version to write another table or
partition is an ordinary query. Pinned scans skip vector/text index pushdown
and use the historical partition versions through merge-on-read.

Snapshots and tags are also managed from SQL (module `src/snapshot.rs`). A
snapshot is an immutable table-wide freeze; a tag is its readable name. One
statement freezes and names it, with an optional `AS OF` source:

```sql
ALTER TABLE events CREATE TAG `EOW-01`;
ALTER TABLE events CREATE TAG `v1` AS OF timestamp '2026-11-20T10:00:00+08:00';
ALTER TABLE events CREATE TAG `copy` AS OF VERSION 7;
SHOW TAGS events;                       -- all-text columns, via lakesoul_tags('events')
ALTER TABLE events DROP TAG `v1`;
```

`DROP TAG` cascades to its snapshot only when nothing else references it;
shared snapshots are kept with a `NOTICE`. There is no standalone `DROP
SNAPSHOT` (versions are immutable). `create_tag(..., as_of=ms)` in the Python
catalog offers the same one-call freeze-and-tag operation.

A connection can also pin every local table scan with
`SET lakesoul.read.time_travel = '<RFC3339>'` (`RESET`/`DEFAULT` clears it).
It needs no snapshot or tag and errors when a table has no version at or
before the instant. The pin applies uniformly to every local table read,
including UPDATE/DELETE targets — a row written after the instant is invisible
to them; writes stay allowed. An explicit `lakesoul_table_scan` pin is more
specific and wins when both are set. Foreign tables are unaffected.

Covered by `tests/contracts/time_travel_contract.rs`, `tests/contracts/snapshot_tag_contract.rs`,
the bin unit tests in `src/time_travel.rs` and `src/snapshot.rs`,
`client-compat/test_time_travel.py`, and the RBAC contract. See
`website/docs/engine/postgres/time-travel.md` for the user-facing semantics.

### Transport security: TLS

The listener can terminate TLS itself. `--tls-cert` (PEM chain) and `--tls-key`
(PEM PKCS#8) are loaded once at startup into the rustls configuration used
by the listener. `--require-tls`
refuses a startup that did not negotiate TLS with `FATAL 28000`, the `hostssl`
equivalent. Plain TLS-offering without the flag keeps the pre-TLS behaviour
(PostgreSQL `ssl = on` without a `hostssl` rule).

Startup validates TLS material with `rustls-pemfile` and rustls, and exits
non-zero on a missing file, a
non-PKCS#8 key or a certificate/key mismatch. A configured listener never
silently downgrades.

```sh
lakesoul pg_endpoint ... \
  --tls-cert /etc/lakesoul/tls/server.crt \
  --tls-key  /etc/lakesoul/tls/server.key \
  --require-tls
```

`--jwt-auth` still sends its token as a cleartext password, so it logs a warning
when no certificate is configured. Clients use `sslmode=require` (encrypt) or
`sslmode=verify-full` (validate the chain and host name); JDBC takes the same
values in the URL. Certificates are loaded once at start-up.

Covered by `tests/contracts/tls_contract.rs` (broken certificate and mismatched key stop
the process; a plaintext client is `28000` with `--require-tls`) and
`client-compat/run.sh`, which starts the server with a generated self-signed
certificate and `--require-tls`, runs the full psycopg/pgjdbc baseline with
`PGSSLMODE=require`, and asserts that `sslmode=disable` is refused. The
psycopg tests are in `client-compat/test_tls.py`.

### Transaction identity locks

An explicit client transaction starts a metadata PostgreSQL transaction lazily,
on its first access to a published LakeSoul table. The first access takes `FOR
SHARE` on that table's `table_info` row and validates the definition before use.
Extended Execute also locks the table references of the unoptimized plan,
including subqueries and plans prepared before `BEGIN`. This keeps the lock
even when optimization removes the scan. `READ COMMITTED` still allows later
statements to see compatible peer commits and their own staged writes.

`COMMIT` publishes staged DDL and data atomically on the same connection that
holds the locks. A read-only `COMMIT` also ends the metadata transaction.
`ROLLBACK` and disconnect release the locks. Statement failures release the
locks if the block has no savepoint to recover to. `ROLLBACK TO SAVEPOINT`
releases locks acquired after that point and preserves earlier ones. Cancelling
a waiting table read also cancels its metadata lock request. Abandoned
connections are discarded rather than returned to the pool while in a
transaction. Detached publication preserves files if its commit outcome is
unknown.

Peer `DROP` and `ALTER` wait for transactions already using the table; a
transaction that has only sent `BEGIN` does not block them. A dropped table
cannot be rebound to a same-name replacement (`42P01`), and a changed definition
is a conflict (`40001`). Each active locking transaction reserves a primary
metadata pool connection; size `LAKESOUL_PG_POOL_SIZE` accordingly.

The local and two-worker cases in
`tests/contracts/transaction_lock_contract.rs` use PostgreSQL lock-state
barriers. Run both with `cargo -q test --profile test-fast -p postgres-lakesoul
--test contracts transaction_lock_contract`, setting `LAKESOUL_IO_USE_V2_MERGE`
to `false` or `true` for the corresponding merge implementation.

### Authentication: LakeSoul JWT (`--jwt-auth`)

Off by default: the startup `user` is trusted and the handshake completes on the `Startup` message, exactly as before. With `--jwt-auth` (`LAKESOUL_PG_JWT_AUTH=true`) the server asks every connection for a cleartext password and accepts only a LakeSoul JWT, the same token the Flight server and the S3 proxy accept: HS256 signed with the metadata client secret (derived from `LAKESOUL_PG_USERNAME`/`LAKESOUL_PG_PASSWORD`), claims `{sub, group, exp}`. The token's `sub` must equal the connection's `user`; `group` is the LakeSoul domain, logged on connect and enforced only with `--rbac` (below).

```sh
# Mint a token (prints only the token). In an RBAC deployment it checks the
# domain_user directory and therefore needs metadata connectivity; a legacy
# metadata database without that table keeps the old offline signing path.
export PGPASSWORD=$(lakesoul token --user alice --group team_a --ttl 1h)
psql "host=127.0.0.1 port=5432 user=alice dbname=default"
```

- An empty, malformed, expired (`exp` plus the validator's 60 s leeway), wrongly signed, or other-user token is `FATAL 28P01` and the connection closes. The client is not told why; the server logs `token authentication failed` with a `reason` (`missing_token`, `invalid_token`, `expired`, `user_mismatch`, `unknown_user`) and the peer address. No session is built and no connection slot is taken before the token is accepted. Refusals are counted in `lakesoul_auth_failures_total{reason}`.
- The token travels in clear like any cleartext password. Configure `--tls-cert`/`--tls-key` with `--require-tls` (recommended) or terminate TLS in front of the server. Tokens are short-lived by design; there is no revocation list, so `exp` is the only way a token stops working.
- Rotating the metadata password rotates the signing secret and invalidates every token for every LakeSoul service at once.
- Covered by `auth::tests` (verification branches, TTL parsing), `server::tests::jwt_*` and `startup_without_jwt_completes_on_the_startup_message` (the handshake, message by message), and `tests/contracts/rbac_contract.rs`: `token_command_requires_metadata_directory` verifies that minting refuses when the user directory cannot be read; against a real `--jwt-auth` child, each bad password above is `28P01` with a message that does not name the cause, a client without a password cannot connect, a valid token for any user connects, and authentication alone hides no namespace (a namespace in a domain the token does not carry is listed in `pg_database` and connectable).

#### Domain enforcement (`--rbac`)

`--rbac` (`LAKESOUL_PG_RBAC=true`, requires `--jwt-auth`) confines each connection to the domain in its token's `group`, by the row-level-security rule of `script/meta_rbac_init.sql` without role inheritance: a connection sees objects in its own domain, `public` and `lake-public`, plus tables granted to it across domains. Table-level ACLs refine access inside a domain: the creator and space administrators can write, other same-domain users are read-only by default, and an explicit `none` hides a table. A cross-domain grant can only be read-only. Hidden objects do not exist for it (`42P01`); a visible read-only table rejects writes with `42501`.

A shared cluster can fix the domain it writes in with `--rbac-domain` (`LAKESOUL_PG_RBAC_DOMAIN`, requires `--rbac`). Without it, the token's group remains the write domain. Clients from other domains may read granted tables but cannot create tables or write private data.

In an RBAC deployment the token's `(sub, group)` is checked against the `domain_user` directory when a token is minted and when a connection starts (five-second cache). A space administrator can create an ordinary user with an explicit password:

```sql
CREATE USER alice WITH PASSWORD 'secret';
CREATE USER IF NOT EXISTS alice WITH PASSWORD 'secret';
```

`CREATE USER` creates a real PostgreSQL login role, grants `<domain>` and `<domain>_users`, records the directory entry, and never grants `<domain>_admins`. The pg-wire metadata account needs `CREATEROLE` and ADMIN OPTION on the domain roles; the account used to mint tokens needs `SELECT` on `domain_user`. `ALTER USER`/`DROP USER` are not implemented.

Federation servers and foreign tables use the same domain default: same domain read-only, `public` readable by every domain, creator/domain admin write. `CREATE FOREIGN TABLE` also requires write access to the current namespace, and cross-domain federation objects are invisible.

The server also accepts a table- and column-level subset of PostgreSQL `GRANT` / `REVOKE` once `--rbac` is on. `SELECT` maps to `ro`; `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` and `ALL` map to `rw` (write implies read). A bare grantee stays in the table's domain; `domain.user` is a LakeSoul extension for a cross-domain read-only grant, and `PUBLIC` writes the domain-wide grant. `REVOKE` of a write privilege leaves `ro`; revoking read/all hides a same-domain user with an explicit `none`. The creator or a space administrator may grant, and a holder of the same privilege with `WITH GRANT OPTION` may delegate it; grant-option revokes and plain revokes follow the stored grantor chain, with `RESTRICT` (`2BP01`) or `CASCADE`. Table and column grants to a non-login role apply to its members, and `SET ROLE` / `RESET ROLE` switch the effective ACL and policy identity. `GRANT`/`REVOKE` commit immediately, so they are refused inside a transaction block. They apply at once to the current connection and within the 5-second ACL cache to other sessions and the S3 proxy. A refresh that changes visibility invalidates prepared plans on the connection, so a revoke cannot be bypassed by an old plan. `information_schema.table_privileges` / `column_privileges` / `role_table_grants` / `role_column_grants` / `applicable_roles` / `enabled_roles`, `has_*_privilege(... WITH GRANT OPTION)`, `pg_class.relacl` (all explicit grants, with the `*` grant-option marker), `pg_attribute.attacl` and `pg_policy.polroles` (a real `oid[]`) reflect the session's grants. `WITH ADMIN OPTION` on role membership, `GRANTED BY`, `AS GRANTOR` and `CREATE ROLE` for non-login group roles are not implemented.

| Path | Under `--rbac` |
| --- | --- |
| `pg_database` | Lists namespaces in the visible domain and public namespaces, plus a namespace with a table granted to this user. Connecting to anything else fails at startup exactly like a missing one (`database "…" does not exist`). |
| `SELECT` / `INSERT` / `UPDATE` / `ALTER TABLE` / `DROP TABLE`, simple and extended | Without a grant, another domain's table is `42P01`, also inside a shared (`public`) namespace. A `ro` grant makes it visible and readable while writes stay `42501`; `ALTER`/`DROP` remain owner or space-admin operations. `DROP TABLE IF EXISTS` skips a hidden table. Public tables stay readable and writable. |
| `pg_class` / `pg_tables` | List only visible tables. |
| `CREATE TABLE` | The table's domain is the cluster's write domain (`--rbac-domain`, or the token group when unset); `creator` is the connecting JWT user. Data and partition rows inherit the table domain. A client from another domain cannot create private tables. |
| Detached jobs (`lakesoul_submit`, server started with `--jobs`) | Run in the submitter's domain, stored with the job. A job stored without a domain (submitted before `--rbac`) fails instead of running unconfined. The domain is part of the job's owner along with user and database: `lakesoul_queries`, `lakesoul_query_status`, the result functions, `lakesoul_wait_query` and `lakesoul_cancel_query` treat another domain's job, even one with the same `sub`, as nonexistent, and a `job_key` is only deduplicated within one domain. |
| Subscriptions (`CREATE`/`ALTER`/`DROP SUBSCRIPTION`) | `42501`: they create and write tables through the metadata client, past the filter. |
| IVM-maintained `INSERT … SELECT` | `42501`: maintenance can refresh on sessions of the IVM runtime's own, which carry no connection's filter. |
| Foreign tables (federation) | Unchanged: per-user rules of their own. |
| `COPY` | `COPY TO STDOUT` follows the read ACL; `COPY FROM STDIN` follows the write ACL. |
| `GRANT` / `REVOKE` | Table-level subset: `SELECT`, write privileges, `ALL`, `TO PUBLIC`, `ON ALL TABLES IN SCHEMA public`. Cross-domain grants are read-only. Unsupported clauses are `0A000`; non-owners are `42501`; hidden tables are `42P01`. |

- Queries resolve a table's domain and ACL live when a miss is not in the session's ACL view, so a table another engine has just created is usable at once by its creator/domain and never by an ungranted user. The ACL view is refreshed every 5 s and after DDL; new connections refresh it immediately. Because the view can be stale, `DROP` authorizes again on the exact row it deletes (resolved once, deleted by `table_id`): a name dropped and recreated in another domain since the last refresh is reported as absent and left alone (`rbac_contract`, `rbac-stale-drop`).
- `CREATE TABLE` of a name another domain already uses in the namespace is `42P07`, as in PostgreSQL: names are unique per namespace across domains.
- A token carries one group. A user who needs several domains connects with one token per domain. Table ACLs are covered by `tests/contracts/acl_contract.rs` and `lakesoul-metadata/tests/metadata_contracts/acl_resolution.rs`; atomic mutations and the SQL GRANT/REVOKE subset by `lakesoul-metadata/tests/metadata_contracts/acl_mutation.rs` and `src/grant.rs` unit tests.
- Covered by `auth::domain_tests`, `server::tests::rbac_*`, `catalog::snapshot::tests` (lakesoul-datafusion) and `rbac_contract::rbac_domain_enforcement_contract`, against a real `--jwt-auth --rbac` child with one namespace per team plus the public fixtures: database visibility and the hidden-equals-missing startup error, `create-sets-domain` read back from the metadata database, every statement above refused for another team and for a `public` token while the authoritative snapshot (metadata rows and warehouse bytes) stays unchanged, extended Parse, detached jobs (including the same `sub` under another group: its jobs, results and `job_key`s stay apart), the `42501` refusals, and a table inserted straight into the metadata database (resolved at once by its team, listed after the refresh, never visible to the other team).

```sh
cargo -q test -p postgres-lakesoul --test contracts rbac_contract:: -- --nocapture
```

## Failure acceptance

The commands below **should exit non-zero**; they are not normal passing commands. `expectation` deliberately corrupts an expectation (merge uses an old value, catalog uses the peer database identity, vector uses a wrong ID, TPC-H uses a wrong q06 numeric answer), and `startup` passes invalid startup arguments to the real binary; both must print cleanup proof. The storage, catalog, vector, and TPC-H target faults occur after all fixtures are created, additionally verifying that new tables/the second namespace/committed index metadata and files are reclaimed; the TPC-H dual-worker startup fault also verifies RPC port and worker task reclamation.

```sh
LAKESOUL_SQL_COMPAT_FAULT=expectation cargo -q test -p postgres-lakesoul --test contracts sql_compat::sql_compat_phase_one --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=startup cargo -q test -p postgres-lakesoul --test contracts sql_compat::sql_compat_phase_one --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=startup cargo -q test -p postgres-lakesoul --test contracts storage_contract::storage_contract_phase_three_one --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=expectation cargo -q test -p postgres-lakesoul --test contracts catalog_contract::catalog_contract_phase_three_two --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=startup cargo -q test -p postgres-lakesoul --test contracts catalog_contract::catalog_contract_phase_three_two --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=expectation cargo -q test -p postgres-lakesoul --test contracts vector_contract::vector_contract_phase_three_three --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=startup cargo -q test -p postgres-lakesoul --test contracts vector_contract::vector_contract_phase_three_three --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=expectation cargo -q test -p postgres-lakesoul --test contracts tpch_contract::tpch_q01_to_q22_and_strict_failures --exact --nocapture
LAKESOUL_SQL_COMPAT_FAULT=startup LAKESOUL_TPCH_LAYOUT=nopk LAKESOUL_TPCH_WORKERS=2 cargo -q test -p postgres-lakesoul --test contracts tpch_contract::tpch_q01_to_q22_and_strict_failures --exact --nocapture
```

Projection scalar subquery multi-row has been fixed, verified through the real protocol to return PostgreSQL `21000`, and promoted to the normal gate `projection_scalar_subquery_cardinality`; it is no longer listed as a defect. The connection semantics of `SET TIME ZONE` and `RESET`/`DISCARD ALL` have been fixed, and the strict case `time_zone_changes_query_and_is_connection_local` has had its `ignored` removed and become a normal gate. `SHOW`'s extended Describe metadata has been fixed: the hook declares at Parse the columns Execute actually returns, so `SHOW TimeZone`/`SHOW timezone` and `SHOW ivfflat.probes` Describe as `TimeZone`/`ivfflat.probes` with type `text` (PG's SHOW result type, OID 25), and `vector_probes_show_describe_matches_query` has had its `ignored` removed and become a normal gate. NUMERIC zero binary scale has also been fixed: `src/pg_numeric.rs` re-encodes zero DECIMAL units from `(mantissa, scale)` per PostgreSQL `numeric_send`, while non-zero units keep the upstream encoded bytes; `decimal_zero_binary_scale_matches_postgres` has had its `ignored` removed, with the diff covering `0`, `0.00`, `1e-20` (written as `0.00000000000000000001` in decimal text), and `-0.00`. At this point no strict defect reproduction remains under default `ignored`.

The strict reproduction list is now empty, and `--ignored` no longer picks out known-defect cases; the pass counts of the targets below are the normal-gate pass counts.

## Local acceptance

This round reran `sql_compat` on PostgreSQL 17.10: legacy/v2 each **5 passed/0 ignored** (4 passed/1 ignored before the fix). The other seven targets reuse the previous round's measurements; the eight normal targets (with the new `ddl_contract` and `insert_contract`) total **21 passed/0 ignored**. After the `SHOW` Describe fix, `vector_contract` is **3 passed/0 ignored**, and `session_contract` remains **3 passed/0 ignored**. The table below shows the most recent actual observations (`sql_compat` from this round's rerun), including each target's shared-comparator unit tests, not the number of SQL cases:

| Target | Passed | Explicit known defects ignored |
| --- | ---: | ---: |
| `sql_compat` | 5 | 0 |
| `session_contract` | 3 | 0 |
| `storage_contract` | 2 | 0 |
| `catalog_contract` | 2 | 0 |
| `vector_contract` | 3 | 0 |
| `tpch_contract` | 2 | 0 |
| `ddl_contract` | 2 | 0 |
| `insert_contract` | 2 | 0 |

Binary unit tests (`--bins`) are **127 passed/1 ignored** under both merge configurations.

After switching to fork commit `03441f8` (removing the local crate copy) and rerunning: legacy/v2 for the six existing targets is **16 passed/1 ignored**, and `--bins` is 121 passed/1 ignored, showing that subquery semantics come from the fork branch and do not depend on the local copy. After this round's DDL, INSERT, and NUMERIC zero-scale fixes, the eight targets are **21 passed/0 ignored**, and `--bins` is **127 passed/1 ignored** (new unit tests for the read-only guard allowing DDL/INSERT, INSERT batch-position rejection and typed write error mapping, plus `pg_numeric` zero/non-zero encoding comparison tests).

After these fixes, TPC-H SF 0.1/PK single-node legacy/v2 and SF 0.1/nopk/v2 dual-worker all achieve simple text 22/22 and extended text 22/22; the four types of CLI negative cases also pass for each target. The dual-worker's actual remote stages, network shuffle, runtime metrics, and exit cleanup all have evidence. Phase four previously verified SF 1's three layouts/six merge combinations, and the Python driver's 34 tests; **this round did not rerun SF 1 or the Python unit tests, and SF 10 has still not been run locally**.

CI's PostgreSQL service version and the test-fast profile are configured by the workflow; local acceptance does not pretend that GitHub Actions has been run.

For the production binary and the eight targets, `cargo -q clippy --no-deps ... -- -D warnings` passes on `postgres-lakesoul`/`lakesoul-io`; `lakesoul-datafusion` retains only pre-existing lints (`needless_borrows_for_generic_args` in `distributed/resolver.rs` and `field_reassign_with_default` in `src/tests/vector_search_tests.rs`), and this round did not modify those unrelated files. Changed Rust files (including `src/ddl.rs`, `src/insert.rs`, `src/write_mode.rs`, `tests/contracts/ddl_contract.rs`, `tests/contracts/insert_contract.rs`) were formatted with `cargo fmt -p ...` and pass `--check`. `datafusion-pg-catalog` comes from the `lakesoul-shared-static-tables` branch of the `datafusion-postgres` fork (commit `03441f8`, with `RemoveSubqueryFromProjection` removed); this repository only pins its `rev`, keeps no crate copy, and has no vendored catalog code needing separate formatting. The existing `fetch_update` deprecation warning at `topk/mod.rs:290` is retained; warnings were not suppressed and that operator was not modified just to pass checks. Workflows are unchanged, and this round did not rerun actionlint, the physical executor row-count regression, or the Python unit tests.

In this round's normal entry, the coordinator/Python subprocesses have been reclaimed, the dual worker tasks have been joined, and PG/metrics/Flight ports are released. Final counts for `table_info`/`table_name_id`/`table_path_id`/`partition_info`/`data_commit_info`/`index_shard`/`index_commit`/`index_lease`, the `sqlcompat_ref_%` reference schemas, and extra client connections—10 items in total—are all zero; `namespace` retains only the `default` row created by `meta_init.sql`. The self-built PostgreSQL has been stopped normally and its data directory and logs deleted.
