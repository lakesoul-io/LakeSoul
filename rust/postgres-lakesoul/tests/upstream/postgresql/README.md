# Pinned PostgreSQL regression sources

This directory contains unmodified files from PostgreSQL **REL_18_6**, commit
`724edf9bde9d356724ad384a2e196edc3c9f80f7`, from
<https://github.com/postgres/postgres>. `SOURCE.toml` records each original path,
SHA-256, selected source ranges and the destinations of the derived SLT records.
`COPYRIGHT` contains the upstream license and notices. The full source and
expected-output files are retained for review; only the selections below run.
Tests use the checked-in SLT files and never fetch PostgreSQL at runtime.

| Source | Selection | Setup statements |
| --- | --- | --- |
| `subselect.sql` | Parentheses, scalar/array subqueries, parenthesized scalar UNION, IN/NOT IN, nested, correlated and row-valued IN | 9 |
| `join.sql` | Table/column aliases, cross/inner/outer/natural joins, USING/ON, three-table and derived-table joins | 32 |
| `aggregates.sql` | `any_value`, `sum`/`avg` of NULL inputs, large float offsets, ordered and DISTINCT array aggregates, `string_agg`, aggregate FILTER and outer references | none |
| `window.sql` | ROWS boundaries and all-NULL frames, RANGE offsets, lag/lead, shrinking-frame `avg`/`sum`/`count`/`var_pop`, sliding boolean aggregates | none |

`SOURCE.toml` lists the selected ranges. Passing queries run in the normal gate
under `tests/slt/pg/upstream/`. Incompatible queries keep PostgreSQL's expected
answers in `tests/known_defects/upstream/`.

| Source | Selected | Passing | Incompatible | Unselected |
| --- | ---: | ---: | ---: | ---: |
| `subselect.sql` | 22 | 21 | 1 | 99 |
| `join.sql` | 41 | 41 | 0 | 192 |
| `aggregates.sql` | 28 | 25 | 3 | 261 |
| `window.sql` | 22 | 15 | 7 | 287 |
| Total | **113** | **102** | **11** | 839 |

We count top-level SQL statements, excluding psql commands and inline `COPY`
data. Each `BEGIN ATOMIC … END` function body belongs to its `CREATE FUNCTION`
statement. A query starts with SELECT, WITH, VALUES, TABLE or a parenthesis.
Of the other statements, 41 are selected as setup and 1,240 are not.

We chose the candidate ranges before running LakeSoul. The first run of
the third batch showed that the harness could not check two ranges. We excluded
those 16 queries from the final selection rather than counting them as passing
or incompatible:

- `join.sql:326–360` (11 queries) fills temporary tables with INSERT, which
  LakeSoul does not support, so none of its queries could be checked.
- `aggregates.sql:100–109` (5 queries) returns infinite floats, which the
  extended runner renders as `inf` for PostgreSQL as well.

Fixture statements are copied into the defect files so they can run
independently.

These are selections, not ports of entire upstream regression tests.
Other source sections include shared regression fixtures (such as `tenk1`),
EXPLAIN plans, psql commands, temporary tables/views, composite values and other
features outside this selection. They are unported, not reported as passing or
as confirmed defects.

## Conversion rules

- Every selected SQL statement is copied unchanged, including its semicolon.
  Each SLT record names its source and expected-output line numbers, relative
  to this directory.
- Query answers come from the corresponding aligned table in upstream `.out`,
  not LakeSoul. Remove only psql's header, separators, padding and row count.
  Blank cells in these selections are SQL NULL (none is an empty text value).
  Retain column position, duplicate rows and NULLs. Check the runner's cell
  encoding when importing new text values; psql output in general needs more
  handling than these selected tables.
- Use I/R/T categories as required by the runner. Integer arrays are rendered
  with their element order and NULL elements intact; `rowsort` cannot fix an
  unspecified order inside an array. The unordered `array_agg(DISTINCT a)` at
  `aggregates.sql:721–722` was not selected. Categories do not certify exact
  PostgreSQL OIDs or all implicit type inference.
- All imported query records use `rowsort`, even when the original SQL has
  ORDER BY. They assert result multisets, including multiplicity, rather than
  incidental ordering or unspecified ties. Existing handwritten SLTs retain
  dedicated order-sensitive checks.
- DDL expects success and each original single-row INSERT expects count 1.
  The shared harness removes the selected tables at teardown. Source DROP
  statements outside the selected ranges are not added to the imported SQL.
- The same normal SLT SQL/answers run against reference PostgreSQL and LakeSoul
  in simple/extended protocols and standalone/distributed modes. Some plans
  execute on the coordinator; the distributed runner separately proves real
  two-worker execution with its mandatory remote-write script.

## Confirmed incompatibilities

These retain successful PostgreSQL results, not LakeSoul's current errors or
wrong answers:

| Source lines | Difference |
| --- | --- |
| `subselect.sql:75–78` | An `IN` subquery that projects `upper.f1 + f2` retains an outer reference and reaches physical planning as an unsupported `InSubquery`. |
| `aggregates.sql:28` | `any_value` of an untyped NULL column has type `unknown` instead of `text`. |
| `aggregates.sql:89`, `window.sql:1926–1927` | `sum(bigint)` has type `bigint` instead of `numeric`. |
| `aggregates.sql:122–123` | `var_pop(float8)` of values with a large offset returns `2.5000000055879354`, not `2.5`. |
| `window.sql:1872–1873`, `1875–1876`, `1878–1879` | `avg` of integers returns `float8` instead of `numeric`, displaying `1.5` instead of `1.5000000000000000`. |
| `window.sql:1947–1948`, `1950–1951`, `1953–1954` | `var_pop` of integers returns `float8` instead of `numeric` and is inexact in a shrinking frame. |

The ignored Rust test validates **all 11** answers on reference PostgreSQL
and reports LakeSoul failures in each of the four protocol/execution combinations,
with normal resource cleanup and worker proof. Three queries return the expected
values but the wrong result types: `aggregates.sql:28`, `aggregates.sql:89` and
`window.sql:1926–1927`. The simple protocol checks values only, so each simple
run should report 8 failures. The extended protocol also checks result types,
so each extended run should report all 11.

```sh
cargo -q test --profile test-fast -p postgres-lakesoul --test sqllogic upstream_postgresql_known_defects -- --exact --ignored --nocapture
```

It must currently fail. After fixing a query, move that unchanged SQL/answer
back to the normal gate and update `SOURCE.toml`; remove the ignored test when
no upstream defects remain. Ignored reproductions do not count as passing
compatibility coverage.

## Updating the pin

Make version updates in a separate reviewed change:

1. Select an explicit full PostgreSQL commit. Replace all original SQL and
   expected-output files together, retain the upstream `COPYRIGHT`, and update
   the tag/commit and hashes in `SOURCE.toml`.
2. Review the upstream SQL and `.out` diffs. Update selected ranges and per-record
   provenance. Derive answers from the new upstream outputs; keep intentional
   LakeSoul deviations separate and named.
3. Validate every imported answer on reference PostgreSQL, then run both merge
   implementations through the four normal protocol/execution runners. Run
   strict known defects explicitly and record their current failures.

The tag is for humans; the full commit and hashes identify the actual source.
Upgrading a local PostgreSQL installation does not change this fixture pin.
