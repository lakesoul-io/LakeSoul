# Pinned PostgreSQL regression sources

This directory contains unmodified files from PostgreSQL **REL_18_6**, commit
`724edf9bde9d356724ad384a2e196edc3c9f80f7`, from
<https://github.com/postgres/postgres>. `SOURCE.toml` records each original path,
SHA-256, selected source ranges and the destinations of the derived SLT records.
`COPYRIGHT` contains the upstream license and notices. The full source and
expected-output files are retained for review; only the selections below run.
Tests use the checked-in SLT files and never fetch PostgreSQL at runtime.

| Source | Selection | Normal gate | Strict known defects |
| --- | --- | --- | --- |
| `subselect.sql` | Parentheses, scalar/array subqueries, IN/NOT IN, nested and correlated IN | 21 queries + 9 setup statements | 1 query |
| `join.sql` | Table/column aliases, cross/inner/outer/natural joins, USING/ON, three-table and derived-table joins | 41 queries + 32 setup statements | none |
| `aggregates.sql` | `any_value`, aggregates over NULL and offset inputs, ordered and DISTINCT array aggregates, aggregate FILTER and outer references | 25 queries | 3 queries |
| `window.sql` | ROWS boundaries and all-NULL frames, RANGE offsets, lag/lead, sliding boolean aggregates | 11 queries | none |

Of the selected **102 queries and 41 setup statements**, 98 queries and all setup
statements enter `tests/slt/pg/upstream/`; the remaining 4 queries keep
PostgreSQL's correct answers in `tests/known_defects/upstream/`. No selected
query is discarded or rewritten to avoid a failure. Fixture statements are copied
into the defect files so they can run independently.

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
| `aggregates.sql:28` | `any_value` over an untyped NULL column returns NULL, but its type is `unknown` instead of `text`. |
| `aggregates.sql:89` | `sum(int8)` returns `int8` instead of `numeric`; the value, NULL, is right. |
| `aggregates.sql:122–123` | `var_pop(float8)` over inputs with a large offset returns 2.5000000055879354 instead of 2.5. |

The named ignored Rust test validates **all 4** answers on reference PostgreSQL
and reports LakeSoul query failures for each of the four protocol/execution
pairs, with normal resource cleanup and worker proof. A simple run compares
values only, so it should accept `aggregates.sql:28` and `89`, which differ
only in type, and report 2 failures. An extended run also compares result
types, so it should report all 4:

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
