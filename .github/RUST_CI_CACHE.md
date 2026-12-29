# Rust CI Build Cache

CI Rust jobs use `Swatinem/rust-cache@v2` pinned to a commit, with
`workspaces: ". -> rust/target"`. Do not enable `cache-all-crates`: caching the
whole workspace's crates adds entries without helping these jobs, and entry
sizes are comparable either way. Only `main` saves (`save-if`), PRs restore
only. `shared-key` separates the streams that produce different artifacts:

- `host-testfast-v4`: host `test-fast` builds (`rust-ci` legacy/v2/ivm,
  `pg-client-compat`, `tpch-compat`, `ivm-bench`, `release-build`,
  `rust-compaction-clean-e2e`). `rust-ci` suites and the compaction e2e call
  `.github/actions/build-host-testfast-superset`, which owns the one
  `TEST_ARGS` package/feature selection (including `-p lakesoul-ivm` and the
  IVM features), so whichever suite saves first on `main` writes a complete
  cache. IVM features are always enabled — production runs with them on. Only
  `rust-ci` saves this entry; every other consumer restores it with
  `save-if: false`. Consumers that need extra artifacts build them after the
  shared action instead of changing the superset: the compaction e2e adds
  `-p lakesoul-python` to the same `TEST_ARGS` and target set, so cargo only
  compiles the extension. It builds without `ci-unify`, which the maintenance
  e2e does not use and which would unify `lakesoul`/console jemalloc into the
  extension. The text/vector maintenance e2e then build a separate
  session-enabled extension after the cleanup e2e:
  `cargo build --profile test-fast -p lakesoul-python --features
  ci-unify,lakesoul-datafusion/ivm --lib`.
- `host-clippy-testfast`: `rust-ci` clippy only. Clippy finishes first and must
  not save into `host-testfast-v4`: actions/cache will not overwrite an
  existing key, so its clippy-only target directory would leave the test
  suites with a cache that restores but still recompiles everything.
- `gnu217-testfast`: `cargo zigbuild --profile test-fast --target
  x86_64-unknown-linux-gnu.2.17` builds (`maven-test`, `compatibility-ci`,
  `consistency-ci`, `compaction-clean-e2e`, `python-ci` and the CDC suites).
  All of them MUST call `.github/actions/build-zigbuild-superset`, which builds
  one identical package/feature superset with `--all-targets` (needed for the
  `lakesoul-console` binary as well as lib/test/cdylib artifacts) into
  `rust/target`. actions/cache
  keeps only the first job that saves a key, so a single shared entry is only
  complete when every producer compiles the same graph. Every workflow also
  saves on `main` because their path filters fire independently.

  The superset keeps the Python extension in the same cargo invocation but
  passes `--no-default-features` to disable `lakesoul-console`'s default
  `jemalloc` feature for this test graph. With jemalloc on, feature unification
  gives the extension's `lakesoul-observability` copy jemalloc's 2632-byte
  initial-exec `tsd_tls`, adding `STATIC_TLS` and pushing `_lib.abi3.so` past
  glibc's 1664-byte dlopen surplus ("cannot allocate memory in static TLS
  block"). `jemalloc` is the only default feature among the selected packages;
  production binaries still enable it. Recheck this if a selected package
  gains a default feature.

`native-build` and the release jobs keep the release profile and the
`native-glibc217-v2` entry because they produce shipped artifacts. GitHub CI
does not use sccache: restoring a target directory lets cargo skip compilation
entirely, while sccache still had to start many rustc processes and download
crates for every job. Local development uses sccache through
`~/.cargo/config.toml` because many worktrees share one cache.

Merging test harnesses still matters with a target-directory cache: each
non-test binary has to be code-generated and linked once per restored cache.
`postgres-lakesoul` keeps all server logic in its lib target (`src/lib.rs`) with
a thin `src/main.rs` shim, and the PG wire contracts are modules of one
integration-test binary (`tests/contracts.rs`).
The same pattern is used by `lakesoul-ivm` (`tests/ivm_contracts.rs`),
`lakesoul-io` (`tests/io_contracts.rs`) and `lakesoul-datafusion`
(`tests/datafusion_contracts.rs`); suites that need a distinct thread count are
selected by module-name filter from `.github/scripts/run_ivm_tests.py`.

## Measured limits of further link/codegen tuning (2026-11)

Non-cacheable test harnesses are the remaining cost (postgres-lakesoul lib
harness ~116 s, datafusion ~40 s locally). `cargo --timings` shows the
non-test lib is dominated by the rustc frontend (postgres-lakesoul: 262 s
frontend + 22 s codegen), while the actual bin link is ~2 s. Measured on this
machine: mold/lld/gold differ by <=3 s; `codegen-units` 1..512 has no effect;
`--jobs-frontend` 1..16 is neutral-to-slower; cranelift
(`-Zcodegen-backend=cranelift`, nightly) is ~30% faster on a small crate but
fails on the full graph (`llvm.x86.sse2.pmulhu.w is not yet supported`).
Moving `#[cfg(test)]` unit tests out of libs into integration binaries would
avoid re-frontending the lib, but in postgres-lakesoul it means exposing ~1100
private items (50 test modules, 55 modules, 520 functions, ~525 methods/fields)
and was abandoned as too invasive.

## Maven cache

The Maven local repository is not cached: Maven resolves through the Google
Central mirror configured in `.mvn/settings.xml`.
