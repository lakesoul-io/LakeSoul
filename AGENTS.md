# Agent Guidelines for LakeSoul

## Project Overview

LakeSoul is a cloud-native Lakehouse framework (LF AI & Data sandbox project).
The current version is in root `Cargo.toml` (`workspace.package.version`) and `pom.xml` (`revision`).
It provides ACID transactions, LSM-Tree style upserts, schema evolution, CDC ingestion,
time travel, and unified batch/streaming processing.

The codebase is split across two build systems:
- **Rust** (Cargo workspace) — native metadata client and IO/merge layer
- **Java/Scala** (Maven multi-module) — Spark, Flink, and Presto integrations, plus a Java JNI bridge to the Rust layer

---

## Repository Layout

```
LakeSoul/
├── Cargo.toml                   # Cargo workspace root; `members` lists every crate,
│                                # `default-members` is what a bare `cargo build` builds
├── rust/                        # Rust workspace members (target dir: rust/target, set in .cargo/config.toml)
│   ├── lakesoul-metadata-proto/ # Protobuf definitions (src/entity.proto) + generated Rust types
│   ├── lakesoul-metadata/       # PostgreSQL metadata client (tokio-postgres, bb8 pool)
│   ├── lakesoul-metadata-c/     # C FFI shim over lakesoul-metadata (for Java JNI)
│   ├── lakesoul-io/             # Native IO: Arrow/DataFusion Parquet and Vortex read-merge-write
│   ├── lakesoul-io-c/           # C FFI shim over lakesoul-io (for Java JNI)
│   ├── lakesoul-datafusion/     # DataFusion SQL integration
│   ├── lakesoul/                # One `lakesoul` executable: pg_endpoint, worker, subscribe,
│   │                            # index/background maintenance runners
│   ├── postgres-lakesoul/       # PG wire endpoint library
│   ├── postgres-pgcompat-visitors/ # SQL-AST rewrites for PostgreSQL compatibility
│   ├── lakesoul-worker/         # Distributed worker library
│   ├── lakesoul-ivm/            # Incremental materialized view runtime
│   ├── lakesoul-vector/         # Vector index (IVF + RaBitQ)
│   ├── lakesoul-text/           # Full-text index core
│   ├── lakesoul-es-gateway/     # Elasticsearch-compatible gateway
│   ├── lakesoul-flight/         # Arrow Flight service (experimental, not Core GA)
│   ├── lakesoul-s3-proxy/       # S3 proxy (experimental, not Core GA)
│   ├── lakesoul-console/        # CLI console
│   ├── lakesoul-common/         # Shared Rust utilities
│   ├── lakesoul-observability/  # Shared observability setup
│   └── lakesoul-build-info/     # Product version and build provenance
│
├── integrations/                # JVM integrations and shared Java code
│   ├── lakesoul-common/         # Shared Java utilities (protobuf, config, etc.)
│   ├── dbt/                     # dbt adapter
│   ├── lakesoul-spark/          # Apache Spark 3.5 integration (Scala 2.12)
│   ├── lakesoul-flink/          # Apache Flink integration (Java + Scala)
│   ├── lakesoul-presto/         # Presto/Trino integration
│   ├── native-io/
│   │   └── lakesoul-io-java/    # Java JNI bridge (loads liblakesoul_io_c.so)
│   └── javadoc/
│
├── python/                      # Python bindings (maturin/PyO3, pyproject.toml); also a Cargo workspace member
│
├── script/
│   ├── meta_init.sql            # PostgreSQL schema DDL
│   ├── meta_init_for_local_test.sh
│   ├── meta_rbac_init.sql       # RBAC row-level security policies
│   └── meta_cleanup.sql
│
└── docker/                      # Docker-compose setups for local dev
```

---

## Tech Stack

| Component | Technology |
|---|---|
| Metadata store | PostgreSQL 14+ supported; devenv and CI run PostgreSQL 18 (ACID, MVCC, RBAC row-level security) |
| Native IO/merge | Rust — DataFusion, Arrow, Parquet, Vortex, object_store |
| Async runtime | Tokio (full features) |
| gRPC | Tonic |
| Java bridge | JNI via `lakesoul-io-c` / `lakesoul-metadata-c` (C FFI) |
| Spark | Apache Spark 3.5.8, Scala 2.12 |
| Flink | Apache Flink (Java + Scala) |
| Python | PyO3 + maturin, pyarrow |
| Build (Rust) | Cargo stable toolchain + rustfmt + clippy |
| Build (JVM) | Maven, Java 8 target |

---

## Build Commands

### Prerequisites

1. **PostgreSQL 14+** running locally with a test database:
   ```sh
   ./script/meta_init_for_local_test.sh -j 1
   ```
   Default test credentials: user=`lakesoul_test`, password=`lakesoul_test`, db=`lakesoul_test`

2. **protoc** (Protocol Buffers compiler) — required for Rust `build.rs` code generation.

3. **JDK 11** (for Maven builds, despite Java 8 source/target compatibility).

### Development Environment

- Linux x86_64 GNU is the supported native development platform. Prefer the pinned Nix shell: `nix develop`; use `nix develop .#jdk11` for Java 11 Maven/Spark/Flink work and `nix develop .#formatter` for formatters only. Do not update `flake.lock` incidentally.
- `devenv up` starts PostgreSQL 18 at `127.0.0.1:5432` and RustFS at `127.0.0.1:9000` (console `:9001`). PostgreSQL uses database/user/password `lakesoul_test`; RustFS uses access and secret key `rustfsadmin`. State persists in `.devenv/state`.
- Multiple jj workspaces / Git worktrees: keep `rust/target` and Cargo’s intermediate build directory local to each checkout. Do not point `CARGO_TARGET_DIR` or `CARGO_BUILD_BUILD_DIR` at another checkout. Shared outputs can overwrite the native libraries used by JVM tests; shared intermediates can reuse stale code even for sequential builds. Use a compiler cache to reuse dependencies across trusted checkouts.
- For manual setups, provide Rust stable (from `rust-toolchain.toml`), `protoc` 23.x, JDK 11, Maven, PostgreSQL 14+ with `psql`, Python 3.11+ with `uv` and Maturin, Node.js 18+ with npm, Clang/LLVM, `pkg-config`, `treefmt`, and Lefthook.
- Services initialize the LakeSoul metadata schema from `script/meta_init.sql`; existing service state requires the repository migration tools. Tests may need to create their expected object-store bucket.
- Set `LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'`, `LAKESOUL_PG_USERNAME='lakesoul_test'`, and `LAKESOUL_PG_PASSWORD='lakesoul_test'` when using the local services.

---

### Rust

```sh
# Build the workspace `default-members` (use -p for others, e.g. postgres-lakesoul)
cargo -q build --profile test-fast

# Build release
cargo -q build --release

# Run all tests (requires PostgreSQL)
RUST_BACKTRACE=full cargo -q test --profile test-fast

# Run tests for a specific package
cargo -q test --profile test-fast --package lakesoul-io
cargo -q test --profile test-fast --package lakesoul-metadata

# Lint
cargo fmt --all --check
cargo -q clippy --profile test-fast

# Build the C FFI libraries (used by Java JNI)
cargo -q build --release -p lakesoul-io-c
cargo -q build --release -p lakesoul-metadata-c
# Output: rust/target/release/liblakesoul_io_c.so
```

The Rust toolchain is pinned to `stable` in `rust-toolchain.toml`.

---

### Java / Maven (Spark & Flink)

The Java build **requires** the Rust C FFI `.so`/`.dylib` files to be built first
and placed at `rust/target/release/`.

```sh
# Build everything (skip tests)
mvn -q -B clean package -DskipTests --file pom.xml

# Run Spark tests (subset 1)
mvn -q -B clean test -pl integrations/lakesoul-spark -am -Pcross-build -Pparallel-test \
    -Dtest='UpdateScalaSuite,ReadSuite,...' -Dsurefire.failIfNoSpecifiedTests=false

# Run Flink tests
mvn -q -B clean test -pl integrations/lakesoul-flink -am -Pcross-build

# Generate test report
mvn -q surefire-report:report-only -pl integrations/lakesoul-spark -am
```

---

### Python

The Python package uses [maturin](https://github.com/PyO3/maturin) to compile the
Rust extension and [uv](https://github.com/astral-sh/uv) for dependency management.

```sh
cd python

# Install dev dependencies
uv sync --group dev

# Build and install the Rust extension in-place (development mode)
uv run maturin develop

# Run tests
uv run pytest tests/

# Build a release wheel
uv run maturin build --release
```

---

## Key Architecture Concepts

### Metadata Layer (`rust/lakesoul-metadata`)
- All table/partition/data-commit metadata is stored in **PostgreSQL**.
- The `DaoType` enum in `src/lib.rs` lists the metadata operations dispatched by code. Other modules (catalog, transaction, maintenance, ACL, GC/cleanup, etc.) also execute SQL directly.
- `execute_query`, `execute_query_scalar`, `execute_insert`, and `execute_update` are the async entry points for `DaoType` operations, used by both Rust and the JNI bridge.
- Connection pooling via `bb8-postgres`; results cached with `cached` crate.
- RBAC uses PostgreSQL row-level security (`meta_rbac_init.sql`).
- Any metadata table/schema change in the `4.2.0` development cycle must add a
  migration file at `script/metadata-migrations/V4000002__release_4_2_0.sql`
  and keep `script/meta_init.sql` in sync for fresh installations.

### IO Layer (`rust/lakesoul-io`)
- Implements vectorised **merge-on-read** for LSM-Tree style hash-partitioned tables.
- Built on **DataFusion** physical plan execution; custom `PhysicalPlan` nodes live in `src/physical_plan/`.
- Object store abstraction via `object_store` crate (S3, local, HDFS optional via `hdfs` feature).
- Local disk **data cache** implemented in `src/cache/`.
- `LakeSoulReader` (`src/reader.rs`) and async writer (`src/writer/`) are the primary public APIs.
- Data files are Parquet or Vortex (`src/file_format.rs`, `src/file_format/vortex/`).

### Java JNI Bridge (`integrations/native-io/lakesoul-io-java`)
- Loads native shared libraries at runtime from the classpath.
- Provides Java-callable wrappers for `LakeSoulReader`, `LakeSoulWriter`, and metadata operations.

### Spark Integration (`integrations/lakesoul-spark`)
- `LakeSoulSparkSessionExtension` registers custom rules and strategies.
- `LakeSoulTable` is the DataFrame/SQL API entry point (similar to Delta's `DeltaTable`).
- `SparkMetaVersion` bridges Spark to the metadata client via JNI.
- Custom ANTLR4 grammar extends Spark SQL with LakeSoul-specific syntax.
- Compaction service lives under `spark/compaction/`.

### Flink Integration (`integrations/lakesoul-flink`)
- Provides `TableSource` and `TableSink` for both batch and streaming.
- Supports Flink CDC with auto DDL sync and exactly-once semantics.

---

## Environment Variables / Configuration

| Variable | Purpose |
|---|---|
| `lakesoul.pg.url` | PostgreSQL JDBC URL for metadata |
| `RUST_BACKTRACE` | Set to `full` for detailed Rust panics in tests |
| `RUSTFLAGS` | Set to `-Awarnings` in CI to suppress warnings as errors |

Local config files:
- `dev/lakesoul.properties` — local docker-compose test runtime properties

---

## Command preferences

- Use `cargo -q` instead of `cargo`.
- Use `cargo test --profile test-fast` (and other heavy Cargo builds with
  `--profile test-fast`); the default debug profile fills the local disk.
- Use `mvn -q` instead of `mvn`.
- When using Nix (or if a bare-host build fails with a missing tool such as `libclang` or `protoc`), run `cargo`/`mvn`/`protoc` inside the Nix shell: `nix develop -c cargo -q check -p <package>` (use `nix develop .#jdk11 -c mvn -q ...` for Java 11 Maven; the default shell is JDK 17). Retry under `nix develop -c` when Nix is available before reporting an environment problem.
- Prefer quiet command output unless debugging failures.

## Context budget

This repo has large generated/lock files. Do not open them unless the user asks
or the task requires them.

Avoid:
- Cargo.lock
- **/target/
- **/build/
- .direnv/
- .devenv/
- **/node_modules/
- **/uv.lock
- flake.lock

For dependency questions, read Cargo.toml first. Only inspect Cargo.lock for
lockfile conflicts, exact resolved versions, supply-chain audit, or reproducible
build issues.
Do not read `Cargo.lock` unless the task is specifically about dependency resolution, lockfile conflicts, version auditing, or reproducible builds. 
Prefer reading `Cargo.toml` first for dependency questions.
When searching the repository, exclude generated or lock files where possible: `rg --glob '!Cargo.lock' ...`


## CI / GitHub Actions Workflows

| Workflow | Trigger | What it does |
|---|---|---|
| `rust-ci.yml` | Push/PR touching `rust/**` or root Cargo files; nightly | Cargo test with PostgreSQL + RustFS services, plus Clippy lint check; nightly runs the full IVM suite |
| `maven-test.yml` | Push/PR touching JVM modules or the native crates they link | Builds Rust `.so`, then runs Spark + Flink Maven tests |
| `flink-cdc-test.yml` | Nightly / dispatch | End-to-end Flink CDC tests |
| `python-ci.yml` | Push/PR touching `python/**` or the Rust crates it links | Python build + pytest |
| `native-build.yml` | Push touching native crates / dispatch | Linux x64 release native library builds |

Other workflows (`pg-client-compat`, `tpch-compat`, `compatibility-ci`, `consistency-ci`, `ivm-bench`, `release-build`, the compaction e2e suites, image and website builds) are in `.github/workflows/`.

### Rust build cache

Before editing `.github/workflows/`, CI cache keys, or Rust integration-test
targets, read `.github/RUST_CI_CACHE.md` for the `Swatinem/rust-cache`
key/superset rules, jemalloc TLS constraint, and merged test-harness conventions.

---

## Contribution Guidelines

- Branch naming: `feature/<short-description>` or `bug/<short-description>`
- PR title format: `[Component] Description` (e.g., `[Flink] add table source implementation`)
- All changes should include tests.
- Keep diffs small and self-contained.
- Open an issue before large changes to discuss the approach.
- Tag issues with the relevant component (`spark`, `flink`, `rust`, `python`, etc.).

---

## Common Pitfalls

1. **Protoc not installed** — `cargo -q build` will fail with a codegen error. Install `protoc` first.
2. **Native libraries missing for Maven tests** — `lakesoul-io-java` needs the `.so` on the classpath or at `rust/target/release/`. Build Rust first.
3. **PostgreSQL not running** — both Rust and JVM tests need a live PostgreSQL instance. Run `meta_init_for_local_test.sh` to initialize the schema.
4. **Crates outside `default-members`** — a bare `cargo build`/`cargo test` skips crates such as `postgres-lakesoul`, `lakesoul-ivm`, `lakesoul-io-c` and `lakesoul-metadata-c`. Select them with `-p <crate>`.
5. **Python maturin build** — run `uv`/`maturin` from the `python/` directory, where `pyproject.toml` lives, even though `python` is a member of the root Cargo workspace.

## Explaining how code works

When the user asks how a part of the codebase works, explain it as a data flow
rather than file by file: the entry points, the core data structures, the path
from input to output, and where state changes, concurrency and errors come in.
Include the risks you found, such as race conditions, stale state or resource
leaks, and say which parts are uncertain or assumed. Add an ASCII data flow
diagram when it makes the path easier to follow.


## Code review instructions

When reviewing pull requests, ignore changes to `Cargo.lock`.

Do not leave review comments on `Cargo.lock` unless:
- the lockfile change introduces an obvious supply-chain/security risk;
- the PR is specifically about dependency updates;
- the user explicitly asks to review lockfile changes.

For normal code reviews, treat `Cargo.lock` changes as generated dependency-resolution output.
Focus review comments on source code, build configuration, tests, and public API behavior.
