# LakeSoul 4.1.0 Release Notes

LakeSoul `4.1.0` is a minor Core release over `4.0.0`. The physical file
formats, the default write format (`vortex-compact`), the Maven artifact IDs,
and the supported native platform are unchanged from `4.0.0`. Read the
[LakeSoul 4.1.0 Upgrade Guide](upgrade-4.1.0.md) before upgrading an existing
deployment: `4.1.0` adds a metadata migration and requires a complete runtime
replacement.

LakeSoul Core and the Python package have independent release versions. The
Core release tag is `v4.1.0`; the compatible Python release is `2.1.0` with tag
`py-v2.1.0`.

## Highlights

`4.1.0` is a large capability release over `4.0.0`. Rather than an itemized
list, the main improvements are:

- **PostgreSQL protocol compatibility.** Substantially expanded native
  PostgreSQL wire-protocol and SQL compatibility: `psql`, JDBC, `pgx`,
  SQLAlchemy, dbt and data-integration tools work against the LakeSoul endpoint
  for queries, DDL/DML, transactions, `COPY`, catalog introspection,
  subscriptions and foreign tables.
- **Distributed execution.** Metadata-driven scan planning, worker discovery
  and admission control, distributed joins and aggregates, distributed
  compaction, and distributed IVM refresh. The runtime ships as a single
  `lakesoul` executable with coordinator, worker and runner roles.
- **IVM incremental computation.** `INSERT ... SELECT` incremental maintenance
  over LakeSoul commit logs, with broad SQL coverage, keyed state, cascading
  views, partition pruning and crash-safe distributed refresh.
- **Vector retrieval.** IVF + RaBitQ vector indexes with pgvector-compatible
  SQL and Python APIs, multi-vector search, incremental maintenance for CDC and
  partitioned tables, and a layered object-store cache.
- **Full-text retrieval.** Tantivy BM25 indexes with `text_match` /
  `text_score` SQL, top-k pushdown, incremental maintenance for CDC and
  partitioned tables, and query fast paths.
- **Security.** TLS and JWT authentication, workspace/domain isolation,
  table, column, schema and database privileges, row-level security policies,
  and ACL enforcement across the PostgreSQL endpoint and metadata access.
- **Operations and packaging.** Unified background maintenance for vector,
  text, compaction and cleanup; Helm chart and container images for the
  PostgreSQL endpoint; Flink `1.20.5` and Flink CDC `3.7.0-1.20` baselines.

## Upgrade summary

The supported production path is a cold upgrade from `4.0.0`:

1. Stop all LakeSoul writers, readers that mutate metadata, streaming/CDC jobs,
   and maintenance services.
2. Create and restore-test one consistent backup pair containing PostgreSQL
   metadata and table data from the same quiesced point.
3. Apply the `4.1.0` metadata migration with `script/metadata_migrate.py`
   before starting any `4.1.0` process.
4. Existing multi-tenant/RBAC deployments must also run
   `script/migrate_acl.sql`, `script/migrate_users.sql` and the updated
   `script/meta_rbac_init.sql`.
5. Replace all JARs, native libraries and service binaries/images together.
   Mixed `4.0`/`4.1` readers, writers, coordinators, workers or metadata
   processes are unsupported.

The supported rollback is restoration of both halves of the pre-upgrade backup
pair with `4.0.0` binaries. In-place downgrade after the `4.1.0` metadata
migration is not supported. See the
[LakeSoul 4.1.0 Upgrade Guide](upgrade-4.1.0.md) for the complete procedure,
backup verification, rollback boundaries and recovery steps.

### Metadata migration

`script/metadata-migrations/V4000001__release_4_1_0.sql` is the single
post-`4.0.0` metadata migration. It is idempotent and runs transactionally
through `script/metadata_migrate.py`, which records the migration version,
description, SHA-256 checksum, installation time and database role in
`lakesoul_schema_migrations`.

The migration creates the metadata objects for the `4.1` capabilities
(PostgreSQL schemas and views, ACL/RLS metadata, snapshots and tags,
subscriptions, federation, detached jobs, IVM, secondary-index control plane,
vector/text maintenance queues, vector GC registry and triggers) and extends
the existing core tables. It also:

- adds `table_info.pg_schema` and a unique index on
  `(table_namespace, pg_schema, table_name)` for named tables;
- adds `creator` ownership columns to `namespace` and `table_info`, backfilled
  to the domain administrator;
- adds `pinned` to `data_commit_info` and `partition_info`;
- deletes orphaned `data_commit_info` rows that have no matching `table_info`
  row, then adds and validates the `data_commit_info.table_id` foreign key;
- installs the domain-immutability, partition-drop and vector GC triggers, and
  enables row-level security on the vector metadata tables.

Run the migration as the metadata table owner or a superuser with the default
`public` schema as `current_schema()`. Check for orphan commit rows and
duplicate named tables before taking the backup; the upgrade guide includes
the preflight queries.

### Behavior changes and removals

- **Spark legacy cleanup removed.** The legacy Spark compaction API
  (`CompactionTask`, `CompactionCommand`, `LakeSoulTable.compaction`), the Spark
  clean job and utilities (`CleanExpiredData`, `CleanOldCompaction`,
  `CleanUtils`), and the Spark Gluten integration are removed.
  `NewCompactionTask` / `LakeSoulTable.newCompaction` remain. Use
  `lakesoul background_maintenance` for LakeSoul's compaction and cleanup
  runner; do not run it alongside the Flink async clean job against the same
  discard queue.
- **Flink CDC baseline.** Flink CDC moves from `3.5.0` to `3.7.0-1.20` on
  Flink `1.20.5`. Recovery of a Flink CDC `3.5` savepoint into `3.7.0-1.20`
  has not been verified; use a stopped cutover with source retention or an
  independently tested replay/backfill procedure.
- **Python requirements.** LakeSoul Python `2.1.0` requires Python `3.11+`,
  PyArrow `>=16,<25`, and aligns with PySpark `3.5.8`, Ray `>=2.55` and Daft
  `>=0.7.15`.
- **Single executable.** The Rust runtime is packaged as one `lakesoul`
  executable with `pg_endpoint`, `worker`, `subscribe`, `index_maintenance`,
  `subscription_runner` and `background_maintenance` subcommands.
- **RBAC upgrades.** Existing RBAC metadata must be upgraded with
  `script/migrate_acl.sql`, `script/migrate_users.sql` and the updated
  `script/meta_rbac_init.sql` after the metadata migration. Existing tables
  preserve their previous domain read/write behavior through
  `script/migrate_acl.sql`; new tables default to owner read/write and
  same-domain read-only.

The physical format defaults and file-format compatibility are unchanged:
`vortex-compact` remains the default write format, and mixed Parquet/Vortex
snapshots remain readable. No table-data rewrite or Parquet-only window is
needed for the `4.0.0` to `4.1.0` upgrade; keep the backup pair until the
upgrade is accepted.

## Maven coordinates

Starting with `4.0.0`, the Maven `<version>` is the LakeSoul Core version and
runtime/Scala compatibility versions are encoded in the `artifactId`. `4.1.0`
keeps the same artifact IDs and updates only the version.

| Artifact | Coordinate |
|---|---|
| Parent POM | `com.dmetasoul:lakesoul-parent:4.1.0` |
| Shared JVM utilities | `com.dmetasoul:lakesoul-common:4.1.0` |
| Java native bridge | `com.dmetasoul:lakesoul-io-java:4.1.0` |
| Spark connector | `com.dmetasoul:lakesoul-spark-3.5_2.12:4.1.0` |
| Flink connector | `com.dmetasoul:lakesoul-flink-1.20_2.12:4.1.0` |
| Presto connector | `com.dmetasoul:lakesoul-presto-0.296:4.1.0` |

No relocation artifacts are published for pre-`4.0.0` connector names. Do not
mix `4.0.0` and `4.1.0` JARs or embedded native libraries in one deployment.

### GitHub Release assets

```text
lakesoul-spark-3.5_2.12-4.1.0.jar
lakesoul-flink-1.20_2.12-4.1.0.jar
lakesoul-presto-0.296-4.1.0.jar
lakesoul-4.1.0-src.tar.gz
SHA256SUMS
SHA256SUMS.asc
SBOM.spdx.json
```

`lakesoul-common` and `lakesoul-io-java` are available from Maven Central and
are not duplicated as GitHub Release assets. Rust native libraries are embedded
in the JVM artifacts and are not published independently.

### Container images and Helm chart

Release tags also publish the companion deployment images:

```text
ghcr.io/lakesoul-io/lakesoul:4.1.0
ghcr.io/lakesoul-io/lakesoul-all-in-one:4.1.0
```

The Kubernetes Helm chart lives in
`rust/postgres-lakesoul/helm/lakesoul-pg`. The all-in-one image is an
evaluation/single-node shape; production deployments should use an external
metadata PostgreSQL and object store.

## Compatibility and runtime baselines

The release CI baselines identify the exact versions exercised by the `4.1.0`
release gates.

| Component | `4.1.0` baseline | Release CI baseline | Status |
|---|---|---|---|
| Spark | Spark `3.5.8`, Scala `2.12.15`, Java 11 | Spark `3.5.8`, Scala `2.12.15`, Temurin 11 | GA |
| Flink | Flink `1.20.5`, Scala `2.12`, Java 11 or later | Flink `1.20.5` build; `1.20.0` install smoke, Java 11 | GA |
| Flink CDC | `3.7.0-1.20` | `3.7.0-1.20` | GA; `3.5` savepoint reuse unverified |
| Presto | Presto `0.296`, Java 17 | Presto `0.296`, Temurin 17 | GA |
| PostgreSQL | PostgreSQL 14 or later | PostgreSQL `18` | GA |
| Python | LakeSoul Python `2.1.0`, Python `3.11+` | Python `3.11` | Independent release |
| Native platform | Linux x86_64 GNU (`x86_64-unknown-linux-gnu`) | Linux x86_64 GNU | GA |

### Python compatibility

| Component | Supported range | Status |
|---|---|---|
| LakeSoul Python | `2.1.0` (`py-v2.1.0`) | Independent release |
| Python | `>=3.11` | GA |
| Official wheel platform | Linux x86_64, manylinux2014 | GA |
| PyArrow | `>=16,<25` | GA |
| PySpark extra | `3.5.8` | GA |
| Ray extra | `>=2.55` | Optional |
| Daft extra | `>=0.7.15` | Optional |
| PyTorch extra | `>=1.11` | Optional |

A Core tag does not publish Python, and a Python tag does not publish Core
artifacts or change the website's latest stable Core version.

### Native platform support

Official `4.1.0` artifacts support only Linux x86_64 GNU. Linux aarch64, Linux
musl, macOS, Windows and 32-bit platforms remain unsupported; official
artifacts are not published for them.

## Known issues and limitations

- LakeSoul is PostgreSQL-native, not a drop-in PostgreSQL server. The
  [PostgreSQL compatibility reference](../../website/docs/engine/postgres/compatibility.md)
  records the supported SQL surface and refused forms.
- Mixed `4.0`/`4.1` readers, writers, connector JARs, native libraries,
  coordinators, workers or metadata processes are unsupported.
- In-place downgrade to `4.0.0` after applying the `4.1.0` metadata migration
  is unsupported; restore the matching pre-upgrade metadata and table-data
  backup pair instead.
- Spark legacy compaction, Spark clean jobs and Spark Gluten integration are
  removed. Remaining Spark jobs must be migrated before deploying `4.1.0`.
- Flink CDC `3.5` savepoint recovery into `3.7.0-1.20` is not verified.
- Only Linux x86_64 GNU has official native support.
- LakeSoul Python `2.1.0` no longer supports Python `3.10`.
- Automatic text index maintenance uses the owner-only
  `public.text_maintenance_queue`; under RBAC, run `lakesoul index_maintenance`
  as the metadata table owner (a `BYPASSRLS` service role alone can publish
  vector metadata but cannot consume the text queue).
- The all-in-one image has no metadata HA and is intended for evaluation, not
  as a production HA deployment.

## Upgrade and recovery

Follow the complete [LakeSoul 4.1.0 Upgrade Guide](upgrade-4.1.0.md). Do not
infer rollback support from file-format compatibility, snapshot time travel or
mixed-format read support.
