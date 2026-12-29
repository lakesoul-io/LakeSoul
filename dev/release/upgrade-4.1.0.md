# LakeSoul 4.1.0 Upgrade Guide

This guide defines the supported upgrade path from LakeSoul Core `4.0.0` to
`4.1.0`, the required metadata migration and RBAC steps, the backup procedure,
and the supported rollback and recovery paths. Read it together with the
[LakeSoul 4.1.0 release notes](release-4.1.0.md).

LakeSoul `4.1.0` is a cold upgrade. Mixed `4.0`/`4.1` readers, writers,
connector JARs, native libraries, coordinators, workers and metadata processes
are unsupported. In-place downgrade after the `4.1.0` metadata migration is
unsupported; restore the matching pre-upgrade backup pair instead.

## 1. Supported upgrade paths

| Source | Target | Support status | Required path |
|---|---|---|---|
| `4.0.0` | `4.1.0` | Supported cold upgrade | Stop all LakeSoul activity, create and restore-test one consistent backup pair, migrate metadata, run the RBAC scripts if enabled, and replace every runtime together. |
| Other `4.0.x` versions | `4.1.0` | Not verified | Validate the exact source version with the complete `4.1.0` release gates, or upgrade to the verified `4.0.0` baseline first. |
| `3.x` and earlier | `4.1.0` | No direct production upgrade | Upgrade to `4.0.0` first using the [4.0 upgrade guide](upgrade-4.0.0.md), including its Parquet-only window and Vortex boundary, then follow this guide. |
| `4.1.x` | Later `4.1.x` | Forward-fix path | Follow the target patch release notes; do not infer downgrade compatibility. |
| Any newer release | `4.1.0` | Unsupported downgrade | Restore a backup created by the older release instead. |

LakeSoul `4.1.0` keeps the physical file formats and the default write format
from `4.0.0`. Existing Parquet, Vortex and Vortex Compact files are readable
without rewriting. The format default does not make mixed-version operation
supported or permit an unsupported in-place downgrade after the metadata
migration.

The supported native release platform is Linux x86_64 GNU. Linux aarch64,
Linux musl, macOS, Windows and 32-bit deployments are outside the `4.1.0` Core
release support boundary.

## 2. Required runtime and dependency changes

### 2.1 Runtime baselines

| Component | `4.1.0` baseline |
|---|---|
| Spark | Spark `3.5.8`, Scala `2.12.15`, Java 11 build/runtime baseline |
| Flink | Flink `1.20.5`, Scala `2.12`, Java 11 or later |
| Flink CDC | Flink CDC `3.7.0-1.20` |
| Presto | Presto `0.296`, Java 17 |
| PostgreSQL metadata store | PostgreSQL 14 or later; release CI uses PostgreSQL `18` |
| Native platform | Linux `x86_64-unknown-linux-gnu` |
| Rust runtime | Single `lakesoul` executable with role subcommands |

Presto must run on Java 17. Do not reuse a Java 11 Presto coordinator or
worker process, and do not run mixed old/new coordinators and workers during
the upgrade. Spark and Flink runtime versions remain in the supported `4.1.0`
baselines; Flink moves from `1.20.0` to `1.20.5` and Flink CDC moves from
`3.5.0` to `3.7.0-1.20`.

### 2.2 Maven coordinates

The Maven `<version>` is the LakeSoul Core version; runtime and Scala
compatibility versions are encoded in the `artifactId`. `4.1.0` keeps the
artifact IDs introduced in `4.0.0` and changes only the version:

| Module | `4.1.0` coordinate |
|---|---|
| Parent POM | `com.dmetasoul:lakesoul-parent:4.1.0` |
| Shared JVM utilities | `com.dmetasoul:lakesoul-common:4.1.0` |
| Java native bridge | `com.dmetasoul:lakesoul-io-java:4.1.0` |
| Spark connector | `com.dmetasoul:lakesoul-spark-3.5_2.12:4.1.0` |
| Flink connector | `com.dmetasoul:lakesoul-flink-1.20_2.12:4.1.0` |
| Presto connector | `com.dmetasoul:lakesoul-presto-0.296:4.1.0` |

Replace every `4.0.0` JAR with the `4.1.0` JAR from the same artifact ID. Remove
old JARs from application images, Spark `--jars`, Flink `lib`, Presto plugin
directories and any shaded dependency sets. Do not place old and new artifacts
on one classpath. No relocation artifacts are published for pre-`4.0.0`
connector names; deployments still using the old coordinates must follow the
[4.0 upgrade guide](upgrade-4.0.0.md#22-maven-coordinates) first.

`lakesoul-common` and `lakesoul-io-java` are published to Maven Central; the
shaded connector JARs are also published as GitHub Release assets. Rust native
libraries are embedded in the JVM artifacts and are not standalone release
assets.

### 2.3 Python

LakeSoul Python is released independently from LakeSoul Core. The Python
release aligned with Core `4.1.0` is `2.1.0` (tag `py-v2.1.0`).

| Component | `4.1.0` compatibility |
|---|---|
| LakeSoul Python | `2.1.0` |
| Python | `>=3.11` |
| Official wheel platform | Linux x86_64, manylinux2014 |
| PyArrow | `>=16,<25` |
| PySpark extra | `3.5.8` |
| Ray extra | `>=2.55` |
| Daft extra | `>=0.7.15` |
| PyTorch extra | `>=1.11` |

Python `3.10` is no longer supported by Python `2.1.0`; upgrade the Python
environment before deploying `4.1.0` workloads. The Python package reads and
writes the same table formats and metadata schema as the Core connectors.

### 2.4 Container images and Helm chart

The `4.1.0` Rust runtime is packaged as one `lakesoul` executable. Its roles
are started as subcommands:

```text
lakesoul pg_endpoint
lakesoul worker
lakesoul subscribe
lakesoul index_maintenance
lakesoul subscription_runner
lakesoul background_maintenance
```

If a deployment invokes separate endpoint/worker binaries from a source build
or custom image, update its commands and manifests to use `lakesoul` and the
appropriate subcommand. The release images are:

```text
ghcr.io/lakesoul-io/lakesoul:4.1.0
ghcr.io/lakesoul-io/lakesoul-all-in-one:4.1.0
```

The Kubernetes Helm chart is in `rust/postgres-lakesoul/helm/lakesoul-pg`.
The all-in-one image is an evaluation shape with a single metadata PostgreSQL
instance, one worker and one coordinator; production deployments should use an
external metadata PostgreSQL, object storage and the Helm chart.

## 3. Metadata migration

### 3.1 What V4000001 changes

The `4.1.0` metadata schema is applied by
`script/metadata-migrations/V4000001__release_4_1_0.sql`. It is the single
migration for all `4.1` metadata changes. The migration is idempotent and runs
transactionally through `script/metadata_migrate.py`, which records the
version, description, SHA-256 checksum, installation time and database role in
`lakesoul_schema_migrations`. An applied migration whose checksum or
description no longer matches the repository fails validation.

The migration:

- creates the new metadata tables and schemas for the `4.1` capabilities:
  PostgreSQL metadata schema (`pg.views`, `pg.schemas`, `pg.schema_acl`),
  table snapshots and tags (`table_snapshot`, `snapshot_commit`,
  `table_snapshot_tag`), subscriptions (`subscription`), federation
  (`federation`), detached jobs (`job`), IVM (`ivm`), maintenance metadata
  (`maintenance.lease`), secondary-index control plane (`index_shard`,
  `index_commit`, `index_lease`, `index_read_lease`, `index_drop`),
  vector/text maintenance queues (`maintenance_queue`,
  `text_maintenance_queue`, `index_source_snapshot`),
  `vector_gc_object_registry`, ACL/RLS metadata (`table_acl`,
  `namespace_acl`, `domain_admin`, `table_rls`, `row_policy`,
  `table_column_acl`), and the domain/user directory (`domain`,
  `lakesoul_user`, `domain_user`);
- adds `table_info.pg_schema` (not null, default `'public'`) and a unique
  index on `(table_namespace, pg_schema, table_name)` for named tables;
- adds `creator` to `namespace` and `table_info`, backfilled to
  `<domain>_admins` when the column is new;
- adds `pinned` to `data_commit_info` and `partition_info`;
- deletes orphaned `data_commit_info` rows that have no matching `table_info`
  row, then adds and validates the `data_commit_info_table_id_fkey` foreign key
  (`ON DELETE CASCADE` to `table_info`);
- installs the domain-immutability triggers, the text maintenance queue
  partition-drop trigger and the vector GC trigger functions/triggers;
- enables row-level security on `index_source_snapshot` and
  `maintenance_queue`, installs their `vector_metadata_read` policy and moves
  owner-scoped objects to the owner of `table_info`.

The `V4000000__core_4_0_0.sql` migration remains in the directory. If a
`4.0.0` database has no migration-history table or no recorded `V4000000`
entry, `metadata_migrate.py migrate` applies `V4000000` first (its statements
are idempotent on a `4.0` schema) and then applies `V4000001`.

The migration updates existing metadata rows (`creator` and safe backfills) and
deletes orphan commit rows. It is not a repair mechanism for an already
inconsistent store; inspect the preflight results before proceeding.

### 3.2 Requirements for running the migration

- Stop all LakeSoul writers, readers that mutate metadata, streaming jobs,
  CDC jobs, compaction/cleanup jobs, metadata-maintenance processes and
  coordinated services before running the migration. The migration takes
  transactional DDL locks, including access-exclusive locks on metadata
  relations in its security sections.
- Run it as the owner of `public.table_info` or as a PostgreSQL superuser. The
  migration rejects an unprivileged installer and transfers newly created
  owner-scoped objects to the `table_info` owner.
- Use the default `public` schema as `current_schema()` (the default
  `search_path` normally does this). The vector GC registry installation
  refuses to run when `current_schema()` is not `public`.
- Do not run `script/meta_init.sql` against an existing deployment. It is for
  fresh deployments; existing deployments use `script/metadata_migrate.py`.
- Run only one migration process at a time. `metadata_migrate.py` holds a
  PostgreSQL advisory lock so concurrent deployers cannot apply the same
  migration independently.

### 3.3 Running the migration

`LAKESOUL_PG_URL` may be a JDBC PostgreSQL URL; the runner removes the
JDBC-only `stringtype` parameter for `psql`. `LAKESOUL_PG_USERNAME` and
`LAKESOUL_PG_PASSWORD` supply the PostgreSQL credentials when `PGUSER` and
`PGPASSWORD` are not set.

```bash
export LAKESOUL_PG_URL='jdbc:postgresql://metadata.example:5432/lakesoul?stringtype=unspecified'
export LAKESOUL_PG_USERNAME='lakesoul'
export LAKESOUL_PG_PASSWORD='...'

python3 script/metadata_migrate.py status
python3 script/metadata_migrate.py migrate
python3 script/metadata_migrate.py check
```

An explicit PostgreSQL URL can also be passed:

```bash
python3 script/metadata_migrate.py migrate \
  --database-url 'postgresql://lakesoul@metadata.example:5432/lakesoul'
```

`migrate` creates the migration-history table if needed, applies each pending
migration in its own transaction, and writes the history row in the same
transaction. A failed DDL statement therefore cannot leave a successful
history record. `check` must report that the schema is current at `V4000001`
before any `4.1.0` binary starts.

### 3.4 RBAC and multi-tenant deployments

If the `4.0.0` deployment uses LakeSoul RBAC/multi-tenancy, the metadata
migration alone is not enough. Run the following scripts **after**
`V4000001` and **before** starting a `4.1.0` process that enforces RBAC or the
user directory. Use `psql` with `ON_ERROR_STOP` as the metadata superuser (or
metadata administrator); these scripts use `psql` meta-commands and
`CREATE INDEX CONCURRENTLY`, so do not wrap them in an explicit transaction.

```bash
export PGURI='postgresql://lakesoul@metadata.example:5432/lakesoul'
export PGPASSWORD='...'

psql "$PGURI" -v ON_ERROR_STOP=1 -f script/migrate_acl.sql
psql "$PGURI" -v ON_ERROR_STOP=1 -f script/migrate_users.sql
psql "$PGURI" -v ON_ERROR_STOP=1 -f script/meta_rbac_init.sql
```

The scripts have distinct responsibilities:

1. `script/migrate_acl.sql` is the one-off ACL data migration. It creates ACL
   objects if an older deployment does not have them, adds missing `creator`
   columns, backfills `domain_admin` from the legacy `<domain>_admins` roles,
   and grants the previous domain-wide read/write behavior to existing tables
   as an explicit same-domain `rw` grant. Existing `creator` values are not
   modified. The script is idempotent.
2. `script/migrate_users.sql` backfills the `domain`, `lakesoul_user` and
   `domain_user` registry from existing namespaces, tables, `domain_admin`
   rows and `<domain>_users` / `<domain>_admins` PostgreSQL roles. It does not
   change passwords or grant roles. Run it before starting a pg-wire server that
   uses the `--rbac` user directory. It is idempotent.
3. `script/meta_rbac_init.sql` is the updated RLS/ACL script. Re-run it after
   upgrading to `4.1.0` to install the new ACL and RLS functions/policies,
   schema-aware policies and the kind-scoped vector ledger policies. It uses
   `CREATE INDEX CONCURRENTLY` and must be run with `psql -f` outside a
   transaction. The script also installs the updated domain/user, index
   sequence and metadata object grants.

After the scripts, verify that the user directory was populated and that RLS is
enabled on the core metadata tables:

```sql
select count(*) as domains from public.domain;
select count(*) as users from public.lakesoul_user;
select count(*) as memberships from public.domain_user;
select relrowsecurity from pg_class where relname = 'table_info';
select c.relowner::regrole
from pg_class c
where c.oid = 'public.text_maintenance_queue'::regclass;
```

`relrowsecurity` must be `t` for a multi-tenant deployment. The
`text_maintenance_queue` owner must be the metadata table owner; that owner (or
an equivalent owner role) must run `lakesoul index_maintenance` for automatic
text catch-up. A role with only `BYPASSRLS` can publish vector metadata but
cannot consume the owner-only text queue.

For an existing RBAC deployment, `script/migrate_acl.sql` preserves the previous
domain-wide read/write behavior for existing tables. Tables created after the
upgrade default to owner read/write and same-domain read-only; grant additional
access with `GRANT`. The updated `script/meta_rbac_add_domain.sql` and
`script/meta_rbac_add_user.sql` also register new domains and users in the
directory tables.

If RBAC is not used, the three scripts are not required for the `4.1.0`
upgrade. A deployment that enables RBAC for the first time after upgrading must
run them before starting the RBAC-enabled services.

### 3.5 Verification

Confirm the migration history and key objects before replacing any binary:

```sql
select version, description, installed_by
from public.lakesoul_schema_migrations
order by version;

select column_name
from information_schema.columns
where table_schema = 'public'
  and table_name = 'table_info'
  and column_name in ('table_schema_arrow_ipc',
                      'table_schema_arrow_ipc_json_hash',
                      'pg_schema');

select relreplident
from pg_class
where relname = 'data_commit_info';

select conname
from pg_constraint
where conname = 'data_commit_info_table_id_fkey';

select to_regclass('public.table_snapshot') is not null as table_snapshot,
       to_regclass('public.text_maintenance_queue') is not null as text_queue,
       to_regclass('public.vector_gc_object_registry') is not null as vector_gc,
       to_regclass('ivm.views') is not null as ivm_views,
       to_regclass('pg.views') is not null as pg_views;
```

Expected results: migration versions `4000000` and `4000001` are present;
the `table_info` arrow columns and `pg_schema` exist; `data_commit_info`
replica identity is `f` (`FULL`); the foreign key exists; and the new relation
checks are true. For RBAC deployments, also verify the RLS/user-directory
queries in [Section 3.4](#34-rbac-and-multi-tenant-deployments).

## 4. Behavior and operational changes

### 4.1 Physical file formats

The `4.1.0` writer default remains `vortex-compact`. Parquet, Vortex and
Vortex Compact snapshots, including mixed-format snapshots, remain readable
without conversion. Do not rewrite table data as part of this upgrade.

### 4.2 Spark legacy compaction, clean and Gluten removed

The `4.1.0` Spark connector removes the legacy compaction API
(`CompactionTask`, `CompactionCommand`, `LakeSoulTable.compaction` and the
Python compaction wrapper), the Spark clean job/utilities
(`CleanExpiredData`, `CleanOldCompaction`, `CleanUtils`) and the Spark Gluten
integration. `NewCompactionTask`, `LakeSoulTable.newCompaction` and the Flink
clean job remain.

Review and update deployment manifests, Spark jobs, notebooks and scheduled
commands before upgrading:

- Replace removed legacy `CompactionTask`/`CompactionCommand` invocations with
  `NewCompactionTask` / `LakeSoulTable.newCompaction`, or move compaction and
  cleanup to the Rust `lakesoul background_maintenance` runner.
- Replace removed Spark clean jobs with `lakesoul background_maintenance` (or
  keep the supported Flink clean job if already used).
- Remove Gluten-specific configuration, code and JARs.
- Do not run the Rust `lakesoul background_maintenance` cleaner and the Flink
  async clean job against the same discard queue at the same time. Choose one
  cleaner for a metadata database.

`lakesoul background_maintenance` uses the metadata mirror in the
`lakesoul_meta` namespace in the same metadata database. Provision the mirror
and logical replication subscription using `script/metadata-mirror/` after the
`4.1.0` PostgreSQL endpoint is running (see Section 7 step 12); the mirror
scripts create `lakesoul_meta` and the subscription through the destination
LakeSoul SQL endpoint. The all-in-one image provisions the mirror
automatically. The background maintenance process also needs at least one
`lakesoul worker`.

### 4.3 Flink CDC baseline and savepoints

Flink CDC moves from `3.5.0` to `3.7.0-1.20`. Replace the Flink CDC connector
dependencies with the `3.7.0-1.20` versions and rebuild/deploy affected Flink
CDC jobs. Savepoint recovery from a Flink CDC `3.5` job into `3.7.0-1.20` has
not been verified as part of the `4.1.0` release. Use a stopped cutover with
source retention or an independently tested replay/backfill procedure; do not
reuse an unverified `3.5` savepoint.

### 4.4 RBAC behavior

Existing RBAC deployments must run the scripts in
[Section 3.4](#34-rbac-and-multi-tenant-deployments). After `4.1.0`:

- existing tables keep their old domain read/write behavior through
  `script/migrate_acl.sql`'s explicit same-domain `rw` grants;
- new tables default to owner read/write and same-domain read-only;
- table, column, schema and database grants and row-level security policies
  are enforced by the `4.1.0` PostgreSQL endpoint and the updated metadata RLS
  functions;
- vector maintenance must run as the metadata table owner or a `BYPASSRLS`
  service role; automatic text catch-up requires the metadata table owner
  because `public.text_maintenance_queue` is owner-only.

### 4.5 New features and opt-in configuration

The `4.1.0` metadata schema installs the objects required for the new
capabilities, but their use remains opt-in:

- The PostgreSQL wire endpoint is started with `lakesoul pg_endpoint`; existing
  Spark, Flink, Presto and Python workloads keep using the connectors and
  native IO. The endpoint requires `--warehouse-prefix` and object-store
  settings for new tables.
- Distributed execution is enabled by configuring workers
  (`--distributed-workers` or Kubernetes discovery). The coordinator and all
  workers must be built from the same `4.1.0` version and use matching
  protocol/feature builds.
- IVM is installed but disabled per session until
  `SET lakesoul.ivm.enabled = on` (or `lakesoul pg_endpoint --ivm-default` /
  `LAKESOUL_PG_IVM_DEFAULT`). IVM targets need a primary key, `rowKinds` and
  `use_cdc = true`.
- Vector and text indexes are declared on tables and maintained by
  `lakesoul index_maintenance`; the supported migration does not create index
  declarations on existing tables.
- Snapshots/tags, subscriptions, federation, detached jobs and row-level
  security/grants are new metadata features; they do not modify existing table
  data until explicitly used.

## 5. Pre-upgrade checks

Complete and record every check before stopping the `4.0.0` deployment.

### 5.1 Inventory and runtime checks

1. Record every LakeSoul JAR name and version, native library version,
   Spark/Flink/Presto/Python version, Java version, PostgreSQL version,
   warehouse URI, object-store settings, namespace list and active
   tables/index declarations.
2. Verify the target hosts are Linux x86_64 GNU.
3. Verify Spark uses `3.5.8` and Scala `2.12.15` with Java 11.
4. Verify Flink uses `1.20.5`, Flink CDC uses `3.7.0-1.20`, and the JVM is
   Java 11 or later.
5. Verify Presto `0.296` will run on Java 17.
6. Verify Python environments use Python `3.11+`, PyArrow `>=16,<25` and
   LakeSoul Python `2.1.0` for `4.1` workloads.
7. Remove every `4.0.0` LakeSoul JAR/native library from deployment manifests
   and verify the planned `4.1.0` artifacts resolve to the same artifact IDs.
8. Identify all writers, readers that mutate metadata, Spark streaming jobs,
   Flink/Flink CDC jobs, Presto processes, Python jobs, PostgreSQL endpoint
   processes, workers, subscription runners, index maintenance and
   compaction/cleanup services. The backup and migration cannot begin until all
   of them are stopped.
9. Identify any jobs using removed Spark legacy compaction, Spark clean or
   Spark Gluten classes/paths and plan their replacement before the cutover.
10. Identify all Flink CDC jobs and decide how each will stop and replay from
    source; do not plan to reuse a `3.5` savepoint.
11. Identify whether RBAC/multi-tenancy is enabled, which roles exist, which
    domain administrators/users must be present in the directory, and who can
    run the metadata superuser scripts.
12. Confirm enough PostgreSQL and object-storage capacity for an immutable
    backup pair plus an isolated restore.
13. If planning to enable vector/text indexes or Rust `background_maintenance`
    after the upgrade, confirm object-store settings for all workers and check
    the metadata-mirror prerequisites only: source PostgreSQL logical WAL
    (`wal_level=logical`), replication slots/senders and a replication user
    that can read the three source tables. Do not create the mirror,
    publication or subscription yet; create them after migration and endpoint
    startup in Section 7 step 12.

Useful checks:

```bash
java -version
spark-submit --version
flink --version
python3 --version
psql "$PGURI" -v ON_ERROR_STOP=1 -c 'select version();'
```

Use the `psql` connection form appropriate to the deployment; do not pass a
JDBC URL directly to `psql`.

### 5.2 Metadata preflight

Capture row counts and the current schema before migration:

```bash
psql "$PGURI" -v ON_ERROR_STOP=1 -c "
select 'namespace', count(*) from namespace
union all select 'table_info', count(*) from table_info
union all select 'table_name_id', count(*) from table_name_id
union all select 'table_path_id', count(*) from table_path_id
union all select 'partition_info', count(*) from partition_info
union all select 'data_commit_info', count(*) from data_commit_info
union all select 'global_config', count(*) from global_config
order by 1;"

psql "$PGURI" -v ON_ERROR_STOP=1 -c "
select table_name, column_name, data_type, is_nullable
from information_schema.columns
where table_schema = 'public'
order by table_name, ordinal_position;"
```

Check for rows that the migration will remove or reject:

```sql
-- These orphan rows are deleted by V4000001 before the foreign key is added.
select count(*) as orphan_commit_rows
from data_commit_info d
where not exists (
    select 1 from table_info t where t.table_id = d.table_id
);

-- V4000001 creates a unique index on named tables after adding pg_schema
-- (default 'public'); resolve duplicates before migrating.
select table_namespace, table_name, count(*)
from table_info
where coalesce(table_name, '') <> ''
group by table_namespace, table_name
having count(*) > 1;

-- The migration must run as the table_info owner or a superuser.
select current_user,
       (select tableowner
          from pg_tables
         where schemaname = 'public' and tablename = 'table_info') as table_info_owner,
       (select rolsuper from pg_roles where rolname = current_user) as is_superuser;

-- The vector GC section requires current_schema() = public.
select current_schema();
```

If orphan commit rows are present, record and investigate them before taking
the backup; the migration will delete them. If duplicate named tables exist,
resolve the metadata inconsistency before migrating. If `current_user` is
neither `table_info_owner` nor a superuser, arrange for the migration to be run
by the owner or a superuser.

Record the current migration state if a history table already exists:

```bash
python3 script/metadata_migrate.py status
```

These queries are the preflight check. After [Section 5.3](#53-quiescence-check)
confirms that all writes have stopped, rerun the row-count and schema queries
immediately before `pg_dump` and use those quiesced results as the baseline
for restore verification in [Section 6.1](#61-postgresql-metadata-backup).
Ordinary commits that land after the preflight can otherwise cause a false
mismatch against the restored dump.

### 5.3 Quiescence check

Stop all LakeSoul writers and maintenance services. Cancel or drain Spark
streaming, Flink/Flink CDC, Presto queries, Python jobs, compaction, cleanup,
index maintenance, subscription runners, background maintenance, metadata
clients and any other process that can commit metadata. Block new application
deployments and metadata changes. Confirm no process can write while the
PostgreSQL metadata and table-data backups are taken and while the migration is
applied.

The required backup is a pair from this single quiesced point:

```text
pre-upgrade PostgreSQL metadata backup
+
pre-upgrade table-data backup
```

Backups taken while commits are still running, or metadata and table-data
backups from different points in time, are invalid for rollback.

## 6. Verified backup procedure

The `4.1.0` release gates verify a PostgreSQL custom-format dump together with
a table-data archive, destroy both working copies, restore both, and verify the
restored tables and metadata. Production backups must provide the same
properties for the deployment's storage system.

### 6.1 PostgreSQL metadata backup

With all LakeSoul activity stopped, immediately before taking the dump, rerun
the row-count and schema queries from
[Section 5.2](#52-metadata-preflight) and save their outputs as the quiesced
pre-upgrade baseline.

Capture the PostgreSQL cluster roles and memberships separately from the
single-database dump. `pg_dump` does not include cluster roles, role
memberships or their attributes, and an RBAC dump fails to restore if roles
such as the metadata table owner, `base_super_admin_role`, `base_admin_role`,
`base_user_role`, `<domain>`, `<domain>_admins`, `<domain>_users` or the user
roles do not exist on the target cluster. Run this as a cluster administrator
with the same connection environment as `pg_dump`:

```bash
mkdir -p "$BACKUP_DIR"

# Contains role definitions, attributes and memberships (and may contain
# password hashes); protect the backup set accordingly.
pg_dumpall --roles-only \
  --file="$BACKUP_DIR/lakesoul-roles.sql"
sha256sum "$BACKUP_DIR/lakesoul-roles.sql" \
  > "$BACKUP_DIR/lakesoul-roles.sql.sha256"

# Save a reviewable role and membership inventory beside the dump.
psql "$PGURI" -v ON_ERROR_STOP=1 -c "
select rolname, rolsuper, rolbypassrls, rolcanlogin, rolcreaterole, rolcreatedb
from pg_roles
order by 1;"
psql "$PGURI" -v ON_ERROR_STOP=1 -c "
select r.rolname as role, m.rolname as member
from pg_auth_members am
join pg_roles r on r.oid = am.roleid
join pg_roles m on m.oid = am.member
order by 1, 2;"
```

Then create the metadata dump:

```bash
pg_dump "$PGURI" \
  --format=custom \
  --file="$BACKUP_DIR/lakesoul-metadata.dump"
pg_restore --list "$BACKUP_DIR/lakesoul-metadata.dump" \
  > "$BACKUP_DIR/lakesoul-metadata.contents"
sha256sum "$BACKUP_DIR/lakesoul-metadata.dump" \
  > "$BACKUP_DIR/lakesoul-metadata.dump.sha256"
```

Save the quiesced row-count and schema output and the role/RBAC configuration
beside the dump.

Restore into an isolated database on a separate PostgreSQL cluster. A new
database created in the original cluster already shares its roles and will not
detect missing role capture or missing role memberships. Before `pg_restore`,
verify or recreate the required roles and memberships on the target cluster:

```text
Fresh isolated cluster:
  Recreate the LakeSoul owner, grant and user roles and their memberships from
  lakesoul-roles.sql before pg_restore. Skip or reconcile any statements for
  roles that already exist on the target cluster (for example the cluster
  bootstrap role such as postgres).

Existing target cluster:
  Compare the target role/membership inventory with the captured inventory and
  create every missing role and membership before pg_restore.
```

For an existing target cluster, verify that every owner and grant role
referenced by the dump exists and has the captured memberships; create missing
roles and memberships explicitly before proceeding. Do not use a blind
`psql -f lakesoul-roles.sql` with `ON_ERROR_STOP` against a cluster that already
has bootstrap roles unless those existing roles are handled first.

Then restore the database; listing the dump is not sufficient verification:

```bash
createdb "$RESTORE_DB"
pg_restore \
  --exit-on-error \
  --dbname="$RESTORE_DB" \
  "$BACKUP_DIR/lakesoul-metadata.dump"
```

Run the row-count and schema queries from
[Section 5.2](#52-metadata-preflight) against the isolated database and compare
them with the quiesced baseline captured immediately before the dump. If RBAC
is used, also verify that the expected PostgreSQL roles, memberships and policy
objects are present.

### 6.2 Table-data backup

Use an immutable, storage-native snapshot when available:

- S3-compatible storage: enable versioning and record the version/snapshot
  boundary, or copy every referenced object to a separate immutable bucket or
  prefix;
- HDFS: create and retain an HDFS snapshot of every LakeSoul warehouse path;
- local/shared filesystem: create a filesystem snapshot or a complete archive
  while the deployment is quiesced.

The release gate's local-filesystem equivalent is:

```bash
tar -C "$WAREHOUSE_PARENT" \
  -cf "$BACKUP_DIR/lakesoul-table-data.tar" \
  "$WAREHOUSE_NAME"
sha256sum "$BACKUP_DIR/lakesoul-table-data.tar" \
  > "$BACKUP_DIR/lakesoul-table-data.tar.sha256"
```

The backup must include every object referenced by `data_commit_info` and
`partition_info`, including data retained for historical snapshots required by
the recovery policy. Record object paths, object versions where available,
object count, total bytes, and checksums or provider ETags. A copy of only the
newest visible files is not a valid LakeSoul backup.

### 6.3 Restore verification

Restore the table data to an isolated bucket, prefix, HDFS snapshot clone or
filesystem path. Point the isolated metadata restore at the corresponding
restored paths without modifying production metadata. Verify at least:

- representative non-partitioned and range-partitioned tables;
- partition pruning/filter reads;
- primary-key merge/upsert results;
- snapshot data retained by the recovery policy;
- Spark, Flink, Presto and required Python readers;
- object count and checksums against the backup manifest.

A backup is verified only after this isolated metadata-and-table-data restore
succeeds. Record the dump checksum, table-data snapshot/version identifier,
restore location, verification commands, results and approver in one
backup-set record.

## 7. Upgrade procedure

1. Complete all checks in [Section 5](#5-pre-upgrade-checks).
2. Stop every writer, reader that mutates metadata, streaming/CDC job,
   compaction/cleanup job, index maintenance worker, subscription runner,
   background maintenance process, endpoint/worker process and scheduled
   deployment. Keep them stopped.
3. Immediately before the dump, rerun the row-count and schema queries from
   [Section 5.2](#52-metadata-preflight) now that all writes have stopped,
   record them as the quiescent baseline, and create one quiesced PostgreSQL
   and table-data backup pair using
   [Section 6](#6-verified-backup-procedure).
4. Restore the roles/memberships and both backups into an isolated environment
   on a separate PostgreSQL cluster and complete the verification reads. Do not
   continue with an unverified backup.
5. Apply and validate the metadata migration before deploying any `4.1.0`
   binary, using [Section 3.3](#33-running-the-migration). Confirm
   `metadata_migrate.py check` reports the schema is current at `V4000001`.
6. If RBAC/multi-tenancy is enabled (or will be enabled), run the scripts in
   [Section 3.4](#34-rbac-and-multi-tenant-deployments) and complete the
   verification queries in [Section 3.5](#35-verification).
7. Verify the new metadata objects with the queries in
   [Section 3.5](#35-verification).
8. Replace all LakeSoul JARs and embedded native libraries as one matching
   `4.1.0` set. Remove every `4.0.0` LakeSoul JAR/native library from
   application images, Spark `--jars`, Flink `lib` and Presto plugin
   directories. Do not leave mixed versions in any process image.
9. Update Flink CDC jobs to `3.7.0-1.20` and remove or replace removed Spark
   legacy compaction/clean/Gluten jobs and configuration. Do not reuse a Flink
   CDC `3.5` savepoint; use a stopped cutover with source retention or a
   verified replay/backfill.
10. Replace the Rust runtime/deployment images with `4.1.0`; update service
    commands to the single `lakesoul` executable (`pg_endpoint`, `worker`,
    `subscribe`, `index_maintenance`, `subscription_runner`,
    `background_maintenance`) and update Kubernetes manifests/Helm values as
    needed.
11. Upgrade Python environments to LakeSoul Python `2.1.0` on Python `3.11+`
    with a compatible PyArrow version where Python workloads are used.
12. Start the `4.1.0` readers/coordinators first, including
    `lakesoul pg_endpoint` if used, and validate representative tables. If
    using `lakesoul background_maintenance`, then—with the `4.1.0` endpoint
    running—create the `lakesoul_meta` mirror database, publication and
    logical replication subscription using `script/metadata-mirror/` (the
    mirror subscription requires the destination LakeSoul SQL endpoint and at
    least one row in source `public.data_commit_info`). Start at least one
    `lakesoul worker`, and only then enable the background maintenance
    process; do not run it alongside the Flink async clean job against the
    same discard queue.
13. Start controlled writers and validate:
    - Spark, Flink, Presto and Python reads of existing Parquet/Vortex tables;
    - append, partition-filter, primary-key/upsert and CDC writes;
    - metadata commits and snapshot visibility;
    - PostgreSQL endpoint connectivity and read/write behavior if used;
    - RBAC/token authentication, grants and row policies if enabled;
    - vector/text index builds and queries if declared;
    - IVM `INSERT ... SELECT` maintenance if enabled.
14. Start remaining workloads and resume traffic only after the controlled
    validation succeeds. Retain the pre-upgrade backup pair according to the
    production retention policy.

## 8. Rollback and recovery

### 8.1 Rollback boundary

Before the `V4000001` migration is applied, the deployment can be stopped and
returned to `4.0.0` without a metadata restore. Applying `V4000001` is the
documented point of no return for in-place rollback. The migration changes
metadata ownership, constraints, triggers and RLS security objects, and
`4.1` adds metadata that `4.0.0` maintenance/cleanup does not understand:

- pinned snapshots, tags and commit retention (`pinned` flags);
- IVM internal views, cursors, epochs and state tables;
- vector/text index control planes, source proofs, maintenance queues and GC
  registry;
- ACL/RLS metadata and the domain/user directory;
- PostgreSQL-only schemas/views, subscriptions, federation and detached jobs.

After `V4000001` has been applied, do not start `4.0.0` binaries or Spark/Flink
jobs against the migrated metadata database. `4.0.0` cleanup or compaction can
ignore `4.1` retention/state metadata and reclaim files needed by `4.1`
features, and the schema's ownership/security changes are not a supported
downgrade target.

The supported rollback is restoration of both members of the pre-upgrade
backup pair with `4.0.0` binaries. If retaining post-upgrade commits is more
important than returning to `4.0.0`, use a forward fix on `4.1.x` instead.

### 8.2 Restore the pre-upgrade backup pair

Use this path to return to `4.0.0`, including after using `4.1`-only features:

1. Stop and fence every `4.1` writer, coordinator, worker, subscription
   runner, index maintenance worker, background maintenance process, CDC job,
   compaction task and metadata client.
2. Preserve the failed `4.1` database and warehouse for incident analysis; do
   not overwrite the only copy.
3. Create a new storage location and a target PostgreSQL cluster/database.
   Before restoring metadata, ensure every role and membership captured in
   `$BACKUP_DIR/lakesoul-roles.sql` exists on the target cluster: recreate the
   captured roles/memberships on a fresh cluster (reconciling any pre-existing
   bootstrap role), or verify and create any missing roles and memberships on
   an existing cluster. A database created in the original cluster already
   shares those roles.
4. Restore the pre-upgrade table-data backup to the new location.
5. Restore the matching PostgreSQL dump to the new database. All owner and
   grant roles and memberships must already exist before `pg_restore`.
6. Update restored table paths only through a separately tested recovery
   procedure if the storage URI changed. Never combine metadata from one
   backup set with table files from another.
7. Deploy the exact pre-upgrade `4.0.0` JARs, embedded native libraries,
   Flink CDC `3.5.0` dependencies, runtime configuration, RBAC scripts and
   credentials against the restored pair. Do not run the `4.1.0` metadata
   migration or `4.1.0` RBAC scripts against this restored database.
8. Run the same isolated restore verification used to approve the backup, then
   perform application acceptance checks.
9. Switch production traffic only after validation. Retain the failed
   environment until the incident owner approves disposal.

This is disaster recovery from a backup, not in-place rollback. Data committed
after the pre-upgrade quiescence point is absent unless it is replayed through
a separately verified application process.

### 8.3 Apply a `4.1.x` forward fix

Use this path when retaining post-upgrade commits is more important than
returning to `4.0.0`:

1. Stop affected writers and preserve the current PostgreSQL database and table
   data.
2. Create and restore-test a new backup pair of the current `4.1.x` state
   before applying the fix.
3. Review the target `4.1.x` patch release notes for metadata, runtime and
   format instructions.
4. Apply only the documented patch metadata migration or repair procedure.
5. Deploy matching patch-version JARs, native libraries and `lakesoul` runtime
   as one set.
6. Validate metadata, Parquet/Vortex reads, affected writes, RBAC behavior and
   application invariants before resuming traffic.

A forward fix may include a documented data rewrite or metadata repair. It does
not restore `4.0` compatibility and must not be described as rollback.

### 8.4 Unsupported rollback patterns

The following procedures are unsupported after applying the `4.1.0` metadata
migration:

- replacing `4.1.0` JARs, native libraries or the `lakesoul` executable with
  `4.0.0` binaries in place;
- running `4.0` and `4.1` writers, readers or maintenance services against the
  same table or metadata database;
- rolling back only some Spark executors, Flink task managers, Presto
  coordinators/workers or Rust workers;
- restoring PostgreSQL without the matching table-data backup;
- restoring table data without the matching PostgreSQL backup;
- mixing backup sets from different timestamps;
- manually dropping or reversing `4.1` metadata tables, columns, triggers, RLS
  policies, ACL grants or ownership changes in a live database;
- deleting `4.1` metadata objects and starting `4.0.0` against the modified
  database;
- reusing an unverified Flink CDC `3.5` savepoint with Flink CDC
  `3.7.0-1.20`;
- running `4.0` Spark legacy compaction/clean jobs or Spark Gluten artifacts
  against the `4.1` deployment.

When in doubt, keep all writers stopped and choose either the complete
pre-upgrade backup restoration or a documented `4.1.x` forward fix.
