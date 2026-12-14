-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- LakeSoul 4.1 metadata schema.
--
-- Every metadata change made after the 4.0.0 release lives in this single
-- migration. `script/meta_init.sql` creates the same objects for a new
-- deployment; this file upgrades an existing 4.0 database.
--
-- Keep the statements idempotent: the migration also runs after `meta_init.sql`
-- on a fresh database, and development databases may already contain some of
-- these objects from an earlier 4.1 pre-release build.
--
-- Release policy: while 4.1 is unreleased, append new metadata changes here
-- instead of creating V4000002. Start a new file only after 4.1.0 ships.

-- ---------------------------------------------------------------------------
-- PostgreSQL-only table schemas
-- ---------------------------------------------------------------------------
-- `public` is the shared layer visible to Spark/Flink through table_name_id.
-- A non-public table exists only in table_info: it is deliberately absent from
-- table_name_id so the three-level Spark/Flink catalog never sees it. The
-- unique index makes (namespace, schema, name) the PostgreSQL name identity.
alter table table_info
    add column if not exists pg_schema text not null default 'public';

-- Path-only Spark tables may omit table_name; uniqueness applies to named
-- tables, while unnamed rows keep the pre-schema behavior.
create unique index if not exists table_info_schema_name_index
    on table_info (table_namespace, pg_schema, table_name)
    where table_name <> '';

-- ---------------------------------------------------------------------------
-- Index control plane
-- ---------------------------------------------------------------------------
-- The index data (segments/splits) lives in object storage; these tables
-- track the current commit per shard (scoped by the index kind), the files it
-- references, and the leases held by readers while they load.
create table if not exists index_shard
(
    shard_id     bigserial primary key,
    kind         text not null,
    index_prefix text not null,
    unique (kind, index_prefix)
);

create table if not exists index_commit
(
    commit_id     bigserial primary key,
    shard_id      bigint      not null references index_shard (shard_id) on delete cascade,
    generation    bigint      not null,
    version       bigint      not null,
    header        bytea       not null,
    segments      jsonb       not null default '[]'::jsonb,
    created_at    timestamptz not null default now(),
    superseded_at timestamptz,
    unique (shard_id, generation, version)
);

create index if not exists index_commit_shard_key_index
    on index_commit (shard_id, generation desc, version desc);

create table if not exists index_lease
(
    lease_id    uuid primary key,
    shard_id    bigint      not null references index_shard (shard_id) on delete cascade,
    generation  bigint      not null,
    version     bigint      not null,
    owner       text        not null,
    acquired_at timestamptz not null default now(),
    expires_at  timestamptz not null
);

create index if not exists index_lease_expiry_index
    on index_lease (shard_id, expires_at);

-- Branch index-maintenance schema: incremental mutation heads, long-running
-- reader leases that survive shard deletion, and drop tombstones.  These are
-- additive and idempotent so a fresh `meta_init.sql` deployment and a migrated
-- 4.0 database converge on the same schema.

alter table index_commit add column if not exists mutation_head text;
alter table index_commit add column if not exists mutation_records integer not null default 0;

-- Long-running request read leases survive logical shard/commit deletion.
-- No FK/cascade: drop and physical GC must wait for these leases explicitly.
create table if not exists index_read_lease
(
    lease_id     uuid        not null,
    kind         text        not null,
    index_prefix text        not null,
    shard_id     bigint      not null,
    commit_id    bigint      not null,
    generation   bigint      not null,
    version      bigint      not null,
    owner        text        not null,
    data_files   text[]      not null default '{}',
    acquired_at  timestamptz not null default clock_timestamp(),
    expires_at   timestamptz not null,
    primary key (lease_id, kind, index_prefix)
);
alter table index_read_lease add column if not exists data_files text[] not null default '{}';
create index if not exists index_read_lease_expiry_index
    on index_read_lease (kind, index_prefix, expires_at);

-- Tombstones for drop-index: block a stale writer from recreating a shard
-- while the drop's physical cleanup is in progress.
create table if not exists index_drop
(
    kind         text        not null,
    index_prefix text        not null,
    dropped_at   timestamptz not null default now(),
    reason       text,
    primary key (kind, index_prefix)
);
alter table index_drop add column if not exists drop_id uuid;
alter table index_drop add column if not exists state text not null default 'tombstoned';
alter table index_drop add column if not exists updated_at timestamptz not null default now();

-- ---------------------------------------------------------------------------
-- Deferred secondary-index maintenance
-- ---------------------------------------------------------------------------
-- A single row serializes the background builder across coordinators and an
-- external Kubernetes runner. The lease expires, so a crashed runner cannot
-- block maintenance forever.
create schema if not exists maintenance;

create table if not exists maintenance.lease
(
    name             text primary key,
    owner            text,
    lease_expires_at bigint,
    updated_at       bigint not null
);

-- ---------------------------------------------------------------------------
-- Table snapshots and tags
-- ---------------------------------------------------------------------------
-- A snapshot freezes the version and commit ids of every partition; a tag
-- keeps a snapshot alive so the Flink clean job must not delete its files or
-- metadata. `pinned` on data_commit_info and partition_info is the
-- materialized filter the clean job reads.
create table if not exists table_snapshot
(
    table_id    text   not null,
    snapshot_id bigserial,
    created_at  bigint not null,
    description text,
    primary key (table_id, snapshot_id)
);

create table if not exists snapshot_commit
(
    table_id       text   not null,
    snapshot_id    bigint not null,
    partition_desc text   not null,
    version        int    not null,
    commit_id      uuid   not null,
    primary key (table_id, snapshot_id, partition_desc, commit_id)
);

create index if not exists snapshot_commit_commit_id_index
    on snapshot_commit (table_id, commit_id);

create index if not exists snapshot_commit_version_index
    on snapshot_commit (table_id, partition_desc, version);

create table if not exists table_snapshot_tag
(
    table_id    text   not null,
    tag         text   not null,
    snapshot_id bigint not null,
    created_at  bigint not null,
    expire_at   bigint,
    primary key (table_id, tag)
);

alter table data_commit_info
    add column if not exists pinned boolean not null default false;
alter table partition_info
    add column if not exists pinned boolean not null default false;

create index if not exists data_commit_info_pinned_index
    on data_commit_info (table_id, pinned);
create index if not exists partition_info_pinned_index
    on partition_info (table_id, pinned);

-- Serialize commit staging with DROP through the foreign key check, which
-- does not require the writer to pass the parent row's RLS UPDATE policy.
-- The Rust cascade DROP deletes commit rows before the table row, while the
-- Spark and Flink DROP paths delete table_info first, so the key cascades.
-- Install the constraint before removing orphans left by earlier versions.
do $$
begin
    if not exists (
        select 1 from pg_constraint
        where conrelid = 'data_commit_info'::regclass
          and conname = 'data_commit_info_table_id_fkey'
    ) then
        alter table data_commit_info
            add constraint data_commit_info_table_id_fkey
            foreign key (table_id) references table_info (table_id)
            on delete cascade not valid;
    end if;
end
$$;

delete from data_commit_info d
where not exists (select 1 from table_info t where t.table_id = d.table_id);

alter table data_commit_info validate constraint data_commit_info_table_id_fkey;

-- ---------------------------------------------------------------------------
-- PostgreSQL and MySQL logical-replication subscriptions
-- ---------------------------------------------------------------------------
-- The subscriber writes its definition and progress here instead of a local
-- state file, so a restart on another node can resume from the metadata PG.
-- Data progress remains authoritative in the target table's commit ids; these
-- rows add identity checks and record transactions that touched no mapped
-- table. The source connection string contains credentials: protect access to
-- this metadata database.
create schema if not exists subscription;

create table if not exists subscription.subscriptions
(
    subscription_id       text primary key,
    slot_name             text not null unique,
    publication           text not null,
    source_url            text not null,
    source_kind           text not null default 'postgres',
    state                 text not null default 'init',
    enabled               boolean not null default true,
    -- Only SQL-created subscriptions are restarted by the server supervisor;
    -- a manually started CLI subscriber must not be duplicated.
    supervised            boolean not null default false,
    commit_rows           bigint not null default 50000,
    commit_interval_ms    bigint not null default 1000,
    snapshot_batch_rows   bigint not null default 50000,
    snapshot_batch_bytes  bigint not null default 67108864,
    snapshot_parallelism  bigint not null default 4,
    snapshot_memory_bytes bigint not null default 1073741824,
    -- Target DDL options. auto_create creates a missing target from the
    -- source schema; schema_evolution=auto adds nullable columns, widens safe
    -- types and relaxes NOT NULL. warehouse_prefix is used only for creation.
    auto_create           boolean not null default false,
    schema_evolution      text not null default 'auto',
    warehouse_prefix      text,
    cdc_column            text not null default 'rowKinds',
    supervisor_pid        integer,
    log_path              text,
    last_error            text,
    created_at            bigint not null,
    updated_at            bigint not null
);

-- Pre-release development databases created before these options existed.
alter table if exists subscription.subscriptions
    add column if not exists source_kind text not null default 'postgres';
alter table if exists subscription.subscriptions
    add column if not exists auto_create boolean not null default false;
alter table if exists subscription.subscriptions
    add column if not exists schema_evolution text not null default 'auto';
alter table if exists subscription.subscriptions
    add column if not exists warehouse_prefix text;
alter table if exists subscription.subscriptions
    add column if not exists cdc_column text not null default 'rowKinds';

create table if not exists subscription.tables
(
    subscription_id     text   not null references subscription.subscriptions (subscription_id) on delete cascade,
    source_schema       text   not null,
    source_table        text   not null,
    source_relation_oid bigint not null,
    target_namespace    text   not null,
    target_table        text   not null,
    target_table_id     text   not null,
    primary_key         text   not null,
    data_lsn            numeric(20, 0) not null default 0,
    state               text   not null default 'init',
    snapshot_state      text   not null default 'pending',
    snapshot_mode       text   not null default 'managed',
    snapshot_lsn        numeric(20, 0),
    snapshot_started_at bigint,
    snapshot_completed_at bigint,
    snapshot_dump_path  text,
    last_error          text,
    created_at          bigint not null,
    updated_at          bigint not null,
    primary key (subscription_id, source_schema, source_table),
    unique (subscription_id, target_namespace, target_table),
    -- Two subscriber processes must not write the same target table.
    unique (target_namespace, target_table)
);

create table if not exists subscription.progress
(
    subscription_id  text primary key references subscription.subscriptions (subscription_id) on delete cascade,
    processed_lsn    numeric(20, 0) not null default 0,
    updated_at       bigint not null,
    owner            text,
    lease_expires_at bigint
);

-- A MySQL position is a GTID set plus a binlog file/offset, so it lives in
-- its own row. Target commit ids still carry a local sequence for ordering;
-- stream_offset is authoritative for resuming the binlog.
create table if not exists subscription.mysql_state
(
    subscription_id   text primary key references subscription.subscriptions (subscription_id) on delete cascade,
    server_id         integer not null,
    gtid_mode         text not null default 'auto',
    snapshot_locking  text not null default 'none',
    source_database   text not null,
    stream_offset     jsonb,
    stream_sequence   bigint not null default 0,
    snapshot_boundary jsonb,
    snapshot_rows     bigint not null default 0,
    snapshot_state    text not null default 'pending',
    updated_at        bigint not null
);

alter table if exists subscription.mysql_state
    add column if not exists snapshot_rows bigint not null default 0;

-- ---------------------------------------------------------------------------
-- Federation: foreign servers, user mappings and foreign tables
-- ---------------------------------------------------------------------------
-- The PostgreSQL front end has no PostgreSQL system catalogs, so it keeps the
-- FDW objects here. Credentials are intentionally stored in this metadata
-- database; restrict access to it. Plan payloads carry only the server name.
create schema if not exists federation;

create table if not exists federation.servers
(
    server_name text primary key,
    backend     text not null default 'adbc',
    driver      text not null default 'postgresql',
    dialect     text not null default 'postgres',
    options     text not null default '{}',
    created_at  bigint not null,
    updated_at  bigint not null
);

alter table if exists federation.servers
    add column if not exists backend text not null default 'adbc';
alter table if exists federation.servers
    add column if not exists dialect text not null default 'postgres';
alter table if exists federation.servers
    add column if not exists domain text not null default 'public';
alter table if exists federation.servers
    add column if not exists creator text not null default current_user;

-- Backfill rows created before the dialect column existed. The old code
-- always generated PostgreSQL SQL, so anything else was unusable anyway.
update federation.servers
set dialect = case driver
    when 'postgres' then 'postgres'
    when 'postgresql' then 'postgres'
    when 'mysql' then 'mysql'
    when 'sqlite' then 'sqlite'
    when 'duckdb' then 'duckdb'
    when 'bigquery' then 'bigquery'
    when 'snowflake' then 'snowflake'
    when 'trino' then 'generic'
    else dialect
end
where dialect = 'postgres';

create table if not exists federation.user_mappings
(
    server_name text not null references federation.servers (server_name) on delete cascade,
    pg_user     text not null,
    options     text not null default '{}',
    updated_at  bigint not null,
    primary key (server_name, pg_user)
);

create table if not exists federation.foreign_tables
(
    database      text not null,
    local_schema  text not null,
    local_name    text not null,
    server_name   text not null references federation.servers (server_name) on delete cascade,
    remote_schema text not null,
    remote_table  text not null,
    schema_json   text not null,
    options       text not null default '{}',
    domain        text not null default 'public',
    creator       text not null default current_user,
    created_at    bigint not null,
    updated_at    bigint not null,
    primary key (database, local_schema, local_name)
);

alter table if exists federation.foreign_tables
    add column if not exists domain text not null default 'public';
alter table if exists federation.foreign_tables
    add column if not exists creator text not null default current_user;

-- ---------------------------------------------------------------------------
-- Detached query jobs
-- ---------------------------------------------------------------------------
-- The durable definition, progress and result metadata behind
-- `lakesoul_submit` and the `lakesoul_query_*` table functions.
create schema if not exists job;

create table if not exists job.queries
(
    query_id           uuid primary key,
    job_key            text,
    user_name          text   not null,
    database_name      text   not null,
    -- The submitter's domain under `--rbac`, empty without one. It is part of
    -- the job's owner, so a job_key never dedupes onto another domain's job.
    domain             text   not null default '',
    sql_text           text   not null,
    settings           jsonb  not null,
    state              text   not null default 'queued',
    attempt            integer not null default 0,
    max_attempts       integer not null default 3,
    retry_on_restart   boolean not null default true,
    timeout_ms         bigint,
    created_at         bigint not null,
    started_at         bigint,
    finished_at        bigint,
    lease_expires_at   bigint,
    owner              text,
    cancel_requested   boolean not null default false,
    command_tag        text,
    rows_produced      bigint not null default 0,
    bytes_produced     bigint not null default 0,
    error_sqlstate     text,
    error_message      text,
    result_kind        text   not null default 'none',
    result_rows        bigint,
    result_bytes       bigint,
    result_location    text,
    result_schema      jsonb,
    result_sets        jsonb,
    result_expires_at  bigint
);

alter table if exists job.queries
    add column if not exists result_schema jsonb;
alter table if exists job.queries
    add column if not exists result_sets jsonb;
alter table if exists job.queries
    add column if not exists attempt integer not null default 0;
alter table if exists job.queries
    add column if not exists max_attempts integer not null default 3;
alter table if exists job.queries
    add column if not exists retry_on_restart boolean not null default true;
alter table if exists job.queries
    add column if not exists timeout_ms bigint;
alter table if exists job.queries
    add column if not exists domain text not null default '';

create index if not exists job_queries_state_idx
    on job.queries (state, created_at);

create index if not exists job_queries_user_idx
    on job.queries (user_name, created_at desc);

drop index if exists job.job_queries_user_key_idx;
drop index if exists job.job_queries_scope_key_idx;

create unique index if not exists job_queries_domain_key_idx
    on job.queries (database_name, user_name, domain, job_key);

-- ---------------------------------------------------------------------------
-- Incremental view maintenance (IVM)
-- ---------------------------------------------------------------------------
-- The engine keeps view definitions, source cursors, refresh epochs and the
-- registration of internal state tables here.
create schema if not exists ivm;

create table if not exists ivm.views
(
    view_id              text primary key,
    spec                 jsonb not null,
    status               text not null default 'active',
    last_epoch           bigint not null default 0,
    generation           bigint not null default 0,
    definition_hash      text,
    source_sql           text,
    last_error           text,
    last_refresh_at      bigint,
    last_check_at        bigint,
    last_action          text,
    last_duration_ms     bigint not null default 0,
    last_source_lag_ms   bigint,
    last_rows_read       bigint not null default 0,
    last_rows_written    bigint not null default 0,
    last_error_at        bigint,
    consecutive_failures bigint not null default 0,
    created_at           bigint not null
);

-- Pre-release development databases created by an older runtime DDL.
alter table if exists ivm.views
    add column if not exists last_epoch bigint not null default 0;
alter table if exists ivm.views
    add column if not exists generation bigint not null default 0;
alter table if exists ivm.views
    add column if not exists definition_hash text;
alter table if exists ivm.views
    add column if not exists source_sql text;
alter table if exists ivm.views
    add column if not exists last_error text;
alter table if exists ivm.views
    add column if not exists last_refresh_at bigint;
alter table if exists ivm.views
    add column if not exists last_check_at bigint;
alter table if exists ivm.views
    add column if not exists last_action text;
alter table if exists ivm.views
    add column if not exists last_duration_ms bigint not null default 0;
alter table if exists ivm.views
    add column if not exists last_source_lag_ms bigint;
alter table if exists ivm.views
    add column if not exists last_rows_read bigint not null default 0;
alter table if exists ivm.views
    add column if not exists last_rows_written bigint not null default 0;
alter table if exists ivm.views
    add column if not exists last_error_at bigint;
alter table if exists ivm.views
    add column if not exists consecutive_failures bigint not null default 0;

-- IVM does not schedule refreshes; drop the pre-release hint from databases
-- that were initialized before the field was removed.
alter table if exists ivm.views
    drop column if exists refresh_interval_ms;

create table if not exists ivm.cursors
(
    view_id         text not null,
    source_table_id text not null,
    partition_desc  text not null,
    last_version    bigint not null,
    last_timestamp  bigint not null,
    primary key (view_id, source_table_id, partition_desc)
);

create table if not exists ivm.epochs
(
    view_id               text   not null,
    generation            bigint not null,
    epoch                 bigint not null,
    window_key            text   not null,
    status                text   not null,
    to_versions           jsonb  not null,
    mv_versions_before    jsonb  not null default '[]'::jsonb,
    state_versions_before jsonb  not null default '[]'::jsonb,
    mv_versions           jsonb  not null default '[]'::jsonb,
    state_versions        jsonb  not null default '[]'::jsonb,
    commit_ids            jsonb  not null default '[]'::jsonb,
    commit_plan           jsonb  not null default '{}'::jsonb,
    created_at            bigint not null,
    committed_at          bigint,
    primary key (view_id, generation, epoch)
);

alter table if exists ivm.epochs
    add column if not exists commit_ids jsonb not null default '[]'::jsonb;
alter table if exists ivm.epochs
    add column if not exists state_versions_before jsonb not null default '[]'::jsonb;
alter table if exists ivm.epochs
    add column if not exists state_versions jsonb not null default '[]'::jsonb;
alter table if exists ivm.epochs
    add column if not exists commit_plan jsonb not null default '{}'::jsonb;

create unique index if not exists ivm_epochs_window_key
    on ivm.epochs (view_id, generation, window_key);

create index if not exists ivm_epochs_status
    on ivm.epochs (status);

create table if not exists ivm.states
(
    view_id    text   not null,
    role       text   not null,
    table_id   text   not null,
    table_name text   not null,
    namespace  text   not null default 'default',
    table_path text   not null,
    created_at bigint not null,
    primary key (view_id, role)
);

create table if not exists ivm.consumers
(
    view_id     text   not null,
    consumer_id text   not null,
    last_epoch  bigint not null,
    updated_at  bigint not null,
    primary key (view_id, consumer_id)
);

create table if not exists ivm.view_commits
(
    view_id        text   not null,
    commit_id      text   not null,
    partition_desc text   not null,
    created_at     bigint not null,
    primary key (view_id, commit_id)
);

create table if not exists ivm.view_locks
(
    view_id    text   not null primary key,
    owner      text   not null,
    expires_at bigint not null
);

create table if not exists ivm.view_partitions
(
    view_id        text   not null,
    partition_desc text   not null,
    updated_at     bigint not null,
    primary key (view_id, partition_desc)
);

-- The cleanup service reads the minimum cursor of every view that consumes a
-- source partition. The source side of this lookup is not covered by the
-- primary key (view_id first), so index it explicitly.
create index if not exists ivm_cursors_source_partition_version
    on ivm.cursors (source_table_id, partition_desc, last_version);

-- Source consumption status: for every source partition with at least one
-- consumer, the slowest cursor (the retention watermark), the newest source
-- version, and the resulting lag.  This is observability only; the Flink clean
-- job enforces retention from ivm.cursors directly.
create or replace view ivm.source_streams as
select
    c.source_table_id,
    c.partition_desc,
    min(c.last_version) as min_cursor_version,
    max(c.last_version) as max_cursor_version,
    min(c.last_timestamp) as min_cursor_timestamp,
    max(c.last_timestamp) as max_cursor_timestamp,
    count(*) as consumer_views,
    array_agg(c.view_id order by c.view_id) as view_ids,
    p.version as latest_version,
    p.timestamp as latest_timestamp,
    greatest(p.timestamp - min(c.last_timestamp), 0) as lag_ms
from ivm.cursors c
join lateral (
    select version, timestamp
    from partition_info
    where table_id = c.source_table_id
      and partition_desc = c.partition_desc
    order by version desc
    limit 1
) p on true
group by c.source_table_id, c.partition_desc, p.version, p.timestamp;

-- Versions a pending refresh still needs for its before-image.  A pending
-- epoch may outlive the clean job's timestamp window, so cleanup must keep
-- these MV/state versions until the epoch commits, aborts or is rebuilt.
create or replace view ivm.pending_versions as
select distinct
    e.view_id,
    e.generation,
    e.epoch,
    e.view_id as table_id,
    mv.partition_desc,
    mv.version
from ivm.epochs e
cross join lateral jsonb_to_recordset(e.mv_versions_before)
    as mv(partition_desc text, version bigint)
where e.status = 'pending'
union
select distinct
    e.view_id,
    e.generation,
    e.epoch,
    state_table.table_id,
    version_value.partition_desc,
    version_value.version
from ivm.epochs e
cross join lateral jsonb_array_elements(e.state_versions_before) as state(value)
cross join lateral (
    select (state.value->>'table_id')::text as table_id,
           jsonb_array_elements(state.value->'versions') as version_value
) state_table
cross join lateral (
    select (state_table.version_value->>'partition_desc')::text as partition_desc,
           (state_table.version_value->>'version')::bigint as version
) version_value
where e.status = 'pending';

-- ---------------------------------------------------------------------------
-- Table/namespace ACL
-- ---------------------------------------------------------------------------
-- `creator` is the logical owner. When the column is new, existing rows are
-- assigned to the domain admin; when it already exists (an older RBAC install
-- added it), values are left untouched. The one-off data migration that grants
-- existing tables domain rw lives in script/migrate_acl.sql.
do
$$
    begin
        if not exists (
            select 1 from information_schema.columns
            where table_schema = 'public'
              and table_name = 'table_info'
              and column_name = 'creator'
        ) then
            alter table table_info add column creator text;
            update table_info set creator = domain || '_admins';
            alter table table_info alter column creator set default current_user;
        end if;
        if not exists (
            select 1 from information_schema.columns
            where table_schema = 'public'
              and table_name = 'namespace'
              and column_name = 'creator'
        ) then
            alter table namespace add column creator text;
            update namespace set creator = domain || '_admins';
            alter table namespace alter column creator set default current_user;
        end if;
    end
$$;

create table if not exists table_acl
(
    table_id       text not null references table_info (table_id) on delete cascade,
    grantee_domain text not null,
    grantee_kind   text not null,
    grantee        text not null,
    privilege      text not null,
    select_grant_option boolean not null default false,
    write_grant_option  boolean not null default false,
    granted_by     text not null,
    updated_at     timestamptz not null default now(),
    primary key (table_id, grantee_domain, grantee_kind, grantee),
    constraint table_acl_privilege_check check (privilege in ('ro', 'rw', 'none')),
    constraint table_acl_grantee_kind_check check (grantee_kind in ('user', 'group', 'domain'))
);

alter table table_acl
    add column if not exists select_grant_option boolean not null default false;
alter table table_acl
    add column if not exists write_grant_option boolean not null default false;

create index if not exists table_acl_grantee_index
    on table_acl (grantee_domain, grantee_kind, grantee, privilege, table_id);

create table if not exists namespace_acl
(
    namespace      text not null references namespace (namespace) on delete cascade,
    grantee_domain text not null,
    grantee_kind   text not null,
    grantee        text not null,
    privilege      text not null,
    granted_by     text not null,
    updated_at     timestamptz not null default now(),
    primary key (namespace, grantee_domain, grantee_kind, grantee),
    constraint namespace_acl_privilege_check check (privilege in ('ro', 'rw', 'none')),
    constraint namespace_acl_grantee_kind_check check (grantee_kind in ('user', 'group', 'domain'))
);

create index if not exists namespace_acl_grantee_index
    on namespace_acl (grantee_domain, grantee_kind, grantee, privilege, namespace);

create table if not exists domain_admin
(
    domain    text not null,
    user_name text not null,
    primary key (domain, user_name)
);

create index if not exists domain_admin_user_index
    on domain_admin (user_name, domain);

-- Row-level security (RLS) metadata. A table without a row here has RLS
-- disabled, which keeps every pre-RLS table readable and writable as before.
create table if not exists table_rls
(
    table_id   text primary key references table_info (table_id) on delete cascade,
    enabled    boolean not null default false,
    forced     boolean not null default false,
    updated_by text not null,
    updated_at timestamptz not null default now()
);

create table if not exists row_policy
(
    table_id    text not null references table_info (table_id) on delete cascade,
    policy_name text not null,
    permissive  boolean not null default true,
    command     text not null default 'all',
    roles       text[] not null default '{}',
    using_expr  text,
    check_expr  text,
    created_by  text not null,
    updated_at  timestamptz not null default now(),
    primary key (table_id, policy_name),
    constraint row_policy_command_check
        check (command in ('all', 'select', 'insert', 'update', 'delete')),
    constraint row_policy_using_check
        check (command <> 'insert' or using_expr is null),
    constraint row_policy_check_check
        check (command not in ('select', 'delete') or check_expr is null)
);

create index if not exists row_policy_table_index on row_policy (table_id);

create table if not exists table_column_acl
(
    table_id       text not null references table_info (table_id) on delete cascade,
    grantee_domain text not null,
    grantee_kind   text not null,
    grantee        text not null,
    column_name    text not null,
    privilege      text not null,
    grant_option   boolean not null default false,
    granted_by     text not null,
    updated_at     timestamptz not null default now(),
    primary key (table_id, grantee_domain, grantee_kind, grantee,
                 column_name, privilege),
    constraint table_column_acl_grantee_kind_check
        check (grantee_kind in ('user', 'group', 'domain')),
    constraint table_column_acl_privilege_check
        check (privilege in ('select', 'insert', 'update'))
);

alter table table_column_acl
    add column if not exists grant_option boolean not null default false;
alter table table_column_acl
    drop constraint if exists table_column_acl_grantee_kind_check;
alter table table_column_acl
    add constraint table_column_acl_grantee_kind_check
        check (grantee_kind in ('user', 'group', 'domain'));

create index if not exists table_column_acl_grantee_index
    on table_column_acl (grantee_domain, grantee_kind, grantee, table_id);

create index if not exists table_column_acl_table_index
    on table_column_acl (table_id);

-- Domain registry and the pg-wire user directory. Domains are created by
-- script/meta_rbac_add_domain.sql; existing deployments backfill users with
-- script/migrate_users.sql.
create table if not exists domain
(
    domain      text primary key,
    creator     text not null,
    created_at  timestamptz not null default now(),
    properties  json not null default '{}'::json
);

create table if not exists lakesoul_user
(
    user_name         text primary key,
    created_by_domain text not null,
    created_at        timestamptz not null default now()
);

create table if not exists domain_user
(
    domain       text not null references domain (domain) on delete cascade,
    user_name    text not null references lakesoul_user (user_name) on delete cascade,
    created_by   text not null,
    created_at   timestamptz not null default now(),
    disabled     boolean not null default false,
    bypass_rls   boolean not null default false,
    bypass_rls_by text,
    bypass_rls_at timestamptz,
    primary key (domain, user_name)
);

alter table domain_user
    add column if not exists bypass_rls boolean not null default false;
alter table domain_user
    add column if not exists bypass_rls_by text;
alter table domain_user
    add column if not exists bypass_rls_at timestamptz;

create index if not exists domain_user_user_index
    on domain_user (user_name, domain);

-- The domain is the tenant boundary and cannot be changed on an existing
-- namespace or table, even by the space administrator.
CREATE OR REPLACE FUNCTION lakesoul_prevent_domain_change()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.domain IS DISTINCT FROM OLD.domain THEN
        RAISE EXCEPTION 'domain cannot be changed'
            USING ERRCODE = '42501';
    END IF;
    RETURN NEW;
END
$$;

DROP TRIGGER IF EXISTS namespace_domain_immutable ON namespace;
CREATE TRIGGER namespace_domain_immutable
    BEFORE UPDATE OF domain ON namespace
    FOR EACH ROW EXECUTE FUNCTION lakesoul_prevent_domain_change();

DROP TRIGGER IF EXISTS table_info_domain_immutable ON table_info;
CREATE TRIGGER table_info_domain_immutable
    BEFORE UPDATE OF domain ON table_info
    FOR EACH ROW EXECUTE FUNCTION lakesoul_prevent_domain_change();

-- ---------------------------------------------------------------------------
-- PostgreSQL front-end views
-- ---------------------------------------------------------------------------
-- Views are metadata-only objects: the definition and the output schema are
-- stored here and resolved by the PostgreSQL wire endpoint. They are not
-- LakeSoul tables, so Spark/Flink do not list them as empty tables.
create schema if not exists pg;

create table if not exists pg.views
(
    view_id                           text primary key,
    view_namespace                    text not null references namespace (namespace) on delete cascade,
    view_schema                       text not null default 'public',
    view_name                         text not null,
    definition                        text not null,
    table_schema                      text not null,
    table_schema_arrow_ipc            bytea,
    table_schema_arrow_ipc_json_hash  text,
    domain                            text not null default 'public',
    creator                           text not null,
    created_at                        timestamptz not null default now(),
    updated_at                        timestamptz not null default now(),
    constraint pg_views_relation_key unique (view_namespace, view_schema, view_name)
);

-- Registry of PostgreSQL-only schemas.
--
-- A schema normally exists because it contains a table or view, but dbt and
-- dlt create an empty schema first and may then use another connection. Store
-- the name so every new connection sees the empty schema before its first
-- object exists and so DROP SCHEMA can remove an empty schema.
create table if not exists pg.schemas
(
    schema_namespace text not null references namespace (namespace) on delete cascade,
    schema_name      text not null,
    creator          text not null default '',
    domain           text not null default 'public',
    comment          text,
    created_at       timestamptz not null default now(),
    primary key (schema_namespace, schema_name)
);

-- Existing deployments predate schema ownership. Keep the default for
-- `public`-domain namespaces and adopt the namespace creator/domain for the
-- others, so an old schema is owned by the namespace owner rather than by
-- every writer.
alter table pg.schemas
    add column if not exists creator text not null default '',
    add column if not exists domain text not null default 'public',
    add column if not exists comment text;

update pg.schemas s
set creator = coalesce(nullif(s.creator, ''), n.creator, ''),
    domain = case
                 when s.domain = '' or s.domain = 'public' then n.domain
                 else s.domain
             end
from namespace n
where n.namespace = s.schema_namespace
  and (s.creator = '' or s.domain = '' or s.domain = 'public');

-- Backfill schemas that already own a table or view. `public` is implicit and
-- stays out of the registry. New rows adopt the namespace owner/domain.
insert into pg.schemas (schema_namespace, schema_name, creator, domain)
select distinct ti.table_namespace, ti.pg_schema, coalesce(n.creator, ''), n.domain
from table_info ti
join namespace n on n.namespace = ti.table_namespace
where ti.pg_schema <> 'public'
union
select distinct v.view_namespace, v.view_schema, coalesce(n.creator, ''), n.domain
from pg.views v
join namespace n on n.namespace = v.view_namespace
where v.view_schema <> 'public'
on conflict do nothing;

-- Explicit schema ACL (`GRANT ... ON SCHEMA`). A schema with no row here uses
-- the legacy implicit rules; the first explicit grant materializes a
-- domain-wide USAGE row preserving that default. See meta_init.sql.
create table if not exists pg.schema_acl
(
    schema_namespace      text not null,
    schema_name           text not null,
    grantee_domain        text not null,
    grantee_kind          text not null,
    grantee               text not null,
    usage                 boolean not null default false,
    create_priv           boolean not null default false,
    usage_grant_option    boolean not null default false,
    create_grant_option   boolean not null default false,
    granted_by            text not null,
    updated_at            timestamptz not null default now(),
    primary key (schema_namespace, schema_name, grantee_domain, grantee_kind, grantee),
    foreign key (schema_namespace, schema_name)
        references pg.schemas (schema_namespace, schema_name)
        on delete cascade on update cascade,
    constraint pg_schema_acl_grantee_kind_check
        check (grantee_kind in ('user', 'group', 'domain'))
);
create index if not exists pg_schema_acl_grantee_index
    on pg.schema_acl (grantee_domain, grantee_kind, grantee, schema_namespace, schema_name);
