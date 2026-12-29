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
    updated_at            bigint not null,
    streaming_started_at  bigint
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
alter table if exists subscription.subscriptions
    add column if not exists streaming_started_at bigint;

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
    snapshot_rows_done      bigint not null default 0,
    snapshot_rows_estimated bigint,
    snapshot_bytes_done     bigint not null default 0,
    snapshot_bytes_estimated bigint,
    primary key (subscription_id, source_schema, source_table),
    unique (subscription_id, target_namespace, target_table),
    -- Two subscriber processes must not write the same target table.
    unique (target_namespace, target_table)
);

alter table if exists subscription.tables
    add column if not exists snapshot_rows_done bigint not null default 0;
alter table if exists subscription.tables
    add column if not exists snapshot_rows_estimated bigint;
alter table if exists subscription.tables
    add column if not exists snapshot_bytes_done bigint not null default 0;
alter table if exists subscription.tables
    add column if not exists snapshot_bytes_estimated bigint;

create table if not exists subscription.progress
(
    subscription_id  text primary key references subscription.subscriptions (subscription_id) on delete cascade,
    processed_lsn    numeric(20, 0) not null default 0,
    updated_at       bigint not null,
    owner            text,
    lease_expires_at bigint,
    source_position          text,
    source_position_sampled_at bigint,
    lag_bytes                bigint,
    last_commit_at           bigint,
    last_applied_at          bigint
);

alter table if exists subscription.progress
    add column if not exists source_position text;
alter table if exists subscription.progress
    add column if not exists source_position_sampled_at bigint;
alter table if exists subscription.progress
    add column if not exists lag_bytes bigint;
alter table if exists subscription.progress
    add column if not exists last_commit_at bigint;
alter table if exists subscription.progress
    add column if not exists last_applied_at bigint;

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

-- Older MySQL snapshots recorded completion only on subscription.mysql_state.
update subscription.tables t
set snapshot_state = 'done',
    snapshot_completed_at = coalesce(t.snapshot_completed_at, m.updated_at),
    last_error = null
from subscription.mysql_state m
join subscription.subscriptions s on s.subscription_id = m.subscription_id
where t.subscription_id = m.subscription_id
  and s.source_kind = 'mysql'
  and m.snapshot_state = 'done'
  and t.snapshot_state <> 'done';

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

-- ---------------------------------------------------------------------------
-- Consolidated 4.1 vector/index maintenance schema
-- ---------------------------------------------------------------------------
-- These idempotent definitions were formerly separate V4000002–V4000008
-- files. Keep them in V4000001 while 4.1 remains unreleased; the complete
-- fresh-install counterpart is in script/meta_init.sql.

-- ---------------------------------------------------------------------------
-- Consolidated V4000002__text_maintenance_queue.sql
-- ---------------------------------------------------------------------------
-- Per-column text maintenance queue.
--
-- public.maintenance_queue keeps its original (table_id, partition_desc) schema
-- for rolling compatibility: existing vector workers insert, claim and coalesce
-- rows with that key. Per-column text maintenance work lives in a separate
-- internal queue keyed by (table_id, partition_desc, target), where target is
-- `text:<column>`. Text queue claims reuse the existing
-- maintenance_queue_lease_token_seq fence; no new sequence is created.
--
-- Every statement is idempotent so the migration also runs after meta_init.sql
-- on a fresh database.
create table if not exists text_maintenance_queue
(
    table_id                 text        not null references table_info (table_id) on delete cascade,
    partition_desc           text        not null,
    target                   text        not null,
    desired_source_version   integer     not null default -1,
    completed_source_version integer     not null default -1,
    desired_index_epoch      bigint      not null default -1,
    completed_index_epoch    bigint      not null default -1,
    requested_actions        integer     not null default 0,
    state                    text        not null default 'idle',
    priority                 integer     not null default 0,
    lease_owner              text,
    lease_token              bigint      not null default 0,
    lease_until              timestamptz,
    attempts                 integer     not null default 0,
    next_run_at              timestamptz not null default clock_timestamp(),
    last_error               text,
    progress                 jsonb       not null default '{"targets": {}}'::jsonb,
    created_at               timestamptz not null default clock_timestamp(),
    updated_at               timestamptz not null default clock_timestamp(),
    primary key (table_id, partition_desc, target),
    constraint text_maintenance_queue_target_check
        check (target like 'text:%' and length(target) > 5),
    constraint text_maintenance_queue_state_check
        check (state in ('idle', 'pending', 'running', 'backoff')),
    constraint text_maintenance_queue_action_mask_check
        check (requested_actions between 0 and 31),
    constraint text_maintenance_queue_version_order_check
        check (
            desired_source_version >= -1
            and completed_source_version >= -1
            and desired_source_version >= completed_source_version
        ),
    constraint text_maintenance_queue_epoch_order_check
        check (
            desired_index_epoch >= -1
            and completed_index_epoch >= -1
            and desired_index_epoch >= completed_index_epoch
        ),
    constraint text_maintenance_queue_attempts_check
        check (attempts >= 0),
    constraint text_maintenance_queue_lease_token_check
        check (lease_token >= 0),
    constraint text_maintenance_queue_progress_object_check
        check (
            jsonb_typeof(progress) = 'object'
            and coalesce(jsonb_typeof(progress -> 'targets') = 'object', false)
        ),
    constraint text_maintenance_queue_lease_state_check
        check (
            (state = 'running' and lease_owner is not null and lease_until is not null)
            or
            (state <> 'running' and lease_owner is null and lease_until is null)
        ),
    constraint text_maintenance_queue_idle_fulfilled_check
        check (
            state <> 'idle'
            or (
                requested_actions = 0
                and desired_source_version <= completed_source_version
                and desired_index_epoch <= completed_index_epoch
            )
        )
);

create index if not exists text_maintenance_queue_ready_index
    on text_maintenance_queue (priority desc, next_run_at, table_id, partition_desc, target)
    where state in ('pending', 'backoff');

create index if not exists text_maintenance_queue_expired_lease_index
    on text_maintenance_queue (lease_until, priority desc, table_id, partition_desc, target)
    where state = 'running';

comment on table text_maintenance_queue is
    'Durable per-column text maintenance work, isolated from the vector maintenance_queue for rolling compatibility';
comment on column text_maintenance_queue.target is
    'Internal text queue isolation key: ''text:<column>''; one row per table partition and text column, isolated from the vector maintenance_queue for rolling compatibility';
comment on column text_maintenance_queue.progress is
    'Opaque per-target JSON receipts; action semantics belong to the executor';
comment on column text_maintenance_queue.requested_actions is
    'Action bitmask: 0b00001 DATA_COMPACT, 0b00010 INDEX_CATCHUP, 0b00100 CONSOLIDATE, 0b01000 RETRAIN, 0b10000 TEXT_CATCHUP';
comment on column text_maintenance_queue.desired_source_version is
    'Monotonic within one partition lifetime; fenced drop/restore resets the queue row';
comment on column text_maintenance_queue.lease_token is
    'Fence allocated from the shared maintenance_queue_lease_token_seq; never reset with queue rows';

-- ---------------------------------------------------------------------------
-- Consolidated V4000003__vector_maintenance.sql
-- ---------------------------------------------------------------------------
-- Immutable source evidence for one vector index commit. Existing commits are
-- intentionally not backfilled: absent evidence is unknown, never fast-path
-- eligibility. Publish only with the derived index commit after checking the
-- existing source schema/epoch/file order. Native data publication is unchanged.
create table if not exists index_source_snapshot
(
    commit_id                bigint primary key
                             references index_commit (commit_id) on delete cascade,
    table_id                 text not null check (length(table_id) > 0),
    partition_desc           text not null,
    column_name              text not null check (length(column_name) > 0),
    bucket_id                bigint not null check (bucket_id between 0 and 4294967295),
    source_partition_version integer not null check (source_partition_version >= 0),
    index_epoch              bigint not null check (index_epoch >= 0),
    schema_identity          text not null check (length(schema_identity) > 0),
    codebook_id              text not null check (length(codebook_id) > 0),
    protocol_version         integer not null check (protocol_version = 3),
    -- No default: only a trusted row-visibility-aware publisher can assert this.
    visibility_complete      boolean not null,
    -- CDC-aware row visibility evidence; only meaningful with visibility_complete.
    cdc_visibility_complete  boolean not null default false,
    proof                    jsonb not null check (jsonb_typeof(proof) = 'object'),
    table_guard              bytea
);

-- Old proofs without a guard stay ineligible until republished and validated.
alter table index_source_snapshot add column if not exists table_guard bytea;
alter table index_source_snapshot add column if not exists cdc_visibility_complete boolean not null default false;

create index if not exists index_source_snapshot_source_index
    on index_source_snapshot (table_id, partition_desc, source_partition_version, index_epoch);

-- ---------------------------------------------------------------------------
-- Consolidated V4000004__maintenance_queue.sql
-- ---------------------------------------------------------------------------
-- Durable coalesced maintenance work per table partition. The executor owns
-- action semantics; this table only fences claims and preserves opaque progress.
-- Keep this sequence independent of individual queue rows and never reset it:
-- deleted/recreated partitions must not reuse an earlier worker's fence token.
create sequence if not exists maintenance_queue_lease_token_seq
    as bigint start with 1 increment by 1 no cycle;

create table if not exists maintenance_queue
(
    table_id                 text        not null references table_info (table_id) on delete cascade,
    partition_desc           text        not null,
    desired_source_version   integer     not null default -1,
    completed_source_version integer     not null default -1,
    desired_index_epoch      bigint      not null default -1,
    completed_index_epoch    bigint      not null default -1,
    requested_actions        integer     not null default 0,
    state                    text        not null default 'idle',
    priority                 integer     not null default 0,
    lease_owner              text,
    lease_token              bigint      not null default 0,
    lease_until              timestamptz,
    attempts                 integer     not null default 0,
    next_run_at              timestamptz not null default clock_timestamp(),
    last_error               text,
    progress                 jsonb       not null default '{"targets": {}}'::jsonb,
    created_at               timestamptz not null default clock_timestamp(),
    updated_at               timestamptz not null default clock_timestamp(),
    primary key (table_id, partition_desc),
    constraint maintenance_queue_state_check
        check (state in ('idle', 'pending', 'running', 'backoff')),
    constraint maintenance_queue_action_mask_check
        check (requested_actions between 0 and 31),
    constraint maintenance_queue_version_order_check
        check (
            desired_source_version >= -1
            and completed_source_version >= -1
            and desired_source_version >= completed_source_version
        ),
    constraint maintenance_queue_epoch_order_check
        check (
            desired_index_epoch >= -1
            and completed_index_epoch >= -1
            and desired_index_epoch >= completed_index_epoch
        ),
    constraint maintenance_queue_attempts_check
        check (attempts >= 0),
    constraint maintenance_queue_lease_token_check
        check (lease_token >= 0),
    constraint maintenance_queue_progress_object_check
        check (
            jsonb_typeof(progress) = 'object'
            and coalesce(jsonb_typeof(progress -> 'targets') = 'object', false)
        ),
    constraint maintenance_queue_lease_state_check
        check (
            (state = 'running' and lease_owner is not null and lease_until is not null)
            or
            (state <> 'running' and lease_owner is null and lease_until is null)
        ),
    constraint maintenance_queue_idle_fulfilled_check
        check (
            state <> 'idle'
            or (
                requested_actions = 0
                and desired_source_version <= completed_source_version
                and desired_index_epoch <= completed_index_epoch
            )
        )
);

-- Widen the action mask for pre-release tables that only allowed bits 0..3.
alter table maintenance_queue
    drop constraint if exists maintenance_queue_action_mask_check;
alter table maintenance_queue
    add constraint maintenance_queue_action_mask_check
    check (requested_actions between 0 and 31);

create index if not exists maintenance_queue_ready_index
    on maintenance_queue (priority desc, next_run_at, table_id, partition_desc)
    where state in ('pending', 'backoff');

create index if not exists maintenance_queue_expired_lease_index
    on maintenance_queue (lease_until, priority desc, table_id, partition_desc)
    where state = 'running';

comment on table maintenance_queue is
    'Durable coalesced maintenance requests and fenced worker lease state';
comment on column maintenance_queue.progress is
    'Opaque per-target JSON receipts; action semantics belong to the executor';
comment on column maintenance_queue.requested_actions is
    'Action bitmask: 0b00001 DATA_COMPACT, 0b00010 INDEX_CATCHUP, 0b00100 CONSOLIDATE, 0b01000 RETRAIN, 0b10000 TEXT_CATCHUP';
comment on sequence maintenance_queue_lease_token_seq is
    'Global noncycling claim fence; never restart when queue rows are deleted or recreated';
comment on column maintenance_queue.desired_source_version is
    'Monotonic within one partition lifetime; fenced drop/restore resets the queue row';

-- ---------------------------------------------------------------------------
-- Consolidated V4000005__vector_source_visibility_v2.sql
-- ---------------------------------------------------------------------------
-- This upgrade changes only the optional vector source-proof table.
-- Protocol 3 carries CDC-aware visibility evidence. The vector feature is
-- unreleased, so pre-release protocol 1/2 rows are removed instead of being
-- kept for compatibility; an independent rebuild republishes current evidence.
alter table index_source_snapshot
    drop constraint if exists index_source_snapshot_protocol_version_check;
delete from index_source_snapshot where protocol_version <> 3;
alter table index_source_snapshot
    add constraint index_source_snapshot_protocol_version_check
    check (protocol_version = 3);

-- ---------------------------------------------------------------------------
-- Consolidated V4000006__vector_metadata_security.sql
-- ---------------------------------------------------------------------------
-- Bind vector metadata to the owner of table_info in the installation schema.
do $vector_metadata_security$
declare
    metadata_schema name := pg_catalog.current_schema();
    native_owner oid;
    native_owner_name name;
    installer_superuser boolean;
    object_name text;
    expected_kind pg_catalog."char";
    object_owner oid;
    object_owner_superuser boolean;
    policy_name name;
    already_secured boolean;
    has_nonvector_work boolean;
    sequence_grantee record;
begin
    select c.relowner, r.rolname into strict native_owner, native_owner_name
    from pg_catalog.pg_class c
    join pg_catalog.pg_namespace n on n.oid = c.relnamespace
    join pg_catalog.pg_roles r on r.oid = c.relowner
    where n.nspname = metadata_schema and c.relname = 'table_info'
      and c.relkind = 'r' and c.relpersistence = 'p';

    select rolsuper into strict installer_superuser
    from pg_catalog.pg_roles where rolname = current_user;
    if current_user <> native_owner_name and not installer_superuser then
        raise exception using errcode = '42501',
            message = 'vector metadata security must be installed by the table_info owner or a superuser';
    end if;

    execute pg_catalog.format(
        'lock table %I.index_source_snapshot, %I.maintenance_queue in access exclusive mode',
        metadata_schema, metadata_schema);

    foreach object_name in array array[
        'index_source_snapshot', 'maintenance_queue', 'maintenance_queue_lease_token_seq'
    ] loop
        expected_kind := case when object_name = 'maintenance_queue_lease_token_seq'
                              then 'S' else 'r' end;
        select c.relowner, r.rolsuper into object_owner, object_owner_superuser
        from pg_catalog.pg_class c
        join pg_catalog.pg_namespace n on n.oid = c.relnamespace
        join pg_catalog.pg_roles r on r.oid = c.relowner
        where n.nspname = metadata_schema and c.relname = object_name
          and c.relkind = expected_kind and c.relpersistence = 'p';
        if not found then
            raise exception 'missing or invalid vector metadata object %.%', metadata_schema, object_name;
        end if;
        if object_owner <> native_owner then
            -- Support installation by an administrator who creates the vector
            -- relations before transferring ownership to the metadata owner.
            if not (installer_superuser and object_owner_superuser) then
                raise exception using errcode = '42501',
                    message = pg_catalog.format('untrusted owner for vector metadata object %I.%I',
                                                metadata_schema, object_name);
            end if;
            if expected_kind = 'S' then
                execute pg_catalog.format('alter sequence %I.%I owner to %I',
                                          metadata_schema, object_name, native_owner_name);
            else
                execute pg_catalog.format('alter table %I.%I owner to %I',
                                          metadata_schema, object_name, native_owner_name);
            end if;
        end if;
    end loop;

    foreach object_name in array array['index_source_snapshot', 'maintenance_queue'] loop
        select c.relrowsecurity and not c.relforcerowsecurity
               and (select count(*) = 1 and coalesce(bool_and(
                       p.polname = 'vector_metadata_read' and p.polcmd = 'r'
                       and p.polroles = array[0::oid] and p.polqual is not null
                       and pg_catalog.obj_description(p.oid, 'pg_policy') = 'LakeSoul vector metadata security v1'
                   ), false) from pg_catalog.pg_policy p where p.polrelid = c.oid)
          into strict already_secured
        from pg_catalog.pg_class c
        where c.oid = pg_catalog.to_regclass(pg_catalog.format('%I.%I', metadata_schema, object_name));
        if already_secured then
            continue;
        end if;

        execute pg_catalog.format('alter table %I.%I enable row level security',
                                  metadata_schema, object_name);
        execute pg_catalog.format('alter table %I.%I no force row level security',
                                  metadata_schema, object_name);
        if object_name = 'index_source_snapshot' then
            -- Retain the proof and its commit identity. Every reader must see
            -- the proof as incomplete until a trusted build publishes a new one.
            execute pg_catalog.format(
                'update %I.index_source_snapshot
                    set visibility_complete = false,
                        cdc_visibility_complete = false,
                        proof = pg_catalog.jsonb_set(
                            pg_catalog.jsonb_set(proof, ''{visibility_complete}'', ''false''::jsonb),
                            ''{cdc_visibility_complete}'', ''false''::jsonb)
                  where visibility_complete or cdc_visibility_complete
                     or proof->''visibility_complete'' is distinct from ''false''::jsonb
                     or proof->''cdc_visibility_complete'' is distinct from ''false''::jsonb',
                metadata_schema);
        else
            -- Non-vector work bits are DATA_COMPACT (0b00001), RETRAIN
            -- (0b01000) and TEXT_CATCHUP (0b10000): mask 0b11001 = 25. Vector
            -- work is INDEX_CATCHUP (0b00010) and CONSOLIDATE (0b00100).
            execute pg_catalog.format(
                'select exists (select 1 from %I.maintenance_queue where requested_actions & 25 <> 0)',
                metadata_schema) into has_nonvector_work;
            if has_nonvector_work then
                raise exception using errcode = '55000',
                    message = 'pre-security maintenance queue contains non-vector work; the metadata owner must review and resolve those rows before migrating';
            end if;
            -- Reconciliation reconstructs vector requests from current metadata.
            execute pg_catalog.format('delete from %I.maintenance_queue where requested_actions & 25 = 0',
                                      metadata_schema);
        end if;

        -- The SELECT policy uses the caller's access to native table_info.
        for policy_name in
            select p.polname from pg_catalog.pg_policy p
            where p.polrelid = pg_catalog.to_regclass(pg_catalog.format('%I.%I', metadata_schema, object_name))
        loop
            execute pg_catalog.format('drop policy %I on %I.%I', policy_name, metadata_schema, object_name);
        end loop;
        execute pg_catalog.format(
            'create policy vector_metadata_read on %I.%I for select using (
                exists (select 1 from %I.table_info as native_table where native_table.table_id = %I.table_id)
            )', metadata_schema, object_name, metadata_schema, object_name);
        execute pg_catalog.format(
            'comment on policy vector_metadata_read on %I.%I is %L',
            metadata_schema, object_name, 'LakeSoul vector metadata security v1');
    end loop;

    -- Sequences cannot use RLS. Keep the fencing token allocator under the
    -- owner or an explicitly privileged metadata service role.
    for sequence_grantee in
        select distinct a.grantee, r.rolname
        from pg_catalog.pg_class c
        cross join lateral pg_catalog.aclexplode(c.relacl) a
        left join pg_catalog.pg_roles r on r.oid = a.grantee
        where c.oid = pg_catalog.to_regclass(pg_catalog.format('%I.maintenance_queue_lease_token_seq', metadata_schema))
          and a.grantee <> native_owner
          and not coalesce(r.rolsuper or r.rolbypassrls, false)
    loop
        execute pg_catalog.format('revoke all privileges on sequence %I.maintenance_queue_lease_token_seq from %s cascade',
                                  metadata_schema,
                                  case when sequence_grantee.grantee = 0 then 'PUBLIC'
                                       else pg_catalog.quote_ident(sequence_grantee.rolname) end);
    end loop;
end;
$vector_metadata_security$;

-- ---------------------------------------------------------------------------
-- Consolidated V4000007__vector_gc_registry.sql
-- ---------------------------------------------------------------------------
--
-- Vector-only forward object registry and non-resurrection fence.
--
-- Design notes (review before deployment; this DDL is not exercised by the
-- repository test jobs):
--
-- * `vector_gc_object_registry` is the only forward inventory of externally
--   stored vector index objects. Its identity is `(index_prefix, filename)`.
--   First registration (the `index_commit` trigger) writes only those two
--   columns as a LIVE row. The bounded GC/API later fills owner evidence,
--   declared bytes, source commit/generation evidence and the deletion
--   not-before watermark while atomically marking the row RETIRED
--   (`retired_at`). Pending-delete and deleted rows
--   keep `retired_at` non-null forever; a retired row can never become live
--   again.
-- * Every vector `index_commit` INSERT or UPDATE of
--   `segments`/`shard_id`/`mutation_head` takes the existing per-prefix
--   transaction advisory lock (`lakesoul:index:vector:{prefix}`,
--   hashtextextended(..., 73409521) -- the same lock identity used by
--   index_read_lease/index_source), registers the referenced object names as
--   LIVE rows with ON CONFLICT DO NOTHING, then SELECT ... FOR SHARE locks
--   every referenced row and fails closed unless the visible live row count
--   equals the distinct referenced object name count and no row is retired.
--   The referenced set is the deduplicated union of segment object names and
--   `mutation_head`, so mutation-only commits with empty `segments` protect
--   their sidecar too. Packed segment references append `#<offset>:<len>` to
--   the object name; both the raw reference and the normalized object name
--   must be safe keys, and the registry/retirement identity is the object
--   name. `mutation_head` is a direct relative sidecar name such as
--   `_mutations/g00000001/<txid>.delta` or `.checkpoint`; it is validated with
--   the same key checks and registered verbatim (it is never packed).
--   - A retired row visible to the publisher fails immediately.
--   - A stale REPEATABLE READ snapshot makes FOR SHARE raise a serialization
--     failure for a row GC changed after the snapshot.
--   - ON CONFLICT DO NOTHING when the conflicting row is invisible to the
--     current snapshot can never be "fixed" by a negative lookup: the locked
--     row count is short and the publication fails closed, so an old binary
--     (or a stale publisher) cannot re-reference a tombstone.
--   - A prefix carrying an `index_drop` tombstone is rejected before
--     registration too, so a publication cannot enter a dropped prefix even
--     with names the registry has never seen. `DROP VECTOR INDEX` registers
--     every object it removes as retired (and then deleted) in the registry
--     before clearing its own tombstone, so a later declaration/rebuild can
--     only publish fresh names.
-- * There is intentionally no "SELECT missing row means clean" logic anywhere
--   in this fence or in the GC admission path that consumes it.
-- * A legacy `index_lease` INSERT fence closes the old-binary hole: for vector
--   shards it takes the same per-prefix advisory lock, re-reads `index_shard`
--   FOR SHARE (a retirement dummy UPDATE outside a REPEATABLE READ snapshot
--   raises serialization failure), and requires the inserted
--   generation/version to equal the shard's current `index_commit` head. An
--   old binary can therefore not acquire a lease for a stale cut after
--   retirement marked it. Non-vector leases return immediately: native lease
--   acquisition, expiry cleanup and renewal are untouched.
-- * Only vector metadata is touched. Native source proofs, the vector source
--   proof/CAS path, native commits, native compaction and native cleanup are
--   unchanged.
-- * `vector_gc_registry_guard` keeps the registry lifecycle monotonic: a
--   tombstone's `retired_at`/`deleted_at`/already-filled evidence cannot be
--   cleared, first-live rows cannot carry owner/claim evidence, and rows
--   cannot be deleted. The bounded delete worker's claim/ACK protocol is a
--   parent-side API (claim token + deadline, ACK only while
--   `deleted_at IS NULL` with the same token); the schema below only stores
--   and fences those fields.
-- * Installation trust: the migration refuses to touch foreign-owned
--   relations and refuses index relations whose ACL lets a non-owner use
--   TRIGGER/TRUNCATE/REFERENCES. The migration refuses any current_schema()
--   other than `public` and installs every object under the `public` safety
--   anchor, after the same owner checks used by V4000006. The two new functions are SECURITY DEFINER with a fixed
--   `search_path = pg_catalog, public, pg_temp`, owned by the same role as
--   `table_info`, with EXECUTE revoked from PUBLIC. Fence relations inside both
--   bodies are written with an explicit `public.` qualifier. The registry table is
--   owner-only and all PUBLIC privileges are revoked.
--
-- Naming (parent API can rely on these):
--   table             vector_gc_object_registry
--   commit trigger    vector_gc_register_commit_refs
--   commit function   vector_gc_commit_guard()
--   lifetime trigger  vector_gc_registry_lifecycle
--   lifetime function vector_gc_registry_guard()
--   lease trigger     vector_gc_index_lease_fence
--   lease function    vector_gc_lease_guard()
--
-- Registry columns:
--   index_prefix      text        not null   (PK part 1; canonical index prefix)
--   filename          text        not null   (PK part 2; object key relative to prefix)
--   declared_bytes    bigint      null       (filled by GC/API at retirement)
--   owner_table_id    text        null       (filled by GC/API at retirement)
--   owner_table_path  text        null       (filled by GC/API at retirement)
--   owner_properties  jsonb       null       (filled by GC/API at retirement)
--   owner_column      text        null       (filled by GC/API at retirement)
--   owner_epoch       bigint      null       (filled by GC/API at retirement)
--   retired_at        timestamptz null       (marked once, never cleared)
--   delete_after      timestamptz null       (not-before watermark; retired only;
--                                             retirement may set it equal to
--                                             retired_at because the candidate's
--                                             superseded_at and object mtime have
--                                             already passed the grace window)
--   deleted_at        timestamptz null       (physical delete ACK; permanent)
--   claim_token       uuid        null       (bounded delete worker claim)
--   claim_until       timestamptz null       (claim expiry, set with token)
--   attempts          integer     not null default 0 (monotonic claim count)
--   last_error        text        null       (bounded delete worker diagnostics)
--   source_commit_id  bigint      null       (source index_commit id; NULL while live;
--                                             filled at retirement, then immutable)
--   source_generation bigint      null       (source index generation; same lifetime)
--
-- Bounded delete worker API predicates (parent SQL/Rust module; not executed
-- here). Claim only retired, undeleted, past-not-before rows; never claim a
-- tombstone that is still live:
--   UPDATE vector_gc_object_registry
--      SET claim_token = $1, claim_until = clock_timestamp() + $2::interval,
--          attempts = attempts + 1, last_error = NULL
--    WHERE index_prefix = $3 AND filename = $4
--      AND retired_at IS NOT NULL AND deleted_at IS NULL
--      AND (delete_after IS NULL OR delete_after <= clock_timestamp())
--      AND (claim_token IS NULL OR claim_until < clock_timestamp())
--   RETURNING ...;
-- ACK only with the same token and an undeleted row; a crashed worker's old
-- token can never ACK after takeover:
--   UPDATE vector_gc_object_registry
--      SET deleted_at = clock_timestamp(), claim_token = NULL, claim_until = NULL
--    WHERE index_prefix = $1 AND filename = $2
--      AND claim_token = $3 AND deleted_at IS NULL
--   RETURNING ...;
-- Both statements are ordinary row updates. The lifetime trigger verifies the
-- monotonic fields and the NOT-BEFORE watermark; the deleted_at tombstone is
-- permanent.
--
-- No automatic worker is implemented by this migration.

-- The fences attach to the native index catalog relations and require them to
-- be owned by table_info's owner. A migration may run as a superuser after
-- table_info was transferred to an application role, so transfer relations
-- that the installer still owns before the preflight below. Any other foreign
-- owner is still rejected.
do $index_catalog_ownership$
declare
    metadata_schema name := pg_catalog.current_schema();
    native_owner oid;
    native_owner_name name;
    installer_superuser boolean;
    object_name text;
    object_owner oid;
    object_owner_superuser boolean;
begin
    select c.relowner, r.rolname into strict native_owner, native_owner_name
      from pg_catalog.pg_class c
      join pg_catalog.pg_namespace n on n.oid = c.relnamespace
      join pg_catalog.pg_roles r on r.oid = c.relowner
     where n.nspname = metadata_schema
       and c.relname = 'table_info'
       and c.relkind = 'r'
       and c.relpersistence = 'p';

    select r.rolsuper into strict installer_superuser
      from pg_catalog.pg_roles r
     where r.rolname = current_user;
    if current_user <> native_owner_name and not installer_superuser then
        raise exception using errcode = '42501',
            message = 'index catalog relations must be installed by the table_info owner or a superuser';
    end if;

    execute pg_catalog.format(
        'lock table %I.index_shard, %I.index_commit, %I.index_lease in access exclusive mode',
        metadata_schema, metadata_schema, metadata_schema);

    foreach object_name in array array['index_shard', 'index_commit', 'index_lease'] loop
        select c.relowner, r.rolsuper into object_owner, object_owner_superuser
          from pg_catalog.pg_class c
          join pg_catalog.pg_namespace n on n.oid = c.relnamespace
          join pg_catalog.pg_roles r on r.oid = c.relowner
         where n.nspname = metadata_schema
           and c.relname = object_name
           and c.relkind = 'r'
           and c.relpersistence = 'p';
        if not found then
            raise exception 'missing or invalid index catalog relation %.%', metadata_schema, object_name;
        end if;
        if object_owner <> native_owner then
            if not (installer_superuser and object_owner_superuser) then
                raise exception using errcode = '42501',
                    message = pg_catalog.format(
                        'untrusted owner for index catalog relation %I.%I',
                        metadata_schema, object_name);
            end if;
            execute pg_catalog.format('alter table %I.%I owner to %I',
                                      metadata_schema, object_name, native_owner_name);
        end if;
    end loop;
end;
$index_catalog_ownership$;

do $vector_gc_registry$
declare
    selected_schema name;
    metadata_schema name := 'public'::name;
    native_owner oid;
    native_owner_name name;
    installer_superuser boolean;
    object_name text;
    object_oid oid;
    object_owner oid;
    shard_oid oid;
    commit_oid oid;
    lease_oid oid;
    registry_oid oid;
    relation_kind pg_catalog."char";
    relation_persistence pg_catalog."char";
    fn_name text;
    fn_oid oid;
    fn_owner oid;
    fn_secdef boolean;
    fn_kind pg_catalog."char";
    fn_args smallint;
    fn_rettype oid;
    trig_owner oid;
    trig_function name;
    pk_columns name[];
    expected record;
    ddl text;
    role_name name;
begin
    -- The parent API resolves every safety anchor in public; refuse any other
    -- search_path so a mis-set current_schema() can never install a registry
    -- below or outside the table_info anchor.
    select pg_catalog.current_schema() into selected_schema;
    if selected_schema is distinct from 'public' then
        raise exception using errcode = '42501',
            message = pg_catalog.format(
                'vector GC registry must be installed in the public schema; current_schema() is %s',
                coalesce(selected_schema, '<none>'));
    end if;

    -- ------------------------------------------------------------------
    -- 1. Native relation ownership and migration-role preflight.
    -- ------------------------------------------------------------------
    select c.relowner, r.rolname
      into native_owner, native_owner_name
      from pg_catalog.pg_class c
      join pg_catalog.pg_namespace n on n.oid = c.relnamespace
      join pg_catalog.pg_roles r on r.oid = c.relowner
     where n.nspname = metadata_schema
       and c.relname = 'table_info'
       and c.relkind = 'r'
       and c.relpersistence = 'p';
    if not found then
        raise exception using errcode = '55000',
            message = pg_catalog.format(
                'vector GC registry requires a permanent table %I.table_info',
                metadata_schema);
    end if;

    select r.rolsuper into installer_superuser
      from pg_catalog.pg_roles r
     where r.rolname = current_user;
    if not found or (current_user <> native_owner_name and not installer_superuser) then
        raise exception using errcode = '42501',
            message = pg_catalog.format(
                'vector GC registry must be installed by the table_info owner (%I) or a superuser',
                native_owner_name);
    end if;

    -- The fences attach to index_commit/index_lease and read index_shard. All
    -- must be permanent regular tables owned by table_info's owner before any
    -- object creation, GRANT or REVOKE.
    foreach object_name in array array['index_shard', 'index_commit', 'index_lease'] loop
        select c.oid, c.relowner, c.relkind, c.relpersistence
          into object_oid, object_owner, relation_kind, relation_persistence
          from pg_catalog.pg_class c
          join pg_catalog.pg_namespace n on n.oid = c.relnamespace
         where n.nspname = metadata_schema
           and c.relname = object_name;
        if not found then
            raise exception using errcode = '55000',
                message = pg_catalog.format('vector GC registry requires %I.%I',
                                            metadata_schema, object_name);
        end if;
        if relation_kind <> 'r' or relation_persistence <> 'p' then
            raise exception using errcode = '55000',
                message = pg_catalog.format(
                    'vector GC registry requires %I.%I to be a permanent regular table',
                    metadata_schema, object_name);
        end if;
        if object_owner <> native_owner then
            raise exception using errcode = '42501',
                message = pg_catalog.format(
                    'untrusted owner for vector GC fence relation %I.%I',
                    metadata_schema, object_name);
        end if;
        if object_name = 'index_shard' then
            shard_oid := object_oid;
            for expected in
                select * from (values
                    ('shard_id', 'int8', true),
                    ('kind', 'text', true),
                    ('index_prefix', 'text', true)
                ) as v(attname, typ, not_null)
            loop
                if not exists (
                    select 1
                      from pg_catalog.pg_attribute a
                     where a.attrelid = object_oid
                       and a.attname = expected.attname
                       and not a.attisdropped
                       and a.atttypid = expected.typ::pg_catalog.regtype
                       and a.attnotnull = expected.not_null
                ) then
                    raise exception using errcode = '55000',
                        message = pg_catalog.format(
                            'unsupported index_shard column %I (expected type %s, not null %s)',
                            expected.attname, expected.typ, expected.not_null);
                end if;
            end loop;
        elsif object_name = 'index_commit' then
            commit_oid := object_oid;
            for expected in
                select * from (values
                    ('shard_id', 'int8', true),
                    ('segments', 'jsonb', true),
                    ('mutation_head', 'text', false),
                    ('commit_id', 'int8', true),
                    ('generation', 'int8', true),
                    ('version', 'int8', true)
                ) as v(attname, typ, not_null)
            loop
                if not exists (
                    select 1
                      from pg_catalog.pg_attribute a
                     where a.attrelid = object_oid
                       and a.attname = expected.attname
                       and not a.attisdropped
                       and a.atttypid = expected.typ::pg_catalog.regtype
                       and a.attnotnull = expected.not_null
                ) then
                    raise exception using errcode = '55000',
                        message = pg_catalog.format(
                            'unsupported index_commit column %I (expected type %s, not null %s)',
                            expected.attname, expected.typ, expected.not_null);
                end if;
            end loop;
        else
            lease_oid := object_oid;
            for expected in
                select * from (values
                    ('shard_id', 'int8', true),
                    ('generation', 'int8', true),
                    ('version', 'int8', true)
                ) as v(attname, typ, not_null)
            loop
                if not exists (
                    select 1
                      from pg_catalog.pg_attribute a
                     where a.attrelid = object_oid
                       and a.attname = expected.attname
                       and not a.attisdropped
                       and a.atttypid = expected.typ::pg_catalog.regtype
                       and a.attnotnull = expected.not_null
                ) then
                    raise exception using errcode = '55000',
                        message = pg_catalog.format(
                            'unsupported index_lease column %I (expected type %s, not null %s)',
                            expected.attname, expected.typ, expected.not_null);
                end if;
            end loop;
        end if;
    end loop;

    -- A non-owner with TRIGGER/TRUNCATE/REFERENCES on any fence relation
    -- could remove/disable the fence or truncate the catalog. Refuse to
    -- install instead of silently papering over an untrusted deployment.
    if exists (
        select 1
          from pg_catalog.pg_class c
          cross join lateral pg_catalog.aclexplode(c.relacl) acl
         where c.oid in (shard_oid, commit_oid, lease_oid)
           and acl.grantee <> c.relowner
           and acl.privilege_type in ('TRIGGER', 'TRUNCATE', 'REFERENCES')
    ) then
        raise exception using errcode = '42501',
            message = 'vector GC fence relations grant TRIGGER/TRUNCATE/REFERENCES to a non-owner; the operator must revoke those privileges first';
    end if;

    -- ------------------------------------------------------------------
    -- 2. Registry relation: reuse only an identical trusted relation.
    -- ------------------------------------------------------------------
    select c.oid, c.relowner, c.relkind, c.relpersistence
      into registry_oid, object_owner, relation_kind, relation_persistence
      from pg_catalog.pg_class c
      join pg_catalog.pg_namespace n on n.oid = c.relnamespace
     where n.nspname = metadata_schema
       and c.relname = 'vector_gc_object_registry';
    if found then
        if relation_kind <> 'r' or relation_persistence <> 'p' then
            raise exception using errcode = '55000',
                message = pg_catalog.format(
                    'pre-existing %I.vector_gc_object_registry is not a permanent regular table',
                    metadata_schema);
        end if;
        if object_owner <> native_owner then
            raise exception using errcode = '42501',
                message = pg_catalog.format(
                    'pre-existing %I.vector_gc_object_registry has untrusted owner',
                    metadata_schema);
        end if;

        -- Validate the complete shape before touching ownership or ACLs.
        if (select pg_catalog.count(*)
              from pg_catalog.pg_attribute a
             where a.attrelid = registry_oid
               and a.attnum > 0
               and not a.attisdropped) <> 17
        then
            raise exception using errcode = '55000',
                message = 'pre-existing vector_gc_object_registry has an unexpected column count';
        end if;

        for expected in
            select * from (values
                ('index_prefix', 'text', true),
                ('filename', 'text', true),
                ('declared_bytes', 'int8', false),
                ('owner_table_id', 'text', false),
                ('owner_table_path', 'text', false),
                ('owner_properties', 'jsonb', false),
                ('owner_column', 'text', false),
                ('owner_epoch', 'int8', false),
                ('retired_at', 'timestamptz', false),
                ('delete_after', 'timestamptz', false),
                ('deleted_at', 'timestamptz', false),
                ('claim_token', 'uuid', false),
                ('claim_until', 'timestamptz', false),
                ('attempts', 'int4', true),
                ('last_error', 'text', false),
                ('source_commit_id', 'int8', false),
                ('source_generation', 'int8', false)
            ) as v(attname, typ, not_null)
        loop
            if not exists (
                select 1
                  from pg_catalog.pg_attribute a
                 where a.attrelid = registry_oid
                   and a.attname = expected.attname
                   and not a.attisdropped
                   and a.atttypid = expected.typ::pg_catalog.regtype
                   and a.attnotnull = expected.not_null
            ) then
                raise exception using errcode = '55000',
                    message = pg_catalog.format(
                        'pre-existing vector_gc_object_registry column %I has an unexpected definition',
                        expected.attname);
            end if;
        end loop;

        select pg_catalog.array_agg(a.attname order by a.attname)
          into pk_columns
          from pg_catalog.pg_index i
          join pg_catalog.pg_attribute a
            on a.attrelid = i.indrelid
           and a.attnum = any (i.indkey::int2[])
         where i.indrelid = registry_oid
           and i.indisprimary;
        if pk_columns is distinct from array['filename', 'index_prefix']::name[] then
            raise exception using errcode = '55000',
                message = 'pre-existing vector_gc_object_registry has an unexpected primary key';
        end if;
    else
        execute pg_catalog.format($ddl$
            create table %I.vector_gc_object_registry
            (
                index_prefix     text        not null,
                filename         text        not null,
                declared_bytes   bigint,
                owner_table_id   text,
                owner_table_path text,
                owner_properties jsonb,
                owner_column     text,
                owner_epoch      bigint,
                retired_at       timestamptz,
                delete_after     timestamptz,
                deleted_at       timestamptz,
                claim_token      uuid,
                claim_until      timestamptz,
                attempts         integer     not null default 0,
                last_error       text,
                source_commit_id bigint,
                source_generation bigint,
                constraint vector_gc_object_registry_pkey
                    primary key (index_prefix, filename),
                constraint vector_gc_object_registry_key_check
                    check (pg_catalog.length(index_prefix) between 1 and 4096
                       and pg_catalog.length(filename) between 1 and 2048),
                constraint vector_gc_object_registry_first_live_check
                    check (retired_at is not null or (
                        owner_table_id is null and owner_table_path is null
                        and owner_properties is null and owner_column is null
                        and owner_epoch is null and declared_bytes is null
                        and source_commit_id is null and source_generation is null
                        and delete_after is null and deleted_at is null
                        and claim_token is null and claim_until is null
                        and attempts = 0 and last_error is null)),
                constraint vector_gc_object_registry_retired_check
                    check (deleted_at is null or retired_at is not null),
                constraint vector_gc_object_registry_delete_after_check
                    check (delete_after is null or retired_at is not null),
                constraint vector_gc_object_registry_claim_check
                    check ((claim_token is null and claim_until is null)
                        or (claim_token is not null and claim_until is not null
                            and retired_at is not null and deleted_at is null)),
                constraint vector_gc_object_registry_attempts_check
                    check (attempts >= 0),
                constraint vector_gc_object_registry_bytes_check
                    check (declared_bytes is null or declared_bytes >= 0),
                constraint vector_gc_object_registry_epoch_check
                    check (owner_epoch is null or owner_epoch >= 0),
                constraint vector_gc_object_registry_source_pair_check
                    check ((source_commit_id is null and source_generation is null)
                        or (source_commit_id is not null
                            and source_generation is not null)),
                constraint vector_gc_object_registry_properties_check
                    check (owner_properties is null
                        or pg_catalog.jsonb_typeof(owner_properties) = 'object'),
                constraint vector_gc_object_registry_retired_order_check
                    check (deleted_at is null or retired_at is null
                        or deleted_at >= retired_at),
                constraint vector_gc_object_registry_delete_order_check
                    check (delete_after is null or retired_at is null
                        or delete_after >= retired_at),
                constraint vector_gc_object_registry_deleted_order_check
                    check (deleted_at is null or delete_after is null
                        or deleted_at >= delete_after)
            )
        $ddl$, metadata_schema);
        if current_user <> native_owner_name then
            execute pg_catalog.format(
                'alter table %I.vector_gc_object_registry owner to %I',
                metadata_schema, native_owner_name);
        end if;
    end if;

    registry_oid := pg_catalog.to_regclass(pg_catalog.format(
        '%I.vector_gc_object_registry', metadata_schema))::oid;

    execute pg_catalog.format(
        'create index if not exists vector_gc_object_registry_due_idx
             on %I.vector_gc_object_registry (delete_after, index_prefix, filename)
          where retired_at is not null and deleted_at is null',
        metadata_schema);
    execute pg_catalog.format(
        'create index if not exists vector_gc_object_registry_claim_idx
             on %I.vector_gc_object_registry (claim_until)
          where claim_token is not null and deleted_at is null',
        metadata_schema);

    -- ------------------------------------------------------------------
    -- 3. Existing trigger functions must already be ours before replace.
    -- ------------------------------------------------------------------
    foreach fn_name in array array[
        'vector_gc_commit_guard',
        'vector_gc_registry_guard',
        'vector_gc_lease_guard'
    ] loop
        fn_oid := pg_catalog.to_regprocedure(pg_catalog.format(
            '%I.%I()', metadata_schema, fn_name))::oid;
        if fn_oid is not null then
            select p.proowner, p.prosecdef, p.prokind, p.pronargs, p.prorettype
              into fn_owner, fn_secdef, fn_kind, fn_args, fn_rettype
              from pg_catalog.pg_proc p
             where p.oid = fn_oid;
            if fn_owner <> native_owner
               or fn_secdef is not true
               or fn_kind <> 'f'
               or fn_args <> 0
               or fn_rettype <> 'trigger'::pg_catalog.regtype
            then
                raise exception using errcode = '42501',
                    message = pg_catalog.format(
                        'pre-existing %I.%I() is not a trusted SECURITY DEFINER trigger function owned by the metadata owner',
                        metadata_schema, fn_name);
            end if;
        end if;
    end loop;

    -- Existing trigger names must point at our functions; do not overwrite a
    -- foreign trigger object on the fence relations.
    select p.proowner, p.proname
      into trig_owner, trig_function
      from pg_catalog.pg_trigger t
      join pg_catalog.pg_proc p on p.oid = t.tgfoid
     where t.tgrelid = commit_oid
       and t.tgname = 'vector_gc_register_commit_refs';
    if found and (trig_owner <> native_owner
                  or trig_function <> 'vector_gc_commit_guard') then
        raise exception using errcode = '42501',
            message = 'pre-existing vector_gc_register_commit_refs trigger is not trusted';
    end if;
    select p.proowner, p.proname
      into trig_owner, trig_function
      from pg_catalog.pg_trigger t
      join pg_catalog.pg_proc p on p.oid = t.tgfoid
     where t.tgrelid = registry_oid
       and t.tgname = 'vector_gc_registry_lifecycle';
    if found and (trig_owner <> native_owner
                  or trig_function <> 'vector_gc_registry_guard') then
        raise exception using errcode = '42501',
            message = 'pre-existing vector_gc_registry_lifecycle trigger is not trusted';
    end if;
    select p.proowner, p.proname
      into trig_owner, trig_function
      from pg_catalog.pg_trigger t
      join pg_catalog.pg_proc p on p.oid = t.tgfoid
     where t.tgrelid = lease_oid
       and t.tgname = 'vector_gc_index_lease_fence';
    if found and (trig_owner <> native_owner
                  or trig_function <> 'vector_gc_lease_guard') then
        raise exception using errcode = '42501',
            message = 'pre-existing vector_gc_index_lease_fence trigger is not trusted';
    end if;

    -- ------------------------------------------------------------------
    -- 4. Commit fence: register + FOR SHARE every referenced object while
    --    holding the same per-prefix transaction lock as readers/GC.
    -- ------------------------------------------------------------------
    ddl := pg_catalog.format(
        'create or replace function %I.vector_gc_commit_guard() returns trigger
         language plpgsql
         security definer
         set search_path = pg_catalog, public, pg_temp
         as $vector_gc_commit_guard_body$',
        metadata_schema)
        || $vector_gc_commit_guard_body$
declare
    shard_kind text;
    shard_prefix text;
    referenced_names text[];
    referenced_count bigint;
    locked_count bigint;
    retired_count bigint;
    locked_row record;
begin
    select s.kind, s.index_prefix
      into shard_kind, shard_prefix
      from public.index_shard as s
     where s.shard_id = new.shard_id;
    if not found then
        raise exception using errcode = '23503',
            message = 'vector GC registry: index_commit references a missing index_shard';
    end if;
    if shard_kind is distinct from 'vector' then
        return new;
    end if;
    if shard_prefix is null
       or pg_catalog.length(shard_prefix) = 0
       or pg_catalog.length(shard_prefix) > 4096
       or shard_prefix ~ '[[:cntrl:]]'
    then
        raise exception using errcode = '22023',
            message = 'vector GC registry: vector index prefix is not a safe object prefix';
    end if;
    -- A dropped prefix stays fenced until an explicit declaration or rebuild
    -- clears its tombstone: no publisher may commit into it, even with object
    -- names that GC never retired.
    if exists (
        select 1 from public.index_drop as d
         where d.kind = 'vector' and d.index_prefix = shard_prefix
    ) then
        raise exception using errcode = '55000',
            message = 'vector GC registry: publication targets a dropped vector index prefix';
    end if;
    if new.segments is null or pg_catalog.jsonb_typeof(new.segments) <> 'array' then
        raise exception using errcode = '22023',
            message = 'vector GC registry: index_commit.segments must be a JSON array';
    end if;
    -- Registry identity is the stored object name. A packed reference appends
    -- `#<offset>:<len>` to that name, so references are normalized before
    -- registration and retirement matching; the raw reference must still be a
    -- safe key, and so must the object name it points at.
    if exists (
        select 1
          from pg_catalog.jsonb_array_elements(new.segments) as elem
         cross join lateral (
             select pg_catalog.split_part(elem ->> 'filename', '#', 1) as object_name
         ) as ref
         where pg_catalog.jsonb_typeof(elem) <> 'object'
            or pg_catalog.jsonb_typeof(elem -> 'filename') is distinct from 'string'
            or (elem ->> 'filename') = ''
            or pg_catalog.length(elem ->> 'filename') > 2048
            or pg_catalog.left(elem ->> 'filename', 1) = '/'
            or pg_catalog.strpos(elem ->> 'filename', pg_catalog.chr(92)) > 0
            or (elem ->> 'filename') like '%//%'
            or (elem ->> 'filename') ~ '(^|/)[.][.]?(/|$)'
            or (elem ->> 'filename') ~ '[[:cntrl:]]'
            or (elem ->> 'filename') ~ '/$'
            or ref.object_name = ''
            or pg_catalog.length(ref.object_name) > 2048
            or pg_catalog.left(ref.object_name, 1) = '/'
            or pg_catalog.strpos(ref.object_name, pg_catalog.chr(92)) > 0
            or ref.object_name like '%//%'
            or ref.object_name ~ '(^|/)[.][.]?(/|$)'
            or ref.object_name ~ '[[:cntrl:]]'
            or ref.object_name ~ '/$'
    ) then
        raise exception using errcode = '22023',
            message = 'vector GC registry: index_commit.segments contains an invalid object key';
    end if;
    -- A mutation sidecar is a direct relative object name, never a packed
    -- reference. Delete/update-only commits may have empty segments, so this
    -- reference must be validated and registered alongside segment objects.
    if new.mutation_head is not null then
        if new.mutation_head = ''
           or pg_catalog.length(new.mutation_head) > 2048
           or pg_catalog.left(new.mutation_head, 1) = '/'
           or pg_catalog.strpos(new.mutation_head, pg_catalog.chr(92)) > 0
           or new.mutation_head like '%//%'
           or new.mutation_head ~ '(^|/)[.][.]?(/|$)'
           or new.mutation_head ~ '[[:cntrl:]]'
           or new.mutation_head ~ '/$'
           or pg_catalog.strpos(new.mutation_head, '#') > 0
        then
            raise exception using errcode = '22023',
                message = 'vector GC registry: index_commit.mutation_head contains an invalid object key';
        end if;
    end if;
    -- Union and deduplicate segment object names with the mutation sidecar.
    -- The early return below is reached only when neither is referenced, so
    -- mutation-only commits still register and lock their sidecar.
    select coalesce(
               pg_catalog.array_agg(distinct referenced.filename
                                    order by referenced.filename),
               array[]::text[])
      into referenced_names
      from (
          select pg_catalog.split_part(elem ->> 'filename', '#', 1) as filename
            from pg_catalog.jsonb_array_elements(new.segments) as elem
          union all
          select new.mutation_head
           where new.mutation_head is not null
      ) as referenced;
    referenced_count := coalesce(
        pg_catalog.array_length(referenced_names, 1), 0);
    if referenced_count = 0 then
        return new;
    end if;

    -- Same advisory lock identity used by index_read_lease/index_source and
    -- the GC prefix transaction.
    perform pg_catalog.pg_advisory_xact_lock(
        pg_catalog.hashtextextended(
            'lakesoul:index:vector:' || shard_prefix, 73409521));

    -- A conflicting row invisible to this snapshot inserts nothing: the
    -- count check below then fails closed instead of treating absence as
    -- cleanliness.
    insert into public.vector_gc_object_registry (index_prefix, filename)
    select shard_prefix, referenced.filename
      from pg_catalog.unnest(referenced_names) as referenced(filename)
    on conflict (index_prefix, filename) do nothing;

    locked_count := 0;
    for locked_row in
        select 1
          from public.vector_gc_object_registry
         where index_prefix = shard_prefix
           and filename = any(referenced_names)
         for share
    loop
        locked_count := locked_count + 1;
    end loop;
    if locked_count <> referenced_count then
        raise exception using errcode = '40001',
            message = 'vector GC registry: publication snapshot cannot see every referenced object row; retry';
    end if;
    select pg_catalog.count(*)
      into retired_count
      from public.vector_gc_object_registry
     where index_prefix = shard_prefix
       and filename = any(referenced_names)
       and retired_at is not null;
    if retired_count <> 0 then
        raise exception using errcode = '55000',
            message = 'vector GC registry: publication references a retired object that cannot be resurrected';
    end if;
    return new;
end;
$vector_gc_commit_guard_body$ || '$vector_gc_commit_guard_body$;';
    execute ddl;

    -- ------------------------------------------------------------------
    -- 5. Registry lifetime fence: monotonic retirement and tombstone.
    -- ------------------------------------------------------------------
    ddl := pg_catalog.format(
        'create or replace function %I.vector_gc_registry_guard() returns trigger
         language plpgsql
         security definer
         set search_path = pg_catalog, public, pg_temp
         as $vector_gc_registry_guard_body$',
        metadata_schema)
        || $vector_gc_registry_guard_body$
begin
    if tg_op = 'DELETE' then
        raise exception using errcode = '55000',
            message = 'vector GC registry: tombstones are permanent and rows cannot be deleted';
    end if;

    if new.index_prefix is distinct from old.index_prefix
       or new.filename is distinct from old.filename
    then
        raise exception using errcode = '55000',
            message = 'vector GC registry: registry identity (index_prefix, filename) is immutable in every state; a tombstone cannot be moved';
    end if;

    if old.retired_at is not null
       and new.retired_at is distinct from old.retired_at
    then
        raise exception using errcode = '55000',
            message = 'vector GC registry: retired_at is immutable and a retired object cannot become live again';
    end if;
    if old.deleted_at is not null
       and new.deleted_at is distinct from old.deleted_at
    then
        raise exception using errcode = '55000',
            message = 'vector GC registry: deleted_at tombstone is permanent';
    end if;

    -- First-live rows carry identity only. Every other field is written by the
    -- retirement/mark API, atomically with retired_at.
    if new.retired_at is null then
        if new.owner_table_id is not null
           or new.owner_table_path is not null
           or new.owner_properties is not null
           or new.owner_column is not null
           or new.owner_epoch is not null
           or new.source_commit_id is not null
           or new.source_generation is not null
           or new.declared_bytes is not null
           or new.delete_after is not null
           or new.deleted_at is not null
           or new.claim_token is not null
           or new.claim_until is not null
           or new.attempts <> 0
           or new.last_error is not null
        then
            raise exception using errcode = '55000',
                message = 'vector GC registry: a live first-registration row may contain only index_prefix and filename';
        end if;
    end if;

    if new.deleted_at is not null then
        if new.claim_token is not null or new.claim_until is not null then
            raise exception using errcode = '55000',
                message = 'vector GC registry: a deleted tombstone cannot keep a delete claim';
        end if;
        if new.delete_after is not null and new.deleted_at < new.delete_after then
            raise exception using errcode = '55000',
                message = 'vector GC registry: deletion ACK is before the not-before watermark';
        end if;
    end if;

    if (new.claim_token is null) <> (new.claim_until is null) then
        raise exception using errcode = '55000',
            message = 'vector GC registry: claim_token and claim_until must be set together';
    end if;
    if new.claim_token is not null and old.claim_token is not null
       and new.claim_token <> old.claim_token
       and old.claim_until is not null
       and old.claim_until > pg_catalog.clock_timestamp()
    then
        raise exception using errcode = '55000',
            message = 'vector GC registry: an unexpired delete claim cannot be stolen';
    end if;
    if new.attempts < old.attempts then
        raise exception using errcode = '55000',
            message = 'vector GC registry: attempts must be monotonic';
    end if;

    -- Evidence that was already filled at retirement is immutable. Filling a
    -- NULL evidence field once (before or at retirement) remains possible.
    if old.retired_at is not null then
        if (old.owner_table_id is not null and new.owner_table_id is distinct from old.owner_table_id)
           or (old.owner_table_path is not null and new.owner_table_path is distinct from old.owner_table_path)
           or (old.owner_properties is not null and new.owner_properties is distinct from old.owner_properties)
           or (old.owner_column is not null and new.owner_column is distinct from old.owner_column)
           or (old.owner_epoch is not null and new.owner_epoch is distinct from old.owner_epoch)
           or (old.source_commit_id is not null and new.source_commit_id is distinct from old.source_commit_id)
           or (old.source_generation is not null and new.source_generation is distinct from old.source_generation)
           or (old.declared_bytes is not null and new.declared_bytes is distinct from old.declared_bytes)
           or (old.delete_after is not null and new.delete_after is distinct from old.delete_after)
        then
            raise exception using errcode = '55000',
                message = 'vector GC registry: retirement evidence is immutable once filled';
        end if;
    end if;

    return new;
end;
$vector_gc_registry_guard_body$ || '$vector_gc_registry_guard_body$;';
    execute ddl;

    -- ------------------------------------------------------------------
    -- 6. Legacy index_lease INSERT fence: no stale-cut lease after retirement.
    -- ------------------------------------------------------------------
    ddl := pg_catalog.format(
        'create or replace function %I.vector_gc_lease_guard() returns trigger
         language plpgsql
         security definer
         set search_path = pg_catalog, public, pg_temp
         as $vector_gc_lease_guard_body$',
        metadata_schema)
        || $vector_gc_lease_guard_body$
declare
    shard_kind text;
    shard_prefix text;
    locked_kind text;
    locked_prefix text;
    head_generation bigint;
    head_version bigint;
begin
    select s.kind, s.index_prefix
      into shard_kind, shard_prefix
      from public.index_shard as s
     where s.shard_id = new.shard_id;
    if not found then
        raise exception using errcode = '23503',
            message = 'vector GC lease fence: index_lease references a missing index_shard';
    end if;

    -- Native/text lease acquisition is deliberately untouched.
    if shard_kind is distinct from 'vector' then
        return new;
    end if;
    if shard_prefix is null
       or pg_catalog.length(shard_prefix) = 0
       or pg_catalog.length(shard_prefix) > 4096
       or shard_prefix ~ '[[:cntrl:]]'
    then
        raise exception using errcode = '22023',
            message = 'vector GC lease fence: vector index prefix is not a safe object prefix';
    end if;

    perform pg_catalog.pg_advisory_xact_lock(
        pg_catalog.hashtextextended(
            'lakesoul:index:vector:' || shard_prefix, 73409521));

    -- Re-read under the same prefix lock. Retirement bumps index_shard before
    -- its first mark; under REPEATABLE READ that row change is outside the
    -- snapshot and FOR SHARE raises serialization failure instead of letting a
    -- stale binary acquire a lease below the fence.
    select s.kind, s.index_prefix
      into locked_kind, locked_prefix
      from public.index_shard as s
     where s.shard_id = new.shard_id
     for share;
    if not found then
        raise exception using errcode = '23503',
            message = 'vector GC lease fence: index_lease references a missing index_shard';
    end if;
    if locked_kind is distinct from 'vector'
       or locked_prefix is distinct from shard_prefix
    then
        raise exception using errcode = '55000',
            message = 'vector GC lease fence: shard kind/prefix changed while acquiring the lease; retry';
    end if;

    -- Match the parent current_commit query exactly: the latest committed cut.
    select c.generation, c.version
      into head_generation, head_version
      from public.index_commit as c
     where c.shard_id = new.shard_id
     order by c.generation desc, c.version desc
     limit 1;
    if not found then
        raise exception using errcode = '55000',
            message = 'vector GC lease fence: shard has no committed index head';
    end if;
    if new.generation <> head_generation or new.version <> head_version then
        raise exception using errcode = '55000',
            message = 'vector GC lease fence: lease references a stale cut; acquire against the current index head';
    end if;
    return new;
end;
$vector_gc_lease_guard_body$ || '$vector_gc_lease_guard_body$;';
    execute ddl;

    -- ------------------------------------------------------------------
    -- 7. Function ownership and trigger installation.
    -- ------------------------------------------------------------------
    if current_user <> native_owner_name then
        execute pg_catalog.format(
            'alter function %I.vector_gc_commit_guard() owner to %I',
            metadata_schema, native_owner_name);
        execute pg_catalog.format(
            'alter function %I.vector_gc_registry_guard() owner to %I',
            metadata_schema, native_owner_name);
        execute pg_catalog.format(
            'alter function %I.vector_gc_lease_guard() owner to %I',
            metadata_schema, native_owner_name);
    end if;

    execute pg_catalog.format(
        'drop trigger if exists vector_gc_register_commit_refs on %I.index_commit',
        metadata_schema);
    execute pg_catalog.format(
        'create trigger vector_gc_register_commit_refs
             before insert or update of segments, shard_id, mutation_head
             on %I.index_commit
             for each row execute function %I.vector_gc_commit_guard()',
        metadata_schema, metadata_schema);

    execute pg_catalog.format(
        'drop trigger if exists vector_gc_index_lease_fence on %I.index_lease',
        metadata_schema);
    execute pg_catalog.format(
        'create trigger vector_gc_index_lease_fence
             before insert
             on %I.index_lease
             for each row execute function %I.vector_gc_lease_guard()',
        metadata_schema, metadata_schema);

    execute pg_catalog.format(
        'drop trigger if exists vector_gc_registry_lifecycle on %I.vector_gc_object_registry',
        metadata_schema);
    execute pg_catalog.format(
        'create trigger vector_gc_registry_lifecycle
             before update or delete
             on %I.vector_gc_object_registry
             for each row execute function %I.vector_gc_registry_guard()',
        metadata_schema, metadata_schema);

    -- ------------------------------------------------------------------
    -- 8. Tighten privileges after ownership/shape validation.
    -- ------------------------------------------------------------------
    execute pg_catalog.format(
        'revoke all on table %I.vector_gc_object_registry from public',
        metadata_schema);
    -- The registry is owner-only. The RBAC initializer grants broad DML on all
    -- public tables after migrations, so revoke tenant roles here when they
    -- already exist; meta_rbac_init.sql repeats the revokes after its grants.
    foreach role_name in array array[
        'base_super_admin_role', 'base_admin_role', 'base_user_role'
    ] loop
        if exists (select 1 from pg_catalog.pg_roles where rolname = role_name) then
            execute pg_catalog.format(
                'revoke all on table %I.vector_gc_object_registry from %I',
                metadata_schema, role_name);
        end if;
    end loop;
    execute pg_catalog.format(
        'revoke all on function %I.vector_gc_commit_guard() from public',
        metadata_schema);
    execute pg_catalog.format(
        'revoke all on function %I.vector_gc_registry_guard() from public',
        metadata_schema);
    execute pg_catalog.format(
        'revoke all on function %I.vector_gc_lease_guard() from public',
        metadata_schema);
end
$vector_gc_registry$;

-- ---------------------------------------------------------------------------
-- Consolidated V4000008__vector_commit_coverage.sql
-- ---------------------------------------------------------------------------
--
-- Vector commits record their shard-level data-file coverage once per commit
-- instead of repeating the complete input file list inside every segment
-- descriptor. A single incremental pass writes one segment per dirty cluster, so
-- the duplicated lists grew a hot shard's commit metadata into tens of megabytes,
-- which also blocked the bounded maintenance worker's consolidation budget.
--
-- NULL is meaningful and is the default for every existing row: those commits
-- keep the legacy per-segment lists and readers reconstruct coverage from them.
-- No backfill, no rewrite, and the text index (same table, other `kind`) is
-- untouched because only the vector committer populates this column.
alter table index_commit add column if not exists covered_files jsonb;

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

-- ---------------------------------------------------------------------------
-- Vector GC registry retirement on table / partition drops
-- ---------------------------------------------------------------------------
-- Table and partition DDL runs in the caller's session, while the GC registry
-- is owner-only. These SECURITY DEFINER triggers (owned by the metadata schema
-- owner) close the registry ledger for the removed table/partition path in the
-- same metadata transaction, so tenant DROP TABLE / DROP PARTITION neither
-- needs registry privileges nor leaves live registry rows behind. Object files
-- remain owned by the native table/partition directory cleanup.
create or replace function public.vector_gc_drop_matches(
    index_prefix text,
    table_path text,
    partition_desc text
)
returns boolean
language plpgsql
immutable
set search_path = pg_catalog, pg_temp
as $vector_gc_drop_matches$
declare
    trimmed text := pg_catalog.rtrim(coalesce(table_path, ''), '/');
    base text;
    part text;
    prefix text;
    rest text;
    slash integer;
    partition_path text;
begin
    if index_prefix is null then
        return false;
    end if;
    if trimmed like 's3://%' or trimmed like 's3a://%' then
        trimmed := pg_catalog.substr(trimmed, pg_catalog.strpos(trimmed, '://') + 3);
        if pg_catalog.strpos(trimmed, '/') = 0 then
            trimmed := '';
        else
            trimmed := pg_catalog.substr(trimmed, pg_catalog.strpos(trimmed, '/') + 1);
        end if;
    elsif trimmed like 'file://%' then
        trimmed := pg_catalog.substr(trimmed, 8);
    end if;
    base := pg_catalog.rtrim(trimmed, '/');
    if base = '' then
        return false;
    end if;
    if partition_desc is null then
        prefix := base || '/';
        return pg_catalog.left(index_prefix, pg_catalog.length(prefix)) = prefix;
    end if;
    part := pg_catalog.btrim(coalesce(partition_desc, ''), '/');
    if part = '' or part = '-5' then
        partition_path := '-5';
    else
        partition_path := pg_catalog.replace(part, ',', '/');
    end if;
    prefix := base || '/_vector_index/';
    if pg_catalog.left(index_prefix, pg_catalog.length(prefix)) <> prefix then
        return false;
    end if;
    rest := pg_catalog.substr(index_prefix, pg_catalog.length(prefix) + 1);
    slash := pg_catalog.strpos(rest, '/');
    if slash = 0 then
        return false;
    end if;
    rest := pg_catalog.substr(rest, slash + 1);
    return pg_catalog.left(rest, pg_catalog.length(partition_path) + 1)
           = partition_path || '/';
end;
$vector_gc_drop_matches$;

create or replace function public.vector_gc_table_drop_guard()
returns trigger
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $vector_gc_table_drop_guard$
begin
    update public.vector_gc_object_registry
       set owner_table_id = coalesce(owner_table_id, old.table_id),
           owner_table_path = coalesce(owner_table_path, old.table_path),
           retired_at = now(),
           delete_after = now(),
           deleted_at = clock_timestamp()
     where retired_at is null
       and public.vector_gc_drop_matches(index_prefix, old.table_path, null);
    update public.vector_gc_object_registry
       set deleted_at = clock_timestamp()
     where retired_at is not null
       and deleted_at is null
       and claim_token is null
       and (delete_after is null or delete_after <= clock_timestamp())
       and public.vector_gc_drop_matches(index_prefix, old.table_path, null);
    return old;
end;
$vector_gc_table_drop_guard$;

create or replace function public.vector_gc_partition_drop_guard()
returns trigger
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $vector_gc_partition_drop_guard$
declare
    table_path text;
begin
    select t.table_path into table_path
      from public.table_info t
     where t.table_id = old.table_id;
    if table_path is null then
        return old;
    end if;
    update public.vector_gc_object_registry
       set owner_table_id = coalesce(owner_table_id, old.table_id),
           owner_table_path = coalesce(owner_table_path, table_path),
           retired_at = now(),
           delete_after = now(),
           deleted_at = clock_timestamp()
     where retired_at is null
       and public.vector_gc_drop_matches(index_prefix, table_path, old.partition_desc);
    update public.vector_gc_object_registry
       set deleted_at = clock_timestamp()
     where retired_at is not null
       and deleted_at is null
       and claim_token is null
       and (delete_after is null or delete_after <= clock_timestamp())
       and public.vector_gc_drop_matches(index_prefix, table_path, old.partition_desc);
    return old;
end;
$vector_gc_partition_drop_guard$;

drop trigger if exists vector_gc_table_drop_retire on public.table_info;
create trigger vector_gc_table_drop_retire
    after delete on public.table_info
    for each row execute function public.vector_gc_table_drop_guard();

drop trigger if exists vector_gc_partition_drop_retire on public.partition_info;
create trigger vector_gc_partition_drop_retire
    after delete on public.partition_info
    for each row execute function public.vector_gc_partition_drop_guard();

revoke all on function public.vector_gc_drop_matches(text, text, text) from public;
revoke all on function public.vector_gc_table_drop_guard() from public;
revoke all on function public.vector_gc_partition_drop_guard() from public;

-- Partition DDL runs in the caller's session, while the automatic text queue
-- is owner-only.  This SECURITY DEFINER trigger removes the dropped
-- partition's queue row in the same transaction, so a tenant can drop its own
-- partition without queue privileges and a later partition with the same
-- description cannot inherit a completed watermark.  A purge that removes
-- only an old partition version keeps the row while another version is still
-- live; only the final version clears the target.
create or replace function public.text_maintenance_queue_partition_drop_guard()
returns trigger
language plpgsql
security definer
set search_path = pg_catalog, public, pg_temp
as $text_maintenance_queue_partition_drop_guard$
begin
    if pg_catalog.to_regclass('public.text_maintenance_queue') is not null then
        delete from public.text_maintenance_queue
         where table_id = old.table_id
           and partition_desc = old.partition_desc
           and not exists (
               select 1
                 from public.partition_info
                where table_id = old.table_id
                  and partition_desc = old.partition_desc
           );
    end if;
    return old;
end;
$text_maintenance_queue_partition_drop_guard$;

drop trigger if exists text_maintenance_queue_partition_drop on public.partition_info;
create trigger text_maintenance_queue_partition_drop
    after delete on public.partition_info
    for each row execute function public.text_maintenance_queue_partition_drop_guard();

revoke all on function public.text_maintenance_queue_partition_drop_guard() from public;

-- The queue and the SECURITY DEFINER trigger that deletes from it must both
-- belong to the table_info owner even when a superuser installed the migration.
do $text_maintenance_queue_owner$
declare
    metadata_schema name := pg_catalog.current_schema();
    native_owner oid;
    native_owner_name name;
    installer_superuser boolean;
    object_owner oid;
    object_owner_superuser boolean;
begin
    select c.relowner, r.rolname into strict native_owner, native_owner_name
      from pg_catalog.pg_class c
      join pg_catalog.pg_namespace n on n.oid = c.relnamespace
      join pg_catalog.pg_roles r on r.oid = c.relowner
     where n.nspname = metadata_schema
       and c.relname = 'table_info'
       and c.relkind = 'r'
       and c.relpersistence = 'p';

    select r.rolsuper into strict installer_superuser
      from pg_catalog.pg_roles r
     where r.rolname = current_user;
    if current_user <> native_owner_name and not installer_superuser then
        raise exception using errcode = '42501',
            message = 'text maintenance queue must be installed by the table_info owner or a superuser';
    end if;

    execute pg_catalog.format(
        'lock table %I.text_maintenance_queue in access exclusive mode',
        metadata_schema);
    select c.relowner, r.rolsuper into object_owner, object_owner_superuser
      from pg_catalog.pg_class c
      join pg_catalog.pg_namespace n on n.oid = c.relnamespace
      join pg_catalog.pg_roles r on r.oid = c.relowner
     where n.nspname = metadata_schema
       and c.relname = 'text_maintenance_queue'
       and c.relkind = 'r'
       and c.relpersistence = 'p';
    if not found then
        raise exception 'missing or invalid text maintenance queue %.%', metadata_schema, 'text_maintenance_queue';
    end if;
    if object_owner <> native_owner then
        if not (installer_superuser and object_owner_superuser) then
            raise exception using errcode = '42501',
                message = pg_catalog.format(
                    'untrusted owner for text maintenance queue %I.%I',
                    metadata_schema, 'text_maintenance_queue');
        end if;
        execute pg_catalog.format('alter table %I.text_maintenance_queue owner to %I',
                                  metadata_schema, native_owner_name);
    end if;
    if current_user <> native_owner_name then
        execute pg_catalog.format(
            'alter function %I.text_maintenance_queue_partition_drop_guard() owner to %I',
            metadata_schema, native_owner_name);
    end if;
end;
$text_maintenance_queue_owner$;
