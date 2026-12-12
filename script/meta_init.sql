-- SPDX-FileCopyrightText: 2023 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- Complete metadata schema for a new LakeSoul deployment. Existing
-- deployments apply script/metadata-migrations/ instead of recreating the
-- database; the ACL data migration (pre-ACL tables -> same-domain rw) lives in
-- script/migrate_acl.sql. Keep this file in sync with the release migration;
-- server code must not create metadata tables at runtime.

create table if not exists namespace
(
    namespace  text,
    properties json,
    comment    text,
    domain     text default 'public',
    creator    text default current_user,
    primary key (namespace)
);

insert into namespace(namespace, properties, comment) values ('default', '{}', '')
ON CONFLICT DO NOTHING;

create table if not exists table_info
(
    table_id        text,
    table_namespace text default 'default',
    table_name      text,
    table_path      text,
    table_schema    text,
    table_schema_arrow_ipc bytea,
    table_schema_arrow_ipc_json_hash text,
    properties      json,
    partitions      text,
    domain          text default 'public',
    creator         text default current_user,
    pg_schema       text not null default 'public',
    primary key (table_id)
);
ALTER TABLE table_info ADD COLUMN IF NOT EXISTS table_schema_arrow_ipc bytea;
ALTER TABLE table_info ADD COLUMN IF NOT EXISTS table_schema_arrow_ipc_json_hash text;
ALTER TABLE table_info ADD COLUMN IF NOT EXISTS pg_schema text not null default 'public';
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_info_name_index ON table_info (table_namespace, table_name);
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS table_info_schema_name_index ON table_info (table_namespace, pg_schema, table_name) WHERE table_name <> '';
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_info_path_index ON table_info (table_path);

create table if not exists table_name_id
(
    table_name      text,
    table_id        text,
    table_namespace text default 'default',
    domain          text default 'public',
    primary key (table_name, table_namespace)
);
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_name_id_id_index ON table_name_id (table_id);

create table if not exists table_path_id
(
    table_path      text,
    table_id        text,
    table_namespace text default 'default',
    domain          text default 'public',
    primary key (table_path)
);
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_path_id_id_index ON table_path_id (table_id);

-- Table/namespace ACL. `grantee_kind = 'domain'` with `grantee = '*'` is the
-- "every user of the table's own domain" grant used by the migration that
-- keeps pre-ACL tables writable. `privilege` is ro/rw/none; `none` is an
-- explicit deny for users who would otherwise inherit a domain/public default.
create table if not exists table_acl
(
    table_id       text not null references table_info (table_id) on delete cascade,
    grantee_domain text not null,
    grantee_kind   text not null,
    grantee        text not null,
    privilege      text not null,
    -- `WITH GRANT OPTION` on the table-level grant. SELECT and write
    -- privileges are tracked separately because `GRANT SELECT, INSERT ...
    -- WITH GRANT OPTION` grants the option on both while a later `GRANT ALL`
    -- without the option only adds the missing privilege.
    select_grant_option boolean not null default false,
    write_grant_option  boolean not null default false,
    granted_by     text not null,
    updated_at     timestamptz not null default now(),
    primary key (table_id, grantee_domain, grantee_kind, grantee),
    constraint table_acl_privilege_check check (privilege in ('ro', 'rw', 'none')),
    constraint table_acl_grantee_kind_check check (grantee_kind in ('user', 'group', 'domain'))
);
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_acl_grantee_index
    ON table_acl (grantee_domain, grantee_kind, grantee, privilege, table_id);
ALTER TABLE table_acl ADD COLUMN IF NOT EXISTS select_grant_option boolean not null default false;
ALTER TABLE table_acl ADD COLUMN IF NOT EXISTS write_grant_option boolean not null default false;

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
CREATE INDEX CONCURRENTLY IF NOT EXISTS namespace_acl_grantee_index
    ON namespace_acl (grantee_domain, grantee_kind, grantee, privilege, namespace);

create table if not exists domain_admin
(
    domain    text not null,
    user_name text not null,
    primary key (domain, user_name)
);
CREATE INDEX CONCURRENTLY IF NOT EXISTS domain_admin_user_index ON domain_admin (user_name, domain);

-- Row-level security (RLS) metadata. A table without a row here has RLS
-- disabled, which keeps every pre-RLS table readable and writable as before.
-- `enabled` is PostgreSQL's relrowsecurity; `forced` is relforcerowsecurity
-- and makes the table owner subject to the policies too.
create table if not exists table_rls
(
    table_id   text primary key references table_info (table_id) on delete cascade,
    enabled    boolean not null default false,
    forced     boolean not null default false,
    updated_by text not null,
    updated_at timestamptz not null default now()
);

-- PostgreSQL-compatible row policies. `roles` is empty for PUBLIC and
-- otherwise holds `user`, `domain.user` or `public` entries. `using_expr`
-- filters SELECT/UPDATE/DELETE rows; `check_expr` validates INSERT/UPDATE
-- new rows. Both are SQL expressions over the table's own columns.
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

-- Column-level grants. The existing table-level `ro`/`rw` grant still covers
-- every column; these rows add per-column SELECT/INSERT/UPDATE privileges for
-- users whose table-level grant does not cover the command. DELETE and
-- TRUNCATE have no column form, matching PostgreSQL.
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
create index if not exists table_column_acl_grantee_index
    on table_column_acl (grantee_domain, grantee_kind, grantee, table_id);
create index if not exists table_column_acl_table_index
    on table_column_acl (table_id);
alter table table_column_acl
    add column if not exists grant_option boolean not null default false;
alter table table_column_acl
    drop constraint if exists table_column_acl_grantee_kind_check;
alter table table_column_acl
    add constraint table_column_acl_grantee_kind_check
        check (grantee_kind in ('user', 'group', 'domain'));

-- Domain registry and the pg-wire user directory. Domains remain created by
-- script/meta_rbac_add_domain.sql; the tables let a domain administrator
-- create users without inventing a SQL CREATE DOMAIN statement.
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
CREATE INDEX CONCURRENTLY IF NOT EXISTS domain_user_user_index
    ON domain_user (user_name, domain);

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

DO
$$
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'data_file_op') THEN
            create type data_file_op as
            (
                path            text,
                file_op         text,
                size            bigint,
                file_exist_cols text
            );
        END IF;
    END
$$;

create table if not exists data_commit_info
(
    table_id       text,
    partition_desc text,
    commit_id      UUID,
    file_ops       data_file_op[],
    commit_op      text,
    committed      boolean default 'false',
    timestamp      bigint,
    domain         text default 'public',
    primary key (table_id, partition_desc, commit_id),
    constraint data_commit_info_table_id_fkey
        foreign key (table_id) references table_info (table_id) on delete cascade
);
CREATE INDEX CONCURRENTLY IF NOT EXISTS data_commit_info_commit_id ON data_commit_info (commit_id);
ALTER TABLE data_commit_info REPLICA IDENTITY FULL;

create table if not exists partition_info
(
    table_id       text,
    partition_desc text,
    version        int,
    commit_op      text,
    timestamp      bigint DEFAULT (date_part('epoch'::text, now()) * (1000)::double precision),
    snapshot       UUID[],
    expression     text,
    domain         text default 'public',
    primary key (table_id, partition_desc, version)
);
CREATE INDEX CONCURRENTLY IF NOT EXISTS partition_info_timestamp ON partition_info (timestamp);
CREATE INDEX CONCURRENTLY IF NOT EXISTS partition_info_desc_gin_tsvector_index ON partition_info USING GIN (to_tsvector('english', partition_desc));

CREATE OR REPLACE FUNCTION partition_insert() RETURNS TRIGGER AS
$$
DECLARE
    rs_version         integer;
    rs_table_path      text;
    rs_table_namespace text;
BEGIN
    if NEW.commit_op <> 'CompactionCommit' then
        select version
        INTO rs_version
        from partition_info
        where table_id = NEW.table_id
          and partition_desc = NEW.partition_desc
          and version != NEW.version
          and commit_op = 'CompactionCommit'
        order by version desc
        limit 1;
        if rs_version >= 0 then
            if NEW.version - rs_version >= 10 then
                select table_path, table_namespace
                into rs_table_path, rs_table_namespace
                from table_info
                where table_id = NEW.table_id;
                perform pg_notify('lakesoul_compaction_notify',
                                  concat('{"table_path":"', rs_table_path, '","table_partition_desc":"',
                                         NEW.partition_desc, '","table_namespace":"', rs_table_namespace, '"}'));
            end if;
        else
            if NEW.version >= 10 then
                select table_path, table_namespace
                into rs_table_path, rs_table_namespace
                from table_info
                where table_id = NEW.table_id;
                perform pg_notify('lakesoul_compaction_notify',
                                  concat('{"table_path":"', rs_table_path, '","table_partition_desc":"',
                                         NEW.partition_desc, '","table_namespace":"', rs_table_namespace, '"}'));
            end if;
        end if;
        RETURN NULL;
    end if;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS partition_table_change ON partition_info;
CREATE TRIGGER partition_table_change
    AFTER INSERT
    ON partition_info
    FOR EACH ROW
EXECUTE PROCEDURE partition_insert();

create table if not exists global_config
(
    key  text,
    value text,
    primary key (key)
);

create table if not exists discard_compressed_file_info
(
    file_path text,
    table_path text,
    partition_desc text,
    timestamp bigint DEFAULT (date_part('epoch'::text, now()) * (1000)::double precision),
    t_date date,
    PRIMARY KEY (file_path)
);

-- Index control plane: the index data (segments/splits) lives in object
-- storage; these tables track the current commit per shard (scoped by the
-- index kind), the files it references, and the leases held by readers
-- while they load.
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
    mutation_head text,
    mutation_records integer   not null default 0,
    created_at    timestamptz not null default now(),
    superseded_at timestamptz,
    unique (shard_id, generation, version)
);

alter table index_commit add column if not exists mutation_head text;
alter table index_commit add column if not exists mutation_records integer not null default 0;
-- Vector commits record their shard-level data-file coverage once here instead of
-- repeating the list inside every segment descriptor. NULL keeps the legacy
-- per-segment behaviour for commits (and index kinds) that never populate it.
alter table index_commit add column if not exists covered_files jsonb;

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

-- Table-level snapshots and tags. A snapshot freezes the version and commit
-- ids of every partition; a tag keeps a snapshot alive so the Flink clean job
-- must not delete its files or metadata. `pinned` on data_commit_info and
-- partition_info is the materialized filter the clean job reads.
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
    domain      text not null default 'public',
    creator     text not null default current_user,
    created_at  bigint not null,
    updated_at  bigint not null
);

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

create index if not exists job_queries_state_idx
    on job.queries (state, created_at);

create index if not exists job_queries_user_idx
    on job.queries (user_name, created_at desc);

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
-- PostgreSQL front-end views
-- ---------------------------------------------------------------------------
-- Views are metadata-only objects resolved by the PostgreSQL wire endpoint;
-- they are not LakeSoul tables and do not appear in Spark/Flink catalogs.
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

-- PostgreSQL-only schema registry. A schema is visible to every connection as
-- soon as it is created, even before its first table or view exists. `public`
-- is implicit and is not stored here.
create table if not exists pg.schemas
(
    schema_namespace text not null references namespace (namespace) on delete cascade,
    schema_name      text not null,
    creator          text not null default '',
    domain           text not null default 'public',
    created_at       timestamptz not null default now(),
    primary key (schema_namespace, schema_name)
);
-- Optional derived vector-index maintenance metadata.
-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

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
    protocol_version         integer not null check (protocol_version in (1, 2)),
    -- No default: only a trusted row-visibility-aware publisher can assert this.
    visibility_complete      boolean not null,
    proof                    jsonb not null check (jsonb_typeof(proof) = 'object'),
    table_guard              bytea
);

-- Old proofs without a guard stay ineligible until republished and validated.
alter table index_source_snapshot add column if not exists table_guard bytea;

create index if not exists index_source_snapshot_source_index
    on index_source_snapshot (table_id, partition_desc, source_partition_version, index_epoch);

-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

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
        check (requested_actions between 0 and 15),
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
comment on sequence maintenance_queue_lease_token_seq is
    'Global noncycling claim fence; never restart when queue rows are deleted or recreated';
comment on column maintenance_queue.desired_source_version is
    'Monotonic within one partition lifetime; fenced drop/restore resets the queue row';

-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- This upgrade changes only the optional vector source-proof table.
-- V2 publishers refuse suffix-only visibility for unknown/partial column files.
-- Old V1 rows remain stored for compatibility but V2 readers treat them as
-- unproved until an independent vector rebuild republishes current evidence.
alter table index_source_snapshot
    drop constraint if exists index_source_snapshot_protocol_version_check;
alter table index_source_snapshot
    add constraint index_source_snapshot_protocol_version_check
    check (protocol_version in (1, 2));

-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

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
                'update %I.index_source_snapshot set visibility_complete = false,
                    proof = pg_catalog.jsonb_set(proof, ''{visibility_complete}'', ''false''::jsonb)
                 where visibility_complete or proof->''visibility_complete'' is distinct from ''false''::jsonb',
                metadata_schema);
        else
            execute pg_catalog.format(
                'select exists (select 1 from %I.maintenance_queue where requested_actions & 9 <> 0)',
                metadata_schema) into has_nonvector_work;
            if has_nonvector_work then
                raise exception using errcode = '55000',
                    message = 'pre-security maintenance queue contains non-vector work; the metadata owner must review and resolve those rows before migrating';
            end if;
            -- Reconciliation reconstructs vector requests from current metadata.
            execute pg_catalog.format('delete from %I.maintenance_queue where requested_actions & 9 = 0',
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
