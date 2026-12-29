#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

baseline_tag="${LAKESOUL_MIGRATION_BASELINE:-v4.0.0}"
host="${PGHOST:-127.0.0.1}"
port="${PGPORT:-5432}"
user="${PGUSER:-lakesoul_test}"
suffix="${GITHUB_RUN_ID:-$$}_${GITHUB_RUN_ATTEMPT:-1}"
suffix="${suffix//[^a-zA-Z0-9_]/_}"
migration_db="lakesoul_migration_${suffix}"
fresh_db="lakesoul_fresh_${suffix}"
rbac_first_db="lakesoul_rbac_first_${suffix}"
migration_owner_db="lakesoul_migration_owner_${suffix}"
migration_owner="lakesoul_migration_owner_role_${suffix}"
work_dir="$(mktemp -d)"
python_command="${PYTHON:-python3}"
migration_runner=( "$python_command" script/metadata_migrate.py )

database_url() {
  printf 'postgresql://%s@%s:%s/%s' "$user" "$host" "$port" "$1"
}

assert_fresh_vector_gc_schema() {
  local database="$1"
  psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$database" >/dev/null <<'SQL'
DO $fresh_vector_gc$
DECLARE
    expected record;
BEGIN
    IF pg_catalog.to_regclass('public.vector_gc_object_registry') IS NULL THEN
        RAISE EXCEPTION 'fresh meta_init.sql is missing public.vector_gc_object_registry';
    END IF;

    IF (SELECT count(*)
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'public'
           AND p.proname IN (
               'vector_gc_commit_guard',
               'vector_gc_registry_guard',
               'vector_gc_lease_guard',
               'vector_gc_table_drop_guard',
               'vector_gc_partition_drop_guard')
           AND p.prokind = 'f'
           AND p.pronargs = 0
           AND p.prorettype = 'trigger'::pg_catalog.regtype
           AND p.prosecdef) <> 5 THEN
        RAISE EXCEPTION 'fresh meta_init.sql must install all five SECURITY DEFINER vector_gc_* trigger functions';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM (VALUES
              ('vector_gc_commit_guard'),
              ('vector_gc_registry_guard'),
              ('vector_gc_lease_guard'),
              ('vector_gc_table_drop_guard'),
              ('vector_gc_partition_drop_guard')
          ) AS expfn(function_name)
         WHERE NOT EXISTS (
             SELECT 1
               FROM pg_catalog.pg_proc p
               JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
              WHERE n.nspname = 'public'
                AND p.proname = expfn.function_name
                AND p.prokind = 'f'
                AND p.pronargs = 0
                AND p.prorettype = 'trigger'::pg_catalog.regtype
                AND p.prosecdef
         )
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql is missing one of the five expected vector_gc_* trigger functions';
    END IF;

    FOR expected IN
        SELECT * FROM (VALUES
            ('index_commit', 'vector_gc_register_commit_refs', 'vector_gc_commit_guard'),
            ('vector_gc_object_registry', 'vector_gc_registry_lifecycle', 'vector_gc_registry_guard'),
            ('index_lease', 'vector_gc_index_lease_fence', 'vector_gc_lease_guard'),
            ('table_info', 'vector_gc_table_drop_retire', 'vector_gc_table_drop_guard'),
            ('partition_info', 'vector_gc_partition_drop_retire', 'vector_gc_partition_drop_guard')
        ) AS t(relname, tgname, function_name)
    LOOP
        IF NOT EXISTS (
            SELECT 1
              FROM pg_catalog.pg_trigger t
              JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
             WHERE n.nspname = 'public'
               AND c.relname = expected.relname
               AND t.tgname = expected.tgname
               AND p.proname = expected.function_name
               AND NOT t.tgisinternal
        ) THEN
            RAISE EXCEPTION 'fresh meta_init.sql is missing trigger public.% on public.% or it has the wrong function',
                expected.tgname, expected.relname;
        END IF;
    END LOOP;

    IF (SELECT count(*)
          FROM pg_catalog.pg_trigger t
          JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'public'
           AND t.tgname IN (
               'vector_gc_register_commit_refs',
               'vector_gc_registry_lifecycle',
               'vector_gc_index_lease_fence',
               'vector_gc_table_drop_retire',
               'vector_gc_partition_drop_retire')
           AND NOT t.tgisinternal) <> 5 THEN
        RAISE EXCEPTION 'fresh meta_init.sql must install exactly the five expected vector GC triggers';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'public'
           AND p.proname = 'text_maintenance_queue_partition_drop_guard'
           AND p.prokind = 'f'
           AND p.pronargs = 0
           AND p.prorettype = 'trigger'::pg_catalog.regtype
           AND p.prosecdef
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql is missing the SECURITY DEFINER text queue partition-drop guard';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_trigger t
          JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
          JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
         WHERE n.nspname = 'public'
           AND c.relname = 'partition_info'
           AND t.tgname = 'text_maintenance_queue_partition_drop'
           AND p.proname = 'text_maintenance_queue_partition_drop_guard'
           AND NOT t.tgisinternal
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql is missing text_maintenance_queue_partition_drop on partition_info';
    END IF;

    -- Table/partition drops retire registry rows through these SECURITY DEFINER
    -- triggers, so tenant DDL never needs privileges on the owner-only registry.
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'public'
           AND p.proname = 'vector_gc_drop_matches'
           AND p.prokind = 'f'
           AND p.pronargs = 3
           AND NOT p.prosecdef
           AND pg_catalog.pg_get_functiondef(p.oid) LIKE '%_vector_index/%'
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql is missing the vector_gc_drop_matches helper';
    END IF;

    -- The publication guard must fence dropped prefixes, normalize packed
    -- byte-range references to their stored object name, and protect the
    -- mutation sidecar on mutation-only commits.
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'public'
           AND p.proname = 'vector_gc_commit_guard'
           AND pg_catalog.pg_get_functiondef(p.oid)
               LIKE '%publication targets a dropped vector index prefix%'
           AND pg_catalog.pg_get_functiondef(p.oid)
               LIKE '%split_part(elem ->> ''filename'', ''#'', 1)%'
           AND pg_catalog.pg_get_functiondef(p.oid)
               LIKE '%index_commit.mutation_head contains an invalid object key%'
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql vector_gc_commit_guard must fence dropped prefixes, normalize packed references, and protect mutation_head';
    END IF;

    -- The mutation registration trigger must fire on mutation_head updates as
    -- well as inserts, so mutation-only commits protect their sidecar.
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_trigger t
          JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'public'
           AND c.relname = 'index_commit'
           AND t.tgname = 'vector_gc_register_commit_refs'
           AND NOT t.tgisinternal
           AND pg_catalog.pg_get_triggerdef(t.oid)
               LIKE '%UPDATE OF segments, shard_id, mutation_head%'
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql vector_gc_register_commit_refs must fire on mutation_head updates';
    END IF;

    -- Protocol 3 is the only accepted source-proof protocol and carries CDC
    -- visibility evidence in its own column.
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_attribute a
          JOIN pg_catalog.pg_attrdef ad
            ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
         WHERE a.attrelid = 'public.index_source_snapshot'::pg_catalog.regclass
           AND a.attname = 'cdc_visibility_complete'
           AND NOT a.attisdropped
           AND a.atttypid = 'boolean'::pg_catalog.regtype
           AND a.attnotnull
           AND pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) = 'false'
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql index_source_snapshot.cdc_visibility_complete must be boolean not null default false';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint c
         WHERE c.conrelid = 'public.index_source_snapshot'::pg_catalog.regclass
           AND c.conname = 'index_source_snapshot_protocol_version_check'
           AND c.contype = 'c'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%protocol_version = 3%'
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql must accept only source proof protocol 3';
    END IF;

    -- TEXT_CATCHUP (0b10000) widens the maintenance action mask to 0..31.
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint c
         WHERE c.conrelid = 'public.maintenance_queue'::pg_catalog.regclass
           AND c.conname = 'maintenance_queue_action_mask_check'
           AND c.contype = 'c'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%requested_actions >= 0%'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%requested_actions <= 31%'
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql must allow maintenance action bits through TEXT_CATCHUP (0..31)';
    END IF;

    -- V4000006 installs these two owner-filtered SELECT policies. The registry
    -- itself is intentionally owner-only via ACLs and has no RLS policy.
    IF (SELECT count(*)
          FROM pg_catalog.pg_policy p
          JOIN pg_catalog.pg_class c ON c.oid = p.polrelid
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'public'
           AND p.polname = 'vector_metadata_read'
           AND p.polcmd = 'r'
           AND p.polroles = ARRAY[0::oid]
           AND p.polqual IS NOT NULL
           AND pg_catalog.obj_description(p.oid, 'pg_policy') = 'LakeSoul vector metadata security v1'
           AND c.relname IN ('index_source_snapshot', 'maintenance_queue')) <> 2 THEN
        RAISE EXCEPTION 'fresh meta_init.sql must install the two vector_metadata_read policies';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM (VALUES ('index_source_snapshot'), ('maintenance_queue')) AS exprel(relname)
          LEFT JOIN pg_catalog.pg_class c
            ON c.oid = pg_catalog.to_regclass('public.' || exprel.relname)
         WHERE c.oid IS NULL OR NOT c.relrowsecurity
    ) THEN
        RAISE EXCEPTION 'fresh meta_init.sql must enable RLS on index_source_snapshot and maintenance_queue';
    END IF;
END
$fresh_vector_gc$;
SQL
}

assert_legacy_vector_queue_schema() {
  local database="$1"
  psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$database" >/dev/null <<'SQL'
DO $legacy_vector_queue$
DECLARE
    pk_columns text[];
BEGIN
    IF pg_catalog.to_regclass('public.maintenance_queue') IS NULL THEN
        RAISE EXCEPTION 'public.maintenance_queue must remain available for vector workers';
    END IF;

    SELECT array_agg(a.attname::text ORDER BY k.ordinality)
      INTO pk_columns
      FROM pg_catalog.pg_constraint c
      CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ordinality)
      JOIN pg_catalog.pg_attribute a
        ON a.attrelid = c.conrelid AND a.attnum = k.attnum
     WHERE c.conrelid = 'public.maintenance_queue'::pg_catalog.regclass
       AND c.conname = 'maintenance_queue_pkey'
       AND c.contype = 'p';
    IF pk_columns IS DISTINCT FROM ARRAY['table_id', 'partition_desc'] THEN
        RAISE EXCEPTION 'maintenance_queue_pkey must remain (table_id, partition_desc), got %', pk_columns;
    END IF;

    IF EXISTS (
        SELECT 1
          FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = 'public.maintenance_queue'::pg_catalog.regclass
           AND a.attname = 'target'
           AND NOT a.attisdropped
    ) THEN
        RAISE EXCEPTION 'maintenance_queue must not gain a target column; text targets belong to text_maintenance_queue';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint c
         WHERE c.conrelid = 'public.maintenance_queue'::pg_catalog.regclass
           AND c.conname = 'maintenance_queue_target_check'
    ) THEN
        RAISE EXCEPTION 'maintenance_queue must not gain a target check constraint';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_indexes idx
         WHERE idx.schemaname = 'public'
           AND idx.tablename = 'maintenance_queue'
           AND idx.indexname = 'maintenance_queue_ready_index'
           AND idx.indexdef LIKE '%(priority DESC, next_run_at, table_id, partition_desc)%'
           AND idx.indexdef LIKE '%pending%'
           AND idx.indexdef LIKE '%backoff%'
    ) THEN
        RAISE EXCEPTION 'maintenance_queue_ready_index must keep its V4000001 shape';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_indexes idx
         WHERE idx.schemaname = 'public'
           AND idx.tablename = 'maintenance_queue'
           AND idx.indexname = 'maintenance_queue_expired_lease_index'
           AND idx.indexdef LIKE '%(lease_until, priority DESC, table_id, partition_desc)%'
           AND idx.indexdef LIKE '%running%'
    ) THEN
        RAISE EXCEPTION 'maintenance_queue_expired_lease_index must keep its V4000001 shape';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint c
         WHERE c.conrelid = 'public.maintenance_queue'::pg_catalog.regclass
           AND c.conname = 'maintenance_queue_action_mask_check'
           AND c.contype = 'c'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%requested_actions >= 0%'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%requested_actions <= 31%'
    ) THEN
        RAISE EXCEPTION 'maintenance_queue must keep its 0..31 action mask';
    END IF;
END
$legacy_vector_queue$;
SQL
}

assert_text_queue_schema() {
  local database="$1"
  psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$database" >/dev/null <<'SQL'
DO $text_maintenance_queue$
DECLARE
    pk_columns text[];
BEGIN
    IF pg_catalog.to_regclass('public.text_maintenance_queue') IS NULL THEN
        RAISE EXCEPTION 'missing public.text_maintenance_queue';
    END IF;

    IF (SELECT c.relkind
          FROM pg_catalog.pg_class c
         WHERE c.oid = 'public.text_maintenance_queue'::pg_catalog.regclass) IS DISTINCT FROM 'r' THEN
        RAISE EXCEPTION 'public.text_maintenance_queue must be a regular table';
    END IF;

    SELECT array_agg(a.attname::text ORDER BY k.ordinality)
      INTO pk_columns
      FROM pg_catalog.pg_constraint c
      CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ordinality)
      JOIN pg_catalog.pg_attribute a
        ON a.attrelid = c.conrelid AND a.attnum = k.attnum
     WHERE c.conrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
       AND c.conname = 'text_maintenance_queue_pkey'
       AND c.contype = 'p';
    IF pk_columns IS DISTINCT FROM ARRAY['table_id', 'partition_desc', 'target'] THEN
        RAISE EXCEPTION 'text_maintenance_queue_pkey must be (table_id, partition_desc, target), got %', pk_columns;
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND a.attname = 'target'
           AND a.atttypid = 'text'::pg_catalog.regtype
           AND a.attnotnull
           AND NOT a.attisdropped
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_attrdef d
                WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum
           )
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue.target must be required text without a default';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint c
         WHERE c.conrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND c.conname = 'text_maintenance_queue_target_check'
           AND c.contype = 'c'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%target ~~ ''text:%''%'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%length(target) > 5%'
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue.target must accept only text:<column> targets';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint c
         WHERE c.conrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND c.conname = 'text_maintenance_queue_action_mask_check'
           AND c.contype = 'c'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%requested_actions >= 0%'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%requested_actions <= 31%'
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue must allow maintenance action bits 0..31';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM (VALUES
              ('text_maintenance_queue_state_check'),
              ('text_maintenance_queue_version_order_check'),
              ('text_maintenance_queue_epoch_order_check'),
              ('text_maintenance_queue_attempts_check'),
              ('text_maintenance_queue_lease_token_check'),
              ('text_maintenance_queue_progress_object_check'),
              ('text_maintenance_queue_lease_state_check'),
              ('text_maintenance_queue_idle_fulfilled_check')
          ) AS expected(conname)
         WHERE NOT EXISTS (
             SELECT 1
               FROM pg_catalog.pg_constraint c
              WHERE c.conrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
                AND c.conname = expected.conname
                AND c.contype = 'c'
         )
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue is missing one of the shared maintenance state constraints';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint c
         WHERE c.conrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND c.conname = 'text_maintenance_queue_table_id_fkey'
           AND c.contype = 'f'
           AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%REFERENCES table_info(table_id) ON DELETE CASCADE%'
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue must cascade with table_info deletion';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_attribute a
          JOIN pg_catalog.pg_attrdef d
            ON d.adrelid = a.attrelid AND d.adnum = a.attnum
         WHERE a.attrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND a.attname = 'progress'
           AND a.atttypid = 'jsonb'::pg_catalog.regtype
           AND a.attnotnull
           AND pg_catalog.pg_get_expr(d.adbin, d.adrelid) = '''{"targets": {}}''::jsonb'
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue.progress must default to {"targets": {}}';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_indexes idx
         WHERE idx.schemaname = 'public'
           AND idx.tablename = 'text_maintenance_queue'
           AND idx.indexname = 'text_maintenance_queue_ready_index'
           AND idx.indexdef LIKE '%(priority DESC, next_run_at, table_id, partition_desc, target)%'
           AND idx.indexdef LIKE '%pending%'
           AND idx.indexdef LIKE '%backoff%'
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue_ready_index must cover ready per-target rows';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_indexes idx
         WHERE idx.schemaname = 'public'
           AND idx.tablename = 'text_maintenance_queue'
           AND idx.indexname = 'text_maintenance_queue_expired_lease_index'
           AND idx.indexdef LIKE '%(lease_until, priority DESC, table_id, partition_desc, target)%'
           AND idx.indexdef LIKE '%running%'
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue_expired_lease_index must cover expired per-target leases';
    END IF;

    IF pg_catalog.obj_description('public.text_maintenance_queue'::pg_catalog.regclass, 'pg_class')
       IS DISTINCT FROM
       'Durable per-column text maintenance work, isolated from the vector maintenance_queue for rolling compatibility' THEN
        RAISE EXCEPTION 'text_maintenance_queue table comment must document vector-queue isolation';
    END IF;

    IF (SELECT pg_catalog.col_description(a.attrelid, a.attnum)
          FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND a.attname = 'target'
           AND NOT a.attisdropped)
       IS DISTINCT FROM
       'Internal text queue isolation key: ''text:<column>''; one row per table partition and text column, isolated from the vector maintenance_queue for rolling compatibility' THEN
        RAISE EXCEPTION 'text_maintenance_queue.target comment must document text:<column> isolation';
    END IF;

    IF (SELECT pg_catalog.col_description(a.attrelid, a.attnum)
          FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND a.attname = 'lease_token'
           AND NOT a.attisdropped)
       IS DISTINCT FROM
       'Fence allocated from the shared maintenance_queue_lease_token_seq; never reset with queue rows' THEN
        RAISE EXCEPTION 'text_maintenance_queue.lease_token comment must document the shared sequence';
    END IF;

    IF pg_catalog.to_regclass('public.text_maintenance_queue_lease_token_seq') IS NOT NULL THEN
        RAISE EXCEPTION 'text_maintenance_queue must not create its own lease sequence';
    END IF;
    IF pg_catalog.to_regclass('public.maintenance_queue_lease_token_seq') IS NULL THEN
        RAISE EXCEPTION 'shared maintenance_queue_lease_token_seq is missing';
    END IF;
END
$text_maintenance_queue$;
SQL
}

assert_queue_rolling_behaviour() {
  local database="$1"
  psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$database" >/dev/null <<'SQL'
BEGIN;
INSERT INTO public.table_info (table_id, table_name, table_path)
VALUES ('queue_rolling_probe', 'queue_rolling_probe', '/tmp/queue-rolling-probe');

-- Old vector workers keep using the original conflict target. If the primary
-- key or target column ever changes on maintenance_queue, this must fail.
INSERT INTO public.maintenance_queue (table_id, partition_desc, requested_actions, state)
VALUES ('queue_rolling_probe', '-5', 2, 'pending');
INSERT INTO public.maintenance_queue (table_id, partition_desc, requested_actions, state, priority)
VALUES ('queue_rolling_probe', '-5', 4, 'pending', 7)
ON CONFLICT (table_id, partition_desc) DO UPDATE
SET requested_actions = maintenance_queue.requested_actions | EXCLUDED.requested_actions,
    priority = GREATEST(maintenance_queue.priority, EXCLUDED.priority),
    state = 'pending',
    updated_at = pg_catalog.clock_timestamp();

-- The text queue is independent: same table and partition, two column targets.
INSERT INTO public.text_maintenance_queue (table_id, partition_desc, target)
VALUES ('queue_rolling_probe', '-5', 'text:body');
INSERT INTO public.text_maintenance_queue
    (table_id, partition_desc, target, requested_actions, state, lease_owner, lease_until, lease_token)
VALUES
    ('queue_rolling_probe', '-5', 'text:title', 16, 'running', 'rolling-worker',
     pg_catalog.clock_timestamp() + interval '1 minute',
     pg_catalog.nextval('public.maintenance_queue_lease_token_seq')),
    ('queue_rolling_probe', '-5', 'text:body', 2, 'pending', null, null, 0)
ON CONFLICT (table_id, partition_desc, target) DO UPDATE
SET requested_actions = text_maintenance_queue.requested_actions | EXCLUDED.requested_actions,
    state = EXCLUDED.state,
    lease_owner = EXCLUDED.lease_owner,
    lease_until = EXCLUDED.lease_until,
    lease_token = EXCLUDED.lease_token,
    updated_at = pg_catalog.clock_timestamp();

DO $queue_rolling$
DECLARE
    legacy_rows integer;
    legacy_actions integer;
    legacy_priority integer;
    text_rows integer;
    body_actions integer;
    body_state text;
    title_token bigint;
    default_state text;
    default_progress jsonb;
BEGIN
    SELECT count(*), max(requested_actions), max(priority)
      INTO legacy_rows, legacy_actions, legacy_priority
      FROM public.maintenance_queue
     WHERE table_id = 'queue_rolling_probe' AND partition_desc = '-5';
    IF legacy_rows <> 1 OR legacy_actions <> 6 OR legacy_priority <> 7 THEN
        RAISE EXCEPTION 'old maintenance_queue ON CONFLICT (table_id, partition_desc) changed behavior: rows=%, actions=%, priority=%',
            legacy_rows, legacy_actions, legacy_priority;
    END IF;

    SELECT count(*)
      INTO text_rows
      FROM public.text_maintenance_queue
     WHERE table_id = 'queue_rolling_probe' AND partition_desc = '-5';
    IF text_rows <> 2 THEN
        RAISE EXCEPTION 'text_maintenance_queue must keep one row per (partition, target), got % rows', text_rows;
    END IF;

    SELECT requested_actions, state
      INTO body_actions, body_state
      FROM public.text_maintenance_queue
     WHERE table_id = 'queue_rolling_probe' AND partition_desc = '-5' AND target = 'text:body';
    IF body_actions <> 2 OR body_state <> 'pending' THEN
        RAISE EXCEPTION 'text queue ON CONFLICT (table_id, partition_desc, target) failed: actions=%, state=%',
            body_actions, body_state;
    END IF;

    SELECT lease_token
      INTO title_token
      FROM public.text_maintenance_queue
     WHERE table_id = 'queue_rolling_probe' AND partition_desc = '-5' AND target = 'text:title';
    IF title_token IS NULL OR title_token <= 0 THEN
        RAISE EXCEPTION 'text queue claim must use the shared maintenance_queue_lease_token_seq, got %', title_token;
    END IF;

    -- An untouched text row keeps the old queue defaults, including progress.
    INSERT INTO public.text_maintenance_queue (table_id, partition_desc, target)
    VALUES ('queue_rolling_probe', '-6', 'text:body');
    SELECT state, progress
      INTO default_state, default_progress
      FROM public.text_maintenance_queue
     WHERE table_id = 'queue_rolling_probe' AND partition_desc = '-6' AND target = 'text:body';
    IF default_state IS DISTINCT FROM 'idle'
       OR default_progress IS DISTINCT FROM '{"targets": {}}'::jsonb THEN
        RAISE EXCEPTION 'text queue defaults changed: state=%, progress=%', default_state, default_progress;
    END IF;

    -- Vector and malformed targets belong nowhere in the text queue.
    BEGIN
        INSERT INTO public.text_maintenance_queue (table_id, partition_desc, target)
        VALUES ('queue_rolling_probe', '-6', 'vector');
        RAISE EXCEPTION 'text_maintenance_queue accepted the vector target';
    EXCEPTION
        WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO public.text_maintenance_queue (table_id, partition_desc, target)
        VALUES ('queue_rolling_probe', '-6', 'text:');
        RAISE EXCEPTION 'text_maintenance_queue accepted an empty text target';
    EXCEPTION
        WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO public.text_maintenance_queue
            (table_id, partition_desc, target, requested_actions)
        VALUES ('queue_rolling_probe', '-6', 'text:extra', 32);
        RAISE EXCEPTION 'text_maintenance_queue accepted action bit 32';
    EXCEPTION
        WHEN check_violation THEN NULL;
    END;
    IF (SELECT count(*)
          FROM public.text_maintenance_queue
         WHERE table_id = 'queue_rolling_probe' AND partition_desc = '-6') <> 1 THEN
        RAISE EXCEPTION 'rejected text queue inserts left rows behind';
    END IF;
END
$queue_rolling$;
ROLLBACK;
SQL
}

connection=(-h "$host" -p "$port" -U "$user")
cleanup() {
  dropdb "${connection[@]}" --if-exists "$migration_db" >/dev/null 2>&1 || true
  dropdb "${connection[@]}" --if-exists "$fresh_db" >/dev/null 2>&1 || true
  dropdb "${connection[@]}" --if-exists "$rbac_first_db" >/dev/null 2>&1 || true
  dropdb "${connection[@]}" --if-exists "$migration_owner_db" >/dev/null 2>&1 || true
  psql "${connection[@]}" -d postgres -c \
    "drop role if exists \"$migration_owner\"" >/dev/null 2>&1 || true
  rm -rf "$work_dir"
}
trap cleanup EXIT

if ! git cat-file -e "$baseline_tag:script/meta_init.sql"; then
  echo "Metadata migration baseline $baseline_tag is unavailable" >&2
  exit 1
fi

git show "$baseline_tag:script/meta_init.sql" > "$work_dir/legacy.sql"
createdb "${connection[@]}" "$migration_db"
createdb "${connection[@]}" "$fresh_db"
createdb "${connection[@]}" "$migration_owner_db"

psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$migration_db" -f "$work_dir/legacy.sql" >/dev/null
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$migration_db" -c \
  "insert into namespace(namespace, properties, comment) values ('release_migration', '{\"source\":\"$baseline_tag\"}', 'preserve me');" >/dev/null
"${migration_runner[@]}" migrate --database-url "$(database_url "$migration_db")"
"${migration_runner[@]}" migrate --database-url "$(database_url "$migration_db")"

# A superuser migration can run while table_info belongs to a different
# application role.  Every vector/text metadata object created by the
# migration must end up owned by that application role, including the
# owner-only text queue.
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$migration_owner_db" \
  -f "$work_dir/legacy.sql" >/dev/null
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d postgres \
  -c "create role \"$migration_owner\" nologin nosuperuser nobypassrls" >/dev/null
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$migration_owner_db" \
  -c "alter table public.table_info owner to \"$migration_owner\"" >/dev/null
"${migration_runner[@]}" migrate \
  --database-url "$(database_url "$migration_owner_db")"
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$migration_owner_db" >/dev/null <<'SQL'
DO $migration_owner_transfer$
DECLARE
    native_owner oid;
    wrong_owner text;
BEGIN
    SELECT c.relowner INTO native_owner
      FROM pg_catalog.pg_class c
     WHERE c.oid = 'public.table_info'::pg_catalog.regclass;
    IF native_owner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) THEN
        RAISE EXCEPTION 'test setup left table_info owned by the migration role';
    END IF;

    IF (SELECT count(*)
          FROM pg_catalog.pg_class c
         WHERE c.oid IN (
             'public.index_source_snapshot'::pg_catalog.regclass,
             'public.maintenance_queue'::pg_catalog.regclass,
             'public.maintenance_queue_lease_token_seq'::pg_catalog.regclass,
             'public.text_maintenance_queue'::pg_catalog.regclass,
             'public.index_shard'::pg_catalog.regclass,
             'public.index_commit'::pg_catalog.regclass,
             'public.index_lease'::pg_catalog.regclass)) <> 7 THEN
        RAISE EXCEPTION 'migration did not create all owner-scoped metadata objects';
    END IF;

    SELECT pg_catalog.pg_get_userbyid(c.relowner) INTO wrong_owner
      FROM pg_catalog.pg_class c
     WHERE c.oid IN (
         'public.index_source_snapshot'::pg_catalog.regclass,
         'public.maintenance_queue'::pg_catalog.regclass,
         'public.maintenance_queue_lease_token_seq'::pg_catalog.regclass,
         'public.text_maintenance_queue'::pg_catalog.regclass,
         'public.index_shard'::pg_catalog.regclass,
         'public.index_commit'::pg_catalog.regclass,
         'public.index_lease'::pg_catalog.regclass)
       AND c.relowner <> native_owner
     LIMIT 1;
    IF wrong_owner IS NOT NULL THEN
        RAISE EXCEPTION 'migration left % owned by the migration role instead of table_info owner', wrong_owner;
    END IF;

    IF (SELECT c.relowner
          FROM pg_catalog.pg_class c
         WHERE c.oid = 'public.text_maintenance_queue'::pg_catalog.regclass)
       <> native_owner THEN
        RAISE EXCEPTION 'text_maintenance_queue was not transferred to the table_info owner';
    END IF;
END
$migration_owner_transfer$;
SQL

psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" -f script/meta_init.sql >/dev/null
# This is intentionally a meta_init.sql-only test: assert the schema objects
# before the migration runner is ever pointed at this database.
assert_fresh_vector_gc_schema "$fresh_db"

# V4000001 must be idempotent when it runs after meta_init.sql on a fresh
# database, including the consolidated text maintenance queue. Apply it twice
# inside a rolled-back transaction so this database remains meta_init-only for
# the schema diff against the migration path.
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" >/dev/null <<'SQL'
BEGIN;
\i script/metadata-migrations/V4000001__release_4_1_0.sql
\i script/metadata-migrations/V4000001__release_4_1_0.sql
ROLLBACK;
SQL

# Rolling compatibility: old vector workers keep using maintenance_queue's
# original key, while text workers get a separate per-column queue.
assert_legacy_vector_queue_schema "$fresh_db"
assert_legacy_vector_queue_schema "$migration_db"
assert_text_queue_schema "$fresh_db"
assert_text_queue_schema "$migration_db"
assert_queue_rolling_behaviour "$fresh_db"
assert_queue_rolling_behaviour "$migration_db"

# A mutation-only commit (empty segments) and a mutation_head update must both
# register/protect their sidecar in the owner-only GC registry; unsafe keys and
# retired tombstones must fail closed.
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" >/dev/null <<'SQL'
BEGIN;
INSERT INTO public.index_shard (kind, index_prefix)
VALUES ('vector', 'mutation-closure-probe');

INSERT INTO public.index_commit
    (shard_id, generation, version, header, segments, mutation_head, mutation_records)
SELECT shard_id, 1, 1, '\x00'::bytea, '[]'::jsonb,
       '_mutations/g00000001/first.delta', 1
  FROM public.index_shard
 WHERE kind = 'vector' AND index_prefix = 'mutation-closure-probe';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM public.vector_gc_object_registry
         WHERE index_prefix = 'mutation-closure-probe'
           AND filename = '_mutations/g00000001/first.delta'
    ) THEN
        RAISE EXCEPTION 'mutation-only commit did not register its mutation_head';
    END IF;
END
$$;

-- Updating mutation_head must register the new sidecar as well.
UPDATE public.index_commit
   SET mutation_head = '_mutations/g00000001/second.checkpoint',
       mutation_records = 2
 WHERE shard_id = (SELECT shard_id FROM public.index_shard
                    WHERE kind = 'vector' AND index_prefix = 'mutation-closure-probe')
   AND generation = 1 AND version = 1;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM public.vector_gc_object_registry
         WHERE index_prefix = 'mutation-closure-probe'
           AND filename = '_mutations/g00000001/second.checkpoint'
    ) THEN
        RAISE EXCEPTION 'mutation_head update did not register the new sidecar';
    END IF;
END
$$;

-- A commit referencing both a segment and a sidecar must register both.
INSERT INTO public.index_commit
    (shard_id, generation, version, header, segments, mutation_head, mutation_records)
SELECT shard_id, 1, 2, '\x00'::bytea,
       '[{"filename":"cluster_probe.seg"}]'::jsonb,
       '_mutations/g00000001/third.delta', 1
  FROM public.index_shard
 WHERE kind = 'vector' AND index_prefix = 'mutation-closure-probe';

DO $$
BEGIN
    IF (SELECT count(*) FROM public.vector_gc_object_registry
         WHERE index_prefix = 'mutation-closure-probe'
           AND filename IN ('cluster_probe.seg', '_mutations/g00000001/third.delta')) <> 2 THEN
        RAISE EXCEPTION 'segment and mutation_head references were not both registered';
    END IF;
END
$$;

-- A retired tombstone must reject any commit that references it again.
UPDATE public.vector_gc_object_registry
   SET retired_at = now(), delete_after = now()
 WHERE index_prefix = 'mutation-closure-probe'
   AND filename = '_mutations/g00000001/second.checkpoint';

DO $$
BEGIN
    BEGIN
        INSERT INTO public.index_commit
            (shard_id, generation, version, header, segments, mutation_head, mutation_records)
        SELECT shard_id, 1, 3, '\x00'::bytea, '[]'::jsonb,
               '_mutations/g00000001/second.checkpoint', 2
          FROM public.index_shard
         WHERE kind = 'vector' AND index_prefix = 'mutation-closure-probe';
        RAISE EXCEPTION 'retired mutation sidecar was resurrected';
    EXCEPTION
        WHEN SQLSTATE '55000' THEN NULL;
    END;
END
$$;

-- Unsafe relative keys must fail before registration.
DO $$
BEGIN
    BEGIN
        INSERT INTO public.index_commit
            (shard_id, generation, version, header, segments, mutation_head, mutation_records)
        SELECT shard_id, 1, 4, '\x00'::bytea, '[]'::jsonb,
               '../escape.delta', 1
          FROM public.index_shard
         WHERE kind = 'vector' AND index_prefix = 'mutation-closure-probe';
        RAISE EXCEPTION 'unsafe mutation_head was accepted';
    EXCEPTION
        WHEN SQLSTATE '22023' THEN NULL;
    END;
END
$$;

ROLLBACK;
SQL

schema_query="
select 'column|' || table_schema || '.' || table_name || '.' || column_name || '|' || data_type || '|' || is_nullable
from information_schema.columns
where table_schema in ('public', 'subscription', 'federation', 'job', 'ivm', 'pg', 'maintenance')
  and table_name <> 'lakesoul_schema_migrations'
order by table_schema, table_name, column_name;
select 'replica_identity|' || n.nspname || '.' || c.relname || '|' || c.relreplident::text
from pg_class c join pg_namespace n on n.oid = c.relnamespace
where n.nspname in ('public', 'subscription', 'federation', 'job', 'ivm', 'pg', 'maintenance')
  and c.relkind = 'r' and c.relname <> 'lakesoul_schema_migrations'
order by n.nspname, c.relname;
select 'function|' || n.nspname || '.' || p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')|' ||
       pg_get_userbyid(p.proowner) || '|' || coalesce(p.proacl::text, '<default>') || '|' ||
       coalesce(obj_description(p.oid, 'pg_proc'), '') || '|' ||
       encode(convert_to(pg_get_functiondef(p.oid), 'UTF8'), 'hex')
from pg_proc p join pg_namespace n on n.oid = p.pronamespace
where n.nspname in ('public', 'subscription', 'federation', 'job', 'ivm', 'pg', 'maintenance')
  and p.prokind in ('f', 'p')
order by n.nspname, p.proname, pg_get_function_identity_arguments(p.oid);
select 'trigger|' || n.nspname || '.' || c.relname || '.' || t.tgname || '|' ||
       pn.nspname || '.' || p.proname || '|' || t.tgenabled::text || '|' ||
       encode(convert_to(pg_get_triggerdef(t.oid), 'UTF8'), 'hex')
from pg_trigger t
join pg_class c on c.oid = t.tgrelid
join pg_namespace n on n.oid = c.relnamespace
join pg_proc p on p.oid = t.tgfoid
join pg_namespace pn on pn.oid = p.pronamespace
where n.nspname in ('public', 'subscription', 'federation', 'job', 'ivm', 'pg', 'maintenance')
  and c.relname <> 'lakesoul_schema_migrations'
  and not t.tgisinternal
order by n.nspname, c.relname, t.tgname;
select 'policy|' || n.nspname || '.' || c.relname || '.' || p.polname || '|' ||
       p.polcmd::text || '|' || p.polpermissive::text || '|' ||
       coalesce((select string_agg(case when roles.role_oid = 0::oid then 'PUBLIC' else r.rolname end, ',' order by case when roles.role_oid = 0::oid then 'PUBLIC' else r.rolname end)
                   from unnest(p.polroles) as roles(role_oid)
                   left join pg_roles r on r.oid = roles.role_oid), '') || '|' ||
       coalesce(pg_get_expr(p.polqual, p.polrelid), '') || '|' ||
       coalesce(pg_get_expr(p.polwithcheck, p.polrelid), '') || '|' ||
       coalesce(obj_description(p.oid, 'pg_policy'), '')
from pg_policy p
join pg_class c on c.oid = p.polrelid
join pg_namespace n on n.oid = c.relnamespace
where n.nspname in ('public', 'subscription', 'federation', 'job', 'ivm', 'pg', 'maintenance')
order by n.nspname, c.relname, p.polname;
select 'index|' || n.nspname || '.' || tbl.relname || '.' || idx.relname || '|' ||
       pg_get_userbyid(idx.relowner) || '|' || coalesce(idx.reloptions::text, '') || '|' ||
       encode(convert_to(pg_get_indexdef(idx.oid), 'UTF8'), 'hex')
from pg_class idx
join pg_namespace n on n.oid = idx.relnamespace
join pg_index i on i.indexrelid = idx.oid
join pg_class tbl on tbl.oid = i.indrelid
where n.nspname in ('public', 'subscription', 'federation', 'job', 'ivm', 'pg', 'maintenance')
  and idx.relkind in ('i', 'I')
  and tbl.relname <> 'lakesoul_schema_migrations'
order by n.nspname, tbl.relname, idx.relname;
select 'constraint|' || n.nspname || '.' || coalesce(c.relname, typ.typname) || '.' || con.conname || '|' ||
       con.contype::text || '|' || con.condeferrable::text || '|' || con.condeferred::text || '|' ||
       con.convalidated::text || '|' || con.connoinherit::text || '|' ||
       encode(convert_to(pg_get_constraintdef(con.oid, false), 'UTF8'), 'hex')
from pg_constraint con
join pg_namespace n on n.oid = con.connamespace
left join pg_class c on c.oid = con.conrelid
left join pg_type typ on typ.oid = con.contypid
where n.nspname in ('public', 'subscription', 'federation', 'job', 'ivm', 'pg', 'maintenance')
  and coalesce(c.relname, typ.typname) <> 'lakesoul_schema_migrations'
order by n.nspname, coalesce(c.relname, typ.typname), con.conname;
"
psql "${connection[@]}" -At -d "$migration_db" -c "$schema_query" > "$work_dir/migrated.schema"
psql "${connection[@]}" -At -d "$fresh_db" -c "$schema_query" > "$work_dir/fresh.schema"
diff -u "$work_dir/fresh.schema" "$work_dir/migrated.schema"

# Exercise the cleanup path with a real registry row: its row trigger rejects
# DELETE even for the owner, while the guarded owner-only TRUNCATE must clear it.
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" -c \
  "insert into public.vector_gc_object_registry(index_prefix, filename) values ('cleanup://test/', 'cleanup-sentinel');" >/dev/null
if psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" -c \
  "delete from public.vector_gc_object_registry where index_prefix = 'cleanup://test/' and filename = 'cleanup-sentinel';" >/dev/null 2>&1; then
  echo "Registry lifecycle trigger unexpectedly allowed DELETE" >&2
  exit 1
fi
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" -f script/meta_cleanup.sql >/dev/null
registry_rows="$(psql "${connection[@]}" -At -d "$fresh_db" -c \
  "select count(*) from public.vector_gc_object_registry;")"
test "$registry_rows" = "0"

# The standard init order applies tenant grants after schema setup. Ensure the
# explicit owner-only revokes for the vector GC registry and the internal text
# queue survive the broad role grants.
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" -f script/meta_rbac_init.sql >/dev/null
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" >/dev/null <<'SQL'
DO $registry_acl$
DECLARE
    role_name text;
    acl_row record;
BEGIN
    FOREACH role_name IN ARRAY ARRAY[
        'base_super_admin_role', 'base_admin_role', 'base_user_role'
    ] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = role_name) THEN
            RAISE EXCEPTION 'missing tenant metadata role %', role_name;
        END IF;
        IF has_table_privilege(role_name, 'public.vector_gc_object_registry', 'SELECT')
           OR has_table_privilege(role_name, 'public.vector_gc_object_registry', 'INSERT')
           OR has_table_privilege(role_name, 'public.vector_gc_object_registry', 'UPDATE')
           OR has_table_privilege(role_name, 'public.vector_gc_object_registry', 'DELETE')
           OR has_table_privilege(role_name, 'public.vector_gc_object_registry', 'TRUNCATE')
           OR has_table_privilege(role_name, 'public.vector_gc_object_registry', 'REFERENCES')
           OR has_table_privilege(role_name, 'public.vector_gc_object_registry', 'TRIGGER') THEN
            RAISE EXCEPTION 'tenant metadata role % has privileges on the vector GC registry', role_name;
        END IF;
    END LOOP;

    IF (SELECT pg_catalog.pg_get_userbyid(c.relowner)
          FROM pg_catalog.pg_class c
         WHERE c.oid = 'public.vector_gc_object_registry'::pg_catalog.regclass) IS DISTINCT FROM current_user THEN
        RAISE EXCEPTION 'the vector GC registry is not owned by current_user';
    END IF;

    IF has_table_privilege(current_user, 'public.vector_gc_object_registry', 'SELECT') IS NOT TRUE
       OR has_table_privilege(current_user, 'public.vector_gc_object_registry', 'TRUNCATE') IS NOT TRUE THEN
        RAISE EXCEPTION 'the registry owner lost access after tenant RBAC setup';
    END IF;

    FOR acl_row IN
        SELECT acl.grantee, acl.privilege_type
          FROM pg_catalog.pg_class c
          CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) acl
         WHERE c.oid = 'public.vector_gc_object_registry'::pg_catalog.regclass
           AND acl.grantee = 0
    LOOP
        RAISE EXCEPTION 'PUBLIC retains % on vector GC registry', acl_row.privilege_type;
    END LOOP;
END
$registry_acl$;
SQL

# The per-column text queue is an internal owner-only relation. It must keep
# the same protection as the vector GC registry while remaining usable by the
# metadata owner, and it reuses the shared lease-token sequence.
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" >/dev/null <<'SQL'
DO $text_queue_acl$
DECLARE
    role_name text;
    acl_row record;
BEGIN
    IF pg_catalog.to_regclass('public.text_maintenance_queue') IS NULL THEN
        RAISE EXCEPTION 'fresh meta_init.sql is missing public.text_maintenance_queue';
    END IF;

    -- Mirror VectorMetadataRelation::TextQueue: no non-owner role may hold
    -- write-like privileges on the internal text queue.
    IF EXISTS (
        SELECT 1
          FROM pg_catalog.pg_class native
          JOIN pg_catalog.pg_class derived ON derived.relowner = native.relowner
          CROSS JOIN LATERAL pg_catalog.aclexplode(derived.relacl) acl
         WHERE native.oid = 'public.table_info'::pg_catalog.regclass
           AND native.oid = 'table_info'::pg_catalog.regclass
           AND derived.oid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND derived.oid = 'text_maintenance_queue'::pg_catalog.regclass
           AND derived.relkind = 'r'
           AND derived.relpersistence = 'p'
           AND acl.grantee <> native.relowner
           AND acl.privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'TRIGGER', 'REFERENCES')
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue must be owner-only for writes after RBAC setup';
    END IF;

    FOREACH role_name IN ARRAY ARRAY[
        'base_super_admin_role', 'base_admin_role', 'base_user_role'
    ] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = role_name) THEN
            RAISE EXCEPTION 'missing tenant metadata role %', role_name;
        END IF;
        IF has_table_privilege(role_name, 'public.text_maintenance_queue', 'SELECT')
           OR has_table_privilege(role_name, 'public.text_maintenance_queue', 'INSERT')
           OR has_table_privilege(role_name, 'public.text_maintenance_queue', 'UPDATE')
           OR has_table_privilege(role_name, 'public.text_maintenance_queue', 'DELETE')
           OR has_table_privilege(role_name, 'public.text_maintenance_queue', 'TRUNCATE')
           OR has_table_privilege(role_name, 'public.text_maintenance_queue', 'REFERENCES')
           OR has_table_privilege(role_name, 'public.text_maintenance_queue', 'TRIGGER') THEN
            RAISE EXCEPTION 'tenant metadata role % has privileges on the internal text maintenance queue', role_name;
        END IF;
    END LOOP;

    IF (SELECT pg_catalog.pg_get_userbyid(c.relowner)
          FROM pg_catalog.pg_class c
         WHERE c.oid = 'public.text_maintenance_queue'::pg_catalog.regclass) IS DISTINCT FROM current_user THEN
        RAISE EXCEPTION 'text_maintenance_queue is not owned by current_user';
    END IF;

    IF has_table_privilege(current_user, 'public.text_maintenance_queue', 'SELECT') IS NOT TRUE
       OR has_table_privilege(current_user, 'public.text_maintenance_queue', 'INSERT') IS NOT TRUE
       OR has_table_privilege(current_user, 'public.text_maintenance_queue', 'UPDATE') IS NOT TRUE
       OR has_table_privilege(current_user, 'public.text_maintenance_queue', 'DELETE') IS NOT TRUE
       OR has_table_privilege(current_user, 'public.text_maintenance_queue', 'TRUNCATE') IS NOT TRUE THEN
        RAISE EXCEPTION 'the maintenance owner lost access to text_maintenance_queue after tenant RBAC setup';
    END IF;

    FOR acl_row IN
        SELECT acl.grantee, acl.privilege_type
          FROM pg_catalog.pg_class c
          CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) acl
         WHERE c.oid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND acl.grantee = 0
    LOOP
        RAISE EXCEPTION 'PUBLIC retains % on text_maintenance_queue', acl_row.privilege_type;
    END LOOP;

    -- The text queue reuses the shared fenced lease sequence, which must not
    -- carry ACL grants for untrusted roles.
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_class seq
          JOIN pg_catalog.pg_class native ON native.relowner = seq.relowner
         WHERE native.oid = 'public.table_info'::pg_catalog.regclass
           AND seq.oid = 'public.maintenance_queue_lease_token_seq'::pg_catalog.regclass
           AND seq.oid = 'maintenance_queue_lease_token_seq'::pg_catalog.regclass
           AND seq.relkind = 'S'
           AND seq.relpersistence = 'p'
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.aclexplode(seq.relacl) a
                 LEFT JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
                WHERE a.grantee <> native.relowner
                  AND NOT coalesce(r.rolsuper OR r.rolbypassrls, false)
           )
    ) THEN
        RAISE EXCEPTION 'maintenance_queue_lease_token_seq is missing or has untrusted ACL grants';
    END IF;
END
$text_queue_acl$;
SQL

# A tenant that can drop its own partition must not need DELETE on the
# owner-only text queue.  The partition-drop trigger removes the queue row in
# the same transaction, and a recreated partition cannot inherit the old
# watermark.
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" >/dev/null <<'SQL'
BEGIN;
INSERT INTO public.table_info (table_id, table_name, table_path, table_schema, properties, partitions, domain)
VALUES ('text_queue_drop_rbac', 'text_queue_drop_rbac', '/tmp/text_queue_drop_rbac', '', '{}', '', 'public');
INSERT INTO public.partition_info (table_id, partition_desc, version, commit_op, expression, domain)
VALUES ('text_queue_drop_rbac', 'p1', 1, 'InsertCommit', '', 'public');
INSERT INTO public.text_maintenance_queue (table_id, partition_desc, target)
VALUES ('text_queue_drop_rbac', 'p1', 'text:body');

SET LOCAL ROLE base_user_role;
DELETE FROM public.partition_info
 WHERE table_id = 'text_queue_drop_rbac' AND partition_desc = 'p1';
RESET ROLE;

DO $text_queue_drop_rbac$
BEGIN
    IF EXISTS (
        SELECT 1 FROM public.partition_info
         WHERE table_id = 'text_queue_drop_rbac' AND partition_desc = 'p1'
    ) THEN
        RAISE EXCEPTION 'tenant did not drop the partition';
    END IF;
    IF EXISTS (
        SELECT 1 FROM public.text_maintenance_queue
         WHERE table_id = 'text_queue_drop_rbac' AND partition_desc = 'p1'
    ) THEN
        RAISE EXCEPTION 'partition drop left the owner-only text queue row behind';
    END IF;
END
$text_queue_drop_rbac$;
ROLLBACK;
SQL

# RBAC-first ordering: meta_rbac_init.sql must tolerate the per-column text
# maintenance queue being absent (the conditional owner-only revoke is a no-op),
# and the 4.1 migration must then create the table owner-only because the
# blanket ALL TABLES grants already ran. Dropping the queue from a fresh 4.1
# schema reproduces that ordering without keeping a pre-release migration file.
createdb "${connection[@]}" "$rbac_first_db"
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$rbac_first_db" -f script/meta_init.sql >/dev/null
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$rbac_first_db" -c \
  "drop table public.text_maintenance_queue cascade;" >/dev/null
text_queue_absent="$(psql "${connection[@]}" -At -d "$rbac_first_db" -c \
  "select pg_catalog.to_regclass('public.text_maintenance_queue') is null;")"
test "$text_queue_absent" = "t"
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$rbac_first_db" -f script/meta_rbac_init.sql >/dev/null
text_queue_absent="$(psql "${connection[@]}" -At -d "$rbac_first_db" -c \
  "select pg_catalog.to_regclass('public.text_maintenance_queue') is null;")"
test "$text_queue_absent" = "t"
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$rbac_first_db" \
  -f script/metadata-migrations/V4000001__release_4_1_0.sql >/dev/null
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$rbac_first_db" >/dev/null <<'SQL'
DO $rbac_first_text_queue$
BEGIN
    IF pg_catalog.to_regclass('public.text_maintenance_queue') IS NULL THEN
        RAISE EXCEPTION 'V4000001 did not create text_maintenance_queue after RBAC-first setup';
    END IF;
    -- The table was created after meta_rbac_init's blanket grants, so no
    -- non-owner grant may exist on the RBAC-first path either.
    IF EXISTS (
        SELECT 1
          FROM pg_catalog.pg_class c
          CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) acl
         WHERE c.oid = 'public.text_maintenance_queue'::pg_catalog.regclass
           AND acl.grantee <> c.relowner
    ) THEN
        RAISE EXCEPTION 'text_maintenance_queue created after RBAC must remain owner-only';
    END IF;
END
$rbac_first_text_queue$;
SQL

migrated_row="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select properties->>'source' || '|' || comment from namespace where namespace = 'release_migration';")"
test "$migrated_row" = "$baseline_tag|preserve me"
new_columns="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select count(*) from information_schema.columns where table_name = 'table_info' and column_name in ('table_schema_arrow_ipc', 'table_schema_arrow_ipc_json_hash');")"
test "$new_columns" = "2"
replica_identity="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select relreplident from pg_class where relname = 'data_commit_info';")"
test "$replica_identity" = "f"
# While 4.1 is unreleased, V4000001 is the only post-4.0 migration file.
migration_records="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select count(*) from lakesoul_schema_migrations;")"
test "$migration_records" = "2"

cp -R script/metadata-migrations "$work_dir/changed-migrations"
printf '\n-- checksum regression\n' >> "$work_dir/changed-migrations/V4000000__core_4_0_0.sql"
if "${migration_runner[@]}" check \
  --database-url "$(database_url "$migration_db")" \
  --migrations-dir "$work_dir/changed-migrations" >/dev/null 2>&1; then
  echo "Modified applied migration unexpectedly passed checksum validation" >&2
  exit 1
fi
cp -R script/metadata-migrations "$work_dir/failing-migrations"
printf 'ALTER TABLE table_that_does_not_exist ADD COLUMN value text;\n' \
  > "$work_dir/failing-migrations/V9000000__intentional_failure.sql"
if "${migration_runner[@]}" migrate \
  --database-url "$(database_url "$migration_db")" \
  --migrations-dir "$work_dir/failing-migrations" >/dev/null 2>&1; then
  echo "Failed migration unexpectedly succeeded" >&2
  exit 1
fi
failed_migration_records="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select count(*) from lakesoul_schema_migrations where version = 9000000;")"
test "$failed_migration_records" = "0"

pg_dump "${connection[@]}" --format=custom --file="$work_dir/metadata.dump" "$migration_db"
dropdb "${connection[@]}" "$migration_db"
createdb "${connection[@]}" "$migration_db"
pg_restore "${connection[@]}" --exit-on-error --dbname="$migration_db" "$work_dir/metadata.dump"
restored_row="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select properties->>'source' || '|' || comment from namespace where namespace = 'release_migration';")"
test "$restored_row" = "$baseline_tag|preserve me"
"${migration_runner[@]}" check --database-url "$(database_url "$migration_db")"
restored_migration_records="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select count(*) from lakesoul_schema_migrations;")"
test "$restored_migration_records" = "2"

printf 'Metadata migration from %s and PostgreSQL backup recovery passed.\n' "$baseline_tag"
