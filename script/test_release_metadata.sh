#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

baseline_tag="${LAKESOUL_MIGRATION_BASELINE:-v3.0.0}"
host="${PGHOST:-127.0.0.1}"
port="${PGPORT:-5432}"
user="${PGUSER:-lakesoul_test}"
suffix="${GITHUB_RUN_ID:-$$}_${GITHUB_RUN_ATTEMPT:-1}"
suffix="${suffix//[^a-zA-Z0-9_]/_}"
migration_db="lakesoul_migration_${suffix}"
fresh_db="lakesoul_fresh_${suffix}"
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

connection=(-h "$host" -p "$port" -U "$user")
cleanup() {
  dropdb "${connection[@]}" --if-exists "$migration_db" >/dev/null 2>&1 || true
  dropdb "${connection[@]}" --if-exists "$fresh_db" >/dev/null 2>&1 || true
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

psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$migration_db" -f "$work_dir/legacy.sql" >/dev/null
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$migration_db" -c \
  "insert into namespace(namespace, properties, comment) values ('release_migration', '{\"source\":\"$baseline_tag\"}', 'preserve me');" >/dev/null
"${migration_runner[@]}" migrate --database-url "$(database_url "$migration_db")"
"${migration_runner[@]}" migrate --database-url "$(database_url "$migration_db")"
psql "${connection[@]}" -v ON_ERROR_STOP=1 -d "$fresh_db" -f script/meta_init.sql >/dev/null
# This is intentionally a meta_init.sql-only test: assert the schema objects
# before the migration runner is ever pointed at this database.
assert_fresh_vector_gc_schema "$fresh_db"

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
# explicit owner-only registry revokes survive the broad role grants.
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

migrated_row="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select properties->>'source' || '|' || comment from namespace where namespace = 'release_migration';")"
test "$migrated_row" = "$baseline_tag|preserve me"
new_columns="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select count(*) from information_schema.columns where table_name = 'table_info' and column_name in ('table_schema_arrow_ipc', 'table_schema_arrow_ipc_json_hash');")"
test "$new_columns" = "2"
replica_identity="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select relreplident from pg_class where relname = 'data_commit_info';")"
test "$replica_identity" = "f"
migration_records="$(psql "${connection[@]}" -At -d "$migration_db" -c \
  "select count(*) from lakesoul_schema_migrations where version in (4000000, 4000001);")"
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
  "select count(*) from lakesoul_schema_migrations where version in (4000000, 4000001);")"
test "$restored_migration_records" = "2"

printf 'Metadata migration from %s and PostgreSQL backup recovery passed.\n' "$baseline_tag"
