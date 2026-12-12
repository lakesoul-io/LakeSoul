-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0
--
-- Vector-only forward object registry and non-resurrection fence.
--
-- Design notes (review before deployment; this file is not executed by the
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
-- * Every vector `index_commit` INSERT or UPDATE of `segments`/`shard_id`
--   takes the existing per-prefix transaction advisory lock
--   (`lakesoul:index:vector:{prefix}`, hashtextextended(..., 73409521) -- the
--   same lock identity used by index_read_lease/index_source), registers the
--   referenced filenames as LIVE rows with ON CONFLICT DO NOTHING, then
--   SELECT ... FOR SHARE locks every referenced row and fails closed unless
--   the visible live row count equals the distinct referenced filename count
--   and no row is retired.
--   - A retired row visible to the publisher fails immediately.
--   - A stale REPEATABLE READ snapshot makes FOR SHARE raise a serialization
--     failure for a row GC changed after the snapshot.
--   - ON CONFLICT DO NOTHING when the conflicting row is invisible to the
--     current snapshot can never be "fixed" by a negative lookup: the locked
--     row count is short and the publication fails closed, so an old binary
--     (or a stale publisher) cannot re-reference a tombstone.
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
    if new.segments is null or pg_catalog.jsonb_typeof(new.segments) <> 'array' then
        raise exception using errcode = '22023',
            message = 'vector GC registry: index_commit.segments must be a JSON array';
    end if;
    if exists (
        select 1
          from pg_catalog.jsonb_array_elements(new.segments) as elem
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
    ) then
        raise exception using errcode = '22023',
            message = 'vector GC registry: index_commit.segments contains an invalid object key';
    end if;
    select coalesce(
               pg_catalog.array_agg(distinct elem ->> 'filename'
                                    order by elem ->> 'filename'),
               array[]::text[])
      into referenced_names
      from pg_catalog.jsonb_array_elements(new.segments) as elem;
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
             before insert or update of segments, shard_id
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
