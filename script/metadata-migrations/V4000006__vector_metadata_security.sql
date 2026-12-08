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
