-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- Registry of PostgreSQL-only schemas.
--
-- A schema normally exists because it contains a table or view, but dbt and
-- dlt create an empty schema first and may then use another connection. Store
-- the name so every new connection sees the empty schema before its first
-- object exists and so DROP SCHEMA can remove an empty schema.
create schema if not exists pg;

create table if not exists pg.schemas
(
    schema_namespace text not null references namespace (namespace) on delete cascade,
    schema_name      text not null,
    created_at       timestamptz not null default now(),
    primary key (schema_namespace, schema_name)
);

-- Backfill schemas that already own a table or view. `public` is implicit and
-- stays out of the registry.
insert into pg.schemas (schema_namespace, schema_name)
select distinct ti.table_namespace, ti.pg_schema
from table_info ti
join namespace n on n.namespace = ti.table_namespace
where ti.pg_schema <> 'public'
union
select distinct v.view_namespace, v.view_schema
from pg.views v
join namespace n on n.namespace = v.view_namespace
where v.view_schema <> 'public'
on conflict do nothing;
