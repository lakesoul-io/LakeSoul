-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- PostgreSQL front-end views.
--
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
