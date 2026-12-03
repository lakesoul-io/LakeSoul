-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- PostgreSQL-only table schemas.
--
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
