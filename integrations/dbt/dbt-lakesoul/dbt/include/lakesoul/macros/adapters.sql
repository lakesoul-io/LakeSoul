{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% macro lakesoul__generate_schema_name(custom_schema_name, node) -%}
  {%- set default_schema = target.schema -%}
  {%- if custom_schema_name is none -%}
    {{ return(default_schema) }}
  {%- else -%}
    {#- dbt's default convention: <target schema>_<custom schema>. #}
    {{ return(default_schema ~ '_' ~ (custom_schema_name | trim)) }}
  {%- endif -%}
{%- endmacro %}


{% macro lakesoul__generate_database_name(custom_database_name=none, node=none) -%}
  {%- set default_database = target.database -%}
  {%- if custom_database_name is none or custom_database_name == default_database -%}
    {{ return(default_database) }}
  {%- endif -%}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support cross-database models: a connection "
    ~ "serves one LakeSoul namespace. Got database " ~ custom_database_name
    ~ " while the profile database is " ~ default_database ~ "."
  ) }}
{%- endmacro %}


{% macro lakesoul__create_schema(relation) -%}
  {%- if relation.database -%}
    {{ adapter.verify_database(relation.database) }}
  {%- endif -%}
  {%- call statement('create_schema') -%}
    create schema if not exists {{ relation.without_identifier().include(database=False) }}
  {%- endcall -%}
{%- endmacro %}


{% macro lakesoul__drop_schema(relation) -%}
  {%- if relation.database -%}
    {{ adapter.verify_database(relation.database) }}
  {%- endif -%}
  {%- if relation.schema is none or relation.schema | lower != 'public' -%}
    {%- call statement('drop_schema') -%}
      drop schema if exists {{ relation.without_identifier().include(database=False) }} cascade
    {%- endcall -%}
  {%- endif -%}
{%- endmacro %}


{% macro lakesoul__list_schemas(database) -%}
  {%- if database -%}
    {{ adapter.verify_database(database) }}
  {%- endif -%}
  {% call statement('list_schemas', fetch_result=True, auto_begin=False) %}
    select nspname as schema_name
    from pg_catalog.pg_namespace
    where nspname not in ('pg_catalog', 'information_schema', 'pg_temp')
      and nspname not like 'pg_toast%'
    order by nspname
  {% endcall %}
  {{ return(load_result('list_schemas').table) }}
{%- endmacro %}


{% macro lakesoul__check_schema_exists(information_schema, schema) -%}
  {%- if information_schema.database -%}
    {{ adapter.verify_database(information_schema.database) }}
  {%- endif -%}
  {% call statement('check_schema_exists', fetch_result=True, auto_begin=False) %}
    select count(*) as count
    from pg_catalog.pg_namespace
    where nspname = '{{ schema }}'
  {% endcall %}
  {{ return(load_result('check_schema_exists').table) }}
{%- endmacro %}
