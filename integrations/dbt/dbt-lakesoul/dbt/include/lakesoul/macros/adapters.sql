{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% macro lakesoul__generate_schema_name(custom_schema_name, node) -%}
  {%- set normalized = custom_schema_name | trim | lower if custom_schema_name is not none else none -%}
  {%- if normalized is not none and normalized not in ['public', 'dbt_test__audit'] -%}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter only supports schema \"public\"; got custom schema "
      ~ custom_schema_name ~ ". Remove custom schema configs and keep the target "
      ~ "schema set to public."
    ) }}
  {%- endif -%}
  {{ return('public') }}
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
  {%- if relation.schema is not none and relation.schema | lower != 'public' -%}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter only supports schema \"public\"; cannot create schema "
      ~ relation.schema ~ "."
    ) }}
  {%- endif -%}
{%- endmacro %}


{% macro lakesoul__drop_schema(relation) -%}
  {%- if relation.schema is not none and relation.schema | lower != 'public' -%}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter only supports schema \"public\"; cannot drop schema "
      ~ relation.schema ~ "."
    ) }}
  {%- endif -%}
{%- endmacro %}


{% macro lakesoul__list_schemas(database) -%}
  {%- if database -%}
    {{ adapter.verify_database(database) }}
  {%- endif -%}
  {% call statement('list_schemas', fetch_result=True, auto_begin=False) %}
    select 'public' as schema_name
  {% endcall %}
  {{ return(load_result('list_schemas').table) }}
{%- endmacro %}


{% macro lakesoul__check_schema_exists(information_schema, schema) -%}
  {%- if schema | lower != 'public' -%}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter only supports schema \"public\"; got schema " ~ schema ~ "."
    ) }}
  {%- endif -%}
  {% call statement('check_schema_exists', fetch_result=True, auto_begin=False) %}
    select 1 as count
  {% endcall %}
  {{ return(load_result('check_schema_exists').table) }}
{%- endmacro %}
