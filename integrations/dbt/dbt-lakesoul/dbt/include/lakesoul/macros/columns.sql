{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{#
  information_schema.columns in the LakeSoul endpoint describes the physical
  Arrow type (Int64, Utf8, ...), not the PostgreSQL type.  dbt uses this macro
  both for schema-change detection and for docs, so read pg_attribute and let
  format_type render the PostgreSQL spelling instead.
#}
{% macro lakesoul__get_columns_in_relation(relation) -%}
  {% call statement('get_columns_in_relation', fetch_result=True, auto_begin=False) %}
    select
      a.attname as column_name,
      pg_catalog.format_type(a.atttypid, a.atttypmod) as data_type,
      null::integer as character_maximum_length,
      null::integer as numeric_precision,
      null::integer as numeric_scale
    from pg_catalog.pg_attribute a
    join pg_catalog.pg_class c on c.oid = a.attrelid
    join pg_catalog.pg_namespace n on n.oid = c.relnamespace
    where
      {% if relation.schema %}
        lower(n.nspname) = lower('{{ relation.schema }}')
      {% else %}
        (n.nspname = 'pg_temp' or n.nspname like 'pg_temp_%')
      {% endif %}
      and c.relname = '{{ relation.identifier }}'
      and a.attnum > 0
      and not a.attisdropped
    order by a.attnum
  {% endcall %}
  {% set table = load_result('get_columns_in_relation').table %}
  {{ return(sql_convert_columns_in_relation(table)) }}
{% endmacro %}
