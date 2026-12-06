{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% macro lakesoul__list_relations_without_caching(schema_relation) %}
  {%- if schema_relation.database -%}
    {{ adapter.verify_database(schema_relation.database) }}
  {%- endif -%}
  {% call statement('list_relations_without_caching', fetch_result=True, auto_begin=False) -%}
    select
      '{{ schema_relation.database }}' as database,
      c.relname as name,
      n.nspname as schema,
      case c.relkind
        when 'v' then 'view'
        when 'm' then 'materialized_view'
        else 'table'
      end as type
    from pg_catalog.pg_class c
    join pg_catalog.pg_namespace n on n.oid = c.relnamespace
    where lower(n.nspname) = lower('{{ schema_relation.schema }}')
      and c.relkind in ('r', 'p', 'v', 'm', 'f')
  {% endcall %}
  {{ return(load_result('list_relations_without_caching').table) }}
{% endmacro %}


{% macro lakesoul__get_catalog_relations(information_schema, relations) -%}
  {%- set database = information_schema.database -%}
  {%- if database -%}
    {{ adapter.verify_database(database) }}
  {%- endif -%}
  {%- call statement('catalog', fetch_result=True) -%}
    select
      '{{ database }}' as table_database,
      n.nspname as table_schema,
      c.relname as table_name,
      case when c.relkind = 'v' then 'VIEW' else 'BASE TABLE' end as table_type,
      pg_catalog.obj_description(c.oid, 'pg_class') as table_comment,
      a.attname as column_name,
      a.attnum as column_index,
      pg_catalog.format_type(a.atttypid, a.atttypmod) as column_type,
      pg_catalog.col_description(a.attrelid, a.attnum) as column_comment,
      current_user as table_owner
    from pg_catalog.pg_class c
    join pg_catalog.pg_namespace n on n.oid = c.relnamespace
    join pg_catalog.pg_attribute a on a.attrelid = c.oid
    where c.relkind in ('r', 'p', 'v', 'm', 'f')
      and a.attnum > 0
      and not a.attisdropped
      {%- if relations | length > 0 %}
      and (
        {%- for relation in relations -%}
          {%- if relation.identifier -%}
            (upper(n.nspname) = upper('{{ relation.schema }}')
             and upper(c.relname) = upper('{{ relation.identifier }}'))
          {%- else -%}
            upper(n.nspname) = upper('{{ relation.schema }}')
          {%- endif -%}
          {%- if not loop.last %} or {% endif -%}
        {%- endfor -%}
      )
      {%- else %}
      and false
      {%- endif %}
    order by n.nspname, c.relname, a.attnum
  {%- endcall -%}
  {{ return(load_result('catalog').table) }}
{%- endmacro %}


{% macro lakesoul__get_catalog(information_schema, schemas) -%}
  {%- set relations = [] -%}
  {%- for schema in schemas -%}
    {%- do relations.append({'schema': schema}) -%}
  {%- endfor -%}
  {{ return(lakesoul__get_catalog_relations(information_schema, relations)) }}
{%- endmacro %}


{% macro lakesoul__get_relations() -%}
  {% call statement('relations', fetch_result=True, auto_begin=False) -%}
    select
      null as dependent_schema,
      null as dependent_name,
      null as referenced_schema,
      null as referenced_name
    where false
  {% endcall %}
  {{ return(load_result('relations').table) }}
{%- endmacro %}


{% macro lakesoul__get_show_indexes_sql(relation) %}
  select
    null as name,
    null as method,
    null as "unique",
    null as column_names
  where false
{% endmacro %}
