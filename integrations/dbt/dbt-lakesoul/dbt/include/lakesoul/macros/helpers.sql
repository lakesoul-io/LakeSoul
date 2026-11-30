{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% macro lakesoul_quoted_columns(columns) -%}
  {%- set quoted = [] -%}
  {%- for column in columns -%}
    {%- do quoted.append(adapter.quote(column['name'])) -%}
  {%- endfor -%}
  {{ return(quoted | join(', ')) }}
{%- endmacro %}


{% macro lakesoul_quoted_names(names) -%}
  {%- set quoted = [] -%}
  {%- for name in names -%}
    {%- do quoted.append(adapter.quote(name)) -%}
  {%- endfor -%}
  {{ return(quoted | join(', ')) }}
{%- endmacro %}


{% macro lakesoul_create_table_sql(relation, columns, primary_key=none) -%}
create table {{ relation }} (
  {%- for column in columns %}
  {{ adapter.quote(column['name']) }} {{ column['data_type'] }}{% if not loop.last or primary_key %},{% endif %}
  {%- endfor %}
  {%- if primary_key %}
  primary key ({{ lakesoul_quoted_names(primary_key) }})
  {%- endif %}
)
{%- endmacro %}


{% macro lakesoul_insert_select_sql(relation, columns, sql) -%}
insert into {{ relation }} (
  {{ lakesoul_quoted_columns(columns) }}
)
select
  {{ lakesoul_quoted_columns(columns) }}
from (
{{ sql }}
) as __dbt_lakesoul_source
{%- endmacro %}


{% macro lakesoul_upsert_select_sql(relation, columns, sql, primary_key) -%}
{%- set primary_names = [] -%}
{%- for name in primary_key -%}
  {%- do primary_names.append(name | lower) -%}
{%- endfor -%}
{%- set update_columns = [] -%}
{%- for column in columns -%}
  {%- if column['name'] | lower not in primary_names -%}
    {%- do update_columns.append(column) -%}
  {%- endif -%}
{%- endfor -%}
insert into {{ relation }} (
  {{ lakesoul_quoted_columns(columns) }}
)
select
  {{ lakesoul_quoted_columns(columns) }}
from (
{{ sql }}
) as __dbt_lakesoul_source
on conflict ({{ lakesoul_quoted_names(primary_key) }})
{%- if update_columns %}
do update set
  {%- for column in update_columns %}
  {{ adapter.quote(column['name']) }} = excluded.{{ adapter.quote(column['name']) }}{% if not loop.last %},{% endif %}
  {%- endfor %}
{%- else %}
do nothing
{%- endif %}
{%- endmacro %}


{% macro lakesoul_add_columns_sql(relation, columns) -%}
  {%- set statements = [] -%}
  {%- for column in columns -%}
    {%- do statements.append(
      'alter table ' ~ relation.render()
      ~ ' add column ' ~ adapter.quote(column['name'])
      ~ ' ' ~ column['data_type']
    ) -%}
  {%- endfor -%}
  {{ return(statements) }}
{%- endmacro %}


{% macro lakesoul_execute_sql_header() -%}
  {%- set sql_header = config.get('sql_header', none) -%}
  {%- if sql_header -%}
    {% call statement('sql_header', auto_begin=False) -%}
      {{ sql_header }}
    {%- endcall -%}
  {%- endif -%}
{%- endmacro %}


{% macro lakesoul_assert_no_contract() -%}
  {%- set contract_config = config.get('contract') -%}
  {%- if contract_config and contract_config.enforced -%}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter does not support enforced model contracts yet. "
      ~ "Remove `contract: {enforced: true}` from this model."
    ) }}
  {%- endif -%}
{%- endmacro %}
