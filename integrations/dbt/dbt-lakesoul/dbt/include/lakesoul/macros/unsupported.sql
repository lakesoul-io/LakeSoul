{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% macro lakesoul__persist_docs(relation, model, for_relation, for_columns) %}
  {# LakeSoul stores table comments in table_info.properties.comment and
     column comments in the Arrow field metadata (spark_comment), so dbt
     docs persist across PostgreSQL, Spark and Flink. Execute one COMMENT
     per statement: the endpoint refuses mixed DDL batches. #}
  {% if for_relation and config.persist_relation_docs() and model.description %}
    {% call statement('persist_relation_comment') %}
      comment on table {{ relation }} is '{{ model.description | replace("'", "''") }}'
    {% endcall %}
  {% endif %}
  {% if for_columns and config.persist_column_docs() and model.columns %}
    {% set existing_columns = adapter.get_columns_in_relation(relation) | map(attribute="name") | list %}
    {% set existing_lower = existing_columns | map('lower') | list %}
    {% for column_name, column in model.columns.items() %}
      {% set description = column.get('description') %}
      {% if description is not none and (column_name | lower) in existing_lower %}
        {% call statement('persist_column_comment_' ~ loop.index) %}
          comment on column {{ relation }}.{{ adapter.quote(column_name) }} is '{{ description | replace("'", "''") }}'
        {% endcall %}
      {% endif %}
    {% endfor %}
  {% endif %}
{% endmacro %}


{# LakeSoul drops and recreates relations, so grants never carry over
   (the same reason dbt-postgres sets copy_grants=False). Grants are
   therefore issued directly without a show/diff/revoke pass, and each
   GRANT runs outside the model transaction because the endpoint refuses
   GRANT inside a transaction block. The model is committed first, so a
   failed grant does not roll the model back (the same tradeoff as the
   incremental upsert path). #}
{% macro lakesoul__copy_grants() %}
    {{ return(False) }}
{% endmacro %}


{% macro lakesoul__apply_grants(relation, grant_config, should_revoke=True) %}
  {% if grant_config %}
    {% do adapter.commit_if_open() %}
    {% set dcl_statement_list = get_dcl_statement_list(relation, grant_config, get_grant_sql) %}
    {% if dcl_statement_list %}
      {% do call_dcl_statements(dcl_statement_list) %}
      {# Reopen a transaction for the caller: materializations end with
         COMMIT and persist_docs/hooks still run afterwards. A plain
         statement with auto_begin opens one through dbt's own tracking
         (adapter.begin is not exposed to Jinja). #}
      {% call statement('grants_txn_open') %}
        select 1
      {% endcall %}
    {% endif %}
  {% endif %}
{% endmacro %}


{% macro lakesoul__call_dcl_statements(dcl_statement_list) %}
    {# One statement per call: the endpoint refuses mixed DDL batches,
       and GRANT must run outside a transaction (auto_begin=False). #}
    {% for dcl_statement in dcl_statement_list %}
      {% call statement('grant_' ~ loop.index, auto_begin=False) %}
          {{ dcl_statement }};
      {% endcall %}
    {% endfor %}
{% endmacro %}


{% macro lakesoul__rename_relation(from_relation, to_relation) %}
  {% if from_relation.type == 'table' %}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter does not support ALTER TABLE ... RENAME for tables. "
      "Drop and recreate the table instead."
    ) }}
  {% else %}
    {% call statement('rename_relation') -%}
      alter table {{ from_relation }} rename to {{ to_relation.identifier }}
    {%- endcall %}
  {% endif %}
{% endmacro %}


{% macro lakesoul__create_view_as(relation, sql) %}
  {%- do lakesoul_assert_no_contract() -%}
  create view {{ relation }} as (
    {{ adapter.strip_trailing_semicolon(sql) }}
  )
{% endmacro %}


{% macro lakesoul__create_table_as(temporary, relation, sql) %}
  {%- do lakesoul_assert_no_contract() -%}
  {%- set primary_key = lakesoul_snapshot_primary_key() if not temporary else none -%}
  create {% if temporary %}temporary {% endif %}table {{ relation }}
  {%- if primary_key %}
  with (primary_key = '{{ primary_key }}')
  {%- endif %}
  as (
    {{ adapter.strip_trailing_semicolon(sql) }}
  )
{% endmacro %}


{# dbt creates a snapshot target with CREATE TABLE AS, which cannot declare a
   primary key, and LakeSoul's UPDATE requires one. The CTAS extension names
   the key column; staging temp tables stay keyless. #}
{% macro lakesoul_snapshot_primary_key() %}
  {%- if model is defined and model.resource_type == 'snapshot' -%}
    {%- set columns = config.get('snapshot_table_column_names') or get_snapshot_table_column_names() -%}
    {{ return(columns.dbt_scd_id) }}
  {%- endif -%}
  {{ return(none) }}
{% endmacro %}


{# dbt snapshots widen a target column when the staging column is wider. The
   default macro creates, copies, drops and renames a temporary column, which
   LakeSoul does not model; ALTER COLUMN TYPE covers lossless widening. #}
{% macro lakesoul__alter_column_type(relation, column_name, new_column_type) %}
  {% call statement('alter_column_type') %}
    alter table {{ relation }} alter column {{ adapter.quote(column_name) }} type {{ new_column_type }}
  {% endcall %}
{% endmacro %}


{% macro lakesoul__alter_relation_comment(relation, relation_comment) %}
  {% if relation_comment is not none %}
    {{ return("comment on table " ~ relation ~ " is '"
      ~ relation_comment | replace("'", "''") ~ "'") }}
  {% endif %}
{% endmacro %}


{% macro lakesoul__alter_column_comment(relation, column_dict) %}
  {% set statements = [] %}
  {% for column_name, column in column_dict.items() %}
    {% set description = column.get('description') %}
    {% if description is not none %}
      {% do statements.append(
        "comment on column " ~ relation ~ "." ~ adapter.quote(column_name)
        ~ " is '" ~ description | replace("'", "''") ~ "'"
      ) %}
    {% endif %}
  {% endfor %}
  {{ return(statements | join(';\n')) }}
{% endmacro %}
