{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% materialization table, adapter='lakesoul' %}

  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set grant_config = config.get('grants') -%}
  {%- set model_sql = adapter.strip_trailing_semicolon(sql) -%}

  {{ lakesoul_assert_no_contract() }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {{ lakesoul_execute_sql_header() }}
  {%- set columns = adapter.get_query_columns(model_sql) -%}

  {% if existing_relation is not none %}
    {% if existing_relation.is_view %}
      {{ exceptions.raise_compiler_error(
        "LakeSoul dbt adapter cannot replace a view with a table: "
        ~ existing_relation.render()
      ) }}
    {% endif %}
    {% call statement('drop_existing') %}
      drop table if exists {{ existing_relation }}
    {% endcall %}
  {% endif %}

  {% call statement('create_target') %}
    {{ lakesoul_create_table_sql(target_relation, columns) }}
  {% endcall %}

  {% call statement('main') %}
    {{ lakesoul_insert_select_sql(target_relation, columns, model_sql) }}
  {% endcall %}

  {% do apply_grants(target_relation, grant_config, should_revoke=True) %}
  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% do adapter.commit_if_open() %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
