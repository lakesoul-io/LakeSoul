{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% materialization seed, adapter='lakesoul' %}

  {%- set old_relation = adapter.get_relation(
        database=database,
        schema=schema,
        identifier=model['alias']
      ) -%}
  {%- set grant_config = config.get('grants') -%}
  {%- set agate_table = load_agate_table() -%}
  {%- set rows_affected = agate_table.rows | length -%}

  {% do store_result('agate_table', response='OK', agate_table=agate_table) %}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if old_relation is not none %}
    {% if old_relation.is_view %}
      {{ exceptions.raise_compiler_error(
        "LakeSoul dbt adapter cannot seed to a view: " ~ old_relation.render()
      ) }}
    {% endif %}
    {% call statement('drop_seed') %}
      drop table if exists {{ old_relation }}
    {% endcall %}
  {% endif %}

  {% set create_table_sql = create_csv_table(model, agate_table) %}
  {% set insert_sql = '' %}
  {% if rows_affected > 0 %}
    {% set insert_sql = load_csv_rows(model, agate_table) %}
  {% endif %}

  {% call noop_statement('main', 'CREATE ' ~ rows_affected, 'CREATE', rows_affected) %}
    {{ create_table_sql }};
    {{ insert_sql }}
  {% endcall %}

  {% set target_relation = this.incorporate(type='table') %}
  {% do apply_grants(target_relation, grant_config, should_revoke=True) %}
  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% do adapter.commit_if_open() %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
