{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% materialization incremental, adapter='lakesoul' %}

  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set grant_config = config.get('grants') -%}
  {%- set model_sql = adapter.strip_trailing_semicolon(sql) -%}
  {%- set unique_key = config.get('unique_key') -%}
  {%- set primary_key = adapter.normalize_unique_key(unique_key) -%}
  {%- set strategy = config.get('incremental_strategy') or 'default' -%}
  {%- set on_schema_change = incremental_validate_on_schema_change(
        config.get('on_schema_change'), default='ignore'
      ) -%}
  {%- set full_refresh_mode = (should_full_refresh() or existing_relation is none) -%}
  {%- set predicates = config.get('predicates', none) or config.get('incremental_predicates', none) -%}

  {{ lakesoul_assert_no_contract() }}

  {% if existing_relation is not none and existing_relation.is_view %}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter cannot use a view as an incremental target: "
      ~ existing_relation.render()
    ) }}
  {% endif %}

  {% if strategy == 'microbatch' %}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter does not support incremental_strategy='microbatch' yet."
    ) }}
  {% endif %}
  {% if strategy not in ['default', 'append', 'merge', 'delete+insert'] %}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter does not support incremental_strategy='" ~ strategy
      ~ "'. Use append, merge, delete+insert or default."
    ) }}
  {% endif %}
  {% if strategy in ['merge', 'delete+insert'] and primary_key | length == 0 %}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter requires unique_key for incremental_strategy='"
      ~ strategy ~ "'."
    ) }}
  {% endif %}
  {% if strategy == 'append' and primary_key | length > 0 %}
    {{ log(
      "LakeSoul dbt adapter: incremental_strategy='append' ignores unique_key; "
      ~ "the target will not have a primary key.",
      info=True
    ) }}
  {% endif %}

  {%- set effective_strategy = strategy -%}
  {%- if strategy == 'default' -%}
    {%- set effective_strategy = 'delete+insert' if primary_key | length > 0 else 'append' -%}
  {%- endif -%}
  {%- set needs_primary_key = effective_strategy != 'append' and primary_key | length > 0 -%}
  {%- set is_upsert = existing_relation is not none and not full_refresh_mode
        and effective_strategy in ['merge', 'delete+insert'] -%}

  {% if predicates and effective_strategy != 'append' %}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter does not support incremental predicates yet; "
      "remove `predicates` / `incremental_predicates` from this model."
    ) }}
  {% endif %}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {{ lakesoul_execute_sql_header() }}
  {%- set source_columns = adapter.get_query_columns(model_sql) -%}
  {%- set source_names = [] -%}
  {%- for column in source_columns -%}
    {%- do source_names.append(column['name'] | lower) -%}
  {%- endfor -%}

  {% if needs_primary_key %}
    {%- for name in primary_key -%}
      {%- if name | lower not in source_names -%}
        {{ exceptions.raise_compiler_error(
          "LakeSoul dbt adapter unique_key column " ~ name
          ~ " is not produced by this model."
        ) }}
      {%- endif -%}
    {%- endfor -%}
  {% endif %}

  {% if full_refresh_mode %}

    {% if existing_relation is not none %}
      {% call statement('drop_existing') %}
        drop table if exists {{ existing_relation }}
      {% endcall %}
    {% endif %}

    {% call statement('create_target') %}
      {{ lakesoul_create_table_sql(
           target_relation,
           source_columns,
           primary_key if needs_primary_key else none
         ) }}
    {% endcall %}

    {% call statement('main') %}
      {{ lakesoul_insert_select_sql(target_relation, source_columns, model_sql) }}
    {% endcall %}

  {% else %}

    {%- set target_columns = adapter.get_columns_in_relation(target_relation) -%}
    {%- set target_names = [] -%}
    {%- for column in target_columns -%}
      {%- do target_names.append(column.name | lower) -%}
    {%- endfor -%}

    {%- set new_columns = [] -%}
    {%- for column in source_columns -%}
      {%- if column['name'] | lower not in target_names -%}
        {%- do new_columns.append(column) -%}
      {%- endif -%}
    {%- endfor -%}
    {%- set removed_columns = [] -%}
    {%- for name in target_names -%}
      {%- if name not in source_names -%}
        {%- do removed_columns.append(name) -%}
      {%- endif -%}
    {%- endfor -%}

    {% if on_schema_change == 'fail' and (new_columns | length > 0 or removed_columns | length > 0) %}
      {{ exceptions.raise_compiler_error(
        "The source and target schemas of " ~ target_relation.render()
        ~ " are out of sync. Source-only columns: " ~ new_columns
        ~ "; target-only columns: " ~ removed_columns
        ~ ". Set on_schema_change to append_new_columns, or run with "
        ~ "--full-refresh."
      ) }}
    {% elif on_schema_change == 'sync_all_columns' %}
      {% if removed_columns | length > 0 %}
        {{ exceptions.raise_compiler_error(
          "LakeSoul dbt adapter cannot drop target columns during "
          "on_schema_change='sync_all_columns': " ~ removed_columns
          ~ ". Run with --full-refresh or keep the columns."
        ) }}
      {% endif %}
    {% endif %}

    {% if on_schema_change in ['append_new_columns', 'sync_all_columns'] %}
      {%- set add_statements = lakesoul_add_columns_sql(target_relation, new_columns) -%}
      {%- for add_sql in add_statements -%}
        {% call statement('add_column_' ~ loop.index) %}
          {{ add_sql }}
        {% endcall %}
      {%- endfor -%}
    {% endif %}

    {%- set insert_columns = [] -%}
    {%- for column in source_columns -%}
      {%- if on_schema_change != 'ignore' or column['name'] | lower in target_names -%}
        {%- do insert_columns.append(column) -%}
      {%- endif -%}
    {%- endfor -%}
    {% if insert_columns | length == 0 %}
      {{ exceptions.raise_compiler_error(
        "LakeSoul dbt adapter found no columns shared by the model and "
        ~ target_relation.render() ~ "."
      ) }}
    {% endif %}

    {%- set insert_names = [] -%}
    {%- for column in insert_columns -%}
      {%- do insert_names.append(column['name'] | lower) -%}
    {%- endfor -%}

    {% if is_upsert %}
      {%- for name in primary_key -%}
        {%- if name | lower not in insert_names -%}
          {{ exceptions.raise_compiler_error(
            "LakeSoul dbt adapter cannot upsert: unique_key column " ~ name
            ~ " is missing from the target table or the insert column list."
          ) }}
        {%- endif -%}
      {%- endfor -%}
    {% endif %}

    {% if effective_strategy == 'delete+insert' %}
      {%- for name in target_names -%}
        {%- if name not in insert_names and name not in primary_key -%}
          {{ exceptions.raise_compiler_error(
            "LakeSoul dbt adapter maps delete+insert to INSERT ... ON CONFLICT "
            "DO UPDATE, so the model must produce every target column. "
            "Missing target column: " ~ name ~ ". Select it in the model, or "
            "use incremental_strategy='merge'."
          ) }}
        {%- endif -%}
      {%- endfor -%}
    {% endif %}

    {% if is_upsert %}
      {# ON CONFLICT DO UPDATE must run outside an explicit transaction. #}
      {% do adapter.commit_if_open() %}
      {% call statement('main', auto_begin=False) %}
        {{ lakesoul_upsert_select_sql(
             target_relation,
             insert_columns,
             model_sql,
             primary_key
           ) }}
      {% endcall %}
    {% else %}
      {% call statement('main') %}
        {{ lakesoul_insert_select_sql(target_relation, insert_columns, model_sql) }}
      {% endcall %}
    {% endif %}

  {% endif %}

  {% do apply_grants(target_relation, grant_config, should_revoke=False) %}
  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {% do adapter.commit_if_open() %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
