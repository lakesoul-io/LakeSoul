{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% macro lakesoul__persist_docs(relation, model, for_relation, for_columns) %}
  {% if (for_relation and config.persist_relation_docs())
        or (for_columns and config.persist_column_docs()) %}
    {{ log(
      "LakeSoul dbt adapter: persist_docs is not supported yet; skipping "
      ~ "comments for " ~ relation.render() ~ ".",
      info=True
    ) }}
  {% endif %}
{% endmacro %}


{% macro lakesoul__apply_grants(relation, grant_config, should_revoke=True) %}
  {% if grant_config %}
    {{ exceptions.raise_compiler_error(
      "LakeSoul dbt adapter does not support grants yet; remove the grants "
      "config from " ~ relation.render() ~ "."
    ) }}
  {% endif %}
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
  create {% if temporary %}temporary {% endif %}table {{ relation }} as (
    {{ adapter.strip_trailing_semicolon(sql) }}
  )
{% endmacro %}


{% macro lakesoul__alter_relation_comment(relation, comment) %}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support COMMENT ON yet."
  ) }}
{% endmacro %}


{% macro lakesoul__alter_column_comment(relation, column_dict) %}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support COMMENT ON COLUMN yet."
  ) }}
{% endmacro %}
