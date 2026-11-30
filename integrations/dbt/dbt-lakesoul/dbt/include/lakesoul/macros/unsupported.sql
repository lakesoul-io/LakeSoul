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
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support ALTER TABLE ... RENAME. "
    "The built-in materializations avoid rename; do not call rename_relation "
    "from this adapter."
  ) }}
{% endmacro %}


{% macro lakesoul__create_table_as(temporary, relation, sql) %}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not use CREATE TABLE AS; dbt features that "
    ~ "require it (store_failures, unit tests that need a temp table) are not "
    ~ "supported yet. The adapter builds an explicit CREATE TABLE + INSERT "
    ~ "for models and seeds."
  ) }}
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
