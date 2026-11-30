{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% materialization view, adapter='lakesoul' %}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support materialized='view' yet. "
    "Set +materialized: table for this model."
  ) }}
{% endmaterialization %}


{% materialization snapshot, adapter='lakesoul' %}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support snapshots yet. "
    "Use an explicit incremental model instead."
  ) }}
{% endmaterialization %}


{% materialization materialized_view, adapter='lakesoul' %}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support materialized views."
  ) }}
{% endmaterialization %}


{% materialization clone, adapter='lakesoul' %}
  {{ exceptions.raise_compiler_error(
    "LakeSoul dbt adapter does not support dbt clone."
  ) }}
{% endmaterialization %}
