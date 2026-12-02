{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

{% snapshot dbt_it_snapshot %}
{{ config(
    unique_key='country_code',
    strategy='check',
    check_cols=['population'],
) }}
select * from {{ ref('dbt_it_snapshot_source') }}
{% endsnapshot %}
