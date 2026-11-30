-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

{{ config(materialized='incremental', incremental_strategy='append') }}

select country_code, country_name, population
from {{ ref('dbt_it_countries') }}
{% if is_incremental() %}
where country_code not in (select country_code from {{ this }})
{% endif %}
