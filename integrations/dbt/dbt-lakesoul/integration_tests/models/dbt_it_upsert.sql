-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

{{ config(
    materialized='incremental',
    unique_key='country_code',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

select country_code, country_name, population
from {{ ref('dbt_it_countries') }}
