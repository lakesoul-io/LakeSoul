-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

{{ config(materialized='view') }}

select country_code, country_name, population
from {{ ref('dbt_it_append') }}
