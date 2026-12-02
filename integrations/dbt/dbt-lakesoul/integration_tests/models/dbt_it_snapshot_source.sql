{# SPDX-FileCopyrightText: 2026 LakeSoul Contributors

   SPDX-License-Identifier: Apache-2.0 #}

select
    country_code,
    country_name,
    population + {{ var('population_offset', 0) }} as population
from {{ ref('dbt_it_countries') }}
