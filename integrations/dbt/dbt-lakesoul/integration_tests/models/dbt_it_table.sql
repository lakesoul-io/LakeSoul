-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

select
  country_code,
  upper(country_name) as country_name,
  population
from {{ ref('dbt_it_countries') }}
