-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- run.sh changes the source population between two snapshot runs, so every
-- country must have a closed first version and an open second one.

select country_code
from {{ ref('dbt_it_snapshot') }}
group by country_code
having count(*) < 2
