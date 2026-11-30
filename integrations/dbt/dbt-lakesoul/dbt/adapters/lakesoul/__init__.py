# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""dbt adapter for LakeSoul's PostgreSQL wire endpoint."""

from dbt.adapters.base import AdapterPlugin

from dbt.adapters.lakesoul.connections import LakesoulCredentials
from dbt.adapters.lakesoul.impl import LakesoulAdapter
from dbt.include import lakesoul

Plugin = AdapterPlugin(
    adapter=LakesoulAdapter,
    credentials=LakesoulCredentials,
    include_path=lakesoul.PACKAGE_PATH,
    dependencies=["postgres"],
)
