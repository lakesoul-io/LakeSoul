# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import ClassVar

from dbt.adapters.contracts.relation import ComponentName, Policy
from dbt.adapters.postgres.relation import PostgresRelation
from dbt_common.exceptions import DbtRuntimeError

_IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True, eq=False, repr=False)
class LakesoulRelation(PostgresRelation):
    """A relation that lives in the ``public`` schema of one namespace.

    The database is the LakeSoul namespace for the connection and is omitted
    from a relation in that namespace. A relation that names another namespace
    keeps the database component so the endpoint rejects it instead of silently
    reading the connected namespace.
    """

    include_policy: Policy = field(
        default_factory=lambda: Policy(
            database=True,
            schema=True,
            identifier=True,
        )
    )

    # Set by LakesoulAdapter from the profile database. Relations in the
    # connected namespace render without a database component; a relation that
    # names another namespace keeps it so the endpoint rejects it instead of
    # silently reading the connected namespace.
    target_database: ClassVar[str | None] = None

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.schema is not None and self.schema.lower() != "public":
            raise DbtRuntimeError(
                'LakeSoul dbt adapter only supports schema "public"; got '
                f"schema {self.schema!r}"
            )
        if self.identifier is not None and not _IDENTIFIER_RE.match(self.identifier):
            raise DbtRuntimeError(
                "LakeSoul dbt adapter only supports lowercase, unquoted relation "
                f"names; got {self.identifier!r}. Rename the model or set a "
                "lowercase alias using letters, digits and underscores."
            )

    def _render_iterator(self) -> Iterator[tuple[ComponentName | None, str | None]]:
        for key, part in super()._render_iterator():
            if key == ComponentName.Database and (
                self.target_database is None
                or self.database is None
                or self.database == self.target_database
            ):
                continue
            yield key, part

    def relation_max_name_length(self) -> int:
        return 63
