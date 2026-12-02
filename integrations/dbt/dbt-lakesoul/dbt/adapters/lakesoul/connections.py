# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from dataclasses import dataclass

from dbt.adapters.contracts.connection import Connection
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.postgres.connections import (
    PostgresConnectionManager,
    PostgresCredentials,
)
from dbt_common.exceptions import DbtRuntimeError

logger = AdapterLogger("LakeSoul")


@dataclass
class LakesoulCredentials(PostgresCredentials):
    """PostgreSQL credentials with the LakeSoul namespace and schema contract."""

    def __post_init__(self) -> None:
        if not self.database:
            raise DbtRuntimeError(
                "LakeSoul dbt adapter requires a database name. "
                "It is the LakeSoul namespace served by the connection."
            )
        if self.schema is None or not self.schema.strip():
            raise DbtRuntimeError(
                "LakeSoul dbt adapter requires a target schema. Use \"public\" "
                "for the shared layer or a PostgreSQL-only schema name."
            )
        if self.role:
            raise DbtRuntimeError(
                "LakeSoul dbt adapter does not support the profile 'role' "
                "option yet. Use the endpoint's user/JWT authentication instead."
            )
        schema = self.schema.strip()
        # Keep the canonical spelling of the shared layer; custom schema names
        # are PostgreSQL identifiers and may be case-sensitive when quoted.
        self.schema = "public" if schema.lower() == "public" else schema

    @property
    def type(self) -> str:
        return "lakesoul"


class LakesoulConnectionManager(PostgresConnectionManager):
    """Connection manager with explicit transactions and true autocommit.

    dbt-postgres relies on psycopg2's implicit transactions: its adapter turns
    ``BEGIN`` into a no-op and psycopg2 starts a transaction on the first
    statement.  LakeSoul rejects ``INSERT ... ON CONFLICT DO UPDATE`` inside a
    transaction block, so this adapter uses psycopg2 in autocommit mode and
    sends ``BEGIN``/``COMMIT``/``ROLLBACK`` explicitly.  Statements issued with
    ``auto_begin=False`` then really run outside a transaction.
    """

    TYPE = "lakesoul"

    @classmethod
    def open(cls, connection: Connection) -> Connection:
        connection = super().open(connection)
        handle = connection.handle
        if (
            handle is not None
            and hasattr(handle, "autocommit")
            and not handle.autocommit
        ):
            handle.autocommit = True
        return connection

    def add_begin_query(self):
        # SQLConnectionManager.begin() calls this and then flips
        # transaction_open; psycopg2 autocommit mode makes the explicit BEGIN
        # the only thing that starts a server-side transaction.
        return self.add_query("BEGIN", auto_begin=False)

    @classmethod
    def _rollback_handle(cls, connection: Connection) -> None:
        # psycopg2's Connection.rollback() is a no-op in autocommit mode, so
        # send ROLLBACK ourselves and let the server restore the session.
        handle = connection.handle
        if handle is None:
            return
        try:
            cursor = handle.cursor()
            try:
                cursor.execute("ROLLBACK")
            finally:
                cursor.close()
        except Exception as exc:  # noqa: BLE001 - dbt only logs rollback failures
            logger.debug(f"LakeSoul rollback failed: {exc}")
