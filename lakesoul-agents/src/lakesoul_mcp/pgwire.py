# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import base64
import datetime as _dt
import decimal
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg
from fastmcp.exceptions import ToolError
from psycopg import AsyncConnection
from psycopg.rows import dict_row

from .auth import Principal
from .config import Settings
from .security import redact_text


class PgwireError(Exception):
    """Sanitized LakeSoul pgwire error."""

    def __init__(self, message: str, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


def jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(item) for item in value]
    return str(value)


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    truncated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "columns": self.columns,
            "rows": self.rows,
            "row_count": self.row_count,
            "truncated": self.truncated,
        }


@dataclass
class ExecuteResult:
    results: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {"ok": True, "results": self.results}


class PgwireClient(Protocol):
    async def query(
        self,
        principal: Principal,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        max_rows: int = 200,
        timeout_ms: int | None = None,
        session_settings: Sequence[str] = (),
    ) -> QueryResult: ...

    async def execute(
        self,
        principal: Principal,
        statements: Sequence[str],
        params: Sequence[Any] | None = None,
        *,
        timeout_ms: int | None = None,
        session_settings: Sequence[str] = (),
        secrets: Sequence[str] = (),
    ) -> ExecuteResult: ...


class PsycopgPgwireClient:
    """Connect to LakeSoul pgwire with the caller's JWT for each tool call."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    async def _connect(self, principal: Principal) -> AsyncConnection:
        return await AsyncConnection.connect(
            host=self.settings.pg_host,
            port=self.settings.pg_port,
            dbname=self.settings.pg_database,
            user=principal.sub,
            password=principal.token,
            sslmode=self.settings.pg_sslmode,
            connect_timeout=self.settings.pg_connect_timeout,
            autocommit=True,
            row_factory=dict_row,
        )

    def _timeout(self, timeout_ms: int | None) -> int:
        return timeout_ms or self.settings.pg_statement_timeout_ms

    async def _prepare(
        self,
        conn: AsyncConnection,
        session_settings: Sequence[str],
        timeout_ms: int | None,
    ) -> None:
        await conn.execute(f"SET statement_timeout = {int(self._timeout(timeout_ms))}")
        for setting in session_settings:
            await conn.execute(setting)

    async def query(
        self,
        principal: Principal,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        max_rows: int = 200,
        timeout_ms: int | None = None,
        session_settings: Sequence[str] = (),
    ) -> QueryResult:
        conn: AsyncConnection | None = None
        try:
            conn = await self._connect(principal)
            await self._prepare(conn, session_settings, timeout_ms)
            await conn.execute("BEGIN READ ONLY")
            cursor = await conn.execute(sql, params)
            columns = [column.name for column in (cursor.description or [])]
            rows: list[dict[str, Any]] = []
            if cursor.description:
                fetched = await cursor.fetchmany(max_rows + 1)
                truncated = len(fetched) > max_rows
                fetched = fetched[:max_rows]
                rows = [
                    {key: jsonable(value) for key, value in row.items()}
                    for row in fetched
                ]
            else:
                truncated = False
            await conn.execute("ROLLBACK")
            return QueryResult(
                columns=columns,
                rows=rows,
                row_count=len(rows),
                truncated=truncated,
            )
        except Exception as exc:
            if conn is not None:
                try:
                    await conn.execute("ROLLBACK")
                except psycopg.Error:
                    pass
            raise self._wrap_error(exc) from exc
        finally:
            if conn is not None:
                await conn.close()

    async def execute(
        self,
        principal: Principal,
        statements: Sequence[str],
        params: Sequence[Any] | None = None,
        *,
        timeout_ms: int | None = None,
        session_settings: Sequence[str] = (),
        secrets: Sequence[str] = (),
    ) -> ExecuteResult:
        conn: AsyncConnection | None = None
        results: list[dict[str, Any]] = []
        try:
            conn = await self._connect(principal)
            await self._prepare(conn, session_settings, timeout_ms)
            await conn.execute("BEGIN")
            for index, statement in enumerate(statements):
                cursor = await conn.execute(statement, params if index == 0 else None)
                results.append(
                    {
                        "command": cursor.statusmessage,
                        "rowcount": cursor.rowcount,
                    }
                )
            await conn.execute("COMMIT")
            return ExecuteResult(results=results)
        except Exception as exc:
            if conn is not None:
                try:
                    await conn.execute("ROLLBACK")
                except psycopg.Error:
                    pass
            raise self._wrap_error(exc, secrets) from exc
        finally:
            if conn is not None:
                await conn.close()

    def _wrap_error(self, exc: Exception, secrets: Sequence[str] = ()) -> Exception:
        if isinstance(exc, PgwireError):
            return exc
        sqlstate = getattr(exc, "sqlstate", None)
        message = redact_text(str(exc), secrets)
        return PgwireError(message, sqlstate=sqlstate)


def ensure_tool_error(exc: Exception, secrets: Sequence[str] = ()) -> ToolError:
    return ToolError(redact_text(str(exc), secrets))
