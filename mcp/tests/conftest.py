# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest

from lakesoul_mcp.auth import Principal
from lakesoul_mcp.config import Settings
from lakesoul_mcp.pgwire import ExecuteResult, QueryResult


@dataclass
class FakePgwireClient:
    query_calls: list[dict[str, Any]] = field(default_factory=list)
    execute_calls: list[dict[str, Any]] = field(default_factory=list)
    query_results: list[QueryResult | Exception] = field(default_factory=list)
    execute_results: list[ExecuteResult | Exception] = field(default_factory=list)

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
        self.query_calls.append(
            {
                "principal": principal,
                "sql": sql,
                "params": params,
                "max_rows": max_rows,
                "timeout_ms": timeout_ms,
                "session_settings": list(session_settings),
            }
        )
        if self.query_results:
            result = self.query_results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result
        return QueryResult(columns=[], rows=[], row_count=0, truncated=False)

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
        self.execute_calls.append(
            {
                "principal": principal,
                "statements": list(statements),
                "params": params,
                "timeout_ms": timeout_ms,
                "session_settings": list(session_settings),
                "secrets": list(secrets),
            }
        )
        if self.execute_results:
            result = self.execute_results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result
        return ExecuteResult(results=[{"command": "OK", "rowcount": 1}])


@pytest.fixture
def settings() -> Settings:
    return Settings(
        jwt_secret="unit-test-secret-that-is-at-least-32-bytes",
        query_default_limit=10,
        query_max_limit=20,
    )


@pytest.fixture
def fake_client() -> FakePgwireClient:
    return FakePgwireClient()


@pytest.fixture
def readonly() -> Principal:
    return Principal(
        sub="alice", group="team_a", role="readonly", exp=9999999999, token="token"
    )


@pytest.fixture
def readwrite() -> Principal:
    return Principal(
        sub="bob", group="team_a", role="readwrite", exp=9999999999, token="token"
    )


@pytest.fixture
def admin() -> Principal:
    return Principal(
        sub="carol", group="team_a", role="admin", exp=9999999999, token="token"
    )


def ok_query(
    rows: list[dict[str, Any]], columns: list[str] | None = None
) -> QueryResult:
    return QueryResult(
        columns=columns or (list(rows[0].keys()) if rows else []),
        rows=rows,
        row_count=len(rows),
        truncated=False,
    )
