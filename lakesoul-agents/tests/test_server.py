# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest
from fastmcp import Client
from fastmcp.server.auth import AccessToken, AuthContext
from fastmcp.skills import SkillsClientExtension

from lakesoul_mcp.auth import require_min_role
from lakesoul_mcp.server import create_server

from .conftest import FakePgwireClient


def _context(role: str | None) -> AuthContext:
    claims = {"sub": "alice", "group": "team_a", "exp": 9999999999}
    if role is not None:
        claims["role"] = role
    token = AccessToken(
        token="token",
        client_id="alice",
        scopes=[],
        expires_at=9999999999,
        subject="alice",
        claims=claims,
    )
    return AuthContext(token=token, component=object())  # type: ignore[arg-type]


def test_role_checks_fail_closed():
    admin = require_min_role("admin")
    readwrite = require_min_role("readwrite")
    assert admin(_context("admin"))
    assert not admin(_context("readwrite"))
    assert not admin(_context(None))
    assert readwrite(_context("admin"))
    assert readwrite(_context("readwrite"))
    assert not readwrite(_context("readonly"))
    assert not readwrite(_context("unknown"))


@pytest.mark.asyncio
async def test_server_registers_tools_and_hides_write_tools_without_privilege(settings):
    server = create_server(settings, FakePgwireClient())
    tools = await server.list_tools()
    names = {tool.name for tool in tools}
    assert "lakesoul_whoami" in names
    assert "lakesoul_query" in names
    assert "lakesoul_vector_search" in names
    assert "lakesoul_list_subscriptions" in names
    assert "lakesoul_execute" not in names
    assert "lakesoul_create_subscription" not in names
    assert len(tools) == 12


@pytest.mark.asyncio
async def test_server_serves_skills_over_mcp(settings):
    server = create_server(settings, FakePgwireClient())
    async with Client(server, extensions=[SkillsClientExtension()]) as client:
        skills = await client.list_skills()
        uris = {entry.uri for entry in skills}
        assert uris == {
            "skill://lakesoul/SKILL.md",
            "skill://lakesoul-query/SKILL.md",
            "skill://lakesoul-vector/SKILL.md",
            "skill://lakesoul-incremental-sql/SKILL.md",
            "skill://lakesoul-subscription/SKILL.md",
            "skill://lakesoul-fdw/SKILL.md",
        }
        skill = await client.read_skill("skill://lakesoul/SKILL.md")
        assert skill.name == "lakesoul"
        assert "lakesoul_*" in skill.files["SKILL.md"].decode("utf-8")
