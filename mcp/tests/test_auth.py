# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import time

import jwt
import pytest
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken

from lakesoul_mcp.auth import (
    LakeSoulJWTVerifier,
    Principal,
    normalize_role,
    principal_from_access_token,
)

SECRET = "unit-test-secret-that-is-at-least-32-bytes"


def _token(claims: dict, secret: str = SECRET) -> str:
    return jwt.encode(claims, secret, algorithm="HS256")


@pytest.mark.asyncio
async def test_verifier_accepts_valid_token_and_keeps_claims():
    verifier = LakeSoulJWTVerifier(SECRET)
    token = _token(
        {
            "sub": "alice",
            "group": "team_a",
            "role": "admin",
            "exp": int(time.time()) + 60,
        }
    )
    access = await verifier.verify_token(token)
    assert access is not None
    assert access.token == token
    assert access.subject == "alice"
    assert access.claims["group"] == "team_a"
    assert access.claims["role"] == "admin"


@pytest.mark.asyncio
async def test_verifier_defaults_missing_or_unknown_role_to_readonly():
    verifier = LakeSoulJWTVerifier(SECRET)
    for claims in (
        {"sub": "alice", "group": "team_a", "exp": int(time.time()) + 60},
        {
            "sub": "alice",
            "group": "team_a",
            "role": "superuser",
            "exp": int(time.time()) + 60,
        },
    ):
        access = await verifier.verify_token(_token(claims))
        assert access is not None
        assert access.claims["role"] == "readonly"


@pytest.mark.asyncio
async def test_verifier_rejects_bad_tokens():
    verifier = LakeSoulJWTVerifier(SECRET)
    now = int(time.time())
    bad_tokens = [
        _token(
            {"sub": "alice", "group": "team_a", "exp": now + 60},
            secret="wrong-secret-that-is-also-at-least-32-bytes",
        ),
        _token({"sub": "alice", "group": "team_a", "exp": now - 60}),
        _token({"sub": "alice", "group": "team_a"}),
        _token({"sub": "", "group": "team_a", "exp": now + 60}),
        _token({"sub": "alice", "group": "", "exp": now + 60}),
        _token({"group": "team_a", "exp": now + 60}),
        "not-a-token",
    ]
    for token in bad_tokens:
        assert await verifier.verify_token(token) is None


def test_principal_parsing_and_role_rank():
    token = _token({"sub": "alice", "group": "team_a", "role": "readwrite", "exp": 123})
    access = principal_from_access_token(
        AccessToken(
            token=token,
            client_id="alice",
            scopes=[],
            expires_at=123,
            subject="alice",
            claims={"sub": "alice", "group": "team_a", "role": "readwrite", "exp": 123},
        )
    )
    assert access.sub == "alice"
    assert access.group == "team_a"
    assert access.role == "readwrite"

    principal = Principal("alice", "team_a", "readonly", 123, token)
    with pytest.raises(ToolError):
        principal.require_min_role("readwrite")
    with pytest.raises(ToolError):
        principal.require_admin()
    Principal("alice", "team_a", "admin", 123, token).require_admin()


def test_normalize_role():
    assert normalize_role("admin") == "admin"
    assert normalize_role("readwrite") == "readwrite"
    assert normalize_role("readonly") == "readonly"
    assert normalize_role(None) == "readonly"
    assert normalize_role("ADMIN") == "readonly"
