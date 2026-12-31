# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import jwt
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken, AuthContext, TokenVerifier
from fastmcp.server.dependencies import get_access_token

ROLE_ADMIN = "admin"
ROLE_READWRITE = "readwrite"
ROLE_READONLY = "readonly"

VALID_ROLES = (ROLE_ADMIN, ROLE_READWRITE, ROLE_READONLY)
ROLE_RANK = {ROLE_READONLY: 0, ROLE_READWRITE: 1, ROLE_ADMIN: 2}


@dataclass(frozen=True)
class Principal:
    """Authenticated LakeSoul user for one MCP request."""

    sub: str
    group: str
    role: str
    exp: int
    token: str

    @property
    def role_rank(self) -> int:
        return ROLE_RANK[self.role]

    def require_min_role(self, required: str) -> None:
        if self.role_rank < ROLE_RANK[required]:
            raise ToolError(
                f"permission denied: role {self.role!r} cannot perform this operation "
                f"(requires {required!r})"
            )

    def require_admin(self) -> None:
        self.require_min_role(ROLE_ADMIN)


def normalize_role(value: Any) -> str:
    if isinstance(value, str) and value in VALID_ROLES:
        return value
    # Missing or unknown roles fail safe as read-only.
    return ROLE_READONLY


def role_from_claims(claims: dict[str, Any] | None) -> str:
    if not claims:
        return ROLE_READONLY
    return normalize_role(claims.get("role"))


class LakeSoulJWTVerifier(TokenVerifier):
    """Verify LakeSoul HS256 JWTs with `sub`, `group`, `exp` and optional `role`."""

    def __init__(self, secret: str) -> None:
        super().__init__()
        self.secret = secret

    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            claims = jwt.decode(
                token,
                self.secret,
                algorithms=["HS256"],
                options={"require": ["exp", "sub", "group"]},
            )
        except jwt.PyJWTError:
            return None

        sub = claims.get("sub")
        group = claims.get("group")
        exp = claims.get("exp")
        if not isinstance(sub, str) or not sub:
            return None
        if not isinstance(group, str) or not group:
            return None
        if not isinstance(exp, (int, float)):
            return None

        role = normalize_role(claims.get("role"))
        normalized = dict(claims)
        normalized["role"] = role
        return AccessToken(
            token=token,
            client_id=sub,
            scopes=[],
            expires_at=int(exp),
            subject=sub,
            claims=normalized,
        )


def principal_from_access_token(access_token: AccessToken | None) -> Principal:
    if access_token is None:
        raise ToolError("authentication required")
    claims = access_token.claims or {}
    sub = claims.get("sub") or access_token.subject
    group = claims.get("group")
    exp = claims.get("exp") or access_token.expires_at
    if not isinstance(sub, str) or not sub:
        raise ToolError("invalid token: missing sub")
    if not isinstance(group, str) or not group:
        raise ToolError("invalid token: missing group")
    if not isinstance(exp, (int, float)):
        raise ToolError("invalid token: missing exp")
    return Principal(
        sub=sub,
        group=group,
        role=role_from_claims(claims),
        exp=int(exp),
        token=access_token.token,
    )


def current_principal() -> Principal:
    return principal_from_access_token(get_access_token())


def require_min_role(required: str):
    """FastMCP auth check used to hide/call-gate tools by role."""

    def check(ctx: AuthContext) -> bool:
        if ctx.token is None:
            return False
        role = role_from_claims(ctx.token.claims)
        return ROLE_RANK[role] >= ROLE_RANK[required]

    return check
