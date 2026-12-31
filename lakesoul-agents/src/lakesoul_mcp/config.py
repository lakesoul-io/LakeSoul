# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Runtime configuration for the LakeSoul MCP server."""

    pg_host: str = "127.0.0.1"
    pg_port: int = 5432
    pg_database: str = "default"
    pg_sslmode: str = "require"
    pg_connect_timeout: int = 10
    pg_statement_timeout_ms: int = 30_000

    jwt_secret: str = ""
    confirm_secret: str = ""
    confirm_ttl_seconds: int = 300

    query_default_limit: int = 200
    query_max_limit: int = 2_000
    vector_max_top_k: int = 1_000

    host: str = "127.0.0.1"
    port: int = 8000
    path: str = "/mcp"

    skills_dir: str = ""
    skills_reload: bool = False

    @classmethod
    def from_env(cls) -> Settings:
        jwt_secret = os.environ.get("LAKESOUL_JWT_SECRET", "")
        if not jwt_secret:
            # Mirror the LakeSoul metadata client secret derivation so the
            # server can be configured with the same metadata credentials as
            # the rest of a LakeSoul deployment.
            metadata_user = os.environ.get("LAKESOUL_PG_USERNAME", "")
            metadata_password = os.environ.get("LAKESOUL_PG_PASSWORD", "")
            if metadata_user and metadata_password:
                material = f"!@{metadata_user}#{metadata_password}&*"
                jwt_secret = hashlib.md5(material.encode("utf-8")).hexdigest()

        if not jwt_secret:
            raise ValueError(
                "LAKESOUL_JWT_SECRET is required (or set LAKESOUL_PG_USERNAME "
                "and LAKESOUL_PG_PASSWORD to derive the LakeSoul signing secret)"
            )

        return cls(
            pg_host=os.environ.get("LAKESOUL_PG_HOST", "127.0.0.1"),
            pg_port=int(os.environ.get("LAKESOUL_PG_PORT", "5432")),
            pg_database=os.environ.get("LAKESOUL_PG_DB", "default"),
            pg_sslmode=os.environ.get("LAKESOUL_PG_SSLMODE", "require"),
            pg_connect_timeout=int(os.environ.get("LAKESOUL_PG_CONNECT_TIMEOUT", "10")),
            pg_statement_timeout_ms=int(
                os.environ.get("LAKESOUL_PG_STATEMENT_TIMEOUT_MS", "30000")
            ),
            jwt_secret=jwt_secret,
            confirm_secret=os.environ.get("LAKESOUL_MCP_CONFIRM_SECRET", ""),
            confirm_ttl_seconds=int(
                os.environ.get("LAKESOUL_MCP_CONFIRM_TTL_SECONDS", "300")
            ),
            query_default_limit=int(
                os.environ.get("LAKESOUL_MCP_QUERY_DEFAULT_LIMIT", "200")
            ),
            query_max_limit=int(os.environ.get("LAKESOUL_MCP_QUERY_MAX_LIMIT", "2000")),
            vector_max_top_k=int(
                os.environ.get("LAKESOUL_MCP_VECTOR_MAX_TOP_K", "1000")
            ),
            host=os.environ.get("LAKESOUL_MCP_HOST", "127.0.0.1"),
            port=int(os.environ.get("LAKESOUL_MCP_PORT", "8000")),
            path=os.environ.get("LAKESOUL_MCP_PATH", "/mcp"),
            skills_dir=os.environ.get("LAKESOUL_MCP_SKILLS_DIR", ""),
            skills_reload=os.environ.get("LAKESOUL_MCP_SKILLS_RELOAD", "").lower()
            in {"1", "true", "yes", "on"},
        )

    def confirm_secret_value(self) -> str:
        if self.confirm_secret:
            return self.confirm_secret
        return hashlib.sha256(
            f"lakesoul-mcp-confirm:{self.jwt_secret}".encode()
        ).hexdigest()


def resolve_skills_dir(settings: Settings) -> Path:
    """Find the skills directory for both repo checkouts and installed wheels."""
    candidates: list[Path] = []
    if settings.skills_dir:
        candidates.append(Path(settings.skills_dir).expanduser())
    here = Path(__file__).resolve()
    # Wheel installs include skills as package data at lakesoul_mcp/skills.
    candidates.append(here.parent / "skills")
    # Editable/repo layout: lakesoul-agents/src/lakesoul_mcp/config.py -> lakesoul-agents/skills.
    candidates.append(here.parents[2] / "skills")
    candidates.append(Path.cwd() / "skills")

    for candidate in candidates:
        if candidate.is_dir():
            return candidate.resolve()
    searched = ", ".join(str(candidate) for candidate in candidates)
    raise ValueError(
        "skills directory not found; set LAKESOUL_MCP_SKILLS_DIR "
        f"(searched: {searched})"
    )
