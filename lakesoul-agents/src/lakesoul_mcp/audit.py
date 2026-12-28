# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import logging
import time
from typing import Any

from fastmcp.server.dependencies import get_access_token
from fastmcp.server.middleware import Middleware, MiddlewareContext

from .auth import role_from_claims

logger = logging.getLogger("lakesoul_mcp.audit")


class AuditMiddleware(Middleware):
    """Write one structured, secret-free audit record per tool call."""

    async def on_call_tool(
        self, context: MiddlewareContext[Any], call_next: Any
    ) -> Any:
        name = getattr(context.message, "name", "unknown")
        token = get_access_token()
        claims = token.claims if token is not None else {}
        started = time.monotonic()
        status = "ok"
        try:
            result = await call_next(context)
            if getattr(result, "is_error", False) or getattr(result, "isError", False):
                status = "error"
            return result
        except Exception:
            status = "error"
            raise
        finally:
            record = {
                "event": "lakesoul_mcp_tool_call",
                "tool": name,
                "sub": claims.get("sub"),
                "group": claims.get("group"),
                "role": role_from_claims(claims),
                "status": status,
                "duration_ms": round((time.monotonic() - started) * 1000, 2),
            }
            logger.info(json.dumps(record, ensure_ascii=False, separators=(",", ":")))
