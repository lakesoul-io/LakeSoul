# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import sqlparse
from fastmcp.exceptions import ToolError
from psycopg import sql

from .auth import Principal

# ---------------------------------------------------------------------------
# Identifier and literal helpers
# ---------------------------------------------------------------------------


def quote_ident(value: str) -> str:
    if not isinstance(value, str) or not value or "\x00" in value:
        raise ToolError("invalid SQL identifier")
    return sql.Identifier(value).as_string(None)


def quote_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    if not isinstance(value, str):
        value = str(value)
    if "\x00" in value:
        raise ToolError("SQL string literal contains a NUL byte")
    return sql.Literal(value).as_string(None).strip()


def qualified_name(schema: str | None, name: str) -> str:
    return f"{quote_ident(schema or 'public')}.{quote_ident(name)}"


def validate_qualified_part(part: str) -> str:
    """Validate and quote one part of a dotted relation name."""
    return quote_ident(part)


def parse_relation_name(value: str) -> list[str]:
    if not isinstance(value, str) or not value.strip():
        raise ToolError("relation name must not be empty")
    parts = [part.strip() for part in value.strip().split(".")]
    if any(not part for part in parts) or len(parts) > 2:
        raise ToolError(f"invalid relation name: {value!r}")
    return [validate_qualified_part(part) for part in parts]


def render_relation_name(value: str) -> str:
    return ".".join(parse_relation_name(value))


# ---------------------------------------------------------------------------
# Redaction
# ---------------------------------------------------------------------------

_URI_CREDENTIALS = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*://)([^/\s@]+)@")
_PASSWORD_VALUE = re.compile(
    r"(?i)\b(password|passwd|pwd)\b(\s*=\s*)(?:'[^']*'|\"[^\"]*\"|[^\s,;)]+)"
)
_CONNECTION_LITERAL = re.compile(r"(?i)\b(CONNECTION\s+)'[^']*'")


def redact_text(text: str, secrets: Iterable[str] = ()) -> str:
    if not isinstance(text, str):
        text = str(text)
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[REDACTED]")
    text = _URI_CREDENTIALS.sub(r"\1[REDACTED]@", text)
    text = _PASSWORD_VALUE.sub(r"\1\2[REDACTED]", text)
    text = _CONNECTION_LITERAL.sub(r"\1'[REDACTED]'", text)
    return text


def redact_data(value: Any, secrets: Iterable[str] = ()) -> Any:
    if isinstance(value, str):
        return redact_text(value, secrets)
    if isinstance(value, list):
        return [redact_data(item, secrets) for item in value]
    if isinstance(value, tuple):
        return [redact_data(item, secrets) for item in value]
    if isinstance(value, dict):
        return {key: redact_data(item, secrets) for key, item in value.items()}
    return value


def redact_connection(value: str) -> str:
    """Return a non-secret summary of a connection string."""
    redacted = redact_text(value)
    try:
        from urllib.parse import urlsplit

        parsed = urlsplit(value)
        if parsed.scheme and parsed.hostname:
            host = parsed.hostname
            if parsed.port:
                host = f"{host}:{parsed.port}"
            db = parsed.path.lstrip("/")
            return (
                f"{parsed.scheme}://{host}/{db}" if db else f"{parsed.scheme}://{host}"
            )
    except ValueError:
        pass
    return redacted


def extract_secrets_from_connection(value: str) -> list[str]:
    """Collect likely secret substrings for error redaction."""
    secrets: list[str] = [value]
    try:
        from urllib.parse import unquote, urlsplit

        parsed = urlsplit(value)
        if parsed.password:
            secrets.append(parsed.password)
            secrets.append(unquote(parsed.password))
        if parsed.username and parsed.password:
            # Usernames are not secrets, but the userinfo blob is.
            secrets.append(f"{parsed.username}:{parsed.password}")
    except ValueError:
        pass
    for match in re.finditer(r"(?i)(?:password|passwd|pwd)\s*=\s*([^&\s;]+)", value):
        secrets.append(match.group(1))
    return [secret for secret in dict.fromkeys(secrets) if secret]


# ---------------------------------------------------------------------------
# SQL classification and guards
# ---------------------------------------------------------------------------

_READ_ONLY_STARTS = {"SELECT", "WITH", "SHOW", "EXPLAIN", "VALUES", "TABLE", "DESCRIBE"}
_DML_STARTS = {"INSERT", "UPDATE", "DELETE", "MERGE"}
_DDL_STARTS = {"CREATE", "ALTER", "DROP", "TRUNCATE", "COMMENT"}

_BLOCKED_PATTERNS = [
    re.compile(r"^(GRANT|REVOKE)\b", re.IGNORECASE),
    re.compile(r"^(CREATE|ALTER|DROP)\s+(USER|ROLE|GROUP)\b", re.IGNORECASE),
    re.compile(r"^(CREATE|ALTER|DROP)\s+SUBSCRIPTION\b", re.IGNORECASE),
    re.compile(
        r"^(CREATE|ALTER|DROP)\s+(SERVER|USER\s+MAPPING|FOREIGN\s+TABLE)\b",
        re.IGNORECASE,
    ),
    re.compile(r"^(CREATE|ALTER|DROP)\s+EXTENSION\b", re.IGNORECASE),
    re.compile(r"^(CREATE|DROP)\s+(UNIQUE\s+)?INDEX\b", re.IGNORECASE),
    re.compile(r"^REINDEX\b", re.IGNORECASE),
    re.compile(r"\blakesoul_(drop_vector_index|rebuild_index)\b", re.IGNORECASE),
    re.compile(r"\b(vector_index_columns|text_index_columns)\b", re.IGNORECASE),
    re.compile(r"^(CREATE|ALTER|DROP)\s+USER\b", re.IGNORECASE),
]


@dataclass(frozen=True)
class StatementInfo:
    text: str
    first_word: str
    is_dml: bool
    is_ddl: bool

    @property
    def needs_confirmation(self) -> bool:
        return self.is_ddl


def _strip_comments(statement: str) -> str:
    return sqlparse.format(statement, strip_comments=True).strip()


def _first_word(statement: str) -> str:
    match = re.search(r"[A-Za-z_][A-Za-z0-9_]*", statement)
    return match.group(0).upper() if match else ""


def split_statements(sql_text: str) -> list[StatementInfo]:
    if not isinstance(sql_text, str) or not sql_text.strip():
        raise ToolError("SQL must not be empty")
    infos: list[StatementInfo] = []
    for raw in sqlparse.split(sql_text):
        cleaned = _strip_comments(raw)
        if not cleaned:
            continue
        word = _first_word(cleaned)
        if not word:
            continue
        infos.append(
            StatementInfo(
                text=raw.strip(),
                first_word=word,
                is_dml=word in _DML_STARTS,
                is_ddl=word in _DDL_STARTS,
            )
        )
    if not infos:
        raise ToolError("SQL must contain at least one statement")
    return infos


def validate_read_only_sql(sql_text: str) -> list[StatementInfo]:
    statements = split_statements(sql_text)
    for info in statements:
        if info.first_word not in _READ_ONLY_STARTS:
            raise ToolError(
                "lakesoul_query only accepts read-only SQL statements; "
                "use lakesoul_execute for writes"
            )
        if info.first_word in {"SELECT", "WITH"}:
            # sqlparse classifies `WITH ... INSERT/UPDATE/DELETE` as the DML
            # statement, not SELECT, so a data-modifying CTE is rejected here.
            cleaned = _strip_comments(info.text)
            parsed = sqlparse.parse(cleaned)
            if not parsed or parsed[0].get_type() != "SELECT":
                raise ToolError("lakesoul_query only accepts read-only SQL statements")
    return statements


def classify_execute_sql(sql_text: str) -> list[StatementInfo]:
    statements = split_statements(sql_text)
    for info in statements:
        cleaned = _strip_comments(info.text)
        for pattern in _BLOCKED_PATTERNS:
            if pattern.search(cleaned):
                raise ToolError(
                    "this statement is not allowed through lakesoul_execute; "
                    "use the dedicated tool or the LakeSoul admin workflow"
                )
        if info.first_word not in _DML_STARTS | _DDL_STARTS:
            raise ToolError(
                "lakesoul_execute accepts DML or table/schema DDL statements only"
            )
    return statements


def classify_incremental_sql(sql_text: str) -> list[StatementInfo]:
    statements = split_statements(sql_text)
    if len(statements) != 1:
        raise ToolError(
            "incremental SQL must be exactly one INSERT ... SELECT statement"
        )
    info = statements[0]
    cleaned = _strip_comments(info.text)
    if info.first_word != "INSERT" or not re.search(
        r"\bSELECT\b", cleaned, re.IGNORECASE
    ):
        raise ToolError("incremental SQL must be an INSERT ... SELECT statement")
    return statements


# ---------------------------------------------------------------------------
# Two-step confirmation tokens
# ---------------------------------------------------------------------------


def _b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64decode(text: str) -> bytes:
    padding = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + padding)


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _args_digest(args: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical(args).encode("utf-8")).hexdigest()


@dataclass
class ConfirmationManager:
    secret: str
    ttl_seconds: int = 300

    def __post_init__(self) -> None:
        self._used: dict[str, float] = {}

    def _sign(self, payload: bytes) -> str:
        return hmac.new(
            self.secret.encode("utf-8"), payload, hashlib.sha256
        ).hexdigest()

    def _cleanup(self) -> None:
        now = time.time()
        self._used = {jti: exp for jti, exp in self._used.items() if exp > now}

    def issue(
        self, tool: str, principal: Principal, args: dict[str, Any]
    ) -> tuple[str, int]:
        now = int(time.time())
        exp = now + self.ttl_seconds
        payload = {
            "v": 1,
            "tool": tool,
            "sub": principal.sub,
            "group": principal.group,
            "args": _args_digest(args),
            "iat": now,
            "exp": exp,
            "jti": uuid.uuid4().hex,
        }
        body = _b64encode(_canonical(payload).encode("utf-8"))
        token = f"{body}.{self._sign(body.encode('ascii'))}"
        return token, exp

    def verify(
        self, tool: str, principal: Principal, args: dict[str, Any], token: str
    ) -> None:
        if not isinstance(token, str) or "." not in token:
            raise ToolError("invalid confirmation token")
        body, signature = token.split(".", 1)
        expected = self._sign(body.encode("ascii"))
        if not hmac.compare_digest(signature, expected):
            raise ToolError("invalid confirmation token")
        try:
            payload = json.loads(_b64decode(body).decode("utf-8"))
        except Exception as exc:  # pragma: no cover - defensive
            raise ToolError("invalid confirmation token") from exc
        if payload.get("tool") != tool:
            raise ToolError("confirmation token is for a different tool")
        if (
            payload.get("sub") != principal.sub
            or payload.get("group") != principal.group
        ):
            raise ToolError("confirmation token is for a different user")
        if payload.get("args") != _args_digest(args):
            raise ToolError("confirmation token does not match the current arguments")
        now = time.time()
        if not isinstance(payload.get("exp"), (int, float)) or payload["exp"] < now:
            raise ToolError("confirmation token has expired")
        self._cleanup()
        jti = payload.get("jti")
        if isinstance(jti, str) and jti in self._used:
            raise ToolError("confirmation token has already been used")
        if isinstance(jti, str):
            self._used[jti] = float(payload["exp"])

    def require(
        self,
        tool: str,
        principal: Principal,
        args: dict[str, Any],
        confirm_token: str | None,
        preview: dict[str, Any],
    ) -> dict[str, Any] | None:
        if confirm_token:
            self.verify(tool, principal, args, confirm_token)
            return None
        token, exp = self.issue(tool, principal, args)
        return {
            "status": "confirmation_required",
            "tool": tool,
            "preview": preview,
            "confirmation_token": token,
            "expires_at": exp,
            "message": (
                "Review the preview with the user. To execute, call the same tool again "
                "with the same arguments plus confirmation_token."
            ),
        }
