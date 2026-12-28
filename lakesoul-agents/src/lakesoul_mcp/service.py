# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import math
import re
from collections.abc import Sequence
from typing import Any

from fastmcp.exceptions import ToolError

from .auth import ROLE_READWRITE, Principal
from .config import Settings
from .pgwire import PgwireClient, PgwireError, QueryResult
from .security import (
    ConfirmationManager,
    classify_execute_sql,
    classify_incremental_sql,
    extract_secrets_from_connection,
    qualified_name,
    quote_ident,
    quote_literal,
    redact_connection,
    redact_data,
    redact_text,
    render_relation_name,
    split_statements,
    validate_read_only_sql,
)

_OPTION_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_COLUMN_TYPE = re.compile(
    r"^[A-Za-z][A-Za-z0-9_ ]*(?:\(\s*\d+(?:\s*,\s*\d+)?\s*\))?(?:\[\])?$"
)
_INDEX_NAME = re.compile(r"^[^.\x00-\x1f]+$")


def _clamp_limit(value: int | None, default: int, maximum: int, name: str) -> int:
    if value is None:
        return default
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ToolError(f"{name} must be a positive integer")
    return min(value, maximum)


def _validate_timeout(timeout_ms: int | None) -> int | None:
    if timeout_ms is None:
        return None
    if (
        not isinstance(timeout_ms, int)
        or isinstance(timeout_ms, bool)
        or timeout_ms <= 0
    ):
        raise ToolError("timeout_ms must be a positive integer")
    return timeout_ms


def _normalize_metric(metric: str | None) -> tuple[str, str, str | None]:
    value = (metric or "L2").strip().lower()
    if value in {"l2", "euclidean"}:
        return "L2", "<->", None
    if value in {"ip", "inner_product", "inner-product"}:
        return "IP", "<#>", None
    if value in {"cosine", "cos"}:
        return (
            "cosine",
            "<=>",
            (
                "cosine uses the exact computation path and cannot use the vector index; "
                "normalize vectors at write time and use IP for indexed cosine search"
            ),
        )
    raise ToolError("metric must be one of L2, IP or cosine")


def _vector_literal(query_vector: Sequence[float] | str) -> str:
    if isinstance(query_vector, str):
        try:
            parsed = json.loads(query_vector)
        except json.JSONDecodeError as exc:
            raise ToolError(
                "query_vector string must be a JSON array of numbers, e.g. [0.1, 0.2]"
            ) from exc
    else:
        parsed = query_vector
    if not isinstance(parsed, (list, tuple)) or not parsed:
        raise ToolError("query_vector must be a non-empty array of numbers")
    values: list[float] = []
    for item in parsed:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            raise ToolError("query_vector must contain only numbers")
        value = float(item)
        if not math.isfinite(value):
            raise ToolError("query_vector must contain only finite numbers")
        values.append(value)
    return "[" + ",".join(repr(value) for value in values) + "]"


def _normalize_options(options: dict[str, Any] | None) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    for key, value in (options or {}).items():
        if not isinstance(key, str) or not _OPTION_KEY.match(key):
            raise ToolError(f"invalid option key: {key!r}")
        if isinstance(value, (dict, list, tuple)):
            raise ToolError(f"option {key!r} must be a scalar value")
        normalized[key] = value
    return normalized


def _render_options(options: dict[str, Any]) -> str:
    parts = []
    for key, value in options.items():
        parts.append(f"{key} = {quote_literal(value)}")
    return ", ".join(parts)


class LakeSoulMcpService:
    def __init__(self, settings: Settings, client: PgwireClient) -> None:
        self.settings = settings
        self.client = client
        self.confirmations = ConfirmationManager(
            secret=settings.confirm_secret_value(),
            ttl_seconds=settings.confirm_ttl_seconds,
        )

    # -- low-level helpers -------------------------------------------------

    async def _query(
        self,
        principal: Principal,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        max_rows: int | None = None,
        timeout_ms: int | None = None,
        session_settings: Sequence[str] = (),
        secrets: Sequence[str] = (),
    ) -> QueryResult:
        try:
            return await self.client.query(
                principal,
                sql,
                params,
                max_rows=max_rows or self.settings.query_default_limit,
                timeout_ms=_validate_timeout(timeout_ms),
                session_settings=session_settings,
            )
        except PgwireError as exc:
            raise ToolError(redact_text(str(exc), secrets)) from exc

    async def _execute(
        self,
        principal: Principal,
        statements: Sequence[str],
        params: Sequence[Any] | None = None,
        *,
        timeout_ms: int | None = None,
        session_settings: Sequence[str] = (),
        secrets: Sequence[str] = (),
    ) -> dict[str, Any]:
        try:
            result = await self.client.execute(
                principal,
                statements,
                params,
                timeout_ms=_validate_timeout(timeout_ms),
                session_settings=session_settings,
                secrets=secrets,
            )
            return result.to_dict()
        except PgwireError as exc:
            raise ToolError(redact_text(str(exc), secrets)) from exc

    # -- context -----------------------------------------------------------

    def whoami(self, principal: Principal) -> dict[str, Any]:
        return {
            "sub": principal.sub,
            "group": principal.group,
            "role": principal.role,
            "expires_at": principal.exp,
            "server": "lakesoul-mcp",
        }

    # -- catalog -----------------------------------------------------------

    async def list_namespaces(self, principal: Principal) -> dict[str, Any]:
        result = await self._query(
            principal,
            "SELECT datname AS namespace FROM pg_database "
            "WHERE datistemplate = false AND datallowconn = true ORDER BY datname",
        )
        return result.to_dict()

    async def list_tables(
        self,
        principal: Principal,
        schema: str | None = None,
        pattern: str | None = None,
    ) -> dict[str, Any]:
        clauses = ["table_schema NOT IN ('pg_catalog', 'information_schema')"]
        params: list[Any] = []
        if schema:
            clauses.append("table_schema = %s")
            params.append(schema)
        if pattern:
            clauses.append("table_name ILIKE %s")
            params.append(f"%{pattern}%")
        sql = (
            "SELECT table_schema, table_name, table_type "
            "FROM information_schema.tables "
            f"WHERE {' AND '.join(clauses)} ORDER BY table_schema, table_name"
        )
        return (
            await self._query(
                principal,
                sql,
                params or None,
                max_rows=self.settings.query_max_limit,
            )
        ).to_dict()

    async def describe_table(
        self,
        principal: Principal,
        table: str,
        schema: str = "public",
    ) -> dict[str, Any]:
        columns = await self._query(
            principal,
            "SELECT column_name, data_type, udt_name, is_nullable, column_default, "
            "ordinal_position FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            [schema, table],
            max_rows=self.settings.query_max_limit,
        )
        warnings: list[str] = []
        primary_key: list[str] = []
        try:
            pk_result = await self._query(
                principal,
                "SELECT a.attname AS column_name "
                "FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "JOIN unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true "
                "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
                "WHERE n.nspname = %s AND c.relname = %s AND i.indisprimary "
                "ORDER BY k.ord",
                [schema, table],
                max_rows=self.settings.query_max_limit,
            )
            primary_key = [row["column_name"] for row in pk_result.rows]
        except ToolError as exc:
            warnings.append(f"primary key introspection failed: {exc}")
        indexes: list[dict[str, Any]] = []
        try:
            index_result = await self._query(
                principal,
                "SELECT schemaname, tablename, indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = %s AND tablename = %s ORDER BY indexname",
                [schema, table],
                max_rows=self.settings.query_max_limit,
            )
            indexes = index_result.rows
        except ToolError as exc:
            warnings.append(f"index introspection failed: {exc}")
        payload: dict[str, Any] = {
            "schema": schema,
            "table": table,
            "columns": columns.rows,
            "primary_key": primary_key,
            "indexes": indexes,
        }
        if warnings:
            payload["warnings"] = warnings
        return payload

    async def list_snapshots(
        self,
        principal: Principal,
        table: str,
        schema: str = "public",
    ) -> dict[str, Any]:
        sql = f"SHOW TAGS {qualified_name(schema, table)}"
        result = await self._query(principal, sql)
        return result.to_dict()

    # -- SQL ---------------------------------------------------------------

    async def query(
        self,
        principal: Principal,
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        statements = validate_read_only_sql(sql)
        if len(statements) != 1:
            raise ToolError("lakesoul_query accepts exactly one statement")
        limit = _clamp_limit(
            max_rows,
            self.settings.query_default_limit,
            self.settings.query_max_limit,
            "max_rows",
        )
        result = await self._query(
            principal,
            statements[0].text,
            params,
            max_rows=limit,
            timeout_ms=timeout_ms,
        )
        return result.to_dict()

    async def explain(
        self,
        principal: Principal,
        sql: str,
        params: list[Any] | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        statements = split_statements(sql)
        if len(statements) != 1:
            raise ToolError("lakesoul_explain accepts exactly one statement")
        result = await self._query(
            principal,
            f"EXPLAIN {statements[0].text}",
            params,
            max_rows=self.settings.query_max_limit,
            timeout_ms=timeout_ms,
        )
        return result.to_dict()

    async def execute(
        self,
        principal: Principal,
        sql: str,
        params: list[Any] | None = None,
        timeout_ms: int | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_min_role(ROLE_READWRITE)
        statements = classify_execute_sql(sql)
        has_ddl = any(statement.is_ddl for statement in statements)
        if has_ddl:
            principal.require_admin()
        if len(statements) > 1 and params is not None:
            raise ToolError("params are only supported with a single SQL statement")
        if has_ddl:
            args = {"sql": sql, "params": params}
            pending = self.confirmations.require(
                "lakesoul_execute",
                principal,
                args,
                confirm_token,
                {
                    "statements": [
                        {
                            "kind": "DDL" if statement.is_ddl else "DML",
                            "sql": redact_text(statement.text)[:500],
                        }
                        for statement in statements
                    ],
                    "warning": "DDL changes the schema or data definition",
                },
            )
            if pending is not None:
                return pending
        return await self._execute(
            principal,
            [statement.text for statement in statements],
            params,
            timeout_ms=timeout_ms,
        )

    # -- vector ------------------------------------------------------------

    async def vector_search(
        self,
        principal: Principal,
        table: str,
        column: str,
        query_vector: list[float] | str,
        top_k: int = 10,
        schema: str = "public",
        filter_sql: str | None = None,
        metric: str | None = None,
        nprobe: int | None = None,
        rerank: str | None = None,
        exact_overfetch: int | None = None,
        select_columns: list[str] | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        limit = _clamp_limit(
            top_k,
            self.settings.vector_max_top_k,
            self.settings.vector_max_top_k,
            "top_k",
        )
        metric_name, operator, note = _normalize_metric(metric)
        vector = _vector_literal(query_vector)
        column_sql = quote_ident(column)
        if select_columns:
            selected = ", ".join(quote_ident(name) for name in select_columns)
        else:
            selected = "*"
        table_sql = qualified_name(schema, table)
        where = f" WHERE ({filter_sql})" if filter_sql else ""
        distance_expr = f"{column_sql} {operator} {quote_literal(vector)}"
        sql = (
            f"SELECT {selected}, {distance_expr} AS distance "
            f"FROM {table_sql}{where} ORDER BY {distance_expr} LIMIT {int(limit)}"
        )
        settings: list[str] = []
        if nprobe is not None:
            if not isinstance(nprobe, int) or isinstance(nprobe, bool) or nprobe <= 0:
                raise ToolError("nprobe must be a positive integer")
            settings.append(f"SET lakesoul_vector_search.nprobe = {int(nprobe)}")
        if rerank is not None:
            rerank_value = rerank.strip().lower()
            if rerank_value not in {"index", "exact"}:
                raise ToolError("rerank must be 'index' or 'exact'")
            settings.append(
                f"SET lakesoul_vector_search.rerank = {quote_literal(rerank_value)}"
            )
        if exact_overfetch is not None:
            if (
                not isinstance(exact_overfetch, int)
                or isinstance(exact_overfetch, bool)
                or exact_overfetch <= 0
            ):
                raise ToolError("exact_overfetch must be a positive integer")
            settings.append(
                f"SET lakesoul_vector_search.exact_overfetch = {int(exact_overfetch)}"
            )
        result = await self._query(
            principal,
            sql,
            max_rows=limit,
            timeout_ms=timeout_ms,
            session_settings=settings,
        )
        payload = result.to_dict()
        payload["metric"] = metric_name
        if note:
            payload["note"] = note
        return payload

    async def describe_vector_index(
        self,
        principal: Principal,
        table: str,
        schema: str = "public",
        column: str | None = None,
    ) -> dict[str, Any]:
        result = await self._query(
            principal,
            "SELECT schemaname, tablename, indexname, indexdef FROM pg_indexes "
            "WHERE schemaname = %s AND tablename = %s ORDER BY indexname",
            [schema, table],
            max_rows=self.settings.query_max_limit,
        )
        indexes = []
        for row in result.rows:
            definition = str(row.get("indexdef") or "")
            lowered = definition.lower()
            if (
                "using hnsw" not in lowered
                and "using ivfflat" not in lowered
                and "using vector" not in lowered
            ):
                continue
            if (
                column
                and f'("{column.lower()}")' not in lowered
                and f"({column.lower()})" not in lowered
            ):
                continue
            indexes.append(row)
        return {
            "schema": schema,
            "table": table,
            "indexes": indexes,
            "note": (
                "LakeSoul exposes index declarations through pg_indexes; "
                "build progress and coverage are not available through this tool."
            ),
        }

    async def create_vector_index(
        self,
        principal: Principal,
        table: str,
        column: str,
        schema: str = "public",
        index_name: str | None = None,
        metric: str | None = None,
        dim: int | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        name = index_name or f"{table}_{column}_idx"
        if not _INDEX_NAME.match(name):
            raise ToolError("index_name must not contain '.' or control characters")
        if metric is not None:
            metric_value = metric.strip().upper()
            if metric_value not in {"L2", "IP"}:
                raise ToolError("vector index metric must be L2 or IP")
        else:
            metric_value = None
        if dim is not None and (
            not isinstance(dim, int) or isinstance(dim, bool) or not (0 < dim <= 65535)
        ):
            raise ToolError("dim must be an integer between 1 and 65535")
        options: list[str] = []
        if metric_value:
            options.append(f"metric = {quote_literal(metric_value)}")
        if dim is not None:
            options.append(f"dim = {int(dim)}")
        sql = (
            f"CREATE INDEX {quote_ident(name)} ON {qualified_name(schema, table)} "
            f"USING hnsw ({quote_ident(column)})"
        )
        if options:
            sql += " WITH (" + ", ".join(options) + ")"
        args = {
            "table": table,
            "column": column,
            "schema": schema,
            "index_name": index_name,
            "metric": metric,
            "dim": dim,
        }
        pending = self.confirmations.require(
            "lakesoul_create_vector_index",
            principal,
            args,
            confirm_token,
            {"sql": sql, "warning": "declares and builds a vector index"},
        )
        if pending is not None:
            return pending
        return await self._execute(principal, [sql])

    async def rebuild_vector_index(
        self,
        principal: Principal,
        table: str,
        schema: str = "public",
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        table_arg = f"{schema}.{table}" if schema and schema != "public" else table
        sql = (
            "SELECT lakesoul_rebuild_index("
            f"{quote_literal(table_arg)}, {quote_literal('vector')})"
        )
        args = {"table": table, "schema": schema}
        pending = self.confirmations.require(
            "lakesoul_rebuild_vector_index",
            principal,
            args,
            confirm_token,
            {"sql": sql, "warning": "rebuilds all vector indexes of the table"},
        )
        if pending is not None:
            return pending
        return await self._execute(principal, [sql])

    async def drop_vector_index(
        self,
        principal: Principal,
        table: str,
        column: str,
        schema: str = "public",
        keep_declaration: bool = False,
        purge_files: bool = True,
        grace_seconds: float = 0.0,
        wait_for_cleanup: bool = False,
        dry_run: bool = False,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        if (
            not isinstance(grace_seconds, (int, float))
            or isinstance(grace_seconds, bool)
            or not math.isfinite(float(grace_seconds))
            or grace_seconds < 0
        ):
            raise ToolError("grace_seconds must be a finite non-negative number")
        table_arg = f"{schema}.{table}" if schema and schema != "public" else table
        sql = (
            "SELECT lakesoul_drop_vector_index("
            f"{quote_literal(table_arg)}, {quote_literal(self.settings.pg_database)}, "
            f"{quote_literal(column)}, {quote_literal(bool(keep_declaration))}, "
            f"{quote_literal(bool(purge_files))}, {quote_literal(float(grace_seconds))}, "
            f"{quote_literal(bool(wait_for_cleanup))}, {quote_literal(bool(dry_run))})"
        )
        args = {
            "table": table,
            "column": column,
            "schema": schema,
            "keep_declaration": keep_declaration,
            "purge_files": purge_files,
            "grace_seconds": grace_seconds,
            "wait_for_cleanup": wait_for_cleanup,
            "dry_run": dry_run,
        }
        if not dry_run:
            pending = self.confirmations.require(
                "lakesoul_drop_vector_index",
                principal,
                args,
                confirm_token,
                {
                    "sql": sql,
                    "warning": "drops the vector index; the endpoint also requires "
                    "LAKESOUL_ALLOW_INDEX_DDL=1 for non-dry-run SQL drops",
                },
            )
            if pending is not None:
                return pending
        result = await self._query(principal, sql, max_rows=10)
        payload = result.to_dict()
        payload["dry_run"] = bool(dry_run)
        return payload

    # -- incremental SQL ---------------------------------------------------

    async def run_incremental_sql(
        self,
        principal: Principal,
        sql: str,
        params: list[Any] | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        principal.require_min_role(ROLE_READWRITE)
        statements = classify_incremental_sql(sql)
        return await self._execute(
            principal,
            [statements[0].text],
            params,
            timeout_ms=timeout_ms,
            session_settings=["SET lakesoul.ivm.enabled = on"],
        )

    # -- subscriptions -----------------------------------------------------

    async def list_subscriptions(self, principal: Principal) -> dict[str, Any]:
        result = await self._query(
            principal,
            "SELECT * FROM lakesoul_subscriptions()",
            max_rows=self.settings.query_max_limit,
        )
        payload = result.to_dict()
        payload["rows"] = redact_data(payload["rows"])
        return payload

    async def describe_subscription(
        self,
        principal: Principal,
        subscription_id: str,
    ) -> dict[str, Any]:
        if not subscription_id:
            raise ToolError("subscription_id must not be empty")
        summary = await self._query(
            principal,
            "SELECT * FROM lakesoul_subscriptions() WHERE subscription_id = %s",
            [subscription_id],
            max_rows=10,
        )
        tables = await self._query(
            principal,
            "SELECT * FROM lakesoul_subscription_tables() WHERE subscription_id = %s",
            [subscription_id],
            max_rows=self.settings.query_max_limit,
        )
        return {
            "found": bool(summary.rows),
            "subscription": redact_data(summary.rows[0]) if summary.rows else None,
            "tables": redact_data(tables.rows),
        }

    async def create_subscription(
        self,
        principal: Principal,
        name: str,
        source_kind: str,
        connection: str,
        tables: list[dict[str, str]],
        publication: str | None = None,
        options: dict[str, Any] | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        kind = source_kind.strip().lower()
        if kind not in {"postgres", "mysql"}:
            raise ToolError("source_kind must be 'postgres' or 'mysql'")
        if not connection.strip():
            raise ToolError("connection must not be empty")
        if not tables:
            raise ToolError("tables must contain at least one source-to-target mapping")
        mappings: list[dict[str, str]] = []
        for item in tables:
            if not isinstance(item, dict):
                raise ToolError(
                    "each table mapping must be an object with source and target"
                )
            source = item.get("source")
            target = item.get("target")
            if not source or not target:
                raise ToolError(
                    "each table mapping requires non-empty source and target"
                )
            mappings.append({"source": source, "target": target})
        if kind == "postgres" and not publication:
            raise ToolError("publication is required for a PostgreSQL subscription")
        if kind == "mysql" and publication:
            raise ToolError("publication is only valid for a PostgreSQL subscription")
        normalized_options = _normalize_options(options)
        if kind == "mysql" and "server_id" not in normalized_options:
            raise ToolError("server_id is required for a MySQL subscription")
        name_sql = quote_ident(name)
        tables_sql = ", ".join(
            f"{render_relation_name(item['source'])} TO {render_relation_name(item['target'])}"
            for item in mappings
        )
        parts = [
            f"CREATE SUBSCRIPTION {name_sql}",
            f"CONNECTION {quote_literal(connection)}",
        ]
        if kind == "postgres":
            parts.append(f"PUBLICATION {quote_ident(publication or '')}")
        parts.append(f"TABLES ({tables_sql})")
        if normalized_options:
            parts.append(f"WITH ({_render_options(normalized_options)})")
        sql = " ".join(parts)
        args = {
            "name": name,
            "source_kind": source_kind,
            "connection": connection,
            "tables": mappings,
            "publication": publication,
            "options": options,
        }
        pending = self.confirmations.require(
            "lakesoul_create_subscription",
            principal,
            args,
            confirm_token,
            {
                "name": name,
                "source_kind": kind,
                "connection": redact_connection(connection),
                "publication": publication,
                "tables": mappings,
                "options": redact_data(normalized_options),
                "warning": "creates a source replication slot and may start an initial snapshot",
            },
        )
        if pending is not None:
            return pending
        secrets = extract_secrets_from_connection(connection)
        result = await self._execute(principal, [sql], secrets=secrets)
        result["subscription_id"] = name
        result["note"] = (
            "Use lakesoul_describe_subscription to follow snapshot and replication status."
        )
        return result

    async def _alter_subscription(
        self,
        principal: Principal,
        action: str,
        subscription_id: str,
        confirm_token: str | None,
        warning: str,
    ) -> dict[str, Any]:
        principal.require_admin()
        if not subscription_id:
            raise ToolError("subscription_id must not be empty")
        sql = f"ALTER SUBSCRIPTION {quote_ident(subscription_id)} {action}"
        args = {"subscription_id": subscription_id, "action": action}
        pending = self.confirmations.require(
            f"lakesoul_{action.lower()}_subscription",
            principal,
            args,
            confirm_token,
            {"sql": sql, "warning": warning},
        )
        if pending is not None:
            return pending
        result = await self._execute(principal, [sql])
        result["subscription_id"] = subscription_id
        return result

    async def enable_subscription(
        self,
        principal: Principal,
        subscription_id: str,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await self._alter_subscription(
            principal,
            "ENABLE",
            subscription_id,
            confirm_token,
            "starts or resumes the subscription process from the persisted watermark",
        )

    async def disable_subscription(
        self,
        principal: Principal,
        subscription_id: str,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await self._alter_subscription(
            principal,
            "DISABLE",
            subscription_id,
            confirm_token,
            "stops the subscriber but keeps the source replication slot; "
            "a long pause can retain WAL on the source",
        )

    async def drop_subscription(
        self,
        principal: Principal,
        subscription_id: str,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        if not subscription_id:
            raise ToolError("subscription_id must not be empty")
        sql = f"DROP SUBSCRIPTION {quote_ident(subscription_id)}"
        args = {"subscription_id": subscription_id}
        pending = self.confirmations.require(
            "lakesoul_drop_subscription",
            principal,
            args,
            confirm_token,
            {
                "sql": sql,
                "warning": "drops the subscription and source slot; "
                "it does not drop an auto-created target table",
            },
        )
        if pending is not None:
            return pending
        result = await self._execute(principal, [sql])
        result["subscription_id"] = subscription_id
        result["note"] = "The target table, if auto-created, is not dropped."
        return result

    # -- FDW ---------------------------------------------------------------

    async def list_foreign_servers(self, principal: Principal) -> dict[str, Any]:
        result = await self._query(
            principal,
            "SELECT srvname, srvoptions FROM pg_foreign_server ORDER BY srvname",
            max_rows=self.settings.query_max_limit,
        )
        payload = result.to_dict()
        payload["rows"] = redact_data(payload["rows"])
        return payload

    async def create_foreign_server(
        self,
        principal: Principal,
        name: str,
        driver: str,
        uri: str,
        dialect: str | None = None,
        options: dict[str, str] | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        if not driver.strip() or not uri.strip():
            raise ToolError("driver and uri must not be empty")
        normalized_options = _normalize_options(options)
        option_parts = [f"driver {quote_literal(driver)}", f"uri {quote_literal(uri)}"]
        if dialect:
            option_parts.append(f"dialect {quote_literal(dialect)}")
        for key, value in normalized_options.items():
            option_parts.append(f"{key} {quote_literal(value)}")
        server_sql = (
            f"CREATE SERVER {quote_ident(name)} FOREIGN DATA WRAPPER adbc_fdw "
            f"OPTIONS ({', '.join(option_parts)})"
        )
        statements = ["CREATE EXTENSION IF NOT EXISTS adbc_fdw", server_sql]
        args = {
            "name": name,
            "driver": driver,
            "uri": uri,
            "dialect": dialect,
            "options": options,
        }
        pending = self.confirmations.require(
            "lakesoul_create_foreign_server",
            principal,
            args,
            confirm_token,
            {
                "name": name,
                "driver": driver,
                "uri": redact_connection(uri),
                "dialect": dialect,
                "options": {
                    key: redact_text(str(value))
                    for key, value in normalized_options.items()
                },
                "warning": "registers an external data source server",
            },
        )
        if pending is not None:
            return pending
        secrets = extract_secrets_from_connection(uri)
        secrets.extend(str(value) for value in normalized_options.values())
        return await self._execute(principal, statements, secrets=secrets)

    async def create_user_mapping(
        self,
        principal: Principal,
        server: str,
        user: str,
        password: str,
        options: dict[str, str] | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        if not user:
            raise ToolError("user must not be empty")
        normalized_options = _normalize_options(options)
        option_parts = [
            f"user {quote_literal(user)}",
            f"password {quote_literal(password)}",
        ]
        for key, value in normalized_options.items():
            option_parts.append(f"{key} {quote_literal(value)}")
        sql = (
            f"CREATE USER MAPPING FOR CURRENT_USER SERVER {quote_ident(server)} "
            f"OPTIONS ({', '.join(option_parts)})"
        )
        args = {
            "server": server,
            "user": user,
            "password": password,
            "options": options,
        }
        pending = self.confirmations.require(
            "lakesoul_create_user_mapping",
            principal,
            args,
            confirm_token,
            {
                "server": server,
                "user": user,
                "password": "[REDACTED]",
                "options": {
                    key: redact_text(str(value))
                    for key, value in normalized_options.items()
                },
                "warning": "stores credentials in LakeSoul metadata for the current user",
            },
        )
        if pending is not None:
            return pending
        secrets = [password, *[str(value) for value in normalized_options.values()]]
        return await self._execute(principal, [sql], secrets=secrets)

    async def drop_foreign_server(
        self,
        principal: Principal,
        server: str,
        cascade: bool = False,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        sql = f"DROP SERVER {quote_ident(server)}" + (" CASCADE" if cascade else "")
        args = {"server": server, "cascade": cascade}
        pending = self.confirmations.require(
            "lakesoul_drop_foreign_server",
            principal,
            args,
            confirm_token,
            {"sql": sql, "warning": "drops the foreign server and its metadata"},
        )
        if pending is not None:
            return pending
        return await self._execute(principal, [sql])

    async def create_foreign_table(
        self,
        principal: Principal,
        name: str,
        server: str,
        remote_schema: str,
        remote_table: str,
        columns: list[dict[str, str]],
        schema: str = "public",
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        if not columns:
            raise ToolError("columns must contain at least one column definition")
        rendered_columns: list[str] = []
        for column in columns:
            if not isinstance(column, dict):
                raise ToolError("each column must be an object with name and type")
            col_name = column.get("name")
            col_type = column.get("type")
            if not col_name or not col_type:
                raise ToolError("each column requires non-empty name and type")
            if not _COLUMN_TYPE.match(col_type.strip()):
                raise ToolError(f"unsupported or unsafe column type: {col_type!r}")
            rendered_columns.append(f"{quote_ident(col_name)} {col_type.strip()}")
        sql = (
            f"CREATE FOREIGN TABLE {qualified_name(schema, name)} "
            f"({', '.join(rendered_columns)}) SERVER {quote_ident(server)} "
            f"OPTIONS (schema_name {quote_literal(remote_schema)}, "
            f"table_name {quote_literal(remote_table)})"
        )
        args = {
            "name": name,
            "server": server,
            "remote_schema": remote_schema,
            "remote_table": remote_table,
            "columns": columns,
            "schema": schema,
        }
        pending = self.confirmations.require(
            "lakesoul_create_foreign_table",
            principal,
            args,
            confirm_token,
            {
                "sql": sql,
                "warning": "registers a foreign table in the LakeSoul catalog",
            },
        )
        if pending is not None:
            return pending
        return await self._execute(principal, [sql])

    async def drop_foreign_table(
        self,
        principal: Principal,
        name: str,
        schema: str = "public",
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        principal.require_admin()
        sql = f"DROP FOREIGN TABLE {qualified_name(schema, name)}"
        args = {"name": name, "schema": schema}
        pending = self.confirmations.require(
            "lakesoul_drop_foreign_table",
            principal,
            args,
            confirm_token,
            {"sql": sql, "warning": "drops the foreign table definition only"},
        )
        if pending is not None:
            return pending
        return await self._execute(principal, [sql])
