# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from typing import Any, Literal

from fastmcp import FastMCP
from fastmcp.skills.provider import SkillsDirectoryProvider

from . import __version__
from .audit import AuditMiddleware
from .auth import LakeSoulJWTVerifier, current_principal, require_min_role
from .config import Settings, resolve_skills_dir
from .pgwire import PgwireClient, PsycopgPgwireClient
from .service import LakeSoulMcpService

READ_ONLY = {
    "readOnlyHint": True,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": False,
}
WRITE = {
    "readOnlyHint": False,
    "destructiveHint": False,
    "idempotentHint": False,
    "openWorldHint": False,
}
WRITE_IDEMPOTENT = {
    "readOnlyHint": False,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": False,
}
DESTRUCTIVE = {
    "readOnlyHint": False,
    "destructiveHint": True,
    "idempotentHint": False,
    "openWorldHint": False,
}


def create_server(
    settings: Settings | None = None,
    client: PgwireClient | None = None,
) -> FastMCP:
    settings = settings or Settings.from_env()
    service = LakeSoulMcpService(
        settings,
        client or PsycopgPgwireClient(settings),
    )
    skills_dir = resolve_skills_dir(settings)
    mcp = FastMCP(
        "lakesoul",
        version=__version__,
        instructions=(
            "MCP server for LakeSoul 4.0. Every request authenticates with the "
            "caller's LakeSoul JWT; workspace is selected by the token's group "
            "claim and tool access is gated by its role claim. LakeSoul skills "
            "are available through the MCP Skills extension and as skill:// resources."
        ),
        auth=LakeSoulJWTVerifier(settings.jwt_secret),
        providers=[SkillsDirectoryProvider(skills_dir, reload=settings.skills_reload)],
        middleware=[AuditMiddleware()],
        mask_error_details=False,
    )

    readwrite_auth = require_min_role("readwrite")
    admin_auth = require_min_role("admin")

    @mcp.tool(
        name="lakesoul_whoami",
        description="Return the authenticated LakeSoul user, workspace, role and token expiry.",
        annotations=READ_ONLY,
    )
    async def lakesoul_whoami() -> dict[str, Any]:
        return service.whoami(current_principal())

    @mcp.tool(
        name="lakesoul_list_namespaces",
        description="List LakeSoul namespaces visible to the current workspace.",
        annotations=READ_ONLY,
    )
    async def lakesoul_list_namespaces() -> dict[str, Any]:
        return await service.list_namespaces(current_principal())

    @mcp.tool(
        name="lakesoul_list_tables",
        description="List tables and views in the current LakeSoul database, optionally filtered by schema or name.",
        annotations=READ_ONLY,
    )
    async def lakesoul_list_tables(
        schema: str | None = None,
        pattern: str | None = None,
    ) -> dict[str, Any]:
        return await service.list_tables(
            current_principal(), schema=schema, pattern=pattern
        )

    @mcp.tool(
        name="lakesoul_describe_table",
        description="Describe table columns, primary key and declared indexes.",
        annotations=READ_ONLY,
    )
    async def lakesoul_describe_table(
        table: str,
        schema: str = "public",
    ) -> dict[str, Any]:
        return await service.describe_table(
            current_principal(), table=table, schema=schema
        )

    @mcp.tool(
        name="lakesoul_list_snapshots",
        description="List tagged snapshots and versions of a table using LakeSoul SHOW TAGS.",
        annotations=READ_ONLY,
    )
    async def lakesoul_list_snapshots(
        table: str,
        schema: str = "public",
    ) -> dict[str, Any]:
        return await service.list_snapshots(
            current_principal(), table=table, schema=schema
        )

    @mcp.tool(
        name="lakesoul_query",
        description=(
            "Run one read-only SQL statement in a READ ONLY transaction. Returns columns, rows, "
            "row_count and truncated; max_rows is capped by server configuration."
        ),
        annotations=READ_ONLY,
    )
    async def lakesoul_query(
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        return await service.query(
            current_principal(),
            sql=sql,
            params=params,
            max_rows=max_rows,
            timeout_ms=timeout_ms,
        )

    @mcp.tool(
        name="lakesoul_explain",
        description="Run EXPLAIN for one SQL statement without executing it.",
        annotations=READ_ONLY,
    )
    async def lakesoul_explain(
        sql: str,
        params: list[Any] | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        return await service.explain(
            current_principal(), sql=sql, params=params, timeout_ms=timeout_ms
        )

    @mcp.tool(
        name="lakesoul_execute",
        description=(
            "Execute DML or table/schema DDL statements in one transaction. DDL requires the "
            "admin role and a confirmation token returned by a first call. Access-control, "
            "credential-bearing and feature-specific DDL are rejected; use the dedicated tools."
        ),
        annotations=DESTRUCTIVE,
        auth=readwrite_auth,
    )
    async def lakesoul_execute(
        sql: str,
        params: list[Any] | None = None,
        timeout_ms: int | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.execute(
            current_principal(),
            sql=sql,
            params=params,
            timeout_ms=timeout_ms,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_vector_search",
        description=(
            "Search a vector column with pgvector-compatible L2/IP/cosine SQL. "
            "Supports top_k, filter_sql, select_columns, nprobe, rerank and exact_overfetch. "
            "Cosine cannot use the vector index."
        ),
        annotations=READ_ONLY,
    )
    async def lakesoul_vector_search(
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
        return await service.vector_search(
            current_principal(),
            table=table,
            column=column,
            query_vector=query_vector,
            top_k=top_k,
            schema=schema,
            filter_sql=filter_sql,
            metric=metric,
            nprobe=nprobe,
            rerank=rerank,
            exact_overfetch=exact_overfetch,
            select_columns=select_columns,
            timeout_ms=timeout_ms,
        )

    @mcp.tool(
        name="lakesoul_describe_vector_index",
        description=(
            "Describe vector index declarations for a table. Returns pg_indexes definitions "
            "only; build progress and coverage are not exposed."
        ),
        annotations=READ_ONLY,
    )
    async def lakesoul_describe_vector_index(
        table: str,
        schema: str = "public",
        column: str | None = None,
    ) -> dict[str, Any]:
        return await service.describe_vector_index(
            current_principal(), table=table, schema=schema, column=column
        )

    @mcp.tool(
        name="lakesoul_create_vector_index",
        description=(
            "Declare and create a vector index on a table column. Requires admin role and "
            "a confirmation token. Metric is L2 or IP; optional dim is for variable-length vectors."
        ),
        annotations=WRITE,
        auth=admin_auth,
    )
    async def lakesoul_create_vector_index(
        table: str,
        column: str,
        schema: str = "public",
        index_name: str | None = None,
        metric: str | None = None,
        dim: int | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.create_vector_index(
            current_principal(),
            table=table,
            column=column,
            schema=schema,
            index_name=index_name,
            metric=metric,
            dim=dim,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_rebuild_vector_index",
        description=(
            "Rebuild all vector indexes of a table using lakesoul_rebuild_index(table, 'vector'). "
            "Requires admin role and a confirmation token."
        ),
        annotations=DESTRUCTIVE,
        auth=admin_auth,
    )
    async def lakesoul_rebuild_vector_index(
        table: str,
        schema: str = "public",
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.rebuild_vector_index(
            current_principal(), table=table, schema=schema, confirm_token=confirm_token
        )

    @mcp.tool(
        name="lakesoul_drop_vector_index",
        description=(
            "Drop a vector index through lakesoul_drop_vector_index. Supports dry_run and "
            "cleanup options. Requires admin role; non-dry-run calls need a confirmation token "
            "and the endpoint must allow SQL index DDL."
        ),
        annotations=DESTRUCTIVE,
        auth=admin_auth,
    )
    async def lakesoul_drop_vector_index(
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
        return await service.drop_vector_index(
            current_principal(),
            table=table,
            column=column,
            schema=schema,
            keep_declaration=keep_declaration,
            purge_files=purge_files,
            grace_seconds=grace_seconds,
            wait_for_cleanup=wait_for_cleanup,
            dry_run=dry_run,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_run_incremental_sql",
        description=(
            "Execute one INSERT ... SELECT with lakesoul.ivm.enabled=on in the same connection. "
            "First execution bootstraps; later executions are incremental. No task is stored "
            "and no cursor status is returned."
        ),
        annotations=WRITE,
        auth=readwrite_auth,
    )
    async def lakesoul_run_incremental_sql(
        sql: str,
        params: list[Any] | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        return await service.run_incremental_sql(
            current_principal(), sql=sql, params=params, timeout_ms=timeout_ms
        )

    @mcp.tool(
        name="lakesoul_list_subscriptions",
        description=(
            "List subscriptions with state, snapshot progress, positions, lag and last error "
            "from lakesoul_subscriptions()."
        ),
        annotations=READ_ONLY,
    )
    async def lakesoul_list_subscriptions() -> dict[str, Any]:
        return await service.list_subscriptions(current_principal())

    @mcp.tool(
        name="lakesoul_describe_subscription",
        description=(
            "Describe one subscription and its per-table snapshot/data progress from "
            "lakesoul_subscriptions() and lakesoul_subscription_tables()."
        ),
        annotations=READ_ONLY,
    )
    async def lakesoul_describe_subscription(subscription_id: str) -> dict[str, Any]:
        return await service.describe_subscription(
            current_principal(), subscription_id=subscription_id
        )

    @mcp.tool(
        name="lakesoul_create_subscription",
        description=(
            "Create a PostgreSQL or MySQL subscription. connection is sensitive and may contain "
            "credentials; it is used only for this call and never logged or returned. Requires "
            "admin role and a confirmation token. For MySQL, options must include server_id."
        ),
        annotations=WRITE,
        auth=admin_auth,
    )
    async def lakesoul_create_subscription(
        name: str,
        source_kind: Literal["postgres", "mysql"],
        connection: str,
        tables: list[dict[str, str]],
        publication: str | None = None,
        options: dict[str, Any] | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.create_subscription(
            current_principal(),
            name=name,
            source_kind=source_kind,
            connection=connection,
            tables=tables,
            publication=publication,
            options=options,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_enable_subscription",
        description="Enable a subscription. Requires admin role and a confirmation token.",
        annotations=WRITE,
        auth=admin_auth,
    )
    async def lakesoul_enable_subscription(
        subscription_id: str,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.enable_subscription(
            current_principal(),
            subscription_id=subscription_id,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_disable_subscription",
        description=(
            "Disable a subscription; keeps the source replication slot and may retain WAL. "
            "Requires admin role and a confirmation token."
        ),
        annotations=DESTRUCTIVE,
        auth=admin_auth,
    )
    async def lakesoul_disable_subscription(
        subscription_id: str,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.disable_subscription(
            current_principal(),
            subscription_id=subscription_id,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_drop_subscription",
        description=(
            "Drop a subscription and its source slot; does not drop the target table. "
            "Requires admin role and a confirmation token."
        ),
        annotations=DESTRUCTIVE,
        auth=admin_auth,
    )
    async def lakesoul_drop_subscription(
        subscription_id: str,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.drop_subscription(
            current_principal(),
            subscription_id=subscription_id,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_list_foreign_servers",
        description=(
            "List foreign servers from pg_foreign_server without exposing credentials "
            "(requires endpoint catalog support)."
        ),
        annotations=READ_ONLY,
    )
    async def lakesoul_list_foreign_servers() -> dict[str, Any]:
        return await service.list_foreign_servers(current_principal())

    @mcp.tool(
        name="lakesoul_create_foreign_server",
        description=(
            "Create an adbc_fdw foreign server. uri is sensitive and may contain credentials; "
            "it is used only for this call. Requires admin role and a confirmation token."
        ),
        annotations=WRITE,
        auth=admin_auth,
    )
    async def lakesoul_create_foreign_server(
        name: str,
        driver: str,
        uri: str,
        dialect: str | None = None,
        options: dict[str, str] | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.create_foreign_server(
            current_principal(),
            name=name,
            driver=driver,
            uri=uri,
            dialect=dialect,
            options=options,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_create_user_mapping",
        description=(
            "Create a foreign user mapping for CURRENT_USER. password is sensitive; it is "
            "used only for this call. Requires admin role and a confirmation token."
        ),
        annotations=WRITE,
        auth=admin_auth,
    )
    async def lakesoul_create_user_mapping(
        server: str,
        user: str,
        password: str,
        options: dict[str, str] | None = None,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.create_user_mapping(
            current_principal(),
            server=server,
            user=user,
            password=password,
            options=options,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_drop_foreign_server",
        description=(
            "Drop a foreign server. Requires admin role and a confirmation token."
        ),
        annotations=DESTRUCTIVE,
        auth=admin_auth,
    )
    async def lakesoul_drop_foreign_server(
        server: str,
        cascade: bool = False,
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.drop_foreign_server(
            current_principal(),
            server=server,
            cascade=cascade,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_create_foreign_table",
        description=(
            "Create a foreign table mapping a remote table through an existing server. "
            "Requires admin role and a confirmation token."
        ),
        annotations=WRITE,
        auth=admin_auth,
    )
    async def lakesoul_create_foreign_table(
        name: str,
        server: str,
        remote_schema: str,
        remote_table: str,
        columns: list[dict[str, str]],
        schema: str = "public",
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.create_foreign_table(
            current_principal(),
            name=name,
            server=server,
            remote_schema=remote_schema,
            remote_table=remote_table,
            columns=columns,
            schema=schema,
            confirm_token=confirm_token,
        )

    @mcp.tool(
        name="lakesoul_drop_foreign_table",
        description=(
            "Drop a foreign table definition. Requires admin role and a confirmation token."
        ),
        annotations=DESTRUCTIVE,
        auth=admin_auth,
    )
    async def lakesoul_drop_foreign_table(
        name: str,
        schema: str = "public",
        confirm_token: str | None = None,
    ) -> dict[str, Any]:
        return await service.drop_foreign_table(
            current_principal(), name=name, schema=schema, confirm_token=confirm_token
        )

    return mcp
