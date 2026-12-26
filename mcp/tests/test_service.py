# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest
from fastmcp.exceptions import ToolError

from lakesoul_mcp.pgwire import ExecuteResult, PgwireError
from lakesoul_mcp.service import LakeSoulMcpService

from .conftest import ok_query


def service(settings, fake_client) -> LakeSoulMcpService:
    return LakeSoulMcpService(settings, fake_client)


@pytest.mark.asyncio
async def test_whoami_and_catalog(settings, fake_client, readonly):
    svc = service(settings, fake_client)
    assert svc.whoami(readonly)["role"] == "readonly"

    fake_client.query_results.append(
        ok_query([{"namespace": "default"}], ["namespace"])
    )
    namespaces = await svc.list_namespaces(readonly)
    assert namespaces["rows"] == [{"namespace": "default"}]
    assert "FROM pg_database" in fake_client.query_calls[-1]["sql"]

    fake_client.query_results.append(
        ok_query(
            [
                {
                    "table_schema": "public",
                    "table_name": "docs",
                    "table_type": "BASE TABLE",
                }
            ]
        )
    )
    tables = await svc.list_tables(readonly, schema="public", pattern="doc")
    assert tables["rows"][0]["table_name"] == "docs"
    call = fake_client.query_calls[-1]
    assert call["params"] == ["public", "%doc%"]
    assert "table_schema = %s" in call["sql"]

    fake_client.query_results.extend(
        [
            ok_query([{"column_name": "id", "data_type": "bigint"}]),
            ok_query([{"column_name": "id"}]),
            ok_query(
                [
                    {
                        "schemaname": "public",
                        "tablename": "docs",
                        "indexname": "docs_vec",
                        "indexdef": "...",
                    }
                ]
            ),
        ]
    )
    described = await svc.describe_table(readonly, "docs")
    assert described["primary_key"] == ["id"]
    assert described["columns"][0]["column_name"] == "id"
    assert described["indexes"][0]["indexname"] == "docs_vec"

    fake_client.query_results.append(ok_query([{"tag": "v1", "version": "1"}]))
    snapshots = await svc.list_snapshots(readonly, "docs")
    assert snapshots["rows"][0]["tag"] == "v1"
    assert fake_client.query_calls[-1]["sql"] == 'SHOW TAGS "public"."docs"'


@pytest.mark.asyncio
async def test_query_and_explain(settings, fake_client, readonly):
    svc = service(settings, fake_client)
    fake_client.query_results.append(ok_query([{"id": 1}], ["id"]))
    result = await svc.query(readonly, "SELECT id FROM t", max_rows=1000)
    assert result["rows"] == [{"id": 1}]
    call = fake_client.query_calls[-1]
    assert call["max_rows"] == settings.query_max_limit
    assert call["timeout_ms"] is None

    with pytest.raises(ToolError):
        await svc.query(readonly, "DELETE FROM t")
    with pytest.raises(ToolError):
        await svc.query(readonly, "SELECT 1; SELECT 2")
    with pytest.raises(ToolError):
        await svc.query(readonly, "SELECT 1", max_rows=0)

    fake_client.query_results.append(ok_query([{"plan": "TableScan"}]))
    explain = await svc.explain(readonly, "SELECT * FROM t")
    assert explain["rows"][0]["plan"] == "TableScan"
    assert fake_client.query_calls[-1]["sql"] == "EXPLAIN SELECT * FROM t"


@pytest.mark.asyncio
async def test_query_error_redacts(settings, fake_client, readonly):
    svc = service(settings, fake_client)
    fake_client.query_results.append(
        PgwireError(
            "connection failed for postgresql://u:secret@h/db", sqlstate="08006"
        )
    )
    with pytest.raises(ToolError) as exc:
        await svc.query(readonly, "SELECT 1")
    assert "secret" not in str(exc.value)
    assert "[REDACTED]" in str(exc.value)


@pytest.mark.asyncio
async def test_execute_dml_and_ddl_confirmation(
    settings, fake_client, readwrite, admin
):
    svc = service(settings, fake_client)
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "INSERT 0 1", "rowcount": 1}])
    )
    result = await svc.execute(readwrite, "INSERT INTO t VALUES (1)")
    assert result["ok"] is True
    assert fake_client.execute_calls[-1]["statements"] == ["INSERT INTO t VALUES (1)"]

    with pytest.raises(ToolError, match="admin"):
        await svc.execute(readwrite, "CREATE TABLE t (id bigint primary key)")

    pending = await svc.execute(admin, "CREATE TABLE t (id bigint primary key)")
    assert pending["status"] == "confirmation_required"
    assert "confirmation_token" in pending
    assert fake_client.execute_calls == [] or fake_client.execute_calls[-1][
        "statements"
    ] != ["CREATE TABLE t (id bigint primary key)"]

    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "CREATE TABLE", "rowcount": -1}])
    )
    executed = await svc.execute(
        admin,
        "CREATE TABLE t (id bigint primary key)",
        confirm_token=pending["confirmation_token"],
    )
    assert executed["ok"] is True
    assert fake_client.execute_calls[-1]["statements"] == [
        "CREATE TABLE t (id bigint primary key)"
    ]

    with pytest.raises(ToolError):
        await svc.execute(admin, "GRANT SELECT ON t TO alice")


@pytest.mark.asyncio
async def test_vector_search_sql_and_settings(settings, fake_client, readonly):
    svc = service(settings, fake_client)
    fake_client.query_results.append(ok_query([{"id": 1, "distance": 0.1}]))
    result = await svc.vector_search(
        readonly,
        table="docs",
        column="embedding",
        query_vector=[0.1, 0.2],
        top_k=5,
        filter_sql="tenant_id = 'acme'",
        metric="L2",
        nprobe=32,
        rerank="exact",
        exact_overfetch=4,
        select_columns=["id", "title"],
    )
    assert result["metric"] == "L2"
    call = fake_client.query_calls[-1]
    assert (
        'SELECT "id", "title", "embedding" <-> \'[0.1,0.2]\' AS distance FROM "public"."docs"'
        in call["sql"]
    )
    assert "WHERE (tenant_id = 'acme')" in call["sql"]
    assert "ORDER BY \"embedding\" <-> '[0.1,0.2]' LIMIT 5" in call["sql"]
    assert call["session_settings"] == [
        "SET lakesoul_vector_search.nprobe = 32",
        "SET lakesoul_vector_search.rerank = 'exact'",
        "SET lakesoul_vector_search.exact_overfetch = 4",
    ]

    fake_client.query_results.append(ok_query([]))
    ip = await svc.vector_search(
        readonly, table="docs", column="embedding", query_vector="[1, 2]", metric="ip"
    )
    assert ip["metric"] == "IP"
    assert "<#>" in fake_client.query_calls[-1]["sql"]

    fake_client.query_results.append(ok_query([]))
    cosine = await svc.vector_search(
        readonly, table="docs", column="embedding", query_vector=[1, 2], metric="cosine"
    )
    assert "cannot use the vector index" in cosine["note"]

    with pytest.raises(ToolError):
        await svc.vector_search(readonly, "docs", "embedding", [1], metric="bad")
    with pytest.raises(ToolError):
        await svc.vector_search(readonly, "docs", "embedding", "not-a-vector")
    with pytest.raises(ToolError):
        await svc.vector_search(readonly, "docs", "embedding", [1], rerank="bad")


@pytest.mark.asyncio
async def test_vector_index_tools(settings, fake_client, readonly, admin):
    svc = service(settings, fake_client)
    fake_client.query_results.append(
        ok_query(
            [
                {
                    "schemaname": "public",
                    "tablename": "docs",
                    "indexname": "docs_vec",
                    "indexdef": 'CREATE INDEX "docs_vec" ON "public"."docs" USING hnsw ("embedding")',
                },
                {
                    "schemaname": "public",
                    "tablename": "docs",
                    "indexname": "docs_body",
                    "indexdef": 'CREATE INDEX "docs_body" ON "public"."docs" USING gin ("body")',
                },
            ]
        )
    )
    described = await svc.describe_vector_index(readonly, "docs", column="embedding")
    assert [row["indexname"] for row in described["indexes"]] == ["docs_vec"]
    assert "not available" in described["note"]

    with pytest.raises(ToolError, match="admin"):
        await svc.create_vector_index(readonly, "docs", "embedding")

    pending = await svc.create_vector_index(
        admin, "docs", "embedding", index_name="docs_vec", metric="ip", dim=8
    )
    assert pending["status"] == "confirmation_required"
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "CREATE INDEX", "rowcount": -1}])
    )
    result = await svc.create_vector_index(
        admin,
        "docs",
        "embedding",
        index_name="docs_vec",
        metric="ip",
        dim=8,
        confirm_token=pending["confirmation_token"],
    )
    assert result["ok"] is True
    sql = fake_client.execute_calls[-1]["statements"][0]
    assert sql == (
        'CREATE INDEX "docs_vec" ON "public"."docs" USING hnsw ("embedding") '
        "WITH (metric = 'IP', dim = 8)"
    )

    pending = await svc.rebuild_vector_index(admin, "docs")
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "SELECT 1", "rowcount": 1}])
    )
    await svc.rebuild_vector_index(
        admin, "docs", confirm_token=pending["confirmation_token"]
    )
    assert fake_client.execute_calls[-1]["statements"][0].startswith(
        "SELECT lakesoul_rebuild_index('docs', 'vector')"
    )

    fake_client.query_results.append(ok_query([{"result": '{"dry_run": true}'}]))
    dry = await svc.drop_vector_index(admin, "docs", "embedding", dry_run=True)
    assert dry["dry_run"] is True
    assert "lakesoul_drop_vector_index" in fake_client.query_calls[-1]["sql"]
    assert fake_client.query_calls[-1]["sql"].endswith("TRUE)")

    pending = await svc.drop_vector_index(admin, "docs", "embedding")
    assert pending["status"] == "confirmation_required"
    fake_client.query_results.append(ok_query([{"result": "{}"}]))
    dropped = await svc.drop_vector_index(
        admin, "docs", "embedding", confirm_token=pending["confirmation_token"]
    )
    assert dropped["dry_run"] is False


@pytest.mark.asyncio
async def test_incremental_sql(settings, fake_client, readonly, readwrite):
    svc = service(settings, fake_client)
    with pytest.raises(ToolError):
        await svc.run_incremental_sql(readonly, "INSERT INTO t SELECT * FROM s")
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "INSERT 0 3", "rowcount": 3}])
    )
    result = await svc.run_incremental_sql(readwrite, "INSERT INTO t SELECT * FROM s")
    assert result["ok"] is True
    call = fake_client.execute_calls[-1]
    assert call["session_settings"] == ["SET lakesoul.ivm.enabled = on"]
    assert call["statements"] == ["INSERT INTO t SELECT * FROM s"]
    with pytest.raises(ToolError):
        await svc.run_incremental_sql(readwrite, "SELECT * FROM t")


@pytest.mark.asyncio
async def test_subscription_status_and_lifecycle(
    settings, fake_client, readonly, admin
):
    svc = service(settings, fake_client)
    fake_client.query_results.append(
        ok_query(
            [
                {
                    "subscription_id": "users_from_app",
                    "state": "streaming",
                    "source_url": "postgresql://db:5432/app",
                    "lag_bytes": 0,
                }
            ]
        )
    )
    listed = await svc.list_subscriptions(readonly)
    assert listed["rows"][0]["subscription_id"] == "users_from_app"
    assert (
        fake_client.query_calls[-1]["sql"] == "SELECT * FROM lakesoul_subscriptions()"
    )

    fake_client.query_results.extend(
        [
            ok_query([{"subscription_id": "users_from_app", "state": "streaming"}]),
            ok_query([{"subscription_id": "users_from_app", "source_table": "users"}]),
        ]
    )
    described = await svc.describe_subscription(readonly, "users_from_app")
    assert described["found"] is True
    assert described["tables"][0]["source_table"] == "users"

    pending = await svc.create_subscription(
        admin,
        name="users_from_app",
        source_kind="postgres",
        connection="postgresql://reader:secret@db:5432/app",
        tables=[{"source": "public.users", "target": "users"}],
        publication="app_pub",
        options={"snapshot": "managed", "auto_create": True},
    )
    assert pending["status"] == "confirmation_required"
    assert "secret" not in str(pending["preview"])
    assert "postgresql://db:5432/app" in pending["preview"]["connection"]
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "CREATE SUBSCRIPTION", "rowcount": -1}])
    )
    created = await svc.create_subscription(
        admin,
        name="users_from_app",
        source_kind="postgres",
        connection="postgresql://reader:secret@db:5432/app",
        tables=[{"source": "public.users", "target": "users"}],
        publication="app_pub",
        options={"snapshot": "managed", "auto_create": True},
        confirm_token=pending["confirmation_token"],
    )
    assert created["subscription_id"] == "users_from_app"
    call = fake_client.execute_calls[-1]
    assert call["statements"][0] == (
        'CREATE SUBSCRIPTION "users_from_app" '
        "CONNECTION 'postgresql://reader:secret@db:5432/app' "
        'PUBLICATION "app_pub" TABLES ("public"."users" TO "users") '
        "WITH (snapshot = 'managed', auto_create = TRUE)"
    )
    assert "postgresql://reader:secret@db:5432/app" in call["secrets"]
    assert "secret" in call["secrets"]

    with pytest.raises(ToolError, match="server_id"):
        await svc.create_subscription(
            admin,
            name="mysql_users",
            source_kind="mysql",
            connection="mysql://u:p@h:3306/app",
            tables=[{"source": "users", "target": "users"}],
        )

    pending = await svc.disable_subscription(admin, "users_from_app")
    assert "WAL" in pending["preview"]["warning"]
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "ALTER SUBSCRIPTION", "rowcount": -1}])
    )
    await svc.disable_subscription(
        admin, "users_from_app", confirm_token=pending["confirmation_token"]
    )
    assert fake_client.execute_calls[-1]["statements"] == [
        'ALTER SUBSCRIPTION "users_from_app" DISABLE'
    ]

    pending = await svc.drop_subscription(admin, "users_from_app")
    assert "does not drop" in pending["preview"]["warning"]
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "DROP SUBSCRIPTION", "rowcount": -1}])
    )
    dropped = await svc.drop_subscription(
        admin, "users_from_app", confirm_token=pending["confirmation_token"]
    )
    assert dropped["subscription_id"] == "users_from_app"


@pytest.mark.asyncio
async def test_fdw_tools(settings, fake_client, readonly, admin):
    svc = service(settings, fake_client)
    fake_client.query_results.append(
        ok_query(
            [
                {
                    "srvname": "app_source",
                    "srvoptions": ["driver=postgresql", "uri=postgresql://u:p@h/db"],
                }
            ]
        )
    )
    listed = await svc.list_foreign_servers(readonly)
    assert "[REDACTED]" in listed["rows"][0]["srvoptions"][1]
    assert "postgresql://u:p@h/db" not in str(listed)

    pending = await svc.create_foreign_server(
        admin,
        name="app_source",
        driver="postgresql",
        uri="postgresql://reader:secret@db:5432/app",
        dialect="postgres",
    )
    assert "secret" not in str(pending["preview"])
    fake_client.execute_results.append(
        ExecuteResult(
            results=[
                {"command": "CREATE EXTENSION", "rowcount": -1},
                {"command": "CREATE SERVER", "rowcount": -1},
            ]
        )
    )
    await svc.create_foreign_server(
        admin,
        name="app_source",
        driver="postgresql",
        uri="postgresql://reader:secret@db:5432/app",
        dialect="postgres",
        confirm_token=pending["confirmation_token"],
    )
    statements = fake_client.execute_calls[-1]["statements"]
    assert statements[0] == "CREATE EXTENSION IF NOT EXISTS adbc_fdw"
    assert statements[1] == (
        'CREATE SERVER "app_source" FOREIGN DATA WRAPPER adbc_fdw '
        "OPTIONS (driver 'postgresql', uri 'postgresql://reader:secret@db:5432/app', "
        "dialect 'postgres')"
    )

    pending = await svc.create_user_mapping(admin, "app_source", "reader", "secret")
    assert pending["preview"]["password"] == "[REDACTED]"
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "CREATE USER MAPPING", "rowcount": -1}])
    )
    await svc.create_user_mapping(
        admin,
        "app_source",
        "reader",
        "secret",
        confirm_token=pending["confirmation_token"],
    )
    assert fake_client.execute_calls[-1]["statements"][0] == (
        'CREATE USER MAPPING FOR CURRENT_USER SERVER "app_source" '
        "OPTIONS (user 'reader', password 'secret')"
    )
    assert "secret" in fake_client.execute_calls[-1]["secrets"]

    pending = await svc.create_foreign_table(
        admin,
        name="remote_users",
        server="app_source",
        remote_schema="public",
        remote_table="users",
        columns=[
            {"name": "id", "type": "bigint"},
            {"name": "amount", "type": "numeric(20,4)"},
        ],
    )
    assert pending["status"] == "confirmation_required"
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "CREATE FOREIGN TABLE", "rowcount": -1}])
    )
    await svc.create_foreign_table(
        admin,
        name="remote_users",
        server="app_source",
        remote_schema="public",
        remote_table="users",
        columns=[
            {"name": "id", "type": "bigint"},
            {"name": "amount", "type": "numeric(20,4)"},
        ],
        confirm_token=pending["confirmation_token"],
    )
    assert fake_client.execute_calls[-1]["statements"][0] == (
        'CREATE FOREIGN TABLE "public"."remote_users" ("id" bigint, "amount" numeric(20,4)) '
        "SERVER \"app_source\" OPTIONS (schema_name 'public', table_name 'users')"
    )
    with pytest.raises(ToolError, match="unsafe column type"):
        await svc.create_foreign_table(
            admin,
            name="bad",
            server="app_source",
            remote_schema="public",
            remote_table="users",
            columns=[{"name": "id", "type": "bigint); DROP TABLE x; --"}],
        )

    pending = await svc.drop_foreign_table(admin, "remote_users")
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "DROP FOREIGN TABLE", "rowcount": -1}])
    )
    await svc.drop_foreign_table(
        admin, "remote_users", confirm_token=pending["confirmation_token"]
    )
    assert fake_client.execute_calls[-1]["statements"] == [
        'DROP FOREIGN TABLE "public"."remote_users"'
    ]

    pending = await svc.drop_foreign_server(admin, "app_source", cascade=True)
    fake_client.execute_results.append(
        ExecuteResult(results=[{"command": "DROP SERVER", "rowcount": -1}])
    )
    await svc.drop_foreign_server(
        admin, "app_source", cascade=True, confirm_token=pending["confirmation_token"]
    )
    assert fake_client.execute_calls[-1]["statements"] == [
        'DROP SERVER "app_source" CASCADE'
    ]
