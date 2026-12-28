# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import time

import pytest
from fastmcp.exceptions import ToolError

from lakesoul_mcp.auth import Principal
from lakesoul_mcp.security import (
    ConfirmationManager,
    classify_execute_sql,
    classify_incremental_sql,
    extract_secrets_from_connection,
    quote_ident,
    quote_literal,
    redact_connection,
    redact_data,
    redact_text,
    render_relation_name,
    validate_read_only_sql,
)


def test_identifier_and_literal_quoting():
    assert quote_ident('a"b') == '"a""b"'
    assert quote_literal("a'b") == "'a''b'"
    assert quote_literal("a\\b").startswith("E")
    assert render_relation_name("public.users") == '"public"."users"'
    with pytest.raises(ToolError):
        quote_ident("")
    with pytest.raises(ToolError):
        render_relation_name("a.b.c")


def test_redaction_hides_credentials():
    dsn = "postgresql://reader:s3cret@db.example:5432/app"
    text = f"failed to connect to {dsn} password='hunter2' CONNECTION 'postgresql://u:p@h/db'"
    redacted = redact_text(text, [dsn])
    assert "s3cret" not in redacted
    assert "hunter2" not in redacted
    assert "postgresql://u:p@h/db" not in redacted
    assert "[REDACTED]" in redacted
    assert redact_connection(dsn) == "postgresql://db.example:5432/app"
    assert "s3cret" not in redact_data({"url": dsn}, [dsn])["url"]
    assert "s3cret" in extract_secrets_from_connection(dsn)


def test_read_only_sql_guard():
    assert validate_read_only_sql("SELECT 'delete' FROM t")[0].first_word == "SELECT"
    assert (
        validate_read_only_sql("WITH x AS (SELECT 1) SELECT * FROM x")[0].first_word
        == "WITH"
    )
    with pytest.raises(ToolError):
        validate_read_only_sql("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x")
    with pytest.raises(ToolError):
        validate_read_only_sql("DELETE FROM t")
    with pytest.raises(ToolError):
        validate_read_only_sql("SELECT 1; DROP TABLE t")


def test_execute_sql_guard():
    statements = classify_execute_sql("INSERT INTO t VALUES (1); UPDATE t SET a = 2")
    assert [s.first_word for s in statements] == ["INSERT", "UPDATE"]
    assert not any(s.is_ddl for s in statements)

    ddl = classify_execute_sql("CREATE TABLE t (id bigint primary key)")
    assert ddl[0].is_ddl and ddl[0].needs_confirmation

    blocked = [
        "GRANT SELECT ON t TO alice",
        "REVOKE SELECT ON t FROM alice",
        "CREATE USER alice",
        "CREATE ROLE r",
        "CREATE SUBSCRIPTION s CONNECTION 'postgresql://x' PUBLICATION p",
        "CREATE SERVER s FOREIGN DATA WRAPPER adbc_fdw OPTIONS (driver 'x')",
        "CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS (user 'u', password 'p')",
        "CREATE FOREIGN TABLE f (id bigint) SERVER s",
        "CREATE EXTENSION adbc_fdw",
        "CREATE INDEX i ON t USING hnsw (embedding)",
        "REINDEX TABLE t",
        "SELECT lakesoul_drop_vector_index('t','default','c',false,true,0,false,true)",
        "ALTER TABLE t SET (vector_index_columns = '[]')",
    ]
    for sql in blocked:
        with pytest.raises(ToolError, match="not allowed"):
            classify_execute_sql(sql)
    with pytest.raises(ToolError):
        classify_execute_sql("SELECT 1")
    with pytest.raises(ToolError):
        classify_execute_sql("SET statement_timeout = 1")


def test_incremental_sql_guard():
    assert (
        classify_incremental_sql("INSERT INTO t SELECT * FROM s")[0].first_word
        == "INSERT"
    )
    for sql in (
        "SELECT * FROM t",
        "DELETE FROM t",
        "INSERT INTO t VALUES (1)",
        "INSERT INTO t SELECT * FROM s; DROP TABLE t",
    ):
        with pytest.raises(ToolError):
            classify_incremental_sql(sql)


def test_confirmation_token_binding_and_replay():
    manager = ConfirmationManager("confirm-secret", ttl_seconds=60)
    alice = Principal("alice", "team_a", "admin", 9999999999, "token")
    bob = Principal("bob", "team_a", "admin", 9999999999, "token")
    args = {"sql": "DROP TABLE t"}

    token, exp = manager.issue("lakesoul_execute", alice, args)
    assert exp > int(time.time())
    manager.verify("lakesoul_execute", alice, args, token)
    with pytest.raises(ToolError, match="already been used"):
        manager.verify("lakesoul_execute", alice, args, token)
    with pytest.raises(ToolError, match="different user"):
        manager.verify("lakesoul_execute", bob, args, token)
    with pytest.raises(ToolError, match="different tool"):
        manager.verify("lakesoul_drop_subscription", alice, args, token)
    with pytest.raises(ToolError, match="does not match"):
        manager.verify("lakesoul_execute", alice, {"sql": "DROP TABLE other"}, token)

    expired = ConfirmationManager("confirm-secret", ttl_seconds=-1)
    token, _ = expired.issue("lakesoul_execute", alice, args)
    with pytest.raises(ToolError, match="expired"):
        expired.verify("lakesoul_execute", alice, args, token)


def test_require_returns_preview_without_token():
    manager = ConfirmationManager("confirm-secret")
    alice = Principal("alice", "team_a", "admin", 9999999999, "token")
    pending = manager.require(
        "lakesoul_drop_subscription",
        alice,
        {"subscription_id": "s"},
        None,
        {"sql": "DROP SUBSCRIPTION s"},
    )
    assert pending is not None
    assert pending["status"] == "confirmation_required"
    assert pending["tool"] == "lakesoul_drop_subscription"
    assert "confirmation_token" in pending
