// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Row-level security contracts against the real pg-wire server.

use std::pin::pin;

use crate::support;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::SinkExt;
use tokio_postgres::Client;

use crate::support::{Harness, RBAC_TEAM_A};

fn unique(tag: &str) -> String {
    format!("rls_{tag}_{}", uuid::Uuid::new_v4().simple())
}

async fn connect_as(
    h: &Harness,
    label: &str,
    database: &str,
    user: &str,
    token: &str,
) -> Result<Client> {
    h.ensure_token_user(token).await?;
    let config = h.lake_config_as(database, user, Some(token));
    h.connect_attempt(&config)
        .await?
        .with_context(|| format!("{label}: connect as {user}"))
}

async fn count(client: &Client, table: &str) -> Result<i64> {
    let row = client
        .query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .await?;
    Ok(row.get(0))
}

async fn sqlstate(client: &Client, sql: &str) -> Result<String> {
    match client.simple_query(sql).await {
        Ok(_) => anyhow::bail!("{sql}: expected a server error"),
        Err(error) => Ok(error
            .as_db_error()
            .map(|db| db.code().code().to_string())
            .unwrap_or_else(|| format!("client-side: {error}"))),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn row_policy_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("basic");

            let alice =
                connect_as(h, "rls-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 1), (2, 2)"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY only_one ON {table} FOR SELECT USING (val = 1)"
                ))
                .await?;

            let bob = connect_as(h, "rls-bob", &namespace, "bob", &bob_token).await?;
            ensure!(
                count(&bob, &table).await? == 1,
                "bob saw every row despite the policy"
            );
            ensure!(
                count(&alice, &table).await? == 2,
                "the owner should bypass RLS before FORCE"
            );

            alice
                .batch_execute(&format!("ALTER TABLE {table} FORCE ROW LEVEL SECURITY"))
                .await?;
            ensure!(
                count(&alice, &table).await? == 1,
                "FORCE should make the owner subject to the policy"
            );

            bob.batch_execute("SET row_security = off").await?;
            ensure!(
                sqlstate(&bob, &format!("SELECT count(*) FROM {table}")).await?
                    == "42501",
                "row_security=off must be refused for a subject table"
            );
            bob.batch_execute("SET row_security = on").await?;

            alice
                .batch_execute(&format!("ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"))
                .await?;
            // bob's ACL view is refreshed on a five-second TTL. A new
            // connection refreshes the shared (user, domain) entry at once.
            let bob2 = connect_as(h, "rls-bob-2", &namespace, "bob", &bob_token).await?;
            ensure!(
                count(&bob2, &table).await? == 2,
                "disabling RLS should expose every row again"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// `pg_class.relacl` lists every explicit table grant and `pg_attribute.attacl`
/// lists the explicit column grants, not just the session user's entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relacl_and_attacl_reflect_explicit_grants() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("relacl");

            let alice =
                connect_as(h, "relacl-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "GRANT SELECT ON {table} TO bob WITH GRANT OPTION"
                ))
                .await?;
            alice
                .batch_execute(&format!("GRANT SELECT (val) ON {table} TO carol"))
                .await?;

            let relacl: Option<String> = alice
                .query_one(
                    "SELECT relacl FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                relacl.as_deref() == Some("{alice=arwdD/alice,bob=r*/alice}"),
                "owner relacl with explicit grants: {relacl:?}"
            );
            let attacl: Option<String> = alice
                .query_one(
                    "SELECT a.attacl FROM pg_catalog.pg_attribute a \
                     JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                     WHERE c.relname = $1 AND a.attname = 'val'",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                attacl.as_deref() == Some("{carol=r/alice}"),
                "explicit column grant attacl: {attacl:?}"
            );
            let attacl: Option<String> = alice
                .query_one(
                    "SELECT a.attacl FROM pg_catalog.pg_attribute a \
                     JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                     WHERE c.relname = $1 AND a.attname = 'id'",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                attacl.is_none(),
                "table-level grant must not populate attacl: {attacl:?}"
            );

            let bob = connect_as(h, "relacl-bob", &namespace, "bob", &bob_token).await?;
            let relacl: Option<String> = bob
                .query_one(
                    "SELECT relacl FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                relacl.as_deref() == Some("{bob=r*/alice}"),
                "grantee relacl: {relacl:?}"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_roles_and_with_check() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("write");

            let alice =
                connect_as(h, "rls-write-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY own_rows ON {table} FOR ALL TO bob \
                     USING (val = 1) WITH CHECK (val = 1)"
                ))
                .await?;
            alice
                .batch_execute(&format!("GRANT INSERT ON {table} TO bob"))
                .await?;

            let bob =
                connect_as(h, "rls-write-bob", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!("INSERT INTO {table} VALUES (1, 1)"))
                .await?;
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} VALUES (2, 2)")).await?
                    == "42501",
                "WITH CHECK must reject a row outside the policy"
            );
            ensure!(
                count(&bob, &table).await? == 1,
                "bob should see only the row his policy allows"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn on_conflict_do_nothing_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("conflict");

            let alice =
                connect_as(h, "rls-conflict-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 1)"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY own_rows ON {table} FOR ALL TO bob \
                     USING (val = 1) WITH CHECK (val = 1)"
                ))
                .await?;
            alice
                .batch_execute(&format!("GRANT INSERT ON {table} TO bob"))
                .await?;

            let bob =
                connect_as(h, "rls-conflict-bob", &namespace, "bob", &bob_token).await?;
            // A conflicting row is skipped: PostgreSQL allows DO NOTHING
            // under RLS, it needs no SELECT or UPDATE policy.
            let rows = bob
                .execute(
                    &format!(
                        "INSERT INTO {table} VALUES (1, 1) \
                         ON CONFLICT (id) DO NOTHING"
                    ),
                    &[],
                )
                .await?;
            ensure!(rows == 0, "a conflicting row should be skipped, got {rows}");
            // A non-conflicting row still passes the INSERT WITH CHECK.
            let rows = bob
                .execute(
                    &format!(
                        "INSERT INTO {table} VALUES (2, 1) \
                         ON CONFLICT (id) DO NOTHING"
                    ),
                    &[],
                )
                .await?;
            ensure!(rows == 1, "a new row should be inserted, got {rows}");
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "INSERT INTO {table} VALUES (3, 2) \
                         ON CONFLICT (id) DO NOTHING"
                    )
                )
                .await?
                    == "42501",
                "WITH CHECK must still reject a new row outside the policy"
            );
            // DO UPDATE applies the same INSERT/UPDATE policies: the
            // conflicting row is visible under `USING (val = 1)` and the new
            // row satisfies `WITH CHECK (val = 1)`.
            let rows = bob
                .execute(
                    &format!(
                        "INSERT INTO {table} VALUES (2, 1) \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                rows == 1,
                "a visible conflicting row should be updated, got {rows}"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn column_privileges_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("columns");

            let alice =
                connect_as(h, "rls-col-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await?;
            // Suppress the same-domain default ro, then expose one column.
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM PUBLIC"))
                .await?;
            alice
                .batch_execute(&format!("GRANT SELECT (val) ON {table} TO bob"))
                .await?;

            let bob = connect_as(h, "rls-col-bob", &namespace, "bob", &bob_token).await?;
            let rows = bob.query(&format!("SELECT val FROM {table}"), &[]).await?;
            ensure!(rows.len() == 2, "bob should read the granted column");
            ensure!(
                sqlstate(&bob, &format!("SELECT id FROM {table}")).await? == "42501",
                "a column without SELECT must be denied"
            );
            ensure!(
                sqlstate(&bob, &format!("SELECT * FROM {table}")).await? == "42501",
                "SELECT * needs every column"
            );
            ensure!(
                count(&bob, &table).await? == 2,
                "count(*) only needs some read access"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn row_policy_update_and_delete() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("mutate");

            let alice =
                connect_as(h, "rls-mut-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 1), (2, 2)"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY visible_one ON {table} FOR ALL TO bob \
                     USING (val = 1) WITH CHECK (val = 1)"
                ))
                .await?;
            alice
                .batch_execute(&format!("GRANT UPDATE, DELETE ON {table} TO bob"))
                .await?;

            let bob = connect_as(h, "rls-mut-bob", &namespace, "bob", &bob_token).await?;
            // The unseen row is outside the UPDATE policy: no rows affected.
            bob.batch_execute(&format!("UPDATE {table} SET val = 1 WHERE id = 2"))
                .await?;
            // The visible row passes WITH CHECK.
            bob.batch_execute(&format!("UPDATE {table} SET val = 1 WHERE id = 1"))
                .await?;
            // The same visible row with a failing check is refused.
            ensure!(
                sqlstate(&bob, &format!("UPDATE {table} SET val = 2 WHERE id = 1"))
                    .await?
                    == "42501",
                "UPDATE WITH CHECK must reject the new row"
            );
            // Check the command tag and the owner's view: bob's count alone
            // cannot distinguish a hidden row from a deleted one.
            let deleted = bob
                .execute(&format!("DELETE FROM {table} WHERE id = 2"), &[])
                .await?;
            ensure!(deleted == 0, "DELETE must not match the invisible row");
            ensure!(
                count(&alice, &table).await? == 2,
                "DELETE must leave the invisible row in the published table"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn column_update_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("col_update");

            let alice =
                connect_as(h, "rls-colup-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await?;
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM PUBLIC"))
                .await?;
            alice
                .batch_execute(&format!(
                    "GRANT SELECT (id, val), UPDATE (val) ON {table} TO bob"
                ))
                .await?;

            let bob =
                connect_as(h, "rls-colup-bob", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!("UPDATE {table} SET val = 11 WHERE id = 1"))
                .await?;
            ensure!(
                sqlstate(&bob, &format!("UPDATE {table} SET id = 9 WHERE id = 1"))
                    .await?
                    == "42501",
                "UPDATE on a column without UPDATE privilege must be denied"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn column_insert_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("col_insert");

            let alice =
                connect_as(h, "rls-colins-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (a BIGINT NOT NULL PRIMARY KEY, b BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM PUBLIC"))
                .await?;
            alice
                .batch_execute(&format!("GRANT INSERT (a), SELECT (a) ON {table} TO bob"))
                .await?;

            let bob =
                connect_as(h, "rls-colins-bob", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!("INSERT INTO {table} (a) VALUES (1)"))
                .await?;
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} (a, b) VALUES (2, 2)"))
                    .await?
                    == "42501",
                "INSERT on a column without INSERT privilege must be denied"
            );
            // DO NOTHING RETURNING needs INSERT on the written columns and
            // SELECT only on the columns it returns.
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} (a) VALUES (1) \
                         ON CONFLICT (a) DO NOTHING RETURNING a"
                    ),
                    &[],
                )
                .await
                .context("do-nothing column conflict")?;
            ensure!(rows.is_empty(), "a conflicting row must not be returned");
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} (a) VALUES (3) \
                         ON CONFLICT (a) DO NOTHING RETURNING a"
                    ),
                    &[],
                )
                .await
                .context("do-nothing column fresh insert")?;
            ensure!(
                rows.len() == 1 && rows[0].get::<_, i64>(0) == 3,
                "a fresh row must be returned: {rows:?}"
            );
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "INSERT INTO {table} (a) VALUES (4) \
                         ON CONFLICT (a) DO NOTHING RETURNING b"
                    )
                )
                .await?
                    == "42501",
                "RETURNING a column without SELECT privilege must be denied"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_plan_replans_after_policy_change() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("replan");

            let alice =
                connect_as(h, "rls-replan-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES (1, 1), (2, 2), (3, 2)"
                ))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY only_one ON {table} FOR SELECT USING (val = 1)"
                ))
                .await?;

            let bob =
                connect_as(h, "rls-replan-bob", &namespace, "bob", &bob_token).await?;
            let prepared = bob
                .prepare(&format!("SELECT count(*) FROM {table}"))
                .await?;
            let rows: i64 = bob.query_one(&prepared, &[]).await?.get(0);
            ensure!(
                rows == 1,
                "initial policy should expose one row, got {rows}"
            );

            alice
                .batch_execute(&format!(
                    "ALTER POLICY only_one ON {table} USING (val = 2)"
                ))
                .await?;
            // A new connection refreshes the shared (user, domain) ACL entry;
            // bob's prepared statement must notice the new policy version and
            // replan from SQL.
            let bob2 =
                connect_as(h, "rls-replan-bob-2", &namespace, "bob", &bob_token).await?;
            let rows: i64 = bob.query_one(&prepared, &[]).await?.get(0);
            ensure!(
                rows == 2,
                "the prepared statement kept the old policy (got {rows})"
            );
            ensure!(
                count(&bob2, &table).await? == 2,
                "the refreshed connection sees the new policy"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_from_respects_insert_policy() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("copy");

            let alice =
                connect_as(h, "rls-copy-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY insert_one ON {table} FOR INSERT TO bob \
                     WITH CHECK (val = 1)"
                ))
                .await?;
            alice
                .batch_execute(&format!("GRANT INSERT ON {table} TO bob"))
                .await?;

            let bob =
                connect_as(h, "rls-copy-bob", &namespace, "bob", &bob_token).await?;
            let mut sink = pin!(
                bob.copy_in(&format!("COPY {table} (id, val) FROM STDIN"))
                    .await
                    .context("start allowed COPY")?
            );
            sink.send(Bytes::from_static(b"1\t1\n"))
                .await
                .context("send allowed COPY row")?;
            let rows = sink.finish().await.context("finish allowed COPY")?;
            ensure!(rows == 1, "allowed COPY wrote {rows} rows, expected 1");

            let mut sink = pin!(
                bob.copy_in(&format!("COPY {table} (id, val) FROM STDIN"))
                    .await
                    .context("start rejected COPY")?
            );
            sink.send(Bytes::from_static(b"2\t2\n"))
                .await
                .context("send rejected COPY row")?;
            match sink.finish().await {
                Ok(rows) => {
                    anyhow::bail!("COPY bypassed WITH CHECK and wrote {rows} rows")
                }
                Err(error) => {
                    let db = error
                        .as_db_error()
                        .context("COPY rejection should be a server error")?;
                    ensure!(
                        db.code().code() == "42501",
                        "COPY gave {} ({}), expected 42501",
                        db.code().code(),
                        db.message()
                    );
                }
            }
            ensure!(
                count(&alice, &table).await? == 1,
                "the rejected COPY row must not be committed"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_can_use_current_user_and_current_setting() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("identity");

            let alice =
                connect_as(h, "rls-id-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, owner TEXT)"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES (1, 'alice'), (2, 'bob')"
                ))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY own_row ON {table} FOR SELECT \
                     USING (owner = current_user AND \
                            current_setting('lakesoul.current_domain') = '{RBAC_TEAM_A}')"
                ))
                .await?;

            let bob = connect_as(h, "rls-id-bob", &namespace, "bob", &bob_token).await?;
            let row = bob
                .query_one(&format!("SELECT owner FROM {table}"), &[])
                .await?;
            ensure!(
                row.get::<_, String>(0) == "bob",
                "current_user should select bob's row only"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_columns_need_no_column_grant() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("policycols");

            let alice =
                connect_as(h, "rls-pcols-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} \
                     (id BIGINT NOT NULL PRIMARY KEY, tenant TEXT, \
                      archived BOOLEAN, body TEXT)"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES \
                     (1, 'a', false, 'x'), (2, 'a', true, 'y')"
                ))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY visible ON {table} FOR SELECT \
                     USING (archived = false)"
                ))
                .await?;
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM PUBLIC"))
                .await?;
            alice
                .batch_execute(&format!("GRANT SELECT (id, tenant) ON {table} TO bob"))
                .await?;

            let bob =
                connect_as(h, "rls-pcols-bob", &namespace, "bob", &bob_token).await?;
            // `archived` is read by the policy only: no grant is needed.
            let rows = bob
                .query(&format!("SELECT id, tenant FROM {table}"), &[])
                .await
                .context("policy column read")?;
            ensure!(
                rows.len() == 1,
                "the policy should filter the archived row: {rows:?}"
            );
            // `count(*)` has no statement columns of its own; the policy
            // columns must still be readable and the row count filtered.
            let count: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(count == 1, "count(*) should apply the policy: {count}");
            // A prepared statement runs the optimizer on later executions
            // without re-running the analyzer; the exemption must survive.
            let prepared = bob
                .prepare(&format!("SELECT id, tenant FROM {table}"))
                .await?;
            for attempt in 0..2 {
                let rows = bob
                    .query(&prepared, &[])
                    .await
                    .with_context(|| format!("prepared execution {attempt}"))?;
                ensure!(rows.len() == 1, "prepared rows on attempt {attempt}");
            }
            // Naming the policy column explicitly is a user read and needs
            // its own grant.
            ensure!(
                sqlstate(&bob, &format!("SELECT archived FROM {table}")).await?
                    == "42501",
                "an explicitly selected policy column still needs SELECT"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_compat_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("catalog");

            let alice =
                connect_as(h, "rls-cat-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 1), (2, 2)"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY only_one ON {table} FOR SELECT USING (val = 1)"
                ))
                .await?;

            let bob = connect_as(h, "rls-cat-bob", &namespace, "bob", &bob_token).await?;
            let row = bob
                .query_one(
                    "SELECT relrowsecurity, relforcerowsecurity \
                     FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&table],
                )
                .await
                .context("pg_class RLS flags")?;
            ensure!(row.get::<_, bool>(0), "relrowsecurity should be true");
            ensure!(
                !row.get::<_, bool>(1),
                "relforcerowsecurity should be false before FORCE"
            );

            let row = bob
                .query_one(
                    "SELECT policyname, permissive, cmd, qual \
                     FROM pg_catalog.pg_policies WHERE tablename = $1",
                    &[&table],
                )
                .await
                .context("pg_policies row")?;
            ensure!(row.get::<_, String>(0) == "only_one");
            ensure!(row.get::<_, String>(1) == "PERMISSIVE");
            ensure!(row.get::<_, String>(2) == "SELECT");
            ensure!(row.get::<_, String>(3) == "val = 1");

            let row = bob
                .query_one(
                    "SELECT polname, polcmd, polpermissive \
                     FROM pg_catalog.pg_policy WHERE polname = 'only_one'",
                    &[],
                )
                .await
                .context("pg_policy row")?;
            ensure!(row.get::<_, String>(0) == "only_one");
            ensure!(row.get::<_, String>(1) == "r");
            ensure!(row.get::<_, bool>(2));
            let roles: Vec<i32> = bob
                .query_one(
                    "SELECT polroles FROM pg_catalog.pg_policy WHERE polname = 'only_one'",
                    &[],
                )
                .await
                .context("pg_policy polroles")?
                .get(0);
            ensure!(
                roles == vec![0],
                "PUBLIC polroles must be the zero OID: {roles:?}"
            );
            let roles: Vec<String> = bob
                .query_one(
                    "SELECT roles FROM pg_catalog.pg_policies \
                     WHERE policyname = 'only_one'",
                    &[],
                )
                .await
                .context("pg_policies roles")?
                .get(0);
            ensure!(
                roles == vec!["PUBLIC".to_string()],
                "PUBLIC pg_policies roles: {roles:?}"
            );
            let qual: String = bob
                .query_one(
                    "SELECT pg_get_expr(polqual, 0) FROM pg_catalog.pg_policy \
                     WHERE polname = 'only_one'",
                    &[],
                )
                .await?
                .get(0);
            ensure!(qual == "val = 1", "pg_get_expr should pass policy text");

            // psql's `\d` policy query, sent verbatim: the server rewrites it
            // past the compatibility blacklist and filters by the relation OID
            // read from `pg_class`.
            let relid: u32 = bob
                .query_one(
                    "SELECT oid FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&table],
                )
                .await?
                .get(0);
            let psql_policy = format!(
                "SELECT pol.polname, pol.polpermissive,\n\
                 CASE WHEN pol.polroles = '{{0}}' THEN NULL ELSE \
                 pg_catalog.array_to_string(array(select rolname from \
                 pg_catalog.pg_roles where oid = any (pol.polroles) order by 1),',') END,\n\
                 pg_catalog.pg_get_expr(pol.polqual, pol.polrelid),\n\
                 pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid),\n\
                 CASE pol.polcmd\n\
                 WHEN 'r' THEN 'SELECT'\n\
                 WHEN 'a' THEN 'INSERT'\n\
                 WHEN 'w' THEN 'UPDATE'\n\
                 WHEN 'd' THEN 'DELETE'\n\
                 END AS cmd\n\
                 FROM pg_catalog.pg_policy pol\n\
                 WHERE pol.polrelid = '{relid}' ORDER BY 1"
            );
            let row = bob
                .query_one(&psql_policy, &[])
                .await
                .context("psql policy query")?;
            ensure!(row.get::<_, String>(0) == "only_one");
            ensure!(row.get::<_, bool>(1), "policy should be permissive");
            ensure!(
                row.get::<_, Option<String>>(2).is_none(),
                "PUBLIC policy roles should render as NULL"
            );
            ensure!(row.get::<_, String>(3) == "val = 1");
            ensure!(row.get::<_, Option<String>>(4).is_none());
            ensure!(row.get::<_, String>(5) == "SELECT");

            // information_schema.column_privileges: a table-level read covers
            // every column of the relation.
            let rows = bob
                .query(
                    "SELECT grantor, grantee, table_catalog, table_schema, \
                            column_name, privilege_type, is_grantable \
                     FROM information_schema.column_privileges \
                     WHERE table_name = $1 ORDER BY column_name, privilege_type",
                    &[&table],
                )
                .await
                .context("column_privileges rows")?;
            ensure!(rows.len() == 2, "expected SELECT on both columns: {rows:?}");
            ensure!(rows[0].get::<_, String>(4) == "id");
            ensure!(rows[0].get::<_, String>(5) == "SELECT");
            ensure!(rows[1].get::<_, String>(4) == "val");
            ensure!(rows[1].get::<_, String>(5) == "SELECT");
            ensure!(rows[0].get::<_, String>(0) == "alice");
            ensure!(rows[0].get::<_, String>(1) == "bob");
            ensure!(rows[0].get::<_, String>(2) == namespace);
            ensure!(rows[0].get::<_, String>(3) == "public");
            ensure!(rows[0].get::<_, String>(6) == "NO");

            // The owner sees the full column privilege set.
            let rows = alice
                .query(
                    "SELECT column_name, privilege_type \
                     FROM information_schema.column_privileges \
                     WHERE table_name = $1 ORDER BY column_name, privilege_type",
                    &[&table],
                )
                .await?;
            ensure!(rows.len() == 6, "owner column privileges: {rows:?}");

            // pg_class.relacl renders the session user's table-level grant.
            let relacl: Option<String> = bob
                .query_one(
                    "SELECT relacl FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                relacl.as_deref() == Some("{bob=r/alice}"),
                "bob relacl: {relacl:?}"
            );
            let relacl: Option<String> = alice
                .query_one(
                    "SELECT relacl FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                relacl.as_deref() == Some("{alice=arwdD/alice}"),
                "owner relacl: {relacl:?}"
            );

            // information_schema.table_privileges lists table-level grants.
            let rows = bob
                .query(
                    "SELECT privilege_type \
                     FROM information_schema.table_privileges \
                     WHERE table_name = $1 ORDER BY privilege_type",
                    &[&table],
                )
                .await
                .context("bob table_privileges")?;
            ensure!(
                rows.len() == 1 && rows[0].get::<_, String>(0) == "SELECT",
                "bob table privileges: {rows:?}"
            );
            let rows = bob
                .query(
                    "SELECT privilege_type, with_hierarchy \
                     FROM information_schema.role_table_grants \
                     WHERE table_name = $1 ORDER BY privilege_type",
                    &[&table],
                )
                .await
                .context("bob role_table_grants")?;
            ensure!(
                rows.len() == 1
                    && rows[0].get::<_, String>(0) == "SELECT"
                    && rows[0].get::<_, String>(1) == "NO",
                "bob role table grants: {rows:?}"
            );
            let rows = bob
                .query(
                    "SELECT column_name, privilege_type \
                     FROM information_schema.role_column_grants \
                     WHERE table_name = $1 ORDER BY column_name, privilege_type",
                    &[&table],
                )
                .await
                .context("bob role_column_grants")?;
            ensure!(
                rows.len() == 2
                    && rows[0].get::<_, String>(1) == "SELECT"
                    && rows[1].get::<_, String>(1) == "SELECT",
                "bob role column grants: {rows:?}"
            );
            let rows = alice
                .query(
                    "SELECT privilege_type \
                     FROM information_schema.table_privileges \
                     WHERE table_name = $1 ORDER BY privilege_type",
                    &[&table],
                )
                .await?;
            let owner_privileges: Vec<String> =
                rows.iter().map(|row| row.get(0)).collect();
            ensure!(
                owner_privileges
                    == [
                        "DELETE".to_string(),
                        "INSERT".to_string(),
                        "SELECT".to_string(),
                        "TRUNCATE".to_string(),
                        "UPDATE".to_string(),
                    ],
                "owner table privileges: {owner_privileges:?}"
            );

            let row = bob
                .query_one(
                    "SELECT has_table_privilege($1, 'SELECT'), \
                            has_column_privilege($1, 'val', 'SELECT'), \
                            has_any_column_privilege($1, 'SELECT')",
                    &[&table],
                )
                .await
                .context("has_*_privilege")?;
            ensure!(row.get::<_, bool>(0), "table SELECT should be granted");
            ensure!(row.get::<_, bool>(1), "column SELECT should be granted");
            ensure!(row.get::<_, bool>(2), "any-column SELECT should be granted");

            alice
                .batch_execute(&format!("ALTER TABLE {table} FORCE ROW LEVEL SECURITY"))
                .await?;
            let row = alice
                .query_one(
                    "SELECT relforcerowsecurity FROM pg_catalog.pg_class \
                     WHERE relname = $1",
                    &[&table],
                )
                .await?;
            ensure!(
                row.get::<_, bool>(0),
                "relforcerowsecurity should be true after FORCE"
            );

            // A column-only user: table-level SELECT is false, the granted
            // column is true, the other column is false.
            let columns = unique("catalog_cols");
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {columns} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("REVOKE ALL ON {columns} FROM PUBLIC"))
                .await?;
            alice
                .batch_execute(&format!("GRANT SELECT (val) ON {columns} TO bob"))
                .await?;
            // Refresh bob's ACL view after the out-of-band-equivalent grant
            // sequence above; a new connection refreshes the shared entry.
            let bob2 =
                connect_as(h, "rls-cat-bob-2", &namespace, "bob", &bob_token).await?;
            let row = bob2
                .query_one(
                    "SELECT has_table_privilege($1, 'SELECT'), \
                            has_column_privilege($1, 'val', 'SELECT'), \
                            has_column_privilege($1, 'id', 'SELECT'), \
                            has_any_column_privilege($1, 'SELECT')",
                    &[&columns],
                )
                .await?;
            ensure!(
                !row.get::<_, bool>(0),
                "table-level SELECT must be false for a column-only grant"
            );
            ensure!(row.get::<_, bool>(1), "granted column SELECT");
            ensure!(!row.get::<_, bool>(2), "denied column SELECT");
            ensure!(row.get::<_, bool>(3), "any-column SELECT");

            // Only the column grant is listed, not the table's other columns.
            let rows = bob2
                .query(
                    "SELECT column_name, privilege_type \
                     FROM information_schema.column_privileges \
                     WHERE table_name = $1 ORDER BY column_name, privilege_type",
                    &[&columns],
                )
                .await
                .context("column-only column_privileges")?;
            ensure!(
                rows.len() == 1,
                "a column-only user should see one privilege: {rows:?}"
            );
            ensure!(rows[0].get::<_, String>(0) == "val");
            ensure!(rows[0].get::<_, String>(1) == "SELECT");

            let attacl: Option<String> = bob2
                .query_one(
                    "SELECT a.attacl FROM pg_catalog.pg_attribute a \
                     JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                     WHERE c.relname = $1 AND a.attname = 'val'",
                    &[&columns],
                )
                .await
                .context("pg_attribute.attacl")?
                .get(0);
            ensure!(
                attacl.as_deref() == Some("{bob=r/alice}"),
                "column-only attacl: {attacl:?}"
            );
            let attacl: Option<String> = bob2
                .query_one(
                    "SELECT a.attacl FROM pg_catalog.pg_attribute a \
                     JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                     WHERE c.relname = $1 AND a.attname = 'id'",
                    &[&columns],
                )
                .await?
                .get(0);
            ensure!(
                attacl.is_none(),
                "ungranted column attacl: {attacl:?}"
            );

            // A column-only grant has no table-level relacl or
            // table_privileges row.
            let relacl: Option<String> = bob2
                .query_one(
                    "SELECT relacl FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&columns],
                )
                .await?
                .get(0);
            ensure!(relacl.is_none(), "column-only relacl: {relacl:?}");
            let rows = bob2
                .query(
                    "SELECT privilege_type \
                     FROM information_schema.table_privileges \
                     WHERE table_name = $1",
                    &[&columns],
                )
                .await?;
            ensure!(
                rows.is_empty(),
                "a column-only user has no table privileges: {rows:?}"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            alice
                .batch_execute(&format!("DROP TABLE {columns}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// A view caches the logical plan (and therefore the row predicate) when a
/// connection first loads it. Enabling RLS or changing a policy afterwards
/// must invalidate that plan; otherwise a long-lived connection keeps reading
/// rows the new policy hides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_plan_reloads_after_rls_change() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("view_rls");
            let view = unique("view_rls_v");

            let alice =
                connect_as(h, "view-rls-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await?;
            alice
                .batch_execute(&format!("CREATE VIEW {view} AS SELECT id FROM {table}"))
                .await?;

            // Load the view plan before any policy exists.
            let bob =
                connect_as(h, "view-rls-bob", &namespace, "bob", &bob_token).await?;
            ensure!(
                count(&bob, &view).await? == 2,
                "the pre-policy view must expose both rows"
            );

            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY only_one ON {table} FOR SELECT USING (id = 1)"
                ))
                .await?;

            // A new connection refreshes the shared (user, domain) ACL entry,
            // including its monotonic version. Bob's existing connection must
            // notice that version and rebuild the cached view plan.
            let bob2 =
                connect_as(h, "view-rls-bob-2", &namespace, "bob", &bob_token).await?;
            ensure!(
                count(&bob, &view).await? == 1,
                "the cached view plan kept the pre-policy rows"
            );
            ensure!(
                count(&bob2, &view).await? == 1,
                "a fresh connection must see the new policy"
            );

            alice.batch_execute(&format!("DROP VIEW {view}")).await?;
            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// Snapshot tags are table-history writes: a same-domain read-only user must
/// not be able to pin a snapshot or drop a tag (which can delete the snapshot).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_user_cannot_manage_tags() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("tag_acl");

            let alice =
                connect_as(h, "tag-acl-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1)"))
                .await?;

            let bob = connect_as(h, "tag-acl-bob", &namespace, "bob", &bob_token).await?;
            ensure!(
                sqlstate(&bob, &format!("ALTER TABLE {table} CREATE TAG bob_tag"))
                    .await?
                    == "42501",
                "a read-only user must not create a tag"
            );
            ensure!(
                sqlstate(&bob, &format!("ALTER TABLE {table} DROP TAG bob_tag")).await?
                    == "42501",
                "a read-only user must not drop a tag"
            );

            alice
                .batch_execute(&format!("ALTER TABLE {table} CREATE TAG owner_tag"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} DROP TAG owner_tag"))
                .await?;
            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// Row policies on a PostgreSQL-only schema must not leak to a same-named
/// public table, and `pg_policies` must report the real schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_qualified_rls_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let schema = format!("rls_marts_{}", uuid::Uuid::new_v4().simple());
            let table = unique("same");
            let custom = format!("{schema}.{table}");
            let public = table.clone();

            let alice =
                connect_as(h, "schema-rls-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {public} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {custom} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {public} VALUES (1, 1), (2, 2)"))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {custom} VALUES (1, 1), (2, 2)"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {custom} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY only_one ON {custom} FOR SELECT USING (val = 1)"
                ))
                .await?;

            let bob =
                connect_as(h, "schema-rls-bob", &namespace, "bob", &bob_token).await?;
            ensure!(
                count(&bob, &custom).await? == 1,
                "the custom-schema policy did not apply"
            );
            ensure!(
                count(&bob, &public).await? == 2,
                "the custom-schema policy leaked to public.{table}"
            );

            let policies: i64 = bob
                .query_one(
                    &format!(
                        "SELECT count(*) FROM pg_catalog.pg_policies \
                         WHERE schemaname = '{schema}' AND tablename = '{table}'"
                    ),
                    &[],
                )
                .await?
                .get(0);
            ensure!(policies == 1, "pg_policies must report the custom schema");

            alice.batch_execute(&format!("DROP TABLE {custom}")).await?;
            alice.batch_execute(&format!("DROP TABLE {public}")).await?;
            alice
                .batch_execute(&format!("DROP SCHEMA {schema}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// `pg_class.relacl`/`relrowsecurity` and `pg_policy.polrelid` must resolve the
/// relation by (schema, relname). A bare relname lookup leaks the public
/// namesake's ACL/RLS state and gives the policy the wrong OID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_catalog_acl_isolation_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let schema = unique("catalog_schema");
            let table = unique("catalog_same");
            let public = format!("public.{table}");
            let custom = format!("{schema}.{table}");

            let alice =
                connect_as(h, "catalog-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await?;
            for target in [&public, &custom] {
                alice
                    .batch_execute(&format!(
                        "CREATE TABLE {target} (id BIGINT NOT NULL PRIMARY KEY)"
                    ))
                    .await?;
            }
            alice
                .batch_execute(&format!("GRANT SELECT ON {public} TO bob"))
                .await?;
            alice
                .batch_execute(&format!("GRANT UPDATE ON {custom} TO bob"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {custom} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY own_rows ON {custom} USING (id > 0)"
                ))
                .await?;

            let bob = connect_as(h, "catalog-bob", &namespace, "bob", &bob_token).await?;
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            bob.simple_query("SELECT 1").await?;

            let rows = bob
                .query(
                    &format!(
                        "SELECT n.nspname, c.relrowsecurity, c.relacl
                         FROM pg_catalog.pg_class c
                         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                         WHERE c.relname = '{table}'
                           AND n.nspname IN ('public', '{schema}')
                         ORDER BY n.nspname"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                rows.len() == 2,
                "expected public and custom rows, got {rows:?}"
            );
            ensure!(
                rows[0].get::<_, String>(0) == "public",
                "public row must come first"
            );
            ensure!(
                !rows[0].get::<_, bool>(1),
                "public.t must not inherit marts.t's RLS flag"
            );
            ensure!(
                rows[0].get::<_, Option<String>>(2).as_deref() == Some("{bob=r/alice}"),
                "public.t relacl: {:?}",
                rows[0].get::<_, Option<String>>(2)
            );
            ensure!(
                rows[1].get::<_, String>(0) == schema,
                "custom row must be the second row"
            );
            ensure!(
                rows[1].get::<_, bool>(1),
                "marts.t must carry its own RLS flag"
            );
            ensure!(
                rows[1].get::<_, Option<String>>(2).as_deref()
                    == Some("{bob=arwdD/alice}"),
                "marts.t relacl: {:?}",
                rows[1].get::<_, Option<String>>(2)
            );

            let policy: i64 = bob
                .query_one(
                    &format!(
                        "SELECT count(*)
                         FROM pg_catalog.pg_policy p
                         JOIN pg_catalog.pg_class c ON c.oid = p.polrelid
                         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                         WHERE p.polname = 'own_rows'
                           AND c.relname = '{table}'
                           AND n.nspname = '{schema}'"
                    ),
                    &[],
                )
                .await?
                .get(0);
            ensure!(
                policy == 1,
                "pg_policy.polrelid must be the custom table's OID"
            );

            alice.batch_execute(&format!("DROP TABLE {custom}")).await?;
            alice.batch_execute(&format!("DROP TABLE {public}")).await?;
            alice
                .batch_execute(&format!("DROP SCHEMA {schema}"))
                .await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_table_functions_respect_rls_and_column_grants() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let rls_table = unique("vector_rls");
            let column_table = unique("vector_cols");
            let target_table = unique("vector_target");

            let alice =
                connect_as(h, "vector-rls-alice", &namespace, "alice", &alice_token)
                    .await?;

            alice
                .batch_execute(&format!(
                    "CREATE TABLE {rls_table} (\
                       id BIGINT NOT NULL PRIMARY KEY, \
                       vec vector(8) NOT NULL, \
                       tenant TEXT NOT NULL) \
                     WITH (vector_index_columns = \
                           '[{{\"column\":\"vec\",\"dim\":8}}]')"
                ))
                .await
                .context("vector-rls: create table")?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {rls_table} VALUES \
                     (1, '[0,0,0,0,0,0,0,0]'::vector(8), 'a'), \
                     (2, '[1,1,1,1,1,1,1,1]'::vector(8), 'b')"
                ))
                .await
                .context("vector-rls: insert rows")?;
            // Publish through the trusted metadata connection. Alice and Bob
            // still run their queries through the tenant authorization path.
            ensure!(
                h.catch_up_vector_index(&rls_table).await? > 0,
                "vector-rls: maintenance must publish the fixture index"
            );
            alice
                .batch_execute(&format!(
                    "ALTER TABLE {rls_table} ENABLE ROW LEVEL SECURITY"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY vector_rows ON {rls_table} \
                     FOR SELECT TO bob USING (tenant = 'a')"
                ))
                .await?;

            let batch_sql = |table: &str| {
                format!(
                    "SELECT * FROM lakesoul_vector_search_batch(\
                     '{table}', 'vec', '[[0,0,0,0,0,0,0,0]]', 1, 4, 'L2', 'exact')"
                )
            };

            // The owner bypasses RLS without FORCE, so the function itself is
            // usable and the test would fail if the guard rejected every RLS
            // table.
            let owner_rows = alice
                .query(&batch_sql(&rls_table), &[])
                .await
                .context("vector-rls: owner query")?;
            ensure!(
                !owner_rows.is_empty(),
                "the owner should be able to use vector search"
            );

            // Column-only access: the physical scan must not use the vector
            // column when the caller has no table-level SELECT.
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {column_table} (\
                       id BIGINT NOT NULL PRIMARY KEY, \
                       vec vector(8) NOT NULL, \
                       tenant TEXT NOT NULL)"
                ))
                .await
                .context("vector-columns: create table")?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {column_table} VALUES \
                     (1, '[0,0,0,0,0,0,0,0]'::vector(8), 'a'), \
                     (2, '[1,1,1,1,1,1,1,1]'::vector(8), 'b')"
                ))
                .await
                .context("vector-columns: insert rows")?;
            alice
                .batch_execute(&format!("REVOKE ALL ON {column_table} FROM PUBLIC"))
                .await?;
            alice
                .batch_execute(&format!(
                    "GRANT SELECT (id, vec) ON {column_table} TO bob"
                ))
                .await?;

            // A fully readable target for the `_from_table` query-source
            // check: the target must pass, then the RLS query source must
            // fail.
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {target_table} (\
                       id BIGINT NOT NULL PRIMARY KEY, \
                       vec vector(8) NOT NULL) \
                     WITH (vector_index_columns = \
                           '[{{\"column\":\"vec\",\"dim\":8}}]')"
                ))
                .await
                .context("vector-target: create table")?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {target_table} VALUES \
                     (1, '[0,0,0,0,0,0,0,0]'::vector(8))"
                ))
                .await
                .context("vector-target: insert row")?;
            ensure!(
                h.catch_up_vector_index(&target_table).await? > 0,
                "vector-target: maintenance must publish the fixture index"
            );

            // Connect after every ACL/policy change: a new connection loads a
            // fresh ACL view, while an existing one may keep the five-second
            // snapshot from before the DDL.
            let bob =
                connect_as(h, "vector-rls-bob", &namespace, "bob", &bob_token).await?;
            ensure!(
                count(&bob, &rls_table).await? == 1,
                "bob should see only the row allowed by the policy"
            );
            ensure!(
                sqlstate(&bob, &batch_sql(&rls_table)).await? == "0A000",
                "vector search must refuse an RLS table for a subject user"
            );
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "SELECT * FROM lakesoul_vector_search_batch_from_table(\
                         '{target_table}', 'vec', '{rls_table}', 'id', 'vec', \
                         1, 4, 'L2', 'exact')"
                    )
                )
                .await?
                    == "0A000",
                "vector search must refuse an RLS query source"
            );
            bob.query_one(&format!("SELECT count(*) FROM {column_table}"), &[])
                .await
                .context("vector-columns: bob can count")?;
            ensure!(
                sqlstate(&bob, &format!("SELECT tenant FROM {column_table}")).await?
                    == "42501",
                "bob must not read the column outside his grant"
            );
            ensure!(
                sqlstate(&bob, &batch_sql(&column_table)).await? == "42501",
                "vector search must require table-level SELECT"
            );

            alice
                .batch_execute(&format!("DROP TABLE {target_table}"))
                .await?;
            alice
                .batch_execute(&format!("DROP TABLE {rls_table}"))
                .await?;
            alice
                .batch_execute(&format!("DROP TABLE {column_table}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// `RETURNING` is evaluated through the SELECT policy and column grants
/// without filtering the write itself. A row that passes INSERT `WITH CHECK`
/// but fails the SELECT policy is written and not returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returning_under_rls_and_column_grants_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let table = unique("returning");
            let columns = unique("returning_cols");

            let alice =
                connect_as(h, "returning-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (\
                       id BIGINT NOT NULL PRIMARY KEY, \
                       val BIGINT, \
                       tenant TEXT NOT NULL)"
                ))
                .await
                .context("returning: create RLS table")?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await
                .context("returning: enable RLS")?;
            for policy in [
                "CREATE POLICY ins ON {table} FOR INSERT WITH CHECK (true)",
                "CREATE POLICY sel ON {table} FOR SELECT USING (tenant = 'a')",
                "CREATE POLICY upd ON {table} FOR UPDATE \
                 USING (true) WITH CHECK (true)",
            ] {
                alice
                    .batch_execute(&policy.replace("{table}", &table))
                    .await
                    .context("returning: create policy")?;
            }
            alice
                .batch_execute(&format!("GRANT INSERT, UPDATE ON {table} TO bob"))
                .await
                .context("returning: grant writes")?;

            alice
                .batch_execute(&format!(
                    "CREATE TABLE {columns} (\
                       id BIGINT NOT NULL PRIMARY KEY, \
                       val BIGINT, \
                       tenant TEXT NOT NULL)"
                ))
                .await
                .context("returning: create column-ACL table")?;
            alice
                .batch_execute(&format!("REVOKE ALL ON {columns} FROM PUBLIC"))
                .await
                .context("returning: hide column-ACL table")?;
            alice
                .batch_execute(&format!(
                    "GRANT INSERT (id, val, tenant), SELECT (id), \
                     UPDATE (val) ON {columns} TO bob"
                ))
                .await
                .context("returning: grant columns")?;

            // The connection must load the new policies and grants.
            let bob =
                connect_as(h, "returning-bob", &namespace, "bob", &bob_token).await?;

            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} VALUES (1, 10, 'a'), (2, 20, 'b') \
                         RETURNING id"
                    ),
                    &[],
                )
                .await
                .context("returning: INSERT RETURNING under RLS")?;
            ensure!(
                rows.len() == 1 && rows[0].get::<_, i64>(0) == 1,
                "only the row visible to SELECT may be returned: {rows:?}"
            );
            let alice_count: i64 = alice
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(
                alice_count == 2,
                "both inserted rows must be written, got {alice_count}"
            );
            ensure!(
                count(&bob, &table).await? == 1,
                "bob's SELECT policy must still hide the second row"
            );

            let rows = bob
                .query(
                    &format!(
                        "UPDATE {table} SET val = val + 1 WHERE id = 1 \
                         RETURNING id, val"
                    ),
                    &[],
                )
                .await
                .context("returning: UPDATE RETURNING under RLS")?;
            ensure!(
                rows.len() == 1
                    && rows[0].get::<_, i64>(0) == 1
                    && rows[0].get::<_, i64>(1) == 11,
                "the updated visible row must be returned: {rows:?}"
            );

            let rows = bob
                .query(
                    &format!("INSERT INTO {columns} VALUES (1, 10, 'a') RETURNING id"),
                    &[],
                )
                .await
                .context("returning: column grant allows RETURNING id")?;
            ensure!(rows.len() == 1, "RETURNING id must be allowed: {rows:?}");
            ensure!(
                sqlstate(
                    &bob,
                    &format!("INSERT INTO {columns} VALUES (2, 20, 'b') RETURNING val")
                )
                .await?
                    == "42501",
                "RETURNING val must require SELECT on val"
            );
            let rows = bob
                .query(
                    &format!("UPDATE {columns} SET val = 11 WHERE id = 1 RETURNING id"),
                    &[],
                )
                .await
                .context("returning: column grant allows UPDATE RETURNING id")?;
            ensure!(
                rows.len() == 1,
                "UPDATE RETURNING id must be allowed: {rows:?}"
            );
            ensure!(
                sqlstate(
                    &bob,
                    &format!("UPDATE {columns} SET val = 12 WHERE id = 1 RETURNING val")
                )
                .await?
                    == "42501",
                "UPDATE RETURNING val must require SELECT on val"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            alice
                .batch_execute(&format!("DROP TABLE {columns}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// `INSERT ... ON CONFLICT DO NOTHING RETURNING` combines the INSERT policy
/// with the RETURNING SELECT policy only: every proposed row passes INSERT
/// `WITH CHECK`, a conflicting row is skipped without the UPDATE policies, and
/// RETURNING then follows SELECT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn do_nothing_under_rls_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let table = unique("do_nothing_rls");

            let alice =
                connect_as(h, "do-nothing-rls-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (\
                       id BIGINT NOT NULL PRIMARY KEY, \
                       val BIGINT, \
                       tenant TEXT NOT NULL)"
                ))
                .await
                .context("do-nothing-rls: create table")?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await
                .context("do-nothing-rls: enable RLS")?;
            for policy in [
                "CREATE POLICY ins ON {table} FOR INSERT \
                 WITH CHECK (tenant IN ('a', 'b'))",
                "CREATE POLICY sel ON {table} FOR SELECT USING (tenant = 'a')",
                "CREATE POLICY upd ON {table} FOR UPDATE \
                 USING (tenant = 'a') WITH CHECK (tenant = 'a')",
            ] {
                alice
                    .batch_execute(&policy.replace("{table}", &table))
                    .await
                    .context("do-nothing-rls: create policy")?;
            }
            alice
                .batch_execute(&format!("GRANT SELECT, INSERT, UPDATE ON {table} TO bob"))
                .await
                .context("do-nothing-rls: grant")?;
            // A row hidden from bob's SELECT but present for conflict testing.
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (2, 20, 'b')"))
                .await
                .context("do-nothing-rls: seed hidden row")?;

            let bob = connect_as(h, "do-nothing-rls-bob", &namespace, "bob", &bob_token)
                .await?;

            // A fresh visible row is written and returned.
            let messages = bob
                .simple_query(&format!(
                    "INSERT INTO {table} VALUES (1, 10, 'a') \
                     ON CONFLICT (id) DO NOTHING RETURNING id, val"
                ))
                .await
                .context("do-nothing-rls: fresh insert")?;
            let mut returned = 0;
            let mut tag = None;
            for message in &messages {
                match message {
                    tokio_postgres::SimpleQueryMessage::Row(row) => {
                        returned += 1;
                        ensure!(
                            row.get(0) == Some("1") && row.get(1) == Some("10"),
                            "unexpected returned row: {row:?}"
                        );
                    }
                    tokio_postgres::SimpleQueryMessage::CommandComplete(rows) => {
                        tag = Some(*rows);
                    }
                    _ => {}
                }
            }
            ensure!(returned == 1, "the fresh row must be returned");
            ensure!(
                tag == Some(1),
                "the command tag must count one insert: {tag:?}"
            );

            // A conflicting visible row is skipped and not returned.
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} VALUES (1, 11, 'a') \
                         ON CONFLICT (id) DO NOTHING RETURNING id"
                    ),
                    &[],
                )
                .await
                .context("do-nothing-rls: visible conflict")?;
            ensure!(
                rows.is_empty(),
                "a conflicting row must not be returned: {rows:?}"
            );
            let value: i64 = alice
                .query_one(&format!("SELECT val FROM {table} WHERE id = 1"), &[])
                .await?
                .get(0);
            ensure!(value == 10, "the skipped row changed to {value}");

            // DO NOTHING reads the hidden conflicting row (it must be visible
            // for conflict detection) without the UPDATE USING policy: the
            // same key is refused for DO UPDATE above.
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} VALUES (2, 999, 'b') \
                         ON CONFLICT (id) DO NOTHING RETURNING id"
                    ),
                    &[],
                )
                .await
                .context("do-nothing-rls: hidden conflict")?;
            ensure!(
                rows.is_empty(),
                "a hidden conflicting row must be skipped, not returned: {rows:?}"
            );
            let hidden: i64 = alice
                .query_one(&format!("SELECT val FROM {table} WHERE id = 2"), &[])
                .await?
                .get(0);
            ensure!(hidden == 20, "the hidden row changed to {hidden}");

            // INSERT WITH CHECK still runs for a conflicting proposed row.
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "INSERT INTO {table} VALUES (2, 999, 'c') \
                         ON CONFLICT (id) DO NOTHING"
                    )
                )
                .await?
                    == "42501",
                "INSERT WITH CHECK must reject tenant c on a conflicting row"
            );

            // A fresh row hidden from SELECT is written but not returned.
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} VALUES (5, 50, 'b') \
                         ON CONFLICT (id) DO NOTHING RETURNING id"
                    ),
                    &[],
                )
                .await
                .context("do-nothing-rls: hidden fresh insert")?;
            ensure!(
                rows.is_empty(),
                "a row hidden from SELECT must not be returned: {rows:?}"
            );
            let written: i64 = alice
                .query_one(&format!("SELECT count(*) FROM {table} WHERE id = 5"), &[])
                .await?
                .get(0);
            ensure!(written == 1, "the hidden fresh row must still be written");

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// A domain administrator can grant a user a domain-scoped RLS bypass. The
/// grant bypasses read and write policies in that domain only, records the
/// grantor and timestamp, and leaves table/column ACLs in force.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn domain_bypass_rls_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            // Dedicated identities keep this fixture from changing a shared
            // test user while other suites run in parallel.
            let admin = unique("bypass_admin");
            let target = unique("bypass_target");
            let admin_token = h.token(&admin, RBAC_TEAM_A)?;
            let target_token = h.token(&target, RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            h.ensure_token_user(&admin_token).await?;
            h.ensure_token_user(&target_token).await?;
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await
                .context("bypass-rls: make the fixture user a domain admin")?;

            let alice =
                connect_as(h, "bypass-rls-admin", &namespace, &admin, &admin_token)
                    .await?;
            let table = unique("bypass_rls");
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (\
                       id BIGINT NOT NULL, \
                       val BIGINT, \
                       tenant TEXT NOT NULL, \
                       op TEXT, \
                       PRIMARY KEY (id)) \
                     WITH (use_cdc = true, lakesoul_cdc_change_column = 'op')"
                ))
                .await
                .context("bypass-rls: create CDC table")?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await
                .context("bypass-rls: enable RLS")?;
            for policy in [
                format!(
                    "CREATE POLICY ins ON {table} FOR INSERT \
                     WITH CHECK (tenant IN ('alice', '{target}'))"
                ),
                format!(
                    "CREATE POLICY sel ON {table} FOR SELECT \
                     USING (tenant = current_user)"
                ),
                format!(
                    "CREATE POLICY upd ON {table} FOR UPDATE \
                     USING (tenant = current_user) \
                     WITH CHECK (tenant = current_user)"
                ),
            ] {
                alice
                    .batch_execute(&policy)
                    .await
                    .context("bypass-rls: create policy")?;
            }
            alice
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES \
                     (1, 10, 'alice', 'insert'), (3, 30, 'alice', 'insert')"
                ))
                .await
                .context("bypass-rls: seed hidden rows")?;
            alice
                .batch_execute(&format!(
                    "GRANT SELECT, INSERT, UPDATE ON {table} TO {target}"
                ))
                .await
                .context("bypass-rls: grant the target rw")?;

            let legacy = format!(
                "INSERT INTO {table} VALUES (1, 20, '{target}', 'insert') \
                 ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, \
                 tenant = EXCLUDED.tenant, op = EXCLUDED.op"
            );
            let target_client =
                connect_as(h, "bypass-rls-target", &namespace, &target, &target_token)
                    .await?;
            ensure!(
                sqlstate(&target_client, &format!("ALTER USER {target} BYPASSRLS"))
                    .await?
                    == "42501",
                "a non-administrator must not grant BYPASSRLS"
            );
            let ghost = unique("bypass_ghost");
            ensure!(
                sqlstate(&alice, &format!("ALTER USER {ghost} BYPASSRLS")).await?
                    == "42704",
                "the target must be a member of the caller's domain"
            );
            ensure!(
                count(&target_client, &table).await? == 0,
                "the target must not see the hidden rows before the bypass"
            );
            ensure!(
                sqlstate(&target_client, &legacy).await? == "0A000",
                "a legacy full-row upsert under RLS must be refused"
            );
            let before = alice
                .query_one(
                    &format!("SELECT val, tenant FROM {table} WHERE id = 1"),
                    &[],
                )
                .await?;
            ensure!(
                before.get::<_, i64>(0) == 10 && before.get::<_, String>(1) == "alice",
                "a refused legacy upsert must not change the row: {before:?}"
            );

            // The direct-access predicate used by the S3 proxy sees the same
            // RLS and bypass state as the pg-wire planner.
            let table_path: String = reference
                .query_one(
                    "SELECT p.table_path
                     FROM public.table_path_id p
                     JOIN public.table_info ti ON ti.table_id = p.table_id
                     WHERE ti.table_namespace = $1 AND ti.table_name = $2
                     LIMIT 1",
                    &[&namespace, &table],
                )
                .await
                .context("bypass-rls: resolve the table path")?
                .get(0);
            let restricted = |user: &str| {
                let reference = &reference;
                let table_path = table_path.clone();
                let user = user.to_string();
                async move {
                    reference
                        .query_one(
                            "SELECT public.lakesoul_direct_access_restricted_by_path(
                                 $1, $2, $3)",
                            &[&table_path, &user, &RBAC_TEAM_A],
                        )
                        .await
                        .map(|row| row.get::<_, bool>(0))
                }
            };
            ensure!(
                restricted(&target)
                    .await
                    .context("bypass-rls: direct access before")?,
                "the S3 proxy must fail closed before the bypass"
            );

            // The domain administrator grants the bypass; the audit records
            // who changed it and when.
            alice
                .batch_execute(&format!("ALTER USER {target} BYPASSRLS"))
                .await
                .context("bypass-rls: grant BYPASSRLS")?;
            ensure!(
                !restricted(&target)
                    .await
                    .context("bypass-rls: direct access after")?,
                "the S3 proxy should allow a bypassing table-level reader"
            );
            let audit = reference
                .query_one(
                    "SELECT bypass_rls, bypass_rls_by, bypass_rls_at IS NOT NULL
                     FROM public.domain_user
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &target],
                )
                .await
                .context("bypass-rls: read the audit fields")?;
            ensure!(audit.get::<_, bool>(0), "the target should have bypass_rls");
            ensure!(
                audit.get::<_, String>(1) == admin,
                "the audit should name the granting administrator: {audit:?}"
            );
            ensure!(
                audit.get::<_, bool>(2),
                "the audit should record the grant timestamp"
            );

            // A new connection refreshes the shared ACL entry immediately.
            let target_bypass =
                connect_as(h, "bypass-rls-target-2", &namespace, &target, &target_token)
                    .await?;
            ensure!(
                count(&target_bypass, &table).await? == 2,
                "the domain bypass should expose both hidden rows"
            );
            target_bypass
                .batch_execute("SET row_security = off")
                .await
                .context("bypass-rls: row_security=off with bypass")?;
            ensure!(
                count(&target_bypass, &table).await? == 2,
                "row_security=off must not error for a bypassing user"
            );
            target_bypass
                .batch_execute("SET row_security = on")
                .await
                .context("bypass-rls: restore row_security")?;
            ensure!(
                target_bypass
                    .execute(&legacy, &[])
                    .await
                    .context("bypass-rls: legacy upsert with bypass")?
                    == 1,
                "the legacy upsert should update the hidden row"
            );
            let after = alice
                .query_one(
                    &format!("SELECT val, tenant FROM {table} WHERE id = 1"),
                    &[],
                )
                .await?;
            ensure!(
                after.get::<_, i64>(0) == 20 && after.get::<_, String>(1) == target,
                "the bypassed legacy upsert should replace the row: {after:?}"
            );

            // Revocation is audited too and a new connection is subject again.
            alice
                .batch_execute(&format!("ALTER USER {target} NOBYPASSRLS"))
                .await
                .context("bypass-rls: revoke BYPASSRLS")?;
            let audit = reference
                .query_one(
                    "SELECT bypass_rls, bypass_rls_by
                     FROM public.domain_user
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &target],
                )
                .await
                .context("bypass-rls: read the revoke audit")?;
            ensure!(
                !audit.get::<_, bool>(0),
                "the revoke should clear bypass_rls: {audit:?}"
            );
            ensure!(
                audit.get::<_, String>(1) == admin,
                "the revoke audit should keep the administrator: {audit:?}"
            );
            ensure!(
                restricted(&target)
                    .await
                    .context("bypass-rls: direct access revoked")?,
                "the S3 proxy must fail closed again after the revoke"
            );
            let target_revoked =
                connect_as(h, "bypass-rls-target-3", &namespace, &target, &target_token)
                    .await?;
            ensure!(
                count(&target_revoked, &table).await? == 1,
                "after the revoke the target should only see its own row"
            );
            ensure!(
                sqlstate(
                    &target_revoked,
                    &format!(
                        "INSERT INTO {table} VALUES (3, 33, '{target}', 'insert') \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, \
                         tenant = EXCLUDED.tenant, op = EXCLUDED.op"
                    )
                )
                .await?
                    == "0A000",
                "the revoked user must be refused the legacy upsert again"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await?;
            Ok(())
        })
    })
    .await
}

/// A member of `base_super_admin_role` bypasses RLS globally. The bypass is
/// resolved from the real PostgreSQL role directory, not from a domain flag,
/// and still leaves table/column ACLs in force.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_bypass_rls_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let admin = unique("global_admin");
            let admin_token = h.token(&admin, RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            h.ensure_token_user(&admin_token).await?;
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await
                .context("global-bypass: make the fixture user a domain admin")?;

            // The bypass is a real PostgreSQL role membership. The role must
            // be LOGIN so the pg-wire authentication check accepts the token
            // user.
            let global_user = unique("global_bypass");
            reference
                .batch_execute(&format!("CREATE ROLE \"{global_user}\" LOGIN"))
                .await
                .context("global-bypass: create the real role")?;
            reference
                .batch_execute(&format!(
                    "GRANT base_super_admin_role TO \"{global_user}\""
                ))
                .await
                .context("global-bypass: grant the cluster super-admin role")?;
            h.ensure_domain_user(RBAC_TEAM_A, &global_user).await?;
            let global_token = h.token(&global_user, RBAC_TEAM_A)?;

            let alice =
                connect_as(h, "global-bypass-admin", &namespace, &admin, &admin_token)
                    .await?;
            let table = unique("global_bypass_rls");
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (\
                       id BIGINT NOT NULL, \
                       val BIGINT, \
                       tenant TEXT NOT NULL, \
                       op TEXT, \
                       PRIMARY KEY (id)) \
                     WITH (use_cdc = true, lakesoul_cdc_change_column = 'op')"
                ))
                .await
                .context("global-bypass: create CDC table")?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await
                .context("global-bypass: enable RLS")?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY sel ON {table} FOR SELECT \
                     USING (tenant = current_user)"
                ))
                .await
                .context("global-bypass: create policy")?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES (1, 10, 'alice', 'insert')"
                ))
                .await
                .context("global-bypass: seed hidden row")?;
            alice
                .batch_execute(&format!(
                    "GRANT SELECT, INSERT, UPDATE ON {table} TO \"{global_user}\""
                ))
                .await
                .context("global-bypass: grant table rw")?;

            let global = connect_as(
                h,
                "global-bypass-user",
                &namespace,
                &global_user,
                &global_token,
            )
            .await?;
            ensure!(
                count(&global, &table).await? == 1,
                "the cluster super-admin member should see the hidden row"
            );
            let table_path: String = reference
                .query_one(
                    "SELECT p.table_path
                     FROM public.table_path_id p
                     JOIN public.table_info ti ON ti.table_id = p.table_id
                     WHERE ti.table_namespace = $1 AND ti.table_name = $2
                     LIMIT 1",
                    &[&namespace, &table],
                )
                .await
                .context("global-bypass: resolve the table path")?
                .get(0);
            ensure!(
                !reference
                    .query_one(
                        "SELECT public.lakesoul_direct_access_restricted_by_path(
                             $1, $2, $3)",
                        &[&table_path, &global_user, &RBAC_TEAM_A],
                    )
                    .await
                    .context("global-bypass: direct access")?
                    .get::<_, bool>(0),
                "the cluster super-admin member should pass the direct-access check"
            );
            ensure!(
                global
                    .execute(
                        &format!(
                            "INSERT INTO {table} VALUES (1, 20, 'global', 'insert') \
                             ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, \
                             tenant = EXCLUDED.tenant, op = EXCLUDED.op"
                        ),
                        &[],
                    )
                    .await
                    .context("global-bypass: legacy upsert")?
                    == 1,
                "the cluster super-admin member should use the legacy upsert"
            );

            // Removing the role membership removes the bypass on a fresh
            // connection.
            reference
                .batch_execute(&format!(
                    "REVOKE base_super_admin_role FROM \"{global_user}\""
                ))
                .await
                .context("global-bypass: revoke the cluster super-admin role")?;
            let revoked = connect_as(
                h,
                "global-bypass-user-2",
                &namespace,
                &global_user,
                &global_token,
            )
            .await?;
            ensure!(
                count(&revoked, &table).await? == 0,
                "the revoked member should not see the hidden row"
            );
            ensure!(
                reference
                    .query_one(
                        "SELECT public.lakesoul_direct_access_restricted_by_path(
                             $1, $2, $3)",
                        &[&table_path, &global_user, &RBAC_TEAM_A],
                    )
                    .await
                    .context("global-bypass: direct access after revoke")?
                    .get::<_, bool>(0),
                "the revoked member should fail the direct-access check"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await?;
            reference
                .batch_execute(&format!("DROP ROLE \"{global_user}\""))
                .await
                .context("global-bypass: drop the real role")?;
            Ok(())
        })
    })
    .await
}

/// `INSERT ... ON CONFLICT DO UPDATE` combines INSERT, UPDATE and SELECT
/// policies. Proposed rows pass INSERT `WITH CHECK`; a matched row must pass
/// UPDATE `USING` and UPDATE `WITH CHECK`; RETURNING then follows SELECT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upsert_under_rls_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let table = unique("upsert_rls");

            let alice =
                connect_as(h, "upsert-rls-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (\
                       id BIGINT NOT NULL PRIMARY KEY, \
                       val BIGINT, \
                       tenant TEXT NOT NULL)"
                ))
                .await
                .context("upsert-rls: create table")?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await
                .context("upsert-rls: enable RLS")?;
            for policy in [
                "CREATE POLICY ins ON {table} FOR INSERT \
                 WITH CHECK (tenant IN ('a', 'b'))",
                "CREATE POLICY sel ON {table} FOR SELECT USING (tenant = 'a')",
                "CREATE POLICY upd ON {table} FOR UPDATE \
                 USING (tenant = 'a') WITH CHECK (tenant = 'a')",
            ] {
                alice
                    .batch_execute(&policy.replace("{table}", &table))
                    .await
                    .context("upsert-rls: create policy")?;
            }
            alice
                .batch_execute(&format!("GRANT INSERT, UPDATE ON {table} TO bob"))
                .await
                .context("upsert-rls: grant writes")?;
            // A row hidden from bob's SELECT but present for conflict testing.
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (2, 20, 'b')"))
                .await
                .context("upsert-rls: seed hidden row")?;

            let bob =
                connect_as(h, "upsert-rls-bob", &namespace, "bob", &bob_token).await?;

            // Fresh key: INSERT WITH CHECK passes and RETURNING sees tenant a.
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} VALUES (1, 10, 'a') \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val \
                         RETURNING id, val"
                    ),
                    &[],
                )
                .await
                .context("upsert-rls: fresh insert")?;
            ensure!(
                rows.len() == 1
                    && rows[0].get::<_, i64>(0) == 1
                    && rows[0].get::<_, i64>(1) == 10,
                "fresh upsert should return its row: {rows:?}"
            );

            // Matched a: UPDATE USING and WITH CHECK pass.
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} VALUES (1, 11, 'a') \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val \
                         RETURNING id, val"
                    ),
                    &[],
                )
                .await
                .context("upsert-rls: update visible row")?;
            ensure!(
                rows.len() == 1 && rows[0].get::<_, i64>(1) == 11,
                "visible upsert should return the new row: {rows:?}"
            );

            // UPDATE WITH CHECK rejects moving a visible row out of tenant a.
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "INSERT INTO {table} VALUES (1, 12, 'b') \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, \
                         tenant = EXCLUDED.tenant"
                    )
                )
                .await?
                    == "42501",
                "UPDATE WITH CHECK must reject tenant b"
            );
            let unchanged = alice
                .query_one(
                    &format!("SELECT val, tenant FROM {table} WHERE id = 1"),
                    &[],
                )
                .await?;
            ensure!(
                unchanged.get::<_, i64>(0) == 11 && unchanged.get::<_, String>(1) == "a",
                "a rejected update must not change the row: {unchanged:?}"
            );

            // UPDATE USING rejects a matched row hidden from the policy.
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "INSERT INTO {table} VALUES (2, 200, 'b') \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val"
                    )
                )
                .await?
                    == "42501",
                "UPDATE USING must reject the hidden row"
            );
            let hidden: i64 = alice
                .query_one(&format!("SELECT val FROM {table} WHERE id = 2"), &[])
                .await?
                .get(0);
            ensure!(hidden == 20, "hidden row changed to {hidden}");

            // INSERT WITH CHECK rejects a proposed row outside its policy.
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "INSERT INTO {table} VALUES (3, 30, 'c') \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val"
                    )
                )
                .await?
                    == "42501",
                "INSERT WITH CHECK must reject tenant c"
            );

            // A fresh row hidden from SELECT is written but not returned.
            let rows = bob
                .query(
                    &format!(
                        "INSERT INTO {table} VALUES (4, 40, 'b') \
                         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val \
                         RETURNING id"
                    ),
                    &[],
                )
                .await
                .context("upsert-rls: hidden RETURNING")?;
            ensure!(
                rows.is_empty(),
                "a row hidden from SELECT must not be returned: {rows:?}"
            );
            let written: i64 = alice
                .query_one(&format!("SELECT count(*) FROM {table} WHERE id = 4"), &[])
                .await?
                .get(0);
            ensure!(written == 1, "the hidden fresh row must still be written");

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}
