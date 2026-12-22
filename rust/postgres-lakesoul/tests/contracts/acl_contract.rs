// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Table-level ACL contracts against the real pg-wire server.
//!
//! The same rules are executed by the SQL RLS functions for direct metadata
//! connections; `lakesoul-metadata/tests/acl_resolution.rs` pins the Rust
//! resolver used by the server and the S3 proxy.

use crate::support;

use anyhow::{Context, Result, bail, ensure};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::support::{Harness, RBAC_TEAM_A, RBAC_TEAM_B};

fn unique(tag: &str) -> String {
    format!("acl_{tag}_{}", uuid::Uuid::new_v4().simple())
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

async fn sqlstate(client: &Client, sql: &str) -> Result<String> {
    match client.simple_query(sql).await {
        Ok(_) => bail!("{sql}: expected a server error"),
        Err(error) => Ok(error
            .as_db_error()
            .map(|db| db.code().code().to_string())
            .unwrap_or_else(|| format!("client-side: {error}"))),
    }
}

async fn listed_in_catalog(client: &Client, table: &str) -> Result<bool> {
    let row = client
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_class WHERE relname = $1",
            &[&table],
        )
        .await?;
    Ok(row.get::<_, i64>(0) > 0)
}

async fn wait_listed(client: &Client, table: &str, expected: bool) -> Result<()> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        if listed_in_catalog(client, table).await? == expected {
            return Ok(());
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "pg_class listing of {table} never became {expected}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_acl_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let dave_token = h.token("dave", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("owned");
            let alice = connect_as(h, "acl-alice", &namespace, "alice", &alice_token)
                .await?;

            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("acl-create: alice creates the table")?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await
                .context("acl-create: alice fills the table")?;

            // creator is the connecting user, not the cluster's metadata user.
            let info = h
                .meta()
                .get_table_info_by_table_name(&table, &namespace)
                .await?
                .context("acl-create: table metadata missing")?;
            ensure!(
                info.creator == "alice",
                "creator is {:?}, expected alice",
                info.creator
            );
            ensure!(
                info.domain == RBAC_TEAM_A,
                "table domain is {:?}, expected {RBAC_TEAM_A}",
                info.domain
            );

            // Same domain, no grant: the other user is read-only by default.
            let bob = connect_as(h, "acl-bob", &namespace, "bob", &bob_token).await?;
            let count: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await
                .context("acl-default-read: same-domain SELECT")?
                .get(0);
            ensure!(count == 2, "bob saw {count} rows, expected 2");
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} VALUES (3, 30)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "same-domain default must be read-only"
            );
            ensure!(
                listed_in_catalog(&bob, &table).await?,
                "read-only table must be listed"
            );

            // Another domain: invisible without a grant.
            let carol = connect_as(h, "acl-carol", &namespace, "carol", &carol_token).await?;
            ensure!(
                sqlstate(&carol, &format!("INSERT INTO {table} VALUES (9, 90)")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "cross-domain write without a grant must look missing"
            );
            ensure!(
                carol.simple_query(&format!("SELECT * FROM {table}")).await.is_err(),
                "cross-domain SELECT without a grant must fail"
            );
            ensure!(
                !listed_in_catalog(&carol, &table).await?,
                "cross-domain table without a grant must not be listed"
            );

            // Cross-domain ro: visible, readable, never writable.
            h.meta()
                .grant_table_privilege(
                    &info.table_id,
                    RBAC_TEAM_B,
                    "carol",
                    lakesoul_metadata::acl::Privilege::Read,
                    "alice",
                )
                .await?;
            let carol = connect_as(h, "acl-carol-granted", &namespace, "carol", &carol_token).await?;
            let count: i64 = carol
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await
                .context("acl-cross-read: granted SELECT")?
                .get(0);
            ensure!(count == 2, "carol saw {count} rows, expected 2");
            wait_listed(&carol, &table, true).await?;
            ensure!(
                sqlstate(&carol, &format!("INSERT INTO {table} VALUES (4, 40)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "cross-domain read grant must not permit writes"
            );
            ensure!(
                h.meta()
                    .grant_table_privilege(
                        &info.table_id,
                        RBAC_TEAM_B,
                        "carol",
                        lakesoul_metadata::acl::Privilege::Write,
                        "alice",
                    )
                    .await
                    .is_err(),
                "cross-domain rw must be rejected by the management API"
            );

            // Same-domain rw grant permits writes.
            h.meta()
                .grant_table_privilege(
                    &info.table_id,
                    RBAC_TEAM_A,
                    "bob",
                    lakesoul_metadata::acl::Privilege::Write,
                    "alice",
                )
                .await?;
            let bob = connect_as(h, "acl-bob-rw", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!("INSERT INTO {table} VALUES (3, 30)"))
                .await
                .context("acl-rw: granted INSERT")?;

            // An explicit none hides the table from a same-domain user.
            h.meta()
                .grant_table_privilege(
                    &info.table_id,
                    RBAC_TEAM_A,
                    "bob",
                    lakesoul_metadata::acl::Privilege::None,
                    "alice",
                )
                .await?;
            let bob = connect_as(h, "acl-bob-none", &namespace, "bob", &bob_token).await?;
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} VALUES (9, 90)")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "an explicit none must look missing for writes"
            );
            wait_listed(&bob, &table, false).await?;

            // A domain admin sees and may write every table in its domain.
            let admin = h.connect_reference().await?;
            admin
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name) VALUES ($1, $2)
                     ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &"dave"],
                )
                .await
                .context("acl-admin: insert domain_admin")?;
            let dave = connect_as(h, "acl-dave", &namespace, "dave", &dave_token).await?;
            dave.batch_execute(&format!("INSERT INTO {table} VALUES (4, 40)"))
                .await
                .context("acl-admin: INSERT as space admin")?;
            dave.batch_execute(&format!("ALTER TABLE {table} ADD COLUMN note TEXT"))
                .await
                .context("acl-admin: ALTER as space admin")?;

            // public tables are open regardless of domain.
            let public_table = unique("public");
            h.create_table_out_of_band(&public_table, "public", "alice")
                .await?;
            let count: i64 = carol
                .query_one(&format!("SELECT count(*) FROM {public_table}"), &[])
                .await
                .context("acl-public: cross-domain SELECT on a public table")?
                .get(0);
            ensure!(count == 0, "public table count {count}, expected 0");
            carol
                .batch_execute(&format!(
                    "INSERT INTO {public_table} (id, val, label) VALUES (99, 99, 'public')"
                ))
                .await
                .context("acl-public: cross-domain INSERT on a public table")?;

            // The owner may drop the private table; the test table is dropped
            // here rather than by teardown so the public table stays for the
            // harness cleanup.
            let alice = connect_as(h, "acl-alice-drop", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!("DROP TABLE {table}"))
                .await
                .context("acl-owner-drop")?;
            admin
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = 'dave'",
                    &[&RBAC_TEAM_A],
                )
                .await
                .context("acl-admin: remove domain_admin fixture")?;
            Ok(())
        })
    })
    .await
}

/// A cross-domain table grant makes the otherwise invisible private namespace
/// reachable read-only, and only the granted table is listed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_namespace_is_visible_after_a_table_grant() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let table = unique("private");

            let alice =
                connect_as(h, "acl-private-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10)"))
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(&table, &namespace)
                .await?
                .context("private table metadata missing")?;

            let carol_base = connect_as(
                h,
                "acl-private-carol-base",
                &h.lake_namespace,
                "carol",
                &carol_token,
            )
            .await?;
            let listed = carol_base
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_database WHERE datname = $1",
                    &[&namespace],
                )
                .await?
                .get::<_, i64>(0);
            ensure!(listed == 0, "ungranted private namespace is listed");

            h.meta()
                .grant_table_privilege(
                    &info.table_id,
                    RBAC_TEAM_B,
                    "carol",
                    lakesoul_metadata::acl::Privilege::Read,
                    "alice",
                )
                .await?;

            let carol_base = connect_as(
                h,
                "acl-private-carol-granted",
                &h.lake_namespace,
                "carol",
                &carol_token,
            )
            .await?;
            let listed = carol_base
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_database WHERE datname = $1",
                    &[&namespace],
                )
                .await?
                .get::<_, i64>(0);
            ensure!(
                listed == 1,
                "a granted private namespace must be listed read-only"
            );

            let carol =
                connect_as(h, "acl-private-carol", &namespace, "carol", &carol_token)
                    .await?;
            let count: i64 = carol
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(count == 1, "carol saw {count} rows, expected 1");
            ensure!(
                sqlstate(&carol, &format!("INSERT INTO {table} VALUES (2, 20)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "a private-namespace grant must be read-only"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// Owner and space-admin rights belong to the object's domain. A token for
/// another domain must not inherit them, even though writes would also be
/// stopped by the cluster write-domain check; reads and catalog visibility
/// must be hidden as well. An explicit cross-domain read grant still applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_domain_owner_and_admin_are_invisible() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_a_token = h.token("alice", RBAC_TEAM_A)?;
            let alice_b_token = h.token("alice", RBAC_TEAM_B)?;
            let admin = unique("cross_admin");
            let admin_b_token = h.token(&admin, RBAC_TEAM_B)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("cross_owned");

            let alice_a =
                connect_as(h, "cross-owner-a", &namespace, "alice", &alice_a_token)
                    .await?;
            alice_a
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await
                .context("cross-domain: alice creates a team-A table")?;
            let info = h
                .meta()
                .get_table_info_by_table_name(&table, &namespace)
                .await?
                .context("cross-domain: table metadata missing")?;
            ensure!(
                info.domain == RBAC_TEAM_A,
                "table domain is {:?}, expected {RBAC_TEAM_A}",
                info.domain
            );

            // The owner, connected with a team-B token, cannot see the table.
            let alice_b =
                connect_as(h, "cross-owner-b", &namespace, "alice", &alice_b_token)
                    .await?;
            ensure!(
                !listed_in_catalog(&alice_b, &table).await?,
                "a cross-domain owner must not list the table"
            );
            ensure!(
                sqlstate(&alice_b, &format!("SELECT * FROM {table}")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "a cross-domain owner must see the table as missing"
            );

            // A team-A space administrator with a team-B token is equally
            // outside the table's domain.
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await
                .context("cross-domain: make the fixture a team-A admin")?;
            let admin_b =
                connect_as(h, "cross-admin-b", &namespace, &admin, &admin_b_token)
                    .await?;
            ensure!(
                !listed_in_catalog(&admin_b, &table).await?,
                "a cross-domain administrator must not list the table"
            );
            ensure!(
                sqlstate(&admin_b, &format!("SELECT * FROM {table}")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "a cross-domain administrator must see the table as missing"
            );

            // An explicit cross-domain read grant applies, but only as read.
            for (user, token, label) in [
                ("alice", &alice_b_token, "cross-owner-granted"),
                (admin.as_str(), &admin_b_token, "cross-admin-granted"),
            ] {
                h.meta()
                    .grant_table_privilege(
                        &info.table_id,
                        RBAC_TEAM_B,
                        user,
                        lakesoul_metadata::acl::Privilege::Read,
                        "alice",
                    )
                    .await?;
                let client = connect_as(h, label, &namespace, user, token).await?;
                let count: i64 = client
                    .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                    .await?
                    .get(0);
                ensure!(count == 0, "{user} saw {count} rows, expected 0");
                ensure!(
                    sqlstate(&client, &format!("INSERT INTO {table} VALUES (1)")).await?
                        == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                    "{user} must keep a cross-domain grant read-only"
                );
            }

            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await?;
            alice_a
                .batch_execute(&format!("DROP TABLE {table}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// SQL GRANT/REVOKE maps PostgreSQL privileges onto the table ACL model,
/// including the collapsed REVOKE semantics and the domain.user extension.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grant_revoke_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let frank_token = h.token("frank", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("grant");
            let public_table = unique("grant_public");

            let alice =
                connect_as(h, "grant-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("grant: create table")?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await
                .context("grant: insert rows")?;

            // Same-domain SELECT makes the table read-only.
            alice
                .batch_execute(&format!("GRANT SELECT ON {table} TO bob"))
                .await
                .context("grant: SELECT to bob")?;
            let bob =
                connect_as(h, "grant-bob-read", &namespace, "bob", &bob_token).await?;
            let count: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(count == 2, "bob saw {count} rows, expected 2");
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} VALUES (3, 30)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "SELECT only must not permit writes"
            );

            // Granting a write privilege upgrades to rw.
            alice
                .batch_execute(&format!("GRANT INSERT, UPDATE ON {table} TO bob"))
                .await
                .context("grant: INSERT, UPDATE to bob")?;
            let bob =
                connect_as(h, "grant-bob-write", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!("INSERT INTO {table} VALUES (3, 30)"))
                .await
                .context("grant: bob inserts")?;
            ensure!(
                alice
                    .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                    .await?
                    .get::<_, i64>(0)
                    == 3,
                "the granted insert must be visible"
            );

            // Revoking a write privilege downgrades to ro, not none.
            alice
                .batch_execute(&format!("REVOKE INSERT ON {table} FROM bob"))
                .await
                .context("grant: revoke INSERT")?;
            let bob =
                connect_as(h, "grant-bob-revoked-write", &namespace, "bob", &bob_token)
                    .await?;
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} VALUES (4, 40)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "revoking INSERT must leave the table read-only"
            );
            let count: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(count == 3, "bob still reads after the write revoke");

            // Revoking read hides the table from a same-domain user.
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM bob"))
                .await
                .context("grant: revoke all from bob")?;
            let bob =
                connect_as(h, "grant-bob-none", &namespace, "bob", &bob_token).await?;
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} VALUES (4, 40)")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "revoke all must hide a same-domain table"
            );
            ensure!(
                bob.simple_query(&format!("SELECT * FROM {table}"))
                    .await
                    .is_err(),
                "revoke all must hide a same-domain table from SELECT"
            );

            // GRANT restores access after an explicit none.
            alice
                .batch_execute(&format!("GRANT ALL ON {table} TO bob"))
                .await
                .context("grant: ALL to bob")?;
            let bob =
                connect_as(h, "grant-bob-all", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!("INSERT INTO {table} VALUES (5, 50)"))
                .await
                .context("grant: bob inserts after ALL")?;

            // A user with rw but not ownership cannot grant.
            ensure!(
                sqlstate(&bob, &format!("GRANT SELECT ON {table} TO carol")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "a non-owner must not grant"
            );

            // Cross-domain grants are read-only. The grantee is written as
            // `domain.user`; the domain is the token's group.
            let cross_domain = format!("{RBAC_TEAM_B}.carol");
            alice
                .batch_execute(&format!("GRANT SELECT ON {table} TO {cross_domain}"))
                .await
                .context("grant: cross-domain SELECT")?;
            let carol =
                connect_as(h, "grant-carol-read", &namespace, "carol", &carol_token)
                    .await?;
            let count: i64 = carol
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(count >= 2, "carol saw {count} rows");
            ensure!(
                sqlstate(&carol, &format!("INSERT INTO {table} VALUES (6, 60)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "a cross-domain grant must be read-only"
            );
            ensure!(
                sqlstate(&alice, &format!("GRANT ALL ON {table} TO {cross_domain}"))
                    .await?
                    == "0A000",
                "a cross-domain write grant must be refused"
            );

            // PUBLIC maps to the domain-wide grant.
            alice
                .batch_execute(&format!("GRANT SELECT ON {table} TO PUBLIC"))
                .await
                .context("grant: SELECT to PUBLIC")?;
            let frank =
                connect_as(h, "grant-frank-read", &namespace, "frank", &frank_token)
                    .await?;
            let count: i64 = frank
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(count >= 2, "frank saw {count} rows through PUBLIC");
            ensure!(
                sqlstate(&frank, &format!("INSERT INTO {table} VALUES (7, 70)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "PUBLIC SELECT must be read-only"
            );
            alice
                .batch_execute(&format!("GRANT ALL ON {table} TO PUBLIC"))
                .await
                .context("grant: ALL to PUBLIC")?;
            let frank =
                connect_as(h, "grant-frank-write", &namespace, "frank", &frank_token)
                    .await?;
            frank
                .batch_execute(&format!("INSERT INTO {table} VALUES (8, 80)"))
                .await
                .context("grant: frank inserts through PUBLIC")?;
            alice
                .batch_execute(&format!(
                    "REVOKE INSERT, UPDATE, DELETE ON {table} FROM PUBLIC"
                ))
                .await
                .context("grant: revoke writes from PUBLIC")?;
            let frank =
                connect_as(h, "grant-frank-ro", &namespace, "frank", &frank_token)
                    .await?;
            ensure!(
                sqlstate(&frank, &format!("INSERT INTO {table} VALUES (9, 90)")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "revoking PUBLIC writes must leave read-only"
            );
            ensure!(
                frank
                    .simple_query(&format!("SELECT * FROM {table}"))
                    .await
                    .is_ok(),
                "revoking PUBLIC writes must keep SELECT"
            );
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM PUBLIC"))
                .await
                .context("grant: revoke all from PUBLIC")?;
            let frank =
                connect_as(h, "grant-frank-none", &namespace, "frank", &frank_token)
                    .await?;
            ensure!(
                sqlstate(&frank, &format!("INSERT INTO {table} VALUES (9, 90)")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "revoking all from PUBLIC must hide the table"
            );
            ensure!(
                frank
                    .simple_query(&format!("SELECT * FROM {table}"))
                    .await
                    .is_err(),
                "revoking all from PUBLIC must hide the table from SELECT"
            );

            // Public tables take no ACL.
            h.create_table_out_of_band(&public_table, "public", "alice")
                .await?;
            ensure!(
                sqlstate(&alice, &format!("GRANT SELECT ON {public_table} TO bob"))
                    .await?
                    == "0A000",
                "public tables must not take ACL rows"
            );

            // Unknown tables look missing.
            ensure!(
                sqlstate(&alice, "GRANT SELECT ON acl_no_such_table TO bob").await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "an unknown table must be 42P01"
            );

            // A domain administrator can manage any table in the domain.
            let admin_user = unique("admin");
            let admin_token = h.token(&admin_user, RBAC_TEAM_A)?;
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &admin_user],
                )
                .await?;
            let admin =
                connect_as(h, "grant-admin", &namespace, &admin_user, &admin_token)
                    .await?;
            admin
                .batch_execute(&format!("GRANT SELECT ON {table} TO bob"))
                .await
                .context("grant: domain admin grants")?;
            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &admin_user],
                )
                .await?;

            // Extended protocol: Parse/Describe must accept the statement and
            // Execute must perform it.
            let prepared = alice
                .prepare(&format!("GRANT SELECT ON {table} TO frank"))
                .await
                .context("grant: prepare")?;
            alice
                .execute(&prepared, &[])
                .await
                .context("grant: execute prepared")?;

            // The metadata commits immediately, so a transaction block is
            // refused like DDL.
            alice.batch_execute("BEGIN").await?;
            ensure!(
                sqlstate(&alice, &format!("GRANT SELECT ON {table} TO bob")).await?
                    == "0A000",
                "GRANT inside a transaction must be refused"
            );
            alice.batch_execute("ROLLBACK").await?;

            // A revoke removes the cross-domain grant.
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM {cross_domain}"))
                .await
                .context("grant: revoke cross-domain")?;
            let carol =
                connect_as(h, "grant-carol-revoked", &namespace, "carol", &carol_token)
                    .await?;
            ensure!(
                sqlstate(&carol, &format!("INSERT INTO {table} VALUES (6, 60)")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "a revoked cross-domain grant must hide the table"
            );
            ensure!(
                carol
                    .simple_query(&format!("SELECT * FROM {table}"))
                    .await
                    .is_err(),
                "a revoked cross-domain grant must hide the table from SELECT"
            );

            alice
                .batch_execute(&format!("DROP TABLE {table}"))
                .await
                .context("grant: drop table")?;
            Ok(())
        })
    })
    .await
}

/// `ALL TABLES IN SCHEMA public` grants every non-public table in the current
/// namespace, and a cross-domain grant makes the private namespace visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_tables_grant_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let first = unique("all_first");
            let second = unique("all_second");

            let alice = connect_as(h, "grant-all-alice", &namespace, "alice", &alice_token)
                .await?;
            for (table, value) in [(&first, 1), (&second, 2)] {
                alice
                    .batch_execute(&format!(
                        "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                    ))
                    .await
                    .with_context(|| format!("create {table}"))?;
                alice
                    .batch_execute(&format!(
                        "INSERT INTO {table} VALUES ({value}, {value})"
                    ))
                    .await
                    .with_context(|| format!("insert {table}"))?;
            }

            let cross_domain = format!("{RBAC_TEAM_B}.carol");
            alice
                .batch_execute(&format!(
                    "GRANT SELECT ON ALL TABLES IN SCHEMA public TO {cross_domain}"
                ))
                .await
                .context("grant: all tables cross-domain")?;

            let carol = connect_as(
                h,
                "grant-all-carol",
                &namespace,
                "carol",
                &carol_token,
            )
            .await?;
            for table in [&first, &second] {
                let count: i64 = carol
                    .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                    .await
                    .with_context(|| format!("carol reads {table}"))?
                    .get(0);
                ensure!(count == 1, "carol saw {count} rows in {table}");
                ensure!(
                    sqlstate(&carol, &format!("INSERT INTO {table} VALUES (9, 9)"))
                        .await?
                        == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                    "an ALL TABLES grant must be read-only across domains"
                );
            }

            alice
                .batch_execute(&format!(
                    "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {cross_domain}"
                ))
                .await
                .context("grant: revoke all tables")?;
            // With the table grants gone, the private namespace itself is no
            // longer visible, so the same-domain database disappears from
            // `pg_database` and a startup connection fails like a missing one.
            let carol = connect_as(
                h,
                "grant-all-carol-revoked",
                &h.lake_namespace,
                "carol",
                &carol_token,
            )
            .await?;
            let listed: i64 = carol
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_database WHERE datname = $1",
                    &[&namespace],
                )
                .await?
                .get(0);
            ensure!(
                listed == 0,
                "the revoked private namespace must not be listed"
            );

            alice
                .batch_execute(&format!("DROP TABLE {first}"))
                .await?;
            alice
                .batch_execute(&format!("DROP TABLE {second}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// A plan prepared before a revoke must not keep reading the table. The ACL
/// refresh marks the view changed and the Execute path replans before running
/// the stale portal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoked_prepared_statement_replans() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("replan");

            let alice =
                connect_as(h, "replan-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10)"))
                .await?;
            alice
                .batch_execute(&format!("GRANT SELECT ON {table} TO bob"))
                .await?;

            let bob = connect_as(h, "replan-bob", &namespace, "bob", &bob_token).await?;
            let prepared = bob
                .prepare(&format!("SELECT count(*) FROM {table}"))
                .await
                .context("replan: prepare as bob")?;
            let count: i64 = bob
                .query_one(&prepared, &[])
                .await
                .context("replan: initial execute")?
                .get(0);
            ensure!(count == 1, "bob saw {count} rows, expected 1");

            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM bob"))
                .await
                .context("replan: revoke bob")?;

            // The session refreshes its ACL view every five seconds. Wait for
            // the stale plan to become invalid before executing it again.
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            ensure!(
                bob.query_one(&prepared, &[]).await.is_err(),
                "a prepared statement must not keep reading after its grant is revoked"
            );

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// The ACL view is shared by every connection of a user/domain pair. A peer
/// consuming the refresh after a revoke must still invalidate a prepared plan
/// held by another connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_refresh_invalidates_another_connections_prepared_plan() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("revoke_peer");

            let alice =
                connect_as(h, "revoke-peer-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1)"))
                .await?;
            alice
                .batch_execute(&format!("GRANT SELECT ON {table} TO bob"))
                .await?;

            let bob1 =
                connect_as(h, "revoke-peer-bob-1", &namespace, "bob", &bob_token).await?;
            let prepared = bob1
                .prepare(&format!("SELECT count(*) FROM {table}"))
                .await
                .context("revoke-peer: prepare as bob")?;
            let count: i64 = bob1.query_one(&prepared, &[]).await?.get(0);
            ensure!(count == 1, "bob saw {count} rows, expected 1");

            // Same user/domain: this connection shares the AclEntry with bob1.
            let bob2 =
                connect_as(h, "revoke-peer-bob-2", &namespace, "bob", &bob_token).await?;
            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM bob"))
                .await
                .context("revoke-peer: revoke bob")?;

            // Wait past the ACL TTL, then let bob2 consume the refresh. bob1
            // itself sees no local "changed" flag from this refresh.
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            bob2.batch_execute("SELECT 1").await?;

            match bob1.query_one(&prepared, &[]).await {
                Ok(_) => bail!(
                    "a prepared plan on another connection still read the table after revoke"
                ),
                Err(error) => {
                    let db = error.as_db_error().context("expected a server error")?;
                    ensure!(
                        db.code() == &SqlState::UNDEFINED_TABLE,
                        "stale prepared plan gave {} ({}), expected 42P01",
                        db.code().code(),
                        db.message()
                    );
                }
            }

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// Views follow the table DDL rule: only the creator or a space administrator
/// may replace, drop or rename a view. Another reader in the same domain is
/// refused even though the namespace itself is writable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_ddl_ownership_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?;
            let alice =
                connect_as(h, "view-acl-alice", namespace, "alice", &alice_token).await?;
            let bob = connect_as(h, "view-acl-bob", namespace, "bob", &bob_token).await?;
            let table = unique("view_base");
            let view = unique("view_owned");
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("view-acl: alice creates the base table")?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await
                .context("view-acl: alice fills the base table")?;
            alice
                .batch_execute(&format!(
                    "CREATE VIEW {view} AS SELECT id, val FROM {table}"
                ))
                .await
                .context("view-acl: alice creates the view")?;

            // A same-domain reader can query the view but does not own it.
            let count: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {view}"), &[])
                .await
                .context("view-acl: bob reads the view")?
                .get(0);
            ensure!(count == 2, "bob saw {count} view rows, expected 2");

            for (sql, label) in [
                (
                    format!(
                        "CREATE OR REPLACE VIEW {view} AS \
                         SELECT id, val FROM {table} WHERE id = 2"
                    ),
                    "replace",
                ),
                (format!("DROP VIEW {view}"), "drop"),
                (
                    format!("ALTER TABLE {view} RENAME TO {view}_stolen"),
                    "rename",
                ),
            ] {
                let code = sqlstate(&bob, &sql).await?;
                ensure!(
                    code == "42501",
                    "view {label} by a non-owner gave {code}, expected 42501"
                );
            }
            let count: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {view}"), &[])
                .await
                .context("view-acl: the view survives refused DDL")?
                .get(0);
            ensure!(count == 2, "the refused DDL changed the view: {count} rows");

            // The creator keeps the table DDL rights.
            alice
                .batch_execute(&format!(
                    "CREATE OR REPLACE VIEW {view} AS \
                     SELECT id, val FROM {table} WHERE id = 1"
                ))
                .await
                .context("view-acl: the creator replaces the view")?;
            alice
                .batch_execute(&format!("ALTER TABLE {view} RENAME TO {view}_renamed"))
                .await
                .context("view-acl: the creator renames the view")?;
            alice
                .batch_execute(&format!("DROP VIEW {view}_renamed"))
                .await
                .context("view-acl: the creator drops the view")?;
            alice
                .batch_execute(&format!("DROP TABLE {table}"))
                .await
                .context("view-acl: drop the base table")?;
            Ok(())
        })
    })
    .await
}

/// `ALTER TABLE ... OWNER TO` transfers the logical owner. Only the current
/// owner or a space administrator may transfer, and the new owner must be an
/// enabled user of the object's domain. Views follow the same rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alter_owner_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            h.ensure_token_user(&carol_token).await?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?;
            let alice = connect_as(h, "owner-alice", namespace, "alice", &alice_token)
                .await?;
            let bob = connect_as(h, "owner-bob", namespace, "bob", &bob_token)
                .await?;
            let table = unique("owner");
            let view = unique("owner_view");
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("alter-owner: alice creates the table")?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10)"))
                .await
                .context("alter-owner: alice fills the table")?;

            // A same-domain non-owner cannot take the table.
            let code = sqlstate(&bob, &format!("ALTER TABLE {table} OWNER TO bob"))
                .await?;
            ensure!(code == "42501", "non-owner transfer gave {code}");

            alice
                .batch_execute(&format!("ALTER TABLE {table} OWNER TO bob"))
                .await
                .context("alter-owner: the owner transfers the table")?;
            // The transfer is effective for the next statement on the old
            // owner's connection.
            let code = sqlstate(&alice, &format!("ALTER TABLE {table} OWNER TO alice"))
                .await?;
            ensure!(code == "42501", "old owner still transferred: {code}");
            bob
                .batch_execute(&format!("ALTER TABLE {table} OWNER TO alice"))
                .await
                .context("alter-owner: the new owner transfers it back")?;

            // A user outside the table's domain cannot become its owner.
            let code =
                sqlstate(&alice, &format!("ALTER TABLE {table} OWNER TO carol")).await?;
            ensure!(code == "42704", "cross-domain owner gave {code}, expected 42704");

            // CURRENT_USER is a no-op and stays available to the owner.
            alice
                .batch_execute(&format!("ALTER TABLE {table} OWNER TO CURRENT_USER"))
                .await
                .context("alter-owner: OWNER TO CURRENT_USER")?;

            // A schema-qualified transfer must resolve the relation in its own
            // schema. A same-named public table must not become the target.
            let schema = format!("acl_owner_{}", uuid::Uuid::new_v4().simple());
            let custom_table = unique("owner_custom");
            let custom = format!("{schema}.{custom_table}");
            alice
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await
                .context("alter-owner: create the custom schema")?;
            alice
                .batch_execute(&format!("CREATE TABLE {custom} (id BIGINT)"))
                .await
                .context("alter-owner: create the custom table")?;
            alice
                .batch_execute(&format!("CREATE TABLE {custom_table} (id BIGINT)"))
                .await
                .context("alter-owner: create the public homonym")?;
            alice
                .batch_execute(&format!("ALTER TABLE {custom} OWNER TO bob"))
                .await
                .context("alter-owner: transfer the custom table")?;
            ensure!(
                sqlstate(&alice, &format!("DROP TABLE {custom}")).await? == "42501",
                "the old owner must lose the custom table"
            );
            bob.batch_execute(&format!("DROP TABLE {custom}"))
                .await
                .context("alter-owner: the new owner drops the custom table")?;
            alice
                .batch_execute(&format!("DROP TABLE {custom_table}"))
                .await
                .context("alter-owner: the public homonym keeps its owner")?;

            // Views use the same ownership rule.
            alice
                .batch_execute(&format!(
                    "CREATE VIEW {view} AS SELECT id, val FROM {table}"
                ))
                .await
                .context("alter-owner: alice creates the view")?;
            // Load the view into bob's catalog before transfer.
            let count: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {view}"), &[])
                .await
                .context("alter-owner: bob reads the view")?
                .get(0);
            ensure!(count == 1, "bob saw {count} view rows, expected 1");
            let code =
                sqlstate(&bob, &format!("ALTER TABLE {view} OWNER TO bob")).await?;
            ensure!(code == "42501", "non-owner view transfer gave {code}");
            alice
                .batch_execute(&format!("ALTER TABLE {view} OWNER TO bob"))
                .await
                .context("alter-owner: the owner transfers the view")?;
            bob.batch_execute(&format!(
                "CREATE OR REPLACE VIEW {view} AS SELECT id, val FROM {table} WHERE id = 1"
            ))
            .await
            .context("alter-owner: the new view owner replaces it")?;
            bob.batch_execute(&format!("DROP VIEW {view}"))
                .await
                .context("alter-owner: the new view owner drops it")?;
            alice
                .batch_execute(&format!("DROP TABLE {table}"))
                .await
                .context("alter-owner: drop the table")?;
            Ok(())
        })
    })
    .await
}

/// `CREATE USER` creates a real PG login role, grants the domain RBAC roles,
/// and records the user in the directory used by token validation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_user_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            // A dedicated administrator keeps this fixture from making a
            // shared test user an admin while other suites run in parallel.
            let admin = unique("creator");
            let admin_token = h.token(&admin, RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            h.ensure_token_user(&admin_token).await?;
            h.ensure_token_user(&bob_token).await?;
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await
                .context("create-user: make the fixture user a domain admin")?;

            let admin_client =
                connect_as(h, "create-user-admin", &namespace, &admin, &admin_token)
                    .await?;
            let created = unique("created");
            admin_client
                .batch_execute(&format!(
                    "CREATE USER {created} WITH PASSWORD 'created-secret'"
                ))
                .await
                .context("create-user: domain admin creates a user")?;

            let role: bool = reference
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)",
                    &[&created],
                )
                .await?
                .get(0);
            ensure!(role, "the PostgreSQL role was not created");
            let users_role = format!("{RBAC_TEAM_A}_users");
            let row = reference
                .query_one(
                    "SELECT
                       (SELECT EXISTS (SELECT 1 FROM public.lakesoul_user WHERE user_name = $1)),
                       (SELECT EXISTS (SELECT 1 FROM public.domain_user
                                      WHERE domain = $2 AND user_name = $1)),
                       (SELECT EXISTS (SELECT 1 FROM pg_auth_members m
                                       JOIN pg_roles r ON r.oid = m.roleid
                                       JOIN pg_roles u ON u.oid = m.member
                                       WHERE r.rolname = $3 AND u.rolname = $1)),
                       (SELECT EXISTS (SELECT 1 FROM pg_auth_members m
                                       JOIN pg_roles r ON r.oid = m.roleid
                                       JOIN pg_roles u ON u.oid = m.member
                                       WHERE r.rolname = $4 AND u.rolname = $1))",
                    &[&created, &RBAC_TEAM_A, &RBAC_TEAM_A, &users_role],
                )
                .await
                .context("create-user: read directory and memberships")?;
            for (index, label) in [
                "lakesoul_user",
                "domain_user",
                "domain role membership",
                "domain users membership",
            ]
            .iter()
            .enumerate()
            {
                let exists: bool = row.get(index);
                ensure!(exists, "create-user: missing {label}");
            }
            let admins_role = format!("{RBAC_TEAM_A}_admins");
            let admin_grant: bool = reference
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_auth_members m
                                    JOIN pg_roles r ON r.oid = m.roleid
                                    JOIN pg_roles u ON u.oid = m.member
                                    WHERE r.rolname = $2 AND u.rolname = $1)",
                    &[&created, &admins_role],
                )
                .await
                .context("create-user: read admin membership")?
                .get(0);
            ensure!(
                !admin_grant,
                "CREATE USER must never grant the domain admin role"
            );

            // The new user can obtain a token and connect under the same
            // domain; the directory check does not require a pre-existing
            // token-only row.
            let created_token = h.token(&created, RBAC_TEAM_A)?;
            let created_client =
                connect_as(h, "create-user-connect", &namespace, &created, &created_token)
                    .await?;
            created_client
                .batch_execute("SELECT 1")
                .await
                .context("create-user: new user connects")?;

            // The extended protocol uses the same rewrite and hook.
            let prepared_user = unique("prepared");
            let prepared = admin_client
                .prepare(&format!(
                    "CREATE USER {prepared_user} PASSWORD 'prepared-secret'"
                ))
                .await
                .context("create-user: prepare")?;
            admin_client
                .execute(&prepared, &[])
                .await
                .context("create-user: execute prepared")?;
            let prepared_role: bool = reference
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)",
                    &[&prepared_user],
                )
                .await?
                .get(0);
            ensure!(prepared_role, "prepared CREATE USER did not create a role");

            // Token issuance checks the same directory.
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_postgres-lakesoul"))
                .args([
                    "token",
                    "--user",
                    &created,
                    "--group",
                    RBAC_TEAM_A,
                    "--ttl",
                    "5m",
                ])
                .output()
                .context("create-user: run token command")?;
            ensure!(
                output.status.success(),
                "create-user: token command failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let token = String::from_utf8(output.stdout)?.trim().to_string();
            let claims = lakesoul_metadata::JwtServer::new(h.meta().get_client_secret())
                .decode_token(&token)
                .context("create-user: decode issued token")?;
            ensure!(
                claims.sub == created && claims.group == RBAC_TEAM_A,
                "create-user: token claims {claims:?}"
            );

            // Ordinary domain users cannot create users.
            let bob = connect_as(h, "create-user-bob", &namespace, "bob", &bob_token).await?;
            ensure!(
                sqlstate(
                    &bob,
                    &format!("CREATE USER {} PASSWORD 'x'", unique("nope"))
                )
                .await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "a non-admin must not create users"
            );

            // Even a public-domain administrator cannot create tenant users
            // through the SQL path; public users are provisioned by operators.
            let public_token = h.token("public_admin", "public")?;
            h.ensure_token_user(&public_token).await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ('public', 'public_admin') ON CONFLICT DO NOTHING",
                    &[],
                )
                .await
                .context("create-user: make public_admin a public admin")?;
            let public_admin = connect_as(
                h,
                "create-user-public",
                &namespace,
                "public_admin",
                &public_token,
            )
            .await?;
            ensure!(
                sqlstate(
                    &public_admin,
                    &format!("CREATE USER {} PASSWORD 'x'", unique("nope"))
                )
                .await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "CREATE USER must be refused in the public domain"
            );
            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = 'public' AND user_name = 'public_admin'",
                    &[],
                )
                .await?;

            // PASSWORD is mandatory and duplicate roles are 42710.
            ensure!(
                sqlstate(&admin_client, "CREATE USER create_user_no_password").await? == "0A000",
                "CREATE USER must require an explicit password"
            );
            ensure!(
                sqlstate(
                    &admin_client,
                    &format!("CREATE USER {created} PASSWORD 'again'")
                )
                .await?
                    == "42710",
                "duplicate CREATE USER must be 42710"
            );
            admin_client
                .batch_execute(&format!(
                    "CREATE USER IF NOT EXISTS {created} PASSWORD 'ignored'"
                ))
                .await
                .context("create-user: IF NOT EXISTS keeps the existing role")?;
            ensure!(
                sqlstate(&admin_client, "CREATE USER create_user_no_password").await? == "0A000",
                "CREATE USER must remain password-only"
            );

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

/// Role membership is served from the metadata PostgreSQL catalog, so
/// `pg_roles` / `pg_auth_members` joins and psql `\du` see real OIDs. Domain
/// administrators may grant their own membership roles; granting an admin
/// role stays a superuser operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_catalog_and_membership_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let admin = unique("role_admin");
            let admin_token = h.token(&admin, RBAC_TEAM_A)?;
            h.ensure_token_user(&admin_token).await?;
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await
                .context("role-catalog: make the fixture user a domain admin")?;

            let namespace = h.lake_namespace.clone();
            let admin_client =
                connect_as(h, "role-catalog-admin", &namespace, &admin, &admin_token)
                    .await?;
            let member = unique("role_member");
            admin_client
                .batch_execute(&format!(
                    "CREATE USER {member} WITH PASSWORD 'role-secret'"
                ))
                .await
                .context("role-catalog: create a real login role")?;
            let member_token = h.token(&member, RBAC_TEAM_A)?;
            let member_client =
                connect_as(h, "role-catalog-member", &namespace, &member, &member_token)
                    .await?;

            let oid: i32 = member_client
                .query_one("SELECT oid FROM pg_roles WHERE rolname = $1", &[&member])
                .await
                .context("role-catalog: read the member OID")?
                .get(0);
            ensure!(oid > 0, "pg_roles must report a real role OID");

            let expected = vec![RBAC_TEAM_A.to_string(), format!("{RBAC_TEAM_A}_users")];
            let memberships: i64 = member_client
                .query_one(
                    "SELECT count(*) FROM pg_auth_members m
                     JOIN pg_roles r ON r.oid = m.roleid
                     WHERE m.member = $1 AND r.rolname = ANY($2::text[])",
                    &[&oid, &expected],
                )
                .await
                .context("role-catalog: read pg_auth_members")?
                .get(0);
            ensure!(
                memberships == 2,
                "CREATE USER must expose both domain memberships, got {memberships}"
            );

            let psql_du = "SELECT r.rolname, r.rolsuper, r.rolinherit, \
                 r.rolcreaterole, r.rolcreatedb, r.rolcanlogin, \
                 r.rolconnlimit, r.rolvaliduntil, \
                 ARRAY(SELECT b.rolname \
                       FROM pg_catalog.pg_auth_members m \
                       JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) \
                       WHERE m.member = r.oid) as memberof \
                 , r.rolreplication \
                 , r.rolbypassrls \
                 FROM pg_catalog.pg_roles r \
                 WHERE r.rolname !~ '^pg_' \
                 ORDER BY 1";
            let messages = member_client
                .simple_query(psql_du)
                .await
                .context("role-catalog: psql \\du")?;
            let mut memberof = None;
            for message in messages {
                if let SimpleQueryMessage::Row(row) = message
                    && row.get(0) == Some(member.as_str())
                {
                    memberof = row.get(8).map(str::to_string);
                    break;
                }
            }
            let memberof = memberof.context("psql \\du must list the member")?;
            ensure!(
                memberof.contains(RBAC_TEAM_A)
                    && memberof.contains(&format!("{RBAC_TEAM_A}_users")),
                "psql \\du memberof missing the domain memberships: {memberof}"
            );

            // A domain admin can manage the two membership roles, including
            // revoking and re-granting them, but not the admin role.
            admin_client
                .batch_execute(&format!("REVOKE {RBAC_TEAM_A}_users FROM {member}"))
                .await
                .context("role-catalog: revoke the users role")?;
            let remaining: i64 = admin_client
                .query_one(
                    "SELECT count(*) FROM pg_auth_members m
                     JOIN pg_roles r ON r.oid = m.roleid
                     JOIN pg_roles u ON u.oid = m.member
                     WHERE r.rolname = $1 AND u.rolname = $2",
                    &[&format!("{RBAC_TEAM_A}_users"), &member],
                )
                .await
                .context("role-catalog: read the revoked membership")?
                .get(0);
            ensure!(remaining == 0, "REVOKE left a membership behind");
            admin_client
                .batch_execute(&format!("GRANT {RBAC_TEAM_A}_users TO {member}"))
                .await
                .context("role-catalog: grant the users role")?;
            let restored: i64 = admin_client
                .query_one(
                    "SELECT count(*) FROM pg_auth_members m
                     JOIN pg_roles r ON r.oid = m.roleid
                     JOIN pg_roles u ON u.oid = m.member
                     WHERE r.rolname = $1 AND u.rolname = $2",
                    &[&format!("{RBAC_TEAM_A}_users"), &member],
                )
                .await
                .context("role-catalog: read the restored membership")?
                .get(0);
            ensure!(restored == 1, "GRANT did not restore the membership");
            ensure!(
                sqlstate(
                    &admin_client,
                    &format!("GRANT {RBAC_TEAM_A}_admins TO {member}")
                )
                .await?
                    == "42501",
                "a domain admin must not grant the admin role"
            );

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

/// A table grant to a non-login role applies to its members, and a policy
/// addressed to that role follows the same membership graph.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_acl_and_policy_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let team_a_namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let admin_b = unique("role_b_admin");
            let admin_b_token = h.token(&admin_b, RBAC_TEAM_B)?;
            h.ensure_token_user(&admin_b_token).await?;
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_B, &admin_b],
                )
                .await
                .context("role-acl: make the team-B fixture a domain admin")?;
            let admin_b_client =
                connect_as(h, "role-acl-admin-b", &h.lake_namespace, &admin_b, &admin_b_token)
                    .await?;
            let carol = unique("role_carol");
            admin_b_client
                .batch_execute(&format!(
                    "CREATE USER {carol} WITH PASSWORD 'role-acl-secret'"
                ))
                .await
                .context("role-acl: create the team-B member")?;

            let alice =
                connect_as(h, "role-acl-alice", &team_a_namespace, "alice", &alice_token)
                    .await?;
            let table = unique("role_acl");
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("role-acl: create the team-A table")?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES (1, 1), (2, 2)"
                ))
                .await
                .context("role-acl: seed the team-A table")?;
            alice
                .batch_execute(&format!(
                    "GRANT SELECT ON {table} TO {RBAC_TEAM_B}_users"
                ))
                .await
                .context("role-acl: grant to the team-B group")?;

            let carol_token = h.token(&carol, RBAC_TEAM_B)?;
            let carol_client =
                connect_as(h, "role-acl-carol", &team_a_namespace, &carol, &carol_token)
                    .await
                    .context("role-acl: the group grant makes the namespace visible")?;
            let rows: i64 = carol_client
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await
                .context("role-acl: read through the group grant")?
                .get(0);
            ensure!(rows == 2, "group grant visible rows: {rows}");

            // `SET ROLE` switches current_user (but not session_user). A
            // direct grant to carol is invisible to the role identity.
            let private_table = unique("role_private");
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {private_table} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "INSERT INTO {private_table} VALUES (1)"
                ))
                .await?;
            alice
                .batch_execute(&format!("GRANT SELECT ON {private_table} TO {RBAC_TEAM_B}.{carol}"))
                .await?;
            let carol_private =
                connect_as(h, "role-acl-carol-private", &team_a_namespace, &carol, &carol_token)
                    .await?;
            let row = carol_private
                .query_one("SELECT current_user, session_user", &[])
                .await?;
            let current: String = row.get(0);
            let session: String = row.get(1);
            ensure!(
                current == carol && session == carol,
                "role-acl: before SET ROLE current_user/session_user: {current}/{session}"
            );
            let applicable = carol_private
                .query(
                    "SELECT role_name, is_grantable \
                     FROM information_schema.applicable_roles ORDER BY role_name",
                    &[],
                )
                .await
                .context("role-acl: applicable_roles")?;
            ensure!(
                applicable
                    .iter()
                    .any(|row| row.get::<_, String>(0) == format!("{RBAC_TEAM_B}_users")),
                "applicable_roles missing the domain membership: {applicable:?}"
            );
            ensure!(
                applicable
                    .iter()
                    .all(|row| row.get::<_, String>(1) == "NO"),
                "fixture memberships must not be grantable: {applicable:?}"
            );
            let enabled = carol_private
                .query(
                    "SELECT role_name FROM information_schema.enabled_roles \
                     ORDER BY role_name",
                    &[],
                )
                .await
                .context("role-acl: enabled_roles")?;
            ensure!(
                enabled.iter().any(|row| row.get::<_, String>(0) == carol)
                    && enabled.iter().any(|row| {
                        row.get::<_, String>(0) == format!("{RBAC_TEAM_B}_users")
                    }),
                "enabled_roles missing the user or its role: {enabled:?}"
            );
            carol_private
                .batch_execute(&format!("SET ROLE {RBAC_TEAM_B}_users"))
                .await
                .context("role-acl: SET ROLE to a member role")?;
            let effective: String = carol_private
                .query_one("SELECT lakesoul_current_user()", &[])
                .await?
                .get(0);
            ensure!(
                effective == format!("{RBAC_TEAM_B}_users"),
                "role-acl: effective user after SET ROLE: {effective}"
            );
            let row = carol_private
                .query_one("SELECT current_user, session_user", &[])
                .await?;
            let current: String = row.get(0);
            let session: String = row.get(1);
            ensure!(
                current == format!("{RBAC_TEAM_B}_users") && session == carol,
                "role-acl: SET ROLE identities: {current}/{session}"
            );
            ensure!(
                sqlstate(
                    &carol_private,
                    &format!("SELECT count(*) FROM {private_table}")
                )
                .await?
                    == "42P01",
                "the role identity must not see carol's direct grant"
            );
            ensure!(
                sqlstate(&carol_private, &format!("SET ROLE {RBAC_TEAM_A}_users")).await?
                    == "42501",
                "SET ROLE must refuse a role the session user does not hold"
            );
            carol_private
                .batch_execute("RESET ROLE")
                .await
                .context("role-acl: RESET ROLE")?;
            let rows: i64 = carol_private
                .query_one(&format!("SELECT count(*) FROM {private_table}"), &[])
                .await?
                .get(0);
            ensure!(rows == 1, "RESET ROLE should restore carol's direct grant");

            alice
                .batch_execute(&format!(
                    "ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE POLICY role_rows ON {table} FOR SELECT TO {RBAC_TEAM_B}_users \
                     USING (val = 1)"
                ))
                .await
                .context("role-acl: create the role policy")?;
            let role_oid: i32 = alice
                .query_one(
                    "SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1",
                    &[&format!("{RBAC_TEAM_B}_users")],
                )
                .await?
                .get(0);
            let polroles: Vec<i32> = alice
                .query_one(
                    "SELECT polroles FROM pg_catalog.pg_policy \
                     WHERE polname = 'role_rows'",
                    &[],
                )
                .await
                .context("role-acl: pg_policy polroles")?
                .get(0);
            ensure!(
                polroles == vec![role_oid],
                "role policy polroles: expected [{role_oid}], got {polroles:?}"
            );
            let policy_roles: Vec<String> = alice
                .query_one(
                    "SELECT roles FROM pg_catalog.pg_policies \
                     WHERE policyname = 'role_rows'",
                    &[],
                )
                .await
                .context("role-acl: pg_policies roles")?
                .get(0);
            ensure!(
                policy_roles == vec![format!("{RBAC_TEAM_B}_users")],
                "role policy names: {policy_roles:?}"
            );
            // A fresh connection loads the policy with its ACL view; another
            // session's five-second TTL is not part of this contract.
            let carol_client =
                connect_as(h, "role-acl-carol-policy", &team_a_namespace, &carol, &carol_token)
                    .await?;
            let rows: i64 = carol_client
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await
                .context("role-acl: read through the role policy")?
                .get(0);
            ensure!(rows == 1, "role policy visible rows: {rows}");

            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_B, &admin_b],
                )
                .await?;
            alice
                .batch_execute(&format!("DROP TABLE {table}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// A table/column grant can carry `WITH GRANT OPTION`: the holder delegates
/// the same privilege, the catalog reports grantability, and a revoke walks
/// the grantor chain with RESTRICT/CASCADE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grant_option_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let delegate_user = unique("grant_option_delegate");
            let delegate_token = h.token(&delegate_user, RBAC_TEAM_A)?;
            let cross_user = unique("grant_option_cross");
            let cross_token = h.token(&cross_user, RBAC_TEAM_B)?;
            let cross2_user = unique("grant_option_cross2");
            let cross2_token = h.token(&cross2_user, RBAC_TEAM_B)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("grant_option");

            let alice =
                connect_as(h, "grant-option-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("grant-option: create table")?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await?;

            alice
                .batch_execute(&format!(
                    "GRANT SELECT ON {table} TO bob WITH GRANT OPTION"
                ))
                .await
                .context("grant-option: grant SELECT with option")?;
            // Connect after the grant so this session loads the new ACL.
            let bob =
                connect_as(h, "grant-option-bob", &namespace, "bob", &bob_token).await?;
            let row = bob
                .query_one(
                    &format!(
                        "SELECT has_table_privilege('{table}', 'SELECT WITH GRANT OPTION'),
                                has_table_privilege('{table}', 'INSERT WITH GRANT OPTION')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                row.get::<_, bool>(0),
                "the holder must report SELECT WITH GRANT OPTION"
            );
            ensure!(
                !row.get::<_, bool>(1),
                "a read option must not imply a write option"
            );
            let relacl: Option<String> = bob
                .query_one(
                    "SELECT relacl FROM pg_catalog.pg_class WHERE relname = $1",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                relacl.as_deref() == Some("{bob=r*/alice}"),
                "grant-option relacl: {relacl:?}"
            );
            let rows = bob
                .query(
                    "SELECT privilege_type, is_grantable \
                     FROM information_schema.table_privileges \
                     WHERE table_name = $1 ORDER BY 1",
                    &[&table],
                )
                .await?;
            ensure!(
                rows.len() == 1
                    && rows[0].get::<_, String>(0) == "SELECT"
                    && rows[0].get::<_, String>(1) == "YES",
                "grantable table privileges: {rows:?}"
            );

            // Delegation: bob may grant what he holds with the option.
            bob.batch_execute(&format!("GRANT SELECT ON {table} TO {delegate_user}"))
                .await
                .context("grant-option: bob delegates SELECT")?;
            let delegate =
                connect_as(
                h,
                "grant-option-delegate",
                &namespace,
                &delegate_user,
                &delegate_token,
            )
                    .await?;
            let rows: i64 = delegate
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(rows == 2, "delegated SELECT rows: {rows}");
            ensure!(
                sqlstate(&bob, &format!("GRANT INSERT ON {table} TO {delegate_user}")).await?
                    == "42501",
                "a SELECT option must not allow granting writes"
            );

            // bob issued the delegate's grant, so a RESTRICT revoke of his option
            // must refuse; CASCADE removes the dependent grant but leaves
            // bob's own SELECT.
            ensure!(
                sqlstate(
                    &alice,
                    &format!(
                        "REVOKE GRANT OPTION FOR SELECT ON {table} FROM bob"
                    )
                )
                .await?
                    == "2BP01",
                "dependent grants must block a RESTRICT grant-option revoke"
            );
            alice
                .batch_execute(&format!(
                    "REVOKE GRANT OPTION FOR SELECT ON {table} FROM bob CASCADE"
                ))
                .await
                .context("grant-option: cascade the grant option")?;
            // The ACL cache is per session; reconnect to observe the revoke.
            drop(bob);
            let bob = connect_as(
                h,
                "grant-option-bob-after",
                &namespace,
                "bob",
                &bob_token,
            )
            .await?;
            let row = bob
                .query_one(
                    &format!(
                        "SELECT has_table_privilege('{table}', 'SELECT'),
                                has_table_privilege('{table}', 'SELECT WITH GRANT OPTION')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                row.get::<_, bool>(0) && !row.get::<_, bool>(1),
                "bob must keep SELECT but lose the option"
            );
            drop(delegate);
            let delegate = connect_as(
                h,
                "grant-option-delegate-after",
                &namespace,
                &delegate_user,
                &delegate_token,
            )
            .await?;
            ensure!(
                sqlstate(&delegate, &format!("SELECT count(*) FROM {table}")).await?
                    == "42P01",
                "the grant bob issued must be cascaded away"
            );

            // Column-level option: a cross-domain grantee can delegate only
            // the column named in the grant.
            alice
                .batch_execute(&format!(
                    "GRANT SELECT (val) ON {table} TO {RBAC_TEAM_B}.{cross_user} \
                     WITH GRANT OPTION"
                ))
                .await
                .context("grant-option: column grant")?;
            let cross = connect_as(
                h,
                "grant-option-cross",
                &namespace,
                &cross_user,
                &cross_token,
            )
            .await?;
            let row = cross
                .query_one(
                    &format!(
                        "SELECT has_column_privilege('{table}', 'val', \
                                'SELECT WITH GRANT OPTION'),
                                has_column_privilege('{table}', 'id', \
                                'SELECT WITH GRANT OPTION')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                row.get::<_, bool>(0) && !row.get::<_, bool>(1),
                "only the granted column must be grantable"
            );
            ensure!(
                sqlstate(
                    &cross,
                    &format!(
                        "GRANT UPDATE (val) ON {table} TO {RBAC_TEAM_B}.{cross2_user}"
                    )
                )
                .await?
                    == "42501",
                "a SELECT column option must not allow UPDATE"
            );

            cross
                .batch_execute(&format!(
                    "GRANT SELECT (val) ON {table} TO {RBAC_TEAM_B}.{cross2_user}"
                ))
                .await
                .context("grant-option: delegate the column grant")?;
            let cross2 = connect_as(
                h,
                "grant-option-cross2",
                &namespace,
                &cross2_user,
                &cross2_token,
            )
            .await?;
            let rows: i64 = cross2
                .query_one(&format!("SELECT count(val) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(rows == 2, "delegated column rows: {rows}");
            ensure!(
                sqlstate(&cross2, &format!("SELECT count(id) FROM {table}")).await?
                    == "42501",
                "the delegated column grant must not expose other columns"
            );

            alice
                .batch_execute(&format!(
                    "REVOKE GRANT OPTION FOR SELECT (val) ON {table} \
                     FROM {RBAC_TEAM_B}.{cross_user} CASCADE"
                ))
                .await
                .context("grant-option: cascade the column option")?;
            drop(cross2);
            let cross2 = connect_as(
                h,
                "grant-option-cross2-after",
                &namespace,
                &cross2_user,
                &cross2_token,
            )
            .await?;
            ensure!(
                sqlstate(&cross2, &format!("SELECT count(val) FROM {table}")).await?
                    == "42P01",
                "the column grant cross issued must be cascaded away"
            );
            drop(cross);
            let cross = connect_as(
                h,
                "grant-option-cross-after",
                &namespace,
                &cross_user,
                &cross_token,
            )
            .await?;
            let row = cross
                .query_one(
                    &format!(
                        "SELECT has_column_privilege('{table}', 'val', 'SELECT'), \
                                has_column_privilege('{table}', 'val', \
                                'SELECT WITH GRANT OPTION')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                row.get::<_, bool>(0) && !row.get::<_, bool>(1),
                "cross must keep the column privilege but lose the option"
            );

            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM bob"))
                .await?;
            alice
                .batch_execute(&format!(
                    "REVOKE ALL ON {table} FROM {RBAC_TEAM_B}.{cross_user}"
                ))
                .await?;
            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// Federation objects use the same default as LakeSoul tables: readable in the
/// domain, writable only by the creator or a domain administrator.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn federation_acl_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let namespace = h.lake_namespace.clone();
            let server = unique("federation_server");
            let table = unique("federation_table");

            let alice =
                connect_as(h, "federation-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE SERVER {server} FOREIGN DATA WRAPPER external_file_wrapper"
                ))
                .await
                .context("federation: create server")?;
            alice
                .batch_execute(&format!(
                    "CREATE FOREIGN TABLE {table} (id BIGINT, name TEXT) \
                     SERVER {server} OPTIONS (path 's3://lakesoul-test-bucket/federation/no-such.csv', format 'csv')"
                ))
                .await
                .context("federation: create foreign table")?;

            let bob =
                connect_as(h, "federation-bob", &namespace, "bob", &bob_token).await?;
            ensure!(
                listed_in_catalog(&bob, &table).await?,
                "same-domain user must list the foreign table"
            );
            let carol =
                connect_as(h, "federation-carol", &namespace, "carol", &carol_token)
                    .await?;
            ensure!(
                !listed_in_catalog(&carol, &table).await?,
                "cross-domain user must not list the foreign table"
            );
            ensure!(
                sqlstate(&carol, &format!("SELECT * FROM {table}")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "cross-domain foreign table must look missing"
            );

            // The creator and a team-A space administrator are outside their
            // rights when the connection acts in team B.
            let alice_b_token = h.token("alice", RBAC_TEAM_B)?;
            let alice_b =
                connect_as(h, "federation-alice-b", &namespace, "alice", &alice_b_token)
                    .await?;
            ensure!(
                !listed_in_catalog(&alice_b, &table).await?,
                "a cross-domain creator must not list the foreign table"
            );
            ensure!(
                sqlstate(&alice_b, &format!("SELECT * FROM {table}")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "a cross-domain creator must see the foreign table as missing"
            );

            let federation_admin = unique("federation_admin");
            let federation_admin_token =
                h.token(&federation_admin, RBAC_TEAM_B)?;
            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &federation_admin],
                )
                .await
                .context("federation: make the fixture a team-A admin")?;
            let admin_b = connect_as(
                h,
                "federation-admin-b",
                &namespace,
                &federation_admin,
                &federation_admin_token,
            )
            .await?;
            ensure!(
                !listed_in_catalog(&admin_b, &table).await?,
                "a cross-domain administrator must not list the foreign table"
            );
            ensure!(
                sqlstate(&admin_b, &format!("SELECT * FROM {table}")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "a cross-domain administrator must see the foreign table as missing"
            );
            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &federation_admin],
                )
                .await?;

            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {table} VALUES (1, 'x')")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "same-domain reader must not write the foreign table"
            );
            ensure!(
                sqlstate(&bob, &format!("DROP FOREIGN TABLE {table}")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "same-domain reader must not drop the foreign table"
            );
            ensure!(
                sqlstate(
                    &bob,
                    &format!(
                        "CREATE FOREIGN TABLE {} (id BIGINT) SERVER {server}",
                        unique("federation_nope")
                    )
                )
                .await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "same-domain reader must not create a table on the server"
            );
            ensure!(
                sqlstate(&bob, &format!("DROP SERVER {server}")).await?
                    == SqlState::INSUFFICIENT_PRIVILEGE.code(),
                "same-domain reader must not drop the server"
            );

            // IF EXISTS suppresses a missing table or server, including one
            // that another domain owns and this connection cannot see.
            bob.batch_execute("DROP FOREIGN TABLE IF EXISTS federation_missing")
                .await?;
            bob.batch_execute("DROP SERVER IF EXISTS federation_missing")
                .await?;
            carol
                .batch_execute(&format!("DROP FOREIGN TABLE IF EXISTS {table}"))
                .await
                .context("federation: hidden IF EXISTS table")?;
            carol
                .batch_execute(&format!("DROP SERVER IF EXISTS {server}"))
                .await
                .context("federation: hidden IF EXISTS server")?;

            alice
                .batch_execute(&format!("DROP FOREIGN TABLE {table}"))
                .await
                .context("federation: owner drops foreign table")?;
            alice
                .batch_execute(&format!("DROP SERVER {server}"))
                .await
                .context("federation: owner drops server")?;
            Ok(())
        })
    })
    .await
}

/// A valid token for a user that no domain administrator created is refused
/// before a session is built.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_directory_user_is_rejected() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let user = unique("missing_user");
            let token = h.token(&user, RBAC_TEAM_A)?;
            let config = h.lake_config_as(&h.lake_namespace, &user, Some(&token));
            let error = match h.connect_attempt(&config).await? {
                Ok(_) => bail!("an unlisted user connected"),
                Err(error) => error,
            };
            let db = error
                .as_db_error()
                .context("expected an authentication error")?;
            ensure!(
                db.code().code() == SqlState::INVALID_PASSWORD.code(),
                "unknown user gave {}, expected 28P01",
                db.code().code()
            );
            ensure!(
                !db.message().to_lowercase().contains("directory")
                    && !db.message().to_lowercase().contains("enabled"),
                "the refusal must not reveal the directory state: {}",
                db.message()
            );
            Ok(())
        })
    })
    .await
}

/// Disabling a directory entry takes effect for new connections after the
/// five-second cache, without restarting the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_directory_user_is_rejected() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let user = unique("disabled_user");
            let token = h.token(&user, RBAC_TEAM_A)?;
            h.ensure_token_user(&token).await?;
            connect_as(h, "disabled-first", &h.lake_namespace, &user, &token).await?;

            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "UPDATE public.domain_user SET disabled = true
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &user],
                )
                .await
                .context("disabled-user: disable the directory entry")?;
            // The server cached the successful lookup for five seconds.
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;

            let config = h.lake_config_as(&h.lake_namespace, &user, Some(&token));
            let error = match h.connect_attempt(&config).await? {
                Ok(_) => bail!("a disabled user connected"),
                Err(error) => error,
            };
            let db = error
                .as_db_error()
                .context("expected an authentication error")?;
            ensure!(
                db.code().code() == SqlState::INVALID_PASSWORD.code(),
                "disabled user gave {}, expected 28P01",
                db.code().code()
            );

            reference
                .execute(
                    "DELETE FROM public.domain_user
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &user],
                )
                .await?;
            reference
                .execute(
                    "DELETE FROM public.lakesoul_user WHERE user_name = $1",
                    &[&user],
                )
                .await?;
            Ok(())
        })
    })
    .await
}

/// Read-side guardrails discovered in the ACL audit: SELECT INTO is refused,
/// hidden tables are 42P01 in SELECT/COPY/DESCRIBE, and information_schema does
/// not list them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_audit_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("audit_hidden");

            let alice = connect_as(h, "audit-alice", &namespace, "alice", &alice_token)
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10)"))
                .await?;

            let carol = connect_as(h, "audit-carol", &namespace, "carol", &carol_token)
                .await?;
            ensure!(
                sqlstate(&carol, &format!("SELECT * FROM {table}")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "hidden SELECT must be 42P01"
            );
            ensure!(
                sqlstate(
                    &carol,
                    &format!("COPY (SELECT * FROM {table}) TO STDOUT")
                )
                .await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "hidden COPY query must be 42P01"
            );
            ensure!(
                sqlstate(&carol, &format!("DESCRIBE {table}")).await?
                    == SqlState::UNDEFINED_TABLE.code(),
                "hidden DESCRIBE must be 42P01"
            );
            let listed: i64 = carol
                .query_one(
                    "SELECT count(*) FROM information_schema.tables WHERE table_name = $1",
                    &[&table],
                )
                .await?
                .get(0);
            ensure!(
                listed == 0,
                "information_schema.tables must not list a hidden table"
            );

            ensure!(
                sqlstate(&alice, "SELECT 1 INTO acl_select_into_target").await?
                    == "0A000",
                "SELECT INTO must be refused"
            );
            let extended_error = alice
                .prepare("SELECT 1 INTO acl_select_into_prepared")
                .await
                .expect_err("SELECT INTO must be refused at Parse");
            ensure!(
                extended_error
                    .as_db_error()
                    .is_some_and(|db| db.code().code() == "0A000"),
                "prepared SELECT INTO gave {extended_error}"
            );

            alice
                .batch_execute(&format!("DROP TABLE {table}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// A cross-domain read grant makes the table visible, but it must not also
/// carry the creator's or a space administrator's RLS bypass. Ownership and
/// admin rights are identities in the table's domain; the granted token acts
/// in another domain and is an ordinary subject user.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_domain_owner_and_admin_stay_subject_to_rls() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_a_token = h.token("alice", RBAC_TEAM_A)?;
            let alice_b_token = h.token("alice", RBAC_TEAM_B)?;
            let admin = unique("rls_cross_admin");
            let admin_b_token = h.token(&admin, RBAC_TEAM_B)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("rls_cross_owned");

            let alice_a =
                connect_as(h, "rls-cross-owner-a", &namespace, "alice", &alice_a_token)
                    .await?;
            alice_a
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await?;
            alice_a
                .batch_execute(&format!("INSERT INTO {table} VALUES (1, 10), (2, 20)"))
                .await?;
            alice_a
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            alice_a
                .batch_execute(&format!(
                    "CREATE POLICY only_one ON {table} FOR SELECT USING (id = 1)"
                ))
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(&table, &namespace)
                .await?
                .context("rls-cross: table metadata missing")?;

            let reference = h.connect_reference().await?;
            reference
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await?;

            for (user, token, label) in [
                ("alice", &alice_b_token, "rls-cross-owner-granted"),
                (admin.as_str(), &admin_b_token, "rls-cross-admin-granted"),
            ] {
                h.meta()
                    .grant_table_privilege(
                        &info.table_id,
                        RBAC_TEAM_B,
                        user,
                        lakesoul_metadata::acl::Privilege::Read,
                        "alice",
                    )
                    .await?;
                let client = connect_as(h, label, &namespace, user, token).await?;
                let count: i64 = client
                    .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                    .await?
                    .get(0);
                ensure!(
                    count == 1,
                    "{user} bypassed RLS through a cross-domain grant: saw {count} rows"
                );
            }

            // The same identity rule applies to direct file access: the
            // cross-domain owner/admin must not be allowed to read the files
            // behind the RLS table just because they created or administer it.
            let path = info.table_path.clone();
            let pool = h.meta().pooled_client();
            let pool = pool.lock().await.clone();
            let restricted: Option<bool> = pool
                .query_opt(
                    "SELECT lakesoul_direct_access_restricted_by_path($1, $2, $3)",
                    lakesoul_metadata::QueryType::RO,
                    &[&path, &"alice", &RBAC_TEAM_B],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                restricted == Some(true),
                "a cross-domain owner must be restricted for direct file access"
            );

            reference
                .execute(
                    "DELETE FROM public.domain_admin
                     WHERE domain = $1 AND user_name = $2",
                    &[&RBAC_TEAM_A, &admin],
                )
                .await?;
            alice_a
                .batch_execute(&format!("DROP TABLE {table}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// An external-file foreign table reads object-store files directly, past the
/// SQL planner and the S3 proxy. Creating one over a restricted LakeSoul
/// table's path must fail even though the foreign table itself is in the
/// caller's namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_file_cannot_read_restricted_table_path() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("fdw_restricted");
            let server = unique("fdw_server");
            let foreign = unique("fdw_foreign");
            let restricted_path =
                format!("s3://lakesoul-test-bucket/restricted/{table}/");

            let alice =
                connect_as(h, "fdw-acl-alice", &namespace, "alice", &alice_token).await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(&table, &namespace)
                .await?
                .context("fdw-acl: table metadata missing")?;
            let pool = h.meta().pooled_client();
            let pool = pool.lock().await.clone();
            pool.execute(
                "UPDATE public.table_info SET table_path = $1 WHERE table_id = $2",
                lakesoul_metadata::QueryType::RW,
                &[&restricted_path, &info.table_id],
            )
            .await?;
            pool.execute(
                "UPDATE public.table_path_id SET table_path = $1 WHERE table_id = $2",
                lakesoul_metadata::QueryType::RW,
                &[&restricted_path, &info.table_id],
            )
            .await?;
            let restricted: Option<bool> = pool
                .query_opt(
                    "SELECT lakesoul_direct_access_restricted_by_path($1, $2, $3)",
                    lakesoul_metadata::QueryType::RO,
                    &[&restricted_path, &"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                restricted == Some(true),
                "the SQL direct-access helper must mark the path restricted, got {restricted:?}"
            );

            let bob = connect_as(h, "fdw-acl-bob", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!(
                "CREATE SERVER {server} FOREIGN DATA WRAPPER external_file_wrapper"
            ))
            .await?;
            let backend: Option<String> = pool
                .query_opt(
                    "SELECT backend FROM federation.servers WHERE server_name = $1",
                    lakesoul_metadata::QueryType::RO,
                    &[&server],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                backend.as_deref() == Some("external_file"),
                "unexpected federation backend: {backend:?}"
            );
            let error = bob
                .batch_execute(&format!(
                    "CREATE FOREIGN TABLE {foreign} (id BIGINT) SERVER {server} \
                     OPTIONS (path '{restricted_path}', format 'csv')"
                ))
                .await
                .expect_err("an external-file table must not point at a restricted path");
            ensure!(
                error
                    .as_db_error()
                    .is_some_and(|db| db.message().contains("permission denied")),
                "unexpected external-file error: {error}"
            );

            bob.batch_execute(&format!("DROP SERVER {server}")).await?;
            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// A path ACL must match the same object even when the caller spells the
/// storage scheme differently (`s3://` versus `s3a://`). Otherwise the S3
/// proxy and external-file checks would miss the table and fail open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_acl_ignores_storage_scheme() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("scheme_acl");
            let server = unique("scheme_server");
            let foreign = unique("scheme_foreign");
            let stored_path = format!("s3a://lakesoul-test-bucket/scheme/{table}/");
            let requested_path = format!("s3://lakesoul-test-bucket/scheme/{table}/");

            let alice =
                connect_as(h, "scheme-acl-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(&table, &namespace)
                .await?
                .context("scheme-acl: table metadata missing")?;
            let pool = h.meta().pooled_client();
            let pool = pool.lock().await.clone();
            pool.execute(
                "UPDATE public.table_info SET table_path = $1 WHERE table_id = $2",
                lakesoul_metadata::QueryType::RW,
                &[&stored_path, &info.table_id],
            )
            .await?;
            pool.execute(
                "UPDATE public.table_path_id SET table_path = $1 WHERE table_id = $2",
                lakesoul_metadata::QueryType::RW,
                &[&stored_path, &info.table_id],
            )
            .await?;

            let privilege: Option<String> = pool
                .query_opt(
                    "SELECT lakesoul_table_privilege_by_path($1, $2, $3)",
                    lakesoul_metadata::QueryType::RO,
                    &[&requested_path, &"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                privilege.as_deref() == Some("ro"),
                "scheme-insensitive path privilege expected ro, got {privilege:?}"
            );
            let nested = format!("{requested_path}part=1/file.parquet");
            let nested_privilege: Option<String> = pool
                .query_opt(
                    "SELECT lakesoul_table_privilege_by_prefix($1, $2, $3)",
                    lakesoul_metadata::QueryType::RO,
                    &[&nested, &"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                nested_privilege.as_deref() == Some("ro"),
                "a file below the table must resolve to the table, got {nested_privilege:?}"
            );
            let root_privilege: Option<String> = pool
                .query_opt(
                    "SELECT lakesoul_table_privilege_by_prefix(
                         's3://lakesoul-test-bucket/', $1, $2
                     )",
                    lakesoul_metadata::QueryType::RO,
                    &[&"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                root_privilege.is_none(),
                "a bucket root must not inherit a table ACL, got {root_privilege:?}"
            );
            let restricted: Option<bool> = pool
                .query_opt(
                    "SELECT lakesoul_direct_access_restricted_by_path($1, $2, $3)",
                    lakesoul_metadata::QueryType::RO,
                    &[&requested_path, &"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                restricted == Some(false),
                "a readable table must not be restricted, got {restricted:?}"
            );

            alice
                .batch_execute(&format!("REVOKE ALL ON {table} FROM bob"))
                .await?;
            let privilege: Option<String> = pool
                .query_opt(
                    "SELECT lakesoul_table_privilege_by_path($1, $2, $3)",
                    lakesoul_metadata::QueryType::RO,
                    &[&requested_path, &"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                privilege.as_deref() == Some("none"),
                "scheme-insensitive path privilege expected none, got {privilege:?}"
            );

            let bob =
                connect_as(h, "scheme-acl-bob", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!(
                "CREATE SERVER {server} FOREIGN DATA WRAPPER external_file_wrapper"
            ))
            .await?;
            let error = bob
                .batch_execute(&format!(
                    "CREATE FOREIGN TABLE {foreign} (id BIGINT) SERVER {server} \
                     OPTIONS (path '{requested_path}', format 'csv')"
                ))
                .await
                .expect_err("the storage scheme must not bypass the table ACL");
            ensure!(
                error
                    .as_db_error()
                    .is_some_and(|db| db.message().contains("permission denied")),
                "unexpected external-file error: {error}"
            );

            bob.batch_execute(&format!("DROP SERVER {server}")).await?;
            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// A foreign table created before a table becomes restricted must stop
/// resolving once RLS is enabled; the check cannot only live in CREATE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_file_scan_is_refused_after_rls() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = unique("fdw_scan");
            let server = unique("fdw_scan_server");
            let foreign = unique("fdw_scan_foreign");
            let path = format!("s3://lakesoul-test-bucket/restricted/{table}/");

            let alice =
                connect_as(h, "fdw-scan-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(&table, &namespace)
                .await?
                .context("fdw-scan: table metadata missing")?;
            let pool = h.meta().pooled_client();
            let pool = pool.lock().await.clone();
            pool.execute(
                "UPDATE public.table_info SET table_path = $1 WHERE table_id = $2",
                lakesoul_metadata::QueryType::RW,
                &[&path, &info.table_id],
            )
            .await?;
            pool.execute(
                "UPDATE public.table_path_id SET table_path = $1 WHERE table_id = $2",
                lakesoul_metadata::QueryType::RW,
                &[&path, &info.table_id],
            )
            .await?;

            let bob =
                connect_as(h, "fdw-scan-bob", &namespace, "bob", &bob_token).await?;
            bob.batch_execute(&format!(
                "CREATE SERVER {server} FOREIGN DATA WRAPPER external_file_wrapper"
            ))
            .await?;
            bob.batch_execute(&format!(
                "CREATE FOREIGN TABLE {foreign} (id BIGINT) SERVER {server} \
                 OPTIONS (path '{path}', format 'csv')"
            ))
            .await?;

            alice
                .batch_execute(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"))
                .await?;
            let error = bob
                .query_one(&format!("SELECT count(*) FROM {foreign}"), &[])
                .await
                .expect_err("the foreign table must stop resolving after RLS");
            ensure!(
                error
                    .as_db_error()
                    .is_some_and(|db| db.code().code() == "42P01"),
                "unexpected scan error: {error}"
            );

            bob.batch_execute(&format!("DROP FOREIGN TABLE {foreign}"))
                .await?;
            bob.batch_execute(&format!("DROP SERVER {server}")).await?;
            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// ACLs are keyed by `(namespace, schema, table)`. A same-named public table
/// and PostgreSQL-only table must not share a grant, a revoke or a catalog
/// privilege row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_qualified_acl_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let schema = format!("acl_marts_{}", uuid::Uuid::new_v4().simple());
            let table = unique("acl_same");
            let custom = format!("{schema}.{table}");
            let public = table.clone();

            let alice =
                connect_as(h, "schema-acl-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {public} (id BIGINT NOT NULL PRIMARY KEY, val TEXT)"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {custom} (id BIGINT NOT NULL PRIMARY KEY, val TEXT)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {public} VALUES (1, 'public')"))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {custom} VALUES (2, 'custom')"))
                .await?;

            // Same-domain users are read-only by default on both relations.
            let bob =
                connect_as(h, "schema-acl-bob", &namespace, "bob", &bob_token).await?;
            let rows: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {custom}"), &[])
                .await?
                .get(0);
            ensure!(rows == 1, "bob must read the custom table by default");
            ensure!(
                sqlstate(&bob, &format!("INSERT INTO {custom} VALUES (3, 'denied')"))
                    .await?
                    == "42501",
                "a read-only user must not write the custom table"
            );
            ensure!(
                sqlstate(&bob, &format!("DROP TABLE {custom}")).await? == "42501",
                "a read-only user must not drop the custom table"
            );

            // Revoke only the public name; the custom relation keeps its
            // default privilege. If ACLs collapsed by name, this would hide
            // both relations.
            alice
                .batch_execute(&format!("REVOKE ALL ON {public} FROM bob"))
                .await?;
            let bob =
                connect_as(h, "schema-acl-bob-2", &namespace, "bob", &bob_token).await?;
            let rows: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {custom}"), &[])
                .await?
                .get(0);
            ensure!(
                rows == 1,
                "a revoke on public.{table} must not hide {custom}"
            );
            ensure!(
                sqlstate(&bob, &format!("SELECT count(*) FROM {public}")).await?
                    == "42P01",
                "the revoked public table must stay hidden"
            );

            // A direct grant on the custom relation is resolved by schema.
            alice
                .batch_execute(&format!("GRANT SELECT ON {custom} TO bob"))
                .await?;
            let bob =
                connect_as(h, "schema-acl-bob-3", &namespace, "bob", &bob_token).await?;
            let row = bob
                .query_one(
                    &format!(
                        "SELECT has_table_privilege('{custom}', 'SELECT'), \
                                has_table_privilege('{public}', 'SELECT')"
                    ),
                    &[],
                )
                .await?;
            ensure!(row.get::<_, bool>(0), "custom table privilege missing");
            ensure!(!row.get::<_, bool>(1), "public table privilege leaked");

            let rows: i64 = bob
                .query_one(
                    &format!(
                        "SELECT count(*) FROM information_schema.table_privileges \
                         WHERE table_schema = '{schema}' \
                           AND table_name = '{table}' \
                           AND privilege_type = 'SELECT'"
                    ),
                    &[],
                )
                .await?
                .get(0);
            ensure!(
                rows == 1,
                "information_schema.table_privileges must report schema {schema}"
            );
            let rows: i64 = bob
                .query_one(
                    &format!(
                        "SELECT count(*) FROM information_schema.column_privileges \
                         WHERE table_schema = '{schema}' \
                           AND table_name = '{table}' \
                           AND column_name = 'val' \
                           AND privilege_type = 'SELECT'"
                    ),
                    &[],
                )
                .await?
                .get(0);
            ensure!(
                rows >= 1,
                "information_schema.column_privileges must report schema {schema}"
            );

            // ALL TABLES IN SCHEMA follows the selected schema, not public.
            alice
                .batch_execute(&format!(
                    "GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO bob"
                ))
                .await?;
            let bob =
                connect_as(h, "schema-acl-bob-4", &namespace, "bob", &bob_token).await?;
            let rows: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {custom}"), &[])
                .await?
                .get(0);
            ensure!(rows == 1, "ALL TABLES IN SCHEMA must include {custom}");

            alice
                .batch_execute(&format!("ALTER TABLE {custom} CREATE TAG schema_tag"))
                .await?;
            alice
                .batch_execute(&format!("ALTER TABLE {custom} DROP TAG schema_tag"))
                .await?;

            // DROP SCHEMA is namespace DDL: a read-only namespace user must
            // not remove an empty schema created by someone else. Use the
            // team-A namespace (the base namespace is public and therefore
            // always writable) and pin bob to an explicit ro namespace grant.
            let team_a_namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let empty_schema = format!("acl_drop_{}", uuid::Uuid::new_v4().simple());
            let team_a_alice = connect_as(
                h,
                "schema-drop-alice",
                &team_a_namespace,
                "alice",
                &alice_token,
            )
            .await?;
            team_a_alice
                .batch_execute(&format!("CREATE SCHEMA {empty_schema}"))
                .await?;
            let pool = h.meta().pooled_client();
            let pool = pool.lock().await.clone();
            pool.execute(
                "insert into namespace_acl(
                     namespace, grantee_domain, grantee_kind, grantee,
                     privilege, granted_by
                 ) values ($1, $2, 'user', $3, 'ro', $4)
                 on conflict (namespace, grantee_domain, grantee_kind, grantee)
                 do update set privilege = 'ro'",
                lakesoul_metadata::QueryType::RW,
                &[&team_a_namespace, &RBAC_TEAM_A, &"bob", &"alice"],
            )
            .await?;
            let privilege: Option<String> = pool
                .query_opt(
                    "select lakesoul_namespace_privilege_for_domains(
                         $1, $2, ARRAY[$3]::TEXT[]
                     )",
                    lakesoul_metadata::QueryType::RO,
                    &[&team_a_namespace, &"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure!(
                privilege.as_deref() == Some("ro"),
                "explicit namespace_acl ro grant did not apply: {privilege:?}"
            );
            // Connect after the grant so this connection's ACL view includes
            // the explicit ro row.
            let team_a_bob =
                connect_as(h, "schema-drop-bob", &team_a_namespace, "bob", &bob_token)
                    .await?;
            ensure!(
                sqlstate(&team_a_bob, &format!("DROP SCHEMA {empty_schema}")).await?
                    == "42501",
                "a read-only namespace user must not drop a schema"
            );
            pool.execute(
                "delete from namespace_acl
                 where namespace = $1 and grantee_kind = 'user'
                   and grantee_domain = $2 and grantee = $3",
                lakesoul_metadata::QueryType::RW,
                &[&team_a_namespace, &RBAC_TEAM_A, &"bob"],
            )
            .await?;
            team_a_alice
                .batch_execute(&format!("DROP SCHEMA {empty_schema}"))
                .await?;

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

/// A custom schema is owned by its creator's domain: namespace readers may
/// use it, but only the owner (or a domain administrator) may create objects
/// in it or drop it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_ownership_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let schema = unique("owned_schema");
            let table = format!("{schema}.t");

            let alice =
                connect_as(h, "schema-owner-alice", &namespace, "alice", &alice_token)
                    .await?;
            let bob =
                connect_as(h, "schema-owner-bob", &namespace, "bob", &bob_token).await?;

            alice
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await?;
            // Let the peer connection refresh its ACL view.
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            bob.simple_query("SELECT 1").await?;

            let alice_privileges = alice
                .query_one(
                    &format!(
                        "SELECT has_schema_privilege('{schema}', 'USAGE'), \
                                has_schema_privilege('{schema}', 'CREATE')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                alice_privileges.get::<_, bool>(0) && alice_privileges.get::<_, bool>(1),
                "the schema creator must hold USAGE and CREATE"
            );

            let bob_privileges = bob
                .query_one(
                    &format!(
                        "SELECT has_schema_privilege('{schema}', 'USAGE'), \
                                has_schema_privilege('{schema}', 'CREATE')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                bob_privileges.get::<_, bool>(0),
                "a same-domain reader must hold USAGE"
            );
            ensure!(
                !bob_privileges.get::<_, bool>(1),
                "a same-domain reader must not hold CREATE"
            );

            ensure!(
                sqlstate(&bob, &format!("CREATE TABLE {schema}.bob_t (id INT)")).await?
                    == "42501",
                "a non-owner must not create a table in another user's schema"
            );
            ensure!(
                sqlstate(&bob, &format!("DROP SCHEMA {schema}")).await? == "42501",
                "a non-owner must not drop another user's schema"
            );
            // Explicit schema grants are modeled: granting CREATE flips the
            // schema to explicit mode (with the legacy USAGE default
            // materialized), so bob gains CREATE but keeps USAGE.
            alice
                .batch_execute(&format!("GRANT CREATE ON SCHEMA {schema} TO bob"))
                .await?;
            let bob =
                connect_as(h, "schema-acl-create-bob", &namespace, "bob", &bob_token)
                    .await?;
            let bob_privileges = bob
                .query_one(
                    &format!(
                        "SELECT has_schema_privilege('{schema}', 'USAGE'), \
                                has_schema_privilege('{schema}', 'CREATE')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                bob_privileges.get::<_, bool>(0) && bob_privileges.get::<_, bool>(1),
                "an explicit CREATE grant must report USAGE and CREATE"
            );

            alice
                .batch_execute(&format!("CREATE TABLE {table} (id INT)"))
                .await?;
            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            alice
                .batch_execute(&format!("DROP SCHEMA {schema}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// `GRANT`/`REVOKE ON DATABASE` maps onto the namespace ACL:
/// CONNECT/TEMP -> ro, CREATE/ALL -> rw, matching has_database_privilege.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn database_acl_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let erin_token = h.token("erin", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let pool = h.meta().pooled_client();
            {
                let guard = pool.lock().await;
                let connection = guard.get(lakesoul_metadata::QueryType::RW).await?;
                connection
                    .execute(
                        "update namespace set creator = 'alice' where namespace = $1::TEXT",
                        &[&namespace],
                    )
                    .await?;
            }
            let alice =
                connect_as(h, "db-acl-alice", &namespace, "alice", &alice_token).await?;
            let bob = connect_as(h, "db-acl-bob-1", &namespace, "bob", &bob_token).await?;
            let privileges = |client_database: &str| {
                format!(
                    "SELECT has_database_privilege('{client_database}', 'CONNECT'), \
                            has_database_privilege('{client_database}', 'CREATE')"
                )
            };
            let read = |conn: Client, sql: String| async move {
                let row = conn.query_one(&sql, &[]).await?;
                Ok::<_, anyhow::Error>((row.get::<_, bool>(0), row.get::<_, bool>(1)))
            };
            ensure!(
                read(bob, privileges(&namespace)).await? == (true, true),
                "same-domain users start with namespace rw"
            );

            alice
                .batch_execute(&format!(
                    "GRANT CONNECT ON DATABASE {namespace} TO bob"
                ))
                .await?;
            let bob = connect_as(h, "db-acl-bob-2", &namespace, "bob", &bob_token).await?;
            ensure!(
                read(bob, privileges(&namespace)).await? == (true, false),
                "CONNECT maps to namespace ro"
            );

            let bob = connect_as(h, "db-acl-bob-3", &namespace, "bob", &bob_token).await?;
            let create_state = sqlstate(
                &bob,
                &format!("GRANT CONNECT ON DATABASE {namespace} TO erin"),
            )
            .await?;
            ensure!(
                create_state == "42501",
                "a non-owner must not grant database privileges, got {create_state}"
            );

            alice
                .batch_execute(&format!(
                    "GRANT CREATE ON DATABASE {namespace} TO bob"
                ))
                .await?;
            let bob = connect_as(h, "db-acl-bob-4", &namespace, "bob", &bob_token).await?;
            ensure!(
                read(bob, privileges(&namespace)).await? == (true, true),
                "CREATE maps to namespace rw"
            );

            alice
                .batch_execute(&format!(
                    "REVOKE CREATE ON DATABASE {namespace} FROM bob"
                ))
                .await?;
            let bob = connect_as(h, "db-acl-bob-5", &namespace, "bob", &bob_token).await?;
            ensure!(
                read(bob, privileges(&namespace)).await? == (true, false),
                "REVOKE CREATE leaves read access"
            );
            alice
                .batch_execute(&format!(
                    "REVOKE CONNECT ON DATABASE {namespace} FROM bob"
                ))
                .await?;
            ensure!(
                connect_as(h, "db-acl-bob-6", &namespace, "bob", &bob_token)
                    .await
                    .is_err(),
                "REVOKE CONNECT hides the namespace from the user"
            );
            {
                let guard = pool.lock().await;
                let connection = guard.get(lakesoul_metadata::QueryType::RO).await?;
                let privilege: String = connection
                    .query_one(
                        "select privilege from namespace_acl \
                         where namespace = $1::TEXT and grantee_kind = 'user' \
                           and grantee_domain = $2::TEXT and grantee = 'bob'",
                        &[&namespace, &RBAC_TEAM_A],
                    )
                    .await?
                    .get(0);
                ensure!(
                    privilege == "none",
                    "REVOKE CONNECT stores an explicit none, got {privilege}"
                );
            }
            alice
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON DATABASE {namespace} TO PUBLIC"
                ))
                .await?;
            let erin =
                connect_as(h, "db-acl-erin-1", &namespace, "erin", &erin_token).await?;
            ensure!(
                read(erin, privileges(&namespace)).await? == (true, true),
                "PUBLIC grants every user of the database's domain"
            );
            // A user's explicit row wins over the domain-wide PUBLIC grant.
            alice
                .batch_execute(&format!(
                    "GRANT CONNECT ON DATABASE {namespace} TO bob"
                ))
                .await?;
            let bob = connect_as(h, "db-acl-bob-7", &namespace, "bob", &bob_token).await?;
            ensure!(
                read(bob, privileges(&namespace)).await? == (true, false),
                "bob's explicit CONNECT row overrides PUBLIC rw"
            );

            // Refused forms.
            ensure!(
                sqlstate(
                    &alice,
                    &format!("GRANT SELECT ON DATABASE {namespace} TO bob")
                )
                .await?
                    == "0A000",
                "SELECT is not a database privilege"
            );
            ensure!(
                sqlstate(&alice, "GRANT CONNECT ON DATABASE other_db TO bob").await?
                    == "0A000",
                "cross-database grants are refused"
            );
            ensure!(
                sqlstate(
                    &alice,
                    &format!(
                        "GRANT CONNECT ON DATABASE {namespace} TO {RBAC_TEAM_B}.carol"
                    )
                )
                .await?
                    == "0A000",
                "a cross-domain database grant is refused"
            );
            ensure!(
                sqlstate(
                    &alice,
                    &format!(
                        "GRANT CONNECT ON DATABASE {namespace} TO bob WITH GRANT OPTION"
                    )
                )
                .await?
                    == "0A000",
                "database grants have no grant option"
            );
            alice.simple_query("BEGIN").await?;
            ensure!(
                sqlstate(
                    &alice,
                    &format!("GRANT CONNECT ON DATABASE {namespace} TO bob")
                )
                .await?
                    == "0A000",
                "database grants run outside transaction blocks"
            );
            alice.simple_query("ROLLBACK").await?;
            let _ = carol_token;
            Ok(())
        })
    })
    .await
}

/// `ALTER TABLE ... SET SCHEMA` requires table ownership and CREATE on the
/// target schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relation_set_schema_acl_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let schema_a = format!("move_acl_a_{}", uuid::Uuid::new_v4().simple());
            let schema_b = format!("move_acl_b_{}", uuid::Uuid::new_v4().simple());
            let schema_c = format!("move_acl_c_{}", uuid::Uuid::new_v4().simple());
            let alice =
                connect_as(h, "set-schema-alice", &namespace, "alice", &alice_token)
                    .await?;
            for schema in [&schema_a, &schema_b, &schema_c] {
                alice
                    .batch_execute(&format!("CREATE SCHEMA {schema}"))
                    .await?;
            }
            alice
                .batch_execute(&format!("CREATE TABLE {schema_a}.t (id INT)"))
                .await?;
            alice
                .batch_execute(&format!("CREATE TABLE {schema_c}.t (id INT)"))
                .await?;

            let bob =
                connect_as(h, "set-schema-bob-1", &namespace, "bob", &bob_token).await?;
            ensure!(
                sqlstate(
                    &bob,
                    &format!("ALTER TABLE {schema_a}.t SET SCHEMA {schema_b}")
                )
                .await?
                    == "42501",
                "a non-owner cannot move another user's table"
            );

            // Bob owns his own table; moving it needs CREATE on the target.
            let bob_schema = format!("bob_move_{}", uuid::Uuid::new_v4().simple());
            bob.batch_execute(&format!("CREATE SCHEMA {bob_schema}"))
                .await?;
            bob.batch_execute(&format!("CREATE TABLE {bob_schema}.mine (id INT)"))
                .await?;
            ensure!(
                sqlstate(
                    &bob,
                    &format!("ALTER TABLE {bob_schema}.mine SET SCHEMA {schema_b}")
                )
                .await?
                    == "42501",
                "moving needs CREATE on the target schema"
            );
            alice
                .batch_execute(&format!("GRANT CREATE ON SCHEMA {schema_b} TO bob"))
                .await?;
            bob.batch_execute(&format!(
                "ALTER TABLE {bob_schema}.mine SET SCHEMA {schema_b}"
            ))
            .await?;
            // The source schema is now empty and owned by bob.
            bob.batch_execute(&format!("CREATE TABLE {bob_schema}.mine2 (id INT)"))
                .await?;
            ensure!(
                sqlstate(
                    &bob,
                    &format!("ALTER TABLE {bob_schema}.mine2 SET SCHEMA {schema_a}")
                )
                .await?
                    == "42501",
                "moving into a schema without CREATE stays refused"
            );
            Ok(())
        })
    })
    .await
}

/// Explicit `GRANT`/`REVOKE ON SCHEMA`: legacy default until the first grant
/// materializes it, then USAGE/CREATE come from `pg.schema_acl` rows (with
/// WITH GRANT OPTION delegation), while namespace privilege stays the cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_acl_contract() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let dave_token = h.token("dave", RBAC_TEAM_A)?;
            let carol_token = h.token("carol", RBAC_TEAM_B)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let schema = unique("acl_schema");
            let renamed = format!("{schema}_renamed");
            let table = unique("acl_schema_t");
            let qualified = format!("{schema}.{table}");

            let alice =
                connect_as(h, "schema-grant-alice", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {qualified} (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await?;
            alice
                .batch_execute(&format!("INSERT INTO {qualified} VALUES (1)"))
                .await?;

            // Legacy rules before any explicit grant.
            let bob = connect_as(h, "schema-grant-bob-1", &namespace, "bob", &bob_token)
                .await?;
            let privileges = bob
                .query_one(
                    &format!(
                        "SELECT has_schema_privilege('{schema}', 'USAGE'), \
                                has_schema_privilege('{schema}', 'CREATE')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                privileges.get::<_, bool>(0) && !privileges.get::<_, bool>(1),
                "legacy access: same-domain reader has USAGE but not CREATE"
            );
            ensure!(
                sqlstate(&bob, &format!("CREATE TABLE {schema}.bob_t (id INT)")).await?
                    == "42501",
                "legacy access: non-owner must not create in the schema"
            );

            // GRANT CREATE materializes the legacy USAGE default (snapshot
            // PUBLIC row) and adds bob's CREATE.
            alice
                .batch_execute(&format!("GRANT CREATE ON SCHEMA {schema} TO bob"))
                .await?;
            let bob = connect_as(h, "schema-grant-bob-2", &namespace, "bob", &bob_token)
                .await?;
            let privileges = bob
                .query_one(
                    &format!(
                        "SELECT has_schema_privilege('{schema}', 'USAGE'), \
                                has_schema_privilege('{schema}', 'CREATE')"
                    ),
                    &[],
                )
                .await?;
            ensure!(
                privileges.get::<_, bool>(0) && privileges.get::<_, bool>(1),
                "snapshot must keep legacy USAGE while adding CREATE"
            );
            bob.batch_execute(&format!("CREATE TABLE {schema}.bob_t (id INT)"))
                .await?;
            ensure!(
                sqlstate(&bob, &format!("ALTER SCHEMA {schema} RENAME TO {renamed}"))
                    .await?
                    == "42501",
                "an explicit CREATE grant must not allow schema DDL"
            );

            // Delegation: alice grants bob USAGE WITH GRANT OPTION. Once
            // the option is revoked bob can no longer delegate; re-granting
            // it lets bob grant to dave.
            alice
                .batch_execute(&format!(
                    "GRANT USAGE ON SCHEMA {schema} TO bob WITH GRANT OPTION"
                ))
                .await?;
            alice
                .batch_execute(&format!(
                    "REVOKE GRANT OPTION FOR USAGE ON SCHEMA {schema} FROM bob"
                ))
                .await?;
            let bob = connect_as(h, "schema-grant-bob-3", &namespace, "bob", &bob_token)
                .await?;
            ensure!(
                sqlstate(&bob, &format!("GRANT USAGE ON SCHEMA {schema} TO dave"))
                    .await?
                    == "42501",
                "bob must not delegate after losing the grant option"
            );
            alice
                .batch_execute(&format!(
                    "GRANT USAGE ON SCHEMA {schema} TO bob WITH GRANT OPTION"
                ))
                .await?;
            let bob = connect_as(h, "schema-grant-bob-3b", &namespace, "bob", &bob_token)
                .await?;
            bob.batch_execute(&format!("GRANT USAGE ON SCHEMA {schema} TO dave"))
                .await?;

            // REVOKE USAGE FROM PUBLIC removes the materialized default.
            // Explicit rows (bob's own, dave's via bob) keep working; a
            // cross-domain table grant alone is no longer enough.
            alice
                .batch_execute(&format!("REVOKE USAGE ON SCHEMA {schema} FROM PUBLIC"))
                .await?;
            let dave =
                connect_as(h, "schema-grant-dave-1", &namespace, "dave", &dave_token)
                    .await?;
            let rows: i64 = dave
                .query_one(&format!("SELECT count(*) FROM {qualified}"), &[])
                .await?
                .get(0);
            ensure!(rows == 1, "dave must keep USAGE via bob's delegated grant");

            alice
                .batch_execute(&format!(
                    "GRANT SELECT ON {qualified} TO {RBAC_TEAM_B}.carol"
                ))
                .await?;
            let carol =
                connect_as(h, "schema-grant-carol-1", &namespace, "carol", &carol_token)
                    .await?;
            let usage: bool = carol
                .query_one(
                    &format!("SELECT has_schema_privilege('{schema}', 'USAGE')"),
                    &[],
                )
                .await?
                .get(0);
            ensure!(
                !usage,
                "a cross-domain table grant alone must not confer schema USAGE"
            );
            ensure!(
                sqlstate(&carol, &format!("SELECT count(*) FROM {qualified}")).await?
                    == "42P01",
                "without schema USAGE the granted table must stay hidden"
            );
            ensure!(
                sqlstate(
                    &alice,
                    &format!("GRANT CREATE ON SCHEMA {schema} TO {RBAC_TEAM_B}.carol")
                )
                .await?
                    == "0A000",
                "a cross-domain CREATE grant must be refused"
            );
            alice
                .batch_execute(&format!(
                    "GRANT USAGE ON SCHEMA {schema} TO {RBAC_TEAM_B}.carol"
                ))
                .await?;
            let carol =
                connect_as(h, "schema-grant-carol-2", &namespace, "carol", &carol_token)
                    .await?;
            let rows: i64 = carol
                .query_one(&format!("SELECT count(*) FROM {qualified}"), &[])
                .await?
                .get(0);
            ensure!(rows == 1, "explicit cross-domain USAGE must restore access");

            // Unsupported forms.
            ensure!(
                sqlstate(&alice, &format!("GRANT SELECT ON SCHEMA {schema} TO bob"))
                    .await?
                    == "0A000",
                "SELECT is not a schema privilege"
            );
            ensure!(
                sqlstate(&alice, "GRANT USAGE ON SCHEMA public TO bob").await? == "0A000",
                "the implicit public schema takes no schema ACL"
            );

            // The grantor chain restricts plain revokes while dependents
            // exist.
            ensure!(
                sqlstate(&alice, &format!("REVOKE USAGE ON SCHEMA {schema} FROM bob"))
                    .await?
                    == "2BP01",
                "RESTRICT must refuse while dave's delegated grant depends on bob"
            );
            alice
                .batch_execute(&format!(
                    "REVOKE USAGE ON SCHEMA {schema} FROM bob CASCADE"
                ))
                .await?;
            let dave =
                connect_as(h, "schema-grant-dave-2", &namespace, "dave", &dave_token)
                    .await?;
            ensure!(
                sqlstate(&dave, &format!("SELECT count(*) FROM {qualified}")).await?
                    == "42P01",
                "CASCADE must revoke dave's delegated USAGE with bob's"
            );

            // Renaming a schema carries its ACL rows to the new name.
            alice
                .batch_execute(&format!("GRANT USAGE ON SCHEMA {schema} TO bob"))
                .await?;
            alice
                .batch_execute(&format!("ALTER SCHEMA {schema} RENAME TO {renamed}"))
                .await?;
            let bob = connect_as(h, "schema-grant-bob-5", &namespace, "bob", &bob_token)
                .await?;
            let rows: i64 = bob
                .query_one(&format!("SELECT count(*) FROM {renamed}.{table}"), &[])
                .await?
                .get(0);
            ensure!(rows == 1, "schema ACL rows must follow a rename");

            let acl_text: String = bob
                .query_one(&format!("SELECT lakesoul_schema_acl('{renamed}')"), &[])
                .await?
                .get(0);
            ensure!(
                acl_text.contains("alice=UC/alice"),
                "nspacl must show the owner entry: {acl_text}"
            );
            ensure!(
                acl_text.contains("bob=CU/alice"),
                "nspacl must show bob's explicit CREATE+USAGE row: {acl_text}"
            );

            let alice =
                connect_as(h, "schema-grant-alice-2", &namespace, "alice", &alice_token)
                    .await?;
            alice
                .batch_execute(&format!("DROP SCHEMA {renamed} CASCADE"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// Role, grant and policy statements take effect at once and refuse any open
/// block, so a multi-statement simple-query message containing one is not run
/// in an implicit transaction. Without a write it runs statement by statement;
/// with a write it is refused before the first statement, because the write
/// could not be undone together with the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn access_control_statements_in_a_simple_query_batch() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let owner = unique("batch_owner");
            let owner_token = h.token(&owner, RBAC_TEAM_A)?;
            h.ensure_token_user(&owner_token).await?;
            h.connect_reference()
                .await?
                .execute(
                    "INSERT INTO public.domain_admin(domain, user_name)
                     VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&RBAC_TEAM_A, &owner],
                )
                .await
                .context("batch-acl: make the owner a domain admin")?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let client =
                connect_as(h, "batch-acl-owner", &namespace, &owner, &owner_token)
                    .await?;
            let member = unique("batch_member");
            client
                .batch_execute(&format!("CREATE USER {member} WITH PASSWORD 'batch-acl'"))
                .await
                .context("batch-acl: create the member")?;
            let member_token = h.token(&member, RBAC_TEAM_A)?;
            let table = unique("batch_acl");
            client
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("batch-acl: create the table")?;

            let as_member =
                || connect_as(h, "batch-acl-member", &namespace, &member, &member_token);
            let insert_as_member = async |id: i64| -> Result<Option<String>> {
                let client = as_member().await?;
                match client
                    .simple_query(&format!("INSERT INTO {table} VALUES ({id}, 1)"))
                    .await
                {
                    Ok(_) => Ok(None),
                    Err(error) => Ok(Some(
                        error
                            .as_db_error()
                            .context("batch-acl: expected a server error")?
                            .code()
                            .code()
                            .to_string(),
                    )),
                }
            };

            // The role a batch selects applies to the rest of the batch and
            // stays with the session.
            let session = as_member().await?;
            let users_role = format!("{RBAC_TEAM_A}_users");
            let current_user = |messages: &[SimpleQueryMessage]| {
                messages.iter().find_map(|message| match message {
                    SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
                    _ => None,
                })
            };
            let rows = session
                .simple_query(&format!("SET ROLE {users_role}; SELECT current_user"))
                .await
                .context("batch-acl: SET ROLE; SELECT")?;
            ensure!(
                current_user(&rows).as_deref() == Some(users_role.as_str()),
                "SET ROLE must apply to the rest of its batch: {rows:?}"
            );
            let rows = session
                .simple_query("RESET ROLE; SELECT current_user")
                .await
                .context("batch-acl: RESET ROLE; SELECT")?;
            ensure!(
                current_user(&rows).as_deref() == Some(member.as_str()),
                "RESET ROLE must apply to the rest of its batch: {rows:?}"
            );

            ensure!(
                insert_as_member(1).await?.as_deref() == Some("42501"),
                "the member must not write before the grant"
            );

            // A write in the batch: refused as a whole, in either order.
            let grant = format!("GRANT INSERT ON {table} TO {member}");
            let insert = format!("INSERT INTO {table} VALUES (2, 2)");
            for sql in [
                format!("{insert}; {grant}"),
                format!("{grant}; {insert}"),
                format!("SELECT 1; {grant}; DELETE FROM {table} WHERE id = 2"),
                format!("SET ROLE {users_role}; {insert}"),
            ] {
                let error = client
                    .simple_query(&sql)
                    .await
                    .err()
                    .with_context(|| format!("{sql}: expected a refusal"))?;
                let error = error
                    .as_db_error()
                    .with_context(|| format!("{sql}: expected a server error"))?;
                ensure!(
                    error.code().code() == "0A000"
                        && error.message().contains("cannot be combined with a write"),
                    "{sql}: {} {}",
                    error.code().code(),
                    error.message()
                );
            }
            let written: i64 = client
                .query_one(&format!("SELECT count(*) FROM {table}"), &[])
                .await?
                .get(0);
            ensure!(written == 0, "a refused batch wrote {written} rows");
            ensure!(
                insert_as_member(1).await?.as_deref() == Some("42501"),
                "a refused batch must not apply its GRANT"
            );

            // Without a write each statement takes effect when it runs.
            for sql in [
                format!("SELECT 1; {grant}"),
                format!("{grant}; GRANT SELECT ON {table} TO {member}"),
                format!("ALTER USER {member} LOGIN; SELECT 1"),
                format!(
                    "CREATE POLICY batch_rows ON {table} FOR SELECT USING (val = 1); \
                     SELECT 1"
                ),
                format!("DROP POLICY batch_rows ON {table}; SELECT 1"),
            ] {
                client
                    .simple_query(&sql)
                    .await
                    .with_context(|| format!("batch-acl: {sql}"))?;
            }
            ensure!(
                insert_as_member(1).await?.is_none(),
                "the batched GRANT must let the member write"
            );

            // A later failure does not undo a statement that took effect.
            let code = sqlstate(
                &client,
                &format!("REVOKE ALL ON {table} FROM {member}; SELECT 1 / 0"),
            )
            .await?;
            ensure!(code != "0A000", "REVOKE; SELECT 1 / 0 was refused");
            ensure!(
                insert_as_member(3).await?.is_some(),
                "REVOKE stays in effect when a later statement fails"
            );
            Ok(())
        })
    })
    .await
}
