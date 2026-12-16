// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Vector metadata security tests. Fixtures use transaction-private UUID schemas
//! and, for role coverage, transaction-private UUID roles in a disposable DB.

use lakesoul_metadata::error::Result;
use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceRequest, enqueue_in_transaction,
};
use lakesoul_metadata::{
    MetaDataClient, PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, QueryType,
    pg_config_from_env,
};
use tokio_postgres::{Client, NoTls, Transaction, error::SqlState};
use uuid::Uuid;

#[path = "../support/vector_metadata.rs"]
mod vector_metadata_fixture;
use vector_metadata_fixture::{security_ddl, source_and_queue_ddl};

const ADMIN_URL: &str = "LAKESOUL_VECTOR_METADATA_SECURITY_TEST_ADMIN_URL";

fn private_name(label: &str) -> String {
    format!("vec_security_{label}_{}", Uuid::new_v4().simple())
}

async fn setup(tx: &Transaction<'_>, schema: &str) -> Result<()> {
    tx.batch_execute(&format!(
        "create schema {schema};
         set local search_path to {schema}, pg_catalog;
         create table table_info (table_id text primary key, reader name);
         create table index_commit (commit_id bigint primary key);
         insert into table_info (table_id) values ('first'), ('second');
         insert into index_commit values (1), (2), (3);"
    ))
    .await?;
    tx.batch_execute(source_and_queue_ddl()).await?;
    Ok(())
}

async fn insert_proofs(tx: &Transaction<'_>) -> Result<()> {
    tx.batch_execute(
        "insert into index_source_snapshot
           (commit_id, table_id, partition_desc, column_name, bucket_id,
            source_partition_version, index_epoch, schema_identity, codebook_id,
            protocol_version, visibility_complete, proof)
         values
           (1,'first','-5','vec',0,0,0,'schema','codebook',3,true,
            '{\"visibility_complete\":true,\"cdc_visibility_complete\":false,\"extra\":\"preserved\"}'),
           (2,'second','-5','vec',0,0,0,'schema','codebook',3,true,
            '{\"visibility_complete\":true,\"cdc_visibility_complete\":false}');",
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn upgrade_quarantines_legacy_rows_once_and_preserves_nonvector_work() -> Result<()>
{
    let client = MetaDataClient::from_env().await?;
    let pool = client.pooled_client().lock().await.clone();
    let mut conn = pool.get(QueryType::RW).await?;
    let mut tx = conn.transaction().await?;
    let schema = private_name("upgrade");
    setup(&tx, &schema).await?;
    insert_proofs(&tx).await?;
    tx.batch_execute(
        "insert into maintenance_queue(table_id, partition_desc, requested_actions, state)
         values ('first','-5',6,'pending'), ('second','-5',0,'pending');",
    )
    .await?;
    {
        let mixed = tx.transaction().await?;
        mixed.execute(
            "insert into maintenance_queue(table_id, partition_desc, requested_actions, state)
             values ('first','mixed',7,'pending')",
            &[],
        ).await?;
        let error = mixed.batch_execute(security_ddl()).await.unwrap_err();
        assert_eq!(
            error.code(),
            Some(&SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE)
        );
        mixed.rollback().await?;
    }
    tx.batch_execute(security_ddl()).await?;

    let row = tx
        .query_one(
            "select count(*), bool_and(not visibility_complete
                and proof->'visibility_complete' = 'false'::jsonb),
                max(proof->>'extra') from index_source_snapshot",
            &[],
        )
        .await?;
    assert_eq!(row.get::<_, i64>(0), 2);
    assert!(row.get::<_, bool>(1));
    assert_eq!(row.get::<_, String>(2), "preserved");
    let row = tx
        .query_one("select count(*) from maintenance_queue", &[])
        .await?;
    assert_eq!(row.get::<_, i64>(0), 0);

    tx.batch_execute(
        "update index_source_snapshot set visibility_complete = true,
            proof = jsonb_set(proof, '{visibility_complete}', 'true'::jsonb) where commit_id = 1;
         insert into maintenance_queue(table_id, partition_desc, requested_actions, state)
            values ('first','-5',2,'pending');",
    ).await?;
    tx.batch_execute(security_ddl()).await?;
    let row = tx
        .query_one(
            "select visibility_complete, (select count(*) from maintenance_queue)
         from index_source_snapshot where commit_id = 1",
            &[],
        )
        .await?;
    assert!(row.get::<_, bool>(0));
    assert_eq!(row.get::<_, i64>(1), 1);

    // The runtime trust anchor is the deployment's public.table_info.
    // Even this securely installed private lookalike cannot be used by it.
    let request = MaintenanceRequest::new(
        "second",
        "-5",
        1,
        0,
        MaintenanceActions::INDEX_CATCHUP,
        0,
    )?;
    assert!(matches!(
        enqueue_in_transaction(&tx, &request).await,
        Err(lakesoul_metadata::LakeSoulMetaDataError::CommitConflict(message))
            if message.contains("provisioned owner-only metadata schema")
    ));
    tx.rollback().await?;
    Ok(())
}

async fn privileged_test_connection() -> Result<Client> {
    let url = match std::env::var(ADMIN_URL) {
        Ok(url) => url,
        Err(std::env::VarError::NotPresent) => {
            pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?
        }
        Err(error) => panic!("invalid {ADMIN_URL}: {error}"),
    };
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(async move { connection.await.expect("test PostgreSQL connection") });
    let role = client
        .query_one(
            "select rolsuper from pg_catalog.pg_roles where rolname = current_user",
            &[],
        )
        .await?;
    assert!(
        role.get::<_, bool>(0),
        "use a disposable PostgreSQL superuser for ownership-transfer and SET ROLE tests, or set {ADMIN_URL}"
    );
    Ok(client)
}

#[tokio::test]
async fn vector_permissions_follow_native_visibility_and_deny_tenant_writes() -> Result<()>
{
    let mut client = privileged_test_connection().await?;
    let mut tx = client.transaction().await?;
    let schema = private_name("schema");
    let owner = private_name("owner");
    let alice = private_name("alice");
    let bob = private_name("bob");
    setup(&tx, &schema).await?;
    tx.batch_execute(&format!(
        "create role {owner} nologin;
         create role {alice} nologin;
         create role {bob} nologin;
         alter schema {schema} owner to {owner};
         alter table table_info owner to {owner};
         alter table index_commit owner to {owner};
         update table_info set reader = '{alice}' where table_id = 'first';
         update table_info set reader = '{bob}' where table_id = 'second';
         alter table table_info enable row level security;
         create policy test_native_visibility on table_info for select using (reader = current_user);
         grant usage, create on schema {schema} to {alice};
         grant usage on schema {schema} to {bob};
         grant usage, update on sequence maintenance_queue_lease_token_seq to {alice};"
    )).await?;

    {
        let untrusted = tx.transaction().await?;
        untrusted
            .batch_execute(&format!("set local role {alice}"))
            .await?;
        let error = untrusted.batch_execute(security_ddl()).await.unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));
        untrusted.rollback().await?;
    }
    for object in [
        "index_source_snapshot",
        "maintenance_queue",
        "maintenance_queue_lease_token_seq",
    ] {
        let untrusted = tx.transaction().await?;
        let kind = if object.ends_with("_seq") {
            "sequence"
        } else {
            "table"
        };
        untrusted
            .batch_execute(&format!("alter {kind} {object} owner to {alice}"))
            .await?;
        let error = untrusted.batch_execute(security_ddl()).await.unwrap_err();
        assert!(
            error
                .as_db_error()
                .is_some_and(|error| error.message().contains("untrusted owner"))
        );
        untrusted.rollback().await?;
    }
    // The installer is the superuser, the actual metadata owner is a NOLOGIN
    // ordinary role, and the vector objects started out owned by the installer.
    tx.batch_execute(security_ddl()).await?;
    tx.batch_execute(&format!("set local role {owner}")).await?;
    insert_proofs(&tx).await?;
    tx.batch_execute(
        "insert into maintenance_queue(table_id, partition_desc, requested_actions, state)
         values ('first','-5',2,'pending'), ('second','-5',4,'pending');
         select nextval('maintenance_queue_lease_token_seq');
         reset role;",
    ).await?;

    // Reproduce the native bootstrap's blanket CRUD grants only in this schema.
    tx.batch_execute(&format!(
        "grant select, insert, update, delete on all tables in schema {schema} to {alice}, {bob};"
    )).await?;
    let requested = vec![1_i64, 2, 1, 99];
    for (tenant, visible) in [(&alice, "first"), (&bob, "second")] {
        tx.batch_execute(&format!("set local role {tenant}"))
            .await?;
        for table in ["index_source_snapshot", "maintenance_queue"] {
            let rows = tx
                .query(&format!("select table_id from {table}"), &[])
                .await?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get::<_, String>(0), visible);
            if table == "index_source_snapshot" {
                let requested_rows = tx
                    .query(
                        "select proof.commit_id from
                           (select distinct pg_catalog.unnest($1::pg_catalog.int8[]) as requested_id) requested
                           join index_source_snapshot proof on proof.commit_id = requested.requested_id
                         where proof.protocol_version = $2 order by proof.commit_id",
                        &[
                            &requested,
                            &lakesoul_metadata::index_source::INDEX_SOURCE_PROTOCOL_VERSION,
                        ],
                    )
                    .await?;
                let expected_commit = if visible == "first" { 1_i64 } else { 2_i64 };
                assert_eq!(
                    requested_rows
                        .iter()
                        .map(|row| row.get::<_, i64>(0))
                        .collect::<Vec<_>>(),
                    vec![expected_commit]
                );
            }
            assert_eq!(
                tx.execute(&format!("update {table} set table_id = table_id"), &[])
                    .await?,
                0
            );
            assert_eq!(tx.execute(&format!("delete from {table}"), &[]).await?, 0);
        }
        assert!(!tx.query_one(
            "select has_sequence_privilege(current_user, 'maintenance_queue_lease_token_seq', 'USAGE')",
            &[],
        ).await?.get::<_, bool>(0));
        for insert in [
            "insert into maintenance_queue(table_id, partition_desc) values ($1, 'other')",
            "insert into index_source_snapshot select 3, table_id, partition_desc, column_name,
                    bucket_id, source_partition_version, index_epoch, schema_identity, codebook_id,
                    protocol_version, visibility_complete, cdc_visibility_complete, proof, table_guard
             from index_source_snapshot where table_id = $1",
        ] {
            let attempt = tx.transaction().await?;
            let error = attempt.execute(insert, &[&visible]).await.unwrap_err();
            assert_eq!(error.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));
            attempt.rollback().await?;
        }
        tx.batch_execute("reset role").await?;
    }
    tx.rollback().await?;
    Ok(())
}
