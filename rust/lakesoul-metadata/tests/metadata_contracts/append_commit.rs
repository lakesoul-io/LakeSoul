// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Integration tests for [`MetaDataClient::commit_append`], the single
//! transaction behind an unconditional (non-CAS) append.
//!
//! They require a running PostgreSQL configured through `LAKESOUL_PG_*`, like
//! `commit_occ.rs` and `transaction_commit.rs`, and use unique table names.

use std::sync::Arc;

use lakesoul_metadata::error::Result;
use lakesoul_metadata::{
    LakeSoulMetaDataError, MetaDataClient, PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY,
    PooledClient, QueryType, pg_config_from_env,
};
use lakesoul_metadata_proto::entity::{
    CommitOp, DataCommitInfo, DataFileOp, FileOp, PartitionInfo, TableInfo, Uuid,
};

const NAMESPACE: &str = "default";

fn unique_name(tag: &str) -> String {
    format!("append_{tag}_{}", uuid::Uuid::new_v4().simple())
}

async fn create_test_table(client: &MetaDataClient, name: &str) -> Result<TableInfo> {
    let table_id = format!("table_{}", uuid::Uuid::new_v4());
    let table = TableInfo {
        table_id,
        table_name: name.to_string(),
        table_namespace: NAMESPACE.to_string(),
        table_path: format!("file:///tmp/{name}"),
        table_schema: "[]".to_string(),
        properties: "{}".to_string(),
        partitions: ";".to_string(),
        domain: "public".to_string(),
        ..Default::default()
    };
    client.create_table(table.clone()).await?;
    Ok(table)
}

fn commit(
    table: &TableInfo,
    partition_desc: &str,
    seed: u64,
    file_op: FileOp,
) -> DataCommitInfo {
    DataCommitInfo {
        table_id: table.table_id.clone(),
        partition_desc: partition_desc.to_string(),
        commit_id: Some(Uuid {
            high: seed,
            low: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        }),
        file_ops: vec![DataFileOp {
            path: format!("/tmp/{partition_desc}/f{seed}.parquet"),
            file_op: file_op as i32,
            size: 1,
            file_exist_cols: "id".to_string(),
        }],
        commit_op: CommitOp::AppendCommit as i32,
        timestamp: 1,
        committed: true,
        domain: "public".to_string(),
        ..Default::default()
    }
}

async fn latest(
    client: &MetaDataClient,
    table_id: &str,
    desc: &str,
) -> Result<Option<PartitionInfo>> {
    Ok(client
        .get_partition_info_by_table_id_and_partition_list(table_id, &[desc.to_string()])
        .await?
        .into_iter()
        .next())
}

/// A failure after the first partition of the transaction was mutated must
/// roll back the whole publication: no partition version and no committed or
/// uncommitted data-commit row of the failed writer.
#[tokio::test]
async fn definite_abort_after_first_partition_publishes_nothing() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let name = unique_name("abort");
    let table = create_test_table(&client, &name).await?;

    // The second partition's file_op is invalid, so the transaction fails
    // after partition `p1`'s partition row and data-commit row were written.
    let mut p1 = commit(&table, "p1", 1, FileOp::Add);
    let mut p2 = commit(&table, "p2", 2, FileOp::Add);
    p2.file_ops[0].file_op = 99;
    let error = client
        .commit_append(&table, vec![p1.clone(), p2])
        .await
        .expect_err("invalid file_op must fail the publication");
    assert!(
        !matches!(error, LakeSoulMetaDataError::InsertCommitOutcomeUnknown(_)),
        "an error raised before COMMIT is a definite abort, got {error:?}"
    );

    for desc in ["p1", "p2"] {
        assert!(
            latest(&client, &table.table_id, desc).await?.is_none(),
            "partition {desc} must have no published version"
        );
    }
    let commit_id = p1
        .commit_id
        .take()
        .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
        .expect("commit id");
    assert!(
        client
            .get_single_data_commit_info(&table.table_id, "p1", &commit_id)
            .await?
            .is_none(),
        "the failed writer's data-commit row must not exist, committed or not"
    );

    client.drop_table(&name, NAMESPACE).await?;
    Ok(())
}

/// An identity change between planning and publication is refused without
/// retrying and without publishing a row.
#[tokio::test]
async fn identity_drift_is_a_definite_conflict() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let name = unique_name("identity");
    let table = create_test_table(&client, &name).await?;

    client
        .update_table_properties(&table.table_id, "{\"changed\":true}")
        .await?;
    let error = client
        .commit_append(&table, vec![commit(&table, "p1", 1, FileOp::Add)])
        .await
        .expect_err("the planned definition is stale");
    assert!(
        matches!(error, LakeSoulMetaDataError::CommitConflict(_)),
        "identity drift is a CommitConflict, got {error:?}"
    );
    assert!(
        latest(&client, &table.table_id, "p1").await?.is_none(),
        "a refused publication must not create a partition version"
    );

    client.drop_table(&name, NAMESPACE).await?;
    Ok(())
}

/// A lost partition-version race is retried with the same commit ids against a
/// fresh head, so the append still publishes exactly once afterwards.
#[tokio::test]
async fn lost_version_race_is_retried_against_a_fresh_head() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let name = unique_name("retry");
    let table = create_test_table(&client, &name).await?;

    let pool = PooledClient::try_new(
        pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?,
        None,
    )
    .await?;
    let suffix = uuid::Uuid::new_v4().simple();
    let sequence = format!("append_retry_seq_{suffix}");
    let function = format!("append_retry_fault_{suffix}");
    let trigger = format!("append_retry_fault_{suffix}");
    // `nextval` survives the rollback of the failing attempt, so exactly the
    // first insert into this table loses the version race and the retry wins.
    pool.batch_execute(
        &format!(
            "CREATE SEQUENCE {sequence}; \
             CREATE FUNCTION public.{function}() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN \
               IF NEW.table_id = '{table_id}' AND nextval('{sequence}') = 1 THEN \
                 RAISE unique_violation USING MESSAGE = \
                   'injected partition version race'; \
               END IF; \
               RETURN NEW; \
             END $$; \
             CREATE TRIGGER {trigger} BEFORE INSERT ON partition_info \
               FOR EACH ROW EXECUTE FUNCTION public.{function}()",
            table_id = table.table_id,
        ),
        QueryType::RW,
    )
    .await?;
    let published = client
        .commit_append(&table, vec![commit(&table, "p1", 7, FileOp::Add)])
        .await;
    pool.batch_execute(
        &format!(
            "DROP TRIGGER {trigger} ON partition_info; \
             DROP FUNCTION public.{function}(); DROP SEQUENCE {sequence}"
        ),
        QueryType::RW,
    )
    .await?;

    let commit_ids = published.expect("the retry must publish after one lost race");
    assert_eq!(commit_ids.len(), 1);
    let head = latest(&client, &table.table_id, "p1")
        .await?
        .expect("the retried append published a partition version");
    assert_eq!(head.version, 0);
    assert_eq!(head.snapshot.len(), 1);
    assert_eq!(
        uuid::Uuid::from_u64_pair(head.snapshot[0].high, head.snapshot[0].low)
            .to_string(),
        commit_ids[0]
    );

    client.drop_table(&name, NAMESPACE).await?;
    Ok(())
}

/// Two independent coordinators (separate clients and pools) appending to the
/// same partition concurrently all succeed; the final snapshot contains every
/// commit exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_coordinators_append_without_losing_commits() -> Result<()> {
    let first = Arc::new(MetaDataClient::from_env().await?);
    let second = Arc::new(MetaDataClient::from_env().await?);
    let name = unique_name("peer");
    let table = create_test_table(&first, &name).await?;

    const PER_WRITER: u64 = 5;
    let run = |client: Arc<MetaDataClient>, table: TableInfo, base: u64| async move {
        let mut ids = Vec::new();
        for offset in 0..PER_WRITER {
            ids.push(
                client
                    .commit_append(
                        &table,
                        vec![commit(&table, "p1", base + offset, FileOp::Add)],
                    )
                    .await?
                    .remove(0),
            );
        }
        Ok::<_, LakeSoulMetaDataError>(ids)
    };
    let (left, right) = tokio::join!(
        run(Arc::clone(&first), table.clone(), 100),
        run(Arc::clone(&second), table.clone(), 200),
    );
    let mut published = left.expect("first coordinator published every append");
    published.extend(right.expect("second coordinator published every append"));
    assert_eq!(published.len() as u64, PER_WRITER * 2);

    let head = latest(&first, &table.table_id, "p1")
        .await?
        .expect("partition head");
    assert_eq!(head.version, PER_WRITER as i32 * 2 - 1);
    let mut snapshot = head
        .snapshot
        .iter()
        .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
        .collect::<Vec<_>>();
    published.sort();
    snapshot.sort();
    assert_eq!(
        snapshot, published,
        "the snapshot must hold every published commit exactly once"
    );

    first.drop_table(&name, NAMESPACE).await?;
    Ok(())
}
