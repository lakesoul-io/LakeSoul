// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

use lakesoul_metadata::index_catalog::{
    CommitMode, IndexSourcePublication, VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path,
};
use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceClaim, MaintenanceRequest,
};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata::{MetaDataClient, QueryType, Result};
use lakesoul_metadata_proto::entity::TableInfo;
use std::time::Duration;

async fn fixture() -> Result<(
    MetaDataClient,
    TableInfo,
    IndexSourceSnapshot,
    String,
    MaintenanceClaim,
)> {
    let client = MetaDataClient::from_env().await?;
    let name = format!("claimed_source_{}", uuid::Uuid::new_v4().simple());
    let root = format!("/tmp/{name}");
    let info = TableInfo {
        table_id: format!("table_{}", uuid::Uuid::new_v4()),
        table_name: name,
        table_namespace: "default".into(),
        table_path: format!("file://{root}"),
        table_schema: "[]".into(),
        properties: "{}".into(),
        partitions: ";id".into(),
        domain: "public".into(),
        ..Default::default()
    };
    client.create_table(info.clone()).await?;
    client
        .commit_data_files(
            &info.table_name,
            "default",
            vec![DataFileInfo {
                partition_desc: "-5".into(),
                path: format!("{root}/part-input_0.vortex"),
                file_op: "add".into(),
                size: 1,
                file_exist_cols: "id,vec".into(),
                ..Default::default()
            }],
        )
        .await?;
    let snapshot = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let files = snapshot
        .data_files
        .iter()
        .map(|file| canonical_source_path(&file.path))
        .collect::<Result<Vec<_>>>()?;
    let proof = IndexSourceSnapshot::capture(
        &snapshot,
        &files,
        IndexSourceCapture {
            partition_desc: "-5".into(),
            column: "vec".into(),
            bucket_id: 0,
            index_epoch: 0,
            schema_identity: "schema".into(),
            codebook_id: "book".into(),
            visibility_complete: true,
        },
    )?;
    client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &info.table_id,
            "-5",
            0,
            0,
            MaintenanceActions::CONSOLIDATE,
            0,
        )?)
        .await?;
    let claim = client
        .claim_maintenance_for_partition(
            "claimed-source-owner",
            &info.table_id,
            "-5",
            Duration::from_secs(60),
        )
        .await?
        .unwrap();
    Ok((
        client,
        info,
        proof,
        format!("{root}/_vector_index/vec/-5/0"),
        claim,
    ))
}

fn publication(
    proof: &IndexSourceSnapshot,
    expected: (u64, u64),
) -> IndexSourcePublication<'_> {
    IndexSourcePublication {
        mode: CommitMode::Rebuild,
        expected,
        mutation_head: None,
        mutation_records: 0,
        source: proof,
    }
}
fn segment() -> VectorSegmentEntry {
    VectorSegmentEntry {
        cluster_id: 0,
        segment_version: 0,
        filename: "_builds/owned/base.seg".into(),
        num_vectors: 1,
        file_size: 1,
        data_files: vec![],
        birth_version: 1,
    }
}
async fn expire(client: &MetaDataClient, claim: &MaintenanceClaim) -> Result<()> {
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    assert_eq!(guard.execute("update maintenance_queue set lease_until=clock_timestamp()-interval '1 second' where table_id=$1 and partition_desc=$2 and lease_token=$3",
        QueryType::RW,&[&claim.table_id,&claim.partition_desc,&claim.lease_token]).await?,1);
    Ok(())
}

#[tokio::test]
async fn claimed_publication_rejects_expiry_replacement_and_wrong_source_scope()
-> Result<()> {
    let (client, info, proof, prefix, claim) = fixture().await?;
    let catalog = client.vector_index_catalog();
    let first = catalog
        .commit_claimed_source(
            &prefix,
            b"header",
            &[segment()],
            publication(&proof, (0, 0)),
            &claim,
        )
        .await?;
    let other = MetaDataClient::from_env().await?;
    expire(&other, &claim).await?;
    assert!(
        catalog
            .commit_claimed_source(
                &prefix,
                b"stale",
                &[segment()],
                publication(&proof, (first.generation, first.version)),
                &claim
            )
            .await
            .is_err()
    );
    let new = other
        .claim_maintenance_for_partition(
            &claim.owner,
            &info.table_id,
            "-5",
            Duration::from_secs(60),
        )
        .await?
        .unwrap();
    assert!(new.lease_token > claim.lease_token);
    assert!(
        catalog
            .commit_claimed_source(
                &prefix,
                b"stale",
                &[segment()],
                publication(&proof, (first.generation, first.version)),
                &claim
            )
            .await
            .is_err()
    );
    let mut wrong = new.clone();
    wrong.source_version = 1;
    let error = catalog
        .commit_claimed_source(
            &prefix,
            b"wrong",
            &[segment()],
            publication(&proof, (first.generation, first.version)),
            &wrong,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("prepared source"));
    assert_eq!(
        catalog.resolve(&prefix).await?.unwrap().commit_id,
        first.commit_id
    );
    let current = catalog
        .commit_claimed_source(
            &prefix,
            b"header",
            &[segment()],
            publication(&proof, (first.generation, first.version)),
            &new,
        )
        .await?;
    assert_ne!(current.commit_id, first.commit_id);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test]
async fn source_publication_rechecks_claim_after_waiting_for_prefix() -> Result<()> {
    let (client, info, proof, prefix, claim) = fixture().await?;
    let blocker = MetaDataClient::from_env().await?;
    let expire_client = MetaDataClient::from_env().await?;
    let pool = blocker.pooled_client();
    let guard = pool.lock().await;
    let mut connection = guard.get(QueryType::RW).await?;
    let transaction = connection.transaction().await?;
    let key = format!("lakesoul:index:vector:{prefix}");
    transaction
        .query_one(
            "select pg_advisory_xact_lock(hashtextextended($1,73409521))",
            &[&key],
        )
        .await?;
    let catalog = client.vector_index_catalog();
    let segments = [segment()];
    let publishing = catalog.commit_claimed_source(
        &prefix,
        b"header",
        &segments,
        publication(&proof, (0, 0)),
        &claim,
    );
    tokio::pin!(publishing);
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut publishing)
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), catalog.resolve(&prefix))
            .await
            .expect("waiting publisher must not monopolize the shared client pool")
            .is_ok()
    );
    expire(&expire_client, &claim).await?;
    transaction.commit().await?;
    let error = publishing.await.unwrap_err();
    assert!(error.to_string().contains("claim"), "{error}");
    assert!(catalog.resolve(&prefix).await?.is_none());
    drop(connection);
    drop(guard);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test]
async fn partition_retirement_does_not_invert_the_queue_fence() -> Result<()> {
    let (client, info, proof, prefix, claim) = fixture().await?;
    let retiring = MetaDataClient::from_env().await?;
    let pool = retiring.pooled_client();
    let guard = pool.lock().await;
    let mut connection = guard.get(QueryType::RW).await?;
    let tx = connection.transaction().await?;
    tx.query_one("select 1 from partition_info where table_id=$1 and partition_desc='-5' for update",&[&info.table_id]).await?;
    let catalog = client.vector_index_catalog();
    let segments = [segment()];
    let publishing = catalog.commit_claimed_source(
        &prefix,
        b"header",
        &segments,
        publication(&proof, (0, 0)),
        &claim,
    );
    tokio::pin!(publishing);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut publishing)
            .await
            .is_err()
    );
    tokio::time::timeout(Duration::from_millis(200),tx.execute("delete from partition_info where table_id=$1 and partition_desc='-5'",&[&info.table_id])).await
        .expect("partition retirement must not wait on a queue fence held by the blocked publisher")?;
    tx.commit().await?;
    assert!(publishing.await.is_err());
    assert!(catalog.resolve(&prefix).await?.is_none());
    drop(connection);
    drop(guard);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}
