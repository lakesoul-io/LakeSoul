// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Source proof shape/capture and legacy lookup. PostgreSQL case uses a UUID shard.

use std::collections::HashMap;

use lakesoul_metadata::index_catalog::{CommitMode, VectorSegmentEntry};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, IndexSourceStore, canonical_source_path,
};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata::{MetaDataClient, VectorBatchMetadata};
use lakesoul_metadata_proto::entity::{PartitionInfo, TableInfo, Uuid};

fn fixture() -> (VectorBatchMetadata, Vec<String>, IndexSourceCapture) {
    let table = TableInfo {
        table_id: "table_source_capture".into(),
        table_name: "source_capture".into(),
        table_namespace: "default".into(),
        table_path: "s3a://bucket/table".into(),
        table_schema: "[]".into(),
        properties: "{}".into(),
        partitions: "p;id".into(),
        domain: "public".into(),
        ..Default::default()
    };
    let raw = [
        "s3a://bucket/table/compactdir1/p=1/part-first_0.vortex",
        "s3://bucket/table/p=1/part-later_0.vortex",
    ];
    let files = raw
        .iter()
        .map(|path| DataFileInfo {
            partition_desc: "p=1".into(),
            path: (*path).into(),
            file_op: "add".into(),
            size: 1,
            file_exist_cols: "id,vec".into(),
            ..Default::default()
        })
        .collect();
    let snapshot = VectorBatchMetadata {
        table_info: table,
        partitions: vec![PartitionInfo {
            table_id: "table_source_capture".into(),
            partition_desc: "p=1".into(),
            version: 7,
            snapshot: vec![Uuid { high: 0, low: 1 }],
            ..Default::default()
        }],
        data_files: files,
        index_views: HashMap::new(),
    };
    let group = raw
        .iter()
        .map(|path| canonical_source_path(path).unwrap())
        .collect();
    let claim = IndexSourceCapture {
        partition_desc: "p=1".into(),
        column: "vec".into(),
        bucket_id: 0,
        index_epoch: 0,
        schema_identity: "schema-1".into(),
        codebook_id: "codebook-1".into(),
        visibility_complete: false,
    };
    (snapshot, group, claim)
}

#[test]
fn capture_preserves_canonical_order_but_does_not_invent_visibility() {
    let (snapshot, group, claim) = fixture();
    let proof = IndexSourceSnapshot::capture(&snapshot, &group, claim).unwrap();
    assert_eq!(proof.table_path, "s3://bucket/table");
    assert_eq!(proof.source_partition_version, 7);
    assert_eq!(proof.source_files[0].path, group[0]);
    assert_eq!(proof.source_files[1].path, group[1]);
    assert_eq!(proof.source_files[0].logical_file_order, 0);
    assert_eq!(proof.source_files[1].logical_file_order, 1);
    assert!(
        !proof.visibility_complete,
        "file equality is not a row-visibility proof"
    );
    proof.validate().unwrap();
    let decoded: IndexSourceSnapshot =
        serde_json::from_value(serde_json::to_value(&proof).unwrap()).unwrap();
    assert_eq!(decoded, proof);
}

#[test]
fn partial_reordered_or_basename_coverage_is_rejected() {
    let (snapshot, mut group, claim) = fixture();
    assert!(IndexSourceSnapshot::capture(&snapshot, &group[..1], claim.clone()).is_err());
    group.reverse();
    assert!(IndexSourceSnapshot::capture(&snapshot, &group, claim.clone()).is_err());
    assert!(
        IndexSourceSnapshot::capture(&snapshot, &["part-first_0.vortex".into()], claim)
            .is_err()
    );
}

#[test]
fn epoch_and_mutated_order_are_not_accepted_as_matching_proofs() {
    let (snapshot, group, mut claim) = fixture();
    claim.index_epoch = 1;
    assert!(IndexSourceSnapshot::capture(&snapshot, &group, claim.clone()).is_err());
    claim.index_epoch = 0;
    let mut proof = IndexSourceSnapshot::capture(&snapshot, &group, claim).unwrap();
    proof.source_files[1].logical_file_order = 0;
    assert!(proof.validate().is_err());
    assert_eq!(
        canonical_source_path("file:///tmp/table/part_0.vortex").unwrap(),
        "/tmp/table/part_0.vortex"
    );
    assert_ne!(
        canonical_source_path("s3://other/table/part_0.vortex").unwrap(),
        canonical_source_path("s3://bucket/table/part_0.vortex").unwrap()
    );
}

#[tokio::test]
async fn legacy_commit_has_no_synthesized_source_proof() -> lakesoul_metadata::Result<()>
{
    let client = MetaDataClient::from_env().await?;
    let catalog = client.vector_index_catalog();
    let prefix = format!(
        "/tmp/source_legacy_{}/_vector_index/vec/-5/0",
        uuid::Uuid::new_v4().simple()
    );
    let view = catalog
        .commit(
            &prefix,
            b"header",
            &[VectorSegmentEntry {
                cluster_id: 0,
                segment_version: 0,
                filename: "base.seg".into(),
                num_vectors: 1,
                file_size: 1,
                data_files: Vec::new(),
                birth_version: 0,
            }],
            CommitMode::Rebuild,
        )
        .await?;
    let store = {
        let pool = client.pooled_client();
        let connection = pool.lock().await;
        IndexSourceStore::new(connection.clone())
    };
    assert!(store.lookup(view.commit_id).await?.is_none());
    let head = store.head(&prefix).await?.expect("legacy head");
    assert_eq!(head.commit_id, view.commit_id);
    assert!(
        head.source.is_none(),
        "absence of source proof must stay unknown"
    );
    catalog.delete_shard(&prefix).await?;
    Ok(())
}

#[tokio::test]
async fn source_and_index_publish_atomically_and_stale_data_rolls_back()
-> lakesoul_metadata::Result<()> {
    use lakesoul_metadata::index_catalog::IndexSourcePublication;
    let client = MetaDataClient::from_env().await?;
    let name = format!("source_publish_{}", uuid::Uuid::new_v4().simple());
    let table_id = format!("table_{}", uuid::Uuid::new_v4());
    let root = format!("/tmp/{name}");
    client
        .create_table(TableInfo {
            table_id: table_id.clone(),
            table_name: name.clone(),
            table_namespace: "default".into(),
            table_path: format!("file://{root}"),
            table_schema: "[]".into(),
            properties: "{}".into(),
            partitions: ";id".into(),
            domain: "public".into(),
            ..Default::default()
        })
        .await?;
    let data = |path: String| DataFileInfo {
        partition_desc: "-5".into(),
        path,
        file_op: "add".into(),
        size: 1,
        file_exist_cols: "id,vec".into(),
        ..Default::default()
    };
    client
        .commit_data_files(
            &name,
            "default",
            vec![data(format!("{root}/part-first_0.vortex"))],
        )
        .await?;
    let snapshot = client
        .vector_batch_metadata(&table_id)
        .await?
        .expect("source snapshot");
    let group: Vec<String> = snapshot
        .data_files
        .iter()
        .map(|file| canonical_source_path(&file.path).unwrap())
        .collect();
    let proof = IndexSourceSnapshot::capture(
        &snapshot,
        &group,
        IndexSourceCapture {
            partition_desc: "-5".into(),
            column: "vec".into(),
            bucket_id: 0,
            index_epoch: 0,
            schema_identity: "schema-1".into(),
            codebook_id: "book-1".into(),
            visibility_complete: true,
        },
    )?;
    let prefix = format!("{root}/_vector_index/vec/-5/0");
    let catalog = client.vector_index_catalog();
    let segment = VectorSegmentEntry {
        cluster_id: 0,
        segment_version: 0,
        filename: "base.seg".into(),
        num_vectors: 1,
        file_size: 1,
        data_files: group,
        birth_version: 1,
    };
    let published = catalog
        .commit_with_source(
            &prefix,
            b"header",
            std::slice::from_ref(&segment),
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (0, 0),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await?;
    let store = {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        IndexSourceStore::new(guard.clone())
    };
    assert_eq!(
        store.lookup(published.commit_id).await?,
        Some(proof.clone())
    );
    assert!(
        store
            .head(&prefix)
            .await?
            .expect("head")
            .source
            .unwrap()
            .visibility_complete
    );

    let token = store.head_token(&prefix).await?.expect("small head token");
    assert_eq!(token.commit_id, published.commit_id);
    assert_eq!(token.source_partition_version, Some(0));
    assert_eq!(token.current_partition_version, Some(0));
    assert!(token.visibility_complete);
    assert!(token.table_guard_current);
    assert_eq!(
        store
            .head_tokens(std::slice::from_ref(&prefix))
            .await?
            .get(&prefix),
        Some(&token)
    );

    // A proof carrying a mismatched protocol or missing its schema/partition
    // evidence must fail closed; current readers never accept a partial proof.
    // (The schema constrains the protocol column to the single supported
    // version, so this corrupts the stored JSON evidence directly.)
    let pool = client.pooled_client().lock().await.clone();
    let connection = pool.get(lakesoul_metadata::QueryType::RW).await?;
    connection.execute("update index_source_snapshot set proof=jsonb_set(proof,'{protocol_version}','1'::jsonb) #- '{schema,partition_spec}' where commit_id=$1", &[&published.commit_id]).await?;
    assert!(store.lookup(published.commit_id).await.is_err());
    assert!(
        store
            .lookup_many(&[published.commit_id, published.commit_id])
            .await
            .is_err()
    );
    let json = serde_json::to_value(&proof).unwrap();
    connection.execute("update index_source_snapshot set protocol_version=$2,proof=$3 where commit_id=$1", &[&published.commit_id,&lakesoul_metadata::index_source::INDEX_SOURCE_PROTOCOL_VERSION,&json]).await?;
    drop(connection);

    // The build has finished against source version 0. A new data commit is
    // visible before publication: neither a new generation nor its proof may win.
    client
        .commit_data_files(
            &name,
            "default",
            vec![data(format!("{root}/part-new_0.vortex"))],
        )
        .await?;
    let advanced = store
        .head_token(&prefix)
        .await?
        .expect("advanced source head");
    assert_eq!(advanced.commit_id, published.commit_id);
    assert_eq!(advanced.source_partition_version, Some(0));
    assert_eq!(advanced.current_partition_version, Some(1));
    let error = catalog
        .commit_with_source(
            &prefix,
            b"stale-header",
            std::slice::from_ref(&segment),
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (published.generation, published.version),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await
        .expect_err("stale source snapshot must abort the index insertion too");
    assert!(error.to_string().contains("source partition"), "{error}");
    let current = catalog.resolve(&prefix).await?.expect("preserved head");
    assert_eq!(current.commit_id, published.commit_id);
    assert_eq!(current.header, b"header");
    assert_eq!(
        store.lookup(published.commit_id).await?,
        Some(proof.clone())
    );

    let current_snapshot = client
        .vector_batch_metadata(&table_id)
        .await?
        .expect("current source snapshot");
    let current_group: Vec<String> = current_snapshot
        .data_files
        .iter()
        .map(|file| canonical_source_path(&file.path).unwrap())
        .collect();
    let current_proof = IndexSourceSnapshot::capture(
        &current_snapshot,
        &current_group,
        IndexSourceCapture {
            partition_desc: "-5".into(),
            column: "vec".into(),
            bucket_id: 0,
            index_epoch: 0,
            schema_identity: "schema-1".into(),
            codebook_id: "book-1".into(),
            visibility_complete: true,
        },
    )?;
    let mut expected = (current.generation, current.version);
    let mut proof_ids = vec![published.commit_id];
    let mut current_segment = segment.clone();
    current_segment.data_files = current_group;
    for ordinal in 0..4 {
        let view = catalog
            .commit_with_source(
                &prefix,
                format!("header-{ordinal}").as_bytes(),
                &[current_segment.clone()],
                IndexSourcePublication {
                    mode: CommitMode::Rebuild,
                    expected,
                    mutation_head: None,
                    mutation_records: 0,
                    source: &current_proof,
                },
            )
            .await?;
        expected = (view.generation, view.version);
        proof_ids.push(view.commit_id);
    }

    let mut scalar = HashMap::new();
    for commit_id in &proof_ids {
        scalar.insert(
            *commit_id,
            store.lookup(*commit_id).await?.expect("exact source proof"),
        );
    }
    let one = store.lookup_many(&proof_ids[..1]).await?;
    assert_eq!(one.get(&proof_ids[0]), scalar.get(&proof_ids[0]));
    let four = store.lookup_many(&proof_ids[..4]).await?;
    assert_eq!(
        four,
        proof_ids[..4]
            .iter()
            .map(|id| (*id, scalar[id].clone()))
            .collect()
    );
    let mut unordered = proof_ids[..4].to_vec();
    unordered.reverse();
    assert_eq!(store.lookup_many(&unordered).await?, four);
    unordered.push(proof_ids[1]);
    unordered.push(proof_ids[1]);
    assert_eq!(store.lookup_many(&unordered).await?, four);
    assert!(store.lookup_many(&[]).await?.is_empty());
    assert!(store.lookup(i64::MIN).await?.is_none());
    assert!(store.lookup_many(&[i64::MIN, i64::MIN]).await?.is_empty());
    assert!(store.lookup_many(&vec![i64::MIN; 1025]).await.is_err());
    assert!(
        store
            .lookup_many(&(i64::MIN..i64::MIN + 257).collect::<Vec<_>>())
            .await
            .is_err()
    );

    let connection = pool.get(lakesoul_metadata::QueryType::RW).await?;
    let malformed = serde_json::json!({});
    connection
        .execute(
            "update index_source_snapshot set proof=$2 where commit_id=$1",
            &[&proof_ids[0], &malformed],
        )
        .await?;
    let malformed_batch = store.lookup_many(&proof_ids[..2]).await;
    let malformed_scalar = store.lookup(proof_ids[0]).await;
    let original = serde_json::to_value(&scalar[&proof_ids[0]]).unwrap();
    connection
        .execute(
            "update index_source_snapshot set proof=$2 where commit_id=$1",
            &[&proof_ids[0], &original],
        )
        .await?;
    assert!(malformed_batch.is_err());
    assert!(malformed_scalar.is_err());

    let mut oversized = scalar[&proof_ids[0]].clone();
    oversized.schema.table_schema = "x".repeat(4 * 1024 * 1024);
    let oversized = serde_json::to_value(oversized).unwrap();
    connection
        .execute(
            "update index_source_snapshot set proof=$2 where commit_id=$1",
            &[&proof_ids[0], &oversized],
        )
        .await?;
    let oversized_result = store.lookup_many(&proof_ids[..1]).await;
    connection
        .execute(
            "update index_source_snapshot set proof=$2 where commit_id=$1",
            &[&proof_ids[0], &original],
        )
        .await?;
    assert!(oversized_result.is_err());

    for commit_id in &proof_ids {
        let mut large = scalar[commit_id].clone();
        large.schema.table_schema = "x".repeat(3 * 1024 * 1024 + 512 * 1024);
        let large = serde_json::to_value(large).unwrap();
        connection
            .execute(
                "update index_source_snapshot set proof=$2 where commit_id=$1",
                &[commit_id, &large],
            )
            .await?;
    }
    let aggregate_result = store.lookup_many(&proof_ids).await;
    for commit_id in &proof_ids {
        let original = serde_json::to_value(&scalar[commit_id]).unwrap();
        connection
            .execute(
                "update index_source_snapshot set proof=$2 where commit_id=$1",
                &[commit_id, &original],
            )
            .await?;
    }
    assert!(aggregate_result.is_err());
    drop(connection);

    client
        .update_table_properties(&table_id, r#"{"source_guard_test":"changed"}"#)
        .await?;
    assert!(
        !store
            .head_token(&prefix)
            .await?
            .unwrap()
            .table_guard_current
    );
    assert!(
        !store
            .head_tokens(std::slice::from_ref(&prefix))
            .await?
            .get(&prefix)
            .unwrap()
            .table_guard_current
    );
    catalog.delete_shard(&prefix).await?;
    client.drop_table(&name, "default").await?;
    Ok(())
}

fn snapshot_paths(snapshot: &VectorBatchMetadata) -> Vec<String> {
    let mut paths: Vec<String> =
        snapshot.data_files.iter().map(|f| f.path.clone()).collect();
    paths.sort();
    paths
}

/// The version-addressed snapshot must reproduce exactly what a reader at that
/// version sees, and must agree with the head snapshot at the head version.
#[tokio::test]
async fn partition_snapshot_at_version_matches_head_and_earlier_snapshots()
-> lakesoul_metadata::Result<()> {
    let client = MetaDataClient::from_env().await?;
    let name = format!("snapshot_at_version_{}", uuid::Uuid::new_v4().simple());
    let table_id = format!("table_{}", uuid::Uuid::new_v4());
    let root = format!("/tmp/{name}");
    client
        .create_table(TableInfo {
            table_id: table_id.clone(),
            table_name: name.clone(),
            table_namespace: "default".into(),
            table_path: format!("file://{root}"),
            table_schema: "[]".into(),
            properties: "{}".into(),
            partitions: ";id".into(),
            domain: "public".into(),
            ..Default::default()
        })
        .await?;
    let data = |path: String| DataFileInfo {
        partition_desc: "-5".into(),
        path,
        file_op: "add".into(),
        size: 3,
        file_exist_cols: "id,vec".into(),
        ..Default::default()
    };
    client
        .commit_data_files(
            &name,
            "default",
            vec![data(format!("{root}/part-one_0.vortex"))],
        )
        .await?;
    let first = client
        .vector_batch_metadata(&table_id)
        .await?
        .expect("first snapshot");
    let desc = first.partitions[0].partition_desc.clone();
    let first_version = first.partitions[0].version;
    let first_ids = first.partitions[0].snapshot.clone();
    client
        .commit_data_files(
            &name,
            "default",
            vec![data(format!("{root}/part-two_0.vortex"))],
        )
        .await?;
    let head = client
        .vector_batch_metadata(&table_id)
        .await?
        .expect("head snapshot");
    let head_version = head.partitions[0].version;
    assert!(
        head_version > first_version,
        "second data commit must publish a newer partition version"
    );

    let early = client
        .vector_partition_snapshot_at_version(&table_id, &desc, first_version)
        .await?
        .expect("earlier version is available");
    assert_eq!(early.partitions.len(), 1);
    assert_eq!(early.partitions[0].version, first_version);
    assert_eq!(early.partitions[0].snapshot, first_ids);
    assert_eq!(snapshot_paths(&early), snapshot_paths(&first));

    let at_head = client
        .vector_partition_snapshot_at_version(&table_id, &desc, head_version)
        .await?
        .expect("head version is available");
    assert_eq!(at_head.partitions[0].version, head_version);
    assert_eq!(at_head.partitions[0].snapshot, head.partitions[0].snapshot);
    assert_eq!(snapshot_paths(&at_head), snapshot_paths(&head));
    let mut expected: Vec<_> = head
        .data_files
        .iter()
        .map(|f| {
            (
                f.path.clone(),
                f.size,
                f.file_op.clone(),
                f.file_exist_cols.clone(),
            )
        })
        .collect();
    let mut actual: Vec<_> = at_head
        .data_files
        .iter()
        .map(|f| {
            (
                f.path.clone(),
                f.size,
                f.file_op.clone(),
                f.file_exist_cols.clone(),
            )
        })
        .collect();
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);

    // A version newer than head clamps to the newest published snapshot.
    let future = client
        .vector_partition_snapshot_at_version(&table_id, &desc, head_version + 100)
        .await?
        .expect("future version clamps to head");
    assert_eq!(future.partitions[0].version, head_version);
    assert_eq!(snapshot_paths(&future), snapshot_paths(&head));

    // Missing partition and missing table stay None instead of inventing data.
    assert!(
        client
            .vector_partition_snapshot_at_version(&table_id, "-999", head_version)
            .await?
            .is_none()
    );
    assert!(
        client
            .vector_partition_snapshot_at_version("table_missing", &desc, head_version)
            .await?
            .is_none()
    );
    Ok(())
}
