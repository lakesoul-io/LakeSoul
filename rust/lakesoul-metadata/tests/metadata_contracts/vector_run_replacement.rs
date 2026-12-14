// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! Derived-index replacement only; native data APIs are exercised unchanged.
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexCommitView, IndexSourcePublication, VectorRunReplacement,
    VectorSegmentEntry,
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

struct Fixture {
    client: MetaDataClient,
    info: TableInfo,
    prefix: String,
    proof: IndexSourceSnapshot,
    cut: IndexCommitView<VectorSegmentEntry>,
    claim: MaintenanceClaim,
    stage: String,
}
fn segment(
    version: u32,
    birth: u64,
    name: &str,
    files: Vec<String>,
) -> VectorSegmentEntry {
    VectorSegmentEntry {
        cluster_id: 0,
        segment_version: version,
        filename: name.into(),
        num_vectors: 1,
        file_size: 8,
        data_files: files,
        birth_version: birth,
    }
}
async fn append(
    client: &MetaDataClient,
    info: &TableInfo,
    sequence: u32,
) -> Result<IndexSourceSnapshot> {
    let root = info.table_path.trim_start_matches("file://");
    client
        .commit_data_files(
            &info.table_name,
            "default",
            vec![DataFileInfo {
                partition_desc: "-5".into(),
                path: format!("{root}/part-data{sequence}_0.vortex"),
                file_op: "add".into(),
                size: 10,
                file_exist_cols: "id,vec".into(),
                ..Default::default()
            }],
        )
        .await?;
    let snapshot = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let files = snapshot
        .data_files
        .iter()
        .map(|f| canonical_source_path(&f.path))
        .collect::<Result<Vec<_>>>()?;
    IndexSourceSnapshot::capture(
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
    )
}
async fn fixture() -> Result<Fixture> {
    let client = MetaDataClient::from_env().await?;
    let name = format!("replace_{}", uuid::Uuid::new_v4().simple());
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
    let proof = append(&client, &info, 0).await?;
    let prefix = format!("{}/_vector_index/vec/-5/0", proof.table_path);
    let files = proof
        .source_files
        .iter()
        .map(|f| f.path.clone())
        .collect::<Vec<_>>();
    let entries = [
        segment(0, 1, "base.seg", files.clone()),
        segment(1, 1, "delta1.seg", files.clone()),
        segment(2, 1, "delta2.seg", files),
    ];
    let cut = client
        .vector_index_catalog()
        .commit_with_source(
            &prefix,
            b"header",
            &entries,
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (0, 0),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await?;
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
            "replacement-owner",
            &info.table_id,
            "-5",
            Duration::from_secs(60),
        )
        .await?
        .unwrap();
    let stage = format!(
        "_builds/{}-{}",
        claim.lease_token,
        uuid::Uuid::new_v4().simple()
    );
    assert!(
        client
            .register_index_staging(&claim, &prefix, &stage)
            .await?
    );
    Ok(Fixture {
        client,
        info,
        prefix,
        proof,
        cut,
        claim,
        stage,
    })
}
fn selected(f: &Fixture) -> Vec<VectorSegmentEntry> {
    f.cut
        .segments
        .iter()
        .filter(|s| s.segment_version > 0)
        .cloned()
        .collect()
}
fn output(f: &Fixture) -> Vec<VectorSegmentEntry> {
    vec![segment(
        2,
        f.cut.version,
        &format!("{}/merged.seg", f.stage),
        f.proof
            .source_files
            .iter()
            .map(|x| x.path.clone())
            .collect(),
    )]
}

#[tokio::test]
async fn replacement_preserves_concurrent_tail_and_latest_index_proof_despite_new_native_data()
-> Result<()> {
    let f = fixture().await?;
    let catalog = f.client.vector_index_catalog();
    let pin = catalog
        .acquire_pinned_read_views(&[(f.prefix.clone(), f.cut.commit_id)], "cut")
        .await?;
    let proof1 = append(&f.client, &f.info, 1).await?;
    let tail = segment(
        3,
        2,
        "tail.seg",
        vec![proof1.source_files.last().unwrap().path.clone()],
    );
    let latest = catalog
        .commit_with_source(
            &f.prefix,
            b"header",
            std::slice::from_ref(&tail),
            IndexSourcePublication {
                mode: CommitMode::Delta,
                expected: (f.cut.generation, f.cut.version),
                mutation_head: Some("_mutations/g1/tail.delta".into()),
                mutation_records: 1,
                source: &proof1,
            },
        )
        .await?;
    let proof2 = append(&f.client, &f.info, 2).await?;
    assert!(proof2.source_partition_version > proof1.source_partition_version);
    let entries = selected(&f);
    let outputs = output(&f);
    let next = catalog
        .commit_vector_run_replacement(
            &f.prefix,
            VectorRunReplacement {
                cut: &f.cut,
                cut_lease_id: pin.lease_id,
                selected: &entries,
                replacements: &outputs,
                staging_prefix: &f.stage,
            },
            &f.claim,
        )
        .await?;
    assert_eq!(
        (next.generation, next.version),
        (latest.generation, latest.version + 1)
    );
    assert_eq!(next.header, latest.header);
    assert_eq!(next.mutation_head, latest.mutation_head);
    assert_eq!(next.mutation_records, latest.mutation_records);
    assert!(next.segments.contains(&tail));
    assert!(next.segments.contains(&f.cut.segments[0]));
    assert!(next.segments.contains(&outputs[0]));
    assert!(!next.segments.iter().any(|s| entries.contains(s)));
    let store = catalog.source_store().await;
    assert_eq!(store.lookup(next.commit_id).await?, Some(proof1.clone()));
    let token = store.head_token(&f.prefix).await?.unwrap();
    assert_eq!(
        token.source_partition_version,
        Some(proof1.source_partition_version)
    );
    assert_eq!(
        token.current_partition_version,
        Some(proof2.source_partition_version)
    );
    // The new physical-only boundary must not weaken ordinary source publication.
    assert!(
        catalog
            .commit_with_source(
                &f.prefix,
                b"header",
                &[],
                IndexSourcePublication {
                    mode: CommitMode::Rebuild,
                    expected: (next.generation, next.version),
                    mutation_head: None,
                    mutation_records: 0,
                    source: &proof1
                }
            )
            .await
            .is_err()
    );
    assert_eq!(
        catalog.resolve(&f.prefix).await?.unwrap().commit_id,
        next.commit_id
    );
    pin.release().await?;
    f.client
        .delete_table_by_table_id_cascade(&f.info.table_id, &f.info.table_path)
        .await?;
    Ok(())
}

#[tokio::test]
async fn replacement_rejects_lost_pin_unregistered_output_and_expired_claim() -> Result<()>
{
    let f = fixture().await?;
    let catalog = f.client.vector_index_catalog();
    let entries = selected(&f);
    let outputs = output(&f);
    let pin = catalog
        .acquire_pinned_read_views(&[(f.prefix.clone(), f.cut.commit_id)], "cut")
        .await?;
    let id = pin.lease_id;
    pin.release().await?;
    assert!(
        catalog
            .commit_vector_run_replacement(
                &f.prefix,
                VectorRunReplacement {
                    cut: &f.cut,
                    cut_lease_id: id,
                    selected: &entries,
                    replacements: &outputs,
                    staging_prefix: &f.stage
                },
                &f.claim
            )
            .await
            .is_err()
    );
    let pin = catalog
        .acquire_pinned_read_views(&[(f.prefix.clone(), f.cut.commit_id)], "cut-again")
        .await?;
    let other = "_builds/not-registered";
    let mut foreign = outputs.clone();
    foreign[0].filename = format!("{other}/merged.seg");
    assert!(
        catalog
            .commit_vector_run_replacement(
                &f.prefix,
                VectorRunReplacement {
                    cut: &f.cut,
                    cut_lease_id: pin.lease_id,
                    selected: &entries,
                    replacements: &foreign,
                    staging_prefix: other
                },
                &f.claim
            )
            .await
            .is_err()
    );
    let pool = f.client.pooled_client().lock().await.clone();
    pool.execute("update maintenance_queue set lease_until=clock_timestamp()-interval '1 second' where table_id=$1 and partition_desc='-5'",QueryType::RW,&[&f.info.table_id]).await?;
    assert!(
        catalog
            .commit_vector_run_replacement(
                &f.prefix,
                VectorRunReplacement {
                    cut: &f.cut,
                    cut_lease_id: pin.lease_id,
                    selected: &entries,
                    replacements: &outputs,
                    staging_prefix: &f.stage
                },
                &f.claim
            )
            .await
            .is_err()
    );
    assert_eq!(
        catalog.resolve(&f.prefix).await?.unwrap().commit_id,
        f.cut.commit_id
    );
    pin.release().await?;
    f.client
        .delete_table_by_table_id_cascade(&f.info.table_id, &f.info.table_path)
        .await?;
    Ok(())
}

#[tokio::test]
async fn replacement_rejects_selected_identity_generation_and_definition_changes()
-> Result<()> {
    let f = fixture().await?;
    let catalog = f.client.vector_index_catalog();
    let entries = selected(&f);
    let outputs = output(&f);
    let pin = catalog
        .acquire_pinned_read_views(&[(f.prefix.clone(), f.cut.commit_id)], "cut")
        .await?;
    let mut bad = outputs.clone();
    bad[0].birth_version += 1;
    assert!(
        catalog
            .commit_vector_run_replacement(
                &f.prefix,
                VectorRunReplacement {
                    cut: &f.cut,
                    cut_lease_id: pin.lease_id,
                    selected: &entries,
                    replacements: &bad,
                    staging_prefix: &f.stage
                },
                &f.claim
            )
            .await
            .is_err()
    );
    f.client
        .update_table_properties(&f.info.table_id, r#"{"definition_changed":true}"#)
        .await?;
    assert!(
        catalog
            .commit_vector_run_replacement(
                &f.prefix,
                VectorRunReplacement {
                    cut: &f.cut,
                    cut_lease_id: pin.lease_id,
                    selected: &entries,
                    replacements: &outputs,
                    staging_prefix: &f.stage
                },
                &f.claim
            )
            .await
            .is_err()
    );
    assert_eq!(
        catalog.resolve(&f.prefix).await?.unwrap().commit_id,
        f.cut.commit_id
    );
    f.client
        .update_table_properties(&f.info.table_id, "{}")
        .await?;
    let next = catalog
        .commit_vector_run_replacement(
            &f.prefix,
            VectorRunReplacement {
                cut: &f.cut,
                cut_lease_id: pin.lease_id,
                selected: &entries,
                replacements: &outputs,
                staging_prefix: &f.stage,
            },
            &f.claim,
        )
        .await?;
    // A second compactor from the same cut cannot remove an already replaced run.
    assert!(
        catalog
            .commit_vector_run_replacement(
                &f.prefix,
                VectorRunReplacement {
                    cut: &f.cut,
                    cut_lease_id: pin.lease_id,
                    selected: &entries,
                    replacements: &outputs,
                    staging_prefix: &f.stage
                },
                &f.claim
            )
            .await
            .is_err()
    );
    let rebuilt = catalog
        .commit_with_source(
            &f.prefix,
            b"header",
            &f.cut.segments,
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (next.generation, next.version),
                mutation_head: None,
                mutation_records: 0,
                source: &f.proof,
            },
        )
        .await?;
    assert!(rebuilt.generation > f.cut.generation);
    assert!(
        catalog
            .commit_vector_run_replacement(
                &f.prefix,
                VectorRunReplacement {
                    cut: &f.cut,
                    cut_lease_id: pin.lease_id,
                    selected: &entries,
                    replacements: &outputs,
                    staging_prefix: &f.stage
                },
                &f.claim
            )
            .await
            .is_err()
    );
    pin.release().await?;
    f.client
        .delete_table_by_table_id_cascade(&f.info.table_id, &f.info.table_path)
        .await?;
    Ok(())
}

#[tokio::test]
async fn bounded_primary_resolution_and_proof_lookup_reject_oversized_payloads()
-> Result<()> {
    let f = fixture().await?;
    let catalog = f.client.vector_index_catalog();
    let view = catalog
        .resolve_vector_primary_bounded(&f.prefix, 1024, 1024 * 1024)
        .await?
        .unwrap();
    assert_eq!(view.commit_id, f.cut.commit_id);
    assert_eq!(view.segments, f.cut.segments);
    assert!(
        catalog
            .resolve_vector_primary_bounded(&f.prefix, 1, 1024 * 1024)
            .await
            .is_err()
    );
    assert!(
        catalog
            .resolve_vector_primary_bounded(&f.prefix, 1024, 1)
            .await
            .is_err()
    );
    let source = catalog.source_store().await;
    assert_eq!(
        source.lookup_bounded(f.cut.commit_id, 1024 * 1024).await?,
        Some(f.proof.clone())
    );
    assert!(source.lookup_bounded(f.cut.commit_id, 1).await.is_err());
    assert_eq!(
        catalog.resolve(&f.prefix).await?.unwrap().commit_id,
        f.cut.commit_id
    );
    f.client
        .delete_table_by_table_id_cascade(&f.info.table_id, &f.info.table_path)
        .await?;
    Ok(())
}
