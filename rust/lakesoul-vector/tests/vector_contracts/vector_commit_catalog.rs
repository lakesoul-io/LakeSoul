// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Catalog integration tests for durable vector commit/delete publication.
//!
//! Requires a running PostgreSQL configured through `LAKESOUL_PG_URL` (the
//! same service the rust CI provides).

use std::sync::Arc;

use lakesoul_metadata::MetaDataClient;
use lakesoul_metadata::error::Result;
use lakesoul_metadata::index_catalog::{CommitMode, VectorSegmentEntry};
use lakesoul_vector::IndexKey;
use lakesoul_vector::rabitq::mutation::load_state;
use lakesoul_vector::rabitq::segment::IndexStore;
use lakesoul_vector::vector_commit::{
    MAX_MUTATION_RECORDS, commit_vector_build, delete_vector_keys,
};
use object_store::memory::InMemory;

fn key(byte: u8) -> IndexKey {
    IndexKey::new([byte])
}

fn segment(name: &str) -> VectorSegmentEntry {
    VectorSegmentEntry {
        cluster_id: 0,
        segment_version: 0,
        filename: name.to_string(),
        num_vectors: 1,
        file_size: 16,
        data_files: Vec::new(),
        birth_version: 0,
    }
}

fn unique_prefix(tag: &str) -> String {
    format!("test_veccommit_{tag}_{}", uuid::Uuid::new_v4().simple())
}

async fn catalog() -> Result<lakesoul_metadata::index_catalog::VectorCatalog> {
    static INIT: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    let client = MetaDataClient::from_env().await?;
    let catalog = client.vector_index_catalog();
    INIT.get_or_try_init(|| catalog.init_tables()).await?;
    Ok(catalog)
}

#[tokio::test]
async fn commit_delete_and_checkpoint_rollover() -> Result<()> {
    let catalog = catalog().await?;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let prefix = unique_prefix("lifecycle");
    let istore = IndexStore::new(store.clone(), prefix.clone());

    // Rebuild: no mutation chain, birth version 1.
    let rebuilt = commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        vec![segment("cluster_0000_0000_base.seg")],
        vec![key(1)],
        CommitMode::Rebuild,
        None,
    )
    .await
    .expect("rebuild commit")
    .expect("published");
    assert_eq!((rebuilt.generation, rebuilt.version), (1, 1));
    assert_eq!(rebuilt.mutation_head, None);
    assert_eq!(rebuilt.mutation_records, 0);

    let view = catalog.resolve(&prefix).await?.expect("view");
    assert_eq!(view.segments[0].birth_version, 1);

    // Delta upsert: the new segment is stamped with the commit revision and
    // the key is recorded in the mutation sidecar.
    let upserted = commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        vec![segment("cluster_0000_0001_delta.seg")],
        vec![key(1)],
        CommitMode::Delta,
        Some(&view),
    )
    .await
    .expect("delta commit")
    .expect("published");
    assert_eq!((upserted.generation, upserted.version), (1, 2));
    assert_eq!(upserted.mutation_records, 1);
    let head = upserted.mutation_head.clone().expect("mutation head");
    assert!(head.ends_with(".delta"), "first record is a delta: {head}");

    let view = catalog.resolve(&prefix).await?.expect("view");
    let delta = view
        .segments
        .iter()
        .find(|segment| segment.filename == "cluster_0000_0001_delta.seg")
        .expect("delta segment");
    assert_eq!(delta.birth_version, 2);

    let state = load_state(&istore, Some(&head), view.mutation_records, view.version)
        .await
        .expect("load mutations");
    assert!(!state.is_valid(&key(1), 1), "old copy must be masked");
    assert!(state.is_valid(&key(1), 2), "upserted copy is visible");

    // Delete-only commit: no new segments, a second mutation record.
    let deleted = delete_vector_keys(&store, &catalog, &prefix, &[key(2)])
        .await
        .expect("delete commit")
        .expect("published");
    assert_eq!((deleted.generation, deleted.version), (1, 3));
    assert_eq!(deleted.mutation_records, 2);
    let view = catalog.resolve(&prefix).await?.expect("view");
    assert_eq!(view.segments.len(), 2, "delete must not add segments");
    let head = view.mutation_head.clone().expect("mutation head");
    let state = load_state(&istore, Some(&head), view.mutation_records, view.version)
        .await
        .expect("load mutations");
    assert!(!state.is_valid(&key(2), 1));
    assert!(state.is_valid(&key(2), 3));

    // Once the delta chain reaches the limit, the next publication merges
    // it into a checkpoint (one object again).
    let mut records = view.mutation_records;
    while records < MAX_MUTATION_RECORDS {
        let outcome = delete_vector_keys(&store, &catalog, &prefix, &[key(3)])
            .await
            .expect("delete commit")
            .expect("published");
        records = outcome.mutation_records;
    }
    let merged = delete_vector_keys(&store, &catalog, &prefix, &[key(3)])
        .await
        .expect("checkpoint commit")
        .expect("published");
    assert_eq!(merged.mutation_records, 1, "chain is merged");
    let head = merged.mutation_head.clone().expect("mutation head");
    assert!(
        head.ends_with(".checkpoint"),
        "merged record is a checkpoint: {head}"
    );
    let view = catalog.resolve(&prefix).await?.expect("view");
    let state = load_state(&istore, Some(&head), view.mutation_records, view.version)
        .await
        .expect("load checkpoint");
    assert!(!state.is_valid(&key(1), 1));
    assert!(state.is_valid(&key(1), 2));
    assert!(!state.is_valid(&key(3), view.version - 1));
    assert!(state.is_valid(&key(3), view.version));

    // A rebuild starts a new generation and drops the mutation chain.
    let rebuilt = commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header2",
        vec![segment("cluster_0000_0000_rebuilt.seg")],
        Vec::new(),
        CommitMode::Rebuild,
        Some(&view),
    )
    .await
    .expect("rebuild commit")
    .expect("published");
    assert_eq!((rebuilt.generation, rebuilt.version), (2, 1));
    assert_eq!(rebuilt.mutation_head, None);
    assert_eq!(rebuilt.mutation_records, 0);

    catalog.delete_shard(&prefix).await?;
    Ok(())
}

#[tokio::test]
async fn stale_builds_cannot_replace_newer_deltas_or_generations() -> Result<()> {
    let catalog = catalog().await?;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let prefix = unique_prefix("stale_build");
    commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        vec![segment("base.seg")],
        Vec::new(),
        CommitMode::Rebuild,
        None,
    )
    .await
    .expect("initial build")
    .expect("published");
    let original = catalog.resolve(&prefix).await?.expect("initial view");

    // Both builds started from the same immutable view. The delta wins first.
    commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        vec![segment("newer_delta.seg")],
        vec![key(1)],
        CommitMode::Delta,
        Some(&original),
    )
    .await
    .expect("newer delta")
    .expect("published");
    let after_delta = catalog.resolve(&prefix).await?.expect("delta view");
    let error = commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"stale-retrain",
        vec![segment("stale_rebuild.seg")],
        Vec::new(),
        CommitMode::Rebuild,
        Some(&original),
    )
    .await
    .expect_err("a stale replacement must not erase the delta");
    assert!(error.to_string().contains("stale"), "{error}");
    let current = catalog.resolve(&prefix).await?.expect("preserved delta");
    assert_eq!(current.commit_id, after_delta.commit_id);
    assert_eq!(current.mutation_head, after_delta.mutation_head);
    assert!(
        current
            .segments
            .iter()
            .any(|s| s.filename == "newer_delta.seg")
    );

    // A later rebuild changes the codebook generation. An old-centroid delta
    // cannot simply be restamped and appended to that new generation.
    commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"new-codebook",
        vec![segment("new_base.seg")],
        Vec::new(),
        CommitMode::Rebuild,
        Some(&after_delta),
    )
    .await
    .expect("new generation")
    .expect("published");
    let new_generation = catalog.resolve(&prefix).await?.expect("new view");
    let error = commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        vec![segment("old_codebook.seg")],
        vec![key(2)],
        CommitMode::Delta,
        Some(&after_delta),
    )
    .await
    .expect_err("a delta cannot move across a generation switch");
    assert!(error.to_string().contains("stale"), "{error}");
    let current = catalog
        .resolve(&prefix)
        .await?
        .expect("preserved generation");
    assert_eq!(current.commit_id, new_generation.commit_id);
    assert_eq!(current.header, b"new-codebook");
    assert!(
        !current
            .segments
            .iter()
            .any(|s| s.filename == "old_codebook.seg")
    );

    let error = commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        vec![segment("unanchored.seg")],
        vec![key(3)],
        CommitMode::Delta,
        None,
    )
    .await
    .expect_err("delta-only output must never be promoted to a replacement");
    assert!(error.to_string().contains("no captured base"), "{error}");
    assert_eq!(
        catalog
            .resolve(&prefix)
            .await?
            .expect("final view")
            .commit_id,
        new_generation.commit_id
    );
    catalog.delete_shard(&prefix).await?;
    Ok(())
}

#[tokio::test]
async fn null_vector_update_publishes_a_mask_without_segments() -> Result<()> {
    let catalog = catalog().await?;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let prefix = unique_prefix("null_update");
    commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        vec![segment("base.seg")],
        Vec::new(),
        CommitMode::Rebuild,
        None,
    )
    .await
    .expect("base")
    .expect("published");
    let base = catalog.resolve(&prefix).await?.expect("base view");
    let changed = commit_vector_build(
        &store,
        &catalog,
        &prefix,
        b"header",
        Vec::new(),
        vec![key(1)],
        CommitMode::Delta,
        Some(&base),
    )
    .await
    .expect("null update")
    .expect("mask-only commit");
    assert_eq!((changed.generation, changed.version), (1, 2));
    let view = catalog.resolve(&prefix).await?.expect("null update view");
    assert_eq!(
        view.segments.len(),
        1,
        "no replacement encoded vector exists"
    );
    let state = load_state(
        &IndexStore::new(store, prefix.clone()),
        view.mutation_head.as_deref(),
        view.mutation_records,
        view.version,
    )
    .await
    .expect("mutation state");
    assert!(
        !state.is_valid(&key(1), 1),
        "previous non-null vector is masked"
    );
    catalog.delete_shard(&prefix).await?;
    Ok(())
}
