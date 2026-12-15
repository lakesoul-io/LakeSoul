// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL-backed vector GC retention traces using isolated index prefixes.

use std::collections::BTreeSet;
use std::time::Duration;

use lakesoul_metadata::error::Result;
use lakesoul_metadata::index_catalog::{
    CommitMode, GcShardPlan, VectorCatalog, VectorSegmentEntry,
};
use lakesoul_metadata::{LakeSoulMetaDataError, MetaDataClient, QueryType};
use uuid::Uuid;

const ANCHOR: &str = "cluster_0000_0000.seg";
const FIRST: &str = "_builds/one/cluster_0000_0001.seg";
const FIRST_OTHER_CLUSTER: &str = "_builds/one/cluster_0001_0000.seg";
const SECOND: &str = "_builds/two/cluster_0000_0002.seg";
const SECOND_OTHER_CLUSTER: &str = "_builds/two/cluster_0001_0000.seg";
const HEAD: &str = "_builds/head/cluster_0000_0002.seg";
const REBUILD: &str = "_builds/rebuild/cluster_0000_0000.seg";

fn prefix() -> String {
    format!(
        "vector_gc_exact_pins_{}/_vector_index/vec/-5/0",
        Uuid::new_v4()
    )
}

fn segments(filenames: &[&str]) -> Vec<VectorSegmentEntry> {
    filenames
        .iter()
        .enumerate()
        .map(|(i, filename)| VectorSegmentEntry {
            cluster_id: i as u32,
            segment_version: 0,
            filename: (*filename).into(),
            num_vectors: 1,
            file_size: 32,
            data_files: Vec::new(),
            birth_version: 0,
        })
        .collect()
}

async fn replacement(
    client: &MetaDataClient,
    predecessor: i64,
    filenames: &[&str],
) -> Result<i64> {
    // A non-cumulative full commit, equivalent to a same-generation vector
    // replacement. The fixture does not depend on a consolidation publisher.
    let payload = serde_json::to_value(segments(filenames))?;
    let pool = client.pooled_client();
    let pool = pool.lock().await.clone();
    let row = pool
        .query_opt(
            "insert into index_commit (shard_id, generation, version, header, segments) \
             select shard_id, generation, version + 1, header, $2::jsonb from index_commit \
             where commit_id = $1 returning commit_id",
            QueryType::RW,
            &[&predecessor, &payload],
        )
        .await?
        .expect("replacement predecessor exists");
    Ok(row.try_get(0)?)
}

async fn remove_commit(client: &MetaDataClient, commit_id: i64) -> Result<()> {
    let pool = client.pooled_client();
    let pool = pool.lock().await.clone();
    let removed = pool
        .execute(
            "delete from index_commit where commit_id = $1",
            QueryType::RW,
            &[&commit_id],
        )
        .await?;
    assert_eq!(removed, 1, "the fixture removes exactly its own commit");
    Ok(())
}

fn assert_retained(plan: &GcShardPlan, expected: &[&str]) {
    assert_eq!(plan.retained_filenames.len(), expected.len());
    assert_eq!(
        plan.retained_filenames
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        expected.iter().copied().collect::<BTreeSet<_>>()
    );
}

async fn assert_gc_defers(catalog: &VectorCatalog, prefix: &str, missing_commit: i64) {
    let mut swept = false;
    let result = catalog
        .with_gc_cleanup(prefix, Duration::ZERO, 1, |_| {
            swept = true;
            async { Ok(()) }
        })
        .await;
    assert!(
        matches!(&result, Err(LakeSoulMetaDataError::CommitConflict(message))
            if message.contains(&format!("pinned commit {missing_commit}"))),
        "unexpected cleanup result: {result:?}"
    );
    assert!(
        !swept,
        "a missing pinned commit must not reach physical cleanup"
    );
}

#[tokio::test]
async fn zero_grace_gc_keeps_each_exact_pin_until_it_is_released() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let catalog = client.vector_index_catalog();
    let prefix = prefix();
    let first = catalog
        .commit(
            &prefix,
            b"h",
            &segments(&[ANCHOR, FIRST, FIRST_OTHER_CLUSTER]),
            CommitMode::Rebuild,
        )
        .await?;
    let first_pin = catalog
        .acquire_pinned_read_views(&[(prefix.clone(), first.commit_id)], "first")
        .await?;
    let second = replacement(
        &client,
        first.commit_id,
        &[ANCHOR, SECOND, SECOND_OTHER_CLUSTER],
    )
    .await?;
    let second_pin = catalog
        .acquire_pinned_read_views(&[(prefix.clone(), second)], "second")
        .await?;
    replacement(&client, second, &[ANCHOR, HEAD]).await?;

    let plan = catalog.gc_shard(&prefix, Duration::ZERO, 1).await?;
    assert_eq!(plan.current_generation, Some(first.generation));
    assert_eq!(plan.retained_generations, vec![first.generation]);
    assert_eq!(plan.deleted_commit_rows, 0);
    assert!(plan.removed_filenames.is_empty());
    assert_retained(
        &plan,
        &[
            ANCHOR,
            FIRST,
            FIRST_OTHER_CLUSTER,
            SECOND,
            SECOND_OTHER_CLUSTER,
            HEAD,
        ],
    );

    first_pin.release().await?;
    let plan = catalog.gc_shard(&prefix, Duration::ZERO, 1).await?;
    assert_retained(&plan, &[ANCHOR, SECOND, SECOND_OTHER_CLUSTER, HEAD]);

    // The remaining exact pin also preserves its whole generation's mutation
    // artifacts after a rebuild. It must not resurrect the first pin's files.
    let rebuild = catalog
        .commit(&prefix, b"next", &segments(&[REBUILD]), CommitMode::Rebuild)
        .await?;
    let plan = catalog.gc_shard(&prefix, Duration::ZERO, 1).await?;
    assert_eq!(
        plan.retained_generations,
        vec![first.generation, rebuild.generation]
    );
    assert_retained(
        &plan,
        &[ANCHOR, SECOND, SECOND_OTHER_CLUSTER, HEAD, REBUILD],
    );

    second_pin.release().await?;
    let plan = catalog.gc_shard(&prefix, Duration::ZERO, 1).await?;
    assert_eq!(plan.deleted_commit_rows, 3);
    assert_eq!(plan.removed_generations, vec![first.generation]);
    assert_eq!(plan.retained_generations, vec![rebuild.generation]);
    assert_retained(&plan, &[REBUILD]);
    catalog.delete_shard(&prefix).await?;
    Ok(())
}

#[tokio::test]
async fn legacy_lease_preserves_every_commit_set_in_its_generation() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let catalog = client.vector_index_catalog();
    let prefix = prefix();
    let first = catalog
        .commit(
            &prefix,
            b"h",
            &segments(&[ANCHOR, FIRST]),
            CommitMode::Rebuild,
        )
        .await?;
    let second = replacement(&client, first.commit_id, &[ANCHOR, SECOND]).await?;
    let lease = catalog
        .acquire_lease(&prefix, Duration::from_secs(60), "legacy")
        .await?
        .expect("legacy lease");
    assert_eq!(lease.generation, first.generation);
    assert_eq!(lease.version, first.version + 1);
    replacement(&client, second, &[ANCHOR, HEAD]).await?;
    let rebuild = catalog
        .commit(&prefix, b"next", &segments(&[REBUILD]), CommitMode::Rebuild)
        .await?;

    let plan = catalog.gc_shard(&prefix, Duration::ZERO, 1).await?;
    assert_eq!(
        plan.retained_generations,
        vec![first.generation, rebuild.generation]
    );
    assert_eq!(plan.deleted_commit_rows, 0);
    assert_retained(&plan, &[ANCHOR, FIRST, SECOND, HEAD, REBUILD]);

    lease.release().await?;
    let plan = catalog.gc_shard(&prefix, Duration::ZERO, 1).await?;
    assert_eq!(plan.deleted_commit_rows, 3);
    assert_eq!(plan.removed_generations, vec![first.generation]);
    assert_retained(&plan, &[REBUILD]);
    catalog.delete_shard(&prefix).await?;
    Ok(())
}

#[tokio::test]
async fn missing_exact_commit_never_produces_a_sweep_plan() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let catalog = client.vector_index_catalog();
    let prefix = prefix();
    let pinned = catalog
        .commit(
            &prefix,
            b"h",
            &segments(&[ANCHOR, FIRST]),
            CommitMode::Rebuild,
        )
        .await?;
    let pin = catalog
        .acquire_pinned_read_views(&[(prefix.clone(), pinned.commit_id)], "missing-cid")
        .await?;
    let head = replacement(&client, pinned.commit_id, &[ANCHOR, HEAD]).await?;
    remove_commit(&client, pinned.commit_id).await?;

    assert_gc_defers(&catalog, &prefix, pinned.commit_id).await;
    // The same check is required when either early-return branch would
    // otherwise give paged GC an empty retention plan.
    remove_commit(&client, head).await?;
    assert_gc_defers(&catalog, &prefix, pinned.commit_id).await;
    assert_eq!(catalog.delete_shard(&prefix).await?, 1);
    assert_gc_defers(&catalog, &prefix, pinned.commit_id).await;

    pin.release().await?;
    let plan = catalog.gc_shard(&prefix, Duration::ZERO, 1).await?;
    assert_eq!(plan.current_generation, None);
    assert!(plan.retained_filenames.is_empty());
    Ok(())
}
