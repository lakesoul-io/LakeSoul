// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Isolated vector index GC coverage; these tests never run global metadata cleanup.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lakesoul_common::IndexKind;
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexSourcePublication, VectorGcAdmission, VectorSegmentEntry,
    normalize_index_prefix,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path,
};
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef};
use lakesoul_metadata_proto::entity::TableInfo;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;

use lakesoul_datafusion::index::gc::gc_shard_page;

#[path = "vector_gc/manual_safety.rs"]
mod manual_safety;

#[path = "vector_gc/retirement_registry.rs"]
mod retirement_registry;

async fn create_table(client: &MetaDataClientRef, table_path: String) -> TableInfo {
    create_table_with_properties(client, table_path, "{}".to_string()).await
}

async fn create_table_with_properties(
    client: &MetaDataClientRef,
    table_path: String,
    properties: String,
) -> TableInfo {
    let id = uuid::Uuid::new_v4();
    let info = TableInfo {
        table_id: format!("table_{id}"),
        table_name: format!("vector_gc_{}", id.simple()),
        table_namespace: "default".into(),
        table_path,
        table_schema: "[]".into(),
        table_schema_arrow_ipc: Vec::new(),
        table_schema_arrow_ipc_json_hash: String::new(),
        properties,
        partitions: "p;id".into(),
        domain: "public".into(),
        ..Default::default()
    };
    client.create_table(info.clone()).await.unwrap();
    info
}

fn segment(filename: &str) -> VectorSegmentEntry {
    VectorSegmentEntry {
        cluster_id: 0,
        segment_version: 0,
        filename: filename.to_string(),
        num_vectors: 1,
        file_size: 3,
        data_files: Vec::new(),
        birth_version: 0,
    }
}

async fn publish_proven_generations(
    client: &MetaDataClientRef,
    info: &TableInfo,
    partition: &str,
    retired: &[&str],
) -> String {
    let path = format!("{}/{partition}/part-gc_0.vortex", info.table_path);
    client
        .commit_data_files(
            &info.table_name,
            &info.table_namespace,
            vec![DataFileInfo {
                partition_desc: partition.to_owned(),
                path: path.clone(),
                file_op: "add".into(),
                size: 1,
                file_exist_cols: "id,vec".into(),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
    let snapshot = client
        .vector_batch_metadata(&info.table_id)
        .await
        .unwrap()
        .unwrap();
    let proof = IndexSourceSnapshot::capture(
        &snapshot,
        &[canonical_source_path(&path).unwrap()],
        IndexSourceCapture {
            partition_desc: partition.to_owned(),
            column: "vec".into(),
            bucket_id: 0,
            index_epoch: 0,
            schema_identity: "gc-test-schema".into(),
            codebook_id: "gc-test-codebook".into(),
            visibility_complete: true,
        },
    )
    .unwrap();
    let prefix =
        canonical_index_prefix(&info.table_path, partition, 0, IndexKind::Vector, "vec")
            .unwrap();
    let catalog = client.vector_index_catalog();
    let mut expected = (0, 0);
    if !retired.is_empty() {
        let old = catalog
            .commit_with_source(
                &prefix,
                b"header",
                &retired.iter().map(|name| segment(name)).collect::<Vec<_>>(),
                IndexSourcePublication {
                    mode: CommitMode::Rebuild,
                    expected,
                    mutation_head: None,
                    mutation_records: 0,
                    source: &proof,
                },
            )
            .await
            .unwrap();
        expected = (old.generation, old.version);
    }
    catalog
        .commit_with_source(
            &prefix,
            b"header",
            &[segment("cluster_current.seg")],
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected,
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await
        .unwrap();
    prefix
}

async fn put(store: &Arc<dyn ObjectStore>, path: &Path) {
    store
        .put(path, Bytes::from_static(b"obj").into())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_vector_gc_defers_unproven_head_and_preserves_all_bytes() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let id = uuid::Uuid::new_v4();
    let temp = tempfile::tempdir().unwrap();
    let table_path = temp
        .path()
        .join(format!("table-{id}"))
        .to_string_lossy()
        .into_owned();
    let properties = serde_json::json!({
        "vector_maintenance": {"mode": "balanced"},
        "vector_index_columns": [{"column": "vec", "dim": 2, "gc_enabled": true,
            "gc_grace_seconds": 0, "gc_keep_generations": 1}]
    });
    let info =
        create_table_with_properties(&client, table_path.clone(), properties.to_string())
            .await;
    let prefix =
        canonical_index_prefix(&table_path, "-5", 0, IndexKind::Vector, "vec").unwrap();
    let directory = std::path::PathBuf::from(&prefix);
    std::fs::create_dir_all(&directory).unwrap();
    let obsolete = directory.join("obsolete.seg");
    let current = directory.join("current.seg");
    std::fs::write(&obsolete, b"obsolete-vector-index").unwrap();
    std::fs::write(&current, b"current").unwrap();
    let old_time = std::time::SystemTime::now() - Duration::from_secs(3600);
    std::fs::File::open(&obsolete)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(old_time))
        .unwrap();
    std::fs::File::open(&current)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(old_time))
        .unwrap();
    let catalog = client.vector_index_catalog();
    catalog
        .commit(
            &prefix,
            b"head",
            &[segment("current.seg")],
            CommitMode::Rebuild,
        )
        .await
        .unwrap();
    let mut cursor = lakesoul_datafusion::vector_gc::VectorGcCursor {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    let report = lakesoul_datafusion::vector_gc::sweep_vector_index_pages(
        client.clone(),
        &HashMap::new(),
        &mut cursor,
        8,
        4,
        64,
    )
    .await
    .unwrap();
    assert!(
        !report.complete,
        "a skipped unsafe shard is not a completed sweep"
    );
    assert_eq!(report.shards_deferred, 1);
    assert_eq!(report.objects_scanned, 0);
    assert_eq!(report.objects_deleted, 0);
    assert_eq!(report.bytes_deleted, 0);
    assert_eq!(report.effective_grace_seconds, 300, "zero grace is clamped");
    assert!(
        obsolete.exists(),
        "a filename alone is not ownership/retirement proof"
    );
    assert!(
        current.exists(),
        "unproven current reference is never touched"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pages_resume_after_retained_objects_and_reclaim_idle_orphans() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let id = uuid::Uuid::new_v4();
    let table_path = format!("s3://vector-gc-test/page-{id}");
    let info = create_table(&client, table_path.clone()).await;
    let prefix = format!(
        "{}/_vector_index/vec/p=1/0",
        normalize_index_prefix(&table_path)
    );
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let object_path = |relative: &str| Path::from(format!("{prefix}/{relative}"));
    for relative in [
        "a-retained.seg",
        "b-retained.seg",
        "c-orphan.seg",
        "d-orphan.seg",
    ] {
        put(&store, &object_path(relative)).await;
    }
    let catalog = client.vector_index_catalog();
    catalog
        .commit(
            &prefix,
            b"header",
            &[segment("a-retained.seg"), segment("b-retained.seg")],
            CommitMode::Rebuild,
        )
        .await
        .unwrap();

    let keep_segment = |name: &str| name.ends_with(".seg");
    let first = gc_shard_page(
        &store,
        &catalog,
        &prefix,
        Duration::ZERO,
        1,
        &keep_segment,
        None,
        1,
    )
    .await
    .unwrap();
    assert_eq!(first.objects_scanned, 1);
    assert!(first.object_cursor.is_some());
    assert!(store.get(&object_path("a-retained.seg")).await.is_ok());

    let mut cursor = first.object_cursor;
    let mut scanned = first.objects_scanned;
    let mut deleted = first.objects_deleted;
    let mut bytes_deleted = first.bytes_deleted;
    for _ in 0..8 {
        let page = gc_shard_page(
            &store,
            &catalog,
            &prefix,
            Duration::ZERO,
            1,
            &keep_segment,
            cursor.as_deref(),
            1,
        )
        .await
        .unwrap();
        assert!(page.objects_scanned <= 1);
        scanned += page.objects_scanned;
        deleted += page.objects_deleted;
        bytes_deleted += page.bytes_deleted;
        cursor = page.object_cursor;
        if cursor.is_none() && page.objects_scanned == 0 {
            break;
        }
    }
    assert_eq!(scanned, 4);
    assert_eq!(deleted, 2);
    assert_eq!(
        bytes_deleted, 6,
        "two obsolete 3-byte objects were physically deleted"
    );
    assert!(store.get(&object_path("a-retained.seg")).await.is_ok());
    assert!(store.get(&object_path("b-retained.seg")).await.is_ok());
    assert!(store.get(&object_path("c-orphan.seg")).await.is_err());
    assert!(store.get(&object_path("d-orphan.seg")).await.is_err());

    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_nested_references_and_active_staging_are_kept() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let id = uuid::Uuid::new_v4();
    let table_path = format!("s3://vector-gc-test/staging-{id}");
    let info = create_table(&client, table_path.clone()).await;
    client
        .enqueue_maintenance(
            &MaintenanceRequest::new(
                &info.table_id,
                "p=1",
                1,
                1,
                MaintenanceActions::INDEX_CATCHUP,
                0,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let claim = client
        .claim_maintenance_for_partition(
            "vector-gc-test",
            &info.table_id,
            "p=1",
            Duration::from_secs(60),
        )
        .await
        .unwrap()
        .unwrap();

    let prefix = format!(
        "{}/_vector_index/vec/p=1/0",
        normalize_index_prefix(&table_path)
    );
    assert!(
        client
            .register_index_staging(&claim, &prefix, "_builds/live")
            .await
            .unwrap()
    );
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let object_path = |relative: &str| Path::from(format!("{prefix}/{relative}"));
    for relative in [
        "old.seg",
        "direct.seg",
        "_builds/live/shared.seg",
        "_builds/published/shared.seg",
        "_builds/live-other/shared.seg",
        "_builds/other/direct.seg",
        "_builds/other/notes.txt",
    ] {
        put(&store, &object_path(relative)).await;
    }
    let catalog = client.vector_index_catalog();
    catalog
        .commit(
            &prefix,
            b"header",
            &[
                segment("direct.seg"),
                segment("_builds/published/shared.seg"),
            ],
            CommitMode::Rebuild,
        )
        .await
        .unwrap();

    let keep_segment = |name: &str| name.ends_with(".seg");
    let page = gc_shard_page(
        &store,
        &catalog,
        &prefix,
        Duration::ZERO,
        1,
        &keep_segment,
        None,
        usize::MAX,
    )
    .await
    .unwrap();
    assert!(page.objects_scanned >= 7);
    for relative in [
        "direct.seg",
        "_builds/live/shared.seg",
        "_builds/published/shared.seg",
        "_builds/other/notes.txt",
    ] {
        assert!(
            store.get(&object_path(relative)).await.is_ok(),
            "{relative}"
        );
    }
    for relative in [
        "old.seg",
        "_builds/live-other/shared.seg",
        "_builds/other/direct.seg",
    ] {
        assert!(
            store.get(&object_path(relative)).await.is_err(),
            "{relative}"
        );
    }

    client.complete_maintenance(&claim).await.unwrap();
    let idle = object_path("_builds/idle/idle.seg");
    put(&store, &idle).await;
    let idle_page = gc_shard_page(
        &store,
        &catalog,
        &prefix,
        Duration::ZERO,
        1,
        &keep_segment,
        None,
        usize::MAX,
    )
    .await
    .unwrap();
    assert_eq!(idle_page.commits_deleted, 0);
    assert!(store.get(&idle).await.is_err());

    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_gc_round_robins_deferrals_with_single_connection() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let balanced_root = tempfile::tempdir().unwrap();
    let legacy_root = tempfile::tempdir().unwrap();
    let malformed_root = tempfile::tempdir().unwrap();
    let vector_config = |column: &str, gc_enabled: bool| {
        serde_json::json!({
            "column": column,
            "dim": 2,
            "gc_enabled": gc_enabled,
            "gc_grace_seconds": 0,
            "gc_keep_generations": 1
        })
    };
    let balanced_properties = serde_json::json!({
        "vector_maintenance": {"mode": "balanced"},
        "vector_index_columns": [
            vector_config("vec", true),
            vector_config("disabled", false)
        ]
    })
    .to_string();
    let legacy_properties = serde_json::json!({
        "vector_maintenance": {"mode": "legacy"},
        "vector_index_columns": [vector_config("vec", true)]
    })
    .to_string();
    let malformed_properties = serde_json::json!({
        "vector_maintenance": "balanced",
        "vector_index_columns": [vector_config("vec", true)]
    })
    .to_string();
    let balanced = create_table_with_properties(
        &client,
        balanced_root.path().to_string_lossy().into_owned(),
        balanced_properties,
    )
    .await;
    let legacy = create_table_with_properties(
        &client,
        legacy_root.path().to_string_lossy().into_owned(),
        legacy_properties,
    )
    .await;
    let malformed = create_table_with_properties(
        &client,
        malformed_root.path().to_string_lossy().into_owned(),
        malformed_properties,
    )
    .await;
    // This is also the pool-size-one regression. The test launcher sets
    // LAKESOUL_PG_POOL_SIZE=1 for an isolated invocation of this test.
    let catalog = client.vector_index_catalog();
    let mut enabled_prefixes = Vec::new();
    for partition in 0..6 {
        let prefix = canonical_index_prefix(
            &balanced.table_path,
            &format!("p={partition}"),
            0,
            IndexKind::Vector,
            "vec",
        )
        .unwrap();
        if partition == 0 {
            catalog
                .commit(
                    &prefix,
                    b"old",
                    &[segment("cluster_0000_v0000.seg")],
                    CommitMode::Rebuild,
                )
                .await
                .unwrap();
        }
        catalog
            .commit(&prefix, b"head", &[], CommitMode::Rebuild)
            .await
            .unwrap();
        enabled_prefixes.push(prefix);
    }
    let disabled_prefix = canonical_index_prefix(
        &balanced.table_path,
        "p=0",
        0,
        IndexKind::Vector,
        "disabled",
    )
    .unwrap();
    catalog
        .commit(&disabled_prefix, b"header", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    let legacy_prefix =
        canonical_index_prefix(&legacy.table_path, "p=0", 0, IndexKind::Vector, "vec")
            .unwrap();
    catalog
        .commit(&legacy_prefix, b"header", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    let malformed_prefix =
        canonical_index_prefix(&malformed.table_path, "p=0", 0, IndexKind::Vector, "vec")
            .unwrap();
    catalog
        .commit(&malformed_prefix, b"header", &[], CommitMode::Rebuild)
        .await
        .unwrap();

    let balanced_store = lakesoul_datafusion::index::store_for_files(
        &balanced.table_path,
        &HashMap::new(),
    )
    .unwrap();
    let disabled_store = lakesoul_datafusion::index::store_for_files(
        &balanced.table_path,
        &HashMap::new(),
    )
    .unwrap();
    let legacy_store =
        lakesoul_datafusion::index::store_for_files(&legacy.table_path, &HashMap::new())
            .unwrap();
    let malformed_store = lakesoul_datafusion::index::store_for_files(
        &malformed.table_path,
        &HashMap::new(),
    )
    .unwrap();
    let eligible_orphan =
        Path::from(format!("{}/cluster_0000_v0000.seg", enabled_prefixes[0]));
    put(&balanced_store, &eligible_orphan).await;
    let disabled_orphan = Path::from(format!("{disabled_prefix}/cluster_0000_v0000.seg"));
    let legacy_orphan = Path::from(format!("{legacy_prefix}/cluster_0000_v0000.seg"));
    let malformed_orphan =
        Path::from(format!("{malformed_prefix}/cluster_0000_v0000.seg"));
    for (store, path) in [
        (&disabled_store, &disabled_orphan),
        (&legacy_store, &legacy_orphan),
        (&malformed_store, &malformed_orphan),
    ] {
        put(store, path).await;
    }

    let mut cursor = lakesoul_datafusion::vector_gc::VectorGcCursor {
        table_id: Some(balanced.table_id.clone()),
        ..Default::default()
    };
    let mut last_prefixes = Vec::new();
    for _ in 0..3 {
        let report = lakesoul_datafusion::vector_gc::sweep_vector_maintenance_garbage(
            client.clone(),
            &HashMap::new(),
            &mut cursor,
            2,
            1,
        )
        .await
        .unwrap();
        assert_eq!(report.shards_deferred, 2);
        assert!(report.deferred_native_lock_protocol);
        assert_eq!(report.shards_scanned, 0);
        assert_eq!(report.commits_deleted, 0);
        assert_eq!(report.objects_scanned, 0);
        assert_eq!(report.objects_deleted, 0);
        assert!(cursor.object_cursors.is_empty());
        last_prefixes.push(cursor.shard_cursor.clone().unwrap());
    }
    assert!(last_prefixes[0] < last_prefixes[1]);
    assert!(last_prefixes[1] < last_prefixes[2]);
    let wrap = lakesoul_datafusion::vector_gc::sweep_vector_maintenance_garbage(
        client.clone(),
        &HashMap::new(),
        &mut cursor,
        2,
        1,
    )
    .await
    .unwrap();
    assert_eq!(wrap.shards_deferred, 2);
    assert!(wrap.deferred_native_lock_protocol);
    assert_eq!(wrap.objects_deleted, 0);
    assert_eq!(
        cursor.shard_cursor.as_deref(),
        Some(enabled_prefixes[1].as_str())
    );
    assert!(cursor.object_cursors.is_empty());
    assert!(balanced_store.get(&eligible_orphan).await.is_ok());
    assert!(disabled_store.get(&disabled_orphan).await.is_ok());
    assert!(legacy_store.get(&legacy_orphan).await.is_ok());
    assert!(malformed_store.get(&malformed_orphan).await.is_ok());

    for info in [&balanced, &legacy, &malformed] {
        client
            .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutation_orphans_only_delete_generations_without_remaining_rows() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let id = uuid::Uuid::new_v4();
    let table_path = format!("s3://vector-gc-test/mutations-{id}");
    let info = create_table(&client, table_path.clone()).await;
    let prefix = format!(
        "{}/_vector_index/vec/p=1/0",
        normalize_index_prefix(&table_path)
    );
    let catalog = client.vector_index_catalog();
    let first = catalog
        .commit(&prefix, b"first", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    let lease = catalog
        .acquire_lease(&prefix, Duration::from_secs(60), "vector-gc-test")
        .await
        .unwrap()
        .unwrap();
    let current = catalog
        .commit(&prefix, b"current", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    assert!(current.generation > first.generation);

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let old_generation = first.generation - 1;
    let sidecar = |generation: u64| {
        Path::from(format!("{prefix}/_mutations/g{generation:08}/record.delta"))
    };
    for generation in [
        old_generation,
        first.generation,
        current.generation,
        current.generation + 1,
    ] {
        put(&store, &sidecar(generation)).await;
    }
    let note = Path::from(format!(
        "{prefix}/_mutations/g{old_generation:08}/notes.txt"
    ));
    put(&store, &note).await;
    let checkpoint = Path::from(format!(
        "{prefix}/_mutations/g{old_generation:08}/record.checkpoint"
    ));
    put(&store, &checkpoint).await;
    let page = gc_shard_page(
        &store,
        &catalog,
        &prefix,
        Duration::ZERO,
        1,
        &|_| false,
        None,
        usize::MAX,
    )
    .await
    .unwrap();
    assert_eq!(page.objects_deleted, 2);
    assert!(store.get(&sidecar(old_generation)).await.is_err());
    assert!(store.get(&checkpoint).await.is_err());
    assert!(store.get(&note).await.is_ok());
    for generation in [first.generation, current.generation, current.generation + 1] {
        assert!(store.get(&sidecar(generation)).await.is_ok());
    }

    lease.release().await.unwrap();
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn low_level_vector_gc_defers_stale_policy_and_unproven_head() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let root = tempfile::tempdir().unwrap();
    let table_path = format!("file://{}", root.path().display());
    let properties = serde_json::json!({
        "vector_maintenance": {"mode": "balanced"},
        "vector_index_columns": [{"column": "vec", "dim": 2, "gc_enabled": true}]
    });
    let info =
        create_table_with_properties(&client, table_path, properties.to_string()).await;
    let prefix =
        publish_proven_generations(&client, &info, "p=1", &["cluster_old.seg"]).await;
    let expected = VectorGcAdmission {
        table_id: &info.table_id,
        table_path: &info.table_path,
        table_properties: &properties,
        column: "vec",
        index_epoch: 0,
    };
    let catalog = client.vector_index_catalog();
    let mut disabled = properties.clone();
    disabled["vector_index_columns"][0]["gc_enabled"] = serde_json::json!(false);
    client
        .update_table_properties(&info.table_id, &disabled.to_string())
        .await
        .unwrap();
    let page = catalog
        .with_vector_gc_cleanup(&prefix, Duration::ZERO, 1, &expected, |_| async {
            panic!("stale policy admitted a deletion callback");
            #[allow(unreachable_code)]
            Ok(())
        })
        .await
        .unwrap();
    assert!(page.is_none());

    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await
        .unwrap();
    catalog
        .commit(&prefix, b"unproven", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    let page = catalog
        .with_vector_gc_cleanup(&prefix, Duration::ZERO, 1, &expected, |_| async {
            panic!("a superseded proof cannot authorize an unproven head");
            #[allow(unreachable_code)]
            Ok(())
        })
        .await
        .unwrap();
    assert!(page.is_none());
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .unwrap();
}
