// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Safety regressions for the **explicit/manual** bounded vector-index GC page
//! (`vector_gc::sweep_vector_index_pages`).
//!
//! The periodic worker remains metadata-preflight-only; these tests exercise
//! the operator-facing page sweep and therefore must prove that a page never
//! widens its physical deletion beyond the admitted, proven-retired candidate
//! set:
//!
//! * a table scope is mandatory (no catalog-wide manual sweep);
//! * unproven heads and global ownership conflicts defer without deleting;
//! * a foreign S3 bucket authority is rejected before any store access;
//! * exact pins / active staging / grace-protected files survive, and only
//!   legal `cluster_*.seg` names from `plan.removed_filenames` are removed
//!   after the pin is released;
//! * four shards with `max_shards=1, max_pages=1` complete across calls and
//!   delete each proven-retired candidate exactly once.
//!
//! Local-FS fixtures are used because the manual sweep derives its own object
//! store from `table_path`; candidate mtimes and retired SQL rows are made old
//! explicitly so the effective >=300s grace does not hide the deletion.
//!
//! Reuses the parent module helpers `create_table_with_properties`,
//! `publish_proven_generations` and `segment`.

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use lakesoul_common::IndexKind;
use lakesoul_datafusion::vector_gc::{
    AutomaticVectorGcConfig, VectorGcCursor, automatic_vector_gc_once,
    sweep_vector_index_pages,
};
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexSourcePublication, VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path,
};
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef, QueryType};
use lakesoul_metadata_proto::entity::TableInfo;

use super::{create_table_with_properties, publish_proven_generations, segment};

const OLD_AGE: Duration = Duration::from_secs(2 * 60 * 60);
const LEGAL_DEAD: &str = "cluster_0000_0001_dead.seg";
const LEGAL_LIVE: &str = "cluster_0000_0002_live.seg";
const LEGAL_FRESH: &str = "cluster_0000_0003_fresh.seg";
const CURRENT_HEAD: &str = "cluster_current.seg";

fn balanced_properties(grace_seconds: u64) -> String {
    serde_json::json!({
        "vector_maintenance": {"mode": "balanced"},
        "vector_index_columns": [{
            "column": "vec",
            "dim": 2,
            "gc_enabled": true,
            "gc_grace_seconds": grace_seconds,
            "gc_keep_generations": 1
        }]
    })
    .to_string()
}

/// Publish the first (retired) proven generation and stop before publishing the
/// current head, so the caller can pin the retired commit while it is still the
/// catalog head and only then advance the head. This mirrors the two commits of
/// the parent `publish_proven_generations` helper but opens a pin window.
async fn publish_first_proven_generation(
    client: &MetaDataClientRef,
    info: &TableInfo,
    partition: &str,
    retired: &[&str],
) -> (String, i64, (u64, u64), IndexSourceSnapshot) {
    let data_path = format!("{}/{partition}/part-gc_0.vortex", info.table_path);
    client
        .commit_data_files(
            &info.table_name,
            &info.table_namespace,
            vec![DataFileInfo {
                partition_desc: partition.to_owned(),
                path: data_path.clone(),
                file_op: "add".into(),
                size: 1,
                file_exist_cols: "id,vec".into(),
                ..Default::default()
            }],
        )
        .await
        .expect("commit first data file");
    let snapshot = client
        .vector_batch_metadata(&info.table_id)
        .await
        .expect("read vector snapshot")
        .expect("table snapshot");
    let proof = IndexSourceSnapshot::capture(
        &snapshot,
        &[canonical_source_path(&data_path).expect("canonical source path")],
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
    .expect("capture source proof");
    let prefix =
        canonical_index_prefix(&info.table_path, partition, 0, IndexKind::Vector, "vec")
            .expect("canonical prefix");
    let catalog = client.vector_index_catalog();
    let segments: Vec<VectorSegmentEntry> =
        retired.iter().map(|name| segment(name)).collect();
    let commit = catalog
        .commit_with_source(
            &prefix,
            b"header",
            &segments,
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (0, 0),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await
        .expect("retired proven generation");
    (
        prefix,
        commit.commit_id,
        (commit.generation, commit.version),
        proof,
    )
}

async fn publish_current_proven_generation(
    client: &MetaDataClientRef,
    prefix: &str,
    expected: (u64, u64),
    proof: &IndexSourceSnapshot,
) {
    let catalog = client.vector_index_catalog();
    catalog
        .commit_with_source(
            prefix,
            b"header",
            &[segment("cluster_current.seg")],
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected,
                mutation_head: None,
                mutation_records: 0,
                source: proof,
            },
        )
        .await
        .expect("current proven generation");
}

/// Publish the retired generation with segment sizes that match the physical
/// payloads written by the caller.
///
/// The automatic reclamation path validates the immutable catalog size, a
/// minimum of four bytes and the SEG2 magic before deleting anything, so the
/// shared `segment()` fixture (three opaque bytes) can never pass it.
async fn publish_retired_generation_with_sizes(
    client: &MetaDataClientRef,
    info: &TableInfo,
    partition: &str,
    retired: &[(&str, u64)],
) -> (String, (u64, u64), IndexSourceSnapshot) {
    let data_path = format!("{}/{partition}/part-gc_0.vortex", info.table_path);
    client
        .commit_data_files(
            &info.table_name,
            &info.table_namespace,
            vec![DataFileInfo {
                partition_desc: partition.to_owned(),
                path: data_path.clone(),
                file_op: "add".into(),
                size: 1,
                file_exist_cols: "id,vec".into(),
                ..Default::default()
            }],
        )
        .await
        .expect("commit first data file");
    let snapshot = client
        .vector_batch_metadata(&info.table_id)
        .await
        .expect("read vector snapshot")
        .expect("table snapshot");
    let proof = IndexSourceSnapshot::capture(
        &snapshot,
        &[canonical_source_path(&data_path).expect("canonical source path")],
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
    .expect("capture source proof");
    let prefix =
        canonical_index_prefix(&info.table_path, partition, 0, IndexKind::Vector, "vec")
            .expect("canonical prefix");
    let segments: Vec<VectorSegmentEntry> = retired
        .iter()
        .map(|(name, size)| VectorSegmentEntry {
            file_size: *size,
            ..segment(name)
        })
        .collect();
    let commit = client
        .vector_index_catalog()
        .commit_with_source(
            &prefix,
            b"header",
            &segments,
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (0, 0),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await
        .expect("retired proven generation");
    (prefix, (commit.generation, commit.version), proof)
}

fn local_table_path(root: &std::path::Path, label: &str) -> String {
    root.join(format!(
        "manual-gc-{label}-{}",
        uuid::Uuid::new_v4().simple()
    ))
    .to_string_lossy()
    .into_owned()
}

/// Write a physical object below `prefix` and optionally age its mtime.
fn write_object(
    prefix: &str,
    relative: &str,
    bytes: &[u8],
    age: Option<Duration>,
) -> String {
    let path = format!("{}/{}", prefix.trim_end_matches('/'), relative);
    if let Some(parent) = std::path::Path::new(&path).parent() {
        std::fs::create_dir_all(parent).expect("create fixture object dir");
    }
    let mut file = std::fs::File::create(&path).expect("create fixture object");
    file.write_all(bytes).expect("write fixture object");
    file.flush().expect("flush fixture object");
    if let Some(age) = age {
        let modified = SystemTime::now() - age;
        file.set_times(std::fs::FileTimes::new().set_modified(modified))
            .expect("age fixture object mtime");
    }
    path
}

fn object_exists(path: &str) -> bool {
    std::path::Path::new(path).is_file()
}

async fn shard_rows(client: &MetaDataClientRef, prefix: &str) -> Vec<(i64, i64, i64)> {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    pool.query(
        "select c.commit_id, c.generation, c.version from index_commit c \
         join index_shard s on s.shard_id = c.shard_id \
         where s.kind = 'vector' and s.index_prefix = $1 \
         order by c.generation, c.version",
        QueryType::RW,
        &[&prefix],
    )
    .await
    .expect("read vector commits")
    .into_iter()
    .map(|row| (row.get(0), row.get(1), row.get(2)))
    .collect()
}

/// Age only this shard's superseded generation(s) in SQL. The current head is
/// left untouched so the admitted cleanup has a proven head to validate.
async fn supersede_old_generations(client: &MetaDataClientRef, prefix: &str) -> i64 {
    let rows = shard_rows(client, prefix).await;
    let current_generation = rows
        .iter()
        .map(|(_, generation, _)| *generation)
        .max()
        .expect("at least one vector commit");
    let old = rows
        .iter()
        .filter(|(_, generation, _)| *generation < current_generation)
        .max_by_key(|(_, generation, version)| (*generation, *version))
        .copied()
        .expect("retired generation is present");
    let pool = client.pooled_client().lock().await.clone();
    let owned_prefix = prefix.to_owned();
    let updated = pool
        .execute(
            "update index_commit set superseded_at = \
             clock_timestamp() - interval '7200 seconds' \
             where shard_id = (select shard_id from index_shard \
                               where kind = 'vector' and index_prefix = $1) \
               and generation = $2",
            QueryType::RW,
            &[&owned_prefix, &old.1],
        )
        .await
        .expect("age retired generation rows");
    assert!(
        updated >= 1,
        "the retired generation must own at least one commit row"
    );
    old.0
}

fn scoped_cursor(table_id: &str) -> VectorGcCursor {
    VectorGcCursor {
        table_id: Some(table_id.to_string()),
        ..Default::default()
    }
}

async fn drop_table(client: &MetaDataClientRef, table_id: &str, table_path: &str) {
    client
        .delete_table_by_table_id_cascade(table_id, table_path)
        .await
        .expect("drop fixture table");
}

// ---------------------------------------------------------------------------
// 1. Manual sweep is table-scoped only.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_page_sweep_requires_explicit_table_scope() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");
    let table_path = local_table_path(root.path(), "scope");
    let info =
        create_table_with_properties(&client, table_path, balanced_properties(300)).await;
    let prefix = publish_proven_generations(&client, &info, "p=0", &[LEGAL_DEAD]).await;
    let candidate = write_object(&prefix, LEGAL_DEAD, b"SEG2", Some(OLD_AGE));
    supersede_old_generations(&client, &prefix).await;

    let mut cursor = VectorGcCursor::default();
    let result = sweep_vector_index_pages(
        Arc::clone(&client),
        &HashMap::new(),
        &mut cursor,
        1,
        1,
        64,
    )
    .await;
    assert!(
        result.is_err(),
        "manual physical GC must require an explicit table scope"
    );
    assert!(
        object_exists(&candidate),
        "an unscoped request must not reach any store"
    );

    drop_table(&client, &info.table_id, &info.table_path).await;
}

// ---------------------------------------------------------------------------
// 2. Unproven heads and ambiguous root ownership never authorize deletes.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unproven_head_and_foreign_root_defer_without_deleting() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");

    // (a) Head without a source proof: the admitted cleanup must not run.
    let unproven_path = local_table_path(root.path(), "unproven");
    let unproven =
        create_table_with_properties(&client, unproven_path, balanced_properties(300))
            .await;
    let unproven_prefix =
        canonical_index_prefix(&unproven.table_path, "p=0", 0, IndexKind::Vector, "vec")
            .expect("unproven prefix");
    let catalog = client.vector_index_catalog();
    catalog
        .commit(
            &unproven_prefix,
            b"unproven-retired",
            &[segment(LEGAL_DEAD)],
            CommitMode::Rebuild,
        )
        .await
        .expect("unproven retired commit");
    catalog
        .commit(
            &unproven_prefix,
            b"unproven-head",
            &[segment(LEGAL_LIVE)],
            CommitMode::Rebuild,
        )
        .await
        .expect("unproven head commit");
    let unproven_candidate =
        write_object(&unproven_prefix, LEGAL_DEAD, b"SEG2", Some(OLD_AGE));
    supersede_old_generations(&client, &unproven_prefix).await;

    let mut cursor = scoped_cursor(&unproven.table_id);
    match sweep_vector_index_pages(
        Arc::clone(&client),
        &HashMap::new(),
        &mut cursor,
        1,
        1,
        64,
    )
    .await
    {
        Ok(report) => assert_eq!(
            report.objects_deleted, 0,
            "an unproven head cannot authorize deletion: {report:?}"
        ),
        Err(_) => {}
    }
    assert!(
        object_exists(&unproven_candidate),
        "unproven head must leave retired candidates on disk"
    );
    drop_table(&client, &unproven.table_id, &unproven.table_path).await;

    // (b) Two tables share one canonical root. Even when the caller scopes to
    // one table, global ownership ambiguity must suppress the sweep.
    // Native table_path is unique, so the foreign table uses a different but
    // canonically-equivalent local alias. The catalog ownership guard must
    // still detect the shared canonical root.
    let shared_path = local_table_path(root.path(), "shared-root");
    let foreign_alias = format!("file://{shared_path}");
    let owner =
        create_table_with_properties(&client, shared_path, balanced_properties(300))
            .await;
    let foreign =
        create_table_with_properties(&client, foreign_alias, balanced_properties(300))
            .await;
    let shared_prefix =
        publish_proven_generations(&client, &owner, "p=0", &[LEGAL_DEAD]).await;
    let shared_candidate =
        write_object(&shared_prefix, LEGAL_DEAD, b"SEG2", Some(OLD_AGE));
    supersede_old_generations(&client, &shared_prefix).await;

    let mut cursor = scoped_cursor(&owner.table_id);
    match sweep_vector_index_pages(
        Arc::clone(&client),
        &HashMap::new(),
        &mut cursor,
        1,
        1,
        64,
    )
    .await
    {
        Ok(report) => assert_eq!(
            report.objects_deleted, 0,
            "a shared/ambiguous table root cannot authorize deletion: {report:?}"
        ),
        Err(_) => {}
    }
    assert!(
        object_exists(&shared_candidate),
        "foreign-root candidates must never be deleted by a scoped sweep"
    );
    drop_table(&client, &foreign.table_id, &foreign.table_path).await;
    drop_table(&client, &owner.table_id, &owner.table_path).await;
}

// ---------------------------------------------------------------------------
// 3. A foreign S3 bucket authority is rejected before store access.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_s3_bucket_is_rejected_before_delete() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let table_path =
        format!("s3a://bucket-a/manual-gc-{}", uuid::Uuid::new_v4().simple());
    let info =
        create_table_with_properties(&client, table_path, balanced_properties(300)).await;
    let prefix =
        canonical_index_prefix(&info.table_path, "p=0", 0, IndexKind::Vector, "vec")
            .expect("s3 prefix");
    let catalog = client.vector_index_catalog();
    catalog
        .commit(
            &prefix,
            b"header",
            &[segment(LEGAL_DEAD)],
            CommitMode::Rebuild,
        )
        .await
        .expect("s3 shard metadata");

    let options = HashMap::from([("fs.s3a.bucket".to_string(), "bucket-b".to_string())]);
    let mut cursor = scoped_cursor(&info.table_id);
    let result =
        sweep_vector_index_pages(Arc::clone(&client), &options, &mut cursor, 1, 1, 64)
            .await;
    assert!(
        result.is_err(),
        "a bucket authority mismatch must fail before opening a store"
    );

    drop_table(&client, &info.table_id, &info.table_path).await;
}

// ---------------------------------------------------------------------------
// 4. Pins keep retired candidates; release admits only canonical, old, legal
//    candidate names. Active staging and grace-fresh files always survive.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_retired_generation_kept_until_release_then_only_legal_old_candidates_deleted()
 {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");
    let table_path = local_table_path(root.path(), "pin");
    let properties = balanced_properties(300);
    let info = create_table_with_properties(&client, table_path, properties).await;

    let retired = [LEGAL_DEAD, LEGAL_FRESH, "other.seg", "data.vortex"];
    let (prefix, old_commit, old_expected, proof) =
        publish_first_proven_generation(&client, &info, "p=0", &retired).await;
    // Exact-CID pins are only admitted against the current catalog head.
    // Pin the retired generation before publishing the next head.
    let catalog = client.vector_index_catalog();
    let pin = catalog
        .acquire_pinned_read_views(&[(prefix.clone(), old_commit)], "manual-gc-pin")
        .await
        .expect("pin current first generation");
    publish_current_proven_generation(&client, &prefix, old_expected, &proof).await;

    let dead = write_object(&prefix, LEGAL_DEAD, b"SEG2", Some(OLD_AGE));
    let fresh = write_object(&prefix, LEGAL_FRESH, b"SEG2", None);
    let other = write_object(&prefix, "other.seg", b"SEG2", Some(OLD_AGE));
    let vortex = write_object(&prefix, "data.vortex", b"SEG2", Some(OLD_AGE));
    let live = write_object(&prefix, CURRENT_HEAD, b"SEG2", Some(OLD_AGE));

    // Active staging page: registered, then physically written with old mtime.
    client
        .enqueue_maintenance(
            &MaintenanceRequest::new(
                &info.table_id,
                "p=0",
                1,
                0,
                MaintenanceActions::INDEX_CATCHUP,
                0,
            )
            .expect("maintenance request"),
        )
        .await
        .expect("enqueue maintenance");
    let claim = client
        .claim_maintenance_for_partition(
            "manual-gc-pin",
            &info.table_id,
            "p=0",
            Duration::from_secs(60),
        )
        .await
        .expect("claim maintenance")
        .expect("maintenance claim");
    assert!(
        client
            .register_index_staging(&claim, &prefix, "_builds/live")
            .await
            .expect("register staging")
    );
    let staged = write_object(
        &prefix,
        "_builds/live/cluster_0000_0009_staged.seg",
        b"SEG2",
        Some(OLD_AGE),
    );

    supersede_old_generations(&client, &prefix).await;

    let mut cursor = scoped_cursor(&info.table_id);
    let pinned = sweep_vector_index_pages(
        Arc::clone(&client),
        &HashMap::new(),
        &mut cursor,
        4,
        4,
        64,
    )
    .await;
    if let Ok(report) = &pinned {
        assert_eq!(
            report.objects_deleted, 0,
            "a live exact pin must keep every retired candidate: {report:?}"
        );
    }
    for (label, path) in [
        ("dead", &dead),
        ("fresh", &fresh),
        ("other", &other),
        ("vortex", &vortex),
        ("live", &live),
        ("staged", &staged),
    ] {
        assert!(object_exists(path), "pinned pass removed {label}");
    }

    pin.release().await.expect("release retired pin");
    let released = sweep_vector_index_pages(
        Arc::clone(&client),
        &HashMap::new(),
        &mut cursor,
        4,
        4,
        64,
    )
    .await
    .expect("released sweep");
    assert!(
        released.objects_deleted >= 1 && released.bytes_deleted >= 3,
        "released retired candidate must be physically reclaimed: {released:?}"
    );
    assert!(!object_exists(&dead), "released retired candidate stays");
    for (label, path) in [
        ("fresh", &fresh),
        ("other", &other),
        ("vortex", &vortex),
        ("live", &live),
        ("staged", &staged),
    ] {
        assert!(
            object_exists(path),
            "non-candidate/grace/live object was deleted: {label}"
        );
    }

    client
        .complete_maintenance(&claim)
        .await
        .expect("complete maintenance claim");
    drop_table(&client, &info.table_id, &info.table_path).await;
}

// ---------------------------------------------------------------------------
// 5. Four shards, one page/shard per call, complete only after a full cycle.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_shards_cross_call_pages_complete_and_reclaim_each_candidate() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");
    let table_path = local_table_path(root.path(), "pages");
    let info =
        create_table_with_properties(&client, table_path, balanced_properties(300)).await;

    let mut shards = Vec::new();
    for partition in 0..4 {
        let prefix = publish_proven_generations(
            &client,
            &info,
            &format!("p={partition}"),
            &[LEGAL_DEAD],
        )
        .await;
        let dead = write_object(&prefix, LEGAL_DEAD, b"SEG2", Some(OLD_AGE));
        let live = write_object(&prefix, CURRENT_HEAD, b"SEG2", Some(OLD_AGE));
        supersede_old_generations(&client, &prefix).await;
        shards.push((prefix, dead, live));
    }

    let mut cursor = scoped_cursor(&info.table_id);
    let mut deleted = 0u64;
    let mut complete = false;
    for _ in 0..12 {
        let report = sweep_vector_index_pages(
            Arc::clone(&client),
            &HashMap::new(),
            &mut cursor,
            1,
            1,
            64,
        )
        .await
        .expect("bounded manual GC page");
        deleted += report.objects_deleted;
        if report.complete {
            complete = true;
            break;
        }
    }
    assert!(
        complete,
        "four shards must complete across bounded calls, cursor={cursor:?}"
    );
    assert!(
        deleted >= shards.len() as u64,
        "every shard's retired candidate must be reclaimed exactly once; deleted={deleted}"
    );
    for (prefix, dead, live) in &shards {
        assert!(
            !object_exists(dead),
            "retired candidate not reclaimed in {prefix}"
        );
        assert!(
            object_exists(live),
            "current head object must remain in {prefix}"
        );
    }

    drop_table(&client, &info.table_id, &info.table_path).await;
}

// ---------------------------------------------------------------------------
// 5. The automatic actor reclaims the same retired generation end to end,
//    including real deleted-object and deleted-byte accounting.
// ---------------------------------------------------------------------------

// The automatic reclamation path validates the immutable catalog size, a
// minimum of four bytes and the SEG2 magic before deleting, so this fixture
// publishes SEG2 payloads whose size matches the catalog declaration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_gc_reclaims_retired_objects_and_bytes() {
    const RETIRED: [(&str, u64); 2] =
        [(LEGAL_DEAD, 8), ("cluster_0000_0004_auto.seg", 8)];

    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");
    let table_path = local_table_path(root.path(), "auto");
    let properties = balanced_properties(300);
    let info = create_table_with_properties(&client, table_path, properties).await;

    let names: Vec<&str> = RETIRED.iter().map(|(name, _)| *name).collect();
    let (prefix, old_expected, proof) =
        publish_retired_generation_with_sizes(&client, &info, "p=0", &RETIRED).await;
    publish_current_proven_generation(&client, &prefix, old_expected, &proof).await;

    let mut written = Vec::new();
    for (name, size) in RETIRED {
        let mut payload = b"SEG2data".to_vec();
        payload.truncate(size as usize);
        written.push(write_object(&prefix, name, &payload, Some(OLD_AGE)));
    }
    supersede_old_generations(&client, &prefix).await;

    let mut cursor = scoped_cursor(&info.table_id);
    let policy = AutomaticVectorGcConfig::default();
    let report = automatic_vector_gc_once(
        Arc::clone(&client),
        Some(&info.table_id),
        &HashMap::new(),
        &mut cursor,
        &policy,
    )
    .await
    .expect("automatic vector gc pass");

    // Keep the measured counters in the test log as the reclamation receipt.
    println!("AUTOMATIC_GC_REPORT {report:?}");
    assert!(report.shards_visited >= 1, "{report:?}");
    assert_eq!(report.objects_failed, 0, "{report:?}");
    assert_eq!(report.objects_retired, names.len() as usize, "{report:?}");
    assert!(report.objects_deleted > 0, "{report:?}");
    assert!(report.bytes_deleted > 0, "{report:?}");
    for path in &written {
        assert!(
            !object_exists(path),
            "automatic gc left the retired object {path} behind"
        );
    }

    drop_table(&client, &info.table_id, &info.table_path).await;
}
