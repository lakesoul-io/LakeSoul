// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Authority preflight and deferral reporting for periodic vector index GC.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::time::Duration;

use lakesoul_common::IndexKind;
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::MetaDataClientRef;
use lakesoul_metadata::index_source::canonical_source_path;
use rootcause::bail;
use serde::{Deserialize, Serialize};

use crate::vector_index::parse_vector_index_from_table_properties;
use crate::vector_maintenance::balanced_policy_enabled;

#[path = "vector_gc/automatic.rs"]
pub(crate) mod automatic;
pub use automatic::{
    AutomaticVectorGcConfig, AutomaticVectorGcReport, automatic_vector_gc_once,
    run_automatic_vector_gc,
};

/// Resume point for periodic vector-index GC preflight.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorGcCursor {
    #[serde(default)]
    pub table_id: Option<String>,
    /// Last prefix checked, so each pass starts at the next sorted prefix.
    pub shard_cursor: Option<String>,
    /// Bounded object cursors for explicit/manual GC paging. The periodic worker
    /// remains metadata-only and never consumes these cursors for physical I/O.
    #[serde(default)]
    pub object_cursors: BTreeMap<String, String>,
    /// Successfully scanned prefixes in the current cycle, across invocations.
    #[serde(default)]
    pub completed_shards: BTreeSet<String>,
    /// Discovery/config identity; changed targets restart the cycle conservatively.
    #[serde(default)]
    pub target_fingerprint: String,
}

/// Work completed or deferred by one bounded periodic pass.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorGcReport {
    pub shards_scanned: usize,
    pub commits_deleted: u64,
    pub objects_scanned: usize,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    /// Shard visits deferred by this pass.
    #[serde(default)]
    pub shards_deferred: usize,
    /// The native lock protocol requires deferring periodic physical cleanup.
    #[serde(default)]
    pub deferred_native_lock_protocol: bool,
}

/// Summary of one explicitly requested, bounded physical vector-index sweep.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorGcPageReport {
    pub pages_scanned: usize,
    pub shards_scanned: usize,
    #[serde(default)]
    pub shards_deferred: usize,
    pub objects_scanned: usize,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    /// Effective safe grace; at least 300 seconds even if the table property is lower.
    pub effective_grace_seconds: u64,
    /// True only when a complete pass through the configured shard set reached EOF.
    pub complete: bool,
    pub cursor: VectorGcCursor,
}

struct GcTarget {
    prefix: String,
    table_id: String,
    table_path: String,
    grace_seconds: u64,
    keep_generations: usize,
    properties: serde_json::Value,
    column: String,
    index_epoch: u64,
}

fn validate_table_store_authority(
    table_path: &str,
    options: &HashMap<String, String>,
) -> crate::Result<()> {
    let canonical = canonical_source_path(table_path)?;
    if let Some(rest) = canonical.strip_prefix("s3://") {
        let bucket = rest.split('/').next().unwrap_or_default();
        if bucket.is_empty()
            || !bucket.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-')
            })
        {
            return Err(rootcause::report!(
                "invalid S3 table authority for vector GC"
            ));
        }
        if options
            .get("fs.s3a.bucket")
            .is_some_and(|value| value != bucket)
        {
            return Err(rootcause::report!(
                "vector GC fs.s3a.bucket does not match table URI bucket"
            ));
        }
    } else if !(canonical.starts_with('/')
        && (table_path.starts_with('/') || table_path.starts_with("file:///"))
        && !canonical.starts_with("//")
        && !canonical.contains('%')
        && !canonical.trim_end_matches('/').is_empty())
    {
        return Err(rootcause::report!(
            "unsupported local table namespace for vector GC"
        ));
    }
    Ok(())
}

fn vector_column_prefix(table_path: &str, column: &str) -> crate::Result<String> {
    let sentinel =
        canonical_index_prefix(table_path, "-5", 0, IndexKind::Vector, column)?;
    sentinel
        .strip_suffix("/-5/0")
        .map(str::to_string)
        .ok_or_else(|| {
            rootcause::report!("canonical vector-index prefix has an invalid suffix")
        })
}

async fn collect_gc_targets(
    client: &MetaDataClientRef,
    table_scope: Option<&str>,
) -> crate::Result<Vec<GcTarget>> {
    let pool = client.pooled_client().lock().await.clone();
    let rows = pool
        .query(
            "select table_id,table_path, \
                case when $1::text is null or table_id=$1 then properties::jsonb \
                  else '{}'::jsonb end \
              from table_info order by table_id limit 1025",
            lakesoul_metadata::QueryType::RW,
            &[&table_scope],
        )
        .await?;
    // Never infer exclusive ownership from a truncated owner set. Tables
    // beyond this conservative discovery budget cause deferral, not deletion.
    if rows.len() > 1024 {
        bail!("vector GC ownership discovery exceeds the 1024-table budget");
    }
    let mut ownership_bytes = 0usize;
    let mut tables = Vec::with_capacity(rows.len());
    let mut owners = HashMap::<String, String>::new();
    let mut ambiguous_roots = HashSet::new();
    for row in rows {
        let id: String = row.try_get(0)?;
        let path: String = row.try_get(1)?;
        let properties: serde_json::Value = row.try_get(2)?;
        ownership_bytes = ownership_bytes
            .saturating_add(id.len())
            .saturating_add(path.len())
            .saturating_add(properties.to_string().len());
        if ownership_bytes > 4 * 1024 * 1024 {
            bail!("vector GC ownership metadata exceeds the 4MiB budget");
        }
        let Ok(root) = vector_column_prefix(&path, "_ownership_guard") else {
            continue;
        };
        if owners
            .insert(root.clone(), id.clone())
            .is_some_and(|old| old != id)
        {
            ambiguous_roots.insert(root.clone());
        }
        tables.push((id, path, properties, root));
    }
    for (left_id, _, _, left) in &tables {
        let left_root = left
            .strip_suffix("/_vector_index/_ownership_guard")
            .unwrap_or(left);
        for (right_id, _, _, right) in &tables {
            if left_id == right_id {
                continue;
            }
            let right_root = right
                .strip_suffix("/_vector_index/_ownership_guard")
                .unwrap_or(right);
            if right_root == left_root
                || right_root
                    .strip_prefix(&format!("{left_root}/_vector_index/"))
                    .is_some()
            {
                ambiguous_roots.insert(left.clone());
            }
        }
    }
    if pool
        .query_opt(
            "select 1 where to_regclass('index_shard') is not null",
            lakesoul_metadata::QueryType::RW,
            &[],
        )
        .await?
        .is_none()
    {
        return Ok(Vec::new());
    }
    let mut targets = BTreeMap::<String, GcTarget>::new();
    let mut ambiguous = HashSet::new();
    for (table_id, table_path, properties, root) in tables {
        let properties_value = properties;
        let properties = properties_value.to_string();
        if table_scope.is_some_and(|scope| scope != table_id)
            || ambiguous_roots.contains(&root)
            || !balanced_policy_enabled(&properties)
        {
            continue;
        }
        let Ok(configs) = parse_vector_index_from_table_properties(&properties) else {
            continue;
        };
        let index_epoch = match properties_value.get("vector_index_epoch") {
            None => Some(0),
            Some(serde_json::Value::String(value)) => value.parse::<u64>().ok(),
            Some(value) => value.as_u64(),
        };
        let Some(index_epoch) = index_epoch else {
            continue;
        };
        let mut columns = HashSet::new();
        let mut duplicate = HashSet::new();
        for config in &configs {
            if !columns.insert(config.column.clone()) {
                duplicate.insert(config.column.clone());
            }
        }
        for config in configs {
            if !config.management.gc_enabled || duplicate.contains(&config.column) {
                continue;
            }
            let Ok(column_prefix) = vector_column_prefix(&table_path, &config.column)
            else {
                continue;
            };
            let pattern = format!("{column_prefix}/");
            let rows = pool
                .query(
                    "select index_prefix from index_shard where kind='vector' \
                     and left(index_prefix, length($1))=$1 order by index_prefix limit 4097",
                    lakesoul_metadata::QueryType::RW,
                    &[&pattern],
                )
                .await?;
            if rows.len() > 4096 {
                bail!("vector GC shard discovery exceeds the 4096-prefix budget");
            }
            for row in rows {
                let prefix: String = row.try_get(0)?;
                ownership_bytes = ownership_bytes.saturating_add(prefix.len());
                if ownership_bytes > 4 * 1024 * 1024 || targets.len() >= 4096 {
                    bail!("vector GC target discovery exceeds its metadata budget");
                }
                let target = GcTarget {
                    prefix: prefix.clone(),
                    table_id: table_id.clone(),
                    table_path: table_path.clone(),
                    grace_seconds: config.management.gc_grace_seconds,
                    keep_generations: config.management.gc_keep_generations.max(1),
                    properties: properties_value.clone(),
                    column: config.column.clone(),
                    index_epoch,
                };
                match targets.get(&prefix) {
                    Some(existing) if existing.table_id != target.table_id => {
                        targets.remove(&prefix);
                        ambiguous.insert(prefix);
                    }
                    Some(_) => {}
                    None if !ambiguous.contains(&prefix) => {
                        targets.insert(prefix, target);
                    }
                    None => {}
                }
            }
        }
    }
    Ok(targets.into_values().collect())
}

/// Run an explicitly requested, bounded physical sweep of configured vector
/// index objects. This is intentionally NOT called from the periodic worker:
/// each page holds a vector-prefix metadata lock while listing/deleting up to
/// `max_objects_per_shard` objects, so an operator must run it in a maintenance
/// window. It never touches Native DATA/MOR objects, and `with_gc_cleanup`
/// retains current commits, exact pins, leases, and active staging prefixes.
///
/// The configured grace is clamped to at least five minutes to protect a reader
/// between resolving a commit and acquiring its exact-CID pin.
pub async fn sweep_vector_index_pages(
    client: MetaDataClientRef,
    options: &HashMap<String, String>,
    cursor: &mut VectorGcCursor,
    max_pages: usize,
    max_shards: usize,
    max_objects_per_shard: usize,
) -> crate::Result<VectorGcPageReport> {
    const MIN_READER_GRACE_SECONDS: u64 = 300;
    if cursor
        .table_id
        .as_deref()
        .is_none_or(|id| id.trim().is_empty())
    {
        bail!("manual proven vector GC requires one explicit table id");
    }
    if max_pages == 0 || max_shards == 0 || max_objects_per_shard == 0 {
        return Ok(VectorGcPageReport {
            cursor: cursor.clone(),
            ..Default::default()
        });
    }
    if !client
        .vector_index_catalog()
        .vector_gc_registry_ready()
        .await?
    {
        bail!(
            "vector GC registry/fences are missing or not owner-secured; deletion deferred"
        );
    }
    let targets = collect_gc_targets(&client, cursor.table_id.as_deref()).await?;
    if targets.is_empty() {
        cursor.shard_cursor = None;
        cursor.object_cursors.clear();
        return Ok(VectorGcPageReport {
            complete: true,
            cursor: cursor.clone(),
            ..Default::default()
        });
    }
    let mut fingerprint = std::collections::hash_map::DefaultHasher::new();
    for target in &targets {
        target.prefix.hash(&mut fingerprint);
        target.table_id.hash(&mut fingerprint);
        target.table_path.hash(&mut fingerprint);
        target.column.hash(&mut fingerprint);
        target.properties.to_string().hash(&mut fingerprint);
    }
    let fingerprint = format!("{:016x}", fingerprint.finish());
    if cursor.target_fingerprint != fingerprint {
        cursor.shard_cursor = None;
        cursor.object_cursors.clear();
        cursor.completed_shards.clear();
        cursor.target_fingerprint = fingerprint;
    }
    let catalog = client.vector_index_catalog();
    let mut report = VectorGcPageReport::default();
    let mut visited = HashSet::new();
    for _ in 0..max_pages {
        if visited.len() >= max_shards {
            break;
        }
        let start = cursor
            .shard_cursor
            .as_ref()
            .map(|last| {
                targets.partition_point(|target| target.prefix.as_str() <= last.as_str())
                    % targets.len()
            })
            .unwrap_or(0);
        let next = (0..targets.len())
            .map(|offset| &targets[(start + offset) % targets.len()])
            .find(|target| {
                !cursor.completed_shards.contains(&target.prefix)
                    && !visited.contains(&target.prefix)
            });
        let Some(target) = next else {
            break;
        };
        validate_table_store_authority(&target.table_path, options)?;
        let mut store_options = options.clone();
        let canonical = canonical_source_path(&target.table_path)?;
        if let Some(rest) = canonical.strip_prefix("s3://") {
            let bucket = rest.split('/').next().unwrap_or_default();
            store_options
                .entry("fs.s3a.bucket".to_owned())
                .or_insert_with(|| bucket.to_owned());
        }
        let store =
            crate::index::store::store_for_files(&target.table_path, &store_options)?;
        let grace = target.grace_seconds.max(MIN_READER_GRACE_SECONDS);
        let page = crate::vector_gc_engine::gc_proven_vector_page(
            &store,
            &catalog,
            &target.prefix,
            Duration::from_secs(grace),
            target.keep_generations,
            cursor
                .object_cursors
                .get(&target.prefix)
                .map(String::as_str),
            max_objects_per_shard,
        )
        .await?;
        visited.insert(target.prefix.clone());
        report.pages_scanned += 1;
        report.shards_scanned += 1;
        report.effective_grace_seconds = report.effective_grace_seconds.max(grace);
        cursor.shard_cursor = Some(target.prefix.clone());
        match page {
            Some(page) => {
                report.objects_scanned += page.objects_scanned;
                report.objects_deleted =
                    report.objects_deleted.saturating_add(page.objects_deleted);
                report.bytes_deleted =
                    report.bytes_deleted.saturating_add(page.bytes_deleted);
                if let Some(object_cursor) = page.object_cursor {
                    cursor
                        .object_cursors
                        .insert(target.prefix.clone(), object_cursor);
                } else {
                    cursor.object_cursors.remove(&target.prefix);
                    cursor.completed_shards.insert(target.prefix.clone());
                }
            }
            None => {
                report.shards_deferred += 1;
            }
        }
        // Selectors are content-addressed and only referenced through commit
        // headers. Once no commit row names a selector it is safe to remove;
        // helpers skip objects still named by any retained generation and
        // register every removed selector as a GC-registry tombstone.
        let selector_owner = lakesoul_metadata::index_catalog::VectorGcAdmissionOwner {
            table_id: target.table_id.clone(),
            table_path: target.table_path.clone(),
            table_properties: target.properties.clone(),
            column: target.column.clone(),
            index_epoch: target.index_epoch,
        };
        if let Err(error) = crate::vector_maintenance::cleanup_unreferenced_selectors(
            client.as_ref(),
            &store,
            &target.prefix,
            target.keep_generations as u64,
            grace,
            &selector_owner,
        )
        .await
            && std::env::var("LAKESOUL_VECTOR_GC_TRACE").is_ok()
        {
            println!(
                "GC_SELECTOR_CLEANUP_ERROR prefix={} error={error}",
                target.prefix
            );
        }
    }
    report.complete = targets
        .iter()
        .all(|target| cursor.completed_shards.contains(&target.prefix));
    if report.complete {
        cursor.shard_cursor = None;
        cursor.object_cursors.clear();
        cursor.completed_shards.clear();
        cursor.target_fingerprint.clear();
    }
    report.cursor = cursor.clone();
    Ok(report)
}

/// Check the authority of at most `max_shards` configured vector GC targets.
///
/// Physical GC would hold a vector prefix while publishers and readers can wait
/// for it with native locks held. The automatic worker therefore stops at the
/// metadata preflight and reports the work as deferred.
pub async fn sweep_vector_maintenance_garbage(
    client: MetaDataClientRef,
    options: &HashMap<String, String>,
    cursor: &mut VectorGcCursor,
    max_shards: usize,
    max_objects_per_shard: usize,
) -> crate::Result<VectorGcReport> {
    periodic_gc_preflight(
        client,
        options,
        cursor,
        max_shards,
        max_objects_per_shard,
        #[cfg(test)]
        |_, _| panic!("periodic vector GC reached the store factory"),
    )
    .await
}

// The test-only factory guards the preflight boundary against a future call
// that attempts to open a store. The production path has only metadata inputs.
async fn periodic_gc_preflight(
    client: MetaDataClientRef,
    options: &HashMap<String, String>,
    cursor: &mut VectorGcCursor,
    max_shards: usize,
    max_objects_per_shard: usize,
    #[cfg(test)] _open_store: fn(
        &str,
        &HashMap<String, String>,
    ) -> crate::Result<
        std::sync::Arc<dyn object_store::ObjectStore>,
    >,
) -> crate::Result<VectorGcReport> {
    if max_shards == 0 || max_objects_per_shard == 0 {
        return Ok(VectorGcReport::default());
    }
    let targets = collect_gc_targets(&client, cursor.table_id.as_deref()).await?;
    if targets.is_empty() {
        cursor.shard_cursor = None;
        cursor.object_cursors.clear();
        return Ok(VectorGcReport::default());
    }

    let start = cursor
        .shard_cursor
        .as_ref()
        .map(|last| {
            targets.partition_point(|target| target.prefix.as_str() <= last.as_str())
                % targets.len()
        })
        .unwrap_or(0);
    let count = max_shards.min(targets.len());
    let mut last_prefix = None;
    for offset in 0..count {
        let target = &targets[(start + offset) % targets.len()];
        validate_table_store_authority(&target.table_path, options)?;
        last_prefix = Some(&target.prefix);
    }
    cursor.shard_cursor = last_prefix.cloned();
    cursor.object_cursors.clear();
    Ok(VectorGcReport {
        shards_deferred: count,
        deferred_native_lock_protocol: true,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    use lakesoul_metadata::MetaDataClient;
    use lakesoul_metadata::index_catalog::{CommitMode, VectorSegmentEntry};
    use lakesoul_metadata_proto::entity::TableInfo;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

    #[test]
    fn vector_gc_preflight_accepts_only_canonical_authorities() {
        assert!(
            validate_table_store_authority("s3://bucket-a/table", &HashMap::new())
                .is_ok()
        );
        let match_a = HashMap::from([("fs.s3a.bucket".into(), "bucket-a".into())]);
        assert!(validate_table_store_authority("s3a://bucket-a/table", &match_a).is_ok());
        assert!(validate_table_store_authority("s3://bucket-b/table", &match_a).is_err());
        assert!(
            validate_table_store_authority(
                "file://remote-host/tmp/table",
                &HashMap::new()
            )
            .is_err()
        );
        assert!(
            validate_table_store_authority("file:///tmp/table/../other", &HashMap::new())
                .is_err()
        );
        assert!(
            validate_table_store_authority("relative/table", &HashMap::new()).is_err()
        );
        assert!(
            validate_table_store_authority("file:///tmp/table/", &HashMap::new()).is_ok()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn periodic_gc_rejects_foreign_bucket_and_defers_before_store_open() {
        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let writer = MetaDataClient::from_env().await.unwrap();
        let id = uuid::Uuid::new_v4();
        let properties = serde_json::json!({
            "vector_maintenance": {"mode": "balanced"},
            "vector_index_columns": [{"column": "vec", "dim": 2, "gc_enabled": true}]
        });
        let info = TableInfo {
            table_id: format!("table_{id}"),
            table_name: format!("vector_gc_authority_{}", id.simple()),
            table_namespace: "default".into(),
            table_path: format!("s3a://bucket-a/vector-gc-{id}"),
            table_schema: "[]".into(),
            properties: properties.to_string(),
            partitions: ";id".into(),
            domain: "public".into(),
            ..Default::default()
        };
        client.create_table(info.clone()).await.unwrap();
        let prefix =
            canonical_index_prefix(&info.table_path, "-5", 0, IndexKind::Vector, "vec")
                .unwrap();
        let catalog = client.vector_index_catalog();
        let old = catalog
            .commit(
                &prefix,
                b"old",
                &[VectorSegmentEntry {
                    cluster_id: 0,
                    segment_version: 0,
                    filename: "cluster_old.seg".into(),
                    num_vectors: 1,
                    file_size: 3,
                    data_files: vec![],
                    birth_version: 1,
                }],
                CommitMode::Rebuild,
            )
            .await
            .unwrap();
        let head = catalog
            .commit(&prefix, b"head", &[], CommitMode::Rebuild)
            .await
            .unwrap();
        let a = InMemory::new();
        let b = InMemory::new();
        let object = Path::from(format!("{prefix}/cluster_old.seg"));
        a.put(&object, bytes::Bytes::from_static(b"one").into())
            .await
            .unwrap();
        b.put(&object, bytes::Bytes::from_static(b"two").into())
            .await
            .unwrap();
        let mut cursor = VectorGcCursor {
            table_id: Some(info.table_id.clone()),
            ..Default::default()
        };
        // Every invocation of the production entry in this test build passes
        // a panic-on-call store factory to the same preflight.
        let mismatched = HashMap::from([("fs.s3a.bucket".into(), "bucket-b".into())]);
        let error = sweep_vector_maintenance_garbage(
            client.clone(),
            &mismatched,
            &mut cursor,
            1,
            100,
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("does not match table URI bucket")
        );
        assert!(cursor.shard_cursor.is_none());

        let matching = HashMap::from([("fs.s3a.bucket".into(), "bucket-a".into())]);
        let deadline = Duration::from_secs(10);
        let report = tokio::time::timeout(deadline, async {
            let pool = writer.pooled_client().lock().await.clone();
            let mut connection = pool.get(lakesoul_metadata::QueryType::RW).await.unwrap();
            let native = connection.transaction().await.unwrap();
            native.query_one(
                "select pg_advisory_xact_lock(hashtextextended('lakesoul:data:retention',73409521))",
                &[],
            ).await.unwrap();
            native.query_one(
                "select 1 from table_info where table_id=$1 for update",
                &[&info.table_id],
            ).await.unwrap();
            let report = sweep_vector_maintenance_garbage(
                client.clone(), &matching, &mut cursor, 1, 100,
            ).await.unwrap();
            let row = native.query_one(
                "select count(*) from index_commit where commit_id=$1",
                &[&old.commit_id],
            ).await.unwrap();
            assert_eq!(row.get::<_, i64>(0), 1);
            native.commit().await.unwrap();
            report
        }).await.expect("periodic GC completes while native retention and the table row are locked");
        assert_eq!(
            report,
            VectorGcReport {
                shards_deferred: 1,
                deferred_native_lock_protocol: true,
                ..Default::default()
            }
        );
        assert_eq!(
            a.get(&object).await.unwrap().bytes().await.unwrap(),
            bytes::Bytes::from_static(b"one")
        );
        assert_eq!(
            b.get(&object).await.unwrap().bytes().await.unwrap(),
            bytes::Bytes::from_static(b"two")
        );
        assert_eq!(
            catalog.resolve(&prefix).await.unwrap().unwrap().commit_id,
            head.commit_id
        );
        let mut disabled = properties;
        disabled["vector_index_columns"][0]["gc_enabled"] = serde_json::json!(false);
        let updated = tokio::time::timeout(
            deadline,
            writer.update_table_properties(&info.table_id, &disabled.to_string()),
        )
        .await
        .expect("native property update completes")
        .unwrap();
        assert_eq!(updated, 1);
        let after = sweep_vector_maintenance_garbage(
            client.clone(),
            &matching,
            &mut cursor,
            1,
            100,
        )
        .await
        .unwrap();
        assert_eq!(after, VectorGcReport::default());
        client
            .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
            .await
            .unwrap();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn selector_gc_registers_deleted_selectors_and_keeps_referenced_ones() {
        use lakesoul_metadata::QueryType;
        use lakesoul_metadata::index_catalog::VectorGcAdmissionOwner;
        use lakesoul_vector::rabitq::rotation::DynamicRotator;
        use lakesoul_vector::{IndexHeader, Metric, RotatorType};

        let client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let root = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4();
        let table_path = root
            .path()
            .join(format!("selector-gc-{id}"))
            .to_string_lossy()
            .into_owned();
        let info = TableInfo {
            table_id: format!("table_{id}"),
            table_name: format!("selector_gc_{}", id.simple()),
            table_namespace: "default".into(),
            table_path: table_path.clone(),
            table_schema: "[]".into(),
            properties: serde_json::json!({
                "vector_maintenance": {"mode": "balanced"}
            })
            .to_string(),
            partitions: ";id".into(),
            domain: "public".into(),
            ..Default::default()
        };
        client.create_table(info.clone()).await.unwrap();
        let prefix =
            canonical_index_prefix(&table_path, "-5", 0, IndexKind::Vector, "vec")
                .unwrap();
        let rotator = DynamicRotator::new(64, RotatorType::FhtKacRotator, 42);
        let header = IndexHeader {
            dim: rotator.dim(),
            padded_dim: rotator.padded_dim(),
            metric: Metric::L2,
            rotator_type: rotator.rotator_type(),
            rotator_data: rotator.serialize(),
            ex_bits: 0,
            total_bits: 1,
            key_kind: 1,
            selector_path: Some("_selectors/keep.bin".into()),
        };
        let catalog = client.vector_index_catalog();
        catalog
            .commit(
                &prefix,
                &header.serialize(),
                &[VectorSegmentEntry {
                    cluster_id: 0,
                    segment_version: 0,
                    filename: "cluster_live.seg".into(),
                    num_vectors: 1,
                    file_size: 3,
                    data_files: vec![],
                    birth_version: 1,
                }],
                CommitMode::Rebuild,
            )
            .await
            .unwrap();
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let kept = Path::from(format!(
            "{}/_selectors/keep.bin",
            prefix.trim_end_matches('/')
        ));
        let dead = Path::from(format!(
            "{}/_selectors/dead.bin",
            prefix.trim_end_matches('/')
        ));
        store
            .put(&kept, bytes::Bytes::from_static(b"keep").into())
            .await
            .unwrap();
        store
            .put(&dead, bytes::Bytes::from_static(b"dead").into())
            .await
            .unwrap();
        let properties: serde_json::Value =
            serde_json::from_str(&info.properties).unwrap();
        let owner = VectorGcAdmissionOwner {
            table_id: info.table_id.clone(),
            table_path: table_path.clone(),
            table_properties: properties,
            column: "vec".into(),
            index_epoch: 0,
        };
        let deleted = crate::vector_maintenance::cleanup_unreferenced_selectors(
            &client, &store, &prefix, 1, 0, &owner,
        )
        .await
        .unwrap();
        assert_eq!(deleted, 1);
        assert!(
            store.head(&kept).await.is_ok(),
            "a selector referenced by a retained commit must stay"
        );
        assert!(
            store.head(&dead).await.is_err(),
            "an unreferenced selector must be deleted"
        );
        let pool = client.pooled_client().lock().await.clone();
        let dead_name = "_selectors/dead.bin".to_owned();
        let row = pool
            .query_opt(
                "select retired_at is not null, deleted_at is not null, owner_table_id \
                 from public.vector_gc_object_registry \
                 where index_prefix=$1 and filename=$2",
                QueryType::RW,
                &[&prefix, &dead_name],
            )
            .await
            .unwrap()
            .expect("deleted selector must be registered");
        assert!(row.get::<_, bool>(0), "selector tombstone must be retired");
        assert!(
            row.get::<_, bool>(1),
            "selector tombstone must be acknowledged"
        );
        assert_eq!(
            row.get::<_, Option<String>>(2).as_deref(),
            Some(info.table_id.as_str())
        );
        let kept_name = "_selectors/keep.bin".to_owned();
        let kept_row = pool
            .query_opt(
                "select 1 from public.vector_gc_object_registry \
                 where index_prefix=$1 and filename=$2",
                QueryType::RW,
                &[&prefix, &kept_name],
            )
            .await
            .unwrap();
        assert!(
            kept_row.is_none(),
            "retained selector must not be tombstoned"
        );
        client
            .delete_table_by_table_info_cascade(&info)
            .await
            .unwrap();
    }
}
