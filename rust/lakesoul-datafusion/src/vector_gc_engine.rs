// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Vector-index garbage collection, independent of native data cleanup.
//!
//! The catalog knows which files the retained commits reference; this module
//! sweeps the shard directory for unreferenced files older than the grace
//! period.  The file-naming filter is kind-specific (vector segment files
//! vs text split files), so it is passed in by the caller.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use lakesoul_metadata::index_catalog::{
    CatalogSegment, IndexCatalog, VectorCatalog, VectorGcAdmission,
    normalize_index_prefix,
};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;

use crate::Result;

use crate::index::gc::{IndexGcOptions, IndexGcReport};

/// Result of sweeping one bounded page of a shard directory.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct IndexGcPageReport {
    pub commits_deleted: u64,
    pub objects_scanned: usize,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    /// Relative to `prefix`; pass it to the next page to continue the listing.
    pub object_cursor: Option<String>,
}

/// Confirmed work from irreversible deletion intents. Reconciled bytes include
/// an object already absent on retry; `bytes_deleted` counts only an observed
/// existing object whose delete and durable acknowledgment both succeeded.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct RetiredVectorDeleteReport {
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    pub objects_already_absent: u64,
    pub bytes_confirmed_removed: u64,
    pub objects_failed: usize,
    pub objects_deferred: usize,
}

/// Perform slow object-store operations ONLY after the retirement transaction
/// committed. Every name must have a currently owned durable delete claim;
/// arbitrary orphan paths and caller-supplied generation numbers are refused.
/// No callback, prefix lock or Native/data-table transaction spans this I/O.
/// Release the vector snapshot cache (and its read leases) before GC.
pub fn clear_vector_snapshot_cache() {
    crate::datasource::file_format::vector_search_exec::clear_snapshot_cache();
}

pub async fn delete_retired_vector_batch(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    objects: &[lakesoul_metadata::index_catalog::RetiredVectorObject],
    grace: Duration,
    io_timeout: Duration,
) -> Result<RetiredVectorDeleteReport> {
    if objects.len() > 256 || io_timeout.is_zero() || io_timeout > Duration::from_secs(30)
    {
        return Err(rootcause::report!("invalid retired vector I/O budget"));
    }
    let grace = grace.max(Duration::from_secs(300));
    let mut report = RetiredVectorDeleteReport::default();
    for object in objects {
        if !catalog.validate_vector_object_delete(object).await? {
            report.objects_deferred += 1;
            continue;
        }
        let outcome = tokio::time::timeout(io_timeout, async {
            let name = &object.filename;
            let relative = object_store::path::Path::parse(name)?;
            if relative.as_ref() != name.as_str()
                || name.starts_with('/')
                || name
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == "..")
                || !relative.filename().is_some_and(|base| {
                    (base.starts_with("cluster_") || base.starts_with("pack_"))
                        && base.ends_with(".seg")
                })
            {
                return Err(rootcause::report!("invalid retired vector object name"));
            }
            let key =
                object_store::path::Path::from(object.index_prefix.trim_end_matches('/'))
                    .child(name.as_str());
            let meta = match store.head(&key).await {
                Ok(meta) => meta,
                Err(object_store::Error::NotFound { .. }) => {
                    return Ok::<_, rootcause::Report>(true);
                }
                Err(error) => return Err(error.into()),
            };
            if meta.size != object.declared_bytes || meta.size < 4 {
                return Err(rootcause::report!(
                    "retired object differs from its immutable catalog size"
                ));
            }
            let cutoff = chrono::DateTime::<chrono::Utc>::from(SystemTime::now() - grace);
            if meta.last_modified > cutoff {
                return Err(rootcause::report!(
                    "retired vector object is still inside its object grace window"
                ));
            }
            // Do not delete a Native-like file even if its path is corrupted to
            // look like a vector segment. The immutable payload must be SEG2.
            if store.get_range(&key, 0..4).await?.as_ref() != b"SEG2" {
                return Err(rootcause::report!("retired object is not a vector segment"));
            }
            match store.delete(&key).await {
                Ok(()) => Ok(false),
                Err(object_store::Error::NotFound { .. }) => Ok(true),
                Err(error) => Err(error.into()),
            }
        })
        .await;
        match outcome {
            Ok(Ok(already_absent)) => {
                if catalog.finish_vector_object_delete(object, None).await? {
                    report.bytes_confirmed_removed = report
                        .bytes_confirmed_removed
                        .saturating_add(object.declared_bytes);
                    if already_absent {
                        report.objects_already_absent += 1;
                    } else {
                        report.objects_deleted += 1;
                        report.bytes_deleted =
                            report.bytes_deleted.saturating_add(object.declared_bytes);
                    }
                } else {
                    report.objects_deferred += 1;
                }
            }
            result => {
                let message = match result {
                    Ok(Err(error)) => error.to_string(),
                    Err(_) => "retired vector object I/O timed out; committed intent will be retried".to_owned(),
                    Ok(Ok(_)) => unreachable!(),
                };
                let _ = catalog
                    .finish_vector_object_delete(object, Some(&message))
                    .await?;
                report.objects_failed += 1;
            }
        }
    }
    Ok(report)
}

/// Generation encoded in a mutation sidecar path
/// (`.../_mutations/g00000007/<txid>.delta`).
fn mutation_generation(path: &str) -> Option<u64> {
    let (_, rest) = path
        .split_once("/_mutations/g")
        .or_else(|| path.strip_prefix("_mutations/g").map(|rest| ("", rest)))?;
    let (generation, _) = rest.split_once('/')?;
    generation.parse().ok()
}

/// List the objects of a shard that may be removed: files of this index kind
/// that are unreferenced and last modified before the grace cutoff, plus
/// mutation sidecars of generations this pass dropped.
/// Retained catalog entries may carry a byte range (`pack_x.seg#0:13724`);
/// object listings only expose the file name. Compare on the file name.
/// Whether a vector-object name is a removable segment payload.
///
/// Staging-scoped names (`_builds/<lease>/cluster_*.seg`) and packed references
/// (`pack_*.seg#<off>:<len>`) are both valid; selector and mutation objects are
/// not.
fn vector_gc_removable_filename(name: &str) -> bool {
    object_store::path::Path::parse(name).is_ok_and(|path| path.as_ref() == name)
        && name
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && name.rsplit('/').next().is_some_and(|base| {
            let base = base.split('#').next().unwrap_or(base);
            (base.starts_with("cluster_") || base.starts_with("pack_"))
                && base.ends_with(".seg")
        })
}

/// Stored object name for a catalog filename: packed references keep the
/// range in the catalog but the object itself has no `#<off>:<len>` suffix.
fn vector_gc_object_name(name: &str) -> &str {
    name.split('#').next().unwrap_or(name)
}

fn retained_base(name: &str) -> &str {
    name.split('#').next().unwrap_or(name)
}

async fn sweep_shard_objects<F: Fn(&str) -> bool>(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    retained: &HashSet<String>,
    removed_generations: &HashSet<u64>,
    retained_generations: &HashSet<u64>,
    current_generation: Option<u64>,
    protected_prefixes: &[String],
    grace: Duration,
    keep_file: &F,
) -> Result<(u64, u64)> {
    use futures::StreamExt;
    let path = object_store::path::Path::from(prefix.trim_end_matches('/'));
    let cutoff = chrono::DateTime::<chrono::Utc>::from(SystemTime::now() - grace);
    let mut deleted_objects = 0u64;
    let mut deleted_bytes = 0u64;
    let mut stream = store.list(Some(&path));
    while let Some(meta) = stream.next().await {
        let meta = meta?;
        let Some(relative) = meta
            .location
            .as_ref()
            .strip_prefix(path.as_ref())
            .and_then(|rest| rest.strip_prefix('/'))
            .or_else(|| path.as_ref().is_empty().then_some(meta.location.as_ref()))
        else {
            continue;
        };
        if protected_prefixes.iter().any(|prefix| {
            relative == prefix.as_str()
                || relative
                    .strip_prefix(prefix.as_str())
                    .is_some_and(|suffix| suffix.starts_with('/'))
        }) {
            continue;
        }
        let name = meta.location.filename().unwrap_or_default().to_string();
        // Only ever delete our own index files.
        if let Some(generation) = mutation_generation(meta.location.as_ref()) {
            if !(name.ends_with(".delta") || name.ends_with(".checkpoint"))
                || retained_generations.contains(&generation)
            {
                continue;
            }
            // A mutation sidecar is collectable with a removed generation or
            // once its older generation is absent from every remaining row.
            let generation_is_orphan =
                current_generation.is_some_and(|current| generation < current);
            if !removed_generations.contains(&generation) && !generation_is_orphan {
                continue;
            }
        } else if !keep_file(&name) {
            continue;
        }
        if retained.contains(retained_base(relative)) {
            continue;
        }
        if meta.last_modified > cutoff {
            continue;
        }
        store.delete(&meta.location).await?;
        deleted_objects += 1;
        deleted_bytes += meta.size;
    }
    Ok((deleted_objects, deleted_bytes))
}

#[allow(clippy::too_many_arguments)]
async fn sweep_shard_objects_page<F: Fn(&str) -> bool>(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    retained: &HashSet<String>,
    removed_generations: &HashSet<u64>,
    retained_generations: &HashSet<u64>,
    current_generation: Option<u64>,
    protected_prefixes: &[String],
    grace: Duration,
    keep_file: &F,
    object_cursor: Option<&str>,
    max_objects_scanned: usize,
) -> Result<IndexGcPageReport> {
    use futures::StreamExt;
    let path = object_store::path::Path::from(prefix.trim_end_matches('/'));
    let cutoff = chrono::DateTime::<chrono::Utc>::from(SystemTime::now() - grace);
    let mut stream = if let Some(cursor) = object_cursor {
        let offset = object_store::path::Path::parse(if path.as_ref().is_empty() {
            cursor.to_string()
        } else {
            format!("{}/{cursor}", path.as_ref())
        })?;
        store.list_with_offset(Some(&path), &offset)
    } else {
        store.list(Some(&path))
    };
    let mut report = IndexGcPageReport::default();
    let mut reached_eof = false;
    let mut last_cursor = None;
    let mut deletions = Vec::new();
    while report.objects_scanned < max_objects_scanned {
        let Some(meta) = stream.next().await else {
            reached_eof = true;
            break;
        };
        let meta = meta?;
        report.objects_scanned += 1;
        let Some(relative) = meta
            .location
            .as_ref()
            .strip_prefix(path.as_ref())
            .and_then(|rest| rest.strip_prefix('/'))
            .or_else(|| path.as_ref().is_empty().then_some(meta.location.as_ref()))
        else {
            continue;
        };
        last_cursor = Some(relative.to_string());

        // Check staging ownership before grace or filename filters, including
        // when callers explicitly choose a zero grace period.
        if protected_prefixes.iter().any(|protected| {
            relative == protected.as_str()
                || relative
                    .strip_prefix(protected.as_str())
                    .is_some_and(|suffix| suffix.starts_with('/'))
        }) {
            continue;
        }

        let name = meta.location.filename().unwrap_or_default().to_string();
        if let Some(generation) = mutation_generation(meta.location.as_ref()) {
            if !(name.ends_with(".delta") || name.ends_with(".checkpoint"))
                || retained_generations.contains(&generation)
            {
                continue;
            }
            let generation_is_orphan =
                current_generation.is_some_and(|current| generation < current);
            if !removed_generations.contains(&generation) && !generation_is_orphan {
                continue;
            }
        } else if !keep_file(&name) {
            continue;
        }
        if retained.contains(retained_base(relative)) || meta.last_modified > cutoff {
            continue;
        }
        deletions.push((meta.location, meta.size));
    }
    drop(stream);
    // Bound object-store pressure and drain admitted deletes on any error.
    let results = futures::stream::iter(
        deletions
            .into_iter()
            .map(|(path, size)| async move { (size, store.delete(&path).await) }),
    )
    .buffer_unordered(8)
    .collect::<Vec<_>>()
    .await;
    let mut first_error = None;
    for (size, result) in results {
        match result {
            Ok(()) => {
                report.objects_deleted += 1;
                report.bytes_deleted += size;
            }
            Err(error) if first_error.is_none() => first_error = Some(error),
            Err(_) => {}
        }
    }
    if let Some(error) = first_error {
        return Err(error.into());
    }
    report.object_cursor = if reached_eof { None } else { last_cursor };
    Ok(report)
}

async fn shard_directory_is_empty(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<bool> {
    use futures::StreamExt;
    let path = object_store::path::Path::from(prefix.trim_end_matches('/'));
    let mut stream = store.list(Some(&path));
    Ok(stream.next().await.is_none())
}

/// Garbage collect one shard: drop expired leases and superseded
/// generations in the catalog, then delete the objects they referenced.
pub async fn gc_shard_now<S: CatalogSegment, F: Fn(&str) -> bool>(
    store: &Arc<dyn ObjectStore>,
    catalog: &IndexCatalog<S>,
    prefix: &str,
    grace: Duration,
    keep_generations: usize,
    keep_file: &F,
) -> Result<IndexGcReport> {
    if catalog.kind() != lakesoul_common::IndexKind::Vector {
        return Err(rootcause::report!("vector GC requires a vector catalog"));
    }

    Ok(catalog
        .with_gc_cleanup(prefix, grace, keep_generations, |plan| async move {
            let mut report = IndexGcReport {
                commits_deleted: plan.deleted_commit_rows,
                ..Default::default()
            };
            // Always sweep, even when this pass deleted no commit rows: a
            // previous GC may have removed the superseded commit rows while
            // keep_generations retained their files.  Returning early here
            // orphaned those pack/selector objects permanently.
            let retained: HashSet<String> = plan
                .retained_filenames
                .into_iter()
                .map(|name| retained_base(&name).to_string())
                .collect();
            let removed_generations: HashSet<u64> =
                plan.removed_generations.into_iter().collect();
            let retained_generations: HashSet<u64> =
                plan.retained_generations.into_iter().collect();
            let (objects, bytes) = sweep_shard_objects(
                store,
                prefix,
                &retained,
                &removed_generations,
                &retained_generations,
                plan.current_generation,
                &plan.protected_object_prefixes,
                grace,
                keep_file,
            )
            .await
            .map_err(|error| {
                lakesoul_metadata::LakeSoulMetaDataError::Internal(format!(
                    "index object sweep failed: {error}"
                ))
            })?;
            report.objects_deleted = objects;
            report.bytes_deleted = bytes;
            Ok(report)
        })
        .await?)
}

/// Delete only exact object names carried by admitted, retired source proofs.
/// Unlike the generic directory sweep, this never treats an arbitrary old file
/// or filename extension as ownership evidence. Slow object I/O still holds the
/// prefix lock, so this API remains an explicit maintenance-window operation.
pub async fn gc_proven_vector_page(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    prefix: &str,
    grace: Duration,
    keep_generations: usize,
    admission: &VectorGcAdmission<'_>,
    object_cursor: Option<&str>,
    max_objects: usize,
) -> Result<Option<IndexGcPageReport>> {
    if max_objects == 0 {
        return Err(rootcause::report!(
            "proven vector GC page requires a positive object budget"
        ));
    }
    Ok(catalog
        .with_vector_gc_cleanup(
            prefix,
            grace,
            keep_generations,
            admission,
            |plan| async move {
                let retained: HashSet<&str> = plan
                    .retained_filenames
                    .iter()
                    .map(|name| retained_base(name))
                    .collect();
                let mut candidates = plan.removed_filenames;
                candidates.sort();
                candidates.dedup();
                let eligible = |name: &String| {
                    vector_gc_removable_filename(name)
                        && !retained.contains(retained_base(name.as_str()))
                        && !plan.protected_object_prefixes.iter().any(|protected| {
                            name == protected
                                || name
                                    .strip_prefix(protected)
                                    .is_some_and(|suffix| suffix.starts_with('/'))
                        })
                };
                let candidates: Vec<_> = candidates
                    .into_iter()
                    .filter(eligible)
                    .filter(|name| {
                        object_cursor.is_none_or(|cursor| name.as_str() > cursor)
                    })
                    .take(max_objects.saturating_add(1))
                    .collect();
                let has_more = candidates.len() > max_objects;
                let cutoff = chrono::Utc::now()
                    - chrono::Duration::from_std(grace).map_err(|error| {
                        lakesoul_metadata::LakeSoulMetaDataError::Internal(
                            error.to_string(),
                        )
                    })?;
                let root = object_store::path::Path::from(prefix.trim_end_matches('/'));
                let mut report = IndexGcPageReport::default();
                for name in candidates.iter().take(max_objects) {
                    report.objects_scanned += 1;
                    // `Path::child` percent-encodes '/' inside the argument, so
                    // staging-scoped names (_builds/<lease>/cluster_*.seg) would
                    // resolve to a literal %2F key and never be found. Build the
                    // key by string concatenation instead.
                    // Pack references carry a byte range suffix; the stored
                    // object is the pack itself, without `#<off>:<len>`.
                    let object_name = vector_gc_object_name(name);
                    let key = object_store::path::Path::from(format!(
                        "{}/{}",
                        prefix.trim_end_matches('/'),
                        object_name
                    ));
                    let _ = &root;
                    let meta = match store.head(&key).await {
                        Ok(meta) => meta,
                        Err(object_store::Error::NotFound { .. }) => continue,
                        Err(error) => {
                            return Err(
                                lakesoul_metadata::LakeSoulMetaDataError::Internal(
                                    format!("proven vector GC head failed: {error}"),
                                ),
                            );
                        }
                    };
                    if meta.last_modified > cutoff {
                        continue;
                    }
                    match store.delete(&key).await {
                        Ok(()) => {
                            report.objects_deleted += 1;
                            report.bytes_deleted =
                                report.bytes_deleted.saturating_add(meta.size);
                        }
                        Err(object_store::Error::NotFound { .. }) => {}
                        Err(error) => {
                            return Err(
                                lakesoul_metadata::LakeSoulMetaDataError::Internal(
                                    format!("proven vector GC delete failed: {error}"),
                                ),
                            );
                        }
                    }
                }
                report.object_cursor = if has_more {
                    candidates.get(max_objects - 1).cloned()
                } else {
                    None
                };
                Ok(report)
            },
        )
        .await?)
}

/// Garbage collect one bounded page of a shard directory.
///
/// Unlike [`gc_shard_now`], this scans even when no catalog rows were retired,
/// allowing periodic passes to reclaim old unreferenced segment files.
/// `object_cursor` is relative to `prefix`; it is `None` after EOF so callers
/// can wrap to the beginning on the next pass.
pub async fn gc_shard_page<S: CatalogSegment, F: Fn(&str) -> bool>(
    store: &Arc<dyn ObjectStore>,
    catalog: &IndexCatalog<S>,
    prefix: &str,
    grace: Duration,
    keep_generations: usize,
    keep_file: &F,
    object_cursor: Option<&str>,
    max_objects_scanned: usize,
) -> Result<IndexGcPageReport> {
    if catalog.kind() != lakesoul_common::IndexKind::Vector {
        return Err(rootcause::report!("vector GC requires a vector catalog"));
    }

    if max_objects_scanned == 0 {
        return Ok(IndexGcPageReport {
            object_cursor: object_cursor.map(str::to_string),
            ..Default::default()
        });
    }
    Ok(catalog
        .with_gc_cleanup(prefix, grace, keep_generations, |plan| async move {
            let mut report = IndexGcPageReport {
                commits_deleted: plan.deleted_commit_rows,
                ..Default::default()
            };
            let retained: HashSet<String> = plan
                .retained_filenames
                .into_iter()
                .map(|name| retained_base(&name).to_string())
                .collect();
            let removed_generations: HashSet<u64> =
                plan.removed_generations.into_iter().collect();
            let retained_generations: HashSet<u64> =
                plan.retained_generations.into_iter().collect();
            let page = sweep_shard_objects_page(
                store,
                prefix,
                &retained,
                &removed_generations,
                &retained_generations,
                plan.current_generation,
                &plan.protected_object_prefixes,
                grace,
                keep_file,
                object_cursor,
                max_objects_scanned,
            )
            .await
            .map_err(|error| {
                lakesoul_metadata::LakeSoulMetaDataError::Internal(format!(
                    "index object page sweep failed: {error}"
                ))
            })?;
            report.objects_scanned = page.objects_scanned;
            report.objects_deleted = page.objects_deleted;
            report.bytes_deleted = page.bytes_deleted;
            report.object_cursor = page.object_cursor;
            Ok(report)
        })
        .await?)
}

/// Garbage collect the index files of a table.
///
/// Drops expired leases and superseded generations from the catalog and
/// deletes their files once they are older than the grace period, so readers
/// that resolved an older commit keep working.  Shards whose directory is
/// gone (dropped partitions) have their control-plane rows removed as well.
pub async fn gc_index_shards<S: CatalogSegment, F: Fn(&str) -> bool>(
    store: &Arc<dyn ObjectStore>,
    catalog: &IndexCatalog<S>,
    table_path: &str,
    options: &IndexGcOptions,
    keep_file: &F,
) -> Result<IndexGcReport> {
    if catalog.kind() != lakesoul_common::IndexKind::Vector {
        return Err(rootcause::report!("vector GC requires a vector catalog"));
    }

    let grace = Duration::from_secs(options.grace_seconds);
    let table_prefix = normalize_index_prefix(table_path);
    let shards = catalog.list_shards_under(&table_prefix).await?;
    let mut report = IndexGcReport::default();
    for prefix in shards {
        report.shards_scanned += 1;
        let plan = gc_shard_now(
            store,
            catalog,
            &prefix,
            grace,
            options.keep_generations,
            keep_file,
        )
        .await?;
        report.commits_deleted += plan.commits_deleted;
        report.objects_deleted += plan.objects_deleted;
        report.bytes_deleted += plan.bytes_deleted;
        if options.drop_orphan_shards {
            let has_commit = catalog.resolve(&prefix).await?.is_some();
            if !has_commit && shard_directory_is_empty(store, &prefix).await? {
                catalog.delete_shard(&prefix).await?;
                report.orphan_shards_deleted += 1;
            }
        }
    }
    Ok(report)
}

#[cfg(test)]
mod read_lease_tests {
    use super::*;
    use lakesoul_metadata::index_catalog::{CommitMode, VectorSegmentEntry};

    /// Force only this test's orphan sweep; production foreground GC retains
    /// its early return when no generation has become collectable.
    async fn force_staging_test_sweep(
        store: &Arc<dyn ObjectStore>,
        catalog: &IndexCatalog<VectorSegmentEntry>,
        prefix: &str,
    ) -> (u64, u64) {
        catalog
            .with_gc_cleanup(prefix, Duration::ZERO, 1, |plan| async move {
                assert!(plan.protected_object_prefixes.is_empty());
                sweep_shard_objects(
                    store,
                    prefix,
                    &plan.retained_filenames.into_iter().collect(),
                    &plan.removed_generations.into_iter().collect(),
                    &plan.retained_generations.into_iter().collect(),
                    plan.current_generation,
                    &plan.protected_object_prefixes,
                    Duration::ZERO,
                    &|name| name.ends_with(".seg"),
                )
                .await
                .map_err(|error| {
                    lakesoul_metadata::LakeSoulMetaDataError::Internal(format!(
                        "test object sweep failed: {error}"
                    ))
                })
            })
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn staging_lease_gc_keeps_live_outputs_and_exact_nested_references() {
        use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
        use lakesoul_metadata::{MetaDataClient, QueryType};
        use lakesoul_metadata_proto::entity::TableInfo;

        let client = MetaDataClient::from_env().await.unwrap();
        let id = uuid::Uuid::new_v4();
        let table_path = format!("s3://staging-gc-test/staging-gc-{id}");
        let info = TableInfo {
            table_id: format!("table_{id}"),
            table_name: format!("staging_gc_{}", id.simple()),
            table_namespace: "default".into(),
            table_path: table_path.clone(),
            table_schema: "[]".into(),
            table_schema_arrow_ipc: Vec::new(),
            table_schema_arrow_ipc_json_hash: String::new(),
            properties: "{}".into(),
            partitions: String::new(),
            domain: "public".into(),
            ..Default::default()
        };
        client.create_table(info.clone()).await.unwrap();
        client
            .enqueue_maintenance(
                &MaintenanceRequest::new(
                    &info.table_id,
                    "",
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
                "staging-gc-test",
                &info.table_id,
                "",
                Duration::from_secs(60),
            )
            .await
            .unwrap()
            .unwrap();
        let prefix = format!(
            "{}/_vector_index/vec/0",
            normalize_index_prefix(&table_path)
        );
        assert!(
            client
                .register_index_staging(&claim, &prefix, "_builds/live")
                .await
                .unwrap()
        );
        let catalog = client.vector_index_catalog();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = |relative: &str| {
            object_store::path::Path::from(format!("{prefix}/{relative}"))
        };
        for relative in [
            "old.seg",
            "direct.seg",
            "shared.seg",
            "_builds/live/shared.seg",
            "_builds/published/shared.seg",
            "_builds/live-other/shared.seg",
            "_builds/other/direct.seg",
            "_builds/other/notes.txt",
        ] {
            store
                .put(&path(relative), bytes::Bytes::from_static(b"obj").into())
                .await
                .unwrap();
        }
        let segment = |filename: &str| VectorSegmentEntry {
            cluster_id: 0,
            segment_version: 0,
            filename: filename.into(),
            num_vectors: 1,
            file_size: 3,
            data_files: Vec::new(),
            birth_version: 0,
        };
        catalog
            .commit(&prefix, b"old", &[segment("old.seg")], CommitMode::Rebuild)
            .await
            .unwrap();
        catalog
            .commit(
                &prefix,
                b"current",
                &[
                    segment("_builds/published/shared.seg"),
                    segment("direct.seg"),
                ],
                CommitMode::Rebuild,
            )
            .await
            .unwrap();
        let keep_file = |name: &str| name.ends_with(".seg");
        let report =
            gc_shard_now(&store, &catalog, &prefix, Duration::ZERO, 1, &keep_file)
                .await
                .unwrap();
        assert_eq!(report.commits_deleted, 1);
        assert_eq!(report.objects_deleted, 4);
        for relative in [
            "old.seg",
            "shared.seg",
            "_builds/live-other/shared.seg",
            "_builds/other/direct.seg",
        ] {
            assert!(store.get(&path(relative)).await.is_err(), "{relative}");
        }
        for relative in [
            "direct.seg",
            "_builds/published/shared.seg",
            "_builds/live/shared.seg",
            "_builds/other/notes.txt",
        ] {
            assert!(store.get(&path(relative)).await.is_ok(), "{relative}");
        }

        {
            let pool = client.pooled_client();
            let guard = pool.lock().await;
            assert_eq!(guard.execute(
                "update maintenance_queue set lease_until = clock_timestamp() - interval '1 second' \
                 where table_id = $1 and partition_desc = '' and lease_token = $2",
                QueryType::RW, &[&info.table_id, &claim.lease_token],
            ).await.unwrap(), 1);
        }
        // Every pass sweeps, even when no commit rows were retired: the expired
        // claim no longer protects its staging prefix, so this ordinary pass
        // reclaims the staged object that the first pass kept. It also means a
        // previous GC that retained a superseded commit's files cannot orphan
        // them forever.
        assert_eq!(
            gc_shard_now(&store, &catalog, &prefix, Duration::ZERO, 1, &keep_file)
                .await
                .unwrap()
                .objects_deleted,
            1
        );
        // The explicit staging sweep now has nothing left to delete.
        assert_eq!(
            force_staging_test_sweep(&store, &catalog, &prefix).await.0,
            0
        );
        assert!(store.get(&path("_builds/live/shared.seg")).await.is_err());
        assert!(
            store
                .get(&path("_builds/published/shared.seg"))
                .await
                .is_ok()
        );

        let retry = client
            .claim_maintenance_for_partition(
                "staging-gc-test",
                &info.table_id,
                "",
                Duration::from_secs(60),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            client
                .register_index_staging(&retry, &prefix, "_builds/idle")
                .await
                .unwrap()
        );
        store
            .put(
                &path("_builds/idle/shared.seg"),
                bytes::Bytes::from_static(b"obj").into(),
            )
            .await
            .unwrap();
        assert!(client.complete_maintenance(&retry).await.unwrap());
        assert_eq!(
            force_staging_test_sweep(&store, &catalog, &prefix).await.0,
            1
        );
        assert!(store.get(&path("_builds/idle/shared.seg")).await.is_err());
        assert!(
            store
                .get(&path("_builds/published/shared.seg"))
                .await
                .is_ok()
        );
        assert!(store.get(&path("direct.seg")).await.is_ok());
        assert!(store.get(&path("_builds/other/notes.txt")).await.is_ok());
        client
            .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn staging_prefixes_protect_mutations_before_generation_cleanup() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let prefix = "staging-mutations";
        let protected = object_store::path::Path::from(format!(
            "{prefix}/_builds/live/_mutations/g00000007/old.delta"
        ));
        let eligible = object_store::path::Path::from(format!(
            "{prefix}/_builds/live-other/_mutations/g00000007/old.delta"
        ));
        for path in [&protected, &eligible] {
            store
                .put(path, bytes::Bytes::from_static(b"obj").into())
                .await
                .unwrap();
        }
        let generations = HashSet::from([7]);
        let retained = HashSet::new();
        let protected_prefixes = vec!["_builds/live".to_string()];
        assert_eq!(
            sweep_shard_objects(
                &store,
                prefix,
                &retained,
                &generations,
                &HashSet::new(),
                None,
                &protected_prefixes,
                Duration::ZERO,
                &|_| false
            )
            .await
            .unwrap()
            .0,
            1
        );
        assert!(store.get(&protected).await.is_ok());
        assert!(store.get(&eligible).await.is_err());
        assert_eq!(
            sweep_shard_objects(
                &store,
                prefix,
                &retained,
                &generations,
                &HashSet::new(),
                None,
                &[],
                Duration::ZERO,
                &|_| false
            )
            .await
            .unwrap()
            .0,
            1
        );
        assert!(store.get(&protected).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_lease_gc_keeps_pinned_objects_until_release() {
        let client = lakesoul_metadata::MetaDataClient::from_env().await.unwrap();
        let catalog = client.vector_index_catalog();
        let prefix = format!("read-lease-gc-{}", uuid::Uuid::new_v4());
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let old = object_store::path::Path::from(format!("{prefix}/old.seg"));
        let new = object_store::path::Path::from(format!("{prefix}/new.seg"));
        store
            .put(&old, bytes::Bytes::from_static(b"old").into())
            .await
            .unwrap();
        store
            .put(&new, bytes::Bytes::from_static(b"new").into())
            .await
            .unwrap();
        let segment = |filename: &str| VectorSegmentEntry {
            cluster_id: 0,
            segment_version: 0,
            filename: filename.into(),
            num_vectors: 1,
            file_size: 3,
            data_files: Vec::new(),
            birth_version: 0,
        };
        let first = catalog
            .commit(
                &prefix,
                b"header",
                &[segment("old.seg")],
                CommitMode::Rebuild,
            )
            .await
            .unwrap();
        let lease = catalog
            .acquire_pinned_read_views(
                &[(prefix.clone(), first.commit_id)],
                "gc-object-test",
            )
            .await
            .unwrap();
        catalog
            .commit(
                &prefix,
                b"header2",
                &[segment("new.seg")],
                CommitMode::Rebuild,
            )
            .await
            .unwrap();
        let keep_file = |name: &str| name.ends_with(".seg");
        let plan = gc_shard_now(&store, &catalog, &prefix, Duration::ZERO, 1, &keep_file)
            .await
            .unwrap();
        assert_eq!(plan.objects_deleted, 0);
        assert!(store.get(&old).await.is_ok());
        lease.release().await.unwrap();
        let plan = gc_shard_now(&store, &catalog, &prefix, Duration::ZERO, 1, &keep_file)
            .await
            .unwrap();
        assert_eq!(plan.objects_deleted, 1);
        assert!(store.get(&old).await.is_err());
        assert!(store.get(&new).await.is_ok());
        catalog.delete_shard(&prefix).await.unwrap();
    }
}

#[cfg(test)]
mod filename_tests {
    use super::vector_gc_removable_filename;

    #[test]
    fn removable_segment_names_include_staging_and_pack_refs() {
        assert!(vector_gc_removable_filename(
            "_builds/224-abc/cluster_0256_0000_deadbeef.seg"
        ));
        assert!(vector_gc_removable_filename("pack_1234.seg#0:4096"));
        assert!(vector_gc_removable_filename("pack_1234.seg"));
        assert!(!vector_gc_removable_filename("selector_v1.bin"));
        assert!(!vector_gc_removable_filename("_selectors/abc.bin"));
        assert!(!vector_gc_removable_filename("_mutations/g1/x.delta"));
        assert!(!vector_gc_removable_filename("../cluster_1_0000_x.seg"));
        assert_eq!(
            super::vector_gc_object_name("pack_1.seg#10:20"),
            "pack_1.seg"
        );
    }
}
