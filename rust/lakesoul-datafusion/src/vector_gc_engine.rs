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
    CatalogSegment, IndexCatalog, VectorCatalog, normalize_index_prefix,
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
            let key = object_store::path::Path::from(format!(
                "{}/{}",
                object.index_prefix.trim_end_matches('/'),
                name
            ));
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
            // A fresh object at a retired name may be a legitimate writer that
            // was already in flight when the name was retired, so the object
            // grace still applies before physical deletion. The durable registry
            // tombstone keeps the name fenced; a later pass deletes the object
            // once it ages out.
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
#[cfg(test)]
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
#[cfg(test)]
fn vector_gc_object_name(name: &str) -> &str {
    name.split('#').next().unwrap_or(name)
}

fn retained_base(name: &str) -> &str {
    name.split('#').next().unwrap_or(name)
}

#[cfg(test)]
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
    _store: &Arc<dyn ObjectStore>,
    catalog: &IndexCatalog<S>,
    _prefix: &str,
    _grace: Duration,
    _keep_generations: usize,
    _keep_file: &F,
) -> Result<IndexGcReport> {
    if catalog.kind() != lakesoul_common::IndexKind::Vector {
        return Err(rootcause::report!("vector GC requires a vector catalog"));
    }
    Err(rootcause::report!(
        "direct vector GC is disabled; use the registry-backed paged vector GC command"
    ))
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
    object_cursor: Option<&str>,
    max_objects: usize,
) -> Result<Option<IndexGcPageReport>> {
    if max_objects == 0 || max_objects > 4096 {
        return Err(rootcause::report!(
            "proven vector GC page requires 1..=4096 objects"
        ));
    }
    let Some(owner) = catalog.discover_vector_gc_admission(prefix).await? else {
        return Ok(None);
    };
    let admission = owner.admission();
    let Some(retired) = catalog
        .retire_vector_objects(
            prefix,
            &admission,
            grace,
            keep_generations,
            max_objects,
            Duration::from_secs(30),
        )
        .await?
    else {
        return Ok(None);
    };
    let deleted = delete_retired_vector_batch(
        store,
        catalog,
        &retired.claimed,
        grace,
        Duration::from_secs(30),
    )
    .await?;
    let next_cursor = if retired.more_work {
        retired
            .claimed
            .last()
            .map(|object| object.filename.clone())
            .or_else(|| object_cursor.map(str::to_string))
    } else {
        None
    };
    Ok(Some(IndexGcPageReport {
        objects_scanned: retired.claimed.len(),
        objects_deleted: deleted.objects_deleted,
        bytes_deleted: deleted.bytes_deleted,
        object_cursor: next_cursor,
        ..Default::default()
    }))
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
    if catalog.kind() == lakesoul_common::IndexKind::Vector {
        return Err(rootcause::report!(
            "direct vector shard GC is disabled; use registry-backed vector GC"
        ));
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
mod garbage_sweep_tests {
    use super::*;

    /// An active staging prefix protects only its own nested objects;
    /// sibling prefixes and the same generation outside it stay collectable.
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
