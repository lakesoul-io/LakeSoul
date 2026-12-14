// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Registry-backed vector-index object reclamation, independent of native data
//! cleanup.
//!
//! Vector objects are never deleted by directory sweeps: the durable retirement
//! registry (`public.vector_gc_object_registry`) records each exact object that
//! a proven source publication retired, and only those admitted rows are
//! claimed and deleted after their grace period.  This module owns the bounded
//! page (`gc_proven_vector_page`) and the per-batch object deletion
//! (`delete_retired_vector_batch`); catalog sweeps for other index kinds live in
//! `crate::index::gc`.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use lakesoul_metadata::index_catalog::VectorCatalog;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;

use crate::Result;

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

#[allow(clippy::too_many_arguments)]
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
