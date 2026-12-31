// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Out-of-band (deferred) **text** secondary-index maintenance.
//!
//! Writes only commit their data files; automatic text maintenance is
//! deferred to the background worker.  This module finds the text shards whose active data files
//! are not yet covered by the index commit (coverage is recorded on every
//! artifact, see [`lakesoul_common::index::pending_shard_files`]) and builds
//! their delta or rebuild indexes with the deferred worker's builders and
//! policy. Vector indexes are published exclusively by the proof-publishing
//! vector maintenance executor.

use std::collections::HashMap;

use datafusion::error::{DataFusionError, Result};
use futures::future::LocalBoxFuture;
use lakesoul_common::IndexKind;
use lakesoul_common::index::pending_shard_files;
use lakesoul_common::misc::SecretMap;
use lakesoul_metadata::MetaDataClientRef;
use lakesoul_metadata::index_catalog::IndexCommitView;
use lakesoul_metadata::text_maintenance::TextMaintenanceClaim;
use lakesoul_metadata_proto::entity::TableInfo;
use lakesoul_text::TextSplitEntry;
use lakesoul_vector::rabitq::mutation::{MutationState, load_state};
use lakesoul_vector::rabitq::segment::IndexStore;
use object_store::ObjectStore;
use rootcause::compat::boxed_error::IntoBoxedError;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tracing::{debug, warn};

use crate::index::build::group_files_by_shard;
use crate::text_index::text_index_column;

/// Build every pending text index shard of `table_name` whose active data files
/// are not yet covered by its current commit.  Returns the number of shards
/// built; vector indexes are left to the verified vector executor.
///
/// The function is a no-op for tables without declared index columns, for
/// shards whose commits carry no coverage information (legacy), and while
/// another writer/index build holds the shard.
pub fn build_pending_indices<'a>(
    client: MetaDataClientRef,
    table_name: &'a str,
    namespace: &'a str,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> = Box::pin(async move {
        let Some(table_info) = client
            .get_table_info_by_table_name(table_name, namespace)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        else {
            return Ok(0);
        };
        build_pending_indices_for_table_with_options(
            client,
            table_info,
            SecretMap::default(),
        )
        .await
    });
    future
}

/// [`build_pending_indices`] with the object-store options the caller's
/// session uses.  The background maintenance runner has no `SessionContext`,
/// so it passes the server's `fs.s3a.*` options explicitly; without them an
/// S3 table cannot resolve `fs.s3a.bucket` while building.
pub fn build_pending_indices_with_options<'a>(
    client: MetaDataClientRef,
    table_name: &'a str,
    namespace: &'a str,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> = Box::pin(async move {
        let Some(table_info) = client
            .get_table_info_by_table_name(table_name, namespace)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        else {
            return Ok(0);
        };
        build_pending_indices_for_table_with_options(
            client,
            table_info,
            object_store_options,
        )
        .await
    });
    future
}

/// [`build_pending_indices`] for a table the caller already resolved.
///
/// Only `table_id` is used to re-read the published definition, so a
/// same-named table in another PostgreSQL schema cannot be picked by
/// accident.
pub fn build_pending_indices_for_table(
    client: MetaDataClientRef,
    table_info: TableInfo,
) -> LocalBoxFuture<'static, Result<usize>> {
    build_pending_indices_for_table_with_options(client, table_info, SecretMap::default())
}

/// [`build_pending_indices_for_table`] with explicit object-store options.
pub fn build_pending_indices_for_table_with_options(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'static, Result<usize>> {
    let future: LocalBoxFuture<'static, Result<usize>> = Box::pin(async move {
        if automatic_text_maintenance_disabled(&table_info) {
            debug!(
                table = %table_info.table_name,
                "automatic text index maintenance is off for this table"
            );
            return Ok(0);
        }
        build_pending_indices_for_table_selected(
            client,
            table_info,
            object_store_options,
            true,
        )
        .await
    });
    future
}

/// Whether the table's `index_maintenance` property explicitly opts out of
/// automatic maintenance.  `off` is the only opt-out; a missing property and
/// `deferred` both take the deferred automatic path.  Explicit maintenance
/// entry points (for example an explicit `CREATE INDEX` rebuild) do not call
/// this check, so `off` only disables automatic catch-up.
pub fn automatic_text_maintenance_disabled(table_info: &TableInfo) -> bool {
    serde_json::from_str::<serde_json::Value>(&table_info.properties)
        .ok()
        .and_then(|properties| {
            properties
                .get("index_maintenance")
                .and_then(serde_json::Value::as_str)
                .map(|value| value.eq_ignore_ascii_case("off"))
        })
        .unwrap_or(false)
}

/// Catch up the text indexes after a data rewrite, leaving vector indexes to
/// the deferred worker. Like [`build_pending_indices_for_table`], this re-reads
/// the published table by ID.
pub fn build_pending_text_indices_for_table(
    client: MetaDataClientRef,
    table_info: TableInfo,
) -> LocalBoxFuture<'static, Result<usize>> {
    build_pending_indices_for_table_selected(
        client,
        table_info,
        SecretMap::default(),
        true,
    )
}

/// Unified background maintenance: catch up only text indexes with the
/// caller's object-store options. Vector indexes belong exclusively to the
/// verified/CDC-aware vector executor. This automatic entry point honors
/// `index_maintenance = off`.
pub fn build_pending_text_indices_for_table_with_options(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'static, Result<usize>> {
    build_pending_indices_for_table_selected(
        client,
        table_info,
        object_store_options,
        true,
    )
}

/// Explicit text-index build for `CREATE INDEX`.
///
/// `index_maintenance = off` opts out of automatic maintenance, not of an
/// explicitly requested build, so this entry point deliberately skips the
/// automatic opt-out check.
pub fn build_pending_text_indices_for_table_explicit_with_options(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'static, Result<usize>> {
    build_pending_indices_for_table_selected(
        client,
        table_info,
        object_store_options,
        false,
    )
}

/// Catch up one text target: one configured column restricted to one logical
/// partition. The per-target maintenance worker uses this instead of scanning
/// every column and partition of a table under one claim.
pub fn build_pending_text_indices_for_table_target_with_options(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
    column: String,
    partition_desc: String,
) -> LocalBoxFuture<'static, Result<usize>> {
    let future: LocalBoxFuture<'static, Result<usize>> = Box::pin(async move {
        let Some(table_info) = client
            .get_table_info_by_table_id(&table_info.table_id)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        else {
            return Ok(0);
        };
        build_pending_indices_for_table_impl(
            client,
            table_info,
            object_store_options,
            Some((column, partition_desc)),
            None,
            None,
            true,
        )
        .await
    });
    future
}

/// Like [`build_pending_text_indices_for_table_target_with_options`], but
/// fences every publication with `claim` and stops the build when `cancelled`
/// is set by a lost heartbeat.
pub fn build_pending_text_indices_for_table_target_with_claim(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
    column: String,
    partition_desc: String,
    claim: TextMaintenanceClaim,
    cancelled: Option<Arc<AtomicBool>>,
) -> LocalBoxFuture<'static, Result<usize>> {
    let future: LocalBoxFuture<'static, Result<usize>> = Box::pin(async move {
        let Some(table_info) = client
            .get_table_info_by_table_id(&table_info.table_id)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        else {
            return Ok(0);
        };
        build_pending_indices_for_table_impl(
            client,
            table_info,
            object_store_options,
            Some((column, partition_desc)),
            Some(claim),
            cancelled,
            true,
        )
        .await
    });
    future
}

fn build_pending_indices_for_table_selected(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
    honor_maintenance_off: bool,
) -> LocalBoxFuture<'static, Result<usize>> {
    let future: LocalBoxFuture<'static, Result<usize>> = Box::pin(async move {
        let Some(table_info) = client
            .get_table_info_by_table_id(&table_info.table_id)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        else {
            return Ok(0);
        };
        build_pending_indices_for_table_impl(
            client,
            table_info,
            object_store_options,
            None,
            None,
            None,
            honor_maintenance_off,
        )
        .await
    });
    future
}

/// Text-index catch-up only. Vector indexes are published exclusively by the
/// verified/CDC-aware vector executor.
async fn build_pending_indices_for_table_impl(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
    target: Option<(String, String)>,
    claim: Option<TextMaintenanceClaim>,
    cancelled: Option<Arc<AtomicBool>>,
    honor_maintenance_off: bool,
) -> Result<usize> {
    let table_name = table_info.table_name.clone();
    if honor_maintenance_off && automatic_text_maintenance_disabled(&table_info) {
        debug!(
            table = %table_name,
            "automatic text index maintenance is off for this table"
        );
        return Ok(0);
    }
    let text_configs =
        crate::text_index::parse_text_index_from_table_properties(&table_info.properties)
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    let text_configs: Vec<_> = match &target {
        Some((column, _)) => text_configs
            .iter()
            .filter(|config| config.column == *column)
            .collect(),
        None => text_configs.iter().collect(),
    };
    if text_configs.is_empty() {
        return Ok(0);
    }

    let builder =
        crate::lakesoul_table::helpers::create_io_config_builder_from_table_info(
            std::sync::Arc::new(table_info.clone()),
            Default::default(),
            object_store_options,
        )
        .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    let io_config = builder.build();
    let Some(pk_column) = io_config.primary_keys_slice().first().cloned() else {
        debug!(table_name, "deferred index maintenance: no primary key");
        return Ok(0);
    };
    let object_store_options = io_config.object_store_options().clone();

    let all_files = match &target {
        Some((_, partition_desc)) => {
            let partitions = client
                .get_all_partition_info(&table_info.table_id)
                .await
                .map_err(|error| DataFusionError::External(error.into()))?;
            let Some(partition) = partitions
                .iter()
                .find(|p| p.partition_desc == *partition_desc)
            else {
                debug!(
                    table_name,
                    %partition_desc,
                    "deferred index maintenance: partition not found"
                );
                return Ok(0);
            };
            client
                .get_data_files_of_single_partition(partition)
                .await
                .map_err(|error| DataFusionError::External(error.into()))?
        }
        None => client
            .get_data_files_by_table_id(&table_info.table_id)
            .await
            .map_err(|error| DataFusionError::External(error.into()))?,
    };
    if all_files.is_empty() {
        debug!(table_name, "deferred index maintenance: no active files");
        return Ok(0);
    }
    debug!(
        table_name,
        files = all_files.len(),
        text_configs = text_configs.len(),
        target = target
            .as_ref()
            .map(|(column, partition)| format!("text:{column}@{partition}")),
        pk = %pk_column,
        "deferred text index maintenance scan"
    );

    let cdc_column =
        crate::text_index::cdc_column_from_table_properties(&table_info.properties);
    let mut built = 0usize;
    for config in text_configs {
        let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
        let pending = pending_for_text_column(
            &catalog,
            &all_files,
            config,
            cdc_column.as_deref(),
            &object_store_options,
        )
        .await;
        if pending.is_empty() {
            debug!(column = %config.column, "text index fully covered");
            continue;
        }
        debug!(
            column = %config.column,
            shards = pending.len(),
            files = pending.values().map(|(files, _)| files.len()).sum::<usize>(),
            "building pending text index shards"
        );
        let built_here = if let Some(claim) = claim.as_ref() {
            crate::text_index::auto_build_text_index_claimed(
                std::slice::from_ref(config),
                std::slice::from_ref(&pk_column),
                &object_store_options,
                &pending,
                Some(&all_files),
                cdc_column.as_deref(),
                &catalog,
                claim.clone(),
                cancelled.clone(),
            )
            .await
        } else {
            crate::text_index::auto_build_text_index(
                std::slice::from_ref(config),
                std::slice::from_ref(&pk_column),
                &object_store_options,
                &pending,
                Some(&all_files),
                cdc_column.as_deref(),
                &catalog,
            )
            .await
        };
        built += built_here
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    }

    Ok(built)
}

/// Sweep superseded text-index generations of every shard of one table.
///
/// Write-triggered GC is amortized across shard builds and only cleans the
/// shard that happened to trigger it, so a shard can otherwise retain old
/// generations indefinitely when writes stop or another shard keeps winning
/// the amortization counter.  The unified maintenance runner invokes this as a
/// periodic/idle sweep; it respects each column's `gc_grace_seconds` and
/// `gc_keep_generations` and never touches active data files.  Object prefixes
/// left behind by dropped partitions are swept from their drop tombstones
/// even though their shard rows are already gone.
///
/// Returns the number of shard prefixes scanned.  A per-shard GC failure is
/// logged and does not stop the sweep or fail maintenance.
pub async fn gc_text_index_table_with_options(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
) -> Result<usize> {
    let Some(table_info) = client
        .get_table_info_by_table_id(&table_info.table_id)
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?
    else {
        return Ok(0);
    };
    if automatic_text_maintenance_disabled(&table_info) {
        return Ok(0);
    }
    let text_configs =
        crate::text_index::parse_text_index_from_table_properties(&table_info.properties)
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    // Enumerate shards from the catalog rather than from active data files.
    // A shard whose active files were all removed still has generations to
    // reclaim, and a table with no active files at all must not skip GC.
    // A dropped partition has no shard row anymore; its tombstone is the
    // only remaining pointer to the object prefix that must be reclaimed.
    let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
    let mut prefixes_by_column: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    let shard_prefixes = catalog
        .list_shards_under(&table_info.table_path)
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    for prefix in shard_prefixes {
        let Some(column) = text_index_column(&prefix) else {
            continue;
        };
        if text_configs
            .iter()
            .any(|config| config.management.gc_enabled && config.column == column)
        {
            prefixes_by_column
                .entry(column.to_string())
                .or_default()
                .push(prefix);
        }
    }
    let dropped_prefixes = catalog
        .list_dropped_with_reason_under(&table_info.table_path, "drop_partition")
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    if prefixes_by_column.is_empty() && dropped_prefixes.is_empty() {
        return Ok(0);
    }
    let builder =
        crate::lakesoul_table::helpers::create_io_config_builder_from_table_info(
            Arc::new(table_info.clone()),
            Default::default(),
            object_store_options,
        )
        .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    let io_config = builder.build();
    let store = crate::index::store_for_files(
        &table_info.table_path,
        io_config.object_store_options(),
    )
    .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    let mut scanned = 0usize;
    for config in &text_configs {
        if !config.management.gc_enabled {
            continue;
        }
        for prefix in prefixes_by_column.get(&config.column).into_iter().flatten() {
            match crate::text_index::gc_text_shard(
                &store,
                &catalog,
                prefix,
                Duration::from_secs(config.management.gc_grace_seconds),
                config.management.gc_keep_generations,
            )
            .await
            {
                Ok(_) => scanned += 1,
                Err(error) => {
                    warn!(index = %prefix, %error, "text index GC sweep failed");
                }
            }
        }
    }
    for prefix in dropped_prefixes {
        // The partition is already gone, so a query can no longer resolve
        // this shard.  Wait for readers that still hold a lease, then release
        // the prefix for a future partition with the same description.
        lakesoul_io::index::cache::invalidate(IndexKind::Text, &prefix).await;
        match crate::index::gc::delete_dropped_prefix_objects(&store, &catalog, &prefix)
            .await
        {
            Ok(_) => match catalog.clear_dropped(&prefix).await {
                Ok(_) => scanned += 1,
                Err(error) => {
                    warn!(
                        index = %prefix,
                        %error,
                        "clearing dropped-partition text tombstone failed"
                    );
                }
            },
            Err(error) => {
                warn!(
                    index = %prefix,
                    %error,
                    "reclaiming dropped-partition text objects failed"
                );
            }
        }
    }
    Ok(scanned)
}

/// Read-only health snapshot of one configured text target.
///
/// The maintenance worker records a target as complete only after this check
/// reports that every active shard is covered by a commit with the current
/// analyzer header and (for CDC tables) a CDC coverage proof: either one
/// CDC-visible snapshot split or a base snapshot plus mutation-backed deltas.
/// A partition with no active files is healthy: the empty shard is covered by
/// construction rather than by a stale commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextTargetHealth {
    /// The table still declares the requested text column.
    pub configured: bool,
    /// The requested partition still exists.
    pub partition_present: bool,
    /// Whether the target names a concrete partition that must exist.  The
    /// empty partition description of a table that has not committed yet is
    /// virtual and is healthy while it has no active shards.
    pub partition_expected: bool,
    /// Shards derived from the partition's current active files.
    pub active_shards: usize,
    /// Shards that still need a catch-up/rebuild build.
    pub pending_shards: usize,
    /// Active files belonging to those pending shards.
    pub pending_files: usize,
}

impl TextTargetHealth {
    /// Whether the target's proven state matches the current active files and
    /// analyzer configuration.  An absent concrete partition is not "caught
    /// up"; only the empty initial target (`partition_desc` with no partition,
    /// represented by `partition_expected = false`) may be healthy without a
    /// partition row.
    pub fn is_caught_up(&self) -> bool {
        self.configured
            && (self.partition_present || !self.partition_expected)
            && self.pending_shards == 0
    }
}

/// Read-only health check for one deferred text target.
///
/// This mirrors the builder's own pending-shard decision (coverage, CDC proof,
/// and analyzer header identity) without writing an index, so a claim cannot
/// complete on a best-effort build result while files changed concurrently or
/// a shard is still missing.  It performs metadata reads only.
pub async fn text_target_health(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    column: &str,
    partition_desc: &str,
) -> Result<TextTargetHealth> {
    text_target_health_with_options(
        client,
        table_info,
        column,
        partition_desc,
        &SecretMap::default(),
    )
    .await
}

/// [`text_target_health`] with the object-store options of the maintenance
/// worker, so a chain-backed CDC shard can be checked for sidecar presence and
/// loadability as part of the read-only health gate.  Without the options a
/// local table works via the empty default map; an S3 table needs the
/// server's `fs.s3a.*` settings to read the same store the builder writes.
pub async fn text_target_health_with_options(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    column: &str,
    partition_desc: &str,
    object_store_options: &SecretMap,
) -> Result<TextTargetHealth> {
    let text_configs =
        crate::text_index::parse_text_index_from_table_properties(&table_info.properties)
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    let Some(config) = text_configs.iter().find(|config| config.column == column) else {
        return Ok(TextTargetHealth {
            configured: false,
            partition_present: false,
            partition_expected: false,
            active_shards: 0,
            pending_shards: 0,
            pending_files: 0,
        });
    };
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .map_err(|error| DataFusionError::External(error.into()))?;
    let Some(partition) = partitions
        .iter()
        .find(|partition| partition.partition_desc == partition_desc)
    else {
        return Ok(TextTargetHealth {
            configured: true,
            partition_present: false,
            partition_expected: !partition_desc.is_empty(),
            active_shards: 0,
            pending_shards: 0,
            pending_files: 0,
        });
    };
    let all_files = client
        .get_data_files_of_single_partition(partition)
        .await
        .map_err(|error| DataFusionError::External(error.into()))?;
    let active_shards =
        group_files_by_shard(&all_files, IndexKind::Text, &config.column).len();
    if all_files.is_empty() {
        return Ok(TextTargetHealth {
            configured: true,
            partition_present: true,
            partition_expected: true,
            active_shards: 0,
            pending_shards: 0,
            pending_files: 0,
        });
    }
    let cdc_column =
        crate::text_index::cdc_column_from_table_properties(&table_info.properties);
    let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
    let pending = pending_for_text_column(
        &catalog,
        &all_files,
        config,
        cdc_column.as_deref(),
        object_store_options,
    )
    .await;
    let pending_files = pending.values().map(|(files, _)| files.len()).sum();
    Ok(TextTargetHealth {
        configured: true,
        partition_present: true,
        partition_expected: true,
        active_shards,
        pending_shards: pending.len(),
        pending_files,
    })
}

/// Pending text-index shards for deferred maintenance.
///
/// A shard is pending for its uncovered active files when its commit is a
/// sound base: one exact-cover snapshot, a clean append-only chain, or a base
/// plus mutation-backed delta splits covering the commit's own file set.  CDC
/// and non-CDC overlapping plain upserts share the mutation-backed shape.  A
/// legacy or structurally unusable commit returns the full active file set so
/// the builder performs a full rebuild.  Non-CDC shards only repair a dirty or
/// overlapping base proactively in `auto` mode, while CDC shards must always
/// repair the proof; an incomplete or malformed build-group layout is repaired
/// in every mode because every query path rejects it.  A commit whose analyzer
/// header differs from the current configuration is pending as a full shard
/// rebuild even when every active file is already covered.
///
/// Even a fully covered mutation-backed shard is pending when its mutation
/// chain cannot be loaded (sidecar missing, truncated, or structurally
/// invalid).  This lets the maintenance worker proactively heal a broken
/// chain on the next pass instead of waiting for a new write or a query to
/// fall back.  The chain is only read for shards that have no uncovered
/// files; a shard with a pending tail is already rebuilt and the builder
/// validates the chain before appending to it.
async fn pending_for_text_column(
    catalog: &lakesoul_metadata::index_catalog::IndexCatalog<TextSplitEntry>,
    all_files: &[String],
    config: &crate::text_index::TextIndexTableConfig,
    cdc_column: Option<&str>,
    object_store_options: &SecretMap,
) -> HashMap<String, (Vec<String>, u64)> {
    let expected = config.to_text_index_config();
    // Read the chain from the same store the builder writes.  Both CDC and
    // non-CDC overlapping deltas carry mutation chains, so the store is
    // needed regardless of the table's CDC mode.  A failure to construct it
    // is logged lazily by the chain check so shards without a chain can
    // still be inspected.
    let store: Option<Arc<dyn ObjectStore>> = if all_files.is_empty() {
        None
    } else {
        match crate::index::store_for_files(&all_files[0], object_store_options) {
            Ok(store) => Some(store),
            Err(error) => {
                warn!(
                    column = %config.column,
                    "failed to open the text index object store; mutation-backed shards will be rebuilt: {error}"
                );
                None
            }
        }
    };
    let auto_rebuild = config.management.rebuild_mode.eq_ignore_ascii_case("auto");
    let mut pending: HashMap<String, (Vec<String>, u64)> = HashMap::new();
    for (prefix, files) in
        group_files_by_shard(all_files, IndexKind::Text, &config.column)
    {
        let missing = match catalog.resolve(&prefix).await {
            Ok(None) => files.clone(),
            Ok(Some(view)) => {
                if !crate::text_index::text_header_matches(&view, &expected) {
                    warn!(
                        index = %prefix,
                        "text index analyzer configuration changed; rebuilding the shard"
                    );
                    files.clone()
                } else {
                    // A truncated or malformed build group can still list every
                    // active file on its remaining parts, so union coverage
                    // alone would misreport it as caught up.  Every query path
                    // rejects such a layout (exact fallback or error), so the
                    // health gate and maintenance must repair it in every
                    // rebuild mode.
                    let layout_valid =
                        lakesoul_text::text_split_groups_valid(&view.segments);
                    if !layout_valid {
                        warn!(
                            index = %prefix,
                            "text index build groups are incomplete or malformed; rebuilding the shard"
                        );
                    }
                    // CDC shards always repair a bad proof.  Non-CDC shards
                    // repair a dirty/overlapping base in auto mode: this heals
                    // legacy overlapping chains and active-file rewrites,
                    // while `rebuild_mode = none` keeps its append-only
                    // contract (a corrupt chain is still healed below because
                    // appending cannot load it).
                    let base_ready = layout_valid
                        && if cdc_column.is_some() {
                            crate::text_index::text_cdc_base_ready(
                                &view, &files, cdc_column,
                            )
                        } else if auto_rebuild {
                            crate::text_index::text_base_ready(&view, &files, None)
                        } else {
                            true
                        };
                    if !base_ready {
                        files.clone()
                    } else {
                        let missing = pending_shard_files(&files, &view.segments);
                        if missing.is_empty() {
                            // A fully covered shard still needs repair when its
                            // mutation chain cannot be loaded: maintenance must
                            // heal the chain proactively rather than leaving
                            // every query to fall back until the next write.
                            // Auto compaction remains write-triggered (the
                            // builder checks drift and stale keys before
                            // appending); a read-only health check must not
                            // report a proven, query-ready shard as pending just
                            // because it is eligible for a future compaction.
                            match load_text_mutation_state(store.as_ref(), &prefix, &view)
                                .await
                            {
                                Ok(_) => missing,
                                Err(error) => {
                                    warn!(
                                        index = %prefix,
                                        "text mutation chain is unusable; rebuilding the shard: {error}"
                                    );
                                    files.clone()
                                }
                            }
                        } else {
                            missing
                        }
                    }
                }
            }
            Err(error) => {
                // An unreadable commit cannot prove coverage.  Treat the whole
                // shard as pending so the builder rebuilds it from active
                // files instead of silently reporting the target caught up.
                warn!(
                    index = %prefix,
                    "failed to resolve text index; rebuilding the shard: {error}"
                );
                files.clone()
            }
        };
        if !missing.is_empty() {
            pending.insert(prefix, (missing, 0));
        }
    }
    pending
}

/// Load the mutation chain named by a text commit at the commit's version.
///
/// A commit without a chain or record reports `Ok(None)`.  A head without
/// records, a commit with records but no head, a missing store, or any
/// structural error is an error so maintenance rebuilds the whole shard from
/// current active files instead of trusting a broken chain.
async fn load_text_mutation_state(
    store: Option<&Arc<dyn ObjectStore>>,
    prefix: &str,
    view: &IndexCommitView<TextSplitEntry>,
) -> std::result::Result<Option<MutationState>, String> {
    let Some(head) = view.mutation_head.as_deref() else {
        return if view.mutation_records == 0 {
            Ok(None)
        } else {
            Err(format!(
                "commit lists {} mutation records without a head",
                view.mutation_records
            ))
        };
    };
    if view.mutation_records == 0 {
        return Err("commit has a mutation head but zero records".to_string());
    }
    let Some(store) = store else {
        return Err("no object store available to load the mutation chain".to_string());
    };
    let istore = IndexStore::new(store.clone(), prefix.trim_end_matches('/').to_string());
    load_state(&istore, Some(head), view.mutation_records, view.version)
        .await
        .map(Some)
        .map_err(|error| {
            debug!(
                index = %prefix,
                "text mutation chain failed validation: {error}"
            );
            format!("text mutation chain failed validation: {error}")
        })
}
