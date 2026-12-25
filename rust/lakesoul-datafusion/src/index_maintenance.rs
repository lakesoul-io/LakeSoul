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
use lakesoul_metadata_proto::entity::TableInfo;
use lakesoul_text::TextSplitEntry;
use rootcause::compat::boxed_error::IntoBoxedError;
use tracing::{debug, warn};

use crate::index::build::group_files_by_shard;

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
        build_pending_indices_for_table_selected(client, table_info, object_store_options)
            .await
    });
    future
}

/// Whether the table's `index_maintenance` property explicitly opts out of
/// automatic maintenance.  `off` is the only opt-out; a missing property and
/// `deferred` both take the deferred automatic path.  Explicit maintenance
/// entry points (for example an explicit `CREATE INDEX` rebuild) do not call
/// this check, so `off` only disables automatic catch-up.
fn automatic_text_maintenance_disabled(table_info: &TableInfo) -> bool {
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
    build_pending_indices_for_table_selected(client, table_info, SecretMap::default())
}

/// Unified background maintenance: catch up only text indexes with the
/// caller's object-store options. Vector indexes belong exclusively to the
/// verified/CDC-aware vector executor.
pub fn build_pending_text_indices_for_table_with_options(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'static, Result<usize>> {
    build_pending_indices_for_table_selected(client, table_info, object_store_options)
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
        )
        .await
    });
    future
}

fn build_pending_indices_for_table_selected(
    client: MetaDataClientRef,
    table_info: TableInfo,
    object_store_options: SecretMap,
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
) -> Result<usize> {
    let table_name = table_info.table_name.clone();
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
        let pending =
            pending_for_text_column(&catalog, &all_files, config, cdc_column.as_deref())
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
        built += crate::text_index::auto_build_text_index(
            std::slice::from_ref(config),
            std::slice::from_ref(&pk_column),
            &object_store_options,
            &pending,
            Some(&all_files),
            cdc_column.as_deref(),
            &catalog,
        )
        .await
        .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    }

    Ok(built)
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
    /// Shards derived from the partition's current active files.
    pub active_shards: usize,
    /// Shards that still need a catch-up/rebuild build.
    pub pending_shards: usize,
    /// Active files belonging to those pending shards.
    pub pending_files: usize,
}

impl TextTargetHealth {
    /// Whether the target's proven state matches the current active files and
    /// analyzer configuration.  A removed target/partition is not "caught up"
    /// and must be handled before any completion is recorded.
    pub fn is_caught_up(&self) -> bool {
        self.configured && (!self.partition_present || self.pending_shards == 0)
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
    let text_configs =
        crate::text_index::parse_text_index_from_table_properties(&table_info.properties)
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
    let Some(config) = text_configs.iter().find(|config| config.column == column) else {
        return Ok(TextTargetHealth {
            configured: false,
            partition_present: false,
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
            active_shards: 0,
            pending_shards: 0,
            pending_files: 0,
        });
    }
    let cdc_column =
        crate::text_index::cdc_column_from_table_properties(&table_info.properties);
    let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
    let pending =
        pending_for_text_column(&catalog, &all_files, config, cdc_column.as_deref())
            .await;
    let pending_files = pending.values().map(|(files, _)| files.len()).sum();
    Ok(TextTargetHealth {
        configured: true,
        partition_present: true,
        active_shards,
        pending_shards: pending.len(),
        pending_files,
    })
}

/// Pending text-index shards for deferred maintenance.
///
/// Non-CDC shards are pending when any active file is not covered.  A CDC
/// shard is pending for its uncovered active files when its commit is a sound
/// base: one CDC-visible snapshot, or a base plus mutation-backed delta splits
/// covering the commit's own file set.  A legacy or structurally unusable CDC
/// commit returns the full active file set so the builder performs a full
/// rebuild.  A commit whose analyzer header differs from the current
/// configuration is pending as a full shard rebuild even when every active
/// file is already covered.
async fn pending_for_text_column(
    catalog: &lakesoul_metadata::index_catalog::IndexCatalog<TextSplitEntry>,
    all_files: &[String],
    config: &crate::text_index::TextIndexTableConfig,
    cdc_column: Option<&str>,
) -> HashMap<String, (Vec<String>, u64)> {
    let expected = config.to_text_index_config();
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
                } else if cdc_column.is_some() {
                    if crate::text_index::text_cdc_base_ready(&view, &files, cdc_column) {
                        pending_shard_files(&files, &view.segments)
                    } else {
                        files.clone()
                    }
                } else {
                    pending_shard_files(&files, &view.segments)
                }
            }
            Err(error) => {
                warn!(index = %prefix, "failed to resolve text index: {error}");
                continue;
            }
        };
        if !missing.is_empty() {
            pending.insert(prefix, (missing, 0));
        }
    }
    pending
}
