// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Out-of-band (deferred) **text** secondary-index maintenance.
//!
//! When [`crate::set_defer_index_maintenance`] is enabled, writes only commit
//! their data files.  This module finds the text shards whose active data files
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
    build_pending_indices_for_table_selected(client, table_info, object_store_options)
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
        build_pending_indices_for_table_impl(client, table_info, object_store_options)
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
) -> Result<usize> {
    let table_name = table_info.table_name.clone();
    let text_configs =
        crate::text_index::parse_text_index_from_table_properties(&table_info.properties)
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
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

    let all_files = client
        .get_data_files_by_table_id(&table_info.table_id)
        .await
        .map_err(|error| DataFusionError::External(error.into()))?;
    if all_files.is_empty() {
        debug!(table_name, "deferred index maintenance: no active files");
        return Ok(0);
    }
    debug!(
        table_name,
        files = all_files.len(),
        text_configs = text_configs.len(),
        pk = %pk_column,
        "deferred text index maintenance scan"
    );

    let cdc_column =
        crate::text_index::cdc_column_from_table_properties(&table_info.properties);
    let mut built = 0usize;
    for config in &text_configs {
        let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
        let pending = pending_for_text_column(
            &catalog,
            &all_files,
            &config.column,
            cdc_column.as_deref(),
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

/// Pending text-index shards for deferred maintenance.
///
/// Non-CDC shards are pending when any active file is not covered. CDC
/// shards additionally require the existing commit to be a single split that
/// covers every active file and was built from CDC-visible rows; legacy or
/// delta-split commits are rebuilt from the full active file set.
async fn pending_for_text_column(
    catalog: &lakesoul_metadata::index_catalog::IndexCatalog<TextSplitEntry>,
    all_files: &[String],
    column: &str,
    cdc_column: Option<&str>,
) -> HashMap<String, (Vec<String>, u64)> {
    let mut pending: HashMap<String, (Vec<String>, u64)> = HashMap::new();
    for (prefix, files) in group_files_by_shard(all_files, IndexKind::Text, column) {
        let missing = match catalog.resolve(&prefix).await {
            Ok(None) => files.clone(),
            Ok(Some(view)) => {
                if cdc_column.is_some() {
                    let proven = view.mutation_head.is_none()
                        && view.mutation_records == 0
                        && view.segments.len() == 1
                        && view.segments[0].covers_exactly_for(&files, cdc_column);
                    if proven { Vec::new() } else { files.clone() }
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
