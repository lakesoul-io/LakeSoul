// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Shared data-file read path for index builders.
//!
//! Index builds read the shard's data files through [`LakeSoulReader`], so
//! they see exactly the rows a query would see (merge-on-read, CDC, ...).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema};
use futures::Stream;

use crate::config::{LakeSoulIOConfigBuilder, OPTION_KEY_CDC_COLUMN};
use crate::reader::LakeSoulReader;
use crate::session::LakeSoulIOSession;

/// Parent directory of the first file, URL scheme preserved.
///
/// All files of a shard share the same partition directory, so the first
/// file determines the reader prefix.
pub fn table_prefix(file_paths: &[String]) -> String {
    file_paths
        .first()
        .and_then(|url| {
            let (scheme, rest) = if let Some(rest) = url.strip_prefix("file://") {
                ("file://", rest)
            } else if let Some(rest) = url.strip_prefix("s3://") {
                ("s3://", rest)
            } else if let Some(rest) = url.strip_prefix("s3a://") {
                ("s3a://", rest)
            } else {
                ("", url.as_str())
            };
            std::path::Path::new(rest.trim_end_matches('/'))
                .parent()?
                .to_str()
                .map(|s| format!("{scheme}{s}"))
        })
        .unwrap_or_default()
}

/// Reader config for a shard, with the object-store options passed through.
///
/// The simplified keys used by `create_object_store` (access_key_id,
/// endpoint, ...) are harmless here — the reader only acts on the
/// `fs.s3a.*` keys it recognises.
pub fn shard_reader_config_builder(
    file_paths: &[String],
    pk_columns: &[String],
    object_store_options: &HashMap<String, String>,
    default_fs: Option<&str>,
) -> LakeSoulIOConfigBuilder {
    let mut config_builder = LakeSoulIOConfigBuilder::new()
        .with_files(file_paths.to_vec())
        .with_prefix(table_prefix(file_paths))
        .with_primary_keys(pk_columns.to_vec());

    for (key, value) in object_store_options {
        if key != "type" {
            config_builder =
                config_builder.with_object_store_option(key.clone(), value.clone());
        }
    }
    if let Some(default_fs) = default_fs {
        config_builder = config_builder
            .with_object_store_option("fs.defaultFS".to_string(), default_fs.to_string());
    }

    config_builder
}

/// Append the CDC change column to the reader projection when it is not
/// already supplied as a primary-key or projected column.
///
/// The reader always emits primary keys first and projection columns after;
/// appending the CDC column last keeps the existing PK/vector column order
/// untouched while guaranteeing the caller can inspect every change row.
fn cdc_projection(
    pk_columns: &[String],
    projection: &[String],
    cdc_column: Option<&str>,
) -> Vec<String> {
    let mut effective = projection.to_vec();
    if let Some(column) = cdc_column
        && !pk_columns.iter().any(|pk| pk == column)
        && !effective.iter().any(|projected| projected == column)
    {
        effective.push(column.to_owned());
    }
    effective
}

/// Reject a CDC change column the index builder cannot inspect before the
/// reader starts, so callers get a clear schema error rather than a native
/// predicate failure.
fn validate_cdc_column(file_schema: &Schema, cdc_column: &str) -> crate::Result<()> {
    let field = file_schema.field_with_name(cdc_column).map_err(|error| {
        rootcause::report!(
            "CDC column '{}' not found in data file schema: {}",
            cdc_column,
            error
        )
    })?;
    match field.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(()),
        other => Err(rootcause::report!(
            "CDC column '{}' has unsupported type {:?}; expected Utf8, LargeUtf8 or Utf8View",
            cdc_column,
            other
        )),
    }
}

/// Declare the CDC change column as `Utf8` in the reader target schema when
/// native delete filtering is enabled.
///
/// The native merge-on-read predicate compares the change column against a
/// `Utf8` literal without analyzer type coercion.  `Vortex` infers text
/// columns as `Utf8View`, and CDC columns may also be `LargeUtf8`; declaring
/// the target column as `Utf8` lets the reader cast the file column so the
/// native predicate matches it.  Delta reads keep the file's own type because
/// they do not configure the native predicate.
fn normalize_cdc_field(
    fields: &mut [arrow_schema::Field],
    cdc_column: Option<&str>,
    filter_deletes: bool,
) {
    let Some(column) = cdc_column else {
        return;
    };
    if !filter_deletes {
        return;
    }
    for field in fields {
        if field.name() == column && field.data_type() != &DataType::Utf8 {
            *field = field.clone().with_data_type(DataType::Utf8);
        }
    }
}

/// Configure the native merge-on-read CDC predicate when the caller wants
/// delete tombstones dropped after the merge.
fn with_cdc_filter(
    config: LakeSoulIOConfigBuilder,
    cdc_column: Option<&str>,
    filter_deletes: bool,
) -> LakeSoulIOConfigBuilder {
    match cdc_column {
        Some(column) if filter_deletes && !column.is_empty() => {
            config.with_option(OPTION_KEY_CDC_COLUMN, column)
        }
        _ => config,
    }
}

/// Read the primary-key columns plus the projected columns of every row of
/// the shard's data files.
///
/// The schema is inferred through LakeSoul's format registry so Parquet,
/// Vortex, and remote object stores all use the same schema path as the
/// actual reader.  Empty row groups are skipped.
pub async fn read_shard_batches(
    file_paths: &[String],
    pk_columns: &[String],
    projection: &[String],
    object_store_options: &HashMap<String, String>,
    default_fs: Option<&str>,
) -> crate::Result<Vec<RecordBatch>> {
    read_shard_batches_with_cdc(
        file_paths,
        pk_columns,
        projection,
        object_store_options,
        default_fs,
        None,
        false,
    )
    .await
}

/// CDC-aware variant of [`read_shard_batches`].
///
/// When `cdc_column` is set, the column is appended to the projection (unless
/// it is already a primary-key or projected column) so callers can inspect
/// change rows.  With `filter_deletes` set, the reader is configured with
/// [`OPTION_KEY_CDC_COLUMN`], so merge-on-read drops `delete` tombstones
/// after the merge.  Pass `false` to keep tombstone rows visible — the vector
/// builder needs their primary keys to record mutations.
pub async fn read_shard_batches_with_cdc(
    file_paths: &[String],
    pk_columns: &[String],
    projection: &[String],
    object_store_options: &HashMap<String, String>,
    default_fs: Option<&str>,
    cdc_column: Option<String>,
    filter_deletes: bool,
) -> crate::Result<Vec<RecordBatch>> {
    let mut results = Vec::new();
    if file_paths.is_empty() {
        return Ok(results);
    }

    let cdc_column = cdc_column.filter(|column| !column.is_empty());
    // Infer through LakeSoul's format registry so Parquet, Vortex, and remote
    // object stores all use the same schema path as the actual reader.
    let inference_config = shard_reader_config_builder(
        file_paths,
        pk_columns,
        object_store_options,
        default_fs,
    )
    .set_inferring_schema(true)
    .build();
    let inference_session =
        LakeSoulIOSession::try_new(inference_config).map_err(|e| {
            rootcause::report!("failed to create schema inference session: {}", e)
        })?;
    let inferred_schema = inference_session
        .get_table_schema()
        .await
        .map_err(|e| rootcause::report!("failed to infer data file schema: {}", e))?;
    let file_schema = inferred_schema.file_schema();
    if let Some(cdc) = cdc_column.as_deref() {
        validate_cdc_column(file_schema, cdc)?;
    }
    let projection = cdc_projection(pk_columns, projection, cdc_column.as_deref());
    let mut fields = Vec::with_capacity(projection.len() + pk_columns.len());
    for column in pk_columns {
        fields.push(
            file_schema
                .field_with_name(column)
                .map_err(|e| {
                    rootcause::report!("PK column '{}' not found: {}", column, e)
                })?
                .clone(),
        );
    }
    for column in &projection {
        fields.push(
            file_schema
                .field_with_name(column)
                .map_err(|e| {
                    rootcause::report!("index column '{}' not found: {}", column, e)
                })?
                .clone(),
        );
    }
    normalize_cdc_field(&mut fields, cdc_column.as_deref(), filter_deletes);
    let schema = Arc::new(Schema::new(fields));

    let io_config = with_cdc_filter(
        shard_reader_config_builder(
            file_paths,
            pk_columns,
            object_store_options,
            default_fs,
        )
        .with_schema(schema),
        cdc_column.as_deref(),
        filter_deletes,
    )
    .build();
    let mut reader = crate::reader::LakeSoulReader::new(io_config)
        .map_err(|e| rootcause::report!("failed to create reader: {}", e))?;
    reader
        .start()
        .await
        .map_err(|e| rootcause::report!("failed to start reader: {}", e))?;

    while let Some(batch_result) = reader.next_rb().await {
        let batch = batch_result.map_err(|e| rootcause::report!("read error: {}", e))?;
        if batch.num_rows() == 0 {
            continue;
        }
        results.push(batch);
    }

    Ok(results)
}

/// Stream the merged visible rows of one shard.
///
/// The regular [`read_shard_batches`] materialises every batch before the
/// vector builder can consume it.  This variant keeps the same schema
/// inference and merge-on-read reader but returns a bounded stream, so the
/// builder can run its reservoir pass without holding the full shard.
pub fn stream_shard_batches(
    file_paths: Vec<String>,
    pk_columns: Vec<String>,
    projection: Vec<String>,
    object_store_options: std::collections::HashMap<String, String>,
    default_fs: Option<String>,
) -> impl Stream<Item = crate::Result<RecordBatch>> {
    stream_shard_batches_with_cdc(
        file_paths,
        pk_columns,
        projection,
        object_store_options,
        default_fs,
        None,
        false,
    )
}

/// CDC-aware variant of [`stream_shard_batches`].
///
/// The CDC column and `filter_deletes` behave as in
/// [`read_shard_batches_with_cdc`].
pub fn stream_shard_batches_with_cdc(
    file_paths: Vec<String>,
    pk_columns: Vec<String>,
    projection: Vec<String>,
    object_store_options: std::collections::HashMap<String, String>,
    default_fs: Option<String>,
    cdc_column: Option<String>,
    filter_deletes: bool,
) -> impl Stream<Item = crate::Result<RecordBatch>> {
    async_stream::try_stream! {
        if file_paths.is_empty() {
            return;
        }
        let cdc_column = cdc_column.filter(|column| !column.is_empty());
        let inference_config = shard_reader_config_builder(
            &file_paths,
            &pk_columns,
            &object_store_options,
            default_fs.as_deref(),
        )
        .set_inferring_schema(true)
        .build();
        let inference_session =
            LakeSoulIOSession::try_new(inference_config).map_err(|e| {
                rootcause::report!("failed to create schema inference session: {}", e)
            })?;
        let inferred_schema = inference_session
            .get_table_schema()
            .await
            .map_err(|e| rootcause::report!("failed to infer data file schema: {}", e))?;
        let file_schema = inferred_schema.file_schema();
        if let Some(cdc) = cdc_column.as_deref() {
            validate_cdc_column(file_schema, cdc)?;
        }
        let projection = cdc_projection(&pk_columns, &projection, cdc_column.as_deref());
        let mut fields = Vec::with_capacity(projection.len() + pk_columns.len());
        for column in &pk_columns {
            fields.push(
                file_schema
                    .field_with_name(column)
                    .map_err(|e| {
                        rootcause::report!("PK column '{}' not found: {}", column, e)
                    })?
                    .clone(),
            );
        }
        for column in &projection {
            fields.push(
                file_schema
                    .field_with_name(column)
                    .map_err(|e| {
                        rootcause::report!("index column '{}' not found: {}", column, e)
                    })?
                    .clone(),
            );
        }
        normalize_cdc_field(&mut fields, cdc_column.as_deref(), filter_deletes);
        let schema = Arc::new(Schema::new(fields));
        let io_config = with_cdc_filter(
            shard_reader_config_builder(
                &file_paths,
                &pk_columns,
                &object_store_options,
                default_fs.as_deref(),
            )
            .with_schema(schema),
            cdc_column.as_deref(),
            filter_deletes,
        )
        .build();
        let mut reader = LakeSoulReader::new(io_config)
            .map_err(|e| rootcause::report!("failed to create reader: {}", e))?;
        reader
            .start()
            .await
            .map_err(|e| rootcause::report!("failed to start reader: {}", e))?;
        while let Some(batch_result) = reader.next_rb().await {
            let batch = batch_result.map_err(|e| rootcause::report!("read error: {}", e))?;
            if batch.num_rows() > 0 {
                yield batch;
            }
        }
    }
}
