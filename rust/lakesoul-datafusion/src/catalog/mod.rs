// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The [`datafusion::catalog`] implementation for the LakeSoul.

use lakesoul_common::misc::SecretMap;
use std::fmt::Debug;
use std::sync::Arc;
#[cfg(test)]
use std::time::SystemTime;

#[cfg(test)]
use datafusion_common::TableReference;
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_metadata::MetaDataClientRef;
#[cfg(test)]
use lakesoul_metadata_proto::entity::{
    CommitOp, DataCommitInfo, DataFileOp, FileOp, Uuid,
};
use rootcause::report;
use serde::Deserialize;

use crate::Result;
use crate::lakesoul_table::helpers::create_io_config_builder_from_table_info;

pub mod lakesoul_catalog;
pub(crate) mod metadata_cache;
pub use lakesoul_catalog::*;
pub use metadata_cache::invalidate_table;
mod lakesoul_namespace;
pub use lakesoul_namespace::*;
pub mod snapshot;
pub use snapshot::{CatalogSnapshot, CatalogView, DEFAULT_CATALOG_REFRESH_INTERVAL};

/// Deserialize the hash bucket number from the string or number.
fn _deserialize_hash_bucket_num<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrNum {
        String(String),
        Number(isize),
    }

    let opt = Option::deserialize(deserializer)?;
    match opt {
        None => Ok(None),
        Some(StringOrNum::String(s)) => s
            .parse::<isize>()
            .map(|x| Some(x.max(1) as usize))
            .map_err(serde::de::Error::custom),
        Some(StringOrNum::Number(n)) => Ok(Some(n.max(1) as usize)),
    }
}

/// An optional vector-only mode must not make ordinary table metadata unreadable.
/// SQL validates the new option; malformed values from other property writers
/// retain the old unknown-property behavior instead of failing Native decoding.
fn deserialize_vector_index_maintenance<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(value.and_then(|value| value.as_str().map(str::to_owned)))
}

/// The metadata property for the LakeSoul table.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct LakeSoulTableProperty {
    /// The hash bucket number for the LakeSoul table.
    #[serde(
        rename = "hashBucketNum",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub hash_bucket_num: Option<String>,
    /// The partitions for the LakeSoul table.
    #[serde(
        rename = "partitions",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub partitions: Option<String>,
    /// The cdc change column for the LakeSoul table.
    #[serde(
        rename = "lakesoul_cdc_change_column",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cdc_change_column: Option<String>,
    /// Whether use cdc is enabled for the LakeSoul table.
    #[serde(rename = "use_cdc", default, skip_serializing_if = "Option::is_none")]
    pub use_cdc: Option<String>,
    /// Whether the table only accepts appends (`appendOnly`, the Spark/Flink
    /// table property). The PG `WITH (append_only = ...)` option persists it
    /// here so other engines read the same property; enforcement stays with
    /// the engine that performs deletes or updates.
    #[serde(
        rename = "appendOnly",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub append_only: Option<String>,
    /// Secondary index maintenance mode.  Automatic text and vector
    /// maintenance is deferred-only: the write path commits data and the
    /// maintenance worker catches pending shards up asynchronously.  `off`
    /// opts a table out; the default and `deferred` both mean deferred
    /// automatic maintenance.
    #[serde(
        rename = "index_maintenance",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub index_maintenance: Option<String>,
    /// Vector-only postcommit mode. Unlike `index_maintenance`, deferring this
    /// derived work does not defer Text index maintenance.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_vector_index_maintenance"
    )]
    pub vector_index_maintenance: Option<String>,
    /// Opt-in typed policy for source-verified vector maintenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_maintenance: Option<serde_json::Value>,
    /// Vector index configurations (JSON array of
    /// [`VectorIndexTableConfig`](crate::vector_index::VectorIndexTableConfig)
    /// entries), matching the Python SDK's `vector_index_columns` property.
    #[serde(
        rename = "vector_index_columns",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub vector_index_columns: Option<String>,
    /// Whether the declared vector index is usable.  A deferred declaration
    /// starts unavailable until the background runner has built its shards;
    /// the planner then keeps the exact distance sort instead of requesting
    /// index-only ordering.
    #[serde(
        rename = "vector_index_available",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub vector_index_available: Option<bool>,
    /// Text index configurations (JSON array of
    /// [`TextIndexTableConfig`](crate::text_index::TextIndexTableConfig)
    /// entries), matching the Python SDK's `text_index_columns` property.
    #[serde(
        rename = "text_index_columns",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub text_index_columns: Option<String>,
    /// Vortex write layout for the columns declared in `vector_index_columns`:
    /// rows per row block (write option `vortex_row_block_size`). Unset uses
    /// 1024 for vector columns; other columns keep the Vortex default 8192.
    #[serde(
        rename = "vortex_row_block_size",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub vortex_row_block_size: Option<String>,
    /// Vortex write layout for the columns declared in `vector_index_columns`:
    /// target uncompressed bytes per data block (write option
    /// `vortex_data_block_target_bytes`). Unset uses 128 KiB for vector
    /// columns; other columns keep the Vortex default 1 MiB.
    #[serde(
        rename = "vortex_data_block_target_bytes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub vortex_data_block_target_bytes: Option<String>,
    /// File format used for writes: `"parquet"`, `"vortex"` or
    /// `"vortex-compact"` (same `file_format` option as the Spark/Flink
    /// connectors). Unset means `vortex-compact`, the connectors' default.
    #[serde(
        rename = "file_format",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub file_format: Option<String>,
    /// Marks a table as internal to the IVM pipeline. Internal tables are not
    /// meant to be read or written by user SQL and may carry a bucket layout
    /// that differs from the merge key.
    #[serde(
        rename = "lakesoul.ivm.internal",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub ivm_internal: Option<String>,
    /// Bucket columns for an IVM internal table when they differ from the merge
    /// key. They must be a prefix of the primary keys. Only honoured when
    /// `lakesoul.ivm.internal` is `"true"`.
    #[serde(
        rename = "lakesoul.ivm.bucket_columns",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub ivm_bucket_columns: Option<String>,
    /// Table comment, shared with Spark/Flink under the `comment` property.
    /// Column comments live in the Arrow field metadata (`spark_comment`)
    /// instead.
    #[serde(rename = "comment", default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

/// Resolve the file format declared by a table's properties
/// (`file_format`, the Spark/Flink-compatible option).
///
/// An unset property means [`PhysicalFormat::default`] (`vortex-compact`),
/// the default the Spark (`native.io.physical_format`), Flink
/// (`file_format`) and Python (`format=`) writers use as well, so a table
/// created without the option is written the same way from every engine.
pub(crate) fn table_file_format(properties_json: &str) -> Result<PhysicalFormat> {
    let properties: LakeSoulTableProperty = serde_json::from_str(properties_json)?;
    match properties.file_format {
        Some(ref format) => Ok(format.parse()?),
        None => Ok(PhysicalFormat::default()),
    }
}

/// Create a [`LakeSoulIOConfigBuilder`] from LakeSoul metadata, according to the table name, fetch files, namespace, options, and object store options.
pub async fn create_io_config_builder(
    client: MetaDataClientRef,
    table_name: Option<&str>,
    fetch_files: bool,
    namespace: &str,
    options: SecretMap,
    object_store_options: SecretMap,
) -> Result<LakeSoulIOConfigBuilder> {
    if let Some(table_name) = table_name {
        let table_info = client
            .get_table_info_by_table_name(table_name, namespace)
            .await?;
        if let Some(table_info) = table_info {
            let data_files = if fetch_files {
                client
                    .get_data_files_by_table_name(table_name, namespace)
                    .await?
            } else {
                vec![]
            };
            create_io_config_builder_from_table_info(
                Arc::new(table_info),
                options,
                object_store_options,
            )
            .map(|builder| builder.with_files(data_files))
        } else {
            Err(report!("Table `{}` not found", table_name))
        }
    } else {
        Ok(LakeSoulIOConfigBuilder::new())
    }
}

/// Parse the range and hash partitions from the defined partitions string.
pub(crate) fn parse_table_info_partitions(
    partitions: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    let (range_keys, hash_keys) = partitions.split_at(
        partitions
            .find(';')
            .ok_or(report!("wrong partition format"))?,
    );
    let hash_keys = &hash_keys[1..];
    Ok((
        range_keys
            .split(',')
            .collect::<Vec<&str>>()
            .iter()
            .filter_map(|str| {
                if str.is_empty() {
                    None
                } else {
                    Some(str.to_string())
                }
            })
            .collect::<Vec<String>>(),
        hash_keys
            .split(',')
            .collect::<Vec<&str>>()
            .iter()
            .filter_map(|str| {
                if str.is_empty() {
                    None
                } else {
                    Some(str.to_string())
                }
            })
            .collect::<Vec<String>>(),
    ))
}

pub(crate) fn format_table_info_partitions(
    range_keys: &[String],
    hash_keys: &[String],
) -> String {
    format!("{};{}", range_keys.join(","), hash_keys.join(","))
}

/// Commit the data files to the LakeSoul metadata and return the commit id.
///
/// The timestamp is milliseconds since the epoch, like `partition_info`,
/// `commit_data_files` and the JVM writers (`System.currentTimeMillis`).
#[cfg(test)]
pub(crate) async fn commit_data(
    client: MetaDataClientRef,
    table_name: &str,
    partition_desc: String,
    files: &[String],
) -> Result<String> {
    let table_ref = TableReference::from(table_name);
    let table_name_id = client
        .get_table_name_id_by_table_name(
            table_ref.table(),
            table_ref.schema().unwrap_or("default"),
        )
        .await?
        .ok_or(report!("table not found"))?;
    let commit_id = {
        let (high, low) = uuid::Uuid::new_v4().as_u64_pair();
        Uuid { high, low }
    };
    let commit_id_string =
        uuid::Uuid::from_u64_pair(commit_id.high, commit_id.low).to_string();
    client
        .commit_data_commit_info(DataCommitInfo {
            table_id: table_name_id.table_id,
            partition_desc,
            pinned: false,
            file_ops: files
                .iter()
                .map(|file| DataFileOp {
                    file_op: FileOp::Add as i32,
                    path: file.clone(),
                    ..Default::default()
                })
                .collect(),
            commit_op: CommitOp::AppendCommit as i32,
            timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)?
                .as_millis() as i64,
            commit_id: Some(commit_id),
            committed: false,
            domain: "public".to_string(),
        })
        .await?;
    Ok(commit_id_string)
}
