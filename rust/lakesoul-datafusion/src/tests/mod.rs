// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use std::{env, sync::Arc};

use arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use lakesoul_common::ser::arrow_java::schema_to_metadata_parts;
use lakesoul_metadata_proto::entity::TableInfo;
use rootcause::report;

use crate::{
    Result,
    catalog::{LakeSoulTableProperty, format_table_info_partitions},
};

#[cfg(test)]
use lakesoul_io::config::{
    LakeSoulIOConfig, LakeSoulIOConfigBuilder, OPTION_KEY_CDC_COLUMN,
    OPTION_KEY_STABLE_SORT,
};
#[cfg(test)]
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_metadata::MetaDataClient;
#[cfg(test)]
use lakesoul_metadata::MetaDataClientRef;

#[cfg(test)]
mod hash_tests;
#[cfg(test)]
mod insert_tests;
#[cfg(test)]
mod native_batch_tests;
#[cfg(test)]
mod pk_locator_tests;
#[cfg(test)]
mod text_maint_parallel_tests;
#[cfg(test)]
mod text_search_tests;
#[cfg(test)]
mod upsert_tests;
#[cfg(test)]
mod vector_batch_distributed;
#[cfg(test)]
mod vector_search_tests;
// mod compaction_tests;
// mod streaming_tests;
#[cfg(feature = "ci")]
mod integration_tests;

#[cfg(feature = "ci")]
mod benchmarks;

#[cfg(test)]
mod admission_tests;
#[cfg(test)]
mod catalog_tests;
#[cfg(test)]
pub(crate) mod distributed_tests;
#[cfg(test)]
mod distributed_write_tests;
#[cfg(test)]
mod lazy_scan_tests;
#[cfg(test)]
mod merge_scheduling_tests;
#[cfg(test)]
mod mor_filter_tests;
#[cfg(test)]
mod mor_nullability_tests;
#[cfg(test)]
mod planner_review_regressions;
#[cfg(test)]
mod session_factory_tests;
#[cfg(test)]
mod sql_upsert_tests;
#[cfg(test)]
mod update_concurrency_tests;
#[cfg(test)]
mod vortex_catalog_tests;

// in cargo test, this executed only once
#[ctor::ctor]
fn init() {
    // Allow an isolated test runner to keep its cache separate from other jobs.
    let cache_path = env::var_os("LAKESOUL_CACHE_PATH")
        .unwrap_or_else(|| "/tmp/lakesoul-datafusion-test-cache".into());
    // Cache configuration is a process-wide lazy value. Individual tests set
    // LAKESOUL_CACHE before their first query, but another test may initialize
    // the config first; pin the shared cache root and page-cache settings here.
    unsafe {
        std::env::set_var("LAKESOUL_CACHE", "1");
        std::env::set_var("LAKESOUL_CACHE_PATH", cache_path);
        std::env::set_var("LAKESOUL_CACHE_SIZE", "4GiB");
        std::env::set_var("LAKESOUL_VECTOR_BLOCK_ROWS", "256");
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let client = Arc::new(MetaDataClient::from_env().await.unwrap());
            client.meta_cleanup().await.unwrap();
            debug!("clean metadata");
        })
}

#[track_caller]
fn assert_batches_eq(table_name: &str, expected: &[&str], results: &[RecordBatch]) {
    // let expected_lines: Vec<String> =
    //         expected.iter().map(|&s| s.into()).collect();
    let (schema, remain) = expected.split_at(3);
    let (expected, end) = remain.split_at(remain.len() - 1);
    let mut expected = Vec::from(expected);

    expected.sort();

    let expected_lines = [schema, &expected, end].concat();

    let formatted = datafusion::arrow::util::pretty::pretty_format_batches(results)
        .unwrap()
        .to_string();

    let actual_lines: Vec<&str> = formatted.trim().lines().collect();
    let (schema, remain) = actual_lines.split_at(3);
    let (result, end) = remain.split_at(remain.len() - 1);
    let mut result = Vec::from(result);

    result.sort();

    let result = [schema, &result, end].concat();

    assert_eq!(
        expected_lines, result,
        "\n\n{}\n\nexpected:\n\n{:#?}\nactual:\n\n{:#?}\n\n",
        table_name, expected_lines, result
    );
}

/// Like [`assert_batches_eq`], but compares the result rows in their original
/// output order instead of sorting them first: a query whose `ORDER BY` is a
/// total order must return exactly the expected sequence.
#[track_caller]
fn assert_batches_eq_ordered(
    table_name: &str,
    expected: &[&str],
    results: &[RecordBatch],
) {
    let formatted = datafusion::arrow::util::pretty::pretty_format_batches(results)
        .unwrap()
        .to_string();
    let actual: Vec<&str> = formatted.trim().lines().collect();
    assert_eq!(
        expected,
        &actual[..],
        "\n\n{table_name}\n\nexpected:\n\n{expected:#?}\nactual:\n\n{actual:#?}\n\n"
    );
}

/// Register a LakeSoul table in the LakeSoul metadata.
#[allow(dead_code)]
#[cfg(test)]
pub(crate) async fn create_table(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
) -> Result<()> {
    create_table_inner(client, table_name, config, None, None, None, None, None).await
}

/// Create a LakeSoul table pinned to a physical format through the
/// `file_format` table property (the Spark/Flink-compatible option).
///
/// Unpinned tables follow [`PhysicalFormat::default`], so a test that means to
/// exercise one physical format has to say so.
#[allow(dead_code)] // used for test
pub(crate) async fn create_table_with_file_format(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    file_format: PhysicalFormat,
) -> Result<()> {
    create_table_inner(
        client,
        table_name,
        config,
        None,
        None,
        None,
        Some(file_format),
        None,
    )
    .await
}

/// Create a LakeSoul table that declares vector indexes through the
/// `vector_index_columns` table property. Writes commit data only; use the
/// deferred maintenance entry point explicitly when a test needs a published
/// vector index.
///
/// The configuration is validated against the table schema and primary
/// keys *before* any metadata is created. An optional maintenance mode is
/// persisted for the deferred worker; writes never build index shards.
#[allow(dead_code)] // used for test
pub(crate) async fn create_table_with_vector_index_mode(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    vector_index_configs: &[crate::vector_index::VectorIndexTableConfig],
    index_maintenance: Option<&str>,
) -> Result<()> {
    crate::vector_index::validate_vector_index_configs(
        vector_index_configs,
        config.target_schema().as_ref(),
        config.primary_keys_slice(),
    )?;
    let vector_index_columns = (!vector_index_configs.is_empty())
        .then(|| crate::vector_index::vector_index_columns_to_json(vector_index_configs));
    create_table_inner(
        client,
        table_name,
        config,
        vector_index_columns,
        None,
        index_maintenance.map(str::to_string),
        None,
        None,
    )
    .await
}

#[allow(dead_code)] // used for test
pub(crate) async fn create_table_with_vector_index(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    vector_index_configs: &[crate::vector_index::VectorIndexTableConfig],
) -> Result<()> {
    crate::vector_index::validate_vector_index_configs(
        vector_index_configs,
        config.target_schema().as_ref(),
        config.primary_keys_slice(),
    )?;
    let vector_index_columns = (!vector_index_configs.is_empty())
        .then(|| crate::vector_index::vector_index_columns_to_json(vector_index_configs));
    create_table_inner(
        client,
        table_name,
        config,
        vector_index_columns,
        None,
        None,
        None,
        None,
    )
    .await
}

/// Catch up every pending text-index shard of a table, as the background
/// maintenance worker does after a deferred write.
///
/// Automatic text maintenance is deferred-only, so a test that expects a
/// published index after `execute_upsert` calls this explicitly.  The return
/// value is the number of shards built.
#[allow(dead_code)] // used for tests
pub(crate) async fn catch_up_text_index(
    client: &MetaDataClientRef,
    table_name: &str,
) -> usize {
    crate::index_maintenance::build_pending_indices(
        std::sync::Arc::clone(client),
        table_name,
        "default",
    )
    .await
    .expect("text index catch-up")
}

/// Create a LakeSoul table that declares text indexes through the
/// `text_index_columns` table property. Automatic maintenance is
/// deferred-only: writers commit data and callers use [`catch_up_text_index`]
/// (or the maintenance worker) to publish the shards.
///
/// The configuration is validated against the table schema and primary
/// keys *before* any metadata is created.
#[allow(dead_code)] // used for test
pub(crate) async fn create_table_with_text_index(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    text_index_configs: &[crate::text_index::TextIndexTableConfig],
) -> Result<()> {
    create_table_with_text_index_mode(
        client,
        table_name,
        config,
        text_index_configs,
        None,
    )
    .await
}

/// Like [`create_table_with_text_index`], with an explicit
/// `index_maintenance` table property.  The default and `deferred` use
/// deferred automatic maintenance; `off` opts out.
pub(crate) async fn create_table_with_text_index_mode(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    text_index_configs: &[crate::text_index::TextIndexTableConfig],
    index_maintenance: Option<&str>,
) -> Result<()> {
    crate::text_index::validate_text_index_configs(
        text_index_configs,
        config.target_schema().as_ref(),
        config.primary_keys_slice(),
    )?;
    let text_index_columns = (!text_index_configs.is_empty())
        .then(|| crate::text_index::text_index_columns_to_json(text_index_configs));
    create_table_inner(
        client,
        table_name,
        config,
        None,
        text_index_columns,
        index_maintenance.map(str::to_string),
        None,
        None,
    )
    .await
}

/// Create a CDC-enabled table that declares a text index.
///
/// The change column comes from the config's `cdc_column` option (default
/// `op`); automatic maintenance is deferred-only.
#[allow(dead_code)] // used for test
pub(crate) async fn create_cdc_table_with_text_index(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    text_index_configs: &[crate::text_index::TextIndexTableConfig],
) -> Result<()> {
    create_cdc_table_with_text_index_mode(
        client,
        table_name,
        config,
        text_index_configs,
        None,
    )
    .await
}

/// Like [`create_cdc_table_with_text_index`], with an explicit
/// `index_maintenance` property.  The default and `deferred` use deferred
/// automatic maintenance; `off` opts out.
#[allow(dead_code)] // used for test
pub(crate) async fn create_cdc_table_with_text_index_mode(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    text_index_configs: &[crate::text_index::TextIndexTableConfig],
    index_maintenance: Option<&str>,
) -> Result<()> {
    crate::text_index::validate_text_index_configs(
        text_index_configs,
        config.target_schema().as_ref(),
        config.primary_keys_slice(),
    )?;
    let text_index_columns = (!text_index_configs.is_empty())
        .then(|| crate::text_index::text_index_columns_to_json(text_index_configs));
    let configured_cdc_column = config.cdc_column();
    let cdc_column = if configured_cdc_column.is_empty() {
        "op".to_string()
    } else {
        configured_cdc_column
    };
    create_table_inner(
        client,
        table_name,
        config,
        None,
        Some(text_index_columns.unwrap_or_default()),
        index_maintenance.map(str::to_string),
        None,
        Some(cdc_column.as_str()),
    )
    .await
}

async fn create_table_inner(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
    vector_index_columns: Option<String>,
    text_index_columns: Option<String>,
    index_maintenance: Option<String>,
    file_format: Option<PhysicalFormat>,
    cdc_column: Option<&str>,
) -> Result<()> {
    debug!("create_table: {}", table_name);
    let target_schema = config.target_schema();
    let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
        schema_to_metadata_parts(target_schema.as_ref());

    client
        .create_table(TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_name: table_name.to_string(),
            table_path: format!(
                "file://{}/default/{}",
                env::current_dir()
                    .unwrap()
                    .to_str()
                    .ok_or(report!("can not get $TMPDIR"))?,
                table_name
            ),
            table_schema,
            table_schema_arrow_ipc,
            table_schema_arrow_ipc_json_hash,
            table_namespace: "default".to_string(),
            pg_schema: "public".to_string(),
            properties: serde_json::to_string(&LakeSoulTableProperty {
                hash_bucket_num: Some(
                    config
                        .get_hash_bucket_num()
                        .map(|num| num.to_string())
                        .unwrap_or_else(|_| String::from("4")),
                ),
                vector_index_columns,
                text_index_columns,
                index_maintenance,
                file_format: file_format.map(|format| format.name().to_string()),
                cdc_change_column: cdc_column.map(str::to_string),
                use_cdc: cdc_column.map(|_| "true".to_string()),
                ..Default::default()
            })?,
            partitions: format!(
                "{};{}",
                config
                    .range_partitions_slice()
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(","),
                config
                    .primary_keys_slice()
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            domain: "public".to_string(),
            creator: String::new(),
        })
        .await?;
    Ok(())
}

/// CDC-enabled primary-key schema: `op` carries `insert`/`delete`.
pub(crate) fn cdc_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("score", DataType::Int32, false),
        Field::new("op", DataType::Utf8, true),
    ]))
}

pub(crate) fn cdc_batch(ids: &[i32], scores: &[i32], ops: &[&str]) -> RecordBatch {
    RecordBatch::try_new(
        cdc_schema(),
        vec![
            Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef,
            Arc::new(Int32Array::from(scores.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(ops.to_vec())) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Range-partitioned table with a vector index: one partition per `part`
/// value, so a query without a partition filter reads several work units and
/// one with `part = ...` prunes to a single one.
pub(crate) async fn create_partitioned_vector_table(
    client: MetaDataClientRef,
    table_name: &str,
    schema: SchemaRef,
    vector_index_configs: &[crate::vector_index::VectorIndexTableConfig],
) -> Result<()> {
    let primary_keys = vec!["id".to_string()];
    let range_partitions = vec!["part".to_string()];
    crate::vector_index::validate_vector_index_configs(
        vector_index_configs,
        schema.as_ref(),
        &primary_keys,
    )?;
    let io_config = LakeSoulIOConfigBuilder::new()
        .with_schema(schema)
        .with_primary_keys(primary_keys.clone())
        .with_range_partitions(range_partitions.clone())
        .with_hash_bucket_num("1")
        .build();
    let target_schema = io_config.target_schema();
    let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
        schema_to_metadata_parts(target_schema.as_ref());
    let vector_index_columns = (!vector_index_configs.is_empty())
        .then(|| crate::vector_index::vector_index_columns_to_json(vector_index_configs));

    client
        .create_table(TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_name: table_name.to_string(),
            table_path: format!(
                "file://{}/default/{}",
                env::current_dir()
                    .unwrap()
                    .to_str()
                    .ok_or(report!("can not get $TMPDIR"))?,
                table_name
            ),
            table_schema,
            table_schema_arrow_ipc,
            table_schema_arrow_ipc_json_hash,
            table_namespace: "default".to_string(),
            pg_schema: "public".to_string(),
            properties: serde_json::to_string(&LakeSoulTableProperty {
                hash_bucket_num: Some(String::from("1")),
                vector_index_columns,
                ..Default::default()
            })?,
            partitions: format_table_info_partitions(&range_partitions, &primary_keys),
            domain: "public".to_string(),
            creator: String::new(),
        })
        .await?;
    Ok(())
}

/// CDC-enabled table with a vector index: `op` is the change column and the
/// vector index is declared through `vector_index_columns`, so writes can
/// carry delete tombstones and the index still serves the queries.
pub(crate) async fn create_cdc_vector_table(
    client: MetaDataClientRef,
    table_name: &str,
    schema: SchemaRef,
    vector_index_configs: &[crate::vector_index::VectorIndexTableConfig],
) -> Result<()> {
    let primary_keys = vec!["id".to_string()];
    crate::vector_index::validate_vector_index_configs(
        vector_index_configs,
        schema.as_ref(),
        &primary_keys,
    )?;
    let io_config = LakeSoulIOConfigBuilder::new()
        .with_schema(schema)
        .with_primary_keys(primary_keys.clone())
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true")
        .build();
    let target_schema = io_config.target_schema();
    let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
        schema_to_metadata_parts(target_schema.as_ref());
    let vector_index_columns = (!vector_index_configs.is_empty())
        .then(|| crate::vector_index::vector_index_columns_to_json(vector_index_configs));

    client
        .create_table(TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_name: table_name.to_string(),
            table_path: format!(
                "file://{}/default/{}",
                env::current_dir()
                    .unwrap()
                    .to_str()
                    .ok_or(report!("can not get $TMPDIR"))?,
                table_name
            ),
            table_schema,
            table_schema_arrow_ipc,
            table_schema_arrow_ipc_json_hash,
            table_namespace: "default".to_string(),
            pg_schema: "public".to_string(),
            properties: serde_json::to_string(&LakeSoulTableProperty {
                hash_bucket_num: Some(String::from("1")),
                cdc_change_column: Some(String::from("op")),
                use_cdc: Some(String::from("true")),
                vector_index_columns,
                ..Default::default()
            })?,
            partitions: format_table_info_partitions(&[], &primary_keys),
            domain: "public".to_string(),
            creator: String::new(),
        })
        .await?;
    Ok(())
}

/// Creates the CDC table shape LakeSoul's delete tombstones need: a change
/// column plus the `use_cdc` table property.
pub(crate) async fn create_cdc_table(
    client: MetaDataClientRef,
    table_name: &str,
    file_format: PhysicalFormat,
) -> Result<()> {
    create_cdc_table_inner(client, table_name, file_format, &[]).await
}

/// Like [`create_cdc_table`], with range partitions: one merge work unit per
/// populated partition value, so a query over the whole table is distributed
/// as a union of merge operators instead of staying on the coordinator.
pub(crate) async fn create_cdc_table_with_range_partitions(
    client: MetaDataClientRef,
    table_name: &str,
    file_format: PhysicalFormat,
    range_partitions: &[&str],
) -> Result<()> {
    create_cdc_table_inner(client, table_name, file_format, range_partitions).await
}

async fn create_cdc_table_inner(
    client: MetaDataClientRef,
    table_name: &str,
    file_format: PhysicalFormat,
    range_partitions: &[&str],
) -> Result<()> {
    let primary_keys = vec!["id".to_string()];
    let schema = Arc::new(Schema::new(
        range_partitions
            .iter()
            .map(|part| Field::new(*part, DataType::Int32, false))
            .chain(cdc_schema().fields().iter().map(|f| f.as_ref().clone()))
            .collect::<Vec<_>>(),
    ));
    let io_config = LakeSoulIOConfigBuilder::new()
        .with_schema(schema)
        .with_range_partitions(range_partitions.iter().map(|p| p.to_string()).collect())
        .with_primary_keys(primary_keys.clone())
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true")
        .build();
    let target_schema = io_config.target_schema();
    let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
        schema_to_metadata_parts(target_schema.as_ref());

    client
        .create_table(TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_name: table_name.to_string(),
            table_path: format!(
                "file://{}/default/{}",
                env::current_dir()
                    .unwrap()
                    .to_str()
                    .ok_or(report!("can not get $TMPDIR"))?,
                table_name
            ),
            table_schema,
            table_schema_arrow_ipc,
            table_schema_arrow_ipc_json_hash,
            table_namespace: "default".to_string(),
            pg_schema: "public".to_string(),
            properties: serde_json::to_string(&LakeSoulTableProperty {
                hash_bucket_num: Some(String::from("4")),
                cdc_change_column: Some(String::from("op")),
                use_cdc: Some(String::from("true")),
                file_format: Some(file_format.name().to_string()),
                ..Default::default()
            })?,
            partitions: format_table_info_partitions(
                &range_partitions
                    .iter()
                    .map(|p| p.to_string())
                    .collect::<Vec<_>>(),
                &primary_keys,
            ),
            domain: "public".to_string(),
            creator: String::new(),
        })
        .await?;
    Ok(())
}
