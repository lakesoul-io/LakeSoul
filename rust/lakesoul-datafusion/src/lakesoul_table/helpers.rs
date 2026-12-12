// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The utilities for LakeSoul table.

use lakesoul_common::misc::SecretMap;
use std::sync::Arc;

use arrow::{
    array::{Array, ArrayRef, AsArray, StringBuilder},
    compute::prep_null_mask_filter,
    datatypes::{DataType, Field, Fields, Schema},
    record_batch::RecordBatch,
};
use arrow_arith::boolean::and;
use arrow_cast::cast;
use datafusion::{
    common::DFSchema, execution::context::ExecutionProps, logical_expr::Expr,
    logical_expr::physical_planning_context::PhysicalPlanningContext,
    physical_expr::create_physical_expr, scalar::ScalarValue,
};
use futures::{StreamExt, TryStreamExt};
use lakesoul_io::config::{
    LakeSoulIOConfigBuilder, OPTION_KEY_CDC_COLUMN, OPTION_KEY_STABLE_SORT,
};
use lakesoul_metadata::MetaDataClientRef;
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata_proto::entity::{PartitionInfo, TableInfo};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use rootcause::{prelude::ResultExt, report};
use url::Url;

use crate::Result;
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_io::config::{
    OPTION_KEY_VORTEX_VECTOR_DATA_BLOCK_TARGET_BYTES,
    OPTION_KEY_VORTEX_VECTOR_ROW_BLOCK_SIZE,
};

use crate::catalog::{LakeSoulTableProperty, parse_table_info_partitions};

const OBJECT_METADATA_FETCH_CONCURRENCY: usize = 8;

/// Resolve an internal IVM table's optional bucket-key prefix.
pub(crate) fn resolve_bucket_columns(
    primary_keys: &[String],
    ivm_internal: Option<&str>,
    bucket_columns: Option<&str>,
) -> Result<Vec<String>> {
    let Some(columns) = bucket_columns else {
        return Ok(Vec::new());
    };
    if ivm_internal != Some("true") {
        return Err(report!(
            "lakesoul.ivm.bucket_columns requires lakesoul.ivm.internal=true"
        ));
    }
    let columns: Vec<_> = columns
        .split(',')
        .map(str::trim)
        .filter(|column| !column.is_empty())
        .map(String::from)
        .collect();
    if !primary_keys.starts_with(&columns) {
        return Err(report!(
            "lakesoul.ivm.bucket_columns {:?} must be a prefix of the primary keys {:?}",
            columns,
            primary_keys
        ));
    }
    Ok(columns)
}

/// Create a [`LakeSoulIOConfigBuilder`] from the table info.
pub(crate) fn create_io_config_builder_from_table_info(
    table_info: Arc<TableInfo>,
    options: SecretMap,
    object_store_options: SecretMap,
) -> Result<LakeSoulIOConfigBuilder> {
    let (range_partitions, hash_partitions) =
        parse_table_info_partitions(&table_info.partitions)?;
    let properties =
        serde_json::from_str::<LakeSoulTableProperty>(&table_info.properties)?;
    let use_cdc = properties
        .use_cdc
        .map_or("false".to_string(), |use_cdc| use_cdc.clone());
    let cdc_column = properties
        .cdc_change_column
        .map_or("".to_string(), |cdc_column| cdc_column.clone());
    let dynamic_partition = hash_partitions.len() + range_partitions.len() > 0;

    let physical_format = crate::catalog::table_file_format(&table_info.properties)?;
    let bucket_columns = resolve_bucket_columns(
        &hash_partitions,
        properties.ivm_internal.as_deref(),
        properties.ivm_bucket_columns.as_deref(),
    )?;
    // Vector index columns get small row blocks on write so the candidate
    // rows can later be fetched by row index cheaply.
    let vector_columns = crate::vector_index::parse_vector_index_columns(
        properties.vector_index_columns.as_deref(),
    )
    .unwrap_or_default()
    .into_iter()
    .map(|config| config.column)
    .collect::<Vec<_>>();
    let has_vector_columns = !vector_columns.is_empty();
    let mut builder = LakeSoulIOConfigBuilder::new()
        .with_schema(Arc::new(schema_from_table_info_metadata(
            &table_info.table_schema,
            &table_info.table_schema_arrow_ipc,
            &table_info.table_schema_arrow_ipc_json_hash,
        )?))
        .with_prefix(table_info.table_path.clone())
        .with_physical_format(physical_format)
        .with_primary_keys(hash_partitions)
        .with_hash_partitioning_columns(bucket_columns)
        .with_vector_columns(vector_columns)
        .with_range_partitions(range_partitions)
        .with_hash_bucket_num(properties.hash_bucket_num.unwrap_or(String::from("1")))
        .set_dynamic_partition(dynamic_partition)
        .with_option(OPTION_KEY_STABLE_SORT, use_cdc)
        .with_option(OPTION_KEY_CDC_COLUMN, cdc_column);

    // Vector columns default to the small Vortex layout (1024-row blocks,
    // 128 KiB data blocks) so candidate reads stay cheap; a table property
    // overrides it for the vector columns only.
    if has_vector_columns {
        if let Some(value) = &properties.vortex_row_block_size {
            builder = builder
                .with_option(OPTION_KEY_VORTEX_VECTOR_ROW_BLOCK_SIZE, value.clone());
        }
        if let Some(value) = &properties.vortex_data_block_target_bytes {
            builder = builder.with_option(
                OPTION_KEY_VORTEX_VECTOR_DATA_BLOCK_TARGET_BYTES,
                value.clone(),
            );
        }
    }

    for (key, value) in options {
        builder = builder.with_option(key, value);
    }

    for (key, value) in object_store_options {
        builder = builder.with_object_store_option(key, value);
    }

    Ok(builder)
}

/// Prune the partition infos according to the filters.
pub async fn prune_partitions(
    all_partition_info: Vec<PartitionInfo>,
    filters: &[Expr],
    partition_cols: &[(String, DataType)],
) -> Result<Vec<PartitionInfo>> {
    // Without partition columns there is nothing to prune, and without
    // filters there is no predicate to evaluate on partition values. Both
    // cases return every partition untouched.
    if filters.is_empty() || partition_cols.is_empty() {
        return Ok(all_partition_info);
    }

    // Descriptor values encode `=` and `,`; decode them before they are
    // compared with filter literals, otherwise a partition whose value holds a
    // separator can never match `partition = 'a,b'`.
    let mut values: Vec<Vec<ScalarValue>> = vec![Vec::new(); partition_cols.len()];
    for partition in &all_partition_info {
        let cols = partition_cols.iter().map(|x| x.0.as_str());
        let parsed = parse_partitions_for_partition_desc(&partition.partition_desc, cols)
            .unwrap_or_default();
        for (index, (name, data_type)) in partition_cols.iter().enumerate() {
            match parsed.get(index).copied() {
                Some(value) => {
                    values[index].push(
                        lakesoul_io::helpers::into_scalar_value(value, data_type).map_err(
                            |error| {
                                datafusion::error::DataFusionError::Execution(format!(
                                    "invalid partition value {value:?} for column {name:?}: {error}"
                                ))
                            },
                        )?,
                    );
                }
                None => values[index].push(ScalarValue::try_from(data_type)?),
            }
        }
    }
    let arrays = values
        .into_iter()
        .map(ScalarValue::iter_to_array)
        .collect::<Result<Vec<_>, _>>()?;

    let fields: Fields = partition_cols
        .iter()
        .map(|(n, d)| Field::new(n, d.clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));

    let df_schema = DFSchema::new_with_metadata(
        partition_cols
            .iter()
            .map(|(n, d)| (None, Arc::new(Field::new(n, d.clone(), true))))
            .collect(),
        datafusion::arrow::datatypes::Metadata::default(),
    )?;

    let batch = RecordBatch::try_new(schema.clone(), arrays)?;

    // TODO: Plumb this down
    let props = ExecutionProps::new();

    // Applies `filter` to `batch` returning `None` on error
    let do_filter = |filter| -> Option<ArrayRef> {
        let expr = create_physical_expr(
            filter,
            &df_schema,
            &props,
            &PhysicalPlanningContext::default(),
        )
        .ok()?;
        expr.evaluate(&batch)
            .ok()?
            .into_array(all_partition_info.len())
            .ok()
    };

    //.Compute the conjunction of the filters, ignoring errors
    let mask = filters
        .iter()
        .fold(None, |acc, filter| match (acc, do_filter(filter)) {
            (Some(a), Some(b)) => Some(and(&a, b.as_boolean()).unwrap_or(a)),
            (None, Some(r)) => Some(r.as_boolean().clone()),
            (r, None) => r,
        });

    let mask = match mask {
        Some(mask) => mask,
        None => return Ok(all_partition_info),
    };

    // Don't retain partitions that evaluated to null
    let prepared = match mask.null_count() {
        0 => mask,
        _ => prep_null_mask_filter(&mask),
    };

    // Sanity check
    assert_eq!(prepared.len(), all_partition_info.len());

    let filtered = all_partition_info
        .into_iter()
        .zip(prepared.values())
        .filter_map(|(p, f)| f.then_some(p))
        .collect();

    Ok(filtered)
}

/// Parse the partition description and the table partition columns.
pub fn parse_partitions_for_partition_desc<'a, I>(
    partition_desc: &'a str,
    table_partition_cols: I,
) -> Option<Vec<&'a str>>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut part_values = vec![];
    for (part, pn) in partition_desc.split(',').zip(table_partition_cols) {
        match part.split_once('=') {
            Some((name, val)) if name == pn => part_values.push(val),
            _ => {
                debug!(
                    "Ignoring file: partition_desc='{}', part='{}', partition_col='{}'",
                    partition_desc, part, pn,
                );
                return None;
            }
        }
    }
    Some(part_values)
}

/// Listing the partition info and the files from the metadata client.
#[tracing::instrument(
    name = "listing_partition_info",
    level = "trace",
    skip_all,
    fields(
        partition_desc = %partition_info.partition_desc,
        version = partition_info.version,
    )
)]
pub async fn listing_partition_info(
    partition_info: PartitionInfo,
    store: &dyn ObjectStore,
    client: MetaDataClientRef,
) -> Result<(PartitionInfo, Vec<ObjectMeta>)> {
    let paths = client
        .get_data_files_of_single_partition(&partition_info)
        .await
        .context("listing partition")?;
    let files: Vec<ObjectMeta> = futures::stream::iter(paths)
        .map(|path| async move {
            let url = Url::parse(&path)?;
            let location = Path::from_url_path(url.path())?;
            Ok::<_, rootcause::Report>(store.head(&location).await?)
        })
        // Keep metadata requests bounded while preserving the metadata client's
        // file order.
        .buffered(OBJECT_METADATA_FETCH_CONCURRENCY)
        .try_collect()
        .await?;
    trace!(file_count = files.len(), "listed partition files");
    Ok((partition_info, files))
}

/// List one partition's files from the metadata client without touching the
/// object store.
///
/// The returned descriptors replay the exact snapshot carried by
/// `partition_info` and keep the metadata client's version order. No `HEAD`,
/// `GET` or `list` is issued, so the descriptors carry only metadata: a
/// `DataFileInfo::size <= 0` means the recorded size is unknown and must not be
/// reported as `Some(0)`.
#[tracing::instrument(
    name = "listing_partition_file_infos",
    level = "trace",
    skip_all,
    fields(
        partition_desc = %partition_info.partition_desc,
        version = partition_info.version,
    )
)]
pub async fn listing_partition_file_infos(
    partition_info: PartitionInfo,
    client: MetaDataClientRef,
) -> Result<(PartitionInfo, Vec<DataFileInfo>)> {
    let files = client
        .get_data_file_infos_of_single_partition(&partition_info)
        .await
        .map_err(|error| datafusion::error::DataFusionError::External(Box::new(error)))?;
    trace!(file_count = files.len(), "listed partition file infos");
    Ok((partition_info, files))
}

/// Case fold the table name.
pub fn case_fold_table_name(name: &str) -> String {
    name.to_ascii_lowercase()
}

/// Case fold the column name.
///
/// `rowKinds` is LakeSoul's reserved CDC change column and keeps its exact
/// spelling: Spark/Flink tables and IVM targets name it that way, and folding
/// it would make the change column invisible to the IVM runtime.
pub fn case_fold_column_name(name: &str) -> String {
    if name == "rowKinds" {
        return name.to_string();
    }
    name.to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cdc_change_column_keeps_its_case() {
        assert_eq!(case_fold_column_name("rowKinds"), "rowKinds");
        assert_eq!(case_fold_column_name("RowKinds"), "rowkinds");
        assert_eq!(case_fold_column_name("K"), "k");
        assert_eq!(case_fold_table_name("MixedCase"), "mixedcase");
    }

    fn ivm_table_info(properties: &str) -> Arc<TableInfo> {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("row_id", DataType::Int64, false),
        ]);
        Arc::new(TableInfo {
            table_id: "table_ivm".to_string(),
            table_schema: lakesoul_common::ser::arrow_java::schema_to_metadata_str(
                &schema,
            ),
            properties: properties.to_string(),
            partitions: ";k,row_id".to_string(),
            ..Default::default()
        })
    }

    fn ivm_io_config(properties: &str) -> Result<lakesoul_io::config::LakeSoulIOConfig> {
        Ok(create_io_config_builder_from_table_info(
            ivm_table_info(properties),
            SecretMap::new(),
            SecretMap::new(),
        )?
        .build())
    }

    #[test]
    fn bucket_columns_prefix_is_applied() {
        let config = ivm_io_config(
            r#"{"lakesoul.ivm.internal":"true","lakesoul.ivm.bucket_columns":"k"}"#,
        )
        .unwrap();

        assert_eq!(
            config.primary_keys_slice(),
            &["k".to_string(), "row_id".to_string()]
        );
        assert_eq!(config.hash_partitioning_columns_slice(), &["k".to_string()]);
    }

    #[test]
    fn bucket_columns_default_to_primary_keys() {
        let config = ivm_io_config("{}").unwrap();

        assert_eq!(
            config.hash_partitioning_columns_slice(),
            config.primary_keys_slice()
        );
    }

    #[test]
    fn bucket_columns_must_be_a_prefix_of_primary_keys() {
        let error = ivm_io_config(
            r#"{"lakesoul.ivm.internal":"true","lakesoul.ivm.bucket_columns":"row_id"}"#,
        )
        .unwrap_err();

        assert!(
            error.to_string().contains("must be a prefix"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn bucket_columns_require_internal_table() {
        let error = ivm_io_config(r#"{"lakesoul.ivm.bucket_columns":"k"}"#).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("requires lakesoul.ivm.internal=true"),
            "unexpected error: {error}"
        );
    }
}
