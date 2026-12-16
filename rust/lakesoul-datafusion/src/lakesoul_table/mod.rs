// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The interface of LakeSoul table.

use lakesoul_common::misc::SecretMap;
use std::fmt::Display;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow_cast::pretty::pretty_format_batches;
use chrono::Utc;
use datafusion::datasource::listing::ListingOptions;
use datafusion::datasource::provider_as_source;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::{
    arrow::record_batch::RecordBatch, dataframe::DataFrame, datasource::TableProvider,
    execution::context::SessionContext, execution::memory_pool::MemoryPool,
    logical_expr::LogicalPlanBuilder,
};
use datafusion_common::TableReference;
use futures::future::BoxFuture;
use helpers::{case_fold_table_name, create_io_config_builder_from_table_info};
use lakesoul_io::config::OPTION_KEY_MEM_LIMIT;
use lakesoul_io::file_format::LakeSoulFormatRegistry;
use lakesoul_io::session::{LakeSoulIOSession, create_session_context_with_planner};
use lakesoul_io::writer::async_writer::{
    AsyncBatchWriter, AsyncSendableMutableLakeSoulWriter, FlushOutput,
};
use lakesoul_metadata::{LakeSoulMetaDataError, MetaDataClient, MetaDataClientRef};
use lakesoul_metadata_proto::entity::{
    CommitOp, DataCommitInfo, DataFileOp, FileOp, TableInfo,
};
use rootcause::{Report, report};
use std::collections::HashMap;
use uuid::Uuid;

use crate::datasource::file_format::LakeSoulMetaDataFormat;
use crate::datasource::table_provider::LakeSoulTableProvider;
use crate::{
    Result,
    catalog::{
        LakeSoulProviderOptions, LakeSoulTableProperty, create_io_config_builder,
        parse_table_info_partitions,
    },
    planner::query_planner::LakeSoulQueryPlanner,
};
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;

pub mod helpers;

#[derive(Debug)]
pub struct LakeSoulTable {
    client: MetaDataClientRef,
    table_info: Arc<TableInfo>,
    table_name: String,
    table_schema: SchemaRef,
    primary_keys: Vec<String>,
    range_partitions: Vec<String>,
    properties: LakeSoulTableProperty,
}

impl LakeSoulTable {
    pub async fn for_path(_path: String) -> Result<Self> {
        todo!()
    }

    pub async fn for_path_snapshot(path: String) -> Result<Self> {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let table_info = client.get_table_info_by_table_path(&path).await?;
        if let Some(table_info) = table_info {
            Self::try_new_with_client_and_table_info(client, table_info).await
        } else {
            Err(report!("Table '{}' not found", path))
        }
    }

    pub async fn for_name(table_name: &str) -> Result<Self> {
        Ok(Self::for_namespace_and_name("default", table_name, None).await?)
    }
    pub async fn for_table_reference(
        table_ref: &TableReference,
        client: Option<MetaDataClientRef>,
    ) -> Result<Self> {
        let schema = table_ref.schema().unwrap_or("default");
        let table_name = case_fold_table_name(table_ref.table());
        info!("for_table_reference: {:?}, {:?}", schema, table_name);
        Ok(Self::for_namespace_and_name(schema, &table_name, client).await?)
    }

    pub async fn for_namespace_and_name(
        namespace: &str,
        table_name: &str,
        client: Option<MetaDataClientRef>,
    ) -> Result<Self, Report<LakeSoulMetaDataError>> {
        let client = match client {
            Some(client) => client,
            None => Arc::new(MetaDataClient::from_env().await?),
        };
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_query = std::time::Instant::now();
        let table_info = client
            .get_table_info_by_table_name(table_name, namespace)
            .await?;
        let query_ms = t_query.elapsed().as_secs_f64() * 1000.0;
        if let Some(table_info) = table_info {
            let t_build = std::time::Instant::now();
            let table = Self::try_new_with_client_and_table_info(client, table_info)
                .await
                .map_err(|e| report!(LakeSoulMetaDataError::Internal(e.to_string())));
            if profile {
                tracing::debug!(
                    query_ms,
                    build_ms = t_build.elapsed().as_secs_f64() * 1000.0,
                    "lakesoul table lookup split"
                );
            }
            table
        } else {
            Err(report!(LakeSoulMetaDataError::NotFound(format!(
                "Table '{}' in '{}' not found",
                table_name, namespace
            ))))
        }
    }

    /// Resolve a table by PostgreSQL schema and name. Non-public schemas keep
    /// their rows only in `table_info` (there is no `table_name_id` row), so
    /// the lookup must carry the schema.
    pub async fn for_namespace_schema_and_name(
        namespace: &str,
        schema: &str,
        table_name: &str,
        client: Option<MetaDataClientRef>,
    ) -> Result<Self, Report<LakeSoulMetaDataError>> {
        let client = match client {
            Some(client) => client,
            None => Arc::new(MetaDataClient::from_env().await?),
        };
        let table_info = client
            .get_table_info_by_schema_and_table_name(table_name, namespace, schema)
            .await?;
        if let Some(table_info) = table_info {
            Self::try_new_with_client_and_table_info(client, table_info)
                .await
                .map_err(|e| report!(LakeSoulMetaDataError::Internal(e.to_string())))
        } else {
            Err(report!(LakeSoulMetaDataError::NotFound(format!(
                "Table '{}' in '{}.{}' not found",
                table_name, namespace, schema
            ))))
        }
    }

    /// Create a new LakeSoulTable from a MetaDataClient and TableInfo.
    pub async fn try_new_with_client_and_table_info(
        client: MetaDataClientRef,
        table_info: TableInfo,
    ) -> Result<Self> {
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_schema = std::time::Instant::now();
        let table_schema = Arc::new(schema_from_table_info_metadata(
            &table_info.table_schema,
            &table_info.table_schema_arrow_ipc,
            &table_info.table_schema_arrow_ipc_json_hash,
        )?);
        let schema_ms = t_schema.elapsed().as_secs_f64() * 1000.0;

        let table_name = table_info.table_name.clone();
        let t_props = std::time::Instant::now();
        let properties =
            serde_json::from_str::<LakeSoulTableProperty>(&table_info.properties)?;
        let properties_ms = t_props.elapsed().as_secs_f64() * 1000.0;
        let t_partitions = std::time::Instant::now();
        let (range_partitions, hash_partitions) =
            parse_table_info_partitions(&table_info.partitions)?;
        if profile {
            tracing::debug!(
                schema_ms,
                properties_ms,
                partitions_ms = t_partitions.elapsed().as_secs_f64() * 1000.0,
                schema_json_bytes = table_info.table_schema.len(),
                schema_ipc_bytes = table_info.table_schema_arrow_ipc.len(),
                "lakesoul table info parse split"
            );
        }

        Ok(Self {
            client,
            table_info: Arc::new(table_info),
            table_name,
            table_schema,
            primary_keys: hash_partitions,
            range_partitions,
            properties,
        })
    }

    pub async fn upsert_dataframe(&self, dataframe: DataFrame) -> Result<()> {
        let mut builder = create_io_config_builder(
            self.client.clone(),
            None,
            false,
            self.table_namespace(),
            Default::default(),
            Default::default(),
        )
        .await?;
        builder = builder.with_prefix(self.table_info.table_path.clone());
        let sess_ctx = create_session_context_with_planner(
            &mut builder.clone().build(),
            Some(LakeSoulQueryPlanner::new_ref()),
        )?;

        let logical_plan = LogicalPlanBuilder::insert_into(
            dataframe.into_unoptimized_plan(),
            TableReference::partial(
                self.table_namespace().to_string(),
                self.table_name().to_string(),
            ),
            provider_as_source(
                self.as_provider(
                    sess_ctx
                        .state()
                        .config_options()
                        .execution
                        .parquet
                        .pushdown_filters,
                )
                .await?,
            ),
            InsertOp::Replace,
        )?
        .build()?;
        let dataframe = DataFrame::new(sess_ctx.state(), logical_plan);

        dataframe.collect().await?;

        Ok(())
    }

    pub async fn execute_upsert(&self, record_batch: RecordBatch) -> Result<()> {
        // Env-gated phase timing for per-call latency attribution. The marks
        // wrap the existing statements unchanged and never alter behaviour.
        let timing = std::env::var_os("LAKESOUL_VECTOR_UPSERT_TIMING").is_some();
        let t_config = std::time::Instant::now();
        let mut builder = create_io_config_builder(
            self.client.clone(),
            None,
            false,
            self.table_namespace(),
            Default::default(),
            Default::default(),
        )
        .await?;
        builder = builder.with_prefix(self.table_info.table_path.clone());
        let config_us = t_config.elapsed().as_micros();

        let t_session = std::time::Instant::now();
        let sess_ctx = create_session_context_with_planner(
            &mut builder.clone().build(),
            Some(LakeSoulQueryPlanner::new_ref()),
        )?;
        let session_us = t_session.elapsed().as_micros();

        let t_plan = std::time::Instant::now();
        let logical_plan = LogicalPlanBuilder::insert_into(
            sess_ctx.read_batch(record_batch)?.into_unoptimized_plan(),
            TableReference::partial(
                self.table_namespace().to_string(),
                self.table_name().to_string(),
            ),
            provider_as_source(
                self.as_provider(
                    sess_ctx
                        .state()
                        .config_options()
                        .execution
                        .parquet
                        .pushdown_filters,
                )
                .await?,
            ),
            InsertOp::Replace,
        )?
        .build()?;
        let plan_us = t_plan.elapsed().as_micros();
        let dataframe = DataFrame::new(sess_ctx.state(), logical_plan);

        let t_collect = std::time::Instant::now();
        let results = dataframe.collect().await?;
        let collect_us = t_collect.elapsed().as_micros();

        if timing {
            println!(
                "VECTOR_UPSERT_PHASE config_us={} session_us={} plan_us={} collect_us={} total_us={}",
                config_us,
                session_us,
                plan_us,
                collect_us,
                config_us + session_us + plan_us + collect_us
            );
        }

        info!(
            "execute_upsert result:\n{}",
            pretty_format_batches(&results)?
        );
        Ok(())
    }

    pub async fn get_writer(
        &self,
        object_store_options: SecretMap,
    ) -> Result<Box<dyn AsyncBatchWriter + Send>> {
        self.build_writer(object_store_options, None).await
    }

    /// Delete data files written for this table that were never published.
    ///
    /// Used by writers whose metadata commit definitely failed: the objects
    /// are unreferenced, so removing them prevents orphan files. A file that
    /// is already gone is ignored.
    pub async fn remove_unreferenced_files(&self, files: &[String]) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        let mut builder = create_io_config_builder(
            self.client.clone(),
            None,
            false,
            self.table_namespace(),
            Default::default(),
            Default::default(),
        )
        .await?;
        builder = builder.with_prefix(self.table_info.table_path.clone());
        let sess_ctx = create_session_context_with_planner(&mut builder.build(), None)?;
        crate::datasource::file_format::remove_files(&sess_ctx.task_ctx(), files)
            .await
            .map_err(|error| report!("remove unreferenced files: {error}"))?;
        Ok(())
    }

    /// Build a writer whose spill/sort reservations come from `memory_pool`.
    ///
    /// A parallel snapshot creates several writers; passing one shared pool to
    /// all of them keeps their combined memory under a single process-wide
    /// limit instead of N independent 1 GiB limits.
    pub fn get_writer_with_memory_pool<'a>(
        &'a self,
        object_store_options: SecretMap,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> BoxFuture<'a, Result<Box<dyn AsyncBatchWriter + Send>>> {
        let future: BoxFuture<'a, Result<Box<dyn AsyncBatchWriter + Send>>> =
            Box::pin(self.build_writer(object_store_options, Some(memory_pool)));
        future
    }

    async fn build_writer(
        &self,
        object_store_options: SecretMap,
        memory_pool: Option<Arc<dyn MemoryPool>>,
    ) -> Result<Box<dyn AsyncBatchWriter + Send>> {
        let mut builder = create_io_config_builder(
            self.client.clone(),
            Some(self.table_name()),
            false,
            self.table_namespace(),
            SecretMap::from(HashMap::from([(
                OPTION_KEY_MEM_LIMIT.to_string(),
                format!("{}", 1024 * 1024 * 1024),
            )])),
            object_store_options,
        )
        .await?;
        builder = builder.with_prefix(self.table_info.table_path.clone());
        let config = builder.build();
        let session = Arc::new(LakeSoulIOSession::try_new_with_memory_pool(
            config,
            memory_pool,
        )?);
        let writer = AsyncSendableMutableLakeSoulWriter::try_new(session).await?;
        Ok(Box::new(writer))
    }

    pub async fn to_dataframe(&self, context: &SessionContext) -> Result<DataFrame> {
        let object_store_options = {
            let state = context.state();
            LakeSoulProviderOptions::from_session(&state).object_store_options
        };
        let mut config_builder = create_io_config_builder(
            self.client(),
            Some(self.table_name()),
            true,
            self.table_namespace(),
            SecretMap::new(),
            object_store_options,
        )
        .await?;
        config_builder = config_builder.with_prefix(self.table_info.table_path.clone());
        let provider = Arc::new(
            LakeSoulTableProvider::try_new(
                &context.state(),
                self.client(),
                config_builder.build(),
                self.table_info(),
            )
            .await?,
        );
        Ok(context.read_table(provider)?)
    }

    pub async fn as_provider_without_session(
        &self,
        provider_options: LakeSoulProviderOptions,
    ) -> Result<Arc<dyn TableProvider>> {
        let config_builder = create_io_config_builder_from_table_info(
            self.table_info(),
            SecretMap::new(),
            provider_options.object_store_options.clone(),
        )?;
        Ok(Arc::new(
            LakeSoulTableProvider::try_new_without_session(
                provider_options,
                self.client(),
                config_builder.build(),
                self.table_info(),
            )
            .await?,
        ))
    }

    pub async fn as_provider(
        &self,
        pushdown_filters: bool,
    ) -> Result<Arc<dyn TableProvider>> {
        let io_config = create_io_config_builder_from_table_info(
            self.table_info(),
            SecretMap::new(),
            SecretMap::new(),
        )?
        .build();
        let format_registry =
            Arc::new(LakeSoulFormatRegistry::new(io_config.clone(), false)?);

        Ok(Arc::new(LakeSoulTableProvider {
            listing_options: ListingOptions::new(Arc::new(LakeSoulMetaDataFormat::new(
                self.client(),
                self.table_info(),
                io_config.clone(),
                format_registry.clone(),
            )?)),
            listing_table_paths: vec![],
            client: self.client(),
            table_info: self.table_info(),
            logical_schema: self.schema(),
            scan_schema: self.schema(),
            file_schema: self.schema(),
            primary_keys: self.primary_keys().to_vec(),
            range_partitions: self.range_partitions().to_vec(),
            pushdown_filters,
            io_config,
            vector_index_configs:
                crate::vector_index::parse_vector_index_from_table_properties(
                    &self.table_info().properties,
                )
                .unwrap_or_default(),
            text_index_configs:
                crate::text_index::parse_text_index_from_table_properties(
                    &self.table_info().properties,
                )
                .unwrap_or_default(),
            format_registry,
            deferred_commit: None,
            pending_definition: false,
            read_snapshot: None,
            read_snapshot_explicit: false,
            read_snapshot_strict: false,
        }))
    }

    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    pub fn client(&self) -> MetaDataClientRef {
        self.client.clone()
    }

    pub fn table_info(&self) -> Arc<TableInfo> {
        self.table_info.clone()
    }

    pub fn primary_keys(&self) -> &Vec<String> {
        &self.primary_keys
    }

    pub fn range_partitions(&self) -> &Vec<String> {
        &self.range_partitions
    }

    pub fn hash_bucket_num(&self) -> Result<usize> {
        let mut tmp = self
            .properties
            .hash_bucket_num
            .as_ref()
            .unwrap_or(&String::from("1"))
            .parse::<isize>()?;
        tmp = tmp.max(1);
        Ok(tmp as usize)
    }

    pub fn table_namespace(&self) -> &str {
        &self.table_info.table_namespace
    }

    /// Rebuild every vector index shard of this table from scratch (fresh
    /// k-means over all active data files), ignoring the configured
    /// `rebuild_mode`/`max_delta_ratio`.  Returns the number of rebuilt
    /// shards.
    pub async fn rebuild_vector_index(&self) -> Result<usize> {
        crate::vector_index::rebuild_vector_index_for_table(
            &self.client,
            &self.table_info,
            &self.primary_keys,
            SecretMap::new(),
        )
        .await
    }

    /// Drop the vector index of this table (or of selected columns).
    ///
    /// This is the DataFusion/Rust table-level API; the Python binding uses
    /// the same core through `lakesoul_datafusion::vector_index`.
    pub async fn drop_vector_index(
        &self,
        options: crate::vector_index::DropVectorIndexOptions,
    ) -> Result<crate::vector_index::DropVectorIndexReport> {
        crate::vector_index::drop_vector_index_for_table(
            &self.client,
            &self.table_info,
            &HashMap::new(),
            options,
        )
        .await
    }

    /// Sweep objects left behind by a failed/deferred vector-index drop.
    /// Tombstones are kept; an explicit rebuild clears them.
    pub async fn gc_dropped_vector_index_objects(
        &self,
    ) -> Result<crate::vector_index::DropGcReport> {
        crate::vector_index::gc_dropped_vector_index_objects(
            &self.client,
            self.table_name(),
            self.table_namespace(),
            &HashMap::new(),
        )
        .await
    }

    /// Rebuild every text index shard of this table from scratch (all active
    /// data files re-read into fresh splits), ignoring the configured
    /// `rebuild_mode`/`max_delta_ratio`.  Returns the number of rebuilt
    /// shards.
    pub async fn rebuild_text_index(&self) -> Result<usize> {
        crate::text_index::rebuild_text_index_for_table(
            &self.client,
            &self.table_info,
            &self.primary_keys,
            SecretMap::new(),
        )
        .await
    }

    pub fn schema(&self) -> SchemaRef {
        self.table_schema.clone()
    }

    /// Publish every partition produced by one writer flush in one metadata
    /// transaction. Either all partitions become visible together, or none
    /// does.
    #[instrument(skip_all)]
    pub async fn commit_flush_result(&self, result: Vec<FlushOutput>) -> Result<()> {
        let partition_desc_and_files_map =
            partitioned_files_from_writer_flush_result(&result)?;
        let mut data_commit_info_list =
            Vec::with_capacity(partition_desc_and_files_map.len());

        // 处理分区文件映射
        for (partition_desc, file_list) in partition_desc_and_files_map {
            // 创建DataCommitInfo
            let data_commit_info = DataCommitInfo {
                table_id: self.table_info.table_id.clone(),
                partition_desc,
                pinned: false,
                commit_id: {
                    let (high, low) = Uuid::new_v4().as_u64_pair();
                    Some(lakesoul_metadata_proto::entity::Uuid { high, low })
                },
                file_ops: {
                    file_list
                        .into_iter()
                        .map(|res| DataFileOp {
                            file_op: FileOp::Add.into(),
                            path: res.file_path,
                            size: res.file_size,
                            file_exist_cols: res.file_exist_cols,
                        })
                        .collect()
                },
                commit_op: CommitOp::AppendCommit.into(),
                timestamp: Utc::now().timestamp_millis(),
                committed: false,
                domain: String::from("public"),
            };
            data_commit_info_list.push(data_commit_info);
        }

        if data_commit_info_list.is_empty() {
            return Ok(());
        }

        // 提交所有DataCommitInfo
        debug!("Committing DataCommitInfo={:?}", data_commit_info_list);
        let ids: Vec<(String, uuid::Uuid)> = data_commit_info_list
            .iter()
            .map(|commit| {
                let id = commit.commit_id.expect("commit id assigned above");
                (
                    commit.partition_desc.clone(),
                    uuid::Uuid::from_u64_pair(id.high, id.low),
                )
            })
            .collect();
        if let Err(error) = self
            .client
            .commit_data_commit_infos(data_commit_info_list)
            .await
        {
            if let Err(cleanup) = self
                .client
                .delete_staged_data_commit_infos(&self.table_info.table_id, &ids)
                .await
            {
                return Err(rootcause::report!(
                    datafusion::error::DataFusionError::Execution(format!(
                        "{error}; failed to delete staged metadata: {cleanup}"
                    ))
                )
                .into());
            }
            return Err(error.into());
        }

        Ok(())
    }
}

impl Display for LakeSoulTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.table_name)
    }
}

/// The result of the flush operation.
/// todo: maybe define in unproper place.
#[derive(Debug)]
struct FlushResult {
    /// The path of the file.
    file_path: String,
    /// The size of the file.
    file_size: i64,
    /// The columns of the file.
    file_exist_cols: String,
}

/// Get the partition description and the files from the writer flush result.
fn partitioned_files_from_writer_flush_result(
    flush_result: &Vec<FlushOutput>,
) -> Result<HashMap<String, Vec<FlushResult>>> {
    let mut partition_desc_and_files_map = HashMap::new();

    for output in flush_result {
        let flush_result = FlushResult {
            file_path: output.file_path.clone(),
            file_size: output.object_meta.size as i64,
            file_exist_cols: output.file_exist_cols.join(","),
        };

        partition_desc_and_files_map
            .entry(output.partition_desc.to_string())
            .or_insert_with(Vec::new)
            .push(flush_result);
    }

    Ok(partition_desc_and_files_map)
}
