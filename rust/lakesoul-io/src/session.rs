// SPDX-FileCopyrightText: 2025 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::iter::zip;
use std::sync::{Arc, LazyLock};

use arrow_schema::{DataType, Schema, SchemaBuilder, SchemaRef};
use datafusion::config::SpillCompression;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::QueryPlanner;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::optimizer::simplify_expressions::SimplifyExpressions;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::prelude::SessionContext;
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, ScalarValue, Statistics, ToDFSchema,
    config::{ConfigNonZeroUsize, TableOptions},
    project_schema,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSource;
use datafusion_datasource::{ListingTableUrl, PartitionedFile, TableSchema};
use datafusion_execution::cache::TableScopedPath;
use datafusion_execution::cache::cache_manager::CacheManagerConfig;
use datafusion_execution::cache::cache_manager::{CachedFileList, CachedFileMetadata};
use datafusion_execution::cache::default_cache::DefaultCache;
use datafusion_execution::config::SessionConfig;
use datafusion_execution::memory_pool::{FairSpillPool, GreedyMemoryPool, MemoryPool};
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_execution::runtime_env::RuntimeEnvBuilder;
use datafusion_execution::{TaskContext, runtime_env::RuntimeEnv};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::registry::{ExtensionTypeRegistryRef, MemoryExtensionTypeRegistry};
use datafusion_expr::utils::conjunction;
use datafusion_expr::{
    AggregateUDF, Cast, Expr, HigherOrderUDF, LogicalPlan, Operator, ScalarUDF,
    TableProviderFilterPushDown, WindowUDF, binary_expr,
};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_session::{CatalogProviderList, EmptyCatalogProviderList, Session};
use object_store::ObjectMeta;
use rootcause::prelude::ResultExt;
use rootcause::{Report, report};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::OnceCell;

use crate::byte_size;
use crate::config::LakeSoulIOConfig;
use crate::file_format::{
    LakeSoulFormatRegistry, PhysicalFormat, compute_project_column_indices,
    flatten_file_scan_config_for_format, merge_schema_refs,
};
use crate::helpers::get_file_object_meta;
use crate::helpers::transform::uniform_schema;
use crate::physical_plan::empty_schema::EmptyScanCountExec;
use crate::physical_plan::merge::{MergeParquetExec, MergeScanInput, MergeSource};
use crate::pk_locator;
use crate::utils::random_str;

// Define the global static runtime
pub static GLOBAL_RUNTIME: LazyLock<Arc<Runtime>> = LazyLock::new(|| {
    let threads = std::env::var("LAKESOUL_IO_WORKER_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4); // Default to 4
    info!("global tokio runtime threads: {}", threads);
    Arc::new(
        Builder::new_multi_thread()
            .worker_threads(threads) // Customize as needed
            .max_blocking_threads(threads * 4)
            .enable_all()
            .build()
            .expect("Failed to create global runtime"),
    )
});

static GLOBAL_META_CACHE: LazyLock<CacheManagerConfig> = LazyLock::new(|| {
    let file_meta_cache_limit = std::env::var("LAKESOUL_IO_FILE_META_CACHE_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    info!("file metadata cache limit: {}", file_meta_cache_limit);
    if file_meta_cache_limit == 0 {
        CacheManagerConfig::default().with_metadata_cache_limit(0)
    } else {
        CacheManagerConfig::default()
            .with_list_files_cache(Some(Arc::new(
                DefaultCache::<TableScopedPath, CachedFileList>::new_with_ttl(1024, None)
                    .with_name("DefaultListFilesCache"),
            )))
            .with_file_statistics_cache(Some(Arc::new(
                DefaultCache::<TableScopedPath, CachedFileMetadata>::new(1024)
                    .with_name("DefaultFileStatisticsCache"),
            )))
            .with_file_metadata_cache(Some(Arc::new(DefaultCache::new(
                file_meta_cache_limit,
            ))))
            .with_metadata_cache_limit(file_meta_cache_limit)
    }
});

/// Creates a new session context
///
/// # Arguments
///
/// * `config` - A mutable reference to the LakeSoulIOConfig instance
///
/// # Returns
///
/// A new SessionContext instance
#[deprecated(since = "3.1.0", note = "Use lakesoul session")]
pub fn create_session_context(
    config: &mut LakeSoulIOConfig,
) -> Result<SessionContext, Report> {
    create_session_context_with_planner(config, None)
}

/// Creates a new session context with a specific query planner
///
/// # Arguments
///
/// * `config` - A mutable reference to the LakeSoulIOConfig instance
/// * `planner` - An optional Arc<dyn QueryPlanner + Send + Sync> instance
///
/// # Returns
///
/// A new SessionContext instance
#[deprecated(since = "3.1.0", note = "Use lakesoul session")]
pub fn create_session_context_with_planner(
    config: &mut LakeSoulIOConfig,
    planner: Option<Arc<dyn QueryPlanner + Send + Sync>>,
) -> Result<SessionContext, Report> {
    let mut sess_conf = SessionConfig::default()
        .with_batch_size(config.batch_size)
        .with_parquet_pruning(true)
        .with_information_schema(true)
        .with_create_default_catalog_and_schema(true);

    sess_conf
        .options_mut()
        .optimizer
        .enable_round_robin_repartition = false; // if true, the record_batches poll from stream become unordered
    sess_conf.options_mut().optimizer.prefer_hash_join = false; //if true, panicked at 'range end out of bounds'
    sess_conf.options_mut().execution.parquet.pushdown_filters =
        config.file_filter_pushdown();
    sess_conf.options_mut().execution.target_partitions = 1;
    sess_conf.options_mut().execution.parquet.dictionary_enabled = Some(false);
    sess_conf
        .options_mut()
        .execution
        .parquet
        .schema_force_view_types = false;

    let mut runtime_conf = RuntimeEnvBuilder::new();
    if let Some(pool_size) = config.pool_size() {
        let memory_pool = FairSpillPool::new(pool_size);
        runtime_conf = runtime_conf.with_memory_pool(Arc::new(memory_pool));
    }
    runtime_conf = runtime_conf.with_cache_manager(GLOBAL_META_CACHE.clone());
    let runtime = runtime_conf.build()?;

    // firstly, parse default fs if exist
    let default_fs = config
        .object_store_options
        .get("fs.defaultFS")
        .or_else(|| config.object_store_options.get("fs.default.name"))
        .cloned();
    if let Some(fs) = default_fs {
        config.default_fs = fs.clone();
        info!("NativeIO register default fs {}", fs);
        crate::object_store::register_object_store(&fs, config, &runtime)?;
    };

    if !config.prefix.is_empty() {
        let prefix = config.prefix.clone();
        info!("NativeIO register prefix fs {}", prefix);
        let normalized_prefix =
            crate::object_store::register_object_store(&prefix, config, &runtime)?;
        config.prefix = normalized_prefix;
    } else if let Ok(warehouse_prefix) = std::env::var("LAKESOUL_WAREHOUSE_PREFIX") {
        info!("NativeIO register warehouse prefix {}", warehouse_prefix);
        let normalized_prefix = crate::object_store::register_object_store(
            &warehouse_prefix,
            config,
            &runtime,
        )?;
        config.prefix = normalized_prefix;
    }
    debug!("prefix: {}", &config.prefix);

    // register object store(s) for input/output files' path
    // and replace file names with default fs concatenated if exist
    let files = config.files.clone();
    let normalized_filenames = files
        .into_iter()
        .map(|file_name| {
            crate::object_store::register_object_store(&file_name, config, &runtime)
        })
        .collect::<Result<Vec<String>, Report>>()?;
    config.files = normalized_filenames;
    info!("NativeIO normalized file names: {:?}", config.files);
    info!("NativeIO final config: {:?}", config);

    let builder = SessionStateBuilder::new()
        .with_config(sess_conf)
        .with_runtime_env(Arc::new(runtime));
    let builder = if let Some(planner) = planner {
        builder.with_query_planner(planner)
    } else {
        builder
    };
    // create session context
    // only keep projection/filter rules as others are unnecessary
    let state = builder
        .with_analyzer_rules(vec![Arc::new(TypeCoercion {})])
        .with_optimizer_rules(vec![
            Arc::new(PushDownFilter {}),
            Arc::new(OptimizeProjections {}),
            Arc::new(SimplifyExpressions {}),
        ])
        .with_physical_optimizer_rules(vec![Arc::new(ProjectionPushdown {})])
        .build();

    Ok(SessionContext::new_with_state(state))
}
pub struct LakeSoulIOSession {
    // mutable part
    io_config: LakeSoulIOConfig,
    execution_props: ExecutionProps,
    inner: Arc<IOSessionInner>,
    /// Table-level format options of the session that created this adapter.
    table_options: TableOptions,
}

struct ListingMetas {
    entries: Vec<(ListingTableUrl, ObjectMeta, MergeSource)>,
}

struct FormatScanGroup {
    object_store_url: ObjectStoreUrl,
    physical_format: PhysicalFormat,
    entries: Vec<(ObjectMeta, MergeSource)>,
}

impl FormatScanGroup {
    fn partition_files(&self) -> Vec<PartitionedFile> {
        self.entries
            .iter()
            .map(|(meta, _)| meta.clone().into())
            .collect()
    }
}

/// Immutable session resources. Consumer registries are borrowed through the
/// task context rather than copied again for each lazy execution lane.
struct IOSessionInner {
    pub session_id: String,
    pub session_config: SessionConfig,
    pub runtime_env: Arc<RuntimeEnv>,
    pub scalar_functions: HashMap<String, Arc<ScalarUDF>>,
    pub higher_order_functions: HashMap<String, Arc<HigherOrderUDF>>,
    pub aggregate_functions: HashMap<String, Arc<AggregateUDF>>,
    pub window_functions: HashMap<String, Arc<WindowUDF>>,
    pub extension_type_registry: ExtensionTypeRegistryRef,
    pub consumer_context: Option<Arc<TaskContext>>,
    pub listing_metas: OnceCell<ListingMetas>,
    pub file_format: OnceCell<Arc<LakeSoulFormatRegistry>>,
    pub file_schema: OnceCell<Arc<Schema>>,
    pub partition_schema: OnceCell<Arc<Schema>>,
    pub table_schema: OnceCell<Arc<TableSchema>>,
}
// SAFETY: every field of `IOSessionInner` is `Send + Sync`, enforced by the
// `io_session_inner_fields_are_send_sync` test below. Hand-written impls stop
// rustc from re-proving the whole DataFusion session type graph in every async
// method that captures this type.
unsafe impl Send for IOSessionInner {}
unsafe impl Sync for IOSessionInner {}

impl LakeSoulIOSession {
    pub fn try_new(io_config: LakeSoulIOConfig) -> Result<Self, Report> {
        Self::try_new_with_memory_pool(io_config, None)
    }

    /// Build an IO session that shares an externally owned memory pool.
    ///
    /// The pool bounds the DataFusion spill/sort reservations of every writer
    /// created from this session. Callers that build several writers (for
    /// example a parallel initial snapshot) pass the same pool to all of them
    /// so their combined memory stays within one process-wide limit.
    pub fn try_new_with_memory_pool(
        mut io_config: LakeSoulIOConfig,
        external_memory_pool: Option<Arc<dyn MemoryPool>>,
    ) -> Result<Self, Report> {
        info!("Initializing from io config: {:?}", io_config);
        let mut sess_conf = SessionConfig::default()
            .with_batch_size(io_config.batch_size)
            .with_parquet_pruning(true)
            .with_information_schema(true)
            .with_create_default_catalog_and_schema(true);
        // optimizer
        sess_conf
            .options_mut()
            .optimizer
            .enable_round_robin_repartition = false; // if true, the record_batches poll from stream become unordered
        sess_conf.options_mut().optimizer.prefer_hash_join = false; //if true, panicked at 'range end out of bounds'
        // execution
        sess_conf.options_mut().execution.parquet.pushdown_filters =
            io_config.file_filter_pushdown();
        sess_conf.options_mut().execution.target_partitions = 1;
        sess_conf.options_mut().execution.parquet.dictionary_enabled = Some(false);
        sess_conf
            .options_mut()
            .execution
            .parquet
            .schema_force_view_types = false;

        // runtime
        let mut runtime_conf = RuntimeEnvBuilder::new();
        runtime_conf = runtime_conf.with_cache_manager(GLOBAL_META_CACHE.clone());
        if let Some(pool_size) = io_config.pool_size() {
            // for now all is default
            sess_conf.options_mut().execution.spill_compression =
                SpillCompression::Uncompressed;
            let reserve_bytes = (pool_size / 50).min(byte_size!("10mb"));
            sess_conf
                .options_mut()
                .execution
                .sort_spill_reservation_bytes = reserve_bytes;
            sess_conf
                .options_mut()
                .execution
                .sort_in_place_threshold_bytes = byte_size!("4mb");
            // this is used in df's reparition
            sess_conf.options_mut().execution.max_spill_file_size_bytes =
                ConfigNonZeroUsize::try_new(byte_size!("256mb"))
                    .expect("non-zero max_spill_file_size_bytes");
            runtime_conf =
                runtime_conf.with_max_temp_directory_size(byte_size!("100G") as u64);
            let dir = io_config
                .pool_dir()
                .unwrap_or("/tmp/lakesoul/spill".to_string());
            std::fs::create_dir_all(&dir)?;
            runtime_conf = runtime_conf.with_temp_file_path(&dir);

            let mem_pool = external_memory_pool
                .clone()
                .unwrap_or_else(|| Arc::new(GreedyMemoryPool::new(pool_size)));

            runtime_conf = runtime_conf.with_memory_pool(mem_pool);

            info!(
                "NativeIO spill config with directory {}, pool size {}, \
                 flush limit {:?}, sort spill reserve bytes {}",
                dir,
                pool_size,
                io_config.mem_limit(),
                reserve_bytes
            );
        } else if let Some(mem_pool) = external_memory_pool {
            runtime_conf = runtime_conf.with_memory_pool(mem_pool);
        }

        let runtime = runtime_conf.build()?;
        // firstly, parse default fs if exist
        let default_fs = io_config
            .object_store_options
            .get("fs.defaultFS")
            .or_else(|| io_config.object_store_options.get("fs.default.name"))
            .cloned();
        if let Some(fs) = default_fs {
            io_config.default_fs = fs.clone();
            info!("NativeIO register default fs {}", fs);
            crate::object_store::register_object_store(&fs, &mut io_config, &runtime)?;
        };

        if !io_config.prefix.is_empty() {
            let prefix = io_config.prefix.clone();
            info!("NativeIO register prefix fs {}", prefix);
            let normalized_prefix = crate::object_store::register_object_store(
                &prefix,
                &mut io_config,
                &runtime,
            )?;
            io_config.prefix = normalized_prefix;
        } else if let Ok(warehouse_prefix) = std::env::var("LAKESOUL_WAREHOUSE_PREFIX") {
            info!("NativeIO register warehouse prefix {}", warehouse_prefix);
            let normalized_prefix = crate::object_store::register_object_store(
                &warehouse_prefix,
                &mut io_config,
                &runtime,
            )?;
            io_config.prefix = normalized_prefix;
        }

        // register object store(s) for input/output files' path
        // and replace file names with default fs concatenated if exist
        let files = io_config.files.clone();
        let normalized_filenames = files
            .into_iter()
            .map(|file_name| {
                crate::object_store::register_object_store(
                    &file_name,
                    &mut io_config,
                    &runtime,
                )
            })
            .collect::<Result<Vec<String>, Report>>()?;
        io_config.files = normalized_filenames;
        info!("NativeIO normalized file names: {:?}", io_config.files);
        info!("NativeIO final config\n{:?}", io_config);
        let table_options =
            TableOptions::default_from_session_config(sess_conf.options());
        let inner = IOSessionInner {
            session_id: random_str(8),
            session_config: sess_conf,
            runtime_env: Arc::new(runtime),
            scalar_functions: HashMap::new(),
            higher_order_functions: HashMap::new(),
            aggregate_functions: HashMap::new(),
            window_functions: HashMap::new(),
            consumer_context: None,
            extension_type_registry: Arc::new(MemoryExtensionTypeRegistry::new_empty()),
            listing_metas: OnceCell::new(),
            file_format: OnceCell::new(),
            file_schema: OnceCell::new(),
            partition_schema: OnceCell::new(),
            table_schema: OnceCell::new(),
        };
        Ok(Self {
            io_config,
            inner: Arc::new(inner),
            execution_props: ExecutionProps::new(),
            table_options,
        })
    }

    /// this api is prepared for `lakesoul-datafusion` only
    ///
    /// The adapter keeps the consumer's function registries: a plan or
    /// predicate built through this session must see the same UDFs the
    /// consumer registered, and [`TaskContext`]s derived from it must carry
    /// them, too. The extension type registry is DataFusion's default, since a
    /// [`TaskContext`] does not carry one.
    pub fn from_plain_config_and_context(
        io_config: LakeSoulIOConfig,
        task_ctx: Arc<TaskContext>,
    ) -> Self {
        let table_options = TableOptions::default_from_session_config(
            task_ctx.session_config().options(),
        );
        let inner = Arc::new(IOSessionInner {
            session_id: task_ctx.session_id(),
            session_config: task_ctx.session_config().clone(),
            runtime_env: task_ctx.runtime_env(),
            scalar_functions: HashMap::new(),
            higher_order_functions: HashMap::new(),
            aggregate_functions: HashMap::new(),
            window_functions: HashMap::new(),
            consumer_context: Some(task_ctx),
            extension_type_registry: Arc::new(MemoryExtensionTypeRegistry::new_empty()),
            listing_metas: OnceCell::new(),
            file_format: OnceCell::new(),
            file_schema: OnceCell::new(),
            partition_schema: OnceCell::new(),
            table_schema: OnceCell::new(),
        });
        Self {
            io_config,
            inner,
            execution_props: ExecutionProps::new(),
            table_options,
        }
    }

    pub fn io_config(&self) -> &LakeSoulIOConfig {
        &self.io_config
    }

    pub fn io_config_mut(&mut self) -> &mut LakeSoulIOConfig {
        &mut self.io_config
    }

    pub fn execution_props_mut(&mut self) -> &mut ExecutionProps {
        &mut self.execution_props
    }

    async fn io_listing_metas(&self) -> Result<&ListingMetas, Report> {
        self.inner
            .listing_metas
            .get_or_try_init(|| async {
                let table_paths = self
                    .io_config()
                    .files
                    .iter()
                    .map(ListingTableUrl::parse)
                    .collect::<Result<Vec<_>>>()?;
                let object_metas = get_file_object_meta(self, &table_paths).await?;
                let config = self.io_config();
                let bypass = config.is_compacted();
                let entries = zip(table_paths, object_metas)
                    .zip(&config.files)
                    .enumerate()
                    .map(|(i, ((path, meta), file))| {
                        let source = MergeSource::from_file_path(i, file, bypass);
                        (path, meta, source)
                    })
                    .collect();
                Ok::<ListingMetas, Report>(ListingMetas { entries })
            })
            .await
    }

    async fn io_file_format(&self) -> Result<&Arc<LakeSoulFormatRegistry>, Report> {
        self.inner
            .file_format
            .get_or_try_init(|| async {
                let file_format = Arc::new(LakeSoulFormatRegistry::new(
                    self.io_config().clone(),
                    self.config_options()
                        .execution
                        .parquet
                        .schema_force_view_types,
                )?);
                Ok::<Arc<LakeSoulFormatRegistry>, Report>(file_format)
            })
            .await
    }

    /// Split the listed files into runs of one object store and physical
    /// format, in listing order.
    ///
    /// Adjacent runs preserve listing order for callers of `scan_configs`.
    /// Merge plans also retain the original precedence on each input.
    fn format_scan_groups(
        &self,
        listing_metas: &ListingMetas,
        registry: &LakeSoulFormatRegistry,
    ) -> Result<Vec<FormatScanGroup>, Report> {
        let mut groups: Vec<FormatScanGroup> = vec![];

        for (table_path, object_meta, source) in &listing_metas.entries {
            let object_store_url = table_path.object_store();
            let physical_format =
                registry.physical_format_for_path(object_meta.location.as_ref())?;

            if let Some(group) = groups.last_mut().filter(|group| {
                group.object_store_url == object_store_url
                    && group.physical_format == physical_format
            }) {
                group.entries.push((object_meta.clone(), *source));
            } else {
                groups.push(FormatScanGroup {
                    object_store_url,
                    physical_format,
                    entries: vec![(object_meta.clone(), *source)],
                });
            }
        }

        Ok(groups)
    }

    /// Per-file scan configs for a row-level primary-key lookup.
    ///
    /// This mirrors the scan projection of [`Self::scan`] but skips filters,
    /// CDC predicates and index-candidate injection.  The returned configs
    /// keep the table's commit order, one file per config, so a persistent
    /// [`crate::pk_locator::LookupSource`] can drive one merge input per file.
    pub async fn lookup_scan_configs(
        &self,
    ) -> crate::Result<(Vec<FileScanConfig>, SchemaRef)> {
        let scan_schema = self.io_table_schema().await?.table_schema().clone();
        let configs = self.scan_configs(scan_schema.clone()).await?;
        Ok((configs, scan_schema))
    }

    /// Per-file scan configs projected to `target_schema`.
    ///
    /// Like [`Self::lookup_scan_configs`], this skips filters, CDC predicates
    /// and index candidates, and returns one config per input file in commit
    /// order.  The caller can therefore drive one merge input per file and
    /// recover which file contributed each surviving row.
    pub async fn scan_configs(
        &self,
        target_schema: SchemaRef,
    ) -> crate::Result<Vec<FileScanConfig>> {
        let listing_metas = self.io_listing_metas().await?;
        if listing_metas.entries.is_empty() {
            return Ok(Vec::new());
        }
        let table_schema = self.io_table_schema().await?;
        let scan_schema = target_schema;
        let registry = self.io_file_format().await?;
        let format_groups = self.format_scan_groups(listing_metas, registry)?;
        let statistics = Statistics::new_unknown(scan_schema.as_ref());
        let partition_schema = self.io_partition_schema().await?.clone();
        let mut configs = Vec::new();
        for group in format_groups {
            let file_format = registry.file_format(group.physical_format);
            let source = file_format.file_source(table_schema.as_ref().clone());
            let files = group.partition_files();
            let scan_config = FileScanConfigBuilder::new(group.object_store_url, source)
                .with_file_groups(vec![
                    FileGroup::new(files).with_statistics(Arc::new(statistics.clone())),
                ])
                .with_file_compression_type(
                    registry.file_compression_type(group.physical_format),
                )
                .with_statistics(statistics.clone())
                .build();
            let flattened = flatten_file_scan_config_for_format(
                self,
                file_format,
                scan_config,
                self.io_config.primary_keys_slice(),
                &self.io_config.cdc_column(),
                partition_schema.clone(),
                scan_schema.clone(),
            )
            .await?;
            configs.extend(flattened);
        }
        Ok(configs)
    }

    async fn io_file_schema(&self) -> Result<&Arc<Schema>, Report> {
        self.inner
            .file_schema
            .get_or_try_init(|| async {
                let listing_metas = self.io_listing_metas().await?;
                if listing_metas.entries.is_empty() {
                    return Ok::<Arc<Schema>, Report>(Arc::new(Schema::empty()));
                }

                let registry = self.io_file_format().await?;
                let mut schemas = vec![];
                for group in self.format_scan_groups(listing_metas, registry)? {
                    let store = self
                        .runtime_env()
                        .object_store(group.object_store_url.clone())?;
                    let metas: Vec<_> =
                        group.entries.into_iter().map(|(meta, _)| meta).collect();
                    let schema = registry
                        .file_format(group.physical_format)
                        .infer_schema(self, &store, &metas)
                        .await?;
                    schemas.push(schema);
                }
                let schema = merge_schema_refs(schemas)?;

                Ok::<Arc<Schema>, Report>(schema)
            })
            .await
    }

    async fn io_partition_schema(&self) -> Result<&Arc<Schema>, Report> {
        self.inner
            .partition_schema
            .get_or_try_init(|| async {
                // weired
                // let mut builder =
                //     SchemaBuilder::from(self.io_config.partition_schema().as_ref());
                let mut builder = SchemaBuilder::from(Schema::empty());
                let target_schema = self.io_config().target_schema();
                let ranges = self.io_config().range_partitions_slice().iter();
                // weired
                // .chain(self.io_config().default_column_value.keys());
                for range in ranges {
                    let f = target_schema
                        .field_with_name(range)
                        .context("partition not in taget schema")?;
                    builder.try_merge(&Arc::new(f.clone()))?;
                }

                Ok(Arc::new(builder.finish()))
            })
            .await
    }

    async fn io_table_schema(&self) -> Result<&Arc<TableSchema>, Report> {
        self.inner
            .table_schema
            .get_or_try_init(|| async {
                let target_schema = if self.io_config().inferring_schema {
                    SchemaRef::new(Schema::empty())
                } else {
                    uniform_schema(self.io_config().target_schema())
                };

                // Range partition columns are appended by `TableSchema`
                // from `table_partition_cols`; keeping them in the target
                // schema would add them twice and make a predicate on such a
                // column ambiguous.
                let range_partitions = &self.io_config().range_partitions;
                let mut builder = SchemaBuilder::new();
                for field in target_schema.fields() {
                    if !range_partitions.iter().any(|column| column == field.name()) {
                        builder.push(field.clone());
                    }
                }

                // Resolve the schema (all files schema)
                let file_schema = self.io_file_schema().await?;

                for f in file_schema.fields() {
                    // in file schema but not in target schema
                    if target_schema.field_with_name(f.name()).is_err() {
                        builder.try_merge(f)?;
                    }
                }

                // weired
                let table_partition_cols = self
                    .io_partition_schema()
                    .await?
                    .fields()
                    .into_iter()
                    .map(Clone::clone)
                    .collect();
                debug!("partition: {:?}", table_partition_cols);
                // table schema: Target Schema Union File Schema
                Ok::<Arc<TableSchema>, Report>(Arc::new(TableSchema::new(
                    SchemaRef::new(builder.finish()),
                    table_partition_cols,
                )))
            })
            .await
    }

    /// origin logic
    pub async fn get_table_schema(&self) -> Result<TableSchema, Report> {
        let listing_metas = self.io_listing_metas().await?;
        if listing_metas.entries.is_empty() {
            warn!("No valid files found");
            return Ok(TableSchema::from_file_schema(Arc::new(Schema::empty())));
        }
        Ok(self.io_table_schema().await?.as_ref().clone())
    }

    /// Return projected table schema
    pub fn compute_table_schema(
        &self,
        file_schema: SchemaRef,
    ) -> Result<TableSchema, Report> {
        let target_schema = if self.io_config.inferring_schema {
            SchemaRef::new(Schema::empty())
        } else {
            uniform_schema(self.io_config.target_schema())
        };

        let range_partitions = &self.io_config.range_partitions;
        let mut builder = SchemaBuilder::new();
        for field in target_schema.fields() {
            if !range_partitions.iter().any(|column| column == field.name()) {
                builder.push(field.clone());
            }
        }
        // O(n^2), n is the number of fields in the file_schema
        for field in file_schema.fields() {
            if target_schema.field_with_name(field.name()).is_err() {
                // in file schema but not in target schema
                builder.try_merge(field)?;
            }
        }

        let table_partition_cols = self
            .io_config
            .range_partitions
            .iter()
            .map(|col| {
                Ok(
                    Arc::new(target_schema.field_with_name(col)?.clone()), // in schema
                )
            })
            .collect::<Result<Vec<_>>>()?;

        let file_schema = Arc::new(builder.finish());
        Ok(TableSchema::new(file_schema, table_partition_cols))
    }

    #[instrument(skip(self))]
    async fn compute_projection_indices(
        &self,
        table_schema: &Arc<Schema>,
        filter_expr: Option<&Expr>,
    ) -> Result<Option<Vec<usize>>, Report> {
        let target_schema = self.io_config().target_schema();

        let name_to_index: HashMap<&str, usize> = table_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), i))
            .collect();

        // 2. 使用 HashSet 收集所有需要的物理列索引（利用其去重特性）
        let mut required_indices = BTreeSet::new();

        // 2a. 添加 Target Schema 需要的列
        for field in target_schema.fields() {
            if let Some(&idx) = name_to_index.get(field.name().as_str()) {
                required_indices.insert(idx);
            }
            // 注意：如果 target 里的列不在物理 table_schema 里，
            // 说明它是分区列或空列，不需要在这里放入物理 Scan 索引。
        }

        // 2b. 如果有 filter，提取 filter 引用的列并加入并集
        if let Some(expr) = filter_expr {
            let mut filter_columns = HashSet::new();
            // 提取表达式中引用的所有列
            datafusion_expr::utils::expr_to_columns(expr, &mut filter_columns)?;

            for col in filter_columns {
                if let Some(&idx) = name_to_index.get(col.name.as_str()) {
                    required_indices.insert(idx);
                }
            }
        }

        let indices: Vec<usize> = required_indices.into_iter().collect();

        if indices.is_empty() {
            return Ok(Some(vec![]));
        }

        if indices.len() == table_schema.fields().len()
            && indices.iter().enumerate().all(|(i, &idx)| i == idx)
        {
            Ok(None)
        } else {
            Ok(Some(indices))
        }
    }

    fn compute_output_projection_indices(
        &self,
        input_schema: &Schema,
    ) -> Result<Option<Vec<usize>>, Report> {
        let output_schema = self.io_config().target_schema();
        let mut indices = Vec::with_capacity(output_schema.fields().len());

        for field in output_schema.fields() {
            indices.push(input_schema.index_of(field.name())?);
        }

        if indices.is_empty() {
            return if input_schema.fields().is_empty() {
                Ok(None)
            } else {
                Ok(Some(vec![]))
            };
        }

        if indices.len() == input_schema.fields().len()
            && indices.iter().enumerate().all(|(i, &idx)| i == idx)
        {
            Ok(None)
        } else {
            Ok(Some(indices))
        }
    }

    /// Classifies each filter by whether it can be pushed down to the file source.
    ///
    /// We intentionally **never** return [`TableProviderFilterPushDown::Exact`].
    /// Our file-level pushdown (Parquet row filter, Vortex row filter) uses
    /// statistics-based pruning (min/max, bloom filters, page skipping) that is
    /// best-effort: it can skip entire files or row groups, but does **not**
    /// guarantee that every returned row satisfies the predicate. Returning
    /// `Exact` would instruct DataFusion to omit its own `FilterExec`, which
    /// would silently produce incorrect results when the file-level filter
    /// misses rows.
    ///
    /// ## Filter classification rules
    ///
    /// **Without primary keys** (append-only / no merge-on-read):
    /// - If `file_filter_pushdown` is enabled → all filters return `Inexact`.
    ///   The predicate is pushed to the file reader as an optimization, and
    ///   DataFusion still applies a `FilterExec` on top for correctness.
    /// - If disabled → all filters return `Unsupported`. DataFusion handles
    ///   filtering entirely on its own.
    ///
    /// **With primary keys** (merge-on-read / CDC tables):
    /// - Filters whose columns are all primary key columns → `Inexact` (if
    ///   `file_filter_pushdown` is enabled). Primary key filters benefit from
    ///   file-level pruning because our file naming scheme encodes key ranges.
    /// - All other filters → `Unsupported`. Non-key column filters are
    ///   unreliable for file-level pruning in merge-on-read scenarios because
    ///   a single file may contain both base and incremental data with
    ///   different column statistics.
    ///
    /// The second rule is what makes index pushdown safe: an index search may
    /// inject a `pk IN (...)` candidate filter (see `crate::index::candidate`),
    /// but never a non-key predicate. A pushed non-key predicate could drop a
    /// newer version before the merge while an older matching version
    /// survives, returning stale data; `tests/mor_filter_pushdown_test.rs`
    /// pins this.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        if self.io_config().primary_keys.is_empty() {
            if self.io_config().file_filter_pushdown() {
                Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
            } else {
                Ok(vec![
                    TableProviderFilterPushDown::Unsupported;
                    filters.len()
                ])
            }
        } else {
            // O(n*m), n = number of filters, m = number of primary keys
            filters
                .iter()
                .map(|f| {
                    let cols = f.column_refs();
                    if self.io_config().file_filter_pushdown()
                        && cols
                            .iter()
                            .all(|col| self.io_config().primary_keys.contains(&col.name))
                    {
                        Ok(TableProviderFilterPushDown::Inexact)
                    } else {
                        Ok(TableProviderFilterPushDown::Unsupported)
                    }
                })
                .collect()
        }
    }

    #[instrument(skip(self))]
    pub async fn build_physical_plan(
        &mut self,
        filters: Vec<Expr>,
        key_candidates: Option<&[lakesoul_vector::IndexKey]>,
    ) -> Result<Arc<dyn ExecutionPlan>, Report> {
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_phase = std::time::Instant::now();
        let listing_metas = self.io_listing_metas().await?;
        let listing_ms = t_phase.elapsed().as_secs_f64() * 1000.0;

        if listing_metas.entries.is_empty() {
            debug!("empty exec");
            return Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))));
        }

        let t_phase = std::time::Instant::now();
        let format_registry = self.io_file_format().await?;
        let format_groups = self.format_scan_groups(listing_metas, format_registry)?;
        let table_schema = self.io_table_schema().await?;
        let schema_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
        let statistics = Statistics::new_unknown(table_schema.table_schema());

        // Explicit IVM contribution keys encode a prefix of the primary key;
        // vector-index candidates encode the full key.  The fingerprint must
        // describe the columns actually carried by the candidates.
        let explicit_columns = self.io_config.explicit_pk_columns_slice();
        let key_columns: Vec<String> = if explicit_columns.is_empty() {
            self.io_config.primary_keys_slice().to_vec()
        } else {
            explicit_columns.to_vec()
        };
        let expected_key_kind = crate::index::key::KeyLayout::from_schema(
            table_schema.table_schema().as_ref(),
            &key_columns,
        )?
        .kind_hash();

        // Row-level key candidates (`pk = v` / `pk IN (...)`, or a finite
        // prefix of a composite key) let the scan fetch only the matching rows
        // instead of reading the key columns of every file.  The set is a
        // superset of the matching rows; the filters above the scan still run
        // for correctness.  Only key prefixes are used: payload predicates
        // cannot be pushed into a merge-on-read scan.
        let key_constraint = if !self.io_config.explicit_pk_keys_slice().is_empty() {
            // Exact tuples were supplied: do not rebuild them from IN lists.
            None
        } else {
            let primary_keys = self.io_config.primary_keys_slice();
            let fields = primary_keys
                .iter()
                .filter_map(|pk| {
                    table_schema
                        .file_schema()
                        .field_with_name(pk)
                        .ok()
                        .map(|field| (pk.clone(), field.data_type().clone()))
                })
                .collect::<Vec<_>>();
            if fields.len() == primary_keys.len() {
                pk_locator::extract_key_constraints_with_cap(
                    &filters,
                    &fields,
                    self.io_config.max_pk_candidates(),
                )
            } else {
                None
            }
        };

        // 1. Classify filters into Inexact (pushdown-capable) and Unsupported.
        // We never return Exact because our file-level pushdown (Parquet row filter,
        // Vortex filter) is best-effort: it may skip files/pages but does not
        // guarantee complete row-level filtering. DataFusion must always apply a
        // FilterExec on top for correctness.
        let filter_refs = filters.iter().collect::<Vec<&Expr>>();
        let pushdown_res = self.supports_filters_pushdown(&filter_refs)?;

        let mut inexact_filters = vec![];
        let mut unsupported_filters = vec![];

        for (expr, res) in filters.into_iter().zip(pushdown_res) {
            match res {
                TableProviderFilterPushDown::Inexact => {
                    inexact_filters.push(expr);
                }
                TableProviderFilterPushDown::Unsupported => {
                    unsupported_filters.push(expr)
                }
                TableProviderFilterPushDown::Exact => {
                    // supports_filters_pushdown never returns Exact; if it did,
                    // we'd still treat it as Inexact for safety.
                    inexact_filters.push(expr);
                }
            }
        }

        // 2. All filters contribute to scan projection (columns needed for
        // filtering must be present in the scan output), and all filters must be
        // re-applied by DataFusion as FilterExec since our pushdown is Inexact.
        //
        // When a CDC change column is configured, merge-on-read tombstones
        // (`cdc_column == 'delete'`) must be dropped **after** the merge:
        // they are the newest version of a deleted key, so they have to take
        // part in the merge, but they must not reach the caller.  The
        // predicate is never pushed into the file scans (a delete tombstone
        // is not a row-level filter input).
        let cdc_predicate = cdc_delete_predicate(self.io_config.cdc_column());
        let all_predicates: Vec<Expr> = inexact_filters
            .iter()
            .chain(unsupported_filters.iter())
            .chain(cdc_predicate.iter())
            .cloned()
            .collect();
        let scan_projection_predicate = conjunction(all_predicates.iter().cloned());
        let remaining_predicate = conjunction(all_predicates.iter().cloned());

        // 3. Compute projection indices (target columns + all filter columns).
        // File sources need pushed filter columns in their scan projection, while
        // the final output projection is applied after filtering.
        let indices = self
            .compute_projection_indices(
                self.io_table_schema().await?.table_schema(),
                scan_projection_predicate.as_ref(),
            )
            .await?;

        let scan_schema = project_schema(table_schema.table_schema(), indices.as_ref())?;
        let merged_projection = compute_project_column_indices(
            table_schema.table_schema().clone(),
            scan_schema.clone(),
            self.io_config.primary_keys_slice(),
            &self.io_config.cdc_column(),
        );
        let merged_schema =
            project_schema(table_schema.table_schema(), merged_projection.as_ref())?;

        // 4. Prepare pushdown filters (Inexact only — pushed as optimization,
        //    DataFusion still re-applies them via FilterExec for correctness).
        let pushdown_filters: Vec<Expr> = inexact_filters;

        let pushdown_filter_expr = if let Some(expr) = conjunction(pushdown_filters) {
            let table_df_schema = table_schema.table_schema().clone().to_dfschema()?;
            let filter_expr = datafusion_physical_expr::create_physical_expr(
                &expr,
                &table_df_schema,
                self.execution_props(),
                &PhysicalPlanningContext::default(),
            )?;
            debug!("physical filter expr: {}", filter_expr);
            debug!("configs: {:?}", self.config_options());
            Some(filter_expr)
        } else {
            None
        };

        // 5. Build scan configs for every physical format group.
        let t_flatten = std::time::Instant::now();
        let mut flatten_configs = vec![];
        for group in format_groups {
            let file_format = format_registry.file_format(group.physical_format);
            let source = file_format.file_source(table_schema.as_ref().clone());
            let files = group.partition_files();
            let mut scan_config =
                FileScanConfigBuilder::new(group.object_store_url, source)
                    .with_file_groups(vec![
                        FileGroup::new(files)
                            .with_statistics(Arc::new(statistics.clone())),
                    ])
                    .with_file_compression_type(
                        format_registry.file_compression_type(group.physical_format),
                    )
                    .with_statistics(statistics.clone())
                    .with_projection_indices(indices.clone())?
                    .build();

            if let Some(filter_expr) = &pushdown_filter_expr {
                let res = scan_config.try_pushdown_filters(
                    vec![filter_expr.clone()],
                    self.config_options(),
                )?;
                match res.updated_node {
                    Some(sc) => {
                        debug!("apply new scan config");
                        debug!("pushdown:: {:?}", res.filters);
                        scan_config = sc
                            .downcast_ref::<FileScanConfig>()
                            .ok_or(report!("Failed to downcast FileScanConfig"))?
                            .clone();
                    }
                    None => {
                        debug!("no updated node")
                    }
                }
            }

            let group_flatten_configs = flatten_file_scan_config_for_format(
                self,
                file_format,
                scan_config,
                self.io_config.primary_keys_slice(),
                &self.io_config.cdc_column(),
                self.io_partition_schema().await?.clone(),
                scan_schema.clone(),
            )
            .await?;
            // Flattening restores the original file order after concurrent reads.
            if group_flatten_configs.len() != group.entries.len() {
                return Err(report!("unexpected file count after scan flattening"));
            }
            for (config, (meta, source)) in zip(group_flatten_configs, group.entries) {
                if config.file_groups[0].files()[0].path() != &meta.location {
                    return Err(report!("unexpected file order after scan flattening"));
                }
                flatten_configs.push(MergeScanInput { config, source });
            }
        }

        // 6. Merge all format-specific scan inputs with one LakeSoul merge path.
        // Index search candidates (encoded keys) and finite key constraints
        // from `pk = v` / `pk IN (...)` predicates replace the per-file scans
        // with row-level candidate inputs when the locator applies.
        let flatten_ms = t_flatten.elapsed().as_secs_f64() * 1000.0;
        let t_keys = std::time::Instant::now();
        let encoded_inputs = match key_candidates {
            Some(keys) if !keys.is_empty() => pk_locator::try_build_key_inputs_encoded(
                self,
                &self.io_config,
                &flatten_configs,
                &key_columns,
                expected_key_kind,
                keys,
            )
            .await
            .map_err(|error| report!(error))?,
            _ => None,
        };
        let candidate_inputs = match encoded_inputs {
            Some(inputs) => Some(inputs),
            None => match &key_constraint {
                Some(constraint) => pk_locator::try_build_key_inputs(
                    self,
                    &self.io_config,
                    &flatten_configs,
                    constraint,
                    // This path flattens every file of the query, so the
                    // query-wide row threshold applies as it is.
                    pk_locator::MIN_INDEX_ROWS,
                )
                .await
                .map_err(|error| report!(error))?,
                None => None,
            },
        };
        let keys_ms = t_keys.elapsed().as_secs_f64() * 1000.0;
        let t_merge = std::time::Instant::now();
        let inputs = candidate_inputs.unwrap_or_else(|| {
            flatten_configs
                .into_iter()
                .map(|scan| scan.into_input(self.io_config.primary_keys_slice()))
                .collect()
        });
        let merge_exec = Arc::new(MergeParquetExec::new_with_inputs(
            merged_schema.clone(),
            inputs,
            self.io_config.clone(),
            Arc::new(self.io_config.default_column_value.clone()),
        )?);
        let merge_ms = t_merge.elapsed().as_secs_f64() * 1000.0;
        if profile {
            tracing::debug!(
                listing_ms,
                schema_ms,
                flatten_ms,
                keys_ms,
                merge_ms,
                key_candidates = key_candidates.map(|keys| keys.len()).unwrap_or(0),
                "lake_soul io plan profile"
            );
        }
        let exec: Arc<dyn ExecutionPlan> =
            if scan_schema.fields().len() < merged_schema.fields().len() {
                let mut projection_expr = vec![];
                for field in scan_schema.fields() {
                    projection_expr.push((
                        datafusion::physical_expr::expressions::col(
                            field.name(),
                            &merged_schema,
                        )?,
                        field.name().clone(),
                    ));
                }
                Arc::new(ProjectionExec::try_new(projection_expr, merge_exec)?)
            } else {
                merge_exec
            };

        // 7. Apply remaining filters
        if let Some(expr) = remaining_predicate {
            let table_df_schema = exec.schema().to_dfschema()?;
            let predicate = datafusion_physical_expr::create_physical_expr(
                &expr,
                &table_df_schema,
                self.execution_props(),
                &PhysicalPlanningContext::default(),
            )?;

            let indices =
                self.compute_output_projection_indices(exec.schema().as_ref())?;

            match indices {
                Some(proj_indices) => {
                    if proj_indices.is_empty() {
                        debug!("use empty scan (count only)");
                        let filter_exec = FilterExec::try_new(predicate, exec)?;
                        let empty = EmptyScanCountExec::new(
                            Arc::new(Schema::empty()),
                            self.io_config().batch_size,
                            Arc::new(filter_exec),
                        );
                        Ok(Arc::new(empty))
                    } else {
                        debug!("filter scan with indices: {:?}", proj_indices);
                        let filter_exec = FilterExecBuilder::new(predicate, exec)
                            .apply_projection(Some(proj_indices))?
                            .build()?;
                        Ok(Arc::new(filter_exec))
                    }
                }
                None => {
                    debug!("filter scan");
                    let filter_exec = FilterExec::try_new(predicate, exec)?;
                    Ok(Arc::new(filter_exec))
                }
            }
        } else {
            let indices =
                self.compute_output_projection_indices(exec.schema().as_ref())?;

            match indices {
                Some(proj_indices) => {
                    if proj_indices.is_empty() {
                        debug!("use empty scan (count only)");
                        let empty = EmptyScanCountExec::new(
                            Arc::new(Schema::empty()),
                            self.io_config().batch_size,
                            exec,
                        );
                        Ok(Arc::new(empty))
                    } else {
                        debug!("project scan with indices: {:?}", proj_indices);
                        let exec_schema = exec.schema();
                        let mut projection_expr = vec![];
                        for field in self.io_config().target_schema().fields() {
                            projection_expr.push((
                                datafusion::physical_expr::expressions::col(
                                    field.name(),
                                    &exec_schema,
                                )?,
                                field.name().clone(),
                            ));
                        }
                        Ok(Arc::new(ProjectionExec::try_new(projection_expr, exec)?))
                    }
                }
                None => {
                    debug!("merge scan");
                    Ok(exec)
                }
            }
        }
    }

    /// create a new session with a new io config
    /// io_config must valid
    pub fn with_io_config(&self, io_config: LakeSoulIOConfig) -> Self {
        Self {
            io_config,
            execution_props: self.execution_props.clone(),
            inner: self.inner.clone(),
            table_options: self.table_options.clone(),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn set_logged_pool(&mut self) {
        let mem_pool = self.inner.runtime_env.memory_pool.clone();
        let memory_pool = crate::mem::pool::LoggedMemoryPool::new(
            mem_pool,
            std::num::NonZeroUsize::new(5).unwrap(),
        );
        let runtime_builder =
            RuntimeEnvBuilder::from_runtime_env(&self.inner.runtime_env)
                .with_memory_pool(Arc::new(memory_pool));

        let inner = Arc::get_mut(&mut self.inner).unwrap();
        inner.runtime_env = runtime_builder.build_arc().unwrap();
    }
}

#[async_trait::async_trait]
impl Session for LakeSoulIOSession {
    fn session_id(&self) -> &str {
        &self.inner.session_id
    }

    fn config(&self) -> &SessionConfig {
        &self.inner.session_config
    }

    fn catalog_list(&self) -> Arc<dyn CatalogProviderList> {
        Arc::new(EmptyCatalogProviderList)
    }

    async fn create_physical_plan(
        &self,
        _logical_plan: &LogicalPlan,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(
            "lakesoul session unsupported".into(),
        ))
    }
    fn create_physical_expr(
        &self,
        expr: Expr,
        df_schema: &DFSchema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        // Predicate adaptation builds physical expressions from logical ones;
        // this session's execution properties and the default expression
        // planners are all that is needed for the expressions a scan carries.
        datafusion_physical_expr::create_physical_expr(
            &expr,
            df_schema,
            &self.execution_props,
            &PhysicalPlanningContext::default(),
        )
    }

    fn scalar_functions(&self) -> &HashMap<String, Arc<ScalarUDF>> {
        self.inner
            .consumer_context
            .as_ref()
            .map_or(&self.inner.scalar_functions, |context| {
                context.scalar_functions()
            })
    }

    fn aggregate_functions(&self) -> &HashMap<String, Arc<AggregateUDF>> {
        self.inner
            .consumer_context
            .as_ref()
            .map_or(&self.inner.aggregate_functions, |context| {
                context.aggregate_functions()
            })
    }

    fn window_functions(&self) -> &HashMap<String, Arc<WindowUDF>> {
        self.inner
            .consumer_context
            .as_ref()
            .map_or(&self.inner.window_functions, |context| {
                context.window_functions()
            })
    }

    fn higher_order_functions(&self) -> &HashMap<String, Arc<HigherOrderUDF>> {
        self.inner
            .consumer_context
            .as_ref()
            .map_or(&self.inner.higher_order_functions, |context| {
                context.higher_order_functions()
            })
    }

    fn extension_type_registry(&self) -> &ExtensionTypeRegistryRef {
        &self.inner.extension_type_registry
    }

    fn runtime_env(&self) -> &Arc<RuntimeEnv> {
        &self.inner.runtime_env
    }

    fn execution_props(&self) -> &ExecutionProps {
        &self.execution_props
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn table_options(&self) -> &TableOptions {
        &self.table_options
    }

    fn table_options_mut(&mut self) -> &mut TableOptions {
        &mut self.table_options
    }

    fn task_ctx(&self) -> Arc<TaskContext> {
        Arc::new(TaskContext::from(self))
    }
}

impl From<&LakeSoulIOSession> for TaskContext {
    fn from(value: &LakeSoulIOSession) -> Self {
        TaskContext::new(
            None,
            value.session_id().to_string(),
            value.config().clone(),
            value.scalar_functions().clone(),
            value.higher_order_functions().clone(),
            value.aggregate_functions().clone(),
            value.window_functions().clone(),
            Arc::clone(value.runtime_env()),
        )
    }
}

/// `cdc_column != 'delete'`, applied after the merge-on-read merge so that
/// CDC delete tombstones are dropped without leaving the merge.
///
/// The column is cast to `Utf8` before comparison: inferred scans (for example
/// Vortex files, which infer text as `Utf8View`, or `LargeUtf8` columns) would
/// otherwise compare `Utf8View != Utf8` and fail at execution time.
///
/// Returns `None` when the table has no CDC change column.
fn cdc_delete_predicate(cdc_column: String) -> Option<Expr> {
    if cdc_column.is_empty() {
        return None;
    }
    let change_column = Expr::Cast(Cast::new(
        Box::new(Expr::Column(Column::new_unqualified(cdc_column))),
        DataType::Utf8,
    ));
    Some(binary_expr(
        change_column,
        Operator::NotEq,
        Expr::Literal(ScalarValue::Utf8(Some("delete".to_string())), None),
    ))
}

#[cfg(test)]
mod tests {
    use crate::config::LakeSoulIOConfigBuilder;

    use super::*;

    /// Keeps the hand-written `Send`/`Sync` impls above honest: if a field is
    /// changed to a non-`Send` or non-`Sync` type, this test fails to compile.
    #[test]
    fn io_session_inner_fields_are_send_sync() {
        fn assert_send_sync<T: Send + Sync + ?Sized>() {}
        assert_send_sync::<String>();
        assert_send_sync::<SessionConfig>();
        assert_send_sync::<RuntimeEnv>();
        assert_send_sync::<HashMap<String, Arc<ScalarUDF>>>();
        assert_send_sync::<HashMap<String, Arc<HigherOrderUDF>>>();
        assert_send_sync::<HashMap<String, Arc<AggregateUDF>>>();
        assert_send_sync::<HashMap<String, Arc<WindowUDF>>>();
        assert_send_sync::<ExtensionTypeRegistryRef>();
        assert_send_sync::<Option<Arc<TaskContext>>>();
        assert_send_sync::<OnceCell<ListingMetas>>();
        assert_send_sync::<OnceCell<Arc<LakeSoulFormatRegistry>>>();
        assert_send_sync::<OnceCell<Arc<Schema>>>();
        assert_send_sync::<OnceCell<Arc<TableSchema>>>();
    }

    #[test]
    fn test_path_normalize() {
        let conf = LakeSoulIOConfigBuilder::new()
            .with_files(vec![
                "file:///some/absolute/local/file1",
                "/some/absolute/local/file2",
            ])
            .build();
        let session = LakeSoulIOSession::try_new(conf).unwrap();
        let io_config = session.io_config();
        assert_eq!(
            io_config.files,
            vec![
                "file:///some/absolute/local/file1".to_string(),
                "file:///some/absolute/local/file2".to_string(),
            ]
        );
        assert_eq!(io_config.max_file_size, None);
        assert_eq!(io_config.max_row_group_size, 250000);
        assert_eq!(io_config.max_row_group_num_values, 2147483647);
        assert_eq!(io_config.prefetch_size, 1);
        assert!(!io_config.file_filter_pushdown());
    }
}
