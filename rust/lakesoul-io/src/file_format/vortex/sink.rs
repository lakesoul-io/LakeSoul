//! These codes are copy from vortex
//
// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use arrow_schema::DataType;
use arrow_schema::FieldRef;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion_common::DataFusionError;
use datafusion_common::Result as DFResult;
use datafusion_common::exec_datafusion_err;
use datafusion_common::internal_datafusion_err;
use datafusion_common_runtime::JoinSet;
use datafusion_common_runtime::SpawnedTask;
use datafusion_datasource::file_sink_config::FileSink;
use datafusion_datasource::file_sink_config::FileSinkConfig;
use datafusion_datasource::sink::DataSink;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::get_writer_schema;
use datafusion_execution::SendableRecordBatchStream;
use datafusion_execution::TaskContext;
use datafusion_physical_plan::DisplayAs;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::metrics::Count;
use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_physical_plan::metrics::MetricBuilder;
use datafusion_physical_plan::metrics::MetricCategory;
use datafusion_physical_plan::metrics::MetricsSet;
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::path::Path;
use tokio_stream::wrappers::ReceiverStream;
use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::arrow::ArrowSessionExt;
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::error::VortexResult;
use vortex::file::Footer as FileFooter;
use vortex::file::WriteOptionsSessionExt;
use vortex::file::WriteStrategyBuilder;
use vortex::file::WriteSummary;
use vortex::io::VortexWrite;
use vortex::io::object_store::ObjectStoreWrite;
use vortex::layout::layouts::compressed::CompressorPlugin;
use vortex::session::VortexSession;

use crate::config::{
    ColumnPolicy, DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES, DEFAULT_VECTOR_ROW_BLOCK_SIZE,
};

/// Drops the Arrow extension marker keys, keeping every other field metadata
/// (notably the LakeSoul `pg.*` markers).
fn strip_arrow_extensions(schema: SchemaRef) -> SchemaRef {
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .map(|field| {
            let mut metadata = field.metadata().clone();
            metadata.remove("ARROW:extension:name");
            metadata.remove("ARROW:extension:metadata");
            Arc::new(field.as_ref().clone().with_metadata(metadata))
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Effective write layout for one column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ColumnOverride {
    /// Whether the BtrBlocks compressor is applied to the column.
    compress: bool,
    /// Row block size override; `None` keeps the writer default.
    row_block_size: Option<usize>,
    /// Data block target bytes override; `None` keeps the writer default.
    data_block_target_bytes: Option<u64>,
}

fn is_blob_dtype(dtype: &DataType) -> bool {
    matches!(
        dtype,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

/// Resolve the effective layout of every column that deviates from the
/// defaults: binary/blob columns skip compression, vector columns get the small
/// random-access layout, and explicit policies override the row block size,
/// the data block target and compression.
fn resolve_column_overrides(
    schema: &SchemaRef,
    policies: &HashMap<String, ColumnPolicy>,
    vector_columns: &[String],
    vector_row_block_size: usize,
    vector_data_block_target_bytes: u64,
) -> HashMap<String, ColumnOverride> {
    let mut overrides = HashMap::new();
    for field in schema.fields() {
        let name = field.name();
        let policy = policies.get(name);
        let is_vector = vector_columns.iter().any(|column| column == name);
        let default_compress = !is_blob_dtype(field.data_type());
        let compress = policy
            .and_then(|policy| policy.compress)
            .unwrap_or(default_compress);
        let row_block_size = policy
            .and_then(|policy| policy.row_block_size)
            .or(is_vector.then_some(vector_row_block_size));
        let data_block_target_bytes = policy
            .and_then(|policy| policy.data_block_target_bytes)
            .or(is_vector.then_some(vector_data_block_target_bytes));
        let default_override = ColumnOverride {
            compress: true,
            row_block_size: None,
            data_block_target_bytes: None,
        };
        let effective = ColumnOverride {
            compress,
            row_block_size,
            data_block_target_bytes,
        };
        if effective != default_override {
            overrides.insert(name.clone(), effective);
        }
    }
    overrides
}

/// A compressor that returns the chunk unchanged, disabling compression for
/// one column while keeping the rest of the layout pipeline.
fn no_compression_compressor() -> impl CompressorPlugin {
    |chunk: &ArrayRef, _ctx: &mut ExecutionCtx| -> VortexResult<ArrayRef> {
        Ok(chunk.clone())
    }
}

pub struct VortexSink {
    config: FileSinkConfig,
    schema: SchemaRef,
    session: VortexSession,
    is_compact: bool,
    /// Global row block size override; `None` keeps the Vortex writer default.
    row_block_size: Option<usize>,
    /// Global data block target override; `None` keeps the Vortex writer default.
    data_block_target_bytes: Option<u64>,
    /// Effective per-column write layout, keyed by column name.
    column_overrides: HashMap<String, ColumnOverride>,
    /// The Mutex is only used to allow inserting to HashMap from behind borrowed reference in DataSink::write_all.
    written: Arc<parking_lot::Mutex<HashMap<Path, FileFooter>>>,

    metrics: ExecutionPlanMetricsSet,
    rows_written: Count,
    bytes_written: Count,
}

impl VortexSink {
    /// schema without partition columns
    pub fn new(
        session: VortexSession,
        config: FileSinkConfig,
        schema: SchemaRef,
        is_compact: bool,
        row_block_size: Option<usize>,
        data_block_target_bytes: Option<u64>,
        vector_row_block_size: Option<usize>,
        vector_data_block_target_bytes: Option<u64>,
        vector_columns: &[String],
        column_policies: &HashMap<String, ColumnPolicy>,
    ) -> Self {
        let column_overrides = resolve_column_overrides(
            &schema,
            column_policies,
            vector_columns,
            vector_row_block_size
                .or(row_block_size)
                .unwrap_or(DEFAULT_VECTOR_ROW_BLOCK_SIZE),
            vector_data_block_target_bytes
                .or(data_block_target_bytes)
                .unwrap_or(DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES),
        );

        let metrics = ExecutionPlanMetricsSet::new();
        let rows_written = MetricBuilder::new(&metrics)
            .with_category(MetricCategory::Rows)
            .global_counter("rows_written");
        let bytes_written = MetricBuilder::new(&metrics)
            .with_category(MetricCategory::Bytes)
            .global_counter("bytes_written");
        Self {
            config,
            schema,
            session,
            is_compact,
            row_block_size,
            data_block_target_bytes,
            column_overrides,
            written: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            metrics,
            rows_written,
            bytes_written,
        }
    }

    /// Build the write strategy: the Vortex default layout (or the global
    /// overrides), optionally with the compact compressor, plus per-column
    /// overrides for vector columns, policy columns and blobs.
    fn write_strategy(&self) -> Arc<dyn vortex::layout::LayoutStrategy> {
        // The custom strategy replaces the default one, which would normally
        // restrict BtrBlocks schemes to the encodings permitted by the
        // session's enabled editions. Mirror that filtering here; otherwise
        // the compressor can pick an encoding such as `fastlanes.delta` that
        // the serialization context then rejects with "Serialized array ID
        // ... not permitted by ctx" while writing the file.
        let make_builder = || {
            let compressor = if self.is_compact {
                // use zstd in block level
                BtrBlocksCompressorBuilder::from_session(&self.session).with_compact()
            } else {
                BtrBlocksCompressorBuilder::from_session(&self.session)
            };
            let mut builder = WriteStrategyBuilder::from_session(&self.session)
                .with_btrblocks_builder(compressor);
            if let Some(row_block_size) = self.row_block_size {
                builder = builder.with_row_block_size(row_block_size);
            }
            if let Some(data_block_target_bytes) = self.data_block_target_bytes {
                builder =
                    builder.with_data_block_target_bytes(Some(data_block_target_bytes));
            }
            builder
        };

        let mut builder = make_builder();
        for (column, policy) in &self.column_overrides {
            let mut column_builder = make_builder();
            if !policy.compress {
                column_builder =
                    column_builder.with_compressor(no_compression_compressor());
            }
            if let Some(row_block_size) = policy.row_block_size {
                column_builder = column_builder.with_row_block_size(row_block_size);
            }
            if let Some(data_block_target_bytes) = policy.data_block_target_bytes {
                column_builder = column_builder
                    .with_data_block_target_bytes(Some(data_block_target_bytes));
            }
            builder = builder.with_field_writer(
                vortex::dtype::FieldPath::from_name(column.as_str()),
                column_builder.build(),
            );
        }
        builder.build()
    }

    pub fn written(&self) -> HashMap<Path, FileFooter> {
        self.written.lock().clone()
    }
}

impl std::fmt::Debug for VortexSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VortexSink").finish()
    }
}

impl DisplayAs for VortexSink {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(f, "VortexSink")
            }
        }
    }
}

#[async_trait]
impl DataSink for VortexSink {
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    /// Returns the sink schema
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> DFResult<u64> {
        FileSink::write_all(self, data, context).await
    }
}

#[async_trait]
impl FileSink for VortexSink {
    fn config(&self) -> &FileSinkConfig {
        &self.config
    }

    async fn spawn_writer_tasks_and_join(
        &self,
        _context: &Arc<TaskContext>,
        demux_task: SpawnedTask<DFResult<()>>,
        mut file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> DFResult<u64> {
        let mut file_write_tasks: JoinSet<DFResult<(Path, WriteSummary)>> =
            JoinSet::new();
        // Vortex 0.97 validates that an Arrow extension marker matches the
        // file dtype. JSON columns keep their `pg.json` marker for the wire
        // layer, but the file stores plain UTF-8, so drop the Arrow extension
        // keys from the schema handed to Vortex.
        let writer_schema = strip_arrow_extensions(get_writer_schema(&self.config));
        let write_strategy = self.write_strategy();
        let dtype = self
            .session
            .arrow()
            .from_arrow_schema(&writer_schema)
            .map_err(|e| {
                exec_datafusion_err!(
                    "Failed to derive Vortex DType from writer schema: {e}"
                )
            })?;

        // TODO(adamg):
        // 1. We can probably be better at signaling how much memory we're consuming (potentially when reading too), see ParquetSink::spawn_writer_tasks_and_join.
        while let Some((path, rx)) = file_stream_rx.recv().await {
            let session = self.session.clone();
            let object_store = Arc::clone(&object_store);

            // We need to spawn work because there's a dependency between the different files. If one file has too many batches buffered,
            // the demux task might deadlock itself.
            let arrow_session = session.clone();
            let import_schema = Arc::clone(&writer_schema);
            let dtype = dtype.clone();
            let write_strategy = Arc::clone(&write_strategy);
            file_write_tasks.spawn(async move {
                let stream = ReceiverStream::new(rx).map(move |rb| {
                    arrow_session
                        .arrow()
                        .from_arrow_record_batch(rb, &import_schema)
                });

                let stream_adapter = ArrayStreamAdapter::new(dtype, stream);

                let mut object_writer = ObjectStoreWrite::new(object_store, &path.path)
                    .await
                    .map_err(|e| {
                        exec_datafusion_err!("Failed to create ObjectStoreWrite: {e}")
                    })?;

                let write_options = session
                    .write_options()
                    .with_strategy(Arc::clone(&write_strategy));

                let summary = write_options
                    .write(&mut object_writer, stream_adapter)
                    .await
                    .map_err(|e| {
                        exec_datafusion_err!("Failed to write Vortex file: {e}")
                    })?;

                object_writer.shutdown().await.map_err(|e| {
                    exec_datafusion_err!("Failed to shutdown Vortex writer: {e}")
                })?;

                Ok((path.path, summary))
            });
        }

        let mut row_count = 0;

        while let Some(result) = file_write_tasks.join_next().await {
            match result {
                Ok(r) => {
                    let (path, summary) = r?;

                    let rows = summary.row_count();
                    row_count += rows;

                    self.rows_written
                        .add(usize::try_from(rows).unwrap_or(usize::MAX));
                    self.bytes_written
                        .add(usize::try_from(summary.size()).unwrap_or(usize::MAX));

                    let mut written_files = self.written.lock();
                    match written_files.entry(path.clone()) {
                        Entry::Occupied(_) => {
                            return Err(internal_datafusion_err!(
                                "duplicate entry detected for partitioned file {path}"
                            ));
                        }
                        Entry::Vacant(entry) => {
                            entry.insert(summary.footer().clone());
                        }
                    };
                    drop(written_files);

                    tracing::info!(path = %path, "Successfully written file");
                }
                Err(e) => {
                    if e.is_panic() {
                        std::panic::resume_unwind(e.into_panic());
                    } else {
                        unreachable!();
                    }
                }
            }
        }

        demux_task
            .join_unwind()
            .await
            .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;

        Ok(row_count)
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::Field;
    use arrow_schema::Schema;

    use super::*;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    8,
                ),
                false,
            ),
            Field::new("frame", DataType::Binary, false),
            Field::new("clip", DataType::LargeBinary, false),
        ]))
    }

    #[test]
    fn blob_columns_are_the_only_default_overrides() {
        let overrides = resolve_column_overrides(
            &test_schema(),
            &HashMap::new(),
            &[],
            DEFAULT_VECTOR_ROW_BLOCK_SIZE,
            DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES,
        );

        // Without vector columns, row block size and data block target are
        // global (the write strategy), so plain columns carry no override.
        assert!(!overrides.contains_key("id"));
        assert!(!overrides.contains_key("embedding"));
        assert_eq!(
            overrides.get("frame"),
            Some(&ColumnOverride {
                compress: false,
                row_block_size: None,
                data_block_target_bytes: None,
            })
        );
        assert_eq!(
            overrides.get("clip"),
            Some(&ColumnOverride {
                compress: false,
                row_block_size: None,
                data_block_target_bytes: None,
            })
        );
    }

    #[test]
    fn explicit_policies_override_defaults() {
        let policies = HashMap::from([
            (
                "frame".to_string(),
                ColumnPolicy {
                    compress: Some(true),
                    row_block_size: None,
                    data_block_target_bytes: None,
                },
            ),
            (
                "embedding".to_string(),
                ColumnPolicy {
                    compress: None,
                    row_block_size: Some(2048),
                    data_block_target_bytes: Some(4096),
                },
            ),
            (
                "id".to_string(),
                ColumnPolicy {
                    compress: None,
                    row_block_size: Some(64),
                    data_block_target_bytes: None,
                },
            ),
        ]);

        let overrides = resolve_column_overrides(
            &test_schema(),
            &policies,
            &["embedding".to_string()],
            DEFAULT_VECTOR_ROW_BLOCK_SIZE,
            DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES,
        );

        // Re-enabling compression equals the global default, so no field
        // override is emitted for `frame`.
        assert!(!overrides.contains_key("frame"));
        assert_eq!(
            overrides.get("embedding"),
            Some(&ColumnOverride {
                compress: true,
                row_block_size: Some(2048),
                data_block_target_bytes: Some(4096),
            })
        );
        assert_eq!(
            overrides.get("id"),
            Some(&ColumnOverride {
                compress: true,
                row_block_size: Some(64),
                data_block_target_bytes: None,
            })
        );
        assert_eq!(
            overrides.get("clip"),
            Some(&ColumnOverride {
                compress: false,
                row_block_size: None,
                data_block_target_bytes: None,
            })
        );
    }

    #[test]
    fn vector_columns_get_the_small_layout_by_default() {
        let overrides = resolve_column_overrides(
            &test_schema(),
            &HashMap::new(),
            &["embedding".to_string()],
            DEFAULT_VECTOR_ROW_BLOCK_SIZE,
            DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES,
        );

        assert_eq!(
            overrides.get("embedding"),
            Some(&ColumnOverride {
                compress: true,
                row_block_size: Some(DEFAULT_VECTOR_ROW_BLOCK_SIZE),
                data_block_target_bytes: Some(DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES),
            })
        );
        assert!(
            !overrides.contains_key("id"),
            "non-vector columns must keep the writer defaults"
        );
    }
}
