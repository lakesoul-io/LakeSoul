// SPDX-FileCopyrightText: 2025 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! LakeSoul Writer Module
//!
//! This module provides functionality for writing data to LakeSoul tables.
//! It supports writing data to Parquet files and includes features like
//! dynamic partitioning, sorting.
//!
//! # Examples
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use arrow_array::{Int64Array, RecordBatch};
//! use arrow_schema::{DataType, Field, Schema};
//! use lakesoul_io::config::LakeSoulIOConfig;
//! use lakesoul_io::writer::SyncSendableMutableLakeSoulWriter;
//!
//! let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
//! let record_batch = RecordBatch::try_new(
//!     schema.clone(),
//!     vec![Arc::new(Int64Array::from_iter_values([1_i64, 2, 3]))],
//! )
//! .unwrap();
//!
//! let config = LakeSoulIOConfig::builder()
//!     .with_file("path/to/file.parquet")
//!     .with_schema(schema)
//!     .with_hash_bucket_num("1")
//!     .build();
//!
//! let runtime = tokio::runtime::Runtime::new().unwrap();
//! let mut writer =
//!     SyncSendableMutableLakeSoulWriter::from_io_config(config, runtime).unwrap();
//! writer.write_batch(record_batch).unwrap();
//! writer.flush_and_close().unwrap();
//! ```
use std::borrow::Borrow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion_common::config::TableParquetOptions;
use datafusion_common::parquet_config::DFParquetCompression;
use datafusion_datasource::{
    ListingTableUrl,
    file_groups::FileGroup,
    file_sink_config::{FileOutputMode, FileSink, FileSinkConfig},
};
use datafusion_datasource_parquet::ParquetSink;
use datafusion_expr::dml::InsertOp;
use rootcause::{bail, report};
use tokio::runtime::Runtime;
use tokio::sync::Mutex;

use crate::Result;
use crate::config::{IOSchema, LakeSoulIOConfig};
use crate::file_format::{PhysicalFormat, vortex::VortexSink, vortex_scan_session};
use crate::helpers::get_batch_memory_size;
use crate::helpers::transform::uniform_schema;
use crate::session::LakeSoulIOSession;
use crate::utils::random_str;
use crate::writer::async_writer::FlushOutput;
use async_writer::{
    AsyncBatchWriter, FileSinkWriter, PartitioningAsyncWriter, RollingAsyncWriter,
    SortAsyncWriter, rolling_settings,
};

pub mod async_writer;

pub type SendableWriter = Box<dyn AsyncBatchWriter + Send>;

pub async fn create_writer_with_io_config(
    io_config: LakeSoulIOConfig,
) -> Result<Box<dyn AsyncBatchWriter + Send>> {
    // An explicit output file path cannot be reused by multiple rolling
    // windows; leave those callers on the single-file writer.
    if !io_config.files.is_empty() {
        let io_session = Arc::new(LakeSoulIOSession::try_new(io_config)?);
        return create_writer(io_session).await;
    }
    let (rolling_rows, rolling_bytes) = rolling_settings(&io_config);
    let dynamic_partition = io_config.use_dynamic_partition;
    let mut io_config = io_config;
    io_config.file_rolling_rows = rolling_rows;
    io_config.file_rolling_bytes = rolling_bytes;
    let io_session = Arc::new(LakeSoulIOSession::try_new(io_config)?);
    // The partitioning writer now owns rolling per bucket: a global rolling
    // wrapper would rerun repartitioning and sorting for every window and
    // multiply the output files by the bucket count.
    if dynamic_partition || (rolling_rows == 0 && rolling_bytes == 0) {
        return create_writer(io_session).await;
    }
    Ok(Box::new(RollingAsyncWriter::with_limits(
        io_session,
        rolling_rows,
        rolling_bytes,
    )?))
}

pub async fn create_writer(
    io_session: Arc<LakeSoulIOSession>,
) -> Result<Box<dyn AsyncBatchWriter + Send>> {
    let io_config = io_session.io_config().clone();
    // if aux sort cols exist, we need to adjust the schema of final writer
    // to exclude all aux sort cols
    let writer_schema: SchemaRef = if !io_config.aux_sort_cols.is_empty() {
        let schema = io_config.target_schema.0.clone();
        // O(nm), n = number of target schema fields, m = number of aux sort cols
        let proj_indices = schema
            .fields
            .iter()
            .filter(|f| !io_config.aux_sort_cols.contains(f.name()))
            .map(|f| {
                schema
                    .index_of(f.name().as_str())
                    .map_err(|_| report!("Failed to find index of column: {}", f.name()))
            })
            .collect::<Result<Vec<usize>>>()?;
        Arc::new(schema.project(proj_indices.borrow())?)
    } else {
        io_config.target_schema.0.clone()
    };

    let mut writer_io_config = io_config.clone();
    let writer: Box<dyn AsyncBatchWriter + Send> = if io_config.use_dynamic_partition {
        info!("use partitioning writer");
        Box::new(PartitioningAsyncWriter::try_new(io_session.clone())?)
    } else if !writer_io_config.primary_keys.is_empty()
        && !writer_io_config.keep_ordering()
    {
        // no need to keep row order
        // sort primary key table
        writer_io_config.target_schema = IOSchema(uniform_schema(writer_schema));
        // use prefix to generate file path
        if writer_io_config.files.is_empty() && !writer_io_config.prefix().is_empty() {
            writer_io_config.files = vec![format!(
                "{}/part-{}_{:0>4}.{}",
                writer_io_config.prefix(),
                random_str(16),
                writer_io_config.hash_bucket_id(),
                writer_io_config.physical_format()?.extension()
            )];
        }
        let writer =
            create_leaf_writer(Arc::new(io_session.with_io_config(writer_io_config)))?;
        // use original config
        info!("use sort writer");
        Box::new(SortAsyncWriter::try_new(writer, io_session.clone())?)
    } else {
        // else multipart
        writer_io_config.target_schema = IOSchema(uniform_schema(writer_schema));
        // use prefix to generate file path
        if writer_io_config.files.is_empty() && !writer_io_config.prefix().is_empty() {
            writer_io_config.files = vec![format!(
                "{}/part-{}_{:0>4}.{}",
                writer_io_config.prefix(),
                random_str(16),
                writer_io_config.hash_bucket_id(),
                writer_io_config.physical_format()?.extension()
            )];
        }
        let writer =
            create_leaf_writer(Arc::new(io_session.with_io_config(writer_io_config)))?;
        info!("use file sink writer");
        writer
    };
    Ok(writer)
}

pub(crate) fn create_leaf_writer(
    io_session: Arc<LakeSoulIOSession>,
) -> Result<SendableWriter> {
    let io_config = io_session.io_config();
    let file_path = io_config
        .files
        .last()
        .ok_or(report!("wrong number of file names provided for writer"))?
        .clone();
    let physical_format = io_config.physical_format()?;
    let file_schema = file_schema_from_io_config(io_config)?;
    let table_path = ListingTableUrl::parse(&file_path)?;

    let sink_config = FileSinkConfig {
        original_url: file_path,
        object_store_url: table_path.object_store(),
        file_group: FileGroup::default(),
        table_paths: vec![table_path],
        output_schema: file_schema.clone(),
        table_partition_cols: vec![], // already cleaned by parent writer
        insert_op: InsertOp::Append,
        keep_partition_by_columns: false,
        file_extension: physical_format.extension().to_string(),
        file_output_mode: FileOutputMode::SingleFile,
    };

    let sink: Arc<dyn FileSink> = match physical_format {
        PhysicalFormat::Parquet => {
            Arc::new(ParquetSink::new(sink_config, parquet_options(io_config)))
        }
        PhysicalFormat::Vortex => Arc::new(VortexSink::new(
            vortex_scan_session(),
            sink_config,
            file_schema,
            false,
            io_config.vortex_row_block_size(),
            io_config.vortex_data_block_target_bytes(),
            io_config.vortex_vector_row_block_size(),
            io_config.vortex_vector_data_block_target_bytes(),
            io_config.vector_columns_slice(),
            io_config.column_policies(),
        )),
        PhysicalFormat::VortexCompact => Arc::new(VortexSink::new(
            vortex_scan_session(),
            sink_config,
            file_schema,
            true,
            io_config.vortex_row_block_size(),
            io_config.vortex_data_block_target_bytes(),
            io_config.vortex_vector_row_block_size(),
            io_config.vortex_vector_data_block_target_bytes(),
            io_config.vector_columns_slice(),
            io_config.column_policies(),
        )),
    };

    Ok(Box::new(FileSinkWriter::try_new(
        sink,
        physical_format,
        io_session,
    )?))
}

fn file_schema_from_io_config(io_config: &LakeSoulIOConfig) -> Result<SchemaRef> {
    let schema = uniform_schema(io_config.target_schema.0.clone());
    let range_partitions = io_config.range_partitions_slice();

    if range_partitions.is_empty() {
        return Ok(schema);
    }

    let mut projection = Vec::new();

    for (idx, field) in schema.fields().iter().enumerate() {
        if !range_partitions.contains(field.name()) {
            projection.push(idx);
        }
    }

    Ok(Arc::new(schema.project(&projection)?))
}

fn parquet_options(io_config: &LakeSoulIOConfig) -> TableParquetOptions {
    let mut options = TableParquetOptions::default();
    let field_count = uniform_schema(io_config.target_schema.0.clone())
        .fields()
        .len()
        .max(1);
    let max_row_group_size = if io_config.max_row_group_size * field_count
        > io_config.max_row_group_num_values
    {
        io_config
            .batch_size
            .max(io_config.max_row_group_num_values / field_count)
    } else {
        io_config.max_row_group_size
    };

    options.global.write_batch_size = io_config.batch_size;
    options.global.max_row_group_size = max_row_group_size;
    options.global.compression = Some(DFParquetCompression::Zstd(1));
    options.global.dictionary_enabled = Some(false);
    options
}

/// Used by FFI
///
/// inner is sort writer
/// multipart writer
pub struct SyncSendableMutableLakeSoulWriter {
    runtime: Arc<Runtime>,
    schema: SchemaRef,
    io_session: Arc<LakeSoulIOSession>,
    /// The in-progress file writer if any
    in_progress: Option<Arc<Mutex<SendableWriter>>>,
    flush_results: Vec<FlushOutput>,
}

impl SyncSendableMutableLakeSoulWriter {
    #[instrument(skip(io_config, runtime))]
    pub fn from_io_config(io_config: LakeSoulIOConfig, runtime: Runtime) -> Result<Self> {
        let io_session = Arc::new(LakeSoulIOSession::try_new(io_config)?);
        Self::try_new(io_session, runtime)
    }

    pub fn try_new(io_session: Arc<LakeSoulIOSession>, runtime: Runtime) -> Result<Self> {
        let runtime = Arc::new(runtime);
        runtime.clone().block_on(async move {
            let mut new_io_config = io_session.io_config().clone();

            let writer = create_writer(io_session.clone()).await?;
            let schema = writer.schema();

            if let Some(max_file_size) = new_io_config.max_file_size_option() {
                new_io_config.max_file_size = Some(max_file_size);
            } else if let Some(mem_limit) = new_io_config.mem_limit() {
                new_io_config.max_file_size = Some(mem_limit as u64);
            }
            info!("Set max file size {:?}", new_io_config.max_file_size);

            Ok(SyncSendableMutableLakeSoulWriter {
                in_progress: Some(Arc::new(Mutex::new(writer))),
                runtime,
                schema,
                io_session: Arc::new(io_session.with_io_config(new_io_config)),
                flush_results: vec![],
            })
        })
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn io_config(&self) -> &LakeSoulIOConfig {
        self.io_session.io_config()
    }

    // blocking method for writer record batch.
    // since the underlying multipart upload would accumulate buffers
    // and upload concurrently in background, we only need blocking method here
    // for ffi callers
    pub fn write_batch(&mut self, record_batch: RecordBatch) -> Result<()> {
        let runtime = self.runtime.clone();

        if record_batch.num_rows() == 0 {
            runtime.block_on(
                async move { self.write_batch_async(record_batch, false).await },
            )
        } else {
            runtime.block_on(
                async move { self.write_batch_async(record_batch, false).await },
            )
        }
    }

    #[instrument(skip(self, record_batch))]
    async fn write_batch_async(
        &mut self,
        record_batch: RecordBatch,
        do_spill: bool,
    ) -> Result<()> {
        debug!(record_batch_row=?record_batch.num_rows());
        let io_config = self.io_config();
        if let Some(max_file_size) = io_config.max_file_size {
            // if max_file_size is set, we need to split batch into multiple files
            let in_progress_writer = match &mut self.in_progress {
                Some(writer) => writer,
                x => x.insert(Arc::new(Mutex::new(
                    create_writer(self.io_session.clone()).await?,
                ))),
            };
            let mut guard = in_progress_writer.lock().await;

            let batch_memory_size = get_batch_memory_size(&record_batch)? as u64;
            let batch_rows = record_batch.num_rows() as u64;
            // If exceeds max_file_size, split batch
            // TODO consider compression
            if !do_spill && guard.buffered_size() + batch_memory_size > max_file_size {
                let to_write = (batch_rows * (max_file_size - guard.buffered_size()))
                    / batch_memory_size;
                if to_write + 1 < batch_rows {
                    let to_write = to_write as usize + 1;
                    let a = record_batch.slice(0, to_write);
                    let b =
                        record_batch.slice(to_write, record_batch.num_rows() - to_write);
                    drop(guard);
                    Box::pin(self.write_batch_async(a, true)).await?;
                    return Box::pin(self.write_batch_async(b, false)).await;
                }
            }
            guard.write_record_batch(record_batch).await?;

            if do_spill {
                drop(guard);
                if let Some(writer) = self.in_progress.take() {
                    let inner_writer = match Arc::try_unwrap(writer) {
                        Ok(inner) => inner,
                        Err(_) => bail!("Cannot get ownership of inner writer"),
                    };
                    let writer = inner_writer.into_inner();
                    let results = writer.flush_and_close().await?;
                    self.flush_results.extend(results);
                }
            }
            Ok(())
        } else if let Some(inner_writer) = &self.in_progress {
            let inner_writer = inner_writer.clone();
            let mut writer = inner_writer.lock().await;
            writer.write_record_batch(record_batch).await
        } else {
            Err(report!("Invalid state of inner writer"))
        }
    }

    /// Flush all pending data and return the files produced by this writer.
    #[instrument(skip(self), err)]
    pub fn finish(self) -> Result<Vec<FlushOutput>> {
        let Self {
            runtime,
            in_progress,
            mut flush_results,
            ..
        } = self;

        if let Some(inner_writer) = in_progress {
            let inner_writer = match Arc::try_unwrap(inner_writer) {
                Ok(inner) => inner,
                Err(_) => {
                    bail!("Cannot get ownership of the inner writer");
                }
            };
            runtime.block_on(async move {
                let writer = inner_writer.into_inner();
                let results = writer.flush_and_close().await?;
                flush_results.extend(results);
                Ok(flush_results)
            })
        } else {
            Ok(flush_results)
        }
    }

    #[instrument(skip(self), err)]
    pub fn flush_and_close(self) -> Result<Vec<u8>> {
        let mut grouped_results: HashMap<String, Vec<String>> = HashMap::new();
        for FlushOutput {
            partition_desc,
            file_path,
            object_meta,
            file_exist_cols,
            ..
        } in self.finish()?
        {
            let encoded = format!(
                "{}\x03{}\x03{}",
                file_path,
                object_meta.size,
                file_exist_cols.join(",")
            );
            grouped_results
                .entry(partition_desc)
                .or_default()
                .push(encoded);
        }

        let mut summary = format!("{}", grouped_results.len());
        for (partition_desc, files) in grouped_results {
            summary += "\x01";
            summary += partition_desc.as_str();
            summary += "\x02";
            summary += files.join("\x02").as_str();
        }
        Ok(summary.into_bytes())
    }

    #[instrument(skip(self), err)]
    pub fn abort_and_close(self) -> Result<()> {
        if let Some(inner_writer) = self.in_progress {
            let inner_writer = match Arc::try_unwrap(inner_writer) {
                Ok(inner) => inner,
                Err(_) => {
                    bail!("Cannot get ownership of inner writer")
                }
            };
            let runtime = self.runtime;
            runtime.block_on(async move {
                let writer = inner_writer.into_inner();
                writer.abort_and_close().await
            })
        } else {
            Ok(())
        }
    }

    pub fn get_schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        Result,
        config::{
            LakeSoulIOConfigBuilder, OPTION_KEY_MEM_LIMIT, OPTION_KEY_PHYSICAL_FORMAT,
        },
    };

    use super::SortAsyncWriter;
    use super::*;

    use arrow::array::{Date32Array, Decimal128Array, TimestampMicrosecondArray};
    use arrow::{
        array::{ArrayRef, Int32Array, Int64Array},
        record_batch::RecordBatch,
    };
    use arrow_array::{Array, StringArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use chrono::{NaiveDate, NaiveDateTime};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
    use rand::rngs::StdRng;
    use rand::{Rng, RngCore, SeedableRng, distr::SampleString};
    use std::{fs::File, sync::Arc};
    use tokio::{runtime::Builder, time::Instant};

    #[test]
    fn test_parquet_async_write() -> Result<()> {
        let runtime = Arc::new(Builder::new_multi_thread().enable_all().build().unwrap());
        runtime.clone().block_on(async move {
            let col = Arc::new(Int64Array::from_iter_values([3, 2, 1])) as ArrayRef;
            let to_write = RecordBatch::try_from_iter([("col", col)])?;
            let temp_dir = tempfile::tempdir()?;
            let path = temp_dir
                .keep()
                .join("test.parquet")
                .into_os_string()
                .into_string()
                .unwrap();
            let writer_io_config = LakeSoulIOConfigBuilder::new()
                .with_files(vec![path.clone()])
                .with_thread_num(2)
                .with_batch_size(256)
                .with_max_row_group_size(2)
                .with_schema(to_write.schema())
                .build();

            let io_session = Arc::new(LakeSoulIOSession::try_new(writer_io_config)?);
            let mut async_writer = create_leaf_writer(io_session.clone())?;
            async_writer.write_record_batch(to_write.clone()).await?;
            let outputs = async_writer.flush_and_close().await?;
            assert_eq!(outputs.len(), 1);
            assert_eq!(
                outputs[0].other_info.get("physical_format"),
                Some(&"parquet".to_string())
            );

            let file = File::open(path.clone())?;
            let mut record_batch_reader =
                ParquetRecordBatchReader::try_new(file, 1024).unwrap();

            let actual_batch = record_batch_reader
                .next()
                .expect("No batch found")
                .expect("Unable to get batch");

            assert_eq!(to_write.schema(), actual_batch.schema());
            assert_eq!(to_write.num_columns(), actual_batch.num_columns());
            assert_eq!(to_write.num_rows(), actual_batch.num_rows());
            for i in 0..to_write.num_columns() {
                let expected_data = to_write.column(i).to_data();
                let actual_data = actual_batch.column(i).to_data();

                assert_eq!(expected_data, actual_data);
            }

            let writer_io_config = LakeSoulIOConfigBuilder::new()
                .with_files(vec![path.clone()])
                .with_thread_num(2)
                .with_batch_size(256)
                .with_max_row_group_size(2)
                .with_schema(to_write.schema())
                .with_primary_keys(vec!["col".to_string()])
                .build();

            let io_session = Arc::new(LakeSoulIOSession::try_new(writer_io_config)?);
            let async_writer = create_leaf_writer(io_session.clone())?;
            let mut async_writer =
                SortAsyncWriter::try_new(async_writer, io_session.clone())?;
            async_writer.write_record_batch(to_write.clone()).await?;
            Box::new(async_writer).flush_and_close().await?;

            let file = File::open(path)?;
            let mut record_batch_reader =
                ParquetRecordBatchReader::try_new(file, 1024).unwrap();

            let actual_batch = record_batch_reader
                .next()
                .expect("No batch found")
                .expect("Unable to get batch");

            let col = Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef;
            let to_read = RecordBatch::try_from_iter([("col", col)])?;
            assert_eq!(to_read.schema(), actual_batch.schema());
            assert_eq!(to_read.num_columns(), actual_batch.num_columns());
            assert_eq!(to_read.num_rows(), actual_batch.num_rows());
            for i in 0..to_read.num_columns() {
                let expected_data = to_read.column(i).to_data();
                let actual_data = actual_batch.column(i).to_data();

                assert_eq!(expected_data, actual_data);
            }
            Ok(())
        })
    }

    #[test]
    fn test_rolling_writer_splits_sorted_windows() -> Result<()> {
        let runtime = Arc::new(Builder::new_multi_thread().enable_all().build().unwrap());
        runtime.clone().block_on(async move {
            let col = Arc::new(Int64Array::from_iter_values(0..12)) as ArrayRef;
            let to_write = RecordBatch::try_from_iter([("id", col)])?;
            let temp_dir = tempfile::tempdir()?;
            let prefix = temp_dir
                .path()
                .join("rolling")
                .into_os_string()
                .into_string()
                .unwrap();
            let writer_io_config = LakeSoulIOConfigBuilder::new()
                .with_prefix(prefix)
                .with_thread_num(2)
                .with_batch_size(256)
                .with_schema(to_write.schema())
                .with_primary_keys(vec!["id".to_string()])
                .with_physical_format(PhysicalFormat::Vortex)
                .with_file_rolling_rows(5)
                .with_file_rolling_bytes(0)
                .set_dynamic_partition(true)
                .build();

            let mut writer = create_writer_with_io_config(writer_io_config).await?;
            writer.write_record_batch(to_write).await?;
            let outputs = writer.flush_and_close().await?;
            eprintln!(
                "rolling outputs={:?}",
                outputs
                    .iter()
                    .map(|o| (o.file_path.clone(), o.row_count))
                    .collect::<Vec<_>>()
            );
            assert!(outputs.len() >= 3, "expected at least three rolling files");
            assert_eq!(
                outputs.iter().map(|output| output.row_count).sum::<usize>(),
                12
            );
            Ok(())
        })
    }

    #[test]
    fn test_vortex_file_sink_write() -> Result<()> {
        let runtime = Arc::new(Builder::new_multi_thread().enable_all().build().unwrap());
        runtime.clone().block_on(async move {
            let col = Arc::new(Int64Array::from_iter_values([3, 2, 1])) as ArrayRef;
            let to_write = RecordBatch::try_from_iter([("col", col)])?;
            let temp_dir = tempfile::tempdir()?;
            let path = temp_dir
                .path()
                .join("test.vortex")
                .into_os_string()
                .into_string()
                .unwrap();
            let writer_io_config = LakeSoulIOConfigBuilder::new()
                .with_files(vec![path.clone()])
                .with_thread_num(2)
                .with_batch_size(256)
                .with_schema(to_write.schema())
                .build();

            let io_session = Arc::new(LakeSoulIOSession::try_new(writer_io_config)?);
            let mut async_writer = create_leaf_writer(io_session.clone())?;
            async_writer.write_record_batch(to_write.clone()).await?;
            let outputs = async_writer.flush_and_close().await?;

            assert_eq!(outputs.len(), 1);
            assert!(outputs[0].file_path.ends_with(&path));
            assert_eq!(outputs[0].row_count, to_write.num_rows());
            assert_eq!(
                outputs[0].other_info.get("physical_format"),
                Some(&"vortex".to_string())
            );
            assert!(std::fs::metadata(path)?.len() > 0);
            Ok(())
        })
    }

    #[test]
    fn test_vortex_compact_file_sink_write() -> Result<()> {
        let runtime = Arc::new(Builder::new_multi_thread().enable_all().build().unwrap());
        runtime.clone().block_on(async move {
            let col = Arc::new(Int64Array::from_iter_values([3, 2, 1])) as ArrayRef;
            let to_write = RecordBatch::try_from_iter([("col", col)])?;
            let temp_dir = tempfile::tempdir()?;
            let prefix = temp_dir
                .path()
                .join("compact")
                .into_os_string()
                .into_string()
                .unwrap();
            let writer_io_config = LakeSoulIOConfigBuilder::new()
                .with_prefix(prefix)
                .with_thread_num(2)
                .with_batch_size(256)
                .with_schema(to_write.schema())
                .with_physical_format(PhysicalFormat::VortexCompact)
                .build();

            let mut async_writer = create_writer_with_io_config(writer_io_config).await?;
            async_writer.write_record_batch(to_write.clone()).await?;
            let outputs = async_writer.flush_and_close().await?;

            assert_eq!(outputs.len(), 1);
            assert!(outputs[0].file_path.ends_with(".vortex"));
            assert_eq!(outputs[0].row_count, to_write.num_rows());
            assert_eq!(
                outputs[0].other_info.get("physical_format"),
                Some(&"vortex-compact".to_string())
            );
            Ok(())
        })
    }

    /// Regression test for the Consistency CI failure with vortex 0.86: a
    /// large, near-monotone integer column makes BtrBlocks pick the FastLanes
    /// Delta encoding, whose serialized ID is not part of the default
    /// session's enabled editions. Because the custom write strategy replaces
    /// the default one, the compressor must be restricted to edition-permitted
    /// encodings itself; otherwise the write fails with
    /// `Serialized array ID fastlanes.delta not permitted by ctx`. The plain
    /// (non-compact) vortex format reproduces this deterministically, since
    /// the compact compressor prefers Pco for such data.
    #[test]
    fn test_vortex_file_sink_write_large_monotonic_column() -> Result<()> {
        let runtime = Arc::new(Builder::new_multi_thread().enable_all().build().unwrap());
        runtime.clone().block_on(async move {
            // 16384 rows span two 8192-row blocks, each long enough for Delta
            // selection (at least one 1024-value FastLanes chunk). The
            // irregular small steps keep the residuals far narrower than the
            // frame-of-reference span, and break exact arithmetic progressions
            // so the Sequence scheme does not win instead.
            let mut rng = StdRng::seed_from_u64(7u64);
            let mut value = 500_000i32;
            let col = Arc::new(Int32Array::from_iter_values((0..16384).map(|_| {
                value += 1 + (rng.next_u32() % 6) as i32;
                value
            }))) as ArrayRef;
            let to_write = RecordBatch::try_from_iter([("col", col)])?;
            let temp_dir = tempfile::tempdir()?;
            let path = temp_dir
                .path()
                .join("monotonic.vortex")
                .into_os_string()
                .into_string()
                .unwrap();
            let writer_io_config = LakeSoulIOConfigBuilder::new()
                .with_files(vec![path.clone()])
                .with_thread_num(2)
                .with_batch_size(256)
                .with_schema(to_write.schema())
                .with_physical_format(PhysicalFormat::Vortex)
                .build();

            let mut async_writer = create_writer_with_io_config(writer_io_config).await?;
            async_writer.write_record_batch(to_write.clone()).await?;
            let outputs = async_writer.flush_and_close().await?;

            assert_eq!(outputs.len(), 1);
            assert!(outputs[0].file_path.ends_with(&path));
            assert_eq!(outputs[0].row_count, to_write.num_rows());
            assert_eq!(
                outputs[0].other_info.get("physical_format"),
                Some(&"vortex".to_string())
            );
            assert!(std::fs::metadata(path)?.len() > 0);
            Ok(())
        })
    }

    #[test]
    fn test_parquet_async_write_with_aux_sort() -> Result<()> {
        let runtime = Builder::new_multi_thread().enable_all().build().unwrap();
        let col = Arc::new(Int64Array::from_iter_values([3, 2, 3])) as ArrayRef;
        let col1 = Arc::new(Int64Array::from_iter_values([5, 3, 2])) as ArrayRef;
        let col2 = Arc::new(Int64Array::from_iter_values([3, 2, 1])) as ArrayRef;
        let to_write =
            RecordBatch::try_from_iter([("col", col), ("col1", col1), ("col2", col2)])?;
        let temp_dir = tempfile::tempdir()?;
        let path = temp_dir
            .keep()
            .join("test.parquet")
            .into_os_string()
            .into_string()
            .unwrap();
        let writer_io_config = LakeSoulIOConfigBuilder::new()
            .with_files(vec![path.clone()])
            .with_thread_num(2)
            .with_batch_size(256)
            .with_max_row_group_size(2)
            .with_schema(to_write.schema())
            .with_primary_keys(vec!["col".to_string()])
            .with_aux_sort_column("col2".to_string())
            .build();

        let io_session = Arc::new(LakeSoulIOSession::try_new(writer_io_config)?);
        let mut writer =
            SyncSendableMutableLakeSoulWriter::try_new(io_session.clone(), runtime)?;
        writer.write_batch(to_write.clone())?;
        writer.flush_and_close()?;

        let file = File::open(path.clone())?;
        let mut record_batch_reader =
            ParquetRecordBatchReader::try_new(file, 1024).unwrap();

        let actual_batch = record_batch_reader
            .next()
            .expect("No batch found")
            .expect("Unable to get batch");
        let col = Arc::new(Int64Array::from_iter_values([2, 3, 3])) as ArrayRef;
        let col1 = Arc::new(Int64Array::from_iter_values([3, 2, 5])) as ArrayRef;
        let to_read = RecordBatch::try_from_iter([("col", col), ("col1", col1)])?;

        assert_eq!(to_read.schema(), actual_batch.schema());
        assert_eq!(to_read.num_columns(), actual_batch.num_columns());
        assert_eq!(to_read.num_rows(), actual_batch.num_rows());
        for i in 0..to_read.num_columns() {
            let expected_data = to_read.column(i).to_data();
            let actual_data = actual_batch.column(i).to_data();

            assert_eq!(expected_data, actual_data);
        }
        Ok(())
    }

    fn create_batch(num_columns: usize, num_rows: usize, str_len: usize) -> RecordBatch {
        let mut rng = rand::rng();
        let mut len_rng = rand::rng();
        let iter = (0..num_columns)
            .map(|i| {
                (
                    format!("col_{}", i),
                    Arc::new(StringArray::from(
                        (0..num_rows)
                            .map(|_| {
                                rand::distr::Alphanumeric.sample_string(
                                    &mut rng,
                                    len_rng.random_range(str_len..str_len * 3),
                                )
                            })
                            .collect::<Vec<_>>(),
                    )) as ArrayRef,
                    true,
                )
            })
            .collect::<Vec<_>>();
        RecordBatch::try_from_iter_with_nullable(iter).unwrap()
    }

    #[test]
    fn test_writer_of_large_columns() -> Result<()> {
        let runtime = Builder::new_multi_thread().enable_all().build().unwrap();
        let num_batch = 39;
        let num_rows = 100;
        let num_columns = 2000;
        let str_len = 4;

        let to_write = create_batch(num_columns, num_rows, str_len);
        let temp_dir = tempfile::tempdir()?;
        let path = temp_dir
            .keep()
            .join("test.parquet")
            .into_os_string()
            .into_string()
            .unwrap();
        let writer_io_config = LakeSoulIOConfigBuilder::new()
            .with_files(vec![path.clone()])
            .with_thread_num(2)
            .with_batch_size(num_rows)
            .with_max_row_group_size(2000)
            .with_schema(to_write.schema())
            .build();

        let io_session = Arc::new(LakeSoulIOSession::try_new(writer_io_config)?);

        let mut writer =
            SyncSendableMutableLakeSoulWriter::try_new(io_session.clone(), runtime)?;

        let start = Instant::now();
        for _ in 0..num_batch {
            let once_start = Instant::now();
            writer.write_batch(create_batch(num_columns, num_rows, str_len))?;
            println!(
                "write batch once cost: {}",
                once_start.elapsed().as_millis()
            );
        }
        let flush_start = Instant::now();
        writer.flush_and_close()?;
        println!("flush cost: {}", flush_start.elapsed().as_millis());
        println!(
            "num_batch={}, num_columns={}, num_rows={}, str_len={}, cost_mills={}",
            num_batch,
            num_columns,
            num_rows,
            str_len,
            start.elapsed().as_millis()
        );

        let file = File::open(path.clone())?;
        let mut record_batch_reader =
            ParquetRecordBatchReader::try_new(file, 8192).unwrap();

        let actual_batch = record_batch_reader
            .next()
            .expect("No batch found")
            .expect("Unable to get batch");

        assert_eq!(to_write.schema(), actual_batch.schema());
        assert_eq!(num_columns, actual_batch.num_columns());
        assert_eq!(num_rows * num_batch, actual_batch.num_rows());
        Ok(())
    }

    #[cfg(feature = "dhat-heap")]
    #[tracing::instrument]
    #[test]
    fn writer_profiling() -> Result<()> {
        use tracing_subscriber::layer::SubscriberExt;
        #[global_allocator]
        static ALLOC: dhat::Alloc = dhat::Alloc;

        use tracing_subscriber::fmt;

        tracing_subscriber::fmt::init();

        let subscriber = fmt::layer().event_format(
            fmt::format::Format::default()
                .with_level(true)
                .with_source_location(true)
                .with_file(true),
        );
        tracing_subscriber::registry().with(subscriber);

        let _profiler = dhat::Profiler::new_heap();

        let runtime = Builder::new_multi_thread().enable_all().build().unwrap();
        let num_batch = 100;
        let num_rows = 1000;
        let num_columns = 100;
        let str_len = 4;

        let to_write = create_batch(num_columns, num_rows, str_len);
        let temp_dir = tempfile::tempdir()?;
        let path = temp_dir
            .keep()
            .join("test.parquet")
            .into_os_string()
            .into_string()
            .unwrap();
        let writer_io_config = LakeSoulIOConfigBuilder::new()
            .with_files(vec![path.clone()])
            .with_prefix(
                tempfile::tempdir()?
                    .keep()
                    .into_os_string()
                    .into_string()
                    .unwrap(),
            )
            .with_thread_num(2)
            .with_batch_size(num_rows)
            .with_schema(to_write.schema())
            .with_primary_keys(
                (0..3)
                    .map(|i| format!("col_{}", i))
                    .collect::<Vec<String>>(),
            )
            .with_option(OPTION_KEY_MEM_LIMIT, format!("{}", 1024 * 1024 * 48))
            .set_dynamic_partition(true)
            .with_hash_bucket_num("4".to_string())
            .build();

        let io_session = Arc::new(LakeSoulIOSession::try_new(writer_io_config)?);

        let mut writer =
            SyncSendableMutableLakeSoulWriter::try_new(io_session.clone(), runtime)?;

        let start = Instant::now();
        for _ in 0..num_batch {
            writer.write_batch(create_batch(num_columns, num_rows, str_len))?;
        }
        let flush_start = Instant::now();
        writer.flush_and_close()?;
        println!("flush cost: {}", flush_start.elapsed().as_millis());
        println!(
            "num_batch={}, num_columns={}, num_rows={}, str_len={}, cost_mills={}",
            num_batch,
            num_columns,
            num_rows,
            str_len,
            start.elapsed().as_millis()
        );

        Ok(())
    }

    #[test]
    fn test_writer_with_complex_pk_types() -> Result<()> {
        let runtime = Builder::new_multi_thread().enable_all().build().unwrap();

        // create test data
        let id1 = Arc::new(
            Decimal128Array::from_iter_values([
                123456000, // 1234.56000
            ])
            .with_data_type(DataType::Decimal128(10, 5)),
        ) as ArrayRef;

        let id2 =
            Arc::new(Date32Array::from_iter_values([
                NaiveDate::from_ymd_opt(2024, 2, 1)
                    .unwrap()
                    .signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
                    .num_days() as i32,
            ])) as ArrayRef;

        let id3 = Arc::new(
            TimestampMicrosecondArray::from_iter_values([NaiveDateTime::parse_from_str(
                "2024-03-02 17:01:01.123456",
                "%Y-%m-%d %H:%M:%S.%f",
            )
            .unwrap()
            .and_utc()
            .timestamp_micros()])
            .with_data_type(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from("UTC")),
            )),
        ) as ArrayRef;

        let v = Arc::new(StringArray::from_iter(vec![Some("value2")])) as ArrayRef;

        let row_kinds = Arc::new(StringArray::from_iter_values(["insert"])) as ArrayRef;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id1", DataType::Decimal128(10, 5), false),
            Field::new("id2", DataType::Date32, false),
            Field::new(
                "id3",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                false,
            ),
            Field::new("v", DataType::Utf8, true),
            Field::new("rowKinds", DataType::Utf8, false),
        ]));

        let to_write =
            RecordBatch::try_new(schema.clone(), vec![id1, id2, id3, v, row_kinds])?;

        let temp_dir = tempfile::tempdir()?;
        let prefix = temp_dir
            .path()
            .join("test_pk_types")
            .into_os_string()
            .into_string()
            .unwrap();

        let writer_io_config = LakeSoulIOConfigBuilder::new()
            .with_prefix(format!("file://{}", prefix))
            .with_thread_num(2)
            .with_batch_size(10240)
            .with_schema(schema)
            .with_primary_keys(vec![
                "id1".to_string(),
                "id2".to_string(),
                "id3".to_string(),
            ])
            .with_hash_bucket_num("2".to_string())
            .set_dynamic_partition(true)
            .with_option(OPTION_KEY_MEM_LIMIT, format!("{}", 1024 * 1024 * 50))
            .with_option(OPTION_KEY_PHYSICAL_FORMAT, "parquet")
            .build();

        let io_session = Arc::new(LakeSoulIOSession::try_new(writer_io_config)?);
        let mut writer = SyncSendableMutableLakeSoulWriter::try_new(io_session, runtime)?;
        writer.write_batch(to_write.clone())?;
        let result = writer.flush_and_close()?;

        assert!(result.len() > 1);
        Ok(())
    }
}
