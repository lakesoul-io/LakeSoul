// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Regression coverage for the bucket-first partitioning writer: shared
//! memory pools, cancellation, error propagation, rolling windows and range
//! partitions.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion_execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
};
use lakesoul_io::config::{LakeSoulIOConfig, LakeSoulIOConfigBuilder};
use lakesoul_io::session::LakeSoulIOSession;
use lakesoul_io::writer::{create_writer, create_writer_with_io_config};
use tempfile::tempdir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]))
}

fn batch(start: i64, rows: usize, payload: usize) -> RecordBatch {
    let value = "x".repeat(payload);
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(start..start + rows as i64)),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|_| value.as_str()),
            )),
        ],
    )
    .unwrap()
}

fn pk_config(prefix: &std::path::Path, buckets: usize) -> LakeSoulIOConfigBuilder {
    LakeSoulIOConfig::builder()
        .with_prefix(prefix.display().to_string())
        .with_thread_num(4)
        .with_schema(schema())
        .with_primary_key("k")
        .with_hash_bucket_num(buckets.to_string())
        .set_dynamic_partition(true)
}

fn data_files(dir: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                out.push(path.display().to_string());
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_pool_bucket_sorts_complete() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 8)
        .with_option("pool_size", "16MB")
        .with_file_rolling_rows(20_000)
        .with_file_rolling_bytes(0)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    for i in 0..160 {
        writer
            .write_record_batch(batch(i * 1000, 1000, 1000))
            .await
            .unwrap();
    }
    let outputs = writer.flush_and_close().await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 160_000);
}

#[derive(Debug)]
struct TrackingPool {
    inner: GreedyMemoryPool,
    consumers: Mutex<Vec<String>>,
    peak: AtomicUsize,
}

impl fmt::Display for TrackingPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TrackingPool")
    }
}

impl MemoryPool for TrackingPool {
    fn name(&self) -> &str {
        "TrackingPool"
    }
    fn register(&self, consumer: &MemoryConsumer) {
        self.consumers
            .lock()
            .unwrap()
            .push(consumer.name().to_string());
        self.inner.register(consumer)
    }
    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer)
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
    }
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink)
    }
    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        self.inner.try_grow(reservation, additional)?;
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
        Ok(())
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> datafusion_execution::memory_pool::MemoryLimit {
        datafusion_execution::memory_pool::MemoryLimit::Finite(1024 * 1024 * 1024)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorts_use_caller_supplied_memory_pool() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 4)
        .with_option("pool_size", "64MB")
        .build();
    let pool = Arc::new(TrackingPool {
        inner: GreedyMemoryPool::new(1024 * 1024 * 1024),
        consumers: Mutex::new(Vec::new()),
        peak: AtomicUsize::new(0),
    });
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    for i in 0..20 {
        writer
            .write_record_batch(batch(i * 1000, 1000, 1000))
            .await
            .unwrap();
    }
    writer.flush_and_close().await.unwrap();
    let consumers = pool.consumers.lock().unwrap().clone();
    let sorters = consumers
        .iter()
        .filter(|name| name.contains("ExternalSorter"))
        .count();
    assert!(
        sorters > 0,
        "writer sorts bypassed the caller pool: {consumers:?}"
    );
    assert!(pool.peak.load(Ordering::Relaxed) > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_writer_does_not_write_files() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 4).build();
    let session = LakeSoulIOSession::try_new(config).unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    for i in 0..10 {
        writer
            .write_record_batch(batch(i * 1000, 1000, 100))
            .await
            .unwrap();
    }
    drop(writer);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let files = data_files(dir.path());
    assert!(files.is_empty(), "dropped writer produced files: {files:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bucket_io_error_is_not_masked() {
    let dir = tempdir().unwrap();
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, b"x").unwrap();
    let config = pk_config(&blocker.join("table"), 4)
        .with_file_rolling_rows(1000)
        .with_file_rolling_bytes(0)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    let mut error = None;
    for i in 0..200 {
        if let Err(failure) = writer.write_record_batch(batch(i * 1000, 1000, 100)).await
        {
            error = Some(format!("write #{i}: {failure:?}"));
            break;
        }
    }
    if error.is_none() {
        error = writer
            .flush_and_close()
            .await
            .err()
            .map(|failure| format!("flush: {failure:?}"));
    }
    let error = error.expect("writer should fail against a file path");
    assert!(!error.contains("channel closed"), "masked error: {error}");
    assert!(
        error.contains("Not a directory"),
        "unexpected error: {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_bucket_range_rolling_preserves_rows() {
    let dir = tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("p", DataType::Utf8, false),
    ]));
    let config = LakeSoulIOConfig::builder()
        .with_prefix(dir.path().display().to_string())
        .with_thread_num(4)
        .with_schema(schema.clone())
        .with_primary_key("k")
        .with_hash_bucket_num("4")
        .with_range_partition("p".to_string())
        .set_dynamic_partition(true)
        .with_file_rolling_rows(100)
        .with_file_rolling_bytes(0)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    let mut start = 0i64;
    for round in 0..4 {
        let rows = 250usize;
        let values: Vec<&str> = (0..rows)
            .map(|index| if (index + round) % 2 == 0 { "a" } else { "b" })
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(start..start + rows as i64))
                    as ArrayRef,
                Arc::new(StringArray::from(values)),
            ],
        )
        .unwrap();
        start += rows as i64;
        writer.write_record_batch(batch).await.unwrap();
    }
    let outputs = writer.flush_and_close().await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 1000);
    let partitions: std::collections::BTreeSet<_> =
        outputs.iter().map(|o| o.partition_desc.clone()).collect();
    assert!(
        partitions.len() >= 2,
        "range partitions missing: {partitions:?}"
    );
    for output in &outputs {
        let path = output
            .file_path
            .strip_prefix("file://")
            .unwrap_or(&output.file_path);
        assert!(std::path::Path::new(path).exists(), "{}", output.file_path);
    }
}
