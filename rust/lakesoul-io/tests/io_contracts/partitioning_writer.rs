// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Regression coverage for the bucket-first partitioning writer: shared
//! memory pools, cancellation, error propagation, rolling windows and range
//! partitions.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion_common::ScalarValue;
use datafusion_execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool,
    MemoryReservation, UnboundedMemoryPool,
};
use lakesoul_io::config::{LakeSoulIOConfig, LakeSoulIOConfigBuilder};
use lakesoul_io::helpers::{
    compute_scalar_hash, extract_hash_bucket_id, get_batch_memory_size,
};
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_windows_are_bounded_by_memory_pool_before_eof() {
    let dir = tempdir().unwrap();
    let limit = 16 * 1024 * 1024;
    let config = pk_config(dir.path(), 8)
        .with_option("pool_size", "16MB")
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let pool = tracking_pool(limit, true);
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    for i in 0..80 {
        writer
            .write_record_batch(batch(i * 1000, 1000, 1000))
            .await
            .unwrap();
    }
    let consumers = pool.consumers.lock().unwrap().clone();
    assert!(
        consumers
            .iter()
            .any(|name| name.contains("PartitioningWriterPending")),
        "pending windows bypassed the caller pool: {consumers:?}"
    );
    assert!(
        pool.peak.load(Ordering::Relaxed) > 0,
        "pending windows were not reserved from the memory pool before EOF"
    );
    assert!(pool.reserved() <= limit);
    let outputs = writer.flush_and_close().await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 80_000);
    assert!(
        outputs.len() > 8,
        "pending windows should flush before EOF when rolling is disabled: {} files",
        outputs.len()
    );
    assert_eq!(
        pool.reserved(),
        0,
        "pending reservations leaked after flush"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_windows_respect_external_pool_without_pool_size_option() {
    let dir = tempdir().unwrap();
    let limit = 16 * 1024 * 1024;
    let config = pk_config(dir.path(), 8)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let pool = tracking_pool(limit, true);
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    for i in 0..40 {
        writer
            .write_record_batch(batch(i * 1000, 1000, 1000))
            .await
            .unwrap();
    }
    assert!(pool.peak.load(Ordering::Relaxed) > 0);
    assert!(pool.reserved() <= limit);
    let outputs = writer.flush_and_close().await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 40_000);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flush_resets_buffered_size() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 2)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    writer.write_record_batch(batch(0, 100, 64)).await.unwrap();
    assert!(writer.buffered_size() > 0);
    let outputs = writer.flush().await.unwrap();
    assert_eq!(writer.buffered_size(), 0);
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 100);
    writer.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_pending_chunk_errors_with_unknown_pool_limit() {
    for report_limit in [true, false] {
        let dir = tempdir().unwrap();
        let limit = 1024 * 1024;
        let pool = tracking_pool(limit, report_limit);
        let config = pk_config(dir.path(), 1)
            .with_file_rolling_rows(0)
            .with_file_rolling_bytes(0)
            .build();
        let session = LakeSoulIOSession::try_new_with_memory_pool(
            config,
            Some(pool.clone() as Arc<dyn MemoryPool>),
        )
        .unwrap();
        let mut writer = create_writer(Arc::new(session)).await.unwrap();
        writer
            .write_record_batch(batch(0, 1, 2 * limit))
            .await
            .unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(2), writer.flush())
            .await
            .expect("oversized pending chunk hung");
        assert!(
            outcome.is_err(),
            "oversized pending chunk should fail (report_limit={report_limit})"
        );
        assert!(pool.accepted_pending.load(Ordering::SeqCst) == 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_reservation_waits_for_external_memory_release() {
    let dir = tempdir().unwrap();
    let limit = 16 * 1024 * 1024;
    let pool = tracking_pool(limit, true);
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let held = MemoryConsumer::new("other").register(&shared);
    held.try_grow(limit).unwrap();
    let config = pk_config(dir.path(), 1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    writer.write_record_batch(batch(0, 1, 1024)).await.unwrap();
    let mut flush = Box::pin(writer.flush());
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut flush)
            .await
            .is_err()
    );
    held.free();
    let outputs = tokio::time::timeout(Duration::from_secs(5), flush)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 1);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_incoming_slices_are_compacted() {
    for buckets in [1, 8] {
        let dir = tempdir().unwrap();
        let limit = 16 * 1024 * 1024;
        let pool = tracking_pool(limit, true);
        let config = pk_config(dir.path(), buckets)
            .with_file_rolling_rows(0)
            .with_file_rolling_bytes(0)
            .build();
        let session = LakeSoulIOSession::try_new_with_memory_pool(
            config,
            Some(pool.clone() as Arc<dyn MemoryPool>),
        )
        .unwrap();
        let mut writer = create_writer(Arc::new(session)).await.unwrap();
        let mut markers = Vec::new();
        for i in 0..8 {
            let (source, marker) = watched_batch(i, 4096, 1024);
            markers.push(marker);
            writer.write_record_batch(source.slice(0, 1)).await.unwrap();
        }
        writer.write_record_batch(batch(99999, 1, 1)).await.unwrap();
        wait_for_pending_reservations(&pool, 9).await;
        let live_payload: usize = markers
            .iter()
            .filter(|marker| marker.strong_count() > 0)
            .map(|_| 4096 * 1024)
            .sum();
        let reserved = pool.reserved();
        let outputs = writer.flush_and_close().await.unwrap();
        assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 9);
        assert!(markers.iter().all(|marker| marker.strong_count() == 0));
        assert_eq!(pool.reserved(), 0);
        assert!(
            live_payload <= reserved,
            "pending slices retain more bytes than reserved"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_internal_tail_slice_is_compacted() {
    let dir = tempdir().unwrap();
    let pool = tracking_pool(16 * 1024 * 1024, true);
    let config = pk_config(dir.path(), 1)
        .with_option("pool_size", "4MB")
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let cap = config.pool_size().unwrap();
    let limit = (cap - cap / 50) * 3 / 4;
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    let count = limit / 1024 + 1;
    let (source, marker) = watched_batch(0, count, 1012);
    let backing = count * 1012;
    let total = get_batch_memory_size(&source).unwrap();
    let first = limit * count / total;
    writer.write_record_batch(source).await.unwrap();
    writer.write_record_batch(batch(99999, 1, 1)).await.unwrap();
    wait_for_pending_reservations(&pool, 3).await;
    let refs = marker.strong_count();
    let pending = pool.reserved();
    let outputs = writer.flush_and_close().await.unwrap();
    assert_eq!(
        outputs.iter().map(|o| o.row_count).sum::<usize>(),
        count + 1
    );
    assert_eq!(marker.strong_count(), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(
        refs == 0 || pending >= backing,
        "pending tail pins more than its reservation (first={first})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_reservation_retries_after_release_racing_rejection() {
    let dir = tempdir().unwrap();
    let limit = 16 * 1024 * 1024;
    let pool = Arc::new(ReleasingPool {
        inner: GreedyMemoryPool::new(limit),
        limit,
        held: Mutex::new(None),
        rejects: AtomicUsize::new(0),
    });
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let held = MemoryConsumer::new("release-on-rejection").register(&shared);
    held.try_grow(limit).unwrap();
    *pool.held.lock().unwrap() = Some(held);
    let config = pk_config(dir.path(), 1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session = Arc::new(
        LakeSoulIOSession::try_new_with_memory_pool(
            config,
            Some(pool.clone() as Arc<dyn MemoryPool>),
        )
        .unwrap(),
    );
    let mut writer = create_writer(session).await.unwrap();
    writer.write_record_batch(batch(0, 1, 1024)).await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(2), writer.flush())
        .await
        .expect("flush did not finish");
    assert_eq!(pool.rejects.load(Ordering::SeqCst), 1);
    assert_eq!(pool.reserved(), 0);

    // The same reservation succeeds immediately once the other consumer releases.
    let retry_dir = tempdir().unwrap();
    let config = pk_config(retry_dir.path(), 1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let retry_session = Arc::new(
        LakeSoulIOSession::try_new_with_memory_pool(
            config,
            Some(pool.clone() as Arc<dyn MemoryPool>),
        )
        .unwrap(),
    );
    let mut retry = create_writer(retry_session).await.unwrap();
    retry.write_record_batch(batch(0, 1, 1024)).await.unwrap();
    let outputs = tokio::time::timeout(Duration::from_secs(2), retry.flush())
        .await
        .expect("retry did not finish")
        .expect("same reservation should succeed after the other consumer released");
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 1);
    assert!(
        outcome.is_ok(),
        "temporary pressure released after failed reservation should allow flush, got {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_window_slack_is_bounded_across_many_slices() {
    const SLICES: usize = 512;
    const PARENT_ROWS: usize = 64;
    const ROW_WIDTH: usize = 1024;
    const PARENT_BYTES: usize = PARENT_ROWS * ROW_WIDTH;

    let dir = tempdir().unwrap();
    let limit = 16 * 1024 * 1024;
    let pool = tracking_pool(limit, true);
    let config = pk_config(dir.path(), 1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    let mut markers = Vec::with_capacity(SLICES);
    for i in 0..SLICES {
        let (source, marker) = watched_batch(i as i64, PARENT_ROWS, ROW_WIDTH);
        markers.push(marker);
        writer.write_record_batch(source.slice(0, 1)).await.unwrap();
    }
    writer.write_record_batch(batch(99999, 1, 1)).await.unwrap();
    wait_for_pending_reservations(&pool, SLICES + 1).await;
    let live_parents = markers
        .iter()
        .filter(|marker| marker.strong_count() > 0)
        .count();
    let retained = live_parents * PARENT_BYTES;
    let reserved = pool.reserved();
    let outputs = writer.flush_and_close().await.unwrap();
    assert_eq!(
        outputs.iter().map(|o| o.row_count).sum::<usize>(),
        SLICES + 1
    );
    assert!(markers.iter().all(|marker| marker.strong_count() == 0));
    assert_eq!(pool.reserved(), 0);
    assert!(
        retained <= reserved,
        "pending slices retain {retained} bytes for {reserved} bytes reserved"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_unknown_limit_errors_with_another_holder() {
    let dir = tempdir().unwrap();
    let limit = 1024 * 1024;
    let pool = tracking_pool(limit, false);
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let held = MemoryConsumer::new("blocking-holder").register(&shared);
    held.try_grow(1024).unwrap();
    let config = pk_config(dir.path(), 1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    writer
        .write_record_batch(batch(0, 1, 2 * limit))
        .await
        .unwrap();
    let mut flush = Box::pin(writer.flush());
    let first = tokio::time::timeout(Duration::from_secs(2), &mut flush).await;
    let timed_out = first.is_err();
    held.free();
    let outcome = if let Ok(outcome) = first {
        outcome
    } else {
        tokio::time::timeout(Duration::from_secs(5), flush)
            .await
            .expect("flush did not finish after releasing the blocker")
    };
    assert!(
        outcome.is_err(),
        "oversized input must return an error, not succeed"
    );
    assert!(
        !timed_out,
        "oversized input hung while another consumer held memory"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_limit_survives_temporary_pressure() {
    let dir = tempdir().unwrap();
    let limit = 16 * 1024 * 1024;
    let pool = tracking_pool(limit, false);
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let held = MemoryConsumer::new("temporary-holder").register(&shared);
    held.try_grow(limit).unwrap();
    let config = pk_config(dir.path(), 1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    writer.write_record_batch(batch(0, 1, 1024)).await.unwrap();
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        held.free();
    });
    let outputs = tokio::time::timeout(Duration::from_secs(5), writer.flush())
        .await
        .expect("flush did not finish after temporary pressure")
        .unwrap();
    release.await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 1);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_pool_size_does_not_mask_unknown_pool_limit() {
    let dir = tempdir().unwrap();
    let limit = 1024 * 1024;
    let pool = tracking_pool(limit, false);
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let held = MemoryConsumer::new("blocking-holder").register(&shared);
    held.try_grow(1024).unwrap();
    let config = pk_config(dir.path(), 1)
        .with_option("pool_size", "16MB")
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session = LakeSoulIOSession::try_new_with_memory_pool(
        config,
        Some(pool.clone() as Arc<dyn MemoryPool>),
    )
    .unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    writer
        .write_record_batch(batch(0, 1, 2 * limit))
        .await
        .unwrap();
    let mut flush = Box::pin(writer.flush());
    let first = tokio::time::timeout(Duration::from_secs(2), &mut flush).await;
    let timed_out = first.is_err();
    held.free();
    let outcome = if let Ok(outcome) = first {
        outcome
    } else {
        tokio::time::timeout(Duration::from_secs(5), flush)
            .await
            .expect("flush did not finish after releasing the blocker")
    };
    assert!(
        outcome.is_err(),
        "oversized input must return an error, not succeed"
    );
    assert!(
        !timed_out,
        "configured pool_size hid the actual unknown pool limit"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_reservation_retries_after_repeated_release_races() {
    for (report_limit, races) in [(true, 4usize), (false, 4usize)] {
        let dir = tempdir().unwrap();
        let limit = 16 * 1024 * 1024;
        let pool = Arc::new(RepeatedReleasingPool {
            inner: GreedyMemoryPool::new(limit),
            limit,
            report_limit,
            held: Mutex::new(None),
            remaining: AtomicUsize::new(races),
            rejects: AtomicUsize::new(0),
        });
        let shared: Arc<dyn MemoryPool> = pool.clone();
        let held = MemoryConsumer::new("repeated-contender").register(&shared);
        held.try_grow(limit).unwrap();
        *pool.held.lock().unwrap() = Some(held);
        let config = pk_config(dir.path(), 1)
            .with_file_rolling_rows(0)
            .with_file_rolling_bytes(0)
            .build();
        let session = LakeSoulIOSession::try_new_with_memory_pool(
            config,
            Some(pool.clone() as Arc<dyn MemoryPool>),
        )
        .unwrap();
        let mut writer = create_writer(Arc::new(session)).await.unwrap();
        writer.write_record_batch(batch(0, 1, 1024)).await.unwrap();
        let outputs = tokio::time::timeout(Duration::from_secs(5), writer.flush())
            .await
            .expect("flush did not finish")
            .unwrap();
        assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 1);
        assert_eq!(pool.rejects.load(Ordering::SeqCst), races);
        assert_eq!(pool.reserved(), 0);
    }
}

async fn small_flush_next_to_open_windows(siblings: usize) -> Result<usize, String> {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(16 * 1024 * 1024));
    let mut open = Vec::new();
    for _ in 0..siblings {
        let dir = tempdir().unwrap();
        let config = pk_config(dir.path(), 1)
            .with_file_rolling_rows(0)
            .with_file_rolling_bytes(0)
            .build();
        let session =
            LakeSoulIOSession::try_new_with_memory_pool(config, Some(pool.clone()))
                .unwrap();
        let mut writer = create_writer(Arc::new(session)).await.unwrap();
        for i in 0..4 {
            writer
                .write_record_batch(batch(i * 1000, 1000, 1000))
                .await
                .unwrap();
        }
        open.push((dir, writer));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session =
        LakeSoulIOSession::try_new_with_memory_pool(config, Some(pool)).unwrap();
    let mut writer = create_writer(Arc::new(session)).await.unwrap();
    writer.write_record_batch(batch(0, 1, 1024)).await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), writer.flush())
        .await
        .map_err(|_| "flush hung".to_string())
        .and_then(|result| result.map_err(|error| error.to_string()))
        .map(|outputs| outputs.iter().map(|o| o.row_count).sum());
    for (_dir, writer) in open {
        writer.abort_and_close().await.unwrap();
    }
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_pool_flushes_with_open_sibling_windows() {
    assert_eq!(small_flush_next_to_open_windows(3).await, Ok(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_writers_share_pending_budget() {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(64 * 1024 * 1024));
    let ready = Arc::new(tokio::sync::Barrier::new(4));
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let pool = pool.clone();
        let ready = ready.clone();
        tasks.push(tokio::spawn(async move {
            let dir = tempdir().unwrap();
            let config = pk_config(dir.path(), 1)
                .with_file_rolling_rows(0)
                .with_file_rolling_bytes(0)
                .build();
            let session =
                LakeSoulIOSession::try_new_with_memory_pool(config, Some(pool)).unwrap();
            let mut writer = create_writer(Arc::new(session)).await.unwrap();
            let mut failed = None;
            for i in 0..20 {
                if let Err(error) =
                    writer.write_record_batch(batch(i * 1000, 1000, 1000)).await
                {
                    failed = Some(format!("write #{i}: {error}"));
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            ready.wait().await;
            if let Some(error) = failed {
                return Err(error);
            }
            tokio::time::timeout(Duration::from_secs(20), writer.flush_and_close())
                .await
                .map_err(|_| "flush hung".to_string())?
                .map(|outputs| outputs.iter().map(|o| o.row_count).sum())
                .map_err(|error| format!("flush: {error}"))
        }));
    }
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    assert!(
        results.iter().all(|result| *result == Ok(20_000)),
        "{results:?}"
    );
}

#[derive(Debug)]
struct ReleasingPool {
    inner: GreedyMemoryPool,
    limit: usize,
    held: Mutex<Option<MemoryReservation>>,
    rejects: AtomicUsize,
}

impl fmt::Display for ReleasingPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ReleasingPool")
    }
}

impl MemoryPool for ReleasingPool {
    fn name(&self) -> &str {
        "ReleasingPool"
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }
    fn shrink(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.shrink(reservation, additional);
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        let result = self.inner.try_grow(reservation, additional);
        if result.is_err()
            && reservation
                .consumer()
                .name()
                .starts_with("PartitioningWriterPending")
        {
            self.rejects.fetch_add(1, Ordering::SeqCst);
            let held = self.held.lock().unwrap().take();
            if let Some(held) = held {
                held.free();
            }
        }
        result
    }
}

#[derive(Debug)]
struct RepeatedReleasingPool {
    inner: GreedyMemoryPool,
    limit: usize,
    report_limit: bool,
    held: Mutex<Option<MemoryReservation>>,
    remaining: AtomicUsize,
    rejects: AtomicUsize,
}

impl fmt::Display for RepeatedReleasingPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RepeatedReleasingPool")
    }
}

impl MemoryPool for RepeatedReleasingPool {
    fn name(&self) -> &str {
        "RepeatedReleasingPool"
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }
    fn shrink(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.shrink(reservation, additional);
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        if self.report_limit {
            MemoryLimit::Finite(self.limit)
        } else {
            MemoryLimit::Unknown
        }
    }
    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        if reservation
            .consumer()
            .name()
            .starts_with("PartitioningWriterPending")
            && self.remaining.load(Ordering::SeqCst) > 0
        {
            let held = self.held.lock().unwrap();
            if let Some(held) = held.as_ref()
                && held.size() == 0
            {
                held.try_grow(self.limit).unwrap();
            }
            let result = self.inner.try_grow(reservation, additional);
            if result.is_err() {
                if let Some(held) = held.as_ref() {
                    held.free();
                }
                self.remaining.fetch_sub(1, Ordering::SeqCst);
                self.rejects.fetch_add(1, Ordering::SeqCst);
            }
            return result;
        }
        self.inner.try_grow(reservation, additional)
    }
}

#[derive(Debug)]
struct TrackingPool {
    inner: GreedyMemoryPool,
    limit: usize,
    report_limit: bool,
    consumers: Mutex<Vec<String>>,
    peak: AtomicUsize,
    accepted_pending: AtomicUsize,
}

fn tracking_pool(limit: usize, report_limit: bool) -> Arc<TrackingPool> {
    Arc::new(TrackingPool {
        inner: GreedyMemoryPool::new(limit),
        limit,
        report_limit,
        consumers: Mutex::new(Vec::new()),
        peak: AtomicUsize::new(0),
        accepted_pending: AtomicUsize::new(0),
    })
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
        let result = self.inner.try_grow(reservation, additional);
        if result.is_ok() {
            if reservation
                .consumer()
                .name()
                .starts_with("PartitioningWriterPending")
            {
                self.accepted_pending.fetch_add(1, Ordering::SeqCst);
            }
            self.peak
                .fetch_max(self.inner.reserved(), Ordering::Relaxed);
        }
        result
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        if self.report_limit {
            MemoryLimit::Finite(self.limit)
        } else {
            MemoryLimit::Unknown
        }
    }
}

async fn wait_for_pending_reservations(pool: &TrackingPool, count: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while pool.accepted_pending.load(Ordering::SeqCst) < count {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("bucket never accepted expected batches");
}

struct Payload(Vec<u8>, Arc<()>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

fn watched_batch(start: i64, rows: usize, width: usize) -> (RecordBatch, Weak<()>) {
    let payload = Payload(vec![b'x'; rows * width], Arc::new(()));
    let marker = Arc::downgrade(&payload.1);
    let strings = StringArray::new(
        OffsetBuffer::from_lengths(std::iter::repeat_n(width, rows)),
        Bytes::from_owner(payload).into(),
        None,
    );
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(start..start + rows as i64)),
            Arc::new(strings),
        ],
    )
    .unwrap();
    (batch, marker)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorts_use_caller_supplied_memory_pool() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 4)
        .with_option("pool_size", "64MB")
        .build();
    let pool = tracking_pool(1024 * 1024 * 1024, true);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_in_flight_flush_aborts_worker_tree() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 16)
        .with_option("pool_size", "16MB")
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    // Keep the total below the pending budget so no files are produced while
    // writing; the files appear only during the flush being cancelled.
    for i in 0..16 {
        writer
            .write_record_batch(batch(i * 1000, 1000, 500))
            .await
            .unwrap();
    }
    let mut flush = Box::new(writer).flush_and_close();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if !data_files(dir.path()).is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "flush never wrote a file"
        );
        tokio::select! {
            result = flush.as_mut() => panic!("flush finished before cancellation: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }
    let at_cancel = data_files(dir.path()).len();
    drop(flush);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = data_files(dir.path()).len();
    assert!(
        after <= at_cancel,
        "cancelled flush kept writing: {at_cancel} -> {after}"
    );
}

#[tokio::test]
async fn abort_discards_queued_batches_without_draining() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 1)
        .with_receiver_capacity(32)
        .with_file_rolling_rows(1)
        .with_file_rolling_bytes(0)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    for i in 0..16 {
        writer
            .write_record_batch(batch(i * 10, 1, 10))
            .await
            .unwrap();
    }
    assert!(
        data_files(dir.path()).is_empty(),
        "worker started before abort"
    );
    Box::new(writer).abort_and_close().await.unwrap();
    assert!(
        data_files(dir.path()).is_empty(),
        "abort drained the queued batches"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        data_files(dir.path()).is_empty(),
        "files appeared after abort returned"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_publishes_cancellation_before_closing_input() {
    let dir = tempdir().unwrap();
    let config = pk_config(dir.path(), 1)
        .with_receiver_capacity(1)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0)
        .build();
    let session = Arc::new(LakeSoulIOSession::try_new(config).unwrap());
    for iteration in 0..10_000u64 {
        let mut writer = create_writer(session.clone()).await.unwrap();
        writer
            .write_record_batch(batch((iteration * 2) as i64, 1, 16))
            .await
            .unwrap();
        writer
            .write_record_batch(batch((iteration * 2 + 1) as i64, 1, 16))
            .await
            .unwrap();
        for _ in 0..(iteration % 300) {
            std::hint::spin_loop();
        }
        Box::new(writer).abort_and_close().await.unwrap();
    }
    let files = data_files(dir.path());
    assert!(
        files.is_empty(),
        "abort flushed queued batches: {} files, first {:?}",
        files.len(),
        files.first()
    );
}

#[tokio::test]
async fn validates_hash_columns_are_a_primary_key_prefix() {
    let dir = tempdir().unwrap();
    let bad = pk_config(dir.path(), 2)
        .with_hash_partitioning_columns(vec!["v".to_string()])
        .build();
    let error = match create_writer_with_io_config(bad).await {
        Ok(_) => panic!("accepted hash columns outside the primary key prefix"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("must be a prefix of primary keys"),
        "unexpected error: {error}"
    );

    let good = LakeSoulIOConfig::builder()
        .with_prefix(dir.path().display().to_string())
        .with_thread_num(4)
        .with_schema(schema())
        .with_primary_keys(vec!["k".to_string(), "v".to_string()])
        .with_hash_partitioning_columns(vec!["k".to_string()])
        .with_hash_bucket_num("2")
        .set_dynamic_partition(true)
        .build();
    let mut writer = create_writer_with_io_config(good).await.unwrap();
    writer.write_record_batch(batch(0, 10, 10)).await.unwrap();
    let outputs = writer.flush_and_close().await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 10);
}

fn keys_in_bucket(bucket: u32, count: usize) -> Vec<i64> {
    let mut keys = Vec::with_capacity(count);
    let mut candidate = 0i64;
    while keys.len() < count {
        if compute_scalar_hash(&ScalarValue::Int64(Some(candidate))) % 2 == bucket {
            keys.push(candidate);
        }
        candidate += 1;
    }
    keys
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn per_bucket_rolling_windows_are_independent() {
    let dir = tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("p", DataType::Utf8, false),
        Field::new("v", DataType::Utf8, true),
    ]));
    let config = LakeSoulIOConfig::builder()
        .with_prefix(dir.path().display().to_string())
        .with_thread_num(4)
        .with_schema(schema.clone())
        .with_primary_key("k")
        .with_hash_bucket_num("2")
        .with_range_partition("p".to_string())
        .set_dynamic_partition(true)
        .with_file_rolling_rows(100)
        .with_file_rolling_bytes(0)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    let make_batch = |keys: Vec<i64>| {
        let rows = keys.len();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(keys)) as ArrayRef,
                Arc::new(StringArray::from_iter_values((0..rows).map(|_| "a")))
                    as ArrayRef,
                Arc::new(StringArray::from_iter_values((0..rows).map(|_| "x")))
                    as ArrayRef,
            ],
        )
        .unwrap()
    };
    let bucket0 = keys_in_bucket(0, 80);
    let bucket1 = keys_in_bucket(1, 80);
    // Four batches routed 60/60/20/20 to buckets 0/1/0/1: each bucket has
    // 80 rows total, below the 100-row threshold, even though the combined
    // input exceeds it.
    for keys in [
        &bucket0[..60],
        &bucket1[..60],
        &bucket0[60..],
        &bucket1[60..],
    ] {
        writer
            .write_record_batch(make_batch(keys.to_vec()))
            .await
            .unwrap();
    }
    let outputs = writer.flush_and_close().await.unwrap();
    let mut row_counts: Vec<usize> = outputs.iter().map(|o| o.row_count).collect();
    row_counts.sort_unstable();
    assert_eq!(row_counts, vec![80, 80], "outputs: {outputs:?}");
    let mut buckets: Vec<u32> = outputs
        .iter()
        .map(|output| {
            extract_hash_bucket_id(&output.file_path).expect("bucket suffix in file name")
        })
        .collect();
    buckets.sort_unstable();
    assert_eq!(buckets, vec![0, 1], "outputs: {outputs:?}");
}

#[derive(Debug)]
struct RejectCountingPool {
    inner: GreedyMemoryPool,
    limit: usize,
    rejects: AtomicUsize,
}

impl fmt::Display for RejectCountingPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RejectCountingPool")
    }
}

impl MemoryPool for RejectCountingPool {
    fn name(&self) -> &str {
        "RejectCountingPool"
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }
    fn shrink(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.shrink(reservation, additional);
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        let result = self.inner.try_grow(reservation, additional);
        if result.is_err()
            && reservation
                .consumer()
                .name()
                .starts_with("PartitioningWriterPending")
        {
            self.rejects.fetch_add(1, Ordering::SeqCst);
        }
        result
    }
}

#[derive(Debug)]
struct SortBlockingPool {
    inner: Arc<dyn MemoryPool>,
    limit: Option<usize>,
    armed: AtomicBool,
    blocked: AtomicBool,
    released: Mutex<bool>,
    wake: Condvar,
}

impl SortBlockingPool {
    fn new(inner: Arc<dyn MemoryPool>, limit: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            limit,
            armed: AtomicBool::new(false),
            blocked: AtomicBool::new(false),
            released: Mutex::new(false),
            wake: Condvar::new(),
        })
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }

    async fn wait_blocked(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !self.blocked.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("sorter never blocked");
    }
}

impl fmt::Display for SortBlockingPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SortBlockingPool")
    }
}

impl MemoryPool for SortBlockingPool {
    fn name(&self) -> &str {
        "SortBlockingPool"
    }
    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }
    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }
    fn shrink(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.shrink(reservation, additional);
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        match self.limit {
            Some(limit) => MemoryLimit::Finite(limit),
            None => self.inner.memory_limit(),
        }
    }
    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        let result = self.inner.try_grow(reservation, additional);
        if result.is_ok()
            && reservation.consumer().name().starts_with("ExternalSorter[")
            && self.armed.swap(false, Ordering::SeqCst)
        {
            self.blocked.store(true, Ordering::SeqCst);
            tokio::task::block_in_place(|| {
                let guard = self.released.lock().unwrap();
                let _ = self
                    .wake
                    .wait_timeout_while(guard, Duration::from_secs(30), |done| !*done)
                    .unwrap();
            });
        }
        result
    }
}

async fn open_shared_writer(
    pool: &Arc<dyn MemoryPool>,
    dir: &tempfile::TempDir,
    buckets: usize,
    pool_size: Option<&str>,
) -> lakesoul_io::writer::SendableWriter {
    let mut config = pk_config(dir.path(), buckets)
        .with_file_rolling_rows(0)
        .with_file_rolling_bytes(0);
    if let Some(pool_size) = pool_size {
        config = config.with_option("pool_size", pool_size);
    }
    let session =
        LakeSoulIOSession::try_new_with_memory_pool(config.build(), Some(pool.clone()))
            .unwrap();
    create_writer(Arc::new(session)).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn shared_pool_allows_parallel_one_bucket_sorts() {
    for (label, inner, limit) in [
        (
            "finite",
            Arc::new(FairSpillPool::new(1024 * 1024 * 1024)) as Arc<dyn MemoryPool>,
            Some(1024 * 1024 * 1024),
        ),
        (
            "unbounded",
            Arc::new(UnboundedMemoryPool::default()) as Arc<dyn MemoryPool>,
            None,
        ),
    ] {
        let pool = SortBlockingPool::new(inner, limit);
        let dyn_pool: Arc<dyn MemoryPool> = pool.clone();
        pool.armed.store(true, Ordering::SeqCst);
        let dir_a = tempdir().unwrap();
        let mut writer_a = open_shared_writer(&dyn_pool, &dir_a, 1, None).await;
        writer_a
            .write_record_batch(batch(0, 100, 64))
            .await
            .unwrap();
        let flush_a = tokio::spawn(async move {
            let result = writer_a.flush().await;
            (writer_a, result)
        });
        pool.wait_blocked().await;

        let dir_b = tempdir().unwrap();
        let mut writer_b = open_shared_writer(&dyn_pool, &dir_b, 1, None).await;
        writer_b
            .write_record_batch(batch(0, 100, 64))
            .await
            .unwrap();
        let outputs_b = tokio::time::timeout(Duration::from_secs(3), writer_b.flush())
            .await
            .unwrap_or_else(|_| {
                panic!("{label}: sibling one-bucket writer was serialized")
            })
            .unwrap();
        assert_eq!(
            outputs_b.iter().map(|o| o.row_count).sum::<usize>(),
            100,
            "{label}"
        );
        pool.release();
        let (writer_a, result_a) = flush_a.await.unwrap();
        assert_eq!(
            result_a.unwrap().iter().map(|o| o.row_count).sum::<usize>(),
            100
        );
        writer_a.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_pool_size_options_do_not_collapse_shared_budget() {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(256 * 1024 * 1024));
    let dir_sibling_a = tempdir().unwrap();
    let _sibling_a = open_shared_writer(&pool, &dir_sibling_a, 8, None).await;
    let dir_sibling_b = tempdir().unwrap();
    let _sibling_b = open_shared_writer(&pool, &dir_sibling_b, 8, Some("64MB")).await;
    let dir_target = tempdir().unwrap();
    let mut target = open_shared_writer(&pool, &dir_target, 8, None).await;
    target.write_record_batch(batch(0, 400, 100)).await.unwrap();
    let outputs = target.flush().await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 400);
    assert_eq!(
        outputs.len(),
        8,
        "mixed pool_size options collapsed the shared pending budget"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_writer_does_not_fragment_sibling_files() {
    let limit = 16 * 1024 * 1024;
    let pool = Arc::new(RejectCountingPool {
        inner: GreedyMemoryPool::new(limit),
        limit,
        rejects: AtomicUsize::new(0),
    });
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let held = MemoryConsumer::new("external").register(&shared);
    held.try_grow(14 * 1024 * 1024).unwrap();

    let dir_waiter = tempdir().unwrap();
    let mut waiter = open_shared_writer(&shared, &dir_waiter, 1, Some("16MB")).await;
    waiter
        .write_record_batch(batch(0, 1, 3 * 1024 * 1024))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.rejects.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("waiter never contended for memory");

    let dir_sibling = tempdir().unwrap();
    let mut sibling = open_shared_writer(&shared, &dir_sibling, 1, Some("16MB")).await;
    for i in 0..100 {
        sibling
            .write_record_batch(batch(i * 10, 10, 100))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let outputs = sibling.flush().await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 1000);
    assert_eq!(
        outputs.len(),
        1,
        "one blocked writer fragmented a sibling's files: {}",
        outputs.len()
    );

    held.free();
    let waiter_outputs = tokio::time::timeout(Duration::from_secs(5), waiter.flush())
        .await
        .expect("waiter did not finish after memory was released")
        .unwrap();
    assert_eq!(waiter_outputs.iter().map(|o| o.row_count).sum::<usize>(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_sort_keeps_pending_reservation() {
    let limit = 64 * 1024 * 1024;
    let pool = SortBlockingPool::new(Arc::new(FairSpillPool::new(limit)), Some(limit));
    let dyn_pool: Arc<dyn MemoryPool> = pool.clone();
    pool.armed.store(true, Ordering::SeqCst);

    let dir_a = tempdir().unwrap();
    let mut writer_a = open_shared_writer(&dyn_pool, &dir_a, 1, None).await;
    writer_a
        .write_record_batch(batch(0, 100, 64))
        .await
        .unwrap();
    let flush_a = tokio::spawn(async move { writer_a.flush().await });
    pool.wait_blocked().await;

    let dir_b = tempdir().unwrap();
    let mut writer_b = open_shared_writer(&dyn_pool, &dir_b, 1, None).await;
    let payload_bytes = 16 * 1024 * 1024;
    let (watched, marker) = watched_batch(0, payload_bytes / 1024, 1024);
    writer_b.write_record_batch(watched).await.unwrap();
    let mut flush_b = Box::pin(writer_b.flush());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        marker.strong_count() > 0,
        "second flush should be queued behind the blocked sort"
    );
    assert!(
        pool.reserved() >= payload_bytes,
        "queued sort batches lost their pool reservation: reserved={} payload={}",
        pool.reserved(),
        payload_bytes
    );
    pool.release();
    flush_a.await.unwrap().unwrap();
    let outputs_b = tokio::time::timeout(Duration::from_secs(10), &mut flush_b)
        .await
        .expect("queued flush did not finish after sort released")
        .unwrap();
    assert_eq!(
        outputs_b.iter().map(|o| o.row_count).sum::<usize>(),
        payload_bytes / 1024
    );
    assert_eq!(marker.strong_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_batch_sort_reclaims_sibling_windows() {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(16 * 1024 * 1024));
    let mut siblings = Vec::new();
    for _ in 0..3 {
        let dir = tempdir().unwrap();
        let mut writer = open_shared_writer(&pool, &dir, 1, None).await;
        for i in 0..4 {
            writer
                .write_record_batch(batch(i * 200, 200, 1000))
                .await
                .unwrap();
        }
        siblings.push((dir, writer));
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.reserved() < 2 * 1024 * 1024 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("sibling pending windows were not reserved");

    let dir = tempdir().unwrap();
    let mut target = open_shared_writer(&pool, &dir, 1, None).await;
    target
        .write_record_batch(batch(0, 2048, 1024))
        .await
        .unwrap();
    let outputs = tokio::time::timeout(Duration::from_secs(10), target.flush())
        .await
        .expect("large batch sort did not reclaim sibling windows")
        .unwrap();
    assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 2048);
    for (_dir, mut writer) in siblings {
        let outputs = tokio::time::timeout(Duration::from_secs(10), writer.flush())
            .await
            .expect("sibling flush did not finish")
            .unwrap();
        assert_eq!(outputs.iter().map(|o| o.row_count).sum::<usize>(), 800);
    }
}
