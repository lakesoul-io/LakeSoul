// SPDX-FileCopyrightText: LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use crate::cache::disk_cache::DiskCache;
use crate::cache::paging::PageCache;
use crate::cache::stats::{AtomicIntCacheStats, CacheStats};
use std::sync::{Arc, OnceLock};

pub mod disk_cache;
pub mod paging;
pub mod read_through;
pub mod stats;
pub mod store_namespace;
pub use read_through::ReadThroughCache;

/// The page size of the process-wide disk cache.
///
/// Cached reads are stored in pages of this size, aligned to the start of the
/// file, so two reads of one file share cache entries exactly when they touch
/// the same pages.
pub const LAKESOUL_CACHE_PAGE_BYTES: usize = 4 * 1024 * 1024;

static LAKESOUL_CACHE: OnceLock<Arc<DiskCache>> = OnceLock::new();

/// Shared read stats for all LakeSoul read-through caches in this process.
static LAKESOUL_CACHE_STATS: OnceLock<Arc<dyn CacheStats>> = OnceLock::new();

/// Returns the process-wide cache stats handle, creating it on first use.
///
/// All read-through stores must share the same stats instance so that the
/// exported metrics aggregate across sessions/readers.
pub(crate) fn get_lakesoul_cache_stats_handle() -> Arc<dyn CacheStats> {
    LAKESOUL_CACHE_STATS
        .get_or_init(|| Arc::new(AtomicIntCacheStats::new()))
        .clone()
}

/// A point-in-time snapshot of the LakeSoul disk cache stats.
#[derive(Debug, Clone, Copy, Default)]
pub struct LakesoulCacheStatsSnapshot {
    /// Total page reads on the cache.
    pub total_reads: u64,
    /// Total page misses on the cache.
    pub total_misses: u64,
    /// Total bytes served from the cache.
    pub hit_bytes: u64,
    /// Total bytes served after a cache miss.
    pub miss_bytes: u64,
    /// Total bytes fetched from the inner store (e.g. S3).
    pub insert_bytes: u64,
    /// Current cache usage in bytes.
    pub usage_bytes: u64,
    /// Cache capacity in bytes.
    pub capacity_bytes: u64,
}

/// Returns a snapshot of the LakeSoul disk cache stats.
///
/// Returns `None` if the cache has not been initialized, e.g. when
/// `LAKESOUL_CACHE` is not set or no read-through store has been created yet.
pub fn lakesoul_cache_stats() -> Option<LakesoulCacheStatsSnapshot> {
    let stats = LAKESOUL_CACHE_STATS.get()?;
    let cache = LAKESOUL_CACHE.get()?;
    Some(LakesoulCacheStatsSnapshot {
        total_reads: stats.total_reads(),
        total_misses: stats.total_misses(),
        hit_bytes: stats.total_hit_bytes(),
        miss_bytes: stats.total_miss_bytes(),
        insert_bytes: stats.total_insert_bytes(),
        usage_bytes: cache.size() as u64,
        capacity_bytes: cache.capacity() as u64,
    })
}

/// Default L2 (local disk) cache capacity when `LAKESOUL_CACHE_SIZE` is unset.
const DEFAULT_CACHE_SIZE_BYTES: usize = 1024 * 1024 * 1024;

/// Parse a human-readable byte size such as `512MiB`, `1GiB`, `1024KiB`,
/// `1048576` or `0`.
///
/// The previous implementation sliced the last three bytes off the string with
/// `split_off`, which panicked for values shorter than three bytes (for
/// example `LAKESOUL_CACHE_SIZE=0`) and silently truncated any unit it did not
/// recognise.  Parse defensively instead: unknown or malformed values yield
/// `None` and fall back to the documented default.
fn parse_byte_size(value: &str) -> Option<usize> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lowered = trimmed.to_ascii_lowercase();
    let (number, multiplier) = [
        ("kib", 1024usize),
        ("mib", 1024 * 1024),
        ("gib", 1024 * 1024 * 1024),
        ("tib", 1024usize.pow(4)),
        ("kb", 1_000),
        ("mb", 1_000_000),
        ("gb", 1_000_000_000),
        ("tb", 1_000_000_000_000),
        ("b", 1),
    ]
    .into_iter()
    .find_map(|(suffix, multiplier)| {
        lowered
            .strip_suffix(suffix)
            .map(|number| (number, multiplier))
    })
    .unwrap_or((lowered.as_str(), 1));
    let number = number.trim().parse::<usize>().ok()?;
    number.checked_mul(multiplier)
}

/// Smallest explicitly configured L2 capacity that behaves well.
///
/// The page cache evicts whole 4 MiB pages.  With a capacity that is small
/// relative to the data files a cold scan of a 10M-row table touches (25 GiB
/// here), a 512 MiB cache thrashed so badly that the first query spent
/// 148-352 s in plan setup, while disabling the cache took 8.7 s and a 2 GiB
/// cache 29.8 s.  An explicit setting below this floor is therefore disabled
/// with a warning (matching `LAKESOUL_CACHE_SIZE=0` semantics) instead of
/// silently degrading.  `LAKESOUL_CACHE_MIN_BYTES` overrides the floor.
const MIN_USEFUL_EXPLICIT_CACHE_BYTES: usize = 2 * 1024 * 1024 * 1024;

/// Apply the explicit-cache floor: `0` stays disabled, sizes below the floor
/// are disabled, and the environment can lower the floor for small datasets.
fn clamp_explicit_cache_size(configured: usize, floor: usize) -> usize {
    if configured == 0 || configured >= floor {
        configured
    } else {
        0
    }
}

/// Get and init Lakesoul Cache
pub(crate) fn get_lakesoul_cache() -> Arc<DiskCache> {
    LAKESOUL_CACHE
        .get_or_init(|| -> Arc<DiskCache> {
            let floor = std::env::var("LAKESOUL_CACHE_MIN_BYTES")
                .ok()
                .and_then(|raw| parse_byte_size(&raw))
                .unwrap_or(MIN_USEFUL_EXPLICIT_CACHE_BYTES);
            let cache_size = match std::env::var("LAKESOUL_CACHE_SIZE") {
                Ok(raw) => match parse_byte_size(&raw) {
                    Some(bytes) => {
                        let effective = clamp_explicit_cache_size(bytes, floor);
                        if effective == 0 && bytes > 0 {
                            warn!(
                                requested_bytes = bytes,
                                floor_bytes = floor,
                                "LAKESOUL_CACHE_SIZE is below the useful floor; \
                                 disabling the L2 data cache (set \
                                 LAKESOUL_CACHE_MIN_BYTES to override)"
                            );
                            0
                        } else {
                            info!("LAKESOUL_CACHE_SIZE: {} ({} bytes)", raw, bytes);
                            bytes
                        }
                    }
                    None => {
                        warn!(
                            "ignoring invalid LAKESOUL_CACHE_SIZE={:?}; using {} bytes",
                            raw, DEFAULT_CACHE_SIZE_BYTES
                        );
                        DEFAULT_CACHE_SIZE_BYTES
                    }
                },
                Err(_) => DEFAULT_CACHE_SIZE_BYTES,
            };
            Arc::new(DiskCache::new(cache_size, LAKESOUL_CACHE_PAGE_BYTES))
        })
        .clone()
}

#[cfg(test)]
pub mod test {
    #[test]
    fn explicit_small_l2_capacity_is_disabled_by_floor() {
        const GIB: usize = 1024 * 1024 * 1024;
        // Disabled stays disabled; sizes below the floor become disabled
        // (measured 512 MiB cold-query plan setup: 148-352 s vs 8.7 s off).
        assert_eq!(clamp_explicit_cache_size(0, 2 * GIB), 0);
        assert_eq!(clamp_explicit_cache_size(512 * 1024 * 1024, 2 * GIB), 0);
        assert_eq!(clamp_explicit_cache_size(2 * GIB, 2 * GIB), 2 * GIB);
        assert_eq!(clamp_explicit_cache_size(4 * GIB, 2 * GIB), 4 * GIB);
        // An explicit lower floor (small datasets) keeps a 512 MiB cache.
        assert_eq!(
            clamp_explicit_cache_size(512 * 1024 * 1024, 256 * 1024 * 1024),
            512 * 1024 * 1024
        );
    }

    use crate::cache::ReadThroughCache;
    use crate::cache::clamp_explicit_cache_size;
    use crate::cache::disk_cache::DiskCache;
    use crate::cache::paging::PageCache;
    use crate::cache::stats::{AtomicIntCacheStats, CacheReadStats};
    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::*;
    use futures::StreamExt;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;
    use url::Url;

    /// Regression for the `LAKESOUL_CACHE_SIZE=0` panic: the old parser did
    /// `s.split_off(s.len() - 3)` and aborted the process for strings shorter
    /// than three bytes. Every accepted form must parse to the documented
    /// number of bytes.
    #[test]
    fn parses_cache_size_units_and_short_values() {
        for (input, expected) in [
            ("0", Some(0)),
            ("1", Some(1)),
            ("1024", Some(1024)),
            ("512MiB", Some(512 * 1024 * 1024)),
            ("1GiB", Some(1024 * 1024 * 1024)),
            ("2TiB", Some(2 * 1024usize.pow(4))),
            ("64KiB", Some(64 * 1024)),
            ("1KiB", Some(1024)),
            ("8mb", Some(8_000_000)),
            ("100b", Some(100)),
            ("  256 MiB ", Some(256 * 1024 * 1024)),
        ] {
            assert_eq!(
                super::parse_byte_size(input),
                expected,
                "unexpected parse for {input:?}"
            );
        }
        for invalid in ["", " ", "abc", "MiB", "1.5GiB", "-1", "12XiB"] {
            assert_eq!(
                super::parse_byte_size(invalid),
                None,
                "expected {invalid:?} to be rejected"
            );
        }
    }

    fn test_parquet_bytes() -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes
    }

    async fn count_rows(ctx: &SessionContext, path: &str) -> usize {
        let df = ctx
            .read_parquet(path, ParquetReadOptions::default())
            .await
            .unwrap();

        let mut stream = df.execute_stream().await.unwrap();
        let mut total_rows = 0usize;
        while let Some(batch) = stream.next().await {
            total_rows += batch.unwrap().num_rows();
        }
        total_rows
    }

    #[tokio::test]
    async fn test_local_s3_cache() {
        let config = SessionConfig::new()
            .with_target_partitions(1)
            .set_bool("datafusion.execution.coalesce_batches", false)
            .set_u64("datafusion.execution.batch_size", 4096)
            .with_parquet_pruning(true)
            .with_repartition_joins(false);
        let runtime = Arc::new(RuntimeEnvBuilder::new().build().unwrap());
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .build();
        let ctx = SessionContext::new_with_state(state);

        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("base-0.parquet"), test_parquet_bytes().into())
            .await
            .unwrap();

        let cache_dir = tempfile::tempdir().unwrap();
        let disk_cache = Arc::new(DiskCache::with_path(
            64 * 1024 * 1024,
            1024,
            cache_dir.path().join("cache"),
        ));
        let stats = Arc::new(AtomicIntCacheStats::new());
        let cache_s3_store = Arc::new(ReadThroughCache::new_with_stats(
            store,
            disk_cache.clone(),
            stats.clone(),
        ));

        let url = Url::parse("s3://lakesoul-test-bucket/").unwrap();
        ctx.runtime_env()
            .register_object_store(&url, cache_s3_store);

        let path = "s3://lakesoul-test-bucket/base-0.parquet";
        assert_eq!(count_rows(&ctx, path).await, 3);
        assert!(disk_cache.size() > 0);
        let misses_after_first_read = stats.total_misses();

        assert_eq!(count_rows(&ctx, path).await, 3);
        assert_eq!(stats.total_misses(), misses_after_first_read);
    }
}
