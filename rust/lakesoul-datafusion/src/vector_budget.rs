// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Process-wide memory admission for vector queries.
//!
//! Vector retrieval has two memory peaks that must not stack across concurrent
//! queries: loading an index shard set (`eager` can materialize a whole table
//! index) and probing it.  This module estimates a query's peak from catalog
//! metadata (`lakesoul_vector::estimate`) and admits it against a byte budget
//! implemented as a global semaphore.  The estimate uses the *user's* nprobe
//! and never changes query semantics: when a query cannot be admitted it fails
//! with an actionable error instead of silently degrading nprobe or swapping.
//!
//! `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` overrides the budget (default: the
//! vector memory budget from `lakesoul-vector`'s cache configuration).
//! `LAKESOUL_VECTOR_QUERY_QUEUE_TIMEOUT_MS` bounds the wait for admission
//! (default 10 s).  `LAKESOUL_VECTOR_SEARCH_TIMEOUT_MS` bounds the whole
//! search (default 30 s).

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use datafusion::error::{DataFusionError, Result};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use lakesoul_vector::estimate;

/// Overrides the maximum bytes one query may reserve.
pub const ENV_QUERY_BUDGET_BYTES: &str = "LAKESOUL_VECTOR_QUERY_BUDGET_BYTES";
/// Maximum time to wait for admission before failing with a queue timeout.
pub const ENV_QUEUE_TIMEOUT_MS: &str = "LAKESOUL_VECTOR_QUERY_QUEUE_TIMEOUT_MS";
/// Maximum end-to-end latency of one vector search.
pub const ENV_SEARCH_TIMEOUT_MS: &str = "LAKESOUL_VECTOR_SEARCH_TIMEOUT_MS";

const DEFAULT_QUEUE_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_SEARCH_TIMEOUT_MS: u64 = 30_000;
/// Semaphore permits are counted in this unit so budgets up to 4 TiB fit u32.
const PERMIT_UNIT_BYTES: u64 = 1024 * 1024;

/// Query admission state derived from the environment and the vector cache
/// configuration.
#[derive(Debug)]
pub struct VectorQueryBudget {
    semaphore: Arc<Semaphore>,
    budget_bytes: u64,
    queue_timeout: Duration,
    search_timeout: Duration,
}

impl VectorQueryBudget {
    fn from_env() -> Self {
        let cache_budget = lakesoul_vector::cache_config::config().memory_bytes() as u64;
        // The cache switch must not erase the query working-set budget: when
        // caching is disabled, fall back to the configured memory size (or a
        // sane 1 GiB) so a cold query can still allocate its scan buffers.
        let configured_budget = std::env::var("LAKESOUL_VECTOR_MEMORY_BYTES")
            .ok()
            .and_then(|value| lakesoul_vector::cache_config::parse_bytes_public(&value))
            .map(|bytes| bytes as u64)
            .unwrap_or(1024 * 1024 * 1024);
        let fallback_budget = if cache_budget > 0 {
            cache_budget
        } else {
            configured_budget
        };
        let budget_bytes = std::env::var(ENV_QUERY_BUDGET_BYTES)
            .ok()
            .and_then(|value| lakesoul_vector::cache_config::parse_bytes_public(&value))
            .map(|bytes| bytes as u64)
            .unwrap_or(fallback_budget);
        let queue_timeout = Duration::from_millis(
            std::env::var(ENV_QUEUE_TIMEOUT_MS)
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(DEFAULT_QUEUE_TIMEOUT_MS),
        );
        let search_timeout = Duration::from_millis(
            std::env::var(ENV_SEARCH_TIMEOUT_MS)
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|value| *value > 0)
                .unwrap_or(DEFAULT_SEARCH_TIMEOUT_MS),
        );
        let permits = (budget_bytes / PERMIT_UNIT_BYTES).max(1);
        let permits = u32::try_from(permits).unwrap_or(u32::MAX).max(1);
        Self {
            semaphore: Arc::new(Semaphore::new(permits as usize)),
            budget_bytes,
            queue_timeout,
            search_timeout,
        }
    }

    pub fn budget_bytes(&self) -> u64 {
        self.budget_bytes
    }

    pub fn queue_timeout(&self) -> Duration {
        self.queue_timeout
    }

    pub fn search_timeout(&self) -> Duration {
        self.search_timeout
    }

    /// Estimate the peak bytes of one query from catalog metadata.
    pub fn estimate_query_bytes(
        eager: bool,
        n_shards: u64,
        nprobe: usize,
        nlist: usize,
        dim: usize,
        shard_bytes: &[u64],
        parallelism: usize,
    ) -> u64 {
        estimate::query_bytes(
            eager,
            n_shards,
            nprobe,
            nlist,
            dim,
            shard_bytes,
            parallelism,
        )
    }

    /// Reserve `estimate_bytes` for the duration of the returned permit.
    pub async fn admit(&self, estimate_bytes: u64) -> Result<OwnedSemaphorePermit> {
        if estimate_bytes > self.budget_bytes {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "vector search needs an estimated {} but the vector query budget is {} \
                 (LAKESOUL_VECTOR_MEMORY_BYTES / {ENV_QUERY_BUDGET_BYTES}); \
                 reduce nprobe, use lazy loading (LAKESOUL_VECTOR_LAZY_INDEX=1), \
                 raise the budget, or query fewer rows",
                format_bytes(estimate_bytes),
                format_bytes(self.budget_bytes),
            )));
        }
        let units = estimate_bytes
            .div_ceil(PERMIT_UNIT_BYTES)
            .clamp(1, self.budget_bytes.div_ceil(PERMIT_UNIT_BYTES).max(1));
        let units = u32::try_from(units).unwrap_or(u32::MAX).max(1);
        let semaphore = Arc::clone(&self.semaphore);
        match tokio::time::timeout(
            self.queue_timeout,
            semaphore.acquire_many_owned(units),
        )
        .await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(DataFusionError::ResourcesExhausted(
                "vector search admission semaphore was closed".to_string(),
            )),
            Err(_) => Err(DataFusionError::Execution(format!(
                "vector_search_queue_timeout: waited {} for {} of vector query budget {}; \
                 concurrent vector queries are saturating the budget",
                self.queue_timeout.as_millis(),
                format_bytes(estimate_bytes),
                format_bytes(self.budget_bytes),
            ))),
        }
    }
}

fn format_bytes(bytes: u64) -> String {
    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;
    if bytes >= GIB && bytes.is_multiple_of(GIB) {
        format!("{} GiB", bytes / GIB)
    } else if bytes >= MIB && bytes.is_multiple_of(MIB) {
        format!("{} MiB", bytes / MIB)
    } else {
        format!("{bytes} bytes")
    }
}

static BUDGET: LazyLock<VectorQueryBudget> = LazyLock::new(VectorQueryBudget::from_env);

/// Process-wide vector-query admission budget.
pub fn budget() -> &'static VectorQueryBudget {
    &BUDGET
}
