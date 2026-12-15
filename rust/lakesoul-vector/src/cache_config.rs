//! Central vector-cache configuration.
//!
//! The cache implementation spans three physical tiers (L1 process memory,
//! L2 local SSD, L3 object storage).  Historically each tier and each
//! sub-cache read its own environment variable, which made the public surface
//! hard to reason about.  This module parses the small public surface once and
//! derives all internal sub-budgets:
//!
//! ```text
//! LAKESOUL_CACHE                     disk cache switch (0 disables all disk tiers)
//! LAKESOUL_CACHE_PATH                unified disk cache root
//! LAKESOUL_CACHE_SIZE                data-page disk cache bytes (0 disables)
//! LAKESOUL_INDEX_SSD_BYTES           index/derived disk cache bytes (0 disables)
//! LAKESOUL_VECTOR_LAZY_INDEX         auto / 1 / 0
//! ```
//!
//! `LAKESOUL_CACHE_PATH` is the only cache directory: data pages live under
//! `<root>/pages`, immutable index/derived files (vector segments, PK locator
//! indexes, ...) share `<root>/index-cache` and the
//! `LAKESOUL_INDEX_SSD_BYTES` budget, and decoded column blocks live under
//! `<root>/blocks`.  The former `LAKESOUL_INDEX_SSD_DIR` is ignored.
//!
//! Vector in-memory metadata caches and the default query admission budget use
//! an internal adaptive budget: 40% of the machine/cgroup memory limit clamped
//! to 1 GiB..32 GiB.  `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` overrides query
//! admission alone.  The former `LAKESOUL_VECTOR_CACHE` and
//! `LAKESOUL_VECTOR_MEMORY_BYTES` variables are ignored; explicit
//! `LAKESOUL_CACHE=0` disables all disk tiers while unset keeps per-tier
//! defaults (data pages off, index and decoded-block caches on).

use std::sync::LazyLock;

use tracing::debug;

/// Public: disk cache root directory.
pub const ENV_DISK_PATH: &str = "LAKESOUL_CACHE_PATH";
/// Public: disk cache switch; `0`/`false`/`off` disables every disk tier.
pub const ENV_PAGE_CACHE: &str = "LAKESOUL_CACHE";
/// Public: data-page disk cache capacity; `0` disables the page cache.
pub const ENV_DISK_BYTES: &str = "LAKESOUL_CACHE_SIZE";
/// Public: index/derived disk cache capacity; `0` disables the index cache.
pub const ENV_INDEX_DISK_BYTES: &str = "LAKESOUL_INDEX_SSD_BYTES";
/// Public: lazy-cluster mode (`auto`, `1`, `0`).
pub const ENV_LAZY_INDEX: &str = "LAKESOUL_VECTOR_LAZY_INDEX";

/// Removed vector-specific switches.  They are ignored; keeping the names here
/// lets tests clear them and lets the parser note them at debug level.
const IGNORED_ENV: &[&str] = &[
    "LAKESOUL_VECTOR_CACHE",
    "LAKESOUL_VECTOR_MEMORY_BYTES",
    "LAKESOUL_INDEX_MEMORY_BYTES",
    "LAKESOUL_INDEX_CACHE_BYTES",
    "LAKESOUL_VECTOR_INDEX_CACHE_BYTES",
    "LAKESOUL_INDEX_SSD_KIND",
];

/// Subdirectory of the unified cache root holding data-file pages.
const PAGES_SUBDIR: &str = "pages";
/// Subdirectory of the unified cache root holding immutable index/derived files.
const INDEX_SUBDIR: &str = "index-cache";
/// Subdirectory of the unified cache root holding decoded column blocks.
const BLOCKS_SUBDIR: &str = "blocks";

const DEFAULT_DISK_BYTES: usize = 1024 * 1024 * 1024;
/// Adaptive budget: a fraction of the machine/cgroup memory limit.
const ADAPTIVE_MEMORY_FRACTION: f64 = 0.40;
const ADAPTIVE_MEMORY_MIN_BYTES: usize = 1024 * 1024 * 1024;
const ADAPTIVE_MEMORY_MAX_BYTES: usize = 32 * 1024 * 1024 * 1024;
/// Cache split of the adaptive budget.  `cluster` (loaded shard indexes) and
/// `snapshot` (pinned whole-table snapshots) hold `Arc` references to the same
/// objects, so their budgets intentionally overlap: resident memory is bounded
/// by `max(cluster, snapshot) + block`, not by their sum.
// Lazy shards decode the whole selected cluster set; the block cache is
// unused by index-only queries, so give most of the unified budget to it.
const CLUSTER_FRACTION: usize = 90;
const SNAPSHOT_FRACTION: usize = 90;
const BLOCK_FRACTION: usize = 10;
const DEFAULT_BLOCK_TARGET_BYTES: usize = 256 * 1024;

/// The effective cache configuration for this process.
#[derive(Debug, Clone)]
pub struct VectorCacheConfig {
    /// Internal adaptive budget used for in-memory cache metadata and the
    /// default vector query admission limit (no longer configurable by env).
    memory_bytes: usize,
    disk_bytes: usize,
    disk_path: String,
    lazy_mode: LazyMode,
    cluster_bytes: usize,
    snapshot_bytes: usize,
    block_bytes: usize,
    block_target_bytes: usize,
    block_target_overridden: bool,
    block_rows_override: Option<usize>,
    block_source_cache: bool,
    /// Vector segment cache capacity (shares `index_disk_bytes`).
    index_ssd_bytes: usize,
    /// Shared index/derived disk cache budget (`LAKESOUL_INDEX_SSD_BYTES`)
    /// used by vector segments and PK locator indexes.
    index_disk_bytes: usize,
    index_ssd_path: String,
}

/// Lazy-cluster mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LazyMode {
    /// Lazy for shards with many clusters, eager for tiny shards.
    Auto,
    Always,
    Never,
}

impl LazyMode {
    pub fn enabled(self, cluster_count: usize) -> bool {
        match self {
            Self::Auto => cluster_count >= 64,
            Self::Always => true,
            Self::Never => false,
        }
    }
}

impl VectorCacheConfig {
    /// Parse the environment once; later changes are intentionally ignored,
    /// matching the process-wide `LazyLock` caches these values configure.
    ///
    /// In-memory cache metadata and the default query admission budget use an
    /// internal adaptive budget derived from the machine/cgroup memory limit
    /// ([`detect_memory_total`]): 40% clamped to 1 GiB..32 GiB.
    pub fn from_env() -> Self {
        Self::from_env_with_total(detect_memory_total())
    }

    fn from_env_with_total(total_memory: Option<usize>) -> Self {
        let memory_bytes = adaptive_memory_bytes(total_memory);
        let cache_value = std::env::var(ENV_PAGE_CACHE).ok();
        let normalized = cache_value
            .as_deref()
            .map(|value| value.trim().to_ascii_lowercase());
        let global_disk_off = matches!(
            normalized.as_deref(),
            Some("0") | Some("false") | Some("off")
        );
        let page_cache_on = !global_disk_off
            && cache_value
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty());
        let page_cache_size = env_bytes(ENV_DISK_BYTES).unwrap_or(DEFAULT_DISK_BYTES);
        let disk_bytes = if page_cache_on && page_cache_size > 0 {
            page_cache_size
        } else {
            0
        };
        let disk_path = std::env::var(ENV_DISK_PATH)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "lakesoul_cache_dir".to_string());
        let lazy_mode = match std::env::var(ENV_LAZY_INDEX).ok().as_deref() {
            // Eager loading is gone: a decoded shard can exceed the L1 budget,
            // and one oversized shard would reload on every query.  The old
            // switch is accepted for compatibility but still uses lazy core.
            Some("0") | Some("false") | Some("off") => {
                static WARNED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    tracing::warn!(
                        "LAKESOUL_VECTOR_LAZY_INDEX=0 is ignored: vector shards always load lazily"
                    );
                }
                LazyMode::Auto
            }
            Some("1") | Some("true") | Some("on") => LazyMode::Always,
            _ => LazyMode::Auto,
        };
        let env_percent = |name: &str| -> Option<usize> {
            std::env::var(name)
                .ok()
                .and_then(|value| {
                    value.trim().trim_end_matches('%').parse::<usize>().ok()
                })
                .map(|value| value.clamp(1, 100))
        };
        let cluster_fraction =
            env_percent("LAKESOUL_VECTOR_CLUSTER_FRACTION").unwrap_or(CLUSTER_FRACTION);
        let block_fraction =
            env_percent("LAKESOUL_VECTOR_BLOCK_FRACTION").unwrap_or(BLOCK_FRACTION);
        let cluster_bytes = if global_disk_off {
            0
        } else {
            expert_bytes("LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES")
                .unwrap_or_else(|| memory_bytes.saturating_mul(cluster_fraction) / 100)
        };
        let snapshot_bytes = if global_disk_off {
            0
        } else {
            expert_bytes("LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES")
                .unwrap_or_else(|| memory_bytes.saturating_mul(SNAPSHOT_FRACTION) / 100)
        };
        let block_bytes = if global_disk_off {
            0
        } else {
            expert_bytes("LAKESOUL_VECTOR_BLOCK_CACHE_BYTES")
                .or_else(|| {
                    memory_bytes
                        .checked_mul(block_fraction)
                        .map(|value| value / 100)
                })
                .unwrap_or(0)
        };
        let block_target = expert_bytes("LAKESOUL_VECTOR_BLOCK_BYTES");
        let block_target_overridden = block_target.is_some();
        let block_target_bytes = block_target.unwrap_or(DEFAULT_BLOCK_TARGET_BYTES);
        let block_rows_override = expert_bytes("LAKESOUL_VECTOR_BLOCK_ROWS");
        let block_source_cache = !std::env::var("LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE")
            .is_ok_and(|value| value == "0");
        let index_disk_bytes = if global_disk_off {
            0
        } else {
            env_bytes(ENV_INDEX_DISK_BYTES).unwrap_or(DEFAULT_DISK_BYTES)
        };
        let index_ssd_bytes = index_disk_bytes;
        let index_ssd_path =
            format!("{}/{}", disk_path.trim_end_matches('/'), INDEX_SUBDIR);
        if std::env::var("LAKESOUL_INDEX_SSD_DIR").is_ok() {
            static WARNED_DIR: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            if !WARNED_DIR.swap(true, std::sync::atomic::Ordering::Relaxed) {
                tracing::warn!(
                    "LAKESOUL_INDEX_SSD_DIR is ignored; index caches now live under {index_ssd_path} (configure LAKESOUL_CACHE_PATH)"
                );
            }
        }
        for name in IGNORED_ENV {
            if std::env::var_os(name).is_some() {
                debug!(variable = name, "removed cache variable is ignored");
            }
        }
        warn_deprecated();
        let config = Self {
            memory_bytes,
            disk_bytes,
            disk_path,
            lazy_mode,
            cluster_bytes,
            snapshot_bytes,
            block_bytes,
            block_target_bytes,
            block_target_overridden,
            block_rows_override,
            block_source_cache,
            index_ssd_bytes,
            index_disk_bytes,
            index_ssd_path,
        };
        debug!(?config, "cache configuration");
        config
    }

    pub fn memory_bytes(&self) -> usize {
        self.memory_bytes
    }

    /// Whether the data-page disk cache is enabled (`LAKESOUL_CACHE` is
    /// truthy and the parsed capacity is positive).
    pub fn disk_enabled(&self) -> bool {
        self.disk_bytes > 0
    }

    /// Alias with a clearer name for the data-page cache.
    pub fn page_cache_enabled(&self) -> bool {
        self.disk_enabled()
    }

    pub fn disk_bytes(&self) -> usize {
        self.disk_bytes
    }

    /// Capacity of the data-page disk cache, parsed from
    /// `LAKESOUL_CACHE_SIZE` and gated by `LAKESOUL_CACHE`.
    pub fn block_disk_bytes(&self) -> usize {
        self.disk_bytes
    }

    /// Vector index segment cache capacity; shares the shared index disk
    /// budget (`LAKESOUL_INDEX_SSD_BYTES`) with PK locator indexes.
    pub fn index_ssd_bytes(&self) -> usize {
        self.index_ssd_bytes
    }

    /// Shared index/derived disk cache capacity (`LAKESOUL_INDEX_SSD_BYTES`).
    pub fn index_disk_bytes(&self) -> usize {
        self.index_disk_bytes
    }

    /// Directory shared by all immutable index/derived disk cache files.
    pub fn index_ssd_path(&self) -> &str {
        &self.index_ssd_path
    }

    /// Root directory passed via `LAKESOUL_CACHE_PATH` (or the legacy
    /// working-directory default).
    pub fn disk_path(&self) -> &str {
        &self.disk_path
    }

    /// Directory for data-file pages under the unified root.
    pub fn pages_path(&self) -> String {
        format!("{}/{}", self.disk_path.trim_end_matches('/'), PAGES_SUBDIR)
    }

    /// Directory for decoded column blocks under the unified root.
    pub fn blocks_path(&self) -> String {
        format!("{}/{}", self.disk_path.trim_end_matches('/'), BLOCKS_SUBDIR)
    }

    pub fn lazy_mode(&self) -> LazyMode {
        self.lazy_mode
    }

    pub fn cluster_bytes(&self) -> usize {
        self.cluster_bytes
    }

    /// Budget available for eagerly loaded index bytes: the total vector
    /// budget minus the block cache reserved for lazy/decoded blocks.
    ///
    /// The auto eager/lazy decision uses this instead of the cluster budget so
    /// a table whose eager footprint fits the configured vector budget can
    /// stay resident (QPS-optimal) while a bigger table falls back to lazy.
    pub fn eager_index_budget(&self) -> usize {
        self.memory_bytes.saturating_sub(self.block_bytes)
    }

    pub fn snapshot_bytes(&self) -> usize {
        self.snapshot_bytes
    }

    pub fn block_bytes(&self) -> usize {
        self.block_bytes
    }

    pub fn block_target_bytes(&self) -> usize {
        self.block_target_bytes
    }

    pub fn block_source_cache(&self) -> bool {
        self.block_source_cache
    }

    /// Block rows for one vector column.  An explicit `...BLOCK_ROWS`
    /// override wins; otherwise the historical fixed 256 rows are used unless
    /// `LAKESOUL_VECTOR_BLOCK_BYTES` explicitly asks for a target size.
    pub fn block_rows(&self, row_bytes: usize) -> usize {
        if let Some(rows) = self.block_rows_override {
            return rows.max(1);
        }
        if !self.block_target_overridden {
            return 256;
        }
        (self.block_target_bytes / row_bytes.max(1)).clamp(32, 1024)
    }
}

static CONFIG: LazyLock<VectorCacheConfig> = LazyLock::new(VectorCacheConfig::from_env);

/// Process-wide configuration.
pub fn config() -> &'static VectorCacheConfig {
    &CONFIG
}

/// Best-effort machine/cgroup memory limit used for the adaptive budget.
///
/// Reads cgroup v2 `memory.max`, then cgroup v1 `memory.limit_in_bytes`, then
/// `/proc/meminfo`.  Returns `None` when every source is unreadable or reports
/// the "unlimited" sentinel.
pub fn detect_memory_total() -> Option<usize> {
    fn read_limit(path: &str) -> Option<usize> {
        let raw = std::fs::read_to_string(path).ok()?;
        let raw = raw.trim();
        if raw == "max" || raw.is_empty() {
            return None;
        }
        let value = raw.parse::<u64>().ok()?;
        // cgroup v1 reports a huge sentinel for "unlimited".
        if value >= (1u64 << 60) {
            return None;
        }
        usize::try_from(value).ok()
    }

    if let Some(limit) = read_limit("/sys/fs/cgroup/memory.max") {
        return Some(limit);
    }
    if let Some(limit) = read_limit("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
        return Some(limit);
    }
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kib = rest.trim().strip_suffix("kB")?.trim().parse::<u64>().ok()?;
            return usize::try_from(kib.saturating_mul(1024)).ok();
        }
    }
    None
}

/// Adaptive L1 budget: 40% of the machine/cgroup limit, clamped.
pub fn adaptive_memory_bytes(total_memory: Option<usize>) -> usize {
    let total = total_memory.unwrap_or(8 * 1024 * 1024 * 1024);
    ((total as f64 * ADAPTIVE_MEMORY_FRACTION) as usize)
        .clamp(ADAPTIVE_MEMORY_MIN_BYTES, ADAPTIVE_MEMORY_MAX_BYTES)
}

/// Parse a human-readable byte size (`512MiB`, `1GiB`, `1024`).
///
/// Public so sibling crates can parse their own byte-sized environment
/// variables with the same rules as the vector cache.
pub fn parse_bytes_public(value: &str) -> Option<usize> {
    parse_bytes(value)
}

fn env_bytes(name: &str) -> Option<usize> {
    let value = std::env::var(name).ok()?;
    parse_bytes(&value)
}

fn expert_bytes(name: &str) -> Option<usize> {
    env_bytes(name)
}

fn parse_bytes(value: &str) -> Option<usize> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let (number, multiplier) = if let Some(value) = value.strip_suffix("KiB") {
        (value, 1024usize)
    } else if let Some(value) = value.strip_suffix("MiB") {
        (value, 1024 * 1024)
    } else if let Some(value) = value.strip_suffix("GiB") {
        (value, 1024 * 1024 * 1024)
    } else if let Some(value) = value.strip_suffix("TiB") {
        (value, 1024 * 1024 * 1024 * 1024)
    } else {
        (value, 1)
    };
    number
        .trim()
        .parse::<usize>()
        .ok()
        .map(|n| n.saturating_mul(multiplier))
}

fn warn_deprecated() {
    const LEGACY: &[&str] = &[
        "LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES",
        "LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES",
        "LAKESOUL_VECTOR_BLOCK_CACHE_BYTES",
        "LAKESOUL_VECTOR_BLOCK_BYTES",
        "LAKESOUL_VECTOR_BLOCK_ROWS",
        "LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE",
        "LAKESOUL_INDEX_SSD_DIR",
    ];
    for name in LEGACY {
        if std::env::var(name).is_ok() {
            debug!(
                variable = name,
                "expert vector-cache variable accepted; public knobs are \
                 LAKESOUL_CACHE / LAKESOUL_CACHE_PATH / LAKESOUL_CACHE_SIZE / \
                 LAKESOUL_INDEX_SSD_BYTES"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    const ALL: &[&str] = &[
        ENV_DISK_PATH,
        ENV_DISK_BYTES,
        ENV_LAZY_INDEX,
        ENV_PAGE_CACHE,
        "LAKESOUL_VECTOR_CACHE",
        "LAKESOUL_VECTOR_MEMORY_BYTES",
        "LAKESOUL_INDEX_MEMORY_BYTES",
        "LAKESOUL_INDEX_CACHE_BYTES",
        "LAKESOUL_VECTOR_INDEX_CACHE_BYTES",
        "LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES",
        "LAKESOUL_VECTOR_SNAPSHOT_CACHE_BYTES",
        "LAKESOUL_VECTOR_BLOCK_CACHE_BYTES",
        "LAKESOUL_VECTOR_BLOCK_BYTES",
        "LAKESOUL_VECTOR_BLOCK_ROWS",
        "LAKESOUL_INDEX_SSD_BYTES",
        "LAKESOUL_INDEX_SSD_DIR",
    ];

    /// Clears the cache environment for one test and restores it on drop.
    /// Other modules initialize the process-wide `CONFIG` lazily, so leaving
    /// test variables (e.g. `LAKESOUL_CACHE=0`) behind can break tests
    /// running in parallel.
    struct CleanEnv {
        saved: Vec<(&'static str, Option<std::ffi::OsString>)>,
    }

    impl CleanEnv {
        fn new() -> Self {
            let saved = ALL
                .iter()
                .map(|name| (*name, std::env::var_os(name)))
                .collect();
            for name in ALL {
                // SAFETY: the tests in this module serialize environment access
                // through ENV_LOCK and do not run concurrently with each other.
                unsafe { std::env::remove_var(name) };
            }
            Self { saved }
        }
    }

    impl Drop for CleanEnv {
        fn drop(&mut self) {
            for (name, value) in &self.saved {
                // SAFETY: same serialization as `CleanEnv::new`.
                match value {
                    Some(value) => unsafe { std::env::set_var(name, value) },
                    None => unsafe { std::env::remove_var(name) },
                }
            }
        }
    }

    #[test]
    fn adaptive_defaults_split_the_internal_budget() {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _env = CleanEnv::new();
        let total = 8usize * 1024 * 1024 * 1024;
        let config = VectorCacheConfig::from_env_with_total(Some(total));
        let budget = adaptive_memory_bytes(Some(total));
        assert_eq!(config.memory_bytes(), budget);
        assert_eq!(budget, total * 40 / 100);
        assert_eq!(config.cluster_bytes(), budget * 90 / 100);
        assert_eq!(config.snapshot_bytes(), budget * 90 / 100);
        assert_eq!(config.block_bytes(), budget * 10 / 100);
        assert_eq!(config.index_ssd_bytes(), 1024 * 1024 * 1024);
        assert_eq!(config.block_rows(128), 256);
        assert!(!config.disk_enabled());
    }

    #[test]
    fn adaptive_budget_is_clamped_for_tiny_and_huge_machines() {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _env = CleanEnv::new();
        // 1 GiB machine -> 40% would be 410 MiB, clamped up to 1 GiB.
        let small = VectorCacheConfig::from_env_with_total(Some(1024 * 1024 * 1024));
        assert_eq!(small.memory_bytes(), 1024 * 1024 * 1024);
        // 1 TiB machine -> clamped down to 32 GiB.
        let huge = VectorCacheConfig::from_env_with_total(Some(1024usize.pow(4)));
        assert_eq!(huge.memory_bytes(), 32 * 1024 * 1024 * 1024);
        // Unreadable sources fall back to 8 GiB -> 3.2 GiB.
        let fallback = VectorCacheConfig::from_env_with_total(None);
        assert_eq!(
            fallback.memory_bytes(),
            (8u64 * 1024 * 1024 * 1024) as usize * 40 / 100
        );
    }

    #[test]
    fn removed_vector_switches_are_ignored() {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _env = CleanEnv::new();
        unsafe {
            std::env::set_var("LAKESOUL_VECTOR_CACHE", "0");
            std::env::set_var("LAKESOUL_VECTOR_MEMORY_BYTES", "64MiB");
            std::env::set_var("LAKESOUL_INDEX_MEMORY_BYTES", "32MiB");
        }
        let config = VectorCacheConfig::from_env_with_total(Some(8 * 1024 * 1024 * 1024));
        let total = 8usize * 1024 * 1024 * 1024;
        assert_eq!(config.memory_bytes(), adaptive_memory_bytes(Some(total)));
        assert_eq!(config.index_ssd_bytes(), 1024 * 1024 * 1024);
        assert_eq!(config.block_bytes(), config.memory_bytes() * 10 / 100);
    }

    #[test]
    fn expert_overrides_paths_and_ssd_dir_are_ignored() {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _env = CleanEnv::new();
        unsafe {
            std::env::set_var("LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES", "64MiB");
            std::env::set_var("LAKESOUL_CACHE", "1");
            std::env::set_var("LAKESOUL_CACHE_SIZE", "4GiB");
            std::env::set_var("LAKESOUL_INDEX_SSD_BYTES", "1MiB");
            std::env::set_var("LAKESOUL_INDEX_SSD_DIR", "/tmp/legacy-index");
            std::env::set_var("LAKESOUL_VECTOR_BLOCK_BYTES", "256KiB");
        }
        let config = VectorCacheConfig::from_env();
        assert_eq!(config.cluster_bytes(), 64 * 1024 * 1024);
        assert_eq!(config.block_disk_bytes(), 4 * 1024 * 1024 * 1024);
        assert_eq!(config.index_ssd_bytes(), 1024 * 1024);
        assert_eq!(config.index_disk_bytes(), 1024 * 1024);
        assert_eq!(config.index_ssd_path(), "lakesoul_cache_dir/index-cache");
        assert_eq!(config.pages_path(), "lakesoul_cache_dir/pages");
        assert_eq!(config.blocks_path(), "lakesoul_cache_dir/blocks");
        // Explicit target derives rows from the row width.
        assert!(config.block_rows(960) > 256);
    }

    #[test]
    fn cache_switch_tri_state_controls_disk_tiers() {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _env = CleanEnv::new();
        unsafe {
            std::env::set_var("LAKESOUL_CACHE_SIZE", "4GiB");
            std::env::set_var("LAKESOUL_CACHE_PATH", "/tmp/cache-root");
            std::env::set_var("LAKESOUL_INDEX_SSD_BYTES", "256MiB");
        }
        // Unset: data pages stay off, vector index/block caches use budgets.
        let config = VectorCacheConfig::from_env();
        assert!(!config.disk_enabled());
        assert_eq!(config.block_disk_bytes(), 0);
        assert_eq!(config.index_ssd_bytes(), 256 * 1024 * 1024);
        assert!(config.block_bytes() > 0);

        // Explicit off disables every disk tier.
        unsafe {
            std::env::set_var("LAKESOUL_CACHE", "0");
        }
        let config = VectorCacheConfig::from_env();
        assert!(!config.disk_enabled());
        assert_eq!(config.index_ssd_bytes(), 0);
        assert_eq!(config.index_disk_bytes(), 0);
        assert_eq!(config.block_bytes(), 0);
        assert_eq!(config.cluster_bytes(), 0);
        assert_eq!(config.snapshot_bytes(), 0);

        // Explicit on enables data pages too.
        unsafe {
            std::env::set_var("LAKESOUL_CACHE", "1");
        }
        let config = VectorCacheConfig::from_env();
        assert!(config.disk_enabled());
        assert_eq!(config.block_disk_bytes(), 4 * 1024 * 1024 * 1024);
        assert_eq!(config.index_ssd_bytes(), 256 * 1024 * 1024);
        assert_eq!(config.index_ssd_path(), "/tmp/cache-root/index-cache");
        assert_eq!(config.pages_path(), "/tmp/cache-root/pages");
        assert_eq!(config.blocks_path(), "/tmp/cache-root/blocks");

        // A zero page-cache size disables only the page tier.
        unsafe {
            std::env::set_var("LAKESOUL_CACHE_SIZE", "0");
        }
        let config = VectorCacheConfig::from_env();
        assert!(!config.disk_enabled());
        assert_eq!(config.block_disk_bytes(), 0);
        assert_eq!(config.index_ssd_bytes(), 256 * 1024 * 1024);
        assert!(config.block_bytes() > 0);
    }
}
