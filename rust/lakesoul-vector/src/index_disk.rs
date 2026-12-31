// SPDX-FileCopyrightText: Copyright 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Shared local disk cache for immutable derived index files.
//!
//! Vector index segments and PK locator mmap indexes are both immutable
//! derived artifacts: they can be rebuilt from the source data, are read with
//! `mmap` (or `pread` when small), and must not be evicted by ordinary data
//! page scans.  This module owns their shared directory and byte budget
//! (`LAKESOUL_INDEX_SSD_BYTES`) with a process-wide LRU.
//!
//! Files are addressed by path; callers choose a namespace and a stable key
//! and validate the file contents on open (segment magic/key or index
//! header/fingerprints).  Eviction unlinks files: open descriptors and
//! existing mappings remain valid on Unix, so a query that already opened an
//! entry is never invalidated underneath itself.  Long-lived caches that keep
//! such mappings can subscribe to eviction notifications to drop their handles
//! and let the unlinked storage be reclaimed.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use uuid::Uuid;

pub const SEGMENTS_NAMESPACE: &str = "segments";
pub const PK_NAMESPACE: &str = "pk";

/// Leftover `.tmp` files younger than this are assumed to be in-flight writes
/// (possibly from another process sharing the cache directory).
const TMP_MAX_AGE: Duration = Duration::from_secs(60 * 60);

struct Entry {
    size: u64,
    /// Recency tick; unique per live entry and ordered in `order`.
    tick: u64,
}

struct State {
    entries: HashMap<PathBuf, Entry>,
    /// Recency order in O(log n): the first entry is the LRU victim.
    order: BTreeMap<u64, PathBuf>,
    used: u64,
    capacity: u64,
    root: Option<PathBuf>,
    /// Namespace directories already created under `root`.
    dirs: HashMap<String, PathBuf>,
    clock: u64,
    /// Per-namespace counter of entries removed or unlinked from this cache.
    /// Templates capture it before opening files and require it unchanged at
    /// admission, so an eviction followed by a same-path rebuild cannot make
    /// an old mapping look current.
    namespace_eviction_epochs: HashMap<String, u64>,
}

/// Result of one LRU mutation: whether the entry was accepted, the paths that
/// should be unlinked after releasing the cache lock, and the tracked entries
/// whose removal increments the eviction epoch / notifies listeners.
struct InsertOutcome {
    accepted: bool,
    unlink: Vec<PathBuf>,
    evicted: Vec<PathBuf>,
}

pub struct IndexDiskCache {
    state: Mutex<State>,
}

impl IndexDiskCache {
    pub fn new(capacity: u64, root: PathBuf) -> Self {
        let root = if capacity == 0 {
            None
        } else {
            match std::fs::create_dir_all(&root) {
                Ok(()) => Some(root),
                Err(_) => None,
            }
        };
        let capacity = if root.is_some() { capacity } else { 0 };
        Self {
            state: Mutex::new(State {
                entries: HashMap::new(),
                order: BTreeMap::new(),
                used: 0,
                capacity,
                root,
                dirs: HashMap::new(),
                clock: 0,
                namespace_eviction_epochs: HashMap::new(),
            }),
        }
    }

    pub fn capacity(&self) -> u64 {
        self.state.lock().capacity
    }

    pub fn enabled(&self) -> bool {
        self.state.lock().capacity > 0
    }

    pub fn used_bytes(&self) -> u64 {
        self.state.lock().used
    }

    /// Tracked byte usage of one namespace directory (e.g. `segments` or `pk`).
    pub fn used_bytes_in(&self, namespace: &str) -> u64 {
        let state = self.state.lock();
        state
            .entries
            .iter()
            .filter(|(path, _)| {
                path.parent()
                    .and_then(|parent| parent.file_name())
                    .and_then(|name| name.to_str())
                    == Some(namespace)
            })
            .map(|(_, entry)| entry.size)
            .sum()
    }

    pub fn len(&self) -> usize {
        self.state.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return the directory of one namespace, creating it outside the state
    /// lock so a slow filesystem never blocks LRU lookups/inserts.
    fn namespace_dir(&self, namespace: &str) -> Option<PathBuf> {
        let (root, cached) = {
            let state = self.state.lock();
            (state.root.clone(), state.dirs.get(namespace).cloned())
        };
        let root = root?;
        if let Some(dir) = cached {
            return Some(dir);
        }
        let dir = root.join(namespace);
        if let Err(error) = std::fs::create_dir_all(&dir) {
            tracing::debug!(
                "failed to create index cache dir {}: {error}",
                dir.display()
            );
            return None;
        }
        let mut state = self.state.lock();
        Some(
            state
                .dirs
                .entry(namespace.to_string())
                .or_insert(dir)
                .clone(),
        )
    }

    /// Stable path for one immutable cache entry.
    pub fn path_for(
        &self,
        namespace: &str,
        key: &str,
        extension: &str,
    ) -> Option<PathBuf> {
        let dir = self.namespace_dir(namespace)?;
        Some(dir.join(format!("{:016x}.{extension}", fnv1a(key))))
    }

    pub fn temporary_path(&self, namespace: &str) -> Option<PathBuf> {
        let dir = self.namespace_dir(namespace)?;
        Some(dir.join(format!("{}.tmp", Uuid::new_v4())))
    }

    /// Look up a resident entry and mark it recently used.
    pub fn lookup(&self, path: &Path) -> Option<u64> {
        let mut state = self.state.lock();
        let size = state.entries.get(path)?.size;
        touch(&mut state, path);
        Some(size)
    }

    /// Whether `path` is currently tracked as a resident entry.
    pub fn is_resident(&self, path: &Path) -> bool {
        self.state.lock().entries.contains_key(path)
    }

    /// Number of entries removed or unlinked from `namespace` so far.
    pub fn eviction_epoch(&self, namespace: &str) -> u64 {
        self.state
            .lock()
            .namespace_eviction_epochs
            .get(namespace)
            .copied()
            .unwrap_or(0)
    }

    /// Whether every path is still resident and no entry in `namespace` has
    /// been evicted since `epoch`.
    pub fn paths_resident_since(
        &self,
        namespace: &str,
        paths: &[PathBuf],
        epoch: u64,
    ) -> bool {
        let state = self.state.lock();
        state
            .namespace_eviction_epochs
            .get(namespace)
            .copied()
            .unwrap_or(0)
            == epoch
            && paths.iter().all(|path| state.entries.contains_key(path))
    }

    /// Adopt an existing file into the LRU on first access after restart.
    pub fn adopt(&self, path: &Path) -> Option<u64> {
        {
            let mut state = self.state.lock();
            if let Some(size) = state.entries.get(path).map(|entry| entry.size) {
                touch(&mut state, path);
                return Some(size);
            }
        }
        let meta = std::fs::metadata(path).ok()?;
        if !meta.is_file() || meta.len() == 0 {
            return None;
        }
        let size = meta.len();
        let outcome = {
            let mut state = self.state.lock();
            if let Some(entry) = state.entries.get(path) {
                let size = entry.size;
                touch(&mut state, path);
                return Some(size);
            }
            Self::insert_locked(&mut state, path.to_path_buf(), size)
        };
        self.unlink_untracked_paths(&outcome.unlink);
        self.notify_evicted_paths(outcome.evicted);
        outcome.accepted.then_some(size)
    }

    /// Insert or refresh a complete file that already exists at `path`.
    /// Returns false when the entry is not cacheable (disabled, empty, or
    /// larger than the whole budget).
    pub fn insert(&self, path: PathBuf, size: u64) -> bool {
        let outcome = {
            let mut state = self.state.lock();
            Self::insert_locked(&mut state, path, size)
        };
        self.unlink_untracked_paths(&outcome.unlink);
        self.notify_evicted_paths(outcome.evicted);
        outcome.accepted
    }

    /// Update the LRU under the state lock and return the paths to unlink and
    /// the tracked entries whose removal must bump eviction epochs.
    fn insert_locked(state: &mut State, path: PathBuf, size: u64) -> InsertOutcome {
        if state.capacity == 0 || size == 0 || size > state.capacity {
            let old = state.entries.remove(&path);
            let mut evicted = Vec::new();
            if let Some(old) = &old {
                state.used = state.used.saturating_sub(old.size);
                state.order.remove(&old.tick);
                evicted.push(path.clone());
            }
            bump_eviction_epochs(state, &evicted);
            return InsertOutcome {
                accepted: false,
                unlink: vec![path],
                evicted,
            };
        }
        if let Some(old) = state.entries.remove(&path) {
            state.used = state.used.saturating_sub(old.size);
            state.order.remove(&old.tick);
        }
        let mut evicted = Vec::new();
        while state.used + size > state.capacity {
            let Some((_, oldest)) = state.order.pop_first() else {
                break;
            };
            if let Some(old) = state.entries.remove(&oldest) {
                state.used = state.used.saturating_sub(old.size);
                evicted.push(oldest);
            }
        }
        let tick = next_tick(state);
        state.entries.insert(path.clone(), Entry { size, tick });
        state.used = state.used.saturating_add(size);
        state.order.insert(tick, path);
        bump_eviction_epochs(state, &evicted);
        InsertOutcome {
            accepted: true,
            unlink: evicted.clone(),
            evicted,
        }
    }

    /// Forget an entry and unlink its backing file.
    pub fn invalidate(&self, path: &Path) -> Option<u64> {
        let (old, removed) = {
            let mut state = self.state.lock();
            let old = state.entries.remove(path);
            if let Some(old) = &old {
                state.used = state.used.saturating_sub(old.size);
                state.order.remove(&old.tick);
                bump_eviction_epochs(
                    &mut state,
                    std::slice::from_ref(&path.to_path_buf()),
                );
            }
            let removed = old.is_some();
            (old, removed)
        };
        let unlinked = self.unlink_untracked(path);
        if removed || unlinked {
            if !removed && unlinked {
                self.bump_eviction_epoch(path);
            }
            if !self.is_resident(path) {
                notify_evicted(&[path.to_path_buf()]);
            }
        }
        old.map(|entry| entry.size)
    }

    /// Unlink paths retired by the LRU without holding the state lock.
    ///
    /// A path is checked against the live entries again immediately before the
    /// unlink: if another thread re-inserted the same path while this thread
    /// was waiting to unlink it, the fresh file must be kept.
    fn unlink_untracked_paths(&self, paths: &[PathBuf]) {
        for path in paths {
            self.unlink_untracked(path);
        }
    }

    fn unlink_untracked(&self, path: &Path) -> bool {
        {
            let state = self.state.lock();
            if state.entries.contains_key(path) {
                return false;
            }
        }
        std::fs::remove_file(path).is_ok()
    }

    fn bump_eviction_epoch(&self, path: &Path) {
        let mut state = self.state.lock();
        bump_eviction_epochs(&mut state, std::slice::from_ref(&path.to_path_buf()));
    }

    fn notify_evicted_paths(&self, paths: Vec<PathBuf>) {
        let evicted: Vec<PathBuf> = paths
            .into_iter()
            .filter(|path| !self.is_resident(path))
            .collect();
        notify_evicted(&evicted);
    }
}

/// The namespace directory component of a cache entry path.
fn path_namespace(path: &Path) -> Option<&str> {
    path.parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str())
}

fn bump_eviction_epochs(state: &mut State, paths: &[PathBuf]) {
    for path in paths {
        if let Some(namespace) = path_namespace(path) {
            let epoch = state
                .namespace_eviction_epochs
                .entry(namespace.to_string())
                .or_default();
            *epoch = epoch.wrapping_add(1);
        }
    }
}

fn next_tick(state: &mut State) -> u64 {
    let tick = state.clock;
    state.clock = state.clock.wrapping_add(1);
    tick
}

/// `O(log n)` recency update: no linear scan of the whole cache on every hit.
fn touch(state: &mut State, path: &Path) {
    let Some(old_tick) = state.entries.get(path).map(|entry| entry.tick) else {
        return;
    };
    state.order.remove(&old_tick);
    let tick = next_tick(state);
    if let Some(entry) = state.entries.get_mut(path) {
        entry.tick = tick;
    }
    state.order.insert(tick, path.to_path_buf());
}

/// Callback invoked after a cached file has been removed from the cache and
/// unlinked from disk.  It runs after the cache lock is released, so listeners
/// may query the cache or drop their own handles without deadlocking.
type EvictionListener = Arc<dyn Fn(&Path) + Send + Sync + 'static>;

static EVICTION_LISTENERS: LazyLock<Mutex<Vec<EvictionListener>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

/// Register a process-wide callback for entries evicted from any index disk
/// cache instance.  Callers that retain mmap handles to cached files use this
/// to drop those handles when the cache unlinks their backing file.
pub fn subscribe_eviction<F>(listener: F)
where
    F: Fn(&Path) + Send + Sync + 'static,
{
    EVICTION_LISTENERS.lock().push(Arc::new(listener));
}

fn notify_evicted(paths: &[PathBuf]) {
    if paths.is_empty() {
        return;
    }
    let listeners = EVICTION_LISTENERS.lock().clone();
    for path in paths {
        for listener in &listeners {
            listener(path);
        }
    }
}

/// Global shared index disk cache configured by `LAKESOUL_INDEX_SSD_BYTES`
/// and rooted at `<LAKESOUL_CACHE_PATH>/index-cache`.
pub fn global() -> &'static Arc<IndexDiskCache> {
    static GLOBAL: OnceLock<Arc<IndexDiskCache>> = OnceLock::new();
    GLOBAL.get_or_init(|| {
        let config = crate::cache_config::config();
        let cache = Arc::new(IndexDiskCache::new(
            config.index_disk_bytes() as u64,
            PathBuf::from(config.index_ssd_path()),
        ));
        // Never scan the whole cache directory synchronously on the first
        // query; leave cleanup to a detached background thread.
        cache.spawn_background_cleanup();
        cache
    })
}

/// Whether the shared index disk cache is enabled.
pub fn enabled() -> bool {
    crate::cache_config::config().index_disk_bytes() > 0
}

impl IndexDiskCache {
    /// Start the one-shot startup cleanup on a detached background thread.
    ///
    /// The global cache uses this automatically; a custom cache with its own
    /// root (for example the decoded-block cache) must schedule it explicitly
    /// after wrapping the cache in an `Arc` so restart cleanup and adoption are
    /// not skipped. Custom callers that need deterministic cleanup can invoke
    /// [`Self::cleanup`] directly.
    pub fn spawn_background_cleanup(self: &Arc<Self>) {
        if self.capacity() == 0 {
            return;
        }
        let cache = Arc::clone(self);
        if let Err(error) = std::thread::Builder::new()
            .name("lakesoul-index-cache-cleanup".to_string())
            .spawn(move || cache.cleanup())
        {
            tracing::debug!("failed to spawn index cache cleanup thread: {error}");
        }
    }

    /// Remove stale temporary files and over-budget untracked cache files.
    ///
    /// Filesystem work runs without the state lock.  Tracked entries are
    /// snapshotted first and checked again immediately before each unlink so a
    /// concurrent insert is not deleted.  Only `.tmp` files older than
    /// `TMP_MAX_AGE` are removed, so an in-flight write in this or another
    /// process survives.
    pub fn cleanup(&self) {
        let (root, capacity, tracked) = {
            let state = self.state.lock();
            let Some(root) = state.root.clone() else {
                return;
            };
            let tracked: HashSet<PathBuf> = state.entries.keys().cloned().collect();
            (root, state.capacity, tracked)
        };
        if capacity == 0 {
            return;
        }

        let mut files = Vec::new();
        collect_cleanup_files(&root, &mut files);
        let now = SystemTime::now();
        let mut candidates = Vec::new();
        let mut total = 0u64;
        for (path, size, modified) in files {
            if path.extension().is_some_and(|ext| ext == "tmp") {
                if is_older_than(modified, now, TMP_MAX_AGE) {
                    self.unlink_untracked(&path);
                }
                continue;
            }
            if size == 0 {
                if is_older_than(modified, now, TMP_MAX_AGE) {
                    self.unlink_untracked(&path);
                }
                continue;
            }
            total = total.saturating_add(size);
            candidates.push((path, size, modified));
        }
        candidates.sort_by_key(|(_, _, modified)| *modified);
        for (path, size, _) in &candidates {
            if total <= capacity {
                break;
            }
            if tracked.contains(path) {
                continue;
            }
            // Re-check against the live LRU right before unlinking; a path
            // inserted while the scan was running must be kept.
            let still_untracked = {
                let state = self.state.lock();
                !state.entries.contains_key(path)
            };
            if !still_untracked {
                continue;
            }
            if std::fs::remove_file(path).is_ok() {
                total = total.saturating_sub(*size);
            }
        }

        // The budget fit, or only a subset of untracked files was deleted, can
        // leave untracked files on disk.  Adopt every remaining untracked file
        // into the LRU in mtime order so `used_bytes()` reflects the real disk
        // footprint and later inserts evict these old files under the shared
        // budget instead of growing the directory towards 2x capacity.
        for (path, _, _) in &candidates {
            let already_tracked = {
                let state = self.state.lock();
                state.entries.contains_key(path)
            };
            if already_tracked {
                continue;
            }
            // `adopt` re-checks `entries` under the lock, records the current
            // on-disk size, evicts the LRU (oldest tracked entries first) when
            // `used + size > capacity`, and unlinks victims outside the lock.
            // A path that disappeared or was evicted earlier in this loop is
            // simply skipped.
            let _ = self.adopt(path);
        }
    }
}

fn fnv1a(key: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn collect_cleanup_files(dir: &Path, files: &mut Vec<(PathBuf, u64, SystemTime)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if file_type.is_dir() {
            collect_cleanup_files(&path, files);
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let modified = meta.modified().unwrap_or(UNIX_EPOCH);
        files.push((path, meta.len(), modified));
    }
}

fn is_older_than(modified: SystemTime, now: SystemTime, age: Duration) -> bool {
    now.duration_since(modified)
        .is_ok_and(|elapsed| elapsed >= age)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lru_evicts_oldest_and_unlinks_files() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(30, dir.path().to_path_buf());
        let mut paths = Vec::new();
        for index in 0..3 {
            let path = cache
                .path_for(SEGMENTS_NAMESPACE, &format!("k{index}"), "seg")
                .unwrap();
            std::fs::write(&path, [index as u8; 10]).unwrap();
            assert!(cache.insert(path.clone(), 10));
            paths.push(path);
        }
        assert_eq!(cache.used_bytes(), 30);
        // Touch the oldest entry so the second becomes the LRU victim.
        assert_eq!(cache.lookup(&paths[0]), Some(10));
        let path = cache.path_for(SEGMENTS_NAMESPACE, "k3", "seg").unwrap();
        std::fs::write(&path, [3u8; 10]).unwrap();
        assert!(cache.insert(path.clone(), 10));
        assert_eq!(cache.used_bytes(), 30);
        assert!(cache.lookup(&paths[0]).is_some());
        assert!(cache.lookup(&paths[1]).is_none());
        assert!(!paths[1].exists());
        assert!(cache.lookup(&paths[2]).is_some());
        assert!(cache.lookup(&path).is_some());
    }

    #[test]
    fn eviction_notifies_listeners_after_unlinking() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(20, dir.path().to_path_buf());
        let evicted = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&evicted);
        let root = dir.path().to_path_buf();
        subscribe_eviction(move |path| {
            if path.starts_with(&root) {
                captured.lock().push(path.to_path_buf());
            }
        });
        let mut paths = Vec::new();
        for index in 0..3 {
            let path = dir.path().join(format!("entry-{index}.idx"));
            std::fs::write(&path, [index as u8; 10]).unwrap();
            paths.push(path);
        }
        assert!(cache.insert(paths[0].clone(), 10));
        assert!(cache.insert(paths[1].clone(), 10));
        assert_eq!(cache.lookup(&paths[0]), Some(10));
        // Inserting the third entry evicts `paths[1]`, the least recently used.
        assert!(cache.insert(paths[2].clone(), 10));
        assert_eq!(cache.used_bytes(), 20);
        assert!(!paths[1].exists());
        assert_eq!(
            *evicted.lock(),
            vec![paths[1].clone()],
            "the evicted path must be reported after the file is unlinked"
        );
        // Refreshing a resident entry does not report an eviction.
        assert!(cache.insert(paths[2].clone(), 10));
        assert_eq!(*evicted.lock(), vec![paths[1].clone()]);
        assert_eq!(cache.invalidate(&paths[0]), Some(10));
        assert_eq!(*evicted.lock(), vec![paths[1].clone(), paths[0].clone()]);
    }

    #[test]
    fn eviction_epoch_is_tracked_per_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(20, dir.path().to_path_buf());
        let seg = cache
            .path_for(SEGMENTS_NAMESPACE, "segment-key", "seg")
            .unwrap();
        let pk1 = cache.path_for(PK_NAMESPACE, "pk-key-1", "idx").unwrap();
        std::fs::write(&seg, [1u8; 10]).unwrap();
        std::fs::write(&pk1, [2u8; 10]).unwrap();
        assert!(cache.insert(seg.clone(), 10));
        assert!(cache.insert(pk1.clone(), 10));
        let pk_epoch = cache.eviction_epoch(PK_NAMESPACE);
        let seg_epoch = cache.eviction_epoch(SEGMENTS_NAMESPACE);
        assert!(cache.paths_resident_since(PK_NAMESPACE, &[pk1.clone()], pk_epoch));
        // Touch the segment so the PK entry is the shared LRU victim.
        assert!(cache.lookup(&seg).is_some());
        let pk2 = cache.path_for(PK_NAMESPACE, "pk-key-2", "idx").unwrap();
        std::fs::write(&pk2, [3u8; 10]).unwrap();
        assert!(cache.insert(pk2.clone(), 10));
        assert_eq!(cache.eviction_epoch(PK_NAMESPACE), pk_epoch + 1);
        assert_eq!(cache.eviction_epoch(SEGMENTS_NAMESPACE), seg_epoch);
        assert!(!cache.paths_resident_since(PK_NAMESPACE, &[pk1], pk_epoch));
        assert!(cache.paths_resident_since(PK_NAMESPACE, &[pk2.clone()], pk_epoch + 1));
        assert!(!cache.paths_resident_since(PK_NAMESPACE, &[pk2], pk_epoch));
    }

    #[test]
    fn adopt_restores_existing_files_within_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("segments").join("existing.seg");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, [1u8; 16]).unwrap();
        let cache = IndexDiskCache::new(64, dir.path().to_path_buf());
        assert_eq!(cache.adopt(&path), Some(16));
        assert_eq!(cache.lookup(&path), Some(16));
        // A file over the whole budget is not adopted.
        let huge = dir.path().join("segments").join("huge.seg");
        std::fs::write(&huge, [2u8; 128]).unwrap();
        assert_eq!(cache.adopt(&huge), None);
    }

    #[test]
    fn namespaces_share_one_budget_and_report_usage() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(20, dir.path().to_path_buf());
        let seg = cache
            .path_for(SEGMENTS_NAMESPACE, "segment-key", "seg")
            .unwrap();
        let pk1 = cache.path_for(PK_NAMESPACE, "pk-key-1", "idx").unwrap();
        std::fs::write(&seg, [1u8; 10]).unwrap();
        std::fs::write(&pk1, [2u8; 10]).unwrap();
        assert!(cache.insert(seg.clone(), 10));
        assert!(cache.insert(pk1.clone(), 10));
        assert_eq!(cache.used_bytes(), 20);
        assert_eq!(cache.used_bytes_in(SEGMENTS_NAMESPACE), 10);
        assert_eq!(cache.used_bytes_in(PK_NAMESPACE), 10);
        // Touch the segment so the PK entry becomes the shared LRU victim.
        assert!(cache.lookup(&seg).is_some());
        let pk2 = cache.path_for(PK_NAMESPACE, "pk-key-2", "idx").unwrap();
        std::fs::write(&pk2, [3u8; 10]).unwrap();
        assert!(cache.insert(pk2.clone(), 10));
        assert!(!pk1.exists());
        assert_eq!(cache.used_bytes_in(SEGMENTS_NAMESPACE), 10);
        assert_eq!(cache.used_bytes_in(PK_NAMESPACE), 10);
        assert_eq!(cache.used_bytes(), 20);
    }

    #[test]
    fn disabled_cache_has_no_paths() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(0, dir.path().to_path_buf());
        assert!(!cache.enabled());
        assert!(cache.path_for(SEGMENTS_NAMESPACE, "key", "seg").is_none());
        assert!(cache.temporary_path(PK_NAMESPACE).is_none());
    }

    fn set_old_mtime(path: &Path, age_seconds: u64) {
        let modified = SystemTime::now() - Duration::from_secs(age_seconds);
        std::fs::File::open(path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
    }

    #[test]
    fn cleanup_removes_old_tmp_and_over_budget_untracked_files() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(20, dir.path().to_path_buf());

        let tracked = cache
            .path_for(SEGMENTS_NAMESPACE, "tracked", "seg")
            .unwrap();
        std::fs::write(&tracked, [1u8; 10]).unwrap();
        assert!(cache.insert(tracked.clone(), 10));
        set_old_mtime(&tracked, 10 * 3600);

        let oldest_untracked = cache
            .path_for(SEGMENTS_NAMESPACE, "old-untracked", "seg")
            .unwrap();
        std::fs::write(&oldest_untracked, [2u8; 10]).unwrap();
        set_old_mtime(&oldest_untracked, 3 * 3600);

        let newer_untracked = cache
            .path_for(SEGMENTS_NAMESPACE, "newer-untracked", "seg")
            .unwrap();
        std::fs::write(&newer_untracked, [3u8; 10]).unwrap();
        set_old_mtime(&newer_untracked, 2 * 3600);

        let old_tmp = cache.temporary_path(SEGMENTS_NAMESPACE).unwrap();
        std::fs::write(&old_tmp, b"stale").unwrap();
        set_old_mtime(&old_tmp, 2 * 3600);
        let fresh_tmp = cache.temporary_path(SEGMENTS_NAMESPACE).unwrap();
        std::fs::write(&fresh_tmp, b"in-flight").unwrap();

        cache.cleanup();

        assert!(tracked.exists(), "tracked entries must survive cleanup");
        assert!(!oldest_untracked.exists());
        assert!(newer_untracked.exists());
        assert!(!old_tmp.exists(), "stale tmp files must be removed");
        assert!(
            fresh_tmp.exists(),
            "fresh tmp files may be in-flight writes"
        );
        assert_eq!(
            cache.used_bytes(),
            20,
            "surviving untracked files must be adopted into the LRU budget"
        );
        assert!(cache.lookup(&tracked).is_some());
        assert!(cache.lookup(&newer_untracked).is_some());
    }

    #[test]
    fn cleanup_adopts_remaining_files_and_insert_evicts_them() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(40, dir.path().to_path_buf());
        let mut preexisting = Vec::new();
        for (index, age_hours) in [4u64, 3, 2].into_iter().enumerate() {
            let path = cache
                .path_for(SEGMENTS_NAMESPACE, &format!("old-{index}"), "seg")
                .unwrap();
            std::fs::write(&path, [index as u8; 10]).unwrap();
            set_old_mtime(&path, age_hours * 3600);
            preexisting.push(path);
        }

        // Total pre-existing size (30) fits the capacity (40); cleanup must
        // still adopt them so the next insert cannot push the directory to
        // nearly twice the budget.
        cache.cleanup();
        assert_eq!(cache.used_bytes(), 30);
        assert_eq!(cache.len(), 3);

        let new_path = cache.path_for(SEGMENTS_NAMESPACE, "new", "seg").unwrap();
        std::fs::write(&new_path, [9u8; 20]).unwrap();
        assert!(cache.insert(new_path.clone(), 20));
        assert_eq!(cache.used_bytes(), 40);
        assert!(
            !preexisting[0].exists(),
            "the oldest adopted file must be the first LRU victim"
        );
        assert!(preexisting[1].exists());
        assert!(preexisting[2].exists());
        assert!(cache.lookup(&preexisting[1]).is_some());
        assert!(cache.lookup(&preexisting[2]).is_some());
        assert!(cache.lookup(&new_path).is_some());
    }

    #[test]
    fn unlink_helper_skips_tracked_paths() {
        let dir = tempfile::tempdir().unwrap();
        let cache = IndexDiskCache::new(20, dir.path().to_path_buf());
        let tracked = cache
            .path_for(SEGMENTS_NAMESPACE, "tracked", "seg")
            .unwrap();
        std::fs::write(&tracked, [1u8; 10]).unwrap();
        assert!(cache.insert(tracked.clone(), 10));
        cache.unlink_untracked(&tracked);
        assert!(tracked.exists());

        let untracked = cache
            .path_for(SEGMENTS_NAMESPACE, "untracked", "seg")
            .unwrap();
        std::fs::write(&untracked, [2u8; 10]).unwrap();
        cache.unlink_untracked(&untracked);
        assert!(!untracked.exists());
    }

    #[test]
    fn background_cleanup_removes_old_tmp_files() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Arc::new(IndexDiskCache::new(100, dir.path().to_path_buf()));
        let old_tmp = cache.temporary_path(SEGMENTS_NAMESPACE).unwrap();
        std::fs::write(&old_tmp, b"stale").unwrap();
        set_old_mtime(&old_tmp, 2 * 3600);
        cache.spawn_background_cleanup();
        for _ in 0..200 {
            if !old_tmp.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            !old_tmp.exists(),
            "background cleanup did not remove stale tmp"
        );
    }

    #[test]
    fn concurrent_inserts_keep_used_bytes_within_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Arc::new(IndexDiskCache::new(64, dir.path().to_path_buf()));
        let mut threads = Vec::new();
        for thread_index in 0..8u8 {
            let cache = Arc::clone(&cache);
            threads.push(std::thread::spawn(move || {
                for index in 0..40u32 {
                    let key = format!("k-{thread_index}-{index}");
                    let path = cache.path_for(SEGMENTS_NAMESPACE, &key, "seg").unwrap();
                    std::fs::write(&path, [thread_index; 10]).unwrap();
                    assert!(cache.insert(path.clone(), 10));
                    let _ = cache.lookup(&path);
                    if index % 7 == 0 {
                        let _ = cache.invalidate(&path);
                    }
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(cache.used_bytes() <= 64);
    }
}
