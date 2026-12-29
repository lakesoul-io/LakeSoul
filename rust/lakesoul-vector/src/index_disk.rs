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

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, OnceLock};

use parking_lot::Mutex;
use uuid::Uuid;

pub const SEGMENTS_NAMESPACE: &str = "segments";
pub const PK_NAMESPACE: &str = "pk";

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

pub struct IndexDiskCache {
    state: Mutex<State>,
}

impl IndexDiskCache {
    pub fn new(capacity: u64, root: PathBuf) -> Self {
        let root = if capacity == 0 {
            None
        } else {
            match std::fs::create_dir_all(&root) {
                Ok(()) => {
                    prune_root(&root, capacity);
                    Some(root)
                }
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

    fn namespace_dir(state: &mut State, namespace: &str) -> Option<PathBuf> {
        if let Some(dir) = state.dirs.get(namespace) {
            return Some(dir.clone());
        }
        let root = state.root.as_ref()?;
        let dir = root.join(namespace);
        if let Err(error) = std::fs::create_dir_all(&dir) {
            tracing::debug!(
                "failed to create index cache dir {}: {error}",
                dir.display()
            );
            return None;
        }
        state.dirs.insert(namespace.to_string(), dir.clone());
        Some(dir)
    }

    /// Stable path for one immutable cache entry.
    fn path_for_state(
        state: &mut State,
        namespace: &str,
        key: &str,
        extension: &str,
    ) -> Option<PathBuf> {
        let dir = Self::namespace_dir(state, namespace)?;
        let mut hash: u64 = 0xcbf29ce484222325;
        for byte in key.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        Some(dir.join(format!("{hash:016x}.{extension}")))
    }

    pub fn path_for(
        &self,
        namespace: &str,
        key: &str,
        extension: &str,
    ) -> Option<PathBuf> {
        let mut state = self.state.lock();
        Self::path_for_state(&mut state, namespace, key, extension)
    }

    pub fn temporary_path(&self, namespace: &str) -> Option<PathBuf> {
        let mut state = self.state.lock();
        let dir = Self::namespace_dir(&mut state, namespace)?;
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
        let (inserted, evicted) = {
            let mut state = self.state.lock();
            if let Some(entry) = state.entries.get(path) {
                let size = entry.size;
                touch(&mut state, path);
                return Some(size);
            }
            Self::insert_locked(&mut state, path.to_path_buf(), size)
        };
        notify_evicted(&evicted);
        inserted.then_some(size)
    }

    /// Insert or refresh a complete file that already exists at `path`.
    /// Returns false when the entry is not cacheable (disabled, empty, or
    /// larger than the whole budget).
    pub fn insert(&self, path: PathBuf, size: u64) -> bool {
        let (inserted, evicted) = {
            let mut state = self.state.lock();
            Self::insert_locked(&mut state, path, size)
        };
        notify_evicted(&evicted);
        inserted
    }

    fn insert_locked(
        state: &mut State,
        path: PathBuf,
        size: u64,
    ) -> (bool, Vec<PathBuf>) {
        if state.capacity == 0 || size == 0 || size > state.capacity {
            let old = state.entries.remove(&path);
            if let Some(old) = &old {
                state.used = state.used.saturating_sub(old.size);
                state.order.remove(&old.tick);
            }
            let _ = std::fs::remove_file(&path);
            let evicted: Vec<PathBuf> =
                old.is_some().then_some(path).into_iter().collect();
            bump_eviction_epochs(state, &evicted);
            return (false, evicted);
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
                let _ = std::fs::remove_file(&oldest);
                evicted.push(oldest);
            }
        }
        let tick = next_tick(state);
        state.entries.insert(path.clone(), Entry { size, tick });
        state.used = state.used.saturating_add(size);
        state.order.insert(tick, path);
        bump_eviction_epochs(state, &evicted);
        (true, evicted)
    }

    /// Forget an entry and unlink its backing file.
    pub fn invalidate(&self, path: &Path) -> Option<u64> {
        let (old, changed) = {
            let mut state = self.state.lock();
            let old = state.entries.remove(path);
            if let Some(old) = &old {
                state.used = state.used.saturating_sub(old.size);
                state.order.remove(&old.tick);
            }
            let unlinked = std::fs::remove_file(path).is_ok();
            let changed = old.is_some() || unlinked;
            if changed {
                bump_eviction_epochs(
                    &mut state,
                    std::slice::from_ref(&path.to_path_buf()),
                );
            }
            (old, changed)
        };
        if changed {
            notify_evicted(&[path.to_path_buf()]);
        }
        old.map(|entry| entry.size)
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
        Arc::new(IndexDiskCache::new(
            config.index_disk_bytes() as u64,
            PathBuf::from(config.index_ssd_path()),
        ))
    })
}

/// Whether the shared index disk cache is enabled.
pub fn enabled() -> bool {
    crate::cache_config::config().index_disk_bytes() > 0
}

/// Delete files under `root` until their total size fits `capacity`, and
/// discard leftover temporary files from interrupted writes.
fn prune_root(root: &Path, capacity: u64) {
    let mut files: Vec<(PathBuf, u64, std::time::SystemTime)> = Vec::new();
    let mut total = 0u64;
    collect_files(root, &mut files, &mut total);
    if total > capacity {
        files.sort_by_key(|(_, _, modified)| *modified);
        for (path, size, _) in files {
            if total <= capacity {
                break;
            }
            let _ = std::fs::remove_file(&path);
            total = total.saturating_sub(size);
        }
    }
}

fn collect_files(
    dir: &Path,
    files: &mut Vec<(PathBuf, u64, std::time::SystemTime)>,
    total: &mut u64,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if file_type.is_dir() {
            collect_files(&path, files, total);
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        if path.extension().is_some_and(|ext| ext == "tmp") {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let size = meta.len();
        if size == 0 {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        *total = total.saturating_add(size);
        let modified = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
        files.push((path, size, modified));
    }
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
}
