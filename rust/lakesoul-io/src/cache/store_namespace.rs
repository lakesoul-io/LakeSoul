// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Process-local, allocation-stable namespaces for caches keyed by object paths.
//!
//! An `ObjectStore`'s Display form is not a storage identity: wrappers can omit
//! endpoints, and two in-memory stores commonly display identically. Namespace
//! by the concrete Arc allocation instead. A namespace retains the store while
//! any cache entry retains the namespace, preventing pointer reuse. Persistent
//! cache keys include a process nonce so entries cannot cross a restart where
//! a different endpoint may have been configured; this intentionally trades
//! persistent hit rate for isolation.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};

use object_store::{ObjectStore, path::Path};

static PROCESS_NONCE: LazyLock<u128> = LazyLock::new(|| {
    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    time.rotate_left(37) ^ ((std::process::id() as u128) << 64)
});
static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// Allocation address -> (token id, weak store).
///
/// The store is only weakly held, so a session's stores are never pinned.  The
/// id is kept even after every `StoreCacheNamespace` for the allocation has
/// been dropped: recreating a cache (e.g. a new segment-cache instance) must
/// land on the same disk keys, otherwise persisted entries become invisible
/// when the namespace is resolved again.  Pointer reuse is safe because the
/// entry is only honoured while the old store is still alive; a new store at
/// the same address gets a fresh id.
struct NamespaceEntry {
    store_id: u64,
    store: Weak<dyn ObjectStore>,
}

static NAMESPACES: LazyLock<Mutex<HashMap<usize, NamespaceEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub struct StoreCacheNamespace {
    store_id: u64,
    process_nonce: u128,
    _store: Arc<dyn ObjectStore>,
}

impl StoreCacheNamespace {
    /// A process-unique discriminator suitable for memory and disk cache keys.
    pub(crate) fn token(&self) -> String {
        format!("{:032x}-{:016x}", self.process_nonce, self.store_id)
    }

    pub(crate) fn store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self._store)
    }

    /// A path under a synthetic prefix, for APIs whose only namespace is Path.
    pub(crate) fn path(&self, location: &Path) -> Path {
        Path::from(format!(
            "_lakesoul_store_cache/{}/{}",
            self.token(),
            location.as_ref()
        ))
    }
}

/// Persistent cache identity by a reliable backend identity.
///
/// A session builds a fresh `RuntimeEnv` (and therefore new `ObjectStore`
/// allocations) for every query, so an allocation-based namespace makes every
/// persistent entry invisible to the next session.  A registered URL alone is
/// not a backend identity (the S3 endpoint is configured separately and local
/// stores can have different roots under `file://`), so stores are explicitly
/// tagged with their resolved backend identity at registration.  Opaque stores
/// without a reliable identity fall back to allocation identity.
static IDENTITIES: LazyLock<Mutex<HashMap<String, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct StoreIdentityEntry {
    store: Weak<dyn ObjectStore>,
    identity: String,
}

/// Store allocation -> explicitly registered backend identity.
static STORE_IDENTITIES: LazyLock<Mutex<HashMap<usize, StoreIdentityEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Attach a reliable backend identity to one object store allocation.
///
/// Callers must only pass identities derived from the effective backend
/// configuration (resolved endpoint, bucket, root/prefix) and must not include
/// credentials.  The registry holds the store weakly, so registering a store
/// never pins it.
pub fn register_store_identity(
    store: &Arc<dyn ObjectStore>,
    identity: impl Into<String>,
) {
    let address = Arc::as_ptr(store) as *const () as usize;
    let mut identities = STORE_IDENTITIES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    identities.retain(|_, entry| entry.store.strong_count() > 0);
    identities.insert(
        address,
        StoreIdentityEntry {
            store: Arc::downgrade(store),
            identity: identity.into(),
        },
    );
}

/// Extract a known backend identity from a store Display string.
///
/// `LakeSoulS3Store` displays its resolved backend identity, and
/// `LocalFileSystem` displays its canonical root URL; LakeSoul's wrappers
/// forward their inner store's Display.  Stores with other wrappers that hide
/// the backend are opaque and keep allocation identity.
fn backend_identity_from_display(display: &str) -> Option<String> {
    if let Some(start) = display.find("LakeSoulS3Store<<") {
        let start = start + "LakeSoulS3Store<<".len();
        let rest = &display[start..];
        if let Some(end) = rest.find(">>") {
            return Some(rest[..end].to_string());
        }
    }
    // Only match the direct form: `LocalFileSystem` displays its root URL
    // verbatim, and the root itself may contain `)` (for example a directory
    // named `data (2026)`).  Strip the one outer display parenthesis instead
    // of searching for the first `)`.
    let rest = display.strip_prefix("LocalFileSystem(")?;
    let root = rest.strip_suffix(')')?;
    root.starts_with("file://")
        .then(|| format!("local|root={root}"))
}

fn store_backend_identity(store: &Arc<dyn ObjectStore>) -> Option<String> {
    let address = Arc::as_ptr(store) as *const () as usize;
    let mut identities = STORE_IDENTITIES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(entry) = identities.get(&address) {
        if let Some(live) = entry.store.upgrade()
            && Arc::ptr_eq(&live, store)
        {
            return Some(entry.identity.clone());
        }
        identities.remove(&address);
    }
    backend_identity_from_display(&store.to_string())
}

/// A namespace with a stable identity when one is known, falling back to the
/// store allocation.
pub(crate) fn store_cache_namespace_identified(
    store: &Arc<dyn ObjectStore>,
) -> Arc<StoreCacheNamespace> {
    let Some(identity) = store_backend_identity(store) else {
        return store_cache_namespace(store);
    };
    let store_id = {
        let mut identities = IDENTITIES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *identities
            .entry(identity)
            .or_insert_with(|| NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed))
    };
    Arc::new(StoreCacheNamespace {
        store_id,
        process_nonce: *PROCESS_NONCE,
        _store: Arc::clone(store),
    })
}

pub(crate) fn store_cache_namespace(
    store: &Arc<dyn ObjectStore>,
) -> Arc<StoreCacheNamespace> {
    let address = Arc::as_ptr(store) as *const () as usize;
    let mut namespaces = NAMESPACES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(entry) = namespaces.get(&address)
        && let Some(live_store) = entry.store.upgrade()
    {
        return Arc::new(StoreCacheNamespace {
            store_id: entry.store_id,
            process_nonce: *PROCESS_NONCE,
            _store: live_store,
        });
    }
    namespaces.retain(|_, entry| entry.store.strong_count() > 0);
    let store_id = NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed);
    namespaces.insert(
        address,
        NamespaceEntry {
            store_id,
            store: Arc::downgrade(store),
        },
    );
    Arc::new(StoreCacheNamespace {
        store_id,
        process_nonce: *PROCESS_NONCE,
        _store: Arc::clone(store),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;

    #[test]
    fn a_registered_backend_identity_keeps_the_namespace_across_store_instances() {
        let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        register_store_identity(&first, "s3|endpoint=http://a|bucket=b");
        register_store_identity(&second, "s3|endpoint=http://a|bucket=b");
        let one = store_cache_namespace_identified(&first);
        let two = store_cache_namespace_identified(&second);
        assert_eq!(one.token(), two.token());
        assert_ne!(
            one.token(),
            store_cache_namespace(&first).token(),
            "an identity-less store keeps its allocation namespace"
        );

        let third: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        register_store_identity(&third, "s3|endpoint=http://b|bucket=b");
        let other = store_cache_namespace_identified(&third);
        assert_ne!(one.token(), other.token());
    }

    #[test]
    fn unregistered_memory_stores_keep_allocation_namespaces() {
        let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let one = store_cache_namespace_identified(&first);
        let two = store_cache_namespace_identified(&second);
        assert_ne!(one.token(), two.token());
        assert_eq!(one.token(), store_cache_namespace(&first).token());
        assert_eq!(two.token(), store_cache_namespace(&second).token());
    }

    #[test]
    fn local_stores_are_identified_by_their_canonical_root() {
        let root_a = tempfile::tempdir().unwrap();
        let root_b = tempfile::tempdir().unwrap();
        let a1: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(root_a.path()).unwrap());
        let a2: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(root_a.path()).unwrap());
        let b: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(root_b.path()).unwrap());
        let one = store_cache_namespace_identified(&a1);
        let two = store_cache_namespace_identified(&a2);
        let other = store_cache_namespace_identified(&b);
        assert_eq!(one.token(), two.token());
        assert_ne!(one.token(), other.token());
    }

    #[test]
    fn local_roots_with_parentheses_keep_distinct_identities() {
        let parent = tempfile::tempdir().unwrap();
        let root_a = parent.path().join("data)a");
        let root_b = parent.path().join("data)b");
        let shared_parent_a = parent.path().join("data (2026)").join("tenant_a");
        let shared_parent_b = parent.path().join("data (2026)").join("tenant_b");
        for root in [&root_a, &root_b, &shared_parent_a, &shared_parent_b] {
            std::fs::create_dir_all(root).unwrap();
        }
        let a: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&root_a).unwrap());
        let b: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&root_b).unwrap());
        let c: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&shared_parent_a).unwrap());
        let d: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&shared_parent_b).unwrap());
        let a_token = store_cache_namespace_identified(&a).token();
        let b_token = store_cache_namespace_identified(&b).token();
        let c_token = store_cache_namespace_identified(&c).token();
        let d_token = store_cache_namespace_identified(&d).token();
        assert_ne!(a_token, b_token);
        assert_ne!(c_token, d_token);
    }
}
