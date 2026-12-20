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

/// Persistent cache identity by registered object-store URL.
///
/// A session builds a fresh `RuntimeEnv` (and therefore new `ObjectStore`
/// allocations) for every query, so an allocation-based namespace makes every
/// persistent entry invisible to the next session: the same file's key index
/// is rebuilt on every refresh.  The URL a store was registered under is stable
/// across sessions and identifies the endpoint and bucket, which is what the
/// index content depends on.
static IDENTITIES: LazyLock<Mutex<HashMap<String, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Whether a registered URL names a store whose contents live only in this
/// process.  Two `memory://` registrations with the same URL can serve
/// completely different data, so sharing a persistent cache namespace between
/// them would return another store's index.  Allocation identity already
/// distinguishes them within the process.
fn ephemeral_store_url(identity: &str) -> bool {
    url::Url::parse(identity).is_ok_and(|url| url.scheme().eq_ignore_ascii_case("memory"))
}

/// A namespace with a stable identity when one is known, falling back to the
/// store allocation.
pub(crate) fn store_cache_namespace_identified(
    store: &Arc<dyn ObjectStore>,
    identity: Option<&str>,
) -> Arc<StoreCacheNamespace> {
    let Some(identity) = identity.filter(|identity| !ephemeral_store_url(identity))
    else {
        return store_cache_namespace(store);
    };
    let store_id = {
        let mut identities = IDENTITIES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *identities
            .entry(identity.to_string())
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
    use object_store::memory::InMemory;

    #[test]
    fn a_registered_url_keeps_the_namespace_across_store_instances() {
        let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let one = store_cache_namespace_identified(&first, Some("s3://bucket-a"));
        let two = store_cache_namespace_identified(&second, Some("s3://bucket-a"));
        assert_eq!(one.token(), two.token());
        assert_ne!(
            one.token(),
            store_cache_namespace(&first).token(),
            "an identity-less store keeps its allocation namespace"
        );
        let other = store_cache_namespace_identified(&first, Some("s3://bucket-b"));
        assert_ne!(one.token(), other.token());
    }

    #[test]
    fn memory_urls_keep_allocation_namespaces() {
        let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let one = store_cache_namespace_identified(&first, Some("memory://bucket-a"));
        let two = store_cache_namespace_identified(&second, Some("memory://bucket-a"));
        assert_ne!(one.token(), two.token());
        assert_eq!(one.token(), store_cache_namespace(&first).token());
        assert_eq!(two.token(), store_cache_namespace(&second).token());
    }
}
