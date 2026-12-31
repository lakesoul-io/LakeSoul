// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Process-local, allocation-stable namespaces for caches keyed by object paths.
//!
//! An `ObjectStore`'s Display form is not a storage identity: wrappers can omit
//! endpoints, and two in-memory stores commonly display identically. Namespace
//! by the concrete Arc allocation instead. A namespace retains the store while
//! any cache entry retains the namespace, preventing pointer reuse.
//!
//! Two identities are exposed by [`StoreCacheNamespace`]:
//!
//! * [`StoreCacheNamespace::token`] is process-local (it includes a process
//!   nonce) and is used for **in-memory** cache keys. It is stable for the same
//!   store allocation within one process and never leaks across processes.
//! * [`StoreCacheNamespace::disk_identity`] is for **persistent (L2) cache
//!   keys**. When the backend is known (`LocalFileSystem` root URL or
//!   `LakeSoulS3Store` backend identity, including inside LakeSoul wrappers and
//!   `ReadThroughCache`) it is a versioned, cross-process-stable identity
//!   (`v1|<backend identity>`), so two processes sharing a cache directory hit
//!   the same entries. Opaque stores without a reliable backend identity fall
//!   back to `v1|mem:<token>`, which keeps different in-memory/opaque stores
//!   isolated from each other (and from other processes) at the cost of no
//!   cross-process reuse; that is safer than letting unrelated stores share a
//!   persistent cache file.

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
    /// Resolved backend identity when the store is a known backend; `None` for
    /// opaque stores whose only identity is the allocation token.
    backend_identity: Option<String>,
    _store: Arc<dyn ObjectStore>,
}

impl StoreCacheNamespace {
    /// A process-unique discriminator suitable for in-memory cache keys.
    ///
    /// Includes the process nonce, so entries cannot cross a process restart
    /// where a different endpoint may have been configured. Persistent cache
    /// keys should use [`StoreCacheNamespace::disk_identity`] instead.
    pub(crate) fn token(&self) -> String {
        format!("{:032x}-{:016x}", self.process_nonce, self.store_id)
    }

    /// Stable identity of the backing store for persistent (L2) cache keys.
    ///
    /// Known backends return `v1|<backend identity>`, which is stable across
    /// processes so a shared cache directory is reused after a restart. Opaque
    /// stores return `v1|mem:<token>`; the token includes the process nonce, so
    /// two opaque stores (even two `InMemory` stores) never share a persistent
    /// key, and opaque entries do not survive a process restart.
    pub fn disk_identity(&self) -> String {
        match &self.backend_identity {
            Some(identity) => format!("v1|{identity}"),
            None => format!("v1|mem:{}", self.token()),
        }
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
/// forward their inner store's Display. Stores with other wrappers that hide
/// the backend are opaque and keep allocation identity.
///
/// Parsing rules that matter for real Display strings:
/// * The S3 identity is extracted with `find` because it may be nested inside
///   an outer wrapper such as `ReadThroughCache(inner=MonitoredObjectStore(...),
///   cache=...)` whose Debug output is not a simple single-argument wrapper.
/// * `MonitoredObjectStore(kind, inner)` is split at the **first** `", "` after
///   the wrapper prefix: `kind` is a short label without a comma, while `inner`
///   (a local root URL, for example) may itself contain `", "`.
/// * `SchemaInferenceStore(inner)` has no kind label; only its outer
///   parentheses are stripped, never splitting its inner text.
/// * Each wrapper strips exactly one closing parenthesis, so roots that end in
///   `)` and nested wrappers keep their exact boundaries.
pub(crate) fn backend_identity_from_display(display: &str) -> Option<String> {
    if let Some(start) = display.find("LakeSoulS3Store<<") {
        let start = start + "LakeSoulS3Store<<".len();
        let rest = &display[start..];
        if let Some(end) = rest.find(">>") {
            return Some(rest[..end].to_string());
        }
    }
    // Unwrap LakeSoul wrappers from the outside, stripping exactly one layer
    // of parentheses per wrapper and preserving the inner display verbatim.
    let mut current = display;
    loop {
        if let Some(rest) = current.strip_prefix("LocalFileSystem(") {
            let root = rest.strip_suffix(')')?;
            return root
                .starts_with("file://")
                .then(|| format!("local|root={root}"));
        }
        if let Some(rest) = current.strip_prefix("SchemaInferenceStore(") {
            current = rest.strip_suffix(')')?;
            continue;
        }
        if let Some(rest) = current.strip_prefix("MonitoredObjectStore(") {
            let (_kind, inner) = rest.split_once(", ")?;
            current = inner.strip_suffix(')')?;
            continue;
        }
        return None;
    }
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
pub fn store_cache_namespace_identified(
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
            .entry(identity.clone())
            .or_insert_with(|| NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed))
    };
    Arc::new(StoreCacheNamespace {
        store_id,
        process_nonce: *PROCESS_NONCE,
        backend_identity: Some(identity),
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
            backend_identity: None,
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
        backend_identity: None,
        _store: Arc::clone(store),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;

    use crate::cache::stats::SchemaInferenceTiming;
    use crate::object_store_metrics::{MonitoredObjectStore, SchemaInferenceStore};

    /// Expected persistent identity of a local store, derived from its full
    /// Display root without assuming URL percent-encoding details.
    fn local_disk_identity(store: &Arc<dyn ObjectStore>) -> String {
        let display = store.to_string();
        let root = display
            .strip_prefix("LocalFileSystem(")
            .and_then(|rest| rest.strip_suffix(')'))
            .unwrap_or_else(|| panic!("unexpected local display: {display}"));
        format!("v1|local|root={root}")
    }

    fn local_store(path: &std::path::Path) -> Arc<dyn ObjectStore> {
        Arc::new(LocalFileSystem::new_with_prefix(path).unwrap())
    }

    fn monitored(
        store: Arc<dyn ObjectStore>,
        kind: &'static str,
    ) -> Arc<dyn ObjectStore> {
        Arc::new(MonitoredObjectStore::new(store, kind))
    }

    fn schema_inference(store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(SchemaInferenceStore::new(
            store,
            Arc::new(SchemaInferenceTiming::default()),
        ))
    }

    #[test]
    fn a_registered_backend_identity_keeps_the_namespace_across_store_instances() {
        let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        register_store_identity(&first, "s3|endpoint=http://a|bucket=b");
        register_store_identity(&second, "s3|endpoint=http://a|bucket=b");
        let one = store_cache_namespace_identified(&first);
        let two = store_cache_namespace_identified(&second);
        assert_eq!(one.token(), two.token());
        assert_eq!(one.disk_identity(), "v1|s3|endpoint=http://a|bucket=b");
        assert_eq!(
            two.disk_identity(),
            one.disk_identity(),
            "registered identity must be stable across store instances"
        );
        assert_ne!(
            one.token(),
            store_cache_namespace(&first).token(),
            "an identity-less store keeps its allocation namespace"
        );
        let allocation = store_cache_namespace(&first);
        assert_eq!(
            allocation.disk_identity(),
            format!("v1|mem:{}", allocation.token())
        );
        assert_ne!(
            allocation.disk_identity(),
            one.disk_identity(),
            "an opaque allocation must not share a persistent key with a known backend"
        );

        let third: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        register_store_identity(&third, "s3|endpoint=http://b|bucket=b");
        let other = store_cache_namespace_identified(&third);
        assert_ne!(one.token(), other.token());
        assert_eq!(other.disk_identity(), "v1|s3|endpoint=http://b|bucket=b");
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
        // Opaque stores use a process-scoped allocation token for disk keys:
        // different allocations never share L2 entries, and the token is not
        // reusable across processes.
        assert_eq!(one.disk_identity(), format!("v1|mem:{}", one.token()));
        assert_eq!(two.disk_identity(), format!("v1|mem:{}", two.token()));
        assert_ne!(one.disk_identity(), two.disk_identity());
        assert_eq!(
            one.disk_identity(),
            store_cache_namespace(&first).disk_identity()
        );
        assert_eq!(
            two.disk_identity(),
            store_cache_namespace(&second).disk_identity()
        );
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
        assert_eq!(one.disk_identity(), two.disk_identity());
        assert_ne!(one.disk_identity(), other.disk_identity());
        assert_eq!(one.disk_identity(), local_disk_identity(&a1));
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
        let a_identity = store_cache_namespace_identified(&a).disk_identity();
        let b_identity = store_cache_namespace_identified(&b).disk_identity();
        let c_identity = store_cache_namespace_identified(&c).disk_identity();
        let d_identity = store_cache_namespace_identified(&d).disk_identity();
        assert_ne!(a_identity, b_identity);
        assert_ne!(c_identity, d_identity);
        assert_eq!(a_identity, local_disk_identity(&a));
        assert_eq!(b_identity, local_disk_identity(&b));
        assert_eq!(c_identity, local_disk_identity(&c));
        assert_eq!(d_identity, local_disk_identity(&d));
    }

    #[test]
    fn local_roots_with_commas_and_wrappers_keep_full_identities() {
        let parent = tempfile::tempdir().unwrap();
        let root_a = parent.path().join("data, (2026)").join("tenant_a");
        let root_b = parent.path().join("data, (2026)").join("tenant_b");
        let root_c = parent.path().join("data, (2026)");
        for root in [&root_a, &root_b, &root_c] {
            std::fs::create_dir_all(root).unwrap();
        }
        let a = local_store(&root_a);
        let b = local_store(&root_b);
        let c = local_store(&root_c);
        let ida = store_cache_namespace_identified(&a).disk_identity();
        let idb = store_cache_namespace_identified(&b).disk_identity();
        let idc = store_cache_namespace_identified(&c).disk_identity();
        assert_eq!(ida, local_disk_identity(&a));
        assert_eq!(idb, local_disk_identity(&b));
        assert_eq!(idc, local_disk_identity(&c));
        assert_ne!(ida, idb);
        assert_ne!(ida, idc);
        assert!(ida.contains("2026"), "root truncated: {ida}");
        assert!(ida.contains("tenant_a"), "root truncated: {ida}");
        assert!(idb.contains("tenant_b"), "root truncated: {idb}");
        assert!(idc.contains("2026"), "root truncated: {idc}");

        // Real wrapper stack: SchemaInferenceStore only strips its own layer,
        // and MonitoredObjectStore splits the kind at the first ", " instead of
        // cutting the root at a later one.
        let wrapped_a = schema_inference(monitored(Arc::clone(&a), "local"));
        let wrapped_b = schema_inference(monitored(Arc::clone(&b), "local"));
        let wrapped_c = schema_inference(monitored(Arc::clone(&c), "local"));
        assert_eq!(
            store_cache_namespace_identified(&wrapped_a).disk_identity(),
            ida
        );
        assert_eq!(
            store_cache_namespace_identified(&wrapped_b).disk_identity(),
            idb
        );
        assert_eq!(
            store_cache_namespace_identified(&wrapped_c).disk_identity(),
            idc
        );
        assert_eq!(
            store_cache_namespace_identified(&schema_inference(Arc::clone(&a)))
                .disk_identity(),
            ida
        );
    }

    #[test]
    fn wrapper_display_parsing_preserves_roots_and_parentheses() {
        let root = "file:///tmp/data, (2026)/tenant_a";
        let local = format!("LocalFileSystem({root})");
        let monitored_display = format!("MonitoredObjectStore(local, {local})");
        let schema_display = format!("SchemaInferenceStore({monitored_display})");
        let expected = format!("local|root={root}");
        for display in [
            local.as_str(),
            monitored_display.as_str(),
            schema_display.as_str(),
        ] {
            assert_eq!(
                backend_identity_from_display(display),
                Some(expected.clone()),
                "display: {display}"
            );
        }

        // Each SchemaInferenceStore layer strips exactly one pair of outer
        // parentheses.
        let nested_schema = format!("SchemaInferenceStore({schema_display})");
        assert_eq!(
            backend_identity_from_display(&nested_schema),
            Some(expected.clone())
        );

        // A root that ends with ')' keeps its own parenthesis while the
        // wrapper's parenthesis is stripped.
        let paren_root = "file:///tmp/data (2026)";
        let paren_display = format!(
            "SchemaInferenceStore(MonitoredObjectStore(local, LocalFileSystem({paren_root})))"
        );
        assert_eq!(
            backend_identity_from_display(&paren_display),
            Some(format!("local|root={paren_root}"))
        );

        // Unknown or malformed displays are opaque.
        assert_eq!(backend_identity_from_display("InMemory"), None);
        assert_eq!(backend_identity_from_display("AmazonS3(bucket)"), None);
        assert_eq!(
            backend_identity_from_display("MonitoredObjectStore(local)"),
            None
        );
        assert_eq!(backend_identity_from_display("SchemaInferenceStore("), None);
    }

    #[test]
    fn s3_identity_is_extracted_from_nested_wrapper_displays() {
        let identity = "s3|endpoint=http://127.0.0.1:9000|bucket=bucket-a|region=us-east-1|path_style=true";
        let plain = format!("LakeSoulS3Store<<{identity}>>[AmazonS3(bucket-a)]");
        let monitored = format!("MonitoredObjectStore(s3, {plain})");
        let schema = format!("SchemaInferenceStore({monitored})");
        let read_through = format!(
            "ReadThroughCache(inner={monitored}, cache=DiskCache {{ root: \"/tmp/a, b\" }})"
        );
        for display in [
            plain.as_str(),
            monitored.as_str(),
            schema.as_str(),
            read_through.as_str(),
        ] {
            assert_eq!(
                backend_identity_from_display(display).as_deref(),
                Some(identity),
                "display: {display}"
            );
        }
        assert_eq!(
            backend_identity_from_display("MonitoredObjectStore(s3, unknown)"),
            None
        );
    }
}
