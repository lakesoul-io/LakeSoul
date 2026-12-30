// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Shared retrieval-snapshot cache reserved for mixed vector/text queries.
//!
//! **Status: not wired into the hybrid query plan yet.** No production caller
//! constructs or reads this cache; it only defines the shared boundary that a
//! future hybrid plan will use. Existing vector/text queries keep resolving
//! and leasing their indexes independently, so this module has no effect on
//! them.
//!
//! A hybrid query resolves the table snapshot, the index visibility proof and
//! both index heads once; the resulting per-shard [`ResolvedIndex`] views and
//! their read leases can then be reused by the cache layers of every kind.
//! This module owns only that shared snapshot boundary; kind-specific shard
//! caches (vector clusters, text prepared splits) remain keyed independently by
//! `(kind, store namespace, index prefix)`.
//!
//! # Lease lifetime and validation
//!
//! * A snapshot pins its [`IndexLease`]s, so it must not outlive them.
//!   [`RetrievalSnapshot::new`] clamps the TTL to [`MAX_SNAPSHOT_TTL`] (60 s,
//!   shorter than the default index read lease TTL and GC grace), but a lease
//!   can still be revoked or expire for other reasons. Callers **must** call
//!   [`RetrievalSnapshot::ensure_valid`] before using a cached snapshot's
//!   indexes or leases; [`get`] only checks the snapshot's own deadline.
//! * `IndexLease` guards may spawn asynchronous lease-release work when
//!   dropped. Every cache operation therefore removes entries under the cache
//!   mutex and drops the removed `Arc<RetrievalSnapshot>`s **outside** the
//!   lock; never drop a snapshot or lease while holding the cache lock.
//! * Entries are bounded per `(table_identity, store_identity)` and globally.
//!   Oldest entries are evicted first (insertion order), and entries whose TTL
//!   elapsed are removed on [`get`]/[`put`].
//!
//! # Key
//!
//! [`RetrievalSnapshotKey`] contains `table_identity`, `snapshot_token` and
//! `store_identity`. The first two identify the table snapshot (data snapshot
//! plus index epoch and per-kind head commits); `store_identity` (normally
//! [`crate::cache::store_namespace::StoreCacheNamespace::disk_identity`])
//! keeps the same table name on two object stores from sharing a snapshot.
//! The key deliberately stays opaque to this crate: the caller that owns the
//! metadata layer builds `snapshot_token`.

use std::fmt;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use lakesoul_common::IndexKind;

use crate::index::IndexLease;
use crate::index::commit::ResolvedIndex;

/// Upper bound for a cached retrieval snapshot's TTL.
///
/// Kept well below the default index read lease TTL and GC grace so a cached
/// snapshot never pins leases long after they stop being renewable.
pub const MAX_SNAPSHOT_TTL: Duration = Duration::from_secs(60);

/// Maximum cached snapshots per `(table_identity, store_identity)`.
pub const MAX_SNAPSHOTS_PER_TABLE: usize = 2;

/// Maximum cached snapshots across all tables and stores.
pub const MAX_SNAPSHOTS: usize = 8;

/// Key of a table-level retrieval snapshot.
///
/// `table_identity` names the table, `snapshot_token` is produced by the
/// metadata layer from the data snapshot plus the index epoch and the per-kind
/// head commits, and `store_identity` is the stable identity of the backing
/// object store (for example
/// [`StoreCacheNamespace::disk_identity`](crate::cache::store_namespace::StoreCacheNamespace::disk_identity)).
/// A moved head, a dropped/recreated index or a different object store
/// therefore never reuses an old snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RetrievalSnapshotKey {
    pub table_identity: String,
    pub snapshot_token: String,
    pub store_identity: String,
}

impl RetrievalSnapshotKey {
    /// Build a snapshot key from the table name, the opaque snapshot token and
    /// the backing store's identity.
    pub fn new(
        table_identity: impl Into<String>,
        snapshot_token: impl Into<String>,
        store_identity: impl Into<String>,
    ) -> Self {
        Self {
            table_identity: table_identity.into(),
            snapshot_token: snapshot_token.into(),
            store_identity: store_identity.into(),
        }
    }
}

/// Resolved index views and read guards shared by a mixed retrieval query.
pub struct RetrievalSnapshot {
    pub key: RetrievalSnapshotKey,
    pub indexes: Vec<ResolvedIndex>,
    pub leases: Vec<Arc<IndexLease>>,
    /// Monotonic deadline after which this snapshot must not be reused; see
    /// [`MAX_SNAPSHOT_TTL`].
    expires_at: Instant,
}

impl fmt::Debug for RetrievalSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RetrievalSnapshot")
            .field("key", &self.key)
            .field("indexes", &self.indexes.len())
            .field("leases", &self.leases.len())
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl RetrievalSnapshot {
    /// Build a snapshot whose leases stay cached for at most
    /// [`MAX_SNAPSHOT_TTL`]; larger `ttl` values are clamped.
    ///
    /// `ttl` should be shorter than the remaining lifetime of every lease. The
    /// clamp is a safety ceiling, not a guarantee that the leases are still
    /// valid at expiry. Call [`RetrievalSnapshot::ensure_valid`] before use.
    pub fn new(
        key: RetrievalSnapshotKey,
        indexes: Vec<ResolvedIndex>,
        leases: Vec<Arc<IndexLease>>,
        ttl: Duration,
    ) -> Self {
        Self::new_at(key, indexes, leases, ttl, Instant::now())
    }

    fn new_at(
        key: RetrievalSnapshotKey,
        indexes: Vec<ResolvedIndex>,
        leases: Vec<Arc<IndexLease>>,
        ttl: Duration,
        now: Instant,
    ) -> Self {
        let ttl = ttl.min(MAX_SNAPSHOT_TTL);
        Self {
            key,
            indexes,
            leases,
            expires_at: now + ttl,
        }
    }

    /// Whether this snapshot's own deadline has elapsed.
    pub fn is_expired(&self) -> bool {
        self.is_expired_at(Instant::now())
    }

    /// Monotonic deadline after which this snapshot must not be reused.
    pub fn expires_at(&self) -> Instant {
        self.expires_at
    }

    fn is_expired_at(&self, now: Instant) -> bool {
        now >= self.expires_at
    }

    /// All resolved index views of one kind.
    pub fn indexes_of_kind(
        &self,
        kind: IndexKind,
    ) -> impl Iterator<Item = &ResolvedIndex> {
        self.indexes.iter().filter(move |index| index.kind == kind)
    }

    /// Resolved view of one `(kind, prefix)`, if present.
    ///
    /// Trailing slashes are normalized on both the stored prefix and the query
    /// prefix, so `"p"` and `"p/"` match either way.
    pub fn index_for(&self, kind: IndexKind, prefix: &str) -> Option<&ResolvedIndex> {
        let target = normalize_prefix(prefix);
        self.indexes.iter().find(|index| {
            index.kind == kind && normalize_prefix(&index.index_prefix) == target
        })
    }

    /// Check that the snapshot has not expired and that every checked lease is
    /// still valid.
    ///
    /// Callers using a cached snapshot (directly or through this cache) must
    /// call this before using its indexes or leases. Unchecked leases created
    /// with [`IndexLease::new`] report valid; checked leases (renewable exact
    /// pins) are validated through [`IndexLease::ensure_valid`].
    pub fn ensure_valid(&self) -> crate::Result<()> {
        if self.is_expired() {
            return Err(rootcause::report!(
                "retrieval snapshot for table '{}' (token '{}', store '{}') expired",
                self.key.table_identity,
                self.key.snapshot_token,
                self.key.store_identity
            ));
        }
        for lease in &self.leases {
            lease.ensure_valid().map_err(|error| {
                rootcause::report!(
                    "retrieval snapshot lease for table '{}' is no longer valid: {error}",
                    self.key.table_identity
                )
            })?;
        }
        Ok(())
    }
}

fn normalize_prefix(prefix: &str) -> &str {
    prefix.trim_end_matches('/')
}

static SNAPSHOTS: LazyLock<Mutex<Vec<Arc<RetrievalSnapshot>>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

fn snapshots() -> std::sync::MutexGuard<'static, Vec<Arc<RetrievalSnapshot>>> {
    SNAPSHOTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Return the cached snapshot at `key`, if any.
///
/// Expired entries (including the requested one) are removed; their `Arc`s are
/// dropped after the cache lock is released.
pub fn get(key: &RetrievalSnapshotKey) -> Option<Arc<RetrievalSnapshot>> {
    let now = Instant::now();
    let (found, expired) = {
        let mut cache = snapshots();
        let found = cache.iter().find(|snapshot| snapshot.key == *key).cloned();
        let mut expired = Vec::new();
        let mut index = 0;
        while index < cache.len() {
            if cache[index].is_expired_at(now) {
                expired.push(cache.remove(index));
            } else {
                index += 1;
            }
        }
        (found, expired)
    };
    drop(expired);
    found.filter(|snapshot| !snapshot.is_expired_at(now))
}

/// Insert or refresh a snapshot.
///
/// Expired entries are purged first. The cache keeps at most
/// [`MAX_SNAPSHOTS_PER_TABLE`] snapshots per `(table_identity, store_identity)`
/// and [`MAX_SNAPSHOTS`] overall; the oldest entries are evicted first. Evicted
/// snapshots are dropped after the cache lock is released.
pub fn put(snapshot: Arc<RetrievalSnapshot>) {
    let evicted = {
        let mut cache = snapshots();
        let mut evicted = Vec::new();
        let now = Instant::now();
        // Expired entries must not consume the bounded cache or evict live ones.
        let mut index = 0;
        while index < cache.len() {
            if cache[index].is_expired_at(now) {
                evicted.push(cache.remove(index));
            } else {
                index += 1;
            }
        }
        // Replacing an existing key refreshes its recency and does not count
        // against the bound twice.
        if let Some(position) = cache
            .iter()
            .position(|existing| existing.key == snapshot.key)
        {
            evicted.push(cache.remove(position));
        }
        let table_identity = snapshot.key.table_identity.clone();
        let store_identity = snapshot.key.store_identity.clone();
        cache.insert(0, snapshot);
        // Per-table bound: evict the oldest entries of this group first.
        loop {
            let group_len = cache
                .iter()
                .filter(|existing| {
                    existing.key.table_identity == table_identity
                        && existing.key.store_identity == store_identity
                })
                .count();
            if group_len <= MAX_SNAPSHOTS_PER_TABLE {
                break;
            }
            let Some(position) = cache.iter().rposition(|existing| {
                existing.key.table_identity == table_identity
                    && existing.key.store_identity == store_identity
            }) else {
                break;
            };
            evicted.push(cache.remove(position));
        }
        // Global bound: evict the oldest entries overall.
        while cache.len() > MAX_SNAPSHOTS {
            let index = cache.len() - 1;
            let removed = cache.remove(index);
            evicted.push(removed);
        }
        evicted
    };
    drop(evicted);
}

/// Drop snapshots of one table (for example after a drop/index rebuild).
///
/// Removed snapshots (and their leases) are dropped after the cache lock is
/// released.
pub fn invalidate_table(table_identity: &str) {
    let removed = {
        let mut cache = snapshots();
        let mut removed = Vec::new();
        let mut index = 0;
        while index < cache.len() {
            if cache[index].key.table_identity == table_identity {
                removed.push(cache.remove(index));
            } else {
                index += 1;
            }
        }
        removed
    };
    drop(removed);
}

/// Drop cached snapshots that reference one index prefix.
///
/// Trailing slashes are normalized on both the stored and queried prefix.
/// Removed snapshots (and their leases) are dropped after the cache lock is
/// released.
pub fn invalidate_prefix(prefix: &str) {
    let target = normalize_prefix(prefix);
    let removed = {
        let mut cache = snapshots();
        let mut removed = Vec::new();
        let mut index = 0;
        while index < cache.len() {
            let matches = cache[index]
                .indexes
                .iter()
                .any(|index| normalize_prefix(&index.index_prefix) == target);
            if matches {
                removed.push(cache.remove(index));
            } else {
                index += 1;
            }
        }
        removed
    };
    drop(removed);
}

/// Drop every cached retrieval snapshot.
///
/// Removed snapshots (and their leases) are dropped after the cache lock is
/// released.
pub fn clear() {
    let removed = {
        let mut cache = snapshots();
        std::mem::take(&mut *cache)
    };
    drop(removed);
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Serializes tests that mutate the process-wide snapshot cache.
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    fn test_guard() -> std::sync::MutexGuard<'static, ()> {
        TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn resolved(kind: IndexKind, prefix: &str, commit_id: i64) -> ResolvedIndex {
        ResolvedIndex {
            kind,
            index_prefix: prefix.to_string(),
            commit_id,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::json!([]),
            mutation_head: None,
            mutation_records: 0,
        }
    }

    fn key(table: &str, token: &str, store: &str) -> RetrievalSnapshotKey {
        RetrievalSnapshotKey::new(table, token, store)
    }

    fn snapshot(
        key: RetrievalSnapshotKey,
        indexes: Vec<ResolvedIndex>,
    ) -> Arc<RetrievalSnapshot> {
        Arc::new(RetrievalSnapshot::new(
            key,
            indexes,
            Vec::new(),
            Duration::from_secs(60),
        ))
    }

    /// Lease guard whose `Drop` records whether it ran while the snapshot cache
    /// lock was held. `try_lock` fails instead of deadlocking in that case, so
    /// tests can assert that lease/snapshot teardown happens outside the lock.
    struct DropProbe {
        drops: Arc<AtomicUsize>,
        lock_free_drops: Arc<AtomicUsize>,
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            if SNAPSHOTS.try_lock().is_ok() {
                self.lock_free_drops.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    fn probe_lease() -> (Arc<IndexLease>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let drops = Arc::new(AtomicUsize::new(0));
        let lock_free_drops = Arc::new(AtomicUsize::new(0));
        let probe = DropProbe {
            drops: Arc::clone(&drops),
            lock_free_drops: Arc::clone(&lock_free_drops),
        };
        (Arc::new(IndexLease::new(probe)), drops, lock_free_drops)
    }

    fn assert_dropped_outside_cache(
        drops: &AtomicUsize,
        lock_free_drops: &AtomicUsize,
        expected: usize,
    ) {
        assert_eq!(
            drops.load(Ordering::SeqCst),
            expected,
            "unexpected lease guard drop count"
        );
        assert_eq!(
            lock_free_drops.load(Ordering::SeqCst),
            expected,
            "lease guard must be dropped outside the snapshot cache lock"
        );
    }

    #[test]
    fn snapshot_roundtrips_and_filters_by_kind() {
        let _guard = test_guard();
        clear();
        let snapshot = Arc::new(RetrievalSnapshot::new(
            key("table-a", "v1", "store-a"),
            vec![
                resolved(IndexKind::Vector, "t/_vector_index/v/b1", 10),
                resolved(IndexKind::Text, "t/_text_index/body/b1", 11),
            ],
            vec![Arc::new(IndexLease::new(()))],
            Duration::from_secs(60),
        ));
        put(Arc::clone(&snapshot));
        let cached = get(&snapshot.key).expect("snapshot must be cached");
        assert_eq!(cached.indexes_of_kind(IndexKind::Text).count(), 1);
        assert_eq!(
            cached
                .index_for(IndexKind::Vector, "t/_vector_index/v/b1")
                .map(|index| index.commit_id),
            Some(10)
        );
        // Trailing slashes are normalized on both the stored and query prefix.
        assert_eq!(
            cached
                .index_for(IndexKind::Vector, "t/_vector_index/v/b1/")
                .map(|index| index.commit_id),
            Some(10)
        );
        assert!(cached.index_for(IndexKind::Text, "missing").is_none());

        invalidate_prefix("t/_vector_index/v/b1");
        assert!(get(&snapshot.key).is_none());

        let second = Arc::new(RetrievalSnapshot::new(
            key("table-a", "v2", "store-a"),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1/", 12)],
            Vec::new(),
            Duration::from_secs(60),
        ));
        put(second.clone());
        let cached = get(&second.key).expect("second snapshot must be cached");
        // Stored prefix has a trailing slash, query does not.
        assert_eq!(
            cached
                .index_for(IndexKind::Text, "t/_text_index/body/b1")
                .map(|index| index.commit_id),
            Some(12)
        );
        // Query prefix has a trailing slash, stored prefix does too.
        invalidate_prefix("t/_text_index/body/b1/");
        assert!(get(&second.key).is_none());
        clear();
    }

    #[test]
    fn put_evicts_oldest_per_table_and_globally() {
        let _guard = test_guard();
        clear();
        for token in ["v1", "v2", "v3"] {
            put(snapshot(key("table-b", token, "store-b"), Vec::new()));
        }
        assert_eq!(snapshots().len(), MAX_SNAPSHOTS_PER_TABLE);
        assert!(
            get(&key("table-b", "v1", "store-b")).is_none(),
            "oldest per-table entry must be evicted"
        );
        assert!(get(&key("table-b", "v2", "store-b")).is_some());
        assert!(get(&key("table-b", "v3", "store-b")).is_some());

        clear();
        for index in 0..MAX_SNAPSHOTS {
            let table = format!("table-{index}");
            let token = format!("v{index}");
            put(snapshot(key(&table, &token, "store-b"), Vec::new()));
        }
        assert_eq!(snapshots().len(), MAX_SNAPSHOTS);
        let oldest = key("table-0", "v0", "store-b");
        put(snapshot(key("table-8", "v8", "store-b"), Vec::new()));
        assert!(
            get(&oldest).is_none(),
            "oldest global entry must be evicted first"
        );
        assert_eq!(snapshots().len(), MAX_SNAPSHOTS);
        let next_oldest = key("table-1", "v1", "store-b");
        put(snapshot(key("table-9", "v9", "store-b"), Vec::new()));
        assert!(get(&next_oldest).is_none());
        assert!(get(&key("table-8", "v8", "store-b")).is_some());
        assert!(get(&key("table-9", "v9", "store-b")).is_some());
        assert_eq!(snapshots().len(), MAX_SNAPSHOTS);
        clear();
    }

    #[test]
    fn key_includes_store_identity_and_table_bounds_are_per_store() {
        let _guard = test_guard();
        clear();
        let store_a = key("table-k", "v1", "store-a");
        let store_b = key("table-k", "v1", "store-b");
        assert_ne!(store_a, store_b);
        put(snapshot(
            store_a.clone(),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1", 1)],
        ));
        put(snapshot(
            store_b.clone(),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1", 2)],
        ));
        assert_eq!(get(&store_a).unwrap().indexes[0].commit_id, 1);
        assert_eq!(get(&store_b).unwrap().indexes[0].commit_id, 2);

        // Two more snapshots of the same table on store-a evict store-a's
        // oldest entry, while store-b's snapshot is untouched.
        put(snapshot(
            key("table-k", "v2", "store-a"),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1", 3)],
        ));
        put(snapshot(
            key("table-k", "v3", "store-a"),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1", 4)],
        ));
        assert!(get(&store_a).is_none());
        assert!(get(&store_b).is_some());
        assert!(get(&key("table-k", "v2", "store-a")).is_some());
        assert!(get(&key("table-k", "v3", "store-a")).is_some());
        clear();
    }

    #[test]
    fn expired_snapshot_is_removed_on_get_and_dropped_outside_lock() {
        let _guard = test_guard();
        clear();
        let (lease, drops, lock_free_drops) = probe_lease();
        let expired_key = key("table-expired", "v1", "store-x");
        put(Arc::new(RetrievalSnapshot::new(
            expired_key.clone(),
            Vec::new(),
            vec![lease],
            Duration::ZERO,
        )));
        assert_eq!(snapshots().len(), 1);
        assert!(get(&expired_key).is_none(), "expired snapshot must not hit");
        assert_eq!(snapshots().len(), 0, "expired snapshot must be removed");
        assert_dropped_outside_cache(&drops, &lock_free_drops, 1);
        clear();
    }

    #[test]
    fn put_replaces_same_key_and_drops_old_lease_outside_lock() {
        let _guard = test_guard();
        clear();
        let (lease, drops, lock_free_drops) = probe_lease();
        let replace_key = key("table-replace", "v1", "store-x");
        put(Arc::new(RetrievalSnapshot::new(
            replace_key.clone(),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1", 1)],
            vec![lease],
            Duration::from_secs(60),
        )));
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        put(snapshot(
            replace_key.clone(),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1", 2)],
        ));
        assert_dropped_outside_cache(&drops, &lock_free_drops, 1);
        let cached = get(&replace_key).expect("replacement must be cached");
        assert_eq!(cached.indexes[0].commit_id, 2);
        assert_eq!(snapshots().len(), 1);
        clear();
    }

    #[test]
    fn invalidate_and_clear_drop_leases_outside_lock() {
        let _guard = test_guard();
        clear();
        let (lease_a, drops_a, lock_free_a) = probe_lease();
        let (lease_b, drops_b, lock_free_b) = probe_lease();
        let key_a = key("table-inv-a", "v1", "store-x");
        let key_b = key("table-inv-b", "v1", "store-x");
        put(Arc::new(RetrievalSnapshot::new(
            key_a.clone(),
            vec![resolved(IndexKind::Text, "t/_text_index/a/b1", 1)],
            vec![lease_a],
            Duration::from_secs(60),
        )));
        put(Arc::new(RetrievalSnapshot::new(
            key_b.clone(),
            vec![resolved(IndexKind::Text, "t/_text_index/b/b1", 1)],
            vec![lease_b],
            Duration::from_secs(60),
        )));
        assert_eq!(drops_a.load(Ordering::SeqCst), 0);
        assert_eq!(drops_b.load(Ordering::SeqCst), 0);

        invalidate_table("table-inv-a");
        assert_dropped_outside_cache(&drops_a, &lock_free_a, 1);
        assert_eq!(drops_b.load(Ordering::SeqCst), 0);
        assert!(get(&key_a).is_none());
        assert!(get(&key_b).is_some());

        invalidate_prefix("t/_text_index/b/b1/");
        assert_dropped_outside_cache(&drops_b, &lock_free_b, 1);
        assert!(get(&key_b).is_none());
        assert_eq!(snapshots().len(), 0);

        let (lease_c, drops_c, lock_free_c) = probe_lease();
        put(Arc::new(RetrievalSnapshot::new(
            key("table-clear", "v1", "store-x"),
            Vec::new(),
            vec![lease_c],
            Duration::from_secs(60),
        )));
        clear();
        assert_dropped_outside_cache(&drops_c, &lock_free_c, 1);
        clear();
    }

    #[test]
    fn ensure_valid_checks_expiry_and_leases() {
        let _guard = test_guard();
        clear();
        let valid = RetrievalSnapshot::new(
            key("table-valid", "v1", "store-x"),
            vec![resolved(IndexKind::Text, "t/_text_index/body/b1", 1)],
            vec![Arc::new(IndexLease::new(()))],
            Duration::from_secs(60),
        );
        assert!(valid.ensure_valid().is_ok());

        let checked_valid = RetrievalSnapshot::new(
            key("table-checked-ok", "v1", "store-x"),
            Vec::new(),
            vec![Arc::new(IndexLease::new_checked(
                (),
                || -> crate::Result<()> { Ok(()) },
                std::future::pending::<()>,
            ))],
            Duration::from_secs(60),
        );
        assert!(checked_valid.ensure_valid().is_ok());

        let expired = RetrievalSnapshot::new(
            key("table-expired", "v1", "store-x"),
            Vec::new(),
            Vec::new(),
            Duration::ZERO,
        );
        assert!(expired.is_expired());
        let error = expired
            .ensure_valid()
            .expect_err("expired snapshot must be invalid");
        assert!(
            error.to_string().contains("expired"),
            "unexpected error: {error}"
        );

        let revoked = RetrievalSnapshot::new(
            key("table-revoked", "v1", "store-x"),
            Vec::new(),
            vec![Arc::new(IndexLease::new_checked(
                (),
                || -> crate::Result<()> { Err(rootcause::report!("lease revoked")) },
                std::future::pending::<()>,
            ))],
            Duration::from_secs(60),
        );
        let error = revoked
            .ensure_valid()
            .expect_err("revoked lease must be invalid");
        assert!(
            error.to_string().contains("no longer valid"),
            "unexpected error: {error}"
        );
        clear();
    }

    #[test]
    fn ttl_is_clamped_to_max_snapshot_ttl() {
        let before = Instant::now();
        let clamped = RetrievalSnapshot::new(
            key("table-ttl", "long", "store-x"),
            Vec::new(),
            Vec::new(),
            Duration::from_secs(3600),
        );
        let after = Instant::now();
        assert!(clamped.expires_at() >= before);
        assert!(
            clamped.expires_at() <= after + MAX_SNAPSHOT_TTL,
            "snapshot TTL must be clamped to {MAX_SNAPSHOT_TTL:?}"
        );

        let short_before = Instant::now();
        let short = RetrievalSnapshot::new(
            key("table-ttl", "short", "store-x"),
            Vec::new(),
            Vec::new(),
            Duration::from_secs(5),
        );
        let short_after = Instant::now();
        assert!(short.expires_at() >= short_before);
        assert!(short.expires_at() <= short_after + Duration::from_secs(5));
    }
}
