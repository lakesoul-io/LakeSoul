// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Compatibility shim for the former object-granularity index cache.
//!
//! The index L2 cache now lives on the segment read path
//! (`lakesoul_vector::rabitq::segment::IndexStore::segment_bytes`): exact
//! segment identity, one ranged GET on a cold miss, 2Q admission, asynchronous
//! local-file fill, and byte-weighted LRU eviction.
//!
//! The former cache wrapped the object store and cached whole objects.  With
//! the pack layout one shard is a single ~400 MiB object, so a cold query that
//! touched a few clusters downloaded and wrote the entire shard synchronously
//! (a 4 GiB budget made this dramatically slower than no cache).  Keeping both
//! layers would reintroduce that behaviour, so this function is an identity:
//! the store is returned unchanged and the segment cache owns L2.
//!
//! This also removes the old implementation-only knobs
//! (`LAKESOUL_INDEX_SSD_KIND`, and the former object-file layout details);
//! capacity is still `LAKESOUL_INDEX_SSD_BYTES`.

use std::sync::Arc;

use object_store::ObjectStore;

/// Return `store` unchanged; L2 is owned by the segment cache.
pub fn wrap(store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    store
}
