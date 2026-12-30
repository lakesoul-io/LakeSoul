// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Lazy read-lease acquisition for index cache loads.
//!
//! A cache loader reads immutable index objects from the object store only
//! when its shard is not resident in L1.  Acquiring the read lease inside the
//! loader (instead of probing the cache from the caller and acquiring the
//! lease before the load) closes the race where an L1 entry is evicted
//! between the probe and the actual load: a query that hits L1 never touches
//! object storage, while a query that does load always holds a lease for the
//! exact commit it is reading.

use std::sync::Arc;

use futures::future::BoxFuture;

use super::IndexLease;
use crate::Result;

/// Acquires a reader lease for the exact index commit a cache loader reads.
///
/// Implementations live in the metadata-aware layers (DataFusion executor,
/// ES gateway, ...), which own an index catalog.  `lakesoul-io` only sees the
/// opaque [`IndexLease`] guard, so it can hold the lease for the duration of
/// the load and release it afterwards without depending on PostgreSQL.
pub trait IndexLeaseProvider: Send + Sync {
    /// Lease `index_prefix` at `commit_id` (plus generation/version for
    /// implementations that verify the resolved view is still present).
    fn acquire<'a>(
        &'a self,
        index_prefix: &'a str,
        commit_id: i64,
        generation: u64,
        version: u64,
    ) -> BoxFuture<'a, Result<Option<Arc<IndexLease>>>>;
}
