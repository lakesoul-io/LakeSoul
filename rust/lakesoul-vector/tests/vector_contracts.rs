// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Single integration-test binary for `rust/lakesoul-vector`.
//!
//! Each suite used to be its own non-cacheable test executable.
//! Declaring them as modules links once and keeps the build cacheable.

#[path = "vector_contracts/segment_merge_alignment.rs"]
mod segment_merge_alignment;

#[cfg(feature = "catalog")]
#[path = "vector_contracts/vector_commit_catalog.rs"]
mod vector_commit_catalog;

#[path = "vector_contracts/bounded_encoded_compaction.rs"]
mod bounded_encoded_compaction;

#[path = "vector_contracts/cluster_local_rewrite.rs"]
mod cluster_local_rewrite;

#[path = "vector_contracts/cluster_maintenance_cost.rs"]
mod cluster_maintenance_cost;

#[path = "vector_contracts/cluster_split_recall.rs"]
mod cluster_split_recall;

#[path = "vector_contracts/empty_anchor_repack.rs"]
mod empty_anchor_repack;

#[path = "vector_contracts/encoded_compaction.rs"]
mod encoded_compaction;

#[path = "vector_contracts/fetch_embedding_upsert.rs"]
mod fetch_embedding_upsert;

#[path = "vector_contracts/gist_split_recall.rs"]
mod gist_split_recall;

#[path = "vector_contracts/pending_key_mask.rs"]
mod pending_key_mask;

#[path = "vector_contracts/repack_shard.rs"]
mod repack_shard;

#[path = "vector_contracts/selector_versioning.rs"]
mod selector_versioning;

#[path = "vector_contracts/streaming_empty_anchors.rs"]
mod streaming_empty_anchors;

#[path = "vector_contracts/upsert_regression.rs"]
mod upsert_regression;
