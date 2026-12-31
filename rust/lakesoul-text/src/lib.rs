// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! LakeSoul full-text index core.
//!
//! Builds Tantivy-based, self-contained index splits for a text column and
//! searches them.  The crate is deliberately independent of the LakeSoul IO
//! and metadata layers: a split is built from `(primary key, text)` rows,
//! persisted as a single immutable object, and searched standalone.
//!
//! ```text
//! {table dir}/_text_index/{column}/{partition_desc}/{bucket_id}/{split_id}.split
//! ```

pub mod bm25;
pub mod config;
pub mod error;
pub mod schema;
pub mod search;
pub mod split;
pub mod tokenizer;
pub mod verify;

pub use bm25::{
    CorpusStats, TokenSpan, bm25_scores, bm25_scores_like_tantivy,
    bm25_scores_with_terms, bm25_scores_with_terms_like_tantivy, collect_index_stats,
    is_plain_query, query_terms, stats_for_rows, token_spans, tokenize,
};
pub use config::TextIndexConfig;
pub use error::{Result, TextError};
pub use schema::{PK_FIELD, TEXT_FIELD, TextSchema};
pub use search::{
    PreparedTextIndex, TextHit, merge_hits, search_index, search_index_with,
    search_splits,
};
pub use split::{
    ComposedSplitIndex, DEFAULT_WRITER_MEMORY_BUDGET, SPLIT_FORMAT_VERSION, SplitBundle,
    TextSplitEntry, TextSplitMode, TextSplitWriter, cache_file_len, cache_mapping_limit,
    compose_split_index, compose_split_index_with_layout, drift_exceeds_threshold,
    live_cache_mappings, splits_cover_exactly_for, splits_form_clean_chain,
    text_cdc_incremental_ready, text_index_only_cover, text_mutation_incremental_ready,
    text_split_groups_valid, write_split,
};
pub use tokenizer::{SUPPORTED_TOKENIZERS, is_supported, register_tokenizers};
pub use verify::{
    matching_ids, matching_ids_with, matching_scores, matching_scores_with,
};

/// Re-exported so index integrations can name an opened split's index type
/// without depending on Tantivy directly.
pub use tantivy;
