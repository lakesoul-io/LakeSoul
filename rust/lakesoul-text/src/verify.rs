// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Exact re-verification of text index candidates.
//!
//! An index search returns candidate primary keys from the *indexed* text,
//! which may be a stale version of a row (the row was updated or deleted
//! after the split was written).  The vector index tolerates this because
//! candidates are re-ranked by exact distance to the raw vector; a text
//! query instead needs an exact boolean pass over the **current** rows,
//! applied after merge-on-read resolved the row versions (and after CDC
//! delete tombstones were dropped).
//!
//! [`matching_scores`] builds a tiny in-memory Tantivy index over the
//! current `(primary key, text)` rows of one batch and evaluates the same
//! query with the same tokenizer, returning the current BM25 scores of the
//! rows that really match.

use std::collections::{HashMap, HashSet};

use tantivy::collector::TopDocs;
use tantivy::fastfield::Column;
use tantivy::schema::TantivyDocument;
use tantivy::tokenizer::TokenStream;
use tantivy::{Index, IndexWriter};

use crate::TextError;
use crate::config::TextIndexConfig;
use crate::error::Result;
use crate::schema::{PK_FIELD, TextSchema};
use crate::tokenizer::register_tokenizers;

/// Smallest memory budget Tantivy accepts for an index writer.
const VERIFY_WRITER_MEMORY_BUDGET: usize = 15_000_000;

/// Exact matching rows of one candidate batch.
///
/// Null or empty texts are treated as "no text" and never match.  This is
/// the predicate the reader applies after merge-on-read (and after CDC
/// delete tombstones are dropped) before returning index candidates.
pub fn matching_ids(
    config: &TextIndexConfig,
    rows: &[(u64, Option<String>)],
    query: &str,
) -> Result<HashSet<u64>> {
    matching_ids_with(config, rows, query, None)
}

/// Like [`matching_ids`], with an optional query-time analyzer override: the
/// rows stay analyzed by the index-time analyzer of `config`, while the
/// query text is analyzed by `analyzer`.
pub fn matching_ids_with(
    config: &TextIndexConfig,
    rows: &[(u64, Option<String>)],
    query: &str,
    analyzer: Option<&str>,
) -> Result<HashSet<u64>> {
    if rows.is_empty() {
        return Ok(HashSet::new());
    }
    // Natural-language queries are ORs over analyzer-produced terms. Building
    // a temporary Tantivy index for each merge-on-read batch is unnecessary
    // for this exact predicate. Tokenize the query once and inspect each
    // current row directly. Explicit Tantivy syntax retains the parser path
    // below so phrase/boolean/field semantics stay unchanged.
    if analyzer.is_none() && !crate::search::has_query_syntax(query) {
        let query_terms: HashSet<String> = crate::bm25::query_terms(config, query)?
            .into_iter()
            .collect();
        let mut matched = HashSet::new();
        if query_terms.is_empty() {
            return Ok(matched);
        }
        let mut analyzer = crate::bm25::analyzer_for(config)?;
        for (id, text) in rows {
            let Some(text) = text.as_deref().filter(|text| !text.is_empty()) else {
                continue;
            };
            let mut stream = analyzer.token_stream(text);
            while stream.advance() {
                if query_terms.contains(&stream.token().text) {
                    matched.insert(*id);
                    break;
                }
            }
        }
        return Ok(matched);
    }

    Ok(matching_scores_with(config, rows, query, analyzer)?
        .into_keys()
        .collect())
}

/// Like [`matching_ids`], but also returns the row's BM25 score inside the
/// batch.
///
/// The scores only rank rows within this candidate batch (Tantivy builds
/// per-index statistics), so callers that need a stable global ranking
/// should keep the index search scores or re-rank explicitly.
pub fn matching_scores(
    config: &TextIndexConfig,
    rows: &[(u64, Option<String>)],
    query: &str,
) -> Result<HashMap<u64, f32>> {
    matching_scores_with(config, rows, query, None)
}

/// Like [`matching_scores`], with an optional query-time analyzer override.
pub fn matching_scores_with(
    config: &TextIndexConfig,
    rows: &[(u64, Option<String>)],
    query: &str,
    analyzer: Option<&str>,
) -> Result<HashMap<u64, f32>> {
    let mut matched = HashMap::new();
    if rows.is_empty() {
        return Ok(matched);
    }

    let text_schema = TextSchema::build(config);
    let index = Index::create_in_ram(text_schema.schema.clone());
    register_tokenizers(&index);
    let mut writer: IndexWriter =
        index.writer_with_num_threads(1, VERIFY_WRITER_MEMORY_BUDGET)?;
    for (id, text) in rows {
        let Some(text) = text.as_deref().filter(|text| !text.is_empty()) else {
            continue;
        };
        let mut document = TantivyDocument::new();
        document.add_u64(text_schema.pk_field, *id);
        document.add_text(text_schema.text_field, text);
        writer.add_document(document)?;
    }
    writer.commit()?;

    let searcher = index.reader()?.searcher();
    let mut pk_columns: Vec<Column<u64>> =
        Vec::with_capacity(searcher.segment_readers().len());
    for segment in searcher.segment_readers() {
        pk_columns.push(segment.fast_fields().u64(PK_FIELD)?);
    }
    let parsed = crate::search::parse_user_query_with(
        &index,
        text_schema.text_field,
        query,
        analyzer,
    );
    let top_docs =
        searcher.search(&parsed, &TopDocs::with_limit(rows.len()).order_by_score())?;
    for (score, address) in top_docs {
        let column = pk_columns
            .get(address.segment_ord as usize)
            .ok_or_else(|| {
                TextError::Invalid(format!(
                    "text index hit references missing segment {}",
                    address.segment_ord
                ))
            })?;
        if let Some(id) = column.first(address.doc_id) {
            matched.insert(id, score);
        }
    }

    writer.wait_merging_threads()?;
    Ok(matched)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> TextIndexConfig {
        TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "jieba".to_string(),
            with_positions: true,
            stored: false,
        }
    }

    #[test]
    fn stale_text_does_not_match() {
        // The index returned id=1 because its *old* text matched "apple";
        // the current row was updated to "banana" and must not come back.
        let rows = vec![
            (1, Some("banana".to_string())),
            (2, Some("apple pie".to_string())),
        ];
        let matched = matching_scores(&config(), &rows, "apple").unwrap();
        assert!(!matched.contains_key(&1), "stale text matched: {matched:?}");
        assert!(matched.contains_key(&2));
    }

    #[test]
    fn chinese_text_is_verified_with_the_same_tokenizer() {
        let rows = vec![
            (1, Some("机器学习与向量检索".to_string())),
            (2, Some("全文检索使用倒排索引".to_string())),
        ];
        let matched = matching_scores(&config(), &rows, "机器学习").unwrap();
        assert_eq!(matched.keys().copied().collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn null_and_empty_text_never_match() {
        let rows = vec![(1, None), (2, Some(String::new()))];
        let matched = matching_scores(&config(), &rows, "anything").unwrap();
        assert!(matched.is_empty());
    }

    #[test]
    fn plain_query_fast_path_matches_tantivy_verifier() {
        for (tokenizer, rows, query) in [
            (
                "default",
                vec![
                    (1, Some("apple apple pie".to_string())),
                    (2, Some("banana apple".to_string())),
                    (3, Some("banana tart".to_string())),
                    (4, None),
                    (5, Some(String::new())),
                ],
                "apple tart",
            ),
            (
                "jieba",
                vec![
                    (1, Some("机器学习与向量检索".to_string())),
                    (2, Some("全文检索使用倒排索引".to_string())),
                    (3, Some("向量索引结构".to_string())),
                ],
                "机器学习 向量",
            ),
            (
                "en_stem",
                vec![
                    (1, Some("running runners".to_string())),
                    (2, Some("run".to_string())),
                    (3, Some("apple".to_string())),
                ],
                "runs",
            ),
            (
                "whitespace",
                vec![
                    (1, Some("Apple banana".to_string())),
                    (2, Some("apple Banana".to_string())),
                    (3, Some("banana".to_string())),
                ],
                "Apple",
            ),
            (
                "raw",
                vec![
                    (1, Some("apple pie".to_string())),
                    (2, Some("apple".to_string())),
                    (3, Some("Apple pie".to_string())),
                ],
                "apple pie",
            ),
        ] {
            let config = TextIndexConfig {
                column_name: "body".to_string(),
                tokenizer: tokenizer.to_string(),
                with_positions: true,
                stored: false,
            };
            let fast = matching_ids_with(&config, &rows, query, None).unwrap();
            let tantivy = matching_scores_with(&config, &rows, query, None)
                .unwrap()
                .into_keys()
                .collect::<HashSet<_>>();
            assert_eq!(fast, tantivy, "tokenizer={tokenizer}, query={query:?}");
        }
    }

    #[test]
    fn explicit_query_syntax_keeps_tantivy_semantics() {
        let rows = vec![
            (1, Some("apple pie".to_string())),
            (2, Some("apple tart".to_string())),
            (3, Some("banana pie".to_string())),
        ];
        let config = config();
        let fast_api = matching_ids(&config, &rows, "apple AND pie").unwrap();
        let tantivy = matching_scores(&config, &rows, "apple AND pie")
            .unwrap()
            .into_keys()
            .collect::<HashSet<_>>();
        assert_eq!(fast_api, tantivy);
        assert_eq!(fast_api, HashSet::from([1]));
    }

    #[test]
    fn all_currently_matching_rows_are_returned() {
        let rows = vec![
            (1, Some("apple apple apple".to_string())),
            (2, Some("apple".to_string())),
            (3, Some("banana".to_string())),
        ];
        let matched = matching_ids(&config(), &rows, "apple").unwrap();
        assert_eq!(
            matched.into_iter().collect::<HashSet<_>>(),
            HashSet::from([1, 2])
        );
    }
}
