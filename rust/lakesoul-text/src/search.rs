// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Searching text index splits.

use std::cmp::Ordering;
use std::collections::HashMap;

use tantivy::collector::TopDocs;
use tantivy::fastfield::Column;
use tantivy::query::{BooleanQuery, EmptyQuery, Occur, Query, QueryParser, TermQuery};
use tantivy::schema::{Field, FieldType, IndexRecordOption};
use tantivy::tokenizer::TokenStream;
use tantivy::{DocAddress, Index, IndexReader, ReloadPolicy, Searcher, Term};
use tracing::debug;

use crate::TextError;
use crate::error::Result;
use crate::schema::{PK_FIELD, TextSchema};

/// A matching row: its primary key and BM25 score.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TextHit {
    pub id: u64,
    pub score: f32,
}

/// Whether a query uses explicit search syntax that must go through
/// [`QueryParser`].
///
/// Natural-language queries routinely contain punctuation such as hyphens in
/// `COVID-19` / `0-dimensional` / `G-CSF`, a leading `+` in `+1`, parentheses
/// around abbreviations, or colons. Those are only explicit syntax when they
/// form an operator, phrase, field, or wildcard pattern:
///
/// * quoted phrases (`"..."`) and escaped characters (`\`);
/// * standalone boolean/range operators (`AND`, `OR`, `NOT`, `TO`);
/// * a leading unary `+`/`-` attached to a word, quote, or group;
/// * the indexed text-field prefix (`text:`) or primary-key prefix;
/// * prefix/suffix wildcards (`appl*`, `*.xaml`), fuzzy terms (`apple~1`), and
///   boosted terms (`apple^2`).
///
/// Parentheses alone (for example `(SIDS)`) and embedded punctuation (for
/// example `COVID-19`, `Ca2+`, `h+`, `c++`, `8*13米`, `16:9`) stay on the
/// natural-language path and are analyzed into OR-combined terms.
pub(crate) fn has_query_syntax(query: &str) -> bool {
    if query.contains('"') || query.contains('\\') {
        return true;
    }
    for word in query.split_whitespace() {
        if matches!(word, "AND" | "OR" | "NOT" | "TO") {
            return true;
        }
        let mut chars = word.chars();
        if let Some(first) = chars.next()
            && matches!(first, '+' | '-')
            && chars.next().is_some_and(|next| {
                next.is_alphabetic() || matches!(next, '(' | '"' | '\'')
            })
        {
            return true;
        }
        if word.starts_with("text:") || word.starts_with("__lakesoul_pk:") {
            return true;
        }
        if word.len() > 1 && (word.starts_with('*') || word.ends_with('*')) {
            return true;
        }
        if has_fuzzy_or_boost(word, '~') || has_fuzzy_or_boost(word, '^') {
            return true;
        }
    }
    false
}

/// `~` and `^` are only explicit operators when they follow an ASCII word and
/// are followed by a number: `apple~1`, `apple^2`, and single-letter powers
/// such as `x^2` use QueryParser. Numeric ranges such as `1~9` have no ASCII
/// letter before the operator and stay on the term-OR path.
fn has_fuzzy_or_boost(word: &str, operator: char) -> bool {
    let Some((before, after)) = word.split_once(operator) else {
        return false;
    };
    before.chars().any(|c| c.is_ascii_alphabetic())
        && after.chars().next().is_some_and(|c| c.is_ascii_digit())
}

/// Build an OR query over the terms the field analyzer produces.
///
/// This is the `match` semantics of a search engine: the text is analyzed
/// into terms and any term may match (BM25 sums the term scores).  It is
/// required for Chinese, where [`QueryParser`] turns a whitespace-free
/// sequence of tokens into an exact phrase query and loses nearly all
/// recall.
/// Build an OR query over the terms the field analyzer produces, with an
/// optional query-time analyzer that overrides the field's index-time
/// analyzer for the query text only.
fn analyzed_query_with(
    index: &Index,
    field: Field,
    query: &str,
    analyzer: Option<&str>,
) -> Box<dyn Query> {
    let schema = index.schema();
    let entry = schema.get_field_entry(field);
    let FieldType::Str(text_options) = entry.field_type() else {
        return Box::new(EmptyQuery);
    };
    let Some(indexing) = text_options.get_indexing_options() else {
        return Box::new(EmptyQuery);
    };
    let analyzer = analyzer.unwrap_or_else(|| indexing.tokenizer());
    let Some(mut analyzer) = index.tokenizers().get(analyzer) else {
        return Box::new(EmptyQuery);
    };
    let mut stream = analyzer.token_stream(query);
    let mut terms: Vec<Term> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    while stream.advance() {
        let token = stream.token();
        if token.text.is_empty() || !seen.insert(token.text.clone()) {
            continue;
        }
        terms.push(Term::from_field_text(field, &token.text));
    }
    let clauses: Vec<(Occur, Box<dyn Query>)> = terms
        .into_iter()
        .map(|term| {
            let query: Box<dyn Query> =
                Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs));
            (Occur::Should, query)
        })
        .collect();
    if clauses.is_empty() {
        return Box::new(EmptyQuery);
    }
    Box::new(BooleanQuery::new(clauses))
}

/// Parse a search query.
///
/// Explicit query syntax (`AND`/`OR`/`NOT`, quoted phrases, leading unary
/// operators, field prefixes, wildcard/fuzzy/boost terms) goes through
/// Tantivy's parser; clauses that are malformed are dropped instead of failing
/// the whole query. Everything else is treated as natural-language text and
/// analyzed into OR-combined terms.
/// Parse a search query, with an optional query-time analyzer override for
/// plain query text. Explicit-syntax queries keep the field analyzer.
pub(crate) fn parse_user_query_with(
    index: &Index,
    text_field: Field,
    query: &str,
    analyzer: Option<&str>,
) -> Box<dyn Query> {
    if !has_query_syntax(query) {
        return analyzed_query_with(index, text_field, query, analyzer);
    }
    let _ = analyzer;
    let parser = QueryParser::for_index(index, vec![text_field]);
    let (parsed, errors) = parser.parse_query_lenient(query);
    if !errors.is_empty() {
        debug!(
            query,
            dropped = errors.len(),
            "ignored malformed query clauses"
        );
    }
    parsed
}

/// A split opened once for repeated queries.
///
/// Splits are immutable, so the reader snapshot, resolved schema and primary
/// key fast-field columns can be reused across queries. Opening a column is
/// much more expensive than reading one value from it, and opening it per
/// returned hit used to dominate large-index query latency.
pub struct PreparedTextIndex {
    index: Index,
    _reader: IndexReader,
    searcher: Searcher,
    text_schema: TextSchema,
    pk_columns: Vec<Column<u64>>,
}

impl PreparedTextIndex {
    /// Open a split and resolve the persistent resources once.
    ///
    /// The returned value holds a searcher snapshot, so later commits through
    /// the same `Index` handle (if any) cannot change the snapshot used by
    /// this value.
    pub fn open(index: &Index) -> Result<Self> {
        let text_schema = TextSchema::resolve(&index.schema())?;
        // Splits are immutable: a manual reader avoids a watcher and makes
        // the fixed snapshot explicit. `_reader` keeps the snapshot alive.
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        let searcher = reader.searcher();
        let mut pk_columns = Vec::with_capacity(searcher.segment_readers().len());
        for segment in searcher.segment_readers() {
            pk_columns.push(segment.fast_fields().u64(PK_FIELD)?);
        }
        Ok(Self {
            index: index.clone(),
            _reader: reader,
            searcher,
            text_schema,
            pk_columns,
        })
    }

    /// The opened index.
    pub fn index(&self) -> &Index {
        &self.index
    }

    /// Number of immutable segments in the snapshot.
    pub fn num_segments(&self) -> usize {
        self.searcher.segment_readers().len()
    }

    /// Search the prepared snapshot and return its top `top_k` hits.
    pub fn search(&self, query: &str, top_k: usize) -> Result<Vec<TextHit>> {
        self.search_with(query, top_k, None)
    }

    /// Like [`PreparedTextIndex::search`], with an optional query-time
    /// analyzer override for plain query text.
    pub fn search_with(
        &self,
        query: &str,
        top_k: usize,
        analyzer: Option<&str>,
    ) -> Result<Vec<TextHit>> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let parsed = parse_user_query_with(
            &self.index,
            self.text_schema.text_field,
            query,
            analyzer,
        );
        let top_docs = self
            .searcher
            .search(&parsed, &TopDocs::with_limit(top_k).order_by_score())?;
        hits_from_top_docs(top_docs, &self.pk_columns)
    }
}

fn hits_from_top_docs(
    top_docs: Vec<(f32, DocAddress)>,
    pk_columns: &[Column<u64>],
) -> Result<Vec<TextHit>> {
    let mut hits = Vec::with_capacity(top_docs.len());
    for (score, address) in top_docs {
        let column = pk_columns
            .get(address.segment_ord as usize)
            .ok_or_else(|| {
                TextError::Invalid(format!(
                    "text index hit references missing segment {}",
                    address.segment_ord
                ))
            })?;
        let id = column.first(address.doc_id).ok_or_else(|| {
            TextError::Invalid(format!(
                "text index hit at doc {} has no primary key",
                address.doc_id
            ))
        })?;
        hits.push(TextHit { id, score });
    }
    Ok(hits)
}

/// Search one split and return its top `top_k` hits by BM25 score.
///
/// For repeated queries on the same split, open a [`PreparedTextIndex`]
/// instead so the primary key columns are resolved only once.
pub fn search_index(index: &Index, query: &str, top_k: usize) -> Result<Vec<TextHit>> {
    search_index_with(index, query, top_k, None)
}

/// Like [`search_index`], with an optional query-time analyzer override.
pub fn search_index_with(
    index: &Index,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
) -> Result<Vec<TextHit>> {
    if top_k == 0 {
        return Ok(Vec::new());
    }
    PreparedTextIndex::open(index)?.search_with(query, top_k, analyzer)
}

/// Merge per-split hits into a global top-k.
///
/// Scores of different splits are not strictly comparable (per-split BM25
/// statistics); the highest score per primary key is kept and the result is
/// sorted by descending score with the primary key as a tie breaker.
pub fn merge_hits(hits: impl IntoIterator<Item = TextHit>, top_k: usize) -> Vec<TextHit> {
    let mut best: HashMap<u64, f32> = HashMap::new();
    for hit in hits {
        let entry = best.entry(hit.id).or_insert(f32::NEG_INFINITY);
        if hit.score > *entry {
            *entry = hit.score;
        }
    }
    let mut merged: Vec<TextHit> = best
        .into_iter()
        .map(|(id, score)| TextHit { id, score })
        .collect();
    merged.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.id.cmp(&b.id))
    });
    merged.truncate(top_k);
    merged
}

/// Search every split and return the merged top-k.
pub fn search_splits(
    indexes: &[Index],
    query: &str,
    top_k_per_split: usize,
    top_k: usize,
) -> Result<Vec<TextHit>> {
    let mut all = Vec::new();
    for index in indexes {
        all.extend(search_index(index, query, top_k_per_split)?);
    }
    Ok(merge_hits(all, top_k))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_keeps_highest_score_per_id_and_sorts() {
        let hits = vec![
            TextHit { id: 1, score: 0.5 },
            TextHit { id: 2, score: 0.9 },
            TextHit { id: 1, score: 1.5 },
            TextHit { id: 3, score: 1.5 },
        ];
        let merged = merge_hits(hits, 2);
        assert_eq!(merged.len(), 2);
        // 1 and 3 tie on 1.5; the smaller id wins the tie breaker.
        assert_eq!(merged[0], TextHit { id: 1, score: 1.5 });
        assert_eq!(merged[1], TextHit { id: 3, score: 1.5 });
    }

    #[test]
    fn natural_language_punctuation_is_not_query_syntax() {
        for query in [
            "0-dimensional biomaterials show inductive properties.",
            "what is the origin of COVID-19",
            "Deleting Raptor reduces G-CSF levels.",
            "A high microerythrocyte count protects against severe anemia in homozygous alpha (+)- thalassemia trait subjects.",
            "AMP-activated protein kinase (AMPK) activation increases fibrosis.",
            "The ureABIEFGH gene cluster encodes urease maturation proteins : UreD/UreH.",
            "Replacement of histone H2A with H2A.Z slows gene activation by stabilizing +1 nucleosomes.",
            "c++和java有什么区别",
            "8*13米地基怎么设计",
            "照片16:9与18:9的区别",
            "what type of substance minimizes h+ and oh- changes",
            "1~9",
        ] {
            assert!(!has_query_syntax(query), "unexpected syntax: {query}");
        }
    }

    #[test]
    fn explicit_query_syntax_is_still_recognised() {
        for query in [
            "\"apple pie\"",
            "apple AND pie",
            "apple OR pie",
            "apple NOT pie",
            "apple -banana",
            "+apple banana",
            "-(apple pie)",
            "text:apple",
            "appl*",
            "*.xaml",
            "apple~1",
            "apple^2",
            "x^2",
            "[1 TO 5]",
            "apple\\ pie",
        ] {
            assert!(has_query_syntax(query), "expected explicit syntax: {query}");
        }
    }

    #[test]
    fn merge_truncates_to_top_k() {
        let merged = merge_hits(
            (0..10).map(|id| TextHit {
                id,
                score: id as f32,
            }),
            3,
        );
        assert_eq!(
            merged.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            [9, 8, 7]
        );
    }
}
