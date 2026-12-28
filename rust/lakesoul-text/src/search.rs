// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Searching text index splits.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use tantivy::collector::{Count, FilterCollector, TopDocs};
use tantivy::fastfield::Column;
use tantivy::postings::Postings;
use tantivy::query::{
    BooleanQuery, EmptyQuery, Occur, Query, QueryParser, TermQuery, TermSetQuery,
};
use tantivy::schema::{Field, FieldType, IndexRecordOption};
use tantivy::tokenizer::TokenStream;
use tantivy::{
    DocAddress, DocSet, Index, IndexReader, ReloadPolicy, Searcher, TERMINATED, Term,
};
use tracing::debug;

use crate::TextError;
use crate::bm25::{CorpusStats, is_plain_query};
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

    /// Analyzed terms of a plain query, in first-occurrence order.
    ///
    /// Explicit-syntax queries return an empty list: they stay on the parser
    /// and local-statistics path.
    pub fn query_terms(
        &self,
        query: &str,
        analyzer: Option<&str>,
    ) -> Result<Vec<String>> {
        if !is_plain_query(query) {
            return Ok(Vec::new());
        }
        let parsed = parse_user_query_with(
            &self.index,
            self.text_schema.text_field,
            query,
            analyzer,
        );
        let mut terms = Vec::new();
        let mut seen = HashSet::new();
        parsed.query_terms(&mut |term, _| {
            let value = term.value();
            if let Some(text) = value.as_str()
                && seen.insert(text.to_string())
            {
                terms.push(text.to_string());
            }
        });
        Ok(terms)
    }

    /// Whether any of `ids` is indexed in this snapshot.
    ///
    /// The prefix+tail hybrid uses this to prove an unindexed tail did not
    /// supersede or delete any indexed row: an empty intersection means the
    /// shard's documents are still current, so prefix candidates can be
    /// merged with an exact tail scan without missing updated rows.
    pub fn contains_any_ids(&self, ids: &[u64]) -> Result<bool> {
        if ids.is_empty() {
            return Ok(false);
        }
        let pk_field = self.text_schema.pk_field;
        let query = TermSetQuery::new(
            ids.iter()
                .map(|id| Term::from_field_u64(pk_field, *id))
                .collect::<Vec<_>>(),
        );
        Ok(self.searcher.search(&query, &Count)? > 0)
    }

    /// Inclusive corpus statistics of this split for `terms`.
    ///
    /// Uses this snapshot's searcher; no reader or split is reopened.
    pub fn collect_stats(&self, terms: &[String]) -> Result<CorpusStats> {
        crate::bm25::collect_stats_from_searcher(&self.searcher, &self.text_schema, terms)
    }

    /// Count and total-token base of the documents in this split that pass
    /// `filter` (the live, mutation-visible subset).
    ///
    /// Token counts are recovered exactly from the sum of term frequencies,
    /// which matches the stored `total_num_tokens` of a mutation-free segment;
    /// summing field norms instead would reintroduce Tantivy's lossy
    /// quantization.  Callers cache this per shard snapshot because it scans
    /// the segment's postings once.
    pub fn live_token_base<F>(&self, filter: &F) -> Result<(u64, u64)>
    where
        F: Fn(u64) -> bool,
    {
        let text_field = self.text_schema.text_field;
        let mut num_docs = 0u64;
        let mut total_tokens = 0u64;
        for (segment_ord, segment) in self.searcher.segment_readers().iter().enumerate() {
            let pk_column = self.pk_columns.get(segment_ord).ok_or_else(|| {
                TextError::Invalid(format!(
                    "text index hit references missing segment {segment_ord}"
                ))
            })?;
            let alive = segment.alive_bitset();
            let mut visible = Vec::with_capacity(segment.max_doc() as usize);
            for doc in 0..segment.max_doc() {
                let is_visible = alive.is_none_or(|bits| bits.is_alive(doc))
                    && pk_column.first(doc).is_some_and(filter);
                visible.push(is_visible);
                if is_visible {
                    num_docs += 1;
                }
            }
            let inverted = segment.inverted_index(text_field)?;
            let mut term_stream = inverted.terms().stream()?;
            while term_stream.advance() {
                let term_info = term_stream.value();
                let mut postings = inverted.read_postings_from_terminfo(
                    term_info,
                    IndexRecordOption::WithFreqs,
                )?;
                while postings.doc() != TERMINATED {
                    if visible
                        .get(postings.doc() as usize)
                        .copied()
                        .unwrap_or(false)
                    {
                        total_tokens += u64::from(postings.term_freq());
                    }
                    postings.advance();
                }
            }
        }
        Ok((num_docs, total_tokens))
    }

    /// Document frequencies of `terms` among the documents that pass
    /// `filter`.  Only the requested terms' postings are decoded.
    pub fn live_doc_freqs<F>(
        &self,
        terms: &[String],
        filter: &F,
    ) -> Result<HashMap<String, u64>>
    where
        F: Fn(u64) -> bool,
    {
        let mut doc_freq = HashMap::new();
        if terms.is_empty() {
            return Ok(doc_freq);
        }
        let text_field = self.text_schema.text_field;
        for (segment_ord, segment) in self.searcher.segment_readers().iter().enumerate() {
            let pk_column = self.pk_columns.get(segment_ord).ok_or_else(|| {
                TextError::Invalid(format!(
                    "text index hit references missing segment {segment_ord}"
                ))
            })?;
            let inverted = segment.inverted_index(text_field)?;
            for term in terms {
                let query_term = Term::from_field_text(text_field, term);
                let Some(mut postings) =
                    inverted.read_postings(&query_term, IndexRecordOption::Basic)?
                else {
                    continue;
                };
                let alive = segment.alive_bitset();
                while postings.doc() != TERMINATED {
                    if alive.is_none_or(|bits| bits.is_alive(postings.doc()))
                        && let Some(pk) = pk_column.first(postings.doc())
                        && filter(pk)
                    {
                        *doc_freq.entry(term.clone()).or_insert(0) += 1;
                    }
                    postings.advance();
                }
            }
        }
        Ok(doc_freq)
    }

    /// Corpus statistics of the documents in this split that pass `filter`
    /// (the live, mutation-visible subset).
    ///
    /// This is the uncached convenience form; shard caches call
    /// [`PreparedTextIndex::live_token_base`] once and
    /// [`PreparedTextIndex::live_doc_freqs`] per query-term set instead.
    pub fn collect_live_stats<F>(
        &self,
        terms: &[String],
        filter: F,
    ) -> Result<CorpusStats>
    where
        F: Fn(u64) -> bool,
    {
        let (num_docs, total_tokens) = self.live_token_base(&filter)?;
        let doc_freq = self.live_doc_freqs(terms, &filter)?;
        Ok(CorpusStats {
            num_docs,
            total_tokens,
            doc_freq,
        })
    }

    /// Search with caller-supplied corpus statistics instead of this split's
    /// local statistics.
    ///
    /// Only plain queries honor the supplied statistics. Explicit-syntax
    /// queries fall back to local statistics because Tantivy does not route
    /// every parser query through a statistics provider.
    pub fn search_with_stats(
        &self,
        query: &str,
        top_k: usize,
        analyzer: Option<&str>,
        stats: &CorpusStats,
    ) -> Result<Vec<TextHit>> {
        self.search_inner(query, top_k, analyzer, Some(stats), None::<fn(u64) -> bool>)
    }

    /// Search after filtering hits by primary key inside the collector.
    ///
    /// `filter(pk)` is evaluated before top-k truncation, so rejected
    /// documents never consume a top-k slot. Filtering works for plain and
    /// explicit-syntax queries; use
    /// [`PreparedTextIndex::search_with_stats_filtered`] to also supply
    /// corpus statistics for a plain query.
    pub fn search_with_filter<F>(
        &self,
        query: &str,
        top_k: usize,
        analyzer: Option<&str>,
        filter: F,
    ) -> Result<Vec<TextHit>>
    where
        F: Fn(u64) -> bool + Clone + Send + Sync + 'static,
    {
        self.search_inner(query, top_k, analyzer, None, Some(filter))
    }

    /// Like [`PreparedTextIndex::search_with_filter`], with caller-supplied
    /// corpus statistics for plain queries.
    pub fn search_with_stats_filtered<F>(
        &self,
        query: &str,
        top_k: usize,
        analyzer: Option<&str>,
        stats: &CorpusStats,
        filter: F,
    ) -> Result<Vec<TextHit>>
    where
        F: Fn(u64) -> bool + Clone + Send + Sync + 'static,
    {
        self.search_inner(query, top_k, analyzer, Some(stats), Some(filter))
    }

    fn search_inner<F>(
        &self,
        query: &str,
        top_k: usize,
        analyzer: Option<&str>,
        stats: Option<&CorpusStats>,
        filter: Option<F>,
    ) -> Result<Vec<TextHit>>
    where
        F: Fn(u64) -> bool + Clone + Send + Sync + 'static,
    {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let stats = stats.filter(|_| is_plain_query(query));
        if stats.is_some_and(|stats| stats.num_docs == 0 || stats.total_tokens == 0) {
            return Ok(Vec::new());
        }
        let parsed = parse_user_query_with(
            &self.index,
            self.text_schema.text_field,
            query,
            analyzer,
        );
        let top_docs = match filter {
            Some(filter) => {
                self.search_filtered_top_docs(&parsed, top_k, stats, filter)?
            }
            None => self.search_top_docs(&parsed, top_k, stats)?,
        };
        hits_from_top_docs(top_docs, &self.pk_columns)
    }

    fn search_top_docs(
        &self,
        parsed: &dyn Query,
        top_k: usize,
        stats: Option<&CorpusStats>,
    ) -> Result<Vec<(f32, DocAddress)>> {
        let collector = TopDocs::with_limit(top_k).order_by_score();
        let top_docs = match stats {
            Some(stats) => self
                .searcher
                .search_with_statistics_provider(parsed, &collector, stats)?,
            None => self.searcher.search(parsed, &collector)?,
        };
        Ok(top_docs)
    }

    fn search_filtered_top_docs<F>(
        &self,
        parsed: &dyn Query,
        top_k: usize,
        stats: Option<&CorpusStats>,
        filter: F,
    ) -> Result<Vec<(f32, DocAddress)>>
    where
        F: Fn(u64) -> bool + Clone + Send + Sync + 'static,
    {
        let collector = FilterCollector::new(
            PK_FIELD.to_string(),
            filter,
            TopDocs::with_limit(top_k).order_by_score(),
        );
        let top_docs = match stats {
            Some(stats) => self
                .searcher
                .search_with_statistics_provider(parsed, &collector, stats)?,
            None => self.searcher.search(parsed, &collector)?,
        };
        Ok(top_docs)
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

    fn config() -> crate::TextIndexConfig {
        crate::TextIndexConfig {
            column_name: "text".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        }
    }

    fn index_with(documents: &[(u64, &str)]) -> Index {
        let text_schema = TextSchema::build(&config());
        let index = Index::create_in_ram(text_schema.schema.clone());
        crate::tokenizer::register_tokenizers(&index);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        for (id, text) in documents {
            let mut document = tantivy::schema::TantivyDocument::new();
            document.add_u64(text_schema.pk_field, *id);
            document.add_text(text_schema.text_field, *text);
            writer.add_document(document).unwrap();
        }
        writer.commit().unwrap();
        index
    }

    fn scores(hits: Vec<TextHit>) -> HashMap<u64, f32> {
        hits.into_iter().map(|hit| (hit.id, hit.score)).collect()
    }

    #[test]
    fn query_terms_are_plain_only_and_deduplicated() {
        let index = index_with(&[(1, "apple banana apple")]);
        let prepared = PreparedTextIndex::open(&index).unwrap();
        assert_eq!(
            prepared.query_terms("apple banana apple", None).unwrap(),
            vec!["apple", "banana"]
        );
        assert!(
            prepared
                .query_terms("\"apple banana\"", None)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn global_stats_produce_single_index_scores_across_splits() {
        let left = index_with(&[(1, "apple apple apple"), (2, "banana banana banana")]);
        let right = index_with(&[(3, "apple banana banana"), (4, "apple apple banana")]);
        let combined = index_with(&[
            (1, "apple apple apple"),
            (2, "banana banana banana"),
            (3, "apple banana banana"),
            (4, "apple apple banana"),
        ]);
        let left = PreparedTextIndex::open(&left).unwrap();
        let right = PreparedTextIndex::open(&right).unwrap();
        let combined = PreparedTextIndex::open(&combined).unwrap();
        let terms = left.query_terms("apple", None).unwrap();

        let mut merged = left.collect_stats(&terms).unwrap();
        merged.merge(right.collect_stats(&terms).unwrap());
        assert_eq!(merged, combined.collect_stats(&terms).unwrap());

        let mut hit = left.search_with_stats("apple", 10, None, &merged).unwrap();
        hit.extend(right.search_with_stats("apple", 10, None, &merged).unwrap());
        let distributed = scores(merge_hits(hit, 10));
        let baseline = scores(combined.search("apple", 10).unwrap());
        assert_eq!(distributed, baseline);
    }

    #[test]
    fn live_stats_match_clean_index_and_exclude_filtered_documents() {
        let long_body = "apple ".repeat(100);
        let index = index_with(&[
            (1, long_body.as_str()),
            (2, "banana banana"),
            (3, "apple banana"),
            (4, "apple"),
        ]);
        let prepared = PreparedTextIndex::open(&index).unwrap();
        let terms = vec!["apple".to_string(), "banana".to_string()];
        let inclusive = prepared.collect_stats(&terms).unwrap();
        let live = prepared.collect_live_stats(&terms, |_| true).unwrap();
        assert_eq!(
            live, inclusive,
            "an unfiltered live scan must reproduce the stored inclusive statistics"
        );
        assert_eq!(inclusive.total_tokens, 105);

        let filtered = prepared.collect_live_stats(&terms, |pk| pk != 1).unwrap();
        assert_eq!(filtered.num_docs, 3);
        assert_eq!(filtered.total_tokens, 5);
        assert_eq!(filtered.doc_freq.get("apple"), Some(&2));
        assert_eq!(filtered.doc_freq.get("banana"), Some(&2));
    }

    #[test]
    fn contains_any_ids_matches_only_indexed_keys() {
        let index = index_with(&[(1, "apple"), (7, "banana")]);
        let prepared = PreparedTextIndex::open(&index).unwrap();
        assert!(prepared.contains_any_ids(&[2, 7]).unwrap());
        assert!(prepared.contains_any_ids(&[1]).unwrap());
        assert!(!prepared.contains_any_ids(&[2, 3]).unwrap());
        assert!(!prepared.contains_any_ids(&[]).unwrap());
    }

    #[test]
    fn filter_is_applied_before_top_k_truncation() {
        let index = index_with(&[
            (1, "apple apple apple"),
            (2, "apple apple"),
            (3, "apple"),
            (4, "banana"),
        ]);
        let prepared = PreparedTextIndex::open(&index).unwrap();
        assert_eq!(prepared.search("apple", 1).unwrap()[0].id, 1);

        let filtered = prepared
            .search_with_filter("apple", 1, None, |pk| pk != 1)
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].id, 2);

        let stats = prepared.collect_stats(&["apple".to_string()]).unwrap();
        let filtered = prepared
            .search_with_stats_filtered("apple", 1, None, &stats, |pk| pk != 1)
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].id, 2);

        assert!(
            prepared
                .search_with_filter("apple", 5, None, |_| false)
                .unwrap()
                .is_empty()
        );
    }
}
