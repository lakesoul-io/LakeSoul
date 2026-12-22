// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Tokenizer registration for text index splits.
//!
//! Tantivy pre-registers `default`, `raw`, `en_stem` and `whitespace`; this
//! module adds the Chinese word-segmentation tokenizer `jieba` and must be
//! called both when a split is created and when it is opened for search
//! (the tokenizer is not persisted in the index metadata).

use tantivy::Index;
use tantivy::tokenizer::{
    LowerCaser, TextAnalyzer, Token, TokenFilter, TokenStream, Tokenizer,
};
use tantivy_jieba::JiebaTokenizer;

/// Tokenizer names accepted by [`TextIndexConfig`](crate::TextIndexConfig).
pub const SUPPORTED_TOKENIZERS: &[&str] =
    &["jieba", "default", "en_stem", "whitespace", "raw"];

/// Whether a tokenizer name is supported.
pub fn is_supported(name: &str) -> bool {
    SUPPORTED_TOKENIZERS.contains(&name)
}

/// Drop pure punctuation/whitespace tokens produced by jieba.
///
/// `tantivy-jieba` emits punctuation such as `；` and `：` as tokens, unlike the
/// Python/Java jieba baselines which keep only word characters. Indexing
/// punctuation inflates document lengths and lets punctuation in queries match
/// unrelated documents; keeping only tokens with at least one alphanumeric or
/// CJK character matches the other implementations.
#[derive(Clone)]
struct KeepWordTokens;

#[derive(Clone)]
struct KeepWordTokensWrapper<T>(T);

struct KeepWordTokensStream<T> {
    tail: T,
    position: usize,
}

impl<T: TokenStream> TokenStream for KeepWordTokensStream<T> {
    fn advance(&mut self) -> bool {
        while self.tail.advance() {
            let token = self.tail.token_mut();
            if token
                .text
                .chars()
                .any(|character| character.is_alphanumeric())
            {
                // Renumber positions after dropping punctuation/whitespace so
                // phrase queries require contiguous words; leaving gaps would
                // let `"A B"` match `A <intervening word> B` when both gaps
                // have the same size.
                token.position = self.position;
                token.position_length = 1;
                self.position += 1;
                return true;
            }
        }
        false
    }

    fn token(&self) -> &Token {
        self.tail.token()
    }

    fn token_mut(&mut self) -> &mut Token {
        self.tail.token_mut()
    }
}

impl<T: Tokenizer> Tokenizer for KeepWordTokensWrapper<T> {
    type TokenStream<'a> = KeepWordTokensStream<T::TokenStream<'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        KeepWordTokensStream {
            tail: self.0.token_stream(text),
            position: 0,
        }
    }
}

impl TokenFilter for KeepWordTokens {
    type Tokenizer<T: Tokenizer> = KeepWordTokensWrapper<T>;

    fn transform<T: Tokenizer>(self, tokenizer: T) -> KeepWordTokensWrapper<T> {
        KeepWordTokensWrapper(tokenizer)
    }
}

/// Register the crate's custom tokenizers on an index.
///
/// The `jieba` analyzer is jieba word segmentation followed by punctuation
/// filtering and lowercasing, so mixed Chinese/English text matches
/// case-insensitively without punctuation tokens affecting BM25 statistics.
pub fn register_tokenizers(index: &Index) {
    let manager = index.tokenizers();
    // Ordinal positions make quoted phrases match contiguous token sequences;
    // offset-based positions with search-mode overlap can match across an
    // intervening word.
    let jieba = TextAnalyzer::builder(JiebaTokenizer::with_ordinal_position_mode(true))
        .filter(KeepWordTokens)
        .filter(LowerCaser)
        .build();
    manager.register("jieba", jieba);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jieba_is_supported_and_registered() {
        assert!(is_supported("jieba"));
        assert!(is_supported("default"));
        assert!(!is_supported("nope"));

        let schema = tantivy::schema::SchemaBuilder::new().build();
        let index = Index::create_in_ram(schema);
        register_tokenizers(&index);
        assert!(index.tokenizers().get("jieba").is_some());
    }

    #[test]
    fn jieba_analyzer_drops_punctuation_tokens() {
        let schema = tantivy::schema::SchemaBuilder::new().build();
        let index = Index::create_in_ram(schema);
        register_tokenizers(&index);
        let mut analyzer = index.tokenizers().get("jieba").unwrap();
        let mut stream =
            analyzer.token_stream("张华考上了北京大学；我在百货公司：covid-19。");
        let mut tokens = Vec::new();
        while stream.advance() {
            tokens.push(stream.token().text.clone());
        }
        assert!(tokens.iter().any(|token| token == "北京"));
        assert!(tokens.iter().any(|token| token == "covid-19"));
        assert!(
            tokens
                .iter()
                .all(|token| token.chars().any(|c| c.is_alphanumeric())),
            "punctuation leaked into tokens: {tokens:?}"
        );
    }
}
