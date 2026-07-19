// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use tantivy::tokenizer::TextAnalyzer;

pub fn multilingual_v1() -> TextAnalyzer {
    MultiLingualTokenizer::new().into()
}

/// Selects how [`MultiLingualTokenizer`] maps charabia word tokens into Tantivy
/// tokens.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MultiLingualTokenizerMode {
    /// Public `MULTILINGUAL_V1` analyzer: charabia's default normalization
    /// (including lossy normalization) is enabled, token text is the
    /// normalized lemma, and positions are zero-based sequential word
    /// indexes (0, 1, 2, ...).
    MultilingualV1,
    /// Inner tokenizer for `NGRAM_V1` word granularity: lossy normalization is
    /// disabled, token text is the original input slice at charabia word
    /// boundaries, and positions are character-base indexes into the field
    /// (for example `"hello world"` -> 0, 6).
    NgramWord,
}

#[derive(Clone)]
pub struct MultiLingualTokenizer {
    tokenizer: Arc<charabia::Tokenizer<'static>>,
    mode: MultiLingualTokenizerMode,
}

impl MultiLingualTokenizer {
    pub fn new() -> Self {
        Self::with_mode(MultiLingualTokenizerMode::MultilingualV1)
    }

    /// Creates the word-boundary tokenizer used before Ngram expansion.
    /// It emits original input slices at character-base positions.
    pub(crate) fn new_for_ngram() -> Self {
        Self::with_mode(MultiLingualTokenizerMode::NgramWord)
    }

    fn with_mode(mode: MultiLingualTokenizerMode) -> Self {
        let mut builder = charabia::TokenizerBuilder::default();
        if mode == MultiLingualTokenizerMode::NgramWord {
            builder.lossy_normalization(false);
        }
        Self {
            tokenizer: Arc::new(builder.into_tokenizer()),
            mode,
        }
    }
}

impl Default for MultiLingualTokenizer {
    fn default() -> Self {
        Self::new()
    }
}

impl tantivy::tokenizer::Tokenizer for MultiLingualTokenizer {
    type TokenStream<'a> = MultiLingualTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        let tokens_iter = self.tokenizer.tokenize(text);
        MultiLingualTokenStream {
            original: text,
            iter: tokens_iter,
            mode: self.mode,
            next_position: 0,
            token: tantivy::tokenizer::Token::default(),
        }
    }
}

pub struct MultiLingualTokenStream<'a> {
    original: &'a str,
    iter: charabia::normalizer::NormalizedTokenIter<'a, 'a, 'a, 'a>,
    mode: MultiLingualTokenizerMode,
    /// Character-base position cursor used by `NgramWord` mode only.
    next_position: usize,
    token: tantivy::tokenizer::Token,
}

impl<'a> tantivy::tokenizer::TokenStream for MultiLingualTokenStream<'a> {
    /// Advance to the next token
    ///
    /// Returns false if there are no other tokens.
    fn advance(&mut self) -> bool {
        loop {
            let raw_token = self.iter.next();
            if raw_token.is_none() {
                // No more tokens
                self.token.reset();
                return false;
            }

            let raw_token = raw_token.unwrap();
            if !raw_token.is_word() {
                // If not a word, just skip and try next.
                continue;
            }

            self.token.offset_from = raw_token.byte_start;
            self.token.offset_to = raw_token.byte_end;
            match self.mode {
                MultiLingualTokenizerMode::MultilingualV1 => {
                    self.token.position = self.token.position.wrapping_add(1);
                    self.token.text = raw_token.lemma.into_owned();
                }
                MultiLingualTokenizerMode::NgramWord => {
                    let original_word = &self.original[raw_token.byte_start..raw_token.byte_end];
                    self.token.position = self.next_position;
                    self.next_position += original_word.chars().count() + 1;
                    // Disabling lossy normalization does not make charabia's lemma
                    // byte-identical to the input because non-lossy normalizers still run.
                    original_word.clone_into(&mut self.token.text);
                }
            }
            return true;
        }
    }

    /// Returns a reference to the current token.
    #[inline(always)]
    fn token(&self) -> &tantivy::tokenizer::Token {
        &self.token
    }

    /// Returns a mutable reference to the current token.
    #[inline(always)]
    fn token_mut(&mut self) -> &mut tantivy::tokenizer::Token {
        &mut self.token
    }
}

#[cfg(test)]
mod tests {
    use tantivy::tokenizer::{Token, TokenStream, Tokenizer};

    use super::*;
    use crate::tokenizer::tests::DebugTokenize;

    fn original_text_tokenizer() -> MultiLingualTokenizer {
        MultiLingualTokenizer::new_for_ngram()
    }

    fn tokens(mut tokenizer: MultiLingualTokenizer, text: &str) -> Vec<Token> {
        let mut stream = tokenizer.token_stream(text);
        let mut tokens = Vec::new();
        stream.process(&mut |token| tokens.push(token.clone()));
        tokens
    }

    #[test]
    fn test_tokenizer() {
        let mut t = multilingual_v1();
        assert_eq!(
            t.debug_tokenize("今年前两月社会物流总额同比增5.3%"),
            "今年/前/两/月/社会/物流/总额/同比/增/5/3",
        );
        assert_eq!(
            t.debug_tokenize("中国—东盟合作树立“全球南方”联合自强重要范本（国际论坛）"),
            "中国/东盟/合作/树立/全球/南方/联合/自强/重要/范本/国际/论坛",
        );
        assert_eq!(
            t.debug_tokenize("· 加强文明对话 促进理解信任（聚焦博鳌亚洲论坛2025年年会）"),
            "加强/文明/对话/促进/理解/信任/聚焦/博鳌/亚洲/论坛/2/0/2/5/年/年/会"
        );
        assert_eq!(
            t.debug_tokenize("The quick (\"brown\") fox can't jump 32.3 feet, right?"),
            "the/quick/brown/fox/can/t/jump/32/3/feet/right",
        );
        assert_eq!(
            t.debug_tokenize("ミャンマー大地震 死者2700人超 軍トップ“3000人超に増える”"),
            "みゃんまあ/大/地震/死者/2700/人/超/軍/とっふ\u{309a}/3/0/0/0/人/超/に/増える",
        );
    }

    #[test]
    fn test_default_tokenizer_preserves_zero_based_word_positions() {
        let tokens = tokens(MultiLingualTokenizer::new(), "The Thé");
        assert_eq!(
            tokens
                .iter()
                .map(|token| (token.text.as_str(), token.position))
                .collect::<Vec<_>>(),
            [("the", 0), ("the", 1)]
        );
    }

    #[test]
    fn test_original_text_uses_character_base_positions() {
        let tokens = tokens(original_text_tokenizer(), "hello world");
        assert_eq!(
            tokens
                .iter()
                .map(|token| (token.text.as_str(), token.position))
                .collect::<Vec<_>>(),
            [("hello", 0), ("world", 6)]
        );
    }

    #[test]
    fn test_original_text_preserves_case_accents_and_compatibility_characters() {
        let tokens = tokens(original_text_tokenizer(), "Thé ṩ");
        assert_eq!(
            tokens
                .iter()
                .map(|token| (token.text.as_str(), token.position))
                .collect::<Vec<_>>(),
            [("Thé", 0), ("ṩ", 4)]
        );
        assert_eq!(
            tokens
                .iter()
                .map(|token| (token.offset_from, token.offset_to))
                .collect::<Vec<_>>(),
            [(0, 4), (5, 8)]
        );
    }

    #[test]
    fn test_character_base_collapses_word_separators() {
        for text in [
            "hello world",
            "hello    world",
            "hello, world",
            "hello-world",
        ] {
            let tokens = tokens(original_text_tokenizer(), text);
            assert_eq!(tokens[1].text, "world", "input: {text:?}");
            assert_eq!(tokens[1].position, 6, "input: {text:?}");
        }
    }

    #[test]
    fn test_character_base_includes_short_words() {
        let tokens = tokens(original_text_tokenizer(), "a hello");
        assert_eq!(
            tokens
                .iter()
                .map(|token| (token.text.as_str(), token.position))
                .collect::<Vec<_>>(),
            [("a", 0), ("hello", 2)]
        );
    }

    #[test]
    fn test_original_text_preserves_mixed_utf8_offsets() {
        let tokens = tokens(original_text_tokenizer(), "éclair 世界");
        assert_eq!(
            tokens
                .iter()
                .map(|token| (token.text.as_str(), token.position))
                .collect::<Vec<_>>(),
            [("éclair", 0), ("世界", 7)]
        );
        assert_eq!(
            tokens
                .iter()
                .map(|token| (token.offset_from, token.offset_to))
                .collect::<Vec<_>>(),
            [(0, 7), (8, 14)]
        );
    }
}
