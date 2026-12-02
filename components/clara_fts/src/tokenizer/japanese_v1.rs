// Copyright 2026 PingCAP, Inc.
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

use std::{borrow::Cow, sync::LazyLock, vec::IntoIter};

use icu_properties::{
    CodePointMapData,
    props::{GeneralCategory, GeneralCategoryGroup},
};
use lindera::{
    dictionary::{DictionaryKind, load_dictionary_from_kind},
    mode::{Mode, Penalty},
    segmenter::Segmenter,
    token::Token as LinderaToken,
};
use tantivy::tokenizer::{LowerCaser, TextAnalyzer, Token, TokenStream, Tokenizer};

static JAPANESE_SEGMENTER: LazyLock<Segmenter> = LazyLock::new(|| {
    let dictionary = load_dictionary_from_kind(DictionaryKind::IPADIC)
        .expect("embedded IPADIC dictionary must be available");
    Segmenter::new(Mode::Decompose(Penalty::default()), dictionary, None)
});

/// Builds the Japanese analyzer with embedded IPADIC and compound
/// decomposition. Tokens consisting only of Unicode whitespace or punctuation
/// are skipped. Other symbols, such as ㈱, remain searchable.
pub fn japanese_v1() -> TextAnalyzer {
    TextAnalyzer::builder(JapaneseTokenizer)
        .filter(LowerCaser)
        .build()
}

#[derive(Clone)]
struct JapaneseTokenizer;

impl Tokenizer for JapaneseTokenizer {
    type TokenStream<'a> = JapaneseTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        let segments = JAPANESE_SEGMENTER
            .segment(Cow::Borrowed(text))
            .expect("embedded IPADIC should segment UTF-8 text");
        JapaneseTokenStream {
            segments: segments.into_iter(),
            current: Token::default(),
        }
    }
}

struct JapaneseTokenStream<'a> {
    segments: IntoIter<LinderaToken<'a>>,
    current: Token,
}

impl TokenStream for JapaneseTokenStream<'_> {
    fn advance(&mut self) -> bool {
        let categories = CodePointMapData::<GeneralCategory>::new();
        for segment in self.segments.by_ref() {
            if segment.text.chars().all(|ch| {
                ch.is_whitespace() || GeneralCategoryGroup::Punctuation.contains(categories.get(ch))
            }) {
                continue;
            }
            // Phrase-prefix queries use consecutive positions for retained terms.
            self.current = Token {
                text: segment.text.into_owned(),
                offset_from: segment.byte_start,
                offset_to: segment.byte_end,
                position: self.current.position.wrapping_add(1),
                position_length: segment.position_length,
            };
            return true;
        }
        false
    }

    fn token(&self) -> &Token {
        &self.current
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.current
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tokenizer::tests::DebugTokenize;

    #[test]
    fn japanese_v1_uses_the_same_terms_with_and_without_kana_context() {
        let mut analyzer = japanese_v1();
        assert_eq!(analyzer.debug_tokenize("東京"), "東京");
        assert_eq!(analyzer.debug_tokenize("Tokyo 東京です"), "tokyo/東京/です");
        assert_eq!(analyzer.debug_tokenize("東京都"), "東京/都");
        assert_eq!(analyzer.debug_tokenize("東京\u{3000}京都"), "東京/京都");
        assert_eq!(analyzer.debug_tokenize(""), "");
    }

    #[test]
    fn japanese_v1_preserves_unicode_text_and_symbols() {
        let mut analyzer = japanese_v1();
        // Check the text independently of how IPADIC splits unfamiliar words.
        for text in [
            "かな",
            "カタカナ",
            "汉字",
            "서울",
            "العربية",
            "Café",
            "１２３",
            "㈱",
        ] {
            let mut actual = String::new();
            analyzer
                .token_stream(text)
                .process(&mut |token| actual.push_str(&token.text));
            assert_eq!(actual, text.to_lowercase());
        }
    }

    #[test]
    fn japanese_v1_skips_unicode_whitespace_and_punctuation() {
        let mut analyzer = japanese_v1();
        assert_eq!(analyzer.debug_tokenize(" \t\u{3000}「」、。・！？…،؟"), "");
        assert_eq!(analyzer.debug_tokenize("東京・京都"), "東京/京都");
    }

    #[test]
    fn japanese_v1_keeps_byte_offsets_and_compacts_positions() {
        let mut analyzer = japanese_v1();
        let mut stream = analyzer.token_stream("東京\u{3000}、京都");
        let mut tokens = Vec::new();
        stream.process(&mut |token| tokens.push(token.clone()));
        assert_eq!(
            tokens,
            [
                Token {
                    text: "東京".to_owned(),
                    offset_from: 0,
                    offset_to: 6,
                    position: 0,
                    position_length: 1,
                },
                Token {
                    text: "京都".to_owned(),
                    offset_from: 12,
                    offset_to: 18,
                    position: 1,
                    position_length: 1,
                },
            ]
        );
    }
}
