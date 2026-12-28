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
    dictionary::{DictionaryKind, load_embedded_dictionary},
    mode::{Mode, Penalty},
    segmenter::Segmenter,
    token::Token as LinderaToken,
};
use tantivy::tokenizer::{LowerCaser, TextAnalyzer, Token, TokenStream, Tokenizer};

static JAPANESE_SEGMENTER: LazyLock<Segmenter> = LazyLock::new(|| {
    let dictionary = load_embedded_dictionary(DictionaryKind::IPADIC)
        .expect("embedded IPADIC dictionary must be available");
    Segmenter::new(Mode::Decompose(Penalty::default()), dictionary, None)
});

/// Builds the Japanese analyzer with embedded IPADIC and compound
/// decomposition. It trims Unicode whitespace and punctuation at token
/// boundaries and splits unknown words on those separators. Symbols such
/// as ㈱ remain searchable.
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
        // Lindera carries context across 。 and 、 within a single call.
        // Splitting the input here can change the selected terms.
        let segments = JAPANESE_SEGMENTER
            .segment(Cow::Borrowed(text))
            .expect("embedded IPADIC should segment UTF-8 text");
        JapaneseTokenStream {
            text,
            segments: segments.into_iter(),
            current: Token::default(),
        }
    }
}

struct JapaneseTokenStream<'a> {
    text: &'a str,
    segments: IntoIter<LinderaToken<'a>>,
    current: Token,
}

impl TokenStream for JapaneseTokenStream<'_> {
    fn advance(&mut self) -> bool {
        let categories = CodePointMapData::<GeneralCategory>::new();
        let is_separator = |ch: char| {
            ch.is_whitespace() || GeneralCategoryGroup::Punctuation.contains(categories.get(ch))
        };
        while let Some(segment) = self.segments.as_mut_slice().first_mut() {
            let rest =
                self.text[segment.byte_start..segment.byte_end].trim_start_matches(is_separator);
            let offset_from = segment.byte_end - rest.len();
            let position_length = segment.position_length;

            // IPADIC can group several unknown words and their separators into
            // one segment. Keep internal punctuation in dictionary entries.
            let split = if segment.word_id.is_unknown() {
                rest.split_once(is_separator)
            } else {
                None
            };
            let word = match split {
                Some((word, suffix)) => {
                    // Resume in the original input without copying the suffix.
                    segment.byte_start = segment.byte_end - suffix.len();
                    word
                }
                None => {
                    self.segments.next();
                    rest.trim_end_matches(is_separator)
                }
            };
            if word.is_empty() {
                continue;
            }

            word.clone_into(&mut self.current.text);
            self.current.offset_from = offset_from;
            self.current.offset_to = offset_from + word.len();
            // Phrase-prefix queries use consecutive positions for retained terms.
            self.current.position = self.current.position.wrapping_add(1);
            self.current.position_length = position_length;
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
        assert_eq!(analyzer.debug_tokenize("㈱。"), "㈱");
        assert_eq!(analyzer.debug_tokenize("العربية،"), "العربية");
    }

    #[test]
    fn japanese_v1_splits_middle_dots_and_unknown_words() {
        let mut analyzer = japanese_v1();
        assert_eq!(analyzer.debug_tokenize("カフェ・オ・レ"), "カフェ/オ/レ");
        assert_eq!(analyzer.debug_tokenize("コカ・コーラ"), "コカ/コーラ");
        assert_eq!(
            analyzer.debug_tokenize("アイ・オー・データ"),
            "アイ/オー/データ"
        );
        assert_eq!(analyzer.debug_tokenize("العربية،لغة"), "العربية/لغة");
        assert_eq!(analyzer.debug_tokenize("عَرَبِيّ،لغة"), "عَرَبِيّ/لغة");
        assert_eq!(analyzer.debug_tokenize("हिन्दी।"), "हिन्दी");
    }

    #[test]
    fn japanese_v1_preserves_context_across_japanese_sentence_delimiters() {
        let mut analyzer = japanese_v1();
        for delimiter in ['。', '、'] {
            // Splitting the call at the delimiter makes Lindera decompose
            // ノンフィクション into two terms after a long blank prefix.
            let text = format!("東京{delimiter}ノンフィクション");
            let padded = format!("{}\n{text}", " ".repeat(511));
            for input in [&text, &padded] {
                assert_eq!(analyzer.debug_tokenize(input), "東京/ノンフィクション");
            }
        }
    }

    #[test]
    fn japanese_v1_keeps_dictionary_words_in_a_long_katakana_run() {
        let mut analyzer = japanese_v1();
        let word = "カタカナ";
        let input = word.repeat(2_000);
        let mut stream = analyzer.token_stream(&input);
        for offset in (0..input.len()).step_by(word.len()) {
            assert!(stream.advance());
            let token = stream.token();
            assert_eq!(token.text, word);
            assert_eq!(token.offset_from, offset);
            assert_eq!(token.offset_to, offset + word.len());
        }
        assert!(!stream.advance());
    }

    #[test]
    fn japanese_v1_keeps_terms_and_offsets_across_long_gaps() {
        // Cross Lindera's 32 KiB sentence limit and skip punctuation before
        // splitting an unknown word. All offsets must refer to the input.
        let input = format!(
            "東京{}カフェ・オ・レ。،العربية،،لغة؟",
            " ".repeat(32 * 1024)
        );
        let mut analyzer = japanese_v1();
        let mut stream = analyzer.token_stream(&input);
        let expected = ["東京", "カフェ", "オ", "レ", "العربية", "لغة"];
        for (position, word) in expected.into_iter().enumerate() {
            assert!(stream.advance());
            let token = stream.token();
            let start = input.find(word).unwrap();
            assert_eq!(token.text, word);
            assert_eq!(token.position, position);
            assert_eq!(token.offset_from, start);
            assert_eq!(token.offset_to, start + word.len());
        }
        assert!(!stream.advance());
    }

    #[test]
    fn japanese_v1_keeps_byte_offsets_and_compacts_positions() {
        let mut analyzer = japanese_v1();
        for (input, expected) in [
            ("東京\u{3000}、京都", [("東京", 0, 6), ("京都", 12, 18)]),
            ("（株）東京", [("株", 3, 6), ("東京", 9, 15)]),
            ("،العربية،،لغة؟", [("العربية", 2, 16), ("لغة", 20, 26)]),
        ] {
            let mut stream = analyzer.token_stream(input);
            for (position, (text, offset_from, offset_to)) in expected.into_iter().enumerate() {
                assert!(stream.advance(), "{input}");
                assert_eq!(
                    stream.token(),
                    &Token {
                        text: text.to_owned(),
                        offset_from,
                        offset_to,
                        position,
                        position_length: 1,
                    },
                    "{input}"
                );
            }
            assert!(!stream.advance(), "{input}");
        }
    }
}
