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
        JapaneseTokenStream {
            remaining: text,
            batch: "",
            batch_offset: 0,
            segments: IntoIter::default(),
            current: Token::default(),
        }
    }
}

struct JapaneseTokenStream<'a> {
    remaining: &'a str,
    batch: &'a str,
    batch_offset: usize,
    segments: IntoIter<LinderaToken<'a>>,
    current: Token,
}

const BATCH_TARGET_BYTES: usize = 512;

/// Lindera 0.43.3 scans buffers sized to the longest sentence in each segment()
/// call. Group short sentences to amortize allocations, but stop at Lindera's
/// first sentence boundary past the target so a long sentence ends its batch.
fn split_batch(text: &str) -> (&str, &str) {
    let start = text.floor_char_boundary(BATCH_TARGET_BYTES);
    let tail_len = text[start..]
        .split_inclusive(['。', '、', '\n', '\t'])
        .next()
        .map_or(0, str::len);
    text.split_at(start + tail_len)
}

impl JapaneseTokenStream<'_> {
    fn advance_in_batch(&mut self) -> bool {
        let categories = CodePointMapData::<GeneralCategory>::new();
        let is_separator = |ch: char| {
            ch.is_whitespace() || GeneralCategoryGroup::Punctuation.contains(categories.get(ch))
        };
        while let Some(segment) = self.segments.as_mut_slice().first_mut() {
            let rest =
                self.batch[segment.byte_start..segment.byte_end].trim_start_matches(is_separator);
            let offset_from = self.batch_offset + segment.byte_end - rest.len();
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
}

impl TokenStream for JapaneseTokenStream<'_> {
    fn advance(&mut self) -> bool {
        while !self.advance_in_batch() {
            if self.remaining.is_empty() {
                return false;
            }
            self.batch_offset += self.batch.len();
            (self.batch, self.remaining) = split_batch(self.remaining);
            self.segments = JAPANESE_SEGMENTER
                .segment(Cow::Borrowed(self.batch))
                .expect("embedded IPADIC should segment UTF-8 text")
                .into_iter();
        }
        true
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
    fn japanese_v1_splits_only_unknown_words_at_internal_separators() {
        let mut analyzer = japanese_v1();
        // IPADIC recognizes this as one dictionary entry.
        assert_eq!(analyzer.debug_tokenize("カフェ・オ・レ"), "カフェ・オ・レ");
        assert_eq!(analyzer.debug_tokenize("العربية،لغة"), "العربية/لغة");
        assert_eq!(analyzer.debug_tokenize("عَرَبِيّ،لغة"), "عَرَبِيّ/لغة");
        assert_eq!(analyzer.debug_tokenize("हिन्दी।"), "हिन्दी");
        assert_eq!(
            analyzer.debug_tokenize("アイ・オー・データ"),
            "アイ/オー/データ"
        );
    }

    #[test]
    fn japanese_v1_does_not_buffer_short_sentences_after_a_long_one() {
        let long = "東京".repeat(100);
        let short = "京都。".repeat(1_000);
        for delimiter in ['。', '、', '\n', '\t'] {
            let first = format!("{long}{delimiter}");
            let input = format!("{first}{short}");
            let mut tokenizer = JapaneseTokenizer;
            let mut stream = tokenizer.token_stream(&input);
            assert!(stream.advance());
            assert_eq!(stream.token().text, "東京");
            let buffered = stream.segments.as_slice();
            assert!(
                buffered
                    .iter()
                    .all(|segment| segment.byte_end <= first.len()),
                "buffered past {delimiter:?}"
            );
        }
    }

    #[test]
    fn japanese_v1_groups_short_sentences_with_an_unterminated_tail() {
        let input = format!("京都。大阪。{}", "東京".repeat(BATCH_TARGET_BYTES));
        assert_eq!(split_batch(&input), (input.as_str(), ""));
    }

    #[test]
    fn japanese_v1_keeps_terms_and_offsets_across_empty_batches() {
        // The batch target falls inside a dictionary entry. Several batches
        // of punctuation follow it before the next two searchable terms.
        let input = format!(
            "{}カフェ・オ・レ{}،العربية،،لغة؟",
            " ".repeat(BATCH_TARGET_BYTES - 1),
            "。".repeat(BATCH_TARGET_BYTES),
        );
        let mut analyzer = japanese_v1();
        let mut stream = analyzer.token_stream(&input);
        let expected = ["カフェ・オ・レ", "العربية", "لغة"];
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
