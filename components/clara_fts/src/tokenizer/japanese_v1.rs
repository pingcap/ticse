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
///
/// If no sentence break fits within 32 KiB, JAPANESE_V1 cuts longer input
/// at the last UTF-8 character boundary within that limit. Each side is
/// analyzed independently, so a search for a word spanning the cut can miss
/// it. Retained terms keep consecutive positions and original byte offsets.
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
// Both the limit and the UTF-8 rounding direction affect persisted V1 terms.
const MAX_BATCH_BYTES: usize = 32 * 1024;
const SENTENCE_DELIMITERS: [char; 4] = ['。', '、', '\n', '\t'];

/// Lindera 0.43.3 scans buffers sized to the longest sentence in each segment()
/// call. Group short sentences, then end the batch at the first sentence
/// boundary at or beyond the target. Cap the lattice size and accumulated
/// path cost even when there are no delimiters.
fn split_batch(text: &str) -> (&str, &str) {
    let limit = text.floor_char_boundary(MAX_BATCH_BYTES);
    let prefix = &text[..limit];
    // Include a delimiter whose last byte lands exactly on the target.
    let start = prefix.floor_char_boundary(BATCH_TARGET_BYTES - 1);
    let end = match prefix[start..].split_once(SENTENCE_DELIMITERS) {
        Some((_, tail)) => limit - tail.len(),
        // Use an earlier sentence boundary if possible. Falling back to
        // a UTF-8 boundary keeps the batch bounded but can split a word.
        None if limit < text.len() => prefix[..start]
            .rsplit_once(SENTENCE_DELIMITERS)
            .map_or(limit, |(_, tail)| start - tail.len()),
        None => limit,
    };
    text.split_at(end)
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
        // IPADIC recognizes these as dictionary entries.
        assert_eq!(analyzer.debug_tokenize("カフェ・オ・レ"), "カフェ・オ・レ");
        assert_eq!(analyzer.debug_tokenize("コカ・コーラ"), "コカ・コーラ");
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
    fn japanese_v1_keeps_the_same_terms_at_natural_batch_boundaries() {
        let mut analyzer = japanese_v1();
        for delimiter in ['。', '、'] {
            let text = format!("東京{delimiter}ノンフィクション");
            let padded = format!("{}{text}", " ".repeat(BATCH_TARGET_BYTES));
            for input in [&text, &padded] {
                assert_eq!(analyzer.debug_tokenize(input), "東京/ノン/フィクション");
            }
        }
    }

    #[test]
    fn japanese_v1_keeps_katakana_words_across_the_soft_target() {
        let mut analyzer = japanese_v1();
        let word = "カタカナ";
        let input = word.repeat(64);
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
    fn japanese_v1_ends_a_batch_at_a_delimiter_on_the_target() {
        for delimiter in ['。', '、', '\n', '\t'] {
            let padding = BATCH_TARGET_BYTES - "京都。".len() - delimiter.len_utf8();
            let input = format!("京都。{}{delimiter}東京。", "a".repeat(padding));
            assert_eq!(split_batch(&input), input.split_at(BATCH_TARGET_BYTES));
        }
    }

    #[test]
    fn japanese_v1_prefers_an_early_delimiter_to_cutting_a_long_sentence() {
        let first = "東京。大阪、";
        let long = "京都".repeat(MAX_BATCH_BYTES / "京都".len());
        let input = format!("{first}{long}");
        let (batch, rest) = split_batch(&input);
        assert_eq!(batch.len(), first.len());
        assert_eq!(rest, long);
    }

    #[test]
    fn japanese_v1_caps_unbroken_batches_at_utf8_boundaries() {
        let prefix = "a".repeat(MAX_BATCH_BYTES - 1);
        for ch in ['a', 'é', '京', '🗼'] {
            let input = format!("{prefix}{ch}京都。");
            let (batch, rest) = split_batch(&input);
            let expected = if ch.is_ascii() {
                MAX_BATCH_BYTES
            } else {
                prefix.len()
            };
            assert_eq!(batch.len(), expected);
            assert_eq!(rest, &input[expected..]);
        }
    }

    #[test]
    fn japanese_v1_keeps_offsets_and_positions_across_forced_batches() {
        let input = format!(
            "東京{}京都{}大阪",
            " ".repeat(MAX_BATCH_BYTES - "東京".len()),
            " ".repeat(MAX_BATCH_BYTES - "京都".len()),
        );
        let mut tokenizer = JapaneseTokenizer;
        let mut stream = tokenizer.token_stream(&input);
        for (position, word) in ["東京", "京都", "大阪"].into_iter().enumerate() {
            assert!(stream.advance());
            let token = stream.token();
            let start = position * MAX_BATCH_BYTES;
            assert_eq!(stream.batch_offset, start);
            assert_eq!(token.text, word);
            assert_eq!(token.position, position);
            assert_eq!(token.offset_from, start);
            assert_eq!(token.offset_to, start + word.len());
        }
        assert!(!stream.advance());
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
        // Spaces are not sentence breaks. The forced cut separates 京 and 都.
        let split_word = format!("{}京都", " ".repeat(32 * 1024 - "京".len()));
        for (input, expected) in [
            ("東京\u{3000}、京都", [("東京", 0, 6), ("京都", 12, 18)]),
            ("（株）東京", [("株", 3, 6), ("東京", 9, 15)]),
            ("،العربية،،لغة؟", [("العربية", 2, 16), ("لغة", 20, 26)]),
            (
                split_word.as_str(),
                [("京", 32_765, 32_768), ("都", 32_768, 32_771)],
            ),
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
