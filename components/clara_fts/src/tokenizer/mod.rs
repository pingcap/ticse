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

use lazy_static::lazy_static;

mod multilingual_v1;
mod standard_v1;

pub use multilingual_v1::*;
pub use standard_v1::*;
use tantivy::tokenizer::{
    BoxTokenStream, Language, StopWordFilter, TextAnalyzer, Tokenizer, TokenizerManager,
};

type TokenizerFactory = fn() -> TextAnalyzer;

#[derive(Clone, Copy)]
struct TokenizerRegistration {
    name: &'static str,
    factory: TokenizerFactory,
}

const TOKENIZER_REGISTRATIONS: &[TokenizerRegistration] = &[
    TokenizerRegistration {
        name: "STANDARD_V1",
        factory: standard_v1,
    },
    TokenizerRegistration {
        name: "MULTILINGUAL_V1",
        factory: multilingual_v1,
    },
];

lazy_static! {
    /// Shared for both indexed search and on-demand search.
    pub static ref TOKENIZERS: TokenizerManager = all_tokenizers();
    /// Query parser tokenizers with English stop-word filtering applied.
    pub static ref QUERY_TOKENIZERS: TokenizerManager = all_query_tokenizers();
    static ref QUERY_STOP_WORD_FILTER_ENGLISH: StopWordFilter = StopWordFilter::new(Language::English)
        .expect("english stop words should be available");
}

fn all_tokenizers() -> TokenizerManager {
    let manager = TokenizerManager::new();
    for registration in TOKENIZER_REGISTRATIONS {
        manager.register(registration.name, (registration.factory)());
    }
    manager
}

#[derive(Clone)]
struct AnalyzerAdapter {
    analyzer: TextAnalyzer,
}

impl Tokenizer for AnalyzerAdapter {
    type TokenStream<'a> = BoxTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.analyzer.token_stream(text)
    }
}

fn with_query_stop_words(tokenizer: TextAnalyzer) -> TextAnalyzer {
    TextAnalyzer::builder(AnalyzerAdapter {
        analyzer: tokenizer,
    })
    .filter(QUERY_STOP_WORD_FILTER_ENGLISH.clone())
    .build()
}

fn all_query_tokenizers() -> TokenizerManager {
    let manager = TokenizerManager::new();
    for registration in TOKENIZER_REGISTRATIONS {
        manager.register(
            registration.name,
            with_query_stop_words((registration.factory)()),
        );
    }
    manager
}

pub fn supports_tokenizer(tokenizer_name: &str) -> bool {
    TOKENIZERS.get(tokenizer_name).is_some()
}

#[cfg(test)]
pub mod tests {
    use std::collections::HashSet;

    use tantivy::tokenizer::TokenStream;

    use super::{QUERY_TOKENIZERS, TOKENIZER_REGISTRATIONS, TOKENIZERS};

    /// A helper function to debug tokenize API in tests. It turns "世界你好"
    /// into "世界/你好".
    pub trait DebugTokenize {
        fn debug_tokenize(&mut self, text: &str) -> String;
    }

    impl DebugTokenize for tantivy::tokenizer::TextAnalyzer {
        fn debug_tokenize(&mut self, text: &str) -> String {
            let mut token_stream = self.token_stream(text);
            let mut tokens = Vec::new();
            token_stream.process(&mut |token: &tantivy::tokenizer::Token| {
                tokens.push(token.text.clone());
            });
            tokens.join("/")
        }
    }

    #[test]
    fn test_query_tokenizers_registry_parity() {
        let names: HashSet<&str> = TOKENIZER_REGISTRATIONS
            .iter()
            .map(|registration| registration.name)
            .collect();
        assert_eq!(
            names.len(),
            TOKENIZER_REGISTRATIONS.len(),
            "tokenizer registrations should not contain duplicate names"
        );

        for registration in TOKENIZER_REGISTRATIONS {
            assert!(
                TOKENIZERS.get(registration.name).is_some(),
                "missing tokenizer '{}' in TOKENIZERS",
                registration.name
            );
            assert!(
                QUERY_TOKENIZERS.get(registration.name).is_some(),
                "missing tokenizer '{}' in QUERY_TOKENIZERS",
                registration.name
            );
        }
    }
}
