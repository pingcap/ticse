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

lazy_static! {
    /// Shared for both indexed search and on-demand search.
    pub static ref TOKENIZERS: TokenizerManager = all_tokenizers();
    /// Query parser tokenizers with English stop-word filtering applied.
    pub static ref QUERY_TOKENIZERS: TokenizerManager = all_query_tokenizers();
    static ref QUERY_STOP_WORD_FILTER: StopWordFilter = StopWordFilter::new(Language::English)
        .expect("english stop words should be available");
}

fn all_tokenizers() -> TokenizerManager {
    let manager = TokenizerManager::new();
    manager.register("STANDARD_V1", standard_v1());
    manager.register("MULTILINGUAL_V1", multilingual_v1());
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
    .filter(QUERY_STOP_WORD_FILTER.clone())
    .build()
}

fn all_query_tokenizers() -> TokenizerManager {
    let manager = TokenizerManager::new();
    manager.register("STANDARD_V1", with_query_stop_words(standard_v1()));
    manager.register("MULTILINGUAL_V1", with_query_stop_words(multilingual_v1()));
    manager
}

pub fn supports_tokenizer(tokenizer_name: &str) -> bool {
    TOKENIZERS.get(tokenizer_name).is_some()
}

#[cfg(test)]
pub mod tests {
    use tantivy::tokenizer::TokenStream;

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
}
