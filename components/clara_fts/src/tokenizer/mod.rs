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
use tantivy::tokenizer::{RawTokenizer, TextAnalyzer, TokenizerManager};

mod multilingual_v1;
mod ngram_v1;
mod path_hierarchy_v1;
mod standard_v1;

pub use multilingual_v1::*;
pub use ngram_v1::*;
pub use path_hierarchy_v1::*;
pub use standard_v1::*;

lazy_static! {
    /// Shared for both indexed search and on-demand search.
    pub static ref TOKENIZERS: TokenizerManager = all_tokenizers();
}

fn all_tokenizers() -> TokenizerManager {
    let manager = TokenizerManager::new();
    // Tantivy initializes one analyzer slot per schema field and requests its
    // fallback `default` tokenizer even for numeric/bytes fields.
    manager.register("default", TextAnalyzer::from(RawTokenizer::default()));
    // EXACT_VALUE_V1 is deliberately not registered. It is a typed physical
    // value encoding rather than a tokenizer, so it can never be bound to a
    // text field and legacy text queries naming it must fail closed.
    manager.register("STANDARD_V1", standard_v1());
    manager.register("MULTILINGUAL_V1", multilingual_v1());
    manager
}

/// Creates the base manager for one physical index.
///
/// Writers extend this manager with field-specific analyzers such as path
/// hierarchy tokenizers. Keeping the manager per index allows configurable
/// analyzer parameters without global tokenizer-name collisions.
pub(crate) fn index_tokenizers() -> TokenizerManager {
    let manager = all_tokenizers();
    // Tantivy's SegmentWriter creates a field-id-aligned analyzer slot for
    // every schema field. Native fields have no text indexing options, so it
    // looks up the fallback `default`; that slot is never used to encode their
    // terms.
    manager.register("default", TextAnalyzer::from(RawTokenizer::default()));
    manager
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
