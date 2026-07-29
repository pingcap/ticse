// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use sqlparser::tokenizer::{Token, TokenWithSpan};

pub(crate) mod check;
pub(crate) mod ddl;
pub(crate) mod insert;
pub(crate) mod run;
pub(crate) mod schema;

/// Normalizes MySQL identifiers before structured AST binding.
///
/// String and numeric literals remain byte-for-byte unchanged. TPCC's fixed
/// identifiers are ASCII, so case and optional backticks carry no semantic
/// distinction in the private inventory.
pub(super) fn normalize_identifier_tokens(tokens: &mut [TokenWithSpan]) {
    for token in tokens {
        let Token::Word(word) = &mut token.token else {
            continue;
        };
        word.value.make_ascii_lowercase();
        if word.quote_style == Some('`') {
            word.quote_style = None;
        }
    }
}
