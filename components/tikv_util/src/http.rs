// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use http::header;

pub const CONTENT_TYPE_PROTOBUF: &str = "application/protobuf";

pub fn is_accept_protobuf(headers: &http::HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .any(|v| v == CONTENT_TYPE_PROTOBUF)
}

pub fn is_content_type_protobuf(headers: &http::HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .is_some_and(|x| x == CONTENT_TYPE_PROTOBUF)
}
