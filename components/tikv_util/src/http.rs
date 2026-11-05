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

use http::header;

pub const CONTENT_TYPE_PROTOBUF: &str = "application/protobuf";

pub trait HeaderExt {
    fn is_accept_protobuf(&self) -> bool;
    fn is_content_type_protobuf(&self) -> bool;
}

impl HeaderExt for http::HeaderMap {
    fn is_accept_protobuf(&self) -> bool {
        self.get_all(header::ACCEPT)
            .iter()
            .any(|v| v == CONTENT_TYPE_PROTOBUF)
    }

    fn is_content_type_protobuf(&self) -> bool {
        self.get(header::CONTENT_TYPE)
            .is_some_and(|x| x == CONTENT_TYPE_PROTOBUF)
    }
}

#[macro_export]
macro_rules! http_response {
    ($code:expr, $body:expr) => {
        Ok(hyper::Response::builder()
            .status($code)
            .body(hyper::Body::from($body))
            .unwrap())
    };
}
