// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.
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

use super::*;

#[test]
fn block_v1_body_matches_historical_bytes() {
    let first = Value::encode_buf(0, b"m", 9, b"v1");
    let mut builder = BlockV1Builder::new();
    builder.add_entry(b"prefix-a", Value::decode(&first), None);
    builder.patch_last_old_version(7);
    builder.add_entry(b"prefix-b", Value::new_tombstone(8), None);

    let mut body = Vec::new();
    builder.finish_into(&mut body);

    // The leading four-byte format ID is part of the historical Block V1
    // body. Keep this fixture byte-for-byte stable across builder refactors.
    assert_eq!(
        body,
        [
            1, 0, 0, 0, // BLOCK_V1_FORMAT_ID.
            2, 0, 0, 0, // Entry count.
            0, 0, 0, 0, 24, 0, 0, 0, // Entry offsets.
            7, 0, b'p', b'r', b'e', b'f', b'i', b'x', b'-', // Common prefix.
            1, 0, b'a', 2, // First key suffix and metadata.
            9, 0, 0, 0, 0, 0, 0, 0, // Version.
            7, 0, 0, 0, 0, 0, 0, 0, // First old version.
            1, b'm', b'v', b'1', // User metadata and value.
            1, 0, b'b', 1, // Second key suffix and tombstone metadata.
            8, 0, 0, 0, 0, 0, 0, 0, // Version.
            0, // Empty user metadata and value.
        ]
    );
}
