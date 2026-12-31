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

//! Backups assembled from independent Raft-group snapshots and committed logs.

use api_version::ApiV2;
use tikv_util::codec::bytes::encode_bytes_maybe_empty;
use txn_types::Key;

pub mod exporting;
pub mod format;
pub mod policy;
pub mod replay;

#[cfg(any(test, feature = "testexport"))]
pub mod testing;

/// Returns encoded Region boundaries, preserving PD's unbounded sentinel.
pub fn keyspace_region_range(keyspace_id: u32) -> (Key, Key) {
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    (
        Key::from_encoded(encode_bytes_maybe_empty(&start)),
        Key::from_encoded(encode_bytes_maybe_empty(&end)),
    )
}
