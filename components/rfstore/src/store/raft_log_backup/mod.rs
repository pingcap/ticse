// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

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
