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

use anyhow::Result;

mod inplace;
mod l0;
mod l0_merge;
mod l2;
mod merge_utils;

pub use inplace::*;
pub use l0::*;
pub use l0_merge::*;
pub use l2::*;

#[cfg(test)]
mod inplace_test;
#[cfg(test)]
mod l0_merge_test;
#[cfg(test)]
mod l0_test;
#[cfg(test)]
mod l2_test;

/// Generate a logical partition key for FTS indexes
///
/// Format:
///  (table_id, index_id)           - for simple indexes
///  (table_id, index_id, user_key) - for partitioned indexes
///
/// Currently there is no partitioned indexes yet. It is reserved for future
/// impl.
pub fn lp_key(table_id: i64, index_id: i64) -> [u8; 16] {
    use codec::number::NumberCodec;
    let mut key = [0u8; 16];
    // Let's always encode in memory comparable format,
    // so that it will be easier when building ordered logical partitions.
    NumberCodec::encode_i64(&mut key[..8], table_id);
    NumberCodec::encode_i64(&mut key[8..], index_id);
    key
}

#[allow(async_fn_in_trait)]
pub trait FtsDedSnapVersionAllocator {
    // Allocate a new version for FTS dedicated files, this must be monotically
    // increasing.
    async fn alloc_snap_version(&mut self) -> Result<u64>;
}
