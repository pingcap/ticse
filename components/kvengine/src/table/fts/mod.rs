// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

mod cache;
mod compact;
mod dedicated_file;
mod index_merger;
mod iter;
mod layer;
mod packed_file;

#[cfg(any(test, feature = "testexport"))]
#[cfg_attr(feature = "testexport", allow(unused))]
pub mod test_util;

pub use cache::*;
pub use compact::*;
pub use dedicated_file::*;
pub use index_merger::*;
pub use iter::*;
pub use layer::*;
pub use packed_file::*;

/// Iterator trait for iterating over sorted primary keys from PackedFile
pub trait SortedPkIterator {
    /// Returns the next (pk_bytes, version, is_deleted) tuple.
    /// For int PKs, pk_bytes contains the encoded i64.
    /// For common PKs, pk_bytes contains the actual PK bytes.
    /// Returns None when iteration is complete.
    fn next(&mut self) -> Option<(&[u8], u64, u8)>;
}

/// Async iterator trait for iterating over sorted primary keys
pub trait AsyncSortedPkIterator {
    /// Returns the next (pk_bytes, version, is_deleted) tuple.
    /// For int PKs, pk_bytes contains the encoded i64.
    /// For common PKs, pk_bytes contains the actual PK bytes.
    /// Returns None when iteration is complete.
    fn next(
        &mut self,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<(&[u8], u64, u8)>>> + Send;
}
