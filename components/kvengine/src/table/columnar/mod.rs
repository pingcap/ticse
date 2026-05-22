// Copyright 2024 PingCAP, Inc.

mod builder;
mod cache;
mod columnar;
mod columnar_meta_cache;
pub mod filter;
mod reader;

pub use builder::*;
pub use cache::*;
pub use columnar::*;
pub use columnar_meta_cache::*;
pub use reader::*;

/// Columnar readers treat int-handle range ends as exclusive.
///
/// Some callers use `encode_row_key(table_id, i64::MAX)` as the logical
/// table-end marker for int-handle scans. Keeping `i64::MAX` as an exclusive
/// upper bound would incorrectly drop the real `INT64_MAX` row, so normalize it
/// to an unbounded end.
pub(crate) fn normalize_exclusive_end_int_handle(end_handle: i64) -> Option<i64> {
    if end_handle == i64::MAX {
        None
    } else {
        Some(end_handle)
    }
}
