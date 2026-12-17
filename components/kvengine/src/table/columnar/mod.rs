// Copyright 2024 PingCAP, Inc.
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

/// Project a half-open row-key range onto integer handles. Both endpoints need
/// the first handle whose encoded row key is at or beyond the byte boundary.
pub(crate) fn decode_int_handle_range(low: &[u8], high: &[u8]) -> (i64, Option<i64>) {
    let Some(start) = int_handle_bound(low, Some(i64::MIN)) else {
        // A lower bound past the last integer row describes an empty range.
        return (i64::MAX, Some(i64::MAX));
    };
    (start, int_handle_bound(high, None))
}

fn int_handle_bound(key: &[u8], unbounded: Option<i64>) -> Option<i64> {
    use tidb_query_datatype::codec::table::{PREFIX_LEN, RECORD_ROW_KEY_LEN, decode_int_handle};

    if key.len() <= PREFIX_LEN {
        return unbounded;
    }
    // A split can fall inside the encoded handle. Zero padding gives the
    // smallest complete handle with that prefix in memcomparable order.
    if key.len() < RECORD_ROW_KEY_LEN {
        let mut padded = [0; RECORD_ROW_KEY_LEN];
        padded[..key.len()].copy_from_slice(key);
        return decode_int_handle(&padded).ok().or(unbounded);
    }
    let Ok(handle) = decode_int_handle(key) else {
        return unbounded;
    };
    // Any suffix, including the zero appended by TiDB Key.Next(), sorts
    // strictly after the row. None represents a boundary past i64::MAX.
    if key.len() > RECORD_ROW_KEY_LEN {
        handle.checked_add(1)
    } else {
        Some(handle)
    }
}

#[cfg(test)]
mod decode_tests {
    use tidb_query_datatype::codec::table::encode_row_key;

    use super::decode_int_handle_range;

    #[test]
    fn test_int_handle_bounds_match_encoded_row_order() {
        let handles = [
            i64::MIN,
            -2,
            -1,
            0,
            10,
            11,
            255,
            256,
            i64::MAX - 1,
            i64::MAX,
        ];
        for h in handles {
            let mut key = encode_row_key(33, h);
            let len = key.len();
            key.extend_from_slice(&[0, 1]);
            // Split inside the handle, exactly at the row, and after the row.
            for boundary in [&key[..len - 1], &key[..len], &key[..len + 1], &key[..]] {
                let (_, left_end) = decode_int_handle_range(&[], boundary);
                let (right_start, right_end) = decode_int_handle_range(boundary, &[]);
                for row in handles {
                    let on_left = encode_row_key(33, row).as_slice() < boundary;
                    assert_eq!(left_end.is_none_or(|end| row < end), on_left);
                    let on_right = row >= right_start && right_end.is_none_or(|end| row < end);
                    assert_eq!(on_right, !on_left);
                }
            }
        }
    }
}
