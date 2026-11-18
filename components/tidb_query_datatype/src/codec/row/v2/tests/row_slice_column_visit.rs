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

use codec::prelude::NumberEncoder;

use super::RowSlice;

fn small_row(non_null_ids: &[u8], null_ids: &[u8], offsets: &[u16], values: &[u8]) -> Vec<u8> {
    let mut data = vec![super::super::CODEC_VERSION, 0];
    data.write_u16_le(non_null_ids.len() as u16).unwrap();
    data.write_u16_le(null_ids.len() as u16).unwrap();
    data.extend_from_slice(non_null_ids);
    data.extend_from_slice(null_ids);
    for offset in offsets {
        data.write_u16_le(*offset).unwrap();
    }
    data.extend_from_slice(values);
    data
}

fn big_row(non_null_ids: &[u32], null_ids: &[u32], offsets: &[u32], values: &[u8]) -> Vec<u8> {
    let mut data = vec![super::super::CODEC_VERSION, 1];
    data.write_u16_le(non_null_ids.len() as u16).unwrap();
    data.write_u16_le(null_ids.len() as u16).unwrap();
    for id in non_null_ids {
        data.write_u32_le(*id).unwrap();
    }
    for id in null_ids {
        data.write_u32_le(*id).unwrap();
    }
    for offset in offsets {
        data.write_u32_le(*offset).unwrap();
    }
    data.extend_from_slice(values);
    data
}

#[test]
fn test_for_each_column_rejects_malformed_layouts() {
    let mut unknown_flags = small_row(&[1], &[], &[1], b"a");
    unknown_flags[1] = 2;
    let cases = [
        unknown_flags,
        small_row(&[0], &[], &[1], b"a"),
        small_row(&[2, 1], &[], &[1, 2], b"ab"),
        small_row(&[1, 1], &[], &[1, 2], b"ab"),
        small_row(&[1], &[1], &[1], b"a"),
        small_row(&[1, 2], &[], &[2, 1], b"ab"),
        small_row(&[1], &[], &[2], b"a"),
        small_row(&[1], &[], &[1], b"ab"),
        big_row(&[1], &[], &[1], b"a"),
    ];

    for data in cases {
        let row = RowSlice::from_bytes(&data).unwrap();
        let mut visited = false;
        assert!(
            row.for_each_column(|_, _| visited = true).is_err(),
            "{:?}",
            data
        );
        assert!(!visited, "{:?}", data);
    }
}

#[test]
fn test_for_each_column_visits_columns_in_id_order() {
    let data = small_row(&[1, 3], &[2], &[1, 3], b"abc");
    let row = RowSlice::from_bytes(&data).unwrap();
    let mut columns = Vec::<(u32, Option<&[u8]>)>::new();
    row.for_each_column(|id, value| columns.push((id, value)))
        .unwrap();
    assert_eq!(
        columns,
        vec![(1, Some(&b"a"[..])), (2, None), (3, Some(&b"bc"[..]))]
    );
}

#[test]
fn test_for_each_column_visits_big_columns_in_id_order() {
    let data = big_row(&[1, 3, 356, 64123], &[33], &[2, 3, 4, 5], b"abcde");
    let row = RowSlice::from_bytes(&data).unwrap();
    let mut columns = Vec::new();
    row.for_each_column(|id, value| columns.push((id, value)))
        .unwrap();

    assert_eq!(
        columns,
        vec![
            (1, Some(&b"ab"[..])),
            (3, Some(&b"c"[..])),
            (33, None),
            (356, Some(&b"d"[..])),
            (64123, Some(&b"e"[..])),
        ]
    );
}
