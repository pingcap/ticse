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

fn with_checksum(mut data: Vec<u8>, header: u8) -> Vec<u8> {
    data[1] |= 0x02;
    data.push(header);
    // Traversal validates the trailer layout, not the checksum values.
    data.write_u32_le(0x12345678).unwrap();
    if header & 0x08 != 0 {
        data.write_u32_le(0x87654321).unwrap();
    }
    data
}

#[test]
fn test_for_each_column_rejects_malformed_layouts() {
    let mut unknown_flags = small_row(&[1], &[], &[1], b"a");
    unknown_flags[1] = 0x04;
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

#[test]
fn test_for_each_column_visits_checksummed_rows_without_checksum_bytes() {
    let cases = [
        (
            small_row(&[1, 3], &[2], &[1, 3], b"abc"),
            vec![(1, Some(&b"a"[..])), (2, None), (3, Some(&b"bc"[..]))],
        ),
        (
            big_row(&[1, 300], &[2], &[1, 3], b"abc"),
            vec![(1, Some(&b"a"[..])), (2, None), (300, Some(&b"bc"[..]))],
        ),
        (small_row(&[], &[2], &[], b""), vec![(2, None)]),
        (big_row(&[], &[300], &[], b""), vec![(300, None)]),
        (
            small_row(&[1], &[2], &[0], b""),
            vec![(1, Some(&b""[..])), (2, None)],
        ),
        (small_row(&[], &[], &[], b""), vec![]),
    ];
    for (data, expected) in cases {
        for header in [0, 1, 2, 0x08, 0x09, 0x0a] {
            let data = with_checksum(data.clone(), header);
            let row = RowSlice::from_bytes(&data).unwrap();
            assert_eq!(row.is_big(), data[1] & 0x01 != 0);
            let mut columns = Vec::new();
            row.for_each_column(|id, value| columns.push((id, value)))
                .unwrap();
            assert_eq!(columns, expected);
            for &(id, value) in &expected {
                assert_eq!(row.get(i64::from(id)).unwrap(), value);
            }
            assert_eq!(row.origin(), data);
        }
    }
}

#[test]
fn test_for_each_column_excludes_checksum_from_big_threshold() {
    for value_len in [u16::MAX as usize, u16::MAX as usize + 1] {
        let value = vec![b'x'; value_len];
        let data = if value_len == u16::MAX as usize {
            small_row(&[1], &[], &[u16::MAX], &value)
        } else {
            big_row(&[1], &[], &[value_len as u32], &value)
        };
        let data = with_checksum(data, 1);
        let row = RowSlice::from_bytes(&data).unwrap();
        let mut columns = Vec::new();
        row.for_each_column(|id, value| columns.push((id, value)))
            .unwrap();
        assert_eq!(columns, vec![(1, Some(value.as_slice()))]);
    }
}

#[test]
fn test_for_each_column_rejects_malformed_checksums_before_visiting() {
    let data = small_row(&[1], &[], &[1], b"a");
    let mut malformed = Vec::new();
    for header in [1, 0x09] {
        let row = with_checksum(data.clone(), header);
        for length in data.len()..row.len() {
            malformed.push(row[..length].to_vec());
        }
        let mut extra_byte = row.clone();
        extra_byte.push(0);
        malformed.push(extra_byte);
        let mut missing_flag = row;
        missing_flag[1] = 0;
        malformed.push(missing_flag);
    }
    malformed.push(with_checksum(data, 3));

    for data in malformed {
        let row = RowSlice::from_bytes(&data).unwrap();
        let mut visited = false;
        assert!(row.for_each_column(|_, _| visited = true).is_err());
        assert!(!visited);
    }
}
