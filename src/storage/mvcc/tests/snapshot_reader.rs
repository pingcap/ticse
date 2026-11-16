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

//! Regression tests for the production reader over the BTreeEngine adapter.

use engine_traits::ALL_CFS;
use kvproto::kvrpcpb::{ApiVersion, Context};
use tikv_kv::BTreeEngine;
use txn_types::{Key, OldValue, SHORT_VALUE_MAX_LEN, TimeStamp, Write, WriteType};

use super::fixture;
use crate::storage::{Engine, mvcc::SnapshotReader};

#[test]
fn test_snapshot_reader_separates_data_versions_and_transaction_records() {
    let cases: &[(ApiVersion, &[u8])] = &[
        (ApiVersion::V1, b""),
        (ApiVersion::V1, b"a\0"),
        (ApiVersion::V1, b"12345678"),
        (ApiVersion::V2, b"x\0\0\x01row\0"),
    ];
    for &(api_version, raw_key) in cases {
        let mut engine = BTreeEngine::new_with_api_version(ALL_CFS, api_version);
        let key = Key::from_raw(raw_key);
        let old_value = vec![b'a'; SHORT_VALUE_MAX_LEN];
        let new_value = b"new".to_vec();
        engine
            .write(
                &Context::default(),
                vec![
                    fixture::put_write(
                        raw_key,
                        20,
                        Write::new(WriteType::Put, 10.into(), Some(old_value.clone())),
                    ),
                    fixture::put_write(raw_key, 25, Write::new_rollback(25.into(), false)),
                    fixture::put_write(raw_key, 35, Write::new(WriteType::Lock, 26.into(), None)),
                    fixture::put_write(raw_key, 40, Write::new(WriteType::Delete, 30.into(), None)),
                    fixture::put_write(
                        raw_key,
                        60,
                        Write::new(WriteType::Put, 50.into(), Some(new_value.clone())),
                    ),
                ]
                .into(),
            )
            .unwrap();

        // Reads select committed data versions, skipping rollback and lock records.
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = SnapshotReader::new(TimeStamp::max(), snapshot, true);
        for (read_ts, expected) in [
            (19, None),
            (20, Some(old_value.clone())),
            (25, Some(old_value.clone())),
            (35, Some(old_value.clone())),
            (40, None),
            (59, None),
            (60, Some(new_value)),
        ] {
            assert_eq!(
                reader.get(&key, read_ts.into()).unwrap(),
                expected,
                "API {:?}, key {:?}, read ts {}",
                api_version,
                raw_key,
                read_ts
            );
        }
        let (commit_ts, write) = reader.seek_write(&key, 35.into()).unwrap().unwrap();
        assert_eq!(commit_ts, 20.into());
        assert_eq!(
            write,
            Write::new(WriteType::Put, 10.into(), Some(old_value.clone()))
        );
        assert_eq!(
            reader
                .get_old_value(&key, 35.into(), true, Some(write))
                .unwrap(),
            OldValue::value(old_value.clone())
        );
        assert_eq!(
            reader.get_old_value(&key, 35.into(), false, None).unwrap(),
            OldValue::value(old_value)
        );
        assert_eq!(
            reader.get_old_value(&key, 40.into(), false, None).unwrap(),
            OldValue::None
        );

        // Transaction status still includes records that do not change the value.
        for (start_ts, expected) in [
            (10, Some((20.into(), WriteType::Put))),
            (25, Some((25.into(), WriteType::Rollback))),
            (26, Some((35.into(), WriteType::Lock))),
            (30, Some((40.into(), WriteType::Delete))),
            (50, Some((60.into(), WriteType::Put))),
            (45, None),
        ] {
            reader.start_ts = start_ts.into();
            assert_eq!(reader.get_txn_commit_record(&key).unwrap().info(), expected);
        }
        assert_eq!(
            reader.seek_ts(10.into()).unwrap(),
            Some(key),
            "API {:?}",
            api_version
        );
    }
}

#[test]
fn test_snapshot_reader_keeps_old_snapshot_after_deleting_one_version() {
    let mut engine = BTreeEngine::default();
    let raw_key = b"key\0";
    let key = Key::from_raw(raw_key);
    engine
        .write(
            &Context::default(),
            vec![
                fixture::put_write(
                    raw_key,
                    20,
                    Write::new(WriteType::Put, 10.into(), Some(b"old".to_vec())),
                ),
                fixture::put_write(
                    raw_key,
                    40,
                    Write::new(WriteType::Put, 30.into(), Some(b"new".to_vec())),
                ),
            ]
            .into(),
        )
        .unwrap();
    let old_snapshot = engine.snapshot(Default::default()).unwrap();

    // Delete one exact version before either snapshot's lazy projection is built.
    engine
        .write(
            &Context::default(),
            vec![fixture::delete_write(raw_key, 40)].into(),
        )
        .unwrap();
    let new_snapshot = engine.snapshot(Default::default()).unwrap();
    fixture::assert_has_write(&old_snapshot, raw_key, 40);
    fixture::assert_has_write(&new_snapshot, raw_key, 20);
    let mut old_reader = SnapshotReader::new(50.into(), old_snapshot, true);
    let mut new_reader = SnapshotReader::new(50.into(), new_snapshot, true);
    assert_eq!(
        old_reader.get(&key, 50.into()).unwrap(),
        Some(b"new".to_vec())
    );
    assert_eq!(
        new_reader.get(&key, 50.into()).unwrap(),
        Some(b"old".to_vec())
    );
    assert_eq!(
        old_reader.get(&key, 25.into()).unwrap(),
        Some(b"old".to_vec())
    );
    assert_eq!(
        new_reader.seek_write(&key, 50.into()).unwrap().unwrap().0,
        20.into()
    );
}
