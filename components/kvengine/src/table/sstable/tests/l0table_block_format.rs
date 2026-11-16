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
use crate::{EXTRA_CF, LOCK_CF, table::file::InMemFile};

#[test]
fn test_l0_builder_writes_and_reads_selected_cf_formats() {
    for (file_id, write_format) in [
        (1, BlockFormat::BlockV1),
        (2, BlockFormat::SplitColumnsBlock),
    ] {
        let mut builder = L0Builder::new_with_format(
            write_format,
            file_id,
            1024,
            1.into(),
            ChecksumType::Crc32c,
            None,
        );
        for (cf, key, value) in [
            (WRITE_CF, &b"write"[..], &b"write-value"[..]),
            (LOCK_CF, &b"lock"[..], &b"lock-value"[..]),
            (EXTRA_CF, &b"extra"[..], &b"extra-value"[..]),
        ] {
            builder
                .add(
                    cf,
                    InnerKey::from_inner_buf(key),
                    &Value::new_with_version(value, 1),
                    None,
                )
                .unwrap();
        }

        let (_, bytes) = builder.finish().unwrap();
        let table = L0Table::new(
            Arc::new(InMemFile::new(file_id, bytes)),
            BlockCache::None,
            false,
            EncryptionState::Disabled,
        )
        .unwrap()
        .unwrap();

        for (cf, key, expected_value, expected_format) in [
            (WRITE_CF, &b"write"[..], &b"write-value"[..], write_format),
            (
                LOCK_CF,
                &b"lock"[..],
                &b"lock-value"[..],
                BlockFormat::BlockV1,
            ),
            (
                EXTRA_CF,
                &b"extra"[..],
                &b"extra-value"[..],
                BlockFormat::BlockV1,
            ),
        ] {
            let sst = table.get_cf(cf).as_ref().unwrap();
            assert_eq!(sst.data_block_format(), expected_format);
            let mut owner = Vec::new();
            let value = sst.get(
                InnerKey::from_inner_buf(key),
                u64::MAX,
                farmhash::fingerprint64(key),
                &mut owner,
                0,
            );
            assert_eq!(value.get_value(), expected_value);
        }
    }
}
