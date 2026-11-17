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

//! Adapts logical MVCC test records to the existing engine interfaces.
//!
//! Keys are raw outer keys, including any keyspace prefix. Timestamps are
//! passed separately for both writes and exact snapshot lookups.
//! Records can be inserted independently without executing a transaction.

use engine_traits::CF_WRITE;
use txn_types::{Key, TimeStamp, Write};

use crate::storage::kv::{BTreeEngineSnapshot, Modify};

/// Builds a write-CF record at its commit timestamp, preserving all metadata.
pub fn put_write(key: &[u8], commit_ts: impl Into<TimeStamp>, write: Write) -> Modify {
    Modify::PutVersion(
        CF_WRITE,
        Key::from_raw(key),
        commit_ts.into(),
        write.as_ref().to_bytes(),
    )
}

/// Deletes only the write-CF record at the supplied commit timestamp.
pub fn delete_write(key: &[u8], commit_ts: impl Into<TimeStamp>) -> Modify {
    Modify::DeleteVersion(CF_WRITE, Key::from_raw(key), commit_ts.into())
}

/// Checks that a modification puts a write record for this key and version.
#[track_caller]
pub fn assert_put_write(modify: &Modify, key: &[u8], commit_ts: impl Into<TimeStamp>) {
    let Modify::PutVersion(cf, actual_key, actual_ts, _) = modify else {
        panic!("expected a write-CF put, got {:?}", modify);
    };
    assert_eq!(*cf, CF_WRITE);
    assert_eq!(*actual_key, Key::from_raw(key));
    assert_eq!(*actual_ts, commit_ts.into());
}

/// Checks that the snapshot contains the exact write-CF version.
#[track_caller]
pub fn assert_has_write(
    snapshot: &BTreeEngineSnapshot,
    key: &[u8],
    commit_ts: impl Into<TimeStamp>,
) {
    assert!(
        snapshot
            .get_version(CF_WRITE, &Key::from_raw(key), commit_ts.into())
            .is_some()
    );
}
