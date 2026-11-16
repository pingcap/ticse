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

//! Production iterator regressions for deterministic local-file failures.
//! Request/routing coverage lives in
//! `tests/cloud_engine_failpoints/cases/test_request_retry.rs`.
use std::{fs, path::Path, sync::Arc};

use cloud_encryption::EncryptionState;

use super::*;
use crate::table::{
    ChecksumType, NO_COMPRESSION,
    file::{FdCache, LocalFile},
    sstable::{BlockCache, Builder},
};

fn data(id: u64) -> Vec<u8> {
    let mut builder = Builder::new(id, 512, NO_COMPRESSION, 0, ChecksumType::Crc32c, None);
    for i in 0..300 {
        let key = format!("key{i:04}");
        for ts in [if i % 2 == 0 { 15 } else { 30 }, 10] {
            let encoded = Value::encode_buf(0, &[0], ts, format!("value{i:04}@{ts}").as_bytes());
            builder
                .add(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    &Value::decode(&encoded),
                    None,
                )
                .unwrap();
        }
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    bytes
}

fn open(id: u64, path: &Path, cache: &FdCache) -> SsTable {
    let file =
        LocalFile::open_ext(id, path.to_path_buf(), None, Some(cache.clone()), false).unwrap();
    SsTable::new(Arc::new(file), BlockCache::None, EncryptionState::Disabled).unwrap()
}

#[test]
fn test_fallible_sst_preserves_checksum_errors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("corrupt.sst");
    let mut bytes = data(9003);
    fs::write(&path, &bytes).unwrap();
    let fd = FdCache::new(8);
    let table = open(9003, &path, &fd);
    bytes[table.index_offset() as usize] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        TableIterator::try_new(table, false, false),
        Err(table::Error::InvalidChecksum(_))
    ));
}

#[test]
fn test_fallible_sst_cached_fd_survives_unlink_until_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cached-fd.sst");
    fs::write(&path, data(9006)).unwrap();
    let fd = FdCache::new(8);
    let table = open(9006, &path, &fd);
    let mut iter = TableIterator::try_new(table.clone(), false, false).unwrap();
    fs::remove_file(path).unwrap();
    iter.rewind();
    let mut rows = 0;
    while iter.valid() {
        rows += 1;
        iter.next();
    }
    iter.status().unwrap();
    assert_eq!(rows, 300);
    fd.remove(9006);
    assert!(matches!(
        TableIterator::try_new(table, false, false),
        Err(table::Error::LocalFileMissing(9006))
    ));
}

#[maybe_async::test]
async fn test_fallible_sst_reports_missing_blocks_and_keeps_failure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scan.sst");
    fs::write(&path, data(9100)).unwrap();
    let fd = FdCache::new(4);
    let table = open(9100, &path, &fd);
    let mut iter = TableIterator::try_new(table, false, false).unwrap();
    iter.rewind().await;
    assert!(iter.valid());
    fs::remove_file(&path).unwrap();
    fd.remove(9100);
    let mut rows = 0;
    while iter.valid() {
        rows += 1;
        iter.next().await;
    }
    assert!(rows > 0 && rows < 300);
    assert!(matches!(
        iter.status(),
        Err(table::Error::LocalFileMissing(9100))
    ));
    iter.rewind().await;
    iter.seek(InnerKey::from_inner_buf(b"key0299")).await;
    assert!(!iter.valid());
    assert!(matches!(
        iter.status(),
        Err(table::Error::LocalFileMissing(9100))
    ));
}

#[maybe_async::test]
async fn test_fallible_sst_old_index_error_is_sticky() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sst");
    fs::write(&path, data(9101)).unwrap();
    let fd = FdCache::new(4);
    let mut iter = TableIterator::try_new(open(9101, &path, &fd), true, false).unwrap();
    iter.rewind().await;
    assert!(iter.valid());
    fs::remove_file(&path).unwrap();
    fd.remove(9101);
    let advanced = iter.next_version().await;
    assert!(!advanced);
    assert!(matches!(
        iter.status(),
        Err(table::Error::LocalFileMissing(9101))
    ));
    iter.next().await;
    assert!(iter.status().is_err());
}

fn second_table(id: u64, dir: &Path, fd: &FdCache) -> SsTable {
    let mut builder = Builder::new(id, 512, NO_COMPRESSION, 0, ChecksumType::Crc32c, None);
    let encoded = Value::encode_buf(0, &[0], 10, b"last");
    builder
        .add(
            InnerKey::from_inner_buf(b"zzzz"),
            &Value::decode(&encoded),
            None,
        )
        .unwrap();
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    let path = dir.join("second.sst");
    fs::write(&path, bytes).unwrap();
    open(id, &path, fd)
}

#[maybe_async::test]
async fn test_fallible_concat_never_skips_a_failed_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("first.sst");
    fs::write(&path, data(9102)).unwrap();
    let fd = FdCache::new(4);
    let first = open(9102, &path, &fd);
    let second = second_table(9103, dir.path(), &fd);
    let mut iter = crate::concat_iterator::ConcatIterator::new_fallible(
        crate::LevelHandler::new(1, vec![first, second]),
        false,
        false,
    );
    iter.rewind().await;
    fs::remove_file(&path).unwrap();
    fd.remove(9102);
    while iter.valid() {
        assert_ne!(&*iter.key(), b"zzzz");
        iter.next().await;
    }
    assert!(iter.status().is_err());
    iter.seek(InnerKey::from_inner_buf(b"zzzz")).await;
    assert!(iter.status().is_err());
    assert!(!iter.valid());
}

#[maybe_async::test]
async fn test_fallible_merge_retains_errors_from_exhausted_children() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("first.sst");
    fs::write(&path, data(9104)).unwrap();
    let fd = FdCache::new(4);
    let first = TableIterator::try_new(open(9104, &path, &fd), false, false).unwrap();
    let second = TableIterator::try_new(second_table(9105, dir.path(), &fd), false, false).unwrap();
    let mut iter = crate::table::AsyncMergeIterator::new(
        vec![Box::new(first), Box::new(second)],
        false,
        false,
    );
    iter.rewind().await;
    fs::remove_file(&path).unwrap();
    fd.remove(9104);
    while iter.valid() {
        assert_ne!(&*iter.key(), b"zzzz");
        iter.next().await;
    }
    assert!(matches!(
        iter.status(),
        Err(table::Error::LocalFileMissing(9104))
    ));
    iter.rewind().await;
    assert!(iter.status().is_err());
}

#[maybe_async::test]
async fn test_fallible_heap_merge_keeps_historical_read_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sst");
    fs::write(&path, data(9110)).unwrap();
    let fd = FdCache::new(4);
    let first = open(9110, &path, &fd);
    let second = second_table(9111, dir.path(), &fd);
    let mut iter = crate::table::AsyncMergeIterator::new(
        vec![
            Box::new(TableIterator::try_new(first, false, false).unwrap()),
            Box::new(TableIterator::try_new(second, false, false).unwrap()),
        ],
        false,
        true,
    );
    iter.rewind().await;
    assert!(iter.valid());
    fs::remove_file(path).unwrap();
    fd.remove(9110);
    let advanced = iter.next_version().await;
    assert!(!advanced);
    assert!(!iter.valid());
    assert!(matches!(
        iter.status(),
        Err(table::Error::LocalFileMissing(9110))
    ));
    iter.next().await;
    assert!(iter.status().is_err());
}

#[test]
fn test_fallible_binary_merge_keeps_historical_read_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sst");
    fs::write(&path, data(9112)).unwrap();
    let fd = FdCache::new(4);
    let first = open(9112, &path, &fd);
    let second = second_table(9113, dir.path(), &fd);
    let mut iter = crate::table::new_merge_iterator(
        vec![
            Box::new(TableIterator::try_new(first, false, false).unwrap()),
            Box::new(TableIterator::try_new(second, false, false).unwrap()),
        ],
        false,
    );
    iter.rewind();
    assert!(iter.valid());
    fs::remove_file(path).unwrap();
    fd.remove(9112);
    assert!(!iter.next_version());
    assert!(!iter.valid());
    assert!(matches!(
        iter.status(),
        Err(table::Error::LocalFileMissing(9112))
    ));
    iter.next();
    assert!(iter.status().is_err());
}
