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

//! Deterministic local-file failure tests. Low-level retry experiments are
//! followed by production iterator tests; request/routing coverage lives in
//! `tests/cloud_engine_failpoints/cases/test_request_retry.rs`.
use std::{collections::BTreeMap, fs, path::Path, sync::Arc};

use cloud_encryption::EncryptionState;

use super::*;
use crate::table::{
    ChecksumType, NO_COMPRESSION,
    file::{FdCache, LocalFile},
    sstable::{BlockCache, Builder},
};

type Rows = BTreeMap<Vec<u8>, (u64, Vec<u8>)>;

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

// Each attempt owns all output; an error discards even successfully read rows.
// Decode latest and historical blocks at the same fixed read timestamp.
fn scan(
    table: &SsTable,
    read_ts: u64,
    mut after_block: impl FnMut(usize, usize),
) -> table::Result<Rows> {
    let index = table.try_load_index(false)?;
    let mut rows = Rows::new();
    let mut buf = Vec::new();
    let mut decrypt = Vec::new();
    for b in 0..index.num_blocks() {
        let block = table.load_block(&index, b, &mut buf, &mut decrypt, false)?;
        collect(block, read_ts, &mut rows);
        after_block(b, rows.len());
    }
    // The test data always has older versions; load its old index fallibly.
    let old_index = table.init_index(
        table.footer().old_index_offset,
        table.footer().old_index_len(),
    )?;
    for b in 0..old_index.num_blocks() {
        let block = table.load_old_block(&old_index, b, &mut buf, &mut decrypt, false)?;
        collect(block, read_ts, &mut rows);
    }
    Ok(rows)
}

fn collect(block: Bytes, ts: u64, rows: &mut Rows) {
    let mut it = BlockIterator::default();
    it.set_block(block);
    it.seek_to_first();
    while it.err.is_none() {
        let mut key = it.get_common_prefix().to_vec();
        key.extend_from_slice(it.get_diff_key());
        let value = Value::new_with_meta_version(
            it.meta,
            it.ver,
            it.user_meta_len,
            it.val_addr.get(it.b.chunk()),
        );
        if it.ver <= ts && rows.get(&key).is_none_or(|(version, _)| *version < it.ver) {
            rows.insert(key, (it.ver, value.get_value().to_vec()));
        }
        it.next();
    }
}

fn retry_once(
    retired: bool,
    mut attempt: impl FnMut() -> table::Result<Rows>,
) -> table::Result<Rows> {
    match attempt() {
        Err(table::Error::LocalFileMissing(_)) if retired => attempt(),
        result => result,
    }
}

#[test]
fn test_retry_evaluation_mid_scan_missing_discards_partial_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sst");
    let replacement = dir.path().join("replacement.sst");
    let bytes = data(9001);
    fs::write(&path, &bytes).unwrap();
    fs::write(&replacement, &bytes).unwrap();
    let fd = FdCache::new(8);
    let old = open(9001, &path, &fd);
    assert!(old.try_load_index(false).unwrap().num_blocks() > 2);
    let mut attempts = 0;
    let result = retry_once(true, || {
        attempts += 1;
        if attempts == 1 {
            scan(&old, 20, |block, buffered| {
                if block == 0 {
                    assert!(buffered > 0);
                    fs::remove_file(&path).unwrap();
                    fd.remove(9001);
                }
            })
        } else {
            scan(&open(9001, &replacement, &FdCache::new(8)), 20, |_, _| {})
        }
    })
    .unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(result.len(), 300);
    for i in 0..300 {
        let expected_ts = if i % 2 == 0 { 15 } else { 10 };
        assert_eq!(
            result[format!("key{i:04}").as_bytes()],
            (
                expected_ts,
                format!("value{i:04}@{expected_ts}").into_bytes()
            )
        );
    }
    // Retrying the same old handle still fails: a fresh read view is required.
    assert!(matches!(
        scan(&old, 20, |_, _| {}),
        Err(table::Error::LocalFileMissing(9001))
    ));
}

#[test]
fn test_retry_evaluation_missing_current_file_is_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("active.sst");
    fs::write(&path, data(9002)).unwrap();
    let fd = FdCache::new(8);
    let table = open(9002, &path, &fd);
    fs::remove_file(path).unwrap();
    fd.remove(9002);
    let mut attempts = 0;
    let result = retry_once(false, || {
        attempts += 1;
        scan(&table, 20, |_, _| {})
    });
    assert!(matches!(result, Err(table::Error::LocalFileMissing(9002))));
    assert_eq!(attempts, 1);
}

#[test]
fn test_retry_evaluation_checksum_error_is_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("corrupt.sst");
    let mut bytes = data(9003);
    fs::write(&path, &bytes).unwrap();
    let fd = FdCache::new(8);
    let table = open(9003, &path, &fd);
    bytes[table.index_offset() as usize] ^= 1;
    fs::write(&path, &bytes).unwrap();
    let mut attempts = 0;
    let result = retry_once(true, || {
        attempts += 1;
        scan(&table, 20, |_, _| {})
    });
    assert!(matches!(result, Err(table::Error::InvalidChecksum(_))));
    assert_eq!(attempts, 1);
}

#[test]
fn test_retry_evaluation_budget_terminates_persistent_missing() {
    let mut attempts = 0;
    let result = retry_once(true, || {
        attempts += 1;
        Err(table::Error::LocalFileMissing(9004))
    });
    assert!(matches!(result, Err(table::Error::LocalFileMissing(9004))));
    assert_eq!(attempts, 2);
}

#[test]
fn test_retry_evaluation_old_index_missing_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old-index.sst");
    fs::write(&path, data(9005)).unwrap();
    let fd = FdCache::new(8);
    let table = open(9005, &path, &fd);
    let last = table.try_load_index(false).unwrap().num_blocks() - 1;
    let result = scan(&table, 20, |block, buffered| {
        if block == last {
            assert!(buffered > 0);
            fs::remove_file(&path).unwrap();
            fd.remove(9005);
        }
    });
    assert!(matches!(result, Err(table::Error::LocalFileMissing(9005))));
}

#[test]
fn test_retry_evaluation_fd_can_mask_deleted_path_until_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cached-fd.sst");
    fs::write(&path, data(9006)).unwrap();
    let fd = FdCache::new(8);
    let table = open(9006, &path, &fd);
    let before = scan(&table, 20, |_, _| {}).unwrap();
    fs::remove_file(&path).unwrap();
    assert_eq!(scan(&table, 20, |_, _| {}).unwrap(), before);
    fd.remove(9006);
    assert!(matches!(
        scan(&table, 20, |_, _| {}),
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
