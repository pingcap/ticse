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

use std::sync::Arc;

use cloud_encryption::EncryptionState;
use kvengine::table::{
    ChecksumType, InnerKey, Iterator as TableIteratorTrait, NO_COMPRESSION, Value,
    file::LocalFile,
    sstable::{BlockCache, BlockCacheType, Builder, SsTable},
};

// The first read must surface the injected local I/O error to the caller.
#[test]
fn test_rewind_returns_block_io_error() {
    let mut builder = Builder::new(1, 4096, NO_COMPRESSION, 0, ChecksumType::default(), None);
    let key = b"key00";
    let value_buf = Value::encode_buf(0, &[0], 0, key);
    builder
        .add(
            InnerKey::from_inner_buf(key),
            &Value::decode(&value_buf),
            None,
        )
        .unwrap();
    let mut buf = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut buf).unwrap();

    let tmp_dir = tempfile::tempdir().unwrap();
    let sst_path = tmp_dir.path().join("test.sst");
    std::fs::write(&sst_path, &buf).unwrap();
    let local_file = LocalFile::open(1, sst_path).unwrap();
    let cache = BlockCache::new(BlockCacheType::None, 0, 0);
    let sst = SsTable::new(Arc::new(local_file), cache, EncryptionState::Disabled).unwrap();
    let mut iter = sst.new_iterator(false, false);

    fail::cfg("local_file_read_io_error", "return").unwrap();
    let error = iter.rewind().unwrap_err();
    assert!(
        matches!(error, kvengine::table::Error::Io(ref message) if message.contains("injected EIO"))
    );
}

// Build a NO_COMPRESSION SST whose keys span multiple data blocks.
// Each 200-byte value exceeds the block size, giving each key its own block.
fn build_multi_block_sst(tmp_dir: &std::path::Path) -> SsTable {
    let mut builder = Builder::new(1, 128, NO_COMPRESSION, 0, ChecksumType::default(), None);
    let big_value = vec![b'x'; 200];
    for i in 0..6 {
        let key = format!("key{}", i);
        let value_buf = Value::encode_buf(0, &[0], 0, &big_value);
        builder
            .add(
                InnerKey::from_inner_buf(key.as_bytes()),
                &Value::decode(&value_buf),
                None,
            )
            .unwrap();
    }
    let mut buf = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut buf).unwrap();

    let sst_path = tmp_dir.join("multi_block.sst");
    std::fs::write(&sst_path, &buf).unwrap();
    let local_file = LocalFile::open(1, sst_path).unwrap();
    let cache = BlockCache::new(BlockCacheType::None, 0, 0);
    SsTable::new(Arc::new(local_file), cache, EncryptionState::Disabled).unwrap()
}

// Return the first block before the failure on the next block boundary.
#[test]
fn test_scan_returns_io_error_after_first_block() {
    let tmp_dir = tempfile::tempdir().unwrap();
    let sst = build_multi_block_sst(tmp_dir.path());
    // Load the index before injecting data-block read failures.
    let mut iter = sst.new_iterator(false, false);

    // First data-block read succeeds; every later one fails.
    fail::cfg("local_file_read_io_error", "1*off->return").unwrap();
    iter.rewind().unwrap();
    assert!(iter.valid());
    let error = loop {
        match iter.next() {
            Ok(()) => assert!(iter.valid(), "unexpected EOF before injected read failure"),
            Err(error) => break error,
        }
    };
    assert!(
        matches!(error, kvengine::table::Error::Io(ref message) if message.contains("injected EIO"))
    );
}

#[test]
fn test_merge_rewind_returns_second_child_io_error() {
    let dir = tempfile::tempdir().unwrap();
    let table = build_multi_block_sst(dir.path());
    let mut merge = kvengine::table::new_merge_iterator(
        vec![
            table.new_iterator(false, false),
            table.new_iterator(false, false),
        ],
        false,
    );

    // The first child is positioned when the second child fails.
    fail::cfg("local_file_read_io_error", "1*off->return").unwrap();
    assert!(
        matches!(merge.rewind(), Err(kvengine::table::Error::Io(message)) if message.contains("injected EIO"))
    );
}

// A history read failure must not look like a key with no older version.
#[test]
fn test_next_version_returns_old_block_io_error() {
    let mut builder = Builder::new(1, 4096, NO_COMPRESSION, 0, ChecksumType::default(), None);
    for version in [2, 1] {
        let encoded = Value::encode_buf(0, &[0], version, b"value");
        builder
            .add(
                InnerKey::from_inner_buf(b"key"),
                &Value::decode(&encoded),
                None,
            )
            .unwrap();
    }
    let mut data = Vec::new();
    builder.finish(0, &mut data).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sst");
    std::fs::write(&path, data).unwrap();
    let file = LocalFile::open(1, path).unwrap();
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let table = SsTable::new(Arc::new(file), cache, EncryptionState::Disabled).unwrap();
    // Cache only the old index so the injected failure reaches the data block.
    table.load_old_index(true).unwrap();
    let mut iter = table.new_iterator(false, false);

    // Load the latest value before injecting the old-section read failure.
    iter.rewind().unwrap();
    assert!(iter.valid());
    assert_eq!(iter.version(), 2);
    fail::cfg("local_file_read_io_error", "return").unwrap();
    assert!(
        matches!(iter.next_version(), Err(kvengine::table::Error::Io(ref message)) if message.contains("injected EIO"))
    );
}

#[test]
fn test_legacy_ingest_drains_slow_upload_before_returning_source_error() {
    use std::{sync::mpsc, thread, time::Duration};

    use kvengine::{
        ShardMeta,
        test_engine::{new_initial_cs, new_test_engine_opt_with_custom_options},
    };
    use tikv_util::future::block_on_timeout;

    let (engine, _applier) = new_test_engine_opt_with_custom_options(false, 256, "", |opts| {
        // Cut an output SST after every successful advance.
        opts.table_builder_options.max_table_size = 1;
    });
    let dir = tempfile::tempdir().unwrap();
    let table = build_multi_block_sst(dir.path());
    let mut iter = table.new_iterator(false, false);
    let meta = ShardMeta::new(1, &new_initial_cs(false));

    // Fail the fourth source block. Let one upload finish with a different error
    // and hold the next inside DFS create until the test releases it.
    let (paused, guard) = super::cfg_notify_after("in_mem_fs_before_create", 1);
    let _guard = guard
        .cfg("in_mem_fs_create_error", "return")
        .cfg("local_file_read_io_error", "3*off->return");
    let deadline = Duration::from_secs(10);
    thread::scope(|scope| {
        let (done_tx, done_rx) = mpsc::channel();
        let engine = &engine;
        scope.spawn(move || {
            let result = engine.build_ingest_files(1, 1, &mut *iter, vec![], meta);
            done_tx.send(result).unwrap();
        });
        let resume = block_on_timeout(paused, deadline)
            .expect("second upload must start")
            .unwrap();
        let pending = done_rx.recv_timeout(Duration::from_millis(200));
        resume.send(()).unwrap();
        assert!(
            matches!(pending, Err(mpsc::RecvTimeoutError::Timeout)),
            "ingest returned while an upload was held"
        );
        let result = done_rx.recv_timeout(deadline).unwrap();
        assert!(
            matches!(result, Err(kvengine::Error::TableError(kvengine::table::Error::Io(ref e))) if e == "injected EIO"),
            "{:?}",
            result
        );
    });
}
