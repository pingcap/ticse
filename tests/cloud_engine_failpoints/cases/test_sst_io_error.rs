// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use cloud_encryption::EncryptionState;
use kvengine::table::{
    file::LocalFile,
    sstable::{BlockCache, BlockCacheType, Builder, SsTable},
    ChecksumType, InnerKey, Iterator as TableIteratorTrait, Value, NO_COMPRESSION,
};

// A block-load I/O error must fail-stop (panic), not silently leave the
// iterator empty.
#[test]
#[should_panic(expected = "failed to load block")]
fn test_set_block_panics_on_io_failure() {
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
    let local_file = LocalFile::open(1, &sst_path, false).unwrap();
    let cache = BlockCache::new(BlockCacheType::None, 0, 0);
    let sst = SsTable::new(Arc::new(local_file), cache, EncryptionState::Disabled).unwrap();
    let mut iter = sst.new_iterator(false, false);

    fail::cfg("local_file_read_io_error", "return").unwrap();
    iter.rewind();
}

// Build a NO_COMPRESSION SST whose keys span multiple data blocks.
// A small block_size plus large values forces several data blocks.
fn build_multi_block_sst(tmp_dir: &std::path::Path) -> SsTable {
    let mut builder = Builder::new(1, 256, NO_COMPRESSION, 0, ChecksumType::default(), None);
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
    let local_file = LocalFile::open(1, &sst_path, false).unwrap();
    let cache = BlockCache::new(BlockCacheType::None, 0, 0);
    SsTable::new(Arc::new(local_file), cache, EncryptionState::Disabled).unwrap()
}

// A block-load failure in the middle of a scan must fail-stop (panic), not
// silently truncate the result set. The first data block loads, then every
// later data block read fails with an injected I/O error (transient S3/IA
// jitter mid-scan).
#[test]
#[should_panic(expected = "failed to load block")]
fn test_scan_panics_on_block_io_error_no_silent_truncation() {
    let tmp_dir = tempfile::tempdir().unwrap();
    let sst = build_multi_block_sst(tmp_dir.path());
    // new_iterator loads the index via read_table_meta (not the failpoint'd
    // read), so the failpoint below only affects data-block reads.
    let mut iter = sst.new_iterator(false, false);

    // First data-block read succeeds; every later one fails.
    fail::cfg("local_file_read_io_error", "1*off->return").unwrap();
    iter.rewind();
    while iter.valid() {
        iter.next();
    }
}
