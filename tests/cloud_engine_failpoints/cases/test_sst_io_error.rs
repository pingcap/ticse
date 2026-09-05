// Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use cloud_encryption::EncryptionState;
use kvengine::table::{
    ChecksumType, InnerKey, Iterator as TableIteratorTrait, NO_COMPRESSION, Value,
    file::{File, LocalFile},
    sstable::{BlockCache, BlockCacheType, Builder, SsTable},
};

#[test]
fn test_set_block_returns_io_failure() {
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
    let mut iter = sst.new_iterator(false, false).unwrap();

    fail::cfg("local_file_read_io_error", "return").unwrap();
    let err = iter.rewind().unwrap_err();
    assert!(matches!(err, kvengine::table::Error::Io(_)));
    assert!(!iter.valid());
}

#[test]
fn test_already_open_local_file_reads_after_path_is_unlinked() {
    let tmp_dir = tempfile::tempdir().unwrap();
    let path = tmp_dir.path().join("open-unlinked.sst");
    std::fs::write(&path, b"retained descriptor").unwrap();
    let local_file = LocalFile::open(42, path.clone()).unwrap();

    assert_eq!(local_file.read(0, 8).unwrap(), &b"retained"[..]);
    std::fs::remove_file(&path).unwrap();

    assert_eq!(local_file.read(9, 10).unwrap(), &b"descriptor"[..]);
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
    let local_file = LocalFile::open(1, sst_path).unwrap();
    let cache = BlockCache::new(BlockCacheType::None, 0, 0);
    SsTable::new(Arc::new(local_file), cache, EncryptionState::Disabled).unwrap()
}

#[test]
fn test_scan_returns_block_io_error_without_silent_truncation() {
    let tmp_dir = tempfile::tempdir().unwrap();
    let sst = build_multi_block_sst(tmp_dir.path());
    // new_iterator loads the index via read_table_meta (not the failpoint'd
    // read), so the failpoint below only affects data-block reads.
    let mut iter = sst.new_iterator(false, false).unwrap();

    // First data-block read succeeds; every later one fails.
    fail::cfg("local_file_read_io_error", "1*off->return").unwrap();
    iter.rewind().unwrap();
    let mut scanned = 0;
    let error = loop {
        scanned += 1;
        match iter.next() {
            Ok(()) if iter.valid() => {}
            Ok(()) => panic!("scan exhausted without returning the injected error"),
            Err(err) => break err,
        }
    };
    assert!(scanned > 0);
    assert!(matches!(error, kvengine::table::Error::Io(_)));
    assert!(!iter.valid());
}
