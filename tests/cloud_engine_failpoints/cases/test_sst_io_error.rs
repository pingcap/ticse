// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use kvengine::table::{
    file::LocalFile,
    sstable::{BlockCache, BlockCacheType, Builder, SsTable},
    ChecksumType, InnerKey, Iterator as TableIteratorTrait, Value, NO_COMPRESSION,
};

// After fix: set_block returns error via valid()/error() instead of panicking.
#[test]
fn test_set_block_returns_error_on_io_failure() {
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
    builder.finish(0, &mut buf);

    let tmp_dir = tempfile::tempdir().unwrap();
    let sst_path = tmp_dir.path().join("test.sst");
    std::fs::write(&sst_path, &buf).unwrap();
    let local_file = LocalFile::open(1, &sst_path, false).unwrap();
    let cache = BlockCache::new(BlockCacheType::None, 0, 0);
    let sst = SsTable::new(Arc::new(local_file), cache, None).unwrap();
    let mut iter = sst.new_iterator(false, false);

    fail::cfg("local_file_read_io_error", "return").unwrap();
    iter.rewind();
    fail::remove("local_file_read_io_error");

    assert!(!iter.valid(), "iterator should be invalid after I/O error");
    assert!(
        iter.error().is_some(),
        "iterator should carry the I/O error"
    );
}

// After fix: index load failure should be reported via iterator error instead
// of panicking during iterator creation.
#[test]
fn test_new_iterator_returns_error_on_index_io_failure() {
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
    builder.finish(0, &mut buf);

    let tmp_dir = tempfile::tempdir().unwrap();
    let sst_path = tmp_dir.path().join("test.sst");
    std::fs::write(&sst_path, &buf).unwrap();
    let local_file = LocalFile::open(1, &sst_path, false).unwrap();
    let cache = BlockCache::new(BlockCacheType::None, 0, 0);
    let sst = SsTable::new(Arc::new(local_file), cache, None).unwrap();

    fail::cfg("local_file_read_io_error", "return").unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut iter = sst.new_iterator(false, false);
        iter.rewind();
        assert!(
            !iter.valid(),
            "iterator should be invalid after index I/O error"
        );
        assert!(
            iter.error().is_some(),
            "iterator should carry the index I/O error"
        );
    }));
    fail::remove("local_file_read_io_error");

    assert!(
        result.is_ok(),
        "new_iterator should not panic on index I/O error"
    );
}
