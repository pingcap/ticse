// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use bytes::BufMut;
use futures::executor::block_on;

use super::*;
use crate::{
    next_version, next_version_async,
    table::sstable::{
        BlockV1Builder, block_iterator::BlockIterator, builder::BlockBuilder,
        split_columns_block_builder::SplitColumnsBlockBuilder,
        split_columns_block_codec::SplitColumnsBlockView, test_util::TEST_ID_ALLOC,
    },
};

fn new_test_split_block_body() -> Bytes {
    let mut builder = SplitColumnsBlockBuilder::new();
    let encoded = Value::encode_buf(0, &[], 1, b"split-value");
    builder.add_entry(b"split-key", Value::decode(&encoded), None);
    let mut body = Vec::new();
    builder.finish_into(&mut body).unwrap();
    Bytes::from(body)
}

fn new_test_block_v1_body() -> Bytes {
    let mut builder = BlockV1Builder::new();
    let encoded = Value::encode_buf(0, &[], 1, b"block-v1-value");
    builder.add_entry(b"block-v1-key", Value::decode(&encoded), None);
    let mut body = Vec::new();
    builder.finish_into(&mut body).unwrap();
    Bytes::from(body)
}

struct TrackedBytesOwner {
    data: Vec<u8>,
    _lifetime: Arc<()>,
}

impl AsRef<[u8]> for TrackedBytesOwner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

fn new_tracked_block_file(body: &Bytes) -> (Bytes, std::ops::Range<usize>, std::sync::Weak<()>) {
    const FILE_PADDING: usize = 4096;

    let lifetime = Arc::new(());
    let weak_lifetime = Arc::downgrade(&lifetime);
    let mut data = vec![0; FILE_PADDING];
    let block_start = data.len();
    data.extend_from_slice(body);
    let block_end = data.len();
    data.resize(block_end + FILE_PADDING, 0);
    let file = Bytes::from_owner(TrackedBytesOwner {
        data,
        _lifetime: lifetime,
    });
    (file, block_start..block_end, weak_lifetime)
}

fn prepare_data_block(format: BlockFormat, body: Bytes) -> table::Result<DataBlockHandle> {
    DataBlockHandle::prepare(format, body)
}

fn split_block_body(block: DataBlockHandle) -> Bytes {
    block
        .into_body_bytes(BlockFormat::SplitColumnsBlock)
        .unwrap()
}

#[maybe_async::both]
async fn build_test_split_multi_version_table_file() -> Arc<file::InMemFile> {
    let file_id = TEST_ID_ALLOC.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    let mut builder = BuilderImpl::<SplitColumnsBlockBuilder>::new_with_block_builder(
        file_id,
        64 * 1024,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );
    let key = InnerKey::from_inner_buf(b"split-key");
    for version in (1..=3).rev() {
        let payload = format!("split-value-{version}");
        let encoded = Value::encode_buf(0, &[], version, payload.as_bytes());
        builder
            .add_split_columns(key, &Value::decode(&encoded), None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    Arc::new(file::InMemFile::new(file_id, bytes.into()).await)
}

#[maybe_async::both]
async fn build_multi_version_table_with_format(format: BlockFormat) -> SsTable {
    let file_id = TEST_ID_ALLOC.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    let mut builder = FormatBuilder::new(
        format,
        file_id,
        4096,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );
    for (key, version, value) in [
        (&b"a"[..], 3, &b"a3"[..]),
        (&b"a"[..], 2, &b"a2"[..]),
        (&b"a"[..], 1, &b"a1"[..]),
        (&b"b"[..], 3, &b"b3"[..]),
        (&b"b"[..], 2, &b"b2"[..]),
    ] {
        builder
            .add(
                InnerKey::from_inner_buf(key),
                &Value::new_with_version(value, version),
                None,
            )
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    SsTable::new(
        Arc::new(file::InMemFile::new(file_id, bytes.into()).await),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn build_single_entry_sst(format: BlockFormat, source_file_id: u64, value: &'static [u8]) -> Bytes {
    let mut builder = FormatBuilder::new(
        format,
        source_file_id,
        4096,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );
    builder
        .add(
            InnerKey::from_inner_buf(b"key"),
            &Value::new_with_version(value, 1),
            None,
        )
        .unwrap();
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    Bytes::from(bytes)
}

#[maybe_async::test]
async fn test_data_cache_isolated_by_physical_file_identity() {
    let cases = [
        (BlockFormat::BlockV1, BlockFormat::BlockV1),
        (
            BlockFormat::SplitColumnsBlock,
            BlockFormat::SplitColumnsBlock,
        ),
        (BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock),
    ];

    for (case, &(first_format, second_format)) in cases.iter().enumerate() {
        // Model an SST copied by Native BR: both bodies retain the same source
        // identity, while the restored files receive distinct physical IDs.
        let source_file_id = 10;
        let first_file_id = 100 + case as u64 * 2;
        let second_file_id = first_file_id + 1;
        let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 4096);
        let first = SsTable::new(
            Arc::new(
                file::InMemFile::new(
                    first_file_id,
                    build_single_entry_sst(first_format, source_file_id, b"value-1"),
                )
                .await,
            ),
            cache.clone(),
            EncryptionState::Disabled,
        )
        .unwrap();
        let second = SsTable::new(
            Arc::new(
                file::InMemFile::new(
                    second_file_id,
                    build_single_entry_sst(second_format, source_file_id, b"value-2"),
                )
                .await,
            ),
            cache,
            EncryptionState::Disabled,
        )
        .unwrap();

        let key = InnerKey::from_inner_buf(b"key");
        let key_hash = farmhash::fingerprint64(key.deref());
        let mut first_owner = Vec::new();
        let first_value = first
            .get(key, u64::MAX, key_hash, &mut first_owner, 1)
            .await;
        assert_eq!(first_value.get_value(), b"value-1");

        let mut second_owner = Vec::new();
        let second_value = second
            .get(key, u64::MAX, key_hash, &mut second_owner, 1)
            .await;
        assert_eq!(second_value.get_value(), b"value-2");
    }
}

#[test]
fn test_sst_rejects_unknown_data_block_format() {
    let footer = Footer {
        checksum_type: ChecksumType::None.value(),
        table_format_version: TABLE_FORMAT_V1,
        magic: MAGIC_NUMBER,
        ..Footer::default()
    };
    let mut properties = vec![0; 4];
    properties.put_u16_le(PROP_KEY_SMALLEST.len() as u16);
    properties.put_slice(PROP_KEY_SMALLEST);
    properties.put_u32_le(1);
    properties.put_u8(b'k');
    properties.put_u16_le(PROP_KEY_DATA_BLOCK_FORMAT.len() as u16);
    properties.put_slice(PROP_KEY_DATA_BLOCK_FORMAT);
    properties.put_u32_le(4);
    properties.put_u32_le(u32::MAX);

    footer.marshal(&mut properties);
    let file = Arc::new(file::InMemFile::new(1, properties.into()));
    let result = SsTable::new(file, BlockCache::None, EncryptionState::Disabled);

    assert!(matches!(
        result,
        Err(table::Error::Other(message))
            if message.contains("unsupported SST data-block format")
    ));
}

#[test]
fn test_block_weight_counts_split_block_view() {
    let key = BlockCacheKey::new(1, 2);
    let body = new_test_split_block_body();
    let block = prepare_data_block(BlockFormat::SplitColumnsBlock, body.clone()).unwrap();
    let value = CacheItem::from_data_block(block);
    let expected_payload_size = body.len()
        + std::mem::size_of::<SplitColumnsBlockView>()
        + 2 * std::mem::size_of::<usize>();
    let expected_weight = BLOCK_CACHE_KEY_SIZE + BLOCK_CACHE_VALUE_SIZE + value.payload_size();

    assert_eq!(value.payload_size(), expected_payload_size);
    assert_eq!(block_weight(&key, &value), expected_weight);
    assert_eq!(
        quick_cache::Weighter::weight(&BlockWeighter, &key, &value),
        expected_weight as u64
    );
}

#[test]
fn test_cache_item_keeps_flat_storage_overhead() {
    #[allow(dead_code)]
    enum FlatCacheItemLayout {
        RawBlock(Bytes),
        SplitBlock(Arc<SplitColumnsBlockView>),
        Filter(Arc<BinaryFuse8>),
        Index(Arc<Index>),
    }

    assert_eq!(
        std::mem::size_of::<CacheItem>(),
        std::mem::size_of::<FlatCacheItemLayout>()
    );
    assert_eq!(
        std::mem::align_of::<CacheItem>(),
        std::mem::align_of::<FlatCacheItemLayout>()
    );
    assert_eq!(
        std::mem::size_of::<DataBlockHandle>(),
        std::mem::size_of::<CacheItem>()
    );
    assert_eq!(
        std::mem::align_of::<DataBlockHandle>(),
        std::mem::align_of::<CacheItem>()
    );
}

#[test]
fn test_data_block_handle_rejects_body_format_mismatch() {
    let block_v1 =
        prepare_data_block(BlockFormat::BlockV1, Bytes::from_static(b"block-v1")).unwrap();
    let result = block_v1.into_body_bytes(BlockFormat::SplitColumnsBlock);
    assert!(matches!(
        result,
        Err(table::Error::Other(message)) if message.contains("data-block format mismatch")
    ));

    let split =
        prepare_data_block(BlockFormat::SplitColumnsBlock, new_test_split_block_body()).unwrap();
    let result = split.into_body_bytes(BlockFormat::BlockV1);
    assert!(matches!(
        result,
        Err(table::Error::Other(message)) if message.contains("data-block format mismatch")
    ));
}

#[test]
fn test_block_cache_rejects_cached_format_mismatch() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let key = BlockCacheKey::new(1, 2);
    cache
        .get_or_load_data_block(key, BlockFormat::BlockV1, true, || {
            Ok(Bytes::from_static(b"block-v1"))
        })
        .unwrap();

    let block = cache
        .get_or_load_data_block(key, BlockFormat::SplitColumnsBlock, true, || {
            panic!("format mismatch must not reload the cached block")
        })
        .unwrap();
    let result = SplitColumnsBlockIterator::attach(block, None);
    assert!(matches!(
        result,
        Err(table::Error::Other(message)) if message.contains("data-block format mismatch")
    ));
}

#[test]
fn test_block_cache_rejects_cached_format_mismatch_async() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let key = BlockCacheKey::new(1, 2);
    block_on(cache.get_or_load_data_block_async(
        key,
        BlockFormat::SplitColumnsBlock,
        true,
        async { Ok(new_test_split_block_body()) },
    ))
    .unwrap();

    let block = block_on(cache.get_or_load_data_block_async(
        key,
        BlockFormat::BlockV1,
        true,
        async { panic!("format mismatch must not reload the cached block") },
    ))
    .unwrap();
    let result = BlockV1Iterator::attach(block, None);
    assert!(matches!(
        result,
        Err(table::Error::Other(message)) if message.contains("data-block format mismatch")
    ));
}

#[test]
fn test_block_cache_reuses_split_block_view() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let key = BlockCacheKey::new(1, 2);
    let body = new_test_split_block_body();

    let first = cache
        .get_or_load_data_block(key, BlockFormat::SplitColumnsBlock, true, || {
            Ok(body.clone())
        })
        .unwrap()
        .into_split_columns()
        .unwrap();
    let cached_weight = cache.weighted_size();
    let second = cache
        .get_or_load_data_block(key, BlockFormat::SplitColumnsBlock, true, || {
            panic!("split block should be cached")
        })
        .unwrap()
        .into_split_columns()
        .unwrap();

    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(first.row_count(), 1);
    assert_eq!(second.row_count(), 1);
    assert_eq!(cache.weighted_size(), cached_weight);
}

#[tokio::test]
async fn test_raw_block_detaches_shared_storage_only_when_cached() {
    let key = BlockCacheKey::new(1, 0);
    for use_async in [false, true] {
        for enabled in [false, true] {
            let cache = if enabled {
                BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16)
            } else {
                BlockCache::None
            };
            let (file, range, lifetime) = new_tracked_block_file(&new_test_block_v1_body());
            let slice = file.slice(range);
            let block = if use_async {
                cache
                    .try_get_with_async(key, async { Ok(slice.clone()) })
                    .await
                    .unwrap()
            } else {
                cache.try_get_with(key, || Ok(slice.clone())).unwrap()
            };
            assert_eq!(block, slice);
            assert_eq!(block.as_ptr() != slice.as_ptr(), enabled);
            drop((file, slice));
            assert_eq!(lifetime.upgrade().is_none(), enabled);
            assert_eq!(cache.get(&key), enabled.then_some(block));
        }
    }
}

#[test]
fn test_quick_cache_detaches_data_blocks_from_shared_backing_file() {
    for (case, (format, body)) in [
        (BlockFormat::BlockV1, new_test_block_v1_body()),
        (BlockFormat::SplitColumnsBlock, new_test_split_block_body()),
    ]
    .iter()
    .cloned()
    .enumerate()
    {
        let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
        let (file, block_range, backing_file_lifetime) = new_tracked_block_file(&body);
        let block = cache
            .get_or_load_data_block(BlockCacheKey::new(1, case as u32), format, true, || {
                let block = file.slice(block_range);
                assert!(!block.is_unique());
                Ok(block)
            })
            .unwrap();
        assert!(cache.weighted_size() > 0);

        drop(file);
        assert!(
            backing_file_lifetime.upgrade().is_none(),
            "cached {:?} block pinned its shared backing file",
            format,
        );
        assert_eq!(block.into_body_bytes(format).unwrap(), body);
    }
}

#[test]
fn test_quick_cache_detaches_data_blocks_from_shared_backing_file_async() {
    for (case, (format, body)) in [
        (BlockFormat::BlockV1, new_test_block_v1_body()),
        (BlockFormat::SplitColumnsBlock, new_test_split_block_body()),
    ]
    .iter()
    .cloned()
    .enumerate()
    {
        let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
        let (file, block_range, backing_file_lifetime) = new_tracked_block_file(&body);
        let block = block_on(cache.get_or_load_data_block_async(
            BlockCacheKey::new(1, case as u32),
            format,
            true,
            async {
                let block = file.slice(block_range);
                assert!(!block.is_unique());
                Ok(block)
            },
        ))
        .unwrap();
        assert!(cache.weighted_size() > 0);

        drop(file);
        assert!(
            backing_file_lifetime.upgrade().is_none(),
            "cached {:?} block pinned its shared backing file",
            format,
        );
        assert_eq!(block.into_body_bytes(format).unwrap(), body);
    }
}

#[test]
fn test_attached_block_iterators_outlive_cache_entries() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let mut block_v1 = BlockV1Iterator::attach(
        cache
            .get_or_load_data_block(BlockCacheKey::new(1, 2), BlockFormat::BlockV1, true, || {
                Ok(new_test_block_v1_body())
            })
            .unwrap(),
        None,
    )
    .unwrap();
    let mut split = SplitColumnsBlockIterator::attach(
        cache
            .get_or_load_data_block(
                BlockCacheKey::new(1, 3),
                BlockFormat::SplitColumnsBlock,
                true,
                || Ok(new_test_split_block_body()),
            )
            .unwrap(),
        None,
    )
    .unwrap();
    assert!(cache.weighted_size() > 0);

    let BlockCache::Quick(quick_cache) = &cache else {
        unreachable!("test cache must be enabled");
    };
    quick_cache.0.clear();
    assert_eq!(cache.weighted_size(), 0);

    block_v1.seek(InnerKey::from_inner_buf(b"block-v1-key"));
    assert!(block_v1.error().is_none());
    assert_eq!(block_v1.value().get_value(), b"block-v1-value");

    split.seek(InnerKey::from_inner_buf(b"split-key"));
    assert!(split.error().is_none());
    assert_eq!(split.value().get_value(), b"split-value");
}

#[test]
fn test_cache_neutral_split_load_does_not_insert_and_reuses_cached_block() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let body = new_test_split_block_body();

    let uncached = split_block_body(
        cache
            .get_or_load_data_block(
                BlockCacheKey::new(1, 2),
                BlockFormat::SplitColumnsBlock,
                false,
                || Ok(body.clone()),
            )
            .unwrap(),
    );
    assert_eq!(uncached, body);
    assert_eq!(uncached.as_ptr(), body.as_ptr());
    assert_eq!(cache.weighted_size(), 0);

    let key = BlockCacheKey::new(1, 3);
    let cached = split_block_body(
        cache
            .get_or_load_data_block(key, BlockFormat::SplitColumnsBlock, true, || {
                Ok(body.clone())
            })
            .unwrap(),
    );
    let cached_weight = cache.weighted_size();
    let reused = split_block_body(
        cache
            .get_or_load_data_block(key, BlockFormat::SplitColumnsBlock, false, || {
                panic!("cached block should be reused")
            })
            .unwrap(),
    );
    assert_eq!(cached.as_ptr(), reused.as_ptr());
    assert_eq!(cache.weighted_size(), cached_weight);
}

#[test]
fn test_block_cache_none_does_not_retain_split_block() {
    let cache = BlockCache::None;
    let key = BlockCacheKey::new(1, 2);
    let body = new_test_split_block_body();
    let mut loads = 0;

    for _ in 0..2 {
        let loaded_body = split_block_body(
            cache
                .get_or_load_data_block(key, BlockFormat::SplitColumnsBlock, true, || {
                    loads += 1;
                    Ok(body.clone())
                })
                .unwrap(),
        );
        assert_eq!(loaded_body, body);
        assert_eq!(loaded_body.as_ptr(), body.as_ptr());
        assert_eq!(
            SplitColumnsBlockView::open(loaded_body)
                .unwrap()
                .row_count(),
            1
        );
    }

    assert_eq!(loads, 2);
    assert_eq!(cache.weighted_size(), 0);
}

#[test]
fn test_block_cache_reuses_split_block_async() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let key = BlockCacheKey::new(1, 2);
    let body = new_test_split_block_body();

    let first = split_block_body(
        block_on(cache.get_or_load_data_block_async(
            key,
            BlockFormat::SplitColumnsBlock,
            true,
            async { Ok(body.clone()) },
        ))
        .unwrap(),
    );
    let cached_weight = cache.weighted_size();
    let second = split_block_body(
        block_on(cache.get_or_load_data_block_async(
            key,
            BlockFormat::SplitColumnsBlock,
            true,
            async { panic!("split block should be cached") },
        ))
        .unwrap(),
    );

    assert_eq!(first.as_ptr(), second.as_ptr());
    assert_eq!(SplitColumnsBlockView::open(first).unwrap().row_count(), 1);
    assert_eq!(SplitColumnsBlockView::open(second).unwrap().row_count(), 1);
    assert_eq!(cache.weighted_size(), cached_weight);
}

#[test]
fn test_cache_neutral_split_load_async_does_not_insert_and_reuses_cached_block() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let body = new_test_split_block_body();

    let uncached = split_block_body(
        block_on(cache.get_or_load_data_block_async(
            BlockCacheKey::new(1, 2),
            BlockFormat::SplitColumnsBlock,
            false,
            async { Ok(body.clone()) },
        ))
        .unwrap(),
    );
    assert_eq!(uncached, body);
    assert_eq!(uncached.as_ptr(), body.as_ptr());
    assert_eq!(cache.weighted_size(), 0);

    let key = BlockCacheKey::new(1, 3);
    let cached = split_block_body(
        block_on(cache.get_or_load_data_block_async(
            key,
            BlockFormat::SplitColumnsBlock,
            true,
            async { Ok(body.clone()) },
        ))
        .unwrap(),
    );
    let cached_weight = cache.weighted_size();
    let reused = split_block_body(
        block_on(cache.get_or_load_data_block_async(
            key,
            BlockFormat::SplitColumnsBlock,
            false,
            async { panic!("cached block should be reused") },
        ))
        .unwrap(),
    );
    assert_eq!(cached.as_ptr(), reused.as_ptr());
    assert_eq!(cache.weighted_size(), cached_weight);
}

#[maybe_async::test]
async fn test_split_sstable_caches_current_and_old_blocks_only_when_filling() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let table = SsTable::new(
        build_test_split_multi_version_table_file().await,
        cache.clone(),
        EncryptionState::Disabled,
    )
    .unwrap();
    assert_eq!(table.data_block_format(), BlockFormat::SplitColumnsBlock);

    let mut cache_neutral = table.new_iterator(false, false);
    cache_neutral.rewind().await;
    assert!(cache_neutral.valid());
    assert_eq!(cache_neutral.value().version, 3);
    let advanced = next_version!(cache_neutral).await;
    assert!(advanced);
    assert_eq!(cache_neutral.value().version, 2);
    drop(cache_neutral);
    assert_eq!(cache.weighted_size(), 0);

    let key = InnerKey::from_inner_buf(b"split-key");
    let key_hash = farmhash::fingerprint64(key.deref());
    let mut owner = Vec::new();
    let newest = table.get(key, u64::MAX, key_hash, &mut owner, 1).await;
    assert_eq!(newest.version, 3);
    assert_eq!(newest.get_value(), b"split-value-3");
    let current_weight = cache.weighted_size();
    assert!(current_weight > 0);

    let newest = table.get(key, u64::MAX, key_hash, &mut owner, 1).await;
    assert_eq!(newest.version, 3);
    assert_eq!(cache.weighted_size(), current_weight);

    let older = table.get(key, 2, key_hash, &mut owner, 1).await;
    assert_eq!(older.version, 2);
    assert_eq!(older.get_value(), b"split-value-2");
    let old_weight = cache.weighted_size();
    assert!(old_weight > current_weight);

    let older = table.get(key, 2, key_hash, &mut owner, 1).await;
    assert_eq!(older.version, 2);
    assert_eq!(cache.weighted_size(), old_weight);
}

#[maybe_async::test]
async fn test_split_raw_block_apis_reuse_cached_views() {
    let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 16);
    let table = SsTable::new(
        build_test_split_multi_version_table_file().await,
        cache,
        EncryptionState::Disabled,
    )
    .unwrap();
    let key = InnerKey::from_inner_buf(b"split-key");
    let mut owner = Vec::new();

    let value = table
        .get(key, 2, farmhash::fingerprint64(key.deref()), &mut owner, 1)
        .await;
    assert_eq!(value.version, 2);

    let mut block_buf = Vec::new();
    let mut decryption_buf = Vec::new();
    let current_index = table.load_index(true);
    let current = table
        .load_block(&current_index, 0, &mut block_buf, &mut decryption_buf, true)
        .await
        .unwrap();
    let old_index = table.load_old_index(true);
    let old = table
        .load_old_block(&old_index, 0, &mut block_buf, &mut decryption_buf, true)
        .await
        .unwrap();

    assert!(current.starts_with(b"SPLT"));
    assert!(old.starts_with(b"SPLT"));
}

#[maybe_async::test]
async fn test_next_version_false_preserves_current_entry() {
    for format in [BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock] {
        let table = build_multi_version_table_with_format(format).await;
        let cases: [(&[u8], &[(u64, &[u8])]); 2] = [
            (
                &b"a"[..],
                &[(3, &b"a3"[..]), (2, &b"a2"[..]), (1, &b"a1"[..])],
            ),
            (&b"b"[..], &[(3, &b"b3"[..]), (2, &b"b2"[..])]),
        ];
        for (key, versions) in cases {
            let mut iter = table.new_iterator(false, false);
            iter.seek(InnerKey::from_inner_buf(key)).await;
            assert!(iter.valid());
            for (index, (version, value)) in versions.iter().enumerate() {
                assert_eq!(iter.key().deref(), key);
                assert_eq!(iter.value().version, *version);
                assert_eq!(iter.value().get_value(), *value);
                if index + 1 < versions.len() {
                    let advanced = next_version!(iter).await;
                    assert!(advanced);
                }
            }

            let advanced = next_version!(iter).await;
            assert!(!advanced);
            assert!(iter.valid());
            assert_eq!(iter.key().deref(), key);
            assert_eq!(iter.value().version, versions.last().unwrap().0);
            assert_eq!(iter.value().get_value(), versions.last().unwrap().1);
            let advanced = next_version!(iter).await;
            assert!(!advanced);
            assert!(iter.valid());
            assert_eq!(iter.key().deref(), key);
            assert_eq!(iter.value().version, versions.last().unwrap().0);
            assert_eq!(iter.value().get_value(), versions.last().unwrap().1);
        }
    }
}

// Regression coverage for:
// https://github.com/tidbcloud/cloud-storage-engine/issues/1957
// https://github.com/tidbcloud/cloud-storage-engine/issues/2062
#[maybe_async::test]
async fn test_seek_resets_old_cursor_for_each_format() {
    for format in [BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock] {
        let table = build_multi_version_table_with_format(format).await;
        let mut iter = table.new_iterator(false, true);

        for key in [&b"a"[..], &b"b"[..]] {
            iter.seek(InnerKey::from_inner_buf(key)).await;
            assert!(iter.valid());
            let advanced = next_version!(iter).await;
            assert!(advanced);
            assert_eq!(iter.value().version, 2);

            if key == b"a" {
                let advanced = next_version!(iter).await;
                assert!(advanced);
                assert_eq!(iter.value().version, 1);
            }

            // Seeking the same key must reset the reusable old-block cursor
            // to its first linked old version.
            iter.seek(InnerKey::from_inner_buf(key)).await;
            assert!(iter.valid());
            let advanced = next_version!(iter).await;
            assert!(advanced);
            assert_eq!(iter.value().version, 2);
        }
    }
}

#[tokio::test]
async fn test_old_version_is_sync_after_old_block_load() {
    for format in [BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock] {
        let table = build_multi_version_table_with_format_async(format).await;
        assert!(!table.is_sync());
        let mut iter = table.new_iterator(false, true);
        iter.seek_async(InnerKey::from_inner_buf(b"a")).await;
        assert!(iter.valid());
        assert_eq!(iter.value().version, 3);

        // The first old version may need to load the old-version block.
        assert!(!iter.is_next_version_sync());
        assert!(next_version_async!(iter));
        assert_eq!(iter.value().version, 2);

        // Once positioned in the old-version block, navigation within the
        // same key is synchronous and keeps the last version on exhaustion.
        assert!(iter.is_next_version_sync());
        assert!(next_version_async!(iter));
        assert_eq!(iter.value().version, 1);
        assert!(iter.is_next_version_sync());
        assert!(!next_version_async!(iter));
        assert_eq!(iter.value().version, 1);
    }
}

#[tokio::test]
async fn test_adjacent_history_reuses_only_the_immediate_successor() {
    for format in [BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock] {
        let table = build_multi_version_table_with_format_async(format).await;
        assert!(!table.is_sync());
        for exhaust_history in [false, true] {
            let mut iter = table.new_iterator(false, false);
            iter.rewind_async().await;
            assert!(!iter.is_next_version_sync());
            assert!(iter.next_version_async().await);
            assert_eq!(iter.value().get_value(), b"a2");

            // The old block contains a2, a1 and b2. Only a1 is adjacent to b2.
            if exhaust_history {
                assert!(iter.next_version());
                assert!(!iter.next_version());
                assert_eq!(iter.value().get_value(), b"a1");
            }
            iter.next_async().await;
            assert_eq!(iter.value().get_value(), b"b3");
            assert_eq!(iter.is_next_version_sync(), exhaust_history);
            assert!(next_version_async!(iter));
            assert_eq!(iter.value().get_value(), b"b2");
            assert!(!iter.next_version());
            assert_eq!(iter.value().get_value(), b"b2");
        }
    }
}
