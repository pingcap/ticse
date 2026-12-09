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
use crate::table::file::InMemFile;

#[maybe_async::both]
async fn build_block_read_table(
    compression: u8,
    encryption_key: Option<EncryptionKey>,
) -> (SsTable, Bytes) {
    let mut builder = Builder::new(
        42,
        64,
        compression,
        1,
        ChecksumType::Crc32c,
        encryption_key.clone(),
    );
    // Each key has one current and one old block, including distinct final blocks.
    for key in b"abc" {
        for version in [2, 1] {
            let payload = [key + version as u8; 128];
            builder
                .add(
                    InnerKey::from_inner_buf(&[*key]),
                    &Value::new_with_version(&payload, version),
                    None,
                )
                .unwrap();
        }
    }
    // Model a CF segment after another SST in the same L0 file.
    let start = 37;
    let mut data = vec![0xaa; start];
    builder.finish(start as u32, &mut data).unwrap();
    let data = Bytes::from(data);
    let file = Arc::new(InMemFile::new(42, data.clone()).await);
    let cache = BlockCache::new(BlockCacheType::Quick, 256 * 1024 * 1024, 4096);
    let encryption_state = encryption_key.map_or(EncryptionState::Disabled, EncryptionState::Ready);
    let table = SsTable::new_l0_cf(
        file,
        start as u64,
        data.len() as u64,
        cache,
        encryption_state,
    )
    .unwrap();
    (table, data)
}

#[maybe_async::both]
async fn load_test_data_block(
    table: &SsTable,
    old: bool,
    index: &Index,
    pos: usize,
    fill_cache: bool,
) -> DataBlockHandle {
    let mut buf = Vec::new();
    let mut decryption_buf = Vec::new();
    let section = if old {
        DataBlockSection::Old
    } else {
        DataBlockSection::Current
    };
    table
        .load_data_block(
            section,
            index,
            pos,
            &mut buf,
            &mut decryption_buf,
            fill_cache,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn test_remote_segment_planning_returns_index_read_error() {
    let (table, data) = build_block_read_table(NO_COMPRESSION, None);
    let mut data = data.to_vec();
    data[table.index_offset() as usize] ^= 1;
    let len = data.len() as u64;
    let bad = SsTable::new_l0_cf(
        Arc::new(InMemFile::new_async(table.id(), data.into()).await),
        table.start_off,
        len,
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    assert!(matches!(
        bad.get_remote_segments(table.data_bound()),
        Err(Error::InvalidChecksum(_))
    ));
}

#[test]
fn test_lz4_block_rejects_padded_output_with_valid_checksum() {
    let (table, bytes) = build_block_read_table(LZ4_COMPRESSION, None);
    let index = table.try_load_index(false).unwrap();
    let (addr, len) = table
        .data_block_addr_len(DataBlockSection::Current, &index, 0)
        .unwrap();
    let start = addr.curr_off as usize;
    let mut bytes = bytes.to_vec();
    let block = &mut bytes[start..start + len];
    let size = LittleEndian::read_i32(&block[4..]);
    LittleEndian::write_i32(&mut block[4..], size + 1);
    let checksum = ChecksumType::Crc32c.checksum(&block[4..]);
    LittleEndian::write_u32(block, checksum);
    let file_len = bytes.len() as u64;
    let file = Arc::new(InMemFile::new(table.id(), bytes.into()));
    let table = SsTable::new_l0_cf(
        file,
        table.start_off,
        file_len,
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    assert!(matches!(
        table.load_block(&index, 0, &mut Vec::new(), &mut Vec::new(), false),
        Err(Error::InvalidFileSize)
    ));
}

#[maybe_async::test]
async fn test_data_block_cache_reuse_and_ownership_after_eviction() {
    let (table, file_data) = build_block_read_table(NO_COMPRESSION, None).await;
    let index = table.try_load_index(false).unwrap();
    let old_index = table.try_load_old_index(false).unwrap();
    let cache = table.cache.clone();
    let mut retained = Vec::new();
    for (old, index) in [(false, &index), (true, &old_index)] {
        let pos = index.num_blocks() - 1;
        let addr = index.get_block_addr(pos);
        let key = BlockCacheKey::new(addr.origin_fid, addr.origin_off);
        let uncached = load_test_data_block(&table, old, index, pos, false)
            .await
            .into_block_v1()
            .unwrap();
        // Cache-neutral reads retain the file slice without copying or insertion.
        assert_eq!(
            uncached.as_ptr(),
            file_data[addr.curr_off as usize + 4..].as_ptr()
        );
        assert!(cache.get(&key).is_none());

        let held = load_test_data_block(&table, old, index, pos, true).await;
        let cached = cache.get(&key).unwrap();
        assert_eq!(cached, uncached);
        assert_ne!(cached.as_ptr(), uncached.as_ptr());
        let reused = load_test_data_block(&table, old, index, pos, false)
            .await
            .into_block_v1()
            .unwrap();
        assert_eq!(reused.as_ptr(), cached.as_ptr());
        retained.push((held, uncached.to_vec()));
        let BlockCache::Quick(inner) = &cache else {
            unreachable!()
        };
        assert!(inner.0.remove(&key).is_some());
        assert!(cache.get(&key).is_none());
    }

    drop((table, index, old_index, cache));
    // Cached handles must not keep the whole-file allocation alive.
    assert!(file_data.is_unique());
    drop(file_data);
    for (held, expected) in retained {
        assert_eq!(held.into_block_v1().unwrap().as_ref(), expected);
    }
}

#[maybe_async::test]
async fn test_current_and_old_block_sections_with_compression_and_encryption() {
    let encryption_key = EncryptionKey::new(
        vec![1; 32],
        vec![2; 32],
        cloud_encryption::KEY_TYPE_AES_256_CTR,
    )
    .with_key_id(1)
    .unwrap();
    for compression in [NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION] {
        for encryption_key in [None, Some(encryption_key.clone())] {
            let (table, _) = build_block_read_table(compression, encryption_key).await;
            for old in [false, true] {
                let index = if old {
                    table.try_load_old_index(false).unwrap()
                } else {
                    table.try_load_index(false).unwrap()
                };
                assert_eq!(index.num_blocks(), 3);
                for (pos, key) in b"abc".iter().enumerate() {
                    let block = load_test_data_block(&table, old, &index, pos, false)
                        .await
                        .into_block_v1()
                        .unwrap();
                    assert_eq!(LittleEndian::read_u32(&block), BLOCK_FORMAT_V1);
                    assert_eq!(LittleEndian::read_u32(&block[4..]), 1);
                    let version = if old { 1 } else { 2 };
                    assert!(block.ends_with(&[key + version; 128]));
                }
            }
        }
    }
}

#[tokio::test]
async fn test_async_block_loads_route_sync_files_to_sync_reads() {
    for compression in [NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION] {
        let (table, _) = build_block_read_table(compression, None);
        for old in [false, true] {
            let index = if old {
                table.try_load_old_index(false).unwrap()
            } else {
                table.try_load_index(false).unwrap()
            };
            // InMemFile rejects async reads when constructed as a sync file.
            let block = load_test_data_block_async(&table, old, &index, 0, false)
                .await
                .into_block_v1()
                .unwrap();
            let version = if old { 1 } else { 2 };
            assert!(block.ends_with(&[b'a' + version; 128]));
        }
    }
}
