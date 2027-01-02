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

use std::collections::BTreeMap;

use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};

use super::*;
use crate::{table::file::InMemFile, tests::ReadMode};

fn build_block_read_table(
    compression: u8,
    encryption_key: Option<EncryptionKey>,
    mode: ReadMode,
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
    let file = Arc::new(mode.file(42, data.clone()));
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

fn load_test_data_block(
    table: &SsTable,
    old: bool,
    index: &Index,
    pos: usize,
    fill_cache: bool,
) -> Result<Bytes> {
    let mut buf = Vec::new();
    let mut decryption_buf = Vec::new();
    if old {
        table.load_old_block(index, pos, &mut buf, &mut decryption_buf, fill_cache)
    } else {
        table.load_block(index, pos, &mut buf, &mut decryption_buf, fill_cache)
    }
}

#[test]
fn test_remote_segment_planning_returns_index_read_error() {
    let (table, data) = build_block_read_table(NO_COMPRESSION, None, ReadMode::Sync);
    let mut data = data.to_vec();
    data[table.index_offset() as usize] ^= 1;
    let len = data.len() as u64;
    let bad = SsTable::new_l0_cf(
        Arc::new(InMemFile::new_async_only(table.id(), data.into())),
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
    let (table, bytes) = build_block_read_table(LZ4_COMPRESSION, None, ReadMode::Sync);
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

#[rstest::rstest]
#[case::local(ReadMode::Sync)]
#[case::cold(ReadMode::Async)]
#[tokio::test]
async fn test_data_block_cache_reuse_and_ownership_after_eviction(#[case] mode: ReadMode) {
    let (table, file_data) = build_block_read_table(NO_COMPRESSION, None, mode);
    let index = table.try_load_index(false).unwrap();
    let old_index = table.try_load_old_index(false).unwrap();
    let cache = table.cache.clone();
    let mut retained = Vec::new();
    for (old, index) in [(false, &index), (true, &old_index)] {
        let pos = index.num_blocks() - 1;
        let addr = index.get_block_addr(pos);
        let key = BlockCacheKey::new(addr.origin_fid, addr.origin_off);
        let uncached = mode
            .read(|| load_test_data_block(&table, old, index, pos, false))
            .await
            .unwrap();
        // Cache-neutral reads retain the file slice without copying or insertion.
        assert_eq!(
            uncached.as_ptr(),
            file_data[addr.curr_off as usize + 4..].as_ptr()
        );
        assert!(cache.get(&key).is_none());

        let held = mode
            .read(|| load_test_data_block(&table, old, index, pos, true))
            .await
            .unwrap();
        let cached = cache.get(&key).unwrap();
        assert_eq!(cached, uncached);
        assert_ne!(cached.as_ptr(), uncached.as_ptr());
        let reused = mode
            .read(|| load_test_data_block(&table, old, index, pos, false))
            .await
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
    // Retaining a cached block must not keep the whole file alive.
    assert!(file_data.is_unique());
    drop(file_data);
    for (held, expected) in retained {
        assert_eq!(held.as_ref(), expected);
    }
}

fn block_encryption_key() -> EncryptionKey {
    EncryptionKey::new(
        vec![1; 32],
        vec![2; 32],
        cloud_encryption::KEY_TYPE_AES_256_CTR,
    )
    .with_key_id(1)
    .unwrap()
}

#[test]
fn test_current_and_old_block_sections_with_compression_and_encryption() {
    let encryption_key = block_encryption_key();
    for compression in [NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION] {
        for encryption_key in [None, Some(encryption_key.clone())] {
            let (table, _) = build_block_read_table(compression, encryption_key, ReadMode::Sync);
            for old in [false, true] {
                let index = if old {
                    table.try_load_old_index(false).unwrap()
                } else {
                    table.try_load_index(false).unwrap()
                };
                assert_eq!(index.num_blocks(), 3);
                for (pos, key) in b"abc".iter().enumerate() {
                    let block = load_test_data_block(&table, old, &index, pos, false).unwrap();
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
async fn test_cold_compressed_old_block_decodes_after_fill() {
    let (table, _) = build_block_read_table(
        LZ4_COMPRESSION,
        Some(block_encryption_key()),
        ReadMode::Async,
    );
    let index = table.try_load_old_index(false).unwrap();
    let (mut buf, mut decryption_buf) = (Vec::new(), Vec::new());
    let mut load = || table.load_old_block(&index, 0, &mut buf, &mut decryption_buf, false);
    assert!(matches!(load(), Err(Error::NotReady(_))));
    let block = table::with_not_ready_retry(load).await.unwrap();
    assert!(block.ends_with(&[b'a' + 1; 128]));
}

#[rstest::rstest]
#[case::forward(false, b"abc", b"b")]
#[case::reverse(true, b"cba", b"a")]
#[tokio::test]
async fn test_cold_block_navigation_preserves_position_on_retry(
    #[case] reversed: bool,
    #[case] keys: &[u8],
    #[case] gap_key: &[u8],
) {
    let (table, _) = build_block_read_table(NO_COMPRESSION, None, ReadMode::Async);
    let mut iter = table.new_iterator(reversed, false);
    assert!(!iter.valid());

    // Each key occupies its own block. A miss must not skip a block on retry.
    assert!(matches!(iter.rewind(), Err(Error::NotReady(_))));
    assert!(!iter.valid());
    table::with_not_ready_retry(|| iter.rewind()).await.unwrap();
    for (i, key) in keys.iter().enumerate() {
        if i != 0 {
            assert!(matches!(iter.next(), Err(Error::NotReady(_))));
            assert!(!iter.valid());
            table::with_not_ready_retry(|| iter.next()).await.unwrap();
        }
        assert!(iter.valid());
        assert_eq!(iter.key().deref(), &[*key]);
    }
    iter.next().unwrap();
    assert!(!iter.valid());
    iter.next().unwrap();
    assert!(!iter.valid());

    // Seeking into the gap may need both blocks before settling on a key.
    let gap = InnerKey::from_inner_buf(b"ab");
    assert!(matches!(iter.seek(gap), Err(Error::NotReady(_))));
    assert!(!iter.valid());
    table::with_not_ready_retry(|| iter.seek(gap))
        .await
        .unwrap();
    assert!(iter.valid());
    assert_eq!(iter.key().deref(), gap_key);

    // The previous entry must not remain visible while a new seek is pending.
    let last = InnerKey::from_inner_buf(b"c");
    assert!(matches!(iter.seek(last), Err(Error::NotReady(_))));
    assert!(!iter.valid());
    table::with_not_ready_retry(|| iter.seek(last))
        .await
        .unwrap();
    assert!(iter.valid());
    assert_eq!(iter.key(), last);
}

/// Keys are the prefix and a short suffix, so that they are often equal to the
/// common prefix of a block, next to each other or missing. Small blocks make
/// gaps between blocks common.
fn random_table(
    rng: &mut StdRng,
    compression: u8,
    encryption_key: Option<EncryptionKey>,
) -> (Bytes, EncryptionState, BTreeMap<Vec<u8>, Vec<u64>>) {
    let mut builder = Builder::new(
        42,
        *[1, 64, 512, 4096].choose(rng).unwrap(),
        compression,
        1,
        ChecksumType::Crc32c,
        encryption_key.clone(),
    );
    let mut keys = BTreeMap::new();
    for _ in 0..rng.gen_range(1..80) {
        keys.insert(random_key(rng), vec![]);
    }
    for (key, versions) in &mut keys {
        let mut version = rng.gen_range(5..10);
        while version > 0 && (versions.is_empty() || rng.gen_bool(0.4)) {
            let payload = vec![version as u8; rng.gen_range(0..40)];
            let (meta, payload) = if rng.gen_bool(0.2) {
                (BIT_DELETE, &[][..])
            } else {
                (0, &payload[..])
            };
            let user_meta = &[7; 3][..rng.gen_range(0..4)];
            let value = Value::encode_buf(meta, user_meta, version, payload);
            builder
                .add(InnerKey::from_inner_buf(key), &Value::decode(&value), None)
                .unwrap();
            versions.push(version);
            version = version.saturating_sub(rng.gen_range(1..4));
        }
    }
    let mut data = vec![];
    builder.finish(0, &mut data).unwrap();
    let encryption = encryption_key.map_or(EncryptionState::Disabled, EncryptionState::Ready);
    (data.into(), encryption, keys)
}

fn random_key(rng: &mut StdRng) -> Vec<u8> {
    let mut key = b"kk".to_vec();
    key.extend((0..rng.gen_range(0..4)).map(|_| *b"\0az\xff".choose(rng).unwrap()));
    key
}

/// A lookup that doesn't find a key in its block doesn't look at the next one.
/// So no block may start before its key in the index, or end behind the next.
fn assert_index_is_between_blocks(table: &SsTable) {
    let index = table.try_load_index(true).unwrap();
    let mut last = BytesMut::new();
    for pos in 0..index.num_blocks() {
        let indexed = [&index.get_common_prefix(), index.block_diff_key(pos)].concat();
        assert!(pos == 0 || last < indexed);
        let mut block = BlockIterator::default();
        table
            .open_block(&index, pos, &mut vec![], &mut vec![], true, &mut block)
            .unwrap();
        block.seek_to_first();
        block.copy_key_into(&mut last);
        assert!(indexed <= last);
        block.seek_to_last();
        block.copy_key_into(&mut last);
    }
}

type Lookup = fn(&SsTable, InnerKey<'_>, u64, &mut Vec<u8>) -> Result<Value>;

/// A lookup that searches with an iterator from its start.
fn get_by_iterator(
    table: &SsTable,
    key: InnerKey<'_>,
    version: u64,
    buf: &mut Vec<u8>,
) -> Result<table::Value> {
    let mut it = table.new_iterator(false, true);
    it.seek(key)?;
    if !it.valid() || it.key() != key {
        return Ok(table::Value::new());
    }
    while it.value().version > version {
        if !it.next_version()? {
            return Ok(table::Value::new());
        }
    }
    let val = it.value();
    buf.resize(val.encoded_size(), 0);
    val.encode(buf.as_mut_slice());
    Ok(table::Value::decode(buf.as_slice()))
}

/// The version and the encoded value of what a lookup finds, 0 for nothing.
fn look_up(f: Lookup, table: &SsTable, key: &[u8], version: u64) -> Result<(u64, Vec<u8>)> {
    let mut buf = vec![];
    let found = f(table, InnerKey::from_inner_buf(key), version, &mut buf)?.version;
    Ok((found, buf))
}

#[tokio::test]
async fn test_get_finds_what_the_iterator_finds() {
    // At level 3 a table of small values isn't asked whether its filter has the
    // key, so that lookups of missing keys reach the blocks.
    let get: Lookup =
        |table, key, version, buf| table.get(key, version, farmhash::fingerprint64(&key), buf, 3);
    let by_iterator: Lookup = get_by_iterator;
    let seed = rand::random();
    println!("seed {}", seed);
    let mut rng = StdRng::seed_from_u64(seed);
    let (mut direct, mut older, mut missing, mut not_ready) = (0, 0, 0, 0);
    for round in 0..300 {
        let compression = *[NO_COMPRESSION, LZ4_COMPRESSION].choose(&mut rng).unwrap();
        let encryption_key = rng.gen_bool(0.5).then(block_encryption_key);
        let (data, encryption, keys) = random_table(&mut rng, compression, encryption_key);
        let open = |mode: ReadMode| {
            let file = Arc::new(mode.file(42, data.clone()));
            let cache = BlockCache::new(BlockCacheType::Quick, 1 << 20, 4096);
            SsTable::new_l0_cf(file, 0, data.len() as u64, cache, encryption.clone()).unwrap()
        };
        let warm = open(ReadMode::Sync);
        assert_index_is_between_blocks(&warm);
        let mut probes: Vec<_> = keys.keys().cloned().collect();
        probes.extend((0..40).map(|_| random_key(&mut rng)));
        // Shorter than the common prefix, before it and behind it.
        probes.extend([b"".to_vec(), b"k".to_vec(), b"ka".to_vec(), b"l".to_vec()]);
        for key in &probes {
            let versions = keys.get(key).map_or(&[][..], |versions| versions);
            for version in 0..11 {
                let at = format!("seed {seed}, round {round}, key {key:?} at {version}");
                let newest = versions.iter().copied().find(|v| *v <= version);
                let found = look_up(get, &warm, key, version).unwrap();
                assert_eq!(found.0, newest.unwrap_or(0), "{at}");
                let expected = look_up(by_iterator, &warm, key, version).unwrap();
                assert_eq!(found, expected, "{at}");
                match newest {
                    Some(v) if v == versions[0] => direct += 1,
                    Some(_) => older += 1,
                    None => missing += 1,
                }
            }
            if !rng.gen_bool(0.1) {
                continue;
            }
            // Blocks that aren't here yet.
            let version = rng.gen_range(0..11);
            let at = format!("seed {seed}, round {round}, cold key {key:?} at {version}");
            let cold = open(ReadMode::Async);
            let cold_iterator = open(ReadMode::Async);
            let first = look_up(get, &cold, key, version);
            match (&first, look_up(by_iterator, &cold_iterator, key, version)) {
                (Ok(found), Ok(expected)) => assert_eq!(*found, expected, "{at}"),
                (Err(Error::NotReady(_)), Err(Error::NotReady(_))) => not_ready += 1,
                (found, expected) => panic!("{}: {:?}, iterator {:?}", at, found, expected),
            }
            let found = table::with_not_ready_retry(|| look_up(get, &cold, key, version)).await;
            let by_iterator = || look_up(by_iterator, &cold_iterator, key, version);
            let expected = table::with_not_ready_retry(by_iterator).await;
            assert_eq!(found.unwrap(), expected.unwrap(), "{at}");
        }
    }
    assert!(
        direct > 1000 && older > 1000 && missing > 1000 && not_ready > 100,
        "{} {} {} {}",
        direct,
        older,
        missing,
        not_ready
    );
}

/// The builder writes no such table, but it can be opened.
#[test]
fn test_get_from_table_without_blocks() {
    let mut builder = Builder::new(42, 64, NO_COMPRESSION, 1, ChecksumType::Crc32c, None);
    let value = Value::encode_buf(0, &[], 2, b"value");
    builder
        .add(
            InnerKey::from_inner_buf(b"key"),
            &Value::decode(&value),
            None,
        )
        .unwrap();
    let mut data = vec![];
    builder.finish(0, &mut data).unwrap();
    let meta_end = data.len() - FOOTER_SIZE;
    let mut footer = Footer::default();
    footer.unmarshal(&data[meta_end..]);

    // The checksum, the format, and a count, a prefix length and a key length of 0.
    let mut index = vec![0; 4];
    index.extend_from_slice(&INDEX_FORMAT_V1.to_le_bytes());
    index.extend_from_slice(&[0; 10]);
    let checksum = ChecksumType::Crc32c.checksum(&index[4..]);
    index[..4].copy_from_slice(&checksum.to_le_bytes());
    let index_len = index.len() as u32;
    let mut empty = [&index[..], &index[..]].concat();
    empty.extend_from_slice(&data[footer.aux_index_offset as usize..meta_end]);
    footer.properties_offset -= footer.aux_index_offset - 2 * index_len;
    footer.aux_index_offset = 2 * index_len;
    footer.old_index_offset = index_len;
    footer.index_offset = 0;
    footer.old_data_offset = 0;
    footer.marshal(&mut empty);

    let len = empty.len() as u64;
    let file = Arc::new(InMemFile::new(42, empty.into()));
    let table = SsTable::new_l0_cf(file, 0, len, BlockCache::None, EncryptionState::Disabled);
    let table = table.unwrap();
    assert_eq!(table.try_load_index(true).unwrap().num_blocks(), 0);
    let key = InnerKey::from_inner_buf(b"key");
    let hash = farmhash::fingerprint64(&key);
    for version in [1, u64::MAX] {
        let found = table.get(key, version, hash, &mut vec![], 1).unwrap();
        assert!(!found.is_valid());
    }
}

/// Rows and blocks of the size that a Sysbench table has, all of them cached.
fn bench_get(b: &mut test::Bencher, versions: &[u64], read_version: u64) {
    let mut builder = Builder::new(42, 32 << 10, NO_COMPRESSION, 1, ChecksumType::Crc32c, None);
    let key = |i: u64| [&b"t\x80\0\0\0\0\0\0\x6a_r"[..], &(i * 3).to_be_bytes()].concat();
    for i in 0..20_000 {
        let key = key(i);
        for version in versions {
            let value = Value::encode_buf(0, &[0; 16], *version, &[i as u8; 190]);
            builder
                .add(InnerKey::from_inner_buf(&key), &Value::decode(&value), None)
                .unwrap();
        }
    }
    let mut data = vec![];
    builder.finish(0, &mut data).unwrap();
    let len = data.len() as u64;
    let file = Arc::new(InMemFile::new(42, data.into()));
    let cache = BlockCache::new(BlockCacheType::Quick, 256 << 20, 32 << 10);
    let table = SsTable::new_l0_cf(file, 0, len, cache, EncryptionState::Disabled).unwrap();
    let mut buf = vec![];
    let mut i = 0;
    b.iter(|| {
        i = (i + 7919) % 20_000;
        let key = key(i);
        let hash = farmhash::fingerprint64(&key);
        let key = InnerKey::from_inner_buf(&key);
        let value = table.get(key, read_version, hash, &mut buf, 1).unwrap();
        assert_eq!(value.version, *versions.last().unwrap());
    });
}

#[bench]
fn bench_get_cached(b: &mut test::Bencher) {
    bench_get(b, &[9], u64::MAX);
}

#[bench]
fn bench_get_older_version(b: &mut test::Bencher) {
    bench_get(b, &[9, 5], 5);
}
