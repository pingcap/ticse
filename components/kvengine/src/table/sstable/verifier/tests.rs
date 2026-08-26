// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{fs, mem::size_of, ops::Range, sync::Arc};

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use proptest::prelude::*;

use super::*;
use crate::{
    EncryptionState, UserMeta,
    table::{
        BIT_DELETE, BIT_HAS_OLD_VERSION, ChecksumType, InnerKey, LZ4_COMPRESSION, NO_COMPRESSION,
        Value, ZSTD_COMPRESSION,
        file::{FdCache, InMemFile, LocalFile},
        sstable::{
            BlockCache, BlockCacheType, Builder, FOOTER_SIZE, Footer, PROP_KEY_BIGGEST,
            PROP_KEY_ENTRIES, PROP_KEY_IN_USE_TOTAL_BLOB_SIZE, PROP_KEY_KV_SIZE, PROP_KEY_MAX_TS,
            PROP_KEY_OLD_ENTRIES, PROP_KEY_SMALLEST, PROP_KEY_TOMBS, SsTable, TABLE_FORMAT_V1,
        },
    },
};

const TEST_FILE_ID: u64 = 0x1020_3040;
const MAX_TEST_FILE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_TEST_DECODED_BLOCK_BYTES: usize = 4 * 1024 * 1024;

struct RegularSstFixture {
    bytes: Vec<u8>,
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    max_ts: u64,
    entries: u32,
    old_entries: u32,
    tombs: u32,
    kv_size: u64,
}

#[derive(Clone)]
struct IndexLayout {
    section: Range<usize>,
    address_offsets: Vec<usize>,
    blocks: Vec<Range<usize>>,
}

#[derive(Clone)]
struct TestLayout {
    footer: Footer,
    footer_range: Range<usize>,
    properties: Range<usize>,
    index: IndexLayout,
    old_index: IndexLayout,
    filter: Range<usize>,
}

struct EntryLayout {
    meta: usize,
    version: Range<usize>,
    first_old_version: Option<Range<usize>>,
    user_meta_len: usize,
    user_meta: Range<usize>,
    value: Range<usize>,
}

fn add_value(
    builder: &mut Builder,
    key: &[u8],
    meta: u8,
    user_meta: &[u8],
    version: u64,
    value: &[u8],
) {
    let encoded = Value::encode_buf(meta, user_meta, version, value);
    builder
        .add(
            InnerKey::from_inner_buf(key),
            &Value::decode(&encoded),
            None,
        )
        .unwrap();
}

fn build_regular_sst(compression: u8) -> RegularSstFixture {
    build_regular_sst_with_prefix(compression, "key")
}

fn build_regular_sst_with_prefix(compression: u8, key_prefix: &str) -> RegularSstFixture {
    // Keep blocks deliberately small. Every logical key has an old version, so
    // both indexes and both data sections contain several independently
    // checksummed blocks.
    let mut builder = Builder::new(TEST_FILE_ID, 64, compression, 3, ChecksumType::Crc32c, None);
    let mut expected_kv_size = 0;
    let mut smallest = Vec::new();
    let mut biggest = Vec::new();

    for i in 0..8u8 {
        let key = format!("{key_prefix}-{i:02}").into_bytes();
        let current_value = vec![b'a' + i; 48];
        let current_version = 100 - u64::from(i);
        let current_user_meta = UserMeta::new(1_000 + u64::from(i), current_version).to_array();
        if smallest.is_empty() {
            smallest = key.clone();
        }
        biggest = key.clone();
        expected_kv_size += (key.len() + current_user_meta.len() + current_value.len()) as u64;
        add_value(
            &mut builder,
            &key,
            0,
            &current_user_meta,
            current_version,
            &current_value,
        );

        let old_value = vec![b'A' + i; 32];
        let old_version = 50 - u64::from(i);
        let old_user_meta = UserMeta::new(2_000 + u64::from(i), old_version).to_array();
        add_value(
            &mut builder,
            &key,
            0,
            &old_user_meta,
            old_version,
            &old_value,
        );
    }

    let mut bytes = Vec::with_capacity(builder.estimated_size());
    let result = builder.finish(0, &mut bytes).unwrap();
    assert_eq!(result.id, TEST_FILE_ID);

    RegularSstFixture {
        bytes,
        smallest,
        biggest,
        max_ts: 100,
        entries: 8,
        old_entries: 8,
        tombs: 0,
        kv_size: expected_kv_size,
    }
}

fn build_converter_delete_sst() -> RegularSstFixture {
    let mut builder = Builder::new(
        TEST_FILE_ID,
        4096,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );

    // LegacyEntryConverter represents Delete as an ordinary Value with an empty
    // value, not as BIT_DELETE. Keep that exact representation here. Versions
    // of one logical key are added in descending order, as the converter emits
    // them from Write CF.
    let a9_meta = UserMeta::new(1, 9).to_array();
    add_value(&mut builder, b"key-a", 0, &a9_meta, 9, b"");
    let a7_meta = UserMeta::new(2, 7).to_array();
    add_value(&mut builder, b"key-a", 0, &a7_meta, 7, b"old-a");

    let b8_meta = UserMeta::new(3, 8).to_array();
    add_value(&mut builder, b"key-b", 0, &b8_meta, 8, b"current-b");
    let b6_meta = UserMeta::new(4, 6).to_array();
    add_value(&mut builder, b"key-b", 0, &b6_meta, 6, b"");
    let b4_meta = UserMeta::new(5, 4).to_array();
    add_value(&mut builder, b"key-b", 0, &b4_meta, 4, b"old-b");

    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    RegularSstFixture {
        bytes,
        smallest: b"key-a".to_vec(),
        biggest: b"key-b".to_vec(),
        max_ts: 9,
        entries: 2,
        old_entries: 3,
        tombs: 1,
        kv_size: (b"key-a".len() + a9_meta.len() + b"".len()) as u64
            + (b"key-b".len() + b8_meta.len() + b"current-b".len()) as u64,
    }
}

fn verify_options() -> RegularSstVerifyOptions {
    RegularSstVerifyOptions::new(
        TEST_FILE_ID,
        &[TABLE_FORMAT_V1],
        &[ChecksumType::Crc32c],
        &[NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION],
    )
    .unwrap()
}

fn verify_bytes(
    bytes: &[u8],
    max_decoded_block_bytes: usize,
) -> std::result::Result<VerifiedSstMetadata, RegularSstVerifyError> {
    let file = InMemFile::new(TEST_FILE_ID, Bytes::copy_from_slice(bytes));
    let limits = RegularSstVerifyLimits::new(MAX_TEST_FILE_BYTES, max_decoded_block_bytes).unwrap();
    verify_regular_sst(&file, &verify_options(), &limits)
}

fn parse_index_layout(bytes: &[u8], section: Range<usize>, data_end: usize) -> IndexLayout {
    let num_blocks = LittleEndian::read_u32(&bytes[section.start + 8..]) as usize;
    let addresses_start = section.start + 12 + num_blocks * 4;
    assert!(addresses_start + num_blocks * 16 <= section.end);
    let address_offsets = (0..num_blocks)
        .map(|i| addresses_start + i * 16)
        .collect::<Vec<_>>();
    let current_offsets = address_offsets
        .iter()
        .map(|offset| LittleEndian::read_u32(&bytes[offset + 12..]) as usize)
        .collect::<Vec<_>>();
    let blocks = current_offsets
        .iter()
        .enumerate()
        .map(|(i, start)| {
            let end = current_offsets.get(i + 1).copied().unwrap_or(data_end);
            assert!(*start < end);
            *start..end
        })
        .collect();
    IndexLayout {
        section,
        address_offsets,
        blocks,
    }
}

fn parse_test_layout(bytes: &[u8]) -> TestLayout {
    assert!(bytes.len() >= FOOTER_SIZE);
    let footer_start = bytes.len() - FOOTER_SIZE;
    let mut footer = Footer::default();
    footer.unmarshal(&bytes[footer_start..]);

    let old_data_offset = footer.old_data_offset as usize;
    let index_offset = footer.index_offset as usize;
    let old_index_offset = footer.old_index_offset as usize;
    let filter_offset = footer.aux_index_offset as usize;
    let properties_offset = footer.properties_offset as usize;
    let index = parse_index_layout(bytes, index_offset..old_index_offset, old_data_offset);
    let old_index = parse_index_layout(bytes, old_index_offset..filter_offset, index_offset);
    assert!(!index.blocks.is_empty());
    assert!(!old_index.blocks.is_empty());
    assert!(filter_offset < properties_offset);

    TestLayout {
        footer,
        footer_range: footer_start..bytes.len(),
        properties: properties_offset..footer_start,
        index,
        old_index,
        filter: filter_offset..properties_offset,
    }
}

fn rechecksum(bytes: &mut [u8], section: Range<usize>) {
    assert!(section.end >= section.start + 4);
    let checksum = ChecksumType::Crc32c.checksum(&bytes[section.start + 4..section.end]);
    LittleEndian::write_u32(&mut bytes[section.start..section.start + 4], checksum);
}

fn first_entry_layout(bytes: &[u8], block: Range<usize>) -> EntryLayout {
    let num_entries = LittleEndian::read_u32(&bytes[block.start + 8..]) as usize;
    assert!(num_entries > 0);
    let offsets_start = block.start + 12;
    let common_prefix_len_offset = offsets_start + num_entries * 4;
    let common_prefix_len = LittleEndian::read_u16(&bytes[common_prefix_len_offset..]) as usize;
    let entries_start = common_prefix_len_offset + 2 + common_prefix_len;
    let first_entry_end = if num_entries > 1 {
        entries_start + LittleEndian::read_u32(&bytes[offsets_start + 4..]) as usize
    } else {
        block.end
    };
    let suffix_len = LittleEndian::read_u16(&bytes[entries_start..]) as usize;
    let meta = entries_start + 2 + suffix_len;
    let version = meta + 1..meta + 1 + size_of::<u64>();
    let mut cursor = version.end;
    let first_old_version = if bytes[meta] & BIT_HAS_OLD_VERSION != 0 {
        let range = cursor..cursor + size_of::<u64>();
        cursor = range.end;
        Some(range)
    } else {
        None
    };
    let user_meta_len = cursor;
    cursor += 1;
    let user_meta = cursor..cursor + bytes[user_meta_len] as usize;
    let value = user_meta.end..first_entry_end;
    assert!(value.end <= block.end);
    EntryLayout {
        meta,
        version,
        first_old_version,
        user_meta_len,
        user_meta,
        value,
    }
}

fn property_value_range(bytes: &[u8], properties: Range<usize>, wanted: &[u8]) -> Range<usize> {
    let mut cursor = properties.start + 4;
    while cursor < properties.end {
        let key_len = LittleEndian::read_u16(&bytes[cursor..]) as usize;
        cursor += 2;
        let key = &bytes[cursor..cursor + key_len];
        cursor += key_len;
        let value_len = LittleEndian::read_u32(&bytes[cursor..]) as usize;
        cursor += 4;
        let value = cursor..cursor + value_len;
        if key == wanted {
            return value;
        }
        cursor += value_len;
    }
    panic!("missing fixture property {:?}", wanted);
}

fn assert_corruption(
    result: std::result::Result<VerifiedSstMetadata, RegularSstVerifyError>,
    expected_section: &'static str,
) {
    match result {
        Err(RegularSstVerifyError::Corruption { section, .. }) => {
            assert_eq!(section, expected_section)
        }
        Err(other) => panic!("expected {} corruption, got {:?}", expected_section, other),
        Ok(_) => panic!("expected {} corruption, got success", expected_section),
    }
}

fn assert_format_rejected(result: std::result::Result<VerifiedSstMetadata, RegularSstVerifyError>) {
    match result {
        Err(RegularSstVerifyError::Corruption {
            section: "footer", ..
        })
        | Err(RegularSstVerifyError::Unsupported { .. }) => {}
        Err(other) => panic!("expected footer/format rejection, got {:?}", other),
        Ok(_) => panic!("expected footer/format rejection, got success"),
    }
}

#[test]
fn test_verify_accepts_regular_sst_for_all_supported_compressions() {
    for compression in [NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION] {
        let fixture = build_regular_sst(compression);
        let layout = parse_test_layout(&fixture.bytes);
        let metadata = verify_bytes(&fixture.bytes, MAX_TEST_DECODED_BLOCK_BYTES).unwrap();
        assert_eq!(metadata.file_id(), TEST_FILE_ID);
        assert_eq!(metadata.file_size(), fixture.bytes.len() as u64);
        assert_eq!(metadata.smallest(), fixture.smallest);
        assert_eq!(metadata.biggest(), fixture.biggest);
        assert_eq!(metadata.meta_offset(), layout.footer.index_offset);
        assert_eq!(metadata.max_ts(), fixture.max_ts);
        assert_eq!(metadata.entries(), fixture.entries);
        assert_eq!(metadata.old_entries(), fixture.old_entries);
        assert_eq!(metadata.tombs(), fixture.tombs);
        assert_eq!(metadata.kv_size(), fixture.kv_size);
    }
}

#[test]
fn test_verify_accepts_converter_delete_and_multiple_versions() {
    let fixture = build_converter_delete_sst();
    let metadata = verify_bytes(&fixture.bytes, MAX_TEST_DECODED_BLOCK_BYTES).unwrap();
    assert_eq!(metadata.smallest(), fixture.smallest);
    assert_eq!(metadata.biggest(), fixture.biggest);
    assert_eq!(metadata.max_ts(), fixture.max_ts);
    assert_eq!(metadata.entries(), fixture.entries);
    assert_eq!(metadata.old_entries(), fixture.old_entries);
    assert_eq!(metadata.tombs(), fixture.tombs);
    assert_eq!(metadata.kv_size(), fixture.kv_size);
}

#[test]
fn test_verify_accepts_regular_sst_without_optional_filter() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);
    let mut footer = layout.footer;
    footer.properties_offset = footer.aux_index_offset;

    let mut without_filter = fixture.bytes[..layout.filter.start].to_vec();
    without_filter.extend_from_slice(&fixture.bytes[layout.filter.end..layout.footer_range.start]);
    footer.marshal(&mut without_filter);

    let metadata = verify_bytes(&without_filter, MAX_TEST_DECODED_BLOCK_BYTES).unwrap();
    assert_eq!(metadata.smallest(), fixture.smallest);
    assert_eq!(metadata.biggest(), fixture.biggest);
}

#[test]
fn test_verify_rejects_truncation_append_and_bad_footer() {
    let fixture = build_regular_sst(NO_COMPRESSION);

    assert_format_rejected(verify_bytes(
        &fixture.bytes[..FOOTER_SIZE - 1],
        MAX_TEST_DECODED_BLOCK_BYTES,
    ));
    assert_format_rejected(verify_bytes(
        &fixture.bytes[..fixture.bytes.len() - 1],
        MAX_TEST_DECODED_BLOCK_BYTES,
    ));

    let mut appended = fixture.bytes.clone();
    appended.push(0xa5);
    assert_format_rejected(verify_bytes(&appended, MAX_TEST_DECODED_BLOCK_BYTES));

    let layout = parse_test_layout(&fixture.bytes);
    let original_footer = fixture.bytes[layout.footer_range.clone()].to_vec();
    let mut appended_inside_properties = fixture.bytes[..layout.footer_range.start].to_vec();
    appended_inside_properties.extend_from_slice(&[0xa5, 0x5a, 0xff]);
    appended_inside_properties.extend_from_slice(&original_footer);
    let extended_properties =
        layout.properties.start..appended_inside_properties.len() - FOOTER_SIZE;
    rechecksum(&mut appended_inside_properties, extended_properties);
    assert_corruption(
        verify_bytes(&appended_inside_properties, MAX_TEST_DECODED_BLOCK_BYTES),
        "properties",
    );

    let mut bad_magic = fixture.bytes.clone();
    LittleEndian::write_u32(&mut bad_magic[layout.footer_range.start + 24..], 0);
    assert_format_rejected(verify_bytes(&bad_magic, MAX_TEST_DECODED_BLOCK_BYTES));

    let mut bad_version = fixture.bytes.clone();
    LittleEndian::write_u16(&mut bad_version[layout.footer_range.start + 22..], u16::MAX);
    assert_format_rejected(verify_bytes(&bad_version, MAX_TEST_DECODED_BLOCK_BYTES));

    let mut out_of_range = fixture.bytes.clone();
    LittleEndian::write_u32(
        &mut out_of_range[layout.footer_range.start + 16..],
        u32::MAX,
    );
    assert_corruption(
        verify_bytes(&out_of_range, MAX_TEST_DECODED_BLOCK_BYTES),
        "footer",
    );

    let mut overlap = fixture.bytes.clone();
    LittleEndian::write_u32(
        &mut overlap[layout.footer_range.start..],
        layout.footer.index_offset + 1,
    );
    assert_corruption(
        verify_bytes(&overlap, MAX_TEST_DECODED_BLOCK_BYTES),
        "footer",
    );
}

#[test]
fn test_verify_rejects_each_section_checksum_corruption() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);
    let cases = [
        ("properties", layout.properties.clone()),
        ("index", layout.index.section.clone()),
        ("old_index", layout.old_index.section.clone()),
        ("filter", layout.filter.clone()),
        ("data", layout.index.blocks[0].clone()),
        ("old_data", layout.old_index.blocks[0].clone()),
    ];

    for (section_name, section) in cases {
        let mut corrupted = fixture.bytes.clone();
        corrupted[section.start + 4] ^= 0x80;
        assert_corruption(
            verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES),
            section_name,
        );
    }
}

#[test]
fn test_verify_rejects_deep_index_and_block_corruption_after_rechecksum() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);

    for (section_name, index) in [("index", &layout.index), ("old_index", &layout.old_index)] {
        let mut corrupted = fixture.bytes.clone();
        let address = index.address_offsets[0];
        let shifted = LittleEndian::read_u32(&corrupted[address + 12..]) + 1;
        LittleEndian::write_u32(&mut corrupted[address + 8..address + 12], shifted);
        LittleEndian::write_u32(&mut corrupted[address + 12..address + 16], shifted);
        rechecksum(&mut corrupted, index.section.clone());
        assert_corruption(
            verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES),
            section_name,
        );

        assert!(index.address_offsets.len() > 1);
        let mut overlapping = fixture.bytes.clone();
        let first_offset = LittleEndian::read_u32(&overlapping[index.address_offsets[0] + 12..]);
        let second_address = index.address_offsets[1];
        LittleEndian::write_u32(
            &mut overlapping[second_address + 8..second_address + 12],
            first_offset,
        );
        LittleEndian::write_u32(
            &mut overlapping[second_address + 12..second_address + 16],
            first_offset,
        );
        rechecksum(&mut overlapping, index.section.clone());
        assert_corruption(
            verify_bytes(&overlapping, MAX_TEST_DECODED_BLOCK_BYTES),
            section_name,
        );
    }

    for block in [&layout.index.blocks[0], &layout.old_index.blocks[0]] {
        let mut corrupted = fixture.bytes.clone();
        LittleEndian::write_u32(&mut corrupted[block.start + 4..], u32::MAX);
        rechecksum(&mut corrupted, block.clone());
        match verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES) {
            Err(RegularSstVerifyError::Unsupported {
                feature: "data block format",
                ..
            }) => {}
            Err(other) => panic!("expected data-block format rejection, got {:?}", other),
            Ok(_) => panic!("expected data-block format rejection, got success"),
        }
    }
}

#[test]
fn test_verify_rejects_invalid_write_entry_semantics_after_rechecksum() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);
    let current_block = layout.index.blocks[0].clone();
    let current_entry = first_entry_layout(&fixture.bytes, current_block.clone());

    let mut invalid_user_meta = fixture.bytes.clone();
    invalid_user_meta[current_entry.user_meta.start] = 0;
    rechecksum(&mut invalid_user_meta, current_block.clone());
    match verify_bytes(&invalid_user_meta, MAX_TEST_DECODED_BLOCK_BYTES) {
        Err(RegularSstVerifyError::Unsupported {
            feature: "WRITE user metadata format",
            ..
        }) => {}
        Err(other) => panic!("expected user-meta format rejection, got {:?}", other),
        Ok(_) => panic!("expected user-meta format rejection, got success"),
    }

    let mut short_user_meta = fixture.bytes.clone();
    short_user_meta[current_entry.user_meta_len] -= 1;
    rechecksum(&mut short_user_meta, current_block.clone());
    assert_corruption(
        verify_bytes(&short_user_meta, MAX_TEST_DECODED_BLOCK_BYTES),
        "data",
    );

    let mut delete_with_value = fixture.bytes.clone();
    assert!(!current_entry.value.is_empty());
    delete_with_value[current_entry.meta] |= BIT_DELETE;
    rechecksum(&mut delete_with_value, current_block);
    assert_corruption(
        verify_bytes(&delete_with_value, MAX_TEST_DECODED_BLOCK_BYTES),
        "data",
    );
}

#[test]
fn test_verify_rejects_non_descending_old_versions_after_rechecksum() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);
    let current_block = layout.index.blocks[0].clone();
    let old_block = layout.old_index.blocks[0].clone();
    let current_entry = first_entry_layout(&fixture.bytes, current_block.clone());
    let old_entry = first_entry_layout(&fixture.bytes, old_block.clone());
    let invalid_old_version = LittleEndian::read_u64(&fixture.bytes[current_entry.version]) + 1;

    let mut corrupted = fixture.bytes.clone();
    LittleEndian::write_u64(
        &mut corrupted[current_entry.first_old_version.unwrap()],
        invalid_old_version,
    );
    LittleEndian::write_u64(&mut corrupted[old_entry.version], invalid_old_version);
    LittleEndian::write_u64(
        &mut corrupted[old_entry.user_meta.start + 9..old_entry.user_meta.end],
        invalid_old_version,
    );
    rechecksum(&mut corrupted, current_block);
    rechecksum(&mut corrupted, old_block);
    assert_corruption(
        verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES),
        "old_data",
    );
}

#[test]
fn test_verify_rejects_lz4_declared_length_mismatch_after_rechecksum() {
    let fixture = build_regular_sst(LZ4_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);
    let block = layout.index.blocks[0].clone();
    let mut corrupted = fixture.bytes.clone();
    let decoded_len = LittleEndian::read_u32(&corrupted[block.start + 4..]);
    LittleEndian::write_u32(&mut corrupted[block.start + 4..], decoded_len + 1);
    rechecksum(&mut corrupted, block);
    assert_corruption(
        verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES),
        "data",
    );
}

#[test]
fn test_verify_rejects_embedded_file_id_after_index_rechecksum() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);

    for index in [&layout.index, &layout.old_index] {
        let mut corrupted = fixture.bytes.clone();
        let address = index.address_offsets[0];
        LittleEndian::write_u64(&mut corrupted[address..address + 8], TEST_FILE_ID + 1);
        rechecksum(&mut corrupted, index.section.clone());
        match verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES) {
            Err(RegularSstVerifyError::IdentityMismatch {
                field,
                expected,
                actual,
            }) => {
                assert_eq!(field, "origin_fid");
                assert_eq!(expected, TEST_FILE_ID);
                assert_eq!(actual, TEST_FILE_ID + 1);
            }
            Err(other) => panic!("expected embedded ID mismatch, got {:?}", other),
            Ok(_) => panic!("expected embedded ID mismatch, got success"),
        }
    }
}

#[test]
fn test_verify_rejects_file_handle_id_mismatch() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let file = InMemFile::new(TEST_FILE_ID + 1, Bytes::from(fixture.bytes));
    let limits =
        RegularSstVerifyLimits::new(MAX_TEST_FILE_BYTES, MAX_TEST_DECODED_BLOCK_BYTES).unwrap();
    match verify_regular_sst(&file, &verify_options(), &limits) {
        Err(RegularSstVerifyError::IdentityMismatch {
            field,
            expected,
            actual,
        }) => {
            assert_eq!(field, "file_id");
            assert_eq!(expected, TEST_FILE_ID);
            assert_eq!(actual, TEST_FILE_ID + 1);
        }
        Err(other) => panic!("expected file ID mismatch, got {:?}", other),
        Ok(_) => panic!("expected file ID mismatch, got success"),
    }
}

#[test]
fn test_verify_ignores_warm_shared_cache_for_same_id_different_file() {
    let cached = build_regular_sst_with_prefix(NO_COMPRESSION, "key");
    let private = build_regular_sst_with_prefix(NO_COMPRESSION, "new");
    let temp_dir = tempfile::tempdir().unwrap();
    let cached_path = temp_dir.path().join("cached.sst");
    let private_path = temp_dir.path().join("private.sst");
    fs::write(&cached_path, &cached.bytes).unwrap();
    fs::write(&private_path, &private.bytes).unwrap();

    let shared_fd_cache = FdCache::new(16);
    let shared_cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 64);
    let cached_table = SsTable::new(
        Arc::new(
            LocalFile::open_ext(
                TEST_FILE_ID,
                cached_path,
                None,
                Some(shared_fd_cache),
                false,
            )
            .unwrap(),
        ),
        shared_cache.clone(),
        EncryptionState::Disabled,
    )
    .unwrap();

    let private_file = LocalFile::open(TEST_FILE_ID, private_path).unwrap();
    let private_limits =
        RegularSstVerifyLimits::new(MAX_TEST_FILE_BYTES, MAX_TEST_DECODED_BLOCK_BYTES).unwrap();

    // Warm the current index/data block and the corresponding old-version
    // block under the exact same embedded file identity used by `private`.
    let mut cached_iter = cached_table.new_iterator(false, true);
    crate::table::Iterator::rewind(&mut *cached_iter);
    assert!(crate::table::Iterator::valid(&*cached_iter));
    assert!(crate::table::Iterator::next_version(&mut *cached_iter));
    assert!(shared_cache.weighted_size() > 0);

    let metadata = verify_regular_sst(&private_file, &verify_options(), &private_limits).unwrap();
    assert_eq!(metadata.smallest(), private.smallest);
    assert_eq!(metadata.biggest(), private.biggest);

    // Verification has no cache parameter and must not replace entries in the
    // process-wide cache. The already-open table remains backed by A.
    let mut cached_again = cached_table.new_iterator(false, true);
    crate::table::Iterator::rewind(&mut *cached_again);
    assert_eq!(
        &*crate::table::Iterator::key(&*cached_again),
        cached.smallest.as_slice()
    );
}

#[test]
fn test_verify_rejects_scanned_metadata_mismatch_after_properties_rechecksum() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);
    let properties = [
        PROP_KEY_SMALLEST,
        PROP_KEY_BIGGEST,
        PROP_KEY_MAX_TS,
        PROP_KEY_ENTRIES,
        PROP_KEY_OLD_ENTRIES,
        PROP_KEY_TOMBS,
        PROP_KEY_KV_SIZE,
        PROP_KEY_IN_USE_TOTAL_BLOB_SIZE,
    ];

    for property in properties {
        let mut corrupted = fixture.bytes.clone();
        let value = property_value_range(&corrupted, layout.properties.clone(), property);
        corrupted[value.end - 1] ^= 1;
        rechecksum(&mut corrupted, layout.properties.clone());
        match verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES) {
            Err(RegularSstVerifyError::MetadataMismatch { field, .. }) => {
                assert_eq!(field.as_bytes(), property)
            }
            Err(other) => panic!("expected {:?} metadata mismatch, got {other:?}", property),
            Ok(_) => panic!("expected {:?} metadata mismatch, got success", property),
        }
    }
}

#[test]
fn test_verify_rejects_malformed_filter_geometry_after_rechecksum() {
    let fixture = build_regular_sst(NO_COMPRESSION);
    let layout = parse_test_layout(&fixture.bytes);
    // Filter section: checksum(4), type(4), encoded length(4), then BinaryFuse8
    // seed(8), segment_length(4), mask(4), segment_count_length(4).
    let segment_count_length = layout.filter.start + 28;
    assert!(segment_count_length + 4 <= layout.filter.end);
    let mut corrupted = fixture.bytes.clone();
    LittleEndian::write_u32(
        &mut corrupted[segment_count_length..segment_count_length + 4],
        u32::MAX,
    );
    rechecksum(&mut corrupted, layout.filter.clone());
    assert_corruption(
        verify_bytes(&corrupted, MAX_TEST_DECODED_BLOCK_BYTES),
        "filter",
    );
}

#[test]
fn test_verify_enforces_decoded_block_limit_for_all_supported_compressions() {
    for compression in [NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION] {
        let fixture = build_regular_sst(compression);
        match verify_bytes(&fixture.bytes, 16) {
            Err(RegularSstVerifyError::LimitExceeded {
                resource,
                actual,
                limit,
            }) => {
                assert_eq!(resource, "decoded_block_bytes");
                assert!(actual > limit);
                assert_eq!(limit, 16);
            }
            Err(other) => panic!("expected decoded-block limit error, got {:?}", other),
            Ok(_) => panic!("expected decoded-block limit error, got success"),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn test_verify_bounded_arbitrary_bytes_never_panics(
        bytes in prop::collection::vec(any::<u8>(), 0..=(64 * 1024)),
    ) {
        let file = InMemFile::new(TEST_FILE_ID, Bytes::from(bytes));
        let options = verify_options();
        let limits = RegularSstVerifyLimits::new(64 * 1024, 64 * 1024).unwrap();
        let _ = verify_regular_sst(&file, &options, &limits);
    }
}
