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

use std::{
    convert::TryFrom,
    io::Cursor,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result};
use bytes::Bytes;
use tantivy::Directory;
use tikv_util::codec::number::NumberEncoder;

use super::*;
use crate::table::{
    ChecksumType,
    file::{File, InMemFile},
    fts::{
        FtsCache,
        iter::{CommonPk, IntPk, PkReader},
    },
};

#[cfg(any(test, feature = "testexport"))]
#[cfg_attr(feature = "testexport", allow(unused))]
impl DedicatedFile<()> {
    pub fn from_buffer(buf: &[u8]) -> Result<EDedicatedFile> {
        static NEXT_TEST_FILE_ID: AtomicU64 = AtomicU64::new(1);
        let file_id = NEXT_TEST_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let file: Arc<dyn File> = Arc::new(InMemFile::new(file_id, Bytes::copy_from_slice(buf)));
        DedicatedFile::new(file, FtsCache::disabled())
    }
}

pub fn dummy_tantivy_dir() -> clara_fts::TrackedDirectory<tantivy::directory::RamDirectory> {
    let writer = clara_fts::TantivyIndexWriter::new_in_memory("STANDARD_V1").unwrap();
    writer.finalize_as_dir().unwrap()
}

#[tokio::test]
// Insert multiple handles so that DedicatedFile has multiple handle blocks,
// verify the count of handle_index_block_offset.
async fn test_finish_handle_block() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp", 1)?;

    // Add enough data to trigger handle block flushing
    // Each integer PK requires approximately 8 + 8 + 1 = 17 bytes (PK + version +
    // delete_mark) Plus other overhead, we add 100,000 PKs to exceed the
    // 1MB limit, ensuring multiple handle blocks are created
    for i in 0..1000 {
        builder.add_pk(i, 1000, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

    let dedicated_file = dedicated_file.as_int().unwrap();

    let footer = dedicated_file.footer();
    assert_eq!(footer.magic, FTS_DEDICATED_FILE_MAGIC);
    assert_eq!(footer.format, FTS_DEDICATED_FILE_FORMAT_V1);

    // Verify other metadata block offsets
    assert!(footer.pk_filter_block_offset > footer.iblock_offset);
    assert!(footer.prop_offset > footer.pk_filter_block_offset);

    // Verify properties can be loaded
    let props = dedicated_file.props();
    assert!(props.get_is_int_handle());
    assert_eq!(props.get_lp_key(), b"test_lp");

    // Core test: verify creation of multiple handle blocks
    // Load handle index block to check the count of hblock_offsets
    let iblock = dedicated_file.get_iblock()?;

    // Verify the hblock_offsets array
    let hblock_offsets = &iblock.hblock_offsets;
    let hblock_docids = &iblock.hblock_start_docid;

    // Since we added 100,000 PKs, each approximately 17 bytes, plus overhead,
    // the total data size is approximately 1.7MB. Therefore, multiple handle blocks
    // should be created (each block is limited to 1MB). At least 2 handle
    // blocks are expected.
    assert!(
        hblock_offsets.len() >= 2,
        "Expected at least 2 handle block offsets (multiple blocks), got {}",
        hblock_offsets.len()
    );

    // Verify that the offset is increasing
    for i in 1..hblock_offsets.len() {
        assert!(
            hblock_offsets[i] > hblock_offsets[i - 1],
            "Handle block offsets should be increasing: offset[{}]={} should be > offset[{}]={}",
            i,
            hblock_offsets[i],
            i - 1,
            hblock_offsets[i - 1]
        );
    }

    assert_eq!(
        hblock_docids.len(),
        hblock_offsets.len(),
        "Doc ID array must align with hblock offsets",
    );
    assert_eq!(hblock_docids.first().copied(), Some(0));
    assert_eq!(u64::from(*hblock_docids.last().unwrap()), props.pk_total);
    for i in 1..hblock_docids.len() {
        assert!(
            hblock_docids[i] > hblock_docids[i - 1],
            "Doc IDs must be strictly increasing: docid[{}]={} should be > docid[{}]={}",
            i,
            hblock_docids[i],
            i - 1,
            hblock_docids[i - 1]
        );
    }

    // Verify that the first offset is 0 (the start of the data block)
    assert_eq!(
        hblock_offsets[0], 0,
        "First handle block offset should be 0"
    );

    // Verify that the last offset should equal the start of the data block
    // (because the N+1 offset marks the end of the last handle block)
    let last_offset = hblock_offsets[hblock_offsets.len() - 1];
    assert_eq!(
        last_offset, footer.data_block_offset,
        "Last handle block offset {} should equal data_block_offset {}",
        last_offset, footer.data_block_offset
    );

    // Verify that the size between each handle block is reasonable
    for i in 1..hblock_offsets.len() - 1 {
        let block_size = hblock_offsets[i] - hblock_offsets[i - 1];
        // Each handle block should be close to or exceed the 1MB limit
        assert!(
            block_size >= 1024,
            "Handle block {} size {} should be close to the 1MB limit",
            i - 1,
            block_size
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_handle_rank() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1;
    options.handle_rank_stride = 1;
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        options,
        1,
        0,
        b"ranked_lp",
        1,
    )?;

    for i in 0..1000 {
        builder.add_pk(i * 5, 100, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;
    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;
    let dedicated_file = dedicated_file.as_int().unwrap();
    let iblock = dedicated_file.get_iblock()?;

    let stride = iblock.get_hblock_handle_rank_stride() as usize;
    assert_eq!(stride, 1);
    let ranks = iblock.get_hblock_handle_rank();
    let total = dedicated_file.props().get_pk_total() as usize;
    let expected = total.div_ceil(stride) + 1;
    assert_eq!(ranks.len(), expected);
    assert_eq!(
        ranks.last().copied(),
        Some(iblock.hblock_start_key.len() as u32)
    );

    for doc_id in 0..1000 {
        let (pk_bytes, version, is_deleted) =
            dedicated_file.async_at(doc_id, u64::MAX).await?.unwrap();
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0u8);
        let decoded_pk = IntPk::decode(pk_bytes.as_ref())?;
        assert_eq!(decoded_pk, (doc_id * 5) as i64);
    }

    Ok(())
}

#[tokio::test]
async fn test_handle_rank_stride_boundary_within_bucket() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_rank_stride = 10;
    // For Int handle, each PK contributes 8(pk)+8(ver)+1(del)=17 bytes to
    // current_size. 11 * 17 = 187 < 200, 12 * 17 = 204 >= 200, so the first
    // handle block will flush right after writing doc_id=11, and doc_id=12..
    // will be in the next block.
    options.handle_block_size = 200;
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        options,
        1,
        0,
        b"rank_stride_boundary",
        1,
    )?;

    // total_pk must be > (rank_idx+1)*stride so that `hi` is not the sentinel.
    for i in 0..25 {
        builder.add_pk(i, 100, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;
    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;
    let dedicated_file = dedicated_file.as_int().unwrap();

    // doc_id=15 falls into rank bucket [10, 20), while the handle block boundary
    // happens at doc_id=12. This used to select the wrong handle block and could
    // panic by slicing past pk_data.
    let (pk_bytes, version, is_deleted) = dedicated_file.async_at(15, u64::MAX).await?.unwrap();
    assert_eq!(version, 100);
    assert_eq!(is_deleted, 0u8);
    let decoded_pk = IntPk::decode(pk_bytes.as_ref())?;
    assert_eq!(decoded_pk, 15);

    Ok(())
}

#[tokio::test]
async fn test_docid_accessors() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 32;
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        options,
        1,
        0,
        b"docid_lp",
        1,
    )?;

    for i in 0..6 {
        builder.add_pk(i, 100 - i as u64, i % 2 == 1)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;
    let dedicated_file = dedicated_file.as_int().unwrap();

    for doc_id in 0..6 {
        let got = dedicated_file.async_at(doc_id, u64::MAX).await?;

        if doc_id % 2 == 1 {
            assert!(got.is_none());
            continue;
        }

        let (pk_bytes, version, deleted) = got.unwrap();
        let decoded_pk = IntPk::decode(pk_bytes.as_ref())?;
        assert_eq!(decoded_pk, doc_id as i64);
        assert_eq!(version, 100 - doc_id as u64);
        assert_eq!(deleted, 0u8);
    }

    Ok(())
}

#[tokio::test]
async fn test_handle_block_flush_does_not_split_pk_versions() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 50;
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"lp", 1)?;

    builder.add_pk(1, 100, false)?;
    builder.add_pk(2, 100, false)?;
    builder.add_pk(3, 100, false)?;
    builder.add_pk(3, 99, false)?;
    builder.add_pk(4, 100, false)?;

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;
    let dedicated_file = dedicated_file.as_int().unwrap();
    let iblock = dedicated_file.get_iblock()?;

    // 4 triggers a new handle block flush, so the second block should start at
    // pk=4.
    assert_eq!(iblock.hblock_start_key.len(), 2);
    assert_eq!(IntPk::decode(iblock.hblock_start_key[0].as_slice())?, 1);
    assert_eq!(IntPk::decode(iblock.hblock_start_key[1].as_slice())?, 4);

    // doc_id=3 is (pk=3, version=99), which should be shadowed by doc_id=2 (pk=3,
    // version=100).
    assert!(dedicated_file.async_at(3, u64::MAX).await?.is_none());
    assert!(
        dedicated_file
            .has_newer_version(&IntPk::encode(3), 99, 100)
            .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_int_handle_newer_version() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp", 1)?;

    for i in 0..20 {
        builder.add_pk(100, 50 - i as u64, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

    let dedicated_file = dedicated_file.as_int().unwrap();

    let result = dedicated_file
        .has_newer_version(&IntPk::encode(100), 40, 50)
        .await?;
    assert!(result);

    Ok(())
}

#[tokio::test]
async fn test_common_handle_newer_version() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder: builder::DedicatedFileBuilder<_, CommonPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp", 1)?;

    let handle = "handle_111";
    for i in 0..20 {
        builder.add_pk(handle.as_bytes(), 50 - i as u64, false)?; // version=100, delete_mark=false
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

    let dedicated_file = dedicated_file.as_common().unwrap();

    let result = dedicated_file
        .has_newer_version(handle.as_bytes(), 40, 50)
        .await?;
    assert!(result);

    Ok(())
}

#[tokio::test]
async fn test_multi_block_int_handle_search_with_negative_positive() -> Result<()> {
    let mut buffer = Vec::new();
    let options = builder::DedicatedFileBuilderOptions::default();
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        options,
        1,
        0,
        b"test_lp_mixed",
        1,
    )?;

    // Add mixed negative and positive integer PKs in ascending order
    // Range: -75000 to +74999 (total 150,000 PKs)
    // This ensures we have both negative and positive values
    for i in -75i64..75i64 {
        builder.add_pk(i, 100, false)?; // Mark every 1000th PK as deleted
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

    let dedicated_file = dedicated_file.as_int().unwrap();

    // Test cases with both negative and positive handles
    let test_cases = vec![
        (-50i64, "large negative"),
        (-1i64, "small negative"),
        (0i64, "zero"),
        (1i64, "small positive"),
        (50i64, "large positive"),
    ];

    for (handle_value, _description) in test_cases {
        let result = dedicated_file
            .has_newer_version(&IntPk::encode(handle_value), 40, 100)
            .await?;
        assert!(result);
    }

    // Test boundary cases
    let boundary_cases = vec![(-75i64, "minimum value"), (74i64, "maximum value")];

    for (handle_value, _description) in boundary_cases {
        let result = dedicated_file
            .has_newer_version(&IntPk::encode(handle_value), 40, 100)
            .await?;
        assert!(result);
    }

    // Test out-of-range cases
    let out_of_range_cases = vec![(-1000i64, "below minimum"), (1000i64, "above maximum")];

    for (handle_value, _description) in out_of_range_cases {
        let result = dedicated_file
            .has_newer_version(&IntPk::encode(handle_value), 40, 100)
            .await?;
        assert!(!result);
    }

    Ok(())
}

#[tokio::test]
async fn test_handle_block_checksum_corruption() -> Result<()> {
    // This test verifies checksum mechanism and data integrity checks
    // Build a valid DedicatedFile with checksum enabled
    let mut buffer = Vec::new();
    let options = builder::DedicatedFileBuilderOptions::default();
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(&mut buffer, options, 1, 0, b"test_lp_checksum", 1)?;

    // Add some test data
    for i in 0..1000 {
        builder.add_pk(i, 10000 - i as u64, i % 50 == 0)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    // Test Case 1: Handle Block Corruption
    {
        let mut corrupted_buffer = buffer.clone();

        // Corrupt a byte in the handle block area (near the beginning)
        corrupted_buffer[20] ^= 0xFF;

        // DedicatedFile::new() should succeed because metadata and footer are intact
        let dedicated_file = DedicatedFile::from_buffer(&corrupted_buffer)?;

        let dedicated_file = dedicated_file.as_int().unwrap();

        // Accessing the corrupted handle block should fail
        let err = dedicated_file
            .has_newer_version(&IntPk::encode(0), 50, 200)
            .await
            .unwrap_err();

        assert!(err.to_string().contains("Handle block checksum mismatch"));
    }

    Ok(())
}

#[tokio::test]
async fn test_footer_marshal_unmarshal_with_checksum() {
    let mut f = DedicatedFileFooter::new();
    f.checksum_type = ChecksumType::Crc32c;
    f.checksum_other_meta = 0xA1B2_C3D4;
    f.data_block_offset = 0x10_20_30_40;
    f.pk_filter_block_offset = 0x20_30_40_50;
    f.iblock_offset = 0x30_40_50_60;
    f.prop_offset = 0x40_50_60_70;

    let mut buf = Vec::new();
    f.marshal(&mut buf).unwrap();

    // Roundtrip test - unmarshal and verify all fields match
    let f2 = DedicatedFileFooter::unmarshal(&buf).unwrap();
    assert_eq!(f2.format, f.format);
    assert_eq!(f2.checksum_type.value(), f.checksum_type.value());
    assert_eq!(f2.checksum_other_meta, f.checksum_other_meta);
    assert_eq!(f2.data_block_offset, f.data_block_offset);
    assert_eq!(f2.pk_filter_block_offset, f.pk_filter_block_offset);
    assert_eq!(f2.iblock_offset, f.iblock_offset);
    assert_eq!(f2.prop_offset, f.prop_offset);
    assert_eq!(f2.magic, f.magic);

    // Modify checksum field should cause checksum mismatch
    let mut buf2 = buf.clone();
    buf2[8] ^= 0xFF; // Flip a bit in checksum field
    let result = DedicatedFileFooter::unmarshal(&buf2);
    assert!(
        result.is_err(),
        "Expected checksum mismatch when checksum field is corrupted"
    );
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("FtsDedicatedFile footer checksum mismatch"),
        "Error should mention checksum mismatch"
    );
}

#[tokio::test]
async fn test_last_int_handle_block_access() -> Result<()> {
    // This test specifically targets the bug where accessing the last handle block
    // would cause an out-of-bounds error due to incorrect N vs N+1 offset array
    // handling

    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp", 1)?;

    // Add enough data to create multiple handle blocks
    // With small block size, this should create several blocks
    for i in 0..1000 {
        builder.add_pk(i, 200, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    // Create IaFile from buffer using the same pattern as other tests
    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

    let dedicated_file = dedicated_file.as_int().unwrap();

    // Test PKs that should definitely be in the last block
    // We need to test PKs that are >= last_block_start_pk
    let test_cases = vec![
        990i64, // First PK in last block
        995i64, // Second PK in last block (if exists)
        999i64, // Highest PK we added (should be in last block)
    ];

    let handle_index = dedicated_file.get_iblock()?;

    for pk in test_cases {
        let mut key = Vec::with_capacity(64);
        key.encode_i64(pk).unwrap();
        let Some(idx) = dedicated_file.find_hblock_offset(key.as_slice())? else {
            bail!("Should find handle block containing PK {:?}", pk);
        };
        assert_eq!(idx, handle_index.hblock_start_key.len() - 1);

        // This call should not panic or cause out-of-bounds errors
        let result = dedicated_file
            .has_newer_version(&IntPk::encode(pk), 50, 200)
            .await;
        assert!(result.is_ok());
        assert!(result.unwrap());

        let result = dedicated_file
            .has_newer_version(&IntPk::encode(pk), 300, 200)
            .await;
        assert!(result.is_ok());
        assert!(!result.unwrap());
    }
    Ok(())
}

#[tokio::test]
async fn test_last_common_handle_block_access() -> Result<()> {
    // This test specifically targets the bug where accessing the last handle block
    // would cause an out-of-bounds error due to incorrect N vs N+1 offset array
    // handling This version tests common handles (string PKs) instead of
    // integer PKs

    let mut buffer = Vec::new();
    let options = builder::DedicatedFileBuilderOptions::default();
    let mut builder: builder::DedicatedFileBuilder<_, CommonPk> =
        builder::DedicatedFileBuilder::new(
            &mut buffer, // Use &mut buffer instead of Cursor
            options,
            1,
            0,
            b"test_lp",
            1,
        )?;

    // Add enough data to create multiple handle blocks
    // Use string PKs with consistent format for proper lexicographic ordering
    // Use fewer PKs but still enough to create multiple blocks
    for i in 0..10000 {
        let pk_str = format!("handle_{:08}", i); // e.g., "handle_00000000", "handle_00000001"
        builder.add_pk(pk_str.as_bytes(), 200, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    // Create IaFile from buffer using the same pattern as other tests
    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

    let dedicated_file = dedicated_file.as_common().unwrap();

    // Test PKs that should definitely be in the last block
    // For common handles, we need to be more careful about which PKs are in the
    // last block Let's test PKs that are very likely to be in the last few
    // blocks
    let test_cases = vec![
        b"handle_00009997".to_vec(), // Near the end
        b"handle_00009998".to_vec(), // Near the end
        b"handle_00009999".to_vec(), // Highest PK we added (should be in last block)
    ];

    let handle_index = dedicated_file.get_iblock()?;

    for pk_bytes in test_cases {
        let Some(idx) = dedicated_file.find_hblock_offset(pk_bytes.as_slice())? else {
            bail!("Should find handle block containing PK {:?}", pk_bytes);
        };
        assert_eq!(idx, handle_index.hblock_start_key.len() - 1);

        // This call should not panic or cause out-of-bounds errors
        let result = dedicated_file.has_newer_version(&pk_bytes, 50, 200).await;
        assert!(result.is_ok());
        assert!(result.unwrap());

        let result = dedicated_file.has_newer_version(&pk_bytes, 300, 200).await;
        assert!(result.is_ok());
        assert!(!result.unwrap());
    }
    Ok(())
}

#[test]
fn test_footer_offsets_non_monotonic_should_error() -> Result<()> {
    let mut buffer = Vec::new();
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        builder::DedicatedFileBuilderOptions::default(),
        1,
        0,
        b"test_lp",
        1,
    )?;
    builder.add_pk(1, 10, false)?;
    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let footer_start = buffer.len() - FTS_DEDICATED_FILE_FOOTER_SIZE;
    let footer = DedicatedFileFooter::unmarshal(&buffer[footer_start..])?;
    assert!(footer.iblock_offset > 0);

    let mut bad_footer = footer;
    bad_footer.pk_filter_block_offset = footer.iblock_offset - 1;

    let mut bad_footer_bytes = Vec::new();
    bad_footer.marshal(&mut bad_footer_bytes)?;
    buffer[footer_start..].copy_from_slice(&bad_footer_bytes);

    let err = DedicatedFile::from_buffer(&buffer).unwrap_err();
    assert!(
        err.to_string()
            .contains("DedicatedFile footer offsets not monotonic")
    );
    Ok(())
}

#[test]
fn test_footer_offsets_out_of_bounds_should_error() -> Result<()> {
    let mut buffer = Vec::new();
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        builder::DedicatedFileBuilderOptions::default(),
        1,
        0,
        b"test_lp",
        1,
    )?;
    builder.add_pk(1, 10, false)?;
    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let footer_start = buffer.len() - FTS_DEDICATED_FILE_FOOTER_SIZE;
    let footer = DedicatedFileFooter::unmarshal(&buffer[footer_start..])?;

    let mut bad_footer = footer;
    let footer_start_off = u64::try_from(footer_start)?;
    bad_footer.prop_offset = footer_start_off + 1;

    let mut bad_footer_bytes = Vec::new();
    bad_footer.marshal(&mut bad_footer_bytes)?;
    buffer[footer_start..].copy_from_slice(&bad_footer_bytes);

    let err = DedicatedFile::from_buffer(&buffer).unwrap_err();
    assert!(
        err.to_string()
            .contains("DedicatedFile footer offsets out of bounds")
    );
    Ok(())
}

#[test]
fn test_footer_metadata_offset_out_of_bounds_should_error() -> Result<()> {
    let mut buffer = Vec::new();
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        builder::DedicatedFileBuilderOptions::default(),
        1,
        0,
        b"test_lp",
        1,
    )?;
    builder.add_pk(1, 10, false)?;
    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let footer_start = buffer.len() - FTS_DEDICATED_FILE_FOOTER_SIZE;
    let footer = DedicatedFileFooter::unmarshal(&buffer[footer_start..])?;

    let mut bad_footer = footer;
    let footer_start_off = u64::try_from(footer_start)?;
    bad_footer.iblock_offset = footer_start_off + 1;

    let mut bad_footer_bytes = Vec::new();
    bad_footer.marshal(&mut bad_footer_bytes)?;
    buffer[footer_start..].copy_from_slice(&bad_footer_bytes);

    let err = DedicatedFile::from_buffer(&buffer).unwrap_err();
    assert!(
        err.to_string()
            .contains("DedicatedFile footer offsets not monotonic")
    );
    Ok(())
}

#[test]
fn test_term_aligned_sub_offsets_keep_idx_pos_reads_within_one_sub() -> Result<()> {
    let num_docs = 1000;
    let doc_body = term_alignment_test_body();
    let mut writer = clara_fts::TantivyIndexWriter::new_in_memory("STANDARD_V1")?;
    for _ in 0..num_docs {
        writer.add_document(&doc_body)?;
    }
    assert_term_aligned_reads(&writer.finalize_as_dir()?, num_docs)
}

#[test]
fn test_term_aligned_sub_offsets_support_multiple_fields_and_empty_positions() -> Result<()> {
    use tantivy::{IndexBuilder, TantivyDocument, directory::RamDirectory, schema};

    enum FieldData {
        Text,
        Exact,
        EmptyText,
    }
    use FieldData::{EmptyText, Exact, Text};

    // Include gaps in field IDs and fields with postings but no positions.
    let cases = [
        ("two text fields", vec![Text, Text]),
        ("exact and text fields", vec![Exact, Exact, Text, Text]),
        ("empty middle field", vec![Text, EmptyText, Text]),
        (
            "empty first and last fields",
            vec![EmptyText, Text, EmptyText],
        ),
        ("only exact fields", vec![Exact, Exact]),
        ("only empty fields", vec![EmptyText, EmptyText]),
    ];
    for (name, config) in cases {
        let mut schema = schema::Schema::builder();
        let fields: Vec<_> = config
            .iter()
            .enumerate()
            .map(|(i, data)| {
                schema.add_text_field(
                    &i.to_string(),
                    if matches!(data, Exact) {
                        schema::STRING
                    } else {
                        schema::TEXT
                    },
                )
            })
            .collect();
        let dir = clara_fts::TrackedDirectory::wrap(RamDirectory::create());
        let mut writer = IndexBuilder::new()
            .schema(schema.build())
            .single_segment_index_writer::<TantivyDocument>(dir.clone(), 15_000_000)?;
        let body = term_alignment_test_body();
        let num_docs = 3;
        for pk in 0..num_docs {
            let mut doc = TantivyDocument::new();
            for (i, data) in config.iter().enumerate() {
                let text = match data {
                    Exact => format!("key{i}_{pk}"),
                    Text => body.clone(),
                    EmptyText => continue,
                };
                doc.add_text(fields[i], text);
            }
            writer.add_document(doc)?;
        }
        writer.finalize()?;
        assert_term_aligned_reads(&dir, num_docs).with_context(|| name)?;
    }
    Ok(())
}

fn term_alignment_test_body() -> String {
    (0..256)
        .flat_map(|t| std::iter::repeat_n(format!("t{t}"), 5))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Builds a single-segment Dedicated file with body/title text, an empty field
/// between them, and an exact field without positions. Input PKs must be
/// sorted. A one-byte target sub size forces boundaries between term reads.
pub fn multifield_dedicated_file(file_id: u64, docs: &[(i64, &str, &str)]) -> Result<Bytes> {
    use tantivy::{IndexBuilder, TantivyDocument, directory::RamDirectory, schema};

    let mut schema = schema::Schema::builder();
    let body = schema.add_text_field("body", schema::TEXT);
    schema.add_text_field("empty", schema::TEXT);
    let title = schema.add_text_field("title", schema::TEXT);
    let exact = schema.add_text_field("exact", schema::STRING);
    let dir = clara_fts::TrackedDirectory::wrap(RamDirectory::create());
    let mut writer = IndexBuilder::new()
        .schema(schema.build())
        .single_segment_index_writer::<TantivyDocument>(dir.clone(), 15_000_000)?;
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.tantivy_idx_pos_sub_size = 1;
    let mut buffer = Vec::new();
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        options,
        100,
        0,
        &crate::table::fts::lp_key(100, 0),
        file_id,
    )?;
    for &(pk, body_text, title_text) in docs {
        let mut doc = TantivyDocument::new();
        if !body_text.is_empty() {
            doc.add_text(body, body_text);
        }
        if !title_text.is_empty() {
            doc.add_text(title, title_text);
        }
        doc.add_text(exact, pk.to_string());
        writer.add_document(doc)?;
        builder.add_pk(pk, 100, false)?;
    }
    writer.finalize()?;
    builder.finish(&dir)?;
    Ok(Bytes::from(buffer))
}

/// Checks exact phrase-query PKs while verifying every postings/positions read
/// remains inside one IA sub-file. Queries use adjacent, space-separated terms.
pub async fn assert_phrase_query_pks(
    data: Bytes,
    field: &str,
    phrase: &str,
    expected: &[i64],
) -> Result<()> {
    let dedicated = DedicatedFile::from_buffer(&data)?;
    assert!(dedicated.props().get_idx_sub_offsets().len() > 2);
    assert!(dedicated.props().get_pos_sub_offsets().len() > 2);
    let index = open_term_aligned_test_index(data)?;
    let field = index.schema().get_field(field)?;
    let terms = phrase
        .split_whitespace()
        .map(|text| tantivy::Term::from_field_text(field, text))
        .collect();
    let query = tantivy::query::PhraseQuery::new(terms);
    let searcher = index.reader()?.searcher();
    assert_eq!(searcher.segment_readers().len(), 1);
    let matches = searcher.search(&query, &tantivy::collector::DocSetCollector)?;
    let mut pks = Vec::with_capacity(matches.len());
    for address in matches {
        assert_eq!(address.segment_ord, 0);
        let (pk, version, deleted) = dedicated
            .as_int()?
            .async_at(address.doc_id as usize, u64::MAX)
            .await?
            .expect("matching document must have a PK");
        assert_eq!(version, 100);
        assert_eq!(deleted, 0);
        pks.push(IntPk::decode(&pk)?);
    }
    pks.sort_unstable();
    assert_eq!(pks, expected, "field {field:?}, phrase {phrase:?}");
    Ok(())
}

#[tokio::test]
async fn test_multifield_phrase_queries_keep_reads_within_one_sub() -> Result<()> {
    let data = multifield_dedicated_file(
        1,
        &[
            (1, "alpha beta", "beta alpha"),
            (2, "beta alpha", "alpha beta"),
            (3, "alpha gap beta", "beta gap alpha"),
        ],
    )?;

    // Different field orders and non-adjacent terms must yield distinct hits.
    assert_phrase_query_pks(data.clone(), "body", "alpha beta", &[1]).await?;
    assert_phrase_query_pks(data.clone(), "body", "beta alpha", &[2]).await?;
    assert_phrase_query_pks(data.clone(), "title", "alpha beta", &[2]).await?;
    assert_phrase_query_pks(data.clone(), "title", "beta alpha", &[1]).await?;
    assert_phrase_query_pks(data.clone(), "body", "alpha gap", &[3]).await?;
    assert_phrase_query_pks(data, "title", "alpha gap", &[]).await?;
    Ok(())
}

/// Opens a Dedicated file's index with handles that reject reads spanning IA
/// sub-files. Checks that sub-offsets cover the complete postings and positions
/// components.
pub fn open_term_aligned_test_index(buf: Bytes) -> Result<tantivy::Index> {
    use std::{io, ops::Range, path::Path, sync::Arc};

    use tantivy::directory::{
        DirectoryLock, FileHandle, Lock, OwnedBytes, WatchCallback, WatchHandle, WritePtr,
        error::{DeleteError, LockError, OpenReadError, OpenWriteError},
    };

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum FileKind {
        Idx,
        Pos,
        Other,
    }

    #[derive(Debug)]
    struct VerifyingFileHandle {
        kind: FileKind,
        inner: Arc<dyn FileHandle>,
        sub_offsets: Arc<Vec<u64>>,
    }

    impl tantivy::HasLen for VerifyingFileHandle {
        fn len(&self) -> usize {
            self.inner.len()
        }
    }

    impl FileHandle for VerifyingFileHandle {
        fn read_bytes(&self, range: Range<usize>) -> Result<OwnedBytes, io::Error> {
            if self.kind == FileKind::Idx || self.kind == FileKind::Pos {
                assert_range_within_one_sub(&self.sub_offsets, &range);
            }
            self.inner.read_bytes(range)
        }
    }

    #[derive(Clone, Debug)]
    struct VerifyingDir {
        inner: BytesDirRO,
        idx_sub_offsets: Arc<Vec<u64>>,
        pos_sub_offsets: Arc<Vec<u64>>,
    }

    impl VerifyingDir {
        fn kind_for_path(path: &Path) -> FileKind {
            let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
                return FileKind::Other;
            };
            if file_name.ends_with(".idx") {
                FileKind::Idx
            } else if file_name.ends_with(".pos") {
                FileKind::Pos
            } else {
                FileKind::Other
            }
        }
    }

    impl Directory for VerifyingDir {
        fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
            let inner = self.inner.get_file_handle(path)?;
            let kind = Self::kind_for_path(path);
            let sub_offsets = match kind {
                FileKind::Idx => self.idx_sub_offsets.clone(),
                FileKind::Pos => self.pos_sub_offsets.clone(),
                FileKind::Other => return Ok(inner),
            };
            Ok(Arc::new(VerifyingFileHandle {
                kind,
                inner,
                sub_offsets,
            }))
        }

        fn delete(&self, path: &Path) -> Result<(), DeleteError> {
            self.inner.delete(path)
        }

        fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
            self.inner.exists(path)
        }

        fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
            self.inner.open_write(path)
        }

        fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
            self.inner.atomic_read(path)
        }

        fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
            self.inner.atomic_write(path, data)
        }

        fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
            self.inner.watch(watch_callback)
        }

        fn sync_directory(&self) -> io::Result<()> {
            self.inner.sync_directory()
        }

        fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
            self.inner.acquire_lock(lock)
        }
    }

    fn assert_range_within_one_sub(sub_offsets: &[u64], range: &Range<usize>) {
        if range.start == range.end {
            return;
        }
        let start = range.start as u64;
        let end = range.end as u64;
        assert!(
            sub_offsets.len() >= 2,
            "sub_offsets too short: {:?}",
            sub_offsets
        );
        assert_eq!(
            sub_offsets[0], 0,
            "sub_offsets must start with 0: {:?}",
            sub_offsets
        );
        assert!(
            sub_offsets.windows(2).all(|w| w[0] < w[1]),
            "sub_offsets must be strictly increasing: {:?}",
            sub_offsets
        );

        let i = sub_offsets
            .partition_point(|&o| o <= start)
            .saturating_sub(1);
        let sub_start = sub_offsets[i];
        let sub_end = sub_offsets[i + 1];
        assert!(
            end <= sub_end,
            "read range [{}, {}) crosses sub boundary [{}, {}), sub_offsets={:?}",
            start,
            end,
            sub_start,
            sub_end,
            sub_offsets
        );
    }

    fn slice_from_layout(buf: &Bytes, data_off: usize, range: &ftspb::OffsetSize) -> Bytes {
        let len = range.size as usize;
        if len == 0 {
            return Bytes::new();
        }
        let start = data_off + range.offset as usize;
        let end = start + len;
        buf.slice(start..end)
    }

    let dedicated_file = DedicatedFile::from_buffer(&buf)?;
    let dedicated_file = dedicated_file.as_int().unwrap();

    let props = dedicated_file.props();
    let footer = dedicated_file.footer();
    let layout = props.get_tantivy_layout();

    let idx_sub_offsets = props.get_idx_sub_offsets().to_vec();
    let pos_sub_offsets = props.get_pos_sub_offsets().to_vec();
    assert!(
        idx_sub_offsets.len() >= 2,
        "idx_sub_offsets too small (offsets={:?})",
        idx_sub_offsets
    );
    assert!(
        pos_sub_offsets.len() >= 2,
        "pos_sub_offsets too small (offsets={:?})",
        pos_sub_offsets
    );

    let data_off = footer.data_block_offset as usize;
    let bytes_dir = BytesDirRO {
        meta_json: slice_from_layout(&buf, data_off, layout.get_meta()),
        managed_json: slice_from_layout(&buf, data_off, layout.get_managed()),
        term: slice_from_layout(&buf, data_off, layout.get_term()),
        idx: slice_from_layout(&buf, data_off, layout.get_idx()),
        pos: slice_from_layout(&buf, data_off, layout.get_pos()),
        store: slice_from_layout(&buf, data_off, layout.get_store()),
        fast: slice_from_layout(&buf, data_off, layout.get_fast()),
        fieldnorm: slice_from_layout(&buf, data_off, layout.get_fieldnorm()),
    };

    assert_eq!(
        idx_sub_offsets.last().copied().unwrap_or_default() as usize,
        bytes_dir.idx.len()
    );
    assert_eq!(
        pos_sub_offsets.last().copied().unwrap_or_default() as usize,
        bytes_dir.pos.len()
    );

    let verifying_dir = VerifyingDir {
        inner: bytes_dir,
        idx_sub_offsets: Arc::new(idx_sub_offsets),
        pos_sub_offsets: Arc::new(pos_sub_offsets),
    };

    Ok(tantivy::Index::open(verifying_dir)?)
}

fn assert_term_aligned_reads(
    tantivy_dir: &clara_fts::TrackedDirectory<tantivy::directory::RamDirectory>,
    num_docs: usize,
) -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    // Use a very small sub size to force checking all possible sub offsets during
    // reads
    options.tantivy_idx_pos_sub_size = 1;
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> = builder::DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        options,
        1,
        0,
        b"lp_sub_offsets",
        1,
    )?;
    for pk in 0..num_docs {
        builder.add_pk(pk as i64, 100, false)?;
    }
    let _summary = builder.finish(tantivy_dir)?;

    let dedicated_file = DedicatedFile::from_buffer(&buffer)?;
    let props = dedicated_file.props();
    let index = open_term_aligned_test_index(Bytes::from(buffer))?;
    let reader = index.reader()?;
    let searcher = reader.searcher();
    let mut num_terms = 0;
    let mut num_position_terms = 0;
    for (field, _) in index.schema().fields() {
        let inv = searcher.segment_readers()[0].inverted_index(field)?;
        let mut stream = inv.terms().stream()?;
        while stream.advance() {
            num_terms += 1;
            if stream.value().positions_range.start != stream.value().positions_range.end {
                num_position_terms += 1;
            }
            let term = tantivy::Term::from_field_bytes(field, stream.key());
            let postings = inv
                .read_postings(
                    &term,
                    tantivy::schema::IndexRecordOption::WithFreqsAndPositions,
                )?
                .expect("term must have postings");
            assert!(postings.doc_freq() > 0);
            let query = tantivy::query::TermQuery::new(
                term,
                tantivy::schema::IndexRecordOption::WithFreqsAndPositions,
            );
            let count = searcher.search(&query, &tantivy::collector::Count)?;
            assert!(count > 0);
        }
    }
    if num_terms > 1 {
        assert!(props.get_idx_sub_offsets().len() > 2);
    }
    if num_position_terms > 1 {
        assert!(props.get_pos_sub_offsets().len() > 2);
    }

    Ok(())
}
