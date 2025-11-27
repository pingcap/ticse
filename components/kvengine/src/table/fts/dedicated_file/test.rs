// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, path::Path, sync::Arc};

use anyhow::Result;
use tantivy::Directory;
use tikv_util::codec::number::NumberEncoder;

use super::*;
use crate::{
    ia::manager::tests::IaFileTester,
    table::{
        file::File,
        fts::{
            iter::{CommonPk, IntPk, PkReader},
            CacheType, HBlockCacheKey,
        },
        ChecksumType,
    },
};

#[cfg(any(test, feature = "testexport"))]
#[cfg_attr(feature = "testexport", allow(unused))]
impl DedicatedFile<(), ()> {
    pub async fn from_buffer(buf: &[u8]) -> Result<(IaFileTester, EDedicatedFile<()>)> {
        let tester = IaFileTester::default();
        let ia_file = tester
            .new_ia_file(
                crate::dfs::FileType::FtsDedicatedFile,
                buf,
                crate::table::fts::test_util::get_dedicated_file_meta_offset(buf),
            )
            .await;
        let file: Arc<dyn File> = Arc::new(ia_file);
        let cache = HBlockCache::new(CacheType::None, 0);
        Ok((tester, DedicatedFile::new(file, cache)?))
        // tester must be placed as left so that it can be dropped after
        // packed_file
    }

    pub async fn from_buffer_with_cache(buf: &[u8]) -> Result<(IaFileTester, EDedicatedFile<()>)> {
        let tester = IaFileTester::default();
        let ia_file = tester
            .new_ia_file(
                crate::dfs::FileType::FtsDedicatedFile,
                buf,
                crate::table::fts::test_util::get_dedicated_file_meta_offset(buf),
            )
            .await;
        let file: Arc<dyn File> = Arc::new(ia_file);
        let cache = HBlockCache::new(CacheType::Quick, 10 * 1024 * 1024 /* 10MB */);
        Ok((tester, DedicatedFile::new(file, cache)?))
        // tester must be placed as left so that it can be dropped after
        // packed_file
    }
}

pub fn dummy_tantivy_dir() -> clara_fts::TrackedDirectory<tantivy::directory::RamDirectory> {
    let dir = clara_fts::TrackedDirectory::wrap(tantivy::directory::RamDirectory::default());
    let files = [
        ("meta.json", b"{}" as &[u8]),
        (".managed.json", b"{}"),
        ("seg_1.term", b"term"),
        ("seg_1.idx", b"idx"),
        ("seg_1.pos", b"pos"),
        ("seg_1.store", b"store"),
        ("seg_1.fast", b"fast"),
        ("seg_1.fieldnorm", b"fieldnorm"),
    ];
    for (name, data) in files {
        dir.atomic_write(Path::new(name), data).unwrap();
    }
    dir
}

#[tokio::test]
// Insert multiple handles so that DedicatedFile has multiple handle blocks,
// verify the count of handle_index_block_offset.
async fn test_finish_handle_block() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp")?;

    // Add enough data to trigger handle block flushing
    // Each integer PK requires approximately 8 + 8 + 1 = 17 bytes (PK + version +
    // delete_mark) Plus other overhead, we add 100,000 PKs to exceed the
    // 1MB limit, ensuring multiple handle blocks are created
    for i in 0..1000 {
        builder.add_pk(i, 1000, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;

    // Extract IntPk variant
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Int(f) => f,
        _ => panic!("Expected IntPk variant"),
    };

    let footer = dedicated_file.footer();
    assert_eq!(footer.magic, FTS_DEDICATED_FILE_MAGIC);
    assert_eq!(footer.format, FTS_DEDICATED_FILE_FORMAT_V1);

    // Verify other metadata block offsets
    assert!(footer.pk_filter_block_offset > footer.iblock_offset);
    assert!(footer.rank_block_offset > footer.pk_filter_block_offset);
    assert!(footer.prop_offset > footer.rank_block_offset);

    // Verify properties can be loaded
    let props = dedicated_file.props();
    assert!(props.get_is_int_handle());
    assert_eq!(props.get_lp_key(), b"test_lp");

    // Core test: verify creation of multiple handle blocks
    // Load handle index block to check the count of hblock_offsets
    let iblock = dedicated_file.get_iblock()?;

    // Verify the hblock_offsets array
    let hblock_offsets = &iblock.hblock_offsets;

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
async fn test_int_handle_newer_version() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp")?;

    for i in 0..20 {
        builder.add_pk(100, 50 - i as u64, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;

    // Extract IntPk variant
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Int(f) => f,
        _ => panic!("Expected IntPk variant"),
    };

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
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp")?;

    let handle = "handle_111";
    for i in 0..20 {
        builder.add_pk(handle.as_bytes(), 50 - i as u64, false)?; // version=100, delete_mark=false
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;

    // Extract CommonPk variant
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Common(f) => f,
        _ => panic!("Expected CommonPk variant"),
    };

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
    )?;

    // Add mixed negative and positive integer PKs in ascending order
    // Range: -75000 to +74999 (total 150,000 PKs)
    // This ensures we have both negative and positive values
    for i in -75i64..75i64 {
        builder.add_pk(i, 100, false)?; // Mark every 1000th PK as deleted
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;

    // Extract IntPk variant
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Int(f) => f,
        _ => panic!("Expected IntPk variant"),
    };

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
        builder::DedicatedFileBuilder::new(&mut buffer, options, 1, 0, b"test_lp_checksum")?;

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
        let (_g, dedicated_file) = DedicatedFile::from_buffer(&corrupted_buffer).await?;

        // Extract IntPk variant
        let dedicated_file = match dedicated_file {
            EDedicatedFile::Int(f) => f,
            _ => panic!("Expected IntPk variant"),
        };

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
    f.rank_block_offset = 0x55_66_77_88;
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
    assert_eq!(f2.rank_block_offset, f.rank_block_offset);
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
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 0, b"test_lp")?;

    // Add enough data to create multiple handle blocks
    // With small block size, this should create several blocks
    for i in 0..1000 {
        builder.add_pk(i, 200, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    // Create IaFile from buffer using the same pattern as other tests
    let (_g, dedicated_file) = DedicatedFile::from_buffer_with_cache(&buffer).await?;

    // Extract IntPk variant
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Int(f) => f,
        _ => panic!("Expected IntPk variant"),
    };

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

        // test cache init
        let cache_key = HBlockCacheKey::new(dedicated_file.0.file.id(), idx);
        if let HBlockCache::Quick(cache) = &dedicated_file.0.hblock_accessor_cache {
            assert!(cache.get(&cache_key).is_some());
        }

        let result = dedicated_file
            .has_newer_version(&IntPk::encode(pk), 300, 200)
            .await;
        assert!(result.is_ok());
        assert!(!result.unwrap());
    }
    Ok(())
}

#[tokio::test]
async fn test_rank_block_random_access() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1; // force flush per handle
    options.rank_stride = 2;
    let mut builder: builder::DedicatedFileBuilder<_, CommonPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, 6, b"rank_lp")?;

    let mut expected_handles = Vec::new();
    let dataset = [
        (b"alpha".as_ref(), vec![100u64, 95]),
        (b"bravo".as_ref(), vec![90]),
        (b"charlie".as_ref(), vec![85, 80, 75]),
        (b"delta".as_ref(), vec![70]),
        (b"echo".as_ref(), vec![65]),
    ];
    for (handle, versions) in dataset {
        for version in versions {
            builder.add_pk(handle, version, false)?;
            expected_handles.push((handle.to_vec(), version));
        }
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;
    let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Common(f) => f,
        _ => panic!("Expected CommonPk variant"),
    };
    assert!(
        dedicated_file.footer().rank_block_offset > 0,
        "rank block offset should be present"
    );

    for (idx, (expected_handle, expected_version)) in expected_handles.iter().enumerate() {
        let handle_bytes = dedicated_file.get_handle_by_idx(idx).await;
        assert_eq!(
            handle_bytes.as_ref(),
            expected_handle.as_slice(),
            "handle mismatch at index {}",
            idx
        );
        let version = dedicated_file.version_at(idx).await;
        assert_eq!(
            version, *expected_version,
            "version mismatch at index {}",
            idx
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_rank_stride_disabled() -> Result<()> {
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.rank_stride = 0;
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 6, 1, b"rank_off")?;

    for i in 0..10 {
        builder.add_pk(i, 100 - i as u64, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;
    let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Int(f) => f,
        _ => panic!("Expected IntPk variant"),
    };
    assert_eq!(
        dedicated_file.footer().rank_block_offset,
        0,
        "rank block should be skipped when stride is zero"
    );

    // Fallback path still works.
    let handle = dedicated_file.get_handle_by_idx(5).await;
    assert_eq!(handle.len(), 8);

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
    let (_g, dedicated_file) = DedicatedFile::from_buffer_with_cache(&buffer).await?;

    // Extract CommonPk variant
    let dedicated_file = match dedicated_file {
        EDedicatedFile::Common(f) => f,
        _ => panic!("Expected CommonPk variant"),
    };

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

        // test cache init
        let cache_key = HBlockCacheKey::new(dedicated_file.0.file.id(), idx);
        if let HBlockCache::Quick(cache) = &dedicated_file.0.hblock_accessor_cache {
            assert!(cache.get(&cache_key).is_some());
        }

        let result = dedicated_file.has_newer_version(&pk_bytes, 300, 200).await;
        assert!(result.is_ok());
        assert!(!result.unwrap());
    }
    Ok(())
}

#[tokio::test]
async fn test_handle_block_cache_hit_and_sharing() -> Result<()> {
    // dedicated_file_1
    let mut buffer = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(&mut buffer, options, 1, 0, b"test_lp")?;

    for i in 0..1000 {
        builder.add_pk(i, 200, false)?;
    }

    let _summary = builder.finish(&dummy_tantivy_dir())?;

    let tester = IaFileTester::default();
    let ia_file = tester
        .new_ia_file(
            crate::dfs::FileType::FtsDedicatedFile,
            buffer.as_slice(),
            crate::table::fts::test_util::get_dedicated_file_meta_offset(buffer.as_slice()),
        )
        .await;
    let file = Arc::new(ia_file);
    let cache = HBlockCache::new(CacheType::Quick, 10 * 1024 * 1024 /* 10MB */);
    let dedicated_file_1 = DedicatedFile::new(file, cache.clone())?;

    // Extract IntPk variant
    let dedicated_file_1 = match dedicated_file_1 {
        EDedicatedFile::Int(f) => f,
        _ => panic!("Expected IntPk variant"),
    };

    let handle_index_1 = dedicated_file_1.get_iblock()?;

    let mut key = Vec::with_capacity(64);
    key.encode_i64(990i64).unwrap();
    let Some(idx1) = dedicated_file_1.find_hblock_offset(key.as_slice())? else {
        bail!("Should find handle block containing PK {:?}", 990);
    };
    assert_eq!(idx1, handle_index_1.hblock_start_key.len() - 1);

    let result = dedicated_file_1
        .has_newer_version(&IntPk::encode(990), 50, 200)
        .await;
    assert!(result.is_ok());
    assert!(result.unwrap());

    // dedicated_file_2
    let mut buffer2 = Vec::new();
    let mut options = builder::DedicatedFileBuilderOptions::default();
    options.handle_block_size = 1024; // set to 1 KB size
    let mut builder2: builder::DedicatedFileBuilder<_, IntPk> =
        builder::DedicatedFileBuilder::new(&mut buffer2, options, 1, 0, b"test_lp_2")?;

    for i in 2000..3000 {
        builder2.add_pk(i, 200, false)?;
    }

    let _summary = builder2.finish(&dummy_tantivy_dir())?;

    let ia_file = tester
        .new_ia_file(
            crate::dfs::FileType::FtsDedicatedFile,
            buffer2.as_slice(),
            crate::table::fts::test_util::get_dedicated_file_meta_offset(buffer2.as_slice()),
        )
        .await;
    let file = Arc::new(ia_file);
    let dedicated_file_2 = DedicatedFile::new(file, cache.clone())?;

    // Extract IntPk variant
    let dedicated_file_2 = match dedicated_file_2 {
        EDedicatedFile::Int(f) => f,
        _ => panic!("Expected IntPk variant"),
    };

    let handle_index_2 = dedicated_file_2.get_iblock()?;

    let mut key = Vec::with_capacity(64);
    key.encode_i64(2990).unwrap();
    let Some(idx2) = dedicated_file_2.find_hblock_offset(key.as_slice())? else {
        bail!("Should find handle block containing PK {:?}", 2990);
    };
    assert_eq!(idx2, handle_index_2.hblock_start_key.len() - 1);

    let result = dedicated_file_2
        .has_newer_version(&IntPk::encode(2990), 50, 200)
        .await;
    assert!(result.is_ok());
    assert!(result.unwrap());

    // test cache hit
    let cache_key1 = HBlockCacheKey::new(dedicated_file_1.0.file.id(), idx1);
    let cache_key2 = HBlockCacheKey::new(dedicated_file_2.0.file.id(), idx2);
    if let HBlockCache::Quick(cache) = &dedicated_file_1.0.hblock_accessor_cache {
        assert!(cache.get(&cache_key1).is_some());
        assert!(cache.get(&cache_key2).is_some());
    }

    Ok(())
}
