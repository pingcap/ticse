// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::io::Cursor;

use anyhow::{bail, Result};
use bytes::Bytes;
use clara_fts::{IndexWriterInMemory, MergedFileAsDirectory, MergedFileDecoder, TrackedDirectory};
use tantivy::Directory;
use tidb_query_datatype::codec::table::append_row_key;

use super::{
    inplace::{rewrite_dedicated_file, rewrite_packed_file, InplaceResult, InplaceSpec, KeyRange},
    lp_key,
};
use crate::table::fts::{
    dedicated_file::{
        DedicatedFile, DedicatedFileBuilder, DedicatedFileBuilderOptions, EDedicatedFile,
    },
    iter::{IntPk, OrderedPkIterator, PkReader, PkType},
    packed_file::{PackedFile, PackedFileBuilder, PackedFileBuilderOptions},
};

#[derive(Clone, Copy)]
struct TestIntEntry {
    handle: i64,
    version: u64,
    deleted: bool,
}

impl TestIntEntry {
    const fn new(handle: i64, version: u64, deleted: bool) -> Self {
        Self {
            handle,
            version,
            deleted,
        }
    }
}

enum ExpectOutcome<'a> {
    NoChange,
    Handles(&'a [i64]),
    Removed,
}

#[tokio::test]
async fn test_fts_trim_overbound() -> Result<()> {
    let entries = trim_entries();
    let (packed_tester, packed) = build_packed_int_file(30, lp_key(30, 1), &entries).await?;
    let (ded_tester, dedicated) = build_dedicated_int_file(30, b"trim_l2", &entries).await?;

    let full_range = InplaceSpec::TrimOverbound(KeyRange {
        start: Some(encode_row_key(30, 5)),
        end: Some(encode_row_key(30, 50)),
    });
    check_packed(&packed, &full_range, ExpectOutcome::NoChange).await?;
    check_dedicated(&dedicated, &full_range, ExpectOutcome::NoChange).await?;

    let partial_range = InplaceSpec::TrimOverbound(KeyRange {
        start: Some(encode_row_key(30, 11)),
        end: Some(encode_row_key(30, 30)),
    });
    check_packed(
        &packed,
        &partial_range,
        ExpectOutcome::Handles(&[11, 15, 20]),
    )
    .await?;
    check_dedicated(
        &dedicated,
        &partial_range,
        ExpectOutcome::Handles(&[11, 15, 20]),
    )
    .await?;

    let drop_all = InplaceSpec::TrimOverbound(KeyRange {
        start: Some(encode_row_key(30, 100)),
        end: None,
    });
    check_packed(&packed, &drop_all, ExpectOutcome::Removed).await?;
    check_dedicated(&dedicated, &drop_all, ExpectOutcome::Removed).await?;

    std::mem::forget(packed_tester);
    std::mem::forget(ded_tester);
    Ok(())
}

#[tokio::test]
async fn test_fts_truncate_ts() -> Result<()> {
    let entries = truncate_entries();
    let (packed_tester, packed) = build_packed_int_file(40, lp_key(40, 1), &entries).await?;
    let (ded_tester, dedicated) = build_dedicated_int_file(40, b"truncate_l2", &entries).await?;

    let no_change = InplaceSpec::TruncateTs { truncate_ts: 500 };
    check_packed(&packed, &no_change, ExpectOutcome::NoChange).await?;
    check_dedicated(&dedicated, &no_change, ExpectOutcome::NoChange).await?;

    let partial = InplaceSpec::TruncateTs { truncate_ts: 175 };
    check_packed(&packed, &partial, ExpectOutcome::Handles(&[10, 11, 12])).await?;
    check_dedicated(&dedicated, &partial, ExpectOutcome::Handles(&[10, 11, 12])).await?;

    let drop_all = InplaceSpec::TruncateTs { truncate_ts: 80 };
    check_packed(&packed, &drop_all, ExpectOutcome::Removed).await?;
    check_dedicated(&dedicated, &drop_all, ExpectOutcome::Removed).await?;

    std::mem::forget(packed_tester);
    std::mem::forget(ded_tester);
    Ok(())
}

#[tokio::test]
async fn test_fts_destroy_range() -> Result<()> {
    let entries = destroy_entries();
    let (packed_tester, packed) = build_packed_int_file(50, lp_key(50, 1), &entries).await?;
    let (ded_tester, dedicated) = build_dedicated_int_file(50, b"destroy_l2", &entries).await?;

    let no_change = InplaceSpec::DestroyRange {
        prefixes: vec![encode_row_key(50, 999)],
    };
    check_packed(&packed, &no_change, ExpectOutcome::NoChange).await?;
    check_dedicated(&dedicated, &no_change, ExpectOutcome::NoChange).await?;

    let partial = InplaceSpec::DestroyRange {
        prefixes: vec![encode_row_key(50, 12)],
    };
    check_packed(&packed, &partial, ExpectOutcome::Handles(&[10, 11, 13])).await?;
    check_dedicated(&dedicated, &partial, ExpectOutcome::Handles(&[10, 11, 13])).await?;

    let drop_all = InplaceSpec::DestroyRange {
        prefixes: vec![
            encode_row_key(50, 10),
            encode_row_key(50, 11),
            encode_row_key(50, 12),
            encode_row_key(50, 13),
        ],
    };
    check_packed(&packed, &drop_all, ExpectOutcome::Removed).await?;
    check_dedicated(&dedicated, &drop_all, ExpectOutcome::Removed).await?;

    std::mem::forget(packed_tester);
    std::mem::forget(ded_tester);
    Ok(())
}

// ---------- Helpers ----------

fn index_doc_count(index_bytes: &Bytes) -> Result<u32> {
    let directory = MergedFileAsDirectory::from_bytes(index_bytes.clone())?;
    let index = tantivy::Index::open(directory)?;
    let reader = index.reader()?;
    Ok(reader.searcher().num_docs() as u32)
}

async fn check_packed(
    file: &PackedFile<()>,
    spec: &InplaceSpec,
    expect: ExpectOutcome<'_>,
) -> Result<()> {
    match rewrite_packed_file(file, spec, &PackedFileBuilderOptions::default()).await? {
        InplaceResult::NoChange => match expect {
            ExpectOutcome::NoChange => Ok(()),
            _ => bail!("expected {:?}, got NoChange", expect_name(&expect)),
        },
        InplaceResult::Removed => match expect {
            ExpectOutcome::Removed => Ok(()),
            _ => bail!("expected {:?}, got Removed", expect_name(&expect)),
        },
        InplaceResult::Rewritten { data, .. } => match expect {
            ExpectOutcome::Handles(expected) => assert_packed_handles(&data, expected).await,
            other => bail!("expected {:?}, got Rewritten", expect_name(&other)),
        },
    }
}

async fn check_dedicated(
    file: &EDedicatedFile<()>,
    spec: &InplaceSpec,
    expect: ExpectOutcome<'_>,
) -> Result<()> {
    match rewrite_dedicated_file(file, spec, &DedicatedFileBuilderOptions::default()).await? {
        InplaceResult::NoChange => match expect {
            ExpectOutcome::NoChange => Ok(()),
            _ => bail!("expected {:?}, got NoChange", expect_name(&expect)),
        },
        InplaceResult::Removed => match expect {
            ExpectOutcome::Removed => Ok(()),
            _ => bail!("expected {:?}, got Removed", expect_name(&expect)),
        },
        InplaceResult::Rewritten { data, .. } => match expect {
            ExpectOutcome::Handles(expected) => assert_dedicated_handles(&data, expected).await,
            other => bail!("expected {:?}, got Rewritten", expect_name(&other)),
        },
    }
}

fn expect_name(expect: &ExpectOutcome<'_>) -> &'static str {
    match expect {
        ExpectOutcome::NoChange => "NoChange",
        ExpectOutcome::Handles(_) => "Handles",
        ExpectOutcome::Removed => "Removed",
    }
}

async fn build_packed_int_file(
    table_id: i64,
    lp_key_bytes: [u8; 16],
    entries: &[TestIntEntry],
) -> Result<(crate::ia::manager::tests::IaFileTester, PackedFile<()>)> {
    let mut buffer = Vec::new();
    {
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );
        builder.start_lp(table_id, 1, true, &lp_key_bytes)?;
        for entry in entries {
            builder.add_pk_int(entry.handle, entry.version, entry.deleted)?;
        }
        let index_bytes = build_tantivy_index(entries.len())?;
        builder.set_tantivy_index(&index_bytes)?;
        builder.finish_lp()?;
        builder.finish()?;
    }
    PackedFile::from_buffer(&buffer).await
}

async fn build_dedicated_int_file(
    table_id: i64,
    lp_key: &[u8],
    entries: &[TestIntEntry],
) -> Result<(crate::ia::manager::tests::IaFileTester, EDedicatedFile<()>)> {
    let mut buffer = Vec::new();
    let mut builder: DedicatedFileBuilder<_, IntPk> = DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        DedicatedFileBuilderOptions::default(),
        table_id,
        0,
        lp_key,
    )?;
    for entry in entries {
        builder.add_pk(entry.handle, entry.version, entry.deleted)?;
    }
    let index_bytes = build_tantivy_index(entries.len())?;
    let dir = tracked_dir_from_bytes(&index_bytes)?;
    let _summary = builder.finish(&dir)?;
    DedicatedFile::from_buffer(&buffer).await
}

fn build_tantivy_index(n_docs: usize) -> Result<Vec<u8>> {
    let mut writer = IndexWriterInMemory::new("STANDARD_V1")?;
    if n_docs == 0 {
        writer.add_null()?;
    } else {
        for i in 0..n_docs {
            writer.add_document(&format!("doc_{i}"))?;
        }
    }
    writer.finalize()
}

fn tracked_dir_from_bytes(
    bytes: &[u8],
) -> Result<TrackedDirectory<tantivy::directory::RamDirectory>> {
    let decoder = MergedFileDecoder::from_bytes(Bytes::copy_from_slice(bytes))?;
    let dir = TrackedDirectory::wrap(tantivy::directory::RamDirectory::default());
    for entry in decoder.list_files() {
        let data = decoder.get(&entry).expect("file must exist");
        dir.atomic_write(entry.as_path(), data.as_slice())?;
    }
    Ok(dir)
}

async fn assert_packed_handles(data: &Bytes, expected: &[i64]) -> Result<()> {
    let (_guard, file) = PackedFile::from_buffer(data.as_ref()).await?;
    let mut lp_iter = file.lp_iter()?;
    let lp = lp_iter.next_lp().await?.expect("lp expected");
    let lp = lp.as_int_lp()?;
    assert_eq!(
        index_doc_count(lp.tantivy_index_data())?,
        expected.len() as u32
    );
    let mut iter = lp.pk_iter()?;
    let mut handles = Vec::new();
    while let Some((pk, ..)) = iter.next().await? {
        handles.push(IntPk::decode(pk.as_ref())?);
    }
    assert_eq!(handles, expected);
    Ok(())
}

async fn assert_dedicated_handles(data: &Bytes, expected: &[i64]) -> Result<()> {
    let (_guard, file) = DedicatedFile::from_buffer(data.as_ref()).await?;
    let file = match file {
        EDedicatedFile::Int(f) => f,
        EDedicatedFile::Common(_) => bail!("expected int file"),
    };
    assert_eq!(
        file.open_tantivy_index()
            .await
            .unwrap()
            .reader()
            .unwrap()
            .searcher()
            .num_docs(),
        expected.len() as u64
    );
    let mut iter = file.pk_iter()?;
    let mut handles = Vec::new();
    while let Some((pk, ..)) = iter.next().await? {
        handles.push(IntPk::decode(pk.as_ref())?);
    }
    assert_eq!(handles, expected);
    Ok(())
}

fn encode_row_key(table_id: i64, handle: i64) -> Vec<u8> {
    let mut key = Vec::new();
    append_row_key(&mut key, table_id, handle).expect("encode row key");
    key
}

fn trim_entries() -> Vec<TestIntEntry> {
    vec![
        TestIntEntry::new(8, 220, false),
        TestIntEntry::new(11, 210, false),
        TestIntEntry::new(15, 205, true),
        TestIntEntry::new(20, 150, false),
        TestIntEntry::new(35, 120, false),
    ]
}

fn truncate_entries() -> Vec<TestIntEntry> {
    vec![
        TestIntEntry::new(10, 300, false),
        TestIntEntry::new(10, 100, false),
        TestIntEntry::new(11, 220, true),
        TestIntEntry::new(11, 150, false),
        TestIntEntry::new(12, 90, false),
    ]
}

fn destroy_entries() -> Vec<TestIntEntry> {
    vec![
        TestIntEntry::new(10, 200, false),
        TestIntEntry::new(11, 180, true),
        TestIntEntry::new(12, 170, false),
        TestIntEntry::new(13, 160, false),
    ]
}
