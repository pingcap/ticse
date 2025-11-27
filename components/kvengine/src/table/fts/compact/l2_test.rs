// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::io::Cursor;

use anyhow::Result;
use clara_fts::{IndexWriterInMemory, MergedFileDecoder};
use tantivy::Directory;

use super::merge_fts_l2_files;
use crate::table::fts::{
    dedicated_file::{DedicatedFile, DedicatedFileBuilder, DedicatedFileBuilderOptions},
    iter::IntPk,
};

fn build_tantivy_index(docs: &[&str]) -> Result<Vec<u8>> {
    let mut writer = IndexWriterInMemory::new("STANDARD_V1")?;
    if docs.is_empty() {
        writer.add_null()?;
    } else {
        for doc in docs {
            if doc.is_empty() {
                writer.add_null()?;
            } else {
                writer.add_document(doc)?;
            }
        }
    }
    writer.finalize()
}

fn tracked_dir_from_index_bytes(
    bytes: Vec<u8>,
) -> Result<clara_fts::TrackedDirectory<tantivy::directory::RamDirectory>> {
    let decoder = MergedFileDecoder::from_buffer(bytes)?;
    let dir = clara_fts::TrackedDirectory::wrap(tantivy::directory::RamDirectory::default());
    for path in decoder.list_files() {
        let data = decoder.get(&path).expect("file data");
        dir.atomic_write(path.as_path(), data.as_ref())?;
    }
    Ok(dir)
}

#[tokio::test]
async fn merge_l2_dedicated_files_int_pk() -> Result<()> {
    let mut buf1 = Vec::new();
    {
        let mut builder: DedicatedFileBuilder<_, IntPk> = DedicatedFileBuilder::new(
            Cursor::new(&mut buf1),
            DedicatedFileBuilderOptions::default(),
            100,
            0,
            b"lp_test",
        )?;
        builder.add_pk(1, 100, false)?;
        builder.add_pk(2, 90, false)?;
        let dir = tracked_dir_from_index_bytes(build_tantivy_index(&["doc1", "doc2"])?)?;
        builder.finish(&dir)?;
    }

    let mut buf2 = Vec::new();
    {
        let mut builder: DedicatedFileBuilder<_, IntPk> = DedicatedFileBuilder::new(
            Cursor::new(&mut buf2),
            DedicatedFileBuilderOptions::default(),
            100,
            0,
            b"lp_test",
        )?;
        builder.add_pk(1, 110, false)?;
        builder.add_pk(3, 80, true)?;
        let dir = tracked_dir_from_index_bytes(build_tantivy_index(&["doc3", "doc4"])?)?;
        builder.finish(&dir)?;
    }

    let (_guard1, file1) = DedicatedFile::from_buffer(&buf1).await?;
    let (_guard2, file2) = DedicatedFile::from_buffer(&buf2).await?;
    let files = vec![file1, file2];

    let output = merge_fts_l2_files(&files, 0, DedicatedFileBuilderOptions::default())
        .await?
        .expect("should produce merged file");
    assert_eq!(output.summary.props.get_table_id(), 100);
    assert_eq!(output.summary.props.get_pk_total(), 4);
    assert_eq!(output.summary.props.get_lp_key(), b"lp_test");
    Ok(())
}
